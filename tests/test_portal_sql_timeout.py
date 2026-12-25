import asyncio
from pathlib import Path
from types import SimpleNamespace

import aiomysql
import pytest

from xuanming import portal_sql
from xuanming.metrics import render
from xuanming.portal_admin_zones import _query, _retry_write


class FakeConnection:
    def __init__(self):
        self.entered = asyncio.Event()
        self.closed = False
        self.rolled_back = False
        self.committed = False

    async def begin(self): pass
    def cursor(self): return self
    async def __aenter__(self): return self
    async def __aexit__(self, *_): pass
    async def execute(self, *_):
        self.entered.set()
        await asyncio.Event().wait()
    async def rollback(self): self.rolled_back = True
    async def commit(self): self.committed = True
    def close(self): self.closed = True


class FakePool:
    def __init__(self, conn):
        self.conn, self.released = conn, False
    def acquire(self): return self
    async def __aenter__(self): return self.conn
    async def __aexit__(self, *_): self.released = True


def test_every_pool_that_writes_is_in_strict_mode():
    """不严格时超长、越界的写入会被静默截断；只有 dbcheck 只读。"""
    modules = {path: path.read_text("utf-8") for path in Path(portal_sql.__file__).parent.rglob("*.py")}
    loose = [path.name for path, text in modules.items() if "aiomysql.create_pool(" in text and "STRICT_" not in text]
    assert loose == ["dbcheck.py"]


def test_stuck_acquire_has_deadline(monkeypatch):
    class BusyPool:
        def acquire(self): return self
        async def __aenter__(self): await asyncio.Event().wait()
        async def __aexit__(self, *_): raise AssertionError("nothing acquired")

    async def run():
        with pytest.raises(TimeoutError):
            await _query(BusyPool(), "SELECT 1")

    monkeypatch.setattr(portal_sql, "ACQUIRE_TIMEOUT", .02)
    asyncio.run(run())


def test_stuck_query_discards_connection(monkeypatch):
    async def run():
        conn, pool = FakeConnection(), None
        pool = FakePool(conn)
        with pytest.raises(TimeoutError):
            await _query(pool, "SELECT 1")
        assert conn.closed and pool.released

    monkeypatch.setattr(portal_sql, "SQL_TIMEOUT", .02)
    asyncio.run(run())


def test_cancelled_transaction_closes_connection_without_committing():
    async def run():
        conn, pool = FakeConnection(), None
        pool = FakePool(conn)
        async def write(cursor): await cursor.execute("UPDATE zone_config SET version=version+1")
        task = asyncio.create_task(_retry_write(pool, write, retry=True))
        await conn.entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert conn.closed and pool.released and not conn.committed

    asyncio.run(run())


def test_pools_report_their_use_and_how_long_callers_waited(monkeypatch):
    """用真正的 aiomysql 连接池，只把建连接换成假的：升级 aiomysql 后内部改名，这条会先红。"""
    class Connection:
        closed, last_usage = False, 0.0
        _reader = SimpleNamespace(at_eof=lambda: False, exception=lambda: None, eof_received=False)

        def get_transaction_status(self): return False
        def close(self): self.closed = True

    async def connect(**_options):
        return Connection()

    async def run():
        monkeypatch.setattr(aiomysql.pool, "connect", connect)
        pools = [portal_sql.track_pool("rank", await aiomysql.create_pool(minsize=0, maxsize=1)) for _ in range(2)]
        async with portal_sql.connection(pools[0]):
            waiter = asyncio.create_task(portal_sql.connection(pools[0]).__aenter__())
            await asyncio.sleep(.05)
            text = render()
            for name, value in (("pools", 2), ("max_open_connections", 2), ("open_connections", 1), ("in_use_connections", 1),
                                ("idle_connections", 0), ("wait_count_total", 0)):
                assert f'mmorpg_sql_pool_{name}{{sql_client="rank",pool="primary"}} {value}\n' in text
        await waiter
        labels = {"sql_client": "rank", "pool": "primary"}
        assert portal_sql._WAITS.value(**labels) == 1 and portal_sql._WAIT_SECONDS.value(**labels) >= .04

    asyncio.run(run())
