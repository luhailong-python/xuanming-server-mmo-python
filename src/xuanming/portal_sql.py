"""Bound SQL pool waits and discard uncertain connections on cancellation."""

import asyncio
import time
import weakref
from contextlib import asynccontextmanager

from .metrics import Counter, Gauge, on_scrape

ACQUIRE_TIMEOUT = 3.0
SQL_TIMEOUT = 10.0
# 写进每个池的 init_command：不严格时超长、越界的写入会被静默截断，不能指望服务器配的缺省值。
STRICT_MODE = "sql_mode=CONCAT(@@sql_mode, ',STRICT_TRANS_TABLES')"

_LABELS = ("sql_client", "pool")
_POOLS = Gauge("mmorpg_sql_pool_pools", "Number of SQL connection pools in this pool class.", _LABELS)
_MAX_OPEN = Gauge("mmorpg_sql_pool_max_open_connections", "Sum of the connection caps of the pools in this class.", _LABELS)
_OPEN = Gauge("mmorpg_sql_pool_open_connections", "Sum of established connections (in use + idle) over the pools in this class.", _LABELS)
_IN_USE = Gauge("mmorpg_sql_pool_in_use_connections", "Sum of connections currently in use over the pools in this class.", _LABELS)
_IDLE = Gauge("mmorpg_sql_pool_idle_connections", "Sum of idle connections over the pools in this class.", _LABELS)
_WAITS = Counter("mmorpg_sql_pool_wait_count_total", "Total number of connections waited for, summed over the pools in this class.", _LABELS)
_WAIT_SECONDS = Counter("mmorpg_sql_pool_wait_duration_seconds_total",
                        "Total time blocked waiting for a new connection, summed over the pools in this class.", _LABELS)
_tracked: dict[tuple[str, str], weakref.WeakSet] = {}


def track_pool(sql_client: str, pool, name: str = "primary"):
    """把一个 aiomysql 连接池登记到 ``mmorpg_sql_pool_*`` 并原样返回；同一类有好几个池时合计。"""
    labels = {"sql_client": sql_client, "pool": name}
    _tracked.setdefault((sql_client, name), weakref.WeakSet()).add(pool)
    _WAITS.inc(0, **labels)
    _WAIT_SECONDS.inc(0, **labels)
    take = pool._acquire

    async def measured():
        if pool.freesize or pool.size < pool.maxsize:
            return await take()
        started = time.monotonic()
        try:
            return await take()
        finally:
            _WAITS.inc(**labels)
            _WAIT_SECONDS.inc(time.monotonic() - started, **labels)

    pool._acquire = measured
    return pool


def _collect_pools() -> None:
    for (sql_client, name), pools in _tracked.items():
        labels = {"sql_client": sql_client, "pool": name}
        size, idle = sum(pool.size for pool in pools), sum(pool.freesize for pool in pools)
        _POOLS.set(len(pools), **labels)
        _MAX_OPEN.set(sum(pool.maxsize for pool in pools), **labels)
        _OPEN.set(size, **labels)
        _IDLE.set(idle, **labels)
        _IN_USE.set(size - idle, **labels)


on_scrape(_collect_pools)


@asynccontextmanager
async def connection(pool):
    acquire = pool.acquire()
    async with asyncio.timeout(ACQUIRE_TIMEOUT):
        conn = await acquire.__aenter__()
    try:
        try:
            async with asyncio.timeout(SQL_TIMEOUT):
                yield conn
        except BaseException:
            # A cancelled/failed command or commit can leave unread packets or
            # an open transaction. Never put that connection back in the pool;
            # server-side disconnect rolls back any uncommitted transaction.
            conn.close()
            raise
    finally:
        await acquire.__aexit__(None, None, None)
