"""内存 sqlite 冒充 aiomysql 连接池，让真正的 ``SqlStore`` SQL 在没有 MySQL 的机器上也跑得到。

只翻译 data_service / db / player_inbox / gm_admin 用到的写法。行锁、隔离级别、真正的并发这里验不了，要真库（XUANMING_TEST_MYSQL）。
"""

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
import re
import sqlite3
import time

import pymysql

from xuanming.ops.schemamigrate import parse_schema_file

CONFIG = Path(__file__).resolve().parents[1] / "config"
_BINARY = re.compile(r"`?(\w+)`?\s+(?:VARBINARY|BINARY|MEDIUMBLOB|LONGBLOB|BLOB)\b", re.I)
_SIGNED = re.compile(r"`?(\w+)`?\s+BIGINT\b(?!\s+UNSIGNED)", re.I)
_REWRITES = [(re.compile(pattern, re.I), new) for pattern, new in (
    (r"/\*.*?\*/", ""),
    (r"CAST\(UNIX_TIMESTAMP\(NOW\(3\)\) ?\* ?1000 AS UNSIGNED\)|UNIX_TIMESTAMP\(CURRENT_TIMESTAMP\(3\)\) ?\* ?1000", "now_ms()"),
    (r"\s+FOR UPDATE\b", ""),
    (r"\s+FORCE INDEX \(PRIMARY\)", ""),
    (r"^DELETE (\w+) FROM \1\b", r"DELETE FROM \1"),
    (r"^INSERT IGNORE ", "INSERT OR IGNORE "),
    (r"\s+ON DUPLICATE KEY UPDATE (\w+) ?= ?\1$", " ON CONFLICT DO NOTHING"),
    (r"\s+ON DUPLICATE KEY UPDATE ", " ON CONFLICT DO UPDATE SET "),
    (r"\bVALUES\(([a-z_]\w*)\)", r"excluded.\1"),
    (r"\bIF\(", "IIF("),
    (r" IN \(\(", " IN (VALUES ("),
    (r"\bBINARY (`?\w+`?)(?=\s*(?:=|<>))", r"CAST(\1 AS BLOB)"),
    (r"^UPDATE (\S+) SET (.*) WHERE (.*) LIMIT (\S+)$", r"UPDATE \1 SET \2 WHERE rowid IN (SELECT rowid FROM \1 WHERE \3 LIMIT \4)"),
    (r"^DELETE FROM (\S+) WHERE (.*) LIMIT (\S+)$", r"DELETE FROM \1 WHERE rowid IN (SELECT rowid FROM \1 WHERE \2 LIMIT \3)"),
    (r"%s", "?"),
    (r"%%", "%"),
)]
_DDL_REWRITES = [(re.compile(pattern, re.I), new) for pattern, new in (
    (r"\s+COMMENT\s*=?\s*'[^']*'", ""),
    (r"\s+UNSIGNED\b", ""),
    (r"\bBIGINT AUTO_INCREMENT NOT NULL", "INTEGER"),
    (r"\s+(?:CHARACTER SET|COLLATE)\s+\w+", ""),
    (r"\)\s*ENGINE.*$", ")"),
    (r"\bUNIQUE KEY\s+`?\w+`?", "UNIQUE"),
    (r",\s*(?:INDEX|KEY)\s+`?\w+`?\s*\([^)]*\)", ""),
)]


class SqlitePool:
    """``pool.acquire()`` 的形状和 aiomysql 一样；同一时刻只借出一个连接。"""

    def __init__(self, schema: str = "") -> None:
        self._pending_schema = schema  # 第一次借连接时自动建这一份表
        self.db = sqlite3.connect(":memory:", isolation_level=None)
        self.db.create_function("now_ms", 0, self.now_ms)
        self.db.create_function("GREATEST", 2, max)
        self.db.create_function("UNHEX", 1, bytes.fromhex)  # sqlite 3.41 才自带
        self.db.create_function("MOD", 2, lambda value, divisor: value % divisor)  # 自带的按浮点算，63 位的 id 会算错
        self.locks: set[str] = set()  # 别的会话正持有的命名锁
        self.db.create_function("GET_LOCK", 2, lambda name, _timeout: int(name not in self.locks))
        self.db.create_function("RELEASE_LOCK", 1, lambda _name: 1)
        self.binary: set[str] = set()  # 这些列在 MySQL 里是二进制，读出来要是 bytes
        self.signed: set[str] = set()  # 有符号的列：负数就是负数；别的列读出负数，是 2^63 以上的无符号数
        self.clock_skew_ms = 0         # 用例把「库的现在」往后拨
        self.before_execute = None     # 用例在某条语句前注入故障：before_execute(sql) 抛错
        self._lock = asyncio.Lock()

    async def apply_schema(self, name: str, shape=lambda plan: plan) -> None:
        """建 ``config/<name>_schema.sql`` 里的表并写种子行（真库由 ``schemamigrate`` 做）。"""
        plan = shape(parse_schema_file(CONFIG / f"{name}_schema.sql"))
        async with self.acquire() as conn, conn.cursor() as cursor:
            for statement in (*(table.idempotent_sql for table in plan.tables), *plan.seeds):
                await cursor.execute(statement)

    def now_ms(self) -> int:
        return time.time_ns() // 1_000_000 + self.clock_skew_ms

    @asynccontextmanager
    async def acquire(self):
        if self._pending_schema:
            schema, self._pending_schema = self._pending_schema, ""
            await self.apply_schema(schema)
        async with self._lock:
            yield _Connection(self)

    def close(self) -> None:
        self.db.close()

    async def wait_closed(self) -> None:
        pass


class _Connection:
    def __init__(self, pool: SqlitePool) -> None:
        self.pool = pool

    async def begin(self) -> None:
        self.pool.db.execute("BEGIN")

    async def commit(self) -> None:
        if self.pool.db.in_transaction:
            self.pool.db.execute("COMMIT")

    async def rollback(self) -> None:
        self.close()

    def close(self) -> None:
        if self.pool.db.in_transaction:
            self.pool.db.execute("ROLLBACK")

    @asynccontextmanager
    async def cursor(self):
        yield _Cursor(self.pool)


class _Cursor:
    def __init__(self, pool: SqlitePool) -> None:
        self.pool, self.cursor = pool, pool.db.cursor()

    @property
    def rowcount(self) -> int:
        return self.cursor.rowcount

    async def execute(self, sql: str, args=()) -> int:
        await asyncio.sleep(0)
        if self.pool.before_execute is not None:
            self.pool.before_execute(sql)
        sql = sql.strip().rstrip(";")
        if re.match(r"(?:CREATE|ALTER) TABLE", sql, re.I):
            self.pool.binary.update(_BINARY.findall(sql))
            self.pool.signed.update(_SIGNED.findall(sql))
            for pattern, new in _DDL_REWRITES:
                sql = pattern.sub(new, sql)
        for pattern, new in _REWRITES:
            sql = pattern.sub(new, sql)
        try:
            self.cursor.execute(sql, [_to_sqlite(value) for value in args])
        except sqlite3.IntegrityError as error:
            raise pymysql.err.IntegrityError(1062, str(error)) from error
        return self.cursor.rowcount

    def _row(self, row):
        return tuple(_from_sqlite(value, column[0] in self.pool.binary, column[0] in self.pool.signed)
                     for value, column in zip(row, self.cursor.description))

    async def fetchone(self):
        row = self.cursor.fetchone()
        return self._row(row) if row is not None else None

    async def fetchall(self):
        return [self._row(row) for row in self.cursor.fetchall()]


def _to_sqlite(value):
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode()  # 只有账号这种文本会直接绑 bytes，二进制一律走 UNHEX
    if isinstance(value, int) and value >= 1 << 63:
        return value - (1 << 64)
    return value


def _from_sqlite(value, binary: bool, signed: bool):
    if binary and isinstance(value, str):
        return value.encode()
    if isinstance(value, int) and value < 0 and not signed:
        return value + (1 << 64)
    return value
