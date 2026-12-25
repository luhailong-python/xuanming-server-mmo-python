"""建表工具 ``xuanming.ops.schemamigrate``：解析、比对实库、补表补列、TiDB 布局，以及常驻服务启动时的只读核对。

库是内存替身：按收到的建表语句回答 ``information_schema``。真 MySQL / TiDB 上的 DDL 没有在这里验证。
"""

from __future__ import annotations

import asyncio
import re
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path

import pymysql
import pytest

from sqlite_mysql import SqlitePool
from xuanming.data_service.shards import require_shard_row, shard_schema
from xuanming.mall_game.models import STORAGE_CONTRACT
from xuanming.ops import schemamigrate
from xuanming.ops.schemamigrate import (
    KNOWN_SCHEMA_FILES,
    PRESPLIT_TABLES,
    SchemaNotReadyError,
    SchemaValidationError,
    apply_plan,
    parse_schema_file,
    parse_schema_sql,
    plan_migrations,
    require_schema,
    split_statements,
)

CONFIG_DIR = Path(__file__).resolve().parents[1] / "config"


class FakeDb:
    """一个库：执行过的写语句记在 writes 里，表结构从建表语句解析出来。"""

    def __init__(self, live_sql: str = "", *, tidb: bool = False) -> None:
        self.tables = {t.table_name: t for t in parse_schema_sql(live_sql, db_name="live").tables} if live_sql else {}
        self.tidb = tidb
        self.check_switch: object = 1
        self.attributes: dict[str, str] = {}
        self.writes: list[str] = []
        self.delay_sec = 0.0
        self.error: Exception | None = None
        self.fail_on: dict[str, Exception] = {}  # 语句开头 -> 执行它时抛的错
        self.lock_reply: object = 1
        self.ledger: list[dict] | None = None  # 台账表；None = 还没建
        self.killed: list[str] = []

    @asynccontextmanager
    async def acquire(self):
        yield self

    def cursor(self):
        return _Cursor(self)

    async def commit(self) -> None:
        pass


class _Cursor:
    def __init__(self, db: FakeDb) -> None:
        self.db, self.rows = db, []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return None

    async def fetchone(self):
        return self.rows[0] if self.rows else None

    async def fetchall(self):
        return list(self.rows)

    async def execute(self, sql: str, args=None) -> None:
        db, tables = self.db, self.db.tables.values()
        await asyncio.sleep(db.delay_sec)
        if db.error is not None:
            raise db.error
        for start, error in db.fail_on.items():
            if sql.startswith(start):
                raise error
        self.rows = []
        if sql == "SELECT VERSION()":
            self.rows = [("8.0.11-TiDB-v8.5.0" if db.tidb else "8.0.36",)]
        elif sql == "SELECT DATABASE()":
            self.rows = [("Game",)]
        elif sql == "SELECT @@GLOBAL.tidb_enable_check_constraint":
            self.rows = [(db.check_switch,)]
        elif sql.startswith("SELECT GET_LOCK"):
            assert args == ("mmorpg_db_migrate:Game", 10)
            self.rows = [(db.lock_reply,)]
        elif sql.startswith("SELECT RELEASE_LOCK"):
            self.rows = [(1,)]
        elif sql == "SELECT CONNECTION_ID()":
            self.rows = [(77,)]
        elif sql.startswith("SET SESSION lock_wait_timeout"):
            pass
        elif sql.startswith("KILL QUERY"):
            db.killed.append(sql)
        elif "schema_migrations" in sql:
            self._ledger(sql, args)
        elif "information_schema.COLUMNS" in sql:
            self.rows = [(t.table_name, c.name, c.base_type) for t in tables for c in t.columns]
            self.rows += [("schema_migrations", "version", "bigint unsigned")] if db.ledger is not None else []
        elif "information_schema.STATISTICS" in sql:
            for t in tables:
                self.rows += [(t.table_name, "PRIMARY", 0, c) for c in t.primary_key]
                self.rows += [(t.table_name, i.name, 0 if i.unique else 1, c) for i in t.indexes for c in i.columns]
        elif "information_schema.PARTITIONS" in sql:
            self.rows = [(t.table_name, "HASH", f"`{t.partition[0]}`", t.partition[1]) for t in tables if t.partition]
        elif "TIDB_PK_TYPE<>" in sql:
            self.rows = [(t.table_name,) for t in tables if "NONCLUSTERED" in t.sql]
        elif "TIDB_PK_TYPE" in sql:
            self.rows = [(t.table_name, "NONCLUSTERED" if "NONCLUSTERED" in t.sql else "CLUSTERED") for t in tables]
        elif "information_schema.attributes" in sql:
            table_id, pattern = args
            self.rows = [(int(db.attributes.get(table_id) == pattern.strip("%")),)]
        else:
            db.writes.append(sql)
            if sql.startswith("CREATE TABLE"):
                for table in parse_schema_sql(sql, db_name="live").tables:
                    db.tables[table.table_name] = table
            elif match := re.match(r"ALTER TABLE `(\w+)` ADD COLUMN `(\w+)` (.*)", sql):
                table = db.tables[match.group(1)]
                column = schemamigrate.ColumnSpec(match.group(2), match.group(3))
                db.tables[match.group(1)] = replace(table, columns=(*table.columns, column))
            elif match := re.match(r"ALTER TABLE `(\w+)` ATTRIBUTES '(.*)'", sql):
                db.attributes[f"schema/game/{match.group(1)}"] = match.group(2)
            elif sql.startswith("SPLIT TABLE"):
                self.rows = [(15, 1.0)]
            else:
                assert sql.startswith(("SET SESSION ", "INSERT IGNORE INTO ")), sql

    def _ledger(self, sql: str, args) -> None:
        rows = self.db.ledger
        if sql.startswith("CREATE TABLE IF NOT EXISTS `schema_migrations`"):
            self.db.ledger = rows or []
        elif sql.startswith("SELECT version,name,started_at"):
            self.rows = [(row["version"], row["name"], "2026-12-24") for row in rows if row["dirty"]][:1]
        elif sql.startswith("SELECT COALESCE(MAX(version),0)+1"):
            self.rows = [(max((row["version"] for row in rows), default=0) + 1,)]
        elif sql.startswith("INSERT INTO schema_migrations"):
            rows.append(dict(version=args[0], name=args[1], checksum=args[2], dirty=1))
        else:
            assert sql.startswith("UPDATE schema_migrations SET dirty=0,finished_at=NOW() WHERE version=%s")
            (row,) = [row for row in rows if row["version"] == args[0]]
            row["dirty"] = 0


def run(coro):
    return asyncio.run(coro)


# -- 解析 ---------------------------------------------------------------------


def test_every_schema_file_parses_and_is_registered():
    plan = plan_migrations(CONFIG_DIR)
    assert {db.source_file for db in plan.databases} == set(KNOWN_SCHEMA_FILES) and len(KNOWN_SCHEMA_FILES) == 17
    assert plan.digest == plan_migrations(CONFIG_DIR).digest and len(plan.digest) == 64

    # 不同写法的 DDL：列内联主键、无反引号的单行、唯一键。
    zone_config, zone_whitelist = (
        {t.table_name: t for t in plan.by_db("portal").tables}[name] for name in ("zone_config", "zone_whitelist")
    )
    assert zone_config.primary_key == ("zone_id",)
    assert any(index.name == "uk_zone_account" and index.unique for index in zone_whitelist.indexes)
    data_service = {t.table_name: t for t in plan.by_db("data_service").tables}
    assert data_service["account_directory"].primary_key == ("account",)
    assert data_service["player_route"].primary_key == ("route_shard", "player_id")


def test_shared_tables_are_declared_identically():
    declared: dict[str, set] = {}
    for table in plan_migrations(CONFIG_DIR).tables:
        shape = (tuple((c.name, c.base_type) for c in table.columns), table.primary_key, table.indexes, table.partition)
        declared.setdefault(table.table_name, set()).add(shape)
    assert [name for name, shapes in declared.items() if len(shapes) > 1] == []


def test_seed_rows_match_what_the_services_check():
    plan = plan_migrations(CONFIG_DIR)
    (mall_seed,) = plan.by_db("mall_game").seeds
    assert STORAGE_CONTRACT in mall_seed
    (route_seed,) = plan.by_db("data_service").seeds
    assert "`route_meta`" in route_seed and "VALUES (1, " in route_seed


def test_plan_migrations_db_filter_and_unknown_db():
    single = plan_migrations(CONFIG_DIR, db_filter="chat")
    assert [db.db_name for db in single.databases] == ["chat"]
    assert plan_migrations(CONFIG_DIR, db_filter="chat_schema.sql").digest == single.digest
    assert [db.db_name for db in plan_migrations(CONFIG_DIR, db_filter=["portal", "db"]).databases] == ["db", "portal"]
    with pytest.raises(SchemaValidationError, match="unknown database"):
        plan_migrations(CONFIG_DIR, db_filter="does_not_exist")


@pytest.mark.parametrize(
    ("bad_sql", "error_pattern"),
    [
        (
            "CREATE TABLE IF NOT EXISTS dup_t (id BIGINT PRIMARY KEY); "
            "CREATE TABLE IF NOT EXISTS dup_t (id BIGINT PRIMARY KEY);",
            "duplicate table",
        ),
        ("CREATE TABLE IF NOT EXISTS dup_col (id BIGINT PRIMARY KEY, id INT);", "duplicate column"),
        ("CREATE TABLE IF NOT EXISTS no_pk (id BIGINT NOT NULL);", "missing PRIMARY KEY"),
        ("CREATE TABLE IF NOT EXISTS bad_pk (id BIGINT NOT NULL, PRIMARY KEY (ghost));", "unknown column"),
        ("CREATE TABLE IF NOT EXISTS bad_idx (id BIGINT PRIMARY KEY, INDEX idx_x (ghost));", "unknown column"),
        ("DROP TABLE IF EXISTS evil;", "expected CREATE TABLE"),
        ("INSERT INTO t VALUES (1);", "expected CREATE TABLE"),
        ("CREATE TABLE IF NOT EXISTS broken (id BIGINT PRIMARY KEY", "unbalanced parentheses"),
        ("CREATE TABLE IF NOT EXISTS trailing_comma (id BIGINT PRIMARY KEY,);", "trailing comma"),
        (
            "CREATE TABLE IF NOT EXISTS a (id BIGINT PRIMARY KEY) CREATE TABLE IF NOT EXISTS b (id BIGINT PRIMARY KEY);",
            "missing semicolon",
        ),
    ],
)
def test_parse_schema_sql_rejects_malformed_or_duplicate(bad_sql: str, error_pattern: str):
    with pytest.raises(SchemaValidationError, match=error_pattern):
        parse_schema_sql(bad_sql, db_name="test_db", source_file="test_schema.sql")


# -- 迁移 ---------------------------------------------------------------------


def test_apply_creates_missing_tables_once():
    plan = plan_migrations(CONFIG_DIR, db_filter="chat")
    policy, total = next(t for t in plan.tables if t.table_name == "chat_policy"), len(plan.tables)
    db = FakeDb(policy.sql + ";")

    dry = run(apply_plan(db, plan, dry_run=True))
    assert (dry.applied, dry.skipped, len(dry.pending), dry.manual) == ((), ("chat_policy",), total - 1, ())
    assert db.writes == []

    applied = run(apply_plan(db, plan))
    assert applied.applied == dry.pending and applied.pending == ()
    assert len(db.writes) == total - 1 and all(sql.startswith("CREATE TABLE IF NOT EXISTS ") for sql in db.writes)

    db.writes.clear()
    again = run(apply_plan(db, plan))
    assert again.applied == () and len(again.skipped) == total and db.writes == []

    offline = run(apply_plan(None, plan, dry_run=True))
    assert len(offline.pending) == total
    with pytest.raises(ValueError, match="pool is required"):
        run(apply_plan(None, plan))


def test_only_one_migration_runs_on_a_database():
    plan = plan_migrations(CONFIG_DIR, db_filter="chat")
    for reply, error in ((0, schemamigrate.MigrationLockBusy), (None, RuntimeError)):
        db = FakeDb()
        db.lock_reply = reply
        with pytest.raises(error, match="mmorpg_db_migrate:Game"):
            run(apply_plan(db, plan))
        assert db.writes == [] and db.ledger is None
    run(apply_plan(db, plan, dry_run=True))  # 只看不改的不取锁


def test_an_unfinished_migration_is_recorded_and_stops_everything_until_a_human_clears_it():
    plan = parse_schema_file(CONFIG_DIR / "friend_schema.sql")
    db = FakeDb()
    db.fail_on[plan.tables[1].idempotent_sql] = pymysql.err.OperationalError(1205, "Lock wait timeout exceeded")
    with pytest.raises(pymysql.err.OperationalError):
        run(apply_plan(db, plan))
    assert [(row["version"], row["dirty"], row["checksum"]) for row in db.ledger] == [(1, 1, plan.digest)]

    db.fail_on, db.writes = {}, []
    for blocked in (apply_plan(db, plan), apply_plan(db, plan, dry_run=True)):
        with pytest.raises(RuntimeError, match="version=1 .*did not finish.*set dirty=0"):
            run(blocked)
    with pytest.raises(SchemaNotReadyError, match="did not finish"):  # 服务也不带着半套表起来
        run(require_schema(db, "friend"))
    assert db.writes == []

    db.ledger[0]["dirty"] = 0
    run(apply_plan(db, plan))
    run(require_schema(db, "friend"))
    assert [(row["version"], row["dirty"]) for row in db.ledger] == [(1, 0), (2, 0)]
    run(apply_plan(db, plan))
    assert len(db.ledger) == 2  # 没有改动就不记


def test_a_statement_that_outlives_the_client_is_killed_on_the_server(monkeypatch):
    monkeypatch.setattr(schemamigrate, "DDL_TIMEOUT_SEC", 0.05)

    async def hangs(self, sql, args=None):
        if sql.startswith("CREATE TABLE IF NOT EXISTS slow"):
            await asyncio.sleep(60)
        await execute(self, sql, args)

    execute = _Cursor.execute
    monkeypatch.setattr(_Cursor, "execute", hangs)
    plan = parse_schema_sql("CREATE TABLE slow (id BIGINT NOT NULL, PRIMARY KEY (id));", db_name="s")
    db = FakeDb()
    with pytest.raises(TimeoutError):
        run(apply_plan(db, plan))
    assert db.killed == ["KILL QUERY 77"] and db.ledger[0]["dirty"] == 1

    async def interrupted():
        task = asyncio.create_task(apply_plan(db, plan))
        await asyncio.sleep(0.02)
        task.cancel()
        await task

    db = FakeDb()
    monkeypatch.setattr(schemamigrate, "DDL_TIMEOUT_SEC", 60)
    with pytest.raises(asyncio.CancelledError):
        run(interrupted())
    assert db.killed == ["KILL QUERY 77"]


def test_the_command_exits_with_3_when_another_migration_is_running(monkeypatch):
    async def busy(_args):
        raise schemamigrate.MigrationLockBusy("another migration holds it")

    monkeypatch.setattr(schemamigrate, "_run_cli_async", busy)
    assert schemamigrate.main(["--host", "h", "--config", "x"]) == 3
    monkeypatch.undo()
    # 账号目录分几个库由配置决定，只给一个库名建不出来
    assert schemamigrate.main(["--host", "h", "--db", "data_service", "--database", "d"]) == 1


def test_apply_makes_a_plain_create_table_idempotent():
    db = FakeDb()
    plan = parse_schema_sql("CREATE TABLE plain_t (id BIGINT NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB;", db_name="plain")
    assert run(apply_plan(db, plan)).applied == ("plain_t",)
    assert db.writes == ["CREATE TABLE IF NOT EXISTS plain_t (id BIGINT NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB"]


DECLARED = """CREATE TABLE IF NOT EXISTS t (
  id BIGINT UNSIGNED NOT NULL, state INT NOT NULL, due BIGINT NOT NULL DEFAULT 0 COMMENT 'pb:9', name VARCHAR(64) NOT NULL,
  PRIMARY KEY (id), UNIQUE KEY uk_t (name), INDEX idx_t_0 (state, id)
);
INSERT IGNORE INTO t (id) VALUES (1);"""


def live(old: str, new: str) -> str:
    sql = DECLARED.replace(old, new)
    assert sql != DECLARED
    return sql.split("INSERT")[0]


def test_apply_adds_missing_columns_and_writes_seed_rows():
    db = FakeDb(live(" due BIGINT NOT NULL DEFAULT 0 COMMENT 'pb:9',", ""))
    report = run(apply_plan(db, parse_schema_sql(DECLARED, db_name="t")))
    assert report.applied == ("t.due",) and report.manual == ()
    assert db.writes == [
        "ALTER TABLE `t` ADD COLUMN `due` BIGINT NOT NULL DEFAULT 0 COMMENT 'pb:9'",
        "INSERT IGNORE INTO t (id) VALUES (1)",
    ]


@pytest.mark.parametrize(
    ("live_sql", "expected"),
    [
        (live("state INT", "state BIGINT"), "column t.state is bigint, declared int"),
        (live("id BIGINT UNSIGNED", "id BIGINT"), "column t.id is bigint, declared bigint unsigned"),
        (live("VARCHAR(64)", "VARCHAR(32)"), "column t.name is varchar(32), declared varchar(64)"),
        (live("PRIMARY KEY (id)", "PRIMARY KEY (id, state)"), "primary key of t is (id,state), declared (id)"),
        (live(", INDEX idx_t_0 (state, id)", ""), "missing index t.idx_t_0: ALTER TABLE `t` ADD INDEX `idx_t_0` (`state`,`id`)"),
        (live("idx_t_0 (state, id)", "idx_t_0 (state)"), "index t.idx_t_0 is (state), declared (state,id)"),
        (live("UNIQUE KEY uk_t", "INDEX uk_t"), "index t.uk_t is (name), declared unique (name)"),
    ],
)
def test_what_migration_cannot_fix_is_reported_and_blocks_startup(live_sql, expected, monkeypatch, tmp_path):
    plan = parse_schema_sql(DECLARED, db_name="t")
    db = FakeDb(live_sql)
    report = run(apply_plan(db, plan))
    assert len(report.manual) == 1 and report.manual[0].startswith(expected)
    assert db.writes == []  # 有要人处理的差异就不再往下写种子行

    (tmp_path / "t_schema.sql").write_text(DECLARED, "utf-8")
    monkeypatch.setattr(schemamigrate, "_default_schema_dir", lambda: tmp_path)
    with pytest.raises(SchemaNotReadyError, match=re.escape(expected)):
        run(require_schema(db, "t"))
    assert db.writes == []


# -- 账号目录分片 --------------------------------------------------------------


def test_a_directory_shard_knows_which_slot_it_is_and_only_slot_zero_has_the_global_tables():
    whole = parse_schema_file(CONFIG_DIR / "data_service_schema.sql")
    first, other = (shard_schema(whole, slot, 4) for slot in (0, 1))
    assert first.tables == whole.tables
    assert {t.table_name for t in whole.tables} - {t.table_name for t in other.tables} == {"zone_merged_into", "data_service_id_counter"}

    async def main():
        pool = SqlitePool()
        await pool.apply_schema("data_service", lambda plan: shard_schema(plan, 1, 4))
        await require_shard_row(pool, 1, 4)
        for slot, shards in ((1, 64), (2, 4), (0, 1)):  # 片数或片号配错：拒绝，不能把玩家路由到别的库
            with pytest.raises(RuntimeError, match="shard count cannot change"):
                await require_shard_row(pool, slot, shards)
        pool.db.execute("DELETE FROM directory_shard")
        with pytest.raises(RuntimeError, match="says None"):
            await require_shard_row(pool, 1, 4)

    run(main())


# -- TiDB 布局 ----------------------------------------------------------------

PARTITIONED = """CREATE TABLE IF NOT EXISTS guild_asset_op (op_id BIGINT NOT NULL, player_id BIGINT NOT NULL,
  PRIMARY KEY (op_id, player_id) /*T![clustered_index] CLUSTERED */) ENGINE=InnoDB /*T! PARTITION BY HASH(`player_id`) PARTITIONS 64 */;"""
ROLE_FENCE = "CREATE TABLE IF NOT EXISTS role_fence (player_id BIGINT NOT NULL, PRIMARY KEY (player_id));"


def test_tidb_layout_is_set_up_and_repeatable():
    plan = parse_schema_sql(PARTITIONED + "\n" + ROLE_FENCE, db_name="g")
    db = FakeDb(tidb=True)
    assert run(apply_plan(db, plan)).manual == ()
    assert db.writes[0] == "SET SESSION tidb_enable_clustered_index=ON"
    assert db.attributes == {
        "schema/game/guild_asset_op": "merge_option=allow",
        "schema/game/role_fence": "merge_option=deny",
    }
    splits = [sql for sql in db.writes if sql.startswith("SPLIT")]
    assert len(splits) == 1 and splits[0].startswith("SPLIT TABLE `role_fence` BY (576460752303423488), (1152921504606846976)")

    db.writes.clear()
    run(apply_plan(db, plan))
    assert db.writes == ["SET SESSION tidb_enable_clustered_index=ON", *splits]  # 属性已设就不再发 DDL

    mysql = FakeDb()
    run(apply_plan(mysql, plan))
    assert all(sql.startswith("CREATE TABLE") for sql in mysql.writes)


def test_tidb_layout_that_cannot_change_in_place_is_manual():
    plan = parse_schema_sql(PARTITIONED, db_name="g")
    for old, new, expected in (
        (" /*T! PARTITION BY HASH(`player_id`) PARTITIONS 64 */", "", "partitions of guild_asset_op are None"),
        ("PARTITIONS 64", "PARTITIONS 16", "partitions of guild_asset_op are ('player_id', 16)"),
        ("] CLUSTERED", "] NONCLUSTERED", "table guild_asset_op is not clustered"),
    ):
        report = run(apply_plan(FakeDb(PARTITIONED.replace(old, new), tidb=True), plan))
        assert len(report.manual) == 1 and report.manual[0].startswith(expected)
        assert run(apply_plan(FakeDb(PARTITIONED.replace(old, new)), plan)).manual == ()  # MySQL 不看这些

    stray = FakeDb("CREATE TABLE stray (id BIGINT, PRIMARY KEY (id) /*T![clustered_index] NONCLUSTERED */);", tidb=True)
    with pytest.raises(RuntimeError, match="stray"):
        run(apply_plan(stray, plan))


def test_tidb_must_enforce_checks_before_tables_with_checks_are_created():
    plan = parse_schema_sql("CREATE TABLE r (s INT NOT NULL, id BIGINT NOT NULL, PRIMARY KEY (s, id), CHECK (s = id % 64));", db_name="g")
    for switch, ok in ((1, True), ("ON", True), (0, False), ("OFF", False)):
        db = FakeDb(tidb=True)
        db.check_switch = switch
        if ok:
            assert run(apply_plan(db, plan)).applied
            continue
        with pytest.raises(RuntimeError, match="tidb_enable_check_constraint=ON"):
            run(apply_plan(db, plan))
        assert db.writes == []


def test_presplit_statements_cover_every_key_column():
    tables = {t.table_name: t for t in plan_migrations(CONFIG_DIR).tables}
    assert set(PRESPLIT_TABLES) - set(tables) == set()
    assert not [name for name in PRESPLIT_TABLES if tables[name].partition]
    item = split_statements(tables["player_inbox_item"])
    assert item[0].startswith("SPLIT TABLE `player_inbox_item` BY (4,0,0,0), (8,0,0,0)") and item[0].endswith("(60,0,0,0)")
    assert len(item) == 1 + len(tables["player_inbox_item"].indexes)
    assert all(i.columns[0] == "shard" for name in ("player_inbox_stream", "player_inbox_item", "player_inbox_audit")
               for i in tables[name].indexes)
    for statement in (s for name in PRESPLIT_TABLES for s in split_statements(tables[name])):
        assert statement.count("(") == 15


# -- 常驻服务启动时的核对 --------------------------------------------------------


def test_require_schema_only_reads():
    plan = parse_schema_file(CONFIG_DIR / "friend_schema.sql")
    db = FakeDb(";\n".join(t.sql for t in plan.tables) + ";")
    run(require_schema(db, "friend"))
    assert db.writes == []

    del db.tables["friend_block"]
    with pytest.raises(SchemaNotReadyError, match="missing table friend_block.*schemamigrate --db friend "):
        run(require_schema(db, "friend"))
    assert db.writes == []


def test_require_schema_refuses_on_error_timeout_or_failed_extra_check(monkeypatch):
    plan = parse_schema_file(CONFIG_DIR / "friend_schema.sql")
    db = FakeDb(";\n".join(t.sql for t in plan.tables) + ";")

    async def broken():
        raise RuntimeError("contract stamp mismatch")

    with pytest.raises(SchemaNotReadyError, match="contract stamp mismatch"):
        run(require_schema(db, "friend", broken))
    db.error = ConnectionError("gone away")
    with pytest.raises(SchemaNotReadyError, match="gone away.*schemamigrate --db friend "):
        run(require_schema(db, "friend"))
    db.error, db.delay_sec = None, 0.5
    monkeypatch.setattr(schemamigrate, "STARTUP_CHECK_TIMEOUT_SEC", 0.05)
    with pytest.raises(SchemaNotReadyError, match="TimeoutError"):
        run(require_schema(db, "friend"))


def test_no_service_creates_tables_itself():
    src = Path(__file__).resolve().parents[1] / "src" / "xuanming"
    # 只有建表命令、整库搬迁的台账和本机 sqlite 存档可以建表。
    allowed = {"ops/schemamigrate.py", "ops/dbmove.py", "data/id_segments.py", "data/player_store.py",
               "nodes/player_inbox.py", "scene_manager/owner_authority.py"}
    found = {
        path.relative_to(src).as_posix()
        for path in src.rglob("*.py")
        if re.search(r"CREATE TABLE IF NOT EXISTS|ALTER TABLE", path.read_text("utf-8-sig"))
    }
    assert found - allowed == set()
    owner_ddl = (src / "scene_manager/owner_authority.py").read_text("utf-8")
    assert "execute(DDL_" not in owner_ddl  # 常量给运维重放，进程里不执行
