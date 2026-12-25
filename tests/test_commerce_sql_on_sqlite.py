"""把交易、商城、邮件的场景用例改用真正的 SQL 存储语句再跑一遍（表建在内存 sqlite 上），防止两种存储各走各的。

行锁、隔离级别和真正的并发这里验不了。
"""

import asyncio
import inspect
import itertools
import re
from contextlib import asynccontextmanager

import pytest
import sqlite_mysql
import test_mail_service
import test_mall_game
import test_trade_economy_credit
import test_trade_mall_rmb
import test_trade_service

from xuanming.mail.sql_store import SqlMailStore
from xuanming.mall_game.models import AdminCaller, SkuTerms
from xuanming.mall_game.sql_store import SqlMallStore
from xuanming.trade.sql_store import _ASSET_OP_COLUMNS, SqlTradeStore, _scan_asset_op

# 直接翻内存存储的内部，或者起整套单进程运行时的，不在这里跑
SKIPPED = {
    "test_role_fence_participant_freeze_and_purge",
    "test_removed_role_credit_is_purged_in_batches_and_never_written_back",
    "test_forget_former_buyer_keeps_reviews_of_the_new_owner",
    "test_local_runtime_gate_tcp_economy_credit_rpcs_end_to_end",
    "test_cursor_pagination_protected_expired_read_delete_and_clear_read",
    "test_claim_and_asset_delivery_loop_with_real_scene_assets_and_sql_gate",
    "test_asset_loop_rejected_retry_and_sticky_partial_manual",
    "test_role_fence_prepare_apply_purge_and_client_guard",
    "test_asset_loop_offline_recovery_and_outcome_flip_alert",
    "test_mail_expiry_sweeper_report_only_and_delete_protection_invariants",
    "test_role_purge_runs_in_batches_until_nothing_is_left",
    "test_terminal_asset_ops_are_swept_but_pending_and_manual_never",
}
TRADE_MODULES = (test_trade_service, test_trade_economy_credit, test_trade_mall_rmb)
SCENARIOS = [
    scenario
    for module in (*TRADE_MODULES, test_mall_game, test_mail_service)
    for name, scenario in vars(module).items()
    if name.startswith("test_") and name not in SKIPPED
]
_REWRITES = [(re.compile(pattern, re.I | re.S), new) for pattern, new in (
    (r"\bVALUES\(`(\w+)`\)", r"excluded.`\1`"),
    (r"\bCHAR_LENGTH\(", "LENGTH("),
    (r"\bid BIGINT AUTO_INCREMENT PRIMARY KEY", "id INTEGER PRIMARY KEY"),
    (r"^DELETE FROM (\S+) WHERE (.*) LIMIT (\S+)$", r"DELETE FROM \1 WHERE rowid IN (SELECT rowid FROM \1 WHERE \2 LIMIT \3)"),
    (r"^\((SELECT .*?)\) UNION ALL \((SELECT .*?)\) (ORDER BY .*)$", r"SELECT * FROM (\1) UNION ALL SELECT * FROM (\2) \3"),
)]


class _DictCursor(sqlite_mysql._Cursor):
    def _row(self, row):
        return dict(zip((column[0] for column in self.cursor.description), super()._row(row)))


class _TradeStore(SqlTradeStore):
    def __init__(self, protocol, **options):
        super().__init__(_pool("trade", options.get("clock_ms")), protocol, **options)

    def get_asset_op_record(self, op_id: int):
        cursor = sqlite_mysql._Cursor(self._pool)
        cursor.cursor.execute(f"SELECT {_ASSET_OP_COLUMNS} FROM `trade_asset_op` WHERE `op_id`=?", (op_id,))
        return _scan_asset_op(self.protocol, cursor._row(cursor.cursor.fetchone()))


class _MailStore(SqlMailStore):
    def __init__(self, protocol, **options):
        ids = itertools.count(1001)

        async def next_id() -> int:
            return next(ids)

        options.setdefault("item_exists", lambda _: True)
        super().__init__(_pool("mail", options.get("clock_ms")), protocol, mail_ids=next_id, op_ids=next_id, **options)


def _pool(schema: str, clock_ms) -> sqlite_mysql.SqlitePool:
    pool = sqlite_mysql.SqlitePool(schema)
    now_ms = clock_ms or pool.now_ms  # 库的时钟跟着用例的钟走
    pool.db.create_function("now_ms", 0, lambda: int(now_ms()))
    pool.db.create_function("TIDB_CURRENT_TSO", 0, lambda: int(now_ms()) << 18)
    pool.db.create_function("UNHEX", 1, lambda text: None if text is None else bytes.fromhex(text))
    return pool


@pytest.fixture
def sql_stores(monkeypatch):
    execute = sqlite_mysql._Cursor.execute

    async def translated(self, sql, args=()):
        if sql.startswith("SET TRANSACTION"):
            return 0
        for pattern, new in _REWRITES:
            sql = pattern.sub(new, sql)
        return await execute(self, sql, args)

    @asynccontextmanager
    async def cursor(self, kind=None):
        yield (sqlite_mysql._Cursor if kind is None else _DictCursor)(self.pool)

    monkeypatch.setattr(sqlite_mysql._Cursor, "execute", translated)
    monkeypatch.setattr(sqlite_mysql._Connection, "cursor", cursor)
    for module in TRADE_MODULES:
        monkeypatch.setattr(module, "MemoryTradeStore", _TradeStore)
    monkeypatch.setattr(test_mail_service, "MemoryMailStore", _MailStore)
    monkeypatch.setattr(
        test_mall_game,
        "MemoryMallStore",
        lambda config, **options: SqlMallStore(_pool("mall_game", options.get("clock_ms")), config, **options),
    )


def test_mall_admin_command_keeps_who_proposed_and_who_approved(sql_stores):
    store = test_mall_game.MemoryMallStore(test_mall_game.make_config())
    approval = {"approvalId": "900000009", "proposer": "alice", "approver": "bob", "approvedAtMs": 1}
    terms = SkuTerms(1, "K-1", 600, "CNY", True, 0, 0, "档位", 1, 60)
    asyncio.run(store.admin_create_sku(AdminCaller("mall-admin", approval), "900000009", 71, terms, 5))
    rows = store._pool.db.execute("SELECT actor,request_id,proposer,approver FROM commerce_admin_command").fetchall()
    assert rows == [(b"mall-admin", b"900000009", b"alice", b"bob")]


@pytest.mark.parametrize("scenario", SCENARIOS, ids=lambda scenario: scenario.__name__)
def test_scenario_on_real_sql(sql_stores, monkeypatch, scenario):
    wants_patch = "monkeypatch" in inspect.signature(scenario).parameters
    scenario(**({"monkeypatch": monkeypatch} if wants_patch else {}))
