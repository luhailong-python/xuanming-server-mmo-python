"""把帮会的几条场景用例改用真正的 ``SqlGuildStore`` 语句再跑一遍（表建在内存 sqlite 上），防止两种存储各走各的。

行锁、隔离级别和真正的并发这里验不了。
"""

import itertools
import re

import guild_war_harness
import pytest
import sqlite_mysql
import test_guild_economy_trials as scenarios
import test_guild_war
import test_guild_war_roster

from xuanming.data import ConfigTables
from xuanming.guild.model import GuildTableCatalog
from xuanming.guild.sql_store import SQL_UPSERT_COUNTER_WITH_LIMIT, SqlGuildStore

CATALOG = GuildTableCatalog.from_config_tables(ConfigTables())
WAR_CASES = [
    case
    for module in (test_guild_war, test_guild_war_roster)
    for case in vars(module).values()
    if getattr(case, "is_war_case", False)
]


@pytest.fixture
def sql_store(monkeypatch):
    execute = sqlite_mysql._Cursor.execute

    async def guild_execute(self, sql, args=()):
        if sql.startswith("SET TRANSACTION"):
            return
        if sql == SQL_UPSERT_COUNTER_WITH_LIMIT:
            # 超限时 MySQL 一列都没改、报 0 行；sqlite 照报 1 行，要让它真的不改。
            *_, delta, limit, _, _, _, _ = args
            sql, args = f"{sql} WHERE `used_count`+%s<=%s", (*args, delta, limit)
        await execute(self, re.sub(r"VALUES\(`(\w+)`\)", r"excluded.`\1`", sql), args)

    async def rollback(self):  # 只读路径没有开事务也会回滚一次，MySQL 允许
        if self.pool.db.in_transaction:
            self.pool.db.execute("ROLLBACK")

    monkeypatch.setattr(sqlite_mysql._Cursor, "execute", guild_execute)
    monkeypatch.setattr(sqlite_mysql._Connection, "rollback", rollback)

    def make(protocol, *, clock_ms):
        pool = sqlite_mysql.SqlitePool("guild")
        pool.db.create_function("LEAST", 2, min)
        ids = itertools.count(1_000)

        async def next_id() -> int:
            return next(ids)

        return SqlGuildStore(pool, protocol, catalog=CATALOG, guild_ids=next_id, op_ids=next_id, clock_ms=clock_ms)

    monkeypatch.setattr(scenarios, "MemoryGuildStore", make)
    monkeypatch.setattr(guild_war_harness, "MemoryGuildStore", make)


@pytest.mark.parametrize(
    "scenario",
    (
        scenarios.test_donate_idempotency_scene_debit_ledger_proof_and_rejection_refund,
        scenarios.test_emblem_unlock_in_flight_guard_pushes_and_wears_the_new_emblem,
        scenarios.test_emblem_charged_after_disband_is_refunded_exactly_once,
        scenarios.test_emblem_refund_waits_out_a_frozen_role_and_disband_aborts_an_uncharged_purchase,
        scenarios.test_guild_trial_cancel_activity_battle_and_reply_signature_verification,
        scenarios.test_trial_stuck_before_launch_is_closed_and_ended_trials_are_purged_as_a_group,
        scenarios.test_opening_a_new_activity_period_drops_only_stale_older_periods,
        scenarios.test_removed_role_purge_runs_in_batches_and_keeps_committed_ones,
        scenarios.test_owed_trial_rewards_of_a_full_player_do_not_starve_the_rest,
        scenarios.test_a_late_duplicate_gets_the_first_result_instead_of_a_rejection,
        scenarios.test_landing_digest_marks_every_page_that_changed,
        scenarios.test_retention_cleanup_drops_finished_history_in_batches,
        scenarios.test_an_offline_players_op_waits_and_is_abandoned_only_when_provably_unseen,
        scenarios.test_an_offline_members_op_is_parked_and_sent_when_he_lands,
        *WAR_CASES,
    ),
    ids=lambda scenario: scenario.__name__,
)
def test_scenario_on_real_sql(sql_store, scenario):
    scenario()
