"""guild 的指标，名字和标签与 Go ``go/guild`` 相同。"""

import asyncio
import logging

from .. import portal_sql
from ..metrics import Counter, Gauge, LoopClock

logger = logging.getLogger(__name__)

ASSET_ORPHANS = Counter(
    "guild_asset_orphan_total",
    "Asset ops whose counterparty entry had nowhere to land when finalized, by kind and what. kind=emblem_unlock: the diamonds were "
    "charged but the emblem has nowhere to go, a refund is queued. kind=emblem_refund: that refund was not delivered either, the "
    "diamonds must be granted back by hand.", ("kind", "what"))
CLEANUP_LOOP = LoopClock("guild_asset_cleanup_last_run_unixtime", "Unix time at which the cleanup loop last finished a round.")
MERGED_ZONE_REFRESH = Counter(
    "guild_merged_zone_refresh_total",
    "Periodic reads of the merged zone mapping from data_service by result (ok|error). On error the previous mapping stays in use.",
    {"result": ("ok", "error")})
TRIAL_RESULT_OVERDUE = Gauge(
    "guild_trial_result_overdue",
    "In-flight battles the sweeper saw this round whose result is overdue and that have no result record yet.")
RESULT_LAG_PROBE = Counter(
    "guild_trial_result_consumer_lag_probe_total", "Trial result consumer group lag probe outcomes by result.",
    {"result": ("ok", "error")})
RESULT_RETENTION_GAP = Gauge(
    "guild_trial_result_consumer_retention_gap_messages",
    "Battle results deleted by topic retention before the trial result consumer group committed past them.")
RESULT_COMMIT_STALL = Gauge(
    "guild_trial_result_consumer_commit_stall_seconds",
    "Longest time any trial result partition with a backlog has gone without its committed offset advancing.")
_BACKLOG = {
    "guild_emblem_refund_owed": Gauge(
        "guild_asset_emblem_refund_owed_rows", "Backlog rows in the emblem buyout pending refund table (counted up to 10000)."),
    "guild_trial_reward_owed": Gauge("guild_trial_owed_rows", "Backlog rows in the owed item table (counted up to 10000)."),
    "guild_war_credit_owed": Gauge(
        "guild_war_credit_owed_rows", "Backlog rows in the guild war owed credit table (counted up to 10000)."),
}
_BACKLOG_INTERVAL_SEC = 60.0


def _prime() -> None:
    for kind, what in (("emblem_unlock", "guild_gone"), ("emblem_unlock", "emblem_unknown"), ("emblem_refund", "not_delivered")):
        ASSET_ORPHANS.inc(0, kind=kind, what=what)


async def watch_backlog(pool) -> None:
    """每分钟数一遍三张欠账表还有多少行，一张至多数一万行。"""
    _prime()
    while True:
        for table, gauge in _BACKLOG.items():
            try:
                async with portal_sql.connection(pool) as conn, conn.cursor() as cursor:
                    await cursor.execute(f"SELECT COUNT(*) FROM (SELECT 1 FROM {table} LIMIT 10000) AS owed")
                    gauge.set((await cursor.fetchone())[0])
                    await conn.rollback()
            except Exception:
                logger.warning("guild backlog of %s cannot be counted", table, exc_info=True)
        await asyncio.sleep(_BACKLOG_INTERVAL_SEC)
