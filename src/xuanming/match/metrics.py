"""match 的指标，名字和标签与 Go ``internal/metrics`` 相同。

Python 版按整池分工（``work_owner.pool_shard``），池不再往下拆，所以 ``match_pool_owned`` 只有 ``role="pool"``，取值是归本副本的
片数。全部副本加起来是 64；一直是 0 就是没有副本在撮合（告警 MatchPoolsUnowned）。
"""

from ..metrics import Counter, Gauge, Histogram, LoopClock
from . import model
from .pool_group import LEVEL_GLOBAL, LEVEL_GROUP, LEVEL_ZONE, PoolGroup

LOOPS = LoopClock("match_loop_last_run_unixtime", "Unix time at which a match background loop last finished a pass, by loop.", ("point",))
OUTBOX_LOOP = LoopClock(
    "match_outcome_outbox_last_run_unixtime", "Unix time at which the terminal outcome outbox delivery loop last finished a pass.")
OUTBOX_OLDEST = Gauge(
    "match_outcome_outbox_oldest_pending_age_seconds",
    "Seconds since the oldest personal settlement that is not yet in the inbox was archived, among the 10000 due first (kind=first); "
    "0 when there is no backlog.", ("kind",))

POOL_ROUND_SECONDS = Histogram(
    "match_pool_round_seconds", "Duration of one pooled matchmaking round.", buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 3, 5))
POOL_OWNED = Gauge(
    "match_pool_owned", "Shards of the matchmaking pools this replica owns, out of 64 across all stable replicas.", ("role",))
POOL_CLAIMS = Counter(
    "match_pool_claim_total",
    "Formation commit results of pooled matchmaking by mode, level (scope tier: zone|group|global), pass (data center stage: "
    "local|cross) and outcome (committed|conflict|no_node|no_slot|party_ended).", ("mode", "level", "pass", "outcome"))
_LEVELS = {LEVEL_ZONE: "zone", LEVEL_GROUP: "group", LEVEL_GLOBAL: "global"}
_MODES = {value: name.removeprefix("MODE_").lower() for name, value in vars(model).items() if name.startswith("MODE_")}


def pool_claim(mode: int, group: PoolGroup | None, outcome: str) -> None:
    """``group`` 为空是这一轮没有空位、连组都没凑。"""
    level = _LEVELS[group.level] if group else "zone"
    POOL_CLAIMS.inc(mode=_MODES.get(mode, "other"), level=level, outcome=outcome,
                    **{"pass": "cross" if group and group.cross else "local"})


SEASON_OVERDUE = Gauge(
    "match_ranked_season_overdue_seconds",
    "Seconds since an unfinished ranked season passed its end, by part (open_next_season: ranked play stays closed until the next "
    "season opens; finish_old_season: honors and replays of the ended season).", ("part",))
RETENTION_FAILURES = Counter(
    "match_retention_purge_failures_total", "Failed rounds of a retention purge by purge; retried next round.",
    {"purge": ("spectator_intent", "battle_script_review", "completion_payload", "request_receipt")})
RETENTION_OLDEST = Gauge(
    "match_retention_oldest_unixtime",
    "Time (Unix seconds) of the oldest row still waiting for its retention purge; the read time when there is none.", ("purge",))
RETENTION_MAX_AGE = Gauge("match_retention_max_age_seconds", "Retention period in effect on this replica, in seconds.", ("purge",))
TX_ROLLED_BACK = Counter(
    "match_tx_rolled_back_total",
    "Match transactions rolled back by a conflict and safe to rerun, by cause (1213 deadlock, 1205 lock wait timeout, 9007 write "
    "conflict).", {"cause": ("1213", "1205", "9007")})
ADMIN_UNAPPROVED = Counter(
    "match_admin_unapproved_command_total",
    "ResolveStrandedFormation ABORT calls accepted without a dual-control approval record (only while "
    "manual_resolution_allow_unapproved is on).")
