"""rank 的指标，名字和标签与 Go ``internal/metrics`` 相同。"""

from ..metrics import Counter, Gauge

WRITES = Counter(
    "rank_write_total",
    "Final results of the SQL domain write APIs by operation and outcome. replay is the original receipt again; an unknown commit "
    "outcome counts as error.",
    {"operation": ("open", "submit", "freeze", "remove", "delete"), "outcome": ("ok", "replay", "rejected", "error")})
REWARD_DISPATCH = Counter(
    "rank_reward_dispatch_total",
    "Final results of the durable reward worker by outcome. abandoned is an explicit rejection after the reward expired or reached "
    "its attempt cap.", {"outcome": ("delivered", "unknown", "rejected", "invalid", "busy", "error", "abandoned")})
REWARD_SCANS = Counter("rank_reward_scan_total", "Scans for due rewards by outcome.", {"outcome": ("ok", "error")})
REWARD_DUE_DELAY = Gauge(
    "rank_reward_due_delay_seconds",
    "Delay of the oldest due reward past its next_attempt_ms in the last successful scan; 0 when nothing is due.")
ADMIN_UNAPPROVED = Counter(
    "rank_admin_unapproved_command_total",
    "RankAdmin removals by caller admin accepted without a dual-control approval record (only while admin_allow_unapproved is on).",
    {"method": ("RemoveRankEntry", "DeleteRankGeneration")})
