"""player_locator 的指标，名字和标签与 Go ``internal/metrics`` 相同。

Python 版没有单独的领导者：在跑清扫的副本都报 ``is_leader=1``，告警看领导者为 0 的写法照样成立。
"""

from ..metrics import Counter, Gauge, LoopClock

SLOT_SEGMENTS = 256
SHARD_SEGMENTS = Gauge(
    "player_locator_slot_shard_segments", "Slot segments (of 256) this replica scans, by role (lease_monitor | gate_sweep).", ("role",))
IS_LEADER = Gauge("player_locator_reconcile_is_leader", "1 on a replica that runs the session reconciler.")
ROUNDS = Counter(
    "player_locator_reconcile_round_total", "Session reconciler rounds by loop and result.",
    {"loop": ("index", "audit"), "result": ("ok", "etcd_error", "redis_error", "view_held", "panic")})
LAST_SUCCESS = LoopClock(
    "player_locator_reconcile_last_success_unix", "Unix seconds of the last completed round per loop.", ("loop",))
LIVE_VIEW_HOLDING = Gauge(
    "player_locator_reconcile_live_view_holding",
    "1 while this replica's last index round was held because the etcd live gate set was empty or more than half of the registered "
    "gates vanished at once.")
LIVE_VIEW_RELEASED = Counter(
    "player_locator_reconcile_live_view_released_total",
    "Times the live view gate released a hold: the missing gate count stayed unchanged for the hold time, so they are treated as dead.")
SESSIONS = Counter(
    "player_locator_reconcile_sessions_total", "Per-member reconciler actions.",
    {"action": ("to_disconnecting", "cas_conflict", "pruned_stale", "pruned_missing", "pruned_malformed", "pruned_bad_member",
                "audit_repaired")})
DEAD_GATE_MEMBERS = Gauge(
    "player_locator_reconcile_dead_gate_members",
    "Index keys (one per slot and gate) of confirmed-dead gates left after this round's budget.")
