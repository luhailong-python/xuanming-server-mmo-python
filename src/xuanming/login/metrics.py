"""login 的指标，名字和标签与 Go ``go/login`` 相同。"""

from ..metrics import Counter, Gauge

GATE_PICK_EXCLUDED = Counter(
    "login_gate_pick_excluded_total",
    "Gate candidates left out of a pick, by reason: stale = the gate stopped rewriting its etcd record; draining = marked for a "
    "scale-in; full = player_count at 90% of its max_connections. Gates used by a fallback tier are not counted.",
    {"reason": ("stale", "draining", "full")})
GATE_PICK_FALLBACK = Counter(
    "login_gate_pick_fallback_total",
    "Picks where no candidate gate was fully eligible. stale: every gate stopped writing its record; draining / full / mixed: the "
    "pick used the reachable gates, all of which are marked draining / full / either.",
    {"reason": ("stale", "draining", "full", "mixed")})
QUEUE_ASSIGN = Counter(
    "login_queue_assign_total",
    "AssignGate decisions while the queue is enabled (re-entries with a queue token are not counted), per zone and outcome "
    "(fast_path|reconnect|enqueued|rejoined|queue_full).", ("zone", "outcome"))
QUEUE_CAPACITY = Gauge(
    "login_queue_capacity",
    "Admission ceiling used for the zone at its last computation: the configured capacity (or the soft cap while it is unknown), "
    "capped at what the zone's serving gates hold.", ("zone",))
QUEUE_CONFIGURED_CAPACITY = Gauge(
    "login_queue_configured_capacity", "Configured capacity of the zone; 0 = unknown (soft cap in use).", ("zone",))
ADMIT_GATE_RECHECK = Counter(
    "login_queue_admit_gate_recheck_total",
    "Rechecks of the slot's gate when a queue admission is redeemed, by outcome: kept; gone / stale / draining / full = another gate "
    "was picked; unchecked = the candidates could not be read, the original gate was signed.",
    {"outcome": ("kept", "gone", "stale", "draining", "full", "unchecked")})
HOME_ZONE_FALLBACK = Counter(
    "login_role_list_home_zone_fallback_total",
    "Login role list requests that kept the creation-time zone_id because BatchGetPlayerHomeZone failed.")
PASSPORT_SESSION_CHECK = Counter(
    "login_passport_session_check_total",
    "Official passport checks applied to game sessions, by phase (event = passport webhook) and result. error: passport "
    "unreachable, the login or refresh goes through.",
    {"phase": ("login", "refresh", "event"), "result": ("valid", "user_gone", "user_forbidden", "password_changed", "revoke_failed",
                                                        "kick_failed", "ignored", "error")})
ADMIN_UNAPPROVED = Counter(
    "login_admin_unapproved_command_total",
    "LoginAdmin commands accepted without a dual-control approval record (only while admin_allow_unapproved is on).",
    {"method": ("RemovePlayersFromAccounts", "ScheduleAccountDeletion", "ResetAccountRealName")})
