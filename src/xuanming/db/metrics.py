"""db 的指标，名字和标签与 Go ``internal/metrics`` 相同。"""

from ..metrics import Counter, Gauge, Histogram, LoopClock

PLAYER_STORE_REQUESTS = Counter(
    "db_player_store_requests_total",
    "PlayerStore RPC outcomes. op: save | claim. result: the enum name in the reply, or denied / unavailable / unknown_outcome when "
    "there was no reply.", ("op", "result"))
PLAYER_STORE_SECONDS = Histogram(
    "db_player_store_seconds", "PlayerStore RPC latency. op: save | claim.", ("op",),
    (0.0005, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5))
STORE_OPENS = Counter(
    "db_placement_store_open_total",
    "Player store opens at startup, and requests naming a store this replica does not have (rejected).",
    {"result": ("ok", "error", "rejected")})
AUDIT_SKIPPED = Counter(
    "db_audit_outbox_records_skipped_total", "Audit records skipped while the save itself committed.",
    {"reason": ("invalid", "unknown_row_kind", "too_large", "undecodable")})
AUDIT_OLDEST_AGE = Gauge(
    "db_audit_outbox_oldest_pending_age_seconds",
    "Age of the oldest audit outbox row seen by this replica's latest relay pass; 0 when nothing is pending.", ("kind",))
AUDIT_FORWARDED = Counter(
    "db_audit_outbox_forwarded_total", "Audit outbox rows acknowledged by Kafka (acks=all) and deleted.",
    {"kind": ("transaction_log", "player_snapshot")})
RELAY_ERRORS = Counter(
    "db_audit_outbox_relay_errors_total", "Audit outbox relay failures. Rows stay in the outbox and are retried.",
    {"stage": ("read", "produce", "delete")})
PARKED_ROWS = Gauge(
    "db_audit_outbox_parked_rows",
    "Audit outbox rows this replica passed over because Kafka did not accept them (for example a partition without a leader); they are "
    "retried every 30 seconds while the other rows keep flowing. 0 when healthy.")
RELAY_ENABLED = Gauge("db_audit_outbox_relay_enabled", "1 when this replica runs the audit outbox relay; 0 on a canary.")
RELAY_OWNED_UNITS = Gauge(
    "db_audit_outbox_relay_owned_units",
    "Number of (player store, shard) units this replica owned in its latest relay pass; the stable replicas of a region should add up "
    "to db_audit_outbox_relay_units.")
RELAY_UNITS = Gauge("db_audit_outbox_relay_units", "Total number of (player store, shard) units known to this replica's relay.")
RELAY_LOOP = LoopClock(
    "db_audit_outbox_relay_last_run_unixtime", "Unix time at which the audit outbox relay loop last finished a pass.")
