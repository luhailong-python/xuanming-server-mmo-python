"""data_service 的指标，名字和标签与 Go ``internal/metrics`` 相同。"""

from ..metrics import Counter, Gauge, Histogram, LoopClock

CONSUMERS = ("transaction_log", "player_snapshot")
CONSUMER_UP = Gauge("data_service_kafka_consumer_up", "1 while the consumer loop is running, 0 once it stopped.", ("consumer",))
CONSUMER_MESSAGES = Counter(
    "data_service_kafka_consumer_messages_total",
    "Consumed messages by consumer and outcome; inserted counts replays the primary key ignored as well.",
    {"consumer": CONSUMERS, "outcome": ("inserted", "decode_error", "invalid", "oversize", "db_error")})
CONSUMER_FLUSH_SECONDS = Histogram(
    "data_service_kafka_consumer_flush_seconds",
    "Latency of one database attempt of a consumer flush, by consumer and result (ok|error).", ("consumer", "result"),
    (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30))
CONSUMER_LAG = Gauge(
    "data_service_kafka_consumer_lag_messages", "Consumer group lag summed over all partitions, as seen by the broker.", ("consumer",))
CONSUMER_LAG_MAX = Gauge(
    "data_service_kafka_consumer_lag_max_partition_messages",
    "Largest single-partition lag of the consumer group on its topic, as seen by the broker.", ("consumer",))
CONSUMER_RETENTION_GAP = Gauge(
    "data_service_kafka_consumer_retention_gap_messages",
    "Messages deleted by topic retention before this consumer group consumed them. > 0 means audit data was lost.", ("consumer",))
CONSUMER_STALL = Gauge(
    "data_service_kafka_consumer_commit_stall_seconds",
    "Longest time any partition with a backlog has gone without its committed offset advancing.", ("consumer",))
CONSUMER_LAG_PROBE = Counter(
    "data_service_kafka_consumer_lag_probe_total", "Consumer group lag probe outcomes by consumer and result.",
    {"consumer": CONSUMERS, "result": ("ok", "error")})

_AUDIT_TABLES = ("player_snapshot", "transaction_log")
RETENTION_FAILURES = Counter(
    "data_service_audit_retention_failures_total", "Failed rounds of the audit table retention loop.", {"table": _AUDIT_TABLES})
RETENTION_OLDEST = Gauge(
    "data_service_audit_retention_oldest_age_seconds",
    "Age of the oldest row still in the audit table after the latest retention round (0 when the table is empty).", ("table",))
RETENTION_MAX_AGE = Gauge(
    "data_service_audit_retention_max_age_seconds", "Configured retention of the audit table.", ("table",))

ROUTE_READ = Counter(
    "data_service_route_read_total",
    "player_route SQL reads: path home|batch, result ok | not_found (authoritative absence, home only) | error.",
    {"path": ("home", "batch"), "result": ("ok", "not_found", "error")})
ROUTE_REGISTER = Counter(
    "data_service_route_register_total", "RegisterPlayerZone outcomes, exactly one per request.",
    {"outcome": ("inserted", "filled_home", "filled_home_placement_kept", "already_same", "conflict", "store_error", "invalid")})
MERGED_ZONE_REFRESH = Counter(
    "data_service_merged_zone_refresh_total",
    "Periodic zone_merged_into reloads; on error the previous mapping is kept.", {"result": ("ok", "error")})

ADMIN_UNAPPROVED = Counter(
    "data_service_admin_unapproved_command_total",
    "Admin recall commands accepted without a dual-control approval record (only while admin_allow_unapproved is on), by method.",
    {"method": ("BatchRecallItems", "CancelRecallBatch", "ResolveRecallOp", "RegisterRecallReviewHandled")})
RECALL_DISPATCH_LOOP = LoopClock(
    "data_service_recall_dispatch_last_run_unixtime", "Unix time at which the GM batch recall dispatch loop last finished a round.")

ROLE_FENCE_PREPARE = Counter(
    "data_service_role_fence_prepare_total",
    "PrepareRoleFreeze calls by participant and result (clean|blocked|stale|unreachable).", ("participant", "result"))
ROLE_FENCE_PUSH = Counter(
    "data_service_role_fence_push_total",
    "ApplyRoleFence pushes by participant and result (ok|failed). A failed push self-heals on the next access.", ("participant", "result"))

NAME_BIND_FAILURES = Counter(
    "data_service_account_role_name_bind_failures_total",
    "Names of committed roles that were not bound right after the commit, by reason. The role stays created.", {"reason": ("error",)})
REMOVAL_SETTLE_FAILURES = Counter(
    "data_service_account_role_removal_settle_failures_total",
    "Role removals whose post-tombstone settle did not finish, by step. The background resumer retries.",
    {"step": ("release_name", "purge_data", "drop_removal_row")})
REMOVAL_RESUME = Counter(
    "data_service_account_role_removal_resume_total",
    "Role removals picked up by the background resumer, by result.", {"result": ("finished", "abandoned", "unsettled", "failed")})
ROLE_REF_HELD = Gauge(
    "data_service_account_role_ref_held",
    "Stale create refs kept for review across all account shards; every replica reports the same total, alert on max.")
DELETION_OVERDUE = Gauge(
    "data_service_account_deletion_overdue",
    "Account deletions that became due more than 24h ago and are still unfinished, across all account shards; alert on max.")
BACKLOG_COUNTED_AT = LoopClock(
    "data_service_account_directory_backlog_counted_timestamp_seconds",
    "Unix time of the last successful count behind account_role_ref_held / account_deletion_overdue, by count. When it stops "
    "advancing, the matching gauge is stale and must not be read as no backlog.", ("count",))
