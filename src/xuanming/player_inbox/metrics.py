"""player_inbox 的指标，名字、标签与取值同 Go ``internal/metrics``。"""

from __future__ import annotations

from ..metrics import Counter, Gauge, LoopClock, on_scrape
from ..protocol import Protocol
from .errors import (
    ERR_DISABLED,
    ERR_FULL,
    ERR_IDEMPOTENCY_CONFLICT,
    ERR_ISSUED_OUT_OF_WINDOW,
    ERR_PAYLOAD_INVALID,
    ERR_PAYLOAD_TOO_LARGE,
    ERR_PLAYER_NOT_FOUND,
    ERR_ROLE_REMOVED,
    ERR_TEXT_TOO_LONG,
    ERR_UNKNOWN_TYPE,
)
from .notify import NotifyResult

ENQUEUE = Counter("player_inbox_enqueue_total", "Enqueue attempts by message type and result.", ("type", "result"))
FETCH = Counter(
    "player_inbox_fetch_total",
    "FetchItems calls by domain, fence verdict and path (fast = answered without the stream row, locked = stream row FOR UPDATE).",
    ("domain", "fence", "path"))
ACK = Counter("player_inbox_ack_total", "AckItems per-decision results by domain, or the fence verdict that refused the call.",
              ("domain", "result"))
VOID = Counter("player_inbox_void_total", "Admin VoidItem by domain, reason and path (direct|directive|already|force).",
               ("domain", "reason", "path"))
NOTIFY = Counter("player_inbox_notify_total", "Online notify outcomes.", {"result": tuple(item.name.lower() for item in NotifyResult)})
ADMIN_UNAPPROVED = Counter(
    "player_inbox_admin_unapproved_command_total",
    "PlayerInboxAdmin calls accepted without a dual-control approval record (only while admin_allow_unapproved is on).",
    {"method": ("GmSanctionPlayer", "VoidItem", "RevokeCosmeticGifts")})
CURSOR_AHEAD = Counter(
    "player_inbox_cursor_ahead_total",
    "Fetch saw consumer ledger watermark >= stream next_seq (inbox DB restored); next_seq was raised. Critical.")
CURSOR_BEHIND = Counter(
    "player_inbox_cursor_behind_total",
    "First fetch of a new owner whose save lacks outcomes the inbox already finalized (save restored to an earlier point). Critical.")
FENCE_REGRESSED = Counter(
    "player_inbox_fence_regressed_total",
    "STALE verdicts classified as owner_epoch counter regression in core Redis. Critical: run epoch-raise, never reset the fence.")
EPOCH_AHEAD = Counter(
    "player_inbox_epoch_ahead_total", "Requests whose owner_epoch exceeded the core Redis value (defect or forgery). Critical.")
GIFT_REFUND_RELAY = Counter(
    "player_inbox_gift_refund_relay_total", "Friend gift refunds relayed from the refund outbox into the sender's inbox, by result.",
    {"result": ("delivered", "duplicate", "sender_removed", "conflict", "reissued", "role_unverified", "full", "error", "rejected")})
GIFT_REVOKE_RELAY = Counter(
    "player_inbox_gift_revoke_relay_total", "Friend gift revokes processed from the gift ledger after a payment reversal, by result.",
    {"result": ("delivered", "duplicate", "not_needed", "recipient_removed", "credit_missing", "credit_unknown", "conflict",
                "waiting_credit", "reissued", "role_unverified", "full", "error", "rejected")})
GIFT_REJECTED_BY_SCENE = Counter(
    "player_inbox_gift_item_rejected_by_scene_total",
    "Friend gift refund and revoke items that the consuming scene finalized as REJECTED, by message type. Nothing retries them. Critical.",
    {"type": ("cosmetic_gift_refund", "cosmetic_gift_revoke")})

# 只有领导者扫：不当领导者时归零，合计用 max()。
SCAN_GAUGES = {name: Gauge(f"player_inbox_{name}", help_text) for name, help_text in (
    ("delivered_unacked", "PENDING items delivered at least once whose last delivery is within the last 24h (leader-only scan)."),
    ("delivered_unacked_stale", "PENDING items delivered at least once whose last delivery is older than 24h (leader-only scan)."),
    ("delivered_unacked_oldest_seconds",
     "Age since last delivery of the oldest delivered-but-unacked item among those delivered within the last 24h (leader-only)."),
    ("open_items", "PENDING items (leader-only scan); each shard counts at most its 1000 longest-idle rows."),
    ("oldest_open_age_seconds", "Age of the oldest PENDING item among the rows open_items counts (leader-only scan)."),
    ("max_delivery_count", "Highest delivery_count among PENDING items last delivered within the last 24h (leader-only)."),
    ("notify_backlog", "Streams whose online notify has stayed unsettled for more than 5 minutes (leader-only scan)."),
)}

LOOPS = LoopClock("player_inbox_loop_last_run_unixtime", "Unix time at which a maintenance loop last finished a round.", ("point",))
PAYLOAD_CLEAR_OWNED_SHARDS = Gauge(
    "player_inbox_payload_clear_owned_shards", "Shards whose expired terminal payloads this replica clears; the replicas add up to 64.")

_ENQUEUE_RESULTS = {
    ERR_IDEMPOTENCY_CONFLICT: "conflict", ERR_FULL: "full", ERR_DISABLED: "disabled", ERR_UNKNOWN_TYPE: "unknown_type",
    ERR_PAYLOAD_TOO_LARGE: "payload_too_large", ERR_PAYLOAD_INVALID: "payload_invalid", ERR_TEXT_TOO_LONG: "text_too_long",
    ERR_ISSUED_OUT_OF_WINDOW: "out_of_window", ERR_PLAYER_NOT_FOUND: "player_not_found", ERR_ROLE_REMOVED: "role_removed",
}


_SQL_IN_USE = Gauge("go_sql_in_use_connections", "The number of connections currently in use.", ("db_name",))
_SQL_MAX_OPEN = Gauge("go_sql_max_open_connections", "Maximum number of open connections to the database.", ("db_name",))


def watch_pool(pool) -> None:
    """收件箱的连接池另外按 Go client_golang 自带的名字报一份，``PlayerInboxSqlPoolSaturated`` 认的是它。"""

    def collect() -> None:
        _SQL_IN_USE.set(pool.size - pool.freesize, db_name="player_inbox")
        _SQL_MAX_OPEN.set(pool.maxsize, db_name="player_inbox")

    on_scrape(collect)


def enqueue_result(code: int, created: bool) -> str:
    if code == 0:
        return "created" if created else "duplicate"
    return _ENQUEUE_RESULTS.get(code, "invalid")


class Labels:
    """枚举值 -> 标签：去掉前缀的小写名，没登记的一律 unknown。"""

    def __init__(self, protocol: Protocol) -> None:
        def names(enum: str, prefix: str) -> dict[int, str]:
            values = protocol.pool.FindEnumTypeByName(f"player_inbox.{enum}").values
            return {value.number: value.name.removeprefix(prefix).lower() for value in values}

        self._names = {
            "type": names("PlayerInboxMessageType", "PLAYER_INBOX_MSG_"),
            "domain": names("PlayerInboxDomain", "PLAYER_INBOX_DOMAIN_"),
            "fence": names("PlayerInboxFenceVerdict", "PLAYER_INBOX_FENCE_"),
            "ack": names("PlayerInboxAckResult", "PLAYER_INBOX_ACK_"),
            "void": names("PlayerInboxVoidReason", "PLAYER_INBOX_VOID_"),
        }

    def __call__(self, kind: str, value: int) -> str:
        name = self._names[kind].get(int(value), "unknown")
        return "unknown" if name == "unspecified" else name
