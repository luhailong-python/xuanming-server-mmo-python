"""payment 的指标，名字和标签与 Go ``internal/core/workers.go`` 相同。"""

from collections.abc import Awaitable

from ..metrics import Counter, Gauge
from .errors import ChannelCallError

CHANNEL_CALLS = Counter(
    "payment_channel_calls_total",
    "Channel API call results by channel, op and outcome (ok|rejected|error). rejected means the channel explicitly returned a "
    "failure; error covers timeouts, refused connections and unreadable answers.", ("channel", "op", "outcome"))
NOTIFICATIONS = Counter(
    "payment_notifications_total",
    "Channel callback handling results by channel and outcome (handled|rejected|retry).", ("channel", "outcome"))
FACTS = Counter(
    "payment_facts_total",
    "Payment facts by channel and outcome (recorded|duplicate|orphan|conflict|revoked|reinstated|store_error).", ("channel", "outcome"))
MALL_PUSHES = Counter(
    "payment_mall_pushes_total", "Results of advancing payments to the mall by outcome.",
    {"outcome": ("bound", "refund_queued", "revision", "rejected", "retry")})
REFUNDS = Counter(
    "payment_refunds_total", "Channel refund results by channel and outcome (succeeded|processing|failed).", ("channel", "outcome"))
MALL_OLDEST_PENDING = Gauge(
    "payment_mall_oldest_pending_seconds", "How long the oldest payment waiting to be synced to the mall has been waiting.")
FINALIZE_OLDEST_PENDING = Gauge(
    "payment_finalize_oldest_pending_seconds",
    "How long the oldest payment waiting for channel finalization (Google consume) has been waiting. A purchase not acknowledged "
    "within three days is refunded automatically.")

_FACT_OUTCOMES = ("recorded", "duplicate", "orphan", "conflict", "revoked", "reinstated", "store_error")


def prime(channel: str) -> None:
    """渠道装上时先把它的序列补成 0，第一次出事才看得出增量。"""
    for counter, outcomes in ((NOTIFICATIONS, ("handled", "rejected", "retry")), (FACTS, _FACT_OUTCOMES),
                              (REFUNDS, ("succeeded", "processing", "failed"))):
        for outcome in outcomes:
            counter.inc(0, channel=channel, outcome=outcome)


async def channel_call(channel: str, op: str, call: Awaitable):
    """等一次渠道调用做完，按结果计数。"""
    outcome = "error"
    try:
        result = await call
        outcome = "ok"
        return result
    except ChannelCallError:
        outcome = "rejected"
        raise
    finally:
        CHANNEL_CALLS.inc(channel=channel, op=op, outcome=outcome)
