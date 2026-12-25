"""player_inbox 的后台循环（对齐 Go inbox/loops.go）。

- 只有领导者跑：在线提醒补发、赠礼退款与收回的投递、巡检读数；
- 每个 stable 副本都跑、按片分工：把终结满保留期的条目载荷置空。

每条循环各有自己的间隔与一轮期限：一条读慢了或一直失败，不占别的循环的时间。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable

from ..ops.resilience import TableBudget, check_table_capacity
from . import metrics
from .model import SHARD_COUNT
from .notify import NotifyResult

logger = logging.getLogger(__name__)

LEADER_KEY = "player_inbox:maintenance:leader"
RELAY_INTERVAL_SEC = 30.0
GAUGE_INTERVAL_SEC = 60.0
PAYLOAD_CLEAR_INTERVAL_SEC = 600.0
CAPACITY_INTERVAL_SEC = 3600.0
ROUND_BUDGET_CAP_SEC = 120.0

NOTIFY_GRACE_MS = 5_000  # 刚提交的由前台自己提醒
NOTIFY_PER_SHARD_LIMIT = 100
NOTIFY_RETRY_MIN_MS = 30_000
NOTIFY_RETRY_MAX_MS = 1_800_000
NOTIFY_NODE_MISSING_SETTLE_MS = 3_600_000

DAY_MS = 86_400_000
PAYLOAD_CLEAR_BATCH = 500
PAYLOAD_CLEAR_STATEMENTS_PER_SHARD = 100

TABLE_BUDGETS = (
    TableBudget("player_inbox_stream", max_rows=5_000_000, max_bytes=2 << 30, max_avg_row_bytes=2048),
    TableBudget("player_inbox_item", max_rows=50_000_000, max_bytes=40 << 30, max_avg_row_bytes=8192),
    TableBudget("player_inbox_audit", max_rows=50_000_000, max_bytes=20 << 30, max_avg_row_bytes=4096),
    # 只装还没退回送礼方的退款，正常近乎为空；行数上来就是退款循环卡住了。
    TableBudget("player_inbox_gift_refund", max_rows=1_000_000, max_bytes=1 << 30, max_avg_row_bytes=1024),
    TableBudget("player_inbox_gift_ledger", max_rows=50_000_000, max_bytes=20 << 30, max_avg_row_bytes=1024),
)


def notify_retry_due_ms(now_ms: int, pending_since_ms: int) -> int:
    """补发没落定时推迟多久：悬了多久就再等多久，30 秒起、30 分钟封顶。"""
    pending_ms = now_ms - pending_since_ms if pending_since_ms else 0
    return now_ms + min(max(pending_ms, NOTIFY_RETRY_MIN_MS), NOTIFY_RETRY_MAX_MS)


class MaintenanceLoops:
    def __init__(
        self,
        store,
        *,
        is_leader: Callable[[], bool],
        owned: Callable[[], Awaitable[list[int]]],
        payload_retention_days: int,
        clock_ms: Callable[[], int],
    ) -> None:
        self.store, self._is_leader, self._owned, self._clock_ms = store, is_leader, owned, clock_ms
        self._retention_ms = payload_retention_days * DAY_MS
        self._cleared_through: dict[int, int] = {}  # 片 -> 已清到的终结时刻
        self._next_shard = 0

    async def run(self) -> None:
        async with asyncio.TaskGroup() as group:
            for point, interval, round_ in (
                ("player_inbox.notify_resend", RELAY_INTERVAL_SEC, self.notify_round),
                ("player_inbox.gift_refund_relay", RELAY_INTERVAL_SEC, self.gift_refund_round),
                ("player_inbox.gift_revoke_relay", RELAY_INTERVAL_SEC, self.gift_revoke_round),
                ("player_inbox.gauges", GAUGE_INTERVAL_SEC, self.gauge_round),
                ("player_inbox.db_capacity_guard", CAPACITY_INTERVAL_SEC, self.capacity_round),
            ):
                group.create_task(self._every(point, interval, round_, leader_only=True))
            if self._retention_ms:
                group.create_task(self._every(
                    "player_inbox.terminal_payload_clear", PAYLOAD_CLEAR_INTERVAL_SEC, self.payload_clear_round))

    async def _every(self, point: str, interval: float, round_, *, leader_only: bool = False) -> None:
        while True:
            await asyncio.sleep(interval)
            if leader_only and not self._is_leader():
                metrics.LOOPS.remove(point=point)
                if round_ == self.gauge_round:
                    for gauge in metrics.SCAN_GAUGES.values():  # 让位之后旧读数不能留着，几个副本取最大值时会盖过新的
                        gauge.set(0)
                continue
            try:
                async with asyncio.timeout(min(interval, ROUND_BUDGET_CAP_SEC)):
                    await round_()
            except Exception:
                logger.error("player_inbox maintenance round failed: %s", round_.__name__, exc_info=True)
            metrics.LOOPS.mark(point=point)  # 出错的一轮也算跑完，出错有自己的日志

    @staticmethod
    async def _each_shard(work: Callable[[int], Awaitable[None]]) -> None:
        """逐片做；一片出错记下来接着做下一片。"""
        for shard in range(SHARD_COUNT):
            try:
                await work(shard)
            except Exception:
                logger.error("player_inbox maintenance failed: %s shard=%d", work.__name__, shard, exc_info=True)

    async def gift_refund_round(self) -> None:
        await self._each_shard(self.store.relay_gift_refunds)

    async def gift_revoke_round(self) -> None:
        await self._each_shard(self.store.relay_gift_revokes)

    async def notify_round(self) -> None:
        await self._each_shard(self._resend_shard)

    async def _resend_shard(self, shard: int) -> None:
        due = await self.store.driver.due_notifications(shard, self._clock_ms() - NOTIFY_GRACE_MS, NOTIFY_PER_SHARD_LIMIT)
        for player_id, domain, next_seq, pending_since_ms in due:
            result = await self.store.notify_and_clear(player_id, domain, next_seq)
            if result.settled:
                continue
            now_ms = self._clock_ms()
            due_ms = notify_retry_due_ms(now_ms, pending_since_ms)
            if result is NotifyResult.NODE_MISSING and now_ms - pending_since_ms >= NOTIFY_NODE_MISSING_SETTLE_MS:
                logger.error("player_inbox notify gave up: the scene node stayed missing player=%d domain=%d "
                             "(left to the landing fetch)", player_id, domain)
                due_ms = 0
            await self.store.driver.defer_notify_due(shard, player_id, domain, next_seq, due_ms)

    async def gauge_round(self) -> None:
        """巡检读数。每片各读至多 1000 行，积压再多一轮的读量也有上界；任一片读不到就留着上一轮的读数。"""
        now_ms = self._clock_ms()
        shards = [await self.store.driver.scan_gauges(shard, now_ms) for shard in range(SHARD_COUNT)]

        def oldest_age_sec(column: str) -> int:
            oldest = min((scan[column] for scan in shards if scan[column]), default=now_ms)
            return max(0, now_ms - oldest) // 1000

        for name in ("open_items", "delivered_unacked", "delivered_unacked_stale", "notify_backlog"):
            metrics.SCAN_GAUGES[name].set(sum(scan[name] for scan in shards))
        metrics.SCAN_GAUGES["max_delivery_count"].set(max(scan["max_delivery_count"] for scan in shards))
        metrics.SCAN_GAUGES["oldest_open_age_seconds"].set(oldest_age_sec("min_created_ms"))
        metrics.SCAN_GAUGES["delivered_unacked_oldest_seconds"].set(oldest_age_sec("min_delivered_ms"))

    async def capacity_round(self) -> None:
        await check_table_capacity(self.store.driver.query, TABLE_BUDGETS)

    async def payload_clear_round(self) -> None:
        """终结满保留期的条目只清载荷：行、摘要与归属留作永久收据，判重只核摘要。"""
        owned = await self._owned()
        metrics.PAYLOAD_CLEAR_OWNED_SHARDS.set(len(owned))
        if not owned:
            return
        cutoff_ms = self._clock_ms() - self._retention_ms
        # 每轮换一片起头：期限用完时不总是同样几片轮不到。
        start, self._next_shard = self._next_shard % len(owned), self._next_shard + 1
        for shard in owned[start:] + owned[:start]:
            await self._clear_shard(shard, cutoff_ms)

    async def _clear_shard(self, shard: int, cutoff_ms: int) -> None:
        driver = self.store.driver
        through = self._cleared_through.get(shard) or await driver.oldest_terminal_ms(shard)
        for _ in range(PAYLOAD_CLEAR_STATEMENTS_PER_SHARD):
            if not through or through >= cutoff_ms:
                return
            window_end = min(through + DAY_MS, cutoff_ms)
            if await driver.clear_terminal_payloads(shard, through, window_end, PAYLOAD_CLEAR_BATCH) < PAYLOAD_CLEAR_BATCH:
                through = window_end  # 这一窗清完了
            self._cleared_through[shard] = through
