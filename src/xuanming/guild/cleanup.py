"""清掉过了保留期的历史：客户端幂等键、终态资产指令、过去周期的每日 / 每周次数。

这三张表只增不减，不清的话按玩家的读会随历史变慢。各副本按片分着清，片号是 player_id % 64；分工只省重复劳动，删除幂等，
两个副本清到同一片只是白做一次。
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections import Counter
from collections.abc import Awaitable, Callable

from .metrics import CLEANUP_LOOP
from .model import MS_PER_DAY, day_key, week_key
from .rank_store import GuildRankStore
from .store import PERIOD_ROW_MIN_AGE_MS, GuildStoreCore, GuildTx

logger = logging.getLogger(__name__)

BATCH_ROWS = 500
MAX_BATCHES = 20  # 一轮每类至多清这么多批，没清完的下一轮接着清
BATCH_PAUSE_SEC = 0.1
# 日键是 8 位、周键是 6 位，两段不相交；终身限购的键是 1，不在任何一段里，永远不清。
FIRST_DAY_KEY = 19_700_101
FIRST_WEEK_KEY = 100_000
CLEANUP_KIND = "guild-assetop-cleanup:"  # 分工的归属键，与 Go ``data.CleanupWorkKind`` 同值


class GuildCleanup:
    def __init__(
        self,
        store: GuildStoreCore,
        rank_store: GuildRankStore,
        *,
        terminal_retention_days: int,
        counter_retention_days: int,
        owned: Callable[[], Awaitable[frozenset[int] | None]] | None = None,
        clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
    ) -> None:
        self._store = store
        self._rank_store = rank_store
        self._terminal_retention_ms = terminal_retention_days * MS_PER_DAY
        self._counter_retention_ms = max(counter_retention_days * MS_PER_DAY, PERIOD_ROW_MIN_AGE_MS)
        self._owned = owned
        self._clock_ms = clock_ms

    async def run_once(self) -> Counter[str]:
        """清一轮，返回每类删掉的行数；一类出错不影响别的。"""
        now_ms = self._clock_ms()
        op_cutoff_ms = now_ms - self._terminal_retention_ms
        last_day, last_week = (key(now_ms - self._counter_retention_ms) for key in (day_key, week_key))
        owned = await self._owned() if self._owned else None
        deleted: Counter[str] = Counter()

        # 幂等键先于指令删：反过来的话，重发同一个键会查到键却查不到指令。
        await self._purge(deleted, "client_request", lambda tx: tx.purge_client_requests(op_cutoff_ms, BATCH_ROWS, owned))
        try:
            # 先记水位再删：回档检查靠它知道哪一段流水可能已经没了。记不进就不删，多留一轮无害。
            await self._rank_store.advance_terminal_cleanup_watermark(op_cutoff_ms)
        except Exception:
            logger.exception("guild cleanup keeps terminal asset ops, watermark not written")
        else:
            await self._purge(deleted, "asset_op", lambda tx: tx.purge_terminal_asset_ops(op_cutoff_ms, BATCH_ROWS, owned))
        await self._purge(deleted, "counter", lambda tx: tx.purge_counters(FIRST_DAY_KEY, last_day, BATCH_ROWS, owned))
        await self._purge(deleted, "counter", lambda tx: tx.purge_counters(FIRST_WEEK_KEY, last_week, BATCH_ROWS, owned))
        if deleted.total():
            logger.info("guild cleanup deleted %s", dict(deleted))
        return deleted

    async def _purge(self, deleted: Counter[str], rows: str, purge: Callable[[GuildTx], Awaitable[int]]) -> None:
        try:
            for _ in range(MAX_BATCHES):
                count = await self._store._run_tx(purge)
                deleted[rows] += count
                if count < BATCH_ROWS:
                    break
                await asyncio.sleep(BATCH_PAUSE_SEC)
        except Exception:
            logger.exception("guild cleanup failed rows=%s", rows)

    async def run(self, interval_sec: float) -> None:
        CLEANUP_LOOP.mark()
        await asyncio.sleep(random.uniform(0, interval_sec))  # 各副本错开，少抢同一批行锁
        while True:
            await self.run_once()
            CLEANUP_LOOP.mark()
            await asyncio.sleep(interval_sec)
