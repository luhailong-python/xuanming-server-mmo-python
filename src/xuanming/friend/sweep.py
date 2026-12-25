"""过期好友申请与零好友容量行的后台清理（对齐 Go friend/internal/logic/sweep.go）。

处理过（接受、拒绝）的申请满保留期就没用了；对任何人发一次申请都会建一行容量行，不回收就只增不减。
各 stable 副本按片分工，每轮每张表至多清一批，清不完的下一轮接着清。
"""

import asyncio
import logging
import random
from collections.abc import Awaitable, Callable

logger = logging.getLogger(__name__)

SWEEP_MODE_REPORT_ONLY = "report_only"
SWEEP_MODE_DELETE = "delete"
SWEEP_KIND = "friend-sweep:"
_ROUND_BUDGET_SEC = 30.0
_DAY_MS = 86_400_000


class FriendSweeper:
    def __init__(
        self,
        store,
        *,
        mode: str,
        interval_sec: float,
        retention_days: int,
        batch_limit: int,
        owned: Callable[[], Awaitable[list[int]]],
        clock_ms: Callable[[], int],
    ) -> None:
        self._store, self._owned, self._clock_ms = store, owned, clock_ms
        self._delete = mode == SWEEP_MODE_DELETE
        self._interval_sec, self._batch_limit = interval_sec, batch_limit
        self._retention_ms = retention_days * _DAY_MS

    async def run(self) -> None:
        await asyncio.sleep(random.uniform(0, self._interval_sec))  # 同时发布的副本错开
        while True:
            await asyncio.sleep(self._interval_sec)
            try:
                async with asyncio.timeout(min(self._interval_sec, _ROUND_BUDGET_SEC)):
                    await self.sweep_once()
            except Exception:
                logger.error("friend sweep round failed", exc_info=True)

    async def sweep_once(self) -> None:
        owned = await self._owned()
        if not owned:
            return
        cutoff_ms = self._clock_ms() - self._retention_ms
        for table, sweep in (("friend_request", self._store.sweep_handled_requests),
                             ("friend_capacity", self._store.sweep_idle_capacities)):
            found, deleted = await sweep(cutoff_ms, self._batch_limit, owned, delete=self._delete)
            if found:
                logger.info("friend sweep table=%s found=%d deleted=%d", table, found, deleted)
