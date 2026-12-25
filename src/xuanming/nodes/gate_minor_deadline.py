"""未成年人到点断开（对应 C++ ``minor_play_deadline.{h,cpp}``）。

能不能进由 Login 在绑定会话时判；成功的 Login 回包带着当天的截止时刻。到点断开由 Gate 自己做，因为连接在 Gate 手里：
到点那一刻不依赖 Login、Kafka 与 Redis 可用。提前 5 秒关，保证 21:00:00 之前连接已经断开、记下的下线时刻也早于它。
过了截止时刻还收到续租时 Login 另有一道兜底踢线。
"""

import asyncio
import heapq
import logging
import time

logger = logging.getLogger(__name__)
LOGIN_MINOR_PLAY_TIME_OVER = 2049
CLOSE_LEAD_MS = 5000
_TICK = 1.0


class MinorPlayDeadline:
    def __init__(self, gate, *, clock_ms=lambda: time.time_ns() // 1_000_000):
        # 截止时刻是 Login 按北京时间算出的绝对时刻，只能和墙钟比
        self.gate, self.clock_ms = gate, clock_ms
        self._due = []
        self._closing = set()
        self._runner = None

    def login_succeeded(self, session, deadline_ms: int) -> None:
        """以最近一次成功的登录为准：同一条连接换成成年人的账号登录，截止时刻随之清掉。0 = 不限。"""
        session.minor_play_deadline_ms = deadline_ms
        if not deadline_ms:
            return
        heapq.heappush(self._due, (deadline_ms - CLOSE_LEAD_MS, deadline_ms, session.incarnation, session.session_id))
        if self._runner is None:
            self._runner = asyncio.create_task(self._run(), name="gate-minor-deadline")

    async def _run(self) -> None:
        while True:
            try:
                self.tick()
            except Exception:  # 这一拍出错不能让之后的到点断开都停掉
                logger.exception("[MinorDeadline] tick failed")
            await asyncio.sleep(_TICK)

    def tick(self) -> None:
        now, closed = self.clock_ms(), 0
        while self._due and self._due[0][0] <= now:
            _, deadline_ms, incarnation, session_id = heapq.heappop(self._due)
            session = self.gate.sessions.get(session_id)
            if (session is None or session.incarnation != incarnation
                    or session.minor_play_deadline_ms != deadline_ms):
                continue  # 连接已断开，或之后又登录过、截止时刻变了
            session.minor_play_deadline_ms = 0  # 同一条连接重复登录留下的几条登记只关一次
            closed += 1
            task = asyncio.create_task(self._close(session))
            self._closing.add(task)
            task.add_done_callback(self._closing.discard)
        if closed:
            logger.info("[MinorDeadline] minor play time is over, closed connections=%d pending=%d",
                        closed, len(self._due))

    async def _close(self, session) -> None:
        # 到点下线要真的下线：通知 Scene 立即存盘退出，不走断线保留，否则有挂机月卡的还会进离线托管。
        session.exit_scene_immediately_on_close = True
        await self.gate.close_with(session, "SceneClientPlayerCommonKickPlayer", self.gate.protocol.message(
            "GameKickPlayerRequest", reason={"id": LOGIN_MINOR_PLAY_TIME_OVER}))

    async def close(self) -> None:
        tasks = (*self._closing, *((self._runner,) if self._runner is not None else ()))
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._due.clear()
