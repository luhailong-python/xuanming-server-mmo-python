"""场景服没了之后，关掉留在它上面、又没等到新去处的会话（对照 C++ scene_node_loss.h）。

场景服从注册中心消失时（进程崩溃、退出、丢了注册），改派只由进场请求触发，没有别处会替里面的玩家补一条路由：
不处理的话连接还在、画面停住、每个操作都回 1003，要玩家自己退出重进。关掉连接之后客户端自动重连，走掉线重登的完整进场链路。
"""

import asyncio
from collections import Counter
import logging
import time

_LOG = logging.getLogger(__name__)
_CHECK_INTERVAL = 1.0
# 不当场关：场景服计划停机时先把人搬走再注销，改派路由走 Kafka，可能比注册中心的删除晚到一点。
_REROUTE_GRACE = 3.0
_UNAVAILABLE = 1003


class GateSceneLoss:
    def __init__(self, gate, registered, *, clock=time.monotonic) -> None:
        self.gate, self.registered, self.clock = gate, registered, clock
        self._close_at: dict[tuple[int, int], float] = {}

    @staticmethod
    def _scene_of(session) -> tuple[int, str] | None:
        """会话留在哪个场景实例上。回到选角、有新路由在路上、已让客户端换 gate、正在踢线的各有自己的收尾，不归这里关。"""
        if (not session.scene_id or session.pending_route is not None or session.redirected or session.entry_failed
                or session.writer.is_closing()):
            return None
        return session.scene_node_id, session.scene_instance_id

    async def check(self) -> None:
        lost = set()
        for scene, sessions in Counter(map(self._scene_of, self.gate.sessions.values())).items():
            if scene is None:
                continue
            try:
                if not await self.registered(*scene):
                    lost.add(scene)
            except Exception:  # 注册中心查不了，不能当成场景服没了
                _LOG.warning("查不了场景服登记，暂不处理 scene_node=%s sessions=%d", scene[0], sessions, exc_info=True)
        now, waiting, due = self.clock(), {}, []
        for session in self.gate.sessions.values():
            if self._scene_of(session) not in lost:
                continue
            key = session.session_id, session.incarnation
            waiting[key] = self._close_at.get(key, now + _REROUTE_GRACE)
            if waiting[key] <= now:
                due.append(session)
        self._close_at = waiting
        await asyncio.gather(*map(self._close, due), return_exceptions=True)

    async def _close(self, session) -> None:
        self.gate.scene_entry_counters["scene_lost_closed"] += 1
        _LOG.warning("场景服没了又没等到新路由，关闭连接让客户端重连 session=%s player=%s scene_node=%s scene=%s",
                     session.session_id, session.player_id, session.scene_node_id, session.scene_id)
        # 只提示、不发踢线：客户端收到踢线不会自动重连。
        await self.gate.close_with(session, "SceneClientPlayerCommonSendTipToClient",
                                   self.gate.protocol.message("TipInfoMessage", id=_UNAVAILABLE))

    async def run(self) -> None:
        while True:
            await asyncio.sleep(_CHECK_INTERVAL)
            await self.check()
