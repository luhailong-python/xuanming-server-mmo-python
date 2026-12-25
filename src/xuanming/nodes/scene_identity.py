"""节点身份不确认期间护住手里的玩家（对照 C++ player_lifecycle 的 RenewHolderLeasesAtRisk、RunIdentityAtRiskSaves）。

节点只和 etcd 失联时，进程照常连着存档与玩家域 Redis，手里的玩家也还在；scene_manager 却只看得到登记没了，过了再入屏障就按判死
把他们派给别的节点。新节点一认领，这里比上一次提交多出来的进度全被拒掉。所以身份不确认期间：

- 内存里的每名玩家 3 秒续一次持有者存活租约，scene_manager 看到它就不接管（scene_manager/holder_liveness.py）；
- 每名可改的玩家 5 秒补存一次：租约也续不上（Redis 也够不着）时，最多只丢这么多。

身份恢复之后补存再跑一段：恢复之前发出的判死释放可能这时才落地。最后一轮没有改动也写一笔，核对写权还在；已被接走的当场清掉，
不等他下一次改动才发现。
"""

import asyncio
import logging
import time

from ..scene_manager.keys import holder_lease_key

logger = logging.getLogger(__name__)
_LEASE_SLOTS = 3  # 按玩家号摊到 3 秒里，每名玩家 3 秒一次
_LEASE_TTL_MS = 15_000  # 与 C++ kHolderLeaseTtlMs、Go ownerepoch.HolderLeaseTTL 同值
_SAVE_INTERVAL = 5.0
# scene_manager 替死节点释放写权的那次调用最多还能在路上这么久（C++ kIdentityRecoveryTailSec 减最后一轮）。
_RECOVERY_TAIL = 25.0


class SceneIdentityGuard:
    def __init__(self, scene, player_redis, confirmed, *, clock=time.monotonic) -> None:
        self.scene, self.redis, self.confirmed, self.clock = scene, player_redis, confirmed, clock
        self._at_risk = False
        self._verify_at: float | None = None
        self._slot = 0

    async def tick(self) -> None:
        now = self.clock()
        players = [player for world in self.scene.worlds.values() for player in world.players.values()]
        if not self.confirmed():
            if not players:  # 启动时还没登记上也走到这里
                return
            if not self._at_risk:
                self._at_risk, self._verify_at = True, None
                logger.warning("节点身份不再确认，开始续玩家的持有者租约并每 %d 秒补存 players=%d", _SAVE_INTERVAL, len(players))
                self._spread(players, now)
            self._hasten(players, now)
            await self._renew(players)
        elif self._at_risk:
            self._at_risk, self._verify_at = False, now + _RECOVERY_TAIL
            logger.warning("节点身份恢复确认，补存再跑 %d 秒后核对写权 players=%d", _RECOVERY_TAIL, len(players))
        elif self._verify_at is not None:
            if now < self._verify_at:
                self._hasten(players, now)
                return
            self._verify_at = None
            for player in players:
                player.verify_claim = True
            self._spread(players, now)

    @property
    def save_interval(self) -> float | None:
        """每名玩家隔几秒补存一次；None 表示不用补存，照平时的定时存盘走。"""
        return _SAVE_INTERVAL if self._at_risk or self._verify_at is not None else None

    @staticmethod
    def _spread(players, now: float) -> None:
        for player in players:
            player.save_at = min(player.save_at, now + player.player_id % _SAVE_INTERVAL)

    @staticmethod
    def _hasten(players, now: float) -> None:
        for player in players:
            player.save_at = min(player.save_at, now + _SAVE_INTERVAL)

    async def _renew(self, players) -> None:
        # 冻结、交接、退出中的也续：他们手里同样有还没落定的进度。清掉的玩家不再续，租约自己过期。
        self._slot = (self._slot + 1) % _LEASE_SLOTS
        due = [player.player_id for player in players if player.player_id % _LEASE_SLOTS == self._slot]
        if not due:
            return
        pipe = self.redis.pipeline(transaction=False)
        for player_id in due:
            pipe.set(holder_lease_key(player_id), self.scene.info.node_uuid, px=_LEASE_TTL_MS)
        try:
            await pipe.execute()
        except Exception:
            logger.error("持有者租约续不上，过期之后这些玩家可能被别的节点接走，最多丢 %d 秒进度 players=%d",
                         _SAVE_INTERVAL, len(due), exc_info=True)

    async def run(self) -> None:
        while True:
            await asyncio.sleep(1)
            try:
                await self.tick()
            except Exception:
                logger.exception("节点身份看护失败，下一秒重来")
