"""后台扫描的分工：16384 个 slot 分成 256 段，在还在扫的副本里分（作用与节拍同 Go ``slot_shard.go``）。

每个副本每 10 秒在玩家域 Redis 里续一次「还在扫」的登记，30 秒没续算退出。登记放在被扫的这个 Redis，不用 etcd 的服务登记：
连不上它的副本自然掉出去，段归别的副本；etcd 不可用时，断线租约照常到期。扫描自己停了也要让出，所以每种扫描各带一个健康判据。

哪一段归谁由最高随机权重哈希算，各副本看同一张登记表就得出同一个答案，不用 Go 那 256 把段租约去抢。归属只省重复劳动，不是互斥：
登记表变化后的几秒里会有几段重复扫或漏扫，重复的由认领脚本和整字节 CAS 挡住，漏掉的下一轮补上。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Sequence
from contextlib import suppress

from ..cluster import share_of
from . import keys, metrics
from .store import SessionStore

logger = logging.getLogger(__name__)

_CYCLE_SEC = 10.0
LISTED_SEC = 30.0  # 三个周期：漏续一两次不算退出
_SLOTS_PER_SEGMENT = keys.SLOT_COUNT // metrics.SLOT_SEGMENTS


class SlotShare:
    """``role`` 这种扫描里归本副本的 slot。断线租约与死 gate 清扫各登记各的：清扫还要看 etcd，看不清时只让出清扫的段。"""

    def __init__(self, store: SessionStore, role: str, replica: str) -> None:
        self._store, self._role, self._replica = store, role, replica
        self._units = {f"{role}:{segment}": segment for segment in range(metrics.SLOT_SEGMENTS)}
        self._slots: tuple[int, ...] = ()

    def slots(self) -> tuple[int, ...]:
        """此刻归本副本扫的 slot，升序。"""
        return self._slots

    async def refresh(self, healthy: bool) -> None:
        """续登记，按此刻的登记表重算归属。扫描自己停了（``healthy`` 为假）就一段不留，撤掉登记。"""
        if not healthy:
            self._take([])
            await self._store.leave_scan(self._role, self._replica)
            return
        try:
            listed = await self._store.join_scan(self._role, self._replica, int(LISTED_SEC * 1000))
        except Exception:
            # 有主节点连不上。占着份额却扫不到，那些 slot 就没人扫了：撤掉登记让别的副本接手；手里这几段照扫，扫得到多少算多少。
            await self._store.leave_scan(self._role, self._replica)
            raise
        self._take(share_of(listed, self._replica, self._units))

    def _take(self, segments: Sequence[int]) -> None:
        slots = tuple(segment * _SLOTS_PER_SEGMENT + offset for segment in segments for offset in range(_SLOTS_PER_SEGMENT))
        if slots != self._slots:
            logger.info("slot share changed role=%s replica=%s segments=%d", self._role, self._replica, len(segments))
        self._slots = slots
        metrics.SHARD_SEGMENTS.set(len(segments), role=self._role)

    async def run(self, stop: asyncio.Event, healthy: Callable[[], bool]) -> None:
        """每 10 秒续一次；停机时马上让出，不等登记过期。"""
        try:
            while not stop.is_set():
                try:
                    await self.refresh(healthy())
                except Exception as error:
                    logger.error("slot share refresh failed role=%s, still scanning %d slots: %r",
                                 self._role, len(self._slots), error)
                with suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), _CYCLE_SEC)
        finally:
            with suppress(Exception):  # 撤不掉就等它自己过期
                await self.refresh(False)
