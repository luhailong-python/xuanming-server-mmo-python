"""按控制面的期望状态对账本地场景归属（对照 C++ scene_ownership_reconciler）。

scene_manager 把场景改派走或拆掉时给原节点发一次 DestroyScene；那一次没送到，或者当时场景里还有人，原节点就一直留着这个
场景：里面的玩家与新频道里的玩家互相看不见，场景谁也回收不了。这里定期读本地每个场景的属主，确认不归本节点就按 DestroyScene
的同一条路疏散、拆除。只读，不写控制域任何键。

本进程和 etcd 失联、租约过期之后，它的节点号可以分给新起的进程，这时属主里的那个号指的是新进程。scene_manager 把每个号最近一次
登记的进程写在 node:{ctl:区}:号:holder；登记的是别人、又比本进程那次更新，就说明号已经不归自己，本地场景全部放手。
"""

import asyncio
from dataclasses import dataclass
import logging
import time

from ..metrics import Counter, Gauge
from ..scene_manager.keys import node_holder_key, scene_node_key

logger = logging.getLogger(__name__)
_SWEEPS = Counter("scene_ownership_sweeps_total", "Scene ownership reconcile rounds on this scene node by outcome.",
                  {"outcome": ("sent", "no_scenes", "redis_unavailable")})
_RELEASES = Counter(
    "scene_ownership_releases_total",
    "Local scenes found no longer owned by this process: drain started, and entities destroyed. Any increase means this node kept "
    "scenes the control plane had moved, torn down, or handed to the process that took over this node id.",
    {"stage": ("drain_started", "destroyed")})
_TRACKED = Gauge("scene_ownership_tracked_scenes", "Local scenes currently tracked by the ownership reconcile.")
_RELEASING = Gauge("scene_ownership_releasing_scenes",
                   "Local scenes already being released and still waiting for their residents to leave.")
_DEFERRED = Gauge("scene_ownership_release_deferred_scenes",
                  "Local scenes found unowned but not released yet because this sweep's relocation budget ran out.")
_SUPERSEDED = Gauge("scene_ownership_superseded",
                    "1 when the latest holder record shows this node id taken over by a newer registration of another process.")
_OWN_HOLDER_KNOWN = Gauge(
    "scene_ownership_own_holder_known",
    "1 once this process has read its own node id holder record. While 0 with local scenes, this node cannot tell that its node id "
    "was taken over.")
_SWEEP_INTERVAL = 10.0
# 一次读数可能落在 scene_manager 两步写入的中间，两次相隔一个周期都说不归本节点，才当成稳定的期望状态。
_CONFIRMATIONS = 2
# scene_manager 改派世界频道是先在新节点建场景、再改属主。刚建好的场景要等过了这段窗口才判。
_CREATE_GRACE = 60.0
_MAX_SCENES_PER_READ = 256
# 每轮最多新开始疏散多少名住户。每一名都是一次存盘、一次交接、一次目标节点的载入，控制域丢数据时不能全部一起来。
_MAX_RELOCATIONS_PER_SWEEP = 200


@dataclass(slots=True)
class _Check:
    world: object
    placed_at: float
    not_mine: int = 0
    releasing: bool = False


class SceneOwnership:
    def __init__(self, scene, control_redis, identity_confirmed, *, clock=time.monotonic) -> None:
        self.scene, self.redis, self.identity_confirmed, self.clock = scene, control_redis, identity_confirmed, clock
        self._checks: dict[int, _Check] = {}
        self._own_revision = 0  # 最近一次见到的本进程那次登记的 etcd 修订号

    async def sweep(self) -> None:
        issued_at, zone_id = self.clock(), self.scene.info.zone_id
        holder_key = node_holder_key(zone_id, str(self.scene.info.node_id))
        worlds = tuple(self.scene.worlds.items())
        unowned, unread, superseded = [], False, False
        for start in range(0, len(worlds), _MAX_SCENES_PER_READ):
            batch = worlds[start:start + _MAX_SCENES_PER_READ]
            try:
                holder, *owners = await self.redis.mget(
                    [holder_key, *(scene_node_key(zone_id, scene_id) for scene_id, _ in batch)])
            except Exception:  # 读不到不是「不归本节点」的证据，也不推翻之前的证据
                unread = True
                logger.warning("场景归属读取失败，本批下一轮再核对 scenes=%d", len(batch), exc_info=True)
                continue
            if self._node_id_taken(holder):
                superseded = True
                logger.error("本节点号已被别的进程接走，放手本地场景 holder=%s scenes=%d", holder, len(batch))
                owners = [None] * len(batch)
            unowned += (check for (scene_id, world), owner in zip(batch, owners, strict=True)
                        if (check := self._observe(scene_id, world, owner, issued_at)) is not None)
        self._release(unowned)
        self._checks = {scene_id: check for scene_id, check in self._checks.items()
                        if self.scene.worlds.get(scene_id) is check.world}
        _SWEEPS.inc(outcome="redis_unavailable" if unread else "sent" if worlds else "no_scenes")
        _SUPERSEDED.set(int(superseded))
        _OWN_HOLDER_KNOWN.set(int(self._own_revision > 0))
        _TRACKED.set(len(self._checks))
        _RELEASING.set(sum(check.releasing for check in self._checks.values()))

    def _node_id_taken(self, record: bytes | None) -> bool:
        """记录是「修订号:进程实例号」。读不到、坏值、比不出先后的都不算被接走：只会少拆，不会多拆。"""
        revision, _, instance = (record or b"").decode("ascii", "replace").partition(":")
        if not (revision.isascii() and revision.isdecimal() and instance):
            return False
        if instance == self.scene.info.node_uuid:
            self._own_revision = int(revision)
            return False
        # 登记还确认有效时，别人的记录只能是本进程登记之前留下的旧值。
        return 0 < self._own_revision < int(revision) and not self.identity_confirmed()

    def _observe(self, scene_id: int, world, owner: bytes | None, issued_at: float) -> _Check | None:
        """记下一次读数；已经能确认不归本节点时返回它的核对状态。"""
        if self.scene.worlds.get(scene_id) is not world:
            return None
        check = self._checks.get(scene_id)
        if check is None or check.world is not world or check.placed_at != world.placed_at:
            # 第一次核对，或 CreateScene 又点到了它（可能正是迁回本节点）：从头算。
            check = self._checks[scene_id] = _Check(world, world.placed_at)
        if owner == str(self.scene.info.node_id).encode():
            if check.releasing:
                logger.info("场景又归本节点，停止疏散 scene_id=%d", scene_id)
                world.draining = check.releasing = False
            check.not_mine = 0
            return None
        check.not_mine += 1
        return check if check.not_mine >= _CONFIRMATIONS and issued_at - world.placed_at >= _CREATE_GRACE else None

    def _release(self, unowned: list[_Check]) -> None:
        budget, started, deferred = _MAX_RELOCATIONS_PER_SWEEP, False, 0
        for check in unowned:
            world, residents = check.world, len(check.world.players)
            if not check.releasing:
                # 没人的随时拆；本轮第一个有人的场景超出预算也放行，不然人比预算多的场景永远疏散不动。
                if started and residents > budget:
                    deferred += 1
                    continue
                budget, started = max(0, budget - residents), started or residents > 0
                check.releasing = True
                _RELEASES.inc(stage="drain_started")
                logger.warning("场景已不归本节点，疏散住户并拆除 scene_id=%d residents=%d", world.scene_id, residents)
            if self.scene.release_world(world):
                _RELEASES.inc(stage="destroyed")
                logger.info("已拆除不归本节点的场景 scene_id=%d", world.scene_id)
        _DEFERRED.set(deferred)

    async def run(self) -> None:
        while True:
            await asyncio.sleep(_SWEEP_INTERVAL)
            try:
                await self.sweep()
            except Exception:
                logger.exception("场景归属对账失败，下一轮重来")
