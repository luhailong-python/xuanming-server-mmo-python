"""世界频道的后台维护，只由领导者做：清掉已下架地图的频道、把频道迁到该在的节点、按人数扩缩容。

对齐 Go ``orphan_cleanup.go``、``world_rebalance.go``、``node_drain.go`` 与 ``world_autoscale.go``。换主重叠时两个副本会同时动手一小会儿，
靠每次写各自的条件兜住：改派与拆除按属主比较，伸缩按期望频道数与冷却比较。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from . import errors
from .service import assign_node_by_hash

logger = logging.getLogger(__name__)

# 迁移的理由，也是 rebalance_migrations_total 的标签；执行按这个顺序。
NODE_DRAINING = "node_draining"  # 属主活着、自报计划下线：有人也迁，住户由老节点疏散过来
NODE_GONE = "node_gone"  # 属主死了，或者不再托管世界频道
BETTER_HOME = "better_home"  # 属主好好的，只是哈希换了位置：没人才迁


@dataclass(frozen=True, slots=True)
class ChannelMove:
    conf_id: int
    scene_id: int
    owner: str
    target: str
    reason: str


class WorldChannelKeeper:
    def __init__(self, service) -> None:
        self.service = service
        self.store = service.control_store
        self.registry = service.node_registry
        self.config = service.config
        self.metrics = service.metrics
        self.zone_id = service.config.zone_id

    async def _owner_confirmed_gone(self, owner: str, not_gone: set[str]) -> bool:
        """死属主名下的东西动手之前向 etcd 复核。没放行的本轮记住，同一个节点名下几十个频道不必各等一次读。"""
        if owner in not_gone:
            return False
        if await self.service.liveness.channel_owner_gone(owner):
            return True
        not_gone.add(owner)
        return False

    # ── 孤儿频道清理 ────────────────────────────────────────────────────────

    async def cleanup_orphans(self) -> int:
        """拆掉 World 表里已经没有的地图的频道，返回清掉的地图数。候选只取期望数哈希里出现过的地图，不扫键空间。"""
        valid = set(self.service._world_conf_ids)
        if not valid:
            return 0  # 表是空的多半是没读到，不是所有地图都下架了
        removed = 0
        for field in await self.store.list_desired_world_confs(self.zone_id):
            if not (field.isascii() and field.isdigit()):
                logger.error("[OrphanCleanup] malformed conf field %r in zone %d; skipping", field, self.zone_id)
                continue
            if int(field) in valid or not self.service.is_leader():
                continue
            try:
                removed += await self._delete_orphan_group(int(field))
            except Exception as exc:
                logger.error("[OrphanCleanup] zone=%d conf=%s left for the next round: %r", self.zone_id, field, exc)
        return removed

    async def _delete_orphan_group(self, conf_id: int) -> bool:
        listed = await self.store.get_world_channels(self.zone_id, conf_id)
        listed += await self.store.get_world_draining_channels(self.zone_id, conf_id)
        # 先把整组的属主都读完、屏障都判完再动手。边读边拆的话，读到一半失败会留下「集合里列着、映射已删」的频道，
        # 进场路径会把它当成失效频道重建出来。
        owners = {}
        for scene_id in sorted({int(member) for member in listed if member.isascii() and member.isdigit()}):
            owner = await self.store.get_scene_node(self.zone_id, scene_id)
            if (owner and not await self.service._is_node_alive(self.zone_id, owner)
                    and not await self.service.dead_owner_settled(owner)):
                return False
            owners[scene_id] = owner
        torn_down = [
            await self.service.tear_down_world_channel(
                conf_id, scene_id, owner, kind="world_orphan", reason="orphan_channel_cleanup")
            for scene_id, owner in owners.items()
        ]
        if not all(torn_down):
            return False  # 拆掉的已经摘出集合，剩下的映射都还在，下一轮接着拆
        await self.store.delete_world_channel_group(self.zone_id, conf_id)
        logger.info("[OrphanCleanup] removed orphan channel set zone=%d conf=%d scenes=%d", self.zone_id, conf_id, len(owners))
        return True

    # ── 迁移 ────────────────────────────────────────────────────────────────

    async def plan_moves(self) -> list[ChannelMove]:
        """按当前开放的世界节点重算每条频道该在哪，列出要迁的。

        shortcut: 目标只避开计划下线的节点，不看它们的构建版本；滚动升级时没人的频道可能先迁到也要被换下的旧版节点上，多迁一次。
        一次升级要换的节点很多时，按 Go nodeAdmissionView.placementRing 避开外出构建。
        """
        zone_id, store = self.zone_id, self.store
        nodes = sorted(await self.service._get_nodes_for_purpose(zone_id, errors.NodePurpose.WORLD))
        if not nodes:
            return []
        moves = []
        for conf_id in self.service._world_conf_ids:
            for member in await store.get_world_channels(zone_id, conf_id):
                scene_id = int(member)
                owner = await store.get_scene_node(zone_id, scene_id)
                target = assign_node_by_hash(scene_id, nodes)
                if owner == target:
                    continue
                if owner and self.registry.is_node_identity_ambiguous(zone_id, owner):
                    logger.error("[Rebalance] scene=%d owner node %s has duplicate registrations; refusing migration", scene_id, owner)
                    continue
                if owner in nodes:
                    reason = BETTER_HOME
                    if await store.get_scene_member_count(zone_id, scene_id) > 0:
                        continue
                elif owner and self.registry.is_node_draining(zone_id, owner) and await store.is_node_in_load_set(zone_id, owner):
                    reason = NODE_DRAINING
                else:
                    reason = NODE_GONE
                    if owner and await store.is_node_in_load_set(zone_id, owner):
                        # 还活着，只是不再托管世界频道：有人就不迁，场景状态没法跨节点热迁移。
                        if await store.get_scene_member_count(zone_id, scene_id) > 0:
                            continue
                    elif owner and not await self.service.dead_owner_settled(owner):
                        continue
                moves.append(ChannelMove(conf_id, scene_id, owner, target, reason))
        return moves

    async def rebalance(self, *, draining_only: bool = False) -> None:
        """迁一轮。计划下线的节点有时限，它的频道不占每轮名额；其余先迁失去属主的，再迁换了位置的空频道。"""
        moves = await self.plan_moves()
        budget = self.config.max_rebalance_migrations_per_round
        not_gone: set[str] = set()
        failed_targets: set[str] = set()  # 多半是连不上：剩下要搬去那里的不再各等一次超时，否则会堵住同步循环
        for reason in (NODE_DRAINING,) if draining_only else (NODE_DRAINING, NODE_GONE, BETTER_HOME):
            queued = [move for move in moves if move.reason == reason]
            self.metrics.set("rebalance_pending", len(queued), zone_id=self.zone_id, reason=reason)
            for move in queued:
                if not self.service.is_leader():
                    return  # 剩下的由新领导者重新规划
                if reason != NODE_DRAINING and budget <= 0:
                    return
                if move.target in failed_targets:
                    continue
                outcome = await self._migrate(move, not_gone)
                self.metrics.inc("rebalance_migrations_total", zone_id=self.zone_id, reason=reason, outcome=outcome)
                if outcome == "failed":
                    failed_targets.add(move.target)
                elif outcome == "migrated" and reason != NODE_DRAINING:
                    budget -= 1

    async def _migrate(self, move: ChannelMove, not_gone: set[str]) -> str:
        zone_id = self.zone_id
        try:
            if (move.owner and not await self.store.is_node_in_load_set(zone_id, move.owner)
                    and not await self._owner_confirmed_gone(move.owner, not_gone)):
                return "withheld"
            # 迁走之前读：迁走之后新建的镜像会跟着新属主，只有这些留在老节点上。
            mirrors = await self.store.get_scene_mirrors(zone_id, move.scene_id)
            owner = await self.service.move_world_channel(zone_id, move.conf_id, move.scene_id, move.owner, move.target)
        except Exception as exc:
            logger.error("[Rebalance] conf=%d scene=%d %s -> %s (%s) failed, ownership unchanged: %r",
                         move.conf_id, move.scene_id, move.owner, move.target, move.reason, exc)
            return "failed"
        if owner != move.target:
            return "failed"
        logger.info("[Rebalance] conf=%d scene=%d migrated %s -> %s (%s) cascaded_mirrors=%d",
                    move.conf_id, move.scene_id, move.owner, move.target, move.reason, len(mirrors))
        for mirror in mirrors:
            # 镜像与源共置，图的是复用源的常驻数据；源搬走了，留在老节点上的只会拖住老节点下线。
            if mirror.isascii() and mirror.isdigit() and int(mirror) != move.scene_id:
                try:
                    await self.service._destroy_instance_force(zone_id, int(mirror), reason="source_migrated")
                    await self.store.remove_scene_mirror(zone_id, move.scene_id, int(mirror))
                except Exception as exc:
                    logger.error("[Rebalance] mirror %s of migrated scene %d stays until it goes idle: %r", mirror, move.scene_id, exc)
        return "migrated"

    # ── 按人数扩缩容 ────────────────────────────────────────────────────────

    async def autoscale(self) -> None:
        """跑一轮：先把上一轮没排干净的频道往前推，再逐张地图看要不要扩、要不要缩。"""
        not_gone: set[str] = set()
        for conf_id in self.service._world_conf_ids:
            if not self.service.is_leader():
                return
            try:
                for member in await self.store.get_world_draining_channels(self.zone_id, conf_id):
                    await self._advance_drain(conf_id, int(member), not_gone)
                await self._autoscale_map(conf_id, not_gone)
            except Exception as exc:
                # 人数、排空标记或期望数有一样读不到，这张图这一轮就不动：伸缩是可选动作，下一轮再来。
                logger.error("[WorldAutoscale] zone=%d conf=%d round abandoned: %r", self.zone_id, conf_id, exc)

    async def _autoscale_map(self, conf_id: int, not_gone: set[str]) -> None:
        scale_out, scale_in = self.config.world_autoscale_scale_out_players, self.config.world_autoscale_scale_in_players
        loads = []
        for member in await self.store.get_world_channels(self.zone_id, conf_id):
            if not await self.store.is_scene_draining(self.zone_id, int(member)):
                loads.append((await self.store.get_scene_member_count(self.zone_id, int(member)), int(member)))
        if not loads or await self.store.in_world_scale_cooldown(self.zone_id, conf_id):
            return
        loads.sort()
        if loads[0][0] >= scale_out:  # 最闲的都到线了，才是所有频道都到线
            await self._scale_out(conf_id, len(loads))
            return
        if len(loads) <= self.config.world_autoscale_min_channels:
            return
        for players, scene_id in loads:
            if players >= scale_in:
                return
            # 镜像与源共置，源没了镜像就成了谁也进不去的孤儿；缩容是可选动作，不值得为它把镜像里的人踢出来。
            if await self.store.get_scene_mirrors(self.zone_id, scene_id):
                continue
            # 剩下的频道得装得下它的人，还不能因此到扩容线，否则缩完立刻又扩，玩家被来回改派。
            if sum(max(scale_out - other, 0) for other, sid in loads if sid != scene_id) >= players:
                await self._begin_drain(conf_id, scene_id, players, not_gone)
                return

    def _clamp(self, channels: int) -> int:
        maximum = self.config.world_autoscale_max_channels
        return max(min(channels, maximum) if maximum else channels, self.config.world_autoscale_min_channels)

    async def _desired(self, conf_id: int) -> int:
        return await self.store.get_or_seed_desired_world_channels(
            self.zone_id, conf_id, self.config.channel_count_for(conf_id))

    def _committed(self, conf_id: int, action: str, outcome: int) -> bool:
        if outcome == 1:
            return True
        # 0 = 频道已被别人摘走，2 = 别的领导者抢先伸缩了，3 = 期望频道数在读过之后变了或存的是坏值。都什么也没写。
        log = logger.error if outcome == 3 else logger.info
        log("[WorldAutoscale] zone=%d conf=%d: %s not committed this round (outcome %d)", self.zone_id, conf_id, action, outcome)
        return False

    async def _scale_out(self, conf_id: int, channels: int) -> None:
        desired, maximum = await self._desired(conf_id), self.config.world_autoscale_max_channels
        if maximum and desired >= maximum:
            logger.error("[WorldAutoscale] zone=%d conf=%d: every channel is at the scale-out line but the maximum of %d "
                         "channels is reached; the map is over capacity", self.zone_id, conf_id, maximum)
            self.metrics.inc("world_autoscale_total", zone_id=self.zone_id, action="scale_out", outcome="max_reached")
            return
        outcome = await self.store.commit_world_scale_out(
            zone_id=self.zone_id, conf_id=conf_id, desired=desired, new_desired=self._clamp(desired + 1),
            cooldown_sec=self.config.world_autoscale_cooldown_sec,
        )
        if self._committed(conf_id, "scale-out", outcome):
            await self.service.init_world_scenes(self.zone_id, (conf_id,), wait_for_lock=True)  # 玩家现在就挤着，不等下一轮补建
            logger.info("[WorldAutoscale] zone=%d conf=%d: all %d channel(s) full, scaled out", self.zone_id, conf_id, channels)
            self.metrics.inc("world_autoscale_total", zone_id=self.zone_id, action="scale_out", outcome="ok")

    async def _begin_drain(self, conf_id: int, scene_id: int, players: int, not_gone: set[str]) -> None:
        desired = await self._desired(conf_id)
        outcome = await self.store.begin_drain_world_channel(
            zone_id=self.zone_id, conf_id=conf_id, scene_id=scene_id, desired=desired, new_desired=self._clamp(desired - 1),
            cooldown_sec=self.config.world_autoscale_cooldown_sec, drain_ttl_sec=self.config.world_autoscale_drain_ttl_sec,
        )
        if self._committed(conf_id, "scale-in", outcome):
            logger.info("[WorldAutoscale] zone=%d conf=%d: draining channel %d with %d player(s), removed from routing",
                        self.zone_id, conf_id, scene_id, players)
            self.metrics.inc("world_autoscale_total", zone_id=self.zone_id, action="scale_in", outcome="ok")
            await self._advance_drain(conf_id, scene_id, not_gone)

    async def _advance_drain(self, conf_id: int, scene_id: int, not_gone: set[str]) -> None:
        """把一条排空中的频道往前推一步。每次重新看真实的属主与人数，不记做到第几步：中途崩溃、换主都从现状接着来。"""
        owner = await self.store.get_scene_node(self.zone_id, scene_id)
        if owner and await self.service._is_node_alive(self.zone_id, owner):
            players = await self.store.get_scene_member_count(self.zone_id, scene_id)
            # 有人时节点只把人改派走、留着场景，没人才真拆；幂等，每轮都发。
            await self.service.scene_nodes.destroy_scene(self.zone_id, owner, scene_id=scene_id)
            if players > 0:
                return
        elif owner and not (await self.service.dead_owner_settled(owner) and await self._owner_confirmed_gone(owner, not_gone)):
            return
        if await self.service.tear_down_world_channel(
                conf_id, scene_id, owner, kind="world_drain", reason="world_channel_scale_in"):
            self.metrics.inc("world_autoscale_total", zone_id=self.zone_id, action="scale_in", outcome="drained")
