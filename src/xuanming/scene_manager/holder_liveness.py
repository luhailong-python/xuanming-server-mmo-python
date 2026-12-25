"""location 记录的持有者是不是已经不可能再写这名玩家：判死、判整区下线、判同号顶替，与持有者存活租约。

对齐 Go ``enterscenelogic.go``（playerLocationOwnerDead / playerLocationOwnerGone）、``owner_replaced.go``、
``own_zone_gone_recheck.go``、``foreign_zone_registry.go`` 与 ``holder_lease.go``。

全部判定拿不准就按「持有者还在」处理：位置记录与 owner_epoch 一个字节不动，上游重试。镜像、负载集、death_at 只用来预筛，
放行之前最后一步都是对 etcd 的线性一致读；屏障没过的请求走不到那一步，不给 etcd 加压。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from enum import Enum

from . import keys
from .config import SceneManagerConfig
from .metrics import SceneManagerMetrics
from .registry_recheck import RECHECK_WAIT_SEC, RegistryEntry
from .store import PlayerPlacementStore, SceneControlStore

logger = logging.getLogger(__name__)

# reentry_barrier_blocked_total / holder_lease_blocked_total 的 site 取值，只能是常量：它们直接变成指标标签。
SITE_DEAD_OWNER_TAKEOVER = "dead_owner_takeover"
SITE_STALE_LOCATION = "stale_location"
SITE_REPLACED_OWNER_TAKEOVER = "replaced_owner_takeover"
SITE_REPLACED_OWNER_LEAVE_RELEASE = "replaced_owner_leave_release"
SITE_LEAVE_RELEASE = "leave_release"

# own_zone_gone_recheck_total 的 scope，同时决定日志怎么说。
SCOPE_NODE = "node"
SCOPE_CHANNEL_OWNER = "channel_owner"
SCOPE_ZONE = "zone"
_WITHHELD = {
    SCOPE_NODE: "taking over its players",
    SCOPE_CHANNEL_OWNER: "moving its world channels",
    SCOPE_ZONE: "treating the locations of the zone as stale",
}

# 同一个对象的日志与重同步请求的最短间隔：崩溃节点名下几千名玩家一起重试时不刷屏。
_NOTICE_INTERVAL_MS = 30_000
_NOTICE_LIMIT = 4096


class OwnerReplaced(Enum):
    NOT_REPLACED = "not_replaced"  # 没有「持有进程已被顶替」的证据，沿用原来的判定
    BARRIER_PENDING = "barrier_pending"
    UNVERIFIED = "unverified"  # 看起来被顶替了，但 etcd 复核没做成
    TAKEOVER = "takeover"


class HolderLiveness:
    def __init__(
        self,
        cfg: SceneManagerConfig,
        *,
        registry,
        control_store: SceneControlStore,
        player_store: PlayerPlacementStore,
        metrics: SceneManagerMetrics,
        clock_ms: Callable[[], int],
    ) -> None:
        self.config = cfg
        self.registry = registry
        self.control_store = control_store
        self.player_store = player_store
        self.metrics = metrics
        self._clock_ms = clock_ms
        # 别的 zone 没有镜像，屏障从本副本第一次直读到它不在册时起算；看到它在册就清掉。键是 (zone, 节点号)，整 zone 用 ""。
        # shortcut: 只在重启时清空，一个死掉的外区节点一条；外区节点以百万计时再加上限。
        self._foreign_absent_since_ms: dict[tuple[int, str], int] = {}
        self._noticed_at_ms: dict[str, int] = {}

    # ── 再入屏障 ────────────────────────────────────────────────────────────

    def _barrier_left_ms(self, since_ms: int | None) -> int:
        """从 ``since_ms`` 起算屏障还剩多久。时刻在将来（时钟回拨）按「刚发生」算。"""
        if since_ms is None:
            return 0
        return max(self.config.reentry_barrier_sec * 1000 - max(int(self._clock_ms()) - since_ms, 0), 0)

    async def death_mark_left_ms(self, zone_id: int, node_id: str) -> int:
        """按领导者写的 death_at，屏障还剩多久；没有标记为 0，读不出来按刚判死算。改派、拆除死节点名下的场景只看它。"""
        try:
            death_at_sec = await self.control_store.get_node_death_at(zone_id, node_id)
        except Exception as exc:
            logger.error("[ReentryBarrier] cannot read death_at; treating the node as just declared dead: zone=%d node=%s err=%s",
                         zone_id, node_id, exc)
            return self.config.reentry_barrier_sec * 1000
        return 0 if death_at_sec is None else self._barrier_left_ms(death_at_sec * 1000)

    def _blocked(self, site: str, zone_id: int, node_id: str, left_ms: int) -> None:
        self.metrics.inc("reentry_barrier_blocked_total", zone_id=zone_id, site=site)
        logger.info(
            "[ReentryBarrier] %s: previous owner just declared dead, reentry barrier needs %.1fs more; "
            "scene ownership unchanged this round: zone=%d node=%s", site, left_ms / 1000, zone_id, node_id,
        )

    async def dead_owner_barrier_left_ms(self, zone_id: int, node_id: str) -> int:
        """持有节点已不在册、只差屏障没走完时还剩多久；不是这种情形为 0。只给重试提示用，不参与放行。"""
        if zone_id != self.config.zone_id:
            return self._barrier_left_ms(self._foreign_absent_since_ms.get((zone_id, node_id)))
        if not self.registry.is_synced() or self.registry.is_node_registered(zone_id, node_id):
            return 0
        return max(
            await self.death_mark_left_ms(zone_id, node_id),
            self._barrier_left_ms(self.registry.observations.node_gone_at_ms.get(node_id)),
        )

    # ── 对 etcd 的权威复核 ──────────────────────────────────────────────────

    def _allow_notice(self, key: str) -> bool:
        now_ms = int(self._clock_ms())
        if 0 <= now_ms - self._noticed_at_ms.get(key, -_NOTICE_INTERVAL_MS) < _NOTICE_INTERVAL_MS:
            return False
        if len(self._noticed_at_ms) >= _NOTICE_LIMIT:
            self._noticed_at_ms.clear()
        self._noticed_at_ms[key] = now_ms
        return True

    async def _gone_from_own_zone(self, scope: str, node_id: str = "") -> bool:
        """etcd 此刻确实没有本 zone 的这个节点号（``scope=zone`` 时：一个场景节点都没有）。读不到、还在册都是 False。"""
        zone_id = self.config.zone_id
        try:
            entries = await self.registry.read_own_zone()
        except Exception as exc:
            self.metrics.inc("own_zone_gone_recheck_total", zone_id=zone_id, scope=scope, result="error")
            if self._allow_notice(f"unverified/{scope}/{node_id}"):
                logger.error(
                    "[OwnZoneRecheck] Cannot re-check the node registration in etcd; not %s (fail-closed): "
                    "zone=%d node=%s err=%r", _WITHHELD[scope], zone_id, node_id, exc,
                )
            return False
        present = [entry for entry in entries if scope == SCOPE_ZONE or entry.node_id == node_id]
        if present:
            self.metrics.inc("own_zone_gone_recheck_total", zone_id=zone_id, scope=scope, result="present")
            if self._allow_notice(f"stale/{scope}/{node_id}"):
                logger.error(
                    "[OwnZoneRecheck] Stale liveness view: etcd shows the node registered while this replica's view has "
                    "dropped it; not %s, requesting a full resync: zone=%d node=%s instance=%s",
                    _WITHHELD[scope], zone_id, present[0].node_id, present[0].instance,
                )
                self.registry.request_resync()
            return False
        self.metrics.inc("own_zone_gone_recheck_total", zone_id=zone_id, scope=scope, result="absent")
        return True

    async def channel_owner_gone(self, node_id: str) -> bool:
        """负载集与屏障都已放行之后，搬走这个节点的世界频道之前调用。

        负载集是领导者按自己的镜像写的派生物，不是独立证据：镜像停住时活着的节点会一直留在它之外，
        搬走它的频道会让同一个频道在两个节点上各有一份活实体。
        """
        return await self._gone_from_own_zone(SCOPE_CHANNEL_OWNER, node_id)

    async def _read_foreign_zone(self, zone_id: int, what: str) -> list[RegistryEntry] | None:
        try:
            entries = await self.registry.read_zone(zone_id)
        except Exception as exc:
            self.metrics.inc("foreign_zone_registry_reads_total", zone_id=zone_id, outcome="error")
            logger.error("[ForeignZone] cannot read zone %d registry; %s stays as it is (fail-closed): %r", zone_id, what, exc)
            return None
        self.metrics.inc("foreign_zone_registry_reads_total", zone_id=zone_id, outcome="ok")
        return entries

    async def _gone_from_foreign_zone(self, zone_id: int, node_id: str, site: str) -> bool:
        """别的 zone 里这个节点（``node_id`` 为空：整个 zone）不在册，且本副本第一次看到它不在册已满一个屏障。"""
        entries = await self._read_foreign_zone(zone_id, f"holder {node_id}" if node_id else "its locations")
        if entries is None:
            return False
        key = (zone_id, node_id)
        if any(not node_id or entry.node_id == node_id for entry in entries):
            self._foreign_absent_since_ms.pop(key, None)
            return False
        left_ms = self._barrier_left_ms(self._foreign_absent_since_ms.setdefault(key, int(self._clock_ms())))
        if left_ms > 0:
            self._blocked(site, zone_id, node_id, left_ms)
            return False
        return True

    # ── 判死 / 判整区下线 ───────────────────────────────────────────────────

    async def owner_dead(self, loc, zone_id: int) -> bool:
        """location 指向的节点已从注册表消失、再入屏障已过，不会再写这名玩家。"""
        if loc is None or zone_id == 0 or not loc.node_id:
            return False
        node_id = loc.node_id
        if zone_id != self.config.zone_id:
            return await self._gone_from_foreign_zone(zone_id, node_id, SITE_DEAD_OWNER_TAKEOVER)
        if not self.registry.is_synced() or self.registry.is_node_registered(zone_id, node_id):
            return False
        if self._barrier_left_ms(self.registry.observations.node_gone_at_ms.get(node_id)) > 0:
            return False
        if await self.control_store.is_node_in_load_set(zone_id, node_id):
            return False
        left_ms = await self.death_mark_left_ms(zone_id, node_id)
        if left_ms > 0:
            self._blocked(SITE_DEAD_OWNER_TAKEOVER, zone_id, node_id, left_ms)
            return False
        return await self._gone_from_own_zone(SCOPE_NODE, node_id)

    async def owner_zone_gone(self, loc, zone_id: int) -> bool:
        """location 所在的 zone 已经一个场景节点都没有（合服后源区永久下线），这条位置记录当作不存在。

        「负载集为空」替代不了注册表的正面证据：负载键丢失时它读作空，节点却都活着。
        """
        if loc is None or zone_id == 0:
            return False
        if zone_id != self.config.zone_id:
            return await self._gone_from_foreign_zone(zone_id, "", SITE_STALE_LOCATION)
        if not self.registry.is_zone_gone(zone_id):
            return False
        node_id = loc.node_id
        if self._barrier_left_ms(self.registry.observations.node_gone_at_ms.get(node_id)) > 0:
            return False
        if await self.control_store.get_node_load_pairs(zone_id):
            return False
        left_ms = await self.death_mark_left_ms(zone_id, node_id) if node_id else 0
        if left_ms > 0:
            self._blocked(SITE_STALE_LOCATION, zone_id, node_id, left_ms)
            return False
        return await self._gone_from_own_zone(SCOPE_ZONE)

    # ── 同号顶替（GO-3） ────────────────────────────────────────────────────

    async def owner_replaced(
        self, player_id: int, loc, zone_id: int, observed_epoch: int, site: str,
    ) -> tuple[OwnerReplaced, int]:
        """节点号还在册，但持有这名玩家的进程实例已经不在了（重启后的新进程复用了节点号）。

        不放行的话，新进程按原代次登记交接资格必被拒，落点又是同物理节点、不铸新代次，玩家永远进不来。
        交接资格点名的实例不是在册实例、也不在本副本镜像的任何键下、etcd 占位键里也没有，才算；再等满一个再入屏障。
        屏障起点取两种证据里早的那个：a = 本副本看到该实例消失；b = 同号现任实例连续在册的起点（持有实例只可能在那之前
        就让出了号）。b 出自镜像，凭它放行之前再向 etcd 证实一次，证实不了就当没有它。

        返回 (结论, 屏障还剩的毫秒数，只在 BARRIER_PENDING 时非 0)。
        """
        not_replaced = (OwnerReplaced.NOT_REPLACED, 0)
        if loc is None or zone_id == 0 or not loc.node_id or observed_epoch == 0:
            return not_replaced
        node_id = loc.node_id
        observations = self.registry.observations
        incumbent: RegistryEntry | None
        if zone_id != self.config.zone_id:
            entries = await self._read_foreign_zone(zone_id, f"the instance check of node {node_id}")
            matches = [entry for entry in entries or () if entry.node_id == node_id]
            incumbent = matches[0] if len(matches) == 1 and matches[0].instance else None
            registered = {entry.instance for entry in entries or ()}
            incumbent_since = None
        else:
            incumbent = observations.incumbent(node_id) if self.registry.is_synced() else None
            registered = {entry.instance for entry in observations.entries}
            incumbent_since = observations.registered_since_ms.get(node_id)
        if incumbent is None:
            return not_replaced
        try:
            raw = await self.player_store.get_handoff_fence(player_id)
            fence = keys.parse_handoff_fence(raw)
            if raw and fence is None:
                raise ValueError(f"malformed handoff fence: {raw!r}")
        except Exception as exc:
            logger.error(
                "[OwnerReplaced] cannot read the holder's handoff fence; keeping the location: player=%d zone=%d node=%s err=%s",
                player_id, zone_id, node_id, exc,
            )
            return not_replaced
        if (
            fence is None or not fence.scene_instance or fence.owner_epoch != observed_epoch
            or fence.scene_instance in registered
        ):
            return not_replaced
        holder = fence.scene_instance

        def pending(left_ms: int) -> tuple[OwnerReplaced, int]:
            # 资格是 F：持有者已在同一段 Lua 里写出交接标记、不再写这一代。交给换手门凭标记判断，
            # 否则失租进程的疏散改派会在屏障内全部被挡住。
            if fence.state == "F":
                return not_replaced
            self.metrics.inc("reentry_barrier_blocked_total", zone_id=zone_id, site=site)
            return OwnerReplaced.BARRIER_PENDING, left_ms

        gone_at = observations.instance_gone_at_ms.get(holder)
        by_incumbent = incumbent_since is not None and (gone_at is None or incumbent_since < gone_at)
        left_ms = self._barrier_left_ms(incumbent_since if by_incumbent else gone_at)
        if left_ms > 0:
            return pending(left_ms)

        # 至多两次复核，合起来只等一个期限。
        instances: dict[str, str] | None = None
        confirmed, error = False, None
        try:
            async with asyncio.timeout(RECHECK_WAIT_SEC):
                instances = await self.registry.read_instances()
                if by_incumbent and holder not in instances and incumbent.create_revision:
                    confirmed = [e for e in await self.registry.read_own_zone() if e.node_id == node_id] == [incumbent]
        except Exception as exc:
            error = exc
        if instances is None:
            self.metrics.inc("owner_replaced_recheck_total", zone_id=zone_id, result="error")
            if self._allow_notice(f"replaced/{holder}"):
                logger.error(
                    "[OwnerReplaced] etcd re-check failed; rejecting retryably without any write: player=%d zone=%d node=%s "
                    "holder_instance=%s err=%r", player_id, zone_id, node_id, holder, error,
                )
            return OwnerReplaced.UNVERIFIED, 0
        if holder in instances:
            # 镜像滞后：它其实在册（多半刚重新登记）。旧的消失记录作废，之后再消失时屏障重新起算。
            self.metrics.inc("owner_replaced_recheck_total", zone_id=zone_id, result="present")
            observations.instance_gone_at_ms.pop(holder, None)
            logger.info(
                "[OwnerReplaced] holder instance is still registered in etcd although this replica's mirror misses it; "
                "keeping the location: player=%d zone=%d node=%s holder_instance=%s", player_id, zone_id, node_id, holder,
            )
            return not_replaced
        self.metrics.inc("owner_replaced_recheck_total", zone_id=zone_id, result="absent")
        if by_incumbent and not confirmed:
            by_incumbent = False
            if self._allow_notice(f"replaced/{holder}"):
                logger.error(
                    "[OwnerReplaced] etcd does not confirm that node %s is still held by the registration in this replica's "
                    "mirror (instance %s, create_revision %d); the reentry barrier is not counted from that registration: "
                    "player=%d zone=%d holder_instance=%s owner_epoch=%d err=%r",
                    node_id, incumbent.instance, incumbent.create_revision, player_id, zone_id, holder, observed_epoch, error,
                )
                if error is None:
                    self.registry.request_resync()
            left_ms = self._barrier_left_ms(gone_at)
            if left_ms > 0:
                return pending(left_ms)
        if gone_at is None and not by_incumbent:
            # 两种证据都没有，本副本第一次确认它不在册：屏障从此刻起算（实际消失只会更早）。
            observations.instance_gone_at_ms[holder] = int(self._clock_ms())
            if self._allow_notice(f"replaced/{holder}"):
                logger.info(
                    "[OwnerReplaced] holder instance is gone from etcd while node %s is now registered by instance %s; "
                    "reentry barrier %ds starts now: player=%d zone=%d holder_instance=%s owner_epoch=%d",
                    node_id, incumbent.instance, self.config.reentry_barrier_sec, player_id, zone_id, holder, observed_epoch,
                )
            return pending(self.config.reentry_barrier_sec * 1000)
        return OwnerReplaced.TAKEOVER, 0

    # ── 持有者存活租约 ──────────────────────────────────────────────────────

    async def lease_keeps_owner(self, player_id: int, zone_id: int, epoch: int, site: str) -> bool:
        """判死成立之后再问一句：持有进程是不是还活着、又没有为当前代写出落盘标记。是就不能按无持有者处理。

        失租而进程还在的节点会给内存里的玩家续这把租约。标记优先于租约：标记是持有者自己的声明「这一代已落盘、不再写」。
        租约读不出来按还在算；标记读不出来按没有标记算。
        """
        state, instance = "held", ""
        try:
            instance = await self.player_store.get_holder_lease(player_id)
            if not instance:
                return False
        except Exception as exc:
            state = "unknown"
            logger.error(
                "[HolderLease] cannot read the holder lease; not treating the location owner as dead: player=%d zone=%d "
                "site=%s err=%s", player_id, zone_id, site, exc,
            )
        else:
            try:
                if keys.marker_releases_epoch(await self.player_store.get_handoff_marker(player_id), epoch):
                    return False
            except Exception as exc:
                logger.error("[HolderLease] cannot read the handoff marker: player=%d zone=%d err=%s", player_id, zone_id, exc)
            logger.info(
                "[HolderLease] location owner is gone from etcd but its process still renews the holder lease; not treating "
                "it as dead: player=%d zone=%d site=%s holder_instance=%s", player_id, zone_id, site, instance,
            )
        self.metrics.inc("holder_lease_blocked_total", zone_id=zone_id, site=site, state=state)
        return True
