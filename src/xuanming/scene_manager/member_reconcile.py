"""成员集合对账：摘掉 location 早已不指向这里的成员（Go ``scene_member_reconcile.go``）。

scene_manager 在预占之后、落点之前崩溃，或落点之后、摘旧场景之前崩溃，会留下一个位置记录不指向这里的成员。请求路径上没有人会再摘它：
空副本永远不销毁，选线一直躲着它。这里周期性地逐个核对，只由领导者做。
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator

from google.protobuf.message import DecodeError

from . import config

logger = logging.getLogger(__name__)

# 成员连续不指向这里多久才算残留。在途预占的位置记录同样还不指向这里，所以要长过一次进场请求从预占到落点的全部耗时。
STALE_GRACE_MS = 120_000
# 嫌疑记录的上限；记不下的成员这一遍不动，只是晚一点摘。
SUSPECT_LIMIT = 1 << 16

_MemberSet = tuple[int, str]  # (场景号, "") 或 (0, 节点号)


class SceneMemberReconciler:
    """逐个集合走，每轮按两个预算停下，下一轮接着上一轮的位置。遍历位置与嫌疑记录只在本进程内存里，换领导者从头来。"""

    def __init__(self, service) -> None:
        self.service = service
        self.store = service.control_store
        self.players = service.player_store
        self.config = service.config
        self.metrics = service.metrics
        self._walk = self._members()
        self._pass = 0
        # (集合, 玩家号) → (第一次看到的毫秒, 最后看到的那一遍)
        self._suspects: dict[tuple[_MemberSet, int], tuple[int, int]] = {}

    async def _restart(self) -> None:
        await self._walk.aclose()
        self._walk = self._members()
        self._suspects.clear()

    async def _member_sets(self) -> list[_MemberSet]:
        """负载集里的节点，以及它们名下的场景。死节点的集合不归这里管，由死节点收尾删掉。"""
        sets: list[_MemberSet] = []
        for node_id, _ in await self.store.get_node_load_pairs(self.config.zone_id):
            sets.append((0, node_id))
            for scene in await self.store.get_node_scenes(self.config.zone_id, node_id):
                if scene.isascii() and scene.isdigit() and int(scene):
                    sets.append((int(scene), ""))
        return sets

    async def _members(self) -> AsyncIterator[tuple[_MemberSet | None, list[str]]]:
        """一遍接一遍地走全部集合，每发一条 SSCAN 产出一批；走完一遍产出一次 ``None``。"""
        while True:
            for target in await self._member_sets():
                cursor = 0
                while True:
                    try:
                        cursor, members = await self.store.scan_scene_members(self.config.zone_id, *target, cursor)
                    except Exception as exc:
                        logger.error("[SceneMemberReconcile] sscan of scene=%d node=%s failed, skipping this set until the "
                                     "next pass: %r", *target, exc)
                        self.metrics.inc("scene_member_reconcile_members_total", outcome="error")
                        break
                    yield target, members
                    if cursor == 0:
                        break
            # 这一遍没再看到的嫌疑成员已被别的路径摘掉，记录跟着作废。
            self._suspects = {key: seen for key, seen in self._suspects.items() if seen[1] == self._pass}
            self._pass += 1
            self.metrics.inc("scene_member_reconcile_passes_total")
            yield None, []

    async def run_round(self) -> None:
        members_left = self.config.member_reconcile_members_per_round
        for _ in range(self.config.member_reconcile_scans_per_round):
            if not self.service.is_leader():
                await self._restart()
                return
            if members_left <= 0:
                return
            try:
                target, members = await anext(self._walk)
            except Exception:
                await self._restart()  # 列集合时读失败，生成器已经结束
                raise
            if target is None:
                return
            for start in range(0, len(members), config.MEMBER_SCAN_COUNT):
                await self._check(target, members[start:start + config.MEMBER_SCAN_COUNT])
            members_left -= len(members)

    def _grace_elapsed(self, suspect: tuple[_MemberSet, int]) -> bool:
        now_ms = int(self.service._clock_ms())
        first_seen, _ = self._suspects.get(suspect, (now_ms, 0))
        if suspect in self._suspects or len(self._suspects) < SUSPECT_LIMIT:
            self._suspects[suspect] = first_seen, self._pass
        return now_ms - first_seen >= STALE_GRACE_MS

    async def _check(self, target: _MemberSet, members: list[str]) -> None:
        scene_id, node_id = target
        zone_id = self.config.zone_id
        players = []
        for member in members:
            if member.isascii() and member.isdigit() and int(member):
                players.append(int(member))
                continue
            # 不是玩家号就没有位置记录可核，留着它这个副本永远不销毁。
            await self.store.remove_member_text(zone_id, scene_id, node_id, member)
            logger.error("[SceneMemberReconcile] removed malformed member %r of scene=%d node=%s", member, scene_id, node_id)
            self.metrics.inc("scene_member_reconcile_members_total", outcome="malformed")
        if not players:
            return
        try:
            locations = await self.players.read_locations(players)
        except Exception as exc:
            # 读不到就不知道是不是残留，这批留到下一遍。
            logger.error("[SceneMemberReconcile] read %d player locations failed: %r", len(players), exc)
            self.metrics.inc("scene_member_reconcile_members_total", outcome="error")
            return
        for player_id, raw in zip(players, locations):
            self.metrics.inc("scene_member_reconcile_members_total",
                             outcome=await self._settle((target, player_id), raw))

    async def _settle(self, suspect: tuple[_MemberSet, int], raw: bytes) -> str:
        (scene_id, node_id), player_id = suspect
        zone_id = self.config.zone_id
        loc = self.service.protocol.message("storage.PlayerLocation") if raw else None
        try:
            if loc is not None:
                loc.ParseFromString(raw)
        except DecodeError as exc:
            logger.error("[SceneMemberReconcile] location of player %d is corrupt, keeping the member: %s", player_id, exc)
            return "skipped"
        if any(self.service._location_overlap(loc, scene_id, zone_id, node_id)):
            self._suspects.pop(suspect, None)
            return "ok"
        if not self._grace_elapsed(suspect):
            return "skipped"
        try:
            # 摘完会再读一次位置记录，这时指向这里就加回去：刚好落点到这里的玩家不会被误摘。
            await self.service._remove_scene_member(player_id, scene_id, zone_id, node_id)
        except Exception as exc:
            logger.error("[SceneMemberReconcile] remove player %d from scene=%d node=%s failed: %r",
                         player_id, scene_id, node_id, exc)
            return "error"
        self._suspects.pop(suspect, None)
        logger.info("[SceneMemberReconcile] removed stale member: player=%d scene=%d node=%s", player_id, scene_id, node_id)
        return "removed"
