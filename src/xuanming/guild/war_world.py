"""帮战要看的场景侧事实：玩家在哪张图哪条线、在不在战斗、该推荐哪条线，以及登记守旗阵时抓拍本人养成。

单进程形态的实现在 `nodes/local_services.py`，集群形态的在这里。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol as TypingProtocol

from google.protobuf.message import Message

from ..protocol import Protocol
from .asset_loop import SceneResolver
from .war_rules import LEYLINE_SCENE_CONFIG_IDS, SAFE_ZONE_SCENE_CONFIG_ID

# 帮战只关心这几张图：主城安全区，和三座灵脉所在的野外图。
WAR_SCENE_CONFIG_IDS = (SAFE_ZONE_SCENE_CONFIG_ID, *LEYLINE_SCENE_CONFIG_IDS.values())

_CAPTURE_GARRISON_PATH = "/scene_node.SceneNodeGrpc/CaptureGarrisonSnapshot"
_OPEN_CHANNEL_STATES = (1, 2)  # SceneChannelState：流畅、繁忙


@dataclass(frozen=True, slots=True)
class PlayerScene:
    """一名玩家此刻在哪。`scene_config_id` 只认 `WAR_SCENE_CONFIG_IDS` 里的图，在别的图上是 0。

    `scene_id` 是他站着的那一条分线，`zone_id` 是这条分线所在的区：可能在别区串门，不一定是他自己的区。
    """

    online: bool = False
    scene_config_id: int = 0
    channel_no: int = 0
    scene_id: int = 0
    zone_id: int = 0

    @property
    def in_safe_zone(self) -> bool:
        return self.online and self.scene_config_id == SAFE_ZONE_SCENE_CONFIG_ID


class WarWorld(TypingProtocol):
    """读取失败一律抛异常，由请求整个报错：把「读不到」当成「不在线、没在打」，玩家会照着错的面板去开战、追人。"""

    async def player_scene(self, player_id: int, zone_id: int) -> PlayerScene: ...

    async def battle_id_of(self, player_id: int) -> int:
        """他正在打的那一局；没在战斗是 0。"""
        ...

    async def recommended_channel(self, zone_id: int, scene_config_id: int) -> tuple[int, int]:
        """这张图推荐去的 (scene_id, 线号)；没有就是 (0, 0)。"""
        ...

    async def capture_garrison_snapshot(self, player_id: int) -> Message | None:
        """抓拍本人此刻的养成，返回 CaptureGarrisonSnapshotResponse；没有场景节点持有他时返回 None。"""
        ...


class NullWarWorld:
    """没有接场景的装配：谁都不在线，开战与守旗登记都会被拒。"""

    async def player_scene(self, player_id: int, zone_id: int) -> PlayerScene:
        return PlayerScene()

    async def battle_id_of(self, player_id: int) -> int:
        return 0

    async def recommended_channel(self, zone_id: int, scene_config_id: int) -> tuple[int, int]:
        return 0, 0

    async def capture_garrison_snapshot(self, player_id: int) -> Message | None:
        raise RuntimeError("guild war has no scene access configured")


class ClusterWarWorld:
    """集群形态：位置与战斗锁读玩家域 Redis，分线目录读场景控制域 Redis，抓拍走玩家所在的场景节点。"""

    def __init__(self, protocol: Protocol, player_redis, control_redis, scenes: SceneResolver) -> None:
        self._protocol = protocol
        self._player_redis = player_redis
        self._control_redis = control_redis
        self._scenes = scenes

    async def player_scene(self, player_id: int, zone_id: int) -> PlayerScene:
        raw = await self._player_redis.get(f"player:{{{player_id}}}:location")
        location = self._protocol.parse("storage.PlayerLocation", bytes(raw or b""))
        if not location.scene_id:
            return PlayerScene()
        scene_zone_id = location.zone_id or zone_id
        for scene_config_id, channel in await self._channels(scene_zone_id, WAR_SCENE_CONFIG_IDS):
            if channel.scene_id == location.scene_id:
                return PlayerScene(True, scene_config_id, channel.channel_no, location.scene_id, scene_zone_id)
        return PlayerScene(online=True, scene_id=location.scene_id, zone_id=scene_zone_id)

    async def battle_id_of(self, player_id: int) -> int:
        return int(await self._player_redis.get(f"battle:lock:{{{player_id}}}") or 0)

    async def recommended_channel(self, zone_id: int, scene_config_id: int) -> tuple[int, int]:
        channels = [channel for _, channel in await self._channels(zone_id, (scene_config_id,))]
        if not channels:
            return 0, 0
        best = next((channel for channel in channels if channel.state in _OPEN_CHANNEL_STATES), channels[0])
        return best.scene_id, best.channel_no

    async def capture_garrison_snapshot(self, player_id: int) -> Message | None:
        target, _ = await self._scenes.resolve(player_id)
        if target is None:
            return None
        request = self._protocol.message("CaptureGarrisonSnapshotRequest", player_id=player_id)
        raw = await target.call(_CAPTURE_GARRISON_PATH, request.SerializeToString(deterministic=True))
        return self._protocol.parse("CaptureGarrisonSnapshotResponse", raw)

    async def _channels(self, zone_id: int, scene_config_ids: Sequence[int]) -> list[tuple[int, Message]]:
        """这几张图在本区的全部分线，每条带上它的场景配置号。"""
        # 同一个区的目录键落在同一个槽位上，集群模式下也能一次取齐。
        rows = await self._control_redis.mget(
            [f"world_channel_directory:{{ctl:{zone_id}}}:{config_id}" for config_id in scene_config_ids]
        )
        return [
            (config_id, channel)
            for config_id, raw in zip(scene_config_ids, rows, strict=True)
            if raw
            for channel in self._protocol.parse("SceneChannelDirectory", bytes(raw)).channels
        ]
