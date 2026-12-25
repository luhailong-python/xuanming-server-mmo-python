"""联网形态的玩家在线目录：会话、落点、战斗锁与挂机月卡读玩家域 Redis，节点地址读 etcd 登记，展示字段问 data_service。

读 Redis 或节点登记失败一律抛错：当成「不在线 / 不在战斗」会把整队判成掉线，或把战斗中的人放进下一局。
昵称、等级这些只给人看的字段查不到就留空。
"""

from __future__ import annotations

import logging
import time
from collections.abc import Awaitable, Callable

from google.protobuf.message import Message

from ..client_rpc_router.discovery import format_endpoint
from ..player_locator.keys import (
    SESSION_STATE_DISCONNECTING,
    SESSION_STATE_ONLINE,
    afk_pass_key,
    location_key,
    session_key,
)
from ..protocol import Protocol
from .model import SCENE_NODE_TYPE, PlayerPresence

logger = logging.getLogger(__name__)

NODE_CACHE_TTL_SEC = 2.0
DISPLAY_CACHE_TTL_SEC = 30.0
CACHE_CAPACITY = 20_000


class _TtlCache:
    def __init__(self, ttl_sec: float, load: Callable[..., Awaitable]) -> None:
        self._ttl_sec = ttl_sec
        self._load = load
        self._rows: dict[tuple, tuple[float, Message | None]] = {}

    async def get(self, *key) -> Message | None:
        now = time.monotonic()
        row = self._rows.get(key)
        if row is None or row[0] <= now:
            row = (now + self._ttl_sec, await self._load(*key))
            if len(self._rows) >= CACHE_CAPACITY:
                self._rows.clear()
            self._rows[key] = row
        return row[1]


class RedisPresenceProvider:
    """``PresenceProvider`` 的联网实现。

    ``lookup_node(node_type, zone_id, node_id)`` 查节点登记，``displays(player_ids)`` 查公开资料，没接资料查询时留空。
    """

    def __init__(
        self,
        protocol: Protocol,
        redis,
        lookup_node: Callable[[int, int, int], Awaitable[Message | None]],
        displays: Callable[[list[int]], Awaitable[dict[int, Message]]] | None = None,
    ) -> None:
        self._protocol = protocol
        # Redis Cluster 上战斗锁和会话不在一个槽，一条 MGET 会被拒，要分槽读
        self._mget = getattr(redis, "mget_nonatomic", redis.mget)
        self._displays = displays
        self._nodes = _TtlCache(NODE_CACHE_TTL_SEC, lookup_node)
        self._profiles = _TtlCache(DISPLAY_CACHE_TTL_SEC, self._load_display)

    async def get_presence(self, player_id: int) -> PlayerPresence:
        pid = int(player_id)
        raw_session, raw_location, battle_lock, raw_pass = await self._mget(
            [session_key(pid), location_key(pid), f"battle:lock:{{{pid}}}", afk_pass_key(pid)]
        )
        session = self._protocol.parse("playerlocator.PlayerSession", raw_session or b"")
        location = self._protocol.parse("storage.PlayerLocation", raw_location or b"")
        afk_until_ms = _afk_pass_expiry_ms(raw_pass)
        scene_node_id = _node_id(location.node_id)
        scene = await self._nodes.get(SCENE_NODE_TYPE, int(location.zone_id), scene_node_id) if scene_node_id else None
        profile = await self._profiles.get(pid)
        return PlayerPresence(
            player_id=pid,
            online=session.state == SESSION_STATE_ONLINE,
            in_battle=battle_lock is not None,
            zone_id=int(location.zone_id) or int(session.gate_zone_id),
            scene_node_id=scene_node_id if scene is not None else 0,
            scene_instance_id=scene.node_uuid if scene is not None else "",
            scene_grpc_endpoint=(
                format_endpoint(scene.grpc_endpoint.ip, int(scene.grpc_endpoint.port)) or "" if scene is not None else ""
            ),
            session_id=int(session.session_id),
            gate_node_id=_node_id(session.gate_id),
            gate_instance_id=session.gate_instance_id,
            name=profile.name if profile is not None else "",
            level=int(profile.level) if profile is not None else 0,
            class_id=int(profile.class_id) if profile is not None else 0,
            gender=int(profile.gender) if profile is not None else 0,
            appearance_id=profile.appearance_id if profile is not None else "",
            hosted=session.state == SESSION_STATE_DISCONNECTING and afk_until_ms > time.time_ns() // 1_000_000,
            reconnecting=session.state == SESSION_STATE_DISCONNECTING,
            afk_hosting_until_ms=afk_until_ms,
            minor_play_deadline_ms=int(session.minor_play_deadline_ms),
        )

    async def _load_display(self, player_id: int) -> Message | None:
        if self._displays is None:
            return None
        try:
            return (await self._displays([player_id])).get(player_id)
        except Exception:
            logger.warning("match player display lookup failed player_id=%d", player_id, exc_info=True)
            return None


def _node_id(text: str) -> int:
    return int(text) if text.isascii() and text.isdigit() else 0


def _afk_pass_expiry_ms(raw: bytes | None) -> int:
    """挂机月卡到期时刻：键里存的是秒；没有这个键、或内容不是数字都算没有月卡。"""
    text = (raw or b"").decode("ascii", "replace").strip()
    return int(text) * 1000 if text.isascii() and text.isdigit() else 0
