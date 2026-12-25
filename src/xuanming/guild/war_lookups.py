"""帮战向别的服务问的两件事：玩家够不够参战等级、两个人是不是好友。都只问一次，一秒内没答就算没问到。"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Collection, Mapping
from typing import Any
from typing import Protocol as TypingProtocol

from ..protocol import Protocol
from .war_roster import LevelGate

logger = logging.getLogger(__name__)

_LOOKUP_TIMEOUT_SEC = 1.0
_REACHED_TTL_MS = 3_600_000
_REACHED_LIMIT = 100_000
_CHECK_RELATIONS_PATH = "/friendpb.ClientPlayerFriend/BatchCheckSocialRelations"


class PlayerDisplayDirectory(TypingProtocol):
    async def batch_get_player_display(self, player_ids: Collection[int]) -> Mapping[int, Any]:
        """一批玩家的公开资料，帮战只用其中的 `level`；没读到的人不在结果里。"""
        ...


class FriendRelations(TypingProtocol):
    async def are_friends(self, player_id: int, other_id: int) -> bool:
        """两人此刻是不是好友。问不到抛异常。"""
        ...


class PlayerLevels:
    """玩家够不够参战等级（GuildWarRule.min_level）。等级取自 data_service 的公开资料，也就是最近一次落盘的等级；升级当场就落盘。

    到过门槛的人在本进程里记一小时不再问：野外每个人每隔几秒就来问一次附近的人，而他们绝大多数早过了门槛。
    等级只升不降，会让记录过时的只有回档，所以不永久记。
    """

    def __init__(
        self, directory: PlayerDisplayDirectory | None, min_level: int, clock_ms: Callable[[], int]
    ) -> None:
        self._directory = directory
        self._min_level = min_level
        self._clock_ms = clock_ms
        self._reached_until_ms: dict[int, int] = {}  # 先记的排在前面

    async def gates_of(self, player_ids: Collection[int]) -> dict[int, LevelGate]:
        """这些人各自够不够格。问不到的是 UNREAD，不按 0 级判：开局与发追杀令回「服务繁忙」，面板只把按钮置灰。"""
        now_ms = self._clock_ms()
        gates = {pid: LevelGate.REACHED for pid in player_ids if now_ms < self._reached_until_ms.get(pid, 0)}
        asked = [pid for pid in player_ids if pid not in gates]
        displays = await self._ask(asked) if asked else {}
        for pid in asked:
            if pid not in displays:
                gates[pid] = LevelGate.UNREAD
            elif displays[pid].level < self._min_level:
                gates[pid] = LevelGate.TOO_LOW
            else:
                gates[pid] = LevelGate.REACHED
                self._remember(pid, now_ms)
        return gates

    async def _ask(self, player_ids: Collection[int]) -> Mapping[int, Any]:
        if self._directory is None:
            logger.error("guild war player levels cannot be read: no player directory is configured")
            return {}
        try:
            async with asyncio.timeout(_LOOKUP_TIMEOUT_SEC):
                return await self._directory.batch_get_player_display(player_ids)
        except Exception as exc:
            logger.error("guild war read levels of %d players failed: %r", len(player_ids), exc)
            return {}

    def _remember(self, player_id: int, now_ms: int) -> None:
        self._reached_until_ms.pop(player_id, None)
        if len(self._reached_until_ms) >= _REACHED_LIMIT:
            del self._reached_until_ms[next(iter(self._reached_until_ms))]
        self._reached_until_ms[player_id] = now_ms + _REACHED_TTL_MS


class GrpcFriendRelations:
    """向好友服核好友关系。"""

    def __init__(self, protocol: Protocol, call: Callable[..., Awaitable[bytes]]) -> None:
        self._protocol = protocol
        self._call = call

    async def are_friends(self, player_id: int, other_id: int) -> bool:
        request = self._protocol.message(
            "friendpb.BatchCheckSocialRelationsRequest", side_a_player_ids=[player_id], side_b_player_ids=[other_id]
        )
        async with asyncio.timeout(_LOOKUP_TIMEOUT_SEC):
            raw = await self._call(_CHECK_RELATIONS_PATH, request.SerializeToString())
        reply = self._protocol.parse("friendpb.BatchCheckSocialRelationsResponse", raw)
        if reply.error_message.id:
            raise RuntimeError(f"friend service answered tip {reply.error_message.id}")
        return reply.all_are_friends
