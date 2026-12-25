"""生死状要问别的服务的四件事：好友服核拉黑与互为好友，场景核免战与资费，帮会服查归属，聊天服发全服播报。

没问到一律抛错，由 ``JianghuManager`` 回「服务忙」；播报发不出去它只记日志。
"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Awaitable, Callable, Sequence

from google.protobuf.message import Message

from ..protocol import Protocol
from .errors import ERR_GUILD_NOT_IN_GUILD, ERR_MATCH_CHALLENGE_TARGET_OFFLINE
from .gather import PresenceProvider
from .jianghu import WRIT_TIER_GOLD_ITEM, JianghuManager, JianghuRuleConfig, evaluate_scene_eligibility_response
from .store import MatchStore

_TIMEOUT_SEC = 2.0
_GUILD_TIMEOUT_SEC = 1.0  # 归属要逐人问

ServiceCall = Callable[[str, bytes], Awaitable[bytes]]  # (path, body) -> reply
SceneCall = Callable[[str, str, bytes], Awaitable[bytes]]  # (endpoint, path, body) -> reply


class JianghuRemote:
    def __init__(
        self, protocol: Protocol, presence: PresenceProvider, *,
        call_friend: ServiceCall, call_guild: ServiceCall, call_chat: ServiceCall, call_scene: SceneCall,
    ) -> None:
        self._protocol = protocol
        self._presence = presence
        self._call_friend = call_friend
        self._call_guild = call_guild
        self._call_chat = call_chat
        self._call_scene = call_scene

    async def _ask(
        self, call: ServiceCall, path: str, request: Message, response_type: str, timeout_sec: float = _TIMEOUT_SEC
    ) -> Message:
        async with asyncio.timeout(timeout_sec):
            raw = await call(path, request.SerializeToString())
        return self._protocol.parse(response_type, raw)

    async def social_relations(self, side_a: Sequence[int], side_b: Sequence[int]) -> tuple[bool, bool]:
        """(两边之间有没有任意一对拉黑, 是不是全员互为好友)"""
        path = "/friendpb.ClientPlayerFriend/BatchCheckSocialRelations"
        request = self._protocol.message(
            "friendpb.BatchCheckSocialRelationsRequest", side_a_player_ids=side_a, side_b_player_ids=side_b
        )
        reply = await self._ask(self._call_friend, path, request, "friendpb.BatchCheckSocialRelationsResponse")
        _require_answered(path, reply)
        return reply.has_any_block, reply.all_are_friends

    async def scene_eligibility(
        self, side_a: list[int], side_b: list[int], payer_id: int, writ_tier: int, rule: JianghuRuleConfig,
        all_are_friends: bool,
    ) -> int:
        """问每个人所在的场景：开没开闭关免战、发起方队长付不付得起。返回提示码，0 是都行。"""
        by_endpoint: dict[str, list[int]] = {}
        for player_id in (*side_a, *side_b):
            endpoint = (await self._presence.get_presence(player_id)).scene_grpc_endpoint
            if not endpoint:
                return ERR_MATCH_CHALLENGE_TARGET_OFFLINE  # 还没进场景，或者他那个场景刚下线
            by_endpoint.setdefault(endpoint, []).append(player_id)
        for endpoint, player_ids in by_endpoint.items():
            request = self._protocol.message("CheckJianghuDuelEligibilityRequest", player_ids=player_ids)
            if payer_id in player_ids:
                request.payer_player_id, request.writ_tier = payer_id, writ_tier
                if writ_tier == WRIT_TIER_GOLD_ITEM:
                    request.item_config_id = rule.gold_writ_item_id
                else:
                    request.silver_cost = rule.silver_writ_cost
            reply = await self._ask(
                functools.partial(self._call_scene, endpoint), "/scene_node.SceneNodeGrpc/CheckJianghuDuelEligibility",
                request, "CheckJianghuDuelEligibilityResponse",
            )
            code = evaluate_scene_eligibility_response(
                reply, payer_player_id=request.payer_player_id, side_a_ids=side_a, all_are_friends=all_are_friends
            )
            if code:
                return code
        return 0

    async def guild_of(self, player_id: int) -> tuple[int, str]:
        """他此刻的帮会；没入帮是 ``(0, "")``。帮会服查库失败回的也是提示码，不能一起当成没入帮。"""
        path = "/guildpb.GuildService/GetPlayerGuild"
        request = self._protocol.message("guildpb.GetPlayerGuildRequest", player_id=player_id)
        reply = await self._ask(
            self._call_guild, path, request, "guildpb.GetPlayerGuildResponse", _GUILD_TIMEOUT_SEC
        )
        if reply.error_message.id == ERR_GUILD_NOT_IN_GUILD:
            return 0, ""
        _require_answered(path, reply)
        return reply.guild.guild_id, reply.guild.name

    async def publish_world_notice(self, notice: Message) -> None:
        path = "/chatpb.ClientPlayerChat/PublishSystemWorldNotice"
        _require_answered(
            path, await self._ask(self._call_chat, path, notice, "chatpb.PublishSystemWorldNoticeResponse")
        )


def _require_answered(path: str, reply: Message) -> None:
    if reply.error_message.id:
        raise RuntimeError(f"{path} answered tip {reply.error_message.id}")


def connect_jianghu(
    protocol: Protocol, store: MatchStore, presence: PresenceProvider, *,
    call_friend: ServiceCall, call_guild: ServiceCall, call_chat: ServiceCall, call_scene: SceneCall,
) -> JianghuManager:
    """正式装配走这里：四处外部依赖一次接齐，少给一个就起不来。集群与单进程只差传进来的 call。"""
    remote = JianghuRemote(
        protocol, presence, call_friend=call_friend, call_guild=call_guild, call_chat=call_chat, call_scene=call_scene
    )
    return JianghuManager(
        protocol, store, presence,
        social_checker=remote.social_relations,
        eligibility_checker=remote.scene_eligibility,
        guild_resolver=remote.guild_of,
        world_notice_publisher=remote.publish_world_notice,
    )
