"""生死状要问好友、场景、帮会、聊天四个服务：问得对、问不到就不开，而且正式装配都接上了。"""

import asyncio
from contextlib import AsyncExitStack

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from match_store_kit import PROTOCOL, World, caller
from xuanming.cluster import LocalDirectory
from xuanming.login.caller_auth import CallerVerifier
from xuanming.match.config import MatchConfig
from xuanming.match.errors import (
    ERR_GUILD_NOT_IN_GUILD,
    ERR_JIANGHU_INSUFFICIENT_WRIT_OR_SILVER,
    ERR_JIANGHU_SERVICE_BUSY,
    ERR_JIANGHU_TARGET_REFUSES_STRANGERS,
    ERR_MATCH_CHALLENGE_TARGET_OFFLINE,
)
from xuanming.match.gather import MemoryPresenceProvider
from xuanming.match.jianghu import WRIT_TIER_GOLD_ITEM, WRIT_TIER_SILVER, JianghuManager, JianghuRuleConfig
from xuanming.match.jianghu_remote import JianghuRemote
from xuanming.match.model import PlayerPresence
from xuanming.match.node import open_service
from xuanming.match.store import MemoryMatchStore
from xuanming.nodes.local_services import LocalServiceHub

RULE = JianghuRuleConfig()


class _Services:
    """四个服务的替身：``replies`` 按方法名回话（给异常就抛），``asked`` 记下 (场景地址, 请求)。"""

    def __init__(self, *, scenes: dict[int, str] | None = None, **replies) -> None:
        self.asked: list[tuple[str, object]] = []
        self._replies = replies
        presence = MemoryPresenceProvider()
        for player_id, endpoint in (scenes or {}).items():
            presence.set_presence(PlayerPresence(player_id=player_id, online=True, scene_grpc_endpoint=endpoint))
        self.remote = JianghuRemote(
            PROTOCOL, presence, call_friend=self._call, call_guild=self._call, call_chat=self._call,
            call_scene=self._call_at,
        )

    async def _call(self, path: str, body: bytes) -> bytes:
        return await self._call_at("", path, body)

    async def _call_at(self, endpoint: str, path: str, body: bytes) -> bytes:
        request_type = {
            "BatchCheckSocialRelations": "friendpb.BatchCheckSocialRelationsRequest",
            "CheckJianghuDuelEligibility": "CheckJianghuDuelEligibilityRequest",
            "GetPlayerGuild": "guildpb.GetPlayerGuildRequest",
            "PublishSystemWorldNotice": "chatpb.PublishSystemWorldNoticeRequest",
        }[path.rpartition("/")[2]]
        request = PROTOCOL.parse(request_type, body)
        self.asked.append((endpoint, request))
        reply = self._replies[path.rpartition("/")[2]]
        if callable(reply):
            reply = reply(request)
        if isinstance(reply, Exception):
            raise reply
        return reply.SerializeToString()


def _reply(message_type: str, tip: int = 0, **fields):
    message = PROTOCOL.message(message_type, **fields)
    message.error_message.id = tip
    return message


def test_the_friend_service_is_asked_about_both_sides():
    async def run():
        services = _Services(BatchCheckSocialRelations=_reply(
            "friendpb.BatchCheckSocialRelationsResponse", has_any_block=True, all_are_friends=False,
        ))
        assert await services.remote.social_relations([1, 2], [3, 4]) == (True, False)
        ((_, request),) = services.asked
        assert (list(request.side_a_player_ids), list(request.side_b_player_ids)) == ([1, 2], [3, 4])

    asyncio.run(run())


def test_each_scene_is_asked_once_and_only_the_captains_scene_checks_the_fee():
    def scene_reply(request):
        reply = _reply("CheckJianghuDuelEligibilityResponse", payer_has_sufficient_fee=bool(request.payer_player_id))
        for player_id in request.player_ids:
            reply.players.add(player_id=player_id, online_on_node=True, duel_refuse_strangers=player_id == 4)
        return reply

    async def run():
        services = _Services(scenes={1: "scene:a", 2: "scene:b", 3: "scene:a", 4: "scene:b"},
                             CheckJianghuDuelEligibility=scene_reply)
        check = services.remote.scene_eligibility
        # 4 号开着闭关免战：陌生人下不了，全员好友不受限
        assert await check([1, 2], [3, 4], 1, WRIT_TIER_SILVER, RULE, False) == ERR_JIANGHU_TARGET_REFUSES_STRANGERS
        services.asked.clear()
        assert await check([1, 2], [3, 4], 1, WRIT_TIER_SILVER, RULE, True) == 0
        assert [(endpoint, list(r.player_ids), r.payer_player_id, r.silver_cost, r.item_config_id)
                for endpoint, r in services.asked] == [
            ("scene:a", [1, 3], 1, RULE.silver_writ_cost, 0), ("scene:b", [2, 4], 0, 0, 0),
        ]
        services.asked.clear()
        assert await check([1], [3], 1, WRIT_TIER_GOLD_ITEM, RULE, True) == 0
        ((_, gold),) = services.asked
        assert (gold.writ_tier, gold.silver_cost, gold.item_config_id) == (WRIT_TIER_GOLD_ITEM, 0, RULE.gold_writ_item_id)

        assert await check([1], [9], 1, WRIT_TIER_SILVER, RULE, True) == ERR_MATCH_CHALLENGE_TARGET_OFFLINE  # 不在任何场景里

        broke = _Services(scenes={1: "scene:a", 3: "scene:a"},
                          CheckJianghuDuelEligibility=_reply("CheckJianghuDuelEligibilityResponse"))
        assert await broke.remote.scene_eligibility([1], [3], 1, WRIT_TIER_SILVER, RULE, True) == (
            ERR_JIANGHU_INSUFFICIENT_WRIT_OR_SILVER
        )

    asyncio.run(run())


def test_not_in_a_guild_is_not_the_same_as_the_guild_service_failing():
    async def run():
        async def guild_of(reply):
            return await _Services(GetPlayerGuild=reply).remote.guild_of(1)

        assert await guild_of(_reply("guildpb.GetPlayerGuildResponse", guild={"guild_id": 7, "name": "玄冥"})) == (7, "玄冥")
        assert await guild_of(_reply("guildpb.GetPlayerGuildResponse", ERR_GUILD_NOT_IN_GUILD)) == (0, "")
        with pytest.raises(RuntimeError, match="1003"):  # 查库失败也是提示码：当成没入帮，帮派恩怨就漏记了
            await guild_of(_reply("guildpb.GetPlayerGuildResponse", 1003))

    asyncio.run(run())


def test_a_refused_notice_is_reported():
    async def run():
        notice = PROTOCOL.message("chatpb.PublishSystemWorldNoticeRequest", notice_id="jh_duel:1:start", battle_id=1)
        services = _Services(PublishSystemWorldNotice=_reply("chatpb.PublishSystemWorldNoticeResponse"))
        await services.remote.publish_world_notice(notice)
        assert services.asked == [("", notice)]
        with pytest.raises(RuntimeError, match="1003"):
            await _Services(
                PublishSystemWorldNotice=_reply("chatpb.PublishSystemWorldNoticeResponse", 1003)
            ).remote.publish_world_notice(notice)

    asyncio.run(run())


@pytest.mark.parametrize("social_checker", [
    None, _Services(BatchCheckSocialRelations=ConnectionError("down")).remote.social_relations,
])
def test_no_duel_letter_goes_out_without_the_friend_service(social_checker):
    async def run():
        world = World("memory", players=(1, 9))
        duels = JianghuManager(PROTOCOL, world.store, world.presence, social_checker=social_checker, clock_ms=world.clock)
        request = PROTOCOL.message(
            "match.CreateJianghuDuelInviteRequest", target_player_id=9, writ_tier=WRIT_TIER_SILVER,
        )
        assert (await duels.create_invite(caller(1), request)).error_message.id == ERR_JIANGHU_SERVICE_BUSY

    asyncio.run(run())


def test_every_assembly_connects_all_four_services():
    """漏接一处不会报错，只会少一道检查，所以两套正式装配都要核。"""

    async def run():
        hub = LocalServiceHub(PROTOCOL)
        hub.ensure_ready()
        async with AsyncExitStack() as stack:
            cluster = await open_service(
                MatchConfig(), PROTOCOL, stack, store=MemoryMatchStore(PROTOCOL), etcd_directory=LocalDirectory(),
                gate_verifier=CallerVerifier([Ed25519PrivateKey.generate().public_key()], allowed_callers=("gate",)),
            )
            for duels in (hub.match.jianghu, cluster.match_service.jianghu):
                assert None not in (
                    duels.social_checker, duels.eligibility_checker, duels.guild_resolver, duels.world_notice_publisher,
                    duels.battle_launcher, duels.push_sender,
                )

    asyncio.run(run())
