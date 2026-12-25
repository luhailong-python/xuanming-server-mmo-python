"""切磋邀请与生死状战书：同一份请求重试回原来那张，同一个目标同时只有一张；内存双生体与 SQL 跑同一套断言。"""

import asyncio

import pytest

from match_store_kit import BACKENDS, PROTOCOL, World, caller
from xuanming.match.errors import (
    ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED,
    ERR_JIANGHU_SAME_TARGET_COOLDOWN,
    ERR_JIANGHU_SERVICE_BUSY,
    ERR_MATCH_CHALLENGE_PENDING,
    MatchBusinessError,
)
from xuanming.match.jianghu import WRIT_TIER_SILVER, JianghuManager


@pytest.mark.parametrize("backend", BACKENDS)
def test_one_pending_challenge_per_target(backend):
    async def run():
        world = World(backend)
        store = world.store
        first = await store.create_challenge(caller(1), 9, 5, 30_000)
        assert (await store.create_challenge(caller(1), 9, 5, 30_000)).challenge_id == first.challenge_id
        for challenger, config_id in ((1, 6), (2, 5)):  # 换了副本、换了人
            with pytest.raises(MatchBusinessError) as busy:
                await store.create_challenge(caller(challenger), 9, config_id, 30_000)
            assert busy.value.code == ERR_MATCH_CHALLENGE_PENDING
        world.clock.now += 30_000
        assert (await store.create_challenge(caller(2), 9, 5, 30_000)).challenge_id != first.challenge_id

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_one_duel_letter_per_target(backend):
    async def run():
        world = World(backend, players=(1, 2, 3, 9))

        async def allow(*_):
            return 0

        async def strangers(*_):
            return False, False

        guild_down = True

        async def no_guild(_):
            if guild_down:
                raise ConnectionError("guild service unavailable")
            return 0, ""

        duels = JianghuManager(
            PROTOCOL, world.store, world.presence, social_checker=strangers, eligibility_checker=allow,
            guild_resolver=no_guild, clock_ms=world.clock,
        )

        async def invite(player_id):
            request = PROTOCOL.message(
                "match.CreateJianghuDuelInviteRequest", target_player_id=9, writ_tier=WRIT_TIER_SILVER,
            )
            return await duels.create_invite(caller(player_id), request)

        assert (await invite(1)).error_message.id == ERR_JIANGHU_SERVICE_BUSY  # 帮会查不通：不发，也不记冷却
        guild_down = False
        first = await invite(1)
        assert not first.error_message.id
        assert (await invite(1)).error_message.id == ERR_JIANGHU_SAME_TARGET_COOLDOWN
        assert (await invite(2)).error_message.id == ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED  # 目标手上已有一张
        refuse = PROTOCOL.message(
            "match.RespondJianghuDuelInviteRequest", duel_invite_id=first.invite.duel_invite_id, accept=False,
        )
        assert not (await duels.respond_invite(caller(9), refuse)).error_message.id
        assert not (await invite(2)).error_message.id

    asyncio.run(run())
