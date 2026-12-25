"""匹配服的护栏副本：缺行、落后、停在冻结时先向角色目录补一次再判；写到对方名下的行先锁对方的护栏。

内存双生体与 SQL 跑同一套断言。行锁真的挡不挡得住并发，这里验不了，要真库。
"""

import asyncio
import uuid

import pytest

from match_store_kit import BACKENDS, PROTOCOL, T0, Clock, World, caller, open_store
from xuanming.match.errors import (
    ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED,
    ERR_MATCH_CHALLENGE_EXPIRED,
    ERR_TEAM_APPLICATION_NOT_FOUND,
    ERR_TEAM_PLAYER_NOT_FOUND,
    MatchBusinessError,
    OriginalRoleError,
    StoreUnavailableError,
    TeamBusinessError,
)
from xuanming.match.jianghu import WRIT_TIER_SILVER, JianghuManager
from xuanming.match.model import ROLE_BLOCKER_TICKET, TICKET_STATE_QUEUED
from xuanming.match.rows import DuelCooldownRow, DuelInvitationRow

both_stores = pytest.mark.parametrize("backend", BACKENDS)


def role(player_id: int, *, version: int = 1, account: str | None = None, owner_revision: int = 1, **state):
    return PROTOCOL.message(
        "rolefence.RoleFenceState", player_id=player_id, owner_revision=owner_revision, version=version, home_zone=1,
        account=caller(player_id).account if account is None else account, **state,
    )


def removed(player_id: int, *, version: int = 9):
    """墓碑：账号清空，归属修订号进一。"""
    return role(player_id, version=version, account="", owner_revision=2, freeze_final=True)


class Directory:
    """角色目录的替身：``roles`` 是权威状态，``asked`` 记下问过谁。"""

    def __init__(self, *states) -> None:
        self.roles = {state.player_id: state for state in states}
        self.asked: list[int] = []
        self.down = False

    async def __call__(self, player_id: int):
        self.asked.append(player_id)
        if self.down:
            raise ConnectionError("data_service unavailable")
        return self.roles.get(player_id)


# -- 补齐副本 ----------------------------------------------------------------------------------------------


@both_stores
def test_missing_rows_are_filled_in_once(backend):
    """没有护栏行就没有东西可锁，进行中的写入和随后的冻结互相看不见，所以先把行补上再写。"""

    async def run():
        store, directory = open_store(backend, PROTOCOL, Clock()), Directory(role(1), role(2))
        store.role_states = directory
        attempts = []
        run_tx = store._run_tx

        async def counted(work):
            def wrapped(state):
                attempts.append(1)
                return work(state)

            return await run_tx(wrapped)

        store._run_tx = counted
        await store.create_challenge(caller(1), 2, 5, 30_000)
        assert directory.asked == [1, 2]
        assert len(attempts) == 2 + 2  # 缺两行也只重来一遍，另两笔是写副本
        assert (await store.get_role_fence(2)).account == caller(2).account
        await store.create_team(caller(1), 1, str(uuid.uuid4()))
        assert directory.asked == [1, 2]  # 副本里已经有了，不再去问

    asyncio.run(run())


@both_stores
def test_a_replica_stuck_in_a_freeze_catches_up(backend):
    async def run():
        store, directory = open_store(backend, PROTOCOL, Clock()), Directory(role(1, version=3))
        store.role_states = directory
        await store.apply_role_fence(role(1, version=2, freeze_token=55))  # 解冻的通知没送到
        await store.create_team(caller(1), 1, str(uuid.uuid4()))
        assert directory.asked == [1]

        # 目录里也是冻结的：问过一次仍不放行，读自己的数据不受影响
        directory.roles[1] = role(1, version=4, freeze_token=56)
        await store.apply_role_fence(directory.roles[1])
        with pytest.raises(OriginalRoleError):
            await store.create_challenge(caller(1), 2, 5, 30_000)
        assert directory.asked.count(1) == 2
        await store.verify_original_owner(1, caller(1).account, 1)
        assert (await store.get_my_team(1, caller=caller(1))).record.team_id
        with pytest.raises(OriginalRoleError):
            await store.verify_original_owner(1, caller(1).account, 1, check_freeze=True)

        # 过了户：旧主人的会话被拒，新主人的修订号比副本大，先补再放行
        directory.roles[1] = role(1, version=5, account="buyer", owner_revision=2)
        await store.verify_original_owner(1, "buyer", 2)
        with pytest.raises(OriginalRoleError):
            await store.verify_original_owner(1, caller(1).account, 1)

    asyncio.run(run())


@both_stores
def test_nothing_is_written_when_the_owner_cannot_be_checked(backend):
    async def run():
        store, directory = open_store(backend, PROTOCOL, Clock()), Directory()
        store.role_states = directory
        directory.down = True
        with pytest.raises(StoreUnavailableError):  # 读不到目录是「稍后再试」，不是「没有这名角色」
            await store.create_team(caller(1), 1, str(uuid.uuid4()))
        directory.down = False
        with pytest.raises(OriginalRoleError):
            await store.create_team(caller(1), 1, str(uuid.uuid4()))
        assert await store.get_role_fence(1) is None

        directory.roles[1] = role(1)
        await store.create_team(caller(1), 1, str(uuid.uuid4()))  # 前两次没留下半截，队伍建得成

    asyncio.run(run())


# -- 写到对方名下 ------------------------------------------------------------------------------------------


@both_stores
@pytest.mark.parametrize("gone", [role(2, version=9, freeze_token=55), removed(2)], ids=["frozen", "removed"])
def test_nobody_writes_to_a_role_that_is_leaving(backend, gone):
    """切磋、组队邀请都会在对方名下写新行：他已冻结或注销就一行都不写，清理过的数据才不会又冒出来。"""

    async def run():
        store = open_store(backend, PROTOCOL, Clock())
        team = await store.create_team(caller(1), 1, str(uuid.uuid4()))
        await store.apply_join_team(caller(2), 1, 1, str(uuid.uuid4()), allow_cross_zone=True)
        received = await store.create_challenge(caller(2), 3, 5, 30_000)
        await store.apply_role_fence(gone)

        with pytest.raises(MatchBusinessError) as refused:
            await store.create_challenge(caller(1), 2, 5, 30_000)
        assert refused.value.code == ERR_MATCH_CHALLENGE_EXPIRED
        with pytest.raises(MatchBusinessError) as refused:  # 他发出去的战书，别人应不了
            await store.respond_challenge(
                caller(3), received.challenge_id, True, battle_node=(10, "battle-1", "battle:1", 1, "stable"),
                battle_deadline_ms=600_000,
            )
        assert refused.value.code == ERR_MATCH_CHALLENGE_EXPIRED
        with pytest.raises(TeamBusinessError) as refused:
            await store.invite_to_team(caller(1), 2, 1, team.team_id, str(uuid.uuid4()), allow_cross_zone=True)
        assert refused.value.code == ERR_TEAM_PLAYER_NOT_FOUND
        with pytest.raises(TeamBusinessError) as refused:
            await store.handle_application(caller(1), 2, True, team.team_id, str(uuid.uuid4()))
        assert refused.value.code == ERR_TEAM_APPLICATION_NOT_FOUND
        await store.handle_application(caller(1), 2, False, team.team_id, str(uuid.uuid4()))  # 驳回不受影响

        profile = PROTOCOL.message("match.MatchNetworkProfile", owner_account=caller(2).account, owner_revision=1)
        with pytest.raises(OriginalRoleError):
            await store.save_network_plan(2, profile, T0 + 60_000)
        with pytest.raises(OriginalRoleError):
            await store.commit_network_profile(2, "", "", [], T0 + 60_000)

    asyncio.run(run())


@both_stores
def test_a_group_with_a_leaving_role_is_not_formed(backend):
    """撮合挑中的人里有一个正在过户：这一组作废，别人的票还在队里。"""

    async def run():
        world = World(backend, players=(1, 2))
        for player_id in (1, 2):
            await world.queue(player_id)
        await world.store.apply_role_fence(role(2, version=2, freeze_token=55))
        assert await world.matchmaker.run_once() == []
        assert (await world.ticket(1)).state == TICKET_STATE_QUEUED and not world.rpc.rooms
        await world.store.apply_role_fence(role(2, version=3))
        assert len(await world.matchmaker.run_once()) == 1

    asyncio.run(run())


@both_stores
@pytest.mark.parametrize("gone", [role(9, version=9, freeze_token=55), removed(9)], ids=["frozen", "removed"])
def test_no_duel_letter_to_a_captain_who_is_leaving(backend, gone):
    async def run():
        world = World(backend, players=(1, 2, 9))

        async def allow(*_):
            return 0

        async def strangers(*_):
            return False, False

        async def no_guild(_):
            return 0, ""

        duels = JianghuManager(
            PROTOCOL, world.store, world.presence, social_checker=strangers, eligibility_checker=allow,
            guild_resolver=no_guild, clock_ms=world.clock,
        )

        async def invite(player_id):
            return await duels.create_invite(caller(player_id), PROTOCOL.message(
                "match.CreateJianghuDuelInviteRequest", target_player_id=9, writ_tier=WRIT_TIER_SILVER,
            ))

        async def rows(cls):
            return await world.store.run_row_tx(lambda tx: tx.select(cls))

        sent = (await invite(1)).invite
        await world.store.apply_role_fence(removed(1))  # 发起人注销了：这张战书谁也应不了，行不动、等它过期
        answer = PROTOCOL.message(
            "match.RespondJianghuDuelInviteRequest", duel_invite_id=sent.duel_invite_id, accept=False,
        )
        before = await rows(DuelInvitationRow)
        assert (await duels.respond_invite(caller(9), answer)).error_message.id == ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED
        assert await rows(DuelInvitationRow) == before

        world.clock.now += duels.rule.invite_ttl_ms
        await world.store.apply_role_fence(gone)
        kept = await rows(DuelCooldownRow)
        assert (await invite(2)).error_message.id == ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED
        assert await rows(DuelInvitationRow) == before and await rows(DuelCooldownRow) == kept

    asyncio.run(run())


# -- 冻结被挡住 --------------------------------------------------------------------------------------------


@both_stores
def test_a_refused_freeze_leaves_nothing_behind(backend):
    """有挂起就不冻结：副本要是先留下冻结令牌，协调者放弃之后他在这里还是被冻着。"""

    async def run():
        world = World(backend, players=(1, 2))
        await world.queue(1)
        await world.store.apply_role_fence(role(1))
        state = role(1, version=2, freeze_token=55)
        assert (await world.store.prepare_role_freeze(state)).blocker == ROLE_BLOCKER_TICKET
        fence = await world.store.get_role_fence(1)
        assert (fence.version, fence.freeze_token) == (1, 0)
        await world.queue(2)
        assert len(await world.matchmaker.run_once()) == 1  # 照常开局

    asyncio.run(run())


@both_stores
def test_only_the_owner_of_a_role_can_fill_in_its_network_plan(backend):
    async def run():
        store, directory = open_store(backend, PROTOCOL, Clock()), Directory(role(1))
        store.role_states = directory
        profile = PROTOCOL.message("match.MatchNetworkProfile", owner_account="someone-else", owner_revision=1)
        with pytest.raises(OriginalRoleError):
            await store.save_network_plan(1, profile, T0 + 60_000)
        profile.owner_account = caller(1).account
        await store.save_network_plan(1, profile, T0 + 60_000)
        assert directory.asked == [1]

    asyncio.run(run())
