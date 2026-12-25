"""直接指定名单开的局（全天帮战、帮会历练、生死状、整队开战）：占用、幂等、票主、取消与恩怨入账；内存双生体与 SQL 跑同一套断言。"""

import asyncio
import uuid

import grpc
import pytest

from match_store_kit import BACKENDS, PROTOCOL, World, caller
from test_match_outbox import SECRET, _Inbox
from xuanming.grpc_runtime import sign_service_call
from xuanming.match.errors import ERR_TEAM_MEMBER_NOT_READY, TeamBusinessError
from xuanming.match.gather import PlayerPresence
from xuanming.match.match_service import MatchGrpcService
from xuanming.match.model import (
    ACTIVITY_BATTLE_REJECT_INVALID_ARGUMENT,
    ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE,
    ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY,
    ACTIVITY_BATTLE_REJECT_MEMBER_OFFLINE,
    BATTLE_ACTIVITY_KIND_GUILD_WAR,
    FORMATION_STATE_ABORTED,
    FORMATION_STATE_CREATED,
    INBOX_ITEM_STATE_APPLIED,
    MODE_GUILD_WAR_PVP,
    MODE_GUILD_WAR_SIEGE,
    MODE_JIANGHU_DUEL,
    MODE_PVE_TEAM,
    MODE_PVP_CHALLENGE,
)
from xuanming.match.outbox import OutcomeOutboxWorker
from xuanming.match.spectate import SpectateManager
from xuanming.match.team_service import TeamGrpcService
from xuanming.nodes.local_services import _LocalGrpcAbort, _LocalGrpcContext

both_stores = pytest.mark.parametrize("backend", BACKENDS)
PREPARE_REFUSED = 6001


async def _admit(player_id, _path):
    """代替 Gate 签名校验（另有用例）：玩家的请求直接拿玩家号当 context。"""
    return caller(player_id)


def match_service(world, **options) -> MatchGrpcService:
    service = MatchGrpcService(
        PROTOCOL, world.store, world.config, gate_verifier=None, presence=world.presence, battle_nodes=world.nodes,
        gather=world.gather, spectate=SpectateManager(PROTOCOL, world.store, world.config, world.rpc, world.presence),
        inline_gather=True, clock_ms=world.clock, **options,
    )

    service._admit_client = _admit
    return service


async def _own(store, player_id, *, version=1, **state):
    """让匹配服认得这个角色现在的主人。"""
    await store.apply_role_fence(PROTOCOL.message(
        "rolefence.RoleFenceState", player_id=player_id, account=caller(player_id).account, owner_revision=1,
        version=version, home_zone=1, **state,
    ))


class _GuildSide:
    """站在帮会服那边发请求；``fighters`` 都在线，匹配服也认得他们的主人。"""

    def __init__(self, backend):
        self.world = World(backend, guild_secret=SECRET)
        self.inbox = _Inbox(self.world.clock)
        self.service = match_service(self.world, outbox=OutcomeOutboxWorker(
            PROTOCOL, self.world.store, inbox_call=self.inbox, inbox_secret=SECRET, publish_result=None,
            clock_ms=self.world.clock,
        ))

    @classmethod
    async def with_fighters(cls, backend, *fighters):
        guild = cls(backend)
        for player_id in fighters:
            guild.sees(player_id)
            await _own(guild.world.store, player_id)
        return guild

    def sees(self, player_id, *, online=True, scene="scene:1", **presence):
        self.world.presence.set_presence(
            PlayerPresence(player_id=player_id, online=online, scene_grpc_endpoint=scene, **presence)
        )

    async def _call(self, name, handler, request):
        path = f"/match.MatchInternal/{name}"
        sign_service_call(path, request, "guild", self.world.clock(), SECRET)
        return await handler(request, _LocalGrpcContext(()), path)

    async def war(self, **fields):
        return await self._call("StartGuildWarBattle", self.service.start_guild_war_battle, _war(**fields))

    async def trial(self, **fields):
        return await self._call("StartActivityBattle", self.service.start_activity_battle, _trial(**fields))

    async def cancel_trial(self, **fields):
        request = PROTOCOL.message("match.CancelActivityBattleRequest", original=_trial(**fields))
        return await self._call("CancelActivityBattle", self.service.cancel_activity_battle, request)

    def room(self, battle_id):
        return PROTOCOL.parse("CreateBattleRequest", self.world.rpc.rooms[battle_id])


def _war(*, request_id=7, attackers=(1,), defenders=(2,), guards=(), **fields):
    """一张开战请求；``guards`` 是守旗阵快照里的人，给了就是攻旗。"""
    return PROTOCOL.message("match.StartGuildWarBattleRequest", **(dict(
        battle_config_id=1, match_mode=MODE_GUILD_WAR_SIEGE if guards else MODE_GUILD_WAR_PVP, request_id=request_id,
        attacker_player_ids=attackers, defender_player_ids=() if guards else defenders,
        ai_defender_snapshots=[dict(player_id=player_id) for player_id in guards],
        activity_context=dict(
            kind=BATTLE_ACTIVITY_KIND_GUILD_WAR, guild_id=9, guild_war=dict(attacker_guild_id=9, defender_guild_id=8),
        ),
    ) | fields))


def _trial(*, request_id=11, members=(1, 2)):
    return PROTOCOL.message(
        "match.StartActivityBattleRequest", battle_config_id=1, member_player_ids=members, request_id=request_id,
        activity_context=dict(kind=1, guild_id=9, activity_id=3, period_key=1, initiator_player_id=members[0]),
    )


@both_stores
def test_guild_war_fighters_stay_busy_until_their_result_is_credited(backend):
    async def run():
        guild = await _GuildSide.with_fighters(backend, 1, 2, 3)
        opened = await guild.war()
        assert (opened.reject, opened.formation_state) == (0, FORMATION_STATE_CREATED)
        room = guild.room(opened.battle_id)
        assert {player.player_id: player.team_index for player in room.players} == {1: 0, 2: 1}
        assert room.activity_context.guild_war.attacker_guild_id == 9

        assert (await guild.war()).battle_id == opened.battle_id  # 回包丢了原样重发，还是原来那一局
        changed = await guild.war(attackers=(3,))  # 同一个请求号换了人
        assert (changed.reject, changed.battle_id) == (ACTIVITY_BATTLE_REJECT_INVALID_ARGUMENT, 0)

        async def third_player_attacks():
            answer = await guild.war(request_id=8, attackers=(3,))
            return answer.reject, answer.offender_player_id, answer.offender_battle_id

        still_fighting = ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE, 2, opened.battle_id
        assert await third_player_attacks() == still_fighting
        await guild.world.finish(opened.battle_id)
        assert await third_player_attacks() == still_fighting  # 打完了，场景还没替他入账
        guild.inbox.states[2] = INBOX_ITEM_STATE_APPLIED
        assert await third_player_attacks() == (0, 0, 0)  # 入了账当场就能再打，不用等后台那一轮
        assert len(guild.world.rpc.rooms) == 1

        source = await guild.world.store.get_settlement_source(opened.battle_id, 1)
        assert (source.owner_account, source.owner_revision) == (caller(1).account, 1)

    asyncio.run(run())


@both_stores
def test_garrison_guards_are_copies_and_their_owners_stay_free(backend):
    async def run():
        guild = await _GuildSide.with_fighters(backend, 1, 2, 3)
        siege = await guild.war(guards=(2, 6))
        fighters = [(p.player_id, p.team_index, p.ai_controlled) for p in guild.room(siege.battle_id).players]
        assert fighters == [(1, 0, False), (2, 1, True), (6, 1, True)]
        assert (await guild.war(request_id=8, attackers=(3,))).reject == 0  # 2 本人在线，照样能被点战

    asyncio.run(run())


@pytest.mark.parametrize("broken", [
    dict(battle_config_id=0),
    dict(request_id=0),
    dict(match_mode=MODE_PVP_CHALLENGE),
    dict(attackers=()),
    dict(attackers=(1, 1)),
    dict(attackers=(0,)),
    dict(defenders=()),
    dict(defenders=(1,)),
    dict(guards=(6,), match_mode=MODE_GUILD_WAR_PVP, defender_player_ids=(2,)),  # 活人战不带守旗阵
    dict(match_mode=MODE_GUILD_WAR_SIEGE),  # 攻旗不带活人守方
    dict(guards=(0,)),
    dict(guards=(1,)),
    dict(guards=(6, 6)),
    dict(activity_context=dict(kind=1, guild_id=9)),
])
def test_malformed_guild_war_requests_open_nothing(broken):
    async def run():
        guild = await _GuildSide.with_fighters("memory", 1, 2)
        assert (await guild.war(**broken)).reject == ACTIVITY_BATTLE_REJECT_INVALID_ARGUMENT
        assert not guild.world.rpc.rooms

    asyncio.run(run())


@pytest.mark.parametrize("presence, reject", [
    (dict(online=False), ACTIVITY_BATTLE_REJECT_MEMBER_OFFLINE),
    (dict(in_battle=True), ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE),
    (dict(scene=""), ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY),
])
def test_a_defender_who_cannot_fight_is_named(presence, reject):
    async def run():
        guild = await _GuildSide.with_fighters("memory", 1, 2)
        guild.sees(2, **presence)
        answer = await guild.war()
        assert (answer.reject, answer.offender_player_id, answer.offender_battle_id) == (reject, 2, 0)

    asyncio.run(run())


@both_stores
def test_a_fight_the_scene_refuses_frees_everyone(backend):
    async def run():
        guild = await _GuildSide.with_fighters(backend, 1, 2)
        guild.world.rpc.refusing[2] = PREPARE_REFUSED
        assert (await guild.war()).formation_state == FORMATION_STATE_ABORTED
        guild.world.rpc.refusing.clear()
        assert (await guild.war()).formation_state == FORMATION_STATE_ABORTED  # 同一个请求号的结论不会再变
        assert (await guild.war(request_id=8)).formation_state == FORMATION_STATE_CREATED

    asyncio.run(run())


def test_nobody_is_sent_to_fight_without_a_known_owner():
    """战果只投给开局时的主人，主人不明就开战的话，票永远放不掉。内存双生体没有账号可查，只跑 SQL。"""

    async def run():
        guild = await _GuildSide.with_fighters("sql", 1)
        guild.sees(2)
        assert (await guild.war()).reject == ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY
        assert not guild.world.rpc.rooms

        await guild.world.store.save_network_plan(  # 他自己测过一次网络，主人就有了
            2, PROTOCOL.message("match.MatchNetworkProfile", owner_account="acct-2", owner_revision=1),
            guild.world.clock.now + 60_000,
        )
        assert (await guild.war()).reject == 0

    asyncio.run(run())


@both_stores
def test_a_cancelled_trial_never_opens(backend):
    async def run():
        guild = await _GuildSide.with_fighters(backend, 1, 2, 3)
        cancelled = await guild.cancel_trial()  # 开战请求还在路上，取消先到
        assert (cancelled.request_cancelled, cancelled.battle_id) == (True, 0)
        assert (await guild.trial()).reject == ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY
        with pytest.raises(_LocalGrpcAbort) as mismatch:  # 同一个请求号，名单对不上
            await guild.cancel_trial(members=(1, 3))
        assert mismatch.value.code == grpc.StatusCode.FAILED_PRECONDITION
        assert not guild.world.rpc.rooms

        opened = await guild.trial(request_id=12)
        late = await guild.cancel_trial(request_id=12)  # 已经开了就取消不掉，只回它现在怎么样
        assert (late.request_cancelled, late.battle_id, late.formation_state) == (
            False, opened.battle_id, FORMATION_STATE_CREATED,
        )

    asyncio.run(run())


@both_stores
def test_a_death_duel_holds_both_sides_and_counts_once(backend):
    async def run():
        guild = await _GuildSide.with_fighters(backend, 1, 2, 3, 4)
        store, service = guild.world.store, guild.service
        letter = PROTOCOL.message("match.JianghuDuelInviteView", duel_invite_id=77)
        duel = PROTOCOL.message(
            "JianghuDuelBattleContext", duel_invite_id=77, writ_tier=1, team_size=2,
            challenger_captain_id=2, challenger_captain_name="阿甲", target_captain_id=3, target_captain_name="阿乙",
        )

        async def launch():
            return await service._launch_jianghu_duel_formation(letter, [1, 2], [3, 4], duel)

        battle_id = await launch()
        assert await launch() == battle_id
        formation = await store.get_formation(battle_id)
        assert [(member.player_id, member.team_index) for member in formation.members] == [(2, 0), (1, 0), (3, 1), (4, 1)]
        assert [await store.active_battle_id_of(player_id) for player_id in (1, 2, 3, 4)] == [battle_id] * 4

        result = PROTOCOL.message(
            "contracts.kafka.BattleResultEvent", battle_id=battle_id, match_mode=MODE_JIANGHU_DUEL, outcome=2,
            total_rounds=6, finished_at_ms=guild.world.clock.now,
            jianghu_duel_context=PROTOCOL.parse("JianghuDuelBattleContext", formation.jianghu_duel_context),
        )
        for _ in range(2):  # 终局提交时入一次，发件箱又补一次
            await service.apply_battle_result(result)
        for player_id, rival_id, wins, losses in ((2, 3, 0, 1), (3, 2, 1, 0)):
            (grudge,) = (await service.jianghu.list_grudges(caller(player_id))).grudges
            assert (grudge.peer_player_id, grudge.wins, grudge.losses) == (rival_id, wins, losses)

    asyncio.run(run())


@both_stores
def test_a_team_waits_for_a_member_being_transferred(backend):
    async def run():
        world = World(backend, players=(1, 2))
        store = world.store
        team = await store.create_team(caller(1), 1, str(uuid.uuid4()))
        await store.apply_join_team(caller(2), 1, 1, str(uuid.uuid4()), allow_cross_zone=True)
        await store.handle_application(caller(1), 2, True, team.team_id, str(uuid.uuid4()))
        request_id = str(uuid.uuid4())

        async def launch():
            _, formation, _ = await store.start_team_match(
                caller(1), expected_team_id=team.team_id, battle_config_id=1, mode=MODE_PVE_TEAM, target_team_size=2,
                request_id=request_id, member_zones={1: 1, 2: 1}, battle_deadline_ms=600_000, queue_ttl_ms=600_000,
                immediate_battle_node=(10, "battle-1", "battle:1", 1, "stable"),
            )
            return formation

        await _own(store, 2, version=2, freeze_token=55)
        with pytest.raises(TeamBusinessError) as refused:
            await launch()
        assert (refused.value.code, refused.value.params) == (ERR_TEAM_MEMBER_NOT_READY, (2,))
        await _own(store, 2, version=3)  # 没过户成，解冻了
        formation = await launch()
        assert await world.gather.run_formation(formation)
        assert (await launch()).battle_id == formation.battle_id  # 同一个请求号重试，不再开第二局
        assert len(world.rpc.rooms) == 1

    asyncio.run(run())


def test_a_team_is_still_shown_while_presence_is_down():
    async def run():
        world = World("memory", players=(1,))
        teams = TeamGrpcService(
            PROTOCOL, world.store, world.config, gate_verifier=None, presence=world.presence, battle_nodes=world.nodes,
            gather=world.gather, clock_ms=world.clock,
        )
        teams._admit_client = _admit
        await world.store.create_team(caller(1), 1, str(uuid.uuid4()))

        async def down(_player_id):
            raise ConnectionError("presence is down")

        world.presence.get_presence = down
        (member,) = (await teams.get_my_team(PROTOCOL.message("teampb.GetMyTeamRequest"), 1, "")).team.members
        assert (member.player_id, member.is_leader, member.is_online) == (1, True, False)

    asyncio.run(run())
