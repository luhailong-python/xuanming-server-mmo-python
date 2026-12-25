"""按池成组、整队的收尾与撤出、战斗节点熔断、联网在线目录。"""

import asyncio
import uuid
from types import SimpleNamespace

import pytest

from match_store_kit import BACKENDS, PROTOCOL, World, caller
from xuanming.match import metrics
from xuanming.match.errors import (
    ERR_INVALID_PARAMETER,
    ERR_TEAM_MEMBER_NOT_READY,
    ERR_TEAM_MEMBER_OFFLINE,
    MatchBusinessError,
    TeamBusinessError,
)
from xuanming.match.gather import BattleNodeHealth, PlayerPresence
from xuanming.match.model import (
    MODE_1V1,
    MODE_5V5,
    MODE_GUILD_WAR_SIEGE,
    MODE_POLARITY_5V5,
    MODE_PVE_SOLO,
    MODE_PVE_TEAM,
    MODE_PVP_TEAM,
    MODE_SKILL_CLONE,
    TEAM_LAUNCH_QUEUED,
    TEAM_REASON_MATCH_ENDED,
    TEAM_REASON_MATCH_QUEUE_CANCELED,
    TICKET_STATE_DONE,
    TICKET_STATE_QUEUED,
    TICKET_STATE_READY,
)
from xuanming.match.play_modes import queue_pools
from xuanming.match.pool_group import PoolPolicy, PoolUnit, balanced_sides, form_groups, unit_rating
from xuanming.match.presence import RedisPresenceProvider
from xuanming.player_locator.keys import afk_pass_key, location_key, session_key


def _unit(id_, *, size=1, zone=1, wait=0, rating=150_000, preferred=1, rtt=None):
    return PoolUnit(
        id=id_, players=tuple(range(id_ * 100, id_ * 100 + size)), zones=(zone,) * size, enqueued_ms=1_000_000 - wait,
        wait_ms=wait, preferred=preferred, rtt=rtt or {1: 20, 2: 60}, rating_centi=rating,
    )


def _groups(units, policy, regions=frozenset({1, 2})):
    return [([units[i].id for i in group.units], group.region) for group in form_groups(units, set(regions), policy)]


def test_scope_widens_with_waiting_and_both_sides_must_have_waited():
    policy = PoolPolicy(2, group_of=lambda zone: zone // 100)
    assert _groups([_unit(1), _unit(2)], policy) == [([1, 2], 1)]  # 同区马上配
    for wait_a, wait_b, zone_b, together in (
        (10_000, 0, 2, False), (10_000, 10_000, 2, False), (20_000, 20_000, 2, True),  # 1、2 区不在任何大区：等到全服
        (20_000, 19_999, 2, False),
    ):
        assert bool(_groups([_unit(1, wait=wait_a), _unit(2, zone=zone_b, wait=wait_b)], policy)) is together
    # 同一个大区只要 10 秒
    near = [_unit(1, zone=101, wait=10_000), _unit(2, zone=102, wait=10_000)]
    assert _groups(near, policy) == [([1, 2], 1)]


def test_other_region_only_after_thirty_seconds_for_everyone():
    policy = PoolPolicy(2)
    far = {1: 90, 2: 20}
    assert _groups([_unit(1, wait=30_000), _unit(2, wait=29_999, preferred=2, rtt=far)], policy) == []
    assert _groups([_unit(1, wait=30_000), _unit(2, wait=30_000, preferred=2, rtt=far)], policy) == [([1, 2], 2)]
    assert _groups([_unit(1, wait=30_000), _unit(2, wait=30_000, preferred=2, rtt={2: 20})], policy, {1}) == []


def test_rated_solo_groups_take_the_tightest_window_within_tolerance():
    policy = PoolPolicy(2, rated=True, tolerance_centi=lambda wait: 10_000)
    units = [_unit(1, rating=150_000), _unit(2, rating=159_000), _unit(3, rating=152_000), _unit(4, rating=175_000)]
    assert _groups(units, policy) == [([1, 3], 1)]


def test_premades_are_never_split_and_sides_come_out_even():
    policy = PoolPolicy(6, sides=True, rated=True)
    units = [_unit(1, size=3), _unit(2, size=2), _unit(3)]
    (group,) = form_groups(units, {1}, policy)
    sides = {units[i].id: side for i, side in zip(group.units, group.sides)}
    assert sides[1] != sides[2] and sides[2] == sides[3]
    # 三人车队对三个散人：散人那一侧要多等
    solos = [_unit(1, size=3), *(_unit(i) for i in (2, 3, 4))]
    assert not form_groups(solos, {1}, policy)
    waited = [_unit(1, size=3), *(_unit(i, wait=20_000) for i in (2, 3, 4))]
    assert len(form_groups(waited, {1}, policy)) == 1
    # 不计分的分边模式（技能克隆）不看评分差
    clone = [_unit(1, rating=100_000), _unit(2, rating=300_000)]
    assert _groups(clone, PoolPolicy(2, sides=True)) == [([1, 2], 1)]
    assert unit_rating([150_000, 151_000]) == 153_000 and sorted(balanced_sides([5, 4, 3, 2])) == [0, 0, 1, 1]


def test_one_page_cuts_as_many_groups_as_it_can():
    units = [_unit(i) for i in range(1, 8)]
    assert [ids for ids, _ in _groups(units, PoolPolicy(3))] == [[1, 2, 3], [4, 5, 6]]
    twice = [_unit(1), _unit(1), _unit(2), _unit(3)]  # 同一名玩家出现两次，涉及的单位本轮都不参加
    assert [ids for ids, _ in _groups(twice, PoolPolicy(2))] == [[2, 3]]


def test_broken_battle_node_backs_off_longer_each_time():
    clock = [1000.0]
    health = BattleNodeHealth(lambda: clock[0])
    waits = []
    for _ in range(12):
        health.mark_unavailable("b")
        health.mark_unavailable("b")  # 熔断期内再报不加次数
        waits.append(health._broken_until["b"] - clock[0])
        clock[0] = health._broken_until["b"]
    assert waits == [30, 60, 90, 120, 150, 180, 210, 240, 270, 300, 300, 300]
    health.observe_created("b", 3)
    health.mark_unavailable("b")
    assert health._broken_until["b"] - clock[0] == 30


@pytest.mark.parametrize("backend", BACKENDS)
def test_every_kind_of_open_queue_ends_in_a_battle(backend):
    """PlayMode 表开放的每种 (模式, 人数档) 各凑满一局。"""

    async def run():
        kinds = {(mode, size): config_id for mode, config_id, size in queue_pools()}
        assert {MODE_1V1, MODE_5V5, MODE_POLARITY_5V5, MODE_PVE_SOLO, MODE_PVE_TEAM, MODE_PVP_TEAM, MODE_SKILL_CLONE} == {
            mode for mode, _ in kinds
        }
        world = World(backend, players=range(1, 200))
        players = iter(range(1, 200))
        for (mode, size), config_id in sorted(kinds.items()):
            needed = size if mode in (MODE_PVE_SOLO, MODE_PVE_TEAM) else size * 2
            fighters = [next(players) for _ in range(needed)]
            for player_id in fighters:
                await world.queue(player_id, mode=mode, config_id=config_id, team_size=size)
            (battle_id,) = await world.matchmaker.run_once()
            create = PROTOCOL.parse("CreateBattleRequest", world.rpc.rooms[battle_id])
            assert (create.match_mode, create.battle_config_id) == (mode, config_id)
            assert sorted(p.player_id for p in create.players) == fighters
            sides = [sum(p.team_index == side for p in create.players) for side in (0, 1)]
            assert sides == ([needed, 0] if mode in (MODE_PVE_SOLO, MODE_PVE_TEAM) else [size, size]), (mode, size)

    asyncio.run(run())


# -- 整队 ----------------------------------------------------------------------------------------------


async def _queued_pair(world):
    """1 带着 2 组队，按三人档排组队副本；返回整队的 (队伍号, 名单)。"""
    store = world.store
    team = await store.create_team(caller(1), 1, str(uuid.uuid4()))
    await store.apply_join_team(caller(2), 1, 1, str(uuid.uuid4()), allow_cross_zone=True)
    await store.handle_application(caller(1), 2, True, team.team_id, str(uuid.uuid4()))
    await store.start_team_match(
        caller(1), expected_team_id=team.team_id, battle_config_id=1, mode=MODE_PVE_TEAM, target_team_size=3,
        request_id=str(uuid.uuid4()), member_zones={1: 1, 2: 1}, immediate_battle_node=None, battle_deadline_ms=600_000,
        queue_ttl_ms=600_000,
    )
    return team.team_id


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_retried_team_request_gets_the_first_answer(backend):
    async def run():
        store = World(backend).store
        create, apply, approve = (str(uuid.uuid4()) for _ in range(3))
        team = await store.create_team(caller(1), 1, create)
        again = await store.create_team(caller(1), 7, create)  # 重试时人已经换了区
        assert again == team and again.record.members[0].zone_id == 1
        await store.apply_join_team(caller(2), 1, 1, apply, allow_cross_zone=True)
        joined = await store.handle_application(caller(1), 2, True, team.team_id, approve)
        assert await store.handle_application(caller(1), 2, True, team.team_id, approve) == joined
        assert joined.joined == (2,) and joined.epochs == {1: 1, 2: 1}
        with pytest.raises(TeamBusinessError) as reused:  # 同一个请求号换了操作
            await store.leave_team(caller(1), team.team_id, approve)
        assert reused.value.code == ERR_INVALID_PARAMETER
        # 被拒绝的请求不留收据：条件满足以后可以原样重试
        retry = str(uuid.uuid4())
        with pytest.raises(TeamBusinessError):
            await store.create_team(caller(2), 1, retry)
        await store.leave_team(caller(2), team.team_id, str(uuid.uuid4()))
        assert (await store.create_team(caller(2), 1, retry)).team_id != team.team_id

    asyncio.run(run())


async def _join_as_third(world, player_id=3):
    await world.queue(player_id, mode=MODE_PVE_TEAM, team_size=3)


@pytest.mark.parametrize("backend", BACKENDS)
def test_team_and_solo_fight_together_and_the_launch_is_closed(backend):
    async def run():
        world = World(backend, players=(1, 2, 3))
        await _queued_pair(world)
        assert await world.matchmaker.run_once() == []
        await _join_as_third(world)
        (battle_id,) = await world.matchmaker.run_once()
        create = PROTOCOL.parse("CreateBattleRequest", world.rpc.rooms[battle_id])
        assert sorted(p.player_id for p in create.players) == [1, 2, 3]
        assert (await world.ticket(2)).state == TICKET_STATE_READY
        (outcome,) = await world.store.finish_team_launches()
        assert outcome.reason == TEAM_REASON_MATCH_ENDED and set(outcome.kept) == {1, 2}
        assert await world.store.finish_team_launches() == []

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_refused_member_takes_the_whole_team_out(backend):
    async def run():
        world = World(backend, players=(1, 2, 3))
        await _queued_pair(world)
        await _join_as_third(world)
        world.rpc.refusing[2] = 6001
        await world.matchmaker.run_once()
        (outcome,) = await world.store.finish_team_launches()
        assert (outcome.reason, outcome.tip_code) == (TEAM_REASON_MATCH_QUEUE_CANCELED, ERR_TEAM_MEMBER_NOT_READY)
        assert [str(param) for param in outcome.tip_params] == ["2"]
        assert [(await world.ticket(pid)).state for pid in (1, 2, 3)] == [TICKET_STATE_DONE, TICKET_STATE_DONE, TICKET_STATE_QUEUED]

        # 肇事者是散人：整队留在队里接着排
        world = World(backend, players=(1, 2, 3, 4))
        await _queued_pair(world)
        await _join_as_third(world)
        world.rpc.refusing[3] = 6001
        await world.matchmaker.run_once()
        await world.store.finish_team_launches()
        await _join_as_third(world, 4)
        world.clock.now += 1_000  # 回队的票隔一秒才再参加撮合
        (battle_id,) = await world.matchmaker.run_once()
        create = PROTOCOL.parse("CreateBattleRequest", world.rpc.rooms[battle_id])
        assert sorted(p.player_id for p in create.players) == [1, 2, 4]

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_team_with_an_offline_member_leaves_the_queue(backend):
    async def run():
        world = World(backend, players=(1, 2, 3))
        withdrawn = []

        async def withdraw(launch, tip_code, culprit):
            key = (int(launch.actor_id), int(launch.request_high), int(launch.request_low))
            withdrawn.append((tip_code, culprit, await world.store.withdraw_team_launch(key, tip_code, culprit)))

        world.matchmaker.withdraw_team = withdraw
        await _queued_pair(world)
        await _join_as_third(world)
        world.presence.set_presence(PlayerPresence(player_id=2, online=False))
        assert await world.matchmaker.run_once() == []
        ((tip_code, culprit, outcome),) = withdrawn
        assert (tip_code, culprit) == (ERR_TEAM_MEMBER_OFFLINE, 2) and set(outcome.kept) == {1, 2}
        assert await world.matchmaker.run_once() == [] and len(withdrawn) == 1
        assert metrics.POOL_CLAIMS._series == {("pve_team", "zone", "local", "party_ended"): 1}

        # 一台战斗节点都没有时，排到期的整队照样撤出来
        world = World(backend, players=(1, 2))
        await _queued_pair(world)
        world.nodes.set_nodes([])
        assert await world.matchmaker.run_once() == [] and (await world.ticket(1)).state == TICKET_STATE_QUEUED
        world.clock.now += 600_000
        await world.matchmaker.run_once()
        assert (await world.store.get_my_team(1)).launch_state != TEAM_LAUNCH_QUEUED

    asyncio.run(run())


# -- 建房时定剧本 ----------------------------------------------------------------------------------------


@pytest.mark.parametrize("backend", BACKENDS)
def test_each_side_fights_with_the_script_its_captain_chose(backend):
    async def run():
        world = World(backend)

        async def choose(player_id, origin, script_id, mode=0, config_id=0):
            official = dict(official_script_id=script_id, player_script_id=0)
            mine = dict(official_script_id=0, player_script_id=script_id)
            await world.store.set_battle_script_loadout(
                caller(player_id), match_mode=mode, battle_config_id=config_id, origin=origin, max_entries=8,
                **(official if origin == 1 else mine),
            )

        async def scripts(mode, config_id, sides, guards=()):
            formation = PROTOCOL.message("match.MatchFormationRecord", battle_id=1, mode=mode, config_id=config_id)
            for team_index, members in enumerate(sides):
                for player_id, captain in members:
                    formation.members.add(player_id=player_id, team_index=team_index, captain=captain)
            return {
                s.team_index: (s.script.name, s.origin, s.chooser_player_id)
                for s in await world.scripts.resolve_team_scripts(formation, guards)
            }

        official, monster = "四职业·集火控速", ("首领·先打治疗", 1, 0)
        assert await scripts(MODE_PVE_TEAM, 1, [[(1, False)]]) == {}  # 没选用也没绑定：照旧
        assert await scripts(MODE_PVE_TEAM, 3, [[(1, False)]]) == {1: monster}  # 副本 3 的怪物有官方绑定

        draft = PROTOCOL.message("BattleScript", schema_version=1, name="自创", description="")
        role = draft.roles.add(role_id=1, order=1, name="人", actor_type=1)
        role.rules.add(priority=1, action=3).target.side = 1
        record = await world.store.submit_battle_script(
            caller(2), script_id=0, expected_revision=0, content=draft.SerializeToString(deterministic=True), max_scripts=9,
        )
        await choose(1, 1, 1)
        with pytest.raises(MatchBusinessError):  # 没过审的不能选
            await choose(2, 2, record.script_id)
        await world.store.review_battle_script(
            script_id=record.script_id, revision=1, approve=True, reviewer="ops", reason="",
        )
        await choose(2, 2, record.script_id)
        await choose(2, 1, 1, mode=MODE_1V1)

        # 队长说了算；没有队长按阵位第一；怪物方照旧
        party = [(1, False), (2, True)]
        assert await scripts(MODE_PVE_TEAM, 3, [party]) == {0: ("自创", 2, 2), 1: monster}
        assert await scripts(MODE_PVE_TEAM, 1, [[(1, False), (2, False)]]) == {0: (official, 1, 1)}
        # 评分局只开官方剧本：他选的玩家剧本当作不存在，1V1 那条官方的照用
        assert await scripts(MODE_PVP_TEAM, 5, [[(2, True)], [(1, True)]]) == {1: (official, 1, 1)}
        assert await scripts(MODE_1V1, 1, [[(2, False)], [(3, False)]]) == {0: (official, 1, 2)}
        # 帮战守旗阵：守方不在成局名单里，按置顶的那位选
        assert await scripts(MODE_GUILD_WAR_SIEGE, 1, [[(3, True)]], guards=[2, 1]) == {1: ("自创", 2, 2)}

        # 选的官方剧本下架了：退回官方绑定，没有绑定就不带，不影响开局
        world.scripts.catalog._scripts.pop(1)
        assert await scripts(MODE_PVE_TEAM, 3, [[(1, True)]]) == {1: monster}

    asyncio.run(run())


# -- 联网在线目录 ----------------------------------------------------------------------------------------


class _Redis:
    def __init__(self):
        self.values, self.down = {}, False

    async def mget(self, keys):
        if self.down:
            raise ConnectionError("redis is down")
        return [self.values.get(key) for key in keys]


def test_presence_reads_session_location_lock_and_pass():
    async def run():
        redis, lookups = _Redis(), []

        async def lookup(node_type, zone_id, node_id):
            lookups.append((node_type, zone_id, node_id))
            return PROTOCOL.message("NodeInfo", node_uuid="scene-uuid", grpc_endpoint=dict(ip="10.0.0.8", port=9001))

        presence = RedisPresenceProvider(PROTOCOL, redis, lookup)
        nobody = await presence.get_presence(7)
        assert (nobody.online, nobody.in_battle, nobody.scene_grpc_endpoint) == (False, False, "")

        session = PROTOCOL.message(
            "playerlocator.PlayerSession", player_id=7, session_id=70, gate_id="3", gate_instance_id="gate-uuid",
            state=1, minor_play_deadline_ms=123,
        )
        redis.values = {
            session_key(7): session.SerializeToString(),
            location_key(7): PROTOCOL.message("storage.PlayerLocation", node_id="12", zone_id=4).SerializeToString(),
            "battle:lock:{7}": b"900",
        }
        seen = await presence.get_presence(7)
        assert (seen.online, seen.in_battle, seen.hosted) == (True, True, False)
        assert (seen.scene_grpc_endpoint, seen.scene_node_id, seen.zone_id) == ("10.0.0.8:9001", 12, 4)
        assert (seen.session_id, seen.gate_node_id, seen.gate_instance_id) == (70, 3, "gate-uuid")
        assert seen.minor_play_deadline_ms == 123 and len(lookups) == 1

        # 断线重连窗口里：有没到期的挂机月卡才算托管
        session.state = 2
        redis.values = redis.values | {session_key(7): session.SerializeToString()}
        away = await presence.get_presence(7)
        assert (away.online, away.reconnecting, away.hosted) == (False, True, False)
        redis.values[afk_pass_key(7)] = b"99999999999"
        assert (await presence.get_presence(7)).hosted

        # Redis Cluster 的客户端按槽分开读：几个键不在一个槽，一条 MGET 会被拒
        clustered = SimpleNamespace(mget=None, mget_nonatomic=redis.mget)
        assert (await RedisPresenceProvider(PROTOCOL, clustered, lookup).get_presence(7)).session_id == 70

        redis.down = True
        with pytest.raises(ConnectionError):  # 读不到不能当成不在线
            await presence.get_presence(7)

    asyncio.run(run())
