"""开战前先收拾的事（查归属、退出观战）与后台收尾（闲置队伍、运营置顶）；内存双生体与 SQL 跑同一套断言。"""

import asyncio
import uuid
from dataclasses import replace

import grpc
import pytest

from match_store_kit import BACKENDS, PROTOCOL, World, caller, open_store
from test_monopoly import TOKEN, _enter, _settings
from xuanming.cluster import LocalDirectory
from xuanming.match import team_service
from xuanming.match.errors import (
    ERR_MATCH_IN_BATTLE,
    ERR_MATCH_INTERNAL,
    ERR_MATCH_NOT_IN_SCENE,
    ERR_MATCH_SPECTATE_OFFLINE,
    ERR_TEAM_MEMBER_NOT_READY,
    MatchBusinessError,
    OriginalRoleError,
)
from xuanming.match.featured import RedisFeatured
from xuanming.match.gather import BATTLE_NODE_TYPE, EtcdBattleNodeResolver, GrpcEndpointPool
from xuanming.match.model import (
    DIRECT_KIND_GUILD_WAR,
    FORMATION_STATE_CREATED,
    MODE_1V1,
    MODE_PVE_SOLO,
    MODE_PVE_TEAM,
    QUEUE_STATE_QUEUED,
    ROLE_BLOCKER_SPECTATOR,
    SPECTATOR_STATE_ACTIVE,
    SPECTATOR_STATE_CLOSED,
    TEAM_IDLE_TTL_MS,
    TICKET_STATE_QUEUED,
    DirectBattleStart,
)
from xuanming.match.outbound import GrpcRoleStates
from xuanming.match.play_modes import queue_pools
from xuanming.runtime import Runtime

both_stores = pytest.mark.parametrize("backend", BACKENDS)
HOUR_MS = 3_600_000
TEAM_DISBANDED = 7  # teampb.TeamChangeReason


def _start(*players, request_id=7):
    return DirectBattleStart(
        kind=DIRECT_KIND_GUILD_WAR, owner_id=1, request_high=0, request_low=request_id, payload=b"war", mode=MODE_1V1,
        config_id=1, teams=tuple((player_id,) for player_id in players), ticket_prefix="war",
    )


# -- 归属 ------------------------------------------------------------------------------------------------


@both_stores
def test_unknown_owner_is_looked_up_once_then_kept(backend):
    async def run():
        world, asked, roles = World(backend, players=(1, 2, 3)), [], {}

        async def role_states(player_id):
            asked.append(player_id)
            return roles.get(player_id)

        def role(player_id, **state):
            roles[player_id] = PROTOCOL.message(
                "rolefence.RoleFenceState", player_id=player_id, account=caller(player_id).account, owner_revision=1,
                version=1, home_zone=1, **state,
            )

        role(1), role(2)
        world.store.role_states = role_states
        service = world.server().match_service
        formation = await service._open_direct_battle(_start(1, 2))
        assert formation.state == FORMATION_STATE_CREATED and asked == [1, 2]
        ticket = await world.ticket(1)
        assert (ticket.owner_account, ticket.owner_revision) == ("acct-1", 1)

        # 目录里没有这名角色、正在过户：都不开，也不留半截
        for kept, state in ((None, None), (3, dict(freeze_token=9))):
            if kept:
                role(kept, **state)
            with pytest.raises(OriginalRoleError):
                await service._open_direct_battle(_start(3, request_id=8))
        assert asked == [1, 2, 3, 3] and len(world.rpc.rooms) == 1
        roles[3].freeze_token, roles[3].version = 0, 2
        await world.store.apply_role_fence(roles[3])
        await service._open_direct_battle(_start(3, request_id=8))
        assert asked == [1, 2, 3, 3]  # 副本里已经有了，不再去问

    asyncio.run(run())


def test_owner_lookup_is_signed_and_retry_is_not_an_answer():
    async def run():
        from xuanming.grpc_runtime import verify_service_call

        reply = PROTOCOL.message(
            "data_service.GetRoleFenceStateResponse", found=True, state=dict(player_id=5, account="a", version=1)
        )

        async def call(path, data):
            request = PROTOCOL.parse("data_service.GetRoleFenceStateRequest", data)
            assert request.player_id == 5 and verify_service_call(path, request, "match", 1000, b"s" * 32)
            return reply.SerializeToString()

        role_states = GrpcRoleStates(PROTOCOL, call, b"s" * 32, clock_ms=lambda: 1000)
        assert (await role_states(5)).account == "a"
        reply.found = False
        assert await role_states(5) is None
        reply.retry = True
        with pytest.raises(RuntimeError):
            await role_states(5)

    asyncio.run(run())


# -- 观战中去参战 ----------------------------------------------------------------------------------------


async def _watching(world, *watchers):
    """3 打 4，``watchers`` 都直连观战这一局。"""
    server = world.server()
    for player_id in (3, 4):
        await world.queue(player_id)
    (battle_id,) = await world.matchmaker.run_once()
    for player_id in watchers:
        request = PROTOCOL.message("match.WatchBattleRequest", battle_id=battle_id, request_id=str(uuid.uuid4()))
        assert (await server.match_service.watch_battle(request, player_id, "")).battle_id == battle_id
        assert (await world.store.get_spectator(player_id)).state == SPECTATOR_STATE_ACTIVE
    assert set(world.rpc.observers) == set(watchers)
    return server, battle_id


def _join(player_id):
    return PROTOCOL.message(
        "match.JoinQueueRequest", player_id=player_id, mode=MODE_1V1, battle_config_id=1, request_id=str(uuid.uuid4()),
    )


@both_stores
def test_a_spectator_leaves_the_battle_before_queueing(backend):
    async def run():
        world = World(backend, players=(1, 2, 3, 4))
        server, _ = await _watching(world, 1)
        service = server.match_service
        with pytest.raises(MatchBusinessError) as busy:  # 绕过入口直接排的，存储也拦
            await world.queue(1)
        assert busy.value.code == ERR_MATCH_IN_BATTLE

        world.rpc.down = {"RemoveObserver"}  # 战斗服没确认，观众席可能还在：不能排
        assert (await service.join_queue(_join(1), 1, "")).error_code == ERR_MATCH_INTERNAL
        assert not getattr(await world.ticket(1), "state", 0)
        assert (await world.store.get_spectator(1)).state == SPECTATOR_STATE_ACTIVE

        world.rpc.down = set()
        assert (await service.join_queue(_join(1), 1, "")).queue_ticket
        assert (await world.ticket(1)).state == TICKET_STATE_QUEUED and not world.rpc.observers
        assert (await world.store.get_spectator(1)).state == SPECTATOR_STATE_CLOSED

        # 登记观众的回包来晚了：已经退出的不会又变回观战中
        await world.store.commit_spectator(1, (await world.store.get_spectator(1)).operation_id)
        assert (await world.store.get_spectator(1)).state == SPECTATOR_STATE_CLOSED

    asyncio.run(run())


@both_stores
def test_spectators_are_pulled_into_named_battles(backend):
    async def run():
        world = World(backend, players=(1, 2, 3, 4, 5, 6))
        server, _ = await _watching(world, 1, 2, 5)
        service, store = server.match_service, world.store
        for player_id in (1, 2):
            await store.apply_role_fence(PROTOCOL.message(
                "rolefence.RoleFenceState", player_id=player_id, account=caller(player_id).account, owner_revision=1,
                version=1, home_zone=1,
            ))
        # 点名开局
        assert (await service._open_direct_battle(_start(1, 2))).state == FORMATION_STATE_CREATED
        assert set(world.rpc.observers) == {5}

        # 整队开战：退不出来的那一位要点名
        team = await store.create_team(caller(6), 1, str(uuid.uuid4()))
        await store.apply_join_team(caller(5), 6, 1, str(uuid.uuid4()), allow_cross_zone=True)
        await store.handle_application(caller(6), 5, True, team.team_id, str(uuid.uuid4()))
        request = PROTOCOL.message(
            "teampb.StartTeamMatchRequest", battle_config_id=1, match_mode=MODE_PVE_TEAM, target_team_size=2,
            request_id=str(uuid.uuid4()), expected_team_id=team.team_id,
        )
        world.rpc.down = {"RemoveObserver"}
        refused = (await server.team_service.start_team_match(request, 6, "")).error_message
        assert (refused.id, list(refused.parameters)) == (ERR_TEAM_MEMBER_NOT_READY, ["5"])
        world.rpc.down = set()
        started = await server.team_service.start_team_match(request, 6, "")
        assert started.match_intent.battle_id in world.rpc.rooms and not world.rpc.observers

    asyncio.run(run())


@both_stores
def test_accepting_a_challenge_ends_watching_for_both(backend):
    async def run():
        world = World(backend, players=(1, 2, 3, 4))
        server, _ = await _watching(world, 1, 2)
        invitation = await world.store.create_challenge(caller(1), 2, 1, 30_000)
        request = PROTOCOL.message("match.RespondChallengeRequest", challenge_id=invitation.challenge_id, accept=True)
        assert not (await server.match_service.respond_challenge(request, 2, "")).error_message.id
        assert not world.rpc.observers and len(world.rpc.rooms) == 2

    asyncio.run(run())


@both_stores
def test_watching_a_battle_that_no_longer_exists_does_not_hold_anyone(backend):
    async def run():
        for ended in ("finished", "past_deadline", "replaced", "still_on"):
            world = World(backend, players=(1, 3, 4))
            server, battle_id = await _watching(world, 1)
            formation = await world.store.get_formation(battle_id)
            if ended == "finished":
                await world.finish(battle_id)
            elif ended == "past_deadline":
                world.clock.now = int(formation.deadline_ms) + 5 * 60_000
            elif ended == "replaced":
                async def replaced(node_id, node_uuid):
                    return (node_id, node_uuid) == (formation.target_node_id, formation.target_instance_id)

                world.nodes.is_replaced = replaced
            world.rpc.down = {"RemoveObserver"}
            state = PROTOCOL.message(
                "rolefence.RoleFenceState", player_id=1, account=caller(1).account, owner_revision=1, freeze_token=5,
                version=2, home_zone=1,
            )
            assert (await world.store.prepare_role_freeze(state)).blocker == ROLE_BLOCKER_SPECTATOR
            assert await server.match_service._clear_settled(1, ROLE_BLOCKER_SPECTATOR) is (ended != "still_on")
            assert (await world.store.prepare_role_freeze(state)).clean is (ended != "still_on")

    asyncio.run(run())


def test_a_node_id_taken_over_by_another_instance_is_a_replacement():
    async def run():
        directory = LocalDirectory()
        resolver = EtcdBattleNodeResolver(directory)

        def register(zone_id, node_id, node_uuid):
            directory.publish(PROTOCOL.message(
                "NodeInfo", node_type=BATTLE_NODE_TYPE, zone_id=zone_id, node_id=node_id, node_uuid=node_uuid,
            ))

        assert not await resolver.is_replaced(7, "old")  # 不在册不等于换了人：可能只是断了网
        register(1, 7, "old")
        register(2, 7, "other-zone")
        assert not await resolver.is_replaced(7, "old")
        register(1, 7, "new")
        assert await resolver.is_replaced(7, "old") and not await resolver.is_replaced(8, "old")

    asyncio.run(run())


# -- 旧会话上晚到的请求 ----------------------------------------------------------------------------------


class _Session:
    """一条客户端会话发来的请求。"""

    def __init__(self, identity):
        self.identity = identity

    async def abort(self, code, _detail):
        raise PermissionError(code)


@both_stores
def test_a_late_request_from_a_replaced_session_changes_nothing(backend):
    async def run():
        world = World(backend, players=(1, 3, 4), probe_secret=b"p" * 32)
        server, battle_id = await _watching(world)
        service, store = server.match_service, world.store

        async def admit(session, _path):
            return session.identity

        service._admit_client = admit
        old, seen = _Session(caller(1)), await world.presence.get_presence(1)
        solo = next(config_id for mode, config_id, _ in queue_pools() if mode == MODE_PVE_SOLO)
        tower = PROTOCOL.message(
            "match.JoinQueueRequest", mode=MODE_PVE_SOLO, battle_config_id=solo, is_wuxing_tower=True,
            request_id=str(uuid.uuid4()),
        )
        watch = PROTOCOL.message("match.WatchBattleRequest", battle_id=battle_id, request_id=str(uuid.uuid4()))
        probe = PROTOCOL.message("match.GetNetworkProbePlanRequest")
        receipts = PROTOCOL.message("match.CommitNetworkProbeRequest", plan_id="plan", receipts=[{}])

        async def queued():
            return getattr(await world.ticket(1), "state", 0) == TICKET_STATE_QUEUED

        # 断线重连、换了 Gate、掉线还没连回来
        for now_at in (dict(session_id=77), dict(gate_instance_id="gate-2"), dict(online=False, reconnecting=True)):
            assert (await service.join_queue(_join(1), old, "")).queue_ticket
            world.presence.set_presence(replace(seen, **now_at))
            new = _Session(replace(old.identity, **{k: v for k, v in now_at.items() if k in ("session_id", "gate_instance_id")}))
            await service.cancel_queue(PROTOCOL.message("match.CancelQueueRequest"), new, "")
            for request in (_join(1), tower):  # 新会话取消了，旧会话上的入队才到
                late = await service.join_queue(request, old, "")
                assert (late.error_code, late.error_message.id, late.queue_ticket) == (
                    ERR_MATCH_NOT_IN_SCENE, ERR_MATCH_NOT_IN_SCENE, ""
                )
            assert not await queued() and set(world.rpc.rooms) == {battle_id}
            watch.request_id = str(uuid.uuid4())
            assert (await service.watch_battle(watch, old, "")).error_message.id == ERR_MATCH_SPECTATE_OFFLINE
            assert await store.get_spectator(1) is None and not world.rpc.observers
            for handler, request in ((service.get_network_probe_plan, probe), (service.commit_network_probe, receipts)):
                with pytest.raises(PermissionError) as refused:
                    await handler(request, old, "")
                assert refused.value.args == (grpc.StatusCode.PERMISSION_DENIED,)

            if now_at.get("online", True):
                assert (await service.join_queue(_join(1), new, "")).queue_ticket and await queued()
                await service.cancel_queue(PROTOCOL.message("match.CancelQueueRequest"), new, "")
            world.presence.set_presence(seen)

        world.presence.set_presence(replace(seen, session_id=77, in_battle=True))  # 正在战斗的先说战斗中
        assert (await service.join_queue(_join(1), old, "")).error_code == ERR_MATCH_IN_BATTLE

    asyncio.run(run())


def test_single_process_clients_can_queue(tmp_path):
    """单进程的会话目录与 Gate 签名里是同一个会话号，正常排队不会被当成旧会话。"""

    async def run():
        async with Runtime(_settings(tmp_path), "local", dev_token=TOKEN) as runtime, _enter(runtime) as (client, _):
            async def call(call_id, name, **fields):
                message_id = PROTOCOL.message_ids[name]
                request = PROTOCOL.message(PROTOCOL.routes[message_id].request_type, **fields)
                return await client.rpc(message_id, call_id, request)

            joined = await call(10, "MatchServiceJoinQueue", mode=MODE_1V1, battle_config_id=1, request_id=str(uuid.uuid4()))
            assert joined.queue_ticket and not joined.error_code
            assert (await call(11, "MatchServiceGetQueueStatus")).state == QUEUE_STATE_QUEUED

    asyncio.run(run())


# -- 闲置队伍 --------------------------------------------------------------------------------------------


@both_stores
def test_a_team_nobody_used_for_a_day_is_disbanded(backend):
    async def run():
        world = World(backend, players=(1, 2, 5))
        store, teams, pushed = world.store, world.server().team_service, []

        async def push(player_id, _message_id, message):
            pushed.append((player_id, message.team.team_id, message.reason))

        teams.notifier.push_to_player = push
        idle = await store.create_team(caller(1), 1, str(uuid.uuid4()))
        await store.apply_join_team(caller(2), 1, 1, str(uuid.uuid4()), allow_cross_zone=True)
        await store.handle_application(caller(1), 2, True, idle.team_id, str(uuid.uuid4()))
        used = await store.create_team(caller(5), 1, str(uuid.uuid4()))

        async def members():
            return [(await store.get_my_team(player_id)).team_id for player_id in (1, 2, 5)]

        world.clock.now += TEAM_IDLE_TTL_MS - HOUR_MS
        await teams.get_my_team(PROTOCOL.message("teampb.GetMyTeamRequest"), 5, "")  # 打开面板也算在用
        await teams.maintain()
        assert await members() == [idle.team_id, idle.team_id, used.team_id]
        world.clock.now += HOUR_MS
        pushed.clear()
        await teams.maintain()
        assert await members() == [0, 0, used.team_id]
        assert sorted(pushed) == [(1, 0, TEAM_DISBANDED), (2, 0, TEAM_DISBANDED)]
        assert (await store.create_team(caller(2), 1, str(uuid.uuid4()))).team_id  # 能重新组队
        world.clock.now += TEAM_IDLE_TTL_MS
        await teams.maintain()
        assert (await members())[2] == 0  # 续过期限的，又一天没人用也散

    asyncio.run(run())


@both_stores
def test_a_stuck_team_does_not_hold_up_the_rest(backend, monkeypatch):
    monkeypatch.setattr(team_service, "IDLE_TEAM_PAGE", 1)

    async def run():
        world = World(backend, players=(1, 2, 3))
        store, teams = world.store, world.server().team_service
        fighting, broken, idle = [
            (await store.create_team(caller(player_id), 1, str(uuid.uuid4()))).team_id for player_id in (1, 2, 3)
        ]
        await store.start_team_match(
            caller(1), expected_team_id=fighting, battle_config_id=1, mode=MODE_PVE_TEAM, target_team_size=1,
            request_id=str(uuid.uuid4()), member_zones={1: 1}, battle_deadline_ms=600_000, queue_ttl_ms=600_000,
            immediate_battle_node=(10, "battle-1", "battle:1", 1, "stable"),
        )
        world.clock.now += TEAM_IDLE_TTL_MS
        expire = store.expire_idle_team

        async def flaky(team_id):
            if team_id == broken:
                raise ConnectionError("database is gone")
            return await expire(team_id)

        async def three_rounds():
            for _ in range(3):
                await teams.maintain()
            return [(await store.get_my_team(player_id)).team_id for player_id in (1, 2, 3)]

        store.expire_idle_team = flaky
        assert await three_rounds() == [fighting, broken, 0]  # 正在开战的不散，出错的不挡后面
        store.expire_idle_team = expire
        assert await three_rounds() == [fighting, 0, 0]  # 扫完一圈从头再来

    asyncio.run(run())


# -- 运营置顶 --------------------------------------------------------------------------------------------


class _SortedSets:
    """只有有序集合的假 Redis。"""

    def __init__(self):
        self.keys, self.down = {}, False

    async def zadd(self, key, members):
        self.keys.setdefault(key, {}).update(members)

    async def zrem(self, key, member):
        self.keys.get(key, {}).pop(member, None)

    async def zremrangebyscore(self, key, low, high):
        assert low == "-inf"
        self.keys[key] = {member: score for member, score in self.keys.get(key, {}).items() if score > high}

    def pipeline(self, transaction):
        assert not transaction
        return _Pipeline(self)


class _Pipeline:
    def __init__(self, redis):
        self.redis, self.replies = redis, []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        pass

    def zrangebyscore(self, key, low, high):
        assert low[0] == "(" and high == "+inf"
        scores = self.redis.keys.get(key, {})
        self.replies.append([member.encode() for member, score in scores.items() if score > int(low[1:])])

    async def execute(self):
        if self.redis.down:
            raise ConnectionError("redis is down")
        return self.replies


@both_stores
def test_featured_battle_is_on_top_on_every_replica(backend):
    async def run():
        world, redis = World(backend, players=range(1, 13)), _SortedSets()
        replicas = [world.store]
        if backend == "sql":  # 两个副本，同一个库、同一个 Redis
            replicas.append(open_store(backend, PROTOCOL, world.clock))
            replicas[1].pool = world.store.pool
            for store in replicas:
                store.featured = RedisFeatured(redis)
        battles = []
        for first in range(1, 13, 2):
            for player_id in (first, first + 1):
                await world.queue(player_id)
            battles += await world.matchmaker.run_once()
            world.clock.now += 1000
        oldest = battles[0]

        async def tops(limit=2):
            pages = [await store.list_active_formations(limit=limit) for store in replicas]
            return [[(int(f.battle_id), featured) for f, featured in page] for page in pages]

        plain = [[(battles[5], False), (battles[4], False)]] * len(replicas)
        assert await tops() == plain
        assert await replicas[-1].set_formation_featured(oldest, True)
        assert await tops() == [[(oldest, True), (battles[5], False)]] * len(replicas)
        if backend == "sql":
            redis.down = True  # 置顶读不到也照样有列表
            assert await tops() == plain
            redis.down = False
        assert await replicas[0].set_formation_featured(oldest, False)
        assert await tops() == plain

        assert await replicas[0].set_formation_featured(oldest, True)
        await world.finish(oldest)
        assert await tops() == plain and not await replicas[0].set_formation_featured(oldest, True)

    asyncio.run(run())


def test_featured_marks_expire_with_the_battle():
    async def run():
        redis = _SortedSets()
        featured = RedisFeatured(redis)
        await featured.mark(17, 2000, 1000)
        await featured.mark(33, 9000, 1000)
        assert (await featured.marked(1000), await featured.marked(2000)) == ({17, 33}, {33})
        await featured.mark(1, 9000, 3000)  # 同一桶里过期的顺手清掉
        assert [sorted(scores) for scores in redis.keys.values()] == [["1", "33"]]

    asyncio.run(run())


# -- 连接 ------------------------------------------------------------------------------------------------


def test_a_restarted_server_is_reached_at_once_on_the_old_address():
    async def run():
        from xuanming.grpc_runtime import serve_grpc

        async def ping(request, context, path):
            return PROTOCOL.message("Empty")

        async def serve(address):
            return await serve_grpc(PROTOCOL, address, {"BattleNode": {"DestroyBattle": ping}}, pass_context=True)

        server, port = await serve("127.0.0.1:0")
        pool, address, path = GrpcEndpointPool(default_timeout=2.0), f"127.0.0.1:{port}", "/BattleNode/DestroyBattle"
        try:
            await pool.call(address, path, b"")
            await server.stop(0)
            for _ in range(4):
                with pytest.raises(Exception):
                    await pool.call(address, path, b"")
            server, _ = await serve(address)
            await pool.call(address, path, b"")
        finally:
            await pool.close()
            await server.stop(0)

    asyncio.run(run())
