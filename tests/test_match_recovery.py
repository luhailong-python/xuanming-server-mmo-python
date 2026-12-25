"""中断成局的恢复、到期作废的取证与裁决、排队票到期；内存双生体与 SQL 跑同一套断言。"""

import asyncio

import pytest

from match_store_kit import BACKENDS, PROTOCOL, World, caller
from xuanming.match.model import (
    FORMATION_STATE_ABORTED,
    FORMATION_STATE_CREATED,
    FORMATION_STATE_PREPARING,
    FORMATION_STATE_UNKNOWN,
    MODE_1V1,
    OUTCOME_DECISION_ABORT,
    OUTCOME_DECISION_COMPLETE,
    TICKET_STATE_QUEUED,
)
from xuanming.match.recovery import (
    GONE_SETTLE_SEC,
    HARD_CAP_MS,
    HELD_PATIENCE_MS,
    PROBE_BACKOFF_MS,
    SIGHTING_TTL_SEC,
    SUSPECT_FAST_SEC,
    Evidence,
    FormationRecovery,
    judge_deadline_abort,
)

GRACE_MS = 60_000


def test_judge_deadline_abort_truth_table():
    deadline = 1_000_000
    due = deadline + GRACE_MS
    cap = due + HARD_CAP_MS
    holds, unknown = Evidence.STILL_HOLDS, Evidence.UNDETERMINED
    for now, retry_at, evidence, want in (
        (due - 1, 0, Evidence.NO_ROOM, (False, 0)),  # 宽限没过，证据再硬也不动
        (due, 0, Evidence.NO_ROOM, (True, 0)),
        (due, 0, Evidence.INSTANCE_GONE, (True, 0)),
        (due, 0, unknown, (False, due + PROBE_BACKOFF_MS)),
        (due, 0, holds, (False, due + PROBE_BACKOFF_MS)),
        (due, 0, Evidence.INSTANCE_GONE_PENDING, (False, due + 32_000)),
        (cap - 1, 0, unknown, (False, cap)),  # 下次取证不越过硬上限
        (cap, cap, unknown, (True, 0)),
        (cap, cap, holds, (False, cap + HELD_PATIENCE_MS)),  # 过了上限还握着房间：再给它一次机会
        (cap + 1, cap + HELD_PATIENCE_MS, unknown, (False, 0)),  # 宽限期内一次探测失败不作废
        (cap + HELD_PATIENCE_MS, cap + HELD_PATIENCE_MS, holds, (True, 0)),
    ):
        assert judge_deadline_abort(deadline, now, retry_at, evidence) == want, (now, evidence)


async def _duel(world: World, *players) -> int:
    for player_id in players or (1, 2):
        await world.queue(player_id)
    (battle_id,) = await world.matchmaker.run_once()
    return battle_id


@pytest.mark.parametrize("backend", BACKENDS)
def test_stalled_formation_is_picked_up_where_it_stopped(backend):
    async def run():
        world = World(backend, players=(1, 2))
        store, recovery = world.store, FormationRecovery(world.store, world.gather)
        # 还没备战进程就没了：租约没过期不碰，过期以后整条重走
        for player_id in (1, 2):
            await world.queue(player_id)
        (formation,) = await world.matchmaker._match_round()
        battle_id = int(formation.battle_id)
        await recovery.run_once()
        assert (await store.get_formation(battle_id)).state == FORMATION_STATE_PREPARING and not world.rpc.rooms
        world.clock.now += 60_000
        await recovery.run_once()
        assert (await store.get_formation(battle_id)).state == FORMATION_STATE_CREATED and battle_id in world.rpc.rooms
        assert await world.finish(battle_id) == OUTCOME_DECISION_COMPLETE

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_unknown_creation_is_checked_with_the_original_battle(backend):
    async def run():
        for room_was_built in (True, False):
            world = World(backend, players=(1, 2))
            create = world.rpc._CreateBattle

            def lost(data):
                if room_was_built:
                    create(data)
                raise ConnectionError("reply lost")

            world.rpc._CreateBattle = lost
            battle_id = await _duel(world)
            assert (await world.store.get_formation(battle_id)).state == FORMATION_STATE_UNKNOWN
            world.rpc._CreateBattle = create
            if not room_was_built:
                world.clock.now += 60_000  # 过了建房准入期限：不再建，立墓碑作废
            world.clock.now += 5_000
            await FormationRecovery(world.store, world.gather).run_once()
            formation = await world.store.get_formation(battle_id)
            if room_was_built:
                assert formation.state == FORMATION_STATE_CREATED
            else:
                assert formation.state == FORMATION_STATE_ABORTED and battle_id in world.rpc.tombstones
                assert (await world.store.get_battle_completion(battle_id))[0] == OUTCOME_DECISION_ABORT
                assert sorted(world.rpc.cancelled) == [1, 2]

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_expired_battle_is_void_only_with_proof_or_past_the_hard_cap(backend, monkeypatch):
    async def refused(host, port):
        raise ConnectionRefusedError

    async def run():
        for case in ("no_room", "replaced", "holds_then_commits", "unreachable", "gone"):
            world = World(backend, players=(1, 2))
            monkeypatch.setattr(asyncio, "open_connection", refused)
            battle_id = await _duel(world)
            seconds = [0.0]
            recovery = FormationRecovery(world.store, world.gather, clock=lambda: seconds[0])

            async def decision() -> int:
                await recovery.run_once()
                return (await world.store.get_battle_completion(battle_id))[0]

            deadline = int((await world.store.get_formation(battle_id)).deadline_ms)
            world.clock.now = deadline + GRACE_MS - 1
            if case == "no_room":
                world.rpc.rooms.clear()
            assert await decision() == 0
            world.clock.now += 1
            if case == "no_room":
                assert await decision() == OUTCOME_DECISION_ABORT
            elif case in ("replaced", "gone"):
                if case == "replaced":
                    world.rpc.instance = "battle-2"  # 原地址上换了新实例：隔半分钟再看一次才算数
                else:  # 端口没人听，节点登记里也没有它了
                    world.rpc.down = {"DestroyBattle", "QueryBattleCreation"}

                    async def unregistered(node_uuid):
                        return False

                    world.nodes.is_registered = unregistered
                assert await decision() == 0
                world.clock.now += 32_000
                seconds[0] = GONE_SETTLE_SEC
                assert await decision() == OUTCOME_DECISION_ABORT
            elif case == "holds_then_commits":
                assert await decision() == 0
                world.clock.now += HARD_CAP_MS
                assert await decision() == 0  # 上限到了还握着房间
                assert await world.finish(battle_id) == OUTCOME_DECISION_COMPLETE
                world.clock.now += HELD_PATIENCE_MS
                assert await decision() == OUTCOME_DECISION_COMPLETE
            else:
                world.rpc.down = {"DestroyBattle", "QueryBattleCreation"}
                assert await decision() == 0
                world.clock.now += HARD_CAP_MS
                assert await decision() == OUTCOME_DECISION_ABORT
            if case != "holds_then_commits":
                for player_id in (1, 2):  # 每人一份作废结算，场景据此当场解冻
                    row = await world.store.get_settlement_source(battle_id, player_id)
                    assert world.protocol.parse("BattleSettlementData", row.settlement_proto).outcome == 4

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_crashed_battle_server_voids_its_battles_within_a_minute(backend, monkeypatch):
    async def refused(host, port):
        raise ConnectionRefusedError

    async def black_hole(host, port):
        raise TimeoutError

    async def run():
        for case in ("restarted", "gone", "pod_deleted", "black_hole", "still_registered", "alive"):
            world = World(backend, players=(1, 2, 3, 4))
            store, seconds = world.store, [0.0]
            first, second = await _duel(world), await _duel(world, 3, 4)
            recovery = FormationRecovery(store, world.gather, clock=lambda: seconds[0])
            world.gather.on_battle_unreachable = recovery.suspect

            async def unregistered(node_uuid):
                return False

            if case == "restarted":
                world.rpc.instance = "battle-2"  # 原地起来的是新进程
            elif case != "alive":
                world.rpc.down = {"QueryBattleCreation", "DestroyBattle"}
                silent = case in ("black_hole", "pod_deleted")
                monkeypatch.setattr(asyncio, "open_connection", black_hole if silent else refused)

                async def pod_gone(endpoint):
                    assert endpoint == "battle:1"
                    if case == "black_hole":
                        raise ConnectionError("the Kubernetes API is down")  # 问不到不算没有
                    return case == "pod_deleted"

                recovery.pod_gone = pod_gone
                if case != "still_registered":
                    world.nodes.is_registered = unregistered
            for battle_id in (first, second):  # 客户端断线后补签问不到原实例
                recovery.suspect(battle_id)
                recovery.suspect(battle_id)

            async def decisions():
                await recovery.check_suspects()
                return [(await store.get_battle_completion(battle_id))[0] for battle_id in (first, second)]

            assert await decisions() == [0, 0]  # 只看到一次，不作数
            seconds[0] = GONE_SETTLE_SEC - 1
            assert await decisions() == [0, 0]
            seconds[0] = GONE_SETTLE_SEC * 2
            if case in ("restarted", "gone", "pod_deleted"):
                assert await decisions() == [OUTCOME_DECISION_ABORT] * 2 and not recovery._suspects
                assert world.clock.now < int((await store.get_formation(first)).deadline_ms)  # 离截止还早
                row = await store.get_settlement_source(first, 1)
                assert PROTOCOL.parse("BattleSettlementData", row.settlement_proto).outcome == 4
                assert not world.rpc.tombstones  # 只查询，不立拒收墓碑
            else:
                assert await decisions() == [0, 0]
                assert bool(recovery._suspects) is (case != "alive")  # 原实例亲口应答就不再怀疑
                if case == "alive":
                    assert await world.finish(first) == OUTCOME_DECISION_COMPLETE

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_an_answer_in_between_clears_the_suspicion(backend):
    async def run():
        world, seconds = World(backend, players=(1, 2)), [0.0]
        battle_id = await _duel(world)
        recovery = FormationRecovery(world.store, world.gather, clock=lambda: seconds[0])

        async def look(instance, at):
            world.rpc.instance, seconds[0] = instance, at
            recovery.suspect(battle_id)
            await recovery.check_suspects()
            return (await world.store.get_battle_completion(battle_id))[0]

        assert await look("battle-2", 0.0) == 0
        assert await look("battle-1", 31.0) == 0  # 其间亲口应答过：从头数
        assert await look("battle-2", 62.0) == 0
        assert await look("battle-2", 93.0) == OUTCOME_DECISION_ABORT

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_reconnecting_player_gets_out_of_a_crashed_battle(backend):
    async def run():
        world, seconds = World(backend, players=(1, 2)), [0.0]
        server = world.server()
        recovery, recovery._clock = server.recovery, lambda: seconds[0]
        battle_id = await _duel(world)

        async def reconnect():
            return await server.spectate.request_battle_ticket(caller(1), battle_id)

        assert (await reconnect()).assignment.battle_id == battle_id and not recovery._suspects
        world.rpc.instance, world.rpc.rooms = "battle-2", {}  # 崩了又原地起来
        assert (await reconnect()).error_message.id and list(recovery._suspects) == [battle_id]
        for seconds[0] in (0.0, GONE_SETTLE_SEC):
            await recovery.check_suspects()
        assert (await world.store.get_battle_completion(battle_id))[0] == OUTCOME_DECISION_ABORT
        assert (await world.store.get_settlement_source(battle_id, 1)).settlement_proto

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_battle_that_cannot_be_settled_does_not_hold_up_the_rest(backend):
    async def run():
        world, seconds = World(backend, players=(1, 2, 3, 4)), [0.0]
        battles = [await _duel(world), await _duel(world, 3, 4)]
        recovery, commit = FormationRecovery(world.store, world.gather, clock=lambda: seconds[0]), world.store.commit_battle_abort
        world.rpc.instance = "battle-2"

        async def flaky(battle_id, *args):
            if battle_id == battles[0]:
                raise ConnectionError("database is gone")
            return await commit(battle_id, *args)

        async def round_at(at):
            seconds[0] = at
            for battle_id in battles:
                recovery.suspect(battle_id)
            await recovery.check_suspects()
            return [(await world.store.get_battle_completion(battle_id))[0] for battle_id in battles]

        world.store.commit_battle_abort = flaky
        assert await round_at(0.0) == [0, 0]
        assert await round_at(GONE_SETTLE_SEC) == [0, OUTCOME_DECISION_ABORT]
        world.store.commit_battle_abort = commit
        assert await round_at(GONE_SETTLE_SEC + SUSPECT_FAST_SEC) == [OUTCOME_DECISION_ABORT] * 2

    asyncio.run(run())


def test_sightings_expire_when_nobody_asks():
    async def run():
        world, seconds = World("memory", players=(1, 2)), [0.0]
        battle_id = await _duel(world)
        recovery = FormationRecovery(world.store, world.gather, clock=lambda: seconds[0])
        world.rpc.instance = "battle-2"
        formation = await world.store.get_formation(battle_id)
        assert await recovery.probe(formation) is Evidence.INSTANCE_GONE_PENDING
        seconds[0] = SIGHTING_TTL_SEC
        assert await recovery.probe(formation) is Evidence.INSTANCE_GONE_PENDING  # 隔太久，从头数

        # 到点复核时没问到：快些再问，不退避到半分钟
        recovery.suspect(battle_id)
        world.rpc.down, seconds[0] = {"QueryBattleCreation"}, SIGHTING_TTL_SEC + GONE_SETTLE_SEC
        await recovery.check_suspects()
        assert recovery._suspects[battle_id][0] == seconds[0] + SUSPECT_FAST_SEC
        world.rpc.down, seconds[0] = set(), seconds[0] + SUSPECT_FAST_SEC
        await recovery.check_suspects()
        assert (await world.store.get_battle_completion(battle_id))[0] == OUTCOME_DECISION_ABORT

    asyncio.run(run())


def test_canary_replica_only_watches_the_battles_it_was_asked_about():
    everything = {"battle-loss", "matcher", "outbox", "recovery", "tournament"}
    for track, loops in (("canary", {"battle-loss"}), ("stable", everything)):
        assert set(World("memory", release_track=track).server().background_loops()) == loops


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_battle_lost_while_being_created_is_suspected(backend):
    async def run():
        world, suspected = World(backend, players=(1, 2)), []
        world.gather.on_battle_unreachable = suspected.append
        world.rpc.down = {"CreateBattle"}
        battle_id = await _duel(world)
        assert suspected == [battle_id]
        world.rpc.down = {"QueryBattleCreation"}
        world.clock.now += 5_000
        await FormationRecovery(world.store, world.gather).run_once()
        assert suspected == [battle_id] * 2
        assert (await world.store.get_formation(battle_id)).state == FORMATION_STATE_UNKNOWN

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_abort_gives_way_to_a_replica_that_saw_the_room(backend):
    async def run():
        world = World(backend, players=(1, 2))
        battle_id = await _duel(world)
        recovery = FormationRecovery(world.store, world.gather)
        world.clock.now = int((await world.store.get_formation(battle_id)).deadline_ms) + GRACE_MS + HARD_CAP_MS
        (seen,) = await world.store.due_expired_formations(8)
        # 我这边探测超时、已经到硬上限；同一时刻另一个副本看到房间还在，把排期推后了
        world.rpc.down = {"DestroyBattle", "QueryBattleCreation"}
        assert await world.store.reschedule_formation(battle_id, int(seen.retry_at_ms), world.clock.now + HELD_PATIENCE_MS)
        await recovery._settle_expired(seen)
        assert (await world.store.get_battle_completion(battle_id))[0] == 0
        assert await world.finish(battle_id) == OUTCOME_DECISION_COMPLETE

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_expired_solo_tickets_are_closed(backend):
    async def run():
        world = World(backend, players=(1, 2))
        await world.queue(1, queue_ttl_ms=30_000)
        await world.queue(2)
        world.clock.now += 30_000
        await FormationRecovery(world.store, world.gather).run_once()
        assert (await world.ticket(2)).state == TICKET_STATE_QUEUED
        await world.queue(1)  # 过期的那张不再占着他
        assert await world.store.close_queued_tickets(10, mode=MODE_1V1, enqueued_before_ms=world.clock.now) == 1
        assert (await world.ticket(1)).state == TICKET_STATE_QUEUED

    asyncio.run(run())
