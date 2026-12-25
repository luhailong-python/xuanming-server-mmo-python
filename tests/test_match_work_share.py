"""匹配服后台活按副本分工：每类活只碰归自己的片，几个副本合起来一件不漏；换季和赛事驱动整件归一个副本。"""

import asyncio
import uuid
from contextlib import AsyncExitStack

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from match_store_kit import BACKENDS, PROTOCOL, World, caller, give_work
from xuanming.cluster import LocalDirectory
from xuanming.data.id_segments import WORK_SHARDS, work_shard
from xuanming.login.caller_auth import CallerVerifier
from xuanming.match import tournament
from xuanming.match.config import MatchConfig
from xuanming.match.metrics import POOL_OWNED
from xuanming.match.model import (
    MATCH_NODE_TYPE,
    MODE_1V1,
    MODE_PVE_SOLO,
    MODE_PVE_TEAM,
    TEAM_IDLE_TTL_MS,
    TERMINAL_OUTCOME_GRACE_MS,
)
from xuanming.match.node import open_service
from xuanming.match.retention import RETENTION_MS, MatchRetention
from xuanming.match.store import MemoryMatchStore
from xuanming.match.work_owner import (
    COMPLETION_PAYLOAD,
    FORMATION_RECOVERY,
    MATCH_POOL,
    OUTCOME_RESULT,
    OUTCOME_SETTLEMENT,
    RANKED_TICKET_CLOSE,
    REQUEST_RECEIPT,
    TEAM_IDLE,
    TEAM_LAUNCH,
    TICKET_EXPIRY,
    TOURNAMENT,
    pool_shard,
)

NODE = (10, "battle-1", "battle:1", 1, "stable")


async def _assert_shared(store, kind: str, scan, ids) -> None:
    """一片都没有的副本什么也拿不到；拿到一片的只拿那一片的；剩下的片归别的副本，正好拿走其余的。"""
    first, *rest = ids
    assert rest and len({work_shard(entity_id) for entity_id in ids}) == len(ids)
    for shards, want in (((), set()), ((work_shard(first),), {first}), (tuple(map(work_shard, rest)), set(rest))):
        give_work(store, {kind: shards})
        assert await scan() == want, (kind, shards)


async def _column(store, sql: str) -> set[int]:
    async def work(cur):
        await cur.execute(sql)
        return {int(row[0]) for row in await cur.fetchall()}

    return await store._run_tx(work)


def _removed_by(store, sql: str, act):
    """``act()`` 跑完以后，``sql`` 查得到的号里少了哪些。"""

    async def scan() -> set[int]:
        before = await _column(store, sql)
        await act()
        return before - await _column(store, sql)

    return scan


def test_battle_scans_only_take_their_own_shards():
    async def run():
        world = World("sql", players=range(1, 7))
        store, clock = world.store, world.clock
        for player_id in range(1, 7):
            await world.queue(player_id)
        formations = await world.matchmaker._match_round()
        battles = [int(f.battle_id) for f in formations]
        assert len(battles) == 3
        clock.now += 60_000  # 开局的副本没了，工作租约也过了

        async def resume() -> set[int]:
            return {int(f.battle_id) for f in await store.claim_stalled_formations(10, 1_000)}

        await _assert_shared(store, FORMATION_RECOVERY, resume, battles)
        for formation in formations:
            assert await world.gather.run_formation(formation)
        clock.now = max([int((await store.get_formation(b)).deadline_ms) for b in battles]) + TERMINAL_OUTCOME_GRACE_MS

        async def expired() -> set[int]:
            return {int(f.battle_id) for f in await store.due_expired_formations(10)}

        await _assert_shared(store, FORMATION_RECOVERY, expired, battles)
        for battle_id in battles:
            assert await world.finish(battle_id) == 1

        async def results() -> set[int]:
            return {row.battle_id for row in await store.due_outcome_results(clock.now, 10)}

        async def settlements() -> set[int]:
            return {row.player_id for row in await store.due_settlement_sources(clock.now, 10, 10)}

        await _assert_shared(store, OUTCOME_RESULT, results, battles)
        await _assert_shared(store, OUTCOME_SETTLEMENT, settlements, range(1, 7))

        give_work(store, {OUTCOME_RESULT: range(WORK_SHARDS)})
        for row in await store.due_outcome_results(clock.now, 10):
            await store.claim_outcome_result(row.battle_id, row.next_retry_ms, clock.now + 1)
            await store.mark_outcome_result_published(row.battle_id, clock.now + 1)
        clock.now += RETENTION_MS + 1_000
        purge = MatchRetention(PROTOCOL, store).run_once
        await _assert_shared(store, COMPLETION_PAYLOAD, _removed_by(
            store, "SELECT `battle_id` FROM `match_battle_completion` WHERE LENGTH(`raw_payload`)>0", purge), battles)
        await _assert_shared(store, REQUEST_RECEIPT, _removed_by(
            store, "SELECT `player_id` FROM `match_join_intent`", purge), range(1, 7))

    asyncio.run(run())


def test_ticket_and_team_scans_only_take_their_own_shards():
    async def run():
        world = World("sql", players=range(1, 9))
        store, clock = world.store, world.clock
        queued = "SELECT `player_id` FROM `match_authority_ticket` WHERE `state`=1"
        for player_id in (1, 2, 3):
            await world.queue(player_id, queue_ttl_ms=30_000)
        clock.now += 30_000
        await _assert_shared(store, TICKET_EXPIRY, _removed_by(
            store, queued, lambda: store.close_queued_tickets(10)), (1, 2, 3))
        for player_id in (1, 2, 3):
            await world.queue(player_id)
        clock.now += 1
        ended = dict(mode=MODE_1V1, enqueued_before_ms=clock.now)
        await _assert_shared(store, RANKED_TICKET_CLOSE, _removed_by(
            store, queued, lambda: store.close_queued_tickets(10, **ended)), (1, 2, 3))

        team_of = {}
        for leader in (6, 7, 8):
            team_of[leader] = (await store.create_team(caller(leader), 1, str(uuid.uuid4()))).team_id
            _, formation, _ = await store.start_team_match(
                caller(leader), expected_team_id=team_of[leader], battle_config_id=1, mode=MODE_PVE_TEAM, target_team_size=1,
                request_id=str(uuid.uuid4()), member_zones={leader: 1}, immediate_battle_node=NODE,
                battle_deadline_ms=600_000, queue_ttl_ms=600_000,
            )
            assert await world.gather.run_formation(formation)
        leader_of = {team_id: leader for leader, team_id in team_of.items()}

        async def finished() -> set[int]:
            return {leader_of[outcome.team_id] for outcome in await store.finish_team_launches()}

        await _assert_shared(store, TEAM_LAUNCH, finished, (6, 7, 8))
        clock.now += TEAM_IDLE_TTL_MS + 1

        async def idle() -> set[int]:
            return {team_id for _, team_id in await store.idle_teams((0, 0), 10)}

        await _assert_shared(store, TEAM_IDLE, idle, sorted(leader_of))

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_pool_is_matched_by_the_replica_that_owns_it(backend):
    async def run():
        world = World(backend, players=(1, 2, 3))
        pools = {MODE_1V1: pool_shard((MODE_1V1, 1, 1)), MODE_PVE_SOLO: pool_shard((MODE_PVE_SOLO, 1, 1))}
        assert len(set(pools.values())) == 2
        await world.queue(1)
        await world.queue(2)
        await world.queue(3, mode=MODE_PVE_SOLO)
        for mode in (MODE_PVE_SOLO, MODE_1V1):
            give_work(world.store, {MATCH_POOL: [pools[mode]]})
            assert [int(f.mode) for f in await world.matchmaker._match_round()] == [mode]
            assert POOL_OWNED.value(role="pool") == 1

    asyncio.run(run())


def test_only_one_replica_drives_the_tournament(monkeypatch):
    monkeypatch.setattr(tournament, "DRIVER_INTERVAL_SEC", 0.001)

    async def run():
        manager, ticks = World("memory").server().match_service.tournament, []

        async def tick() -> None:
            ticks.append(1)

        manager.run_tick = tick
        for shards, driven in ((range(1, WORK_SHARDS), False), ((0,), True)):  # 不分片的活认第 0 片
            give_work(manager.store, {TOURNAMENT: shards})
            stop = asyncio.Event()
            driver = asyncio.create_task(manager.run_forever(stop))
            await asyncio.sleep(0.1)
            stop.set()
            await driver
            assert bool(ticks) is driven

    asyncio.run(run())


def test_registered_replicas_share_the_work():
    """匹配不分区：别的区登记的副本也一起分。"""

    async def run():
        directory = LocalDirectory()
        for node_id, replica in enumerate("ab", start=1):
            directory.publish(PROTOCOL.message(
                "NodeInfo", node_type=MATCH_NODE_TYPE, zone_id=node_id, node_id=node_id, node_uuid=replica,
            ))
        shares = {}
        for replica in "ab":
            store = MemoryMatchStore(PROTOCOL)
            async with AsyncExitStack() as stack:
                await open_service(
                    MatchConfig(), PROTOCOL, stack, store=store, etcd_directory=directory, node_uuid=replica,
                    gate_verifier=CallerVerifier([Ed25519PrivateKey.generate().public_key()], allowed_callers=("gate",)),
                )
                shares[replica] = [await store.owned_work(kind) for kind in (FORMATION_RECOVERY, TEAM_IDLE)]
        for mine, theirs in zip(shares["a"], shares["b"], strict=True):
            assert mine and theirs and mine.isdisjoint(theirs) and len(mine | theirs) == WORK_SHARDS
        assert shares["a"][0] != shares["a"][1]  # 各类活各分各的

    asyncio.run(run())
