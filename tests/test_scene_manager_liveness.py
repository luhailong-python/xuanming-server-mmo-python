"""scene_manager 的选主、判死前的权威复核、持有者释放与重试间隔（对齐 C++/Go 1b3848507）。"""

from __future__ import annotations

import asyncio

import grpc
import pytest

from test_scene_manager import Harness, handoff_fence
from xuanming.cluster import EtcdDirectory
from xuanming.grpc_retry import retry_delay_sec
from xuanming.protocol import Protocol
from xuanming.scene_manager import (
    ERR_HANDOFF_PENDING,
    ERR_INVALID_GATE_ID,
    ERR_KAFKA_ROUTE,
    ERR_OK,
    ERR_OWNER_EPOCH_CONFLICT,
    ERR_REDIS,
    ERR_SCENE_REENTRY_BARRIER,
    SCENE_NODE_TYPE,
    SCENE_NODE_TYPE_MAIN_WORLD,
    AccountRoleInfo,
    EtcdNodeRegistry,
    MemorySceneControlStore,
    RedisPlayerPlacementStore,
    RedisSceneControlStore,
    SceneManagerConfig,
    keys,
    lua,
    mint_target_epoch,
)
from xuanming.scene_manager.leader import (
    LUA_LEADER_OWNED,
    LUA_LEADER_RELEASE,
    LUA_LEADER_RENEW,
    LeaderCandidacy,
    LeaderElector,
)
from xuanming.metrics import render
from xuanming.scene_manager.metrics import SceneManagerMetrics
from xuanming.scene_manager.node import _node_sync_loop
from xuanming.scene_manager.registry_recheck import CoalescedRead, RegistryEntry, RegistryObservations
from xuanming.scene_manager.sweepers import DeadNodeSweeper

KEY = keys.leader_lock_key(1)


# ── 选主 ──────────────────────────────────────────────────────────────────────

class LockRedis:
    """只认一把锁的 Redis：``after_set`` 在值已写入之后执行，用来造出「写进去了但结局不明」。"""

    def __init__(self) -> None:
        self.value: str | None = None
        self.after_set = None
        self.renew_error: Exception | None = None

    async def set(self, _key, token, *, nx, px):
        assert nx and px > 0
        if self.value is not None:
            return None
        self.value = token
        if self.after_set is not None:
            hook, self.after_set = self.after_set, None
            return await hook()
        return True

    async def eval(self, script, _numkeys, _key, token, *_args):
        if script == LUA_LEADER_RENEW and self.renew_error is not None:
            raise self.renew_error
        if self.value != token:
            return 0
        if script == LUA_LEADER_RELEASE:
            self.value = None
        else:
            assert script in (LUA_LEADER_OWNED, LUA_LEADER_RENEW)
        return 1


async def _until(condition, timeout: float = 3.0) -> None:
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(0.005)


async def _cancel(task: asyncio.Task) -> None:
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


def test_leader_unknown_campaign_outcomes_never_leave_an_unowned_lock():
    async def exercise():
        assert KEY == "scene_manager:leader:lock:{ctl:1}"
        redis, changes = LockRedis(), []
        elector = LeaderElector(redis, KEY, ttl_sec=30, retry_period_sec=0.01, on_state_change=changes.append)

        # 首发已写入、回包丢了又被客户端重发：看到「已存在」的其实是自己的值，直接当选
        async def replayed():
            return None

        redis.after_set = replayed
        run = asyncio.create_task(elector.run())
        await _until(elector.is_leader)
        assert redis.value == elector.token() != ""
        await _cancel(run)
        assert redis.value is None and changes == [True, False]
        assert not elector.is_leader() and elector.token() == ""

        # 写进去之后报错：按属主校验删掉自己的值，下一轮照常当选，不用等锁过期
        seen: list[str] = []

        async def broken():
            seen.append(redis.value)
            raise ConnectionError("reply lost")

        redis.after_set = broken
        run = asyncio.create_task(elector.run())
        await _until(elector.is_leader)
        assert redis.value == elector.token() != seen[0]
        await _cancel(run)

        # 停在竞选途中：值已经写进去，既不上任也不留下锁
        changes.clear()
        reached = asyncio.Event()

        async def hang():
            reached.set()
            await asyncio.Event().wait()

        redis.after_set = hang
        run = asyncio.create_task(elector.run())
        await reached.wait()
        assert redis.value is not None
        await _cancel(run)
        assert redis.value is None and changes == []

    asyncio.run(exercise())


def test_leader_steps_down_when_the_lock_is_lost_or_cannot_be_renewed():
    async def exercise():
        redis, changes = LockRedis(), []
        elector = LeaderElector(redis, KEY, ttl_sec=1.2, retry_period_sec=0.01, on_state_change=changes.append)
        run = asyncio.create_task(elector.run())
        await _until(elector.is_leader)
        redis.value = "someone-else"
        await _until(lambda: changes == [True, False])
        assert redis.value == "someone-else"  # 不删别人的锁
        await _cancel(run)

        # 续期一直失败：赶在锁过期（1.2 秒）之前自己停笔
        redis.value, redis.renew_error = None, ConnectionError("redis down")
        changes.clear()
        run = asyncio.create_task(elector.run())
        await _until(elector.is_leader)
        started = asyncio.get_running_loop().time()
        await _until(lambda: changes[:2] == [True, False])
        assert asyncio.get_running_loop().time() - started < 1.2
        await _cancel(run)

    asyncio.run(exercise())


def test_a_replica_that_cannot_read_the_registry_leaves_the_election_until_it_can():
    async def exercise():
        class Elector:
            running = 0

            async def run(self):
                self.running += 1
                try:
                    await asyncio.Event().wait()
                finally:
                    self.running -= 1

        elector, metrics, reachable = Elector(), SceneManagerMetrics(), [False]

        async def probe():
            if not reachable[0]:
                raise ConnectionError("etcd unreachable")

        candidacy = LeaderCandidacy(elector, probe, 1, metrics, probe_interval_sec=0.05, unreachable_limit_sec=0.2)
        run = asyncio.create_task(candidacy.run())
        await _until(lambda: metrics.value("leader_candidacy_suspended") == 1)
        assert elector.running == 0 and metrics.value("leader_candidacy_withdrawals_total") == 0

        reachable[0] = True
        await _until(lambda: elector.running == 1)
        assert metrics.value("leader_candidacy_suspended") == 0
        reachable[0] = False
        await _until(lambda: elector.running == 0)
        assert metrics.value("leader_candidacy_withdrawals_total") == 1
        assert metrics.value("leader_candidacy_suspended") == 1
        reachable[0] = True
        await _until(lambda: elector.running == 1)
        await _cancel(run)
        assert elector.running == 0

    asyncio.run(exercise())


def test_load_set_writes_are_fenced_by_the_leader_lock_and_followers_only_mirror():
    async def exercise():
        store = MemorySceneControlStore()
        store.strings[KEY] = b"term-2"
        assert not await store.upsert_scene_node(1, "10", score=1, scene_node_type=0, leader_token="term-1")
        assert not await store.upsert_scene_node(1, "10", score=1, scene_node_type=0, leader_token="")
        assert await store.get_node_load_pairs(1) == []
        assert await store.upsert_scene_node(1, "10", score=1, scene_node_type=0, leader_token="term-2")
        assert await store.get_node_load_pairs(1) == [("10", 1.0)]

        class Leader:
            leading = False

            def is_leader(self):
                return self.leading

            def token(self):
                return "term-9" if self.leading else ""

        async with Harness() as h:
            leader = h.service.leader = Leader()
            h.registry.add_scene_node(zone_id=1, node_id=10)
            h.registry.resync_requested = asyncio.Event()
            h.registry.request_resync = h.registry.resync_requested.set
            syncs = []

            async def sync_zone(baseline):
                syncs.append(1)
                return await h.registry.list_scene_nodes(1)

            h.registry.sync_zone = sync_zone
            stop = asyncio.Event()
            loop = asyncio.create_task(_node_sync_loop(h.registry, h.service, 0.01, stop))
            await _until(lambda: len(syncs) >= 3)
            assert await h.control.get_node_load_pairs(1) == [] and h.scene_nodes.created == []

            leader.leading = True
            h.control.strings[KEY] = b"term-9"
            await _until(lambda: h.scene_nodes.created)
            assert [node for node, _ in await h.control.get_node_load_pairs(1)] == ["10"]
            created = len(h.scene_nodes.created)
            synced = len(syncs)
            await _until(lambda: len(syncs) >= synced + 3)
            assert len(h.scene_nodes.created) == created  # 节点没变就不重复补建
            h.registry.remove_scene_node(1, 10)
            h.registry.add_scene_node(zone_id=1, node_id=10, node_uuid="uuid-10-restarted")
            await _until(lambda: len(h.scene_nodes.created) > created)  # 同号新进程：它名下的频道要重新建出来
            stop.set()
            await loop

    asyncio.run(exercise())


def test_the_leader_moves_world_channels_once_the_barrier_of_a_dead_node_has_passed():
    async def exercise():
        cfg = SceneManagerConfig(zone_id=1, gate_token_secret=b"S" * 32, world_conf_ids=(1, 2), reentry_barrier_sec=1)
        async with Harness(cfg=cfg) as h:
            on_10, _ = await _open_world(h)
            h.registry.resync_requested = asyncio.Event()
            stop = asyncio.Event()
            loop = asyncio.create_task(_node_sync_loop(h.registry, h.service, 0.01, stop))
            h.registry.remove_scene_node(1, 10)
            await _until(lambda: h.control.strings.get(keys.node_death_at_key(1, "10")) is not None)
            await asyncio.sleep(0.05)
            assert await h.control.get_scene_node(1, on_10) == "10"  # 屏障没过，这一轮搬不动
            h.clock.advance_sec(2)
            # 没有玩家进场来触发按需补建，也不用等到下一个 5 分钟
            await _until(lambda: h.control.strings[keys.scene_node_key(1, on_10)] == b"11")
            stop.set()
            await loop

    asyncio.run(exercise())


def test_redis_stores_pass_what_the_scripts_expect():
    async def exercise():
        calls = []

        class Redis:
            def register_script(self, script):
                async def run(keys, args):
                    calls.append((script, list(keys), list(args)))
                    return 1

                return run

            async def get(self, key):
                return {keys.owner_epoch_store_observed_key(7): b"88"}.get(key)

            async def hget(self, key, field):
                return b"raw-fence" if (key, field) == (keys.handoff_fence_key(7), "handoff_fence") else None

            async def mget(self, names):
                assert tuple(names) == (keys.location_key(7), keys.handoff_key(7))
                return [b"raw-location", None]

        control, players = RedisSceneControlStore(Redis()), RedisPlayerPlacementStore(Redis())
        common = [keys.node_load_key(1), keys.node_scene_node_type_key(1, "10"), keys.node_death_at_key(1, "10")]
        assert await control.upsert_scene_node(1, "10", score=2.5, scene_node_type=3)
        assert calls[-1] == (lua.LUA_UPSERT_SCENE_NODE, common, ["2.5", "10", "3", "0"])
        assert await control.upsert_scene_node(1, "10", score=2, scene_node_type=3, preserve_death_at=True, leader_token="")
        assert calls[-1] == (lua.LUA_UPSERT_SCENE_NODE, [*common, KEY], ["2.0", "10", "3", "1", ""])

        assert await players.get_store_observed_owner_epoch(7) == 88
        assert await players.get_handoff_fence(7) == b"raw-fence" and await players.get_handoff_fence(8) == b""
        assert await players.read_location_and_handoff(7) == (b"raw-location", "")
        assert await players.revoke_unqualified_holder(
            player_id=7, location_raw=b"loc", epoch=5, observed_fence=b"", revision_tag="tag", owner_revision=3,
        ) == 1
        assert calls[-1] == (lua.LUA_REVOKE_UNQUALIFIED_HOLDER, [
            keys.location_key(7), keys.owner_epoch_key(7), keys.handoff_fence_key(7), keys.handoff_key(7),
            keys.leave_release_wait_key(7), keys.location_revision_key(7), keys.location_revision_floor_key(7),
        ], [b"loc", "5", b"", "tag", keys.revision_text(3)])

    asyncio.run(exercise())


def test_world_init_lock_of_unknown_outcome_is_released():
    async def exercise():
        class Redis:
            def __init__(self):
                self.value, self.after_set = None, None

            def register_script(self, _script):
                async def run(keys, args):
                    released = self.value == args[0]
                    if released:
                        self.value = None
                    return int(released)

                return run

            async def set(self, _key, token, *, ex, nx):
                self.value = token
                return await self.after_set()

        redis = Redis()
        store = RedisSceneControlStore(redis)

        async def broken():
            raise ConnectionError("reply lost")

        redis.after_set = broken
        with pytest.raises(ConnectionError):
            await store.acquire_world_init_lock(1, "token-1", 60)
        assert redis.value is None

        redis.after_set = asyncio.Event().wait
        caller = asyncio.create_task(store.acquire_world_init_lock(1, "token-2", 60))
        await _until(lambda: redis.value == "token-2")
        await _cancel(caller)
        assert caller.cancelled() and redis.value is None

    asyncio.run(exercise())


# ── 注册表观察与权威复核 ──────────────────────────────────────────────────────

def test_registry_observations_keep_the_start_only_while_the_registration_is_unbroken():
    seen = RegistryObservations()
    old, new = RegistryEntry("10", "uuid-a", 5), RegistryEntry("10", "uuid-b", 9)
    seen.replace([old], 1_000)
    seen.replace([old], 6_000)
    assert seen.registered_since_ms == {"10": 1_000}
    seen.replace([new], 11_000)  # 同号换了实例
    assert seen.registered_since_ms == {"10": 11_000}
    assert seen.instance_gone_at_ms == {"uuid-a": 11_000} and seen.node_gone_at_ms == {}
    seen.replace([RegistryEntry("10", "uuid-b", 12)], 16_000)  # 键删了又建：不是同一次在册
    assert seen.registered_since_ms == {"10": 16_000}
    seen.replace([], 21_000)
    assert seen.node_gone_at_ms == {"10": 21_000} and seen.incumbent("10") is None
    assert seen.last_instance == {"10": "uuid-b"}  # 判死收尾要记下判死的是哪一代
    seen.replace([], 26_000)
    assert seen.instance_gone_at_ms == {"uuid-a": 11_000, "uuid-b": 21_000}
    seen.replace([], 90_000)  # 中间一分多钟没看见：期间可能回来又消失，屏障从现在重新起算
    assert seen.instance_gone_at_ms == {"uuid-a": 90_000, "uuid-b": 90_000}
    seen.replace([old], 95_000)
    assert "uuid-a" not in seen.instance_gone_at_ms and seen.node_gone_at_ms == {}


def test_concurrent_rechecks_share_reads_issued_after_they_arrived():
    async def exercise():
        reads, gate = [], asyncio.Event()

        async def read():
            reads.append(len(reads))
            number = reads[-1]
            if number == 0:
                await gate.wait()
            if number == 2:
                raise ConnectionError("etcd unreachable")
            return number

        recheck = CoalescedRead(read)
        first = [asyncio.create_task(recheck()) for _ in range(20)]
        await _until(lambda: reads == [0])
        # 第一轮读已经发出之后才到的，不能拿它的结果：那一刻之后的变化它看不到
        late = [asyncio.create_task(recheck()) for _ in range(20)]
        await asyncio.sleep(0)
        gate.set()
        assert set(await asyncio.gather(*first)) == {0}
        assert set(await asyncio.gather(*late)) == {1}
        with pytest.raises(ConnectionError):
            await recheck()
        assert await recheck() == 3

    asyncio.run(exercise())


def test_etcd_registry_reads_are_strict_where_they_are_evidence():
    async def exercise():
        protocol = Protocol()
        directory = EtcdDirectory(protocol, "127.0.0.1:1")
        calls, rows = [], {}

        async def rpc(_service, _method, **fields):
            calls.append(fields)
            assert fields["range_end"] == fields["key"][:-1] + b"0"
            return protocol.message("etcdserverpb.RangeResponse", kvs=[
                {"key": key, "value": value, "create_revision": revision}
                for key, (value, revision) in rows.items() if key.startswith(fields["key"])
            ])

        directory._rpc = rpc
        try:
            registry = EtcdNodeRegistry(directory, own_zone_id=1, clock_ms=lambda: 7_000)

            def register(node_id: int, instance: str, revision: int, zone: int = 1):
                info = protocol.message("NodeInfo", node_id=node_id, node_type=SCENE_NODE_TYPE, zone_id=zone, node_uuid=instance)
                rows[directory._service_key(info)] = (directory._serialized(info), revision)
                rows[f"SceneNodeService.rpc/allocated/node_type/3/node_id/{node_id}".encode()] = (instance.encode(), revision)

            register(10, "uuid-10", 41)
            register(20, "uuid-20", 42, zone=2)
            assert [node.node_uuid for node in await registry.sync_zone()] == ["uuid-10"]
            assert registry.is_synced() and registry.observations.entries == (RegistryEntry("10", "uuid-10", 41),)
            assert await registry.read_own_zone() == [RegistryEntry("10", "uuid-10", 41)]
            assert await registry.read_zone(2) == [RegistryEntry("20", "uuid-20", 42)]
            assert await registry.read_instances() == {"uuid-10": "10", "uuid-20": "20"}
            await registry.probe()
            assert calls[-1]["count_only"] is True

            # 一条解析不了：镜像跳过它，当证据的读整体报错（漏看一条就会把活的持有者判成已消失）
            rows[directory.prefix(SCENE_NODE_TYPE, 1) + b"11"] = (b"garbage", 43)
            assert len(await registry.sync_zone()) == 1
            with pytest.raises(Exception):
                await registry.read_own_zone()
        finally:
            await directory.client.close()

    asyncio.run(exercise())


# ── EnterScene / LeaveScene 的持有者判定 ──────────────────────────────────────

async def _open_world(h: Harness) -> tuple[int, int]:
    """节点 10、11 各开一个大世界频道，返回它们的场景号（地图 1 在 10、地图 2 在 11）。"""
    for node_id in (10, 11):
        h.registry.add_scene_node(
            zone_id=1, node_id=node_id, scene_node_type=SCENE_NODE_TYPE_MAIN_WORLD, node_uuid=f"uuid-{node_id}",
        )
    await h.service.sync_nodes_to_control_store(1)
    await h.service.init_world_scenes(1)
    scenes = []
    for conf_id, node_id in ((1, 10), (2, 11)):
        scene_id = int((await h.control.get_world_channels(1, conf_id))[0])
        h.control.strings[keys.scene_node_key(1, scene_id)] = str(node_id).encode()
        scenes.append(scene_id)
    return scenes[0], scenes[1]


async def _enter(h: Harness, player_id: int, scene_id: int, *, session: int = 1, generation: int = 1, **fields):
    return await h.enter_scene(**{
        "player_id": player_id, "scene_id": scene_id, "session_id": session, "login_generation": generation,
        "gate_id": "4", "gate_instance_id": "g-4", "gate_zone_id": 1, "owner_revision": 1, **fields,
    })


async def _leave_error(h: Harness, player_id: int, scene_id: int, *, session: int = 1, generation: int = 1):
    with pytest.raises(grpc.aio.AioRpcError) as error:
        await h.leave_scene(player_id=player_id, scene_id=scene_id, session_id=session, login_generation=generation, zone_id=1)
    return error.value


async def _kill_node_10(h: Harness) -> None:
    h.registry.remove_scene_node(1, 10)
    await h.service.sync_nodes_to_control_store(1)


def test_dead_owner_takeover_needs_etcd_to_confirm_the_node_is_gone():
    async def exercise():
        async with Harness() as h:
            on_10, on_11 = await _open_world(h)
            h.data.register_player(1)
            assert (await _enter(h, 1, on_10)).error_code == ERR_OK
            before = await h.read_location(1)

            await _kill_node_10(h)
            h.registry.etcd_reads = 0
            h.clock.advance_sec(10)
            blocked = await _enter(h, 1, on_11, session=2, generation=2)
            assert blocked.error_code == ERR_HANDOFF_PENDING and h.registry.etcd_reads == 0  # 屏障没过不给 etcd 加压

            h.clock.advance_sec(15)
            # 镜像停住期间它已按原号原实例登记回来：不接管，并请求重同步
            h.registry.etcd_only = [RegistryEntry("10", "uuid-10", 900)]
            assert (await _enter(h, 1, on_11, session=2, generation=2)).error_code == ERR_HANDOFF_PENDING
            assert h.registry.resync_requests == 1
            # 读不到 etcd：拿不到证据，同样不接管
            h.registry.etcd_only, h.registry.etcd_error = [], ConnectionError("etcd unreachable")
            assert (await _enter(h, 1, on_11, session=2, generation=2)).error_code == ERR_HANDOFF_PENDING
            assert (await h.read_location(1)) == before
            assert h.service.metrics.value("own_zone_gone_recheck_total", zone_id=1, scope="node", result="present") == 1
            assert h.service.metrics.value("own_zone_gone_recheck_total", zone_id=1, scope="node", result="error") == 1

            h.registry.etcd_error = None
            # 持有进程还在续存活租约：节点只是和 etcd 失联，不抢
            h.players._set(keys.holder_lease_key(1), b"uuid-10")
            assert (await _enter(h, 1, on_11, session=2, generation=2)).error_code == ERR_HANDOFF_PENDING
            h.players._del(keys.holder_lease_key(1))
            taken = await _enter(h, 1, on_11, session=2, generation=2)
            assert taken.error_code == ERR_OK
            after = await h.read_location(1)
            assert after.node_id == "11" and after.owner_epoch > before.owner_epoch

    asyncio.run(exercise())


def test_a_location_in_another_zone_is_judged_by_reading_that_zones_registry():
    async def exercise():
        async with Harness() as h:
            _, on_11 = await _open_world(h)
            h.registry.add_scene_node(zone_id=2, node_id=30, node_uuid="uuid-30")
            h.registry.add_scene_node(zone_id=2, node_id=31, node_uuid="uuid-31")
            for player_id, node_id in ((1, "30"), (2, "")):
                h.data.register_player(player_id)
                raw = h.protocol.message(
                    "storage.PlayerLocation", scene_id=777, node_id=node_id, zone_id=2, owner_epoch=50,
                    update_time=h.clock.now_ms // 1000, session_id=1, login_generation=1,
                ).SerializeToString()
                h.players._set(keys.location_key(player_id), raw)
                h.players._set(keys.owner_epoch_key(player_id), b"50")
            fields = dict(session=2, generation=2, zone_id=1)

            assert (await _enter(h, 1, on_11, **fields)).error_code == ERR_HANDOFF_PENDING  # 节点还在册
            h.registry.remove_scene_node(2, 30)
            assert (await _enter(h, 1, on_11, **fields)).error_code == ERR_HANDOFF_PENDING  # 第一次看到它不在册
            h.clock.advance_sec(19)
            assert (await _enter(h, 1, on_11, **fields)).error_code == ERR_HANDOFF_PENDING
            h.clock.advance_sec(1)
            assert (await _enter(h, 1, on_11, **fields)).error_code == ERR_OK

    asyncio.run(exercise())


def test_a_holder_process_replaced_under_the_same_node_id_is_taken_over_after_the_barrier():
    async def exercise():
        async with Harness() as h:
            on_10, _ = await _open_world(h)
            h.data.register_player(1)
            assert (await _enter(h, 1, on_10)).error_code == ERR_OK
            epoch = (await h.read_location(1)).owner_epoch
            h.players.set_handoff_fence(1, handoff_fence(epoch, "uuid-10"))
            # 持有进程还在：同节点重登照旧，不铸新代次
            assert (await _enter(h, 1, on_10, session=2, generation=2)).error_code == ERR_OK
            assert (await h.read_location(1)).owner_epoch == epoch

            # 进程重启、复用了节点号 10
            h.registry.remove_scene_node(1, 10)
            h.registry.add_scene_node(zone_id=1, node_id=10, node_uuid="uuid-10b")
            await h.service.sync_nodes_to_control_store(1)
            refused = await _enter(h, 1, on_10, session=3, generation=3)
            assert refused.error_code == ERR_SCENE_REENTRY_BARRIER and refused.rejected_before_placement_or_route
            assert retry_delay_sec(await _leave_error(h, 1, on_10, session=2, generation=2)) == 20.0  # 清理任务按屏障剩余重试
            h.clock.advance_sec(21)
            h.registry.etcd_error = ConnectionError("etcd unreachable")
            assert (await _enter(h, 1, on_10, session=3, generation=3)).error_code == ERR_SCENE_REENTRY_BARRIER
            h.registry.etcd_error = None
            assert (await _enter(h, 1, on_10, session=3, generation=3)).error_code == ERR_OK
            assert (await h.read_location(1)).owner_epoch > epoch

    asyncio.run(exercise())


def test_the_replacement_barrier_counts_from_the_incumbents_unbroken_registration():
    async def exercise():
        async with Harness() as h:
            on_10, _ = await _open_world(h)
            for player_id in (1, 2):
                h.data.register_player(player_id)
                assert (await _enter(h, player_id, on_10)).error_code == ERR_OK
                epoch = (await h.read_location(player_id)).owner_epoch
                h.players.set_handoff_fence(player_id, handoff_fence(epoch, f"uuid-lost-{player_id}"))
            h.clock.advance_sec(25)
            # 本副本没看到过持有实例消失（它在本副本启动之前就没了），但现任已连续在册 25 秒：不用再等一个屏障
            assert (await _enter(h, 1, on_10, session=2, generation=2)).error_code == ERR_OK
            # etcd 里现任的登记不是镜像里那一次：这条证据不作数，从此刻重新起算
            h.registry._revisions["uuid-10"] += 1
            assert (await _enter(h, 2, on_10, session=2, generation=2)).error_code == ERR_SCENE_REENTRY_BARRIER
            assert h.registry.resync_requests == 1
            h.clock.advance_sec(20)
            assert (await _enter(h, 2, on_10, session=2, generation=2)).error_code == ERR_OK

    asyncio.run(exercise())


def test_world_channels_stay_on_an_owner_that_etcd_still_shows():
    async def exercise():
        cfg = SceneManagerConfig(zone_id=1, gate_token_secret=b"S" * 32, world_conf_ids=(1, 2, 3, 4))
        async with Harness(cfg=cfg) as h:
            await _open_world(h)
            channels = [int((await h.control.get_world_channels(1, conf))[0]) for conf in (1, 2, 3, 4)]
            for scene_id in channels:
                h.control.strings[keys.scene_node_key(1, scene_id)] = b"10"
            await _kill_node_10(h)
            h.clock.advance_sec(25)
            h.registry.etcd_only = [RegistryEntry("10", "uuid-10", 900)]
            h.scene_nodes.created.clear()
            h.registry.etcd_reads = 0
            await h.service.init_world_scenes(1)
            assert h.scene_nodes.created == [] and h.registry.etcd_reads == 1  # 一个节点一轮只问一次
            assert {await h.control.get_scene_node(1, scene_id) for scene_id in channels} == {"10"}

            h.registry.etcd_only = []
            await h.service.init_world_scenes(1)
            assert {await h.control.get_scene_node(1, scene_id) for scene_id in channels} == {"11"}

    asyncio.run(exercise())


def test_dead_node_cleanup_rereads_etcd_before_destroying_instances():
    async def exercise():
        async with Harness() as h:
            await _open_world(h)
            await _kill_node_10(h)
            h.clock.advance_sec(25)
            sweeper = DeadNodeSweeper(h.service)
            h.registry.etcd_error = ConnectionError("etcd unreachable")
            assert await sweeper.sweep_once() == 0
            assert (await h.control.list_dead_node_reconcile_tasks(1))[0]
            # 判死的那一代已按原实例登记回来、本副本镜像还没看到：撤掉任务，不拆它名下的副本
            h.registry.etcd_error, h.registry.etcd_only = None, [RegistryEntry("10", "uuid-10", 900)]
            assert await sweeper.sweep_once() == 1
            assert (await h.control.list_dead_node_reconcile_tasks(1))[0] == []
            assert await h.control.get_node_death_at(1, "10") is None

    asyncio.run(exercise())


def test_leave_scene_tells_the_caller_when_to_retry():
    async def exercise():
        async with Harness() as h:
            on_10, _ = await _open_world(h)
            h.data.register_player(1)
            assert (await _enter(h, 1, on_10)).error_code == ERR_OK
            h.players.set_handoff_fence(1, handoff_fence((await h.read_location(1)).owner_epoch, "uuid-10"))

            first = await _leave_error(h, 1, on_10)
            assert first.code() == grpc.StatusCode.FAILED_PRECONDITION
            assert first.details().startswith("holder_release_pending")
            assert retry_delay_sec(first) == 2.0
            h.clock.advance_sec(9)
            assert retry_delay_sec(await _leave_error(h, 1, on_10)) == 9.0  # 已等多久就再等多久
            h.clock.advance_sec(90)
            assert retry_delay_sec(await _leave_error(h, 1, on_10)) == 30.0
            # 节点没了、只差屏障：屏障何时结束是确定的，按剩余时间给，不按翻倍退避错过它
            await _kill_node_10(h)
            h.clock.advance_sec(7)
            assert retry_delay_sec(await _leave_error(h, 1, on_10)) == 13.0
            h.clock.advance_sec(13)
            await h.leave_scene(player_id=1, scene_id=on_10, session_id=1, login_generation=1, zone_id=1)
            assert await h.read_location(1) is None

    asyncio.run(exercise())


def test_leave_scene_cleans_roles_that_can_no_longer_enter():
    async def exercise():
        async with Harness() as h:
            on_10, _ = await _open_world(h)
            for player_id in (1, 2):
                h.data.register_player(player_id)
                assert (await _enter(h, player_id, on_10)).error_code == ERR_OK
                epoch = (await h.read_location(player_id)).owner_epoch
                h.players.set_handoff_marker(player_id, f"{epoch}:1")
            h.data.roles[1] = AccountRoleInfo(player_id=1, account="acc-1", owner_revision=1, trade_listing_id=9)  # 挂牌出售
            del h.data.roles[2]  # 已从目录移除
            with pytest.raises(grpc.aio.AioRpcError) as listed:
                await _enter(h, 1, on_10, session=2, generation=2)
            assert listed.value.code() == grpc.StatusCode.FAILED_PRECONDITION
            with pytest.raises(grpc.aio.AioRpcError) as missing:
                await _enter(h, 2, on_10, session=2, generation=2)
            assert missing.value.code() == grpc.StatusCode.NOT_FOUND
            for player_id in (1, 2):
                await h.leave_scene(player_id=player_id, scene_id=on_10, session_id=1, login_generation=1, zone_id=1)
                assert await h.read_location(player_id) is None

    asyncio.run(exercise())


def test_a_login_blocked_by_an_unreleased_holder_asks_it_to_release():
    async def exercise():
        async with Harness() as h:
            on_10, on_11 = await _open_world(h)
            h.data.register_player(1)
            assert (await _enter(h, 1, on_10)).error_code == ERR_OK
            epoch = (await h.read_location(1)).owner_epoch
            h.players.set_handoff_fence(1, handoff_fence(epoch, "uuid-10"))

            # scene 自发的换图带关联号：持有者就是发起方，不能请它把玩家踢下线
            assert (await _enter(h, 1, on_11, session=2, generation=2, correlation_id=7)).error_code == ERR_HANDOFF_PENDING
            # 同一次登录重进：只等不请
            assert (await _enter(h, 1, on_11)).error_code == ERR_HANDOFF_PENDING
            assert h.scene_nodes.releases == []

            refused = await _enter(h, 1, on_11, session=2, generation=2)
            assert refused.error_code == ERR_HANDOFF_PENDING and refused.rejected_before_placement_or_route
            (release,) = h.scene_nodes.releases
            assert (release.node_id, release.expected_owner_epoch, release.session_ended) == ("10", epoch, True)
            assert (release.covered_session_id, release.covered_login_generation) == (2, 2)
            # 持有节点落盘写出标记之后，下一次重登放行
            h.players.set_handoff_marker(1, f"{epoch}:1")
            assert (await _enter(h, 1, on_11, session=2, generation=2)).error_code == ERR_OK
            for verdict in ("not_login", "identity_not_newer", "delivered"):
                assert h.service.metrics.value("enter_holder_release_total", verdict=verdict) == 1
            assert 'scene_manager_enter_holder_release_total{verdict="delivered"} 1\n' in render()

    asyncio.run(exercise())


def test_releasing_the_previous_node_after_a_handoff_is_retried(monkeypatch):
    monkeypatch.setattr("xuanming.scene_manager.service._RELEASE_PLAYER_BACKOFFS_SEC", (0.0, 0.01, 0.01))

    async def exercise():
        async with Harness() as h:
            on_10, on_11 = await _open_world(h)
            h.data.register_player(1)
            assert (await _enter(h, 1, on_10)).error_code == ERR_OK
            epoch = (await h.read_location(1)).owner_epoch
            h.players.set_handoff_marker(1, f"{epoch}:1")
            attempts, release = [], h.scene_nodes.release_player

            async def flaky(*args, **fields):
                attempts.append(fields["expected_owner_epoch"])
                if len(attempts) < 3:
                    raise ConnectionError("node busy")
                await release(*args, **fields)

            h.scene_nodes.release_player = flaky
            assert (await _enter(h, 1, on_11)).error_code == ERR_OK
            await h.service.drain_background_tasks()
            assert attempts == [epoch] * 3 and len(h.scene_nodes.releases) == 1

    asyncio.run(exercise())


def test_a_holder_that_never_registered_is_fenced_off_after_the_grace():
    async def exercise():
        async with Harness() as h:
            on_10, on_11 = await _open_world(h)
            for player_id in (1, 2):
                h.data.register_player(player_id)
                assert (await _enter(h, player_id, on_10)).error_code == ERR_OK
            epoch = (await h.read_location(1)).owner_epoch
            members = keys.instance_members_key(1, on_10)
            assert "1" in h.control.sets[members]

            await _leave_error(h, 1, on_10)
            h.clock.advance_sec(119)
            await _leave_error(h, 1, on_10)  # 宽限没过
            assert h.data.store_releases == []
            # 在当前代登记过的持有者永远不撤销，等多久都一样
            h.players.set_handoff_fence(1, handoff_fence(epoch, "uuid-10"))
            h.clock.advance_sec(600)
            await _leave_error(h, 1, on_10)
            # 原件属于更早的代次：没有任何进程以当前代持有他，先围存档写权行、再推进代次、删 location
            h.players.set_handoff_fence(1, handoff_fence(epoch - 1, "uuid-older"))
            await h.leave_scene(player_id=1, scene_id=on_10, session_id=1, login_generation=1, zone_id=1)
            assert await h.read_location(1) is None
            assert await h.players.get_owner_epoch(1) == epoch + 1
            assert h.data.store_releases == [(1, epoch - 1, None)]
            assert "1" not in h.control.sets.get(members, set())

            # 登录一侧同样检查；撤销之后照回 18，但不能再声明「什么都没写过」，下一次重登正常落点
            assert (await _enter(h, 2, on_11, session=2, generation=2)).error_code == ERR_HANDOFF_PENDING
            h.clock.advance_sec(121)
            revoked = await _enter(h, 2, on_11, session=2, generation=2)
            assert revoked.error_code == ERR_HANDOFF_PENDING and not revoked.rejected_before_placement_or_route
            assert await h.read_location(2) is None
            assert (await _enter(h, 2, on_11, session=2, generation=2)).error_code == ERR_OK

    asyncio.run(exercise())


# ── EnterScene 的应答声明、去重占位与代次铸造 ─────────────────────────────────

def test_enter_scene_declares_rejections_made_before_any_write_or_push():
    async def exercise():
        async with Harness() as h:
            on_10, on_11 = await _open_world(h)
            h.data.register_player(1)
            bad_gate = await _enter(h, 1, on_10, gate_id="not-a-number")
            assert bad_gate.error_code == ERR_INVALID_GATE_ID and bad_gate.rejected_before_placement_or_route

            # 落点脚本回「什么都没改」：确定一个字节都没写
            h.players.on_before_mint = lambda pid: h.players._set(keys.owner_epoch_key(pid), b"77")
            conflict = await _enter(h, 1, on_10)
            assert conflict.error_code == ERR_OWNER_EPOCH_CONFLICT and conflict.rejected_before_placement_or_route
            h.players.on_before_mint = None
            h.players._del(keys.owner_epoch_key(1))

            # 写过又回滚、只推了路由：都不能声明
            h.publisher.fail_next = RuntimeError("broker down")
            rolled_back = await _enter(h, 1, on_10)
            assert rolled_back.error_code == ERR_KAFKA_ROUTE and not rolled_back.rejected_before_placement_or_route
            entered = await _enter(h, 1, on_10, request_id="r-1")
            assert entered.error_code == ERR_OK and not entered.rejected_before_placement_or_route
            assert not (await _enter(h, 1, on_10, request_id="r-1")).rejected_before_placement_or_route  # 去重重放
            h.publisher.fail_next = RuntimeError("broker down")
            routed_only = await _enter(h, 1, on_10)
            assert routed_only.error_code == ERR_KAFKA_ROUTE and not routed_only.rejected_before_placement_or_route

    asyncio.run(exercise())


def test_enter_dedupe_placeholder_of_unknown_outcome_does_not_block_the_retry():
    async def exercise():
        async with Harness() as h:
            on_10, _ = await _open_world(h)
            h.data.register_player(1)
            write = h.players.setnx_enter_dedupe

            async def reply_lost(*args):
                h.players.setnx_enter_dedupe = write
                await write(*args)
                raise ConnectionError("reply lost")

            h.players.setnx_enter_dedupe = reply_lost
            lost = await _enter(h, 1, on_10, request_id="r-1")
            assert lost.error_code == ERR_REDIS and lost.rejected_before_placement_or_route
            assert (await _enter(h, 1, on_10, request_id="r-1")).error_code == ERR_OK

    asyncio.run(exercise())


def test_minting_jumps_above_the_epoch_a_refused_claim_reported():
    assert mint_target_epoch(5, 1_000) == 1_000
    assert mint_target_epoch(5, 1_000, 2_000) == 2_001
    assert mint_target_epoch(3_000, 1_000, 2_000) == 3_001
    with pytest.raises(ValueError):
        mint_target_epoch(0, 1_000, keys.MAX_MINTED_OWNER_EPOCH)

    async def exercise():
        async with Harness() as h:
            on_10, _ = await _open_world(h)
            assert keys.owner_epoch_store_observed_key(1) == "player:{1}:owner_epoch_store_observed"
            ahead = h.clock.now_ms + 5_000_000
            for player_id, observed, expected in ((1, str(ahead).encode(), ahead + 1), (2, b"broken", h.clock.now_ms)):
                h.data.register_player(player_id)
                h.players._set(keys.owner_epoch_store_observed_key(player_id), observed)
                assert (await _enter(h, player_id, on_10)).error_code == ERR_OK
                assert (await h.read_location(player_id)).owner_epoch == expected
            assert h.service.metrics.value("owner_epoch_mint_store_ahead_total") == 1

    asyncio.run(exercise())


def test_unqualified_revoke_grace_is_validated():
    assert SceneManagerConfig().effective_unqualified_holder_revoke_grace_sec() == 120
    for bad in (1, 85, 601, -1):
        with pytest.raises(ValueError):
            SceneManagerConfig(unqualified_holder_revoke_grace_sec=bad).validate()
    SceneManagerConfig(unqualified_holder_revoke_grace_sec=86).validate()
