"""scene_manager 的后台维护：成员集合对账、孤儿频道清理、死节点频道自愈、频道迁移与扩缩容、节点号持有者、注册表快照闸门。"""

from __future__ import annotations

import asyncio

import pytest

from tests.test_scene_manager import FakeClock, FakeSceneNodes, Harness
from xuanming.cluster import EtcdDirectory
from xuanming.protocol import Protocol
from xuanming.scene_manager import SceneManagerConfig, keys, lua
from xuanming.scene_manager.config import SCENE_NODE_TYPE
from xuanming.scene_manager.errors import (
    ERR_NO_AVAILABLE_NODE,
    ERR_OK,
    ERR_SCENE_REENTRY_BARRIER,
    SCENE_NODE_TYPE_INSTANCE,
    SCENE_TYPE_INSTANCE,
)
from xuanming.scene_manager.member_reconcile import STALE_GRACE_MS, SceneMemberReconciler
from xuanming.scene_manager.node_holder import publish_node_holders
from xuanming.scene_manager.registry_recheck import NODE_VIEW_HOLD_SEC, RegistryEntry
from xuanming.scene_manager.service import EtcdNodeRegistry, assign_node_by_hash
from xuanming.scene_manager.store import RedisPlayerPlacementStore, RedisSceneControlStore, WorldChannelCandidate
from xuanming.scene_manager.world_channels import WorldChannelKeeper


class RecordingSceneNodes(FakeSceneNodes):
    """另记下每次建、拆带的放置代次。"""

    def __init__(self) -> None:
        super().__init__()
        self.placements: list[tuple[str, str, int, int]] = []
        self.create_attempts = 0
        self.on_create = None

    async def create_scene(self, zone_id, node_id, *, scene_id, placement_generation=0, **fields):
        self.create_attempts += 1
        await super().create_scene(zone_id, node_id, scene_id=scene_id, placement_generation=placement_generation, **fields)
        self.placements.append(("create", node_id, scene_id, placement_generation))
        if self.on_create is not None:
            await self.on_create()

    async def destroy_scene(self, zone_id, node_id, *, scene_id, placement_generation=0):
        await super().destroy_scene(zone_id, node_id, scene_id=scene_id, placement_generation=placement_generation)
        self.placements.append(("destroy", node_id, scene_id, placement_generation))


def _config(**fields) -> SceneManagerConfig:
    return SceneManagerConfig(**{"zone_id": 1, "gate_token_secret": b"S" * 32, "world_conf_ids": (1,), **fields})


async def _world(h: Harness, *node_ids: int, **node_fields) -> WorldChannelKeeper:
    """几个在册的大世界节点，外加一个维护器；节点上的建、拆带代次记下来。"""
    h.service.scene_nodes = h.scene_nodes = RecordingSceneNodes()
    for node_id in node_ids:
        h.registry.add_scene_node(zone_id=1, node_id=node_id, node_uuid=f"uuid-{node_id}", **node_fields)
    await h.service.sync_nodes_to_control_store(1)
    return WorldChannelKeeper(h.service)


async def _channel(h: Harness, scene_id: int, node_id: int, *players: int, conf_id: int = 1) -> int:
    """在 node_id 上登记一条频道并放进几名玩家。"""
    await h.control.get_or_seed_desired_world_channels(1, conf_id, 99)
    outcome = await h.control.register_world_channel(
        zone_id=1, scene_id=scene_id, node_id=str(node_id), conf_id=conf_id, desired_channels=99)
    assert outcome.value == "registered"
    for player_id in players:
        await h.control.add_scene_member(1, scene_id, str(node_id), player_id)
    return scene_id


def _place(h: Harness, player_id: int, scene_id: int, node_id: str) -> None:
    location = h.protocol.message("storage.PlayerLocation", scene_id=scene_id, node_id=node_id, zone_id=1, owner_epoch=5)
    h.players._set(keys.location_key(player_id), location.SerializeToString())


def _hosted_by(node_ids, wanted: int, start: int = 1) -> int:
    """从 start 起第一个哈希落在 wanted 上的场景号。"""
    nodes = sorted(str(node_id) for node_id in node_ids)
    return next(n for n in range(start, start + 1000) if assign_node_by_hash(n, nodes) == str(wanted))


# ── 成员集合对账 ──────────────────────────────────────────────────────────────

def test_members_whose_location_points_elsewhere_are_removed_after_a_grace_period():
    async def exercise():
        async with Harness(cfg=_config()) as h:
            await _world(h, 10)
            scene = await _channel(h, 500, 10, 1, 2, 3)
            members, on_node = keys.instance_members_key(1, scene), keys.node_members_key(1, "10")
            _place(h, 1, scene, "10")  # 1 真在这里；2 早就去了别的场景；3 没有位置记录（在途预占也长这样）
            _place(h, 2, 777, "11")
            h.control.sets[members].add("garbage")
            reconciler = SceneMemberReconciler(h.service)

            await reconciler.run_round()
            assert h.control.sets[members] == {"1", "2", "3"} == h.control.sets[on_node]  # 不是玩家号的当场摘，其余先等宽限

            h.clock.now_ms += STALE_GRACE_MS // 2
            _place(h, 3, scene, "10")  # 3 落点了，之前的嫌疑作废
            await reconciler.run_round()
            h.clock.now_ms += STALE_GRACE_MS // 2
            await reconciler.run_round()
            assert h.control.sets[members] == {"1", "3"} == h.control.sets[on_node]
            removed = h.service.metrics.value("scene_member_reconcile_members_total", outcome="removed")
            assert removed == 2 and h.service.metrics.value("scene_member_reconcile_passes_total") == 3

            # 读不到位置记录就不知道是不是残留，一个都不动。
            async def unreadable(_players):
                raise ConnectionError("player redis down")

            h.players._del(keys.location_key(1))
            await reconciler.run_round()
            h.clock.now_ms += STALE_GRACE_MS
            h.players.read_locations = unreadable
            await reconciler.run_round()
            assert h.control.sets[members] == {"1", "3"}

    asyncio.run(exercise())


def test_member_reconcile_works_within_its_budget_and_forgets_when_it_stops_leading():
    async def exercise():
        async with Harness(cfg=_config(member_reconcile_members_per_round=1, member_reconcile_scans_per_round=3)) as h:
            await _world(h, 10)
            for scene in (500, 501, 502):
                await _channel(h, scene, 10, scene)
            reconciler = SceneMemberReconciler(h.service)
            seen = []
            read = h.players.read_locations

            async def recorded(players):
                seen.append(sorted(players))
                return await read(players)

            h.players.read_locations = recorded
            for _ in range(4):
                await reconciler.run_round()  # 每轮一批，下一轮接着上一轮的位置走
            assert seen == [[500, 501, 502], [500], [501], [502]]
            assert len(reconciler._suspects) == 6

            leading = h.service.is_leader
            h.service.is_leader = lambda: False
            await reconciler.run_round()
            assert not reconciler._suspects and len(seen) == 4
            h.service.is_leader = leading
            await reconciler.run_round()
            assert seen[4] == [500, 501, 502]  # 重新当选从头走，宽限也重新计

    asyncio.run(exercise())


# ── 孤儿频道清理 ──────────────────────────────────────────────────────────────

def test_channels_of_a_map_dropped_from_the_world_table_are_torn_down_as_a_group():
    async def exercise():
        async with Harness(cfg=_config(reentry_barrier_sec=20)) as h:
            keeper = await _world(h, 10, 11)
            kept = await _channel(h, 400, 10)
            gone = [await _channel(h, 500, 10, 1, conf_id=9), await _channel(h, 501, 11, conf_id=9)]
            draining = await _channel(h, 502, 11, conf_id=9)
            h.control.mark_channel_draining(1, 9, draining)
            await h.control.allocate_world_channel_line_numbers(1, 9, gone)
            await h.control.set_world_channel_directory(1, 9, b"directory", 60)
            h.control._set_str(keys.scene_placement_gen_key(1, 500), "7")

            # 有一个属主刚判死：整组都不动，一个键都不改
            h.registry.remove_scene_node(1, 11)
            await h.service.sync_nodes_to_control_store(1)
            assert await keeper.cleanup_orphans() == 0
            assert await h.control.get_world_channels(1, 9) == ["500", "501"] and h.scene_nodes.placements == []

            # 有一条此刻拆不动（别人正在拆，或属主刚变）：其余照拆，但索引要留着，下一轮才找得到剩下的
            h.clock.advance_sec(21)
            busy = keys.scene_teardown_job_key(1, 501)
            h.control.hashes[busy] = {"token": b"someone-else"}
            assert await keeper.cleanup_orphans() == 0
            assert await h.control.get_world_channels(1, 9) == ["501"] and "9" in await h.control.list_desired_world_confs(1)
            del h.control.hashes[busy]
            assert await keeper.cleanup_orphans() == 1
            # 活属主上的实体要拆，死属主的跟着进程没了
            assert h.scene_nodes.destroyed == [(1, "10", 500)]
            left = {key for store in (h.control.strings, h.control.sets, h.control.hashes) for key in store
                    if ":9" in key or any(f":{scene}:" in key for scene in (*gone, draining))}
            assert not {key for key in left if "registration" not in key}
            assert await h.control.list_desired_world_confs(1) == ["1"] and await h.control.get_scene_node(1, kept) == "10"
            assert await h.control.list_due_teardown_jobs(1, 2**62, 10) == []
            assert h.control._get_str(keys.node_scene_count_key(1, "10")) == "1"
            assert await keeper.cleanup_orphans() == 0

            # 表是空的多半是没读到，不能当成所有地图都下架了
            h.service._world_conf_ids = ()
            assert await keeper.cleanup_orphans() == 0 and await h.control.get_world_channels(1, 1) == ["400"]

    asyncio.run(exercise())


# ── 指定场景的死节点自愈 ──────────────────────────────────────────────────────

async def _enter(h: Harness, player_id: int, scene_id: int, conf_id: int = 0):
    h.data.register_player(player_id)
    return await h.enter_scene(
        player_id=player_id, scene_id=scene_id, scene_conf_id=conf_id, session_id=player_id, login_generation=1,
        gate_id="4", gate_instance_id="g-4", gate_zone_id=1, zone_id=1, owner_revision=1)


def test_an_explicitly_requested_channel_is_rebuilt_off_its_dead_node_once():
    async def exercise():
        async with Harness(cfg=_config(reentry_barrier_sec=20)) as h:
            await _world(h, 10, 11)
            channel = await _channel(h, 500, 10)
            instance = await h.create_scene(scene_conf_id=1, scene_type=SCENE_TYPE_INSTANCE, zone_id=1)
            h.registry.remove_scene_node(1, 10)
            h.registry.add_scene_node(zone_id=1, node_id=12, node_uuid="uuid-12", scene_node_type=SCENE_NODE_TYPE_INSTANCE)
            await h.service.sync_nodes_to_control_store(1)
            h.scene_nodes.placements.clear()

            assert (await _enter(h, 1, channel, 1)).error_code == ERR_SCENE_REENTRY_BARRIER
            # 没带地图、地图对不上：不是「等一会儿就能进」，直接拒，免得拿一张对不上的地图把频道重建成别的
            assert (await _enter(h, 2, channel)).error_code == ERR_NO_AVAILABLE_NODE
            assert (await _enter(h, 3, channel, 2)).error_code == ERR_NO_AVAILABLE_NODE
            h.clock.advance_sec(21)

            # etcd 里它还在册，或读不到 etcd：归属一个字节不动
            h.registry.etcd_only = [RegistryEntry("10", "uuid-10", 900)]
            assert (await _enter(h, 4, channel, 1)).error_code == ERR_NO_AVAILABLE_NODE
            h.registry.etcd_only, h.registry.etcd_error = [], ConnectionError("etcd down")
            assert (await _enter(h, 5, channel, 1)).error_code == ERR_NO_AVAILABLE_NODE
            assert await h.control.get_scene_node(1, channel) == "10" and h.scene_nodes.placements == []
            h.registry.etcd_error = None

            # 一群玩家同时重连：只搬一次，只建一份实体
            async def settle():
                await asyncio.sleep(0.05)

            h.scene_nodes.on_create = settle
            replies = await asyncio.gather(*(_enter(h, player, channel, 1) for player in range(10, 16)))
            assert {reply.error_code for reply in replies} == {ERR_OK}
            assert {(await h.read_location(player)).node_id for player in range(10, 16)} == {"11"}
            assert h.scene_nodes.placements == [("create", "11", channel, 1)] and not h.service._channel_moves
            assert await h.control.get_node_scenes(1, "11") == [str(channel)]
            assert await h.control.get_scene_placement_gen(1, channel) == 1

            # 副本的状态随死节点没了，不在别处重建空壳
            if instance.node_id == "10":
                assert (await _enter(h, 20, instance.scene_id, 1)).error_code == ERR_NO_AVAILABLE_NODE

    asyncio.run(exercise())


def test_a_lost_channel_move_reclaims_only_its_own_entity():
    async def exercise():
        async with Harness(cfg=_config()) as h:
            await _world(h, 10, 11, 12)
            channel = await _channel(h, 500, 10)

            async def another_writer_moves_it(target: str) -> None:
                h.scene_nodes.on_create = None
                assert await h.service.move_world_channel(1, 1, channel, "10", target) == target

            # 别的写者抢先搬到了 12：自己在 11 上预建的那份按自己的代次拆掉，不碰 12 上的
            h.scene_nodes.on_create = lambda: another_writer_moves_it("12")
            assert await h.service.move_world_channel(1, 1, channel, "10", "11") == "12"
            assert h.scene_nodes.placements == [
                ("create", "11", channel, 1), ("create", "12", channel, 2), ("destroy", "10", channel, 2),
                ("destroy", "11", channel, 1)]
            assert await h.control.get_scene_placement_gen(1, channel) == 2

            # 恰好派到同一个节点：那份实体就是现任属主的，不能拆
            h.control.strings[keys.scene_node_key(1, channel)] = b"10"
            h.scene_nodes.placements.clear()
            h.scene_nodes.on_create = lambda: another_writer_moves_it("11")
            assert await h.service.move_world_channel(1, 1, channel, "10", "11") == "11"
            assert ("destroy", "11", channel, 3) not in h.scene_nodes.placements

            # 频道在这期间被缩容摘走：不改派，也不把已经不在役的频道复活
            h.control.mark_channel_draining(1, 1, channel)
            assert await h.service.move_world_channel(1, 1, channel, "11", "12") == "11"
            # 建实体失败：归属没动
            h.scene_nodes.fail_create_nodes = {"12"}
            with pytest.raises(RuntimeError):
                await h.service.move_world_channel(1, 1, channel, "11", "12")
            assert await h.control.get_scene_node(1, channel) == "11"

    asyncio.run(exercise())


# ── 频道迁移 ──────────────────────────────────────────────────────────────────

def test_rebalance_moves_empty_channels_home_and_leaves_occupied_ones():
    async def exercise():
        async with Harness(cfg=_config(max_rebalance_migrations_per_round=1)) as h:
            keeper = await _world(h, 10, 11)
            first = _hosted_by((10, 11), 11)
            second = _hosted_by((10, 11), 11, first + 1)
            busy = _hosted_by((10, 11), 11, second + 1)
            home = _hosted_by((10, 11), 10)
            for scene, players in ((first, ()), (second, ()), (busy, (1,)), (home, ())):
                await _channel(h, scene, 10, *players)
            mirror = await h.create_scene(
                scene_conf_id=1, scene_type=SCENE_TYPE_INSTANCE, zone_id=1, source_scene_id=first, mirror_config_id=7)
            assert mirror.node_id == "10"

            # 目标连不上：这一轮只试一次，不让每条频道各等一次超时
            h.scene_nodes.fail_create_nodes, attempts = {"11"}, h.scene_nodes.create_attempts
            await keeper.rebalance()
            assert h.scene_nodes.create_attempts == attempts + 1
            h.scene_nodes.fail_create_nodes = set()

            await keeper.rebalance()
            moved = {scene: await h.control.get_scene_node(1, scene) for scene in (first, second, busy, home)}
            assert sorted(moved.values()) == ["10", "10", "10", "11"] and moved[busy] == moved[home] == "10"  # 每轮只迁一条
            await keeper.rebalance()
            await keeper.rebalance()
            assert [await h.control.get_scene_node(1, scene) for scene in (first, second, busy, home)] == ["11", "11", "10", "10"]
            # 老节点上的那份按这次的代次拆掉；留在老节点上的镜像一起拆
            generation = await h.control.get_scene_placement_gen(1, first)
            assert generation and ("destroy", "10", first, generation) in h.scene_nodes.placements
            assert not await h.control.scene_node_exists(1, mirror.scene_id)
            assert await h.control.get_scene_mirrors(1, first) == []
            count = h.service.metrics.value
            assert count("rebalance_migrations_total", zone_id=1, reason="better_home", outcome="migrated") == 2

    asyncio.run(exercise())


def test_channels_leave_dead_nodes_only_when_etcd_agrees_and_draining_nodes_right_away():
    async def exercise():
        async with Harness(cfg=_config(reentry_barrier_sec=20, max_rebalance_migrations_per_round=0)) as h:
            keeper = await _world(h, 10, 11)
            await _world(h, 12, draining=True)
            keeper = WorldChannelKeeper(h.service)
            occupied = await _channel(h, 500, 12, 1, 2)
            on_10 = await _channel(h, 501, 10)
            # 计划下线的节点：有人也迁，不占名额（每轮 0 条也照迁）；老节点收到带代次的拆除，由它把住户疏散过来
            await keeper.rebalance(draining_only=True)
            assert await h.control.get_scene_node(1, occupied) in ("10", "11")
            assert ("destroy", "12", occupied, 1) in h.scene_nodes.placements
            assert h.service.metrics.value(
                "rebalance_migrations_total", zone_id=1, reason="node_draining", outcome="migrated") == 1

            object.__setattr__(h.service.config, "max_rebalance_migrations_per_round", 10)
            h.registry.remove_scene_node(1, 10)
            await h.service.sync_nodes_to_control_store(1)
            await keeper.rebalance()
            assert await h.control.get_scene_node(1, on_10) == "10"  # 屏障没过，连计划都不进
            h.clock.advance_sec(21)
            h.registry.etcd_only = [RegistryEntry("10", "uuid-10", 900)]
            await keeper.rebalance()
            assert await h.control.get_scene_node(1, on_10) == "10"
            withheld = h.service.metrics.value("rebalance_migrations_total", zone_id=1, reason="node_gone", outcome="withheld")
            assert withheld >= 1
            h.registry.etcd_only = []
            await keeper.rebalance()
            assert await h.control.get_scene_node(1, on_10) == "11"

    asyncio.run(exercise())


# ── 按人数扩缩容 ──────────────────────────────────────────────────────────────

def _autoscale(**fields) -> SceneManagerConfig:
    return _config(**{
        "world_autoscale_enabled": True, "world_autoscale_scale_out_players": 6, "world_autoscale_scale_in_players": 2,
        "world_autoscale_max_channels": 3, "world_channel_soft_fill": 4, "world_autoscale_cooldown_sec": 120, **fields})


def test_a_map_scales_out_only_when_every_channel_is_full():
    async def exercise():
        async with Harness(cfg=_autoscale()) as h:
            keeper = await _world(h, 10)
            await h.control.get_or_seed_desired_world_channels(1, 1, 2)
            for scene, players in ((500, range(1, 8)), (501, range(20, 24))):
                await h.control.register_world_channel(zone_id=1, scene_id=scene, node_id="10", conf_id=1, desired_channels=2)
                for player in players:
                    await h.control.add_scene_member(1, scene, "10", player)
            await keeper.autoscale()
            assert len(await h.control.get_world_channels(1, 1)) == 2  # 只有一条到线

            for player in range(24, 27):
                await h.control.add_scene_member(1, 501, "10", player)
            await keeper.autoscale()
            assert len(await h.control.get_world_channels(1, 1)) == 3
            for scene in await h.control.get_world_channels(1, 1):
                for player in range(100, 110):
                    await h.control.add_scene_member(1, int(scene), "10", player)
            await keeper.autoscale()
            assert await h.control.in_world_scale_cooldown(1, 1) and h.service.metrics.value(
                "world_autoscale_total", zone_id=1, action="scale_out", outcome="max_reached") == 0
            h.clock.advance_sec(121)
            await keeper.autoscale()
            assert len(await h.control.get_world_channels(1, 1)) == 3
            assert h.service.metrics.value("world_autoscale_total", zone_id=1, action="scale_out", outcome="max_reached") == 1

            # 重叠的领导者都读到了旧的期望数：只有一个提交得成
            commit = dict(zone_id=1, conf_id=1, desired=3, new_desired=4, cooldown_sec=120)
            assert [await h.control.commit_world_scale_out(**commit) for _ in range(2)] == [1, 2]
            h.clock.advance_sec(121)
            assert await h.control.commit_world_scale_out(**commit) == 3

    asyncio.run(exercise())


def test_a_quiet_channel_is_drained_then_removed():
    async def exercise():
        async with Harness(cfg=_autoscale(reentry_barrier_sec=20)) as h:
            keeper = await _world(h, 10, 11)
            await _channel(h, 500, 10, 1, 2, 3)
            await _channel(h, 501, 10, 4)
            quiet = await _channel(h, 502, 11, 5)
            await h.create_scene(
                scene_conf_id=1, scene_type=SCENE_TYPE_INSTANCE, zone_id=1, source_scene_id=501, mirror_config_id=7)
            before = await h.control.get_or_seed_desired_world_channels(1, 1, 1)

            await keeper.autoscale()
            # 501 托着镜像，不动它；502 先摘出路由，还有人就只疏散
            assert await h.control.get_world_channels(1, 1) == ["500", "501"]
            assert await h.control.get_world_draining_channels(1, 1) == [str(quiet)]
            assert await h.control.get_or_seed_desired_world_channels(1, 1, 1) == min(before - 1, 3)
            assert h.scene_nodes.destroyed == [(1, "11", quiet)] and await h.control.get_scene_node(1, quiet) == "11"

            await h.control.remove_scene_member_keys(1, quiet, "11", 5)
            await keeper.autoscale()
            assert not await h.control.scene_node_exists(1, quiet) and await h.control.get_world_draining_channels(1, 1) == []
            assert await h.control.get_node_scene_count(1, "11") == 0 and not await h.control.is_scene_draining(1, quiet)
            assert h.service.metrics.value("world_autoscale_total", zone_id=1, action="scale_in", outcome="drained") == 1
            # 剩下的装不下，或者会被推到扩容线：不缩
            h.clock.advance_sec(121)
            object.__setattr__(h.service.config, "world_autoscale_scale_out_players", 3)
            await h.control.delete_scene_mirrors_index(1, 501)
            await keeper.autoscale()
            assert await h.control.get_world_channels(1, 1) == ["500", "501"]

    asyncio.run(exercise())


def test_a_draining_channel_on_a_dead_node_waits_for_the_barrier_and_etcd():
    async def exercise():
        async with Harness(cfg=_autoscale(reentry_barrier_sec=20)) as h:
            keeper = await _world(h, 10, 11)
            await _channel(h, 500, 10)
            quiet = await _channel(h, 502, 11, 5)
            h.control.mark_channel_draining(1, 1, quiet)
            h.registry.remove_scene_node(1, 11)
            await h.service.sync_nodes_to_control_store(1)
            await keeper.autoscale()
            h.clock.advance_sec(21)
            h.registry.etcd_only = [RegistryEntry("11", "uuid-11", 900)]
            await keeper.autoscale()
            assert await h.control.get_scene_node(1, quiet) == "11" and h.scene_nodes.destroyed == []
            h.registry.etcd_only = []
            await keeper.autoscale()
            assert not await h.control.scene_node_exists(1, quiet) and h.scene_nodes.destroyed == []

    asyncio.run(exercise())


def test_autoscale_configuration_leaves_room_between_the_lines():
    for bad in (dict(world_channel_soft_fill=3), dict(world_channel_soft_fill=6), dict(world_autoscale_min_channels=0),
                dict(world_autoscale_max_channels=1, world_autoscale_min_channels=2), dict(world_autoscale_cooldown_sec=0)):
        with pytest.raises(ValueError):
            _autoscale(**bad).validate()
    _autoscale().validate()
    _autoscale(world_channel_soft_fill=0).validate()


# ── 自动选线 ──────────────────────────────────────────────────────────────────

def test_players_are_gathered_on_the_first_line_until_it_reaches_the_soft_cap():
    async def exercise():
        async with Harness(cfg=_config(world_channel_soft_fill=2)) as h:
            await _world(h, 10, 11)
            await _world(h, 12, draining=True)
            third = await _channel(h, 400, 10)
            first, second = await _channel(h, 500, 10), await _channel(h, 501, 11)
            leaving = await _channel(h, 300, 12)
            line_nos = await h.control.allocate_world_channel_line_numbers(1, 1, [first, second])
            assert line_nos == {first: 1, second: 2}

            async def pick(player_id: int) -> int:
                return (await h.service._reserve_world_channel(1, 1, player_id))[0]

            # 先按线号凑满一条再开下一条，没分到线号的排最后；计划下线的节点上的频道不给
            assert [await pick(player) for player in range(1, 7)] == [first, first, second, second, third, third]
            assert await pick(7) == first  # 都到软上限了就取人数最少的，一样少时取靠前的
            assert await h.service._select_best_world_channel(1, 1) == (second, "11")
            # 别无选择时才用下线中节点上的频道；疏散请求一条也不给
            for scene in (first, second, third):
                h.control.mark_channel_draining(1, 1, scene)
            assert await pick(8) == leaving
            assert await h.service._reserve_world_channel(1, 1, 9, create_on_demand=False, exclude_draining=True) is None

    asyncio.run(exercise())


# ── 节点号持有者与注册表快照闸门 ──────────────────────────────────────────────

def test_the_leader_records_who_holds_each_node_id():
    async def exercise():
        async with Harness(cfg=_config()) as h:
            await _world(h, 10)
            holder = keys.node_holder_key(1, "10")
            await publish_node_holders(h.service, h.registry)
            assert h.control._get_str(holder) == "101:uuid-10"
            assert h.control._get_str(keys.etcd_revision_seen_key(1)) == "101"

            # 同号换了新进程：修订号更大，接上；晚到的旧登记盖不回来；节点消失不删
            h.registry.remove_scene_node(1, 10)
            await publish_node_holders(h.service, h.registry)
            assert h.control._get_str(holder) == "101:uuid-10"
            h.registry.add_scene_node(zone_id=1, node_id=10, node_uuid="uuid-new")
            await publish_node_holders(h.service, h.registry)
            await h.control.publish_node_holder(1, "10", "uuid-10", 101)
            assert h.control._get_str(holder) == "102:uuid-new"

            # etcd 从备份恢复，修订号倒退：换一个纪元，旧记录让位给修订号更小的新登记
            h.registry.remove_scene_node(1, 10)
            h.registry._next_revision = 6
            h.registry.add_scene_node(zone_id=1, node_id=10, node_uuid="uuid-restored")
            await publish_node_holders(h.service, h.registry)
            assert h.control._get_str(holder) == "7:uuid-restored" and h.control._get_str(keys.etcd_epoch_key(1)) == "1"
            assert h.control._get_str(keys.etcd_revision_seen_key(1)) == "7"
            assert h.service.metrics.value("etcd_revision_regressions_total") == 1

    asyncio.run(exercise())


def test_a_registry_snapshot_missing_most_nodes_is_not_believed_at_once(monkeypatch):
    async def exercise():
        protocol, now = Protocol(), [1000.0]
        monkeypatch.setattr("xuanming.scene_manager.service.time.monotonic", lambda: now[0])
        directory = EtcdDirectory(protocol, "127.0.0.1:1")
        present = set(range(10, 16))

        async def rpc(_service, _method, **fields):
            infos = [protocol.message("NodeInfo", node_id=n, node_type=SCENE_NODE_TYPE, zone_id=1, node_uuid=f"uuid-{n}")
                     for n in sorted(present)]
            return protocol.message("etcdserverpb.RangeResponse", kvs=[
                {"key": directory._service_key(info), "value": directory._serialized(info), "mod_revision": 5}
                for info in infos])

        directory._rpc = rpc
        try:
            clock = FakeClock()
            registry = EtcdNodeRegistry(directory, own_zone_id=1, clock_ms=clock)
            assert len(await registry.sync_zone()) == 6 and registry.observations.entries[0].mod_revision == 5
            present.clear()
            for _ in range(3):  # 读空：镜像停在原来那份，谁也没有「消失」
                with pytest.raises(RuntimeError, match="held"):
                    await registry.sync_zone()
                now[0] += 10
            assert registry.is_node_registered(1, "10") and not registry.observations.node_gone_at_ms
            present |= {10, 11}  # 正在一个个登记回来：重新计时
            with pytest.raises(RuntimeError, match="held"):
                await registry.sync_zone()
            now[0] += NODE_VIEW_HOLD_SEC
            assert len(await registry.sync_zone()) == 2  # 缺席的人数稳定够久了，当真

            # 刚当选、镜像还是空的：负载集当基线，照样认得出残缺
            fresh = EtcdNodeRegistry(directory, own_zone_id=1, clock_ms=clock)
            with pytest.raises(RuntimeError, match="held"):
                await fresh.sync_zone([str(n) for n in range(10, 16)])
        finally:
            await directory.client.close()

    asyncio.run(exercise())


# ── Redis 侧的键与参数 ────────────────────────────────────────────────────────

def test_redis_stores_pass_what_the_new_scripts_expect():
    async def exercise():
        calls = []

        class Pipeline:
            def __init__(self) -> None:
                self.names = []

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_exc):
                pass

            def get(self, name):
                self.names.append(name)

            async def execute(self):
                return [b"raw" if name == keys.location_key(7) else None for name in self.names]

        class Redis:
            def register_script(self, script):
                async def run(keys, args):
                    calls.append((script, list(keys), list(args)))
                    return {lua.LUA_ATOMIC_DESTROY_INSTANCE_FORCE: [b"claimed", b"10", b"", b"", b""],
                            lua.LUA_RESERVE_BEST_WORLD_CHANNEL: None}.get(script, 1)
                return run

            def pipeline(self, transaction):
                assert transaction is False
                return Pipeline()

        control, players = RedisSceneControlStore(Redis()), RedisPlayerPlacementStore(Redis())
        assert await control.reassign_scene_node(
            zone_id=1, conf_id=3, scene_id=500, old_node_id="10", new_node_id="11", placement_generation=8)
        assert calls[-1] == (lua.LUA_REASSIGN_SCENE_NODE, [
            keys.scene_node_key(1, 500), keys.node_scenes_key(1, "10"), keys.node_scene_count_key(1, "10"),
            keys.node_scenes_key(1, "11"), keys.node_scene_count_key(1, "11"), keys.scene_placement_gen_key(1, 500),
            keys.world_channels_key(1, 3)], ["10", "11", "500", "8"])
        await control.fence_world_channel_reclaim(zone_id=1, conf_id=3, scene_id=500, placement_generation=8)
        assert calls[-1] == (lua.LUA_FENCE_WORLD_CHANNEL_RECLAIM, [
            keys.scene_node_key(1, 500), keys.scene_placement_gen_key(1, 500), keys.world_channels_key(1, 3)], ["8", "500"])

        scale = [keys.world_autoscale_cooldown_key(1, 3), keys.world_desired_channels_key(1)]
        await control.commit_world_scale_out(zone_id=1, conf_id=3, desired=2, new_desired=3, cooldown_sec=120)
        script, script_keys, args = calls[-1]
        assert (script, script_keys, args[:4], len(args)) == (lua.LUA_COMMIT_WORLD_SCALE_OUT, scale, ["3", "2", "3", 120], 5)
        await control.begin_drain_world_channel(
            zone_id=1, conf_id=3, scene_id=500, desired=2, new_desired=1, cooldown_sec=120, drain_ttl_sec=300)
        script, script_keys, args = calls[-1]
        assert script == lua.LUA_BEGIN_DRAIN_WORLD_CHANNEL and args[:4] == ["3", "2", "1", 120] and args[5:] == ["500", 300]
        assert script_keys == [*scale, keys.world_channels_key(1, 3), keys.world_draining_set_key(1, 3), keys.scene_draining_key(1, 500)]

        await control.publish_node_holder(1, "10", "uuid-10", 41)
        assert calls[-1] == (lua.LUA_PUBLISH_NODE_HOLDER, [
            keys.node_holder_key(1, "10"), keys.node_holder_epoch_key(1, "10"), keys.etcd_epoch_key(1)], ["41", "uuid-10", 86400])
        assert await control.start_new_etcd_epoch(1, "90", 7) == 1
        assert calls[-1] == (lua.LUA_START_NEW_ETCD_EPOCH, [
            keys.etcd_revision_seen_key(1), keys.etcd_epoch_key(1)], ["90", "7"])
        await control.raise_etcd_revision_seen(1, 7)
        assert calls[-1] == (lua.LUA_RAISE_ETCD_REVISION_SEEN, [keys.etcd_revision_seen_key(1)], ["7"])

        await control.reserve_best_world_channel([WorldChannelCandidate(500, "10", 1)], 7, 200)
        assert calls[-1][2] == ["10", "7", 200]
        # 拆频道：要摘的两个集合接在属主的键后面，ARGV[8]=0 表示末尾没有收尾任务表
        claim = await control.atomic_destroy_instance_force(
            zone_id=1, scene_id=500, expected_owner="10", kind="world_drain", reason="r", count_owner=False,
            now_unix_sec=9, world_conf_id=3)
        assert claim.claimed
        _, script_keys, args = calls[-1]
        assert script_keys[8:] == [keys.node_scenes_key(1, "10"), keys.node_scene_count_key(1, "10"),
                                   keys.world_channels_key(1, 3), keys.world_draining_set_key(1, 3)]
        assert args[2:8] == [9, "world_drain", "r", "10", "0", "0"]
        assert await players.read_locations([7, 8]) == [b"raw", b""]

    asyncio.run(exercise())
