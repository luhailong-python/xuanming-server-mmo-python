"""备战与守旗阵抓拍的入口检查、离线托管收获简报的开口与封口。"""

import asyncio
import time
from types import SimpleNamespace

import pytest

from xuanming.data import ConfigTables, PlayerRowCodec, SqlitePlayerStore
from xuanming.data.asset_inventory import AssetInventory
from xuanming.nodes.battle import TurnEngine
from xuanming.nodes.battle_tables import battle_table_fingerprint
from xuanming.nodes.scene import SceneNode
from xuanming.nodes.scene_afk_pass import SceneAfkPass
from xuanming.nodes.scene_battle import SceneBattle
from xuanming.nodes.scene_equip_craft import SceneEquipCraft
from xuanming.nodes.scene_pets import ScenePets
from xuanming.nodes.scene_season import SceneSeason
from xuanming.nodes.scene_stats import initialize_base
from xuanming.protocol import Protocol

PLAYER = 1
SESSION = (7 << 17) | 3


@pytest.fixture(scope="module")
def tables():
    return ConfigTables()


def _scene(tmp_path, tables) -> SceneNode:
    p = Protocol()
    scene = SceneNode(p, p.message("NodeInfo", node_id=3, node_uuid="scene", zone_id=1),
                      SqlitePlayerStore(tmp_path / "players.sqlite3"), PlayerRowCodec(p), lambda *_: None)
    scene.create(p.message("CreateSceneRequest", scene_id=1, config_id=1))

    def initialize(data):
        setattr(data.uint32_pb_component, "class", 1)
        data.level_component.level = max(10, data.level_component.level)
        initialize_base(p, tables, data)

    scene.initialize_player = initialize
    scene.battle = SceneBattle(scene, tables)
    return scene


async def _enter(scene, session=SESSION, generation=1):
    await scene.enter(scene.protocol.message(
        "PlayerEnterGameNodeRequest", player_id=PLAYER, session_id=session, scene_id=1,
        owner_revision=1, login_generation=generation,
    ), "gate")
    return scene.locations[PLAYER].players[PLAYER]


def test_prepare_and_garrison_only_blame_players_who_left(tmp_path, tables):
    async def exercise():
        scene = _scene(tmp_path, tables)
        p, battle, battle_id = scene.protocol, scene.battle, 100

        async def prepare(player_id=PLAYER):
            nonlocal battle_id
            battle_id += 1
            reply = await battle.prepare(p.message(
                "PrepareBattleRequest", player_id=player_id, battle_id=battle_id,
                deadline_ms=time.time_ns() // 1_000_000 + 60_000,
            ))
            await battle.cancel(p.message("CancelBattlePrepareRequest", player_id=player_id, battle_id=battle_id))
            assert reply.HasField("snapshot") is not bool(reply.error_message.id)
            return reply

        async def capture(player_id=PLAYER):
            reply = await battle.capture_garrison(p.message("CaptureGarrisonSnapshotRequest", player_id=player_id))
            assert reply.HasField("snapshot") is not bool(reply.error_message.id)
            assert not battle.frozen(player_id)
            return reply

        async def codes():
            return (await prepare()).error_message.id, (await capture()).error_message.id

        try:
            assert (await capture(0)).error_message.id == 1005
            assert await codes() == (1004, 1004)  # 不在本节点

            actor = await _enter(scene)
            holds = scene.connection_holds
            assert await codes() == (0, 0)
            assert not (await prepare()).snapshot.offline_hosted

            sealed, busy, relocating = set(), set(), set()
            scene.travel = SimpleNamespace(
                sealed=sealed.__contains__, busy=busy.__contains__, relocating=relocating.__contains__,
                frozen=lambda player_id: player_id in sealed | relocating, published=lambda _: False,
            )
            sealed.add(PLAYER)
            assert await codes() == (1006, 1006)  # 角色交易已封存
            sealed.clear()
            busy.add(PLAYER)
            assert await codes() == (1006, 0)  # 自己发起的换图在途：备战让路，只读抓拍不受影响
            busy.clear()
            relocating.add(PLAYER)
            assert await codes() == (1004, 1004)  # 服务器在疏散他
            relocating.clear()
            actor.gate_uuid = ""
            assert await codes() == (1003, 1003)  # 会话在哪个 gate 进程上未知
            actor.gate_uuid = "gate"

            assert holds.start(actor)
            actor.disconnect_at = time.monotonic() + 10
            assert await codes() == (1006, 1006)  # 普通断线保留：他自己不在
            hold = holds._get(actor)
            hold.hosting_started, hold.pass_expires_at = True, int(holds.unix_clock()) + 3600
            hosted = await prepare()  # 挂机月卡托管：放不放行由 match 判，这里如实标记
            assert not hosted.error_message.id and hosted.snapshot.offline_hosted
            assert (await capture()).error_message.id == 1006

            holds.forget(actor)
            actor.disconnect_at = float("inf")
            assert await codes() == (1004, 1004)  # 正在离开，但不是他自己要走
            actor.client_gone = True
            assert await codes() == (1006, 1006)
        finally:
            scene.travel = None
            await scene.close()

    asyncio.run(exercise())


def test_garrison_snapshot_keeps_only_the_build_and_changes_nothing(tmp_path, tables):
    async def exercise():
        scene = _scene(tmp_path, tables)
        p = scene.protocol
        try:
            actor = await _enter(scene)
            data = scene.rows.assemble(actor.snapshot)
            medicine = next(row.id for row in tables["Item"].rows() if row.battle_usable)
            data.bag_component.items.add(instance={"item_id": 1, "config_id": medicine, "size": 2})
            data.derived_attributes_component.health = data.derived_attributes_component.mana = 0
            await scene.commit_player_data(actor, data)
            before = actor.snapshot

            snapshot = (await scene.battle.capture_garrison(
                p.message("CaptureGarrisonSnapshotRequest", player_id=PLAYER))).snapshot
            assert snapshot.player_id == PLAYER and snapshot.level == 10 and snapshot.class_id == 1
            assert snapshot.base_attributes.health == snapshot.max_health > 0
            assert snapshot.base_attributes.mana == snapshot.max_mana
            assert snapshot.ai_controlled and snapshot.team_index == 1 and not snapshot.offline_hosted
            assert not snapshot.items and not snapshot.buffs and not snapshot.pet_capture_slots
            assert not snapshot.HasField("routing") and not snapshot.table_fingerprint
            assert actor.snapshot is before and not scene.battle.frozen(PLAYER)

            reply = await scene.battle.prepare(p.message(
                "PrepareBattleRequest", player_id=PLAYER, battle_id=9, deadline_ms=time.time_ns() // 1_000_000 + 60_000,
            ))
            assert reply.error_message.id == 1006  # 真人开野外局时 0 血照旧进不去
            assert battle_table_fingerprint(tables)
        finally:
            await scene.close()

    asyncio.run(exercise())


def test_field_snapshot_carries_worn_equipment_effects_into_the_engine(tmp_path, tables):
    async def exercise():
        scene = _scene(tmp_path, tables)
        p = scene.protocol
        try:
            actor = await _enter(scene)
            assets = AssetInventory(p, tables)
            scene.equip_craft, scene.pets = SceneEquipCraft(scene, tables, assets), ScenePets(scene, tables)
            scene.season = SceneSeason(scene, tables, assets)
            artifact = next(row for row in tables["Item"].rows() if row.equip_profile == 3 and row.artifact_id)
            data = scene.rows.assemble(actor.snapshot)
            data.bag_component.items.add(bag_type=2, instance={
                "item_id": 5, "config_id": artifact.id, "size": 1, "equip": {"fixed_affixes": []}})
            data.bag_component.items[-1].instance.equip.SetInParent()
            data.season_component.SetInParent()
            data.pet_component.SetInParent()
            data.profile_component.appearance_id = "permanent"
            await scene.commit_player_data(actor, data)

            deadline = time.time_ns() // 1_000_000 + 60_000
            reply = await scene.battle.prepare(p.message(
                "PrepareBattleRequest", player_id=PLAYER, battle_id=9, deadline_ms=deadline))
            snapshot = reply.snapshot
            assert not reply.error_message.id and snapshot.appearance_id == "permanent"
            assert [(source.item_id, source.effect_id) for source in snapshot.equipment_effects.artifacts] == [
                (5, artifact.artifact_id)]
            assert snapshot.pet_capture_slots == scene.pets.max_pets

            opponent = p.message("BattlePlayerSnapshot")
            opponent.CopyFrom(snapshot)
            opponent.player_id, opponent.team_index = PLAYER + 1, 1
            engine = TurnEngine(p, p.message("CreateBattleRequest", battle_id=9, players=[snapshot, opponent]),
                                skills={}, items={}, max_rounds=20)
            assert [source.item_id for source in engine.actors[PLAYER].equipment_effects.artifacts] == [5]
        finally:
            scene.pets = None
            await scene.close()

    asyncio.run(exercise())


def test_hosted_recap_opens_with_hosting_and_is_sealed_by_the_next_login(tmp_path, tables):
    async def exercise():
        scene = _scene(tmp_path, tables)
        clock = SimpleNamespace(now=1_000)
        scene.afk_pass = SceneAfkPass(scene, tables, SimpleNamespace(), now_s=lambda: clock.now)

        async def read_pass(_player_id):
            return str(int(scene.connection_holds.unix_clock()) + 3600).encode()

        def recap(player):
            profile = scene.rows.assemble(player.snapshot).uint64_pb_component
            return profile.hosted_recap_started_at, profile.hosted_recap_ended_at, profile.hosted_recap_pending_ack

        async def host(player):
            assert scene.connection_holds.start(player)
            player.disconnect_at = time.monotonic() + 3600
            async with asyncio.timeout(5):
                while recap(player)[0] != clock.now:
                    await asyncio.sleep(.01)

        try:
            actor = await _enter(scene)
            assert recap(actor) == (0, 0, False)
            scene.connection_holds.read_pass = read_pass
            await host(actor)
            assert recap(actor) == (1_000, 0, False)

            clock.now = 1_500
            assert await _enter(scene, SESSION + 1, generation=2) is actor  # 接回保留
            assert recap(actor) == (1_000, 1_500, True)

            # 托管中节点停过：再登录时从库里载入，没有保留可接，照样封口。
            data = scene.rows.assemble(actor.snapshot)
            scene.afk_pass.on_hosting_started(data, 2_000)
            await scene.commit_player_data(actor, data)
            await scene._remove(scene.locations[PLAYER], actor)
            assert recap(actor) == (2_000, 0, False)
            clock.now = 2_600
            actor = await _enter(scene, SESSION + 2, generation=3)
            assert recap(actor) == (2_000, 2_600, True)

            # 月卡到期退出：封口随退出存盘一起落库。
            clock.now = 3_000
            await host(actor)
            clock.now = 3_900
            scene.connection_holds.expired = lambda player, now=None: player is actor
            await scene._maintain(scene.locations[PLAYER], actor)
            assert PLAYER not in scene.locations and actor.snapshot.released
            assert recap(actor) == (3_000, 3_900, True)
        finally:
            await scene.close()

    asyncio.run(exercise())
