"""公平局预设：匹配服成局时冻结谁用哪套，场景只按预设出快照；配表指纹的写法和 Go / C++ 逐字一致。"""

import asyncio
import hashlib
from types import SimpleNamespace

import pytest

from match_store_kit import BACKENDS, PROTOCOL, World
from test_cpp_0f9b_scene_builds_and_enhance import _add_bag_item, _make_scene
from test_direct_battles import match_service
from xuanming.data import ConfigTables
from xuanming.data.asset_inventory import FEATURE_UNAVAILABLE, INVALID
from xuanming.data.ranked_presets import config_fingerprint, ranked_rule
from xuanming.match.errors import ERR_MATCH_RANKED_PRESET_INVALID
from xuanming.match.model import MODE_PVP_CHALLENGE, SKILL_CLONE_GLOBAL_SET, SKILL_CLONE_NONE
from xuanming.match.ranked import fair_ranked_context
from xuanming.nodes.scene_ranked_presets import fill_competitive_snapshot, frozen_preset_ids

TABLES = ConfigTables()
FAIR_DUEL_DUNGEON = 0  # PlayMode 表里切磋只开放默认规则这一个入口


def test_a_fair_fight_ignores_how_strong_the_player_is(tmp_path):
    """同一套预设，满级带宝宝带药的老玩家和光身新人出同一份快照；自己的宝宝只借样子。"""

    async def run():
        now = [1_760_000_000_000]
        protocol, tables, scene, assets, skills, _, _, battle, _ = await _make_scene(tmp_path, level=60, now_ref=now)
        player = scene.locations[1].players[1]

        async def fair_snapshot(battle_id):
            response = await battle.prepare(protocol.message(
                "PrepareBattleRequest", player_id=1, battle_id=battle_id, battle_node_id=1,
                battle_config_id=FAIR_DUEL_DUNGEON, match_mode=MODE_PVP_CHALLENGE,
                deadline_ms=now[0] + 60_000, prepare_deadline_ms=now[0] + 30_000,
                ranked_context=fair_ranked_context(protocol, {1: (102, 202)}, team_size=1, tables=tables),
            ))
            assert not response.error_message.id
            await battle.cancel(protocol.message("CancelBattlePrepareRequest", player_id=1, battle_id=battle_id))
            return response.snapshot

        try:
            data = scene.rows.assemble(player.snapshot)
            potion = next(row.id for row in tables["Item"].rows() if row.battle_usable)
            _add_bag_item(protocol, assets, data, item_id=7001, config_id=potion, size=5)
            data.skill_list.skill_list.add(skill_table_id=10002, rank=9)
            data.pet_component.active_pet_id = 5001
            data.pet_component.pets.add(pet_id=5001, pet_table_id=8, name="阿福", level=60, health=1, mana=1)
            await scene.commit_player_data(player, data)
            veteran = await fair_snapshot(901)

            data = scene.rows.assemble(player.snapshot)
            data.level_component.level = 1
            data.pet_component.active_pet_id = 0
            for owned in (data.bag_component.items, data.skill_list.skill_list, data.pet_component.pets):
                del owned[:]
            await scene.commit_player_data(player, data)
            rookie = await fair_snapshot(902)
        finally:
            await skills.close()
            await battle.close()
            await scene.close()

        assert [(pet.pet_table_id, pet.pet_name) for pet in veteran.pets] == [(8, "阿福")]
        assert [pet.pet_table_id for pet in rookie.pets] == [6]  # 没有自己的宝宝，就是预设那只的样子
        for snapshot in (veteran, rookie):
            assert snapshot.level == ranked_rule(tables).competitive_level and not snapshot.items
            (pet,) = snapshot.pets
            assert (pet.pet_id, pet.competitive_temporary, pet.combat_pet_table_id) == (0, True, 6)
            pet.ClearField("pet_table_id")
            pet.ClearField("pet_name")
        assert veteran == rookie

    asyncio.run(run())


def test_an_unnamed_pet_is_left_for_the_battle_node_to_name():
    """没起过名的宝宝名字留空，战斗端按物种发表令牌；填成配表里的中文名，英文客户端就会看到中文。"""
    data = PROTOCOL.message("player_database", player_id=1)
    data.pet_component.active_pet_id = 5001
    data.pet_component.pets.add(pet_id=5001, pet_table_id=8)
    for has_pet, looks in ((True, 8), (False, 6)):
        if not has_pet:
            data.pet_component.active_pet_id = 0
        snapshot = PROTOCOL.message("BattlePlayerSnapshot", player_id=1)
        assert fill_competitive_snapshot(
            PROTOCOL, TABLES, data, snapshot, 101, 202, pvp_team_size=1, allow_empty_pet=False
        ) == 0
        assert [(pet.pet_table_id, pet.pet_name) for pet in snapshot.pets] == [(looks, "")]


@pytest.mark.parametrize("presets, team_size, allow_empty_pet, expected", [
    ((101, 201), 1, False, 0),
    ((103, 201), 1, False, INVALID),  # 支援预设只在每侧 3 人及以上的对人局提供
    ((101, 203), 1, False, INVALID),
    ((103, 203), 3, False, 0),
    ((103, 203), 0, False, 0),  # 打怪不限人数
    ((201, 101), 1, False, INVALID),  # 人物和宝宝填反了
    ((999, 201), 1, False, INVALID),
    ((101, 0), 1, False, INVALID),
    ((101, 0), 1, True, 0),  # 技能克隆与残局不带宝宝
])
def test_which_presets_a_fight_accepts(presets, team_size, allow_empty_pet, expected):
    snapshot = PROTOCOL.message("BattlePlayerSnapshot", player_id=1)
    data = PROTOCOL.message("player_database", player_id=1)
    assert fill_competitive_snapshot(
        PROTOCOL, TABLES, data, snapshot, *presets, pvp_team_size=team_size, allow_empty_pet=allow_empty_pet,
    ) == expected
    filled = (0, 0) if expected else (ranked_rule(TABLES).competitive_level, int(presets[1] != 0))
    assert (snapshot.level, len(snapshot.pets)) == filled


def test_a_fair_fight_frozen_with_other_tables_is_refused():
    context = fair_ranked_context(PROTOCOL, {1: (102, 202), 2: (101, 201)}, team_size=1, tables=TABLES)
    assert frozen_preset_ids(TABLES, context, 2) == (0, 101, 201)
    assert frozen_preset_ids(TABLES, context, 3) == (0, 0, 0)  # 名单里没有他，组快照时会被拒
    context.config_fingerprint = "0" * 64
    assert frozen_preset_ids(TABLES, context, 1)[0] == FEATURE_UNAVAILABLE
    context.rule_version += 1
    assert frozen_preset_ids(TABLES, context, 1)[0] == INVALID


class _RankedTables(dict):
    """只有论剑两张表的配表。"""

    tables = property(lambda self: self)


def test_the_preset_fingerprint_is_spelled_like_go_and_cpp():
    rule = SimpleNamespace(
        rule_version=4, battle_config_id=5, reference_class_id=1, competitive_level=30, default_character_preset_id=101,
        default_pet_preset_id=201, skill_ban_slots_per_team=3, skill_ban_min_rating_centi=160_000,
    )
    character = SimpleNamespace(
        id=101, role_kind=1, pet_table_id=0, weight_con=1, weight_spi=0, weight_str=3, weight_agi=1,
        skill_ids=[10002, 10039], pet_entry_ids=[], pet_entry_points=[], min_pvp_team_size=0,
    )
    pet = SimpleNamespace(
        id=202, role_kind=2, pet_table_id=6, weight_con=1, weight_spi=2, weight_str=0, weight_agi=2,
        skill_ids=[10006], pet_entry_ids=[502, 531], pet_entry_points=[10, 10], min_pvp_team_size=3,
    )
    tables = _RankedTables(RankedRule={1: rule}, RankedPreset=SimpleNamespace(rows=lambda: [pet, character]))
    spelled = (
        "ranked-v1\n"
        "rule:id=1,ver=4,cfg=5,cls=1,lvl=30,defc=101,defp=201,bans=3,banmin=160000\n"
        "preset:101,kind=1,pet=0,w=1/0/3/1,sk=10002|10039,pe=,team=0\n"
        "preset:202,kind=2,pet=6,w=1/2/0/2,sk=10006,pe=502:10|531:10,team=3\n"
    )
    assert config_fingerprint(tables) == hashlib.sha256(spelled.encode()).hexdigest()


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("clone_rule, expected", [
    (SKILL_CLONE_NONE, {1: (102, 202), 2: (101, 201)}),
    (SKILL_CLONE_GLOBAL_SET, {1: (101, 0), 2: (101, 0)}),  # 技能克隆两边同一套，也不带宝宝
])
def test_a_fair_duel_freezes_the_presets_of_both_sides(backend, clone_rule, expected):
    async def run():
        world = World(backend, players=(1, 2))
        service = match_service(world)
        sent = await service.challenge_player(PROTOCOL.message(
            "match.ChallengePlayerRequest", target_player_id=2, battle_config_id=FAIR_DUEL_DUNGEON,
            custom_rules=dict(
                use_free_preset=True, round_limit_override=8, skill_clone_rule=clone_rule,
                challenger_character_preset_id=102, challenger_pet_preset_id=202,
            ),
        ), 1, "")
        answer = PROTOCOL.message("match.RespondChallengeRequest", challenge_id=sent.challenge_id, accept=True)
        if clone_rule == SKILL_CLONE_NONE:
            answer.responder_character_preset_id = 103  # 支援预设 1V1 用不了，帖子还在，换一个再应
            refused = await service.respond_challenge(answer, 2, "")
            assert refused.error_message.id == ERR_MATCH_RANKED_PRESET_INVALID and not world.rpc.rooms
            answer.responder_character_preset_id = 0  # 没选就是默认那套
        assert not (await service.respond_challenge(answer, 2, "")).error_message.id

        (room,) = world.rpc.rooms.values()
        create = PROTOCOL.parse("CreateBattleRequest", room)
        frozen = create.ranked_context
        assert (frozen.season_id, frozen.team_size, frozen.skill_clone_rule) == (0, 1, clone_rule)
        assert create.custom_duel_rules.round_limit_override == 8
        for player_id, presets in expected.items():
            assert frozen_preset_ids(TABLES, frozen, player_id) == (0, *presets)

    asyncio.run(run())
