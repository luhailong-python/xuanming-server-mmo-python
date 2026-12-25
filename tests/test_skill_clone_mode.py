"""万法同源 · 技能克隆模式（镜像百法 / 暗弈共池 / 万法归一）单测。"""

from __future__ import annotations

import pytest

from xuanming.data import ConfigTables
from xuanming.match.model import (
    MODE_SKILL_CLONE,
    SPECTATE_VISIBILITY_PRIVATE,
    has_custom_duel_rules,
    record_replay_for,
    skill_clone_rule_from_boss_trial_kind,
    spectate_visibility_for,
    validate_custom_duel_rules,
)
from xuanming.match.spectate_chat import SpectateChatModeRule, spectate_chat_rule_of_mode
from xuanming.nodes.battle import BattleError, TurnEngine
from xuanming.nodes.battle_dropin_effects import (
    BOSS_TRIAL_KIND_SKILL_CLONE_GLOBAL,
    BOSS_TRIAL_KIND_SKILL_CLONE_SINGLE,
    BOSS_TRIAL_KIND_SKILL_CLONE_TEAM_SPLIT,
    MATCH_MODE_PVP_CHALLENGE,
    MATCH_MODE_SKILL_CLONE,
    SKILL_CLONE_BASE_MANA_RESTORE_SKILL_ID,
    SKILL_CLONE_FALLBACK_DAMAGE_SKILL_ID,
    SKILL_CLONE_GLOBAL_SET,
    SKILL_CLONE_SINGLE_SKILL,
    SKILL_CLONE_TEAM_SPLIT,
)
from xuanming.nodes.battle_skills import mana_cost
from xuanming.nodes.battle_tables import BattleTables
from xuanming.nodes.scene_attributes import resolve_battle_lookup_key
from xuanming.protocol import Protocol


@pytest.fixture(scope="module")
def battle_env():
    protocol = Protocol()
    tables = ConfigTables(fmt="json")
    btables = BattleTables(protocol, tables)
    return protocol, tables, btables


def _make_clone_player(
    protocol: Protocol,
    player_id: int,
    team_index: int,
    *,
    patk: int = 500,
    matk: int = 200,
    formation_id: int = 0,
    is_captain: bool = False,
):
    return protocol.message(
        "BattlePlayerSnapshot",
        player_id=player_id,
        player_name=f"P{player_id}",
        team_index=team_index,
        level=60,
        class_id=1,
        max_health=10000,
        max_mana=1500,
        physical_attack=patk,
        magic_attack=matk,
        defense=300,
        formation_id=formation_id,
        is_team_captain=is_captain,
        base_attributes=protocol.message(
            "BaseAttributesComp",
            health=10000,
            mana=1500,
            speed=200 + (player_id % 10),
        ),
    )


def test_skill_clone_tables_load_for_json_and_pb():
    for fmt in ("json", "pb"):
        tables = ConfigTables(fmt=fmt)
        btables = BattleTables(Protocol(), tables)
        general_pool = btables.skill_clone_candidate_ids(SKILL_CLONE_GLOBAL_SET, active_season_id=0)
        single_pool = btables.skill_clone_candidate_ids(SKILL_CLONE_SINGLE_SKILL, active_season_id=0)
        general_s1 = btables.skill_clone_candidate_ids(SKILL_CLONE_GLOBAL_SET, active_season_id=1)
        single_s1 = btables.skill_clone_candidate_ids(SKILL_CLONE_SINGLE_SKILL, active_season_id=1)
        assert len(general_pool) == 50
        assert len(single_pool) == 20
        assert len(general_s1) == 54
        assert len(single_s1) == 22
        assert set(single_pool).issubset(set(general_pool))
        assert sum(1 for r in tables["Skill"].rows() if getattr(r, "clone_pool_mask", 0) & 1) == 90
        assert sum(1 for r in tables["Skill"].rows() if getattr(r, "clone_pool_mask", 0) & 2) == 40
        assert tables["Dungeon"].get(116).boss_trial_kind == BOSS_TRIAL_KIND_SKILL_CLONE_GLOBAL
        assert tables["Dungeon"].get(117).boss_trial_kind == BOSS_TRIAL_KIND_SKILL_CLONE_TEAM_SPLIT
        assert tables["Dungeon"].get(118).boss_trial_kind == BOSS_TRIAL_KIND_SKILL_CLONE_SINGLE
        assert tables["PlayMode"].get(302).match_mode == MATCH_MODE_SKILL_CLONE
        assert tables["PlayMode"].get(303).match_mode == MATCH_MODE_SKILL_CLONE
        assert tables["PlayMode"].get(304).match_mode == MATCH_MODE_SKILL_CLONE


def test_skill_clone_global_set_mirror_and_zero_damage_safeguard(battle_env):
    protocol, _, btables = battle_env
    general_pool = btables.skill_clone_candidate_ids(SKILL_CLONE_GLOBAL_SET)
    non_damage = [
        sid for sid in general_pool
        if not TurnEngine._is_damage_clone_skill(btables.skills.get(sid))
    ]
    assert len(non_damage) >= 4
    picked = non_damage[:4]

    req = protocol.message(
        "CreateBattleRequest",
        battle_id=99101,
        battle_config_id=116,
        match_mode=MATCH_MODE_SKILL_CLONE,
        seed=20261207,
        ranked_context=protocol.message(
            "RankedMatchContext",
            use_free_preset=True,
            season_id=0,
            team_size=1,
            skill_clone_rule=SKILL_CLONE_GLOBAL_SET,
        ),
        players=[
            _make_clone_player(protocol, 8001, 0, patk=520, matk=180, formation_id=2, is_captain=True),
            _make_clone_player(protocol, 8002, 1, patk=210, matk=520, formation_id=3, is_captain=True),
        ],
    )
    kind, diff, rlim = btables.dungeon_meta(116)
    engine = TurnEngine(
        protocol,
        req,
        skills=btables.skills,
        items=btables.items,
        buffs=btables.buffs,
        max_rounds=rlim or 16,
        boss_trial_kind=kind,
        battle_difficulty=diff,
        has_explicit_round_limit=rlim > 0,
    )
    assert engine.is_in_prep_phase
    assert engine.prep_duration_seconds == 25
    assert engine.max_rounds == 16

    # 双攻镜像统一且阵法归零
    assert engine.actors[8001].physical_attack == 520
    assert engine.actors[8001].magic_attack == 520
    assert engine.actors[8002].physical_attack == 520
    assert engine.actors[8002].magic_attack == 520
    assert engine.team_formation_ids == [0, 0]

    err_a, prep_a = engine.update_battle_prep(
        8001, 0, 0, True, update_cloned_skills=True, cloned_skill_ids=picked,
    )
    assert err_a == 0 and prep_a is not None
    assert prep_a.skill_clone_rule == SKILL_CLONE_GLOBAL_SET
    assert prep_a.clone_vote_slots_per_player == 4
    err_b, _ = engine.update_battle_prep(
        8002, 0, 0, True, update_cloned_skills=True, cloned_skill_ids=picked,
    )
    assert err_b == 0
    assert engine.all_prep_players_ready()
    assert engine.finalize_prep_phase()

    snap = engine.snapshot(0, unredacted=True)
    assert snap.skill_clone_rule == SKILL_CLONE_GLOBAL_SET
    # 0 伤害防僵局兜底自动补齐 10002，且不把保底回蓝 10015 混入亮牌 cloned_skill_ids
    assert SKILL_CLONE_FALLBACK_DAMAGE_SKILL_ID in list(snap.cloned_skill_ids)
    assert SKILL_CLONE_BASE_MANA_RESTORE_SKILL_ID not in list(snap.cloned_skill_ids)
    # 双方技能栏完全一致且末尾含保底回蓝 10015
    assert list(engine.actors[8001].skill_table_ids) == list(engine.actors[8002].skill_table_ids)
    assert SKILL_CLONE_BASE_MANA_RESTORE_SKILL_ID in list(engine.actors[8001].skill_table_ids)


def test_skill_clone_team_split_blind_voting_and_dedup_merge(battle_env):
    protocol, _, btables = battle_env
    single_pool = btables.skill_clone_candidate_ids(SKILL_CLONE_SINGLE_SKILL)
    assert len(single_pool) >= 4
    team_a_picks = [single_pool[0], single_pool[1]]
    team_b_picks = [single_pool[1], single_pool[2]]  # 1 个重叠，亮牌应去重合并为 3 招

    req = protocol.message(
        "CreateBattleRequest",
        battle_id=99102,
        battle_config_id=117,
        match_mode=MATCH_MODE_SKILL_CLONE,
        seed=20261208,
        ranked_context=protocol.message(
            "RankedMatchContext",
            use_free_preset=True,
            season_id=0,
            team_size=1,
            skill_clone_rule=SKILL_CLONE_TEAM_SPLIT,
        ),
        players=[
            _make_clone_player(protocol, 8101, 0, is_captain=True),
            _make_clone_player(protocol, 8102, 1, is_captain=True),
        ],
    )
    kind, diff, rlim = btables.dungeon_meta(117)
    engine = TurnEngine(
        protocol,
        req,
        skills=btables.skills,
        items=btables.items,
        buffs=btables.buffs,
        max_rounds=rlim or 16,
        boss_trial_kind=kind,
        battle_difficulty=diff,
        has_explicit_round_limit=rlim > 0,
    )
    err, _ = engine.update_battle_prep(
        8101, 0, 0, False, update_cloned_skills=True, cloned_skill_ids=team_a_picks,
    )
    assert err == 0
    # 严密盲选校验：B 队视角绝看不到 A 队提名
    prep_for_b = engine.build_prep_state_for_viewer(8102, 0)
    assert list(prep_for_b.team_effective_clone_skill_ids) == []
    assert [s.player_id for s in prep_for_b.team_states] == [8102]
    # 观众视角同样脱敏
    prep_for_obs = engine.build_prep_state_for_viewer(0, 0)
    assert list(prep_for_obs.team_effective_clone_skill_ids) == []
    assert list(prep_for_obs.clone_candidate_skill_ids) == []

    err, _ = engine.update_battle_prep(
        8102, 0, 0, True, update_cloned_skills=True, cloned_skill_ids=team_b_picks,
    )
    assert err == 0
    assert engine.finalize_prep_phase()

    snap = engine.snapshot(0, unredacted=True)
    assert list(snap.team_a_cloned_skill_ids) == team_a_picks
    assert list(snap.team_b_cloned_skill_ids) == team_b_picks
    assert list(snap.cloned_skill_ids) == sorted({*team_a_picks, *team_b_picks})


def test_skill_clone_single_skill_rapid_rhythm_cooldown_and_half_mana(battle_env):
    protocol, _, btables = battle_env
    single_pool = btables.skill_clone_candidate_ids(SKILL_CLONE_SINGLE_SKILL)
    chosen_id = next(
        sid for sid in single_pool
        if btables.skills[sid].cooldown_rounds >= 3 and btables.skills[sid].mana_percent > 0
    )
    chosen_rule = btables.skills[chosen_id]

    req = protocol.message(
        "CreateBattleRequest",
        battle_id=99103,
        battle_config_id=118,
        match_mode=MATCH_MODE_SKILL_CLONE,
        seed=20261209,
        ranked_context=protocol.message(
            "RankedMatchContext",
            use_free_preset=True,
            season_id=0,
            team_size=1,
            skill_clone_rule=SKILL_CLONE_SINGLE_SKILL,
        ),
        players=[
            _make_clone_player(protocol, 8201, 0, patk=450, matk=450, is_captain=True),
            _make_clone_player(protocol, 8202, 1, patk=450, matk=450, is_captain=True),
        ],
    )
    kind, diff, rlim = btables.dungeon_meta(118)
    engine = TurnEngine(
        protocol,
        req,
        skills=btables.skills,
        items=btables.items,
        buffs=btables.buffs,
        max_rounds=rlim or 12,
        boss_trial_kind=kind,
        battle_difficulty=diff,
        has_explicit_round_limit=rlim > 0,
    )
    assert engine.prep_duration_seconds == 20
    assert engine.max_rounds == 12
    assert engine.update_battle_prep(8201, 0, 0, True, update_cloned_skills=True, cloned_skill_ids=[chosen_id])[0] == 0
    assert engine.update_battle_prep(8202, 0, 0, True, update_cloned_skills=True, cloned_skill_ids=[chosen_id])[0] == 0
    assert engine.finalize_prep_phase()

    actor_a = engine.actors[8201]
    # 减半耗蓝与短冷却只给选中的那一招，保底发的回蓝技能不吃
    assert [sid for sid in actor_a.skill_table_ids if engine.is_effective_single_cloned_skill(sid)] == [chosen_id]
    full_cost = mana_cost(actor_a, chosen_rule)
    expected_half_cost = full_cost // 2
    cast_a = protocol.message("BattleAction", action_type=2, skill_table_id=chosen_id, target_id=8202)
    def_b = protocol.message("BattleAction", action_type=3)
    assert engine.validate(actor_a, cast_a) == 0
    engine.pending[8201] = cast_a
    engine.pending[8202] = def_b
    engine.resolve()

    # 急律核验：存储冷却被压缩至 <=2，回合末递减后 <=1；法力消耗减半
    assert engine.actors[8201].skill_cooldown_rounds.get(chosen_id, 0) <= 1
    assert 1500 - engine.actors[8201].attributes.mana == expected_half_cost


def test_skill_clone_fail_closed_preconditions_and_match_policies(battle_env):
    protocol, _, btables = battle_env

    # 1. 携带灵宠拒绝
    p_with_pet = _make_clone_player(protocol, 8301, 0)
    p_with_pet.pets.add(
        pet_id=9001, owner_player_id=8301, pet_table_id=1, level=30, competitive_temporary=True,
    )
    req_pet = protocol.message(
        "CreateBattleRequest",
        battle_id=99104,
        battle_config_id=116,
        match_mode=MATCH_MODE_SKILL_CLONE,
        seed=1,
        ranked_context=protocol.message(
            "RankedMatchContext", use_free_preset=True, season_id=0, skill_clone_rule=SKILL_CLONE_GLOBAL_SET,
        ),
        players=[p_with_pet, _make_clone_player(protocol, 8302, 1)],
    )
    with pytest.raises(BattleError):
        TurnEngine(protocol, req_pet, skills=btables.skills, items=btables.items, buffs=btables.buffs, max_rounds=16)

    # 2. 非免费预设拒绝
    req_no_free = protocol.message(
        "CreateBattleRequest",
        battle_id=99105,
        battle_config_id=1,
        match_mode=MATCH_MODE_PVP_CHALLENGE,
        seed=2,
        custom_duel_rules=protocol.message(
            "CustomDuelRules", use_free_preset=False, skill_clone_rule=SKILL_CLONE_GLOBAL_SET,
        ),
        players=[_make_clone_player(protocol, 8303, 0), _make_clone_player(protocol, 8304, 1)],
    )
    with pytest.raises(BattleError):
        TurnEngine(protocol, req_no_free, skills=btables.skills, items=btables.items, buffs=btables.buffs, max_rounds=16)

    # 3. 切磋坊校验 + Match 策略矩阵 + 成长收益映射
    valid_duel = protocol.message(
        "CustomDuelRules", use_free_preset=True, skill_clone_rule=SKILL_CLONE_TEAM_SPLIT,
    )
    bad_duel_ban = protocol.message(
        "CustomDuelRules",
        use_free_preset=True,
        skill_ban_slots_per_team=3,
        skill_clone_rule=SKILL_CLONE_GLOBAL_SET,
    )
    bad_duel_no_free = protocol.message(
        "CustomDuelRules", use_free_preset=False, skill_clone_rule=SKILL_CLONE_SINGLE_SKILL,
    )
    assert has_custom_duel_rules(valid_duel)
    assert validate_custom_duel_rules(valid_duel)
    assert not validate_custom_duel_rules(bad_duel_ban)
    assert not validate_custom_duel_rules(bad_duel_no_free)
    assert skill_clone_rule_from_boss_trial_kind(15) == SKILL_CLONE_GLOBAL_SET
    assert skill_clone_rule_from_boss_trial_kind(16) == SKILL_CLONE_TEAM_SPLIT
    assert skill_clone_rule_from_boss_trial_kind(17) == SKILL_CLONE_SINGLE_SKILL
    assert record_replay_for(MODE_SKILL_CLONE) is True
    assert spectate_visibility_for(MODE_SKILL_CLONE, False) == SPECTATE_VISIBILITY_PRIVATE
    assert spectate_chat_rule_of_mode(MODE_SKILL_CLONE) == (SpectateChatModeRule.PVP_TEAM, True)

    settlement = protocol.message(
        "BattleSettlementData",
        battle_id=99106,
        player_id=8301,
        outcome=1,
        player_team_index=0,
        total_rounds=5,
        match_mode=MATCH_MODE_SKILL_CLONE,
    )
    ok, lookup_mode, diff, tier = resolve_battle_lookup_key(settlement)
    assert (ok, lookup_mode, diff, tier) == (True, 8, 0, 1)
