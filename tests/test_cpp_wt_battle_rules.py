"""战斗规则回归：效果结算、对人战系数与控制规则、首领缩放、灵脉守卫开局、直伤单一路径、有效贡献、幻境奇策、
托管旧快照、宝宝指令与自动、临阵唤灵、有效参与、技能灰显、加成明细、首领试炼与捕捉。

对照 C++ 2026-12-11～12-24 的改动，清单见 docs/design/python-full-service-port-plan.md「基线外的专题对齐」。
技能行与效果行都在本文件手搭：基础 400、攻击 0、无护甲的一下，对人战落 100、打怪落 400；
物攻 390 的普攻（10 + 390）对人同样落 100，预期值可以心算。只有枚举对表、灵脉守卫与文字令牌三组读真实配表。
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from xuanming.data import ConfigTables
from xuanming.localization import encode, encode_table
from xuanming.nodes.battle import BattleError, BattleNode, TurnEngine
from xuanming.nodes.battle_dropin_effects import (
    BOON_EARTH_CLUTCH_SHIELD,
    BOON_EARTH_DOUBLE_REFLECT,
    BOON_FIRE_SHIELD_BLAST,
    BOON_METAL_BREAK_REFUND,
    BOON_WATER_EXTEND_CONTROL,
    BOON_WATER_FREE_FIRST_CAST,
    BOON_WATER_SKILL_ECHO,
    BOON_WOOD_HEAL_EMPOWER,
    BOSS_TRIAL_KIND_BARRIER,
    BOSS_TRIAL_KIND_BREAK_REJUV,
    BOSS_TRIAL_KIND_VENOM,
    POLARITY_MAGIC,
    POLARITY_PHYSICAL,
    REALM_NODE_NORMAL,
    VOW_BAN_CONTROL,
    WUXING_REALM_V2_VERSION,
    BattleDamageOrigin,
    BattleEffectOp,
    BattleModifier,
    BattleStateKind,
    BattleText,
    BattleTrigger,
    EffectContext,
    SkillBlockReason,
)
from xuanming.nodes.battle_replay import _strip_live
from xuanming.nodes.battle_tables import (
    _TEXT_MONSTER_FALLBACK_NAME, BattleBuff, BattleItem, BattleSkill, BattleTables,
)
from xuanming.protocol import Protocol

PROTOCOL = Protocol()

HERO, MATE, FOE, FOE2, FOE3 = 101, 102, 201, 202, 203
PET = (1 << 63) | (2 << 32)  # 首只宝宝的单位号，按阵容里出现的顺序递增
MONSTER = (1 << 63) | (1 << 32)  # 首只怪物的单位号，同上
PVP, PVE, CHALLENGE, GUILD_WAR, GUILD_SIEGE = 3, 4, 6, 9, 10
WAR_CONTEXT = PROTOCOL.message(  # 帮会开战时冻结的上下文
    "BattleActivityContext", kind=3, guild_id=9, guild_war={"attacker_guild_id": 9},
)
if hasattr(WAR_CONTEXT.guild_war, "frenzy_start_round"):  # 协议同步到有这个字段之后才有
    WAR_CONTEXT.guild_war.frenzy_start_round = 12

SKILL_EVENT, DAMAGE_EVENT, HEAL_EVENT, BUFF_ADD_EVENT, DEFEND_EVENT, ITEM_EVENT, MISS_EVENT = 2, 3, 4, 5, 9, 10, 12
RESIST_EVENT, CAPTURE_EVENT, REVIVE_EVENT, MAX_HEALTH_EVENT, PET_RETREAT_EVENT, SUMMON_PET_EVENT = 15, 16, 17, 18, 19, 24

BUFFS: dict[int, BattleBuff] = {}
SKILLS: dict[int, BattleSkill] = {}
POTION = 1
ITEMS = {POTION: BattleItem(heal_health=100)}


def _buff(op: BattleEffectOp, **fields) -> int:
    """登记一条效果行，返回行号。"""
    BUFFS[len(BUFFS) + 1] = BattleBuff(battle_op=op, **fields)
    return len(BUFFS)


def _skill(base: float = 0.0, **fields) -> int:
    """登记一个人宠共用的配置化主动技能，默认打一个敌人，返回技能号。"""
    defaults = {
        "physical": True, "battle_model": 1, "caster_mask": 3, "ability_kind": 1,
        "unlock_level": 1, "max_rank": 10, "target_team": 1,
    }
    SKILLS[len(SKILLS) + 1] = BattleSkill(base, **(defaults | fields))
    return len(SKILLS)


def _class_skill(base: float = 0.0, **fields) -> int:
    """登记一个 3 号职业的职业技能，返回技能号。"""
    SKILLS[len(SKILLS) + 1] = BattleSkill(base, class_id=3, unlock_level=1, max_rank=10, **fields)
    return len(SKILLS)


HIT = _buff(BattleEffectOp.DAMAGE)
BURN = _buff(
    BattleEffectOp.PERIODIC_DAMAGE, state_kind=BattleStateKind.BURN, value_basis=2, ratio=0.5,
    tick_count=2, tick_on_apply=True,
)
FLAT_BURN = _buff(
    BattleEffectOp.PERIODIC_DAMAGE, state_kind=BattleStateKind.BURN, flat_value=300.0, tick_count=2, tick_on_apply=True,
)
POISON_DOT = _buff(BattleEffectOp.PERIODIC_DAMAGE, tags=frozenset({"Poison"}), flat_value=40.0, tick_count=3)
LAST_POISON_DOT = _buff(BattleEffectOp.PERIODIC_DAMAGE, tags=frozenset({"Poison"}), flat_value=40.0, tick_count=1)
FIRE_DOT = _buff(BattleEffectOp.PERIODIC_DAMAGE, tags=frozenset({"Burn"}), flat_value=40.0, tick_count=3)
IGNITE_POISON = _buff(BattleEffectOp.CONSUME_PERIODIC, required_tag="Poison", effect_count=1)
IGNITE_BOTH = _buff(
    BattleEffectOp.CONSUME_PERIODIC, required_tag="Poison", second_required_tag="Burn", effect_count=1,
)
PROLONG = _buff(BattleEffectOp.EXTEND_PERIODIC, required_tag="Poison", second_required_tag="Burn", effect_count=1)
MAGIC_UP = _buff(
    BattleEffectOp.MODIFIER, modifier_stat=BattleModifier.MAGIC_ATTACK, ratio=0.5, config_duration_rounds=3,
)
NEXT_PHYSICAL_UP = _buff(
    BattleEffectOp.MODIFIER, modifier_stat=BattleModifier.NEXT_PHYSICAL_ATTACK, ratio=0.3, config_duration_rounds=2,
)
EVASIVE = _buff(BattleEffectOp.MODIFIER, modifier_stat=BattleModifier.EVASION, ratio=0.75, config_duration_rounds=3)
DEFENSE_UP = _buff(BattleEffectOp.MODIFIER, modifier_stat=BattleModifier.DEFENSE, ratio=0.2, config_duration_rounds=3)
AURA = _buff(BattleEffectOp.MODIFIER, modifier_stat=BattleModifier.PHYSICAL_ATTACK, ratio=0.2)
BIG_SHIELD = _buff(BattleEffectOp.SHIELD, flat_value=10_000.0, config_duration_rounds=3)
HEAL_BY_MAGIC = _buff(BattleEffectOp.HEAL, value_basis=2, ratio=1.0)
HEAL_BY_LEVEL = _buff(BattleEffectOp.HEAL, per_level=20.0)
SEAL = _buff(
    BattleEffectOp.CONTROL, state_kind=BattleStateKind.SEAL_ACTIVE, application_chance=1.0, config_duration_rounds=2,
)
LIKELY_SEAL = _buff(
    BattleEffectOp.CONTROL, state_kind=BattleStateKind.SEAL_ACTIVE, application_chance=0.8, config_duration_rounds=2,
)
CONFUSE = _buff(
    BattleEffectOp.CONTROL, state_kind=BattleStateKind.CONFUSION, application_chance=1.0, config_duration_rounds=2,
)
FREEZE = _buff(
    BattleEffectOp.CONTROL, state_kind=BattleStateKind.FREEZE, application_chance=1.0, config_duration_rounds=2,
)
DISPEL_ALL_BUFFS = _buff(BattleEffectOp.DISPEL_BUFF)
DISMISS = _buff(BattleEffectOp.RETREAT_PET, application_chance=1.0, config_duration_rounds=2)
TEMPORARY_HEALTH = _buff(
    BattleEffectOp.TEMPORARY_HEALTH, flat_value=500.0, config_duration_rounds=1, tick_on_apply=True,
)
MANA_SHIELD = _buff(BattleEffectOp.MANA_SHIELD, ratio=0.5, config_duration_rounds=3)
GUARDED = _buff(BattleEffectOp.SHARE_DAMAGE, ratio=0.5, config_duration_rounds=3)
REFLECT = _buff(
    BattleEffectOp.REFLECT_DAMAGE, trigger_event=BattleTrigger.AFTER_TAKE, secondary_ratio=0.5, config_duration_rounds=3,
)
MIRROR = _buff(BattleEffectOp.MIRROR_SKILL, trigger_event=BattleTrigger.AFTER_TAKE, config_duration_rounds=3)
PURSUE = _buff(BattleEffectOp.PURSUIT_DAMAGE, trigger_event=BattleTrigger.AFTER_BASIC, config_duration_rounds=3)
REVIVE_MARK = _buff(
    BattleEffectOp.REVIVE_MARK, flat_value=100.0, secondary_ratio=0.2, keep_on_death=True, tick_count=3,
    tick_on_apply=True,
)

STRIKE = _skill(400.0, effects=(HIT,))
QUICK_STRIKE = _skill(400.0, effects=(HIT,), cooldown_rounds=1)
DOUBLE_IN_PVP = _skill(400.0, effects=(HIT,), pvp_damage_pct=200)
SWEEP = _skill(400.0, effects=(HIT,), max_targets=2)
MASS_STRIKE = _skill(400.0, effects=(HIT,), max_targets=5)
BLOOD_STRIKE = _skill(400.0, effects=(HIT,), health_cost_mode=1)
IGNITE = _skill(effects=(IGNITE_BOTH,))
CHAIN_IGNITE = _skill(effects=(IGNITE_POISON, IGNITE_BOTH))
PROLONG_CAST = _skill(effects=(PROLONG,))
MEND = _skill(target_team=2, effects=(HEAL_BY_MAGIC,))
SHARED_MEND = _skill(target_team=2, effects=(HEAL_BY_LEVEL,), pet_pvp_value_pct=300)
MASS_SEAL = _skill(effects=(SEAL,), max_targets=5, cooldown_rounds=3)
CONFUSE_CAST = _skill(effects=(CONFUSE,), cooldown_rounds=1)
PASSIVE = _skill(ability_kind=2, init_effects=(AURA,))
CLASS_HEAL = _class_skill(target_team=2, heal_multiplier=1.0)
CLASS_STRIKE = _class_skill(10.0, physical=True, target_team=1, cooldown_rounds=1)


def _learn(snapshot, skills) -> None:
    for skill_id in skills:
        snapshot.skill_ranks[skill_id] = 1
        snapshot.skill_table_ids.append(skill_id)


def _player(
    player_id: int, team: int, *, skills=(), level: int = 30, health: int = 10_000, physical: int = 0, magic: int = 0,
    speed: int = 100, class_id: int = 0, formation_id: int = 0, pets=(),
):
    snapshot = PROTOCOL.message(
        "BattlePlayerSnapshot", player_id=player_id, player_name=f"P{player_id}", team_index=team, level=level,
        max_health=10_000, max_mana=10_000, physical_attack=physical, magic_attack=magic, class_id=class_id,
        formation_id=formation_id, pets=pets,
        base_attributes=PROTOCOL.message("BaseAttributesComp", health=health, mana=10_000, speed=speed),
    )
    _learn(snapshot, skills)
    return snapshot


def _pet(pet_id: int, owner: int, *, skills=(), speed: int = 100):
    snapshot = PROTOCOL.message(
        "BattlePetSnapshot", pet_id=pet_id, owner_player_id=owner, pet_table_id=1, level=30,
        max_health=10_000, max_mana=10_000,
        base_attributes=PROTOCOL.message("BaseAttributesComp", health=10_000, mana=10_000, speed=speed),
    )
    _learn(snapshot, skills)
    return snapshot


def _monster(**fields):
    return PROTOCOL.message(
        "BattleActorState", level=30, monster_table_id=900, max_health=10_000,
        attributes=PROTOCOL.message("BaseAttributesComp", health=10_000, speed=50), **fields,
    )


def _engine(
    players, *, mode: int = PVP, monsters=(), boss_trial_kind: int = 0, capture_rates=None, **request_fields,
) -> TurnEngine:
    if mode in (GUILD_WAR, GUILD_SIEGE):
        request_fields.setdefault("activity_context", WAR_CONTEXT)
    request = PROTOCOL.message(
        "CreateBattleRequest", battle_id=90_501, match_mode=mode, seed=20261222, players=players, **request_fields,
    )
    return TurnEngine(
        PROTOCOL, request, monsters=monsters, skills=SKILLS, items=ITEMS, buffs=BUFFS, max_rounds=20,
        boss_trial_kind=boss_trial_kind, capture_rates=capture_rates,
    )


def _duel(mode: int = PVP, **hero) -> tuple[TurnEngine, int]:
    """主角一对一：对人战打玩家 201，打怪打一只 1 万血的怪；返回（引擎, 对手单位号）。"""
    if mode == PVE:
        return _engine([_player(HERO, 0, **hero)], mode=mode, monsters=[_monster()]), MONSTER
    return _engine([_player(HERO, 0, **hero), _player(FOE, 1)], mode=mode), FOE


def _turn():
    return PROTOCOL.message("TurnResultS2C")


def _attack_action(target: int):
    return PROTOCOL.message("BattleAction", action_type=1, target_id=target)


def _skill_action(skill_id: int, target: int):
    return PROTOCOL.message("BattleAction", action_type=2, skill_table_id=skill_id, target_id=target)


def _cast(engine: TurnEngine, caster: int, skill_id: int, target: int):
    """只结算一次施放，返回带事件的回合结果。"""
    turn = _turn()
    engine.skills.execute(engine.actors[caster], _skill_action(skill_id, target), turn, 1)
    return turn


def _attack(engine: TurnEngine, attacker: int, target: int):
    """只结算一次普攻。"""
    turn = _turn()
    engine._basic_attack(turn, 1, engine.actors[attacker], engine.actors[target])
    return turn


def _act(engine: TurnEngine, actor: int, action):
    """按回合里的入口执行一个单位的行动，控制状态在这里生效。"""
    turn = _turn()
    engine._execute(turn, 1, engine.actors[actor], action)
    return turn


def _apply(engine: TurnEngine, caster: int, target: int, buff_id: int, **context):
    """直接给目标结算一条效果行。"""
    turn = _turn()
    engine.configured.apply_effect(
        engine.actors[caster], engine.actors[target], buff_id, EffectContext(**context), turn, 1,
    )
    return turn


def _tick(engine: TurnEngine):
    """只跑回合末的配置化条目结算。"""
    turn = _turn()
    engine.configured.tick_buffs(turn)
    return turn


def _events(turn, kind: int) -> list:
    return [event for event in turn.events if event.event_type == kind]


def _kill(engine: TurnEngine, actor_id: int) -> None:
    engine.actors[actor_id].is_dead = True
    engine.actors[actor_id].attributes.health = 0


def _lowest_roll() -> float:
    """掷出最小值：概率大于 0 的命中、闪避判定都会发生。"""
    return 0.0


def _no_roll() -> float:
    raise AssertionError("不该掷骰")


# -- 表里的枚举列 ----------------------------------------------------------------------------------


def test_effect_enums_match_exported_rows():
    """枚举逐个对真实配表的代表行：移植前操作码整段错位，封印会被当成别的效果结算。"""
    buffs = BattleTables(PROTOCOL, ConfigTables()).buffs
    representatives = {
        "battle_op": {
            BattleEffectOp.DAMAGE: 110120, BattleEffectOp.HEAL: 110160, BattleEffectOp.RESTORE_MANA: 100150,
            BattleEffectOp.DISPEL_DEBUFF: 100330, BattleEffectOp.DISPEL_BUFF: 100340, BattleEffectOp.MODIFIER: 100140,
            BattleEffectOp.PERIODIC_DAMAGE: 100190, BattleEffectOp.REVIVE_MARK: 100260, BattleEffectOp.SHIELD: 100400,
            BattleEffectOp.MANA_SHIELD: 110140, BattleEffectOp.SHARE_DAMAGE: 100360,
            BattleEffectOp.REFLECT_DAMAGE: 110070, BattleEffectOp.CONTROL: 100200,
            BattleEffectOp.CONSUME_PERIODIC: 100311, BattleEffectOp.EXTEND_PERIODIC: 100290,
            BattleEffectOp.DRAIN_MANA: 110130, BattleEffectOp.RETREAT_PET: 110090,
            BattleEffectOp.TEMPORARY_HEALTH: 110150, BattleEffectOp.MIRROR_SKILL: 120090,
            BattleEffectOp.PURSUIT_DAMAGE: 110110, BattleEffectOp.APPLY_CHILDREN: 130050,
            BattleEffectOp.CONDITIONAL_HEAL: 120080, BattleEffectOp.CONDITIONAL_MANA: 120180,
            BattleEffectOp.GROWING_AURA: 140010, BattleEffectOp.COPY_TARGET_SKILL: 100410,
            BattleEffectOp.PREPARE_CAST: 101150, BattleEffectOp.HIT_VULNERABILITY: 141010,
            BattleEffectOp.CONTROL_IMMUNITY: 141020,
        },
        "modifier_stat": {
            BattleModifier.DEFENSE: 100140, BattleModifier.EVASION: 100270, BattleModifier.MANA_COST: 120070,
            BattleModifier.MAGIC_REDUCTION: 120140, BattleModifier.RETREAT_RESIST: 120150,
            BattleModifier.CONTROL_RESIST: 120160, BattleModifier.LATER_HIT_REDUCTION: 120170,
            BattleModifier.ADAPTIVE_DAMAGE: 100250, BattleModifier.OUTGOING_SHIELD: 120270,
            BattleModifier.SELF_GROWING_DEFENSE: 120220, BattleModifier.NEXT_PHYSICAL_ATTACK: 101090,
            BattleModifier.PERIODIC_DAMAGE_BONUS: 120250, BattleModifier.ALL_CONTROL_RESIST: 120260,
        },
        "state_kind": {
            BattleStateKind.SEAL_ACTIVE: 100200, BattleStateKind.SEAL_MAGIC: 100210,
            BattleStateKind.SEAL_PHYSICAL: 100220, BattleStateKind.CONFUSION: 100230, BattleStateKind.SLEEP: 100240,
            BattleStateKind.FREEZE: 100380, BattleStateKind.POISON: 100190, BattleStateKind.BURN: 100301,
            BattleStateKind.RETREAT: 110090,
        },
        "trigger_event": {
            BattleTrigger.AFTER_BASIC: 110110, BattleTrigger.AFTER_SKILL: 130060, BattleTrigger.AFTER_TAKE: 110070,
            BattleTrigger.AFTER_PERIODIC: 120080, BattleTrigger.ROUND_START: 140010,
            BattleTrigger.AFTER_DIRECT_ATTACK: 120240, BattleTrigger.AFTER_CONTROL_ATTEMPT: 120260,
            BattleTrigger.AFTER_SUPPORT_CAST: 120270,
        },
    }
    for column, rows in representatives.items():
        assert {kind: getattr(buffs[row_id], column) for kind, row_id in rows.items()} == {
            kind: int(kind) for kind in rows
        }


# -- 持续伤害 --------------------------------------------------------------------------------------


@pytest.mark.parametrize(("mode", "tick"), [(PVP, 125), (GUILD_SIEGE, 125), (PVE, 500)])
def test_periodic_damage_is_scaled_in_pvp_only(mode, tick):
    """按攻击折算的持续伤害在对人战（含攻灵脉）同样吃伤害系数，打怪不吃；跳数用完就移除。"""
    engine, target = _duel(mode, magic=1000)
    _apply(engine, HERO, target, BURN)
    values = [event.value for _ in range(2) for event in _events(_tick(engine), DAMAGE_EVENT)]
    assert values == [tick, tick]
    assert engine.actors[target].attributes.health == 10_000 - 2 * tick
    assert not engine.actors[target].buffs


def test_periodic_damage_follows_skill_pvp_percent_but_flat_rows_do_not_scale():
    """来源技能配了对人伤害百分比，它的持续伤害一起乘；表里写死的固定值不打折。"""
    engine, target = _duel(PVP, magic=1000)
    _apply(engine, HERO, target, FLAT_BURN)
    _apply(engine, HERO, target, BURN, skill_id=DOUBLE_IN_PVP)
    assert sorted(event.value for event in _events(_tick(engine), DAMAGE_EVENT)) == [250, 300]


def test_periodic_damage_ignores_shields():
    """护盾只接直接伤害，持续伤害直接扣血。"""
    engine, target = _duel(PVP)
    _apply(engine, target, target, BIG_SHIELD)
    _apply(engine, HERO, target, FLAT_BURN)
    event, = _events(_tick(engine), DAMAGE_EVENT)
    assert (event.value, event.absorbed) == (300, 0)
    assert engine.actors[target].buffs[0].remaining_capacity == 10_000


def _ignite_lineup() -> TurnEngine:
    """队友负责上毒上火，主角负责催动，伤害归属与催动者才分得开。"""
    return _engine([
        _player(HERO, 0, skills=(IGNITE, CHAIN_IGNITE, PROLONG_CAST)), _player(MATE, 0), _player(FOE, 1),
    ])


def test_two_tag_ignite_needs_both_states():
    """催动两格标签都填：目标同时带毒和火才生效，每条当场结算 1 跳，伤害算在上状态的人头上。"""
    engine = _ignite_lineup()
    foe = engine.actors[FOE]
    _apply(engine, MATE, FOE, POISON_DOT)
    assert not _events(_cast(engine, HERO, IGNITE, FOE), DAMAGE_EVENT)
    assert foe.buffs[0].remaining_ticks == 3

    _apply(engine, MATE, FOE, FIRE_DOT)
    hits = _events(_cast(engine, HERO, IGNITE, FOE), DAMAGE_EVENT)
    assert [(hit.value, hit.damage_origin, hit.source_id, hit.instigator_id) for hit in hits] == [
        (40, BattleDamageOrigin.PERIODIC, MATE, HERO),
    ] * 2
    assert [entry.remaining_ticks for entry in foe.buffs] == [2, 2]


def test_chained_ignite_judges_states_before_spending_them():
    """毒火连催：第一条先把最后一跳毒花掉，第二条仍按施放时「毒火都在」结算剩下的火。"""
    engine = _ignite_lineup()
    _apply(engine, MATE, FOE, LAST_POISON_DOT)
    _apply(engine, MATE, FOE, FIRE_DOT)
    assert [hit.value for hit in _events(_cast(engine, HERO, CHAIN_IGNITE, FOE), DAMAGE_EVENT)] == [40, 40]
    assert [(entry.buff_table_id, entry.remaining_ticks) for entry in engine.actors[FOE].buffs] == [(FIRE_DOT, 2)]


def test_prolong_accepts_either_state_and_works_once():
    """延长两格标签都填：带其中一种就行；同一条持续伤害只延长一次。"""
    engine = _ignite_lineup()
    _apply(engine, MATE, FOE, POISON_DOT)
    for _ in range(2):
        _cast(engine, HERO, PROLONG_CAST, FOE)
    entry, = engine.actors[FOE].buffs
    assert (entry.remaining_ticks, entry.extensions_used) == (4, 1)


# -- 目标补位与凝锋 --------------------------------------------------------------------------------


def test_fallen_primary_is_replaced_unless_the_cast_costs_health():
    """点名的目标先倒下：按本技能规则补位；付气血的技能不补位，整手作废也不扣血。"""
    engine = _engine([_player(HERO, 0, skills=(STRIKE, BLOOD_STRIKE)), _player(FOE, 1), _player(FOE2, 1)])
    _kill(engine, FOE)
    turn = _cast(engine, HERO, STRIKE, FOE)
    assert [event.target_id for event in _events(turn, SKILL_EVENT)] == [FOE2]
    assert [(event.target_id, event.value) for event in _events(turn, DAMAGE_EVENT)] == [(FOE2, 100)]
    assert not _cast(engine, HERO, BLOOD_STRIKE, FOE).events
    assert engine.actors[HERO].attributes.health == 10_000


@pytest.mark.parametrize(("fallen", "hit", "value", "focused"), [(FOE2, FOE, 120, True), (FOE, FOE2, 100, False)])
def test_primary_focus_only_counts_for_the_named_target(fallen, hit, value, focused):
    """群体技能打不满人数时主目标凝锋 +20%；点名的倒下后补位来的首个目标不吃。"""
    engine = _engine([_player(HERO, 0, skills=(SWEEP,)), _player(FOE, 1), _player(FOE2, 1)], mode=GUILD_WAR)
    _kill(engine, fallen)
    event, = _events(_cast(engine, HERO, SWEEP, FOE), DAMAGE_EVENT)
    assert (event.target_id, event.value, event.is_primary_focus) == (hit, value, focused)


# -- 属性增益、单次标记与主动技能收尾 --------------------------------------------------------------


def test_magic_attack_bonus_reaches_heals_and_periodic_snapshots():
    """法攻增减益处处生效：配置化治疗、职业治疗与持续伤害快照都按增益后的法攻算。"""
    engine = _engine([
        _player(HERO, 0, skills=(MEND, CLASS_HEAL), magic=1000, class_id=3),
        _player(MATE, 0, health=5000),
        _player(FOE, 1),
    ])
    _apply(engine, HERO, HERO, MAGIC_UP)
    for skill_id in (MEND, CLASS_HEAL):
        event, = _events(_cast(engine, HERO, skill_id, MATE), HEAL_EVENT)
        assert event.value == 1500
    _apply(engine, HERO, FOE, BURN)
    assert engine.actors[FOE].buffs[0].snapshot_value == 187  # 1500 × 0.5 × 0.25 取整


def test_next_physical_mark_is_spent_on_a_shielded_hit_but_not_on_a_dodge():
    """单次物攻标记：普攻整段被护盾接住也算打出去了，照样花掉；被闪避则留着。"""
    engine, target = _duel(PVP, physical=390)
    _apply(engine, HERO, HERO, NEXT_PHYSICAL_UP)
    _apply(engine, target, target, BIG_SHIELD)
    event, = _events(_attack(engine, HERO, target), DAMAGE_EVENT)
    assert (event.value, event.absorbed) == (0, 130)
    assert not engine.actors[HERO].buffs

    engine, target = _duel(PVP, physical=390)
    _apply(engine, HERO, HERO, NEXT_PHYSICAL_UP)
    _apply(engine, target, target, EVASIVE)
    engine.rng.unit = _lowest_roll
    assert _events(_attack(engine, HERO, target), MISS_EVENT)
    assert [entry.buff_table_id for entry in engine.actors[HERO].buffs] == [NEXT_PHYSICAL_UP]


def test_configured_skill_cooldown_is_one_round_shorter_than_class_skill():
    """表里都填 1：配置化技能按表值记，下回合就能再放；职业技能多记 1 回合，要隔一回合。"""
    engine, target = _duel(PVP, skills=(QUICK_STRIKE, CLASS_STRIKE), class_id=3)
    hero = engine.actors[HERO]
    for skill_id, next_round in ((QUICK_STRIKE, 0), (CLASS_STRIKE, 7003)):
        action = _skill_action(skill_id, target)
        assert engine.validate(hero, action) == 0
        engine.pending[HERO] = action
        engine.resolve()
        assert engine.validate(hero, action) == next_round


# -- 对人战专用系数（第四轮） ----------------------------------------------------------------------


@pytest.mark.parametrize(("mode", "skill_id", "value"), [
    (PVP, STRIKE, 100), (PVP, DOUBLE_IN_PVP, 200), (PVE, STRIKE, 400), (PVE, DOUBLE_IN_PVP, 400),
])
def test_skill_pvp_damage_percent_applies_to_pvp_only(mode, skill_id, value):
    """`pvp_damage_pct` 只调对人伤害；0 表示不调整。"""
    engine, target = _duel(mode, skills=(skill_id,))
    event, = _events(_cast(engine, HERO, skill_id, target), DAMAGE_EVENT)
    assert event.value == value


@pytest.mark.parametrize(("mode", "caster", "healed"), [(PVP, HERO, 600), (PVP, PET, 1800), (PVE, PET, 600)])
def test_pet_pvp_value_percent_scales_pet_casts_in_pvp_only(mode, caster, healed):
    """人宠共用的治疗：`pet_pvp_value_pct` 只放大对人战里宝宝施放的那一次。"""
    players = [
        _player(HERO, 0, skills=(SHARED_MEND,), pets=[_pet(1, HERO, skills=(SHARED_MEND,))]),
        _player(MATE, 0, health=5000),
    ]
    engine = (
        _engine(players, mode=mode, monsters=[_monster()]) if mode == PVE
        else _engine([*players, _player(FOE, 1)], mode=mode)
    )
    event, = _events(_cast(engine, caster, SHARED_MEND, MATE), HEAL_EVENT)
    assert event.value == healed


def test_formation_speed_bonus_is_for_players_only():
    """风扬阵只给人物加速：主角 1000 加到 1020 抢先，自己的宝宝仍按 1000 排在最后。"""
    engine = _engine([
        _player(HERO, 0, speed=1000, formation_id=3, pets=[_pet(1, HERO, speed=1000)]),
        _player(FOE, 1, speed=1015, pets=[_pet(2, FOE, speed=1010)]),
    ])
    engine.resolve()
    assert engine.last_action_order == [HERO, FOE, PET + 1, PET]


# -- 行动控制：命中、递减、人数上限与共用冷却 ------------------------------------------------------


@pytest.mark.parametrize(("mode", "roll", "landed"), [
    (PVP, 0.63, True), (PVP, 0.65, False), (PVE, 0.79, True), (PVE, 0.81, False),
])
def test_action_control_lands_less_often_in_pvp(mode, roll, landed):
    """对人战行动控制的命中再乘 0.8（表里 80% 只有 64%），打怪按表。"""
    engine, target = _duel(mode)
    engine.rng.unit = lambda: roll
    assert bool(_events(_apply(engine, HERO, target, LIKELY_SEAL), RESIST_EVENT)) is not landed
    assert bool(engine.actors[target].buffs) is landed


def test_repeated_control_diminishes_to_immunity_then_resets():
    """连续中控的命中倍率 1 → 0.5 → 0.25 → 免疫（不再掷骰），隔 3 回合重算；怪物不递减。"""
    engine, target = _duel(PVP)
    engine.rng.unit = _lowest_roll
    foe = engine.actors[target]
    for factor in (1.0, 0.5, 0.25):
        assert engine.configured.control_diminish_factor(foe) == factor
        assert not _events(_apply(engine, HERO, target, SEAL), RESIST_EVENT)
    engine.rng.unit = _no_roll
    assert _events(_apply(engine, HERO, target, SEAL), RESIST_EVENT)
    engine.round_index += 3
    assert engine.configured.control_diminish_factor(foe) == 1.0

    engine, target = _duel(PVE)
    engine.rng.unit = _lowest_roll
    for _ in range(4):
        assert not _events(_apply(engine, HERO, target, SEAL), RESIST_EVENT)


@pytest.mark.parametrize(("foes", "sealed", "struck"), [((FOE,), 1, 2), ((FOE, FOE2, FOE3), 2, 5)])
def test_pvp_mass_control_is_capped_by_team_size(foes, sealed, struck):
    """对人战群体控制：每侧满 3 名玩家封 2 个，否则只封点名的 1 个；不带控制的群体技能照打 5 个。"""
    heroes = [_player(player_id, 0, skills=(MASS_SEAL, MASS_STRIKE)) for player_id in (HERO, MATE, 103)[:len(foes)]]
    engine = _engine(heroes + [_player(foe, 1, pets=[_pet(foe, foe)]) for foe in foes])
    engine.rng.unit = _lowest_roll
    targets = [event.target_id for event in _events(_cast(engine, HERO, MASS_SEAL, foes[-1]), BUFF_ADD_EVENT)]
    assert targets[0] == foes[-1] and len(targets) == sealed
    assert len(_events(_cast(engine, HERO, MASS_STRIKE, foes[0]), DAMAGE_EVENT)) == struck


def test_pve_mass_control_is_not_capped():
    """打怪不设控制人数上限。"""
    engine = _engine([_player(HERO, 0, skills=(MASS_SEAL,))], mode=PVE, monsters=[_monster(), _monster()])
    engine.rng.unit = _lowest_roll
    assert len(_events(_cast(engine, HERO, MASS_SEAL, MONSTER), BUFF_ADD_EVENT)) == 2


@pytest.mark.parametrize(("mode", "shared"), [(PVP, 3), (PVE, 0)])
def test_control_skills_share_cooldown_in_pvp_only(mode, shared):
    """对人战放出一个行动控制，其余行动控制一起进冷却；打怪互不影响，伤害技能从不受牵连。"""
    engine, target = _duel(mode, skills=(MASS_SEAL, CONFUSE_CAST, STRIKE))
    engine.rng.unit = _lowest_roll
    _cast(engine, HERO, MASS_SEAL, target)
    cooling = engine.actors[HERO].skill_cooldown_rounds
    assert [cooling.get(skill_id, 0) for skill_id in (MASS_SEAL, CONFUSE_CAST, STRIKE)] == [3, shared, 0]


# -- 控制状态下的行动 ------------------------------------------------------------------------------


def test_confused_unit_hits_a_teammate_or_defends_alone():
    """混乱：有队友就打队友，没队友只能防御。"""
    engine = _engine([_player(HERO, 0, physical=390), _player(MATE, 0), _player(FOE, 1)])
    engine.rng.unit = _lowest_roll
    _apply(engine, FOE, HERO, CONFUSE)
    event, = _events(_act(engine, HERO, _attack_action(FOE)), DAMAGE_EVENT)
    assert (event.target_id, event.value, event.damage_origin) == (MATE, 100, BattleDamageOrigin.CONFUSION)

    engine, foe = _duel(PVP, physical=390)
    engine.rng.unit = _lowest_roll
    _apply(engine, foe, HERO, CONFUSE)
    turn = _act(engine, HERO, _attack_action(foe))
    assert _events(turn, DEFEND_EVENT) and not _events(turn, DAMAGE_EVENT)
    assert engine.actors[HERO].is_defending


def test_seal_blocks_class_skills_too():
    """封灵对三种技能模型同一口径，职业技能也放不出来。"""
    engine, foe = _duel(PVP, skills=(CLASS_STRIKE,), class_id=3)
    engine.rng.unit = _lowest_roll
    _apply(engine, foe, HERO, SEAL)
    assert engine.validate(engine.actors[HERO], _skill_action(CLASS_STRIKE, foe)) == 7004


def test_frozen_player_is_not_waited_for_and_not_counted_idle():
    """冰冻：不等该玩家提交、提交回 7006、不受伤害，这一回合也不计连续未手动提交。"""
    engine, foe = _duel(PVP)
    engine.rng.unit = _lowest_roll
    _apply(engine, foe, HERO, FREEZE)
    assert engine.pending_actor_ids() == [foe]
    assert engine.validate(engine.actors[HERO], _attack_action(foe)) == 7006
    engine.resolve()
    assert engine.actors[HERO].attributes.health == 10_000
    assert engine.consecutive_idle_rounds_by_player == {foe: 1}


def test_dismissed_pet_can_be_recalled_after_its_absence():
    """劝退 2 回合：第 1 回合离场，第 4 回合起主人才能召回。"""
    engine = _engine([_player(HERO, 0), _player(FOE, 1, pets=[_pet(1, FOE)])])
    pet, owner = engine.actors[PET], engine.actors[FOE]
    event, = _events(_apply(engine, HERO, PET, DISMISS), PET_RETREAT_EVENT)
    assert event.success and pet.fled and pet.withdraw_until_round == 4

    recall = PROTOCOL.message("BattleAction", action_type=7, target_id=PET)
    engine.round_index = 3
    assert engine.validate(owner, recall) == 1005
    engine.round_index = 4
    assert engine.validate(owner, recall) == 0
    assert _events(_act(engine, FOE, recall), PET_RETREAT_EVENT)
    assert not pet.fled and pet.withdraw_until_round == 0


# -- 护盾、分担、触发与复苏 ------------------------------------------------------------------------


def test_mana_shield_and_guardian_each_take_half_of_a_hit():
    """法力盾用法力垫一半；援护者替被援护的人承担一半，按转移伤害结算。"""
    engine, target = _duel(PVP, skills=(STRIKE,))
    _apply(engine, target, target, MANA_SHIELD)
    _cast(engine, HERO, STRIKE, target)
    attributes = engine.actors[target].attributes
    assert (attributes.health, attributes.mana) == (9_950, 9_950)

    engine = _engine([_player(HERO, 0, skills=(STRIKE,)), _player(FOE, 1), _player(FOE2, 1)])
    _apply(engine, FOE2, FOE, GUARDED)
    hits = _events(_cast(engine, HERO, STRIKE, FOE), DAMAGE_EVENT)
    assert {(hit.target_id, hit.value, hit.damage_origin) for hit in hits} == {
        (FOE, 50, BattleDamageOrigin.DIRECT), (FOE2, 50, BattleDamageOrigin.REDIRECT),
    }


@pytest.mark.parametrize(("listener", "holder", "origin", "hit_kind", "value"), [
    (REFLECT, FOE, BattleDamageOrigin.REFLECT, 3, 50),
    (MIRROR, FOE, BattleDamageOrigin.MIRROR, 5, 100),
    (PURSUE, HERO, BattleDamageOrigin.PURSUIT, 4, 100),
])
def test_triggered_damage_fires_once_per_basic_attack(listener, holder, origin, hit_kind, value):
    """反伤、反击镜像与追击：一下普攻只引发一次，引发的那一段不再触发别的。"""
    engine = _engine([_player(HERO, 0, physical=390), _player(FOE, 1, physical=390)])
    _apply(engine, holder, holder, listener)
    first, second = _events(_attack(engine, HERO, FOE), DAMAGE_EVENT)
    assert (first.source_id, first.value, first.damage_origin) == (HERO, 100, BattleDamageOrigin.DIRECT)
    assert (second.source_id, second.value, second.damage_origin, second.hit_kind) == (
        holder, value, origin, hit_kind,
    )


def test_temporary_health_is_returned_when_it_expires():
    """临时气血同时抬高上限与当前气血，到期把上限退回去。"""
    engine, _ = _duel(PVP)
    hero = engine.actors[HERO]
    gained = _apply(engine, HERO, HERO, TEMPORARY_HEALTH)
    assert (hero.max_health, hero.attributes.health) == (10_500, 10_500)
    expired = _tick(engine)
    assert (hero.max_health, hero.attributes.health) == (10_000, 10_000)
    assert _events(gained, MAX_HEALTH_EVENT) and _events(expired, MAX_HEALTH_EVENT)


def test_revive_mark_heals_the_living_then_revives_once():
    """回生印：活着每回合回血；阵亡时留在身上，回合末按最大气血的 20% 复活并消失。"""
    engine = _engine([_player(HERO, 0), _player(MATE, 0, health=5000), _player(FOE, 1)])
    mate = engine.actors[MATE]
    _apply(engine, HERO, MATE, REVIVE_MARK)
    healed, = _events(_tick(engine), HEAL_EVENT)
    assert healed.value == 100

    mate.attributes.health = 0
    engine._death(_turn(), 1, mate, FOE)
    assert mate.is_dead and [entry.buff_table_id for entry in mate.buffs] == [REVIVE_MARK]
    assert _events(_tick(engine), REVIVE_EVENT)
    assert not mate.is_dead and mate.attributes.health == 2000 and not mate.buffs


def test_dispel_skips_passive_listeners():
    """驱散增益只摘施放出来的条目，被动技能开场挂上的光环不摘。"""
    engine = _engine([_player(HERO, 0), _player(FOE, 1, skills=(PASSIVE,))])
    _apply(engine, FOE, FOE, DEFENSE_UP)
    _apply(engine, HERO, FOE, DISPEL_ALL_BUFFS)
    assert [entry.buff_table_id for entry in engine.actors[FOE].buffs] == [AURA]


# -- 下发裁剪 --------------------------------------------------------------------------------------


def test_snapshot_and_replay_hide_build_details():
    """配装强度只给本人：别人看不到技能等级与冷却，内部战斗属性谁都看不到；录像两样都不留。"""
    engine, foe = _duel(PVP, skills=(STRIKE,))
    hero = engine.actors[HERO]
    hero.combat.combo_rate = 5
    hero.skill_cooldown_rounds[STRIKE] = 2
    own, other = (engine.snapshot(0, viewer).actors[0] for viewer in (HERO, foe))
    assert own.actor_id == other.actor_id == HERO
    assert (dict(own.skill_ranks), dict(own.skill_cooldown_rounds)) == ({STRIKE: 1}, {STRIKE: 2})
    assert not other.skill_ranks and not other.skill_cooldown_rounds
    assert not own.HasField("combat") and not other.HasField("combat")

    recorded = engine.snapshot(0, unredacted=True)
    assert recorded.actors[0].HasField("combat") and recorded.actors[0].skill_ranks
    _strip_live(recorded)
    assert not recorded.actors[0].HasField("combat") and not recorded.actors[0].skill_ranks


# -- 怪物按入场等级缩放（第三轮首领试炼，第四轮加上护卫救援与野外） ------------------------------


def _trial_monster(*, level: int, kind: int = 1, difficulty: int = 1, scaled: int = 1, floor: int = 0):
    """用假表造一只 1000 血、100 力量的怪，返回开局时的（气血, 力量）。"""
    tables = BattleTables.__new__(BattleTables)
    tables.protocol = PROTOCOL
    tables.tables = {
        "Dungeon": {1: SimpleNamespace(
            monster=[900], boss_trial_kind=kind, difficulty=difficulty, scale_by_entry_level=scaled,
        )},
        "Monster": {900: SimpleNamespace(
            health=1000, strength=100, armor=0, resistance=0, critchance=0, speed=60, is_boss=1,
        )},
    }
    request = PROTOCOL.message("CreateBattleRequest", battle_config_id=1, players=[_player(HERO, 0, level=level)])
    if floor:
        request.players[0].tower_context.floor = floor
    monster, = tables.monsters(request)
    assert monster.max_health == monster.attributes.health
    return monster.attributes.health, monster.attributes.strength


@pytest.mark.parametrize(("level", "difficulty", "expected"), [
    (1, 1, (50, 8)), (3, 1, (170, 19)), (5, 1, (300, 30)), (12, 1, (820, 82)), (15, 1, (1000, 100)),
    (17, 1, (1170, 112)), (85, 1, (6800, 520)), (85, 2, (9180, 624)),
])
def test_monsters_scale_by_entry_level(level, difficulty, expected):
    """气血与力量按入场等级在锚点之间折线取值，困难再乘 135% / 120%；首领试炼、护卫救援（5）、野外（0）同一条曲线。"""
    for kind in (1, 5, 0):
        assert _trial_monster(level=level, difficulty=difficulty, kind=kind) == expected


@pytest.mark.parametrize("fields", [{"scaled": 0}, {"floor": 3}])
def test_entry_level_scaling_needs_the_dungeon_switch(fields):
    """没开开关、或走五行幻境自己的层数曲线时，都用表里原值。"""
    assert _trial_monster(level=5, **fields) == (1000, 100)


# -- 灵脉守卫开局 ----------------------------------------------------------------------------------


def test_siege_without_defenders_fights_the_guardian_template():
    """攻灵脉没有守方快照时，守方是副本模板里的镇守使；模板没有怪物组就拒绝开局。"""
    tables = ConfigTables()
    node = BattleNode(
        PROTOCOL, node_id=4, instance_id="battle-process", host="127.0.0.1", port=8000,
        ticket_secret=b"battle-ticket-keys-for-test-only", now_ms=lambda: 1_000, steady_ms=lambda: 1_000,
        on_outcome=lambda *_: None, tables=tables, fingerprint_mode="off",
    )

    def create(battle_id: int, config_id: int, *defenders):
        request = PROTOCOL.message(
            "CreateBattleRequest", battle_id=battle_id, battle_config_id=config_id, match_mode=GUILD_SIEGE, seed=1,
            deadline_ms=100_000, admit_before_ms=31_000, placement_operation_id=f"siege-{battle_id}",
            target_instance_id="battle-process", required_physical_region=1, outcome_protocol_version=1,
            players=[_player(HERO, 0), *defenders], activity_context=WAR_CONTEXT,
        )
        for player in request.players:
            player.routing.gate_instance_id = "gate-process"
            player.routing.scene_instance_id = "scene-process"
        return node.create(request).error_message.id

    def monsters(battle_id: int):
        return [
            (actor.monster_table_id, actor.max_health)
            for actor in node.rooms[battle_id].engine.actors.values() if actor.actor_type == 2
        ]

    assert create(1, 401) == 0
    assert monsters(1) == [(401, tables["Monster"].get(401).health)]
    assert create(2, 110) == 1002  # 110 是没配怪物组的副本
    assert create(3, 1, _player(FOE, 1)) == 0
    assert not monsters(3)  # 有守旗快照就是人打人，不再造怪
    # 这几个副本都没配回合上限，按时限算是 300 回合，帮战一律收到 20。
    assert [node.rooms[battle_id].engine.max_rounds for battle_id in (1, 3)] == [20, 20]


def test_guild_war_needs_its_context_and_ignores_the_bag():
    """帮战局没有帮会冻结的上下文不开局，结果没处可记；带着背包道具来的也用不了。"""
    for context in ({}, {"kind": 3}, {"kind": 1, "guild_war": {"attacker_guild_id": 9}}):
        with pytest.raises(BattleError):
            _engine([_player(HERO, 0), _player(FOE, 1)], mode=GUILD_WAR, activity_context=context)
    hero = _player(HERO, 0)
    hero.items.add(item_table_id=next(iter(ITEMS)), count=3)
    assert _engine([hero, _player(FOE, 1)]).items[HERO]
    assert not _engine([hero, _player(FOE, 1)], mode=GUILD_WAR).items[HERO]


# -- 直接伤害只有一条结算路径 ----------------------------------------------------------------------

BASIC = 0  # 占技能号的位置，表示普攻
PLAIN_STRIKE = _skill(10.0, battle_model=0, target_modes=(1,))  # 旧技能
MAGIC_STRIKE = _skill(400.0, physical=False, effects=(HIT,))
SWIFT_STRIKE = _skill(400.0, effects=(HIT,), initiative=1)
each_plain_strike = pytest.mark.parametrize(
    "skill_id", [BASIC, PLAIN_STRIKE, CLASS_STRIKE], ids=["basic", "legacy", "class"],
)


def _strike_duel(mode: int) -> tuple[TurnEngine, int]:
    """主角普攻、旧技能、职业技能都会，三样对人都落 100。"""
    return _duel(mode, skills=(PLAIN_STRIKE, CLASS_STRIKE), class_id=3, physical=390)


def _strike(engine: TurnEngine, skill_id: int, target: int):
    """主角打一下，返回这一下的伤害事件。"""
    turn = _cast(engine, HERO, skill_id, target) if skill_id else _attack(engine, HERO, target)
    event, = _events(turn, DAMAGE_EVENT)
    return event


@each_plain_strike
def test_plain_strikes_spend_opening_shield_before_health(skill_id):
    """普攻、旧技能、职业技能与配置化技能同一套落血：先过护盾再扣气血，打在护盾上也算有效贡献。"""
    engine, foe = _strike_duel(PVP)
    engine.add_opening_shield(foe, 800)
    event = _strike(engine, skill_id, foe)
    assert (event.value, event.absorbed) == (0, 100)
    assert engine.trial_tracker.effective_contribution_players == {HERO}

    # 50 点气血加 4 点护盾挡不住这一下；先把伤害截到 50 再过护盾的话，会剩 4 点气血活下来。
    engine, foe = _strike_duel(PVP)
    engine.add_opening_shield(foe, 4)
    engine.actors[foe].attributes.health = 50
    _strike(engine, skill_id, foe)
    assert engine.actors[foe].is_dead


@each_plain_strike
def test_escalation_boosts_plain_strikes(skill_id):
    """战意渐盛：起算回合起逐回合加层，普攻、旧技能、职业技能不例外。帮战第 12 回合起，每层 15%。"""
    engine, foe = _strike_duel(GUILD_WAR)
    engine.round_index = 13  # 第 2 层
    assert _strike(engine, skill_id, foe).value == 130
    assert engine.escalation_support_pct == 70


def test_polarity_boosts_each_damage_type_in_its_own_phase():
    """物法易势：物势、法势各两回合轮换，强势那一系的直接伤害 ×1.15；法势曾存成 0，等于没有易势。"""
    engine = _engine(
        [_player(HERO, 0, skills=(STRIKE, MAGIC_STRIKE)), _player(FOE, 1)], mode=CHALLENGE,
        custom_duel_rules={"enable_polarity_rotation": True},
    )
    hits = {}
    for round_index in range(1, 5):
        engine.round_index = round_index
        engine.encounter.update_polarity_for_round()
        for skill_id in (STRIKE, MAGIC_STRIKE):
            hits[engine.encounter.active_polarity, skill_id] = _strike(engine, skill_id, FOE).value
    assert hits == {
        (POLARITY_PHYSICAL, STRIKE): 115, (POLARITY_PHYSICAL, MAGIC_STRIKE): 100,
        (POLARITY_MAGIC, STRIKE): 100, (POLARITY_MAGIC, MAGIC_STRIKE): 115,
    }


def test_counter_attack_is_mirror_damage():
    """反击的伤害来源记作镜像：首领规则、五行派生与试炼统计只认主动打出的那一下。"""
    engine = _engine([_player(HERO, 0, physical=390), _player(FOE, 1, physical=390)])
    engine.actors[FOE].combat.counter_rate = 100
    hits = _events(_attack(engine, HERO, FOE), DAMAGE_EVENT)
    assert [(hit.source_id, hit.value, hit.hit_kind, hit.damage_origin) for hit in hits] == [
        (HERO, 100, 0, BattleDamageOrigin.DIRECT), (FOE, 100, 2, BattleDamageOrigin.MIRROR),
    ]


def test_configured_skill_initiative_moves_first():
    """技能表填了先手的配置化技能，和职业技能一样抢在前面出手。"""
    engine = _engine([_player(HERO, 0, speed=10, skills=(SWIFT_STRIKE,)), _player(FOE, 1)])
    engine.pending[HERO] = _skill_action(SWIFT_STRIKE, FOE)
    engine.resolve()
    assert engine.last_action_order == [HERO, FOE]


def test_potion_ignores_the_support_bonus():
    """风扬阵的治疗 +4% 只给技能治疗，喝药按表里的数值回。"""
    drinker = _player(HERO, 0, health=5_000, formation_id=3)
    drinker.items.add(item_table_id=POTION, count=1)
    engine = _engine([drinker, _player(FOE, 1)])
    turn = _act(engine, HERO, PROTOCOL.message("BattleAction", action_type=4, item_table_id=POTION))
    assert [event.value for event in _events(turn, ITEM_EVENT)] == [100]


# -- 有效贡献：伤害、治疗、护盾吸收、控制、驱散，真生效才算 ----------------------------------------

LEGACY_SLOW = _buff(BattleEffectOp.NONE, buff_type=13, duration_rounds=2)
LEGACY_STUN = _buff(BattleEffectOp.NONE, buff_type=30, duration_rounds=2)
LEGACY_BURN = _buff(BattleEffectOp.NONE, buff_type=51, duration_rounds=2, interval_rounds=1, interval_damage=200.0)
LEGACY_REGEN = _buff(
    BattleEffectOp.NONE, buff_type=40, duration_rounds=2, interval_rounds=1, health_regeneration=lambda *_: 200.0,
)


@pytest.mark.parametrize(("roll", "landed"), [(0.0, True), (0.9, False)])
def test_control_contributes_only_when_it_lands(roll, landed):
    """整局只放控制：挂上才算有效贡献，被抵抗不算。"""
    engine, target = _duel(PVP)
    engine.rng.unit = lambda: roll
    _apply(engine, HERO, target, LIKELY_SEAL)
    assert (HERO in engine.trial_tracker.effective_contribution_players) is landed


def test_shield_contributes_once_it_absorbs_damage():
    """整局只给护盾：光挂着不算，真挡下伤害才算给盾的人的贡献。"""
    engine = _engine([_player(HERO, 0), _player(MATE, 0), _player(FOE, 1, physical=390)])
    contributors = engine.trial_tracker.effective_contribution_players
    _apply(engine, HERO, MATE, BIG_SHIELD)
    assert not contributors
    _attack(engine, FOE, MATE)
    assert contributors == {HERO, FOE}


@pytest.mark.parametrize(("state", "holder", "shield", "applied", "ticked"), [
    (LEGACY_SLOW, FOE, 0, False, False),
    (LEGACY_STUN, FOE, 0, True, True),
    (LEGACY_BURN, FOE, 0, False, True),
    (LEGACY_BURN, FOE, 800, False, True),  # 跳伤全被开局护盾接住也算
    (LEGACY_REGEN, HERO, 0, False, True),
])
def test_legacy_state_contributes_only_when_it_takes_effect(state, holder, shield, applied, ticked):
    """旧式状态同一口径：光挂上增益减益不算，控住敌人、跳出伤害或治疗才算。"""
    engine, _ = _duel(PVP, health=5_000)
    engine.add_opening_shield(holder, shield)
    contributors = engine.trial_tracker.effective_contribution_players
    engine.effects.add(engine.actors[holder], state, HERO, _turn(), 1, 0)
    assert (HERO in contributors) is applied
    engine.effects.tick(engine.actors[holder], _turn(), 1)
    assert (HERO in contributors) is ticked


# -- 试炼誓约与五行幻境奇策 ------------------------------------------------------------------------

SEAL_CARRIER = _buff(
    BattleEffectOp.MODIFIER, modifier_stat=BattleModifier.DEFENSE, config_duration_rounds=3, sub_buffs=(SEAL,),
)
CONTROL_WARD = _buff(
    BattleEffectOp.MODIFIER, modifier_stat=BattleModifier.DEFENSE, config_duration_rounds=3,
    immune_tags=frozenset({"Control"}),
)
TAGGED_SEAL = _buff(
    BattleEffectOp.CONTROL, state_kind=BattleStateKind.SEAL_ACTIVE, application_chance=0.8, config_duration_rounds=2,
    tags=frozenset({"Control"}),
)
SMALL_SHIELD = _buff(BattleEffectOp.SHIELD, flat_value=500.0, config_duration_rounds=3)
RESTORE_MANA = _buff(BattleEffectOp.RESTORE_MANA, flat_value=1_000.0)
COOLDOWN_STRIKES = [_skill(400.0, effects=(HIT,), cooldown_rounds=rounds) for rounds in (1, 2, 3)]
COOLDOWN_CLASS_STRIKES = [
    _class_skill(10.0, physical=True, target_team=1, cooldown_rounds=rounds) for rounds in (1, 2, 3)
]
WATER_BOONS = (BOON_WATER_FREE_FIRST_CAST, BOON_WATER_EXTEND_CONTROL, BOON_WATER_SKILL_ECHO)


def _realm(*boons: int, monsters=(), boss_trial_kind: int = 0, **hero) -> TurnEngine:
    """五行幻境 V2 第 1 关：主角带指定奇策；怪物气血按关卡折成 8200，不还手也不减伤。"""
    player = _player(HERO, 0, **hero)
    player.tower_context.CopyFrom(PROTOCOL.message(
        "WuxingTowerBattleContext", week_key=202648, run_id=19, floor=1, realm_version=WUXING_REALM_V2_VERSION,
        node_kind=REALM_NODE_NORMAL, active_sigil_ids=boons,
    ))
    return _engine([player], mode=PVE, monsters=monsters or [_monster()], boss_trial_kind=boss_trial_kind)


@pytest.mark.parametrize(("vows", "states"), [(0, [SEAL_CARRIER, SEAL]), (VOW_BAN_CONTROL, [SEAL_CARRIER])])
def test_ban_control_vow_blocks_control_carried_by_a_child_effect(vows, states):
    """誓约「禁控硬破」：子效果带出的控制不经过选技能，施加时也要拦下；带它的那条效果照挂。"""
    engine = _engine(
        [_player(HERO, 0)], mode=PVE, monsters=[_monster(is_boss=True)], boss_trial_kind=BOSS_TRIAL_KIND_BREAK_REJUV,
        trial_context={"challenge_vow_mask": vows},
    )
    engine.rng.unit = _lowest_roll
    _apply(engine, HERO, MONSTER, SEAL_CARRIER)
    assert [entry.buff_table_id for entry in engine.actors[MONSTER].buffs] == states


@pytest.mark.parametrize(("warded", "roll", "remain", "next_hit"), [
    (False, 0.0, [3], 400),  # 挂上：2 回合延成 3 回合
    (False, 0.9, [], 472),  # 被抵抗：改挂易伤，+18%
    (True, 0.0, [], 472),  # 目标免疫：不掷骰，同样改挂易伤
])
def test_extend_control_boon_lengthens_control_or_marks_the_target(warded, roll, remain, next_hit):
    """622 寒渊延控：配置化控制多持续 1 回合，没挂上就让目标 2 回合内多受 18% 直伤。"""
    engine = _realm(BOON_WATER_EXTEND_CONTROL, skills=(STRIKE,))
    engine.rng.unit = lambda: roll
    if warded:
        _apply(engine, MONSTER, MONSTER, CONTROL_WARD)
    _apply(engine, HERO, MONSTER, TAGGED_SEAL)
    buffs = engine.actors[MONSTER].buffs
    assert [entry.remain_rounds for entry in buffs if entry.buff_table_id == TAGGED_SEAL] == remain
    assert _strike(engine, STRIKE, MONSTER).value == next_hit


def test_shield_skill_empowers_only_the_next_hit():
    """612 灵露蓄势：技能给的护盾也算「获得护盾」，下一次直击 +20%，只一次。"""
    engine = _realm(BOON_WOOD_HEAL_EMPOWER, skills=(STRIKE,))
    _apply(engine, HERO, HERO, BIG_SHIELD)
    assert [_strike(engine, STRIKE, MONSTER).value for _ in range(2)] == [480, 400]


def test_shield_break_boons_judge_each_shield_by_its_capacity():
    """601 / 631：打碎任意一面护盾就算破盾，爆炎按这一面的上限 30% 算，后面还有整面护盾也一样。"""
    engine = _realm(
        BOON_METAL_BREAK_REFUND, BOON_FIRE_SHIELD_BLAST, monsters=[_monster(), _monster()], skills=(STRIKE,),
    )
    attributes = engine.actors[HERO].attributes
    attributes.mana = 1_000
    for shield in (SMALL_SHIELD, BIG_SHIELD):
        _apply(engine, MONSTER, MONSTER, shield)
    first, second = (_events(_cast(engine, HERO, STRIKE, MONSTER), DAMAGE_EVENT) for _ in range(2))
    assert [(hit.target_id, hit.value, hit.absorbed) for hit in first] == [(MONSTER, 0, 400)]
    # 第二下打碎 500 的那面：爆炎 150 真伤打全体，再补一记 60% 威力的斩击（没有攻击力，保底 1 点）
    assert [(hit.target_id, hit.value) for hit in second] == [
        (MONSTER, 0), (MONSTER, 150), (MONSTER + 1, 150), (MONSTER, 1),
    ]
    assert attributes.mana == 6_000  # 返还 50% 最大法力


@pytest.mark.parametrize(("shield", "blasts"), [(SMALL_SHIELD, [(HERO, MONSTER, 150)]), (MANA_SHIELD, [])])
def test_own_shield_break_blasts_enemies_but_mana_shield_does_not(shield, blasts):
    """631：己方护盾被怪物打碎同样引爆；法力护盾不是护盾，挡下伤害也不算破盾。"""
    engine = _realm(BOON_FIRE_SHIELD_BLAST)
    engine.actors[MONSTER].physical_attack = 790
    _apply(engine, HERO, HERO, shield)
    hit, *procs = _events(_attack(engine, MONSTER, HERO), DAMAGE_EVENT)
    assert hit.absorbed > 0
    assert [(proc.source_id, proc.target_id, proc.value) for proc in procs] == blasts


def test_breaking_the_boss_barrier_counts_as_a_shield_break():
    """601：灵障首领的灵障也是护盾，打碎它同样返还 50% 最大法力。"""
    engine = _realm(
        BOON_METAL_BREAK_REFUND, monsters=[_monster(is_boss=True)], boss_trial_kind=BOSS_TRIAL_KIND_BARRIER,
        skills=(STRIKE,),
    )
    engine.encounter.boss_barrier_shield = engine.encounter.boss_barrier_shield_capacity = 300
    engine.actors[HERO].attributes.mana = 1_000
    _cast(engine, HERO, STRIKE, MONSTER)
    assert engine.actors[HERO].attributes.mana == 6_000


@pytest.mark.parametrize(("boons", "reflected"), [((), 200), ((BOON_EARTH_DOUBLE_REFLECT,), 400)])
def test_double_reflect_boon_covers_equipment_reflect(boons, reflected):
    """641 镇岳倍反：装备反震率弹回去的那一下也翻倍，不只是奇策自带的反震。"""
    engine = _realm(*boons)
    engine.actors[HERO].combat.reflect_rate = 100
    engine.actors[MONSTER].physical_attack = 390
    hits = _events(_attack(engine, MONSTER, HERO), DAMAGE_EVENT)
    assert [hit.value for hit in hits if hit.damage_origin == BattleDamageOrigin.REFLECT] == [reflected]


def test_skill_echo_counts_casts_instead_of_hits():
    """623 镜花水月按出手次数数：群攻打中两个也只算一次，第 3 次出手的每下命中都连发 55%。"""
    engine = _realm(BOON_WATER_SKILL_ECHO, monsters=[_monster(), _monster()], skills=(SWEEP,))
    values = []
    for round_index in range(1, 4):
        engine.round_index = round_index
        values.append([hit.value for hit in _events(_cast(engine, HERO, SWEEP, MONSTER), DAMAGE_EVENT)])
    assert values == [[400, 400], [400, 400], [400, 220, 400, 220]]


@pytest.mark.parametrize(("boons", "configured", "class_skills", "restored"), [
    ((), [1, 2, 3], [2, 3, 4], 1_000), (WATER_BOONS, [1, 1, 2], [2, 2, 3], 1_300),
])
def test_water_resonance_shortens_cooldowns_and_boosts_mana_regen(boons, configured, class_skills, restored):
    """3 水共鸣：冷却在挂上时少 1 回合（最低 1 回合，职业技能照旧多存 1 回合），法力回复 +30%。"""
    engine = _realm(*boons, skills=(*COOLDOWN_STRIKES, *COOLDOWN_CLASS_STRIKES), class_id=3)
    hero = engine.actors[HERO]
    for skill_id in (*COOLDOWN_STRIKES, *COOLDOWN_CLASS_STRIKES):
        _cast(engine, HERO, skill_id, MONSTER)
    assert [hero.skill_cooldown_rounds[skill_id] for skill_id in COOLDOWN_STRIKES] == configured
    assert [hero.skill_cooldown_rounds[skill_id] for skill_id in COOLDOWN_CLASS_STRIKES] == class_skills
    hero.attributes.mana = 1_000
    _apply(engine, HERO, HERO, RESTORE_MANA)
    assert hero.attributes.mana == 1_000 + restored


def _suffer_periodic_damage(engine: TurnEngine) -> None:
    _apply(engine, MONSTER, HERO, FLAT_BURN)
    _tick(engine)


def _suffer_legacy_burn(engine: TurnEngine) -> None:
    engine.effects.add(engine.actors[HERO], LEGACY_BURN, MONSTER, _turn(), 1, 0)
    engine.effects.tick(engine.actors[HERO], _turn(), 1)


def _pay_health(engine: TurnEngine) -> None:
    _cast(engine, HERO, BLOOD_STRIKE, MONSTER)


@pytest.mark.parametrize("lose_health", [_suffer_periodic_damage, _suffer_legacy_burn, _pay_health])
def test_clutch_shield_triggers_on_any_health_loss(lose_health):
    """642 绝境磐石：首次跌破 35% 就给 25% 最大气血的护盾，持续伤害、旧式灼烧、自己付出的气血都算。"""
    engine = _realm(BOON_EARTH_CLUTCH_SHIELD, skills=(BLOOD_STRIKE,), health=3_600)
    lose_health(engine)
    assert engine.tournament_earth_shield_of(HERO) == 2_500


# -- 守旗阵托管的旧快照 ----------------------------------------------------------------------------


@pytest.mark.parametrize("hosted", [True, False])
def test_stale_equipment_only_stops_a_live_player(hosted):
    """守旗阵的装备快照对不上现在的规则：不带装备照常上阵；真人的快照取自这一刻，对不上就拒绝开局。"""
    guard = _player(FOE, 1)
    guard.ai_controlled = hosted
    guard.equipment_effects.artifacts.add(effect_id=1)  # 没有道具号的法宝
    players = [_player(HERO, 0), guard]
    if hosted:
        assert not _engine(players, mode=GUILD_SIEGE).actors[FOE].HasField("equipment_effects")
    else:
        with pytest.raises(BattleError):
            _engine(players, mode=GUILD_SIEGE)


def test_stale_garrison_pets_give_way():
    """守旗阵旧快照里的灵宠：和真人的重号、托管之间重号、已不归本人的都不上场，也不占阵位。"""
    guards = [
        _player(FOE, 1, pets=[_pet(7, FOE)]),
        _player(FOE2, 1, pets=[_pet(8, FOE2)]),
        _player(FOE3, 1, pets=[_pet(8, FOE3), _pet(9, HERO), _pet(10, FOE3)]),
    ]
    for guard in guards:
        guard.ai_controlled = True
    engine = _engine([_player(HERO, 0, pets=[_pet(7, HERO)]), *guards], mode=GUILD_SIEGE)
    pets = [actor for actor in engine.actors.values() if actor.pet_id]
    assert [(pet.owner_player_id, pet.pet_id, pet.formation_slot) for pet in pets] == [
        (HERO, 7, 1), (FOE2, 8, 3), (FOE3, 10, 4),
    ]


def test_live_players_may_not_share_a_pet():
    """真人快照里灵宠重号说明数据坏了，拒绝开局。"""
    with pytest.raises(BattleError):
        _engine([_player(HERO, 0, pets=[_pet(7, HERO)]), _player(FOE, 1, pets=[_pet(7, FOE)])])


# -- 指令归属、就绪与自动 --------------------------------------------------------------------------


def _order(actor_id: int = 0, *, action_type: int = 1, round_index: int = 1):
    """客户端提交的一条行动指令，默认是第 1 回合的普攻。"""
    return PROTOCOL.message(
        "SubmitBattleActionRequest", actor_id=actor_id, round_index=round_index, action={"action_type": action_type},
    )


@pytest.mark.parametrize(("order", "commanded"), [
    (_order(round_index=0), HERO),  # 老客户端指挥人物，单位号和回合号都不带
    (_order(PET), PET),
    (_order(PET, round_index=0), 0),  # 指挥宝宝必须带回合号
    (_order(PET, round_index=2), 0),  # 上下回合的指令不认
    (_order(PET, action_type=4), 0),  # 宝宝只能普攻、放技能、防御
    (_order(PET + 1), 0),  # 队友的宝宝
    (_order(MATE), 0),
])
def test_orders_only_reach_own_units(order, commanded):
    """一条指令只能指挥本人和本人的宝宝，同队也不行。"""
    engine = _engine([
        _player(HERO, 0, pets=[_pet(1, HERO)]), _player(MATE, 0, pets=[_pet(2, MATE)]), _player(FOE, 1),
    ])
    unit = engine.commanded_actor(HERO, order)
    assert (unit.actor_id if unit is not None else 0) == commanded


def test_round_waits_for_commanded_units_only():
    """就绪只等玩家和会放技能的宝宝；主人倒下后他的宝宝照样要等、照样归他指挥。"""
    engine = _engine([
        _player(HERO, 0, pets=[_pet(1, HERO, skills=(STRIKE,))]), _player(MATE, 0, pets=[_pet(2, MATE)]), _player(FOE, 1),
    ])
    assert engine.pending_actor_ids() == [HERO, MATE, FOE, PET]
    _kill(engine, HERO)
    engine.pending[FOE] = _attack_action(MATE)
    assert engine.pending_actor_ids() == [MATE, PET]
    assert engine.commanded_actor(HERO, _order(PET)) is engine.actors[PET]


def test_auto_switch_carries_skilled_pets_along():
    """主人开关自动，会放技能的宝宝跟着切；没技能的宝宝本来就一直自动。"""
    engine = _engine([
        _player(HERO, 0, pets=[_pet(1, HERO, skills=(STRIKE,)), _pet(2, HERO)]), _player(FOE, 1),
    ])

    def flags():
        return [engine.actors[unit].is_auto for unit in (HERO, PET, PET + 1)]

    assert flags() == [False, False, True]
    for enabled in (True, False):
        assert engine.set_auto(HERO, enabled) == 0
        assert flags() == [enabled, enabled, True]


def test_auto_switch_is_refused_when_it_cannot_apply():
    """倒下的回 1009；守旗阵托管快照、不在场的人、已分胜负回 1005。"""
    guard = _player(FOE2, 1)
    guard.ai_controlled = True
    engine = _engine([_player(HERO, 0), _player(FOE, 1), guard], mode=GUILD_SIEGE)
    _kill(engine, FOE)
    assert [engine.set_auto(player_id, True) for player_id in (FOE, FOE2, FOE3)] == [1009, 1005, 1005]
    engine.outcome = 1
    assert engine.set_auto(HERO, True) == 1005


# -- 临阵唤灵 --------------------------------------------------------------------------------------

SUMMON = PROTOCOL.message("BattleAction", action_type=8, summon_pet_id=2)


def _ladder_duel(*reserve_skills: int, **hero) -> TurnEngine:
    """排位一对一：双方各带一只宝宝，主角另有 2 号备选；变阵已锁定，正是能唤灵的第 2 回合。"""
    player = _player(HERO, 0, pets=[_pet(1, HERO, speed=1)], **hero)
    player.standby_pets.add().CopyFrom(_pet(2, HERO, skills=reserve_skills))
    engine = _engine([player, _player(FOE, 1, pets=[_pet(3, FOE)])], ranked_context={"season_id": 1})
    assert engine.set_auto(HERO, True) == 1006  # 变阵期间没有回合可托管
    assert engine.finalize_prep_phase()
    engine.round_index = 2
    return engine


@pytest.mark.parametrize(("skills", "owner_auto", "pet_auto"), [
    ((STRIKE,), False, False), ((STRIKE,), True, True), ((), False, True),
])
def test_summoned_pet_takes_the_old_place_and_the_owners_auto_switch(skills, owner_auto, pet_auto):
    """新宝宝占旧宝宝的次序与阵位；会放技能的跟主人此刻的自动开关走，没技能的一直自动。"""
    engine = _ladder_duel(*skills)
    assert engine.set_auto(HERO, owner_auto) == 0
    slot = engine.actors[PET].formation_slot
    event, = _events(_act(engine, HERO, SUMMON), SUMMON_PET_EVENT)
    assert event.target_id == PET + 2 and list(engine.actors) == [HERO, FOE, PET + 2, PET + 1]
    summoned = engine.actors[PET + 2]
    assert (summoned.pet_id, summoned.formation_slot, summoned.is_auto) == (2, slot, pet_auto)


def test_summoning_before_the_old_pet_has_moved():
    """主人先手换下还没出手的旧宝宝：它这一手作废，新宝宝当回合不插队，回合照常走完。"""
    engine = _ladder_duel(speed=1_000)
    engine.pending[HERO] = SUMMON
    turn = engine.resolve()
    assert engine.last_action_order == [HERO, FOE, PET + 1, PET]
    assert not {PET, PET + 2} & {event.source_id for event in turn.events}
    assert engine.round_index == 3 and PET not in engine.actors


# -- 排位有效参与 ----------------------------------------------------------------------------------


@pytest.mark.parametrize(("entered", "auto", "operable", "manual", "counts"), [
    (False, False, True, False, False),  # 没进过房
    (True, False, True, False, False),  # 进了房却一直发呆
    (True, True, True, False, True),  # 主动开了自动
    (True, False, False, False, True),  # 整局没轮到过能行动的回合
    (True, False, True, True, True),  # 亲手下过令
])
def test_ranked_participation(entered, auto, operable, manual, counts):
    """有效参与：亲手下过令，或人在房里且开过自动、整局没机会行动；一回合都没打完、逃跑的不算。"""
    engine, _ = _duel(PVP)
    tracker = engine.trial_tracker
    for happened, players in (
        (entered, tracker.entered_players), (auto, tracker.explicit_auto_players),
        (operable, tracker.had_operable_turn_players),
    ):
        if happened:
            players.add(HERO)
    if manual:
        tracker.record_manual_action(HERO, 1)
    assert not tracker.did_participate(HERO)
    engine.round_index = 2
    assert tracker.did_participate(HERO) is counts
    engine.actors[HERO].fled = True
    assert not tracker.did_participate(HERO)


# -- 下发给本人的提示：技能灰显、文字令牌、加成明细 ------------------------------------------------

DISMISS_CAST = _skill(effects=(DISMISS,))
HEAL_UP, SMALL_HEAL_UP, HEAL_DOWN = (
    _buff(BattleEffectOp.MODIFIER, modifier_stat=BattleModifier.OUTGOING_HEAL, ratio=ratio, config_duration_rounds=3)
    for ratio in (0.2, 0.15, -0.1)
)


def test_block_reasons_are_private_and_explain_themselves():
    """技能灰显：冷却、全场没有合法目标各有原因，只告诉主人；被冻住全部锁定，分出胜负后不再提示。"""
    engine = _engine([
        _player(HERO, 0, skills=(STRIKE, QUICK_STRIKE, DISMISS_CAST), pets=[_pet(1, HERO, skills=(QUICK_STRIKE,))]),
        _player(FOE, 1),
    ])
    engine.rng.unit = _lowest_roll
    for unit in (HERO, PET):
        engine.actors[unit].skill_cooldown_rounds[QUICK_STRIKE] = 1

    def reasons(viewer: int, unit: int = HERO) -> dict:
        actor = next(actor for actor in engine.snapshot(0, viewer).actors if actor.actor_id == unit)
        return dict(actor.skill_block_reasons)

    assert reasons(HERO) == {QUICK_STRIKE: SkillBlockReason.COOLDOWN, DISMISS_CAST: SkillBlockReason.NO_TARGET}
    assert reasons(HERO, PET) == {QUICK_STRIKE: SkillBlockReason.COOLDOWN}
    assert not any(reasons(viewer, unit) for viewer in (0, FOE) for unit in (HERO, PET))
    _apply(engine, FOE, HERO, FREEZE)
    assert reasons(HERO) == dict.fromkeys((STRIKE, QUICK_STRIKE, DISMISS_CAST), SkillBlockReason.ACTION_LOCKED)
    engine.outcome = 1
    assert not reasons(HERO)


def test_unnamed_units_are_sent_as_text_tokens():
    """没起名的宝宝、能捉的野怪发灵宠表令牌，其余怪物发兜底名令牌，由客户端按语种显示；起过名就发原名。"""
    named = _pet(2, HERO)
    named.pet_name = "小绛铃"
    engine = _engine([_player(HERO, 0, pets=[_pet(1, HERO), named]), _player(FOE, 1)])
    assert [engine.actors[unit].name for unit in (PET, PET + 1)] == [encode_table("Pet", 1, "name"), "小绛铃"]

    tables = ConfigTables()
    battle_tables = BattleTables(PROTOCOL, tables)
    wild = next(row for row in tables["Monster"].rows() if row.capture_rate)
    names = {}
    for allowed in (1, 0):
        dungeon = next(row for row in tables["Dungeon"].rows() if row.allow_pet_capture == allowed)
        request = PROTOCOL.message("CreateBattleRequest", battle_config_id=dungeon.id, match_mode=PVE)
        monster = battle_tables.monster_actor(request, wild.id, 30)
        names[bool(monster.capture_pet_table_id)] = monster.name
    assert names == {
        True: encode_table("Pet", wild.capture_pet_table_id, "name"), False: encode(_TEXT_MONSTER_FALLBACK_NAME),
    }


@pytest.mark.parametrize(("listed", "complete"), [(3_200, True), (3_000, False)])
def test_support_breakdown_adds_up_and_matches_the_real_heal(listed, complete):
    """加成明细只给本人：装备 32% + 最强增益 20% + 减益 -10% = 42%，预览 600 × 1.42，与真放出来的一样。

    装备词条的明细和总数对不上时只标不完整，总加成照算。
    """
    healer = _player(HERO, 0, skills=(SHARED_MEND,))
    healer.equipment_effects.CopyFrom(PROTOCOL.message(
        "EquipmentEffects", outgoing_heal_bps=3_200, shield_capacity_bps=2_500, support_sources_complete=True,
        support_sources=[
            {"kind": 1, "item_id": 1, "affix_id": affix, "effect_kind": kind, "raw_bonus_bps": bps,
             "effective_bonus_bps": bps}
            for affix, kind, bps in ((1, 1, listed), (2, 2, 2_500))
        ],
    ))
    engine = _engine([healer, _player(MATE, 0, health=5_000), _player(FOE, 1)])
    for buff_id in (HEAL_UP, SMALL_HEAL_UP, HEAL_DOWN):
        _apply(engine, HERO, HERO, buff_id)
    summary = engine.snapshot(0, HERO).actors[0].support_effects
    assert (summary.healing.complete, summary.shield.complete) == (complete, complete)
    assert (summary.healing.total_bonus_bps, summary.shield.total_bonus_bps) == pytest.approx((4_200, 2_500))
    preview, = summary.previews
    assert (preview.skill_table_id, preview.effect_kind, preview.base_value, preview.reference_value) == (
        SHARED_MEND, 1, 600, 852,
    )
    heal, = _events(_cast(engine, HERO, SHARED_MEND, MATE), HEAL_EVENT)
    assert heal.value == preview.reference_value
    for viewer in (0, MATE, FOE):
        assert not any(actor.HasField("support_effects") for actor in engine.snapshot(0, viewer).actors
                       if actor.actor_id != viewer)


# -- 首领试炼 --------------------------------------------------------------------------------------

WOUND = _buff(
    BattleEffectOp.MODIFIER, modifier_stat=BattleModifier.INCOMING_HEAL, ratio=-0.5, config_duration_rounds=3,
)


def _trial(kind: int, *, difficulty: int = 1, **fields) -> tuple[TurnEngine, object]:
    """单人首领试炼：一名没有攻击力的首领带一名护卫，返回（引擎, 首领）。"""
    engine = _engine(
        [_player(HERO, 0)], mode=PVE, monsters=[_monster(is_boss=True), _monster()], boss_trial_kind=kind, **fields,
    )
    engine.encounter.battle_difficulty = difficulty
    engine.rng.unit = _lowest_roll
    return engine, engine.actors[MONSTER]


def _announce_then_execute(engine: TurnEngine, announced: int):
    """第 `announced` 回合出预告、下一回合执行，返回执行那一回合的结果。"""
    engine.round_index = announced
    engine.encounter.refresh_encounter_telegraphs()
    engine.round_index += 1
    turn = _turn()
    engine.encounter.execute_slow_and_guardian_actions(turn)
    return turn


@pytest.mark.parametrize(("resist", "mana", "text"), [
    (100, 10_000, BattleText.TELEGRAPH_SHACKLE_RESISTED), (0, 8_500, BattleText.TELEGRAPH_SHACKLE_EXECUTED),
])
def test_soul_shackle_can_be_resisted(resist, mana, text):
    """缚灵锁脉先掷抵抗：抗住不扣蓝、记一次抗控；没抗住扣 15% 最大法力。"""
    engine, _ = _trial(BOSS_TRIAL_KIND_VENOM)
    hero = engine.actors[HERO]
    hero.combat.resist_forget = resist
    turn = _announce_then_execute(engine, 1)
    assert hero.attributes.mana == mana
    assert bool(_events(turn, RESIST_EVENT)) is bool(resist)
    assert (HERO in engine.trial_tracker.anti_control_or_season_skill_players) is bool(resist)
    assert encode(text) in [entry.label for entry in turn.resolved_telegraphs]


@pytest.mark.parametrize(("hinder", "healed", "disheartened"), [((), 800, 0), ((WOUND,), 400, 4)])
def test_rejuvenation_under_a_heal_wound_disheartens_the_boss(hinder, healed, disheartened):
    """回春护卫给首领回 8%：首领带着受疗降低时按折后回血，并且颓势到下一回合。"""
    engine, boss = _trial(BOSS_TRIAL_KIND_BREAK_REJUV)
    boss.attributes.health = 5_000
    for buff_id in hinder:
        _apply(engine, HERO, MONSTER, buff_id)
    _announce_then_execute(engine, 2)
    assert boss.attributes.health == 5_000 + healed
    assert engine.encounter.boss_disheartened_until_round == disheartened


@pytest.mark.parametrize(("states", "left"), [
    ((LEGACY_BURN, POISON_DOT), [LEGACY_BURN]), ((LEGACY_BURN,), []), ((DEFENSE_UP,), [DEFENSE_UP]),
])
def test_advanced_rejuvenation_cleanses_one_debuff(states, left):
    """进阶回春回 10% 再净化一项：先摘配置化减益，没有再摘旧式减益，增益不碰。"""
    engine, boss = _trial(BOSS_TRIAL_KIND_BREAK_REJUV, difficulty=2)
    boss.attributes.health = 5_000
    for buff_id in states:
        if buff_id == LEGACY_BURN:
            engine.effects.add(boss, buff_id, HERO, _turn(), 1, 0)
        else:
            _apply(engine, HERO, MONSTER, buff_id)
    _announce_then_execute(engine, 1)
    assert boss.attributes.health == 6_000
    assert [entry.buff_table_id for entry in boss.buffs] == left


@pytest.mark.parametrize(("hinder", "health", "phase"), [(0, 5_200, 1), (SEAL, 4_800, 2), (WOUND, 4_800, 2)])
def test_wood_affix_heals_before_phase_two_is_judged(hinder, health, phase):
    """木周第 2 回合末首领先回 4% 再判破釜：从 48% 回到 52% 就不进二阶段；控住或压住受疗就回不上来。"""
    engine, boss = _trial(BOSS_TRIAL_KIND_BREAK_REJUV, boss_weekly_affix_id=2)
    boss.attributes.health = 4_800
    if hinder:
        _apply(engine, HERO, MONSTER, hinder)
    engine.round_index = 2
    engine.encounter.process_boss_trial_round_end(_turn(), 1)
    assert (boss.attributes.health, engine.encounter.boss_phase) == (health, phase)


# -- 捕捉野外灵宠 ----------------------------------------------------------------------------------


def _capture_action(target: int):
    return PROTOCOL.message("BattleAction", action_type=6, target_id=target)


def _hunt(*, slots: int = 1, monster=None) -> TurnEngine:
    """两名猎手各有 `slots` 个空宠位，对面两只能捉成 6 号灵宠的怪，满血捕捉率 25%。"""
    hunters = [_player(player_id, 0) for player_id in (HERO, MATE)]
    for hunter in hunters:
        hunter.pet_capture_slots = slots
    wild = {"capture_pet_table_id": 6, "capture_min_level": 30} | (monster or {})
    return _engine(hunters, mode=PVE, monsters=[_monster(**wild), _monster(**wild)], capture_rates={900: 2_500})


@pytest.mark.parametrize(("health", "roll", "caught"), [
    (10_000, 0.24, True), (10_000, 0.26, False), (5_000, 0.49, True), (5_000, 0.51, False),
])
def test_capture_gets_easier_as_the_monster_weakens(health, roll, caught):
    """满血按表上的 25%，掉一半血翻倍；捉到的离场并记在捕捉者名下，没捉到的继续打。"""
    engine = _hunt()
    engine.rng.unit = lambda: roll
    target = engine.actors[MONSTER]
    target.attributes.health = health
    event, = _events(_act(engine, HERO, _capture_action(MONSTER)), CAPTURE_EVENT)
    assert (event.success, event.value) == (caught, 6)
    assert (target.fled, target.captured_by_player_id) == (caught, HERO if caught else 0)
    assert engine.captured_pets == ({HERO: [6]} if caught else {})


@pytest.mark.parametrize(("setup", "code"), [
    ({}, 0), ({"slots": 0}, 1005), ({"monster": {"capture_pet_table_id": 0}}, 1005),
    ({"monster": {"capture_min_level": 31}}, 1005),
])
def test_capture_needs_a_free_slot_and_a_catchable_monster(setup, code):
    """没有空宠位、怪物不能捉、等级不够都在提交时拒绝。"""
    engine = _hunt(**setup)
    assert engine.validate(engine.actors[HERO], _capture_action(MONSTER)) == code


def test_contested_capture_fails_without_retargeting():
    """同一回合被队友先捉走：这一手照样用掉，不改捉别的；自己宠位用完也不能再捉。"""
    engine = _hunt()
    engine.rng.unit = _lowest_roll
    outcomes = [
        _events(_act(engine, hunter, _capture_action(MONSTER)), CAPTURE_EVENT)[0].success for hunter in (HERO, MATE)
    ]
    assert outcomes == [True, False] and engine.captured_pets == {HERO: [6]}
    assert not engine.actors[MONSTER + 1].fled
    assert [engine.validate(engine.actors[hunter], _capture_action(MONSTER + 1)) for hunter in (HERO, MATE)] == [1005, 0]
