"""公平局的竞技快照：战斗数值全部来自论剑预设，不看玩家自己的装备、等级、技能和宝宝。

对照 C++ ``ranked_preset_rules.h`` 与 ``BuildCompetitiveBattleSnapshot``。属性公式直接用 ``scene_stats``，
这里只负责拼出「参考职业、竞技等级、预设加点」的角色和宝宝。
"""

import logging

from ..data.asset_inventory import FEATURE_UNAVAILABLE, INVALID, INVALID_DATA
from ..data.attribute_allocation import total_points
from ..data.ranked_presets import (
    PRESET_WEIGHT_SUM,
    ROLE_KIND_CHARACTER,
    ROLE_KIND_PET,
    config_fingerprint,
    offered_for_pvp_team_size,
    preset_table_problem,
    preset_weights,
    ranked_rule,
)
from .scene_mission import effective_level
from .scene_pets import _accumulate_entry_effect
from .scene_stats import is_turn_battle_castable, pet_dimensions, pet_level, pet_pool, pet_stats, player_stats

logger = logging.getLogger(__name__)

_FALLBACK_SPEED = 120
_BASE_APTITUDE = 10_000
_PLAYER_STATS = ("max_health", "max_mana", "physical_attack", "magic_attack", "defense")


def frozen_preset_ids(tables, context, player_id: int) -> tuple[int, int, int]:
    """从成局时冻结的上下文取本人的 (错误码, 人物预设, 宝宝预设)；两边规则不是同一版就拒绝。"""
    rule = ranked_rule(tables)
    if rule is None:
        return INVALID_DATA, 0, 0
    if context.rule_version != rule.rule_version:
        logger.warning(
            "Competitive snapshot rejected: rule_version mismatch player_id=%s request_version=%s local_version=%s",
            player_id, context.rule_version, rule.rule_version,
        )
        return INVALID, 0, 0
    local_fingerprint = config_fingerprint(tables)
    if context.config_fingerprint and context.config_fingerprint != local_fingerprint:
        logger.error(
            "Competitive snapshot rejected: config_fingerprint mismatch player_id=%s request_fp=%s local_fp=%s",
            player_id, context.config_fingerprint, local_fingerprint,
        )
        return FEATURE_UNAVAILABLE, 0, 0
    for member in context.members:
        if member.player_id == player_id:
            return 0, member.presets.character_preset_id, member.presets.pet_preset_id
    return 0, 0, 0


def fill_competitive_snapshot(
    protocol, tables, data, snapshot, character_preset_id: int, pet_preset_id: int,
    *, pvp_team_size: int, allow_empty_pet: bool,
) -> int:
    """按预设填快照的等级、属性、技能和宝宝，返回错误码；身份、外观、路由由调用方填。

    ``pvp_team_size`` 是本局每侧人数，打怪传 0；支援预设只在每侧 3 人及以上的对人局提供。
    """
    if problem := ranked_table_problem(tables):
        logger.error("Ranked preset table validation failed: %s", problem)
        return INVALID_DATA
    presets = tables["RankedPreset"]
    selected = [(presets.get(character_preset_id), ROLE_KIND_CHARACTER)]
    if pet_preset_id or not allow_empty_pet:
        selected.append((presets.get(pet_preset_id), ROLE_KIND_PET))
    if any(
        preset is None or preset.role_kind != kind or not offered_for_pvp_team_size(preset, pvp_team_size)
        for preset, kind in selected
    ):
        logger.warning(
            "Competitive snapshot rejected: preset not selectable player_id=%s char_preset=%s pet_preset=%s "
            "pvp_team_size=%s", snapshot.player_id, character_preset_id, pet_preset_id, pvp_team_size,
        )
        return INVALID
    rule = ranked_rule(tables)
    for preset, kind in selected:
        if kind == ROLE_KIND_CHARACTER:
            _fill_character(protocol, tables, rule, preset, data, snapshot)
        else:
            _fill_pet(tables, rule, preset, data, snapshot)
    return 0


def _fill_character(protocol, tables, rule, preset, data, snapshot) -> None:
    build = type(data)()  # 空白角色：没有装备、没学技能，只有预设加点
    setattr(build.uint32_pb_component, "class", rule.reference_class_id)
    build.level_component.level = rule.competitive_level
    level = effective_level(build)
    pool = _player_pool(tables)
    scheme = build.attribute_component.schemes.add(scheme_id=1)
    build.attribute_component.active_scheme_id = scheme.scheme_id
    _spread_points(pool, pet_dimensions(tables, pool), preset, level, scheme.allocated)
    stats = player_stats(protocol, tables, build)

    snapshot.class_id, snapshot.level = rule.reference_class_id, level
    for key in _PLAYER_STATS:
        setattr(snapshot, key, getattr(stats, key))
    row, base = tables["Class"].get(rule.reference_class_id), snapshot.base_attributes
    base.health, base.mana = stats.max_health, stats.max_mana
    base.strength, base.armor = row.init_strength, row.init_armor
    base.resistance, base.critchance = row.init_resistance, row.init_critchance
    base.speed = stats.speed or _FALLBACK_SPEED
    _fill_skills(tables, preset, snapshot)


def _fill_pet(tables, rule, preset, data, snapshot) -> None:
    species, pool = tables["Pet"].get(preset.pet_table_id), pet_pool(tables)
    dimensions = pet_dimensions(tables, pool)
    level = pet_level(rule.competitive_level, species)
    build = type(data)().pet_component.pets.add(pet_table_id=preset.pet_table_id, level=level)
    _spread_points(pool, dimensions, preset, level, build.allocated)
    for dimension, low, high in zip(dimensions, species.aptitude_min, species.aptitude_max):
        build.aptitude[dimension.id] = low + max(0, high - low) // 2 if high else _BASE_APTITUDE
    stats = pet_stats(tables, build)

    # pet_id 恒为 0：这只宝宝只活在这一局，结算不回写玩家自己的宝宝。
    out = snapshot.pets.add(
        owner_player_id=snapshot.player_id, competitive_temporary=True, combat_pet_table_id=preset.pet_table_id,
        pet_table_id=preset.pet_table_id, level=level,
        **{key: stats[key] for key in _PLAYER_STATS},
    )
    owned = data.pet_component
    active = next((pet for pet in owned.pets if pet.pet_id and pet.pet_id == owned.active_pet_id), None)
    if active is not None and tables["Pet"].get(active.pet_table_id) is not None:
        # 战斗数值按预设物种，样子和名字仍是玩家正带着的那只；没起过名就留空，由战斗端按物种发表令牌。
        out.pet_table_id, out.pet_name = active.pet_table_id, active.name
    base = out.base_attributes
    base.health, base.mana = stats["max_health"], stats["max_mana"]
    base.speed = stats["speed"] or _FALLBACK_SPEED
    for entry_id, points in zip(preset.pet_entry_ids, preset.pet_entry_points):
        entry = tables["PetEntry"].get(entry_id)
        _accumulate_entry_effect(out.pet_cultivation, entry, points * entry.per_point_bps)
    _fill_skills(tables, preset, out)


def _fill_skills(tables, preset, out) -> None:
    """预设技能统一 1 级；被动与追击只登记等级，不进出手栏。"""
    for skill_id in preset.skill_ids:
        out.skill_ranks[skill_id] = 1
        if is_turn_battle_castable(tables["Skill"].get(skill_id)):
            out.skill_table_ids.append(skill_id)


def _spread_points(pool, dimensions, preset, level: int, allocated) -> None:
    """最大余数法按权重分点：先取整，剩下的点按余数从大到小各补 1，余数相同时维度 ID 小的先补。"""
    total, weights = total_points(pool, level), preset_weights(preset)
    shares = [divmod(total * weight, PRESET_WEIGHT_SUM) for weight in weights]
    leftover = total - sum(points for points, _ in shares)
    order = sorted(range(len(shares)), key=lambda index: (-shares[index][1], dimensions[index].id))
    for index, (points, _) in enumerate(shares):
        allocated[dimensions[index].id] = points + int(index in order[:leftover])


def _player_pool(tables):
    return next((pool for pool in tables["AttributePool"].rows() if pool.owner_type == 0), None)


def ranked_table_problem(tables) -> str:
    """论剑相关配表哪里不对就说哪里，没问题返回空串：预设那部分和匹配服查的是同一份，场景另外要有四个加点维度。"""
    if any(
        pool is None or len(pet_dimensions(tables, pool)) != 4 for pool in (_player_pool(tables), pet_pool(tables))
    ):
        return "player or pet attribute pool dimensions invalid"
    return preset_table_problem(tables)
