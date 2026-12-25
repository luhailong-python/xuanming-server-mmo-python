"""论剑预设的共用规则：匹配服冻结上下文、场景组竞技快照都按这里算，两边才对得上。"""

import hashlib

RANKED_RULE_ID = 1
ROLE_KIND_CHARACTER = 1
ROLE_KIND_PET = 2
PRESET_WEIGHT_SUM = 5
_SIDE_CAPACITY = 5


def ranked_rule(tables):
    """论剑全局规则行；没有配表或缺行返回 None。"""
    if tables is None or "RankedRule" not in tables.tables:
        return None
    return tables["RankedRule"].get(RANKED_RULE_ID)


def offered_for_pvp_team_size(preset, pvp_team_size: int) -> bool:
    """预设能否用在每侧 ``pvp_team_size`` 人的对人局；0 表示打怪，不受限。"""
    return pvp_team_size == 0 or getattr(preset, "min_pvp_team_size", 0) <= pvp_team_size


def preset_weights(preset) -> tuple[int, int, int, int]:
    """按体质、灵力、力量、敏捷排列，与维度 ID 升序对应。"""
    return preset.weight_con, preset.weight_spi, preset.weight_str, preset.weight_agi


def preset_table_problem(tables) -> str:
    """论剑规则、对局副本和预设哪里不对就说哪里，没问题返回空串；带着坏配表开公平局等于不公平，整体拒绝。"""
    rule = ranked_rule(tables)
    if rule is None or not all(
        (rule.rule_version, rule.battle_config_id, rule.reference_class_id, rule.competitive_level)
    ):
        return "RankedRule id=1 missing or invalid"
    dungeon = tables["Dungeon"].get(rule.battle_config_id)
    if (
        dungeon is None or any(dungeon.monster) or dungeon.max_team_size != _SIDE_CAPACITY
        or not dungeon.time_limit or dungeon.allow_pet_capture
    ):
        return f"Dungeon invalid for battle_config_id={rule.battle_config_id}"
    if tables["Class"].get(rule.reference_class_id) is None:
        return f"Class missing for reference_class_id={rule.reference_class_id}"
    pet_rule = next(iter(tables["PetRule"].rows()), None)
    if pet_rule is None or not pet_rule.entry_total_points:
        return "PetRule.entry_total_points is 0"
    for preset in tables["RankedPreset"].rows():
        if problem := _preset_problem(tables, preset, pet_rule.entry_total_points):
            return f"{problem} preset_id={preset.id}"
    for preset_id, kind in (
        (rule.default_character_preset_id, ROLE_KIND_CHARACTER), (rule.default_pet_preset_id, ROLE_KIND_PET),
    ):
        preset = tables["RankedPreset"].get(preset_id)
        if preset is None or preset.role_kind != kind or not offered_for_pvp_team_size(preset, 1):
            return f"default preset missing or not offered in 1V1 preset_id={preset_id}"
    return ""


def _preset_problem(tables, preset, entry_budget: int) -> str:
    if preset.role_kind not in (ROLE_KIND_CHARACTER, ROLE_KIND_PET):
        return "invalid role_kind"
    if sum(preset_weights(preset)) != PRESET_WEIGHT_SUM:
        return "weight sum mismatch"
    skills = [tables["Skill"].get(skill_id) for skill_id in preset.skill_ids]
    # role_kind 与 caster_mask 的位同值：人物 1、宝宝 2。
    if not skills or any(
        skill is None or skill.battle_model != 1 or not skill.caster_mask & preset.role_kind for skill in skills
    ):
        return "empty or invalid skill_ids"
    points = list(preset.pet_entry_points)
    if preset.role_kind == ROLE_KIND_CHARACTER:
        return "character preset carries pet fields" if preset.pet_table_id or preset.pet_entry_ids or points else ""
    if tables["Pet"].get(preset.pet_table_id) is None:
        return "pet species missing"
    entries = [tables["PetEntry"].get(entry_id) for entry_id in preset.pet_entry_ids]
    if (
        len(entries) != len(points)
        or any(entry is None or not 0 < used <= entry.cap for entry, used in zip(entries, points))
        or sum(points) != entry_budget
    ):
        return "invalid pet entries"
    return ""


def config_fingerprint(tables) -> str:
    """规则与全部预设的 SHA-256 指纹，和 C++ / Go / Java 逐字一致；缺规则行返回空串。"""
    rule = ranked_rule(tables)
    if rule is None:
        return ""
    lines = [
        "ranked-v1",
        f"rule:id={RANKED_RULE_ID},ver={rule.rule_version},cfg={rule.battle_config_id},cls={rule.reference_class_id}"
        f",lvl={rule.competitive_level},defc={rule.default_character_preset_id},defp={rule.default_pet_preset_id}"
        f",bans={rule.skill_ban_slots_per_team},banmin={rule.skill_ban_min_rating_centi}",
    ]
    presets = tables["RankedPreset"].rows() if "RankedPreset" in tables.tables else ()
    for preset in sorted(presets, key=lambda row: row.id):
        skills = "|".join(str(skill_id) for skill_id in preset.skill_ids)
        entries = "|".join(
            f"{entry_id}:{points}" for entry_id, points in zip(preset.pet_entry_ids, preset.pet_entry_points)
        )
        lines.append(
            f"preset:{preset.id},kind={preset.role_kind},pet={preset.pet_table_id}"
            f",w={preset.weight_con}/{preset.weight_spi}/{preset.weight_str}/{preset.weight_agi}"
            f",sk={skills},pe={entries},team={getattr(preset, 'min_pvp_team_size', 0)}"
        )
    return hashlib.sha256("".join(f"{line}\n" for line in lines).encode()).hexdigest()
