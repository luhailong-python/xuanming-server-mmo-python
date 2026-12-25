"""匹配服开服前的配表校验（对照 Go ``internal/catalog``、``internal/ranked`` 的 ``BuildFromTableSet``）。

规则类读表时，空格子会落回内置默认值，缺整行也照样能跑，玩家碰到的就成了另一套规则；所以表不合法就不开服。
官方剧本和锦标赛各有自己的目录类，构造时就会查。
"""

from __future__ import annotations

from collections.abc import Iterator
from itertools import pairwise

from ..data.config_tables import ConfigTableError, ConfigTables
from ..data.ranked_presets import preset_table_problem, ranked_rule
from .model import (
    MAX_TEAM_SIZE,
    MODE_1V1,
    MODE_5V5,
    MODE_JIANGHU_DUEL,
    MODE_POLARITY_5V5,
    MODE_PVE_SOLO,
    MODE_PVE_TEAM,
    MODE_PVP_CHALLENGE,
    MODE_PVP_TEAM,
    MODE_SKILL_CLONE,
)
from .play_modes import SIZED_MODES

_TABLES = (
    "Class", "Dungeon", "Pet", "PetEntry", "PetRule", "PlayMode", "RankedPreset", "RankedRule", "Skill",
    "TrialJournalEntry", "ZoneGroup",
)
_FIXED_SIZE_MODES = (MODE_1V1, MODE_5V5, MODE_PVP_CHALLENGE, MODE_POLARITY_5V5, MODE_JIANGHU_DUEL)
_TRIAL_FESTIVAL_BEAST = 7
_TRIAL_SKILL_CLONE = (15, 16, 17)
_MAX_SKILL_BAN_SLOTS = 3


def check_match_tables(tables: ConfigTables | None) -> None:
    """配表有不合法的地方就抛 ``ConfigTableError``，把查出来的一次报全。"""
    if tables is None:
        raise ConfigTableError("match config tables cannot be loaded")
    if missing := [name for name in _TABLES if name not in tables.tables]:
        raise ConfigTableError(f"match config tables are missing: {', '.join(missing)}")
    problems = [
        *_play_mode_problems(tables),
        *_trial_entry_problems(tables),
        *_zone_group_problems(tables),
        *_ranked_rule_problems(tables),
    ]
    if problem := preset_table_problem(tables):
        problems.append(problem)
    if problems:
        raise ConfigTableError(f"match config tables are invalid: {'; '.join(problems)}")


def _play_mode_problems(tables: ConfigTables) -> Iterator[str]:
    entries: dict[tuple[int, int], int] = {}
    for row in tables["PlayMode"].rows():
        mode, config_id, limit = row.match_mode, row.battle_config_id, row.team_size_max
        if (first := entries.setdefault((mode, config_id), row.id)) != row.id:
            yield f"PlayMode {row.id} opens the same entry as PlayMode {first}"
        dungeon = tables["Dungeon"].get(config_id) if config_id else None
        if config_id and dungeon is None:
            yield f"PlayMode {row.id} refers to missing Dungeon {config_id}"
            continue
        trial_kind = dungeon.boss_trial_kind if dungeon is not None else 0
        if trial_kind == _TRIAL_FESTIVAL_BEAST:
            yield f"PlayMode {row.id} opens festival beast Dungeon {config_id}, which only the scene may start"
        has_monsters = dungeon is not None and any(dungeon.monster)
        if mode in (MODE_PVE_SOLO, MODE_PVE_TEAM):
            if not has_monsters:
                yield f"PlayMode {row.id} is PVE but Dungeon {config_id} has no monsters"
                continue
            capacity = 1 if mode == MODE_PVE_SOLO else min(dungeon.max_team_size, MAX_TEAM_SIZE)
        elif mode in (MODE_PVP_TEAM, MODE_SKILL_CLONE):
            if mode == MODE_SKILL_CLONE and (has_monsters or trial_kind not in _TRIAL_SKILL_CLONE):
                yield f"PlayMode {row.id} needs a monster-free skill clone Dungeon, not {config_id}"
            capacity = MAX_TEAM_SIZE
        elif mode in _FIXED_SIZE_MODES:
            capacity = 0  # 人数由模式定死，表里不许再配
        else:
            yield f"PlayMode {row.id} has unsupported match_mode={mode}"
            continue
        if limit > capacity or (capacity and not limit):
            yield f"PlayMode {row.id} team_size_max={limit} does not fit capacity {capacity}"
        sizes = [size for size in row.allowed_team_sizes if size]
        if sizes and (mode not in SIZED_MODES or max(sizes) > limit or len(set(sizes)) != len(sizes)):
            yield f"PlayMode {row.id} has invalid allowed_team_sizes={sizes}"


def _trial_entry_problems(tables: ConfigTables) -> Iterator[str]:
    entries: dict[tuple, int] = {}
    for row in tables["TrialJournalEntry"].rows():
        if not row.enabled:
            continue
        if not row.rule_version:
            yield f"TrialJournalEntry {row.id} has no rule_version"
        key = row.season_id, row.source_kind, row.difficulty, row.variant_key
        if (first := entries.setdefault(key, row.id)) != row.id:
            yield f"TrialJournalEntry {row.id} matches the same battles as TrialJournalEntry {first}"


def _zone_group_problems(tables: ConfigTables) -> Iterator[str]:
    last_zone = 0
    for row in sorted(tables["ZoneGroup"].rows(), key=lambda row: row.zone_begin):
        if not row.group_id or not 0 < row.zone_begin <= row.zone_end:
            yield f"ZoneGroup {row.id} has invalid range [{row.zone_begin}, {row.zone_end}]"
        elif row.zone_begin <= last_zone:
            yield f"ZoneGroup {row.id} overlaps the range before it"
        last_zone = max(last_zone, row.zone_end)


def _ranked_rule_problems(tables: ConfigTables) -> Iterator[str]:
    rule = ranked_rule(tables)
    if rule is None:
        return  # 缺行由 preset_table_problem 报
    for name in ("season_duration_days", "wait_prompt_seconds", "milestone_win_matches", "spread_tier1_points"):
        if not getattr(rule, name):
            yield f"RankedRule {name} must be positive"
    for names in (
        ("spread_tier1_seconds", "spread_tier2_seconds"),
        ("milestone_avatar_matches", "milestone_card_matches", "milestone_talisman_matches"),
        ("tier_qingfeng_centi", "tier_yunzhang_centi", "tier_tianshu_centi", "tier_wushuang_centi"),
    ):
        if any(low >= high for low, high in pairwise([0, *(getattr(rule, name) for name in names)])):
            yield f"RankedRule {', '.join(names)} must be positive and strictly increasing"
    if not rule.spread_tier1_points <= rule.spread_tier2_points <= rule.spread_tier3_points:
        yield "RankedRule spread points must not decrease"
    if rule.skill_ban_slots_per_team > _MAX_SKILL_BAN_SLOTS:
        yield f"RankedRule skill_ban_slots_per_team={rule.skill_ban_slots_per_team} is above {_MAX_SKILL_BAN_SLOTS}"
