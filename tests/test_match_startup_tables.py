"""匹配服开服前的配表校验：坏表要拒绝开服，不能悄悄换成内置默认值接着跑。"""

import copy

import pytest

from test_scene_startup_tables import _set, _with_rows
from xuanming.data import ConfigTables
from xuanming.data.config_tables import ConfigTableError
from xuanming.match.table_checks import check_match_tables

_PVE_SOLO, _DUEL, _PVP_TEAM, _SKILL_CLONE = 4, 3, 7, 13
_RANKED_DUNGEON = 5  # 论剑用的副本：没有怪、上限 5 人


@pytest.fixture(scope="module")
def tables():
    return ConfigTables()


def _mode(match_mode):
    return lambda row: row.match_mode == match_mode


def _any(_row):
    return True


def test_shipped_tables_are_accepted(tables):
    check_match_tables(tables)


@pytest.mark.parametrize(("name", "pick", "fields", "problem"), [
    ("PlayMode", _mode(_PVE_SOLO), {"battle_config_id": 999_999}, "refers to missing Dungeon 999999"),
    ("PlayMode", _mode(_PVE_SOLO), {"battle_config_id": _RANKED_DUNGEON}, "has no monsters"),
    ("PlayMode", _mode(_PVE_SOLO), {"team_size_max": 2}, "does not fit capacity 1"),
    ("PlayMode", _mode(_DUEL), {"team_size_max": 1}, "does not fit capacity 0"),
    ("PlayMode", _mode(_PVP_TEAM), {"team_size_max": 0}, "does not fit capacity 5"),
    ("PlayMode", _mode(_PVP_TEAM), {"team_size_max": 2}, r"invalid allowed_team_sizes=\[1, 3\]"),
    ("PlayMode", _mode(_PVP_TEAM), {"match_mode": 9}, "unsupported match_mode=9"),
    ("PlayMode", _mode(_SKILL_CLONE), {"battle_config_id": _RANKED_DUNGEON}, "needs a monster-free skill clone"),
    ("PlayMode", lambda row: row.id == 2, {"match_mode": _PVE_SOLO, "team_size_max": 1}, "same entry as PlayMode 1"),
    ("TrialJournalEntry", lambda row: row.enabled, {"rule_version": 0}, "has no rule_version"),
    ("ZoneGroup", _any, {"zone_end": 150}, "overlaps the range before it"),
    ("ZoneGroup", _any, {"group_id": 0}, "has invalid range"),
    ("RankedRule", _any, {"wait_prompt_seconds": 0}, "wait_prompt_seconds must be positive"),
    ("RankedRule", _any, {"tier_yunzhang_centi": 152_000}, "strictly increasing"),
    ("RankedRule", _any, {"spread_tier3_points": 1}, "spread points must not decrease"),
    ("RankedRule", _any, {"skill_ban_slots_per_team": 4}, "is above 3"),
    ("RankedRule", _any, {"rule_version": 0}, "RankedRule id=1 missing or invalid"),
    ("RankedRule", _any, {"default_pet_preset_id": 101}, "default preset missing"),
    ("Dungeon", lambda row: row.id == _RANKED_DUNGEON, {"time_limit": 0}, "Dungeon invalid"),
    ("RankedPreset", _any, {"weight_con": 9}, "weight sum mismatch"),
    ("RankedPreset", _any, {"pet_table_id": 18}, "character preset carries pet fields"),
])
def test_broken_table_stops_the_node(tables, name, pick, fields, problem):
    with pytest.raises(ConfigTableError, match=problem):
        check_match_tables(_set(tables, name, pick, **fields))


def test_repeated_team_size_stops_the_node(tables):
    def edit(rows):
        next(row for row in rows if row.match_mode == _PVP_TEAM).allowed_team_sizes.append(3)
        return rows

    with pytest.raises(ConfigTableError, match="invalid allowed_team_sizes"):
        check_match_tables(_with_rows(tables, "PlayMode", edit))


def test_missing_tables_stop_the_node(tables):
    with pytest.raises(ConfigTableError, match="cannot be loaded"):
        check_match_tables(None)
    partial = copy.copy(tables)
    partial.tables = {name: table for name, table in tables.tables.items() if name != "PlayMode"}
    with pytest.raises(ConfigTableError, match="are missing: PlayMode"):
        check_match_tables(partial)
