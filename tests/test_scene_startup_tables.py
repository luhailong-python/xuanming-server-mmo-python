"""场景启动前的配表校验：装备表、单局奖励表。坏表要在启动时拒绝，不能等玩家撞上才发现。"""

import copy

import pytest
from google.protobuf.message_factory import GetMessageClass

from xuanming.data import ConfigTable, ConfigTables
from xuanming.nodes.scene_assets import SceneAssets
from xuanming.nodes.scene_attributes import SceneAttributes, load_mode_reward_rows
from xuanming.nodes.scene_equip_tables import equipment_table_problems
from xuanming.nodes.scene_ranked_presets import ranked_table_problem

_POLARITY, _SKILL_CLONE = 8, 13


def _bare(system_type, tables):
    """校验只读配表，不必搭整个场景。"""
    system = object.__new__(system_type)
    system.tables = tables
    return system


def _with_rows(tables, name, edit):
    """复制一份配表快照，只改其中一张表：``edit`` 收到这张表的全部行，返回改后的行。"""
    data = GetMessageClass(tables._pool.FindMessageTypeByName(f"{name}TableData"))()
    data.data.extend(edit(list(tables[name].rows())))
    patched = copy.copy(tables)
    patched.tables = {**tables.tables, name: ConfigTable(name, data, tables._pool)}
    return patched


def _set(tables, name, pick, **fields):
    """把第一条符合 ``pick`` 的行改掉几个字段。"""
    def edit(rows):
        row = next(row for row in rows if pick(row))
        for field, value in fields.items():
            setattr(row, field, value)
        return rows
    return _with_rows(tables, name, edit)


def test_shipped_tables_pass_every_check_that_gates_scene_startup():
    tables = ConfigTables()
    assert equipment_table_problems(_bare(SceneAssets, tables)) == []
    assert ranked_table_problem(tables) == ""
    assert _bare(SceneAttributes, tables).validate_tables()


@pytest.mark.parametrize(("name", "pick", "fields", "problem"), [
    ("Item", lambda row: row.equip_kind, {"max_stack_size": 2}, "is equipment but max_stack_size=2"),
    ("Item", lambda row: row.equip_kind, {"equip_profile": 9}, "unknown profile"),
    ("EquipAttributeCap", lambda row: True, {"min_value": 0}, "needs 1 <= min_value <= cap"),
    ("EquipAffixPool", lambda row: True, {"weight": 0}, "has zero weight"),
    ("EquipEnhance", lambda row: True, {"success_rate": 0}, "success_rate=0 is not in"),
    ("EquipEnhance", lambda row: row.material_id, {"material_count": 0}, "must set material_id and material_count"),
    ("EquipGem", lambda row: True, {"gem_type": 0}, "fits no socket"),
    ("EquipGemSocket", lambda row: True, {"socket": 8}, "socket=8 is not below 8"),
])
def test_broken_equipment_table_is_reported(name, pick, fields, problem):
    tables = _set(ConfigTables(), name, pick, **fields)
    assets = _bare(SceneAssets, tables)
    assert any(problem in line for line in equipment_table_problems(assets))
    assert not assets.validate_tables()


def test_enhance_material_that_is_equipment_is_reported():
    tables = ConfigTables()
    equipment_id = next(row.id for row in tables["Item"].rows() if row.equip_kind)
    tables = _set(tables, "EquipEnhance", lambda row: row.material_id, material_id=equipment_id)
    assert any("is equipment" in line for line in equipment_table_problems(_bare(SceneAssets, tables)))


def test_missing_combat_stat_display_row_is_reported_once():
    tables = _with_rows(
        ConfigTables(), "EquipAttribute",
        lambda rows: [row for row in rows if not (row.effect == 5 and row.effect_param == 15)],
    )
    problems = [line for line in equipment_table_problems(_bare(SceneAssets, tables)) if "has no display row" in line]
    assert problems == ["battle attribute 15 has no display row in EquipAttribute"]


@pytest.mark.parametrize("mode", [_POLARITY, 4, 10, 99])
def test_mode_without_its_reward_row_refuses_to_start(mode):
    tables = _with_rows(
        ConfigTables(), "BattleProgressionReward",
        lambda rows: [row for row in rows if row.match_mode != mode],
    )
    assert not _bare(SceneAttributes, tables).validate_tables()


def test_skill_clone_borrows_polarity_rows_only_until_it_has_its_own():
    tables = ConfigTables()
    without_own = _with_rows(
        tables, "BattleProgressionReward",
        lambda rows: [row for row in rows if row.match_mode != _SKILL_CLONE],
    )

    def rewards(snapshot, mode):
        return {
            row.outcome_tier: (row.exp_gain, row.silver_gain)
            for row in load_mode_reward_rows(snapshot) if row.match_mode == mode
        }

    assert rewards(without_own, _SKILL_CLONE) == rewards(without_own, _POLARITY) != {}

    def add_own(rows):
        for row in [row for row in rows if row.match_mode == _POLARITY]:
            own = copy.deepcopy(row)
            own.id, own.match_mode, own.exp_gain = 900 + row.id, _SKILL_CLONE, 7
            rows.append(own)
        return rows

    with_own = _with_rows(without_own, "BattleProgressionReward", add_own)
    assert {exp for exp, _ in rewards(with_own, _SKILL_CLONE).values()} == {7}
