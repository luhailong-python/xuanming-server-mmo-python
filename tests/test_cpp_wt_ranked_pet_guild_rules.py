"""论剑预设门槛、宝宝按种类加点、帮战几张表：三处配表新内容在匹配、场景与帮会侧的消费。

对照 C++ 2026-12-21 第三轮与帮战的配表校验，清单见 docs/design/python-full-service-port-plan.md「基线外的专题对齐」。
预设门槛和帮战读真实配表，其余用最小替身。
"""

from __future__ import annotations

from dataclasses import replace
from types import SimpleNamespace

import pytest

from xuanming.data.config_tables import ConfigTableError, ConfigTables
from xuanming.guild.war_rules import load_guild_war_tables
from xuanming.match.ranked import RankedManager
from xuanming.nodes.scene_pets import ScenePets
from xuanming.protocol import Protocol

PROTOCOL = Protocol()


class _Table(dict):
    """最小配表：行号 → 行。"""

    def rows(self):
        return list(self.values())


class _Tables(dict):
    """最小配表集合：表名 → 表。"""

    @property
    def tables(self):
        return self


# -- 论剑预设 --------------------------------------------------------------------------------------


def test_support_presets_are_offered_from_three_per_side():
    """守心（103）与护主（203）只在每侧 3 人起的对人局提供，打怪（0）不限；切磋坊按 1V1 拦。"""
    ranked = RankedManager(PROTOCOL, None)
    for preset_id in (103, 203):
        assert [ranked.is_available_for_pvp_team_size(preset_id, size) for size in (1, 2, 3, 5, 0)] == [
            False, False, True, True, True,
        ]
    assert all(ranked.is_available_for_pvp_team_size(preset_id, 1) for preset_id in (101, 102, 201, 202))
    assert not ranked.is_available_for_pvp_team_size(999, 0)

    assert ranked.is_valid_duel_preset_pair(101, 201)
    assert not ranked.is_valid_duel_preset_pair(103, 201)
    assert not ranked.is_valid_duel_preset_pair(101, 203)


def test_default_preset_must_be_usable_in_1v1():
    """默认预设是各入口兜底的值：配成每侧 3 人起才提供的预设，建服务时就报错。"""
    rule = RankedManager(PROTOCOL, None).rule
    with pytest.raises(ConfigTableError, match="203 is not offered in 1V1"):
        RankedManager(PROTOCOL, None, rule=replace(rule, default_pet_preset_id=203))


# -- 宝宝加点方案 ----------------------------------------------------------------------------------


@pytest.mark.parametrize(("configured", "used"), [(5, 5), (7, 4), (0, 4)])
def test_pet_auto_plan_follows_its_species(configured, used):
    """宝宝按种类取自动加点方案；没配（0）或配到别的加点池（7）时，退回宝宝池通用方案。"""
    plans = _Table({
        plan_id: SimpleNamespace(id=plan_id, class_id=0, pool_id=pool_id) for plan_id, pool_id in ((4, 4), (5, 4), (7, 1))
    })
    pets = SimpleNamespace(tables={"AttributeAutoPlan": plans}, pool=SimpleNamespace(id=4))
    assert ScenePets._auto_plan(pets, SimpleNamespace(id=6, auto_plan_id=configured)).id == used


# -- 帮战配表（开战时选哪个副本见 test_guild_war）-----------------------------------------------------

REAL_TABLES = ConfigTables()


def _war_tables(table: str, edits: dict[int, dict | None]) -> _Tables:
    """真实配表，只改 `table` 里的几行：行号 → 要改的列，None 是删掉这一行；没有的行号照最后一行新加。"""
    names = ("GuildWarRule", "GuildWarMilestone", "Dungeon", "Item")
    tables = _Tables({name: _Table({row.id: row for row in REAL_TABLES[name].rows()}) for name in names})
    rows = tables[table]
    for row_id, columns in edits.items():
        if columns is None:
            del rows[row_id]
            continue
        template = rows.get(row_id) or rows[max(rows)]
        row = rows[row_id] = type(template)()
        row.CopyFrom(template)
        row.id = row_id
        for column, value in columns.items():
            if isinstance(value, list):
                getattr(row, column)[:] = value
            else:
                setattr(row, column, value)
    return tables


@pytest.mark.parametrize(
    ("table", "edits", "complaint"),
    [
        ("GuildWarRule", {1: None}, "missing the rule row id=1"),
        ("GuildWarRule", {1: {"leyline_max_banner_hp": 0}}, "invalid leyline banner hp range"),
        ("GuildWarRule", {1: {"leyline_capture_init_hp": 0}}, "invalid leyline banner hp range"),
        ("GuildWarRule", {1: {"garrison_max_slots": 0}}, "garrison_max_slots=0"),
        ("GuildWarRule", {1: {"garrison_max_slots": 6}}, "garrison_max_slots=6"),
        ("GuildWarRule", {1: {"bounty_tax_bps": 10_000}}, "bounty_tax_bps=10000"),
        ("GuildWarRule", {1: {"bounty_counter_kill_tear": 0}}, "bounty_counter_kill_tear"),
        ("GuildWarRule", {1: {"battle_config_id": 999_999}}, "battle_config_id=999999"),
        ("GuildWarMilestone", {2: None}, "without gaps"),
        ("GuildWarMilestone", {2: {"required_guild_merit": 200}}, "id=2 required_guild_merit"),
        ("GuildWarMilestone", {4: {"reward_item1_count": 0}}, "id=4 reward item"),
        ("GuildWarMilestone", {4: {"reward_item1_id": 999_999}}, "id=4 reward item 999999"),
        ("GuildWarMilestone", {n: {"required_guild_merit": 2_000 * n} for n in range(5, 10)}, "at most 8"),
        # 守卫副本缺行或没配怪物组，不留到有人去打无主灵脉才发现
        ("Dungeon", {402: None}, "leyline 2 guardian dungeon 402"),
        ("Dungeon", {402: {"monster": [0]}}, "leyline 2 guardian dungeon 402"),
    ],
)
def test_broken_guild_war_tables_stop_the_service_from_starting(table, edits, complaint):
    with pytest.raises(ConfigTableError, match=complaint):
        load_guild_war_tables(_war_tables(table, edits))


def test_a_zero_frenzy_round_means_no_frenzy():
    """别的列填 0 是没配，用代码里的默认值；狂暴起算回合填 0 是本局不启用，要原样带到战斗服。"""
    rule, _ = load_guild_war_tables(_war_tables("GuildWarRule", {1: {"frenzy_start_round": 0, "min_level": 0}}))
    assert (rule.frenzy_start_round, rule.min_level) == (0, 15)
