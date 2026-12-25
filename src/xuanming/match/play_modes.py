"""PlayMode 表开放的玩法入口（对照 Go ``internal/catalog``）。

不在表里或关着的 (模式, 副本) 一律不开，堵住客户端任填副本号自建私有池。
"""

from __future__ import annotations

from functools import lru_cache

from ..data.config_tables import ConfigTables
from .model import (
    MAX_TEAM_SIZE,
    MODE_1V1,
    MODE_5V5,
    MODE_POLARITY_5V5,
    MODE_PVE_SOLO,
    MODE_PVE_TEAM,
    MODE_PVP_TEAM,
    MODE_SKILL_CLONE,
)
from .ranked import _default_config_tables

SIZED_MODES = (MODE_PVE_TEAM, MODE_PVP_TEAM, MODE_SKILL_CLONE)  # 有人数档可选；对人模式是每侧人数
FIXED_SIZES = {MODE_PVE_SOLO: 1, MODE_1V1: 1, MODE_5V5: MAX_TEAM_SIZE, MODE_POLARITY_5V5: MAX_TEAM_SIZE}


@lru_cache(maxsize=4)
def _open_entries(tables: ConfigTables | None) -> dict[tuple[int, int], tuple[int, ...]]:
    rows = tables["PlayMode"].rows() if tables is not None and "PlayMode" in tables.tables else ()
    entries = {}
    for row in rows:
        if row.enabled:
            limit = min(int(row.team_size_max), MAX_TEAM_SIZE)
            allowed = {int(size) for size in row.allowed_team_sizes} or range(1, limit + 1)
            entries[int(row.match_mode), int(row.battle_config_id)] = tuple(size for size in sorted(allowed) if size <= limit)
    return entries


def open_team_sizes(mode: int, config_id: int) -> tuple[int, ...] | None:
    """这个入口开放的人数档，升序；没开放返回 None。人数由模式定死的入口返回空元组。"""
    return _open_entries(_default_config_tables()).get((mode, config_id))


def queue_pools() -> list[tuple[int, int, int]]:
    """全部开放的匹配池 (模式, 副本, 票上的人数档)；点名成局的模式没有池。"""
    pools = []
    for (mode, config_id), sizes in _open_entries(_default_config_tables()).items():
        for size in sizes if mode in SIZED_MODES else (FIXED_SIZES.get(mode),):
            if size:
                pools.append((mode, config_id, size))
    return sorted(pools)
