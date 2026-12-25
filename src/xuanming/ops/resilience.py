"""几个服务共用的运行时守卫：表容量巡检与服务发现存活集的合理性闸门。启动时的门槛在 ``startup_checks``。"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass
from enum import Enum

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# 表容量（对应 Go shared/dbguard 的 Guard.Check）
# ---------------------------------------------------------------------------

# 判平均行宽所需的最少行数：InnoDB 的表最少占一页（16 KB），只有几行时 AVG_ROW_LENGTH 是页大小除以行数，不是行宽。
_AVG_ROW_MIN_ROWS = 100


@dataclass(frozen=True, slots=True)
class TableBudget:
    """单张表的容量预算；字段为 0 表示不看这一项。"""

    table: str
    max_rows: int = 0
    max_bytes: int = 0
    max_avg_row_bytes: int = 0


async def check_table_capacity(
    query: Callable[[str], Awaitable[Iterable[Sequence]]], budgets: Iterable[TableBudget],
) -> list[tuple[str, str]]:
    """看各表的估算容量有没有超预算（不锁表、不扫数据）。超了只打 ERROR，不挡业务；返回超了的（表，哪一项）。"""
    sizes = {name: [int(value) for value in values] for name, *values in await query(
        "SELECT TABLE_NAME,COALESCE(TABLE_ROWS,0),COALESCE(DATA_LENGTH,0),COALESCE(AVG_ROW_LENGTH,0) "
        "FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_TYPE='BASE TABLE'")}
    exceeded = []
    for budget in budgets:
        rows, data_bytes, avg_row_bytes = sizes.get(budget.table, (0, 0, 0))
        for kind, actual, limit in (
            ("rows", rows, budget.max_rows),
            ("bytes", data_bytes, budget.max_bytes),
            ("avg_row_bytes", avg_row_bytes if rows >= _AVG_ROW_MIN_ROWS else 0, budget.max_avg_row_bytes),
        ):
            if 0 < limit < actual:
                exceeded.append((budget.table, kind))
                logger.error("db_capacity_budget_exceeded table=%s kind=%s actual=%d budget=%d",
                             budget.table, kind, actual, limit)
    return exceeded


# ---------------------------------------------------------------------------
# LiveViewGate（对应 Go shared/liveview）
# ---------------------------------------------------------------------------

LIVE_VIEW_MIN_KNOWN: int = 4


class LiveViewVerdict(str, Enum):
    ACCEPT = "accept"
    HOLD_EMPTY = "held_empty"
    HOLD_DROP = "held_drop"
    RELEASE = "released"

    @property
    def held(self) -> bool:
        return self in (LiveViewVerdict.HOLD_EMPTY, LiveViewVerdict.HOLD_DROP)


class LiveViewGate:
    """存活集合理性闸门：拿服务发现读出来的存活集去判死之前，先看它像不像残缺的。

    读空一直压住；基线不少于 ``min_known`` 个、缺席过半就压住，缺席数连续 ``hold_sec`` 不变才放行，变了从头计时。
    ``recover_when_clear`` 时恢复到不足一半还不算恢复，要缺席清零：放行之后立刻动手、没有自己去抖的调用方用它。
    """

    def __init__(self, hold_sec: float, *, min_known: int = LIVE_VIEW_MIN_KNOWN, recover_when_clear: bool = False) -> None:
        self.hold_sec = hold_sec
        self.min_known = min_known
        self.recover_when_clear = recover_when_clear
        self._reset()

    def _reset(self) -> None:
        self._holding = False
        self._last_missing = 0
        self._calm_since: float | None = None
        self._released_at: float | None = None

    def _restart(self, missing: int, now: float) -> None:
        self._holding = True
        self._last_missing = missing
        self._calm_since = now

    def observe(self, *, known: int, missing: int, empty: bool, now: float) -> LiveViewVerdict:
        if known <= 0:
            return LiveViewVerdict.ACCEPT
        if missing <= 0:
            self._reset()
            return LiveViewVerdict.ACCEPT
        if self._released_at is not None:
            if not empty and (now - self._released_at) < self.hold_sec:
                return LiveViewVerdict.ACCEPT
            self._reset()
        if empty:
            self._restart(missing, now)
            return LiveViewVerdict.HOLD_EMPTY
        dropped = known >= self.min_known and missing * 2 > known
        if not self._holding:
            if not dropped:
                return LiveViewVerdict.ACCEPT
            self._restart(missing, now)
            return LiveViewVerdict.HOLD_DROP
        if not dropped and not self.recover_when_clear:
            self._reset()
            return LiveViewVerdict.ACCEPT
        if missing != self._last_missing or self._calm_since is None:
            self._restart(missing, now)
            return LiveViewVerdict.HOLD_DROP
        if (now - self._calm_since) < self.hold_sec:
            return LiveViewVerdict.HOLD_DROP
        self._holding = False
        self._released_at = now
        return LiveViewVerdict.RELEASE

