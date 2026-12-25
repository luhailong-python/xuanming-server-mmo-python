"""mail 过期邮件与终态附件资产指令的后台清理循环（MailExpirySweeper，与 Go maintenance/sweep.go 及 data/sweep.go 对齐）。

各副本按片分着清：邮件的片号是 mail_id % 64，指令的是 player_id % 64。分工只省重复劳动，删除自己带原条件复核，两个副本
清到同一片也无害。
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable
from typing import Protocol as TypingProtocol

from .metrics import SWEEP_INVALID_ROWS, SWEEP_LOOP
from .model import (
    MS_PER_DAY,
    SWEEP_MODE_DELETE,
    SWEEP_MODE_REPORT_ONLY,
    SweepReport,
    SweepStats,
)

logger = logging.getLogger(__name__)

DEFAULT_SWEEP_RETENTION_DAYS = 7
DEFAULT_SWEEP_ASSET_OP_RETENTION_DAYS = 30  # 与 guild / trade 的终态资产指令保留期相同
DEFAULT_SWEEP_BATCH_LIMIT = 1000
DEFAULT_SWEEP_INTERVAL_SEC = 300.0
DEFAULT_SWEEP_ROUND_BUDGET_SEC = 30.0
SWEEP_KIND = "mail-expiry-sweep:"  # 分工的归属键，与 Go ``data.SweepWorkKind`` 同值


class SweepStore(TypingProtocol):
    """过期清理所需的存储接口（SqlMailStore 与 MemoryMailStore 均实现该协议）。"""

    async def sweep(
        self,
        cutoff_ms: int,
        limit: int,
        delete_rows: bool,
        *,
        owned_shards: frozenset[int] | None = None,
    ) -> SweepReport: ...

    async def sweep_terminal_asset_ops(
        self,
        cutoff_ms: int,
        limit: int,
        delete_rows: bool,
        *,
        owned_shards: frozenset[int] | None = None,
    ) -> SweepStats: ...


class MailExpirySweeper:
    """有界过期清理器：回收超过保留期且未受保护的非活动邮件，以及终结满保留期的附件资产指令；在途与等人工的永不碰。"""

    def __init__(
        self,
        store: SweepStore,
        *,
        mode: str = SWEEP_MODE_DELETE,
        retention_days: int = DEFAULT_SWEEP_RETENTION_DAYS,
        asset_op_retention_days: int = DEFAULT_SWEEP_ASSET_OP_RETENTION_DAYS,
        batch_limit: int = DEFAULT_SWEEP_BATCH_LIMIT,
        interval_sec: float = DEFAULT_SWEEP_INTERVAL_SEC,
        round_budget_sec: float = DEFAULT_SWEEP_ROUND_BUDGET_SEC,
        clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
        owned: Callable[[], Awaitable[frozenset[int] | None]] | None = None,
        rnd: Callable[[], float] | None = None,
    ) -> None:
        if mode not in (SWEEP_MODE_REPORT_ONLY, SWEEP_MODE_DELETE):
            raise ValueError(f"mail sweep mode invalid: {mode!r}")
        if not 1 <= retention_days <= 36500:
            raise ValueError(f"mail sweep retention_days must be within [1, 36500], got {retention_days}")
        if not 1 <= asset_op_retention_days <= 36500:
            raise ValueError(
                f"mail sweep asset_op_retention_days must be within [1, 36500], got {asset_op_retention_days}"
            )
        if not 1 <= batch_limit <= 10000:
            raise ValueError(f"mail sweep batch_limit must be within [1, 10000], got {batch_limit}")
        if not 1.0 <= interval_sec <= 86400.0:
            raise ValueError(f"mail sweep interval_sec must be within [1, 86400], got {interval_sec}")
        if round_budget_sec <= 0:
            raise ValueError(f"mail sweep round_budget_sec must be > 0, got {round_budget_sec}")

        self._store = store
        self.mode = mode
        self.retention_days = int(retention_days)
        self.asset_op_retention_days = int(asset_op_retention_days)
        self.batch_limit = int(batch_limit)
        self.interval_sec = float(interval_sec)
        self._round_budget_sec = float(round_budget_sec)
        self._clock_ms = clock_ms
        self._owned = owned
        self._rnd = rnd if rnd is not None else random.random
        self.last_report: SweepReport | None = None

    @property
    def delete_rows(self) -> bool:
        return self.mode == SWEEP_MODE_DELETE

    async def sweep_asset_ops_once(self) -> SweepStats | None:
        """清一轮终结满保留期的附件资产指令；异常只打日志并返回 None。"""
        cutoff_ms = self._clock_ms() - self.asset_op_retention_days * MS_PER_DAY
        if cutoff_ms <= 0:
            return SweepStats()
        try:
            async with asyncio.timeout(min(self._round_budget_sec, self.interval_sec)):
                owned = await self._owned() if self._owned else None
                stats = await self._store.sweep_terminal_asset_ops(
                    cutoff_ms, self.batch_limit, self.delete_rows, owned_shards=owned
                )
        except Exception:
            logger.error("mail terminal asset op sweep failed mode=%s", self.mode, exc_info=True)
            return None
        logger.info(
            "mail terminal asset op sweep finished mode=%s cand=%d del=%d", self.mode, stats.candidates, stats.deleted
        )
        return stats

    async def sweep_once(self) -> SweepReport | None:
        """执行单轮有界清理；单轮异常仅打错误日志并返回 None，不击穿后台循环。"""
        now_ms = self._clock_ms()
        cutoff_ms = now_ms - self.retention_days * MS_PER_DAY
        if cutoff_ms <= 0:
            report = SweepReport()
            self.last_report = report
            return report

        budget_sec = min(self._round_budget_sec, self.interval_sec)
        try:
            async with asyncio.timeout(budget_sec):
                owned = await self._owned() if self._owned else None
                report = await self._store.sweep(
                    cutoff_ms,
                    self.batch_limit,
                    self.delete_rows,
                    owned_shards=owned,
                )
        except Exception as exc:
            logger.error(
                "mail bounded sweep failed mode=%s reason=%s",
                self.mode,
                type(exc).__name__,
                exc_info=True,
            )
            return None

        self.last_report = report
        SWEEP_INVALID_ROWS.inc(report.personal.invalid, table="personal_mail")
        SWEEP_INVALID_ROWS.inc(report.system.invalid, table="system_mail")
        logger.info(
            "mail sweep finished mode=%s personal_cand=%d personal_del=%d system_cand=%d system_del=%d state_del=%d invalid=%d",
            self.mode,
            report.personal.candidates,
            report.personal.deleted,
            report.system.candidates,
            report.system.deleted,
            report.system_state.deleted,
            report.personal.invalid,
        )
        return report

    async def run(self, *, stop_event: asyncio.Event | None = None) -> None:
        """带启动随机打散的周期清理循环，直至收到 stop_event 或取消信号。"""
        SWEEP_LOOP.mark()
        try:
            # 启动抖动打散多副本首轮扫描时间，与 Go maintenance.Run 一致。
            jitter = min(max(float(self._rnd()), 0.0), 1.0) * self.interval_sec
            if jitter > 0:
                if await self._wait(jitter, stop_event):
                    return
            while stop_event is None or not stop_event.is_set():
                # 两步各用各的预算，前一步失败不挡后一步。
                await self.sweep_once()
                await self.sweep_asset_ops_once()
                SWEEP_LOOP.mark()
                if await self._wait(self.interval_sec, stop_event):
                    return
        finally:
            SWEEP_LOOP.remove()

    @staticmethod
    async def _wait(seconds: float, stop_event: asyncio.Event | None) -> bool:
        if stop_event is None:
            await asyncio.sleep(seconds)
            return False
        if stop_event.is_set():
            return True
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=seconds)
            return True
        except asyncio.TimeoutError:
            return False
