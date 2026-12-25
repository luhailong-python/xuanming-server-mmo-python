"""资产指令重投的指标（对齐 Go shared/assetop 的 metrics.go、audit.go）。guild、trade、mail、data_service 共用，按 ``service`` 分。"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter as Tally
from collections.abc import Awaitable, Callable, Iterable

from . import portal_sql
from .asset_redelivery import ABANDON_AFTER_MS
from .data.asset_ledger import Outcome
from .data.id_segments import WORK_SHARDS
from .metrics import Counter, Gauge, LoopClock

logger = logging.getLogger(__name__)

AGE_INTERVAL_SEC = 30.0
AUDIT_INTERVAL_SEC = 86_400.0
AGE_SCAN_ROWS = 10_000  # 离线玩家的行会停放很久，越攒越多；该投没投的一定排在最前面
AUDIT_PAGE_ROWS = 1_000
_PENDING = 1  # 四张表的待办状态同值
_PLAYER_NOT_HERE = 27006  # 场景自己答的 NOT_HERE 都带它，没带的是没找到场景

STREAMS = ("unspecified", "guild_debit", "guild_credit", "trade_debit", "trade_credit", "system_credit", "gm_recall")
PENDING_CLASSES = ("online_retry", "offline", "alert", "abandon_candidate")

UNKNOWN = Counter(
    "assetop_unknown_total",
    "Times scene answered UNKNOWN (config mismatch / stale epoch / sequence gap / signature verification failure); must alert.",
    ("service", "stream"))
OUTCOME_FLIP = Counter(
    "assetop_outcome_flip_total",
    "Times two queries of the same seq returned different final outcomes; this violates invariant I2 and must alert.",
    ("service", "stream"))
PARTIAL = Counter(
    "assetop_partial_total",
    "Partial grants; the counterpart ledger is not updated, so manual compensation is required.", ("service", "stream"))
ABANDONED = Counter(
    "assetop_abandoned_total",
    "Rows abandoned automatically (ABANDONED). Every such row is the basis for manual compensation; any increase should be audited.",
    ("service", "stream"))
_STORE_ERRORS = Counter(
    "assetop_store_errors_total",
    "Business store errors by op (list|claim|decode|ledger_read|pending_age|audit|abandon). decode is a row whose payload cannot be "
    "read back.", ("service", "op"))
_OWNED = Gauge(
    "assetop_owned_shards",
    "Due-scan shards this replica currently owns (0..64, sharded by player_id); the stable replicas should add up to 64.", ("service",))
_LOOP = LoopClock(
    "assetop_loop_last_run_unixtime",
    "Unix time at which the redelivery loop last finished a pass. The series exists only while the loop runs.", ("service",))
_OLDEST = Gauge(
    "assetop_pending_oldest_age_seconds",
    f"Age of the oldest pending row among the {AGE_SCAN_ROWS} most overdue for redelivery.", ("service", "stream"))
_ROWS = Gauge("assetop_pending_rows", "Pending rows at the daily audit by class (online_retry|offline|alert|abandon_candidate).",
              ("service", "stream", "class"))
_CLASS_OLDEST = Gauge(
    "assetop_pending_class_oldest_age_seconds",
    "Age of the oldest pending row per class at the daily audit; the stuck-row alert only looks at class=online_retry.",
    ("service", "stream", "class"))


def pending_class(created_ms: int, attempts: int, outcome: int, reason: int, abandon_before_ms: int) -> str:
    """这一行为什么还挂着（对齐 Go ClassifyPending）。"""
    if attempts and outcome == Outcome.UNKNOWN:
        return "alert"
    if created_ms < abandon_before_ms:
        return "abandon_candidate"
    if outcome == Outcome.NOT_HERE and reason != _PLAYER_NOT_HERE:
        return "offline"
    return "online_retry"


class AssetOpMetrics:
    """一家服务的重投循环报的那几条。"""

    def __init__(self, service: str, streams: Iterable[int]) -> None:
        self.service = service
        self._streams = [STREAMS[stream] for stream in streams]
        for stream in self._streams:
            for counter in (UNKNOWN, OUTCOME_FLIP, PARTIAL, ABANDONED):
                counter.inc(0, service=service, stream=stream)
        for op in ("list", "claim", "decode", "ledger_read", "pending_age", "audit", "abandon"):
            self.store_error(op, 0)

    def count(self, counter: Counter, stream: int) -> None:
        counter.inc(service=self.service, stream=STREAMS[stream] if 0 <= stream < len(STREAMS) else "other")

    def store_error(self, op: str, amount: int = 1) -> None:
        _STORE_ERRORS.inc(amount, service=self.service, op=op)

    def owned(self, shards: frozenset[int] | None) -> None:
        _OWNED.set(WORK_SHARDS if shards is None else len(shards), service=self.service)

    def round_done(self) -> None:
        _LOOP.mark(service=self.service)

    async def watch_pending(self, pool, table: str, owned: Callable[[], Awaitable[frozenset[int] | None]] | None = None) -> None:
        """每 30 秒报一次最老未决行，起来时和之后每天按类数一遍全部未决行。对账要翻完整张表，只由分到 0 号片的副本做。"""
        audit_at = 0.0
        while True:
            now_ms = time.time_ns() // 1_000_000
            await self._try("pending_age", self._read_ages(pool, table, now_ms))
            shards = await owned() if owned else None
            if shards is not None and 0 not in shards:
                _ROWS.drop(service=self.service)
                _CLASS_OLDEST.drop(service=self.service)
                audit_at = 0.0
            elif time.monotonic() >= audit_at:
                audit_at = time.monotonic() + AUDIT_INTERVAL_SEC
                await self._try("audit", self._audit(pool, table, now_ms))
            await asyncio.sleep(AGE_INTERVAL_SEC)

    async def _try(self, op: str, work: Awaitable[None]) -> None:
        try:
            await work
        except Exception:
            self.store_error(op)
            logger.error("%s asset op %s read failed", self.service, op, exc_info=True)

    async def _read_ages(self, pool, table: str, now_ms: int) -> None:
        rows = await _fetch(
            pool,
            f"SELECT stream, MIN(created_ms) FROM (SELECT stream, created_ms FROM `{table}` WHERE status = %s "
            "ORDER BY next_attempt_ms, op_id LIMIT %s) AS head GROUP BY stream", (_PENDING, AGE_SCAN_ROWS))
        oldest = {STREAMS[int(stream)]: int(created) for stream, created in rows if int(stream) < len(STREAMS)}
        for stream in self._streams:
            _OLDEST.set(max(0, now_ms - oldest.get(stream, now_ms)) / 1000, service=self.service, stream=stream)

    async def _audit(self, pool, table: str, now_ms: int) -> None:
        count: Tally[tuple[int, str]] = Tally()
        oldest: dict[tuple[int, str], int] = {}
        after = 0
        while True:
            rows = await _fetch(
                pool,
                f"SELECT op_id, stream, created_ms, attempts, last_outcome, last_reason FROM `{table}` "
                "WHERE status = %s AND op_id > %s ORDER BY op_id LIMIT %s", (_PENDING, after, AUDIT_PAGE_ROWS))
            for op_id, stream, created, attempts, outcome, reason in rows:
                key = STREAMS[int(stream)], pending_class(created, attempts, outcome, reason, now_ms - ABANDON_AFTER_MS)
                count[key] += 1
                oldest[key] = min(oldest.get(key, now_ms), created)
                after = op_id
            if len(rows) < AUDIT_PAGE_ROWS:
                break
        for stream in self._streams:
            for name in PENDING_CLASSES:
                labels = {"service": self.service, "stream": stream, "class": name}
                _ROWS.set(count[stream, name], **labels)
                _CLASS_OLDEST.set((now_ms - oldest.get((stream, name), now_ms)) / 1000, **labels)


async def _fetch(pool, sql: str, params: tuple) -> list[tuple]:
    async with portal_sql.connection(pool) as conn, conn.cursor() as cursor:
        await cursor.execute(sql, params)
        rows = await cursor.fetchall()
        await conn.rollback()  # 有的池不自动提交，读完要把事务收掉
    return list(rows)
