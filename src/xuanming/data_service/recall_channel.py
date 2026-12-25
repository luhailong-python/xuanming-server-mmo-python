"""GM 批量回收的资产通道（对齐 Go ``svc/recall_channel.go``）。

和交易、帮会同一套：待办行由重投循环签名投给玩家所在的 Scene，凭 SQL 已提交账本里的收据终结。多的只有派发：计划冻结时不分配
流水号，后台逐行持角色护栏锁分配，一批上万行不用在一个 RPC 里做完。不开自动放弃：放弃等于玩家躲够时间就把赃物带回来。
派发和重投用同一份按玩家的分工；玩家离线时指令停放，他落地时由唤醒立刻投。
"""

import asyncio
import logging
import time

from ..data.asset_ledger import Outcome
from ..data.player_rows import PlayerRowKind
from ..trade.asset_loop import AssetOpCaller, AssetOpLoop, verify_ledger_receipt
from .metrics import RECALL_DISPATCH_LOOP
from .recall import RECALL_STREAM_GM_RECALL, recall_line_of
from .sql_recall import RecallDispatch

logger = logging.getLogger(__name__)

RECALL_CALLER = "data_service"  # Scene 的 GM_RECALL 流只认它
DISPATCH_INTERVAL_SEC = 1.0
DISPATCH_BATCH = 64
DISPATCH_DEFER_MS = 30_000  # 角色冻结、流水积压都不是秒级能变的，不值得每秒问一遍


class RecallLoop(AssetOpLoop):
    name = "gm recall"
    metrics_of = RECALL_CALLER, (RECALL_STREAM_GM_RECALL,)

    def _select_rpc(self, op, now_ms: int) -> str | None:
        if op.stream != RECALL_STREAM_GM_RECALL:
            return None
        return "abort_debit" if 0 < op.deadline_ms <= now_ms else "debit"  # 取消批次会给投出去的行写截止时刻

    def _verify_receipt(self, ledger, op):
        proof = verify_ledger_receipt(self._protocol, ledger, op, caller=RECALL_CALLER)
        if proof is None or proof[0] != Outcome.APPLIED:
            return proof
        stream = next(stream for stream in ledger.streams if stream.stream == op.stream)
        receipt = next(receipt for receipt in stream.receipts if receipt.seq == op.seq)
        if recall_line_of(op.bundle, receipt.snapshot) is None:
            logger.error("[BatchRecall] committed receipt has no matching recall line op_id=%d", op.op_id)
            return None
        return *proof[:3], receipt.snapshot


class StoreLedgerReader:
    """直接读本进程存档库里已提交的资产账本，不绕 RPC。没有存档行回 None，循环接着等。"""

    def __init__(self, protocol, store) -> None:
        self._protocol, self._store = protocol, store

    async def read_sql_committed_ledger(self, player_id: int):
        found, _, raw = await self._store.read_store_row_with_release(player_id, PlayerRowKind.WALLET)
        return self._protocol.parse("player_database", raw or b"").asset_op_ledger if found else None


class RecallChannel:
    """派发循环加重投循环。"""

    def __init__(self, protocol, store, resolver, secret: bytes, *, ledger=None, owned=None, wake=None,
                 clock_ms=lambda: time.time_ns() // 1_000_000) -> None:
        self._store, self._owned, self._clock_ms = store, owned, clock_ms
        self.loop = RecallLoop(
            protocol, store, AssetOpCaller(protocol, resolver, secret, caller=RECALL_CALLER, clock_ms=clock_ms),
            ledger or StoreLedgerReader(protocol, store), clock_ms=clock_ms, owned=owned, wake=wake)

    async def run(self) -> None:
        async with asyncio.TaskGroup() as group:
            group.create_task(self.loop.run())
            group.create_task(self.loop.metrics.watch_pending(self._store.ledger, "gm_recall_op", self._owned))
            group.create_task(self._dispatch_forever())

    async def _dispatch_forever(self) -> None:
        RECALL_DISPATCH_LOOP.mark()
        while True:
            await asyncio.sleep(DISPATCH_INTERVAL_SEC)
            try:
                await self.dispatch_round()
                RECALL_DISPATCH_LOOP.mark()
            except Exception:
                logger.exception("[BatchRecall] dispatch round failed, the next one retries")

    async def dispatch_round(self) -> None:
        now = self._clock_ms()
        owned = await self._owned() if self._owned else None
        for op_id, player_id in await self._store.list_planned_recall_ops(now, DISPATCH_BATCH, owned_shards=owned):
            try:
                outcome = await self._store.dispatch_recall_op(op_id, player_id, now)
                if outcome is RecallDispatch.DEFERRED:
                    await self._store.defer_planned_recall_op(op_id, now + DISPATCH_DEFER_MS, now)
            except Exception:
                logger.exception("[BatchRecall] dispatch failed op_id=%d player=%d", op_id, player_id)
                continue
            if outcome is RecallDispatch.ROLE_GONE:
                logger.error("[BatchRecall] role deleted or unknown, nothing to recall op_id=%d player=%d", op_id, player_id)
