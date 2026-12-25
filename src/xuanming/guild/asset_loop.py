"""guild 通用资产通道循环（GuildAssetOpLoop）：GUILD_DEBIT / GUILD_CREDIT / AssetAbortDebit 与 SQL 账本强制核验。"""

from __future__ import annotations

import asyncio
import hmac
import logging
import random
import secrets
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Iterator, Sequence
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, replace
from enum import IntEnum
from typing import NamedTuple, Protocol as TypingProtocol

from google.protobuf.message import Message

from ..asset_metrics import ABANDONED, OUTCOME_FLIP, PARTIAL, UNKNOWN, AssetOpMetrics
from ..asset_redelivery import (
    ABANDON_AFTER_MS,
    ABANDON_INTERVAL_SEC,
    ABANDON_PAGE_SIZE,
    LandingWake,
    next_retry_ms,
    scene_never_saw,
)
from ..cluster import SCENE
from ..data.asset_ledger import (
    Outcome,
    canonical as asset_canonical,
    classify as classify_stream,
    receipt_matches,
)
from ..grpc_runtime import GrpcClient
from ..protocol import Protocol
from .errors import (
    AssetOpLeaseLostError,
    AssetOpOutcomeFlipError,
    AssetOpPoisonRowError,
    ERR_ASSET_PARTIAL_APPLIED,
)
from .model import (
    ASSET_OP_CALLER,
    ASSET_STREAM_GUILD_CREDIT,
    ASSET_STREAM_GUILD_DEBIT,
    OP_STATUS_ABORTED,
    OP_STATUS_APPLIED,
    OP_STATUS_APPLIED_PARTIAL,
    OP_STATUS_REJECTED,
    PendingAssetOp,
    WarOwedConvertStatus,
)
from .store import GuildStoreCore

logger = logging.getLogger(__name__)

_RPC_PATHS = {
    "debit": "/scene_node.SceneNodeGrpc/AssetDebit",
    "credit": "/scene_node.SceneNodeGrpc/AssetCredit",
    "abort_debit": "/scene_node.SceneNodeGrpc/AssetAbortDebit",
}
_LEDGER_PATH = "/data_service.DataService/GetPlayerAssetOpLedger"

DEFAULT_REQUERY_DELAYS_SEC = (0.1, 0.2, 0.4)
# 帮徽买断待退款的转换节拍：一页 50 行，一轮至多 500 行，看不完下一轮从断点接着看。
EMBLEM_REFUND_INTERVAL_SEC = 10.0
EMBLEM_REFUND_PAGE_SIZE = 50
EMBLEM_REFUND_MAX_ROWS = 500

_SYNC_DELIVERY: ContextVar[bool] = ContextVar("guild_asset_sync_delivery", default=False)


@contextmanager
def sync_delivery() -> Iterator[None]:
    """玩家 RPC 里当场投递时套上：他手上拿着回包，结局就在里面，终结推送据此不再重复告诉他。

    没有人拿着回包的投递（Kafka 结算、后台重投）不要套，否则收款人什么提示也收不到。
    """
    token = _SYNC_DELIVERY.set(True)
    try:
        yield
    finally:
        _SYNC_DELIVERY.reset(token)


def is_sync_delivery() -> bool:
    return _SYNC_DELIVERY.get()


class LoopAction(IntEnum):
    FINALIZE = 1
    AWAIT_DURABLE = 2
    RETRY = 3
    ALERT = 4


@dataclass(frozen=True, slots=True)
class AssetCallResult:
    """单次 Scene 资产 RPC 或 SQL 已提交账本核验结果。"""

    outcome: int = int(Outcome.UNKNOWN)
    reason: int = 0
    durable: bool = False
    sql_committed: bool = False
    partial: bool = False
    local: bool = False  # 没找到玩家所在的场景，请求根本没发出去
    absent: bool = False  # 连位置都没有：他不在线，下次上线一定会进场

    @property
    def is_scene_terminal(self) -> bool:
        return self.outcome in (int(Outcome.APPLIED), int(Outcome.REJECTED))


class LedgerSnapshot(NamedTuple):
    """data_service.GetPlayerAssetOpLedger 读取结果。

    `player_released` 只说明此刻没有场景持有这名玩家，正常下线存完盘就是这样，不代表角色没了。
    """

    ledger: Message | None
    player_released: bool = False


@dataclass(frozen=True, slots=True)
class SceneTarget:
    """已定位到的 Scene 节点目标。"""

    endpoint: str
    call: Callable[..., Awaitable[bytes]]


class SceneResolver(TypingProtocol):
    """按 player_id 解析目标 Scene 节点（返回 (None, True) 表示确认离线）。"""

    async def resolve(self, player_id: int) -> tuple[SceneTarget | None, bool]: ...


class SqlCommittedLedgerReader(TypingProtocol):
    """强读玩家 SQL 已提交资产账本（data_service.GetPlayerAssetOpLedger）。"""

    async def read_sql_committed_ledger(self, player_id: int) -> LedgerSnapshot: ...


def sign_asset_op(rpc: str, request: Message, caller: str, secret: bytes, now_ms: int) -> None:
    """按 mmorpg-asset-op/v1 跨语言规范就地写入 AssetOpAuth 签名。"""
    if not caller or len(secret) < 32:
        raise ValueError("guild asset op signer requires caller and >=32-byte secret")
    request.auth.caller = caller
    request.auth.timestamp_ms = now_ms
    request.auth.signature_hex = hmac.digest(secret, asset_canonical(rpc, request), "sha256").hex()


def build_asset_op_request(protocol: Protocol, op: PendingAssetOp, *, caller: str = ASSET_OP_CALLER) -> Message:
    """将待办资产行组装为 AssetOpRequest（未签名，填入 caller 供收据摘要校验）。"""
    req = protocol.message(
        "AssetOpRequest",
        player_id=op.player_id,
        stream=op.stream,
        seq=op.seq,
        correlation_id=op.correlation_id,
        tx_type=op.tx_type,
        stream_epoch=op.stream_epoch,
    )
    req.bundle.CopyFrom(op.bundle)
    req.auth.caller = caller
    return req


def _snapshot_has_instances(snapshot: Message | None) -> bool:
    if snapshot is None:
        return False
    return len(snapshot.items) > 0 or (snapshot.HasField("pet") and int(snapshot.pet.pet_id) != 0)


def verify_ledger_receipt(
    protocol: Protocol,
    ledger: Message,
    op: PendingAssetOp,
) -> tuple[int, bool, int] | None:
    """核对 SQL 已提交账本中的位图、收据身份与非托管约束；未满足返回 None。"""
    streams = [st for st in ledger.streams if int(st.stream) == op.stream]
    if len(streams) != 1 or int(streams[0].stream_epoch) != op.stream_epoch:
        return None
    stream = streams[0]
    outcome = classify_stream(stream, op.stream_epoch, op.seq)
    if outcome not in (Outcome.APPLIED, Outcome.REJECTED):
        return None
    matching = [row for row in stream.receipts if int(row.seq) == op.seq]
    if len(matching) != 1:
        return None
    receipt = matching[0]
    identity_req = build_asset_op_request(protocol, op, caller=ASSET_OP_CALLER)
    if not receipt_matches(receipt, identity_req):
        return None
    receipt_snap = receipt.snapshot if receipt.HasField("snapshot") else None
    if _snapshot_has_instances(receipt_snap):
        # 帮会通道仅扣货币/发可堆叠道具，不应出现实例托管快照
        return None

    partial = op.seq in stream.partial_seqs
    if outcome == Outcome.APPLIED:
        reason = ERR_ASSET_PARTIAL_APPLIED if partial else 0
    else:
        reason = next((int(row.reason_tip_id) for row in stream.rejections if int(row.seq) == op.seq), 0)
    return int(outcome), partial, reason


def decide_action(res: AssetCallResult, error: BaseException | None) -> LoopAction:
    if error is not None:
        if isinstance(error, AssetOpOutcomeFlipError):
            return LoopAction.ALERT
        return LoopAction.RETRY
    if res.outcome == int(Outcome.UNKNOWN):
        return LoopAction.ALERT
    if res.outcome in (int(Outcome.APPLIED), int(Outcome.REJECTED)):
        if res.durable and res.sql_committed:
            return LoopAction.FINALIZE
        return LoopAction.AWAIT_DURABLE
    if res.outcome in (int(Outcome.RETRY), int(Outcome.NOT_HERE)):
        return LoopAction.RETRY
    return LoopAction.ALERT


def determine_final_status(rpc: str, res: AssetCallResult, op: PendingAssetOp) -> int | None:
    """将终结结局映射为 GuildAssetOpStatus（含粘性 27007 与 abort_debit -> ABORTED）。"""
    if res.outcome == int(Outcome.APPLIED):
        if (
            res.partial
            or op.last_reason == ERR_ASSET_PARTIAL_APPLIED
            or res.reason == ERR_ASSET_PARTIAL_APPLIED
        ):
            return OP_STATUS_APPLIED_PARTIAL
        return OP_STATUS_APPLIED
    if res.outcome == int(Outcome.REJECTED):
        if rpc == "abort_debit" and res.reason == 0:
            return OP_STATUS_ABORTED
        return OP_STATUS_REJECTED
    return None


def carry_partial_reason(op: PendingAssetOp, res: AssetCallResult) -> AssetCallResult:
    """保持 27007 部分发放证据在重排时的粘性，绝不被后续 0/RETRY 覆盖。"""
    if (
        (op.last_reason == ERR_ASSET_PARTIAL_APPLIED or res.partial)
        and res.reason != ERR_ASSET_PARTIAL_APPLIED
    ):
        return replace(res, reason=ERR_ASSET_PARTIAL_APPLIED)
    return res


class GrpcDataServiceLedgerReader:
    """经 data_service.DataService/GetPlayerAssetOpLedger 强读 SQL 已提交账本。"""

    def __init__(
        self,
        protocol: Protocol,
        call: Callable[..., Awaitable[bytes]],
        *,
        timeout_sec: float = 0.3,
    ) -> None:
        self._protocol = protocol
        self._call = call
        self._timeout_sec = timeout_sec

    async def read_sql_committed_ledger(self, player_id: int) -> LedgerSnapshot:
        req = self._protocol.message("data_service.GetPlayerAssetOpLedgerRequest", player_id=player_id)
        raw = await self._call(
            _LEDGER_PATH,
            req.SerializeToString(deterministic=True),
            timeout=self._timeout_sec,
        )
        resp = self._protocol.parse("data_service.GetPlayerAssetOpLedgerResponse", raw)
        if not resp.found:
            return LedgerSnapshot(ledger=None, player_released=bool(resp.player_released))
        return LedgerSnapshot(ledger=resp.ledger, player_released=bool(resp.player_released))


class RedisEtcdSceneResolver:
    """生产场景定位器：读 Redis ``player:{id}:location`` -> 查 etcd Scene 节点 -> 复用 GrpcClient。"""

    def __init__(self, protocol: Protocol, redis_client, directory, *, call_timeout_sec: float = 0.8) -> None:
        self._protocol = protocol
        self._redis = redis_client
        self._directory = directory
        self._call_timeout_sec = call_timeout_sec
        self._clients: dict[str, GrpcClient] = {}

    async def resolve(self, player_id: int) -> tuple[SceneTarget | None, bool]:
        raw = await self._redis.get(f"player:{{{player_id}}}:location")
        if not raw:
            return None, True
        loc = self._protocol.parse("storage.PlayerLocation", bytes(raw))
        if not loc.node_id:
            return None, False
        try:
            node_id = int(loc.node_id)
        except ValueError:
            return None, False
        info = await self._directory.lookup(SCENE, int(loc.zone_id), node_id)
        if info is None or not info.grpc_endpoint.ip or not 0 < info.grpc_endpoint.port < 65536:
            return None, False
        ip = info.grpc_endpoint.ip
        endpoint = (
            f"[{ip}]:{info.grpc_endpoint.port}"
            if ":" in ip and not ip.startswith("[")
            else f"{ip}:{info.grpc_endpoint.port}"
        )
        client = self._clients.get(endpoint)
        if client is None:
            client = self._clients[endpoint] = GrpcClient(
                endpoint, timeout=self._call_timeout_sec, enable_retries=False
            )
        return SceneTarget(endpoint=endpoint, call=client.call), False

    async def close(self) -> None:
        clients = list(self._clients.values())
        self._clients.clear()
        if clients:
            await asyncio.gather(*(c.close() for c in clients), return_exceptions=True)


class GuildAssetOpCaller:
    """负责签名、调用 SceneNodeGrpc.Asset{Debit,Credit,AbortDebit} 及未落盘短重查。"""

    def __init__(
        self,
        protocol: Protocol,
        resolver: SceneResolver,
        secret: bytes,
        *,
        caller: str = ASSET_OP_CALLER,
        call_timeout_sec: float = 0.8,
        requery_delays_sec: Sequence[float] = DEFAULT_REQUERY_DELAYS_SEC,
        clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
    ) -> None:
        if len(secret) < 32:
            raise ValueError("MMORPG_ASSET_OP_SECRET_GUILD must be at least 32 bytes")
        self._protocol = protocol
        self._resolver = resolver
        self._secret = secret
        self._caller = caller
        self._call_timeout_sec = call_timeout_sec
        self._requery_delays = tuple(requery_delays_sec)
        self._clock_ms = clock_ms

    async def do(self, rpc: str, op: PendingAssetOp) -> tuple[AssetCallResult, BaseException | None]:
        if rpc not in _RPC_PATHS:
            return AssetCallResult(), ValueError(f"unsupported guild asset op rpc: {rpc!r}")
        try:
            target, absent = await self._resolver.resolve(op.player_id)
        except Exception as exc:
            return AssetCallResult(), exc
        if target is None:
            return AssetCallResult(outcome=int(Outcome.NOT_HERE), local=True, absent=absent), None

        res, err = await self._invoke(target, rpc, op)
        if err is not None:
            return AssetCallResult(), err

        if res.outcome == int(Outcome.NOT_HERE):
            try:
                next_target, _ = await self._resolver.resolve(op.player_id)
            except Exception:
                next_target = None
            if next_target is not None and next_target.endpoint != target.endpoint:
                res2, err2 = await self._invoke(next_target, rpc, op)
                if err2 is not None:
                    return AssetCallResult(), err2
                target, res = next_target, res2

        if not res.is_scene_terminal or res.durable:
            return res, None
        return await self._requery(target, rpc, op, res)

    async def _invoke(
        self, target: SceneTarget, rpc: str, op: PendingAssetOp
    ) -> tuple[AssetCallResult, BaseException | None]:
        req = build_asset_op_request(self._protocol, op, caller=self._caller)
        sign_asset_op(rpc, req, self._caller, self._secret, self._clock_ms())
        try:
            raw = await target.call(_RPC_PATHS[rpc], req.SerializeToString(), timeout=self._call_timeout_sec)
        except Exception as exc:
            return AssetCallResult(), exc
        resp = self._protocol.parse("AssetOpResponse", raw)
        reason = int(resp.reason.id)
        if resp.partial and reason == 0:
            reason = ERR_ASSET_PARTIAL_APPLIED
        return (
            AssetCallResult(
                outcome=int(resp.outcome),
                reason=reason,
                durable=bool(resp.durable),
                partial=bool(resp.partial),
            ),
            None,
        )

    async def _requery(
        self, target: SceneTarget, rpc: str, op: PendingAssetOp, last: AssetCallResult
    ) -> tuple[AssetCallResult, BaseException | None]:
        for delay in self._requery_delays:
            if delay > 0:
                await asyncio.sleep(delay)
            res, err = await self._invoke(target, rpc, op)
            if err is not None or not res.is_scene_terminal:
                return last, None
            if res.outcome != last.outcome:
                return res, AssetOpOutcomeFlipError(
                    f"scene outcome flipped op_id={op.op_id} seq={op.seq} {last.outcome} -> {res.outcome}"
                )
            last = res
            if res.durable:
                return res, None
        return last, None


class GuildAssetOpLoop:
    """guild 资产通道重投循环（2s 间隔，两段 ListDue，强制 SQL 已提交账本门禁）。"""

    def __init__(
        self,
        protocol: Protocol,
        store: GuildStoreCore,
        caller: GuildAssetOpCaller,
        ledger_reader: SqlCommittedLedgerReader,
        *,
        interval_sec: float = 2.0,
        batch: int = 100,
        workers: int = 8,
        lease_ms: int = 10_000,
        base_backoff_ms: int = 1_000,
        max_backoff_ms: int = 60_000,
        await_durable_delay_ms: int = 500,
        poison_delay_ms: int = 3_600_000,
        ledger_read_min_attempts: int = 3,
        clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
        rnd: Callable[[], float] | None = None,
        owned: Callable[[], Awaitable[frozenset[int] | None]] | None = None,
        wake: LandingWake | None = None,
    ) -> None:
        """``owned`` 给出本副本负责的片，不给就扫全部。接了 ``wake``，离线玩家的指令才会停放。"""
        if ledger_reader is None:
            raise ValueError("GuildAssetOpLoop requires a SqlCommittedLedgerReader")
        self._protocol = protocol
        self._store = store
        self._caller = caller
        self._ledger_reader = ledger_reader
        self._interval_sec = interval_sec
        self._batch = batch
        self._workers = workers
        self._lease_ms = lease_ms
        self._base_backoff_ms = base_backoff_ms
        self._max_backoff_ms = max_backoff_ms
        self._await_durable_delay_ms = await_durable_delay_ms
        self._poison_delay_ms = poison_delay_ms
        self._ledger_read_min_attempts = ledger_read_min_attempts
        self._clock_ms = clock_ms
        self._rnd = rnd if rnd is not None else random.random
        self._slots = asyncio.Semaphore(workers)
        self._owned, self._wake = owned, wake
        self._refund_cursor = (0, 0, 0)
        self._abandon_cursor = 0
        self.metrics = AssetOpMetrics("guild", (ASSET_STREAM_GUILD_DEBIT, ASSET_STREAM_GUILD_CREDIT))

    async def run(self, *, stop_event: asyncio.Event | None = None) -> None:
        """三条互不等待的循环：重投到期的资产指令；把帮徽买断的待退款转成退款指令；放弃挂了太久的指令。"""
        wake = self._wake.listening(self._store.list_pending_asset_ops, self._deliver) if self._wake else nullcontext()
        async with wake, asyncio.TaskGroup() as loops:
            loops.create_task(self._every(self._interval_sec, self.tick, stop_event))
            loops.create_task(self._every(EMBLEM_REFUND_INTERVAL_SEC, self.convert_emblem_refunds_once, stop_event))
            loops.create_task(self._every(ABANDON_INTERVAL_SEC, self.abandon_stale_once, stop_event))

    @staticmethod
    async def _every(
        interval_sec: float, step: Callable[[], Awaitable[object]], stop_event: asyncio.Event | None
    ) -> None:
        while stop_event is None or not stop_event.is_set():
            try:
                await step()
            except Exception:
                logger.error("guild asset op loop round failed step=%s", step.__name__, exc_info=True)
            if stop_event is None:
                await asyncio.sleep(interval_sec)
            else:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=interval_sec)
                except asyncio.TimeoutError:
                    pass

    async def convert_emblem_refunds_once(self) -> Counter[str]:
        """一轮待退款转换：逐行现发指令号，转成 GUILD_CREDIT 退款指令，由重投循环投递。返回各去向的行数。

        读到表尾回到表头。某人本轮已判收不了（未决已满、角色冻结），他名下其余行本轮不再试也不再发号；
        一行失败只影响这一行。每个副本都跑，两个副本同时转一行时由他的护栏副本行锁排队，后到的读到行已不在。
        """
        stats: Counter[str] = Counter()
        waiting: set[int] = set()
        while stats["scanned"] < EMBLEM_REFUND_MAX_ROWS:
            page = await self._store.list_emblem_refund_owed(self._refund_cursor, EMBLEM_REFUND_PAGE_SIZE)
            for owed in page:
                stats["scanned"] += 1
                if owed.player_id not in waiting:
                    try:
                        status = await self._store.convert_emblem_refund_owed(
                            owed, await self._store.allocate_op_id(), self._clock_ms()
                        )
                    except Exception:
                        stats["failed"] += 1
                        logger.error(
                            "guild emblem refund conversion failed purchase_op_id=%d player=%d",
                            owed.purchase_op_id,
                            owed.player_id,
                            exc_info=True,
                        )
                    else:
                        if status == WarOwedConvertStatus.CONVERTED:
                            stats["converted"] += 1
                        elif status == WarOwedConvertStatus.ABANDONED:
                            # 挂起判定挡着有欠款的角色进删角冻结，走到这里说明角色是绕过护栏删掉的。
                            stats["abandoned"] += 1
                            logger.error(
                                "guild emblem refund abandoned, player removed purchase_op_id=%d player=%d",
                                owed.purchase_op_id,
                                owed.player_id,
                            )
                        elif status in (WarOwedConvertStatus.STILL_FULL, WarOwedConvertStatus.FROZEN):
                            stats["waiting"] += 1
                            waiting.add(owed.player_id)
                self._refund_cursor = owed.cursor()
            if len(page) < EMBLEM_REFUND_PAGE_SIZE:
                self._refund_cursor = (0, 0, 0)
                break
        if stats["scanned"]:
            logger.info("guild emblem refund round %s", dict(stats))
        return stats

    async def abandon_stale_once(self) -> int:
        """终结挂了 180 天还没有结局的指令，退还同「被拒」；返回放弃了几笔。

        不可逆，所以先要证明场景从没处理过、今后也不会再收到它：其实扣过款再退是复制，其实还能发的奖励作废是丢东西。
        证据不全就只还租约，下回翻到再看；账本里已有结局的由重投循环照那个结局终结。
        """
        now = self._clock_ms()
        page = await self._store.list_abandon_candidates(
            now - ABANDON_AFTER_MS, self._abandon_cursor, ABANDON_PAGE_SIZE
        )
        self._abandon_cursor = page[-1][0] if len(page) == ABANDON_PAGE_SIZE else 0
        abandoned = 0
        for op_id, player_id in page:
            op = await self._claim(op_id, player_id)
            if op is None:
                continue
            try:
                if await scene_never_saw(op, now, self._ledger_reader.read_sql_committed_ledger):
                    await self._store.abandon_asset_op(op, now)
                    abandoned += 1
                    self.metrics.count(ABANDONED, op.stream)
                    logger.warning(  # 事后人工补偿靠它定位
                        "guild asset op abandoned op_id=%d player=%d kind=%d seq=%d created_ms=%d last_send_ms=%d",
                        op.op_id,
                        op.player_id,
                        op.kind,
                        op.seq,
                        op.created_ms,
                        op.last_send_ms,
                    )
                    continue
            except AssetOpLeaseLostError:
                continue  # 判定期间被别人接管，他可能已经发出请求
            except Exception:
                self.metrics.store_error("abandon")
                logger.error("guild asset op abandon check failed op_id=%d", op.op_id, exc_info=True)
            await self._store.release_asset_op_lease(op, now)
        return abandoned

    async def tick(self) -> int:
        now = self._clock_ms()
        try:
            owned = await self._owned() if self._owned else None
            self.metrics.owned(owned)
            keys = await self._store.list_due_asset_ops(now, self._batch, owned_shards=owned)
        except Exception:
            self.metrics.store_error("list")
            logger.error("guild asset loop failed to list due ops", exc_info=True)
            keys = []

        results = await asyncio.gather(*(self._deliver(*key) for key in keys), return_exceptions=False)
        self.metrics.round_done()
        return sum(1 for done in results if done)

    async def _deliver(self, op_id: int, player_id: int) -> bool:
        async with self._slots:
            return await self.claim_and_process(op_id, player_id)

    async def deliver_now(self, op_id: int, player_id: int) -> AssetCallResult | None:
        """按租约认领单条资产指令并尝试即时投递与终结。"""
        op = await self._claim(op_id, player_id)
        return None if op is None else await self.process_one(op)

    async def _claim(self, op_id: int, player_id: int) -> PendingAssetOp | None:
        """领不到（别人正持有、已终结、行坏了、读库出错）返回 None。"""
        now = self._clock_ms()
        token = secrets.randbits(64) | 1
        try:
            return await self._store.claim_asset_op(
                op_id,
                player_id,
                now,
                now + self._lease_ms,
                now + self._poison_delay_ms,
                token,
            )
        except AssetOpPoisonRowError:
            self.metrics.store_error("decode")
            logger.error("guild asset op poison payload postponed op_id=%d", op_id)
            return None
        except Exception:
            self.metrics.store_error("claim")
            logger.error("guild asset op claim failed op_id=%d", op_id, exc_info=True)
            return None

    async def claim_and_process(self, op_id: int, player_id: int) -> bool:
        return (await self.deliver_now(op_id, player_id)) is not None

    def _select_rpc(self, op: PendingAssetOp, now_ms: int) -> str | None:
        if op.stream not in (ASSET_STREAM_GUILD_DEBIT, ASSET_STREAM_GUILD_CREDIT):
            return None
        if op.stream == ASSET_STREAM_GUILD_DEBIT and op.deadline_ms > 0 and now_ms >= op.deadline_ms:
            return "abort_debit"
        return "debit" if op.stream == ASSET_STREAM_GUILD_DEBIT else "credit"

    async def process_one(self, op: PendingAssetOp) -> AssetCallResult:
        now = self._clock_ms()
        rpc = self._select_rpc(op, now)
        if rpc is None:
            self.metrics.count(UNKNOWN, op.stream)
            logger.error("guild asset op invalid stream op_id=%d stream=%d", op.op_id, op.stream)
            await self._reschedule(op, now + self._max_backoff_ms, AssetCallResult(), now)
            return AssetCallResult()

        res, err = await self._caller.do(rpc, op)

        if err is None and res.local and op.attempts >= self._ledger_read_min_attempts:
            res = await self._try_offline_ledger(op, res)

        # 终结前一律强制核对 SQL 已提交账本，不以 Scene 在线回包直接入账。
        if err is None and not res.sql_committed and res.is_scene_terminal:
            res, err = await self._verify_sql_commit(op, res)

        action = decide_action(res, err)
        if action == LoopAction.FINALIZE:
            final_status = determine_final_status(rpc, res, op)
            if final_status is None:
                logger.error("guild asset op could not determine final status op_id=%d", op.op_id)
                await self._reschedule(op, now + self._max_backoff_ms, res, now)
                return res
            finalized = await self._store.finalize_asset_op(
                op,
                final_status,
                res.outcome,
                res.reason,
                now,
            )
            if finalized and final_status == OP_STATUS_APPLIED_PARTIAL:
                self.metrics.count(PARTIAL, op.stream)
                logger.error(
                    "guild partial asset op finalized to APPLIED_PARTIAL op_id=%d player=%d seq=%d",
                    op.op_id,
                    op.player_id,
                    op.seq,
                )
            return res

        if action == LoopAction.AWAIT_DURABLE:
            await self._reschedule(op, now + self._await_durable_delay_ms, res, now)
            return res

        if action == LoopAction.RETRY:
            next_ms = next_retry_ms(
                now, op.attempts, self._base_backoff_ms, self._max_backoff_ms, self._rnd,
                can_park=self._wake is not None and res.absent,
            )
            stored = AssetCallResult(outcome=int(Outcome.RETRY)) if err is not None else res
            await self._reschedule(op, next_ms, stored, now)
            return res

        self.metrics.count(OUTCOME_FLIP if isinstance(err, AssetOpOutcomeFlipError) else UNKNOWN, op.stream)
        logger.error(
            "guild asset op alert, staying pending op_id=%d seq=%d outcome=%d reason=%d err=%s",
            op.op_id,
            op.seq,
            res.outcome,
            res.reason,
            err,
        )
        await self._reschedule(op, now + self._max_backoff_ms, res, now)
        return res

    async def _try_offline_ledger(self, op: PendingAssetOp, res: AssetCallResult) -> AssetCallResult:
        """人不在线也可能是场景处理完、存了盘才下线的：账本里有结局就用它，没有就还是「没找到人」。"""
        try:
            snap = await self._ledger_reader.read_sql_committed_ledger(op.player_id)
        except Exception:
            self.metrics.store_error("ledger_read")
            logger.error("guild offline ledger read failed op_id=%d", op.op_id, exc_info=True)
            return res
        if snap.ledger is not None:
            verified = verify_ledger_receipt(self._protocol, snap.ledger, op)
            if verified is not None:
                outcome, partial, reason = verified
                logger.info(
                    "guild offline ledger outcome recovered op_id=%d seq=%d outcome=%d partial=%s",
                    op.op_id,
                    op.seq,
                    outcome,
                    partial,
                )
                return AssetCallResult(
                    outcome=outcome,
                    reason=reason,
                    durable=True,
                    sql_committed=True,
                    partial=partial,
                )
        return res

    async def _verify_sql_commit(
        self, op: PendingAssetOp, res: AssetCallResult
    ) -> tuple[AssetCallResult, BaseException | None]:
        unproved = replace(res, durable=False, sql_committed=False)
        try:
            snap = await self._ledger_reader.read_sql_committed_ledger(op.player_id)
        except Exception:
            self.metrics.store_error("ledger_read")
            logger.error("guild SQL commit ledger verification failed op_id=%d", op.op_id, exc_info=True)
            return unproved, None
        if snap.ledger is None:
            return unproved, None
        verified = verify_ledger_receipt(self._protocol, snap.ledger, op)
        if verified is None:
            return unproved, None
        outcome, ledger_partial, ledger_reason = verified
        if outcome != res.outcome:
            return unproved, AssetOpOutcomeFlipError(
                f"SQL ledger outcome differs from scene op_id={op.op_id} scene={res.outcome} ledger={outcome}"
            )
        combined_partial = ledger_partial or res.partial
        combined_reason = ledger_reason or res.reason
        if combined_partial and combined_reason == 0:
            combined_reason = ERR_ASSET_PARTIAL_APPLIED
        return (
            AssetCallResult(
                outcome=outcome,
                reason=combined_reason,
                durable=True,
                sql_committed=True,
                partial=combined_partial,
            ),
            None,
        )

    async def _reschedule(
        self, op: PendingAssetOp, next_attempt_ms: int, res: AssetCallResult, now_ms: int
    ) -> None:
        carried = carry_partial_reason(op, res)
        try:
            await self._store.reschedule_asset_op(
                op,
                next_attempt_ms,
                carried.outcome,
                carried.reason,
                carried.durable,
                carried.local,
                now_ms,
            )
        except AssetOpLeaseLostError:
            logger.info("guild asset op lease taken over op_id=%d seq=%d", op.op_id, op.seq)
