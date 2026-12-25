"""运营处置、交易人工处置与商城管理的下游客户端（对应 Java GmOpsController 的目录、GameOpsRpc、GameTradeAdmin、GameMallAdmin）。

写命令都带流水生成的批准记录，批准号就是请求号，下游按它判重。确定的拒绝记成 REJECTED；其余失败都可能已经执行，
记成结果未知，能不能用原申请重试由目录逐条给出。
"""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

import aiohttp
import grpc
from yarl import URL

from ..grpc_runtime import GrpcClient, sign_service_call
from ..http_body import read_limited
from ..mall_game.auth import sign_v1
from ..protocol import Protocol
from .access import OPS_TARGETS
from .clients import _dict_to_message, _invalid, _invoke_unary, _message_to_dict, connect
from .config import MIN_ADMIN_TOKEN_BYTES, MIN_HMAC_SECRET_BYTES, GmAdminConfig
from .journal import CallFailure

# 服务端填的字段里的三个占位：申请的原因、操作人、冻结时刻；别的值原样写进正文。
REASON, OPERATOR, NOW_MS = "$reason", "$operator", "$nowMs"


@dataclass(frozen=True, slots=True)
class OpsCommand:
    """一条可发起的运营处置。"""

    target: str
    name: str
    method: str  # gRPC 方法路径；商城走 HTTP，为空
    fields: frozenset[str]  # 发起人能填的正文字段
    filled: Mapping[str, object]  # 服务端填的字段，发起人不能自己填
    request_id_field: str  # 放行时填成批准号，下游按它判重；空 = 这条没有请求号
    retryable: bool  # 下游按批准号判重、或重放天然收敛才是 True
    preview: Mapping[str, object] | None  # 演练时再覆盖的字段；None = 不能预览

    def body(self, fields_in: Mapping[str, Any], operator: str, reason: str, now_ms: int) -> dict[str, Any]:
        placeholders = {REASON: reason, OPERATOR: operator, NOW_MS: str(now_ms)}
        return {**fields_in, **{name: placeholders.get(value, value) for name, value in self.filled.items()}}


def _command(target: str, name: str, method: str, fields: str, filled: Mapping[str, object] = {},
             request_id_field: str = "", retryable: bool = True, preview: Mapping[str, object] | None = None) -> OpsCommand:
    return OpsCommand(target, name, method, frozenset(fields.split()), filled, request_id_field, retryable, preview)


_WHO = {"operator": OPERATOR, "reason": REASON}
_REHEARSABLE, _REHEARSE = {**_WHO, "dryRun": False}, {"dryRun": True}
# 唯一的白名单，与 Java GmOpsController.COMMANDS 逐条一致。
OPS_COMMANDS: dict[str, OpsCommand] = {f"{command.target}/{command.name}": command for command in (
    # 商城按 (主体, 请求号) 幂等，请求号由客户端填。
    _command("mall", "manual/orders/resolve", "", "orderId action", {"reason": REASON}),
    _command("mall", "manual/refunds/resolve", "", "orderId channel paymentTransactionId action externalRefundId", {"reason": REASON}),
    _command("mall", "manual/consignments/resolve", "", "listingId action", {"reason": REASON}),
    _command("mall", "manual/incomes/dispute", "", "orderId action amountFen caseId", {"reason": REASON}),
    _command("mall", "skus/create", "", "skuId terms stock"),
    _command("mall", "skus/update", "", "skuId expectedRevision terms"),
    _command("mall", "skus/stock", "", "skuId expectedRevision delta"),
    # 账号类重放都收敛到同一个终态。
    _command("account", "ScheduleAccountDeletion", "/loginpb.LoginAdmin/ScheduleAccountDeletion", "playerId", _WHO),
    _command("account", "RemovePlayersFromAccounts", "/loginpb.LoginAdmin/RemovePlayersFromAccounts", "playerIds",
             _REHEARSABLE, preview=_REHEARSE),
    _command("account", "ResetAccountRealName", "/loginpb.LoginAdmin/ResetAccountRealName", "playerId account", _WHO),
    # 回收：批次按请求号判重；撤批次、终结回收行按状态收敛。批次先预览拿到 planDigest 再发起。
    _command("recall", "BatchRecallItems", "/data_service.DataService/BatchRecallItems",
             "playerIds itemConfigId currencyType timeStart timeEnd txTypes recallKind expectedPlanDigest",
             _REHEARSABLE, "requestId", preview=_REHEARSE),
    _command("recall", "CancelRecallBatch", "/data_service.DataService/CancelRecallBatch", "requestId", _WHO),
    _command("recall", "ResolveRecallOp", "/data_service.DataService/ResolveRecallOp", "opId finalStatus", _WHO),
    # 登记「这条指令已人工处置」：之后这些流水永久按已消费处理，做完撤不回；重放回「早已登记」。
    _command("recall", "RegisterRecallReviewHandled", "/data_service.DataService/RegisterRecallReviewHandled",
             "recallKind itemConfigId currencyType playerId correlationId txIds reviewReason", _WHO),
    # 处罚按请求号加内容摘要判重，冻结时刻随申请冻结；强制作废重放会被当成已是终态，不能重试。
    _command("inbox", "GmSanctionPlayer", "/player_inbox.PlayerInboxAdmin/GmSanctionPlayer",
             "playerId blockGain unblockGain attachDebt blockItemGain unblockItemGain", {**_WHO, "issuedAtMs": NOW_MS}, "requestId"),
    # VoidItem 的 reason 是作废原因枚举（发起人选），申请原因写进 note。
    _command("inbox", "VoidItem", "/player_inbox.PlayerInboxAdmin/VoidItem", "playerId domain seq reason mode",
             {"operator": OPERATOR, "note": REASON}, retryable=False),
    # 付款被渠道撤销后收回送出的礼物：按送礼方与签发时间窗选礼单（可再限定礼单号），先预览拿到 planDigest 再发起。
    _command("inbox", "RevokeCosmeticGifts", "/player_inbox.PlayerInboxAdmin/RevokeCosmeticGifts",
             "senderPlayerId issuedSinceMs issuedUntilMs giftIds expectedPlanDigest", _REHEARSABLE, "requestId", preview=_REHEARSE),
    # 榜单按 (榜, 代, 请求号) 判重；请求里没有操作人与原因字段，两人记在批准记录里。
    _command("rank", "RemoveRankEntry", "/rankpb.RankAdmin/RemoveRankEntry", "boardId generation entityId",
             request_id_field="requestId"),
    # 滞留阵容终结后重放回「已有终局」，不能重试；发起前先演练拿到成局摘要。
    _command("match", "ResolveStrandedFormation", "/match.MatchInternal/ResolveStrandedFormation",
             "battleId expectDigest expectTarget",
             {"operatorName": OPERATOR, "reason": REASON, "mode": "STRANDED_FORMATION_MODE_ABORT"}, retryable=False,
             preview={"mode": "STRANDED_FORMATION_MODE_DRY_RUN"}),
)}

MALL_READS = frozenset(("manual/list", "order-view", "skus/list"))
# 商城对确定拒绝的回包状态；其余（503、5xx、超时、断连）都可能已经提交。
_MALL_REFUSALS = frozenset((400, 401, 403, 404, 409, 413))
_MALL_TIMEOUT = aiohttp.ClientTimeout(total=8, connect=3)
_MAX_MALL_RESPONSE_BYTES = 262_144

_LIST_CONTRACTS = "/trade.TradeAdmin/ListManualContracts"
_RESOLVE_CONTRACT = "/trade.TradeAdmin/ResolveManualContract"
_TRADE_VERDICT = "MANUAL_CONTRACT_VERDICT_"

# 确定的拒绝，下游没有执行；其余状态码的写命令都记成结果未知。
_OPS_REFUSED_CODES = frozenset((
    grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.INVALID_ARGUMENT,
    grpc.StatusCode.UNIMPLEMENTED, grpc.StatusCode.FAILED_PRECONDITION, grpc.StatusCode.NOT_FOUND,
    grpc.StatusCode.ALREADY_EXISTS, grpc.StatusCode.OUT_OF_RANGE,
))


@dataclass(frozen=True, slots=True)
class _Channel:
    """一个下游：连接与调用方证明。有 ``caller`` 就签 ServiceCallAuth，否则带 x-admin-token。"""

    client: GrpcClient | None
    credential: str = field(repr=False)
    caller: str = ""

    @property
    def enabled(self) -> bool:
        minimum = MIN_HMAC_SECRET_BYTES if self.caller else MIN_ADMIN_TOKEN_BYTES
        return self.client is not None and len(self.credential.encode("utf-8")) >= minimum


def _in_band_refusal(reply: Mapping[str, Any]) -> tuple[str, int] | None:
    """回包里的拒绝，(说明, 提示码)：都表示下游没有改动，所以按确定的拒绝记，要做就重新发起。"""
    if code := reply.get("errorCode"):
        return f"error_code {code}", 0
    if tip := int(reply.get("errorMessage", {}).get("id", 0)):
        return f"tip {tip}", tip
    verdict = reply.get("verdict", "")
    if verdict and not verdict.endswith("_ELIGIBLE"):
        return f"{verdict} {reply.get('refusal', '')}".strip(), 0
    return None


class GameOpsClient:
    def __init__(self, protocol: Protocol, config: GmAdminConfig,
                 *, clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000) -> None:
        self._protocol, self._config, self._clock_ms = protocol, config, clock_ms

        def channel(target: str, credential: str, caller: str = "") -> _Channel:
            client = connect(target, plaintext=config.plaintext, budget_sec=config.request_budget_sec)
            return _Channel(client, credential, caller)

        self._channels = {
            "account": channel(config.login_service, config.login_admin_token),
            "recall": channel(config.data_service, config.data_admin_token),
            "inbox": channel(config.inbox_service, config.inbox_admin_token),
            "rank": channel(config.rank_service, config.rank_admin_secret, "admin"),
            "match": channel(config.match_service, config.match_formation_secret, "ops-formation"),
            "trade": channel(config.trade_service, config.trade_admin_secret, "ops-commerce"),
        }
        self._http: aiohttp.ClientSession | None = None

    async def close(self) -> None:
        for channel in self._channels.values():
            if channel.client is not None:
                await channel.client.close()
        if self._http is not None:
            await self._http.close()

    def enabled(self, target: str) -> bool:
        if target == "mall":
            return bool(self._config.mall_url) and len(self._config.mall_admin_secret.encode("utf-8")) >= MIN_HMAC_SECRET_BYTES
        return self._channels[target].enabled

    def status(self) -> dict[str, bool]:
        return {target: self.enabled(target) for target in OPS_TARGETS}

    async def _call(self, target: str, method: str, payload: Mapping[str, Any], *, writing: bool,
                    refused_codes: frozenset = _OPS_REFUSED_CODES) -> dict[str, Any]:
        channel = self._channels[target]
        if not channel.enabled:
            raise CallFailure("NOT_CONFIGURED", "该下游的管理通道未配置", outcome_unknown=False)
        try:
            request = _dict_to_message(self._protocol, method, payload)
        except Exception as exc:
            raise _invalid("处置请求不符合游戏协议") from exc
        metadata = ()
        if channel.caller:
            sign_service_call(method, request, channel.caller, self._clock_ms(), channel.credential.encode("utf-8"))
        else:
            metadata = (("x-admin-token", channel.credential),)
        return _message_to_dict(await _invoke_unary(
            self._protocol, channel.client, method, request, timeout=self._config.request_budget_sec, writing=writing,
            unknown_message="处置结果未知，请用原申请重试或刷新核对", metadata=metadata, refused_codes=refused_codes,
        ))

    # -- 运营处置 ----------------------------------------------------------------------------------

    async def preview(self, command: OpsCommand, body: Mapping[str, Any]) -> dict[str, Any]:
        """演练：不进流水、不带批准记录；发起前用它拿计划摘要，批准人用它核对现状。"""
        return await self._call(command.target, command.method, {**body, **command.preview}, writing=False)

    async def execute(self, frozen: dict[str, Any]) -> dict[str, Any]:
        """放行一条冻结的运营处置，给流水当发送方。"""
        command = OPS_COMMANDS.get(f"{frozen['target']}/{frozen['command']}")
        if command is None:
            raise _invalid("这条申请的命令已不受支持")
        body = dict(frozen["body"])
        if command.request_id_field:
            body[command.request_id_field] = frozen["requestId"]
        if "approval" in frozen:
            body["approval"] = frozen["approval"]
        if command.target == "mall":
            return await self._mall(command.name, {**body, "requestId": frozen["requestId"]}, writing=True)
        reply = await self._call(command.target, command.method, body, writing=True)
        if refusal := _in_band_refusal(reply):
            raise CallFailure("REFUSED", f"下游拒绝执行：{refusal[0]}", outcome_unknown=False, tip_id=refusal[1])
        return reply

    # -- 交易人工处置 ------------------------------------------------------------------------------

    async def trade_contracts(self, after_updated_ms: str, after_commerce_id: str, limit: int) -> dict[str, Any]:
        """转人工的合同，一页最多 ``limit`` 条；游标是两个十进制字符串。"""
        return await self._trade(_LIST_CONTRACTS, {
            "afterUpdatedMs": after_updated_ms, "afterCommerceId": after_commerce_id, "limit": limit}, writing=False)

    async def trade_show(self, commerce_id: str) -> dict[str, Any]:
        """读合同、腿、两方归属，并逐个动作试算；不写。"""
        return await self._trade(_RESOLVE_CONTRACT, {"commerceId": commerce_id, "mode": "MANUAL_CONTRACT_MODE_SHOW"}, writing=False)

    async def trade_dry_run(self, frozen: Mapping[str, Any]) -> dict[str, Any]:
        """与执行同一锁序、同一判据算计划；不写。"""
        return await self._trade(_RESOLVE_CONTRACT, {**frozen, "mode": "MANUAL_CONTRACT_MODE_DRY_RUN"}, writing=False)

    async def trade_execute(self, frozen: dict[str, Any]) -> dict[str, Any]:
        """执行，给流水当发送方。同一批准号重放 trade 回 OK；读库失败、提交结果未知或连接问题用原批准号重试由它判重。"""
        reply = await self._trade(_RESOLVE_CONTRACT, {**frozen, "mode": "MANUAL_CONTRACT_MODE_EXECUTE"}, writing=True)
        verdict = reply.get("verdict", "").removeprefix(_TRADE_VERDICT)
        if verdict == "OK":
            return reply
        if verdict in ("NOT_FOUND", "REFUSED", "VERSION_CHANGED"):
            raise CallFailure(verdict, f"交易服务拒绝执行：{reply.get('refusal', '')}", outcome_unknown=False)
        if verdict == "RETRY":
            raise CallFailure("TRADE_RETRY", "交易服务本次读库失败，未改动；可用原命令重试", outcome_unknown=True)
        raise CallFailure("INVALID_RESPONSE", "交易服务回包无法判定，请刷新核对", outcome_unknown=True)

    async def _trade(self, method: str, payload: Mapping[str, Any], *, writing: bool) -> dict[str, Any]:
        return await self._call("trade", method, payload, writing=writing, refused_codes=frozenset((
            grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED,
            grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.UNIMPLEMENTED)))

    # -- 商城 --------------------------------------------------------------------------------------

    async def mall_read(self, command: str, body: Mapping[str, Any]) -> dict[str, Any]:
        """只读查询，不进流水；任何失败都是确定的「没读到」。"""
        assert command in MALL_READS
        return await self._mall(command, body, writing=False)

    async def _mall(self, command: str, body: Mapping[str, Any], *, writing: bool) -> dict[str, Any]:
        """POST ``/internal/admin/<command>``：HMAC v1、角色 admin，签名覆盖主体、时刻、nonce、原始路径与正文摘要。"""
        if not self.enabled("mall"):
            raise CallFailure("NOT_CONFIGURED", "商城管理通道未配置", outcome_unknown=False)
        if approval := body.get("approval"):
            body = {**body, "approval": {**approval, "approvedAtMs": int(approval["approvedAtMs"])}}  # 商城按数字收
        data = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        url = URL(f"{self._config.mall_url.rstrip('/')}/internal/admin/{command}", encoded=True)
        subject, sent_ms, nonce = self._config.mall_admin_subject, str(self._clock_ms()), str(uuid.uuid4())
        headers = {
            "Content-Type": "application/json", "X-Commerce-Subject": subject,
            "X-Commerce-Timestamp": sent_ms, "X-Commerce-Nonce": nonce,
            "X-Commerce-Signature": sign_v1(
                self._config.mall_admin_secret, "admin", subject, sent_ms, nonce, "POST", url.raw_path, data),
        }
        if self._http is None:
            self._http = aiohttp.ClientSession(timeout=_MALL_TIMEOUT, trust_env=False)
        try:
            async with self._http.post(url, data=data, headers=headers, allow_redirects=False) as response:
                status, raw = response.status, await read_limited(response.content, _MAX_MALL_RESPONSE_BYTES)
            reply = json.loads(raw) if len(raw) <= _MAX_MALL_RESPONSE_BYTES else None
        except (aiohttp.ClientError, TimeoutError, OSError, ValueError, RecursionError):
            status, reply = 0, None
        if status == 200 and isinstance(reply, dict):
            return reply
        if status in _MALL_REFUSALS:
            detail = reply.get("error", "") if isinstance(reply, dict) else ""
            raise CallFailure(f"HTTP_{status}", f"商城拒绝执行：{detail}", outcome_unknown=False)
        raise CallFailure(f"HTTP_{status}" if status else "UNAVAILABLE",
                          "商城处置结果未知，请用原申请重试或刷新核对" if writing else "商城服务调用未完成", outcome_unknown=writing)
