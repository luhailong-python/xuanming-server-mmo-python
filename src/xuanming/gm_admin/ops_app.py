"""``/gm/ops`` 与 ``/gm/trade``：要双人复核的运营处置、商城管理与交易人工处置（对应 Java GmOpsController、GmTradeController）。

发起人看现状、演练，填好的参数冻结成草稿；批准人看冻结的参数与当场重跑的演练，批准即执行。
「两人不同」只在流水里判，下游再核一遍批准记录。
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable

from aiohttp import web

from .journal import BaseGmJournal, GmHttpError
from .ops import OPS_COMMANDS, GameOpsClient, OpsCommand
from .web_input import (
    DEFAULT_MAX_BODY_BYTES,
    bad,
    check_fields,
    decline_input,
    ok,
    parse_int_query,
    parse_json_object,
    positive_uint64,
    principal,
    reason_text,
    require_permission,
    text,
    uuid_field,
)

_OPS_FIELDS = frozenset(("target", "command", "body", "reason"))
_ORDER_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,64}")
_MALL_CURSOR_RE = re.compile(r"[A-Za-z0-9:_-]{0,128}")
_MALL_CURSORS = ("afterOrderId", "afterListingId", "afterRefundCursor")

_TRADE_READ, _TRADE_PREPARE, _TRADE_APPROVE = "gm:trade:read", "gm:trade:prepare", "gm:trade:approve"
_TRADE_ACTIONS = frozenset((
    "resume", "reissue", "refund", "partial", "redirect", "void-auction", "close-as-is",
    "seller-violation", "seller-violation-revoke", "seller-credit-restore",
))
_TRADE_FIELDS = frozenset((
    "clientRequestId", "commerceId", "action", "expectVersion", "expectTarget", "reason",
    "parts", "party", "toPlayerId", "linkedCommerceId", "linkedVersion",
))
_TARGET_NAME_RE = re.compile(r"[A-Za-z0-9._-]{1,64}")


def _page_limit(request: web.Request) -> int:
    limit = parse_int_query(request, "limit", 50)
    if not 1 <= limit <= 100:
        bad("每页条数须为 1 至 100")
    return limit


def _journal_routes(base: str, journal: BaseGmJournal, kind: str, list_commands) -> list[web.RouteDef]:
    """列表、详情、审计三条只读路由，两类命令相同。"""

    async def commands(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        page, page_size = parse_int_query(request, "page", 1), parse_int_query(request, "pageSize", 50)
        return ok(await list_commands(page, page_size, request.query.get("status")))

    async def command(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        return ok(await journal.get(positive_uint64(request.match_info["id"], "命令号"), kind))

    async def audit(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        return ok(await journal.audit_history(positive_uint64(request.match_info["id"], "命令号"), kind))

    return [web.get(base, commands), web.get(base + "/{id}", command), web.get(base + "/{id}/audit", audit)]


def ops_routes(journal: BaseGmJournal, ops: GameOpsClient,
               clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000) -> list[web.RouteDef]:
    async def status(request: web.Request) -> web.Response:
        principal(request)
        return ok({"dualControl": journal.dual_control, "targets": ops.status()})

    # -- 商城只读 ----------------------------------------------------------------------------------

    async def mall_manual(request: web.Request) -> web.Response:
        """人工待办：订单、退款、寄售三类，各自翻页。"""
        require_permission(request, "gm:mall:read")
        cursors = {name: request.query.get(name, "") for name in _MALL_CURSORS}
        if not all(_MALL_CURSOR_RE.fullmatch(value) for value in cursors.values()):
            bad("翻页游标无效")
        return ok(await ops.mall_read("manual/list", {**cursors, "limit": _page_limit(request)}))

    async def mall_order(request: web.Request) -> web.Response:
        require_permission(request, "gm:mall:read")
        order_id = request.match_info["orderId"]
        if not _ORDER_ID_RE.fullmatch(order_id):
            bad("订单号无效")
        return ok(await ops.mall_read("order-view", {"orderId": order_id}))

    async def mall_skus(request: web.Request) -> web.Response:
        require_permission(request, "gm:mall:read")
        after = parse_int_query(request, "afterSkuId", 0)
        if not 0 <= after < 1 << 63:
            bad("翻页参数无效")
        return ok(await ops.mall_read("skus/list", {"afterSkuId": after, "limit": _page_limit(request)}))

    # -- 预览、发起、放行、驳回 --------------------------------------------------------------------

    async def requested(request: web.Request, action: str, extra: frozenset[str]) -> tuple[str, OpsCommand, dict]:
        """(操作人, 目录里的命令, 整个输入)。正文只收目录列出的字段：服务端填的那些，发起人带了就拒绝。"""
        principal(request)
        body = await parse_json_object(request, DEFAULT_MAX_BODY_BYTES)
        check_fields(body, _OPS_FIELDS | extra)
        command = OPS_COMMANDS.get(f"{text(body, 'target', 1, 32)}/{text(body, 'command', 1, 64)}")
        if command is None:
            bad("未知的运营处置命令")
        actor = require_permission(request, f"gm:{command.target}:{action}")
        if not isinstance(body.get("body"), dict):
            bad("body 必须是对象")
        check_fields(body["body"], command.fields)
        return actor, command, body

    async def preview(request: web.Request) -> web.Response:
        actor, command, body = await requested(request, "read", frozenset())
        if command.preview is None:
            bad("这条命令没有预览")
        reason = text(body, "reason", 1, 191) if "reason" in body else "preview"
        return ok(await ops.preview(command, command.body(body["body"], actor, reason, clock_ms())))

    async def prepare(request: web.Request) -> web.Response:
        actor, command, body = await requested(request, "prepare", frozenset(("clientRequestId",)))
        client_id, reason = uuid_field(body), reason_text(body)
        return ok(await journal.prepare_ops(actor, client_id, reason, {
            "target": command.target, "command": command.name, "retryable": command.retryable,
            "body": command.body(body["body"], actor, reason, clock_ms()),
        }))

    async def target_of(request: web.Request) -> tuple[str, str]:
        """(命令号, 下游)：命令取自流水里冻结的请求，目录里已经没有的一律拒绝。"""
        principal(request)
        command_id = positive_uint64(request.match_info["id"], "命令号")
        frozen = (await journal.get(command_id, "OPS"))["request"]
        if f"{frozen['target']}/{frozen['command']}" not in OPS_COMMANDS:
            raise GmHttpError(409, "这条申请的命令已不受支持")
        return command_id, frozen["target"]

    async def send(request: web.Request) -> web.Response:
        command_id, target = await target_of(request)
        actor = require_permission(request, f"gm:{target}:approve")
        if not ops.enabled(target):
            raise GmHttpError(503, "该下游的管理通道未配置")
        return ok(await journal.send_ops(command_id, actor, ops.execute))

    async def decline(request: web.Request) -> web.Response:
        command_id, target = await target_of(request)
        actor, reason, own_only = await decline_input(request, f"gm:{target}:prepare", f"gm:{target}:approve")
        return ok(await journal.decline(command_id, actor, reason, "OPS", own_only=own_only))

    return [
        web.get("/gm/ops/status", status),
        web.get("/gm/ops/mall/manual", mall_manual),
        web.get("/gm/ops/mall/orders/{orderId}", mall_order),
        web.get("/gm/ops/mall/skus", mall_skus),
        web.post("/gm/ops/preview", preview),
        web.post("/gm/ops/drafts", prepare),
        web.post("/gm/ops/commands/{id}/send", send),
        web.post("/gm/ops/commands/{id}/decline", decline),
        *_journal_routes("/gm/ops/commands", journal, "OPS", journal.list_ops),
    ]


def trade_routes(journal: BaseGmJournal, ops: GameOpsClient) -> list[web.RouteDef]:
    """交易人工处置。执行结果由「合同版本 + 动作 + 参数」决定，版本一变 trade 就拒绝，所以批准人看到的就是会执行的。"""

    async def status(request: web.Request) -> web.Response:
        require_permission(request, _TRADE_READ)
        return ok({"enabled": ops.enabled("trade"), "dualControl": journal.dual_control})

    async def contracts(request: web.Request) -> web.Response:
        require_permission(request, _TRADE_READ)
        after = [request.query.get(name, "0") for name in ("afterUpdatedMs", "afterCommerceId")]
        for value in after:
            if value != "0":
                positive_uint64(value, "翻页游标")
        return ok(await ops.trade_contracts(*after, _page_limit(request)))

    async def show(request: web.Request) -> web.Response:
        require_permission(request, _TRADE_READ)
        return ok(await ops.trade_show(positive_uint64(request.match_info["commerceId"], "合同号")))

    async def prepare(request: web.Request) -> web.Response:
        """参数先过一次演练，trade 判定可行才冻结成草稿；不可行把原因原样回给发起人，不建草稿。"""
        actor = require_permission(request, _TRADE_PREPARE)
        body = await parse_json_object(request, DEFAULT_MAX_BODY_BYTES)
        check_fields(body, _TRADE_FIELDS)
        client_id, reason = uuid_field(body), reason_text(body)
        frozen = {
            "commerceId": positive_uint64(body.get("commerceId"), "合同号"),
            "action": text(body, "action", 1, 32),
            "expectVersion": positive_uint64(body.get("expectVersion"), "合同版本"),
            "expectTarget": text(body, "expectTarget", 1, 64),
        }
        if frozen["action"] not in _TRADE_ACTIONS:
            bad("未知动作")
        if not _TARGET_NAME_RE.fullmatch(frozen["expectTarget"]):
            bad("环境名只能是 1~64 个字母、数字或 . _ -")
        # 每个动作只收自己的参数，多给的由 trade 判为用法错误，这里只做形状检查。
        if "parts" in body:
            parts = body["parts"]
            if not isinstance(parts, list) or len(parts) > 16:
                bad("缺口最多 16 条")
            if not all(isinstance(part, str) and part.strip() and len(part) <= 256 for part in parts):
                bad("缺口格式无效")
            frozen["parts"] = parts
        if "party" in body:
            if body["party"] not in ("seller", "buyer"):
                bad("改绑方只能是 seller 或 buyer")
            frozen["party"] = body["party"]
        for name in ("toPlayerId", "linkedCommerceId", "linkedVersion"):
            if name in body:
                frozen[name] = positive_uint64(body[name], name)
        plan = await ops.trade_dry_run({**frozen, "operator": actor, "reason": reason})
        if plan.get("verdict") != "MANUAL_CONTRACT_VERDICT_OK":
            verdict = plan.get("verdict", "").removeprefix("MANUAL_CONTRACT_VERDICT_")
            raise GmHttpError(409, f"交易服务判定不可执行：{verdict} {plan.get('refusal', '')}".rstrip())
        return ok({"command": await journal.prepare_trade_manual(actor, client_id, reason, frozen), "plan": plan})

    async def dry_run(request: web.Request) -> web.Response:
        """批准前重算一遍计划：批准人看到的是当前合同上的结果，不是发起那一刻的。"""
        require_permission(request, _TRADE_READ)
        command = await journal.get(positive_uint64(request.match_info["id"], "命令号"), "TRADE_MANUAL")
        return ok(await ops.trade_dry_run(command["request"]))

    async def send(request: web.Request) -> web.Response:
        actor = require_permission(request, _TRADE_APPROVE)
        if not ops.enabled("trade"):
            raise GmHttpError(503, "交易管理通道未配置")
        return ok(await journal.send_trade_manual(
            positive_uint64(request.match_info["id"], "命令号"), actor, ops.trade_execute))

    async def decline(request: web.Request) -> web.Response:
        actor, reason, own_only = await decline_input(request, _TRADE_PREPARE, _TRADE_APPROVE)
        return ok(await journal.decline(
            positive_uint64(request.match_info["id"], "命令号"), actor, reason, "TRADE_MANUAL", own_only=own_only))

    return [
        web.get("/gm/trade/status", status),
        web.get("/gm/trade/manual-contracts", contracts),
        web.get("/gm/trade/manual-contracts/{commerceId}", show),
        web.post("/gm/trade/manual/drafts", prepare),
        web.post("/gm/trade/manual/commands/{id}/dry-run", dry_run),
        web.post("/gm/trade/manual/commands/{id}/send", send),
        web.post("/gm/trade/manual/commands/{id}/decline", decline),
        *_journal_routes("/gm/trade/manual/commands", journal, "TRADE_MANUAL", journal.list_trade_manual),
    ]
