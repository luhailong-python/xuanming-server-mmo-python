"""gm_admin HTTP 接口层（对齐 Java GmController、GmPlayerCommandController、GmOidcLogin，另有健康探针）。

设计要点：
- 除健康探针与登录入口外，每个请求先由中间件认出操作人，认不出就 401。企业登录模式只认 ``X-Access-Token`` 里的会话，
  操作人与权限都来自会话；本机口令模式认 ``X-Admin-Key`` / ``X-Gm-Token``，操作人取 ``X-Gm-Operator``，
  ``X-Gm-Permissions`` 可以收窄权限；
- ``/gm/ops`` 与 ``/gm/trade`` 在 ``ops_app.py``；
- 统一响应信封 ``{"success": bool, "code": int, "message": str, "result": ...}`` 与严格 JSON 解析
  （拒收重复键、NaN/Infinity、未知字段、超限请求体）。
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import re
import time
import uuid
from collections.abc import Callable
from typing import Any

from aiohttp import web

from .access import ALL_GM_PERMISSIONS, GATEWAY_WRITE, Principal
from .clients import (
    MAX_ITEM_GRANT_COUNT,
    MAX_PLAYER_LEVEL,
    PLAYER_OPERATIONS,
    PLAYER_OPERATIONS_BY_CODE,
    GameServicesClient,
    has_iso_control,
)
from .config import GmAdminConfig
from .journal import (
    PLAYER_DRAFT_TTL_MS,
    BaseGmJournal,
    CallFailure,
    GmHttpError,
    MailCampaignManifest,
)
from .ops import GameOpsClient
from .ops_app import ops_routes, trade_routes
from .sso import GmSso, LoginFailure
from .web_input import (
    DEFAULT_MAX_BODY_BYTES,
    PRINCIPAL,
    bad,
    check_fields,
    decimal_int64,
    decline_input,
    error,
    integer,
    ok,
    parse_int_query,
    parse_json_object,
    principal,
    require_permission,
    text,
    uuid_field,
)

logger = logging.getLogger(__name__)

# 登录入口本身就是登录过程，此时还没有操作人；退出自己核令牌。
_OPEN_PATHS = frozenset((
    "/actuator/health", "/actuator/health/liveness", "/actuator/health/readiness",
    "/gm/sso/config", "/gm/sso/authorize", "/gm/sso/token", "/sys/logout",
))
_SESSION_HEADER = "X-Access-Token"

# -- 请求字段白名单（与 Java GmController / GmPlayerCommandController 逐项对齐） ----------------------

_ID = "[1-9][0-9]{0,18}"
# 网关管理面的写操作单人可做，要个人身份与留痕；只转发这张白名单里的方法与路径。
_GATEWAY_WRITES = tuple(map(re.compile, (
    "POST /admin/zones",
    f"(PUT|DELETE) /admin/zones/{_ID}",
    f"POST /admin/zones/{_ID}/(maintenance|open|create-role/close|create-role/open)",
    f"PUT /admin/zones/{_ID}/role-capacity",
    "POST /admin/whitelist",
    f"DELETE /admin/whitelist/{_ID}/{_ID}",
    "POST /admin/announcements",
    f"DELETE /admin/announcements/{_ID}",
    "PUT /admin/killswitch",
    r"DELETE /admin/killswitch\?key=[A-Za-z0-9_.$*%-]{1,320}",
)))

_DRAFT_FIELDS = frozenset((
    "clientRequestId",
    "playerId",
    "title",
    "body",
    "reason",
    "currencyType",
    "currencyAmount",
    "itemConfigId",
    "itemCount",
    "currencies",
    "items",
    "validDays",
))
_SYSTEM_MAIL_FIELDS = frozenset(("clientRequestId", "title", "body", "reason", "validDays"))
_CAMPAIGN_FIELDS = frozenset((
    "clientRequestId",
    "title",
    "body",
    "reason",
    "currencies",
    "items",
    "recipientPlayerIds",
    "validDays",
))
_PLAYER_DRAFT_FIELDS = frozenset(("clientRequestId", "playerId", "operation", "arguments", "reason"))
_CURRENCY_ENTRY_FIELDS = frozenset(("currencyType", "amount"))
_ITEM_ENTRY_FIELDS = frozenset(("configId", "count"))

_CAMPAIGN_MAX_BODY_BYTES = 512 * 1024
_MAX_CURRENCIES = 4
_MAX_ITEMS = 16
_MAX_TOTAL_ITEM_COUNT = 4096
_INT32_MAX = (1 << 31) - 1

_PLAYER_OP_DESCRIPTION = "仅开发或测试服，目标玩家须在线且处于可操作状态；草稿5分钟内有效，执行结果未知时禁止重发。"
READY_STATE_KEY: web.AppKey[dict[str, bool]] = web.AppKey("gm_ready_state", dict)


def _native_principal(request: web.Request, config: GmAdminConfig) -> Principal:
    """本机开发用的共用口令。操作人是请求自己报的，所以这个模式只许监听回环地址（见 ``GmAdminConfig``）。"""
    configured = config.admin_token.strip() if isinstance(config.admin_token, str) else ""
    if not configured:
        raise GmHttpError(401, "请先登录管理员账号")

    admin_keys = request.headers.getall("X-Admin-Key", [])
    gm_tokens = request.headers.getall("X-Gm-Token", [])
    supplied = [*admin_keys, *gm_tokens]
    if len(supplied) != 1:
        raise GmHttpError(401, "请先登录管理员账号")

    expected_digest = hashlib.sha256(configured.encode("utf-8")).digest()
    actual_digest = hashlib.sha256(supplied[0].encode("utf-8")).digest()
    if not hmac.compare_digest(expected_digest, actual_digest):
        raise GmHttpError(401, "请先登录管理员账号")

    op_headers = request.headers.getall("X-Gm-Operator", [])
    if len(op_headers) > 1:
        raise GmHttpError(401, "管理员身份无效或名称过长")
    operator = op_headers[0] if op_headers else "admin"
    if (
        not operator.strip()
        or len(operator.encode("utf-8")) > 64
        or "|" in operator
        or has_iso_control(operator)
    ):
        raise GmHttpError(401, "管理员身份无效或名称过长")

    perm_headers = request.headers.getall("X-Gm-Permissions", [])
    if perm_headers:
        requested = {item.strip() for header in perm_headers for item in header.split(",") if item.strip()}
        permissions = ALL_GM_PERMISSIONS.intersection(requested)
    else:
        permissions = ALL_GM_PERMISSIONS
    return Principal(operator, permissions)


def _build_attachments(
    input_data: dict[str, Any],
    services: GameServicesClient,
    *,
    allow_legacy_flat: bool,
) -> dict[str, Any]:
    attachments: dict[str, Any] = {}
    has_currency_array = input_data.get("currencies") is not None
    has_item_array = input_data.get("items") is not None
    raw_flat_amount = input_data.get("currencyAmount")
    has_flat_currency = (
        allow_legacy_flat
        and raw_flat_amount is not None
        and (not isinstance(raw_flat_amount, str) or bool(raw_flat_amount.strip()))
    )
    has_flat_item = allow_legacy_flat and (
        input_data.get("itemConfigId") is not None or input_data.get("itemCount") is not None
    )

    if has_currency_array and (has_flat_currency or (allow_legacy_flat and input_data.get("currencyType") is not None)):
        bad("货币附件不能同时混用数组和单字段格式")
    if has_item_array and has_flat_item:
        bad("物品附件不能同时混用数组和单字段格式")

    currency_count = 0
    if has_currency_array:
        entries = input_data.get("currencies")
        if not isinstance(entries, list) or len(entries) > _MAX_CURRENCIES:
            bad("货币附件数组格式非法或超过 4 种上限")
        seen_currencies: set[int] = set()
        out_currencies: list[dict[str, Any]] = []
        for entry in entries:
            if not isinstance(entry, dict):
                bad("货币附件项必须是对象")
            check_fields(entry, _CURRENCY_ENTRY_FIELDS)
            currency_type = integer(entry, "currencyType", 0, _INT32_MAX)
            if not services.supports_currency(currency_type):
                bad("未知币种")
            if currency_type in seen_currencies:
                bad("货币附件不能包含重复币种")
            seen_currencies.add(currency_type)
            amount = decimal_int64(text(entry, "amount", 1, 19), "货币数量")
            out_currencies.append({"currencyType": currency_type, "amount": amount})
            currency_count += 1
        if out_currencies:
            attachments["currencies"] = out_currencies
    elif has_flat_currency:
        amount = decimal_int64(text(input_data, "currencyAmount", 1, 19), "货币数量")
        currency_type = (
            integer(input_data, "currencyType", 0, _INT32_MAX)
            if input_data.get("currencyType") is not None
            else 0
        )
        if not services.supports_currency(currency_type):
            bad("未知币种")
        attachments["currencies"] = [{"currencyType": currency_type, "amount": amount}]
        currency_count = 1

    item_entries = 0
    total_items = 0
    if has_item_array:
        entries = input_data.get("items")
        if not isinstance(entries, list) or len(entries) > _MAX_ITEMS:
            bad("物品附件数组格式非法或超过 16 种上限")
        seen_items: set[int] = set()
        out_items: list[dict[str, Any]] = []
        for entry in entries:
            if not isinstance(entry, dict):
                bad("物品附件项必须是对象")
            check_fields(entry, _ITEM_ENTRY_FIELDS)
            config_id = integer(entry, "configId", 1, _INT32_MAX)
            if config_id in seen_items:
                bad("物品附件不能包含重复配置 ID")
            seen_items.add(config_id)
            count = integer(entry, "count", 1, _MAX_TOTAL_ITEM_COUNT)
            total_items += count
            if total_items > _MAX_TOTAL_ITEM_COUNT:
                bad("单封邮件物品总数不能超过 4096")
            out_items.append({"configId": config_id, "count": count})
            item_entries += 1
        if out_items:
            attachments["items"] = out_items
    elif has_flat_item:
        config_id = integer(input_data, "itemConfigId", 1, _INT32_MAX)
        count = integer(input_data, "itemCount", 1, _MAX_TOTAL_ITEM_COUNT)
        attachments["items"] = [{"configId": config_id, "count": count}]
        item_entries = 1

    if currency_count == 0 and item_entries == 0:
        bad("至少填写一种货币或物品附件")
    return attachments


def _validate_player_command_arguments(
    operation: str,
    args: dict[str, Any],
    services: GameServicesClient,
) -> dict[str, Any]:
    result: dict[str, Any] = {}
    if operation in ("currency.add", "currency.deduct", "currency.block", "currency.unblock"):
        amount_required = operation in ("currency.add", "currency.deduct")
        check_fields(args, frozenset(("currencyType", "amount")) if amount_required else frozenset(("currencyType",)))
        currency_type = integer(args, "currencyType", 0, _INT32_MAX)
        if not services.supports_currency(currency_type):
            bad("未知币种")
        result["currencyType"] = currency_type
        if amount_required:
            result["amount"] = decimal_int64(text(args, "amount", 1, 19), "货币数量")
    elif operation == "player.level":
        check_fields(args, frozenset(("level",)))
        result["level"] = integer(args, "level", 1, MAX_PLAYER_LEVEL)
    elif operation == "pet.grant":
        check_fields(args, frozenset(("petTableId",)))
        result["petTableId"] = integer(args, "petTableId", 1, _INT32_MAX)
    elif operation == "item.grant":
        check_fields(args, frozenset(("configId", "count")))
        result["configId"] = integer(args, "configId", 1, _INT32_MAX)
        result["count"] = integer(args, "count", 1, MAX_ITEM_GRANT_COUNT)
    else:
        bad("未知 GM 操作")
    return result


def create_gm_app(
    journal: BaseGmJournal,
    services: GameServicesClient,
    config: GmAdminConfig,
    ops: GameOpsClient,
    *,
    sso: GmSso | None = None,
    clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
    ready: bool = True,
) -> web.Application:
    """构建 gm_admin ``aiohttp.web.Application``，挂载全部 GM 路由与健康探针。``sso`` 只在企业登录模式给。"""
    if config.oidc != (sso is not None):
        raise ValueError("gm_admin sso must be given exactly in oidc mode")
    state = {"ready": ready}

    @web.middleware
    async def error_middleware(request: web.Request, handler):
        try:
            return await handler(request)
        except GmHttpError as err:
            return error(err.status, err.message)
        except CallFailure as err:
            return error(502, f"游戏服务调用未完成：{err.code}")
        except LoginFailure as err:
            logger.warning("GM OIDC login failed: %s", err)
            return (error(502, "身份提供方暂时不可用，请稍后再试") if err.unavailable
                    else error(401, "登录未通过身份校验，请重新登录"))
        except web.HTTPException as err:
            return error(err.status, err.reason)
        except Exception:
            logger.error("unhandled GM HTTP error path=%s", request.path, exc_info=True)
            return error(500, "GM 服务内部错误")

    @web.middleware
    async def identity_middleware(request: web.Request, handler):
        if request.path not in _OPEN_PATHS:
            if sso is None:
                request[PRINCIPAL] = _native_principal(request, config)
            elif (who := await sso.principal(request.headers.get(_SESSION_HEADER, ""))) is not None:
                request[PRINCIPAL] = who
            else:
                raise GmHttpError(401, "请先登录管理员账号")
        return await handler(request)

    app = web.Application(
        client_max_size=_CAMPAIGN_MAX_BODY_BYTES + 4096,
        middlewares=[error_middleware, identity_middleware],
    )
    app[READY_STATE_KEY] = state

    def _require_mail_enabled() -> None:
        if not services.mail_enabled:
            raise GmHttpError(503, "邮件服务未配置，暂不能发放")

    def _require_player_commands_enabled() -> None:
        if not services.player_commands_enabled:
            raise GmHttpError(503, "玩家 GM 管理通道未配置或未完成服务部署")

    # -- 健康探针 -------------------------------------------------------------------------------------

    async def health(_request: web.Request) -> web.Response:
        status_code = 200 if state["ready"] else 503
        return web.json_response({"status": "UP" if state["ready"] else "DOWN"}, status=status_code)

    async def liveness(_request: web.Request) -> web.Response:
        return web.json_response({"status": "UP"}, status=200)

    async def readiness(_request: web.Request) -> web.Response:
        status_code = 200 if state["ready"] else 503
        return web.json_response({"status": "UP" if state["ready"] else "OUT_OF_SERVICE"}, status=status_code)

    # -- 企业登录 -------------------------------------------------------------------------------------

    def _enterprise_login() -> GmSso:
        if sso is None:
            raise GmHttpError(404, "当前为本机口令模式，未启用企业登录")
        return sso

    async def sso_config(_request: web.Request) -> web.Response:
        return ok({"mode": config.identity_mode})

    async def sso_authorize(_request: web.Request) -> web.Response:
        return ok({"url": await _enterprise_login().authorize()})

    async def sso_token(request: web.Request) -> web.Response:
        login = _enterprise_login()
        body = await parse_json_object(request, DEFAULT_MAX_BODY_BYTES)
        return ok({"token": await login.login(text(body, "code", 1, 2048), text(body, "state", 1, 64))})

    async def logout(request: web.Request) -> web.Response:
        await _enterprise_login().logout(request.headers.get(_SESSION_HEADER, ""))
        return ok(None)

    # -- 总览、网关管理面与玩家查询 ---------------------------------------------------------------------

    async def overview(request: web.Request) -> web.Response:
        who = principal(request)
        if not who.permissions:
            raise GmHttpError(403, "没有此 GM 操作权限")
        result = await services.overview(include_zones=who.has_permission("gm:zone:read"))
        # 只给页面看：开着时把「发送」显示成「批准并发送」，自己发起的标成不能自批。规则本身在流水里。
        return ok({**result, "dualControl": journal.dual_control})

    async def gateway_admin(request: web.Request) -> web.Response:
        """网关管理面写操作的唯一人用入口：网关口令留在服务端，操作人取登录身份。原样带回网关的状态码与正文。"""
        actor = require_permission(request, GATEWAY_WRITE)
        body = await parse_json_object(request, DEFAULT_MAX_BODY_BYTES)
        check_fields(body, frozenset(("method", "path", "body")))
        method, path = text(body, "method", 3, 6), text(body, "path", 1, 400)
        if not any(rule.fullmatch(f"{method} {path}") for rule in _GATEWAY_WRITES):
            bad("不支持的网关管理操作")
        payload = body.get("body")
        if payload is not None and not isinstance(payload, dict):
            bad("body 必须是对象")
        if not re.fullmatch(r"[A-Za-z0-9._@-]{1,64}", actor):
            bad("当前管理员名称不能作为网关操作人")
        return ok(await services.gateway_write(method, path, payload, actor))

    async def get_player(request: web.Request) -> web.Response:
        require_permission(request, "gm:player:read")
        player_id = decimal_int64(request.match_info["playerId"], "玩家 ID")
        return ok(await services.player(player_id))

    # -- 个人邮件（5 路由） ---------------------------------------------------------------------------

    async def prepare_mail(request: web.Request) -> web.Response:
        actor = require_permission(request, "gm:mail:prepare")
        _require_mail_enabled()
        input_data = await parse_json_object(request, DEFAULT_MAX_BODY_BYTES)
        check_fields(input_data, _DRAFT_FIELDS)
        client_id = uuid_field(input_data)
        player_id = decimal_int64(text(input_data, "playerId", 1, 19), "玩家 ID")
        frozen_input = {
            "senderKind": 1,
            "title": text(input_data, "title", 1, 128),
            "body": text(input_data, "body", 0, 4096),
            "validDays": integer(input_data, "validDays", 1, 30),
            "attachments": _build_attachments(input_data, services, allow_legacy_flat=True),
        }
        reason = text(input_data, "reason", 1, 191)
        player_view = await services.player(player_id)
        if not player_view.get("found", False):
            bad("未找到目标玩家，请核对玩家 ID")
        return ok(await journal.prepare(actor, client_id, player_id, reason, frozen_input))

    async def send_mail(request: web.Request) -> web.Response:
        actor = require_permission(request, "gm:mail:send")
        _require_mail_enabled()
        command_id = decimal_int64(request.match_info["id"], "命令 ID")
        return ok(await journal.send(command_id, actor, services.send_mail))

    async def list_mails(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        page = parse_int_query(request, "page", 1)
        page_size = parse_int_query(request, "pageSize", 50)
        player_id = request.query.get("playerId")
        status = request.query.get("status")
        return ok(await journal.list_mails(page, page_size, player_id, status))

    async def get_mail(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        command_id = decimal_int64(request.match_info["id"], "命令 ID")
        return ok(await journal.get(command_id, "MAIL"))

    async def mail_audit(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        command_id = decimal_int64(request.match_info["id"], "命令 ID")
        return ok(await journal.audit_history(command_id, "MAIL"))

    # -- 全服纯文本系统邮件（5 路由） -----------------------------------------------------------------

    async def prepare_system_mail(request: web.Request) -> web.Response:
        actor = require_permission(request, "gm:system-mail:prepare")
        _require_mail_enabled()
        input_data = await parse_json_object(request, DEFAULT_MAX_BODY_BYTES)
        check_fields(input_data, _SYSTEM_MAIL_FIELDS)
        client_id = uuid_field(input_data)
        frozen_input = {
            "senderKind": 1,
            "title": text(input_data, "title", 1, 128),
            "body": text(input_data, "body", 0, 4096),
            "validDays": integer(input_data, "validDays", 1, 30),
        }
        reason = text(input_data, "reason", 1, 191)
        return ok(await journal.prepare_system_mail(actor, client_id, reason, frozen_input))

    async def send_system_mail(request: web.Request) -> web.Response:
        actor = require_permission(request, "gm:system-mail:send")
        _require_mail_enabled()
        command_id = decimal_int64(request.match_info["id"], "命令 ID")
        return ok(await journal.send_system_mail(command_id, actor, services.send_system_mail))

    async def list_system_mails(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        page = parse_int_query(request, "page", 1)
        page_size = parse_int_query(request, "pageSize", 50)
        status = request.query.get("status")
        return ok(await journal.list_system_mails(page, page_size, status))

    async def get_system_mail(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        command_id = decimal_int64(request.match_info["id"], "命令 ID")
        return ok(await journal.get(command_id, "SYSTEM_MAIL"))

    async def system_mail_audit(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        command_id = decimal_int64(request.match_info["id"], "命令 ID")
        return ok(await journal.audit_history(command_id, "SYSTEM_MAIL"))

    # -- 冻结名单活动邮件（5 路由） -------------------------------------------------------------------

    async def prepare_mail_campaign(request: web.Request) -> web.Response:
        actor = require_permission(request, "gm:system-mail:prepare")
        _require_mail_enabled()
        input_data = await parse_json_object(request, _CAMPAIGN_MAX_BODY_BYTES)
        check_fields(input_data, _CAMPAIGN_FIELDS)
        client_id = uuid_field(input_data)

        max_targets = config.max_campaign_targets
        raw_recipients = input_data.get("recipientPlayerIds")
        if (
            not isinstance(raw_recipients, list)
            or not raw_recipients
            or len(raw_recipients) > max_targets * 2
        ):
            bad(f"收件人名单必须是非空玩家 ID 数组，且去重后不超过 {max_targets} 人")
        recipient_ids: list[str] = []
        for item in raw_recipients:
            if not isinstance(item, str):
                bad("收件人玩家 ID 必须是十进制字符串")
            recipient_ids.append(item)
        try:
            plan = MailCampaignManifest.build(recipient_ids, max_recipients=max_targets)
        except ValueError as err:
            bad(str(err))

        mail_payload = {
            "senderKind": 1,
            "title": text(input_data, "title", 1, 128),
            "body": text(input_data, "body", 0, 4096),
            "validDays": integer(input_data, "validDays", 1, 30),
            "expectedRecipientCount": str(plan.recipient_count),
            "expectedShardCount": len(plan.shards),
            "manifestHash": plan.manifest_hash,
            "attachments": _build_attachments(input_data, services, allow_legacy_flat=False),
        }
        campaign_input = {
            "mail": mail_payload,
            "shards": [list(shard) for shard in plan.shards],
        }
        reason = text(input_data, "reason", 1, 191)
        return ok(await journal.prepare_mail_campaign(actor, client_id, reason, campaign_input))

    async def send_mail_campaign(request: web.Request) -> web.Response:
        actor = require_permission(request, "gm:system-mail:send")
        _require_mail_enabled()
        command_id = decimal_int64(request.match_info["id"], "命令 ID")
        return ok(await journal.send_mail_campaign(command_id, actor, services.send_mail_campaign))

    async def list_mail_campaigns(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        page = parse_int_query(request, "page", 1)
        page_size = parse_int_query(request, "pageSize", 50)
        status = request.query.get("status")
        return ok(await journal.list_mail_campaigns(page, page_size, status))

    async def get_mail_campaign(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        command_id = decimal_int64(request.match_info["id"], "命令 ID")
        return ok(await journal.get(command_id, "MAIL_CAMPAIGN"))

    async def mail_campaign_audit(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        command_id = decimal_int64(request.match_info["id"], "命令 ID")
        return ok(await journal.audit_history(command_id, "MAIL_CAMPAIGN"))

    # -- 在线玩家 GM 命令（6 路由） -------------------------------------------------------------------

    async def player_command_catalog(request: web.Request) -> web.Response:
        who = principal(request)
        if not who.has_permission("gm:audit:read") and not any(
            who.has_permission(op.permission) for op in PLAYER_OPERATIONS
        ):
            raise GmHttpError(403, "没有此 GM 操作权限")
        enabled = services.player_commands_enabled
        return ok(
            {
                "enabled": enabled,
                "dualControl": journal.dual_control,
                "limits": {"maxItemCount": MAX_ITEM_GRANT_COUNT, "maxLevel": MAX_PLAYER_LEVEL},
                "currencies": services.currency_types(),
                "operations": [
                    {
                        "code": op.code,
                        "label": op.label,
                        "permission": op.permission,
                        "enabled": enabled and who.has_permission(op.permission),
                        "description": _PLAYER_OP_DESCRIPTION,
                    }
                    for op in PLAYER_OPERATIONS
                ],
            }
        )

    async def prepare_player_command(request: web.Request) -> web.Response:
        principal(request)
        input_data = await parse_json_object(request, DEFAULT_MAX_BODY_BYTES)
        check_fields(input_data, _PLAYER_DRAFT_FIELDS)
        op_code = text(input_data, "operation", 1, 32)
        spec = PLAYER_OPERATIONS_BY_CODE.get(op_code)
        if spec is None:
            bad("未知 GM 操作")
        actor = require_permission(request, spec.permission)
        _require_player_commands_enabled()

        client_id = text(input_data, "clientRequestId", 36, 36)
        try:
            if str(uuid.UUID(client_id)) != client_id:
                bad("请求号无效")
        except ValueError:
            bad("请求号无效")

        player_id = decimal_int64(text(input_data, "playerId", 1, 19), "玩家 ID")
        reason = text(input_data, "reason", 1, 191)
        if len(reason.encode("utf-8")) > 768 or has_iso_control(reason):
            bad("操作原因过长或包含控制字符")
        raw_args = input_data.get("arguments")
        if not isinstance(raw_args, dict):
            bad("命令参数必须是对象")
        validated_args = _validate_player_command_arguments(spec.code, raw_args, services)

        target = await services.player(player_id)
        session = target.get("session") if isinstance(target.get("session"), dict) else {}
        if (
            not target.get("found", False)
            or not target.get("sessionFound", False)
            or session.get("state") != "SESSION_STATE_ONLINE"
        ):
            bad("目标玩家尚未在线，请核对玩家 ID 与当前会话")

        frozen_input = {"operation": spec.code, "arguments": validated_args}
        return ok(await journal.prepare_player_command(actor, client_id, player_id, reason, frozen_input))

    async def _player_command(request: web.Request) -> tuple[str, str, dict[str, Any]]:
        """(命令号, 操作人, 命令)。"""
        # 先看是否持有任意玩家 GM 权限，免得没权限的人借命令号探测草稿是否存在。
        if not any(principal(request).has_permission(op.permission) for op in PLAYER_OPERATIONS):
            raise GmHttpError(403, "没有此 GM 操作权限")
        command_id = decimal_int64(request.match_info["id"], "命令 ID")
        command = await journal.get(command_id)
        if command.get("commandType") != "PLAYER":
            bad("命令类型不符")
        spec = PLAYER_OPERATIONS_BY_CODE.get(str(command.get("operation", "")))
        if spec is None:
            bad("未知 GM 操作")
        return command_id, require_permission(request, spec.permission), command

    async def decline_player_command(request: web.Request) -> web.Response:
        """每项玩家命令只有一个权限串，发起和放行共用，持有它的人可以驳回或撤回。"""
        command_id, actor, _ = await _player_command(request)
        body = await parse_json_object(request, DEFAULT_MAX_BODY_BYTES)
        check_fields(body, frozenset(("reason",)))
        return ok(await journal.decline(command_id, actor, text(body, "reason", 1, 191), "PLAYER", own_only=False))

    async def send_player_command(request: web.Request) -> web.Response:
        command_id, actor, command = await _player_command(request)
        _require_player_commands_enabled()
        if command.get("status") == "DRAFT":
            req_node = command.get("request", {})
            raw_issued = req_node.get("issuedAtMs", 0)
            try:
                issued_at = int(raw_issued)
            except (TypeError, ValueError):
                issued_at = 0
            age = clock_ms() - issued_at
            if issued_at <= 0 or age < 0 or age > PLAYER_DRAFT_TTL_MS:
                raise GmHttpError(409, "草稿已过期，请重新创建并核对")
        return ok(await journal.send_player_command(command_id, actor, services.send_player_command))

    async def list_player_commands(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        page = parse_int_query(request, "page", 1)
        page_size = parse_int_query(request, "pageSize", 50)
        player_id = request.query.get("playerId")
        status = request.query.get("status")
        return ok(await journal.list_player_commands(page, page_size, player_id, status))

    async def get_player_command(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        command_id = decimal_int64(request.match_info["id"], "命令 ID")
        return ok(await journal.get(command_id, "PLAYER"))

    async def player_command_audit(request: web.Request) -> web.Response:
        require_permission(request, "gm:audit:read")
        command_id = decimal_int64(request.match_info["id"], "命令 ID")
        return ok(await journal.audit_history(command_id, "PLAYER"))

    def _decline_mail(kind: str, scope: str):
        async def decline(request: web.Request) -> web.Response:
            command_id = decimal_int64(request.match_info["id"], "命令 ID")
            actor, reason, own_only = await decline_input(request, f"gm:{scope}:prepare", f"gm:{scope}:send")
            return ok(await journal.decline(command_id, actor, reason, kind, own_only=own_only))

        return decline

    # -- 注册全部 GM 路由 + 健康探针 ------------------------------------------------------------------

    app.add_routes(
        [
            web.get("/actuator/health", health),
            web.get("/actuator/health/liveness", liveness),
            web.get("/actuator/health/readiness", readiness),
            # 企业登录
            web.get("/gm/sso/config", sso_config),
            web.get("/gm/sso/authorize", sso_authorize),
            web.post("/gm/sso/token", sso_token),
            web.get("/sys/logout", logout),
            # 总览、玩家查询与网关管理面
            web.get("/gm/overview", overview),
            web.get("/gm/players/{playerId}", get_player),
            web.post("/gm/gateway/admin", gateway_admin),
            # 个人邮件
            web.post("/gm/mail/drafts", prepare_mail),
            web.post("/gm/mail/commands/{id}/send", send_mail),
            web.post("/gm/mail/commands/{id}/decline", _decline_mail("MAIL", "mail")),
            web.get("/gm/mail/commands", list_mails),
            web.get("/gm/mail/commands/{id}", get_mail),
            web.get("/gm/mail/commands/{id}/audit", mail_audit),
            # 系统邮件
            web.post("/gm/system-mail/drafts", prepare_system_mail),
            web.post("/gm/system-mail/commands/{id}/send", send_system_mail),
            web.post("/gm/system-mail/commands/{id}/decline", _decline_mail("SYSTEM_MAIL", "system-mail")),
            web.get("/gm/system-mail/commands", list_system_mails),
            web.get("/gm/system-mail/commands/{id}", get_system_mail),
            web.get("/gm/system-mail/commands/{id}/audit", system_mail_audit),
            # 活动邮件
            web.post("/gm/mail-campaigns/drafts", prepare_mail_campaign),
            web.post("/gm/mail-campaigns/commands/{id}/send", send_mail_campaign),
            web.post("/gm/mail-campaigns/commands/{id}/decline", _decline_mail("MAIL_CAMPAIGN", "system-mail")),
            web.get("/gm/mail-campaigns/commands", list_mail_campaigns),
            web.get("/gm/mail-campaigns/commands/{id}", get_mail_campaign),
            web.get("/gm/mail-campaigns/commands/{id}/audit", mail_campaign_audit),
            # 在线玩家 GM 命令
            web.get("/gm/player-commands/catalog", player_command_catalog),
            web.post("/gm/player-commands/drafts", prepare_player_command),
            web.post("/gm/player-commands/{id}/send", send_player_command),
            web.post("/gm/player-commands/{id}/decline", decline_player_command),
            web.get("/gm/player-commands", list_player_commands),
            web.get("/gm/player-commands/{id}", get_player_command),
            web.get("/gm/player-commands/{id}/audit", player_command_audit),
            *ops_routes(journal, ops, clock_ms),
            *trade_routes(journal, ops),
        ]
    )
    return app
