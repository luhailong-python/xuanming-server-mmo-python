"""GM HTTP 接口共用的请求解析、权限检查与响应信封。"""

from __future__ import annotations

import json
import re
import uuid
from typing import Any

from aiohttp import web

from .access import Principal
from .clients import has_iso_control
from .journal import INT64_MAX, UINT64_MAX, GmHttpError

DEFAULT_MAX_BODY_BYTES = 16_384
PRINCIPAL: web.RequestKey[Principal | None] = web.RequestKey("gm_principal", Principal)
_POSITIVE_INT64_RE = re.compile(r"^[1-9][0-9]{0,18}$")
_POSITIVE_UINT64_RE = re.compile(r"^[1-9][0-9]{0,19}$")


def is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def ok(result: Any) -> web.Response:
    return web.json_response(
        {"success": True, "code": 200, "message": "", "result": result},
        status=200,
    )


def error(status: int, message: str) -> web.Response:
    return web.json_response(
        {"success": False, "code": status, "message": message},
        status=status,
    )


def bad(message: str) -> None:
    raise GmHttpError(400, message)


def decimal_int64(value: Any, label: str) -> str:
    if not isinstance(value, str) or not _POSITIVE_INT64_RE.fullmatch(value) or int(value) > INT64_MAX:
        bad(f"{label} 必须是正整数文本")
    return value


def text(node: dict[str, Any], field_name: str, min_len: int, max_len: int) -> str:
    value = node.get(field_name)
    if not isinstance(value, str):
        bad(f"{field_name} 必须是文本")
    length = len(value)
    if length < min_len or length > max_len or (min_len > 0 and not value.strip()):
        bad(f"{field_name} 长度无效")
    return value


def integer(node: dict[str, Any], field_name: str, min_val: int, max_val: int) -> int:
    value = node.get(field_name)
    if not is_int(value) or value < min_val or value > max_val:
        bad(f"{field_name} 超出允许范围")
    return value


def uuid_field(node: dict[str, Any]) -> str:
    client_id = text(node, "clientRequestId", 1, 36)
    try:
        parsed = uuid.UUID(client_id)
    except ValueError:
        bad("请求号无效")
    if str(parsed) != client_id:
        bad("请求号无效")
    return client_id


def check_fields(node: dict[str, Any], allowed: frozenset[str]) -> None:
    for key in node:
        if key not in allowed:
            bad("存在未知字段")


def parse_int_query(request: web.Request, name: str, default: int) -> int:
    raw = request.query.get(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        raise GmHttpError(400, "请求参数格式无效") from None


async def parse_json_object(request: web.Request, max_bytes: int) -> dict[str, Any]:
    """有界读取并严格解析 JSON 对象（拒收重复键与非标准常量）。"""
    if request.content_length is not None and request.content_length > max_bytes:
        bad("请求体过大")
    buf = bytearray()
    async for chunk in request.content.iter_chunked(8192):
        buf.extend(chunk)
        if len(buf) > max_bytes:
            bad("请求体过大")
    if not buf:
        bad("请求 JSON 无效")
    try:
        raw_text = bytes(buf).decode("utf-8")
    except UnicodeDecodeError:
        bad("请求 JSON 无效")

    def _no_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for key, value in pairs:
            if key in out:
                raise ValueError("duplicate key")
            out[key] = value
        return out

    def _reject_constant(_token: str) -> Any:
        raise ValueError("invalid constant")

    try:
        parsed = json.loads(raw_text, object_pairs_hook=_no_duplicates, parse_constant=_reject_constant)
    except (ValueError, RecursionError):
        bad("请求 JSON 无效")
    if not isinstance(parsed, dict):
        bad("请求 JSON 无效")
    return parsed


def positive_uint64(value: Any, label: str) -> str:
    if not isinstance(value, str) or not _POSITIVE_UINT64_RE.fullmatch(value) or int(value) > UINT64_MAX:
        bad(f"{label} 必须是正整数文本")
    return value


def reason_text(node: dict[str, Any]) -> str:
    """下游里最严的上限是 191 字节：在发起时就挡住，别等到批准时才被下游拒绝。"""
    reason = text(node, "reason", 1, 191)
    if len(reason.encode("utf-8")) > 191 or has_iso_control(reason):
        bad("原因最多 191 字节（约 63 个汉字），不能带换行或控制字符")
    return reason


def principal(request: web.Request) -> Principal:
    """中间件认出来的操作人；没登录就是 401。"""
    who = request.get(PRINCIPAL)
    if who is None:
        raise GmHttpError(401, "请先登录管理员账号")
    return who


def require_permission(request: web.Request, permission: str) -> str:
    """检查权限并返回操作人。"""
    who = principal(request)
    if not who.has_permission(permission):
        raise GmHttpError(403, "没有此 GM 操作权限")
    return who.operator


async def decline_input(request: web.Request, prepare: str, release: str) -> tuple[str, str, bool]:
    """(操作人, 原因, 只能撤回自己的)。驳回要有放行权限；只有发起权限的人只能撤回自己发起的申请。"""
    may_release = principal(request).has_permission(release)
    actor = require_permission(request, release if may_release else prepare)
    body = await parse_json_object(request, DEFAULT_MAX_BODY_BYTES)
    check_fields(body, frozenset(("reason",)))
    return actor, text(body, "reason", 1, 191), not may_release
