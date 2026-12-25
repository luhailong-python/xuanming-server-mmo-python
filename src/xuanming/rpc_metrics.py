"""gRPC 服务端每次调用的定性、计数与耗时（对应 Go ``shared/serverbase``）。

本仓的服务把业务失败写在回包体里，gRPC 状态一律是 OK；不看回包，监控上的成功率永远是 100%，玩家却正在被拒。
这里只看不改：故障码（依赖挂了、服务端状态缺失）打 ERROR 并计数，业务拒绝（背包满、冷却没到）只计数。
"""

from __future__ import annotations

import logging
import os
from collections.abc import Container, Mapping

from google.protobuf.message import Message

from .metrics import Counter, Histogram
from .tip_axis import FAULT_TIPS, SUCCESS_TIP, is_allocated_tip

logger = logging.getLogger(__name__)
SLOW_RPC_MS_ENV = "LOG_SLOW_RPC_MS"
_DEFAULT_SLOW_RPC_MS = 500

INBAND_FAULTS = Counter(
    "rpc_inband_fault_total",
    "Responses whose in-body business code was judged an internal server fault, by source (error_code|tip_info).",
    ("method", "source", "code"))
# 拒绝码比故障码多得多，也不用告警，所以不带码。
INBAND_REJECTS = Counter(
    "rpc_inband_reject_total",
    "Responses whose in-body business code was judged a normal business rejection (no alert; only for watching the ratio).",
    ("method", "source"))
INBAND_UNKNOWN_CODES = Counter(
    "rpc_inband_unknown_code_total",
    "Responses whose in-body business code falls outside the known code table ranges (a code table drift signal; should stay at 0).",
    ("method", "source"))
RPC_SECONDS = Histogram(
    "rpc_duration_seconds",
    "gRPC server handling time, by status (ok|biz_reject|fault|unknown_code|transport_error).",
    ("method", "status"), (0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5))


def slow_rpc_ms(environ: Mapping[str, str] | None = None) -> int:
    """慢到多少毫秒打一行日志；0 是不打。"""
    try:
        return max(0, int((os.environ if environ is None else environ).get(SLOW_RPC_MS_ENV) or _DEFAULT_SLOW_RPC_MS))
    except ValueError:
        return _DEFAULT_SLOW_RPC_MS


def business_code(reply: Message) -> tuple[str, int]:
    """回包体里的业务码：（出处，码），0 是成功。两个字段都有码时认 tip。"""
    fields = reply.DESCRIPTOR.fields_by_name
    tip = fields.get("error_message")  # 有的回包里同名字段是一段文字
    if tip is not None and tip.message_type is not None and tip.message_type.name == "TipInfoMessage" and reply.error_message.id:
        return "tip_info", reply.error_message.id
    code = fields.get("error_code")
    if code is not None and code.cpp_type == code.CPPTYPE_UINT32:
        return "error_code", reply.error_code
    return "", 0


def observe_reply(method: str, reply: Message, seconds: float, *, error_code_faults: Container[int], slow_ms: int) -> None:
    """``error_code_faults`` 是这个服务自己的 ``error_code`` 码表里算故障的那些：各服务的码表互不相通，也和 tip 码重叠。"""
    source, code = business_code(reply)
    if not code or source == "tip_info" and code == SUCCESS_TIP:
        status = "ok"
    elif source == "tip_info" and not is_allocated_tip(code):
        status = "unknown_code"
        INBAND_UNKNOWN_CODES.inc(method=method, source=source)
        logger.error("rpc_inband_unknown_code method=%s code=%d code_source=%s", method, code, source)
    elif code in (FAULT_TIPS if source == "tip_info" else error_code_faults):
        status = "fault"
        INBAND_FAULTS.inc(method=method, source=source, code=code)
        logger.error("rpc_inband_fault method=%s code=%d code_source=%s latency_ms=%d", method, code, source, seconds * 1000)
    else:
        status = "biz_reject"
        INBAND_REJECTS.inc(method=method, source=source)
    RPC_SECONDS.observe(seconds, method=method, status=status)
    if slow_ms and status in ("ok", "biz_reject") and seconds * 1000 >= slow_ms:  # 故障那行已经带了耗时
        logger.warning("rpc_slow method=%s latency_ms=%d slow_threshold_ms=%d", method, seconds * 1000, slow_ms)


def observe_transport_error(method: str, seconds: float) -> None:
    """处理函数抛了错：gRPC 状态已经不是 OK，只补一条耗时。"""
    RPC_SECONDS.observe(seconds, method=method, status="transport_error")
