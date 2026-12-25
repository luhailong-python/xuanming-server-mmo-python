"""回包体里的业务失败：gRPC 状态是 OK，指标和日志里也要看得见。"""

import asyncio
import logging

import grpc
import pytest

from xuanming.grpc_runtime import GrpcClient, GrpcUnavailable, serve_grpc
from xuanming.protocol import Protocol
from xuanming.rpc_metrics import (
    INBAND_FAULTS, INBAND_REJECTS, INBAND_UNKNOWN_CODES, RPC_SECONDS, business_code, observe_reply, slow_rpc_ms,
)

PROTOCOL = Protocol()
SERVICE, METHOD = "data_service.DataService", "ListPlayerSnapshots"
LABEL = "DataService/ListPlayerSnapshots"


def call_with(outcomes, *, slow_ms="0", **options):
    """起一个真的 gRPC 服务端，处理函数依次给出这些结果：数字是回包里的 error_code，异常就抛出去。"""
    async def scenario():
        pending = iter(outcomes)

        async def handler(_request):
            outcome = next(pending)
            await asyncio.sleep(0.005)
            if isinstance(outcome, Exception):
                raise outcome
            return PROTOCOL.message("data_service.ListPlayerSnapshotsResponse", error_code=outcome)

        server, port = await serve_grpc(
            PROTOCOL, "127.0.0.1:0", {SERVICE: {METHOD: handler}}, environ={"LOG_SLOW_RPC_MS": slow_ms}, **options)
        client = GrpcClient(f"127.0.0.1:{port}")
        try:
            for outcome in outcomes:
                try:
                    await client.call(f"/{SERVICE}/{METHOD}", b"")
                    assert not isinstance(outcome, Exception)
                except grpc.aio.AioRpcError:
                    assert isinstance(outcome, Exception)
        finally:
            await client.close()
            await server.stop(0)

    asyncio.run(scenario())


def test_private_error_codes_are_judged_by_the_serving_service(caplog):
    call_with([0, 11, 14, GrpcUnavailable("down"), ValueError("bad"), RuntimeError("bug")], error_code_faults={11})
    assert INBAND_FAULTS.value(method=LABEL, source="error_code", code=11) == 1
    assert INBAND_REJECTS.value(method=LABEL, source="error_code") == 1  # 14 不在这个服务的故障码里
    assert {status: RPC_SECONDS.value(method=LABEL, status=status)
            for status in ("ok", "fault", "biz_reject", "transport_error")} == {
        "ok": 1, "fault": 1, "biz_reject": 1, "transport_error": 3}
    assert [record.getMessage().split(" latency_ms")[0] for record in caplog.records
            if record.name == "xuanming.rpc_metrics"] == [f"rpc_inband_fault method={LABEL} code=11 code_source=error_code"]


def test_slow_calls_leave_a_line_without_repeating_a_fault(caplog):
    call_with([0, 11], slow_ms="1", error_code_faults={11})
    lines = [record.getMessage().split()[0] for record in caplog.records if record.name == "xuanming.rpc_metrics"]
    assert lines == ["rpc_slow", "rpc_inband_fault"]


@pytest.mark.parametrize("raw, expected", [(None, 500), ("", 500), ("abc", 500), ("0", 0), ("-1", 0), ("80", 80)])
def test_slow_threshold(raw, expected):
    assert slow_rpc_ms({} if raw is None else {"LOG_SLOW_RPC_MS": raw}) == expected


def test_tip_codes_are_judged_by_the_shared_tip_table(caplog):
    caplog.set_level(logging.ERROR)
    for tip in (0, 1000, 1003, 1005, 999_999):  # 成功、kSuccess、服务不可用、参数无效、码表里没有的码
        reply = PROTOCOL.message("player_inbox.FetchPlayerInboxResponse", error_message={"id": tip})
        observe_reply("Inbox/Fetch", reply, 0.0, error_code_faults=(), slow_ms=0)
    counted = {status: RPC_SECONDS.value(method="Inbox/Fetch", status=status) for status in ("ok", "fault", "biz_reject", "unknown_code")}
    assert counted == {"ok": 2, "fault": 1, "biz_reject": 1, "unknown_code": 1}
    assert INBAND_FAULTS.value(method="Inbox/Fetch", source="tip_info", code=1003) == 1
    assert INBAND_UNKNOWN_CODES.value(method="Inbox/Fetch", source="tip_info") == 1


def test_a_reply_without_a_business_code_is_a_success():
    assert business_code(PROTOCOL.message("NodeInfo")) == ("", 0)
