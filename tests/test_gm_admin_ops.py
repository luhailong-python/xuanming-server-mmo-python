"""GM 后台的运营处置目录、交易人工处置、网关管理面写操作与各类命令的驳回。"""

import contextlib
import dataclasses
import uuid
from types import SimpleNamespace

import grpc
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from test_gm_admin import _async_test, _FakeClock

from xuanming.dualcontrol import validate_admin_approval
from xuanming.gm_admin import CallFailure, GameOpsClient, GameServicesClient, GmAdminConfig, MemoryGmJournal, create_gm_app
from xuanming.gm_admin.access import ALL_GM_PERMISSIONS, OPS_TARGETS, ROLE_PERMISSIONS
from xuanming.gm_admin.ops import NOW_MS, OPS_COMMANDS
from xuanming.grpc_runtime import serve_grpc, verify_service_call
from xuanming.protocol import Protocol

PROTOCOL = Protocol()
TOKEN = "gm-token-for-ops-tests"
TOKENS = {"login": "login-admin-token", "data": "data-admin-token!", "inbox": "inbox-admin-token"}
SECRETS = {name: name * 8 for name in ("rank-secret", "match-secret", "trade-secret")}
VERDICT = {name: number for number, name in enumerate(("UNSPECIFIED", "OK", "NOT_FOUND", "REFUSED", "VERSION_CHANGED", "RETRY"))}


def test_catalog_only_names_fields_the_protocol_has():
    assert {command.target for command in OPS_COMMANDS.values()} == set(OPS_TARGETS) and len(OPS_COMMANDS) == 19
    for name, command in OPS_COMMANDS.items():
        assert not command.fields & (set(command.filled) | {"approval", "auth"}), name
        if command.target == "mall":
            assert command.preview is None
            continue
        service, method = command.method.strip("/").split("/")
        known = {field.json_name for field in PROTOCOL.pool.FindServiceByName(service).methods_by_name[method].input_type.fields}
        used = command.fields | set(command.filled) | set(command.preview or ()) | {command.request_id_field or "approval", "approval"}
        assert used <= known, name
        # 正文里允许发起人填的 requestId 是别的含义，不能同时又是批准号。
        assert command.request_id_field not in command.fields, name
        body = command.body({}, "alice", "原因", 123)
        assert "alice" in body.values() or command.target == "rank", name
        assert (body.get("issuedAtMs") == "123") == (NOW_MS in command.filled.values()), name


def test_standard_roles_split_proposing_from_approving():
    operator, approver, auditor = (ROLE_PERMISSIONS[name] for name in ("gm_operator", "gm_approver", "gm_auditor"))
    assert ROLE_PERMISSIONS["admin"] == ALL_GM_PERMISSIONS and len(ALL_GM_PERMISSIONS) == 36
    assert not [name for name in operator if name.endswith((":approve", ":send"))]
    assert not [name for name in approver if name.endswith(":prepare")]
    assert auditor == operator & approver - {name for name in operator if name.split(":")[2] not in ("read",)}


class Downstreams:
    """记下每次管理调用，并像真的服务那样核调用方证明与批准记录；``answer`` 决定回什么。"""

    def __init__(self, clock) -> None:
        self.clock, self.calls, self.answer = clock, [], {}

    def services(self):
        table = {}
        for command in OPS_COMMANDS.values():
            if command.method:
                service, method = command.method.strip("/").split("/")
                table.setdefault(service, {})[method] = self._handler(command)
        table["trade.TradeAdmin"] = {"ListManualContracts": self._trade, "ResolveManualContract": self._trade}
        return table

    async def _reply(self, request, context, path, message_type):
        self.calls.append((path.rsplit("/", 1)[1], request))
        answer = self.answer
        if isinstance(answer, grpc.StatusCode):
            await context.abort(answer, "injected")
        return PROTOCOL.message(message_type, **answer)

    def _handler(self, command):
        async def handle(request, context, path):
            if command.target in ("rank", "match"):
                caller, secret = {"rank": ("admin", SECRETS["rank-secret"]), "match": ("ops-formation", SECRETS["match-secret"])}[command.target]
                assert verify_service_call(path, request, caller, self.clock(), secret.encode())
            else:
                token = {"account": TOKENS["login"], "recall": TOKENS["data"], "inbox": TOKENS["inbox"]}[command.target]
                assert dict(context.invocation_metadata())["x-admin-token"] == token
            rehearsal = getattr(request, "dry_run", False) or command.target == "match" and request.mode == 1
            if not rehearsal:
                validate_admin_approval(
                    request.approval, operator=getattr(request, "operator", "") or getattr(request, "operator_name", ""),
                    request_id=int(getattr(request, "request_id", 0)) if command.request_id_field else None)
            service, method = command.method.strip("/").split("/")
            output = PROTOCOL.pool.FindServiceByName(service).methods_by_name[method].output_type.full_name
            return await self._reply(request, context, path, output)

        return handle

    async def _trade(self, request, context, path):
        assert verify_service_call(path, request, "ops-commerce", self.clock(), SECRETS["trade-secret"].encode())
        method = path.rsplit("/", 1)[1]
        if method == "ResolveManualContract" and request.mode == 3:
            validate_admin_approval(request.approval, operator=request.operator)
        return await self._reply(request, context, path, f"trade.{method}Response")


@contextlib.asynccontextmanager
async def backend(**changes):
    clock, seen = _FakeClock(start_ms=1_760_000_000_000), []
    async with contextlib.AsyncExitStack() as stack:
        down = Downstreams(clock)
        server, port = await serve_grpc(PROTOCOL, "127.0.0.1:0", down.services(), pass_context=True)
        stack.push_async_callback(server.stop, 0.2)

        async def gateway(request):
            seen.append((request.method, request.path_qs, request.headers["X-Admin-Key"], request.headers["X-Admin-Operator"],
                         await request.text()))
            if request.path == "/admin/announcements":
                return web.Response(status=201, text="not json")
            return web.json_response({"error": "zone is open"}, status=409)

        gateway_app = web.Application()
        gateway_app.router.add_route("*", "/{path:.*}", gateway)
        gateway_server = await stack.enter_async_context(TestServer(gateway_app))
        target = f"127.0.0.1:{port}"
        config = dataclasses.replace(GmAdminConfig(
            admin_token=TOKEN, gateway_url=str(gateway_server.make_url("")).rstrip("/"), gateway_admin_key="gateway-key",
            login_service=target, login_admin_token=TOKENS["login"], data_service=target, data_admin_token=TOKENS["data"],
            inbox_service=target, inbox_admin_token=TOKENS["inbox"], rank_service=target, rank_admin_secret=SECRETS["rank-secret"],
            match_service=target, match_formation_secret=SECRETS["match-secret"], trade_service=target,
            trade_admin_secret=SECRETS["trade-secret"], use_memory_journal=True), **changes)
        config.validate()
        services, ops = GameServicesClient(PROTOCOL, config, clock_ms=clock), GameOpsClient(PROTOCOL, config, clock_ms=clock)
        stack.push_async_callback(services.close)
        stack.push_async_callback(ops.close)
        journal = MemoryGmJournal(clock_ms=clock)
        client = await stack.enter_async_context(TestClient(TestServer(create_gm_app(journal, services, config, ops, clock_ms=clock))))

        async def call(verb, route, who="alice", may=None, /, **body):
            headers = {"X-Admin-Key": TOKEN, "X-Gm-Operator": who}
            if may is not None:
                headers["X-Gm-Permissions"] = may
            async with client.request(verb, route, json=body or None, headers=headers) as response:
                reply = await response.json()
                return response.status, reply.get("result") if response.status == 200 else reply["message"]

        async def approve(name, body, reason="工单 42"):
            target, _, command = name.partition("/")
            status, draft = await call("POST", "/gm/ops/drafts", target=target, command=command, body=body, reason=reason,
                                       clientRequestId=str(uuid.uuid4()))
            assert status == 200, draft
            return (await call("POST", f"/gm/ops/commands/{draft['id']}/send", "bob"))[1]

        yield SimpleNamespace(clock=clock, down=down, call=call, approve=approve, gateway_calls=seen, ops=ops, journal=journal)


SAMPLE_BODIES = {
    "account/ScheduleAccountDeletion": {"playerId": "7"},
    "account/RemovePlayersFromAccounts": {"playerIds": ["7", "8"]},
    "account/ResetAccountRealName": {"playerId": "7", "account": "acc"},
    "recall/BatchRecallItems": {"playerIds": ["7"], "itemConfigId": 5, "expectedPlanDigest": "d"},
    "recall/CancelRecallBatch": {"requestId": "55"},
    "recall/ResolveRecallOp": {"opId": "66", "finalStatus": 1},
    "recall/RegisterRecallReviewHandled": {"playerId": "7", "txIds": ["9"]},
    "inbox/GmSanctionPlayer": {"playerId": "7", "blockGain": {"currencyType": 1}},
    "inbox/VoidItem": {"playerId": "7", "domain": 1, "seq": "3", "reason": 1},
    "inbox/RevokeCosmeticGifts": {"senderPlayerId": "7", "expectedPlanDigest": "d"},
    "rank/RemoveRankEntry": {"boardId": 1, "generation": 2, "entityId": "7"},
    "match/ResolveStrandedFormation": {"battleId": "77", "expectDigest": "d", "expectTarget": "prod"},
}


@_async_test
async def test_every_ops_command_reaches_its_service_with_proof_and_approval():
    async with backend() as h:
        assert set(SAMPLE_BODIES) == {name for name in OPS_COMMANDS if not name.startswith("mall/")}
        for name, body in SAMPLE_BODIES.items():
            h.down.answer = {"verdict": 1} if name.startswith("match/") else {}
            sent = await h.approve(name, body)
            assert sent["status"] == "EXECUTED", (name, sent)
            method, request = h.down.calls[-1]
            assert method == name.partition("/")[2] and request.approval.approval_id == sent["id"]
        requests = dict(h.down.calls)
        assert requests["CancelRecallBatch"].request_id == 55  # 这里的请求号是要撤的批次，不是批准号
        assert requests["BatchRecallItems"].request_id == int(requests["BatchRecallItems"].approval.approval_id)
        assert requests["GmSanctionPlayer"].issued_at_ms == h.clock()
        assert (requests["VoidItem"].reason, requests["VoidItem"].note) == (1, "工单 42")
        assert (await h.call("GET", "/gm/ops/status"))[1] == {
            "dualControl": True, "targets": {name: name != "mall" for name in OPS_TARGETS}}


@_async_test
async def test_ops_outcomes_decide_whether_the_same_order_may_be_retried():
    async with backend() as h:
        async def again(order):
            return await h.call("POST", f"/gm/ops/commands/{order['id']}/send", "carol")

        cases = (
            ({"error_message": {"id": 29013}}, "REJECTED", 29013),  # 回包里的拒绝：没有改动
            (grpc.StatusCode.FAILED_PRECONDITION, "REJECTED", 0),
            (grpc.StatusCode.UNAVAILABLE, "UNKNOWN", 0),
            (grpc.StatusCode.INTERNAL, "UNKNOWN", 0),
        )
        for answer, state, tip in cases:
            h.down.answer = answer
            order = await h.approve("inbox/RevokeCosmeticGifts", SAMPLE_BODIES["inbox/RevokeCosmeticGifts"])
            assert (order["status"], order["result"]["tipId"]) == (state, tip), answer
            h.down.answer = {}
            status, result = await again(order)
            assert (status, result["status"] if status == 200 else "") == ((200, "EXECUTED") if state == "UNKNOWN" else (409, ""))
        # 强制作废重放会被当成已是终态，未知结果要人去核对，不能重试。
        h.down.answer = grpc.StatusCode.UNAVAILABLE
        assert (await again(await h.approve("inbox/VoidItem", SAMPLE_BODIES["inbox/VoidItem"])))[0] == 409
        h.down.answer = {"verdict": 2, "refusal": "digest"}
        refused = await h.approve("match/ResolveStrandedFormation", SAMPLE_BODIES["match/ResolveStrandedFormation"])
        assert (refused["status"], refused["result"]["code"]) == ("REJECTED", "REFUSED")


@_async_test
async def test_previews_leave_no_trace_and_need_only_read_permission():
    async with backend() as h:
        h.down.answer = {"plan_digest": "abc"}
        order = {"target": "recall", "command": "BatchRecallItems", "body": SAMPLE_BODIES["recall/BatchRecallItems"]}
        assert await h.call("POST", "/gm/ops/preview", "alice", "gm:recall:read", **order) == (200, {"planDigest": "abc"})
        method, request = h.down.calls[-1]
        assert (method, request.dry_run, request.request_id, request.operator) == ("BatchRecallItems", True, 0, "alice")
        assert (await h.call("POST", "/gm/ops/preview", "alice", "gm:inbox:read", **order))[0] == 403
        assert (await h.call("POST", "/gm/ops/preview", target="inbox", command="VoidItem", body={}))[0] == 400
        assert (await h.journal.list_ops())["total"] == 0


@_async_test
async def test_trade_order_is_rehearsed_before_it_is_frozen_and_again_before_approval():
    async with backend() as h:
        draft = {"clientRequestId": str(uuid.uuid4()), "commerceId": "900", "action": "partial", "expectVersion": "3",
                 "expectTarget": "prod-1", "reason": "买家少收一件", "parts": ["buyer:gold:5"]}
        h.down.answer = {"verdict": VERDICT["REFUSED"], "refusal": "not manual"}
        status, message = await h.call("POST", "/gm/trade/manual/drafts", **draft)
        assert (status, message) == (409, "交易服务判定不可执行：REFUSED not manual")
        assert (await h.journal.list_trade_manual())["total"] == 0  # 不可行就不建草稿
        for broken in ({"action": "steal"}, {"commerceId": "0"}, {"expectTarget": "a b"}, {"parts": ["x"] * 17}, {"party": "both"},
                       {"mode": 3}, {"operator": "bob"}, {"linkedVersion": "-1"}, {"toPlayerId": 5}):
            assert (await h.call("POST", "/gm/trade/manual/drafts", **{**draft, **broken}))[0] == 400, broken

        h.down.answer = {"verdict": VERDICT["OK"], "stage": "PAYOUT"}
        status, prepared = await h.call("POST", "/gm/trade/manual/drafts", "alice", "gm:trade:prepare", **draft)
        assert status == 200 and prepared["plan"]["stage"] == "PAYOUT"
        command = prepared["command"]
        path = f"/gm/trade/manual/commands/{command['id']}"
        method, request = h.down.calls[-1]
        assert (method, request.mode, request.operator, list(request.parts)) == ("ResolveManualContract", 2, "alice", ["buyer:gold:5"])
        assert (await h.call("POST", path + "/dry-run", "bob", "gm:trade:read"))[0] == 200 and h.down.calls[-1][1].mode == 2
        assert (await h.call("POST", path + "/send", "alice"))[0] == 403

        h.down.answer = {"verdict": VERDICT["RETRY"]}
        assert (await h.call("POST", path + "/send", "bob"))[1]["status"] == "UNKNOWN"
        h.down.answer = {"verdict": VERDICT["OK"], "already_executed": True}
        _, done = await h.call("POST", path + "/send", "carol")
        assert (done["status"], done["approver"], done["result"]["alreadyExecuted"]) == ("EXECUTED", "bob", True)
        first, second = (request for _, request in h.down.calls[-2:])
        assert first.approval == second.approval and second.approval.approval_id == command["id"]

        for verdict in ("NOT_FOUND", "VERSION_CHANGED"):
            h.down.answer = {"verdict": VERDICT["OK"]}
            _, prepared = await h.call("POST", "/gm/trade/manual/drafts", **{**draft, "clientRequestId": str(uuid.uuid4())})
            h.down.answer = {"verdict": VERDICT[verdict]}
            _, sent = await h.call("POST", f"/gm/trade/manual/commands/{prepared['command']['id']}/send", "bob")
            assert (sent["status"], sent["result"]["code"]) == ("REJECTED", verdict)

        h.down.answer = {"next_after_commerce_id": 9}
        _, page = await h.call("GET", "/gm/trade/manual-contracts?afterUpdatedMs=5&limit=10")
        assert page == {"nextAfterCommerceId": "9"} and h.down.calls[-1][1].after_updated_ms == 5
        for query in ("?limit=0", "?limit=101", "?afterCommerceId=x", "?afterUpdatedMs=-1"):
            assert (await h.call("GET", "/gm/trade/manual-contracts" + query))[0] == 400
        h.down.answer = {"verdict": VERDICT["OK"]}
        assert (await h.call("GET", "/gm/trade/manual-contracts/900"))[0] == 200 and h.down.calls[-1][1].mode == 1
        assert (await h.call("GET", "/gm/trade/status"))[1] == {"enabled": True, "dualControl": True}


@_async_test
async def test_gateway_writes_carry_the_logged_in_operator_and_stay_on_the_whitelist():
    async with backend() as h:
        for method, path in (("GET", "/admin/zones"), ("POST", "/admin/zones/1/delete"), ("DELETE", "/admin/zones/0"),
                             ("POST", "/admin/zones/1/open/../../killswitch"), ("PUT", "/admin/killswitch?x=1"),
                             ("DELETE", "/admin/killswitch?key=a&b=c"), ("POST", "/admin/zones\n")):
            assert (await h.call("POST", "/gm/gateway/admin", method=method, path=path))[0] == 400, path
        assert not h.gateway_calls
        assert (await h.call("POST", "/gm/gateway/admin", "alice", "gm:zone:read", method="POST", path="/admin/zones/3/open"))[0] == 403
        assert await h.call("POST", "/gm/gateway/admin", method="POST", path="/admin/zones/3/open", body={"force": True}) == (
            200, {"status": 409, "body": {"error": "zone is open"}})
        assert await h.call("POST", "/gm/gateway/admin", method="POST", path="/admin/announcements", body={}) == (
            200, {"status": 201, "body": "not json"})
        await h.call("POST", "/gm/gateway/admin", "bob", method="DELETE", path="/admin/killswitch?key=friendpb.%2A")
        assert h.gateway_calls == [
            ("POST", "/admin/zones/3/open", "gateway-key", "alice", '{"force": true}'),
            ("POST", "/admin/announcements", "gateway-key", "alice", "{}"),
            ("DELETE", "/admin/killswitch?key=friendpb.%2A", "gateway-key", "bob", ""),
        ]
        assert (await h.call("POST", "/gm/gateway/admin", "张三", method="POST", path="/admin/zones", body={}))[0] == 400


@_async_test
async def test_only_a_releaser_may_decline_other_peoples_requests():
    async with backend() as h:
        async def order(kind):
            client_id = str(uuid.uuid4())
            if kind == "PLAYER":
                return await h.journal.prepare_player_command("alice", client_id, "7", "r", {"operation": "pet.grant", "arguments": {}})
            if kind == "OPS":
                return await h.journal.prepare_ops("alice", client_id, "r", {
                    "target": "inbox", "command": "VoidItem", "body": {}, "retryable": False})
            if kind == "TRADE":
                return await h.journal.prepare_trade_manual("alice", client_id, "r", dict.fromkeys(
                    ("commerceId", "action", "expectVersion", "expectTarget"), "1"))
            return await getattr(h.journal, kind)("alice", client_id, *(["7"] if kind == "prepare" else []), "r", {
                "validDays": 1} if kind != "prepare_mail_campaign" else {"mail": {"validDays": 1}, "shards": [["7"]]})

        for base, kind, scope, verb in (
            ("/gm/mail/commands", "prepare", "mail", "send"), ("/gm/system-mail/commands", "prepare_system_mail", "system-mail", "send"),
            ("/gm/mail-campaigns/commands", "prepare_mail_campaign", "system-mail", "send"), ("/gm/ops/commands", "OPS", "inbox", "approve"),
            ("/gm/trade/manual/commands", "TRADE", "trade", "approve"),
        ):
            path = f"{base}/{(await order(kind))['id']}/decline"
            prepare, release = f"gm:{scope}:prepare", f"gm:{scope}:{verb}"
            assert (await h.call("POST", path, "bob", "gm:audit:read", reason="no"))[0] == 403, base
            assert (await h.call("POST", path, "bob", prepare, reason="no"))[0] == 403, base
            assert (await h.call("POST", path, "bob", release))[0] == 400, base  # 原因必填
            status, declined = await h.call("POST", path, "bob", release, reason="数额不对")
            assert (status, declined["status"], declined["result"]) == (200, "DECLINED", {"declinedBy": "bob", "reason": "数额不对"}), base
            assert (await h.call("POST", path, "bob", release, reason="no"))[0] == 409, base
            assert (await h.call("GET", f"{base}?status=DECLINED"))[1]["total"] == 1, base
            own = f"{base}/{(await order(kind))['id']}/decline"
            assert (await h.call("POST", own, "alice", prepare, reason="填错了"))[1]["status"] == "DECLINED", base

        path = f"/gm/player-commands/{(await order('PLAYER'))['id']}/decline"
        assert (await h.call("POST", path, "bob", "gm:item:grant", reason="no"))[0] == 403
        assert (await h.call("POST", path, "bob", "gm:pet:grant", reason="no"))[1]["status"] == "DECLINED"


@_async_test
async def test_an_unconfigured_target_refuses_before_anything_is_sent():
    async with backend(inbox_admin_token="too short", trade_service="") as h:
        assert await h.approve("inbox/VoidItem", {}) == "该下游的管理通道未配置"
        assert (await h.call("GET", "/gm/trade/manual-contracts"))[0] == 502
        assert (await h.call("GET", "/gm/ops/mall/skus"))[0] == 502
        with pytest.raises(CallFailure, match="未配置"):
            await h.ops.preview(OPS_COMMANDS["inbox/RevokeCosmeticGifts"], {})
        assert not h.down.calls
