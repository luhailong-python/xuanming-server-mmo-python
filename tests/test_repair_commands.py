"""人工处置命令：缺省不写库，证据不够、行变过、结果未知时各有各的退出码，也都不写。

库是 sqlite 上真正的存储类，服务端是真实 gRPC 环回（验签，回写好的答案）。
"""

import asyncio
import json
import time
from contextlib import asynccontextmanager

import grpc
import pytest

import test_guild_sql_on_sqlite
from data_service_fakes import STORAGE, sqlite_store
from test_commerce_sql_on_sqlite import _TradeStore, sql_stores  # noqa: F401
from test_guild_sql_on_sqlite import sql_store  # noqa: F401
from test_role_removal import World
from xuanming.data.asset_ledger import Outcome, record
from xuanming.grpc_runtime import serve_grpc, verify_service_call
from xuanming.guild.model import OP_KIND_ACTIVITY_REWARD
from xuanming.ops import create_residual, repair
from xuanming.ops.admin_cli import build_arg_parser
from xuanming.protocol import Protocol

PROTOCOL = Protocol()
SECRET = "repair-secret-0123456789-0123456789"
HOUR = 3_600_000


def now_ms() -> int:
    return time.time_ns() // 1_000_000


@pytest.fixture(autouse=True)
def one_protocol(monkeypatch):
    monkeypatch.setattr(repair, "Protocol", lambda: PROTOCOL)  # 命令和用例里的存储类要用同一套消息类型


def parse(*argv):
    args = build_arg_parser().parse_args([str(word) for word in argv])
    args.protocol, args.argv = PROTOCOL, [str(word) for word in argv]
    return args


@asynccontextmanager
async def serving(service, handlers):
    server, port = await serve_grpc(PROTOCOL, "127.0.0.1:0", {service: handlers}, pass_context=True)
    try:
        yield f"127.0.0.1:{port}"
    finally:
        await server.stop(0)


# -- assetopfix --------------------------------------------------------------------------------------


class Desk:
    """一行卡死的指令、它所在的服务库，以及 data_service 手里的账本。"""

    def __init__(self, service: str) -> None:
        self.service, self.waits, self.while_waiting = service, [], None
        self.bundle = PROTOCOL.message("AssetBundle", currencies=[{"currency_type": 1, "amount": 5}])
        old = now_ms() - 2 * HOUR
        common = dict(op_id=900, player_id=7, stream_epoch=4, seq=3, status=1, attempts=12, tx_type=2, ref_id=55,
                      payload=self.bundle.SerializeToString(), created_ms=old, updated_ms=old, last_send_ms=old, resolved_by="",
                      resolve_reason="")
        if service == "trade":
            self.store, self.caller = _TradeStore(PROTOCOL, clock_ms=now_ms), "trade"
            row = common | dict(stream=3, kind=1, ref_kind=2, escrow_snapshot=b"")
        else:
            self.store, self.caller = test_guild_sql_on_sqlite.scenarios.MemoryGuildStore(PROTOCOL, clock_ms=now_ms), "guild"
            row = common | dict(stream=2, kind=OP_KIND_ACTIVITY_REWARD, guild_id=1)
        self.stream, self.table = row["stream"], f"{service}_asset_op"
        self.row, self.ledger, self.released, self.down = row, PROTOCOL.message("PlayerAssetOpLedgerComp"), True, False

    async def insert(self) -> None:
        async with self.store._pool.acquire():
            pass  # 建表
        self.sql(f"INSERT INTO {self.table}({','.join(self.row)}) VALUES ({','.join('?' * len(self.row))})", *self.row.values())

    def sql(self, statement, *args):
        return self.store._pool.db.execute(statement, args).fetchall()

    def request(self, **changes):
        request = PROTOCOL.message("AssetOpRequest", **dict(player_id=7, stream=self.stream, seq=3, correlation_id=900, tx_type=2,
                                                            stream_epoch=4) | changes)
        request.bundle.CopyFrom(self.bundle)
        request.auth.caller = self.caller
        return request

    def answered(self, outcome, *, partial=False, **changes) -> None:
        self.ledger = PROTOCOL.message("PlayerAssetOpLedgerComp")
        assert record(self.ledger, self.request(**changes), outcome, 0, partial=partial) is not None

    def table_of(self) -> repair.OpTable:
        return (repair.trade_table if self.service == "trade" else repair.guild_table)(self.store)

    async def run(self, *argv) -> int:
        async def read_ledger(request, context, path):
            if self.down:
                raise RuntimeError("player_store is down")
            assert request.player_id == 7
            return PROTOCOL.message("data_service.GetPlayerAssetOpLedgerResponse", found=True, player_released=self.released,
                                    ledger=self.ledger)

        async def open_table(args, stack, ds_call):
            return self.table_of()

        async def sleep(seconds) -> None:
            self.waits.append(seconds)
            if self.while_waiting is not None:
                self.while_waiting()

        async with serving("data_service.DataService", {"GetPlayerAssetOpLedger": read_ledger}) as endpoint:
            args = parse("assetopfix", "--service", self.service, "--data-service", endpoint, *argv)
            args.handler = lambda args: repair.assetopfix(args, open_table=open_table, sleep=sleep)
            return await repair.run(args)

    def resolve(self, outcome, *flags):
        return self.run("resolve", "--op", 900, "--as", outcome, "--operator", "ops-a", "--reason", "T-1", "--confirm", 900,
                        "--txlog-checked", *flags)

    @property
    def state(self):
        return self.sql(f"SELECT status,resolved_by,resolve_reason,durable FROM {self.table}")[0]


@pytest.fixture(params=["trade", "guild"])
def desk(request):
    request.getfixturevalue({"trade": "sql_stores", "guild": "sql_store"}[request.param])
    return Desk(request.param)


UNTOUCHED = (1, "", "", 0)


def test_an_op_is_finalized_only_as_the_committed_ledger_says(desk, capsys):
    async def main():
        await desk.insert()
        assert await desk.run("list") == 0
        (listed,) = json.loads(capsys.readouterr().out)
        assert (listed["op_id"], listed["evidence"], listed["allowed"], listed["resolvable"]) == (900, "never_applied", "aborted", "yes")
        desk.down = True
        assert await desk.run("list") == 1 and '"evidence": "error"' in capsys.readouterr().out  # 读不到不能当成没有
        desk.down = False

        desk.released = False  # 还有场景拿着这名玩家：可能已经应用，只是没存盘
        assert await desk.resolve("aborted") == 2
        desk.released = True
        assert await desk.resolve("applied") == 2  # 账本没见过，不能说应用过
        desk.answered(Outcome.APPLIED, correlation_id=901)
        assert await desk.resolve("applied") == 2  # 收据是另一条请求的
        desk.answered(Outcome.APPLIED, partial=True)
        assert await desk.resolve("applied") == 2 and await desk.resolve("aborted") == 2  # 部分发放要逐件核对
        desk.answered(Outcome.APPLIED)
        assert await desk.resolve("aborted") == 2
        assert desk.state == UNTOUCHED and desk.waits == []

        missing_check = ("resolve", "--op", 900, "--as", "applied", "--operator", "ops-a", "--reason", "T-1", "--confirm", 900)
        assert await desk.run(*missing_check) == 2 and desk.state == UNTOUCHED
        capsys.readouterr()
        assert await desk.resolve("applied") == 0
        assert desk.state == (2, "ops-a", "T-1", 0) and desk.waits == []  # 有收据作证不用等；不置 durable：scene 没答过
        assert "[AssetOpManual]" in capsys.readouterr().out
        assert await desk.resolve("applied") == 2  # 已经终结

    asyncio.run(main())


def test_an_op_without_a_trace_is_watched_before_it_is_aborted(desk):
    async def main():
        await desk.insert()

        def claimed():
            desk.sql(f"UPDATE {desk.table} SET lease_until_ms=?", now_ms() + 10_000)

        desk.while_waiting = claimed
        assert await desk.resolve("aborted") == 3 and desk.state == UNTOUCHED
        desk.sql(f"UPDATE {desk.table} SET lease_until_ms=0")
        desk.while_waiting = lambda: desk.answered(Outcome.APPLIED)  # 等的时候存盘落下来了
        assert await desk.resolve("aborted") == 3 and desk.state == UNTOUCHED

        desk.ledger, desk.while_waiting = PROTOCOL.message("PlayerAssetOpLedgerComp"), None
        assert await desk.resolve("aborted") == 0
        assert desk.state[0] == 4 and desk.waits == [repair.OBSERVE_SEC] * 3

    asyncio.run(main())


def test_the_final_write_refuses_a_row_that_moved_after_the_evidence_was_read(desk):
    async def main():
        await desk.insert()
        table = desk.table_of()
        for change in ("lease_until_ms=5", "last_send_ms=last_send_ms+1", "attempts=attempts+1"):
            row = await table.find(900)
            desk.sql(f"UPDATE {desk.table} SET {change}")
            assert not await table.resolve(row, 4, "ops-a", "T-1", now_ms()) and desk.state == UNTOUCHED, change
        assert await table.resolve(await table.find(900), 4, "ops-a", "T-1", now_ms())
        assert await table.find(901) is None

    asyncio.run(main())


def test_rows_the_loop_still_works_on_are_left_alone(desk):
    async def main():
        await desk.insert()
        for change, forced in (("attempts=2", 0), ("last_outcome=3", 0), (f"created_ms={now_ms()}", 2)):
            before = desk.sql(f"SELECT attempts,last_outcome,created_ms FROM {desk.table}")[0]
            desk.sql(f"UPDATE {desk.table} SET {change}")
            assert await desk.resolve("aborted") == 2 and desk.state == UNTOUCHED
            if forced == 0:  # 只能跳过「反复 UNKNOWN」这一条，刚建的行跳不过去
                assert (await desk.run("list")) == 0
            desk.sql(f"UPDATE {desk.table} SET attempts=?,last_outcome=?,created_ms=?", *before)
        desk.sql(f"UPDATE {desk.table} SET created_ms=?", now_ms())
        assert await desk.resolve("aborted", "--force") == 2
        desk.sql(f"UPDATE {desk.table} SET created_ms=?,attempts=1", now_ms() - 2 * HOUR)
        assert await desk.resolve("aborted", "--force") == 0

    asyncio.run(main())


# -- commercefix / formationfix / mailadmin ----------------------------------------------------------


def signed_service(monkeypatch, caller, secret_env, answers):
    """按方法名回写好的答案（可以是要抛的错误码），收到的请求记下来；签名不对就断言失败。"""
    monkeypatch.setenv(secret_env, SECRET)
    seen = []

    def handler(name):
        async def handle(request, context, path):
            assert verify_service_call(path, request, caller, now_ms(), SECRET.encode())
            seen.append((name, request))
            answer = answers[name]
            if isinstance(answer, grpc.StatusCode):
                await context.abort(answer, "no")
            return answer

        return handle

    return {name: handler(name) for name in answers}, seen


def test_a_contract_is_planned_first_and_every_verdict_has_its_exit_code(monkeypatch, capsys):
    message = PROTOCOL.message
    workflow = message("trade.TradeCommerceWorkflow", stage="quarantine").SerializeToString()
    record_ = message("trade.TradeCommerceRecord", commerce_id=5, version=9, workflow_proto=workflow)
    answers = {"ListManualContracts": message("trade.ListManualContractsResponse", contracts=[record_], target="prod"),
               "ResolveManualContract": message("trade.ResolveManualContractResponse", verdict=1, record=record_, target="prod")}
    handlers, seen = signed_service(monkeypatch, "ops-commerce", "MMORPG_TRADE_MANUAL_RESOLUTION_SECRET", answers)
    resolve = ("resolve", "--commerce", 5, "--action", "redirect", "--expect-version", 9, "--expect-target", "prod", "--operator", "a",
               "--reason", "T-1", "--party", "seller", "--to", 70, "--confirm")

    async def main():
        async with serving("trade.TradeAdmin", handlers) as endpoint:
            async def run(*argv):
                return await repair.run(parse("commercefix", "--endpoint", endpoint, *argv))

            assert await run("list") == 0 and await run("show", "--commerce", 5) == 0
            shown = capsys.readouterr().out
            assert shown.count('"stage": "quarantine"') == 2 and "workflow_proto" not in shown
            assert await run(*resolve, 6) == 2 and len(seen) == 2  # 确认号不对，不去碰服务

            assert await run(*resolve, 5) == 0 and "nothing written" in capsys.readouterr().out
            assert await run(*resolve, 5, "--execute") == 0
            modes = [request.mode for name, request in seen if name == "ResolveManualContract"]
            assert modes == [1, 2, 3]
            sent = seen[-1][1]
            assert (sent.action, sent.expect_version, sent.party, sent.to_player_id, sent.HasField("approval")) == (
                "redirect", 9, "seller", 70, False)
            for verdict, code in ((2, 2), (3, 2), (4, 3), (5, 1)):
                answers["ResolveManualContract"] = message("trade.ResolveManualContractResponse", verdict=verdict, refusal="why")
                assert await run(*resolve, 5, "--execute") == code, verdict
            for status, code in ((grpc.StatusCode.PERMISSION_DENIED, 2), (grpc.StatusCode.UNAVAILABLE, 1)):
                answers["ResolveManualContract"] = status
                assert await run(*resolve, 5, "--execute") == code
            answers["ResolveManualContract"] = message(
                "trade.ResolveManualContractResponse", verdict=3, refusal="dual_control_approval_required")
            capsys.readouterr()
            assert await run(*resolve, 5, "--execute") == 2 and "GM console" in capsys.readouterr().err
            monkeypatch.setenv("MMORPG_TRADE_MANUAL_RESOLUTION_SECRET", "short")
            assert await run("list") == 2 and "short" not in capsys.readouterr().err.split("shorter")[0]

    asyncio.run(main())


def test_a_formation_is_only_planned_without_execute(monkeypatch, capsys):
    message = PROTOCOL.message
    formation = message("match.StrandedFormation", battle_id=5, digest="d" * 64)
    answers = {"ListStrandedFormations": message("match.ListStrandedFormationsResponse", formations=[formation]),
               "ResolveStrandedFormation": message("match.ResolveStrandedFormationResponse", verdict=1, formation=formation)}
    handlers, seen = signed_service(monkeypatch, "ops-formation", "MMORPG_MATCH_MANUAL_RESOLUTION_SECRET", answers)
    abort = ("abort", "--battle", 5, "--expect-digest", "d" * 64, "--expect-target", "prod", "--operator", "a", "--reason", "T-1",
             "--confirm", 5)

    async def main():
        async with serving("match.MatchInternal", handlers) as endpoint:
            async def run(*argv):
                return await repair.run(parse("formationfix", "--endpoint", endpoint, *argv))

            assert await run("list") == 0 and await run("show", "--battle", 5) == 0
            assert await run(*abort) == 0 and await run(*abort, "--execute") == 0
            enum = seen[-1][1].DESCRIPTOR.fields_by_name["mode"].enum_type
            assert [enum.values_by_number[request.mode].name.rsplit("_", 1)[1] for _, request in seen[1:]] == ["SHOW", "RUN", "ABORT"]
            verdicts = answers["ResolveStrandedFormation"].DESCRIPTOR.fields_by_name["verdict"].enum_type.values_by_name
            for name, code in (("REFUSED", 2), ("NOT_FOUND", 2), ("CHANGED", 3), ("RESOLVED", 3), ("RETRY", 1)):
                number = verdicts[f"STRANDED_FORMATION_VERDICT_{name}"].number
                answers["ResolveStrandedFormation"] = message("match.ResolveStrandedFormationResponse", verdict=number)
                assert await run(*abort, "--execute") == code, name

    asyncio.run(main())


def test_mail_with_attachments_can_only_be_sent_under_a_pinned_key(monkeypatch, capsys, tmp_path):
    message = PROTOCOL.message
    answers = {"SendPersonalMail": message("mailpb.SendMailResponse", mail_id=3),
               "SealMailCampaign": message("mailpb.SendMailResponse", mail_id=4)}
    handlers, seen = signed_service(monkeypatch, "admin", "MAIL_PRODUCER_SECRET_ADMIN", answers)

    async def main():
        async with serving("mailpb.MailAdmin", handlers) as endpoint:
            async def run(*argv):
                return await repair.run(parse("mailadmin", "--endpoint", endpoint, *argv))

            personal = ("personal", "--to", 7, "--title", "it's", "--body", "b")
            assert await run(*personal, "--item", "10:2") == 2 and seen == []
            assert await run(*personal, "--item", "10:2", "--currency", "1:500", "--request-id", 42, "--expire-ms", 99) == 0
            sent = seen[-1][1]
            assert (sent.sender_kind, sent.request_id, sent.expire_ms, sent.recipient_player_id) == (1, 42, 99, 7)
            assert [(i.config_id, i.count) for i in sent.attachments.items] == [(10, 2)]
            assert [(c.currency_type, c.amount) for c in sent.attachments.currencies] == [(1, 500)]

            answers["SendPersonalMail"] = grpc.StatusCode.UNAVAILABLE
            capsys.readouterr()
            assert await run(*personal, "--expire-days=3") == 1
            retry = capsys.readouterr().err  # 结果未知：给出钉死请求号的同一条命令，原样重跑不会多发一封
            assert f"--request-id {seen[-1][1].request_id} --expire-ms {seen[-1][1].expire_ms}" in retry
            assert "--expire-days" not in retry and """'it'"'"'s'""" in retry
            answers["SendPersonalMail"] = grpc.StatusCode.PERMISSION_DENIED
            assert await run(*personal) == 2
            answers["SendPersonalMail"] = message("mailpb.SendMailResponse", error_message={"id": 4_000_000_000})
            assert await run(*personal) == 1  # 码表外的码定不了性，当结果未知

            request = tmp_path / "seal.json"
            request.write_text('{"campaign_id": "8", "manifest_generation": "1"}', "utf-8")
            assert await run("seal") == 2 and await run("seal", "--file", request) == 0
            assert (seen[-1][1].campaign_id, seen[-1][1].sender_kind) == (8, 1)
            request.write_text('{"request_id": "8", "approval": {"approver": "x"}}', "utf-8")
            assert await run("personal", "--file", request) == 2
            request.write_text('{"request_id": "8"}', "utf-8")
            assert await run("personal", "--file", request, "--request-id", 9) == 2

    asyncio.run(main())


# -- create-residual ---------------------------------------------------------------------------------


@pytest.mark.parametrize("shards", [1, 64])
def test_half_created_roles_are_reported_then_repaired_and_never_guessed(shards, capsys):
    async def main():
        world = World(await sqlite_store(PROTOCOL, shards))
        store, sql, now = world.store, world.pool.execute, world.pool.now_ms()

        async def run(*argv):
            async def open_store(args, protocol, stack):
                return store

            args = parse("create-residual", "--logical-shards", shards, "--storage-ids", STORAGE, *argv)
            code = await create_residual.audit(args, open_store=open_store)
            lines = capsys.readouterr().out.splitlines()
            return code, {tuple(word.partition("=")[2] for word in line.split()[2:5]) for line in lines if line.startswith("finding")}

        for player_id in range(11, 23):
            await world.role(player_id, account=f"acct{player_id}", name=f"名字{player_id}")
        assert await run() == (0, set())

        sql("DELETE FROM account_role_ref WHERE player_id=11")
        sql("DELETE FROM player_name WHERE player_id=12")
        sql("UPDATE player_name SET bound_ms=0 WHERE player_id=13")
        sql("DELETE FROM player_name_owner WHERE player_id=14")
        world.saves.db.execute("DELETE FROM player_store WHERE player_id=15")
        world.saves.db.execute("DELETE FROM player_store WHERE player_id=16 AND kind=0")
        sql("DELETE FROM player_route WHERE player_id=17")
        sql("UPDATE player_name SET player_id=99 WHERE player_id=18")  # 名字被别人占着
        sql("DELETE FROM account_role WHERE player_id=19")  # 玩家片的恢复点早于提交：名字已经绑定
        await store.remove_roles("acct20", [(20, 1)])
        name = store.shards.name("名字20").db
        name.execute("INSERT INTO player_name(name_norm,player_id,name,created_ms,bound_ms) VALUES ('名字20',20,'名字20',1,1)")
        await store.register_zone(30, 1, STORAGE)
        await store.reserve_name(30, "孤儿", "孤儿", now - HOUR)
        await store.register_zone(31, 1, STORAGE)
        await store.reserve_name(31, "在途", "在途", now)

        manual = {("16", "owner_row_missing", "manual"), ("17", "route_missing", "manual"), ("18", "name_taken", "manual"),
                  ("19", "bound_name_role_missing", "manual"), ("99", "bound_name_role_missing", "manual")}
        fixable = {("11", "ref_missing"), ("12", "name_missing"), ("13", "name_unbound"), ("14", "name_index_stale"),
                   ("15", "initial_rows_missing"), ("20", "removed_role_name"), ("30", "orphan_name")}
        before = [list(pool.db.iterdump()) for pool in (*store.shards.pools, world.saves)]
        assert await run() == (1, manual | {(*item, "planned") for item in fixable})
        assert [list(pool.db.iterdump()) for pool in (*store.shards.pools, world.saves)] == before  # 只报告就一笔都不写

        assert await run("--repair", "ref") == (1, manual | {("11", "ref_missing", "repaired")} | {
            (*item, "planned") for item in fixable - {("11", "ref_missing")}})
        code, found = await run("--repair", "name,initial_rows")
        assert found == manual | {(*item, "repaired") for item in fixable - {("11", "ref_missing")}}
        assert await run() == (1, manual)
        assert (await store.read_account("acct11", False)) and await store.player_names([12, 13, 14]) == {
            12: "名字12", 13: "名字13", 14: "名字14"}
        assert sql("SELECT name FROM player_name WHERE player_id IN (20,30)") == []
        assert await run("--shard", 0, "--target", "roles", "--after", 1 << 62) == (0, set())
        assert (await run("--after", 5))[0] == 2 and (await run("--repair", "everything"))[0] == 2

    asyncio.run(main())
