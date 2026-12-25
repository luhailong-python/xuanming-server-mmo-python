"""人工处置命令（对应 Go ``guild|trade/cmd/assetopfix``、``trade/cmd/commercefix``、``match/cmd/formationfix``、``mail/cmd/mailadmin``）。

commercefix、formationfix、mailadmin 不连数据库：签名后调运行中的服务，锁内复核、版本条件与留痕都在服务端。正式环境写库要双人复核，
批准记录只有 GM 后台能签发，这里不带，所以在正式环境只能查看和演练，写入由后台发起、另一个人批准。
assetopfix 连服务自己的库，证据只认玩家已提交的资产账本；流水只是线索，没有流水证明不了没应用。

退出码：0 成功；1 执行出错或结果未知；2 参数、前置条件或证据不满足；3 行已经变了（mailadmin 是邮件明确拒收）。2 和 3 都没有改动。
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import secrets
import shlex
import sys
import time
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from pathlib import Path
from typing import NamedTuple

import grpc
from google.protobuf import json_format

from ..data_service.recall import judge_manual_resolve
from ..grpc_runtime import GrpcClient, sign_service_call
from ..login.password_auth import parse_mysql_dsn
from ..protocol import Protocol
from ..rank.reward_worker import VERDICT_BIZ_REJECT, VERDICT_OK, tip_verdict
from ..trade.commerce_engine import MANUAL_ACTIONS
from ..trade.errors import ERR_ASSET_PARTIAL_APPLIED
from ..trade.model import MANUAL_RESOLUTION_CALLER, OP_STATUS_ABORTED, OP_STATUS_APPLIED, OP_STATUS_PENDING

logger = logging.getLogger(__name__)

EXIT_OK, EXIT_ERROR, EXIT_REFUSED, EXIT_CHANGED = 0, 1, 2, 3
MIN_SECRET_BYTES = 32
MAIL_FILE_LIMIT = 4 << 20

# assetopfix：两个服务的 PENDING / APPLIED / ABORTED 取值相同
OUTCOMES = {"applied": OP_STATUS_APPLIED, "aborted": OP_STATUS_ABORTED}
ALLOWED = {"applied": "applied", "rejected": "aborted", "never_applied": "aborted"}  # 证据 → 唯一能选的结局
RESOLVE_MIN_AGE_MS = 30 * 60_000  # 更新的行循环还在正常重试
RESOLVE_MIN_ATTEMPTS = 10
OBSERVE_SEC = 60.0  # 不短于两倍重投租约（10 秒）


class Stop(Exception):
    """就此停下：退出码与给人看的原因。"""

    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _show(payload) -> None:
    print(json.dumps(payload, indent=2, ensure_ascii=False))


def _plain(message) -> dict:
    return json_format.MessageToDict(message, preserving_proto_field_name=True)


async def _call(args, caller: str, path: str, request, reply_type: str, again: str):
    """签名后调一次，不重试。拒签、参数被拒是确定的拒绝；其余一律当结果未知。"""
    secret = os.environ.get(args.secret_env, "").strip().encode()
    if len(secret) < MIN_SECRET_BYTES:
        raise Stop(EXIT_REFUSED, f"{args.secret_env} is not set or shorter than {MIN_SECRET_BYTES} bytes")
    sign_service_call(path, request, caller, _now_ms(), secret)
    client = GrpcClient(args.endpoint, timeout=args.timeout, enable_retries=False)
    try:
        return args.protocol.parse(reply_type, await client.call(path, request.SerializeToString(), timeout=args.timeout))
    except grpc.aio.AioRpcError as error:
        if error.code() in (grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.INVALID_ARGUMENT):
            raise Stop(EXIT_REFUSED, f"refused, nothing written: {error.details()} (entry disabled, wrong secret, or this "
                                     "machine's clock is off by more than 5 minutes)") from error
        raise Stop(EXIT_ERROR, f"call failed ({error.code().name}), the outcome is unknown; {again}") from error
    finally:
        await client.close()


def _confirmed(args, target: int) -> None:
    if args.confirm != target:
        raise Stop(EXIT_REFUSED, f"--confirm {args.confirm} must repeat the id {target}")
    for name in ("operator", "reason"):
        value = getattr(args, name)
        if not value.strip() or any(ord(ch) < 32 or ord(ch) == 127 for ch in value):  # 换行能伪造出第二条审计行
            raise Stop(EXIT_REFUSED, f"--{name} is required and must not contain control characters")


def _verdict_name(message) -> str:
    return message.DESCRIPTOR.fields_by_name["verdict"].enum_type.values_by_number[message.verdict].name.rsplit("VERDICT_", 1)[1]


def _settled(reply, executed: bool) -> int:
    """服务端的处置结论 → 退出码；先把审计行原样打出来，贴进工单。"""
    if reply.audit_line:
        print(reply.audit_line)
    verdict = _verdict_name(reply)
    if verdict in ("OK", "ELIGIBLE"):
        print("applied" if executed else "plan only, nothing written (checked under the same locks); add --execute to apply")
        return EXIT_OK
    if verdict in ("REFUSED", "NOT_FOUND"):
        hint = ("; production writes are proposed in the GM console and approved by another administrator"
                if reply.refusal.startswith("dual_control_approval") else "")
        raise Stop(EXIT_REFUSED, f"{verdict}, nothing written: {reply.refusal or 'no such row'} on target={reply.target}{hint}")
    if verdict in ("VERSION_CHANGED", "CHANGED", "RESOLVED"):
        raise Stop(EXIT_CHANGED, f"{verdict}, nothing written: {reply.refusal}; run show again")
    raise Stop(EXIT_ERROR, f"the service could not complete the check, nothing written ({reply.refusal}); retry later")


# -- commercefix -------------------------------------------------------------------------------------


def _contract(args, record) -> dict:
    out = _plain(record)
    if record.workflow_proto:
        out["workflow"] = _plain(args.protocol.parse("trade.TradeCommerceWorkflow", record.workflow_proto))
        del out["workflow_proto"]
    return out


async def commercefix(args) -> int:
    message = args.protocol.message
    if args.action_name == "list":
        reply = await _call(args, MANUAL_RESOLUTION_CALLER, "/trade.TradeAdmin/ListManualContracts", message(
            "trade.ListManualContractsRequest", after_updated_ms=args.after_updated, after_commerce_id=args.after_commerce,
            limit=args.limit), "trade.ListManualContractsResponse", "retry later")
        if reply.retry:
            raise Stop(EXIT_ERROR, "trade could not read the contracts; retry later")
        _show({**_plain(reply), "contracts": [_contract(args, record) for record in reply.contracts]})
        return EXIT_OK
    show = args.action_name == "show"
    fields = {} if show else dict(
        action=args.action, expect_version=args.expect_version, expect_target=args.expect_target, operator=args.operator,
        reason=args.reason, parts=args.part, party=args.party, to_player_id=args.to, linked_commerce_id=args.linked,
        linked_version=args.linked_version)
    if not show:
        _confirmed(args, args.commerce)
    mode = "SHOW" if show else "EXECUTE" if args.execute else "DRY_RUN"
    reply = await _call(args, MANUAL_RESOLUTION_CALLER, "/trade.TradeAdmin/ResolveManualContract", message(
        "trade.ResolveManualContractRequest", commerce_id=args.commerce, mode=f"MANUAL_CONTRACT_MODE_{mode}", **fields),
        "trade.ResolveManualContractResponse", "run show before doing anything else")
    if show and _verdict_name(reply) == "OK":
        out = _plain(reply)
        for name in ("record", "linked"):
            if reply.HasField(name):
                out[name] = _contract(args, getattr(reply, name))
        _show(out)
        return EXIT_OK
    if reply.HasField("plan"):
        _show(_plain(reply.plan))
    return _settled(reply, not show and args.execute)


# -- formationfix ------------------------------------------------------------------------------------


async def formationfix(args) -> int:
    message = args.protocol.message
    if args.action_name == "list":
        reply = await _call(args, "ops-formation", "/match.MatchInternal/ListStrandedFormations", message(
            "match.ListStrandedFormationsRequest", after_battle_id=args.after_battle, limit=args.limit),
            "match.ListStrandedFormationsResponse", "retry later")
        if reply.retry:
            raise Stop(EXIT_ERROR, "match could not read the formations; retry later")
        _show(_plain(reply))
        return EXIT_OK
    show = args.action_name == "show"
    fields = {} if show else dict(expect_digest=args.expect_digest, expect_target=args.expect_target, operator_name=args.operator,
                                  reason=args.reason)
    if not show:
        _confirmed(args, args.battle)
    mode = "SHOW" if show else "ABORT" if args.execute else "DRY_RUN"
    reply = await _call(args, "ops-formation", "/match.MatchInternal/ResolveStrandedFormation", message(
        "match.ResolveStrandedFormationRequest", battle_id=args.battle, mode=f"STRANDED_FORMATION_MODE_{mode}", **fields),
        "match.ResolveStrandedFormationResponse", "run show before doing anything else")
    if reply.HasField("formation"):
        _show(_plain(reply.formation))
        if show:
            return EXIT_OK
    return _settled(reply, not show and args.execute)


# -- mailadmin ---------------------------------------------------------------------------------------

_MAIL_METHODS = {
    "personal": ("SendPersonalMail", "SendMailRequest", "SendMailResponse"),
    "system": ("SendSystemMail", "SendMailRequest", "SendMailResponse"),
    "import": ("ImportMailRecipients", "ImportMailRecipientsRequest", "ImportMailRecipientsResponse"),
    "seal": ("SealMailCampaign", "SealMailCampaignRequest", "SendMailResponse"),
}


def _pair(text: str) -> tuple[int, int]:
    left, separator, right = text.partition(":")
    if not (separator and left.isdecimal() and right.isdecimal() and int(right)):
        raise Stop(EXIT_REFUSED, f"expected <id>:<amount>, got {text!r}")
    return int(left), int(right)


def _pin(request, field: str, value: int) -> None:
    """命令行显式给的值并进请求；文件里已有不同的值就拒绝，免得重跑时用错键。"""
    if value and getattr(request, field) not in (0, value):
        raise Stop(EXIT_REFUSED, f"the --file already carries another {field}")
    if value:
        setattr(request, field, value)


def _mail_request(args, kind: str):
    request = args.protocol.message(f"mailpb.{_MAIL_METHODS[args.action_name][1]}")
    if args.file is not None:
        with args.file.open("rb") as source:
            raw = source.read(MAIL_FILE_LIMIT + 1)
        if len(raw) > MAIL_FILE_LIMIT:
            raise Stop(EXIT_REFUSED, "the request file exceeds 4 MiB")
        try:
            json_format.Parse(raw, request)
        except json_format.ParseError as error:
            raise Stop(EXIT_REFUSED, f"the request file does not match the protocol: {error}") from error
    elif kind in ("import", "seal"):
        raise Stop(EXIT_REFUSED, f"{kind} needs --file")
    if request.sender_kind not in (0, 1):
        raise Stop(EXIT_REFUSED, "only sender_kind 1 (admin) can be sent from here")
    request.sender_kind = 1
    if kind in ("import", "seal"):
        return request
    if request.HasField("approval"):
        raise Stop(EXIT_REFUSED, "--file must not carry an approval record: only the GM console issues them")
    if args.file is None:
        request.recipient_player_id, request.title, request.body = args.to, args.title, args.body
    _pin(request, "request_id", args.request_id)
    _pin(request, "expire_ms", args.expire_ms)
    for currency_type, amount in map(_pair, args.currency):
        request.attachments.currencies.add(currency_type=currency_type, amount=amount)
    for config_id, count in map(_pair, args.item):
        request.attachments.items.add(config_id=config_id, count=count)
    request_id = request.request_id or secrets.randbits(63) | 1
    expire_ms = request.expire_ms or _now_ms() + args.expire_days * 86_400_000
    # 带附件时这两项必须由人钉死：缺省的随机号和按现在算的过期时刻，原样重跑同一条命令都会变，结果未知后重跑就会多发一份。
    if (request.attachments.currencies or request.attachments.items) and not (request.request_id and request.expire_ms):
        raise Stop(EXIT_REFUSED, "mail with attachments needs explicit --request-id and --expire-ms, so that a retry replays the "
                                 f"same request; for example --request-id {request_id} --expire-ms {expire_ms}")
    request.request_id, request.expire_ms = request_id, expire_ms
    return request


def _same_again(argv: list[str], request) -> str:
    """原样重跑本次请求的命令：请求号与过期时刻钉成这次实际发出的值。名单导入与封存的幂等键在文件里。"""
    pins = {"--request-id", "--expire-ms", "--expire-days"} if hasattr(request, "request_id") else set()
    words, skip = [], False
    for word in argv:
        if skip:
            skip = False
            continue
        if word.partition("=")[0] in pins:
            skip = "=" not in word
            continue
        words.append(word)
    if pins:
        words += ["--request-id", str(request.request_id), "--expire-ms", str(request.expire_ms)]
    return shlex.join(["python", "-m", "xuanming", *words])


async def mailadmin(args) -> int:
    method, _, reply_type = _MAIL_METHODS[args.action_name]
    request = _mail_request(args, args.action_name)
    again = f"retry with exactly this command, changing nothing (the --file included):\n{_same_again(args.argv, request)}"
    reply = await _call(args, "admin", f"/mailpb.MailAdmin/{method}", request, f"mailpb.{reply_type}", again)
    code = int(reply.error_message.id)
    verdict = tip_verdict(code)
    if verdict == VERDICT_OK:
        _show(_plain(reply))
        return EXIT_OK
    if verdict == VERDICT_BIZ_REJECT:
        raise Stop(EXIT_CHANGED, f"mail refused the request, nothing written: tip code {code}")
    raise Stop(EXIT_ERROR, f"mail answered tip code {code} ({verdict}), the outcome is unknown; {again}")


# -- assetopfix --------------------------------------------------------------------------------------


class OpTable(NamedTuple):
    """一个服务的资产指令表。行的列名两个服务相同。"""

    find: Callable[[int], Awaitable]  # op_id → 行，没有就 None
    stuck: Callable[[int, int], Awaitable[list]]  # (创建早于, 至多几行)
    request_of: Callable  # 行 → 当时发给 Scene 的请求
    verify: Callable  # 收据与请求逐项一致才不是 None
    resolve: Callable[..., Awaitable[bool]]  # (行, 终态, 操作人, 依据, 现在) → 写成没有；行在读过之后变了就写不成


def trade_table(store) -> OpTable:
    from ..trade.asset_loop import verify_ledger_receipt
    from ..trade.store import _op_from_record

    return OpTable(store.find_op, store.list_stuck_ops, lambda row: _op_from_record(store.protocol, row, 0), verify_ledger_receipt,
                   store.resolve_op_if_quiet)


def guild_table(store) -> OpTable:
    from ..guild.asset_loop import verify_ledger_receipt
    from ..guild.store import ManualResolution, QuietWitness

    async def resolve(row, status: int, operator: str, reason: str, now_ms: int) -> bool:
        return await store.resolve_manually_if_quiet(
            ManualResolution(row.op_id, status, operator, reason),
            QuietWitness(row.lease_until_ms, row.last_send_ms, row.attempts), now_ms)

    return OpTable(store.find_asset_op, store.list_stuck_asset_ops, store.op_to_pending, verify_ledger_receipt, resolve)


async def open_op_table(args, stack: AsyncExitStack, ds_call) -> OpTable:
    from ..guild import sql_store as guild_sql
    from ..trade import sql_store as trade_sql

    protocol = args.protocol
    module = trade_sql if args.service == "trade" else guild_sql
    pool = await module.open_pool(**parse_mysql_dsn(os.environ.get(args.dsn_env, "")), maxsize=2)

    async def close() -> None:
        pool.close()
        await pool.wait_closed()

    stack.push_async_callback(close)
    if args.service == "trade":
        return trade_table(trade_sql.SqlTradeStore(pool, protocol))

    from ..data.config_tables import ConfigTables
    from ..guild.model import GuildTableCatalog
    from ..guild.store import IdSegmentAllocator

    return guild_table(guild_sql.SqlGuildStore(
        pool, protocol, catalog=GuildTableCatalog.from_config_tables(ConfigTables()),
        guild_ids=IdSegmentAllocator(protocol, ds_call, "guild"), op_ids=IdSegmentAllocator(protocol, ds_call, "guild_asset_op")))


def _judge(args, table: OpTable, row, ledger, released: bool) -> tuple[str, str]:
    """拿已提交账本判这一行（对齐 Go ``assetop.JudgeManual``）：有结局时收据还必须就是这一条请求。"""
    verdict, detail = judge_manual_resolve(
        (ledger is not None, released, ledger),
        {"stream": row.stream, "stream_epoch": row.stream_epoch, "seq": row.seq, "op_id": row.op_id,
         "lease_until_ms": row.lease_until_ms, "last_send_ms": row.last_send_ms}, _now_ms())
    if verdict in ("applied", "partial", "rejected"):
        try:
            matches = table.verify(args.protocol, ledger, table.request_of(row)) is not None
        except Exception as error:  # 请求还原不出来就核不了收据
            return "none", f"cannot rebuild the request to check its receipt: {error!r}"
        if not matches:
            return "none", f"the ledger has an outcome ({verdict}) for this seq, but its receipt is not this request"
        if row.last_reason == ERR_ASSET_PARTIAL_APPLIED and verdict == "applied":
            return "partial", "scene once answered a partial grant; reconcile it item by item"
    return verdict, detail


def _refusal(row, force: bool) -> str:
    """这一行现在能不能由人终结；空串 = 能。``force`` 只跳过「反复 UNKNOWN」，证据照核。"""
    if row.status != OP_STATUS_PENDING:
        return f"status={row.status}, only PENDING rows can be resolved"
    if row.created_ms + RESOLVE_MIN_AGE_MS > _now_ms():
        return "created less than 30 minutes ago: the redelivery loop is still working on it"
    if not force and (row.last_outcome or row.attempts < RESOLVE_MIN_ATTEMPTS):
        return (f"last_outcome={row.last_outcome} attempts={row.attempts}: only rows that keep ending UNKNOWN "
                f"(last_outcome=0, attempts>={RESOLVE_MIN_ATTEMPTS}) need a human; add --force if this one does")
    return ""


def _row_view(row) -> dict:
    return {name: int(getattr(row, name)) for name in (
        "op_id", "player_id", "ref_id", "kind", "stream", "stream_epoch", "seq", "attempts", "last_outcome", "last_reason", "created_ms",
        "deadline_ms")}


async def assetopfix(args, *, open_table=open_op_table, sleep=asyncio.sleep) -> int:
    from ..trade.asset_loop import GrpcDataServiceLedgerReader

    async with AsyncExitStack() as stack:
        ds_client = GrpcClient(args.data_service, timeout=5, enable_retries=False)
        stack.push_async_callback(ds_client.close)
        read_ledger = GrpcDataServiceLedgerReader(args.protocol, ds_client.call, timeout_sec=2.0).read_store_ledger
        table = await open_table(args, stack, ds_client.call)
        if args.action_name == "list":
            return await _list_stuck(args, table, read_ledger)
        return await _resolve_stuck(args, table, read_ledger, sleep)


async def _list_stuck(args, table: OpTable, read_ledger) -> int:
    out, unread = [], False
    for row in await table.stuck(_now_ms() - args.min_age_min * 60_000, args.limit):
        try:
            evidence, detail = _judge(args, table, row, *await read_ledger(row.player_id))
        except Exception as error:  # 读不到账本的行不能当成「没有证据」，整条命令也不能算成功
            evidence, detail, unread = "error", repr(error), True
        allowed = ALLOWED.get(evidence, "none")
        resolvable = "no" if allowed == "none" else next((label for label, force in (("yes", False), ("force", True))
                                                          if not _refusal(row, force)), "no")
        out.append({**_row_view(row), "evidence": evidence, "detail": detail, "allowed": allowed, "resolvable": resolvable})
    _show(out)
    if unread:
        raise Stop(EXIT_ERROR, "some committed ledgers could not be read, their rows say evidence=error")
    return EXIT_OK


async def _resolve_stuck(args, table: OpTable, read_ledger, sleep) -> int:
    _confirmed(args, args.op)
    row = await table.find(args.op)
    if row is None:
        raise Stop(EXIT_REFUSED, f"op_id={args.op} does not exist")
    if refusal := _refusal(row, args.force):
        raise Stop(EXIT_REFUSED, refusal)
    evidence, detail = _judge(args, table, row, *await read_ledger(row.player_id))
    if ALLOWED.get(evidence) != args.outcome:
        raise Stop(EXIT_REFUSED, f"the committed ledger does not support --as {args.outcome}: evidence={evidence}, {detail}")
    if not args.txlog_checked:
        _show(_row_view(row))
        raise Stop(EXIT_REFUSED, f"evidence={evidence}: {detail}\nCheck first: scene really keeps answering UNKNOWN for this op, and "
                                 "the player's scene node is reachable. transaction_log rows (correlation_id = op_id) are only leads. "
                                 "Then rerun the same command with --txlog-checked.")
    if evidence == "never_applied":
        # 「安静」是拿本机的钟判的，钟差大过间隔时正在投的行也像安静。等满两倍租约再看一眼：在途的投递到这时必定收尾了。
        print(f"no trace in the ledger; waiting {OBSERVE_SEC:.0f}s, then checking the row and the ledger again", file=sys.stderr)
        await sleep(OBSERVE_SEC)
        seen, row = (row.lease_until_ms, row.last_send_ms), await table.find(args.op)
        if row is None or row.status != OP_STATUS_PENDING or (row.lease_until_ms, row.last_send_ms) != seen:
            raise Stop(EXIT_CHANGED, "the row was claimed, sent or finalized while waiting; nothing written, rerun to look again")
        evidence, detail = _judge(args, table, row, *await read_ledger(row.player_id))
        if evidence != "never_applied":
            raise Stop(EXIT_CHANGED, f"the evidence changed while waiting: {evidence}, {detail}; nothing written")
    done = await table.resolve(row, OUTCOMES[args.outcome], args.operator, args.reason, _now_ms())
    audit = (f"[AssetOpManual] service={args.service} operator={args.operator} op_id={row.op_id} player_id={row.player_id} "
             f"stream={row.stream} seq={row.seq} kind={row.kind} ref_id={row.ref_id} as={args.outcome} reason={args.reason!r} "
             f"evidence={evidence} finalized={done} force={args.force}")
    logger.error(audit)  # 写没写成都留一条
    print(audit)
    if not done:
        raise Stop(EXIT_CHANGED, "the row is no longer PENDING, or it was claimed after the evidence was read; nothing written")
    return EXIT_OK


# -- 命令行 ------------------------------------------------------------------------------------------


def _judgment(parser, id_flag: str) -> None:
    parser.add_argument("--operator", required=True, help="Who decided, goes into the audit record.")
    parser.add_argument("--reason", required=True, help="Ticket number and the evidence.")
    parser.add_argument("--confirm", type=int, required=True, help=f"Repeat {id_flag}.")


def _rpc(parser, secret_env: str) -> None:
    parser.add_argument("--endpoint", required=True, help="gRPC address, host:port.")
    parser.add_argument("--secret-env", default=secret_env, help="Environment variable that holds the signing secret.")
    parser.add_argument("--timeout", type=float, default=15.0)


def add_parsers(sub) -> None:
    def command(name: str, handler, help_text: str):
        parser = sub.add_parser(name, help=help_text)
        parser.set_defaults(handler=handler)
        return parser, parser.add_subparsers(dest="action_name", required=True)

    parser, actions = command("commercefix", commercefix, "Look at and settle trade contracts that went to manual handling.")
    _rpc(parser, "MMORPG_TRADE_MANUAL_RESOLUTION_SECRET")
    listing = actions.add_parser("list")
    listing.add_argument("--after-updated", type=int, default=0)
    listing.add_argument("--after-commerce", type=int, default=0)
    listing.add_argument("--limit", type=int, default=50)
    actions.add_parser("show").add_argument("--commerce", type=int, required=True)
    resolve = actions.add_parser("resolve", help="Plans only; --execute writes.")
    resolve.add_argument("--commerce", type=int, required=True)
    resolve.add_argument("--action", choices=MANUAL_ACTIONS, required=True)
    resolve.add_argument("--expect-version", type=int, required=True, help="Version printed by show.")
    resolve.add_argument("--expect-target", required=True, help="Environment name written on the ticket, not copied from show.")
    _judgment(resolve, "--commerce")
    resolve.add_argument("--part", action="append", default=[], help="partial: <leg>=<missing>, repeatable.")
    resolve.add_argument("--party", default="", choices=("", "seller", "buyer"), help="redirect only.")
    resolve.add_argument("--to", type=int, default=0, help="redirect: a role of the party's original account.")
    resolve.add_argument("--linked", type=int, default=0, help="void-auction: the bid the lot references.")
    resolve.add_argument("--linked-version", type=int, default=0, help="void-auction, seller-credit-restore: printed by show.")
    resolve.add_argument("--execute", action="store_true")

    parser, actions = command("formationfix", formationfix, "Look at and abort global formations that stay UNKNOWN for good.")
    _rpc(parser, "MMORPG_MATCH_MANUAL_RESOLUTION_SECRET")
    listing = actions.add_parser("list")
    listing.add_argument("--after-battle", type=int, default=0)
    listing.add_argument("--limit", type=int, default=50)
    actions.add_parser("show").add_argument("--battle", type=int, required=True)
    abort = actions.add_parser("abort", help="Plans only; --execute writes.")
    abort.add_argument("--battle", type=int, required=True)
    abort.add_argument("--expect-digest", required=True, help="Digest printed by show.")
    abort.add_argument("--expect-target", required=True, help="Environment name written on the ticket, not copied from show.")
    _judgment(abort, "--battle")
    abort.add_argument("--execute", action="store_true")

    parser, actions = command("mailadmin", mailadmin, "Send personal or system mail as caller admin; import and seal campaigns.")
    _rpc(parser, "MAIL_PRODUCER_SECRET_ADMIN")
    for name in _MAIL_METHODS:
        mail = actions.add_parser(name, allow_abbrev=False)
        mail.add_argument("--file", type=Path, default=None, help="Request as proto JSON; required for import and seal.")
        if name in ("import", "seal"):
            continue
        mail.add_argument("--to", type=int, default=0)
        mail.add_argument("--title", default="")
        mail.add_argument("--body", default="")
        mail.add_argument("--request-id", type=int, default=0, help="A retry must reuse the one from the first attempt.")
        mail.add_argument("--expire-ms", type=int, default=0, help="A retry must reuse the one from the first attempt.")
        mail.add_argument("--expire-days", type=int, default=7, choices=range(1, 366), metavar="1..365")
        mail.add_argument("--currency", action="append", default=[], help="<type>:<amount>, repeatable.")
        mail.add_argument("--item", action="append", default=[], help="<config_id>:<count>, repeatable.")

    parser, actions = command("assetopfix", assetopfix, "Finalize stuck guild or trade asset ops from the committed ledger.")
    parser.add_argument("--service", choices=("guild", "trade"), required=True)
    parser.add_argument("--dsn-env", default="ASSETOPFIX_DSN", help="Environment variable with the DSN of that service's database.")
    parser.add_argument("--data-service", required=True, help="data_service gRPC address; it holds the evidence.")
    listing = actions.add_parser("list")
    listing.add_argument("--min-age-min", type=int, default=60)
    listing.add_argument("--limit", type=int, default=50, choices=range(1, 501), metavar="1..500")
    resolve = actions.add_parser("resolve")
    resolve.add_argument("--op", type=int, required=True)
    resolve.add_argument("--as", dest="outcome", choices=tuple(OUTCOMES), required=True)
    _judgment(resolve, "--op")
    resolve.add_argument("--txlog-checked", action="store_true", help="The checklist printed without this flag is done.")
    resolve.add_argument("--force", action="store_true", help="Skip only the 'keeps ending UNKNOWN' condition.")


async def run(args) -> int:
    args.protocol = Protocol()
    try:
        return await args.handler(args)
    except Stop as stop:
        print(stop, file=sys.stderr)
        return stop.code
    except Exception as error:
        logger.exception("%s failed", args.command)
        print(f"{args.command} failed: {error!r}", file=sys.stderr)
        return EXIT_ERROR
