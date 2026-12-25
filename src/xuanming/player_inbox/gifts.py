"""好友赠礼在收件箱里的账：到账台账、欠送礼方的退款、付款被渠道撤销之后的收回（对齐 Go gift_ledger.go、gift_refund.go）。

退款与收回都是先在事务里记一行，再由领导者的循环投到对方收件箱：对方按礼单号判重，投递结局不明就退避重投，
条件更新都带上读到的签发时刻，重复处理同一行不会多退、多收。
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass, fields

from google.protobuf.message import DecodeError, Message

from . import metrics
from .errors import (
    ERR_DISABLED,
    ERR_FULL,
    ERR_IDEMPOTENCY_CONFLICT,
    ERR_INVALID_PARAMETER,
    ERR_ISSUED_OUT_OF_WINDOW,
    ERR_ITEM_STATE_CONFLICT,
    ERR_PAYLOAD_INVALID,
    ERR_ROLE_REMOVED,
    OriginalRoleError,
    StoreUnavailableError,
)
from .model import (
    INT64_MAX,
    ISSUED_AT_MAX_PAST_MS,
    ItemRow,
    MAX_OPERATOR_BYTES,
    MAX_REASON_BYTES,
    MSG_COSMETIC_GIFT_CREDIT,
    MSG_COSMETIC_GIFT_REFUND,
    MSG_COSMETIC_GIFT_REVOKE,
    PRODUCER_INBOX_GIFT_REFUND,
    PRODUCER_INBOX_GIFT_REVOKE,
    PRODUCER_SCENE,
    STATE_APPLIED,
    STATE_PENDING,
    STATE_REJECTED,
    STATE_VOIDED,
    EnqueueParams,
    row_shard,
    validate_text,
)

logger = logging.getLogger(__name__)

# 退款原因进退款载荷与内容摘要，已用过的取值不改；场景的退款信按第一个区分措辞。
REASON_ALREADY_OWNED = "recipient_already_owned"
REASON_GRANT_REJECTED = "recipient_grant_rejected"
REASON_RECIPIENT_REMOVED = "recipient_removed"
_TIP_ALREADY_OWNED = 33022

REVOKE_NONE, REVOKE_REQUESTED, REVOKE_ISSUED, REVOKE_NOT_NEEDED, REVOKE_MANUAL = range(5)
_REVOKE_MAX_SELECTED = 200
_REVOKE_PLAN_DOMAIN = b"player_inbox.gift_revoke_plan.v1"

RELAY_PER_SHARD_LIMIT = 100
_BACKOFF_BASE_MS = 2_000
_BACKOFF_CAP_MS = 300_000
ROLE_REMOVED = "role_removed"


@dataclass(frozen=True, slots=True)
class GiftRefundRow:
    """欠送礼方的一笔退款；投进他的收件箱就删。"""

    shard: int
    sender_player_id: int
    gift_id: int
    recipient_player_id: int
    refund_diamond: int
    reason: str
    issued_at_ms: int
    next_attempt_ms: int
    attempts: int
    created_ms: int


@dataclass(frozen=True, slots=True)
class GiftLedgerRow:
    """一张付费礼单，长期保留；``revoke_*`` 只在付款被渠道撤销、发起收回之后才有值。"""

    shard: int
    sender_player_id: int
    gift_id: int
    recipient_player_id: int
    target_kind: int
    target_id_u32: int
    target_id_str: str
    paid_diamond: int
    credit_issued_at_ms: int
    credited_ms: int
    revoke_state: int = REVOKE_NONE
    revoke_request_id: int = 0
    revoke_reason: str = ""
    revoke_operator: str = ""
    revoke_approver: str = ""
    revoke_peer_addr: str = ""
    revoke_requested_ms: int = 0
    revoke_issued_at_ms: int = 0
    revoke_due_ms: int = 0
    revoke_attempts: int = 0
    revoke_settled_ms: int = 0


_REFUND = "`player_inbox_gift_refund`"
_LEDGER = "`player_inbox_gift_ledger`"
_REFUND_COLUMNS = ",".join(f"`{item.name}`" for item in fields(GiftRefundRow))
_LEDGER_COLUMNS = ",".join(f"`{item.name}`" for item in fields(GiftLedgerRow))
_PK = "`shard`=%s AND `sender_player_id`=%s AND `gift_id`=%s"


def _values(row) -> tuple:
    return tuple(getattr(row, item.name) for item in fields(row))


def _insert(table: str, columns: str) -> str:
    return f"INSERT IGNORE INTO {table} ({columns}) VALUES ({','.join(['%s'] * (columns.count(',') + 1))})"


def refund_reason(state: int, outcome_reason: int) -> str:
    if state == STATE_REJECTED and outcome_reason == _TIP_ALREADY_OWNED:
        return REASON_ALREADY_OWNED
    return REASON_GRANT_REJECTED


def relay_backoff_ms(attempts: int) -> int:
    return min(_BACKOFF_BASE_MS << min(attempts, 8), _BACKOFF_CAP_MS)


def revoke_plan(sender: int, gift_ids: list[int]) -> tuple[list[int], str]:
    """(升序的礼单号, 计划摘要)。发起时摘要要与演练那次一致：两次之间多出或少掉礼单都会被拒。"""
    planned = sorted(gift_ids)
    digest = hashlib.sha256(_REVOKE_PLAN_DOMAIN)
    for number in (sender, *planned):
        digest.update(number.to_bytes(8, "big"))
    return planned, digest.hexdigest()


def _decide_relay(code: int, created: bool, issued_at_ms: int, now_ms: int) -> tuple[str, str]:
    """入箱结果 -> (怎么收尾, 结果)。done = 有了终局；reissue = 换新的签发时刻再投；alarm = 重投但要人看；retry = 退避重投。"""
    if code == 0:
        return "done", "delivered" if created else "duplicate"
    if code == ERR_ROLE_REMOVED:
        return "done", ROLE_REMOVED
    if code == ERR_IDEMPOTENCY_CONFLICT:
        return "done", "conflict"
    if code == ERR_FULL:
        return "retry", "full"
    if code == ERR_ISSUED_OUT_OF_WINDOW and issued_at_ms < now_ms - ISSUED_AT_MAX_PAST_MS:
        return "reissue", "reissued"
    logger.error("player_inbox gift relay refused code=%d; it stays and is retried", code)
    return "alarm", "rejected"


class InboxGifts:
    """混入 ``SqlInboxStore``：借用它的 ``driver``、``enqueue`` 与时钟。"""

    # -- 到账 -----------------------------------------------------------------------------------------

    async def enqueue_cosmetic_gift_credit(self, req: Message) -> Message:
        """场景投来的到账：新建条目的同一事务里写台账，日后按送礼方找礼单靠它。"""
        resp = self.protocol.message(
            "player_inbox.CosmeticGiftCreditInboxResponse", recipient_player_id=req.recipient_player_id)
        try:
            credit = self.protocol.parse("player_inbox.CosmeticGiftCreditPayload", req.credit_payload)
        except DecodeError:
            credit = None
        if credit is None or not credit.gift_id:
            resp.error_message.id = ERR_PAYLOAD_INVALID
            return resp
        resp.gift_id = credit.gift_id

        async def record_ledger(tx, item: ItemRow) -> None:
            if not credit.paid_diamond:
                return
            row = GiftLedgerRow(
                row_shard(credit.sender_player_id), credit.sender_player_id, credit.gift_id, item.player_id,
                credit.target_kind, credit.target_id_u32, credit.target_id_str, credit.paid_diamond,
                item.issued_at_ms, item.created_ms,
            )
            if not await tx.execute(_insert(_LEDGER, _LEDGER_COLUMNS), _values(row)):
                logger.error("player_inbox gift ledger already holds this gift id sender=%d gift=%d recipient=%d; "
                             "kept the first row", row.sender_player_id, row.gift_id, row.recipient_player_id)

        res = await self.enqueue(EnqueueParams(
            player_id=int(req.recipient_player_id), msg_type=MSG_COSMETIC_GIFT_CREDIT, producer_kind=PRODUCER_SCENE,
            request_id=int(credit.gift_id), issued_at_ms=int(req.issued_at_ms), payload=bytes(req.credit_payload),
            operator="scene",
        ), in_tx=record_ledger)
        resp.seq, resp.created, resp.state = res.seq, res.created, res.state
        if res.code:
            resp.error_message.id = res.code
        return resp

    async def _record_refund_owed(self, tx, item: ItemRow, reason: str, now_ms: int) -> None:
        """到账落不到受赠方身上：在终结它的同一事务里记下欠送礼方的灵石。解不出载荷就让整个事务回滚。"""
        if item.msg_type != MSG_COSMETIC_GIFT_CREDIT:
            return
        try:
            credit = self.protocol.parse("player_inbox.CosmeticGiftCreditPayload", item.payload)
        except DecodeError as exc:
            raise StoreUnavailableError(f"undecodable gift credit player={item.player_id} seq={item.seq}") from exc
        if not credit.paid_diamond:
            return
        if not credit.sender_player_id or not credit.gift_id or credit.paid_diamond > INT64_MAX:
            raise StoreUnavailableError(f"gift credit player={item.player_id} seq={item.seq} has no valid sender, gift or amount")
        row = GiftRefundRow(
            row_shard(credit.sender_player_id), credit.sender_player_id, credit.gift_id, item.player_id,
            credit.paid_diamond, reason, now_ms, now_ms, 0, now_ms,
        )
        if not await tx.execute(_insert(_REFUND, _REFUND_COLUMNS), _values(row)):
            logger.error("player_inbox gift refund already recorded sender=%d gift=%d recipient=%d; kept the first record",
                         row.sender_player_id, row.gift_id, row.recipient_player_id)

    # -- 投递循环 -------------------------------------------------------------------------------------

    async def _relay(self, params: EnqueueParams) -> tuple[str, str]:
        try:
            res = await self.enqueue(params)
        except OriginalRoleError:
            return "retry", "role_unverified"  # 冻结（过户、注销准备在途）或归属核不过
        except Exception:
            logger.error("player_inbox gift relay failed player=%d gift=%d", params.player_id, params.request_id, exc_info=True)
            return "retry", "error"
        return _decide_relay(res.code, res.created, params.issued_at_ms, self._now_ms())

    async def relay_gift_refunds(self, shard: int) -> None:
        for raw in await self.driver.query(
            f"SELECT {_REFUND_COLUMNS} FROM {_REFUND} WHERE `shard`=%s AND `next_attempt_ms`<=%s "
            "ORDER BY `next_attempt_ms` LIMIT %s", (shard, self._now_ms(), RELAY_PER_SHARD_LIMIT),
        ):
            row = GiftRefundRow(*raw)
            payload = self.protocol.message(
                "player_inbox.CosmeticGiftRefundPayload", gift_id=row.gift_id, recipient_player_id=row.recipient_player_id,
                refund_diamond=row.refund_diamond, reason=row.reason)
            action, result = await self._relay(EnqueueParams(
                player_id=row.sender_player_id, msg_type=MSG_COSMETIC_GIFT_REFUND, producer_kind=PRODUCER_INBOX_GIFT_REFUND,
                request_id=row.gift_id, issued_at_ms=row.issued_at_ms, payload=payload.SerializeToString(deterministic=True),
                operator="player_inbox",
            ))
            now_ms, where = self._now_ms(), f"WHERE {_PK} AND `issued_at_ms`=%s"
            key = (row.shard, row.sender_player_id, row.gift_id, row.issued_at_ms)
            if action == "done":
                await self.driver.execute(f"DELETE FROM {_REFUND} {where}", key)
            elif action == "reissue":
                await self.driver.execute(
                    f"UPDATE {_REFUND} SET `issued_at_ms`=%s,`next_attempt_ms`=%s,`attempts`=0 {where}", (now_ms, now_ms, *key))
            else:
                await self.driver.execute(
                    f"UPDATE {_REFUND} SET `next_attempt_ms`=%s,`attempts`=`attempts`+1 {where} AND `next_attempt_ms`=%s",
                    (now_ms + relay_backoff_ms(row.attempts), *key, row.next_attempt_ms))
            result = "sender_removed" if result == ROLE_REMOVED else result
            metrics.GIFT_REFUND_RELAY.inc(result=result)
            # 冲突 = 同一礼单号下他的收件箱已有另一份退款：缺陷，行已删，两份记录都要人看。
            logger.log(logging.ERROR if action == "alarm" or result == "conflict" else logging.INFO,
                       "player_inbox gift refund relay sender=%d gift=%d recipient=%d refund_diamond=%d reason=%s "
                       "result=%s attempts=%d", row.sender_player_id, row.gift_id, row.recipient_player_id,
                       row.refund_diamond, row.reason, result, row.attempts)

    async def relay_gift_revokes(self, shard: int) -> None:
        for raw in await self.driver.query(
            f"SELECT {_LEDGER_COLUMNS} FROM {_LEDGER} WHERE `shard`=%s AND `revoke_due_ms` BETWEEN 1 AND %s "
            "ORDER BY `revoke_due_ms` LIMIT %s", (shard, self._now_ms(), RELAY_PER_SHARD_LIMIT),
        ):
            row = GiftLedgerRow(*raw)
            action, result, state = await self._relay_revoke(row)
            now_ms = self._now_ms()
            where = f"WHERE {_PK} AND `revoke_state`=%s AND `revoke_request_id`=%s AND `revoke_issued_at_ms`=%s"
            key = (row.shard, row.sender_player_id, row.gift_id, REVOKE_REQUESTED, row.revoke_request_id, row.revoke_issued_at_ms)
            if action == "done":
                await self.driver.execute(
                    f"UPDATE {_LEDGER} SET `revoke_state`=%s,`revoke_due_ms`=0,`revoke_settled_ms`=%s {where}",
                    (state, now_ms, *key))
            elif action == "reissue":
                await self.driver.execute(
                    f"UPDATE {_LEDGER} SET `revoke_issued_at_ms`=%s,`revoke_due_ms`=%s,`revoke_attempts`=0 {where}",
                    (now_ms, now_ms, *key))
            else:
                await self.driver.execute(
                    f"UPDATE {_LEDGER} SET `revoke_due_ms`=%s,`revoke_attempts`=`revoke_attempts`+1 {where} AND `revoke_due_ms`=%s",
                    (now_ms + relay_backoff_ms(row.revoke_attempts), *key, row.revoke_due_ms))
            result = "recipient_removed" if result == ROLE_REMOVED else result
            metrics.GIFT_REVOKE_RELAY.inc(result=result)
            # 转人工的打 ERROR；到账还没执行（受赠方没上线）会等很久，只记第一次。
            level = logging.ERROR if action == "alarm" or state == REVOKE_MANUAL else logging.INFO
            if result != "waiting_credit" or not row.revoke_attempts:
                logger.log(level, "player_inbox gift revoke relay sender=%d gift=%d recipient=%d request_id=%d result=%s attempts=%d",
                           row.sender_player_id, row.gift_id, row.recipient_player_id, row.revoke_request_id, result,
                           row.revoke_attempts)

    async def _relay_revoke(self, row: GiftLedgerRow) -> tuple[str, str, int]:
        """(怎么收尾, 结果, 落到哪个状态)。礼物真到了受赠方手里才投收回。"""
        credit = await self._gift_item(row, PRODUCER_SCENE)
        if credit is None or credit.msg_type != MSG_COSMETIC_GIFT_CREDIT:
            return "done", "credit_missing", REVOKE_MANUAL
        if credit.state == STATE_PENDING:
            return "retry", "waiting_credit", REVOKE_REQUESTED
        if credit.state in (STATE_REJECTED, STATE_VOIDED):
            return "done", "not_needed", REVOKE_NOT_NEEDED
        if credit.state != STATE_APPLIED:
            return "done", "credit_unknown", REVOKE_MANUAL
        payload = self.protocol.message(
            "player_inbox.CosmeticGiftRevokePayload", gift_id=row.gift_id, sender_player_id=row.sender_player_id,
            target_kind=row.target_kind, target_id_u32=row.target_id_u32, target_id_str=row.target_id_str,
            reason="payment_reversed")
        action, result = await self._relay(EnqueueParams(
            player_id=row.recipient_player_id, msg_type=MSG_COSMETIC_GIFT_REVOKE, producer_kind=PRODUCER_INBOX_GIFT_REVOKE,
            request_id=row.gift_id, issued_at_ms=row.revoke_issued_at_ms,
            payload=payload.SerializeToString(deterministic=True), operator=row.revoke_operator, note=row.revoke_reason,
        ))
        return action, result, {ROLE_REMOVED: REVOKE_NOT_NEEDED, "conflict": REVOKE_MANUAL}.get(result, REVOKE_ISSUED)

    async def _gift_item(self, row: GiftLedgerRow, producer_kind: int) -> ItemRow | None:
        recipient = row.recipient_player_id
        return await self.driver.read_item_by_request_direct(row_shard(recipient), recipient, producer_kind, row.gift_id)

    # -- 发起收回 -------------------------------------------------------------------------------------

    async def revoke_cosmetic_gifts(self, req: Message, *, peer_addr: str) -> Message:
        """付款被渠道撤销后收回送出的礼物。先演练拿计划摘要，再带摘要与批准号发起；同一批准号重放不多收。"""
        resp = self.protocol.message("player_inbox.RevokeCosmeticGiftsResponse")

        def reject(code: int) -> Message:
            resp.error_message.id = code
            return resp

        sender = int(req.sender_player_id)
        if (not sender or req.issued_until_ms and req.issued_until_ms < req.issued_since_ms
                or len(req.gift_ids) > _REVOKE_MAX_SELECTED or 0 in req.gift_ids):
            return reject(ERR_INVALID_PARAMETER)
        read = f"SELECT {_LEDGER_COLUMNS} FROM {_LEDGER} WHERE `shard`=%s AND `sender_player_id`=%s ORDER BY `gift_id`"
        key = (row_shard(sender), sender)

        def select(rows) -> list[GiftLedgerRow]:
            return [
                row for row in rows
                if row.credit_issued_at_ms >= req.issued_since_ms
                and (not req.issued_until_ms or row.credit_issued_at_ms <= req.issued_until_ms)
                and (not req.gift_ids or row.gift_id in req.gift_ids)
            ]

        def untouched(rows) -> list[int]:
            return [row.gift_id for row in rows if row.revoke_state == REVOKE_NONE]

        if req.dry_run:
            selected = select(GiftLedgerRow(*raw) for raw in await self.driver.query(read, key))
            if len(selected) > _REVOKE_MAX_SELECTED:
                return reject(ERR_INVALID_PARAMETER)
            for row in selected:
                resp.gifts.append(await self._gift_view(row))
            planned, resp.plan_digest = revoke_plan(sender, untouched(selected))
            resp.planned_gift_ids.extend(planned)
            return resp

        if not req.request_id or not req.expected_plan_digest:
            return reject(ERR_INVALID_PARAMETER)
        for text, limit in ((req.operator, MAX_OPERATOR_BYTES), (req.reason, MAX_REASON_BYTES)):
            if code := validate_text(text, limit, required=True):
                return reject(code)
        if MSG_COSMETIC_GIFT_REVOKE not in self.allowed_types:
            return reject(ERR_DISABLED)

        async def work(tx) -> tuple[int, list[int], str, int]:
            rows = [GiftLedgerRow(*raw) for raw in await tx.query(read + " FOR UPDATE", key)]
            requested = [row.gift_id for row in rows if row.revoke_request_id == req.request_id]
            selected = [] if requested else select(rows)
            if len(selected) > _REVOKE_MAX_SELECTED:
                return ERR_INVALID_PARAMETER, [], "", 0
            planned, digest = revoke_plan(sender, requested or untouched(selected))
            if digest != req.expected_plan_digest:
                return ERR_ITEM_STATE_CONFLICT, planned, digest, 0
            if requested:
                return 0, planned, digest, 0  # 这个批准号早就发起过这份计划
            if not planned:
                return ERR_INVALID_PARAMETER, planned, digest, 0
            now_ms = self._now_ms()
            for gift_id in planned:
                updated = await tx.execute(
                    f"UPDATE {_LEDGER} SET `revoke_state`=%s,`revoke_request_id`=%s,`revoke_reason`=%s,`revoke_operator`=%s,"
                    "`revoke_approver`=%s,`revoke_peer_addr`=%s,`revoke_requested_ms`=%s,`revoke_issued_at_ms`=%s,"
                    f"`revoke_due_ms`=%s,`revoke_attempts`=0,`revoke_settled_ms`=0 WHERE {_PK} AND `revoke_state`=%s",
                    (REVOKE_REQUESTED, req.request_id, req.reason, req.operator, req.approval.approver, peer_addr,
                     now_ms, now_ms, now_ms, *key, gift_id, REVOKE_NONE))
                if updated != 1:
                    raise StoreUnavailableError(f"request gift revoke affected {updated} rows, want 1")
            return 0, planned, digest, len(planned)

        code, planned, resp.plan_digest, resp.newly_requested = await self.driver.run_tx(work)
        resp.planned_gift_ids.extend(planned)
        if code:
            return reject(code)
        logger.info("player_inbox gift revoke requested sender=%d request_id=%d planned=%d newly_requested=%d operator=%r "
                    "approver=%r peer=%s", sender, req.request_id, len(planned), resp.newly_requested, req.operator,
                    req.approval.approver, peer_addr)
        return resp

    async def _gift_view(self, row: GiftLedgerRow) -> Message:
        credit = await self._gift_item(row, PRODUCER_SCENE)
        revoke = await self._gift_item(row, PRODUCER_INBOX_GIFT_REVOKE) if row.revoke_state == REVOKE_ISSUED else None
        return self.protocol.message(
            "player_inbox.PlayerInboxCosmeticGiftView", gift_id=row.gift_id, recipient_player_id=row.recipient_player_id,
            target_kind=row.target_kind, target_id_u32=row.target_id_u32, target_id_str=row.target_id_str,
            paid_diamond=row.paid_diamond, credit_issued_at_ms=row.credit_issued_at_ms, credited_ms=row.credited_ms,
            credit_state=credit.state if credit else 0, revoke_state=row.revoke_state,
            revoke_request_id=row.revoke_request_id, revoke_requested_ms=row.revoke_requested_ms,
            revoke_item_state=revoke.state if revoke else 0, revoke_operator=row.revoke_operator,
            revoke_reason=row.revoke_reason,
        )
