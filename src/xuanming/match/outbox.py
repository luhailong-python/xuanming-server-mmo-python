"""终局发件箱投递器（OutcomeOutboxWorker）：

1. match_battle_completion 里已提交 COMPLETE 的 BattleResultEvent 原件：先按玩法落账（``apply_result``），
   配了 Kafka 的再发到 ``match-results``，都成功才算发布；
2. 将 match_battle_settlement_source 中的个人结算原件投递至 PlayerInbox：
   - 首投（inbox_seq == 0）调用 ``/player_inbox.PlayerInbox/EnqueueBattleSettlement``；
   - 等待确认（inbox_seq > 0）调用 ``/player_inbox.PlayerInbox/LookupBattleSettlement``；
   - 以调用方 ``"match"`` 签名，严格校验 ``"inbox"`` 回包签名、``request_digest`` 与 ``content_sha256``；
   - 仅当回执确认 ``PLAYER_INBOX_ITEM_APPLIED (2)`` 后，才标记 ``dispatch_state = 2``，并在同一事务释放玩家匹配票据；
   - 角色已注销、这一局他本人的结算永远不会执行时标记 ``dispatch_state = 3`` 销账，不碰票；
   - 销账的同时清掉原件，只留摘要；
3. 开局入口判占用之前调 ``release_finished_tickets``，把已经入账的上一局当场放掉，不用等后台那一轮；
   冻结过户之前调 ``confirm_settlements``，理由相同。
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass

from google.protobuf.message import Message

from ..grpc_runtime import service_digest, sign_service_call, verify_service_call
from ..player_inbox.errors import ERR_ROLE_REMOVED
from ..protocol import Protocol
from .model import (
    INBOX_ITEM_STATE_APPLIED,
    INBOX_ITEM_STATE_PENDING,
    INBOX_ITEM_STATE_VOIDED,
    INBOX_MSG_BATTLE_SETTLEMENT,
    SETTLEMENT_DISPATCH_APPLIED,
    SETTLEMENT_DISPATCH_PENDING,
    SETTLEMENT_DISPATCH_VOIDED,
    inbox_content_sha256,
    pending_settlement_delay_ms,
)
from .metrics import OUTBOX_OLDEST
from .store import MatchStore, SettlementOutboxRow

logger = logging.getLogger(__name__)

ENQUEUE_BATTLE_SETTLEMENT_PATH = "/player_inbox.PlayerInbox/EnqueueBattleSettlement"
LOOKUP_BATTLE_SETTLEMENT_PATH = "/player_inbox.PlayerInbox/LookupBattleSettlement"
OUTBOX_LEASE_MS = 30_000
OUTBOX_CALL_TIMEOUT_SEC = 2.0
FINISHED_TICKET_BUDGET_SEC = 0.5
BACKLOG_REPORT_SEC = 60.0


@dataclass(frozen=True, slots=True)
class OutboxRoundStats:
    """单轮发件箱投递统计。"""

    results_published: int = 0
    settlements_pending: int = 0
    settlements_applied: int = 0
    settlements_voided: int = 0
    tickets_released: int = 0
    errors: int = 0


class OutcomeOutboxWorker:
    """驱动 match_battle_completion 与 match_battle_settlement_source 的可靠发件箱投递。"""

    def __init__(
        self,
        protocol: Protocol,
        store: MatchStore,
        *,
        inbox_call: Callable[[str, bytes], Awaitable[bytes]] | None,
        inbox_secret: bytes,
        publish_result: Callable[[int, bytes], Awaitable[None]] | None,
        apply_result: Callable[[Message], Awaitable[None]] | None = None,
        result_batch: int = 8,
        first_batch: int = 8,
        waiting_batch: int = 8,
        interval_sec: float = 0.5,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self._inbox_call = inbox_call
        self._inbox_secret = inbox_secret
        self._publish_result = publish_result
        # 整局战果按玩法落账，必须幂等；抛错这一行就不算发布完，下一轮再补。不接也不发 Kafka 的部署不动这些行
        self.apply_result = apply_result
        self._result_batch = result_batch
        self._first_batch = first_batch
        self._waiting_batch = waiting_batch
        self._interval_sec = interval_sec
        self._clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)

    async def run_once(self) -> OutboxRoundStats:
        stamp = await self.store.now_ms()
        lease = stamp + OUTBOX_LEASE_MS
        published = pending = applied = voided = released = errors = 0

        # 1. 整局 BattleResultEvent：先落账，再发到 match-results
        if self.apply_result is not None or self._publish_result is not None:
            for row in await self.store.due_outcome_results(stamp, self._result_batch):
                if not await self.store.claim_outcome_result(row.battle_id, row.next_retry_ms, lease):
                    continue
                if hashlib.sha256(row.raw_payload).digest() != row.payload_digest:
                    logger.error("match outbox result digest corrupt battle_id=%d", row.battle_id)
                    errors += 1
                    continue
                try:
                    if self.apply_result is not None:
                        await self.apply_result(
                            self.protocol.parse("contracts.kafka.BattleResultEvent", row.raw_payload)
                        )
                    if self._publish_result is not None:
                        await self._publish_result(row.battle_id, row.raw_payload)
                    await self.store.mark_outcome_result_published(row.battle_id, lease)
                    published += 1
                except Exception:
                    logger.warning("match outbox publish battle result failed battle_id=%d", row.battle_id, exc_info=True)
                    errors += 1

        # 2. 投递个人结算到 PlayerInbox，并仅在 APPLIED(2) 后释放匹配票
        if self._can_deliver_settlements:
            for row in await self.store.due_settlement_sources(stamp, self._first_batch, self._waiting_batch):
                try:
                    dispatch, ticket_released = await self._settle(row, stamp)
                except Exception:
                    logger.warning(
                        "match outbox deliver personal settlement failed battle_id=%d player_id=%d",
                        row.battle_id, row.player_id, exc_info=True,
                    )
                    errors += 1
                    continue
                applied += dispatch == SETTLEMENT_DISPATCH_APPLIED
                pending += dispatch == SETTLEMENT_DISPATCH_PENDING
                voided += dispatch == SETTLEMENT_DISPATCH_VOIDED
                released += ticket_released

        return OutboxRoundStats(
            results_published=published,
            settlements_pending=pending,
            settlements_applied=applied,
            settlements_voided=voided,
            tickets_released=released,
            errors=errors,
        )

    @property
    def _can_deliver_settlements(self) -> bool:
        return self._inbox_call is not None and len(self._inbox_secret) >= 32

    async def _settle(self, row: SettlementOutboxRow, stamp: int) -> tuple[int, bool]:
        """投递或查询一行个人结算并记下回执，返回 (这一行现在的投递状态, 有没有放票)；没抢到这一行返回 (0, False)。"""
        lease = stamp + OUTBOX_LEASE_MS
        if not await self.store.claim_settlement_source(row.battle_id, row.player_id, row.next_retry_ms, lease):
            return 0, False
        if hashlib.sha256(row.settlement_proto).digest() != row.payload_digest:
            raise ValueError("personal settlement digest corrupt")
        seq, state = await self._deliver_personal_settlement(row)
        if state == INBOX_ITEM_STATE_PENDING:
            dispatch, next_retry_ms = SETTLEMENT_DISPATCH_PENDING, stamp + pending_settlement_delay_ms(row.issued_at_ms, stamp)
        elif state == INBOX_ITEM_STATE_APPLIED:
            dispatch, next_retry_ms = SETTLEMENT_DISPATCH_APPLIED, 0
        else:  # 角色已注销：收据随删角作废，或收件箱从没收过这一局，都永远不会执行
            dispatch, next_retry_ms = SETTLEMENT_DISPATCH_VOIDED, 0
        released = await self.store.update_settlement_source(
            row.battle_id, row.player_id, lease,
            inbox_seq=seq, inbox_state=state, dispatch_state=dispatch, next_retry_ms=next_retry_ms,
        )
        return dispatch, released

    async def release_finished_tickets(self, player_ids: Iterable[int]) -> None:
        """这些人上一局的结算要是已经入账，当场放掉他们的票；还没入账的照旧占着。

        只是抢先做一步：放不成记一行日志，入口照样按没放判占用。整份名单共用一段时间，出错就不再试后面的人。
        """
        if not self._can_deliver_settlements:
            return
        try:
            async with asyncio.timeout(FINISHED_TICKET_BUDGET_SEC):
                stamp = await self.store.now_ms()
                for player_id in player_ids:
                    battle_id = await self.store.active_battle_id_of(player_id)
                    row = await self.store.get_settlement_source(battle_id, player_id) if battle_id else None
                    if row is not None and row.dispatch_state == SETTLEMENT_DISPATCH_PENDING:
                        await self._settle(row, stamp)
        except Exception:
            logger.warning("match finished ticket not released at entry; it stays held", exc_info=True)

    async def confirm_settlements(self, player_id: int) -> None:
        """他已入箱、还没销账的个人结算当场向收件箱问一遍，执行过的销账。限时，问不到只记日志：过户照旧被挡住。"""
        if not self._can_deliver_settlements:
            return
        try:
            async with asyncio.timeout(OUTBOX_CALL_TIMEOUT_SEC):
                stamp = await self.store.now_ms()
                for row in await self.store.waiting_settlements_of(player_id):
                    await self._settle(row, stamp)
        except Exception:
            logger.warning("match settlement confirmation failed player_id=%d", player_id, exc_info=True)

    async def _deliver_personal_settlement(self, row: SettlementOutboxRow) -> tuple[int, int]:
        """向 PlayerInbox 投递或查询个人结算原件，严格核验 inbox 签名回执与内容摘要，返回 (seq, 收件箱状态)。

        角色已注销、收件箱从没收过这一局时返回 (0, 0)；收过的行不可能得到这个答复。
        """
        req = self.protocol.message(
            "player_inbox.BattleSettlementInboxRequest",
            player_id=row.player_id,
            battle_id=row.battle_id,
            expected_owner_account=row.owner_account,
            expected_owner_revision=row.owner_revision,
            issued_at_ms=row.issued_at_ms,
            settlement_payload=row.settlement_proto,
        )
        req_digest = service_digest(req)
        path = ENQUEUE_BATTLE_SETTLEMENT_PATH if row.inbox_seq == 0 else LOOKUP_BATTLE_SETTLEMENT_PATH
        now = int(self._clock_ms())
        sign_service_call(path, req, "match", now, self._inbox_secret)
        async with asyncio.timeout(OUTBOX_CALL_TIMEOUT_SEC):
            raw_resp = await self._inbox_call(path, req.SerializeToString(deterministic=True))
        resp = self.protocol.parse("player_inbox.BattleSettlementInboxResponse", raw_resp)

        want_content = inbox_content_sha256(INBOX_MSG_BATTLE_SETTLEMENT, row.issued_at_ms, row.settlement_proto)
        code, seq, state = int(resp.error_message.id), int(resp.seq), int(resp.state)
        if code == ERR_ROLE_REMOVED:
            consistent = row.inbox_seq == 0 and seq == 0 and state == 0
        else:
            consistent = (
                code == 0 and seq != 0 and row.inbox_seq in (0, seq)
                and state in (INBOX_ITEM_STATE_PENDING, INBOX_ITEM_STATE_APPLIED, INBOX_ITEM_STATE_VOIDED)
            )
        if (
            not consistent
            or not verify_service_call(path + "/reply", resp, "inbox", int(self._clock_ms()), self._inbox_secret)
            or resp.request_digest != req_digest
            or int(resp.player_id) != row.player_id
            or int(resp.battle_id) != row.battle_id
            or bytes(resp.content_sha256) != want_content
        ):
            raise ValueError(
                f"invalid inbox receipt battle_id={row.battle_id} player_id={row.player_id} "
                f"seq={seq} state={state} err={code}"
            )
        return seq, state

    async def report_backlog(self) -> None:
        """还没进收件箱的个人结算里最老的一行等了多久。"""
        oldest = await self.store.oldest_undelivered_settlement_ms()
        age_ms = await self.store.now_ms() - oldest if oldest else 0
        OUTBOX_OLDEST.set(max(0, age_ms) / 1000, kind="first")

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        report_at = 0.0
        while not stop_event.is_set():
            try:
                await self.run_once()
                if time.monotonic() >= report_at:
                    report_at = time.monotonic() + BACKLOG_REPORT_SEC
                    await self.report_backlog()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.error("match outcome outbox round failed", exc_info=True)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self._interval_sec)
            except TimeoutError:
                pass
