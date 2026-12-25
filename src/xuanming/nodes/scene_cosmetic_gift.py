"""好友赠礼的 Scene 一侧（对齐 C++ player_appearance.cpp 的赠礼部分与 cosmetic_gift_remote.cpp）。

送礼分三步，前一步落了盘才走下一步：
1. 本地预检通过后问好友服（互为好友满 7 天、双方都没拉黑），先回 pending，什么都不扣；
2. 答复回来重做预检，扣真实灵石、写待投递记录、记请求账本，同一次存盘，结果另推；
3. 只从已落盘的存档里取记录投给受赠方的收件箱，按签名回执落结局：收下就删记录，确定收不了就退回灵石，
   说不清的一律原样重投，不退款。

受赠方到账、送礼方退款、渠道撤销付款后的收回由收件箱赠礼域投来（``apply_*``）：只改传入的存档，由收件箱连同游标一次提交。
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from enum import Enum, auto

from ..data import client_request
from ..data.asset_inventory import FEATURE_UNAVAILABLE, INSUFFICIENT, INT64_MAX, INVALID, UNAVAILABLE, balance, clone
from ..grpc_runtime import service_digest, sign_service_call, verify_service_call
from ..localization import encode, encode_table
from .scene_afk_pass import utc8_monday_05_week_start_ms
from .scene_appearance import (
    APPEARANCE_INVALID,
    APPEARANCE_UNAVAILABLE,
    COSMETIC_GIFT_CURRENCY_NOT_ENOUGH,
    COSMETIC_GIFT_INVALID_TARGET,
    COSMETIC_GIFT_NOT_FRIEND_7_DAYS,
    COSMETIC_GIFT_PRICE_CHANGED,
    COSMETIC_GIFT_SERVICE_UNAVAILABLE,
    COSMETIC_GIFT_TARGET_ALREADY_OWNED,
    COSMETIC_GIFT_WEEKLY_LIMIT,
    COSMETIC_GIFT_WEEKLY_LIMIT_REACHED,
    CURRENCY_DIAMOND,
    _cosmetic_bit_index,
    clear_packed_bit,
    is_owned_appearance,
    is_trial_active,
    set_packed_bit,
    test_packed_bit,
)
from .scene_mail_outbox import SOURCE_GIFT_RECEIVED, SOURCE_GIFT_REFUNDED, SOURCE_GIFT_REVOKED, SceneMailOutbox

logger = logging.getLogger(__name__)

_SERVICE = "SceneAppearanceClientPlayer"
_NOTIFY_SEND_RESULT = "SceneAppearanceClientPlayerNotifyCosmeticGiftSendResult"
_SOCIAL_PATH = "/friendpb.ClientPlayerFriend/BatchCheckSocialRelations"
_CREDIT_PATH = "/player_inbox.PlayerInbox/EnqueueCosmeticGiftCredit"
_SEND_COSMETIC_GIFT_KIND = 35
TX_COSMETIC_GIFT_SEND = 56
TX_COSMETIC_GIFT_REFUND = 57
APPLIED, REJECTED = 1, 2
_RATE_LIMIT_EXCEEDED = 1008
_PAYLOAD_INVALID = 29003

MIN_FRIEND_DURATION_MS = 7 * 86_400_000
# 已扣灵石、还没有结局的赠礼至多这么多笔；满了先不收新单，收件箱不通时不越扣越多。
MAX_PENDING_DELIVERIES = 5
# 好友校验发出这么久还没回来就当它丢了，放行下一次送礼。
SOCIAL_CHECK_STALE_S = 30
# 收件箱说「签发过期」时，本节点的钟也要过了 7 天签发窗再加 1 小时才采信并退款：
# 收件箱各副本的钟有偏差，同一张单可能已被钟慢的副本收下。
ISSUE_EXPIRY_MIN_AGE_MS = (7 * 24 + 1) * 3_600_000
_MAX_RETRY_DELAY_S = 60

# 只有海外 iOS、海外 Android、Steam PC 能送礼；国内小游戏与没声明渠道的一律不开。
_OPEN_CLIENT_CHANNELS = frozenset({3, 4, 5})

_CHARACTER, _PET, _SKILL_VFX, _TRAVEL_PASS, _SHOWCASE = 1, 2, 3, 4, 5
_TABLES = {
    _CHARACTER: "CharacterAppearance", _PET: "PetCosmetic", _SKILL_VFX: "SkillVfxCosmetic",
    _TRAVEL_PASS: "TravelPassSeason", _SHOWCASE: "CosmeticShowcase",
}
_KEY_COLUMNS = {_PET: "cosmetic_key", _SKILL_VFX: "vfx_key", _SHOWCASE: "cosmetic_key"}
_OWNED_BITS = {
    _CHARACTER: "appearance_owned_bits", _PET: "pet_cosmetic_owned_bits",
    _SKILL_VFX: "skill_vfx_owned_bits", _SHOWCASE: "showcase_cosmetic_owned_bits",
}


class GiftOutcome(Enum):
    ACCEPTED = auto()
    TARGET_GONE = auto()  # 受赠角色已删除，这张单没收过也不会再收
    ISSUE_EXPIRED = auto()
    UNKNOWN = auto()  # 对方可能已经收下


# 收件箱回执里的提示码；表外的码不该出现，按说不清处理并告警。
_CREDIT_TIPS = {
    0: GiftOutcome.ACCEPTED,
    29015: GiftOutcome.TARGET_GONE,
    29006: GiftOutcome.ISSUE_EXPIRED,
    29007: GiftOutcome.UNKNOWN,  # 收件箱满
}


class CosmeticGiftRemote:
    """赠礼的两次远程调用；``friend_call`` / ``inbox_call`` 都是 ``call(path, body) -> bytes``。"""

    def __init__(self, protocol, friend_call, inbox_call, secret: bytes) -> None:
        self.protocol, self.friend_call, self.inbox_call, self.secret = protocol, friend_call, inbox_call, secret

    async def friends_for_7_days(self, sender_id: int, target_id: int) -> bool | None:
        """互为好友满 7 天且双方都没拉黑；None = 好友服没给出答案。"""
        request = self.protocol.message(
            "friendpb.BatchCheckSocialRelationsRequest", side_a_player_ids=[sender_id], side_b_player_ids=[target_id],
            min_friend_duration_ms=MIN_FRIEND_DURATION_MS,
        )
        try:
            reply = self.protocol.parse(
                "friendpb.BatchCheckSocialRelationsResponse",
                await self.friend_call(_SOCIAL_PATH, request.SerializeToString()),
            )
        except Exception:
            logger.warning("metric=cosmetic_gift_social_check_unavailable sender_id=%s", sender_id, exc_info=True)
            return None
        if reply.error_message.id:
            logger.warning("metric=cosmetic_gift_social_check_unavailable sender_id=%s tip=%s",
                           sender_id, reply.error_message.id)
            return None
        return reply.all_are_friends and not reply.has_any_block

    async def credit(self, target_player_id: int, payload, issued_at_ms: int) -> GiftOutcome:
        request = self.protocol.message(
            "player_inbox.CosmeticGiftCreditInboxRequest", recipient_player_id=target_player_id,
            issued_at_ms=issued_at_ms, credit_payload=payload.SerializeToString(deterministic=True),
        )
        try:
            sign_service_call(_CREDIT_PATH, request, "scene", time.time_ns() // 1_000_000, self.secret)
            reply = self.protocol.parse(
                "player_inbox.CosmeticGiftCreditInboxResponse",
                await self.inbox_call(_CREDIT_PATH, request.SerializeToString(deterministic=True)),
            )
        except Exception:
            logger.warning("gift credit outcome unknown: call failed gift_id=%s", payload.gift_id, exc_info=True)
            return GiftOutcome.UNKNOWN
        tip = reply.error_message.id
        # 伪造的「角色已删除」「签发过期」会让送礼方拿回灵石，回执核不过一律当说不清。
        genuine = reply.request_digest == service_digest(request) and verify_service_call(
            _CREDIT_PATH + "/reply", reply, "inbox", time.time_ns() // 1_000_000, self.secret)
        if not genuine or tip not in _CREDIT_TIPS:
            logger.error("metric=cosmetic_gift_credit_reply_alarm receipt_verified=%s target_id=%s gift_id=%s tip=%s"
                         " (treated as outcome unknown; nothing is refunded)",
                         genuine, target_player_id, payload.gift_id, tip)
            return GiftOutcome.UNKNOWN
        return _CREDIT_TIPS[tip]


@dataclass(slots=True)
class _SocialCheck:
    request: object
    fingerprint: bytes
    requested_at_s: int


@dataclass(slots=True)
class _Dispatch:
    """一条已落盘记录的投递节奏；记录本身在送礼方的存档里。"""

    busy: bool = False
    attempts: int = 0
    due: float = 0.0


class SceneCosmeticGifts:
    def __init__(self, appearance, remote: CosmeticGiftRemote | None = None, *, clock=time.monotonic) -> None:
        self.appearance, self.remote, self._clock = appearance, remote, clock
        self.scene, self.protocol, self.assets = appearance.scene, appearance.protocol, appearance.assets
        self._checks: dict[int, _SocialCheck] = {}
        self._outbox: dict[int, dict[int, _Dispatch]] = {}
        self._jobs: set[asyncio.Task] = set()

    def register(self) -> None:
        self.scene.register(_SERVICE, "SendCosmeticGift", self.send, mutating=True)

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._jobs.add(task)
        task.add_done_callback(self._jobs.discard)

    async def close(self) -> None:
        await asyncio.gather(*self._jobs, return_exceptions=True)

    def _now_ms(self) -> int:
        return self.appearance.now_s() * 1000

    # ── 送礼 ──────────────────────────────────────────────────────────────

    async def send(self, _world, player, route, request):
        def reject(tip: int):
            return self.appearance._reject(route, tip)

        now_s = self.appearance.now_s()
        if not request.client_request_id or request.target_player_id in (0, player.player_id):
            return reject(INVALID)
        data = self.scene.rows.assemble(player.snapshot)
        error, fingerprint, prior = client_request.check(data.client_request_ledger, request, _SEND_COSMETIC_GIFT_KIND)
        if error:
            return reject(error)
        if prior is not None:
            return self.protocol.message(route.response_type, replayed=True, **self._result(data, prior))
        # 排在查账之后：已成交的单重发（结果推送丢了，期间本区关了赠礼）要照账本回成交。
        # 发件箱、入账、退款、收回都不看这两道闸，已扣灵石的单照常走完。
        if not self.appearance.gift_send_enabled or request.client_channel not in _OPEN_CLIENT_CHANNELS:
            logger.warning("metric=cosmetic_gift_channel_refused sender_id=%s client_channel=%s zone_send_enabled=%s",
                           player.player_id, request.client_channel, self.appearance.gift_send_enabled)
            return reject(FEATURE_UNAVAILABLE)
        pending = self._checks.get(player.player_id)
        if pending is not None and now_s < pending.requested_at_s + SOCIAL_CHECK_STALE_S:
            if pending.request.client_request_id != request.client_request_id:
                return reject(_RATE_LIMIT_EXCEEDED)
            if pending.fingerprint != fingerprint:
                return reject(INVALID)
            return self.protocol.message(route.response_type, pending=True)
        tip, _ = self._precheck(player, data, request, now_s)
        if not tip and self.remote is None:
            tip = COSMETIC_GIFT_SERVICE_UNAVAILABLE
        if tip:
            return reject(tip)
        check = self._checks[player.player_id] = _SocialCheck(clone(request), fingerprint, now_s)
        self._spawn(self._finish_send(player, check))
        return self.protocol.message(route.response_type, pending=True)

    def _result(self, data, record) -> dict:
        return {
            "gift_order_id": record.cosmetic_gift_order_id, "spent_diamond": record.cosmetic_gift_spent_diamond,
            "diamond_balance": balance(data, CURRENCY_DIAMOND),
            "sent_this_week": data.profile_component.cosmetic_gift_sent_count,
            "weekly_limit": COSMETIC_GIFT_WEEKLY_LIMIT,
        }

    def _resolve_target(self, request, now_ms: int) -> tuple[int, str, int] | None:
        """(配置行号, 稳定键, 现价)；None = 不在白名单，或自己现在也买不到。"""
        kind, row_id = request.target_kind, request.target_id_u32
        if kind == _TRAVEL_PASS:
            price = self.scene.travel_pass.premium_gift_price_diamond(row_id, now_ms)
            return (row_id, "", price) if price else None
        row = self._enabled_row(kind, row_id, request.target_id_str)
        if row is None:
            return None
        if kind == _CHARACTER:
            key, card = row.appearance_id, self.appearance.current_rule()[0]
            if not row.card_unlockable or card is None:
                return None
        else:
            key, card = getattr(row, _KEY_COLUMNS[kind]), row
        if _cosmetic_bit_index(self.appearance.tables, _TABLES[kind], int(row.id)) is None:
            return None
        price = self.appearance.gift_unit_prices(now_ms).get(card.card_item_id, 0) * card.card_item_count
        return (int(row.id), key, price) if price else None

    def _enabled_row(self, kind: int, row_id: int, appearance_id: str):
        if kind == _CHARACTER:
            return self.appearance._find_enabled_appearance(appearance_id)
        table = self.appearance._table(_TABLES.get(kind, ""))
        row = None if table is None else table.get(row_id)
        return row if row is not None and row.enabled else None

    def _precheck(self, player, data, request, now_s: int) -> tuple[int, tuple[int, str, int] | None]:
        """请求时做一遍，好友答复回来、落账之前再做一遍。跨周时把传入存档里的周计数归零。"""
        if tip := self.appearance._check_mutability(player):
            return tip, None
        target = self._resolve_target(request, now_s * 1000)
        if target is None:
            return COSMETIC_GIFT_INVALID_TARGET, None
        if request.expected_price_diamond != target[2]:
            return COSMETIC_GIFT_PRICE_CHANGED, None
        profile = data.profile_component
        week_start_ms = utc8_monday_05_week_start_ms(now_s * 1000)
        if week_start_ms > profile.cosmetic_gift_week_start_ms:
            profile.cosmetic_gift_week_start_ms = week_start_ms
            profile.cosmetic_gift_sent_count = 0
        if profile.cosmetic_gift_sent_count >= COSMETIC_GIFT_WEEKLY_LIMIT:
            return COSMETIC_GIFT_WEEKLY_LIMIT_REACHED, None
        if len(profile.cosmetic_gift_pending_deliveries) >= MAX_PENDING_DELIVERIES:
            logger.warning("metric=cosmetic_gift_outbox_full sender_id=%s pending=%s",
                           player.player_id, len(profile.cosmetic_gift_pending_deliveries))
            return COSMETIC_GIFT_SERVICE_UNAVAILABLE, None
        if balance(data, CURRENCY_DIAMOND) < target[2]:
            return COSMETIC_GIFT_CURRENCY_NOT_ENOUGH, None
        return 0, target

    async def _finish_send(self, player, check: _SocialCheck) -> None:
        allowed = await self.remote.friends_for_7_days(player.player_id, check.request.target_player_id)
        async with self.scene._lock(player.player_id):
            if self._checks.get(player.player_id) is not check:
                return  # 离场，或已被下一次送礼取代：什么都没扣，作废
            del self._checks[player.player_id]
            notify = self.protocol.message(
                "CosmeticGiftSendResultNotify", client_request_id=check.request.client_request_id,
                weekly_limit=COSMETIC_GIFT_WEEKLY_LIMIT,
            )
            try:
                tip, result = await self._commit_send(player, check, allowed)
            except Exception:
                # 存盘结果不明也走这里：客户端拿同一请求号重发，先补完存盘再查账本。
                logger.warning("cosmetic gift send failed sender_id=%s", player.player_id, exc_info=True)
                tip, result = UNAVAILABLE, {}
            if tip:
                notify.error_message.id = tip
            else:
                notify.MergeFrom(self.protocol.message("CosmeticGiftSendResultNotify", **result))
            self.scene._push(player, _NOTIFY_SEND_RESULT, notify)

    async def _commit_send(self, player, check: _SocialCheck, allowed: bool | None) -> tuple[int, dict]:
        if allowed is None:
            return COSMETIC_GIFT_SERVICE_UNAVAILABLE, {}
        if not allowed:
            return COSMETIC_GIFT_NOT_FRIEND_7_DAYS, {}
        request = check.request
        await self.scene.flush_player_rows(player)
        data = self.scene.rows.assemble(player.snapshot)
        ledger = data.client_request_ledger
        error, _, prior = client_request.check(ledger, request, _SEND_COSMETIC_GIFT_KIND)
        if error:
            return error, {}
        if prior is not None:
            return 0, self._result(data, prior)
        tip, target = self._precheck(player, data, request, check.requested_at_s)
        if tip:
            return tip, {}
        row_id, key, price = target
        try:
            gift_id = await self.scene.mail_outbox.allocate_id()
        except Exception:
            logger.warning("metric=cosmetic_gift_order_id_shortage sender_id=%s", player.player_id, exc_info=True)
            return COSMETIC_GIFT_SERVICE_UNAVAILABLE, {}
        before = clone(data)
        if error := self.assets.deduct_currency(data, CURRENCY_DIAMOND, price):
            return (COSMETIC_GIFT_CURRENCY_NOT_ENOUGH if error == INSUFFICIENT
                    else COSMETIC_GIFT_SERVICE_UNAVAILABLE), {}
        profile = data.profile_component
        profile.cosmetic_gift_pending_deliveries.add(
            gift_order_id=gift_id, target_player_id=request.target_player_id, target_kind=request.target_kind,
            target_id_u32=row_id, target_id_str=key, paid_diamond=price, sender_name=profile.name,
            issued_at_ms=check.requested_at_s * 1000,
        )
        profile.cosmetic_gift_sent_count += 1
        client_request.remember(
            ledger, request.client_request_id, _SEND_COSMETIC_GIFT_KIND, check.fingerprint,
            cosmetic_gift_order_id=gift_id, cosmetic_gift_spent_diamond=price,
        )
        # 流水的关联号用礼单号：退款、收回的流水与收件箱请求号也是它，渠道撤销付款后按这一列查他付过哪些礼单。
        await self._commit(player, before, data, TX_COSMETIC_GIFT_SEND, gift_id)
        logger.info("metric=cosmetic_gift_sent sender_id=%s target_id=%s gift_id=%s target_kind=%s spent_diamond=%s",
                    player.player_id, request.target_player_id, gift_id, request.target_kind, price)
        return 0, self._result(data, ledger.records[-1])

    async def _commit(self, player, before, data, tx_type: int, gift_id: int, **audit_options) -> None:
        audit = self.assets.make_audit_callback(player, before, data, tx_type, correlation=gift_id, **audit_options)

        async def committed(snapshot):
            self.landed(player)
            if audit is not None:
                await audit(snapshot)

        await self.scene.commit_player_data(player, data, on_committed=committed)

    # ── 送礼方发件箱 ──────────────────────────────────────────────────────

    def landed(self, player) -> None:
        """登记存档里已落盘、还没有结局的赠礼；刚扣完款、载入、换节点之后都从这里接着投。"""
        records = self.scene.rows.assemble(player.snapshot).profile_component.cosmetic_gift_pending_deliveries
        for record in records:
            self._outbox.setdefault(player.player_id, {}).setdefault(record.gift_order_id, _Dispatch())

    def departed(self, player) -> None:
        """记录在存档里，落结局要改存档：人不在本节点就不投，下次载入重新登记。"""
        self._checks.pop(player.player_id, None)
        self._outbox.pop(player.player_id, None)

    def tick(self) -> None:
        if self._outbox and self.remote is not None:
            now = self._clock()
            for player_id, states in self._outbox.items():
                for gift_id, state in states.items():
                    if not state.busy and state.due <= now:
                        state.busy = True
                        self._spawn(self._deliver(player_id, gift_id, state))

    def _registered(self, player_id: int, gift_id: int, state: _Dispatch):
        """这次投递还作数就返回在场的玩家对象；离场、重进、已有结局都作废。"""
        if self._outbox.get(player_id, {}).get(gift_id) is not state:
            return None
        world = self.scene.locations.get(player_id)
        return None if world is None else world.players.get(player_id)

    async def _load_pending(self, player, gift_id: int):
        """(存档, 待投递记录)；结局早落过就清掉登记，返回 (None, None)。此刻不可改也返回 (None, None)，留着重投。"""
        await self.scene.flush_player_rows(player)
        data = self.scene.rows.assemble(player.snapshot)
        record = next((row for row in data.profile_component.cosmetic_gift_pending_deliveries
                       if row.gift_order_id == gift_id), None)
        if record is None:
            self._forget(player.player_id, gift_id)
        elif self.scene.mutable(player):
            return data, record
        return None, None

    def _forget(self, player_id: int, gift_id: int) -> None:
        states = self._outbox.get(player_id, {})
        states.pop(gift_id, None)
        if not states:
            self._outbox.pop(player_id, None)

    async def _deliver(self, player_id: int, gift_id: int, state: _Dispatch) -> None:
        try:
            async with self.scene._lock(player_id):
                player = self._registered(player_id, gift_id, state)
                _, record = (None, None) if player is None else await self._load_pending(player, gift_id)
            if record is None:
                return
            payload = self.protocol.message(
                "player_inbox.CosmeticGiftCreditPayload", gift_id=gift_id, sender_player_id=player_id,
                sender_name=record.sender_name, target_kind=record.target_kind, target_id_u32=record.target_id_u32,
                target_id_str=record.target_id_str, paid_diamond=record.paid_diamond,
            )
            outcome = await self.remote.credit(record.target_player_id, payload, record.issued_at_ms)
            if outcome is GiftOutcome.UNKNOWN:
                logger.warning("metric=cosmetic_gift_delivery_retry sender_id=%s target_id=%s gift_id=%s"
                               " (outcome unknown; the gift stays pending and nothing is refunded)",
                               player_id, record.target_player_id, gift_id)
                return
            async with self.scene._lock(player_id):
                player = self._registered(player_id, gift_id, state)
                if player is not None:
                    await self._settle_delivery(player, gift_id, outcome)
        except Exception:
            logger.warning("cosmetic gift delivery failed sender_id=%s gift_id=%s", player_id, gift_id, exc_info=True)
        finally:
            state.busy = False
            state.attempts = min(state.attempts + 1, 6)
            state.due = self._clock() + min(2 ** state.attempts, _MAX_RETRY_DELAY_S)

    async def _settle_delivery(self, player, gift_id: int, outcome: GiftOutcome) -> None:
        """收下就删记录；确定收不了就退回灵石再删，同一次存盘。做不了就原样留着：重投时对方会回同一个结局。"""
        data, record = await self._load_pending(player, gift_id)
        if record is None:
            return
        age_ms = self._now_ms() - record.issued_at_ms
        if outcome is GiftOutcome.ISSUE_EXPIRED and age_ms < ISSUE_EXPIRY_MIN_AGE_MS:
            logger.error("metric=cosmetic_gift_expiry_not_plausible sender_id=%s target_id=%s gift_id=%s issued_at_ms=%s"
                         " (treated as outcome unknown; nothing is refunded)",
                         player.player_id, record.target_player_id, gift_id, record.issued_at_ms)
            return
        before, paid, target_id = clone(data), record.paid_diamond, record.target_player_id
        if outcome is not GiftOutcome.ACCEPTED and paid and await self._refund(data, gift_id, paid) != 0:
            return
        data.profile_component.cosmetic_gift_pending_deliveries.remove(record)
        await self._commit(player, before, data, TX_COSMETIC_GIFT_REFUND, gift_id, credit=True)
        self._forget(player.player_id, gift_id)
        if outcome is GiftOutcome.ACCEPTED:
            logger.info("metric=cosmetic_gift_delivered sender_id=%s target_id=%s gift_id=%s",
                        player.player_id, target_id, gift_id)
        else:
            logger.warning("metric=cosmetic_gift_undeliverable_refunded sender_id=%s target_id=%s gift_id=%s"
                           " refund_diamond=%s outcome=%s", player.player_id, target_id, gift_id, paid, outcome.name)

    async def _refund(self, data, gift_id: int, amount: int, *, already_owned: bool = False) -> int | None:
        """退回真实灵石并写退款信；返回提示码，None = 暂缓。两种失败都没动存档。"""
        notice_id = await self._notice_id(data, gift_id)
        if notice_id is None:
            return None
        # 退的是他自己付出去的灵石，不算新增获得，获取封禁不挡。
        if tip := self.assets.add_currency(data, CURRENCY_DIAMOND, amount, counts_as_gain=False):
            logger.error("metric=cosmetic_gift_refund_rejected player_id=%s gift_id=%s refund_diamond=%s err=%s",
                         data.player_id, gift_id, amount, tip)
            return tip
        body = 201015 if already_owned else 201016
        SceneMailOutbox.add_notice(data, notice_id, SOURCE_GIFT_REFUNDED, gift_id,
                                   encode(201014), encode(body, amount, gift_id))
        return 0

    async def _notice_id(self, data, gift_id: int) -> int | None:
        outbox = self.scene.mail_outbox
        return 0 if outbox is None else await outbox.notice_request_id(data, gift_id)

    # ── 收件箱赠礼域执行器：返回 (结局, 原因)；None = 暂缓，存档一个字没动 ──────────────

    async def apply_credit(self, player, data, payload, after_commit: list) -> tuple[int, int] | None:
        """受赠方到账。落不到他身上（已拥有、标的下架）回 REJECTED，欠送礼方的退款由收件箱在同一事务里记下。"""
        if (payload is None or not payload.gift_id or not payload.sender_player_id
                or payload.target_kind not in _TABLES or payload.paid_diamond > INT64_MAX):
            return REJECTED, _PAYLOAD_INVALID
        if not self.scene.mutable(player):
            return None
        notice_id = await self._notice_id(data, payload.gift_id)
        if notice_id is None:
            return None
        if tip := self._grant(data, payload):
            logger.info("metric=cosmetic_gift_credit_rejected recipient_id=%s sender_id=%s gift_id=%s paid_diamond=%s"
                        " reason_tip=%s", player.player_id, payload.sender_player_id, payload.gift_id,
                        payload.paid_diamond, tip)
            return REJECTED, tip
        SceneMailOutbox.add_notice(
            data, notice_id, SOURCE_GIFT_RECEIVED, payload.gift_id, encode(201012),
            encode(201013, payload.sender_name or payload.sender_player_id, self._name_token(payload), payload.gift_id),
        )
        if payload.target_kind != _TRAVEL_PASS:
            after_commit.append(lambda _snapshot: self.appearance._push_state_notify(
                player, data, self.appearance.now_s(), trial_expired=False))
        return APPLIED, 0

    @staticmethod
    def _name_token(payload) -> str:
        return encode_table(_TABLES[payload.target_kind], payload.target_id_u32, "name")

    def _grant(self, data, payload) -> int:
        kind = payload.target_kind
        if kind == _TRAVEL_PASS:
            tip, owned = self.scene.travel_pass.grant_premium_from_gift(data, payload.target_id_u32, self._now_ms())
            return tip or (COSMETIC_GIFT_TARGET_ALREADY_OWNED if owned else 0)
        row = self._enabled_row(kind, payload.target_id_u32, payload.target_id_str)
        if row is None:
            return APPEARANCE_INVALID
        bit = _cosmetic_bit_index(self.appearance.tables, _TABLES[kind], int(row.id))
        if bit is None:
            return APPEARANCE_UNAVAILABLE
        profile, field = data.profile_component, _OWNED_BITS[kind]
        owned_bits = getattr(profile, field)
        if test_packed_bit(owned_bits, bit) or kind == _CHARACTER and row.appearance_id == profile.appearance_id:
            return COSMETIC_GIFT_TARGET_ALREADY_OWNED
        setattr(profile, field, set_packed_bit(owned_bits, bit))
        return 0

    async def apply_refund(self, player, data, payload, after_commit: list) -> tuple[int, int] | None:
        """送礼方收到收件箱投回的退款。"""
        if payload is None or not payload.gift_id or not 0 < payload.refund_diamond <= INT64_MAX:
            return REJECTED, _PAYLOAD_INVALID
        if not self.scene.mutable(player):
            return None
        before = clone(data)
        tip = await self._refund(data, payload.gift_id, payload.refund_diamond,
                                 already_owned=payload.reason == "recipient_already_owned")
        if tip is None:
            return None
        if tip:
            return REJECTED, tip
        audit = self.assets.make_audit_callback(
            player, before, data, TX_COSMETIC_GIFT_REFUND, correlation=payload.gift_id, credit=True)
        if audit is not None:
            after_commit.append(audit)
        logger.info("metric=cosmetic_gift_refund_applied player_id=%s gift_id=%s refund_diamond=%s",
                    player.player_id, payload.gift_id, payload.refund_diamond)
        return APPLIED, 0

    async def apply_revoke(self, player, data, payload, after_commit: list) -> tuple[int, int] | None:
        """送礼方付款被渠道撤销，收回礼物。本来就没有的算已收回；配置里认不出的标的按拒绝记账，不谎报已收回。"""
        if payload is None or not payload.gift_id or payload.target_kind not in _TABLES:
            return REJECTED, _PAYLOAD_INVALID
        # 收回要通知到人：请求号暂缺就整条暂缓；寄不了（没配密钥、待寄太多）照样收回。
        notice_id = await self._notice_id(data, payload.gift_id)
        if notice_id is None:
            return None
        kind, row_id, profile, switched = payload.target_kind, payload.target_id_u32, data.profile_component, False
        if kind == _TRAVEL_PASS:
            resolved = self.scene.travel_pass.revoke_premium_from_chargeback(data, row_id)
        else:
            if kind == _CHARACTER and not row_id:
                row_id = self.appearance._find_config_id_any(payload.target_id_str)
            bit = _cosmetic_bit_index(self.appearance.tables, _TABLES[kind], row_id)
            resolved = bit is not None
            if resolved:
                setattr(profile, _OWNED_BITS[kind], clear_packed_bit(getattr(profile, _OWNED_BITS[kind]), bit))
                # 宠物身上记着的幻化编号不用清：显示时按拥有位判。
                switched = kind == _CHARACTER and self._leave_revoked_appearance(profile, payload)
                for worn in {_SKILL_VFX: [profile.equipped_skill_vfx],
                             _SHOWCASE: [profile.equipped_showcase_cosmetics]}.get(kind, ()):
                    for slot in [slot for slot, cosmetic_id in worn.items() if cosmetic_id == row_id]:
                        del worn[slot]
        if not resolved:
            logger.error("metric=cosmetic_gift_revoke_target_unknown player_id=%s gift_id=%s target_kind=%s"
                         " target_id_u32=%s target_id_str=%s (nothing was revoked)", player.player_id,
                         payload.gift_id, kind, payload.target_id_u32, payload.target_id_str)
            return REJECTED, COSMETIC_GIFT_INVALID_TARGET
        SceneMailOutbox.add_notice(data, notice_id, SOURCE_GIFT_REVOKED, payload.gift_id, encode(201010),
                                   encode(201011, self._name_token(payload), payload.gift_id))
        logger.warning("metric=cosmetic_gift_revoked player_id=%s gift_id=%s target_kind=%s target_id_u32=%s"
                       " permanent_appearance=%s notice_request_id=%s", player.player_id, payload.gift_id, kind,
                       payload.target_id_u32, profile.appearance_id, notice_id)

        def notify(_snapshot):
            now_s = self.appearance.now_s()
            if switched:
                self.appearance.sync_directory(player.player_id, profile.appearance_id)
            # 试用中旁人看到的是试用形象，到期还原时再广播。
            if switched and not is_trial_active(profile.trial_appearance_id, profile.trial_expires_at, now_s):
                self.appearance._broadcast_appearance_changed(
                    self.scene.locations.get(player.player_id), player, profile.appearance_id,
                    is_trial=False, trial_expires_at=0)
            self.appearance._push_state_notify(player, data, now_s, trial_expired=False)

        after_commit.append(notify)
        return APPLIED, 0

    def _leave_revoked_appearance(self, profile, payload) -> bool:
        """正穿着被收回的形象就换掉：穿着即视为拥有，不换等于没收回。先换仍拥有的，一件都没有就换开局形象。"""
        revoked = payload.target_id_str
        if not revoked or profile.appearance_id != revoked:
            return False
        rows = [row for row in self.appearance.tables["CharacterAppearance"].rows()
                if row.enabled and row.appearance_id != revoked]
        owned = [row for row in rows if is_owned_appearance(
            profile.appearance_owned_bits, self.appearance._bit_index(row.id), revoked, row.appearance_id)]
        fallback = next(iter(owned + [row for row in rows if row.starter_creatable]), None)
        if fallback is None:
            logger.error("metric=cosmetic_gift_revoke_no_fallback_appearance player_appearance=%s gift_id=%s"
                         " (owned bit cleared, but the player still wears it)", revoked, payload.gift_id)
            return False
        profile.appearance_id = fallback.appearance_id
        profile.appearance_switch_seq += 1
        return True
