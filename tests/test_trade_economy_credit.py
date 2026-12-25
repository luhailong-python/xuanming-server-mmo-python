"""聚宝斋卖家店铺信用、近 7 日中位参考价（p50）、当面交易防骗额度与定向寄售全链路测试。"""

from __future__ import annotations

import asyncio
import functools
from contextlib import AsyncExitStack
from types import SimpleNamespace

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from test_monopoly import TOKEN, _enter, _settings
from xuanming.grpc_runtime import GrpcClient, serve_grpc, session_metadata
from xuanming.login.caller_auth import CallerVerifier
from xuanming.protocol import Protocol
from xuanming.runtime import Runtime
from xuanming.trade import (
    BASE_MARKET_LISTING_LIMIT,
    COMMERCE_KIND_AUCTION_LOT,
    COMMERCE_KIND_CONSIGNMENT,
    COMMERCE_KIND_MARKET_MATCH,
    COMMERCE_KIND_PLAYER_TRADE,
    COMMERCE_KIND_RMB_CONSIGNMENT,
    COMMERCE_SETTLED,
    CURRENCY_GOLD,
    DAY_MS,
    DEFAULT_COOLING_LOCK_DURATION_MS,
    DEFAULT_MAX_REFERENCE_DEVIATION_PCT,
    DEFAULT_MIN_FRIEND_DURATION_MS,
    DEFAULT_SELLER_INITIAL_SCORE,
    DEFAULT_SELLER_INITIAL_STAR_TENTHS,
    ERR_INVALID_PARAMETER,
    ERR_TRADE_ASSET_NOT_TRADABLE,
    ERR_TRADE_AUCTION_ENDED,
    ERR_TRADE_CANNOT_TRADE_SELF,
    ERR_TRADE_COUNTERPARTY_UNKNOWN,
    ERR_TRADE_FEATURE_DISABLED,
    ERR_TRADE_ORDER_LIMIT,
    ERR_TRADE_ORDER_NOT_FOUND,
    ERR_TRADE_ORDER_STATE_CONFLICT,
    ERR_TRADE_REQUEST_CONFLICT,
    ERR_TRADE_TITLE_SENSITIVE,
    PLAYER_TRADE_MODE_ACQUAINTANCE_LOCKED,
    PLAYER_TRADE_MODE_STRICT_CONSUMABLES,
    SELLER_RATING_NEGATIVE,
    SELLER_RATING_NEUTRAL,
    SELLER_RATING_POSITIVE,
    SELLER_RISK_TIER_NEW_OR_TRANSFERRED,
    SELLER_RISK_TIER_RESTRICTED,
    SELLER_RISK_TIER_TRUSTED,
    TEXT_VERDICT_PASS,
    TEXT_VERDICT_REJECT,
    CachedMarketQuotes,
    CommerceEngine,
    CompletedTradeFact,
    ContentCheckResult,
    ContractSeller,
    MarketFillSample,
    MemoryTradeStore,
    PlayerTradeGuard,
    PlayerTradePolicy,
    ReferencePrice,
    RmbConsignments,
    RoleOriginal,
    SellerCreditPolicy,
    SellerCreditProfile,
    SellerCreditRuling,
    SellerCreditService,
    SellerEnvironmentEvent,
    SellerReviewRecord,
    SellerReviewRequest,
    SellerViolationRecord,
    SqlTradeStore,
    StoreDailyPlayerTradeTracker,
    StoreOwnershipLookup,
    StoreReferencePriceReader,
    TEXT_SCENE_TRADE_TITLE,
    TradePolicy,
    TradeRejection,
    TradeService,
    compute_reference_price,
    settled_trade_fact,
)
from xuanming.trade.commerce_engine import GUARDED_SELLER_LISTING_LIMIT, TRUSTED_SELLER_EXTRA_LISTINGS
from xuanming.trade.economy_credit import ClearedSellerCredit
from xuanming.trade.errors import (
    InvalidRoleFenceStateError,
    ManualNotAllowedError,
    ManualVersionChangedError,
    StoreUnavailableError,
    TradeRoleConflictError,
)
from xuanming.trade.mall_adapter import MallAdapter, parse_rmb_listing_view
from xuanming.trade.model import CommerceCursor, ListingQuery
from xuanming.trade.store import _MemoryTx

PROTOCOL = Protocol()
SECRET_COORDINATOR = b"role-fence-coordinator-secret-01234567"


def _async_test(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        return asyncio.run(fn(*args, **kwargs))

    return wrapper


class FakeClock:
    def __init__(self, start_ms: int = 1_760_000_000_000) -> None:
        self.now_ms = start_ms

    def __call__(self) -> int:
        return self.now_ms

    def advance(self, delta_ms: int) -> int:
        self.now_ms += delta_ms
        return self.now_ms


class StubRoleDir:
    """可控的角色护栏目录与归属区桩。"""

    def __init__(self) -> None:
        self.states: dict[int, object] = {}
        self.zones: dict[int, int] = {}

    def register(self, player_id: int, account: str, owner_revision: int = 1, home_zone: int = 1) -> None:
        self.states[player_id] = PROTOCOL.message(
            "rolefence.RoleFenceState",
            player_id=player_id,
            account=account,
            owner_revision=owner_revision,
            version=owner_revision,
            home_zone=home_zone,
        )
        self.zones[player_id] = home_zone

    async def get_role_fence_state(self, player_id: int):
        return self.states.get(int(player_id))

    async def home_zone(self, player_id: int) -> int:
        return self.zones.get(int(player_id), 0)


class StubFriends:
    def __init__(self, rels: dict[tuple[int, int], tuple[bool, int]]) -> None:
        self._rels = rels

    async def friendship_duration_ms(self, player_a: int, player_b: int, now_ms: int) -> tuple[bool, int]:
        del now_ms
        return self._rels.get((player_a, player_b), self._rels.get((player_b, player_a), (False, 0)))


class StubContentGuard:
    def __init__(self, blocked_word: str = "禁词") -> None:
        self.blocked_word = blocked_word

    async def check_text(self, scene: int, player_id: int, text: str) -> ContentCheckResult:
        del scene, player_id
        if self.blocked_word in text:
            return ContentCheckResult(verdict=TEXT_VERDICT_REJECT, category=7)
        return ContentCheckResult(verdict=TEXT_VERDICT_PASS, category=0)


async def _seed_commerce_record(store: MemoryTradeStore, rec, wf) -> None:
    rec.workflow_proto = wf.SerializeToString(deterministic=True)

    async def _tx(tx: _MemoryTx) -> None:
        await tx.insert_commerce(rec)

    await store.run_tx(_tx)


# -- 1. SellerCreditService 核心规则（累计/过户清空/异地换机清 0/防刷分/违约） ---------------------------

NOW = 1_760_000_000_000


def _credit_rig(owners: dict[int, str], policy: SellerCreditPolicy = SellerCreditPolicy()):
    role_dir = StubRoleDir()
    for player_id, account in owners.items():
        role_dir.register(player_id, account)
    store = MemoryTradeStore(PROTOCOL, role_directory=role_dir)
    return role_dir, store, SellerCreditService(store=store, ownership=StoreOwnershipLookup(store), policy=policy)


def _fact(order_id: str, buyer: int, **kwargs) -> CompletedTradeFact:
    fields = {
        "seller_player_id": 5001,
        "seller_account": "seller-env",
        "seller_owner_revision": 1,
        "buyer_account": f"buyer-{buyer}",
        "amount_minor": 500,
        "settled_at_ms": NOW,
    }
    return CompletedTradeFact(order_id=order_id, buyer_player_id=buyer, **{**fields, **kwargs})


async def _settle(store: MemoryTradeStore, svc: SellerCreditService, fact: CompletedTradeFact) -> None:
    """合同结案那笔事务里给卖家加一笔成交。"""

    async def _tx(tx) -> None:
        await svc.record_completed_trade_tx(tx, fact)

    await store.run_role_tx(_tx)


async def _review(svc: SellerCreditService, fact: CompletedTradeFact, rating: int = SELLER_RATING_POSITIVE, at: int = NOW):
    return await svc.submit_review(SellerReviewRequest(trade=fact, rating=rating), at)


@_async_test
async def test_seller_credit_accumulates_and_resets_completely_on_transfer():
    role_dir, store, svc = _credit_rig(
        {5001: "seller-env", **{pid: f"buyer-{pid}" for pid in (*range(2001, 2021), 2999)}},
        SellerCreditPolicy(min_score_amount_minor=100),
    )
    for buyer in range(2001, 2021):
        fact = _fact(f"commerce:{buyer}", buyer)
        await _settle(store, svc, fact)
        rec, _, replayed = await _review(svc, fact)
        assert rec.counted_for_score and not replayed

    old = await svc.get_profile(5001)
    assert (old.completed_orders, old.positive_reviews, old.credit_score) == (20, 20, 100)
    assert (old.star_rating_tenths, old.positive_rate_bps, old.risk_tier) == (50, 10000, SELLER_RISK_TIER_TRUSTED)
    assert not old.ownership_changed

    # 过户：前任写过的评价抹掉个人信息，档案整行换成新主人的初始信用
    await svc.record_seller_environment(SellerEnvironmentEvent(5001, "seller-env", 1, "203.0.113.10", "dev-old", NOW))
    role_dir.register(5001, "new-owner", owner_revision=2)
    await store.merge_role_fence(role_dir.states[5001], NOW)

    async def _transfer(tx) -> None:
        await svc.on_character_transferred_tx(tx, 5001, "new-owner", 2, NOW + 1_000)

    await store.run_role_tx(_transfer)
    new = await svc.get_profile(5001)
    assert (new.owner_account, new.owner_revision) == ("new-owner", 2)
    assert new.ownership_changed and new.ownership_changed_at_ms == NOW + 1_000
    assert (new.completed_orders, new.positive_reviews, new.credit_score) == (0, 0, DEFAULT_SELLER_INITIAL_SCORE)
    assert (new.star_rating_tenths, new.risk_tier) == (
        DEFAULT_SELLER_INITIAL_STAR_TENTHS,
        SELLER_RISK_TIER_NEW_OR_TRANSFERRED,
    )
    assert new.last_ip == "" and new.known_devices == () and new.known_networks == ()

    # 前任的旧单：成交、评价、迟到的来源都不记到新主人头上，评价仍留痕
    late = _fact("commerce:2999", 2999)
    await _settle(store, svc, late)
    late_rec, _, _ = await _review(svc, late)
    assert not late_rec.counted_for_score
    _, cleared = await svc.record_seller_environment(
        SellerEnvironmentEvent(5001, "seller-env", 1, "198.51.100.9", "dev-x", NOW + 2_000)
    )
    assert not cleared
    assert await svc.get_profile(5001) == new


@_async_test
async def test_seller_environment_is_compared_by_network():
    _, _, svc = _credit_rig({5001: "seller-env"})

    async def seen(ip: str, device: str, *, existing_only: bool = False):
        return await svc.record_seller_environment(
            SellerEnvironmentEvent(5001, "seller-env", 1, ip, device, NOW, existing_only)
        )

    # 从没卖过东西的人只是进游戏，不为他建行
    assert await seen("203.0.113.10", "DEV-A", existing_only=True) == (None, False)

    assert (await seen("203.0.113.10", "DEV-A"))[1] is False
    # 同一网段里的新设备（家里开新电脑，宽带重拨换了末段）、常用设备去外地，都不算换人
    assert (await seen("203.0.113.77", "dev-pc"))[1] is False
    prof, cleared = await seen("198.51.100.22", "dev-a")
    assert not cleared and prof.known_networks == ("203.0.113.0/24", "198.51.100.0/24")
    # 没报设备：不判，也不把这个网段记成常用，不然先不报设备登一次就把陌生网段洗白了
    prof, cleared = await seen("192.0.2.5", "")
    assert not cleared and "192.0.2.0/24" not in prof.known_networks and prof.last_ip == "192.0.2.5"
    # IPv6 按前 48 位比
    assert (await seen("2001:db8:1::1", "dev-a"))[1] is False
    assert (await seen("2001:db8:1:ffff::9", "dev-new"))[1] is False
    # 没见过的设备出现在没见过的网段：清 0，常用设备与网段只留这一次的
    prof, cleared = await seen("192.0.2.5", "dev-thief")
    assert cleared and prof.known_devices == ("dev-thief",) and prof.known_networks == ("192.0.2.0/24",)


@_async_test
async def test_seller_credit_anti_wash_and_environment_wipe():
    buyers = {pid: f"buyer-{pid}" for pid in (5901, 5902, 6000, 6001, 6002, 6003, 6010, 6011)}
    _, store, svc = _credit_rig(
        {5001: "seller-env", **buyers},
        SellerCreditPolicy(min_score_amount_minor=100, post_env_change_score_cooldown_ms=5_000),
    )
    with pytest.raises(TradeRejection) as exc_self:
        await _review(svc, _fact("commerce:1", 6000, buyer_account="seller-env"))
    assert exc_self.value.tip_id == ERR_TRADE_CANNOT_TRADE_SELF
    with pytest.raises(TradeRejection) as exc_end:
        await _review(svc, _fact("commerce:1", 6000), at=NOW + 8 * DAY_MS)
    assert exc_end.value.tip_id == ERR_TRADE_AUCTION_ENDED

    env = functools.partial(SellerEnvironmentEvent, 5001, "seller-env", 1)
    await svc.record_seller_environment(env("203.0.113.10", "dev-aaa", NOW))
    for buyer in (5901, 5902):
        fact = _fact(f"commerce:{buyer}", buyer)
        await _settle(store, svc, fact)
        await _review(svc, fact)
    assert (await svc.get_profile(5001)).credit_score == 64

    wiped, cleared = await svc.record_seller_environment(env("198.51.100.88", "dev-ccc", NOW + 1_000))
    assert cleared and wiped.env_credit_cleared and wiped.env_reset_count == 1
    assert (wiped.completed_orders, wiped.positive_reviews, wiped.credit_score, wiped.star_rating_tenths) == (0, 0, 0, 10)
    assert wiped.risk_tier == SELLER_RISK_TIER_RESTRICTED and wiped.guarded
    assert (wiped.cleared.completed_orders, wiped.cleared.positive_reviews) == (2, 2)

    # 冷静期内的好评、和卖家同地址或同设备的好评、小额好评：只留痕，不涨分
    for order, kwargs, at in (
        ("commerce:11", {}, NOW + 2_000),
        ("commerce:12", {"buyer_ip": "198.51.100.88"}, NOW + 9_000),
        ("commerce:13", {"buyer_device_id": "dev-ccc"}, NOW + 9_000),
        ("commerce:14", {"amount_minor": 99}, NOW + 9_000),
    ):
        rec, prof, _ = await _review(svc, _fact(order, 6000 + int(order[-1]) - 1, **kwargs), at=at)
        assert not rec.counted_for_score and prof.credit_score == 0, order

    rec, prof, _ = await _review(svc, _fact("commerce:21", 6010, buyer_device_id="emu-1"), at=NOW + 9_000)
    assert rec.counted_for_score and prof.credit_score == 2
    rec, prof, _ = await _review(svc, _fact("commerce:22", 6011, buyer_device_id="emu-1"), at=NOW + 9_100)
    assert not rec.counted_for_score and prof.credit_score == 2


@_async_test
async def test_violation_rulings_and_credit_restore():
    role_dir, store, svc = _credit_rig({5001: "seller-env", 5901: "buyer-5901"})
    seller = ContractSeller(5001, "seller-env", 1)
    env = functools.partial(SellerEnvironmentEvent, 5001, "seller-env", 1)
    await svc.record_seller_environment(env("203.0.113.10", "dev-aaa", NOW))
    fact = _fact("commerce:5901", 5901)
    await _settle(store, svc, fact)
    await _review(svc, fact)

    def ruling(approval: str) -> SellerCreditRuling:
        return SellerCreditRuling(NOW + 5, "alice.w", "ticket", "bob.k" if approval else "", approval)

    # 试算不写；执行一次；同一个批准号重放不再扣；一张合同最多一条
    dry = await svc.record_violation(77, seller, ruling("9001"), execute=False)
    assert (dry.before.violation_count, dry.after.violation_count) == (0, 1)
    assert (await svc.get_profile(5001)).violation_count == 0
    done = await svc.record_violation(77, seller, ruling("9001"), execute=True)
    assert done.replayed is None and done.after.risk_tier == SELLER_RISK_TIER_RESTRICTED
    replay = await svc.record_violation(77, seller, ruling("9001"), execute=True)
    assert replay.replayed == ruling("9001") and replay.after.violation_count == 1
    with pytest.raises(ManualNotAllowedError):
        await svc.record_violation(77, seller, ruling("9002"), execute=True)

    # 异地换机清 0 不洗白违约；补回要带看过的清 0 次数
    wiped, cleared = await svc.record_seller_environment(env("198.51.100.88", "dev-thief", NOW + 10))
    assert cleared and wiped.violation_count == 1
    with pytest.raises(ManualVersionChangedError):
        await svc.restore_cleared_credit(seller, 9, ruling("9003"), execute=True)
    back = (await svc.restore_cleared_credit(seller, 1, ruling("9003"), execute=True)).after
    assert (back.completed_orders, back.positive_reviews, back.env_credit_cleared) == (1, 1, False)
    assert back.known_devices == ("dev-aaa", "dev-thief") and back.last_env_changed_at_ms == 0
    assert (await svc.restore_cleared_credit(seller, 1, ruling("9003"), execute=True)).replayed == ruling("9003")
    with pytest.raises(ManualNotAllowedError):
        await svc.restore_cleared_credit(seller, 1, ruling("9004"), execute=True)

    # 撤销一次、不能再撤销，也不能在同一张合同上再登记
    revoked = await svc.revoke_violation(77, seller, ruling("9005"), execute=True)
    assert (revoked.before.violation_count, revoked.after.violation_count) == (1, 0)
    assert (await svc.revoke_violation(77, seller, ruling("9005"), execute=True)).replayed == ruling("9005")
    for call in (svc.revoke_violation, svc.record_violation):
        with pytest.raises(ManualNotAllowedError):
            await call(77, seller, ruling("9006"), execute=True)

    # 违约的是前任：只留凭证，不扣现任；补回也要从现任卖出的合同做起
    role_dir.register(5001, "new-owner", owner_revision=2)
    await store.merge_role_fence(role_dir.states[5001], NOW)
    await svc.record_seller_environment(SellerEnvironmentEvent(5001, "new-owner", 2, "192.0.2.1", "dev-n", NOW))
    former = await svc.record_violation(78, seller, ruling("9007"), execute=True)
    assert former.before.violation_count == former.after.violation_count == 0
    with pytest.raises(ManualNotAllowedError):
        await svc.restore_cleared_credit(seller, 1, ruling("9008"), execute=True)


@_async_test
async def test_removed_role_credit_is_purged_in_batches_and_never_written_back(monkeypatch):
    monkeypatch.setattr("xuanming.trade.store.PURGE_BATCH_ROWS", 2)
    buyers = {pid: f"buyer-{pid}" for pid in (6001,)}
    _, store, svc = _credit_rig({5001: "seller-env", 5002: "seller-2", 5003: "seller-3", **buyers})
    await svc.record_seller_environment(SellerEnvironmentEvent(5001, "seller-env", 1, "203.0.113.10", "dev", NOW))
    # 6001 给三名卖家各写过一条评价
    for order, seller, account in ((1, 5001, "seller-env"), (2, 5002, "seller-2"), (3, 5003, "seller-3")):
        await svc.submit_review(
            SellerReviewRequest(
                _fact(f"commerce:{order}", 6001, seller_player_id=seller, seller_account=account, buyer_ip="192.0.2.9"),
                SELLER_RATING_POSITIVE,
                "发货快",
            ),
            NOW,
        )
    await store.insert_favorite(6001, 42, NOW)

    def tombstone(player_id: int):
        return PROTOCOL.message("rolefence.RoleFenceState", player_id=player_id, owner_revision=2, version=9, home_zone=1)

    # 一批最多抹 2 条：第一批回「还有剩」，第二批抹完
    assert await store.purge_removed_role(tombstone(6001)) is True
    assert await store.purge_removed_role(tombstone(6001)) is False
    reviews = store._state.credit_reviews.values()
    assert all((r.buyer_account, r.buyer_ip, r.buyer_device_id, r.comment) == ("", "", "", "") for r in reviews)
    assert [r.rating for r in reviews] == [SELLER_RATING_POSITIVE] * 3
    assert await store.count_favorites(6001) == 0
    # 已删的角色写不进新评价
    with pytest.raises(TradeRoleConflictError):
        await _review(svc, _fact("commerce:4", 6001))

    # 卖家删角：档案整行删，之后的来源、违约登记都写不回来
    assert await store.get_credit_profile(5001) is not None
    assert await store.purge_removed_role(tombstone(5001)) is False
    assert await store.get_credit_profile(5001) is None
    for call in (
        svc.record_seller_environment(SellerEnvironmentEvent(5001, "seller-env", 1, "203.0.113.10", "dev", NOW)),
        svc.record_violation(9, ContractSeller(5001, "seller-env", 1), SellerCreditRuling(NOW, "a", "b"), execute=True),
    ):
        with pytest.raises(TradeRoleConflictError):
            await call
    assert await store.get_credit_profile(5001) is None

    # 不是墓碑的状态不许清
    with pytest.raises(InvalidRoleFenceStateError):
        await store.purge_removed_role(
            PROTOCOL.message(
                "rolefence.RoleFenceState", player_id=5002, account="seller-2", owner_revision=1, version=9, home_zone=1
            )
        )


@_async_test
async def test_forget_former_buyer_keeps_reviews_of_the_new_owner():
    role_dir, store, svc = _credit_rig({5001: "seller-env", 5002: "seller-2", 6001: "old-buyer"})
    await _review(svc, _fact("commerce:1", 6001, buyer_account="old-buyer"))
    role_dir.register(6001, "new-buyer", owner_revision=2)
    await store.merge_role_fence(role_dir.states[6001], NOW)
    await _review(svc, _fact("commerce:2", 6001, seller_player_id=5002, seller_account="seller-2", buyer_account="new-buyer"))
    await svc.forget_former_buyer(6001, "new-buyer")
    assert [r.buyer_account for r in store._state.credit_reviews.values()] == ["", "new-buyer"]


@_async_test
async def test_listing_limit_follows_seller_credit():
    async with EconomyRpcRig() as rig:
        for pid in (9001, 9002, 9003):
            rig.register_player(pid, f"acct-{pid}")

        async def put_credit(player_id: int, **fields) -> None:
            async def _tx(tx) -> None:
                await tx.save_credit_profile(
                    SellerCreditProfile(player_id, f"acct-{player_id}", owner_revision=1, **fields)
                )

            await rig.store.run_tx(_tx)

        async def sell(player_id: int, index: int, method: str = "CreateConsignment") -> int:
            fields = {"client_request_id": f"list-{player_id}-{index}", "currency_type": CURRENCY_GOLD, "duration_ms": 120_000}
            if method == "CreateConsignment":
                req = PROTOCOL.message("trade.CreateConsignmentRequest", price=100, **fields)
                resp_type = "trade.CommerceOrderResponse"
            else:
                req = PROTOCOL.message(
                    "trade.CreateAuctionLotRequest", opening_price=100, minimum_increment=1, **fields
                )
                resp_type = "trade.AuctionLotResponse"
            req.assets.items[501] = 1
            resp = await rig.call_client(method, req, resp_type, player_id, f"acct-{player_id}")
            return resp.error_message.id

        async def shown_limit(player_id: int, viewer: int) -> int:
            resp = await rig.call_client(
                "GetSellerCredit",
                PROTOCOL.message("trade.GetSellerCreditRequest", seller_player_id=player_id),
                "trade.SellerCreditResponse",
                viewer,
                f"acct-{viewer}",
            )
            assert resp.error_message.id == 0
            return resp.profile.listing_limit

        # 普通卖家：寄售占集市栏位 10 个，拍卖不占
        for index in range(BASE_MARKET_LISTING_LIMIT):
            assert await sell(9001, index) == 0
        assert await sell(9001, 100) == ERR_TRADE_ORDER_LIMIT
        assert await sell(9001, 101, "CreateAuctionLot") == 0
        # 高信誉老店多 5 个；看别人的信用不给这个数
        await put_credit(9001, risk_tier=SELLER_RISK_TIER_TRUSTED)
        for index in range(TRUSTED_SELLER_EXTRA_LISTINGS):
            assert await sell(9001, 200 + index) == 0
        assert await sell(9001, 300) == ERR_TRADE_ORDER_LIMIT
        assert await shown_limit(9001, 9001) == BASE_MARKET_LISTING_LIMIT + TRUSTED_SELLER_EXTRA_LISTINGS
        assert await shown_limit(9001, 9002) == 0

        # 受限的卖家：几种卖货合起来 5 单，拍卖也算；集市买单不受这条限制
        await put_credit(9002, risk_tier=SELLER_RISK_TIER_RESTRICTED)
        for index in range(GUARDED_SELLER_LISTING_LIMIT):
            assert await sell(9002, index, "CreateAuctionLot" if index % 2 else "CreateConsignment") == 0
        assert await sell(9002, 100) == ERR_TRADE_ORDER_LIMIT
        assert await sell(9002, 101, "CreateAuctionLot") == ERR_TRADE_ORDER_LIMIT
        assert await shown_limit(9002, 9002) == GUARDED_SELLER_LISTING_LIMIT
        buy = PROTOCOL.message(
            "trade.PlaceMarketOrderRequest",
            client_request_id="buy-order-9002",
            market_id=1,
            item_config_id=501,
            side=1,
            quantity=1,
            unit_price=10,
            currency_type=CURRENCY_GOLD,
        )
        resp = await rig.call_client("PlaceMarketOrder", buy, "trade.MarketOrderResponse", 9002, "acct-9002")
        assert resp.error_message.id == 0


@_async_test
async def test_listing_records_the_session_environment():
    async with EconomyRpcRig() as rig:
        rig.register_player(9001, "acct-9001")
        req = PROTOCOL.message(
            "trade.CreateConsignmentRequest",
            client_request_id="env-consign-1",
            currency_type=CURRENCY_GOLD,
            price=100,
            duration_ms=120_000,
        )
        req.assets.items[501] = 1

        async def enter_game(ip: str, device: str):
            return await rig.call_client(
                "GetSellerCredit",
                PROTOCOL.message("trade.GetSellerCreditRequest"),
                "trade.SellerCreditResponse",
                9001,
                "acct-9001",
                client_ip=ip,
                client_device_digest=device,
            )

        # 只是进游戏看自己的信用，不建档；挂货才建档
        await enter_game("203.0.113.10", "dev-a")
        assert await rig.store.get_credit_profile(9001) is None
        resp = await rig.call_client(
            "CreateConsignment", req, "trade.CommerceOrderResponse", 9001, "acct-9001",
            client_ip="203.0.113.10", client_device_digest="dev-a",
        )
        assert resp.error_message.id == 0
        stored = await rig.store.get_credit_profile(9001)
        assert stored.last_ip == "203.0.113.10" and stored.known_devices == ("dev-a",)
        # 有了档案之后，进游戏那一次就能发现换了人
        view = await enter_game("198.51.100.7", "dev-b")
        assert view.profile.env_credit_cleared and view.profile.env_reset_count == 1


def test_settled_trade_fact_extracts_official_escrow_only():
    now = 1_760_000_000_000
    w_base = PROTOCOL.message("trade.TradeCommerceWorkflow")
    w_base.seller_identity.account = "acct-seller"
    w_base.seller_identity.owner_revision = 2
    w_base.buyer_identity.account = "acct-buyer"
    w_base.buyer_identity.owner_revision = 1

    # 当面交易 (kind=2) 不计入
    p2p = PROTOCOL.message(
        "trade.TradeCommerceRecord",
        commerce_id=11,
        kind=COMMERCE_KIND_PLAYER_TRADE,
        status=COMMERCE_SETTLED,
        seller_player_id=101,
        buyer_player_id=202,
    )
    assert settled_trade_fact(p2p, w_base, now) is None

    # 固定价寄售 (kind=3) 计入
    consign = PROTOCOL.message(
        "trade.TradeCommerceRecord",
        commerce_id=12,
        kind=COMMERCE_KIND_CONSIGNMENT,
        status=COMMERCE_SETTLED,
        seller_player_id=101,
        buyer_player_id=202,
        unit_price=8800,
    )
    fact = settled_trade_fact(consign, w_base, now)
    assert fact is not None and fact.order_id == "commerce:12" and fact.amount_minor == 8800

    # 市场母单 (kind=4, side!=0) 不计入，子单 (side=0) 计入
    parent_mkt = PROTOCOL.message(
        "trade.TradeCommerceRecord",
        commerce_id=13,
        kind=COMMERCE_KIND_MARKET_MATCH,
        side=2,
        status=COMMERCE_SETTLED,
        seller_player_id=101,
        buyer_player_id=202,
        unit_price=100,
        quantity=5,
    )
    assert settled_trade_fact(parent_mkt, w_base, now) is None
    fill_mkt = PROTOCOL.message(
        "trade.TradeCommerceRecord",
        commerce_id=14,
        kind=COMMERCE_KIND_MARKET_MATCH,
        side=0,
        status=COMMERCE_SETTLED,
        seller_player_id=101,
        buyer_player_id=202,
        unit_price=100,
        quantity=5,
    )
    fact_fill = settled_trade_fact(fill_mkt, w_base, now)
    assert fact_fill is not None and fact_fill.amount_minor == 500

    # 拍卖 (kind=5) 取最高出价者与出价
    w_lot = PROTOCOL.message("trade.TradeCommerceWorkflow", highest_bidder=303, highest_bid=12000)
    w_lot.seller_identity.CopyFrom(w_base.seller_identity)
    w_lot.buyer_identity.CopyFrom(w_base.buyer_identity)
    lot = PROTOCOL.message(
        "trade.TradeCommerceRecord",
        commerce_id=15,
        kind=COMMERCE_KIND_AUCTION_LOT,
        status=COMMERCE_SETTLED,
        seller_player_id=101,
    )
    fact_lot = settled_trade_fact(lot, w_lot, now)
    assert fact_lot is not None and fact_lot.buyer_player_id == 303 and fact_lot.amount_minor == 12000

    # 非角色 RMB 寄售 (kind=6) 优先复用 mall_order_id；角色过户排除
    w_rmb = PROTOCOL.message("trade.TradeCommerceWorkflow")
    w_rmb.rmb.seller_account = "acct-seller"
    w_rmb.rmb.seller_owner_revision = 2
    w_rmb.rmb.buyer_account = "acct-buyer"
    w_rmb.rmb.price_fen = 3500
    w_rmb.rmb.mall_order_id = "00112233-4455-6677-8899-aabbccddeeff"
    rmb_rec = PROTOCOL.message(
        "trade.TradeCommerceRecord",
        commerce_id=16,
        kind=COMMERCE_KIND_RMB_CONSIGNMENT,
        status=COMMERCE_SETTLED,
        seller_player_id=101,
        buyer_player_id=202,
    )
    fact_rmb = settled_trade_fact(rmb_rec, w_rmb, now)
    assert fact_rmb is not None and fact_rmb.order_id == "00112233-4455-6677-8899-aabbccddeeff"
    w_rmb.rmb.character_player_id = 101
    assert settled_trade_fact(rmb_rec, w_rmb, now) is None


# -- 2. 近 7 日中位参考价 p50 与 PlayerTradeGuard --------------------------------------------------------

def test_compute_reference_price_filters_wash_and_calculates_p50():
    now = 1_760_000_000_000
    # 9 条有效 + 2 条同账号对敲 + 1 条 8 天前过期 -> 样本不足 10 笔
    samples = [
        MarketFillSample(3403, CURRENCY_GOLD, 1000 + i * 100, 1, f"s{i}", f"b{i}", now - 1000)
        for i in range(9)
    ]
    samples.append(MarketFillSample(3403, CURRENCY_GOLD, 999999, 1, "wash", "wash", now - 500))
    samples.append(MarketFillSample(3403, CURRENCY_GOLD, 10, 1, "s-old", "b-old", now - 8 * DAY_MS))
    low_ref = compute_reference_price(samples, 3403, CURRENCY_GOLD, now)
    assert low_ref.insufficient_sample is True
    assert low_ref.sample_count == 9
    assert low_ref.median_unit_price == 0

    # 补到 10 笔：价格 1000..1900 -> 偶数 p50 = (1400 + 1500) // 2 = 1450
    samples.append(MarketFillSample(3403, CURRENCY_GOLD, 1900, 1, "s9", "b9", now - 1000))
    even_ref = compute_reference_price(samples, 3403, CURRENCY_GOLD, now)
    assert even_ref.insufficient_sample is False
    assert even_ref.sample_count == 10
    assert even_ref.median_unit_price == 1450

    # 补到 11 笔：加入极高异常值 999999 -> 中位数稳健落在 1500
    samples.append(MarketFillSample(3403, CURRENCY_GOLD, 999999, 1, "s10", "b10", now - 500))
    odd_ref = compute_reference_price(samples, 3403, CURRENCY_GOLD, now)
    assert odd_ref.sample_count == 11
    assert odd_ref.median_unit_price == 1500


@_async_test
async def test_player_trade_guard_strict_and_acquaintance_modes():
    now = 1_760_000_000_000

    class FixedRef:
        async def reference_price(self, item_id: int, cur: int, now_ms: int) -> ReferencePrice:
            del now_ms
            if item_id == 9001:
                return ReferencePrice(item_id, cur, median_unit_price=10_000, sample_count=20, insufficient_sample=False)
            return ReferencePrice(item_id, cur, 0, 0, True)

    class FixedOutflow:
        def __init__(self, used: int) -> None:
            self.used = used

        async def daily_currency_outflow(self, player_id: int, currency_type: int, day_start_ms: int) -> int:
            del player_id, currency_type, day_start_ms
            return self.used

    # 方案 A：仅白名单耗材 + 每日银两上限
    guard_a = PlayerTradeGuard(
        policy=PlayerTradePolicy(
            mode=PLAYER_TRADE_MODE_STRICT_CONSUMABLES,
            consumable_items=(501,),
            max_daily_currency_amount=5_000,
        ),
        daily_out=FixedOutflow(used=2_000),
    )
    ok_seller = PROTOCOL.message("trade.TradeAssetSelection", currency_type=CURRENCY_GOLD, currency_amount=3_000)
    ok_buyer = PROTOCOL.message("trade.TradeAssetSelection")
    ok_buyer.items[501] = 2
    res_a = await guard_a.evaluate(101, 202, ok_seller, ok_buyer, now)
    assert res_a.reason == "strict_consumables_ok"

    # 超单日剩余额度 (2000 + 3001 > 5000) 被拦截
    over_seller = PROTOCOL.message("trade.TradeAssetSelection", currency_type=CURRENCY_GOLD, currency_amount=3_001)
    with pytest.raises(TradeRejection) as exc_cap:
        await guard_a.evaluate(101, 202, over_seller, ok_buyer, now)
    assert exc_cap.value.tip_id == ERR_TRADE_ASSET_NOT_TRADABLE

    # 非耗材被方案 A 拦截
    bad_item = PROTOCOL.message("trade.TradeAssetSelection")
    bad_item.items[9001] = 1
    with pytest.raises(TradeRejection) as exc_item:
        await guard_a.evaluate(101, 202, bad_item, ok_buyer, now)
    assert exc_item.value.tip_id == ERR_TRADE_ASSET_NOT_TRADABLE

    # 方案 B：熟人 7 天 + 参考价偏离保护 + 冷静锁
    guard_b = PlayerTradeGuard(
        policy=PlayerTradePolicy(
            mode=PLAYER_TRADE_MODE_ACQUAINTANCE_LOCKED,
            max_reference_deviation_pct=50,
            allow_acquaintance_cooling_lock=True,
        ),
        friends=StubFriends({(101, 202): (True, 8 * DAY_MS), (101, 303): (True, 2 * DAY_MS)}),
        prices=FixedRef(),
    )
    # 好友不满 7 天拒回
    fair_pay = PROTOCOL.message("trade.TradeAssetSelection", currency_type=CURRENCY_GOLD, currency_amount=9_000)
    with pytest.raises(TradeRejection):
        await guard_b.evaluate(101, 303, bad_item, fair_pay, now)
    # 满 7 天且在 50% 偏离带宽内放行
    res_fair = await guard_b.evaluate(101, 202, bad_item, fair_pay, now)
    assert not res_fair.require_cooling_lock and res_fair.reason == "acquaintance_fair_value_ok"
    # 偏离超过 50% (1000 vs 10000) 触发 48 小时冷静锁
    low_pay = PROTOCOL.message("trade.TradeAssetSelection", currency_type=CURRENCY_GOLD, currency_amount=1_000)
    res_lock = await guard_b.evaluate(101, 202, bad_item, low_pay, now)
    assert res_lock.require_cooling_lock and res_lock.cooling_lock_duration_ms == DEFAULT_COOLING_LOCK_DURATION_MS


# -- 3. 4 个客户端 gRPC RPC + 定向寄售 + RMB 收入争议字段测试 -------------------------------------------

class EconomyRpcRig:
    def __init__(
        self,
        *,
        credits_disabled: bool = False,
        ref_disabled: bool = False,
        player_trade_policy: PlayerTradePolicy = PlayerTradePolicy(),
        credit_policy: SellerCreditPolicy = SellerCreditPolicy(),
    ) -> None:
        self.clock = FakeClock()
        self.role_dir = StubRoleDir()
        self.store = MemoryTradeStore(PROTOCOL, role_directory=self.role_dir, clock_ms=self.clock)
        self._id = 1000
        self.key = Ed25519PrivateKey.generate()
        self.verifier = CallerVerifier((self.key.public_key(),))

        self.credits = None if credits_disabled else SellerCreditService(
            store=self.store,
            ownership=StoreOwnershipLookup(self.store),
            policy=credit_policy,
        )
        self.ref_reader = None if ref_disabled else StoreReferencePriceReader(self.store)
        self.daily_out = StoreDailyPlayerTradeTracker(self.store)
        self.engine = CommerceEngine(
            PROTOCOL,
            self.store,
            commerce_ids=self._next_id,
            op_ids=self._next_id,
            policy=TradePolicy(items=(501, 3403), currencies=(CURRENCY_GOLD,)),
            credits=self.credits,
            player_trade_guard=PlayerTradeGuard(policy=player_trade_policy, daily_out=self.daily_out),
            clock_ms=self.clock,
        )
        self.service = TradeService(
            PROTOCOL,
            self.store,
            caller_verifier=self.verifier,
            coordinator_secret=SECRET_COORDINATOR,
            home_zones=self.role_dir,
            commerce=self.engine,
            content_guard=StubContentGuard(),
            credits=self.credits,
            reference_prices=self.ref_reader,
            player_trade_policy=player_trade_policy,
            daily_outflow=self.daily_out,
            clock_ms=self.clock,
        )
        self._stack = AsyncExitStack()
        self.client: GrpcClient | None = None

    async def _next_id(self) -> int:
        self._id += 1
        return self._id

    async def __aenter__(self) -> "EconomyRpcRig":
        server, port = await serve_grpc(PROTOCOL, "127.0.0.1:0", self.service.services(), pass_context=True)
        self._stack.push_async_callback(server.stop, 0.2)
        self.client = GrpcClient(f"127.0.0.1:{port}", timeout=3.0, enable_retries=False)
        self._stack.push_async_callback(self.client.close)
        return self

    async def __aexit__(self, *args) -> None:
        await self._stack.aclose()

    def register_player(self, player_id: int, account: str, owner_revision: int = 1, home_zone: int = 1) -> None:
        self.role_dir.register(player_id, account, owner_revision=owner_revision, home_zone=home_zone)

    async def call_client(
        self, method: str, req, resp_type: str, player_id: int, account: str, owner_rev: int = 1, **session
    ):
        assert self.client is not None
        path = f"/trade.ClientPlayerJubaozhai/{method}"
        details = PROTOCOL.message(
            "SessionDetails",
            session_id=101,
            gate_instance_id="gate-1",
            session_incarnation=1,
            player_id=player_id,
            authenticated_account=account,
            owner_revision=owner_rev,
            **session,
        )
        md = session_metadata(
            details.SerializeToString(deterministic=True),
            path,
            self.key,
        )
        raw = await self.client.call(path, req.SerializeToString(deterministic=True), metadata=md)
        return PROTOCOL.parse(resp_type, raw)


@_async_test
async def test_grpc_all_four_economy_credit_rpcs_and_errors():
    policy_a = PlayerTradePolicy(
        mode=PLAYER_TRADE_MODE_STRICT_CONSUMABLES,
        consumable_items=(501, 502),
        max_daily_currency_amount=10_000,
    )
    async with EconomyRpcRig(player_trade_policy=policy_a) as rig:
        rig.register_player(7001, "acct-seller", owner_revision=2, home_zone=1)
        rig.register_player(8001, "acct-buyer", owner_revision=1, home_zone=1)
        rig.register_player(8002, "acct-other", owner_revision=1, home_zone=1)

        # 1) GetSellerCredit：默认查自己 & 查指定卖家（严格脱敏无敏感字段）
        self_credit = await rig.call_client(
            "GetSellerCredit",
            PROTOCOL.message("trade.GetSellerCreditRequest", seller_player_id=0),
            "trade.SellerCreditResponse",
            7001,
            "acct-seller",
            owner_rev=2,
        )
        assert self_credit.error_message.id == 0
        assert self_credit.profile.seller_player_id == 7001
        assert self_credit.profile.owner_revision == 2
        assert self_credit.profile.credit_score == DEFAULT_SELLER_INITIAL_SCORE
        assert self_credit.profile.ownership_changed is True  # revision > 1

        # 查不存在的卖家 -> ERR_TRADE_ORDER_NOT_FOUND
        missing_credit = await rig.call_client(
            "GetSellerCredit",
            PROTOCOL.message("trade.GetSellerCreditRequest", seller_player_id=99999),
            "trade.SellerCreditResponse",
            8001,
            "acct-buyer",
        )
        assert missing_credit.error_message.id == ERR_TRADE_ORDER_NOT_FOUND

        # 2) SubmitSellerReview：造一笔已结案固定价寄售单 (commerce_id=5001)
        consign_rec = PROTOCOL.message(
            "trade.TradeCommerceRecord",
            commerce_id=5001,
            request_key="test:settled:5001",
            kind=COMMERCE_KIND_CONSIGNMENT,
            status=COMMERCE_SETTLED,
            seller_player_id=7001,
            buyer_player_id=8001,
            unit_price=8800,
            currency_type=CURRENCY_GOLD,
            created_ms=rig.clock() - 2000,
            updated_ms=rig.clock() - 1000,
            version=3,
        )
        consign_wf = PROTOCOL.message("trade.TradeCommerceWorkflow", stage="done")
        consign_wf.seller_identity.account = "acct-seller"
        consign_wf.seller_identity.owner_revision = 2
        consign_wf.buyer_identity.account = "acct-buyer"
        consign_wf.buyer_identity.owner_revision = 1
        await _seed_commerce_record(rig.store, consign_rec, consign_wf)

        # 非买家评价 -> ERR_TRADE_ORDER_NOT_FOUND
        not_buyer = await rig.call_client(
            "SubmitSellerReview",
            PROTOCOL.message("trade.SubmitSellerReviewRequest", order_id="commerce:5001", rating=SELLER_RATING_POSITIVE),
            "trade.SubmitSellerReviewResponse",
            8002,
            "acct-other",
        )
        assert not_buyer.error_message.id == ERR_TRADE_ORDER_NOT_FOUND

        # 违规评语/超长评语/非法评分 -> 明确错误码
        bad_comment = await rig.call_client(
            "SubmitSellerReview",
            PROTOCOL.message(
                "trade.SubmitSellerReviewRequest",
                order_id="5001",
                rating=SELLER_RATING_POSITIVE,
                comment="包含禁词的内容",
            ),
            "trade.SubmitSellerReviewResponse",
            8001,
            "acct-buyer",
        )
        assert bad_comment.error_message.id == ERR_TRADE_TITLE_SENSITIVE

        too_long = await rig.call_client(
            "SubmitSellerReview",
            PROTOCOL.message(
                "trade.SubmitSellerReviewRequest",
                order_id="5001",
                rating=SELLER_RATING_POSITIVE,
                comment="a" * 201,
            ),
            "trade.SubmitSellerReviewResponse",
            8001,
            "acct-buyer",
        )
        assert too_long.error_message.id == ERR_INVALID_PARAMETER

        bad_rating = await rig.call_client(
            "SubmitSellerReview",
            PROTOCOL.message("trade.SubmitSellerReviewRequest", order_id="5001", rating=0),
            "trade.SubmitSellerReviewResponse",
            8001,
            "acct-buyer",
        )
        assert bad_rating.error_message.id == ERR_INVALID_PARAMETER

        # 正常买家好评 -> 60 -> 62，重放幂等，改评冲突
        ok_rev = await rig.call_client(
            "SubmitSellerReview",
            PROTOCOL.message(
                "trade.SubmitSellerReviewRequest",
                order_id="commerce:5001",
                rating=SELLER_RATING_POSITIVE,
                comment="发货极快",
            ),
            "trade.SubmitSellerReviewResponse",
            8001,
            "acct-buyer",
        )
        assert ok_rev.error_message.id == 0
        assert ok_rev.counted_for_score is True
        assert ok_rev.replayed is False
        assert ok_rev.profile.credit_score == 62
        assert ok_rev.profile.completed_orders == 0  # 成交数只在合同结案那笔事务里加，这张单是直接造出来的
        assert ok_rev.profile.positive_reviews == 1

        replay_rev = await rig.call_client(
            "SubmitSellerReview",
            PROTOCOL.message("trade.SubmitSellerReviewRequest", order_id="5001", rating=SELLER_RATING_POSITIVE),
            "trade.SubmitSellerReviewResponse",
            8001,
            "acct-buyer",
        )
        assert replay_rev.error_message.id == 0
        assert replay_rev.replayed is True
        assert replay_rev.profile.credit_score == 62

        conflict_rev = await rig.call_client(
            "SubmitSellerReview",
            PROTOCOL.message("trade.SubmitSellerReviewRequest", order_id="5001", rating=SELLER_RATING_NEGATIVE),
            "trade.SubmitSellerReviewResponse",
            8001,
            "acct-buyer",
        )
        assert conflict_rev.error_message.id == ERR_TRADE_REQUEST_CONFLICT

        # 3) GetMarketReferencePrice：先查样本不足，再造 10 笔市场成交子单验证真实 p50
        p50_empty = await rig.call_client(
            "GetMarketReferencePrice",
            PROTOCOL.message("trade.GetMarketReferencePriceRequest", item_config_id=3403, currency_type=CURRENCY_GOLD),
            "trade.GetMarketReferencePriceResponse",
            8001,
            "acct-buyer",
        )
        assert p50_empty.error_message.id == 0
        assert p50_empty.insufficient_sample is True
        assert p50_empty.sample_count == 0
        assert p50_empty.window_days == 7

        for idx in range(10):
            fill_rec = PROTOCOL.message(
                "trade.TradeCommerceRecord",
                commerce_id=6000 + idx,
                request_key=f"mkt-fill:{idx}",
                kind=COMMERCE_KIND_MARKET_MATCH,
                side=0,
                status=COMMERCE_SETTLED,
                seller_player_id=7001,
                buyer_player_id=8001,
                item_config_id=3403,
                unit_price=20_000 + idx * 1_000,
                quantity=2,
                currency_type=CURRENCY_GOLD,
                created_ms=rig.clock() - 5000,
                updated_ms=rig.clock() - 1000,
                version=2,
            )
            fill_wf = PROTOCOL.message("trade.TradeCommerceWorkflow", stage="done")
            fill_wf.seller_identity.account = f"seller-{idx}"
            fill_wf.buyer_identity.account = f"buyer-{idx}"
            await _seed_commerce_record(rig.store, fill_rec, fill_wf)

        p50_ok = await rig.call_client(
            "GetMarketReferencePrice",
            PROTOCOL.message("trade.GetMarketReferencePriceRequest", item_config_id=3403, currency_type=CURRENCY_GOLD),
            "trade.GetMarketReferencePriceResponse",
            8001,
            "acct-buyer",
        )
        assert p50_ok.error_message.id == 0
        assert p50_ok.insufficient_sample is False
        assert p50_ok.sample_count == 10
        assert p50_ok.median_unit_price == 24_500

        bad_p50 = await rig.call_client(
            "GetMarketReferencePrice",
            PROTOCOL.message("trade.GetMarketReferencePriceRequest", item_config_id=0, currency_type=CURRENCY_GOLD),
            "trade.GetMarketReferencePriceResponse",
            8001,
            "acct-buyer",
        )
        assert bad_p50.error_message.id == ERR_INVALID_PARAMETER

        # 4) GetPlayerTradeQuota：造一笔当日当面交易流出 2500，验证剩余 7500 / 10000
        p2p_rec = PROTOCOL.message(
            "trade.TradeCommerceRecord",
            commerce_id=7001,
            request_key="p2p:7001",
            kind=COMMERCE_KIND_PLAYER_TRADE,
            status=COMMERCE_SETTLED,
            seller_player_id=8001,
            buyer_player_id=7001,
            created_ms=rig.clock() - 100,
            updated_ms=rig.clock() - 50,
            version=2,
        )
        p2p_wf = PROTOCOL.message("trade.TradeCommerceWorkflow", stage="done")
        p2p_wf.seller_assets.currency_type = CURRENCY_GOLD
        p2p_wf.seller_assets.currency_amount = 2_500
        await _seed_commerce_record(rig.store, p2p_rec, p2p_wf)

        quota = await rig.call_client(
            "GetPlayerTradeQuota",
            PROTOCOL.message("trade.GetPlayerTradeQuotaRequest", currency_type=CURRENCY_GOLD),
            "trade.GetPlayerTradeQuotaResponse",
            8001,
            "acct-buyer",
        )
        assert quota.error_message.id == 0
        assert quota.mode == PLAYER_TRADE_MODE_STRICT_CONSUMABLES
        assert quota.daily_currency_limit == 10_000
        assert quota.daily_currency_used == 2_500
        assert quota.daily_currency_remaining == 7_500
        assert list(quota.consumable_item_ids) == [501, 502]

        bad_quota = await rig.call_client(
            "GetPlayerTradeQuota",
            PROTOCOL.message("trade.GetPlayerTradeQuotaRequest", currency_type=99),
            "trade.GetPlayerTradeQuotaResponse",
            8001,
            "acct-buyer",
        )
        assert bad_quota.error_message.id == ERR_INVALID_PARAMETER


@_async_test
async def test_grpc_disabled_features_and_acquaintance_quota_defaults():
    policy_b = PlayerTradePolicy(mode=PLAYER_TRADE_MODE_ACQUAINTANCE_LOCKED, max_daily_currency_amount=5_000)
    with pytest.raises(ValueError, match="friend lookup"):
        policy_b.validate()  # 正式配置里选不了：好友查询与交割后的物品锁都还没有
    PlayerTradePolicy(mode=PLAYER_TRADE_MODE_STRICT_CONSUMABLES).validate()
    async with EconomyRpcRig(credits_disabled=True, ref_disabled=True, player_trade_policy=policy_b) as rig:
        rig.register_player(8101, "acct-8101")
        r1 = await rig.call_client(
            "GetSellerCredit",
            PROTOCOL.message("trade.GetSellerCreditRequest", seller_player_id=8101),
            "trade.SellerCreditResponse",
            8101,
            "acct-8101",
        )
        assert r1.error_message.id == ERR_TRADE_FEATURE_DISABLED
        r2 = await rig.call_client(
            "SubmitSellerReview",
            PROTOCOL.message("trade.SubmitSellerReviewRequest", order_id="1", rating=SELLER_RATING_POSITIVE),
            "trade.SubmitSellerReviewResponse",
            8101,
            "acct-8101",
        )
        assert r2.error_message.id == ERR_TRADE_FEATURE_DISABLED
        r3 = await rig.call_client(
            "GetMarketReferencePrice",
            PROTOCOL.message("trade.GetMarketReferencePriceRequest", item_config_id=3403, currency_type=CURRENCY_GOLD),
            "trade.GetMarketReferencePriceResponse",
            8101,
            "acct-8101",
        )
        assert r3.error_message.id == ERR_TRADE_FEATURE_DISABLED
        r4 = await rig.call_client(
            "GetPlayerTradeQuota",
            PROTOCOL.message("trade.GetPlayerTradeQuotaRequest", currency_type=CURRENCY_GOLD),
            "trade.GetPlayerTradeQuotaResponse",
            8101,
            "acct-8101",
        )
        assert r4.error_message.id == 0
        assert r4.min_friend_duration_ms == DEFAULT_MIN_FRIEND_DURATION_MS
        assert r4.max_reference_deviation_pct == DEFAULT_MAX_REFERENCE_DEVIATION_PCT
        assert r4.cooling_lock_duration_ms == DEFAULT_COOLING_LOCK_DURATION_MS


@_async_test
async def test_designated_buyer_consignment_and_rmb_dispute_fields():
    async with EconomyRpcRig() as rig:
        rig.register_player(9001, "seller-a", home_zone=1)
        rig.register_player(9002, "buyer-ok", home_zone=1)
        rig.register_player(9003, "buyer-other", home_zone=1)

        # 指定不存在买家 -> ERR_TRADE_COUNTERPARTY_UNKNOWN
        req_unknown = PROTOCOL.message(
            "trade.CreateConsignmentRequest",
            client_request_id="desig-unknown-1",
            currency_type=CURRENCY_GOLD,
            price=1000,
            duration_ms=120_000,
            designated_buyer_player_id=999999,
        )
        req_unknown.assets.items[501] = 1
        resp_unk = await rig.call_client(
            "CreateConsignment", req_unknown, "trade.CommerceOrderResponse", 9001, "seller-a"
        )
        assert resp_unk.error_message.id == ERR_TRADE_COUNTERPARTY_UNKNOWN

        # 指定自己 -> ERR_TRADE_CANNOT_TRADE_SELF
        req_self = PROTOCOL.message(
            "trade.CreateConsignmentRequest",
            client_request_id="desig-self-0001",
            currency_type=CURRENCY_GOLD,
            price=1000,
            duration_ms=120_000,
            designated_buyer_player_id=9001,
        )
        req_self.assets.items[501] = 1
        resp_self = await rig.call_client("CreateConsignment", req_self, "trade.CommerceOrderResponse", 9001, "seller-a")
        assert resp_self.error_message.id == ERR_TRADE_CANNOT_TRADE_SELF

        # 指定 9002 成功，且视图带出 designated_buyer_player_id=9002
        req_ok = PROTOCOL.message(
            "trade.CreateConsignmentRequest",
            client_request_id="desig-ok-000001",
            currency_type=CURRENCY_GOLD,
            price=1000,
            duration_ms=120_000,
            designated_buyer_player_id=9002,
        )
        req_ok.assets.items[501] = 1
        resp_ok = await rig.call_client("CreateConsignment", req_ok, "trade.CommerceOrderResponse", 9001, "seller-a")
        assert resp_ok.error_message.id == 0
        assert resp_ok.order.designated_buyer_player_id == 9002
        lid = int(resp_ok.order.order_id)

        # 将合同置为 open 后测试：非指定买家 9003 被拒，指定买家 9002 可买
        async def _open(tx):
            r = await tx.lock_commerce(lid)
            wf = PROTOCOL.message("trade.TradeCommerceWorkflow")
            wf.ParseFromString(bytes(r.workflow_proto))
            wf.stage = "open"
            await tx.save_commerce(r, wf, rig.clock())

        await rig.store.run_tx(_open)

        buy_other = await rig.call_client(
            "BuyConsignment",
            PROTOCOL.message("trade.BuyConsignmentRequest", listing_id=str(lid), client_request_id="buy-other-001"),
            "trade.CommerceOrderResponse",
            9003,
            "buyer-other",
        )
        assert buy_other.error_message.id == ERR_TRADE_ORDER_STATE_CONFLICT

        buy_target = await rig.call_client(
            "BuyConsignment",
            PROTOCOL.message("trade.BuyConsignmentRequest", listing_id=str(lid), client_request_id="buy-target-01"),
            "trade.CommerceOrderResponse",
            9002,
            "buyer-ok",
        )
        assert buy_target.error_message.id == 0
        assert buy_target.order.buyer_player_id == 9002

    # parse_rmb_listing_view 校验 designated_only 字段
    view = parse_rmb_listing_view(
        PROTOCOL,
        {
            "listingId": "10001",
            "sellerPlayerId": "9001",
            "marketZone": 1,
            "assetKind": "ITEMS",
            "title": "定向神兵",
            "priceFen": 5000,
            "feeBps": 500,
            "coolingMs": 0,
            "noticeEndMs": 1000,
            "saleEndMs": 2000,
            "state": "LISTED",
            "phase": "ON_SALE",
            "orderId": "",
            "designatedBuyerAccount": "buyer-acct",
        },
    )
    assert view.designated_only is True

    # MallAdapter.rmb_incomes 校验 dispute_frozen_fen & dispute_case_id
    adapter = MallAdapter(
        PROTOCOL,
        "http://127.0.0.1:18080",
        b"gateway-secret-0123456789abcdef01",
        b"delivery-secret-0123456789abcdef0",
    )

    async def _fake_consignment_call(action: str, payload: dict, *, expect_json: bool = True):
        assert action == "incomes"
        return {
            "incomes": [
                {
                    "orderId": "00112233-4455-6677-8899-aabbccddeeff",
                    "grossFen": 10_000,
                    "feeFen": 500,
                    "netFen": 9_500,
                    "reservedFen": 1_000,
                    "paidFen": 2_000,
                    "forfeitedFen": 0,
                    "disputeFrozenFen": 1_500,
                    "disputeCaseId": "DISP-2026-01",
                    "availableMs": 1_760_000_000_000,
                }
            ]
        }

    adapter.consignment_call = _fake_consignment_call  # type: ignore[method-assign]
    inc_resp = await adapter.rmb_incomes("seller-a")
    assert len(inc_resp.incomes) == 1
    assert inc_resp.incomes[0].dispute_frozen_fen == 1_500
    assert inc_resp.incomes[0].dispute_case_id == "DISP-2026-01"

    # RmbConsignments.create 定向买家校验（查目录、禁同账号）+ rmb_register 透传 designatedBuyerAccount
    async with EconomyRpcRig() as rig:
        rig.register_player(9101, "rmb-seller", owner_revision=1, home_zone=1)
        rig.register_player(9102, "rmb-buyer", owner_revision=1, home_zone=1)
        rig.register_player(9103, "rmb-seller", owner_revision=1, home_zone=1)

        class StubRmbDir:
            def __init__(self, owners: dict[int, tuple[str, int]]) -> None:
                self._owners = owners

            async def lookup(self, player_id: int):
                acct, rev = self._owners[player_id]
                out = PROTOCOL.message("data_service.AccountRoleOwnership", account=acct, owner_revision=rev)
                out.role.player_id = player_id
                return out

            async def begin(self, req):
                raise NotImplementedError

            async def confirm(self, req):
                raise NotImplementedError

            async def cancel(self, req):
                raise NotImplementedError

            async def transfer(self, req):
                raise NotImplementedError

            async def role_slot_full(self, account: str) -> bool:
                return False

        class NoopSealer:
            async def seal(self, seal_msg) -> None:
                return None

        rmb = RmbConsignments(
            PROTOCOL,
            rig.engine,
            adapter,
            StubRmbDir({9101: ("rmb-seller", 1), 9102: ("rmb-buyer", 1), 9103: ("rmb-seller", 1)}),
            NoopSealer(),
            credits=rig.credits,
        )
        orig = RoleOriginal(player_id=9101, account="rmb-seller", owner_revision=1)
        # 指定同账号其他角色 -> ERR_TRADE_CANNOT_TRADE_SELF
        bad_rmb = PROTOCOL.message(
            "trade.CreateRmbConsignmentRequest",
            client_request_id="rmb-desig-self1",
            price_fen=5000,
            title="定向灵石",
            designated_buyer_player_id=9103,
        )
        bad_rmb.assets.items[501] = 1
        with pytest.raises(TradeRejection) as exc_rmb_self:
            await rmb.create(orig, "rmb-seller", 9101, 1, 1, bad_rmb)
        assert exc_rmb_self.value.tip_id == ERR_TRADE_CANNOT_TRADE_SELF

        # 指定不同账号角色 -> 写入 designated_buyer_account
        good_rmb = PROTOCOL.message(
            "trade.CreateRmbConsignmentRequest",
            client_request_id="rmb-desig-good1",
            price_fen=5000,
            title="定向灵石",
            designated_buyer_player_id=9102,
        )
        good_rmb.assets.items[501] = 1
        rec_rmb = await rmb.create(orig, "rmb-seller", 9101, 1, 1, good_rmb)
        wf_rmb = PROTOCOL.message("trade.TradeCommerceWorkflow")
        wf_rmb.ParseFromString(bytes(rec_rmb.workflow_proto))
        assert wf_rmb.rmb.designated_buyer_account == "rmb-buyer"


# -- 4. SqlTradeStore 卖家信用列的往返 -------------------------------------------------------------------


class _RowEchoPool:
    """记下执行过的语句；对 `rows` 里登记过的片段回给定的行。"""

    def __init__(self, rows: dict[str, list[tuple]]) -> None:
        self.rows = rows
        self.executed: list[tuple[str, tuple]] = []
        self.rowcount = 1
        self._last: list[tuple] = []

    def acquire(self):
        return self

    def cursor(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return None

    async def begin(self):
        return None

    commit = rollback = begin

    async def execute(self, sql: str, args=()):
        self.executed.append((sql, tuple(args or ())))
        self._last = next((rows for part, rows in self.rows.items() if part in sql), [])

    async def fetchall(self):
        return self._last

    async def fetchone(self):
        return self._last[0] if self._last else None

    def last(self, part: str) -> tuple[str, tuple]:
        return next(item for item in reversed(self.executed) if part in item[0])


@_async_test
async def test_sql_trade_store_seller_credit_rows_round_trip():
    pool = _RowEchoPool({})
    store = SqlTradeStore(pool, PROTOCOL)

    profile = SellerCreditProfile(
        1001, "acct-1", 3, completed_orders=7, positive_reviews=2, violation_count=1, last_ip="1.2.3.4",
        known_devices=("dev-1",), known_networks=("1.2.3.0/24",), env_credit_cleared=True, env_reset_count=2,
        cleared=ClearedSellerCredit(4, 3, 2, ("dev-0",), ("9.9.9.0/24",), SellerCreditRuling(5, "op", "why", "ap", "77")),
        credit_score=64, risk_tier=SELLER_RISK_TIER_RESTRICTED,
    )

    async def write(tx) -> None:
        await tx.save_credit_profile(profile)
        await tx.save_seller_violation(
            SellerViolationRecord(88, ContractSeller(1001, "acct-1", 3), SellerCreditRuling(6, "op", "why", "ap", "78"))
        )
        await tx.save_seller_review(
            SellerReviewRecord("commerce:1", 1001, 3, 2001, "buyer-1", "9.9.9.9", "d-9", 1, True, "good", 1000)
        )

    await store.run_tx(write)
    # 存进去的那一行原样读回来，写与读的列序因此对得上
    _, saved = pool.last("INSERT INTO `trade_seller_credit`")
    pool.rows["FROM `trade_seller_credit`"] = [saved]
    assert await store.get_credit_profile(1001) == profile
    _, violation = pool.last("INSERT INTO `trade_seller_violation`")
    pool.rows["FROM `trade_seller_violation`"] = [(*violation, "", 0, "", "", "")]
    _, review = pool.last("INSERT INTO `trade_seller_review`")
    pool.rows["FROM `trade_seller_review` WHERE `order_id`"] = [review]
    pool.rows["SELECT COUNT(*) FROM (SELECT `buyer_account`"] = [(2,)]

    async def read(tx):
        return (
            await tx.get_seller_violation(88),
            await tx.get_seller_review("commerce:1"),
            await tx.count_pair_scored_reviews(1001, 3, "buyer-1", "9.9.9.9", "d-9", 0, 9999),
            await tx.forget_buyer(2001, "keep"),
        )

    found, review_rec, pairs, more = await store.run_tx(read)
    assert found.seller == ContractSeller(1001, "acct-1", 3) and found.ruling.approval_id == "78"
    assert found.revocation.at_ms == 0
    assert review_rec.comment == "good" and pairs == 2 and more is False
    pool.rowcount = 0
    with pytest.raises(StoreUnavailableError):
        await store.run_tx(lambda tx: tx.save_violation_revocation(88, SellerCreditRuling(9, "op", "why")))


# -- 5. Runtime("local") 单进程 Gate TCP 端到端验证（481 / 482 / 483 / 484） -----------------------------

async def _tcp_call(client, call_id: int, message_name: str, **fields):
    p = client.protocol
    message_id = p.message_ids[message_name]
    request = p.message(p.routes[message_id].request_type, **fields)
    return await client.rpc(message_id, call_id, request)


def test_local_runtime_gate_tcp_economy_credit_rpcs_end_to_end(tmp_path):
    async def exercise():
        settings = _settings(tmp_path)
        async with Runtime(settings, "local", dev_token=TOKEN) as runtime:
            assert runtime.local_services is not None
            async with _enter(runtime, account="seller_e2e") as (client_seller, seller_id):
                async with _enter(runtime, account="buyer_e2e") as (client_buyer, buyer_id):
                    # 481: GetSellerCredit
                    credit_resp = await _tcp_call(
                        client_buyer,
                        101,
                        "ClientPlayerJubaozhaiGetSellerCredit",
                        seller_player_id=seller_id,
                    )
                    assert credit_resp.error_message.id == 0
                    assert credit_resp.profile.seller_player_id == seller_id
                    assert credit_resp.profile.credit_score == DEFAULT_SELLER_INITIAL_SCORE

                    # 482: SubmitSellerReview（先写入一笔已结案托管寄售单，验证好评涨分与幂等重放）
                    now_ms = runtime.local_services.trade_store.now_ms()
                    settled_rec = runtime.protocol.message(
                        "trade.TradeCommerceRecord",
                        commerce_id=88001,
                        request_key="e2e:consign:88001",
                        kind=COMMERCE_KIND_CONSIGNMENT,
                        status=COMMERCE_SETTLED,
                        seller_player_id=seller_id,
                        buyer_player_id=buyer_id,
                        unit_price=5_000,
                        currency_type=CURRENCY_GOLD,
                        created_ms=now_ms - 2_000,
                        updated_ms=now_ms - 1_000,
                        version=2,
                    )
                    settled_wf = runtime.protocol.message("trade.TradeCommerceWorkflow", stage="done")
                    settled_wf.seller_identity.account = "seller_e2e"
                    settled_wf.seller_identity.owner_revision = 1
                    settled_wf.buyer_identity.account = "buyer_e2e"
                    settled_wf.buyer_identity.owner_revision = 1
                    await _seed_commerce_record(runtime.local_services.trade_store, settled_rec, settled_wf)

                    review_resp = await _tcp_call(
                        client_buyer,
                        102,
                        "ClientPlayerJubaozhaiSubmitSellerReview",
                        order_id="commerce:88001",
                        rating=SELLER_RATING_POSITIVE,
                        comment="交易顺利",
                    )
                    assert review_resp.error_message.id == 0
                    assert review_resp.counted_for_score is True
                    assert review_resp.replayed is False
                    assert review_resp.profile.credit_score == 62
                    assert review_resp.profile.positive_reviews == 1

                    # 再次查 481 确认信用分已更新
                    credit_after = await _tcp_call(
                        client_buyer,
                        103,
                        "ClientPlayerJubaozhaiGetSellerCredit",
                        seller_player_id=seller_id,
                    )
                    assert credit_after.error_message.id == 0
                    assert credit_after.profile.credit_score == 62

                    # 483: GetMarketReferencePrice（先不足 10 笔，补齐 10 笔真实成交后验证 p50）
                    p50_before = await _tcp_call(
                        client_buyer,
                        104,
                        "ClientPlayerJubaozhaiGetMarketReferencePrice",
                        item_config_id=3403,
                        currency_type=CURRENCY_GOLD,
                    )
                    assert p50_before.error_message.id == 0
                    assert p50_before.insufficient_sample is True
                    assert p50_before.window_days == 7

                    for i in range(10):
                        fill = runtime.protocol.message(
                            "trade.TradeCommerceRecord",
                            commerce_id=89000 + i,
                            request_key=f"e2e:fill:{i}",
                            kind=COMMERCE_KIND_MARKET_MATCH,
                            side=0,
                            status=COMMERCE_SETTLED,
                            seller_player_id=seller_id,
                            buyer_player_id=buyer_id,
                            item_config_id=3403,
                            unit_price=10_000 + i * 200,
                            quantity=1,
                            currency_type=CURRENCY_GOLD,
                            created_ms=now_ms - 5_000,
                            updated_ms=now_ms - 500,
                            version=2,
                        )
                        fw = runtime.protocol.message("trade.TradeCommerceWorkflow", stage="done")
                        fw.seller_identity.account = f"e2e-s-{i}"
                        fw.buyer_identity.account = f"e2e-b-{i}"
                        await _seed_commerce_record(runtime.local_services.trade_store, fill, fw)

                    p50_after = await _tcp_call(
                        client_buyer,
                        105,
                        "ClientPlayerJubaozhaiGetMarketReferencePrice",
                        item_config_id=3403,
                        currency_type=CURRENCY_GOLD,
                    )
                    assert p50_after.error_message.id == 0
                    assert p50_after.insufficient_sample is False
                    assert p50_after.sample_count == 10
                    assert p50_after.median_unit_price == 10_900

                    # 484: GetPlayerTradeQuota
                    quota_resp = await _tcp_call(
                        client_seller,
                        106,
                        "ClientPlayerJubaozhaiGetPlayerTradeQuota",
                        currency_type=CURRENCY_GOLD,
                    )
                    assert quota_resp.error_message.id == 0
                    assert quota_resp.currency_type == CURRENCY_GOLD
                    assert quota_resp.server_now_ms > 0

    asyncio.run(exercise())


# -- 6. 行情短时缓存 -------------------------------------------------------------------------------------

@_async_test
async def test_market_quotes_share_one_fetch_and_never_keep_failures(monkeypatch):
    calls: list[tuple] = []
    release = asyncio.Event()
    clock = [100.0]

    class Store:
        fail = False

        async def query_market_depth(self, *key):
            calls.append(key)
            await release.wait()
            if self.fail:
                raise StoreUnavailableError("db down")
            return [(10, len(calls))], []

    class Prices:
        async def reference_price(self, item_config_id, currency_type, now_ms):
            calls.append(("price", item_config_id, currency_type, now_ms))
            return ReferencePrice(item_config_id, currency_type, median_unit_price=now_ms)

    store = Store()
    quotes = CachedMarketQuotes(store, Prices(), monotonic=lambda: clock[0])

    # 同时到的三个请求只查一次；发起的那个中途断开，不影响别人
    first, second, third = (asyncio.create_task(quotes.market_depth(1, 501, 0)) for _ in range(3))
    await asyncio.sleep(0)
    first.cancel()
    release.set()
    assert await second == await third == ([(10, 1)], [])
    assert first.cancelled() and calls == [(1, 501, 0)]

    # 有效期内不再查，过期再查；别的物品各查各的
    assert await quotes.market_depth(1, 501, 0) == ([(10, 1)], [])
    await quotes.market_depth(1, 502, 0)
    clock[0] += 2.0
    assert await quotes.market_depth(1, 501, 0) == ([(10, 3)], [])
    assert calls == [(1, 501, 0), (1, 502, 0), (1, 501, 0)]

    # 失败不留：下一个请求重新查
    clock[0] += 2.0
    store.fail = True
    with pytest.raises(StoreUnavailableError):
        await quotes.market_depth(1, 501, 0)
    store.fail = False
    assert await quotes.market_depth(1, 501, 0) == ([(10, 5)], [])

    # 参考价按物品与币种缓存，与查询时刻无关
    assert (await quotes.reference_price(501, 0, 7)).median_unit_price == 7
    clock[0] += 9.0
    assert (await quotes.reference_price(501, 0, 8)).median_unit_price == 7
    clock[0] += 1.0
    assert (await quotes.reference_price(501, 0, 9)).median_unit_price == 9

    monkeypatch.setattr("xuanming.trade.market_quotes._MAX_KEYS", 2)
    await quotes.market_depth(1, 777, 0)
    assert len(quotes._entries) == 2


@_async_test
async def test_reads_that_must_stay_bounded_enter_their_indexes():
    pool = _RowEchoPool({"SELECT COUNT(*) FROM (SELECT 1": [(3,)]})
    store = SqlTradeStore(pool, PROTOCOL)

    # 我的交易：买、卖两侧各按自己的历史时刻索引取一页再合并
    await store.list_commerce_orders(1001, CommerceCursor(50, 7), 20)
    sql, args = pool.last("UNION ALL")
    assert "`seller_player_id`=%s" in sql and "`buyer_history_ms`>%s" in sql and " OR `buyer_player_id`" not in sql
    assert args == (1001, 50, 50, 7, 20, 1001, 50, 50, 7, 20, 20)
    await store.list_market_orders(1001, CommerceCursor(50, 7), 20)
    assert "ORDER BY `seller_history_ms`,`commerce_id`" in pool.executed[-1][0]

    # 到点与人工扫描逐个列出 64 个片号，不然片号打头的索引用不上
    await store.list_due_commerce(9, 100)
    assert pool.executed[-1][1] == (9, *range(64), 100)
    await store.list_due_commerce(9, 100, frozenset({3, 1}))
    assert pool.executed[-1][1] == (9, 1, 3, 100)
    await store.list_manual_commerce(1, 2, 50)
    assert pool.executed[-1][1] == (*range(64), 1, 1, 2, 50)

    # 盘口先取最优的若干张再合计；商品列表只数到翻得到的页
    await store.query_market_depth(1, 501, 0)
    assert [args for sql, args in pool.executed[-2:]] == [(2, 1, 501, 0, 2000, 50), (1, 1, 501, 0, 2000, 50)]
    query = ListingQuery(tab=2, category=1, subcategory=0, sort=1, now_ms=5)
    assert await store.count_listings(query, 1000) == 3 and pool.executed[-1][1][-1] == 1000

    # 过户前的在途检查：两侧各查一次，只读没结案的
    state = PROTOCOL.message("rolefence.RoleFenceState", player_id=1001, account="a", owner_revision=1, version=1, home_zone=1)
    pool.executed.clear()
    assert await store.run_tx(lambda tx: tx.role_pending_blocker(state)) == ""
    pending = [sql for sql, _ in pool.executed if "FROM `trade_commerce`" in sql]
    assert len(pending) == 2 and all("`status` NOT IN (7,11)" in sql for sql in pending)

    # 新建合同写上片号、成交时刻与两侧的历史时刻
    fill = PROTOCOL.message(
        "trade.TradeCommerceRecord", commerce_id=130, request_key="k", kind=4, side=0, status=COMMERCE_SETTLED,
        seller_player_id=1, created_ms=40, updated_ms=60,
    )
    await store.run_tx(lambda tx: tx.insert_commerce(fill))
    assert pool.last("INSERT INTO `trade_commerce`")[1][-4:] == (130 % 64, 60, 40, 0)
