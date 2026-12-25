"""C++ da97bfb11..b2aa309f9 剩余 Go 微服务增量移植单测：
1. Steam DLC 权益核验与 M-8 发行渠道门禁矩阵；
2. Trade 仙途轻享卡集市挂单上限扩容（10 -> 20）与 SQL 行锁计数；
3. Friend BatchCheckSocialRelations 双向好友最低结交时长 min_friend_duration_ms；
4. DataService 聊天存档资料（等级、气泡、底纹）与展示资料的等级：读不到要留空，不能当成 0 级；
5. Chat 服务端权威覆写 bubble_skin_id / share_card_skin_id 与 fail-open 容错。
"""

from __future__ import annotations

import asyncio
import functools
import json
import time
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import pytest

from xuanming.chat import (
    ActorIdentity as ChatActorIdentity,
    ChatRules,
    ERR_LEVEL_TOO_LOW,
    GrpcProfileReader,
    MemoryChatStore,
    PlayerProfile,
    StoreUnavailableError as ChatStoreUnavailableError,
)
from xuanming.chat.model import CHANNEL_PRIVATE, CHANNEL_WORLD
from xuanming.data_service.service import DataService
from xuanming.data_service.sql_store import (
    PLAYER_STORE_KIND_CHARACTER,
    PLAYER_STORE_KIND_PROFILE,
    SqlStore as DataServiceSqlStore,
    extract_chat_showcase_skins,
)
from xuanming.friend import (
    ERR_INVALID_PARAMETER as FRIEND_ERR_INVALID_PARAMETER,
    FriendRules,
    FriendService,
    MemoryFriendStore,
    SqlFriendStore,
)
from xuanming.grpc_runtime import sign_service_call
from xuanming.payment import (
    CHANNEL_STEAM_DLC,
    ChannelCallError,
    ChannelError,
    DIST_DOUYIN_MINIGAME_UNLICENSED,
    DIST_GLOBAL_ANDROID,
    DIST_GLOBAL_IOS,
    DIST_STEAM_PC,
    DIST_WECHAT_MINIGAME_UNLICENSED,
    FOUNDER_SUPPORTER_DLC_SKU,
    HttpResponseData,
    NAME_STEAM_DLC,
    SteamDlcChannel,
    SteamDlcConfig,
    SteamDlcVerifier,
    default_steam_dlc_catalog,
    resolve_distribution_policy,
)
from xuanming.protocol import Protocol
from xuanming.trade import (
    BASE_MARKET_LISTING_LIMIT,
    COMMERCE_CANCELLED,
    COMMERCE_KIND_CONSIGNMENT,
    COMMERCE_KIND_MARKET_MATCH,
    COMMERCE_SETTLED,
    CURRENCY_BIND_GOLD,
    CURRENCY_GOLD,
    CommerceEngine,
    ERR_INVALID_PARAMETER as TRADE_ERR_INVALID_PARAMETER,
    ERR_TRADE_ORDER_LIMIT,
    LIGHT_CARD_MARKET_LISTING_LIMIT,
    MemoryTradeStore,
    RoleOriginal,
    SqlTradeStore,
    TradePolicy,
    TradeRejection,
    make_redis_afk_pass_checker,
)

PROTOCOL = Protocol()


def _async_test(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        return asyncio.run(fn(*args, **kwargs))

    return wrapper


# ===========================================================================
# 1. Steam DLC 权益核验与 M-8 发行渠道门禁矩阵
# ===========================================================================


@_async_test
async def test_steam_dlc_verifier_grant_and_refund_revocation() -> None:
    owned = True
    seen_urls: list[str] = []

    async def transport(method: str, url: str, headers, body) -> HttpResponseData:
        assert method == "GET"
        seen_urls.append(url)
        parts = urlsplit(url)
        qs = parse_qs(parts.query)
        if parts.path != "/ISteamUser/CheckAppOwnership/v3/":
            return HttpResponseData(status=404, headers={}, body=b"")
        if qs.get("key") != ["secret-publisher-key"] or qs.get("appid") != ["3100001"]:
            return HttpResponseData(status=403, headers={}, body=b"")
        if owned:
            payload = {
                "appownership": {
                    "ownsapp": True,
                    "permanent": True,
                    "timestamp": "2026-11-27T10:00:00Z",
                    "result": "OK",
                }
            }
        else:
            payload = {
                "appownership": {
                    "ownsapp": False,
                    "permanent": False,
                    "result": "OK",
                }
            }
        return HttpResponseData(
            status=200,
            headers={"Content-Type": "application/json"},
            body=json.dumps(payload).encode("utf-8"),
        )

    assert SteamDlcChannel is SteamDlcVerifier
    assert NAME_STEAM_DLC == CHANNEL_STEAM_DLC == "steam_dlc"
    assert default_steam_dlc_catalog(0) == {}

    verifier = SteamDlcVerifier(
        SteamDlcConfig(
            base_url="https://steam.test.local/",
            publisher_api_key="secret-publisher-key",
            founder_dlc_app_id=3100001,
        ),
        clock_ms=lambda: 1_800_000_000_000,
        transport=transport,
    )
    assert verifier.dlc_app_id_for_sku(FOUNDER_SUPPORTER_DLC_SKU) == 3100001
    assert verifier.bundle_for_app_id(3100001) is not None

    # 1. 首次核验通过：映射「留灯院创始支持者典藏包」纯外观/便利内容（0 战力加成）。
    res = await verifier.verify_ownership("76561198012345678", 3100001, previously_granted=False)
    assert res.owned is True
    assert res.permanent is True
    assert res.revoked is False
    assert res.transaction_id == "steam-dlc:3100001:76561198012345678"
    assert res.purchased_ms > 0
    assert res.bundle.light_card_season_days == 90
    assert res.bundle.appearance_card_item_id == 3402
    assert res.bundle.appearance_card_count == 3
    assert res.bundle.showcase_cosmetic_id == 13
    assert res.bundle.founder_title_key == "title_founder_lamp"
    assert res.bundle.price_minor_cny == 4800
    assert res.bundle.price_minor_usd == 699

    pay, rev, ok = res.to_payment_or_revocation(99001, 1_800_000_001_000)
    assert ok is True
    assert rev is None
    assert pay is not None
    assert pay.transaction_id == "steam-dlc:3100001:76561198012345678"
    assert pay.order_id == "steam-dlc:3100001:76561198012345678:99001"
    assert pay.product_id == FOUNDER_SUPPORTER_DLC_SKU
    assert pay.amount_minor == 4800
    assert pay.currency == "CNY"
    assert pay.store_priced is True

    # 2. Steam 侧退款后复查（previously_granted=True 且 ownsapp=False）触发撤回钩子。
    owned = False
    rev_res = await verifier.verify_ownership("76561198012345678", 3100001, previously_granted=True)
    assert rev_res.owned is False
    assert rev_res.revoked is True
    pay2, rev2, ok2 = rev_res.to_payment_or_revocation(99001, 1_800_000_002_000)
    assert ok2 is False
    assert pay2 is None
    assert rev2 is not None
    assert rev2.revoked is True
    assert rev2.transaction_id == "steam-dlc:3100001:76561198012345678"
    assert rev2.detail == "steam_dlc_ownership_revoked"

    # 3. 未曾发放且未持有：不产生支付也不产生撤回。
    unowned = await verifier.verify_ownership("76561198012345678", 3100001, previously_granted=False)
    assert unowned.owned is False
    assert unowned.revoked is False
    assert unowned.to_payment_or_revocation(99001, 1_800_000_003_000) == (None, None, False)
    assert len(seen_urls) == 3


@_async_test
async def test_steam_dlc_verifier_validation_and_fail_closed_errors() -> None:
    with pytest.raises(ValueError, match="api key"):
        SteamDlcVerifier(SteamDlcConfig(publisher_api_key="  ", founder_dlc_app_id=3100001))
    with pytest.raises(ValueError, match="app id"):
        SteamDlcVerifier(SteamDlcConfig(publisher_api_key="k", founder_dlc_app_id=0))

    reply_box: list[HttpResponseData | Exception] = []

    async def transport(method: str, url: str, headers, body) -> HttpResponseData:
        item = reply_box.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    fixed_now = 1_777_000_000_000
    verifier = SteamDlcVerifier(
        SteamDlcConfig(
            base_url="https://partner.steam-api.com",
            publisher_api_key="super-secret-steam-key",
            founder_dlc_app_id=3100001,
        ),
        clock_ms=lambda: fixed_now,
        transport=transport,
    )

    # SteamID 与 DLC AppID 校验
    with pytest.raises(ValueError, match="numeric"):
        await verifier.verify_ownership("not-digits", 3100001)
    with pytest.raises(ValueError, match="unknown dlc app id"):
        await verifier.verify_ownership("76561198012345678", 9999999)

    # HTTP 非 200 -> ChannelCallError
    reply_box.append(HttpResponseData(status=502, headers={}, body=b"bad gateway"))
    with pytest.raises(ChannelCallError) as exc_http:
        await verifier.verify_ownership("76561198012345678", 3100001)
    assert exc_http.value.status == 502

    # 业务 result != OK -> ChannelCallError
    reply_box.append(
        HttpResponseData(status=200, headers={}, body=b'{"appownership":{"result":"Failure","ownsapp":false}}')
    )
    with pytest.raises(ChannelCallError) as exc_biz:
        await verifier.verify_ownership("76561198012345678", 3100001)
    assert exc_biz.value.code == "Failure"

    # 非法 JSON / 缺字段 / 类型错误 -> ChannelError
    for bad_body in (
        b"{not-json",
        b"[]",
        b"{}",
        b'{"appownership":{"ownsapp":"yes","result":"OK"}}',
    ):
        reply_box.append(HttpResponseData(status=200, headers={}, body=bad_body))
        with pytest.raises(ChannelError):
            await verifier.verify_ownership("76561198012345678", 3100001)

    # 传输层异常必须脱敏，不得泄露 publisher_api_key
    reply_box.append(TimeoutError("socket timed out"))
    with pytest.raises(ChannelError) as exc_net:
        await verifier.verify_ownership("76561198012345678", 3100001)
    assert "super-secret-steam-key" not in str(exc_net.value)

    # timestamp 缺失但 ownsapp=true 时回退 clock_ms
    reply_box.append(HttpResponseData(status=200, headers={}, body=b'{"appownership":{"ownsapp":true,"result":"OK"}}'))
    res = await verifier.verify_ownership("76561198012345678", 3100001)
    assert res.owned is True
    assert res.purchased_ms == fixed_now


def test_distribution_policy_m8_compliance_matrix() -> None:
    # 国内无版号小游戏：严禁露出任何 IAP / 赠礼 / DLC / 外链支付
    for ch in (DIST_WECHAT_MINIGAME_UNLICENSED, DIST_DOUYIN_MINIGAME_UNLICENSED):
        p = resolve_distribution_policy(ch)
        assert not p.iap_enabled
        assert not p.gifting_enabled
        assert not p.steam_dlc_enabled
        assert not p.external_payment_allowed
        assert p.rewarded_ad_allowed

    # Steam PC：允许官方 IAP / 赠礼 / 透明 DLC，物理禁激励广告与外链支付
    steam = resolve_distribution_policy(DIST_STEAM_PC)
    assert steam.iap_enabled
    assert steam.gifting_enabled
    assert steam.steam_dlc_enabled
    assert not steam.rewarded_ad_allowed
    assert not steam.external_payment_allowed

    # 海外官方商店：允许官方 IAP / 赠礼 / 激励广告，禁 Steam DLC 与外链支付
    for ch in (DIST_GLOBAL_IOS, DIST_GLOBAL_ANDROID):
        p = resolve_distribution_policy(ch)
        assert p.iap_enabled
        assert p.gifting_enabled
        assert not p.steam_dlc_enabled
        assert p.rewarded_ad_allowed
        assert not p.external_payment_allowed

    # 未知渠道 fail-closed 全关闭
    unknown = resolve_distribution_policy("unknown_channel")
    assert not unknown.iap_enabled
    assert not unknown.gifting_enabled
    assert not unknown.steam_dlc_enabled
    assert not unknown.rewarded_ad_allowed
    assert not unknown.external_payment_allowed


# ===========================================================================
# 2. Trade 仙途轻享卡集市挂单上限扩容（10 -> 20）
# ===========================================================================


class _SeqIds:
    def __init__(self, start: int = 1000) -> None:
        self._next = start

    async def __call__(self) -> int:
        val = self._next
        self._next += 1
        return val


class _StaticRoleFenceDir:
    def __init__(self, roles: dict[int, tuple[str, int]]) -> None:
        self._roles = dict(roles)

    async def get_role_fence_state(self, player_id: int):
        acct, rev = self._roles[player_id]
        return PROTOCOL.message(
            "rolefence.RoleFenceState",
            player_id=player_id,
            account=acct,
            owner_revision=rev,
            version=1,
            freeze_token=0,
            freeze_final=False,
        )


def _make_trade_engine(
    store: MemoryTradeStore,
    *,
    afk_pass_active=None,
) -> CommerceEngine:
    policy = TradePolicy(
        items=frozenset({1001}),
        currencies=(CURRENCY_GOLD,),
    )
    return CommerceEngine(
        PROTOCOL,
        store,
        commerce_ids=_SeqIds(5000),
        op_ids=_SeqIds(9000),
        policy=policy,
        afk_pass_active=afk_pass_active,
        clock_ms=lambda: 1_700_000_000_000,
    )


@_async_test
async def test_trade_market_listing_limit_scales_with_light_card_and_enforces_cap() -> None:
    assert BASE_MARKET_LISTING_LIMIT == 10
    assert LIGHT_CARD_MARKET_LISTING_LIMIT == 20
    assert ERR_TRADE_ORDER_LIMIT == 20007

    role_dir = _StaticRoleFenceDir({1001: ("acct-base", 1), 1002: ("acct-card", 1)})
    store = MemoryTradeStore(PROTOCOL, role_directory=role_dir)

    # 1. 无回调 / 异常回调均 fail-safe 退回 10 单
    base_engine = _make_trade_engine(store)
    assert await base_engine.market_listing_limit(1001) == 10
    assert await base_engine.market_listing_limit(0) == 10

    def broken_checker(_pid: int) -> bool:
        raise RuntimeError("redis down")

    failing_engine = _make_trade_engine(store, afk_pass_active=broken_checker)
    assert await failing_engine.market_listing_limit(1002) == 10

    # 2. 同步与异步回调判定轻享卡扩容至 20 单
    async def async_checker(pid: int) -> bool:
        return pid == 1002

    engine = _make_trade_engine(store, afk_pass_active=async_checker)
    assert await engine.market_listing_limit(1001) == 10
    assert await engine.market_listing_limit(1002) == 20

    orig_base = RoleOriginal(player_id=1001, account="acct-base", owner_revision=1)
    orig_card = RoleOriginal(player_id=1002, account="acct-card", owner_revision=1)

    def _consignment_req(req_id: str, currency: int = CURRENCY_GOLD):
        req = PROTOCOL.message(
            "trade.CreateConsignmentRequest",
            client_request_id=req_id,
            price=100,
            currency_type=currency,
            duration_ms=3_600_000,
        )
        req.assets.items[1001] = 1
        return req

    def _market_req(req_id: str, currency: int = CURRENCY_GOLD):
        return PROTOCOL.message(
            "trade.PlaceMarketOrderRequest",
            client_request_id=req_id,
            market_id=1,
            item_config_id=1001,
            side=2,
            unit_price=50,
            quantity=2,
            currency_type=currency,
        )

    # 合规红线：严禁使用绑定银两（CURRENCY_BIND_GOLD=3）上架
    with pytest.raises(TradeRejection) as exc_bind_c:
        await engine.create_consignment(orig_base, _consignment_req("bind-c-0001", currency=CURRENCY_BIND_GOLD))
    assert exc_bind_c.value.tip_id == TRADE_ERR_INVALID_PARAMETER
    with pytest.raises(TradeRejection) as exc_bind_m:
        await engine.place_market_order(orig_base, _market_req("bind-m-0001", currency=CURRENCY_BIND_GOLD))
    assert exc_bind_m.value.tip_id == TRADE_ERR_INVALID_PARAMETER

    # 3. 普通玩家混合挂 5 寄售 + 5 限价盘口 = 10 单成功；第 11 单不论寄售还是限价均报 ERR_TRADE_ORDER_LIMIT(20007)
    created_base = []
    for i in range(5):
        created_base.append(await engine.create_consignment(orig_base, _consignment_req(f"base-consign-{i:02d}")))
    for i in range(5):
        created_base.append(await engine.place_market_order(orig_base, _market_req(f"base-market-{i:02d}")))

    # 幂等重放第 10 单仍返回原记录，不被上限误杀
    replay_rec = await engine.place_market_order(orig_base, _market_req("base-market-04"))
    assert int(replay_rec.commerce_id) == int(created_base[-1].commerce_id)

    with pytest.raises(TradeRejection) as exc_c:
        await engine.create_consignment(orig_base, _consignment_req("base-over-consign"))
    assert exc_c.value.tip_id == ERR_TRADE_ORDER_LIMIT

    with pytest.raises(TradeRejection) as exc_m:
        await engine.place_market_order(orig_base, _market_req("base-over-market"))
    assert exc_m.value.tip_id == ERR_TRADE_ORDER_LIMIT

    # 终态（CANCELLED / SETTLED）单不计入在售上限，释放名额后可重新挂单
    store._state.commerce[int(created_base[0].commerce_id)].status = COMMERCE_CANCELLED
    store._state.commerce[int(created_base[1].commerce_id)].status = COMMERCE_SETTLED
    await engine.create_consignment(orig_base, _consignment_req("base-slot-freed-1"))
    await engine.place_market_order(orig_base, _market_req("base-slot-freed-2"))
    with pytest.raises(TradeRejection) as exc_full_again:
        await engine.place_market_order(orig_base, _market_req("base-slot-freed-3"))
    assert exc_full_again.value.tip_id == ERR_TRADE_ORDER_LIMIT

    # 4. 仙途轻享卡生效玩家可挂满 20 单，第 21 单拒为 ERR_TRADE_ORDER_LIMIT(20007)
    for i in range(10):
        await engine.create_consignment(orig_card, _consignment_req(f"card-consign-{i:02d}"))
    for i in range(10):
        await engine.place_market_order(orig_card, _market_req(f"card-market-{i:02d}"))
    with pytest.raises(TradeRejection) as exc_card_cap:
        await engine.create_consignment(orig_card, _consignment_req("card-over-limit-21"))
    assert exc_card_cap.value.tip_id == ERR_TRADE_ORDER_LIMIT


@_async_test
async def test_trade_redis_afk_pass_checker_and_sql_count_active_seller_listings() -> None:
    class FakeRedis:
        def __init__(self, data: dict[str, bytes | Exception]) -> None:
            self._data = data

        async def get(self, key: str):
            val = self._data.get(key)
            if isinstance(val, Exception):
                raise val
            return val

    fake_redis = FakeRedis(
        {
            "player:afk_pass:{101}": b"2000",
            "player:afk_pass:{102}": b"1500",
            "player:afk_pass:{103}": b"corrupt",
            "player:afk_pass:{104}": RuntimeError("conn reset"),
        }
    )
    checker = make_redis_afk_pass_checker(fake_redis, clock_sec=lambda: 1500.0)
    assert await checker(101) is True
    assert await checker(102) is False
    assert await checker(103) is False
    assert await checker(104) is False
    assert await checker(999) is False
    assert await checker(0) is False

    # 验证 SqlTradeTx.count_active_seller_listings 精确执行 FOR UPDATE 查询
    executed: list[tuple[str, tuple]] = []

    class FakeCursor:
        async def execute(self, sql: str, args=()):
            executed.append((sql, tuple(args)))

        async def fetchall(self):
            return [(5001,), (5002,), (5003,)]

    from xuanming.trade.sql_store import _SqlTx

    sql_tx = _SqlTx(PROTOCOL, FakeCursor())
    assert await sql_tx.count_active_seller_listings(1001, 20) == 3
    assert len(executed) == 1
    sql, args = executed[0]
    assert "FROM `trade_commerce`" in sql
    assert "`parent_id`=0" in sql
    assert "FOR UPDATE" in sql
    assert args == (1001, COMMERCE_KIND_CONSIGNMENT, COMMERCE_KIND_MARKET_MATCH, COMMERCE_CANCELLED, COMMERCE_SETTLED, 20)


# ===========================================================================
# 3. Friend BatchCheckSocialRelations min_friend_duration_ms
# ===========================================================================


class _FakeFriendClock:
    def __init__(self, ms: int) -> None:
        self.ms = ms

    def __call__(self) -> int:
        return self.ms


@_async_test
async def test_friend_batch_check_social_relations_min_friend_duration_memory_and_service() -> None:
    seven_days_ms = 7 * 86_400 * 1000
    t0 = 1_700_000_000_000
    clock = _FakeFriendClock(t0)
    store = MemoryFriendStore(PROTOCOL, None, clock_ms=clock)

    # 写入双向好友关系（建交时刻 t0）
    store.mem_state.friends[(101, 201)] = t0
    store.mem_state.friends[(201, 101)] = t0

    # min_friend_duration_ms == 0 保持原有行为：刚加好友也算互为好友
    assert await store.batch_check_social_relations([101], [201], 0) == (False, True)

    # 差 1ms 满 7 天 -> all_are_friends=False
    clock.ms = t0 + seven_days_ms - 1
    assert await store.batch_check_social_relations([101], [201], seven_days_ms) == (False, False)

    # 恰好满 7 天 -> all_are_friends=True
    clock.ms = t0 + seven_days_ms
    assert await store.batch_check_social_relations([101], [201], seven_days_ms) == (False, True)

    # 反向边较新（仅一侧满足 7 天）-> 必须两侧同时满足，故返回 False
    store.mem_state.friends[(201, 101)] = t0 + 1
    assert await store.batch_check_social_relations([101], [201], seven_days_ms) == (False, False)

    # 反向边 since_ms == 0 -> 保护性返回 False
    store.mem_state.friends[(201, 101)] = 0
    assert await store.batch_check_social_relations([101], [201], seven_days_ms) == (False, False)

    # 拉黑优先短路返回 (True, False)
    store.mem_state.friends[(201, 101)] = t0
    store.mem_state.blocks[(201, 101)] = t0
    assert await store.batch_check_social_relations([101], [201], seven_days_ms) == (True, False)
    del store.mem_state.blocks[(201, 101)]

    # 负数时长直接拒绝
    with pytest.raises(ValueError, match="negative min_friend_duration_ms"):
        await store.batch_check_social_relations([101], [201], -1)

    # FriendService gRPC 入口转发 min_friend_duration_ms 并拦截负数
    class FakeContext:
        def invocation_metadata(self):
            return ()

        async def abort(self, code, detail):
            raise RuntimeError(f"aborted: {code} {detail}")

    svc = FriendService(PROTOCOL, store, verifier=None, coordinator_secret=b"0" * 32)
    ok_resp = await svc.batch_check_social_relations(
        PROTOCOL.message(
            "friendpb.BatchCheckSocialRelationsRequest",
            side_a_player_ids=[101],
            side_b_player_ids=[201],
            min_friend_duration_ms=seven_days_ms,
        ),
        FakeContext(),
        "/friendpb.ClientPlayerFriend/BatchCheckSocialRelations",
    )
    assert not ok_resp.HasField("error_message")
    assert ok_resp.has_any_block is False
    assert ok_resp.all_are_friends is True

    bad_resp = await svc.batch_check_social_relations(
        PROTOCOL.message(
            "friendpb.BatchCheckSocialRelationsRequest",
            side_a_player_ids=[101],
            side_b_player_ids=[201],
            min_friend_duration_ms=-1,
        ),
        FakeContext(),
        "/friendpb.ClientPlayerFriend/BatchCheckSocialRelations",
    )
    assert bad_resp.HasField("error_message")
    assert int(bad_resp.error_message.id) == FRIEND_ERR_INVALID_PARAMETER


@_async_test
async def test_friend_sql_pair_mutual_friends_plain_checks_both_since_ms() -> None:
    from xuanming.friend.sql_store import _SqlTx

    rows_by_pair: dict[tuple[int, int], tuple[int] | None] = {}
    queries: list[str] = []

    class FakeCursor:
        def __init__(self) -> None:
            self._last: tuple[int] | None = None

        async def execute(self, sql: str, args=()):
            queries.append(sql)
            self._last = rows_by_pair.get((int(args[0]), int(args[1])))

        async def fetchone(self):
            return self._last

    tx = _SqlTx(FakeCursor())
    rows_by_pair[(10, 20)] = (1000,)
    rows_by_pair[(20, 10)] = (1000,)
    assert await tx.pair_mutual_friends_plain(10, 20, now_ms=1000, min_duration_ms=0) is True
    assert await tx.pair_mutual_friends_plain(10, 20, now_ms=1000 + 604_800_000 - 1, min_duration_ms=604_800_000) is False
    assert await tx.pair_mutual_friends_plain(10, 20, now_ms=1000 + 604_800_000, min_duration_ms=604_800_000) is True
    rows_by_pair[(20, 10)] = (1005,)
    assert await tx.pair_mutual_friends_plain(10, 20, now_ms=1000 + 604_800_000, min_duration_ms=604_800_000) is False
    assert all("SELECT since_ms FROM friend" in q for q in queries)


# ===========================================================================
# 4. DataService 聊天存档资料、GetPlayerChannelIdentity 与展示资料的等级
# ===========================================================================


CHAT_SECRET = b"chat-role-fence-secret-0123456789"


def _build_profile_payload(*, owned_bits: bytes, equipped: dict[int, int]) -> bytes:
    msg = PROTOCOL.message("player_database")
    msg.profile_component.name = "道友测试"
    msg.profile_component.showcase_cosmetic_owned_bits = owned_bits
    for slot, skin_id in equipped.items():
        msg.profile_component.equipped_showcase_cosmetics[slot] = skin_id
    return msg.SerializeToString(deterministic=True)


def test_extract_chat_showcase_skins_rules() -> None:
    db_cls = PROTOCOL.message_class("player_database")
    assert extract_chat_showcase_skins(db_cls, b"") == (0, 0)
    assert extract_chat_showcase_skins(db_cls, b"\xff\xff\xff\x01corrupt") == (0, 0)

    # 无拥有位图（即使 equipped 有值）也必须返回 (0, 0)
    unowned_payload = _build_profile_payload(owned_bits=b"", equipped={3: 11, 4: 14})
    assert extract_chat_showcase_skins(db_cls, unowned_payload) == (0, 0)

    # 有拥有位图时精确返回 slot=3 气泡与 slot=4 分享卡底纹
    owned_payload = _build_profile_payload(owned_bits=b"\x01\x02", equipped={1: 2, 3: 11, 4: 14})
    assert extract_chat_showcase_skins(db_cls, owned_payload) == (11, 14)

    # 仅穿戴一个槽位，另一槽位为 0
    partial_payload = _build_profile_payload(owned_bits=b"\x04", equipped={3: 12})
    assert extract_chat_showcase_skins(db_cls, partial_payload) == (12, 0)


def _build_character_payload(level: int) -> bytes:
    msg = PROTOCOL.message("player_database")
    msg.level_component.level = level
    return msg.SerializeToString(deterministic=True)


@_async_test
async def test_channel_identity_leaves_the_level_out_when_the_storage_is_unreadable() -> None:
    """等级读到才填；没读到留空，别的字段照给（C++ 仓 docs/design/rename-and-content-safety.md §7.6）。"""
    rows_of = {
        7001: {
            PLAYER_STORE_KIND_CHARACTER: _build_character_payload(42),
            PLAYER_STORE_KIND_PROFILE: _build_profile_payload(owned_bits=b"\x08", equipped={3: 11, 4: 15}),
        },
        7002: {PLAYER_STORE_KIND_PROFILE: _build_profile_payload(owned_bits=b"", equipped={})},  # 还没存过盘的新角色
        7004: {PLAYER_STORE_KIND_CHARACTER: b"\xff\xff\xff\x01corrupt"},
    }

    class StubSqlStore(DataServiceSqlStore):
        storage = "ok"

        async def route_detail(self, player_id: int):
            if player_id == 7003:
                return 1, 99  # 这个落点没有配置
            return (1, 1) if player_id < 9000 else None

        async def _one(self, pool, sql, args=()):
            if "FROM player_store" in sql:
                if self.storage == "down":
                    raise RuntimeError("player_store read failed")
                if self.storage == "stuck":
                    await asyncio.sleep(60)
                found = rows_of.get(int(args[0]), {})
                return len(found), list(found.items())
            if "FROM account_directory" in sql:
                return 1, [(1_700_000_000_000,)]
            if "FROM account_channel_identity" in sql:
                return 1, [("steam_pc", "76561198012345678")]
            raise AssertionError(sql)

        async def _read_owner(self, player_id: int):
            return SimpleNamespace(account="acct-7001")

    store = StubSqlStore([object()], object(), PROTOCOL, storage_pools={1: object()})
    svc = DataService(PROTOCOL, store, secrets={"chat": CHAT_SECRET})

    async def identity(player_id: int):
        path = "/data_service.DataService/GetPlayerChannelIdentity"
        request = PROTOCOL.message("data_service.GetPlayerChannelIdentityRequest", player_id=player_id)
        sign_service_call(path, request, "chat", time.time_ns() // 1_000_000, CHAT_SECRET)
        return await svc.get_player_channel_identity(request, None, path)

    def assert_level_left_out(resp) -> None:
        assert resp.found and not resp.HasField("player_level")
        assert (resp.account, resp.channel, resp.account_created_ms) == ("acct-7001", "steam_pc", 1_700_000_000_000)
        assert (resp.chat_bubble_skin_id, resp.share_card_skin_id) == (0, 0)

    saved = await identity(7001)
    assert saved.HasField("player_level")
    assert (saved.player_level, saved.chat_bubble_skin_id, saved.share_card_skin_id) == (42, 11, 15)

    fresh = await identity(7002)
    assert fresh.HasField("player_level") and fresh.player_level == 0

    # 落点没配置、等级行解不开、一行存档都没有、没有路由：都算没读到
    for player_id in (7003, 7004, 7005, 9001):
        assert_level_left_out(await identity(player_id))

    store.storage = "down"
    assert_level_left_out(await identity(7001))

    # 存档库卡住：到时限就放手，不拖到聊天那边整次超时
    store.storage = "stuck"
    with patch("xuanming.data_service.sql_store.CHAT_PROFILE_READ_TIMEOUT_SEC", 0.01):
        assert_level_left_out(await asyncio.wait_for(identity(7001), 5))


@_async_test
async def test_player_displays_carry_the_saved_level_and_skip_unreadable_players() -> None:
    """展示资料的等级来自存档库；读不到的玩家整个不给，不拿 0 级顶替。"""
    good_pool, down_pool = object(), object()
    storage_of = {7101: 1, 7102: 1, 7103: 1, 7104: 2, 7105: 99}
    payloads = {7101: _build_character_payload(42), 7103: b"\xff\xff\xff\x01corrupt"}

    class StubSqlStore(DataServiceSqlStore):
        async def _one(self, pool, sql, args=()):
            if "FROM account_role" in sql:
                rows = [
                    (pid, b"acct-7101", PROTOCOL.message(
                        "AccountSimplePlayer", player_id=pid, name=f"道友{pid}", class_id=2,
                    ).SerializeToString(), 1, 0, 0)
                    for pid in args if pid in storage_of
                ]
            elif "FROM player_route" in sql:
                rows = [
                    (shard, pid, 1, storage_of[pid], 1, 1, "test", 0, 0)
                    for shard, pid in zip(args[::2], args[1::2], strict=True)
                ]
            elif pool is good_pool:
                rows = [(pid, payloads[pid]) for pid in args[1:] if pid in payloads]
            else:
                raise RuntimeError("storage is down")
            return len(rows), rows

    store = StubSqlStore([object()], object(), PROTOCOL, storage_pools={1: good_pool, 2: down_pool})
    displays = await store.player_displays([*storage_of, 9999])
    # 7102 还没存过盘；7103 的等级行坏了；7104 的落点连不上；7105 的落点没配置；9999 不存在
    assert {pid: item["level"] for pid, item in displays.items()} == {7101: 42, 7102: 0}
    assert (displays[7101]["name"], displays[7101]["class_id"]) == ("道友7101", 2)
    assert await store.routes([7101, 7105]) == {7101: 1, 7105: 1}


# ===========================================================================
# 5. Chat 服务端权威覆写 bubble_skin_id / share_card_skin_id 与 fail-open
# ===========================================================================


class _StaticChatActorVerifier:
    async def verify_actor(self, identity: ChatActorIdentity) -> None:
        return None


@_async_test
async def test_chat_authoritative_showcase_skins_override_and_fail_open() -> None:
    # 1. GrpcProfileReader 正确解析 chat_bubble_skin_id 与 share_card_skin_id
    async def fake_ds_call(path: str, payload: bytes, timeout: float = 0.0) -> bytes:
        assert path.endswith("/GetPlayerChannelIdentity")
        req = PROTOCOL.parse("data_service.GetPlayerChannelIdentityRequest", payload)
        resp = PROTOCOL.message(
            "data_service.GetPlayerChannelIdentityResponse",
            found=True,
            account="acct-a",
            account_created_ms=1_600_000_000_000,
            player_level=50,
            chat_bubble_skin_id=11 if req.player_id == 1001 else 0,
            share_card_skin_id=14 if req.player_id == 1001 else 0,
        )
        return resp.SerializeToString()

    reader = GrpcProfileReader(PROTOCOL, fake_ds_call, CHAT_SECRET)
    prof = await reader.get_player_profile(1001)
    assert prof == PlayerProfile(level=50, account_created_ms=1_600_000_000_000, bubble_skin_id=11, share_card_skin_id=14)

    # 2. ChatStoreCore.send 权威覆写气泡与分享卡底纹，忽略客户端自报伪造值
    clock_val = [1_700_000_000_000]
    store = MemoryChatStore(
        PROTOCOL,
        _StaticChatActorVerifier(),
        ChatRules(world_channel_cooldown_ms=0, world_history_cache_ms=0),
        profile_reader=reader,
        clock_ms=lambda: clock_val[0],
    )
    actor = ChatActorIdentity(player_id=1001, account="acct-a", owner_revision=1)
    spoofed_req = PROTOCOL.message(
        "chatpb.SendChatRequest",
        request_id="req-showcase-world-1",
        message={
            "sender_player_id": 99999,
            "channel": CHANNEL_WORLD,
            "content": "长安烟花真好看",
            "bubble_skin_id": 999,
            "share_card_skin_id": 888,
        },
    )
    res = await store.send(actor, spoofed_req)
    assert res.tip == 0

    history = await store.pull(
        actor,
        PROTOCOL.message("chatpb.PullChatHistoryRequest", channel=CHANNEL_WORLD, limit=10),
        10,
    )
    assert len(history) == 1
    msg = history[0]
    assert int(msg.sender_player_id) == 1001
    assert int(msg.bubble_skin_id) == 11
    assert int(msg.share_card_skin_id) == 14

    # 3. 私聊同样权威覆写且在 profile_reader 失败时（无年龄门槛）fail-open 为 (0, 0) 不阻断发言
    class BrokenProfileReader:
        async def get_player_profile(self, player_id: int) -> PlayerProfile:
            raise ChatStoreUnavailableError("data_service unavailable")

    fail_open_store = MemoryChatStore(
        PROTOCOL,
        _StaticChatActorVerifier(),
        ChatRules(world_channel_cooldown_ms=0, world_history_cache_ms=0, world_min_level=0),
        profile_reader=BrokenProfileReader(),
        clock_ms=lambda: clock_val[0] + 1000,
    )
    priv_req = PROTOCOL.message(
        "chatpb.SendChatRequest",
        request_id="req-showcase-priv-failopen",
        message={
            "target_player_id": 2002,
            "channel": CHANNEL_PRIVATE,
            "content": "私聊测试",
            "bubble_skin_id": 777,
            "share_card_skin_id": 666,
        },
    )
    priv_res = await fail_open_store.send(actor, priv_req)
    assert priv_res.tip == 0
    priv_hist = await fail_open_store.pull(
        actor,
        PROTOCOL.message("chatpb.PullChatHistoryRequest", channel=CHANNEL_PRIVATE, peer_player_id=2002, limit=10),
        10,
    )
    assert len(priv_hist) == 1
    assert int(priv_hist[0].bubble_skin_id) == 0
    assert int(priv_hist[0].share_card_skin_id) == 0

    # 4. 启用 world_min_level > 0 时，profile_reader 失败仍保持 fail-closed（安全门禁不降级）
    strict_store = MemoryChatStore(
        PROTOCOL,
        _StaticChatActorVerifier(),
        ChatRules(world_channel_cooldown_ms=0, world_history_cache_ms=0, world_min_level=10),
        profile_reader=BrokenProfileReader(),
        clock_ms=lambda: clock_val[0] + 2000,
    )
    with pytest.raises(ChatStoreUnavailableError):
        await strict_store.send(
            actor,
            PROTOCOL.message(
                "chatpb.SendChatRequest",
                request_id="req-strict-level-gate",
                message={"channel": CHANNEL_WORLD, "content": "测试等级门禁"},
            ),
        )


@_async_test
async def test_world_level_gate_tells_unreadable_from_too_low() -> None:
    """等级没读到让玩家稍后重发，不能说成「等级不足」；私聊不看等级，照常能发。"""
    level: list[int | None] = [None]
    lookups: list[int] = []
    now = [100.0]

    async def fake_ds_call(path: str, payload: bytes, timeout: float = 0.0) -> bytes:
        lookups.append(PROTOCOL.parse("data_service.GetPlayerChannelIdentityRequest", payload).player_id)
        resp = PROTOCOL.message(
            "data_service.GetPlayerChannelIdentityResponse",
            found=True, account="acct-a", account_created_ms=1_600_000_000_000,
        )
        if level[0] is not None:
            resp.player_level = level[0]
        return resp.SerializeToString()

    store = MemoryChatStore(
        PROTOCOL,
        _StaticChatActorVerifier(),
        ChatRules(world_channel_cooldown_ms=0, world_history_cache_ms=0, world_min_level=10),
        profile_reader=GrpcProfileReader(PROTOCOL, fake_ds_call, CHAT_SECRET, monotonic_clock=lambda: now[0]),
        clock_ms=lambda: 1_700_000_000_000 + int(now[0] * 1000),
    )
    actor = ChatActorIdentity(player_id=1001, account="acct-a", owner_revision=1)

    async def send(request_id: str, **message) -> int:
        result = await store.send(
            actor, PROTOCOL.message("chatpb.SendChatRequest", request_id=request_id, message=message))
        return result.tip

    with pytest.raises(ChatStoreUnavailableError):
        await send("gate-unread", channel=CHANNEL_WORLD, content="大家好")
    assert await send("gate-private", channel=CHANNEL_PRIVATE, target_player_id=2002, content="在吗") == 0
    assert lookups == [1001]  # 没带等级的档案也缓存一小会儿，故障期间不逐条消息去查

    level[0], now[0] = 5, now[0] + 2  # 存档库恢复
    assert await send("gate-low", channel=CHANNEL_WORLD, content="大家好") == ERR_LEVEL_TOO_LOW
    level[0], now[0] = 50, now[0] + 30
    assert await send("gate-ok", channel=CHANNEL_WORLD, content="大家好") == 0
