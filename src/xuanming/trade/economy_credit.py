"""聚宝斋卖家店铺信用评分、近 7 日中位成交参考价（p50）与当面交易防骗护栏。

严格对齐 Go 侧 ``trade/internal/commerce/{seller_credit.go,reference_price.go,player_trade_guard.go}``
与 ``trade/internal/logic/economy_credit_logic.go``：
- 一名角色只有一行信用档案，存现任持有者的；过户换人整行换成初始信用。没见过的设备出现在没见过的网段时
  清 0 正面信用，差评与违约保留（防借换机洗白）；清掉的留底，误清了由人工补回；
- 改档案、评价与违约凭证都在先锁住角色护栏行的事务里做，角色已删就拒绝，删角清掉的不会再被写回来；
- 近 7 日参考价仅统计真实已结案市场撮合子单（kind=4, side=0, status=11），剔除同账号对敲，
  样本不足 10 笔明确标记 ``insufficient_sample=True``；
- 当面交易防骗用 ``strict_consumables``（方案 A）；``acquaintance_locked``（方案 B）缺好友查询与交割后的物品锁，启动即拒。
"""

from __future__ import annotations

import ipaddress
import json
import logging
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import asdict, dataclass, replace
from typing import Protocol as TypingProtocol, TypeVar

from google.protobuf.message import DecodeError, Message

from ..protocol import Protocol
from .metrics import SELLER_CREDIT_CLEARED
from .errors import (
    ERR_INVALID_PARAMETER,
    ERR_TRADE_ASSET_NOT_TRADABLE,
    ERR_TRADE_AUCTION_ENDED,
    ERR_TRADE_CANNOT_TRADE_SELF,
    ERR_TRADE_ORDER_NOT_FOUND,
    ERR_TRADE_ORDER_STATE_CONFLICT,
    ERR_TRADE_REQUEST_CONFLICT,
    ManualNotAllowedError,
    ManualVersionChangedError,
    RoleDirectoryMissingError,
    RoleFenceStaleError,
    StoreUnavailableError,
    TradeRejection,
    TradeRoleConflictError,
)
from .model import (
    COMMERCE_KIND_AUCTION_LOT,
    COMMERCE_KIND_CONSIGNMENT,
    COMMERCE_KIND_MARKET_MATCH,
    COMMERCE_KIND_RMB_CONSIGNMENT,
    COMMERCE_SETTLED,
    CURRENCY_GOLD,
    UINT64_MAX,
    RoleFenceRow,
    is_known_currency,
)
from .role_trade import RoleTradeAuthority

logger = logging.getLogger(__name__)

T = TypeVar("T")

# -- 卖家店铺信用常量 ------------------------------------------------------------------------------------

SELLER_RATING_UNSPECIFIED = 0
SELLER_RATING_POSITIVE = 1  # 好评
SELLER_RATING_NEUTRAL = 2   # 中评
SELLER_RATING_NEGATIVE = 3  # 差评

SELLER_RISK_TIER_RESTRICTED = "restricted"                  # 有核实违约/拒付或低分受限
SELLER_RISK_TIER_NEW_OR_TRANSFERRED = "new_or_transferred"  # 新店或刚过户换人重算保护期
SELLER_RISK_TIER_STANDARD = "standard"                      # 正常稳定卖家
SELLER_RISK_TIER_TRUSTED = "trusted"                        # 高信誉老店

DEFAULT_SELLER_INITIAL_SCORE = 60
DEFAULT_SELLER_INITIAL_STAR_TENTHS = 30  # 3.0 星
DEFAULT_REVIEW_WINDOW_MS = 7 * 24 * 3600 * 1000
DEFAULT_PAIR_SCORE_WINDOW_MS = 7 * 24 * 3600 * 1000
DEFAULT_MAX_SCORED_PAIR_REVIEWS = 1
POSITIVE_DELTA = 2
NEGATIVE_PENALTY = 6
VIOLATION_PENALTY = 25
MAX_KNOWN_SELLER_DEVICES = 8
MAX_KNOWN_SELLER_NETWORKS = 32
PAIR_REVIEW_SCAN_ROWS = 200  # 判同一买家刷评时只看这一任持有者最近的这么多条评价
MAX_SELLER_REVIEW_COMMENT_RUNES = 200

# -- 近 7 日参考价与当面交易防骗常量 ---------------------------------------------------------------------

DAY_MS = 24 * 3600 * 1000
DEFAULT_REFERENCE_WINDOW_MS = 7 * DAY_MS
DEFAULT_REFERENCE_MIN_SAMPLES = 10
MAX_REFERENCE_SCAN_ROWS = 5000

PLAYER_TRADE_MODE_STRICT_CONSUMABLES = "strict_consumables"
PLAYER_TRADE_MODE_ACQUAINTANCE_LOCKED = "acquaintance_locked"
DEFAULT_MIN_FRIEND_DURATION_MS = 7 * DAY_MS
DEFAULT_COOLING_LOCK_DURATION_MS = 48 * 3600 * 1000
DEFAULT_MAX_REFERENCE_DEVIATION_PCT = 50
MAX_DAILY_PLAYER_TRADE_SCAN_ROWS = 1000

_MAX_CREDIT_WINDOW_MS = 90 * DAY_MS
_MAX_CREDIT_COOLDOWN_MS = 30 * DAY_MS


# -- 卖家信用领域模型与存储/目录协议 ---------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class SellerCreditRuling:
    """一次人工改信用的依据：谁、为什么、什么时候、谁批准的。``at_ms`` 为 0 表示没有过。"""

    at_ms: int = 0
    operator: str = ""
    reason: str = ""
    approver: str = ""  # 与 approval_id 同空同有：没经双人复核（本机开发）时都为空
    approval_id: str = ""

    def replays(self, earlier: "SellerCreditRuling") -> bool:
        """同一个批准号就是同一次处置的重放，不再改动；没有批准号的认不出重放。"""
        return self.approval_id != "" and self.approval_id == earlier.approval_id

    def __str__(self) -> str:
        return f'at_ms={self.at_ms} operator="{self.operator}" approval_id="{self.approval_id}"'


@dataclass(frozen=True, slots=True)
class ClearedSellerCredit:
    """这一任里异地换机清 0 时清掉的东西，误清时凭它补回。

    数目是累加的：误清之后主人换回旧设备会再清一次，只留最近一次的话，真正攒下的那份就被冲掉了。
    字段名就是 ``trade_seller_credit.cleared_credit_json`` 里的键名（与 Go 版共用），改名等于改存储格式。
    """

    completed_orders: int = 0
    positive_reviews: int = 0
    neutral_reviews: int = 0
    known_devices: tuple[str, ...] = ()
    known_networks: tuple[str, ...] = ()
    last_restore: SellerCreditRuling = SellerCreditRuling()


@dataclass(slots=True)
class SellerCreditProfile:
    """某角色在当前持有周期内的店铺信用档案。

    last_ip / known_devices / known_networks / cleared 只在服务端用，不下发给任何玩家，也不进日志。
    """

    seller_player_id: int
    owner_account: str = ""
    owner_revision: int = 0
    ownership_changed: bool = False
    ownership_changed_at_ms: int = 0
    epoch_started_at_ms: int = 0
    completed_orders: int = 0
    positive_reviews: int = 0
    neutral_reviews: int = 0
    negative_reviews: int = 0
    violation_count: int = 0
    env_credit_cleared: bool = False
    env_reset_count: int = 0
    last_env_changed_at_ms: int = 0
    last_ip: str = ""
    known_devices: tuple[str, ...] = ()   # 常用设备摘要，最近用过的在最后
    known_networks: tuple[str, ...] = ()  # 常用网段（network_of），最近用过的在最后
    cleared: ClearedSellerCredit = ClearedSellerCredit()
    credit_score: int = DEFAULT_SELLER_INITIAL_SCORE
    star_rating_tenths: int = DEFAULT_SELLER_INITIAL_STAR_TENTHS
    positive_rate_bps: int = 0
    risk_tier: str = SELLER_RISK_TIER_NEW_OR_TRANSFERRED

    @property
    def guarded(self) -> bool:
        """要保守对待的卖家：受限档，或者换过主人、被清过 0 之后还没重新攒够成交。头一次开店的新卖家不算。"""
        return self.risk_tier == SELLER_RISK_TIER_RESTRICTED or (
            self.risk_tier == SELLER_RISK_TIER_NEW_OR_TRANSFERRED
            and (self.ownership_changed or self.env_credit_cleared)
        )


@dataclass(frozen=True, slots=True)
class SellerEnvironmentEvent:
    """卖家一次进游戏或挂货时的来源，取自 gate 签名的会话（SessionDetails），不收客户端在请求里自报的。"""

    seller_player_id: int
    owner_account: str
    owner_revision: int
    ip: str = ""         # 公网来源地址，看不到时为空
    device_id: str = ""  # 设备标识的摘要，没报时为空
    observed_at_ms: int = 0
    existing_only: bool = False  # 没有档案就不登记：从没卖过东西的人不为此建行，也不留下他的地址和设备


@dataclass(frozen=True, slots=True)
class CompletedTradeFact:
    """一笔经官方托管真实完成的交易事实。buyer_ip / buyer_device_id 是评价那一刻买家会话的来源，只有评价用。"""

    order_id: str
    seller_player_id: int
    seller_account: str
    seller_owner_revision: int
    buyer_player_id: int
    buyer_account: str = ""
    buyer_ip: str = ""
    buyer_device_id: str = ""
    amount_minor: int = 0
    settled_at_ms: int = 0

    def check(self) -> None:
        """核一笔成交事实是否齐全，并拒绝自己买自己的。"""
        if (
            not self.order_id
            or int(self.seller_player_id) <= 0
            or int(self.buyer_player_id) <= 0
            or int(self.seller_owner_revision) <= 0
            or not self.seller_account
        ):
            raise TradeRejection(ERR_INVALID_PARAMETER, "incomplete completed trade fact")
        if self.seller_player_id == self.buyer_player_id or (
            self.buyer_account and self.seller_account == self.buyer_account
        ):
            raise TradeRejection(ERR_TRADE_CANNOT_TRADE_SELF, "cannot count or review a self trade")


@dataclass(frozen=True, slots=True)
class SellerReviewRequest:
    """买家在评价窗口内提交的一次店铺评价。"""

    trade: CompletedTradeFact
    rating: int
    comment: str = ""


@dataclass(frozen=True, slots=True)
class SellerReviewRecord:
    """持久化保存的单笔评价凭证（按 order_id 幂等唯一）。"""

    order_id: str
    seller_player_id: int
    seller_owner_revision: int
    buyer_player_id: int
    buyer_account: str
    buyer_ip: str
    buyer_device_id: str
    rating: int
    counted_for_score: bool
    comment: str
    created_at_ms: int


@dataclass(frozen=True, slots=True)
class ContractSeller:
    """一张合同的卖家：角色，以及卖出时持有它的账号与归属修订号。"""

    player_id: int
    account: str
    owner_revision: int


@dataclass(frozen=True, slots=True)
class SellerViolationRecord:
    """一条经核实的卖家违约、欺诈或拒付凭证，一张合同最多一条。"""

    contract_id: int
    seller: ContractSeller
    ruling: SellerCreditRuling
    revocation: SellerCreditRuling = SellerCreditRuling()


@dataclass(slots=True)
class SellerCreditOutcome:
    """一次人工改信用的结果：这名角色现任的档案改之前与改之后，不影响现任时两份相同。"""

    before: SellerCreditProfile
    after: SellerCreditProfile
    replayed: SellerCreditRuling | None = None  # 非空：同一个批准号早就执行过，这次什么都没改


@dataclass(frozen=True, slots=True)
class SellerCreditPolicy:
    """卖家信用防刷分窗口、最低计分门槛与异地换机清零后好评冷静期配置。"""

    review_window_ms: int = 0
    pair_score_window_ms: int = 0
    max_scored_reviews_per_pair_in_window: int = 0
    min_score_amount_minor: int = 0
    post_env_change_score_cooldown_ms: int = 0

    def normalized(self) -> "SellerCreditPolicy":
        return SellerCreditPolicy(
            review_window_ms=self.review_window_ms or DEFAULT_REVIEW_WINDOW_MS,
            pair_score_window_ms=self.pair_score_window_ms or DEFAULT_PAIR_SCORE_WINDOW_MS,
            max_scored_reviews_per_pair_in_window=(
                self.max_scored_reviews_per_pair_in_window
                if self.max_scored_reviews_per_pair_in_window > 0
                else DEFAULT_MAX_SCORED_PAIR_REVIEWS
            ),
            min_score_amount_minor=max(0, int(self.min_score_amount_minor)),
            post_env_change_score_cooldown_ms=max(0, int(self.post_env_change_score_cooldown_ms)),
        )

    def validate(self) -> None:
        if not 0 <= int(self.max_scored_reviews_per_pair_in_window) <= 10:
            raise ValueError(
                f"seller_credit.max_scored_reviews_per_pair_in_window({self.max_scored_reviews_per_pair_in_window}) "
                "must be within [0, 10]"
            )
        if int(self.review_window_ms) < 0 or int(self.review_window_ms) > _MAX_CREDIT_WINDOW_MS:
            raise ValueError(f"seller_credit.review_window_ms({self.review_window_ms}) exceeds 90 days")
        if int(self.pair_score_window_ms) < 0 or int(self.pair_score_window_ms) > _MAX_CREDIT_WINDOW_MS:
            raise ValueError(f"seller_credit.pair_score_window_ms({self.pair_score_window_ms}) exceeds 90 days")
        if (
            int(self.post_env_change_score_cooldown_ms) < 0
            or int(self.post_env_change_score_cooldown_ms) > _MAX_CREDIT_COOLDOWN_MS
        ):
            raise ValueError(
                f"seller_credit.post_env_change_score_cooldown_ms({self.post_env_change_score_cooldown_ms}) "
                "exceeds 30 days"
            )
        if int(self.min_score_amount_minor) < 0:
            raise ValueError("seller_credit.min_score_amount_minor must be >= 0")


class RoleOwnershipLookup(TypingProtocol):
    """查询角色当前权威持有账号与过户修订号 owner_revision。"""

    async def lookup_ownership(self, player_id: int) -> tuple[str, int]: ...


class SellerCreditTx(TypingProtocol):
    """一笔已锁住卖家护栏行的事务里的信用读写。

    改同一份档案的人都在护栏行上排队，所以「读档案、算、写整行」不会互相覆盖；评价、违约凭证与档案同时提交。
    """

    async def lock_role_fence(self, player_id: int) -> RoleFenceRow | None: ...
    async def get_credit_profile(self, seller_player_id: int) -> SellerCreditProfile | None: ...
    async def save_credit_profile(self, profile: SellerCreditProfile) -> None: ...
    async def get_seller_review(self, order_id: str) -> SellerReviewRecord | None: ...
    async def count_pair_scored_reviews(
        self,
        seller_player_id: int,
        owner_revision: int,
        buyer_key: str,
        buyer_ip: str,
        buyer_device_id: str,
        since_ms: int,
        now_ms: int,
    ) -> int: ...
    async def save_seller_review(self, rec: SellerReviewRecord) -> None: ...
    async def get_seller_violation(self, contract_id: int) -> SellerViolationRecord | None: ...
    async def save_seller_violation(self, rec: SellerViolationRecord) -> None: ...
    async def save_violation_revocation(self, contract_id: int, ruling: SellerCreditRuling) -> None: ...
    async def forget_buyer(self, buyer_player_id: int, keep_account: str) -> bool: ...


class SellerCreditStore(TypingProtocol):
    """卖家信用的存储（MemoryTradeStore 与 SqlTradeStore）。读档案不用开事务，改动只能在 run_role_tx 里做。"""

    async def get_credit_profile(self, seller_player_id: int) -> SellerCreditProfile | None: ...
    async def run_role_tx(self, body: Callable[[SellerCreditTx], Awaitable[T]]) -> T: ...


class DirectoryOwnershipLookup:
    """将 RoleTradeAuthority 适配为 RoleOwnershipLookup。"""

    def __init__(self, directory: RoleTradeAuthority) -> None:
        self._directory = directory

    async def lookup_ownership(self, player_id: int) -> tuple[str, int]:
        try:
            owned = await self._directory.lookup(int(player_id))
        except RoleDirectoryMissingError as exc:
            raise TradeRejection(ERR_TRADE_ORDER_NOT_FOUND, f"seller role {player_id} not found") from exc
        if owned is None or int(owned.owner_revision) == 0 or not str(owned.account):
            raise TradeRejection(ERR_TRADE_ORDER_STATE_CONFLICT, f"seller role {player_id} ownership invalid")
        return str(owned.account), int(owned.owner_revision)


class StoreOwnershipLookup:
    """基于 TradeStoreBase（优先直读 role_directory 权威状态，无目录时回退本地 role_fence）的归属查询适配器。"""

    def __init__(self, store) -> None:
        self._store = store

    async def lookup_ownership(self, player_id: int) -> tuple[str, int]:
        pid = int(player_id)
        if pid <= 0:
            raise TradeRejection(ERR_INVALID_PARAMETER, "invalid seller_player_id")
        role_dir = getattr(self._store, "role_directory", None)
        if role_dir is not None:
            state = await role_dir.get_role_fence_state(pid)
            if state is not None:
                await self._store.merge_role_fence(state, self._store.now_ms())
                account = str(state.account)
                rev = int(state.owner_revision)
                if not account or rev == 0:
                    raise TradeRejection(ERR_TRADE_ORDER_STATE_CONFLICT, f"seller role {pid} deleted or invalid")
                return account, rev
            fence = await self._store.get_role_fence_local(pid)
            if fence is None:
                raise TradeRejection(ERR_TRADE_ORDER_NOT_FOUND, f"seller role {pid} not found")
            if not fence.account or fence.owner_revision == 0:
                raise TradeRejection(ERR_TRADE_ORDER_STATE_CONFLICT, f"seller role {pid} deleted or invalid")
            return fence.account, fence.owner_revision
        fence = await self._store.get_role_fence_local(pid)
        if fence is None:
            raise TradeRejection(ERR_TRADE_ORDER_NOT_FOUND, f"seller role {pid} not found")
        if not fence.account or fence.owner_revision == 0:
            raise TradeRejection(ERR_TRADE_ORDER_STATE_CONFLICT, f"seller role {pid} deleted or invalid")
        return fence.account, fence.owner_revision


# -- 卖家信用纯计算与核心服务 ----------------------------------------------------------------------------

def normalize_env_token(raw: str) -> str:
    return raw.strip().lower()


def network_of(ip: str) -> str:
    """来源地址所在的网段：IPv4 前 24 位，IPv6 前 48 位，认不出的地址回空。

    判「换没换地方」按网段比：家用宽带重拨、手机流量每次地址都不同，按完整地址比，在家开一台新电脑就可能被清 0。
    """
    try:
        addr = ipaddress.ip_address(ip)
    except ValueError:
        return ""
    return str(ipaddress.ip_network((addr, 24 if addr.version == 4 else 48), strict=False))


def remember_recent(values: tuple[str, ...], value: str, limit: int) -> tuple[str, ...]:
    """把 value 放到最后（已经有的挪过去），超过 limit 时丢掉最久没用过的；value 为空时原样回。"""
    if not value:
        return values
    return (*(v for v in values if v != value), value)[-limit:]


def merge_recent(older: tuple[str, ...], newer: tuple[str, ...], limit: int) -> tuple[str, ...]:
    for value in newer:
        older = remember_recent(older, value, limit)
    return older


def encode_cleared_credit(cleared: ClearedSellerCredit) -> str:
    return json.dumps(asdict(cleared), ensure_ascii=False)


def decode_cleared_credit(raw: str) -> ClearedSellerCredit:
    """解不开当成没有留底，不让坏数据挡住他的信用读取。"""
    try:
        data = json.loads(raw)
        return ClearedSellerCredit(
            completed_orders=int(data.get("completed_orders", 0)),
            positive_reviews=int(data.get("positive_reviews", 0)),
            neutral_reviews=int(data.get("neutral_reviews", 0)),
            known_devices=tuple(data.get("known_devices") or ()),
            known_networks=tuple(data.get("known_networks") or ()),
            last_restore=SellerCreditRuling(**(data.get("last_restore") or {})),
        )
    except (ValueError, TypeError, AttributeError):
        return ClearedSellerCredit()


def decode_known_tokens(raw: str) -> tuple[str, ...]:
    """解常用设备 / 常用网段的 JSON 数组；解不开当成还没有记录，下一次来源重新记起，不因为坏数据把人清 0。"""
    try:
        values = json.loads(raw)
    except ValueError:
        return ()
    return tuple(values) if isinstance(values, list) and all(isinstance(v, str) for v in values) else ()


def new_initial_profile(
    player_id: int,
    account: str,
    revision: int,
    changed: bool,
    now_ms: int,
) -> SellerCreditProfile:
    return SellerCreditProfile(
        seller_player_id=int(player_id),
        owner_account=str(account),
        owner_revision=int(revision),
        ownership_changed=bool(changed),
        ownership_changed_at_ms=int(now_ms) if changed else 0,
        epoch_started_at_ms=int(now_ms),
        credit_score=DEFAULT_SELLER_INITIAL_SCORE,
        star_rating_tenths=DEFAULT_SELLER_INITIAL_STAR_TENTHS,
        risk_tier=SELLER_RISK_TIER_NEW_OR_TRANSFERRED,
    )


def recompute_credit_metrics(profile: SellerCreditProfile) -> None:
    """根据当前持有周期统计项重算信用分、好评率、星级与风控档位（与 Go recomputeCreditMetrics 逐行一致）。"""
    base_score = 0 if profile.env_credit_cleared else DEFAULT_SELLER_INITIAL_SCORE
    score = (
        base_score
        + int(profile.positive_reviews) * POSITIVE_DELTA
        - int(profile.negative_reviews) * NEGATIVE_PENALTY
        - int(profile.violation_count) * VIOLATION_PENALTY
    )
    score = max(0, min(100, score))
    profile.credit_score = score

    total_rated = int(profile.positive_reviews) + int(profile.neutral_reviews) + int(profile.negative_reviews)
    if total_rated > 0:
        profile.positive_rate_bps = (int(profile.positive_reviews) * 10000) // total_rated
    else:
        profile.positive_rate_bps = 0

    if not profile.env_credit_cleared and total_rated == 0 and int(profile.violation_count) == 0:
        profile.star_rating_tenths = DEFAULT_SELLER_INITIAL_STAR_TENTHS
    else:
        profile.star_rating_tenths = 10 + (score * 40 + 50) // 100

    if int(profile.violation_count) > 0 or score < 40:
        profile.risk_tier = SELLER_RISK_TIER_RESTRICTED
    elif (
        int(profile.completed_orders) < 5
        or (profile.ownership_changed and int(profile.completed_orders) < 10)
        or (profile.env_credit_cleared and int(profile.completed_orders) < 10)
    ):
        profile.risk_tier = SELLER_RISK_TIER_NEW_OR_TRANSFERRED
    elif int(profile.completed_orders) >= 20 and score >= 85 and int(profile.positive_rate_bps) >= 9500:
        profile.risk_tier = SELLER_RISK_TIER_TRUSTED
    else:
        profile.risk_tier = SELLER_RISK_TIER_STANDARD


def epoch_profile(
    stored: SellerCreditProfile | None,
    player_id: int,
    account: str,
    revision: int,
    now_ms: int,
) -> tuple[SellerCreditProfile, bool]:
    """给出 revision 这一任持有者的档案。只算不写：档案在第一次改动时才落库，查看别人的信用不会给他建行。

    stored 属于更晚的一任时，这件事是前任的：回现任的档案与 False，调用方不能改它。
    """
    if stored is None:
        return new_initial_profile(player_id, account, revision, int(revision) > 1, now_ms), True
    if stored.owner_revision > int(revision):
        return stored, False
    if stored.owner_revision < int(revision) or stored.owner_account != account:
        # 修订号没变而账号变了是异常或后台修复，同样按换人处理。
        return new_initial_profile(player_id, account, revision, True, now_ms), True
    return stored, True


async def load_epoch_profile(
    tx: SellerCreditTx,
    player_id: int,
    account: str,
    revision: int,
    now_ms: int,
) -> tuple[SellerCreditProfile, bool]:
    return epoch_profile(await tx.get_credit_profile(int(player_id)), player_id, account, revision, now_ms)


def apply_environment(
    profile: SellerCreditProfile,
    ip: str,
    device: str,
    observed_at_ms: int,
) -> tuple[bool, bool]:
    """把一次来源记进档案，返回（档案变了要存，这次触发了清 0）。规则见 record_seller_environment。"""
    updated = False
    if ip and ip != profile.last_ip:
        profile.last_ip = ip
        updated = True
    if not device:
        # 没报设备就不判，也不把这个网段记成常用：只有常用设备才能带进新网段，不然先不报设备登一次就绕过去了。
        return updated, False
    network = network_of(ip)
    strange_device = bool(profile.known_devices) and device not in profile.known_devices
    strange_network = bool(network and profile.known_networks) and network not in profile.known_networks
    cleared = strange_device and strange_network
    if cleared:
        kept = profile.cleared
        profile.cleared = replace(
            kept,
            completed_orders=kept.completed_orders + profile.completed_orders,
            positive_reviews=kept.positive_reviews + profile.positive_reviews,
            neutral_reviews=kept.neutral_reviews + profile.neutral_reviews,
            known_devices=merge_recent(kept.known_devices, profile.known_devices, MAX_KNOWN_SELLER_DEVICES),
            known_networks=merge_recent(kept.known_networks, profile.known_networks, MAX_KNOWN_SELLER_NETWORKS),
        )
        # 刻意保留 negative_reviews 与 violation_count，严禁借异地换机洗白劣迹。
        profile.completed_orders = profile.positive_reviews = profile.neutral_reviews = 0
        SELLER_CREDIT_CLEARED.inc()
        profile.env_credit_cleared = True
        profile.env_reset_count += 1
        profile.last_env_changed_at_ms = int(observed_at_ms)
        profile.known_devices = profile.known_networks = ()
        recompute_credit_metrics(profile)
    devices = remember_recent(profile.known_devices, device, MAX_KNOWN_SELLER_DEVICES)
    networks = remember_recent(profile.known_networks, network, MAX_KNOWN_SELLER_NETWORKS)
    updated = updated or devices != profile.known_devices or networks != profile.known_networks
    profile.known_devices, profile.known_networks = devices, networks
    return updated, cleared


class SellerCreditService:
    """类店铺卖家信用评分服务：过户换人强制清空、异地陌生新设备清 0、多维度防刷分、人工登记与撤销违约。"""

    def __init__(
        self,
        store: SellerCreditStore,
        ownership: RoleOwnershipLookup | None = None,
        policy: SellerCreditPolicy = SellerCreditPolicy(),
    ) -> None:
        self.store = store
        self.ownership = ownership
        self.policy = policy

    async def _locked_tx(self, players: Sequence[int], body: Callable[[SellerCreditTx], Awaitable[T]]) -> T:
        """开一笔事务：先按 ID 升序锁住各人的角色护栏行，有一名已删就拒绝（再写就把删角清掉的又写回去），再跑 body。"""

        async def _tx(tx: SellerCreditTx) -> T:
            missing: list[int] = []
            for pid in sorted({int(p) for p in players}):
                fence = await tx.lock_role_fence(pid)
                if fence is None:
                    missing.append(pid)
                elif not fence.account:
                    raise TradeRoleConflictError(f"role {pid} deleted")
            if missing:
                raise RoleFenceStaleError(tuple(missing), reject=TradeRoleConflictError())
            return await body(tx)

        return await self.store.run_role_tx(_tx)

    async def on_character_transferred_tx(
        self,
        tx: SellerCreditTx,
        player_id: int,
        new_account: str,
        new_owner_revision: int,
        now_ms: int,
    ) -> None:
        """在过户结案的同一笔事务里把这名角色的信用换成新主人的初始档案，前任的账号、地址、设备与网段随之覆盖掉。"""
        if int(player_id) <= 0 or not new_account or int(new_owner_revision) <= 0:
            raise TradeRejection(ERR_INVALID_PARAMETER, "invalid character transfer credit reset arguments")
        await tx.save_credit_profile(
            new_initial_profile(int(player_id), new_account, int(new_owner_revision), True, int(now_ms))
        )

    async def forget_former_buyer(self, player_id: int, new_account: str) -> None:
        """过户提交之后、结案之前抹掉前任用这名角色写过的评价里的个人信息，新主人写的不动。

        一批一笔事务，抹完才回；中途失败的话已抹的不重来。角色冻结之后前任写不进新的评价，所以抹得完。
        """
        pid = int(player_id)
        if pid <= 0 or not new_account:
            raise TradeRejection(ERR_INVALID_PARAMETER, "invalid former buyer cleanup arguments")
        while await self._locked_tx((pid,), lambda tx: tx.forget_buyer(pid, new_account)):
            pass

    async def record_seller_environment(
        self,
        ev: SellerEnvironmentEvent,
    ) -> tuple[SellerCreditProfile | None, bool]:
        """登记卖家一次来源（网络与设备），返回档案（不为他建行时为 None）与这次有没有清 0。

        - 第一次只记基线；
        - 用过的设备换到任何网络：不影响，新网段记成常用；
        - 没见过的设备出现在常用网段：不影响，设备记成常用；
        - 没见过的设备出现在没见过的网段（私下卖号、外地借号、盗号换机）：成交、好评、中评与信用分清 0，
          常用设备与网段只留这一次的；差评与违约保留。清掉的留底，误清了由 restore_cleared_credit 补回。

        来源没变时只有一次按主键的读，不开事务。
        """
        ip = normalize_env_token(ev.ip)
        device = normalize_env_token(ev.device_id)
        seller = int(ev.seller_player_id)
        if seller <= 0 or int(ev.owner_revision) <= 0 or not ev.owner_account or not (ip or device):
            raise TradeRejection(ERR_INVALID_PARAMETER, "invalid seller environment event")
        stored = await self.store.get_credit_profile(seller)
        if stored is None and ev.existing_only:
            return None, False
        profile, current = epoch_profile(stored, seller, ev.owner_account, ev.owner_revision, ev.observed_at_ms)
        if not current:  # 前任的会话迟到了，与现任的信用无关
            return profile, False
        if not apply_environment(profile, ip, device, ev.observed_at_ms)[0]:
            return profile, False

        # 上面是不加锁算的，只用来跳过没变的那些；要写就锁住之后重新读、重新算。
        async def _tx(tx: SellerCreditTx) -> tuple[SellerCreditProfile, bool]:
            fresh, still_current = await load_epoch_profile(
                tx, seller, ev.owner_account, ev.owner_revision, ev.observed_at_ms
            )
            if not still_current:
                return fresh, False
            updated, was_cleared = apply_environment(fresh, ip, device, ev.observed_at_ms)
            if updated:
                await tx.save_credit_profile(fresh)
            return fresh, was_cleared

        profile, cleared = await self._locked_tx((seller,), _tx)
        if cleared:
            logger.warning("seller credit cleared: unfamiliar device on an unfamiliar network seller=%d", seller)
        return profile, cleared

    async def get_profile(self, seller_player_id: int) -> SellerCreditProfile:
        """按当前权威归属查询店铺信用档案（一旦过户立即自动切换新持有周期）。只读：没有档案按初始信用算一份回去。

        这时不知道当任从哪天开始，时刻给 0，客户端显示成未知，不拿查看的时刻顶替。
        """
        if self.ownership is None:
            raise StoreUnavailableError("seller credit service not configured")
        pid = int(seller_player_id)
        if pid <= 0:
            raise TradeRejection(ERR_INVALID_PARAMETER, "seller_player_id must be positive")
        account, rev = await self.ownership.lookup_ownership(pid)
        if not account or rev <= 0:
            raise TradeRejection(ERR_TRADE_ORDER_STATE_CONFLICT, "seller ownership invalid")
        profile, _ = epoch_profile(await self.store.get_credit_profile(pid), pid, account, rev, 0)
        return profile

    async def record_completed_trade_tx(self, tx: SellerCreditTx, fact: CompletedTradeFact) -> None:
        """在合同结案的同一笔事务里给卖家加一笔真实成交；合同属于前任时不记到现任头上。

        一张合同从没结案变成结案只发生一次，成交数随它一起提交，所以不需要按订单去重的行。
        """
        fact.check()
        profile, current = await load_epoch_profile(
            tx, fact.seller_player_id, fact.seller_account, fact.seller_owner_revision, fact.settled_at_ms
        )
        if not current:
            return
        profile.completed_orders += 1
        recompute_credit_metrics(profile)
        await tx.save_credit_profile(profile)

    async def submit_review(
        self,
        req: SellerReviewRequest,
        now_ms: int,
    ) -> tuple[SellerReviewRecord, SellerCreditProfile, bool]:
        """买家对已完成托管订单在 7 日窗口内提交评价（幂等、防改评、多维防刷分）。"""
        t = req.trade
        if int(req.rating) not in (SELLER_RATING_POSITIVE, SELLER_RATING_NEUTRAL, SELLER_RATING_NEGATIVE):
            raise TradeRejection(ERR_INVALID_PARAMETER, "invalid seller review rating")
        t.check()
        policy = self.policy.normalized()
        now = int(now_ms)
        settled = int(t.settled_at_ms)
        if now < settled or now - settled > policy.review_window_ms:
            raise TradeRejection(ERR_TRADE_AUCTION_ENDED, "review window expired")
        # 买家的护栏行一起锁：评价行存着他的账号，删角清理跑过之后不能再写进去。
        return await self._locked_tx(
            (t.seller_player_id, t.buyer_player_id),
            lambda tx: self._submit_review_tx(tx, policy, req, now),
        )

    @staticmethod
    async def _submit_review_tx(
        tx: SellerCreditTx,
        policy: SellerCreditPolicy,
        req: SellerReviewRequest,
        now: int,
    ) -> tuple[SellerReviewRecord, SellerCreditProfile, bool]:
        t = req.trade
        rating = int(req.rating)
        profile, current = await load_epoch_profile(
            tx, t.seller_player_id, t.seller_account, t.seller_owner_revision, now
        )
        prior = await tx.get_seller_review(t.order_id)
        if prior is not None:
            if (
                int(prior.rating) != rating
                or int(prior.buyer_player_id) != int(t.buyer_player_id)
                or int(prior.seller_player_id) != int(t.seller_player_id)
            ):
                raise TradeRejection(ERR_TRADE_REQUEST_CONFLICT, "conflicting review replay")
            return prior, profile, True

        buyer_key = t.buyer_account or f"player:{int(t.buyer_player_id)}"
        buyer_ip = normalize_env_token(t.buyer_ip)
        buyer_dev = normalize_env_token(t.buyer_device_id)
        pair_count = await tx.count_pair_scored_reviews(
            int(t.seller_player_id),
            int(t.seller_owner_revision),
            buyer_key,
            buyer_ip,
            buyer_dev,
            max(0, now - policy.pair_score_window_ms),
            now,
        )

        # 0) 卖出这一单的主人已经不是现任：只留痕。
        counted = current
        # 1) 买卖双方同 IP 或同设备互评：防自开小号或工作室同机刷分。设备和卖家全部常用设备比；地址只和他最近一次的比，
        #    手机流量的出口地址许多人共用，和他用过的地址都比一遍会误伤真买家。
        if (buyer_ip and buyer_ip == profile.last_ip) or (buyer_dev and buyer_dev in profile.known_devices):
            counted = False
        # 2) 低于最低计分金额的好评不涨分。
        if rating == SELLER_RATING_POSITIVE and int(t.amount_minor) < policy.min_score_amount_minor:
            counted = False
        # 3) 同一买家账号/IP/设备在窗口内超出计分次数上限。
        if pair_count >= policy.max_scored_reviews_per_pair_in_window:
            counted = False
        # 4) 卖家异地换机清 0 后的好评冷静期内不涨分。
        if (
            rating == SELLER_RATING_POSITIVE
            and policy.post_env_change_score_cooldown_ms > 0
            and profile.last_env_changed_at_ms > 0
            and now >= profile.last_env_changed_at_ms
            and now - profile.last_env_changed_at_ms < policy.post_env_change_score_cooldown_ms
        ):
            counted = False

        rec = SellerReviewRecord(
            order_id=t.order_id,
            seller_player_id=int(t.seller_player_id),
            seller_owner_revision=int(t.seller_owner_revision),
            buyer_player_id=int(t.buyer_player_id),
            buyer_account=buyer_key,
            buyer_ip=buyer_ip,
            buyer_device_id=buyer_dev,
            rating=rating,
            counted_for_score=counted,
            comment=req.comment.strip(),
            created_at_ms=now,
        )
        await tx.save_seller_review(rec)
        if counted:
            if rating == SELLER_RATING_POSITIVE:
                profile.positive_reviews += 1
            elif rating == SELLER_RATING_NEUTRAL:
                profile.neutral_reviews += 1
            else:
                profile.negative_reviews += 1
            recompute_credit_metrics(profile)
            await tx.save_credit_profile(profile)
        return rec, profile, False

    # -- 人工改信用（经后台双人复核；execute=False 时同样加锁试算，不写） -------------------------------------

    async def _apply_ruling(
        self,
        seller: ContractSeller,
        ruling: SellerCreditRuling,
        body: Callable[[SellerCreditTx, bool, SellerCreditOutcome], Awaitable[None]],
    ) -> SellerCreditOutcome:
        """三种人工改信用的共同外壳：锁住卖家，读出这名角色现任的档案，交给 body 判断、修改与保存。

        body 的第二个参数表示卖出那张合同的人就是现任。
        """
        if seller.player_id <= 0 or seller.owner_revision <= 0 or not seller.account or ruling.at_ms <= 0:
            raise TradeRejection(ERR_INVALID_PARAMETER, "invalid seller credit ruling")

        async def _tx(tx: SellerCreditTx) -> SellerCreditOutcome:
            profile, current = await load_epoch_profile(
                tx, seller.player_id, seller.account, seller.owner_revision, ruling.at_ms
            )
            out = SellerCreditOutcome(before=profile, after=replace(profile))
            await body(tx, current, out)
            return out

        return await self._locked_tx((seller.player_id,), _tx)

    async def record_violation(
        self,
        contract_id: int,
        seller: ContractSeller,
        ruling: SellerCreditRuling,
        *,
        execute: bool,
    ) -> SellerCreditOutcome:
        """给合同的卖家记一次经人工核实的违约、欺诈或恶意拒付：扣信用分、降到受限档，凭证留底。

        违约的是前任时（角色已过户）只留凭证，不扣现任的分。一张合同最多一条：登记过的拒绝，撤销过的也不能再登记。
        """

        async def _body(tx: SellerCreditTx, current: bool, out: SellerCreditOutcome) -> None:
            prior = await tx.get_seller_violation(contract_id)
            if prior is not None:
                if ruling.replays(prior.ruling):
                    out.replayed = prior.ruling
                    return
                if prior.revocation.at_ms:
                    raise ManualNotAllowedError(
                        f"the violation of contract {contract_id} was recorded and then revoked ({prior.revocation}), "
                        "one contract takes at most one"
                    )
                raise ManualNotAllowedError(
                    f"a violation is already recorded for contract {contract_id} ({prior.ruling}), "
                    "one contract takes at most one"
                )
            if current:
                out.after.violation_count += 1
                recompute_credit_metrics(out.after)
            if not execute:
                return
            await tx.save_seller_violation(SellerViolationRecord(contract_id, seller, ruling))
            if current:
                await tx.save_credit_profile(out.after)

        return await self._apply_ruling(seller, ruling, _body)

    async def revoke_violation(
        self,
        contract_id: int,
        seller: ContractSeller,
        ruling: SellerCreditRuling,
        *,
        execute: bool,
    ) -> SellerCreditOutcome:
        """撤销登记错的那一次违约：凭证留着，标上撤销的依据；当初扣的是现任，就把那一次还给他，前任的不动现任的分。"""

        async def _body(tx: SellerCreditTx, current: bool, out: SellerCreditOutcome) -> None:
            violation = await tx.get_seller_violation(contract_id)
            if violation is None:
                raise ManualNotAllowedError(f"no violation is recorded for contract {contract_id}")
            if ruling.replays(violation.revocation):
                out.replayed = violation.revocation
                return
            if violation.revocation.at_ms:
                raise ManualNotAllowedError(
                    f"the violation of contract {contract_id} is already revoked ({violation.revocation})"
                )
            # 登记之后合同的卖家又改绑过（redirect）的，也没有谁的分要还。
            counted = current and violation.seller == seller and out.before.violation_count > 0
            if counted:
                out.after.violation_count -= 1
                recompute_credit_metrics(out.after)
            if not execute:
                return
            await tx.save_violation_revocation(contract_id, ruling)
            if counted:
                await tx.save_credit_profile(out.after)

        return await self._apply_ruling(seller, ruling, _body)

    async def restore_cleared_credit(
        self,
        seller: ContractSeller,
        reset_count: int,
        ruling: SellerCreditRuling,
        *,
        execute: bool,
    ) -> SellerCreditOutcome:
        """把误清的信用补回去，用在核实过这一任从头到尾是同一个人之后。

        清掉的成交、好评、中评加回现在的数目，冷静期结束；原来的常用设备与网段也并回来，不然他一用回旧设备又会被清一次。
        reset_count 是操作人看过的清 0 次数：之后又清过一次，来的可能已经是别人，要重新核实。
        """

        async def _body(tx: SellerCreditTx, current: bool, out: SellerCreditOutcome) -> None:
            cleared = out.before.cleared
            if not current:
                raise ManualNotAllowedError(
                    f"role {seller.player_id} has changed hands since this contract, "
                    "start from a contract sold by its current owner"
                )
            if ruling.replays(cleared.last_restore):
                out.replayed = cleared.last_restore
                return
            if not out.before.env_credit_cleared:
                raise ManualNotAllowedError(f"the credit of seller {seller.player_id} is not cleared")
            if out.before.env_reset_count != int(reset_count):
                raise ManualVersionChangedError(
                    f"the credit of seller {seller.player_id} has been cleared {out.before.env_reset_count} times, "
                    f"the operator reviewed {int(reset_count)}"
                )
            after = out.after
            after.completed_orders += cleared.completed_orders
            after.positive_reviews += cleared.positive_reviews
            after.neutral_reviews += cleared.neutral_reviews
            after.known_devices = merge_recent(cleared.known_devices, after.known_devices, MAX_KNOWN_SELLER_DEVICES)
            after.known_networks = merge_recent(cleared.known_networks, after.known_networks, MAX_KNOWN_SELLER_NETWORKS)
            after.env_credit_cleared = False
            after.last_env_changed_at_ms = 0
            after.cleared = ClearedSellerCredit(last_restore=ruling)
            recompute_credit_metrics(after)
            if execute:
                await tx.save_credit_profile(after)

        return await self._apply_ruling(seller, ruling, _body)

    async def env_reset_count(self, seller_player_id: int) -> int:
        """不加锁读这一任被清 0 的次数，没有档案回 0。给操作人看，补回时要原样带回来。"""
        profile = await self.store.get_credit_profile(int(seller_player_id))
        return 0 if profile is None else int(profile.env_reset_count)


def seller_identity_of(rec: Message, w: Message) -> tuple[str, int]:
    """合同的卖家建单时的账号与归属修订号；人民币寄售缺统一身份时取条款里冻结的那份。"""
    account = str(w.seller_identity.account)
    revision = int(w.seller_identity.owner_revision)
    if int(rec.kind) == COMMERCE_KIND_RMB_CONSIGNMENT:
        account = account or str(w.rmb.seller_account)
        revision = revision or int(w.rmb.seller_owner_revision)
    return account, revision


def settled_trade_fact(
    rec: Message | None,
    w: Message | None,
    settled_at_ms: int,
) -> CompletedTradeFact | None:
    """从已结案（Settled）的官方托管合同抽取卖家信用成交事实（与 Go SettledTradeFact 逐行一致）。

    仅统计固定价寄售（kind=3）、集市撮合子单（kind=4/side=0）、拍卖（kind=5）与非角色人民币寄售（kind=6）；
    刻意排除当面交易（kind=2）与角色过户（kind=6 且 character_player_id!=0）。
    """
    if rec is None or w is None or int(rec.status) != COMMERCE_SETTLED or int(rec.seller_player_id) == 0:
        return None
    kind = int(rec.kind)
    order_id = f"commerce:{int(rec.commerce_id)}"
    buyer_id = 0
    amount = 0
    if kind == COMMERCE_KIND_CONSIGNMENT:
        buyer_id = int(rec.buyer_player_id)
        amount = int(rec.unit_price)
    elif kind == COMMERCE_KIND_MARKET_MATCH:
        if int(rec.side) != 0:
            return None
        buyer_id = int(rec.buyer_player_id)
        qty = int(rec.quantity)
        unit = int(rec.unit_price)
        amount = min(UINT64_MAX, unit * qty) if qty > 0 else 0
    elif kind == COMMERCE_KIND_AUCTION_LOT:
        buyer_id = int(w.highest_bidder)
        amount = int(w.highest_bid)
    elif kind == COMMERCE_KIND_RMB_CONSIGNMENT:
        if not w.HasField("rmb") or int(w.rmb.character_player_id) != 0:
            return None
        buyer_id = int(rec.buyer_player_id)
        amount = int(w.rmb.price_fen)
        if str(w.rmb.mall_order_id):
            order_id = str(w.rmb.mall_order_id)
    else:
        return None

    seller_id = int(rec.seller_player_id)
    if buyer_id == 0 or buyer_id == seller_id:
        return None

    seller_acct, seller_rev = seller_identity_of(rec, w)
    buyer_acct = str(w.buyer_identity.account)
    if kind == COMMERCE_KIND_RMB_CONSIGNMENT and not buyer_acct:
        buyer_acct = str(w.rmb.buyer_account)
    if not seller_acct or seller_rev == 0 or (buyer_acct and seller_acct == buyer_acct):
        return None

    return CompletedTradeFact(
        order_id=order_id,
        seller_player_id=seller_id,
        seller_account=seller_acct,
        seller_owner_revision=seller_rev,
        buyer_player_id=buyer_id,
        buyer_account=buyer_acct,
        amount_minor=amount,
        settled_at_ms=int(settled_at_ms),
    )


def parse_commerce_order_id(raw: str) -> int | None:
    """解析评价订单号：支持纯数字或 ``commerce:<id>`` 前缀。"""
    trimmed = raw.strip()
    if trimmed.startswith("commerce:"):
        trimmed = trimmed[len("commerce:") :]
    if not trimmed or not trimmed.isdigit():
        return None
    val = int(trimmed)
    return val if 0 < val <= UINT64_MAX else None


def seller_credit_view(protocol: Protocol, profile: SellerCreditProfile, *, listing_limit: int = 0) -> Message:
    """投影对外脱敏的 trade.SellerCreditView（严禁下发账号、IP 与设备指纹）。listing_limit 只在看自己时填，0 表示不展示。"""
    return protocol.message(
        "trade.SellerCreditView",
        seller_player_id=int(profile.seller_player_id),
        owner_revision=int(profile.owner_revision),
        ownership_changed=bool(profile.ownership_changed),
        ownership_changed_at_ms=int(profile.ownership_changed_at_ms),
        epoch_started_at_ms=int(profile.epoch_started_at_ms),
        completed_orders=int(profile.completed_orders),
        positive_reviews=int(profile.positive_reviews),
        neutral_reviews=int(profile.neutral_reviews),
        negative_reviews=int(profile.negative_reviews),
        violation_count=int(profile.violation_count),
        env_credit_cleared=bool(profile.env_credit_cleared),
        env_reset_count=int(profile.env_reset_count),
        last_env_changed_at_ms=int(profile.last_env_changed_at_ms),
        credit_score=int(profile.credit_score),
        star_rating_tenths=int(profile.star_rating_tenths),
        positive_rate_bps=int(profile.positive_rate_bps),
        risk_tier=str(profile.risk_tier),
        listing_limit=int(listing_limit),
    )


# -- 近 7 日中位成交参考价（p50） ------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class MarketFillSample:
    """一笔真实已结案市场撮合子单观测样本。"""

    item_config_id: int
    currency_type: int
    unit_price: int
    quantity: int
    seller_account: str = ""
    buyer_account: str = ""
    settled_at_ms: int = 0


@dataclass(frozen=True, slots=True)
class ReferencePrice:
    """服务端基于真实成交计算的近窗中位成交参考价（p50）。"""

    item_config_id: int
    currency_type: int
    median_unit_price: int = 0
    sample_count: int = 0
    insufficient_sample: bool = True


class ReferencePriceReader(TypingProtocol):
    """查询某标准品在指定币种下的近期真实中位成交价。"""

    async def reference_price(self, item_config_id: int, currency_type: int, now_ms: int) -> ReferencePrice: ...


def compute_reference_price(
    samples: Sequence[MarketFillSample],
    item_config_id: int,
    currency_type: int,
    now_ms: int,
    window_ms: int = 0,
    min_samples: int = 0,
) -> ReferencePrice:
    """从成交样本中剔除同账号对敲、越界与无效样本，计算真实成交单价的 p50 中位数。"""
    win = int(window_ms) if int(window_ms) > 0 else DEFAULT_REFERENCE_WINDOW_MS
    minimum = int(min_samples) if int(min_samples) > 0 else DEFAULT_REFERENCE_MIN_SAMPLES
    now = int(now_ms)
    floor_ms = now - win if now > win else 0

    prices: list[int] = []
    for s in samples:
        if int(s.item_config_id) != int(item_config_id) or int(s.currency_type) != int(currency_type):
            continue
        if int(s.unit_price) <= 0 or int(s.quantity) <= 0:
            continue
        if int(s.settled_at_ms) < floor_ms or int(s.settled_at_ms) > now:
            continue
        if s.seller_account and s.seller_account == s.buyer_account:
            continue
        prices.append(int(s.unit_price))

    count = len(prices)
    if count < minimum:
        return ReferencePrice(
            item_config_id=int(item_config_id),
            currency_type=int(currency_type),
            median_unit_price=0,
            sample_count=count,
            insufficient_sample=True,
        )
    prices.sort()
    mid = count // 2
    if count % 2 == 1:
        median = prices[mid]
    else:
        low, high = prices[mid - 1], prices[mid]
        median = low + (high - low) // 2
    return ReferencePrice(
        item_config_id=int(item_config_id),
        currency_type=int(currency_type),
        median_unit_price=median,
        sample_count=count,
        insufficient_sample=False,
    )


class StoreReferencePriceReader:
    """基于 TradeStoreBase 的真实成交参考价读取器（MemoryTradeStore 与 SqlTradeStore 通用）。"""

    def __init__(
        self,
        store,
        *,
        window_ms: int = 0,
        min_samples: int = 0,
    ) -> None:
        self._store = store
        self.window_ms = int(window_ms)
        self.min_samples = int(min_samples)

    async def reference_price(self, item_config_id: int, currency_type: int, now_ms: int) -> ReferencePrice:
        if self._store is None:
            raise StoreUnavailableError("reference price store not configured")
        win = self.window_ms if self.window_ms > 0 else DEFAULT_REFERENCE_WINDOW_MS
        now = int(now_ms)
        floor_ms = max(1, now - win)  # 没结案的合同那一列恒为 0，从 1 起才不会扫到它们
        samples = await self._store.list_settled_market_fills(
            int(item_config_id),
            int(currency_type),
            floor_ms,
            now,
            MAX_REFERENCE_SCAN_ROWS,
        )
        return compute_reference_price(samples, item_config_id, currency_type, now, win, self.min_samples)


async def estimate_selection_value(
    reader: ReferencePriceReader | None,
    sel: Message | None,
    currency_type: int,
    now_ms: int,
) -> tuple[int, bool]:
    """按参考价估算一侧资产选择在指定币种下的公允参考总额（含实例/宠物/跨币种/缺样本时 has_unpriced=True）。"""
    if sel is None:
        return 0, False
    total = 0
    has_unpriced = bool(len(sel.item_uuids) > 0 or int(sel.pet_id) != 0)
    if int(sel.currency_amount) > 0:
        if int(sel.currency_type) != int(currency_type):
            has_unpriced = True
        else:
            total = int(sel.currency_amount)
    if len(sel.items) == 0:
        return total, has_unpriced
    if reader is None:
        return total, True
    for cfg_id, count in sel.items.items():
        cnt = int(count)
        if cnt == 0:
            continue
        ref = await reader.reference_price(int(cfg_id), int(currency_type), int(now_ms))
        if ref.insufficient_sample or ref.median_unit_price == 0:
            has_unpriced = True
            continue
        part = ref.median_unit_price * cnt
        if part > UINT64_MAX or total + part > UINT64_MAX:
            return UINT64_MAX, True
        total += part
    return total, has_unpriced


# -- 当面交易防骗护栏与单日流出统计 -----------------------------------------------------------------------

class FriendRelationReader(TypingProtocol):
    """查询两名角色在权威好友服务中的系统好友关系与持续时长。"""

    async def friendship_duration_ms(self, player_a: int, player_b: int, now_ms: int) -> tuple[bool, int]: ...


class DailyPlayerTradeTracker(TypingProtocol):
    """查询指定角色当日已通过游戏内当面交易流出的货币总额。"""

    async def daily_currency_outflow(self, player_id: int, currency_type: int, day_start_ms: int) -> int: ...


@dataclass(frozen=True, slots=True)
class PlayerTradePolicy:
    """游戏内当面交易防骗策略参数。"""

    mode: str = ""
    consumable_items: tuple[int, ...] = ()
    max_daily_currency_amount: int = 0
    reference_currency_type: int = CURRENCY_GOLD
    min_friend_duration_ms: int = 0
    max_reference_deviation_pct: int = 0
    cooling_lock_duration_ms: int = 0
    allow_acquaintance_cooling_lock: bool = False

    def validate(self) -> None:
        if self.mode not in ("", PLAYER_TRADE_MODE_STRICT_CONSUMABLES):
            raise ValueError(
                f"player_trade.mode({self.mode!r}) must be empty or {PLAYER_TRADE_MODE_STRICT_CONSUMABLES!r}: "
                f"{PLAYER_TRADE_MODE_ACQUAINTANCE_LOCKED!r} still lacks the friend lookup and the post-trade item lock"
            )
        if int(self.max_reference_deviation_pct) < 0 or int(self.max_reference_deviation_pct) >= 100:
            raise ValueError(
                f"player_trade.max_reference_deviation_pct({self.max_reference_deviation_pct}) must be in [0, 99]"
            )
        if int(self.max_daily_currency_amount) < 0:
            raise ValueError("player_trade.max_daily_currency_amount must be >= 0")


@dataclass(frozen=True, slots=True)
class PlayerTradeGuardResult:
    """当面交易防骗评估结果。"""

    require_cooling_lock: bool = False
    cooling_lock_duration_ms: int = 0
    reason: str = ""


def saturating_add_uint64(a: int, b: int) -> int:
    res = int(a) + int(b)
    return UINT64_MAX if res > UINT64_MAX else res


def workflow_currency_outflow(
    protocol: Protocol,
    raw_workflow: bytes,
    currency_type: int,
    *,
    as_seller: bool,
) -> int:
    """从 TradeCommerceWorkflow 二进制提取买/卖一侧指定币种的当面交易流出额。"""
    if not raw_workflow:
        return 0
    w = protocol.message("trade.TradeCommerceWorkflow")
    try:
        w.ParseFromString(bytes(raw_workflow))
    except DecodeError as exc:
        raise StoreUnavailableError(f"failed to decode player trade workflow: {exc}") from exc
    if as_seller:
        sel = w.seller_assets if w.HasField("seller_assets") else None
    else:
        sel = w.buyer_assets if w.HasField("buyer_assets") else None
    if sel is None or int(sel.currency_amount) == 0 or int(sel.currency_type) != int(currency_type):
        return 0
    return int(sel.currency_amount)


class StoreDailyPlayerTradeTracker:
    """基于 TradeStoreBase 的当日当面交易货币流出统计器（MemoryTradeStore 与 SqlTradeStore 通用）。"""

    def __init__(self, store) -> None:
        self._store = store

    async def daily_currency_outflow(self, player_id: int, currency_type: int, day_start_ms: int) -> int:
        if self._store is None:
            raise StoreUnavailableError("daily player trade tracker store not configured")
        pid = int(player_id)
        cur = int(currency_type)
        if pid <= 0 or not is_known_currency(cur):
            raise TradeRejection(ERR_INVALID_PARAMETER, "invalid player_id or currency_type")
        return await self._store.daily_player_trade_currency_outflow(pid, cur, int(day_start_ms))


def _selection_empty(sel: Message | None) -> bool:
    return sel is None or (
        len(sel.items) == 0
        and len(sel.item_uuids) == 0
        and int(sel.pet_id) == 0
        and int(sel.currency_amount) == 0
    )


class PlayerTradeGuard:
    """游戏内当面交易防站外引流与低价偷渡门禁（与 Go PlayerTradeGuard 逐行一致）。"""

    def __init__(
        self,
        policy: PlayerTradePolicy = PlayerTradePolicy(),
        *,
        friends: FriendRelationReader | None = None,
        prices: ReferencePriceReader | None = None,
        daily_out: DailyPlayerTradeTracker | None = None,
    ) -> None:
        self.policy = policy
        self.friends = friends
        self.prices = prices
        self.daily_out = daily_out

    def _is_consumable_only(self, sel: Message | None) -> bool:
        if _selection_empty(sel):
            return True
        assert sel is not None
        if len(sel.item_uuids) > 0 or int(sel.pet_id) != 0:
            return False
        allowed = set(self.policy.consumable_items)
        return all(int(cfg_id) in allowed for cfg_id in sel.items)

    async def _check_currency_cap(self, player_id: int, sel: Message | None, now_ms: int) -> None:
        if sel is None or int(sel.currency_amount) == 0:
            return
        amt = int(sel.currency_amount)
        cap = int(self.policy.max_daily_currency_amount)
        if cap == 0 or amt > cap:
            raise TradeRejection(ERR_TRADE_ASSET_NOT_TRADABLE, "daily player trade currency limit exceeded")
        if self.daily_out is not None:
            day_start = (int(now_ms) // DAY_MS) * DAY_MS
            used = await self.daily_out.daily_currency_outflow(int(player_id), int(sel.currency_type), day_start)
            if used > cap or amt > cap - used:
                raise TradeRejection(ERR_TRADE_ASSET_NOT_TRADABLE, "daily player trade currency quota exhausted")

    async def evaluate(
        self,
        seller_id: int,
        buyer_id: int,
        seller_assets: Message | None,
        buyer_assets: Message | None,
        now_ms: int,
    ) -> PlayerTradeGuardResult:
        """校验游戏内当面交易是否符合防骗策略；Mode 为空不介入，未知模式 fail-closed。"""
        if not self.policy.mode:
            return PlayerTradeGuardResult()
        if int(seller_id) <= 0 or int(buyer_id) <= 0 or int(seller_id) == int(buyer_id):
            raise TradeRejection(ERR_INVALID_PARAMETER, "invalid player trade participants")
        if _selection_empty(seller_assets) and _selection_empty(buyer_assets):
            raise TradeRejection(ERR_INVALID_PARAMETER, "empty player trade assets")
        if self.policy.mode == PLAYER_TRADE_MODE_STRICT_CONSUMABLES:
            return await self._eval_strict_consumables(seller_id, buyer_id, seller_assets, buyer_assets, now_ms)
        if self.policy.mode == PLAYER_TRADE_MODE_ACQUAINTANCE_LOCKED:
            return await self._eval_acquaintance_locked(seller_id, buyer_id, seller_assets, buyer_assets, now_ms)
        raise TradeRejection(ERR_TRADE_ASSET_NOT_TRADABLE, f"unknown player trade mode: {self.policy.mode!r}")

    async def _eval_strict_consumables(
        self,
        seller_id: int,
        buyer_id: int,
        seller_assets: Message | None,
        buyer_assets: Message | None,
        now_ms: int,
    ) -> PlayerTradeGuardResult:
        if not self._is_consumable_only(seller_assets) or not self._is_consumable_only(buyer_assets):
            raise TradeRejection(ERR_TRADE_ASSET_NOT_TRADABLE, "only whitelisted consumables allowed in face-to-face trade")
        await self._check_currency_cap(seller_id, seller_assets, now_ms)
        await self._check_currency_cap(buyer_id, buyer_assets, now_ms)
        return PlayerTradeGuardResult(reason="strict_consumables_ok")

    async def _eval_acquaintance_locked(
        self,
        seller_id: int,
        buyer_id: int,
        seller_assets: Message | None,
        buyer_assets: Message | None,
        now_ms: int,
    ) -> PlayerTradeGuardResult:
        one_sided = _selection_empty(seller_assets) or _selection_empty(buyer_assets)
        cap = int(self.policy.max_daily_currency_amount)
        seller_amt = int(seller_assets.currency_amount) if seller_assets is not None else 0
        buyer_amt = int(buyer_assets.currency_amount) if buyer_assets is not None else 0
        small_consumable_swap = (
            not one_sided
            and self._is_consumable_only(seller_assets)
            and self._is_consumable_only(buyer_assets)
            and (cap == 0 or (seller_amt <= cap and buyer_amt <= cap))
        )
        if small_consumable_swap:
            try:
                await self._check_currency_cap(seller_id, seller_assets, now_ms)
                await self._check_currency_cap(buyer_id, buyer_assets, now_ms)
                return PlayerTradeGuardResult(reason="small_consumable_swap_ok")
            except TradeRejection:
                # 超单日小额互助上限时转入下方熟人硬锁判定。
                pass

        # 硬锁 1：权威系统好友及最短好友时长。
        if self.friends is None:
            raise TradeRejection(ERR_TRADE_ASSET_NOT_TRADABLE, "friend relation reader not configured")
        min_friend_ms = int(self.policy.min_friend_duration_ms) or DEFAULT_MIN_FRIEND_DURATION_MS
        is_friend, duration_ms = await self.friends.friendship_duration_ms(int(seller_id), int(buyer_id), int(now_ms))
        if not is_friend or int(duration_ms) < min_friend_ms:
            raise TradeRejection(ERR_TRADE_ASSET_NOT_TRADABLE, "friendship duration below minimum requirement")

        # 硬锁 2：近 7 日中位参考价偏离保护。
        ref_currency = int(self.policy.reference_currency_type) or CURRENCY_GOLD
        max_dev = int(self.policy.max_reference_deviation_pct)
        if max_dev == 0 or max_dev >= 100:
            max_dev = DEFAULT_MAX_REFERENCE_DEVIATION_PCT
        seller_val, seller_unpriced = await estimate_selection_value(self.prices, seller_assets, ref_currency, now_ms)
        buyer_val, buyer_unpriced = await estimate_selection_value(self.prices, buyer_assets, ref_currency, now_ms)

        deviated = one_sided or seller_unpriced or buyer_unpriced
        if not deviated:
            low, high = (seller_val, buyer_val) if seller_val <= buyer_val else (buyer_val, seller_val)
            keep_pct = 100 - max_dev
            deviated = True if high == 0 else (low * 100 < high * keep_pct)

        if not deviated:
            return PlayerTradeGuardResult(reason="acquaintance_fair_value_ok")
        if not self.policy.allow_acquaintance_cooling_lock:
            raise TradeRejection(ERR_TRADE_ASSET_NOT_TRADABLE, "value deviation exceeds limit")
        lock_ms = int(self.policy.cooling_lock_duration_ms) or DEFAULT_COOLING_LOCK_DURATION_MS
        return PlayerTradeGuardResult(
            require_cooling_lock=True,
            cooling_lock_duration_ms=lock_ms,
            reason="acquaintance_deviation_cooling_lock",
        )
