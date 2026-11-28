"""Scene 零拒审激励视频广告系统（对齐 C++ rewarded_ad_rules.h 与 player_rewarded_ad.cpp）。

合规红线与经济隔离：
- 服务端总开关默认关闭（RewardedAdSlot.enabled = 0），未开启时 GetRewardedAdInfo 返回 enabled=False，开播/领奖均拒绝；
- 奖励严格限定物理不可交易的绑定银两（CURRENCY_TYPE_BIND_GOLD = 3），严禁误配为流通银两(0)或灵石(1)；
- 复用 ClientRequestLedgerComp（WALLET 存盘组）保存短效一次性会话与幂等回执（kind = 21），
  同帧原子落盘以抗 30 秒全屏广告暂停心跳引发的断线重连补领与重复领奖；
- 切日点为 UTC+8 每日 05:00，严格抗时钟回拨（仅前进不倒退）。
"""

from __future__ import annotations

import logging
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass

from ..data import client_request
from ..data.asset_anomaly import AssetGain
from ..data.asset_inventory import BLOCKED, INVALID, UNAVAILABLE, balance, carries_unknown, clone
from ..data.asset_ledger import UINT64_MAX
from .battle_dropin_effects import (
    realm_node_default_kind,
    roll_realm_boon_offer,
    wuxing_week_key,
)
from .scene_appearance import (
    APPEARANCE_ALREADY_OWNED,
    APPEARANCE_INVALID,
    is_owned_appearance,
)

logger = logging.getLogger(__name__)

_SERVICE = "SceneRewardedAdClientPlayer"
CLIENT_REQUEST_KIND_CLAIM_REWARDED_AD = 21

CURRENCY_GOLD = 0
CURRENCY_DIAMOND = 1
CURRENCY_BIND_DIAMOND = 2
CURRENCY_BIND_GOLD = 3

TX_SYSTEM_GRANT = 8

DAY_MS = 86_400_000
WEEK_MS = 7 * DAY_MS
SHIFT_MS = 10_800_000  # UTC+8 05:00 切日
FIRST_MONDAY_05_UTC8_MS = 3 * DAY_MS + 21 * 3_600_000  # 1970-01-05 05:00 UTC+8 切周基准
MAX_DAILY_LIMIT = 20
MAX_SESSION_TTL_SEC = 3600
MAX_REWARD_AMOUNT = 100_000
ALL_PLATFORM_MASK = 0x0F  # bits 0..3: 微信小游戏 / 抖音小游戏 / iOS / Android

REWARD_KIND_BIND_GOLD = 1
REWARD_KIND_TOWER_BOON_REROLL = 2
REWARD_KIND_WARDROBE_1H_TRIAL = 3
REWARD_KIND_MERCHANT_PERSONAL_REFRESH = 4
DEFAULT_WARDROBE_AD_TRIAL_SEC = 3600

# 对应 C++ rewarded_ad_error_tip.pb.h 错误码（39000..39012）。
REWARDED_AD_UNAVAILABLE = 39000
REWARDED_AD_DISABLED = 39001
REWARDED_AD_PLATFORM_UNSUPPORTED = 39002
REWARDED_AD_LEVEL_NOT_ENOUGH = 39003
REWARDED_AD_DAILY_LIMIT_REACHED = 39004
REWARDED_AD_COOLDOWN = 39005
REWARDED_AD_SESSION_INVALID = 39006
REWARDED_AD_SESSION_EXPIRED = 39007
REWARDED_AD_WATCH_TOO_SHORT = 39008
REWARDED_AD_CURRENCY_BLOCKED = 39009
REWARDED_AD_IN_BATTLE = 39010
REWARDED_AD_FROZEN = 39011
REWARDED_AD_SSV_REQUIRED = 39012

SESSION_OK = "ok"
SESSION_INVALID = "invalid"
SESSION_TOO_SHORT = "too_short"
SESSION_EXPIRED = "expired"


@dataclass(frozen=True, slots=True)
class SlotConfig:
    """单条 RewardedAdSlot 配置表的强类型规则快照。"""

    slot_id: int
    enabled: bool
    min_level: int
    daily_limit: int
    cooldown_sec: int
    min_watch_sec: int
    session_ttl_sec: int
    currency_type: int
    reward_amount: int
    require_ssv: bool
    platform_mask: int
    reward_kind: int = REWARD_KIND_BIND_GOLD


@dataclass(frozen=True, slots=True)
class DistributionPolicy:
    """Batch B5 M-8 渠道分发合规矩阵（严格对齐 Go/Unity 零外链切支付硬红线）。"""

    channel: str
    allow_iap: bool
    allow_gifting: bool
    allow_rewarded_ads: bool
    allow_steam_dlc: bool
    allow_external_payment: bool = False


def resolve_distribution_policy(channel: str) -> DistributionPolicy:
    """解析渠道分发功能门控矩阵：未知渠道 fail-closed 禁用全部付费与广告。"""
    norm = (channel or "").strip().lower()
    if norm in ("wechat_minigame_unlicensed", "douyin_minigame_unlicensed"):
        return DistributionPolicy(norm, allow_iap=False, allow_gifting=False, allow_rewarded_ads=True, allow_steam_dlc=False)
    if norm in ("wechat_minigame_licensed", "douyin_minigame_licensed", "ios_app_store", "google_play", "cn_android"):
        return DistributionPolicy(norm, allow_iap=True, allow_gifting=True, allow_rewarded_ads=True, allow_steam_dlc=False)
    if norm == "steam_pc":
        return DistributionPolicy(norm, allow_iap=True, allow_gifting=True, allow_rewarded_ads=False, allow_steam_dlc=True)
    return DistributionPolicy(norm or "unknown", allow_iap=False, allow_gifting=False, allow_rewarded_ads=False, allow_steam_dlc=False)


def resolve_game_day(now_ms: int) -> tuple[int, int] | None:
    """解析 now_ms 所属游戏日区间 [day_start, next_day)，切点 UTC+8 每日 05:00。"""
    if now_ms < 0 or now_ms > UINT64_MAX - SHIFT_MS - DAY_MS:
        return None
    shifted = now_ms + SHIFT_MS
    day_index = shifted // DAY_MS
    day_start = 0 if day_index == 0 else day_index * DAY_MS - SHIFT_MS
    next_day = (day_index + 1) * DAY_MS - SHIFT_MS
    return day_start, next_day


def resolve_game_week(now_ms: int) -> tuple[int, int] | None:
    """解析 now_ms 所属游戏周区间 [week_start, next_week)，切点 UTC+8 每周一 05:00。"""
    if now_ms < FIRST_MONDAY_05_UTC8_MS:
        return None
    offset = (now_ms - FIRST_MONDAY_05_UTC8_MS) % WEEK_MS
    week_start = now_ms - offset
    if week_start > UINT64_MAX - WEEK_MS:
        return None
    return week_start, week_start + WEEK_MS


def platform_bit(client_platform: int) -> int:
    """将 AdClientPlatform(1..4) 映射为平台位掩码。"""
    if not 1 <= client_platform <= 4:
        return 0
    return 1 << (client_platform - 1)


def is_platform_allowed(client_platform: int, platform_mask: int) -> bool:
    bit = platform_bit(client_platform)
    return bit != 0 and (platform_mask & bit) != 0


def validate_slot_config(cfg: SlotConfig) -> str | None:
    """强校验配置表行：槽位 1 仅发 CURRENCY_TYPE_BIND_GOLD(3)，槽位 2..4 严禁发放任何货币（reward_amount=0）。"""
    if cfg.slot_id == 0:
        return "slot id is 0"
    if cfg.daily_limit == 0 or cfg.daily_limit > MAX_DAILY_LIMIT:
        return "daily_limit out of range 1..20"
    if (
        cfg.min_watch_sec == 0
        or cfg.session_ttl_sec == 0
        or cfg.min_watch_sec > cfg.session_ttl_sec
        or cfg.session_ttl_sec > MAX_SESSION_TTL_SEC
    ):
        return "invalid min_watch_sec or session_ttl_sec"
    if not REWARD_KIND_BIND_GOLD <= cfg.reward_kind <= REWARD_KIND_MERCHANT_PERSONAL_REFRESH:
        return "reward_kind out of range 1..4"
    if cfg.currency_type != CURRENCY_BIND_GOLD:
        return "rewarded ad slot must grant CURRENCY_TYPE_BIND_GOLD (3) only"
    if cfg.reward_kind == REWARD_KIND_BIND_GOLD:
        if cfg.reward_amount == 0 or cfg.reward_amount > MAX_REWARD_AMOUNT:
            return "reward_amount out of range 1..100000"
    else:
        if cfg.reward_amount != 0:
            return "non-currency rewarded ad slot must have reward_amount == 0"
    if (cfg.platform_mask & ~ALL_PLATFORM_MASK) != 0:
        return "platform_mask has unknown bits"
    return None


def effective_claimed_today(ad_ledger, current_day_start_ms: int) -> int:
    """抗时钟回拨的今日/本周已领次数查询：仅当周期起点严格前进才归零。"""
    if current_day_start_ms > int(ad_ledger.day_starts_at_ms):
        return 0
    return int(ad_ledger.claimed_today)


def effective_slot_claimed(ad_ledger, slot_id: int, current_week_start_ms: int) -> int:
    """按槽位独立查询本周已领次数（兼容旧档槽位 1 claimed_today 字段）。"""
    if current_week_start_ms > int(ad_ledger.day_starts_at_ms):
        return 0
    per_slot = int(ad_ledger.slot_claimed_this_week.get(slot_id, 0))
    if slot_id == 1 and per_slot == 0:
        return int(ad_ledger.claimed_today)
    return per_slot


def increment_slot_claimed(ad_ledger, slot_id: int) -> int:
    """递增指定槽位本周已领次数，并同步维护槽位 1 的 claimed_today 兼容计数。"""
    cur = int(ad_ledger.slot_claimed_this_week.get(slot_id, 0))
    if slot_id == 1 and cur == 0:
        cur = int(ad_ledger.claimed_today)
    nxt = cur + 1
    ad_ledger.slot_claimed_this_week[slot_id] = nxt
    if slot_id == 1:
        ad_ledger.claimed_today = nxt
    return nxt


def advance_day_if_needed(ad_ledger, current_day_start_ms: int) -> None:
    """推进周期账本（仅前进不清倒退）。"""
    if current_day_start_ms > int(ad_ledger.day_starts_at_ms):
        ad_ledger.day_starts_at_ms = current_day_start_ms
        ad_ledger.claimed_today = 0
        ad_ledger.slot_claimed_this_week.clear()


def cooldown_until_ms(ad_ledger, cooldown_sec: int) -> int:
    """计算冷却截止时刻（UTC 毫秒，0 表示无冷却）。"""
    last_claim = int(ad_ledger.last_claim_at_ms)
    if last_claim == 0 or cooldown_sec == 0:
        return 0
    delta_ms = cooldown_sec * 1000
    if last_claim > UINT64_MAX - delta_ms:
        return UINT64_MAX
    return last_claim + delta_ms


def verify_active_session(
    ad_ledger,
    slot_id: int,
    ad_session_id: int,
    now_ms: int,
    min_watch_sec: int,
    session_ttl_sec: int,
) -> str:
    """核验一次性广告会话是否匹配、达到最短观看时长且未过期。"""
    issued_ms = int(ad_ledger.active_session_issued_ms)
    if (
        ad_session_id == 0
        or int(ad_ledger.active_session_id) != ad_session_id
        or int(ad_ledger.active_session_slot_id) != slot_id
        or issued_ms == 0
    ):
        return SESSION_INVALID
    if now_ms < issued_ms:
        return SESSION_TOO_SHORT
    elapsed_ms = now_ms - issued_ms
    if elapsed_ms > session_ttl_sec * 1000:
        return SESSION_EXPIRED
    if elapsed_ms < min_watch_sec * 1000:
        return SESSION_TOO_SHORT
    return SESSION_OK


def _ledger_is_valid(ledger) -> bool:
    """与 client_request.check 同口径校验幂等账本自洽性，损坏时 fail-closed。"""
    next_seq = int(ledger.next_seq) or 1
    if len(ledger.records) > 256:
        return False
    keys: set[int] = set()
    seqs: set[int] = set()
    for rec in ledger.records:
        key = int(rec.key)
        seq = int(rec.seq)
        if (
            not key
            or key in keys
            or len(rec.fingerprint) != 16
            or not 1 <= seq < next_seq
            or seq in seqs
            or not int(rec.kind)
        ):
            return False
        keys.add(key)
        seqs.add(seq)
    return True


def _generate_session_id(avoid_id: int) -> int:
    """生成 63 位非 0 随机一次性会话号，避免与前一次挂起会话号重复。"""
    for _ in range(8):
        candidate = secrets.randbits(63)
        if candidate != 0 and candidate != avoid_id:
            return candidate
    return 2 if avoid_id == 1 else 1


def _row_to_config(row) -> tuple[SlotConfig | None, str | None]:
    enabled_raw = int(row.enabled)
    ssv_raw = int(row.require_ssv)
    if enabled_raw not in (0, 1) or ssv_raw not in (0, 1):
        return None, "enabled or require_ssv must be 0 or 1"
    reward_kind = int(getattr(row, "reward_kind", 0)) or REWARD_KIND_BIND_GOLD
    cfg = SlotConfig(
        slot_id=int(row.id),
        enabled=enabled_raw != 0,
        min_level=int(row.min_level),
        daily_limit=int(row.daily_limit),
        cooldown_sec=int(row.cooldown_sec),
        min_watch_sec=int(row.min_watch_sec),
        session_ttl_sec=int(row.session_ttl_sec),
        currency_type=int(row.currency_type),
        reward_amount=int(row.reward_amount),
        require_ssv=ssv_raw != 0,
        platform_mask=int(row.platform_mask),
        reward_kind=reward_kind,
    )
    reason = validate_slot_config(cfg)
    if reason is not None:
        return None, reason
    return cfg, None


def _fill_slot_view(
    cfg: SlotConfig,
    ad_ledger,
    client_platform: int,
    player_level: int,
    day_start_ms: int,
    next_day_ms: int,
    now_ms: int,
    out,
) -> None:
    out.Clear()
    out.slot_id = cfg.slot_id
    platform_ok = client_platform == 0 or is_platform_allowed(client_platform, cfg.platform_mask)
    out.enabled = bool(cfg.enabled and platform_ok and player_level >= cfg.min_level)
    out.min_level = cfg.min_level
    out.daily_limit = cfg.daily_limit
    out.claimed_today = effective_slot_claimed(ad_ledger, cfg.slot_id, day_start_ms)
    out.next_reset_ms = next_day_ms
    cd = cooldown_until_ms(ad_ledger, cfg.cooldown_sec)
    out.cooldown_until_ms = cd if cd > now_ms else 0
    out.currency_type = cfg.currency_type
    out.reward_amount = cfg.reward_amount
    out.reward_kind = cfg.reward_kind


class SceneRewardedAd:
    """Scene 激励视频广告 RPC 处理器（540 GetInfo / 541 BeginSession / 542 Claim）。"""

    def __init__(
        self,
        scene,
        tables,
        assets,
        *,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self.scene = scene
        self.protocol = scene.protocol
        self.tables = tables
        self.assets = assets
        self.now_ms = clock or (lambda: time.time_ns() // 1_000_000)

    def register(self) -> None:
        self.validate_tables()
        self.scene.register(_SERVICE, "GetRewardedAdInfo", self.get_info)
        self.scene.register(_SERVICE, "BeginRewardedAdSession", self.begin_session, mutating=True)
        self.scene.register(_SERVICE, "ClaimRewardedAd", self.claim, mutating=True)

    def _table(self):
        return self.tables.tables.get("RewardedAdSlot")

    def validate_tables(self) -> bool:
        """校验 RewardedAdSlot 全表行（强断言仅发 CURRENCY_TYPE_BIND_GOLD），非法行记 ERROR 并在运行期拒载。"""
        table = self._table()
        if table is None:
            return True
        ok = True
        for row in table.rows():
            cfg, reason = _row_to_config(row)
            if cfg is None:
                logger.error(
                    "[RewardedAd] invalid RewardedAdSlot row: id=%d reason=%s",
                    int(row.id),
                    reason or "unknown",
                )
                ok = False
        return ok

    def _resolve_slot(self, slot_id: int) -> tuple[SlotConfig | None, str | None]:
        table = self._table()
        row = None if table is None else table.get(slot_id)
        if row is None:
            return None, "slot row not found"
        return _row_to_config(row)

    def _reject(self, route, tip_id: int):
        resp = self.protocol.message(route.response_type)
        resp.error_message.id = tip_id
        return resp

    def get_info(self, _world, player, route, request):
        """540 查询可用激励视频槽位与双银两余额（纯只读）。"""
        now_val = int(self.now_ms())
        data = self.scene.rows.assemble(player.snapshot)
        if not _ledger_is_valid(data.client_request_ledger):
            return self._reject(route, REWARDED_AD_UNAVAILABLE)
        day_pair = resolve_game_week(now_val)
        if day_pair is None:
            return self._reject(route, REWARDED_AD_UNAVAILABLE)
        day_start_ms, next_day_ms = day_pair

        player_level = int(data.level_component.level)
        client_platform = int(request.client_platform)
        resp = self.protocol.message(
            route.response_type,
            server_time_ms=now_val,
            bind_gold_balance=balance(data, CURRENCY_BIND_GOLD),
            gold_balance=balance(data, CURRENCY_GOLD),
        )
        table = self._table()
        valid_slots: list[SlotConfig] = []
        if table is not None:
            for row in table.rows():
                cfg, _ = _row_to_config(row)
                if cfg is not None:
                    valid_slots.append(cfg)
        valid_slots.sort(key=lambda item: item.slot_id)
        ad_ledger = data.client_request_ledger.rewarded_ad
        for cfg in valid_slots:
            _fill_slot_view(
                cfg,
                ad_ledger,
                client_platform,
                player_level,
                day_start_ms,
                next_day_ms,
                now_val,
                resp.slots.add(),
            )
        return resp

    async def begin_session(self, _world, player, route, request):
        """541 开播前签发一次性短效会话并随 WALLET 组落盘。"""
        now_val = int(self.now_ms())
        if carries_unknown(request):
            return self._reject(route, INVALID)
        if self.assets._player_in_battle(player):
            return self._reject(route, REWARDED_AD_IN_BATTLE)
        if not self.scene.mutable(player):
            return self._reject(route, REWARDED_AD_FROZEN)

        data = self.scene.rows.assemble(player.snapshot)
        if not _ledger_is_valid(data.client_request_ledger):
            return self._reject(route, REWARDED_AD_UNAVAILABLE)

        slot_id = int(request.slot_id)
        client_platform = int(request.client_platform)
        cfg, reason = self._resolve_slot(slot_id)
        if cfg is None:
            logger.warning(
                "[RewardedAd] metric=rewarded_ad_session_rejected reason=invalid_slot player_id=%d slot_id=%d detail=%s",
                player.player_id,
                slot_id,
                reason or "unknown",
            )
            return self._reject(route, REWARDED_AD_UNAVAILABLE)
        if not cfg.enabled:
            return self._reject(route, REWARDED_AD_DISABLED)
        if not is_platform_allowed(client_platform, cfg.platform_mask):
            return self._reject(route, REWARDED_AD_PLATFORM_UNSUPPORTED)
        if int(data.level_component.level) < cfg.min_level:
            return self._reject(route, REWARDED_AD_LEVEL_NOT_ENOUGH)

        day_pair = resolve_game_week(now_val)
        if day_pair is None:
            return self._reject(route, REWARDED_AD_UNAVAILABLE)
        day_start_ms, _ = day_pair

        ad_ledger = data.client_request_ledger.rewarded_ad
        if effective_slot_claimed(ad_ledger, cfg.slot_id, day_start_ms) >= cfg.daily_limit:
            return self._reject(route, REWARDED_AD_DAILY_LIMIT_REACHED)
        cd = cooldown_until_ms(ad_ledger, cfg.cooldown_sec)
        if cd > 0 and now_val < cd:
            return self._reject(route, REWARDED_AD_COOLDOWN)
        if cfg.reward_kind == REWARD_KIND_BIND_GOLD:
            if self.assets.currency_blocked(data, CURRENCY_BIND_GOLD):
                return self._reject(route, REWARDED_AD_CURRENCY_BLOCKED)
            if self.assets.credit_overflows(data, CURRENCY_BIND_GOLD, cfg.reward_amount, now_seconds=now_val // 1000):
                return self._reject(route, REWARDED_AD_UNAVAILABLE)

        staged = clone(data)
        staged_ad = staged.client_request_ledger.rewarded_ad
        advance_day_if_needed(staged_ad, day_start_ms)
        session_id = _generate_session_id(int(staged_ad.active_session_id))
        staged_ad.active_session_id = session_id
        staged_ad.active_session_issued_ms = now_val
        staged_ad.active_session_slot_id = cfg.slot_id

        saved = await self.assets._save(player, staged, 0)
        if not saved:
            return self._reject(route, UNAVAILABLE)

        ttl_ms = cfg.session_ttl_sec * 1000
        expires_at = UINT64_MAX if now_val > UINT64_MAX - ttl_ms else now_val + ttl_ms
        logger.info(
            "[RewardedAd] metric=rewarded_ad_session_issued player_id=%d slot_id=%d platform=%d ad_session_id=%d",
            player.player_id,
            cfg.slot_id,
            client_platform,
            session_id,
        )
        return self.protocol.message(
            route.response_type,
            ad_session_id=session_id,
            expires_at_ms=expires_at,
        )

    async def claim(self, _world, player, route, request):
        """542 完播后幂等核销会话、仅发放绑定银两并原子提交 WALLET 存盘。"""
        now_val = int(self.now_ms())
        if carries_unknown(request):
            return self._reject(route, INVALID)
        req_id = int(request.client_request_id)
        if req_id == 0:
            return self._reject(route, INVALID)

        data = self.scene.rows.assemble(player.snapshot)
        # 1. 幂等查重排在一切状态校验之前（首次已成功，重放直接回首次结果）。
        error, fingerprint, prior = client_request.check(
            data.client_request_ledger,
            request,
            CLIENT_REQUEST_KIND_CLAIM_REWARDED_AD,
        )
        if error:
            return self._reject(route, error)
        if prior is not None:
            cfg_prior, _ = self._resolve_slot(int(request.slot_id))
            resp = self.protocol.message(
                route.response_type,
                currency_type=int(prior.rewarded_ad_currency_type),
                reward_amount=int(prior.rewarded_ad_amount),
                currency_balance=balance(data, CURRENCY_BIND_GOLD),
                gold_balance=balance(data, CURRENCY_GOLD),
                replayed=True,
                reward_kind=cfg_prior.reward_kind if cfg_prior is not None else REWARD_KIND_BIND_GOLD,
            )
            day_pair = resolve_game_week(now_val)
            if day_pair is not None and cfg_prior is not None:
                _fill_slot_view(
                    cfg_prior,
                    data.client_request_ledger.rewarded_ad,
                    0,
                    int(data.level_component.level),
                    day_pair[0],
                    day_pair[1],
                    now_val,
                    resp.slot,
                )
            return resp

        # 2. 运行状态校验。
        if self.assets._player_in_battle(player):
            return self._reject(route, REWARDED_AD_IN_BATTLE)
        if not self.scene.mutable(player):
            return self._reject(route, REWARDED_AD_FROZEN)

        # 3. 配表、等级、日限与冷却校验。
        slot_id = int(request.slot_id)
        ad_session_id = int(request.ad_session_id)
        cfg, _ = self._resolve_slot(slot_id)
        if cfg is None:
            return self._reject(route, REWARDED_AD_UNAVAILABLE)
        if not cfg.enabled:
            return self._reject(route, REWARDED_AD_DISABLED)
        player_level = int(data.level_component.level)
        if player_level < cfg.min_level:
            return self._reject(route, REWARDED_AD_LEVEL_NOT_ENOUGH)

        day_pair = resolve_game_week(now_val)
        if day_pair is None:
            return self._reject(route, REWARDED_AD_UNAVAILABLE)
        day_start_ms, next_day_ms = day_pair

        ad_ledger = data.client_request_ledger.rewarded_ad
        if effective_slot_claimed(ad_ledger, cfg.slot_id, day_start_ms) >= cfg.daily_limit:
            return self._reject(route, REWARDED_AD_DAILY_LIMIT_REACHED)
        cd = cooldown_until_ms(ad_ledger, cfg.cooldown_sec)
        if cd > 0 and now_val < cd:
            return self._reject(route, REWARDED_AD_COOLDOWN)

        # 4. 一次性会话、最短观看时长、TTL 与可选 SSV 校验。
        verdict = verify_active_session(
            ad_ledger,
            cfg.slot_id,
            ad_session_id,
            now_val,
            cfg.min_watch_sec,
            cfg.session_ttl_sec,
        )
        if verdict == SESSION_INVALID:
            logger.warning(
                "[RewardedAd] metric=rewarded_ad_claim_rejected reason=session_invalid player_id=%d slot_id=%d ad_session_id=%d",
                player.player_id,
                cfg.slot_id,
                ad_session_id,
            )
            return self._reject(route, REWARDED_AD_SESSION_INVALID)
        if verdict == SESSION_EXPIRED:
            logger.warning(
                "[RewardedAd] metric=rewarded_ad_claim_rejected reason=session_expired player_id=%d slot_id=%d ad_session_id=%d",
                player.player_id,
                cfg.slot_id,
                ad_session_id,
            )
            return self._reject(route, REWARDED_AD_SESSION_EXPIRED)
        if verdict == SESSION_TOO_SHORT:
            logger.warning(
                "[RewardedAd] metric=rewarded_ad_claim_rejected reason=too_fast player_id=%d slot_id=%d ad_session_id=%d",
                player.player_id,
                cfg.slot_id,
                ad_session_id,
            )
            return self._reject(route, REWARDED_AD_WATCH_TOO_SHORT)
        if cfg.require_ssv and not str(request.ssv_proof):
            return self._reject(route, REWARDED_AD_SSV_REQUIRED)

        # 5. 按 reward_kind 分派前置校验（槽位 2..4 零货币产出、零永久拥有污染）。
        rerolled_offers: list[int] = []
        merchant_round_id = 0
        trial_target_id = ""
        trial_duration_sec = DEFAULT_WARDROBE_AD_TRIAL_SEC

        if cfg.reward_kind == REWARD_KIND_BIND_GOLD:
            if self.assets.currency_blocked(data, CURRENCY_BIND_GOLD):
                return self._reject(route, REWARDED_AD_CURRENCY_BLOCKED)
            if self.assets.credit_overflows(data, CURRENCY_BIND_GOLD, cfg.reward_amount, now_seconds=now_val // 1000):
                return self._reject(route, REWARDED_AD_UNAVAILABLE)
        elif cfg.reward_kind == REWARD_KIND_TOWER_BOON_REROLL:
            tower_ro = data.season_component.wuxing_tower
            if (
                not tower_ro.run_active
                or int(tower_ro.run_id) == 0
                or not tower_ro.pending_offer_sigil_ids
            ):
                return self._reject(route, INVALID)
            expected_run_u32 = int(request.target_param_u32)
            if expected_run_u32 and (int(tower_ro.run_id) & 0xFFFF_FFFF) != expected_run_u32:
                return self._reject(route, INVALID)
            # M-7 硬闸：每局五行幻境最多重随 1 次，杜绝反复 SL。
            if int(tower_ro.ad_reroll_used_run_id) == int(tower_ro.run_id):
                return self._reject(route, REWARDED_AD_DAILY_LIMIT_REACHED)
            run_wk = int(tower_ro.run_week_key) or int(tower_ro.week_key) or wuxing_week_key(now_val)
            floor = int(tower_ro.current_floor) or 1
            node_kind = int(tower_ro.current_node_kind) or realm_node_default_kind(floor)
            next_salt = int(tower_ro.event_reroll_count) + 1
            rerolled_offers = list(
                roll_realm_boon_offer(
                    run_wk,
                    int(tower_ro.run_id),
                    floor,
                    node_kind,
                    next_salt,
                    tuple(int(x) for x in tower_ro.active_sigil_ids),
                )
            )
            if not rerolled_offers:
                return self._reject(route, REWARDED_AD_UNAVAILABLE)
        elif cfg.reward_kind == REWARD_KIND_WARDROBE_1H_TRIAL:
            trial_target_id = str(request.target_param_str or "").strip()
            char_table = self.tables.tables.get("CharacterAppearance")
            matched_row = None
            if char_table is not None and trial_target_id:
                for row in char_table.rows():
                    if str(row.appearance_id) == trial_target_id:
                        matched_row = row
                        break
            if matched_row is None or int(matched_row.enabled) == 0:
                return self._reject(route, APPEARANCE_INVALID)
            bit_idx: int | None = None
            try:
                bit_idx = char_table.bit_index(int(matched_row.id))
            except (AttributeError, KeyError):
                bit_idx = None
            profile_ro = data.profile_component
            if is_owned_appearance(
                bytes(profile_ro.appearance_owned_bits),
                bit_idx,
                str(profile_ro.appearance_id),
                trial_target_id,
            ):
                return self._reject(route, APPEARANCE_ALREADY_OWNED)
            rule_table = self.tables.tables.get("AppearanceRule")
            if rule_table is not None:
                rule_rows = rule_table.rows()
                if rule_rows and int(rule_rows[0].trial_duration_seconds) > 0:
                    trial_duration_sec = int(rule_rows[0].trial_duration_seconds)
        elif cfg.reward_kind == REWARD_KIND_MERCHANT_PERSONAL_REFRESH:
            merchant = getattr(self.scene, "merchant", None)
            if merchant is None:
                return self._reject(route, REWARDED_AD_UNAVAILABLE)
            m_err, merchant_round_id = merchant.validate_personal_shelf_refresh(
                _world,
                player,
                data,
                int(request.target_param_u32),
                now_val,
            )
            if m_err:
                return self._reject(route, m_err)
        else:
            return self._reject(route, REWARDED_AD_UNAVAILABLE)

        # 6. 候选账本预演 + 分派发放 + 同帧原子提交。
        staged = clone(data)
        staged_ad = staged.client_request_ledger.rewarded_ad
        advance_day_if_needed(staged_ad, day_start_ms)
        slot_claimed = increment_slot_claimed(staged_ad, cfg.slot_id)
        staged_ad.last_claim_at_ms = now_val
        if int(staged_ad.total_claimed_lifetime) < UINT64_MAX:
            staged_ad.total_claimed_lifetime = int(staged_ad.total_claimed_lifetime) + 1
        staged_ad.active_session_id = 0
        staged_ad.active_session_issued_ms = 0
        staged_ad.active_session_slot_id = 0

        reward_amount_out = cfg.reward_amount if cfg.reward_kind == REWARD_KIND_BIND_GOLD else 0
        client_request.remember(
            staged.client_request_ledger,
            req_id,
            CLIENT_REQUEST_KIND_CLAIM_REWARDED_AD,
            fingerprint,
            rewarded_ad_currency_type=CURRENCY_BIND_GOLD,
            rewarded_ad_amount=reward_amount_out,
        )
        if not _ledger_is_valid(staged.client_request_ledger):
            return self._reject(route, UNAVAILABLE)

        gains: list[AssetGain] = []
        if cfg.reward_kind == REWARD_KIND_BIND_GOLD:
            add_err = self.assets.add_currency(
                staged,
                CURRENCY_BIND_GOLD,
                cfg.reward_amount,
                gains=gains,
                now_seconds=now_val // 1000,
            )
            if add_err == BLOCKED:
                return self._reject(route, REWARDED_AD_CURRENCY_BLOCKED)
            if add_err:
                logger.error(
                    "[RewardedAd] AddCurrency failed after precheck player_id=%d slot_id=%d amount=%d err=%d",
                    player.player_id,
                    cfg.slot_id,
                    cfg.reward_amount,
                    add_err,
                )
                return self._reject(route, REWARDED_AD_UNAVAILABLE)
        elif cfg.reward_kind == REWARD_KIND_TOWER_BOON_REROLL:
            tower = staged.season_component.wuxing_tower
            tower.event_reroll_count = int(tower.event_reroll_count) + 1
            tower.ad_reroll_used_run_id = int(tower.run_id)
            tower.ClearField("pending_offer_sigil_ids")
            tower.pending_offer_sigil_ids.extend(rerolled_offers)
            if int(tower.revision) < UINT64_MAX:
                tower.revision = int(tower.revision) + 1
        elif cfg.reward_kind == REWARD_KIND_WARDROBE_1H_TRIAL:
            # 仅写临时试穿字段与到期时间，绝不置位永久拥有位图 appearance_owned_bits。
            now_sec = now_val // 1000
            staged.profile_component.trial_appearance_id = trial_target_id
            staged.profile_component.trial_expires_at = now_sec + trial_duration_sec
        elif cfg.reward_kind == REWARD_KIND_MERCHANT_PERSONAL_REFRESH:
            staged_ad.merchant_reroll_round_id = merchant_round_id
            staged_ad.merchant_reroll_seq = 1

        saved = await self.assets._save(
            player,
            staged,
            TX_SYSTEM_GRANT,
            correlation=ad_session_id,
            gains=gains,
        )
        if not saved:
            return self._reject(route, UNAVAILABLE)

        resp = self.protocol.message(
            route.response_type,
            currency_type=CURRENCY_BIND_GOLD,
            reward_amount=reward_amount_out,
            currency_balance=balance(staged, CURRENCY_BIND_GOLD),
            gold_balance=balance(staged, CURRENCY_GOLD),
            replayed=False,
            reward_kind=cfg.reward_kind,
        )
        if rerolled_offers:
            resp.rerolled_sigil_ids.extend(rerolled_offers)
        _fill_slot_view(
            cfg,
            staged.client_request_ledger.rewarded_ad,
            0,
            player_level,
            day_start_ms,
            next_day_ms,
            now_val,
            resp.slot,
        )
        logger.info(
            "[RewardedAd] metric=rewarded_ad_claimed player_id=%d slot_id=%d reward_kind=%d currency_type=%d reward_amount=%d claimed=%d client_request_id=%d",
            player.player_id,
            cfg.slot_id,
            cfg.reward_kind,
            CURRENCY_BIND_GOLD,
            reward_amount_out,
            slot_claimed,
            req_id,
        )
        return resp
