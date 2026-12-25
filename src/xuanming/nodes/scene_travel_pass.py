"""Scene 青云游历手记系统（对齐 C++ travel_pass_rules.h 与 player_travel_pass.cpp）。

不肝不逼氪双轨游历活动：
- 零日常任务、零连续签到、零周清打卡；正常游玩结算自动累计游历点（封顶 max_points）；
- 典藏轨支持先玩后买随时补领，按期次表配的币种扣（现行全部是真实充值灵石，绝不拿绑定灵石混扣）；
- 解锁典藏后永不过期（即使超出 ends_at_ms，已解锁期次仍可推点并随时领奖）；
- 所有物品强制 bound=True（不可交易/不可挂集市），纪念头像框/称谓零战力纯外显；
- 解锁与领奖均强制非 0 client_request_id 接入 ClientRequestLedgerComp（kind=16/17），
  与 WALLET / BAG 同事务原子落盘并记录 TX_TRAVEL_PASS_UNLOCK(45) / TX_TRAVEL_PASS_REWARD(46)。

期名、说明、奖励名都不下发：客户端按 ID 查本地配置表。
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from itertools import pairwise

from ..data import client_request
from ..data.asset_anomaly import AssetGain
from ..data.asset_inventory import (
    BLOCKED,
    INSUFFICIENT,
    INVALID,
    MAX_NEW_STACKS,
    UNAVAILABLE,
    bag_capacity,
    balance,
    carries_unknown,
    clone,
)
from ..data.asset_ledger import UINT64_MAX
from ..localization import encode, encode_table
from .scene_player import _bag

logger = logging.getLogger(__name__)

_SERVICE = "SceneActivityClientPlayer"
CLIENT_REQUEST_KIND_UNLOCK_TRAVEL_PASS = 16
CLIENT_REQUEST_KIND_CLAIM_TRAVEL_PASS = 17

CURRENCY_GOLD = 0
CURRENCY_DIAMOND = 1
CURRENCY_BIND_DIAMOND = 2

TX_TRAVEL_PASS_UNLOCK = 45
TX_TRAVEL_PASS_REWARD = 46

COSMETIC_SLOT_FRAME = 1
COSMETIC_SLOT_TITLE = 2

ACTIVITY_ID_TRAVEL_PASS = 900001
ACTIVITY_ID_APPEARANCE_SHOWCASE = 900002
ACTIVITY_ID_SPIRIT_SHOP_SHOWCASE = 900003

ENTRY_KIND_TRAVEL_PASS = 3
ENTRY_KIND_APPEARANCE_SHOWCASE = 4
ENTRY_KIND_SPIRIT_SHOP_SHOWCASE = 5

MAX_PASS_RECORDS = 64
# 档位序号 1..32，领取掩码只用低 32 位。纪念键只随某个「档位 × 轨道」领取位的首次置位而记，一位最多一个，
# 所以每期键数 ≤ 2 × 32：策划怎么改已发布档位的键都挤不满。
MAX_TIERS_PER_PASS = 32
MAX_COSMETICS_PER_SEASON = 2 * MAX_TIERS_PER_PASS
# 挂机卡套餐 id 1..64：每个套餐对一个玩家只送一次附赠框，记在 bonus_frame_granted_plan_mask 第 id-1 位，附赠键数因此 ≤ 64。
MAX_BONUS_FRAME_PLAN_ID = 64
MAX_COSMETIC_KEY_BYTES = 64
MAX_PRICE = 1_000_000_000
_MAX_UINT32 = 0xFFFFFFFF

# 对应 C++ travel_pass_error_tip.pb.h 错误码（38000..38012）。
TRAVEL_PASS_UNAVAILABLE = 38000
TRAVEL_PASS_NOT_OPEN = 38001
TRAVEL_PASS_ALREADY_UNLOCKED = 38002
TRAVEL_PASS_PRICE_CHANGED = 38003
TRAVEL_PASS_CURRENCY_NOT_ENOUGH = 38004
TRAVEL_PASS_NOT_REACHED = 38005
TRAVEL_PASS_PREMIUM_REQUIRED = 38006
TRAVEL_PASS_NOTHING_TO_CLAIM = 38007
TRAVEL_PASS_BAG_FULL = 38008
TRAVEL_PASS_ITEM_BLOCKED = 38009
TRAVEL_PASS_FROZEN = 38010
TRAVEL_PASS_IN_BATTLE = 38011
TRAVEL_PASS_COSMETIC_NOT_OWNED = 38012

# 发给客户端的多语言文本号（ServerText.xlsx），注释是中文原文。
_TEXT_UNAVAILABLE = 202195  # 游历手记暂未开放
_TEXT_CATALOG_CLAIMABLE = 202196  # 有 {0} 档游历好礼待领取 · 免费轨可领，典藏轨可先玩满再补票
_TEXT_CATALOG_PREMIUM = 202197  # 典藏手记已解锁（永不过期）· 正常打试炼/会武自动涨游历印，无每日打卡
_TEXT_CATALOG_FREE = 202198  # 无每日打卡、正常战斗自动涨点；免费领定星保底符，满点后可自愿 {0} 灵石领典藏外观
_TEXT_PERIOD_CUMULATIVE = 202199  # 整期累计 · 无日清
_TEXT_BINDING_SELF_ONLY = 202200  # 绑定仅自用
_TEXT_SHOWCASE_APPEARANCE_NAME = 202201  # 留灯风物 · 免费试穿
_TEXT_SHOWCASE_APPEARANCE_TRIAL = 202202  # 还有 {0} 位角色可免费试穿 1 小时，阅读人物志并随时自由切换（0 数值加成）
_TEXT_SHOWCASE_APPEARANCE_OWNED = 202203  # 永久收藏衣柜与人物志合篇 · 已拥有形象随时免费切换，0 战力加成
_TEXT_SHOWCASE_APPEARANCE_PERIOD = 202204  # 常驻体验 · 零强迫
_TEXT_SHOWCASE_SPIRIT_SHOP_NAME = 202205  # 灵石百宝阁 · 轻便利
_TEXT_SHOWCASE_SPIRIT_SHOP_DESC = 202206  # 明码标价绑定提速包、定星保底符、角色形象卡与轻享卡，0 战力上限加成
_TEXT_SHOWCASE_SPIRIT_SHOP_PERIOD = 202207  # 终身限额 · 按需自愿

# 对应 match.MatchMode 枚举（与 C++ player_travel_pass.cpp 严格一致）。
_MATCH_MODE_5V5 = 1
_MATCH_MODE_1V1 = 3
_MATCH_MODE_PVE_SOLO = 4
_MATCH_MODE_PVE_TEAM = 5
_MATCH_MODE_PVP_TEAM = 7
_MATCH_MODE_POLARITY_5V5 = 8
_MATCH_MODE_GUILD_WAR_PVP = 9
_MATCH_MODE_GUILD_WAR_SIEGE = 10
_MATCH_MODE_SKILL_CLONE = 13
_PVE_ELIGIBLE_MODES = frozenset({_MATCH_MODE_PVE_SOLO, _MATCH_MODE_PVE_TEAM})
_PVP_ELIGIBLE_MODES = frozenset({
    _MATCH_MODE_1V1,
    _MATCH_MODE_5V5,
    _MATCH_MODE_PVP_TEAM,
    _MATCH_MODE_POLARITY_5V5,
    _MATCH_MODE_GUILD_WAR_PVP,
    _MATCH_MODE_GUILD_WAR_SIEGE,
    _MATCH_MODE_SKILL_CLONE,
})
_NPC_ISOLATED_ENCOUNTER_KINDS = (9, 10, 11)  # 归元城演武 / 残局 / 奇谈


@dataclass(frozen=True, slots=True)
class TierTrack:
    """一档里免费轨或典藏轨的奖励；三样都空表示这一轨没有奖励。"""

    item_id: int
    item_count: int
    item_icon_key: str
    gold: int
    cosmetic_key: str

    def __bool__(self) -> bool:
        return bool(self.item_id or self.gold or self.cosmetic_key)


@dataclass(frozen=True, slots=True)
class ResolvedTier:
    tier_id: int
    tier_index: int
    required_points: int
    free: TierTrack
    premium: TierTrack


@dataclass(frozen=True, slots=True)
class ResolvedSeason:
    pass_id: int
    config_revision: int
    enabled: bool
    icon_key: str
    banner_asset_key: str
    starts_at_ms: int
    ends_at_ms: int
    premium_currency_type: int
    premium_price: int
    max_points: int
    pve_win_points: int
    hard_or_pvp_win_points: int
    pvp_qualified_other_points: int
    sort_order: int
    is_archived: bool
    tiers: tuple[ResolvedTier, ...]


@dataclass(frozen=True, slots=True)
class ShelfItem:
    """一期手记加上这名玩家在里面的进度。"""

    season: ResolvedSeason
    record: object | None
    points: int
    window_open: bool

    @property
    def unlocked(self) -> bool:
        return self.record is not None and self.record.premium_unlocked

    @property
    def incomplete(self) -> bool:
        return self.open_for_progress and self.points < self.season.max_points

    @property
    def open_for_progress(self) -> bool:
        """解锁典藏后永不过期：期次已过 ends_at_ms，没满点仍可继续推点。"""
        return self.window_open or (self.unlocked and self.points < self.season.max_points)

    def claimable(self) -> list[tuple[ResolvedTier, bool]]:
        """此刻能领的（档位, 是否典藏轨），档位升序、同档先免费轨。"""
        found = []
        for tier in self.season.tiers if self.record is not None else ():
            if self.points < tier.required_points:
                break
            if tier.free and not has_claimed_tier(self.record.free_claimed_mask, tier.tier_index):
                found.append((tier, False))
            if tier.premium and self.unlocked and not has_claimed_tier(self.record.premium_claimed_mask, tier.tier_index):
                found.append((tier, True))
        return found


def is_valid_cosmetic_key(key: str) -> bool:
    return 6 < len(key.encode("utf-8")) <= MAX_COSMETIC_KEY_BYTES and key.startswith(("frame_", "title_"))


def cosmetic_slot_of(key: str) -> int:
    if key.startswith("frame_"):
        return COSMETIC_SLOT_FRAME
    if key.startswith("title_"):
        return COSMETIC_SLOT_TITLE
    return 0


def has_claimed_tier(mask: int, tier_index: int) -> bool:
    return bool(mask >> (tier_index - 1) & 1)


def has_cosmetic(comp, key: str) -> bool:
    return key in comp.bonus_cosmetic_keys or any(key in season.unlocked_cosmetic_keys for season in comp.seasons)


def _bump_revision(comp) -> None:
    if comp.pass_revision < UINT64_MAX:
        comp.pass_revision += 1


def grant_bonus_cosmetic(comp, plan_id: int, key: str) -> bool:
    """开卡附赠框：每个套餐对一个玩家只结算一次（送了，或玩家本来就有这个键），结算即置该套餐的位，之后再开这个套餐不再送；
    策划给套餐换了框也一样，想让老玩家也拿到新框就开新的套餐 id。

    返回 False 时组件没改：键非法、套餐 id 越界，或附赠键已满（只有坏存档会这样）。
    """
    if not key:
        return True
    if not 1 <= plan_id <= MAX_BONUS_FRAME_PLAN_ID or not is_valid_cosmetic_key(key):
        return False
    plan_bit = 1 << (plan_id - 1)
    if comp.bonus_frame_granted_plan_mask & plan_bit:
        return True
    if key not in comp.bonus_cosmetic_keys:
        if len(comp.bonus_cosmetic_keys) >= MAX_BONUS_FRAME_PLAN_ID:
            return False
        comp.bonus_cosmetic_keys.append(key)
    comp.bonus_frame_granted_plan_mask |= plan_bit
    _bump_revision(comp)
    return True


def validate_comp(comp) -> str | None:
    """校验持久游历手记组件的结构；合法返回 ``None``，否则返回英文原因。"""
    if len(comp.seasons) > MAX_PASS_RECORDS:
        return "seasons exceeds capacity"
    seen_passes: set[int] = set()
    for season in comp.seasons:
        if season.pass_id == 0:
            return "seasons contains zero pass_id"
        if season.pass_id in seen_passes:
            return "seasons contains duplicate pass_id"
        seen_passes.add(season.pass_id)
        if len(season.unlocked_cosmetic_keys) > MAX_COSMETICS_PER_SEASON:
            return "unlocked_cosmetic_keys exceeds capacity"
        if not all(map(is_valid_cosmetic_key, season.unlocked_cosmetic_keys)):
            return "unlocked_cosmetic_keys contains invalid key"
    # 附赠键只随套餐位的首次置位而多一个，键比置位多就是存档坏了；置位最多 64 个，容量也由此封顶。
    if len(comp.bonus_cosmetic_keys) > comp.bonus_frame_granted_plan_mask.bit_count():
        return "bonus_cosmetic_keys outnumber the plans that granted them"
    if not all(map(is_valid_cosmetic_key, comp.bonus_cosmetic_keys)):
        return "bonus_cosmetic_keys contains invalid key"
    for slot, key in (
        (COSMETIC_SLOT_FRAME, comp.equipped_frame_key), (COSMETIC_SLOT_TITLE, comp.equipped_title_key),
    ):
        if key and (cosmetic_slot_of(key) != slot or not has_cosmetic(comp, key)):
            return "equipped cosmetic key is invalid or unowned"
    return None


def is_window_open(season: ResolvedSeason, now_ms: int) -> bool:
    """这一期此刻是否开放：没停用，且在 [starts_at_ms, ends_at_ms) 内（0 表示该侧不限）。"""
    return (
        season.enabled
        and (season.starts_at_ms == 0 or now_ms >= season.starts_at_ms)
        and (season.ends_at_ms == 0 or now_ms < season.ends_at_ms)
    )


def _player_won(settlement) -> bool:
    return (settlement.outcome, settlement.player_team_index) in ((1, 0), (2, 1))


def is_eligible_battle(settlement) -> bool:
    """对齐 C++ PlayerTravelPassSystem::IsEligibleBattle：PVE 只认胜局；PVP 平/负局统一走防挂机门槛。"""
    if (
        not settlement.battle_id
        or not settlement.player_id
        or settlement.fled
        or not settlement.total_rounds
        or settlement.player_team_index > 1
        or settlement.boss_trial_kind in _NPC_ISOLATED_ENCOUNTER_KINDS
        or settlement.outcome not in (1, 2, 3)
    ):
        return False
    if settlement.match_mode in _PVE_ELIGIBLE_MODES:
        return _player_won(settlement)
    # participated 只有正式排位才填，其余对人局恒为假，不能拿它拦。
    if settlement.competitive_ranked and not settlement.participated:
        return False
    return settlement.match_mode in _PVP_ELIGIBLE_MODES and (
        _player_won(settlement)
        or (settlement.total_rounds >= 3 and settlement.manual_action_rounds >= 2
            and settlement.effective_combat_contribution)
    )


def evaluate_battle_points(season: ResolvedSeason, settlement) -> int:
    """这一局给这一期加几点（对齐 C++ ComputeBattlePoints）。"""
    if not is_eligible_battle(settlement):
        return 0
    if settlement.match_mode in _PVE_ELIGIBLE_MODES:
        return season.hard_or_pvp_win_points if settlement.battle_difficulty == 2 else season.pve_win_points
    if not _player_won(settlement):
        return season.pvp_qualified_other_points
    # 帮战胜局与普通 PVE 同档（activity-travel-pass-and-showcase-v1.md §2.3）。
    is_guild_war = settlement.match_mode in (_MATCH_MODE_GUILD_WAR_PVP, _MATCH_MODE_GUILD_WAR_SIEGE)
    return season.pve_win_points if is_guild_war else season.hard_or_pvp_win_points


def active_shelf_item(comp, shelf: list[ShelfItem]) -> ShelfItem | None:
    """唯一在研期次（防多期同时积点）：玩家选定且没满的 → 书架上第一本没满的 → 选定的 → 第一本开放的 →
    最后一本还有奖没领的 → 第一本。"""
    if not shelf:
        return None
    chosen = next((item for item in shelf if item.season.pass_id == comp.active_pass_id), None)
    if chosen is not None and chosen.incomplete:
        return chosen
    return (
        next((item for item in shelf if item.incomplete), None)
        or chosen
        or next((item for item in shelf if item.window_open), None)
        or next((item for item in reversed(shelf) if item.claimable()), None)
        or shelf[0]
    )


def _find_record(comp, pass_id: int):
    return next((season for season in comp.seasons if season.pass_id == pass_id), None)


def _find_or_create_record(comp, pass_id: int):
    record = _find_record(comp, pass_id)
    if record is None and len(comp.seasons) < MAX_PASS_RECORDS:
        record = comp.seasons.add(pass_id=pass_id)
    return record


class SceneTravelPass:
    """Scene 青云游历手记与活动 UI 低打扰种草聚合处理器。"""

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
        self.now_ms = clock if clock is not None else (lambda: int(time.time() * 1000))
        self.unlock_tx = self._resolve_tx("TX_TRAVEL_PASS_UNLOCK", TX_TRAVEL_PASS_UNLOCK)
        self.reward_tx = self._resolve_tx("TX_TRAVEL_PASS_REWARD", TX_TRAVEL_PASS_REWARD)

    def _resolve_tx(self, name: str, fallback: int) -> int:
        try:
            enum_desc = self.protocol.pool.FindEnumTypeByName("TransactionType")
            if enum_desc is not None and name in enum_desc.values_by_name:
                return int(enum_desc.values_by_name[name].number)
        except KeyError:
            pass
        return fallback

    def register(self) -> None:
        self.scene.register(_SERVICE, "GetTravelPassState", self.get_state)
        self.scene.register(_SERVICE, "UnlockTravelPassPremium", self.unlock_premium, mutating=True)
        self.scene.register(_SERVICE, "ClaimTravelPassReward", self.claim_reward, mutating=True)
        self.scene.register(_SERVICE, "EquipTravelPassCosmetic", self.equip_cosmetic, mutating=True)
        self.scene.register(_SERVICE, "SelectActiveTravelPass", self.select_active_pass, mutating=True)

    def _table(self, name: str):
        try:
            return self.tables[name]
        except KeyError:
            return None

    def _resolve_season(self, pass_id: int) -> tuple[ResolvedSeason | None, str]:
        """读一期（停用的也读得到）；第二项是配置不合法的英文原因。"""
        season_table = self._table("TravelPassSeason")
        row = None if season_table is None else season_table.get(pass_id)
        if row is None:
            return None, "season not found"
        if row.max_points == 0:
            return None, "max_points is 0"
        if row.ends_at_ms != 0 and row.ends_at_ms <= row.starts_at_ms:
            return None, "ends_at_ms must be greater than starts_at_ms"
        if row.premium_currency_type not in self.assets.currency_types:
            return None, "unknown premium_currency_type"
        if not 1 <= row.premium_price <= MAX_PRICE:
            return None, "premium_price not in 1..1000000000"
        if row.config_revision == 0:
            return None, "config_revision is 0"
        tiers, reason = self._resolve_tiers(pass_id, row.max_points)
        if tiers is None:
            return None, reason
        return ResolvedSeason(
            pass_id=int(row.id),
            config_revision=int(row.config_revision),
            enabled=row.enabled != 0,
            icon_key=str(row.icon_key),
            banner_asset_key=str(row.banner_asset_key),
            starts_at_ms=int(row.starts_at_ms),
            ends_at_ms=int(row.ends_at_ms),
            premium_currency_type=int(row.premium_currency_type),
            premium_price=int(row.premium_price),
            max_points=int(row.max_points),
            pve_win_points=int(row.pve_win_points),
            hard_or_pvp_win_points=int(row.hard_or_pvp_win_points),
            pvp_qualified_other_points=int(row.pvp_qualified_other_points),
            sort_order=int(row.sort_order or row.id),
            is_archived=row.is_archived != 0,
            tiers=tiers,
        ), ""

    def _resolve_tiers(self, pass_id: int, max_points: int) -> tuple[tuple[ResolvedTier, ...] | None, str]:
        tier_table, item_table = self._table("TravelPassTier"), self._table("Item")
        if tier_table is None or item_table is None:
            return None, "travel pass tables missing"
        tiers: list[ResolvedTier] = []
        for row in tier_table.rows():
            if row.pass_id != pass_id:
                continue
            if not 1 <= row.tier_index <= MAX_TIERS_PER_PASS:
                return None, "tier_index not in 1..32"
            # 存档按档位序号记领取位，已发布档位的期次和序号都不能变。id 固定为「期次 id × 100 + 序号」，两表的 id 又永不删除：
            # 想改序号只能换 id，旧 id 一消失导表即失败。
            if row.id != row.pass_id * 100 + row.tier_index:
                return None, "tier id must equal pass_id * 100 + tier_index"
            if not 1 <= row.required_points <= max_points:
                return None, "required_points out of 1..season.max_points"
            tracks = {}
            for name in ("free", "premium"):
                item_id, item_count = getattr(row, f"{name}_item_id"), getattr(row, f"{name}_item_count")
                item = item_table.get(item_id) if item_id else None
                if item_id and (item is None or not item_count or not item.max_stack_size):
                    return None, f"{name}_item_id missing or {name}_item_count is 0"
                cosmetic_key = getattr(row, f"{name}_cosmetic_key")
                if cosmetic_key and not (is_valid_cosmetic_key(cosmetic_key) and getattr(row, f"{name}_cosmetic_name")):
                    return None, f"{name}_cosmetic_key invalid or {name}_cosmetic_name empty"
                tracks[name] = TierTrack(
                    item_id=int(item_id), item_count=int(item_count) if item_id else 0,
                    item_icon_key="" if item is None else str(item.icon_key),
                    gold=int(getattr(row, f"{name}_gold")), cosmetic_key=str(cosmetic_key),
                )
            if not any(tracks.values()):
                return None, "tier has neither free nor premium reward"
            tiers.append(ResolvedTier(int(row.id), int(row.tier_index), int(row.required_points), **tracks))
        if not tiers:
            return None, "season has no tier rows"
        tiers.sort(key=lambda tier: tier.tier_index)
        for previous, tier in pairwise(tiers):
            if tier.tier_index == previous.tier_index:
                return None, "duplicate tier_index within season"
            if tier.required_points <= previous.required_points:
                return None, "required_points must strictly increase with tier_index"
        return tuple(tiers), ""

    @staticmethod
    def _shelf_item(comp, season: ResolvedSeason, now_ms: int) -> ShelfItem:
        record = _find_record(comp, season.pass_id)
        points = 0 if record is None else min(int(record.progress_points), season.max_points)
        return ShelfItem(season, record, points, is_window_open(season, now_ms))

    def _bookshelf(self, comp, now_ms: int) -> list[ShelfItem]:
        """开放的与玩家参与过的期次，按 (sort_order, id) 升序；配置不合法的期次跳过（启动校验会报）。"""
        season_table = self._table("TravelPassSeason")
        shelf = []
        for row in () if season_table is None else season_table.rows():
            season, _ = self._resolve_season(row.id)
            if season is None:
                continue
            item = self._shelf_item(comp, season, now_ms)
            if item.window_open or item.record is not None:
                shelf.append(item)
        shelf.sort(key=lambda item: (item.season.sort_order, item.season.pass_id))
        return shelf

    def validate_tables(self) -> bool:
        """启动时核对全部期次与档位；停用的期次也算，玩家身上可能已有它的进度。"""
        season_table, tier_table = self._table("TravelPassSeason"), self._table("TravelPassTier")
        if season_table is None or tier_table is None:
            logger.error("[TravelPass] TravelPassSeason or TravelPassTier table missing")
            return False
        ok = True
        season_rows = season_table.rows()
        for row in season_rows:
            season, reason = self._resolve_season(row.id)
            if season is None:
                logger.error("[TravelPass] Invalid TravelPassSeason id=%d reason=%s", row.id, reason)
                ok = False
        for row in tier_table.rows():
            if season_table.get(row.pass_id) is None:
                logger.error("[TravelPass] TravelPassTier references unknown pass_id: tier_id=%d pass_id=%d", row.id, row.pass_id)
                ok = False
        # 玩家每参加一期留一条进度，不回收；满了之后新的一期战斗积点不加也不报错，解锁典藏在扣款之前被拒。
        # 期次表一超过这个行数就会有玩家撞上，所以在启动时拦住。
        if len(season_rows) > MAX_PASS_RECORDS:
            logger.error(
                "[TravelPass] TravelPassSeason has %d rows, more than the per-player cap %d; raise MAX_PASS_RECORDS before adding seasons",
                len(season_rows), MAX_PASS_RECORDS,
            )
            ok = False
        return ok

    def apply_battle_credit(self, data, settlement, now_ms: int) -> int | None:
        """在战斗结算事务内给唯一在研期次积点（满点后自动顺延到下一本没满的）。

        返回加了几点；存档组件坏了返回 ``None``，整笔结算要延后，不能当成没有点数继续。
        """
        if not is_eligible_battle(settlement):
            return 0
        comp = data.travel_pass
        reason = validate_comp(comp)
        if reason is not None:
            logger.error("[TravelPass] battle credit deferred: PlayerTravelPassComp invalid (%s) battle_id=%d", reason, settlement.battle_id)
            return None
        item = active_shelf_item(comp, self._bookshelf(comp, now_ms))
        if item is None or not item.open_for_progress:
            return 0
        added = min(evaluate_battle_points(item.season, settlement), item.season.max_points - item.points)
        record = _find_or_create_record(comp, item.season.pass_id) if added > 0 else None
        if record is None:
            return 0
        record.progress_points = item.points + added
        comp.active_pass_id = item.season.pass_id
        _bump_revision(comp)
        return added

    def premium_gift_price_diamond(self, pass_id: int, now_ms: int) -> int:
        """把这一期典藏送给好友的价（真实灵石）；0 = 现在不能送（没有这期、停用、不在售卖期、不收真实灵石）。"""
        season, _ = self._resolve_season(pass_id)
        return 0 if season is None else self._gift_price(season, now_ms)

    @staticmethod
    def _gift_price(season: ResolvedSeason, now_ms: int) -> int:
        giftable = season.premium_currency_type == CURRENCY_DIAMOND and is_window_open(season, now_ms)
        return season.premium_price if giftable else 0

    def _fill_snapshot(self, data, season: ResolvedSeason, now_ms: int, out) -> None:
        comp = data.travel_pass
        item = self._shelf_item(comp, season, now_ms)
        record = item.record
        free_mask, premium_mask = (0, 0) if record is None else (record.free_claimed_mask, record.premium_claimed_mask)

        out.available = True
        out.server_now_ms = now_ms
        out.pass_revision = comp.pass_revision
        out.pass_id = season.pass_id
        out.config_revision = season.config_revision
        out.icon_key = season.icon_key
        out.banner_asset_key = season.banner_asset_key
        out.starts_at_ms = season.starts_at_ms
        out.ends_at_ms = season.ends_at_ms
        out.max_points = season.max_points
        out.pve_win_points = season.pve_win_points
        out.hard_or_pvp_win_points = season.hard_or_pvp_win_points
        out.pvp_qualified_other_points = season.pvp_qualified_other_points
        out.premium_currency_type = season.premium_currency_type
        out.premium_price = season.premium_price
        out.premium_gift_price_diamond = self._gift_price(season, now_ms)
        out.diamond_balance = balance(data, CURRENCY_DIAMOND)
        out.bind_diamond_balance = balance(data, CURRENCY_BIND_DIAMOND)
        out.open_for_progress = item.open_for_progress
        out.open_for_unlock = item.window_open and not item.unlocked
        out.progress_points = item.points
        out.premium_unlocked = item.unlocked
        out.premium_unlocked_at_ms = 0 if record is None else record.premium_unlocked_at_ms

        for tier in season.tiers:
            reached = item.points >= tier.required_points
            free_claimed = has_claimed_tier(free_mask, tier.tier_index)
            premium_claimed = has_claimed_tier(premium_mask, tier.tier_index)
            free_can_claim = bool(tier.free) and reached and not free_claimed
            premium_reached = bool(tier.premium) and reached and not premium_claimed
            out.claimable_free_count += free_can_claim
            out.claimable_premium_count += premium_reached and item.unlocked
            out.retroactive_premium_count += premium_reached and not item.unlocked
            out.tiers.add(
                tier_id=tier.tier_id,
                tier_index=tier.tier_index,
                required_points=tier.required_points,
                reached=reached,
                free_item_id=tier.free.item_id,
                free_item_count=tier.free.item_count,
                free_item_icon_key=tier.free.item_icon_key,
                free_gold=tier.free.gold,
                free_cosmetic_key=tier.free.cosmetic_key,
                free_claimed=free_claimed,
                free_can_claim=free_can_claim,
                premium_item_id=tier.premium.item_id,
                premium_item_count=tier.premium.item_count,
                premium_item_icon_key=tier.premium.item_icon_key,
                premium_gold=tier.premium.gold,
                premium_cosmetic_key=tier.premium.cosmetic_key,
                premium_claimed=premium_claimed,
                premium_can_claim=premium_reached and item.unlocked,
            )

        cosmetics = set(comp.bonus_cosmetic_keys)
        for owned in comp.seasons:
            cosmetics.update(owned.unlocked_cosmetic_keys)
        out.unlocked_cosmetic_keys.extend(sorted(cosmetics, key=lambda key: key.encode("utf-8")))
        out.equipped_frame_key = comp.equipped_frame_key
        out.equipped_title_key = comp.equipped_title_key

        shelf = self._bookshelf(comp, now_ms)
        active = active_shelf_item(comp, shelf)
        out.active_pass_id = 0 if active is None else active.season.pass_id
        for book in shelf:
            out.bookshelf.add(
                pass_id=book.season.pass_id,
                icon_key=book.season.icon_key,
                banner_asset_key=book.season.banner_asset_key,
                sort_order=book.season.sort_order,
                is_archived=book.season.is_archived,
                is_active=book is active,
                progress_points=book.points,
                max_points=book.season.max_points,
                premium_unlocked=book.unlocked,
                claimable_count=len(book.claimable()),
                open_for_progress=book.open_for_progress,
                open_for_unlock=book.window_open and not book.unlocked,
            )

    def _state(self, data, requested_pass_id: int, now_ms: int, out) -> int:
        """填一期的快照：指定了期次就按它，没指定取唯一在研期次。存档组件坏了返回提示码，快照里只有服务器时间。"""
        out.server_now_ms = now_ms
        comp = data.travel_pass
        reason = validate_comp(comp)
        if reason is not None:
            logger.error("[TravelPass] PlayerTravelPassComp invalid: %s", reason)
            return TRAVEL_PASS_UNAVAILABLE
        if requested_pass_id:
            season, _ = self._resolve_season(requested_pass_id)
        else:
            active = active_shelf_item(comp, self._bookshelf(comp, now_ms))
            season = None if active is None else active.season
        if season is not None:
            self._fill_snapshot(data, season, now_ms, out)
            return 0
        out.unavailable_reason = encode(_TEXT_UNAVAILABLE)
        out.pass_revision = comp.pass_revision
        out.diamond_balance = balance(data, CURRENCY_DIAMOND)
        out.bind_diamond_balance = balance(data, CURRENCY_BIND_DIAMOND)
        out.equipped_frame_key = comp.equipped_frame_key
        out.equipped_title_key = comp.equipped_title_key
        return 0

    def append_activity_catalog_entries(self, player, data, now_ms: int, response) -> None:
        """向 GetActivityListResponse 聚合游历手记与两张低打扰种草卡片（严禁假红点）。"""
        snap = self.protocol.message("TravelPassSnapshot")
        if not self._state(data, 0, now_ms, snap) and snap.available:
            claimable = (
                sum(book.claimable_count for book in snap.bookshelf)
                or snap.claimable_free_count + snap.claimable_premium_count
            )
            if claimable:
                description = encode(_TEXT_CATALOG_CLAIMABLE, claimable)
            elif snap.premium_unlocked:
                description = encode(_TEXT_CATALOG_PREMIUM)
            else:
                description = encode(_TEXT_CATALOG_FREE, snap.premium_price)
            entry = response.activities.add(
                activity_id=ACTIVITY_ID_TRAVEL_PASS,
                name=encode_table("TravelPassSeason", snap.pass_id, "name"),
                description=description,
                icon_key=snap.icon_key,
                status=2,  # 开放中
                starts_at_ms=snap.starts_at_ms,
                ends_at_ms=snap.ends_at_ms,
                can_participate=True,
                definition_key=f"activity.travel_pass.{snap.pass_id}",
                configuration_revision=snap.config_revision,
                category=3,  # 福利活动
                reward_types=[3],  # 道具
                entry_kind=ENTRY_KIND_TRAVEL_PASS,
                completion_count_known=True,
                completed_count=snap.progress_points,
                completion_limit=snap.max_points,
                completion_period=encode(_TEXT_PERIOD_CUMULATIVE),
                # 仅当有免费或已解锁典藏可立即领取时亮红点；绝不为未购典藏刷焦虑红点。
                has_claimable_reward=claimable > 0,
            )
            # 预览 2 件代表奖励：免费定星保底符 (3405) + 典藏角色形象卡 (3402)。
            item_table = self._table("Item")
            for item_id, count in ((3405, 1), (3402, 2)):
                item_row = None if item_table is None else item_table.get(item_id)
                if item_row is not None:
                    entry.rewards.add(
                        item_config_id=item_id, count=count, icon_key=item_row.icon_key,
                        binding_description=encode(_TEXT_BINDING_SELF_ONLY),
                    )

        # 免费体验种草卡：留灯风物 · 免费试穿（零红点）。
        appearance = getattr(self.scene, "appearance", None)
        if appearance is not None:
            info = self.protocol.message("PlayerAppearanceInfo")
            appearance.fill_info(data, now_ms // 1000, info)
            owned = sum(row.owned for row in info.appearances)
            trials = sum(not row.owned and not row.trial_used for row in info.appearances)
            if info.appearances:
                response.activities.add(
                    activity_id=ACTIVITY_ID_APPEARANCE_SHOWCASE,
                    name=encode(_TEXT_SHOWCASE_APPEARANCE_NAME),
                    description=(
                        encode(_TEXT_SHOWCASE_APPEARANCE_TRIAL, trials) if trials
                        else encode(_TEXT_SHOWCASE_APPEARANCE_OWNED)
                    ),
                    icon_key="UI/Ugui/TravelPassV1/showcase_appearance_icon",
                    status=2,
                    can_participate=True,
                    definition_key="activity.showcase.appearance.v1",
                    configuration_revision=1,
                    category=3,
                    reward_types=[3],
                    entry_kind=ENTRY_KIND_APPEARANCE_SHOWCASE,
                    completion_count_known=True,
                    completed_count=owned,
                    completion_limit=len(info.appearances),
                    completion_period=encode(_TEXT_SHOWCASE_APPEARANCE_PERIOD),
                )

        # 官方直购导览卡：灵石百宝阁 · 轻便利（货架上有可售商品才显示，零红点）；进度是 1 号限购组（新手）的用量。
        spirit_shop = getattr(self.scene, "spirit_shop", None)
        if spirit_shop is not None:
            shop = self.protocol.message("SpiritShopInfo")
            if not spirit_shop.fill_info(data, now_ms, shop) and shop.goods:
                starter = next((group for group in shop.limit_groups if group.group_id == 1), None)
                limit = 0 if starter is None else starter.max_weight
                response.activities.add(
                    activity_id=ACTIVITY_ID_SPIRIT_SHOP_SHOWCASE,
                    name=encode(_TEXT_SHOWCASE_SPIRIT_SHOP_NAME),
                    description=encode(_TEXT_SHOWCASE_SPIRIT_SHOP_DESC),
                    icon_key="UI/Ugui/TravelPassV1/showcase_spirit_shop_icon",
                    status=2,
                    can_participate=True,
                    definition_key="activity.showcase.spirit_shop.v1",
                    configuration_revision=1,
                    category=3,
                    reward_types=[3],
                    entry_kind=ENTRY_KIND_SPIRIT_SHOP_SHOWCASE,
                    completion_count_known=limit > 0,
                    completed_count=0 if starter is None else min(starter.used_weight, limit),
                    completion_limit=limit,
                    completion_period=encode(_TEXT_SHOWCASE_SPIRIT_SHOP_PERIOD),
                )

    def _reject(self, route, tip_id: int):
        resp = self.protocol.message(route.response_type)
        resp.error_message.id = tip_id
        return resp

    def _fill_bag(self, data, player, resp) -> None:
        bag_resp = _bag(self.scene, self.tables, player, 0)
        if not bag_resp.error_message.id and bag_resp.HasField("bag"):
            resp.bag.CopyFrom(bag_resp.bag)
            self.assets.enrich_bag_enhance_preview(data, 0, resp.bag)

    def get_state(self, _world, player, route, request):
        """526 查询游历手记双轨进度、档位领取状态、双余额与纪念外观佩戴状态。"""
        data = self.scene.rows.assemble(player.snapshot)
        resp = self.protocol.message(route.response_type)
        error = self._state(data, request.pass_id, int(self.now_ms()), resp.snapshot)
        if error:
            resp.error_message.id = error
        return resp

    async def unlock_premium(self, _world, player, route, request):
        """527 解锁典藏轨（幂等 + 报价防呆 + 永不过期）。"""
        now_val = int(self.now_ms())
        req_id, pass_id = int(request.client_request_id), int(request.pass_id)
        if carries_unknown(request) or not req_id or not pass_id:
            return self._reject(route, INVALID)

        data = self.scene.rows.assemble(player.snapshot)
        error, fingerprint, prior = client_request.check(
            data.client_request_ledger, request, CLIENT_REQUEST_KIND_UNLOCK_TRAVEL_PASS,
        )
        if error:
            return self._reject(route, error)
        if prior is not None:
            resp = self.protocol.message(route.response_type, replayed=True)
            self._state(data, pass_id, now_val, resp.snapshot)
            return resp

        if not self.scene.mutable(player):
            return self._reject(route, TRAVEL_PASS_FROZEN)
        if self.assets._player_in_battle(player):
            return self._reject(route, TRAVEL_PASS_IN_BATTLE)

        season, _ = self._resolve_season(pass_id)
        if season is None or not is_window_open(season, now_val):
            return self._reject(route, TRAVEL_PASS_NOT_OPEN)
        if (
            request.expected_currency_type != season.premium_currency_type
            or request.expected_price != season.premium_price
            or request.expected_config_revision != season.config_revision
        ):
            return self._reject(route, TRAVEL_PASS_PRICE_CHANGED)
        if validate_comp(data.travel_pass) is not None:
            return self._reject(route, TRAVEL_PASS_UNAVAILABLE)
        if self._shelf_item(data.travel_pass, season, now_val).unlocked:
            return self._reject(route, TRAVEL_PASS_ALREADY_UNLOCKED)
        # 只看配表的那一种货币，绝不拿绑定灵石混扣。
        if balance(data, season.premium_currency_type) < season.premium_price:
            return self._reject(route, TRAVEL_PASS_CURRENCY_NOT_ENOUGH)

        staged = clone(data)
        record = _find_or_create_record(staged.travel_pass, pass_id)
        if record is None or staged.travel_pass.pass_revision == UINT64_MAX:
            return self._reject(route, TRAVEL_PASS_UNAVAILABLE)
        record.premium_unlocked = True
        record.premium_unlocked_at_ms = now_val
        _bump_revision(staged.travel_pass)
        deduct_err = self.assets.deduct_currency(staged, season.premium_currency_type, season.premium_price)
        if deduct_err:
            return self._reject(
                route, TRAVEL_PASS_CURRENCY_NOT_ENOUGH if deduct_err == INSUFFICIENT else TRAVEL_PASS_UNAVAILABLE,
            )

        client_request.remember(
            staged.client_request_ledger, req_id, CLIENT_REQUEST_KIND_UNLOCK_TRAVEL_PASS, fingerprint,
        )
        saved = await self.assets._save(
            player,
            staged,
            self.unlock_tx,
            correlation=req_id,
            item_extra={"source": "travel_pass_unlock", "pass_id": pass_id, "price": season.premium_price},
        )
        if not saved:
            return self._reject(route, UNAVAILABLE)

        logger.info(
            "[TravelPass] metric=travel_pass_premium_unlocked player_id=%d pass_id=%d price=%d client_request_id=%d",
            player.player_id, pass_id, season.premium_price, req_id,
        )
        resp = self.protocol.message(route.response_type)
        self._fill_snapshot(staged, season, now_val, resp.snapshot)
        return resp

    async def _grant_bound_items_exact(self, data, counts: dict[int, int], *, gains: list[AssetGain]) -> int:
        """把聚合后的奖励按绑定堆放进候选背包，放不下整批不发；获取封禁由调用方先判。"""
        if not counts:
            return 0
        item_table = self._table("Item")
        if item_table is None:
            return TRAVEL_PASS_UNAVAILABLE

        bag = clone(data.bag_component)
        entries = self.assets.entries(bag, 0)
        capacity = bag_capacity(bag, 0)
        if not self.assets._usable(entries, capacity):
            return TRAVEL_PASS_UNAVAILABLE
        occupied = {entry.pos for entry, _ in entries}
        free_slots = iter(slot for slot in range(capacity) if slot not in occupied)
        plan: list[tuple[int, int, int]] = []

        for item_id, total_qty in sorted(counts.items()):
            row = item_table.get(item_id)
            if row is None or int(row.max_stack_size) <= 0:
                return TRAVEL_PASS_UNAVAILABLE
            max_stack = int(row.max_stack_size)
            remaining = total_qty
            if max_stack > 1:
                for entry, item in sorted(entries, key=lambda pair: (pair[1].acquire_seq, pair[1].item_id)):
                    if int(item.config_id) != item_id or not bool(item.bound) or not self.assets._mergeable(item, max_stack):
                        continue
                    added = min(remaining, max_stack - int(item.size))
                    if added:
                        item.size += added
                        remaining -= added
                        self.assets.write_entry(entry, item)
                        if remaining == 0:
                            break
            while remaining > 0:
                slot = next(free_slots, None)
                if slot is None:
                    return TRAVEL_PASS_BAG_FULL
                if len(plan) >= MAX_NEW_STACKS:
                    return TRAVEL_PASS_UNAVAILABLE
                stack = min(remaining, max_stack)
                plan.append((slot, item_id, stack))
                remaining -= stack

        if plan and self.assets.allocate_item_id is None:
            return TRAVEL_PASS_UNAVAILABLE

        ids = self.assets.all_ids(bag)
        watermark = max((int(item.acquire_seq) for _, item in entries), default=0)
        for slot, config_id, stack in plan:
            try:
                guid = await self.assets.allocate_item_id()
            except (OSError, RuntimeError, ValueError):
                return TRAVEL_PASS_UNAVAILABLE
            if type(guid) is not int or not 1 <= guid <= UINT64_MAX or guid in ids or watermark >= UINT64_MAX:
                return TRAVEL_PASS_UNAVAILABLE
            ids.add(guid)
            watermark += 1
            item = self.protocol.message(
                "ItemComp",
                item_id=guid,
                config_id=config_id,
                size=stack,
                bound=True,  # 游历手记全部物品强制永久绑定仅自用
                acquire_seq=watermark,
            )
            self.assets._initialize_equipment(item)
            self.assets.write_entry(bag.items.add(pos=slot, bag_type=0), item)

        self.assets._order(bag.items)
        data.bag_component.CopyFrom(bag)
        gains.extend(AssetGain("item", item_id, qty) for item_id, qty in sorted(counts.items()))
        return 0

    async def claim_reward(self, _world, player, route, request):
        """528 领取单档或一键领取全部可领奖励（全绑定道具 + 银两 + 纪念外显原子提交；档期结束后仍可补领）。"""
        now_val = int(self.now_ms())
        req_id, pass_id = int(request.client_request_id), int(request.pass_id)
        if carries_unknown(request) or not req_id or not pass_id:
            return self._reject(route, INVALID)

        data = self.scene.rows.assemble(player.snapshot)
        error, fingerprint, prior = client_request.check(
            data.client_request_ledger, request, CLIENT_REQUEST_KIND_CLAIM_TRAVEL_PASS,
        )
        if error:
            return self._reject(route, error)
        if prior is not None:
            resp = self.protocol.message(
                route.response_type, replayed=True, claimed_count=int(prior.travel_pass_claimed_count),
            )
            self._state(data, pass_id, now_val, resp.snapshot)
            self._fill_bag(data, player, resp)
            return resp

        if not self.scene.mutable(player):
            return self._reject(route, TRAVEL_PASS_FROZEN)
        if self.assets._player_in_battle(player):
            return self._reject(route, TRAVEL_PASS_IN_BATTLE)

        season, _ = self._resolve_season(pass_id)
        if season is None:
            return self._reject(route, TRAVEL_PASS_NOT_OPEN)
        if validate_comp(data.travel_pass) is not None:
            return self._reject(route, TRAVEL_PASS_UNAVAILABLE)

        item = self._shelf_item(data.travel_pass, season, now_val)
        targets = item.claimable()
        if request.tier_index:
            tier = next((tier for tier in season.tiers if tier.tier_index == request.tier_index), None)
            if tier is None:
                return self._reject(route, INVALID)
            if item.points < tier.required_points:
                return self._reject(route, TRAVEL_PASS_NOT_REACHED)
            if request.premium_track and not item.unlocked:
                return self._reject(route, TRAVEL_PASS_PREMIUM_REQUIRED)
            targets = [target for target in targets if target == (tier, request.premium_track)]
        if not targets:
            return self._reject(route, TRAVEL_PASS_NOTHING_TO_CLAIM)

        counts: dict[int, int] = {}
        total_gold = 0
        cosmetic_keys: list[str] = []
        for tier, is_premium in targets:
            track = tier.premium if is_premium else tier.free
            if track.item_id:
                if self.assets.item_gain_blocked(data, track.item_id):
                    return self._reject(route, TRAVEL_PASS_ITEM_BLOCKED)
                counts[track.item_id] = counts.get(track.item_id, 0) + track.item_count
            total_gold += track.gold
            if track.cosmetic_key:
                cosmetic_keys.append(track.cosmetic_key)
        if any(count > _MAX_UINT32 for count in counts.values()) or (
            total_gold and self.assets.credit_overflows(data, CURRENCY_GOLD, total_gold)
        ):
            return self._reject(route, TRAVEL_PASS_UNAVAILABLE)

        staged = clone(data)
        record = _find_or_create_record(staged.travel_pass, pass_id)
        if record is None or staged.travel_pass.pass_revision == UINT64_MAX:
            return self._reject(route, TRAVEL_PASS_UNAVAILABLE)
        for tier, is_premium in targets:
            bit = 1 << (tier.tier_index - 1)
            if is_premium:
                record.premium_claimed_mask |= bit
            else:
                record.free_claimed_mask |= bit
        record.unlocked_cosmetic_keys.extend(
            key for key in dict.fromkeys(cosmetic_keys) if key not in record.unlocked_cosmetic_keys
        )
        _bump_revision(staged.travel_pass)
        if validate_comp(staged.travel_pass) is not None:
            return self._reject(route, TRAVEL_PASS_UNAVAILABLE)

        gains: list[AssetGain] = []
        grant_err = await self._grant_bound_items_exact(staged, counts, gains=gains)
        if grant_err:
            return self._reject(route, grant_err)
        # 发号 await 后复核可写闸与战斗闸，防止挂起期间切态。
        if not self.scene.mutable(player):
            return self._reject(route, TRAVEL_PASS_FROZEN)
        if self.assets._player_in_battle(player):
            return self._reject(route, TRAVEL_PASS_IN_BATTLE)
        if total_gold:
            gold_err = self.assets.add_currency(staged, CURRENCY_GOLD, total_gold, gains=gains)
            if gold_err:
                return self._reject(route, TRAVEL_PASS_ITEM_BLOCKED if gold_err == BLOCKED else TRAVEL_PASS_UNAVAILABLE)

        claimed_count = len(targets)
        client_request.remember(
            staged.client_request_ledger,
            req_id,
            CLIENT_REQUEST_KIND_CLAIM_TRAVEL_PASS,
            fingerprint,
            travel_pass_claimed_count=claimed_count,
        )
        saved = await self.assets._save(
            player,
            staged,
            self.reward_tx,
            correlation=req_id,
            gains=gains,
            item_extra={
                "source": "travel_pass", "pass_id": pass_id, "claimed_tracks": claimed_count, "gold": total_gold,
            },
        )
        if not saved:
            return self._reject(route, UNAVAILABLE)

        logger.info(
            "[TravelPass] metric=travel_pass_reward_claimed player_id=%d pass_id=%d claimed_tracks=%d gold=%d client_request_id=%d",
            player.player_id, pass_id, claimed_count, total_gold, req_id,
        )
        resp = self.protocol.message(route.response_type, claimed_count=claimed_count)
        self._fill_snapshot(staged, season, now_val, resp.snapshot)
        self._fill_bag(staged, player, resp)
        return resp

    async def equip_cosmetic(self, _world, player, route, request):
        """529 零消耗佩戴/卸下已解锁的游历纪念头像框或称谓（零战力纯外显，战斗中也可以换）。"""
        now_val = int(self.now_ms())
        slot, key = request.cosmetic_slot, str(request.cosmetic_key)
        if carries_unknown(request) or slot not in (COSMETIC_SLOT_FRAME, COSMETIC_SLOT_TITLE):
            return self._reject(route, INVALID)
        if not self.scene.mutable(player):
            return self._reject(route, TRAVEL_PASS_FROZEN)
        data = self.scene.rows.assemble(player.snapshot)
        if validate_comp(data.travel_pass) is not None:
            return self._reject(route, TRAVEL_PASS_UNAVAILABLE)
        if key and (not is_valid_cosmetic_key(key) or cosmetic_slot_of(key) != slot):
            return self._reject(route, INVALID)
        if key and not has_cosmetic(data.travel_pass, key):
            return self._reject(route, TRAVEL_PASS_COSMETIC_NOT_OWNED)

        staged = clone(data)
        if slot == COSMETIC_SLOT_FRAME:
            staged.travel_pass.equipped_frame_key = key
        else:
            staged.travel_pass.equipped_title_key = key
        _bump_revision(staged.travel_pass)
        if not await self.assets._save(player, staged, 0):
            return self._reject(route, UNAVAILABLE)

        resp = self.protocol.message(route.response_type)
        self._state(staged, 0, now_val, resp.snapshot)
        return resp

    async def select_active_pass(self, _world, player, route, request):
        """591 切换永不绝版书架的当前在研手记（仅 1 册累计游历点，零消耗随时切换，战斗中也可以换）。"""
        now_val = int(self.now_ms())
        pass_id = int(request.pass_id)
        if carries_unknown(request) or not pass_id:
            return self._reject(route, INVALID)
        if not self.scene.mutable(player):
            return self._reject(route, TRAVEL_PASS_FROZEN)
        data = self.scene.rows.assemble(player.snapshot)
        if validate_comp(data.travel_pass) is not None:
            return self._reject(route, TRAVEL_PASS_UNAVAILABLE)
        season, _ = self._resolve_season(pass_id)
        item = None if season is None else self._shelf_item(data.travel_pass, season, now_val)
        if item is None or not (item.window_open or item.unlocked):
            return self._reject(route, TRAVEL_PASS_NOT_OPEN)

        staged = clone(data)
        if staged.travel_pass.active_pass_id != pass_id:
            staged.travel_pass.active_pass_id = pass_id
            _bump_revision(staged.travel_pass)
            if not await self.assets._save(player, staged, 0):
                return self._reject(route, UNAVAILABLE)
            logger.info(
                "[TravelPass] metric=travel_pass_active_selected player_id=%d active_pass_id=%d",
                player.player_id, pass_id,
            )

        resp = self.protocol.message(route.response_type)
        self._fill_snapshot(staged, season, now_val, resp.snapshot)
        return resp

    def grant_premium_from_gift(self, data, pass_id: int, now_ms: int) -> tuple[int, bool]:
        """受赠好友游历手记：返回 (err_tip, already_owned)。"""
        if not pass_id:
            return INVALID, False
        comp = data.travel_pass
        if validate_comp(comp) is not None:
            return TRAVEL_PASS_UNAVAILABLE, False
        season, _ = self._resolve_season(pass_id)
        if season is None or not season.enabled:
            return TRAVEL_PASS_NOT_OPEN, False
        record = _find_or_create_record(comp, pass_id)
        if record is None:
            return TRAVEL_PASS_UNAVAILABLE, False
        if record.premium_unlocked:
            return 0, True
        record.premium_unlocked = True
        record.premium_unlocked_at_ms = int(now_ms)
        _bump_revision(comp)
        return 0, False

    @staticmethod
    def revoke_premium_from_chargeback(data, pass_id: int) -> bool:
        """黑卡拒付撤销好友赠送的游历手记典藏轨（M-4）。"""
        if not pass_id:
            return False
        record = _find_record(data.travel_pass, pass_id)
        if record is not None and record.premium_unlocked:
            record.premium_unlocked = False
            record.premium_unlocked_at_ms = 0
            _bump_revision(data.travel_pass)
        return True
