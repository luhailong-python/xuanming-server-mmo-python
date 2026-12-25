"""瑞兽迎春限时活动系统：详情投影、携宠单人挑战准入、胜场进度与永久专属神兽领奖。"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import grpc
from google.protobuf.message import DecodeError

from ..data import StoreRejected, StoreUnavailable
from ..data.asset_inventory import INVALID, clone
from ..grpc_runtime import GrpcUnavailable, sign_service_call
from ..localization import encode, encode_table
from .scene_mission import effective_level, now_ms
from .scene_stats import pet_level, pet_stats

logger = logging.getLogger(__name__)

_SERVICE = "SceneActivityClientPlayer"
_MAX_UINT64 = (1 << 64) - 1
_UINT32_MAX = (1 << 32) - 1
_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")

DAY_MS = 86_400_000
REQUIRED_OPEN_DURATION_MS = 14 * DAY_MS
DEFAULT_SHOWCASE_DAYS = 7
REQUIRED_MIN_LEVEL = 1
REQUIRED_MAX_LEVEL = 120
FESTIVAL_BEAST_BOSS_TRIAL_KIND = 7
_START_ACTIVITY = "/match.MatchInternal/StartActivityBattle"
_LAUNCH_RPC_DEADLINE_MS = 4_000
QUOTA_STAGE1_LIFETIME = 1
QUOTA_STAGE2_WEEKLY = 2
QUOTA_DAILY_LEGACY = 3
_PET_OWNER_LEVEL_NOT_ENOUGH = 26003

# 阶段枚举（与 proto/scene/player_activity.proto FestivalBeastPhase 对齐）。
PHASE_UNSPECIFIED = 0
PHASE_UNSCHEDULED = 1
PHASE_UPCOMING = 2
PHASE_OPEN = 3
PHASE_CLAIM_SHOWCASE = 4
PHASE_HISTORY = 5

# 阻断码枚举（FestivalBeastActionBlockCode）。
BLOCK_NONE = 0
BLOCK_NOT_OPEN = 1
BLOCK_CONFIG_INVALID = 2
BLOCK_FROZEN = 3
BLOCK_IN_BATTLE = 4
BLOCK_PET_REQUIRED = 5
BLOCK_PET_DEAD = 6
BLOCK_LAUNCH_IN_FLIGHT = 7
BLOCK_NOT_ELIGIBLE = 8
BLOCK_ALREADY_CLAIMED = 9
BLOCK_CLAIM_CONFIRMING = 10
BLOCK_EXCLUSIVE_SLOT_OCCUPIED = 11
BLOCK_SERVICE_UNAVAILABLE = 12

# 开局状态枚举（FestivalBeastLaunchState）。
LAUNCH_UNSPECIFIED = 0
LAUNCH_LAUNCHING = 1
LAUNCH_ADMITTED = 2
LAUNCH_REJECTED = 3
LAUNCH_UNKNOWN = 4

# 领奖结果枚举（FestivalBeastClaimOutcome）。
CLAIM_UNSPECIFIED = 0
CLAIM_APPLIED = 1
CLAIM_ALREADY_CLAIMED = 2
CLAIM_REJECTED = 3
CLAIM_UNKNOWN = 4

# 业务错误码（与 C++ festival_beast_error_tip.pb.h 严格对齐）。
FESTIVAL_BEAST_NOT_OPEN = 36000
FESTIVAL_BEAST_CONFIG_INVALID = 36001
FESTIVAL_BEAST_CONFIG_REVISION_MISMATCH = 36002
FESTIVAL_BEAST_PET_REQUIRED = 36003
FESTIVAL_BEAST_PET_DEAD = 36004
FESTIVAL_BEAST_PET_CHANGED = 36005
FESTIVAL_BEAST_LAUNCH_IN_FLIGHT = 36006
FESTIVAL_BEAST_IN_BATTLE = 36007
FESTIVAL_BEAST_FROZEN = 36008
FESTIVAL_BEAST_NOT_ELIGIBLE = 36009
FESTIVAL_BEAST_ALREADY_CLAIMED = 36010
FESTIVAL_BEAST_EXCLUSIVE_SLOT_OCCUPIED = 36011
FESTIVAL_BEAST_REQUEST_CONFLICT = 36012
FESTIVAL_BEAST_SERVICE_UNAVAILABLE = 36013

# 发给客户端的多语言文本号（ServerText.xlsx），注释是中文原文。
_TEXT_NOT_OPEN = 202150  # 瑞兽迎春活动当前未开放挑战
_TEXT_IN_BATTLE = 202151  # 当前已在战斗中，请在结算后重试
_TEXT_LAUNCH_IN_FLIGHT = 202152  # 当前存在未完成的匹配或备战请求，请稍后再试
_TEXT_CONFIG_INVALID_RETRY = 202153  # 挑战参数校验未通过，请刷新活动界面后重试
_TEXT_SERVICE_BUSY = 202154  # 活动开局服务繁忙，请稍后重试
_TEXT_CATALOG_DESC = 202155  # 单人携出战宝宝挑战{0}，累计获胜{1}次免费领取专属神兽
_TEXT_PERIOD_SEASON = 202156  # 本期累计
_TEXT_UNSCHEDULED = 202157  # 瑞兽迎春活动当前未排期
_TEXT_NAME = 202158  # 瑞兽迎春
_TEXT_CLAIM_STATE_BLOCKED = 202159  # 当前角色状态暂时不能领取，请稍后重试
_TEXT_CLAIM_IN_BATTLE = 202160  # 战斗中暂不能领取神兽，请在结算后重试
_TEXT_CLAIM_ALREADY_OWNED = 202161  # 已拥有该专属神兽，无需重复领取
_TEXT_CLAIM_CONFIG_INCOMPLETE = 202162  # 神兽配置或资源引用不完整，暂不可发放
_TEXT_CLAIM_NOT_ELIGIBLE = 202163  # 尚未满足领取条件
_TEXT_START_CONFIG_INCOMPLETE = 202164  # 瑞兽迎春活动配置不完整，暂未开放
_TEXT_UPCOMING = 202165  # 活动尚未开始，请等待开放时间
_TEXT_ENDED = 202166  # 本期活动挑战已结束
_TEXT_START_STATE_BLOCKED = 202167  # 当前角色状态暂时不能发起挑战，请稍后重试
_TEXT_START_IN_BATTLE = 202168  # 当前正在战斗中，请在结算完成后再试
_TEXT_START_ENTERING = 202169  # 正在进入瑞兽迎春战斗或结果确认中，请稍候
_TEXT_PET_DEAD = 202170  # 当前出战宝宝已倒地，请先恢复气血或更换出战宝宝
_TEXT_PET_REQUIRED = 202171  # 请先出战一只合法存活宝宝后再挑战
_TEXT_CLAIMED_LIFETIME = 202172  # 已领取该专属神兽，同一角色终身限领一只
_TEXT_PROGRESS_NEEDED = 202174  # 本期累计获胜 {0} 次后可免费领取{1}（当前 {2}/{0}）
_TEXT_FORMAL_CONFIG_INCOMPLETE = 202175  # 正式神兽配置或资源引用不完整，暂不可发放
_TEXT_CLAIM_IN_BATTLE_SETTLE = 202176  # 战斗中暂不能领取神兽，请在结算完成后重试
_TEXT_LAUNCH_UNAVAILABLE = 202177  # 活动开局服务暂不可用，请稍后重试
_TEXT_PET_CHANGED_CANCELLED = 202178  # 出战宝宝状态已变化，本次开局已取消

# match.ActivityBattleReject → (提示码, 文本号)；其余拒绝一律按「服务繁忙」。
_MATCH_REJECTS = {
    1: (FESTIVAL_BEAST_CONFIG_INVALID, _TEXT_CONFIG_INVALID_RETRY),  # INVALID_ARGUMENT
    3: (FESTIVAL_BEAST_IN_BATTLE, _TEXT_IN_BATTLE),  # MEMBER_IN_BATTLE
    4: (FESTIVAL_BEAST_LAUNCH_IN_FLIGHT, _TEXT_LAUNCH_IN_FLIGHT),  # MEMBER_NOT_READY
    6: (FESTIVAL_BEAST_NOT_OPEN, _TEXT_NOT_OPEN),  # OUTSIDE_WINDOW
}


@dataclass(frozen=True, slots=True)
class FestivalBeastActivitySpec:
    id: int = 202601
    config_revision: int = 1
    enabled: bool = False
    activity_name: str = "瑞兽迎春"
    boss_name: str = "春禧兽"
    banner_asset_key: str = "activity_festival_beast_banner"
    icon_key: str = "pet_chunxishou_icon"
    effective_start_at_ms: int = 0
    effective_end_at_ms: int = 0
    claim_showcase_days: int = DEFAULT_SHOWCASE_DAYS
    required_wins: int = 3
    reward_identity: str = "festival_beast_chunxishou_v1"
    reward_definition_version: int = 1
    reward_pet_table_id: int = 101
    battle_config_id: int = 111
    round_limit: int = 12
    cycle_rounds: int = 3
    first_heavy_round: int = 3
    telegraph_lead_rounds: int = 1
    heavy_damage_percent: int = 180


@dataclass(frozen=True, slots=True)
class FestivalBeastTierSpec:
    id: int
    min_level: int
    max_level: int
    boss_health: int
    boss_physical_attack: int
    boss_defense: int
    boss_resistance: int
    boss_speed: int


DEFAULT_FESTIVAL_BEAST_TIERS: tuple[FestivalBeastTierSpec, ...] = (
    FestivalBeastTierSpec(1, 1, 9, 2000, 140, 200, 5, 320),
    FestivalBeastTierSpec(2, 10, 19, 14000, 620, 700, 10, 520),
    FestivalBeastTierSpec(3, 20, 34, 26000, 1100, 1300, 12, 760),
    FestivalBeastTierSpec(4, 35, 49, 42000, 1750, 2200, 14, 1060),
    FestivalBeastTierSpec(5, 50, 64, 58000, 2400, 3200, 15, 1360),
    FestivalBeastTierSpec(6, 65, 79, 74000, 3050, 4200, 16, 1660),
    FestivalBeastTierSpec(7, 80, 99, 90000, 3750, 5200, 18, 1960),
    FestivalBeastTierSpec(8, 100, 120, 112000, 4700, 6600, 20, 2360),
)


def parse_uuid128(text: str) -> tuple[int, int] | None:
    """解析标准 36 字符 UUID 并拒绝全 0，返回 (high, low) 或 None。"""
    if not text or not _UUID_RE.match(text):
        return None
    hex_digits = text.replace("-", "")
    high = int(hex_digits[:16], 16)
    low = int(hex_digits[16:], 16)
    if high == 0 and low == 0:
        return None
    return high, low


def claim_showcase_end_at_ms(effective_end_ms: int, showcase_days: int) -> int:
    if effective_end_ms == 0:
        return 0
    days = showcase_days if showcase_days > 0 else DEFAULT_SHOWCASE_DAYS
    return effective_end_ms + days * DAY_MS


def resolve_phase(
    enabled: bool, start_ms: int, end_ms: int, showcase_days: int, now_ms_val: int,
) -> int:
    """按服务端 UTC 毫秒裁定瑞兽迎春活动阶段。"""
    if not enabled or start_ms == 0 or end_ms <= start_ms:
        return PHASE_UNSCHEDULED
    if now_ms_val < start_ms:
        return PHASE_UPCOMING
    if now_ms_val < end_ms:
        return PHASE_OPEN
    if now_ms_val < claim_showcase_end_at_ms(end_ms, showcase_days):
        return PHASE_CLAIM_SHOWCASE
    return PHASE_HISTORY


def find_tier_for_level(
    tiers: tuple[FestivalBeastTierSpec, ...], owner_level: int,
) -> FestivalBeastTierSpec | None:
    clamped = max(REQUIRED_MIN_LEVEL, int(owner_level))
    for tier in tiers:
        if tier.min_level <= clamped <= tier.max_level:
            return tier
    return None


def is_valid_reward_pet_row(row) -> bool:
    """正式神兽表行和资源引用完整性门禁（对齐 C++ festival_beast_rules::IsValidRewardPetRow）。"""
    if row is None or not int(getattr(row, "id", 0)) or not str(getattr(row, "name", "")) or not int(getattr(row, "model_id", 0)):
        return False
    if (
        int(getattr(row, "acquisition_tier", 0)) != 2
        or int(getattr(row, "cultivation_tier", 0)) != 4
        or int(getattr(row, "transfer_policy", 0)) != 1
        or int(getattr(row, "exclusive_gift_slots", 0)) == 0
        or not bool(getattr(row, "fixed_initial_aptitude", False))
    ):
        return False
    apt_min = tuple(getattr(row, "aptitude_min", ()))
    apt_max = tuple(getattr(row, "aptitude_max", ()))
    if len(apt_min) < 4 or len(apt_max) < 4:
        return False
    return all(int(apt_min[i]) != 0 and int(apt_min[i]) == int(apt_max[i]) for i in range(4))


def validate_tiers(tiers: tuple[FestivalBeastTierSpec, ...] | list) -> bool:
    """等级档完整性门禁：非空、无重叠、无空洞、连续覆盖 1..120 级，且数值合法。"""
    if not tiers:
        return False
    ordered = sorted(tiers, key=lambda t: (int(t.min_level), int(t.id)))
    expected_min = REQUIRED_MIN_LEVEL
    for tier in ordered:
        tid = int(tier.id)
        min_lv = int(tier.min_level)
        max_lv = int(tier.max_level)
        if tid == 0 or min_lv != expected_min or max_lv < min_lv:
            return False
        if (
            int(tier.boss_health) == 0
            or int(tier.boss_physical_attack) == 0
            or int(tier.boss_speed) == 0
            or int(tier.boss_resistance) > 100
        ):
            return False
        if max_lv >= _UINT32_MAX:
            return False
        expected_min = max_lv + 1
    return expected_min > REQUIRED_MAX_LEVEL


def validate_activity_row(
    row: FestivalBeastActivitySpec | object,
    dungeon,
    reward_pet,
    tiers: tuple[FestivalBeastTierSpec, ...] | list,
) -> bool:
    """校验瑞兽迎春活动配置行与关联 Dungeon/Pet/Tier 完整性（对齐 C++ ValidateActivityRow）。"""
    if (
        not int(row.id)
        or not int(row.config_revision)
        or not str(row.activity_name)
        or not str(row.boss_name)
        or not str(row.banner_asset_key)
        or not str(row.icon_key)
        or not str(row.reward_identity)
        or not int(row.reward_definition_version)
        or not int(row.required_wins)
        or not int(row.round_limit)
        or not int(row.cycle_rounds)
        or not int(row.first_heavy_round)
        or int(row.first_heavy_round) > int(row.cycle_rounds)
        or not int(row.telegraph_lead_rounds)
        or int(row.telegraph_lead_rounds) >= int(row.first_heavy_round)
        or not int(row.heavy_damage_percent)
    ):
        return False
    if (
        dungeon is None
        or int(dungeon.id) != int(row.battle_config_id)
        or int(getattr(dungeon, "boss_trial_kind", 0)) != FESTIVAL_BEAST_BOSS_TRIAL_KIND
        or int(getattr(dungeon, "max_team_size", 0)) != 1
        or int(getattr(dungeon, "allow_pet_capture", 0)) != 0
    ):
        return False
    non_zero_monsters = sum(1 for mid in getattr(dungeon, "monster", ()) if int(mid) != 0)
    if non_zero_monsters != 1:
        return False
    if not is_valid_reward_pet_row(reward_pet) or int(reward_pet.id) != int(row.reward_pet_table_id):
        return False
    if not validate_tiers(tiers):
        return False
    if bool(row.enabled):
        start_ms = int(row.effective_start_at_ms)
        end_ms = int(row.effective_end_at_ms)
        if start_ms == 0 or end_ms <= start_ms:
            return False
        if end_ms - start_ms != REQUIRED_OPEN_DURATION_MS:
            return False
    return True


class SceneFestivalBeast:
    """Scene 瑞兽迎春限时活动处理器：3 条 SceneActivityClientPlayer RPC + 胜场结算推进。"""

    def __init__(
        self,
        scene,
        tables,
        assets=None,
        *,
        clock=now_ms,
        activities: tuple[FestivalBeastActivitySpec, ...] | None = None,
        tiers: tuple[FestivalBeastTierSpec, ...] | None = None,
        match_call: Callable[[str, bytes], Awaitable[bytes]] | None = None,
        match_secret: bytes = b"",
    ) -> None:
        self.scene = scene
        self.protocol = scene.protocol
        self.tables = tables
        self.assets = assets if assets is not None else getattr(scene, "assets", None)
        self.clock = clock
        self._activities = activities
        self._tiers = tiers
        self._match_call = match_call
        self._match_secret = match_secret
        self._launches: set[asyncio.Task] = set()

    def register(self) -> None:
        """向 SceneNode 注册瑞兽迎春 3 条客户端 RPC。"""
        self.scene.register(_SERVICE, "GetFestivalBeastDetail", self.get_detail)
        self.scene.register(_SERVICE, "StartFestivalBeastChallenge", self.start_challenge, mutating=True)
        self.scene.register(_SERVICE, "ClaimFestivalBeastReward", self.claim_reward, mutating=True)

    # ── 配置解析辅助 ──

    def _load_activities(self) -> tuple[FestivalBeastActivitySpec, ...]:
        if self._activities is not None:
            return self._activities
        if "FestivalBeastActivity" in self.tables.tables:
            return tuple(
                FestivalBeastActivitySpec(
                    id=int(r.id),
                    config_revision=int(r.config_revision),
                    enabled=bool(r.enabled),
                    activity_name=str(r.activity_name),
                    boss_name=str(r.boss_name),
                    banner_asset_key=str(r.banner_asset_key),
                    icon_key=str(r.icon_key),
                    effective_start_at_ms=int(r.effective_start_at_ms),
                    effective_end_at_ms=int(r.effective_end_at_ms),
                    claim_showcase_days=int(r.claim_showcase_days),
                    required_wins=int(r.required_wins),
                    reward_identity=str(r.reward_identity),
                    reward_definition_version=int(r.reward_definition_version),
                    reward_pet_table_id=int(r.reward_pet_table_id),
                    battle_config_id=int(r.battle_config_id),
                    round_limit=int(r.round_limit),
                    cycle_rounds=int(r.cycle_rounds),
                    first_heavy_round=int(r.first_heavy_round),
                    telegraph_lead_rounds=int(r.telegraph_lead_rounds),
                    heavy_damage_percent=int(r.heavy_damage_percent),
                )
                for r in self.tables["FestivalBeastActivity"].rows()
            )
        return (FestivalBeastActivitySpec(),)

    def _load_tiers(self) -> tuple[FestivalBeastTierSpec, ...]:
        if self._tiers is not None:
            return self._tiers
        if "FestivalBeastTier" in self.tables.tables:
            return tuple(
                FestivalBeastTierSpec(
                    id=int(r.id),
                    min_level=int(r.min_level),
                    max_level=int(r.max_level),
                    boss_health=int(r.boss_health),
                    boss_physical_attack=int(r.boss_physical_attack),
                    boss_defense=int(r.boss_defense),
                    boss_resistance=int(r.boss_resistance),
                    boss_speed=int(r.boss_speed),
                )
                for r in self.tables["FestivalBeastTier"].rows()
            )
        return DEFAULT_FESTIVAL_BEAST_TIERS

    def _resolve_activity(
        self, requested_instance_id: int, comp,
    ) -> tuple[FestivalBeastActivitySpec | None, bool, tuple[FestivalBeastTierSpec, ...]]:
        tiers = self._load_tiers()
        all_rows = self._load_activities()
        enabled_rows = [r for r in all_rows if r.enabled]
        multiple_enabled = len(enabled_rows) > 1

        chosen: FestivalBeastActivitySpec | None = None
        if requested_instance_id != 0:
            chosen = next((r for r in all_rows if r.id == requested_instance_id), None)
        elif enabled_rows:
            chosen = enabled_rows[0]
        else:
            unclaimed = self._find_unclaimed_eligibility(comp)
            if unclaimed is not None:
                chosen = next((r for r in all_rows if r.id == unclaimed.source_activity_instance_id), None)
            if chosen is None and len(comp.eligibilities) > 0:
                last_elig = comp.eligibilities[-1]
                chosen = next((r for r in all_rows if r.id == last_elig.source_activity_instance_id), None)
            if chosen is None and all_rows:
                chosen = all_rows[-1]

        valid = False
        if chosen is not None and not multiple_enabled:
            dungeon = self.tables["Dungeon"].get(chosen.battle_config_id) if "Dungeon" in self.tables.tables else None
            reward_pet = self.tables["Pet"].get(chosen.reward_pet_table_id) if "Pet" in self.tables.tables else None
            valid = validate_activity_row(chosen, dungeon, reward_pet, tiers)
        return chosen, valid, tiers

    # ── 组件查找辅助 ──

    @staticmethod
    def _find_period(comp, instance_id: int):
        return next((p for p in comp.period_progress if p.activity_instance_id == instance_id), None)

    @staticmethod
    def _find_eligibility(comp, reward_identity: str):
        return next((e for e in comp.eligibilities if e.reward_identity == reward_identity), None)

    @staticmethod
    def _find_claim_by_identity(comp, reward_identity: str):
        return next((r for r in comp.claim_receipts if r.reward_identity == reward_identity), None)

    @staticmethod
    def _find_claim_by_request(comp, request_id: str):
        return next((r for r in comp.claim_receipts if r.request_id == request_id), None)

    def _find_unclaimed_eligibility(self, comp):
        for e in comp.eligibilities:
            if self._find_claim_by_identity(comp, e.reward_identity) is None:
                return e
        return None

    @staticmethod
    def _has_active_pending_launch(comp) -> bool:
        if not comp.HasField("pending_launch") or not comp.pending_launch.request_id:
            return False
        return comp.pending_launch.launch_state in (LAUNCH_LAUNCHING, LAUNCH_ADMITTED, LAUNCH_UNKNOWN)

    def _writable_and_battle(self, player) -> tuple[bool, bool]:
        writable = self.scene.mutable(player)
        battle = getattr(self.scene, "battle", None)
        in_battle = battle is not None and battle.frozen(player.player_id)
        return writable, in_battle

    def _pet_row(self, pet_table_id: int):
        if "Pet" in self.tables.tables:
            return self.tables["Pet"].get(pet_table_id)
        return None

    def _validate_active_pet(self, data, required_locked_pet_id: int = 0) -> tuple[int, int]:
        """校验玩家是否有一只存活且等级合法的出战宝宝，返回 (err, pet_id)。"""
        pet_comp = data.pet_component
        active_id = int(pet_comp.active_pet_id)
        if active_id == 0:
            return (FESTIVAL_BEAST_PET_CHANGED if required_locked_pet_id else FESTIVAL_BEAST_PET_REQUIRED), 0
        if required_locked_pet_id and active_id != required_locked_pet_id:
            return FESTIVAL_BEAST_PET_CHANGED, 0
        active_pet = next((p for p in pet_comp.pets if p.pet_id == active_id), None)
        if active_pet is None:
            return (FESTIVAL_BEAST_PET_CHANGED if required_locked_pet_id else FESTIVAL_BEAST_PET_REQUIRED), 0
        row = self._pet_row(active_pet.pet_table_id)
        if row is None:
            return FESTIVAL_BEAST_CONFIG_INVALID, 0
        owner_lv = effective_level(data)
        pet_eff_lv = pet_level(active_pet.level, row)
        if owner_lv < pet_eff_lv:
            return (FESTIVAL_BEAST_PET_CHANGED if required_locked_pet_id else _PET_OWNER_LEVEL_NOT_ENOUGH), 0
        if active_pet.health == 0:
            return FESTIVAL_BEAST_PET_DEAD, 0
        return 0, active_id

    def _has_exclusive_slot(self, data, pet_table_id: int) -> bool:
        pets_sys = getattr(self.scene, "pets", None)
        if pets_sys is not None and hasattr(pets_sys, "has_exclusive_gift_slot"):
            return pets_sys.has_exclusive_gift_slot(data.pet_component, pet_table_id)
        row = self._pet_row(pet_table_id)
        slots = int(getattr(row, "exclusive_gift_slots", 0)) if row is not None else 0
        if slots <= 0:
            return False
        owned = sum(1 for p in data.pet_component.pets if p.pet_table_id == pet_table_id)
        return owned < slots

    # ── 材料汇总、活动大厅入口与备战/结算钩子 ──

    def build_material_summary(self, player, data, stamp: int, out) -> None:
        """从装备每日/周期材料自选系统投影瑞兽迎春材料收益摘要。"""
        out.Clear()
        equip_craft = getattr(self.scene, "equip_craft", None)
        snap = self.protocol.message("GetEquipmentMaterialRewardResponse").snapshot
        if equip_craft is None or equip_craft._fill_material_reward_snapshot(player, data, stamp, snap) or not snap.available:
            return
        out.available_units = snap.available_units
        out.available_tradable_units = getattr(snap, "available_tradable_units", 0)
        out.earned_today = snap.earned_today
        out.daily_limit = snap.daily_limit
        out.day_starts_at_ms = snap.day_starts_at_ms
        out.next_day_reset_at_ms = snap.next_reset_at_ms
        weekly_active = bool(getattr(snap, "weekly_phase_active", False))
        out.weekly_phase_active = weekly_active
        out.lifetime_earned = int(getattr(snap, "lifetime_earned", 0))
        out.lifetime_limit = int(getattr(snap, "lifetime_limit", 0))
        out.earned_this_week = int(getattr(snap, "earned_this_week", 0))
        out.weekly_limit = int(getattr(snap, "weekly_limit", 0))
        out.week_starts_at_ms = int(getattr(snap, "week_starts_at_ms", 0))
        out.next_week_reset_at_ms = int(getattr(snap, "next_week_reset_at_ms", 0))
        if weekly_active:
            out.quota_mode = QUOTA_STAGE2_WEEKLY
            remaining = max(0, out.weekly_limit - out.earned_this_week)
        elif out.lifetime_limit > 0:
            out.quota_mode = QUOTA_STAGE1_LIFETIME
            remaining = max(0, out.lifetime_limit - out.lifetime_earned)
        else:
            out.quota_mode = QUOTA_DAILY_LEGACY
            remaining = max(0, out.daily_limit - out.earned_today)
        out.earnable_remaining_units = remaining
        out.expected_win_units = min(10, remaining)

    def append_activity_catalog_entry(self, player, stamp: int, out) -> None:
        """向 GetActivityListResponse 追加瑞兽迎春活动大厅入口条目（有未领永久资格时历史期也常驻红点）。"""
        req = self.protocol.message("GetFestivalBeastDetailRequest")
        detail = self.get_detail(None, player, None, req, now_ms_val=stamp)
        if detail.error_message.id:
            return
        has_unclaimed = bool(detail.has_permanent_eligibility) and not bool(detail.reward_claimed)
        if detail.phase == PHASE_UNSCHEDULED and not has_unclaimed and not bool(detail.reward_claimed):
            return
        entry = out.activities.add()
        entry.activity_id = detail.activity_instance_id
        entry.name = detail.activity_name
        if detail.activity_instance_id:
            boss_name = encode_table("FestivalBeastActivity", detail.activity_instance_id, "boss_name")
        elif detail.reward_pet_table_id:
            boss_name = encode_table("Pet", detail.reward_pet_table_id, "name")
        else:
            boss_name = ""
        entry.description = encode(_TEXT_CATALOG_DESC, boss_name, detail.required_wins)
        entry.icon_key = detail.icon_key
        entry.starts_at_ms = detail.effective_start_at_ms
        entry.ends_at_ms = detail.effective_end_at_ms
        entry.can_participate = bool(detail.can_start_challenge or detail.can_claim_reward)
        entry.unavailable_reason = "" if detail.can_claim_reward else detail.start_block_reason
        entry.definition_key = detail.reward_identity
        entry.configuration_revision = detail.config_revision
        entry.category = 2  # PLAYER_ACTIVITY_CATEGORY_LIMITED
        entry.reward_types.extend((5, 3))  # PET, ITEM
        entry.entry_kind = 2  # PLAYER_ACTIVITY_ENTRY_FESTIVAL_BEAST
        entry.completion_count_known = True
        entry.completed_count = detail.current_wins
        entry.completion_limit = detail.required_wins
        entry.completion_period = encode(_TEXT_PERIOD_SEASON)
        entry.has_claimable_reward = bool(detail.can_claim_reward)
        if detail.phase == PHASE_UPCOMING:
            entry.status = 1  # PLAYER_ACTIVITY_UPCOMING
        elif detail.phase == PHASE_OPEN:
            entry.status = 2  # PLAYER_ACTIVITY_OPEN
        elif detail.phase in (PHASE_CLAIM_SHOWCASE, PHASE_HISTORY):
            entry.status = 3  # PLAYER_ACTIVITY_ENDED
        else:
            entry.status = 0  # PLAYER_ACTIVITY_UNSCHEDULED

    def verify_prepare_battle_pet(self, data, fb_ctx) -> int:
        """备战前二次复核锁定出战宝宝身份与存活状态，防止预检后换宠/收宠/死宠开局。"""
        if not int(fb_ctx.locked_pet_id):
            return FESTIVAL_BEAST_CONFIG_INVALID
        return self._validate_active_pet(data, required_locked_pet_id=int(fb_ctx.locked_pet_id))[0]

    async def on_prepare_refused(self, player, fb_ctx, error: int) -> None:
        """备战被拒，这一局就没有了：在途开局改记被拒，不然它一直占着名额，玩家再也开不了新局。"""
        data = self.scene.rows.assemble(player.snapshot)
        comp = data.festival_beast_component
        if not comp.HasField("pending_launch") or comp.pending_launch.request_id != fb_ctx.client_request_id:
            return
        pet_changed = error in (FESTIVAL_BEAST_PET_CHANGED, FESTIVAL_BEAST_PET_DEAD)
        pending = comp.pending_launch
        pending.launch_state = LAUNCH_REJECTED
        pending.battle_id = 0
        pending.reject_tip_id = error if pet_changed else FESTIVAL_BEAST_SERVICE_UNAVAILABLE
        pending.reject_reason = encode(_TEXT_PET_CHANGED_CANCELLED if pet_changed else _TEXT_SERVICE_BUSY)
        if comp.state_revision < _MAX_UINT64:
            comp.state_revision += 1
        await self.scene.commit_player_data(player, data)

    @staticmethod
    def on_battle_prepare_cancelled_or_void(data, battle_id: int) -> bool:
        """备战取消或作废结算时清理对应 battle_id 的在途开局意图。"""
        if not battle_id:
            return False
        comp = data.festival_beast_component
        if not comp.HasField("pending_launch") or comp.pending_launch.battle_id != battle_id:
            return False
        comp.ClearField("pending_launch")
        if comp.state_revision < _MAX_UINT64:
            comp.state_revision += 1
        return True

    def prepare_battle_credit(self, current_comp, settlement, stamp: int) -> tuple[int, object, dict]:
        """按 BattleSettlementData.festival_beast 预计算瑞兽迎春胜场与永久资格变更（对齐 C++ PrepareBattleCredit）。"""
        candidate = clone(current_comp)
        delta = {
            "active": False,
            "changed": False,
            "activity_instance_id": 0,
            "reward_identity": "",
            "wins_before": 0,
            "wins_after": 0,
            "required_wins": 0,
            "newly_eligible": False,
        }
        if not settlement.HasField("festival_beast") or not settlement.festival_beast.activity_instance_id:
            return 0, candidate, delta
        fb = settlement.festival_beast
        if not fb.reward_identity or not fb.required_wins:
            return INVALID, candidate, delta
        delta["active"] = True
        delta["activity_instance_id"] = int(fb.activity_instance_id)
        delta["reward_identity"] = str(fb.reward_identity)
        delta["required_wins"] = int(fb.required_wins)

        if candidate.HasField("pending_launch") and (
            candidate.pending_launch.battle_id == settlement.battle_id
            or (fb.client_request_id and candidate.pending_launch.request_id == fb.client_request_id)
        ):
            candidate.ClearField("pending_launch")
            delta["changed"] = True

        period = self._find_period(candidate, int(fb.activity_instance_id))
        wins_before = min(period.wins, int(fb.required_wins)) if period is not None else 0
        delta["wins_before"] = wins_before
        delta["wins_after"] = wins_before

        player_won = (
            not settlement.fled
            and (
                (settlement.outcome == 1 and settlement.player_team_index == 0)
                or (settlement.outcome == 2 and settlement.player_team_index == 1)
            )
        )
        if not player_won:
            if delta["changed"] and candidate.state_revision < _MAX_UINT64:
                candidate.state_revision += 1
            return 0, candidate, delta

        if period is None:
            period = candidate.period_progress.add(
                activity_instance_id=int(fb.activity_instance_id),
                required_wins=int(fb.required_wins),
                reward_identity=str(fb.reward_identity),
            )
        wins_after = min(wins_before + 1, int(fb.required_wins))
        if wins_after > wins_before:
            period.wins = wins_after
            period.required_wins = int(fb.required_wins)
            period.reward_identity = str(fb.reward_identity)
            delta["wins_after"] = wins_after
            delta["changed"] = True

        if wins_after >= int(fb.required_wins) and self._find_eligibility(candidate, str(fb.reward_identity)) is None:
            candidate.eligibilities.add(
                reward_identity=str(fb.reward_identity),
                reward_definition_version=int(fb.reward_definition_version),
                reward_pet_table_id=int(fb.reward_pet_table_id),
                source_activity_instance_id=int(fb.activity_instance_id),
                earned_at_ms=stamp,
            )
            delta["newly_eligible"] = True
            delta["changed"] = True

        if delta["changed"] and candidate.state_revision < _MAX_UINT64:
            candidate.state_revision += 1
        return 0, candidate, delta

    # ── 外部战斗结算推进入口 ──

    def record_battle_result(
        self,
        data,
        *,
        activity_instance_id: int,
        won: bool,
        battle_id: int = 0,
        client_request_id: str = "",
        now_ms_val: int | None = None,
    ) -> dict:
        """写入瑞兽迎春单场战斗结果：清理在途开局、累加本期胜场、达标冻结永久待领资格。"""
        stamp = self.clock() if now_ms_val is None else now_ms_val
        comp = data.festival_beast_component
        comp.SetInParent()
        spec, _, _ = self._resolve_activity(activity_instance_id, comp)
        if spec is None:
            return {"changed": False, "wins_after": 0, "newly_eligible": False}

        changed = False
        if comp.HasField("pending_launch") and (
            (battle_id and comp.pending_launch.battle_id == battle_id)
            or (client_request_id and comp.pending_launch.request_id == client_request_id)
            or (not battle_id and not client_request_id and comp.pending_launch.activity_instance_id == spec.id)
        ):
            comp.ClearField("pending_launch")
            changed = True

        period = self._find_period(comp, spec.id)
        wins_before = min(period.wins, spec.required_wins) if period is not None else 0
        wins_after = wins_before
        newly_eligible = False

        if won:
            if period is None:
                period = comp.period_progress.add(
                    activity_instance_id=spec.id,
                    required_wins=spec.required_wins,
                    reward_identity=spec.reward_identity,
                )
            wins_after = min(wins_before + 1, spec.required_wins)
            if wins_after > wins_before:
                period.wins = wins_after
                period.required_wins = spec.required_wins
                period.reward_identity = spec.reward_identity
                changed = True
            if wins_after >= spec.required_wins and self._find_eligibility(comp, spec.reward_identity) is None:
                comp.eligibilities.add(
                    reward_identity=spec.reward_identity,
                    reward_definition_version=spec.reward_definition_version,
                    reward_pet_table_id=spec.reward_pet_table_id,
                    source_activity_instance_id=spec.id,
                    earned_at_ms=stamp,
                )
                newly_eligible = True
                changed = True

        if changed and comp.state_revision < _MAX_UINT64:
            comp.state_revision += 1
        return {
            "changed": changed,
            "wins_before": wins_before,
            "wins_after": wins_after,
            "newly_eligible": newly_eligible,
            "reward_identity": spec.reward_identity,
        }

    # ── 3 条客户端 RPC ──

    def get_detail(self, _world, player, _route, request, *, now_ms_val: int | None = None):
        """查询瑞兽迎春详情、永久资格、在途开局恢复态与可执行阻断码。"""
        response = self.protocol.message("GetFestivalBeastDetailResponse")
        stamp = self.clock() if now_ms_val is None else now_ms_val
        data = self.scene.rows.assemble(player.snapshot)
        comp = data.festival_beast_component

        response.server_now_ms = stamp
        response.state_revision = comp.state_revision
        self.build_material_summary(player, data, stamp, response.material_summary)

        spec, cfg_valid, tiers = self._resolve_activity(int(request.activity_instance_id), comp)
        unclaimed_any = self._find_unclaimed_eligibility(comp)
        if spec is None:
            response.phase = PHASE_HISTORY if unclaimed_any is not None else PHASE_UNSCHEDULED
            response.can_start_challenge = False
            response.start_block_code = BLOCK_NOT_OPEN
            response.start_block_reason = encode(_TEXT_UNSCHEDULED)
            if unclaimed_any is not None:
                response.reward_identity = unclaimed_any.reward_identity
                response.reward_definition_version = unclaimed_any.reward_definition_version
                response.reward_pet_table_id = unclaimed_any.reward_pet_table_id
                response.has_permanent_eligibility = True
                response.eligibility_source_instance_id = unclaimed_any.source_activity_instance_id
                response.eligibility_earned_at_ms = unclaimed_any.earned_at_ms
                pet_row = self._pet_row(unclaimed_any.reward_pet_table_id)
                if is_valid_reward_pet_row(pet_row):
                    response.reward_pet_model_id = int(pet_row.model_id)
                    response.reward_pet_name = encode_table("Pet", pet_row.id, "name")
                    response.boss_name = encode_table("Pet", pet_row.id, "name")
                    response.activity_name = encode(_TEXT_NAME)
                    writable, in_battle = self._writable_and_battle(player)
                    has_slot = self._has_exclusive_slot(data, int(pet_row.id))
                    response.can_claim_reward = writable and not in_battle and has_slot
                    if not writable:
                        response.claim_block_code = BLOCK_FROZEN
                        response.claim_block_reason = encode(_TEXT_CLAIM_STATE_BLOCKED)
                    elif in_battle:
                        response.claim_block_code = BLOCK_IN_BATTLE
                        response.claim_block_reason = encode(_TEXT_CLAIM_IN_BATTLE)
                    elif not has_slot:
                        response.claim_block_code = BLOCK_EXCLUSIVE_SLOT_OCCUPIED
                        response.claim_block_reason = encode(_TEXT_CLAIM_ALREADY_OWNED)
                else:
                    response.can_claim_reward = False
                    response.claim_block_code = BLOCK_CONFIG_INVALID
                    response.claim_block_reason = encode(_TEXT_CLAIM_CONFIG_INCOMPLETE)
            else:
                response.can_claim_reward = False
                response.claim_block_code = BLOCK_NOT_ELIGIBLE
                response.claim_block_reason = encode(_TEXT_CLAIM_NOT_ELIGIBLE)
            return response

        phase = resolve_phase(
            spec.enabled, spec.effective_start_at_ms, spec.effective_end_at_ms, spec.claim_showcase_days, stamp,
        )
        response.phase = phase
        response.activity_instance_id = spec.id
        response.config_revision = spec.config_revision
        response.activity_name = encode_table("FestivalBeastActivity", spec.id, "activity_name")
        response.boss_name = encode_table("FestivalBeastActivity", spec.id, "boss_name")
        response.banner_asset_key = spec.banner_asset_key
        response.icon_key = spec.icon_key
        response.effective_start_at_ms = spec.effective_start_at_ms
        response.effective_end_at_ms = spec.effective_end_at_ms
        response.claim_showcase_end_at_ms = claim_showcase_end_at_ms(
            spec.effective_end_at_ms, spec.claim_showcase_days,
        )
        response.required_wins = spec.required_wins
        response.round_limit = spec.round_limit
        response.heavy_damage_percent = spec.heavy_damage_percent

        tier = find_tier_for_level(tiers, effective_level(data))
        if tier is not None:
            response.matched_tier_id = tier.id

        period = self._find_period(comp, spec.id)
        if period is not None:
            response.current_wins = min(period.wins, spec.required_wins)

        elig = self._find_eligibility(comp, spec.reward_identity)
        receipt = self._find_claim_by_identity(comp, spec.reward_identity)
        eff_version = (
            receipt.reward_definition_version
            if receipt is not None
            else (elig.reward_definition_version if elig is not None else spec.reward_definition_version)
        )
        eff_pet_id = (
            receipt.reward_pet_table_id
            if receipt is not None
            else (elig.reward_pet_table_id if elig is not None else spec.reward_pet_table_id)
        )
        response.reward_identity = spec.reward_identity
        response.reward_definition_version = eff_version
        response.reward_pet_table_id = eff_pet_id
        pet_row = self._pet_row(eff_pet_id)
        if pet_row is not None:
            response.reward_pet_model_id = pet_row.model_id
            response.reward_pet_name = encode_table("Pet", pet_row.id, "name")

        if elig is not None:
            response.has_permanent_eligibility = True
            response.eligibility_source_instance_id = elig.source_activity_instance_id
            response.eligibility_earned_at_ms = elig.earned_at_ms
        if receipt is not None:
            response.has_permanent_eligibility = True
            response.reward_claimed = True
            response.reward_claim_durable = True
            response.claimed_pet_id = receipt.pet_id
            response.claimed_at_ms = receipt.claimed_at_ms
            response.claim_request_id = receipt.request_id

        if comp.HasField("pending_launch") and comp.pending_launch.request_id:
            src = comp.pending_launch
            dst = response.pending_launch
            dst.client_request_id = src.request_id
            dst.activity_instance_id = src.activity_instance_id
            dst.config_revision = src.config_revision
            dst.locked_pet_id = src.locked_pet_id
            dst.matched_tier_id = src.matched_tier_id
            dst.launch_state = src.launch_state
            dst.battle_id = src.battle_id
            dst.requested_at_ms = src.requested_at_ms
            dst.admitted_at_ms = src.admitted_at_ms
            dst.reject_tip_id = src.reject_tip_id
            dst.reject_reason = src.reject_reason

        writable, in_battle = self._writable_and_battle(player)
        pet_err, _ = self._validate_active_pet(data)
        if not cfg_valid:
            response.can_start_challenge = False
            response.start_block_code = BLOCK_CONFIG_INVALID
            response.start_block_reason = encode(_TEXT_START_CONFIG_INCOMPLETE)
        elif phase != PHASE_OPEN:
            response.can_start_challenge = False
            response.start_block_code = BLOCK_NOT_OPEN
            response.start_block_reason = encode(_TEXT_UPCOMING if phase == PHASE_UPCOMING else _TEXT_ENDED)
        elif not writable:
            response.can_start_challenge = False
            response.start_block_code = BLOCK_FROZEN
            response.start_block_reason = encode(_TEXT_START_STATE_BLOCKED)
        elif in_battle:
            response.can_start_challenge = False
            response.start_block_code = BLOCK_IN_BATTLE
            response.start_block_reason = encode(_TEXT_START_IN_BATTLE)
        elif self._has_active_pending_launch(comp):
            response.can_start_challenge = False
            response.start_block_code = BLOCK_LAUNCH_IN_FLIGHT
            response.start_block_reason = encode(_TEXT_START_ENTERING)
        elif pet_err == FESTIVAL_BEAST_PET_DEAD:
            response.can_start_challenge = False
            response.start_block_code = BLOCK_PET_DEAD
            response.start_block_reason = encode(_TEXT_PET_DEAD)
        elif pet_err:
            response.can_start_challenge = False
            response.start_block_code = BLOCK_PET_REQUIRED
            response.start_block_reason = encode(_TEXT_PET_REQUIRED)
        else:
            response.can_start_challenge = True
            response.start_block_code = BLOCK_NONE

        if receipt is not None:
            response.can_claim_reward = False
            response.claim_block_code = BLOCK_ALREADY_CLAIMED
            response.claim_block_reason = encode(_TEXT_CLAIMED_LIFETIME)
        elif elig is None:
            response.can_claim_reward = False
            response.claim_block_code = BLOCK_NOT_ELIGIBLE
            response.claim_block_reason = encode(
                _TEXT_PROGRESS_NEEDED, spec.required_wins, response.boss_name, response.current_wins,
            )
        elif not is_valid_reward_pet_row(self._pet_row(eff_pet_id)):
            response.can_claim_reward = False
            response.claim_block_code = BLOCK_CONFIG_INVALID
            response.claim_block_reason = encode(_TEXT_FORMAL_CONFIG_INCOMPLETE)
        elif not writable:
            response.can_claim_reward = False
            response.claim_block_code = BLOCK_FROZEN
            response.claim_block_reason = encode(_TEXT_CLAIM_STATE_BLOCKED)
        elif in_battle:
            response.can_claim_reward = False
            response.claim_block_code = BLOCK_IN_BATTLE
            response.claim_block_reason = encode(_TEXT_CLAIM_IN_BATTLE_SETTLE)
        elif not self._has_exclusive_slot(data, eff_pet_id):
            response.can_claim_reward = False
            response.claim_block_code = BLOCK_EXCLUSIVE_SLOT_OCCUPIED
            response.claim_block_reason = encode(_TEXT_CLAIM_ALREADY_OWNED)
        else:
            response.can_claim_reward = True
            response.claim_block_code = BLOCK_NONE
        return response

    async def start_challenge(self, _world, player, _route, request):
        """发起瑞兽迎春单人挑战：锁定存活出战宝宝、持久化在途开局意图并幂等准入。"""
        response = self.protocol.message("StartFestivalBeastChallengeResponse")
        stamp = self.clock()
        data = self.scene.rows.assemble(player.snapshot)
        comp = data.festival_beast_component

        req_id = str(request.client_request_id)
        if parse_uuid128(req_id) is None or not request.activity_instance_id or not request.config_revision:
            response.error_message.id = INVALID
            return response
        response.client_request_id = req_id

        # 1. 同请求重放：参数不一致报错，参数一致直接回放原准入态。
        if comp.HasField("pending_launch") and comp.pending_launch.request_id == req_id:
            pending = comp.pending_launch
            if (
                pending.activity_instance_id != request.activity_instance_id
                or pending.config_revision != request.config_revision
            ):
                response.error_message.id = FESTIVAL_BEAST_REQUEST_CONFLICT
                return response
            response.replayed = True
            response.launch_state = pending.launch_state
            response.locked_pet_id = pending.locked_pet_id
            response.battle_id = pending.battle_id
            response.matched_tier_id = pending.matched_tier_id
            response.admitted_at_ms = pending.admitted_at_ms
            response.reject_reason = pending.reject_reason
            resend = pending.launch_state == LAUNCH_UNKNOWN or (
                pending.launch_state == LAUNCH_LAUNCHING and stamp > pending.requested_at_ms + _LAUNCH_RPC_DEADLINE_MS
            )
            if not resend:
                if pending.launch_state == LAUNCH_REJECTED and pending.reject_tip_id:
                    response.error_message.id = pending.reject_tip_id
                return response
            # 结果未知：拿原来锁定的宝宝与等级档，用同一个 UUID 再投一次，由 Match 幂等收敛，绝不另起新局。
            spec, cfg_valid, tiers = self._resolve_activity(pending.activity_instance_id, comp)
            tier = find_tier_for_level(tiers, pending.locked_owner_level)
            if spec is None or not cfg_valid or tier is None:
                response.error_message.id = FESTIVAL_BEAST_SERVICE_UNAVAILABLE
                return response
            if self._match_call is not None and self._match_secret:
                pending.launch_state = response.launch_state = LAUNCH_LAUNCHING
                pending.requested_at_ms = stamp
                try:
                    await self.scene.commit_player_data(player, data)
                except (StoreRejected, StoreUnavailable, OSError):
                    response.error_message.id = FESTIVAL_BEAST_SERVICE_UNAVAILABLE
                    return response
                self._launch(player.player_id, spec, tier, pending)
            return response

        # 2. 已有不同请求在途开局，禁止并发另起新局。
        if self._has_active_pending_launch(comp):
            response.error_message.id = FESTIVAL_BEAST_LAUNCH_IN_FLIGHT
            return response

        spec, cfg_valid, tiers = self._resolve_activity(int(request.activity_instance_id), comp)
        if spec is None or not cfg_valid:
            response.error_message.id = FESTIVAL_BEAST_CONFIG_INVALID
            return response
        if spec.config_revision != request.config_revision:
            response.error_message.id = FESTIVAL_BEAST_CONFIG_REVISION_MISMATCH
            return response
        phase = resolve_phase(
            spec.enabled, spec.effective_start_at_ms, spec.effective_end_at_ms, spec.claim_showcase_days, stamp,
        )
        if phase != PHASE_OPEN:
            response.error_message.id = FESTIVAL_BEAST_NOT_OPEN
            return response

        writable, in_battle = self._writable_and_battle(player)
        if not writable:
            response.error_message.id = FESTIVAL_BEAST_FROZEN
            return response
        if in_battle:
            response.error_message.id = FESTIVAL_BEAST_IN_BATTLE
            return response

        pet_err, locked_pet_id = self._validate_active_pet(data)
        if pet_err:
            response.error_message.id = pet_err
            return response

        owner_level = effective_level(data)
        tier = find_tier_for_level(tiers, owner_level)
        if tier is None:
            response.error_message.id = FESTIVAL_BEAST_CONFIG_INVALID
            return response

        if self._match_call is None or not self._match_secret:
            logger.error("Festival beast launch not sent: match call or scene secret is not configured player_id=%s", player.player_id)
            response.launch_state = LAUNCH_REJECTED
            response.reject_reason = encode(_TEXT_LAUNCH_UNAVAILABLE)
            response.error_message.id = FESTIVAL_BEAST_SERVICE_UNAVAILABLE
            return response

        # 先把在途开局意图落盘，再发给 Match：换设备登录没有本地 UUID 也能恢复。
        staged = clone(data)
        sc = staged.festival_beast_component
        sc.SetInParent()
        p = sc.pending_launch
        p.Clear()
        p.request_id = req_id
        p.activity_instance_id = spec.id
        p.config_revision = spec.config_revision
        p.reward_identity = spec.reward_identity
        p.locked_pet_id = locked_pet_id
        p.locked_owner_level = owner_level
        p.matched_tier_id = tier.id
        p.battle_config_id = spec.battle_config_id
        p.launch_state = LAUNCH_LAUNCHING
        p.requested_at_ms = stamp
        if sc.state_revision < _MAX_UINT64:
            sc.state_revision += 1

        try:
            await self.scene.commit_player_data(player, staged)
        except (StoreRejected, StoreUnavailable, OSError):
            response.error_message.id = FESTIVAL_BEAST_SERVICE_UNAVAILABLE
            return response

        logger.info(
            "Festival beast challenge started player_id=%s instance=%s pet_id=%s tier=%s",
            player.player_id, spec.id, locked_pet_id, tier.id,
        )
        response.launch_state = LAUNCH_LAUNCHING
        response.locked_pet_id = locked_pet_id
        response.matched_tier_id = tier.id
        self._launch(player.player_id, spec, tier, p)
        return response

    def _launch(self, player_id: int, spec: FestivalBeastActivitySpec, tier: FestivalBeastTierSpec, pending) -> None:
        """在玩家锁之外把开局请求发给 Match，结论回来再排进这名玩家的串行队列；客户端靠详情查询看进度。"""
        high, low = parse_uuid128(pending.request_id)
        request = self.protocol.message(
            "match.StartActivityBattleRequest",
            battle_config_id=pending.battle_config_id, member_player_ids=[player_id], request_high=high, request_low=low,
        )
        request.activity_context.kind = 2  # BATTLE_ACTIVITY_KIND_FESTIVAL_BEAST
        request.activity_context.initiator_player_id = player_id
        beast = request.activity_context.festival_beast
        for name in (
            "config_revision", "reward_identity", "reward_definition_version", "reward_pet_table_id", "required_wins",
            "round_limit", "cycle_rounds", "first_heavy_round", "telegraph_lead_rounds", "heavy_damage_percent",
            "effective_start_at_ms", "effective_end_at_ms",
        ):
            setattr(beast, name, getattr(spec, name))
        for name in ("boss_health", "boss_physical_attack", "boss_defense", "boss_resistance", "boss_speed"):
            setattr(beast, name, getattr(tier, name))
        beast.activity_instance_id = spec.id
        beast.tier_id = tier.id
        beast.locked_pet_id = pending.locked_pet_id
        beast.locked_owner_level = pending.locked_owner_level
        beast.boss_name = encode_table("FestivalBeastActivity", spec.id, "boss_name")
        beast.client_request_id = pending.request_id
        task = asyncio.create_task(self._send_launch(player_id, request), name=f"festival-beast-launch-{player_id}")
        self._launches.add(task)
        task.add_done_callback(self._launches.discard)

    async def _send_launch(self, player_id: int, request) -> None:
        request_id, reply = request.activity_context.festival_beast.client_request_id, None
        sign_service_call(_START_ACTIVITY, request, "scene", now_ms(), self._match_secret)
        try:
            async with asyncio.timeout(_LAUNCH_RPC_DEADLINE_MS / 1000):
                body = await self._match_call(_START_ACTIVITY, request.SerializeToString(deterministic=True))
            reply = self.protocol.parse("match.StartActivityBattleResponse", body)
        except (grpc.RpcError, GrpcUnavailable, DecodeError, OSError, TimeoutError):
            logger.warning("Festival beast launch result unknown player_id=%s request_id=%s", player_id, request_id, exc_info=True)
        self.scene.schedule_player_task(player_id, lambda: self._on_launch_reply(player_id, request_id, reply))

    async def _on_launch_reply(self, player_id: int, request_id: str, reply) -> None:
        """记下 Match 的准入结论；没有结论记成未知，客户端拿原 UUID 重试。"""
        world = self.scene.locations.get(player_id)
        player = None if world is None else world.players.get(player_id)
        if player is None:
            return
        data = self.scene.rows.assemble(player.snapshot)
        comp = data.festival_beast_component
        if not comp.HasField("pending_launch") or comp.pending_launch.request_id != request_id:
            return
        pending = comp.pending_launch
        if pending.launch_state == LAUNCH_REJECTED:  # 备战抢在这条回执前面到，而且已经被拒了
            return
        if reply is None:
            pending.launch_state = LAUNCH_UNKNOWN
        elif not reply.reject and reply.battle_id:
            pending.launch_state = LAUNCH_ADMITTED
            pending.battle_id = reply.battle_id
            pending.admitted_at_ms = reply.admitted_at_ms or self.clock()
        else:
            tip, text = _MATCH_REJECTS.get(reply.reject, (FESTIVAL_BEAST_SERVICE_UNAVAILABLE, _TEXT_SERVICE_BUSY))
            pending.launch_state = LAUNCH_REJECTED
            pending.battle_id = 0
            pending.reject_tip_id = tip
            pending.reject_reason = encode(text)
        if comp.state_revision < _MAX_UINT64:
            comp.state_revision += 1
        await self.scene.commit_player_data(player, data)

    async def claim_reward(self, _world, player, _route, request):
        """领取瑞兽迎春永久待领专属神兽：同 UUID 幂等重放，异 UUID 收敛至同一 pet_id，原子落盘。"""
        response = self.protocol.message("ClaimFestivalBeastRewardResponse")
        stamp = self.clock()
        data = self.scene.rows.assemble(player.snapshot)
        comp = data.festival_beast_component

        req_id = str(request.client_request_id)
        reward_identity = str(request.reward_identity)
        if parse_uuid128(req_id) is None or not reward_identity or len(reward_identity) > 64:
            response.outcome = CLAIM_REJECTED
            response.error_message.id = INVALID
            return response
        response.client_request_id = req_id
        response.reward_identity = reward_identity

        # 1. 同请求 UUID 重放。
        same_req = self._find_claim_by_request(comp, req_id)
        if same_req is not None:
            if same_req.reward_identity != reward_identity:
                response.outcome = CLAIM_REJECTED
                response.error_message.id = FESTIVAL_BEAST_REQUEST_CONFLICT
                return response
            response.outcome = CLAIM_APPLIED
            response.replayed = True
            response.durable = True
            response.reward_definition_version = same_req.reward_definition_version
            response.reward_pet_table_id = same_req.reward_pet_table_id
            response.pet_id = same_req.pet_id
            response.claimed_at_ms = same_req.claimed_at_ms
            return response

        # 2. 不同 UUID 重复领取同一 reward_identity -> 幂等收敛至同一只 pet_id。
        existing = self._find_claim_by_identity(comp, reward_identity)
        if existing is not None:
            response.outcome = CLAIM_ALREADY_CLAIMED
            response.replayed = False
            response.durable = True
            response.client_request_id = existing.request_id
            response.reward_definition_version = existing.reward_definition_version
            response.reward_pet_table_id = existing.reward_pet_table_id
            response.pet_id = existing.pet_id
            response.claimed_at_ms = existing.claimed_at_ms
            return response

        # 3. 校验永久资格、状态与专属栏位。
        elig = self._find_eligibility(comp, reward_identity)
        if elig is None:
            response.outcome = CLAIM_REJECTED
            response.error_message.id = FESTIVAL_BEAST_NOT_ELIGIBLE
            return response
        writable, in_battle = self._writable_and_battle(player)
        if not writable:
            response.outcome = CLAIM_REJECTED
            response.error_message.id = FESTIVAL_BEAST_FROZEN
            return response
        if in_battle:
            response.outcome = CLAIM_REJECTED
            response.error_message.id = FESTIVAL_BEAST_IN_BATTLE
            return response
        pet_row = self._pet_row(elig.reward_pet_table_id)
        if not is_valid_reward_pet_row(pet_row):
            response.outcome = CLAIM_REJECTED
            response.error_message.id = FESTIVAL_BEAST_CONFIG_INVALID
            return response
        if not self._has_exclusive_slot(data, elig.reward_pet_table_id):
            response.outcome = CLAIM_REJECTED
            response.error_message.id = FESTIVAL_BEAST_EXCLUSIVE_SLOT_OCCUPIED
            return response

        staged = clone(data)
        pets_sys = getattr(self.scene, "pets", None)
        if pets_sys is not None and hasattr(pets_sys, "prepare_exclusive_activity_pet"):
            prep_err, candidate_pet = await pets_sys.prepare_exclusive_activity_pet(staged, elig.reward_pet_table_id)
            if prep_err or candidate_pet is None:
                response.outcome = CLAIM_UNKNOWN if prep_err == 26016 else CLAIM_REJECTED
                response.error_message.id = FESTIVAL_BEAST_SERVICE_UNAVAILABLE if prep_err == 26016 else prep_err
                return response
            granted_pet_id = int(candidate_pet.pet_id)
            pets_sys.commit_prepared_activity_pet(staged, candidate_pet)
        else:
            if self.assets is None or self.assets.allocate_item_id is None:
                response.outcome = CLAIM_UNKNOWN
                response.error_message.id = FESTIVAL_BEAST_SERVICE_UNAVAILABLE
                return response
            try:
                granted_pet_id = await self.assets.allocate_item_id()
            except (OSError, RuntimeError, ValueError):
                response.outcome = CLAIM_UNKNOWN
                response.error_message.id = FESTIVAL_BEAST_SERVICE_UNAVAILABLE
                return response
            if type(granted_pet_id) is not int or not 1 <= granted_pet_id <= _MAX_UINT64:
                response.outcome = CLAIM_UNKNOWN
                response.error_message.id = FESTIVAL_BEAST_SERVICE_UNAVAILABLE
                return response
            owner_level = max(1, effective_level(staged))
            new_pet = staged.pet_component.pets.add(
                pet_id=granted_pet_id,
                pet_table_id=elig.reward_pet_table_id,
                level=pet_level(owner_level, pet_row),
                created_at=stamp // 1000,
                cultivation_tier=int(getattr(pet_row, "cultivation_tier", 4)) or 4,
            )
            apt_min = tuple(getattr(pet_row, "aptitude_min", ()))
            for i, dim in enumerate((1, 2, 3, 4)):
                new_pet.aptitude[dim] = int(apt_min[i]) if i < len(apt_min) else 10_000
            computed = pet_stats(self.tables, new_pet)
            if computed is not None:
                new_pet.health = computed["max_health"]
                new_pet.mana = computed["max_mana"]
            else:
                new_pet.health = int(getattr(pet_row, "init_health", 1000)) or 1000
                new_pet.mana = int(getattr(pet_row, "init_mana", 500)) or 500

        sc = staged.festival_beast_component
        sc.SetInParent()
        sc.claim_receipts.add(
            reward_identity=reward_identity,
            request_id=req_id,
            reward_definition_version=elig.reward_definition_version,
            reward_pet_table_id=elig.reward_pet_table_id,
            pet_id=granted_pet_id,
            claimed_at_ms=stamp,
        )
        if sc.state_revision < _MAX_UINT64:
            sc.state_revision += 1

        try:
            await self.scene.commit_player_data(player, staged)
        except (StoreRejected, StoreUnavailable, OSError):
            response.outcome = CLAIM_UNKNOWN
            response.error_message.id = FESTIVAL_BEAST_SERVICE_UNAVAILABLE
            return response

        if pets_sys is not None and hasattr(pets_sys, "notify"):
            pets_sys.notify(player)

        logger.info(
            "Festival beast reward claimed player_id=%s reward_identity=%s pet_id=%s",
            player.player_id, reward_identity, granted_pet_id,
        )
        response.outcome = CLAIM_APPLIED
        response.replayed = False
        response.durable = True
        response.reward_definition_version = elig.reward_definition_version
        response.reward_pet_table_id = elig.reward_pet_table_id
        response.pet_id = granted_pet_id
        response.claimed_at_ms = stamp
        return response
