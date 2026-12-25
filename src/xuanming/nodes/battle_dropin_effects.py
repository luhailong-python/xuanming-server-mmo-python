"""与 C++ 战斗子系统对齐的五项纯 Python 战斗规则模块。

本模块集中封装与 C++ `cpp/libs/services/battle/system/` 逐项对齐的五类规则：
1. 装备与法宝战斗效果（`EquipmentBattleEffects`，对照 `equipment_battle_rules.h` / `equipment_battle_effects.cpp`）；
2. 宠物修炼与辅助效果投影（`PetAndSupportEffects`，对照 `pet_cultivation_rules.h` / `support_effect_rules.h`）；
3. 赛季印与赛季规则（`SeasonBattleRules`，对照 `season_rules.h`）；
4. 副本怪物战术 AI（`DungeonMonsterAiProfile` / `DungeonMonsterAiController` / `choose_monster_action`，对照 `dungeon_monster_ai.cpp` / `monster_utility_ai.h`）；
5. 五行试炼志战斗事实追踪器（`TrialFactTracker`，对照 `trial_journal_rules.h` / `turn_battle_engine.cpp`）。

所有状态均归属单场 `TurnEngine` 实例，不依赖全局可变单例，不引入第三方依赖，并在快照未开启新字段时保持零副作用。
"""

from __future__ import annotations

import logging
import math
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import IntEnum
from typing import TYPE_CHECKING

from google.protobuf.message import Message

from ..localization import encode, encode_table
from .battle_effects import FREEZE, SILENCE, STUN, U64_MAX, landed_heal, rank_factor, scaled
from .battle_skills import active as _active
from .battle_skills import mana_cost as _mana_cost
from .battle_tables import BattleSkill

if TYPE_CHECKING:
    from .battle import TurnEngine
    from .battle_tables import BattleBuff

_LOG = logging.getLogger(__name__)

# 战斗单位与动作/事件常量（与 battle_data.proto 枚举值严格一致）
_ACTOR_PLAYER = 1
_ACTOR_MONSTER = 2
_ACTOR_PET = 3

_ACTION_ATTACK = 1
_ACTION_SKILL = 2
_ACTION_DEFEND = 3

_EVENT_ATTACK = 1
_EVENT_SKILL = 2
_EVENT_DAMAGE = 3
_EVENT_HEAL = 4
_EVENT_BUFF_ADD = 5
_EVENT_BUFF_REMOVE = 6
_EVENT_MANA = 14
_EVENT_RESIST = 15
_EVENT_REVIVE = 17
_EVENT_MAX_HEALTH = 18
_EVENT_PET_RETREAT = 19
_EVENT_SHIELD = 20
_EVENT_ARTIFACT = 21
EVENT_BOSS_MECHANIC = 22
EVENT_WUXING_SYNERGY = 23
EVENT_SUMMON_PET = 24

_HIT_COMBO = 1
_HIT_COUNTER = 2
_HIT_REFLECT = 3
_HIT_PURSUIT = 4
_HIT_MIRROR = 5
_DAMAGE_MAGIC = 0
_DAMAGE_PHYSICAL = 1

_I64_MAX = (1 << 63) - 1
_ENGINE_ACTOR_FLAG = 1 << 63

# 行动超时与 PVP V2 / 投降 / 首领试炼 V2 / 论剑 V3~V5 变阵禁招常量（与 C++ turn_battle_constants.h 逐项对齐）
ACTION_TIMEOUT_MS = 25_000
BOSS_TRIAL_ACTION_TIMEOUT_MS = 18_000
TACTICAL_PREP_TIMEOUT_MS = 15_000
TACTICAL_PREP_DURATION_SECONDS = 15
TACTICAL_PREP_WITH_BAN_TIMEOUT_MS = 25_000
TACTICAL_PREP_WITH_BAN_DURATION_SECONDS = 25
TACTICAL_PREP_CLONE_SINGLE_TIMEOUT_MS = 20_000
TACTICAL_PREP_CLONE_SINGLE_DURATION_SECONDS = 20
PREP_SKILL_BAN_SLOTS_PER_TEAM = 3
PREP_SKILL_PROTECT_SLOTS_PER_TEAM = 1
PREP_PROTECT_HASH_SALT = 0x50524F54454354
SKILL_CLONE_NONE = 0
SKILL_CLONE_GLOBAL_SET = 1
SKILL_CLONE_TEAM_SPLIT = 2
SKILL_CLONE_SINGLE_SKILL = 3
PREP_CLONE_GLOBAL_SLOTS = 4
PREP_CLONE_TEAM_SPLIT_SLOTS = 2
PREP_CLONE_SINGLE_SLOTS = 1
PREP_CLONE_GLOBAL_HASH_SALT = 0x434C4F4E45474C42
PREP_CLONE_TEAM_HASH_SALT = 0x434C4F4E45544541
PREP_CLONE_SINGLE_HASH_SALT = 0x434C4F4E4553494E
PREP_CLONE_FALLBACK_HASH_SALT = 0x434C4F4E4546414C
CLONE_POOL_MASK_GENERAL = 1
CLONE_POOL_MASK_SINGLE = 2
SKILL_CLONE_BASE_MANA_RESTORE_SKILL_ID = 10015
SKILL_CLONE_FALLBACK_DAMAGE_SKILL_ID = 10002
SKILL_CLONE_DEFAULT_MAX_ROUNDS = 16
SKILL_CLONE_SINGLE_MAX_ROUNDS = 12
SKILL_CLONE_SINGLE_MAX_COOLDOWN_STORE = 2
MAX_BATTLE_PINGS_PER_ROUND = 2
PVP_SUMMON_PET_UNLOCK_ROUND = 2
MIN_WIN_STREAK_HIGHLIGHT = 3
CLUTCH_COMEBACK_MIN_ESCALATION_STACKS = 2
CLUTCH_COMEBACK_LOW_HP_DENOMINATOR = 4
HIGHLIGHT_CONTROL_MIN_COUNT = 2
ERR_SKILL_BANNED_IN_BATTLE = 7028
ERR_RATE_LIMIT_EXCEEDED = 1008
ACTION_TAG_PHYSICAL = 1
ACTION_TAG_MAGIC = 2
MATCH_MODE_PVE_SOLO = 4
MATCH_MODE_PVE_TEAM = 5
MATCH_MODE_PVP_CHALLENGE = 6
MATCH_MODE_POLARITY_5V5 = 8
MATCH_MODE_GUILD_WAR_PVP = 9
MATCH_MODE_GUILD_WAR_SIEGE = 10
MATCH_MODE_SEASON_TOURNAMENT = 11
MATCH_MODE_JIANGHU_DUEL = 12
MATCH_MODE_SKILL_CLONE = 13
JIANGHU_DUEL_DEFAULT_MAX_ROUNDS = 30

# 锦标赛 V2 & 五行幻境共享五行灵脉枚举（与 TournamentLeylineElement 逐项一致）
TOURNAMENT_LEYLINE_UNSPECIFIED = 0
TOURNAMENT_LEYLINE_METAL = 1
TOURNAMENT_LEYLINE_WOOD = 2
TOURNAMENT_LEYLINE_WATER = 3
TOURNAMENT_LEYLINE_FIRE = 4
TOURNAMENT_LEYLINE_EARTH = 5

PVP_PRIMARY_FOCUS_NUM = 120
PVP_PRIMARY_FOCUS_DEN = 100
# 对人战伤害缩放（对照 kPvpDamageScale）：直接伤害与按属性折算的持续伤害共用，持续伤害表里写死的固定值不乘。
PVP_DAMAGE_SCALE = 0.25
# 对人战行动控制（状态 1～6）的目标上限与命中系数；每侧都有 3 名及以上玩家时放宽到 2 个目标。打怪不受影响。
PVP_ACTION_CONTROL_TARGET_CAP = 1
PVP_TEAM_ACTION_CONTROL_TARGET_CAP = 2
PVP_TEAM_ACTION_CONTROL_MIN_PLAYERS_PER_SIDE = 3
PVP_ACTION_CONTROL_CHANCE_FACTOR = 0.8
# 控制递减（对照 kControlDiminishFactors）：窗口内已中控 0/1/2/3 次后，下一次行动控制的命中倍率；怪物不记。
CONTROL_DIMINISH_FACTORS = (1.0, 0.5, 0.25, 0.0)
CONTROL_DIMINISH_RESET_ROUNDS = 3
BUFF_TYPE_INVINCIBILITY = 32
PVP_ESCALATION_MIN_MAX_ROUNDS = 10
PVP_ESCALATION_LEAD_ROUNDS = 7
PVP_ESCALATION_STEP_PCT = 10
PVP_ESCALATION_SUPPORT_FLOOR_PCT = 20
PVP_SURRENDER_UNLOCK_ROUND = 5
PVP_SURRENDER_REJECT_COOLDOWN_ROUNDS = 3
PVP_SURRENDER_EXPIRE_COOLDOWN_ROUNDS = 2
PVP_SURRENDER_IDLE_EXCLUDE_ROUNDS = 2

# 投降错误码（与 match_error_tip.pb.h 对齐）
ERR_SURRENDER_NOT_ALLOWED = 16052
ERR_SURRENDER_TOO_EARLY = 16053
ERR_SURRENDER_COOLDOWN = 16054
ERR_SURRENDER_ALREADY_VOTED = 16055

# 首领试炼与特殊玩法类型（对应 DungeonTable.boss_trial_kind）
BOSS_TRIAL_KIND_NONE = 0
BOSS_TRIAL_KIND_BREAK_REJUV = 1
BOSS_TRIAL_KIND_BREAK_STANCE = 2
BOSS_TRIAL_KIND_BARRIER = 3
BOSS_TRIAL_KIND_VENOM = 4
BOSS_TRIAL_KIND_GUARDIAN_RESCUE = 5
BOSS_TRIAL_KIND_POLARITY_5V5 = 6
BOSS_TRIAL_KIND_FESTIVAL_BEAST = 7
BOSS_TRIAL_KIND_BREAK_DUAL_GUARD = 8
BOSS_TRIAL_KIND_PRACTICE_DUMMY = 9
BOSS_TRIAL_KIND_TACTICAL_PUZZLE = 10
BOSS_TRIAL_KIND_CHARACTER_TALE = 11
BOSS_TRIAL_KIND_WILD_WIND = 12
BOSS_TRIAL_KIND_WILD_BELL = 13
BOSS_TRIAL_KIND_WILD_TIDE = 14
BOSS_TRIAL_KIND_SKILL_CLONE_GLOBAL = 15
BOSS_TRIAL_KIND_SKILL_CLONE_TEAM_SPLIT = 16
BOSS_TRIAL_KIND_SKILL_CLONE_SINGLE = 17


def is_valid_skill_clone_rule(rule: int) -> bool:
    return int(rule) in (
        SKILL_CLONE_NONE,
        SKILL_CLONE_GLOBAL_SET,
        SKILL_CLONE_TEAM_SPLIT,
        SKILL_CLONE_SINGLE_SKILL,
    )


def is_skill_clone_boss_trial_kind(kind: int) -> bool:
    return int(kind) in (
        BOSS_TRIAL_KIND_SKILL_CLONE_GLOBAL,
        BOSS_TRIAL_KIND_SKILL_CLONE_TEAM_SPLIT,
        BOSS_TRIAL_KIND_SKILL_CLONE_SINGLE,
    )


def skill_clone_rule_from_boss_trial_kind(kind: int) -> int:
    k = int(kind)
    if k == BOSS_TRIAL_KIND_SKILL_CLONE_GLOBAL:
        return SKILL_CLONE_GLOBAL_SET
    if k == BOSS_TRIAL_KIND_SKILL_CLONE_TEAM_SPLIT:
        return SKILL_CLONE_TEAM_SPLIT
    if k == BOSS_TRIAL_KIND_SKILL_CLONE_SINGLE:
        return SKILL_CLONE_SINGLE_SKILL
    return SKILL_CLONE_NONE


def skill_clone_vote_slots(rule: int) -> int:
    r = int(rule)
    if r == SKILL_CLONE_GLOBAL_SET:
        return PREP_CLONE_GLOBAL_SLOTS
    if r == SKILL_CLONE_TEAM_SPLIT:
        return PREP_CLONE_TEAM_SPLIT_SLOTS
    if r == SKILL_CLONE_SINGLE_SKILL:
        return PREP_CLONE_SINGLE_SLOTS
    return 0

BOSS_STANCE_NONE = 0
BOSS_STANCE_PHYSICAL = 1
BOSS_STANCE_MAGIC = 2

# 物法易势当前强势的一系（对应 BattleStateS2C.active_polarity：0=无，1=物势，2=法势；取值与护势联防阵相同，
# 不能存伤害类型 _DAMAGE_MAGIC=0，否则法势回合等于没有易势）。
POLARITY_PHYSICAL = BOSS_STANCE_PHYSICAL
POLARITY_MAGIC = BOSS_STANCE_MAGIC

BOSS_TRIAL_MONSTER_GUARD_REJUV = 102
BOSS_TRIAL_MONSTER_GUARD_STANCE = 103
BOSS_TRIAL_MONSTER_SUPPORT_BREAKER = 109
BOSS_TRIAL_MONSTER_SUPPORT_DRUMMER = 110

BOSS_TRIAL_SPLASH_KEEP_PCT = 60
BOSS_EXPOSED_FULL_PCT = 35
BOSS_EXPOSED_PARTIAL_PCT = 20
BOSS_PHASE_TWO_VULN_PCT = 15
BOSS_MOMENTUM_MAX_STACKS = 3
BOSS_MOMENTUM_PER_STACK_PCT = 12
BOSS_HEAL_BACKLASH_PCT = 6
BOSS_DRUMMER_DEATH_SHOCK_PCT = 4
BOSS_DUAL_GUARD_HP_KEEP_PCT = 75

BOSS_MECHANIC_CLEAVE_PARRY_EXPOSE = 1
BOSS_MECHANIC_HEAL_BACKLASH = 2
BOSS_MECHANIC_STANCE_BREAK = 3
BOSS_MECHANIC_SUPPORT_SHOCK = 4
BOSS_MECHANIC_PHASE_TWO_ENRAGE = 5
BOSS_MECHANIC_MOMENTUM_GAIN = 6
BOSS_MECHANIC_BREAKER_SUNDER = 7
BOSS_MECHANIC_REJUV_CLEANSE = 8
BOSS_MECHANIC_ANTI_HEAL_DISHEARTEN = 9
BOSS_MECHANIC_WEEKLY_AFFIX_TRIGGER = 10

# 首领试炼周常五行词缀常量与纯规则（与 C++ boss_trial_weekly_affix_rules.h 逐项一致）
BOSS_AFFIX_NONE = 0
BOSS_AFFIX_METAL = 1
BOSS_AFFIX_WOOD = 2
BOSS_AFFIX_WATER = 3
BOSS_AFFIX_FIRE = 4
BOSS_AFFIX_EARTH = 5
BOSS_AFFIX_MAX_ID = 5

BOSS_AFFIX_METAL_EXPOSED_CRIT_BONUS_PCT = 15
BOSS_AFFIX_METAL_EXPOSED_PRIMARY_BONUS_PCT = 10
BOSS_AFFIX_METAL_ENEMY_OPENING_SHIELD_PCT = 8
BOSS_AFFIX_WOOD_DISPEL_MANA_REGEN_PCT = 12
BOSS_AFFIX_WOOD_TEAM_DAMAGE_BONUS_PCT = 10
BOSS_AFFIX_WOOD_BOSS_REGEN_HP_PCT = 4
BOSS_AFFIX_WATER_CHARGE_OR_PERIODIC_DAMAGE_BONUS_PCT = 20
BOSS_AFFIX_WATER_MANA_KEEP_PCT = 80
BOSS_AFFIX_FIRE_PET_OR_FOLLOWUP_DAMAGE_BONUS_PCT = 18
BOSS_AFFIX_FIRE_EXPOSED_BURN_MAX_HP_PCT = 3
BOSS_AFFIX_FIRE_EXPOSED_BURN_CAP = 1200
BOSS_AFFIX_FIRE_BOSS_PHASE_TWO_HP_PCT = 60
BOSS_AFFIX_EARTH_PARRY_TEAM_SHIELD_PCT = 8
BOSS_AFFIX_EARTH_PARRY_NEXT_ROUND_DAMAGE_BONUS_PCT = 12
BOSS_AFFIX_EARTH_BOSS_CLEAVE_MULTIPLIER = 1.12

_BOSS_AFFIX_DAY_MS = 86_400_000
_BOSS_AFFIX_WEEK_MS = 7 * _BOSS_AFFIX_DAY_MS
_BOSS_AFFIX_FIRST_MONDAY_05_UTC8_MS = 3 * _BOSS_AFFIX_DAY_MS + 21 * 3_600_000


def is_valid_boss_affix_override(affix_id: int) -> bool:
    """校验显式指定的首领试炼周常五行词缀是否合法（0..5）。"""
    return 0 <= affix_id <= BOSS_AFFIX_MAX_ID


def boss_affix_id_for_timestamp(now_ms_val: int) -> int:
    """按 UTC+8 周一 05:00 切周基准确定性计算当周首领试炼词缀（1..5，早于基准返回 0）。"""
    if now_ms_val < _BOSS_AFFIX_FIRST_MONDAY_05_UTC8_MS:
        return BOSS_AFFIX_NONE
    week_index = (now_ms_val - _BOSS_AFFIX_FIRST_MONDAY_05_UTC8_MS) // _BOSS_AFFIX_WEEK_MS
    return int((week_index % BOSS_AFFIX_MAX_ID) + 1)


def resolve_boss_weekly_affix(
    is_boss_trial: bool,
    has_tower_context: bool,
    created_at_ms: int,
    explicit_affix_id: int,
) -> int:
    """裁决本场战斗生效的首领试炼周常词缀（仅真实首领试炼且非爬塔生效）。"""
    if not is_boss_trial or has_tower_context:
        return BOSS_AFFIX_NONE
    if 1 <= explicit_affix_id <= BOSS_AFFIX_MAX_ID:
        return explicit_affix_id
    return boss_affix_id_for_timestamp(created_at_ms)


def is_wood_regen_round(round_index: int) -> bool:
    """木周首领回合末回血回合（第 2/5/8... 回合）。"""
    return round_index >= 2 and ((round_index - 2) % 3) == 0


def is_water_momentum_round(round_index: int) -> bool:
    """水周首领回合末蓄势回合（第 2/4/6... 偶数回合）。"""
    return round_index >= 2 and (round_index % 2) == 0


def discount_water_mana_cost(original_cost: int) -> int:
    """水周蓄力/毒火技能法力消耗 8 折（最低保留 1 点）。"""
    if original_cost <= 0:
        return 0
    discounted = (original_cost * BOSS_AFFIX_WATER_MANA_KEEP_PCT) // 100
    return discounted if discounted > 0 else 1


def is_health_at_or_below_pct(health: int, max_health: int, pct: int) -> bool:
    """溢出安全的气血比例门槛判定：`health / max_health <= pct / 100`。"""
    if max_health <= 0:
        return False
    threshold = (max_health // 100) * pct + ((max_health % 100) * pct) // 100
    return health <= threshold

TELEGRAPH_KIND_SLOW_CLEAVE = 1
TELEGRAPH_KIND_GUARD_HEAL = 2
TELEGRAPH_KIND_GUARD_STANCE_PHYS = 3
TELEGRAPH_KIND_GUARD_STANCE_MAGIC = 4
TELEGRAPH_KIND_GUARD_SHIELD = 5
TELEGRAPH_KIND_GUARD_BIND = 6
TELEGRAPH_KIND_BOSS_MAGIC_STRIKE = 7
TELEGRAPH_KIND_BOSS_VENOM_AOE = 8
TELEGRAPH_KIND_FESTIVAL_HEAVY_STRIKE = 9
TELEGRAPH_KIND_WILD_WIND_GUST = 10

TELEGRAPH_STATUS_UPCOMING = 1
TELEGRAPH_STATUS_EXECUTING = 2
TELEGRAPH_STATUS_EXECUTED = 3
TELEGRAPH_STATUS_CANCELLED_BY_CONTROL = 4
TELEGRAPH_STATUS_CANCELLED_TARGET_INVALID = 5


class BattleText(IntEnum):
    """战斗里发给客户端的系统文字号（ServerText 表，对照 C++ `server_text_ids.h`），客户端按当前语种拼字。"""

    STATUS_FALLBACK_NAME = 202001
    MODIFIER_STRONGER_OVERRIDE = 202002
    MODIFIER_REQUIRE_LIVING_CASTER = 202003
    ARTIFACT_CONDITION_UNMET = 202004
    ARTIFACT_SHIELD = 202005  # 往后依次是「每回合」「每场」「两者都有」
    ARTIFACT_HEAL = 202009  # 同上
    TELEGRAPH_HEAL_GUARD_DIED = 202017
    TELEGRAPH_SPRING_HEAVY_CHARGE = 202018
    TELEGRAPH_BARRIER_HEAVY = 202019
    TELEGRAPH_VENOM_SURGE = 202020
    TELEGRAPH_GALE_EYE = 202021
    TELEGRAPH_DUAL_CLEAVE = 202022
    TELEGRAPH_CHARGED_CLEAVE = 202023
    TELEGRAPH_REJUVENATE_ADV = 202024
    TELEGRAPH_REJUVENATE = 202025
    TELEGRAPH_STANCE_PHYS = 202026
    TELEGRAPH_STANCE_MAGIC = 202027
    TELEGRAPH_BARRIER_WARD = 202028
    TELEGRAPH_SOUL_SHACKLE = 202029
    TELEGRAPH_SPRING_BOSS_DOWN = 202030
    TELEGRAPH_SPRING_CC_CANCEL = 202031
    TELEGRAPH_GALE_CC_CANCEL = 202032
    TELEGRAPH_HEAVY_CC_CANCEL = 202033
    TELEGRAPH_REJUVENATE_CC_CANCEL = 202034
    TELEGRAPH_STANCE_CC_CANCEL = 202035
    TELEGRAPH_BARRIER_CC_CANCEL = 202036
    TELEGRAPH_SHACKLE_CC_CANCEL = 202037
    TELEGRAPH_SPRING_TARGET_INVALID = 202038
    TELEGRAPH_SPRING_EXECUTED = 202039
    TELEGRAPH_CLEAVE_TARGET_INVALID = 202040
    TELEGRAPH_CLEAVE_EXECUTED = 202041
    TELEGRAPH_VENOM_EXECUTED = 202042
    TELEGRAPH_REJUVENATE_EXECUTED = 202043
    TELEGRAPH_STANCE_PHYS_EXECUTED = 202044
    TELEGRAPH_STANCE_MAGIC_EXECUTED = 202045
    TELEGRAPH_BARRIER_EXECUTED = 202046
    TELEGRAPH_SHACKLE_RESISTED = 202047
    TELEGRAPH_SHACKLE_EXECUTED = 202048


POLARITY_DEFAULT_MAX_ROUNDS = 16
POLARITY_DAMAGE_NUM = 115
POLARITY_DAMAGE_DEN = 100
RANKED_DEFAULT_MAX_ROUNDS = 20
GUILD_WAR_DEFAULT_MAX_ROUNDS = 20
GUILD_WAR_ESCALATION_STEP_PCT = 15

# 五行试炼志 V3 自选试炼誓约位图（bit 0..3，对齐 trial_journal_rules.h）。
VOW_NONE = 0
VOW_BAN_CONTROL = 1 << 0
VOW_SINGLE_ARTIFACT = 1 << 1
VOW_NO_PET = 1 << 2
VOW_TIGHT_ROUNDS = 1 << 3
VOW_MASK_ALL = VOW_BAN_CONTROL | VOW_SINGLE_ARTIFACT | VOW_NO_PET | VOW_TIGHT_ROUNDS


def is_valid_vow_mask(mask: int) -> bool:
    """校验试炼誓约位掩码仅含合法位 0..3。"""
    return (int(mask) & ~VOW_MASK_ALL) == 0


def count_vows(mask: int) -> int:
    """统计试炼誓约位掩码启用条数（0..4）。"""
    return (int(mask) & VOW_MASK_ALL).bit_count()


def tighten_round_limit(base_rounds: int) -> int:
    """紧缩回合誓约：ceil(base_rounds * 0.7)，下限保护 6 回合。"""
    if base_rounds <= 0:
        return 0
    if base_rounds <= 6:
        return base_rounds
    scaled = (base_rounds * 7 + 9) // 10
    return max(6, scaled)


def is_wild_boss_trial_kind(kind: int) -> bool:
    """判断 boss_trial_kind 是否属于卷四·三境明雷野外首领试炼（12..14）。"""
    return BOSS_TRIAL_KIND_WILD_WIND <= kind <= BOSS_TRIAL_KIND_WILD_TIDE


def is_wild_bell_yang_round(round_index: int) -> bool:
    """碧渊水宫阳钟（物理 +15%/法术 -12%）与阴鼓每 2 回合交替。"""
    block = (round_index - 1 if round_index > 0 else 0) // 2
    return (block % 2) == 0


def is_wild_tide_ebb_round(round_index: int) -> bool:
    """月汐湾涨潮（承伤 -25%）与退潮（承伤 +20%）每 2 回合交替。"""
    block = (round_index - 1 if round_index > 0 else 0) // 2
    return (block % 2) == 1


def is_boss_trial_kind(kind: int) -> bool:
    """判断 boss_trial_kind 是否属于首领试炼（1..4、8 或 12..14）。"""
    return (
        (BOSS_TRIAL_KIND_BREAK_REJUV <= kind <= BOSS_TRIAL_KIND_VENOM)
        or kind == BOSS_TRIAL_KIND_BREAK_DUAL_GUARD
        or is_wild_boss_trial_kind(kind)
    )


def is_boss_trial_or_rescue_kind(kind: int) -> bool:
    """判断 boss_trial_kind 是否属于首领试炼或护卫救援。"""
    return is_boss_trial_kind(kind) or kind == BOSS_TRIAL_KIND_GUARDIAN_RESCUE


def is_boss_stance_trial_kind(kind: int) -> bool:
    """判断是否包含护势联防阵机制（破阵·护势 或 破阵·双卫同阵）。"""
    return kind in (BOSS_TRIAL_KIND_BREAK_STANCE, BOSS_TRIAL_KIND_BREAK_DUAL_GUARD)


def is_boss_rejuv_trial_kind(kind: int) -> bool:
    """判断是否包含回春护卫机制（破阵·回春 或 破阵·双卫同阵）。"""
    return kind in (BOSS_TRIAL_KIND_BREAK_REJUV, BOSS_TRIAL_KIND_BREAK_DUAL_GUARD)

# 赛季规则硬安全上限（对照 season_rules.h）
SEASON_HARD_STAT_CAP_BPS = 500
SEASON_HARD_MAX_PROGRESS_POINTS = 1000
SEASON_HARD_MAX_CATCHUP_PRICE = 1_000_000_000
SEASON_MAX_VALID_CURRENCY_TYPE = 2

# 试炼志常量（对照 trial_journal_rules.h）
MIN_ARTIFACT_EFFECT_ID = 1
MAX_ARTIFACT_EFFECT_ID = 8
MAX_ARTIFACT_SLOTS = 2
MAX_COOP_TEAMMATES = 4

# 装备来源万分比上限表（对照 equipbattle::MaximumSourceBps）
_MAXIMUM_SOURCE_BPS: dict[int, int] = {
    1: 3200,
    2: 3200,
    3: 800,
    4: 200,
    5: 3200,
    6: 3200,
    7: 800,
    8: 800,
    9: 600,
    10: 600,
    11: 1600,
    12: 1600,
    13: 1200,
}

# 怪物效用 AI 常量（对照 dungeon_monster_ai.h / monster_utility_ai.h）
UTILITY_SCALE = 10_000
MONSTER_FEATURE_COUNT = 6

FEATURE_TARGET_MISSING_HP = 0
FEATURE_TARGET_UNCONTROLLED = 1
FEATURE_TARGET_THREAT = 2
FEATURE_IS_SKILL = 3
FEATURE_PHASE_URGENCY = 4
FEATURE_TARGET_IS_PLAYER = 5


class BattleEffectOp(IntEnum):
    """配置化战斗效果操作码（与 C++ `BattleEffectOp` 逐值一致）。"""

    NONE = 0
    DAMAGE = 1
    HEAL = 2
    RESTORE_MANA = 3
    DISPEL_DEBUFF = 4
    DISPEL_BUFF = 5
    MODIFIER = 6
    PERIODIC_DAMAGE = 7
    REVIVE_MARK = 8
    SHIELD = 9
    MANA_SHIELD = 10
    SHARE_DAMAGE = 11
    REFLECT_DAMAGE = 12
    CONTROL = 13
    CONSUME_PERIODIC = 14
    EXTEND_PERIODIC = 15
    DRAIN_MANA = 16
    RETREAT_PET = 17
    TEMPORARY_HEALTH = 18
    MIRROR_SKILL = 19
    PURSUIT_DAMAGE = 20
    APPLY_CHILDREN = 21
    CONDITIONAL_HEAL = 22
    CONDITIONAL_MANA = 23
    EVASION_CHARGE = 24
    GROWING_AURA = 25
    COPY_TARGET_SKILL = 26
    PREPARE_CAST = 27
    HIT_VULNERABILITY = 28
    CONTROL_IMMUNITY = 29


class BattleModifier(IntEnum):
    """配置化战斗属性/伤害修正项（与 C++ `BattleModifier` 逐值一致）。"""

    NONE = 0
    PHYSICAL_ATTACK = 1
    MAGIC_ATTACK = 2
    DEFENSE = 3
    SPEED = 4
    OUTGOING_DAMAGE = 5
    INCOMING_HEAL = 6
    EVASION = 7
    OUTGOING_HEAL = 8
    MANA_COST = 9
    MAGIC_REDUCTION = 10
    RETREAT_RESIST = 11
    CONTROL_RESIST = 12
    LATER_HIT_REDUCTION = 13
    NEXT_DIRECT_DAMAGE = 14
    ADAPTIVE_DAMAGE = 15
    INCOMING_DAMAGE = 16
    OUTGOING_SHIELD = 17
    OUTGOING_PHYSICAL_DAMAGE = 18
    OUTGOING_MAGIC_DAMAGE = 19
    SELF_GROWING_DEFENSE = 20
    NEXT_PHYSICAL_ATTACK = 21
    NEXT_MAGIC_ATTACK = 22
    FORBID_PHYSICAL = 23
    FORBID_MAGIC = 24
    SELF_GROWING_DIRECT_DAMAGE = 25
    DEFENSE_PENETRATION = 26
    PERIODIC_DAMAGE_BONUS = 27
    ALL_CONTROL_RESIST = 28


class SecondaryTargetPolicy(IntEnum):
    """多目标战法副目标筛选策略（与 C++ `SecondaryTargetPolicy` 逐值一致）。"""

    RANDOM = 0
    HIGHEST_PHYSICAL_ATTACK = 1
    HIGHEST_MAGIC_ATTACK = 2
    LOWEST_HEALTH_VALUE = 3
    LOWEST_HEALTH_RATIO = 4
    LOWEST_PHYSICAL_DEFENSE = 5
    LOWEST_MAGIC_DEFENSE = 6
    LOWEST_ROUND_SPEED = 7


class BattleStateKind(IntEnum):
    """配置化控制与异常分型（与 C++ `BattleStateKind` 逐值一致）。"""

    NONE = 0
    SEAL_ACTIVE = 1
    SEAL_MAGIC = 2
    SEAL_PHYSICAL = 3
    CONFUSION = 4
    SLEEP = 5
    FREEZE = 6
    POISON = 7
    BURN = 8
    RETREAT = 9


class SkillBlockReason(IntEnum):
    """技能此刻放不出来的原因（与 C++ `eBattleSkillBlockReason` 逐值一致），客户端据此把技能置灰并说明缘由。"""

    NONE = 0
    ACTION_LOCKED = 1
    SEALED_ACTIVE = 2
    SEALED_PHYSICAL = 3
    SEALED_MAGIC = 4
    SILENCED = 5
    MANA = 6
    HEALTH = 7
    COOLDOWN = 8
    USES_EXHAUSTED = 9
    CHARGING = 10
    BANNED = 11
    DUEL_RULE_NO_CONTROL = 12
    TRIAL_VOW_NO_CONTROL = 13
    NO_TARGET = 14
    UNAVAILABLE = 15


class BattleTrigger(IntEnum):
    """配置化被动触发时机（与 C++ `BattleTrigger` 逐值一致）。"""

    START = 0
    AFTER_BASIC = 1
    AFTER_SKILL = 2
    AFTER_TAKE = 3
    AFTER_PERIODIC = 4
    AFTER_DODGE = 5
    ROUND_START = 6
    AFTER_DIRECT_ATTACK = 7
    AFTER_CONTROL_ATTEMPT = 8
    AFTER_SUPPORT_CAST = 9


class BattleDamageOrigin(IntEnum):
    """一段伤害的来源（与 C++ `BattleDamageOrigin` 逐值一致），决定吃哪些修正、护盾与触发。"""

    DIRECT = 0
    PERIODIC = 1
    REFLECT = 2
    REDIRECT = 3
    RESOURCE_COST = 4
    PURSUIT = 5
    MIRROR = 6
    CONFUSION = 7


# 吃闪避、增减伤、护盾与吸血的来源；持续伤害、反伤、转伤直接落血。
DIRECT_DAMAGE_ORIGINS = frozenset({
    BattleDamageOrigin.DIRECT, BattleDamageOrigin.PURSUIT, BattleDamageOrigin.MIRROR, BattleDamageOrigin.CONFUSION,
})


class BossPhaseId(IntEnum):
    """副本首领 HFSM 阶段枚举（与 C++ `BossPhaseId` 逐值一致）。"""

    ROOT = 0
    COMBAT = 1
    OPENING = 2
    ENRAGE = 3
    DESPERATE = 4
    DEAD = 5


class SealConditionType(IntEnum):
    """五行试炼志战法印权威判定条件类型（与 C++ `SealConditionType` 逐值一致）。"""

    UNSPECIFIED = 0
    CLEAR = 1
    SPEED_CLEAR = 2
    FLAWLESS_SELF_AND_PET = 3
    NO_BOSS_GUARD_HEAL = 4
    BREAK_GUARD_STANCE = 5
    WIND_DEFEND = 6
    BELL_HARMONY = 7
    TIDE_FINISH = 8
    GUARD_RESCUED = 9
    POLARITY_WIN = 10
    ARTIFACT_SHIELD_BREAK = 11
    ANTI_CONTROL_OR_SEASON_SKILL = 12
    DUAL_GUARD_BREAK = 13
    PERFECT_CLEAVE_PARRY = 14
    SEASON_SKILL_CAST = 15
    SEASON_RESONANCE = 16


# ---------------------------------------------------------------------------
# 1. 装备与法宝纯规则函数（对照 equipment_battle_rules.h）
# ---------------------------------------------------------------------------


def maximum_source_bps(effect: int) -> int:
    """返回装备单项属性来源的万分比上限（未强化表上限）。"""
    return _MAXIMUM_SOURCE_BPS.get(effect, 0)


def maximum_effective_source_bps(effect: int) -> int:
    """返回装备单项属性含 +15 控辅克制强化受益后的有效上限（速度恒定 200）。"""
    if effect in (5, 6):
        return 3600  # 3200 * (1 + 2500 * 5000 / 10000 / 10000)
    if effect == 11:
        return 1700  # 1600 * (1 + 2500 * 2500 / 10000 / 10000)
    return maximum_source_bps(effect)


def floor_bps(value: int, bps: int) -> int:
    """按万分比向下取整计算额度（上限封顶 10000，无溢出）。"""
    if value <= 0 or bps <= 0:
        return 0
    bounded = min(bps, 10_000)
    return (value * bounded) // 10_000


def valid_artifact_definition(
    effect_id: int,
    bonus_bps: int,
    cap_bps: int,
    per_round_limit: int,
    battle_limit: int,
    active_rounds: int,
    health_threshold_bps: int,
) -> bool:
    """校验单条法宝（或赛季印）机制参数是否满足 C++ `ValidArtifactDefinition` 约束。"""
    if (
        effect_id < 1
        or effect_id > 8
        or bonus_bps <= 0
        or bonus_bps > 10_000
        or cap_bps < 0
        or cap_bps > 10_000
        or health_threshold_bps < 0
        or health_threshold_bps > 10_000
        or per_round_limit < 0
        or per_round_limit > 1
        or battle_limit < 0
        or battle_limit > 3
        or active_rounds < 0
        or active_rounds > 2
    ):
        return False
    if effect_id != 6 and per_round_limit == 0:
        return False
    if (effect_id == 3 or effect_id >= 6) and battle_limit == 0:
        return False
    if effect_id == 6 and (cap_bps == 0 or active_rounds == 0):
        return False
    return effect_id != 4 or health_threshold_bps != 0


def discount_mana(original: int, reduction_bps: float) -> int:
    """按减耗万分比折算技能法力消耗，最低保留 1 点（对照 `equipbattle::DiscountMana`）。"""
    if original <= 0:
        return 0
    if not math.isfinite(reduction_bps):
        reduction_bps = 0.0
    reduction = int(max(0.0, min(3000.0, reduction_bps)))
    return max(1, original - floor_bps(original, reduction))


def ailment_chance(
    base: float,
    hit_bps: float,
    typed_resist_bps: float,
    legacy_resist_bps: float,
    ignore_bps: float,
    *,
    poison: bool = False,
) -> float:
    """计算异常状态最终命中概率（对照 `equipbattle::AilmentChance`）。"""
    if not math.isfinite(base) or base <= 0.0:
        return 0.0
    resistance = max(0.0, typed_resist_bps + legacy_resist_bps - ignore_bps)
    upper = 0.95 if poison else 0.85
    return max(0.05, min(upper, base + (hit_bps - resistance) / 10_000.0))


def received_ratio(armor: int, defense: int, resistance_bps: float, level: int) -> float:
    """计算含装备抗性万分比后的承伤系数，保底 0.4（对照 `equipbattle::ReceivedRatio`）。"""
    clamped_level = max(1, min(85, level))
    coefficient = 360.0 + 120.0 * clamped_level
    resist_rate = max(0.0, min(1.0, resistance_bps / 10_000.0))
    return max(0.4, coefficient / (float(armor) + float(defense) + coefficient) * (1.0 - resist_rate))


def skill_mana_category(skill: BattleSkill, buffs: Mapping[int, BattleBuff]) -> int:
    """确定配置化技能归属的减耗类别（1..12，0 表示不适用，对照 `equipbattle::ManaCategory`）。"""
    rows = [row for buff_id in skill.effects if (row := buffs.get(buff_id)) is not None]
    if any(row.battle_op == BattleEffectOp.DAMAGE for row in rows):
        return 1 if skill.damage_kind == _DAMAGE_PHYSICAL else 2
    for row in rows:
        if row.battle_op in (BattleEffectOp.HEAL, BattleEffectOp.REVIVE_MARK):
            return 3
        if row.battle_op == BattleEffectOp.SHIELD:
            return 4
        if row.battle_op == BattleEffectOp.CONTROL and 1 <= row.state_kind <= 7:
            return row.state_kind + 4
        if row.battle_op in (BattleEffectOp.CONSUME_PERIODIC, BattleEffectOp.EXTEND_PERIODIC) or (
            row.battle_op == BattleEffectOp.PERIODIC_DAMAGE and row.state_kind == BattleStateKind.POISON
        ):
            return 11
    return 0 if any(row.battle_op == BattleEffectOp.RESTORE_MANA for row in rows) else 12


# ---------------------------------------------------------------------------
# 2. 赛季印规则（对照 season_rules.h）
# ---------------------------------------------------------------------------


class SeasonBattleRules:
    """赛季技能与单槽赛季印的纯规则校验与局内生效器（对照 `season_rules.h`）。"""

    HARD_STAT_CAP_BPS = SEASON_HARD_STAT_CAP_BPS
    HARD_MAX_PROGRESS_POINTS = SEASON_HARD_MAX_PROGRESS_POINTS
    HARD_MAX_CATCHUP_PRICE = SEASON_HARD_MAX_CATCHUP_PRICE
    MAX_VALID_CURRENCY_TYPE = SEASON_MAX_VALID_CURRENCY_TYPE

    # 赛季周词缀轮换常量（与 C++ season_rules.h 逐项一致）
    WEEKLY_AFFIX_NONE = 0
    WEEKLY_AFFIX_SHIELD_OVERLOAD = 1
    WEEKLY_AFFIX_SPIRIT_RECOVERY = 2
    WEEKLY_AFFIX_OPENING_GUARD = 3
    WEEKLY_AFFIX_SHARP_TEMPO = 4
    WEEKLY_AFFIX_COUNT = 4
    WEEKLY_AFFIX_WEEK_MS = 7 * 86_400_000
    SHIELD_OVERLOAD_BONUS_PCT = 15
    SPIRIT_RECOVERY_DEFEND_MANA_BPS = 300
    OPENING_GUARD_DAMAGE_REDUCE_PCT = 8
    OPENING_GUARD_MAX_ROUND = 2
    SHARP_TEMPO_UNSHIELDED_BONUS_PCT = 5

    @classmethod
    def is_valid_weekly_affix_id(cls, affix_id: int) -> bool:
        """校验赛季周词缀 ID 是否在 1..4 范围内。"""
        return 1 <= affix_id <= cls.WEEKLY_AFFIX_COUNT

    @classmethod
    def compute_season_week_index(cls, starts_at_ms: int, now_ms: int) -> int:
        """按赛季开启时间计算当前周序号（从 1 开始）。"""
        if now_ms <= starts_at_ms:
            return 1
        return int((now_ms - starts_at_ms) // cls.WEEKLY_AFFIX_WEEK_MS) + 1

    @classmethod
    def weekly_affix_for_week(cls, season_id: int, week_index: int) -> int:
        """确定性计算指定赛季第 N 周的周词缀 ID（1..4）。"""
        if season_id == 0:
            return cls.WEEKLY_AFFIX_NONE
        zero_based = max(0, week_index - 1)
        return ((season_id - 1 + zero_based) % cls.WEEKLY_AFFIX_COUNT) + 1

    @classmethod
    def weekly_affix_at(cls, season_id: int, starts_at_ms: int, now_ms: int) -> int:
        if season_id == 0:
            return cls.WEEKLY_AFFIX_NONE
        return cls.weekly_affix_for_week(season_id, cls.compute_season_week_index(starts_at_ms, now_ms))

    @classmethod
    def shield_overload_bonus_pct(cls, affix_id: int) -> int:
        return cls.SHIELD_OVERLOAD_BONUS_PCT if affix_id == cls.WEEKLY_AFFIX_SHIELD_OVERLOAD else 0

    @classmethod
    def defend_bonus_mana_regen_bps(cls, affix_id: int) -> int:
        return cls.SPIRIT_RECOVERY_DEFEND_MANA_BPS if affix_id == cls.WEEKLY_AFFIX_SPIRIT_RECOVERY else 0

    @classmethod
    def opening_guard_damage_reduce_pct(cls, affix_id: int, round_index: int) -> int:
        if affix_id == cls.WEEKLY_AFFIX_OPENING_GUARD and 1 <= round_index <= cls.OPENING_GUARD_MAX_ROUND:
            return cls.OPENING_GUARD_DAMAGE_REDUCE_PCT
        return 0

    @classmethod
    def sharp_tempo_damage_bonus_pct(cls, affix_id: int, target_has_shield: bool) -> int:
        if affix_id == cls.WEEKLY_AFFIX_SHARP_TEMPO and not target_has_shield:
            return cls.SHARP_TEMPO_UNSHIELDED_BONUS_PCT
        return 0

    # 赛季玩法 V4：8 种表驱动「技印共鸣」原语（零面板属性、零速度控制，对齐 C++ season_rules.h）
    RESONANCE_NONE = 0
    RESONANCE_SHARP_MANA_REFUND = 1
    RESONANCE_BREAK_EXTEND_DEBUFF = 2
    RESONANCE_GUARD_SHIELD_BOOST = 3
    RESONANCE_DEFEND_MANA_DISCOUNT = 4
    RESONANCE_EMERGENCY_HEAL_REFUND = 5
    RESONANCE_FIRST_SHIELD_MANA = 6
    RESONANCE_GUARD_HEAL_BOOST = 7
    RESONANCE_DEFEND_SHIELD_BOOST = 8
    RESONANCE_EVENT_BASE = 100

    SEASON_1_ID = 1
    SEAL_POZHEN_RUIYIN = 101
    SEAL_POZHEN_XUANYIN = 102
    SEAL_GUZHEN_SHOUYIN = 103
    SEAL_JUXI_YUANYIN = 104

    SKILL_POZHEN_LIEFENG = 15001
    SKILL_POZHEN_LINGLEI = 15002
    SKILL_GUZHEN_LINGZHANG = 15003
    SKILL_POZHEN_XUSHI = 15004

    RESONANCE_EVENT_SHARP_MANA_REFUND = 101
    RESONANCE_EVENT_MYSTIC_EXTEND_DEBUFF = 102
    RESONANCE_EVENT_GUARD_SHIELD_BOOST = 103
    RESONANCE_EVENT_BREATH_HALF_MANA = 104
    RESONANCE_EVENT_EMERGENCY_HEAL_REFUND = 105
    RESONANCE_EVENT_FIRST_SHIELD_MANA = 106
    RESONANCE_EVENT_GUARD_HEAL_BOOST = 107
    RESONANCE_EVENT_DEFEND_SHIELD_BOOST = 108

    RESONANCE_SHARP_SHATTER_MANA_REFUND_PCT = 30
    RESONANCE_MYSTIC_DEBUFF_BONUS_ROUNDS = 1
    RESONANCE_GUARD_SHIELD_BONUS_PCT = 10

    @staticmethod
    def compute_mana_pct_ceil(paid_mana: int, pct: int) -> int:
        if paid_mana <= 0 or pct <= 0:
            return 0
        bounded = min(int(pct), 100)
        q, r = divmod(int(paid_mana), 100)
        return q * bounded + (r * bounded + 99) // 100

    @staticmethod
    def compute_mana_discounted(base_cost: int, discount_pct: int) -> int:
        if base_cost <= 0:
            return 0
        pct = max(0, int(discount_pct))
        keep_pct = 0 if pct >= 100 else 100 - pct
        q, r = divmod(int(base_cost), 100)
        return q * keep_pct + (r * keep_pct) // 100

    @classmethod
    def resonance_sharp_mana_refund(cls, paid_mana: int) -> int:
        return cls.compute_mana_pct_ceil(paid_mana, cls.RESONANCE_SHARP_SHATTER_MANA_REFUND_PCT)

    @classmethod
    def resonance_half_mana_cost(cls, base_cost: int) -> int:
        return cls.compute_mana_discounted(base_cost, 50)

    @classmethod
    def valid_seal_resonance(
        cls,
        effect_id: int,
        resonance_skill_id: int,
        resonance_kind: int,
        resonance_param: int,
    ) -> bool:
        if resonance_kind == cls.RESONANCE_NONE:
            return True
        if resonance_skill_id <= 0 or resonance_param <= 0:
            return False
        if resonance_kind == cls.RESONANCE_SHARP_MANA_REFUND:
            return effect_id in (1, 2) and resonance_param <= 40
        if resonance_kind == cls.RESONANCE_BREAK_EXTEND_DEBUFF:
            return effect_id in (1, 2) and resonance_param <= 1
        if resonance_kind == cls.RESONANCE_GUARD_SHIELD_BOOST:
            return effect_id == 6 and resonance_param <= 15
        if resonance_kind == cls.RESONANCE_DEFEND_MANA_DISCOUNT:
            return effect_id == 7 and resonance_param <= 50
        if resonance_kind == cls.RESONANCE_EMERGENCY_HEAL_REFUND:
            return effect_id == 4 and resonance_param <= 35
        if resonance_kind == cls.RESONANCE_FIRST_SHIELD_MANA:
            return effect_id == 5 and resonance_param <= 300
        if resonance_kind == cls.RESONANCE_GUARD_HEAL_BOOST:
            return effect_id == 6 and resonance_param <= 15
        if resonance_kind == cls.RESONANCE_DEFEND_SHIELD_BOOST:
            return effect_id == 7 and resonance_param <= 12
        return False

    @staticmethod
    def is_window_active(starts_at_ms: int, ends_at_ms: int, enabled: bool, now_ms: int) -> bool:
        """判定当前时间是否处于活跃赛季时间窗内。"""
        if not enabled:
            return False
        if ends_at_ms != 0 and ends_at_ms <= starts_at_ms:
            return False
        if now_ms < starts_at_ms:
            return False
        return ends_at_ms == 0 or now_ms < ends_at_ms

    @staticmethod
    def windows_overlap(start_a: int, end_a: int, start_b: int, end_b: int) -> bool:
        """判定两个赛季时间窗是否存在重叠。"""
        a_before_b = end_a != 0 and end_a <= start_b
        b_before_a = end_b != 0 and end_b <= start_a
        return not a_before_b and not b_before_a

    @classmethod
    def valid_seal_effect(
        cls,
        season_id: int,
        seal_id: int,
        effect_id: int,
        bonus_bps: int,
        cap_bps: int,
        per_round_limit: int,
        battle_limit: int,
        active_rounds: int,
        health_threshold_bps: int,
    ) -> bool:
        """校验单槽赛季印战斗机制参数是否合法（严禁 effect_id=3 控命与 8 控抗）。"""
        if season_id <= 0 or seal_id <= 0 or effect_id in (3, 8):
            return False
        return valid_artifact_definition(
            effect_id,
            bonus_bps,
            cap_bps,
            per_round_limit,
            battle_limit,
            active_rounds,
            health_threshold_bps,
        )

    @classmethod
    def valid_seal_definition(
        cls,
        season_id: int,
        seal_id: int,
        effect_id: int,
        bonus_bps: int,
        cap_bps: int,
        per_round_limit: int,
        battle_limit: int,
        active_rounds: int,
        health_threshold_bps: int,
        resonance_skill_id: int = 0,
        resonance_kind: int = 0,
        resonance_param: int = 0,
    ) -> bool:
        return cls.valid_seal_effect(
            season_id,
            seal_id,
            effect_id,
            bonus_bps,
            cap_bps,
            per_round_limit,
            battle_limit,
            active_rounds,
            health_threshold_bps,
        ) and cls.valid_seal_resonance(
            effect_id, resonance_skill_id, resonance_kind, resonance_param
        )

    @classmethod
    def scaled_bonus_bps(cls, progress_points: int, max_points: int, cap_bps: int) -> int:
        """按赛季进度线性折算轻属性万分比，严格夹取至 500 bps 硬上限。"""
        if max_points <= 0 or cap_bps <= 0 or progress_points <= 0:
            return 0
        capped_cap = min(cap_bps, cls.HARD_STAT_CAP_BPS)
        clamped_points = min(progress_points, max_points)
        return (capped_cap * clamped_points) // max_points

    @staticmethod
    def is_skill_active_in_season(skill_season_id: int, active_season_id: int) -> bool:
        """校验技能是否在当前赛季生效（0 为常驻永久技能）。"""
        return skill_season_id == 0 or (active_season_id != 0 and skill_season_id == active_season_id)

    @staticmethod
    def compute_catchup_plan(
        current_points: int,
        max_points: int,
        requested_points: int,
        price_per_point: int,
    ) -> tuple[int, int] | None:
        """计算赛季进度追赶点数与总价，非法返回 `None`。"""
        if max_points <= 0 or current_points >= max_points or price_per_point <= 0:
            return None
        remaining = max_points - current_points
        buy = remaining if requested_points == 0 else requested_points
        if buy <= 0 or buy > remaining:
            return None
        if price_per_point > U64_MAX // buy:
            return None
        return buy, price_per_point * buy

    @staticmethod
    def seal_available(actor: Message, effect_id: int, round_index: int) -> bool:
        """判断玩家佩戴的赛季印当前回合是否可触发指定效果。"""
        if (
            actor.actor_type != _ACTOR_PLAYER
            or not _active(actor)
            or not actor.HasField("equipment_effects")
            or not actor.equipment_effects.HasField("season_seal")
        ):
            return False
        seal = actor.equipment_effects.season_seal
        if seal.effect_id != effect_id:
            return False
        if seal.active_rounds > 0 and round_index > seal.active_rounds:
            return False
        state = actor.season_seal_state
        if seal.battle_limit > 0 and state.used_count >= seal.battle_limit:
            return False
        if (
            seal.per_round_limit > 0
            and state.last_trigger_round == round_index
            and state.round_trigger_count >= seal.per_round_limit
        ):
            return False
        return True

    @staticmethod
    def use_seal(
        actor: Message,
        target_id: int,
        value: int,
        round_index: int,
        turn: Message,
        group: int,
    ) -> None:
        """提交一次赛季印触发次数并写入 `BATTLE_EVENT_ARTIFACT` 事件。"""
        if not actor.HasField("equipment_effects") or not actor.equipment_effects.HasField("season_seal"):
            return
        seal = actor.equipment_effects.season_seal
        state = actor.season_seal_state
        state.used_count += 1
        state.round_trigger_count = state.round_trigger_count + 1 if state.last_trigger_round == round_index else 1
        state.last_trigger_round = round_index
        turn.events.add(
            event_type=_EVENT_ARTIFACT,
            source_id=actor.actor_id,
            target_id=target_id,
            group_id=group,
            artifact_item_id=0,
            artifact_effect_id=seal.effect_id,
            season_seal_id=seal.seal_id,
            value=value,
            success=True,
        )


# ---------------------------------------------------------------------------
# 3. 宠物修炼与辅助效果（对照 pet_cultivation_rules.h / support_effect_rules.h）
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class ModifierSelection:
    """同类辅助修正择优器：仅取最强正项与最强负项之和（对照 `supportrules::ModifierSelection`）。"""

    gain: float = 0.0
    loss: float = 0.0
    gain_index: int = -1
    loss_index: int = -1

    def consider(self, value: float, index: int = -1) -> None:
        """纳入一条候选修正值。"""
        if not math.isfinite(value):
            return
        if value > self.gain:
            self.gain = value
            self.gain_index = index
        if value < self.loss:
            self.loss = value
            self.loss_index = index

    def total(self) -> float:
        """返回最终生效净修正比例。"""
        return self.gain + self.loss

    def project(self, breakdown: Message) -> None:
        """将胜出项的生效贡献投影回 `SupportEffectBreakdown`。"""
        for index in (self.gain_index, self.loss_index):
            if 0 <= index < len(breakdown.sources):
                source = breakdown.sources[index]
                source.effective_bonus_bps = source.raw_bonus_bps
                source.ClearField("reason")


# 首测删掉的技能：旧档、旧快照里还留着它们，不算来源缺失（C++ `retired_skill_ids.inc`）。
RETIRED_SKILLS = frozenset({10007, 10017, 10028, 10032, 10037, 12010, 13002, 13003})


class PetAndSupportEffects:
    """宠物独立修炼加成与治疗/护盾辅助效果规则（对照 `pet_cultivation_rules.h` / `support_effect_rules.h`）。"""

    def __init__(self, engine: TurnEngine):
        self.engine = engine

    @staticmethod
    def valid_pet_cultivation(effects: Message) -> bool:
        """校验 `PetCultivationEffects` 快照全部万分比字段是否在合法区间内。"""
        scalar_fields = (
            effects.physical_damage_bps,
            effects.magic_damage_bps,
            effects.outgoing_heal_bps,
            effects.shield_capacity_bps,
            effects.poison_damage_bps,
            effects.retreat_hit_bps,
            effects.retreat_resist_bps,
        )
        if any(value > 10_000 for value in scalar_fields):
            return False
        for state_kind, value in effects.ailment_hit_bps.items():
            if not 1 <= state_kind <= 7 or value > 10_000:
                return False
        for state_kind, value in effects.ailment_resist_bps.items():
            if not 1 <= state_kind <= 7 or value > 10_000:
                return False
        return True

    def initialize_pet_cultivation(self, actor: Message, effects: Message) -> bool:
        """校验并冻结宠物修炼快照到 `BattleActorState.pet_cultivation`。"""
        if not self.valid_pet_cultivation(effects):
            _LOG.warning("rejected invalid pet cultivation snapshot actor_id=%s", actor.actor_id)
            return False
        actor.pet_cultivation.CopyFrom(effects)
        return True

    @staticmethod
    def _rate(bps: int) -> float:
        return min(max(0, bps), 10_000) / 10_000.0

    @classmethod
    def pet_damage_bonus(
        cls,
        actor: Message,
        damage_kind: int,
        *,
        is_direct: bool = True,
        hit_kind: int = 0,
    ) -> float:
        """计算宠物直接攻击的物伤/法伤增幅比例（反击不吃此加成）。"""
        if (
            actor.actor_type != _ACTOR_PET
            or not is_direct
            or hit_kind == _HIT_COUNTER
            or not actor.HasField("pet_cultivation")
        ):
            return 0.0
        if damage_kind == _DAMAGE_PHYSICAL:
            return cls._rate(actor.pet_cultivation.physical_damage_bps)
        if damage_kind == _DAMAGE_MAGIC:
            return cls._rate(actor.pet_cultivation.magic_damage_bps)
        return 0.0

    @classmethod
    def apply_pet_damage_bonus(
        cls,
        actor: Message,
        damage: float,
        damage_kind: int,
        *,
        is_direct: bool = True,
        hit_kind: int = 0,
    ) -> float:
        """将宠物修炼直伤加成乘算至伤害基数。"""
        bonus = cls.pet_damage_bonus(actor, damage_kind, is_direct=is_direct, hit_kind=hit_kind)
        return cls.apply_bonus(damage, bonus) if bonus else damage

    @classmethod
    def pet_heal_bonus(cls, actor: Message) -> float:
        """返回宠物治疗增幅比例。"""
        if actor.actor_type != _ACTOR_PET or not actor.HasField("pet_cultivation"):
            return 0.0
        return cls._rate(actor.pet_cultivation.outgoing_heal_bps)

    @classmethod
    def pet_shield_bonus(cls, actor: Message) -> float:
        """返回宠物护盾容量增幅比例。"""
        if actor.actor_type != _ACTOR_PET or not actor.HasField("pet_cultivation"):
            return 0.0
        return cls._rate(actor.pet_cultivation.shield_capacity_bps)

    @classmethod
    def pet_poison_bonus(cls, actor: Message) -> float:
        """返回宠物中毒周期伤害增幅比例。"""
        if actor.actor_type != _ACTOR_PET or not actor.HasField("pet_cultivation"):
            return 0.0
        return cls._rate(actor.pet_cultivation.poison_damage_bps)

    @staticmethod
    def pet_hit_bps(actor: Message, state_kind: int) -> float:
        """返回宠物对应异常分型的命中万分比。"""
        if actor.actor_type != _ACTOR_PET or not actor.HasField("pet_cultivation"):
            return 0.0
        return float(min(actor.pet_cultivation.ailment_hit_bps.get(state_kind, 0), 10_000))

    @staticmethod
    def pet_resist_bps(actor: Message, state_kind: int) -> float:
        """返回宠物对应异常分型的抵抗万分比。"""
        if actor.actor_type != _ACTOR_PET or not actor.HasField("pet_cultivation"):
            return 0.0
        return float(min(actor.pet_cultivation.ailment_resist_bps.get(state_kind, 0), 10_000))

    @classmethod
    def pet_retreat_hit(cls, actor: Message) -> float:
        """返回宠物劝退命中加值。"""
        if actor.actor_type != _ACTOR_PET or not actor.HasField("pet_cultivation"):
            return 0.0
        return cls._rate(actor.pet_cultivation.retreat_hit_bps)

    @classmethod
    def pet_retreat_resist(cls, actor: Message) -> float:
        """返回宠物劝退抵抗加值。"""
        if actor.actor_type != _ACTOR_PET or not actor.HasField("pet_cultivation"):
            return 0.0
        return cls._rate(actor.pet_cultivation.retreat_resist_bps)

    @staticmethod
    def support_base_value(
        flat: float,
        per_level: float,
        level: int,
        basis: float,
        ratio: float,
        rank: int,
    ) -> float:
        """计算治疗/护盾中立基础值（对照 `supportrules::BaseValue`）。"""
        value = max(0.0, flat + per_level * level + basis * ratio) * rank_factor(rank)
        return value if math.isfinite(value) else 0.0

    @staticmethod
    def apply_bonus(base: float, bonus: float) -> float:
        """将总加成比例应用到基础值（对照 `supportrules::ApplyBonus`）。"""
        return base * max(0.0, 1.0 + bonus)

    @staticmethod
    def whole(value: float) -> int:
        """将浮点结果一次向下取整为非负 uint64（对照 `supportrules::Whole`）。"""
        if not (value > 0.0) or not math.isfinite(value):
            return 0
        if value >= float(U64_MAX):
            return U64_MAX
        return int(value)

    @staticmethod
    def valid_equipment_sources(equipment: Message) -> bool:
        """校验装备快照中的辅助来源明细是否完整且自洽（对照 `supportrules::ValidEquipmentSources`）。"""
        if not equipment.support_sources_complete:
            return False
        seen: set[tuple[int, int]] = set()
        healing = 0.0
        shield = 0.0
        for source in equipment.support_sources:
            key = (source.item_id, source.affix_id)
            if (
                source.kind != 1
                or source.item_id == 0
                or source.affix_id == 0
                or key in seen
                or source.effect_kind not in (1, 2)
                or not math.isfinite(source.raw_bonus_bps)
                or not math.isfinite(source.effective_bonus_bps)
                or source.raw_bonus_bps < 0.0
                or source.effective_bonus_bps < 0.0
                or source.effective_bonus_bps > source.raw_bonus_bps
                or source.conditional
            ):
                return False
            seen.add(key)
            if source.effect_kind == 2:
                shield += source.effective_bonus_bps
            else:
                healing += source.effective_bonus_bps
        return healing == float(equipment.outgoing_heal_bps) and shield == float(equipment.shield_capacity_bps)

    @staticmethod
    def fill_equipment_sources(equipment: Message, summary: Message) -> None:
        """写装备词缀与条件法宝两类来源（对照 `supportrules::Begin`），战斗快照与属性面板共用。"""
        for part, effect_kind, stat, artifact_effect in ((summary.healing, 1, 5, 4), (summary.shield, 2, 6, 5)):
            caps = []
            for source in equipment.support_sources:
                if source.effect_kind == effect_kind:
                    part.sources.add().CopyFrom(source)
                    if source.source_cap_bps:
                        caps.append(min(source.source_cap_bps, maximum_effective_source_bps(stat)))
            part.equipment_cap_bps = min(caps, default=maximum_source_bps(stat))
            for artifact in equipment.artifacts:
                if artifact.effect_id != artifact_effect:
                    continue
                limits = [limit for limit in (artifact.per_round_limit, artifact.battle_limit) if limit]
                args = limits if effect_kind == 2 else [f"{artifact.health_threshold_bps / 100:g}", *limits]
                text = BattleText.ARTIFACT_SHIELD if effect_kind == 2 else BattleText.ARTIFACT_HEAL
                part.sources.add(
                    kind=4, item_id=artifact.item_id, name=encode_table("EquipArtifact", artifact.effect_id, "name"),
                    raw_bonus_bps=artifact.bonus_bps, conditional=True, effect_kind=effect_kind,
                    reason=encode(text + bool(artifact.per_round_limit) + 2 * bool(artifact.battle_limit), *args),
                )

    @classmethod
    def add_skill_preview(
        cls, summary: Message, skill_id: int, skill: BattleSkill, buffs: Mapping[int, BattleBuff],
        equipment: Message, *, caster: Message, level: int, rank: int, heal_bonus: float, shield_bonus: float,
        mana_modifier: float, complete: bool,
    ) -> None:
        """取技能里第一个算得出无目标基础值的治疗或护盾效果，加一条参考值（对照 `supportrules::FillPreview`）。"""
        for buff_id in skill.effects:
            buff = buffs.get(buff_id)
            if buff is None or buff.value_basis:  # 依赖受益者、资源实付或伤害结果的效果没有无目标的基础值
                continue
            if buff.battle_op == BattleEffectOp.SHIELD:
                kind = 0 if buff.hit_limit else 2
            else:
                kind = {BattleEffectOp.HEAL: 1, BattleEffectOp.REVIVE_MARK: 3}.get(buff.battle_op, 0)
            if not kind:
                continue
            bonus = shield_bonus if kind == 2 else heal_bonus
            base = cls.support_base_value(buff.flat_value, buff.per_level, level, 0, buff.ratio, max(1, rank))
            original = _mana_cost(caster, skill)
            reduction = equipment.mana_reduction_bps.get(skill_mana_category(skill, buffs), 0) - mana_modifier * 10_000
            summary.previews.add(
                skill_table_id=skill_id, effect_kind=kind, reference_rank=max(1, rank), learned=rank > 0,
                complete=complete, base_value=base, outgoing_bonus_bps=bonus * 10_000,
                reference_value=cls.whole(cls.apply_bonus(base, bonus)),
                original_mana_cost=original, mana_cost=discount_mana(original, reduction),
            )
            return

    def build_support_summary(self, actor: Message, round_index: int) -> Message:
        """本人看的治疗 / 护盾加成明细与技能参考值，只读（对照 `BuildSupportEffects`）。"""
        engine = self.engine
        rules, buffs = engine.skills.rules, engine.effects.rules
        equipment = actor.equipment_effects
        summary = engine.protocol.message("SupportEffectSummary", in_battle=True, round_index=round_index)
        healing, shield = summary.healing, summary.shield
        self.fill_equipment_sources(equipment, summary)
        heal_bonus = (
            engine.skills.outgoing_heal_bonus(actor, healing)
            + engine.configured.modifier(actor, BattleModifier.OUTGOING_HEAL, healing)
            + equipment.outgoing_heal_bps / 10_000
        )
        shield_bonus = (
            equipment.shield_capacity_bps / 10_000
            + engine.configured.modifier(actor, BattleModifier.OUTGOING_SHIELD, shield)
        )
        healing.total_bonus_bps, shield.total_bonus_bps = heal_bonus * 10_000, shield_bonus * 10_000

        learned = [(skill_id, rank) for skill_id, rank in sorted(actor.skill_ranks.items()) if rank and skill_id in rules]
        # 上阵时会滤掉本服查不到的技能，缺没缺要看入场原件。
        entered = next((player.skill_ranks for player in engine.create_request.players
                        if player.player_id == actor.actor_id), {})
        complete = (
            equipment.support_sources_complete
            and all(not rank or skill_id in rules or skill_id in RETIRED_SKILLS for skill_id, rank in entered.items())
            and all(entry.buff_table_id in buffs for entry in actor.buffs)
            and all(
                buff_id in buffs for skill_id, _ in learned if rules[skill_id].battle_model == 1
                for buff_id in (*rules[skill_id].effects, *rules[skill_id].init_effects)
            )
        )
        for part, artifact_effect in ((healing, 4), (shield, 5)):
            part.complete = complete
            usable = {
                equipment.artifacts[index].item_id
                for index in engine.equipment_effects.available_artifacts(actor, artifact_effect, round_index)
            }
            for source in part.sources:
                if source.conditional and source.item_id not in usable:
                    source.reason = encode(BattleText.ARTIFACT_CONDITION_UNMET)

        mana_modifier = engine.configured.modifier(actor, BattleModifier.MANA_COST)
        for skill_id, rank in learned:
            if rules[skill_id].battle_model == 1:
                self.add_skill_preview(
                    summary, skill_id, rules[skill_id], buffs, equipment, caster=actor, level=actor.level, rank=rank,
                    heal_bonus=heal_bonus, shield_bonus=shield_bonus, mana_modifier=mana_modifier, complete=complete,
                )
        return summary


# ---------------------------------------------------------------------------
# 4. 装备与法宝局内效果管理器（对照 equipment_battle_effects.cpp）
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class ActorCombatBonus:
    """可选的局内扩展战斗修正（用于伤害加成、额外减伤、吸血与开局护盾）。"""

    damage_bonus_bps: int = 0
    damage_reduction_bps: int = 0
    lifesteal_bps: int = 0
    battle_start_shield: int = 0


@dataclass(slots=True)
class SeasonSealRuntimeState:
    """赛季玩法 V3：每名参战玩家的赛季印局内共鸣窗口与本场功劳统计（纯引擎内状态）。"""

    guard_resonance_ready_round: int = 0
    guard_resonance_consumed: bool = False
    defend_resonance_ready_round: int = 0
    contribution_value: int = 0
    trigger_count: int = 0
    resonance_count: int = 0


@dataclass(frozen=True, slots=True)
class ShieldGrant:
    """一次授盾的最终容量，以及条目挂上之后才提交的法宝、赛季印与次轮共鸣贡献。"""

    value: float
    artifact_indexes: tuple[int, ...] = ()
    seal_gain: int = 0
    next_round_gain: int = 0


class EquipmentBattleEffects:
    """管理单场战斗内装备词条、法宝触发次数、护盾吸收与吸血效果。"""

    def __init__(self, engine: TurnEngine):
        self.engine = engine
        self._extra_bonuses: dict[int, ActorCombatBonus] = {}
        self._next_shield_buff_id: int = 1 << 40
        self._season_seal_runtime: dict[int, SeasonSealRuntimeState] = {}
        self.pending_mystic_extend_caster_id: int = 0
        self.pending_mystic_extend_target_id: int = 0
        self.pending_mystic_extend_skill_id: int = 0
        self.pending_mystic_extend_bonus_rounds: int = 0
        self.active_next_round_boost_caster_id: int = 0
        self.active_next_round_boost_kind: int = 0
        self.active_next_round_boost_pct: int = 0
        self.active_next_round_boost_extra: int = 0

    def season_seal_runtime(self, actor_id: int) -> SeasonSealRuntimeState:
        rt = self._season_seal_runtime.get(actor_id)
        if rt is None:
            rt = SeasonSealRuntimeState()
            self._season_seal_runtime[actor_id] = rt
        return rt

    def find_season_seal_runtime(self, actor_id: int) -> SeasonSealRuntimeState | None:
        return self._season_seal_runtime.get(actor_id)

    def clear_season_seal_runtime(self, actor_id: int) -> None:
        self._season_seal_runtime.pop(actor_id, None)

    def record_season_seal_use(self, actor_id: int, value: int) -> None:
        rt = self.season_seal_runtime(actor_id)
        rt.trigger_count += 1
        rt.contribution_value = min(U64_MAX, rt.contribution_value + max(0, int(value)))

    def is_shield_entry(self, entry: Message) -> bool:
        """仍有余量的护盾。法力盾、分担等配置化条目同样写 `remaining_capacity`，不能只看余量。"""
        if entry.remaining_capacity <= 0:
            return False
        row = self.engine.effects.rules.get(entry.buff_table_id)
        return row is None or row.battle_op in (BattleEffectOp.NONE, BattleEffectOp.SHIELD)

    def has_any_regular_shield(self, target: Message) -> bool:
        rules = self.engine.effects.rules
        return any(
            self.is_shield_entry(entry)
            and ((row := rules.get(entry.buff_table_id)) is None or row.hit_limit == 0)
            for entry in target.buffs
        )

    def clear_pending_mystic_extend(self) -> None:
        self.pending_mystic_extend_caster_id = 0
        self.pending_mystic_extend_target_id = 0
        self.pending_mystic_extend_skill_id = 0
        self.pending_mystic_extend_bonus_rounds = 0

    def defend_mana_discount_resonance_pct(self, actor: Message, skill_id: int, round_index: int) -> int:
        if (
            actor.actor_type != _ACTOR_PLAYER
            or not actor.HasField("equipment_effects")
            or not actor.equipment_effects.HasField("season_seal")
        ):
            return 0
        seal = actor.equipment_effects.season_seal
        if (
            int(getattr(seal, "resonance_kind", 0)) != SeasonBattleRules.RESONANCE_DEFEND_MANA_DISCOUNT
            or int(getattr(seal, "resonance_skill_id", 0)) != skill_id
            or int(getattr(seal, "resonance_param", 0)) <= 0
        ):
            return 0
        rt = self._season_seal_runtime.get(actor.actor_id)
        return int(seal.resonance_param) if (rt is not None and rt.defend_resonance_ready_round == round_index) else 0

    def is_defend_breath_resonance_ready(self, actor: Message, skill_id: int, round_index: int) -> bool:
        return self.defend_mana_discount_resonance_pct(actor, skill_id, round_index) > 0

    def emit_season_resonance(
        self,
        actor: Message,
        target_id: int,
        resonance_effect_id: int,
        value: int,
        turn: Message,
        group: int,
    ) -> None:
        if not actor.HasField("equipment_effects") or not actor.equipment_effects.HasField("season_seal"):
            return
        seal = actor.equipment_effects.season_seal
        rt = self.season_seal_runtime(actor.actor_id)
        rt.resonance_count += 1
        turn.events.add(
            event_type=_EVENT_ARTIFACT,
            source_id=actor.actor_id,
            target_id=target_id,
            group_id=group,
            artifact_item_id=0,
            artifact_effect_id=resonance_effect_id,
            season_seal_id=seal.seal_id,
            value=value,
            success=True,
        )
        if resonance_effect_id > SeasonBattleRules.RESONANCE_EVENT_BASE:
            self.engine.trial_tracker.record_season_resonance(
                actor, resonance_effect_id - SeasonBattleRules.RESONANCE_EVENT_BASE
            )

    def set_actor_bonus(
        self,
        actor_id: int,
        *,
        damage_bonus_bps: int = 0,
        damage_reduction_bps: int = 0,
        lifesteal_bps: int = 0,
        battle_start_shield: int = 0,
    ) -> None:
        """为指定单位注册额外的战斗修正（伤害加成/减伤/吸血/开局护盾）。"""
        self._extra_bonuses[actor_id] = ActorCombatBonus(
            damage_bonus_bps=max(0, min(10_000, damage_bonus_bps)),
            damage_reduction_bps=max(0, min(10_000, damage_reduction_bps)),
            lifesteal_bps=max(0, min(10_000, lifesteal_bps)),
            battle_start_shield=max(0, battle_start_shield),
        )
        actor = self.engine.actors.get(actor_id)
        if actor is not None and battle_start_shield > 0:
            self.grant_shield(actor, float(battle_start_shield))

    def actor_bonus(self, actor_id: int) -> ActorCombatBonus | None:
        """获取指定单位的额外战斗修正。"""
        return self._extra_bonuses.get(actor_id)

    @staticmethod
    def _bounded_map(values: Mapping[int, int], max_key: int, max_value: int) -> bool:
        return all(1 <= key <= max_key and 0 <= val <= max_value for key, val in values.items())

    @staticmethod
    def _artifact_state(actor: Message, item_id: int) -> Message | None:
        for state in actor.artifact_states:
            if state.item_id == item_id:
                return state
        return None

    def initialize_equipment(self, actor: Message, effects: Message) -> bool:
        """校验并初始化角色装备快照与法宝次数状态（对照 `InitializeEquipment`）。"""
        if (
            effects.physical_attack_bps > maximum_effective_source_bps(1)
            or effects.magic_attack_bps > maximum_effective_source_bps(2)
            or effects.max_health_bps > maximum_effective_source_bps(3)
            or effects.speed_bps > maximum_effective_source_bps(4)
            or effects.outgoing_heal_bps > maximum_effective_source_bps(5)
            or effects.shield_capacity_bps > maximum_effective_source_bps(6)
            or effects.physical_crit_bps > maximum_effective_source_bps(7)
            or effects.magic_crit_bps > maximum_effective_source_bps(8)
            or effects.physical_resist_bps > maximum_effective_source_bps(9)
            or effects.magic_resist_bps > maximum_effective_source_bps(10)
            or not self._bounded_map(effects.ailment_hit_bps, 7, maximum_effective_source_bps(11))
            or not self._bounded_map(effects.ailment_resist_bps, 7, maximum_effective_source_bps(12))
            or not self._bounded_map(effects.mana_reduction_bps, 12, maximum_effective_source_bps(13))
            or len(effects.artifacts) > MAX_ARTIFACT_SLOTS
            or effects.season_max_health_bps > SeasonBattleRules.HARD_STAT_CAP_BPS
            or effects.season_defense_bps > SeasonBattleRules.HARD_STAT_CAP_BPS
        ):
            _LOG.warning("rejected equipment effects snapshot due to cap violation actor_id=%s", actor.actor_id)
            return False

        if effects.HasField("season_seal"):
            seal = effects.season_seal
            if not SeasonBattleRules.valid_seal_definition(
                seal.season_id,
                seal.seal_id,
                seal.effect_id,
                seal.bonus_bps,
                seal.cap_bps,
                seal.per_round_limit,
                seal.battle_limit,
                seal.active_rounds,
                seal.health_threshold_bps,
                int(getattr(seal, "resonance_skill_id", 0)),
                int(getattr(seal, "resonance_kind", 0)),
                int(getattr(seal, "resonance_param", 0)),
            ):
                _LOG.warning("rejected invalid season seal in equipment effects actor_id=%s", actor.actor_id)
                return False

        seen_items: set[int] = set()
        for source in effects.artifacts:
            if (
                source.item_id == 0
                or source.item_id >= _ENGINE_ACTOR_FLAG
                or source.item_id in seen_items
                or not valid_artifact_definition(
                    source.effect_id,
                    source.bonus_bps,
                    source.cap_bps,
                    source.per_round_limit,
                    source.battle_limit,
                    source.active_rounds,
                    source.health_threshold_bps,
                )
            ):
                _LOG.warning(
                    "rejected invalid artifact source actor_id=%s item_id=%s effect_id=%s",
                    actor.actor_id,
                    source.item_id,
                    source.effect_id,
                )
                return False
            seen_items.add(source.item_id)

        actor.equipment_effects.CopyFrom(effects)
        if not PetAndSupportEffects.valid_equipment_sources(actor.equipment_effects):
            actor.equipment_effects.support_sources_complete = False
            actor.equipment_effects.ClearField("support_sources")

        # 按 item_id 升序冻结法宝顺序并初始化局内触发状态
        sorted_artifacts = sorted(
            (type(src).FromString(src.SerializeToString()) for src in actor.equipment_effects.artifacts),
            key=lambda src: src.item_id,
        )
        actor.equipment_effects.ClearField("artifacts")
        actor.equipment_effects.artifacts.extend(sorted_artifacts)
        actor.ClearField("artifact_states")
        for source in actor.equipment_effects.artifacts:
            actor.artifact_states.add(item_id=source.item_id)
        actor.ClearField("season_seal_state")

        # 气血、攻击、速度、防御的万分比在人物面板里已经乘过，这里只冻结开局上限。
        actor.entry_max_health = actor.max_health
        actor.entry_max_mana = actor.max_mana
        return True

    def crit_bonus(self, actor: Message, damage_kind: int) -> float:
        """返回装备暴击万分比折算的暴击率增量。"""
        if not actor.HasField("equipment_effects"):
            return 0.0
        if damage_kind == _DAMAGE_PHYSICAL:
            return actor.equipment_effects.physical_crit_bps / 10_000.0
        if damage_kind == _DAMAGE_MAGIC:
            return actor.equipment_effects.magic_crit_bps / 10_000.0
        return 0.0

    def apply_equipment_resist(
        self,
        target: Message,
        damage: float,
        damage_kind: int,
        effective_armor: int,
        effective_defense: int,
    ) -> float:
        """按 C++ `DamageBeforeCriticalRoll` 口径叠加装备物理/法术抗性万分比；护甲与防御都是穿透后的值。"""
        if damage <= 0.0 or not target.HasField("equipment_effects"):
            return damage
        equip_resist = (
            target.equipment_effects.physical_resist_bps
            if damage_kind == _DAMAGE_PHYSICAL
            else target.equipment_effects.magic_resist_bps
            if damage_kind == _DAMAGE_MAGIC
            else 0
        )
        if equip_resist <= 0:
            return damage
        resist_bonus = (
            target.combat.physical_resist
            if damage_kind == _DAMAGE_PHYSICAL
            else target.combat.magic_resist
            if damage_kind == _DAMAGE_MAGIC
            else 0
        )
        legacy_resist = min(U64_MAX, target.attributes.resistance + resist_bonus)
        orig_ratio = received_ratio(effective_armor, effective_defense, float(legacy_resist) * 100.0, target.level)
        if orig_ratio <= 0.0:
            return damage
        new_ratio = received_ratio(
            effective_armor,
            effective_defense,
            float(legacy_resist) * 100.0 + float(equip_resist),
            target.level,
        )
        return damage * (new_ratio / orig_ratio)

    def discount_skill_mana(self, actor: Message, skill: BattleSkill, original_cost: int) -> int:
        """配置化技能按类别的装备减耗与耗蓝修正；旧技能与职业技能两样都不吃，原价返回（对照 `SkillManaCost`）。"""
        if skill.battle_model != 1:
            return original_cost
        reduction = -10_000.0 * self.engine.configured.modifier(actor, BattleModifier.MANA_COST)
        if actor.HasField("equipment_effects"):
            category = skill_mana_category(skill, self.engine.effects.rules)
            reduction += float(actor.equipment_effects.mana_reduction_bps.get(category, 0))
        return discount_mana(original_cost, reduction)

    def available_artifacts(self, actor: Message, effect_id: int, round_index: int) -> list[int]:
        """返回当前回合可用且匹配效果编号的法宝索引列表（按 item_id 升序）。"""
        if actor.actor_type != _ACTOR_PLAYER or not _active(actor) or not actor.HasField("equipment_effects"):
            return []
        sources = actor.equipment_effects.artifacts
        available: list[int] = []
        for idx, source in enumerate(sources):
            state = self._artifact_state(actor, source.item_id)
            if (
                state is None
                or source.effect_id != effect_id
                or (source.active_rounds > 0 and round_index > source.active_rounds)
                or (source.battle_limit > 0 and state.used_count >= source.battle_limit)
                or (
                    source.per_round_limit > 0
                    and state.last_trigger_round == round_index
                    and state.round_trigger_count >= source.per_round_limit
                )
            ):
                continue
            available.append(idx)
        available.sort(key=lambda i: sources[i].item_id)
        return available

    def use_artifact(
        self,
        actor: Message,
        index: int,
        target_id: int,
        value: int,
        round_index: int,
        turn: Message,
        group: int,
    ) -> None:
        """扣减一件法宝的局内触发次数并写入 `BATTLE_EVENT_ARTIFACT` 事件。"""
        source = actor.equipment_effects.artifacts[index]
        state = self._artifact_state(actor, source.item_id)
        if state is None:
            return
        state.used_count += 1
        state.round_trigger_count = state.round_trigger_count + 1 if state.last_trigger_round == round_index else 1
        state.last_trigger_round = round_index
        turn.events.add(
            event_type=_EVENT_ARTIFACT,
            source_id=actor.actor_id,
            target_id=target_id,
            group_id=group,
            artifact_item_id=source.item_id,
            artifact_effect_id=source.effect_id,
            value=value,
            success=True,
        )

    def on_defend(self, actor: Message, round_index: int, turn: Message, group: int) -> int:
        """执行防御指令时的法宝/赛季印回蓝（`effect_id == 7`，对照 `EquipmentDefend`）。"""
        if not actor.HasField("equipment_effects"):
            return 0
        before = actor.attributes.mana
        missing = max(0, actor.max_mana - before)
        entry_max_mana = actor.entry_max_mana or actor.max_mana
        total = 0
        for idx in self.available_artifacts(actor, 7, round_index):
            source = actor.equipment_effects.artifacts[idx]
            gain = min(missing - total, self.engine.water_resonance_mana_regen(
                actor, floor_bps(entry_max_mana, source.bonus_bps),
            ))
            if gain <= 0:
                continue
            total += gain
            self.use_artifact(actor, idx, actor.actor_id, gain, round_index, turn, group)
        if SeasonBattleRules.seal_available(actor, 7, round_index) and missing > total:
            seal = actor.equipment_effects.season_seal
            gain = min(missing - total, self.engine.water_resonance_mana_regen(
                actor, floor_bps(entry_max_mana, seal.bonus_bps),
            ))
            if gain > 0:
                total += gain
                SeasonBattleRules.use_seal(actor, actor.actor_id, gain, round_index, turn, group)
                self.record_season_seal_use(actor.actor_id, gain)
                if int(getattr(seal, "resonance_kind", 0)) in (
                    SeasonBattleRules.RESONANCE_DEFEND_MANA_DISCOUNT,
                    SeasonBattleRules.RESONANCE_DEFEND_SHIELD_BOOST,
                ):
                    self.season_seal_runtime(actor.actor_id).defend_resonance_ready_round = round_index + 1
        if total <= 0:
            return 0
        actor.attributes.mana = before + total
        turn.events.add(
            event_type=_EVENT_MANA,
            source_id=actor.actor_id,
            target_id=actor.actor_id,
            group_id=group,
            value=total,
            mana_delta=min(total, _I64_MAX),
            target_health_after=actor.attributes.health,
            target_mana_after=actor.attributes.mana,
        )
        return total

    def reduce_damage(
        self,
        source: Message,
        target: Message,
        damage: int,
        round_index: int,
        turn: Message,
        group: int,
        *,
        direct_or_pursuit_or_mirror: bool = True,
    ) -> int:
        """执行开局减伤法宝/赛季印（`effect_id == 6`）与额外减伤修正（对照 `EquipmentReduceDamage`）。"""
        if damage <= 0 or source.team_index == target.team_index or not direct_or_pursuit_or_mirror:
            return damage
        reduction = 0
        extra = self._extra_bonuses.get(target.actor_id)
        if extra is not None and extra.damage_reduction_bps > 0:
            reduction += min(damage - reduction, floor_bps(damage, extra.damage_reduction_bps))
        if target.HasField("equipment_effects"):
            entry_max_hp = target.entry_max_health or target.max_health
            for idx in self.available_artifacts(target, 6, round_index):
                artifact = target.equipment_effects.artifacts[idx]
                part = min(
                    damage - reduction,
                    floor_bps(damage, artifact.bonus_bps),
                    floor_bps(entry_max_hp, artifact.cap_bps),
                )
                if part <= 0:
                    continue
                reduction += part
                self.use_artifact(target, idx, target.actor_id, part, round_index, turn, group)
            if SeasonBattleRules.seal_available(target, 6, round_index) and damage > reduction:
                seal = target.equipment_effects.season_seal
                part = min(
                    damage - reduction,
                    floor_bps(damage, seal.bonus_bps),
                    floor_bps(entry_max_hp, seal.cap_bps),
                )
                if part > 0:
                    reduction += part
                    SeasonBattleRules.use_seal(target, target.actor_id, part, round_index, turn, group)
                    self.record_season_seal_use(target.actor_id, part)
                    if int(getattr(seal, "resonance_kind", 0)) in (
                        SeasonBattleRules.RESONANCE_GUARD_SHIELD_BOOST,
                        SeasonBattleRules.RESONANCE_GUARD_HEAL_BOOST,
                    ):
                        rt = self.season_seal_runtime(target.actor_id)
                        if not rt.guard_resonance_consumed:
                            rt.guard_resonance_ready_round = round_index + 1
        return max(0, damage - reduction)

    def compute_shield(
        self,
        caster: Message,
        base: float,
        round_index: int,
        *,
        use_artifacts: bool,
        caster_bonus: bool = True,
        allow_next_round_boost: bool = True,
    ) -> ShieldGrant:
        """算出护盾最终容量，不改状态；法宝、赛季印与次轮共鸣的贡献留给 `commit_shield` 提交。"""
        value = base
        artifact_indexes: list[int] = []
        seal_gain = 0
        if caster_bonus and caster.actor_type in (_ACTOR_PLAYER, _ACTOR_PET):
            bonus = self.engine.configured.modifier(caster, BattleModifier.OUTGOING_SHIELD)
            if caster.actor_type == _ACTOR_PET:
                bonus += PetAndSupportEffects.pet_shield_bonus(caster)
            elif caster.HasField("equipment_effects"):
                bonus += caster.equipment_effects.shield_capacity_bps / 10_000.0
                if use_artifacts:
                    for idx in self.available_artifacts(caster, 5, round_index):
                        step = caster.equipment_effects.artifacts[idx].bonus_bps / 10_000.0
                        if math.floor(base * (1.0 + bonus + step)) > math.floor(base * (1.0 + bonus)):
                            artifact_indexes.append(idx)
                        bonus += step
                    if SeasonBattleRules.seal_available(caster, 5, round_index):
                        before = math.floor(max(0.0, base * (1.0 + bonus)))
                        bonus += caster.equipment_effects.season_seal.bonus_bps / 10_000.0
                        seal_gain = max(0, math.floor(max(0.0, base * (1.0 + bonus))) - before)
            value = PetAndSupportEffects.apply_bonus(base, bonus)
        if getattr(self.engine, "active_leyline", 0) == TOURNAMENT_LEYLINE_WOOD:
            value *= 110.0 / 100.0
        season_shield_pct = SeasonBattleRules.shield_overload_bonus_pct(
            getattr(self.engine, "active_season_weekly_affix_id", 0),
        )
        if season_shield_pct > 0:
            value *= (100.0 + season_shield_pct) / 100.0
        support_bonus_pct = getattr(self.engine, "wuxing_support_bonus_pct", lambda _a: 0)(caster)
        if support_bonus_pct > 0:
            value *= (100.0 + support_bonus_pct) / 100.0
        if getattr(self.engine, "escalation_stacks", 0) > 0:
            value *= self.engine.escalation_support_pct / 100.0
        next_round_gain = 0
        if (
            allow_next_round_boost
            and self.active_next_round_boost_caster_id == caster.actor_id
            and self.active_next_round_boost_kind in (
                SeasonBattleRules.RESONANCE_GUARD_SHIELD_BOOST,
                SeasonBattleRules.RESONANCE_DEFEND_SHIELD_BOOST,
            )
            and self.active_next_round_boost_pct > 0
        ):
            before = PetAndSupportEffects.whole(value)
            value *= (100.0 + self.active_next_round_boost_pct) / 100.0
            next_round_gain = max(0, PetAndSupportEffects.whole(value) - before)
        return ShieldGrant(value, tuple(artifact_indexes), seal_gain, next_round_gain)

    def commit_shield(
        self,
        caster: Message,
        receiver: Message,
        grant: ShieldGrant,
        skill_id: int,
        round_index: int,
        turn: Message | None,
        group: int,
    ) -> None:
        """护盾条目挂上之后，提交授盾统计、法宝 5 / 赛季印次数与首盾回蓝共鸣。"""
        self.active_next_round_boost_extra = min(U64_MAX, self.active_next_round_boost_extra + grant.next_round_gain)
        owner_id = (
            caster.actor_id if caster.actor_type == _ACTOR_PLAYER
            else (caster.owner_player_id if caster.actor_type == _ACTOR_PET else 0)
        )
        if owner_id and hasattr(self.engine, "total_shield_granted_by_player"):
            self.engine.total_shield_granted_by_player[owner_id] = min(
                U64_MAX,
                self.engine.total_shield_granted_by_player.get(owner_id, 0) + PetAndSupportEffects.whole(grant.value),
            )
        mark_empowered = getattr(self.engine, "mark_wuxing_heal_shield_empowered", None)
        if callable(mark_empowered):
            mark_empowered(receiver)
        if turn is None:
            return
        for idx in grant.artifact_indexes:
            self.use_artifact(
                caster, idx, receiver.actor_id, caster.equipment_effects.artifacts[idx].bonus_bps,
                round_index, turn, group,
            )
        if grant.seal_gain <= 0 or not SeasonBattleRules.seal_available(caster, 5, round_index):
            return
        seal = caster.equipment_effects.season_seal
        SeasonBattleRules.use_seal(caster, receiver.actor_id, grant.seal_gain, round_index, turn, group)
        self.record_season_seal_use(caster.actor_id, grant.seal_gain)
        if (
            int(getattr(seal, "resonance_kind", 0)) == SeasonBattleRules.RESONANCE_FIRST_SHIELD_MANA
            and int(getattr(seal, "resonance_skill_id", 0)) == skill_id
            and int(getattr(seal, "resonance_param", 0)) > 0
        ):
            mana_before = caster.attributes.mana
            missing_mana = max(0, caster.max_mana - mana_before)
            entry_max_mana = caster.entry_max_mana or caster.max_mana
            gain = min(missing_mana, self.engine.water_resonance_mana_regen(
                caster, floor_bps(entry_max_mana, int(seal.resonance_param)),
            ))
            if gain > 0:
                caster.attributes.mana = mana_before + gain
                turn.events.add(
                    event_type=_EVENT_MANA,
                    source_id=caster.actor_id,
                    target_id=caster.actor_id,
                    group_id=group,
                    skill_table_id=skill_id,
                    value=gain,
                    mana_delta=min(gain, _I64_MAX),
                    target_health_after=caster.attributes.health,
                    target_mana_after=caster.attributes.mana,
                )
                self.emit_season_resonance(
                    caster,
                    caster.actor_id,
                    SeasonBattleRules.RESONANCE_EVENT_FIRST_SHIELD_MANA,
                    gain,
                    turn,
                    group,
                )

    def grant_shield(
        self,
        actor: Message,
        base_capacity: float,
        *,
        source: Message | None = None,
        buff_table_id: int = 0,
        remain_rounds: int = 0,
        round_index: int = 1,
        turn: Message | None = None,
        group: int = 0,
        commit_artifacts: bool = False,
        skill_id: int = 0,
    ) -> int:
        """不经技能效果直接附加一枚独立容量护盾（开局盾与外部授盾），返回最终容量。"""
        caster = source if source is not None else actor
        grant = self.compute_shield(
            caster, base_capacity, round_index, use_artifacts=commit_artifacts and turn is not None,
        )
        capacity = PetAndSupportEffects.whole(grant.value)
        if capacity <= 0:
            return 0
        buff_id = self._next_shield_buff_id
        self._next_shield_buff_id += 1
        actor.buffs.add(
            buff_id=buff_id,
            buff_table_id=buff_table_id,
            caster_id=caster.actor_id,
            layer=1,
            remain_rounds=remain_rounds,
            remaining_capacity=capacity,
            snapshot_value=capacity,
        )
        self.commit_shield(caster, actor, grant, skill_id, round_index, turn, group)
        return capacity

    @staticmethod
    def _find_buff_index(actor: Message, buff_id: int) -> int:
        for idx, entry in enumerate(actor.buffs):
            if entry.buff_id == buff_id:
                return idx
        return -1

    def break_shields(
        self,
        source: Message,
        target: Message,
        damage: int,
        damage_kind: int,
        round_index: int,
        turn: Message,
        group: int,
        shield_ids: Sequence[int],
        *,
        skill_id: int = 0,
        paid_mana: int = 0,
    ) -> int:
        """执行破盾法宝/赛季印（`effect_id == 1` 物理削盾 / `2` 法术削盾，对照 `EquipmentBreakShields`）。"""
        if not _active(target) or damage <= 0 or not shield_ids or not source.HasField("equipment_effects"):
            return 0
        effect_id = 1 if damage_kind == _DAMAGE_PHYSICAL else 2 if damage_kind == _DAMAGE_MAGIC else 0
        if effect_id == 0:
            return 0
        accumulated = 0
        total_removed = 0

        def _strip_with(bonus_bps: int, *, artifact_item_id: int, season_seal_id: int) -> int:
            nonlocal accumulated
            before = floor_bps(damage, accumulated)
            accumulated += bonus_bps
            left = floor_bps(damage, accumulated) - before
            removed = 0
            for buff_id in shield_ids:
                if left <= 0:
                    break
                idx = self._find_buff_index(target, buff_id)
                if idx < 0:
                    continue
                entry = target.buffs[idx]
                part = min(left, entry.remaining_capacity)
                if part <= 0:
                    continue
                left -= part
                removed += part
                entry.remaining_capacity -= part
                after = entry.remaining_capacity
                turn.events.add(
                    event_type=_EVENT_SHIELD,
                    source_id=source.actor_id,
                    target_id=target.actor_id,
                    group_id=group,
                    buff_table_id=entry.buff_table_id,
                    buff_instance_id=buff_id,
                    absorbed=part,
                    shield_after=after,
                    artifact_item_id=artifact_item_id,
                    artifact_effect_id=effect_id,
                    season_seal_id=season_seal_id,
                )
                if after == 0:
                    buff_table_id = entry.buff_table_id
                    caster_id = entry.caster_id
                    del target.buffs[idx]
                    turn.events.add(
                        event_type=_EVENT_BUFF_REMOVE,
                        source_id=caster_id,
                        target_id=target.actor_id,
                        buff_table_id=buff_table_id,
                        buff_instance_id=buff_id,
                        group_id=group,
                    )
            return removed

        for idx in self.available_artifacts(source, effect_id, round_index):
            artifact = source.equipment_effects.artifacts[idx]
            removed = _strip_with(artifact.bonus_bps, artifact_item_id=artifact.item_id, season_seal_id=0)
            if removed > 0:
                total_removed += removed
                self.use_artifact(source, idx, target.actor_id, removed, round_index, turn, group)
                self.engine.trial_tracker.record_shield_break(source)

        if SeasonBattleRules.seal_available(source, effect_id, round_index):
            seal = source.equipment_effects.season_seal
            removed = _strip_with(seal.bonus_bps, artifact_item_id=0, season_seal_id=seal.seal_id)
            if removed > 0:
                total_removed += removed
                SeasonBattleRules.use_seal(source, target.actor_id, removed, round_index, turn, group)
                self.record_season_seal_use(source.actor_id, removed)
                self.engine.trial_tracker.record_shield_break(source)
                res_kind = int(getattr(seal, "resonance_kind", 0))
                res_skill = int(getattr(seal, "resonance_skill_id", 0))
                res_param = int(getattr(seal, "resonance_param", 0))
                if res_skill == skill_id and res_param > 0:
                    if (
                        res_kind == SeasonBattleRules.RESONANCE_SHARP_MANA_REFUND
                        and not self.has_any_regular_shield(target)
                    ):
                        mana_before = source.attributes.mana
                        missing_mana = max(0, source.max_mana - mana_before)
                        refund = min(missing_mana, SeasonBattleRules.compute_mana_pct_ceil(paid_mana, res_param))
                        if refund > 0:
                            source.attributes.mana = mana_before + refund
                            turn.events.add(
                                event_type=_EVENT_MANA,
                                source_id=source.actor_id,
                                target_id=source.actor_id,
                                group_id=group,
                                skill_table_id=skill_id,
                                value=refund,
                                mana_delta=min(refund, _I64_MAX),
                                target_health_after=source.attributes.health,
                                target_mana_after=source.attributes.mana,
                            )
                            self.emit_season_resonance(
                                source,
                                source.actor_id,
                                SeasonBattleRules.RESONANCE_EVENT_SHARP_MANA_REFUND,
                                refund,
                                turn,
                                group,
                            )
                    elif res_kind == SeasonBattleRules.RESONANCE_BREAK_EXTEND_DEBUFF:
                        self.pending_mystic_extend_caster_id = source.actor_id
                        self.pending_mystic_extend_target_id = target.actor_id
                        self.pending_mystic_extend_skill_id = skill_id
                        self.pending_mystic_extend_bonus_rounds = res_param

        return total_removed

    def apply_lifesteal(self, source: Message, dealt: int, turn: Message, group: int) -> int:
        """按已注册的吸血万分比对出手方进行气血回复并产出 `BATTLE_EVENT_HEAL`。"""
        if dealt <= 0 or not _active(source):
            return 0
        extra = self._extra_bonuses.get(source.actor_id)
        if extra is None or extra.lifesteal_bps <= 0:
            return 0
        healed = landed_heal(source, float(floor_bps(dealt, extra.lifesteal_bps)))
        if healed <= 0:
            return 0
        source.attributes.health += healed
        turn.events.add(
            event_type=_EVENT_HEAL,
            source_id=source.actor_id,
            target_id=source.actor_id,
            group_id=group,
            value=healed,
            target_health_after=source.attributes.health,
            target_mana_after=source.attributes.mana,
        )
        return healed

    def roll_ailment_with_equipment(
        self,
        caster: Message,
        target: Message,
        base_chance: float,
        ailment_kind: int,
        buff_table_id: int,
        round_index: int,
        turn: Message,
        group: int,
        *,
        is_primary: bool = True,
        is_normal: bool = True,
        chance_factor: float = 1.0,
        hit_index: int = 0,
    ) -> bool:
        """执行含装备命中/抗性、法宝 3（控场回响）与法宝 8（清心防控制）的异常命中判定。

        `is_normal` 为假表示不是技能直接施加（追击、触发、复制等），不消耗清心；
        `chance_factor` 是控制递减与对人战控制的倍率，乘在命中率上下限之后。
        """
        if not 1 <= ailment_kind <= 7 or not math.isfinite(base_chance) or base_chance <= 0.0:
            return False
        hit = PetAndSupportEffects.pet_hit_bps(caster, ailment_kind)
        if caster.HasField("equipment_effects"):
            hit += float(caster.equipment_effects.ailment_hit_bps.get(ailment_kind, 0))

        resist = PetAndSupportEffects.pet_resist_bps(target, ailment_kind)
        if target.HasField("equipment_effects"):
            resist += float(target.equipment_effects.ailment_resist_bps.get(ailment_kind, 0))
        combat = target.combat
        if ailment_kind == 7:
            resist += 100.0 * combat.resist_poison
        elif ailment_kind == 6:
            resist += 100.0 * combat.resist_freeze
        elif ailment_kind == 5:
            resist += 100.0 * combat.resist_sleep
        elif ailment_kind == 4:
            resist += 100.0 * combat.resist_confusion
        else:
            resist += 100.0 * combat.resist_forget
        if ailment_kind in (4, 5):
            resist += 10_000.0 * self.engine.configured.modifier(target, BattleModifier.CONTROL_RESIST)
        if 1 <= ailment_kind <= 6:
            resist += 10_000.0 * self.engine.configured.modifier(target, BattleModifier.ALL_CONTROL_RESIST)
        if getattr(self.engine, "active_leyline", 0) == TOURNAMENT_LEYLINE_WATER:
            resist += 800.0
        wuxing_ctrl_resist = getattr(self.engine, "wuxing_control_resist_pct", lambda _a: 0)(target)
        if wuxing_ctrl_resist > 0:
            resist += 100.0 * wuxing_ctrl_resist

        consumed_echo = False
        if is_primary and caster.HasField("equipment_effects"):
            for source in caster.equipment_effects.artifacts:
                state = self._artifact_state(caster, source.item_id)
                if (
                    source.effect_id == 3
                    and state is not None
                    and state.pending_round == round_index
                    and state.pending_ailment_kind == ailment_kind
                ):
                    hit += float(source.bonus_bps)
                    state.ClearField("pending_ailment_kind")
                    state.ClearField("pending_round")
                    consumed_echo = True

        if is_normal and ailment_kind <= 6 and target.HasField("equipment_effects"):
            for idx in self.available_artifacts(target, 8, round_index):
                bonus = target.equipment_effects.artifacts[idx].bonus_bps
                resist += float(bonus)
                self.use_artifact(target, idx, target.actor_id, bonus, round_index, turn, group)
                self.engine.trial_tracker.record_anti_control_or_season_skill(target)

        chance = ailment_chance(
            base_chance,
            hit,
            resist,
            100.0 * combat.resist_all_ailment,
            100.0 * caster.combat.ignore_ailment_resist,
            poison=(ailment_kind == 7),
        ) * chance_factor
        success = chance > 0.0 and self.engine.rng.unit() < chance
        if not success:
            turn.events.add(
                event_type=_EVENT_RESIST,
                source_id=caster.actor_id,
                target_id=target.actor_id,
                buff_table_id=buff_table_id,
                group_id=group,
                hit_index=hit_index,
            )
            if is_primary and not consumed_echo and caster.HasField("equipment_effects"):
                for idx in self.available_artifacts(caster, 3, round_index):
                    source = caster.equipment_effects.artifacts[idx]
                    state = self._artifact_state(caster, source.item_id)
                    if state is None or state.pending_round != 0:
                        continue
                    state.pending_ailment_kind = ailment_kind
                    state.pending_round = round_index + 1
                    self.use_artifact(caster, idx, caster.actor_id, ailment_kind, round_index, turn, group)
        return success

    @staticmethod
    def clear_pending_echoes_on_death(target: Message) -> None:
        """单位阵亡时清除待用控场回响，但不重置已消耗次数（对照 `HandleDeath`）。"""
        for state in target.artifact_states:
            state.ClearField("pending_ailment_kind")
            state.ClearField("pending_round")


# ---------------------------------------------------------------------------
# 5. 副本怪物战术 AI（对照 dungeon_monster_ai.h / dungeon_monster_ai.cpp / monster_utility_ai.h）
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class LinearUtilityModel:
    """定点整数线性效用打分模型（零浮点误差，跨语言逐位一致）。"""

    weights: tuple[int, ...] = (0,) * MONSTER_FEATURE_COUNT
    bias: int = 0

    def score(self, features: Sequence[int]) -> int:
        """计算特征向量的定点整数效用得分。"""
        total = self.bias * UTILITY_SCALE
        for weight, value in zip(self.weights, features):
            total += weight * value
        return total


@dataclass(frozen=True, slots=True)
class PairwiseTrainingSample:
    """成对排序偏好训练样本：`chosen` 优于 `rejected`。"""

    chosen: tuple[int, ...]
    rejected: tuple[int, ...]
    sample_weight: float = 1.0


@dataclass(frozen=True, slots=True)
class PairwiseTrainConfig:
    """成对逻辑回归训练超参数（与 C++ `PairwiseTrainConfig` 一致）。"""

    epochs: int = 200
    learning_rate: float = 0.25
    l2_regularization: float = 0.001
    max_abs_weight: float = 20.0


def train_pairwise_linear_model(
    samples: Sequence[PairwiseTrainingSample],
    config: PairwiseTrainConfig | None = None,
) -> LinearUtilityModel:
    """使用确定性全批量梯度下降训练并量化定点线性效用模型（对照 `TrainPairwiseLinearModel`）。"""
    cfg = config or PairwiseTrainConfig()
    if not samples or cfg.epochs <= 0:
        return LinearUtilityModel()
    feature_count = len(samples[0].chosen)
    inv_scale = 1.0 / float(UTILITY_SCALE)
    weights = [0.0] * feature_count

    for _ in range(cfg.epochs):
        grad = [0.0] * feature_count
        total_weight = 0.0
        for sample in samples:
            if sample.sample_weight <= 0.0:
                continue
            margin = 0.0
            for i in range(feature_count):
                diff = float(sample.chosen[i] - sample.rejected[i]) * inv_scale
                margin += weights[i] * diff
            if margin >= 0.0:
                exp_neg = math.exp(-margin)
                prob_wrong = exp_neg / (1.0 + exp_neg)
            else:
                prob_wrong = 1.0 / (1.0 + math.exp(margin))
            factor = sample.sample_weight * prob_wrong
            for i in range(feature_count):
                diff = float(sample.chosen[i] - sample.rejected[i]) * inv_scale
                grad[i] -= factor * diff
            total_weight += sample.sample_weight
        if total_weight <= 0.0:
            break
        for i in range(feature_count):
            g = (grad[i] / total_weight) + cfg.l2_regularization * weights[i]
            updated = weights[i] - cfg.learning_rate * g
            weights[i] = max(-cfg.max_abs_weight, min(cfg.max_abs_weight, updated))

    quantized = tuple(int(math.floor(w * UTILITY_SCALE + 0.5)) if w >= 0 else -int(math.floor(-w * UTILITY_SCALE + 0.5)) for w in weights)
    return LinearUtilityModel(weights=quantized)


MAX_DIRECTOR_WEIGHT_DELTA = 4000
MIN_DIRECTOR_TTL_ROUNDS = 1
MAX_DIRECTOR_TTL_ROUNDS = 5
MAX_DIRECTOR_CALLOUT_BYTES = 96

_CONTROL_OVERLAP_PENALTY_WEIGHT = 3500
_PREFERRED_TARGET_BONUS_WEIGHT = 3000
_OVER_FOCUS_PENALTY_WEIGHT = 1800
_HUMAN_IMPERFECTION_HASH_SALT = 0x48554D414E414931
_U64_MASK = 0xFFFFFFFFFFFFFFFF


class MonsterAiArchetype(IntEnum):
    """5 种差异化类玩家性格画像（与 C++ `MonsterAiArchetype` / Java `Archetype` 逐项对齐）。"""

    BALANCED = 0
    ASSASSIN = 1
    DISRUPTOR = 2
    TACTICIAN = 3
    BERSERKER = 4


_ARCHETYPE_WIRE_NAMES: dict[MonsterAiArchetype, str] = {
    MonsterAiArchetype.BALANCED: "balanced",
    MonsterAiArchetype.ASSASSIN: "assassin",
    MonsterAiArchetype.DISRUPTOR: "disruptor",
    MonsterAiArchetype.TACTICIAN: "tactician",
    MonsterAiArchetype.BERSERKER: "berserker",
}


def monster_ai_archetype_name(archetype: MonsterAiArchetype) -> str:
    return _ARCHETYPE_WIRE_NAMES.get(archetype, "balanced")


class MonsterAiStance(IntEnum):
    """慢脑导演下发的宏观战术姿态（与 C++ `MonsterAiStance` 逐项对齐）。"""

    NONE = 0
    HUNT_HEALER = 1
    BURST_LOW_HP = 2
    DISRUPT_CARRY = 3
    FORTIFY = 4
    PRESSURE_ALL = 5


_STANCE_WIRE_NAMES: dict[MonsterAiStance, str] = {
    MonsterAiStance.NONE: "none",
    MonsterAiStance.HUNT_HEALER: "hunt_healer",
    MonsterAiStance.BURST_LOW_HP: "burst_low_hp",
    MonsterAiStance.DISRUPT_CARRY: "disrupt_carry",
    MonsterAiStance.FORTIFY: "fortify",
    MonsterAiStance.PRESSURE_ALL: "pressure_all",
}
_STANCE_BY_NAME: dict[str, MonsterAiStance] = {v: k for k, v in _STANCE_WIRE_NAMES.items()}


def monster_ai_stance_name(stance: MonsterAiStance) -> str:
    return _STANCE_WIRE_NAMES.get(stance, "none")


def parse_monster_ai_stance(text: str | None) -> MonsterAiStance | None:
    if not text:
        return None
    return _STANCE_BY_NAME.get(text.strip().lower())


def boss_phase_name(phase: BossPhaseId) -> str:
    return {
        BossPhaseId.ROOT: "root",
        BossPhaseId.COMBAT: "combat",
        BossPhaseId.OPENING: "opening",
        BossPhaseId.ENRAGE: "enrage",
        BossPhaseId.DESPERATE: "desperate",
        BossPhaseId.DEAD: "dead",
    }.get(phase, "opening")


@dataclass(frozen=True, slots=True)
class MonsterAiDirectorDirective:
    """慢脑导演下发的纯值策略指令（不可变、可回放、零网络）。"""

    issued_round: int = 0
    expected_phase: int = 0
    ttl_rounds: int = 2
    stance: MonsterAiStance = MonsterAiStance.NONE
    preferred_target_id: int = 0
    focus_low_hp_delta: int = 0
    focus_healer_delta: int = 0
    focus_threat_delta: int = 0
    skill_bias_delta: int = 0
    defend_bias_delta: int = 0
    callout: str = ""


@dataclass(frozen=True, slots=True)
class EnemyTargetTacticalDigest:
    """发给慢脑导演的脱敏敌方目标态势摘要。"""

    actor_id: int
    is_player: bool
    hp_permyriad: int
    controlled: bool
    defend_streak: int
    healer_score: int
    damage_score: int


@dataclass(frozen=True, slots=True)
class MonsterAiTacticalSummary:
    """发给慢脑导演的脱敏公开局势摘要（绝不泄露玩家装备概率或秘密冷却）。"""

    battle_id: int
    round_index: int
    boss_actor_id: int
    boss_table_id: int
    boss_phase: BossPhaseId
    boss_hp_permyriad: int
    boss_archetype: MonsterAiArchetype
    alive_monster_count: int
    alive_enemy_count: int
    active_stance: MonsterAiStance
    boss_skill_ids: tuple[int, ...] = ()
    enemies: tuple[EnemyTargetTacticalDigest, ...] = ()


def sanitize_director_callout(raw: str | None, max_bytes: int = MAX_DIRECTOR_CALLOUT_BYTES) -> str:
    """清洗并按 UTF-8 码点边界安全截断战术喊话文本（与 C++ `SanitizeDirectorCallout` 同口径）。"""
    if not raw or max_bytes <= 0:
        return ""
    out: list[str] = []
    last_space = True
    for ch in raw:
        if ch in ("\r", "\n", "\t", " "):
            if not last_space:
                out.append(" ")
                last_space = True
            continue
        code = ord(ch)
        if code < 0x20 or code == 0x7F:
            continue
        out.append(ch)
        last_space = False
    trimmed = "".join(out).rstrip(" ")
    encoded = trimmed.encode("utf-8")
    if len(encoded) <= max_bytes:
        return trimmed
    cut = max_bytes
    while cut > 0 and (encoded[cut] & 0xC0) == 0x80:
        cut -= 1
    return encoded[:cut].decode("utf-8").rstrip(" ")


def _clamp_int(val: int, lo: int, hi: int) -> int:
    return lo if val < lo else (hi if val > hi else val)


def sanitize_and_clamp_directive(raw: MonsterAiDirectorDirective) -> MonsterAiDirectorDirective:
    """对慢脑传入指令执行严格清洗与硬限幅（幂等纯函数）。"""
    ttl = _clamp_int(int(raw.ttl_rounds), MIN_DIRECTOR_TTL_ROUNDS, MAX_DIRECTOR_TTL_ROUNDS)
    try:
        stance = MonsterAiStance(int(raw.stance))
    except (ValueError, TypeError):
        stance = MonsterAiStance.NONE
    return MonsterAiDirectorDirective(
        issued_round=max(0, int(raw.issued_round)),
        expected_phase=max(0, int(raw.expected_phase)),
        ttl_rounds=ttl,
        stance=stance,
        preferred_target_id=max(0, int(raw.preferred_target_id)),
        focus_low_hp_delta=_clamp_int(int(raw.focus_low_hp_delta), -MAX_DIRECTOR_WEIGHT_DELTA, MAX_DIRECTOR_WEIGHT_DELTA),
        focus_healer_delta=_clamp_int(int(raw.focus_healer_delta), -MAX_DIRECTOR_WEIGHT_DELTA, MAX_DIRECTOR_WEIGHT_DELTA),
        focus_threat_delta=_clamp_int(int(raw.focus_threat_delta), -MAX_DIRECTOR_WEIGHT_DELTA, MAX_DIRECTOR_WEIGHT_DELTA),
        skill_bias_delta=_clamp_int(int(raw.skill_bias_delta), -MAX_DIRECTOR_WEIGHT_DELTA, MAX_DIRECTOR_WEIGHT_DELTA),
        defend_bias_delta=_clamp_int(int(raw.defend_bias_delta), -MAX_DIRECTOR_WEIGHT_DELTA, MAX_DIRECTOR_WEIGHT_DELTA),
        callout=sanitize_director_callout(raw.callout, MAX_DIRECTOR_CALLOUT_BYTES),
    )


def _splitmix64(x: int) -> int:
    x = (x + 0x9E3779B97F4A7C15) & _U64_MASK
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & _U64_MASK
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & _U64_MASK
    return (x ^ (x >> 31)) & _U64_MASK


@dataclass(frozen=True, slots=True)
class _ArchetypeSpec:
    enrage_hp_permyriad: int
    desperate_hp_permyriad: int
    emergency_defend_hp_permyriad: int
    defend_cooldown_rounds: int
    feature_weight_boosts: tuple[int, ...]
    human_imperfection_permyriad: int
    healer_hate_weight: int
    damage_threat_weight: int
    defend_counter_penalty: int
    focus_stickiness_bonus: int
    squad_assist_bonus: int
    repeat_skill_penalty: int
    lethal_bonus: int


_ARCHETYPE_SPECS: dict[MonsterAiArchetype, _ArchetypeSpec] = {
    MonsterAiArchetype.BALANCED: _ArchetypeSpec(
        6000, 3000, 2500, 3, (0, 0, 0, 0, 0, 0),
        1200, 2200, 1800, 1600, 1400, 1600, 1400, 3200,
    ),
    MonsterAiArchetype.ASSASSIN: _ArchetypeSpec(
        6500, 2800, 1800, 4, (2600, 400, 800, 600, 500, 1200),
        1000, 3000, 1600, 2000, 1800, 1400, 1200, 4500,
    ),
    MonsterAiArchetype.DISRUPTOR: _ArchetypeSpec(
        6200, 3200, 2600, 3, (-400, 2800, 2600, 1400, 400, 1000),
        1400, 2600, 2400, 1800, 1200, 1500, 1800, 2800,
    ),
    MonsterAiArchetype.TACTICIAN: _ArchetypeSpec(
        6500, 3500, 3000, 3, (800, 1200, 1400, 800, 800, 1000),
        1500, 3200, 2600, 2800, 2000, 2400, 2200, 3600,
    ),
    MonsterAiArchetype.BERSERKER: _ArchetypeSpec(
        7000, 3500, 1200, 5, (1400, 0, 1200, 2200, 2000, 800),
        1800, 1400, 2200, 1000, 1200, 1200, 900, 3800,
    ),
}


@dataclass(frozen=True, slots=True)
class DungeonMonsterAiProfile:
    """副本怪物战术配置（兼容既有字段与类玩家性格/反套路/协同参数）。"""

    enrage_hp_permyriad: int = 6000
    desperate_hp_permyriad: int = 3000
    emergency_defend_hp_permyriad: int = 2500
    defend_cooldown_rounds: int = 3
    emergency_heal_hp_permyriad: int = 0
    monster_skill_ids: tuple[int, ...] = ()
    utility_model: LinearUtilityModel = field(default_factory=LinearUtilityModel)
    archetype: MonsterAiArchetype = MonsterAiArchetype.BALANCED
    human_imperfection_permyriad: int = 0
    healer_hate_weight: int = 0
    damage_threat_weight: int = 0
    defend_counter_penalty: int = 0
    focus_stickiness_bonus: int = 0
    squad_assist_bonus: int = 0
    repeat_skill_penalty: int = 0
    lethal_bonus: int = 0


_DEFAULT_TRAINING_SAMPLES: tuple[PairwiseTrainingSample, ...] = (
    PairwiseTrainingSample((8000, 10000, 8000, 10000, 5000, 10000), (1000, 0, 2000, 0, 0, 3000)),
    PairwiseTrainingSample((7500, 10000, 6000, 10000, 5000, 10000), (7500, 10000, 6000, 0, 5000, 10000)),
    PairwiseTrainingSample((9000, 10000, 5000, 0, 0, 10000), (1500, 10000, 5000, 0, 0, 10000)),
    PairwiseTrainingSample((4000, 10000, 9000, 10000, 5000, 10000), (4000, 0, 3000, 10000, 5000, 10000)),
    PairwiseTrainingSample((5000, 10000, 7000, 0, 0, 10000), (5000, 10000, 7000, 0, 0, 3000)),
    PairwiseTrainingSample((6500, 10000, 7500, 10000, 10000, 10000), (2000, 0, 4000, 0, 10000, 10000)),
    PairwiseTrainingSample((3000, 10000, 8500, 10000, 5000, 10000), (3000, 10000, 2000, 10000, 5000, 10000)),
    PairwiseTrainingSample((8500, 0, 6000, 10000, 10000, 10000), (1000, 10000, 2000, 0, 0, 3000)),
)


def build_trained_default_monster_ai_profile(
    *,
    monster_skill_ids: Sequence[int] = (),
    enrage_hp_permyriad: int = 6000,
    desperate_hp_permyriad: int = 3000,
    emergency_defend_hp_permyriad: int = 2500,
    defend_cooldown_rounds: int = 3,
    emergency_heal_hp_permyriad: int = 0,
) -> DungeonMonsterAiProfile:
    """构建内置默认副本怪物战术配置（对照 `BuildTrainedDefaultMonsterAiProfile`）。"""
    model = train_pairwise_linear_model(_DEFAULT_TRAINING_SAMPLES)
    return DungeonMonsterAiProfile(
        enrage_hp_permyriad=enrage_hp_permyriad,
        desperate_hp_permyriad=desperate_hp_permyriad,
        emergency_defend_hp_permyriad=emergency_defend_hp_permyriad,
        defend_cooldown_rounds=defend_cooldown_rounds,
        emergency_heal_hp_permyriad=emergency_heal_hp_permyriad,
        monster_skill_ids=tuple(monster_skill_ids),
        utility_model=model,
    )


def select_archetype_for_monster(monster_table_id: int, is_boss: bool) -> MonsterAiArchetype:
    """按怪物表 ID 与是否首领确定性分派性格画像（与 C++ / Java 逐项一致）。"""
    uid = int(monster_table_id) & 0xFFFFFFFF
    if is_boss:
        pool = (
            MonsterAiArchetype.TACTICIAN,
            MonsterAiArchetype.ASSASSIN,
            MonsterAiArchetype.DISRUPTOR,
            MonsterAiArchetype.BERSERKER,
        )
        return pool[uid % len(pool)]
    pool = (
        MonsterAiArchetype.BALANCED,
        MonsterAiArchetype.ASSASSIN,
        MonsterAiArchetype.DISRUPTOR,
        MonsterAiArchetype.TACTICIAN,
        MonsterAiArchetype.BERSERKER,
    )
    return pool[uid % len(pool)]


def build_archetype_monster_ai_profile(
    archetype: MonsterAiArchetype,
    *,
    monster_skill_ids: Sequence[int] = (),
    emergency_heal_hp_permyriad: int = 0,
) -> DungeonMonsterAiProfile:
    """按性格画像构造类玩家副本 AI 配置（与 C++ `BuildArchetypeMonsterAiProfile` 同权重）。"""
    spec = _ARCHETYPE_SPECS.get(archetype, _ARCHETYPE_SPECS[MonsterAiArchetype.BALANCED])
    base = build_trained_default_monster_ai_profile()
    boosted_weights = tuple(w + b for w, b in zip(base.utility_model.weights, spec.feature_weight_boosts))
    return DungeonMonsterAiProfile(
        enrage_hp_permyriad=spec.enrage_hp_permyriad,
        desperate_hp_permyriad=spec.desperate_hp_permyriad,
        emergency_defend_hp_permyriad=spec.emergency_defend_hp_permyriad,
        defend_cooldown_rounds=spec.defend_cooldown_rounds,
        emergency_heal_hp_permyriad=emergency_heal_hp_permyriad,
        monster_skill_ids=tuple(monster_skill_ids),
        utility_model=LinearUtilityModel(weights=boosted_weights, bias=base.utility_model.bias),
        archetype=archetype,
        human_imperfection_permyriad=spec.human_imperfection_permyriad,
        healer_hate_weight=spec.healer_hate_weight,
        damage_threat_weight=spec.damage_threat_weight,
        defend_counter_penalty=spec.defend_counter_penalty,
        focus_stickiness_bonus=spec.focus_stickiness_bonus,
        squad_assist_bonus=spec.squad_assist_bonus,
        repeat_skill_penalty=spec.repeat_skill_penalty,
        lethal_bonus=spec.lethal_bonus,
    )


def build_default_human_like_monster_ai_profile(
    monster_table_id: int,
    is_boss: bool,
    *,
    monster_skill_ids: Sequence[int] = (),
) -> DungeonMonsterAiProfile:
    return build_archetype_monster_ai_profile(
        select_archetype_for_monster(monster_table_id, is_boss),
        monster_skill_ids=monster_skill_ids,
    )


@dataclass(slots=True)
class _MonsterTargetMemory:
    recent_healing_done: int = 0
    recent_damage_done: int = 0
    defend_streak: int = 0


@dataclass(slots=True)
class _SquadBlackboard:
    squad_focus_target_id: int = 0
    planned_attackers_by_target: dict[int, int] = field(default_factory=dict)
    planned_control_targets: set[int] = field(default_factory=set)


@dataclass(frozen=True, slots=True)
class _DirectiveModifiers:
    low_hp_delta: int = 0
    healer_delta: int = 0
    threat_delta: int = 0
    uncontrolled_delta: int = 0
    skill_delta: int = 0
    defend_bias_delta: int = 0
    preferred_target_id: int = 0


def _build_directive_modifiers(directive: MonsterAiDirectorDirective | None) -> _DirectiveModifiers:
    if directive is None:
        return _DirectiveModifiers()
    stance_low_hp = 0
    stance_healer = 0
    stance_threat = 0
    stance_uncontrolled = 0
    stance_skill = 0
    stance_defend = 0
    if directive.stance == MonsterAiStance.HUNT_HEALER:
        stance_healer = 2500
    elif directive.stance == MonsterAiStance.BURST_LOW_HP:
        stance_low_hp = 2500
    elif directive.stance == MonsterAiStance.DISRUPT_CARRY:
        stance_threat = 2000
        stance_uncontrolled = 2000
    elif directive.stance == MonsterAiStance.FORTIFY:
        stance_defend = 1500
    elif directive.stance == MonsterAiStance.PRESSURE_ALL:
        stance_skill = 2000
    cap = MAX_DIRECTOR_WEIGHT_DELTA + 2500
    return _DirectiveModifiers(
        low_hp_delta=_clamp_int(stance_low_hp + directive.focus_low_hp_delta, -cap, cap),
        healer_delta=_clamp_int(stance_healer + directive.focus_healer_delta, -cap, cap),
        threat_delta=_clamp_int(stance_threat + directive.focus_threat_delta, -cap, cap),
        uncontrolled_delta=_clamp_int(stance_uncontrolled, -cap, cap),
        skill_delta=_clamp_int(stance_skill + directive.skill_bias_delta, -cap, cap),
        defend_bias_delta=_clamp_int(stance_defend + directive.defend_bias_delta, -cap, cap),
        preferred_target_id=directive.preferred_target_id,
    )


def _is_control_skill_rule(engine: TurnEngine, skill_id: int) -> bool:
    rule = engine.skills.rules.get(skill_id)
    if rule is None:
        return False
    for bid in rule.effects:
        buff_rule = engine.effects.rules.get(bid)
        if buff_rule is not None and buff_rule.buff_type in (STUN, SILENCE, FREEZE):
            return True
        if hasattr(engine, "_is_hard_control_buff") and engine._is_hard_control_buff(bid):
            return True
    return False


class DungeonMonsterAiController:
    """单只副本怪物的运行期 HFSM + 行为树 + 类玩家效用 AI 控制器（纯确定性，零主 RNG 消耗）。"""

    def __init__(self, profile: DungeonMonsterAiProfile):
        self.profile = profile
        self._phase: BossPhaseId = BossPhaseId.OPENING
        self.combat_enter_count: int = 1
        self.combat_exit_count: int = 0
        self._defend_cooldown_ready_round: int = 0
        self.last_focus_target_id: int = 0
        self._focus_sticky_rounds: int = 0
        self.last_skill_id: int = 0
        self._repeat_skill_streak: int = 0

    @property
    def current_phase(self) -> BossPhaseId:
        """返回当前 HFSM 叶阶段。"""
        return self._phase

    @property
    def in_combat(self) -> bool:
        """返回怪物是否仍处于 Combat 父状态。"""
        return self._phase in (BossPhaseId.OPENING, BossPhaseId.ENRAGE, BossPhaseId.DESPERATE)

    def notify_dead(self) -> None:
        """单位阵亡时切入 Dead 态并记录一次 Combat 退出。"""
        if self._phase != BossPhaseId.DEAD:
            if self.in_combat:
                self.combat_exit_count += 1
            self._phase = BossPhaseId.DEAD

    def _update_phase(self, self_hp_permyriad: int) -> None:
        if self._phase == BossPhaseId.OPENING:
            if self_hp_permyriad <= self.profile.desperate_hp_permyriad:
                self._phase = BossPhaseId.DESPERATE
            elif self_hp_permyriad <= self.profile.enrage_hp_permyriad:
                self._phase = BossPhaseId.ENRAGE
        elif self._phase == BossPhaseId.ENRAGE:
            if self_hp_permyriad <= self.profile.desperate_hp_permyriad:
                self._phase = BossPhaseId.DESPERATE

    def _record_chosen_action(self, chosen: Message) -> None:
        if chosen.target_id != 0:
            if chosen.target_id == self.last_focus_target_id:
                self._focus_sticky_rounds += 1
            else:
                self.last_focus_target_id = chosen.target_id
                self._focus_sticky_rounds = 1
        if chosen.action_type == _ACTION_SKILL and chosen.skill_table_id != 0:
            if chosen.skill_table_id == self.last_skill_id:
                self._repeat_skill_streak += 1
            else:
                self.last_skill_id = chosen.skill_table_id
                self._repeat_skill_streak = 1
        else:
            self.last_skill_id = 0
            self._repeat_skill_streak = 0

    def decide_action(
        self,
        engine: TurnEngine,
        actor: Message,
        *,
        memory_by_target: Mapping[int, _MonsterTargetMemory] | None = None,
        squad_blackboard: _SquadBlackboard | None = None,
        active_directive: MonsterAiDirectorDirective | None = None,
    ) -> Message | None:
        """推进 HFSM 阶段并执行反应式行为树，返回选定的合法行动（无候选返回 `None`）。"""
        if not _active(actor):
            self.notify_dead()
            return None

        if actor.max_health > 0:
            clamped_hp = min(actor.attributes.health, actor.max_health)
            self_hp_permyriad = (
                UTILITY_SCALE if clamped_hp == actor.max_health
                else (clamped_hp * UTILITY_SCALE) // actor.max_health
            )
        else:
            self_hp_permyriad = 0

        self._update_phase(self_hp_permyriad)
        mods = _build_directive_modifiers(active_directive)

        # 行为树分支 0（可选战术自愈）：低于急救血线且持有合法治疗技能时优先治疗最残血友方/自身
        if self.profile.emergency_heal_hp_permyriad > 0 and self_hp_permyriad <= self.profile.emergency_heal_hp_permyriad:
            heal_action = self._choose_heal_action(engine, actor)
            if heal_action is not None:
                self._record_chosen_action(heal_action)
                return heal_action

        # 行为树分支 1：绝境防御自保（Desperate 阶段 && HP <= 修正后阈值 && 防御冷却就绪）
        adjusted_defend_hp = _clamp_int(
            self.profile.emergency_defend_hp_permyriad + (mods.defend_bias_delta // 2),
            0,
            5000,
        )
        if (
            self._phase == BossPhaseId.DESPERATE
            and self_hp_permyriad <= adjusted_defend_hp
            and engine.round_index >= self._defend_cooldown_ready_round
        ):
            cooldown = self.profile.defend_cooldown_rounds
            if mods.defend_bias_delta >= 1500 and cooldown > 1:
                cooldown -= 1
            self._defend_cooldown_ready_round = engine.round_index + cooldown
            defend_action = engine.protocol.message("BattleAction", action_type=_ACTION_DEFEND, target_id=0)
            self._record_chosen_action(defend_action)
            return defend_action

        # 行为树分支 2：类玩家定点效用打分（枚举全部合法攻击/技能候选 + 反套路/小队协同/Top-2 微扰动）
        enemies = [other for other in engine.actors.values() if engine._enemy(actor, other)]
        if not enemies:
            return None

        max_enemy_speed = max(1, max((engine._effective_stat(enemy, 13) for enemy in enemies), default=1))
        mem_map = memory_by_target or {}
        max_recent_heal = 1
        max_recent_damage = 1
        for enemy in enemies:
            mem = mem_map.get(enemy.actor_id)
            if mem is not None:
                if mem.recent_healing_done > max_recent_heal:
                    max_recent_heal = mem.recent_healing_done
                if mem.recent_damage_done > max_recent_damage:
                    max_recent_damage = mem.recent_damage_done

        phase_urgency = (
            UTILITY_SCALE
            if self._phase == BossPhaseId.DESPERATE
            else (UTILITY_SCALE // 2 if self._phase == BossPhaseId.ENRAGE else 0)
        )

        squad_focus = squad_blackboard.squad_focus_target_id if squad_blackboard is not None else 0
        planned_attackers = squad_blackboard.planned_attackers_by_target if squad_blackboard is not None else {}
        planned_controls = squad_blackboard.planned_control_targets if squad_blackboard is not None else set()

        best_entry: tuple[tuple[int, int, int, int], int, Message, bool] | None = None
        second_entry: tuple[tuple[int, int, int, int], int, Message, bool] | None = None

        prof = self.profile
        for target in enemies:
            if target.max_health > 0:
                clamped_target_hp = min(target.attributes.health, target.max_health)
                missing_hp = ((target.max_health - clamped_target_hp) * UTILITY_SCALE) // target.max_health
                likely_lethal = (clamped_target_hp * 100) <= (target.max_health * 18)
            else:
                missing_hp = 0
                likely_lethal = False
            controlled = engine.effects.has(target, STUN, SILENCE, FREEZE)
            uncontrolled = 0 if controlled else UTILITY_SCALE
            threat = min(UTILITY_SCALE, (engine._effective_stat(target, 13) * UTILITY_SCALE) // max_enemy_speed)
            target_is_player = UTILITY_SCALE if target.actor_type == _ACTOR_PLAYER else 3000

            mem = mem_map.get(target.actor_id)
            defend_streak = mem.defend_streak if mem is not None else 0
            healer_score = (
                min(UTILITY_SCALE, (mem.recent_healing_done * UTILITY_SCALE) // max_recent_heal)
                if (mem is not None and mem.recent_healing_done > 0)
                else 0
            )
            damage_score = (
                min(UTILITY_SCALE, (mem.recent_damage_done * UTILITY_SCALE) // max_recent_damage)
                if (mem is not None and mem.recent_damage_done > 0)
                else 0
            )

            candidates: list[tuple[Message, int, int, bool]] = [
                (
                    engine.protocol.message("BattleAction", action_type=_ACTION_ATTACK, target_id=target.actor_id),
                    0,
                    _ACTION_ATTACK,
                    False,
                )
            ]
            for skill_id in actor.skill_table_ids:
                rule = engine.skills.rules.get(skill_id)
                if rule is not None and (rule.heal_multiplier > 0 or rule.heal_per_level > 0):
                    continue
                candidates.append(
                    (
                        engine.protocol.message(
                            "BattleAction",
                            action_type=_ACTION_SKILL,
                            skill_table_id=skill_id,
                            target_id=target.actor_id,
                        ),
                        UTILITY_SCALE,
                        skill_id,
                        _is_control_skill_rule(engine, skill_id),
                    )
                )

            for action, is_skill_flag, action_id, is_control_skill in candidates:
                if engine.validate(actor, action) != 0:
                    continue
                features = (missing_hp, uncontrolled, threat, is_skill_flag, phase_urgency, target_is_player)
                score = prof.utility_model.score(features)

                is_skill = action.action_type == _ACTION_SKILL
                target_id = action.target_id
                skill_id = action.skill_table_id if is_skill else 0

                # 1. 慢脑姿态与权重补丁
                score += mods.low_hp_delta * missing_hp
                score += mods.uncontrolled_delta * uncontrolled
                score += mods.threat_delta * threat
                score += mods.skill_delta * is_skill_flag

                # 2. 短期记忆反套路：持续奶妈与近期高输出主核
                eff_healer_weight = prof.healer_hate_weight + mods.healer_delta
                if eff_healer_weight != 0 and healer_score > 0:
                    score += eff_healer_weight * healer_score
                eff_damage_weight = prof.damage_threat_weight + mods.threat_delta
                if eff_damage_weight != 0 and damage_score > 0:
                    score += eff_damage_weight * damage_score

                # 3. 反制连续龟缩防御
                if prof.defend_counter_penalty > 0 and defend_streak > 0 and not likely_lethal:
                    streak = min(defend_streak, 3)
                    action_factor = 5000 if is_skill else 2500
                    score -= prof.defend_counter_penalty * streak * action_factor

                # 4. 集火目标黏性（最多连续维持 2 回合）
                if (
                    prof.focus_stickiness_bonus > 0
                    and target_id != 0
                    and target_id == self.last_focus_target_id
                    and self._focus_sticky_rounds < 2
                ):
                    score += prof.focus_stickiness_bonus * UTILITY_SCALE

                # 5. 小队协同黑板
                if prof.squad_assist_bonus > 0 and target_id != 0:
                    already_planned = planned_attackers.get(target_id, 0)
                    if squad_focus != 0 and target_id == squad_focus and already_planned < 2:
                        score += prof.squad_assist_bonus * UTILITY_SCALE
                    elif already_planned >= 2 and not likely_lethal:
                        score -= _OVER_FOCUS_PENALTY_WEIGHT * UTILITY_SCALE
                if is_control_skill and target_id != 0 and target_id in planned_controls:
                    score -= _CONTROL_OVERLAP_PENALTY_WEIGHT * UTILITY_SCALE

                # 6. 防技能机械复读
                if (
                    prof.repeat_skill_penalty > 0
                    and is_skill
                    and skill_id != 0
                    and skill_id == self.last_skill_id
                    and self._repeat_skill_streak > 0
                    and not likely_lethal
                ):
                    streak = min(self._repeat_skill_streak, 3)
                    score -= prof.repeat_skill_penalty * streak * 5000

                # 7. 极残血斩杀收割
                if prof.lethal_bonus > 0 and likely_lethal:
                    score += prof.lethal_bonus * UTILITY_SCALE

                # 8. 慢脑显式点名集火建议
                if mods.preferred_target_id != 0 and target_id == mods.preferred_target_id:
                    score += _PREFERRED_TARGET_BONUS_WEIGHT * UTILITY_SCALE

                # 确定性排序键：分数降序 -> 阵位升序 -> target_id 升序 -> action_id 升序
                rank_key = (-score, target.formation_slot, target.actor_id, action_id)
                entry = (rank_key, score, action, likely_lethal)
                if best_entry is None or rank_key < best_entry[0]:
                    second_entry = best_entry
                    best_entry = entry
                elif second_entry is None or rank_key < second_entry[0]:
                    second_entry = entry

        if best_entry is None:
            return None

        chosen_action = best_entry[2]
        if (
            second_entry is not None
            and prof.human_imperfection_permyriad > 0
            and not best_entry[3]
            and best_entry[1] > 0
            and second_entry[1] > 0
        ):
            gap = best_entry[1] - second_entry[1]
            margin = min(prof.human_imperfection_permyriad, 3500)
            allowed_gap = (best_entry[1] // UTILITY_SCALE) * margin
            if 0 <= gap <= allowed_gap:
                req_seed = int(getattr(engine.create_request, "seed", 0)) & _U64_MASK
                decision_seed = (req_seed ^ (int(actor.actor_id) & _U64_MASK)) & _U64_MASK
                seed = (
                    decision_seed
                    ^ ((int(engine.round_index) & 0xFFFFFFFF) << 32)
                    ^ _HUMAN_IMPERFECTION_HASH_SALT
                ) & _U64_MASK
                roll = _splitmix64(seed) % UTILITY_SCALE
                if roll < margin:
                    chosen_action = second_entry[2]

        self._record_chosen_action(chosen_action)
        return chosen_action

    @staticmethod
    def _choose_heal_action(engine: TurnEngine, actor: Message) -> Message | None:
        allies = [
            other
            for other in engine.actors.values()
            if _active(other) and other.team_index == actor.team_index
        ]
        if not allies:
            return None
        allies.sort(
            key=lambda other: (
                (other.attributes.health * UTILITY_SCALE // other.max_health) if other.max_health else UTILITY_SCALE,
                other.formation_slot,
                other.actor_id,
            )
        )
        for skill_id in actor.skill_table_ids:
            rule = engine.skills.rules.get(skill_id)
            if rule is None or not (rule.heal_multiplier > 0 or rule.heal_per_level > 0):
                continue
            for ally in allies:
                action = engine.protocol.message(
                    "BattleAction",
                    action_type=_ACTION_SKILL,
                    skill_table_id=skill_id,
                    target_id=ally.actor_id,
                )
                if engine.validate(actor, action) == 0:
                    return action
        return None


def choose_monster_action(
    engine: TurnEngine,
    actor: Message,
    controller_or_profile: DungeonMonsterAiController | DungeonMonsterAiProfile | None = None,
) -> Message | None:
    """为指定怪物选择战术行动；未配置战术档案时返回 `None` 交由既有默认逻辑兜底。"""
    if actor.actor_type != _ACTOR_MONSTER:
        return None
    if isinstance(controller_or_profile, DungeonMonsterAiController):
        return controller_or_profile.decide_action(engine, actor)
    if isinstance(controller_or_profile, DungeonMonsterAiProfile):
        return DungeonMonsterAiController(controller_or_profile).decide_action(engine, actor)
    return engine.monster_ai.decide_for_actor(actor)


class MonsterAiRuntime:
    """管理单场战斗内全部副本怪物 AI 控制器的绑定、短期记忆、小队协同与慢脑指令接驳。"""

    def __init__(
        self,
        engine: TurnEngine,
        profiles: Mapping[int, DungeonMonsterAiProfile] | None = None,
        *,
        auto_human_like: bool = False,
    ):
        self.engine = engine
        self.profiles: dict[int, DungeonMonsterAiProfile] = dict(profiles or {})
        self.auto_human_like: bool = bool(auto_human_like)
        self.controllers: dict[int, DungeonMonsterAiController] = {}
        self.memory_by_target: dict[int, _MonsterTargetMemory] = {}
        self.active_directive: MonsterAiDirectorDirective | None = None
        self.directive_expires_round: int = 0
        self.last_callout: str = ""

    @property
    def active(self) -> bool:
        """是否存在已绑定的怪物战术控制器。"""
        return bool(self.controllers)

    def set_profiles(self, profiles: Mapping[int, DungeonMonsterAiProfile]) -> None:
        """替换怪物战术档案并立即重新绑定场上怪物。"""
        self.profiles = dict(profiles)
        self.bind_actors()

    def set_auto_human_like(self, enabled: bool) -> None:
        """开启/关闭普通 PvE 怪物自动类玩家性格绑定并立即重绑。"""
        self.auto_human_like = bool(enabled)
        self.bind_actors()

    def _is_auto_eligible(self, actor: Message) -> bool:
        if not self.auto_human_like:
            return False
        enc = self.engine.encounter
        if enc.is_festival_beast:
            return False
        if BOSS_TRIAL_KIND_PRACTICE_DUMMY <= enc.boss_trial_kind <= BOSS_TRIAL_KIND_CHARACTER_TALE:
            return False
        if self.engine.tactical_puzzle_context is not None:
            return False
        if actor.team_index in self.engine.scripts.scripts:
            return False
        return True

    def bind_actors(self) -> None:
        """按 monster_table_id（回退到 0 号默认档，或自动类玩家性格）为怪物绑定控制器并挂载合法技能。"""
        self.controllers.clear()
        self.memory_by_target.clear()
        self.active_directive = None
        self.directive_expires_round = 0
        self.last_callout = ""
        if not self.profiles and not self.auto_human_like:
            return
        fallback = self.profiles.get(0)
        guard_id = self.engine.encounter.protected_guard_actor_id
        for actor in self.engine.actors.values():
            if actor.actor_type != _ACTOR_MONSTER or actor.actor_id == guard_id:  # 受保护护卫不走敌方 AI
                continue
            profile = self.profiles.get(actor.monster_table_id, fallback)
            if profile is None and self._is_auto_eligible(actor):
                profile = build_default_human_like_monster_ai_profile(
                    int(actor.monster_table_id), bool(actor.is_boss),
                )
            if profile is None:
                continue
            valid_skills: list[int] = []
            for skill_id in sorted(set(profile.monster_skill_ids)):
                if skill_id <= 0:
                    continue
                rule = self.engine.skills.rules.get(skill_id)
                if rule is None or not rule.castable:
                    continue
                if rule.class_id == 0 and rule.mana_cost > actor.max_mana:
                    continue
                valid_skills.append(skill_id)
            for skill_id in valid_skills:
                if skill_id not in actor.skill_table_ids:
                    actor.skill_table_ids.append(skill_id)
            self.controllers[actor.actor_id] = DungeonMonsterAiController(profile)

    def phase_of(self, actor_id: int) -> BossPhaseId | None:
        """查询指定怪物的当前 HFSM 阶段。"""
        controller = self.controllers.get(actor_id)
        return controller.current_phase if controller is not None else None

    def notify_dead(self, actor_id: int) -> None:
        """通知指定怪物的控制器切入 Dead 态。"""
        controller = self.controllers.get(actor_id)
        if controller is not None:
            controller.notify_dead()

    def _current_active_directive(self) -> MonsterAiDirectorDirective | None:
        if self.active_directive is None:
            return None
        if self.engine.round_index > self.directive_expires_round:
            self.active_directive = None
            return None
        return self.active_directive

    def decide_for_actor(self, actor: Message) -> Message | None:
        """为单个怪物执行控制器决策。"""
        controller = self.controllers.get(actor.actor_id)
        if controller is None:
            return None
        return controller.decide_action(
            self.engine,
            actor,
            memory_by_target=self.memory_by_target,
            active_directive=self._current_active_directive(),
        )

    def fill_actions(self) -> None:
        """为本回合尚未决定行动的绑定怪物按 Boss 优先顺序填入协同战术指令。"""
        if not self.controllers:
            return
        directive = self._current_active_directive()
        monsters = [
            actor
            for actor in self.engine.actors.values()
            if actor.actor_type == _ACTOR_MONSTER and actor.actor_id in self.controllers
        ]
        monsters.sort(key=lambda a: (not bool(a.is_boss), a.formation_slot, a.actor_id))
        blackboard = _SquadBlackboard()
        for actor in monsters:
            controller = self.controllers[actor.actor_id]
            if not _active(actor):
                controller.notify_dead()
                continue
            if actor.actor_id in self.engine.pending:
                continue
            decided = controller.decide_action(
                self.engine,
                actor,
                memory_by_target=self.memory_by_target,
                squad_blackboard=blackboard,
                active_directive=directive,
            )
            if decided is not None:
                target_id = decided.target_id
                if target_id != 0:
                    blackboard.planned_attackers_by_target[target_id] = (
                        blackboard.planned_attackers_by_target.get(target_id, 0) + 1
                    )
                    if actor.is_boss or blackboard.squad_focus_target_id == 0:
                        blackboard.squad_focus_target_id = target_id
                    if decided.action_type == _ACTION_SKILL and decided.skill_table_id != 0:
                        if _is_control_skill_rule(self.engine, decided.skill_table_id):
                            blackboard.planned_control_targets.add(target_id)
                self.engine.pending[actor.actor_id] = decided

    def update_memory_after_round(self, turn: Message) -> None:
        """回合结束后按战报事件衰减并刷新对玩家/宠物目标的短期记忆（治疗/伤害/连防）。"""
        if not self.controllers:
            return
        for mem in self.memory_by_target.values():
            mem.recent_healing_done //= 2
            mem.recent_damage_done //= 2
        defended_this_round: set[int] = set()
        for ev in turn.events:
            src_id = int(ev.source_id)
            if src_id == 0:
                continue
            et = int(ev.event_type)
            if et in (_EVENT_HEAL, _EVENT_SHIELD):
                mem = self.memory_by_target.setdefault(src_id, _MonsterTargetMemory())
                mem.recent_healing_done = min(U64_MAX, mem.recent_healing_done + max(0, int(ev.value)))
            elif et == 3:
                mem = self.memory_by_target.setdefault(src_id, _MonsterTargetMemory())
                mem.recent_damage_done = min(U64_MAX, mem.recent_damage_done + max(0, int(ev.value)))
            elif et == 9:
                defended_this_round.add(src_id)
        for actor in self.engine.actors.values():
            if actor.actor_type == _ACTOR_MONSTER:
                continue
            mem = self.memory_by_target.setdefault(actor.actor_id, _MonsterTargetMemory())
            if actor.actor_id in defended_this_round:
                mem.defend_streak += 1
            else:
                mem.defend_streak = 0

    def apply_director_directive(self, directive: MonsterAiDirectorDirective) -> bool:
        """注入节点层慢脑导演产出的纯值策略指令（epoch/阶段校验 + 硬限幅 + 喊话清洗）。"""
        if self.engine.outcome or not self.controllers:
            return False
        current_round = self.engine.round_index
        if directive.issued_round != 0 and current_round > directive.issued_round + 2:
            return False
        if directive.expected_phase != 0:
            primary_phase: BossPhaseId | None = None
            for actor in self.engine.actors.values():
                if actor.actor_type != _ACTOR_MONSTER or not _active(actor):
                    continue
                ctrl = self.controllers.get(actor.actor_id)
                if ctrl is None:
                    continue
                if actor.is_boss or primary_phase is None:
                    primary_phase = ctrl.current_phase
                    if actor.is_boss:
                        break
            if primary_phase is None or int(primary_phase) != int(directive.expected_phase):
                return False

        sanitized = sanitize_and_clamp_directive(directive)
        if sanitized.preferred_target_id != 0:
            alive_enemy = any(
                actor.actor_id == sanitized.preferred_target_id
                and actor.actor_type != _ACTOR_MONSTER
                and _active(actor)
                for actor in self.engine.actors.values()
            )
            if not alive_enemy:
                sanitized = MonsterAiDirectorDirective(
                    issued_round=sanitized.issued_round,
                    expected_phase=sanitized.expected_phase,
                    ttl_rounds=sanitized.ttl_rounds,
                    stance=sanitized.stance,
                    preferred_target_id=0,
                    focus_low_hp_delta=sanitized.focus_low_hp_delta,
                    focus_healer_delta=sanitized.focus_healer_delta,
                    focus_threat_delta=sanitized.focus_threat_delta,
                    skill_bias_delta=sanitized.skill_bias_delta,
                    defend_bias_delta=sanitized.defend_bias_delta,
                    callout=sanitized.callout,
                )

        self.directive_expires_round = current_round + sanitized.ttl_rounds - 1
        if sanitized.callout:
            self.last_callout = sanitized.callout
        self.active_directive = sanitized
        return True

    def build_tactical_summary(self) -> MonsterAiTacticalSummary | None:
        """构造脱敏的公开战术摘要供节点层慢脑导演异步读取（纯只读、零隐藏属性）。"""
        if self.engine.outcome or not self.controllers:
            return None
        primary_boss: Message | None = None
        primary_ctrl: DungeonMonsterAiController | None = None
        alive_monsters = 0
        guard_id = self.engine.encounter.protected_guard_actor_id
        for actor in self.engine.actors.values():
            if actor.actor_type != _ACTOR_MONSTER or not _active(actor):
                continue
            if guard_id != 0 and actor.actor_id == guard_id:
                continue
            alive_monsters += 1
            ctrl = self.controllers.get(actor.actor_id)
            if ctrl is None:
                continue
            if primary_boss is None or (not primary_boss.is_boss and actor.is_boss):
                primary_boss = actor
                primary_ctrl = ctrl
        if primary_boss is None or primary_ctrl is None:
            return None

        if primary_boss.max_health > 0:
            clamped_hp = min(primary_boss.attributes.health, primary_boss.max_health)
            boss_hp_permyriad = (
                UTILITY_SCALE if clamped_hp == primary_boss.max_health
                else (clamped_hp * UTILITY_SCALE) // primary_boss.max_health
            )
        else:
            boss_hp_permyriad = 0

        active_dir = self._current_active_directive()
        active_stance = active_dir.stance if active_dir is not None else MonsterAiStance.NONE

        max_recent_heal = 1
        max_recent_damage = 1
        enemies_raw = [
            actor for actor in self.engine.actors.values()
            if actor.team_index != primary_boss.team_index and _active(actor)
        ]
        for enemy in enemies_raw:
            mem = self.memory_by_target.get(enemy.actor_id)
            if mem is not None:
                if mem.recent_healing_done > max_recent_heal:
                    max_recent_heal = mem.recent_healing_done
                if mem.recent_damage_done > max_recent_damage:
                    max_recent_damage = mem.recent_damage_done

        digests: list[EnemyTargetTacticalDigest] = []
        for enemy in enemies_raw:
            if enemy.max_health > 0:
                clamped = min(enemy.attributes.health, enemy.max_health)
                hp_permyriad = (
                    UTILITY_SCALE if clamped == enemy.max_health
                    else (clamped * UTILITY_SCALE) // enemy.max_health
                )
            else:
                hp_permyriad = 0
            controlled = self.engine.effects.has(enemy, STUN, SILENCE, FREEZE)
            mem = self.memory_by_target.get(enemy.actor_id)
            defend_streak = mem.defend_streak if mem is not None else 0
            healer_score = (
                min(UTILITY_SCALE, (mem.recent_healing_done * UTILITY_SCALE) // max_recent_heal)
                if (mem is not None and mem.recent_healing_done > 0)
                else 0
            )
            damage_score = (
                min(UTILITY_SCALE, (mem.recent_damage_done * UTILITY_SCALE) // max_recent_damage)
                if (mem is not None and mem.recent_damage_done > 0)
                else 0
            )
            digests.append(
                EnemyTargetTacticalDigest(
                    actor_id=int(enemy.actor_id),
                    is_player=(enemy.actor_type == _ACTOR_PLAYER),
                    hp_permyriad=hp_permyriad,
                    controlled=controlled,
                    defend_streak=defend_streak,
                    healer_score=healer_score,
                    damage_score=damage_score,
                )
            )

        return MonsterAiTacticalSummary(
            battle_id=int(self.engine.battle_id),
            round_index=int(self.engine.round_index),
            boss_actor_id=int(primary_boss.actor_id),
            boss_table_id=int(primary_boss.monster_table_id),
            boss_phase=primary_ctrl.current_phase,
            boss_hp_permyriad=boss_hp_permyriad,
            boss_archetype=primary_ctrl.profile.archetype,
            alive_monster_count=alive_monsters,
            alive_enemy_count=len(digests),
            active_stance=active_stance,
            boss_skill_ids=tuple(int(sid) for sid in primary_boss.skill_table_ids),
            enemies=tuple(digests),
        )


# ---------------------------------------------------------------------------
# 6. 五行试炼志战斗事实追踪与判定（对照 trial_journal_rules.h / turn_battle_engine.cpp）
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TrialContext:
    """轻量试炼志开局冻结上下文（兼容 `TrialBattleContext` proto 与 Python dataclass）。"""

    journal_entry_id: int = 0
    trial_rule_version: int = 1
    season_id: int = 0
    guard_monster_table_id: int = 0
    guard_stance_buff_id: int = 0
    challenge_vow_mask: int = 0


def normalize_artifact_effect_ids(raw: Iterable[int]) -> list[int]:
    """过滤并按升序规范化开局法宝效果 ID（合法区间 1..8，至多 2 槽）。"""
    out = sorted(eid for eid in raw if MIN_ARTIFACT_EFFECT_ID <= eid <= MAX_ARTIFACT_EFFECT_ID)
    return out[:MAX_ARTIFACT_SLOTS]


def is_player_victory(outcome: int, player_team_index: int) -> bool:
    """判断指定阵营玩家是否取得有效胜局。"""
    return (outcome == 1 and player_team_index == 0) or (outcome == 2 and player_team_index == 1)


def is_valid_trial_settlement(settlement: Message) -> bool:
    """校验结算数据是否满足五行试炼志权威结算前提（对照 `IsValidTrialSettlement`）。"""
    if (
        not settlement.battle_id
        or not settlement.player_id
        or settlement.fled
        or not settlement.total_rounds
        or settlement.player_team_index > 1
        or settlement.outcome not in (1, 2, 3)
        or not settlement.HasField("trial_facts")
    ):
        return False
    facts = settlement.trial_facts
    return bool(facts.journal_entry_id and facts.trial_rule_version and 1 <= facts.initial_human_count <= 5)


def evaluate_seal_condition(condition_type: int, condition_param: int, settlement: Message) -> bool:
    """按 C++ `trialjournal::EvaluateSealCondition` 判定单条战法印是否达成。"""
    if not is_valid_trial_settlement(settlement):
        return False
    facts = settlement.trial_facts
    won = is_player_victory(settlement.outcome, settlement.player_team_index)
    try:
        cond = SealConditionType(condition_type)
    except ValueError:
        return False
    if cond == SealConditionType.CLEAR:
        return won
    if cond == SealConditionType.SPEED_CLEAR:
        return won and condition_param > 0 and settlement.total_rounds <= condition_param
    if cond == SealConditionType.FLAWLESS_SELF_AND_PET:
        return won and not facts.self_or_pet_ever_died
    if cond == SealConditionType.NO_BOSS_GUARD_HEAL:
        return won and facts.boss_guard_heal_total == 0
    if cond == SealConditionType.BREAK_GUARD_STANCE:
        return won and (
            facts.guard_stance_dispelled
            or (facts.team_dealt_physical_direct_damage and facts.team_dealt_magic_direct_damage)
        )
    if cond == SealConditionType.WIND_DEFEND:
        return won and not facts.boss_wind_hit_unprotected_death and (
            condition_param == 0 or settlement.total_rounds <= condition_param
        )
    if cond == SealConditionType.BELL_HARMONY:
        return won and facts.dealt_yang_bell_physical_damage and facts.dealt_yin_drum_magic_damage
    if cond == SealConditionType.TIDE_FINISH:
        return won and facts.finished_in_ebb_tide
    if cond == SealConditionType.GUARD_RESCUED:
        return won and facts.guard_survived
    if cond == SealConditionType.POLARITY_WIN:
        return won
    if cond == SealConditionType.ARTIFACT_SHIELD_BREAK:
        return (won or settlement.participated) and facts.self_triggered_shield_break
    if cond == SealConditionType.ANTI_CONTROL_OR_SEASON_SKILL:
        return (won or settlement.participated) and facts.self_triggered_anti_control_or_season_skill
    if cond == SealConditionType.DUAL_GUARD_BREAK:
        return (
            won
            and (
                facts.guard_stance_dispelled
                or (facts.team_dealt_physical_direct_damage and facts.team_dealt_magic_direct_damage)
            )
            and (facts.boss_guard_heal_total == 0 or facts.heal_interrupt_backlash_count > 0)
        )
    if cond == SealConditionType.PERFECT_CLEAVE_PARRY:
        return won and facts.all_self_cleaves_parried
    if cond == SealConditionType.SEASON_SKILL_CAST:
        return (won or settlement.participated) and bool(getattr(facts, "self_cast_season_skill", False))
    if cond == SealConditionType.SEASON_RESONANCE:
        if not (won or settlement.participated):
            return False
        mask = int(getattr(facts, "self_season_resonance_mask", 0))
        if condition_param == 0:
            return bool(getattr(facts, "self_triggered_season_resonance", False)) or mask != 0
        return (mask & int(condition_param)) != 0
    return False


class TrialFactTracker:
    """追踪单场战斗全部试炼志与参与事实，并在终局冻结至 `BattleSettlementData.trial_facts`。"""

    def __init__(self, engine: TurnEngine, trial_context: Message | TrialContext | None = None):
        self.engine = engine
        self.context = self._normalize_context(trial_context)
        self.total_rounds: int = 0
        self.boss_guard_heal_total: int = 0
        self.guard_stance_dispelled: bool = False
        self.team_dealt_physical_direct_damage: list[bool] = [False, False]
        self.team_dealt_magic_direct_damage: list[bool] = [False, False]
        self.ever_died_actors: set[int] = set()
        self.player_deaths: dict[int, int] = {}
        self.min_hp_bps: dict[int, int] = {}
        self.shield_break_players: set[int] = set()
        self.anti_control_or_season_skill_players: set[int] = set()
        self.cast_season_skill_players: set[int] = set()
        self.season_resonance_mask_by_player: dict[int, int] = {}
        self.manual_action_rounds: dict[int, set[int]] = {}
        self.effective_contribution_players: set[int] = set()
        # 参与事实：人到过房里、主动开过自动、轮到过能行动的回合；亲手下过令的就是 manual_action_rounds 里有记录的
        self.entered_players: set[int] = set()
        self.explicit_auto_players: set[int] = set()
        self.had_operable_turn_players: set[int] = set()

        self._initial_human_counts: dict[int, int] = {0: 0, 1: 0}
        self._teammates_by_player: dict[int, list[str]] = {}
        self._used_pet_table_id: dict[int, int] = {}
        self._used_artifact_effect_ids: dict[int, tuple[int, ...]] = {}
        self._used_season_seal_id: dict[int, int] = {}

        # 卷二扩展事件标记
        self.boss_wind_hit_unprotected_death: bool = False
        self.dealt_yang_bell_physical_damage: bool = False
        self.dealt_yin_drum_magic_damage: bool = False
        self.finished_in_ebb_tide: bool = False

        # 首领试炼 V2 局内战法事实
        self.cleave_parry_count: int = 0
        self.heal_interrupt_backlash_count: int = 0
        self.stance_break_count: int = 0
        self.self_cleaves_targeted_by_player: dict[int, int] = {}
        self.self_cleaves_parried_by_player: dict[int, int] = {}

    @staticmethod
    def _normalize_context(ctx: Message | TrialContext | None) -> TrialContext:
        if ctx is None:
            return TrialContext()
        if isinstance(ctx, TrialContext):
            return ctx
        return TrialContext(
            journal_entry_id=int(getattr(ctx, "journal_entry_id", 0)),
            trial_rule_version=int(getattr(ctx, "trial_rule_version", 0)),
            season_id=int(getattr(ctx, "season_id", 0)),
            guard_monster_table_id=int(getattr(ctx, "guard_monster_table_id", 0)),
            guard_stance_buff_id=int(getattr(ctx, "guard_stance_buff_id", 0)),
            challenge_vow_mask=int(getattr(ctx, "challenge_vow_mask", 0)),
        )

    @property
    def enabled(self) -> bool:
        """当前对局是否携带有效的试炼志上下文。"""
        return self.context.journal_entry_id > 0

    def initial_human_count(self, team_index: int = 0) -> int:
        """返回指定阵营入场真人玩家数。"""
        return self._initial_human_counts.get(team_index, 0)

    def used_pet_table_id(self, player_id: int) -> int:
        """返回玩家开局出战宠物表 ID。"""
        return self._used_pet_table_id.get(player_id, 0)

    def used_artifact_effect_ids(self, player_id: int) -> tuple[int, ...]:
        """返回玩家开局佩戴的法宝效果 ID 元组（升序、至多 2 个）。"""
        return self._used_artifact_effect_ids.get(player_id, ())

    def used_season_seal_id(self, player_id: int) -> int:
        """返回玩家开局生效的赛季印 ID。"""
        return self._used_season_seal_id.get(player_id, 0)

    def initialize(self, request: Message) -> None:
        """在开局时冻结阵容人数、队友名、初始血线、出战宠、法宝与赛季印。"""
        players_by_team: dict[int, list[Message]] = {0: [], 1: []}
        no_pet_vow = getattr(self.engine, "has_trial_vow", lambda _b: False)(VOW_NO_PET)
        for snapshot in request.players:
            players_by_team.setdefault(snapshot.team_index, []).append(snapshot)
            actor = self.engine.actors.get(snapshot.player_id)
            if snapshot.pets and not (snapshot.team_index == 0 and no_pet_vow):
                pet = snapshot.pets[0]
                self._used_pet_table_id[snapshot.player_id] = pet.combat_pet_table_id or pet.pet_table_id
            else:
                self._used_pet_table_id[snapshot.player_id] = 0
            if actor is not None and actor.HasField("equipment_effects"):
                eff = actor.equipment_effects
                self._used_artifact_effect_ids[snapshot.player_id] = tuple(
                    normalize_artifact_effect_ids(art.effect_id for art in eff.artifacts)
                )
                self._used_season_seal_id[snapshot.player_id] = (
                    eff.season_seal.seal_id if eff.HasField("season_seal") else 0
                )
            else:
                self._used_artifact_effect_ids[snapshot.player_id] = ()
                self._used_season_seal_id[snapshot.player_id] = 0
            self.player_deaths[snapshot.player_id] = 0
            if actor is not None:
                self._sample_hp(actor)

        for team_index, members in players_by_team.items():
            self._initial_human_counts[team_index] = len(members)
            ordered = sorted(members, key=lambda snap: snap.player_id)
            for member in ordered:
                names = [
                    other.player_name
                    for other in ordered
                    if other.player_id != member.player_id and other.player_name
                ]
                self._teammates_by_player[member.player_id] = names[:MAX_COOP_TEAMMATES]

    def _sample_hp(self, actor: Message) -> None:
        if actor.actor_type != _ACTOR_PLAYER:
            return
        bps = (min(actor.attributes.health, actor.max_health) * 10_000) // actor.max_health if actor.max_health else 0
        previous = self.min_hp_bps.get(actor.actor_id)
        if previous is None or bps < previous:
            self.min_hp_bps[actor.actor_id] = bps

    def _owner_player_id(self, actor: Message) -> int:
        if actor.actor_type == _ACTOR_PLAYER:
            return actor.actor_id
        if actor.actor_type == _ACTOR_PET:
            return actor.owner_player_id
        return 0

    def record_manual_action(self, player_id: int, round_index: int) -> None:
        """记录玩家在指定回合提交了有效手动指令。"""
        if player_id > 0:
            self.manual_action_rounds.setdefault(player_id, set()).add(round_index)
            self.entered_players.add(player_id)

    def participation_fact(self, player_id: int) -> Message:
        """这名玩家的到场与行动事实，随战斗结果交给匹配服判有效参与（对照 `BuildParticipationFact`）。"""
        entered = player_id in self.entered_players
        return self.engine.protocol.message(
            "BattleParticipationFact", player_id=player_id, entered_room=entered,
            manual_action_accepted=player_id in self.manual_action_rounds,
            explicit_auto_enabled=player_id in self.explicit_auto_players,
            no_action_opportunity=entered and player_id not in self.had_operable_turn_players,
        )

    def did_participate(self, player_id: int) -> bool:
        """排位里算不算有效参与（对照 `DidPlayerParticipate`）。

        至少打完一回合且没逃跑；亲手下过令就算，没下过令的要人在房里，并且主动开了自动，或整局都没轮到过能行动的回合。
        """
        actor = self.engine.actors.get(player_id)
        if self.engine.completed_rounds() == 0 or actor is None or actor.fled:
            return False
        fact = self.participation_fact(player_id)
        return fact.manual_action_accepted or (
            fact.entered_room and (fact.explicit_auto_enabled or fact.no_action_opportunity)
        )

    def record_effective_contribution(self, actor: Message) -> None:
        """记录玩家或其宝宝做出了有效战斗贡献：有效伤害、治疗、护盾吸收、控制、驱散任一项（PVP 负平局保底按它判）。"""
        owner_id = self._owner_player_id(actor)
        if owner_id > 0:
            self.effective_contribution_players.add(owner_id)

    def record_direct_damage(self, source: Message, target: Message, damage_kind: int, dealt: int) -> None:
        """记录敌我直接伤害（更新双系直伤标记、卷四阳钟阴鼓、有效贡献与最低血线）。"""
        if dealt <= 0 or source.team_index == target.team_index or source.team_index >= 2:
            return
        boss_kind = getattr(getattr(self.engine, "encounter", None), "boss_trial_kind", BOSS_TRIAL_KIND_NONE)
        if damage_kind == _DAMAGE_PHYSICAL:
            self.team_dealt_physical_direct_damage[source.team_index] = True
            if (
                source.team_index == 0
                and target.team_index == 1
                and boss_kind == BOSS_TRIAL_KIND_WILD_BELL
                and is_wild_bell_yang_round(self.engine.round_index)
            ):
                self.dealt_yang_bell_physical_damage = True
        elif damage_kind == _DAMAGE_MAGIC:
            self.team_dealt_magic_direct_damage[source.team_index] = True
            if (
                source.team_index == 0
                and target.team_index == 1
                and boss_kind == BOSS_TRIAL_KIND_WILD_BELL
                and not is_wild_bell_yang_round(self.engine.round_index)
            ):
                self.dealt_yin_drum_magic_damage = True
        self.record_effective_contribution(source)
        self._sample_hp(target)

    def record_monster_heal(self, source: Message, target: Message, healed: int) -> None:
        """记录敌方护卫对首领的有效治疗总量（对照 `RecordTrialMonsterHeal`）。"""
        if (
            healed <= 0
            or source.actor_type != _ACTOR_MONSTER
            or target.actor_type != _ACTOR_MONSTER
            or not target.is_boss
            or source.actor_id == target.actor_id
        ):
            return
        guard_id = self.context.guard_monster_table_id
        if guard_id == 0 or source.monster_table_id == guard_id:
            self.boss_guard_heal_total = min(U64_MAX, self.boss_guard_heal_total + healed)

    def record_guard_stance_dispelled(self, buff_table_id: int = 0) -> None:
        """记录己方成功驱散敌方护势状态。"""
        expected = self.context.guard_stance_buff_id
        if expected == 0 or buff_table_id == expected:
            self.guard_stance_dispelled = True

    def record_shield_break(self, source: Message) -> None:
        """记录玩家（或其出战宠）触发了有效削盾。"""
        owner_id = self._owner_player_id(source)
        if owner_id > 0:
            self.shield_break_players.add(owner_id)

    def record_anti_control_or_season_skill(self, actor: Message) -> None:
        """记录玩家触发清心防控制、净化或当季免费赛季技能。"""
        if actor.actor_type == _ACTOR_PLAYER:
            self.anti_control_or_season_skill_players.add(actor.actor_id)

    def record_season_skill_cast(self, actor: Message) -> None:
        """记录玩家主动施放了当季免费赛季技能（同时计入 anti_control_or_season_skill）。"""
        if actor.actor_type == _ACTOR_PLAYER:
            self.cast_season_skill_players.add(actor.actor_id)
            self.anti_control_or_season_skill_players.add(actor.actor_id)

    def record_season_resonance(self, actor: Message, resonance_kind: int) -> None:
        """记录玩家触发技印共鸣 R1..R8（bit = resonance_kind - 1）。"""
        if actor.actor_type == _ACTOR_PLAYER and 1 <= resonance_kind <= 31:
            mask = self.season_resonance_mask_by_player.get(actor.actor_id, 0) | (1 << (resonance_kind - 1))
            self.season_resonance_mask_by_player[actor.actor_id] = mask

    def record_death(self, target: Message) -> None:
        """记录单位阵亡事实（复活不清除）并更新玩家死亡计数与最低血线。"""
        self.ever_died_actors.add(target.actor_id)
        if target.actor_type == _ACTOR_PLAYER:
            self.player_deaths[target.actor_id] = self.player_deaths.get(target.actor_id, 0) + 1
            self.min_hp_bps[target.actor_id] = 0

    def on_round_complete(self, resolved_round: int) -> None:
        """每回合结算完毕刷新已结算回合数与全员血线水位。"""
        self.total_rounds = max(self.total_rounds, resolved_round)
        for actor in self.engine.actors.values():
            if actor.actor_type == _ACTOR_PLAYER:
                self._sample_hp(actor)

    def populate_settlement(
        self,
        settlement: Message,
        player_id: int,
        *,
        journal_entry_id: int | None = None,
        trial_rule_version: int | None = None,
        season_id: int | None = None,
    ) -> Message | None:
        """将当前冻结的战斗事实写入 `BattleSettlementData.trial_facts`（对照 `BuildSettlement`）。"""
        entry_id = self.context.journal_entry_id if journal_entry_id is None else journal_entry_id
        rule_version = self.context.trial_rule_version if trial_rule_version is None else trial_rule_version
        effective_season = self.context.season_id if season_id is None else season_id
        if entry_id <= 0:
            return None

        actor = self.engine.actors.get(player_id)
        if actor is None:
            return None

        facts = settlement.trial_facts
        facts.Clear()
        facts.journal_entry_id = entry_id
        facts.trial_rule_version = rule_version or 1
        facts.season_id = effective_season
        facts.initial_human_count = self._initial_human_counts.get(actor.team_index, 1)

        self_or_pet_died = player_id in self.ever_died_actors
        protected_guard = self.engine.actors.get(self.engine.encounter.protected_guard_actor_id)
        guard_survived = protected_guard is not None and not protected_guard.is_dead
        guard_id = self.context.guard_monster_table_id
        for other in self.engine.actors.values():
            if other.actor_type == _ACTOR_PET and other.owner_player_id == player_id and other.actor_id in self.ever_died_actors:
                self_or_pet_died = True
            if (
                protected_guard is None
                and other.actor_type == _ACTOR_MONSTER
                and other.team_index != actor.team_index
                and not other.is_boss
                and not other.is_dead
                and (guard_id == 0 or other.monster_table_id == guard_id)
            ):
                guard_survived = True

        my_team = actor.team_index
        facts.self_or_pet_ever_died = self_or_pet_died
        facts.boss_guard_heal_total = self.boss_guard_heal_total
        facts.guard_stance_dispelled = self.guard_stance_dispelled
        facts.team_dealt_physical_direct_damage = my_team < 2 and self.team_dealt_physical_direct_damage[my_team]
        facts.team_dealt_magic_direct_damage = my_team < 2 and self.team_dealt_magic_direct_damage[my_team]
        facts.guard_survived = guard_survived
        facts.self_triggered_shield_break = player_id in self.shield_break_players
        facts.self_triggered_anti_control_or_season_skill = player_id in self.anti_control_or_season_skill_players
        live_pet_table_id = 0
        for other in self.engine.actors.values():
            if other.actor_type == _ACTOR_PET and other.owner_player_id == player_id:
                live_pet_table_id = other.pet_table_id
                break
        if live_pet_table_id and not self.engine.uses_free_preset:
            facts.used_pet_table_id = live_pet_table_id
        elif not getattr(self.engine, "has_trial_vow", lambda _b: False)(VOW_NO_PET):
            facts.used_pet_table_id = self._used_pet_table_id.get(player_id, 0)
        facts.used_artifact_effect_ids.extend(self._used_artifact_effect_ids.get(player_id, ()))
        if actor.HasField("equipment_effects") and actor.equipment_effects.HasField("season_seal"):
            facts.used_season_seal_id = actor.equipment_effects.season_seal.seal_id
        else:
            facts.used_season_seal_id = self._used_season_seal_id.get(player_id, 0)
        facts.teammate_names.extend(self._teammates_by_player.get(player_id, ()))
        facts.boss_wind_hit_unprotected_death = self.boss_wind_hit_unprotected_death
        facts.dealt_yang_bell_physical_damage = self.dealt_yang_bell_physical_damage
        facts.dealt_yin_drum_magic_damage = self.dealt_yin_drum_magic_damage
        boss_kind = getattr(getattr(self.engine, "encounter", None), "boss_trial_kind", BOSS_TRIAL_KIND_NONE)
        facts.finished_in_ebb_tide = self.finished_in_ebb_tide or (
            boss_kind == BOSS_TRIAL_KIND_WILD_TIDE
            and self.engine.outcome == 1
            and is_wild_tide_ebb_round(self.engine.round_index)
        )
        facts.challenge_vow_mask = int(getattr(self.engine, "trial_vow_mask", 0))
        facts.cleave_parry_count = self.cleave_parry_count
        facts.heal_interrupt_backlash_count = self.heal_interrupt_backlash_count
        facts.stance_break_count = self.stance_break_count
        self_targeted = self.self_cleaves_targeted_by_player.get(player_id, 0)
        self_parried = self.self_cleaves_parried_by_player.get(player_id, 0)
        facts.self_parried_cleave_at_least_once = self_parried > 0
        facts.all_self_cleaves_parried = self_targeted > 0 and self_parried == self_targeted
        facts.self_cast_season_skill = player_id in self.cast_season_skill_players
        resonance_mask = self.season_resonance_mask_by_player.get(player_id, 0)
        facts.self_triggered_season_resonance = resonance_mask != 0
        facts.self_season_resonance_mask = resonance_mask
        return facts


# ---------------------------------------------------------------------------
# 7. 首领试炼 V2 / 瑞兽迎春 / 物法易势 / 护卫救援局内机制控制器
# ---------------------------------------------------------------------------


class EncounterV2Controller:
    """承载首领试炼 V2、瑞兽迎春、护卫救援与物法易势 5V5 的确定性机制状态机。"""

    def __init__(
        self,
        engine: TurnEngine,
        request: Message,
        *,
        boss_trial_kind: int = BOSS_TRIAL_KIND_NONE,
        battle_difficulty: int = 0,
    ):
        self.engine = engine
        self.request = request
        self.boss_trial_kind = boss_trial_kind
        self.battle_difficulty = battle_difficulty
        self.initial_attacker_human_count = sum(1 for p in request.players if p.team_index == 0)
        self.protected_guard_actor_id: int = 0
        self.initial_polarity: int = 0
        self.active_polarity: int = 0
        self.boss_stance_type: int = BOSS_STANCE_NONE
        self.boss_stance_remain_rounds: int = 0
        self.last_chosen_stance_type: int = BOSS_STANCE_NONE
        self.boss_barrier_shield: int = 0
        self.boss_barrier_shield_capacity: int = 0  # 每次加厚后等于当时的余额，击碎时按它算碎盾上限
        self.boss_phase: int = 1 if is_boss_trial_kind(boss_trial_kind) else 0
        self.next_phase2_cleave_telegraph_round: int = 0
        self.boss_momentum_stacks: int = 0
        self.boss_disheartened_until_round: int = 0
        self.exposed_actors: dict[int, tuple[int, int]] = {}
        self.sunder_until_round: dict[int, int] = {}
        self.attacker_triggered_stance_counter_this_round: set[int] = set()
        self.round_player_direct_damage: dict[int, list[int]] = {}
        self.active_telegraphs: list[Message] = []
        self.last_resolved_telegraphs: list[Message] = []
        self.telegraph_state_version: int = 0
        self.boss_weekly_affix_id: int = resolve_boss_weekly_affix(
            is_boss_trial_kind(boss_trial_kind),
            engine.tower_context is not None,
            int(getattr(request, "created_at_ms", 0)),
            int(getattr(request, "boss_weekly_affix_id", 0)),
        )
        self.weekly_affix_wood_team_boost_until_round: int = 0
        self.weekly_affix_wood_mana_triggered_actors: set[int] = set()
        self.weekly_affix_earth_team_boost_until_round: int = 0

    @property
    def is_festival_beast(self) -> bool:
        return (
            self.boss_trial_kind == BOSS_TRIAL_KIND_FESTIVAL_BEAST
            and self.request.HasField("activity_context")
            and self.request.activity_context.kind == 2
            and self.request.activity_context.HasField("festival_beast")
        )

    @property
    def is_boss_trial(self) -> bool:
        return is_boss_trial_kind(self.boss_trial_kind)

    def _find_alive_boss(self) -> Message | None:
        for actor in self.engine.actors.values():
            if actor.actor_type == _ACTOR_MONSTER and actor.team_index == 1 and actor.is_boss and _active(actor):
                return actor
        return None

    def _collect_alive_enemies(self, actor: Message) -> list[int]:
        return sorted(
            other.actor_id
            for other in self.engine.actors.values()
            if _active(other) and other.team_index != actor.team_index
        )

    def _rand_index(self, bound: int) -> int:
        return 0 if bound <= 1 else int(self.engine.rng.next() % bound)

    def init_special_encounter_state(self) -> None:
        """开局初始化物法易势极性或首领试炼/瑞兽首轮预告。"""
        if (
            self.boss_trial_kind == BOSS_TRIAL_KIND_POLARITY_5V5
            or self.request.match_mode == MATCH_MODE_POLARITY_5V5
            or getattr(self.engine, "custom_duel_polarity_enabled", False)
        ):
            self.initial_polarity = POLARITY_PHYSICAL if self._rand_index(2) == 0 else POLARITY_MAGIC
            self.update_polarity_for_round()
            return
        if self.boss_trial_kind == BOSS_TRIAL_KIND_NONE:
            return
        self.refresh_encounter_telegraphs()

    def update_polarity_for_round(self) -> None:
        if (
            self.boss_trial_kind != BOSS_TRIAL_KIND_POLARITY_5V5
            and self.request.match_mode != MATCH_MODE_POLARITY_5V5
            and not getattr(self.engine, "custom_duel_polarity_enabled", False)
        ):
            self.active_polarity = 0
            return
        if self.initial_polarity == 0:
            self.initial_polarity = POLARITY_PHYSICAL
        block = max(0, self.engine.round_index - 1) // 2
        if block % 2 == 0:
            self.active_polarity = self.initial_polarity
        else:
            self.active_polarity = POLARITY_MAGIC if self.initial_polarity == POLARITY_PHYSICAL else POLARITY_PHYSICAL

    def next_polarity_switch_round(self) -> int:
        if self.active_polarity == 0:
            return 0
        block = max(0, self.engine.round_index - 1) // 2
        next_round = (block + 1) * 2 + 1
        return next_round if next_round <= self.engine.max_rounds else 0

    def is_actor_control_locked(self, actor: Message) -> bool:
        """判定单位是否处于硬控/封印状态（受控时直接取消蓄力或护卫机制）。"""
        if self.engine.effects.has(actor, STUN, SILENCE, FREEZE):
            return True
        for entry in actor.buffs:
            rule = self.engine.effects.rules.get(entry.buff_table_id)
            if rule is not None and rule.battle_op == 13 and rule.state_kind in (1, 2, 3, 4, 5, 6):
                return True
        return False

    def is_slow_phase_actor(self, actor_id: int) -> bool:
        return any(
            entry.execute_round == self.engine.round_index and entry.source_actor_id == actor_id
            for entry in self.active_telegraphs
        )

    def emit_boss_mechanic_event(
        self, turn: Message, group: int, mechanic_kind: int, source_id: int, target_id: int, value: int,
    ) -> Message:
        return turn.events.add(
            event_type=EVENT_BOSS_MECHANIC,
            source_id=source_id,
            target_id=target_id,
            group_id=group,
            mechanic_kind=mechanic_kind,
            value=value,
        )

    def apply_boss_exposed(self, actor_id: int, pct: int, until_round: int) -> None:
        if not actor_id or not pct:
            return
        cur_pct, cur_until = self.exposed_actors.get(actor_id, (0, 0))
        new_pct = pct if pct > cur_pct else cur_pct
        self.exposed_actors[actor_id] = (new_pct, max(cur_until, until_round))

    def actor_has_boss_cleave_parry_protection(self, target: Message, damage_type: int) -> bool:
        """判定目标是否持有合法重劈化解保护（无敌/护盾/分摊/反震）。"""
        for entry in target.buffs:
            rule = self.engine.effects.rules.get(entry.buff_table_id)
            if rule is None:
                if entry.remaining_capacity > 0:  # 表外直接授予的护盾
                    return True
                continue
            if rule.buff_type == BUFF_TYPE_INVINCIBILITY or "Invincibility" in rule.tags:
                return True
            if rule.battle_op in (9, 10, 11, 12):
                flt = rule.damage_filter
                if flt == 0 or (flt == 1 and damage_type == _DAMAGE_PHYSICAL) or (flt == 2 and damage_type == _DAMAGE_MAGIC):
                    return True
        return False

    def effective_physical_attack_multiplier(self, actor: Message) -> float:
        if actor.is_boss and self.boss_disheartened_until_round >= self.engine.round_index:
            return 0.85
        return 1.0

    def effective_defense_multiplier(self, actor: Message) -> float:
        if self.sunder_until_round.get(actor.actor_id, 0) >= self.engine.round_index:
            return 0.80
        return 1.0

    def record_player_direct_damage(self, source: Message, target: Message, damage_kind: int, dealt: int) -> None:
        if dealt <= 0 or source.team_index != 0 or target.team_index != 1:
            return
        tally = self.round_player_direct_damage.setdefault(self.engine.round_index, [0, 0])
        if damage_kind == _DAMAGE_PHYSICAL:
            tally[0] = min(U64_MAX, tally[0] + dealt)
        elif damage_kind == _DAMAGE_MAGIC:
            tally[1] = min(U64_MAX, tally[1] + dealt)

    def choose_dynamic_stance_type(self, current_round: int) -> int:
        if current_round <= 1:
            return BOSS_STANCE_PHYSICAL
        if self.battle_difficulty < 2:
            return BOSS_STANCE_PHYSICAL if (((current_round - 1) // 3) % 2 == 0) else BOSS_STANCE_MAGIC
        phys_total = 0
        magic_total = 0
        start_r = max(1, current_round - 2)
        for r in range(start_r, current_round):
            tally = self.round_player_direct_damage.get(r)
            if tally is not None:
                phys_total = min(U64_MAX, phys_total + tally[0])
                magic_total = min(U64_MAX, magic_total + tally[1])
        if phys_total > magic_total:
            return BOSS_STANCE_PHYSICAL
        if magic_total > phys_total:
            return BOSS_STANCE_MAGIC
        return BOSS_STANCE_MAGIC if self.last_chosen_stance_type == BOSS_STANCE_PHYSICAL else BOSS_STANCE_PHYSICAL

    def apply_encounter_damage_modifiers(
        self,
        source: Message,
        target: Message,
        damage: int,
        damage_type: int,
        is_direct_primary: bool,
        turn: Message,
        group: int,
        *,
        is_multi_target_skill: bool = False,
        is_primary_target: bool = True,
        is_charged_or_periodic: bool = False,
        is_pursuit: bool = False,
        hit_index: int = 0,
    ) -> tuple[int, bool]:
        """按 C++ `ApplyEncounterDamageModifiers` 依次结算易势、402 单体加成、溅射、联防、破绽 / 二阶段易伤、周常词缀与灵障。"""
        splash_reduced = False
        if damage <= 0:
            return 0, False
        dmg_stance_polarity = (
            BOSS_STANCE_PHYSICAL if damage_type == _DAMAGE_PHYSICAL
            else (BOSS_STANCE_MAGIC if damage_type == _DAMAGE_MAGIC else BOSS_STANCE_NONE)
        )
        # 1. 物法易势 5V5 同系直伤 ×1.15
        if is_direct_primary and self.active_polarity != 0 and self.active_polarity == dmg_stance_polarity:
            damage = (damage * POLARITY_DAMAGE_NUM) // POLARITY_DAMAGE_DEN
        # 1.5 幻境 402 焚心：单体直伤 +12%
        if (
            is_direct_primary
            and not is_multi_target_skill
            and source.team_index == 0
            and self.engine.tower_context is not None
        ):
            damage = (damage * (100 + self.engine.tower_sigil_bonuses.single_target_damage_pct)) // 100
        # 1.8 卷四·三境明雷野外首领机制（碧渊水宫·阳钟阴鼓 / 月汐湾·涨退潮，纯整数定点数倍率）。
        if (
            is_direct_primary
            and self.boss_trial_kind == BOSS_TRIAL_KIND_WILD_BELL
            and source.team_index == 0
            and target.team_index == 1
        ):
            yang_bell = is_wild_bell_yang_round(self.engine.round_index)
            if (yang_bell and damage_type == _DAMAGE_PHYSICAL) or (not yang_bell and damage_type == _DAMAGE_MAGIC):
                damage = (damage * 115) // 100
            elif damage_type in (_DAMAGE_PHYSICAL, _DAMAGE_MAGIC):
                damage = (damage * 88) // 100
        if (
            self.boss_trial_kind == BOSS_TRIAL_KIND_WILD_TIDE
            and source.team_index == 0
            and target.team_index == 1
            and target.is_boss
        ):
            damage = (
                (damage * 120) // 100
                if is_wild_tide_ebb_round(self.engine.round_index)
                else (damage * 75) // 100
            )
        # 2. 首领试炼 V2 多目标直伤副目标溅射保留 60%
        if (
            is_direct_primary
            and self.is_boss_trial
            and source.team_index == 0
            and target.team_index == 1
            and is_multi_target_skill
            and not is_primary_target
        ):
            damage = (damage * BOSS_TRIAL_SPLASH_KEEP_PCT) // 100
            splash_reduced = True
        # 3. 破阵·护势联防阵：同系直伤减免 + 轻反制叠蓄势（每攻方单位每回合至多 1 层）
        if (
            is_direct_primary
            and is_boss_stance_trial_kind(self.boss_trial_kind)
            and target.team_index == 1
            and self.boss_stance_type != BOSS_STANCE_NONE
            and self.boss_stance_remain_rounds > 0
            and self.boss_stance_type == dmg_stance_polarity
        ):
            keep_pct = (
                65 if self.boss_trial_kind == BOSS_TRIAL_KIND_BREAK_DUAL_GUARD
                else (60 if self.battle_difficulty >= 2 else 65)
            )
            damage = (damage * keep_pct) // 100
            if source.team_index == 0 and source.actor_id not in self.attacker_triggered_stance_counter_this_round:
                self.attacker_triggered_stance_counter_this_round.add(source.actor_id)
                if self.boss_momentum_stacks < BOSS_MOMENTUM_MAX_STACKS:
                    self.boss_momentum_stacks += 1
                    boss = self._find_alive_boss()
                    boss_id = boss.actor_id if boss is not None else target.actor_id
                    self.emit_boss_mechanic_event(
                        turn, group, BOSS_MECHANIC_MOMENTUM_GAIN, target.actor_id, boss_id, self.boss_momentum_stacks,
                    )
        # 4. 破绽 (+35%/+20%) + 二阶段决战姿态 (+15%) 加算易伤（含直伤与持续毒火）
        if self.is_boss_trial and source.team_index != target.team_index and target.team_index == 1:
            vuln_pct = 0
            exp = self.exposed_actors.get(target.actor_id)
            target_exposed = exp is not None and exp[1] >= self.engine.round_index
            if target_exposed:
                vuln_pct += exp[0]
            if target.is_boss and self.boss_phase >= 2:
                vuln_pct += BOSS_PHASE_TWO_VULN_PCT
            if vuln_pct > 0:
                damage = (damage * (100 + vuln_pct)) // 100
            # 首领试炼周常五行词缀攻方增伤（与破绽独立乘算）
            if source.team_index == 0 and damage > 0:
                if (
                    self.boss_weekly_affix_id == BOSS_AFFIX_METAL
                    and is_direct_primary
                    and is_primary_target
                    and target_exposed
                ):
                    damage = (damage * (100 + BOSS_AFFIX_METAL_EXPOSED_PRIMARY_BONUS_PCT)) // 100
                elif (
                    self.boss_weekly_affix_id == BOSS_AFFIX_WOOD
                    and self.weekly_affix_wood_team_boost_until_round >= self.engine.round_index
                ):
                    damage = (damage * (100 + BOSS_AFFIX_WOOD_TEAM_DAMAGE_BONUS_PCT)) // 100
                elif self.boss_weekly_affix_id == BOSS_AFFIX_WATER and is_charged_or_periodic:
                    damage = (damage * (100 + BOSS_AFFIX_WATER_CHARGE_OR_PERIODIC_DAMAGE_BONUS_PCT)) // 100
                elif self.boss_weekly_affix_id == BOSS_AFFIX_FIRE:
                    if is_pursuit or (is_direct_primary and source.actor_type == _ACTOR_PET):
                        damage = (damage * (100 + BOSS_AFFIX_FIRE_PET_OR_FOLLOWUP_DAMAGE_BONUS_PCT)) // 100
                    if is_direct_primary and target_exposed and target.max_health > 0:
                        # 破绽灼伤并进这一下，一起过灵障与护盾，不单独发事件
                        damage += min(
                            BOSS_AFFIX_FIRE_EXPOSED_BURN_CAP,
                            max(1, (target.max_health * BOSS_AFFIX_FIRE_EXPOSED_BURN_MAX_HP_PCT) // 100),
                        )
                elif (
                    self.boss_weekly_affix_id == BOSS_AFFIX_EARTH
                    and self.weekly_affix_earth_team_boost_until_round >= self.engine.round_index
                ):
                    damage = (damage * (100 + BOSS_AFFIX_EARTH_PARRY_NEXT_ROUND_DAMAGE_BONUS_PCT)) // 100
        # 5. 灵障首领：灵障护盾吸收
        if self.boss_trial_kind == BOSS_TRIAL_KIND_BARRIER and target.is_boss and self.boss_barrier_shield > 0 and damage > 0:
            absorbed = min(damage, self.boss_barrier_shield)
            self.boss_barrier_shield -= absorbed
            damage -= absorbed
            self.engine.trial_tracker.record_direct_damage(source, target, damage_type, absorbed)
            self.record_player_direct_damage(source, target, damage_type, absorbed)
            self.engine.trial_tracker.record_effective_contribution(source)
            turn.events.add(
                event_type=_EVENT_SHIELD,
                source_id=target.actor_id,
                target_id=target.actor_id,
                group_id=group,
                hit_index=hit_index,
                absorbed=absorbed,
                shield_after=self.boss_barrier_shield,
            )
            if self.boss_barrier_shield == 0:
                self.engine.trial_tracker.record_shield_break(source)
                # 灵障碎障破绽：击破首领灵障护盾立即触发完整「破绽（+35%，至下回合末）」
                self.apply_boss_exposed(target.actor_id, BOSS_EXPOSED_FULL_PCT, self.engine.round_index + 1)
                self.engine.trial_tracker.stance_break_count += 1
                self.emit_boss_mechanic_event(
                    turn, group, BOSS_MECHANIC_STANCE_BREAK, source.actor_id, target.actor_id, BOSS_EXPOSED_FULL_PCT,
                )
        return damage, splash_reduced

    def apply_breaker_sunder_on_basic_hit(
        self, attacker: Message, target: Message, dealt: int, hit_kind: int, turn: Message, group: int,
    ) -> None:
        if (
            dealt > 0
            and hit_kind == 0
            and _active(target)
            and self.is_boss_trial
            and attacker.actor_type == _ACTOR_MONSTER
            and attacker.team_index == 1
            and attacker.monster_table_id == BOSS_TRIAL_MONSTER_SUPPORT_BREAKER
        ):
            self.sunder_until_round[target.actor_id] = self.engine.round_index + 2
            self.emit_boss_mechanic_event(turn, group, BOSS_MECHANIC_BREAKER_SUNDER, attacker.actor_id, target.actor_id, 20)

    def clear_sunder_on_ally_dispel(self, caster: Message, target: Message) -> bool:
        """摘掉目标身上的「重劈破防」；木周回蓝由调用方在整次驱散结算完之后统一触发。"""
        if self.sunder_until_round.pop(target.actor_id, None) is None:
            return False
        self.engine.trial_tracker.record_effective_contribution(caster)
        return True

    def is_actor_exposed(self, actor_id: int) -> bool:
        """判定指定单位当前回合是否处于首领试炼破绽状态。"""
        if not actor_id:
            return False
        exp = self.exposed_actors.get(actor_id)
        return exp is not None and exp[0] > 0 and exp[1] >= self.engine.round_index

    def is_weekly_water_discount_skill(self, rule: BattleSkill) -> bool:
        """判定技能是否满足水周（水·蓄势聚灵）蓄力/毒火耗蓝减免与增伤条件。"""
        buff_rules = self.engine.effects.rules
        for effect_buff_id in rule.effects:
            buff_row = buff_rules.get(effect_buff_id)
            if buff_row is None:
                continue
            if (
                buff_row.battle_op in (
                    BattleEffectOp.PREPARE_CAST,
                    BattleEffectOp.PERIODIC_DAMAGE,
                    BattleEffectOp.CONSUME_PERIODIC,
                    BattleEffectOp.EXTEND_PERIODIC,
                )
                or buff_row.buff_type in (50, 51)
            ):
                return True
        return False

    def on_boss_weekly_affix_dispel_triggered(self, caster_actor_id: int, turn: Message, group: int) -> None:
        """木周（木·灵脉涤尘）：成功驱散/净化时，赋予全队增伤至下回合末并每人限一次回复 12% 法力。"""
        if self.boss_weekly_affix_id != BOSS_AFFIX_WOOD or not caster_actor_id:
            return
        caster = self.engine.actors.get(caster_actor_id)
        if caster is None or caster.team_index != 0 or not _active(caster):
            return
        self.weekly_affix_wood_team_boost_until_round = max(
            self.weekly_affix_wood_team_boost_until_round, self.engine.round_index + 1,
        )
        if caster.max_mana <= 0 or caster_actor_id in self.weekly_affix_wood_mana_triggered_actors:
            return
        self.weekly_affix_wood_mana_triggered_actors.add(caster_actor_id)
        raw_gain = max(1, (caster.max_mana * BOSS_AFFIX_WOOD_DISPEL_MANA_REGEN_PCT) // 100)
        cur_mana = caster.attributes.mana
        missing = max(0, caster.max_mana - cur_mana)
        gained = min(raw_gain, missing)
        if gained > 0:
            caster.attributes.mana = cur_mana + gained
            turn.events.add(
                event_type=_EVENT_MANA,
                source_id=caster_actor_id,
                target_id=caster_actor_id,
                group_id=group,
                value=gained,
                mana_delta=min(gained, _I64_MAX),
                target_health_after=caster.attributes.health,
                target_mana_after=caster.attributes.mana,
            )
        self.emit_boss_mechanic_event(turn, group, BOSS_MECHANIC_WEEKLY_AFFIX_TRIGGER, caster_actor_id, caster_actor_id, gained)

    def on_boss_weekly_affix_parry_triggered(self, boss_actor_id: int, turn: Message, group: int) -> None:
        """土周（土·守御反震）：成功化劲触发破绽时，赐予我方全体 8% 最大气血开场护盾及下回合全伤 +12%。"""
        if self.boss_weekly_affix_id != BOSS_AFFIX_EARTH:
            return
        self.weekly_affix_earth_team_boost_until_round = max(
            self.weekly_affix_earth_team_boost_until_round, self.engine.round_index + 1,
        )
        shielded_count = 0
        for actor in self.engine.actors.values():
            if actor.team_index != 0 or not _active(actor) or actor.max_health <= 0:
                continue
            gain = max(1, (actor.max_health * BOSS_AFFIX_EARTH_PARRY_TEAM_SHIELD_PCT) // 100)
            pool = self.engine.add_opening_shield(actor.actor_id, gain)
            turn.events.add(
                event_type=_EVENT_SHIELD,
                source_id=actor.actor_id,
                target_id=actor.actor_id,
                group_id=group,
                shield_after=pool,
            )
            shielded_count += 1
        if shielded_count > 0:
            self.emit_boss_mechanic_event(turn, group, BOSS_MECHANIC_WEEKLY_AFFIX_TRIGGER, boss_actor_id, boss_actor_id, shielded_count)

    def trigger_rejuv_backlash(self, source_id: int, boss: Message, turn: Message, group: int) -> None:
        if not _active(boss):
            return
        raw_backlash = max(1, (boss.max_health * BOSS_HEAL_BACKLASH_PCT) // 100)
        dealt = min(boss.attributes.health, raw_backlash)
        if dealt > 0:
            boss.attributes.health -= dealt
        self.engine.trial_tracker.heal_interrupt_backlash_count += 1
        self.apply_boss_exposed(boss.actor_id, BOSS_EXPOSED_FULL_PCT, self.engine.round_index + 1)
        self.emit_boss_mechanic_event(turn, group, BOSS_MECHANIC_HEAL_BACKLASH, source_id, boss.actor_id, dealt)
        turn.events.add(
            event_type=3,
            source_id=source_id,
            target_id=boss.actor_id,
            group_id=group,
            value=dealt,
            target_health_after=boss.attributes.health,
            target_mana_after=boss.attributes.mana,
        )
        if boss.attributes.health == 0:
            self.engine._death(turn, group, boss, source_id)

    def handle_boss_trial_monster_death(self, dead_monster: Message, turn: Message, group: int) -> None:
        if not self.is_boss_trial or dead_monster.actor_type != _ACTOR_MONSTER or dead_monster.team_index != 1 or dead_monster.is_boss:
            return
        boss = self._find_alive_boss()

        # 1. 护势护卫阵亡：联防阵瓦解
        if (
            is_boss_stance_trial_kind(self.boss_trial_kind)
            and self.boss_stance_type != BOSS_STANCE_NONE
            and (
                dead_monster.monster_table_id == BOSS_TRIAL_MONSTER_GUARD_STANCE
                or (
                    self.boss_trial_kind == BOSS_TRIAL_KIND_BREAK_STANCE
                    and dead_monster.monster_table_id not in (BOSS_TRIAL_MONSTER_SUPPORT_BREAKER, BOSS_TRIAL_MONSTER_SUPPORT_DRUMMER)
                )
            )
        ):
            self.boss_stance_type = BOSS_STANCE_NONE
            self.boss_stance_remain_rounds = 0

        # 2. 回春护卫在已发出治疗预告后、兑现前阵亡 -> 立即触发断疗反噬
        cancelled_pending_heal = False
        kept: list[Message] = []
        for entry in self.active_telegraphs:
            if (
                entry.source_actor_id == dead_monster.actor_id
                and entry.intent_kind == TELEGRAPH_KIND_GUARD_HEAL
                and entry.execute_round >= self.engine.round_index
            ):
                resolved = type(entry)()
                resolved.CopyFrom(entry)
                resolved.status = TELEGRAPH_STATUS_CANCELLED_BY_CONTROL
                self.telegraph_state_version += 1
                resolved.state_version = self.telegraph_state_version
                resolved.label = encode(BattleText.TELEGRAPH_HEAL_GUARD_DIED)
                turn.resolved_telegraphs.add().CopyFrom(resolved)
                self.last_resolved_telegraphs.append(resolved)
                cancelled_pending_heal = True
            else:
                kept.append(entry)
        self.active_telegraphs = kept
        if cancelled_pending_heal and boss is not None and _active(boss):
            self.trigger_rejuv_backlash(dead_monster.actor_id, boss, turn, group)

        # 3. 策应卫阵亡：破军卫清 1 层蓄势；鼓噪卫清全部蓄势并对首领造成 4% 震荡反噬
        if dead_monster.monster_table_id == BOSS_TRIAL_MONSTER_SUPPORT_BREAKER and boss is not None and _active(boss):
            if self.boss_momentum_stacks > 0:
                self.boss_momentum_stacks -= 1
                self.emit_boss_mechanic_event(turn, group, BOSS_MECHANIC_SUPPORT_SHOCK, dead_monster.actor_id, boss.actor_id, 1)
        elif dead_monster.monster_table_id == BOSS_TRIAL_MONSTER_SUPPORT_DRUMMER and boss is not None and _active(boss):
            self.boss_momentum_stacks = 0
            raw_shock = max(1, (boss.max_health * BOSS_DRUMMER_DEATH_SHOCK_PCT) // 100)
            dealt = min(boss.attributes.health, raw_shock)
            if dealt > 0:
                boss.attributes.health -= dealt
            self.emit_boss_mechanic_event(turn, group, BOSS_MECHANIC_SUPPORT_SHOCK, dead_monster.actor_id, boss.actor_id, dealt)
            turn.events.add(
                event_type=3,
                source_id=dead_monster.actor_id,
                target_id=boss.actor_id,
                group_id=group,
                value=dealt,
                target_health_after=boss.attributes.health,
                target_mana_after=boss.attributes.mana,
            )
            if boss.attributes.health == 0:
                self.engine._death(turn, group, boss, dead_monster.actor_id)

    def process_boss_trial_round_end(self, turn: Message, group: int) -> None:
        if not self.is_boss_trial:
            return
        boss = None
        any_special_guard_alive = False
        for actor in self.engine.actors.values():
            if actor.actor_type != _ACTOR_MONSTER or actor.team_index != 1 or not _active(actor):
                continue
            if actor.is_boss:
                boss = actor
            elif actor.monster_table_id not in (BOSS_TRIAL_MONSTER_SUPPORT_BREAKER, BOSS_TRIAL_MONSTER_SUPPORT_DRUMMER):
                any_special_guard_alive = True
        if boss is None or not _active(boss):
            return

        # 1. 存活且未受控的鼓噪卫回合末为首领 +1 蓄势（上限 3 层）
        for actor in self.engine.actors.values():
            if (
                actor.actor_type == _ACTOR_MONSTER
                and actor.team_index == 1
                and actor.monster_table_id == BOSS_TRIAL_MONSTER_SUPPORT_DRUMMER
                and _active(actor)
                and not self.is_actor_control_locked(actor)
                and self.boss_momentum_stacks < BOSS_MOMENTUM_MAX_STACKS
            ):
                self.boss_momentum_stacks += 1
                self.emit_boss_mechanic_event(
                    turn, group, BOSS_MECHANIC_MOMENTUM_GAIN, actor.actor_id, boss.actor_id, self.boss_momentum_stacks,
                )

        # 2. 护势联防剩余回合扣减
        if self.boss_stance_remain_rounds > 0:
            self.boss_stance_remain_rounds -= 1
            if self.boss_stance_remain_rounds == 0:
                self.boss_stance_type = BOSS_STANCE_NONE

        # 3. 首领试炼周常五行词缀回合末首领压迫（木周 R2/5/8 回 4% 血；水周偶数回合 +1 层蓄势），控住首领就落空
        boss_locked = self.is_actor_control_locked(boss)
        if (
            self.boss_weekly_affix_id == BOSS_AFFIX_WOOD
            and is_wood_regen_round(self.engine.round_index)
            and not boss_locked
            and self.engine.configured.modifier(boss, BattleModifier.INCOMING_HEAL) >= 0.0
            and 0 < boss.attributes.health < boss.max_health
        ):
            raw_regen = max(1, (boss.max_health * BOSS_AFFIX_WOOD_BOSS_REGEN_HP_PCT) // 100)
            healed = landed_heal(boss, float(raw_regen))
            if healed > 0:
                boss.attributes.health += healed
                turn.events.add(
                    event_type=_EVENT_HEAL,
                    source_id=boss.actor_id,
                    target_id=boss.actor_id,
                    group_id=group,
                    value=healed,
                    target_health_after=boss.attributes.health,
                    target_mana_after=boss.attributes.mana,
                )
                self.emit_boss_mechanic_event(turn, group, BOSS_MECHANIC_WEEKLY_AFFIX_TRIGGER, boss.actor_id, boss.actor_id, healed)
        elif (
            self.boss_weekly_affix_id == BOSS_AFFIX_WATER
            and is_water_momentum_round(self.engine.round_index)
            and not boss_locked
            and self.boss_momentum_stacks < BOSS_MOMENTUM_MAX_STACKS
        ):
            self.boss_momentum_stacks += 1
            self.emit_boss_mechanic_event(
                turn, group, BOSS_MECHANIC_MOMENTUM_GAIN, boss.actor_id, boss.actor_id, self.boss_momentum_stacks,
            )

        # 4. 二阶段决战姿态（破釜）：全部特殊护卫阵亡或首领气血 <= 50%（火周提前至 <= 60%），仅触发一次；
        #    按木周回完血的气血判定
        phase_two_hp_pct = BOSS_AFFIX_FIRE_BOSS_PHASE_TWO_HP_PCT if self.boss_weekly_affix_id == BOSS_AFFIX_FIRE else 50
        if self.boss_phase < 2 and (not any_special_guard_alive or is_health_at_or_below_pct(boss.attributes.health, boss.max_health, phase_two_hp_pct)):
            self.boss_phase = 2
            has_next_round_cleave = any(
                e.source_actor_id == boss.actor_id and e.execute_round == self.engine.round_index + 1
                for e in self.active_telegraphs
            )
            self.next_phase2_cleave_telegraph_round = (
                self.engine.round_index + 2 if has_next_round_cleave else self.engine.round_index + 1
            )
            self.emit_boss_mechanic_event(turn, group, BOSS_MECHANIC_PHASE_TWO_ENRAGE, boss.actor_id, boss.actor_id, 2)

    def refresh_encounter_telegraphs(self) -> None:
        round_idx = self.engine.round_index
        kept: list[Message] = []
        for entry in self.active_telegraphs:
            if entry.execute_round >= round_idx:
                next_status = TELEGRAPH_STATUS_EXECUTING if entry.execute_round == round_idx else TELEGRAPH_STATUS_UPCOMING
                if entry.status != next_status:
                    entry.status = next_status
                    self.telegraph_state_version += 1
                    entry.state_version = self.telegraph_state_version
                kept.append(entry)
        self.active_telegraphs = kept

        if not self.is_festival_beast and not is_boss_trial_or_rescue_kind(self.boss_trial_kind):
            return

        boss = None
        rejuv_guard = None
        stance_guard = None
        other_guard = None
        for actor in self.engine.actors.values():
            if actor.actor_type != _ACTOR_MONSTER or actor.team_index != 1 or not _active(actor):
                continue
            if actor.is_boss:
                boss = actor
                continue
            mid = actor.monster_table_id
            if mid in (BOSS_TRIAL_MONSTER_SUPPORT_BREAKER, BOSS_TRIAL_MONSTER_SUPPORT_DRUMMER):
                continue
            if self.boss_trial_kind == BOSS_TRIAL_KIND_BREAK_DUAL_GUARD:
                if mid == BOSS_TRIAL_MONSTER_GUARD_REJUV and rejuv_guard is None:
                    rejuv_guard = actor
                elif mid == BOSS_TRIAL_MONSTER_GUARD_STANCE and stance_guard is None:
                    stance_guard = actor
                elif rejuv_guard is None:
                    rejuv_guard = actor
                elif stance_guard is None:
                    stance_guard = actor
            elif self.boss_trial_kind == BOSS_TRIAL_KIND_BREAK_REJUV:
                if rejuv_guard is None:
                    rejuv_guard = actor
            elif self.boss_trial_kind == BOSS_TRIAL_KIND_BREAK_STANCE:
                if stance_guard is None:
                    stance_guard = actor
            elif other_guard is None:
                other_guard = actor

        def has_entry(src_id: int, exec_round: int) -> bool:
            return any(e.source_actor_id == src_id and e.execute_round == exec_round for e in self.active_telegraphs)

        def pick_enemy_target(caster: Message) -> int:
            targets = self._collect_alive_enemies(caster)
            if self.protected_guard_actor_id in targets:  # 护卫救援：蓄力直指护卫，逼玩家保护或打断
                return self.protected_guard_actor_id
            return targets[self._rand_index(len(targets))] if targets else 0

        def owner_of(aid: int) -> int:
            a = self.engine.actors.get(aid)
            if a is None:
                return 0
            return a.owner_player_id if a.actor_type == _ACTOR_PET else a.actor_id

        def pick_cleave_targets(caster: Message, dual_target: bool) -> list[int]:
            targets = self._collect_alive_enemies(caster)
            if not targets:
                return []
            first = pick_enemy_target(caster)
            chosen = [first] if first else []
            if not dual_target or len(targets) < 2 or not chosen:
                return chosen
            first_owner = owner_of(first)
            diff_owner = [tid for tid in targets if tid != first and first_owner and owner_of(tid) != first_owner]
            fallback = [tid for tid in targets if tid != first and tid not in diff_owner]
            pool = diff_owner or fallback
            if pool:
                chosen.append(pool[self._rand_index(len(pool))])
            return chosen

        def make_entry(**kwargs) -> Message:
            self.telegraph_state_version += 1
            return self.engine.protocol.message("BattleTelegraphEntry", state_version=self.telegraph_state_version, **kwargs)

        # 0. 瑞兽迎春 R2/5/8/11 预告 -> R3/6/9/12 慢速重击
        if self.is_festival_beast:
            fb = self.request.activity_context.festival_beast
            exec_round = round_idx + fb.telegraph_lead_rounds
            if (
                boss is not None
                and exec_round <= self.engine.max_rounds
                and exec_round >= fb.first_heavy_round
                and (exec_round - fb.first_heavy_round) % fb.cycle_rounds == 0
                and not has_entry(boss.actor_id, exec_round)
            ):
                tid = pick_enemy_target(boss)
                if tid:
                    self.active_telegraphs.append(
                        make_entry(
                            source_actor_id=boss.actor_id,
                            target_actor_id=tid,
                            target_actor_ids=[tid],
                            telegraph_round=round_idx,
                            execute_round=exec_round,
                            intent_kind=TELEGRAPH_KIND_FESTIVAL_HEAVY_STRIKE,
                            status=TELEGRAPH_STATUS_UPCOMING,
                            label=encode(BattleText.TELEGRAPH_SPRING_HEAVY_CHARGE),
                        )
                    )
            return

        # 1. 首领蓄力重击：一阶段 R1/4/7/10/13；二阶段按 next_phase2_cleave_telegraph_round 每 2 回合循环
        boss_due = (
            (self.next_phase2_cleave_telegraph_round != 0 and round_idx == self.next_phase2_cleave_telegraph_round)
            if self.boss_phase >= 2
            else (round_idx % 3 == 1)
        )
        if boss is not None and boss_due and round_idx + 1 <= self.engine.max_rounds and not has_entry(boss.actor_id, round_idx + 1):
            if self.boss_trial_kind == BOSS_TRIAL_KIND_BARRIER:
                tid = pick_enemy_target(boss)
                self.active_telegraphs.append(
                    make_entry(
                        source_actor_id=boss.actor_id,
                        target_actor_id=tid,
                        target_actor_ids=[tid] if tid else [],
                        telegraph_round=round_idx,
                        execute_round=round_idx + 1,
                        intent_kind=TELEGRAPH_KIND_BOSS_MAGIC_STRIKE,
                        status=TELEGRAPH_STATUS_UPCOMING,
                        label=encode(BattleText.TELEGRAPH_BARRIER_HEAVY),
                    )
                )
            elif self.boss_trial_kind == BOSS_TRIAL_KIND_VENOM:
                self.active_telegraphs.append(
                    make_entry(
                        source_actor_id=boss.actor_id,
                        target_actor_id=0,
                        telegraph_round=round_idx,
                        execute_round=round_idx + 1,
                        intent_kind=TELEGRAPH_KIND_BOSS_VENOM_AOE,
                        status=TELEGRAPH_STATUS_UPCOMING,
                        label=encode(BattleText.TELEGRAPH_VENOM_SURGE),
                    )
                )
            elif self.boss_trial_kind == BOSS_TRIAL_KIND_WILD_WIND:
                dual = self.initial_attacker_human_count >= 3
                targets = pick_cleave_targets(boss, dual)
                self.active_telegraphs.append(
                    make_entry(
                        source_actor_id=boss.actor_id,
                        target_actor_id=targets[0] if targets else 0,
                        target_actor_ids=targets,
                        telegraph_round=round_idx,
                        execute_round=round_idx + 1,
                        intent_kind=TELEGRAPH_KIND_WILD_WIND_GUST,
                        status=TELEGRAPH_STATUS_UPCOMING,
                        label=encode(BattleText.TELEGRAPH_GALE_EYE),
                    )
                )
            else:
                dual = self.is_boss_trial and self.initial_attacker_human_count >= 3
                targets = pick_cleave_targets(boss, dual)
                self.active_telegraphs.append(
                    make_entry(
                        source_actor_id=boss.actor_id,
                        target_actor_id=targets[0] if targets else 0,
                        target_actor_ids=targets,
                        telegraph_round=round_idx,
                        execute_round=round_idx + 1,
                        intent_kind=TELEGRAPH_KIND_SLOW_CLEAVE,
                        status=TELEGRAPH_STATUS_UPCOMING,
                        label=encode(
                            BattleText.TELEGRAPH_DUAL_CLEAVE if len(targets) >= 2 else BattleText.TELEGRAPH_CHARGED_CLEAVE
                        ),
                    )
                )
            if self.boss_phase >= 2:
                self.next_phase2_cleave_telegraph_round = round_idx + 2

        # 2. 敌方护卫周期机制预告（支持单卫与双卫同阵并行）
        if boss is None:
            return
        if rejuv_guard is not None and is_boss_rejuv_trial_kind(self.boss_trial_kind):
            trigger_mod = 1 if (self.boss_trial_kind == BOSS_TRIAL_KIND_BREAK_REJUV and self.battle_difficulty >= 2) else 2
            if round_idx % 3 == trigger_mod and round_idx + 1 <= self.engine.max_rounds and not has_entry(rejuv_guard.actor_id, round_idx + 1):
                self.active_telegraphs.append(
                    make_entry(
                        source_actor_id=rejuv_guard.actor_id,
                        target_actor_id=boss.actor_id,
                        target_actor_ids=[boss.actor_id],
                        telegraph_round=round_idx,
                        execute_round=round_idx + 1,
                        intent_kind=TELEGRAPH_KIND_GUARD_HEAL,
                        status=TELEGRAPH_STATUS_UPCOMING,
                        label=encode(
                            BattleText.TELEGRAPH_REJUVENATE_ADV if self.battle_difficulty >= 2
                            else BattleText.TELEGRAPH_REJUVENATE
                        ),
                    )
                )
        if stance_guard is not None and is_boss_stance_trial_kind(self.boss_trial_kind):
            if round_idx % 3 == 1 and not has_entry(stance_guard.actor_id, round_idx):
                chosen_type = self.choose_dynamic_stance_type(round_idx)
                is_phys = chosen_type == BOSS_STANCE_PHYSICAL
                self.active_telegraphs.append(
                    make_entry(
                        source_actor_id=stance_guard.actor_id,
                        target_actor_id=boss.actor_id,
                        target_actor_ids=[boss.actor_id],
                        telegraph_round=round_idx,
                        execute_round=round_idx,
                        intent_kind=TELEGRAPH_KIND_GUARD_STANCE_PHYS if is_phys else TELEGRAPH_KIND_GUARD_STANCE_MAGIC,
                        status=TELEGRAPH_STATUS_EXECUTING,
                        label=encode(
                            BattleText.TELEGRAPH_STANCE_PHYS if is_phys else BattleText.TELEGRAPH_STANCE_MAGIC
                        ),
                    )
                )
        if other_guard is not None and self.boss_trial_kind == BOSS_TRIAL_KIND_BARRIER:
            if round_idx % 3 == 1 and not has_entry(other_guard.actor_id, round_idx):
                self.active_telegraphs.append(
                    make_entry(
                        source_actor_id=other_guard.actor_id,
                        target_actor_id=boss.actor_id,
                        target_actor_ids=[boss.actor_id],
                        telegraph_round=round_idx,
                        execute_round=round_idx,
                        intent_kind=TELEGRAPH_KIND_GUARD_SHIELD,
                        status=TELEGRAPH_STATUS_EXECUTING,
                        label=encode(BattleText.TELEGRAPH_BARRIER_WARD),
                    )
                )
        elif other_guard is not None and self.boss_trial_kind == BOSS_TRIAL_KIND_VENOM:
            if round_idx % 3 == 1 and round_idx + 1 <= self.engine.max_rounds and not has_entry(other_guard.actor_id, round_idx + 1):
                tid = pick_enemy_target(other_guard)
                self.active_telegraphs.append(
                    make_entry(
                        source_actor_id=other_guard.actor_id,
                        target_actor_id=tid,
                        target_actor_ids=[tid] if tid else [],
                        telegraph_round=round_idx,
                        execute_round=round_idx + 1,
                        intent_kind=TELEGRAPH_KIND_GUARD_BIND,
                        status=TELEGRAPH_STATUS_UPCOMING,
                        label=encode(BattleText.TELEGRAPH_SOUL_SHACKLE),
                    )
                )

    def execute_slow_and_guardian_actions(self, turn: Message) -> None:
        if not self.active_telegraphs:
            return
        due = list(self.active_telegraphs)
        round_resolved: list[Message] = []

        def record_resolved(base: Message, status: int, text: BattleText) -> None:
            res = type(base)()
            res.CopyFrom(base)
            res.status = status
            self.telegraph_state_version += 1
            res.state_version = self.telegraph_state_version
            res.label = encode(text)
            turn.resolved_telegraphs.add().CopyFrom(res)
            round_resolved.append(res)

        def deal_boss_strike(source: Message, target: Message, dmg_type: int, scale: float, group: int) -> None:
            rule = BattleSkill(
                base_damage=10.0 * scale,
                physical=(dmg_type == _DAMAGE_PHYSICAL),
                damage_type=dmg_type,
                attack_multiplier=scale,
            )
            attack = None
            if dmg_type == _DAMAGE_MAGIC:
                configured = self.engine.configured
                attack = max(configured.effective_magic_attack(source), configured.effective_physical_attack(source))
            self.engine._damage(
                turn, group, source, target, rule, base=10.0 * scale,
                primary_target_id=target.actor_id, attack=attack,
            )

        for entry in due:
            if entry.execute_round != self.engine.round_index:
                continue
            source = self.engine.actors.get(entry.source_actor_id)
            if source is None or not _active(source):
                if entry.intent_kind == TELEGRAPH_KIND_FESTIVAL_HEAVY_STRIKE:
                    record_resolved(entry, TELEGRAPH_STATUS_CANCELLED_BY_CONTROL, BattleText.TELEGRAPH_SPRING_BOSS_DOWN)
                continue

            if self.is_actor_control_locked(source):
                if entry.intent_kind == TELEGRAPH_KIND_FESTIVAL_HEAVY_STRIKE:
                    record_resolved(entry, TELEGRAPH_STATUS_CANCELLED_BY_CONTROL, BattleText.TELEGRAPH_SPRING_CC_CANCEL)
                elif self.is_boss_trial:
                    self.engine._group += 1
                    grp = self.engine._group
                    if entry.intent_kind in (
                        TELEGRAPH_KIND_SLOW_CLEAVE,
                        TELEGRAPH_KIND_BOSS_MAGIC_STRIKE,
                        TELEGRAPH_KIND_BOSS_VENOM_AOE,
                        TELEGRAPH_KIND_WILD_WIND_GUST,
                    ):
                        self.apply_boss_exposed(source.actor_id, BOSS_EXPOSED_FULL_PCT, self.engine.round_index + 1)
                        self.engine.trial_tracker.cleave_parry_count += 1
                        self.emit_boss_mechanic_event(
                            turn, grp, BOSS_MECHANIC_CLEAVE_PARRY_EXPOSE, source.actor_id, source.actor_id, BOSS_EXPOSED_FULL_PCT,
                        )
                        record_resolved(
                            entry,
                            TELEGRAPH_STATUS_CANCELLED_BY_CONTROL,
                            BattleText.TELEGRAPH_GALE_CC_CANCEL
                            if entry.intent_kind == TELEGRAPH_KIND_WILD_WIND_GUST
                            else BattleText.TELEGRAPH_HEAVY_CC_CANCEL,
                        )
                    elif entry.intent_kind == TELEGRAPH_KIND_GUARD_HEAL:
                        boss = self._find_alive_boss()
                        if boss is not None:
                            self.trigger_rejuv_backlash(source.actor_id, boss, turn, grp)
                        record_resolved(entry, TELEGRAPH_STATUS_CANCELLED_BY_CONTROL, BattleText.TELEGRAPH_REJUVENATE_CC_CANCEL)
                    elif entry.intent_kind in (TELEGRAPH_KIND_GUARD_STANCE_PHYS, TELEGRAPH_KIND_GUARD_STANCE_MAGIC):
                        self.engine.trial_tracker.stance_break_count += 1
                        self.apply_boss_exposed(source.actor_id, BOSS_EXPOSED_FULL_PCT, self.engine.round_index + 1)
                        boss = self._find_alive_boss()
                        if boss is not None:
                            self.apply_boss_exposed(boss.actor_id, BOSS_EXPOSED_FULL_PCT, self.engine.round_index + 1)
                            self.emit_boss_mechanic_event(
                                turn, grp, BOSS_MECHANIC_STANCE_BREAK, source.actor_id, boss.actor_id, BOSS_EXPOSED_FULL_PCT,
                            )
                        record_resolved(entry, TELEGRAPH_STATUS_CANCELLED_BY_CONTROL, BattleText.TELEGRAPH_STANCE_CC_CANCEL)
                    elif entry.intent_kind in (TELEGRAPH_KIND_GUARD_SHIELD, TELEGRAPH_KIND_GUARD_BIND):
                        self.engine.trial_tracker.stance_break_count += 1
                        boss = self._find_alive_boss()
                        if boss is not None:
                            self.apply_boss_exposed(boss.actor_id, BOSS_EXPOSED_PARTIAL_PCT, self.engine.round_index + 1)
                            self.emit_boss_mechanic_event(
                                turn, grp, BOSS_MECHANIC_STANCE_BREAK, source.actor_id, boss.actor_id, BOSS_EXPOSED_PARTIAL_PCT,
                            )
                        record_resolved(
                            entry,
                            TELEGRAPH_STATUS_CANCELLED_BY_CONTROL,
                            BattleText.TELEGRAPH_BARRIER_CC_CANCEL
                            if entry.intent_kind == TELEGRAPH_KIND_GUARD_SHIELD
                            else BattleText.TELEGRAPH_SHACKLE_CC_CANCEL,
                        )
                continue

            kind = entry.intent_kind
            if kind == TELEGRAPH_KIND_FESTIVAL_HEAVY_STRIKE:
                target = self.engine.actors.get(entry.target_actor_id)
                if target is None or not _active(target):
                    record_resolved(entry, TELEGRAPH_STATUS_CANCELLED_TARGET_INVALID, BattleText.TELEGRAPH_SPRING_TARGET_INVALID)
                    continue
                self.engine._group += 1
                grp = self.engine._group
                self.engine._event(turn, grp, 1, source, target)
                scale = (
                    self.request.activity_context.festival_beast.heavy_damage_percent / 100.0
                    if self.is_festival_beast
                    else 1.8
                )
                deal_boss_strike(source, target, _DAMAGE_PHYSICAL, scale, grp)
                record_resolved(entry, TELEGRAPH_STATUS_EXECUTED, BattleText.TELEGRAPH_SPRING_EXECUTED)
            elif kind in (TELEGRAPH_KIND_SLOW_CLEAVE, TELEGRAPH_KIND_BOSS_MAGIC_STRIKE, TELEGRAPH_KIND_WILD_WIND_GUST):
                target_ids = list(entry.target_actor_ids) or ([entry.target_actor_id] if entry.target_actor_id else [])
                if not target_ids:
                    continue
                is_wind_gust = kind == TELEGRAPH_KIND_WILD_WIND_GUST
                is_magic = kind == TELEGRAPH_KIND_BOSS_MAGIC_STRIKE or is_wind_gust
                dmg_type = _DAMAGE_MAGIC if is_magic else _DAMAGE_PHYSICAL
                scale = (
                    1.75
                    if is_wind_gust
                    else ((2.0 if self.battle_difficulty >= 2 else 1.7) if is_magic else (2.1 if self.battle_difficulty >= 2 else 1.8))
                )
                if self.is_boss_trial:
                    if self.boss_momentum_stacks > 0:
                        scale *= 1.0 + (self.boss_momentum_stacks * BOSS_MOMENTUM_PER_STACK_PCT) / 100.0
                    if self.boss_phase >= 2:
                        scale *= 1.10
                    if self.boss_weekly_affix_id == BOSS_AFFIX_EARTH:
                        scale *= BOSS_AFFIX_EARTH_BOSS_CLEAVE_MULTIPLIER
                valid_targets = 0
                invalid_targets = 0
                parried_targets = 0
                for tid in target_ids:
                    target = self.engine.actors.get(tid)
                    owner_id = 0
                    if target is not None:
                        owner_id = (
                            target.owner_player_id if target.actor_type == _ACTOR_PET
                            else (target.actor_id if target.actor_type == _ACTOR_PLAYER else 0)
                        )
                    if owner_id and self.is_boss_trial:
                        self.engine.trial_tracker.self_cleaves_targeted_by_player[owner_id] = (
                            self.engine.trial_tracker.self_cleaves_targeted_by_player.get(owner_id, 0) + 1
                        )
                    if target is None or not _active(target):
                        invalid_targets += 1
                        continue
                    valid_targets += 1
                    was_defending = bool(target.is_defending)
                    had_protection = self.actor_has_boss_cleave_parry_protection(target, dmg_type)
                    ev_before = len(turn.events)
                    self.engine._group += 1
                    grp = self.engine._group
                    self.engine._event(turn, grp, 1, source, target)
                    deal_boss_strike(source, target, dmg_type, scale, grp)
                    triggered_shield_or_reflect = any(
                        (ev.event_type == _EVENT_SHIELD and ev.target_id == target.actor_id and ev.absorbed > 0)
                        or (ev.event_type == 3 and ev.hit_kind == _HIT_REFLECT and ev.source_id == target.actor_id)
                        for ev in turn.events[ev_before:]
                    )
                    if was_defending or had_protection or triggered_shield_or_reflect:
                        parried_targets += 1
                        if owner_id and self.is_boss_trial:
                            self.engine.trial_tracker.self_cleaves_parried_by_player[owner_id] = (
                                self.engine.trial_tracker.self_cleaves_parried_by_player.get(owner_id, 0) + 1
                            )
                    elif is_wind_gust and target.attributes.health == 0:
                        self.engine.trial_tracker.boss_wind_hit_unprotected_death = True
                if self.is_boss_trial:
                    self.boss_momentum_stacks = 0
                    if valid_targets == 0:
                        record_resolved(entry, TELEGRAPH_STATUS_CANCELLED_TARGET_INVALID, BattleText.TELEGRAPH_CLEAVE_TARGET_INVALID)
                    else:
                        self.engine._group += 1
                        grp = self.engine._group
                        if parried_targets == len(target_ids) and invalid_targets == 0:
                            self.apply_boss_exposed(source.actor_id, BOSS_EXPOSED_FULL_PCT, self.engine.round_index + 1)
                            self.engine.trial_tracker.cleave_parry_count += 1
                            self.emit_boss_mechanic_event(
                                turn, grp, BOSS_MECHANIC_CLEAVE_PARRY_EXPOSE, source.actor_id, source.actor_id, BOSS_EXPOSED_FULL_PCT,
                            )
                            self.on_boss_weekly_affix_parry_triggered(source.actor_id, turn, grp)
                        elif len(target_ids) >= 2 and parried_targets >= 1:
                            self.apply_boss_exposed(source.actor_id, BOSS_EXPOSED_PARTIAL_PCT, self.engine.round_index + 1)
                            self.engine.trial_tracker.cleave_parry_count += 1
                            self.emit_boss_mechanic_event(
                                turn, grp, BOSS_MECHANIC_CLEAVE_PARRY_EXPOSE, source.actor_id, source.actor_id, BOSS_EXPOSED_PARTIAL_PCT,
                            )
                            self.on_boss_weekly_affix_parry_triggered(source.actor_id, turn, grp)
                        record_resolved(entry, TELEGRAPH_STATUS_EXECUTED, BattleText.TELEGRAPH_CLEAVE_EXECUTED)
            elif kind == TELEGRAPH_KIND_BOSS_VENOM_AOE:
                targets = self._collect_alive_enemies(source)
                if not targets:
                    continue
                self.engine._group += 1
                grp = self.engine._group
                scale = 1.05 if self.battle_difficulty >= 2 else 0.85
                if self.is_boss_trial:
                    if self.boss_momentum_stacks > 0:
                        scale *= 1.0 + (self.boss_momentum_stacks * BOSS_MOMENTUM_PER_STACK_PCT) / 100.0
                    if self.boss_phase >= 2:
                        scale *= 1.10
                    if self.boss_weekly_affix_id == BOSS_AFFIX_EARTH:
                        scale *= BOSS_AFFIX_EARTH_BOSS_CLEAVE_MULTIPLIER
                valid_targets = 0
                parried_targets = 0
                for tid in targets:
                    target = self.engine.actors.get(tid)
                    if target is None or not _active(target):
                        continue
                    valid_targets += 1
                    owner_id = (
                        target.owner_player_id if target.actor_type == _ACTOR_PET
                        else (target.actor_id if target.actor_type == _ACTOR_PLAYER else 0)
                    )
                    if owner_id and self.is_boss_trial:
                        self.engine.trial_tracker.self_cleaves_targeted_by_player[owner_id] = (
                            self.engine.trial_tracker.self_cleaves_targeted_by_player.get(owner_id, 0) + 1
                        )
                    was_defending = bool(target.is_defending)
                    had_protection = self.actor_has_boss_cleave_parry_protection(target, _DAMAGE_MAGIC)
                    ev_before = len(turn.events)
                    deal_boss_strike(source, target, _DAMAGE_MAGIC, scale, grp)
                    triggered_shield_or_reflect = any(
                        (ev.event_type == _EVENT_SHIELD and ev.target_id == target.actor_id and ev.absorbed > 0)
                        or (ev.event_type == 3 and ev.hit_kind == _HIT_REFLECT and ev.source_id == target.actor_id)
                        for ev in turn.events[ev_before:]
                    )
                    if was_defending or had_protection or triggered_shield_or_reflect:
                        parried_targets += 1
                        if owner_id and self.is_boss_trial:
                            self.engine.trial_tracker.self_cleaves_parried_by_player[owner_id] = (
                                self.engine.trial_tracker.self_cleaves_parried_by_player.get(owner_id, 0) + 1
                            )
                if self.is_boss_trial:
                    self.boss_momentum_stacks = 0
                    if valid_targets > 0 and parried_targets == valid_targets:
                        self.apply_boss_exposed(source.actor_id, BOSS_EXPOSED_FULL_PCT, self.engine.round_index + 1)
                        self.engine.trial_tracker.cleave_parry_count += 1
                        self.emit_boss_mechanic_event(
                            turn, grp, BOSS_MECHANIC_CLEAVE_PARRY_EXPOSE, source.actor_id, source.actor_id, BOSS_EXPOSED_FULL_PCT,
                        )
                        self.on_boss_weekly_affix_parry_triggered(source.actor_id, turn, grp)
                    elif valid_targets >= 2 and parried_targets * 2 >= valid_targets:
                        self.apply_boss_exposed(source.actor_id, BOSS_EXPOSED_PARTIAL_PCT, self.engine.round_index + 1)
                        self.engine.trial_tracker.cleave_parry_count += 1
                        self.emit_boss_mechanic_event(
                            turn, grp, BOSS_MECHANIC_CLEAVE_PARRY_EXPOSE, source.actor_id, source.actor_id, BOSS_EXPOSED_PARTIAL_PCT,
                        )
                        self.on_boss_weekly_affix_parry_triggered(source.actor_id, turn, grp)
                record_resolved(entry, TELEGRAPH_STATUS_EXECUTED, BattleText.TELEGRAPH_VENOM_EXECUTED)
            elif kind == TELEGRAPH_KIND_GUARD_HEAL:
                boss = self._find_alive_boss()
                if boss is None or not _active(boss):
                    continue
                inc_mod = self.engine.configured.modifier(boss, BattleModifier.INCOMING_HEAL)
                anti_heal_suppressed = inc_mod < 0.0
                received = max(0.0, 1.0 + inc_mod)
                self.engine._group += 1
                grp = self.engine._group
                healed = 0
                if received > 0.0:
                    pct = 10 if self.battle_difficulty >= 2 else 8
                    raw_heal = max(1, (boss.max_health * pct) // 100)
                    healed = landed_heal(boss, float(raw_heal) * received)
                    boss.attributes.health += healed
                    self.engine.trial_tracker.record_monster_heal(source, boss, healed)
                    turn.events.add(
                        event_type=_EVENT_HEAL,
                        source_id=source.actor_id,
                        target_id=boss.actor_id,
                        group_id=grp,
                        value=healed,
                        target_health_after=boss.attributes.health,
                        target_mana_after=boss.attributes.mana,
                    )
                if anti_heal_suppressed:
                    self.boss_disheartened_until_round = self.engine.round_index + 1
                    self.emit_boss_mechanic_event(turn, grp, BOSS_MECHANIC_ANTI_HEAL_DISHEARTEN, source.actor_id, boss.actor_id, 15)
                elif self.battle_difficulty >= 2 and healed > 0:
                    effects = self.engine.effects
                    debuffs = [
                        idx for idx, b in enumerate(boss.buffs) if effects.is_debuff(b) and not effects.is_listener(b)
                    ]
                    if debuffs:  # 净化一项：先摘配置化减益，没有再摘旧式减益
                        configured = (
                            idx for idx in debuffs
                            if (rule := effects.rules.get(boss.buffs[idx].buff_table_id)) is not None and rule.battle_op
                        )
                        effects._remove(boss, next(configured, debuffs[0]), turn, grp, 0)
                        self.emit_boss_mechanic_event(turn, grp, BOSS_MECHANIC_REJUV_CLEANSE, source.actor_id, boss.actor_id, 1)
                record_resolved(entry, TELEGRAPH_STATUS_EXECUTED, BattleText.TELEGRAPH_REJUVENATE_EXECUTED)
            elif kind in (TELEGRAPH_KIND_GUARD_STANCE_PHYS, TELEGRAPH_KIND_GUARD_STANCE_MAGIC):
                boss = self._find_alive_boss()
                if boss is None or not _active(boss):
                    continue
                self.engine._group += 1
                grp = self.engine._group
                self.boss_stance_type = BOSS_STANCE_PHYSICAL if kind == TELEGRAPH_KIND_GUARD_STANCE_PHYS else BOSS_STANCE_MAGIC
                self.boss_stance_remain_rounds = 3
                self.last_chosen_stance_type = self.boss_stance_type
                turn.events.add(
                    event_type=_EVENT_BUFF_ADD,
                    source_id=source.actor_id,
                    target_id=boss.actor_id,
                    group_id=grp,
                    value=self.boss_stance_type,
                )
                if (
                    self.boss_trial_kind == BOSS_TRIAL_KIND_BREAK_STANCE
                    and self.battle_difficulty >= 2
                    and self.boss_momentum_stacks < BOSS_MOMENTUM_MAX_STACKS
                ):
                    self.boss_momentum_stacks += 1
                    self.emit_boss_mechanic_event(
                        turn, grp, BOSS_MECHANIC_MOMENTUM_GAIN, source.actor_id, boss.actor_id, self.boss_momentum_stacks,
                    )
                record_resolved(
                    entry,
                    TELEGRAPH_STATUS_EXECUTED,
                    BattleText.TELEGRAPH_STANCE_PHYS_EXECUTED
                    if self.boss_stance_type == BOSS_STANCE_PHYSICAL
                    else BattleText.TELEGRAPH_STANCE_MAGIC_EXECUTED,
                )
            elif kind == TELEGRAPH_KIND_GUARD_SHIELD:
                boss = self._find_alive_boss()
                if boss is None or not _active(boss):
                    continue
                self.engine._group += 1
                grp = self.engine._group
                pct = 18 if self.battle_difficulty >= 2 else 12
                add_shield = max(1, (boss.max_health * pct) // 100)
                self.boss_barrier_shield = min(U64_MAX, self.boss_barrier_shield + add_shield)
                self.boss_barrier_shield_capacity = self.boss_barrier_shield
                turn.events.add(
                    event_type=_EVENT_SHIELD,
                    source_id=source.actor_id,
                    target_id=boss.actor_id,
                    group_id=grp,
                    value=add_shield,
                    shield_after=self.boss_barrier_shield,
                )
                record_resolved(entry, TELEGRAPH_STATUS_EXECUTED, BattleText.TELEGRAPH_BARRIER_EXECUTED)
            elif kind == TELEGRAPH_KIND_GUARD_BIND:
                target = self.engine.actors.get(entry.target_actor_id)
                if target is None or not _active(target):
                    continue
                self.engine._group += 1
                grp = self.engine._group
                if self.engine.rng.percent(min(100, target.combat.resist_forget + target.combat.resist_all_ailment)):
                    self.engine._event(turn, grp, _EVENT_RESIST, source, target)
                    tracker = self.engine.trial_tracker
                    if owner_id := tracker._owner_player_id(target):  # 宝宝抗住也算主人的
                        tracker.anti_control_or_season_skill_players.add(owner_id)
                    record_resolved(entry, TELEGRAPH_STATUS_EXECUTED, BattleText.TELEGRAPH_SHACKLE_RESISTED)
                    continue
                drain = min(target.attributes.mana, max(1, (target.max_mana * 15) // 100))
                if drain > 0:
                    target.attributes.mana -= drain
                    turn.events.add(
                        event_type=_EVENT_MANA,
                        source_id=source.actor_id,
                        target_id=target.actor_id,
                        group_id=grp,
                        value=drain,
                        mana_delta=-drain,
                        target_health_after=target.attributes.health,
                        target_mana_after=target.attributes.mana,
                    )
                record_resolved(entry, TELEGRAPH_STATUS_EXECUTED, BattleText.TELEGRAPH_SHACKLE_EXECUTED)

        if round_resolved:
            self.last_resolved_telegraphs = round_resolved

    def try_dispel_boss_stance(self, source: Message, target: Message, turn: Message, group: int) -> None:
        if not self.is_boss_trial or source.team_index == target.team_index or target.team_index != 1:
            return
        dispelled_any = False
        if is_boss_stance_trial_kind(self.boss_trial_kind) and self.boss_stance_type != BOSS_STANCE_NONE:
            self.boss_stance_type = BOSS_STANCE_NONE
            self.boss_stance_remain_rounds = 0
            self.engine.trial_tracker.guard_stance_dispelled = True
            self.engine.trial_tracker.stance_break_count += 1
            dispelled_any = True
            for actor in self.engine.actors.values():
                if actor.actor_type != _ACTOR_MONSTER or actor.team_index != 1 or not _active(actor):
                    continue
                if (
                    actor.is_boss
                    or actor.monster_table_id == BOSS_TRIAL_MONSTER_GUARD_STANCE
                    or (
                        self.boss_trial_kind == BOSS_TRIAL_KIND_BREAK_STANCE
                        and actor.monster_table_id not in (BOSS_TRIAL_MONSTER_SUPPORT_BREAKER, BOSS_TRIAL_MONSTER_SUPPORT_DRUMMER)
                    )
                ):
                    self.apply_boss_exposed(actor.actor_id, BOSS_EXPOSED_FULL_PCT, self.engine.round_index + 1)
            self.emit_boss_mechanic_event(turn, group, BOSS_MECHANIC_STANCE_BREAK, source.actor_id, target.actor_id, BOSS_EXPOSED_FULL_PCT)
        if self.boss_momentum_stacks > 0:
            self.boss_momentum_stacks = 0
            dispelled_any = True
        if dispelled_any:
            self.engine.trial_tracker.record_effective_contribution(source)
            self.on_boss_weekly_affix_dispel_triggered(source.actor_id, turn, group)

    def advance_round_cleanup(self) -> None:
        round_idx = self.engine.round_index
        self.attacker_triggered_stance_counter_this_round.clear()
        self.exposed_actors = {aid: st for aid, st in self.exposed_actors.items() if st[1] >= round_idx}
        self.sunder_until_round = {aid: until for aid, until in self.sunder_until_round.items() if until >= round_idx}
        self.update_polarity_for_round()
        self.refresh_encounter_telegraphs()

    def fill_state_snapshot(self, state: Message) -> None:
        if self.active_polarity:
            state.active_polarity = self.active_polarity
            state.next_polarity_switch_round = self.next_polarity_switch_round()
        if self.protected_guard_actor_id:
            state.protected_guard_actor_id = self.protected_guard_actor_id
        if self.boss_trial_kind != BOSS_TRIAL_KIND_NONE:
            state.boss_trial_kind = self.boss_trial_kind
            state.battle_difficulty = self.battle_difficulty
        if self.is_boss_trial:
            state.boss_phase = self.boss_phase
            state.boss_momentum_stacks = self.boss_momentum_stacks
            if self.boss_weekly_affix_id != BOSS_AFFIX_NONE:
                state.boss_weekly_affix_id = self.boss_weekly_affix_id
            if self.boss_stance_type != BOSS_STANCE_NONE and self.boss_stance_remain_rounds > 0:
                state.boss_stance_type = self.boss_stance_type
                state.boss_stance_remain_rounds = self.boss_stance_remain_rounds
            boss = self._find_alive_boss()
            if boss is not None:
                exp = self.exposed_actors.get(boss.actor_id)
                if exp is not None and exp[1] >= self.engine.round_index:
                    state.boss_exposed_pct = exp[0]
                    state.boss_exposed_until_round = exp[1]
        for resolved in self.last_resolved_telegraphs:
            state.last_resolved_telegraphs.add().CopyFrom(resolved)
        if self.engine.outcome == 0:
            for entry in self.active_telegraphs:
                state.telegraphs.add().CopyFrom(entry)


# ---------------------------------------------------------------------------
# 8. 战法 V3 配置化技能与状态控制器（对照 configured_battle_effects.cpp）
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class EffectContext:
    """一条技能效果或一段伤害的施放上下文（对照 C++ `EffectContext`）。"""

    skill_id: int = 0
    rank: int = 1
    origin: int = BattleDamageOrigin.DIRECT
    scale: float = 1.0
    primary_target_id: int = 0
    paid_health: int = 0
    paid_mana: int = 0
    actual_damage: int = 0
    instigator_id: int = 0
    periodic_state: int = 0
    hit_index: int = 0
    # 同一目标上本次施放已结算的伤害 / 治疗 / 护盾段数：后段减伤与「只加首段」的法宝看它。
    hit_ordinal: int = 0
    heal_ordinal: int = 0
    shield_ordinal: int = 0
    critical: bool = False
    equipment_heal: bool = False
    healing_snapshot: bool = False
    is_multi_target: bool = False
    is_prepared_cast: bool = False
    primary_focus_bonus: bool = False
    is_primary_focus: bool = False


# 当场结算、不挂条目的操作（对照 C++ `Persistent` 的反面）。
_INSTANT_EFFECT_OPS = frozenset({
    BattleEffectOp.DAMAGE,
    BattleEffectOp.HEAL,
    BattleEffectOp.RESTORE_MANA,
    BattleEffectOp.DISPEL_DEBUFF,
    BattleEffectOp.DISPEL_BUFF,
    BattleEffectOp.CONSUME_PERIODIC,
    BattleEffectOp.EXTEND_PERIODIC,
    BattleEffectOp.DRAIN_MANA,
    BattleEffectOp.RETREAT_PET,
    BattleEffectOp.COPY_TARGET_SKILL,
})


def _matches_damage(row: BattleBuff, damage_kind: int) -> bool:
    return row.damage_filter == 0 or row.damage_filter == (1 if damage_kind == _DAMAGE_PHYSICAL else 2)


def _basic_attack_rule(damage_kind: int) -> BattleSkill:
    return BattleSkill(10.0, physical=damage_kind == _DAMAGE_PHYSICAL)


class ConfiguredAbilitiesController:
    """承载 `battle_model == 1` 战法、策略副目标、蓄力释放、受击易伤、免控与专修禁攻规则。"""

    def __init__(self, engine: TurnEngine):
        self.engine = engine
        # 控制递减：单位 → (窗口内已中的行动控制次数, 最近一次中控的回合)
        self._control_landed: dict[int, tuple[int, int]] = {}

    @staticmethod
    def subject_allowed(actor: Message, rule: BattleSkill) -> bool:
        """判定单位是否满足战法主体掩码与解锁等级。"""
        mask = 2 if actor.actor_type == _ACTOR_PET else 1
        return rule.battle_model == 1 and (rule.caster_mask & mask) != 0 and actor.level >= rule.unlock_level

    def configured_rank(self, actor: Message, rule: BattleSkill, skill_id: int) -> int:
        return actor.skill_ranks.get(skill_id, 0) if self.subject_allowed(actor, rule) else 0

    def has_configured_buffs(self, actor: Message) -> bool:
        rules = self.engine.effects.rules
        return any(
            (row := rules.get(entry.buff_table_id)) is not None and row.battle_op != BattleEffectOp.NONE
            for entry in actor.buffs
        )

    def has_tag(self, actor: Message, tag: str) -> bool:
        """单位身上是否有带该标签的条目；空标签视为满足（对照 `HasBuffTag`）。"""
        rules = self.engine.effects.rules
        return not tag or any(
            (row := rules.get(entry.buff_table_id)) is not None and tag in row.tags for entry in actor.buffs
        )

    def has_state(self, actor: Message, state_kind: int) -> bool:
        """判定单位是否带有指定 `BattleStateKind` 配置化控制状态。"""
        rules = self.engine.effects.rules
        for entry in actor.buffs:
            row = rules.get(entry.buff_table_id)
            if row is not None and row.battle_op == BattleEffectOp.CONTROL and row.state_kind == state_kind:
                return True
        return False

    def modifier(self, actor: Message, kind: int, breakdown: Message | None = None) -> float:
        """按最强正项与最强负项之和汇总配置化属性/伤害修正，要明细时逐条写进 `breakdown`（对照 `ConfiguredModifier`）。"""
        selected = ModifierSelection()
        rules = self.engine.effects.rules
        for entry in actor.buffs:
            row = rules.get(entry.buff_table_id)
            if (
                row is None
                or row.battle_op not in (BattleEffectOp.MODIFIER, BattleEffectOp.GROWING_AURA)
                or row.modifier_stat != kind
            ):
                continue
            caster = self.engine.actors.get(entry.caster_id) if row.require_living_caster else None
            available = not row.require_living_caster or (caster is not None and _active(caster))
            stacks = entry.stacks if row.battle_op == BattleEffectOp.GROWING_AURA else 1
            value = row.ratio * stacks
            index = -1
            if breakdown is not None:
                index, skill_id = len(breakdown.sources), entry.source_skill_id
                breakdown.sources.add(
                    kind=2 if self.engine.effects.is_listener(entry) else 3,
                    effect_kind=2 if kind == BattleModifier.OUTGOING_SHIELD else 1,
                    buff_instance_id=entry.buff_id, skill_table_id=skill_id,
                    name=(encode_table("Skill", skill_id, "name") if skill_id in self.engine.skills.rules
                          else encode(BattleText.STATUS_FALLBACK_NAME, entry.buff_table_id)),
                    raw_bonus_bps=value * 10_000, remain_rounds=entry.remain_rounds, infinite=row.infinite,
                    reason=encode(BattleText.MODIFIER_STRONGER_OVERRIDE if available
                                  else BattleText.MODIFIER_REQUIRE_LIVING_CASTER),
                )
            if available:
                selected.consider(value, index)
        if breakdown is not None:
            selected.project(breakdown)
        return selected.total()

    def is_physical_forbidden(self, actor: Message) -> bool:
        return self.modifier(actor, BattleModifier.FORBID_PHYSICAL) > 0.0

    def is_magic_forbidden(self, actor: Message) -> bool:
        return self.modifier(actor, BattleModifier.FORBID_MAGIC) > 0.0

    def is_basic_attack_blocked(self, actor: Message) -> bool:
        return self.has_state(actor, BattleStateKind.SEAL_PHYSICAL) or self.is_physical_forbidden(actor)

    def seal_block(self, actor: Message, rule: BattleSkill) -> SkillBlockReason:
        """被封灵、封物、封法或专修禁攻中的哪一种挡住，没被封是 NONE；三种技能模型同一口径（对照 `CheckSkillCastable`）。"""
        if self.has_state(actor, BattleStateKind.SEAL_ACTIVE):
            return SkillBlockReason.SEALED_ACTIVE
        tags = rule.action_tags
        if rule.battle_model != 1 and (not rule.class_id or rule.target_team == 1):
            # 职业技能与旧技能没有标签：对敌的按伤害类型折算，治疗与增益只受封灵影响。
            tags = ACTION_TAG_PHYSICAL if rule.damage_kind == _DAMAGE_PHYSICAL else ACTION_TAG_MAGIC
        if tags & ACTION_TAG_PHYSICAL and self.is_basic_attack_blocked(actor):
            return SkillBlockReason.SEALED_PHYSICAL
        if tags & ACTION_TAG_MAGIC and (
            self.has_state(actor, BattleStateKind.SEAL_MAGIC) or self.is_magic_forbidden(actor)
        ):
            return SkillBlockReason.SEALED_MAGIC
        return SkillBlockReason.NONE

    def effective_physical_attack(self, actor: Message) -> int:
        base = self.engine._effective_stat(actor, 10)
        mult = max(0.1, 1.0 + self.modifier(actor, BattleModifier.PHYSICAL_ATTACK))
        return PetAndSupportEffects.whole(float(base) * mult)

    def effective_magic_attack(self, actor: Message) -> int:
        mult = max(0.1, 1.0 + self.modifier(actor, BattleModifier.MAGIC_ATTACK))
        return PetAndSupportEffects.whole(float(actor.magic_attack) * mult)

    def effective_defense(self, actor: Message) -> int:
        base = self.engine._effective_stat(actor, 11)
        mult = max(0.1, 1.0 + (
            self.modifier(actor, BattleModifier.DEFENSE) + self.modifier(actor, BattleModifier.SELF_GROWING_DEFENSE)
        ))
        return PetAndSupportEffects.whole(float(base) * mult)

    def effective_speed(self, actor: Message) -> int:
        base = self.engine._effective_stat(actor, 13)
        mult = max(0.1, 1.0 + self.modifier(actor, BattleModifier.SPEED))
        speed_bonus_pct = getattr(self.engine, "wuxing_speed_bonus_pct", lambda _a: 0)(actor)
        if speed_bonus_pct > 0:
            mult *= (100.0 + speed_bonus_pct) / 100.0
        return PetAndSupportEffects.whole(float(base) * mult)

    def effective_mitigation_score(self, actor: Message, *, is_magic: bool) -> float:
        """计算物理/法术等效防御厚度分（1 - received），供最低防御副目标策略升序选脆皮。"""
        resist_bonus = actor.combat.magic_resist if is_magic else actor.combat.physical_resist
        equip_resist = (
            (actor.equipment_effects.magic_resist_bps if is_magic else actor.equipment_effects.physical_resist_bps)
            if actor.HasField("equipment_effects")
            else 0
        )
        legacy_resist = min(U64_MAX, actor.attributes.resistance + resist_bonus)
        received = received_ratio(
            actor.attributes.armor,
            self.effective_defense(actor),
            float(legacy_resist) * 100.0 + float(equip_resist),
            actor.level,
        )
        return 1.0 - max(0.0, min(1.0, received))

    def sync_charging_skill_id(self, actor: Message) -> None:
        """同步 `BattleActorState.charging_skill_id` 字段与当前明牌蓄力状态。"""
        rules = self.engine.effects.rules
        charging_id = 0
        for entry in actor.buffs:
            row = rules.get(entry.buff_table_id)
            if row is not None and row.battle_op == BattleEffectOp.PREPARE_CAST:
                charging_id = entry.source_skill_id
                break
        actor.charging_skill_id = charging_id

    def remove_buff(self, actor: Message, buff_id: int, turn: Message, group: int, hit: int = 0) -> bool:
        """按实例号移除条目；退临时气血、刷新蓄力标记与移除事件都在 `BattleEffects._remove` 里。"""
        index = self.engine.effects._index(actor, buff_id)
        if index is None:
            return False
        self.engine.effects._remove(actor, index, turn, group, hit)
        return True

    def _resist(self, caster: Message, target: Message, buff_id: int, turn: Message, group: int, hit: int) -> None:
        self.engine._event(turn, group, _EVENT_RESIST, caster, target, buff_table_id=buff_id, hit_index=hit)

    def control_diminish_factor(self, target: Message) -> float:
        """目标下一次行动控制的命中倍率；最近一次中控满重置回合后从头算（对照 `ControlDiminishFactor`）。"""
        landed, last_round = self._control_landed.get(target.actor_id, (0, 0))
        if not landed or self.engine.round_index - last_round >= CONTROL_DIMINISH_RESET_ROUNDS:
            return CONTROL_DIMINISH_FACTORS[0]
        return CONTROL_DIMINISH_FACTORS[min(landed, len(CONTROL_DIMINISH_FACTORS) - 1)]

    def _record_control_landed(self, target: Message) -> None:
        if target.actor_type == _ACTOR_MONSTER:
            return
        round_index = self.engine.round_index
        landed, last_round = self._control_landed.get(target.actor_id, (0, 0))
        if round_index - last_round >= CONTROL_DIMINISH_RESET_ROUNDS:
            landed = 0
        self._control_landed[target.actor_id] = (landed + 1, round_index)

    def try_consume_control_immunity(
        self, caster: Message, target: Message, incoming_buff_id: int, turn: Message, group: int, hit: int = 0,
    ) -> bool:
        """若目标持有免控护阵（`ControlImmunity`），消耗 1 次次数并阻挡敌方硬控。"""
        rules = self.engine.effects.rules
        for idx, entry in enumerate(target.buffs):
            guard = rules.get(entry.buff_table_id)
            if guard is None or guard.battle_op != BattleEffectOp.CONTROL_IMMUNITY:
                continue
            guard_id = entry.buff_id
            if entry.remaining_hits <= 1:
                self.remove_buff(target, guard_id, turn, group)
            else:
                target.buffs[idx].remaining_hits = entry.remaining_hits - 1
            if target.actor_type == _ACTOR_PLAYER:
                self.engine.trial_tracker.record_anti_control_or_season_skill(target)
            turn.events.add(
                event_type=_EVENT_RESIST,
                source_id=caster.actor_id,
                target_id=target.actor_id,
                buff_table_id=incoming_buff_id,
                group_id=group,
                hit_index=hit,
            )
            return True
        return False

    def increment_hit_vulnerability(self, target: Message, round_index: int, group_id: int) -> None:
        """目标受直伤/追击时叠加「连击破绽」易伤层数（同行动 group 至多叠 1 层）。"""
        rules = self.engine.effects.rules
        for entry in target.buffs:
            row = rules.get(entry.buff_table_id)
            if row is None or row.battle_op != BattleEffectOp.HIT_VULNERABILITY:
                continue
            if entry.last_trigger_round == round_index and entry.secondary_value == group_id:
                continue
            cap = max(1, row.stack_limit)
            if entry.stacks >= cap:
                continue
            entry.stacks += 1
            entry.last_trigger_round = round_index
            entry.secondary_value = group_id

    def hit_vulnerability_bonus(self, target: Message) -> float:
        """计算目标当前全部受击叠层易伤总比例。"""
        rules = self.engine.effects.rules
        bonus = 0.0
        for entry in target.buffs:
            row = rules.get(entry.buff_table_id)
            if row is None or row.battle_op != BattleEffectOp.HIT_VULNERABILITY:
                continue
            if entry.stacks > 0 and math.isfinite(row.ratio):
                bonus += row.ratio * float(entry.stacks)
        return bonus

    def consume_one_shot_attack_modifiers(self, source: Message, damage_type: int, turn: Message, group: int) -> None:
        """一次性消耗攻击方身上的单次物理/法术攻击修正标记（如截锋令 / 授锋战印）。"""
        target_stat = (
            BattleModifier.NEXT_PHYSICAL_ATTACK
            if damage_type == _DAMAGE_PHYSICAL
            else BattleModifier.NEXT_MAGIC_ATTACK
        )
        rules = self.engine.effects.rules
        to_remove = [
            entry.buff_id
            for entry in source.buffs
            if (row := rules.get(entry.buff_table_id)) is not None
            and row.battle_op == BattleEffectOp.MODIFIER
            and row.modifier_stat == target_stat
        ]
        for buff_id in to_remove:
            self.remove_buff(source, buff_id, turn, group)

    def target_allowed(self, actor: Message, target: Message, rule: BattleSkill) -> bool:
        """校验目标是否符合配置化战法阵营、存活、禁复制与劝退限制。"""
        if target.fled or (target.is_dead and not rule.allow_dead_target):
            return False
        if rule.target_team == 3:
            return target.actor_id == actor.actor_id
        if (target.team_index == actor.team_index) != (rule.target_team == 2):
            return False
        if rule.health_cost_mode == 2 and actor.actor_id == target.actor_id:
            return False
        rules = self.engine.effects.rules
        for eff_id in rule.effects:
            eff = rules.get(eff_id)
            if eff is None:
                continue
            if eff.battle_op == BattleEffectOp.RETREAT_PET and target.actor_type != _ACTOR_PET:
                return False
            if eff.battle_op == BattleEffectOp.COPY_TARGET_SKILL and target.is_boss:
                return False
        return True

    def has_valid_target(self, caster: Message, rule: BattleSkill) -> bool:
        """判定当前战场是否存在至少一名满足该配置化战法目标条件的单位。"""
        return any(self.target_allowed(caster, cand, rule) for cand in self.engine.actors.values())

    def is_skill_copyable_for(self, caster: Message, rule: BattleSkill, skill_id: int = 0) -> bool:
        """判定指定技能是否可被 A41 玄镜映法镜像复制（对照 `IsSkillCopyableFor`）。"""
        if rule.battle_model != 1 or rule.ability_kind != 1:
            return False
        if skill_id and self.engine.is_skill_banned(skill_id):
            return False
        if rule.forbid_copy or rule.health_cost_mode != 0 or rule.max_battle_uses != 0:
            return False
        buff_rules = self.engine.effects.rules
        for eff_id in rule.effects:
            eff = buff_rules.get(eff_id)
            if eff is None:
                continue
            if eff.battle_op == BattleEffectOp.COPY_TARGET_SKILL:
                return False
            # 依赖已付气血/法力的转换技在零耗蓝镜像中无有效基数，结构上禁止复制。
            if eff.value_basis in (5, 6):
                return False
        return self.has_valid_target(caster, rule)

    def has_copyable_skill_for(self, caster: Message, target: Message) -> bool:
        """判定目标是否非首领且至少持有一项可复制主动技能。"""
        if target.is_boss:
            return False
        for sid in target.skill_table_ids:
            cand = self.engine.skills.rules.get(sid)
            if cand is not None and self.is_skill_copyable_for(caster, cand, sid):
                return True
        return False

    def select_copied_skill_id(self, caster: Message, target: Message) -> int | None:
        """优先复制目标本回合选定的可复制主动技能，否则按方案 A 从其已学池确定性抽取。"""
        planned_action = self.engine.pending.get(target.actor_id)
        if planned_action is not None and planned_action.action_type == _ACTION_SKILL:
            planned = self.engine.skills.rules.get(planned_action.skill_table_id)
            if planned is not None and self.is_skill_copyable_for(caster, planned, planned_action.skill_table_id):
                return planned_action.skill_table_id
        candidates = sorted({
            sid
            for sid in target.skill_table_ids
            if (cand := self.engine.skills.rules.get(sid)) is not None
            and self.is_skill_copyable_for(caster, cand, sid)
        })
        if not candidates:
            return None
        pick = 0 if len(candidates) == 1 else int(self.engine.rng.next() % len(candidates))
        return candidates[pick]

    def auto_action(self, actor: Message) -> Message | None:
        """宝宝与挂机玩家自动选配置化主动技能，选不出返回 `None`（对照 `SelectAutoConfiguredSkill`）。

        按技能栏顺序、目标按阵容顺序取第一个放得出且用得上的，不掷随机数。
        """
        engine = self.engine
        for skill_id in actor.skill_table_ids:
            rule = engine.skills.rules.get(skill_id)
            if rule is None or rule.battle_model != 1 or rule.ability_kind != 1 or engine.is_skill_banned(skill_id):
                continue
            for target in engine.actors.values():
                if not self.target_allowed(actor, target, rule) or not self._worth_casting(actor, target, rule):
                    continue
                action = engine.protocol.message(
                    "BattleAction", action_type=_ACTION_SKILL, skill_table_id=skill_id, target_id=target.actor_id,
                )
                if not engine.validate(actor, action):
                    return action
        return None

    def _worth_casting(self, actor: Message, target: Message, rule: BattleSkill) -> bool:
        """自动出招时这个目标用得上吗：治疗看缺血、回蓝看缺蓝、复制看有没有可复制的，持续效果看是否已挂着。"""
        effects = self.engine.effects
        useful = rule.target_team == 1
        for effect_id in rule.effects:
            effect = effects.rules.get(effect_id)
            if effect is None:
                continue
            if effect.battle_op == BattleEffectOp.HEAL:
                useful = target.attributes.health < target.max_health * 0.7
            elif effect.battle_op == BattleEffectOp.RESTORE_MANA:
                useful = target.attributes.mana < target.max_mana * 0.4
            elif effect.battle_op == BattleEffectOp.COPY_TARGET_SKILL:
                useful = not effects.immune(target, effect) and self.has_copyable_skill_for(actor, target)
            elif effect.battle_op not in _INSTANT_EFFECT_OPS:
                useful = useful or all(entry.buff_table_id != effect_id for entry in target.buffs)
        return useful

    def cast_verdict(self, actor: Message, rule: BattleSkill, skill_id: int) -> tuple[SkillBlockReason, int]:
        """这个技能此刻放不放得出来，不看目标；返回（灰显原因, tip），放得出来是 (NONE, 0)。

        提交校验、出手前复查、混乱时选技能与客户端灰显都走这一条链，三种技能模型共用，
        判定顺序对照 C++ `CheckSkillCastable`；目标另由 `BattleSkills._validate_target` 判。
        """
        engine, configured = self.engine, rule.battle_model == 1
        if not rule.castable:
            return SkillBlockReason.UNAVAILABLE, 7004
        if engine.is_control_banned_for_actor(actor) and engine.is_control_skill(rule):
            if engine.ban_control_skills:
                return SkillBlockReason.DUEL_RULE_NO_CONTROL, 7004
            return SkillBlockReason.TRIAL_VOW_NO_CONTROL, 7004
        if engine.is_skill_banned(skill_id):
            return SkillBlockReason.BANNED, ERR_SKILL_BANNED_IN_BATTLE
        if configured and self.configured_rank(actor, rule, skill_id) == 0:
            return SkillBlockReason.UNAVAILABLE, 7004
        if not configured and rule.class_id and not actor.skill_ranks.get(skill_id):
            return SkillBlockReason.UNAVAILABLE, 1005
        silenced = engine.skills.silence_error(actor, rule)
        if silenced:
            return SkillBlockReason.SILENCED, silenced
        sealed = self.seal_block(actor, rule)
        if sealed:
            return sealed, 7004
        if configured and actor.charging_skill_id != 0 and any(
            (effect := engine.effects.rules.get(effect_id)) is not None
            and effect.battle_op == BattleEffectOp.PREPARE_CAST
            for effect_id in rule.effects
        ):
            return SkillBlockReason.CHARGING, 7004
        if engine.skills.is_cooling(actor, rule, skill_id):
            return SkillBlockReason.COOLDOWN, 7003
        if configured and 0 < rule.max_battle_uses <= actor.ability_use_counts.get(skill_id, 0):
            return SkillBlockReason.USES_EXHAUSTED, 7004
        if configured and rule.health_cost_mode == 1 and actor.attributes.health <= 1:
            return SkillBlockReason.HEALTH, 7004
        if self.skill_mana_cost(actor, rule, skill_id)[0] > actor.attributes.mana:
            return SkillBlockReason.MANA, 7004
        return SkillBlockReason.NONE, 0

    def skill_block_reasons(self, actor: Message) -> dict[int, SkillBlockReason]:
        """单位的技能里此刻放不出来的那些和各自的原因，放得出来的不在结果里（对照 `FillSkillCastStateForViewer`）。"""
        engine = self.engine
        if engine.is_action_locked(actor):
            return dict.fromkeys(actor.skill_table_ids, SkillBlockReason.ACTION_LOCKED)
        reasons: dict[int, SkillBlockReason] = {}
        for skill_id in actor.skill_table_ids:
            rule = engine.skills.rules.get(skill_id)
            reason = SkillBlockReason.UNAVAILABLE if rule is None else self.cast_verdict(actor, rule, skill_id)[0]
            # 战法（如复苏、驱散）可能全场找不到合法目标；职业技能与旧技能出手时会另选目标，不因此置灰。
            if not reason and rule.battle_model == 1 and not self.has_valid_target(actor, rule):
                reason = SkillBlockReason.NO_TARGET
            if reason:
                reasons[skill_id] = reason
        return reasons

    def _compare_secondary(self, policy: int, lhs: Message, rhs: Message) -> int:
        if policy == SecondaryTargetPolicy.HIGHEST_PHYSICAL_ATTACK:
            a, b = self.effective_physical_attack(lhs), self.effective_physical_attack(rhs)
            return 1 if a > b else (-1 if a < b else 0)
        if policy == SecondaryTargetPolicy.HIGHEST_MAGIC_ATTACK:
            a, b = self.effective_magic_attack(lhs), self.effective_magic_attack(rhs)
            return 1 if a > b else (-1 if a < b else 0)
        if policy == SecondaryTargetPolicy.LOWEST_HEALTH_VALUE:
            a, b = lhs.attributes.health, rhs.attributes.health
            return 1 if a < b else (-1 if a > b else 0)
        if policy == SecondaryTargetPolicy.LOWEST_HEALTH_RATIO:
            a = (lhs.attributes.health / lhs.max_health) if lhs.max_health > 0 else 1.0
            b = (rhs.attributes.health / rhs.max_health) if rhs.max_health > 0 else 1.0
            if abs(a - b) <= 1e-12:
                return 0
            return 1 if a < b else -1
        if policy == SecondaryTargetPolicy.LOWEST_PHYSICAL_DEFENSE:
            a = self.effective_mitigation_score(lhs, is_magic=False)
            b = self.effective_mitigation_score(rhs, is_magic=False)
            if abs(a - b) <= 1e-9:
                return 0
            return 1 if a < b else -1
        if policy == SecondaryTargetPolicy.LOWEST_MAGIC_DEFENSE:
            a = self.effective_mitigation_score(lhs, is_magic=True)
            b = self.effective_mitigation_score(rhs, is_magic=True)
            if abs(a - b) <= 1e-9:
                return 0
            return 1 if a < b else -1
        if policy == SecondaryTargetPolicy.LOWEST_ROUND_SPEED:
            frozen = self.engine.round_start_speeds
            a = frozen.get(lhs.actor_id, self.effective_speed(lhs))
            b = frozen.get(rhs.actor_id, self.effective_speed(rhs))
            return 1 if a < b else (-1 if a > b else 0)
        return 0

    def _carries_action_control(self, rule: BattleSkill) -> bool:
        """技能效果里有没有行动控制（状态 1～6）；中毒等持续伤害不算。"""
        rules = self.engine.effects.rules
        return any(
            (effect := rules.get(effect_id)) is not None
            and effect.battle_op == BattleEffectOp.CONTROL
            and 1 <= effect.state_kind <= 6
            for effect_id in rule.effects
        )

    def _pvp_action_control_target_cap(self) -> int:
        players = [0, 0]
        for actor in self.engine.actors.values():
            if actor.actor_type == _ACTOR_PLAYER and actor.team_index < 2:
                players[actor.team_index] += 1
        if min(players) >= PVP_TEAM_ACTION_CONTROL_MIN_PLAYERS_PER_SIDE:
            return PVP_TEAM_ACTION_CONTROL_TARGET_CAP
        return PVP_ACTION_CONTROL_TARGET_CAP

    def select_targets(self, actor: Message, rule: BattleSkill, primary_id: int) -> list[Message]:
        """按策略模式选择配置化战法主目标与确定性副目标（并列用确定性 RNG 打破平局）。"""
        count = max(1, self._subject_max_targets(actor, rule))
        if not self.engine.pve and self._carries_action_control(rule):
            count = min(count, self._pvp_action_control_target_cap())
        targets: list[Message] = []
        candidates: list[Message] = []
        for candidate in self.engine.actors.values():
            if not self.target_allowed(actor, candidate, rule):
                continue
            if candidate.actor_id == primary_id:
                targets.append(candidate)
            else:
                candidates.append(candidate)

        policy = rule.secondary_target_policy
        if policy == SecondaryTargetPolicy.RANDOM:
            while len(targets) < count and candidates:
                idx = 0 if len(candidates) == 1 else int(self.engine.rng.next() % len(candidates))
                targets.append(candidates.pop(idx))
            return targets

        while len(targets) < count and candidates:
            best_indices: list[int] = []
            for idx, cand in enumerate(candidates):
                if not best_indices:
                    best_indices.append(idx)
                    continue
                cmp = self._compare_secondary(policy, cand, candidates[best_indices[0]])
                if cmp > 0:
                    best_indices = [idx]
                elif cmp == 0:
                    best_indices.append(idx)
            if not best_indices:
                break
            chosen_pos = (
                best_indices[0]
                if len(best_indices) == 1
                else best_indices[int(self.engine.rng.next() % len(best_indices))]
            )
            targets.append(candidates.pop(chosen_pos))
        return targets

    def initialize_abilities_for_actor(self, actor: Message, turn: Message, group: int = 0) -> None:
        """为单个单位初始化配置化被动、触发器与开场光环（供开局与临阵唤灵复用）。"""
        for skill_id in sorted(actor.skill_ranks):
            rule = self.engine.skills.rules.get(skill_id)
            if rule is None or rule.battle_model != 1 or not self.subject_allowed(actor, rule):
                continue
            if skill_id not in actor.runtime_skills:
                actor.runtime_skills.append(skill_id)
            if not rule.init_effects:
                continue
            ctx = EffectContext(skill_id=skill_id, rank=self.configured_rank(actor, rule, skill_id))
            if rule.ability_kind == 4:
                primary = actor.owner_player_id if actor.actor_type == _ACTOR_PET else actor.actor_id
                targets = self.select_targets(actor, rule, primary)
            else:
                targets = [actor]
            for target in targets:
                for effect_id in rule.init_effects:
                    self.apply_effect(actor, target, effect_id, ctx, turn, group)

    def initialize_abilities(self) -> None:
        """在阵容最终锁定后初始化全部配置化被动、触发器与开场光环（对照 `InitializeConfiguredAbilities`）。"""
        ignored = self.engine.protocol.message("TurnResultS2C")
        for actor in self.engine.actors.values():
            self.initialize_abilities_for_actor(actor, ignored, 0)

    def reset_volatile_growing_stacks(self, actor: Message) -> None:
        """单位阵亡时重置非 `keep_on_death` 成长光环层数（对照 `ResetVolatileGrowingStacks`）。"""
        rules = self.engine.effects.rules
        for entry in actor.buffs:
            row = rules.get(entry.buff_table_id)
            if (
                row is not None
                and row.battle_op == BattleEffectOp.GROWING_AURA
                and not row.keep_on_death
                and entry.stacks > 0
            ):
                entry.stacks = 0

    def effect_value(self, caster: Message, target: Message, row: BattleBuff, ctx: EffectContext) -> float:
        """按数值基准折算效果值（对照 `ConfiguredValue`）。"""
        if row.value_basis == 1:
            base = float(self.effective_physical_attack(caster))
        elif row.value_basis == 2:
            base = float(caster.magic_attack) * max(0.1, 1.0 + self.modifier(caster, BattleModifier.MAGIC_ATTACK))
        elif row.value_basis == 3:
            base = float(target.max_health)
        elif row.value_basis == 4:
            base = float(target.max_mana)
        else:
            base = float({5: ctx.paid_health, 6: ctx.paid_mana, 7: ctx.actual_damage}.get(row.value_basis, 0))
        value = PetAndSupportEffects.support_base_value(
            row.flat_value, row.per_level, caster.level, base, row.ratio, ctx.rank,
        )
        # 人宠共用的原型，对人战里宝宝施放可以按表另配数值。
        if not self.engine.pve and caster.actor_type == _ACTOR_PET:
            rule = self.engine.skills.rules.get(ctx.skill_id)
            if rule is not None and rule.pet_pvp_value_pct:
                value *= rule.pet_pvp_value_pct / 100.0
        return value

    def apply_effect(
        self,
        caster: Message,
        target: Message,
        buff_id: int,
        ctx: EffectContext,
        turn: Message,
        group: int,
        depth: int = 0,
    ) -> None:
        """结算单条配置化效果（对照 `ApplyConfiguredEffect`）。"""
        row = self.engine.effects.rules.get(buff_id)
        if row is None or depth > 8:
            return
        op = row.battle_op
        if op == BattleEffectOp.NONE:
            self.engine.effects.add(target, buff_id, caster.actor_id, turn, group, ctx.hit_index, depth=depth)
            return
        receiver = caster if row.effect_target in (1, 3) else target
        if receiver.fled or (receiver.is_dead and op != BattleEffectOp.REVIVE_MARK):
            return
        if receiver.team_index != caster.team_index and self.has_state(receiver, BattleStateKind.FREEZE):
            return
        value = self.effect_value(caster, receiver, row, ctx) * ctx.scale
        if op == BattleEffectOp.PERIODIC_DAMAGE:
            if row.value_basis and not self.engine.pve:  # 表里写死的固定值不打折
                value *= PVP_DAMAGE_SCALE * self.engine.pvp_skill_damage_factor(
                    self.engine.skills.rules.get(ctx.skill_id),
                )
            if row.state_kind == BattleStateKind.POISON:
                value = PetAndSupportEffects.apply_bonus(value, PetAndSupportEffects.pet_poison_bonus(caster))
        elif op == BattleEffectOp.REVIVE_MARK:
            value *= max(0.0, 1.0 + self.equipment_outgoing_heal(caster))
        grant = None
        if op == BattleEffectOp.SHIELD:
            direct = ctx.origin == BattleDamageOrigin.DIRECT
            grant = self.engine.equipment_effects.compute_shield(
                caster, value, self.engine.round_index,
                use_artifacts=direct and ctx.primary_target_id == receiver.actor_id and ctx.shield_ordinal == 0,
                caster_bonus=row.hit_limit == 0 or caster.actor_type == _ACTOR_PET,
                allow_next_round_boost=direct,
            )
            value = grant.value
        if op in _INSTANT_EFFECT_OPS and row.trigger_event == BattleTrigger.START:
            self._apply_instant(caster, receiver, buff_id, row, value, ctx, turn, group)
        else:
            self._apply_lasting(caster, receiver, buff_id, row, value, grant, ctx, turn, group, depth)

    def _apply_instant(
        self,
        caster: Message,
        receiver: Message,
        buff_id: int,
        row: BattleBuff,
        value: float,
        ctx: EffectContext,
        turn: Message,
        group: int,
    ) -> None:
        op = row.battle_op
        rule = self.engine.skills.rules.get(ctx.skill_id)
        if op == BattleEffectOp.DAMAGE:
            if rule is not None and not receiver.is_dead:
                self._deal_skill_damage(caster, receiver, row, rule, ctx, turn, group)
        elif op == BattleEffectOp.HEAL:
            if (
                rule is not None
                and receiver.max_health > 0
                and receiver.attributes.health / receiver.max_health < rule.execute_heal_threshold
            ):
                value *= 1.0 + rule.execute_heal_bonus
            self.resolve_heal(
                caster, receiver, value,
                replace(ctx, equipment_heal=rule is not None and rule.battle_model == 1), turn, group,
            )
        elif op in (BattleEffectOp.RESTORE_MANA, BattleEffectOp.DRAIN_MANA):
            self._change_mana(
                caster, receiver, PetAndSupportEffects.whole(value),
                drain=op == BattleEffectOp.DRAIN_MANA, turn=turn, group=group, hit=ctx.hit_index,
            )
        elif op in (BattleEffectOp.DISPEL_DEBUFF, BattleEffectOp.DISPEL_BUFF):
            self._dispel(caster, receiver, row, ctx, turn, group)
        elif op in (BattleEffectOp.CONSUME_PERIODIC, BattleEffectOp.EXTEND_PERIODIC):
            self._consume_or_extend_periodic(caster, receiver, row, ctx, turn, group)
        elif op == BattleEffectOp.RETREAT_PET:
            self._retreat_pet(caster, receiver, row, turn, group)
        elif op == BattleEffectOp.COPY_TARGET_SKILL:
            self._copy_target_skill(caster, receiver, buff_id, row, ctx, turn, group)

    def _deal_skill_damage(
        self,
        caster: Message,
        receiver: Message,
        row: BattleBuff,
        rule: BattleSkill,
        ctx: EffectContext,
        turn: Message,
        group: int,
    ) -> None:
        # 伤害表达式为空只见于手搭的技能行，退回效果行自己的数值。
        base = rule.damage(caster.level) or row.flat_value + row.per_level * caster.level or 10.0
        amount, critical = self.engine._roll_damage(
            caster, receiver, rule, base, rank=ctx.rank, scale=ctx.scale,
        )
        if row.required_tag and self.has_tag(receiver, row.required_tag):
            amount *= 1.0 + row.conditional_bonus
        focus = ctx.primary_focus_bonus and receiver.actor_id == ctx.primary_target_id
        if focus:
            amount *= PVP_PRIMARY_FOCUS_NUM / PVP_PRIMARY_FOCUS_DEN
        dealt = self.engine._resolve_damage(
            turn, group, caster, receiver, amount, rule.damage_kind,
            replace(ctx, critical=critical, is_primary_focus=focus),
            hit_kind=_HIT_MIRROR if ctx.origin == BattleDamageOrigin.MIRROR else 0,
        )
        if row.secondary_ratio > 0 and dealt > 0 and _active(caster):
            healed = self._apply_heal(caster, dealt * row.secondary_ratio)
            self.engine._event(
                turn, group, _EVENT_HEAL, caster, caster, value=healed, hit_index=ctx.hit_index,
                target_health_after=caster.attributes.health, target_mana_after=caster.attributes.mana,
            )

    def _change_mana(
        self, source: Message, target: Message, amount: int, *, drain: bool, turn: Message, group: int, hit: int,
    ) -> None:
        before = target.attributes.mana
        delta = -min(before, amount) if drain else min(
            max(0, target.max_mana - before), self.engine.water_resonance_mana_regen(target, amount),
        )
        target.attributes.mana = before + delta
        self.engine.skills._mana_event(turn, group, hit, source, target, 0, delta)

    def _dispel(
        self, caster: Message, receiver: Message, row: BattleBuff, ctx: EffectContext, turn: Message, group: int,
    ) -> None:
        """按减益 / 增益驱散；先摘控制，被动监听条目不摘，`effect_count` 为 0 表示全部。"""
        effects = self.engine.effects
        encounter = self.engine.encounter
        tracker = self.engine.trial_tracker
        rules = effects.rules
        hostile = caster.team_index != receiver.team_index
        want_debuff = row.battle_op == BattleEffectOp.DISPEL_DEBUFF
        candidates = [
            (entry.buff_id, entry.buff_table_id) for entry in receiver.buffs
            if entry.buff_table_id in rules
            and not effects.is_listener(entry)
            and effects.is_debuff(entry) == want_debuff
        ]
        candidates.sort(key=lambda item: rules[item[1]].battle_op != BattleEffectOp.CONTROL)
        picked = candidates[:row.effect_count] if row.effect_count else candidates
        for buff_id, table_id in picked:
            if (
                not want_debuff
                and caster.team_index == 0
                and receiver.team_index == 1
                and receiver.actor_type == _ACTOR_MONSTER
            ):
                tracker.record_guard_stance_dispelled(table_id)
            self.remove_buff(receiver, buff_id, turn, group, ctx.hit_index)
        cleared_sunder = want_debuff and encounter.clear_sunder_on_ally_dispel(caster, receiver)
        if not want_debuff and hostile:
            encounter.try_dispel_boss_stance(caster, receiver, turn, group)
        if picked:
            tracker.record_effective_contribution(caster)
        if picked or cleared_sunder:
            self.engine.record_dispel_landed(caster.actor_id, len(picked) + int(cleared_sunder))
            encounter.on_boss_weekly_affix_dispel_triggered(caster.actor_id, turn, group)
        if want_debuff and picked and not hostile:
            tracker.record_anti_control_or_season_skill(caster)

    def _consume_or_extend_periodic(
        self, caster: Message, receiver: Message, row: BattleBuff, ctx: EffectContext, turn: Message, group: int,
    ) -> None:
        """催动：把匹配持续伤害的若干跳当场结算；延长：给每条加跳数，一条至多延长一次。"""
        effects = self.engine.effects
        wanted = {tag for tag in (row.required_tag, row.second_required_tag) if tag}
        steps = max(1, row.effect_count)
        matching = [
            entry.buff_id for entry in receiver.buffs
            if (existing := effects.rules.get(entry.buff_table_id)) is not None
            and existing.battle_op == BattleEffectOp.PERIODIC_DAMAGE
            and wanted & existing.tags
        ]
        for buff_id in matching:
            index = effects._index(receiver, buff_id)
            if index is None:
                continue
            entry = receiver.buffs[index]
            if row.battle_op == BattleEffectOp.EXTEND_PERIODIC:
                if not entry.extensions_used:
                    entry.remaining_ticks += steps
                    entry.extensions_used = 1
                continue
            count = min(entry.remaining_ticks, steps)
            entry.remaining_ticks -= count
            owner = self.engine.actors.get(entry.caster_id, caster)
            snapshot = float(entry.snapshot_value)
            periodic = replace(
                ctx,
                origin=BattleDamageOrigin.PERIODIC,
                instigator_id=caster.actor_id,
                skill_id=entry.source_skill_id,
                periodic_state=effects.rules[entry.buff_table_id].state_kind,
            )
            for _ in range(count):
                if receiver.is_dead:
                    break
                self.engine._resolve_damage(turn, group, owner, receiver, snapshot, _DAMAGE_MAGIC, periodic)
            index = effects._index(receiver, buff_id)
            if index is not None and receiver.buffs[index].remaining_ticks == 0:
                self.remove_buff(receiver, buff_id, turn, group, ctx.hit_index)

    def _retreat_pet(self, caster: Message, receiver: Message, row: BattleBuff, turn: Message, group: int) -> None:
        """劝退敌方宝宝：离场若干回合后可由主人召回。"""
        if receiver.actor_type != _ACTOR_PET or receiver.team_index == caster.team_index:
            return
        chance = max(0.0, min(1.0, (
            (row.application_chance if row.application_chance > 0 else 1.0)
            - self.modifier(receiver, BattleModifier.RETREAT_RESIST)
            + PetAndSupportEffects.pet_retreat_hit(caster)
            - PetAndSupportEffects.pet_retreat_resist(receiver)
        )))
        success = chance >= 1.0 or (chance > 0.0 and self.engine.rng.unit() < chance)
        self.engine._event(turn, group, _EVENT_PET_RETREAT, caster, receiver, value=1, success=success)
        if success:
            receiver.fled = True
            receiver.withdraw_until_round = self.engine.round_index + max(1, row.config_duration_rounds) + 1
            self.reset_volatile_growing_stacks(receiver)

    def _copy_target_skill(
        self,
        caster: Message,
        receiver: Message,
        buff_id: int,
        row: BattleBuff,
        ctx: EffectContext,
        turn: Message,
        group: int,
    ) -> None:
        if ctx.origin == BattleDamageOrigin.MIRROR:
            return
        blocked = receiver.is_boss or self.engine.effects.immune(receiver, row)
        copied_id = None if blocked else self.select_copied_skill_id(caster, receiver)
        rule = self.engine.skills.rules.get(copied_id) if copied_id is not None else None
        if rule is None:
            self._resist(caster, receiver, buff_id, turn, group, ctx.hit_index)
            return
        # 复制到友方辅助 / 治疗 / 护盾或自身技能时切回己方，避免反手资敌。
        target = caster if rule.target_team in (2, 3) else receiver
        action = self.engine.protocol.message(
            "BattleAction", action_type=_ACTION_SKILL, skill_table_id=copied_id,
            target_id=target.actor_id if self.target_allowed(caster, target, rule) else 0,
        )
        self.execute_skill(
            caster, action, rule, turn, group,
            origin=BattleDamageOrigin.MIRROR, scale=row.ratio if row.ratio > 0 else 1.0, rank_override=ctx.rank,
        )

    def _roll_state(
        self,
        caster: Message,
        target: Message,
        buff_id: int,
        row: BattleBuff,
        ctx: EffectContext,
        turn: Message,
        group: int,
        chance_factor: float = 1.0,
    ) -> bool:
        """掷异常 / 控制命中；控场回响只认主目标身上的主障碍（技能效果里第一条异常）。"""
        rules = self.engine.effects.rules
        normal = ctx.origin == BattleDamageOrigin.DIRECT and ctx.primary_target_id != 0
        rule = self.engine.skills.rules.get(ctx.skill_id)
        primary_buff = next((
            effect_id for effect_id in (rule.effects if rule is not None else ())
            if (effect := rules.get(effect_id)) is not None
            and 1 <= effect.state_kind <= 7
            and effect.battle_op in (BattleEffectOp.CONTROL, BattleEffectOp.PERIODIC_DAMAGE)
        ), 0)
        return self.engine.equipment_effects.roll_ailment_with_equipment(
            caster, target, row.application_chance, row.state_kind, buff_id, self.engine.round_index, turn, group,
            is_primary=normal and ctx.primary_target_id == target.actor_id and primary_buff == buff_id,
            is_normal=normal,
            chance_factor=chance_factor,
            hit_index=ctx.hit_index,
        )

    def _apply_lasting(
        self,
        caster: Message,
        receiver: Message,
        buff_id: int,
        row: BattleBuff,
        value: float,
        grant: ShieldGrant | None,
        ctx: EffectContext,
        turn: Message,
        group: int,
        depth: int,
    ) -> None:
        engine = self.engine
        effects = engine.effects
        op = row.battle_op
        hit = ctx.hit_index
        hostile = receiver.team_index != caster.team_index
        action_control = hostile and op == BattleEffectOp.CONTROL and 1 <= row.state_kind <= 6
        extend_boon = action_control and engine.has_extend_control_boon(caster, receiver)
        if effects.immune(receiver, row):
            if extend_boon:
                engine.mark_vulnerable_by_failed_control(receiver)
            return
        key = row.stack_key or buff_id
        strength = PetAndSupportEffects.whole(
            abs(row.ratio) * 1_000_000 if op in (BattleEffectOp.MODIFIER, BattleEffectOp.GROWING_AURA) else value
        )
        existing_id = 0
        for entry in receiver.buffs:
            existing = effects.rules.get(entry.buff_table_id)
            if existing is None or (existing.stack_key or entry.buff_table_id) != key:
                continue
            if row.refresh_policy == 0 and entry.caster_id != caster.actor_id:
                continue
            current = entry.remaining_capacity if row.refresh_policy == 2 else entry.snapshot_value
            if row.refresh_policy and strength < current:
                return
            existing_id = entry.buff_id
            break

        # 覆盖被拒与免疫都不进入概率阶段，不生成回响、不消耗清心。
        if action_control:
            # 被动与子效果带出的控制不经过选技能，禁控要在施加时再判。
            if engine.is_control_banned_for_actor(caster):
                self._resist(caster, receiver, buff_id, turn, group, hit)
                return
            factor = self.control_diminish_factor(receiver)
            if factor <= 0.0:
                # 递减到免疫：不掷骰、不消耗免控与抗控法宝，仍算一次控制尝试。
                self._resist(caster, receiver, buff_id, turn, group, hit)
                landed = False
            else:
                landed = not self.try_consume_control_immunity(
                    caster, receiver, buff_id, turn, group, hit,
                ) and self._roll_state(
                    caster, receiver, buff_id, row, ctx, turn, group,
                    factor if engine.pve else factor * PVP_ACTION_CONTROL_CHANCE_FACTOR,
                )
            if landed:
                self._record_control_landed(receiver)
                engine.trial_tracker.record_effective_contribution(caster)
            elif extend_boon:
                engine.mark_vulnerable_by_failed_control(receiver)
            self.trigger_buffs(receiver, caster, BattleTrigger.AFTER_CONTROL_ATTEMPT, 0, ctx, turn, group)
            if not landed:
                return
        elif hostile and op == BattleEffectOp.PERIODIC_DAMAGE and 1 <= row.state_kind <= 7:
            if not self._roll_state(caster, receiver, buff_id, row, ctx, turn, group):
                return
        elif hostile and 0.0 < row.application_chance < 1.0 and engine.rng.unit() >= row.application_chance:
            self._resist(caster, receiver, buff_id, turn, group, hit)
            return

        extensions = 0
        index = effects._index(receiver, existing_id) if existing_id else None
        if index is not None:
            extensions = receiver.buffs[index].extensions_used
            self.remove_buff(receiver, existing_id, turn, group, hit)

        remain = row.config_duration_rounds
        if extend_boon and remain > 0:
            remain += 1
        eq = engine.equipment_effects
        mystic_rounds = 0
        if (
            hostile
            and op == BattleEffectOp.MODIFIER
            and remain > 0
            and ctx.origin == BattleDamageOrigin.DIRECT
            and eq.pending_mystic_extend_bonus_rounds > 0
            and ctx.skill_id == eq.pending_mystic_extend_skill_id
            and caster.actor_id == eq.pending_mystic_extend_caster_id
            and receiver.actor_id == eq.pending_mystic_extend_target_id
        ):
            mystic_rounds = eq.pending_mystic_extend_bonus_rounds
            remain += mystic_rounds
            eq.clear_pending_mystic_extend()

        instance_id = effects.next_buff_id()
        entry = receiver.buffs.add(
            buff_id=instance_id,
            buff_table_id=buff_id,
            caster_id=caster.actor_id,
            source_skill_id=ctx.skill_id,
            layer=1,
            remain_rounds=remain,
            applied_round=engine.round_index,
            tick_round=engine.round_index + (0 if row.tick_on_apply else 1),
            snapshot_value=strength,
            remaining_capacity=PetAndSupportEffects.whole(value),
            remaining_hits=row.hit_limit,
            remaining_ticks=row.tick_count,
            extensions_used=extensions,
        )
        if op == BattleEffectOp.REVIVE_MARK:
            entry.outgoing_heal_snapshot = value
        elif op == BattleEffectOp.MODIFIER and row.modifier_stat == BattleModifier.ADAPTIVE_DAMAGE:
            entry.chosen_stat = 1 if receiver.physical_attack >= receiver.magic_attack else 2
        elif op == BattleEffectOp.PREPARE_CAST:
            entry.secondary_value = ctx.primary_target_id
            self.sync_charging_skill_id(receiver)
        elif op == BattleEffectOp.TEMPORARY_HEALTH:
            extra = min(PetAndSupportEffects.whole(value), receiver.max_health)
            entry.secondary_value = extra
            receiver.max_health = min(U64_MAX, receiver.max_health + extra)
            receiver.attributes.health = min(U64_MAX, receiver.attributes.health + extra)
            engine._event(
                turn, group, _EVENT_MAX_HEALTH, caster, receiver, hit_index=hit,
                target_max_health_after=receiver.max_health, target_health_after=receiver.attributes.health,
            )
        added = engine._event(
            turn, group, _EVENT_BUFF_ADD, caster, receiver,
            buff_table_id=buff_id, buff_instance_id=instance_id, value=1, hit_index=hit,
        )
        if grant is not None:
            added.shield_after = PetAndSupportEffects.whole(value)
            eq.commit_shield(caster, receiver, grant, ctx.skill_id, engine.round_index, turn, group)
        if mystic_rounds:
            eq.emit_season_resonance(
                caster, receiver.actor_id, SeasonBattleRules.RESONANCE_EVENT_MYSTIC_EXTEND_DEBUFF,
                mystic_rounds, turn, group,
            )
        if row.trigger_event == BattleTrigger.START and op not in (
            BattleEffectOp.PURSUIT_DAMAGE, BattleEffectOp.PREPARE_CAST,
        ):
            for child in row.sub_buffs:
                if effects._index(receiver, instance_id) is None:
                    break
                self.apply_effect(caster, receiver, child, ctx, turn, group, depth + 1)

    def equipment_outgoing_heal(self, source: Message) -> float:
        """施法者的出疗总加成：职业被动 + 配置化出疗 + 装备词条 + 宝宝修炼（对照 `EquipmentOutgoingHeal`）。"""
        bonus = self.engine.skills.outgoing_heal_bonus(source) + self.modifier(source, BattleModifier.OUTGOING_HEAL)
        if source.HasField("equipment_effects"):
            bonus += source.equipment_effects.outgoing_heal_bps / 10_000.0
        return bonus + PetAndSupportEffects.pet_heal_bonus(source)

    def _landed_heal(self, target: Message, amount: float) -> int:
        """治疗实际落地值，含木灵脉与加时治疗系数（对照 `LandedHeal`）。"""
        if self.engine.active_leyline == TOURNAMENT_LEYLINE_WOOD:
            amount *= 110.0 / 100.0
        if self.engine.escalation_stacks > 0:
            amount *= self.engine.escalation_support_pct / 100.0
        return landed_heal(target, amount)

    def _apply_heal(self, target: Message, amount: float) -> int:
        healed = self._landed_heal(target, amount)
        if healed > 0:
            target.attributes.health += healed
            self.engine.mark_wuxing_heal_shield_empowered(target)
        return healed

    def resolve_heal(
        self, source: Message, target: Message, amount: float, ctx: EffectContext, turn: Message, group: int,
    ) -> int:
        """结算一次治疗：出疗、受疗、急救法宝 / 赛季印与次轮增疗（对照 `ResolveConfiguredHeal`）。"""
        eq = self.engine.equipment_effects
        round_index = self.engine.round_index
        direct = ctx.origin == BattleDamageOrigin.DIRECT
        if ctx.healing_snapshot:
            bonus = 0.0
        elif ctx.equipment_heal:
            bonus = self.equipment_outgoing_heal(source)
        else:
            bonus = self.modifier(source, BattleModifier.OUTGOING_HEAL)
        received = max(0.0, 1.0 + self.modifier(target, BattleModifier.INCOMING_HEAL))

        def raw_heal() -> float:
            return PetAndSupportEffects.apply_bonus(amount, bonus) * received

        contributions: list[tuple[int, int]] = []
        seal_gain = 0
        if ctx.equipment_heal and direct and ctx.primary_target_id == target.actor_id and ctx.heal_ordinal == 0:
            for idx in eq.available_artifacts(source, 4, round_index):
                artifact = source.equipment_effects.artifacts[idx]
                if target.attributes.health * 10_000 > target.max_health * artifact.health_threshold_bps:
                    continue
                before = self._landed_heal(target, raw_heal())
                bonus += artifact.bonus_bps / 10_000.0
                gain = self._landed_heal(target, raw_heal()) - before
                if gain > 0:
                    contributions.append((idx, gain))
            if SeasonBattleRules.seal_available(source, 4, round_index):
                seal = source.equipment_effects.season_seal
                if target.attributes.health * 10_000 <= target.max_health * seal.health_threshold_bps:
                    before = self._landed_heal(target, raw_heal())
                    bonus += seal.bonus_bps / 10_000.0
                    seal_gain = max(0, self._landed_heal(target, raw_heal()) - before)
        support_pct = self.engine.wuxing_support_bonus_pct(source)
        if support_pct > 0:
            amount *= (100.0 + support_pct) / 100.0
        before_boost = None
        if (
            direct
            and eq.active_next_round_boost_caster_id == source.actor_id
            and eq.active_next_round_boost_kind == SeasonBattleRules.RESONANCE_GUARD_HEAL_BOOST
            and eq.active_next_round_boost_pct > 0
        ):
            before_boost = self._landed_heal(target, raw_heal())
            amount *= (100.0 + eq.active_next_round_boost_pct) / 100.0
        healed = self._apply_heal(target, raw_heal())
        if before_boost is not None and healed > before_boost:
            eq.active_next_round_boost_extra = min(
                U64_MAX, eq.active_next_round_boost_extra + healed - before_boost,
            )
        self.engine.trial_tracker.record_monster_heal(source, target, healed)
        if healed > 0:
            self.engine.trial_tracker.record_effective_contribution(source)
        for idx, gain in contributions:
            eq.use_artifact(source, idx, target.actor_id, gain, round_index, turn, group)
        if seal_gain > 0 and SeasonBattleRules.seal_available(source, 4, round_index):
            self._commit_heal_seal(source, target, seal_gain, ctx, turn, group)
        self.engine._event(
            turn, group, _EVENT_HEAL, source, target, skill_table_id=ctx.skill_id, hit_index=ctx.hit_index,
            value=healed, target_health_after=target.attributes.health, target_mana_after=target.attributes.mana,
        )
        return healed

    def _commit_heal_seal(
        self, source: Message, target: Message, gain: int, ctx: EffectContext, turn: Message, group: int,
    ) -> None:
        """急救赛季印记次数，并按共鸣返还本次施放耗蓝的一部分。"""
        eq = self.engine.equipment_effects
        seal = source.equipment_effects.season_seal
        SeasonBattleRules.use_seal(source, target.actor_id, gain, self.engine.round_index, turn, group)
        eq.record_season_seal_use(source.actor_id, gain)
        if (
            int(getattr(seal, "resonance_kind", 0)) != SeasonBattleRules.RESONANCE_EMERGENCY_HEAL_REFUND
            or int(getattr(seal, "resonance_skill_id", 0)) != ctx.skill_id
            or int(getattr(seal, "resonance_param", 0)) <= 0
        ):
            return
        refund = min(
            max(0, source.max_mana - source.attributes.mana),
            SeasonBattleRules.compute_mana_pct_ceil(ctx.paid_mana, int(seal.resonance_param)),
        )
        if refund <= 0:
            return
        source.attributes.mana += refund
        self.engine.skills._mana_event(turn, group, ctx.hit_index, source, source, ctx.skill_id, refund)
        eq.emit_season_resonance(
            source, source.actor_id, SeasonBattleRules.RESONANCE_EVENT_EMERGENCY_HEAL_REFUND, refund, turn, group,
        )

    def scale_direct_damage(
        self,
        source: Message,
        target: Message,
        damage: float,
        damage_kind: int,
        ctx: EffectContext,
        hit_kind: int,
        turn: Message,
        group: int,
    ) -> float:
        """直接类来源（普攻、技能、追击、镜像、混乱）的增减伤修正，顺序与 `ResolveConfiguredDamage` 一致。"""
        physical = damage_kind == _DAMAGE_PHYSICAL
        direct = ctx.origin == BattleDamageOrigin.DIRECT
        outgoing = (
            self.modifier(source, BattleModifier.OUTGOING_DAMAGE)
            + self.modifier(
                source,
                BattleModifier.OUTGOING_PHYSICAL_DAMAGE if physical else BattleModifier.OUTGOING_MAGIC_DAMAGE,
            )
            + self.modifier(source, BattleModifier.SELF_GROWING_DIRECT_DAMAGE)
        )
        if direct:
            outgoing += self.modifier(
                source, BattleModifier.NEXT_PHYSICAL_ATTACK if physical else BattleModifier.NEXT_MAGIC_ATTACK,
            )
        damage *= max(0.0, 1.0 + outgoing)
        damage = PetAndSupportEffects.apply_pet_damage_bonus(
            source, damage, damage_kind, is_direct=direct, hit_kind=hit_kind,
        )
        damage *= max(
            0.0, 1.0 + self.modifier(target, BattleModifier.INCOMING_DAMAGE) + self.hit_vulnerability_bonus(target),
        )
        if damage_kind == _DAMAGE_MAGIC:
            damage *= max(0.0, 1.0 - self.modifier(target, BattleModifier.MAGIC_REDUCTION))
        if hit_kind == _HIT_COMBO or ctx.hit_ordinal > 0:
            damage *= max(0.0, 1.0 - self.modifier(target, BattleModifier.LATER_HIT_REDUCTION))
        rule = self.engine.skills.rules.get(ctx.skill_id)
        single_target = rule is None or not self._hits_multiple(source, rule)
        spent: list[int] = []
        for entry in source.buffs:
            row = self.engine.effects.rules.get(entry.buff_table_id)
            if row is None or row.battle_op != BattleEffectOp.MODIFIER:
                continue
            if row.modifier_stat == BattleModifier.ADAPTIVE_DAMAGE and entry.chosen_stat == (1 if physical else 2):
                damage *= 1.0 + row.ratio
            elif row.modifier_stat == BattleModifier.NEXT_DIRECT_DAMAGE and direct and single_target:
                damage *= 1.0 + row.ratio
                spent.append(entry.buff_id)
        for buff_id in spent:
            self.remove_buff(source, buff_id, turn, group, ctx.hit_index)
        extra = self.engine.equipment_effects.actor_bonus(source.actor_id)
        if extra is not None and extra.damage_bonus_bps > 0:
            damage = PetAndSupportEffects.apply_bonus(damage, extra.damage_bonus_bps / 10_000.0)
        return damage

    def resolve_defenses(
        self,
        source: Message,
        target: Message,
        damage: int,
        damage_kind: int,
        ctx: EffectContext,
        turn: Message,
        group: int,
    ) -> tuple[int, int, int, list[int]]:
        """援护先分担，再由法力盾与护盾按优先级吸收；只对直接类来源调用。

        返回（剩余伤害, 本人吸收量, 破盾基数, 可被破盾的护盾实例号）。破盾基数取分担之后、吸收之前的值。
        """
        rules = self.engine.effects.rules
        eq = self.engine.equipment_effects
        defenses: list[tuple[int, int]] = []
        unlimited: set[int] = set()
        for entry in target.buffs:
            row = rules.get(entry.buff_table_id)
            if row is None or row.battle_op == BattleEffectOp.NONE:
                if not eq.is_shield_entry(entry):
                    continue
                defenses.append((0, entry.buff_id))
                unlimited.add(entry.buff_id)
            elif row.battle_op in (
                BattleEffectOp.SHIELD, BattleEffectOp.MANA_SHIELD, BattleEffectOp.SHARE_DAMAGE,
            ) and _matches_damage(row, damage_kind):
                defenses.append((row.effect_priority, entry.buff_id))
                if row.battle_op == BattleEffectOp.SHIELD and row.hit_limit == 0:
                    unlimited.add(entry.buff_id)
        defenses.sort()
        breakable = [buff_id for _, buff_id in defenses if buff_id in unlimited]

        remaining = damage
        shield_damage = damage
        absorbed = 0
        for sharing in (True, False):
            if not sharing:
                shield_damage = remaining
            for _, buff_id in defenses:
                index = self.engine.effects._index(target, buff_id)
                if index is None or remaining == 0:
                    continue
                entry = target.buffs[index]
                row = rules.get(entry.buff_table_id)
                op = BattleEffectOp.NONE if row is None else row.battle_op
                if (op == BattleEffectOp.SHARE_DAMAGE) != sharing:
                    continue
                if sharing:
                    remaining -= self._share_damage(source, target, entry, row, remaining, damage_kind, ctx, turn, group)
                    continue
                giver = self.engine.actors.get(entry.caster_id)
                if op == BattleEffectOp.MANA_SHIELD:
                    cover = self._absorb_with_mana(target, row, remaining, ctx.hit_index, turn, group)
                else:
                    cover = self._absorb_with_shield(target, entry, remaining, ctx.hit_index, turn, group)
                remaining -= cover
                absorbed += cover
                if cover > 0 and giver is not None:  # 真正挡下伤害才算给盾的人的贡献，光挂着不算
                    self.engine.trial_tracker.record_effective_contribution(giver)
        return remaining, absorbed, shield_damage, breakable

    def _share_damage(
        self,
        source: Message,
        target: Message,
        entry: Message,
        row: BattleBuff,
        remaining: int,
        damage_kind: int,
        ctx: EffectContext,
        turn: Message,
        group: int,
    ) -> int:
        """援护者替目标承担一部分单体伤害，每回合至多承担自身最大气血的固定比例。"""
        rule = self.engine.skills.rules.get(ctx.skill_id)
        if rule is not None and self._hits_multiple(source, rule):
            return 0
        protector = self.engine.actors.get(entry.caster_id)
        if (
            protector is None
            or protector.actor_id == target.actor_id
            or not _active(protector)
            or self.has_state(protector, BattleStateKind.FREEZE)
        ):
            return 0
        budget = scaled(protector.max_health, row.secondary_ratio) if row.secondary_ratio > 0 else U64_MAX
        spent = protector.round_effect_usage.get(entry.source_skill_id, 0)
        share = min(remaining, scaled(remaining, max(0.0, min(0.8, row.ratio))), max(0, budget - spent))
        protector.round_effect_usage[entry.source_skill_id] = min(U64_MAX, spent + share)
        self.engine._resolve_damage(
            turn, group, source, protector, float(share), damage_kind,
            replace(ctx, origin=BattleDamageOrigin.REDIRECT, critical=False),
        )
        return share

    def _absorb_with_mana(
        self, target: Message, row: BattleBuff, remaining: int, hit: int, turn: Message, group: int,
    ) -> int:
        conversion = row.secondary_ratio if row.secondary_ratio > 0 else 1.0
        mana = target.attributes.mana
        cover = min(
            scaled(remaining, max(0.0, min(1.0, row.ratio))), PetAndSupportEffects.whole(mana / conversion),
        )
        cost = min(mana, scaled(cover, conversion, up=True))
        target.attributes.mana = mana - cost
        self.engine.skills._mana_event(turn, group, hit, target, target, 0, -cost)
        return cover

    def _absorb_with_shield(
        self, target: Message, entry: Message, remaining: int, hit: int, turn: Message, group: int,
    ) -> int:
        cover = min(remaining, entry.remaining_capacity)
        hits = entry.remaining_hits
        entry.remaining_capacity -= cover
        if hits > 0:
            entry.remaining_hits = hits - 1
        after = entry.remaining_capacity
        turn.events.add(
            event_type=_EVENT_SHIELD,
            source_id=entry.caster_id,
            target_id=target.actor_id,
            group_id=group,
            hit_index=hit,
            buff_table_id=entry.buff_table_id,
            buff_instance_id=entry.buff_id,
            absorbed=cover,
            shield_after=after,
        )
        if after == 0 or hits == 1:
            self.remove_buff(target, entry.buff_id, turn, group, hit)
        return cover

    def skill_mana_cost(self, actor: Message, rule: BattleSkill, skill_id: int) -> tuple[int, int]:
        """返回（本次应付法力, 不计息气共鸣与首招免耗时的应付法力），三类技能共用（对照 `SkillManaCost`）。"""
        engine = self.engine
        cost = engine.equipment_effects.discount_skill_mana(actor, rule, _mana_cost(actor, rule))
        if (
            actor.team_index == 0
            and engine.encounter.boss_weekly_affix_id == BOSS_AFFIX_WATER
            and engine.encounter.is_weekly_water_discount_skill(rule)
        ):
            cost = discount_water_mana_cost(cost)
        full_cost = cost
        breath_pct = engine.equipment_effects.defend_mana_discount_resonance_pct(actor, skill_id, engine.round_index)
        if breath_pct > 0:
            cost = SeasonBattleRules.compute_mana_discounted(cost, breath_pct)
        if engine.is_wuxing_free_first_cast(actor):
            cost = 0
        if actor.actor_type == _ACTOR_PLAYER and engine.is_effective_single_cloned_skill(skill_id):
            cost //= 2
            full_cost //= 2
        return cost, full_cost

    @staticmethod
    def _subject_max_targets(actor: Message, rule: BattleSkill) -> int:
        return (rule.pet_max_targets or rule.max_targets) if actor.actor_type == _ACTOR_PET else rule.max_targets

    @staticmethod
    def _hits_multiple(actor: Message, rule: BattleSkill) -> bool:
        return (rule.pet_max_targets if actor.actor_type == _ACTOR_PET else rule.max_targets) > 1

    def _has_primary_focus(self, actor: Message, rule: BattleSkill, chosen_id: int, targets: list[Message]) -> bool:
        """对人战里点名的多目标技能打不满人数时，主目标吃凝锋加成；补位出来的首个目标不吃。"""
        subject_max = self._subject_max_targets(actor, rule)
        return (
            self.engine.is_competitive_pvp_battle
            and actor.actor_type == _ACTOR_PLAYER
            and subject_max > 1
            and chosen_id != 0
            and targets[0].actor_id == chosen_id
            and len(targets) < subject_max
        )

    def _pay_skill_cost(
        self, actor: Message, rule: BattleSkill, skill_id: int, turn: Message, group: int,
    ) -> tuple[int, int]:
        """扣蓝、写冷却与次数、付气血，返回（实付法力, 实付气血）。"""
        engine = self.engine
        eq = engine.equipment_effects
        breath_ready = eq.is_defend_breath_resonance_ready(actor, skill_id, engine.round_index)
        cost, full_cost = self.skill_mana_cost(actor, rule, skill_id)
        engine.mark_wuxing_free_first_cast_used(actor)
        paid_mana = min(cost, actor.attributes.mana)
        if paid_mana > 0:
            actor.attributes.mana -= paid_mana
            engine.skills._mana_event(turn, group, 0, actor, actor, skill_id, -paid_mana)
        if breath_ready:
            rt = eq.season_seal_runtime(actor.actor_id)
            rt.defend_resonance_ready_round = 0
            saved = max(0, full_cost - paid_mana)
            if saved > 0:
                rt.contribution_value = min(U64_MAX, rt.contribution_value + saved)
                eq.emit_season_resonance(
                    actor, actor.actor_id, SeasonBattleRules.RESONANCE_EVENT_BREATH_HALF_MANA, saved, turn, group,
                )
        if rule.cooldown_rounds > 0:
            stored = rule.cooldown_rounds  # 职业技能才多存 1 回合
            if engine.is_effective_single_cloned_skill(skill_id):
                stored = min(stored, SKILL_CLONE_SINGLE_MAX_COOLDOWN_STORE)
            stored = engine.water_resonance_cooldown(actor, stored)
            actor.skill_cooldown_rounds[skill_id] = stored
            if not engine.pve and self._carries_action_control(rule):
                # 对人战行动控制共用冷却：带几个控制都是隔几回合封一次。
                for other_id in actor.skill_table_ids:
                    other = engine.skills.rules.get(other_id)
                    if other_id != skill_id and other is not None and self._carries_action_control(other):
                        actor.skill_cooldown_rounds[other_id] = max(
                            actor.skill_cooldown_rounds.get(other_id, 0), stored,
                        )
        actor.ability_use_counts[skill_id] = actor.ability_use_counts.get(skill_id, 0) + 1
        paid_health = 0
        if rule.health_cost_mode > 0:
            left = 1 if rule.health_cost_mode == 1 else 0
            paid_health = max(0, actor.attributes.health - left)
            actor.attributes.health = left
            engine._event(
                turn, group, _EVENT_DAMAGE, actor, actor, skill_table_id=skill_id, value=paid_health,
                damage_origin=BattleDamageOrigin.RESOURCE_COST, target_health_after=left,
                target_mana_after=actor.attributes.mana,
            )
            engine._death(turn, group, actor, actor.actor_id)
            engine.trigger_clutch_shield(actor)
        return paid_mana, paid_health

    def _begin_next_round_boost(self, actor: Message, skill_id: int) -> int:
        """守势 / 防御共鸣在次轮就绪时激活护盾或治疗增幅，返回激活的共鸣种类（0 为未激活）。"""
        if (
            actor.actor_type != _ACTOR_PLAYER
            or not actor.HasField("equipment_effects")
            or not actor.equipment_effects.HasField("season_seal")
        ):
            return 0
        seal = actor.equipment_effects.season_seal
        kind = int(getattr(seal, "resonance_kind", 0))
        pct = int(getattr(seal, "resonance_param", 0))
        if int(getattr(seal, "resonance_skill_id", 0)) != skill_id or pct <= 0:
            return 0
        eq = self.engine.equipment_effects
        rt = eq.season_seal_runtime(actor.actor_id)
        if (
            kind in (SeasonBattleRules.RESONANCE_GUARD_SHIELD_BOOST, SeasonBattleRules.RESONANCE_GUARD_HEAL_BOOST)
            and not rt.guard_resonance_consumed
            and rt.guard_resonance_ready_round == self.engine.round_index
        ):
            rt.guard_resonance_consumed = True
            rt.guard_resonance_ready_round = 0
        elif (
            kind == SeasonBattleRules.RESONANCE_DEFEND_SHIELD_BOOST
            and rt.defend_resonance_ready_round == self.engine.round_index
        ):
            rt.defend_resonance_ready_round = 0
        else:
            return 0
        eq.active_next_round_boost_caster_id = actor.actor_id
        eq.active_next_round_boost_kind = kind
        eq.active_next_round_boost_pct = pct
        eq.active_next_round_boost_extra = 0
        return kind

    def _end_next_round_boost(self, actor: Message, kind: int, turn: Message, group: int) -> None:
        eq = self.engine.equipment_effects
        if not kind or eq.active_next_round_boost_caster_id != actor.actor_id:
            return
        extra = eq.active_next_round_boost_extra
        eq.active_next_round_boost_caster_id = 0
        eq.active_next_round_boost_kind = SeasonBattleRules.RESONANCE_NONE
        eq.active_next_round_boost_pct = 0
        eq.active_next_round_boost_extra = 0
        if extra > 0:
            rt = eq.season_seal_runtime(actor.actor_id)
            rt.contribution_value = min(U64_MAX, rt.contribution_value + extra)
            eq.emit_season_resonance(
                actor, actor.actor_id, SeasonBattleRules.RESONANCE_EVENT_BASE + kind, extra, turn, group,
            )

    def execute_skill(
        self,
        actor: Message,
        action: Message,
        rule: BattleSkill,
        turn: Message,
        group: int,
        *,
        origin: int = BattleDamageOrigin.DIRECT,
        scale: float = 1.0,
        rank_override: int = 0,
    ) -> None:
        """执行配置化主动战法（对照 `ExecuteConfiguredSkill`）；复制 / 反击镜像与混乱出手走同一条路。"""
        skill_id = action.skill_table_id
        normal = origin == BattleDamageOrigin.DIRECT
        if normal:
            # 提交后主目标可能已倒下：场上还有合法目标就由 select_targets 按本技能规则补位；付气血的技能不补位，整手作废。
            recheck = type(action)()
            recheck.CopyFrom(action)
            if rule.health_cost_mode == 0:
                recheck.target_id = 0
            if self.engine.skills.validate(actor, recheck) != 0:
                return
        targets = self.select_targets(actor, rule, action.target_id)
        if origin == BattleDamageOrigin.CONFUSION:
            targets = [self.engine.actors[action.target_id]]
        if not targets:
            return
        if normal and actor.actor_type == _ACTOR_PLAYER and rule.season_id != 0:
            self.engine.trial_tracker.record_season_skill_cast(actor)
        rank = rank_override or self.configured_rank(actor, rule, skill_id)
        mirror = origin == BattleDamageOrigin.MIRROR
        ctx = EffectContext(
            skill_id=skill_id,
            rank=max(1, rank) if mirror else rank,
            origin=origin,
            scale=scale,
            primary_target_id=targets[0].actor_id,
            is_multi_target=self._hits_multiple(actor, rule),
            primary_focus_bonus=normal and self._has_primary_focus(actor, rule, action.target_id, targets),
        )
        self.engine._event(
            turn, group, _EVENT_SKILL, actor, targets[0],
            skill_table_id=skill_id, hit_kind=_HIT_MIRROR if mirror else 0,
        )
        if not mirror:
            paid_mana, paid_health = self._pay_skill_cost(actor, rule, skill_id, turn, group)
            ctx = replace(ctx, paid_mana=paid_mana, paid_health=paid_health)
        effects_begin = len(turn.events)
        boost_kind = self._begin_next_round_boost(actor, skill_id) if normal else 0
        rules = self.engine.effects.rules
        cast_support = False
        for hit_index, target in enumerate(targets):
            if target.fled:
                continue
            # 条件在消费持续状态之前求定：毒火连催不能因为先消费了毒就丢掉火。
            effect_ids = [
                effect_id for effect_id in rule.effects
                if (effect := rules.get(effect_id)) is not None
                and not (hit_index > 0 and effect.effect_target == 1)
                and not (
                    effect.battle_op == BattleEffectOp.CONSUME_PERIODIC
                    and not (self.has_tag(target, effect.required_tag) and self.has_tag(target, effect.second_required_tag))
                )
            ]
            if self._apply_effects(actor, target, effect_ids, replace(ctx, hit_index=hit_index), turn, group):
                cast_support = True
            self.engine.equipment_effects.clear_pending_mystic_extend()
        self._end_next_round_boost(actor, boost_kind, turn, group)
        if normal:
            self.finish_active_skill_cast(actor, ctx, rule.damage_kind, effects_begin, cast_support, turn, group)

    def _apply_effects(
        self,
        actor: Message,
        target: Message,
        effect_ids: Iterable[int],
        ctx: EffectContext,
        turn: Message,
        group: int,
        depth: int = 0,
    ) -> bool:
        """对一个目标依次结算各条效果并累计段数，返回其中是否有治疗、护盾或回生印。"""
        cast_support = False
        for effect_id in effect_ids:
            self.apply_effect(actor, target, effect_id, ctx, turn, group, depth)
            row = self.engine.effects.rules.get(effect_id)
            op = BattleEffectOp.NONE if row is None else row.battle_op
            if op == BattleEffectOp.DAMAGE:
                ctx = replace(ctx, hit_ordinal=ctx.hit_ordinal + 1)
            elif op == BattleEffectOp.HEAL:
                ctx = replace(ctx, heal_ordinal=ctx.heal_ordinal + 1)
            elif op == BattleEffectOp.SHIELD:
                ctx = replace(ctx, shield_ordinal=ctx.shield_ordinal + 1)
            if op in (BattleEffectOp.HEAL, BattleEffectOp.SHIELD, BattleEffectOp.REVIVE_MARK):
                cast_support = True
        return cast_support

    @staticmethod
    def inspect_direct_strike(turn: Message, begin: int, source_id: int, skill_id: int) -> tuple[bool, bool]:
        """查一次出手的直接伤害段，返回（打中了, 扣到气血了）；被护盾整段接住也算打中。"""
        landed = dealt = False
        for event in turn.events[begin:]:
            if (
                event.event_type == _EVENT_DAMAGE
                and event.source_id == source_id
                and event.skill_table_id == skill_id
                and event.damage_origin == BattleDamageOrigin.DIRECT
            ):
                dealt = dealt or event.value > 0
                landed = landed or event.value > 0 or event.absorbed > 0
        return landed, dealt

    def finish_active_skill_cast(
        self,
        actor: Message,
        ctx: EffectContext,
        damage_kind: int,
        begin: int,
        cast_support: bool,
        turn: Message,
        group: int,
    ) -> None:
        """主动技能共用收尾：花掉单次攻击标记，再触发「技能后」与「辅助施放后」（对照 `FinishActiveSkillCast`）。"""
        landed, dealt = self.inspect_direct_strike(turn, begin, actor.actor_id, ctx.skill_id)
        if landed and _active(actor):
            self.consume_one_shot_attack_modifiers(actor, damage_kind, turn, group)
        primary = self.engine.actors.get(ctx.primary_target_id)
        if dealt and _active(actor) and primary is not None:
            self.trigger_buffs(actor, primary, BattleTrigger.AFTER_SKILL, damage_kind, ctx, turn, group)
        if cast_support and _active(actor):
            self.trigger_buffs(actor, actor, BattleTrigger.AFTER_SUPPORT_CAST, 0, ctx, turn, group)

    def execute_prepared_cast_if_ready(self, actor: Message, turn: Message, group: int) -> bool:
        """上回合进入蓄力且本回合未被控制 / 封印打断则自动释放（对照 `ExecutePreparedCastIfReady`）。"""
        rules = self.engine.effects.rules
        prepared = next((
            entry for entry in actor.buffs
            if (row := rules.get(entry.buff_table_id)) is not None
            and row.battle_op == BattleEffectOp.PREPARE_CAST
            and entry.applied_round < self.engine.round_index
        ), None)
        if prepared is None:
            return False
        skill_id = prepared.source_skill_id
        chosen_id = prepared.secondary_value
        payload = rules[prepared.buff_table_id].sub_buffs
        rule = self.engine.skills.rules.get(skill_id)
        blocked = (
            rule is None
            or self.engine.effects.has(actor, STUN, FREEZE)
            or self.has_state(actor, BattleStateKind.FREEZE)
            or self.has_state(actor, BattleStateKind.SLEEP)
            or self.has_state(actor, BattleStateKind.CONFUSION)
            or self.seal_block(actor, rule)
        )
        # 无论释放或被打断，蓄力状态都在本回合窗口清除（打断不退蓝、不退冷却）。
        self.remove_buff(actor, prepared.buff_id, turn, group)
        if blocked:
            return False
        targets = self.select_targets(actor, rule, chosen_id)
        if not targets:
            return True
        ctx = EffectContext(
            skill_id=skill_id,
            rank=max(1, self.configured_rank(actor, rule, skill_id)),
            primary_target_id=targets[0].actor_id,
            is_multi_target=self._subject_max_targets(actor, rule) > 1,
            is_prepared_cast=True,
            primary_focus_bonus=self._has_primary_focus(actor, rule, chosen_id, targets),
        )
        self.engine._event(turn, group, _EVENT_SKILL, actor, targets[0], skill_table_id=skill_id)
        effects_begin = len(turn.events)
        for hit_index, target in enumerate(targets):
            if not target.fled:
                self._apply_effects(actor, target, payload, replace(ctx, hit_index=hit_index), turn, group, depth=1)
        self.finish_active_skill_cast(actor, ctx, rule.damage_kind, effects_begin, False, turn, group)
        return True

    def execute_control(self, actor: Message, action: Message, turn: Message, group: int) -> bool:
        """冰冻 / 昏睡跳过、混乱打队友、封物不能普攻；返回本次行动是否已被控制吃掉（对照 `ExecuteConfiguredControl`）。"""
        if self.has_state(actor, BattleStateKind.FREEZE) or self.has_state(actor, BattleStateKind.SLEEP):
            return True
        engine = self.engine
        if not self.has_state(actor, BattleStateKind.CONFUSION):
            return action.action_type == _ACTION_ATTACK and self.is_basic_attack_blocked(actor)
        allies = [
            ally for ally in engine.actors.values()
            if ally.team_index == actor.team_index and ally.actor_id != actor.actor_id and _active(ally)
        ]
        if not allies:
            engine._defend(turn, group, actor, with_equipment=False)
            return True
        victim = allies[0 if len(allies) == 1 else int(engine.rng.next() % len(allies))]
        for skill_id in actor.skill_table_ids:
            rule = engine.skills.rules.get(skill_id)
            if rule is None or rule.battle_model != 1 or not rule.action_tags & (ACTION_TAG_PHYSICAL | ACTION_TAG_MAGIC):
                continue
            confused = engine.protocol.message("BattleAction", action_type=_ACTION_SKILL, skill_table_id=skill_id)
            if engine.skills.validate(actor, confused) != 0:
                continue
            confused.target_id = victim.actor_id
            self.execute_skill(actor, confused, rule, turn, group, origin=BattleDamageOrigin.CONFUSION)
            return True
        if self.is_basic_attack_blocked(actor):
            engine._defend(turn, group, actor, with_equipment=False)
            return True
        engine._event(turn, group, _EVENT_ATTACK, actor, victim)
        amount, critical = engine._roll_damage(actor, victim, _basic_attack_rule(_DAMAGE_PHYSICAL), 10.0)
        engine._resolve_damage(
            turn, group, actor, victim, amount, _DAMAGE_PHYSICAL,
            EffectContext(origin=BattleDamageOrigin.CONFUSION, critical=critical),
        )
        return True

    def trigger_buffs(
        self,
        owner: Message,
        other: Message,
        trigger: int,
        damage_kind: int,
        ctx: EffectContext,
        turn: Message,
        group: int,
    ) -> None:
        """结算单位身上到点触发的配置化监听（对照 `TriggerConfiguredBuffs`）。"""
        redirected = trigger == BattleTrigger.AFTER_TAKE and ctx.origin == BattleDamageOrigin.REDIRECT
        if not _active(owner) or (
            ctx.origin != BattleDamageOrigin.DIRECT
            and not redirected
            and trigger not in (BattleTrigger.AFTER_PERIODIC, BattleTrigger.AFTER_CONTROL_ATTEMPT)
        ):
            return
        effects = self.engine.effects
        round_index = self.engine.round_index
        for buff_id in [entry.buff_id for entry in owner.buffs]:
            index = effects._index(owner, buff_id)
            if index is None or not _active(owner):
                continue
            entry = owner.buffs[index]
            row = effects.rules.get(entry.buff_table_id)
            if row is None or not self._trigger_matches(owner, other, row, trigger, damage_kind, ctx):
                continue
            # 援护转来的伤害只给成长光环叠层，不再递归触发反击、反伤或回蓝。
            if redirected and row.battle_op != BattleEffectOp.GROWING_AURA:
                continue
            same_round = entry.last_trigger_round == round_index
            if row.per_round_limit > 0 and same_round and entry.trigger_count >= row.per_round_limit:
                continue
            if 0.0 < row.trigger_chance < 1.0 and self.engine.rng.unit() >= row.trigger_chance:
                continue
            entry.trigger_count = entry.trigger_count + 1 if same_round else 1
            entry.last_trigger_round = round_index
            hits_before = entry.remaining_hits
            if row.battle_op == BattleEffectOp.GROWING_AURA:
                if entry.stacks < max(1, row.stack_limit):
                    entry.stacks += 1
            else:
                source_id = entry.source_skill_id
                source_rule = self.engine.skills.rules.get(source_id)
                rank = 1 if source_rule is None else self.configured_rank(owner, source_rule, source_id)
                self._fire_trigger(
                    owner, other, row, damage_kind, ctx, replace(ctx, skill_id=source_id, rank=rank), turn, group,
                )
            index = effects._index(owner, buff_id)
            if index is None or hits_before == 0:
                continue
            if hits_before == 1:
                self.remove_buff(owner, buff_id, turn, group)
            else:
                owner.buffs[index].remaining_hits = hits_before - 1

    def _trigger_matches(
        self, owner: Message, other: Message, row: BattleBuff, trigger: int, damage_kind: int, ctx: EffectContext,
    ) -> bool:
        if row.battle_op == BattleEffectOp.NONE or not _matches_damage(row, damage_kind):
            return False
        if row.trigger_event != trigger and not (
            row.trigger_event == BattleTrigger.AFTER_DIRECT_ATTACK
            and trigger in (BattleTrigger.AFTER_BASIC, BattleTrigger.AFTER_SKILL)
        ):
            return False
        if trigger == BattleTrigger.AFTER_PERIODIC:
            allowed = {
                "": (BattleStateKind.POISON, BattleStateKind.BURN),
                "Poison": (BattleStateKind.POISON,),
                "Burn": (BattleStateKind.BURN,),
            }
            if ctx.periodic_state not in allowed.get(row.required_tag, ()):
                return False
        elif row.required_tag and not (
            self.has_tag(other, row.required_tag)
            or (row.second_required_tag and self.has_tag(other, row.second_required_tag))
        ):
            return False
        return not (
            row.battle_op == BattleEffectOp.GROWING_AURA
            and trigger != BattleTrigger.AFTER_SUPPORT_CAST
            and owner.team_index == other.team_index
        )

    def _fire_trigger(
        self,
        owner: Message,
        other: Message,
        row: BattleBuff,
        damage_kind: int,
        ctx: EffectContext,
        triggered: EffectContext,
        turn: Message,
        group: int,
    ) -> None:
        """`ctx` 是引发触发的那一段，`triggered` 已换成监听条目自己的来源技能与等级。"""
        op = row.battle_op
        if op == BattleEffectOp.MIRROR_SKILL:
            self._mirror_incoming(owner, other, row, damage_kind, ctx, turn, group)
        elif op == BattleEffectOp.REFLECT_DAMAGE:
            self.engine._resolve_damage(
                turn, group, owner, other, ctx.actual_damage * row.secondary_ratio, damage_kind,
                replace(triggered, origin=BattleDamageOrigin.REFLECT, critical=False), hit_kind=_HIT_REFLECT,
            )
        elif op == BattleEffectOp.PURSUIT_DAMAGE:
            self._pursue(owner, other, row, triggered, turn, group)
        elif op == BattleEffectOp.CONDITIONAL_HEAL:
            self.resolve_heal(owner, owner, self.effect_value(owner, owner, row, triggered), triggered, turn, group)
        elif op in (BattleEffectOp.CONDITIONAL_MANA, BattleEffectOp.DRAIN_MANA):
            drain = op == BattleEffectOp.DRAIN_MANA
            recipient = other if drain else owner
            if _active(recipient):
                self._change_mana(
                    owner, recipient, PetAndSupportEffects.whole(self.effect_value(owner, recipient, row, triggered)),
                    drain=drain, turn=turn, group=group, hit=ctx.hit_index,
                )
        elif op in (BattleEffectOp.APPLY_CHILDREN, BattleEffectOp.EVASION_CHARGE):
            for child in row.sub_buffs:
                self.apply_effect(owner, owner, child, triggered, turn, group, 1)
            for child in row.target_sub_buffs:
                self.apply_effect(owner, other, child, triggered, turn, group, 1)

    def _mirror_incoming(
        self,
        owner: Message,
        other: Message,
        row: BattleBuff,
        damage_kind: int,
        ctx: EffectContext,
        turn: Message,
        group: int,
    ) -> None:
        """反击镜像：用挨到的那一招（普攻则普攻）打回去；首领的招、禁复制与禁招的招不镜像。"""
        if (
            self.has_state(owner, BattleStateKind.FREEZE)
            or self.has_state(owner, BattleStateKind.SLEEP)
            or not _active(other)
        ):
            return
        if damage_kind == _DAMAGE_PHYSICAL:
            if self.is_physical_forbidden(owner):
                return
        elif damage_kind == _DAMAGE_MAGIC and self.is_magic_forbidden(owner):
            return
        incoming = self.engine.skills.rules.get(ctx.skill_id)
        if incoming is not None and (
            other.is_boss or incoming.forbid_copy or self.engine.is_skill_banned(ctx.skill_id)
        ):
            return
        scale = row.ratio if row.ratio > 0 else 1.0
        if incoming is not None and incoming.battle_model == 1:
            action = self.engine.protocol.message(
                "BattleAction", action_type=_ACTION_SKILL, skill_table_id=ctx.skill_id, target_id=other.actor_id,
            )
            self.execute_skill(
                owner, action, incoming, turn, group, origin=BattleDamageOrigin.MIRROR, scale=scale,
            )
            return
        rule = _basic_attack_rule(damage_kind) if incoming is None else incoming
        amount, critical = self.engine._roll_damage(owner, other, rule, rule.damage(owner.level), scale=scale)
        self.engine._resolve_damage(
            turn, group, owner, other, amount, damage_kind,
            replace(ctx, origin=BattleDamageOrigin.MIRROR, critical=critical), hit_kind=_HIT_MIRROR,
        )

    def _pursue(
        self, owner: Message, other: Message, row: BattleBuff, ctx: EffectContext, turn: Message, group: int,
    ) -> None:
        """追击：对刚打的目标再来一下，多目标的随机补其他敌人。"""
        if not _active(other):
            return
        count = max(1, row.pet_target_count if owner.actor_type == _ACTOR_PET else row.target_count)
        targets = [other]
        candidates = [
            enemy for enemy in self.engine.actors.values()
            if _active(enemy) and enemy.team_index != owner.team_index and enemy.actor_id != other.actor_id
        ]
        while len(targets) < count and candidates:
            pick = 0 if len(candidates) == 1 else int(self.engine.rng.next() % len(candidates))
            targets.append(candidates.pop(pick))
        damage_kind = _DAMAGE_MAGIC if row.damage_filter == 2 else _DAMAGE_PHYSICAL
        for target in targets:
            if not _active(target):
                continue
            amount, critical = self.engine._roll_damage(
                owner, target, _basic_attack_rule(damage_kind), 10.0, scale=row.ratio if row.ratio > 0 else 1.0,
            )
            self.engine._resolve_damage(
                turn, group, owner, target, amount, damage_kind,
                replace(ctx, origin=BattleDamageOrigin.PURSUIT, critical=critical), hit_kind=_HIT_PURSUIT,
            )

    def begin_round(self) -> None:
        """回合初：清本回合用量与过期的控场回响，给逐回合成长的光环叠一层（对照 `BeginConfiguredRound`）。"""
        engine = self.engine
        for actor in engine.actors.values():
            actor.ClearField("round_effect_usage")
            for state in actor.artifact_states:
                if 0 < state.pending_round < engine.round_index:
                    state.ClearField("pending_round")
                    state.ClearField("pending_ailment_kind")
            for entry in actor.buffs:
                row = engine.effects.rules.get(entry.buff_table_id)
                if (
                    row is None
                    or row.battle_op != BattleEffectOp.GROWING_AURA
                    or row.trigger_event != BattleTrigger.ROUND_START
                    or engine.round_index < max(1, row.start_round)
                ):
                    continue
                if row.require_living_caster:
                    caster = engine.actors.get(entry.caster_id)
                    if caster is None or not _active(caster):
                        continue
                entry.stacks = min(max(1, row.stack_limit), entry.stacks + 1)

    def tick_buffs(self, turn: Message) -> None:
        """回合末分三段结算配置化条目：持续伤害、回生印、时长（对照 `TickConfiguredBuffs`）。

        全场先伤害后复苏，插入顺序才不会让同样的回生印出现不同的存活结果。
        """
        engine = self.engine
        for phase in (self._tick_periodic_damage, self._tick_revive_mark, self._tick_duration):
            for actor in engine.actors.values():
                if actor.fled or not self.has_configured_buffs(actor):
                    continue
                engine._group += 1
                for buff_id in [entry.buff_id for entry in actor.buffs]:
                    index = engine.effects._index(actor, buff_id)
                    if index is None:
                        continue
                    entry = actor.buffs[index]
                    row = engine.effects.rules.get(entry.buff_table_id)
                    if row is None or row.battle_op == BattleEffectOp.NONE or entry.tick_round > engine.round_index:
                        continue
                    phase(actor, entry, row, turn, engine._group)

    def _spend_tick(self, actor: Message, buff_id: int, ticks_before: int) -> None:
        index = self.engine.effects._index(actor, buff_id)
        if index is not None:
            actor.buffs[index].remaining_ticks = ticks_before - 1

    def _tick_periodic_damage(self, actor: Message, entry: Message, row: BattleBuff, turn: Message, group: int) -> None:
        ticks = entry.remaining_ticks
        if row.battle_op != BattleEffectOp.PERIODIC_DAMAGE or actor.is_dead or ticks == 0:
            return
        buff_id = entry.buff_id
        self.engine._resolve_damage(
            turn, group, self.engine.actors.get(entry.caster_id, actor), actor, float(entry.snapshot_value),
            _DAMAGE_PHYSICAL if row.damage_filter == 1 else _DAMAGE_MAGIC,
            EffectContext(
                skill_id=entry.source_skill_id, origin=BattleDamageOrigin.PERIODIC, periodic_state=row.state_kind,
            ),
        )
        self._spend_tick(actor, buff_id, ticks)

    def _tick_revive_mark(self, actor: Message, entry: Message, row: BattleBuff, turn: Message, group: int) -> None:
        ticks = entry.remaining_ticks
        if row.battle_op != BattleEffectOp.REVIVE_MARK or ticks == 0:
            return
        buff_id = entry.buff_id
        if actor.is_dead:
            ratio = row.secondary_ratio if row.secondary_ratio > 0 else 0.2
            actor.is_dead = False
            actor.attributes.health = max(1, min(actor.max_health, scaled(actor.max_health, ratio)))
            turn.events.add(
                event_type=_EVENT_REVIVE,
                source_id=entry.caster_id,
                target_id=actor.actor_id,
                group_id=group,
                buff_table_id=entry.buff_table_id,
                buff_instance_id=buff_id,
                target_health_after=actor.attributes.health,
                target_mana_after=actor.attributes.mana,
            )
            self.remove_buff(actor, buff_id, turn, group)
            return
        has_snapshot = entry.HasField("outgoing_heal_snapshot")
        self.resolve_heal(
            self.engine.actors.get(entry.caster_id, actor), actor,
            entry.outgoing_heal_snapshot if has_snapshot else float(entry.snapshot_value),
            EffectContext(skill_id=entry.source_skill_id, healing_snapshot=has_snapshot), turn, group,
        )
        self._spend_tick(actor, buff_id, ticks)

    def _tick_duration(self, actor: Message, entry: Message, row: BattleBuff, turn: Message, group: int) -> None:
        if row.battle_op in (BattleEffectOp.PERIODIC_DAMAGE, BattleEffectOp.REVIVE_MARK):
            if entry.remaining_ticks == 0:
                self.remove_buff(actor, entry.buff_id, turn, group)
        elif row.config_duration_rounds > 0:
            if entry.remain_rounds <= 1:
                self.remove_buff(actor, entry.buff_id, turn, group)
            else:
                entry.remain_rounds -= 1


# ---------------------------------------------------------------------------
# 9. 五行玩法扩展纯规则（对照 wuxing_expansion_rules.h）
# ---------------------------------------------------------------------------

WUXING_ELEMENT_NONE = 0
WUXING_ELEMENT_METAL = 1
WUXING_ELEMENT_WOOD = 2
WUXING_ELEMENT_WATER = 3
WUXING_ELEMENT_FIRE = 4
WUXING_ELEMENT_EARTH = 5

MAX_WUXING_FORMATION_ID = 5
WUXING_TOWER_MAX_FLOORS = 10
WUXING_TOWER_OFFER_COUNT = 3
MAX_SAVED_BUILD_BOOKMARKS = 12
WUXING_SYNERGY_INTERVAL_ROUNDS = 3
WUXING_SYNERGY_BONUS_PCT = 10
WUXING_FORMATION_COUNTER_BONUS_PCT = 5
WUXING_FIRE_CRIT_BURN_CAP_PER_HIT = 1500

_WUXING_DAY_MS = 86_400_000
_WUXING_WEEK_MS = 7 * _WUXING_DAY_MS
_WUXING_FIRST_MONDAY_05_UTC8_MS = 3 * _WUXING_DAY_MS + 21 * 3_600_000

_TOWER_FLOOR_DUNGEONS: dict[int, int] = {
    1: 101,
    2: 103,
    3: 105,
    4: 107,
    5: 103,
    6: 101,
    7: 105,
    8: 107,
    9: 103,
    10: 107,
}


def wuxing_week_key(now_ms_val: int) -> int:
    """按 UTC+8 周一 05:00 计算五行幻境周键（正整数单调递增）。"""
    if now_ms_val < _WUXING_FIRST_MONDAY_05_UTC8_MS:
        return 1
    return int((now_ms_val - _WUXING_FIRST_MONDAY_05_UTC8_MS) // _WUXING_WEEK_MS) + 1


def element_of_class(class_id: int) -> int:
    """角色门派/职业映射到五行属性（1..5，0=无）。"""
    return WUXING_ELEMENT_NONE if class_id == 0 else ((class_id - 1) % 5) + 1


def element_of_pet(pet_table_id: int) -> int:
    """灵宠表 ID 映射到五行属性（1..5，0=无）。"""
    return WUXING_ELEMENT_NONE if pet_table_id == 0 else ((pet_table_id - 1) % 5) + 1


def element_generates(producer: int, receiver: int) -> bool:
    """五行相生链：金(1)→水(3)→木(2)→火(4)→土(5)→金(1)。"""
    return (producer, receiver) in (
        (WUXING_ELEMENT_METAL, WUXING_ELEMENT_WATER),
        (WUXING_ELEMENT_WATER, WUXING_ELEMENT_WOOD),
        (WUXING_ELEMENT_WOOD, WUXING_ELEMENT_FIRE),
        (WUXING_ELEMENT_FIRE, WUXING_ELEMENT_EARTH),
        (WUXING_ELEMENT_EARTH, WUXING_ELEMENT_METAL),
    )


def are_elements_mutually_generating(first: int, second: int) -> bool:
    """判定两五行是否互为相生（人生宠或宠生人皆触发）。"""
    return element_generates(first, second) or element_generates(second, first)


def is_synergy_round(round_index: int) -> bool:
    """判定指定回合是否触发人宠五行相生合击（第 3/6/9... 回合）。"""
    return round_index > 0 and (round_index % WUXING_SYNERGY_INTERVAL_ROUNDS) == 0


@dataclass(frozen=True, slots=True)
class WuxingFormationDef:
    """五套免费道家阵法定义（与 C++ `WuxingFormationDef` 逐项一致）。"""

    id: int = 0
    element: int = WUXING_ELEMENT_NONE
    counters_id: int = 0
    damage_bonus_pct: int = 0
    damage_taken_reduce_pct: int = 0
    speed_bonus_pct: int = 0
    heal_shield_bonus_pct: int = 0
    control_resist_pct: int = 0
    round_mana_regen_pct: int = 0
    crit_bonus_pct: int = 0
    pet_damage_bonus_pct: int = 0
    opening_shield_pct: int = 0


_EMPTY_FORMATION = WuxingFormationDef()

WUXING_FORMATIONS: tuple[WuxingFormationDef, ...] = (
    # 1 天覆阵（金）：直伤 +5%、人物速度 +1%，克地载阵(2)
    WuxingFormationDef(1, WUXING_ELEMENT_METAL, 2, damage_bonus_pct=5, speed_bonus_pct=1),
    # 2 地载阵（土）：受击减伤 +7%、开局 4% 护盾，克风扬阵(3)
    WuxingFormationDef(2, WUXING_ELEMENT_EARTH, 3, damage_taken_reduce_pct=7, opening_shield_pct=4),
    # 3 风扬阵（木）：人物速度 +2%、治疗与护盾 +4%，克云垂阵(4)
    WuxingFormationDef(3, WUXING_ELEMENT_WOOD, 4, speed_bonus_pct=2, heal_shield_bonus_pct=4),
    # 4 云垂阵（水）：受击减伤 +7%、控制抗性 +8%、回合初回复 3% 法力，克虎翼阵(5)
    WuxingFormationDef(
        4, WUXING_ELEMENT_WATER, 5, damage_taken_reduce_pct=7, control_resist_pct=8, round_mana_regen_pct=3,
    ),
    # 5 虎翼阵（火）：暴击率 +4%、出战灵宠伤害 +12%，克天覆阵(1)
    WuxingFormationDef(5, WUXING_ELEMENT_FIRE, 1, crit_bonus_pct=4, pet_damage_bonus_pct=12),
)


def is_valid_formation_id(formation_id: int) -> bool:
    """校验五行阵法 ID 是否合法（0..5）。"""
    return 0 <= formation_id <= MAX_WUXING_FORMATION_ID


def formation_of(formation_id: int) -> WuxingFormationDef:
    """按阵法 ID 返回定义，0 或越界返回空阵法。"""
    if 1 <= formation_id <= MAX_WUXING_FORMATION_ID:
        return WUXING_FORMATIONS[formation_id - 1]
    return _EMPTY_FORMATION


def formation_counter_bonus_pct(attacker_formation_id: int, defender_formation_id: int) -> int:
    """判定阵法克制环（1>2>3>4>5>1），克制方获得 +5% 直伤。"""
    if not (1 <= attacker_formation_id <= MAX_WUXING_FORMATION_ID and 1 <= defender_formation_id <= MAX_WUXING_FORMATION_ID):
        return 0
    return (
        WUXING_FORMATION_COUNTER_BONUS_PCT
        if WUXING_FORMATIONS[attacker_formation_id - 1].counters_id == defender_formation_id
        else 0
    )


@dataclass(frozen=True, slots=True)
class WuxingTowerSigilDef:
    """五行幻境 15 枚局内五行符印定义（与 C++ `WuxingTowerSigilDef` 逐项一致）。"""

    id: int = 0
    element: int = WUXING_ELEMENT_NONE
    rarity: int = 1
    damage_pct: int = 0
    crit_pct: int = 0
    crit_damage_pct: int = 0
    shield_break_bonus_pct: int = 0
    heal_shield_pct: int = 0
    pet_damage_pct: int = 0
    round_hp_regen_pct: int = 0
    round_mana_regen_pct: int = 0
    control_resist_pct: int = 0
    on_hit_mana_regen_pct: int = 0
    damage_taken_reduce_pct: int = 0
    first3_rounds_damage_pct: int = 0
    single_target_damage_pct: int = 0
    crit_burn_max_hp_pct: int = 0
    opening_shield_pct: int = 0
    reflect_pct: int = 0


WUXING_TOWER_SIGILS: tuple[WuxingTowerSigilDef, ...] = (
    # 金系（101..103）
    WuxingTowerSigilDef(101, WUXING_ELEMENT_METAL, 1, damage_pct=8),
    WuxingTowerSigilDef(102, WUXING_ELEMENT_METAL, 2, crit_pct=12, shield_break_bonus_pct=25),
    WuxingTowerSigilDef(103, WUXING_ELEMENT_METAL, 3, damage_pct=14, crit_damage_pct=20),
    # 木系（201..203）
    WuxingTowerSigilDef(201, WUXING_ELEMENT_WOOD, 1, heal_shield_pct=12),
    WuxingTowerSigilDef(202, WUXING_ELEMENT_WOOD, 2, pet_damage_pct=18),
    WuxingTowerSigilDef(203, WUXING_ELEMENT_WOOD, 3, pet_damage_pct=22, round_hp_regen_pct=5),
    # 水系（301..303）
    WuxingTowerSigilDef(301, WUXING_ELEMENT_WATER, 1, round_mana_regen_pct=8),
    WuxingTowerSigilDef(302, WUXING_ELEMENT_WATER, 2, control_resist_pct=15, on_hit_mana_regen_pct=4),
    WuxingTowerSigilDef(303, WUXING_ELEMENT_WATER, 3, round_mana_regen_pct=10, control_resist_pct=20, damage_taken_reduce_pct=8),
    # 火系（401..403）
    WuxingTowerSigilDef(401, WUXING_ELEMENT_FIRE, 1, first3_rounds_damage_pct=14),
    WuxingTowerSigilDef(402, WUXING_ELEMENT_FIRE, 2, single_target_damage_pct=12),
    WuxingTowerSigilDef(403, WUXING_ELEMENT_FIRE, 3, damage_pct=16, crit_burn_max_hp_pct=3),
    # 土系（501..503）
    WuxingTowerSigilDef(501, WUXING_ELEMENT_EARTH, 1, opening_shield_pct=12),
    WuxingTowerSigilDef(502, WUXING_ELEMENT_EARTH, 2, reflect_pct=12),
    WuxingTowerSigilDef(503, WUXING_ELEMENT_EARTH, 3, damage_taken_reduce_pct=12, opening_shield_pct=20, reflect_pct=15),
)

_TOWER_SIGIL_BY_ID: dict[int, WuxingTowerSigilDef] = {d.id: d for d in WUXING_TOWER_SIGILS}


def find_tower_sigil(sigil_id: int) -> WuxingTowerSigilDef | None:
    """按符印 ID 查找定义，不存在返回 None。"""
    return _TOWER_SIGIL_BY_ID.get(sigil_id)


def is_valid_tower_sigil_id(sigil_id: int) -> bool:
    """校验符印 ID 是否属于 15 枚合法五行幻境符印。"""
    return sigil_id in _TOWER_SIGIL_BY_ID


@dataclass(slots=True)
class WuxingTowerSigilBonuses:
    """聚合本轮五行幻境全部已选符印的局内确定性加成。"""

    damage_pct: int = 0
    crit_pct: int = 0
    crit_damage_pct: int = 0
    shield_break_bonus_pct: int = 0
    heal_shield_pct: int = 0
    pet_damage_pct: int = 0
    round_hp_regen_pct: int = 0
    round_mana_regen_pct: int = 0
    control_resist_pct: int = 0
    on_hit_mana_regen_pct: int = 0
    damage_taken_reduce_pct: int = 0
    first3_rounds_damage_pct: int = 0
    single_target_damage_pct: int = 0
    crit_burn_max_hp_pct: int = 0
    opening_shield_pct: int = 0
    reflect_pct: int = 0


def aggregate_tower_sigils(sigil_ids: Iterable[int]) -> WuxingTowerSigilBonuses:
    """去重聚合已选幻境符印的数值加成（忽略重复 ID）。"""
    total = WuxingTowerSigilBonuses()
    seen: set[int] = set()
    for sid in sigil_ids:
        if sid in seen:
            continue
        defn = _TOWER_SIGIL_BY_ID.get(sid)
        if defn is None:
            continue
        seen.add(sid)
        total.damage_pct += defn.damage_pct
        total.crit_pct += defn.crit_pct
        total.crit_damage_pct += defn.crit_damage_pct
        total.shield_break_bonus_pct += defn.shield_break_bonus_pct
        total.heal_shield_pct += defn.heal_shield_pct
        total.pet_damage_pct += defn.pet_damage_pct
        total.round_hp_regen_pct += defn.round_hp_regen_pct
        total.round_mana_regen_pct += defn.round_mana_regen_pct
        total.control_resist_pct += defn.control_resist_pct
        total.on_hit_mana_regen_pct += defn.on_hit_mana_regen_pct
        total.damage_taken_reduce_pct += defn.damage_taken_reduce_pct
        total.first3_rounds_damage_pct += defn.first3_rounds_damage_pct
        total.single_target_damage_pct += defn.single_target_damage_pct
        total.crit_burn_max_hp_pct += defn.crit_burn_max_hp_pct
        total.opening_shield_pct += defn.opening_shield_pct
        total.reflect_pct += defn.reflect_pct
    return total


def tower_floor_dungeon_id(floor: int) -> int:
    """幻境层数映射到既有稳定首领试炼普通副本 ID。"""
    return _TOWER_FLOOR_DUNGEONS.get(floor, 101)


def tower_floor_leyline_element(week_key: int, floor: int) -> int:
    """按周键与层数确定性计算本层环境五行灵脉（1..5）。"""
    clamped = floor if 1 <= floor <= WUXING_TOWER_MAX_FLOORS else 1
    return ((week_key + clamped - 1) % 5) + 1


def tower_monster_health_pct(floor: int) -> int:
    """计算五行幻境指定层数的怪物气血倍率百分比。"""
    f = floor if 1 <= floor <= WUXING_TOWER_MAX_FLOORS else 1
    pct = 85 + (f - 1) * 8
    if f == 5:
        pct += 10
    if f == 10:
        pct += 20
    return pct


def tower_monster_attack_pct(floor: int) -> int:
    """计算五行幻境指定层数的怪物攻击倍率百分比。"""
    f = floor if 1 <= floor <= WUXING_TOWER_MAX_FLOORS else 1
    pct = 85 + (f - 1) * 5
    if f == 5:
        pct += 6
    if f == 10:
        pct += 12
    return pct


def mix_seed_u64(x: int) -> int:
    """64 位无符号 SplitMix64 混淆（与 C++ `wuxing::MixSeed` 逐位一致）。"""
    x = (x + 0x9E3779B97F4A7C15) & U64_MAX
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & U64_MAX
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & U64_MAX
    return (x ^ (x >> 31)) & U64_MAX


def roll_tower_sigil_offer(
    week_key: int,
    run_id: int,
    cleared_floor: int,
    owned_sigils: Sequence[int],
) -> list[int]:
    """确定性抽取 3 枚不重复且未持有的幻境符印（与 C++ `RollTowerSigilOffer` 逐项一致）。"""
    owned = set(owned_sigils)
    pool = [
        defn.id
        for defn in WUXING_TOWER_SIGILS
        if defn.id not in owned and not (cleared_floor <= 3 and defn.rarity >= 3)
    ]
    if len(pool) < WUXING_TOWER_OFFER_COUNT:
        pool = [defn.id for defn in WUXING_TOWER_SIGILS if defn.id not in owned]
    offers: list[int] = []
    seed_in = (
        ((week_key & 0xFFFFFFFF) << 32)
        ^ mix_seed_u64(run_id & U64_MAX)
        ^ ((cleared_floor * 0x517CC1B727220A95) & U64_MAX)
    ) & U64_MAX
    state = mix_seed_u64(seed_in)
    while pool and len(offers) < WUXING_TOWER_OFFER_COUNT:
        state = mix_seed_u64(state)
        idx = state % len(pool)
        offers.append(pool.pop(idx))
    return offers


def is_valid_custom_duel_round_limit(round_limit_override: int) -> bool:
    """自定义切磋回合上限白名单：0=默认；仅允许 8/12/20 回合。"""
    return round_limit_override in (0, 8, 12, 20)


# ---- 五行幻境 V2：15 枚机制改造型五行奇策与 6 关分岔探索纯规则（对照 wuxing_expansion_rules.h） ----

WUXING_REALM_V2_VERSION = 2
WUXING_REALM_V2_MAX_NODES = 6
WUXING_REALM_V2_RESONANCE_THRESHOLD = 3

REALM_NODE_NEED_BRANCH = 0  # 第 2 / 4 关待选分岔
REALM_NODE_NORMAL = 1       # 普通战
REALM_NODE_ELITE = 2        # 精英强敌（必出灵/仙奇策）
REALM_NODE_BOSS = 3         # 第 6 关终局首领
REALM_NODE_EVENT = 4        # 第 2 关右路：奇遇事件
REALM_NODE_REST = 5         # 第 4 关右路：秘境休整

REALM_EVENT_NONE = 0
REALM_EVENT_ENCOUNTER = 1
REALM_EVENT_REST = 2

REALM_BRANCH_ELITE = 1      # 左路：精英强敌
REALM_BRANCH_SPECIAL = 2    # 右路：奇遇事件 / 秘境休整

# 五行幻境 V2 15 枚机制改造型五行奇策 ID（5 行 × 3 档，号段 601..643，与 V1 101..503 物理隔离）。
BOON_METAL_BREAK_REFUND = 601    # 金·凡：破盾返还 50% 法力并追加 60% 斩击
BOON_METAL_CRIT_SPLASH = 602     # 金·灵：暴击向随机另一存活敌方溅射 40% 实伤
BOON_METAL_FIRST_PIERCE = 603    # 金·仙：每回合己方首次直击无视 35% 防御（+35% 穿透增伤）
BOON_WOOD_DOT_SPREAD = 611       # 木·凡：敌方持续伤害跳字向其余存活敌方传染 50%
BOON_WOOD_HEAL_EMPOWER = 612     # 木·灵：获得治疗或护盾后下次直击 +20% 伤害
BOON_WOOD_PET_FOLLOW_UP = 613    # 木·仙：主角普攻/单体技能后出战灵宠免费追击 70% 普攻（每回合 1 次）
BOON_WATER_FREE_FIRST_CAST = 621 # 水·凡：每回合己方首招主动技能法力消耗降至 0
BOON_WATER_EXTEND_CONTROL = 622  # 水·灵：硬控/封印成功持续 +1 回合；免疫则附加 2 回合 18% 易伤
BOON_WATER_SKILL_ECHO = 623      # 水·仙：主角每第 3 次施放主动进攻技能额外以 55% 威力连发 1 次
BOON_FIRE_SHIELD_BLAST = 631     # 火·凡：任意护盾碎裂时对敌方全体造成护盾上限 30% 真伤（封顶 1800）
BOON_FIRE_LOW_HP_FURY = 632      # 火·灵：气血低于 60% 时按已损气血比例获至高 +35% 直伤与 +20% 暴击
BOON_FIRE_ROUND_END_BURN = 633   # 火·仙：回合末对最高气血敌人叠 1 层灼伤（至多 3 层，每层 4% 上限 1500）
BOON_EARTH_DOUBLE_REFLECT = 641  # 土·凡：反震伤害翻倍（×200%）且附 2 回合破甲（降防 15%）
BOON_EARTH_CLUTCH_SHIELD = 642   # 土·灵：每战首次气血跌破 35% 自动获得 25% 最大气血护盾
BOON_EARTH_SHIELD_STRIKE = 643   # 土·仙：开局获 18% 护盾，持盾期间攻击附加当前护盾 25% 伤害（封顶 1200）

BOON_SHIELD_SHATTER_DAMAGE_CAP = 1800
BOON_SHIELD_ATTACK_BONUS_CAP = 1200
BOON_ROUND_END_BURN_CAP = 1500
BOON_MAX_PROC_DEPTH = 1

# 公平 3x3 试炼预设白名单（与 RankedPreset 101..103 / 201..203 严格一致）。
DEFAULT_FAIR_CHAR_PRESET_ID = 101
DEFAULT_FAIR_PET_PRESET_ID = 201


def is_valid_fair_char_preset_id(preset_id: int) -> bool:
    """校验公平 3x3 试炼人物预设 ID 白名单（101..103）。"""
    return 101 <= int(preset_id) <= 103


def is_valid_fair_pet_preset_id(preset_id: int) -> bool:
    """校验公平 3x3 试炼灵宠预设 ID 白名单（201..203）。"""
    return 201 <= int(preset_id) <= 203


@dataclass(frozen=True, slots=True)
class WuxingRealmBoonDef:
    """五行幻境 V2 机制改造型奇策定义（与 C++ `WuxingRealmBoonDef` 逐项一致）。"""

    id: int = 0
    element: int = WUXING_ELEMENT_NONE
    rarity: int = 1
    bit_index: int = 0


WUXING_REALM_BOONS: tuple[WuxingRealmBoonDef, ...] = (
    WuxingRealmBoonDef(BOON_METAL_BREAK_REFUND, WUXING_ELEMENT_METAL, 1, 0),
    WuxingRealmBoonDef(BOON_METAL_CRIT_SPLASH, WUXING_ELEMENT_METAL, 2, 1),
    WuxingRealmBoonDef(BOON_METAL_FIRST_PIERCE, WUXING_ELEMENT_METAL, 3, 2),
    WuxingRealmBoonDef(BOON_WOOD_DOT_SPREAD, WUXING_ELEMENT_WOOD, 1, 3),
    WuxingRealmBoonDef(BOON_WOOD_HEAL_EMPOWER, WUXING_ELEMENT_WOOD, 2, 4),
    WuxingRealmBoonDef(BOON_WOOD_PET_FOLLOW_UP, WUXING_ELEMENT_WOOD, 3, 5),
    WuxingRealmBoonDef(BOON_WATER_FREE_FIRST_CAST, WUXING_ELEMENT_WATER, 1, 6),
    WuxingRealmBoonDef(BOON_WATER_EXTEND_CONTROL, WUXING_ELEMENT_WATER, 2, 7),
    WuxingRealmBoonDef(BOON_WATER_SKILL_ECHO, WUXING_ELEMENT_WATER, 3, 8),
    WuxingRealmBoonDef(BOON_FIRE_SHIELD_BLAST, WUXING_ELEMENT_FIRE, 1, 9),
    WuxingRealmBoonDef(BOON_FIRE_LOW_HP_FURY, WUXING_ELEMENT_FIRE, 2, 10),
    WuxingRealmBoonDef(BOON_FIRE_ROUND_END_BURN, WUXING_ELEMENT_FIRE, 3, 11),
    WuxingRealmBoonDef(BOON_EARTH_DOUBLE_REFLECT, WUXING_ELEMENT_EARTH, 1, 12),
    WuxingRealmBoonDef(BOON_EARTH_CLUTCH_SHIELD, WUXING_ELEMENT_EARTH, 2, 13),
    WuxingRealmBoonDef(BOON_EARTH_SHIELD_STRIKE, WUXING_ELEMENT_EARTH, 3, 14),
)

_REALM_BOON_BY_ID: dict[int, WuxingRealmBoonDef] = {d.id: d for d in WUXING_REALM_BOONS}


@dataclass(slots=True)
class WuxingBoonRuntime:
    """单场战斗的五行幻境 V2 奇策与共鸣运行时状态（归属单场 TurnEngine 实例）。"""

    boon_mask: int = 0
    resonance_element: int = WUXING_ELEMENT_NONE
    proc_depth: int = 0
    free_mana_used_this_round: set[int] = field(default_factory=set)
    first_attack_used_this_round: set[int] = field(default_factory=set)
    pet_assist_used_this_round: set[int] = field(default_factory=set)
    heal_shield_empowered_actors: set[int] = field(default_factory=set)
    emergency_shield_triggered: set[int] = field(default_factory=set)
    # 玩家 -> (第几次主动进攻技能, 回合, 组号)；后两项认出「同一次出手」，群攻、多段命中只计一次
    offensive_casts_by_player: dict[int, tuple[int, int, int]] = field(default_factory=dict)
    fire_burn_stacks: dict[int, int] = field(default_factory=dict)
    vulnerable_until_round: dict[int, int] = field(default_factory=dict)
    armor_broken_until_round: dict[int, int] = field(default_factory=dict)


def find_realm_boon(boon_id: int) -> WuxingRealmBoonDef | None:
    """按 V2 五行奇策 ID 查找定义，不存在返回 None。"""
    return _REALM_BOON_BY_ID.get(int(boon_id))


def is_valid_realm_boon_id(boon_id: int) -> bool:
    """校验 ID 是否属于 15 枚合法 V2 五行奇策（601..643）。"""
    return int(boon_id) in _REALM_BOON_BY_ID


def is_valid_tower_or_boon_id(item_id: int) -> bool:
    """校验 ID 是否属于合法 V1 符印（101..503）或 V2 奇策（601..643）。"""
    return is_valid_tower_sigil_id(item_id) or is_valid_realm_boon_id(item_id)


def realm_boon_bit(boon_id: int) -> int:
    """返回 V2 奇策对应的位图掩码位，非法 ID 返回 0。"""
    defn = _REALM_BOON_BY_ID.get(int(boon_id))
    return (1 << defn.bit_index) if defn is not None else 0


def compute_realm_boon_mask(ids: Iterable[int]) -> int:
    """汇总奇策 ID 集合为 15 位奇策位图掩码。"""
    mask = 0
    for bid in ids:
        mask |= realm_boon_bit(bid)
    return mask


def compute_active_resonance_element(ids: Iterable[int]) -> int:
    """统计同系奇策数量：任意五行集齐 >= 3 枚即点亮对应共鸣（按 1..5 稳定取最小元素）。"""
    counts = [0] * 6
    for bid in ids:
        defn = _REALM_BOON_BY_ID.get(int(bid))
        if defn is not None and 1 <= defn.element <= 5:
            counts[defn.element] += 1
    for elem in range(1, 6):
        if counts[elem] >= WUXING_REALM_V2_RESONANCE_THRESHOLD:
            return elem
    return WUXING_ELEMENT_NONE


def dominant_boon_element(ids: Iterable[int]) -> int:
    """返回当前持有奇策最多且尚未满共鸣的五行（供第 4 关秘境休整「同源寻策」使用）。"""
    counts = [0] * 6
    for bid in ids:
        defn = _REALM_BOON_BY_ID.get(int(bid))
        if defn is not None and 1 <= defn.element <= 5:
            counts[defn.element] += 1
    best_elem = WUXING_ELEMENT_NONE
    best_count = 0
    for elem in range(1, 6):
        if counts[elem] > best_count and counts[elem] < WUXING_REALM_V2_RESONANCE_THRESHOLD:
            best_count = counts[elem]
            best_elem = elem
    if best_elem == WUXING_ELEMENT_NONE:
        for elem in range(1, 6):
            if counts[elem] > best_count:
                best_count = counts[elem]
                best_elem = elem
    return best_elem


def next_upgrade_boon_id(current_boon_id: int, owned: Sequence[int]) -> int:
    """淬炼升品：将一枚已持有的凡/灵品奇策升级为同五行更高一档未持有奇策（失败返回 0）。"""
    cur = _REALM_BOON_BY_ID.get(int(current_boon_id))
    if cur is None or cur.rarity >= 3:
        return 0
    owned_set = set(owned)
    for target_rarity in range(cur.rarity + 1, 4):
        for defn in WUXING_REALM_BOONS:
            if defn.element == cur.element and defn.rarity == target_rarity and defn.id not in owned_set:
                return defn.id
    return 0


def realm_node_default_kind(node_index: int) -> int:
    """返回五行幻境 V2 指定关卡的默认节点类型（第 2/4 关为待选分岔，第 5 关精英，第 6 关首领）。"""
    return {
        1: REALM_NODE_NORMAL,
        2: REALM_NODE_NEED_BRANCH,
        3: REALM_NODE_NORMAL,
        4: REALM_NODE_NEED_BRANCH,
        5: REALM_NODE_ELITE,
        6: REALM_NODE_BOSS,
    }.get(int(node_index), REALM_NODE_NORMAL)


def is_realm_combat_node_kind(node_kind: int) -> bool:
    """校验 V2 节点类型是否为允许进入战斗的战斗节点（普通/精英/首领）。"""
    return int(node_kind) in (REALM_NODE_NORMAL, REALM_NODE_ELITE, REALM_NODE_BOSS)


def realm_node_dungeon_id(node_index: int, node_kind: int) -> int:
    """将 V2 关卡号与节点类型映射至既有稳定首领试炼普通副本 ID。"""
    n = int(node_index)
    k = int(node_kind)
    if k == REALM_NODE_BOSS or n >= WUXING_REALM_V2_MAX_NODES:
        return 107
    if k == REALM_NODE_ELITE:
        return 103 if n <= 2 else 105
    if n == 1:
        return 101
    if n == 3:
        return 105
    return 103


def realm_monster_health_pct(node_index: int, node_kind: int) -> int:
    """计算五行幻境 V2 战斗节点的怪物气血倍率百分比。"""
    n = int(node_index) if 1 <= int(node_index) <= WUXING_REALM_V2_MAX_NODES else 1
    pct = 82 + (n - 1) * 10
    if int(node_kind) == REALM_NODE_ELITE:
        pct += 16
    if int(node_kind) == REALM_NODE_BOSS or n == WUXING_REALM_V2_MAX_NODES:
        pct += 16
    return pct


def realm_monster_attack_pct(node_index: int, node_kind: int) -> int:
    """计算五行幻境 V2 战斗节点的怪物攻击倍率百分比。"""
    n = int(node_index) if 1 <= int(node_index) <= WUXING_REALM_V2_MAX_NODES else 1
    pct = 82 + (n - 1) * 7
    if int(node_kind) == REALM_NODE_ELITE:
        pct += 10
    if int(node_kind) == REALM_NODE_BOSS or n == WUXING_REALM_V2_MAX_NODES:
        pct += 8
    return pct


def roll_realm_boon_offer(
    week_key: int,
    run_id: int,
    node_index: int,
    node_kind: int,
    reroll_count: int,
    owned: Sequence[int],
    preferred_element: int = WUXING_ELEMENT_NONE,
) -> list[int]:
    """确定性抽取 3 枚未持有的 V2 五行奇策（与 C++ `RollRealmBoonOffer` 逐位一致）。"""
    owned_set = set(owned)
    offers: list[int] = []
    seed_in = (
        ((week_key & 0xFFFFFFFF) << 32)
        ^ mix_seed_u64(run_id & U64_MAX)
        ^ ((node_index * 0x517CC1B727220A95) & U64_MAX)
        ^ ((node_kind * 0x94D049BB133111EB) & U64_MAX)
        ^ (((reroll_count + 1) * 0xBF58476D1CE4E5B9) & U64_MAX)
    ) & U64_MAX
    state = mix_seed_u64(seed_in)

    def _pick_from(candidates: list[int], max_add: int) -> None:
        nonlocal state
        added = 0
        while candidates and len(offers) < WUXING_TOWER_OFFER_COUNT and added < max_add:
            state = mix_seed_u64(state)
            idx = state % len(candidates)
            chosen = candidates.pop(idx)
            if chosen not in offers:
                offers.append(chosen)
                added += 1

    if 1 <= preferred_element <= 5:
        elem_pool = [d.id for d in WUXING_REALM_BOONS if d.element == preferred_element and d.id not in owned_set]
        _pick_from(elem_pool, 2)
    if node_kind == REALM_NODE_ELITE and len(offers) < WUXING_TOWER_OFFER_COUNT:
        high_pool = [d.id for d in WUXING_REALM_BOONS if d.rarity >= 2 and d.id not in owned_set]
        _pick_from(high_pool, 2)
    pool = [
        d.id
        for d in WUXING_REALM_BOONS
        if d.id not in owned_set and not (node_index <= 1 and node_kind == REALM_NODE_NORMAL and d.rarity >= 3)
    ]
    _pick_from(pool, WUXING_TOWER_OFFER_COUNT)
    if len(offers) < WUXING_TOWER_OFFER_COUNT:
        fallback = [d.id for d in WUXING_REALM_BOONS if d.id not in owned_set]
        _pick_from(fallback, WUXING_TOWER_OFFER_COUNT)
    return offers


def roll_realm_encounter_boon(week_key: int, run_id: int, owned: Sequence[int]) -> int:
    """第 2 关奇遇「道缘寻策」：确定性发放 1 枚未持有灵品奇策（无未持有灵品时回退任意未持有奇策）。"""
    owned_set = set(owned)
    pool = [d.id for d in WUXING_REALM_BOONS if d.rarity == 2 and d.id not in owned_set]
    if not pool:
        pool = [d.id for d in WUXING_REALM_BOONS if d.id not in owned_set]
    if not pool:
        return 0
    h = mix_seed_u64((((week_key & 0xFFFFFFFF) << 32) ^ mix_seed_u64(run_id & U64_MAX) ^ 0xA0761D6478BD642F) & U64_MAX)
    return pool[h % len(pool)]


# -- 万象残局坊 V1 引擎侧共享规则与白名单（与 C++ tactical_puzzle_rules.h 逐项同源）----------------

TACTICAL_PUZZLE_WORKSHOP_DUNGEON_ID = 314

TACTICAL_PUZZLE_MIN_ROUND_LIMIT = 1
TACTICAL_PUZZLE_MAX_ROUND_LIMIT = 6

TACTICAL_PUZZLE_MIN_CHAR_PRESET_ID = 101
TACTICAL_PUZZLE_MAX_CHAR_PRESET_ID = 103
TACTICAL_PUZZLE_MIN_PET_PRESET_ID = 201
TACTICAL_PUZZLE_MAX_PET_PRESET_ID = 203

TACTICAL_PUZZLE_MIN_MONSTER_ID = 311
TACTICAL_PUZZLE_MAX_MONSTER_ID = 316
TACTICAL_PUZZLE_MIN_ENEMIES = 1
TACTICAL_PUZZLE_MAX_ENEMIES = 3

TACTICAL_PUZZLE_MAX_FORMATION_ID = 5

TACTICAL_PUZZLE_PLAYER_MIN_HP_PCT = 15
TACTICAL_PUZZLE_PLAYER_MAX_HP_PCT = 100
TACTICAL_PUZZLE_PLAYER_MIN_MP_PCT = 20
TACTICAL_PUZZLE_PLAYER_MAX_MP_PCT = 100
TACTICAL_PUZZLE_PLAYER_MAX_SHIELD_PCT = 50
TACTICAL_PUZZLE_MAX_PLAYER_DEBUFF_KIND = 3

TACTICAL_PUZZLE_ENEMY_MIN_HP_PCT = 10
TACTICAL_PUZZLE_ENEMY_MAX_HP_PCT = 150
TACTICAL_PUZZLE_ENEMY_MAX_SHIELD_PCT = 60
TACTICAL_PUZZLE_MIN_SPEED_DELTA_PCT = -30
TACTICAL_PUZZLE_MAX_SPEED_DELTA_PCT = 30
TACTICAL_PUZZLE_MAX_ENEMY_BUFF_KIND = 4

TACTICAL_PUZZLE_SHIELD_BUFF_ID = 100400
TACTICAL_PUZZLE_DEBUFF_ATK_DOWN_BUFF_ID = 100031
TACTICAL_PUZZLE_DEBUFF_DEF_DOWN_BUFF_ID = 130051
TACTICAL_PUZZLE_DEBUFF_POISON_BUFF_ID = 100190
TACTICAL_PUZZLE_BUFF_DEF_UP_BUFF_ID = 100140
TACTICAL_PUZZLE_BUFF_SPD_UP_BUFF_ID = 100160
TACTICAL_PUZZLE_BUFF_DMG_UP_BUFF_ID = 100250
TACTICAL_PUZZLE_BUFF_REFLECT_BUFF_ID = 110070
TACTICAL_PUZZLE_POISON_MAX_HP_PCT = 8
TACTICAL_PUZZLE_MAX_LEYLINE_ELEMENT = 5

_PLAYER_DEBUFF_MAP = {
    1: TACTICAL_PUZZLE_DEBUFF_ATK_DOWN_BUFF_ID,
    2: TACTICAL_PUZZLE_DEBUFF_DEF_DOWN_BUFF_ID,
    3: TACTICAL_PUZZLE_DEBUFF_POISON_BUFF_ID,
}

_ENEMY_BUFF_MAP = {
    1: TACTICAL_PUZZLE_BUFF_DEF_UP_BUFF_ID,
    2: TACTICAL_PUZZLE_BUFF_SPD_UP_BUFF_ID,
    3: TACTICAL_PUZZLE_BUFF_DMG_UP_BUFF_ID,
    4: TACTICAL_PUZZLE_BUFF_REFLECT_BUFF_ID,
}


def tactical_puzzle_player_debuff_table_id(kind: int) -> int:
    """将残局玩家开局减益档位（1..3）映射为既有 Buff 表 ID。"""
    return _PLAYER_DEBUFF_MAP.get(int(kind), 0)


def tactical_puzzle_enemy_buff_table_id(kind: int) -> int:
    """将残局敌方开局增益档位（1..4）映射为既有 Buff 表 ID。"""
    return _ENEMY_BUFF_MAP.get(int(kind), 0)


def tactical_puzzle_scale_pct(base_value: int, pct: int) -> int:
    """按整数百分比缩放残局气血/法力/护盾基值，下限保底为 1。"""
    return max(1, (int(base_value) * int(pct)) // 100)


def tactical_puzzle_apply_speed_delta(base_speed: int, delta_pct: int) -> int:
    """按 [-30%, +30%] 调整残局敌方速度，下限保底为 1。"""
    clamped = max(TACTICAL_PUZZLE_MIN_SPEED_DELTA_PCT, min(TACTICAL_PUZZLE_MAX_SPEED_DELTA_PCT, int(delta_pct)))
    return max(1, (int(base_speed) * (100 + clamped)) // 100)


def is_valid_tactical_puzzle_spec(spec: Message | None) -> bool:
    """强校验残局题面规格，与 C++ IsValidTacticalPuzzleSpec 逐项同源。"""
    if spec is None:
        return False
    if not (TACTICAL_PUZZLE_MIN_ROUND_LIMIT <= int(spec.round_limit) <= TACTICAL_PUZZLE_MAX_ROUND_LIMIT):
        return False
    if not (TACTICAL_PUZZLE_MIN_CHAR_PRESET_ID <= int(spec.character_preset_id) <= TACTICAL_PUZZLE_MAX_CHAR_PRESET_ID):
        return False
    pet = int(spec.pet_preset_id)
    if pet != 0 and not (TACTICAL_PUZZLE_MIN_PET_PRESET_ID <= pet <= TACTICAL_PUZZLE_MAX_PET_PRESET_ID):
        return False
    if int(spec.formation_id) > TACTICAL_PUZZLE_MAX_FORMATION_ID:
        return False
    if not (TACTICAL_PUZZLE_PLAYER_MIN_HP_PCT <= int(spec.player_initial_hp_pct) <= TACTICAL_PUZZLE_PLAYER_MAX_HP_PCT):
        return False
    if not (TACTICAL_PUZZLE_PLAYER_MIN_MP_PCT <= int(spec.player_initial_mp_pct) <= TACTICAL_PUZZLE_PLAYER_MAX_MP_PCT):
        return False
    if int(spec.player_initial_shield_pct) > TACTICAL_PUZZLE_PLAYER_MAX_SHIELD_PCT:
        return False
    if int(spec.player_initial_debuff_kind) > TACTICAL_PUZZLE_MAX_PLAYER_DEBUFF_KIND:
        return False
    leyline = int(getattr(spec, "leyline_element", 0))
    if not (0 <= leyline <= TACTICAL_PUZZLE_MAX_LEYLINE_ELEMENT):
        return False
    enemies = list(spec.enemies)
    if not (TACTICAL_PUZZLE_MIN_ENEMIES <= len(enemies) <= TACTICAL_PUZZLE_MAX_ENEMIES):
        return False
    for enemy in enemies:
        if not (TACTICAL_PUZZLE_MIN_MONSTER_ID <= int(enemy.monster_table_id) <= TACTICAL_PUZZLE_MAX_MONSTER_ID):
            return False
        if not (TACTICAL_PUZZLE_ENEMY_MIN_HP_PCT <= int(enemy.initial_hp_pct) <= TACTICAL_PUZZLE_ENEMY_MAX_HP_PCT):
            return False
        if int(enemy.initial_shield_pct) > TACTICAL_PUZZLE_ENEMY_MAX_SHIELD_PCT:
            return False
        if not (TACTICAL_PUZZLE_MIN_SPEED_DELTA_PCT <= int(enemy.speed_delta_pct) <= TACTICAL_PUZZLE_MAX_SPEED_DELTA_PCT):
            return False
        if int(enemy.initial_buff_kind) > TACTICAL_PUZZLE_MAX_ENEMY_BUFF_KIND:
            return False
    return True


def _solver_carries_skill(solver: Message, skill_id: int) -> bool:
    """破局者本人或宝宝带没带这招。快照由场景按 RankedPreset 表填，追击等被动也在 skill_ranks 里。"""
    return skill_id in solver.skill_ranks or any(skill_id in pet.skill_ranks for pet in solver.pets)


def is_valid_tactical_puzzle_context(ctx: Message | None, solver: Message) -> bool:
    """校验残局开战上下文非空、含有效 puzzle_id/spec_revision、题面规格合法，且禁的招（0 = 不禁）破局者带着。"""
    return (
        ctx is not None
        and int(ctx.puzzle_id) != 0
        and int(ctx.spec_revision) != 0
        and ctx.HasField("spec")
        and is_valid_tactical_puzzle_spec(ctx.spec)
        and (ctx.spec.banned_skill_id == 0 or _solver_carries_skill(solver, ctx.spec.banned_skill_id))
    )


# -- 未成年人防沉迷战斗直连截止时刻（与 C++ battle_minor_play_deadline.h 逐项同源）------------------

MINOR_PLAY_CLOSE_LEAD_MS = 5000


def minor_direct_close_at_ms(play_deadline_ms: int) -> int:
    """未成年人战斗直连截止时刻 = 截止时刻 - 提前量（不足提前量时归 0）。"""
    deadline = int(play_deadline_ms)
    return deadline - MINOR_PLAY_CLOSE_LEAD_MS if deadline > MINOR_PLAY_CLOSE_LEAD_MS else 0


def minor_play_deadline_reached(play_deadline_ms: int, now_ms: int) -> bool:
    """判定未成年人直连服务是否已到点；0 表示成年人不限，永远不到点。"""
    deadline = int(play_deadline_ms)
    return deadline != 0 and int(now_ms) >= minor_direct_close_at_ms(deadline)


def minor_ticket_expire_at_ms(room_deadline_ms: int, play_deadline_ms: int) -> int:
    """票据截止时刻：成年人取房间截止时刻；未成年人按直连截止时刻封顶取较早者。"""
    deadline = int(play_deadline_ms)
    return int(room_deadline_ms) if deadline == 0 else min(int(room_deadline_ms), minor_direct_close_at_ms(deadline))
