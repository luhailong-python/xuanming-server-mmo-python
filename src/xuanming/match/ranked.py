"""论剑排位首发 V1 领域规则、预设目录与客户端服务逻辑。

对应规格 ``docs/design/ranked-play-season-ui-candidate.md`` 与 ``proto/match/match_service.proto``、
``proto/match/match_authority.proto``、``proto/team/team.proto``。
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import struct
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from functools import lru_cache

from google.protobuf.message import Message

from ..data.config_tables import ConfigTableError, ConfigTables
from ..data.ranked_presets import (
    ROLE_KIND_CHARACTER,
    ROLE_KIND_PET,
    config_fingerprint,
    offered_for_pvp_team_size,
)
from ..protocol import Protocol
from .errors import (
    ERR_MATCH_INTERNAL,
    ERR_MATCH_RANKED_PRESET_INVALID,
    ERR_MATCH_RANKED_RULE_VERSION_MISMATCH,
    ERR_MATCH_RANKED_SEASON_SETTLING,
    MatchBusinessError,
    set_tip,
)
from .model import MODE_PVP_TEAM, CallerIdentity
from .rating import DEFAULT_RATING_CENTI
from .rows import (
    MatchTx,
    RankedBattleRow,
    RankedFeaturedBuildRow,
    RankedPlayerPrefsRow,
    RankedPlayerSeasonRow,
    RankedRewardRow,
    RankedRivalryRow,
    RankedSeasonRow,
    RatingRow,
)

logger = logging.getLogger(__name__)

# -- 枚举常量（与 proto/match/match_service.proto 对齐）----------------------------------------------

RANKED_TIER_UNSPECIFIED = 0
RANKED_TIER_CHUSHI = 1
RANKED_TIER_QINGFENG = 2
RANKED_TIER_YUNZHANG = 3
RANKED_TIER_TIANSHU = 4
RANKED_TIER_WUSHUANG = 5

RANKED_SEASON_UNSPECIFIED = 0
RANKED_SEASON_ACTIVE = 1
RANKED_SEASON_SETTLING = 2
RANKED_SEASON_CLOSED = 3

# 换季做到哪一步，记在赛季行上；从 NEXT_SEASON_OPENED 起新赛季已经开着
ROLLOVER_NONE = 0
ROLLOVER_ADMISSION_STOPPED = 1
ROLLOVER_BATTLES_SETTLED = 2
ROLLOVER_RANK_STOPPED = 3
ROLLOVER_RANK_DRAINED = 4
ROLLOVER_BOARD_SEALED = 5
ROLLOVER_NEXT_SEASON_OPENED = 6
ROLLOVER_STANDINGS_KEYED = 7
ROLLOVER_HONORS_GRANTED = 8
ROLLOVER_DONE = 9

RANKED_REWARD_UNSPECIFIED = 0
RANKED_REWARD_AVATAR_PATTERN = 1
RANKED_REWARD_CARD_BACKGROUND = 2
RANKED_REWARD_TALISMAN = 3
RANKED_REWARD_TIER_BADGE = 4
RANKED_REWARD_TIER_TITLE = 5
RANKED_REWARD_CHAMPION_INSCRIPTION = 6
RANKED_REWARD_WIN_MILESTONE = 7

RANKED_MATCH_RATING_UNSPECIFIED = 0
RANKED_MATCH_RATING_PENDING = 1
RANKED_MATCH_RATING_CONFIRMED = 2
RANKED_MATCH_RATING_VOID = 3
RANKED_MATCH_RATING_ZERO_ROUND = 4

# 里程碑与荣誉位图（与 match_authority.proto 注释一致，纯布尔状态用 bit 存储）
MILESTONE_BIT_AVATAR = 1 << 0
MILESTONE_BIT_CARD = 1 << 1
MILESTONE_BIT_TALISMAN = 1 << 2
MILESTONE_BIT_WIN = 1 << 3

HONOR_BIT_TIER_BADGE = 1 << 0
HONOR_BIT_TIER_TITLE = 1 << 1
HONOR_BIT_CHAMPION = 1 << 2

DEFAULT_CHARACTER_PRESET_ID = 101
DEFAULT_PET_PRESET_ID = 201
DEFAULT_RULE_VERSION = 4
DEFAULT_BATTLE_CONFIG_ID = 5
DEFAULT_SEASON_DURATION_DAYS = 56
DAY_MS = 24 * 3_600_000

# 排位负/平局防挂机门槛（与 Go authority/ranked.go 对齐）
RANKED_MIN_ROUNDS_FOR_LOSS = 3
RANKED_MIN_MANUAL_ROUNDS_FOR_LOSS = 2


# -- 不可变配置与存储行模型 ---------------------------------------------------------------------------


@lru_cache(maxsize=1)
def _default_config_tables() -> ConfigTables | None:
    """按需懒加载仓库内置配置表快照；加载异常时返回 None 交由调用方回退内置默认值。"""
    try:
        return ConfigTables()
    except ConfigTableError:
        logger.warning("Failed to load default ConfigTables for ranked rules; falling back to embedded defaults",
                       exc_info=True)
        return None


def dungeon_boss_trial_kind(battle_config_id: int) -> int:
    """读取 Dungeon 表的 boss_trial_kind，找不到配置表或行时返回 0。"""
    tables = _default_config_tables()
    if tables is None or "Dungeon" not in tables.tables:
        return 0
    row = tables["Dungeon"].get(int(battle_config_id))
    return int(getattr(row, "boss_trial_kind", 0)) if row is not None else 0


@dataclass(frozen=True, slots=True)
class RankedPresetSpec:
    """单套官方排位预设规格（与 RankedPreset.xlsx / rankedpreset.json 逐项对齐）。"""

    preset_id: int
    role_kind: int
    code: str
    pet_table_id: int
    weights: tuple[int, int, int, int]  # [体质, 灵力, 力量, 敏捷]
    skill_ids: tuple[int, ...]
    pet_entry_ids: tuple[int, ...] = ()
    pet_entry_points: tuple[int, ...] = ()
    sort: int = 0
    min_pvp_team_size: int = 0  # 对人局每侧至少几人才提供；0/1 = 不限，打怪不受限

    @classmethod
    def from_row(cls, row: Message) -> RankedPresetSpec:
        """从 ``RankedPreset`` 配置表行构造不可变预设规格。"""
        return cls(
            preset_id=int(row.id),
            role_kind=int(row.role_kind),
            code=str(row.code),
            pet_table_id=int(row.pet_table_id),
            weights=(int(row.weight_con), int(row.weight_spi), int(row.weight_str), int(row.weight_agi)),
            skill_ids=tuple(int(x) for x in row.skill_ids),
            pet_entry_ids=tuple(int(x) for x in row.pet_entry_ids),
            pet_entry_points=tuple(int(x) for x in row.pet_entry_points),
            sort=int(row.sort),
            min_pvp_team_size=int(getattr(row, "min_pvp_team_size", 0)),
        )

    @classmethod
    def load_from_config_tables(cls, tables: ConfigTables | None = None) -> tuple[RankedPresetSpec, ...]:
        """从 ``ConfigTables`` 的 ``RankedPreset`` 表加载预设列表；缺失或空表时回退内置默认预设。"""
        snapshot = _default_config_tables() if tables is None else tables
        if snapshot is None or "RankedPreset" not in snapshot.tables:
            return OFFICIAL_RANKED_PRESETS
        rows = snapshot["RankedPreset"].rows()
        if not rows:
            return OFFICIAL_RANKED_PRESETS
        ordered = sorted(rows, key=lambda r: (int(r.role_kind), int(r.sort), int(r.id)))
        return tuple(cls.from_row(row) for row in ordered)


@dataclass(frozen=True, slots=True)
class RankedRuleConfig:
    """排位全局规则参数（与 RankedRule.xlsx / rankedrule.json 逐项对齐）。"""

    rule_version: int = DEFAULT_RULE_VERSION
    battle_config_id: int = DEFAULT_BATTLE_CONFIG_ID
    reference_class_id: int = 1
    competitive_level: int = 30
    default_character_preset_id: int = DEFAULT_CHARACTER_PRESET_ID
    default_pet_preset_id: int = DEFAULT_PET_PRESET_ID
    season_duration_days: int = DEFAULT_SEASON_DURATION_DAYS
    wait_prompt_seconds: int = 120
    spread_tier1_seconds: int = 30
    spread_tier1_points: int = 100
    spread_tier2_seconds: int = 90
    spread_tier2_points: int = 200
    spread_tier3_points: int = 300
    milestone_avatar_matches: int = 4
    milestone_card_matches: int = 8
    milestone_talisman_matches: int = 12
    milestone_win_matches: int = 6
    tier_qingfeng_centi: int = 152_000
    tier_yunzhang_centi: int = 160_000
    tier_tianshu_centi: int = 172_000
    tier_wushuang_centi: int = 185_000
    skill_ban_slots_per_team: int = 3
    skill_ban_min_rating_centi: int = 160_000

    @classmethod
    def from_row(cls, row: Message) -> RankedRuleConfig:
        """从 ``RankedRule`` 配置表行构造全局规则参数；零值字段回退默认值。"""
        defaults = cls()
        return cls(
            rule_version=int(row.rule_version) or defaults.rule_version,
            battle_config_id=int(row.battle_config_id) or defaults.battle_config_id,
            reference_class_id=int(row.reference_class_id) or defaults.reference_class_id,
            competitive_level=int(row.competitive_level) or defaults.competitive_level,
            default_character_preset_id=(
                int(row.default_character_preset_id) or defaults.default_character_preset_id
            ),
            default_pet_preset_id=int(row.default_pet_preset_id) or defaults.default_pet_preset_id,
            season_duration_days=int(row.season_duration_days) or defaults.season_duration_days,
            wait_prompt_seconds=int(row.wait_prompt_seconds) or defaults.wait_prompt_seconds,
            spread_tier1_seconds=int(row.spread_tier1_seconds) or defaults.spread_tier1_seconds,
            spread_tier1_points=int(row.spread_tier1_points) or defaults.spread_tier1_points,
            spread_tier2_seconds=int(row.spread_tier2_seconds) or defaults.spread_tier2_seconds,
            spread_tier2_points=int(row.spread_tier2_points) or defaults.spread_tier2_points,
            spread_tier3_points=int(row.spread_tier3_points) or defaults.spread_tier3_points,
            milestone_avatar_matches=int(row.milestone_avatar_matches) or defaults.milestone_avatar_matches,
            milestone_card_matches=int(row.milestone_card_matches) or defaults.milestone_card_matches,
            milestone_talisman_matches=int(row.milestone_talisman_matches) or defaults.milestone_talisman_matches,
            milestone_win_matches=int(getattr(row, "milestone_win_matches", 0)) or defaults.milestone_win_matches,
            tier_qingfeng_centi=int(row.tier_qingfeng_centi) or defaults.tier_qingfeng_centi,
            tier_yunzhang_centi=int(row.tier_yunzhang_centi) or defaults.tier_yunzhang_centi,
            tier_tianshu_centi=int(row.tier_tianshu_centi) or defaults.tier_tianshu_centi,
            tier_wushuang_centi=int(row.tier_wushuang_centi) or defaults.tier_wushuang_centi,
            skill_ban_slots_per_team=int(getattr(row, "skill_ban_slots_per_team", defaults.skill_ban_slots_per_team)),
            skill_ban_min_rating_centi=(
                int(getattr(row, "skill_ban_min_rating_centi", 0)) or defaults.skill_ban_min_rating_centi
            ),
        )

    @classmethod
    def from_config_tables(cls, tables: ConfigTables | None = None, *, rule_id: int = 1) -> RankedRuleConfig:
        """从 ``ConfigTables`` 的 ``RankedRule`` 表加载指定行；缺失时回退内置默认值。"""
        snapshot = _default_config_tables() if tables is None else tables
        if snapshot is None or "RankedRule" not in snapshot.tables:
            return cls()
        row = snapshot["RankedRule"].get(rule_id)
        if row is None:
            return cls()
        return cls.from_row(row)


def load_ranked_presets(tables: ConfigTables | None = None) -> tuple[RankedPresetSpec, ...]:
    """从配置表加载论剑排位预设目录，缺失时回退内置 ``OFFICIAL_RANKED_PRESETS``。"""
    return RankedPresetSpec.load_from_config_tables(tables)


OFFICIAL_RANKED_PRESETS: tuple[RankedPresetSpec, ...] = (
    RankedPresetSpec(
        preset_id=101,
        role_kind=ROLE_KIND_CHARACTER,
        code="pozhen",
        pet_table_id=0,
        weights=(1, 0, 3, 1),
        skill_ids=(10002, 10039, 10025, 10035),
        sort=1,
    ),
    RankedPresetSpec(
        preset_id=102,
        role_kind=ROLE_KIND_CHARACTER,
        code="kongchang",
        pet_table_id=0,
        weights=(2, 1, 0, 2),
        skill_ids=(10006, 10023, 10034, 10030),
        sort=2,
    ),
    RankedPresetSpec(
        preset_id=103,
        role_kind=ROLE_KIND_CHARACTER,
        code="shouxin",
        pet_table_id=0,
        weights=(2, 2, 0, 1),
        skill_ids=(10010, 10033, 10040, 10034),
        sort=3,
        min_pvp_team_size=3,
    ),
    RankedPresetSpec(
        preset_id=201,
        role_kind=ROLE_KIND_PET,
        code="pojia",
        pet_table_id=18,
        weights=(1, 0, 3, 1),
        skill_ids=(10002, 10018, 10016, 13005),
        pet_entry_ids=(501,),
        pet_entry_points=(20,),
        sort=1,
    ),
    RankedPresetSpec(
        preset_id=202,
        role_kind=ROLE_KIND_PET,
        code="lingzhou",
        pet_table_id=6,
        weights=(1, 2, 0, 2),
        skill_ids=(10006, 10019, 10034, 13006),
        pet_entry_ids=(502, 531),
        pet_entry_points=(10, 10),
        sort=2,
    ),
    RankedPresetSpec(
        preset_id=203,
        role_kind=ROLE_KIND_PET,
        code="huzhu",
        pet_table_id=12,
        weights=(1, 2, 0, 2),
        skill_ids=(10006, 13006, 10010, 11005),
        pet_entry_ids=(502,),
        pet_entry_points=(20,),
        sort=3,
        min_pvp_team_size=3,
    ),
)


def featured_build_key_hash(build_key: str) -> tuple[int, int]:
    """计算 build_key 的 SHA-256 前 128 位大端拆分为 (build_key_high, build_key_low)（对齐 Go featuredBuildKeyHash）。"""
    digest = hashlib.sha256(build_key.encode("utf-8")).digest()
    return struct.unpack(">QQ", digest[:16])


def is_rivalry_revenge_target(rec: RankedRivalryRow | None) -> bool:
    """判定宿敌是否处于可复仇态（上次负于对手，或本季总败场 > 胜场）。"""
    if rec is None or (rec.wins + rec.losses) == 0:
        return False
    return rec.last_outcome == 2 or rec.losses > rec.wins


def next_rivalry_row(
    season_id: int,
    player_id: int,
    opponent_id: int,
    opponent_name: str,
    prior: RankedRivalryRow | None,
    *,
    is_draw: bool,
    player_won: bool,
    battle_id: int,
    stamp: int,
) -> RankedRivalryRow:
    """纯函数推进单条宿敌交手账本行。"""
    wins = prior.wins if prior else 0
    losses = prior.losses if prior else 0
    draws = prior.draws if prior else 0
    name = opponent_name or (prior.opponent_name if prior else "")
    if is_draw:
        draws += 1
        last_outcome = 3
    elif player_won:
        wins += 1
        last_outcome = 1
    else:
        losses += 1
        last_outcome = 2
    return RankedRivalryRow(
        season_id=season_id,
        player_id=player_id,
        opponent_id=opponent_id,
        opponent_name=name,
        wins=wins,
        losses=losses,
        draws=draws,
        last_outcome=last_outcome,
        last_battle_id=battle_id,
        updated_ms=stamp,
        decided_battles=wins + losses,
    )


def canonical_build_key(seal_id: int, pet_table_id: int, skill_ids: list[int] | tuple[int, ...]) -> tuple[str, str, list[int]]:
    """归一化构筑签名键：`seal_id:pet_table_id:s1,s2,s3,s4`（升序去重最多 4 招）。"""
    norm = sorted({int(sid) for sid in skill_ids if int(sid) > 0})[:4]
    if seal_id == 0 and pet_table_id == 0 and not norm:
        return "", "", []
    csv = ",".join(str(sid) for sid in norm)
    return f"{int(seal_id)}:{int(pet_table_id)}:{csv}", csv, norm


def parse_core_skill_ids(csv: str) -> list[int]:
    if not csv.strip():
        return []
    out: list[int] = []
    for token in csv.split(","):
        t = token.strip()
        if t.isdigit() and int(t) > 0:
            out.append(int(t))
    return out


# -- 纯规则函数 ---------------------------------------------------------------------------------------


def tier_for_rating(rating_centi: int, *, qualified: bool = True, rule: RankedRuleConfig | None = None) -> int:
    """按服务端原精度计算论剑五段位；未亮段返回 ``RANKED_TIER_UNSPECIFIED``。"""
    if not qualified:
        return RANKED_TIER_UNSPECIFIED
    cfg = rule or RankedRuleConfig()
    if rating_centi >= cfg.tier_wushuang_centi:
        return RANKED_TIER_WUSHUANG
    if rating_centi >= cfg.tier_tianshu_centi:
        return RANKED_TIER_TIANSHU
    if rating_centi >= cfg.tier_yunzhang_centi:
        return RANKED_TIER_YUNZHANG
    if rating_centi >= cfg.tier_qingfeng_centi:
        return RANKED_TIER_QINGFENG
    return RANKED_TIER_CHUSHI


def ranked_spread_points(wait_seconds: int, rule: RankedRuleConfig | None = None) -> int:
    """排位硬上限分差窗口（<30s: 100 / 30..<90s: 200 / >=90s: 300，永不退化为 +Inf）。"""
    cfg = rule or RankedRuleConfig()
    if wait_seconds < cfg.spread_tier1_seconds:
        return cfg.spread_tier1_points
    if wait_seconds < cfg.spread_tier2_seconds:
        return cfg.spread_tier2_points
    return cfg.spread_tier3_points


def milestone_specs(season_key: str, rule: RankedRuleConfig | None = None) -> tuple[tuple[int, int, int, str], ...]:
    """返回本季里程碑奖励定义：``(threshold, bit_mask, reward_kind, item_code)``。"""
    cfg = rule or RankedRuleConfig()
    return (
        (cfg.milestone_avatar_matches, MILESTONE_BIT_AVATAR, RANKED_REWARD_AVATAR_PATTERN, f"{season_key}_avatar_pattern"),
        (cfg.milestone_card_matches, MILESTONE_BIT_CARD, RANKED_REWARD_CARD_BACKGROUND, f"{season_key}_card_bg"),
        (cfg.milestone_talisman_matches, MILESTONE_BIT_TALISMAN, RANKED_REWARD_TALISMAN, f"{season_key}_qingyun_talisman"),
    )


def win_milestone_spec(season_key: str, rule: RankedRuleConfig | None = None) -> tuple[int, int, int, str] | None:
    """返回本季胜场锋芒称号里程碑定义（V2：默认 6 胜）。"""
    cfg = rule or RankedRuleConfig()
    target = int(cfg.milestone_win_matches)
    if target <= 0:
        return None
    return (target, MILESTONE_BIT_WIN, RANKED_REWARD_WIN_MILESTONE, f"{season_key}_win_milestone_{target}")


def ranked_honor_tier_code(tier: int) -> tuple[str, bool]:
    """返回赛季封榜起发永久段位徽章与赛季称号的段位码（V2：云章起发）。"""
    if tier == RANKED_TIER_YUNZHANG:
        return "yunzhang", True
    if tier == RANKED_TIER_TIANSHU:
        return "tianshu", True
    if tier == RANKED_TIER_WUSHUANG:
        return "wushuang", True
    return "", False


def evaluate_ranked_participation(fact, settlement, total_rounds: int, player_won: bool) -> bool:
    """按 Go authority/ranked.go evaluateRankedParticipation 裁定单局排位是否达成有效参赛。"""
    if total_rounds <= 0:
        return False
    if settlement is not None and bool(getattr(settlement, "fled", False)):
        return False
    no_action_opportunity = False
    if fact is not None:
        no_action_opportunity = bool(fact.entered_room and fact.no_action_opportunity)
        base_participated = bool(
            fact.manual_action_accepted
            or no_action_opportunity
            or (fact.entered_room and fact.explicit_auto_enabled)
        )
    else:
        base_participated = bool(settlement is not None and getattr(settlement, "participated", False))
    if not base_participated:
        return False
    if player_won or no_action_opportunity:
        return True
    if settlement is None:
        return False
    return (
        total_rounds >= RANKED_MIN_ROUNDS_FOR_LOSS
        and int(getattr(settlement, "manual_action_rounds", 0)) >= RANKED_MIN_MANUAL_ROUNDS_FOR_LOSS
        and bool(getattr(settlement, "effective_combat_contribution", False))
    )


# -- 赛季 -----------------------------------------------------------------------------------------------


def open_season(season_id: int, start_ms: int, rule: RankedRuleConfig, stamp: int) -> RankedSeasonRow:
    return RankedSeasonRow(
        season_id=season_id,
        season_key=f"s{season_id}",
        rank_generation=season_id,
        source_epoch=season_id,
        rule_version=rule.rule_version,
        state=RANKED_SEASON_ACTIVE,
        start_ms=start_ms,
        end_ms=start_ms + rule.season_duration_days * DAY_MS,
        updated_ms=stamp,
    )


async def newest_season(tx: MatchTx, *, lock: bool = False) -> RankedSeasonRow | None:
    rows = await tx.select(RankedSeasonRow, order=("-season_id",), limit=1, lock=lock)
    return rows[0] if rows else None


async def ensure_current_season(tx: MatchTx, rule: RankedRuleConfig) -> RankedSeasonRow:
    """当前赛季就是编号最大的那一季；一季都没有时建第一季。"""
    season = await newest_season(tx)
    if season is not None:
        return season
    stamp = await tx.now_ms()
    return await tx.lock_row(open_season(1, stamp, rule, stamp))


def admission_open(season: RankedSeasonRow, stamp: int) -> bool:
    return season.state == RANKED_SEASON_ACTIVE and (season.end_ms == 0 or stamp < season.end_ms)


async def require_admission_open(tx: MatchTx, rule: RankedRuleConfig) -> RankedSeasonRow:
    """赛季还在接纳新的报名、成局与预设保存；到期或结算中抛「赛季结算中」。"""
    season = await ensure_current_season(tx, rule)
    if not admission_open(season, await tx.now_ms()):
        raise MatchBusinessError(ERR_MATCH_RANKED_SEASON_SETTLING)
    return season


# -- 公平局对局上下文 ---------------------------------------------------------------------------------


def fair_ranked_context(
    protocol: Protocol,
    presets_by_player: dict[int, tuple[int, int]],
    *,
    team_size: int,
    skill_clone_rule: int = 0,
    tables: ConfigTables | None = None,
) -> Message:
    """公平局的对局上下文：不计分，冻结本地规则版本、配表指纹和每个人的 (人物, 宝宝) 预设。

    场景拿版本和指纹确认两边配表一致，再按成员预设组快照；三样少一样，场景都会拒绝备战。
    """
    snapshot = _default_config_tables() if tables is None else tables
    context = protocol.message(
        "RankedMatchContext",
        season_id=0,
        rule_version=RankedRuleConfig.from_config_tables(snapshot).rule_version,
        team_size=team_size,
        config_fingerprint=config_fingerprint(snapshot),
        use_free_preset=True,
        skill_clone_rule=skill_clone_rule,
    )
    for player_id, (character_preset_id, pet_preset_id) in presets_by_player.items():
        member = context.members.add(player_id=player_id)
        member.presets.character_preset_id = character_preset_id
        member.presets.pet_preset_id = pet_preset_id
    return context


def skill_clone_ranked_context(
    protocol: Protocol,
    player_ids,
    *,
    team_size: int,
    skill_clone_rule: int,
    tables: ConfigTables | None = None,
) -> Message:
    """技能克隆局：全员同一套默认人物、不带宝宝，只比投票选出来的技能。"""
    character_preset_id = RankedRuleConfig.from_config_tables(tables).default_character_preset_id
    return fair_ranked_context(
        protocol, {player_id: (character_preset_id, 0) for player_id in sorted(player_ids)},
        team_size=team_size, skill_clone_rule=skill_clone_rule, tables=tables,
    )


# -- 论剑排位业务服务 ---------------------------------------------------------------------------------


FEATURED_BUILDS_CACHE_TTL_SEC = 5.0


class RankedFeaturedCache:
    """全服「问道名局」Top 热门流派单副本短时缓存（5 秒 TTL，按 season_id 自动失效，对齐 Go rankedFeaturedCache）。"""

    def __init__(self, *, ttl_sec: float = FEATURED_BUILDS_CACHE_TTL_SEC, clock: Callable[[], float] | None = None) -> None:
        self._ttl_sec = max(0.0, float(ttl_sec))
        self._clock = clock or time.monotonic
        self._season_id: int = 0
        self._limit: int = 0
        self._fetched_at: float = 0.0
        self._filled: bool = False
        self._items: list[RankedFeaturedBuildRow] = []
        self._loading = asyncio.Lock()

    async def load(
        self, season_id: int, limit: int, fetch: Callable[[], Awaitable[list[RankedFeaturedBuildRow]]]
    ) -> list[RankedFeaturedBuildRow]:
        """缓存过期时同一时刻只查一次库，其余的人等它的结果。"""
        if (items := self.get(season_id, limit)) is None:
            async with self._loading:
                if (items := self.get(season_id, limit)) is None:
                    items = await fetch()
                    self.put(season_id, limit, items)
        return items

    def get(self, season_id: int, limit: int) -> list[RankedFeaturedBuildRow] | None:
        if (
            self._ttl_sec <= 0
            or not self._filled
            or self._season_id != season_id
            or self._limit < limit
            or (self._clock() - self._fetched_at) >= self._ttl_sec
        ):
            return None
        return list(self._items[:limit])

    def put(self, season_id: int, limit: int, items: list[RankedFeaturedBuildRow]) -> None:
        if self._ttl_sec <= 0:
            return
        self._season_id = season_id
        self._limit = limit
        self._fetched_at = self._clock()
        self._filled = True
        self._items = list(items)

    def invalidate(self) -> None:
        self._filled = False
        self._items = []


class RankedManager:
    """承载论剑排位 V1 客户端 RPC 与组队预设确认校验。"""

    def __init__(
        self,
        protocol: Protocol,
        store,
        *,
        rule: RankedRuleConfig | None = None,
        presets: tuple[RankedPresetSpec, ...] | None = None,
        tables: ConfigTables | None = None,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self.tables = tables
        self.rule = rule if rule is not None else RankedRuleConfig.from_config_tables(tables)
        loaded_presets = (
            tuple(presets) if presets is not None else RankedPresetSpec.load_from_config_tables(tables)
        )
        self.presets = loaded_presets
        self._char_preset_ids = frozenset(p.preset_id for p in self.presets if p.role_kind == ROLE_KIND_CHARACTER)
        self._pet_preset_ids = frozenset(p.preset_id for p in self.presets if p.role_kind == ROLE_KIND_PET)
        self._presets_by_id = {p.preset_id: p for p in self.presets}
        for preset_id in (self.rule.default_character_preset_id, self.rule.default_pet_preset_id):
            preset = self._presets_by_id.get(preset_id)
            if preset is not None and not offered_for_pvp_team_size(preset, 1):
                # 默认预设是预设偏好与各入口兜底的值，1V1 也得能用。
                raise ConfigTableError(f"ranked default preset {preset_id} is not offered in 1V1")
        self._clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self.featured_cache = RankedFeaturedCache()

    def invalidate_featured_cache(self) -> None:
        """换季或热门构筑更新后主动清空单副本「问道名局」缓存。"""
        self.featured_cache.invalidate()

    def is_valid_preset_pair(self, char_preset_id: int, pet_preset_id: int) -> bool:
        return int(char_preset_id) in self._char_preset_ids and int(pet_preset_id) in self._pet_preset_ids

    def is_available_for_pvp_team_size(self, preset_id: int, pvp_team_size: int) -> bool:
        """预设能否用在每侧 ``pvp_team_size`` 人的对人局；0 表示打怪，不受限。"""
        preset = self._presets_by_id.get(int(preset_id))
        return preset is not None and offered_for_pvp_team_size(preset, pvp_team_size)

    def is_valid_duel_preset_pair(self, char_preset_id: int, pet_preset_id: int) -> bool:
        """切磋坊每侧 1 人：组合有效，且两个预设都在 1V1 提供（支援预设守心、护主不提供）。"""
        return self.is_valid_preset_pair(char_preset_id, pet_preset_id) and all(
            self.is_available_for_pvp_team_size(preset_id, 1) for preset_id in (char_preset_id, pet_preset_id)
        )

    def preset_carries_skill(self, preset_id: int, skill_id: int) -> bool:
        """人物或宝宝预设是否带着某个技能；预设不存在为假。"""
        preset = self._presets_by_id.get(int(preset_id))
        return preset is not None and int(skill_id) in preset.skill_ids

    def with_default_presets(self, char_preset_id: int, pet_preset_id: int) -> tuple[int, int]:
        """没选的预设换成规则表里的默认值。"""
        return (
            int(char_preset_id) or self.rule.default_character_preset_id,
            int(pet_preset_id) or self.rule.default_pet_preset_id,
        )

    def custom_duel_ranked_context(self, invitation: Message, responder_presets: tuple[int, int]) -> bytes:
        """应战成局时冻结公平切磋的对局上下文；不是公平切磋返回空串，预设用不了 1V1 就整单拒绝。"""
        rules = self.protocol.parse("CustomDuelRules", bytes(invitation.custom_rules_payload))
        if not rules.use_free_preset:
            return b""
        challenger_id, responder_id = int(invitation.challenger_player_id), int(invitation.target_player_id)
        if rules.skill_clone_rule:
            context = skill_clone_ranked_context(
                self.protocol, (challenger_id, responder_id), team_size=1,
                skill_clone_rule=rules.skill_clone_rule, tables=self.tables,
            )
        else:
            presets = {
                challenger_id: self.with_default_presets(
                    rules.challenger_character_preset_id, rules.challenger_pet_preset_id
                ),
                responder_id: self.with_default_presets(*responder_presets),
            }
            if not all(self.is_valid_duel_preset_pair(*pair) for pair in presets.values()):
                raise MatchBusinessError(ERR_MATCH_RANKED_PRESET_INVALID)
            context = fair_ranked_context(self.protocol, presets, team_size=1, tables=self.tables)
        return context.SerializeToString(deterministic=True)

    async def ensure_current_season(self) -> RankedSeasonRow:
        return await self.store.run_row_tx(lambda tx: ensure_current_season(tx, self.rule))

    def _season_info_proto(self, season: RankedSeasonRow) -> Message:
        from .play_modes import open_team_sizes  # 它用着本模块的默认配表，放到文件头会循环导入

        return self.protocol.message(
            "match.RankedSeasonInfo",
            season_id=season.season_id,
            season_key=season.season_key,
            rank_generation=season.rank_generation,
            rule_version=season.rule_version,
            state=season.state,
            start_ms=season.start_ms,
            end_ms=season.end_ms,
            battle_config_id=self.rule.battle_config_id,
            wait_prompt_seconds=self.rule.wait_prompt_seconds,
            spread_tier1_seconds=self.rule.spread_tier1_seconds,
            spread_tier1_points=self.rule.spread_tier1_points,
            spread_tier2_seconds=self.rule.spread_tier2_seconds,
            spread_tier2_points=self.rule.spread_tier2_points,
            spread_tier3_points=self.rule.spread_tier3_points,
            champion_player_id=season.champion_player_id,
            champion_name=season.champion_name,
            champion_rating_centi=season.champion_rating_centi,
            rank_board_sealed=season.state == RANKED_SEASON_CLOSED or season.rollover_stage >= ROLLOVER_BOARD_SEALED,
            allowed_team_sizes=open_team_sizes(MODE_PVP_TEAM, self.rule.battle_config_id) or (1, 3),
            uses_own_progression=True,
            primary_team_sizes=[1, 3, 5],
            special_team_sizes=[2, 4],
            tier_qingfeng_centi=self.rule.tier_qingfeng_centi,
            tier_yunzhang_centi=self.rule.tier_yunzhang_centi,
            tier_tianshu_centi=self.rule.tier_tianshu_centi,
            tier_wushuang_centi=self.rule.tier_wushuang_centi,
            milestone_win_matches=self.rule.milestone_win_matches,
        )

    def _player_season_proto(self, season_key: str, row: RankedPlayerSeasonRow) -> Message:
        tier = tier_for_rating(row.rating_centi, qualified=row.qualified, rule=self.rule)
        return self.protocol.message(
            "match.RankedPlayerSeasonSummary",
            season_id=row.season_id,
            season_key=season_key,
            qualified=row.qualified,
            rating_centi=row.rating_centi,
            current_tier=tier,
            peak_rating_centi=row.peak_rating_centi,
            peak_tier=row.peak_tier or tier_for_rating(row.peak_rating_centi, qualified=row.qualified, rule=self.rule),
            valid_matches=row.valid_matches,
            wins=row.wins,
            losses=row.losses,
            draws=row.draws,
            qualified_at_ms=row.qualified_at_ms,
            milestone_bits=row.milestone_bits,
            final_rank=row.final_rank,
            champion_awarded=bool(row.honor_bits & HONOR_BIT_CHAMPION),
            current_win_streak=row.current_win_streak,
            best_win_streak=row.best_win_streak,
        )

    def _fill_presets(self, repeated_field) -> None:
        for spec in self.presets:
            repeated_field.add(
                preset_id=spec.preset_id,
                role_kind=spec.role_kind,
                code=spec.code,
                pet_table_id=spec.pet_table_id,
                weights=list(spec.weights),
                skill_ids=list(spec.skill_ids),
                pet_entry_ids=list(spec.pet_entry_ids),
                pet_entry_points=list(spec.pet_entry_points),
                sort=spec.sort,
            )

    async def _prefs_of(self, tx: MatchTx, player_id: int) -> RankedPlayerPrefsRow:
        return await tx.get(RankedPlayerPrefsRow, player_id) or RankedPlayerPrefsRow(
            player_id=player_id,
            character_preset_id=self.rule.default_character_preset_id,
            pet_preset_id=self.rule.default_pet_preset_id,
            rule_version=self.rule.rule_version,
        )

    @staticmethod
    async def _rewards_of(tx: MatchTx, player_id: int) -> list[RankedRewardRow]:
        return await tx.select(RankedRewardRow, order=("season_id", "reward_kind", "tier_value"), player_id=player_id)

    def _effective_cosmetic(self, prefs: RankedPlayerPrefsRow, owned: list[RankedRewardRow]) -> Message:
        """实际生效的佩戴：没选法宝又没隐藏时，用最近一季得的那件。"""
        loadout = self.protocol.parse("match.RankedCosmeticLoadout", prefs.cosmetic_loadout)
        if loadout.hide_talisman:
            loadout.equipped_talisman_code = ""
        elif not loadout.equipped_talisman_code:
            talismans = [reward.item_code for reward in owned if reward.reward_kind == RANKED_REWARD_TALISMAN]
            loadout.equipped_talisman_code = talismans[-1] if talismans else ""
        return loadout

    # -- MatchService 客户端 RPC 实现 -----------------------------------------------------------------

    async def get_ranked_profile(self, caller: CallerIdentity, request: Message) -> Message:
        player_id = caller.player_id

        async def work(tx: MatchTx) -> tuple:
            season = await ensure_current_season(tx, self.rule)
            rating = await tx.get(RatingRow, player_id, MODE_PVP_TEAM)
            progress = await tx.get(RankedPlayerSeasonRow, season.season_id, player_id) or RankedPlayerSeasonRow(
                season_id=season.season_id, player_id=player_id,
                rating_centi=rating.rating_centi if rating else DEFAULT_RATING_CENTI,
            )
            past = history = ()
            if request.include_history:
                past = await tx.select(RankedSeasonRow, order=("-season_id",), season_id__lt=season.season_id)
                history = await tx.select(
                    RankedPlayerSeasonRow, order=("-season_id",), player_id=player_id, season_id__lt=season.season_id
                )
            rivals = await tx.select(
                RankedRivalryRow, order=("-decided_battles", "-updated_ms"), limit=8,
                season_id=season.season_id, player_id=player_id,
            )
            return (
                await tx.now_ms(), season, progress, await self._prefs_of(tx, player_id),
                await self._rewards_of(tx, player_id), past, history, rivals,
            )

        try:
            now_ms, season, progress, prefs, owned, past, history, rivals = await self.store.run_row_tx(work)
            featured = await self.featured_cache.load(
                season.season_id, 5,
                lambda: self.store.run_row_tx(
                    lambda tx: tx.select(
                        RankedFeaturedBuildRow, order=("-high_tier_wins", "-wins", "-featured_rating_centi"), limit=5,
                        season_id=season.season_id, wins__gt=0,
                    )
                ),
            )
        except Exception:
            logger.error("ranked GetRankedProfile failed player=%d", player_id, exc_info=True)
            return set_tip(self.protocol.message("match.GetRankedProfileResponse"), ERR_MATCH_INTERNAL)

        resp = self.protocol.message("match.GetRankedProfileResponse", server_time_ms=now_ms)
        resp.current_season.CopyFrom(self._season_info_proto(season))
        resp.current_progress.CopyFrom(self._player_season_proto(season.season_key, progress))
        character_preset_id, pet_preset_id = self.with_default_presets(prefs.character_preset_id, prefs.pet_preset_id)
        resp.selected_presets.character_preset_id = character_preset_id
        resp.selected_presets.pet_preset_id = pet_preset_id
        resp.cosmetic_loadout.CopyFrom(self._effective_cosmetic(prefs, owned))
        self._fill_presets(resp.presets)
        for reward in owned:
            resp.entitlements.add(
                season_id=reward.season_id,
                kind=reward.reward_kind,
                tier_value=reward.tier_value,
                item_code=reward.item_code,
                granted_at_ms=reward.granted_at_ms,
            )
        keys = {row.season_id: row.season_key for row in past}
        for row in past:
            resp.past_seasons.add().CopyFrom(self._season_info_proto(row))
        for row in history:
            resp.history.add().CopyFrom(self._player_season_proto(keys.get(row.season_id) or f"s{row.season_id}", row))
        for build in featured:
            resp.featured_builds.add(
                build_key=build.build_key,
                season_seal_id=build.season_seal_id,
                starter_pet_table_id=build.starter_pet_table_id,
                core_skill_ids=parse_core_skill_ids(build.core_skill_ids),
                appearances=build.appearances,
                wins=build.wins,
                high_tier_wins=build.high_tier_wins,
                featured_battle_id=build.featured_battle_id,
                featured_player_id=build.featured_player_id,
                featured_player_name=build.featured_player_name,
                featured_rating_centi=build.featured_rating_centi,
                featured_team_size=build.featured_team_size,
                featured_total_rounds=build.featured_total_rounds,
                updated_ms=build.updated_ms,
            )
        for rival in rivals:
            resp.top_rivals.add(
                opponent_id=rival.opponent_id,
                opponent_name=rival.opponent_name,
                wins=rival.wins,
                losses=rival.losses,
                draws=rival.draws,
                last_outcome=rival.last_outcome,
                last_battle_id=rival.last_battle_id,
                updated_ms=rival.updated_ms,
            )
        return resp

    async def save_ranked_preset(self, caller: CallerIdentity, request: Message) -> Message:
        resp = self.protocol.message("match.SaveRankedPresetResponse", rule_version=self.rule.rule_version)
        if request.rule_version not in (0, self.rule.rule_version):
            return set_tip(resp, ERR_MATCH_RANKED_RULE_VERSION_MISMATCH)
        if not self.is_valid_preset_pair(request.character_preset_id, request.pet_preset_id):
            return set_tip(resp, ERR_MATCH_RANKED_PRESET_INVALID)

        async def work(tx: MatchTx) -> None:
            await tx.check_owner(caller.player_id, caller.account, caller.owner_revision)
            await require_admission_open(tx, self.rule)
            prefs = await self._prefs_of(tx, caller.player_id)
            prefs.character_preset_id = int(request.character_preset_id)
            prefs.pet_preset_id = int(request.pet_preset_id)
            prefs.rule_version, prefs.updated_ms = self.rule.rule_version, await tx.now_ms()
            await tx.put(prefs)

        try:
            await self.store.run_row_tx(work)
        except MatchBusinessError as exc:
            return set_tip(resp, exc.code)
        except Exception:
            logger.error("ranked SaveRankedPreset failed player=%d", caller.player_id, exc_info=True)
            return set_tip(resp, ERR_MATCH_INTERNAL)
        resp.selected_presets.character_preset_id = request.character_preset_id
        resp.selected_presets.pet_preset_id = request.pet_preset_id
        return resp

    async def update_ranked_cosmetic(self, caller: CallerIdentity, request: Message) -> Message:
        """换佩戴：每一项都得是本人已有的权益，空着的不查。"""
        resp = self.protocol.message("match.UpdateRankedCosmeticResponse")
        if not request.HasField("loadout"):
            return set_tip(resp, ERR_MATCH_RANKED_PRESET_INVALID)
        loadout = request.loadout

        async def work(tx: MatchTx) -> Message:
            await tx.check_owner(caller.player_id, caller.account, caller.owner_revision)
            owned = await self._rewards_of(tx, caller.player_id)
            for code, kinds in (
                (loadout.equipped_talisman_code, (RANKED_REWARD_TALISMAN,)),
                (loadout.equipped_avatar_pattern_code, (RANKED_REWARD_AVATAR_PATTERN,)),
                (loadout.equipped_card_bg_code, (RANKED_REWARD_CARD_BACKGROUND,)),
                (loadout.equipped_title_code, (RANKED_REWARD_TIER_TITLE, RANKED_REWARD_WIN_MILESTONE)),
            ):
                if code and not any(r.item_code == code and r.reward_kind in kinds for r in owned):
                    raise MatchBusinessError(ERR_MATCH_RANKED_PRESET_INVALID)
            prefs = await self._prefs_of(tx, caller.player_id)
            prefs.cosmetic_loadout = loadout.SerializeToString(deterministic=True)
            prefs.updated_ms = await tx.now_ms()
            await tx.put(prefs)
            return self._effective_cosmetic(prefs, owned)

        try:
            resp.loadout.CopyFrom(await self.store.run_row_tx(work))
        except MatchBusinessError as exc:
            return set_tip(resp, exc.code)
        except Exception:
            logger.error("ranked UpdateRankedCosmetic failed player=%d", caller.player_id, exc_info=True)
            return set_tip(resp, ERR_MATCH_INTERNAL)
        return resp

    async def get_ranked_battle_result(self, caller: CallerIdentity, request: Message) -> Message:
        """本人指定一局或最近一局的结算摘要；指定的局还没入账回 PENDING，一局都没有就不带结果。"""
        resp = self.protocol.message("match.GetRankedBattleResultResponse")
        battle_id = int(request.battle_id)

        async def work(tx: MatchTx) -> RankedBattleRow | None:
            if battle_id:
                return await tx.get(RankedBattleRow, battle_id, caller.player_id)
            rows = await tx.select(
                RankedBattleRow, order=("-settled_at_ms", "-battle_id"), limit=1, player_id=caller.player_id
            )
            return rows[0] if rows else None

        try:
            row = await self.store.run_row_tx(work)
        except Exception:
            logger.error(
                "ranked GetRankedBattleResult failed player=%d battle_id=%d",
                caller.player_id,
                battle_id,
                exc_info=True,
            )
            return set_tip(resp, ERR_MATCH_INTERNAL)
        if row is not None:
            resp.result.CopyFrom(self.protocol.parse("match.RankedBattleSettlementView", row.summary))
        elif battle_id:
            resp.result.battle_id, resp.result.status = battle_id, RANKED_MATCH_RATING_PENDING
        return resp
