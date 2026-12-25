"""帮会全天帮战的枚举、配表读取与纯规则，不碰存储和网络。

规则逐条对照 C++ 仓 `go/guild/internal/war/rules.go`；帮战表的行模型在 `war_rows`。
"""

from __future__ import annotations

import json
from collections.abc import Collection, Sequence
from dataclasses import dataclass, fields, replace
from functools import lru_cache

from google.protobuf.message import Message

from ..data.config_tables import ConfigTableError, ConfigTables
from .model import MS_PER_DAY, MS_PER_HOUR
from .war_rows import BountyRow, FeudRow, LeylineRow, PlayerStateRow, WeeklyProgressRow

# -- 枚举（数值与 proto/guild/guild.proto 一致）------------------------------------------------------

TARGET_KIND_QUICK_AUTO = 1
TARGET_KIND_LIVE_PLAYER = 2
TARGET_KIND_LEYLINE_GARRISON = 3
TARGET_KIND_BOUNTY = 4
TARGET_KIND_FIELD_PLAYER = 5
TARGET_KIND_FEUD_OPPONENT = 6  # 约战直打：只打正在和本帮约战的那个帮，先打挂牌的人，再打他们占的灵脉

BATTLE_KIND_PANEL_PVP = 1
BATTLE_KIND_GARRISON_SIEGE = 2
BATTLE_KIND_FIELD_ROAD = 3
BATTLE_KIND_LEYLINE_PVP = 4
BATTLE_KIND_BOUNTY_HUNT = 5

BOUNTY_TIER_NORMAL_SILVER = 1
BOUNTY_TIER_HEAVY_SILVER = 2
BOUNTY_TIER_GUILD_PUBLIC = 3

BOUNTY_STATUS_ESCROW_PENDING = 1
BOUNTY_STATUS_ACTIVE = 2
BOUNTY_STATUS_COMPLETED = 3
BOUNTY_STATUS_TORN_BY_TARGET = 4
BOUNTY_STATUS_EXPIRED = 5
BOUNTY_STATUS_ESCROW_FAILED = 6
OPEN_BOUNTY_STATUSES = (BOUNTY_STATUS_ESCROW_PENDING, BOUNTY_STATUS_ACTIVE)
TERMINAL_BOUNTY_STATUSES = (
    BOUNTY_STATUS_COMPLETED,
    BOUNTY_STATUS_TORN_BY_TARGET,
    BOUNTY_STATUS_EXPIRED,
    BOUNTY_STATUS_ESCROW_FAILED,
)

ALERT_LEYLINE_UNDER_SIEGE = 1
ALERT_LEYLINE_CAPTURED = 2
ALERT_PURSUER_ENTERED_MAP = 3
ALERT_BOUNTY_RESOLVED = 4
ALERT_STREAK_BOUNTY = 5
ALERT_FEUD_CHALLENGE = 6
ALERT_FEUD_STARTED = 7
ALERT_FEUD_ENDED = 8
ALERT_LEYLINE_RETURNED_UNOWNED = 9
ALERT_BOUNTY_COUNTER_KILL = 10

FEUD_STATUS_PENDING = 1
FEUD_STATUS_ACTIVE = 2
FEUD_STATUS_FINISHED = 3
FEUD_STATUS_DECLINED = 4
FEUD_STATUS_EXPIRED = 5
OPEN_FEUD_STATUSES = (FEUD_STATUS_PENDING, FEUD_STATUS_ACTIVE)

# 结算页横幅报哪一项额外奖励；同局几项都有时后写的盖前面（破旗首功盖终结连胜，追杀令去向盖前两项）。
BOUNTY_TAG_NONE = 0
BOUNTY_TAG_STREAK_END = 1
BOUNTY_TAG_HUNT_WIN = 2
BOUNTY_TAG_COUNTER_KILL = 3
BOUNTY_TAG_COUNTER_TEAR = 4
BOUNTY_TAG_BANNER_BREAK = 5

# -- 规则常量 ----------------------------------------------------------------------------------------

SAFE_ZONE_SCENE_CONFIG_ID = 1  # 天墉城：不能野外直打，也不能在这里被追杀
RIVALRY_CLASH_THRESHOLD = 5  # 同周交手 5 次自动结为宿敌
STREAK_MIN = 3  # 连胜到 3 场才上榜、才有终结悬赏
STREAK_MIN_DISTINCT = 2  # 连胜期内至少赢过 2 名不同的对手
STREAK_BROADCAST_MIN = 5
SIEGE_FREE_FIGHTS = 6  # 30 分钟内打同一座旗，前 6 场不递减
MIN_ROUNDS_FOR_NON_WIN_REWARD = 3
MIN_MANUAL_ROUNDS_FOR_NON_WIN_REWARD = 2
PUBLIC_BOUNTY_POOL_SILVER = 6000  # 帮会公费追杀令的赏金由系统配给
DIVIDEND_SILVER_PER_SHARE = 1500
DIVIDEND_CONTRIBUTION_PER_SHARE = 40
DIVIDEND_FUNDS_PER_SHARE = 600  # 每攒下一份分红，帮会资金也自动入这么多

FEUD_BONUS_BPS = 2500
FEUD_ACCEPT_WINDOW_SEC = 900
FEUD_DURATION_SEC = 7200
FEUD_COOLDOWN_SEC = 86400
FEUD_FREE_DIMINISH_FIGHTS = 3
# 约战到点后再等 10 分钟才收官：到点前打完、结果还在路上的对局仍要计分，漏一局可能翻转胜负。
FEUD_SETTLE_GRACE_SEC = 600

MAX_GUILD_JIANGHU_WALL_RECORDS = 20
WAR_BOUNTY_TERMINAL_RETENTION_MS = 30 * MS_PER_DAY
# 对局结果最多接受 100 天前的；去重行多留一天，删掉之后同一场的结果已经一律拒收，不会重复发奖。
RESULT_REPLAY_WINDOW_MS = 100 * MS_PER_DAY
SETTLED_ROW_RETENTION_MS = RESULT_REPLAY_WINDOW_MS + MS_PER_DAY
# 按片号打头的清理索引用的片数，上线后不能改。
WORK_SHARDS = 64

# 灵脉编号 -> 所在场景的配置号：观海长堤、瀑布镇、古庙庭院。
LEYLINE_SCENE_CONFIG_IDS: dict[int, int] = {1: 9000, 2: 34, 3: 30}
LEYLINE_BY_SCENE: dict[int, int] = {scene: leyline_id for leyline_id, scene in LEYLINE_SCENE_CONFIG_IDS.items()}
# 灵脉编号 -> 守卫副本。无主灵脉或敌帮没登记守旗阵时用它，守方是副本怪物组里的镇守使。
LEYLINE_GUARDIAN_BATTLE_CONFIG_IDS: dict[int, int] = {1: 401, 2: 402, 3: 403}


# -- 配表 --------------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class GuildWarRuleConfig:
    """GuildWarRule 配表的唯一一行；字段名与列名相同，配 0 时用这里的默认值，只有狂暴起算回合的 0 表示不启用。"""

    id: int = 1
    battle_config_id: int = 1
    min_level: int = 15
    peace_cooldown_sec: int = 60
    post_battle_protect_sec: int = 10
    garrison_max_slots: int = 5
    garrison_refresh_cooldown_sec: int = 60
    leyline_max_banner_hp: int = 1000
    leyline_capture_init_hp: int = 600
    leyline_shield_sec: int = 900
    pvp_win_banner_damage: int = 120
    pvp_defend_banner_heal: int = 40
    siege_win_banner_damage: int = 80
    gold_leyline_multiplier_bps: int = 15000
    rivalry_bonus_bps: int = 2000
    diminish_window_sec: int = 1800
    dividend_interval_sec: int = 3600
    dividend_guild_weekly_cap: int = 24
    dividend_player_weekly_cap: int = 12
    dividend_min_personal_merit: int = 15
    bounty_normal_silver: int = 5000
    bounty_heavy_silver: int = 15000
    bounty_public_funds: int = 2000
    bounty_public_daily_limit: int = 2
    bounty_tax_bps: int = 1000
    bounty_ttl_sec: int = 86400
    bounty_counter_kill_tear: int = 2
    bounty_protect_sec: int = 1800
    bounty_daily_payout_limit: int = 5
    track_cooldown_sec: int = 15
    frenzy_start_round: int = 12


@dataclass(frozen=True, slots=True)
class GuildWarMilestoneConfig:
    """GuildWarMilestone 配表行（档位 1..4）。"""

    milestone_id: int
    required_guild_merit: int
    reward_contribution: int
    reward_silver: int
    reward_items: tuple[tuple[int, int], ...]


@lru_cache(maxsize=1)
def _default_config_tables() -> ConfigTables | None:
    try:
        return ConfigTables()
    except (ConfigTableError, FileNotFoundError, OSError):
        return None


def load_guild_war_tables(
    tables: ConfigTables | None = None,
) -> tuple[GuildWarRuleConfig, dict[int, GuildWarMilestoneConfig]]:
    """读帮战两张配表并校验，有一处不对就抛 ConfigTableError：缺表或漏配时不能带着代码里的默认值开门。"""
    source = tables if tables is not None else _default_config_tables()
    milestones = _load_milestones(source)
    rule = _load_rule(source)
    for leyline_id, config_id in LEYLINE_GUARDIAN_BATTLE_CONFIG_IDS.items():
        # 模板缺怪物组时战斗服拒绝开局，无主灵脉就打不了，启动时先拦住。
        dungeon = _row_of(source, "Dungeon", config_id)
        if dungeon is None or not any(dungeon.monster):
            raise ConfigTableError(
                f"leyline {leyline_id} guardian dungeon {config_id} is missing or has no monster group"
            )
    return rule, milestones


def _row_of(source: ConfigTables | None, table: str, row_id: int) -> Message | None:
    return source[table].get(row_id) if source is not None and table in source.tables else None


def _load_rule(source: ConfigTables | None) -> GuildWarRuleConfig:
    row = _row_of(source, "GuildWarRule", 1)
    if row is None:
        raise ConfigTableError("GuildWarRule is missing the rule row id=1")
    if not 0 < row.leyline_capture_init_hp <= row.leyline_max_banner_hp:
        raise ConfigTableError(
            "GuildWarRule has an invalid leyline banner hp range "
            f"(init={row.leyline_capture_init_hp}, max={row.leyline_max_banner_hp})"
        )
    if not 1 <= row.garrison_max_slots <= 5:
        raise ConfigTableError(f"GuildWarRule garrison_max_slots={row.garrison_max_slots} is out of range (1..5)")
    if row.bounty_tax_bps >= 10_000:
        raise ConfigTableError(f"GuildWarRule bounty_tax_bps={row.bounty_tax_bps} must be less than 10000")
    if not row.bounty_counter_kill_tear:
        raise ConfigTableError("GuildWarRule bounty_counter_kill_tear must be greater than 0")
    if _row_of(source, "Dungeon", row.battle_config_id) is None:
        raise ConfigTableError(f"GuildWarRule battle_config_id={row.battle_config_id} is not in the Dungeon table")
    values = {f.name: getattr(row, f.name) or f.default for f in fields(GuildWarRuleConfig)}
    return GuildWarRuleConfig(**values | {"frenzy_start_round": row.frenzy_start_round})


def _load_milestones(source: ConfigTables | None) -> dict[int, GuildWarMilestoneConfig]:
    rows = source["GuildWarMilestone"].rows() if source is not None and "GuildWarMilestone" in source.tables else ()
    if not rows:
        raise ConfigTableError("GuildWarMilestone table is missing or empty")
    if len(rows) > 8:
        raise ConfigTableError(f"GuildWarMilestone has {len(rows)} rows, at most 8 are allowed")
    milestones: dict[int, GuildWarMilestoneConfig] = {}
    previous_merit = 0
    for expected_id, row in enumerate(sorted(rows, key=lambda row: row.id), start=1):
        if row.id != expected_id:
            raise ConfigTableError(f"GuildWarMilestone ids must run from 1 without gaps, found id={row.id}")
        if row.required_guild_merit <= previous_merit:
            raise ConfigTableError(f"GuildWarMilestone id={row.id} required_guild_merit must be strictly increasing")
        previous_merit = row.required_guild_merit
        rewards = ((row.reward_item1_id, row.reward_item1_count), (row.reward_item2_id, row.reward_item2_count))
        items = tuple((item_id, count) for item_id, count in rewards if item_id)
        for item_id, count in items:
            if not count or _row_of(source, "Item", item_id) is None:
                raise ConfigTableError(f"GuildWarMilestone id={row.id} reward item {item_id} x{count} is invalid")
        milestones[row.id] = GuildWarMilestoneConfig(
            milestone_id=row.id,
            required_guild_merit=row.required_guild_merit,
            reward_contribution=row.reward_contribution,
            reward_silver=row.reward_silver,
            reward_items=items,
        )
    return milestones


# -- 奖励 --------------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class WarReward:
    """一份帮战奖励：帮贡、银两、战功给本人，帮会资金给他这一局所在的帮。"""

    contribution: int = 0
    silver: int = 0
    funds: int = 0
    merit: int = 0

    def __add__(self, other: "WarReward") -> "WarReward":
        return WarReward(
            self.contribution + other.contribution,
            self.silver + other.silver,
            self.funds + other.funds,
            self.merit + other.merit,
        )


NO_REWARD = WarReward()
BANNER_BREAK_BONUS = WarReward(contribution=120, silver=5000, funds=800, merit=50)
BOUNTY_HUNT_BONUS = WarReward(contribution=100, funds=200, merit=25)
BOUNTY_COUNTER_KILL_BONUS = WarReward(contribution=80, silver=3000, funds=150, merit=20)

_PVP_WIN = WarReward(contribution=80, silver=3000, funds=400, merit=30)
_PVP_NON_WIN = WarReward(contribution=35, silver=1200, funds=150, merit=12)
_SIEGE_WIN = WarReward(contribution=40, silver=1500, funds=150, merit=12)


def diminish_percent_for_count(prior_count: int, *, feud_active: bool = False) -> int:
    """30 分钟内同对手第 1/2/3/4 场起给 100/50/20/0%；约战期间前 3 场不减、第 4 场 20%、之后 0%。"""
    if feud_active:
        if prior_count < FEUD_FREE_DIMINISH_FIGHTS:
            return 100
        return 20 if prior_count == FEUD_FREE_DIMINISH_FIGHTS else 0
    return {0: 100, 1: 50, 2: 20}.get(prior_count, 0)


def siege_diminish_percent(prior_sieges: int) -> int:
    """打同一座旗：前 6 场全额，从第 7 场起按同对手的 50/20/0% 递减。"""
    if prior_sieges < SIEGE_FREE_FIGHTS:
        return 100
    return diminish_percent_for_count(prior_sieges - SIEGE_FREE_FIGHTS + 1)


def scale_reward(base: int, diminish_percent: int, *, gold_bps: int = 0, rival_bps: int = 0) -> int:
    """先递减，再乘金脉倍率和宿敌加成，每步向下取整。"""
    value = base * diminish_percent // 100
    if gold_bps > 10_000:
        value = value * gold_bps // 10_000
    if rival_bps > 0:
        value = value * (10_000 + rival_bps) // 10_000
    return value


def side_base_reward(
    rule: GuildWarRuleConfig,
    battle_kind: int,
    *,
    won: bool,
    diminish_percent: int,
    gold_leyline: bool,
    rival: bool,
    feud: bool,
) -> WarReward:
    """一方每人的基础奖励。负和平同一档；踢旗输了不给，免得挂机送分。约战加成取代宿敌加成，不叠加。"""
    if battle_kind == BATTLE_KIND_GARRISON_SIEGE:
        base = _SIEGE_WIN if won else NO_REWARD
    else:
        base = _PVP_WIN if won else _PVP_NON_WIN
    gold_bps = rule.gold_leyline_multiplier_bps if gold_leyline else 0
    rival_bps = rule.rivalry_bonus_bps if rival or feud else 0
    if feud:
        rival_bps = max(rival_bps, FEUD_BONUS_BPS)
    return WarReward(
        *(
            scale_reward(value, diminish_percent, gold_bps=gold_bps, rival_bps=rival_bps)
            for value in (base.contribution, base.silver, base.funds, base.merit)
        )
    )


def earns_base_reward(*, won: bool, fled: bool, settlement: Message | None) -> bool:
    """这名参战者拿不拿基础奖励：逃跑不拿，赢了就拿；负或平要打满 3 回合、亲手操作 2 回合并且真的出过力。"""
    if fled:
        return False
    if won:
        return True
    return (
        settlement is not None
        and settlement.total_rounds >= MIN_ROUNDS_FOR_NON_WIN_REWARD
        and settlement.manual_action_rounds >= MIN_MANUAL_ROUNDS_FOR_NON_WIN_REWARD
        and bool(settlement.effective_combat_contribution)
    )


def streak_jackpot(ended_streak: int, distinct_opponents: int) -> WarReward:
    """终结敌方连胜的悬赏：连胜至少 3 场，并且赢过至少 2 名不同的对手。"""
    if ended_streak < STREAK_MIN or distinct_opponents < STREAK_MIN_DISTINCT:
        return NO_REWARD
    if ended_streak >= 8:
        contribution, silver = 350, 10_000
    elif ended_streak >= 5:
        contribution, silver = 200, 6_000
    else:
        contribution, silver = 100, 3_000
    return WarReward(contribution=contribution, silver=silver, funds=200, merit=20)


def current_player_state(row: PlayerStateRow | None, player_id: int, zone_id: int, week: int) -> PlayerStateRow:
    """把存下来的个人帮战状态换算到指定的周：没有行就是默认状态，新的一周战功、里程碑位和已领分红从头计。

    指定的周比行里的旧（跨周后才送到的旧对局），原样返回：不能拿旧的一周清掉新一周的进度。
    """
    if row is None:
        return PlayerStateRow(player_id=player_id, zone_id=zone_id, weekly_week_key=week)
    if row.weekly_week_key < week:
        return replace(
            row, weekly_week_key=week, weekly_merit=0, milestone_claimed_mask=0, dividend_claimed_count=0
        )
    return row


def with_streak_result(state: PlayerStateRow, *, won: bool, opponent_id: int, repeat_opponent: bool) -> PlayerStateRow:
    """一场真人局分出胜负后的连胜：赢了加一，半小时内赢同一个对手不加；输了清零。"""
    if not won:
        return replace(state, streak_count=0, streak_distinct_count=0, streak_last_opponent_id=0)
    if repeat_opponent:
        return state
    state = replace(state, streak_count=state.streak_count + 1)
    if opponent_id in (0, state.streak_last_opponent_id):
        return state
    return replace(
        state, streak_distinct_count=state.streak_distinct_count + 1, streak_last_opponent_id=opponent_id
    )


def with_weekly_mvp(row: WeeklyProgressRow, player_id: int, merit: int) -> WeeklyProgressRow:
    """按某人的本周战功更新功臣榜前两名；同分时先到的排前面。"""
    ranked = [
        (merit if pid == player_id else score, pid)
        for pid, score in ((row.mvp1_player_id, row.mvp1_merit), (row.mvp2_player_id, row.mvp2_merit))
        if pid
    ]
    if player_id not in (row.mvp1_player_id, row.mvp2_player_id):
        ranked.append((merit, player_id))
    ranked.sort(key=lambda entry: -entry[0])
    (first_merit, first_id), (second_merit, second_id) = (ranked + [(0, 0), (0, 0)])[:2]
    return replace(
        row, mvp1_player_id=first_id, mvp1_merit=first_merit, mvp2_player_id=second_id, mvp2_merit=second_merit
    )


def streak_alert(grown_streak: int, ended_streak: int, jackpot_silver: int) -> tuple[int, int]:
    """这一局的连胜捷报报几连胜、带多少赏银；(0, 0) 是不播。`grown_streak` 是胜者这一局涨到的场数，没涨是 0。

    客户端按有没有赏银念「终结」还是「达成」，两种不能混着填。
    """
    if ended_streak >= STREAK_BROADCAST_MIN and jackpot_silver:
        return ended_streak, jackpot_silver
    return (grown_streak, 0) if grown_streak in (5, 8) else (0, 0)


# -- 灵脉 --------------------------------------------------------------------------------------------


def gold_leyline_for(now_ms: int) -> tuple[int, int]:
    """这一小时的金脉编号，和下次轮换的时刻。"""
    hour_index = max(0, int(now_ms)) // MS_PER_HOUR
    return (hour_index % 3) + 1, (hour_index + 1) * MS_PER_HOUR


def find_leyline_basis(
    rows: Sequence[LeylineRow], leyline_id: int, attacker_guild_id: int
) -> tuple[LeylineRow | None, bool]:
    """从同区灵脉行里取出目标灵脉，并判断攻方是不是已经占着别的灵脉。"""
    current = None
    owns_other = False
    for row in rows:
        if row.leyline_id == leyline_id:
            current = row
        elif attacker_guild_id > 0 and row.owner_guild_id == attacker_guild_id:
            owns_other = True
    return current, owns_other


@dataclass(frozen=True, slots=True)
class BannerDelta:
    """一局对灵脉旗势的影响，以及算它时看到的灵脉状态（结算事务锁住灵脉后逐项比对）。"""

    hp_before: int = 0
    owner_before: int = 0
    shield_until_before: int = 0
    attacker_owns_other: bool = False
    attacker_guild_gone: bool = False
    hp_after: int = 0
    owner_after: int = 0
    shield_until_after: int = 0
    broke_banner: bool = False
    captured_by_winner: bool = False
    break_bonus: WarReward = NO_REWARD

    def basis_holds(self, current: LeylineRow | None, attacker_owns_other: bool) -> bool:
        """锁住的灵脉行是不是还和算这份结果时一样；不一样说明有别的结算抢先提交了。"""
        return (
            current is not None
            and current.owner_guild_id == self.owner_before
            and current.banner_hp == self.hp_before
            and current.shield_until_ms == self.shield_until_before
            and bool(attacker_owns_other) == self.attacker_owns_other
        )


def apply_banner_impact(
    rule: GuildWarRuleConfig,
    current: LeylineRow,
    *,
    attacker_guild_id: int,
    attacker_owns_other: bool,
    attacker_guild_gone: bool,
    attacker_won: bool,
    live_pvp: bool,
    gold_leyline: bool,
    now_ms: int,
) -> BannerDelta:
    """按胜负算旗势变化。护盾期内旗势不动；每帮只能占一座，已占别座的帮打空旗只让灵脉回归无主。"""
    unchanged = BannerDelta(
        hp_before=current.banner_hp,
        owner_before=current.owner_guild_id,
        shield_until_before=current.shield_until_ms,
        attacker_owns_other=attacker_owns_other,
        attacker_guild_gone=attacker_guild_gone,
        hp_after=current.banner_hp,
        owner_after=current.owner_guild_id,
        shield_until_after=current.shield_until_ms,
    )
    if now_ms < current.shield_until_ms:
        return unchanged
    if not attacker_won:
        if not live_pvp or current.owner_guild_id == 0:
            return unchanged
        healed = min(rule.leyline_max_banner_hp, current.banner_hp + rule.pvp_defend_banner_heal)
        return replace(unchanged, hp_after=healed)

    damage = rule.pvp_win_banner_damage if live_pvp else rule.siege_win_banner_damage
    if gold_leyline and rule.gold_leyline_multiplier_bps > 10_000:
        damage = damage * rule.gold_leyline_multiplier_bps // 10_000
    if damage < current.banner_hp:
        return replace(unchanged, hp_after=current.banner_hp - damage)

    captured = not attacker_owns_other and not attacker_guild_gone
    return replace(
        unchanged,
        hp_after=rule.leyline_capture_init_hp,
        owner_after=attacker_guild_id if captured else 0,
        shield_until_after=now_ms + rule.leyline_shield_sec * 1000 if captured else 0,
        broke_banner=True,
        captured_by_winner=captured,
        # 无主灵脉不发破旗首功，否则已占别座的帮能对着它反复打空刷首功。
        break_bonus=BANNER_BREAK_BONUS if current.owner_guild_id != 0 else NO_REWARD,
    )


def accrue_dividend(row: LeylineRow, rule: GuildWarRuleConfig, now_ms: int) -> tuple[LeylineRow, int]:
    """把占领灵脉守满的整小时换成分红份数，返回推过时钟的新行和份数；没守满返回原行。

    时钟只管往前走，不看本周份数满没满：满了之后多出来的作废，不攒到下周。
    """
    interval_ms = rule.dividend_interval_sec * 1000
    shares = max(0, now_ms - row.last_dividend_at_ms) // interval_ms
    if not shares:
        return row, 0
    return replace(row, last_dividend_at_ms=row.last_dividend_at_ms + shares * interval_ms, updated_ms=now_ms), shares


def claimable_dividend_shares(rule: GuildWarRuleConfig, produced: int, state: PlayerStateRow) -> int:
    """此刻能领几份：本帮本周产出的份数以个人上限封顶，减去本周领过的；本周战功没到门槛是 0。"""
    if state.weekly_merit < rule.dividend_min_personal_merit:
        return 0
    return max(0, min(produced, rule.dividend_player_weekly_cap) - state.dividend_claimed_count)


# -- 追杀令 ------------------------------------------------------------------------------------------


def client_war_target_hints(target_kind: int, req_leyline_id: int, req_bounty_id: int) -> tuple[int, int]:
    """客户端带来的编号只在对应的目标种类里采信：打守旗阵才认灵脉号，打追杀榜才认追杀令号。"""
    if target_kind == TARGET_KIND_LEYLINE_GARRISON:
        return req_leyline_id, 0
    if target_kind == TARGET_KIND_BOUNTY:
        return 0, req_bounty_id
    return 0, 0


@dataclass(frozen=True, slots=True)
class BountyTierSpec:
    """追杀令一档的固定价钱：发布人出多少、猎手能拿多少。"""

    cost_silver: int
    cost_guild_funds: int
    pool_silver: int


def bounty_tier_spec(rule: GuildWarRuleConfig, tier: int) -> BountyTierSpec | None:
    """银两两档扣税后全部进赏金；公费档扣帮会资金，赏金由系统配给。"""
    if tier == BOUNTY_TIER_GUILD_PUBLIC:
        return BountyTierSpec(0, rule.bounty_public_funds, PUBLIC_BOUNTY_POOL_SILVER)
    cost = {
        BOUNTY_TIER_NORMAL_SILVER: rule.bounty_normal_silver,
        BOUNTY_TIER_HEAVY_SILVER: rule.bounty_heavy_silver,
    }.get(tier)
    if cost is None:
        return None
    return BountyTierSpec(cost, 0, cost - cost * rule.bounty_tax_bps // 10_000)


def bounty_huntable(b: BountyRow | None, zones: Collection[int], hunter_guild_id: int, now_ms: int) -> bool:
    """这张追杀令此刻能不能由这个帮的人接单、结单：同区、生效中、没过期，并且挂在江湖榜或就是本帮发的。

    `zones` 是合服后和本区算同一个区的全部区号（`GuildWarRepo.same_zones`）。
    """
    return (
        b is not None
        and b.zone_id in zones
        and b.status == BOUNTY_STATUS_ACTIVE
        and b.expires_at_ms > now_ms
        and (bool(b.public_board) or b.issuer_guild_id == hunter_guild_id)
    )


def field_target_bounty(
    b: BountyRow | None, zones: Collection[int], viewer_guild_id: int, now_ms: int
) -> tuple[int, int, int]:
    """野外点人面板上能看到的追杀令（编号、赏金、档位）；只有发单帮可见的单，别帮看到的是全 0。"""
    if not bounty_huntable(b, zones, viewer_guild_id, now_ms) or b is None:
        return 0, 0, 0
    return b.bounty_id, b.escrow_silver, b.tier


def bounty_expiry_refund(b: BountyRow) -> tuple[int, int]:
    """到期退回的本金（银两, 帮会资金）：公费档退预扣的帮会资金，银两档退扣税后的托管银两。"""
    if b.tier == BOUNTY_TIER_GUILD_PUBLIC:
        return 0, b.escrow_guild_funds
    return b.escrow_silver, 0


@dataclass(frozen=True, slots=True)
class BountyResolution:
    """一局之后追杀令变成什么样、钱怎么分。`after` 为 None 表示这一局不动追杀令。"""

    after: BountyRow | None = None
    outcome_tag: int = BOUNTY_TAG_NONE
    recipient_id: int = 0
    escrow_share_silver: int = 0
    bonus: WarReward = NO_REWARD
    issuer_refund_silver: int = 0
    issuer_refund_funds: int = 0

    @property
    def payout_silver(self) -> int:
        """付给领赏人的全部银两，合成一条领赏指令，占一次当日领赏次数。"""
        return self.escrow_share_silver + self.bonus.silver


NO_BOUNTY_CHANGE = BountyResolution()


def resolve_bounty(
    b: BountyRow | None,
    rule: GuildWarRuleConfig,
    *,
    war_battle_kind: int,
    zones: Collection[int],
    hunter_guild_id: int,
    hunter_id: int,
    target_id: int,
    hunter_won: bool,
    target_won: bool,
    now_ms: int,
) -> BountyResolution:
    """按本局事实判追杀令的去向。

    - 猎手赢（没逃跑）：销单，托管全给猎手，另发追杀奖励；
    - 目标赢（没逃跑），并且这名追兵不是上一个被反杀的人：记一次反杀，给目标反杀奖励；
      反杀够数就撕单，目标再拿托管的一半，其余退给发布的一方。
    """
    if (
        war_battle_kind != BATTLE_KIND_BOUNTY_HUNT
        or hunter_id == 0
        or not bounty_huntable(b, zones, hunter_guild_id, now_ms)
        or b.target_player_id != target_id
    ):
        return NO_BOUNTY_CHANGE
    if hunter_won:
        return BountyResolution(
            after=replace(
                b, status=BOUNTY_STATUS_COMPLETED, hunter_player_id=hunter_id, resolved_at_ms=now_ms
            ),
            outcome_tag=BOUNTY_TAG_HUNT_WIN,
            recipient_id=hunter_id,
            escrow_share_silver=b.escrow_silver,
            bonus=BOUNTY_HUNT_BONUS,
        )
    if not target_won or hunter_id == b.last_counter_attacker_id:
        return NO_BOUNTY_CHANGE

    counted = replace(b, counter_kills=b.counter_kills + 1, last_counter_attacker_id=hunter_id)
    if counted.counter_kills < rule.bounty_counter_kill_tear:
        return BountyResolution(
            after=counted,
            outcome_tag=BOUNTY_TAG_COUNTER_KILL,
            recipient_id=target_id,
            bonus=BOUNTY_COUNTER_KILL_BONUS,
        )
    share = b.escrow_silver // 2
    public = b.tier == BOUNTY_TIER_GUILD_PUBLIC
    return BountyResolution(
        after=replace(counted, status=BOUNTY_STATUS_TORN_BY_TARGET, resolved_at_ms=now_ms),
        outcome_tag=BOUNTY_TAG_COUNTER_TEAR,
        recipient_id=target_id,
        escrow_share_silver=share,
        bonus=BOUNTY_COUNTER_KILL_BONUS,
        issuer_refund_silver=0 if public else b.escrow_silver - share,
        # 公费档的赏金不是谁出的，按实付的帮会资金退一半。
        issuer_refund_funds=b.escrow_guild_funds - b.escrow_guild_funds // 2 if public else 0,
    )


# -- 宿敌约战 ----------------------------------------------------------------------------------------


def feud_settle_at_ms(ends_at_ms: int) -> int:
    """约战可以收官的时刻。"""
    return ends_at_ms + FEUD_SETTLE_GRACE_SEC * 1000


def resolve_feud_winner(
    issuer_guild_id: int,
    target_guild_id: int,
    issuer_wins: int,
    target_wins: int,
    issuer_merit: int,
    target_merit: int,
) -> int:
    """约战胜负：先比胜场，同胜场比约战战功，仍平局返回 0。"""
    if issuer_wins != target_wins:
        return issuer_guild_id if issuer_wins > target_wins else target_guild_id
    if issuer_merit != target_merit:
        return issuer_guild_id if issuer_merit > target_merit else target_guild_id
    return 0


def feud_is_due(feud: FeudRow, now_ms: int) -> bool:
    """这封没结束的战书该收口了：没人应战过了期限，或者打完了并且过了等结果的宽限。"""
    if feud.status == FEUD_STATUS_PENDING:
        return now_ms >= feud.accept_deadline_ms
    return feud.status == FEUD_STATUS_ACTIVE and now_ms >= feud_settle_at_ms(feud.ends_at_ms)


def close_feud(feud: FeudRow, now_ms: int) -> FeudRow:
    """给到点的战书收口：没人应战的记过期，打完的按比分定胜负。"""
    if feud.status == FEUD_STATUS_PENDING:
        return replace(feud, status=FEUD_STATUS_EXPIRED, updated_ms=now_ms)
    winner = resolve_feud_winner(
        feud.issuer_guild_id,
        feud.target_guild_id,
        feud.issuer_wins,
        feud.target_wins,
        feud.issuer_merit,
        feud.target_merit,
    )
    return replace(feud, status=FEUD_STATUS_FINISHED, winner_guild_id=winner, updated_ms=now_ms)


def forfeit_feud(feud: FeudRow, guild_id: int, now_ms: int) -> FeudRow:
    """约战的一方解散了：没应的战书作废，正在打的当场收官、算对手赢。已经到点只等结果的不动，照常按比分收官。"""
    if feud.status == FEUD_STATUS_PENDING:
        return replace(feud, status=FEUD_STATUS_EXPIRED, updated_ms=now_ms)
    if feud.status != FEUD_STATUS_ACTIVE or now_ms >= feud.ends_at_ms:
        return feud
    winner = feud.target_guild_id if guild_id == feud.issuer_guild_id else feud.issuer_guild_id
    return replace(feud, status=FEUD_STATUS_FINISHED, ends_at_ms=now_ms, winner_guild_id=winner, updated_ms=now_ms)


def score_feud_battle(
    feud: FeudRow,
    attacker_guild_id: int,
    *,
    attacker_won: bool,
    defender_won: bool,
    attacker_merit: int,
    defender_merit: int,
    now_ms: int,
) -> FeudRow:
    """把一局的胜负和战功记到约战比分里。"""
    issuer_won, target_won = attacker_won, defender_won
    issuer_merit, target_merit = attacker_merit, defender_merit
    if attacker_guild_id != feud.issuer_guild_id:
        issuer_won, target_won = target_won, issuer_won
        issuer_merit, target_merit = target_merit, issuer_merit
    return replace(
        feud,
        issuer_wins=feud.issuer_wins + issuer_won,
        target_wins=feud.target_wins + target_won,
        issuer_merit=feud.issuer_merit + issuer_merit,
        target_merit=feud.target_merit + target_merit,
        updated_ms=now_ms,
    )


# -- 对局摘要 ----------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class BattleSummary:
    """`guild_war_battle.summary_payload` 里的双方名单与本局加成。名字与玩家号按下标对应，查不到的名字存空串。"""

    attacker_guild_name: str = ""
    defender_guild_name: str = ""
    attacker_names: tuple[str, ...] = ()
    defender_names: tuple[str, ...] = ()
    attacker_ids: tuple[int, ...] = ()
    defender_ids: tuple[int, ...] = ()
    gold_leyline: bool = False
    rivalry_bonus: bool = False
    feud_bonus: bool = False
    no_base_reward_ids: tuple[int, ...] = ()

    def encode(self) -> bytes:
        payload = {
            "ag": self.attacker_guild_name,
            "dg": self.defender_guild_name,
            "an": self.attacker_names,
            "dn": self.defender_names,
            "ai": self.attacker_ids,
            "di": self.defender_ids,
            "gl": self.gold_leyline,
            "rb": self.rivalry_bonus,
            "fb": self.feud_bonus,
            "nr": self.no_base_reward_ids,
        }
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()

    @classmethod
    def decode(cls, payload: bytes) -> "BattleSummary":
        try:
            raw = dict(json.loads(payload))
        except (TypeError, ValueError):
            raw = {}  # 空的或坏的摘要当作没有名单，不能让一行坏数据拦住整页总览
        return cls(
            attacker_guild_name=raw.get("ag", ""),
            defender_guild_name=raw.get("dg", ""),
            attacker_names=tuple(raw.get("an") or ()),
            defender_names=tuple(raw.get("dn") or ()),
            attacker_ids=tuple(raw.get("ai") or ()),
            defender_ids=tuple(raw.get("di") or ()),
            gold_leyline=bool(raw.get("gl")),
            rivalry_bonus=bool(raw.get("rb")),
            feud_bonus=bool(raw.get("fb")),
            no_base_reward_ids=tuple(raw.get("nr") or ()),
        )


@dataclass(slots=True)
class WarCreditOwedStats:
    """一轮 guild_war_credit_owed 后台转换的统计。"""

    scanned: int = 0
    converted: int = 0
    still_full: int = 0
    frozen: int = 0
    abandoned: int = 0
    gone: int = 0
    failed: int = 0
