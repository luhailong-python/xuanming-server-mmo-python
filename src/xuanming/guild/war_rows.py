"""帮战各表的行模型。一个类对应一张表：字段名就是列名，字段顺序就是建表语句里的列序。

行都是不可变的：先在事务里锁读，再用 `dataclasses.replace` 换出新行，最后整行写回。
两种存储（内存 / MySQL）共用这份表信息，存取原语见 `store.GuildTx.war_*`。
"""

from __future__ import annotations

from dataclasses import dataclass, fields
from functools import cached_property


class _WarRow:
    """行模型公共基类。行不可变，内存存储做事务快照时不必再拷一份。"""

    __slots__ = ()

    def __deepcopy__(self, memo: dict) -> "_WarRow":
        return self


@dataclass(frozen=True, slots=True)
class LeylineRow(_WarRow):
    """guild_war_leyline：一个区的一座灵脉。"""

    zone_id: int = 0
    leyline_id: int = 0
    owner_guild_id: int = 0
    banner_hp: int = 0
    shield_until_ms: int = 0
    captured_at_ms: int = 0
    last_dividend_at_ms: int = 0  # 分红算到哪一刻
    last_siege_alert_ms: int = 0
    updated_ms: int = 0


@dataclass(frozen=True, slots=True)
class GarrisonRow(_WarRow):
    """guild_war_garrison：一名守旗弟子和他登记时的战斗快照。"""

    guild_id: int = 0
    slot_index: int = 0
    player_id: int = 0
    player_name: str = ""
    level: int = 0
    appearance_id: str = ""
    pet_name: str = ""
    pet_table_id: int = 0
    snapshot_payload: bytes = b""
    updated_ms: int = 0


@dataclass(frozen=True, slots=True)
class WeeklyProgressRow(_WarRow):
    """guild_war_weekly_progress：一个帮一周的战功与分红池；`week_key=0` 那一行只存首胜史记，永久保留。"""

    guild_id: int = 0
    week_key: int = 0
    guild_merit: int = 0
    dividend_pool_count: int = 0
    mvp1_player_id: int = 0
    mvp1_merit: int = 0
    mvp2_player_id: int = 0
    mvp2_merit: int = 0
    first_win_player1_id: int = 0
    first_win_player2_id: int = 0
    first_win_at_ms: int = 0
    updated_ms: int = 0


@dataclass(frozen=True, slots=True)
class PlayerStateRow(_WarRow):
    """guild_war_player_state：一名玩家的姿态、连胜、本周战功与各种冷却。换帮不重置。"""

    player_id: int = 0
    zone_id: int = 0
    peace_mode: int = 0
    peace_ready_at_ms: int = 0
    open_challenge: int = 0
    protect_until_ms: int = 0
    streak_count: int = 0
    streak_distinct_count: int = 0
    streak_last_opponent_id: int = 0
    weekly_week_key: int = 0
    weekly_merit: int = 0
    milestone_claimed_mask: int = 0
    dividend_claimed_count: int = 0
    bounty_protect_until_ms: int = 0
    last_garrison_refresh_ms: int = 0
    last_track_ms: int = 0
    updated_ms: int = 0


@dataclass(frozen=True, slots=True)
class BountyRow(_WarRow):
    """guild_war_bounty：一张追杀令。"""

    bounty_id: int = 0
    zone_id: int = 0
    issuer_player_id: int = 0
    issuer_guild_id: int = 0
    target_player_id: int = 0
    target_guild_id: int = 0
    tier: int = 0
    escrow_silver: int = 0
    public_board: int = 0
    status: int = 0
    escrow_op_id: int = 0
    counter_kills: int = 0
    last_counter_attacker_id: int = 0
    hunter_player_id: int = 0
    created_at_ms: int = 0
    expires_at_ms: int = 0
    resolved_at_ms: int = 0
    escrow_guild_funds: int = 0
    work_shard: int = 0


@dataclass(frozen=True, slots=True)
class WarBattleRow(_WarRow):
    """guild_war_battle：一场已结算的帮战。`battle_id` 是结算的幂等闸门。

    `attacker_*` / `defender_*` 的帮贡、银两、战功是那一方每人的基础奖励，`*_funds` 是该方实际入账的帮会资金；
    `jackpot_*` 是胜方首人多拿的那一份。`summary_payload` 是双方名单的 JSON（键见 `war_rules.BattleSummary`）。
    """

    battle_id: int = 0
    zone_id: int = 0
    war_battle_kind: int = 0
    leyline_id: int = 0
    bounty_id: int = 0
    attacker_guild_id: int = 0
    defender_guild_id: int = 0
    outcome: int = 0
    total_rounds: int = 0
    banner_hp_before: int = 0
    banner_hp_after: int = 0
    banner_shielded: int = 0
    bounty_outcome_tag: int = 0
    jackpot_contribution: int = 0
    jackpot_silver: int = 0
    diminish_percent: int = 0
    attacker_contribution: int = 0
    attacker_silver: int = 0
    attacker_funds: int = 0
    attacker_merit: int = 0
    defender_contribution: int = 0
    defender_silver: int = 0
    defender_funds: int = 0
    defender_merit: int = 0
    summary_payload: bytes = b""
    finished_at_ms: int = 0
    jackpot_merit: int = 0
    work_shard: int = 0


@dataclass(frozen=True, slots=True)
class RivalryRow(_WarRow):
    """guild_war_rivalry：一对帮会最近一周的交手场次；`guild_id_low` 是两个帮会号里较小的那个。"""

    guild_id_low: int = 0
    guild_id_high: int = 0
    week_key: int = 0
    clash_count: int = 0
    bounty_marked: int = 0
    updated_ms: int = 0


@dataclass(frozen=True, slots=True)
class JianghuRivalRow(_WarRow):
    """guild_jianghu_rival_summary：帮派恩怨墙上一个对手的累计胜负。"""

    guild_id: int = 0
    rival_guild_id: int = 0
    rival_guild_name: str = ""
    wins: int = 0
    losses: int = 0
    draws: int = 0
    last_battle_ms: int = 0


@dataclass(frozen=True, slots=True)
class JianghuRecordRow(_WarRow):
    """guild_jianghu_grudge_record：帮派恩怨墙上的一场生死状。"""

    guild_id: int = 0
    battle_id: int = 0
    rival_guild_id: int = 0
    rival_guild_name: str = ""
    outcome_for_guild: int = 0
    writ_tier: int = 0
    team_size: int = 0
    total_rounds: int = 0
    our_captain_name: str = ""
    rival_captain_name: str = ""
    finished_ms: int = 0


@dataclass(frozen=True, slots=True)
class FeudRow(_WarRow):
    """guild_war_feud：一封宿敌约战书。"""

    feud_id: int = 0
    zone_id: int = 0
    issuer_guild_id: int = 0
    issuer_guild_name: str = ""
    target_guild_id: int = 0
    target_guild_name: str = ""
    status: int = 0
    issuer_wins: int = 0
    target_wins: int = 0
    issuer_merit: int = 0
    target_merit: int = 0
    created_at_ms: int = 0
    accept_deadline_ms: int = 0
    started_at_ms: int = 0
    ends_at_ms: int = 0
    winner_guild_id: int = 0
    updated_ms: int = 0


@dataclass(frozen=True, slots=True)
class JianghuAppliedRow(_WarRow):
    """guild_jianghu_grudge_applied：恩怨墙的幂等闸门，一场生死状一行。"""

    battle_id: int = 0
    applied_ms: int = 0
    work_shard: int = 0


@dataclass(frozen=True)
class WarTable:
    """一张帮战表：表名、行类、主键列，以及除主键外的一个唯一键（没有就留空）。"""

    name: str
    row_type: type
    key: tuple[str, ...]
    unique: tuple[str, ...] = ()

    @cached_property
    def columns(self) -> tuple[str, ...]:
        return tuple(f.name for f in fields(self.row_type))

    @cached_property
    def text_columns(self) -> frozenset[str]:
        return frozenset(f.name for f in fields(self.row_type) if f.type == "str")

    @cached_property
    def bytes_columns(self) -> frozenset[str]:
        return frozenset(f.name for f in fields(self.row_type) if f.type == "bytes")

    def key_of(self, row: _WarRow) -> tuple[int, ...]:
        return tuple(getattr(row, column) for column in self.key)


LEYLINE = WarTable("guild_war_leyline", LeylineRow, ("zone_id", "leyline_id"))
GARRISON = WarTable("guild_war_garrison", GarrisonRow, ("guild_id", "slot_index"), unique=("player_id",))
WEEKLY_PROGRESS = WarTable("guild_war_weekly_progress", WeeklyProgressRow, ("guild_id", "week_key"))
PLAYER_STATE = WarTable("guild_war_player_state", PlayerStateRow, ("player_id",))
BOUNTY = WarTable("guild_war_bounty", BountyRow, ("bounty_id",))
WAR_BATTLE = WarTable("guild_war_battle", WarBattleRow, ("battle_id",))
RIVALRY = WarTable("guild_war_rivalry", RivalryRow, ("guild_id_low", "guild_id_high"))
JIANGHU_RIVAL = WarTable("guild_jianghu_rival_summary", JianghuRivalRow, ("guild_id", "rival_guild_id"))
JIANGHU_RECORD = WarTable("guild_jianghu_grudge_record", JianghuRecordRow, ("guild_id", "battle_id"))
FEUD = WarTable("guild_war_feud", FeudRow, ("feud_id",))
JIANGHU_APPLIED = WarTable("guild_jianghu_grudge_applied", JianghuAppliedRow, ("battle_id",))

WAR_TABLES: tuple[WarTable, ...] = (
    LEYLINE,
    GARRISON,
    WEEKLY_PROGRESS,
    PLAYER_STATE,
    BOUNTY,
    WAR_BATTLE,
    RIVALRY,
    JIANGHU_RIVAL,
    JIANGHU_RECORD,
    FEUD,
    JIANGHU_APPLIED,
)
