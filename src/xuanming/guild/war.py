"""全天帮战对玩家和结算消息的全部操作：总览、姿态、守旗阵、开战、领奖、追杀令、约战、野外查看与结算播报。

规则在 `war_rules`，落库在 `war_repo`，一局怎么分账在 `war_settlement`；这里把它们和匹配服、场景、资产投递、推送接起来。
开战只挑对手、验规则，占人和建房由匹配服一次做完；胜负只认战斗服经匹配服发布的结果事件。
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import time
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, fields
from typing import Protocol as TypingProtocol

from google.protobuf.message import DecodeError, Message

from ..data.config_tables import ConfigTables
from ..protocol import Protocol
from .asset_loop import GuildAssetOpLoop, sync_delivery
from .errors import (
    ERR_GUILD_BUSY_RETRY,
    ERR_GUILD_RANK_TOO_LOW,
    ERR_GUILD_WAR_BOUNTY_ALREADY_ACTIVE,
    ERR_GUILD_WAR_BOUNTY_INVALID_TARGET,
    ERR_GUILD_WAR_BOUNTY_NOT_FOUND,
    ERR_GUILD_WAR_FEUD_INVALID_TARGET,
    ERR_GUILD_WAR_GARRISON_COOLDOWN,
    ERR_GUILD_WAR_LEYLINE_NOT_FOUND,
    ERR_GUILD_WAR_MILESTONE_LOCKED,
    ERR_GUILD_WAR_SAME_GUILD,
    ERR_GUILD_WAR_SERVICE_BUSY,
    ERR_GUILD_WAR_TARGET_IN_BATTLE,
    ERR_GUILD_WAR_TARGET_OFFLINE,
    GuildCannotTargetSelfError,
    GuildIdGenUnavailableError,
    GuildNoPermissionError,
    GuildNotInGuildError,
    GuildRankTooLowError,
    GuildWarRejectedError,
    tip_for_error,
)
from .model import (
    AssetOpRow,
    BATTLE_ACTIVITY_KIND_GUILD_WAR,
    BATTLE_OUTCOME_DRAW,
    BATTLE_OUTCOME_SIDE_A_WIN,
    BATTLE_OUTCOME_SIDE_B_WIN,
    COUNTER_KIND_WAR_BOUNTY_PAYOUT,
    GuildData,
    MATCH_MODE_GUILD_WAR_PVP,
    MATCH_MODE_GUILD_WAR_SIEGE,
    MATCH_MODE_JIANGHU_DUEL,
    ORDER_STATUS_APPLIED,
    PlayerGuild,
    RANK_OFFICER,
    RoleOriginal,
    WarCreditOwedCursor,
    WarOwedConvertStatus,
    day_key,
    next_weekly_reset_ms,
    order_status_view,
    role_rank,
)
from .store import (
    GuildNotifier,
    GuildStoreCore,
    NullGuildNotifier,
    NullOnlineStatusResolver,
    NullPlayerNameResolver,
    OnlineStatusResolver,
    PlayerNameResolver,
)
from .war_lookups import FriendRelations, PlayerDisplayDirectory, PlayerLevels
from .war_repo import WAR_COUNTER_REF_ID, GuildWarRepo, WarOverviewRows
from .war_roster import (
    BOUNTY_GRIEVANCE_WINDOW_MS,
    LevelGate,
    LostBattle,
    PlayerTeam,
    WarPlayer,
    WarRoster,
    attackers_of,
    bounty_grievance,
    bounty_target_tip,
    lost_battle,
    lost_battles,
    recent_enemies,
    resolve_war_roster,
    start_refusal,
    war_self_tip,
    war_target_tip,
    with_teammates,
)
from .war_rows import (
    BountyRow,
    FeudRow,
    GarrisonRow,
    JianghuRecordRow,
    LeylineRow,
    PlayerStateRow,
    WarBattleRow,
)
from .war_rules import (
    ALERT_BOUNTY_COUNTER_KILL,
    ALERT_BOUNTY_RESOLVED,
    ALERT_FEUD_CHALLENGE,
    ALERT_FEUD_ENDED,
    ALERT_FEUD_STARTED,
    ALERT_LEYLINE_CAPTURED,
    ALERT_LEYLINE_RETURNED_UNOWNED,
    ALERT_LEYLINE_UNDER_SIEGE,
    ALERT_PURSUER_ENTERED_MAP,
    ALERT_STREAK_BOUNTY,
    BATTLE_KIND_BOUNTY_HUNT,
    BATTLE_KIND_FIELD_ROAD,
    BATTLE_KIND_GARRISON_SIEGE,
    BATTLE_KIND_LEYLINE_PVP,
    BATTLE_KIND_PANEL_PVP,
    BOUNTY_STATUS_ACTIVE,
    BOUNTY_STATUS_ESCROW_PENDING,
    BattleSummary,
    DIVIDEND_SILVER_PER_SHARE,
    FEUD_ACCEPT_WINDOW_SEC,
    FEUD_COOLDOWN_SEC,
    FEUD_STATUS_ACTIVE,
    FEUD_STATUS_PENDING,
    GuildWarMilestoneConfig,
    LEYLINE_BY_SCENE,
    LEYLINE_GUARDIAN_BATTLE_CONFIG_IDS,
    LEYLINE_SCENE_CONFIG_IDS,
    NO_REWARD,
    TARGET_KIND_BOUNTY,
    TARGET_KIND_FEUD_OPPONENT,
    TARGET_KIND_FIELD_PLAYER,
    TARGET_KIND_LEYLINE_GARRISON,
    TARGET_KIND_LIVE_PLAYER,
    TARGET_KIND_QUICK_AUTO,
    WAR_BOUNTY_TERMINAL_RETENTION_MS,
    WORK_SHARDS,
    WarCreditOwedStats,
    bounty_expiry_refund,
    bounty_huntable,
    bounty_tier_spec,
    claimable_dividend_shares,
    client_war_target_hints,
    feud_settle_at_ms,
    field_target_bounty,
    gold_leyline_for,
    load_guild_war_tables,
    streak_alert,
    streak_jackpot,
)
from .war_settlement import WarBattleFacts, WarSettlement, settle_war_battle
from .war_world import NullWarWorld, PlayerScene, WarWorld

logger = logging.getLogger(__name__)

# RegisterGuildWarGarrisonRequest.action
_GARRISON_REGISTER = 1
_GARRISON_WITHDRAW = 2
_GARRISON_PROMOTE = 3
# 正常养成快照几 KiB；超出说明场景那边的数据异常，不能让它撑大库行和攻旗的开局请求。
_GARRISON_SNAPSHOT_MAX_BYTES = 64 * 1024
_GARRISON_FIGHTERS = 3  # 一局攻旗里守旗阵最多出场几人

_LIVE_TARGET_LIMIT = 24
_FIELD_TARGET_LIMIT = 30
_QUICK_AUTO_CANDIDATES = 3  # 一键开战与约战直打最多连试几名挂牌的人，都打不成就去攻旗
_FORMATION_STATE_TERMINAL = 5

_ESCROW_DEADLINE_MS = 60_000
_SIEGE_ALERT_COOLDOWN_MS = 60_000
_UNDER_SIEGE_SHOW_MS = 120_000

# 目标可能正在一局追杀战里：过期后再等这么久才退赏金，让那一局先结完。
_BOUNTY_EXPIRY_GRACE_MS = 15 * 60_000
_DIVIDEND_PAGE = 100
_EXPIRY_PAGE = 100
_PURGE_LIMIT = 200
_ROUND_INTERVAL_SEC = 10.0
_ROUNDS_PER_MAINTENANCE = 6

_CHANGE_WAR_UPDATED = 15

_NO_GUILD = PlayerGuild()


class WarMatchService(TypingProtocol):
    async def start_guild_war_battle(self, request: Message) -> Message:
        """开一局帮战，返回 StartGuildWarBattleResponse；同一 request_id 重试返回原来那一局。调用失败抛异常。"""
        ...

    async def read_player_teams(self, player_ids: Collection[int]) -> dict[int, PlayerTeam]:
        """这些玩家此刻各自在哪支队伍；没组队的不在结果里。读不到抛异常。"""
        ...


@dataclass(frozen=True, slots=True)
class _Fight:
    """选定的一局：双方上哪些真人、按什么算。攻旗没有守方真人。"""

    battle_kind: int
    attackers: tuple[int, ...]
    defenders: tuple[int, ...] = ()
    defender_guild_id: int = 0
    leyline_id: int = 0
    bounty_id: int = 0
    garrison: tuple[Message, ...] = ()
    guardian_config_id: int = 0  # 没有守旗阵时改打镇守使的副本


@dataclass(frozen=True, slots=True)
class _Challenger:
    """一名挂牌迎战、此刻真能点到的异帮玩家。"""

    state: PlayerStateRow
    guild: PlayerGuild
    battle_id: int


@dataclass(frozen=True, slots=True)
class _Seen:
    """拼总览要用的名字、归属和在场状态，一次查齐。查不到的名字是空串。"""

    names: Mapping[int, str]
    guild_names: Mapping[int, str]
    challengers: Sequence[_Challenger]
    party_sizes: Mapping[int, int]  # 挂牌的人各带着几个人的队伍；匹配服问不到时是空的
    leader_guilds: Mapping[int, PlayerGuild]
    leader_battle_ids: Mapping[int, int]
    players: Mapping[int, WarPlayer]  # 我、追杀榜上的目标和仇敌
    lost: Sequence[LostBattle]  # 近一天里本帮输掉的局
    enemies: Mapping[int, LostBattle]


def _rpc(response: str):
    """业务拒绝和存储故障都换成回包里的提示码。"""

    def wrap(handler):
        @functools.wraps(handler)
        async def call(self: GuildWarManager, *args) -> Message:
            try:
                return await handler(self, *args)
            except Exception as exc:
                return self._msg(response, error_message=tip_for_error(self.protocol, exc))

        return call

    return wrap


class GuildWarManager:
    def __init__(
        self,
        protocol: Protocol,
        store: GuildStoreCore,
        *,
        tables: ConfigTables | None = None,
        player_names: PlayerNameResolver | None = None,
        online_resolver: OnlineStatusResolver | None = None,
        world: WarWorld | None = None,
        match: WarMatchService | None = None,
        player_displays: PlayerDisplayDirectory | None = None,
        friends: FriendRelations | None = None,
        asset_loop: GuildAssetOpLoop | None = None,
        notifier: GuildNotifier | None = None,
        asset_op_lease_ms: int = 10_000,
        clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self.rule, self.milestones = load_guild_war_tables(tables)
        self.repo = GuildWarRepo(store, self.rule)
        self.player_names = player_names or NullPlayerNameResolver()
        self.online_resolver = online_resolver or NullOnlineStatusResolver()
        self.world: WarWorld = world or NullWarWorld()
        self.match = match
        self.levels = PlayerLevels(player_displays, self.rule.min_level, clock_ms)
        self.friends = friends
        self.asset_loop = asset_loop
        self.notifier = notifier or NullGuildNotifier()
        self.asset_op_lease_ms = asset_op_lease_ms
        self.clock_ms = clock_ms
        self._expiry_cursor = (0, 0)

    # -- 总览 ------------------------------------------------------------------------------------------

    @_rpc("GetGuildWarOverviewResponse")
    async def get_overview(self, actor: RoleOriginal) -> Message:
        guild, zone_id = await self._my_guild(actor)
        guild_id, me, now_ms = guild.guild_id, actor.player_id, self.clock_ms()
        feud, ended_feud = await self.repo.current_feud(guild_id, now_ms)
        await self.announce_feud_ended(ended_feud)
        last_feud, next_feud_ms = await self.repo.feud_history(guild_id, now_ms)
        if feud is not None and 0 < feud.ends_at_ms <= now_ms:
            # 到点后要等结算宽限过完才收官：这段时间不再算进行中，但也还发不了新战书。
            next_feud_ms = max(next_feud_ms, feud_settle_at_ms(feud.ends_at_ms))
            feud = None
        leylines = await self.repo.zone_leylines(zone_id, now_ms)
        rows = await self.repo.overview(guild_id, me, zone_id, leylines, now_ms)
        seen = await self._look_up(rows, leylines, guild_id, zone_id, now_ms)
        gold_id, gold_ends_ms = gold_leyline_for(now_ms)
        return self._msg(
            "GetGuildWarOverviewResponse",
            server_time_ms=now_ms,
            week_key=rows.week.week_key,
            next_weekly_reset_ms=next_weekly_reset_ms(now_ms),
            gold_leyline_id=gold_id,
            gold_leyline_ends_at_ms=gold_ends_ms,
            my_stance=self._stance_view(rows.state, rows.bounty_payouts_today),
            banner_honor=self._honor_view(rows, seen, leylines, guild_id),
            leylines=[await self._leyline_view(row, rows, seen, gold_id, now_ms) for row in leylines],
            milestones=[
                self._milestone_view(
                    stone,
                    guild_merit=rows.week.guild_merit,
                    claimed=bool(rows.state.milestone_claimed_mask >> (stone.milestone_id - 1) & 1),
                    earned=rows.week.guild_merit >= stone.required_guild_merit
                    and rows.state.weekly_merit >= self.rule.dividend_min_personal_merit,
                )
                for stone in self.milestones.values()
            ],
            dividend=self._dividend_view(rows.state, rows.week.dividend_pool_count),
            streak_bounties=self._streak_views(rows, seen, guild_id),
            live_targets=self._live_target_views(rows, seen),
            garrison_slots=[self._row_view("GuildWarGarrisonSlotView", row) for row in rows.garrison],
            enemies=self._enemy_views(guild, me, rows, seen),
            bounties=[self._bounty_view(bounty, rows.state, seen, now_ms) for bounty in rows.bounties],
            recent_logs=[self._recent_log_view(row, seen, me) for row in rows.battles],
            active_battle_id=seen.players[me].battle_id,
            contribution_balance=rows.contribution_balance,
            public_bounty_used_today=rows.public_bounties_today,
            public_bounty_daily_limit=self.rule.bounty_public_daily_limit,
            active_feud=feud and self._row_view("GuildWarFeudView", feud),
            next_feud_issue_at_ms=next_feud_ms,
            last_finished_feud=last_feud and self._row_view("GuildWarFeudView", last_feud),
        )

    async def _look_up(
        self, rows: WarOverviewRows, leylines: Sequence[LeylineRow], guild_id: int, zone_id: int, now_ms: int
    ) -> _Seen:
        me, week, first_win = rows.state.player_id, rows.week, rows.first_win
        challengers = await self._open_challengers(rows.challengers, guild_id, me, zone_id)
        challengers = challengers[:_LIVE_TARGET_LIMIT]
        challenger_ids = [challenger.state.player_id for challenger in challengers]
        leader_ids = [state.player_id for state in rows.streak_leaders]
        target_ids = [bounty.target_player_id for bounty in rows.bounties]
        window_start_ms = now_ms - BOUNTY_GRIEVANCE_WINDOW_MS
        lost = lost_battles((row for row in rows.battles if row.finished_at_ms >= window_start_ms), guild_id)
        enemies = recent_enemies(lost)
        return _Seen(
            names=await self._names(
                (
                    *challenger_ids,
                    *leader_ids,
                    *target_ids,
                    week.mvp1_player_id,
                    week.mvp2_player_id,
                    first_win.first_win_player1_id,
                    first_win.first_win_player2_id,
                )
            ),
            guild_names=await self.store.get_guild_names(
                {
                    *rows.rival_guild_ids,
                    *(row.owner_guild_id for row in leylines),
                    *(guild for row in rows.bounties for guild in (row.target_guild_id, row.issuer_guild_id)),
                    *(guild for row in rows.battles for guild in (row.attacker_guild_id, row.defender_guild_id)),
                }
            ),
            challengers=challengers,
            party_sizes=await self._party_sizes(challenger_ids),
            leader_guilds=await self.store.get_guilds_of_players(leader_ids),
            leader_battle_ids=await self._battle_ids(leader_ids),
            players=await self._war_players({me, *target_ids, *enemies}, zone_id, now_ms),
            lost=lost,
            enemies=enemies,
        )

    async def _open_challengers(
        self, states: Sequence[PlayerStateRow], guild_id: int, me: int, zone_id: int
    ) -> list[_Challenger]:
        """挂着「迎战」的人里此刻真能点到的：同区异帮、在线、够等级，先后不变。等级没读到的照列，开战时还要再判。"""
        guilds = await self.store.get_guilds_of_players([state.player_id for state in states])
        same_zone = self.store.merged_zones.same_zone
        rivals = [
            player_id
            for player_id, guild in guilds.items()
            if player_id != me and guild.guild_id != guild_id and same_zone(guild.zone_id, zone_id)
        ]
        online = await self.online_resolver.batch_online(rivals, strict=True)
        present = {player_id for player_id in rivals if online.get(player_id)}
        gates = await self.levels.gates_of(present)
        battle_ids = await self._battle_ids(present)
        return [
            _Challenger(state, guilds[state.player_id], battle_ids[state.player_id])
            for state in states
            if state.player_id in present and gates[state.player_id] is not LevelGate.TOO_LOW
        ]

    async def _party_sizes(self, player_ids: Sequence[int]) -> dict[int, int]:
        """这些人各带着几个人的队伍。问不到时是空的：总览大半用不着匹配服，人数下发 0 表示不知道，不拦整页。"""
        if not player_ids:
            return {}
        try:
            teams = await self._teams_of(player_ids)
        except Exception as exc:
            logger.error("guild war party sizes of open challengers are unknown: %r", exc)
            return {}
        return {pid: len(teams[pid].member_ids) if pid in teams else 1 for pid in player_ids}

    def _stance_view(self, state: PlayerStateRow, bounty_payouts_today: int) -> Message:
        return self._msg(
            "GuildWarStanceView",
            peace_mode=bool(state.peace_mode),
            peace_ready_at_ms=state.peace_ready_at_ms,
            open_challenge=bool(state.open_challenge),
            protect_until_ms=state.protect_until_ms,
            my_streak=state.streak_count,
            my_weekly_merit=state.weekly_merit,
            my_bounty_payouts_today=bounty_payouts_today,
            my_bounty_payout_limit=self.rule.bounty_daily_payout_limit,
            bounty_protect_until_ms=state.bounty_protect_until_ms,
            next_garrison_refresh_ms=_ready_at(
                state.last_garrison_refresh_ms, self.rule.garrison_refresh_cooldown_sec
            ),
            next_track_at_ms=_ready_at(state.last_track_ms, self.rule.track_cooldown_sec),
        )

    def _honor_view(
        self, rows: WarOverviewRows, seen: _Seen, leylines: Sequence[LeylineRow], guild_id: int
    ) -> Message:
        """帮旗上的荣誉：占着哪座灵脉、本周功臣、建帮首胜、宿敌。"""
        week, first_win = rows.week, rows.first_win
        mvps = [player_id for player_id in (week.mvp1_player_id, week.mvp2_player_id) if player_id]
        first_winners = [
            player_id for player_id in (first_win.first_win_player1_id, first_win.first_win_player2_id) if player_id
        ]
        return self._msg(
            "GuildWarBannerHonorView",
            occupied_leyline_id=next((row.leyline_id for row in leylines if row.owner_guild_id == guild_id), 0),
            weekly_mvp_player_ids=mvps,
            weekly_mvps=[seen.names.get(player_id, "") for player_id in mvps],
            first_win_at_ms=first_win.first_win_at_ms,
            first_win_player_ids=first_winners,
            first_win_names=[seen.names.get(player_id, "") for player_id in first_winners],
            rival_guild_ids=rows.rival_guild_ids,
            rival_guild_names=[seen.guild_names.get(rival, "") for rival in rows.rival_guild_ids],
        )

    async def _leyline_view(
        self, row: LeylineRow, rows: WarOverviewRows, seen: _Seen, gold_id: int, now_ms: int
    ) -> Message:
        scene_config_id = LEYLINE_SCENE_CONFIG_IDS[row.leyline_id]
        scene_id, channel_no = await self.world.recommended_channel(row.zone_id, scene_config_id)
        return self._msg(
            "GuildWarLeylineView",
            leyline_id=row.leyline_id,
            scene_config_id=scene_config_id,
            owner_guild_id=row.owner_guild_id,
            owner_guild_name=seen.guild_names.get(row.owner_guild_id, ""),
            banner_hp=row.banner_hp,
            banner_max_hp=self.rule.leyline_max_banner_hp,
            shield_until_ms=row.shield_until_ms,
            # 易主之前响的那次警报是上一个主人的
            under_siege=row.owner_guild_id != 0
            and row.last_siege_alert_ms > row.captured_at_ms
            and now_ms < row.last_siege_alert_ms + _UNDER_SIEGE_SHOW_MS,
            is_gold_leyline=row.leyline_id == gold_id,
            garrison_count=rows.garrison_counts.get(row.owner_guild_id, 0),
            recommended_scene_id=scene_id,
            recommended_channel_no=channel_no,
        )

    def _milestone_view(
        self, stone: GuildWarMilestoneConfig, *, guild_merit: int = 0, claimed: bool, earned: bool = False
    ) -> Message:
        return self._msg(
            "GuildWarMilestoneView",
            milestone_id=stone.milestone_id,
            required_merit=stone.required_guild_merit,
            guild_merit=guild_merit,
            claimed=claimed,
            claimable=earned and not claimed,
            reward_items=[{"item_id": item_id, "count": count} for item_id, count in stone.reward_items],
            reward_silver=stone.reward_silver,
            reward_contribution=stone.reward_contribution,
        )

    def _dividend_view(self, state: PlayerStateRow, produced: int) -> Message:
        return self._msg(
            "GuildWarDividendView",
            claimable_count=claimable_dividend_shares(self.rule, produced, state),
            claimed_this_week=state.dividend_claimed_count,
            guild_produced_this_week=produced,
            weekly_cap=self.rule.dividend_player_weekly_cap,
            guild_weekly_cap=self.rule.dividend_guild_weekly_cap,
            min_personal_merit=self.rule.dividend_min_personal_merit,
        )

    def _streak_views(self, rows: WarOverviewRows, seen: _Seen, guild_id: int) -> list[Message]:
        views = []
        for state in rows.streak_leaders:
            owner = seen.leader_guilds.get(state.player_id, _NO_GUILD)
            jackpot = streak_jackpot(state.streak_count, state.streak_distinct_count)
            if owner.guild_id in (0, guild_id) or jackpot == NO_REWARD:
                continue
            views.append(
                self._msg(
                    "GuildWarStreakBountyView",
                    player_id=state.player_id,
                    player_name=seen.names.get(state.player_id, ""),
                    guild_id=owner.guild_id,
                    guild_name=owner.name,
                    streak=state.streak_count,
                    bonus_contribution=jackpot.contribution,
                    bonus_silver=jackpot.silver,
                    in_battle=bool(seen.leader_battle_ids[state.player_id]),
                    battle_id=seen.leader_battle_ids[state.player_id],
                )
            )
        return views

    def _live_target_views(self, rows: WarOverviewRows, seen: _Seen) -> list[Message]:
        """此刻挂牌迎战的异帮在线玩家。"""
        bounty_ids = {bounty.target_player_id: bounty.bounty_id for bounty in rows.bounties}
        return [
            self._msg(
                "GuildWarLiveTargetView",
                player_id=challenger.state.player_id,
                player_name=seen.names.get(challenger.state.player_id, ""),
                guild_id=challenger.guild.guild_id,
                guild_name=challenger.guild.name,
                party_size=seen.party_sizes.get(challenger.state.player_id, 0),
                streak=challenger.state.streak_count,
                in_battle=bool(challenger.battle_id),
                battle_id=challenger.battle_id,
                is_rival_guild=challenger.guild.guild_id in rows.rival_guild_ids,
                active_bounty_id=bounty_ids.get(challenger.state.player_id, 0),
            )
            for challenger in seen.challengers
        ]

    def _bounty_view(self, bounty: BountyRow, my_state: PlayerStateRow, seen: _Seen, now_ms: int) -> Message:
        target_id = bounty.target_player_id
        myself, target = seen.players[my_state.player_id], seen.players[target_id]
        return self._msg(
            "GuildWarBountyView",
            **self._bounty_fields(bounty),
            target_name=seen.names.get(target_id, ""),
            target_guild_name=seen.guild_names.get(bounty.target_guild_id, ""),
            issuer_guild_name=seen.guild_names.get(bounty.issuer_guild_id, ""),
            last_scene_config_id=target.scene.scene_config_id,
            last_channel_no=target.scene.channel_no,
            target_in_safe_zone=target.scene.in_safe_zone,
            target_online=target.scene.online,
            next_track_at_ms=_ready_at(my_state.last_track_ms, self.rule.track_cooldown_sec),
            can_direct_attack=bounty.status == BOUNTY_STATUS_ACTIVE
            and not war_self_tip(myself)
            and not war_target_tip(TARGET_KIND_BOUNTY, myself, target, now_ms),
        )

    def _bounty_fields(self, bounty: BountyRow) -> dict[str, object]:
        """总览和发单回包都有的追杀令字段。"""
        return {
            "bounty_id": bounty.bounty_id,
            "target_player_id": bounty.target_player_id,
            "target_guild_id": bounty.target_guild_id,
            "issuer_guild_id": bounty.issuer_guild_id,
            "tier": bounty.tier,
            "reward_silver": bounty.escrow_silver,
            "public_board": bool(bounty.public_board),
            "status": bounty.status,
            "counter_kills": bounty.counter_kills,
            "counter_kills_to_tear": self.rule.bounty_counter_kill_tear,
            "expires_at_ms": bounty.expires_at_ms,
        }

    def _recent_log_view(self, row: WarBattleRow, seen: _Seen, me: int) -> Message:
        summary = BattleSummary.decode(row.summary_payload)
        return self._msg(
            "GuildWarRecentLogView",
            battle_id=row.battle_id,
            war_battle_kind=row.war_battle_kind,
            leyline_id=row.leyline_id,
            attacker_guild_id=row.attacker_guild_id,
            attacker_guild_name=summary.attacker_guild_name or seen.guild_names.get(row.attacker_guild_id, ""),
            attacker_player_ids=summary.attacker_ids,
            attacker_names=summary.attacker_names,
            defender_guild_id=row.defender_guild_id,
            defender_guild_name=summary.defender_guild_name or seen.guild_names.get(row.defender_guild_id, ""),
            defender_player_ids=summary.defender_ids,
            defender_names=summary.defender_names,
            outcome=row.outcome,
            rounds=row.total_rounds,
            banner_hp_delta=row.banner_hp_after - row.banner_hp_before,
            bounty_outcome_tag=row.bounty_outcome_tag,
            self_participated=me in summary.attacker_ids or me in summary.defender_ids,
            finished_at_ms=row.finished_at_ms,
        )

    def _enemy_views(self, guild: GuildData, me: int, rows: WarOverviewRows, seen: _Seen) -> list[Message]:
        """近一天里打赢过本帮的人。能不能对他发追杀令在这里先告诉玩家；是不是好友、同一个账号，发布时才核。"""
        wanted = {bounty.target_player_id for bounty in rows.bounties}
        views = []
        for enemy_id, battle in seen.enemies.items():
            blocked_tip_id = bounty_target_tip(seen.players[enemy_id], guild.guild_id)
            if enemy_id in wanted:
                blocked_tip_id = ERR_GUILD_WAR_BOUNTY_ALREADY_ACTIVE
            elif not blocked_tip_id and not _is_officer(guild, me):
                _, beat_me = bounty_grievance(seen.lost, enemy_id, me)
                blocked_tip_id = 0 if beat_me else ERR_GUILD_RANK_TOO_LOW
            views.append(
                self._msg(
                    "GuildWarEnemyView",
                    player_id=enemy_id,
                    player_name=battle.winner.lead_name,
                    guild_id=battle.winner.guild_id,
                    guild_name=seen.guild_names.get(battle.winner.guild_id, ""),
                    victim_player_id=battle.loser.lead_id,
                    victim_name=battle.loser.lead_name,
                    battle_kind=battle.row.war_battle_kind,
                    occurred_at_ms=battle.row.finished_at_ms,
                    can_post_bounty=not blocked_tip_id,
                    blocked_tip_id=blocked_tip_id,
                )
            )
        return views

    # -- 姿态与守旗阵 -----------------------------------------------------------------------------------

    @_rpc("SetGuildWarStanceResponse")
    async def set_stance(self, actor: RoleOriginal, request: Message) -> Message:
        """切换和平 / 战意与挂牌迎战；请求没带的那一项保持不变。"""
        _, zone_id = await self._my_guild(actor)
        me, now_ms = actor.player_id, self.clock_ms()
        # 回包要用的计数先读：姿态改完了再读失败，玩家会以为没切成。
        today = day_key(now_ms)
        payouts = await self.store.get_counter_usage(me, COUNTER_KIND_WAR_BOUNTY_PAYOUT, (today,))
        in_safe_zone = in_battle = False
        if request.set_peace_mode:
            in_safe_zone = (await self.world.player_scene(me, zone_id)).in_safe_zone
            in_battle = await self.world.battle_id_of(me) != 0
        state = await self.repo.set_stance(
            actor,
            zone_id,
            peace_mode=request.set_peace_mode if request.HasField("set_peace_mode") else None,
            open_challenge=request.set_open_challenge if request.HasField("set_open_challenge") else None,
            in_safe_zone=in_safe_zone,
            in_battle=in_battle,
            now_ms=now_ms,
        )
        return self._msg(
            "SetGuildWarStanceResponse",
            my_stance=self._stance_view(state, payouts.get((WAR_COUNTER_REF_ID, today), 0)),
            server_time_ms=now_ms,
        )

    @_rpc("RegisterGuildWarGarrisonResponse")
    async def register_garrison(self, actor: RoleOriginal, request: Message) -> Message:
        guild, zone_id = await self._my_guild(actor)
        target_id, next_refresh_ms = request.target_player_id or actor.player_id, 0
        if request.action == _GARRISON_REGISTER and target_id == actor.player_id:
            entry = await self._capture_garrison(guild.guild_id, zone_id, actor.player_id)
            slots, next_refresh_ms = await self.repo.register_garrison(actor, zone_id, entry, self.clock_ms())
        elif request.action == _GARRISON_WITHDRAW:
            slots = await self.repo.withdraw_garrison(actor, guild.guild_id, target_id)
        elif request.action == _GARRISON_PROMOTE:
            slots = await self.repo.promote_garrison(actor, guild.guild_id, target_id)
        else:
            raise GuildNoPermissionError("garrison action not allowed")
        return self._msg(
            "RegisterGuildWarGarrisonResponse",
            garrison_slots=[self._row_view("GuildWarGarrisonSlotView", row) for row in slots],
            next_refresh_at_ms=next_refresh_ms,
        )

    async def _capture_garrison(self, guild_id: int, zone_id: int, player_id: int) -> GarrisonRow:
        """向玩家所在的场景抓拍他此刻的养成；守旗阵一直用这份快照出战，直到他重新登记。"""
        now_ms = self.clock_ms()
        state = (await self.repo.player_states((player_id,), zone_id, now_ms))[player_id]
        # 冷却中就不去打扰场景；入库的事务里还会在锁内再判一次，那一次才作数。
        if now_ms < _ready_at(state.last_garrison_refresh_ms, self.rule.garrison_refresh_cooldown_sec):
            raise GuildWarRejectedError(ERR_GUILD_WAR_GARRISON_COOLDOWN)
        try:
            captured = await self.world.capture_garrison_snapshot(player_id)
        except Exception as exc:
            logger.error("guild war garrison capture failed player=%d err=%s", player_id, exc)
            raise GuildWarRejectedError(ERR_GUILD_WAR_SERVICE_BUSY) from exc
        if captured is None:
            raise GuildWarRejectedError(ERR_GUILD_BUSY_RETRY)
        if captured.error_message.id:
            raise GuildWarRejectedError(captured.error_message.id)
        snapshot = captured.snapshot
        payload = snapshot.SerializeToString(deterministic=True)
        if snapshot.player_id != player_id or len(payload) > _GARRISON_SNAPSHOT_MAX_BYTES:
            logger.error(
                "guild war garrison snapshot refused player=%d snapshot_player=%d bytes=%d",
                player_id, snapshot.player_id, len(payload),
            )
            raise GuildWarRejectedError(ERR_GUILD_WAR_SERVICE_BUSY)
        lead_pet = snapshot.pets[0] if snapshot.pets else None
        return GarrisonRow(
            guild_id=guild_id,
            player_id=player_id,
            player_name=snapshot.player_name,
            level=snapshot.level,
            appearance_id=snapshot.appearance_id,
            pet_name=lead_pet.pet_name if lead_pet else "",
            pet_table_id=lead_pet.pet_table_id if lead_pet else 0,
            snapshot_payload=payload,
            updated_ms=now_ms,
        )

    # -- 开战 ------------------------------------------------------------------------------------------

    @_rpc("StartGuildWarBattleResponse")
    async def start_battle(self, actor: RoleOriginal, request: Message) -> Message:
        guild, zone_id = await self._my_guild(actor)
        try:
            return await self._start_battle(guild, zone_id, actor.player_id, request)
        except GuildWarRejectedError as refused:
            # 带上是因为谁、他在哪一局：客户端据此点名，或者引导去观战。
            return self._msg(
                "StartGuildWarBattleResponse",
                error_message=tip_for_error(self.protocol, refused),
                offender_player_id=refused.offender_player_id,
                offender_battle_id=refused.offender_battle_id,
            )

    async def _start_battle(self, guild: GuildData, zone_id: int, me: int, request: Message) -> Message:
        """先把双方和各自队友的事实一次读齐，再按参战名单规则（`war_roster`）定谁上场、按什么算。"""
        guild_id, kind, now_ms = guild.guild_id, request.target_kind, self.clock_ms()
        opponent_guild_id = await self._feud_opponent(guild_id, now_ms) if kind == TARGET_KIND_FEUD_OPPONENT else 0
        targets = await self._targets_to_try(request, guild_id, opponent_guild_id, me, zone_id, now_ms)
        try:
            teams = await self._teams_of((*targets, me))
        except Exception as exc:
            # 不知道谁和谁一队就不开局：按单人开，等于把对方一队人拆开打，或者落下自己的队友。
            logger.error("guild war battle refused, teams are unknown player=%d err=%r", me, exc)
            raise GuildWarRejectedError(ERR_GUILD_WAR_SERVICE_BUSY) from exc
        players = await self._war_players(with_teammates((*targets, me), teams), zone_id, now_ms)
        if tip_id := war_self_tip(players[me]):
            raise GuildWarRejectedError(tip_id)

        roster = None
        for target_id in targets:
            try:
                roster = resolve_war_roster(kind, me, target_id, teams, players, now_ms)
                break
            except GuildWarRejectedError:
                # 一键开战与约战直打挨个试到能开的为止，都不行就去攻旗；指名道姓的只有一个目标，不行就回他为什么不行。
                if kind not in (TARGET_KIND_QUICK_AUTO, TARGET_KIND_FEUD_OPPONENT):
                    raise
        leylines = {row.leyline_id: row for row in await self.repo.zone_leylines(zone_id, now_ms)}
        if roster is not None:
            fight = await self._player_fight(roster, guild_id, zone_id, now_ms)
        else:
            # 打守旗阵，或者一键开战、约战直打没有能打的活人。这时才认客户端指定的灵脉，没指定就打当期金脉。
            fight = await self._siege_fight(
                guild_id,
                attackers_of(players, teams.get(me), me, on_site=False),
                leylines,
                request.leyline_id,
                now_ms,
                avoid_own=kind == TARGET_KIND_QUICK_AUTO,
                opponent_guild_id=opponent_guild_id,
            )

        rivals = await self.repo.rivals(guild_id, now_ms) if fight.defender_guild_id else ()
        # 匹配服按「攻方帮会 + 请求号」判重。这个键全帮共用，成员各编各的号会撞，撞上旧号的人开不了战，所以每次都现发。
        request_id = await self._new_id()
        start = self.protocol.message(
            "match.StartGuildWarBattleRequest",
            battle_config_id=fight.guardian_config_id or self.rule.battle_config_id,
            match_mode=MATCH_MODE_GUILD_WAR_PVP if fight.defenders else MATCH_MODE_GUILD_WAR_SIEGE,
            attacker_player_ids=fight.attackers,
            defender_player_ids=fight.defenders,
            ai_defender_snapshots=fight.garrison,
            request_id=request_id,
            activity_context={
                "kind": BATTLE_ACTIVITY_KIND_GUILD_WAR,
                "guild_id": guild_id,
                "initiator_player_id": me,
                "launch_request_id": request_id,
                "guild_war": {
                    "war_battle_kind": fight.battle_kind,
                    "leyline_id": fight.leyline_id,
                    "bounty_id": fight.bounty_id,
                    "attacker_guild_id": guild_id,
                    "defender_guild_id": fight.defender_guild_id,
                    "zone_id": zone_id,
                    "gold_leyline_bonus": fight.leyline_id != 0 and fight.leyline_id == gold_leyline_for(now_ms)[0],
                    "rivalry_bonus": fight.defender_guild_id in rivals,
                    # 名单连同次序一起冻结，结算按它认双方首人。
                    "attacker_player_ids": fight.attackers,
                    "defender_player_ids": fight.defenders,
                },
            },
        )
        war_context = start.activity_context.guild_war
        # shortcut: 协议还没同步到这个字段时不填，战斗服按自己的默认回合算；同步之后删掉这个判断。
        if hasattr(war_context, "frenzy_start_round"):
            war_context.frenzy_start_round = self.rule.frenzy_start_round
        try:
            reply = await self.match.start_guild_war_battle(start)
        except Exception as exc:
            logger.error("guild war battle start failed player=%d request_id=%d err=%s", me, request_id, exc)
            raise GuildWarRejectedError(ERR_GUILD_WAR_SERVICE_BUSY) from exc
        if reply.reject or reply.formation_state == _FORMATION_STATE_TERMINAL:
            refusal = start_refusal(reply, fight.attackers)
            if refusal.tip_id == ERR_GUILD_WAR_SERVICE_BUSY:
                logger.warning(
                    "guild war battle not started player=%d request_id=%d reject=%d formation_state=%d",
                    me, request_id, reply.reject, reply.formation_state,
                )
            raise refusal
        if fight.leyline_id:
            await self._siege_alert(guild, leylines[fight.leyline_id], fight.defender_guild_id, reply.battle_id, now_ms)
        return self._msg(
            "StartGuildWarBattleResponse", battle_id=reply.battle_id, war_battle_kind=fight.battle_kind
        )

    async def _feud_opponent(self, guild_id: int, now_ms: int) -> int:
        """正在和本帮约战的那个帮。没有进行中的约战（没发过、对方还没应，或者已经到点只等收官）就不开局。"""
        feud, ended_feud = await self.repo.current_feud(guild_id, now_ms)
        await self.announce_feud_ended(ended_feud)
        if feud is None or feud.status != FEUD_STATUS_ACTIVE or now_ms >= feud.ends_at_ms:
            raise GuildWarRejectedError(ERR_GUILD_WAR_FEUD_NOT_FOUND)
        return feud.target_guild_id if feud.issuer_guild_id == guild_id else feud.issuer_guild_id

    async def _guild_challengers(self, guild_id: int, zone_id: int, now_ms: int) -> list[PlayerStateRow]:
        """一个帮里挂牌迎战的成员，最近动过的在前。"""
        guild = await self.store.get_guild(guild_id)
        if guild is None:
            return []
        states = await self.repo.player_states([member.player_id for member in guild.members], zone_id, now_ms)
        return sorted(
            (state for state in states.values() if state.open_challenge and not state.peace_mode),
            key=lambda state: (-state.updated_ms, state.player_id),
        )

    async def _targets_to_try(
        self, request: Message, guild_id: int, opponent_guild_id: int, me: int, zone_id: int, now_ms: int
    ) -> tuple[int, ...]:
        """这次开战依次要试的目标：一键开战与约战直打是几名挂牌的人，打守旗阵没有，其余恰好一名。"""
        kind, target_id = request.target_kind, request.target_player_id
        if kind == TARGET_KIND_LEYLINE_GARRISON:
            return ()
        if kind in (TARGET_KIND_QUICK_AUTO, TARGET_KIND_FEUD_OPPONENT):
            if opponent_guild_id:
                # 约战对手按成员去找：从全区最近动过的几十人里挑，人一多就会把他们漏掉。
                states = await self._guild_challengers(opponent_guild_id, zone_id, now_ms)
            else:
                states = await self.repo.open_challengers(zone_id)
            return tuple(
                challenger.state.player_id
                for challenger in await self._open_challengers(states, guild_id, me, zone_id)
                if not challenger.battle_id
                and now_ms >= challenger.state.protect_until_ms
                and opponent_guild_id in (0, challenger.guild.guild_id)
            )[:_QUICK_AUTO_CANDIDATES]
        if kind == TARGET_KIND_BOUNTY:
            _, bounty_id = client_war_target_hints(kind, request.leyline_id, request.bounty_id)
            bounty = await self.repo.bounty(bounty_id)
            if bounty is None or not bounty_huntable(bounty, self.repo.same_zones(zone_id), guild_id, now_ms):
                raise GuildWarRejectedError(ERR_GUILD_WAR_BOUNTY_NOT_FOUND)
            target_id = bounty.target_player_id
        elif kind not in (TARGET_KIND_FIELD_PLAYER, TARGET_KIND_LIVE_PLAYER):
            raise GuildWarRejectedError(ERR_GUILD_WAR_TARGET_OFFLINE)
        if target_id in (0, me):
            raise GuildCannotTargetSelfError()
        return (target_id,)

    async def _teams_of(self, player_ids: Collection[int]) -> dict[int, PlayerTeam]:
        if self.match is None:
            raise RuntimeError("match service is not configured")
        return await self.match.read_player_teams(player_ids)

    async def _war_players(self, player_ids: Collection[int], zone_id: int, now_ms: int) -> dict[int, WarPlayer]:
        """一次读齐这些人的参战事实。等级读不到只记成 UNREAD，由各处按自己的用途处理；别的读不到都抛异常。"""
        guilds = await self.store.get_guilds_of_players(player_ids)
        states = await self.repo.player_states(player_ids, zone_id, now_ms)
        scenes = await self._scenes(player_ids, zone_id)
        battle_ids = await self._battle_ids(player_ids)
        gates = await self.levels.gates_of(player_ids)
        return {
            pid: self._war_player(
                zone_id, guilds.get(pid, _NO_GUILD), gates[pid], states[pid], scenes[pid], battle_ids[pid]
            )
            for pid in player_ids
        }

    def _war_player(
        self,
        zone_id: int,
        guild: PlayerGuild,
        level: LevelGate,
        state: PlayerStateRow = PlayerStateRow(),
        scene: PlayerScene = PlayerScene(),
        battle_id: int = 0,
    ) -> WarPlayer:
        same_zone = self.store.merged_zones.same_zone
        return WarPlayer(
            guild_id=guild.guild_id,
            same_zone=guild.guild_id != 0 and same_zone(guild.zone_id, zone_id),
            level=level,
            peace=bool(state.peace_mode),
            open_challenge=bool(state.open_challenge),
            protect_until_ms=state.protect_until_ms,
            battle_id=battle_id,
            scene=scene,
            # 在别区串门的人站的是别区的灵脉，不是本区这一座。
            leyline_id=LEYLINE_BY_SCENE.get(scene.scene_config_id, 0) if same_zone(scene.zone_id, zone_id) else 0,
        )

    async def _player_fight(self, roster: WarRoster, guild_id: int, zone_id: int, now_ms: int) -> _Fight:
        """和真人打的一局按什么算。被点的人身上有本帮能接的追杀令就顺带结单，从哪个入口点的都一样。"""
        target_id = roster.defenders[0]
        bounty = (await self.repo.active_bounties_on((target_id,), now_ms)).get(target_id)
        bounty_id, _, _ = field_target_bounty(bounty, self.repo.same_zones(zone_id), guild_id, now_ms)
        if bounty_id:
            battle_kind = BATTLE_KIND_BOUNTY_HUNT
        elif not roster.on_site:
            battle_kind = BATTLE_KIND_PANEL_PVP
        else:
            battle_kind = BATTLE_KIND_LEYLINE_PVP if roster.leyline_id else BATTLE_KIND_FIELD_ROAD
        return _Fight(
            battle_kind, roster.attackers, roster.defenders, roster.defender_guild_id, roster.leyline_id, bounty_id
        )

    async def _siege_fight(
        self,
        guild_id: int,
        attackers: tuple[int, ...],
        leylines: dict[int, LeylineRow],
        leyline_id: int,
        now_ms: int,
        *,
        avoid_own: bool,
        opponent_guild_id: int,
    ) -> _Fight:
        gold_id, _ = gold_leyline_for(now_ms)
        if opponent_guild_id:
            # 约战直打只打对手占着的那座，打别家的不计入约战。他们没人挂牌、也没占着灵脉，就是「不在可挑战状态」。
            leyline_id = next((row.leyline_id for row in leylines.values() if row.owner_guild_id == opponent_guild_id), 0)
            if not leyline_id:
                raise GuildWarRejectedError(ERR_GUILD_WAR_TARGET_OFFLINE)
        leyline = leylines.get(leyline_id or gold_id)
        if leyline is None:
            raise GuildWarRejectedError(ERR_GUILD_WAR_LEYLINE_NOT_FOUND)
        if leyline.owner_guild_id == guild_id:
            if not avoid_own:
                raise GuildWarRejectedError(ERR_GUILD_WAR_SAME_GUILD)
            # 一键开战只求马上有架打：想打的那座是自家的就换一座，优先金脉。一个帮最多占一座，总换得到。
            others = [row for row in leylines.values() if row.owner_guild_id != guild_id]
            leyline = min(others, key=lambda row: row.leyline_id != gold_id)
        garrison = await self._garrison_fighters(leyline.owner_guild_id, attackers) if leyline.owner_guild_id else ()
        return _Fight(
            BATTLE_KIND_GARRISON_SIEGE,
            attackers,
            defender_guild_id=leyline.owner_guild_id,
            leyline_id=leyline.leyline_id,
            garrison=garrison,
            guardian_config_id=0 if garrison else LEYLINE_GUARDIAN_BATTLE_CONFIG_IDS[leyline.leyline_id],
        )

    async def _garrison_fighters(self, guild_id: int, attackers: Collection[int]) -> tuple[Message, ...]:
        """按槽号取前几份守旗快照出战。解不开的跳过，由后面的槽位补上，那名成员重新登记即可。"""
        fighters: list[Message] = []
        for row in await self.repo.garrison_snapshots(guild_id):
            if row.player_id in attackers:
                continue
            snapshot = self.protocol.message("BattlePlayerSnapshot")
            with contextlib.suppress(DecodeError):
                snapshot.ParseFromString(row.snapshot_payload)
            if snapshot.player_id != row.player_id:
                logger.error("guild war garrison snapshot unreadable guild=%d player=%d", guild_id, row.player_id)
                continue
            snapshot.team_index, snapshot.ai_controlled = 1, True
            fighters.append(snapshot)
            if len(fighters) == _GARRISON_FIGHTERS:
                break
        return tuple(fighters)

    async def _siege_alert(
        self, guild: GuildData, leyline: LeylineRow, defender_guild_id: int, battle_id: int, now_ms: int
    ) -> None:
        """有人在打灵脉主人时给他们全帮推踢馆警报，一座灵脉一分钟最多一次。"""
        if not leyline.owner_guild_id or leyline.owner_guild_id != defender_guild_id:
            return
        try:
            due = await self.repo.begin_siege_alert(
                leyline.zone_id, leyline.leyline_id, defender_guild_id, _SIEGE_ALERT_COOLDOWN_MS, now_ms
            )
            names = await self.store.get_guild_names((defender_guild_id,)) if due else {}
        except Exception as exc:
            # 局已经开了，警报发不出去不能让开战回失败。
            logger.warning("guild war siege alert skipped battle_id=%d err=%s", battle_id, exc)
            return
        if due:
            await self._alert(
                ALERT_LEYLINE_UNDER_SIEGE,
                guild_ids=(defender_guild_id,),
                leyline_id=leyline.leyline_id,
                scene_config_id=LEYLINE_SCENE_CONFIG_IDS[leyline.leyline_id],
                attacker_guild_id=guild.guild_id,
                attacker_guild_name=guild.name,
                defender_guild_id=defender_guild_id,
                defender_guild_name=names.get(defender_guild_id, ""),
                banner_hp_percent=min(100, leyline.banner_hp * 100 // self.rule.leyline_max_banner_hp),
                battle_id=battle_id,
            )

    # -- 领奖 ------------------------------------------------------------------------------------------

    @_rpc("ClaimGuildWarMilestoneResponse")
    async def claim_milestone(self, actor: RoleOriginal, request: Message) -> Message:
        guild, zone_id = await self._my_guild(actor)
        stone = self.milestones.get(request.milestone_id)
        if stone is None:
            raise GuildWarRejectedError(ERR_GUILD_WAR_MILESTONE_LOCKED)
        payload = self._bundle(silver=stone.reward_silver, items=stone.reward_items)
        op = await self.repo.claim_milestone(
            actor,
            guild.guild_id,
            zone_id,
            stone,
            op_id=await self._new_id() if payload else 0,
            payload=payload,
            lease_until_ms=self._lease_until(),
            now_ms=self.clock_ms(),
        )
        return self._msg(
            "ClaimGuildWarMilestoneResponse",
            milestone=self._milestone_view(stone, claimed=True),
            asset_order_status=await self._deliver_now(op),
        )

    @_rpc("ClaimGuildWarDividendResponse")
    async def claim_dividend(self, actor: RoleOriginal, _request: Message) -> Message:
        guild, zone_id = await self._my_guild(actor)
        claim = await self.repo.claim_dividend(
            actor,
            guild.guild_id,
            zone_id,
            op_id=await self._new_id(),
            encode_shares=lambda shares: self._bundle(silver=shares * DIVIDEND_SILVER_PER_SHARE),
            lease_until_ms=self._lease_until(),
            now_ms=self.clock_ms(),
        )
        return self._msg(
            "ClaimGuildWarDividendResponse",
            claimed_count=claim.shares,
            asset_order_status=await self._deliver_now(claim.op),
            dividend=self._dividend_view(claim.state, claim.pool_count),
        )

    # -- 追杀令 ----------------------------------------------------------------------------------------

    @_rpc("PostGuildWarBountyResponse")
    async def post_bounty(self, actor: RoleOriginal, request: Message) -> Message:
        """只能对近一天里打赢过本帮的人发：受害者本人随时可以，别人要长老以上；好友和同一个账号的角色不行。"""
        guild, zone_id = await self._my_guild(actor)
        me, target_id, now_ms = actor.player_id, request.target_player_id, self.clock_ms()
        tier = bounty_tier_spec(self.rule, request.tier)
        if target_id in (0, me) or tier is None:
            raise GuildWarRejectedError(ERR_GUILD_WAR_BOUNTY_INVALID_TARGET)
        target_guild = (await self.store.get_guilds_of_players((target_id,))).get(target_id, _NO_GUILD)
        gates = await self.levels.gates_of((target_id,))
        if tip_id := bounty_target_tip(self._war_player(zone_id, target_guild, gates[target_id]), guild.guild_id):
            raise GuildWarRejectedError(tip_id)
        battles = await self.repo.lost_battles(guild.guild_id, now_ms - BOUNTY_GRIEVANCE_WINDOW_MS)
        beat_us, beat_me = bounty_grievance(lost_battles(battles, guild.guild_id), target_id, me)
        if not beat_us or await self._are_friends(me, target_id):
            raise GuildWarRejectedError(ERR_GUILD_WAR_BOUNTY_INVALID_TARGET)
        bounty_id = await self._new_id()
        bounty = BountyRow(
            bounty_id=bounty_id,
            zone_id=zone_id,
            issuer_player_id=me,
            issuer_guild_id=guild.guild_id,
            target_player_id=target_id,
            target_guild_id=target_guild.guild_id,
            tier=request.tier,
            escrow_silver=tier.pool_silver,
            escrow_guild_funds=tier.cost_guild_funds,
            public_board=int(request.public_board),
            status=BOUNTY_STATUS_ESCROW_PENDING if tier.cost_silver else BOUNTY_STATUS_ACTIVE,
            escrow_op_id=await self._new_id() if tier.cost_silver else 0,
            created_at_ms=now_ms,
            expires_at_ms=now_ms + self.rule.bounty_ttl_sec * 1000,
            work_shard=bounty_id % WORK_SHARDS,
        )
        escrow = await self.repo.post_bounty(
            actor,
            bounty,
            need_officer=not beat_me,
            escrow_payload=self._bundle(silver=tier.cost_silver),
            escrow_deadline_ms=now_ms + _ESCROW_DEADLINE_MS,
            lease_until_ms=self._lease_until(),
            now_ms=now_ms,
        )
        if escrow is not None:
            await self._deliver_now(escrow)
            # 当场扣款可能已经有结局：回包报库里此刻的状态，不然界面会一直停在「扣款确认中」。
            try:
                bounty = await self.repo.bounty(bounty_id) or bounty
            except Exception as exc:
                logger.warning("guild war bounty re-read failed bounty_id=%d err=%s", bounty_id, exc)
        return self._msg("PostGuildWarBountyResponse", bounty=self._bounty_fields(bounty))

    async def _are_friends(self, player_id: int, other_id: int) -> bool:
        """问不到就不许发：当成「不是好友」，好友之间就能互挂追杀令对刷赏金。"""
        try:
            if self.friends is None:
                raise RuntimeError("friend service is not configured")
            return await self.friends.are_friends(player_id, other_id)
        except Exception as exc:
            logger.error(
                "guild war bounty refused, friendship is unknown player=%d target=%d err=%r", player_id, other_id, exc
            )
            raise GuildWarRejectedError(ERR_GUILD_WAR_SERVICE_BUSY) from exc

    @_rpc("TrackGuildWarBountyResponse")
    async def track_bounty(self, actor: RoleOriginal, request: Message) -> Message:
        """查追杀目标此刻在哪张图哪条线，同时给目标一声预警。"""
        guild, zone_id = await self._my_guild(actor)
        now_ms = self.clock_ms()
        bounty = await self.repo.bounty(request.bounty_id)
        if bounty is None or not bounty_huntable(bounty, self.repo.same_zones(zone_id), guild.guild_id, now_ms):
            raise GuildWarRejectedError(ERR_GUILD_WAR_BOUNTY_NOT_FOUND)
        scene = await self.world.player_scene(bounty.target_player_id, zone_id)  # 先查位置，查不到就不扣冷却
        next_track_ms = await self.repo.mark_tracked(actor, zone_id, now_ms)
        if scene.online and not scene.in_safe_zone:
            await self._alert(
                ALERT_PURSUER_ENTERED_MAP,
                player_ids=(bounty.target_player_id,),
                scene_config_id=scene.scene_config_id,
                channel_no=scene.channel_no,
                attacker_guild_id=guild.guild_id,
                attacker_guild_name=guild.name,
                bounty_id=bounty.bounty_id,
                reward_silver=bounty.escrow_silver,
            )
        return self._msg(
            "TrackGuildWarBountyResponse",
            target_online=scene.online,
            in_safe_zone=scene.in_safe_zone,
            scene_config_id=scene.scene_config_id,
            channel_no=scene.channel_no,
            scene_id=0 if scene.in_safe_zone else scene.scene_id,
            next_track_at_ms=next_track_ms,
        )

    # -- 战报与野外查看 ---------------------------------------------------------------------------------

    @_rpc("GetGuildWarBattleResultResponse")
    async def get_battle_result(self, actor: RoleOriginal, request: Message) -> Message:
        """一局的结算页。参战者按名单定是哪一方；没参战的按所在帮，只看得到本帮入账的资金。"""
        guild, _ = await self._my_guild(actor)
        me, now_ms = actor.player_id, self.clock_ms()
        row = await self.repo.battle(request.battle_id)
        if row is None:
            return self._msg("GetGuildWarBattleResultResponse", battle_id=request.battle_id)
        summary = BattleSummary.decode(row.summary_payload)
        # 「当前连胜」是查看者此刻的连胜，不是这一局刚结束时的。
        state = (await self.repo.player_states((me,), row.zone_id, now_ms))[me]
        gain = self._battle_gain(row, summary, me, guild.guild_id)
        # 本帮输掉的局可以直接对赢方首人发追杀令，和仇敌录同一口径；他此刻在哪个帮、是不是好友，发布时再核。
        lost = lost_battle(row, guild.guild_id)
        candidate_id = lost.winner.lead_id if lost else 0
        return self._msg(
            "GetGuildWarBattleResultResponse",
            settled=True,
            battle_id=row.battle_id,
            war_battle_kind=row.war_battle_kind,
            outcome=row.outcome,
            rounds=row.total_rounds,
            streak_after=state.streak_count,
            diminish_percent=row.diminish_percent,
            leyline_id=row.leyline_id,
            banner_hp_before=row.banner_hp_before,
            banner_hp_after=row.banner_hp_after,
            banner_shielded=bool(row.banner_shielded),
            can_post_bounty=candidate_id != 0
            and now_ms <= row.finished_at_ms + BOUNTY_GRIEVANCE_WINDOW_MS
            and (me in lost.loser.player_ids or _is_officer(guild, me)),
            bounty_candidate_player_id=candidate_id,
            bounty_candidate_name=lost.winner.lead_name if lost else "",
            gold_leyline_bonus=summary.gold_leyline,
            rivalry_bonus=summary.rivalry_bonus,
            feud_bonus=summary.feud_bonus,
            **gain,
        )

    @staticmethod
    def _battle_gain(row: WarBattleRow, summary: BattleSummary, me: int, guild_id: int) -> dict[str, int]:
        """查看者这一局实得的合计。额外奖励横幅只给胜方首人，数额也算进他的合计。"""
        side_guild_id = _side_guild_of(row, summary, me, guild_id)
        if side_guild_id == row.attacker_guild_id:
            side_ids, won = summary.attacker_ids, row.outcome == BATTLE_OUTCOME_SIDE_A_WIN
            base = (row.attacker_contribution, row.attacker_silver, row.attacker_merit)
            funds = row.attacker_funds
        elif side_guild_id and side_guild_id == row.defender_guild_id:
            side_ids, won = summary.defender_ids, row.outcome == BATTLE_OUTCOME_SIDE_B_WIN
            base = (row.defender_contribution, row.defender_silver, row.defender_merit)
            funds = row.defender_funds
        else:
            return {}
        if me not in side_ids:
            return {"guild_funds_gain": funds}
        contribution, silver, merit = (0, 0, 0) if me in summary.no_base_reward_ids else base
        gain = {"guild_funds_gain": funds}
        if won and me == side_ids[0]:
            contribution += row.jackpot_contribution
            silver += row.jackpot_silver
            merit += row.jackpot_merit
            gain["bounty_jackpot_contribution"] = row.jackpot_contribution
            gain["bounty_jackpot_silver"] = row.jackpot_silver
            gain["bounty_outcome_tag"] = row.bounty_outcome_tag
        return gain | {"contribution_gain": contribution, "silver_gain": silver, "merit_gain": merit}

    @_rpc("InspectFieldWarTargetsResponse")
    async def inspect_field_targets(self, actor: RoleOriginal, request: Message) -> Message:
        """野外点人面板：这些玩家的帮会、姿态、连胜，和此刻能不能打。"""
        guild, zone_id = await self._my_guild(actor)
        me, now_ms = actor.player_id, self.clock_ms()
        ids = [
            player_id
            for player_id in dict.fromkeys(request.player_ids[:_FIELD_TARGET_LIMIT])
            if player_id not in (0, me)
        ]
        states = await self.repo.player_states((me, *ids), zone_id, now_ms)
        guilds = await self.store.get_guilds_of_players(ids)
        # 没入帮的和同帮的本来就点不动，不问等级。
        gates = await self.levels.gates_of(
            [me, *(player_id for player_id, other in guilds.items() if other.guild_id != guild.guild_id)]
        )
        rivals = await self.repo.rivals(guild.guild_id, now_ms)
        bounties = await self.repo.active_bounties_on(ids, now_ms)
        names = await self._names(ids)
        battle_ids = await self._battle_ids(ids)
        zones, targets = self.repo.same_zones(zone_id), []
        # 客户端问的就是身边的人，这里按「都在野外同一条分线上」判，不为按钮去读每个人的位置；真点下去时位置和队伍都会再核。
        here = PlayerScene(online=True, scene_id=1)
        my_guild = PlayerGuild(guild.guild_id, guild.name, zone_id)
        myself = self._war_player(zone_id, my_guild, gates[me], states[me], here)
        for player_id in ids:
            state, owner = states[player_id], guilds.get(player_id, _NO_GUILD)
            target = self._war_player(
                zone_id, owner, gates.get(player_id, LevelGate.UNREAD), state, here, battle_ids[player_id]
            )
            # 只有发单帮看得到的追杀令，对别帮的人一律不显示。
            bounty_id, reward_silver, tier = field_target_bounty(
                bounties.get(player_id), zones, guild.guild_id, now_ms
            )
            targets.append(
                self._msg(
                    "FieldWarTargetBrief",
                    player_id=player_id,
                    player_name=names.get(player_id, ""),
                    guild_id=owner.guild_id,
                    guild_name=owner.name,
                    peace_mode=bool(state.peace_mode),
                    protect_until_ms=state.protect_until_ms,
                    streak=state.streak_count,
                    in_battle=bool(battle_ids[player_id]),
                    battle_id=battle_ids[player_id],
                    is_rival_guild=owner.guild_id in rivals,
                    active_bounty_id=bounty_id,
                    active_bounty_reward_silver=reward_silver,
                    active_bounty_tier=tier,
                    can_attack_now=not war_self_tip(myself)
                    and not war_target_tip(TARGET_KIND_FIELD_PLAYER, myself, target, now_ms),
                )
            )
        return self._msg("InspectFieldWarTargetsResponse", targets=targets)

    # -- 约战与恩怨墙 -----------------------------------------------------------------------------------

    @_rpc("IssueGuildWarFeudResponse")
    async def issue_feud(self, actor: RoleOriginal, request: Message) -> Message:
        guild, zone_id = await self._my_guild(actor)
        _require_officer(guild, actor.player_id)
        target_id, now_ms = request.target_guild_id, self.clock_ms()
        target = await self.store.get_guild(target_id) if target_id not in (0, guild.guild_id) else None
        # 别区的帮碰不上面，约了也打不成一场。
        if target is None or not self.store.merged_zones.same_zone(target.zone_id, zone_id):
            raise GuildWarRejectedError(ERR_GUILD_WAR_FEUD_INVALID_TARGET)
        # 到期还没收官的约战先收官，不然它会一直占着位置。
        for guild_id in (guild.guild_id, target_id):
            _, ended_feud = await self.repo.current_feud(guild_id, now_ms)
            await self.announce_feud_ended(ended_feud)
        feud = FeudRow(
            feud_id=await self._new_id(),
            zone_id=zone_id,
            issuer_guild_id=guild.guild_id,
            issuer_guild_name=guild.name,
            target_guild_id=target_id,
            target_guild_name=target.name,
            status=FEUD_STATUS_PENDING,
            created_at_ms=now_ms,
            accept_deadline_ms=now_ms + FEUD_ACCEPT_WINDOW_SEC * 1000,
            updated_ms=now_ms,
        )
        await self.repo.issue_feud(actor, feud, now_ms)
        await self._feud_alert(ALERT_FEUD_CHALLENGE, feud)
        return self._msg(
            "IssueGuildWarFeudResponse",
            feud=self._row_view("GuildWarFeudView", feud),
            next_issue_at_ms=now_ms + FEUD_COOLDOWN_SEC * 1000,
        )

    @_rpc("RespondGuildWarFeudResponse")
    async def respond_feud(self, actor: RoleOriginal, request: Message) -> Message:
        guild, _ = await self._my_guild(actor)
        _require_officer(guild, actor.player_id)
        feud = await self.repo.respond_feud(
            actor, request.feud_id, guild.guild_id, request.accept, self.clock_ms()
        )
        if feud.status == FEUD_STATUS_ACTIVE:
            await self._feud_alert(ALERT_FEUD_STARTED, feud)
        return self._msg("RespondGuildWarFeudResponse", feud=self._row_view("GuildWarFeudView", feud))

    @_rpc("GetGuildJianghuGrudgeWallResponse")
    async def get_jianghu_grudge_wall(self, actor: RoleOriginal) -> Message:
        guild, _ = await self._my_guild(actor)
        rivals, records = await self.repo.jianghu_wall(guild.guild_id)
        return self._msg(
            "GetGuildJianghuGrudgeWallResponse",
            guild_id=guild.guild_id,
            rivals=[self._row_view("GuildJianghuRivalSummaryView", row) for row in rivals],
            recent_records=[self._row_view("GuildJianghuGrudgeRecordView", row) for row in records],
        )

    # -- 结果入账 --------------------------------------------------------------------------------------

    async def record_jianghu_duel_result(self, event: Message) -> bool:
        """把一局生死状记到两帮的恩怨墙上，各记各的视角。早已记过或与帮会无关的返回 False。"""
        duel = event.jianghu_duel_context
        guild_a, guild_b = duel.side_a_guild_id, duel.side_b_guild_id
        mirrored = {
            BATTLE_OUTCOME_SIDE_A_WIN: BATTLE_OUTCOME_SIDE_B_WIN,
            BATTLE_OUTCOME_SIDE_B_WIN: BATTLE_OUTCOME_SIDE_A_WIN,
            BATTLE_OUTCOME_DRAW: BATTLE_OUTCOME_DRAW,
        }
        if (
            event.match_mode != MATCH_MODE_JIANGHU_DUEL
            or not event.battle_id
            or not event.total_rounds
            or event.outcome not in mirrored
            or 0 in (guild_a, guild_b)
            or guild_a == guild_b
        ):
            return False
        common = {
            "battle_id": event.battle_id,
            "writ_tier": duel.writ_tier,
            "team_size": duel.team_size,
            "total_rounds": event.total_rounds,
            "finished_ms": event.finished_at_ms or self.clock_ms(),
        }
        side_a = JianghuRecordRow(
            guild_id=guild_a,
            rival_guild_id=guild_b,
            rival_guild_name=duel.side_b_guild_name,
            outcome_for_guild=event.outcome,
            our_captain_name=duel.challenger_captain_name,
            rival_captain_name=duel.target_captain_name,
            **common,
        )
        side_b = JianghuRecordRow(
            guild_id=guild_b,
            rival_guild_id=guild_a,
            rival_guild_name=duel.side_a_guild_name,
            outcome_for_guild=mirrored[event.outcome],
            our_captain_name=duel.target_captain_name,
            rival_captain_name=duel.challenger_captain_name,
            **common,
        )
        return await self.repo.record_jianghu_duel((side_a, side_b), self.clock_ms())

    async def settle_battle_result(self, event: Message) -> WarSettlement | None:
        """结算一局帮战并播报。抛异常表示什么都没提交，由调用方隔一会儿重投；早已结算过的返回 None。"""
        facts = WarBattleFacts.from_event(event, self.clock_ms())
        if facts is None:
            return None
        names = await self._names(facts.player_ids)
        settled = await settle_war_battle(
            self.repo,
            facts,
            player_names=names,
            encode_silver=lambda silver: self._bundle(silver=silver),
            lease_until_ms=self._lease_until(),
        )
        if settled is None:
            return None
        # 没有人拿着这次的回包，到账由终结推送告诉收款人。
        for op in settled.asset_ops:
            await self._deliver(op)
        await self._announce(settled, names)
        return settled

    async def _announce(self, settled: WarSettlement, names: Mapping[int, str]) -> None:
        facts, plan = settled.facts, settled.plan
        attacker, defender = facts.attacker, facts.defender

        def guild(prefix: str, guild_id: int) -> dict[str, object]:
            return {f"{prefix}_guild_id": guild_id, f"{prefix}_guild_name": plan.guild_names.get(guild_id, "")}

        def player(prefix: str, player_id: int) -> dict[str, object]:
            return {f"{prefix}_player_id": player_id, f"{prefix}_name": names.get(player_id, "")}

        streak, jackpot_silver = streak_alert(
            settled.new_winner_streak, plan.ended_streak, plan.streak_bonus.silver
        )
        if streak:
            winner, loser = (attacker, defender) if attacker.won else (defender, attacker)
            await self._alert(
                ALERT_STREAK_BOUNTY,
                guild_ids=(winner.guild_id, loser.guild_id),
                **guild("attacker", winner.guild_id),
                **guild("defender", loser.guild_id),
                **player("actor", winner.lead_id),
                **player("target", loser.lead_id),
                battle_id=facts.battle_id,
                reward_silver=jackpot_silver,
                streak_count=streak,
            )
        banner = plan.banner
        if banner is not None and banner.owner_after != banner.owner_before:
            await self._alert(
                ALERT_LEYLINE_CAPTURED if banner.captured_by_winner else ALERT_LEYLINE_RETURNED_UNOWNED,
                guild_ids=(attacker.guild_id, banner.owner_before),
                leyline_id=facts.leyline_id,
                scene_config_id=LEYLINE_SCENE_CONFIG_IDS.get(facts.leyline_id, 0),
                **guild("attacker", attacker.guild_id),
                **guild("defender", banner.owner_before),
                battle_id=facts.battle_id,
            )
        bounty = settled.resolution.after
        if bounty is not None:
            still_hunted = bounty.status == BOUNTY_STATUS_ACTIVE
            await self._alert(
                ALERT_BOUNTY_COUNTER_KILL if still_hunted else ALERT_BOUNTY_RESOLVED,
                guild_ids=(bounty.issuer_guild_id, attacker.guild_id, defender.guild_id),
                **guild("attacker", attacker.guild_id),
                **guild("defender", defender.guild_id),
                **player("actor", attacker.lead_id),
                **player("target", defender.lead_id),
                bounty_id=bounty.bounty_id,
                battle_id=facts.battle_id,
                bounty_status=bounty.status,
                counter_kills=bounty.counter_kills,
                counter_kill_tear=self.rule.bounty_counter_kill_tear,
                reward_silver=settled.resolution.escrow_share_silver,
            )
        for side in (attacker, defender):
            if not side.player_ids:
                continue
            try:
                await self.notifier.notify(_CHANGE_WAR_UPDATED, side.guild_id, 0, 0, side.player_ids)
            except Exception as exc:
                logger.warning("guild war update push failed battle_id=%d err=%s", facts.battle_id, exc)

    # -- 后台轮次 --------------------------------------------------------------------------------------

    async def run(self, *, stop_event: asyncio.Event | None = None) -> None:
        """每 10 秒转一批待入账的奖励；每分钟给灵脉结分红、给到期的追杀令收尾，并清掉过了保留期的行。"""
        stop = stop_event or asyncio.Event()
        cursor, rounds = WarCreditOwedCursor(), 0
        while not stop.is_set():
            try:
                cursor, _ = await self.convert_war_credit_owed_round(cursor)
            except Exception:
                logger.exception("guild war owed credit round failed")
            if rounds % _ROUNDS_PER_MAINTENANCE == 0:
                for step in (self.settle_due_dividends, self.expire_due_bounties, self.purge_expired_rows):
                    try:
                        await step()
                    except Exception:
                        logger.exception("guild war maintenance failed step=%s", step.__name__)
            rounds += 1
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), _ROUND_INTERVAL_SEC)

    async def settle_due_dividends(self) -> None:
        """给守满整小时的灵脉结分红。每个副本都跑；没结成的时钟没动，下一轮哪个副本都能补上。"""
        now_ms = self.clock_ms()
        for leyline in await self.repo.due_dividend_leylines(now_ms, _DIVIDEND_PAGE):
            try:
                await self.repo.settle_dividend(leyline, now_ms)
            except Exception:
                logger.exception(
                    "guild war dividend settlement failed zone_id=%d leyline_id=%d", leyline.zone_id, leyline.leyline_id
                )

    async def expire_due_bounties(self) -> int:
        """给过期满 15 分钟的追杀令收尾，把托管的银两或帮会资金退回发单方；返回收掉的张数。"""
        now_ms, closed = self.clock_ms(), 0
        due = await self.repo.due_bounties(now_ms - _BOUNTY_EXPIRY_GRACE_MS, self._expiry_cursor, _EXPIRY_PAGE)
        for bounty in due:
            silver, _ = bounty_expiry_refund(bounty)
            # 发不出号就停在这一张之前，下一轮从它接着来。
            op_id = await self._new_id() if silver else 0
            self._expiry_cursor = (bounty.expires_at_ms, bounty.bounty_id)
            try:
                expiry = await self.repo.expire_bounty(bounty, op_id, self._bundle(silver=silver), now_ms)
            except Exception:
                logger.exception("guild war bounty expiry failed bounty_id=%d", bounty.bounty_id)
                continue
            if expiry is None:
                continue
            closed += 1
            if expiry.abandoned:
                logger.error(
                    "guild war bounty refund abandoned, issuer is gone bounty_id=%d issuer=%d guild=%d",
                    bounty.bounty_id, bounty.issuer_player_id, bounty.issuer_guild_id,
                )
            if expiry.refund_op is not None:
                await self._deliver(expiry.refund_op)
        if len(due) < _EXPIRY_PAGE:
            self._expiry_cursor = (0, 0)
        return closed

    async def purge_expired_rows(self) -> None:
        now_ms = self.clock_ms()
        await self.repo.purge_terminal_bounties(now_ms - WAR_BOUNTY_TERMINAL_RETENTION_MS, _PURGE_LIMIT)
        await self.repo.purge_settled_rows(now_ms, _PURGE_LIMIT)

    async def convert_war_credit_owed_round(
        self,
        after: WarCreditOwedCursor = WarCreditOwedCursor(),
        now_ms: int | None = None,
        *,
        page_size: int = 64,
        max_rows: int = 256,
    ) -> tuple[WarCreditOwedCursor, WarCreditOwedStats]:
        """把当时收不了的奖励转成资产指令，从 `after` 接着翻页；返回下一轮的起点和这一轮的统计。"""
        now_ms = self.clock_ms() if now_ms is None else now_ms
        cursor, stats = after, WarCreditOwedStats()
        waiting: set[int] = set()  # 这一轮已知还收不了的人，跳过他后面的行
        while stats.scanned < max_rows:
            page = await self.store.list_war_credit_owed(cursor, page_size)
            for owed in page:
                stats.scanned += 1
                cursor = owed.cursor()
                if owed.player_id in waiting:
                    continue
                try:
                    status, _ = await self.store.convert_war_credit_owed(owed, now_ms)
                except Exception:
                    stats.failed += 1
                    logger.exception("guild war owed credit conversion failed op_id=%d", owed.op_id)
                    continue
                if status == WarOwedConvertStatus.CONVERTED:
                    stats.converted += 1
                elif status == WarOwedConvertStatus.STILL_FULL:
                    stats.still_full += 1
                    waiting.add(owed.player_id)
                elif status == WarOwedConvertStatus.FROZEN:
                    stats.frozen += 1
                    waiting.add(owed.player_id)
                elif status == WarOwedConvertStatus.ABANDONED:
                    stats.abandoned += 1
                    logger.error(
                        "guild war owed credit abandoned, player removed op_id=%d source_id=%d player=%d",
                        owed.op_id, owed.source_id, owed.player_id,
                    )
                else:
                    stats.gone += 1
            if len(page) < page_size:
                cursor = WarCreditOwedCursor()
                break
        return cursor, stats

    # -- 公用 ------------------------------------------------------------------------------------------

    def _msg(self, name: str, **fields_) -> Message:
        return self.protocol.message("guildpb." + name, **fields_)

    def _row_view(self, name: str, row) -> Message:
        """行里和视图同名的列原样搬过去。"""
        view = self._msg(name)
        for column in fields(row):
            if column.name in view.DESCRIPTOR.fields_by_name:
                setattr(view, column.name, getattr(row, column.name))
        return view

    async def _my_guild(self, actor: RoleOriginal) -> tuple[GuildData, int]:
        """本人所在的帮，和它的帮战归属区；没入帮直接拒绝。"""
        guild = await self.store.get_player_guild(actor.player_id)
        if guild is None:
            raise GuildNotInGuildError()
        return guild, self.store.merged_zones.final_zone(guild.zone_id)

    async def _new_id(self) -> int:
        try:
            return await self.store.allocate_op_id()
        except Exception as exc:
            raise GuildIdGenUnavailableError(f"guild war id allocation failed: {exc}") from exc

    def _lease_until(self) -> int:
        return self.clock_ms() + self.asset_op_lease_ms

    def _bundle(self, *, silver: int = 0, items: Iterable[tuple[int, int]] = ()) -> bytes:
        """资产指令的内容；没有银两也没有物品时是空串。"""
        bundle = self.protocol.message("AssetBundle")
        if silver:
            bundle.currencies.add(currency_type=0, amount=silver)
        for config_id, count in items:
            bundle.items.add(config_id=config_id, count=count)
        return bundle.SerializeToString(deterministic=True)

    async def _deliver(self, op: AssetOpRow) -> None:
        """指令提交之后当场投一次；投不成只记日志，后台循环会接着投。"""
        if self.asset_loop is None:
            return
        try:
            await self.asset_loop.process_one(self.store.op_to_pending(op))
        except Exception as exc:
            logger.warning("guild war asset delivery failed op_id=%d kind=%d err=%s", op.op_id, op.kind, exc)

    async def _deliver_now(self, op: AssetOpRow | None) -> int:
        """玩家请求里的当场投递，返回回包要报的订单状态；没有东西要进背包时就是已到账。"""
        if op is None:
            return ORDER_STATUS_APPLIED
        with sync_delivery():
            await self._deliver(op)
        try:
            op = await self.store.get_asset_op(op.op_id, op.player_id) or op
        except Exception as exc:
            logger.warning("guild war asset op re-read failed op_id=%d err=%s", op.op_id, exc)
        return order_status_view(op.status, op.last_reason, op.reason_tip_id)[0]

    async def _names(self, player_ids: Iterable[int]) -> dict[int, str]:
        return await self.player_names.batch_get_names(sorted({player_id for player_id in player_ids if player_id}))

    async def _battle_ids(self, player_ids: Iterable[int]) -> dict[int, int]:
        ids = tuple(set(player_ids))
        return dict(zip(ids, await asyncio.gather(*map(self.world.battle_id_of, ids)), strict=True))

    async def _scenes(self, player_ids: Iterable[int], zone_id: int) -> dict[int, PlayerScene]:
        ids = tuple(set(player_ids))
        found = await asyncio.gather(*(self.world.player_scene(player_id, zone_id) for player_id in ids))
        return dict(zip(ids, found, strict=True))

    async def announce_feud_ended(self, feud: FeudRow | None) -> None:
        """告诉两帮约战收官了。只有把它写成终局的那一次操作知道，谁写的谁播，漏了就再没有人播。"""
        if feud is not None:
            await self._feud_alert(ALERT_FEUD_ENDED, feud)

    async def _feud_alert(self, kind: int, feud: FeudRow) -> None:
        """战书只告诉被约的帮，开始和收官两帮都告诉。"""
        await self._alert(
            kind,
            guild_ids=(feud.target_guild_id,)
            if kind == ALERT_FEUD_CHALLENGE
            else (feud.issuer_guild_id, feud.target_guild_id),
            attacker_guild_id=feud.issuer_guild_id,
            attacker_guild_name=feud.issuer_guild_name,
            defender_guild_id=feud.target_guild_id,
            defender_guild_name=feud.target_guild_name,
            feud_id=feud.feud_id,
            issuer_wins=feud.issuer_wins,
            target_wins=feud.target_wins,
        )

    async def _alert(
        self, kind: int, *, guild_ids: Iterable[int] = (), player_ids: Iterable[int] = (), **alert_fields
    ) -> None:
        """给这些帮的全体成员和这些玩家推一条帮战警报。推不出去只记日志，不影响已经做完的事。"""
        try:
            recipients = set(player_ids)
            for guild_id in set(guild_ids) - {0}:
                guild = await self.store.get_guild(guild_id)
                if guild is not None:
                    recipients.update(member.player_id for member in guild.members)
            if recipients:
                await self.notifier.notify_war_alert(
                    self._msg("GuildWarAlertS2C", kind=kind, **alert_fields), sorted(recipients)
                )
        except Exception as exc:
            logger.warning("guild war alert push failed kind=%d err=%s", kind, exc)


def _side_guild_of(row: WarBattleRow, summary: BattleSummary, player_id: int, guild_id: int) -> int:
    """查看者算哪一方的帮：参战者按名单，没参战的按他现在所在的帮。"""
    if player_id in summary.attacker_ids:
        return row.attacker_guild_id
    if player_id in summary.defender_ids:
        return row.defender_guild_id
    return guild_id


def _ready_at(last_ms: int, cooldown_sec: int) -> int:
    """冷却结束的时刻；从没用过就是 0。"""
    return last_ms + cooldown_sec * 1000 if last_ms else 0


def _is_officer(guild: GuildData, player_id: int) -> bool:
    member = guild.member(player_id)
    return member is not None and role_rank(member.role) >= RANK_OFFICER


def _require_officer(guild: GuildData, player_id: int) -> None:
    if not _is_officer(guild, player_id):
        raise GuildRankTooLowError()
