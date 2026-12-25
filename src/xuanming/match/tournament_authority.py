"""群仙问道赛权威状态：报名、备战、配对、战果、赛季推进与结算，每个方法一个或几个库事务（对照 Go ``authority/tournament*.go``）。

任何 match 副本都可以处理任何请求，协调全靠库里的行锁与条件写；加锁顺序见 ``tournament_rows.TournamentTx``。
规模上的几条做法：

- 切阶段与结算不在一个事务里改完整季：翻阶段只做有界的事，其余分批扫尾，赛季行记进度，崩了接着做；
- 助威、预测两边人数、已报名队数拆成按玩家取模的 64 片，读时求和，不锁战队行与对局行；
- 积分榜、竞猜榜顺着名次序键的索引读一页，不把整季读出来排序；
- 切淘汰赛与海选配对、挂单靠 256 条配对闸互斥，结算开工与助威、预测靠 256 条观赛闸互斥。
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import replace

from google.protobuf.message import Message

from ..protocol import Protocol
from .errors import (
    ERR_MATCH_TOURNAMENT_ALREADY_CHEERED,
    ERR_MATCH_TOURNAMENT_ALREADY_IN_SQUAD,
    ERR_MATCH_TOURNAMENT_EMBLEM_INVALID,
    ERR_MATCH_TOURNAMENT_INVITE_NOT_FOUND,
    ERR_MATCH_TOURNAMENT_LINEUP_INVALID,
    ERR_MATCH_TOURNAMENT_MATCH_NOT_READY,
    ERR_MATCH_TOURNAMENT_MEMBER_NOT_ENOUGH,
    ERR_MATCH_TOURNAMENT_NOT_CAPTAIN,
    ERR_MATCH_TOURNAMENT_NOT_OPEN,
    ERR_MATCH_TOURNAMENT_PREDICTION_CLOSED,
    ERR_MATCH_TOURNAMENT_PREDICTION_TARGET_INVALID,
    ERR_MATCH_TOURNAMENT_QUALIFIER_LIMIT,
    ERR_MATCH_TOURNAMENT_REWARD_UNAVAILABLE,
    ERR_MATCH_TOURNAMENT_SQUAD_FULL,
    ERR_MATCH_TOURNAMENT_SQUAD_LOCKED,
    ERR_MATCH_TOURNAMENT_SQUAD_NAME_INVALID,
    ERR_MATCH_TOURNAMENT_SQUAD_NOT_FOUND,
    ERR_MATCH_TOURNAMENT_STAGE_CLOSED,
    ERR_MATCH_TOURNAMENT_WARMUP_UNAVAILABLE,
    ERR_TEAM_INVITE_LIMIT,
    ERR_TEAM_MEMBER_NOT_READY,
    ERR_TEAM_PLAYER_NOT_FOUND,
    MatchBusinessError,
    MatchError,
    OriginalRoleError,
)
from .model import CallerIdentity
from .tournament_launch import (
    DEFAULT_INTERMISSION_MS,
    LAUNCH_RETRY_MS,
    Fighters,
    LaunchSpec,
    champion_member_summary,
    load_fighters,
    next_stamp,
    release_launch,
    remove_draft_member,
    squad_members,
)
from .tournament_rows import (
    TALLY_SHARDS,
    CheerRow,
    DuplicateRowError,
    GateRow,
    InviteRow,
    MatchGameRow,
    MatchRow,
    MemberRow,
    PredictionRow,
    PredictorRow,
    RewardRow,
    SeasonRow,
    SquadRow,
    TallyRow,
    TournamentTx,
)
from .tournament_rules import (
    DEFAULT_EMBLEM_ID,
    DELIVERY_CLAIMABLE,
    DELIVERY_CLAIMED,
    INVITE_ACCEPTED,
    INVITE_DECLINED,
    INVITE_PENDING,
    INVITE_VOID,
    MATCH_BYE,
    MATCH_FINISHED,
    MATCH_FORFEIT,
    MATCH_IN_BATTLE,
    MATCH_INTERMISSION,
    MATCH_READY,
    MATCH_WAITING_OPPONENT,
    MILLIS_PER_DAY,
    OUTCOME_DRAW,
    OUTCOME_SIDE_A_WIN,
    OUTCOME_SIDE_B_WIN,
    PHASE_KNOCKOUT,
    PHASE_QUALIFIER,
    PHASE_WARMUP,
    PREDICTION_HIT,
    PREDICTION_MISS,
    PREDICTION_PENDING,
    ROLE_CAPTAIN,
    ROLE_STARTER,
    ROLE_SUBSTITUTE,
    SQUAD_CHAMPION,
    SQUAD_DISBANDED,
    SQUAD_DRAFT,
    SQUAD_ELIMINATED,
    SQUAD_REGISTERED,
    STAGE_KNOCKOUT,
    STAGE_QUALIFIER,
    STAGE_REGISTRATION,
    STAGE_SETTLED,
    KnockoutTieMetrics,
    TournamentCatalog,
    TournamentRewardSpec,
    TournamentRuleSpec,
    best_of_for_knockout,
    classify_highlight_tag,
    compute_knockout_series_honor_bits,
    compute_match_mvp,
    compute_qualifier_honor_bits,
    decode_leyline_sequence,
    decode_lineup,
    draw_leylines_with_bans,
    encode_leyline_sequence,
    encode_lineup,
    final_rank_without_knockout,
    is_valid_emblem_id,
    is_valid_leyline_element,
    knockout_bracket_size,
    leyline_for_game,
    normalize_emblem_id,
    normalize_squad_name,
    prediction_board_key,
    prediction_weight_for_round,
    rank_for_eliminated_round,
    resolve_knockout_draw_winner,
    reward_mail_text,
    seed_pairs,
    standings_key,
    total_knockout_rounds,
)

logger = logging.getLogger(__name__)

PENDING_INVITE_CAP = 20  # 一个人同时至多几张待应答的邀请；总览也只列这么多张，不设上限后来的会把前面的挤没
DEFAULT_INVITE_TTL_SEC = 259_200
BIND_GOLD_CURRENCY_TYPE = 3  # CURRENCY_TYPE_BIND_GOLD，不可交易

# 分片计数的种类
TALLY_CHEER = 1  # subject = squad_id
TALLY_PREDICT_A = 2  # subject = match_id
TALLY_PREDICT_B = 3  # subject = match_id
TALLY_REGISTERED = 4  # subject = season_id
TALLY_CACHE_TTL_SEC = 1.0
TALLY_CACHE_MAX_ENTRIES = 100_000

# 闸的种类与条数
GATE_PAIRING = 1  # 海选配对、挂单 ↔ 切淘汰赛
GATE_SPECTATOR = 2  # 助威、预测 ↔ 结算开工
GATE_STRIPES = 256

BOARD_SIZE = 50
STANDINGS_LIST_CAP = 10_000  # 报名期与海选期的积分榜最多列到第几名：翻页靠 OFFSET，越往后读得越多
SWEEP_BATCH_SIZE = 500  # 扫尾、结算与单场预测结算每个事务处理多少行
SWEEP_BATCHES_PER_CALL = 20  # 每拍每种扫尾至多几批，做不完下一拍接着做
ADVANCE_BUDGET_SEC = 4.0  # 推进赛季一拍里分批的活合计做多久，给后面的释放、换局、配对留出时间

# 结算的三步（赛季行 settle_step）
SETTLE_MEMBERS, SETTLE_CHEERS, SETTLE_PREDICTIONS = 1, 2, 3

NO_SHOW_GRACE_MS = 30_000  # 局间过了开局时刻这么久仍只有一方凑不齐，那一方这一局判负
STALE_READY_MS = 30_000  # READY 这么久还没绑定开打，说明发起开局的副本没走完，按那次就绪释放
FRESH_ENTRY_MS = 2_000  # 整池配对不碰这么久之内刚登记或刷新的等待单，留给按下开始的那次请求当场配
PAIR_POOL_LIMIT = 100  # 一次配对最多看多少张等待单
PAIR_REJECT_LIMIT = 4  # 一张单连续被这么多个对手的复核拒掉就留到下一轮，配对事务数有上界

CLOSED_MATCH_STATES = (MATCH_FINISHED, MATCH_BYE, MATCH_FORFEIT)
LIVE_MATCH_STATES = (MATCH_READY, MATCH_IN_BATTLE)
UNFINISHED_MATCH_STATES = (MATCH_WAITING_OPPONENT, MATCH_READY, MATCH_IN_BATTLE, MATCH_INTERMISSION)


class GamesInFlightError(MatchError):
    """还有对局已就绪、在打或在换阵，阶段先不切换，等它们落定。"""


def _refuse(code: int) -> MatchBusinessError:
    return MatchBusinessError(code)


def _awaiting_rank(stage: int, squad: SquadRow) -> bool:
    """淘汰赛期仍是已报名、却没有种子的队：对阵树已定，它已经出局，只是分批扫尾还没排到它。对外一律按出局处理。"""
    return stage == STAGE_KNOCKOUT and squad.state == SQUAD_REGISTERED and squad.seed_rank == 0


def _entry_stage_open(stage: int, phase: int) -> bool:
    """海选与热身等待单在这个阶段能不能登记、配对：海选只在海选期，热身在报名期与海选期。"""
    return stage == STAGE_QUALIFIER or (phase == PHASE_WARMUP and stage == STAGE_REGISTRATION)


class TallyCache:
    """总览与积分榜读计数的副本内短缓存。

    一个对象的计数要 64 片点查，决赛前几百万人刷对阵树时会成读热点。计数只给人看，发奖与判定都按明细行，晚一两秒可以接受。
    过期的对象只让先到的那一次请求回库，同时到的照旧值返回，否则热门对象一过期，那一瞬间的几千个请求会一起回库。
    """

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._entries: dict[tuple[int, int, int], tuple[int, float]] = {}  # (赛季, 种类, 对象) -> (计数, 过期时刻)

    async def sums(self, tx: TournamentTx, season_id: int, kind: int, subject_ids: Iterable[int]) -> dict[int, int]:
        now = self._clock()
        out: dict[int, int] = {}
        missing = []
        for subject_id in dict.fromkeys(subject_ids):
            key = (season_id, kind, subject_id)
            entry = self._entries.get(key)
            if entry is not None:
                out[subject_id] = entry[0]
                if now < entry[1]:
                    continue
                # 先把旧值续一个周期再回库，这期间来的请求都用旧值；回库失败的只有本次请求
                self._entries[key] = (entry[0], now + TALLY_CACHE_TTL_SEC)
            missing.append(subject_id)
        if not missing:
            return out
        loaded = await tx.tally_sums(season_id, kind, missing)
        if len(self._entries) + len(missing) > TALLY_CACHE_MAX_ENTRIES:
            self._entries = {k: e for k, e in self._entries.items() if now < e[1]}
            if len(self._entries) + len(missing) > TALLY_CACHE_MAX_ENTRIES:
                self._entries.clear()
        for subject_id in missing:
            out[subject_id] = loaded.get(subject_id, 0)
            self._entries[(season_id, kind, subject_id)] = (out[subject_id], now + TALLY_CACHE_TTL_SEC)
        return out


class TournamentAuthority:
    """赛事库事务的唯一入口。业务拒绝抛 ``MatchBusinessError``，库错原样抛出，绝不当成「没有」。"""

    def __init__(
        self,
        store,
        protocol: Protocol,
        catalog: TournamentCatalog,
        *,
        hard_latency_ms: int = 300,
        probe_required: bool = False,
    ) -> None:
        self.store = store
        self.protocol = protocol
        self.catalog = catalog
        self._hard_latency_ms = hard_latency_ms
        self._probe_required = probe_required
        self._intermission_ms = catalog.rule.intermission_seconds * 1000 or DEFAULT_INTERMISSION_MS
        store.tournament_intermission_ms = self._intermission_ms
        self.tallies = TallyCache()
        self.sweep_batch_size = SWEEP_BATCH_SIZE
        self.advance_budget_sec = ADVANCE_BUDGET_SEC

    # -- 共用读写 --------------------------------------------------------------------------------------

    @property
    def rule(self) -> TournamentRuleSpec:
        return self.catalog.rule

    def _run(self, work: Callable[[TournamentTx], Awaitable]) -> Awaitable:
        return self.store.run_tournament_tx(work)

    def _require_open(self) -> None:
        if not self.rule.enabled:
            raise _refuse(ERR_MATCH_TOURNAMENT_NOT_OPEN)

    @staticmethod
    async def _lock_actor(tx: TournamentTx, caller: CallerIdentity) -> None:
        """玩家的每一笔写入都先锁本人的护栏副本，一直持有到提交。

        注销先立墓碑再清他的数据；只在入口核一遍归属，核过之后才提交的那一笔会给已注销的人又留下一行。
        """
        await tx.check_owner(caller.player_id, caller.account, caller.owner_revision)

    async def _latest_season(self, tx: TournamentTx, *, lock: bool = False) -> SeasonRow | None:
        rows = await tx.select(SeasonRow, order=("-season_id",), limit=1, lock=lock)
        return rows[0] if rows else None

    async def _season(self, tx: TournamentTx, stamp: int) -> SeasonRow:
        """当前赛季；一季都没有就开第 1 季。"""
        current = await self._latest_season(tx)
        if current is not None:
            return current
        first = self._new_season(1, stamp)
        try:
            await tx.insert(first)
        except DuplicateRowError:
            return await tx.get(SeasonRow, 1)
        return first

    def _new_season(self, season_id: int, start_ms: int) -> SeasonRow:
        rule = self.rule
        qualifier_ms = start_ms + rule.registration_days * MILLIS_PER_DAY
        knockout_ms = qualifier_ms + rule.qualifier_days * MILLIS_PER_DAY
        settle_ms = knockout_ms + rule.knockout_days * MILLIS_PER_DAY
        return SeasonRow(
            season_id=season_id, season_key=f"ts{season_id}", rule_version=rule.rule_version, stage=STAGE_REGISTRATION,
            registration_start_ms=start_ms, qualifier_start_ms=qualifier_ms, knockout_start_ms=knockout_ms,
            settle_start_ms=settle_ms, end_ms=settle_ms + rule.settle_display_days * MILLIS_PER_DAY,
            battle_team_size=rule.battle_team_size, roster_max_size=rule.roster_max_size, updated_ms=start_ms,
        )

    @staticmethod
    async def _membership(tx: TournamentTx, season_id: int, player_id: int) -> MemberRow | None:
        return await tx.get(MemberRow, season_id, player_id)

    async def _lock_own_squad(self, tx: TournamentTx, season_id: int, player_id: int) -> SquadRow:
        member = await self._membership(tx, season_id, player_id)
        if member is None:
            raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_NOT_FOUND)
        return await tx.get(SquadRow, member.squad_id, lock=True)

    async def _lock_captained_squad(self, tx: TournamentTx, season_id: int, captain_id: int) -> SquadRow:
        squad = await self._lock_own_squad(tx, season_id, captain_id)
        if squad.captain_player_id != captain_id:
            raise _refuse(ERR_MATCH_TOURNAMENT_NOT_CAPTAIN)
        return squad

    @staticmethod
    async def _add_tally(
        tx: TournamentTx, season_id: int, kind: int, subject_id: int, actor_id: int, delta: int, stamp: int
    ) -> None:
        """计数落在发起者玩家 ID 取模的那一片，与它对应的明细在同一事务里改。片行是热点，放在事务最后改。"""
        await tx.add_tally(TallyRow(
            season_id=season_id, tally_kind=kind, subject_id=subject_id, shard_id=actor_id % TALLY_SHARDS,
            tally_count=delta, updated_ms=stamp,
        ))

    @staticmethod
    async def _lock_gate(tx: TournamentTx, season_id: int, kind: int, key: int) -> None:
        """锁 key（战队 ID 或玩家 ID）取模的那一条闸。闸行第一次用到时插上：行不存在时锁不住任何东西。"""
        stripe = key % GATE_STRIPES
        if await tx.get(GateRow, stripe, season_id, kind, lock=True) is None:
            await tx.insert_ignore(GateRow(season_id=season_id, gate_kind=kind, stripe_id=stripe))
            await tx.get(GateRow, stripe, season_id, kind, lock=True)

    @staticmethod
    async def _lock_all_gates(tx: TournamentTx, season_id: int, kind: int) -> None:
        """正在做的事务提交了才拿得到全部条，之后来的锁住自己那一条以后读到新状态就不做。一季每种只做一次。"""
        await tx.insert_ignore(
            *(GateRow(season_id=season_id, gate_kind=kind, stripe_id=stripe) for stripe in range(GATE_STRIPES))
        )
        await tx.select(GateRow, stripe_id__lt=GATE_STRIPES, season_id=season_id, gate_kind=kind, lock=True)

    async def _lock_spectator_gate(self, tx: TournamentTx, season: SeasonRow, player_id: int) -> None:
        """助威、预测落库前锁本人那一条观赛闸，锁住以后重读赛季：阶段变了或结算已开工就不再落。"""
        await self._lock_gate(tx, season.season_id, GATE_SPECTATOR, player_id)
        latest = await tx.get(SeasonRow, season.season_id)
        if latest.stage != season.stage or latest.settle_step > 0:
            raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)

    async def _cheer_window_open(self, tx: TournamentTx, season: SeasonRow) -> bool:
        """本季现在收不收免费助威。助威入口与给客户端的 ``cheer_window_open`` 都只调它。

        报名期、海选期收；淘汰赛期只在办了淘汰赛、结算没开工、对阵树没有一局开打时收：助威猜的是谁进四强，
        开打以后结果渐渐明朗，纪念礼就成了白拿。没有对阵树的赛季没有四强可猜。
        """
        if not self.rule.enabled:
            return False
        if season.stage in (STAGE_REGISTRATION, STAGE_QUALIFIER):
            return True
        if season.stage != STAGE_KNOCKOUT or season.settle_step > 0 or season.knockout_team_count == 0:
            return False
        # 排对阵树时定下的轮空不算开打
        return not await tx.select(
            MatchRow, season_id=season.season_id, phase=PHASE_KNOCKOUT, limit=1,
            state__in=(MATCH_READY, MATCH_IN_BATTLE, MATCH_FINISHED, MATCH_FORFEIT, MATCH_INTERMISSION),
        )

    # -- 视图 ------------------------------------------------------------------------------------------

    def _season_view(self, season: SeasonRow, registered_count: int, cheer_window_open: bool) -> Message:
        rule = self.rule
        view = self.protocol.message(
            "match.TournamentSeasonView",
            season_id=season.season_id,
            season_key=season.season_key,
            rule_version=season.rule_version,
            stage=season.stage,
            enabled=rule.enabled,
            battle_team_size=season.battle_team_size,
            roster_max_size=season.roster_max_size,
            min_level=rule.min_level,
            qualifier_max_matches=rule.qualifier_max_matches,
            participation_min_matches=rule.participation_min_matches,
            knockout_max_teams=rule.knockout_max_teams,
            knockout_team_count=season.knockout_team_count,
            registered_squad_count=registered_count,
            registration_start_ms=season.registration_start_ms,
            qualifier_start_ms=season.qualifier_start_ms,
            knockout_start_ms=season.knockout_start_ms,
            settle_start_ms=season.settle_start_ms,
            end_ms=season.end_ms,
            champion_squad_id=season.champion_squad_id,
            champion_squad_name=season.champion_squad_name,
            champion_member_summary=season.champion_member_summary,
            champion_emblem_id=season.champion_emblem_id,
            third_place_squad_id=season.third_place_squad_id,
            third_place_squad_name=season.third_place_squad_name,
            third_place_emblem_id=season.third_place_emblem_id,
            final_mvp_player_id=season.final_mvp_player_id,
            final_mvp_player_name=season.final_mvp_player_name,
            final_mvp_score=season.final_mvp_score,
            champion_honor_bits=season.champion_honor_bits,
            cheer_window_open=cheer_window_open,
            warmup_spar_enabled=rule.warmup_spar_enabled,
            prediction_enabled=rule.prediction_enabled,
            leyline_ban_enabled=rule.leyline_ban_enabled,
        )
        roster = self.protocol.parse("match.MatchTournamentChampionMembersBlob", season.champion_members_blob)
        for member in roster.members:
            self._fill_member(view.champion_members.add(), member)
        return view

    @staticmethod
    def _fill_member(view: Message, member: MemberRow | Message) -> None:
        for column in (
            "player_id", "player_name", "zone_id", "role", "starter_slot", "joined_ms", "class_id", "gender", "appearance_id",
        ):
            setattr(view, column, getattr(member, column))

    def _squad_view(
        self, squad: SquadRow, members: Iterable[MemberRow] = (), *, stage: int = 0, cheer_count: int = 0
    ) -> Message:
        """战队视图；给了赛季阶段时，等扫尾定名次的队显示为出局。"""
        view = self.protocol.message(
            "match.TournamentSquadView",
            squad_id=squad.squad_id,
            season_id=squad.season_id,
            name=squad.name,
            captain_player_id=squad.captain_player_id,
            state=SQUAD_ELIMINATED if _awaiting_rank(stage, squad) else squad.state,
            member_count=squad.member_count,
            qualifier_points=squad.qualifier_points,
            qualifier_played=squad.qualifier_played,
            qualifier_wins=squad.qualifier_wins,
            qualifier_losses=squad.qualifier_losses,
            qualifier_draws=squad.qualifier_draws,
            seed_rank=squad.seed_rank,
            final_rank=squad.final_rank,
            cheer_count=cheer_count,
            registered_ms=squad.registered_ms,
            emblem_id=self._emblem(squad),
            honor_bits=squad.honor_bits,
        )
        for member in members:
            self._fill_member(view.members.add(), member)
        return view

    @staticmethod
    def _emblem(squad: SquadRow) -> int:
        return squad.emblem_id if is_valid_emblem_id(squad.emblem_id) else DEFAULT_EMBLEM_ID

    # -- 报名期：建队、邀请、退队、阵容、锁定报名 --------------------------------------------------------------

    async def create_squad(
        self, caller: CallerIdentity, player_name: str, zone_id: int, squad_name: str, emblem_id: int, squad_id: int
    ) -> Message:
        """建队（队名已由上层审核；``squad_id`` 在事务外预分配）。"""
        self._require_open()
        display, norm, ok = normalize_squad_name(squad_name)
        if not ok:
            raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_NAME_INVALID)
        emblem, ok = normalize_emblem_id(emblem_id)
        if not ok:
            raise _refuse(ERR_MATCH_TOURNAMENT_EMBLEM_INVALID)

        async def work(tx: TournamentTx) -> Message:
            await self._lock_actor(tx, caller)
            stamp = await tx.now_ms()
            season = await self._season(tx, stamp)
            if season.stage != STAGE_REGISTRATION:
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            # 已在队里的先挡掉，不白插一支队；防一人双队靠成员表主键，下面插成员行撞上就整笔回滚
            if await self._membership(tx, season.season_id, caller.player_id) is not None:
                raise _refuse(ERR_MATCH_TOURNAMENT_ALREADY_IN_SQUAD)
            squad = SquadRow(
                squad_id=squad_id, season_id=season.season_id, name=display, name_norm=norm,
                captain_player_id=caller.player_id, state=SQUAD_DRAFT, member_count=1, updated_ms=stamp, emblem_id=emblem,
            )
            captain = MemberRow(
                season_id=season.season_id, player_id=caller.player_id, squad_id=squad_id, role=ROLE_CAPTAIN,
                starter_slot=1, player_name=player_name, zone_id=zone_id, joined_ms=stamp,
            )
            try:
                await tx.insert(squad)
            except DuplicateRowError:
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_NAME_INVALID) from None
            await self._insert_member(tx, captain)
            return self._squad_view(squad, [captain])

        return await self._run(work)

    @staticmethod
    async def _insert_member(tx: TournamentTx, member: MemberRow) -> None:
        try:
            await tx.insert(member)
        except DuplicateRowError:
            raise _refuse(ERR_MATCH_TOURNAMENT_ALREADY_IN_SQUAD) from None

    async def invite_member(self, caller: CallerIdentity, target_player_id: int, inviter_name: str) -> Message:
        self._require_open()
        captain_id = caller.player_id
        if not target_player_id or target_player_id == captain_id:
            raise _refuse(ERR_MATCH_TOURNAMENT_LINEUP_INVALID)

        async def work(tx: TournamentTx) -> Message:
            # 邀请要在对方名下写一行，两人的护栏一起锁（ID 升序）；对方那把锁也让几个队长同时邀他的数得准（下面的上限）
            for player_id in sorted((captain_id, target_player_id)):
                if player_id == captain_id:
                    await self._lock_actor(tx, caller)
                    continue
                try:
                    await tx.check_owner(target_player_id, "", 0)
                except OriginalRoleError:
                    raise _refuse(ERR_TEAM_PLAYER_NOT_FOUND) from None
            stamp = await tx.now_ms()
            season = await self._season(tx, stamp)
            if season.stage != STAGE_REGISTRATION:
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            squad = await self._lock_captained_squad(tx, season.season_id, captain_id)
            if squad.state != SQUAD_DRAFT:
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_LOCKED)
            if squad.member_count >= season.roster_max_size:
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_FULL)
            if await self._membership(tx, season.season_id, target_player_id) is not None:
                raise _refuse(ERR_MATCH_TOURNAMENT_ALREADY_IN_SQUAD)
            pending = await tx.count(
                InviteRow, invitee_player_id=target_player_id, state=INVITE_PENDING, expires_ms__gt=stamp,
                squad_id__ne=squad.squad_id,
            )
            if pending >= PENDING_INVITE_CAP:
                raise _refuse(ERR_TEAM_INVITE_LIMIT)
            invite = InviteRow(
                squad_id=squad.squad_id, invitee_player_id=target_player_id, season_id=season.season_id,
                inviter_player_id=captain_id, state=INVITE_PENDING, created_ms=stamp,
                expires_ms=stamp + (self.rule.invite_ttl_seconds or DEFAULT_INVITE_TTL_SEC) * 1000,
            )
            # 对方的护栏锁着，同一张邀请不会有别人同时在插
            if await tx.get(InviteRow, squad.squad_id, target_player_id, lock=True) is None:
                await tx.insert(invite)
            else:
                await tx.update(
                    invite, inviter_player_id=captain_id, state=INVITE_PENDING, created_ms=stamp, expires_ms=invite.expires_ms
                )
            return self._invite_view(invite, squad, season, inviter_name)

        return await self._run(work)

    def _invite_view(self, invite: InviteRow, squad: SquadRow, season: SeasonRow, inviter_name: str) -> Message:
        return self.protocol.message(
            "match.TournamentInviteView",
            squad_id=squad.squad_id,
            season_id=invite.season_id,
            squad_name=squad.name,
            inviter_player_id=invite.inviter_player_id,
            inviter_name=inviter_name,
            current_member_count=squad.member_count,
            roster_max_size=season.roster_max_size,
            created_ms=invite.created_ms,
            expires_ms=invite.expires_ms,
        )

    async def respond_invite(
        self, caller: CallerIdentity, player_name: str, zone_id: int, squad_id: int, accept: bool
    ) -> Message | None:
        self._require_open()
        player_id = caller.player_id

        async def work(tx: TournamentTx) -> Message | None:
            # 本人的护栏行还让同一人同时应两队的邀请在这里排队，后到的一边读到已入队
            await self._lock_actor(tx, caller)
            stamp = await tx.now_ms()
            season = await self._season(tx, stamp)
            squad = None
            if accept:
                # 锁序同发邀、报名、解散与切海选：本队 → 邀请。先锁邀请再锁队，会和队长同时重邀或报名互等
                squad = await tx.get(SquadRow, squad_id, lock=True)
                if await self._membership(tx, season.season_id, player_id) is not None:
                    # 先于邀请判：入队时其余邀请已经清掉，再往下会回成「邀请不存在」
                    raise _refuse(ERR_MATCH_TOURNAMENT_ALREADY_IN_SQUAD)
            invite = await tx.get(InviteRow, squad_id, player_id, lock=True)
            if (
                invite is None or invite.season_id != season.season_id
                or invite.state != INVITE_PENDING or invite.expires_ms <= stamp
            ):
                raise _refuse(ERR_MATCH_TOURNAMENT_INVITE_NOT_FOUND)
            if not accept:
                await tx.update(invite, state=INVITE_DECLINED)
                return None
            if season.stage != STAGE_REGISTRATION:
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            if squad is None:
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_NOT_FOUND)
            if squad.state != SQUAD_DRAFT:
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_LOCKED)
            if squad.member_count >= season.roster_max_size:
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_FULL)
            used = {m.starter_slot for m in await squad_members(tx, squad_id)}
            slot = next((s for s in range(1, season.battle_team_size + 1) if s not in used), 0)
            await self._insert_member(tx, MemberRow(
                season_id=season.season_id, player_id=player_id, squad_id=squad_id,
                role=ROLE_STARTER if slot else ROLE_SUBSTITUTE, starter_slot=slot, player_name=player_name,
                zone_id=zone_id, joined_ms=stamp,
            ))
            await tx.update(squad, member_count=squad.member_count + 1, updated_ms=stamp)
            await tx.update(invite, state=INVITE_ACCEPTED)
            await tx.update_where(
                InviteRow, {"state": INVITE_VOID}, invitee_player_id=player_id, season_id=season.season_id,
                state=INVITE_PENDING, squad_id__ne=squad_id,
            )
            return self._squad_view(squad, await squad_members(tx, squad_id))

        return await self._run(work)

    async def leave_squad(self, caller: CallerIdentity, target_player_id: int) -> tuple[bool, Message | None]:
        """退队、队长踢人；最后一人走了就解散。返回 (是否已解散, 踢人时剩下的队)。"""
        self._require_open()
        actor_id = caller.player_id
        target = target_player_id or actor_id

        async def work(tx: TournamentTx) -> tuple[bool, Message | None]:
            await self._lock_actor(tx, caller)
            stamp = await tx.now_ms()
            season = await self._season(tx, stamp)
            if season.stage != STAGE_REGISTRATION:
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            squad = await self._lock_own_squad(tx, season.season_id, actor_id)
            if squad.state != SQUAD_DRAFT:
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_LOCKED)
            if target != actor_id and squad.captain_player_id != actor_id:
                raise _refuse(ERR_MATCH_TOURNAMENT_NOT_CAPTAIN)
            leaving = await self._membership(tx, season.season_id, target)
            if leaving is None or leaving.squad_id != squad.squad_id:
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_NOT_FOUND)
            remaining = await remove_draft_member(tx, squad, target, stamp)
            return not remaining, self._squad_view(squad, remaining) if target != actor_id else None

        return await self._run(work)

    async def update_lineup(self, caller: CallerIdentity, starter_ids: Iterable[int]) -> Message:
        self._require_open()
        starters = [int(pid) for pid in starter_ids]

        async def work(tx: TournamentTx) -> Message:
            await self._lock_actor(tx, caller)
            stamp = await tx.now_ms()
            season = await self._season(tx, stamp)
            if season.stage == STAGE_SETTLED:
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            squad = await self._lock_captained_squad(tx, season.season_id, caller.player_id)
            members = await squad_members(tx, squad.squad_id)
            if (
                len(starters) != season.battle_team_size or len(set(starters)) != len(starters)
                or not set(starters) <= {m.player_id for m in members}
            ):
                raise _refuse(ERR_MATCH_TOURNAMENT_LINEUP_INVALID)
            for member in members:
                slot = starters.index(member.player_id) + 1 if member.player_id in starters else 0
                role = ROLE_CAPTAIN if member.player_id == squad.captain_player_id else ROLE_STARTER if slot else ROLE_SUBSTITUTE
                await tx.update(member, role=role, starter_slot=slot)
            await tx.update(squad, updated_ms=stamp)
            cheers = await tx.tally_sums(squad.season_id, TALLY_CHEER, [squad.squad_id])
            return self._squad_view(
                squad, await squad_members(tx, squad.squad_id), stage=season.stage, cheer_count=cheers.get(squad.squad_id, 0)
            )

        return await self._run(work)

    async def register_squad(self, caller: CallerIdentity) -> Message:
        """队长确认锁定报名，锁定后不再增删队员；已锁定的原样返回。"""
        self._require_open()

        async def work(tx: TournamentTx) -> Message:
            await self._lock_actor(tx, caller)
            stamp = await tx.now_ms()
            season = await self._season(tx, stamp)
            if season.stage != STAGE_REGISTRATION:
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            squad = await self._lock_captained_squad(tx, season.season_id, caller.player_id)
            members = await squad_members(tx, squad.squad_id)
            if squad.state == SQUAD_REGISTERED:
                cheers = await tx.tally_sums(season.season_id, TALLY_CHEER, [squad.squad_id])
                return self._squad_view(squad, members, cheer_count=cheers.get(squad.squad_id, 0))
            if squad.state != SQUAD_DRAFT:
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_LOCKED)
            if squad.member_count < season.battle_team_size:
                raise _refuse(ERR_MATCH_TOURNAMENT_MEMBER_NOT_ENOUGH)
            await tx.update(
                squad, state=SQUAD_REGISTERED, registered_ms=stamp, updated_ms=stamp,
                standings_key=standings_key(
                    squad.qualifier_points, squad.qualifier_wins, squad.qualifier_draws, stamp, season.registration_start_ms
                ),
            )
            await tx.update_where(InviteRow, {"state": INVITE_VOID}, squad_id=squad.squad_id, state=INVITE_PENDING)
            await self._add_tally(
                tx, season.season_id, TALLY_REGISTERED, season.season_id, caller.player_id, 1, stamp
            )
            return self._squad_view(squad, members)

        return await self._run(work)

    # -- 助威 ------------------------------------------------------------------------------------------

    async def cheer_squad(self, caller: CallerIdentity, squad_id: int) -> int:
        """免费为一支战队助威，每人每季一票；返回这支队的助威数。"""
        self._require_open()
        player_id = caller.player_id

        async def work(tx: TournamentTx) -> int:
            await self._lock_actor(tx, caller)
            stamp = await tx.now_ms()
            season = await self._season(tx, stamp)
            await self._lock_spectator_gate(tx, season, player_id)
            if not await self._cheer_window_open(tx, season):
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            # 战队行只读不锁：热门队可能几十万人同时助威，锁它会让他们排成一队，还挡住队长备战与战果落定
            squad = await tx.get(SquadRow, squad_id)
            if (
                squad is None or squad.season_id != season.season_id or squad.state != SQUAD_REGISTERED
                or _awaiting_rank(season.stage, squad)
            ):
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_NOT_FOUND)
            try:
                await tx.insert(CheerRow(
                    season_id=season.season_id, player_id=player_id, squad_id=squad_id, created_ms=stamp
                ))
            except DuplicateRowError:
                raise _refuse(ERR_MATCH_TOURNAMENT_ALREADY_CHEERED) from None
            await self._add_tally(tx, season.season_id, TALLY_CHEER, squad_id, player_id, 1, stamp)
            return (await tx.tally_sums(season.season_id, TALLY_CHEER, [squad_id])).get(squad_id, 0)

        return await self._run(work)

    # -- 总览与积分榜 ------------------------------------------------------------------------------------

    def _match_view(self, match: MatchRow, squads: dict[int, SquadRow], game_battle_ids: Iterable[int] = ()) -> Message:
        game_battle_ids = list(game_battle_ids)
        view = self.protocol.message(
            "match.TournamentMatchView",
            leyline_sequence=decode_leyline_sequence(match.leyline_sequence),
            public_replay_available=(
                self.rule.public_knockout_replay and match.phase == PHASE_KNOCKOUT
                and bool(match.battle_id or game_battle_ids)
                and bool(match.state == MATCH_FINISHED or match.wins_a or match.wins_b)
            ),
            game_battle_ids=game_battle_ids,
            best_of=max(match.best_of, 1),
            current_game_index=max(match.current_game_index, 1),
        )
        for column in (
            "match_id", "season_id", "phase", "round_index", "slot_index", "squad_a_id", "squad_b_id", "ready_a", "ready_b",
            "state", "battle_id", "winner_squad_id", "outcome", "featured_spectate", "scheduled_start_ms", "deadline_ms",
            "finished_ms", "wins_a", "wins_b", "current_leyline_element", "intermission_deadline_ms", "is_third_place",
            "mvp_player_id", "mvp_player_name", "mvp_squad_id", "mvp_score", "mvp_damage", "mvp_healing", "mvp_controls",
            "banned_leyline_a", "banned_leyline_b",
        ):
            setattr(view, column, getattr(match, column))
        for side, squad_id in (("a", match.squad_a_id), ("b", match.squad_b_id)):
            squad = squads.get(squad_id)
            if squad is not None:
                setattr(view, f"squad_{side}_name", squad.name)
                setattr(view, f"squad_{side}_seed", squad.seed_rank)
                setattr(view, f"squad_{side}_emblem_id", self._emblem(squad))
        return view

    @staticmethod
    async def _game_battle_ids(tx: TournamentTx, match_id: int) -> list[int]:
        """各局的战斗号，下标是局序减一；判负没开打的那一局留 0 占位，回放按局序对得上。"""
        ids: list[int] = []
        for game in await tx.select(MatchGameRow, match_id=match_id, battle_id__gt=0, order=("game_index",)):
            ids.extend([0] * (game.game_index - 1 - len(ids)))
            ids.append(game.battle_id)
        return ids

    @staticmethod
    async def _squads_by_id(tx: TournamentTx, squad_ids: Iterable[int]) -> dict[int, SquadRow]:
        wanted = sorted({squad_id for squad_id in squad_ids if squad_id})
        if not wanted:
            return {}
        return {squad.squad_id: squad for squad in await tx.select(SquadRow, squad_id__in=wanted)}

    def _reward_view(self, reward: RewardRow) -> Message:
        view = self.protocol.message(
            "match.TournamentPlayerRewardView",
            reward_id=reward.reward_id,
            season_id=reward.season_id,
            tier_kind=reward.tier_kind,
            tier_id=reward.tier_id,
            final_rank=reward.final_rank,
            gold_amount=reward.gold_amount,
            title_code=reward.title_code,
            badge_code=reward.badge_code,
            delivery_state=reward.delivery_state,
            mail_id=reward.mail_id,
            claimed_ms=reward.claimed_ms,
        )
        for item in self.protocol.parse("mailpb.MailAttachments", reward.attachments).items:
            view.items.add(item_id=item.config_id, count=item.count)
        return view

    def _reward_tier_views(self) -> list[Message]:
        views = []
        for tier in self.catalog.ordered_rewards:
            view = self.protocol.message(
                "match.TournamentRewardTierView",
                tier_id=tier.id,
                tier_kind=tier.tier_kind,
                min_rank=tier.min_rank,
                max_rank=tier.max_rank,
                gold_amount=tier.gold_amount,
                title_code=tier.title_code,
                badge_code=tier.badge_code,
            )
            for item_id, count in tier.items:
                view.items.add(item_id=item_id, count=count)
            views.append(view)
        return views

    async def _registered_count(self, tx: TournamentTx, season_id: int) -> int:
        return (await self.tallies.sums(tx, season_id, TALLY_REGISTERED, [season_id])).get(season_id, 0)

    async def _current_season_view(self, tx: TournamentTx, season: SeasonRow) -> Message:
        return self._season_view(
            season, await self._registered_count(tx, season.season_id), await self._cheer_window_open(tx, season)
        )

    async def overview(self, player_id: int, include_history: bool) -> Message:
        async def work(tx: TournamentTx) -> Message:
            stamp = await tx.now_ms()
            season = await self._season(tx, stamp)
            season_id = season.season_id
            resp = self.protocol.message(
                "match.GetTournamentOverviewResponse",
                current_season=await self._current_season_view(tx, season),
                reward_tiers=self._reward_tier_views(),
                server_time_ms=stamp,
            )

            member = await self._membership(tx, season_id, player_id)
            my_squad = await tx.get(SquadRow, member.squad_id) if member is not None else None
            if my_squad is not None:
                cheers = await self.tallies.sums(tx, season_id, TALLY_CHEER, [my_squad.squad_id])
                resp.my_squad.CopyFrom(self._squad_view(
                    my_squad, await squad_members(tx, my_squad.squad_id), stage=season.stage,
                    cheer_count=cheers[my_squad.squad_id],
                ))

            invites = await tx.select(
                InviteRow, invitee_player_id=player_id, state=INVITE_PENDING, expires_ms__gt=stamp,
                order=("-created_ms",), limit=PENDING_INVITE_CAP,
            )
            inviting = await self._squads_by_id(tx, (i.squad_id for i in invites))
            for invite in invites:
                squad = inviting.get(invite.squad_id)
                if invite.season_id == season_id and squad is not None and squad.state == SQUAD_DRAFT:
                    inviter = await self._membership(tx, season_id, invite.inviter_player_id)
                    resp.pending_invites.append(
                        self._invite_view(invite, squad, season, inviter.player_name if inviter is not None else "")
                    )

            # 我的活跃对局：本队可能在 A 位也可能在 B 位，两边各走一条索引；淘汰赛优先于海选、海选优先于热身
            mine = []
            if member is not None:
                for side in ("squad_a_id", "squad_b_id"):
                    mine += await tx.select(MatchRow, season_id=season_id, state__in=UNFINISHED_MATCH_STATES, **{side: member.squad_id})
            shown = []
            if mine:
                priority = {PHASE_KNOCKOUT: 3, PHASE_QUALIFIER: 2, PHASE_WARMUP: 1}
                shown.append(max(mine, key=lambda m: (priority[m.phase], m.round_index, m.match_id)))
            # 精选观战局只含正式赛：淘汰赛按轮次从后往前，不足 10 场再从在打的海选局里补；海选同时在打的可能上万场，不能整片排序
            featured = await tx.select(
                MatchRow, season_id=season_id, phase=PHASE_KNOCKOUT, state=MATCH_IN_BATTLE,
                order=("-round_index", "slot_index"), limit=10,
            )
            if len(featured) < 10:
                featured += await tx.select(
                    MatchRow, season_id=season_id, phase=PHASE_QUALIFIER, state=MATCH_IN_BATTLE,
                    order=("-match_id",), limit=10 - len(featured),
                )
            squads = await self._squads_by_id(tx, (s for m in shown + featured for s in (m.squad_a_id, m.squad_b_id)))
            views = [self._match_view(m, squads, await self._game_battle_ids(tx, m.match_id)) for m in shown + featured]
            if shown:
                resp.my_active_match.CopyFrom(views.pop(0))
            resp.featured_matches.extend(views)

            cheer = await tx.get(CheerRow, season_id, player_id)
            if cheer is not None:
                resp.my_cheered_squad_id = cheer.squad_id
                cheered = await tx.get(SquadRow, cheer.squad_id)
                resp.my_cheered_squad_name = cheered.name if cheered is not None else ""

            if include_history:
                rewards = await tx.select(RewardRow, player_id=player_id, order=("-season_id", "tier_kind"), limit=50)
                champions = await tx.select(
                    SeasonRow, stage=STAGE_SETTLED, champion_squad_id__gt=0, order=("-season_id",), limit=20
                )
                resp.hall_of_fame.extend(self._season_view(s, 0, False) for s in champions)
            else:
                rewards = await tx.select(RewardRow, player_id=player_id, season_id=season_id, order=("tier_kind",))
            resp.my_rewards.extend(self._reward_view(r) for r in rewards)
            return resp

        return await self._run(work)

    @staticmethod
    def _standings_order(squad: SquadRow) -> tuple:
        """对阵树里的队在积分榜上的次序：冠亚军 → 还在打的按种子 → 已出局的按名次，最后按海选名次序。

        还在打的队名次只会比已出局的好；唯一例外是决赛先于季军战打完，那时还在打的只剩季军战双方，排在冠亚军之后。
        """
        if squad.final_rank in (1, 2):
            band = 0
        elif squad.final_rank == 0 and squad.seed_rank > 0 and squad.state == SQUAD_REGISTERED:
            band = 1
        else:
            band = 2 if squad.final_rank > 0 else 3
        return (
            band, squad.seed_rank if band == 1 else 0, squad.final_rank, -squad.qualifier_points, -squad.qualifier_wins,
            -squad.qualifier_draws, squad.registered_ms, squad.squad_id,
        )

    async def standings(self, player_id: int, season_id: int, page: int, page_size: int) -> Message:
        page_size = min(page_size or 20, 50)
        offset = (min(page or 1, 1 << 20) - 1) * page_size

        async def work(tx: TournamentTx) -> Message:
            stamp = await tx.now_ms()
            season = await tx.get(SeasonRow, season_id) if season_id else await self._season(tx, stamp)
            if season is None:
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_NOT_FOUND)
            sid = season.season_id
            season_view = await self._current_season_view(tx, season)
            knockout = await tx.select(MatchRow, season_id=sid, phase=PHASE_KNOCKOUT, order=("round_index", "slot_index"))
            # 对阵树里的全部战队（至多 16 支）都在第一轮对局的两侧
            bracket = await self._squads_by_id(
                tx, (s for m in knockout if m.round_index == 1 and not m.is_third_place for s in (m.squad_a_id, m.squad_b_id))
            )
            # 每页顺着按名次排的索引读，不读整季再排序
            listed: list[SquadRow] = []
            if season.stage <= STAGE_QUALIFIER:
                total = min(season_view.registered_squad_count, STANDINGS_LIST_CAP)
                if offset < total:
                    listed = await tx.select(
                        SquadRow, season_id=sid, state=SQUAD_REGISTERED, order=("standings_key", "squad_id"),
                        limit=min(page_size, total - offset), offset=offset,
                    )
            else:
                # 先是对阵树里的队，再是树以外定了名次的队：名次从对阵树规模往下连号，按名次区间直接取这一页。
                # 没打满保底场次的队不定名次、不上榜；没办淘汰赛时谁都没有名次，榜上没有人
                ranked = sorted(bracket.values(), key=self._standings_order)
                total = max(season.knockout_ranked_count, len(ranked)) if season.knockout_team_count else len(ranked)
                end = min(offset + page_size, total)
                listed = ranked[offset:end]
                first = max(offset, len(ranked)) + 1
                if first <= end:
                    listed += await tx.select(
                        SquadRow, season_id=sid, final_rank__gte=first, final_rank__lte=end, order=("final_rank", "squad_id")
                    )
            member = await self._membership(tx, sid, player_id)
            my_squad = await tx.get(SquadRow, member.squad_id) if member is not None else None
            if my_squad is not None and my_squad.state in (SQUAD_DRAFT, SQUAD_DISBANDED):
                my_squad = None
            cheers = await self.tallies.sums(
                tx, sid, TALLY_CHEER, [s.squad_id for s in listed + ([my_squad] if my_squad is not None else [])]
            )
            resp = self.protocol.message(
                "match.ListTournamentStandingsResponse", season=season_view, total_squads=total, server_time_ms=stamp
            )
            for squad in listed:
                resp.standings.append(self._squad_view(
                    squad, await squad_members(tx, squad.squad_id), cheer_count=cheers[squad.squad_id]
                ))
            if my_squad is not None:
                resp.my_squad.CopyFrom(self._squad_view(
                    my_squad, await squad_members(tx, my_squad.squad_id), stage=season.stage,
                    cheer_count=cheers[my_squad.squad_id],
                ))

            match_ids = [m.match_id for m in knockout]
            count_a = await self.tallies.sums(tx, sid, TALLY_PREDICT_A, match_ids)
            count_b = await self.tallies.sums(tx, sid, TALLY_PREDICT_B, match_ids)
            picks = {
                p.match_id: p.predicted_squad_id
                for p in (await tx.select(PredictionRow, season_id=sid, player_id=player_id) if knockout else ())
            }
            for match in knockout:
                view = self._match_view(match, bracket, await self._game_battle_ids(tx, match.match_id))
                view.my_predicted_squad_id = picks.get(match.match_id, 0)
                view.predict_count_a = count_a[match.match_id]
                view.predict_count_b = count_b[match.match_id]
                resp.knockout_bracket.append(view)
            return resp

        return await self._run(work)

    # -- 备战：海选与热身挂单、淘汰赛确认就绪 ------------------------------------------------------------------

    @staticmethod
    def _resolve_lineup(members: list[MemberRow], requested: Iterable[int], team_size: int) -> tuple[int, ...]:
        """校验出战阵容；没指定就用已保存的首发，首发不够时按名单次序补齐。"""
        if len(members) < team_size:
            raise _refuse(ERR_MATCH_TOURNAMENT_MEMBER_NOT_ENOUGH)
        lineup = tuple(int(pid) for pid in requested)
        if not lineup:
            starters = tuple(m.player_id for m in members if m.starter_slot)
            lineup = starters if len(starters) >= team_size else tuple(m.player_id for m in members[:team_size])
        if len(lineup) != team_size or len(set(lineup)) != team_size or not set(lineup) <= {m.player_id for m in members}:
            raise _refuse(ERR_MATCH_TOURNAMENT_LINEUP_INVALID)
        return lineup

    async def _fighters(self, tx: TournamentTx, player_ids: Iterable[int], stamp: int) -> Fighters:
        return await load_fighters(
            tx, self.protocol, player_ids, stamp, hard_latency_ms=self._hard_latency_ms, probe_required=self._probe_required
        )

    @staticmethod
    async def _lock_squad_match(
        tx: TournamentTx, season_id: int, phase: int, squad_id: int, states: tuple[int, ...]
    ) -> MatchRow | None:
        """锁住这支队在某一阶段、处于这些状态的那场对局，有几场取轮次最早的。

        队伍可能在 A 位也可能在 B 位，两边各有一条索引，所以逐边查：写成 OR 时优化器可能去翻整季的对局。
        """
        found = []
        for side in ("squad_a_id", "squad_b_id"):
            found += await tx.select(
                MatchRow, season_id=season_id, phase=phase, state__in=states, order=("round_index",), limit=1, lock=True,
                **{side: squad_id},
            )
        return min(found, key=lambda m: m.round_index, default=None)

    async def _match_squads(self, tx: TournamentTx, match: MatchRow, *known: SquadRow) -> dict[int, SquadRow]:
        """给对局视图填队名、种子与队徽；已在手里的队不再读。"""
        squads = {squad.squad_id: squad for squad in known}
        squads.update(await self._squads_by_id(tx, {match.squad_a_id, match.squad_b_id} - squads.keys()))
        return squads

    def _launch_spec(self, match: MatchRow, squads: dict[int, SquadRow], game_battle_ids: Iterable[int] = ()) -> LaunchSpec:
        return LaunchSpec(
            match=match, squad_a=squads[match.squad_a_id], squad_b=squads[match.squad_b_id],
            battle_config_id=self.rule.battle_config_id, skill_ban_slots=self.rule.skill_ban_slots_per_team,
            game_battle_ids=tuple(game_battle_ids),
        )

    def launched_view(self, spec: LaunchSpec, battle_id: int) -> Message:
        """开局成功后回给队长的对局视图：就绪那一刻的对局补上这一局的战斗号。"""
        match = replace(spec.match, battle_id=battle_id, state=MATCH_IN_BATTLE, intermission_deadline_ms=0)
        squads = {squad.squad_id: squad for squad in (spec.squad_a, spec.squad_b)}
        return self._match_view(match, squads, spec.game_battle_ids)

    async def prepare_match(
        self, caller: CallerIdentity, match_id: int, lineup_ids: Iterable[int], new_match_id: int
    ) -> tuple[Message, LaunchSpec | None]:
        """海选登记等待单，或淘汰赛确认备战；双方都就绪、都能开战时转 READY 并返回开局规格。

        海选只登记或刷新本队的等待单，配对由 ``pair_entries`` 锁住两队复核着做。对局已就绪或在打时原样返回，不改阵容。
        """
        self._require_open()
        requested = tuple(lineup_ids)

        async def work(tx: TournamentTx) -> tuple[Message, LaunchSpec | None]:
            await self._lock_actor(tx, caller)
            stamp = await tx.now_ms()
            season = await self._season(tx, stamp)
            if season.stage not in (STAGE_QUALIFIER, STAGE_KNOCKOUT):
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            member = await self._membership(tx, season.season_id, caller.player_id)
            if member is None:
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_NOT_FOUND)
            if season.stage == STAGE_QUALIFIER:
                # 海选挂单先锁配对闸再锁本队，与切淘汰赛互斥：切阶段的事务先锁全部配对闸，它提交前这里拿不到
                await self._lock_gate(tx, season.season_id, GATE_PAIRING, member.squad_id)
            squad = await self._lock_captained_squad(tx, season.season_id, caller.player_id)
            if squad.state != SQUAD_REGISTERED or _awaiting_rank(season.stage, squad):
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            if (await tx.get(SeasonRow, season.season_id)).stage != season.stage:
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)  # 锁本队时切阶段的事务刚提交，让队长按新阶段重来
            lineup = self._resolve_lineup(await squad_members(tx, squad.squad_id), requested, season.battle_team_size)
            if season.stage == STAGE_KNOCKOUT:
                return await self._prepare_knockout(tx, season, squad, match_id, lineup, stamp)
            return await self._prepare_qualifier(tx, season, squad, lineup, new_match_id, stamp), None

        return await self._run(work)

    async def _prepare_knockout(
        self, tx: TournamentTx, season: SeasonRow, squad: SquadRow, match_id: int, lineup: tuple[int, ...], stamp: int
    ) -> tuple[Message, LaunchSpec | None]:
        if match_id:
            match = await tx.get(MatchRow, match_id, lock=True)
        else:
            match = await self._lock_squad_match(
                tx, season.season_id, PHASE_KNOCKOUT, squad.squad_id, UNFINISHED_MATCH_STATES
            )
        if (
            match is None or match.season_id != season.season_id or match.phase != PHASE_KNOCKOUT
            or not match.squad_a_id or not match.squad_b_id or squad.squad_id not in (match.squad_a_id, match.squad_b_id)
        ):
            raise _refuse(ERR_MATCH_TOURNAMENT_MATCH_NOT_READY)
        squads = await self._match_squads(tx, match, squad)
        game_ids = await self._game_battle_ids(tx, match.match_id)
        if match.state in LIVE_MATCH_STATES:
            return self._match_view(match, squads, game_ids), None
        # 过了本场截止的由驱动裁决
        if match.state not in (MATCH_WAITING_OPPONENT, MATCH_INTERMISSION) or 0 < match.deadline_ms <= stamp:
            raise _refuse(ERR_MATCH_TOURNAMENT_MATCH_NOT_READY)
        if squad.squad_id == match.squad_a_id:
            match.lineup_a, match.ready_a = encode_lineup(lineup), True
        else:
            match.lineup_b, match.ready_b = encode_lineup(lineup), True
        side_a, side_b = decode_lineup(match.lineup_a), decode_lineup(match.lineup_b)
        fighters = await self._fighters(tx, side_a + side_b, stamp)
        if not fighters.can_fight(lineup):
            raise _refuse(ERR_TEAM_MEMBER_NOT_READY)
        # 对方先按过就绪、此刻却凑不齐能开战的阵容：撤掉它的就绪，等它回来重新按开始
        match.ready_a = match.ready_a and fighters.can_fight(side_a)
        match.ready_b = match.ready_b and fighters.can_fight(side_b)
        ready = match.ready_a and match.ready_b and fighters.can_fight(side_a, side_b)
        await tx.update(
            match, lineup_a=match.lineup_a, lineup_b=match.lineup_b, ready_a=match.ready_a, ready_b=match.ready_b,
            state=MATCH_READY if ready else match.state,
            intermission_deadline_ms=0 if ready else match.intermission_deadline_ms,
            updated_ms=next_stamp(stamp, match.updated_ms),
        )
        return self._match_view(match, squads, game_ids), self._launch_spec(match, squads, game_ids) if ready else None

    async def _prepare_qualifier(
        self, tx: TournamentTx, season: SeasonRow, squad: SquadRow, lineup: tuple[int, ...], new_match_id: int, stamp: int
    ) -> Message:
        # 已进对阵树（排了种子）或已到淘汰赛开始时刻的队不再登记
        if stamp >= season.knockout_start_ms or squad.seed_rank:
            raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
        if squad.qualifier_played >= self.rule.qualifier_max_matches:
            raise _refuse(ERR_MATCH_TOURNAMENT_QUALIFIER_LIMIT)
        entry = await self._lock_squad_match(
            tx, season.season_id, PHASE_QUALIFIER, squad.squad_id, (MATCH_WAITING_OPPONENT, *LIVE_MATCH_STATES)
        )
        if entry is not None and entry.state in LIVE_MATCH_STATES:
            return self._match_view(entry, await self._match_squads(tx, entry, squad))
        if not (await self._fighters(tx, lineup, stamp)).can_fight(lineup):
            raise _refuse(ERR_TEAM_MEMBER_NOT_READY)
        if entry is not None:
            # updated_ms 变大，正按旧阵容配这张单的配对事务复核时会放弃
            await tx.update(entry, lineup_a=encode_lineup(lineup), updated_ms=next_stamp(stamp, entry.updated_ms))
        else:
            entry = self._new_entry(season, PHASE_QUALIFIER, squad, lineup, new_match_id, stamp)
            entry.round_index = squad.qualifier_played + 1
            await tx.insert(entry)
        return self._match_view(entry, {squad.squad_id: squad})

    @staticmethod
    def _new_entry(
        season: SeasonRow, phase: int, squad: SquadRow, lineup: tuple[int, ...], match_id: int, stamp: int
    ) -> MatchRow:
        return MatchRow(
            match_id=match_id, season_id=season.season_id, phase=phase, round_index=1, squad_a_id=squad.squad_id,
            lineup_a=encode_lineup(lineup), ready_a=True, state=MATCH_WAITING_OPPONENT, scheduled_start_ms=stamp,
            deadline_ms=season.knockout_start_ms, updated_ms=stamp,
        )

    async def prepare_warmup(
        self, caller: CallerIdentity, target_squad_id: int, leyline: int, lineup_ids: Iterable[int], new_match_id: int
    ) -> Message:
        """零积分热身约战：只登记或刷新本队的热身等待单，``squad_b_id`` 记点名的对手（0 是随机池）。"""
        self._require_open()
        if not self.rule.warmup_spar_enabled:
            raise _refuse(ERR_MATCH_TOURNAMENT_WARMUP_UNAVAILABLE)
        requested = tuple(lineup_ids)
        element = leyline if is_valid_leyline_element(leyline) else 0

        async def work(tx: TournamentTx) -> Message:
            await self._lock_actor(tx, caller)
            stamp = await tx.now_ms()
            season = await self._season(tx, stamp)
            season_id = season.season_id
            if not _entry_stage_open(season.stage, PHASE_WARMUP) or stamp >= season.knockout_start_ms:
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            member = await self._membership(tx, season_id, caller.player_id)
            if member is None:
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_NOT_FOUND)
            await self._lock_gate(tx, season_id, GATE_PAIRING, member.squad_id)
            squad = await self._lock_captained_squad(tx, season_id, caller.player_id)
            if squad.state not in (SQUAD_DRAFT, SQUAD_REGISTERED):
                raise _refuse(ERR_MATCH_TOURNAMENT_WARMUP_UNAVAILABLE)
            if not _entry_stage_open((await tx.get(SeasonRow, season_id)).stage, PHASE_WARMUP):
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            if squad.member_count < season.battle_team_size:
                raise _refuse(ERR_MATCH_TOURNAMENT_MEMBER_NOT_ENOUGH)
            if target_squad_id:
                target = await tx.get(SquadRow, target_squad_id)
                if target_squad_id == squad.squad_id or not self._may_warm_up(season, target):
                    raise _refuse(ERR_MATCH_TOURNAMENT_WARMUP_UNAVAILABLE)
            lineup = self._resolve_lineup(await squad_members(tx, squad.squad_id), requested, season.battle_team_size)
            active = await self._lock_squad_match(tx, season_id, PHASE_WARMUP, squad.squad_id, LIVE_MATCH_STATES)
            if active is not None:
                return self._match_view(active, await self._match_squads(tx, active, squad))
            if not (await self._fighters(tx, lineup, stamp)).can_fight(lineup):
                raise _refuse(ERR_TEAM_MEMBER_NOT_READY)
            waiting = await tx.select(
                MatchRow, season_id=season_id, phase=PHASE_WARMUP, squad_a_id=squad.squad_id,
                state=MATCH_WAITING_OPPONENT, limit=1, lock=True,
            )
            if waiting:
                entry = waiting[0]
                await tx.update(
                    entry, squad_b_id=target_squad_id, lineup_a=encode_lineup(lineup), current_leyline_element=element,
                    updated_ms=next_stamp(stamp, entry.updated_ms),
                )
            else:
                entry = self._new_entry(season, PHASE_WARMUP, squad, lineup, new_match_id, stamp)
                entry.squad_b_id, entry.current_leyline_element = target_squad_id, element
                await tx.insert(entry)
            return self._match_view(entry, await self._match_squads(tx, entry, squad))

        return await self._run(work)

    @staticmethod
    def _may_warm_up(season: SeasonRow, squad: SquadRow | None) -> bool:
        return (
            squad is not None and squad.season_id == season.season_id and squad.state in (SQUAD_DRAFT, SQUAD_REGISTERED)
            and squad.member_count >= season.battle_team_size
        )

    async def update_emblem(self, caller: CallerIdentity, emblem_id: int) -> Message:
        self._require_open()
        if not is_valid_emblem_id(emblem_id):
            raise _refuse(ERR_MATCH_TOURNAMENT_EMBLEM_INVALID)

        async def work(tx: TournamentTx) -> Message:
            await self._lock_actor(tx, caller)
            stamp = await tx.now_ms()
            season = await self._season(tx, stamp)
            if season.stage == STAGE_SETTLED:
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            squad = await self._lock_captained_squad(tx, season.season_id, caller.player_id)
            if squad.state == SQUAD_DISBANDED:
                raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_NOT_FOUND)
            await tx.update(squad, emblem_id=emblem_id, updated_ms=stamp)
            cheers = await tx.tally_sums(season.season_id, TALLY_CHEER, [squad.squad_id])
            return self._squad_view(
                squad, await squad_members(tx, squad.squad_id), stage=season.stage, cheer_count=cheers.get(squad.squad_id, 0)
            )

        return await self._run(work)

    # -- 配对：海选与热身 ----------------------------------------------------------------------------------

    async def _waiting_entries(
        self, tx: TournamentTx, season_id: int, phase: int, focus_squad_id: int
    ) -> list[MatchRow]:
        """不加锁读一段等待单，至多 ``PAIR_POOL_LIMIT`` 张。对局号是打散的，与挂单先后无关：

        - 给一支队配：从它那张单的号往后读，到头绕回来。同时按开始的队长各看各的一段，不会都去抢号最小的那几张；
        - 驱动整池兜底与撤离线单：从随机的号读起。总从最小的号读，池子一超过这么多张，后面的单就再也轮不到。

        热身的定向约战另外按队补读点名约它的、以及读到的单里点名约的对手，否则池子大了互相约好的两队可能谁也看不见谁。
        """
        entries: dict[int, MatchRow] = {}

        async def read(**where) -> None:
            for row in await tx.select(
                MatchRow, season_id=season_id, phase=phase, state=MATCH_WAITING_OPPONENT, **where
            ):
                entries.setdefault(row.match_id, row)

        start = random.getrandbits(63)
        if focus_squad_id:
            await read(squad_a_id=focus_squad_id, limit=1)
            if not entries:
                return []
            start = next(iter(entries))
            if phase == PHASE_WARMUP:
                await read(squad_b_id=focus_squad_id, limit=PAIR_POOL_LIMIT)
        named = len(entries)
        await read(match_id__gt=start, order=("match_id",), limit=PAIR_POOL_LIMIT)
        left = PAIR_POOL_LIMIT - (len(entries) - named)
        if left > 0:
            await read(match_id__lte=start, order=("match_id",), limit=left)
        if phase == PHASE_WARMUP:
            targets = {row.squad_b_id for row in entries.values() if row.squad_b_id}
            if targets:
                await read(squad_a_id__in=sorted(targets))
        return list(entries.values())

    @staticmethod
    def _entries_may_pair(phase: int, a: MatchRow, b: MatchRow) -> bool:
        """两张等待单在规则上能不能配：不同队；热身的定向约战只配它点名的那一队。"""
        if a.squad_a_id == b.squad_a_id:
            return False
        return phase != PHASE_WARMUP or (
            a.squad_b_id in (0, b.squad_a_id) and b.squad_b_id in (0, a.squad_a_id)
        )

    async def pair_entries(self, phase: int, focus_squad_id: int = 0) -> list[LaunchSpec]:
        """把等待单两两配成双方都能开战的对局，转 READY 并返回开局规格。

        给了 ``focus_squad_id`` 只给这一队配（队长按下开始时当场配）；不给是驱动的整池兜底。
        在内存里挑对，每一对各开一个事务按锁序复核再写；任何副本都可以调。
        """
        async def read(tx: TournamentTx) -> tuple[SeasonRow | None, int, list[MatchRow], Fighters | None]:
            season = await self._latest_season(tx)
            stamp = await tx.now_ms()
            if season is None or not _entry_stage_open(season.stage, phase) or stamp >= season.knockout_start_ms:
                return None, stamp, [], None
            entries = await self._waiting_entries(tx, season.season_id, phase, focus_squad_id)
            players = [pid for entry in entries for pid in decode_lineup(entry.lineup_a)]
            return season, stamp, entries, await self._fighters(tx, players, stamp)

        season, stamp, entries, fighters = await self._run(read)
        if season is None:
            return []
        pool = [
            entry for entry in entries
            if len(decode_lineup(entry.lineup_a)) == season.battle_team_size
            and fighters.can_fight(decode_lineup(entry.lineup_a))
            # 刚登记或刷新的单：队长正在按开始，由他那次请求当场配对
            and (focus_squad_id or entry.updated_ms + FRESH_ENTRY_MS <= stamp)
        ]
        specs: list[LaunchSpec] = []
        paired: set[int] = set()
        for a in pool:
            if a.match_id in paired or (focus_squad_id and a.squad_a_id != focus_squad_id):
                continue
            rejected = 0
            for b in sorted(pool, key=lambda entry: entry.squad_b_id != a.squad_a_id):  # 点名约 a 的在前
                if (
                    b.match_id in paired or not self._entries_may_pair(phase, a, b)
                    or not fighters.can_fight(decode_lineup(a.lineup_a), decode_lineup(b.lineup_a))
                ):
                    continue
                # 先挂的做主：这一场用它那张单，灵脉也先听它的
                host, guest = sorted((a, b), key=lambda entry: (entry.scheduled_start_ms, entry.match_id))
                spec = await self._pair(season.season_id, phase, host, guest)
                if spec is not None:
                    paired |= {a.match_id, b.match_id}
                    specs.append(spec)
                    break
                rejected += 1
                if rejected >= PAIR_REJECT_LIMIT:
                    break
        return specs

    async def _pair(self, season_id: int, phase: int, host: MatchRow, guest: MatchRow) -> LaunchSpec | None:
        """两张等待单配成一场：先挂的一张转 READY（就绪时刻）、后挂的一张关单。复核不过回空，调用方换下一个对手。"""
        async def work(tx: TournamentTx) -> LaunchSpec | None:
            stamp = await tx.now_ms()
            # 先锁配对闸再读阶段：切淘汰赛锁全部配对闸，它提交以前这里拿不到，拿到以后读到的就是新阶段
            await self._lock_gate(tx, season_id, GATE_PAIRING, min(host.squad_a_id, guest.squad_a_id))
            season = await tx.get(SeasonRow, season_id)
            if stamp >= season.knockout_start_ms or not _entry_stage_open(season.stage, phase):
                return None
            squads = {
                squad_id: await tx.get(SquadRow, squad_id, lock=phase != PHASE_WARMUP)  # 热身不改战队行，只读不锁
                for squad_id in sorted((host.squad_a_id, guest.squad_a_id))
            }
            rows = {}
            for seen in sorted((host, guest), key=lambda entry: entry.match_id):
                row = rows[seen.match_id] = await tx.get(MatchRow, seen.match_id, lock=True)
                if (
                    row is None or row.state != MATCH_WAITING_OPPONENT or row.updated_ms != seen.updated_ms
                    or row.squad_a_id != seen.squad_a_id or row.squad_b_id != seen.squad_b_id
                ):
                    return None
            if not await self._squads_may_pair(tx, season, phase, *squads.values()):
                return None
            match, other = rows[host.match_id], rows[guest.match_id]
            await tx.update(
                match, squad_b_id=other.squad_a_id, lineup_b=other.lineup_a, ready_b=True, state=MATCH_READY,
                current_leyline_element=match.current_leyline_element or other.current_leyline_element,
                updated_ms=next_stamp(stamp, match.updated_ms),
            )
            await tx.update(
                other, state=MATCH_FORFEIT, finished_ms=stamp, updated_ms=next_stamp(stamp, other.updated_ms)
            )
            return self._launch_spec(match, squads)

        return await self._run(work)

    async def _squads_may_pair(
        self, tx: TournamentTx, season: SeasonRow, phase: int, a: SquadRow | None, b: SquadRow | None
    ) -> bool:
        """取到两队以后复核这一对能不能开打。海选还要没满场、交手没到上限（全服已报名不超过 4 队时 2 场，否则 1 场）。"""
        if phase == PHASE_WARMUP:
            return self._may_warm_up(season, a) and self._may_warm_up(season, b)
        for squad in (a, b):
            if (
                squad is None or squad.season_id != season.season_id or squad.state != SQUAD_REGISTERED
                or squad.seed_rank or squad.qualifier_played >= self.rule.qualifier_max_matches
            ):
                return False
        # 只数到 5：要的只是全服已报名是否不超过 4 队
        registered = await tx.select(SquadRow, season_id=season.season_id, state=SQUAD_REGISTERED, limit=5)
        met = 0
        for left, right in ((a, b), (b, a)):
            met += await tx.count(
                MatchRow, season_id=season.season_id, squad_a_id=left.squad_id, squad_b_id=right.squad_id,
                phase=PHASE_QUALIFIER, state__in=(MATCH_READY, MATCH_IN_BATTLE, MATCH_FINISHED, MATCH_FORFEIT),
            )
        return met < (2 if len(registered) <= 4 else 1)

    async def withdraw_offline_entries(self) -> None:
        """撤掉阵容里有人探测已过期（离线超过探测有效期）的等待单：不撤的话它们占着配对看的那一段却永远配不上。"""
        if not self._probe_required:
            return
        for phase in (PHASE_QUALIFIER, PHASE_WARMUP):
            async def work(tx: TournamentTx, phase=phase) -> None:
                season = await self._latest_season(tx)
                if season is None or season.stage not in (STAGE_REGISTRATION, STAGE_QUALIFIER):
                    return
                stamp = await tx.now_ms()
                entries = await self._waiting_entries(tx, season.season_id, phase, 0)
                fighters = await self._fighters(tx, [p for e in entries for p in decode_lineup(e.lineup_a)], stamp)
                for entry in sorted(entries, key=lambda e: e.match_id):
                    if not fighters.probed(decode_lineup(entry.lineup_a)):
                        # 条件写：队长刚刷新过的单不动
                        await tx.update_where(
                            MatchRow,
                            {"state": MATCH_FORFEIT, "finished_ms": stamp, "updated_ms": next_stamp(stamp, entry.updated_ms)},
                            match_id=entry.match_id, state=MATCH_WAITING_OPPONENT, updated_ms=entry.updated_ms,
                        )

            await self._run(work)

    async def release_launch(self, spec: LaunchSpec, culprits: Iterable[int] = ()) -> None:
        """这次就绪没开出局，按就绪时刻退回；``culprits`` 是确认不在线或在别处的人。"""
        await self._run(lambda tx: release_launch(tx, spec.match.match_id, spec.ready_ms, self._intermission_ms, culprits))

    async def release_stale_launches(self) -> None:
        """就绪超过 30 秒仍没绑定开打的按那次就绪释放。那次开局若之后才走到成局事务，绑定时对不上就绪时刻，整笔回滚。"""
        async def stale(tx: TournamentTx) -> list[MatchRow]:
            season = await self._latest_season(tx)
            if season is None:
                return []
            return await tx.select(
                MatchRow, season_id=season.season_id, phase__in=(PHASE_QUALIFIER, PHASE_KNOCKOUT, PHASE_WARMUP),
                state=MATCH_READY, updated_ms__lte=await tx.now_ms() - STALE_READY_MS, limit=64,
            )

        for match in await self._run(stale):
            await self._run(lambda tx, m=match: release_launch(tx, m.match_id, m.updated_ms, self._intermission_ms))

    async def launch_region(self, spec: LaunchSpec, available_regions: Iterable[int]) -> int:
        """这一局建在哪个机房：没开网络探测的部署回 0，由节点选择自己定。"""
        async def work(tx: TournamentTx) -> int:
            players = [pid for lineup in spec.lineups for pid in lineup]
            fighters = await self._fighters(tx, players, await tx.now_ms())
            return fighters.best_region(players, available_regions)

        return await self._run(work) if self._probe_required else 0

    # -- 神机竞猜、灵脉禁选、名局录 ---------------------------------------------------------------------------

    async def predict_match(
        self, caller: CallerIdentity, player_name: str, match_id: int, predicted_squad_id: int
    ) -> tuple[int, int]:
        """免费预测一场还没开战的淘汰赛胜者，开战前可改选；返回两边的预测人数。"""
        self._require_open()
        if not self.rule.prediction_enabled:
            raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
        if not match_id or not predicted_squad_id:
            raise _refuse(ERR_MATCH_TOURNAMENT_PREDICTION_TARGET_INVALID)
        player_id = caller.player_id
        name = player_name or f"#{player_id}"

        async def work(tx: TournamentTx) -> tuple[int, int]:
            await self._lock_actor(tx, caller)
            stamp = await tx.now_ms()
            season = await self._season(tx, stamp)
            season_id = season.season_id
            if season.stage != STAGE_KNOCKOUT:
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            await self._lock_spectator_gate(tx, season, player_id)
            # 对局行只读不锁：决赛前几分钟可能几百万人在预测，锁它会让他们排成一队，还挡住双方备战与战果落定
            match = await tx.get(MatchRow, match_id)
            if match is None or match.season_id != season_id or match.phase != PHASE_KNOCKOUT:
                raise _refuse(ERR_MATCH_TOURNAMENT_PREDICTION_CLOSED)
            # 开战即锁，而且锁整个系列赛：下一局就绪时对局也是 READY，那时前面几局的结果已经知道了
            if (
                match.state not in (MATCH_WAITING_OPPONENT, MATCH_READY) or match.wins_a or match.wins_b
                or not match.squad_a_id or not match.squad_b_id
            ):
                raise _refuse(ERR_MATCH_TOURNAMENT_PREDICTION_CLOSED)
            if predicted_squad_id not in (match.squad_a_id, match.squad_b_id):
                raise _refuse(ERR_MATCH_TOURNAMENT_PREDICTION_TARGET_INVALID)
            row = await tx.get(PredictionRow, season_id, player_id, match_id, lock=True)
            if row is not None and row.result_state != PREDICTION_PENDING:
                # 对局行没锁：读到未开战以后它可能刚被到期裁决、这条也已结算。已结算的不再改投
                raise _refuse(ERR_MATCH_TOURNAMENT_PREDICTION_CLOSED)
            previous = row.predicted_squad_id if row is not None else 0
            if row is None:
                await tx.insert(PredictionRow(
                    season_id=season_id, player_id=player_id, match_id=match_id, predicted_squad_id=predicted_squad_id,
                    round_index=match.round_index, is_third_place=match.is_third_place, player_name=name,
                    created_ms=stamp, updated_ms=stamp,
                ))
            else:
                await tx.update(row, predicted_squad_id=predicted_squad_id, player_name=name, updated_ms=stamp)
            predictor = await tx.get(PredictorRow, season_id, player_id, lock=True)
            if predictor is None:
                await tx.insert(PredictorRow(
                    season_id=season_id, player_id=player_id, player_name=name, total_predictions=1,
                    board_key=prediction_board_key(0, 0, 0, season.registration_start_ms), updated_ms=stamp,
                ))
            else:
                await tx.update(
                    predictor, player_name=name, updated_ms=stamp,
                    total_predictions=predictor.total_predictions + (row is None),
                )
            for kind, side in ((TALLY_PREDICT_A, match.squad_a_id), (TALLY_PREDICT_B, match.squad_b_id)):
                delta = (predicted_squad_id == side) - (previous == side)
                if delta:
                    await self._add_tally(tx, season_id, kind, match_id, player_id, delta, stamp)
            count_a = await tx.tally_sums(season_id, TALLY_PREDICT_A, [match_id])
            count_b = await tx.tally_sums(season_id, TALLY_PREDICT_B, [match_id])
            return count_a.get(match_id, 0), count_b.get(match_id, 0)

        return await self._run(work)

    @property
    def min_prediction_hits(self) -> int:
        return self.rule.prediction_reward_min_hits or 2

    async def _season_or_current(self, tx: TournamentTx, season_id: int, stamp: int) -> SeasonRow:
        season = await tx.get(SeasonRow, season_id) if season_id else await self._season(tx, stamp)
        if season is None:
            raise _refuse(ERR_MATCH_TOURNAMENT_SQUAD_NOT_FOUND)
        return season

    async def prediction_board(self, player_id: int, season_id: int) -> Message:
        """神机问道榜前 50 与本人的全部预测。我的名次只在这 50 人里数，之外记 0（客户端显示未上榜）。"""
        async def work(tx: TournamentTx) -> Message:
            stamp = await tx.now_ms()
            season = await self._season_or_current(tx, season_id, stamp)
            sid = season.season_id
            resp = self.protocol.message(
                "match.GetTournamentPredictionBoardResponse",
                season_id=sid, min_hits_for_reward=self.min_prediction_hits, server_time_ms=stamp,
            )
            top = await tx.select(PredictorRow, season_id=sid, order=("board_key", "player_id"), limit=BOARD_SIZE)
            for rank, row in enumerate(top, start=1):
                resp.top_predictors.add(
                    rank=rank, player_id=row.player_id, player_name=row.player_name, hit_count=row.hit_count,
                    total_predictions=row.total_predictions, total_points=row.total_points,
                )
                if row.player_id == player_id:
                    resp.my_rank = rank
            mine = await tx.get(PredictorRow, sid, player_id)
            if mine is None:
                return resp
            resp.my_hit_count, resp.my_total_points = mine.hit_count, mine.total_points
            matches = {m.match_id: m for m in await tx.select(MatchRow, season_id=sid, phase=PHASE_KNOCKOUT)}
            squads = await self._squads_by_id(tx, (s for m in matches.values() for s in (m.squad_a_id, m.squad_b_id)))
            for row in await tx.select(
                PredictionRow, season_id=sid, player_id=player_id, order=("round_index", "match_id")
            ):
                match = matches.get(row.match_id, MatchRow())
                resp.my_predictions.add(
                    match_id=row.match_id, round_index=row.round_index, slot_index=match.slot_index,
                    is_third_place=row.is_third_place, squad_a_id=match.squad_a_id, squad_b_id=match.squad_b_id,
                    squad_a_name=squads[match.squad_a_id].name if match.squad_a_id in squads else "",
                    squad_b_name=squads[match.squad_b_id].name if match.squad_b_id in squads else "",
                    predicted_squad_id=row.predicted_squad_id, winner_squad_id=match.winner_squad_id,
                    result_state=row.result_state, earned_points=row.earned_points, updated_ms=row.updated_ms,
                )
            return resp

        return await self._run(work)

    async def ban_leyline(self, caller: CallerIdentity, match_id: int, leyline: int) -> Message:
        """BO3 淘汰赛首局双方就绪之前，两队队长各禁一条灵脉，并按禁选结果重抽整场的灵脉。"""
        self._require_open()
        if not self.rule.leyline_ban_enabled:
            raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
        if not match_id or not is_valid_leyline_element(leyline):
            raise _refuse(ERR_MATCH_TOURNAMENT_MATCH_NOT_READY)

        async def work(tx: TournamentTx) -> Message:
            await self._lock_actor(tx, caller)
            stamp = await tx.now_ms()
            season = await self._season(tx, stamp)
            if season.stage != STAGE_KNOCKOUT:
                raise _refuse(ERR_MATCH_TOURNAMENT_STAGE_CLOSED)
            match = await tx.get(MatchRow, match_id, lock=True)
            # 就绪那一刻的灵脉已写进开局规格，之后再改对不上正在开的那一局
            if (
                match is None or match.season_id != season.season_id or match.phase != PHASE_KNOCKOUT or match.best_of < 3
                or match.wins_a or match.wins_b or not match.squad_a_id or not match.squad_b_id
                or match.state != MATCH_WAITING_OPPONENT
            ):
                raise _refuse(ERR_MATCH_TOURNAMENT_MATCH_NOT_READY)
            squads = await self._match_squads(tx, match)
            if caller.player_id == squads[match.squad_a_id].captain_player_id:
                match.banned_leyline_a = leyline
            elif caller.player_id == squads[match.squad_b_id].captain_player_id:
                match.banned_leyline_b = leyline
            else:
                raise _refuse(ERR_MATCH_TOURNAMENT_NOT_CAPTAIN)
            sequence = draw_leylines_with_bans(
                match.season_id, match_id, match.best_of, match.banned_leyline_a, match.banned_leyline_b
            )
            await tx.update(
                match, banned_leyline_a=match.banned_leyline_a, banned_leyline_b=match.banned_leyline_b,
                leyline_sequence=encode_leyline_sequence(sequence), current_leyline_element=leyline_for_game(sequence, 1),
                updated_ms=next_stamp(stamp, match.updated_ms),
            )
            return self._match_view(match, squads, await self._game_battle_ids(tx, match_id))

        return await self._run(work)

    async def highlights(self, season_id: int) -> Message:
        """本季名局录：从打完的公开淘汰赛里挑至多 10 场。"""
        async def work(tx: TournamentTx) -> Message:
            stamp = await tx.now_ms()
            season = await self._season_or_current(tx, season_id, stamp)
            resp = self.protocol.message(
                "match.GetTournamentHighlightsResponse", season_id=season.season_id, server_time_ms=stamp
            )
            if not self.rule.public_knockout_replay:
                return resp
            # 决赛轮按对阵树规模定：按打完的对局里最大轮次算，淘汰赛打到一半时刚打完的半决赛会被标成决赛
            max_round = total_knockout_rounds(season.knockout_team_count)
            found = []
            for match in await tx.select(
                MatchRow, season_id=season.season_id, phase=PHASE_KNOCKOUT, state=MATCH_FINISHED
            ):
                game_ids = await self._game_battle_ids(tx, match.match_id)
                if match.battle_id or game_ids:
                    tag, priority = classify_highlight_tag(
                        match.is_third_place, match.round_index, max_round, match.best_of, match.wins_a, match.wins_b
                    )
                    found.append(((priority, -match.mvp_score, -match.finished_ms, match.match_id), tag, match, game_ids))
            for _, tag, match, game_ids in sorted(found, key=lambda item: item[0])[:10]:
                resp.highlights.add(
                    tag=tag, match=self._match_view(match, await self._match_squads(tx, match), game_ids)
                )
            return resp

        return await self._run(work)

    # -- 成局侧要读写的零散几处 ----------------------------------------------------------------------------

    async def sync_member_profiles(self, season_id: int, profiles: Iterable[tuple[int, str, int, int, str]]) -> None:
        """建房时顺带回填场景给的角色名与外观，供冠军殿堂展示；空值不覆盖已有的。"""
        async def work(tx: TournamentTx) -> None:
            for player_id, name, class_id, gender, appearance_id in sorted(profiles):
                known = {"player_name": name, "class_id": class_id, "gender": gender, "appearance_id": appearance_id}
                changes = {column: value for column, value in known.items() if value}
                if changes:
                    await tx.update_where(MemberRow, changes, season_id=season_id, player_id=player_id)

        profiles = list(profiles)
        await self._run(work)

    async def squad_captains(self, squad_a_id: int, squad_b_id: int) -> tuple[int, int]:
        """两队队长（战前禁招同票时由队长决胜）；查不到的一侧回 0。"""
        async def work(tx: TournamentTx) -> tuple[int, int]:
            squads = await self._squads_by_id(tx, (squad_a_id, squad_b_id))
            return tuple(squads[s].captain_player_id if s in squads else 0 for s in (squad_a_id, squad_b_id))

        return await self._run(work)

    # -- 战果落定与对阵树推进 -----------------------------------------------------------------------------

    @staticmethod
    async def _lock_match_squads(tx: TournamentTx, match: MatchRow) -> tuple[SquadRow | None, SquadRow | None]:
        """取对局两队，按 A、B 返回。海选、淘汰赛按 ID 升序锁住；热身不改战队行，只读不锁。"""
        squads = {}
        for squad_id in sorted({match.squad_a_id, match.squad_b_id} - {0}):
            squads[squad_id] = await tx.get(SquadRow, squad_id, lock=match.phase != PHASE_WARMUP)
        return squads.get(match.squad_a_id), squads.get(match.squad_b_id)

    async def apply_battle_result(self, event: Message) -> bool:
        """幂等落定一局的结果。只认仍在打这一局的对局，重投、已作废退回的局与迟到的结果都放弃。"""
        battle_id = int(event.battle_id)
        if not battle_id:
            return False

        async def work(tx: TournamentTx) -> bool:
            stamp = await tx.now_ms()
            found = await tx.select(MatchRow, battle_id=battle_id, state=MATCH_IN_BATTLE, limit=1)
            if not found:
                return False
            seen = found[0]
            # 淘汰赛结果会改对阵树、名次与赛季荣誉，和切阶段、超时裁决、局间开局一样先锁赛季
            season = await tx.get(SeasonRow, seen.season_id, lock=seen.phase == PHASE_KNOCKOUT)
            squad_a, squad_b = await self._lock_match_squads(tx, seen)
            match = await tx.get(MatchRow, seen.match_id, lock=True)
            if (
                match is None or match.state != MATCH_IN_BATTLE or match.battle_id != battle_id or squad_a is None
                or squad_b is None or (match.squad_a_id, match.squad_b_id) != (seen.squad_a_id, seen.squad_b_id)
            ):
                return False
            outcome = self._settled_outcome(event)
            winner = {OUTCOME_SIDE_A_WIN: squad_a, OUTCOME_SIDE_B_WIN: squad_b}.get(outcome)
            if match.phase == PHASE_KNOCKOUT and winner is None:
                tie = resolve_knockout_draw_winner(self._tie_metrics(event, 0, squad_a), self._tie_metrics(event, 1, squad_b))
                winner = squad_b if tie else squad_a
            winner_id = winner.squad_id if winner is not None else 0

            mvp = await self._match_mvp(tx, match, event, winner_id)
            if match.phase == PHASE_QUALIFIER:
                await self._apply_qualifier_result(tx, season, squad_a, squad_b, winner_id, stamp)
            await self._record_game(tx, match, winner_id, outcome, stamp)
            if match.phase == PHASE_KNOCKOUT:
                await self._finish_knockout_game(tx, season, match, squad_a, squad_b, winner_id, outcome, stamp, mvp)
            else:
                # 热身只记录这一局与 MVP，绝不改积分、场次、对阵树或预测
                await tx.update(
                    match, state=MATCH_FINISHED, winner_squad_id=winner_id, outcome=outcome, finished_ms=stamp,
                    updated_ms=next_stamp(stamp, match.updated_ms), **mvp,
                )
            return True

        return await self._run(work)

    def _settled_outcome(self, event: Message) -> int:
        """回合打满时引擎一律判 1 队胜；0 队还有人站着就按平局算。"""
        outcome = int(event.outcome)
        if outcome == OUTCOME_SIDE_B_WIN and int(event.total_rounds) >= self.catalog.round_limit:
            if self._tie_metrics(event, 0, SquadRow()).surviving_units:
                return OUTCOME_DRAW
        return outcome if outcome in (OUTCOME_SIDE_A_WIN, OUTCOME_SIDE_B_WIN) else OUTCOME_DRAW

    @staticmethod
    def _tie_metrics(event: Message, team_index: int, squad: SquadRow) -> KnockoutTieMetrics:
        """一方还站着的人与灵宠数，以及各自剩余气血的万分比之和：比的是剩下几成，否则气血上限高的一方天生占便宜。"""
        standing = []
        for settlement in event.settlements:
            if int(settlement.player_team_index) == team_index:
                if not settlement.is_dead and not settlement.fled:
                    standing.append(settlement)
                standing.extend(pet for pet in settlement.pets if not pet.is_dead)
        return KnockoutTieMetrics(
            squad_id=squad.squad_id, seed_rank=squad.seed_rank, surviving_units=len(standing),
            remaining_hp_bps_sum=sum(
                min(int(u.health), int(u.max_health)) * 10_000 // int(u.max_health) for u in standing if u.max_health
            ),
        )

    @staticmethod
    async def _match_mvp(tx: TournamentTx, match: MatchRow, event: Message, winner_squad_id: int) -> dict:
        """这一局之后对局行上 MVP 要改的列；BO3 里只有分数更高的才换人。"""
        winner_team = {0: -1, match.squad_a_id: 0, match.squad_b_id: 1}[winner_squad_id]
        mvp = compute_match_mvp(event.settlements, winner_team)
        if mvp is None or (match.mvp_player_id and mvp.score <= match.mvp_score):
            return {}
        # 锁住成员行再读名字：注销清理先清成员行上的名字、再清对局行上的，不锁就可能把已注销的人的名字又写回来
        member = await tx.get(MemberRow, match.season_id, mvp.player_id, lock=True)
        return {
            "mvp_player_id": mvp.player_id,
            "mvp_player_name": (member.player_name if member is not None else "") or f"#{mvp.player_id}",
            "mvp_squad_id": match.squad_b_id if mvp.team_index else match.squad_a_id,
            "mvp_score": mvp.score,
            "mvp_damage": mvp.damage,
            "mvp_healing": mvp.healing,
            "mvp_controls": mvp.controls,
        }

    async def _apply_qualifier_result(
        self, tx: TournamentTx, season: SeasonRow, squad_a: SquadRow, squad_b: SquadRow, winner_id: int, stamp: int
    ) -> None:
        rule = self.rule
        for squad in (squad_a, squad_b):
            if not winner_id:
                squad.qualifier_draws += 1
                squad.qualifier_points += rule.qualifier_draw_points
            elif squad.squad_id == winner_id:
                squad.qualifier_wins += 1
                squad.qualifier_points += rule.qualifier_win_points
            else:
                squad.qualifier_losses += 1
                squad.qualifier_points += rule.qualifier_loss_points
            played = squad.qualifier_played + 1
            await tx.update(
                squad, qualifier_played=played, qualifier_points=squad.qualifier_points,
                qualifier_wins=squad.qualifier_wins, qualifier_losses=squad.qualifier_losses,
                qualifier_draws=squad.qualifier_draws, updated_ms=stamp,
                honor_bits=compute_qualifier_honor_bits(
                    squad.honor_bits, played, squad.qualifier_wins, squad.qualifier_losses, rule.participation_min_matches
                ),
                standings_key=standings_key(
                    squad.qualifier_points, squad.qualifier_wins, squad.qualifier_draws, squad.registered_ms,
                    season.registration_start_ms,
                ),
            )

    @staticmethod
    async def _record_game(tx: TournamentTx, match: MatchRow, winner_id: int, outcome: int, stamp: int) -> None:
        game_index = max(match.current_game_index, 1)
        changes = {"winner_squad_id": winner_id, "outcome": outcome, "finished_ms": stamp}
        game = await tx.get(MatchGameRow, match.match_id, game_index, lock=True)
        if game is not None:
            await tx.update(game, **changes)
            return
        await tx.insert(MatchGameRow(
            match_id=match.match_id, game_index=game_index, season_id=match.season_id, phase=match.phase,
            battle_id=match.battle_id, leyline_element=match.current_leyline_element, **changes,
        ))

    async def _finish_knockout_game(
        self, tx: TournamentTx, season: SeasonRow, match: MatchRow, squad_a: SquadRow, squad_b: SquadRow,
        winner_id: int, outcome: int, stamp: int, mvp: dict, *, no_show: bool = False,
    ) -> None:
        """淘汰赛一局分出胜者以后推进这场对局：够胜场就晋级、收场，否则进入局间换阵。

        换阵的结束时刻就是下一局的开局时刻，记在 ``scheduled_start_ms``，到点没凑齐阵容的判负从它起算。
        ``no_show`` 是到点凑不齐阵容判负的那一局：以它收场的系列赛记 FORFEIT，不发零封与逆转。
        """
        for column, value in mvp.items():
            setattr(match, column, value)
        wins_a = match.wins_a + (winner_id == squad_a.squad_id)
        wins_b = match.wins_b + (winner_id == squad_b.squad_id)
        best_of = max(match.best_of, 1)
        changes = {
            "wins_a": wins_a, "wins_b": wins_b, "outcome": outcome,
            "updated_ms": next_stamp(stamp, match.updated_ms), **mvp,
        }
        if max(wins_a, wins_b) < best_of // 2 + 1:
            next_game = max(match.current_game_index, 1) + 1
            next_start = stamp + self._intermission_ms
            await tx.update(
                match, state=MATCH_INTERMISSION, current_game_index=next_game, ready_a=False, ready_b=False,
                current_leyline_element=leyline_for_game(decode_leyline_sequence(match.leyline_sequence), next_game),
                scheduled_start_ms=next_start, intermission_deadline_ms=next_start, **changes,
            )
            return
        winner, loser = (squad_a, squad_b) if wins_a > wins_b else (squad_b, squad_a)
        is_champion = not match.is_third_place and match.round_index >= total_knockout_rounds(season.knockout_team_count)
        honor_bits = compute_knockout_series_honor_bits(
            winner.honor_bits, 1 if no_show else best_of, max(wins_a, wins_b), min(wins_a, wins_b), is_champion
        )
        if honor_bits != winner.honor_bits:
            await tx.update(winner, honor_bits=honor_bits, updated_ms=stamp)
        await self._advance_winner(tx, season, match, winner.squad_id, loser.squad_id, stamp)
        await tx.update(
            match, state=MATCH_FORFEIT if no_show else MATCH_FINISHED, winner_squad_id=winner.squad_id,
            intermission_deadline_ms=0, finished_ms=stamp, **changes,
        )

    @staticmethod
    async def _rank_squad(tx: TournamentTx, squad_id: int, rank: int, stamp: int) -> None:
        if squad_id:
            await tx.update_where(
                SquadRow, {"state": SQUAD_ELIMINATED, "final_rank": rank, "updated_ms": stamp}, squad_id=squad_id
            )

    async def _award_third_place(self, tx: TournamentTx, season: SeasonRow, squad_id: int, stamp: int) -> None:
        squad = await tx.get(SquadRow, squad_id)
        await self._rank_squad(tx, squad_id, 3, stamp)
        await tx.update(
            season, third_place_squad_id=squad_id, third_place_squad_name=squad.name,
            third_place_emblem_id=self._emblem(squad), updated_ms=stamp,
        )

    @staticmethod
    async def _fill_slot(tx: TournamentTx, target: MatchRow | None, slot_index: int, squad_id: int, stamp: int) -> None:
        """双数槽的一方进下一场的 A 位，单数槽的进 B 位。"""
        if target is not None:
            side = "squad_b_id" if slot_index % 2 else "squad_a_id"
            await tx.update(target, updated_ms=next_stamp(stamp, target.updated_ms), **{side: squad_id})

    @staticmethod
    async def _bracket_match(
        tx: TournamentTx, season_id: int, round_index: int, slot_index: int, *, third_place: bool = False
    ) -> MatchRow | None:
        found = await tx.select(
            MatchRow, season_id=season_id, phase=PHASE_KNOCKOUT, round_index=round_index, slot_index=slot_index,
            is_third_place=third_place, limit=1, lock=True,
        )
        return found[0] if found else None

    async def _advance_winner(
        self, tx: TournamentTx, season: SeasonRow, match: MatchRow, winner_id: int, loser_id: int, stamp: int
    ) -> None:
        """按一场淘汰赛的胜负定名次、把胜者（半决赛还有败者）填进下一轮，决赛写冠军荣誉与名册。

        调用方（战果、局间判负、到期裁决）都已锁住赛季行与两队。
        """
        season_id = season.season_id
        total_rounds = total_knockout_rounds(season.knockout_team_count)
        if match.is_third_place:
            await self._rank_squad(tx, loser_id, 4, stamp)
            await self._award_third_place(tx, season, winner_id, stamp)
            return
        if match.round_index >= total_rounds:
            await self._rank_squad(tx, loser_id, 2, stamp)
            champion = await tx.get(SquadRow, winner_id, lock=True)
            honor_bits = compute_knockout_series_honor_bits(champion.honor_bits, 1, 0, 0, True)
            await tx.update(champion, state=SQUAD_CHAMPION, final_rank=1, honor_bits=honor_bits, updated_ms=stamp)
            # 读名单时赛季行已经锁着：注销清理也先锁它再清名字，谁先谁后名册里都不会留下已注销的人
            roster = self.protocol.message("match.MatchTournamentChampionMembersBlob")
            for member in await squad_members(tx, winner_id):
                record = roster.members.add(season_id=season_id, squad_id=winner_id)
                self._fill_member(record, member)
            await tx.update(
                season, champion_squad_id=winner_id, champion_squad_name=champion.name,
                champion_emblem_id=self._emblem(champion), champion_member_summary=champion_member_summary(roster.members),
                champion_members_blob=roster.SerializeToString(deterministic=True),
                final_mvp_player_id=match.mvp_player_id, final_mvp_player_name=match.mvp_player_name,
                final_mvp_score=match.mvp_score, champion_honor_bits=honor_bits, updated_ms=stamp,
            )
            return
        third = None
        if match.round_index == total_rounds - 1 and loser_id:
            third = await self._bracket_match(tx, season_id, total_rounds, 1, third_place=True)
        if third is not None:
            # 半决赛败者进季军战；另一场半决赛因 3 队轮空没有败者，本队就自动拿季军
            await self._fill_slot(tx, third, match.slot_index, loser_id, stamp)
            sibling = await self._bracket_match(tx, season_id, match.round_index, match.slot_index ^ 1)
            if sibling is not None and sibling.state == MATCH_BYE:
                await tx.update(
                    third, state=MATCH_BYE, winner_squad_id=loser_id, finished_ms=stamp,
                    updated_ms=next_stamp(stamp, third.updated_ms),
                )
                await self._award_third_place(tx, season, loser_id, stamp)
        else:
            await self._rank_squad(
                tx, loser_id, rank_for_eliminated_round(season.knockout_team_count, match.round_index), stamp
            )
        following = await self._bracket_match(tx, season_id, match.round_index + 1, match.slot_index // 2)
        await self._fill_slot(tx, following, match.slot_index, winner_id, stamp)

    # -- 局间换阵 --------------------------------------------------------------------------------------

    async def take_due_intermissions(self) -> list[LaunchSpec]:
        """扫一遍换阵到点的对局，返回转 READY 的开局规格。

        中途出错也带回已经转 READY 的那些，调用方照样开局，不让它们干等超时释放。过了本场截止的不在这里开，交给到期裁决。
        """
        async def due(tx: TournamentTx) -> list[MatchRow]:
            season = await self._latest_season(tx)
            if season is None or season.stage != STAGE_KNOCKOUT:
                return []
            stamp = await tx.now_ms()
            return await tx.select(
                MatchRow, season_id=season.season_id, phase=PHASE_KNOCKOUT, state=MATCH_INTERMISSION,
                intermission_deadline_ms__gt=0, intermission_deadline_ms__lte=stamp, deadline_ms__gt=stamp,
                order=("match_id",), limit=16,
            )

        specs = []
        for match in await self._run(due):
            try:
                spec = await self._run(lambda tx, seen=match: self._take_intermission(tx, seen))
            except Exception:
                logger.error("tournament intermission launch failed match=%s", match.match_id, exc_info=True)
                break
            if spec is not None:
                specs.append(spec)
        return specs

    async def _take_intermission(self, tx: TournamentTx, seen: MatchRow) -> LaunchSpec | None:
        stamp = await tx.now_ms()
        season = await tx.get(SeasonRow, seen.season_id, lock=True)
        squad_a, squad_b = await self._lock_match_squads(tx, seen)
        match = await tx.get(MatchRow, seen.match_id, lock=True)
        if (
            match is None or squad_a is None or squad_b is None or match.state != MATCH_INTERMISSION
            or (match.squad_a_id, match.squad_b_id) != (seen.squad_a_id, seen.squad_b_id)
            or not 0 < match.intermission_deadline_ms <= stamp < match.deadline_ms
        ):
            return None
        lineup_a = await self._side_lineup(tx, squad_a.squad_id, match.lineup_a, season.battle_team_size)
        lineup_b = await self._side_lineup(tx, squad_b.squad_id, match.lineup_b, season.battle_team_size)
        fighters = await self._fighters(tx, lineup_a + lineup_b, stamp)
        ready_a, ready_b = fighters.can_fight(lineup_a), fighters.can_fight(lineup_b)
        if fighters.can_fight(lineup_a, lineup_b):
            await tx.update(
                match, lineup_a=encode_lineup(lineup_a), lineup_b=encode_lineup(lineup_b), ready_a=True, ready_b=True,
                state=MATCH_READY, intermission_deadline_ms=0, updated_ms=next_stamp(stamp, match.updated_ms),
            )
            return self._launch_spec(
                match, {s.squad_id: s for s in (squad_a, squad_b)}, await self._game_battle_ids(tx, match.match_id)
            )
        if ready_a != ready_b and stamp >= match.scheduled_start_ms + NO_SHOW_GRACE_MS:
            winner, outcome = (squad_a, OUTCOME_SIDE_A_WIN) if ready_a else (squad_b, OUTCOME_SIDE_B_WIN)
            await self._finish_knockout_game(
                tx, season, match, squad_a, squad_b, winner.squad_id, outcome, stamp, {}, no_show=True
            )
            return None
        # 双方都凑不齐、或都能开战却没有共同机房：不判任何一方，一直重试到本场截止，由到期裁决按已打的胜场判
        await tx.update(
            match, intermission_deadline_ms=stamp + LAUNCH_RETRY_MS, updated_ms=next_stamp(stamp, match.updated_ms)
        )
        return None

    async def _side_lineup(self, tx: TournamentTx, squad_id: int, stored: bytes, team_size: int) -> tuple[int, ...]:
        """沿用这一方上次按开始时的阵容；其中有人已不在队里就按首发槽位重排，人数凑不够回空。"""
        members = await squad_members(tx, squad_id)
        for requested in (decode_lineup(stored), ()):
            try:
                return self._resolve_lineup(members, requested, team_size)
            except MatchBusinessError:
                continue
        return ()

    # -- 赛季推进 --------------------------------------------------------------------------------------

    async def advance_season(self, now_override_ms: int = 0) -> None:
        """推进赛季：报名 → 海选 → 淘汰赛 → 结算 → 下一季报名。GM 推进与定时推进都走这里，只是时刻不同。

        还有海选对局就绪或在打、或到了结算时刻淘汰赛还在打，抛 ``GamesInFlightError``，等它们落定再切。
        """
        async def current(tx: TournamentTx) -> tuple[SeasonRow, int]:
            stamp = now_override_ms or await tx.now_ms()
            return await self._season(tx, stamp), stamp

        season, stamp = await self._run(current)
        season_id = season.season_id
        until = time.monotonic() + self.advance_budget_sec
        if season.stage == STAGE_REGISTRATION:
            if stamp >= season.qualifier_start_ms:
                await self._run(lambda tx: self._open_qualifier(tx, season_id, stamp))
                await self._drain(lambda: self._sweep_drafts(season_id, stamp), until)
        elif season.stage == STAGE_QUALIFIER:
            # 报名截止时的草稿队都处理完（转已报名或作废）才能切淘汰赛
            if not await self._drain(lambda: self._sweep_drafts(season_id, stamp), until) or stamp < season.knockout_start_ms:
                return
            # 至多 16 强正赛 15 场加季军战 1 场
            match_ids = [await self.store.next_id() for _ in range(16)]
            await self._run(lambda tx: self._open_knockout(tx, season_id, stamp, iter(match_ids)))
            await self._drain(lambda: self._sweep_ranks(season_id, stamp), until)
        elif season.stage == STAGE_KNOCKOUT:
            await self._advance_knockout(season, stamp, until)
        elif season.stage == STAGE_SETTLED and stamp >= season.end_ms:
            await self._run(lambda tx: self._open_next_season(tx, season_id, stamp))

    async def _advance_knockout(self, season: SeasonRow, stamp: int, until: float) -> None:
        season_id = season.season_id
        ranked = await self._drain(lambda: self._sweep_ranks(season_id, stamp), until)
        await self._resolve_overdue(season, stamp)
        predictions_settled = await self._settle_predictions(season, stamp, until)
        if not ranked or not predictions_settled or not await self._ready_to_settle(season_id, stamp):
            return
        if season.settle_step == 0:
            await self._run(lambda tx: self._begin_settlement(tx, season_id, stamp))
            # 开工以后不再有新的预测落库；此前落库的在这里结算完，竞猜礼才按全集发
            if not await self._settle_predictions(season, stamp, until):
                return
        await self._drain(lambda: self._settle_batch(season_id, stamp), until)

    @staticmethod
    async def _drain(batch: Callable[[], Awaitable[bool]], until: float) -> bool:
        """一批批做到扫完；每拍至少一批，预算用完下一拍接着做。返回是否扫完。"""
        for done in range(SWEEP_BATCHES_PER_CALL):
            if done and time.monotonic() >= until:
                return False
            if await batch():
                return True
        return False

    @staticmethod
    async def _open_qualifier(tx: TournamentTx, season_id: int, stamp: int) -> None:
        season = await tx.get(SeasonRow, season_id, lock=True)
        if season.stage == STAGE_REGISTRATION and stamp >= season.qualifier_start_ms:
            await tx.update(season, stage=STAGE_QUALIFIER, updated_ms=stamp)

    async def _sweep_drafts(self, season_id: int, stamp: int) -> bool:
        """报名截止以后处理一批草稿队：人数够出战的转已报名，不够的作废，各自待应答的邀请过期。返回是否扫完。

        处理过的队离开草稿状态，下一批从剩下的开始，崩了接着扫。转已报名的报名时刻记海选开始时刻，与分到哪一批无关。
        """
        async def work(tx: TournamentTx) -> bool:
            season = await tx.get(SeasonRow, season_id, lock=True)
            if season.stage != STAGE_QUALIFIER:
                return season.stage > STAGE_QUALIFIER
            squads = await tx.select(
                SquadRow, season_id=season_id, state=SQUAD_DRAFT, limit=self.sweep_batch_size, lock=True
            )
            registered = [s.squad_id for s in squads if s.member_count >= season.battle_team_size]
            disbanded = [s.squad_id for s in squads if s.member_count < season.battle_team_size]
            started = season.qualifier_start_ms
            if registered:
                key = standings_key(0, 0, 0, started, season.registration_start_ms)
                await tx.update_where(
                    SquadRow, {"state": SQUAD_REGISTERED, "registered_ms": started, "standings_key": key, "updated_ms": stamp},
                    squad_id__in=registered,
                )
            if disbanded:
                await tx.update_where(SquadRow, {"state": SQUAD_DISBANDED, "updated_ms": stamp}, squad_id__in=disbanded)
            if squads:
                await tx.update_where(
                    InviteRow, {"state": INVITE_VOID}, squad_id__in=registered + disbanded, state=INVITE_PENDING
                )
            if registered:
                await self._add_tally(tx, season_id, TALLY_REGISTERED, season_id, 0, len(registered), stamp)
            return len(squads) < self.sweep_batch_size

        return await self._run(work)

    async def _open_knockout(self, tx: TournamentTx, season_id: int, stamp: int, match_ids) -> None:
        season = await tx.get(SeasonRow, season_id, lock=True)
        if season.stage != STAGE_QUALIFIER or stamp < season.knockout_start_ms:
            return
        # 对阵树行的 updated_ms 取库时钟，不取 stamp：GM 推进把 stamp 拨到将来，写进去以后按就绪时刻判超时的兜底就永远等不到
        version_ms = await tx.now_ms()
        # 锁住全部配对闸以后，在做的配对、挂单都已提交，之后来的读到淘汰赛就不做；再看有没有海选对局已就绪或在打
        await self._lock_all_gates(tx, season_id, GATE_PAIRING)
        if await tx.select(
            MatchRow, season_id=season_id, phase=PHASE_QUALIFIER, state__in=LIVE_MATCH_STATES, limit=1, lock=True
        ):
            raise GamesInFlightError("tournament: qualifier games are still ready or in battle")
        rule = self.rule
        # 只有打满保底场次的队排种子、进对阵树；没打满的由扫尾收成出局，否则一场不打也能靠对手缺席判负拿名次奖
        entries = await tx.select(
            SquadRow, season_id=season_id, state=SQUAD_REGISTERED, qualifier_played__gte=rule.participation_min_matches,
            order=("standings_key", "squad_id"), limit=16, lock=True,
        )
        bracket_size = knockout_bracket_size(len(entries), rule.knockout_max_teams)
        entries = entries[:bracket_size]
        for seed, squad in enumerate(entries, start=1):
            await tx.update(squad, seed_rank=seed, updated_ms=stamp)
        # 达标队不足 2 支不办淘汰赛：没有对阵树、谁都不定名次，随后转结算，打满场次的照发参与奖
        await tx.update(
            season, stage=STAGE_KNOCKOUT, knockout_team_count=bracket_size, knockout_ranked_count=len(entries),
            updated_ms=stamp,
        )
        if bracket_size:
            await tx.insert(*self._bracket(season, bracket_size, entries, match_ids, stamp, version_ms))

    def _bracket(
        self, season: SeasonRow, bracket_size: int, entries: list[SquadRow], match_ids, stamp: int, version_ms: int
    ) -> list[MatchRow]:
        """全部轮次的对阵树行：第 1 轮按种子对位，后续轮次先建空槽，首轮轮空的胜者直接填进第 2 轮。"""
        rule = self.rule
        total_rounds = total_knockout_rounds(bracket_size)
        window_ms = rule.knockout_round_timeout_seconds * 1000

        def new_match(round_index: int, slot_index: int, *, third_place: bool = False) -> MatchRow:
            match_id = next(match_ids)
            start = stamp + (round_index - 1) * window_ms
            best_of = best_of_for_knockout(bracket_size, round_index, rule.bo3_top4_enabled)
            leylines = draw_leylines_with_bans(season.season_id, match_id, best_of)
            return MatchRow(
                match_id=match_id, season_id=season.season_id, phase=PHASE_KNOCKOUT, round_index=round_index,
                slot_index=slot_index, state=MATCH_WAITING_OPPONENT, featured_spectate=True, scheduled_start_ms=start,
                # 截止不晚于结算时刻：到了结算时刻所有没打完的对局都已到期，裁决完才能结算
                deadline_ms=min(start + window_ms, season.settle_start_ms), updated_ms=version_ms, best_of=best_of,
                current_leyline_element=leyline_for_game(leylines, 1), leyline_sequence=encode_leyline_sequence(leylines),
                is_third_place=third_place,
            )

        rounds = [
            [new_match(r, slot) for slot in range(bracket_size >> r)] for r in range(1, total_rounds + 1)
        ]
        if bracket_size >= 4 and rule.third_place_match_enabled:
            rounds[-1].append(new_match(total_rounds, 1, third_place=True))
        squad_of_seed = {seed: squad.squad_id for seed, squad in enumerate(entries, start=1)}
        for match, (seed_a, seed_b) in zip(rounds[0], seed_pairs(bracket_size), strict=True):
            match.squad_a_id, match.squad_b_id = squad_of_seed.get(seed_a, 0), squad_of_seed.get(seed_b, 0)
            if bool(match.squad_a_id) != bool(match.squad_b_id):
                match.state, match.finished_ms = MATCH_BYE, stamp
                match.winner_squad_id = match.squad_a_id + match.squad_b_id
                if total_rounds > 1:
                    following = rounds[1][match.slot_index // 2]
                    setattr(following, "squad_b_id" if match.slot_index % 2 else "squad_a_id", match.winner_squad_id)
        return [match for group in rounds for match in group]

    async def _sweep_ranks(self, season_id: int, stamp: int) -> bool:
        """切淘汰赛以后处理一批：关掉没成局的等待单，按海选名次序给对阵树以外的队定名次。返回是否扫完。

        打满保底场次的接着对阵树往下排（赛季行 ``knockout_ranked_count`` 记排到第几名），没打满的出局、不定名次。
        配对闸已挡住新的海选对局，海选成绩不会再变，一批批排与一次排完结果相同。
        """
        async def work(tx: TournamentTx) -> bool:
            season = await tx.get(SeasonRow, season_id, lock=True)
            if season.stage != STAGE_KNOCKOUT:
                return season.stage > STAGE_KNOCKOUT
            size = self.sweep_batch_size
            squads = await tx.select(
                SquadRow, season_id=season_id, state=SQUAD_REGISTERED, seed_rank=0,
                order=("standings_key", "squad_id"), limit=size, lock=True,
            )
            entries = await tx.select(
                MatchRow, season_id=season_id, phase__in=(PHASE_QUALIFIER, PHASE_WARMUP), state=MATCH_WAITING_OPPONENT,
                limit=size, lock=True,
            )
            for entry in entries:
                entry.state, entry.finished_ms = MATCH_FORFEIT, stamp
                entry.updated_ms = next_stamp(stamp, entry.updated_ms)
            await tx.update_rows(entries, ("state", "finished_ms", "updated_ms"))
            ranked = season.knockout_ranked_count
            for squad in squads:
                if squad.qualifier_played >= self.rule.participation_min_matches:
                    ranked += 1
                    squad.seed_rank = ranked
                    squad.final_rank = final_rank_without_knockout(season.knockout_team_count, ranked)
                squad.state, squad.updated_ms = SQUAD_ELIMINATED, stamp
            await tx.update_rows(squads, ("state", "seed_rank", "final_rank", "updated_ms"))
            if ranked != season.knockout_ranked_count:
                await tx.update(season, knockout_ranked_count=ranked, updated_ms=stamp)
            return len(squads) < size and len(entries) < size

        return await self._run(work)

    async def _resolve_overdue(self, season: SeasonRow, stamp: int) -> None:
        """到了本场截止还没打完的淘汰赛对局按规则裁决，对阵树不会卡死。

        - 两方都在：系列赛胜场多的 → 只有一方按了就绪的那一方 → 种子靠前的；
        - 一方空槽：空槽的上游打完了才判在场的一方晋级；两方都空且上游都打完就收场、无胜者。

        同一批按轮次、槽位顺序处理，每行都在锁下重读：前面刚裁完的对局把胜者填进了后面轮次的槽位。
        """
        if season.knockout_team_count == 0:
            return
        season_id = season.season_id
        overdue = {
            "season_id": season_id, "phase": PHASE_KNOCKOUT, "state__in": (MATCH_WAITING_OPPONENT, MATCH_INTERMISSION),
            "deadline_ms__gt": 0, "deadline_ms__lte": stamp,
        }
        if stamp < season.settle_start_ms:
            # 平时先不加锁看一眼，没有到期的就不锁赛季
            if not await self._run(lambda tx: tx.select(MatchRow, limit=1, **overdue)):
                return

        async def work(tx: TournamentTx) -> None:
            current = await tx.get(SeasonRow, season_id, lock=True)
            if current.stage != STAGE_KNOCKOUT:
                return
            first_round = await tx.select(MatchRow, season_id=season_id, phase=PHASE_KNOCKOUT, round_index=1)
            bracket_ids = {s for m in first_round if not m.is_third_place for s in (m.squad_a_id, m.squad_b_id) if s}
            live = await tx.select(
                SquadRow, squad_id__in=sorted(bracket_ids), state=SQUAD_REGISTERED, order=("squad_id",), lock=True
            )
            seeds = {squad.squad_id: squad.seed_rank for squad in live}
            # 锁住全部还在比的队以后再看：备战要锁本队才能把对局转 READY，之后就不会再冒出新的。
            # 到了结算时刻还有在打的就整批先不裁：裁了的话依赖它的下一轮会按缺席判掉，它晚到的结果又会改写已结算的名次
            if stamp >= current.settle_start_ms and await tx.select(
                MatchRow, season_id=season_id, phase=PHASE_KNOCKOUT, state__in=LIVE_MATCH_STATES, limit=1, lock=True
            ):
                raise GamesInFlightError("tournament: knockout games are still ready or in battle")
            for seen in await tx.select(MatchRow, order=("round_index", "slot_index"), lock=True, **overdue):
                await self._resolve_overdue_match(tx, current, seen.match_id, seeds, stamp)

        await self._run(work)

    async def _resolve_overdue_match(
        self, tx: TournamentTx, season: SeasonRow, match_id: int, seeds: dict[int, int], stamp: int
    ) -> None:
        match = await tx.get(MatchRow, match_id, lock=True)
        if match.state not in (MATCH_WAITING_OPPONENT, MATCH_INTERMISSION):
            return
        side_a, side_b = match.squad_a_id, match.squad_b_id
        for squad_id, side in ((side_a, 0), (side_b, 1)):
            if not squad_id and not await self._feeder_done(tx, season, match, side):
                return
        winner_id, loser_id = side_a + side_b, 0  # 只有一方在场，或两方都空
        if side_a and side_b:
            if match.wins_a != match.wins_b:
                a_wins = match.wins_a > match.wins_b
            elif match.ready_a != match.ready_b:
                a_wins = match.ready_a
            else:
                seed_a, seed_b = seeds.get(side_a, 0), seeds.get(side_b, 0)
                a_wins = not seed_b or 0 < seed_a <= seed_b
            winner_id, loser_id = (side_a, side_b) if a_wins else (side_b, side_a)
        if winner_id:
            await self._advance_winner(tx, season, match, winner_id, loser_id, stamp)
        await tx.update(
            match, state=MATCH_FORFEIT, winner_squad_id=winner_id, intermission_deadline_ms=0, finished_ms=stamp,
            updated_ms=next_stamp(stamp, match.updated_ms),
        )

    async def _feeder_done(self, tx: TournamentTx, season: SeasonRow, match: MatchRow, side: int) -> bool:
        """给这个槽位送人的上一轮对局是否已经落定；没有上游（第一轮）就不会再有人来。"""
        if match.is_third_place:
            feeder_round, slot = total_knockout_rounds(season.knockout_team_count) - 1, side  # 两场半决赛的败者
        else:
            feeder_round, slot = match.round_index - 1, match.slot_index * 2 + side
        feeder = await self._bracket_match(tx, season.season_id, feeder_round, slot) if feeder_round else None
        return feeder is None or feeder.state in CLOSED_MATCH_STATES

    async def _settle_predictions(self, season: SeasonRow, stamp: int, until: float) -> bool:
        """分批结算打完的淘汰赛对局的预测；双方都缺席、没有胜者的对局不结算。返回是否全部结算完。

        不放在战果事务里做：一场决赛几百万人预测时战果会提交不了。
        """
        if season.knockout_team_count == 0:
            return True
        finished = await self._run(lambda tx: tx.select(
            MatchRow, season_id=season.season_id, phase=PHASE_KNOCKOUT, state__in=(MATCH_FINISHED, MATCH_FORFEIT),
            winner_squad_id__gt=0,
        ))
        all_settled = True
        for match in finished:
            settled = await self._drain(lambda m=match: self._settle_prediction_batch(season, m, stamp), until)
            all_settled = all_settled and settled
        return all_settled

    async def _settle_prediction_batch(self, season: SeasonRow, match: MatchRow, stamp: int) -> bool:
        weight = prediction_weight_for_round(season.knockout_team_count, match.round_index, match.is_third_place)

        async def work(tx: TournamentTx) -> bool:
            where = {"season_id": season.season_id, "match_id": match.match_id}
            rows = await tx.select(
                PredictionRow, result_state=PREDICTION_PENDING, limit=self.sweep_batch_size, lock=True, **where
            )
            hits = [r.player_id for r in rows if r.predicted_squad_id == match.winner_squad_id]
            misses = [r.player_id for r in rows if r.predicted_squad_id != match.winner_squad_id]
            for players, result, points in ((hits, PREDICTION_HIT, weight), (misses, PREDICTION_MISS, 0)):
                if players:
                    await tx.update_where(
                        PredictionRow, {"result_state": result, "earned_points": points, "updated_ms": stamp},
                        player_id__in=players, **where,
                    )
            if hits:
                predictors = await tx.select(
                    PredictorRow, season_id=season.season_id, player_id__in=hits, lock=True
                )
                for row in predictors:
                    row.hit_count += 1
                    row.total_points += weight
                    # 取对局落定的时刻，不取这一批结算的时刻：同一场猜中的人不论分到哪一批，同分同场次时排位都一样
                    row.last_hit_ms = max(row.last_hit_ms, match.finished_ms)
                    row.board_key = prediction_board_key(
                        row.total_points, row.hit_count, row.last_hit_ms, season.registration_start_ms
                    )
                    row.updated_ms = stamp
                await tx.update_rows(predictors, ("hit_count", "total_points", "last_hit_ms", "board_key", "updated_ms"))
            return len(rows) < self.sweep_batch_size

        return await self._run(work)

    async def _ready_to_settle(self, season_id: int, stamp: int) -> bool:
        """能不能结算：决出冠军且季军战打完，或到了强制结算时刻，或没有对阵树；开工以后接着做，不再看。"""
        async def work(tx: TournamentTx) -> bool:
            season = await tx.get(SeasonRow, season_id)
            if season.settle_step or season.knockout_team_count == 0 or stamp >= season.settle_start_ms:
                return True
            if not season.champion_squad_id:
                return False
            return not await tx.select(
                MatchRow, season_id=season_id, phase=PHASE_KNOCKOUT, is_third_place=True,
                state__in=UNFINISHED_MATCH_STATES, limit=1,
            )

        return await self._run(work)

    async def _begin_settlement(self, tx: TournamentTx, season_id: int, stamp: int) -> None:
        """结算开工：提交以后不会再有新的助威与预测落库，此前落库的都看得见，发奖按的就是定下来的全集。"""
        season = await tx.get(SeasonRow, season_id, lock=True)
        if season.stage != STAGE_KNOCKOUT or season.settle_step:
            return
        await self._lock_all_gates(tx, season_id, GATE_SPECTATOR)
        if await tx.select(
            MatchRow, season_id=season_id, phase=PHASE_KNOCKOUT, state__in=UNFINISHED_MATCH_STATES, limit=1, lock=True
        ):
            raise GamesInFlightError("tournament: knockout games are not settled yet")
        await tx.update(season, settle_step=SETTLE_MEMBERS, settle_cursor_player_id=0, updated_ms=stamp)

    async def _settle_batch(self, season_id: int, stamp: int) -> bool:
        """结算的一批：依次发名次奖、助威纪念礼、竞猜礼，每步按玩家 ID 升序，最后一步扫完在同一事务里翻 SETTLED。

        奖励行主键已有的跳过，重做一批不会重发。奖励号在事务外预分配，没用完的作废。返回是否已经翻到 SETTLED。
        """
        reward_ids = [await self.store.next_id() for _ in range(self.sweep_batch_size)]

        async def work(tx: TournamentTx) -> bool:
            season = await tx.get(SeasonRow, season_id, lock=True)
            if season.stage != STAGE_KNOCKOUT:
                return season.stage == STAGE_SETTLED
            if not season.settle_step:
                # 没开工就发奖会绕过观赛闸，发奖期间还可能落进新的助威与预测
                raise RuntimeError("tournament settlement batch before settlement began")
            step = {
                SETTLE_MEMBERS: self._member_rewards, SETTLE_CHEERS: self._cheer_rewards,
                SETTLE_PREDICTIONS: self._prediction_rewards,
            }[season.settle_step]
            scanned, rewards = await step(tx, season)
            await tx.insert_ignore(*(
                self._reward_row(season_id, player_id, tier, squad_id, final_rank, reward_id, stamp)
                for (player_id, tier, squad_id, final_rank), reward_id in zip(rewards, reward_ids)
            ))
            if len(scanned) == self.sweep_batch_size:
                await tx.update(season, settle_cursor_player_id=scanned[-1].player_id, updated_ms=stamp)
                return False
            if season.settle_step < SETTLE_PREDICTIONS:
                await tx.update(season, settle_step=season.settle_step + 1, settle_cursor_player_id=0, updated_ms=stamp)
                return False
            await tx.update(season, stage=STAGE_SETTLED, settle_cursor_player_id=0, settled_ms=stamp, updated_ms=stamp)
            return True

        return await self._run(work)

    async def _settlement_page(self, tx: TournamentTx, cls, season: SeasonRow, *, lock: bool = False) -> list:
        return await tx.select(
            cls, season_id=season.season_id, player_id__gt=season.settle_cursor_player_id, order=("player_id",),
            limit=self.sweep_batch_size, lock=lock,
        )

    async def _member_rewards(self, tx: TournamentTx, season: SeasonRow) -> tuple[list, list[tuple]]:
        members = await self._settlement_page(tx, MemberRow, season)
        squads = await self._squads_by_id(tx, (m.squad_id for m in members))
        # 注销的人没有人能领，不发。只读不锁：手里已有赛季行，再锁护栏行次序就反了。
        # 他的收尾删奖励之前也锁这一季的赛季行，谁先提交都不会漏
        removed = await tx.removed_players(m.player_id for m in members)
        rewards = []
        for member in members:
            squad = squads.get(member.squad_id)
            if member.player_id in removed or squad is None or squad.state not in (
                SQUAD_REGISTERED, SQUAD_ELIMINATED, SQUAD_CHAMPION
            ):
                continue
            tier = self.catalog.reward_for_placement(squad.final_rank, squad.qualifier_played)
            if tier is not None:
                rewards.append((member.player_id, tier, squad.squad_id, squad.final_rank))
        return members, rewards

    async def _cheer_rewards(self, tx: TournamentTx, season: SeasonRow) -> tuple[list, list[tuple]]:
        """助威的队进了四强的发纪念礼。取行时加锁：助威的人正好在注销就等他的收尾提交，行没了便不发；竞猜礼同样。"""
        tier = self.catalog.cheer_reward()
        top = {
            s.squad_id for s in await tx.select(SquadRow, season_id=season.season_id, final_rank__gte=1, final_rank__lte=4)
        }
        if tier is None or not top:
            return [], []
        cheers = await self._settlement_page(tx, CheerRow, season, lock=True)
        rewarded = [c for c in cheers if c.squad_id in top]
        if rewarded:
            await tx.update_where(
                CheerRow, {"rewarded": True}, season_id=season.season_id, player_id__in=[c.player_id for c in rewarded]
            )
        return cheers, [(c.player_id, tier, c.squad_id, 0) for c in rewarded]

    async def _prediction_rewards(self, tx: TournamentTx, season: SeasonRow) -> tuple[list, list[tuple]]:
        tier = self.catalog.prediction_reward()
        if tier is None or not self.rule.prediction_enabled:
            return [], []
        predictors = await self._settlement_page(tx, PredictorRow, season, lock=True)
        return predictors, [(p.player_id, tier, 0, 0) for p in predictors if p.hit_count >= self.min_prediction_hits]

    def _reward_row(
        self, season_id: int, player_id: int, tier: TournamentRewardSpec, squad_id: int, final_rank: int,
        reward_id: int, stamp: int,
    ) -> RewardRow:
        """邮件文案与附件在结算时冻结进行里：领奖重发只读行，同一条奖励的邮件请求恒为同一原件。"""
        attachments = self.protocol.message("mailpb.MailAttachments")
        if tier.gold_amount:
            attachments.currencies.add(currency_type=BIND_GOLD_CURRENCY_TYPE, amount=tier.gold_amount)
        for item_id, count in tier.items:
            attachments.items.add(config_id=item_id, count=count)
        mail_title, mail_body = reward_mail_text(tier.id)
        return RewardRow(
            season_id=season_id, player_id=player_id, tier_kind=tier.tier_kind, reward_id=reward_id, squad_id=squad_id,
            final_rank=final_rank, tier_id=tier.id, gold_amount=tier.gold_amount,
            attachments=attachments.SerializeToString(deterministic=True), title_code=tier.title_code,
            badge_code=tier.badge_code, delivery_state=DELIVERY_CLAIMABLE, updated_ms=stamp, mail_title=mail_title,
            mail_body=mail_body,
        )

    async def _open_next_season(self, tx: TournamentTx, season_id: int, stamp: int) -> None:
        season = await tx.get(SeasonRow, season_id, lock=True)
        if season.stage == STAGE_SETTLED and stamp >= season.end_ms:
            await tx.insert_ignore(self._new_season(season_id + 1, stamp))

    async def current_season(self) -> tuple[SeasonRow, Message]:
        """当前赛季的行与给客户端的视图。"""
        async def work(tx: TournamentTx) -> tuple[SeasonRow, Message]:
            season = await self._season(tx, await tx.now_ms())
            return season, await self._current_season_view(tx, season)

        return await self._run(work)

    # -- 领奖与公开回放 ------------------------------------------------------------------------------------

    async def claimable_rewards(self, player_id: int, season_id: int) -> list[RewardRow]:
        where = {"season_id": season_id} if season_id else {}
        return await self._run(lambda tx: tx.select(
            RewardRow, player_id=player_id, delivery_state=DELIVERY_CLAIMABLE, order=("-season_id", "tier_kind"), **where
        ))

    async def mark_reward_claimed(
        self, caller: CallerIdentity, season_id: int, tier_kind: int, mail_id: int
    ) -> Message:
        """幂等标记一条奖励已领取，返回它的视图。"""
        async def work(tx: TournamentTx) -> Message:
            await self._lock_actor(tx, caller)
            reward = await tx.get(RewardRow, season_id, caller.player_id, tier_kind, lock=True)
            if reward is None:
                raise _refuse(ERR_MATCH_TOURNAMENT_REWARD_UNAVAILABLE)
            if reward.delivery_state == DELIVERY_CLAIMABLE:
                stamp = await tx.now_ms()
                await tx.update(
                    reward, delivery_state=DELIVERY_CLAIMED, mail_id=mail_id, claimed_ms=stamp, updated_ms=stamp
                )
            return self._reward_view(reward)

        return await self._run(work)

    async def is_public_knockout_replay(self, battle_id: int) -> bool:
        """这一局是不是允许全服公开回放的淘汰赛对局；局行记着每一局，对局行上只有最近一局的战斗号。"""
        if not battle_id or not self.rule.public_knockout_replay:
            return False

        async def work(tx: TournamentTx) -> bool:
            for cls in (MatchGameRow, MatchRow):
                found = await tx.select(cls, battle_id=battle_id, limit=1)
                if found:
                    return found[0].phase == PHASE_KNOCKOUT
            return False

        return await self._run(work)
