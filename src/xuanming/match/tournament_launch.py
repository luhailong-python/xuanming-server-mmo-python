"""群仙问道赛一次开局的生命周期，以及成局侧、删角收尾事务里要顺带改的赛事行（对照 Go ``authority/tournament_launch.go``、``tournament_purge.go``）。

对局行的 ``updated_ms`` 每写一次都严格变大（``next_stamp``），既是时刻也是行版本。一次开局由「双方都就绪的那一刻」标识：
转 READY 时写进 ``updated_ms`` 的时刻就是直接开局意图键的 ``request_low``。由此：

- 绑定在成局事务里做：对局仍是这次就绪才绑，不是就整笔回滚；
- 每次重开都是新的就绪时刻、新的意图键，旧的一局挡不住下一次；
- 没打成（ABORT、发房前失败）由成局侧在写成局作废的同一事务里退回可重开的状态（``release_battle``）；建房前就失败的由
  发起方按就绪时刻释放（``release_launch``），发起方中途退出的由驱动兜底。

READY 行只由绑定与释放改写，别的写入口碰到 READY 原样返回。
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from dataclasses import dataclass, replace

from google.protobuf.message import DecodeError, Message

from ..protocol import Protocol
from .errors import ERR_MATCH_TOURNAMENT_MATCH_NOT_READY, MatchBusinessError
from .model import (
    MODE_SEASON_TOURNAMENT,
    PURGE_BATCH_ROWS,
    PURGE_BATCH_STATEMENTS,
    TICKET_STATE_READY,
    DirectBattleStart,
    probe_latencies,
    ticket_blocks_player,
)
from .tournament_rows import (
    CheerRow,
    InviteRow,
    MatchGameRow,
    MatchRow,
    MemberRow,
    PredictionRow,
    PredictorRow,
    RewardRow,
    SeasonRow,
    SquadRow,
    TournamentTx,
)
from .tournament_rules import (
    DEFAULT_INTERMISSION_SEC,
    INVITE_PENDING,
    INVITE_VOID,
    MATCH_FORFEIT,
    MATCH_IN_BATTLE,
    MATCH_INTERMISSION,
    MATCH_READY,
    MATCH_WAITING_OPPONENT,
    PHASE_KNOCKOUT,
    PHASE_QUALIFIER,
    PHASE_WARMUP,
    ROLE_CAPTAIN,
    ROLE_STARTER,
    ROLE_SUBSTITUTE,
    SQUAD_DISBANDED,
    SQUAD_DRAFT,
    SQUAD_REGISTERED,
    decode_lineup,
)

logger = logging.getLogger(__name__)

LAUNCH_RETRY_MS = 15_000  # 局间开局没发出去，隔这么久再试
DEFAULT_INTERMISSION_MS = DEFAULT_INTERMISSION_SEC * 1000

# 一局没打成的原因
LAUNCH_FAILED = 1  # 局没开始：开局没发出去，或发房前失败
GAME_VOIDED = 2  # 局开过但作废（ABORT）


def next_stamp(stamp: int, previous_updated_ms: int) -> int:
    """写对局行时的 ``updated_ms``：取库时钟，但严格大于这一行上一次写入（各库节点时钟可能差几毫秒）。"""
    return max(stamp, previous_updated_ms + 1)


@dataclass(frozen=True, slots=True)
class LaunchSpec:
    """双方已就绪、可以直接建房的一局。"""

    match: MatchRow
    squad_a: SquadRow
    squad_b: SquadRow
    battle_config_id: int
    skill_ban_slots: int
    game_battle_ids: tuple[int, ...] = ()  # 这一局之前各局的战斗号

    @property
    def ready_ms(self) -> int:
        return self.match.updated_ms

    @property
    def lineups(self) -> tuple[tuple[int, ...], tuple[int, ...]]:
        return decode_lineup(self.match.lineup_a), decode_lineup(self.match.lineup_b)


# -- 能不能开战 --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Fighters:
    """一批参赛者此刻的开战条件。只作开局前的筛选，成局事务照样逐人复核。"""

    regions: dict[int, dict[int, int]]  # 区域探测有效的人 -> 硬延迟内可用的机房及 RTT
    busy: frozenset[int]  # 票被别的排队或对局占着的人
    probe_required: bool  # 没开网络探测的部署不看探测，只看占用；不在线的在建房前由在线状态拦下

    def can_fight(self, *lineups: Iterable[int]) -> bool:
        """这几个阵容的人都能开战，要求探测时还得至少有一个机房对所有人都够快。空阵容不能开战。"""
        common: set[int] | None = None
        for lineup in lineups:
            if not lineup:
                return False
            for player_id in lineup:
                if player_id in self.busy:
                    return False
                if self.probe_required:
                    regions = self.regions.get(player_id, {})
                    common = set(regions) if common is None else common & set(regions)
                    if not common:
                        return False
        return True

    def probed(self, lineup: Iterable[int]) -> bool:
        """这个阵容的人探测都有效。离线超过探测有效期的人没有，驱动据此撤掉离线队的等待单。"""
        return bool(lineup) and (not self.probe_required or all(p in self.regions for p in lineup))

    def best_region(self, player_ids: Iterable[int], available: Iterable[int]) -> int:
        """全员都够快的机房里挑最慢的人最快的那个，其次总延迟小、机房号小；没有回 0。"""
        candidates = [
            (max(rtts), sum(rtts), region)
            for region in set(available)
            if (rtts := [self.regions.get(p, {}).get(region, 0) for p in player_ids]) and all(rtts)
        ]
        return min(candidates)[2] if candidates else 0


async def load_fighters(
    tx: TournamentTx, protocol: Protocol, player_ids: Iterable[int], stamp: int, *, hard_latency_ms: int, probe_required: bool
) -> Fighters:
    """一次查出这些人的探测与票。

    刚打完一局、结算还没入账的票不算占着：开局前会先释放它，没落完的那次开局失败，按就绪时刻退回再试。
    """
    profiles, tickets = await tx.fighters(sorted(set(player_ids)))
    regions = {}
    for player_id, (payload, expires_ms) in profiles.items():
        if expires_ms > stamp:
            try:
                profile = protocol.parse("match.MatchNetworkProfile", payload)
            except DecodeError:
                continue  # 认不出的档案按没探测处理，玩家重新探测即可
            latencies = probe_latencies(profile, stamp, hard_latency_ms)
            if latencies:
                regions[player_id] = latencies
    busy = frozenset(
        player_id for player_id, ticket in tickets.items()
        if ticket_blocks_player(ticket, stamp) and int(ticket.state) != TICKET_STATE_READY
    )
    return Fighters(regions, busy, probe_required)


# -- 没打成：退回可重开的状态 --------------------------------------------------------------------------


def _close_entry(row: MatchRow, stamp: int) -> None:
    row.state = MATCH_FORFEIT
    row.squad_b_id, row.lineup_b, row.ready_b = 0, b"", False
    row.finished_ms = stamp


def reopened(match: MatchRow, cause: int, absent_a: bool, absent_b: bool, stamp: int, intermission_ms: int) -> MatchRow:
    """一局没打成之后对局行该是什么样。

    - 海选：局没开始的，缺席的一方退出、另一方留在原等待单上继续等（认不出谁缺席就是 B 退出），两方都缺席就关单；
      作废的关单（多在开打十几分钟之后，自动再配会把走开的人拉进新局）。关单清掉 B，不计这一对的交手。
    - 热身：关单。
    - 淘汰赛首局前：回等待；局没开始的只撤缺席一方的就绪（认不出就两方都撤），作废的两方都撤。
    - 淘汰赛局间：回换阵；局没开始的 15 秒后再试，开局时刻不变；作废的给满一段换阵时间，开局时刻顺延。
    """
    row = replace(match, battle_id=0, updated_ms=next_stamp(stamp, match.updated_ms))
    if row.phase == PHASE_QUALIFIER:
        if cause == GAME_VOIDED or (absent_a and absent_b):
            _close_entry(row, stamp)
            return row
        if absent_a:
            row.squad_a_id, row.lineup_a = row.squad_b_id, row.lineup_b
        row.squad_b_id, row.lineup_b, row.ready_a, row.ready_b = 0, b"", True, False
        row.state = MATCH_WAITING_OPPONENT
    elif row.phase == PHASE_KNOCKOUT:
        row.ready_a = row.ready_b = False
        if row.wins_a == 0 and row.wins_b == 0:
            row.state = MATCH_WAITING_OPPONENT
            if cause == LAUNCH_FAILED and absent_a != absent_b:
                row.ready_a, row.ready_b = not absent_a, not absent_b
            return row
        row.state = MATCH_INTERMISSION
        if cause == GAME_VOIDED:
            row.intermission_deadline_ms = row.scheduled_start_ms = stamp + intermission_ms
        else:
            row.intermission_deadline_ms = stamp + LAUNCH_RETRY_MS
    else:
        _close_entry(row, stamp)
    return row


async def _reopen(
    tx: TournamentTx, match: MatchRow, cause: int, culprits: Iterable[int], stamp: int, intermission_ms: int
) -> None:
    absent = set(culprits)
    row = reopened(
        match, cause, bool(absent.intersection(decode_lineup(match.lineup_a))),
        bool(absent.intersection(decode_lineup(match.lineup_b))), stamp, intermission_ms,
    )
    await tx.update(
        row, squad_a_id=row.squad_a_id, squad_b_id=row.squad_b_id, lineup_a=row.lineup_a, lineup_b=row.lineup_b,
        ready_a=row.ready_a, ready_b=row.ready_b, state=row.state, battle_id=0,
        scheduled_start_ms=row.scheduled_start_ms, intermission_deadline_ms=row.intermission_deadline_ms,
        finished_ms=row.finished_ms, updated_ms=row.updated_ms,
    )


async def release_launch(
    tx: TournamentTx, match_id: int, ready_ms: int, intermission_ms: int, culprits: Iterable[int] = ()
) -> None:
    """这次就绪没开出局：按就绪时刻退回可重开的状态。对局已开打、已被释放或又就绪了一次，都不动。"""
    match = await tx.get(MatchRow, match_id, lock=True)
    if match is not None and match.state == MATCH_READY and match.updated_ms == ready_ms:
        await _reopen(tx, match, LAUNCH_FAILED, culprits, await tx.now_ms(), intermission_ms)


async def release_battle(
    tx: TournamentTx, formation: Message, cause: int, intermission_ms: int, culprits: Iterable[int] = ()
) -> None:
    """这一局没打成。由成局侧在写成局作废的同一事务里调用；只认仍在打这一局的对局行，并删掉没打完的局行。"""
    if int(formation.mode) != MODE_SEASON_TOURNAMENT:
        return
    battle_id = int(formation.battle_id)
    found = await tx.select(MatchRow, battle_id=battle_id, state=MATCH_IN_BATTLE, limit=1, lock=True)
    if not found:
        return
    await tx.delete_where(MatchGameRow, battle_id=battle_id, finished_ms=0)
    await _reopen(tx, found[0], cause, culprits, await tx.now_ms(), intermission_ms)


# -- 成局事务里的核对与绑定 ----------------------------------------------------------------------------


async def lock_launch(tx: TournamentTx, start: DirectBattleStart) -> MatchRow:
    """锁住这次开局的对局行。它已不是意图键记的那次就绪（释放过、又就绪过、已开打、换了局次）就不让成局。"""
    match = await tx.get(MatchRow, start.owner_id, lock=True)
    if (
        match is None
        or match.state != MATCH_READY
        or match.updated_ms != start.request_low
        or max(match.current_game_index, 1) != start.request_high
    ):
        raise MatchBusinessError(ERR_MATCH_TOURNAMENT_MATCH_NOT_READY)
    return match


async def bind_launch(tx: TournamentTx, match: MatchRow, battle_id: int, stamp: int) -> None:
    """把这次就绪绑到刚建的成局：对局转在打，局行记下战斗号（回放与结果幂等都认它）。"""
    await tx.update(
        match, battle_id=battle_id, state=MATCH_IN_BATTLE, intermission_deadline_ms=0,
        updated_ms=next_stamp(stamp, match.updated_ms),
    )
    game_index = max(match.current_game_index, 1)
    game = await tx.get(MatchGameRow, match.match_id, game_index, lock=True)
    if game is not None:
        await tx.update(game, battle_id=battle_id, leyline_element=match.current_leyline_element)
        return
    await tx.insert(MatchGameRow(
        match_id=match.match_id, game_index=game_index, season_id=match.season_id, phase=match.phase,
        battle_id=battle_id, leyline_element=match.current_leyline_element,
    ))


# -- 名单：退队、踢人与注销共用 -------------------------------------------------------------------------


async def squad_members(tx: TournamentTx, squad_id: int) -> list[MemberRow]:
    """名单按角色、首发位、入队时间排：交接队长、默认首发都照这个次序。"""
    return await tx.select(MemberRow, squad_id=squad_id, order=("role", "starter_slot", "joined_ms"))


async def remove_draft_member(tx: TournamentTx, squad: SquadRow, player_id: int, stamp: int) -> list[MemberRow]:
    """从草稿队里去掉一人（调用方已锁本队），就地改 ``squad``、返回剩下的名单；走的是最后一人就解散，返回空名单。"""
    await tx.delete_where(MemberRow, season_id=squad.season_id, player_id=player_id)
    # 本队的热身等待单记着旧阵容，走的人可能在里面：关单，队长按新名单重新按开始。已就绪或在打的照常打完
    for entry in await tx.select(
        MatchRow, season_id=squad.season_id, phase=PHASE_WARMUP, squad_a_id=squad.squad_id,
        state=MATCH_WAITING_OPPONENT, lock=True,
    ):
        await tx.update(entry, state=MATCH_FORFEIT, finished_ms=stamp, updated_ms=next_stamp(stamp, entry.updated_ms))
    remaining = await squad_members(tx, squad.squad_id)
    if not remaining:
        # 队名归一键带上队号，原名让给别人
        await tx.update(
            squad, state=SQUAD_DISBANDED, member_count=0, updated_ms=stamp,
            name_norm=f"__disbanded_{squad.squad_id}_{squad.name_norm}"[:190],
        )
        await tx.update_where(InviteRow, {"state": INVITE_VOID}, squad_id=squad.squad_id, state=INVITE_PENDING)
        return []
    if player_id == squad.captain_player_id:
        heir = remaining[0]
        await tx.update(heir, role=ROLE_CAPTAIN, starter_slot=max(heir.starter_slot, 1))
        squad.captain_player_id = heir.player_id
    await tx.update(
        squad, captain_player_id=squad.captain_player_id, member_count=len(remaining), updated_ms=stamp
    )
    return remaining


def champion_member_summary(members: Iterable[Message]) -> str:
    """把冠军名册拼成一行，没有名字的写 #玩家编号。"""
    return " / ".join(m.player_name or f"#{m.player_id}" for m in members)


# -- 注销 --------------------------------------------------------------------------------------------
# 助威、竞猜、竞猜榜、奖励、收到的邀请只属于他，整删；草稿队按退队处理；报名以后的成员行、对局 MVP、冠军名册是全队和全服共有的
# 战绩，只去掉他的名字；他是队长就把队长交给队友。助威、竞猜的分片计数只有数，不减。
# 赛季只增不删，所以「哪几季有他」一条语句找出来，不逐季各查一遍。这些表的主键都以赛季打头，带上赛季集合才走得到索引。
# 两个函数的调用方都已锁住他的护栏行、核过是墓碑；返回 True 表示清了一批还没完，先提交再接着来。


async def purge_tournament_seasons(tx: TournamentTx, protocol: Protocol, player_id: int) -> bool:
    """清一批他在队里的赛季，从旧到新。成员行上的名字还在就是没清过。

    入队时没查到名字的人名字本来就是空的：往季的队都打完了，没有要做的；当前这一季由 ``purge_tournament_leftovers`` 补做。
    """
    seasons = [season.season_id for season in await tx.select(SeasonRow)]
    named = await tx.select(
        MemberRow, order=("season_id",), limit=PURGE_BATCH_STATEMENTS // 6,  # 一季最多 6 条语句
        season_id__in=seasons, player_id=player_id, player_name__ne="",
    )
    if not named:
        return False
    stamp = await tx.now_ms()
    for member in named:
        await _purge_member(tx, protocol, member.season_id, player_id, stamp)
    return True


async def purge_tournament_leftovers(tx: TournamentTx, protocol: Protocol, player_id: int) -> bool:
    """清问道赛里其余的行，排在 ``purge_tournament_seasons`` 之后。"""
    seasons = [season.season_id for season in await tx.select(SeasonRow, order=("season_id",))]
    if not seasons:
        return False
    # 总决赛 MVP 的名字抄自对局行，不是成员行：上一步清过这一季、对局行还没清，决赛正好这时落定，旧名字就又进了赛季行。
    # 所以按他的编号再清一遍。先往季后当前这一季，赛季行仍是从旧到新加锁
    await tx.update_where(
        SeasonRow, {"final_mvp_player_name": ""}, final_mvp_player_id=player_id, final_mvp_player_name__ne=""
    )
    # 当前这一季不看名字再做一遍：没查到名字的上一步选不中，队伍却还要交接。做过的再做一遍什么都不变
    await _purge_member(tx, protocol, seasons[-1], player_id, await tx.now_ms())
    for cls in (CheerRow, PredictionRow, PredictorRow):
        if await tx.delete_page(cls, PURGE_BATCH_ROWS, season_id__in=seasons, player_id=player_id) == PURGE_BATCH_ROWS:
            return True
    # MVP 名字放在成员行之后清：战果落定先锁成员行读名字、再写进对局行，那边要么已写完、要么读到空名字
    cleared = await tx.update_where(
        MatchRow, {"mvp_player_name": ""}, limit=PURGE_BATCH_ROWS, mvp_player_id=player_id, mvp_player_name__ne=""
    )
    return (
        cleared == PURGE_BATCH_ROWS
        or await tx.delete_page(RewardRow, PURGE_BATCH_ROWS, player_id=player_id) == PURGE_BATCH_ROWS
        or await tx.delete_page(InviteRow, PURGE_BATCH_ROWS, invitee_player_id=player_id) == PURGE_BATCH_ROWS
    )


async def _purge_member(tx: TournamentTx, protocol: Protocol, season_id: int, player_id: int, stamp: int) -> None:
    member = await tx.get(MemberRow, season_id, player_id)
    if member is None:
        return
    # 先锁赛季行：决赛落定也先锁它、再读名单写名册，谁先谁后名册里都不会留下他
    season = await tx.get(SeasonRow, season_id, lock=True)
    await _leave_squad_on_purge(tx, member.squad_id, player_id, stamp)
    await tx.update_where(MemberRow, {"player_name": ""}, season_id=season_id, player_id=player_id)
    changes = {}
    if season.final_mvp_player_id == player_id:
        changes["final_mvp_player_name"] = ""
    roster = protocol.parse("match.MatchTournamentChampionMembersBlob", season.champion_members_blob)
    for champion in roster.members:
        if int(champion.player_id) == player_id:
            champion.player_name = ""
            changes["champion_member_summary"] = champion_member_summary(roster.members)
            changes["champion_members_blob"] = roster.SerializeToString(deterministic=True)
    if changes:
        await tx.update(season, **changes)


async def _leave_squad_on_purge(tx: TournamentTx, squad_id: int, player_id: int, stamp: int) -> None:
    squad = await tx.get(SquadRow, squad_id, lock=True)
    if squad is None:
        return
    if squad.state == SQUAD_DRAFT:
        # 名单还没锁，留着一个不在了的人白占名额；他要是队长，这支队就再没人能邀人、报名
        await remove_draft_member(tx, squad, player_id, stamp)
        return
    if squad.state != SQUAD_REGISTERED or squad.captain_player_id != player_id:
        return
    members = await squad_members(tx, squad_id)
    leaving = next((m for m in members if m.player_id == player_id), None)
    others = [m for m in members if m.player_id != player_id]
    # 不能看名字空不空来认注销的：入队时没查到名字的人也是空的。队友都注销了就不动
    removed = await tx.removed_players(m.player_id for m in others)
    heir = next((m for m in others if m.player_id not in removed), None)
    if heir is None:
        return
    if leaving is not None:
        await tx.update(leaving, role=ROLE_STARTER if leaving.starter_slot else ROLE_SUBSTITUTE)
    await tx.update(heir, role=ROLE_CAPTAIN)
    await tx.update(squad, captain_player_id=heir.player_id, updated_ms=stamp)
