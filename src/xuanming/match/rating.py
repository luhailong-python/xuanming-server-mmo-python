"""Elo 评分计算、幂等落账与排行榜发件箱投递器（RankOutboxPublisher）。

与 Go ``go/match/internal/ratingrule/ratingrule.go``、``internal/authority/rating.go``、
``internal/authority/rank_publisher.go`` 及 ``internal/logic/rating.go`` 保持语义逐项一致。
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace

from google.protobuf.message import Message

from ..grpc_runtime import sign_service_call
from ..protocol import Protocol
from .errors import BattleOutcomeOriginalError
from .model import MODE_1V1, MODE_5V5, MODE_PVP_TEAM
from .rows import (
    MatchTx,
    RankedSeasonRow,
    RankOutboxRow,
    RankRemovalRow,
    RankSourceRow,
    RatingAppliedRow,
    RatingRow,
)
from .tournament_rows import DuplicateRowError
from .work_owner import owns, rank_source_work

logger = logging.getLogger(__name__)

# -- 评分与投榜常量 -----------------------------------------------------------------------------------

DEFAULT_RATING_CENTI = 150_000
ELO_K_CENTI = 3200  # K = 32 × 100
RANK_SOURCE_SHARDS = 64

# 计分模式 -> RankBoardType（与 proto/rank/rank.proto 严格对齐）
RANK_BOARD_TYPES: dict[int, int] = {
    MODE_1V1: 1,       # RANK_BOARD_TYPE_MATCH_1V1
    MODE_5V5: 2,       # RANK_BOARD_TYPE_MATCH_5V5
    MODE_PVP_TEAM: 3,  # RANK_BOARD_TYPE_MATCH_PVP_TEAM
}

RANK_SCOPE_GLOBAL = 1
RANK_SUBMIT_SET = 2

OPEN_RANK_GENERATION_PATH = "/rankpb.RankAdmin/OpenRankGeneration"
SUBMIT_RANK_SCORES_PATH = "/rankpb.RankAdmin/SubmitRankScores"
REMOVE_RANK_ENTRY_PATH = "/rankpb.RankAdmin/RemoveRankEntry"

# rank 服务移除条目时的可忽略终态码（榜不存在或已封榜）
_RANK_ERR_BOARD_NOT_FOUND = 21000
RANK_ERR_GENERATION_CLOSED = 21001

# eBattleOutcome
_BATTLE_OUTCOME_SIDE_A_WIN = 1
_BATTLE_OUTCOME_SIDE_B_WIN = 2
_BATTLE_OUTCOME_DRAW = 3

RATING_OUTCOME_APPLIED = "applied"
RATING_OUTCOME_DUPLICATE = "duplicate"
RATING_OUTCOME_IGNORED = "ignored"


# -- 不可变数据模型 -----------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RatingApplyResult:
    """单场对局 Elo 落账的权威结果。"""

    outcome: str  # applied | duplicate | ignored
    battle_id: int
    mode: int
    shard: int = 0
    source_cursor: int = 0
    unpublished: bool = False  # 来源已停写：评分照记，不进榜


@dataclass(frozen=True, slots=True)
class RankPublishStats:
    """单轮排行榜发件箱投递统计。"""

    boards_opened: int = 0
    batches_submitted: int = 0
    batches_duplicated: int = 0
    removals_processed: int = 0
    errors: int = 0


# -- 纯计算与规则函数 ---------------------------------------------------------------------------------


def is_rated_mode(mode: int) -> bool:
    """报告该匹配模式是否参与 Elo 评分与投榜（1V1 / 5V5 / PVP_TEAM）。"""
    return int(mode) in RANK_BOARD_TYPES


def rank_board_type(mode: int) -> int | None:
    """返回计分模式对应的 ``RankBoardType``，非计分模式返回 ``None``。"""
    return RANK_BOARD_TYPES.get(int(mode))


def rank_source_shard(battle_id: int) -> int:
    """按对局 ID 对 64 取模定位投榜来源片。"""
    return int(battle_id) % RANK_SOURCE_SHARDS


def round_half_away_from_zero(value: float) -> int:
    """与 Go ``math.Round`` 一致的四舍五入（远离零取整）。"""
    if value >= 0.0:
        return int(math.floor(value + 0.5))
    return int(math.ceil(value - 0.5))


def compute_elo_delta(team_a_ratings: list[int], team_b_ratings: list[int], score_a: float) -> int:
    """按队伍平均分计算 A 方 Elo 分差（单位：百分之一分，K=32）。"""
    if not team_a_ratings or not team_b_ratings:
        raise ValueError("team ratings must be non-empty")
    avg_a = sum(r / 100.0 for r in team_a_ratings) / len(team_a_ratings)
    avg_b = sum(r / 100.0 for r in team_b_ratings) / len(team_b_ratings)
    expected_a = 1.0 / (1.0 + math.pow(10.0, (avg_b - avg_a) / 400.0))
    return round_half_away_from_zero(ELO_K_CENTI * (score_a - expected_a))


def _side_has_active_unit(settlements, team_index: int) -> bool:
    for settlement in settlements:
        if int(settlement.player_team_index) != team_index:
            continue
        if not bool(settlement.is_dead) and not bool(settlement.fled):
            return True
        for pet in settlement.pets:
            if not bool(pet.is_dead):
                return True
    return False


def rated_score_a(event: Message, round_limit: int = 0) -> tuple[float, str, bool]:
    """将 ``BattleResultEvent`` 换算为 A 方（team 0）Elo 得分：(score_a, round_cap_basis, is_rated)。"""
    outcome = int(event.outcome)
    if outcome == _BATTLE_OUTCOME_SIDE_A_WIN:
        return 1.0, "", True
    if outcome == _BATTLE_OUTCOME_DRAW:
        return 0.5, "", True
    if outcome != _BATTLE_OUTCOME_SIDE_B_WIN:
        return 0.0, "", False
    if int(event.settlement_format_version) == 1:
        if _side_has_active_unit(event.settlements, 0):
            return 0.5, "survivors", True
        return 0.0, "", True
    if round_limit > 0 and int(event.total_rounds) >= round_limit:
        return 0.5, "round_limit", True
    return 0.0, "", True


def split_result_teams(event: Message) -> tuple[list[int], list[int], bool]:
    """从 ``BattleResultEvent`` 拆分恰好两支非空队伍（team_index 0 与 1）。"""
    if len(event.teams) != 2:
        return [], [], False
    team_a: list[int] = []
    team_b: list[int] = []
    for team in event.teams:
        tid = int(team.team_index)
        if tid == 0:
            team_a.extend(int(pid) for pid in team.player_ids)
        elif tid == 1:
            team_b.extend(int(pid) for pid in team.player_ids)
        else:
            return [], [], False
    if not team_a or not team_b:
        return [], [], False
    return team_a, team_b, True


# -- 入账与投榜来源（在调用方给的行事务里跑）---------------------------------------------------------


async def claim_rating(tx: MatchTx, event: Message, stamp: int) -> bool:
    """登记这一局已入账。同一份结果重放返回 False；同一局换了内容抛 ``BattleOutcomeOriginalError``。"""
    battle_id = int(event.battle_id)
    digest = hashlib.sha256(event.SerializeToString(deterministic=True)).digest()
    try:
        await tx.insert(RatingAppliedRow(battle_id=battle_id, payload_digest=digest, applied_ms=stamp))
        return True
    except DuplicateRowError:
        prior = await tx.get(RatingAppliedRow, battle_id)
        if prior is None or prior.payload_digest != digest:
            raise BattleOutcomeOriginalError(f"rating replay digest mismatch battle_id={battle_id}") from None
        return False


async def lock_rating(tx: MatchTx, player_id: int, mode: int, stamp: int) -> RatingRow:
    return await tx.lock_row(
        RatingRow(
            player_id=player_id, mode=mode, rating_centi=DEFAULT_RATING_CENTI, updated_ms=stamp, score_changed_ms=stamp
        )
    )


def advance_rating(row: RatingRow, change_centi: int, stamp: int) -> None:
    """计一局：分数不低于 0，分数没变就不动达成时刻。"""
    after = max(0, row.rating_centi + change_centi)
    if after != row.rating_centi:
        row.score_changed_ms = stamp
    row.rating_centi, row.games, row.updated_ms = after, row.games + 1, stamp


def ratings_before(rows: dict[int, RatingRow], team: list[int]) -> list[int]:
    """一队开打前的评分；没有行的（已经注销）按默认分算。"""
    return [rows[pid].rating_centi if pid in rows else DEFAULT_RATING_CENTI for pid in team]


def result_members(team_a: list[int], team_b: list[int]) -> list[int]:
    """两队成员按 ID 升序，就是评分行的加锁顺序。"""
    members = sorted([*team_a, *team_b])
    if members[0] == 0 or len(set(members)) != len(members):
        raise ValueError("battle result has an empty or duplicate member")
    return members


async def append_rank_batch(
    tx: MatchTx, protocol: Protocol, source: RankSourceRow, battle_id: int, generation: int, entries: list[dict]
) -> RatingApplyResult:
    """把这一局的成绩追加到已锁住的来源片。来源停写后到的局评分照记，不进榜。"""
    result = RatingApplyResult(
        outcome=RATING_OUTCOME_APPLIED, battle_id=battle_id, mode=source.mode, shard=source.shard,
        unpublished=bool(entries) and source.stopped,
    )
    if not entries or source.stopped:
        return result
    cursor = source.produced_cursor + 1
    batch = protocol.message(
        "rankpb.SubmitRankScoresRequest",
        generation=generation, source_epoch=source.source_epoch, source_shard=source.shard, source_cursor=cursor,
        request_id=battle_id, mode=RANK_SUBMIT_SET,
    )
    for entry in entries:
        batch.entries.add(**entry)
    await tx.insert(
        RankOutboxRow(
            source_epoch=source.source_epoch, mode=source.mode, shard=source.shard, source_cursor=cursor,
            request_id=battle_id, entries=batch.SerializeToString(deterministic=True),
        )
    )
    await tx.update(source, produced_cursor=cursor)
    return replace(result, source_cursor=cursor)


async def apply_rating(
    tx: MatchTx, protocol: Protocol, event: Message, team_a: list[int], team_b: list[int], score_a: float
) -> RatingApplyResult:
    """普通计分局入账：Elo、投榜批次同一事务落库。

    锁序：参战者的护栏行 → 去重行 → 本模式本片的来源行 → 按 ID 升序的评分行。榜按 ``score_version``（本模式第几局）
    排先后，它在评分行锁下递增，与分数的先后一致。

    打完到入账之间注销了的人什么都不写：他的收尾清过评分、记过摘榜，再写就又上了榜。对手照常计分。
    """
    battle_id, mode, stamp = int(event.battle_id), int(event.match_mode), await tx.now_ms()
    members = result_members(team_a, team_b)
    removed = await tx.removed_players(members, lock=True)
    if not await claim_rating(tx, event, stamp):
        return RatingApplyResult(outcome=RATING_OUTCOME_DUPLICATE, battle_id=battle_id, mode=mode)
    source = await tx.lock_row(RankSourceRow(source_epoch=1, mode=mode, shard=rank_source_shard(battle_id)))
    rows = {pid: await lock_rating(tx, pid, mode, stamp) for pid in members if pid not in removed}
    delta = compute_elo_delta(ratings_before(rows, team_a), ratings_before(rows, team_b), score_a)
    for pid, row in rows.items():
        advance_rating(row, delta if pid in team_a else -delta, stamp)
    await tx.put(*rows.values())
    entries = [
        dict(entity_id=pid, score=row.rating_centi, achieved_ms=row.score_changed_ms, score_version=row.games)
        for pid, row in rows.items()
    ]
    return await append_rank_batch(tx, protocol, source, battle_id, 1, entries)


async def stop_rank_source(tx: MatchTx, source_epoch: int, mode: int) -> int:
    """停写一个计分模式的投榜来源，返回各片最终游标之和，就是封榜要核对的批次总数。

    没打过局的片也建出来标成停写，否则之后第一局会在那一片建出没停写的来源行。
    """
    total = 0
    for shard in range(RANK_SOURCE_SHARDS):
        source = await tx.lock_row(RankSourceRow(source_epoch=source_epoch, mode=mode, shard=shard, stopped=True))
        await tx.update(source, stopped=True)
        total += source.produced_cursor
    return total


# -- 排行榜发件箱投递器（RankOutboxPublisher）---------------------------------------------------------


class RankOutboxPublisher:
    """从 ``match_rank_outbox`` 按片顺序投递至 ``rankpb.RankAdmin``，并处理删角摘榜队列。

    所有出站请求均以调用方 ``"match"`` 及 ``RANK_PRODUCER_SECRET_MATCH`` 签名；
    投递失败或超时绝不推进本地 ``committed_cursor``，下次轮询重签同批原件幂等重投。
    """

    def __init__(
        self,
        protocol: Protocol,
        store,
        *,
        rank_call: Callable[[str, bytes], Awaitable[bytes]] | None,
        rank_secret: bytes,
        per_shard_limit: int = 4,
        removal_page_limit: int = 16,
        interval_sec: float = 2.0,
        round_budget_sec: float = 5.0,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self._rank_call = rank_call
        self._rank_secret = rank_secret
        self._per_shard_limit = per_shard_limit
        self._removal_page_limit = removal_page_limit
        self._interval_sec = interval_sec
        self._round_budget_sec = round_budget_sec
        self._deadline = 0.0
        self._clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)

    @property
    def configured(self) -> bool:
        return self._rank_call is not None and len(self._rank_secret) >= 32

    @property
    def _budget_left(self) -> bool:
        """这一轮还够不够再投一批。积压时投不完是常态，剩下的下一轮接着投。"""
        return time.monotonic() < self._deadline

    async def call(self, path: str, request: Message, response_type: str) -> Message:
        """以 match 的身份签名后调 rank 管理接口。"""
        sign_service_call(path, request, "match", int(self._clock_ms()), self._rank_secret)
        raw = await self._rank_call(path, request.SerializeToString(deterministic=True))
        return self.protocol.parse(response_type, raw)

    async def open_board(self, mode: int, source_epoch: int, season: RankedSeasonRow | None) -> tuple[int, bool]:
        """向 rank 打开这个来源世代的榜，返回 (榜 ID, 是不是刚建的)。论剑一季一张榜，其余计分模式共用第一代。"""
        board_type = rank_board_type(mode)
        if board_type is None:
            raise ValueError(f"mode {mode} is not a rated mode")
        req = self.protocol.message(
            "rankpb.OpenRankGenerationRequest",
            producer="match",
            source_epoch=source_epoch,
            request_id=board_type * 100_000 + source_epoch if season else board_type,
        )
        req.board.board_type = board_type
        req.board.scope = RANK_SCOPE_GLOBAL
        req.board.period = season.season_key if season else "all"
        req.board.generation = season.generation if season else 1
        resp = await self.call(OPEN_RANK_GENERATION_PATH, req, "rankpb.OpenRankGenerationResponse")
        if int(resp.error_message.id) != 0 or int(resp.board_id) == 0:
            raise RuntimeError(
                f"OpenRankGeneration rejected mode={mode} epoch={source_epoch} tip={int(resp.error_message.id)}"
            )
        return int(resp.board_id), not resp.duplicated

    async def _ensure_board(self, source_epoch: int, mode: int, shards: list[RankSourceRow]) -> tuple[int, bool]:
        """确保 ``(source_epoch, mode)`` 已在 rank 服务打开榜并绑定到全部来源片，返回 ``(board_id, opened_now)``。"""
        bound = {row.board_id for row in shards if (row.source_epoch, row.mode) == (source_epoch, mode)}
        boards = bound - {0}
        if len(boards) > 1:
            raise ValueError(f"inconsistent rank board_id across shards for epoch={source_epoch} mode={mode}")
        if boards and 0 not in bound:
            return boards.pop(), False
        season = None
        if mode == MODE_PVP_TEAM:
            seasons = await self.store.run_row_tx(
                lambda tx: tx.select(RankedSeasonRow, limit=1, source_epoch=source_epoch)
            )
            season = seasons[0] if seasons and seasons[0].season_key else None
        board_id = boards.pop() if boards else (season.rank_board_id if season else 0)
        opened_now = False
        if board_id == 0:
            board_id, opened_now = await self.open_board(mode, source_epoch, season)

        async def bind(tx: MatchTx) -> None:
            await tx.update_where(
                RankSourceRow, {"board_id": board_id}, source_epoch=source_epoch, mode=mode, board_id=0
            )
            if season is not None:
                await tx.update_where(
                    RankedSeasonRow, {"rank_board_id": board_id}, season_id=season.season_id, rank_board_id=0
                )

        await self.store.run_row_tx(bind)
        return board_id, opened_now

    async def _publish_shard(self, board_id: int, row: RankSourceRow) -> tuple[int, int]:
        """按片内游标顺序投递至多 ``per_shard_limit`` 批，返回 ``(submitted, duplicated)``。"""
        key = {"source_epoch": row.source_epoch, "mode": row.mode, "shard": row.shard}
        committed = row.committed_cursor
        submitted = duplicated = 0
        while (
            committed < row.produced_cursor and submitted + duplicated < self._per_shard_limit and self._budget_left
        ):
            entry = await self.store.run_row_tx(
                lambda tx, cursor=committed + 1: tx.get(RankOutboxRow, *key.values(), cursor)
            )
            if entry is None:
                raise RuntimeError(f"missing match_rank_outbox entry {key} cursor={committed + 1}")
            req = self.protocol.parse("rankpb.SubmitRankScoresRequest", entry.entries)
            req.ClearField("auth")
            req.board_id = board_id
            resp = await self.call(SUBMIT_RANK_SCORES_PATH, req, "rankpb.SubmitRankScoresResponse")
            reached = int(resp.committed_cursor)
            tip = int(resp.error_message.id)
            if tip != 0 or reached < int(req.source_cursor) or (reached > int(req.source_cursor) and not resp.duplicated):
                raise RuntimeError(
                    f"SubmitRankScores did not confirm contiguous cursor board_id={board_id} "
                    f"shard={row.shard} want={int(req.source_cursor)} got={reached} tip={tip}"
                )
            await self.store.run_row_tx(
                lambda tx, reached=reached: tx.update_where(
                    RankSourceRow, {"committed_cursor": reached}, **key, committed_cursor__lt=reached
                )
            )
            duplicated += bool(resp.duplicated)
            submitted += not resp.duplicated
            committed = reached
        return submitted, duplicated

    async def _publish_removals(self, latest_board: dict[int, tuple[int, int]]) -> tuple[int, int]:
        """投递删角产生的待摘榜记录，确认后删除本地行。``latest_board``：模式 -> 最新一代的 (世代, 榜 ID)。"""
        processed = 0
        errors = 0
        for row in await self.store.run_row_tx(lambda tx: tx.select(RankRemovalRow, limit=self._removal_page_limit)):
            generation, board_id = latest_board.get(row.mode, (0, 0))
            if board_id == 0:
                continue
            if not self._budget_left:
                break
            try:
                req = self.protocol.message(
                    "rankpb.RemoveRankEntryRequest",
                    board_id=board_id, generation=generation, entity_id=row.player_id, request_id=row.player_id,
                )
                resp = await self.call(REMOVE_RANK_ENTRY_PATH, req, "rankpb.RankAdminResponse")
                tip = int(resp.error_message.id)
                if tip not in (0, RANK_ERR_GENERATION_CLOSED, _RANK_ERR_BOARD_NOT_FOUND):
                    raise RuntimeError(f"RemoveRankEntry rejected mode={row.mode} player={row.player_id} tip={tip}")
                await self.store.run_row_tx(
                    lambda tx, row=row: tx.delete_where(RankRemovalRow, mode=row.mode, player_id=row.player_id)
                )
                processed += 1
            except Exception:
                logger.warning(
                    "rank publisher removal failed mode=%d player_id=%d", row.mode, row.player_id, exc_info=True
                )
                errors += 1
        return processed, errors

    async def run_once(self) -> RankPublishStats:
        """执行一轮榜绑定、积压分片顺发与删角摘榜。"""
        if not self.configured:
            return RankPublishStats()
        self._deadline = time.monotonic() + self._round_budget_sec

        shards = await self.store.run_row_tx(lambda tx: tx.select(RankSourceRow))
        boards_opened = 0
        batches_submitted = 0
        batches_duplicated = 0
        errors = 0

        boards: dict[tuple[int, int], int] = {}
        latest_board: dict[int, tuple[int, int]] = {}
        for row in shards:
            key = (row.source_epoch, row.mode)
            if key in boards:
                continue
            boards[key] = 0
            try:
                boards[key], opened = await self._ensure_board(row.source_epoch, row.mode, shards)
                boards_opened += opened
            except Exception:
                logger.warning(
                    "rank publisher bind board failed epoch=%d mode=%d",
                    row.source_epoch,
                    row.mode,
                    exc_info=True,
                )
                errors += 1
            latest_board[row.mode] = max(latest_board.get(row.mode, (0, 0)), (row.source_epoch, boards[key]))

        # 只投归本副本的片；积压越多的片越先投，避免高号片饥饿（与 Go orderRankShardsByBacklog 一致）
        owned = {mode: await self.store.owned_work(rank_source_work(mode)) for mode in {row.mode for row in shards}}
        ordered = sorted(
            (row for row in shards if owns(owned[row.mode], row.shard)),
            key=lambda r: (-r.backlog, r.source_epoch, r.mode, r.shard),
        )
        for row in ordered:
            if row.backlog <= 0 or not self._budget_left:
                break
            board_id = boards.get((row.source_epoch, row.mode), 0)
            if board_id == 0:
                continue
            try:
                sub, dup = await self._publish_shard(board_id, row)
                batches_submitted += sub
                batches_duplicated += dup
            except Exception:
                logger.warning(
                    "rank publisher shard submit failed epoch=%d mode=%d shard=%d",
                    row.source_epoch,
                    row.mode,
                    row.shard,
                    exc_info=True,
                )
                errors += 1

        removals_processed, removal_errors = await self._publish_removals(latest_board)
        errors += removal_errors
        return RankPublishStats(
            boards_opened=boards_opened,
            batches_submitted=batches_submitted,
            batches_duplicated=batches_duplicated,
            removals_processed=removals_processed,
            errors=errors,
        )

    async def run_forever(self, stop: asyncio.Event) -> None:
        """后台循环持续投递排行榜发件箱直至收到停止信号。"""
        while not stop.is_set():
            try:
                await self.run_once()
            except Exception:
                logger.error("rank publisher round crashed", exc_info=True)
            try:
                await asyncio.wait_for(stop.wait(), timeout=self._interval_sec)
            except asyncio.TimeoutError:
                continue
