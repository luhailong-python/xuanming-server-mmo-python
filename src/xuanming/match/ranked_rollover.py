"""论剑排位的赛季后台（对照 Go ``authority/ranked_rollover.go``）。每一轮依次做三件事，一件失败不耽误另两件：

1. 把评分入账留下的名局流派增量并进汇总表；
2. 当前赛季到期就换季：停招 → 等本季的局全部了结 → 停投榜 → 等榜投完 → 封榜 → 开新赛季。排位只在这一段里关着；
3. 给让位的旧季收尾：排名次 → 发荣誉 → 放掉名局占着的战报正文 → 关季。新赛季已经开着，参赛的人再多也不挡玩家。

做到哪一步、翻到哪一行都记在赛季行上，与那一批的改动同事务提交：重启、换副本从断点接着做，重做一遍也不会多发。
每个事务先锁赛季行、核对还在这一步，所以换手的瞬间几个副本同时跑也只有一个在推进。

平时这三件事只由一个副本做（``work_owner.RANKED_SEASON``）。只有换季时关旧季的排队票由全部副本分着关：张数随在线人数涨，
关完之前排位一直关着，推进的那个副本等全服的票都没了才走下一步。
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable

from ..protocol import Protocol
from .metrics import SEASON_OVERDUE
from .model import MODE_PVP_TEAM
from .ranked import (
    HONOR_BIT_CHAMPION,
    HONOR_BIT_TIER_BADGE,
    HONOR_BIT_TIER_TITLE,
    RANKED_REWARD_CHAMPION_INSCRIPTION,
    RANKED_REWARD_TIER_BADGE,
    RANKED_REWARD_TIER_TITLE,
    RANKED_SEASON_CLOSED,
    RANKED_SEASON_SETTLING,
    RANKED_TIER_WUSHUANG,
    ROLLOVER_ADMISSION_STOPPED,
    ROLLOVER_BATTLES_SETTLED,
    ROLLOVER_BOARD_SEALED,
    ROLLOVER_DONE,
    ROLLOVER_HONORS_GRANTED,
    ROLLOVER_NEXT_SEASON_OPENED,
    ROLLOVER_NONE,
    ROLLOVER_RANK_DRAINED,
    ROLLOVER_RANK_STOPPED,
    ROLLOVER_STANDINGS_KEYED,
    RankedManager,
    admission_open,
    newest_season,
    open_season,
    ranked_honor_tier_code,
)
from .ranked_ledger import ADMISSION_GATE_STRIPES, FEATURED_BUILD_MERGE_BATTLES, merge_featured_builds
from .rating import RANK_ERR_GENERATION_CLOSED, RankOutboxPublisher, stop_rank_source
from .rows import (
    MatchTx,
    RankedAdmissionGateRow,
    RankedFeaturedBuildRow,
    RankedPlayerSeasonRow,
    RankedRewardRow,
    RankedSeasonRow,
    RankedUnsettledRow,
    RankSourceRow,
)
from .store import MatchStore
from .work_owner import RANKED_SEASON, owns

logger = logging.getLogger(__name__)

ROLLOVER_INTERVAL_SEC = 5.0
PART_BUDGET_SEC = 5.0  # 一轮里每件事各自的时间，用完就等下一轮，一件慢了不吃掉另两件的
ROLLOVER_BATCH = 500
OVERDUE_WARNING_SEC = 600.0  # 到期这么久还没开出新赛季就报，之后隔同样久再报
FREEZE_RANK_GENERATION_PATH = "/rankpb.RankAdmin/FreezeRankGeneration"
SEALED_BOARD_TOP_N = 100

_STANDING_RATING_MAX = (1 << 20) - 1
_STANDING_TIME_MAX = (1 << 44) - 1


def standing_key(rating_centi: int, achieved_ms: int) -> int:
    """把「分高的在前，同分先达到的在前」压成一个升序整数，口径与 rank 榜相同。恒大于 0，0 留给没亮过段的。"""
    rating = min(max(rating_centi, 0), _STANDING_RATING_MAX)
    return (_STANDING_RATING_MAX - rating) << 44 | min(max(achieved_ms, 1), _STANDING_TIME_MAX)


def _overdue_sec(season: RankedSeasonRow, now_ms: int) -> int:
    return max(0, now_ms - season.end_ms) // 1000 if season.end_ms else 0


class RankedRollover:
    def __init__(
        self,
        protocol: Protocol,
        store: MatchStore,
        ranked: RankedManager,
        publisher: RankOutboxPublisher,
        *,
        player_name: Callable[[int], Awaitable[str]] | None = None,
        part_budget_sec: float = PART_BUDGET_SEC,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self.ranked = ranked
        self.publisher = publisher
        self._player_name = player_name
        self._part_budget_sec = part_budget_sec
        self._deadline = 0.0
        self._next_warning = 0.0

    @property
    def _budget_left(self) -> bool:
        return time.monotonic() < self._deadline

    async def run_once(self) -> None:
        if owns(await self.store.owned_work(RANKED_SEASON)):
            parts = (self._merge_featured_builds, self._roll_current_season, self._finish_previous_seasons)
        else:
            for part in ("open_next_season", "finish_old_season"):
                SEASON_OVERDUE.set(0, part=part)  # 归属换手以后不留旧读数
            parts = (self._help_close_ended_tickets,)
        for part in parts:
            self._deadline = time.monotonic() + self._part_budget_sec
            try:
                await part()
            except Exception:
                logger.error("ranked season part failed part=%s; it resumes next round", part.__name__, exc_info=True)

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            await self.run_once()
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=ROLLOVER_INTERVAL_SEC)
            except TimeoutError:
                pass

    async def _merge_featured_builds(self) -> None:
        after = 0
        while self._budget_left:
            after = await self.store.run_row_tx(
                lambda tx: merge_featured_builds(tx, self.protocol, after, FEATURED_BUILD_MERGE_BATTLES)
            )
            if after == 0:
                return

    async def _finish_stage(self, tx: MatchTx, season: RankedSeasonRow, to: int, **changes) -> bool:
        """推进到 ``to`` 并清零翻页游标给下一步用；别的副本已经推进过就什么都不改，返回假。"""
        advanced = await tx.update_where(
            RankedSeasonRow,
            dict(rollover_stage=to, rollover_cursor_high=0, rollover_cursor_low=0, updated_ms=await tx.now_ms(), **changes),
            season_id=season.season_id, rollover_stage=season.rollover_stage,
        )
        return advanced > 0

    # -- 换季：排位关着的这一段 ----------------------------------------------------------------------------

    async def _roll_current_season(self) -> None:
        steps = {
            ROLLOVER_NONE: self._stop_admission,
            ROLLOVER_ADMISSION_STOPPED: self._settle_battles,
            ROLLOVER_BATTLES_SETTLED: self._stop_rank_source,
            ROLLOVER_RANK_STOPPED: self._wait_rank_drained,
            ROLLOVER_RANK_DRAINED: self._seal_board,
            ROLLOVER_BOARD_SEALED: self._open_next_season,
        }
        while self._budget_left:
            season = await self.store.run_row_tx(newest_season)
            step = steps.get(season.rollover_stage) if season is not None else None
            if step is None or not await step(season):  # 没到期，或要等的还没等到
                if season is not None:
                    self._warn_overdue(season, await self.store.now_ms())
                return
            logger.info("ranked season %d finished rollover step %s", season.season_id, step.__name__)

    def _warn_overdue(self, season: RankedSeasonRow, now_ms: int) -> None:
        """换季卡在哪一步要看得见：这段时间排位是关着的。"""
        overdue_sec = _overdue_sec(season, now_ms)
        SEASON_OVERDUE.set(overdue_sec, part="open_next_season")
        if overdue_sec >= OVERDUE_WARNING_SEC and time.monotonic() >= self._next_warning:
            self._next_warning = time.monotonic() + OVERDUE_WARNING_SEC
            logger.error(
                "ranked season %d ended %d seconds ago and is stuck at rollover stage %d",
                season.season_id, overdue_sec, season.rollover_stage,
            )

    async def _stop_admission(self, season: RankedSeasonRow) -> bool:
        """到期停招。改全部闸条要等还没提交的成局，等到以后它们的待了结行都已经看得见。"""

        async def work(tx: MatchTx) -> bool:
            current = await tx.get(RankedSeasonRow, season.season_id, lock=True)
            stamp = await tx.now_ms()
            if current is None or current.rollover_stage != ROLLOVER_NONE or admission_open(current, stamp):
                return False
            await tx.put(*(
                RankedAdmissionGateRow(stripe_id=stripe, closed_season_id=current.season_id)
                for stripe in range(ADMISSION_GATE_STRIPES)
            ))
            return await self._finish_stage(tx, current, ROLLOVER_ADMISSION_STOPPED, state=RANKED_SEASON_SETTLING)

        return await self.store.run_row_tx(work)

    async def _help_close_ended_tickets(self) -> None:
        season = await self.store.run_row_tx(newest_season)
        if season is not None and season.rollover_stage == ROLLOVER_ADMISSION_STOPPED:
            await self._close_ended_tickets(season)

    async def _close_ended_tickets(self, season: RankedSeasonRow) -> None:
        """关掉旧季的排队票，只关归本副本的那几片。"""
        while self._budget_left and await self.store.close_queued_tickets(
            ROLLOVER_BATCH, mode=MODE_PVP_TEAM, enqueued_before_ms=season.end_ms
        ):
            pass

    async def _settle_battles(self, season: RankedSeasonRow) -> bool:
        """等本季的局全部了结、旧季的排队票全部关掉。票没关完就开新季，它会带着旧季的分去成新季的局。"""
        await self._close_ended_tickets(season)
        # 先看局再看票：发房前失败的局会把票退回队里，局都没有了，才不会再有票冒出来
        if await self.store.run_row_tx(lambda tx: tx.select(RankedUnsettledRow, limit=1, season_id=season.season_id)):
            return False
        if await self.store.has_queued_tickets(MODE_PVP_TEAM, season.end_ms):  # 也可能是别的副本那几片还没关完
            return False
        return await self.store.run_row_tx(lambda tx: self._finish_stage(tx, season, ROLLOVER_BATTLES_SETTLED))

    async def _stop_rank_source(self, season: RankedSeasonRow) -> bool:
        async def work(tx: MatchTx) -> bool:
            expected = await stop_rank_source(tx, season.epoch, MODE_PVP_TEAM)
            return await self._finish_stage(tx, season, ROLLOVER_RANK_STOPPED, expected_rank_cursor=expected)

        return await self.store.run_row_tx(work)

    async def _wait_rank_drained(self, season: RankedSeasonRow) -> bool:
        async def work(tx: MatchTx) -> bool:
            shards = await tx.select(RankSourceRow, source_epoch=season.epoch, mode=MODE_PVP_TEAM)
            return not any(row.backlog for row in shards) and await self._finish_stage(tx, season, ROLLOVER_RANK_DRAINED)

        return await self.store.run_row_tx(work)

    async def _seal_board(self, season: RankedSeasonRow) -> bool:
        """在 rank 封掉本季的榜，一局没打也封一张空榜。重复封榜回「这一代已经关了」，按封好处理。"""
        if not self.publisher.configured:
            raise RuntimeError("the rank service is not configured, the ended ranked season cannot be sealed")
        board_id = season.rank_board_id
        if board_id == 0:
            board_id, _ = await self.publisher.open_board(MODE_PVP_TEAM, season.epoch, season)
        response = await self.publisher.call(
            FREEZE_RANK_GENERATION_PATH,
            self.protocol.message(
                "rankpb.FreezeRankGenerationRequest",
                board_id=board_id, generation=season.generation, source_epoch=season.epoch,
                expected_source_cursor=season.expected_rank_cursor, top_n=SEALED_BOARD_TOP_N,
                request_id=season.season_id * 1000 + 1,
            ),
            "rankpb.FreezeRankGenerationResponse",
        )
        if int(response.error_message.id) not in (0, RANK_ERR_GENERATION_CLOSED):
            raise RuntimeError(
                f"FreezeRankGeneration rejected season={season.season_id} tip={int(response.error_message.id)}"
            )
        return await self.store.run_row_tx(
            lambda tx: self._finish_stage(tx, season, ROLLOVER_BOARD_SEALED, rank_board_id=board_id)
        )

    async def _open_next_season(self, season: RankedSeasonRow) -> bool:
        """开新赛季。旧季留在「结算中」，名次与荣誉由收尾段在后台发，发完才关季。"""

        async def work(tx: MatchTx) -> bool:
            if not await self._finish_stage(tx, season, ROLLOVER_NEXT_SEASON_OPENED):
                return False
            stamp = await tx.now_ms()
            await tx.insert_ignore(open_season(season.season_id + 1, season.end_ms or stamp, self.ranked.rule, stamp))
            return True

        opened = await self.store.run_row_tx(work)
        if opened:
            self.ranked.invalidate_featured_cache()
        return opened

    # -- 收尾：新赛季已经开着，后台分批做 ------------------------------------------------------------------

    async def _finish_previous_seasons(self) -> None:
        steps = {
            ROLLOVER_NEXT_SEASON_OPENED: self._key_standings,
            ROLLOVER_STANDINGS_KEYED: self._grant_honors,
            ROLLOVER_HONORS_GRANTED: self._release_replays,
        }
        while self._budget_left:
            ended = await self.store.run_row_tx(lambda tx: tx.select(
                RankedSeasonRow, order=("season_id",), limit=1,
                state=RANKED_SEASON_SETTLING, rollover_stage__gte=ROLLOVER_NEXT_SEASON_OPENED,
            ))
            SEASON_OVERDUE.set(_overdue_sec(ended[0], await self.store.now_ms()) if ended else 0, part="finish_old_season")
            if not ended:
                return
            await steps[ended[0].rollover_stage](ended[0])

    async def _page(
        self, season: RankedSeasonRow, page: Callable[[MatchTx, RankedSeasonRow], Awaitable[bool]]
    ) -> bool:
        """一个事务做收尾的一批：``page`` 处理一批，把 ``at`` 上的游标改到这批的最后一行。

        返回这一步还有没有剩。``page`` 读到空页才算完，不看一页够不够数：中间有人删角会让一页变短。
        """

        async def work(tx: MatchTx) -> bool:
            at = await tx.get(RankedSeasonRow, season.season_id, lock=True)
            if at.rollover_stage != season.rollover_stage:
                return True  # 别的副本已经走到后面，回去重读赛季行
            if not await page(tx, at):
                return False
            await tx.update(
                at, rollover_cursor_high=at.rollover_cursor_high, rollover_cursor_low=at.rollover_cursor_low,
                ranked_player_count=at.ranked_player_count, updated_ms=await tx.now_ms(),
            )
            return True

        return await self.store.run_row_tx(work)

    async def _key_standings(self, season: RankedSeasonRow) -> None:
        """给亮过段的玩家算名次排序键。键在索引里，下一步顺着索引就是名次，不必把整季读进内存排序。"""

        async def page(tx: MatchTx, at: RankedSeasonRow) -> bool:
            players = await tx.select(
                RankedPlayerSeasonRow, order=("player_id",), limit=ROLLOVER_BATCH, lock=True,
                season_id=season.season_id, player_id__gt=at.rollover_cursor_low,
            )
            if not players:
                return False
            at.rollover_cursor_low = players[-1].player_id
            shown = [row for row in players if row.qualified]
            for row in shown:
                row.standing_key = standing_key(row.rating_centi, row.rank_achieved_ms or row.qualified_at_ms)
            if shown:
                await tx.update_rows(shown, ("standing_key",))
            return True

        if not await self._page(season, page):
            await self._crown_champion(season)

    async def _crown_champion(self, season: RankedSeasonRow) -> None:
        """第一名终分到无双才题名，没到就空缺。查名走 RPC，放在事务外。"""
        top = await self.store.run_row_tx(lambda tx: tx.select(
            RankedPlayerSeasonRow, order=("standing_key", "player_id"), limit=1,
            season_id=season.season_id, standing_key__gt=0,
        ))
        champion = top[0] if top and top[0].rating_centi >= self.ranked.rule.tier_wushuang_centi else None
        crowned = dict(champion_player_id=0, champion_name="", champion_rating_centi=0)
        if champion is not None:
            crowned = dict(
                champion_player_id=champion.player_id, champion_rating_centi=champion.rating_centi,
                champion_name=await self._player_name(champion.player_id) if self._player_name is not None else "",
            )

        async def work(tx: MatchTx) -> None:
            await tx.get(RankedSeasonRow, season.season_id, lock=True)
            # 锁住他的赛季行再写：他正好这时删了角色就回去重选；我们先写，删角等这一行放开以后会清掉他的名字
            if champion is None or await tx.get(
                RankedPlayerSeasonRow, season.season_id, champion.player_id, lock=True
            ):
                await self._finish_stage(tx, season, ROLLOVER_STANDINGS_KEYED, **crowned)

        await self.store.run_row_tx(work)

    async def _grant_honors(self, season: RankedSeasonRow) -> None:
        def reward(player_id: int, kind: int, tier: int, item: str, stamp: int) -> RankedRewardRow:
            return RankedRewardRow(
                player_id=player_id, season_id=season.season_id, reward_kind=kind, tier_value=tier,
                item_code=f"{season.season_key}_{item}", granted_at_ms=stamp,
            )

        async def page(tx: MatchTx, at: RankedSeasonRow) -> bool:
            players = await tx.page_after(
                RankedPlayerSeasonRow, ("standing_key", "player_id"),
                (max(at.rollover_cursor_high, 1), at.rollover_cursor_low), ROLLOVER_BATCH, lock=True,
                season_id=season.season_id,
            )
            if not players:
                return False
            stamp = await tx.now_ms()
            rewards = []
            for row in players:
                at.ranked_player_count += 1
                row.final_rank, row.updated_ms = at.ranked_player_count, stamp
                code, eligible = ranked_honor_tier_code(row.peak_tier)
                if eligible:
                    row.honor_bits |= HONOR_BIT_TIER_BADGE | HONOR_BIT_TIER_TITLE
                    rewards += [
                        reward(row.player_id, RANKED_REWARD_TIER_BADGE, row.peak_tier, f"tier_badge_{code}", stamp),
                        reward(row.player_id, RANKED_REWARD_TIER_TITLE, row.peak_tier, f"tier_title_{code}", stamp),
                    ]
                if row.player_id == at.champion_player_id:
                    row.honor_bits |= HONOR_BIT_CHAMPION
                    rewards.append(reward(
                        row.player_id, RANKED_REWARD_CHAMPION_INSCRIPTION, RANKED_TIER_WUSHUANG,
                        "champion_inscription", stamp,
                    ))
            at.rollover_cursor_high, at.rollover_cursor_low = players[-1].standing_key, players[-1].player_id
            if rewards:
                await tx.insert_ignore(*rewards)
            await tx.update_rows(players, ("final_rank", "honor_bits", "updated_ms"))
            return True

        if not await self._page(season, page):
            await self.store.run_row_tx(lambda tx: self._finish_stage(tx, season, ROLLOVER_HONORS_GRANTED))

    async def _release_replays(self, season: RankedSeasonRow) -> None:
        async def page(tx: MatchTx, at: RankedSeasonRow) -> bool:
            builds = await tx.page_after(
                RankedFeaturedBuildRow, ("build_key_high", "build_key_low"),
                (at.rollover_cursor_high, at.rollover_cursor_low), ROLLOVER_BATCH, lock=True, season_id=season.season_id,
            )
            if not builds:
                return False
            at.rollover_cursor_high, at.rollover_cursor_low = builds[-1].build_key_high, builds[-1].build_key_low
            featured = [row for row in builds if row.featured_battle_id]
            released: dict[int, int] = {}
            for row in featured:
                released[row.featured_battle_id] = released.get(row.featured_battle_id, 0) - 1
                row.featured_battle_id = 0
            if featured:
                await tx.update_rows(featured, ("featured_battle_id",))
                await tx.adjust_report_refs(released)
            return True

        if not await self._page(season, page):
            await self.store.run_row_tx(
                lambda tx: self._finish_stage(tx, season, ROLLOVER_DONE, state=RANKED_SEASON_CLOSED)
            )
            logger.info("ranked season %d is closed", season.season_id)
