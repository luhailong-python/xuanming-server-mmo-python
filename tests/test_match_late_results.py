"""战果在参战者注销之后才入账：注销的人什么都不写、不上榜；对手照常入账，只是哪里都不留他的名字。

内存双生体与 SQL 跑同一套断言。入账与收尾同时跑时谁等谁，这里验不了，要真库。
"""

import asyncio

import pytest

from match_store_kit import BACKENDS, PROTOCOL, Clock, World, open_store
from ranked_kit import ranked_event
from test_match_role_fence import removed
from test_ranked_rollover import _Season
from xuanming.match.jianghu import WRIT_TIER_SILVER, JianghuManager
from xuanming.match.model import MODE_1V1, MODE_JIANGHU_DUEL, MODE_PVP_TEAM
from xuanming.match.ranked import RankedRuleConfig, ensure_current_season
from xuanming.match.ranked_ledger import (
    FEATURED_BUILD_MERGE_BATTLES,
    apply_rated_result,
    merge_featured_builds,
    track_ranked_formation,
)
from xuanming.match.rating import RATING_OUTCOME_APPLIED, RATING_OUTCOME_DUPLICATE
from xuanming.match.rows import (
    GrudgeLogRow,
    GrudgeRelationRow,
    RankedBattleRow,
    RankedFeaturedBuildRow,
    RankedPlayerSeasonRow,
    RankedRivalryRow,
    RankedUnsettledRow,
    RankOutboxRow,
    RatingRow,
)

STAYS, GONE = 9701, 9702

both_stores = pytest.mark.parametrize("backend", BACKENDS)


async def _rows(store, cls):
    return await store.run_row_tx(lambda tx: tx.select(cls))


async def _published(store) -> list[list[int]]:
    """每个待投榜批次里都有谁。"""
    batches = [PROTOCOL.parse("rankpb.SubmitRankScoresRequest", row.entries) for row in await _rows(store, RankOutboxRow)]
    return [[int(entry.entity_id) for entry in batch.entries] for batch in batches]


async def _open_season(store):
    rule = RankedRuleConfig.from_config_tables()
    return await store.run_row_tx(lambda tx: ensure_current_season(tx, rule))


def _won_by_the_one_who_stays(season, battle_id: int, mode: int = MODE_PVP_TEAM):
    event = ranked_event(PROTOCOL, season, battle_id, (STAYS,), (GONE,), 1, member={
        STAYS: dict(player_display_name="在役名家"), GONE: dict(player_display_name="注销角色"),
    })
    if mode != MODE_PVP_TEAM:
        event.match_mode = mode
        event.ClearField("ranked_context")
    return event


@both_stores
@pytest.mark.parametrize("mode", [MODE_1V1, MODE_PVP_TEAM])
def test_a_role_that_left_is_not_rated_again(backend, mode):
    """他的评分在收尾时清过、也记过摘榜：再写一行就又上了榜，而且再也没有人清。"""

    async def run():
        store = open_store(backend, PROTOCOL, Clock())
        season = await _open_season(store)
        await store.apply_role_fence(removed(GONE))
        event = _won_by_the_one_who_stays(season, 9711, mode)
        for outcome in (RATING_OUTCOME_APPLIED, RATING_OUTCOME_DUPLICATE):
            assert (await apply_rated_result(store, PROTOCOL, event)).outcome == outcome
        (rating,) = await _rows(store, RatingRow)
        assert (rating.player_id, rating.rating_centi, rating.games) == (STAYS, 151_600, 1)  # 对手按默认分算
        assert await _published(store) == [[STAYS]]

        await store.apply_role_fence(removed(STAYS))  # 两边都注销了：算入过账，不投空批次
        event = _won_by_the_one_who_stays(season, 9712, mode)
        assert (await apply_rated_result(store, PROTOCOL, event)).outcome == RATING_OUTCOME_APPLIED
        assert await _published(store) == [[STAYS]]

    asyncio.run(run())


@both_stores
def test_a_ranked_result_leaves_no_trace_of_the_role_that_left(backend):
    async def run():
        store = open_store(backend, PROTOCOL, Clock())
        season = await _open_season(store)
        await store.apply_role_fence(removed(GONE))
        # 这一季输过他两局；他的名字在收尾时已经清掉
        await store.run_row_tx(lambda tx: tx.insert(RankedRivalryRow(
            season_id=1, player_id=STAYS, opponent_id=GONE, losses=2, last_outcome=2, decided_battles=2,
        )))
        await store.run_row_tx(lambda tx: track_ranked_formation(tx, 9711, 1))
        await apply_rated_result(store, PROTOCOL, _won_by_the_one_who_stays(season, 9711))
        for cls in (RankedPlayerSeasonRow, RankedBattleRow, RankedRivalryRow):
            assert [row.player_id for row in await _rows(store, cls)] == [STAYS], cls.TABLE
        (rival,), (battle,) = await _rows(store, RankedRivalryRow), await _rows(store, RankedBattleRow)
        assert (rival.wins, rival.losses, rival.opponent_name) == (1, 2, "")
        view = PROTOCOL.parse("match.RankedBattleSettlementView", battle.summary)
        assert (view.revenged_rival, view.revenged_opponent_name) == (True, "")

        await store.apply_role_fence(removed(STAYS))
        await store.run_row_tx(lambda tx: track_ranked_formation(tx, 9712, 1))
        await apply_rated_result(store, PROTOCOL, _won_by_the_one_who_stays(season, 9712))
        assert not await _rows(store, RankedUnsettledRow)  # 两局都销掉了，换季不用再等它们
        assert len(await _rows(store, RankedBattleRow)) == 1

    asyncio.run(run())


@both_stores
def test_a_duel_result_skips_the_captain_who_left(backend):
    async def run():
        world, notices = World(backend), []

        async def publish(notice):
            notices.append(notice)

        duels = JianghuManager(
            PROTOCOL, world.store, world.presence, world_notice_publisher=publish, clock_ms=world.clock,
        )
        await world.store.apply_role_fence(removed(GONE))
        event = PROTOCOL.message(
            "contracts.kafka.BattleResultEvent", battle_id=9731, match_mode=MODE_JIANGHU_DUEL, outcome=1, total_rounds=9,
            finished_at_ms=world.clock.now, jianghu_duel_context=dict(
                writ_tier=WRIT_TIER_SILVER, team_size=1,
                challenger_captain_id=STAYS, challenger_captain_name="在役名家", challenger_captain_owner_revision=1,
                target_captain_id=GONE, target_captain_name="注销角色", target_captain_owner_revision=1,
            ),
        )
        for _ in range(2):  # 第二遍是重投
            assert await duels.apply_battle_result(event) is None
        (relation,), (log,) = await _rows(world.store, GrudgeRelationRow), await _rows(world.store, GrudgeLogRow)
        assert (relation.player_id, relation.wins, relation.peer_name) == (STAYS, 1, "")
        assert (log.player_id, log.outcome_for_self) == (STAYS, 1)
        assert not notices  # 播报里要写双方的名字，有一方注销了就不播

    asyncio.run(run())


@both_stores
def test_featured_builds_drop_the_name_of_a_role_that_left(backend):
    """入了账、还没并进流派汇总表，他就注销了：并进去时不带他的名字，别人的照写。"""

    async def run():
        cup = _Season(backend, players=(1, 2))
        await cup.play(1, 2, player_display_name="问道名家")
        await cup.play(2, 1, player_display_name="问道名家", final_season_seal_id=102)
        await cup.store.apply_role_fence(removed(2))
        await cup.store.run_row_tx(lambda tx: merge_featured_builds(tx, PROTOCOL, 0, FEATURED_BUILD_MERGE_BATTLES))
        names = {row.featured_player_id: row.featured_player_name for row in await cup.rows(RankedFeaturedBuildRow)}
        assert names == {1: "问道名家", 2: ""}

    asyncio.run(run())
