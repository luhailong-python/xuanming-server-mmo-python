"""注销收尾分批清：一次只清一批、可以从断点接着来，他在别人行上的名字也清掉；内存双生体与 SQL 跑同一套断言。"""

import asyncio
import uuid

import pytest

from match_store_kit import BACKENDS, PROTOCOL, Clock, World, caller, open_store
from xuanming.match import role_purge, tournament_launch
from xuanming.match.model import MODE_PVP_TEAM, TICKET_STATE_DONE, TICKET_STATE_READY
from xuanming.match.rows import (
    DuelCooldownRow,
    GrudgeLogRow,
    GrudgeRelationRow,
    RankedBattleRow,
    RankedFeaturedBuildRow,
    RankedPlayerSeasonRow,
    RankedRewardRow,
    RankedRivalryRow,
    RankedSeasonRow,
    RankRemovalRow,
    RatingRow,
    SpectatorHeadRow,
    SpectatorIntentRow,
    TacticalPuzzleClearRow,
    TacticalPuzzleRow,
    TrialChallengeCardRow,
)
from xuanming.match.tournament_rows import CheerRow, InviteRow, MatchRow, MemberRow, PredictionRow, RewardRow, SeasonRow

GONE = 1


def _tombstone():
    return PROTOCOL.message(
        "rolefence.RoleFenceState", player_id=GONE, account="", owner_revision=2, version=9, home_zone=1, freeze_final=True,
    )


@pytest.mark.parametrize("backend", BACKENDS)
def test_removed_role_is_cleared_batch_by_batch(backend, monkeypatch):
    monkeypatch.setattr(role_purge, "PURGE_BATCH_ROWS", 2)
    monkeypatch.setattr(role_purge, "PURGE_BATCH_STATEMENTS", 2)

    async def run():
        world = World(backend, players=(1, 2))
        store = world.store
        for player_id in (1, 2):
            await world.queue(player_id)
        (battle_id,) = await world.matchmaker.run_once()
        await world.finish(battle_id, replay=b"moves")
        assert (await world.ticket(GONE)).state == TICKET_STATE_READY  # 打完了，只等结算
        card = PROTOCOL.message("match.TrialChallengeCardView", has_replay=True).SerializeToString()

        async def seed(tx):
            await tx.adjust_report_refs({battle_id: 2})  # 约战帖与残局各引用一份
            await tx.insert(TrialChallengeCardRow(card_id=1, owner_player_id=GONE, battle_id=battle_id, card_view=card))
            await tx.insert(TacticalPuzzleRow(puzzle_id=7, author_player_id=GONE, verified_battle_id=battle_id))
            await tx.insert(*(TacticalPuzzleClearRow(puzzle_id=7, player_id=pid) for pid in range(2, 7)))
            await tx.insert(TacticalPuzzleClearRow(puzzle_id=8, player_id=GONE), TacticalPuzzleClearRow(puzzle_id=8, player_id=2))
            await tx.insert(RankedSeasonRow(season_id=1, champion_player_id=GONE, champion_name="已走"))
            await tx.insert(*(RankedPlayerSeasonRow(season_id=1, player_id=pid) for pid in (GONE, 2)))
            for peer in range(2, 7):
                await tx.insert(
                    RankedRivalryRow(season_id=1, player_id=GONE, opponent_id=peer, opponent_name="某人"),
                    RankedRivalryRow(season_id=1, player_id=peer, opponent_id=GONE, opponent_name="已走", wins=3),
                )
                await tx.insert(
                    GrudgeRelationRow(player_id=GONE, owner_revision=1, peer_player_id=peer, peer_name="某人"),
                    GrudgeRelationRow(player_id=peer, owner_revision=1, peer_player_id=GONE, peer_name="已走", wins=2),
                )
                await tx.insert(GrudgeLogRow(player_id=GONE, owner_revision=1, peer_player_id=peer, battle_id=peer))
            await tx.insert(RatingRow(player_id=GONE, mode=MODE_PVP_TEAM, rating_centi=160_000))
            await tx.insert(RankedBattleRow(battle_id=5, player_id=GONE), RankedBattleRow(battle_id=5, player_id=2))
            await tx.insert(RankedRewardRow(player_id=GONE, season_id=1, reward_kind=1))
            await tx.insert(RankedFeaturedBuildRow(
                season_id=1, build_key_high=3, build_key_low=4, build_key="k", featured_player_id=GONE, featured_player_name="已走",
            ))
            await tx.insert(DuelCooldownRow(challenger_player_id=GONE, target_player_id=2))
            await tx.insert(SpectatorHeadRow(player_id=GONE, operation_id=str(uuid.uuid4())))
            await tx.insert(*(SpectatorIntentRow(player_id=GONE, request_high=n) for n in range(1, 4)))

        await store.run_row_tx(seed)
        await store.create_team(caller(3), 1, str(uuid.uuid4()))

        tombstone = _tombstone()
        rounds = 1
        while (await store.purge_removed_role(tombstone)).retry:
            rounds += 1
            assert rounds < 60
        assert rounds > 8  # 确实是一批一批清的
        assert not (await store.purge_removed_role(tombstone)).retry  # 再来一次也没事

        async def left(cls, **where):
            return await store.run_row_tx(lambda tx: tx.select(cls, **where))

        for cls in (
            RankedRivalryRow, GrudgeRelationRow, GrudgeLogRow, RatingRow, RankedPlayerSeasonRow, RankedRewardRow,
            RankedBattleRow, SpectatorHeadRow, SpectatorIntentRow, TacticalPuzzleClearRow,
        ):
            assert not await left(cls, player_id=GONE), cls.TABLE
        assert not await left(TrialChallengeCardRow) and not await left(TacticalPuzzleRow) and not await left(DuelCooldownRow)
        assert {row.puzzle_id for row in await left(TacticalPuzzleClearRow)} == {8}  # 他出的残局连同别人的闯关记录都没了
        # 别人的战绩是别人的，只清他的名字
        assert {(r.opponent_name, r.wins) for r in await left(RankedRivalryRow)} == {("", 3)}
        assert {(r.peer_name, r.wins) for r in await left(GrudgeRelationRow)} == {("", 2)}
        assert (await left(RankedFeaturedBuildRow))[0].featured_player_name == ""
        assert (await left(RankedSeasonRow))[0].champion_name == ""
        assert [(r.mode, r.player_id) for r in await left(RankRemovalRow)] == [(MODE_PVP_TEAM, GONE)]  # 等着从榜上摘
        # 战报正文只剩对手那一份引用
        assert await store.run_row_tx(lambda tx: tx.reports_present([battle_id])) == {battle_id}
        await store.run_row_tx(lambda tx: tx.adjust_report_refs({battle_id: -1}))
        assert not await store.run_row_tx(lambda tx: tx.reports_present([battle_id]))
        assert (await store.get_queue_status(caller(2))).ticket.state == TICKET_STATE_READY
        assert await _ticket_state(store, GONE) == TICKET_STATE_DONE

    async def _ticket_state(store, player_id):
        if backend == "memory":
            return store._state.tickets[player_id].state

        async def work(cur):
            return (await store._lock_ticket_tx(cur, player_id)).state

        return await store._run_tx(work)

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_tournament_seasons_are_cleared_from_the_oldest(backend, monkeypatch):
    monkeypatch.setattr(tournament_launch, "PURGE_BATCH_STATEMENTS", 12)  # 一批两季
    monkeypatch.setattr(tournament_launch, "PURGE_BATCH_ROWS", 2)

    async def run():
        store = open_store(backend, PROTOCOL, Clock())
        seasons = range(1, 6)

        async def seed(tx):
            for n in seasons:
                # 第 1 季的成员行早就清过，旧名字又随决赛落定写回了赛季行
                await tx.insert(MemberRow(season_id=n, player_id=GONE, squad_id=n, player_name="" if n == 1 else "已走"))
                await tx.insert(SeasonRow(season_id=n, final_mvp_player_id=GONE, final_mvp_player_name="已走"))
                await tx.insert(MatchRow(match_id=n, season_id=n, mvp_player_id=GONE, mvp_player_name="已走"))
                await tx.insert(*(CheerRow(season_id=n, player_id=pid) for pid in (GONE, 2)))
                await tx.insert(*(PredictionRow(season_id=n, match_id=n, player_id=pid) for pid in (GONE, 2)))
                await tx.insert(*(RewardRow(season_id=n, player_id=pid, tier_kind=1) for pid in (GONE, 2)))
                await tx.insert(*(InviteRow(squad_id=n, invitee_player_id=pid, season_id=n) for pid in (GONE, 2)))

        await store.run_tournament_tx(seed)

        async def rows(cls, **where):
            return await store.run_tournament_tx(lambda tx: tx.select(cls, **where))

        for left in ([4, 5], []):
            assert (await store.purge_removed_role(_tombstone())).retry
            assert [m.season_id for m in await rows(MemberRow, player_name__ne="")] == left
        while (await store.purge_removed_role(_tombstone())).retry:
            pass
        assert len(await rows(MemberRow)) == len(seasons)  # 成员行是全队的战绩，只去掉名字
        assert {s.final_mvp_player_name for s in await rows(SeasonRow)} == {""}
        assert {m.mvp_player_name for m in await rows(MatchRow)} == {""}
        for cls, column in (
            (CheerRow, "player_id"), (PredictionRow, "player_id"), (RewardRow, "player_id"), (InviteRow, "invitee_player_id"),
        ):
            assert [getattr(r, column) for r in await rows(cls)] == [2] * len(seasons), cls.TABLE  # 别人的不动

    asyncio.run(run())


def test_a_purge_costs_the_same_however_many_seasons_were_played():
    """赛季只增不删：收尾要是逐季各查一遍，语句数跟着开服时间涨，总有一天一轮做不完，账号永远注销不掉。"""

    async def statements(seasons: int) -> int:
        store = open_store("sql", PROTOCOL, Clock())
        await store.run_row_tx(lambda tx: tx.insert(*(RankedSeasonRow(season_id=n) for n in range(1, seasons + 1))))
        await store.run_tournament_tx(lambda tx: tx.insert(*(SeasonRow(season_id=n) for n in range(1, seasons + 1))))
        sent = []
        store.pool.before_execute = sent.append
        assert not (await store.purge_removed_role(_tombstone())).retry
        return len(sent)

    async def run():
        assert await statements(300) == await statements(1)

    asyncio.run(run())
