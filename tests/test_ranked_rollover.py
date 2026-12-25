"""论剑换季：停招、了结、封榜、开新季、排名次、发荣誉、放战报正文；内存双生体与 SQL 跑同一套断言。"""

import asyncio

import pytest

from match_store_kit import BACKENDS, World, give_work
from ranked_kit import ranked_event, set_rating, settle
from xuanming.data.id_segments import WORK_SHARDS
from xuanming.grpc_runtime import verify_service_call
from xuanming.match import ranked_rollover
from xuanming.match.errors import ERR_MATCH_RANKED_SEASON_SETTLING, MatchBusinessError
from xuanming.match.metrics import SEASON_OVERDUE
from xuanming.match.model import (
    MODE_1V1,
    MODE_PVP_TEAM,
    OUTCOME_DECISION_COMPLETE,
    TICKET_STATE_DONE,
    TICKET_STATE_QUEUED,
)
from xuanming.match.ranked import (
    RANKED_REWARD_CHAMPION_INSCRIPTION,
    RANKED_SEASON_ACTIVE,
    RANKED_SEASON_CLOSED,
    RANKED_SEASON_SETTLING,
    RANKED_TIER_WUSHUANG,
    ROLLOVER_ADMISSION_STOPPED,
    ROLLOVER_DONE,
    ROLLOVER_NONE,
    ROLLOVER_RANK_DRAINED,
    RankedManager,
    ensure_current_season,
    is_rivalry_revenge_target,
)
from xuanming.match.ranked_ledger import apply_rated_result, rivalry_encounters
from xuanming.match.ranked_rollover import RankedRollover, standing_key
from xuanming.match.rating import RankOutboxPublisher
from xuanming.match.rows import (
    RankedFeaturedBuildRow,
    RankedPlayerSeasonRow,
    RankedRewardRow,
    RankedRivalryRow,
    RankedSeasonRow,
    RankedUnsettledRow,
)
from xuanming.match.work_owner import RANKED_SEASON, RANKED_TICKET_CLOSE, rank_source_work

SECRET = b"rank-producer-secret-0123456789ab"


class _Rank:
    """rank 管理接口的替身：记住各片投到哪，封榜要对得上批次总数。"""

    def __init__(self, world):
        self.world, self.cursors, self.frozen, self.down = world, {}, [], False

    async def __call__(self, path, body):
        if self.down:
            raise ConnectionError("rank is down")
        method = path.rpartition("/")[2]
        types = {
            "OpenRankGeneration": "OpenRankGenerationResponse", "SubmitRankScores": "SubmitRankScoresResponse",
            "FreezeRankGeneration": "FreezeRankGenerationResponse",
        }
        protocol = self.world.protocol
        request = protocol.parse(f"rankpb.{method}Request", body)
        assert verify_service_call(path, request, "match", self.world.clock(), SECRET)
        response = protocol.message(f"rankpb.{types[method]}")
        if method == "OpenRankGeneration":
            response.board_id = 700 + request.board.generation
        elif method == "SubmitRankScores":
            self.cursors[request.board_id, request.source_shard] = request.source_cursor
            response.committed_cursor = request.source_cursor
        else:
            sent = sum(cursor for (board, _), cursor in self.cursors.items() if board == request.board_id)
            assert request.expected_source_cursor == sent
            if request.board_id in self.frozen:
                response.error_message.id = 21001  # 这一代已经关了
            self.frozen.append(request.board_id)
        return response.SerializeToString()


class _Season:
    def __init__(self, backend, players):
        self.world = World(backend, players)
        self.store = self.world.store
        self.ranked = RankedManager(self.world.protocol, self.store)
        self.rank = _Rank(self.world)
        self.publisher = RankOutboxPublisher(
            self.world.protocol, self.store, rank_call=self.rank, rank_secret=SECRET, clock_ms=self.world.clock,
        )
        self.rollover = RankedRollover(
            self.world.protocol, self.store, self.ranked, self.publisher, player_name=self._name, part_budget_sec=30.0,
        )

    async def _name(self, player_id):
        return f"剑客{player_id}"

    async def rows(self, cls, **where):
        return await self.store.run_row_tx(lambda tx: tx.select(cls, **where))

    async def season(self, season_id=1):
        (row,) = await self.rows(RankedSeasonRow, season_id=season_id)
        return row

    async def queue(self, player_id):
        return await self.world.queue(
            player_id, mode=MODE_PVP_TEAM, config_id=5, team_size=1, presets=(101, 201),
            ranked_rule_version=self.ranked.rule.rule_version,
        )

    async def play(self, a, b, outcome=1, **build):
        """a、b 打一局并把计分结果入账，返回局号；``build`` 覆盖两人个人结算里的配招。"""
        for player_id in (a, b):
            await self.queue(player_id)
        self.world.clock.now += 100_000  # 等久一点，分差放宽到够配上
        (battle_id,) = await self.world.matchmaker.run_once()
        build = dict(final_season_seal_id=101, starter_pet_table_id=18, core_skill_ids=[10025, 10002]) | build
        assert await self.world.finish(battle_id, outcome, replay=b"moves", settlement=build) == OUTCOME_DECISION_COMPLETE
        _, raw = await self.store.get_battle_completion(battle_id)
        event = self.world.protocol.parse("contracts.kafka.BattleResultEvent", raw)
        await apply_rated_result(self.store, self.world.protocol, event, self.ranked.rule)
        for player_id in (a, b):  # 个人结算入账，票放掉
            row = await self.store.get_settlement_source(battle_id, player_id)
            await self.store.update_settlement_source(
                battle_id, player_id, row.next_retry_ms, inbox_seq=1, inbox_state=1, dispatch_state=2, next_retry_ms=0,
            )
        return battle_id


def test_standing_key_orders_by_rating_then_time():
    keys = [standing_key(190_000, 5), standing_key(190_000, 6), standing_key(180_000, 1), standing_key(0, 1)]
    assert keys == sorted(keys) and all(0 < key < 1 << 64 for key in keys)


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize(
    ("ratings", "ban_slots", "watchable"),
    [((165_000, 160_000), 3, True), ((165_000, 159_999), 0, True), ((151_999, 151_000), 0, False)],
)
def test_ranked_gates_use_the_rating_carried_into_the_season(backend, ratings, ban_slots, watchable):
    """评分跨季沿用，本季还没打过的人没有赛季行：禁招与公开观摩的门槛照他真实的分算，不能当成 1500。"""

    async def run():
        cup = _Season(backend, players=(1, 2))
        for player_id, rating in zip((1, 2), ratings, strict=True):
            await set_rating(cup.store, player_id, rating)
            await cup.queue(player_id)
        cup.world.clock.now += 100_000
        (battle_id,) = await cup.world.matchmaker.run_once()
        assert not await cup.rows(RankedPlayerSeasonRow)
        formation = await cup.store.get_formation(battle_id)
        context = cup.world.protocol.parse("RankedMatchContext", formation.ranked_context)
        assert (context.skill_ban_slots_per_team, context.allow_public_spectate) == (ban_slots, watchable)
        assert context.peak_rating_centi == ratings[0]

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_season_rolls_over_and_the_old_one_is_finished_in_batches(backend, monkeypatch, caplog):
    # 每批只做两行，逼着每一步都跨批接着做；sqlite 没有无符号 64 位整数，把排序键压到 63 位以内
    monkeypatch.setattr(ranked_rollover, "ROLLOVER_BATCH", 2)
    monkeypatch.setattr(ranked_rollover, "_STANDING_RATING_MAX", (1 << 19) - 1)

    async def run():
        cup = _Season(backend, players=range(1, 7))
        store, world = cup.store, cup.world
        await store.run_row_tx(lambda tx: ensure_current_season(tx, cup.ranked.rule))
        for player_id, rating in ((1, 200_000), (2, 200_000), (3, 170_000), (4, 168_000), (5, 150_000), (6, 150_000)):
            await set_rating(store, player_id, rating)
        for a, b in ((1, 2), (3, 4), (5, 6)) * 5:
            await cup.play(a, b)
        season = await cup.season()
        await cup.rollover.run_once()
        assert (await cup.season()).rollover_stage == 0  # 没到期什么都不做，流派增量照并
        assert not await cup.rows(RankedUnsettledRow)
        featured = {row.featured_battle_id for row in await cup.rows(RankedFeaturedBuildRow, season_id=1)}
        assert featured and 0 not in featured

        # 到期那一刻：5 还在排队，3、4 的一局还没打完
        for player_id in (3, 4, 5):
            await cup.queue(player_id)
        world.clock.now += 100_000
        (open_battle,) = await world.matchmaker.run_once()
        (queued,) = [p for p in (3, 4, 5) if (await world.ticket(p)).state == TICKET_STATE_QUEUED]
        world.clock.now = season.end_ms
        await cup.rollover.run_once()
        season = await cup.season()
        assert (season.state, season.rollover_stage) == (RANKED_SEASON_SETTLING, ROLLOVER_ADMISSION_STOPPED)
        assert (await world.ticket(queued)).state == TICKET_STATE_DONE
        with pytest.raises(MatchBusinessError) as closed:
            await cup.queue(6)
        assert closed.value.code == ERR_MATCH_RANKED_SEASON_SETTLING

        assert "is stuck at rollover stage" not in caplog.text
        world.clock.now += 600_000
        await cup.rollover.run_once()
        assert f"is stuck at rollover stage {ROLLOVER_ADMISSION_STOPPED}" in caplog.text  # 卡久了要报
        assert SEASON_OVERDUE.value(part="open_next_season") == 600

        assert await world.finish(open_battle) == OUTCOME_DECISION_COMPLETE
        _, raw = await store.get_battle_completion(open_battle)
        event = world.protocol.parse("contracts.kafka.BattleResultEvent", raw)
        await apply_rated_result(store, world.protocol, event, cup.ranked.rule)
        await cup.rollover.run_once()  # 局了结了，停在等投榜
        await cup.publisher.run_once()
        cup.rank.down = True
        await cup.rollover.run_once()
        assert (await cup.season()).rollover_stage == ROLLOVER_RANK_DRAINED  # rank 不在：停在封榜前，下一轮重来
        cup.rank.down = False
        await cup.rollover.run_once()

        old, new = await cup.season(1), await cup.season(2)
        assert (new.state, new.start_ms, new.season_key) == (RANKED_SEASON_ACTIVE, old.end_ms, "s2")
        assert cup.rank.frozen == [701]
        assert SEASON_OVERDUE.value(part="open_next_season") == 0
        await cup.queue(6)  # 新赛季已经能报名
        for _ in range(3):
            await cup.rollover.run_once()
        old = await cup.season(1)
        assert (old.state, old.rollover_stage) == (RANKED_SEASON_CLOSED, ROLLOVER_DONE)
        assert SEASON_OVERDUE.value(part="finish_old_season") == 0

        players = {row.player_id: row for row in await cup.rows(RankedPlayerSeasonRow, season_id=1)}
        shown = sorted((row for row in players.values() if row.qualified), key=lambda row: -row.rating_centi)
        assert [row.final_rank for row in shown] == list(range(1, len(shown) + 1)) and old.ranked_player_count == len(shown)
        champion = shown[0]
        assert champion.player_id == 1 and champion.peak_tier == RANKED_TIER_WUSHUANG
        assert (old.champion_player_id, old.champion_name) == (1, "剑客1")
        rewards = await cup.rows(RankedRewardRow, player_id=1, season_id=1)
        assert {"s1_tier_badge_wushuang", "s1_tier_title_wushuang", "s1_champion_inscription"} <= {r.item_code for r in rewards}
        assert not await cup.rows(RankedRewardRow, player_id=2, season_id=1, reward_kind=RANKED_REWARD_CHAMPION_INSCRIPTION)
        # 名局占着的战报放掉了：现在只剩两名参战者各自列表里的引用
        assert not await cup.rows(RankedFeaturedBuildRow, season_id=1, featured_battle_id__gt=0)
        assert await store.run_row_tx(lambda tx: tx.reports_present(featured)) == featured
        await store.run_row_tx(lambda tx: tx.adjust_report_refs(dict.fromkeys(featured, -2)))
        assert not await store.run_row_tx(lambda tx: tx.reports_present(featured))

    asyncio.run(run())


def test_one_replica_drives_the_rollover_and_every_replica_closes_its_tickets():
    """推进换季的副本只关自己那几片的旧票，全服的票都关完了才往下走。内存库只有一个进程在用，票不分片，只验 SQL。"""

    async def run():
        cup = _Season("sql", players=(1, 2))
        clock = cup.world.clock
        await cup.store.run_row_tx(lambda tx: ensure_current_season(tx, cup.ranked.rule))
        end_ms = (await cup.season()).end_ms
        clock.now = end_ms - 1_000
        for player_id in (1, 2):
            await cup.queue(player_id)
        clock.now = end_ms + 60_000

        async def turn(shares):
            give_work(cup.store, shares)
            await cup.rollover.run_once()
            return (await cup.season()).rollover_stage, [(await cup.world.ticket(p)).state for p in (1, 2)]

        driver = {RANKED_SEASON: {0}, RANKED_TICKET_CLOSE: {1}}
        helper = {RANKED_SEASON: {1}, RANKED_TICKET_CLOSE: {2}}  # 不分片的活认第 0 片，拿到别的片不算
        assert await turn(helper) == (ROLLOVER_NONE, [TICKET_STATE_QUEUED] * 2)
        assert await turn(driver) == (ROLLOVER_ADMISSION_STOPPED, [TICKET_STATE_DONE, TICKET_STATE_QUEUED])
        assert SEASON_OVERDUE.value(part="open_next_season") == 60
        assert await turn(helper) == (ROLLOVER_ADMISSION_STOPPED, [TICKET_STATE_DONE] * 2)
        assert SEASON_OVERDUE.value(part="open_next_season") == 0  # 不推进的副本不报逾期
        await turn(driver)
        assert (await cup.season(2)).state == RANKED_SEASON_ACTIVE

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_rank_batches_are_published_by_the_replica_that_owns_the_source_shard(backend):
    async def run():
        cup = _Season(backend, players=(1, 2))
        for player_id in (1, 2):
            await cup.world.queue(player_id)
        (battle_id,) = await cup.world.matchmaker.run_once()
        assert await cup.world.finish(battle_id) == OUTCOME_DECISION_COMPLETE
        _, raw = await cup.store.get_battle_completion(battle_id)
        event = cup.world.protocol.parse("contracts.kafka.BattleResultEvent", raw)
        await apply_rated_result(cup.store, cup.world.protocol, event, cup.ranked.rule)
        shard = battle_id % WORK_SHARDS
        for owned, submitted in (((shard + 1) % WORK_SHARDS, 0), (shard, 1)):
            give_work(cup.store, {rank_source_work(MODE_1V1): {owned}})
            assert (await cup.publisher.run_once()).batches_submitted == submitted

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_team_battle_keeps_every_rivalry(backend):
    """每对对手两边各一行，5 对 5 有 50 行：整局一条语句读完、一条语句写完，10 个人的护栏行才不会多锁上百次来回。"""

    async def run():
        cup, sent = _Season(backend, players=()), []
        season, protocol = await cup.ranked.ensure_current_season(), cup.world.protocol
        if backend == "sql":
            cup.store.pool.before_execute = sent.append
        teams = (1, 2, 3), (11, 12, 13)
        for battle_id, outcome, rounds in ((21, 1, 8), (22, 2, 8), (23, 3, 0)):  # 各胜一局，再来一局没打起来的
            assert len(await settle(
                cup.store, protocol, ranked_event(protocol, season, battle_id, *teams, outcome, rounds=rounds)
            )) == 6
        assert len([sql for sql in sent if "`match_ranked_rivalry`" in sql]) == (4 if backend == "sql" else 0)

        rivals = await cup.rows(RankedRivalryRow)
        assert len(rivals) == 18
        assert {(r.wins, r.losses, r.draws, r.decided_battles, r.last_battle_id) for r in rivals} == {(1, 1, 0, 2, 22)}
        members = [
            protocol.message("match.MatchFormationMember", player_id=player_id, team_index=side)
            for side, team in enumerate(teams) for player_id in team
        ]
        encounters = await cup.store.run_row_tx(lambda tx: rivalry_encounters(tx, season.season_id, members))
        assert len(encounters) == 18
        assert {e.player_id for e in encounters if is_rivalry_revenge_target(e)} == set(teams[0])  # 上一局输的那一队

    asyncio.run(run())
