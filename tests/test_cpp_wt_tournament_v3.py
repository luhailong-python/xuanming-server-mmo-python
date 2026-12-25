"""《群仙问道赛》V2/V3/V4 客户端 RPC、开局生命周期、CustomDuelRules 与 TournamentBattleContext 全链路测试。"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import replace

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from test_monopoly import TOKEN, _enter, _settings
from tournament_harness import FakeRedis, PlayerDirectory, RecordingRpc, TextGuard, tournament_harness
from xuanming.grpc_runtime import GrpcClient, serve_grpc, session_metadata, verify_service_call
from xuanming.login.caller_auth import CallerVerifier
from xuanming.match import (
    BattleNodeEntry,
    GatherPipeline,
    MatchConfig,
    MatchGrpcService,
    MemoryMatchStore,
    MemoryPresenceProvider,
    PlayerPresence,
    SpectateManager,
    StaticBattleNodeResolver,
    TournamentManager,
)
from xuanming.match.errors import (
    ERR_FEATURE_UNAVAILABLE,
    ERR_INVALID_PARAMETER,
    ERR_MAIL_RECIPIENT_BOX_FULL,
    ERR_MATCH_BATTLE_REPORT_NOT_FOUND,
    ERR_MATCH_INTERNAL,
    ERR_MATCH_RANKED_PRESET_INVALID,
    ERR_MATCH_TOURNAMENT_EMBLEM_INVALID,
    ERR_MATCH_TOURNAMENT_LEVEL_TOO_LOW,
    ERR_MATCH_TOURNAMENT_MATCH_NOT_READY,
    ERR_MATCH_TOURNAMENT_NOT_CAPTAIN,
    ERR_MATCH_TOURNAMENT_PREDICTION_CLOSED,
    ERR_MATCH_TOURNAMENT_PREDICTION_TARGET_INVALID,
    ERR_MATCH_TOURNAMENT_REWARD_UNAVAILABLE,
    ERR_MATCH_TOURNAMENT_SPECTATE_CHEER_COOLDOWN,
    ERR_MATCH_TOURNAMENT_SPECTATE_CHEER_INVALID,
    ERR_MATCH_TOURNAMENT_SQUAD_NAME_INVALID,
    ERR_MATCH_TOURNAMENT_STAGE_CLOSED,
    ERR_MATCH_TOURNAMENT_WARMUP_UNAVAILABLE,
)
from xuanming.match.model import (
    COMPLETION_SOURCE_BATTLE_RPC,
    MODE_PVE_SOLO,
    MODE_SEASON_TOURNAMENT,
    SPECTATE_VISIBILITY_PRIVATE,
    SPECTATE_VISIBILITY_PUBLIC,
)
from xuanming.match.node import _require_production_dependencies
from xuanming.match.outbound import GrpcPlayerDirectory, GrpcTextGuard
from xuanming.match.spectate_chat import SpectateChatGuardVerdict
from xuanming.match.spectate_cheer import MemoryCheerStore, RedisCheerStore, SpectateCheerHub
from xuanming.match.tournament import SEND_PERSONAL_MAIL_PATH, gm_client_rpcs_allowed
from xuanming.match.tournament_rows import RewardRow
from xuanming.match.tournament_rules import (
    LEYLINE_FIRE,
    LEYLINE_WATER,
    MATCH_FORFEIT,
    MATCH_IN_BATTLE,
    MATCH_INTERMISSION,
    MATCH_WAITING_OPPONENT,
    MILLIS_PER_DAY,
    PHASE_WARMUP,
    PREDICTION_HIT,
    PREDICTION_MISS,
    REWARD_TIER_PREDICTION,
    REWARD_TIER_THIRD_PLACE,
    REWARD_TIER_TOP4,
    STAGE_KNOCKOUT,
    STAGE_QUALIFIER,
    STAGE_REGISTRATION,
    STAGE_SETTLED,
    best_of_for_knockout,
    compute_match_mvp,
    decode_leyline_sequence,
    draw_leylines,
    encode_leyline_sequence,
    is_valid_emblem_id,
    leyline_for_game,
    normalize_emblem_id,
    prediction_weight_for_round,
)
from xuanming.protocol import Protocol
from xuanming.runtime import Runtime

BASE_MS = 1_795_622_399_000  # 2026-11-25 23:59:59 UTC+8


# ── 1. V2/V3 纯规则核与 Go rules_test.go 逐条对齐，观战喝彩攒批 ────────────────────────────────────────


def test_tournament_v2_v3_pure_rules_and_cheer_hub():
    # 16 强：R1/R2 为 BO1；R3(半决赛)/R4(决赛) 为 BO3；2 强决赛为 BO3
    assert best_of_for_knockout(16, 1, True) == 1
    assert best_of_for_knockout(16, 2, True) == 1
    assert best_of_for_knockout(16, 3, True) == 3
    assert best_of_for_knockout(16, 4, True) == 3
    assert best_of_for_knockout(16, 4, False) == 1
    assert best_of_for_knockout(2, 1, True) == 3

    # 五行灵脉抽签确定性且 3 局互不重复
    seq1 = draw_leylines(1, 900001, 3)
    seq2 = draw_leylines(1, 900001, 3)
    assert len(seq1) == 3 and seq1 == seq2
    assert len(set(seq1)) == 3 and all(1 <= el <= 5 for el in seq1)
    assert decode_leyline_sequence(encode_leyline_sequence(seq1)) == seq1
    assert leyline_for_game(seq1, 1) == seq1[0]
    assert leyline_for_game(seq1, 3) == seq1[2]
    assert leyline_for_game(seq1, 4) == 0

    # 队徽白名单 1..8，0 归一化为 1
    assert normalize_emblem_id(0) == (1, True)
    assert normalize_emblem_id(8) == (8, True)
    assert normalize_emblem_id(9) == (0, False)
    assert is_valid_emblem_id(1) and not is_valid_emblem_id(0) and not is_valid_emblem_id(9)

    # 神机预测轮次权重：十六强=1, 八强=2, 半决赛=3, 季军战=3, 总决赛=5
    assert prediction_weight_for_round(16, 1, False) == 1
    assert prediction_weight_for_round(16, 2, False) == 2
    assert prediction_weight_for_round(16, 3, False) == 3
    assert prediction_weight_for_round(16, 4, False) == 5
    assert prediction_weight_for_round(16, 4, True) == 3

    # 问鼎之星 MVP 评分与确定性平局决胜
    proto = Protocol()
    s1 = proto.message(
        "BattleSettlementData",
        player_id=101,
        player_team_index=0,
        total_damage_dealt=12_000,
        total_healing_done=4_000,
        total_controls_landed=2,
        is_dead=False,
        fled=False,
    )
    s2 = proto.message(
        "BattleSettlementData",
        player_id=102,
        player_team_index=1,
        total_damage_dealt=12_000,
        total_healing_done=4_000,
        total_controls_landed=2,
        is_dead=False,
        fled=False,
    )
    mvp = compute_match_mvp([s2, s1], winner_team_index=0)
    assert mvp is not None
    # 12000//100 + 4000//80 + 2*60 + 120(alive) + 180(win) = 120 + 50 + 120 + 120 + 180 = 590
    assert mvp.player_id == 101 and mvp.score == 590


@pytest.mark.parametrize("backend", ["memory", "redis"])
def test_spectate_cheer_hub_batches_and_cools_down(backend):
    async def run():
        clock = [10_000]
        store = MemoryCheerStore(lambda: clock[0]) if backend == "memory" else RedisCheerStore(FakeRedis(clock), Protocol())
        hub = SpectateCheerHub(Protocol(), store, flush_interval_sec=0.01)
        lookups = []

        async def names(player_ids):
            lookups.append(set(player_ids))
            return {1001: "  青云子  "}

        # 同一场攒成一批写：各人都等到自己那一批写完，拿到的是写完之后的整份近况，名字只查一次
        (first, until), (second, _) = await asyncio.gather(
            hub.send(777001, 1001, 3, 0, clock[0], names), hub.send(777001, 1002, 6, 1, clock[0], names)
        )
        assert first is second and (first.count_a, first.count_b, until) == (1, 1, 15_000)
        assert [(i.seq, i.phrase_id, i.sender_name) for i in first.recent] == [(1, 3, "青云子"), (2, 6, "")]
        assert lookups == [{1001, 1002}]

        # 另一个副本看到同一份人气与近况，个人冷却也绕不过去
        replica = SpectateCheerHub(Protocol(), store, flush_interval_sec=0.01)
        clock[0] = 12_000
        for replica_hub in (hub, replica):
            assert await replica_hub.send(777001, 1001, 6, 0, clock[0], names) == (None, 15_000)  # 冷却中，没有记
        assert await replica.feed(777001) == first
        clock[0] = 15_000
        room, _ = await hub.send(777001, 1001, 6, 0, clock[0], names)
        assert room.count_a == 2 and [i.seq for i in room.after(2)] == [3]

        # 攒批期间条数全算，原件只留最后 32 条；首次拉取至多给最近 12 条
        rooms = await asyncio.gather(*(hub.send(5, pid, 1, 0, clock[0], names) for pid in range(2000, 2040)))
        assert rooms[0][0].count_a == 40 and len(rooms[0][0].recent) == 32 and len(rooms[0][0].after(0)) == 12

        class _Broken(MemoryCheerStore):
            async def record(self, *args):
                raise ConnectionError("redis down")

        hub = SpectateCheerHub(Protocol(), _Broken(lambda: clock[0]), flush_interval_sec=0)
        answers = await asyncio.gather(
            hub.send(1, 1, 1, 0, clock[0], names), hub.send(1, 2, 1, 0, clock[0], names), return_exceptions=True
        )
        assert all(isinstance(a, ConnectionError) for a in answers)  # 没写成就是没写成，不先答成功

    asyncio.run(run())


def test_outbound_clients_keep_unknown_apart_from_failures():
    async def run():
        p = Protocol()
        asked = []

        async def call(path, body):
            asked.append(path)
            if path == "/data_service.DataService/BatchGetPlayerDisplay":
                assert list(p.parse("data_service.BatchGetPlayerDisplayRequest", body).player_ids) == [101, 404]
                reply = p.message("data_service.BatchGetPlayerDisplayResponse")
                reply.players[101].level = 60
            elif path == "/data_service.DataService/BatchGetPlayerName":
                reply = p.message("data_service.BatchGetPlayerNameResponse")
                reply.names[101] = "青云子"
            else:
                request = p.parse("content_guard.CheckTextRequest", body)
                verdict = {"好名字": 1, "半句脏话": 2}.get(request.text, 3)
                reply = p.message("content_guard.CheckTextResponse", verdict=verdict, masked_text="半句**" if verdict == 2 else "")
            return reply.SerializeToString()

        directory, guard = GrpcPlayerDirectory(p, call), GrpcTextGuard(p, call)
        displays = await directory.batch_get_player_display([404, 101, 101])
        assert {pid: display.level for pid, display in displays.items()} == {101: 60}  # 没查到的人不在返回里
        assert await directory.batch_get_names([101]) == {101: "青云子"}
        assert [await guard.check_text(2, 101, text) for text in ("好名字", "半句脏话", "脏话")] == [1, 2, 3]
        masked = await guard.review_chat(101, "半句脏话")
        assert (masked.verdict, masked.masked) == (SpectateChatGuardVerdict.MASKED, "半句**")
        assert (await guard.review_chat(101, "脏话")).verdict == SpectateChatGuardVerdict.REJECT
        assert asked[-1] == "/content_guard.ContentGuard/CheckText"

        async def unreachable(path, body):
            raise ConnectionError(path)

        for ask in (
            GrpcPlayerDirectory(p, unreachable).batch_get_player_display([101]),
            GrpcTextGuard(p, unreachable).review_chat(101, "好名字"),
        ):
            with pytest.raises(ConnectionError):
                await ask

    asyncio.run(run())


def test_match_node_refuses_to_start_half_wired_outside_dev(monkeypatch):
    monkeypatch.delenv("MATCH_RUN_MODE", raising=False)
    wired = MatchConfig(
        data_service="data:1", content_guard="guard:1", mail_service="mail:1", mail_secret=b"s" * 32, redis="redis://cache:6379/0",
        player_inbox="inbox:1", player_inbox_secret=b"s" * 32, rank_endpoint="rank:1", rank_secret=b"s" * 32,
        role_fence_secret=b"s" * 32,
    )
    _require_production_dependencies(wired)
    for missing in (
        "data_service", "content_guard", "mail_service", "mail_secret", "redis", "player_inbox", "player_inbox_secret",
        "rank_endpoint", "rank_secret", "role_fence_secret",
    ):
        half = replace(wired, **{missing: type(getattr(wired, missing))()})
        with pytest.raises(ValueError, match=missing):
            _require_production_dependencies(half)
        with monkeypatch.context() as dev:
            dev.setenv("MATCH_RUN_MODE", "dev")
            _require_production_dependencies(half)


# ── 2. 四战队完整赛季（队徽/热身/BO3/局间自动开局/季军战/MVP/竞猜/观战喝彩/公开回放/领奖）────────────────


def test_tournament_v3_full_four_squad_lifecycle_grpc():
    async def exercise():
        clock = [BASE_MS]
        async with tournament_harness(clock) as h:
            call, tm = h.call, h.manager
            # 1. 建 4 支 3 人战队 + 校验队徽白名单与更换（511）
            bad_emblem = await call(101, "CreateTournamentSquad", squad_name="越界队徽", emblem_id=9)
            assert bad_emblem.error_message.id == ERR_MATCH_TOURNAMENT_EMBLEM_INVALID
            squads = {}
            for cap, name, emblem in ((101, "青云剑宗", 0), (201, "太极玄门", 2), (301, "赤炎丹阁", 3), (401, "紫霄雷宫", 6)):
                squads[cap] = await h.form_squad(cap, name, emblem_id=emblem)
            cap_of = {sid: cap for cap, sid in squads.items()}
            assert (await call(101, "GetTournamentOverview")).my_squad.emblem_id == 1  # 0 归一化为 1
            assert (await call(102, "UpdateTournamentSquadEmblem", emblem_id=5)).error_message.id == ERR_MATCH_TOURNAMENT_NOT_CAPTAIN
            assert (await call(101, "UpdateTournamentSquadEmblem", emblem_id=0)).error_message.id == ERR_MATCH_TOURNAMENT_EMBLEM_INVALID
            assert (await call(101, "UpdateTournamentSquadEmblem", emblem_id=7)).squad.emblem_id == 7

            # 2. 报名期零积分热身约战（512）：定向撮合、自选灵脉、零污染
            bad_self = await call(101, "StartTournamentWarmup", target_squad_id=squads[101])
            assert bad_self.error_message.id == ERR_MATCH_TOURNAMENT_WARMUP_UNAVAILABLE
            wu1 = await call(101, "StartTournamentWarmup", target_squad_id=squads[201])
            assert not wu1.error_message.id and wu1.battle_id == 0 and wu1.match.phase == PHASE_WARMUP
            wu2 = await call(201, "StartTournamentWarmup", target_squad_id=squads[101], leyline_element=LEYLINE_FIRE)
            assert not wu2.error_message.id and wu2.battle_id and wu2.match.state == MATCH_IN_BATTLE
            assert wu2.match.battle_id == wu2.battle_id
            context = h.rpc.create_reqs[-1].tournament_context
            assert context.is_warmup and context.leyline_element == LEYLINE_FIRE and context.squad_a_name == "青云剑宗"
            assert context.skill_ban_slots_per_team == 3 and context.game_index == 1
            assert {p.player_id for p in h.rpc.create_reqs[-1].players if p.is_team_captain} == {101, 201}
            await h.finish(wu2.battle_id)
            mine = (await call(101, "GetTournamentOverview")).my_squad
            assert mine.qualifier_played == mine.qualifier_points == 0

            # 3. 锁定报名 -> 海选（每队 2 场，达标线）-> 淘汰赛
            for cap in squads:
                assert not (await call(cap, "RegisterTournamentSquad")).error_message.id
            clock[0] = BASE_MS + 42 * MILLIS_PER_DAY
            await tm.run_tick()
            assert await h.stage() == STAGE_QUALIFIER
            for pair in ((101, 201), (101, 301), (201, 401), (301, 401)):
                assert (await h.start(pair[0])).battle_id == 0
                clock[0] += 1000
                started = await h.start(pair[1])
                assert started.battle_id and not h.rpc.create_reqs[-1].tournament_context.is_warmup
                await h.finish(started.battle_id)  # 先挂单的一方坐 A 位、获胜
            clock[0] = BASE_MS + 49 * MILLIS_PER_DAY
            await tm.run_tick()
            assert await h.stage() == STAGE_KNOCKOUT
            assert (await call(101, "StartTournamentWarmup")).error_message.id == ERR_MATCH_TOURNAMENT_STAGE_CLOSED

            sf1, sf2, final_m, third_m = (await call(901, "ListTournamentStandings")).knockout_bracket
            assert sf1.best_of == 3 and len(sf1.leyline_sequence) == 3 and cap_of[sf1.squad_a_id] == 101
            assert third_m.is_third_place and third_m.slot_index == 1 and third_m.best_of == 3 and not final_m.is_third_place

            # 4. 观众开战前免费预测（513），开战后封盘
            async def predict(player, match, squad_id):
                return await call(player, "PredictTournamentMatch", match_id=match.match_id, predicted_squad_id=squad_id)

            assert (await predict(901, sf1, 999999)).error_message.id == ERR_MATCH_TOURNAMENT_PREDICTION_TARGET_INVALID
            first = await predict(901, sf1, sf1.squad_a_id)
            assert (first.predict_count_a, first.predict_count_b) == (1, 0)
            assert (await predict(902, sf1, sf1.squad_b_id)).predict_count_b == 1
            assert not (await predict(901, sf2, sf2.squad_a_id)).error_message.id

            # 5. 半决赛 1（BO3）：喝彩 507/508、公开回放、局间自动开局
            assert (await h.start(cap_of[sf1.squad_a_id], match_id=sf1.match_id)).battle_id == 0
            game1 = await h.start(cap_of[sf1.squad_b_id], match_id=sf1.match_id)
            assert not game1.error_message.id and game1.battle_id
            assert (await predict(901, sf1, sf1.squad_b_id)).error_message.id == ERR_MATCH_TOURNAMENT_PREDICTION_CLOSED

            async def cheer(player, battle_id, phrase_id, side):
                return await call(player, "SendTournamentSpectateCheer", battle_id=battle_id, phrase_id=phrase_id, side=side)

            for bad in ((901, 555555, 1, 0), (901, game1.battle_id, 7, 0), (901, game1.battle_id, 1, 2), (101, game1.battle_id, 1, 0)):
                assert (await cheer(*bad)).error_message.id == ERR_MATCH_TOURNAMENT_SPECTATE_CHEER_INVALID  # 末一条：参战者不能喝彩
            one = await cheer(901, game1.battle_id, 3, 0)
            assert not one.error_message.id and one.count_a == 1 and one.recent_cheers[0].sender_name == "道友901"
            again = await cheer(901, game1.battle_id, 4, 0)
            assert again.error_message.id == ERR_MATCH_TOURNAMENT_SPECTATE_CHEER_COOLDOWN and again.count_a == 1
            two = await cheer(902, game1.battle_id, 6, 1)
            assert (two.count_a, two.count_b) == (1, 1) and [c.seq for c in two.recent_cheers] == [1, 2]
            await asyncio.sleep(1.05)  # 近况在本副本缓存 1 秒
            pulled = await call(901, "GetTournamentSpectateCheer", battle_id=game1.battle_id, after_seq=1)
            assert [c.phrase_id for c in pulled.recent_cheers] == [6] and not pulled.cooldown_until_ms
            assert (await call(901, "GetTournamentSpectateCheer", battle_id=game1.battle_id)).cooldown_until_ms == clock[0] + 5000

            await h.finish(game1.battle_id)
            view = next(m for m in (await call(901, "ListTournamentStandings")).knockout_bracket if m.match_id == sf1.match_id)
            assert view.state == MATCH_INTERMISSION and view.wins_a == 1 and view.current_game_index == 2
            assert view.current_leyline_element == sf1.leyline_sequence[1] and view.public_replay_available
            assert list(view.game_battle_ids) == [game1.battle_id]
            # 淘汰赛回放向旁观者公开，海选的不公开
            assert (await call(901, "GetBattleReport", battle_id=game1.battle_id)).error_message.id == ERR_MATCH_BATTLE_REPORT_NOT_FOUND
            assert await tm.authority.is_public_knockout_replay(game1.battle_id)

            clock[0] += 61_000
            await tm.run_tick()  # 局间到点，驱动自己开第 2 局
            context = h.rpc.create_reqs[-1].tournament_context
            assert (context.game_index, context.wins_a, context.leyline_element) == (2, 1, sf1.leyline_sequence[1])
            await h.finish(int(h.rpc.create_reqs[-1].battle_id))

            async def sweep(match, winner):
                """一方 2:0：首局双方按开始，第二局由双方在换阵期按开始。"""
                for _ in range(2):
                    assert (await h.start(cap_of[match.squad_a_id], match_id=match.match_id)).battle_id == 0
                    game = await h.start(cap_of[match.squad_b_id], match_id=match.match_id)
                    await h.finish(game.battle_id, winner, damage={cap_of[match.squad_a_id]: 45_000})

            await sweep(sf2, 0)
            _, _, final_v, third_v = (await call(901, "ListTournamentStandings")).knockout_bracket
            assert (final_v.squad_a_id, final_v.squad_b_id) == (sf1.squad_a_id, sf2.squad_a_id)
            assert (third_v.squad_a_id, third_v.squad_b_id) == (sf1.squad_b_id, sf2.squad_b_id)
            assert not (await predict(901, final_v, final_v.squad_a_id)).error_message.id
            assert not (await predict(901, third_v, third_v.squad_b_id)).error_message.id

            # 6. 决赛先打完，季军战没打完不封榜
            await sweep(final_v, 0)
            await tm.run_tick()
            assert await h.stage() == STAGE_KNOCKOUT
            await sweep(third_v, 1)
            await tm.run_tick()
            assert await h.stage() == STAGE_SETTLED

            # 7. 冠军、季军、MVP、外观快照与神机榜（514）
            done = await call(901, "GetTournamentOverview", include_history=True)
            season = done.current_season
            assert season.champion_squad_id == final_v.squad_a_id and season.champion_emblem_id == 7
            assert season.third_place_squad_id == third_v.squad_b_id and season.champion_honor_bits & 32
            assert season.final_mvp_player_id == 101 and season.final_mvp_player_name == "Daoist101" and season.final_mvp_score
            assert next(m for m in season.champion_members if m.player_id == 101).appearance_id == "skin_101"
            assert len(done.hall_of_fame) == 1
            board = await call(901, "GetTournamentPredictionBoard")
            assert (board.my_hit_count, board.my_total_points, board.my_rank) == (4, 14, 1)  # 3 + 3 + 3 + 5
            assert len(board.top_predictors) == 2 and all(e.result_state == PREDICTION_HIT for e in board.my_predictions)
            missed = await call(902, "GetTournamentPredictionBoard")
            assert missed.my_hit_count == 0 and missed.my_predictions[0].result_state == PREDICTION_MISS
            shown = (await call(903, "GetTournamentHighlights")).highlights
            assert [e.tag for e in shown] == [1, 3, 4, 4] and len(shown[0].match.game_battle_ids) == 2

            # 8. 领奖：邮件只带配表令牌，签名与请求号由奖励行决定
            oracle = await call(901, "ClaimTournamentReward")
            assert [(r.tier_kind, r.gold_amount) for r in oracle.claimed_rewards] == [(REWARD_TIER_PREDICTION, 12000)]
            mail = h.mail.sent[-1]
            assert mail.sender_kind == 6 and mail.request_id == oracle.claimed_rewards[0].reward_id
            assert mail.title == "@@i18n:tbl:TournamentReward:9:mail_title" and mail.recipient_player_id == 901
            assert mail.body == "@@i18n:tbl:TournamentReward:9:mail_body"
            assert {c.currency_type for c in mail.attachments.currencies} == {3}  # 只发不可交易的绑定银两
            assert verify_service_call(SEND_PERSONAL_MAIL_PATH, mail, "match", clock[0], b"m" * 32)
            assert (await call(901, "ClaimTournamentReward")).error_message.id == ERR_MATCH_TOURNAMENT_REWARD_UNAVAILABLE
            third = await call(cap_of[third_v.squad_b_id], "ClaimTournamentReward")
            assert (third.claimed_rewards[0].tier_kind, third.claimed_rewards[0].gold_amount) == (REWARD_TIER_THIRD_PLACE, 65000)
            fourth = await call(cap_of[third_v.squad_a_id], "ClaimTournamentReward")
            assert (fourth.claimed_rewards[0].tier_kind, fourth.claimed_rewards[0].gold_amount) == (REWARD_TIER_TOP4, 50000)

    asyncio.run(exercise())


def test_entry_checks_fail_closed():
    """参赛等级、队名审核读不到就不放行；资料里没有这名玩家回内部错误，不能当成 0 级。"""

    async def exercise():
        async with tournament_harness([BASE_MS]) as h:
            h.online(101, 102)

            async def create(name="青云剑宗"):
                return (await h.call(101, "CreateTournamentSquad", squad_name=name)).error_message.id

            h.directory.levels[101] = 14
            assert await create() == ERR_MATCH_TOURNAMENT_LEVEL_TOO_LOW
            h.directory.levels[101] = None
            assert await create() == ERR_MATCH_INTERNAL
            h.directory.levels[101] = 15
            h.directory.fail = True
            assert await create() == ERR_MATCH_INTERNAL
            h.directory.fail = False
            h.guard.down = True
            assert await create() == ERR_MATCH_INTERNAL
            h.guard.down = False
            assert await create("违规战队") == ERR_MATCH_TOURNAMENT_SQUAD_NAME_INVALID
            assert await create() == 0

            await h.call(101, "InviteTournamentMember", target_player_id=102)
            squad_id = (await h.call(102, "GetTournamentOverview")).pending_invites[0].squad_id
            h.directory.levels[102] = 1
            joined = await h.call(102, "RespondTournamentInvite", squad_id=squad_id, accept=True)
            assert joined.error_message.id == ERR_MATCH_TOURNAMENT_LEVEL_TOO_LOW
            assert not (await h.call(102, "RespondTournamentInvite", squad_id=squad_id, accept=False)).error_message.id

    asyncio.run(exercise())


def test_reward_mail_failures_keep_rewards_claimable():
    async def exercise():
        async with tournament_harness([BASE_MS]) as h:
            assert (await h.call(5, "ClaimTournamentReward")).error_message.id == ERR_MATCH_TOURNAMENT_REWARD_UNAVAILABLE
            attachments = h.protocol.message("mailpb.MailAttachments")
            attachments.currencies.add(currency_type=3, amount=5)
            raw = attachments.SerializeToString()
            await h.store.run_tournament_tx(lambda tx: tx.insert(
                RewardRow(season_id=1, player_id=5, tier_kind=1, reward_id=71, attachments=raw, delivery_state=1),
                RewardRow(season_id=1, player_id=5, tier_kind=2, reward_id=72, delivery_state=1),  # 不带附件的荣誉奖励
            ))
            h.mail.tip = ERR_MAIL_RECIPIENT_BOX_FULL
            partial = await h.call(5, "ClaimTournamentReward")
            assert partial.error_message.id == ERR_MAIL_RECIPIENT_BOX_FULL
            assert [r.reward_id for r in partial.claimed_rewards] == [72]  # 一条失败不挡其余
            h.manager.mail_client, box = None, h.manager.mail_client
            assert (await h.call(5, "ClaimTournamentReward")).error_message.id == ERR_MATCH_INTERNAL  # 没装配也不吞附件
            h.manager.mail_client, box.tip = box, 0
            claimed = await h.call(5, "ClaimTournamentReward")
            assert not claimed.error_message.id and claimed.claimed_rewards[0].mail_id
            assert {m.request_id for m in box.sent} == {71} and box.sent[0].title == box.sent[-1].title

    asyncio.run(exercise())


# ── 3. 开局生命周期：建房失败、掉线、作废、战果补落、GM 推进 ─────────────────────────────────────────────


async def _two_squads_in_qualifier(h):
    await h.form_squad(101, "青云剑宗", register=True)
    await h.form_squad(201, "太极玄门", register=True)
    h.clock[0] = BASE_MS + 42 * MILLIS_PER_DAY
    await h.manager.run_tick()


def test_launch_failures_return_the_match_to_a_startable_state():
    async def exercise():
        clock = [BASE_MS]
        async with tournament_harness(clock) as h:
            await _two_squads_in_qualifier(h)
            overview = lambda player: h.call(player, "GetTournamentOverview")  # noqa: E731

            # 对方有人不在线：建房前就拦下，缺席的一方退出，等着的一方留在原单上
            h.presence.set_presence(PlayerPresence(player_id=202, online=False))
            assert (await h.start(201)).match.state == MATCH_WAITING_OPPONENT
            clock[0] += 5000
            refused = await h.start(101)
            assert refused.error_message.id == ERR_MATCH_TOURNAMENT_MATCH_NOT_READY and not h.rpc.create_reqs
            assert (await overview(101)).my_active_match.state == MATCH_WAITING_OPPONENT
            assert not (await overview(201)).HasField("my_active_match")

            # 场景拒绝备战：成局作废与退回在同一事务里，票也放掉，重新按开始是新的一次就绪
            h.online(202)
            h.rpc.refuse.add(202)
            refused = await h.start(201)
            assert refused.error_message.id == ERR_MATCH_TOURNAMENT_MATCH_NOT_READY
            assert (await overview(101)).my_active_match.state == MATCH_WAITING_OPPONENT
            h.rpc.refuse.clear()
            clock[0] += 5000
            started = await h.start(201)
            assert not started.error_message.id and started.battle_id
            # 重复按开始原样返回正在打的这一局，不再建一间
            assert (await h.start(101)).match.battle_id == started.battle_id and len(h.rpc.create_reqs) == 1

            # 对局作废：关单、不计这一对的交手，迟到的结果不认
            await h.store.commit_battle_abort(started.battle_id, COMPLETION_SOURCE_BATTLE_RPC)
            assert not (await overview(101)).HasField("my_active_match")
            assert (await overview(101)).my_squad.qualifier_played == 0

            # 提交终局之后副本就崩了：结果发件箱按终局原件补落，只补一次
            await h.start(101)
            clock[0] += 5000
            started = await h.start(201)
            await h.finish(started.battle_id, apply=False)
            assert (await overview(101)).my_active_match.state == MATCH_IN_BATTLE
            await h.service.outbox.run_once()
            await h.service.outbox.run_once()
            mine = (await overview(101)).my_squad
            assert (mine.qualifier_played, mine.qualifier_wins, mine.qualifier_points) == (1, 1, 3)

            # 整池兜底：没人按第二次，驱动把两张等待单配上开局
            for captain in (101, 201):
                h.directory.levels[captain] = 60
            entry = await h.manager.authority.prepare_match(h_caller(201), 0, (), await h.store.next_id())
            assert entry[1] is None
            await h.manager.authority.prepare_match(h_caller(101), 0, (), await h.store.next_id())
            clock[0] += 2000
            await h.manager.run_tick()
            assert (await overview(101)).my_active_match.state == MATCH_IN_BATTLE

    asyncio.run(exercise())


def h_caller(player_id):
    from xuanming.match import CallerIdentity

    return CallerIdentity(player_id, f"Immortal{player_id}", 1, player_id, 1, "gate-v3", 1)


def test_gm_advances_one_stage_at_a_time():
    async def exercise():
        async with tournament_harness([BASE_MS]) as h:
            closed = await h.call(1, "GmAdvanceTournamentStage", season_id=1, expected_stage=STAGE_REGISTRATION)
            assert closed.error_message.id == ERR_FEATURE_UNAVAILABLE and await h.stage() == STAGE_REGISTRATION
        async with tournament_harness([BASE_MS], gm_enabled=True) as h:
            for captain, name in ((101, "青云剑宗"), (201, "太极玄门")):
                await h.form_squad(captain, name, register=True)

            async def advance(stage, season_id=1):
                return await h.call(1, "GmAdvanceTournamentStage", season_id=season_id, expected_stage=stage)

            moved = await advance(STAGE_REGISTRATION)
            assert not moved.error_message.id and moved.season.stage == STAGE_QUALIFIER
            stale = await advance(STAGE_REGISTRATION)  # 重发不会连推两步
            assert stale.error_message.id == ERR_MATCH_TOURNAMENT_STAGE_CLOSED and stale.season.stage == STAGE_QUALIFIER
            started = await h.start(101, 201)
            blocked = await advance(STAGE_QUALIFIER)
            assert blocked.error_message.id == ERR_MATCH_TOURNAMENT_MATCH_NOT_READY and blocked.season.stage == STAGE_QUALIFIER
            await h.finish(started.battle_id)
            await h.finish((await h.start(101, 201)).battle_id)
            assert (await advance(STAGE_QUALIFIER)).season.stage == STAGE_KNOCKOUT
            # 库时钟没跟着拨：就绪超时的兜底照样算得对
            final = (await h.call(1, "ListTournamentStandings")).knockout_bracket[0]
            started = await h.start(101, 201, match_id=final.match_id)
            assert started.battle_id
            assert (await advance(STAGE_KNOCKOUT)).error_message.id == ERR_MATCH_TOURNAMENT_MATCH_NOT_READY
            await h.finish(started.battle_id)
            assert (await advance(STAGE_KNOCKOUT)).season.stage == STAGE_SETTLED  # 换阵中的系列赛按已打的胜场裁
            over = (await h.call(1, "ListTournamentStandings")).knockout_bracket[0]
            assert (over.state, over.wins_a) == (MATCH_FORFEIT, 1) and over.winner_squad_id == final.squad_a_id
            after = await advance(STAGE_SETTLED)
            assert (after.season.season_id, after.season.stage) == (2, STAGE_REGISTRATION)
        # 只认启动时的运行模式：没写、生产、认不出的值都关着
        assert [gm_client_rpcs_allowed({"MATCH_RUN_MODE": m}) for m in ("", "prod", "Release", "devv", " Dev ", "test")] == (
            [False] * 4 + [True] * 2
        )

    asyncio.run(exercise())


# ── 4. CustomDuelRules / TournamentBattleContext / is_wuxing_tower 经 Gather 透传验证 ──────────────────


def test_custom_duel_rules_tournament_context_and_wuxing_tower_forwarding():
    async def exercise():
        protocol = Protocol()
        key = Ed25519PrivateKey.generate()
        verifier = CallerVerifier([key.public_key()], allowed_callers=("gate",))
        store = MemoryMatchStore(protocol)
        config = MatchConfig(require_network_probe=False)
        presence = MemoryPresenceProvider()
        for pid in (1001, 1002, 1003):
            presence.set_presence(PlayerPresence(player_id=pid, online=True, scene_grpc_endpoint="scene-1:9001",
                                                 session_id=(1 << 17) | pid, gate_instance_id="gate-1"))
        nodes = StaticBattleNodeResolver(
            [BattleNodeEntry(node_id=10, node_uuid="battle-uuid-1", grpc_endpoint="battle-1:9100", physical_region=1)]
        )
        rpc = RecordingRpc(protocol)
        gather = GatherPipeline(protocol, store, config, rpc, presence, nodes)
        spectate = SpectateManager(protocol, store, config, rpc, presence)
        tm = TournamentManager(protocol, store, directory=PlayerDirectory(), content_guard=TextGuard(), presence=presence)
        svc = MatchGrpcService(
            protocol,
            store,
            config,
            gate_verifier=verifier,
            presence=presence,
            battle_nodes=nodes,
            gather=gather,
            spectate=spectate,
            tournament=tm,
            inline_gather=True,
        )
        server, port = await serve_grpc(protocol, "127.0.0.1:0", svc.services(), pass_context=True)
        client = GrpcClient(f"127.0.0.1:{port}", timeout=5.0)
        try:
            async def call(player_id: int, method: str, req_msg):
                path = f"/match.MatchService/{method}"
                details = protocol.message(
                    "SessionDetails",
                    session_id=(1 << 17) | player_id,
                    player_id=player_id,
                    gate_node_id=1,
                    gate_instance_id="gate-1",
                    session_incarnation=100 + player_id,
                    owner_revision=1,
                    authenticated_account=f"P{player_id}",
                )
                meta = session_metadata(details.SerializeToString(deterministic=True), path, key)
                raw = await client.call(path, req_msg.SerializeToString(deterministic=True), metadata=meta)
                return protocol.parse(f"match.{method}Response", raw)

            # 1. 非法回合上限（7 不在 {0,8,12,20}）与非法预设被拒绝
            bad_req = protocol.message("match.ChallengePlayerRequest", target_player_id=1002)
            bad_req.custom_rules.round_limit_override = 7
            bad_resp = await call(1001, "ChallengePlayer", bad_req)
            assert bad_resp.error_message.id == ERR_INVALID_PARAMETER

            bad_preset_req = protocol.message("match.ChallengePlayerRequest", target_player_id=1002)
            bad_preset_req.custom_rules.use_free_preset = True
            bad_preset_req.custom_rules.challenger_character_preset_id = 999
            bad_preset_resp = await call(1001, "ChallengePlayer", bad_preset_req)
            assert bad_preset_resp.error_message.id == ERR_MATCH_RANKED_PRESET_INVALID

            # 支援预设 103 守心 / 203 护主只在每侧 3 人及以上的对局提供，切磋坊是 1V1，双方都选不了
            support_req = protocol.message("match.ChallengePlayerRequest", target_player_id=1002)
            support_req.custom_rules.use_free_preset = True
            for char_preset, pet_preset in ((103, 201), (102, 203)):
                support_req.custom_rules.challenger_character_preset_id = char_preset
                support_req.custom_rules.challenger_pet_preset_id = pet_preset
                refused = await call(1001, "ChallengePlayer", support_req)
                assert refused.error_message.id == ERR_MATCH_RANKED_PRESET_INVALID

            # 2. 合法自定义切磋（公平模板 + 公开观战 + 禁控 + 物法易势 + 8 回合）经 Gather 冻结至 Prepare & Create
            ok_req = protocol.message("match.ChallengePlayerRequest", target_player_id=1002)
            ok_req.custom_rules.use_free_preset = True
            ok_req.custom_rules.enable_polarity_rotation = True
            ok_req.custom_rules.round_limit_override = 8
            ok_req.custom_rules.ban_control_skills = True
            ok_req.custom_rules.allow_public_spectate = True
            ok_req.custom_rules.challenger_character_preset_id = 102
            ok_req.custom_rules.challenger_pet_preset_id = 201
            ch = await call(1001, "ChallengePlayer", ok_req)
            assert not ch.error_message.id and ch.challenge_id > 0

            rc_req = protocol.message(
                "match.RespondChallengeRequest",
                challenge_id=ch.challenge_id,
                accept=True,
                responder_character_preset_id=103,
                responder_pet_preset_id=202,
            )
            refused = await call(1002, "RespondChallenge", rc_req)
            assert refused.error_message.id == ERR_MATCH_RANKED_PRESET_INVALID and not rpc.create_reqs
            rc_req.responder_character_preset_id = 101
            rc = await call(1002, "RespondChallenge", rc_req)
            assert not rc.error_message.id
            assert len(rpc.create_reqs) == 1
            creq = rpc.create_reqs[0]
            assert creq.spectate_visibility == SPECTATE_VISIBILITY_PUBLIC
            assert creq.custom_duel_rules.use_free_preset and creq.custom_duel_rules.ban_control_skills
            assert creq.custom_duel_rules.round_limit_override == 8 and creq.custom_duel_rules.enable_polarity_rotation
            assert creq.ranked_context.season_id == 0 and creq.ranked_context.use_free_preset
            presets_map = {
                int(m.player_id): (int(m.presets.character_preset_id), int(m.presets.pet_preset_id))
                for m in creq.ranked_context.members
            }
            assert presets_map == {1001: (102, 201), 1002: (101, 202)}
            assert all(pr.custom_duel_rules.round_limit_override == 8 for pr in rpc.prepare_reqs)

            # 3. TournamentBattleContext 冻结透传 + 成员真实外观自动回填
            sq_res = await call(1001, "CreateTournamentSquad", protocol.message("match.CreateTournamentSquadRequest", squad_name="灵脉问道", emblem_id=4))
            assert not sq_res.error_message.id
            tctx = protocol.message(
                "TournamentBattleContext",
                season_id=1,
                match_id=777,
                best_of=3,
                game_index=2,
                wins_a=1,
                wins_b=0,
                leyline_element=LEYLINE_WATER,
                squad_a_id=sq_res.squad.squad_id,
                squad_a_name="灵脉问道",
                squad_a_emblem_id=4,
                is_third_place=True,
            )
            tk_a = protocol.message("match.MatchAuthorityTicketRecord", player_id=1001, ticket="tk-t-1", state=1, expires_ms=9_999_999_999_999)
            store._state.tickets[1001] = tk_a
            f_tourney = await store.claim_formation(
                mode=MODE_SEASON_TOURNAMENT,
                config_id=5,
                members=[(1001, "tk-t-1", 0, True)],
                physical_region=1,
                target_node_id=10,
                target_instance_id="battle-uuid-1",
                target_endpoint="battle-1:9100",
                release_track="stable",
                battle_deadline_ms=60_000,
                requeue_on_failure=False,
                tournament_context=tctx.SerializeToString(deterministic=True),
            )
            assert await gather.run_formation(f_tourney)
            assert rpc.create_reqs[-1].tournament_context.leyline_element == LEYLINE_WATER
            assert rpc.create_reqs[-1].tournament_context.is_third_place
            assert next(p for p in rpc.create_reqs[-1].players if p.player_id == 1001).is_team_captain
            # Gather 已顺手回填成员 1001 真实外观
            ov_after = await call(1001, "GetTournamentOverview", protocol.message("match.GetTournamentOverviewRequest"))
            assert ov_after.my_squad.members[0].appearance_id == "skin_1001" and ov_after.my_squad.members[0].class_id == 3

            # 4. JoinQueue(is_wuxing_tower=True) 透传至 PrepareBattleRequest
            jq_req = protocol.message(
                "match.JoinQueueRequest",
                mode=MODE_PVE_SOLO,
                battle_config_id=101,
                request_id=str(uuid.uuid4()),
                is_wuxing_tower=True,
            )
            jq = await call(1003, "JoinQueue", jq_req)
            assert jq.error_code == 0 and jq.queue_ticket
            assert rpc.prepare_reqs[-1].player_id == 1003 and rpc.prepare_reqs[-1].is_wuxing_tower is True
            # 普通单人 PVE 切磋保持私密
            assert rpc.create_reqs[-1].spectate_visibility == SPECTATE_VISIBILITY_PRIVATE
        finally:
            await client.close()
            await svc.close()
            await server.stop(0)

    asyncio.run(exercise())


# ── 5. 真实 Gate TCP：单进程 Runtime("local") 里报名、GM 推进、真实开打、战果回到赛事 ────────────────────


async def _gate_call(client, call_id: int, message_name: str, **fields):
    p = client.protocol
    mid = p.message_ids[message_name]
    req = p.message(p.routes[mid].request_type, **fields)
    return await client.rpc(mid, call_id, req)


def test_real_gate_tcp_plays_a_tournament_battle(tmp_path, monkeypatch):
    monkeypatch.setenv("GATE_RUN_MODE", "dev")
    monkeypatch.setenv("MATCH_RUN_MODE", "dev")

    async def exercise():
        settings = _settings(tmp_path)
        async with Runtime(settings, "local", dev_token=TOKEN) as runtime:
            async with _enter(runtime, account="v3alpha") as (client_a, player_a):
                async with _enter(runtime, account="v3beta") as (client_b, player_b):
                    # 新角色 1 级，够不着 15 级的参赛门槛
                    low = await _gate_call(client_a, 100, "MatchServiceCreateTournamentSquad", squad_name="玄冥问道")
                    assert low.error_message.id == ERR_MATCH_TOURNAMENT_LEVEL_TOO_LOW

                    # 一人一队、门槛放到 1 级，好用两个真客户端打完一局
                    tournament = runtime.local_services.tournament
                    tournament.catalog.rule = replace(
                        tournament.catalog.rule, min_level=1, battle_team_size=1, participation_min_matches=1
                    )
                    async with runtime.local_services.match_store._lock:
                        runtime.local_services.match_store._state.tournament.clear()  # 按新规则重开第 1 季
                    squads = []
                    for client, name in ((client_a, "玄冥问道"), (client_b, "太极玄门")):
                        created = await _gate_call(client, 101, "MatchServiceCreateTournamentSquad", squad_name=name, emblem_id=4)
                        assert not created.error_message.id and created.squad.emblem_id == 4
                        squads.append(created.squad.squad_id)
                        locked = await _gate_call(client, 102, "MatchServiceRegisterTournamentSquad")
                        assert not locked.error_message.id
                    changed = await _gate_call(client_a, 103, "MatchServiceUpdateTournamentSquadEmblem", emblem_id=8)
                    assert changed.squad.emblem_id == 8
                    predicted = await _gate_call(
                        client_b, 104, "MatchServicePredictTournamentMatch", match_id=1, predicted_squad_id=squads[0]
                    )
                    assert predicted.error_message.id == ERR_MATCH_TOURNAMENT_STAGE_CLOSED
                    board = await _gate_call(client_b, 105, "MatchServiceGetTournamentPredictionBoard", season_id=0)
                    assert not board.error_message.id and board.season_id == 1 and board.min_hits_for_reward == 2
                    bad = await _gate_call(
                        client_b, 107, "MatchServiceSendTournamentSpectateCheer", battle_id=123456, phrase_id=1, side=0
                    )
                    assert bad.error_message.id == ERR_MATCH_TOURNAMENT_SPECTATE_CHEER_INVALID

                    moved = await _gate_call(
                        client_a, 108, "MatchServiceGmAdvanceTournamentStage", season_id=1, expected_stage=STAGE_REGISTRATION
                    )
                    assert not moved.error_message.id and moved.season.stage == STAGE_QUALIFIER

                    for played in (1, 2):  # 打完一局票就放掉，场景收完上一局的结算就能开下一局
                        first = await _gate_call(client_a, 200, "MatchServiceStartTournamentMatch")
                        assert not first.error_message.id and not first.battle_id, first  # 只挂单
                        for attempt in range(40):
                            started = await _gate_call((client_b, client_a)[attempt % 2], 201 + attempt, "MatchServiceStartTournamentMatch")
                            if started.battle_id:
                                break
                            assert started.error_message.id in (0, ERR_MATCH_TOURNAMENT_MATCH_NOT_READY), started
                            await asyncio.sleep(0.4)
                        assert started.battle_id and started.match.state == MATCH_IN_BATTLE, started
                        battle = runtime.battle
                        room = battle.rooms[started.battle_id]
                        while not room.proposed_outcome:
                            battle._resolve(room)
                        for _ in range(40):
                            await asyncio.sleep(0.4)  # 同一消息号一秒至多 3 次
                            mine = await _gate_call(client_a, 130 + played, "MatchServiceGetTournamentOverview")
                            if mine.my_squad.qualifier_played == played:
                                break
                        assert mine.my_squad.qualifier_played == played, mine

    asyncio.run(exercise())
