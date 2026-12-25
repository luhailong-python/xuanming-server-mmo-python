"""PvE 类玩家怪物 AI（短期记忆/小队协同/性格/微扰动/指令限幅）与异步 LLM 慢脑导演单测。

与 C++ `dungeon_monster_ai_test.cpp` + `pve_llm_director_test.cpp` 及 Java 同名测试套件逐项对齐。
"""

from __future__ import annotations

import asyncio
import json

from xuanming.nodes.battle import BattleNode, TurnEngine
from xuanming.nodes.battle_dropin_effects import (
    MAX_DIRECTOR_CALLOUT_BYTES,
    MAX_DIRECTOR_TTL_ROUNDS,
    MAX_DIRECTOR_WEIGHT_DELTA,
    BossPhaseId,
    DungeonMonsterAiController,
    EnemyTargetTacticalDigest,
    MonsterAiArchetype,
    MonsterAiDirectorDirective,
    MonsterAiStance,
    MonsterAiTacticalSummary,
    _MonsterTargetMemory,
    build_archetype_monster_ai_profile,
    sanitize_and_clamp_directive,
    sanitize_director_callout,
)
from xuanming.nodes.battle_effects import STUN
from xuanming.nodes.battle_tables import BattleBuff, BattleSkill
from xuanming.nodes.pve_llm_director import (
    HttpRequestSpec,
    HttpResult,
    PveLlmConfig,
    PveLlmDirector,
    parse_openai_director_response,
    parse_openai_endpoint_url,
)
from xuanming.protocol import Protocol


def _player(protocol: Protocol, player_id: int, *, health: int = 1000, speed: int = 100, skills: tuple[int, ...] = ()):
    return protocol.message(
        "BattlePlayerSnapshot",
        player_id=player_id,
        player_name=f"P{player_id}",
        level=20,
        base_attributes=protocol.message(
            "BaseAttributesComp", health=health, mana=300, strength=10, armor=20, speed=speed,
        ),
        max_health=health,
        max_mana=300,
        physical_attack=100,
        magic_attack=120,
        defense=100,
        team_index=0,
        class_id=1,
        skill_table_ids=list(skills),
        routing=protocol.message("BattleRouting", gate_instance_id="g1", scene_instance_id="s1"),
    )


def _monster(protocol: Protocol, monster_table_id: int, *, health: int = 1000, speed: int = 80, is_boss: bool = False):
    return protocol.message(
        "BattleActorState",
        actor_type=2,
        monster_table_id=monster_table_id,
        level=20,
        attributes=protocol.message(
            "BaseAttributesComp", health=health, mana=300, strength=10, armor=10, speed=speed,
        ),
        max_health=health,
        max_mana=300,
        physical_attack=80,
        magic_attack=80,
        defense=40,
        is_boss=is_boss,
        name=f"M{monster_table_id}",
    )


def _request(protocol: Protocol, players, *, battle_id: int = 8001, seed: int = 42):
    return protocol.message(
        "CreateBattleRequest",
        battle_id=battle_id,
        match_mode=4,
        battle_config_id=101,
        seed=seed,
        outcome_protocol_version=1,
        placement_operation_id=f"op-{battle_id}",
        target_instance_id="battle-1",
        required_physical_region=1,
        admit_before_ms=10_000_000,
        deadline_ms=20_000_000,
        players=list(players),
    )


# ---------------------------------------------------------------------------
# 1. 本地确定性类玩家 PvE AI 测试（5 项核心行为，与 C++ / Java 逐项对齐）
# ---------------------------------------------------------------------------


def test_humanlike_ai_counters_healer_and_defend_turtle():
    p = Protocol()
    strike = BattleSkill(40.0, mana_cost=0, physical=True, requires_target=True)
    heal_skill = BattleSkill(0.0, mana_cost=0, heal_multiplier=1.0, heal_per_level=2.0)

    # 两名玩家初始血量与速度完全相同：P1 连防龟缩，P2 持续治疗
    p1 = _player(p, 101, health=1000, speed=100)
    p2 = _player(p, 102, health=1000, speed=100, skills=(601,))
    boss = _monster(p, 4001, health=1500, speed=70, is_boss=True)

    profile = build_archetype_monster_ai_profile(MonsterAiArchetype.TACTICIAN, monster_skill_ids=(501,))
    engine = TurnEngine(
        p, _request(p, [p1, p2], battle_id=8010),
        monsters=[boss],
        skills={501: strike, 601: heal_skill},
        items={},
        max_rounds=10,
        monster_ai_profiles={4001: profile},
    )
    # 模拟短期记忆：P1 连续防御 2 回合，P2 刚完成 600 点治疗
    engine.monster_ai.memory_by_target[101] = _MonsterTargetMemory(defend_streak=2)
    engine.monster_ai.memory_by_target[102] = _MonsterTargetMemory(recent_healing_done=600)

    boss_actor = next(a for a in engine.actors.values() if a.actor_type == 2)
    action = engine.monster_ai.decide_for_actor(boss_actor)
    assert action is not None
    assert action.target_id == 102


def test_squad_coordination_avoids_overfocus_and_overlapping_control():
    p = Protocol()
    stun_skill = BattleSkill(10.0, mana_cost=0, physical=False, requires_target=True, effects=(901,))
    stun_buff = BattleBuff(buff_type=STUN, duration_rounds=1)

    p1 = _player(p, 201, health=1000, speed=120)
    p2 = _player(p, 202, health=1000, speed=118)
    boss = _monster(p, 4100, health=2000, speed=90, is_boss=True)
    m1 = _monster(p, 4101, health=1000, speed=85, is_boss=False)
    m2 = _monster(p, 4102, health=1000, speed=80, is_boss=False)

    prof = build_archetype_monster_ai_profile(MonsterAiArchetype.DISRUPTOR, monster_skill_ids=(701,))
    engine = TurnEngine(
        p, _request(p, [p1, p2], battle_id=8020),
        monsters=[boss, m1, m2],
        skills={701: stun_skill},
        buffs={901: stun_buff},
        items={},
        max_rounds=10,
        monster_ai_profiles={0: prof},
    )
    engine.monster_ai.fill_actions()
    monsters = [a for a in engine.actors.values() if a.actor_type == 2]
    boss_actor = next(a for a in monsters if a.is_boss)
    minions = [a for a in monsters if not a.is_boss]

    boss_act = engine.pending[boss_actor.actor_id]
    assert boss_act.action_type == 2 and boss_act.skill_table_id == 701
    # 至少有队友因防重叠控制/防全员盲目扎堆而切换目标或改出非重叠招式
    minion_actions = [engine.pending[m.actor_id] for m in minions]
    assert any(
        (act.target_id != boss_act.target_id) or (act.skill_table_id != 701)
        for act in minion_actions
    )


def test_top2_imperfection_is_deterministic_and_never_skips_lethal():
    p = Protocol()
    strike = BattleSkill(45.0, mana_cost=0, physical=True, requires_target=True)
    p1 = _player(p, 301, health=1000, speed=100)
    p2 = _player(p, 302, health=1000, speed=100)
    boss = _monster(p, 4200, health=2000, speed=80, is_boss=True)

    # 1. 满血对称目标：相同 seed 多轮判定 100% 确定性复现
    prof = build_archetype_monster_ai_profile(MonsterAiArchetype.BERSERKER, monster_skill_ids=(501,))
    e1 = TurnEngine(p, _request(p, [p1, p2], battle_id=8030, seed=777), monsters=[boss], skills={501: strike}, items={}, max_rounds=10, monster_ai_profiles={0: prof})
    e2 = TurnEngine(p, _request(p, [p1, p2], battle_id=8030, seed=777), monsters=[boss], skills={501: strike}, items={}, max_rounds=10, monster_ai_profiles={0: prof})
    a1 = next(a for a in e1.actors.values() if a.actor_type == 2)
    a2 = next(a for a in e2.actors.values() if a.actor_type == 2)
    for r in range(1, 15):
        e1.round_index = r
        e2.round_index = r
        act1 = e1.monster_ai.decide_for_actor(a1)
        act2 = e2.monster_ai.decide_for_actor(a2)
        assert act1.action_type == act2.action_type
        assert act1.target_id == act2.target_id
        assert act1.skill_table_id == act2.skill_table_id

    # 2. 极残血斩杀目标（<= 18% HP）：跨多个种子绝不放走残血
    e1.actors[302].attributes.health = 100  # 10% HP -> likely_lethal=True
    for r in range(1, 20):
        e1.round_index = r
        act = e1.monster_ai.decide_for_actor(a1)
        assert act is not None and act.target_id == 302


def test_director_directive_clamping_utf8_callout_and_stale_rejection():
    # UTF-8 安全截断 + 控制字符清洗
    noisy = "  \n\t休想苟活\x00\x07！  " + ("杀" * 40)
    cleaned = sanitize_director_callout(noisy, MAX_DIRECTOR_CALLOUT_BYTES)
    assert "\n" not in cleaned and "\x00" not in cleaned
    assert len(cleaned.encode("utf-8")) <= MAX_DIRECTOR_CALLOUT_BYTES
    cleaned.encode("utf-8").decode("utf-8")  # 合法 UTF-8

    clamped = sanitize_and_clamp_directive(
        MonsterAiDirectorDirective(
            issued_round=2,
            expected_phase=int(BossPhaseId.OPENING),
            ttl_rounds=99,
            stance=MonsterAiStance.HUNT_HEALER,
            focus_low_hp_delta=99999,
            focus_healer_delta=-99999,
            callout=noisy,
        )
    )
    assert clamped.ttl_rounds == MAX_DIRECTOR_TTL_ROUNDS
    assert clamped.focus_low_hp_delta == MAX_DIRECTOR_WEIGHT_DELTA
    assert clamped.focus_healer_delta == -MAX_DIRECTOR_WEIGHT_DELTA

    p = Protocol()
    strike = BattleSkill(40.0, mana_cost=0, physical=True, requires_target=True)
    engine = TurnEngine(
        p, _request(p, [_player(p, 401), _player(p, 402)], battle_id=8040),
        monsters=[_monster(p, 4300, is_boss=True)],
        skills={501: strike},
        items={},
        max_rounds=10,
        auto_human_like_monster_ai=True,
    )
    # 过期回合（round 5 vs issued 2 -> 5 > 2 + 2）被拒收
    engine.round_index = 5
    assert not engine.apply_monster_ai_director_directive(
        MonsterAiDirectorDirective(issued_round=2, expected_phase=int(BossPhaseId.OPENING), stance=MonsterAiStance.HUNT_HEALER)
    )
    # 阶段不匹配（ENRAGE vs OPENING）被拒收
    engine.round_index = 2
    assert not engine.apply_monster_ai_director_directive(
        MonsterAiDirectorDirective(issued_round=2, expected_phase=int(BossPhaseId.ENRAGE), stance=MonsterAiStance.HUNT_HEALER)
    )
    # 合法指令生效且阵亡/不存在的 preferred_target_id 被清零
    assert engine.apply_monster_ai_director_directive(
        MonsterAiDirectorDirective(
            issued_round=2,
            expected_phase=int(BossPhaseId.OPENING),
            ttl_rounds=2,
            stance=MonsterAiStance.HUNT_HEALER,
            preferred_target_id=999999,
            callout="集火奶妈！",
        )
    )
    assert engine.active_monster_ai_directive is not None
    assert engine.active_monster_ai_directive.preferred_target_id == 0
    assert engine.last_monster_ai_callout == "集火奶妈！"


def test_auto_humanlike_binding_and_replay_determinism():
    p = Protocol()
    strike = BattleSkill(35.0, mana_cost=0, physical=True, requires_target=True)
    req = _request(p, [_player(p, 501, health=1200), _player(p, 502, health=1200)], battle_id=8050, seed=12345)
    monsters = [_monster(p, 4401, health=1500, is_boss=True), _monster(p, 4402, health=800)]

    e1 = TurnEngine(p, req, monsters=monsters, skills={501: strike}, items={}, max_rounds=10, auto_human_like_monster_ai=True)
    e2 = TurnEngine(p, req, monsters=monsters, skills={501: strike}, items={}, max_rounds=10, auto_human_like_monster_ai=True)
    assert e1.has_monster_ai_controllers
    assert e1.build_monster_ai_tactical_summary() is not None

    for _ in range(3):
        t1 = e1.resolve()
        t2 = e2.resolve()
        assert t1.SerializeToString(deterministic=True) == t2.SerializeToString(deterministic=True)


# ---------------------------------------------------------------------------
# 2. 异步 LLM 慢脑导演测试（纯 asyncio 零阻塞 / 熔断 / 并发 / Stop 安全 / 回环端到端）
# ---------------------------------------------------------------------------


def _sample_summary(battle_id: int, round_index: int) -> MonsterAiTacticalSummary:
    return MonsterAiTacticalSummary(
        battle_id=battle_id,
        round_index=round_index,
        boss_actor_id=0x8000000000000001,
        boss_table_id=201,
        boss_phase=BossPhaseId.OPENING,
        boss_hp_permyriad=8500,
        boss_archetype=MonsterAiArchetype.TACTICIAN,
        alive_monster_count=2,
        alive_enemy_count=1,
        active_stance=MonsterAiStance.NONE,
        boss_skill_ids=(9701,),
        enemies=(EnemyTargetTacticalDigest(9102, True, 7500, False, 0, 10000, 3000),),
    )


def _ok_openai(content_json: str) -> HttpResult:
    body = json.dumps({"choices": [{"message": {"role": "assistant", "content": content_json}}]})
    return HttpResult(ok=True, timed_out=False, status_code=200, body=body)


class _FakeTransport:
    def __init__(self) -> None:
        self.pending: list[asyncio.Future[HttpResult]] = []
        self.cancel_count = 0

    async def send(self, request: HttpRequestSpec) -> HttpResult:
        fut: asyncio.Future[HttpResult] = asyncio.get_running_loop().create_future()
        self.pending.append(fut)
        return await fut

    def cancel_all(self) -> None:
        self.cancel_count += 1
        for fut in self.pending:
            if not fut.done():
                fut.cancel()
        self.pending.clear()

    def complete_next(self, result: HttpResult) -> None:
        fut = self.pending.pop(0)
        if not fut.done():
            fut.set_result(result)


def test_endpoint_url_validation_and_openai_markdown_parsing():
    assert parse_openai_endpoint_url("http://127.0.0.1:11434/v1/chat/completions") is not None
    assert parse_openai_endpoint_url("https://api.groq.com/openai/v1/chat/completions") is not None
    assert parse_openai_endpoint_url("ftp://example.com/v1") is None
    assert parse_openai_endpoint_url("https://user:pass@api.groq.com/v1") is None
    assert parse_openai_endpoint_url("http://bad host/v1") is None
    assert parse_openai_endpoint_url("http://127.0.0.1:11434").path == "/v1/chat/completions"
    cfg = PveLlmConfig.from_env({  # 变量名与三个版本共用的部署说明一致
        "MMORPG_PVE_LLM_ENABLED": "1", "MMORPG_PVE_LLM_BASE_URL": " http://127.0.0.1:11434/v1/chat/completions ",
        "MMORPG_PVE_LLM_CIRCUIT_FAILURES": "2", "MMORPG_PVE_LLM_CIRCUIT_COOLDOWN_MS": "999999", "MMORPG_PVE_LLM_TIMEOUT_MS": "1",
    })
    assert cfg.enabled and cfg.endpoint_url == "http://127.0.0.1:11434/v1/chat/completions"
    assert (cfg.failure_threshold, cfg.cooldown_ms, cfg.timeout_ms) == (2, 300_000, 300)

    fenced = (
        "```json\n"
        '{"stance":"hunt_healer","preferred_target_id":"9102","ttl_rounds":9,'
        '"weight_patch":{"focus_healer":99999,"focus_low_hp":-88888,"skill_bias":1200},'
        '"callout":"别躲后面偷奶！"}\n'
        "```"
    )
    parsed = parse_openai_director_response(_ok_openai(fenced).body, issued_round=3, expected_phase=2)
    assert parsed is not None
    assert parsed.issued_round == 3
    assert parsed.expected_phase == 2
    assert parsed.stance == MonsterAiStance.HUNT_HEALER
    assert parsed.preferred_target_id == 9102
    assert parsed.ttl_rounds == MAX_DIRECTOR_TTL_ROUNDS
    assert parsed.focus_healer_delta == MAX_DIRECTOR_WEIGHT_DELTA
    assert parsed.focus_low_hp_delta == -MAX_DIRECTOR_WEIGHT_DELTA
    assert parsed.skill_bias_delta == 1200
    assert parsed.callout == "别躲后面偷奶！"
    assert parse_openai_director_response("not json", 1, 2) is None


def test_async_director_apply_stale_circuit_breaker_concurrency_and_stop():
    async def _run():
        # 1. 新鲜建议生效 + stale 不触发熔断
        transport = _FakeTransport()
        now = [100_000]
        cfg = PveLlmConfig(
            enabled=True,
            endpoint_url="http://127.0.0.1:11434/v1/chat/completions",
            model="qwen2.5:3b",
            timeout_ms=1500,
            interval_rounds=3,
            max_inflight=4,
            failure_threshold=2,
            cooldown_ms=5000,
        )
        director = PveLlmDirector(cfg, transport=transport, now_ms=lambda: now[0])
        applied: list[MonsterAiDirectorDirective] = []

        assert director.request_advice(_sample_summary(1001, 2), lambda bid, d: (applied.append(d) or True))
        await asyncio.sleep(0)
        assert director.metrics_snapshot().inflight == 1
        transport.complete_next(_ok_openai('{"stance":"burst_low_hp","weight_patch":{"focus_low_hp":1500}}'))
        await asyncio.sleep(0)
        assert len(applied) == 1 and applied[0].stance == MonsterAiStance.BURST_LOW_HP
        assert director.metrics_snapshot().applied == 1 and director.metrics_snapshot().inflight == 0

        assert director.request_advice(_sample_summary(1002, 1), lambda bid, d: False)
        await asyncio.sleep(0)
        transport.complete_next(_ok_openai('{"stance":"fortify"}'))
        await asyncio.sleep(0)
        assert director.metrics_snapshot().stale == 1
        assert not director.metrics_snapshot().circuit_open

        # 2. 连续 429 触发熔断，冷却到期后半开单探恢复
        for _ in range(2):
            assert director.request_advice(_sample_summary(9, 1), lambda bid, d: True)
            await asyncio.sleep(0)
            transport.complete_next(HttpResult(ok=True, timed_out=False, status_code=429, body=""))
            await asyncio.sleep(0)
        assert director.metrics_snapshot().circuit_open
        assert director.metrics_snapshot().rate_limited == 2
        assert not director.request_advice(_sample_summary(9, 1), lambda bid, d: True)
        assert director.metrics_snapshot().circuit_open_rejected == 1

        now[0] += 6000
        assert director.request_advice(_sample_summary(9, 1), lambda bid, d: True)
        assert not director.request_advice(_sample_summary(9, 1), lambda bid, d: True)  # 半开只放 1 个探测
        await asyncio.sleep(0)
        transport.complete_next(_ok_openai('{"stance":"pressure_all"}'))
        await asyncio.sleep(0)
        assert not director.metrics_snapshot().circuit_open
        assert director.metrics_snapshot().applied == 2

        # 3. 并发上限 + stop() 取消在途请求（零幽灵回调）
        t2 = _FakeTransport()
        d2 = PveLlmDirector(
            PveLlmConfig(
                enabled=True,
                endpoint_url="http://127.0.0.1:11434/v1/chat/completions",
                max_inflight=1,
            ),
            transport=t2,
        )
        called = [False]
        assert d2.request_advice(_sample_summary(1, 1), lambda bid, d: (called.__setitem__(0, True) or True))
        assert not d2.request_advice(_sample_summary(2, 1), lambda bid, d: True)
        assert d2.metrics_snapshot().concurrency_full_rejected == 1
        await asyncio.sleep(0)
        d2.stop()
        await asyncio.sleep(0)
        assert not called[0]
        assert t2.cancel_count == 1

    asyncio.run(_run())


def test_real_asyncio_loopback_http_transport_and_battle_node_integration():
    async def _run():
        seen_auth: list[str] = []

        async def _handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            raw = await reader.read(65536)
            text = raw.decode("utf-8", errors="replace")
            for line in text.split("\r\n"):
                if line.lower().startswith("authorization:"):
                    seen_auth.append(line.split(":", 1)[1].strip())
            body = json.dumps(
                {
                    "choices": [
                        {
                            "message": {
                                "role": "assistant",
                                "content": json.dumps(
                                    {
                                        "stance": "disrupt_carry",
                                        "weight_patch": {"focus_threat": 2200},
                                        "callout": "封住主力！",
                                    },
                                    ensure_ascii=False,
                                ),
                            }
                        }
                    ]
                },
                ensure_ascii=False,
            ).encode("utf-8")
            resp = (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/json\r\n"
                + f"Content-Length: {len(body)}\r\n".encode("ascii")
                + b"Connection: close\r\n\r\n"
                + body
            )
            writer.write(resp)
            await writer.drain()
            writer.close()
            await writer.wait_closed()

        server = await asyncio.start_server(_handle, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            p = Protocol()
            strike = BattleSkill(35.0, mana_cost=0, physical=True, requires_target=True)
            cfg = PveLlmConfig(
                enabled=True,
                endpoint_url=f"http://127.0.0.1:{port}/v1/chat/completions",
                api_key="test-secret",
                model="qwen2.5:3b",
                timeout_ms=2000,
                interval_rounds=3,
                max_inflight=4,
            )
            director = PveLlmDirector(cfg)
            node = BattleNode(
                p,
                node_id=1,
                instance_id="battle-1",
                host="127.0.0.1",
                port=19001,
                ticket_secret="secret",
                now_ms=lambda: 1_000_000,
                on_outcome=lambda bid, out: None,
                monster_factory=lambda req: [_monster(p, 4501, is_boss=True)],
                skills={501: strike},
                auto_human_like_pve_ai=True,
                pve_llm_director=director,
            )
            resp = node.create(_request(p, [_player(p, 601)], battle_id=8099))
            assert resp.error_message.id == 0

            # 等待异步回环请求在事件循环内落位到战斗引擎
            deadline = asyncio.get_running_loop().time() + 3.0
            room = node.rooms[8099]
            while room.engine.active_monster_ai_directive is None and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.02)

            assert room.engine.active_monster_ai_directive is not None
            assert room.engine.active_monster_ai_directive.stance == MonsterAiStance.DISRUPT_CARRY
            assert room.engine.active_monster_ai_directive.focus_threat_delta == 2200
            assert room.engine.last_monster_ai_callout == "封住主力！"
            assert seen_auth == ["Bearer test-secret"]
            metrics_text = node.collect_metrics_text()
            assert 'battle_pve_llm_requests_total{result="applied"} 1' in metrics_text
            node.close()
        finally:
            server.close()
            await server.wait_closed()

    asyncio.run(_run())
