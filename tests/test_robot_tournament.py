"""群仙问道赛三个机器人冒烟，在单进程 ``Runtime("local")`` 上真连 Gate 与 Battle 跑通。"""

import asyncio
import secrets
from dataclasses import replace

import pytest

from xuanming.nodes import battle as battle_node
from xuanming.robot import TOURNAMENT_SMOKES, GateRobotClient
from xuanming.runtime import Runtime
from xuanming.settings import Settings


@pytest.mark.parametrize("name", TOURNAMENT_SMOKES)
def test_tournament_smoke_against_local_runtime(name, tmp_path, monkeypatch):
    for env in ("GATE_RUN_MODE", "SCENE_RUN_MODE", "MATCH_RUN_MODE"):
        monkeypatch.setenv(env, "test")
    # 一场 3V3 按演出时长要打四十来秒：用例里不等演出，回合照样逐个结算
    monkeypatch.setattr(battle_node, "AUTO_COMMAND_WINDOW_MS", 0)
    monkeypatch.setattr(battle_node, "estimate_turn_playback_ms", lambda _turn: 0)
    defaults = Settings()
    settings = replace(
        defaults, database=tmp_path / "players.sqlite3", gate=replace(defaults.gate, port=0),
        scene=replace(defaults.scene, port=0, grpc_port=0), battle=replace(defaults.battle, port=0, grpc_port=0),
    )
    token = secrets.token_hex(16)

    async def scenario() -> str:
        async with Runtime(settings, "local", dev_token=token) as runtime:
            services = runtime.local_services
            services.ensure_ready()
            # 局间换阵配的是 60 秒，用例不必真等
            services.tournament.authority._intermission_ms = services.match_store.tournament_intermission_ms = 5_000

            async def login(account: str) -> GateRobotClient:
                client = GateRobotClient(runtime.protocol)
                endpoint, ticket = runtime.gate.info.endpoint, runtime.gate.issue_ticket()
                await client.connect_tcp(endpoint.ip, endpoint.port)
                await client.verify_ticket(ticket.payload, ticket.signature)
                await client.login_and_enter(account, token, role_name=account[-12:])
                return client

            return await TOURNAMENT_SMOKES[name](login)

    detail = asyncio.run(scenario())
    assert "season=" in detail
