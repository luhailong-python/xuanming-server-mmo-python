"""瑞兽迎春开局的整链路用例：客户端 → scene → Match → 真实对局。单进程整服一条，各服务分开走真实 gRPC 一条。"""

from __future__ import annotations

import asyncio
import time
import uuid
from itertools import count
from types import SimpleNamespace

from test_latest_cpp_sync_systems import _make_multi_player_scene
from test_match_service import SCENE_SECRET, _match_harness
from test_monopoly import TOKEN, _enter, _settings
from xuanming.grpc_runtime import serve_grpc
from xuanming.match.model import PlayerPresence
from xuanming.match_client import MatchClient
from xuanming.nodes.battle import BattleNode
from xuanming.nodes.scene_battle import SceneBattle
from xuanming.nodes.scene_festival_beast import (
    DAY_MS,
    FESTIVAL_BEAST_PET_DEAD,
    FESTIVAL_BEAST_SERVICE_UNAVAILABLE,
    FestivalBeastActivitySpec,
    LAUNCH_ADMITTED,
    LAUNCH_LAUNCHING,
    LAUNCH_REJECTED,
)
from xuanming.nodes.scene_stats import initialize_base
from xuanming.runtime import Runtime


def test_festival_beast_challenge_reaches_a_real_battle_in_the_local_runtime(tmp_path):
    """单进程整服：客户端发起挑战 → scene 签名投给 Match → 真的开出一局，scene 备战把角色锁进这一局。"""

    async def exercise():
        async with Runtime(_settings(tmp_path), "local", dev_token=TOKEN) as runtime:
            async with _enter(runtime, account="beast") as (client, player_id):
                scene, protocol = runtime.scene, runtime.protocol
                stamp = time.time_ns() // 1_000_000
                scene.festival_beast._activities = (FestivalBeastActivitySpec(
                    enabled=True, effective_start_at_ms=stamp - DAY_MS, effective_end_at_ms=stamp + 13 * DAY_MS,
                ),)
                player = scene.locations[player_id].players[player_id]
                data = scene.rows.assemble(player.snapshot)
                if not data.pet_component.pets:
                    data.pet_component.pets.add(pet_id=9001, pet_table_id=6, level=1, health=500, mana=100)
                data.pet_component.active_pet_id = data.pet_component.pets[0].pet_id
                await scene.commit_player_data(player, data)

                calls = count(1)

                async def rpc(method, **fields):
                    message_id = protocol.message_ids[f"SceneActivityClientPlayer{method}"]
                    request = protocol.message(protocol.routes[message_id].request_type, **fields)
                    return await client.rpc(message_id, next(calls), request)

                started = await rpc(
                    "StartFestivalBeastChallenge", client_request_id=str(uuid.uuid4()),
                    activity_instance_id=202601, config_revision=1,
                )
                assert not started.error_message.id and started.launch_state == LAUNCH_LAUNCHING

                def pending():
                    return scene.rows.assemble(player.snapshot).festival_beast_component.pending_launch

                # 备战锁角色与 Match 的准入回音谁先到都行。
                async with asyncio.timeout(20):
                    while not scene.battle.current(player_id) or pending().launch_state == LAUNCH_LAUNCHING:
                        await asyncio.sleep(0.05)
                assert pending().launch_state == LAUNCH_ADMITTED
                assert scene.battle.current(player_id) == pending().battle_id

    asyncio.run(exercise())


PLAYER = 1 << 17 | 1001  # 会话号是 100 + 角色号；高位要带得出网关节点号，scene 才肯备战


def test_festival_beast_challenge_over_real_grpc(tmp_path):
    """集群形态：scene 从登记目录找到 Match、签名发起；Match 反过来经 gRPC 调 scene 备战，再在 battle 节点上开局。"""

    async def exercise():
        async with _match_harness() as h:
            protocol, clock = h["protocol"], h["clock"]
            stamp = clock.now
            endpoint = {"ip": "127.0.0.1", "port": h["match_port"]}
            match_nodes = [protocol.message(
                "NodeInfo", node_id=101, node_uuid="match-1", node_type=26, protocol_type=1, grpc_endpoint=endpoint,
            )]

            async def candidates(node_type, _zone):
                match_nodes[0].node_type = node_type
                return match_nodes

            # 备用地址指向没人听的端口：走通了就说明用的是目录里登记的地址。
            match = MatchClient(SimpleNamespace(candidates=candidates), "127.0.0.1:1", timeout=6)
            scene, _, beast, rpc = await _make_multi_player_scene(
                tmp_path,
                [{"player_id": PLAYER, "level": 30, "pets": [{"pet_id": 9001, "health": 500, "active": True}]}],
                clock_ref=[stamp],
                fb_activities=(FestivalBeastActivitySpec(
                    enabled=True, effective_start_at_ms=stamp - DAY_MS, effective_end_at_ms=stamp + 13 * DAY_MS,
                ),),
                fb_match_call=match.call,
            )
            beast._match_secret = SCENE_SECRET
            scene.festival_beast = beast
            scene.battle = SceneBattle(scene, scene.tables, now_ms=clock, match_call=match.call, terminal_secret=SCENE_SECRET)
            pet_dies = [True]

            async def set_pet_health(value):
                data = scene.rows.assemble(player.snapshot)
                data.pet_component.pets[0].health = value
                await scene.commit_player_data(player, data)

            async def prepare(request):
                if pet_dies:
                    pet_dies.clear()
                    await set_pet_health(0)
                return await scene.battle.prepare(request)

            server, port = await serve_grpc(protocol, "127.0.0.1:0", {"scene_node.SceneNodeGrpc": {
                "PrepareBattle": prepare, "CancelBattlePrepare": scene.battle.cancel,
            }})
            # 桩里的战斗节点不带配置表，认不出瑞兽副本；换成按表建怪的。
            battle = h["battle_adapter"].battle = BattleNode(
                protocol, node_id=30, instance_id="battle-inst-1", host="127.0.0.1", port=19030,
                ticket_secret=b"t" * 32, now_ms=clock, on_outcome=lambda *_: None, tables=scene.tables,
            )
            player = scene.locations[PLAYER].players[PLAYER]
            data = scene.rows.assemble(player.snapshot)
            initialize_base(protocol, scene.tables, data)
            await scene.commit_player_data(player, data)
            h["presence"].set_presence(PlayerPresence(
                player_id=PLAYER, online=True, scene_node_id=8, scene_instance_id="sync-scene",
                scene_grpc_endpoint=f"127.0.0.1:{port}", session_id=player.session_id, gate_node_id=1,
                gate_instance_id="gate", name="墨竹", level=30, class_id=1,
            ))
            try:
                async def start(request_id):
                    return await rpc(
                        PLAYER, "SceneActivityClientPlayer", "StartFestivalBeastChallenge",
                        client_request_id=request_id, activity_instance_id=202601, config_revision=1,
                    )

                def pending():
                    return scene.rows.assemble(player.snapshot).festival_beast_component.pending_launch

                # Match 准入之后、备战之前宝宝死了：这一局作罢，在途开局记成被拒，不占着名额。
                await start(str(uuid.uuid4()))
                async with asyncio.timeout(20):
                    while pending().launch_state != LAUNCH_REJECTED:
                        await asyncio.sleep(0.02)
                assert pending().reject_tip_id == FESTIVAL_BEAST_PET_DEAD and not battle.rooms
                await set_pet_health(500)

                request_id = str(uuid.uuid4())
                assert (await start(request_id)).launch_state == LAUNCH_LAUNCHING
                async with asyncio.timeout(20):
                    while pending().launch_state == LAUNCH_LAUNCHING or not battle.rooms:
                        await asyncio.sleep(0.02)
                launch = pending()
                assert launch.launch_state == LAUNCH_ADMITTED, launch
                assert scene.battle.current(PLAYER) == launch.battle_id
                assert launch.battle_id in battle.rooms
                # 同一个请求重放：给回同一局，不再开第二局。
                replay = await start(request_id)
                assert replay.replayed and replay.battle_id == launch.battle_id
                assert len(battle.rooms) == 1

                # 密钥不对：Match 拒收，记成服务繁忙，不占着在途名额。
                beast._match_secret = b"x" * 32
                scene.battle._freezes.clear()
                data = scene.rows.assemble(player.snapshot)
                data.festival_beast_component.ClearField("pending_launch")
                await scene.commit_player_data(player, data)
                await start(str(uuid.uuid4()))
                async with asyncio.timeout(20):
                    while pending().launch_state == LAUNCH_LAUNCHING:
                        await asyncio.sleep(0.02)
                assert (pending().launch_state, pending().reject_tip_id) == (
                    LAUNCH_REJECTED, FESTIVAL_BEAST_SERVICE_UNAVAILABLE,
                )
            finally:
                await match.close()
                await server.stop(0)
                await scene.close()

    asyncio.run(exercise())
