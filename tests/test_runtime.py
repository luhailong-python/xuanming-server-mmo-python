import asyncio
import json
from dataclasses import replace

import grpc
import pytest

from xuanming.cluster import BATTLE, GATE, SCENE, EtcdDirectory, command_route
from xuanming.grpc_runtime import GrpcClient
from xuanming.protocol import Protocol, RouteNode, RpcKind
from xuanming.runtime import Runtime, grpc_address
from xuanming.settings import NodeSettings, Settings
from xuanming.smoke import smoke
from xuanming.transport import Packet, decode_packet, encode_packet


def test_protocol_keeps_client_and_cluster_route_boundaries():
    protocol = Protocol()
    assert len(protocol.routes) >= 350
    assert protocol.routes[48].path == "/loginpb.ClientPlayerLogin/Login"
    assert protocol.routes[134].node_type == RouteNode.SCENE
    assert protocol.routes[134].kind == RpcKind.ONE_WAY
    assert protocol.routes[140].node_type == RouteNode.BATTLE
    assert protocol.routes[375].kind == RpcKind.SERVER_ONLY
    assert protocol.event_ids["ContractsKafkaBindSessionEvent"] == 32
    assert command_route("gate", 257) == ("gate-cmd_g1", 1)


def test_end_to_end():
    assert len(asyncio.run(smoke())) == 2


def test_gate_websocket_carries_the_existing_ticket_frame(tmp_path):
    async def exercise():
        from websockets.asyncio.client import connect

        settings = Settings()
        settings = replace(
            settings, database=tmp_path / "players.sqlite3",
            gate=replace(settings.gate, port=0, websocket_port=0),
            scene=replace(settings.scene, port=0, grpc_port=0),
            battle=replace(settings.battle, port=0, grpc_port=0),
        )
        async with Runtime(settings, "local", dev_token="websocket-test") as runtime:
            assert runtime.scene.tables is runtime.battle.tables.tables
            lock1 = runtime.scene._lock(1)
            assert runtime.scene._lock(1) is lock1 and runtime.scene._lock(65) is not lock1
            port = runtime._websocket_servers[0].sockets[0].getsockname()[1]
            async with connect(f"ws://127.0.0.1:{port}", compression=None) as websocket:
                await websocket.send(encode_packet(Packet.from_message(runtime.gate.issue_ticket())))
                packet = decode_packet(await websocket.recv())
                response = runtime.protocol.parse(packet.type_name, packet.payload)
                assert packet.type_name == "ClientTokenVerifyResponse" and response.success

    asyncio.run(exercise())


def test_local_battle_does_not_ack_an_empty_personal_outcome(tmp_path):
    async def exercise():
        settings = Settings()
        settings = replace(
            settings, database=tmp_path / "players.sqlite3",
            gate=replace(settings.gate, port=0),
            scene=replace(settings.scene, port=0, grpc_port=0),
            battle=replace(settings.battle, port=0, grpc_port=0),
        )
        async with Runtime(settings, "local", dev_token="empty-outcome-test") as runtime:
            request = runtime.protocol.message("match.CommitBattleOutcomeRequest", battle_id=91)
            enqueued, decisions = [], []

            async def enqueue(_settlements):
                enqueued.append(True)

            runtime.battle.outcome_request = lambda _battle_id: request
            runtime.battle.decide_outcome = lambda *_args, **_kwargs: decisions.append(True)
            runtime.local_inbox.enqueue = enqueue
            await runtime._local_commit(91)
            assert not enqueued and not decisions

    asyncio.run(exercise())


def test_battle_grpc_keeps_native_placement_guards(tmp_path):
    async def exercise():
        settings = Settings()
        settings = replace(
            settings, database=tmp_path / "players.sqlite3",
            gate=replace(settings.gate, port=0), scene=replace(settings.scene, port=0, grpc_port=0),
            battle=replace(settings.battle, port=0, grpc_port=0),
        )
        async with Runtime(settings, "local", dev_token="placement-test") as runtime:
            protocol, battle, info = runtime.protocol, runtime.battle, runtime.battle_info
            client = GrpcClient(grpc_address(info.grpc_endpoint.ip, info.grpc_endpoint.port))
            try:
                battle.admitting = False
                request = protocol.message("CreateBattleRequest", battle_id=10).SerializeToString()
                with pytest.raises(grpc.aio.AioRpcError) as refused:
                    await client.call("/BattleNode/CreateBattle", request)
                assert refused.value.code() == grpc.StatusCode.UNAVAILABLE
                assert refused.value.details() == "battle_not_allocatable"
                assert not battle.rooms and not battle.receipts

                battle.admitting = True
                invalid = await client.call("/BattleNode/CreateBattle", request)
                assert protocol.parse("CreateBattleResponse", invalid).error_message.id == 1005

                destroy = protocol.message("DestroyBattleRequest", battle_id=10, placement_operation_id="p1",
                                           target_instance_id=battle.instance_id)
                await client.call("/BattleNode/DestroyBattle", destroy.SerializeToString())
                await client.call("/BattleNode/DestroyBattle", destroy.SerializeToString())
                destroy.placement_operation_id = "p2"
                with pytest.raises(grpc.aio.AioRpcError) as mismatch:
                    await client.call("/BattleNode/DestroyBattle", destroy.SerializeToString())
                assert mismatch.value.code() == grpc.StatusCode.FAILED_PRECONDITION
                assert mismatch.value.details() == "placement_operation_mismatch"
                assert battle.receipts[10].operation_id == "p1"
            finally:
                await client.close()

    asyncio.run(exercise())


def test_cluster_node_knows_its_id_before_subscribing_and_registers_its_own_pod(monkeypatch):
    started = []

    class Directory:
        def __init__(self, *_args) -> None:
            pass

        async def claim_node_id(self, info) -> None:
            info.node_id = 7

        async def close(self) -> None:
            pass

    class Kafka:
        def __init__(self, *_args, **_options) -> None:
            pass

        async def start(self, role, node_id) -> None:
            started.append((role, node_id))

        async def close(self) -> None:
            pass

    monkeypatch.setattr("xuanming.runtime.EtcdDirectory", Directory)
    monkeypatch.setattr("xuanming.runtime.KafkaCommands", Kafka)
    monkeypatch.setenv("POD_IP", "10.0.0.7")
    monkeypatch.setenv("GATE_CLIENT_RPC_ROUTER", "0")

    async def exercise(role, kind, **options):
        settings = Settings(etcd="etcd:2379", kafka="kafka:9092", match="match:1", player_store="p:1", data_service="d:1",
                            scene_manager="s:1", redis="redis://r", player_inbox="i:1",
                            **{role: NodeSettings(0, advertise_host="shared-name", **options)})
        runtime = Runtime(settings, role)
        infos = []

        async def listen() -> None:
            infos.append(runtime._info(role, kind))
            await runtime._listen_tcp(role, infos[0], lambda *_: None)

        monkeypatch.setattr(runtime, f"_{role}", listen)
        async with runtime:
            return infos[0]

    async def run_all():
        # 命令分区按节点号定：占到 7 号之后才订阅，订的就是 7 号的分区。
        gate = await exercise("gate", GATE, client_host="gate.example", client_port=443)
        assert started == [("gate", 7)] and gate.node_id == 7
        assert gate.endpoint.ip == "10.0.0.7"
        # 副本之间连的是各自的 Pod；给客户端的地址不跟着变，没单独配时还是原来那个名字。
        assert (gate.client_endpoint.ip, gate.client_endpoint.port) == ("gate.example", 443)
        battle = await exercise("battle", BATTLE)
        assert (battle.client_endpoint.ip, battle.client_endpoint.port) == ("shared-name", battle.endpoint.port)
        scene = await exercise("scene", SCENE)
        assert scene.endpoint.ip == "10.0.0.7" and not scene.HasField("client_endpoint")
        assert started[1:] == [(None, 7), ("scene", 7)]

    asyncio.run(run_all())


def test_node_ids_left_out_of_a_cluster_config_are_claimed_later(tmp_path):
    cluster, local = tmp_path / "cluster.toml", tmp_path / "local.toml"
    cluster.write_text('etcd = "e:1"\n[gate]\nport = 1\n[scene]\nnode_id = 9\n', encoding="utf-8")
    local.write_text("[gate]\nport = 1\n", encoding="utf-8")
    settings = Settings.load(cluster)
    assert (settings.gate.node_id, settings.scene.node_id) == (0, 9)
    assert Settings.load(local).gate.node_id == Settings().gate.node_id == 1


def test_etcd_registration_uses_protobuf_json_names_for_go_discovery():
    protocol = Protocol()
    info = protocol.message(
        "NodeInfo", node_id=17, node_type=4, zone_id=2, node_uuid="gate-instance",
        grpc_endpoint={"ip": "127.0.0.1", "port": 5500}, release_track="canary",
    )

    assert json.loads(EtcdDirectory._serialized(info)) == {
        "nodeId": 17, "nodeType": 4, "zoneId": 2, "nodeUuid": "gate-instance",
        "grpcEndpoint": {"ip": "127.0.0.1", "port": 5500}, "releaseTrack": "canary",
    }
