"""场景服没了之后的会话收尾；验票时记下的来源环境；GM 客户端消息清单。"""

import asyncio
import hashlib
from types import SimpleNamespace

import pytest
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve

from xuanming.cluster import SCENE, LocalDirectory
from xuanming.node_link import GateLinks
from xuanming.nodes.gate import GateNode, Session
from xuanming.nodes.gate_origin import device_digest, public_address, source_address
from xuanming.nodes.gate_scene_loss import GateSceneLoss
from xuanming.protocol import Protocol
from xuanming.transport import Packet, decode_packet, encode_packet, read_packet, write_packet


def _gate(protocol):
    async def forward(*_args):
        pass

    return GateNode(protocol, protocol.message("NodeInfo", node_id=7, zone_id=1, node_uuid="gate"), b"x" * 32, forward)


class _Writer:
    def __init__(self):
        self.frames, self.closed = [], False

    def write(self, frame):
        self.frames.append(frame)

    def is_closing(self):
        return self.closed

    def close(self):
        self.closed = True


def _session(gate, number, **fields):
    session = Session(gate.info.node_id << 17 | number, number, _Writer(), verified=True,
                      **{"player_id": number, "scene_id": 10, "scene_node_id": 6, "scene_instance_id": "scene"} | fields)
    gate.sessions[session.session_id] = session
    return session


def test_sessions_left_on_a_vanished_scene_are_closed_after_the_reroute_grace():
    async def exercise():
        p = Protocol()
        gate, directory, clock = _gate(p), LocalDirectory(), SimpleNamespace(now=100.)
        links = GateLinks(p, gate.info, directory, None)
        loss = GateSceneLoss(gate, links.registered, clock=lambda: clock.now)

        def register(uuid):
            directory.publish(p.message("NodeInfo", node_type=SCENE, zone_id=1, node_id=6, node_uuid=uuid))

        register("scene")
        stranded, rerouted = _session(gate, 1), _session(gate, 2)
        safe = [
            _session(gate, 3, scene_id=0, scene_node_id=0),  # 选角界面
            _session(gate, 4, pending_route=object()),  # 新路由在路上
            _session(gate, 5, redirected=True),  # 已让客户端换 gate
            _session(gate, 6, entry_failed=True),  # 正在踢线
        ]
        await loss.check()
        clock.now += 60
        await loss.check()
        assert not stranded.writer.closed

        directory.nodes.clear()
        await loss.check()  # 刚从注册中心消失：等改派路由
        clock.now += 2.9
        rerouted.scene_node_id, rerouted.scene_instance_id = 8, "scene-8"
        directory.publish(p.message("NodeInfo", node_type=SCENE, zone_id=1, node_id=8, node_uuid="scene-8"))
        await loss.check()
        assert not stranded.writer.closed
        clock.now += .1
        await loss.check()
        assert stranded.writer.closed and not rerouted.writer.closed and not any(item.writer.closed for item in safe)
        frame = decode_packet(stranded.writer.frames[0])
        content = p.parse(frame.type_name, frame.payload)
        assert content.message_id == p.message_ids["SceneClientPlayerCommonSendTipToClient"]  # 不发踢线，客户端才会自动重连
        assert p.parse("TipInfoMessage", content.serialized_message).id == 1003
        assert gate.scene_entry_counters["scene_lost_closed"] == 1

        register("scene-restarted")  # 同一个节点号换了进程：原来那个也算没了
        await loss.check()
        old_instance = _session(gate, 7)
        await loss.check()
        clock.now += 3
        await loss.check()
        assert old_instance.writer.closed

        async def unavailable(*_scene):
            raise ConnectionError("etcd down")

        unknown = _session(gate, 8)
        loss.registered = unavailable
        for _ in range(3):
            clock.now += 10
            await loss.check()
        assert not unknown.writer.closed  # 注册中心查不了，不能当成场景服没了

    asyncio.run(exercise())


@pytest.mark.parametrize(("text", "expected"), [
    ("203.0.113.9", "203.0.113.9"), ("::ffff:203.0.113.9", "203.0.113.9"),
    ("2001:db8:1:2:3:4:5:6", "2001:db8:1:2::"),
    *((private, "") for private in (
        "0.1.2.3", "10.0.0.1", "127.0.0.1", "100.64.0.1", "100.127.255.255", "169.254.1.1", "172.16.0.1", "172.31.255.255",
        "192.168.1.1", "::ffff:10.0.0.1", "::1", "fc00::1", "fdff::1", "fe80::1", "", "not-an-address", "203.0.113.9:80",
    )),
    ("100.128.0.1", "100.128.0.1"), ("172.32.0.1", "172.32.0.1"), ("192.169.0.1", "192.169.0.1"),
])
def test_only_public_addresses_identify_a_players_network(text, expected):
    assert public_address(text) == expected


def test_origin_is_recorded_at_verification_and_only_trusts_the_proxys_hop():
    async def exercise():
        p = Protocol()
        gate = _gate(p)
        direct = SimpleNamespace(get_extra_info=lambda _name: ("203.0.113.9", 5000))
        assert source_address(direct) == "203.0.113.9"

        async def verify(send, receive):
            ticket = gate.issue_ticket()
            ticket.device_id = "phone-1"
            await send(encode_packet(Packet.from_message(ticket)))
            assert p.parse("ClientTokenVerifyResponse", (await receive()).payload).success
            session = next(iter(gate.sessions.values()))
            details = gate.details(session, 1)
            assert details.client_device_digest == device_digest("phone-1") == hashlib.sha256(b"phone-1").hexdigest()[:32]
            return details.client_ip, session

        async with serve(gate.handle_websocket, "127.0.0.1", 0) as server:
            url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            headers = [("X-Forwarded-For", "198.51.100.1"), ("X-Forwarded-For", "192.0.2.7, 203.0.113.20")]
            async with connect(url, additional_headers=headers) as websocket:

                async def receive():
                    return decode_packet(await websocket.recv())

                address, session = await verify(websocket.send, receive)
                assert address == "203.0.113.20"  # 前面几段是客户端自己带来的，只认紧挨着的代理写下的最后一段
                public_peer = SimpleNamespace(websocket=SimpleNamespace(
                    remote_address=("203.0.113.9", 1), request=session.writer.websocket.request))
                assert source_address(public_peer) == "203.0.113.9"  # 不经代理直连时，头是他自己写的，不看
        async with asyncio.timeout(5):
            while gate.sessions:
                await asyncio.sleep(.01)

        async with await asyncio.start_server(gate.handle_client, "127.0.0.1", 0) as server:
            reader, writer = await asyncio.open_connection(*server.sockets[0].getsockname()[:2])

            async def send(frame):
                writer.write(frame)

            assert (await verify(send, lambda: read_packet(reader)))[0] == ""  # 回环地址看不出是谁
            writer.close()
        await gate.close()

    asyncio.run(exercise())


def test_every_gm_rpc_reachable_by_clients_is_blocked_by_default(monkeypatch):
    p = Protocol()
    reachable = {route.message_id for route in p.routes.values() if route.client_protocol and route.method.startswith("Gm")}
    for mode, blocked in ((None, True), ("prod", True), ("deev", True), ("dev", False)):
        monkeypatch.delenv("GATE_RUN_MODE", raising=False)
        if mode:
            monkeypatch.setenv("GATE_RUN_MODE", mode)
        gate = _gate(p)
        assert gate._gm_client_ids == reachable and gate._gm_enabled is not blocked
    assert {37, 49, 94, 95, 175, 187, 247, 432, 605} == reachable
