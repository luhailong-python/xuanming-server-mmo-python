"""客户端口的连接准入：限速、未验签池、按来源限速、监听口与网关的接线。"""

import asyncio
import logging
import struct
from types import SimpleNamespace

import pytest
from connection_kit import refused, until

from xuanming.nodes.gate import GateNode, Session, issue_gate_ticket
from xuanming.protocol import Protocol
from xuanming.transport import Packet, accept_admission, encode_packet, read_packet, read_packet_before, write_packet
from xuanming.transport.accept_admission import (
    AdmissionLimits, ClientAdmission, RateGate, RateLimit, SourceGates, admitted_websocket, source_prefix,
)
from xuanming.transport.client_metrics import client_connections

SECOND = 1_000_000_000
PLENTY = RateLimit(1000, 1000)
SECRET = b"accept-admission-gate-secret-32-bytes"


class Transport:
    def __init__(self, peer: str = "10.0.0.1") -> None:
        self.peer, self.aborted = peer, False

    def get_extra_info(self, name: str):
        return (self.peer, 50000) if name == "peername" else None

    def is_closing(self) -> bool:
        return self.aborted

    def abort(self) -> None:
        self.aborted = True


class Clock:
    def __init__(self) -> None:
        self.now = 1000 * SECOND

    def __call__(self) -> int:
        return self.now


def admission_with(clock=None, *, roll=lambda below: below - 1, **limits) -> ClientAdmission:
    """``roll`` 缺省掷出最大值：承压时按概率拒绝的那一档总是放行。"""
    values = {"max_connections": 100, "accept": PLENTY, "preauth_budget": 50, "early_drop_start": 50} | limits
    return ClientAdmission("gate", AdmissionLimits(**values), clock=clock or Clock(), random_below=roll)


def let_pass(admission, clock, seconds: int) -> None:
    """时间一秒一秒地走，事件循环没有卡过。"""
    for _ in range(seconds):
        clock.now += SECOND
        admission._tick()


def rejected(reason: str) -> float:
    return client_connections("gate").rejected.value(reason=reason)


def in_loop(check):
    """准入要在事件循环里打节拍。"""
    async def run():
        check()

    return lambda: asyncio.run(run())


def test_the_rate_gate_allows_the_burst_then_one_per_interval():
    gate, now = RateGate(RateLimit(10, 3)), 1000 * SECOND
    assert [gate.take(now) for _ in range(5)] == [True, True, True, False, False]
    # 被拒的两次没有把下一个名额往后推。
    assert [gate.take(now + SECOND // 10) for _ in range(2)] == [True, False]
    assert [gate.take(now + 60 * SECOND) for _ in range(4)] == [True, True, True, False]  # 歇再久也只攒到桶深


@pytest.mark.parametrize("connections, rate, budget", [(1000, 100, 1000), (20_000, 200, 2000)])
def test_the_defaults_follow_the_connection_cap(connections, rate, budget):
    assert AdmissionLimits.from_env("gate", connections, {}) == AdmissionLimits(
        connections, RateLimit(rate, connections), budget, budget // 2)


def test_overrides_belong_to_one_node_and_do_not_spill_over():
    limits = AdmissionLimits.from_env("battle", 4096, {
        "BATTLE_ACCEPT_RATE_PER_SECOND": "5000", "BATTLE_SOURCE_RATE_PER_SECOND": "7", "BATTLE_ACCEPT_BURST": "",
        "GATE_PREAUTH_BUDGET": "1",
    })
    # 调高建连速率不顺带放大未验签预算；桶深至少装得下一秒的量。
    assert limits == AdmissionLimits(4096, RateLimit(5000, 5000), 1000, 500, source=RateLimit(7, 70))


@pytest.mark.parametrize("environ", [
    {"GATE_ACCEPT_RATE_PER_SECOND": "0"},
    {"GATE_ACCEPT_BURST": "010"},
    {"GATE_PREAUTH_BUDGET": "1000001"},
    {"GATE_PREAUTH_BUDGET": "10", "GATE_PREAUTH_EARLY_DROP_START": "11"},
    {"GATE_PREAUTH_EVICTABLE_AGE_MS": "10000"},
    {"GATE_SOURCE_RATE_PER_SECOND": " 5"},
    {"GATE_SOURCE_BURST": "5"},
])
def test_a_mistyped_limit_keeps_the_node_from_starting(environ):
    with pytest.raises(ValueError, match="GATE_"):
        AdmissionLimits.from_env("gate", 1000, environ)


@in_loop
def test_a_refusal_for_capacity_does_not_use_up_the_rate():
    admission = admission_with(max_connections=1, accept=RateLimit(1, 2))
    first = admission.open(Transport())
    over = Transport()
    assert admission.open(over) is None and over.aborted and rejected("capacity") == 1
    admission.closed(first)
    second = admission.open(Transport())
    assert second is not None
    admission.closed(second)
    admission.closed(second)  # 网关收尾和 WebSocket 断开各销一次账
    assert admission.current == 0
    assert admission.open(Transport()) is None and rejected("accept_rate") == 1


@in_loop
def test_the_unauthenticated_pool_refuses_gradually_then_completely():
    rolls = []

    def roll(below: int) -> int:
        rolls.append(below)
        return len(rolls) % 2  # 先 1 后 0

    admission = admission_with(roll=roll, preauth_budget=4, early_drop_start=2)
    assert all(admission.open(Transport()) for _ in range(3)) and not rolls  # 刚到起点，拒绝率是 0
    assert admission.open(Transport()) and rolls == [2]  # 3 条在等，一半的概率拒，这次放行
    assert admission.open(Transport()) is None and rejected("preauth_budget") == 1 and rolls == [2]
    admission.closed(1)
    assert admission.open(Transport()) is None and rejected("preauth_early_drop") == 1 and rolls == [2, 2]


@in_loop
def test_the_oldest_waiting_connection_makes_room_once_it_is_old_enough():
    clock = Clock()
    admission = admission_with(clock, preauth_budget=2, early_drop_start=2)
    oldest, closing, newer = Transport(), Transport(), Transport()
    keys = [admission.open(closing), admission.open(oldest)]
    let_pass(admission, clock, 2)
    assert admission.open(Transport()) is None and rejected("preauth_budget") == 1  # 才等了两秒，不能让它让位
    let_pass(admission, clock, 1)
    closing.abort()  # 已经在关的腾不出位置，跳过它
    assert admission.open(newer) == 3
    assert oldest.aborted and not newer.aborted and [admission.is_waiting(key) for key in keys] == [True, False]
    assert client_connections("gate").evicted.value() == 1 and admission.current == 2


@in_loop
def test_nothing_is_evicted_right_after_this_process_stalled():
    clock = Clock()
    admission = admission_with(clock, preauth_budget=1, early_drop_start=1)
    waiting = Transport()
    admission.open(waiting)
    clock.now += 5 * SECOND  # 五秒没有打节拍：它的握手包可能还在接收缓冲里
    assert admission.open(Transport()) is None and not waiting.aborted
    admission._tick()
    assert admission.open(Transport()) is None and not waiting.aborted  # 迟到的那一拍也不算数
    let_pass(admission, clock, 1)
    assert admission.open(Transport()) and waiting.aborted


@in_loop
def test_eviction_waits_until_the_newcomer_passes_every_other_gate():
    clock = Clock()
    for limits, reason in (({"max_connections": 1}, "capacity"), ({"accept": RateLimit(1, 1)}, "accept_rate")):
        admission = admission_with(clock, preauth_budget=1, early_drop_start=1, **limits)
        waiting = Transport()
        admission.open(waiting)
        let_pass(admission, clock, 3)
        admission._accept.take(clock.now)  # 速率名额正好被用掉
        assert admission.open(Transport()) is None and rejected(reason) == 1 and not waiting.aborted


@in_loop
def test_sources_are_limited_only_under_pressure_and_only_on_the_public_internet():
    admission = admission_with(early_drop_start=2, source=RateLimit(1, 1))
    assert admission.open(Transport("8.8.8.1")) and admission.open(Transport("8.8.8.2"))  # 平时同一个网段来多少都行
    assert admission.open(Transport("8.8.8.3"))  # 承压了，从这一条开始记账
    assert admission.open(Transport("8.8.8.4")) is None and rejected("source_rate") == 1
    assert admission.open(Transport("8.8.9.4"))
    assert all(admission.open(Transport("10.0.0.9")) for _ in range(3))  # 代理后面是很多人


def test_source_prefixes_and_a_full_table():
    assert source_prefix(Transport("8.8.8.1")) == source_prefix(Transport("::ffff:8.8.8.200")) != source_prefix(Transport("8.8.9.1"))
    assert source_prefix(Transport("2001:db8:1:2::1")) == source_prefix(Transport("2001:db8:1:2:ffff::9"))
    assert source_prefix(Transport("192.168.1.1")) is None and source_prefix(Transport("fe80::1")) is None

    gates, now = SourceGates(RateLimit(1, 1), max_tracked=2), 1000 * SECOND
    assert gates.take((4, 1), now) and gates.take((4, 2), now)
    assert not gates.take((4, 3), now) and gates.allows((4, 3), now)  # 记不下的放行，由调用方计数
    assert gates.take((4, 3), now + 2 * SECOND) and len(gates) == 1  # 回满的桶清掉，腾出位置


@in_loop
def test_authenticated_connections_leave_the_pool_but_still_count():
    admission = admission_with(max_connections=2)
    session, probe = admission.open(Transport()), admission.open(Transport())
    admission.authenticated(session)
    admission.authenticated(probe, handshake=False)  # 探测不是票据握手，不进握手耗时
    assert (admission.current, admission.unauthenticated) == (2, 0)
    assert client_connections("gate").handshake.value() == 1
    assert admission.open(Transport()) is None and rejected("capacity") == 1


@in_loop
def test_stopping_refuses_newcomers_and_drops_the_ones_still_waiting():
    admission = admission_with()
    session, waiting = Transport(), Transport()
    admission.authenticated(admission.open(session))
    admission.open(waiting)
    admission.stop()
    assert waiting.aborted and not session.aborted
    assert admission.open(Transport()) is None and rejected("shutting_down") == 1


def test_a_websocket_that_never_upgrades_takes_a_slot_too():
    from websockets.asyncio.client import connect
    from websockets.asyncio.server import serve

    async def exercise():
        admission = ClientAdmission("gate", AdmissionLimits(1, PLENTY, 10, 10))
        keys = []

        async def handler(websocket):
            keys.append(admission.open_websocket(websocket))
            await websocket.send(b"in")

        async with serve(handler, "127.0.0.1", 0, create_connection=admitted_websocket(admission)) as server:
            port = server.sockets[0].getsockname()[1]
            _, idle = await asyncio.open_connection("127.0.0.1", port)
            await until(lambda: admission.current == 1)
            assert await refused(*await asyncio.open_connection("127.0.0.1", port)) and rejected("capacity") == 1
            idle.close()
            await idle.wait_closed()
            await until(lambda: admission.current == 0)
            async with connect(f"ws://127.0.0.1:{port}") as websocket:
                assert await websocket.recv() == b"in"
            await until(lambda: admission.current == 0)
        assert keys == [2] and client_connections("gate").accepted.value() == 2  # 接进来时判过，处理时不再判一次

    asyncio.run(exercise())


def test_failed_upgrades_are_sampled_in_the_log():
    sampled = accept_admission._SampledHandshakeFailures()
    failed, other = (logging.LogRecord("websockets.server", logging.ERROR, "", 0, text, (), None)
                     for text in ("opening handshake failed", "connection handler failed"))
    assert [sampled.filter(failed) for _ in range(1025)] == [True, *[False] * 1023, True]
    assert sampled.filter(other)


def gate_node(protocol, **options) -> GateNode:
    async def forward(*_args, **_kwargs):
        return None

    info = SimpleNamespace(node_id=3, zone_id=1, node_uuid="gate-3", release_track="stable")
    return GateNode(protocol, info, SECRET, forward, **options)


def test_two_connections_showing_the_same_ticket_at_once_get_one_session(monkeypatch):
    async def exercise():
        protocol = Protocol()
        gate = gate_node(protocol)

        async def slow_write(writer, packet):
            await asyncio.sleep(0.05)
            await write_packet(writer, packet)

        monkeypatch.setattr("xuanming.nodes.gate.write_packet", slow_write)
        ticket = Packet.from_message(issue_gate_ticket(protocol, 3, 1, SECRET))
        async with await asyncio.start_server(gate.handle_client, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            streams = [await asyncio.open_connection("127.0.0.1", port) for _ in range(2)]
            for _, writer in streams:
                await write_packet(writer, ticket)
            replies = [await read_packet(reader) for reader, _ in streams]
            results = [protocol.parse(reply.type_name, reply.payload) for reply in replies]
            assert sorted(result.success for result in results) == [False, True]
            assert len(gate.sessions) == 1 and gate.admission.unauthenticated <= 1
            for _, writer in streams:
                writer.close()
                await writer.wait_closed()
            await until(lambda: gate.admission.current == 0)
        await gate.close()

    asyncio.run(exercise())


def test_an_oversized_first_frame_is_refused_by_its_header_alone():
    async def exercise():
        protocol = Protocol()
        gate = gate_node(protocol)
        async with await asyncio.start_server(gate.handle_client, "127.0.0.1", 0) as server:
            reader, writer = await asyncio.open_connection("127.0.0.1", server.sockets[0].getsockname()[1])
            writer.write(struct.pack("!I", 4097))  # 正文一个字节都没发
            async with asyncio.timeout(3):
                assert await refused(reader, writer)
        assert gate.admission_counters["preauth_oversize"] == 1
        await gate.close()

    asyncio.run(exercise())


def test_a_connection_evicted_with_its_ticket_still_buffered_gets_no_session():
    async def exercise():
        protocol = Protocol()
        gate = gate_node(protocol)
        key = gate.admission.open(Transport())
        reader = asyncio.StreamReader()
        reader.feed_data(encode_packet(Packet.from_message(issue_gate_ticket(protocol, 3, 1, SECRET))))
        gate.admission._evict(key)
        assert not await gate._verify(reader, Session(0, 1, None), key) and not gate.sessions
        await gate.close()

    asyncio.run(exercise())


def test_data_that_came_in_while_the_loop_was_stuck_is_still_read():
    async def exercise():
        loop, reader = asyncio.get_running_loop(), asyncio.StreamReader()
        packet = Packet.from_message(Protocol().message("ClientHeartbeatRequest", seq=1))
        loop.call_later(0.05, reader.feed_data, encode_packet(packet))
        assert await read_packet_before(reader, loop.time() - 5) == packet  # 期限五秒前就过了：是本端卡住，不是它没发
        with pytest.raises(TimeoutError):
            await read_packet_before(reader, loop.time() + 0.01)

    asyncio.run(exercise())
