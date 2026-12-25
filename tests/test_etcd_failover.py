"""etcd 成员卡住时换一条连接或换一个端点接着用；没写死的节点号自动占；租约丢了换一份新的挂回登记，节点号归了别人才退出；
停机先撤登记，再停 gRPC。"""

import asyncio
import itertools
import re
from pathlib import Path

import grpc
import pytest

from xuanming import cluster
from xuanming.cluster import EtcdDirectory
from xuanming.grpc_runtime import EtcdClient
from xuanming.kill_switch import EtcdKillSwitch, KillSwitch
from xuanming.protocol import Protocol


@pytest.fixture(autouse=True)
def no_settling(monkeypatch):
    monkeypatch.setattr(cluster, "_SETTLE_SEC", 0)


class _Etcd(grpc.GenericRpcHandler):
    """第一条连接落在卡住的成员上：收下请求、永远不答；换一条连接就正常。"""

    def __init__(self, protocol) -> None:
        self.protocol, self.peers, self.ttls = protocol, [], []

    def _stuck(self, context) -> bool:
        if context.peer() not in self.peers:
            self.peers.append(context.peer())
        return context.peer() == self.peers[0]

    def service(self, details):
        async def range_(_request, context):
            if self._stuck(context):
                await asyncio.sleep(60)
            return self.protocol.message("etcdserverpb.RangeResponse").SerializeToString()

        async def keepalive(requests, context):
            async for raw in requests:
                if self._stuck(context):
                    await asyncio.sleep(60)
                lease = self.protocol.parse("etcdserverpb.LeaseKeepAliveRequest", raw).ID
                yield self.protocol.message("etcdserverpb.LeaseKeepAliveResponse", ID=lease,
                                            TTL=self.ttls.pop(0)).SerializeToString()

        return (grpc.stream_stream_rpc_method_handler(keepalive) if details.method.endswith("LeaseKeepAlive")
                else grpc.unary_unary_rpc_method_handler(range_))


async def _serve(etcd):
    server = grpc.aio.server()
    server.add_generic_rpc_handlers((etcd,))
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    return server, f"127.0.0.1:{port}"


def test_a_stuck_member_is_left_for_a_new_connection():
    async def exercise():
        protocol = Protocol()
        etcd = _Etcd(protocol)
        server, endpoint = await _serve(etcd)
        client = EtcdClient(endpoint, timeout=.5)
        request = protocol.message("etcdserverpb.RangeRequest").SerializeToString()
        try:
            # 同一条连接上的两个请求一起超时，只换一次。
            failures = await asyncio.gather(*(client.call("/etcdserverpb.KV/Range", request) for _ in range(2)),
                                            return_exceptions=True)
            assert [error.code() for error in failures] == [grpc.StatusCode.DEADLINE_EXCEEDED] * 2
            for _ in range(3):
                await client.call("/etcdserverpb.KV/Range", request)
            assert len(etcd.peers) == 2
        finally:
            await client.close()
            await server.stop(None)

    asyncio.run(exercise())


class _Registry(grpc.GenericRpcHandler):
    """只认这几条语义的 etcd：租约、带租约的键、版本 / 值 / 租约比较与嵌套事务。"""

    def __init__(self, protocol) -> None:
        self.protocol, self.keys, self.leases, self.renewals, self.down = protocol, {}, set(), 0, False
        self.lease_ids = itertools.count(100)

    def expire(self) -> None:
        self.leases.clear()
        self.keys.clear()

    def _txn(self, request):
        def holds(compare):
            value, lease = self.keys.get(compare.key, (None, 0))
            if compare.target == 3:
                return value is not None and value == compare.value
            return lease == compare.lease if compare.target == 4 else value is None
        succeeded = all(map(holds, request.compare))
        responses = []
        for op in request.success if succeeded else request.failure:
            if op.HasField("request_txn"):
                responses.append({"response_txn": self._txn(op.request_txn)})
            elif op.HasField("request_delete_range"):
                self.keys.pop(op.request_delete_range.key, None)
                responses.append({"response_delete_range": {}})
            else:
                self.keys[op.request_put.key] = op.request_put.value, op.request_put.lease
                responses.append({"response_put": {}})
        return self.protocol.message("etcdserverpb.TxnResponse", succeeded=succeeded, responses=responses)

    def service(self, details):
        async def unary(raw, context):
            if self.down:
                await context.abort(grpc.StatusCode.UNAVAILABLE, "down")
            if details.method.endswith("/LeaseGrant"):
                lease = next(self.lease_ids)
                self.leases.add(lease)
                reply = self.protocol.message("etcdserverpb.LeaseGrantResponse", ID=lease, TTL=3)
            elif details.method.endswith("/LeaseRevoke"):
                revoked = self.protocol.parse("etcdserverpb.LeaseRevokeRequest", raw).ID
                self.leases.discard(revoked)
                self.keys = {key: entry for key, entry in self.keys.items() if entry[1] != revoked}
                reply = self.protocol.message("etcdserverpb.LeaseRevokeResponse")
            elif details.method.endswith("/Range"):
                request = self.protocol.parse("etcdserverpb.RangeRequest", raw)
                reply = self.protocol.message("etcdserverpb.RangeResponse", kvs=[
                    {"key": key, "value": value} for key, (value, _) in sorted(self.keys.items())
                    if request.key <= key < request.range_end])
            else:
                reply = self._txn(self.protocol.parse("etcdserverpb.TxnRequest", raw))
            return reply.SerializeToString()

        async def keepalive(requests, context):
            async for raw in requests:
                if self.down:
                    await context.abort(grpc.StatusCode.UNAVAILABLE, "down")
                self.renewals += 1
                lease = self.protocol.parse("etcdserverpb.LeaseKeepAliveRequest", raw).ID
                yield self.protocol.message("etcdserverpb.LeaseKeepAliveResponse", ID=lease,
                                            TTL=3 if lease in self.leases else 0).SerializeToString()

        return (grpc.stream_stream_rpc_method_handler(keepalive) if details.method.endswith("LeaseKeepAlive")
                else grpc.unary_unary_rpc_method_handler(unary))


async def _until(condition) -> None:
    async with asyncio.timeout(10):
        while not condition():
            await asyncio.sleep(.02)


def test_a_lost_lease_is_replaced_and_only_a_taken_node_id_is_fatal():
    async def exercise():
        protocol = Protocol()
        etcd = _Registry(protocol)
        server, endpoint = await _serve(etcd)
        directory = EtcdDirectory(protocol, endpoint, ttl=3)
        info = protocol.message("NodeInfo", node_type=3, node_id=7, zone_id=1, node_uuid="mine",
                                endpoint={"ip": "10.0.0.1", "port": 90})
        service, allocation = directory._service_key(info), directory._allocation_key(info)
        try:
            assert not directory.identity_confirmed()
            await directory.register(info)
            first = directory.lease
            assert directory.identity_confirmed() and len(etcd.keys) == 3
            keeper = asyncio.create_task(directory.maintain(info))
            await _until(lambda: etcd.renewals)

            # etcd 那边租约没了，键也跟着没了：换一份新租约挂回去，节点接着跑。
            etcd.expire()
            await _until(lambda: service in etcd.keys)
            assert directory.lease != first and not keeper.done()
            assert etcd.keys[allocation] == (b"mine", directory.lease) and len(etcd.keys) == 3
            assert directory.identity_confirmed()

            # etcd 够不着，超过一个有效期：身份不再确认，但不退出；键还挂在旧租约上，回来之后照样挂得回去。
            second, etcd.down = directory.lease, True
            await _until(lambda: not directory.identity_confirmed())
            await asyncio.sleep(3)
            assert not keeper.done() and directory.lease == second
            etcd.down = False
            await _until(directory.identity_confirmed)
            assert directory.lease != second and etcd.keys[service][1] == directory.lease

            # 有人把服务键删了：续租照样成功，更新登记时发现，也挂得回去。
            del etcd.keys[service]
            with pytest.raises(ConnectionError):
                await directory.update(info)
            assert not directory.identity_confirmed()
            await _until(lambda: service in etcd.keys)

            # 节点号已经归了别的进程：不抢，退出。
            etcd.expire()
            etcd.keys[allocation] = b"theirs", 1
            with pytest.raises(RuntimeError, match="接走"):
                async with asyncio.timeout(10):
                    await keeper
            assert not directory.identity_confirmed() and etcd.keys == {allocation: (b"theirs", 1)}
        finally:
            await directory.close()
            await server.stop(None)

    asyncio.run(exercise())


def test_stopping_hides_the_node_first_and_frees_its_id_last(monkeypatch):
    monkeypatch.setattr(cluster, "_SETTLE_SEC", .05)

    async def exercise():
        protocol = Protocol()
        server, endpoint = await _serve(etcd := _Registry(protocol))
        directory, peer = EtcdDirectory(protocol, endpoint), EtcdDirectory(protocol, endpoint)
        info, newcomer = (protocol.message("NodeInfo", node_type=11, zone_id=1, node_uuid=uuid) for uuid in ("old", "new"))
        clock = asyncio.get_running_loop().time
        try:
            await directory.register(info)
            assert [node.node_uuid for node in await peer.candidates(11, 1)] == ["old"]
            began = clock()
            await directory.withdraw()
            # 谁都选不到它了，也留出了让各调用方看到的时间；没做完的请求还能接着查 etcd，节点号也还占着。
            assert clock() - began >= .04
            assert await directory.candidates(11, 1) == []
            await peer.claim_node_id(newcomer)
            assert (info.node_id, newcomer.node_id) == (1, 2)
            await directory.close()
            assert directory._allocation_key(info) not in etcd.keys
        finally:
            await asyncio.gather(directory.close(), peer.close())
            await server.stop(None)

    asyncio.run(exercise())


def test_every_service_leaves_etcd_before_it_stops_serving():
    """退出栈后进先出，所以撤登记要压在停 gRPC 之后。先停 gRPC，调用方会接着挑中一个不接客的实例，请求当场失败。

    网关、场景、战斗不在此列：同 C++ 版，场景要留着登记把人存完。
    """
    root = Path(cluster.__file__).parent
    nodes = {path.parent.name: path.read_text(encoding="utf-8") for path in root.glob("*/node.py")}
    served = {name: text[text.rindex("server.stop"):] for name, text in nodes.items() if ".register(info)" in text}
    assert len(served) >= 14
    assert not [name for name, rest in served.items()
                if not re.search(r"push_async_callback\(\w*dir\w*\.(?:close|withdraw)\)", rest)]
    runtime = (root / "runtime.py").read_text(encoding="utf-8")
    assert runtime.index('_listen_grpc("login"') < runtime.index("self.directory.withdraw")


def test_lease_renewal_moves_off_a_stuck_member():
    async def exercise():
        protocol = Protocol()
        etcd = _Etcd(protocol)
        server, endpoint = await _serve(etcd)
        directory = EtcdDirectory(protocol, endpoint, ttl=6)
        directory.client.timeout, directory.lease = .5, 9
        directory._acked_at, etcd.ttls = asyncio.get_running_loop().time(), [6, 6]
        keeper = asyncio.create_task(directory.maintain(protocol.message("NodeInfo")))
        try:
            await _until(lambda: len(etcd.ttls) < 2)
            assert len(etcd.peers) == 2 and directory.lease == 9 and not keeper.done()
        finally:
            keeper.cancel()
            directory.lease = 0
            await directory.close()
            await server.stop(None)

    asyncio.run(exercise())


def test_unset_node_ids_take_the_smallest_free_one():
    async def exercise():
        protocol = Protocol()
        etcd = _Registry(protocol)
        server, endpoint = await _serve(etcd)

        def node(number, *, kind=11, node_id=0, port=90):
            return protocol.message("NodeInfo", node_type=kind, node_id=node_id, zone_id=1, node_uuid=f"uuid-{number}",
                                    endpoint={"ip": "10.0.0.1", "port": port})

        directories = [EtcdDirectory(protocol, endpoint) for _ in range(7)]
        infos = [node(n) for n in range(4)] + [node(4, node_id=3), node(5, node_id=9), node(6, kind=12)]
        try:
            # 副本同时起，各占各的号；先占到、后登记，登记时占号改挂到节点租约上，占号的租约随即撤掉。
            await asyncio.gather(*(directory.claim_node_id(info) for directory, info in zip(directories[:4], infos)))
            assert sorted(info.node_id for info in infos[:4]) == [1, 2, 3, 4]
            # 四个副本登记的是同一个服务名和端口，互不妨碍：只有 Gate / Scene / Battle 占地址。
            for directory, info in zip(directories[:4], infos):
                await directory.register(info)
                assert etcd.keys[directory._allocation_key(info)] == (info.node_uuid.encode(), directory.lease)
            assert etcd.leases == {directory.lease for directory in directories[:4]} and len(etcd.keys) == 8

            # 配置里写死的号照用，不改号；撞上已经占着的就登记不上，也不留下租约。
            with pytest.raises(RuntimeError, match="已被占用"):
                await directories[4].register(infos[4])
            await directories[5].register(infos[5])
            assert infos[4].node_id == 3 and infos[5].node_id == 9 and len(etcd.leases) == 5
            # 直接登记也会先占号；不同类型各数各的。
            await directories[6].register(infos[6])
            assert infos[6].node_id == 1

            # 走了的副本把号空出来，占到号却没登记的也一样。
            gone = next(i for i in range(4) if infos[i].node_id == 2)
            await directories[gone].close()
            late = EtcdDirectory(protocol, endpoint)
            await late.claim_node_id(successor := node(7))
            assert successor.node_id == 2
            await late.close()
            assert not any(b"/node_type/11/node_id/2" in key for key in etcd.keys)

            # Gate 的号要放进会话号的 15 位：占满就报错，不发更大的号。
            etcd.keys |= {f"GateNodeService.rpc/allocated/node_type/4/node_id/{n}".encode(): (b"x", 1)
                          for n in range(1, 1 << 15)}
            full = EtcdDirectory(protocol, endpoint)
            with pytest.raises(RuntimeError, match="没有空闲的节点号"):
                await full.claim_node_id(node(8, kind=4))
            await full.close()
        finally:
            await asyncio.gather(*(directory.close() for directory in directories))
            await server.stop(None)

    asyncio.run(exercise())


def test_every_listed_endpoint_is_tried_and_the_lease_survives_losing_one():
    async def exercise():
        protocol = Protocol()
        etcd = _Registry(protocol)
        first, first_endpoint = await _serve(etcd)
        second, second_endpoint = await _serve(etcd)
        gone, gone_endpoint = await _serve(etcd)
        await gone.stop(None)
        # 列在最前面的端点没人应答：刚起来的进程一次调用之内就要换到能用的那个，不能靠重启碰运气。
        directory = EtcdDirectory(protocol, f"{gone_endpoint}, {first_endpoint},{second_endpoint}")
        info = protocol.message("NodeInfo", node_type=3, zone_id=1, node_uuid="mine", endpoint={"ip": "10.0.0.1", "port": 90})
        try:
            await directory.register(info)
            assert info.node_id == 1 and directory.client.endpoints[0] == first_endpoint
            assert await directory._renew()

            # 正连着的端点停了：续租失败一次，下一次就续在另一个端点上，还是同一份租约。
            await first.stop(None)
            with pytest.raises((grpc.RpcError, ConnectionError)):
                await directory._renew()
            assert await directory._renew() and directory.client.endpoints[0] == second_endpoint
            assert [node.node_uuid for node in await directory.candidates(3, 1)] == ["mine"]

            # 全都不应答时把错报出来，不会没完没了地转。
            await second.stop(None)
            with pytest.raises(grpc.aio.AioRpcError):
                async with asyncio.timeout(20):
                    await directory.lookup(3, 1, 1)
        finally:
            await directory.close()
            await first.stop(None)
            await second.stop(None)

    asyncio.run(exercise())


def test_a_watch_is_reopened_on_the_next_endpoint():
    async def exercise():
        protocol, watched = Protocol(), []

        class Member(grpc.GenericRpcHandler):
            def __init__(self, name: str) -> None:
                self.name = name

            def service(self, details):
                async def range_(_request, _context):
                    return protocol.message("etcdserverpb.RangeResponse", header={"revision": 10}).SerializeToString()

                async def watch(requests, context):
                    # 没有这个头，成员失去 leader 时这条 watch 会一直安静地挂着。
                    assert ("hasleader", "true") in context.invocation_metadata()
                    request = protocol.parse("etcdserverpb.WatchRequest", await anext(requests))
                    watched.append((self.name, request.create_request.start_revision))
                    yield protocol.message("etcdserverpb.WatchResponse", created=True).SerializeToString()
                    await asyncio.sleep(60)

                return (grpc.stream_stream_rpc_method_handler(watch) if details.method.endswith("/Watch")
                        else grpc.unary_unary_rpc_method_handler(range_))

        first, first_endpoint = await _serve(Member("first"))
        second, second_endpoint = await _serve(Member("second"))
        switch = KillSwitch(protocol, protocol.message("NodeInfo", node_type=3, node_uuid="mine"))
        sync = EtcdKillSwitch(protocol, f"{first_endpoint},{second_endpoint}", switch)
        sync.start()
        try:
            await _until(lambda: watched == [("first", 11)])
            await first.stop(None)
            await _until(lambda: watched == [("first", 11), ("second", 11)])
        finally:
            await sync.close()
            await first.stop(None)
            await second.stop(None)

    asyncio.run(exercise())
