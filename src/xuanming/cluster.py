import asyncio
import hashlib
import logging
import math
import time
from collections.abc import Collection, Mapping
from typing import TypeVar

import grpc
from google.protobuf import json_format

from .data.id_segments import WORK_SHARDS
from .grpc_runtime import EtcdClient
from .metrics import Counter, Gauge
from .protocol import Protocol

logger = logging.getLogger(__name__)

GATE, SCENE, LOGIN, BATTLE, ROUTER, PLAYER_STORE, CONTENT_GUARD = 4, 3, 5, 28, 29, 31, 32
_CLAIM_TTL_SEC = 120  # 从占到节点号到登记完的上限：读表、连依赖都在这段时间里
_SETTLE_SEC = 1.0  # 撤掉登记到停止接客之间留的时间，同 Go noderegistry 的 watchSettle
KAFKA_SEND_TIMEOUT_SEC = 5.0  # 同 Go 各服务 Writer 的 WriteTimeout

_Work = TypeVar("_Work")


def kafka_producer(brokers: str, *, timeout_sec: float = KAFKA_SEND_TIMEOUT_SEC, **options):
    """会报失败的 Kafka 生产者：全副本确认，一条消息至多等两个 ``timeout_sec``，不是已确认就是抛错。生产者都从这里造。

    不开幂等。aiokafka 开了幂等，对没有 leader、副本不足、broker 不应答这类错误就一直重试、不看时限：坏一个分区，发往它的协程
    再也不返回，排在它后面的活和停机都跟着卡住。不开幂等照样保序（每个分区同时只有一批在途，重试的排在最前）；代价是应答丢了的
    那一批可能发两次，消费端本来就按至少一次写，Go 版的生产者同样不是幂等的。
    """
    from aiokafka import AIOKafkaProducer

    return AIOKafkaProducer(bootstrap_servers=brokers, acks="all",
                            request_timeout_ms=max(1000, int(timeout_sec * 1000)), **options)


def command_route(role: str, node_id: int, *, generation: int = 1, partitions: int = 256):
    if not role or min(node_id, generation, partitions) < 1:
        raise ValueError("非法命令 topic 配置")
    return f"{role}-cmd_g{generation}", node_id % partitions


def share_of(members: Collection[str], me: str, units: Mapping[str, _Work]) -> list[_Work]:
    """``units``（归属键 -> 一份活）里归 ``me`` 的那几份：最高随机权重哈希，与 Go ``shared/workshard.Owner`` 同值。

    看到同一份 ``members`` 的副本得出同一个答案；成员增减时，只有落在增减的那一个上的活换主。
    """
    ranked = sorted(members)  # 权重相同时也要选出同一个

    def owner(key: str) -> str:
        return max(ranked, key=lambda member: hashlib.sha256(f"{member}\0{key}".encode()).digest()[:8], default="")

    return [work for key, work in units.items() if owner(key) == me]


async def owned_work(
    directory, node_type: int, node_uuid: str, units: Mapping[str, _Work], *, zone: int | None = None,
) -> list[_Work]:
    """``units`` 在登记在册的 stable 副本里分，回分给本副本的那几份；自己不在册（没登记完、canary）就一份都不归。

    归属只省重复劳动：各副本看到的成员表会短暂不同，多做一遍或漏一轮都必须无害。
    给了 ``zone`` 就只在本区的副本里分：别的区可能连着别的库、关着这项活，分给它的片就没人做了。
    """
    nodes = await directory.candidates(node_type, zone)
    members = {node.node_uuid for node in nodes if node.node_uuid and node.release_track in ("", "stable")}
    return share_of(members, node_uuid, units)


async def owned_work_shards(directory, node_type: int, node_uuid: str, kind: str = "", *, zone: int | None = None) -> list[int]:
    """``kind`` 这类后台活按业务 id 分的 64 片里归本副本的片号，归属键是 ``{kind}{片号}``。口径见 ``owned_work``。"""
    units = {f"{kind}{shard}": shard for shard in range(WORK_SHARDS)}
    return await owned_work(directory, node_type, node_uuid, units, zone=zone)


DEAD_LETTERED = Counter(
    "kafka_bound_consumer_dead_lettered_total",
    "Accepted records written to the consumer group's dead-letter topic before the offset was committed past them, by consumer group "
    "and cause (unprocessable = the content can never be handled, exhausted = the retries ran out).", ("group", "cause"))
CONSUMER_RETRIES = Counter(
    "kafka_bound_consumer_retry_total",
    "Transient failures a consumer group retried without stopping, by consumer group and stage (handle|dead_letter|commit).",
    ("group", "stage"))


def dead_letter_headers(record, group: str, cause: str, attempts: int, reason: str) -> list[tuple[str, bytes]]:
    """死信带上原件的来历。头的名字和 Go kafkautil 的死信一致，重放工具按它们找原件。"""
    marks = {
        "dlq.original.topic": record.topic,
        "dlq.original.partition": record.partition,
        "dlq.original.offset": record.offset,
        "dlq.original.timestamp.ms": record.timestamp,
        "dlq.group": group,
        "dlq.cause": cause,
        "dlq.attempts": attempts,
        "dlq.reason": reason[:300],
        "dlq.dead.lettered.at.ms": time.time_ns() // 1_000_000,
    }
    return [*((name, value) for name, value in record.headers if not name.startswith("dlq.")),
            *((name, str(value).encode()) for name, value in marks.items())]


class LocalDirectory:
    def __init__(self) -> None:
        self.nodes = {}

    async def lookup(self, node_type: int, zone: int, node_id: int):
        return self.nodes.get((node_type, zone, node_id))

    async def candidates(self, node_type: int, zone: int | None):
        return [info for (kind, region, _), info in self.nodes.items()
                if kind == node_type and (zone is None or region == zone)]

    def publish(self, info) -> None:
        self.nodes[info.node_type, info.zone_id, info.node_id] = info


_LEASE_LOST = Counter(
    "noderegistry_lease_lost_total",
    "Times a node registration lost its etcd lease and started re-registering, by registry prefix.", ("prefix",))
_REGISTERED = Gauge(
    "noderegistry_registered",
    "Registrations in this process currently holding their discovery keys on a live lease, by registry prefix: normally 1 while "
    "serving, 0 between a lease loss and the next successful re-registration.", ("prefix",))
_NODE_INFO = Gauge("cpp_node_info", "Identity of this gate, scene or battle process (value is always 1).",
                   ("node_type", "zone_id", "node_id", "scene_node_type", "release_track"))
_KAFKA_FAILURES = Counter(
    "cpp_node_kafka_producer_failures_total",
    "Messages this process failed to hand to Kafka; the outcome of a delivery_failed one may be unknown.",
    {"reason": ("delivery_failed", "produce_rejected")})
COMMANDS_CONSUMED = Counter(
    "node_command_consumed_total",
    "Control-plane commands decoded from this node's command topic partition since process start, by topic base and whether the "
    "command targeted this node (own) or another node on the same partition (foreign).", ("node_type", "topic", "target"))


class EtcdDirectory:
    def __init__(self, protocol: Protocol, endpoint: str, ttl: int = 15) -> None:
        self.protocol = protocol
        self.client = EtcdClient(endpoint)
        self.types = protocol.pool.FindEnumTypeByName("common.base.eNodeType").values_by_number
        self.ttl = ttl
        self.lease = 0
        self._claim = 0  # 占到节点号、还没登记时，占号挂着的租约
        self._service = b""  # 登记着的服务键
        self._acked_at = -math.inf  # 最近一次确认租约还在的那次请求是什么时候发出的
        self._lock = asyncio.Lock()
        self._closed = False

    def prefix(self, node_type: int, zone: int) -> bytes:
        return f"{self.types[node_type].name}.rpc/zone/{zone}/node_type/{node_type}/node_id/".encode()

    def _service_key(self, info) -> bytes:
        return self.prefix(info.node_type, info.zone_id) + str(info.node_id).encode()

    async def _rpc(self, service: str, method: str, **fields):
        name = f"etcdserverpb.{method}"
        request = self.protocol.message(f"{name}Request", **fields)
        data = await self.client.call(f"/etcdserverpb.{service}/{method}", request.SerializeToString())
        return self.protocol.parse(f"{name}Response", data)

    async def lookup(self, node_type: int, zone: int, node_id: int):
        key = self.prefix(node_type, zone) + str(node_id).encode()
        result = await self._rpc("KV", "Range", key=key)
        return self._info(result.kvs[0].value) if result.kvs else None

    async def candidates(self, node_type: int, zone: int | None):
        start = (f"{self.types[node_type].name}.rpc/zone/".encode()
                 if zone is None else self.prefix(node_type, zone))
        result = await self._rpc("KV", "Range", key=start, range_end=start[:-1] + b"0")
        nodes = []
        for item in result.kvs:
            try:
                info = self._info(item.value)
            except (UnicodeDecodeError, json_format.ParseError):
                logger.warning("跳过无法解析的 etcd 节点登记 type=%s", node_type)
                continue
            if (info.node_type == node_type and (zone is None or info.zone_id == zone)
                    and item.key == self._service_key(info)):
                nodes.append(info)
        return nodes

    def _info(self, data: bytes):
        return json_format.Parse(data.decode(), self.protocol.message("NodeInfo"), ignore_unknown_fields=True)

    @staticmethod
    def _serialized(info) -> bytes:
        # Go node watchers consume the protobuf JSON field names with encoding/json.
        return json_format.MessageToJson(info, indent=None).encode()

    def _allocation_key(self, info) -> bytes:
        return (f"{self.types[info.node_type].name}.rpc/allocated/node_type/"
                f"{info.node_type}/node_id/{info.node_id}").encode()

    async def _new_lease(self, ttl: int) -> int:
        grant = await self._rpc("Lease", "LeaseGrant", TTL=ttl)
        if not grant.ID or grant.error:
            raise ConnectionError("etcd 未分配节点租约")
        return grant.ID

    async def claim_node_id(self, info) -> None:
        """没写死节点号就占一个同类型全服最小的空闲号，写进 ``info``；键与口径同 Go noderegistry、C++ NodeAllocator。

        命令分区、场景号都按节点号定，所以要在开始服务之前占到。占号单挂一份租约，登记时改挂到节点租约上；
        没走到登记的进程占的号到期自己空出来。
        """
        if info.node_id:
            return
        prefix = self._allocation_key(info)[:-1]  # 此刻节点号是 0，去掉它就是同类型全部占号的前缀
        limit = 1 << (15 if info.node_type == GATE else 17)  # Gate 的号要放进会话号的 15 位里
        async with self._lock:
            if self._closed or self._claim:
                raise RuntimeError("etcd 节点注册器已关闭或已占号")
            self._claim = await self._new_lease(_CLAIM_TTL_SEC)
            while not info.node_id:
                taken = await self._rpc("KV", "Range", key=prefix, range_end=prefix[:-1] + b"0", keys_only=True)
                used = {item.key for item in taken.kvs}
                free = next((number for number in range(1, limit) if prefix + str(number).encode() not in used), 0)
                if not free:
                    raise RuntimeError("没有空闲的节点号")
                key = prefix + str(free).encode()
                result = await self._rpc("KV", "Txn", compare=[{"key": key, "version": 0}], success=[
                    {"request_put": {"key": key, "value": info.node_uuid.encode(), "lease": self._claim}}])
                if result.succeeded:  # 没成就是刚被别的副本抢走，重读清单再挑
                    info.node_id = free

    async def _grant(self, info) -> tuple[int, dict[bytes, bytes], list[dict]]:
        """领一份新租约，连同要挂上去的登记一起返回。"""
        lease = await self._new_lease(self.ttl)
        records = {
            self._allocation_key(info): info.node_uuid.encode(),
            self._service_key(info): self._serialized(info),
        }
        if info.node_type in (GATE, SCENE, BATTLE):  # 只有 C++ 的这三种节点占地址；Match 用一个地址登记两种节点
            records[f"/service/{info.endpoint.ip}/port/{info.endpoint.port}".encode()] = b""
        return lease, records, [{"request_put": {"key": key, "value": value, "lease": lease}}
                                for key, value in records.items()]

    async def register(self, info) -> None:
        await self.claim_node_id(info)
        async with self._lock:
            if self._closed or self.lease:
                raise RuntimeError("etcd 节点注册器已关闭或已登记")
            asked = asyncio.get_running_loop().time()
            lease, records, puts = await self._grant(info)
            compare = {key: {"key": key, "version": 0} for key in records}
            if self._claim:
                key = self._allocation_key(info)
                compare[key] = {"key": key, "target": "VALUE", "value": records[key]}
            try:
                result = await self._rpc("KV", "Txn", compare=list(compare.values()), success=puts)
                if not result.succeeded:
                    raise RuntimeError("节点号、注册地址或端口已被占用")
            except BaseException:
                await self._revoke(lease)
                raise
            self.lease, self._acked_at, self._service = lease, asked, self._service_key(info)
            self._mark(info, registered=True)
            if info.node_type in (GATE, SCENE, BATTLE):
                _NODE_INFO.set(1, node_type=info.node_type, zone_id=info.zone_id, node_id=info.node_id,
                               scene_node_type=info.scene_node_type, release_track=info.release_track)
            claim, self._claim = self._claim, 0
            if claim:
                await self._revoke(claim)  # 占号已经改挂到节点租约上，这份租约上没有键了

    def _mark(self, info, *, registered: bool) -> None:
        prefix = f"{self.types[info.node_type].name}.rpc"
        _LEASE_LOST.inc(int(not registered and _REGISTERED.value(prefix=prefix)), prefix=prefix)  # 重挂没成会一直重试，只算丢一次
        _REGISTERED.set(int(registered), prefix=prefix)

    async def _reattach(self, info) -> None:
        """换一份新租约把登记挂回去。分配键不在了，或者还是自己的，才挂得上；已经归了别的进程就报错。"""
        async with self._lock:
            if self._closed:
                raise RuntimeError("etcd 节点注册器已关闭")
            asked = asyncio.get_running_loop().time()
            lease, _, puts = await self._grant(info)
            key = self._allocation_key(info)
            # 服务键、端口键不用比：它们归谁由刚比过的分配键定。没挂成的租约没人续，自己过期。
            result = await self._rpc(
                "KV", "Txn", compare=[{"key": key, "version": 0}], success=puts,
                failure=[{"request_txn": {
                    "compare": [{"key": key, "target": "VALUE", "value": info.node_uuid.encode()}], "success": puts,
                }}],
            )
            if not (result.succeeded or result.responses and result.responses[0].response_txn.succeeded):
                raise RuntimeError("节点号已被别的进程接走")
            self.lease, self._acked_at = lease, asked
        self._mark(info, registered=True)
        logger.warning("etcd 登记已换新租约挂回 node_type=%d node_id=%d", info.node_type, info.node_id)

    def identity_confirmed(self) -> bool:
        """登记此刻一定还在：半个有效期之内续上过，etcd 那边的租约至少还剩半个有效期，不会有人已经把本节点判死。"""
        return bool(self.lease) and asyncio.get_running_loop().time() - self._acked_at <= self.ttl / 2

    async def maintain(self, info, *, load=None) -> None:
        """续租。租约没了，或者一个有效期里都没续上，就换一份新的把登记挂回去，不退出。

        节点号归谁只看分配键，不看租约（对照 C++ EtcdService::RequestReRegistration、Go shared/noderegistry）：etcd 停得比租约久时
        各节点照常服务，不会一起停摆。分配键已经归了别的进程才报错，节点随之退出。
        """
        if not self.lease:
            raise RuntimeError("etcd 节点尚未登记")
        last_load = info.player_count
        clock = asyncio.get_running_loop().time
        last_report = clock()
        report_interval = 10
        delay = interval = self.ttl / 3 if load is None else min(self.ttl / 3, report_interval)
        while True:
            await asyncio.sleep(delay)
            delay = interval
            try:
                if clock() - self._acked_at >= self.ttl or not await self._renew():
                    self._mark(info, registered=False)
                    await self._reattach(info)
                if load is not None:
                    current = load()
                    # Go Login judges Gate liveness from revisions, even when the player count is unchanged.
                    if current != last_load or clock() - last_report >= report_interval:
                        published = type(info)()
                        published.CopyFrom(info)
                        published.player_count = current
                        await self.update(published)
                        info.player_count = current
                        last_load = current
                        last_report = clock()
            except (grpc.RpcError, ConnectionError):
                logger.warning("etcd 续租没有成功，稍后重试 lease=%d", self.lease, exc_info=True)
                delay = 1

    async def _renew(self) -> bool:
        """续一次租。返回租约还在不在；没有应答则换掉连接并抛出。"""
        lease, asked = self.lease, asyncio.get_running_loop().time()
        request = self.protocol.message("etcdserverpb.LeaseKeepAliveRequest", ID=lease)

        async def ping():
            yield request.SerializeToString()

        channel = self.client.channel
        keepalive = channel.stream_stream("/etcdserverpb.Lease/LeaseKeepAlive")(ping(), timeout=self.client.timeout)
        try:
            data = await keepalive.read()
            if data is grpc.aio.EOF:
                raise ConnectionError("etcd 租约续期没有应答")
        except (grpc.RpcError, ConnectionError):
            self.client.redial(channel)
            raise
        finally:
            keepalive.cancel()
        reply = self.protocol.parse("etcdserverpb.LeaseKeepAliveResponse", data)
        alive = reply.ID == lease and reply.TTL > 0
        self._acked_at = asked if alive else -math.inf
        return alive

    async def update(self, info) -> None:
        async with self._lock:
            if not self.lease or self._closed:
                raise RuntimeError("etcd 节点没有可更新的登记")
            key, lease = self._service_key(info), self.lease
            result = await self._rpc(
                "KV", "Txn",
                compare=[{"key": key, "target": "LEASE", "lease": lease}],
                success=[{"request_put": {"key": key, "value": self._serialized(info), "lease": lease}}],
            )
            if not result.succeeded:
                self._acked_at = -math.inf  # 登记不在这份租约上了，续租那一轮会重新挂
                raise ConnectionError("etcd 节点登记的租约已更换")

    async def _revoke(self, lease: int) -> None:
        try:
            await self._rpc("Lease", "LeaseRevoke", ID=lease)
        except grpc.aio.AioRpcError as exc:
            if exc.code() != grpc.StatusCode.NOT_FOUND:
                logger.warning("撤销节点租约失败，等待 etcd 过期回收", exc_info=True)

    async def withdraw(self) -> None:
        """停机第一步：撤掉服务登记，再留一点时间让各调用方看到，返回之后才能停 gRPC（同 Go noderegistry 的 CloseAndSettle）。

        还登记着就不接客，调用方会一直挑中本实例，请求当场失败。节点号留到 ``close`` 才放：没做完的请求还可能用它发号。
        """
        async with self._lock:
            key, self._service = self._service, b""
            if not key:
                return
            try:
                await self._rpc("KV", "Txn", compare=[{"key": key, "target": "LEASE", "lease": self.lease}],
                                success=[{"request_delete_range": {"key": key}}])
            except grpc.RpcError:
                logger.warning("failed to withdraw the service registration, it expires with its lease", exc_info=True)
        await asyncio.sleep(_SETTLE_SEC)

    async def close(self) -> None:
        await self.withdraw()
        async with self._lock:
            if self._closed:
                return
            self._closed = True
            leases, self.lease, self._claim = (self.lease, self._claim), 0, 0
            try:
                for lease in filter(None, leases):
                    await self._revoke(lease)
            finally:
                await self.client.close()


class KafkaCommands:
    def __init__(self, brokers: str, *, partitions: int, generation: int) -> None:
        self.brokers = brokers
        self.partitions = partitions
        self.generation = generation
        self.producer = None
        self.consumer = None
        self.spectate_consumer = None
        self.world_chat_consumer = None

    def route(self, role: str, node_id: int):
        return command_route(role, node_id, generation=self.generation, partitions=self.partitions)

    async def start(self, role: str | None = None, node_id: int = 0) -> None:
        from aiokafka import AIOKafkaConsumer, TopicPartition

        self.producer = kafka_producer(self.brokers)
        await self.producer.start()
        if role is not None:
            topic, partition = self.route(role, node_id)
            target = TopicPartition(topic, partition)
            self.consumer = AIOKafkaConsumer(bootstrap_servers=self.brokers, group_id=None)
            self.consumer.assign([target])
            await self.consumer.start()
            actual = self.consumer.partitions_for_topic(topic)
            if actual is None or len(actual) != self.partitions:
                raise RuntimeError(f"命令 topic {topic} 的分区数与配置不一致")
            await self.consumer.seek_to_end(target)

    async def consume(self, dispatch) -> None:
        async for record in self.consumer:
            if record.value is not None:
                await dispatch(record.value)

    async def start_world_chat(self) -> None:
        from aiokafka import AIOKafkaConsumer, TopicPartition

        topic = f"chat-world-bcast_g{self.generation}"
        partitions = set(range(4))
        targets = [TopicPartition(topic, index) for index in sorted(partitions)]
        self.world_chat_consumer = consumer = AIOKafkaConsumer(bootstrap_servers=self.brokers, group_id=None)
        consumer.assign(targets)
        await consumer.start()
        if consumer.partitions_for_topic(topic) != partitions:
            raise RuntimeError(f"世界频道 topic {topic} 必须有 4 个分区")
        await consumer.seek_to_end(*targets)

    async def consume_world_chat(self, dispatch) -> None:
        async for record in self.world_chat_consumer:
            if record.value is not None:
                await dispatch(record.value)

    async def start_spectate(self, gate_id: int) -> None:
        from aiokafka import AIOKafkaConsumer, TopicPartition

        relay = f"gate-spectate_g{self.generation}"
        broadcast = f"spectate-bcast_g{self.generation}"
        targets = [TopicPartition(relay, gate_id % self.partitions)]
        targets.extend(TopicPartition(broadcast, index) for index in range(16))
        self.spectate_consumer = AIOKafkaConsumer(bootstrap_servers=self.brokers, group_id=None)
        self.spectate_consumer.assign(targets)
        await self.spectate_consumer.start()
        for topic, count in ((relay, self.partitions), (broadcast, 16)):
            actual = self.spectate_consumer.partitions_for_topic(topic)
            if actual is None or len(actual) != count:
                raise RuntimeError(f"观战 topic {topic} 的分区数与配置不一致")
        await self.spectate_consumer.seek_to_end(*targets)

    async def consume_spectate(self, dispatch) -> None:
        async for record in self.spectate_consumer:
            if record.value is not None:
                await dispatch(record.topic, record.value)

    async def _send(self, topic: str, value: bytes, **options) -> None:
        try:
            await self.producer.send_and_wait(topic, value, **options)
        except Exception as error:
            _KAFKA_FAILURES.inc(reason="produce_rejected" if isinstance(error, (TypeError, ValueError)) else "delivery_failed")
            raise

    async def publish_spectate(self, channel: str, gate_id: int, battle_id: int, message) -> None:
        from .nodes.battle_spectate import spectate_kafka_route

        topic, partition, key = spectate_kafka_route(
            channel, gate_id, battle_id, self.generation, self.partitions,
        )
        await self._send(topic, message.SerializeToString(), key=key, partition=partition)

    async def publish_audit(self, entry, generation: int) -> None:
        await self._send(
            f"transaction_log_topic_g{generation}", entry.SerializeToString(),
            key=str(entry.from_player or entry.to_player).encode(),
        )

    async def publish_anomaly(self, player_id: int, payload: bytes) -> None:
        await self._send("anomaly_alert_topic", payload, key=str(player_id).encode())

    async def publish(self, role: str, node_id: int, message, *, key: bytes | None = None) -> None:
        topic, partition = self.route(role, node_id)
        await self._send(
            topic, message.SerializeToString(), key=key if key is not None else str(node_id).encode(),
            partition=partition,
        )

    async def close(self) -> None:
        if self.world_chat_consumer is not None:
            await self.world_chat_consumer.stop()
        if self.spectate_consumer is not None:
            await self.spectate_consumer.stop()
        if self.consumer is not None:
            await self.consumer.stop()
        if self.producer is not None:
            await self.producer.stop()
