"""写权行的序号下限、实体已没的空行释放，以及审计发件箱的转发循环。SQL 跑在 sqlite 上。"""

import asyncio
import sys
from contextlib import AsyncExitStack
from types import SimpleNamespace

import pytest

from sqlite_mysql import SqlitePool
from xuanming.db import audit_relay
from xuanming.db import node as db_node
from xuanming.db.audit_relay import AuditRelay, KafkaAuditProducer, PartitionDown, ProduceFailed, crc32_partition
from xuanming.db.metrics import AUDIT_OLDEST_AGE, PARKED_ROWS, RELAY_ERRORS
from xuanming.db.model import (AUDIT_KIND_PLAYER_SNAPSHOT, AUDIT_KIND_TRANSACTION_LOG, PLAYER_STORE_NODE_TYPE, ClaimResult,
                               SaveResult, audit_shard_of)
from xuanming.db.sql_store import SqlPlayerStore
from xuanming.db.store import MemoryPlayerStore
from xuanming.protocol import Protocol

PROTOCOL = Protocol()
STORAGE = 1_000_000
A, B = b"scene-a", b"scene-b"


@pytest.fixture(params=["memory", "sqlite"])
def store_kind(request):
    return request.param


async def open_store(kind, *, epoch, seq, holder, released):
    """一名玩家的存档库，返回 (store, 读写权行的函数)。"""
    if kind == "memory":
        store = MemoryPlayerStore(PROTOCOL)
        store.seed_player(STORAGE, 7, owner_epoch=epoch, save_seq=seq, holder=holder, released=released)

        def owner():
            row = store.get_owner(STORAGE, 7)
            return row.owner_epoch, row.save_seq, row.holder, row.released

        return store, owner
    pool = SqlitePool()
    await pool.apply_schema("db")
    store = SqlPlayerStore({STORAGE: pool}, PROTOCOL)
    pool.db.execute("INSERT INTO player_store(player_id,kind,owner_epoch,save_seq,schema_gen,holder_instance,released,payload) "
                    "VALUES (7,0,?,?,1,?,?,x'')", (epoch, seq, holder, released))
    return store, lambda: pool.db.execute(
        "SELECT owner_epoch,save_seq,CAST(holder_instance AS BLOB),released FROM player_store WHERE kind=0").fetchone()


def test_claim_raises_the_save_seq_so_a_late_save_of_the_old_entity_cannot_land(store_kind):
    async def main():
        store, owner = await open_store(store_kind, epoch=5, seq=10, holder=A, released=0)
        claimed = await store.load_and_claim(STORAGE, 7, 5, A, 1, save_seq_floor=20)
        assert (claimed.result, claimed.save_seq) == (ClaimResult.CLAIMED, 20) and owner()[1] == 20
        late = await store.save_player(STORAGE, 7, 5, 15, 1, A, [(4, b"old")], False)
        assert late.result == SaveResult.OLDER_SEQ
        assert (await store.load_and_claim(STORAGE, 7, 5, A, 1, save_seq_floor=3)).save_seq == 20  # 只升不降

    asyncio.run(main())


def test_only_a_detached_release_fences_an_unclaimed_row(store_kind):
    async def main():
        store, owner = await open_store(store_kind, epoch=5, seq=10, holder=A, released=0)
        kept = await store.save_player(STORAGE, 7, 6, 11, 1, B, [], True)  # 带落点的释放：库里另有合法持有者
        assert kept.result == SaveResult.UNCLAIMED and owner() == (5, 10, A, 0)
        fenced = await store.save_player(STORAGE, 7, 6, 8, 1, B, [], True, detached=True)
        assert (fenced.result, fenced.row_owner_epoch, fenced.row_save_seq) == (SaveResult.COMMITTED, 6, 10)
        assert owner() == (6, 10, b"", 1)
        stale = await store.save_player(STORAGE, 7, 5, 12, 1, A, [(4, b"x")], False)
        assert stale.result == SaveResult.STALE_OWNER

    asyncio.run(main())


def test_audit_shard_matches_go_and_spreads_one_store_database():
    assert {player: audit_shard_of(player) for player in (0, 1, 7, 16, 23, 64)} == {
        0: 0, 1: 5, 7: 4, 16: 13, 23: 5, 64: 3}  # go/db TestAuditShardOf 的金样
    counts = [0] * 16
    for i in range(1, 2001):
        counts[audit_shard_of(7 + 64 * i)] += 1
    assert min(counts) >= 60


class Outbox:
    def __init__(self, pool, kafka):
        self.pool, self.sent, self.now = pool, [], 10_000_000
        self.kafka = kafka  # (kind, row) -> None / 异常；抛 ProduceFailed 就是整次失败
        self.relay = AuditRelay({STORAGE: pool}, self.produce, clock_ms=lambda: self.now)

    async def produce(self, kind, rows):
        results = [self.kafka(kind, row) for row in rows]
        self.sent += [row[2] for row, error in zip(rows, results) if error is None]
        return results

    def add(self, player, *records, kind=AUDIT_KIND_TRANSACTION_LOG, created=1000):
        self.pool.db.executemany(
            "INSERT INTO player_audit_outbox VALUES (?,?,?,?,?,1,x'01')",
            [(audit_shard_of(player), kind, created, player, record) for record in records])

    def left(self):
        return [record for record, in self.pool.db.execute("SELECT record_id FROM player_audit_outbox ORDER BY record_id")]


def relay_scenario(work):
    async def main():
        pool = SqlitePool()
        await pool.apply_schema("db")
        await work(Outbox(pool, lambda kind, row: None))

    asyncio.run(main())


def test_relay_deletes_only_what_kafka_confirmed(monkeypatch):
    monkeypatch.setitem(audit_relay.BATCH_ROWS, AUDIT_KIND_TRANSACTION_LOG, 3)

    async def work(box):
        box.add(7, *range(1, 9))
        box.add(1, 20, kind=AUDIT_KIND_PLAYER_SNAPSHOT)
        rejected = {2, 5}
        box.kafka = lambda kind, row: ValueError("refused") if row[2] in rejected else None
        assert await box.relay.run_pass() is False
        assert box.left() == [2, 5] and sorted(box.sent) == [1, 3, 4, 6, 7, 8, 20]  # 别的行照投，被拒的留着

        rejected.clear()
        box.add(7, 9, created=box.now - 1)  # 新提交的行在余量之内，游标不会越过它
        await box.relay.run_pass()
        assert box.left() == [2, 5] and PARKED_ROWS.value() == 2  # 扫描已经越过它们，积压里仍然算着
        assert AUDIT_OLDEST_AGE.value(kind="transaction_log") == (box.now - 1000) / 1000
        box.now += audit_relay.REJECTED_RETRY_MS
        await box.relay.run_pass()
        assert box.left() == [] and PARKED_ROWS.value() == 0

        box.add(7, 10, created=500)  # 时钟跳变写进了游标之前：定期从头扫接住
        await box.relay.run_pass()
        assert box.left() == [10]
        box.now += audit_relay.FULL_SCAN_MS
        await box.relay.run_pass()
        assert box.left() == []

    relay_scenario(work)


def test_relay_backs_off_as_a_whole_and_does_not_starve_other_shards():
    async def work(box):
        box.add(0, 1)   # 片 0
        box.add(64, 2)  # 片 3
        bad = {1}

        def kafka(kind, row):
            if row[2] in bad:
                raise ProduceFailed("timed out")

        box.kafka = kafka
        with pytest.raises(ProduceFailed):
            await box.relay.run_pass()
        assert box.left() == [1, 2]
        assert AUDIT_OLDEST_AGE.value(kind="transaction_log") == (box.now - 1000) / 1000
        with pytest.raises(ProduceFailed):  # 下一轮从后一个单位起，投不动的那片排到最后
            await box.relay.run_pass()
        assert box.left() == [1]

        bad.clear()
        box.pool.locks.add("db_audit_outbox.00.player_store_1000000_db")  # 别的副本正在投这一片
        await box.relay.run_pass()
        assert box.left() == [1]
        box.pool.locks.clear()
        await box.relay.run_pass()
        assert box.left() == []
        await box.relay.run_pass()
        assert AUDIT_OLDEST_AGE.value(kind="transaction_log") == 0

    relay_scenario(work)


def test_relay_scans_past_a_long_run_of_waiting_rows(monkeypatch):
    monkeypatch.setitem(audit_relay.BATCH_ROWS, AUDIT_KIND_TRANSACTION_LOG, 3)
    monkeypatch.setattr(audit_relay, "MAX_BATCHES_PER_UNIT", 2)

    async def work(box):
        for record in range(1, 11):
            box.add(7, record, created=1000 + record)
        box.add(7, 11, created=2000)
        box.kafka = lambda kind, row: PartitionDown("no leader") if row[2] <= 10 else None
        assert await box.relay.run_pass() is True and box.sent == []  # 一轮最多六行，全是投不动的
        assert await box.relay.run_pass() is True and box.sent == [11]  # 接着往后读，没有卡在它们上面
        assert PARKED_ROWS.value() == 10
        assert AUDIT_OLDEST_AGE.value(kind="transaction_log") == (box.now - 1001) / 1000

    relay_scenario(work)


def test_a_failing_store_is_counted_by_stage(monkeypatch):
    async def work(box):
        box.add(0, 1)
        for name, stage in (("SQL_DELETE", "delete"), ("SQL_PROBE", "read")):
            with monkeypatch.context() as patch:
                patch.setattr(audit_relay, name, "SELECT 1 FROM no_such_table")
                assert await box.relay.run_pass() is False
            assert RELAY_ERRORS.value(stage=stage) == 1  # 这一轮不再碰这个库，只算一次
        assert box.left() == [1]

    relay_scenario(work)


def test_replicas_split_the_outbox_and_miss_nothing(monkeypatch):
    class Producer:
        replicas = []

        def __init__(self, _brokers, _generation):
            self.rows = []
            self.replicas.append(self)

        async def __call__(self, _kind, rows):
            self.rows += [row[2] for row in rows]
            return [None] * len(rows)

        async def stop(self):
            pass

    class Directory:
        nodes = [PROTOCOL.message("NodeInfo", node_uuid=uuid, release_track="stable") for uuid in ("db-a", "db-b")]

        async def candidates(self, node_type, zone):
            assert (node_type, zone) == (PLAYER_STORE_NODE_TYPE, None)  # 不分区：哪个副本都连着全部存档库
            return self.nodes

    monkeypatch.setattr(db_node, "KafkaAuditProducer", Producer)

    async def main():
        pool = SqlitePool()
        await pool.apply_schema("db")
        box = Outbox(pool, None)
        players = list(range(1, 200))
        for player in players:
            box.add(player, player)
        settings = SimpleNamespace(kafka="kafka:9092", audit_generation=1)
        async with AsyncExitStack() as stack:
            for info in Directory.nodes:
                db_node.start_audit_relay({STORAGE: pool}, settings, Directory(), info.node_uuid, stack)
            async with asyncio.timeout(10):
                while box.left():
                    await asyncio.sleep(.01)
        first, second = (replica.rows for replica in Producer.replicas)
        assert first and second and sorted(first + second) == players

    asyncio.run(main())


def kafka_library(monkeypatch, partitions):
    """顶替 aiokafka：``offline`` 时连不上，``down`` 里的分区不应答。"""
    kafka = SimpleNamespace(offline=False, down=set(), sent=[], tried=[], stopped=0)

    class Producer:
        def __init__(self, **options):
            assert options["acks"] == "all" and "enable_idempotence" not in options

        async def start(self):
            if kafka.offline:
                raise ConnectionError("no broker")

        async def stop(self):
            kafka.stopped += 1

        async def partitions_for(self, _topic):
            return set(range(partitions))

        async def send_and_wait(self, topic, value, key, partition):
            kafka.tried.append(partition)
            if partition in kafka.down:
                raise TimeoutError
            kafka.sent.append((topic, value, key, partition))

    monkeypatch.setitem(sys.modules, "aiokafka", SimpleNamespace(AIOKafkaProducer=Producer))
    return kafka


def test_kafka_producer_connects_lazily_and_refuses_only_the_oversized_row(monkeypatch):
    kafka = kafka_library(monkeypatch, partitions=4)
    monkeypatch.setitem(audit_relay.MAX_ROW_BYTES, AUDIT_KIND_TRANSACTION_LOG, 3)

    async def main():
        producer = KafkaAuditProducer("kafka:9092", 3)
        rows = [(1000, 7, 1, b"ok"), (1000, 7, 2, b"long")]
        kafka.offline = True
        with pytest.raises(ProduceFailed):  # Kafka 不可用：整次失败，不当成逐行拒收
            await producer(AUDIT_KIND_TRANSACTION_LOG, rows)
        assert kafka.stopped == 1
        kafka.offline = False
        first, second = await producer(AUDIT_KIND_TRANSACTION_LOG, rows)
        assert first is None and isinstance(second, ValueError)
        assert isinstance((await producer(AUDIT_KIND_TRANSACTION_LOG, rows[1:]))[0], ValueError)  # 行自己的问题，不是 Kafka 坏了
        assert await producer(AUDIT_KIND_PLAYER_SNAPSHOT, rows[:1]) == [None]
        at = crc32_partition(b"7", range(4))
        assert kafka.sent == [("transaction_log_topic_g3", b"ok", b"7", at), ("player_snapshot_topic_g3", b"ok", b"7", at)]
        await producer.stop()

    asyncio.run(main())


def test_a_dead_partition_only_holds_its_own_rows(monkeypatch):
    kafka, now = kafka_library(monkeypatch, partitions=2), [0.0]
    player_on = {crc32_partition(str(player).encode(), range(2)): player for player in range(1, 20)}
    rows = [(1000, player_on[0], 1, b"x"), (1000, player_on[1], 2, b"y")]

    async def main():
        producer = KafkaAuditProducer("kafka:9092", 1, clock=lambda: now[0])
        kafka.down = {0}
        for _ in range(2):
            waiting, sent = await producer(AUDIT_KIND_TRANSACTION_LOG, rows)
            assert isinstance(waiting, PartitionDown) and sent is None
        assert isinstance((await producer(AUDIT_KIND_TRANSACTION_LOG, rows[:1]))[0], PartitionDown)
        assert kafka.tried.count(0) == 1  # 只等过一次超时，之后半分钟不再碰它

        kafka.down = {0, 1}
        with pytest.raises(ProduceFailed):
            await producer(AUDIT_KIND_TRANSACTION_LOG, rows)
        tried = len(kafka.tried)
        with pytest.raises(ProduceFailed):  # 全都投不动：直接停下，不把积压一批批读出来空跑
            await producer(AUDIT_KIND_TRANSACTION_LOG, rows)
        assert len(kafka.tried) == tried

        kafka.down, now[0] = set(), audit_relay.PARTITION_RETRY_SEC
        assert await producer(AUDIT_KIND_TRANSACTION_LOG, rows) == [None, None]

    asyncio.run(main())


def test_audit_rows_of_one_player_keep_one_partition():
    assert crc32_partition(b"1001", {3, 1, 0, 2}) == crc32_partition(b"1001", [0, 1, 2, 3])
