"""审计主题落库：先落库、后提交位点；坏消息进死信；重放不重复；过期清理。库是 sqlite 上真正的 ``SqlStore``。"""

import asyncio
import sys
from collections import Counter, namedtuple
from contextlib import AsyncExitStack
from types import SimpleNamespace

import pytest

from data_service_fakes import sqlite_store
from xuanming.cluster import KafkaCommands
from xuanming.data_service import audit_consumer, metrics, node, sql_audit
from xuanming.data_service.audit_consumer import (
    ATTEMPTS,
    RESUME_AFTER_SEC,
    AuditConsumer,
    KafkaAuditSource,
    decode_player_snapshot,
    decode_transaction_log,
)
from xuanming.data_service.config import DataServiceConfig
from xuanming.db.model import prepare_snapshot_records, prepare_transaction_log_records
from xuanming.kafka_lag import GroupLag, LagProbe
from xuanming.nodes.scene_audit_snapshot import SNAPSHOT_LOGOUT, SceneAuditSnapshots
from xuanming.protocol import Protocol
from xuanming.settings import Settings

PROTOCOL = Protocol()


def flow(tx_id, **fields):
    return PROTOCOL.message("TransactionLogEntry", **{"tx_id": tx_id, "timestamp": 1500, "tx_type": 2, "to_player": 7} | fields)


class Topic:
    """一个分区的主题。位点只由消费者提交；``broken[操作]`` 是这个操作接下来要失败几次。"""

    def __init__(self, values=()) -> None:
        self.records = [SimpleNamespace(topic="audit", partition=0, offset=offset, timestamp=5, key=b"7", value=value, headers=())
                        for offset, value in enumerate(values)]
        self.committed = self._position = 0
        self.dead, self.broken, self.drained = [], Counter(), asyncio.Event()

    def _fail(self, step) -> None:
        if self.broken[step]:
            self.broken[step] -= 1
            raise ConnectionError(f"{step} is down")

    async def open(self) -> None:
        self._fail("open")
        self._position = self.committed

    async def fetch(self) -> list[list]:
        found, self._position = self.records[self._position:], len(self.records)
        if not found:
            self.drained.set()
            await asyncio.Event().wait()
        return [found]

    async def commit(self, record) -> None:
        self._fail("commit")
        self.committed = record.offset + 1

    async def dead_letter(self, record, reason) -> None:
        self._fail("dead_letter")
        assert self.committed <= record.offset  # 原件先进死信，位点后越过
        self.dead.append(record.offset)

    async def lag(self) -> GroupLag:
        return GroupLag()

    async def close(self) -> None:
        pass


async def drain(topic, decode, store, *, batch_rows=200) -> list[float]:
    """把主题消费完，返回中间歇过的秒数。"""
    pauses = []

    async def sleep(seconds) -> None:
        pauses.append(seconds)

    task = asyncio.create_task(AuditConsumer("audit", topic, lambda value: decode(PROTOCOL, value), store,
                                             batch_rows=batch_rows, sleep=sleep).run())
    await asyncio.wait_for(topic.drained.wait(), 10)
    task.cancel()
    return pauses


def scenario(work) -> None:
    async def main():
        await work(await sqlite_store(PROTOCOL))

    asyncio.run(main())


def rows(store, sql):
    return store.ledger.db.execute(sql).fetchall()


def test_what_db_and_scene_publish_is_what_gm_reads(monkeypatch):
    """两个来源的字节原样走一遍：db 从存档事务里带出来的、Scene 直接发的，最后 GM 查得到同样的内容。"""
    async def work(store):
        saved = flow(101, from_player=7, to_player=8, item_uuid=9 << 40, item_config_id=5, item_quantity=3, correlation_id=77,
                     extra="邮件", zone_id=2)
        direct = flow(102, currency_type=1, currency_delta=-40, balance_before=100, balance_after=60)
        sent = [(record.record_id, record.payload) for record in prepare_transaction_log_records(7, 3, [saved])]

        async def send_and_wait(topic, value, *, key):
            assert topic == "transaction_log_topic_g4"
            sent.append((102, value))

        commands = KafkaCommands.__new__(KafkaCommands)
        commands.producer = SimpleNamespace(send_and_wait=send_and_wait)
        await commands.publish_audit(direct, 4)

        async def snapshot_id():
            return 500

        requests = await SceneAuditSnapshots(PROTOCOL, 2, snapshot_id).request(7, SNAPSHOT_LOGOUT)
        saved_row = PROTOCOL.message("player_database", uint32_pb_component={"class": 3})
        (snapshot,) = prepare_snapshot_records(PROTOCOL, 7, 3, 1, requests, [(4, saved_row.SerializeToString())], 1700)

        topics = {"transaction_log_topic_g4": Topic([value for _, value in sent]), "player_snapshot_topic_g4": Topic([snapshot.payload])}
        groups = {}

        def source(brokers, topic, group):
            groups[group] = (brokers, topic)
            return topics[topic]

        monkeypatch.setattr(node, "KafkaAuditSource", source)
        async with AsyncExitStack() as stack:
            node.start_audit(Settings(kafka="k:9092", audit_generation=4), DataServiceConfig(), PROTOCOL, store, stack)
            for topic in topics.values():
                await asyncio.wait_for(topic.drained.wait(), 10)
        assert groups == {"data_service-transaction-log": ("k:9092", "transaction_log_topic_g4"),
                          "data_service-player-snapshot": ("k:9092", "player_snapshot_topic_g4")}
        assert [topic.committed for topic in topics.values()] == [2, 1]

        found, total = await store.query_transaction_log(player_id=7)
        assert total == 2
        for row, entry in zip(sorted(found, key=lambda row: row["tx_id"]), (saved, direct), strict=True):
            for name, value in row.items():
                assert value == getattr(entry, name), name
        assert rows(store, "SELECT zone_id,shard FROM transaction_log ORDER BY tx_id") == [(2, 5), (0, 6)]
        assert rows(store, "SELECT id,player_id,zone_id,snapshot_type,created_at,reason,operator,snapshot_guid,source,shard "
                           "FROM player_snapshot") == [(500, 7, 2, 2, 1700, "cpp:SNAPSHOT_LOGOUT", "scene-node", 500, 1, 4)]
        (stored,), = rows(store, "SELECT data FROM player_snapshot")
        blob = PROTOCOL.parse("PlayerSnapshotEntry", stored).player_database_blob
        assert PROTOCOL.parse("player_database", blob).uint32_pb_component == saved_row.uint32_pb_component

    scenario(work)


def test_unusable_messages_go_to_the_dead_letter_topic_and_the_rest_is_stored(monkeypatch):
    async def work(store):
        good = [flow(tx_id).SerializeToString() for tx_id in (11, 12)]
        topic = Topic([good[0], b"\xff\xff", flow(0).SerializeToString(), None, good[1]])
        assert await drain(topic, decode_transaction_log, store.insert_transaction_logs) == []
        assert (topic.dead, topic.committed) == ([1, 2, 3], 5)
        assert [metrics.CONSUMER_MESSAGES.value(consumer="audit", outcome=outcome)
                for outcome in ("inserted", "decode_error", "invalid", "db_error")] == [2, 1, 2, 0]
        assert rows(store, "SELECT tx_id FROM transaction_log ORDER BY tx_id") == [(11,), (12,)]

        # 死信写不进去就不许越过：整批都不落、不提交，歇一分钟从断点重来
        topic = Topic([b"\xff\xff", flow(13).SerializeToString()])
        topic.broken["dead_letter"] = ATTEMPTS
        assert await drain(topic, decode_transaction_log, store.insert_transaction_logs) == [1.0] * 4 + [RESUME_AFTER_SEC]
        assert (topic.dead, topic.committed) == ([0], 2)

        snapshot = PROTOCOL.message("PlayerSnapshotEntry", snapshot_id=9, player_id=7, player_database_blob=b"x" * 50)
        monkeypatch.setattr(audit_consumer, "MAX_SNAPSHOT_BYTES", 40)
        topic = Topic([snapshot.SerializeToString()])
        await drain(topic, decode_player_snapshot, store.insert_player_snapshots, batch_rows=1)
        assert topic.dead == [0] and rows(store, "SELECT id FROM player_snapshot") == []

    scenario(work)


def test_nothing_is_committed_before_it_is_stored_and_a_replay_changes_nothing():
    async def work(store):
        failures, stored = Counter(db=ATTEMPTS + 1), []

        async def insert(batch):
            assert topic.committed == 0
            if failures["db"]:
                failures["db"] -= 1
                raise ConnectionError("db is down")
            await store.insert_transaction_logs(batch)
            stored.append(len(batch))

        topic = Topic([flow(tx_id, extra="first").SerializeToString() for tx_id in (23, 21, 22)])
        topic.broken["commit"], topic.broken["open"] = 1, 1
        pauses = await drain(topic, decode_transaction_log, insert)
        # 连不上歇一轮；库连着失败满次数停一轮；再来一次成功。提交失败不当成没落成，这一批等再均衡时重放
        assert pauses == [RESUME_AFTER_SEC, *[1.0] * 4, RESUME_AFTER_SEC, 1.0] and stored == [3] and topic.committed == 0

        topic.records[0].value = flow(23, extra="second").SerializeToString()
        await topic.open()
        topic.drained.clear()
        await drain(topic, decode_transaction_log, insert)
        assert stored == [3, 3] and topic.committed == 3
        assert rows(store, "SELECT tx_id,extra FROM transaction_log ORDER BY tx_id") == [(21, "first"), (22, "first"), (23, "first")]

        snapshot = PROTOCOL.message("PlayerSnapshotEntry", snapshot_id=9, player_id=7).SerializeToString()
        await drain(Topic([snapshot] * 3), decode_player_snapshot, store.insert_player_snapshots, batch_rows=1)
        assert rows(store, "SELECT id FROM player_snapshot") == [(9,)]

    scenario(work)


def test_expired_rows_are_purged_bucket_by_bucket(monkeypatch):
    async def work(store):
        now = 1_000_000
        await store.insert_transaction_logs([decode_transaction_log(PROTOCOL, flow(tx_id, timestamp=now - age).SerializeToString())
                                             for tx_id, age in ((1, 100), (17, 100), (33, 100), (2, 100), (3, 5), (4, 10))])
        monkeypatch.setattr(sql_audit, "_PURGE_BATCH_ROWS", 1)
        monkeypatch.setattr(sql_audit, "_PURGE_BATCHES_PER_SHARD", 2)
        monkeypatch.setattr(sql_audit, "_PURGE_PAUSE_SEC", 0)
        store.ledger.locks.add("ds_audit_retention.txlog.02")  # 别的副本正在清第 2 桶
        assert await store.purge_expired_audit("transaction_log", now - 10) == (2, True)  # 第 1 桶三行，这一轮的名额只够两行
        assert await store.purge_expired_audit("transaction_log", now - 10) == (1, False)
        store.ledger.locks.clear()
        assert await store.purge_expired_audit("transaction_log", now - 10) == (1, False)
        assert rows(store, "SELECT tx_id FROM transaction_log ORDER BY tx_id") == [(3,), (4,)]
        assert await store.oldest_audit_time("transaction_log") == now - 10
        assert await store.oldest_audit_time("player_snapshot") is None

        snapshot = PROTOCOL.message("PlayerSnapshotEntry", snapshot_id=9, player_id=7, snapshot_time=now - 100)
        await store.insert_player_snapshots([decode_player_snapshot(PROTOCOL, snapshot.SerializeToString())])
        assert await store.purge_expired_audit("player_snapshot", now) == (1, False)

    scenario(work)


def test_group_lag_covers_every_partition_and_times_the_stuck_ones(monkeypatch):
    monkeypatch.setitem(sys.modules, "aiokafka", SimpleNamespace(TopicPartition=namedtuple("TopicPartition", "topic partition")))

    async def main():
        now = [0.0]
        begin, end, committed = {0: 0, 1: 40, 2: 0}, {0: 10, 1: 50, 2: 7}, {0: 4, 1: 30, 2: None}

        class Consumer:
            def partitions_for_topic(self, topic):
                return set(begin)

            async def beginning_offsets(self, partitions):
                return {partition: begin[partition.partition] for partition in partitions}

            async def end_offsets(self, partitions):
                return {partition: end[partition.partition] for partition in partitions}

            async def committed(self, partition):
                return committed[partition.partition]

        probe, consumer = LagProbe("t", clock=lambda: now[0]), Consumer()
        assert await probe.read(consumer) == GroupLag(total=6 + 10 + 7, largest=10, lost=10, stalled_sec=0)
        now[0], committed[0], committed[2] = 30.0, 5, 7  # 0 号前进了，2 号追平了，1 号没动
        assert await probe.read(consumer) == GroupLag(total=5 + 10, largest=10, lost=10, stalled_sec=30)
        now[0], committed[1] = 60.0, 50
        assert await probe.read(consumer) == GroupLag(total=5, largest=5, stalled_sec=30)  # 这回卡住的是 0 号

    asyncio.run(main())


def test_a_dead_letter_keeps_the_original_and_says_where_it_came_from():
    async def main():
        sent = []

        async def send_and_wait(topic, value, *, key, headers):
            sent.append((topic, value, key, dict(headers)))

        source = KafkaAuditSource("k:9092", "transaction_log_topic_g1", "data_service-transaction-log")
        source._producer = SimpleNamespace(send_and_wait=send_and_wait)
        await source.dead_letter(SimpleNamespace(topic="transaction_log_topic_g1", partition=2, offset=30, timestamp=5, key=b"7",
                                                 value=b"\xff", headers=(("trace", b"t"), ("dlq.group", b"old"))), "tx_id is 0")
        ((topic, value, key, headers),) = sent
        assert (topic, value, key) == ("data_service-transaction-log-dlq", b"\xff", b"7")
        headers.pop("dlq.dead.lettered.at.ms")
        assert headers == {
            "trace": b"t", "dlq.original.topic": b"transaction_log_topic_g1", "dlq.original.partition": b"2",
            "dlq.original.offset": b"30", "dlq.original.timestamp.ms": b"5", "dlq.group": b"data_service-transaction-log",
            "dlq.cause": b"unprocessable", "dlq.attempts": b"1", "dlq.reason": b"tx_id is 0"}

    asyncio.run(main())
