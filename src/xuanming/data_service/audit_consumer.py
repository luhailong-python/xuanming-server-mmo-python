"""审计主题落库与过期清理（对齐 Go ``internal/kafka`` 与 ``store/audit_retention.go``）。

货币与物品流水进 ``transaction_log``，存档快照进 ``player_snapshot``。审计数据宁可积压不许丢：先落库、后提交位点；库或死信写不进去就
停下不提交，歇一分钟从断点重来，重放由主键挡住。只有内容本身坏了的消息才越过，越过之前原件先写进本消费组的死信主题。
"""

from __future__ import annotations

import asyncio
import logging
import random
import time

from google.protobuf.message import DecodeError

from ..cluster import DEAD_LETTERED, dead_letter_headers, kafka_producer
from ..kafka_lag import LAG_PROBE_SEC, GroupLag, LagProbe
from . import metrics

logger = logging.getLogger(__name__)

# 组名与 Go 相同：同一套库从一版切到另一版时接着原来的位点读。
TRANSACTION_LOG_GROUP = "data_service-transaction-log"
SNAPSHOT_GROUP = "data_service-player-snapshot"
MAX_MESSAGE_BYTES = 16 << 20
MAX_SNAPSHOT_BYTES = (1 << 24) - 1  # data 列是 MEDIUMBLOB，超长的永远插不进去，留着会把分区卡死
FETCH_ROWS, FETCH_WAIT_MS = 200, 200
ATTEMPTS, RETRY_SEC = 5, 1.0
RESUME_AFTER_SEC = 60.0
PURGE_INTERVAL_SEC = 3600.0
SNAPSHOT_OPERATOR, SNAPSHOT_SOURCE = "scene-node", 1


class Oversize(ValueError):
    """这一条太大，永远落不了库。"""


def decode_transaction_log(protocol, value: bytes) -> tuple:
    """按 ``sql_audit.TRANSACTION_LOG_COLUMNS`` 的次序取一行。"""
    entry = protocol.parse("TransactionLogEntry", value)
    if not entry.tx_id:
        raise ValueError("tx_id is 0")  # 0 做主键会让所有坏行互撞
    return (entry.tx_id, entry.timestamp, entry.tx_type, entry.from_player, entry.to_player, entry.item_uuid,
            entry.item_config_id, entry.item_quantity, entry.currency_type, entry.currency_delta, entry.balance_before,
            entry.balance_after, entry.correlation_id, entry.extra, entry.zone_id)


def decode_player_snapshot(protocol, value: bytes) -> tuple:
    """按 ``sql_audit.PLAYER_SNAPSHOT_COLUMNS`` 的次序取一行；data 存收到的原始字节，整条留着最不丢信息。"""
    if len(value) > MAX_SNAPSHOT_BYTES:
        raise Oversize(f"{len(value)} bytes do not fit the data column")
    entry = protocol.parse("PlayerSnapshotEntry", value)
    if not entry.snapshot_id or not entry.player_id:
        raise ValueError("snapshot_id or player_id is 0")
    trigger = entry.DESCRIPTOR.fields_by_name["trigger"].enum_type.values_by_number.get(entry.trigger)
    return (entry.snapshot_id, entry.player_id, entry.zone_id, entry.trigger, entry.snapshot_time,
            f"cpp:{trigger.name if trigger else entry.trigger}", SNAPSHOT_OPERATOR, value, entry.snapshot_id, SNAPSHOT_SOURCE)


class KafkaAuditSource:
    """一个审计主题的读取端。所有副本同一个消费组，分区由 Kafka 分；位点只由调用方提交。"""

    def __init__(self, brokers: str, topic: str, group: str) -> None:
        self._brokers, self._topic, self._group = brokers, topic, group
        self._consumer = self._producer = None
        self._probe = LagProbe(topic)
        DEAD_LETTERED.inc(0, group=group, cause="unprocessable")

    async def open(self) -> None:
        from aiokafka import AIOKafkaConsumer

        self._consumer = AIOKafkaConsumer(
            self._topic, bootstrap_servers=self._brokers, group_id=self._group, enable_auto_commit=False,
            auto_offset_reset="earliest",  # data_service 晚于 scene 上线时，先发出来的不能丢
            max_partition_fetch_bytes=MAX_MESSAGE_BYTES)
        self._producer = kafka_producer(self._brokers, max_request_size=MAX_MESSAGE_BYTES + (1 << 20))
        await self._consumer.start()
        await self._producer.start()

    async def fetch(self) -> list[list]:
        """各分区一段，段内按位点有序。一条也没有时至多等 ``FETCH_WAIT_MS``。"""
        batches = await self._consumer.getmany(timeout_ms=FETCH_WAIT_MS, max_records=FETCH_ROWS)
        return list(batches.values())

    async def commit(self, record) -> None:
        from aiokafka import TopicPartition

        await self._consumer.commit({TopicPartition(record.topic, record.partition): record.offset + 1})

    async def dead_letter(self, record, reason: str) -> None:
        await self._producer.send_and_wait(
            f"{self._group}-dlq", record.value, key=record.key,
            headers=dead_letter_headers(record, self._group, "unprocessable", 1, reason))
        DEAD_LETTERED.inc(group=self._group, cause="unprocessable")

    async def lag(self) -> GroupLag:
        return await self._probe.read(self._consumer)

    async def close(self) -> None:
        for client in (self._consumer, self._producer):
            if client is not None:
                await client.stop()
        self._consumer = self._producer = None


class AuditConsumer:
    """``store(rows)`` 要么整批落成，要么抛错；重复的行自己忽略。"""

    def __init__(self, name: str, source, decode, store, *, batch_rows: int, sleep=asyncio.sleep) -> None:
        self._name, self._source, self._decode, self._store = name, source, decode, store
        self._batch_rows, self._sleep = batch_rows, sleep

    async def run(self) -> None:
        """一直跑到任务被取消。连不上 Kafka、库写不进去都不影响 data_service 别的接口。"""
        while True:
            try:
                try:
                    await self._source.open()
                    metrics.CONSUMER_UP.set(1, consumer=self._name)
                    await self._consume()
                finally:
                    metrics.CONSUMER_UP.set(0, consumer=self._name)
                    await self._source.close()
            except Exception as error:
                logger.error("[audit] %s STOPPED, offsets are not committed; resuming from the last commit in %.0fs: %r",
                             self._name, RESUME_AFTER_SEC, error)
            await self._sleep(RESUME_AFTER_SEC)

    async def _consume(self) -> None:
        probe_at = 0.0
        while True:
            for records in await self._source.fetch():
                for start in range(0, len(records), self._batch_rows):
                    await self.take(records[start:start + self._batch_rows])
            if time.monotonic() >= probe_at:
                probe_at = time.monotonic() + LAG_PROBE_SEC
                await self._report_lag()

    async def take(self, records: list) -> None:
        """一个分区里连续的一段：坏消息进死信，好的落库，都成了才提交到最后一条。"""
        rows = []
        for record in records:
            try:
                rows.append(self._decode(record.value or b""))
            except (DecodeError, ValueError) as error:
                self._count("oversize" if isinstance(error, Oversize) else
                            "decode_error" if isinstance(error, DecodeError) else "invalid")
                logger.error("[audit] %s unusable message goes to the dead-letter topic partition=%d offset=%d: %r",
                             self._name, record.partition, record.offset, error)
                await self._retry(self._source.dead_letter, record, repr(error))
        if rows:
            await self._retry(self._flush, rows)
            self._count("inserted", len(rows))
        try:
            await self._source.commit(records[-1])
        except Exception as error:  # 行已经在库里；再均衡、断线只会让它重放一次，由主键忽略
            logger.warning("[audit] %s commit failed partition=%d offset=%d: %r",
                           self._name, records[-1].partition, records[-1].offset, error)

    def _count(self, outcome: str, amount: int = 1) -> None:
        metrics.CONSUMER_MESSAGES.inc(amount, consumer=self._name, outcome=outcome)

    async def _flush(self, rows: list) -> None:
        started, result = time.monotonic(), "error"
        try:
            await self._store(rows)
            result = "ok"
        finally:
            metrics.CONSUMER_FLUSH_SECONDS.observe(time.monotonic() - started, consumer=self._name, result=result)
            if result == "error":
                self._count("db_error")

    async def _retry(self, call, *args) -> None:
        for attempt in range(1, ATTEMPTS + 1):
            try:
                await call(*args)
                return
            except Exception as error:
                logger.error("[audit] %s write failed (attempt %d/%d): %r", self._name, attempt, ATTEMPTS, error)
                if attempt == ATTEMPTS:
                    raise
            await self._sleep(RETRY_SEC)

    async def _report_lag(self) -> None:
        try:
            lag = await self._source.lag()
        except Exception as error:
            metrics.CONSUMER_LAG_PROBE.inc(consumer=self._name, result="error")
            logger.warning("[audit] %s lag probe failed: %r", self._name, error)
            return
        metrics.CONSUMER_LAG_PROBE.inc(consumer=self._name, result="ok")
        metrics.CONSUMER_LAG.set(lag.total, consumer=self._name)
        metrics.CONSUMER_LAG_MAX.set(lag.largest, consumer=self._name)
        metrics.CONSUMER_RETENTION_GAP.set(lag.lost, consumer=self._name)
        metrics.CONSUMER_STALL.set(lag.stalled_sec, consumer=self._name)
        if lag.lost:
            logger.error("[audit] %s AUDIT DATA LOST: retention deleted %d messages before they were stored", self._name, lag.lost)


async def run_audit_retention(store, *, snapshot_days: int, transaction_log_days: int) -> None:
    """定期删过期的快照与流水。每个副本都跑，错开起步；失败只影响这一轮，过期行下一轮还在。"""
    tables = (("player_snapshot", snapshot_days), ("transaction_log", transaction_log_days))
    for table, days in tables:
        metrics.RETENTION_MAX_AGE.set(days * 86_400, table=table)
    await asyncio.sleep(random.uniform(0, PURGE_INTERVAL_SEC))
    while True:
        for table, days in tables:
            try:
                now = int(time.time())
                deleted, behind = await store.purge_expired_audit(table, now - days * 86_400)
                logger.info("[audit] retention %s deleted=%d", table, deleted)
                if behind:
                    logger.warning("[audit] retention %s hit the budget of this round, expired rows are left over", table)
                oldest = await store.oldest_audit_time(table)
                metrics.RETENTION_OLDEST.set(max(0, now - (now if oldest is None else oldest)), table=table)
            except Exception:
                metrics.RETENTION_FAILURES.inc(table=table)
                logger.exception("[audit] retention %s failed, the next round retries", table)
        await asyncio.sleep(PURGE_INTERVAL_SEC)
