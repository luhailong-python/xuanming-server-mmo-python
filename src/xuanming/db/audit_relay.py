"""审计发件箱的转发循环（对齐 Go ``internal/auditoutbox``）。

``player_audit_outbox`` 里的行和存档同一个事务提交，``audit_outbox_written=True`` 之后 scene 就不再留底，所以这里必须投出去：
读一批 → 投 Kafka（全副本确认）→ 按主键删掉投成的。至少一次：删除失败、进程退出、换副本接手都会重投，
由消费端按 ``tx_id`` / ``snapshot_guid`` 去重。

投不成的行留在表里，扫描越过它们接着投后面的，过一会儿再从头扫。一个分区没有 leader 时，等着的只有落在它上面的行。
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
import zlib
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field

from ..cluster import kafka_producer
from . import metrics
from .model import AUDIT_KIND_PLAYER_SNAPSHOT, AUDIT_KIND_TRANSACTION_LOG, AUDIT_OUTBOX_SHARDS, storage_db_name
from .sql_store import _acquire_connection

logger = logging.getLogger(__name__)

# 一次读、一次投的行数：流水一行一两百字节，快照一行可到 4 MiB。
BATCH_ROWS = {AUDIT_KIND_TRANSACTION_LOG: 500, AUDIT_KIND_PLAYER_SNAPSHOT: 8}
# 一行最多多大：topic 的消息上限减去消息头。更大的投多少次都会被拒，不拿去试，免得把它的分区算成坏的。
MAX_ROW_BYTES = {AUDIT_KIND_TRANSACTION_LOG: (1 << 20) - 1024, AUDIT_KIND_PLAYER_SNAPSHOT: (16 << 20) - 1024}
MAX_BATCHES_PER_UNIT = 20       # 积压多的片不独占一轮
INTERVAL_SEC = 1.0
PRODUCE_TIMEOUT_SEC = 5.0       # 投的时候还钉着持锁的那条连接
PARTITION_RETRY_SEC = 30.0      # 投不动的分区过这么久再试
UNIT_TIMEOUT_SEC = 60.0
BACKOFF_MIN_SEC, BACKOFF_MAX_SEC = 1.0, 30.0
# created_ms 是写入方取的墙钟，提交之后行才可见：游标永远停在「现在 − 余量」之前，再定期从头扫一遍兜底。
VISIBILITY_MARGIN_MS = 120_000
FULL_SCAN_MS = 600_000
REJECTED_RETRY_MS = 30_000      # 有行没投成时，提前到这么久之后就从头扫

_KIND_NAMES = {AUDIT_KIND_TRANSACTION_LOG: "transaction_log", AUDIT_KIND_PLAYER_SNAPSHOT: "player_snapshot"}

_COLUMNS = "SELECT created_ms,player_id,record_id,payload FROM player_audit_outbox WHERE shard=%s AND kind=%s"
_ORDER = " ORDER BY created_ms,player_id,record_id LIMIT %s"
SQL_READ = f"{_COLUMNS} AND created_ms>=%s{_ORDER}"
# 不写行比较：它的区间推导各版本 MySQL / TiDB 不一致，展开式两边都只扫区间。
SQL_READ_AFTER = (f"{_COLUMNS} AND created_ms>=%s AND (created_ms>%s OR player_id>%s OR "
                  f"(player_id=%s AND record_id>%s)){_ORDER}")
SQL_PROBE = "SELECT 1 FROM player_audit_outbox WHERE shard=%s AND kind=%s AND created_ms>=%s LIMIT 1"
SQL_DELETE = "DELETE FROM player_audit_outbox WHERE shard=%s AND kind=%s AND (created_ms,player_id,record_id) IN ({})"


class ProduceFailed(RuntimeError):
    """这一批一行都没投成，多半是 Kafka 整体不可用：整轮停下退避，不在每个片上各撞一次超时。"""


class PartitionDown(RuntimeError):
    """这一行该去的分区此刻投不动，别的分区照投。"""


@dataclass(slots=True)
class _Scan:
    """一个（存档库, 片, 种类）扫到哪儿了。"""

    rescan_at: int  # 到这一刻就从头再扫
    start: int = 0  # 下一轮从这个 created_ms 读起
    rejected: list[int] = field(default_factory=list)  # 这一遍里没投成的行的 created_ms
    reported: bool = False  # 这一遍里已经为逐行拒收打过日志


class AuditRelay:
    """工作单位是（存档库, 片）。``owned`` 给出此刻分给本副本的单位，None 是全部。

    归属只省重复劳动：成员表刚变时两个副本会短暂扫到同一片，由每片的命名锁挡住同时投。
    """

    def __init__(self, pools: Mapping[int, object],
                 produce: Callable[[int, Sequence[tuple]], Awaitable[list]],
                 *, owned: Callable[[], Awaitable[Collection[tuple[int, int]] | None]] | None = None,
                 clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000) -> None:
        self._pools, self._produce, self._owned, self._clock_ms = pools, produce, owned, clock_ms
        self._units = [(storage, shard) for storage in sorted(pools) for shard in range(AUDIT_OUTBOX_SHARDS)]
        self._next = 0                                       # 下一轮从第几个单位起
        self._scans: dict[tuple[int, int, int], _Scan] = {}  # 存档库、片、记录种类
        self._oldest: dict[int, int] = {}                    # 这一轮每种记录读到的最老一行
        self._forwarded = 0                                  # 这一轮投成并删掉的行数
        self._stage = "read"                                 # 正在对库做的事，出错时按它计数

    async def run(self) -> None:
        backoff = 0.0
        metrics.RELAY_ENABLED.set(1)
        metrics.RELAY_UNITS.set(len(self._units))
        metrics.RELAY_LOOP.mark()
        while True:
            self._forwarded = 0
            try:
                more = await self.run_pass()
                backoff, delay = 0.0, 0.0 if more else INTERVAL_SEC
            except Exception as error:
                # 这一轮投出过行，坏的就只是个别分区：从头退避，别的行不跟着越等越久
                backoff = BACKOFF_MIN_SEC if self._forwarded else min(max(backoff * 2, BACKOFF_MIN_SEC), BACKOFF_MAX_SEC)
                delay = backoff * random.uniform(0.5, 1.0)
                logger.error("[audit_outbox] Relay backs off %.1fs: %r", delay, error)
            metrics.RELAY_LOOP.mark()
            await asyncio.sleep(delay)

    async def run_pass(self) -> bool:
        """分到的单位转发一轮，返回还有没有积压。投递整体失败时抛错，下一轮从后一个单位起，投不动的那片不挡住别的。"""
        owned = None if self._owned is None else await self._owned()  # 可能要读 etcd，所以赶在占用库连接之前
        units = self._units if owned is None else [unit for unit in self._units if unit in owned]
        metrics.RELAY_OWNED_UNITS.set(len(units))
        # 分走的单位忘掉扫到哪儿：以后再分回来要从头扫，那边没投成的行才不会漏
        mine = set(units)
        self._scans = {key: scan for key, scan in self._scans.items() if key[:2] in mine}
        more, broken = False, set()
        first, self._next = self._next, 0
        try:
            for offset in range(len(units)):
                at = (first + offset) % len(units)
                storage, shard = units[at]
                if storage in broken:
                    continue
                self._stage = "read"
                try:
                    more |= await self._relay_unit(storage, shard)
                except ProduceFailed:
                    metrics.RELAY_ERRORS.inc(stage="produce")
                    self._next = at + 1
                    raise
                except Exception as error:
                    metrics.RELAY_ERRORS.inc(stage=self._stage)
                    broken.add(storage)
                    logger.error("[audit_outbox] Relay skips storage %d for the rest of this pass: stage=%s: %r",
                                 storage, self._stage, error)
        finally:
            self._report_backlog()
        return more

    def _report_backlog(self) -> None:
        now, waiting = self._clock_ms(), 0
        for (_, _, kind), scan in self._scans.items():
            if scan.rejected:
                waiting += len(scan.rejected)
                self._oldest[kind] = min(self._oldest.get(kind, now), min(scan.rejected))
        metrics.PARKED_ROWS.set(waiting)
        for kind, name in _KIND_NAMES.items():
            metrics.AUDIT_OLDEST_AGE.set(max(0, now - self._oldest.get(kind, now)) / 1000, kind=name)
        self._oldest.clear()

    def _scan(self, storage: int, shard: int, kind: int) -> _Scan:
        now, key = self._clock_ms(), (storage, shard, kind)
        scan = self._scans.get(key)
        if scan is None or now >= scan.rescan_at:
            scan = self._scans[key] = _Scan(now + FULL_SCAN_MS)
        return scan

    async def _relay_unit(self, storage: int, shard: int) -> bool:
        async with _acquire_connection(self._pools[storage], sql_timeout_sec=UNIT_TIMEOUT_SEC) as conn, \
                conn.cursor() as cursor:
            due = []
            for kind in BATCH_ROWS:  # 绝大多数片绝大多数时候是空的，探测为空就不取锁
                await cursor.execute(SQL_PROBE, (shard, kind, self._scan(storage, shard, kind).start))
                if await cursor.fetchone() is not None:
                    due.append(kind)
            if not due:
                return False
            lock = f"db_audit_outbox.{shard:02d}.{storage_db_name(storage)}"[:64]
            await cursor.execute("SELECT GET_LOCK(%s, 0)", (lock,))
            if (await cursor.fetchone())[0] != 1:
                return False  # 别的副本正在投这一片
            more = False
            for kind in due:
                more |= await self._forward(cursor, storage, shard, kind)
            # 出错时不走到这里：连接会被丢弃，锁随会话结束由服务端放掉。
            await cursor.execute("SELECT RELEASE_LOCK(%s)", (lock,))
            await cursor.fetchone()
            return more

    async def _forward(self, cursor, storage: int, shard: int, kind: int) -> bool:
        scan, limit = self._scan(storage, shard, kind), BATCH_ROWS[kind]
        scan.rejected = [created for created in scan.rejected if created < scan.start]  # 其余的这一轮还会读到
        after, more = None, True
        for _ in range(MAX_BATCHES_PER_UNIT):
            if after is None:
                await cursor.execute(SQL_READ, (shard, kind, scan.start, limit))
            else:
                created, player, record = after
                await cursor.execute(SQL_READ_AFTER, (shard, kind, created, created, player, player, record, limit))
            rows = await cursor.fetchall()
            if rows:
                after = rows[-1][:3]
                self._oldest[kind] = min(rows[0][0], self._oldest.get(kind, rows[0][0]))
                errors = await self._produce(kind, rows)
                await self._delete(cursor, shard, kind, [row[:3] for row, error in zip(rows, errors) if error is None])
                failed = [(row[0], error) for row, error in zip(rows, errors) if error is not None]
                if failed:
                    self._pass_over(scan, failed, f"storage={storage} shard={shard} kind={kind}")
            if len(rows) < limit:
                more = False
                break
        visible = max(0, self._clock_ms() - VISIBILITY_MARGIN_MS)
        scan.start = max(scan.start, min(after[0], visible) if more else visible)
        return more

    async def _delete(self, cursor, shard: int, kind: int, acked: list[tuple]) -> None:
        if not acked:
            return
        self._stage = "delete"
        await cursor.execute(SQL_DELETE.format(",".join(["(%s,%s,%s)"] * len(acked))),
                             (shard, kind, *(value for key in acked for value in key)))
        self._stage = "read"
        self._forwarded += len(acked)
        metrics.AUDIT_FORWARDED.inc(len(acked), kind=_KIND_NAMES[kind])

    def _pass_over(self, scan: _Scan, failed: list[tuple[int, Exception]], where: str) -> None:
        """没投成的行留在表里：记下它们，到点从头再扫。"""
        metrics.RELAY_ERRORS.inc(stage="produce")
        scan.rejected += [created for created, _ in failed]
        scan.rescan_at = min(scan.rescan_at, self._clock_ms() + REJECTED_RETRY_MS)
        refused = [error for _, error in failed if not isinstance(error, PartitionDown)]  # 坏分区由生产者那边报一次
        if refused and not scan.reported:
            scan.reported = True
            logger.error("[audit_outbox] Kafka rejected %d rows one by one: %s: %r", len(refused), where, refused[0])


class KafkaAuditProducer:
    """两个审计 topic 的生产者。topic 由 data_service / 部署脚本按分区契约预建，这里不建。

    第一次投的时候才连：Kafka 不可用不能挡住存档服务启动，审计行留在发件箱里等它恢复。
    投不动的分区记下来，``PARTITION_RETRY_SEC`` 之内不再碰它：每碰一次都要等满超时，好分区上的行会跟着等。
    """

    def __init__(self, brokers: str, generation: int, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._brokers, self._clock = brokers, clock
        self._topics = {AUDIT_KIND_TRANSACTION_LOG: f"transaction_log_topic_g{generation}",
                        AUDIT_KIND_PLAYER_SNAPSHOT: f"player_snapshot_topic_g{generation}"}
        self._producer = None
        self._retry_at: dict[tuple[str, int], float] = {}  # (topic, 投不动的分区) -> 什么时候再试

    async def _connect(self) -> None:
        producer = kafka_producer(self._brokers, max_request_size=16 << 20)
        try:
            await producer.start()
        except BaseException:
            await producer.stop()
            raise
        self._producer = producer

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()

    async def __call__(self, kind: int, rows: Sequence[tuple]) -> list:
        """返回与 ``rows`` 对齐的结果：None = 全副本确认，否则是那一行的错误。整批投不动时抛 ``ProduceFailed``。"""
        topic, limit = self._topics[kind], MAX_ROW_BYTES[kind]
        try:
            async with asyncio.timeout(PRODUCE_TIMEOUT_SEC):
                if self._producer is None:
                    await self._connect()
                partitions = await self._producer.partitions_for(topic)
        except Exception as error:
            raise ProduceFailed(f"Kafka is not reachable: {error!r}") from error
        now = self._clock()
        down = {partition for partition in partitions if self._retry_at.get((topic, partition), 0) > now}
        if len(down) == len(partitions):
            raise ProduceFailed(f"no partition of {topic} accepts writes")
        broken: dict[int, Exception] = {}  # 这一批里才发现投不动的分区

        async def send(player_id: int, payload: bytes) -> None:
            if len(payload) > limit:
                raise ValueError(f"a row of {len(payload)} bytes is over the limit of {limit}")
            key = str(player_id).encode()
            partition = crc32_partition(key, partitions)
            if partition in down:
                raise PartitionDown(f"partition {partition} of {topic} does not accept writes")
            try:
                async with asyncio.timeout(PRODUCE_TIMEOUT_SEC):
                    await self._producer.send_and_wait(topic, bytes(payload), key=key, partition=partition)
            except Exception as error:
                broken.setdefault(partition, error)
                raise PartitionDown(f"partition {partition} of {topic} does not accept writes") from error

        errors = await asyncio.gather(*(send(player, payload) for _, player, _, payload in rows), return_exceptions=True)
        for partition, error in broken.items():
            self._retry_at[topic, partition] = self._clock() + PARTITION_RETRY_SEC
            logger.error("[audit_outbox] Kafka partition %d of %s does not accept writes, its rows wait %.0fs: %r",
                         partition, topic, PARTITION_RETRY_SEC, error)
        if broken and None not in errors:
            raise ProduceFailed(f"none of {len(rows)} rows for {topic} was accepted") from next(iter(broken.values()))
        return errors


def crc32_partition(key: bytes, partitions: Iterable[int]) -> int:
    """同 librdkafka 与 Go 版：同一玩家的流水不管从哪一版投出来都落同一个分区。"""
    ordered = sorted(partitions)
    return ordered[zlib.crc32(key) % len(ordered)]
