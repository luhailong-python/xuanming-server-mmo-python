"""独占号段分配与 C++ MixGuid 打散。"""

import asyncio
import logging
import sqlite3
from contextlib import closing

logger = logging.getLogger(__name__)

MASK = (1 << 63) - 1


def mix_guid(value: int) -> int:
    value &= MASK
    value ^= value >> 30
    value = value * 0xBF58476D1CE4E5B9 & MASK
    value ^= value >> 27
    value = value * 0x94D049BB133111EB & MASK
    return value ^ (value >> 31)


# 发号计数器 63 位：[地域 6][时间 33，秒][序号 24]，与 Go idissuer 同一布局。发过的 id 永久有效，所以上线后改不了
# （docs/design/launch-irreversible-parameters.md 2.1、2.2）。
ID_TIME_BITS, ID_SEQ_BITS = 33, 24
MAX_ID_REGION = 63
ID_EPOCH_UNIX = 1_767_225_600  # 2026-01-01 00:00:00 UTC


def reserve_ids(next_id: int, step: int, region: int, now_s: int) -> tuple[int, int]:
    """下一段 [lo, hi)：从「已记下的位置、本地域的起点、当前时间的下限」里最大的一个开始。

    各地域靠最高 6 位互不相交；有时间下限，库从备份恢复、记录退回去之后，新号仍在发过的号之上。
    """
    base = region << ID_TIME_BITS + ID_SEQ_BITS
    seconds = now_s - ID_EPOCH_UNIX
    if not 0 < seconds < 1 << ID_TIME_BITS:
        logger.error("[id-issuer] clock %d is outside the representable range, time floor not applied", now_s)
        seconds = 0  # 坏时钟不能挡住发号，记录仍然保证唯一
    lo = max(next_id, base | seconds << ID_SEQ_BITS, 1)
    if lo + step > base + (1 << ID_TIME_BITS + ID_SEQ_BITS):
        raise OverflowError(f"id counter {lo} is past the range of region {region}")
    return lo, lo + step


# 后台分工的片数。TiDB 上按玩家分区的表正好一片一个分区，`work_shard` 列也按它取模。
# 上线后改不了（docs/design/launch-irreversible-parameters.md 1.13）。
WORK_SHARDS = 64


def work_shard(entity_id: int) -> int:
    """建行时写进 `work_shard` 列的片号，之后不变。id 是发号器打散过的，直接取模就均匀。"""
    return entity_id % WORK_SHARDS


def work_shard_filter(column: str, owned=None) -> tuple[str, tuple[int, ...]]:
    """按片号列扫描的条件与实参。`owned` 为 None 表示全部片。

    片号列是索引的首列，所以全部片都要扫时也逐个列出片号：不给首列的等值，那条索引用不上。
    """
    shards = tuple(range(WORK_SHARDS)) if owned is None else tuple(sorted(owned))
    if not shards:
        return "1=0", ()
    return f"{column} IN ({','.join(['%s'] * len(shards))})", shards


def mod_shard_filter(column: str, owned=None) -> tuple[str, tuple[int, ...]]:
    """同上，给没有片号列的表：按 `column` 现取模。用不上索引，所以全部片都要扫时不加条件。"""
    return ("1=1", ()) if owned is None else work_shard_filter(f"MOD({column},{WORK_SHARDS})", owned)


class IdSegments:
    def __init__(self, reserve, *, size=256) -> None:
        self.reserve = reserve
        self.size = size
        self._next = self._end = 0
        self._lock = asyncio.Lock()

    async def __call__(self) -> int:
        async with self._lock:
            if self._next == self._end:
                first, end = await self.reserve(self.size)
                if not 0 < first < end <= MASK + 1:
                    raise RuntimeError("发号服务返回无效号段")
                self._next, self._end = first, end
            value = mix_guid(self._next)
            self._next += 1
            return value

    @classmethod
    def remote(cls, protocol, call, tag: str):
        async def reserve(size):
            request = protocol.message("data_service.AllocateIdSegmentRequest", biz_tag=tag, step=size)
            raw = await call("/data_service.DataService/AllocateIdSegment", request.SerializeToString())
            response = protocol.parse("data_service.AllocateIdSegmentResponse", raw)
            if response.error_code:
                raise RuntimeError(f"发号服务拒绝 {tag} 号段")
            return response.lo, response.hi

        return cls(reserve)

    @classmethod
    def local(cls, database, tag: str):
        async def reserve(size):
            return await asyncio.to_thread(_reserve_local, database, tag, size)

        return cls(reserve)


def _reserve_local(database, tag: str, size: int):
    with closing(sqlite3.connect(database, timeout=10, isolation_level=None)) as connection, connection:
        connection.execute("CREATE TABLE IF NOT EXISTS local_id_segment (tag TEXT PRIMARY KEY, next TEXT NOT NULL)")
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute("SELECT next FROM local_id_segment WHERE tag = ?", (tag,)).fetchone()
        start = int(row[0]) if row else 1
        end = start + size
        if end > MASK + 1:
            raise RuntimeError("本地号段已耗尽")
        connection.execute(
            "INSERT INTO local_id_segment VALUES (?, ?) ON CONFLICT(tag) DO UPDATE SET next=excluded.next",
            (tag, str(end)),
        )
        return start, end
