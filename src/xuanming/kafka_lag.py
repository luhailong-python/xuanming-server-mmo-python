"""消费组积压的探测（对齐 Go shared/kafkautil/group_lag_probe.go）。按整个主题问 broker，各副本读到同一个数，告警取 max。"""

import asyncio
import time
from collections.abc import Callable
from typing import NamedTuple

LAG_PROBE_SEC = 30.0


class GroupLag(NamedTuple):
    total: int = 0  # 还没消费的条数
    largest: int = 0  # 差得最多的那个分区差多少
    lost: int = 0  # 没等到消费就被保留期删掉的条数
    stalled_sec: float = 0.0  # 有积压的分区里，已提交位点最久多久没动过


class LagProbe:
    def __init__(self, topic: str, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._topic, self._clock = topic, clock
        self._moved: dict[object, tuple[int, float]] = {}  # 分区 -> (已提交位点, 从什么时候起没动过)

    async def read(self, consumer) -> GroupLag:
        from aiokafka import TopicPartition

        partitions = [TopicPartition(self._topic, number) for number in consumer.partitions_for_topic(self._topic) or ()]
        if not partitions:
            return GroupLag()
        begin, end = await asyncio.gather(consumer.beginning_offsets(partitions), consumer.end_offsets(partitions))
        committed = await asyncio.gather(*map(consumer.committed, partitions))
        now, lag = self._clock(), GroupLag()
        for partition, offset in zip(partitions, committed):
            offset = begin[partition] if offset is None else offset  # 从没提交过的从最早一条读起
            behind = end[partition] - max(begin[partition], offset)
            seen, since = self._moved.get(partition, (offset, now))
            since = since if behind > 0 and seen == offset else now
            self._moved[partition] = offset, since
            lag = GroupLag(lag.total + behind, max(lag.largest, behind), lag.lost + max(0, begin[partition] - offset),
                           max(lag.stalled_sec, now - since))
        return lag
