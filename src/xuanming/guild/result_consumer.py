"""消费 match 发件箱发出的对局结果（主题 match-results，key 是 battle_id），把和帮会有关的交给结算。

至少一次：处理完才提交位点，重复的由结算自己的去重行挡住。处理失败的那条退回原位点、过一会儿再来，期间只停它所在的
分区；解不开的、失败满 20 次的，带着原件转进死信主题再往下走，由人修好原因后重放。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Protocol as TypingProtocol

from google.protobuf.message import DecodeError, Message

from ..cluster import CONSUMER_RETRIES, DEAD_LETTERED, KafkaCommands, dead_letter_headers
from ..kafka_lag import LAG_PROBE_SEC, GroupLag, LagProbe
from ..protocol import Protocol
from . import metrics
from .model import BATTLE_ACTIVITY_KIND_GUILD_TRIAL, BATTLE_ACTIVITY_KIND_GUILD_WAR, MATCH_MODE_JIANGHU_DUEL

logger = logging.getLogger(__name__)

RESULT_GROUP = "guild-trial"  # 所有副本同一个组，一条结果只归一个副本
DEAD_LETTER_TOPIC = f"{RESULT_GROUP}-dlq"
MAX_ATTEMPTS = 20
MAX_BACKOFF_SEC = 30.0
HANDLE_TIMEOUT_SEC = 30.0
REOPEN_DELAY_SEC = 30.0


class ResultSource(TypingProtocol):
    """match-results 的读取端。`record` 是 aiokafka 的 ConsumerRecord。"""

    async def open(self) -> None: ...
    async def next(self): ...

    async def commit(self, record) -> None:
        """这条处理完了，位点越过它。"""
        ...

    def retry_later(self, record, delay_sec: float) -> None:
        """这条还没处理成：过 `delay_sec` 秒再从它读起，期间不读它所在的分区。"""
        ...

    async def dead_letter(self, record, cause: str, attempts: int, reason: str) -> None: ...
    async def lag(self) -> GroupLag: ...
    async def close(self) -> None: ...


class KafkaResultSource:
    """位点手动提交；死信借命令生产者那条连接写。"""

    def __init__(self, brokers: str, topic: str, commands: KafkaCommands) -> None:
        self._brokers = brokers
        self._topic = topic
        self._commands = commands
        self._consumer = None
        self._probe = LagProbe(topic)

    async def open(self) -> None:
        from aiokafka import AIOKafkaConsumer

        self._consumer = AIOKafkaConsumer(
            self._topic,
            bootstrap_servers=self._brokers,
            group_id=RESULT_GROUP,
            enable_auto_commit=False,
            auto_offset_reset="earliest",  # 帮会晚于 match 上线时，已经发出的结果不能丢
        )
        await self._consumer.start()

    async def next(self):
        return await self._consumer.getone()

    @staticmethod
    def _partition(record):
        from aiokafka import TopicPartition

        return TopicPartition(record.topic, record.partition)

    async def commit(self, record) -> None:
        await self._consumer.commit({self._partition(record): record.offset + 1})

    def retry_later(self, record, delay_sec: float) -> None:
        consumer, partition = self._consumer, self._partition(record)

        def resume() -> None:
            if partition in consumer.assignment():
                consumer.resume(partition)

        if partition in consumer.assignment():  # 再均衡走了的分区，由新的属主从已提交的位点重读
            consumer.seek(partition, record.offset)
            consumer.pause(partition)
            asyncio.get_running_loop().call_later(delay_sec, resume)

    async def dead_letter(self, record, cause: str, attempts: int, reason: str) -> None:
        await self._commands.producer.send_and_wait(
            DEAD_LETTER_TOPIC,
            record.value,
            key=record.key,
            headers=dead_letter_headers(record, RESULT_GROUP, cause, attempts, reason),
        )
        DEAD_LETTERED.inc(group=RESULT_GROUP, cause=cause)

    async def lag(self) -> GroupLag:
        return await self._probe.read(self._consumer)

    async def close(self) -> None:
        """没连上的也要停，它手上可能已经有连接。"""
        consumer, self._consumer = self._consumer, None
        if consumer is not None:
            await consumer.stop()


def concerns_guild(event: Message) -> bool:
    """同道历练、全天帮战，以及双方分属两个帮的生死状；其余对局只越过，不处理。"""
    if event.activity_context.kind in (BATTLE_ACTIVITY_KIND_GUILD_TRIAL, BATTLE_ACTIVITY_KIND_GUILD_WAR):
        return True
    duel_guilds = {event.jianghu_duel_context.side_a_guild_id, event.jianghu_duel_context.side_b_guild_id} - {0}
    return event.match_mode == MATCH_MODE_JIANGHU_DUEL and len(duel_guilds) == 2


class BattleResultConsumer:
    def __init__(
        self,
        protocol: Protocol,
        source: ResultSource,
        handle: Callable[[Message], Awaitable[object]],
        *,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._protocol = protocol
        self._source = source
        self._handle = handle
        self._sleep = sleep
        self._failing: dict[int, tuple[int, int]] = {}  # 分区 -> (卡住的位点, 已失败次数)

    async def run(self) -> None:
        """一直跑到任务被取消。连不上、读不动都重新连：结果留在主题里，连上之后接着补，不挡帮会节点启动。"""
        for cause in ("unprocessable", "exhausted"):
            DEAD_LETTERED.inc(0, group=RESULT_GROUP, cause=cause)
        for stage in ("handle", "dead_letter", "commit"):
            CONSUMER_RETRIES.inc(0, group=RESULT_GROUP, stage=stage)
        while True:
            probe = None
            try:
                await self._source.open()
                logger.info("guild battle result consumer started group=%s", RESULT_GROUP)
                probe = asyncio.create_task(self._watch_lag())
                while True:
                    await self._take(await self._source.next())
            except Exception:
                logger.exception("guild battle result consumer interrupted, reopening")
            finally:
                if probe is not None:
                    probe.cancel()
                    await asyncio.gather(probe, return_exceptions=True)
                await self._source.close()
            await self._sleep(REOPEN_DELAY_SEC)

    async def _watch_lag(self) -> None:
        while True:
            try:
                lag = await self._source.lag()
            except Exception as error:
                metrics.RESULT_LAG_PROBE.inc(result="error")
                logger.warning("guild battle result lag probe failed: %r", error)
            else:
                metrics.RESULT_LAG_PROBE.inc(result="ok")
                metrics.RESULT_RETENTION_GAP.set(lag.lost)
                metrics.RESULT_COMMIT_STALL.set(lag.stalled_sec)
            await asyncio.sleep(LAG_PROBE_SEC)

    async def _take(self, record) -> None:
        """处理一条：成了、与帮会无关、或者进了死信，就提交；否则退回去等下一次。"""
        cause, error = "exhausted", None
        try:
            event = self._protocol.parse("contracts.kafka.BattleResultEvent", record.value or b"")
        except DecodeError as exc:
            cause, error = "unprocessable", exc
        else:
            if concerns_guild(event):
                try:
                    async with asyncio.timeout(HANDLE_TIMEOUT_SEC):
                        await self._handle(event)
                except Exception as exc:
                    error = exc
        if error is not None and not await self._buried(record, cause, error):
            return
        self._failing.pop(record.partition, None)
        try:
            await self._source.commit(record)
        except Exception as exc:
            # 位点没提交上只会重放：下一次提交会盖过它，在那之前崩溃就从这里重来，由去重行挡住。
            CONSUMER_RETRIES.inc(group=RESULT_GROUP, stage="commit")
            logger.warning(
                "guild battle result commit failed partition=%d offset=%d err=%r", record.partition, record.offset, exc
            )

    async def _buried(self, record, cause: str, error: Exception) -> bool:
        """不用再试的写进死信，返回 True；还能再试的（死信没写进去也算）退回去过一会儿再来，返回 False。"""
        offset, attempts = self._failing.get(record.partition, (record.offset, 0))
        attempts = attempts + 1 if offset == record.offset else 1
        self._failing[record.partition] = (record.offset, attempts)
        logger.error(
            "guild battle result not settled partition=%d offset=%d attempt=%d cause=%s",
            record.partition,
            record.offset,
            attempts,
            cause,
            exc_info=error,
        )
        if cause == "unprocessable" or attempts >= MAX_ATTEMPTS:
            try:
                await self._source.dead_letter(record, cause, attempts, repr(error))
                return True
            except Exception:
                CONSUMER_RETRIES.inc(group=RESULT_GROUP, stage="dead_letter")
                logger.exception("guild battle result dead letter write failed, record stays in place")
        CONSUMER_RETRIES.inc(group=RESULT_GROUP, stage="handle")
        self._source.retry_later(record, min(2.0 ** (attempts - 1), MAX_BACKOFF_SEC))
        return False
