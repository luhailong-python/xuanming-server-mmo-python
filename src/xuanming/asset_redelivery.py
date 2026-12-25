"""资产指令重投的公共部分：按片分工、离线停放、落地唤醒、自动放弃的判据（对齐 Go shared/workshard、assetop、assetopwake）。

分工与唤醒只影响快慢：一片没人做、两个副本都做、唤醒丢了，都只是晚一点或多查一次；同一行由谁投靠租约互斥。
"""

from __future__ import annotations

import asyncio
import logging
import math
import random
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Hashable
from contextlib import asynccontextmanager

from .data.asset_ledger import UINT64_MAX, classify, find_stream, valid
from .data.id_segments import WORK_SHARDS
from .metrics import Gauge

logger = logging.getLogger(__name__)

PARK_AFTER_ATTEMPTS = 5
PARK_MS = 30 * 60_000

# 自动放弃：指令挂到这么久仍没有结局才考虑；距最后一次可能的发送也要隔这么久，路上才不会还有请求。
ABANDON_AFTER_MS = 180 * 86_400_000
ABANDON_SEND_GAP_MS = 3_600_000
ABANDON_INTERVAL_SEC = 3_600.0
ABANDON_PAGE_SIZE = 200

MEMBERS_REFRESH_SEC = 5.0
MEMBERS_STALE_SEC = 30.0
MEMBERS_TIMEOUT_SEC = 3.0

WAKE_POLL_SEC = 1.0
WAKE_CONCURRENCY = 4  # 满了直接丢，不排队：越排越旧，没用
WAKE_DEDUP_SEC = 5  # 场景 5 秒内的重复落地也只发一次
WAKE_MAX_ROWS = 32  # 一家服务占两条流，每条至多 16 笔没了结
WAKE_BUDGET_SEC = 10.0
WAKE_RETRY_MAX_SEC = 30.0
_WAKE_SUBSCRIBED = Gauge(
    "assetop_wake_subscribed_shards",
    "Landing wakeup shards this replica has confirmed subscriptions to (0..64, sharded by player_id); the stable replicas should add "
    "up to 64.", ("service",))


def next_retry_ms(
    now_ms: int, attempts: int, base_ms: int, max_ms: int, rnd: Callable[[], float], *, can_park: bool
) -> int:
    """下一次重投的时刻：指数退避，投过几次玩家仍不在线就改成停放半小时；都带 ±20% 抖动，免得一批行挤在一刻重来。

    ``can_park``：玩家此刻没有位置，而且他上线时有落地唤醒把这一行提前。没接唤醒就不能停放，否则他上线后要白等半小时。
    """
    delay = PARK_MS if can_park and attempts >= PARK_AFTER_ATTEMPTS else min(base_ms << min(attempts, 16), max_ms)
    return now_ms + int(delay * (0.8 + 0.4 * rnd()))


async def scene_never_saw(op, now_ms: int, read_ledger: Callable[[int], Awaitable[tuple]]) -> bool:
    """证明场景没处理过这条指令、今后也不会再收到。调用方要持着这一行的租约：别人发不出请求，结论才作数。

    ``read_ledger`` 回 (已落库的账本, 写权行是否已释放)，两样要出自同一次读。
    """
    if not op.last_send_ms:  # 没有记录，不算证据
        return False
    if op.created_ms >= now_ms - ABANDON_AFTER_MS or now_ms - op.last_send_ms < ABANDON_SEND_GAP_MS:
        return False
    ledger, released = await read_ledger(op.player_id)
    # 还有场景持有他，内存里就可能有没落库的账。纪元过期、滑出窗口给不出结论，classify 回 UNKNOWN，不算「未见」。
    return (
        released
        and ledger is not None
        and valid(ledger)
        and classify(find_stream(ledger, op.stream), op.stream_epoch, op.seq) is None
    )


class OwnedShards:
    """某类后台活此刻分给本副本的片，None 表示全部。``total`` 是一共分成多少片。

    每 5 秒重读一次成员表。连续 30 秒读不到就当没有别的副本：宁可几个副本重复做，也不让某些片没人做。
    """

    def __init__(
        self, read: Callable[[], Awaitable[Collection[Hashable]]], *, total: int = WORK_SHARDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._read, self._total, self._clock = read, total, clock
        self._shards: frozenset | None = None
        self._read_again_at = self._stale_at = -math.inf

    async def __call__(self) -> frozenset | None:
        now = self._clock()
        if now >= self._read_again_at:
            self._read_again_at = now + MEMBERS_REFRESH_SEC
            try:
                async with asyncio.timeout(MEMBERS_TIMEOUT_SEC):
                    shards = frozenset(await self._read())
            except Exception as error:
                logger.warning("work shard members unreadable, keeping the last assignment until it goes stale: %r", error)
            else:
                self._shards = None if len(shards) == self._total else shards
                self._stale_at = now + MEMBERS_STALE_SEC
        return self._shards if now < self._stale_at else None


def wake_channel(shard: int) -> str:
    """落地唤醒的分片频道，片号是 player_id % 64。C++ 与 Python 场景往这里发，Go 与 Python 服务从这里收。"""
    return f"assetop:wake:{{aw:{shard}}}"


class LandingWake:
    """订阅本副本那几片的落地唤醒，把刚进场的玩家没了结的指令立刻投一遍。

    ``redis`` 是场景发唤醒的那一个（控制域），集群客户端也行；断线重连、槽位搬家由 redis-py 处理。
    唤醒只是提示：断线期间的、满载时来的、去重键写不进的都直接丢，那些行照原来的时刻再投。
    """

    def __init__(self, redis, service: str, owned: Callable[[], Awaitable[frozenset[int] | None]]) -> None:
        self._redis, self._service, self._owned = redis, service, owned
        self._running: set[asyncio.Task] = set()

    @asynccontextmanager
    async def listening(
        self,
        list_pending: Callable[[int, int], Awaitable[list[int]]],
        deliver: Callable[[int, int], Awaitable[object]],
    ) -> AsyncIterator[None]:
        """``list_pending(player_id, limit)`` 列他没了结的指令号，``deliver(op_id, player_id)`` 认领并投一行。"""
        task = asyncio.create_task(self._listen(list_pending, deliver))
        try:
            yield
        finally:
            task.cancel()
            # 在途的投完再走：半路停下的那一行还停放着，要等半小时才有人再投
            await asyncio.gather(task, *self._running, return_exceptions=True)

    async def _listen(self, list_pending, deliver) -> None:
        failures = 0
        while True:
            try:
                async with self._redis.pubsub() as pubsub:
                    channels: set[str] = set()
                    confirmed: set[bytes] = set()
                    while True:
                        shards = await self._owned()
                        wanted = {wake_channel(shard) for shard in (range(WORK_SHARDS) if shards is None else shards)}
                        if gained := wanted - channels:
                            await pubsub.ssubscribe(*gained)
                        if lost := channels - wanted:
                            await pubsub.sunsubscribe(*lost)
                        channels = wanted
                        if not channels:
                            _WAKE_SUBSCRIBED.set(0, service=self._service)
                            await asyncio.sleep(WAKE_POLL_SEC)
                            continue
                        message = await pubsub.get_sharded_message(timeout=WAKE_POLL_SEC)
                        if message is None:
                            continue
                        failures = 0
                        if message["type"] == "smessage":
                            self._start(message["data"], list_pending, deliver)
                        elif message["type"] == "ssubscribe":
                            confirmed.add(message["channel"])
                        elif message["type"] == "sunsubscribe":
                            confirmed.discard(message["channel"])
                            if message["channel"].decode() in channels:
                                raise ConnectionError(f"server dropped {message['channel']!r}")  # 槽位搬走了，整条重订
                        _WAKE_SUBSCRIBED.set(len(confirmed), service=self._service)
            except Exception as error:
                failures += 1
                _WAKE_SUBSCRIBED.set(0, service=self._service)
                if failures == 1 or failures % 10 == 0:
                    logger.error("%s landing wake subscription lost attempt=%d: %r", self._service, failures, error)
                await asyncio.sleep(min(2.0 ** min(failures - 1, 5), WAKE_RETRY_MAX_SEC) * random.uniform(0.5, 1))

    def _start(self, data: bytes, list_pending, deliver) -> None:
        if not data.isdigit() or not 0 < int(data) <= UINT64_MAX:
            logger.error("%s landing wake dropped, not a player id: %r", self._service, data[:32])
            return
        if len(self._running) < WAKE_CONCURRENCY:
            task = asyncio.create_task(self._redeliver(int(data), list_pending, deliver))
            self._running.add(task)
            task.add_done_callback(self._finished)

    def _finished(self, task: asyncio.Task) -> None:
        self._running.discard(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            logger.error("%s landing wake dropped: %r", self._service, error)

    async def _redeliver(self, player_id: int, list_pending, deliver) -> None:
        # 换片的那几秒两个副本可能都收到，一次落地只由一个副本处理
        if not await self._redis.set(f"assetop:wake:{self._service}:{player_id}", 1, nx=True, ex=WAKE_DEDUP_SEC):
            return
        deadline = time.monotonic() + WAKE_BUDGET_SEC
        for op_id in await list_pending(player_id, WAKE_MAX_ROWS):  # 逐行投：都落在同一台场景上，先发的号先到
            if time.monotonic() >= deadline:
                return
            try:
                await deliver(op_id, player_id)
            except Exception:
                logger.error("%s woken asset op failed op_id=%d", self._service, op_id, exc_info=True)
