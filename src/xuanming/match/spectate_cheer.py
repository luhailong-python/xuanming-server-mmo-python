"""观战按场读数据的短缓存，与锦标赛观战预设喝彩（对照 Go ``svc/spectate_room_cache.go``、``internal/tournament/spectate_cheer.go``）。

喝彩的人气、近况与个人冷却放在 match 的 Redis 里，观众的发送与拉取落到哪个副本，看到的都是同一份。
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from typing import Any

from google.protobuf.message import Message

from ..protocol import Protocol

ROOM_CACHE_TTL_SEC = 2.0  # 房间事实最多旧这么久：对局结束后这么久之内，观战交流还可能放行一两句
FEED_CACHE_TTL_SEC = 1.0  # 近期喝彩、近期交流最多再晚这么久被看到
CACHE_SWEEP_AT = 4096
FETCH_TIMEOUT_SEC = 3.0

CHEER_COOLDOWN_MS = 5_000
CHEER_RING_LIMIT = 32  # 一场保留的近期喝彩条数
CHEER_INITIAL_RETURN = 12  # 首次拉取至多给最近几条
CHEER_IDLE_TTL_SEC = 2 * 3600
CHEER_FLUSH_INTERVAL_SEC = 0.1  # 每个副本把同一场的喝彩攒这么久再一起写
MAX_SENDER_NAME_CHARS = 16


class SpectateRoomCache:
    """按场缓存 ``ttl_sec``；过期后同一场同一时刻只有一个请求回源，其余等它的结果。

    每个观众约两秒轮询一次，逐次回源的话热门场次的读量跟着观众数涨。拿到的人共用同一份、只读；回源失败不缓存。
    """

    def __init__(self, ttl_sec: float, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._ttl_sec = ttl_sec
        self._clock = clock
        self._entries: dict[int, tuple[Any, float]] = {}  # 场次 -> (值, 开始读的时刻)
        self._flights: dict[int, asyncio.Task] = {}

    async def load(self, battle_id: int, fetch: Callable[[], Awaitable[Any]]) -> Any:
        entry = self._entries.get(battle_id)
        if entry is not None and self._clock() - entry[1] < self._ttl_sec:
            return entry[0]
        flight = self._flights.get(battle_id)
        if flight is None:
            flight = self._flights[battle_id] = asyncio.create_task(self._fetch(battle_id, fetch))
            flight.add_done_callback(_consume_error)
        # 好几个请求在等同一次回源，不跟着其中哪个的取消走
        return await asyncio.shield(flight)

    async def _fetch(self, battle_id: int, fetch: Callable[[], Awaitable[Any]]) -> Any:
        try:
            started = self._clock()
            async with asyncio.timeout(FETCH_TIMEOUT_SEC):
                value = await fetch()
            if len(self._entries) >= CACHE_SWEEP_AT:
                self._entries = {k: e for k, e in self._entries.items() if started - e[1] < self._ttl_sec}
            self._entries[battle_id] = (value, started)
            return value
        finally:
            del self._flights[battle_id]


def _consume_error(task: asyncio.Task) -> None:
    """等的人都走了时把异常取掉，免得事件循环报「异常没人取」；还在等的人各自照样收到它。"""
    if not task.cancelled():
        task.exception()


@dataclass(frozen=True, slots=True)
class CheerRoom:
    """一场此刻的双边人气与近期喝彩（``seq`` 升序）；多个请求共用同一份，只读。"""

    count_a: int = 0
    count_b: int = 0
    recent: tuple[Message, ...] = ()

    def after(self, after_seq: int) -> list[Message]:
        newer = [item for item in self.recent if item.seq > after_seq]
        return newer if after_seq else newer[-CHEER_INITIAL_RETURN:]


class MemoryCheerStore:
    """单进程与单测用的内存双生体，语义同 ``RedisCheerStore``。"""

    def __init__(self, clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000) -> None:
        self._clock_ms = clock_ms
        self._rooms: dict[int, tuple[CheerRoom, int, int]] = {}  # 场次 -> (近况, 最大 seq, 到期时刻)
        self._cooldowns: dict[tuple[int, int], int] = {}

    async def take_cooldown(self, battle_id: int, player_id: int, until_ms: int) -> bool:
        now = self._clock_ms()
        self._cooldowns = {key: until for key, until in self._cooldowns.items() if until > now}
        if (battle_id, player_id) in self._cooldowns:
            return False
        self._cooldowns[(battle_id, player_id)] = until_ms
        return True

    async def cooldown(self, battle_id: int, player_id: int) -> int:
        until = self._cooldowns.get((battle_id, player_id), 0)
        return until if until > self._clock_ms() else 0

    async def record(self, battle_id: int, count_a: int, count_b: int, items: list[Message]) -> None:
        now = self._clock_ms()
        self._rooms = {key: room for key, room in self._rooms.items() if room[2] > now}
        room, seq, _ = self._rooms.get(battle_id, (CheerRoom(), 0, 0))
        for item in items:
            seq += 1
            item.seq = seq
        self._rooms[battle_id] = (
            CheerRoom(room.count_a + count_a, room.count_b + count_b, (*room.recent, *items)[-CHEER_RING_LIMIT:]),
            seq, now + CHEER_IDLE_TTL_SEC * 1000,
        )

    async def room(self, battle_id: int) -> CheerRoom:
        entry = self._rooms.get(battle_id)
        return entry[0] if entry is not None else CheerRoom()


class RedisCheerStore:
    """人气与近期队列共用 hash tag ``{battle_id}``，落在同一个 slot 才能在一段 Lua 里原子更新；冷却按玩家分 slot。"""

    # KEYS: 1=人气与 seq(hash) 2=近期喝彩(list，元素是 "<seq>:<喝彩原件>")
    # ARGV: 1=A 边条数 2=B 边条数 3=近期队列保留的起点下标 4=空闲保留秒数 5...=喝彩原件
    _RECORD_LUA = """
redis.call('HINCRBY', KEYS[1], 'count_a', ARGV[1])
redis.call('HINCRBY', KEYS[1], 'count_b', ARGV[2])
local base = redis.call('HINCRBY', KEYS[1], 'seq', #ARGV - 4) - #ARGV
for i = 5, #ARGV do
  redis.call('RPUSH', KEYS[2], (base + i) .. ':' .. ARGV[i])
end
redis.call('LTRIM', KEYS[2], ARGV[3], -1)
redis.call('EXPIRE', KEYS[1], ARGV[4])
redis.call('EXPIRE', KEYS[2], ARGV[4])
return 1
"""

    def __init__(self, redis, protocol: Protocol) -> None:
        self._redis = redis  # decode_responses=False：喝彩原件是二进制
        self._protocol = protocol

    @staticmethod
    def _keys(battle_id: int) -> tuple[str, str]:
        return f"spectate:cheer:room:{{{battle_id}}}", f"spectate:cheer:recent:{{{battle_id}}}"

    @staticmethod
    def _cooldown_key(battle_id: int, player_id: int) -> str:
        return f"spectate:cheer:cooldown:{{{player_id}}}:{battle_id}"

    async def take_cooldown(self, battle_id: int, player_id: int, until_ms: int) -> bool:
        return bool(await self._redis.set(self._cooldown_key(battle_id, player_id), until_ms, nx=True, px=CHEER_COOLDOWN_MS))

    async def cooldown(self, battle_id: int, player_id: int) -> int:
        return int(await self._redis.get(self._cooldown_key(battle_id, player_id)) or 0)

    async def record(self, battle_id: int, count_a: int, count_b: int, items: list[Message]) -> None:
        keys = self._keys(battle_id)
        await self._redis.eval(
            self._RECORD_LUA, len(keys), *keys, count_a, count_b, -CHEER_RING_LIMIT, CHEER_IDLE_TTL_SEC,
            *(item.SerializeToString() for item in items),
        )

    async def room(self, battle_id: int) -> CheerRoom:
        room_key, recent_key = self._keys(battle_id)
        counts, entries = await asyncio.gather(self._redis.hgetall(room_key), self._redis.lrange(recent_key, 0, -1))
        recent = []
        for entry in entries:
            seq, _, payload = entry.partition(b":")
            item = self._protocol.parse("match.TournamentSpectateCheerItem", payload)
            item.seq = int(seq)
            recent.append(item)
        return CheerRoom(int(counts.get(b"count_a", 0)), int(counts.get(b"count_b", 0)), tuple(recent))


@dataclass(slots=True)
class _CheerBatch:
    """本副本正在攒的一批喝彩。条数全算，原件只留最后几条：更早的写进去也马上被挤掉。"""

    counts: list[int] = field(default_factory=lambda: [0, 0])
    items: list[tuple[int, Message]] = field(default_factory=list)  # (发送者, 喝彩)
    flush: asyncio.Task | None = None


class SpectateCheerHub:
    """锦标赛观战预设喝彩：双边人气、每人 5 秒冷却与有界近况。

    一场的人气与近况在同一个 slot 上，逐条写的话热门决赛的写入量跟着观众数涨，所以每个副本把同一场的喝彩攒一小会儿
    一起写。发送者等到自己那一批写完才得到应答，没写成就是没写成，不会先答成功再丢。
    """

    def __init__(
        self,
        protocol: Protocol,
        store: MemoryCheerStore | RedisCheerStore,
        *,
        flush_interval_sec: float = CHEER_FLUSH_INTERVAL_SEC,
    ) -> None:
        self._protocol = protocol
        self.store = store
        self._flush_interval_sec = flush_interval_sec
        self._batches: dict[int, _CheerBatch] = {}
        self._feeds = SpectateRoomCache(FEED_CACHE_TTL_SEC)

    async def send(
        self, battle_id: int, player_id: int, phrase_id: int, side: int, now_ms: int,
        names: Callable[[Iterable[int]], Awaitable[dict[int, str]]],
    ) -> tuple[CheerRoom | None, int]:
        """记一条喝彩，返回 (写完这一批之后的近况, 本人冷却结束时刻)；还在冷却时近况为空、这一条没有记。

        回整份近况而不是只回自己这一条：客户端下次只拉 ``seq`` 更大的，否则上次拉取之后别人发的就永远漏掉了。
        """
        until_ms = now_ms + CHEER_COOLDOWN_MS
        if not await self.store.take_cooldown(battle_id, player_id, until_ms):
            return None, await self.store.cooldown(battle_id, player_id)
        batch = self._batches.get(battle_id)
        if batch is None:
            batch = self._batches[battle_id] = _CheerBatch()
            batch.flush = asyncio.create_task(self._flush(battle_id, batch, names))
            batch.flush.add_done_callback(_consume_error)
        batch.counts[side] += 1
        batch.items.append((player_id, self._protocol.message(
            "match.TournamentSpectateCheerItem", phrase_id=phrase_id, side=side, created_ms=now_ms
        )))
        del batch.items[:-CHEER_RING_LIMIT]
        return await asyncio.shield(batch.flush), until_ms

    async def _flush(self, battle_id: int, batch: _CheerBatch, names) -> CheerRoom:
        await asyncio.sleep(self._flush_interval_sec)
        del self._batches[battle_id]  # 之后来的进下一批
        async with asyncio.timeout(FETCH_TIMEOUT_SEC):
            known = await names({player_id for player_id, _ in batch.items})
            for player_id, item in batch.items:
                # 缺名字就下发空串，客户端显示本地化占位
                item.sender_name = known.get(player_id, "").strip()[:MAX_SENDER_NAME_CHARS]
            await self.store.record(battle_id, *batch.counts, [item for _, item in batch.items])
            return await self.store.room(battle_id)

    async def feed(self, battle_id: int) -> CheerRoom:
        """一场的人气与近期喝彩，经本副本的 1 秒缓存。"""
        return await self._feeds.load(battle_id, lambda: self.store.room(battle_id))
