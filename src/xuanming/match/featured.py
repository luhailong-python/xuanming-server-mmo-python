"""运营置顶的对局（对照 Go ``spectate_index.go`` 的赛事局索引）：全部副本共用一份，到战斗截止自动失效。"""

from __future__ import annotations

INDEX_BUCKETS = 16  # 按 battle_id 拆桶：一把全服索引在 Redis Cluster 上是单键热点


class MemoryFeatured:
    def __init__(self) -> None:
        self._until_ms: dict[int, int] = {}

    async def mark(self, battle_id: int, until_ms: int, now_ms: int) -> None:
        self._until_ms = {k: v for k, v in self._until_ms.items() if v > now_ms} | {battle_id: until_ms}

    async def unmark(self, battle_id: int) -> None:
        self._until_ms.pop(battle_id, None)

    async def marked(self, now_ms: int) -> set[int]:
        return {battle_id for battle_id, until_ms in self._until_ms.items() if until_ms > now_ms}


class RedisFeatured:
    def __init__(self, redis) -> None:
        self._redis = redis

    @staticmethod
    def _key(bucket: int) -> str:
        return f"spectate:featured:active:{{sft:{bucket}}}"

    async def mark(self, battle_id: int, until_ms: int, now_ms: int) -> None:
        key = self._key(battle_id % INDEX_BUCKETS)
        await self._redis.zadd(key, {str(battle_id): until_ms})
        await self._redis.zremrangebyscore(key, "-inf", now_ms)

    async def unmark(self, battle_id: int) -> None:
        await self._redis.zrem(self._key(battle_id % INDEX_BUCKETS), str(battle_id))

    async def marked(self, now_ms: int) -> set[int]:
        async with self._redis.pipeline(transaction=False) as pipe:
            for bucket in range(INDEX_BUCKETS):
                pipe.zrangebyscore(self._key(bucket), f"({now_ms}", "+inf")
            return {int(member) for members in await pipe.execute() for member in members}
