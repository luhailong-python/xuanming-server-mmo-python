"""行情读的本机短时缓存：盘口深度与近 7 日参考价（对齐 Go commerce/market_quotes.go）。

只给看行情用；撮合成交认的是事务里锁住的盘口，不经过这里。
"""

from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from typing import TypeVar

from .economy_credit import ReferencePrice, ReferencePriceReader

MARKET_DEPTH_TTL_SEC = 2.0
REFERENCE_PRICE_TTL_SEC = 10.0
_FETCH_TIMEOUT_SEC = 3.0
_MAX_KEYS = 1024

T = TypeVar("T")


class CachedMarketQuotes:
    """同一个行情在有效期内只查一次库，同时到的请求共用那一次。查失败的不留，下一个请求重新查。"""

    def __init__(
        self,
        store,
        prices: ReferencePriceReader,
        *,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._store = store
        self._prices = prices
        self._monotonic = monotonic
        self._entries: OrderedDict[tuple, tuple[asyncio.Future, float]] = OrderedDict()

    async def market_depth(
        self, market_id: int, item_config_id: int, currency_type: int
    ) -> tuple[list[tuple[int, int]], list[tuple[int, int]]]:
        return await self._get(
            ("depth", market_id, item_config_id, currency_type),
            MARKET_DEPTH_TTL_SEC,
            lambda: self._store.query_market_depth(market_id, item_config_id, currency_type),
        )

    async def reference_price(self, item_config_id: int, currency_type: int, now_ms: int) -> ReferencePrice:
        return await self._get(
            ("price", item_config_id, currency_type),
            REFERENCE_PRICE_TTL_SEC,
            lambda: self._prices.reference_price(item_config_id, currency_type, now_ms),
        )

    async def _get(self, key: tuple, ttl_sec: float, load: Callable[[], Awaitable[T]]) -> T:
        fetch, expires_at = self._entries.get(key, (None, 0.0))
        if fetch is None or (fetch.done() and self._monotonic() >= expires_at):
            fetch = asyncio.ensure_future(asyncio.wait_for(load(), _FETCH_TIMEOUT_SEC))
            fetch.add_done_callback(lambda done: self._drop_failed(key, done))
            self._entries[key] = (fetch, self._monotonic() + ttl_sec)
            while len(self._entries) > _MAX_KEYS:
                self._entries.popitem(last=False)
        self._entries.move_to_end(key)
        # 发起的那个请求超时、断开时不能连带取消：别的请求还在等同一次查询。
        return await asyncio.shield(fetch)

    def _drop_failed(self, key: tuple, done: asyncio.Future) -> None:
        if done.cancelled() or done.exception() is not None:
            if self._entries.get(key, (None, 0.0))[0] is done:
                del self._entries[key]
