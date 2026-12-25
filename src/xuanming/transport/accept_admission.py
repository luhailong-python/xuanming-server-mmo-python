"""客户端直连口的连接准入，网关大厅与战斗直连共用（对照 C++ accept_admission.h 与两个节点的 connection_admission）。

一条连接刚接进来、还没给它建任何状态时按这个次序判：关源 → 总量 → 按来源前缀 → 未验签预算 → 新建速率。
被前面拒掉的不消耗后面的名额，超速来源也不会让别人的老连接被淘汰。放进来的先记在未验签池里，验签成功才离开。

没有这几道时，只建连不验签的空连接能把总量占满，已经在玩的人断线后就连不回来。未验签池承压时让最老的先让位，
腾不出位置才拒新的，拒绝率从起点处的 0 线性升到预算处的 100%，合法洪峰刚越过起点不会一下子被全拒。

缺省值由连接上限推出来，推导写在 C++ 那份头文件里，两版同值；写错的环境变量拒绝启动。
"""

from __future__ import annotations

import asyncio
import ipaddress
import logging
import os
import random
import re
import socket
import struct
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass

from ..metrics import on_scrape
from .client_metrics import client_connections

logger = logging.getLogger(__name__)

HANDSHAKE_TIMEOUT = 10.0  # 秒，从接进来算起，与客户端存活判定的握手期限同值
PRE_AUTH_MAX_MESSAGE_BYTES = 4096  # 验签前只有握手与探测帧，都不到 300 字节
# 监听队列长度，也是事件循环一轮最多接多少条。缺省的 100 在重启后全员重连时会溢出，溢出的客户端要过一秒、三秒才重试。
LISTEN_BACKLOG = 1024

_SECOND = 1_000_000_000
_MILLISECOND = 1_000_000
_HANDSHAKE_SEC = int(HANDSHAKE_TIMEOUT)
_MIN_ACCEPT_RATE = 100
_REFILL_SEC = 100
_SOURCE_SHARE = 10
_EVICTABLE_AGE_MS = 3000
_MAX_OVERRIDE = 1_000_000
_MAX_TRACKED_SOURCES = 65536
_TICK_SEC = 1
_LOG_EVERY = 1024
_POSITIVE = re.compile(r"[1-9][0-9]{0,9}")
# 不全局可达、却会出现在 TCP 源地址上的几段：都是代理、负载均衡或集群内的地址，后面可能有成千上万的人，不能当成玩家的网络。
_NOT_PUBLIC = tuple(map(ipaddress.ip_network, (
    "0.0.0.0/8", "10.0.0.0/8", "127.0.0.0/8", "100.64.0.0/10", "169.254.0.0/16", "172.16.0.0/12", "192.168.0.0/16",
    "::/64", "fc00::/7", "fe80::/10",
)))


def public_ip(text: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """公网地址；不是公网地址返回 None。IPv4 映射地址按 IPv4 算。"""
    try:
        address = ipaddress.ip_address(text)
    except ValueError:
        return None
    address = getattr(address, "ipv4_mapped", None) or address
    return None if any(address in network for network in _NOT_PUBLIC) else address


def source_prefix(transport) -> tuple[int, int] | None:
    """按来源限速用的前缀：IPv4 取 /24，IPv6 取 /64（一台机器能在自己的 /64 里造出无数个地址）。看不到玩家的公网地址就不限。"""
    peer = transport.get_extra_info("peername")
    address = public_ip(str(peer[0])) if peer else None
    return None if address is None else (address.version, int(address) >> (8 if address.version == 4 else 64))


@dataclass(frozen=True, slots=True)
class RateLimit:
    per_second: int
    burst: int


def _default_rate(max_connections: int) -> int:
    return max(_MIN_ACCEPT_RATE, max_connections // _REFILL_SEC)


@dataclass(frozen=True, slots=True)
class AdmissionLimits:
    max_connections: int
    accept: RateLimit
    preauth_budget: int
    early_drop_start: int
    evictable_age_ms: int = _EVICTABLE_AGE_MS
    source: RateLimit | None = None  # None 表示不按来源限速

    @classmethod
    def from_env(cls, node: str, max_connections: int, environ: Mapping[str, str] = os.environ) -> AdmissionLimits:
        """``node`` 是 ``gate`` 或 ``battle``，环境变量名取它的大写。没有「0 = 关闭」：要放开就写一个足够大的数。"""

        def positive(suffix: str, upper: int = _MAX_OVERRIDE) -> int:
            name = f"{node.upper()}_{suffix}"
            text = environ.get(name, "")
            if not text:
                return 0
            if not _POSITIVE.fullmatch(text) or int(text) > upper:
                raise ValueError(f"{name} must be an integer 1..{upper} (leave it unset for the default)")
            return int(text)

        rate = positive("ACCEPT_RATE_PER_SECOND") or _default_rate(max_connections)
        accept = RateLimit(rate, positive("ACCEPT_BURST") or max(max_connections, rate))
        # 用缺省速率而不是改过的：压测时调高建连速率，不该顺带放大未验签预算。
        budget = positive("PREAUTH_BUDGET") or _default_rate(max_connections) * _HANDSHAKE_SEC
        start = positive("PREAUTH_EARLY_DROP_START") or budget // 2
        if start > budget:
            raise ValueError(f"{node.upper()}_PREAUTH_EARLY_DROP_START={start} must not exceed the budget {budget}")
        age = positive("PREAUTH_EVICTABLE_AGE_MS", _HANDSHAKE_SEC * 1000 - 1) or _EVICTABLE_AGE_MS
        source_rate, source_burst = positive("SOURCE_RATE_PER_SECOND"), positive("SOURCE_BURST")
        if source_burst and not source_rate:
            raise ValueError(f"{node.upper()}_SOURCE_BURST is set but {node.upper()}_SOURCE_RATE_PER_SECOND is not")
        source = RateLimit(source_rate, source_burst or min(_MAX_OVERRIDE, source_rate * _HANDSHAKE_SEC)) if source_rate else None
        return cls(max_connections, accept, budget, start, age, source)


class RateGate:
    """令牌桶的 GCRA 写法，只记一个「理论到达时刻」。拒绝不改状态，所以被拒的洪水不会把之后的合法连接也饿死。时刻是单调钟纳秒。"""

    __slots__ = ("_interval", "_tolerance", "_due")

    def __init__(self, limit: RateLimit) -> None:
        self._interval = _SECOND // limit.per_second
        self._tolerance = self._interval * (limit.burst - 1)
        self._due = 0

    def allows(self, now: int) -> bool:
        return self._due - now <= self._tolerance

    def take(self, now: int) -> bool:
        if not self.allows(now):
            return False
        self._due = max(self._due, now) + self._interval
        return True

    def full(self, now: int) -> bool:
        return self._due <= now


class SourceGates:
    """每个来源前缀一个小令牌桶。只有放行的连接才记账；表满了先清掉已经回满的桶，仍然满就不记、照样放行。"""

    def __init__(self, limit: RateLimit, max_tracked: int = _MAX_TRACKED_SOURCES) -> None:
        self._limit, self._max_tracked = limit, max_tracked
        self._gates: dict[tuple[int, int], RateGate] = {}
        self._pruned_at: int | None = None

    def __len__(self) -> int:
        return len(self._gates)

    def allows(self, prefix: tuple[int, int], now: int) -> bool:
        gate = self._gates.get(prefix)
        return gate is None or gate.allows(now)

    def take(self, prefix: tuple[int, int], now: int) -> bool:
        gate = self._gates.get(prefix)
        if gate is None:
            if len(self._gates) >= self._max_tracked and (self._pruned_at is None or now - self._pruned_at >= _SECOND):
                self._pruned_at = now
                self._gates = {key: kept for key, kept in self._gates.items() if not kept.full(now)}
            if len(self._gates) >= self._max_tracked:
                return False
            gate = self._gates[prefix] = RateGate(self._limit)
        gate.take(now)
        return True


class ClientAdmission:
    """一个客户端口的准入判定与连接账。只在本节点的事件循环上用，不加锁。"""

    def __init__(
        self, node: str, limits: AdmissionLimits, *, clock: Callable[[], int] = time.monotonic_ns,
        random_below: Callable[[int], int] = random.randrange,
    ) -> None:
        self.node, self.limits = node, limits
        self._clock, self._random_below = clock, random_below
        self._accept = RateGate(limits.accept)
        self._sources = SourceGates(limits.source) if limits.source else None
        self._source_active = False
        self._rate_refused_at: int | None = None
        self._stopping = False
        self._serial = 0
        self._open: set[int] = set()
        self._waiting: dict[int, tuple[int, object]] = {}  # 未验签的连接，按接进来的先后，最前面的最老
        self._ticked_at: int | None = None
        self._tick_late = False
        self._metrics = client_connections(node)
        on_scrape(self._collect)

    @property
    def current(self) -> int:
        """现有连接数，未验签的也算；总量上限按它判。"""
        return len(self._open)

    @property
    def unauthenticated(self) -> int:
        return len(self._waiting)

    def stop(self) -> None:
        """关源：从这一刻起新连接一律拒绝，还没验签的也断开，停机不用陪它们等满握手期限。"""
        self._stopping = True
        for _, transport in self._waiting.values():
            transport.abort()

    def open(self, transport) -> int | None:
        """判一条刚接进来的连接。放行返回它的编号，拒绝则当场断开并返回 None。"""
        now = self._clock()
        if self._ticked_at is None:
            self._tick()
        limits = self.limits
        waiting = len(self._waiting)
        pressed = waiting >= limits.early_drop_start
        victim = self._evictable(now) if pressed else None
        # 按来源限速平时不生效：同一个网吧、基站出口后面可能有几百个真玩家，只有承压时才限。
        self._source_active = self._sources is not None and (
            pressed or self._rate_refused_at is not None and now - self._rate_refused_at < _HANDSHAKE_SEC * _SECOND)
        source = source_prefix(transport) if self._source_active else None
        if reason := self._refusal(now, waiting, victim, source):
            self._metrics.rejected.inc(reason=reason)
            self._log_sampled("Client connection refused", self._metrics.rejected.value(reason=reason), transport, reason)
            _reset(transport)
            return None
        if source is not None and not self._sources.take(source, now):
            self._metrics.source_untracked.inc()
        if victim is not None:
            self._evict(victim)
        self._serial += 1
        self._open.add(self._serial)
        self._waiting[self._serial] = (now, transport)
        self._metrics.accepted.inc()
        return self._serial

    def open_websocket(self, websocket) -> int | None:
        """``admitted_websocket`` 的监听口接进来时就判过，取它的编号；没装的（用例里直接 ``serve``）当场判。"""
        return getattr(websocket, "admission_key", None) or self.open(websocket.transport)

    def is_waiting(self, key: int) -> bool:
        """还在未验签池里。返回 False 表示它刚被淘汰、连接正在关：读到的帧不用再看，更不能给它建会话。"""
        return key in self._waiting

    def handshake_deadline(self, key: int, timeout: float = HANDSHAKE_TIMEOUT) -> float:
        """验签期限在事件循环时钟上的时刻。从接进来那一刻算，WebSocket 升级花掉的时间也在里面。"""
        entry = self._waiting.get(key)
        return (entry[0] if entry else self._clock()) / _SECOND + timeout

    def authenticated(self, key: int, *, handshake: bool = True) -> None:
        """验签成功，离开未验签池；先用 ``is_waiting`` 确认它没有被淘汰。

        ``handshake=False`` 给战斗的延迟探测用：出示过有效授权就不算空连接，但不是一次票据握手。
        """
        opened_at, _ = self._waiting.pop(key)
        if handshake:
            self._metrics.handshake.observe((self._clock() - opened_at) / _MILLISECOND)

    def timed_out(self) -> None:
        """握手期限到了还没验签（或探测没做完）。"""
        self._metrics.reaped.inc()

    def closed(self, key: int | None) -> None:
        """连接没了，销账；重复调用无妨。"""
        self._open.discard(key)
        self._waiting.pop(key, None)

    def _refusal(self, now: int, waiting: int, victim: int | None, source: tuple[int, int] | None) -> str:
        limits = self.limits
        if self._stopping:
            return "shutting_down"
        if len(self._open) >= limits.max_connections:
            return "capacity"
        if source is not None and not self._sources.allows(source, now):
            return "source_rate"
        if waiting >= limits.early_drop_start and victim is None:
            if waiting >= limits.preauth_budget:
                return "preauth_budget"
            over = waiting - limits.early_drop_start
            if over and self._random_below(limits.preauth_budget - limits.early_drop_start) < over:
                return "preauth_early_drop"
        if not self._accept.take(now):
            self._rate_refused_at = now
            return "accept_rate"
        return ""

    def _evictable(self, now: int) -> int | None:
        """可以让位的最老一条。已经在关的跳过，淘汰它腾不出位置。

        本端事件循环刚卡过就不淘汰：那时它的验签请求可能还在接收缓冲里没读，「等了多久」不可信。
        """
        if self._tick_late or now - self._ticked_at > 2 * _TICK_SEC * _SECOND:
            return None
        for key, (opened_at, transport) in self._waiting.items():
            if now - opened_at < self.limits.evictable_age_ms * _MILLISECOND:
                return None
            if not transport.is_closing():
                return key
        return None

    def _evict(self, key: int) -> None:
        _, transport = self._waiting[key]
        self.closed(key)
        self._metrics.evicted.inc()
        self._log_sampled("Oldest unauthenticated connection evicted", self._metrics.evicted.value(), transport)
        _reset(transport)

    def _log_sampled(self, what: str, total: float, transport, reason: str = "") -> None:
        # 被拒的量就是攻击流量的量级，不能逐条写盘。
        if total % _LOG_EVERY == 1:
            logger.warning(
                "%s (sampled): node=%s reason=%s total=%d connections=%d/%d unauthenticated=%d/%d latest_peer=%s",
                what, self.node, reason, total, len(self._open), self.limits.max_connections, len(self._waiting),
                self.limits.preauth_budget, transport.get_extra_info("peername"),
            )

    def _tick(self) -> None:
        now = self._clock()
        self._tick_late = self._ticked_at is not None and now - self._ticked_at > 2 * _TICK_SEC * _SECOND
        self._ticked_at = now
        if not self._stopping:
            asyncio.get_running_loop().call_later(_TICK_SEC, self._tick)

    def _collect(self) -> None:
        metrics, limits = self._metrics, self.limits
        metrics.current.set(len(self._open))
        metrics.maximum.set(limits.max_connections)
        metrics.unauthenticated.set(len(self._waiting))
        metrics.accept_rate.set(limits.accept.per_second)
        metrics.accept_burst.set(limits.accept.burst)
        metrics.budget.set(limits.preauth_budget)
        metrics.early_drop_start.set(limits.early_drop_start)
        metrics.evictable_age.set(limits.evictable_age_ms)
        metrics.source_rate.set(limits.source.per_second if limits.source else 0)
        metrics.source_burst.set(limits.source.burst if limits.source else 0)
        metrics.source_active.set(int(self._source_active))
        metrics.source_tracked.set(len(self._sources) if self._sources is not None else 0)


def _reset(transport) -> None:
    """用 RST 断开：正常关闭会让服务端留下 TIME_WAIT，被拒的连接越多留得越多。"""
    connection = transport.get_extra_info("socket")
    if connection is not None:
        try:
            connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("hh" if os.name == "nt" else "ii", 1, 0))
        except OSError:
            pass  # 对端已经断开
    transport.abort()


def defer_accept(listeners: Iterable) -> None:
    """两个客户端口都是客户端先说话：连上不发数据的先留在内核里约一秒，扫描和探活不用给它建连接对象。只有 Linux 有。"""
    if hasattr(socket, "TCP_DEFER_ACCEPT"):
        for listener in listeners:
            listener.setsockopt(socket.IPPROTO_TCP, socket.TCP_DEFER_ACCEPT, 1)


class _SampledHandshakeFailures(logging.Filter):
    """websockets 库给每条升级失败的连接打一份堆栈，乱发数据的连接能靠它刷满日志。"""

    def __init__(self) -> None:
        super().__init__()
        self._seen = 0

    def filter(self, record: logging.LogRecord) -> bool:
        if record.msg != "opening handshake failed":
            return True
        self._seen += 1
        return self._seen % _LOG_EVERY == 1


_HANDSHAKE_FAILURES = _SampledHandshakeFailures()


def admitted_websocket(admission: ClientAdmission):
    """WebSocket 口的连接类：接进来就过准入，不等升级完成；否则只连不升级的空连接谁也没数。"""
    from websockets.asyncio.server import ServerConnection

    library = logging.getLogger("websockets.server")
    library.setLevel(logging.WARNING)  # 每条连接的打开与拒绝它都打一行 INFO
    library.addFilter(_HANDSHAKE_FAILURES)

    class AdmittedConnection(ServerConnection):
        admission_key: int | None = None

        def connection_made(self, transport) -> None:
            super().connection_made(transport)
            self.admission_key = admission.open(transport)

        def connection_lost(self, exc) -> None:
            super().connection_lost(exc)
            admission.closed(self.admission_key)

    return AdmittedConnection
