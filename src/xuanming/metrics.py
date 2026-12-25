"""全仓共用的 Prometheus 指标：计数器、量表、直方图、文本输出，和每个进程一个的 ``/metrics`` 口。

指标名、标签与取值跟 Go / C++ 版同名，``deploy/k8s/*-alerts.yaml`` 的规则才认得。各模块在导入时声明自己的指标，
同名只能声明一次。标签只许取数得过来的值（结果、原因、方法名）；玩家号、订单号、场景号这类会无限增多的一律不许当标签。

端口：环境变量 ``MMORPG_METRICS_PORT``（C++ 节点的口径）优先，其次配置文件 ``[metrics_listen_addr]`` 里按服务名写的
``host:port``（Go ``MetricsListenAddr`` 的口径）；都没有就不开。
"""

from __future__ import annotations

import asyncio
import errno
import inspect
import logging
import os
import re
import time
import weakref
from bisect import bisect_left
from collections.abc import Callable, Iterable, Mapping
from contextlib import asynccontextmanager
from itertools import accumulate, product

logger = logging.getLogger(__name__)

PORT_ENV = "MMORPG_METRICS_PORT"
CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"
# client_golang 的 DefBuckets，秒。
DEFAULT_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)

_NAME_RE = re.compile(r"[a-z][a-z0-9_]*")
_registry: dict[str, _Metric] = {}
_collectors: list[Callable[[], Callable[[], None] | None]] = []


def _escape(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\n", "\\n")


def _pair(name: str, value: str) -> str:
    return f'{name}="' + _escape(value).replace('"', '\\"') + '"'


def _number(value: float) -> str:
    return str(value) if isinstance(value, int) and not isinstance(value, bool) else repr(float(value))


class _Metric:
    kind = ""

    def __init__(self, name: str, help_text: str, labels: Iterable[str]) -> None:
        if not _NAME_RE.fullmatch(name) or name in _registry:
            raise ValueError(f"metric {name!r} is invalid or already declared")
        self.name, self.help_text, self.label_names = name, help_text, tuple(labels)
        self._initial: dict[tuple[str, ...], float] = {}
        _registry[name] = self
        self.reset()

    def reset(self) -> None:
        """回到刚声明时的样子，给用例之间清零用。"""
        self._series = dict(self._initial)

    def _key(self, labels: Mapping[str, object]) -> tuple[str, ...]:
        if labels.keys() != set(self.label_names):
            raise ValueError(f"metric {self.name} takes labels {self.label_names}, got {tuple(labels)}")
        return tuple(str(labels[name]) for name in self.label_names)

    def value(self, **labels: object) -> float:
        return self._series.get(self._key(labels), 0)

    def _labels(self, values: tuple[str, ...], *extra: tuple[str, str]) -> str:
        pairs = [*zip(self.label_names, values), *extra]
        return "{" + ",".join(_pair(*pair) for pair in pairs) + "}" if pairs else ""

    def lines(self) -> Iterable[str]:
        yield f"# HELP {self.name} {_escape(self.help_text)}"
        yield f"# TYPE {self.name} {self.kind}"
        yield from self._samples()

    def _samples(self) -> Iterable[str]:
        for values, value in sorted(self._series.items()):
            yield f"{self.name}{self._labels(values)} {_number(value)}"


class Counter(_Metric):
    """``labels`` 给出已知取值时先都补成 0：序列要是第一次出事才冒出来，increase() 看不到从无到有的那一次。"""

    kind = "counter"

    def __init__(self, name: str, help_text: str, labels: Iterable[str] | Mapping[str, Iterable[str]] = ()) -> None:
        super().__init__(name, help_text, labels)
        if isinstance(labels, Mapping) or not self.label_names:
            self._initial = dict.fromkeys(product(*labels.values()) if self.label_names else ((),), 0)
            self.reset()

    def inc(self, amount: float = 1, /, **labels: object) -> None:
        key = self._key(labels)
        self._series[key] = self._series.get(key, 0) + amount


class Gauge(_Metric):
    """第一次 ``set`` 之前没有序列：模块被导入不等于这个进程在跑它，冒出一个 0 会让「等于 0 就告警」的规则误报。"""

    kind = "gauge"

    def __init__(self, name: str, help_text: str, labels: Iterable[str] = ()) -> None:
        super().__init__(name, help_text, labels)

    def set(self, value: float, /, **labels: object) -> None:
        self._series[self._key(labels)] = value

    def remove(self, **labels: object) -> None:
        self._series.pop(self._key(labels), None)

    def drop(self, **labels: object) -> None:
        """去掉带这几个标签值的全部序列；别的标签取什么值都算。"""
        at = {self.label_names.index(name): str(value) for name, value in labels.items()}
        self._series = {key: value for key, value in self._series.items() if any(key[i] != want for i, want in at.items())}

    def replace(self, series: Mapping[object, float]) -> None:
        """整体换成这一批序列（单标签），不在里面的旧序列一起消失。"""
        self._series = {(str(label),): value for label, value in series.items()}


class LoopClock(Gauge):
    """周期后台循环的活性：最近一次跑完一轮的时刻（Unix 秒）。

    起循环时先 ``mark`` 一次，之后每轮正常返回（成败都算）再 ``mark``；有意停下才 ``remove``。没起这个循环的进程没有序列，
    所以告警规则不用滤掉 0；循环意外退出时旧值留着，停摆告警才报得出来。
    """

    def mark(self, **labels: object) -> None:
        self.set(int(time.time()), **labels)

    def following(self, stop: asyncio.Event, **labels: object) -> "_MarkedStop":
        """给「做一轮、等 ``stop.wait()`` 到点」的循环用：把返回值当停机信号传进去，每次开始等就记一次。"""
        return _MarkedStop(stop, lambda: self.mark(**labels))


class _MarkedStop:
    def __init__(self, stop: asyncio.Event, mark: Callable[[], None]) -> None:
        self._stop, self._mark = stop, mark
        self.is_set = stop.is_set
        mark()

    async def wait(self) -> bool:
        self._mark()
        return await self._stop.wait()


class Histogram(_Metric):
    kind = "histogram"

    def __init__(self, name: str, help_text: str, labels: Iterable[str] = (), buckets: Iterable[float] = DEFAULT_BUCKETS) -> None:
        self.buckets = tuple(buckets)
        super().__init__(name, help_text, labels)

    def reset(self) -> None:
        # 每个桶的个数、超出最后一个桶的个数、总和
        self._observed: dict[tuple[str, ...], list[float]] = {} if self.label_names else {(): [0] * (len(self.buckets) + 2)}

    def observe(self, value: float, /, **labels: object) -> None:
        row = self._observed.setdefault(self._key(labels), [0] * (len(self.buckets) + 2))
        row[bisect_left(self.buckets, value)] += 1
        row[-1] += value

    def value(self, **labels: object) -> float:
        """观测次数。"""
        return sum(self._observed.get(self._key(labels), [0])[:-1])

    def _samples(self) -> Iterable[str]:
        bounds = [*map(_number, self.buckets), "+Inf"]
        for values, row in sorted(self._observed.items()):
            counts = list(accumulate(row[:-1]))
            for bound, count in zip(bounds, counts):
                yield f"{self.name}_bucket{self._labels(values, ('le', bound))} {count}"
            yield f"{self.name}_sum{self._labels(values)} {_number(row[-1])}"
            yield f"{self.name}_count{self._labels(values)} {counts[-1]}"


def on_scrape(collect: Callable[[], str | None]) -> None:
    """登记一个每次抓取前调用的函数，给现算的读数（连接数、池占用）用；要快，不许做 I/O。返回了文本就原样接在后面，
    给自己拼好 Prometheus 文本的战斗节点用。

    传对象的方法时只弱引用那个对象：对象没了就不再调，不用注销。
    """
    _collectors.append(weakref.WeakMethod(collect) if inspect.ismethod(collect) else lambda: collect)


def render() -> str:
    """Prometheus 文本格式。"""
    extra = []
    for reference in tuple(_collectors):
        if (collect := reference()) is None:
            _collectors.remove(reference)
            continue
        try:
            extra.append(collect() or "")
        except Exception:
            logger.error("metrics collector failed", exc_info=True)
    return "".join([*(f"{line}\n" for metric in _registry.values() for line in metric.lines()), *extra])


# -- 进程自己的读数 ----------------------------------------------------------------------------------

CRASHES = Counter(
    "safego_panic_total",
    "Unhandled programming errors (the Python counterpart of a recovered panic) by the logger that reported them. "
    "Should remain 0 during load tests.", ("point",))
_START_TIME = Gauge("process_start_time_seconds", "Start time of the process since unix epoch in seconds.")
_START_TIME.set(round(time.time(), 2))

_ACCEPT_EXHAUSTED = Counter(
    "cpp_node_accept_exhausted_total",
    "accept() calls that failed because a resource ran out: reason=descriptors (EMFILE / ENFILE) or reason=memory (ENOBUFS / ENOMEM).",
    {"reason": ("descriptors", "memory")})
_EXHAUSTED = {errno.EMFILE: "descriptors", errno.ENFILE: "descriptors", errno.ENOBUFS: "memory", errno.ENOMEM: "memory"}

# 代码写错才会抛的几类；超时、连不上、对端拒绝这些有各自的计数，不算在这里。
_BUGS = (ArithmeticError, AssertionError, AttributeError, LookupError, NameError, NotImplementedError, TypeError)


class _CrashCounter(logging.Handler):
    """各处后台循环与 RPC 入口兜住异常时都把堆栈打进日志，就在日志出口统一数，不用每条循环各接一遍。"""

    def emit(self, record: logging.LogRecord) -> None:
        error = record.exc_info[1] if record.exc_info else None
        if record.name == "asyncio" and isinstance(error, OSError) and error.errno in _EXHAUSTED:
            _ACCEPT_EXHAUSTED.inc(reason=_EXHAUSTED[error.errno])  # 事件循环接新连接时打的，歇一会儿自己再接
        elif isinstance(error, _BUGS) or error is not None and record.name == "asyncio":  # 后者是没人接的任务异常
            CRASHES.inc(point=record.name)


if os.path.isdir("/proc/self/fd"):
    import resource

    _OPEN_FDS = Gauge("process_open_fds", "Number of open file descriptors.")
    _MAX_FDS = Gauge("process_max_fds", "Maximum number of open file descriptors.")

    def _file_descriptors() -> None:
        _OPEN_FDS.set(len(os.listdir("/proc/self/fd")))
        _MAX_FDS.set(resource.getrlimit(resource.RLIMIT_NOFILE)[0])

    on_scrape(_file_descriptors)


# -- 出口 --------------------------------------------------------------------------------------------


def listen_address(service: str, configured: Mapping[str, str], environ: Mapping[str, str] = os.environ) -> tuple[str, int] | None:
    """这个进程的 ``/metrics`` 监听在哪；None = 不开。写错就拒绝启动，不能悄悄变成没有指标。"""
    if port := environ.get(PORT_ENV, "").strip():
        text, where = f":{port}", PORT_ENV
    else:
        text, where = str(configured.get(service, "")).strip(), f"metrics_listen_addr.{service}"
    if not text:
        return None
    host, separator, port = text.rpartition(":")
    if not separator or not port.isascii() or not port.isdigit() or not 1 <= int(port) <= 65535:
        raise ValueError(f"{where} must be a port number 1..65535, optionally as host:port")
    return host.strip("[]") or "0.0.0.0", int(port)


@asynccontextmanager
async def serving(address: tuple[str, int] | None):
    """在管理端口上开 ``/metrics``。排在业务启动之前：启动卡在 etcd / Redis 时也抓得到。``None`` 时什么都不做。"""
    if address is None:
        yield
        return
    from aiohttp import web

    async def metrics(_request: web.Request) -> web.Response:
        return web.Response(body=render().encode("utf-8"), headers={"Content-Type": CONTENT_TYPE})

    app = web.Application()
    app.router.add_get("/metrics", metrics)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    crashes = _CrashCounter(logging.ERROR)
    logging.getLogger().addHandler(crashes)
    try:
        await web.TCPSite(runner, *address).start()
        logger.info("metrics exporter listening on %s:%d", *address)
        yield
    finally:
        logging.getLogger().removeHandler(crashes)
        await runner.cleanup()
