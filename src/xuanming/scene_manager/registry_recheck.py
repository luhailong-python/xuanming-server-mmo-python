"""本副本对 Scene 注册表的观察，与破坏性动作之前对 etcd 的权威复核读。

注册表镜像（``EtcdNodeRegistry`` 的周期同步）只用来预筛。够不着 etcd 时它停在失联那一刻，而 C++ 节点失租后几秒内就按原
节点号、原实例重新登记；只凭「不在镜像里」判死，会把一个在册、正在服务玩家的节点判死。所以接管玩家、搬世界频道、释放写权
之前，都要对 etcd 再做一次线性一致读（对齐 Go ``own_zone_gone_recheck.go`` 与 ``owner_replaced.go``）。
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import Generic, TypeVar

T = TypeVar("T")

# 读一次注册表的期限。etcd 客户端连不上时会一直等，不带期限的读既不报错也不重试。
REGISTRY_READ_TIMEOUT_SEC = 2.0
# 请求路径等一轮复核的上限：EnterScene / LeaveScene 的超时预算只给复核留了这么多。
RECHECK_WAIT_SEC = 0.5
# 注册表快照缺席过半时，缺席数要稳定这么久才当真：够失租的节点重新登记，又不让控制面停太久。
NODE_VIEW_HOLD_SEC = 60.0
# 相邻两次成功同步隔得比这久，期间可能有过没被看见的「回来又消失」。取登记租约的最短 TTL：间隔更短时，
# 回来之后又崩溃的登记要到租约过期才消失，至少会被其中一次读到。
_CONTINUOUS_VIEW_GAP_MS = 15_000
_OBSERVATION_RETENTION_MS = 24 * 3600 * 1000


@dataclass(frozen=True, slots=True)
class RegistryEntry:
    """一条 Scene 节点登记。``create_revision`` 不变 = 这个键没断过；0 = 不知道。节点更新登记只改 ``mod_revision``，不算换了一条。"""

    node_id: str
    instance: str
    create_revision: int = 0
    mod_revision: int = field(default=0, compare=False)


def _observe_gone(gone_at_ms: dict[str, int], vanished: Iterable[str], present: set[str], now_ms: int, continuous: bool) -> None:
    for key, since in list(gone_at_ms.items()):
        if key in present or now_ms - since > _OBSERVATION_RETENTION_MS:
            del gone_at_ms[key]
        elif not continuous:
            gone_at_ms[key] = now_ms
    gone_at_ms.update((key, now_ms) for key in vanished if key)


class RegistryObservations:
    """本 zone 注册表镜像，连同「谁从什么时刻起在册、谁从什么时刻起不见了」。只在进程内，每个副本各看各的。"""

    def __init__(self) -> None:
        self.entries: tuple[RegistryEntry, ...] = ()
        # 节点号 → 最后一次看到占着它的实例。判死收尾任务靠它认出「回来的就是判死的那一代」；跟随者也要记，换主之后用得上。
        self.last_instance: dict[str, str] = {}
        self.registered_since_ms: dict[str, int] = {}
        self.node_gone_at_ms: dict[str, int] = {}
        self.instance_gone_at_ms: dict[str, int] = {}
        self._replaced_at_ms: int | None = None

    def replace(self, entries: Sequence[RegistryEntry], now_ms: int) -> None:
        """换上一次成功同步读到的整份注册表。看到它不见的时刻只会晚于实际消失，屏障从那时起算是安全的一侧。"""
        previous = {entry.node_id: entry for entry in self.entries}
        continuous = self._replaced_at_ms is not None and 0 <= now_ms - self._replaced_at_ms <= _CONTINUOUS_VIEW_GAP_MS
        nodes = {entry.node_id for entry in entries}
        instances = {entry.instance for entry in entries}
        self.registered_since_ms = {
            entry.node_id: self.registered_since_ms[entry.node_id]
            if entry.create_revision and previous.get(entry.node_id) == entry else now_ms
            for entry in entries
        }
        _observe_gone(self.node_gone_at_ms, previous.keys() - nodes, nodes, now_ms, continuous)
        _observe_gone(
            self.instance_gone_at_ms, {entry.instance for entry in self.entries} - instances, instances, now_ms, continuous,
        )
        self.last_instance = {
            node_id: instance for node_id, instance in self.last_instance.items() if node_id in self.node_gone_at_ms
        } | {entry.node_id: entry.instance for entry in entries}
        self.entries = tuple(entries)
        self._replaced_at_ms = now_ms

    def incumbent(self, node_id: str) -> RegistryEntry | None:
        """这个节点号唯一的一条登记；没有登记、身份歧义或登记不带实例号时为 None。"""
        matches = [entry for entry in self.entries if entry.node_id == node_id]
        return matches[0] if len(matches) == 1 and matches[0].instance else None


class CoalescedRead(Generic[T]):
    """把并发的复核合并成一轮一轮的读。

    节点崩溃后几千名玩家几乎同时回来，各读一次会压垮 etcd。调用者加入的是「下一轮」，那一轮在它到来之后才发出，
    所以与各读一次等价；按时间缓存则不等价：同一个实例可以重新登记回来。
    """

    def __init__(self, read: Callable[[], Awaitable[T]]) -> None:
        self._read = read
        self._next: asyncio.Future[T] | None = None
        self._runner: asyncio.Task | None = None

    async def __call__(self) -> T:
        if self._next is None:
            self._next = asyncio.get_running_loop().create_future()
            if self._runner is None:
                self._runner = asyncio.create_task(self._run(), name="scene-manager-registry-recheck")
        async with asyncio.timeout(RECHECK_WAIT_SEC):
            # 等不及的调用者自己放弃，这一轮读照常收尾，留给同轮的别人。
            return await asyncio.shield(self._next)

    async def _run(self) -> None:
        try:
            while self._next is not None:
                current, self._next = self._next, None
                try:
                    current.set_result(await self._read())
                except Exception as exc:
                    current.set_exception(exc)
                    current.exception()  # 加入者可能都已放弃：取一次，免得报「异常没人取」。
        finally:
            self._runner = None
