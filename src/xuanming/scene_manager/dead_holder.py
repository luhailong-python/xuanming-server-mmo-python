"""LeaveScene 判出持有节点已死之后、删 location 之前，释放判死持有者的存档写权（对齐 Go dead_holder_release.go）。

三步顺序不可颠倒：
1. 普通读写权行，记下 (owner_epoch, holder_instance, claim_seq)。没有行，或代次已比 location 这一代新：没有东西要释放。
2. 行里还登记着实例时，向 etcd 做一次线性一致读，看它在不在册、占着哪个节点号：
   - 不在册：走第 3 步；
   - 在册，占着判死的那个节点号（或认不出占哪个号）：判死已经过时，持有进程失租后按原号原实例登记回来了，不释放；
   - 在册，占着别的节点号：写权行停在仍然活着的上一任上（典型是交接源）。等这份 location 的等待走过宽限，再同一刻读到
     location 原文没变、也没有比它旧的交接标记，才走第 3 步。交接源只有凭那份标记的回滚才会重新按更新的代次存盘；
     标记没了、location 没变，那次回滚就再也做不成，围掉它不会丢进度（论证见 Go 文件头与 location-release-binding.md §18.5）。
3. 带第 1 步读到的三列比较并写：抬代次、清持有者。期间被重新认领过就什么都不做。
第 1 步排在第 2 步前面，才保证第 2 步看到「不在册」之后的任何一次认领都会让第 3 步落空。
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import Enum
from typing import Protocol as TypingProtocol

import grpc

from . import keys
from .errors import SceneManagerError
from .metrics import SceneManagerMetrics
from .store import PlayerPlacementStore

logger = logging.getLogger(__name__)

HOLDER_RELEASE_PENDING_PREFIX = "holder_release_pending"

# 「等持有者释放」时建议调用方多久之后再来：由本服务给、不由调用方猜，只有这里知道这份 location 已经等了多久。
# 下限 = 刚请持有节点释放，通常几十毫秒落地；上限与 player_locator 认领清理任务的超时同长，更长没有意义。
_HOLDER_RELEASE_RETRY_MIN_SEC = 2.0
_HOLDER_RELEASE_RETRY_MAX_SEC = 30.0


def clamp_holder_release_retry_sec(delay_sec: float) -> float:
    return min(max(delay_sec, _HOLDER_RELEASE_RETRY_MIN_SEC), _HOLDER_RELEASE_RETRY_MAX_SEC)


@dataclass(frozen=True, slots=True)
class PlayerStoreHolderInfo:
    """DataService.ReadPlayerStoreHolder 返回的写权行三列快照。"""

    owner_epoch: int
    holder_instance: bytes
    claim_seq: int


class PlayerStoreHolderClient(TypingProtocol):
    """DataService 存档写权判死读取与释放最小客户端接口。"""

    async def read_player_store_holder(self, player_id: int) -> PlayerStoreHolderInfo | None: ...

    async def release_dead_player_store_holder(
        self,
        player_id: int,
        owner_epoch: int,
        *,
        seen: PlayerStoreHolderInfo | None = None,
    ) -> None: ...


@dataclass(frozen=True, slots=True)
class JudgedDeadLocation:
    """判出 owner_dead 时读到的那一份 location。"""

    epoch: int
    node_id: str
    raw: bytes
    # 登记或读取这份 location 的等待计时，返回已等多少秒；只在持有实例占着别的节点号时才调，其余路径不碰计时键。
    waited_sec: Callable[[], Awaitable[float]]


class DeadHolderReleaseOutcome(str, Enum):
    """一次判死释放的结果，取值同时是 dead_holder_release_total 的 result 标签。"""

    RELEASED = "released"
    RELEASED_HOLDER_ELSEWHERE = "released_holder_elsewhere"
    NO_ROW = "no_row"
    NEWER_OWNER = "newer_owner"
    HOLDER_ON_JUDGED_NODE = "holder_on_judged_node"
    HOLDER_ELSEWHERE_WAITING = "holder_elsewhere_waiting"
    HANDOFF_MARKER_PRESENT = "handoff_marker_present"
    LOCATION_CHANGED = "location_changed"
    ROW_CHANGED = "row_changed"
    REGISTRY_UNAVAILABLE = "registry_unavailable"
    ERROR = "error"


class DeadHolderReleaseBlockedError(SceneManagerError):
    """现在不能释放，调用方须保留 location 稍后重试。FAILED_PRECONDITION 是正常等待，其余是故障。"""

    def __init__(
        self, outcome: DeadHolderReleaseOutcome, grpc_code: grpc.StatusCode, detail: str, *, retry_after_sec: float = 0.0,
    ) -> None:
        super().__init__(detail)
        self.outcome = outcome
        self.grpc_code = grpc_code
        self.detail = detail
        self.retry_after_sec = retry_after_sec

    @property
    def keeps_location(self) -> bool:
        return self.grpc_code == grpc.StatusCode.FAILED_PRECONDITION


def _pending(outcome: DeadHolderReleaseOutcome, detail: str, retry_after_sec: float = 0.0) -> DeadHolderReleaseBlockedError:
    return DeadHolderReleaseBlockedError(
        outcome, grpc.StatusCode.FAILED_PRECONDITION, f"{HOLDER_RELEASE_PENDING_PREFIX}: {detail}",
        retry_after_sec=retry_after_sec,
    )


def _unavailable(outcome: DeadHolderReleaseOutcome, detail: str) -> DeadHolderReleaseBlockedError:
    return DeadHolderReleaseBlockedError(outcome, grpc.StatusCode.UNAVAILABLE, detail)


class DeadHolderReleaser:
    def __init__(
        self,
        holder_client: PlayerStoreHolderClient,
        node_registry,
        player_store: PlayerPlacementStore,
        *,
        elsewhere_grace_sec: float,
        metrics: SceneManagerMetrics,
    ) -> None:
        self.holder_client = holder_client
        self.node_registry = node_registry
        self.player_store = player_store
        self.elsewhere_grace_sec = elsewhere_grace_sec
        self.metrics = metrics

    async def release_dead_holder(self, player_id: int, judged: JudgedDeadLocation) -> DeadHolderReleaseOutcome:
        """正常返回 = 已释放或没有东西要释放，调用方接着删 location；抛 DeadHolderReleaseBlockedError = 保留 location。"""
        try:
            outcome = await self._release(player_id, judged)
        except DeadHolderReleaseBlockedError as exc:
            self.metrics.inc("dead_holder_release_total", result=exc.outcome.value)
            raise
        self.metrics.inc("dead_holder_release_total", result=outcome.value)
        return outcome

    async def _release(self, player_id: int, judged: JudgedDeadLocation) -> DeadHolderReleaseOutcome:
        Outcome = DeadHolderReleaseOutcome
        try:
            seen = await self.holder_client.read_player_store_holder(player_id)
        except Exception as exc:
            raise _unavailable(Outcome.ERROR, f"read player store holder failed for player {player_id}: {exc}") from exc
        if seen is None:
            return Outcome.NO_ROW
        if seen.owner_epoch > judged.epoch:
            return Outcome.NEWER_OWNER

        released = Outcome.RELEASED
        holder = seen.holder_instance.decode("utf-8", errors="replace")
        if holder:
            try:
                instances = await self.node_registry.read_instances()
            except Exception as exc:
                raise _unavailable(
                    Outcome.REGISTRY_UNAVAILABLE,
                    f"re-checking holder instance {holder} of player {player_id} in etcd failed; not releasing: {exc!r}",
                ) from exc
            if holder in instances:
                # 它在册：本副本对它的消失记录已经过时，作废，之后再消失时屏障重新起算。
                self.node_registry.observations.instance_gone_at_ms.pop(holder, None)
                holder_node = instances[holder]
                if holder_node in ("", judged.node_id):
                    raise _pending(
                        Outcome.HOLDER_ON_JUDGED_NODE,
                        f"player={player_id} holder instance {holder} is registered on node {holder_node!r}, judged-dead node "
                        f"is {judged.node_id}; not releasing its player store claim (owner_epoch={seen.owner_epoch} "
                        f"location_epoch={judged.epoch})",
                    )
                await self._require_elsewhere_releasable(player_id, judged, holder, holder_node)
                released = Outcome.RELEASED_HOLDER_ELSEWHERE

        try:
            await self.holder_client.release_dead_player_store_holder(player_id, judged.epoch, seen=seen)
        except Exception as exc:
            if isinstance(exc, grpc.aio.AioRpcError) and exc.code() == grpc.StatusCode.FAILED_PRECONDITION:
                raise DeadHolderReleaseBlockedError(
                    Outcome.ROW_CHANGED, grpc.StatusCode.FAILED_PRECONDITION,
                    exc.details() or f"player {player_id} store holder row changed before release",
                ) from exc
            raise _unavailable(Outcome.ERROR, f"release dead player store holder failed for player {player_id}: {exc}") from exc
        logger.info(
            "dead player store holder released player=%d location_epoch=%d prev_holder=%s outcome=%s",
            player_id, judged.epoch, holder, released.value,
        )
        return released

    async def _require_elsewhere_releasable(
        self, player_id: int, judged: JudgedDeadLocation, holder: str, holder_node: str,
    ) -> None:
        waited = await judged.waited_sec()
        if waited < self.elsewhere_grace_sec:
            raise _pending(
                DeadHolderReleaseOutcome.HOLDER_ELSEWHERE_WAITING,
                f"player={player_id} holder instance {holder} is registered on node {holder_node}, not on the judged-dead node "
                f"{judged.node_id}; its player store claim is released only after the {self.elsewhere_grace_sec:.0f}s grace "
                f"(waited {waited:.0f}s, location_epoch={judged.epoch})",
                clamp_holder_release_retry_sec(self.elsewhere_grace_sec - waited),
            )
        try:
            location_raw, marker_raw = await self.player_store.read_location_and_handoff(player_id)
        except Exception as exc:
            raise _unavailable(
                DeadHolderReleaseOutcome.ERROR,
                f"re-reading the location and handoff marker of player {player_id} before releasing holder instance {holder} "
                f"failed; not releasing: {exc}",
            ) from exc
        if location_raw != judged.raw:
            raise _pending(
                DeadHolderReleaseOutcome.LOCATION_CHANGED,
                f"player={player_id} location changed after the grace; not releasing the player store claim of holder instance "
                f"{holder} on node {holder_node} (location_epoch={judged.epoch})",
            )
        if marker_raw:
            try:
                marker_epoch = keys.parse_handoff(marker_raw).epoch
            except ValueError:
                marker_epoch = 0  # 写坏的标记按还在算
            if marker_epoch < judged.epoch:
                raise _pending(
                    DeadHolderReleaseOutcome.HANDOFF_MARKER_PRESENT,
                    f"player={player_id} handoff marker {marker_raw!r} is older than location_epoch={judged.epoch} or malformed; "
                    f"the handoff may still be rolled back and adopted by holder instance {holder} on node {holder_node}, "
                    "not releasing its player store claim",
                )
