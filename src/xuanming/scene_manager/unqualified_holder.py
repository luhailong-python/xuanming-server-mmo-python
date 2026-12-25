"""无资格持有者的带围栏撤销（对齐 Go unqualified_holder_revoke.go；论证见 location-release-binding.md §17）。

location 记着 (节点 X, 代次 E)，X 却从未在 E 下登记成功（登记被拒、交接回滚之后的采纳没做成）时，X 拿不出释放凭证，
等待超时又不授权删 location，这名玩家会永久进不了场。收口按租约的标准做法：由发放租约的一方回收，先在存储侧推进围栏、
再交出位置，不需要 X 配合。正证是「资格原件缺失或属于更早的代次，且没有 E 代标记」与 location、owner_epoch 在同一段脚本里
一起成立：玩家实体只在 E 下登记或采纳成功之后才存在，所以此刻没有任何进程以 E 持有他，也就没有 E 下未落盘的进度。
宽限只决定什么时候去检查，不参与安全性。
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import Enum

from . import keys
from .dead_holder import PlayerStoreHolderClient
from .store import PlayerPlacementStore

logger = logging.getLogger(__name__)

REVOKED = "revoked"
ALREADY_GONE = "already_gone"
_OUTCOMES = {
    1: REVOKED, 0: ALREADY_GONE, -1: "superseded", -2: "epoch_moved", -3: "fence_changed", -4: "fence_not_proof",
    -5: "marker_present",
}


class RevokeVerdict(str, Enum):
    NOT_DUE = "not_due"  # 还没过宽限
    EPOCH_UNPROVEN = "epoch_unproven"  # owner_epoch 键缺失，或与 location 记的不一致
    FENCE_MALFORMED = "fence_malformed"
    QUALIFIED = "qualified"  # 有进程在 E 下登记过，交给释放凭证与同号顶替判定
    FENCE_AHEAD = "fence_ahead"  # 协议写者写不出的形态：数据被动过
    ELIGIBLE = "eligible"


def decide_unqualified_revoke(
    *, waited_sec: float, grace_sec: float, epoch: int, location_epoch: int, fence_raw: bytes = b"",
) -> RevokeVerdict:
    """发撤销脚本之前的只读预判；脚本会把除宽限之外的条件再原子复核一遍。"""
    if waited_sec < grace_sec:
        return RevokeVerdict.NOT_DUE
    if epoch == 0 or location_epoch != epoch:
        return RevokeVerdict.EPOCH_UNPROVEN
    if not fence_raw:
        return RevokeVerdict.ELIGIBLE
    try:
        fence = keys.parse_handoff_fence(fence_raw)
    except UnicodeDecodeError:
        fence = None
    if fence is None:
        return RevokeVerdict.FENCE_MALFORMED
    if fence.owner_epoch == epoch:
        return RevokeVerdict.QUALIFIED
    return RevokeVerdict.FENCE_AHEAD if fence.owner_epoch > epoch else RevokeVerdict.ELIGIBLE


@dataclass(frozen=True, slots=True)
class RevokeTarget:
    """一次撤销要复核的观察值，全部来自调用方本次请求的同一轮读取。"""

    player_id: int
    loc: object
    location_raw: bytes
    revision_tag: str
    owner_revision: int  # 本次请求已观察到的归属修订；0 = 不核
    zone_id: int
    epoch: int  # owner_epoch 键的原值，缺键为 0：不拿 location 记的值补，那等于让 location 自己证明自己
    waited_sec: float


@dataclass(frozen=True, slots=True)
class RevokeResult:
    verdict: RevokeVerdict
    outcome: str = ""  # 只在发了撤销脚本时非空
    error: Exception | None = None

    @property
    def location_gone(self) -> bool:
        """location 已经没了；此时 error 非空只表示摘场景成员没做完。"""
        return self.outcome in (REVOKED, ALREADY_GONE)


class UnqualifiedHolderRevoker:
    def __init__(
        self,
        player_store: PlayerPlacementStore,
        holder_client: PlayerStoreHolderClient,
        remove_scene_player: Callable[[int, int, int], Awaitable[None]],
        *,
        grace_sec: float,
    ) -> None:
        self.player_store = player_store
        self.holder_client = holder_client
        self.remove_scene_player = remove_scene_player
        self.grace_sec = grace_sec

    async def revoke(self, target: RevokeTarget, *, site: str) -> RevokeResult:
        """只在调用方已请过持有节点释放之后调用。"""
        result = await self._revoke(target)
        self._log(target, result, site)
        return result

    async def _revoke(self, target: RevokeTarget) -> RevokeResult:
        facts = dict(
            waited_sec=target.waited_sec, grace_sec=self.grace_sec, epoch=target.epoch,
            location_epoch=int(target.loc.owner_epoch),
        )
        verdict = decide_unqualified_revoke(**facts)
        if verdict != RevokeVerdict.ELIGIBLE:
            return RevokeResult(verdict)
        try:
            fence_raw = await self.player_store.get_handoff_fence(target.player_id)
            verdict = decide_unqualified_revoke(**facts, fence_raw=fence_raw)
            if verdict != RevokeVerdict.ELIGIBLE:
                return RevokeResult(verdict)
            # 先围存档写权行、再推进 Redis 代次。按 E−1 释放：只挡更早的上一任；X 若还能在 E 下登记，按 E 认领照样成功。
            # 比 1 更早的代次不存在。这一步失败就不撤销，下一次重试再来。
            if target.epoch > 1:
                await self.holder_client.release_dead_player_store_holder(target.player_id, target.epoch - 1)
            reply = await self.player_store.revoke_unqualified_holder(
                player_id=target.player_id, location_raw=target.location_raw, epoch=target.epoch,
                observed_fence=fence_raw, revision_tag=target.revision_tag, owner_revision=target.owner_revision,
            )
            outcome = _OUTCOMES[reply]
        except Exception as exc:
            return RevokeResult(verdict, error=exc)
        if outcome in (REVOKED, ALREADY_GONE):
            try:
                await self.remove_scene_player(target.player_id, int(target.loc.scene_id), target.zone_id)
            except Exception as exc:
                return RevokeResult(verdict, outcome, exc)
        return RevokeResult(verdict, outcome)

    def _log(self, target: RevokeTarget, result: RevokeResult, site: str) -> None:
        if result.error is None and result.verdict == RevokeVerdict.NOT_DUE:
            return
        level, message = logging.INFO, "not revoking"
        if result.error is not None:
            level = logging.ERROR
            message = (
                "location is gone but removing the scene member failed" if result.location_gone
                else "check failed; treating as not revoked"
            )
        elif result.outcome == REVOKED:
            level = logging.ERROR
            message = ("holder never qualified for the current owner_epoch; fenced it off (owner_epoch +1) and deleted the "
                       "location")
        elif result.verdict in (RevokeVerdict.FENCE_MALFORMED, RevokeVerdict.FENCE_AHEAD):
            level, message = logging.ERROR, "handoff fence is malformed or ahead of owner_epoch; not revoking"
        logger.log(
            level,
            "[UnqualifiedRevoke] %s: player=%d site=%s holder_zone=%d holder_node=%s scene=%d owner_epoch=%d "
            "location_epoch=%d waited=%.0fs grace=%.0fs verdict=%s outcome=%s err=%s",
            message, target.player_id, site, target.zone_id, target.loc.node_id, target.loc.scene_id, target.epoch,
            target.loc.owner_epoch, target.waited_sec, self.grace_sec, result.verdict.value, result.outcome, result.error,
        )
