"""进场、离场的审计快照请求（对齐 C++ snapshot_system.cpp 与 audit_snapshot_policy.h）。

这里只领号、写一条请求，随存盘交给存档节点：整档、提交时刻和大小由它在同一笔事务里按提交后的行填，再从发件箱投出去。
只影响审计证据：领不到号就少一份，绝不挡存盘。
"""

from __future__ import annotations

import asyncio
import logging
import time

from ..metrics import Counter

logger = logging.getLogger(__name__)
_DROPPED = Counter(
    "scene_audit_outbox_records_dropped_total",
    "Audit records dropped on this scene node by reason; the change each one describes still takes effect. Should stay 0.",
    {"reason": ("no_id",)})

SNAPSHOT_LOGIN, SNAPSHOT_LOGOUT = 1, 2
SAMPLE_ALL = 1000
_SCHEMA_VERSION = "v1"
_ID_TIMEOUT_SECONDS = 1.0
_MASK64 = (1 << 64) - 1


def _mix_for_sampling(value: int) -> int:
    value ^= value >> 30
    value = value * 0xBF58476D1CE4E5B9 & _MASK64
    value ^= value >> 27
    value = value * 0x94D049BB133111EB & _MASK64
    return value ^ value >> 31


class SceneAuditSnapshots:
    def __init__(self, protocol, zone_id: int, allocate_id, *, login=True, logout=True, sample_per_mille=SAMPLE_ALL) -> None:
        self.protocol = protocol
        self.zone_id = zone_id
        self.allocate_id = allocate_id
        self.enabled = {SNAPSHOT_LOGIN: login, SNAPSHOT_LOGOUT: logout}
        self.sample_per_mille = sample_per_mille

    async def request(self, player_id: int, trigger: int) -> tuple:
        """返回要随下一笔存盘带走的快照请求；关了、没抽中、没领到号都返回空。"""
        # 按 player_id 稳定抽样：同一玩家要么一直拍、要么一直不拍，进场和离场成对。
        if not self.enabled[trigger] or _mix_for_sampling(player_id) % SAMPLE_ALL >= self.sample_per_mille:
            return ()
        try:
            async with asyncio.timeout(_ID_TIMEOUT_SECONDS):
                snapshot_id = await self.allocate_id()
        except Exception:
            _DROPPED.inc(reason="no_id")
            logger.exception(
                "[SnapshotSystem] snapshot id not available, skipping snapshot (metric=snapshot_refused_no_id) player_id=%s trigger=%s",
                player_id, trigger,
            )
            return ()
        return (self.protocol.message(
            "PlayerSnapshotEntry", snapshot_id=snapshot_id, player_id=player_id, snapshot_time=int(time.time()),
            trigger=trigger, schema_version=_SCHEMA_VERSION, zone_id=self.zone_id,
        ),)
