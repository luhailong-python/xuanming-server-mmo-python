"""GM 批量回收资产通道的 SQL（对齐 Go ``recall_store.go`` 的派发与重投部分）：派发、领取、重排、终结。"""

from enum import Enum

from google.protobuf.message import DecodeError

from ..data.id_segments import work_shard_filter
from ..trade.errors import AssetOpLeaseLostError, AssetOpPoisonRowError
from ..trade.model import (
    ASSET_OP_MAX_PENDING,
    ASSET_OP_MAX_SPAN,
    OP_STATUS_ABORTED,
    OP_STATUS_APPLIED,
    OP_STATUS_APPLIED_PARTIAL,
    OP_STATUS_REJECTED,
    PendingAssetOp,
)
from .errors import RetryLater
from .model import (
    RECALL_OP_ABORTED,
    RECALL_OP_APPLIED,
    RECALL_OP_PARTIAL,
    RECALL_OP_PENDING,
    RECALL_OP_PLANNED,
    RECALL_OP_REJECTED,
    RECALL_OP_ROLE_GONE,
)
from .recall import RECALL_STREAM_GM_RECALL, recall_line_of

# 重投循环的终态 → 回收指令的终态。不在表里的（自动放弃）不许终结：放弃等于玩家躲够时间就把赃物带回来。
_FINAL_STATUS = {
    OP_STATUS_APPLIED: RECALL_OP_APPLIED,
    OP_STATUS_APPLIED_PARTIAL: RECALL_OP_PARTIAL,
    OP_STATUS_REJECTED: RECALL_OP_REJECTED,
    OP_STATUS_ABORTED: RECALL_OP_ABORTED,
}
_FRESH_ATTEMPTS = 3  # 投递不到这么多次的先排，积压的老行饿不死新行


_DB_NOW_MS = "CAST(UNIX_TIMESTAMP(NOW(3)) * 1000 AS UNSIGNED)"
# 角色护栏在流水库里的副本，版本更大才覆盖。version 放最后赋值：前面的条件要看到改之前的值。
_APPLY_FENCE = (
    "INSERT INTO role_fence(player_id,account,owner_revision,freeze_token,freeze_final,version,home_zone,updated_ms) "
    f"VALUES (%s,UNHEX(%s),%s,%s,%s,%s,%s,{_DB_NOW_MS}) ON DUPLICATE KEY UPDATE "
    + ",".join(f"{column}=IF(VALUES(version)>version,VALUES({column}),{column})" for column in (
        "account", "owner_revision", "freeze_token", "freeze_final", "home_zone", "updated_ms", "version")))


def _owned_players(shards) -> tuple[str, tuple[int, ...]]:
    """只看归本副本那几片玩家的条件；None 是全部。"""
    return ("1=1", ()) if shards is None else work_shard_filter("MOD(player_id,64)", shards)


class RecallDispatch(Enum):
    SENT = "sent"  # 已改成 PENDING，等重投循环投递
    LOST = "lost"  # 这一行已被取消，或别的副本派走了
    DEFERRED = "deferred"  # 角色冻结中，或这名玩家没了结的回收太多
    ROLE_GONE = "role_gone"  # 角色已删或不存在，没有东西可回收，已终结


class _SqlRecallChannelMixin:
    """挂在 SqlStore 上。``list_due_ops`` 到 ``finalize_op`` 是 ``trade.asset_loop.AssetOpLoop`` 要的存储接口。"""

    # -- role fence participant ------------------------------------------------------------------------
    async def _apply_fence_copy(self, cursor, state: dict) -> tuple[str, int, int]:
        """把目录里读到的护栏状态写进副本并锁住这一行，返回其中较新那份的 (账号, 冻结令牌, 版本)。"""
        await cursor.execute(_APPLY_FENCE, (state["player_id"], state["account"].encode().hex(), state["owner_revision"],
                                            state["freeze_token"], int(state["freeze_final"]), state["version"],
                                            state["home_zone"]))
        await cursor.execute("SELECT account,freeze_token,version FROM role_fence WHERE player_id=%s FOR UPDATE",
                             (state["player_id"],))
        account, token, version = await cursor.fetchone()
        return bytes(account).decode(), int(token), int(version)

    async def apply_recall_fence(self, state: dict) -> None:
        await self._tx(self.ledger, lambda cursor: self._apply_fence_copy(cursor, state))

    async def prepare_recall_freeze(self, state: dict, dry_run: bool) -> bool:
        """删角、寄售、注销之前问：这名角色有没有没结束的 GM 回收（Go ``recallFenceParticipant``）。

        目录和流水不在一个库，所以流水库自己留一份护栏副本，和别的参与方一样先冻结、再答。不是试探时，答「没有」就表示
        副本已经冻住：之后的派发都会撞上它，不会出现问完说没有、随后又派出去。
        """
        async def work(cursor):
            if not dry_run and (await self._apply_fence_copy(cursor, state))[1:] != (state["freeze_token"], state["version"]):
                raise RetryLater("a newer role fence state is already here")
            await cursor.execute("SELECT op_id FROM gm_recall_op WHERE player_id=%s AND status IN (%s,%s) LIMIT 1",
                                 (state["player_id"], RECALL_OP_PLANNED, RECALL_OP_PENDING))
            return await cursor.fetchone() is not None

        return await self._tx(self.ledger, work)

    # -- dispatch ------------------------------------------------------------------------------------
    async def list_planned_recall_ops(self, now_ms: int, limit: int, *, owned_shards=None) -> list[tuple[int, int]]:
        shard_sql, shards = _owned_players(owned_shards)
        _, rows = await self._one(
            self.ledger, f"SELECT op_id,player_id FROM gm_recall_op WHERE status=%s AND next_attempt_ms<=%s AND {shard_sql} "
            "ORDER BY next_attempt_ms,op_id LIMIT %s", (RECALL_OP_PLANNED, now_ms, *shards, limit))
        return [(int(op_id), int(player_id)) for op_id, player_id in rows]

    async def defer_planned_recall_op(self, op_id: int, until_ms: int, now_ms: int) -> None:
        await self._one(self.ledger, "UPDATE gm_recall_op SET next_attempt_ms=%s,updated_ms=%s WHERE op_id=%s AND status=%s",
                        (until_ms, now_ms, op_id, RECALL_OP_PLANNED))

    async def dispatch_recall_op(self, op_id: int, player_id: int, now_ms: int) -> RecallDispatch:
        """PLANNED → PENDING：持角色护栏锁给这一行分配流水号。"""
        key = (player_id, RECALL_STREAM_GM_RECALL)
        _, rows = await self._one(self.ledger, "SELECT 1 FROM gm_recall_seq WHERE player_id=%s AND stream=%s", key)
        if not rows:  # 单独一笔先建好；行一经建立永不删除，号才不会重发
            await self._locked(self.ledger, "INSERT IGNORE INTO gm_recall_seq(player_id,stream,next_seq,updated_ms,epoch) "
                               "VALUES (%s,%s,1,%s,%s)", (*key, now_ms, now_ms))

        state = await self.role_fence_state(player_id)

        async def work(cursor):
            if state is None:
                return RecallDispatch.ROLE_GONE
            # 目录里的状态是刚才读的，删角可能已经在这之后冻结了副本：锁住副本，按两者里较新的那份判
            account, token, _ = await self._apply_fence_copy(cursor, state)
            # 不看归属：回收的是这名角色，不管现在归谁。只判冻结和删除
            if token:
                return RecallDispatch.DEFERRED
            if not account:
                return RecallDispatch.ROLE_GONE
            await cursor.execute("SELECT next_seq,epoch FROM gm_recall_seq WHERE player_id=%s AND stream=%s FOR UPDATE", key)
            next_seq, epoch = (int(value) for value in await cursor.fetchone())
            if not next_seq or not epoch:
                raise RuntimeError(f"corrupt gm_recall_seq row player={player_id}")
            await cursor.execute("SELECT COUNT(*),COALESCE(MIN(seq),0) FROM gm_recall_op WHERE player_id=%s AND stream=%s "
                                 "AND stream_epoch=%s AND status=%s", (*key, epoch, RECALL_OP_PENDING))
            pending, oldest = (int(value) for value in await cursor.fetchone())
            if pending >= ASSET_OP_MAX_PENDING or pending and next_seq - oldest >= ASSET_OP_MAX_SPAN:
                return RecallDispatch.DEFERRED
            # last_send_ms 从这里起算：它是 0 的话，从没投出去过的行永远判不了「安静」，人工终结不了
            await cursor.execute(
                "UPDATE gm_recall_op SET status=%s,seq=%s,stream_epoch=%s,next_attempt_ms=%s,updated_ms=%s,"
                "last_send_ms=GREATEST(last_send_ms,%s) WHERE op_id=%s AND status=%s",
                (RECALL_OP_PENDING, next_seq, epoch, now_ms, now_ms, now_ms, op_id, RECALL_OP_PLANNED))
            if cursor.rowcount != 1:
                return RecallDispatch.LOST
            await cursor.execute("UPDATE gm_recall_seq SET next_seq=next_seq+1,updated_ms=%s WHERE player_id=%s AND stream=%s",
                                 (now_ms, *key))
            return RecallDispatch.SENT

        outcome = await self._tx(self.ledger, work)
        if outcome is not RecallDispatch.ROLE_GONE:
            return outcome
        audit_id, _ = await self.allocate(1)
        closed = await self._tx(self.ledger, lambda cursor: self._settle_recall_op(
            cursor, op_id, RECALL_OP_PLANNED, RECALL_OP_ROLE_GONE, audit_id, now_ms))
        return outcome if closed else RecallDispatch.LOST

    # -- redelivery ----------------------------------------------------------------------------------
    async def list_due_ops(self, now_ms: int, limit: int, *, owned_shards=None) -> list[tuple[int, int]]:
        shard_sql, shards = _owned_players(owned_shards)
        found: dict[tuple[int, int], None] = {}
        for comparison in ("<", ">="):
            if len(found) < limit:
                _, rows = await self._one(
                    self.ledger, "SELECT op_id,player_id FROM gm_recall_op WHERE status=%s AND next_attempt_ms<=%s AND lease_until_ms<%s "
                    f"AND attempts{comparison}%s AND {shard_sql} ORDER BY next_attempt_ms,op_id LIMIT %s",
                    (RECALL_OP_PENDING, now_ms, now_ms, _FRESH_ATTEMPTS, *shards, limit - len(found)))
                found.update(dict.fromkeys((int(op_id), int(player_id)) for op_id, player_id in rows))
        return list(found)

    async def list_pending_ops(self, player_id: int, limit: int) -> list[int]:
        """这名玩家投出去还没了结的，落地唤醒用；不看下次投递时刻和租约。"""
        _, rows = await self._one(self.ledger, "SELECT op_id FROM gm_recall_op WHERE player_id=%s AND status=%s ORDER BY op_id LIMIT %s",
                                  (player_id, RECALL_OP_PENDING, limit))
        return [int(op_id) for op_id, in rows]

    async def claim_op(self, op_id: int, player_id: int, now_ms: int, lease_until_ms: int, poison_until_ms: int,
                       token: int) -> PendingAssetOp | None:
        """领取一行并持有租约；没领到回 None。上一个持有者可能一直发到租约到期，所以把它并进 last_send_ms。"""
        claimed, _ = await self._one(
            self.ledger, "UPDATE gm_recall_op SET last_send_ms=GREATEST(last_send_ms,lease_until_ms),lease_until_ms=%s,lease_token=%s "
            "WHERE op_id=%s AND status=%s AND lease_until_ms<%s",
            (lease_until_ms, token, op_id, RECALL_OP_PENDING, now_ms))
        if claimed != 1:
            return None
        _, rows = await self._one(
            self.ledger, "SELECT stream,stream_epoch,seq,tx_type,payload,attempts,deadline_ms,last_reason,created_ms,last_send_ms "
            "FROM gm_recall_op WHERE op_id=%s AND status=%s AND lease_token=%s", (op_id, RECALL_OP_PENDING, token))
        if not rows:
            return None
        stream, epoch, seq, tx_type, payload, attempts, deadline_ms, last_reason, created_ms, last_send_ms = rows[0]
        try:
            bundle = self.protocol.parse("AssetBundle", bytes(payload))
        except DecodeError as error:
            await self._one(self.ledger, "UPDATE gm_recall_op SET last_outcome=0,next_attempt_ms=%s,lease_until_ms=0 "
                            "WHERE op_id=%s AND lease_token=%s AND status=%s",
                            (poison_until_ms, op_id, token, RECALL_OP_PENDING))
            raise AssetOpPoisonRowError(f"recall op {op_id}: undecodable payload") from error
        return PendingAssetOp(
            op_id=op_id, player_id=player_id, stream=int(stream), stream_epoch=int(epoch), seq=int(seq), correlation_id=op_id,
            tx_type=int(tx_type), bundle=bundle, attempts=int(attempts), deadline_ms=int(deadline_ms), lease_token=token,
            last_reason=int(last_reason), created_ms=int(created_ms), last_send_ms=int(last_send_ms))

    async def reschedule_op(self, op: PendingAssetOp, next_attempt_ms: int, outcome: int, reason: int, durable: bool,
                            local: bool, now_ms: int) -> None:
        """local 表示这次没有真的发出去（玩家不在线），不推进 last_send_ms。"""
        changed, _ = await self._one(
            self.ledger, "UPDATE gm_recall_op SET attempts=attempts+1,next_attempt_ms=%s,lease_until_ms=0,durable=%s,last_outcome=%s,"
            "last_reason=%s,updated_ms=%s,last_send_ms=GREATEST(last_send_ms,%s) WHERE op_id=%s AND status=%s AND lease_token=%s",
            (next_attempt_ms, int(durable), outcome, reason, now_ms, 0 if local else now_ms, op.op_id, RECALL_OP_PENDING,
             op.lease_token))
        if changed != 1:
            raise AssetOpLeaseLostError(f"recall op {op.op_id} lease lost")

    async def finalize_op(self, op: PendingAssetOp, final_status: int, outcome: int, reason: int, *, snapshot,
                          sql_committed: bool, durable: bool, now_ms: int) -> bool:
        """凭 SQL 已提交账本里的收据终结；扣到多少只认收据明细，不按请求金额记账。"""
        if not sql_committed or not durable:
            raise ValueError(f"recall op {op.op_id}: finalize without SQL commit proof")
        target, line = _FINAL_STATUS[final_status], None
        if target in (RECALL_OP_APPLIED, RECALL_OP_PARTIAL):
            line = recall_line_of(op.bundle, snapshot)
            if line is None:
                raise ValueError(f"recall op {op.op_id}: committed without a matching recall line")
        audit_id, _ = await self.allocate(1)
        return await self._tx(self.ledger, lambda cursor: self._settle_recall_op(
            cursor, op.op_id, RECALL_OP_PENDING, target, audit_id, now_ms, line=line, answer=(outcome, reason)))
