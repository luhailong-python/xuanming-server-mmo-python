"""账号到角色的索引 ``account_role_ref`` 与它的后台清扫（对齐 Go ``account_role_ref.go``）。

不变量：索引包含全部归属真相。真相永远是 ``account_role.account``，索引只用来列角色，读列表时按真相过滤。所以写索引必须先于
提交点，删索引必须能证明这个账号不会再因为在途的写拥有这名角色。证明分三种，都只在读完索引之后读真相：

- ACTIVE：只有提交点之后才会变成 ACTIVE。真相不是这个账号，就是已经易主或删除。
- PENDING、``tx_id`` 为 0（建角）：角色行已存在且不是这个账号，严格插入不会再成功。没有角色行时，过了宽限期才写一条墓碑挡住
  迟到的建角。墓碑不可逆，写之前先找这名角色「提交过」的证据，有证据或证据核不全就标成保留等人看，不写也不删。
- PENDING、``tx_id`` 非 0（过户）：寄售走到 TRANSFERRED / CANCELLED、真相又不是这个账号，这笔过户就不会再提交。

重新占用可能发生在证明之后，所以删除按 nonce 比较：任何写都换 nonce，读到的不再是当前值就什么都不做。账号片（索引、账号目录）
与玩家片（角色、寄售）的读写各在各的事务里，不跨。
"""

import asyncio
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from enum import Enum
import logging
import random

from . import metrics
from .errors import Full
from .model import INITIAL_OWNER_EPOCH, INITIAL_SAVE_SEQ, TRADE_CANCELLED, TRADE_TRANSFERRED

logger = logging.getLogger(__name__)

_DB_NOW_MS = "CAST(UNIX_TIMESTAMP(NOW(3)) * 1000 AS UNSIGNED)"
REF_PENDING, REF_ACTIVE = 1, 2
MAX_REF_ROWS = 100  # 一个账号的索引硬上限，和角色数配置上限相同
PENDING_GRACE_MS = 5 * 60_000  # 远大于 login 一次建角的预算，过了它迟到的建角只可能是挂住的请求
HELD_RECHECK_BATCH = 8  # 每轮复核几条已标保留的，不占扫描名额
_STALE_QUEUE = 1024  # 读路径发现的陈旧索引排队上限，满了就丢，下一次读还会发现
_INITIAL_ROW_KINDS = (0, 4)  # 建角写的写权行与资料行

_REF_COLUMNS = f"account,player_id,state,tx_id,listing_id,home_zone,nonce,created_ms,held_ms,{_DB_NOW_MS}"
_WRITE_PENDING = (
    "INSERT INTO account_role_ref(account,player_id,state,tx_id,listing_id,home_zone,nonce,created_ms)"
    f" VALUES (%s,%s,%s,%s,%s,%s,%s,{_DB_NOW_MS}) ON DUPLICATE KEY UPDATE state=VALUES(state),tx_id=VALUES(tx_id),"
    "listing_id=VALUES(listing_id),home_zone=VALUES(home_zone),nonce=VALUES(nonce),created_ms=VALUES(created_ms),"
    "held_ms=0,held_reason=''")
# 已有的行只在没有在途过户（tx_id 为 0）或属于本笔过户时才改：别的过户刚把它改成 PENDING 的话，盖成 ACTIVE 会被后台当陈旧删掉，
# 那笔过户提交之后买家就没有索引了。tx_id 放最后赋值：前面的条件要看到改之前的值。
_ACTIVATE = (
    "INSERT INTO account_role_ref(account,player_id,state,tx_id,listing_id,home_zone,nonce,created_ms)"
    f" VALUES (%s,%s,%s,0,0,0,%s,{_DB_NOW_MS}) ON DUPLICATE KEY UPDATE state=IF(tx_id IN (0,%s),VALUES(state),state),"
    "listing_id=IF(tx_id IN (0,%s),0,listing_id),nonce=IF(tx_id IN (0,%s),VALUES(nonce),nonce),"
    "held_ms=IF(tx_id IN (0,%s),0,held_ms),held_reason=IF(tx_id IN (0,%s),'',held_reason),"
    "tx_id=IF(tx_id IN (0,%s),0,tx_id)")


class RefVerdict(Enum):
    KEPT = "kept"
    DROPPED = "dropped"
    HELD = "held"  # 角色行不在却有提交过的证据，留给人看


@dataclass(frozen=True, slots=True)
class RoleRef:
    account: str
    player_id: int
    state: int
    tx_id: int
    listing_id: int
    home_zone: int
    nonce: int
    age_ms: int  # 由库时钟算出，不依赖本机时钟
    held_ms: int


def new_ref_nonce() -> int:
    return random.getrandbits(63)


def _ref_of(row) -> RoleRef:
    account, player_id, state, tx_id, listing_id, home_zone, nonce, created_ms, held_ms, now_ms = row
    if not player_id or state not in (REF_PENDING, REF_ACTIVE):
        raise RuntimeError("an account_role_ref row is corrupt")
    return RoleRef(bytes(account).decode(), int(player_id), int(state), int(tx_id), int(listing_id), int(home_zone),
                   int(nonce), max(0, int(now_ms) - int(created_ms)), int(held_ms))


class _SqlRefMixin:
    """挂在 SqlStore 上。"""

    # -- read / write --------------------------------------------------------------------------------
    async def _read_refs(self, cursor, account: str) -> list[RoleRef]:
        """一个账号的索引，按 player_id 升序。超过硬上限报错，不截断：截断的列表会漏掉真实角色。"""
        await cursor.execute(f"SELECT {_REF_COLUMNS} FROM account_role_ref WHERE account=%s ORDER BY player_id LIMIT %s",
                             (account, MAX_REF_ROWS + 1))
        refs = [_ref_of(row) for row in await cursor.fetchall()]
        if len(refs) > MAX_REF_ROWS:
            raise RuntimeError("账号角色目录超过硬上限")
        return refs

    async def _reserve_ref(self, account: str, player: int, zone: int, nonce: int, *, tx_id: int = 0,
                           listing_id: int = 0) -> None:
        """建角与过户的第 1 步：写一条 PENDING 占名额。到上限先删被证明陈旧的再判一次，还是满就抛 Full。"""
        async def work(cursor):
            deletion = await self._lock_directory(cursor, account, True)
            refs = await self._read_refs(cursor, account)
            known = any(ref.player_id == player for ref in refs)
            if known and not tx_id:
                return None  # 建角的重放不动上一次留下的：那一次可能还在途，提交之后靠它才看得见
            if not known and (len(refs) >= self.max_roles or deletion):  # 注销中的账号名额按 0 算
                return refs
            await cursor.execute(_WRITE_PENDING, (account, player, REF_PENDING, tx_id, listing_id, zone, nonce))
            return None

        shard = self.shards.account(account)
        full = await self._tx(shard, work)
        if full is None:
            return
        dropped, failure = await self._reap_refs(full)
        if dropped and await self._tx(shard, work) is None:
            return
        if failure is not None and not dropped:
            raise failure  # 有的证明没读成，不能说是满了，玩家重试可能就过了
        raise Full(account)

    async def _release_own_ref(self, account: str, player: int, nonce: int) -> None:
        """提交点之前失败时退还名额：这次尝试不会再提交，它自己写的那条按 nonce 直接删，不用证明。"""
        try:
            async with asyncio.timeout(0.5):
                await self._one(self.shards.account(account),
                                "DELETE FROM account_role_ref WHERE account=%s AND player_id=%s AND nonce=%s",
                                (account, player, nonce))
        except Exception:
            logger.exception("[account-role-ref] release failed, the background sweep retries: player=%d", player)

    async def _activate_ref(self, account: str, player: int, tx_id: int = 0) -> None:
        """确认真相就是这个账号之后写 ACTIVE。行没了就补：少一条索引这个角色就从列表里消失。"""
        await self._one(self.shards.account(account), _ACTIVATE, (account, player, REF_ACTIVE, new_ref_nonce(), *[tx_id] * 6))

    # -- judge ---------------------------------------------------------------------------------------
    async def _reap_refs(self, refs: Iterable[RoleRef]) -> tuple[int, Exception | None]:
        """逐个判陈旧并删除，返回删了几条与最后一个失败。一条失败不影响别的。"""
        dropped, failure = 0, None
        for ref in refs:
            try:
                dropped += await self._reap_ref(ref) is RefVerdict.DROPPED
            except Exception as error:
                failure = error
                logger.warning("[account-role-ref] judging a ref failed: player=%d: %r", ref.player_id, error)
        return dropped, failure

    async def _reap_ref(self, ref: RoleRef) -> RefVerdict:
        """判这条索引陈旧就删掉；真相就是这个账号时补上没做完的 ACTIVE。证明见文件头。"""
        listing_state = 0
        if ref.state == REF_PENDING and ref.tx_id:
            # 必须先读寄售、后读真相。反过来的话：读到真相是卖家，这时过户提交，再读到寄售已过户，就把买家的索引当陈旧删了
            _, rows = await self._one(self.shards.player(ref.player_id),
                                      "SELECT state FROM account_role_trade WHERE listing_id=%s", (ref.listing_id,))
            listing_state = int(rows[0][0]) if rows else 0
        owned = await self._read_owner(ref.player_id)
        if owned is not None and owned.account == ref.account:
            if ref.state == REF_PENDING:
                await self._promote_ref(ref)
            return RefVerdict.KEPT
        if ref.state == REF_ACTIVE:
            if owned is None:  # ACTIVE 只在提交点之后写，角色行又从不删除：库被人动过
                logger.error("[account-role-ref] active ref without a role row: player=%d", ref.player_id)
                return RefVerdict.KEPT
        elif ref.tx_id:
            if not listing_state:  # 占位之前核过寄售是 FROZEN，它的收据不会删：库被人动过
                logger.error("[account-role-ref] pending transfer ref without its listing: player=%d listing=%d",
                             ref.player_id, ref.listing_id)
            if listing_state not in (TRADE_TRANSFERRED, TRADE_CANCELLED):
                return RefVerdict.KEPT
        elif owned is None:
            if ref.age_ms < PENDING_GRACE_MS:
                return RefVerdict.KEPT
            if evidence := await self._committed_evidence(ref.player_id):
                return await self._hold_ref(ref, evidence)
            if await self._tombstone_missing_role(ref):  # 迟到的建角先提交了，真相就是这个账号
                await self._promote_ref(ref)
                return RefVerdict.KEPT
        dropped, _ = await self._one(self.shards.account(ref.account), "DELETE FROM account_role_ref WHERE account=%s AND player_id=%s AND nonce=%s",
                                     (ref.account, ref.player_id, ref.nonce))
        return RefVerdict.DROPPED if dropped == 1 else RefVerdict.KEPT

    async def _reap_own_ref(self, account: str, player: int) -> None:
        """读这一条再判。过户之后的卖家、撞上别人角色的建角都走它；失败无害，读列表会过滤，后台会再清。"""
        try:
            ref = await self._read_ref(account, player)
            if ref is not None:
                await self._reap_ref(ref)
        except Exception:
            logger.exception("[account-role-ref] reap failed, the background sweep retries: player=%d", player)

    async def _read_ref(self, account: str, player: int) -> RoleRef | None:
        _, rows = await self._one(self.shards.account(account), f"SELECT {_REF_COLUMNS} FROM account_role_ref "
                                  "WHERE account=%s AND player_id=%s", (account, player))
        return _ref_of(rows[0]) if rows else None

    async def _promote_ref(self, ref: RoleRef) -> None:
        await self._one(self.shards.account(ref.account), "UPDATE account_role_ref SET state=%s,tx_id=0,listing_id=0,nonce=%s,held_ms=0,held_reason='' "
                        "WHERE account=%s AND player_id=%s AND nonce=%s",
                        (REF_ACTIVE, new_ref_nonce(), ref.account, ref.player_id, ref.nonce))

    async def _hold_ref(self, ref: RoleRef, evidence: str) -> RefVerdict:
        """标成保留：后台扫描从此跳过它，只在复核名额里轮着重判。标记不改 nonce，在途的写照样能改写它。"""
        held, _ = await self._one(self.shards.account(ref.account), f"UPDATE account_role_ref SET held_ms={_DB_NOW_MS},held_reason=%s "
                                  "WHERE account=%s AND player_id=%s AND nonce=%s AND state=%s",
                                  (evidence, ref.account, ref.player_id, ref.nonce, REF_PENDING))
        if held != 1:
            return RefVerdict.KEPT  # 读完之后又被改写了，下一轮按新状态重判
        if not ref.held_ms:
            logger.error("[account-role-ref] stale create ref kept without a tombstone: the role row is missing but the role "
                         "shows committed evidence, check it by hand: player=%d evidence=%s", ref.player_id, evidence)
        return RefVerdict.HELD

    async def _committed_evidence(self, player: int) -> str:
        """这名角色「提交过」的证据；空串 = 没有。核不全也算有（fail-closed）：写错墓碑等于把真角色永久删掉。"""
        route = await self.route_detail(player)
        if route is None:
            return "no_route"  # 占位之前必有带落点的路由行
        pool = self.storage_pools.get(route[1])
        if pool is None:
            return "storage_not_listed"
        _, rows = await self._one(pool, "SELECT kind,owner_epoch,save_seq FROM player_store WHERE player_id=%s", (player,))
        if any(int(kind) not in _INITIAL_ROW_KINDS or (int(epoch), int(seq)) != (INITIAL_OWNER_EPOCH, INITIAL_SAVE_SEQ)
               for kind, epoch, seq in rows):
            return "store_saved"  # 不是建角写的初始行原样：进过场或存过盘
        norm = await self._owned_norm(player)
        if norm is not None:
            _, rows = await self._one(self.shards.name(norm), "SELECT 1 FROM player_name WHERE name_norm=%s AND player_id=%s "
                                      "AND bound_ms<>0", (norm, player))
            if rows:
                return "name_bound"  # 绑定只在提交点之后做
        # 别的账号片上的索引也是证据，要问遍全部账号片；少问一片就可能给真角色写下墓碑，所以任何一片读失败整次报错。
        rows = await self._all_shards("SELECT 1 FROM account_role_ref WHERE player_id=%s AND state=%s LIMIT 1",
                                      (player, REF_ACTIVE))
        return "ref_active" if rows else ""

    async def _tombstone_missing_role(self, ref: RoleRef) -> bool:
        """角色行还没有就写墓碑，迟到的建角从此撞上已有行被拒。返回 True 表示这个账号的建角已经先提交了。"""
        if not ref.home_zone:
            raise RuntimeError("the create ref has no home zone")
        role = self.role_type(player_id=ref.player_id, zone_id=ref.home_zone).SerializeToString()

        async def work(cursor):
            fence = await self._lock_fence(cursor, ref.player_id)
            if fence is not None:
                return fence["account"] == ref.account
            await cursor.execute(  # 撞主键 = 建角抢先了，报错回滚，下一轮再判
                "INSERT INTO account_role(player_id,account,role_proto,owner_revision,updated_ms,initial_player_commit,"
                f"fence_version) VALUES (%s,'',UNHEX(%s),1,{_DB_NOW_MS},0,1)", (ref.player_id, role.hex()))
            return False

        return await self._tx(self.shards.player(ref.player_id), work)

    # -- sweep ---------------------------------------------------------------------------------------
    def _note_stale_ref(self, account: str, player: int) -> None:
        """读路径发现的陈旧索引交给后台，不耽误登录。"""
        if len(self._stale_refs) < _STALE_QUEUE:
            self._stale_refs[account, player] = None

    async def sweep_stale_refs(self, older_than_ms: int, limit: int) -> None:
        """清陈旧索引一轮：先是读路径发现的，再轮着复核已标保留的，最后用剩下的名额扫超时的 PENDING。

        多副本同时跑靠 nonce 互斥。角色行被人补回来（或证据没了）之后，最迟轮到它的那一轮就收掉，不用人再去摘标记。
        """
        verdicts = Counter()

        async def judge(ref: RoleRef) -> None:
            try:
                verdicts[(await self._reap_ref(ref)).value] += 1
            except Exception:
                verdicts["failed"] += 1
                logger.exception("[account-role-ref] judging a ref failed, the next round retries: player=%d",
                                 ref.player_id)

        scanned = 0
        while self._stale_refs and scanned < limit:
            (account, player), _ = self._stale_refs.popitem()
            ref = await self._read_ref(account, player)
            if ref is not None and not ref.held_ms:
                scanned += 1
                await judge(ref)
        for ref in await self._scan_pending_refs("held_ms>0 ORDER BY held_ms LIMIT %s", HELD_RECHECK_BATCH):
            await judge(ref)
        if scanned < limit:
            for ref in await self._scan_pending_refs(
                    f"held_ms=0 AND created_ms+%s<{_DB_NOW_MS} ORDER BY created_ms LIMIT %s", older_than_ms, limit - scanned):
                await judge(ref)
        if verdicts["dropped"] or verdicts["held"] or verdicts["failed"]:
            logger.warning("[account-role-ref] sweep: dropped=%d held=%d failed=%d",
                           verdicts["dropped"], verdicts["held"], verdicts["failed"])

    async def _report_held_refs(self) -> None:
        """标了保留、等人看的有几条；每片至多数一万条。"""
        rows = await self._all_shards("SELECT COUNT(*) FROM (SELECT 1 FROM account_role_ref WHERE state=%s AND held_ms>0 LIMIT 10000) "
                                      "AS held", (REF_PENDING,))
        metrics.ROLE_REF_HELD.set(sum(count for count, in rows))
        metrics.BACKLOG_COUNTED_AT.mark(count="role_ref_held")

    async def _scan_pending_refs(self, condition: str, *args) -> list[RoleRef]:
        *args, limit = args
        rows = await self._sweep_shards(f"SELECT {_REF_COLUMNS} FROM account_role_ref WHERE state=%s AND {condition}",
                                        (REF_PENDING, *args), limit)
        return [_ref_of(row) for row in rows]
