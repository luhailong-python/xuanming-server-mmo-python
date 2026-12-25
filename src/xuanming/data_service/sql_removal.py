"""删角的两阶段、墓碑之后的收尾，以及后台接着做（对齐 Go ``account_role_removal.go`` / ``player_purge.go`` / ``settleRemovedRole``）。

``account_role_removal`` 是待办行：和准备令牌在同一个事务里先写，名字放掉、存档与六个参与方的个人数据都清完才删。
中途崩溃、超时、换进程，都由 ``resume_removals`` 按它接着做。
"""

import asyncio
import logging

from . import metrics, names
from .errors import Conflict, DirectoryError, Invalid, Missing, RetryLater
from .model import MAX_UINT64, removal_token, valid_account
from .role_fence import BLOCKED, RETRY

logger = logging.getLogger(__name__)

MAX_REMOVE_BATCH = 100
SETTLE_TIMEOUT_SEC = 4.0  # removedRoleSettleTimeout

_DB_NOW_MS = "CAST(UNIX_TIMESTAMP(NOW(3)) * 1000 AS UNSIGNED)"
_FENCE_COLUMNS = "account,role_proto,owner_revision,trade_listing_id,prepare_token,fence_version"


class _SqlRemovalMixin:
    """挂在 SqlStore 上的删角编排。``fences`` 没装配时删角、寄售、注销预检一律回「稍后再试」。"""

    fences = None  # role_fence.FenceCoordinator

    # -- fence state ---------------------------------------------------------------------------------
    def _fence_state(self, player_id: int, row) -> dict:
        owned = self._decode(player_id, *row[:5], self.role_type)
        return {
            "player_id": player_id,
            "account": owned.account,
            "owner_revision": owned.owner_revision,
            "freeze_token": owned.trade_listing_id or owned.prepare_token,
            "version": int(row[5]),
            "home_zone": int(self.role_type.FromString(owned.role).zone_id),
            "freeze_final": bool(owned.trade_listing_id),
        }

    async def role_fence_state(self, player_id: int) -> dict | None:
        """读取角色护栏状态（含已删角墓碑，account 为空串）；没有这名角色返回 None。"""
        _, rows = await self._one(self.shards.player(player_id), f"SELECT {_FENCE_COLUMNS} FROM account_role WHERE player_id=%s",
                                  (player_id,))
        return self._fence_state(player_id, rows[0]) if rows else None

    async def _lock_fence(self, cursor, player_id: int) -> dict | None:
        await cursor.execute(f"SELECT {_FENCE_COLUMNS} FROM account_role WHERE player_id=%s FOR UPDATE", (player_id,))
        row = await cursor.fetchone()
        return self._fence_state(player_id, row) if row is not None else None

    async def _set_prepare_token(self, cursor, state: dict, token: int) -> dict:
        """写准备令牌（0 = 撤销）并把护栏版本加 1，返回写完之后的状态。"""
        await cursor.execute(
            f"UPDATE account_role SET prepare_token=%s,fence_version=fence_version+1,updated_ms={_DB_NOW_MS} "
            "WHERE player_id=%s", (token, state["player_id"]))
        return {**state, "freeze_token": token, "version": state["version"] + 1}

    def _push_fence(self, state: dict | None) -> None:
        if state is not None and self.fences is not None:
            self.fences.push(state)

    # -- removal -------------------------------------------------------------------------------------
    async def remove_roles(self, account: str, roles: list[tuple[int, int]]) -> None:
        """删角：有挂起抛 Conflict（令牌已撤），参与方没问全抛 RetryLater（令牌留着，重放或后台接着做）。"""
        ordered = sorted(roles)
        if (not valid_account(account) or not 0 < len(ordered) <= MAX_REMOVE_BATCH
                or not all(player_id and revision for player_id, revision in ordered)
                or len({player_id for player_id, _ in ordered}) != len(ordered)):
            raise Invalid("remove")
        if self.fences is None:
            raise RetryLater("role fence coordinator is not assembled")
        for index, (player_id, revision) in enumerate(ordered):
            try:
                await self._remove_role(account, player_id, revision)
            except (Conflict, Missing) as error:
                if index:  # 前面的角色已经删了，不能回确定的拒绝
                    raise RetryLater("part of the batch is already removed") from error
                raise

    async def _remove_role(self, account: str, player_id: int, revision: int) -> bool:
        """删一名角色。抛错 = 没删成；返回值 = 墓碑之后的收尾这一次做完没有，没做完由后台接着做。"""
        state = await self._begin_removal(account, player_id, revision)
        if state is None:
            return True
        if state["account"]:
            outcome, _ = await self.fences.ask(state)
            if outcome == RETRY:
                raise RetryLater("role fence participants did not all answer")
            try:
                if outcome == BLOCKED:
                    raise Conflict("role has pending business")
                await self._finish_removal(state)
            except Conflict:
                # 有挂起，或者问的这段时间里又有实例进场：令牌不能留着，否则重放和后台永远停在这里。
                if not await self._abort_removal(state):
                    raise
        await self._reap_own_ref(account, player_id)
        # 收尾不跟着调用方一起取消：墓碑已经提交，调用方走了也要清。
        settle = asyncio.create_task(self._settle_removed_role(player_id))
        self._settling.add(settle)
        settle.add_done_callback(self._settling.discard)
        return await asyncio.shield(settle)

    async def _begin_removal(self, account: str, player_id: int, revision: int) -> dict | None:
        """第 1 步：核归属与入场登记，写准备令牌和待办行。返回墓碑表示已经删过，None 表示没有这名角色。"""
        async def work(cursor):
            state = await self._lock_fence(cursor, player_id)
            if state is None or not state["account"]:
                return state
            if state["account"] != account or state["owner_revision"] != revision:
                raise Conflict("role ownership changed")
            if revision == MAX_UINT64:
                raise RuntimeError("owner_revision exhausted")
            token = removal_token(player_id)
            if state["freeze_token"] == token:  # 重放或后台接着做：令牌和待办行都在，只再问一遍参与方
                return state
            if state["freeze_token"]:
                raise Conflict("role is frozen")
            if await self._rename_open_tx(cursor, player_id):
                raise RetryLater("rename in progress")
            await self._require_closed_admissions(cursor, player_id)
            await cursor.execute(
                "INSERT INTO account_role_removal(player_id,account,owner_revision,started_ms) "
                f"VALUES (%s,%s,%s,{_DB_NOW_MS})", (player_id, account, revision))
            return await self._set_prepare_token(cursor, state, token)

        return await self._tx(self.shards.player(player_id), work)

    @staticmethod
    async def _require_closed_admissions(cursor, player_id: int) -> None:
        await cursor.execute("SELECT scene_instance_id FROM account_role_admission "
                             "WHERE player_id=%s AND closed_through<highest_generation LIMIT 1", (player_id,))
        if await cursor.fetchone() is not None:
            raise Conflict("open role admission exists")

    async def _lock_removing(self, cursor, state: dict) -> dict | None:
        """锁角色行并复核第 1 步的令牌与版本。None 表示别的路径已经写了墓碑，这次删角算成功。"""
        current = await self._lock_fence(cursor, state["player_id"])
        if current is None:
            raise Missing(state["player_id"])
        if not current["account"]:
            return None
        if not current["freeze_token"]:  # 别的路径因为有挂起放弃了
            raise Conflict("removal was abandoned")
        if (current["freeze_token"], current["version"]) != (state["freeze_token"], state["version"]):
            raise RetryLater("removal was restarted")
        return current

    async def _finish_removal(self, state: dict) -> None:
        """全部参与方通过之后写墓碑。墓碑永久保留：这个 player_id 不能再建角。待办行留着，收尾做完才删。"""
        async def work(cursor):
            current = await self._lock_removing(cursor, state)
            if current is None:
                return None
            await self._require_closed_admissions(cursor, state["player_id"])
            await cursor.execute(
                "UPDATE account_role SET account='',owner_revision=owner_revision+1,trade_listing_id=0,"
                f"prepare_token=0,fence_version=fence_version+1,updated_ms={_DB_NOW_MS} WHERE player_id=%s",
                (state["player_id"],))
            return {**current, "account": "", "owner_revision": current["owner_revision"] + 1,
                    "freeze_token": 0, "version": current["version"] + 1}

        self._push_fence(await self._tx(self.shards.player(state["player_id"]), work))

    async def _abort_removal(self, state: dict) -> bool:
        """放弃删角：撤令牌、删待办行，角色回到没开始删的样子。返回 True 表示其实已经是墓碑，删角算成功。"""
        async def work(cursor):
            current = await self._lock_removing(cursor, state)
            if current is None:
                return None
            await cursor.execute("DELETE FROM account_role_removal WHERE player_id=%s", (state["player_id"],))
            return await self._set_prepare_token(cursor, current, 0)

        thawed = await self._tx(self.shards.player(state["player_id"]), work)
        self._push_fence(thawed)
        return thawed is None

    # -- after the tombstone ---------------------------------------------------------------------------
    async def _settle_removed_role(self, player_id: int) -> bool:
        """放名字 → 清数据 → 删待办行。任何一步没做完都返回 False，待办行留着。每一步都可重复。"""
        step = "release_name"
        try:
            async with asyncio.timeout(SETTLE_TIMEOUT_SEC):
                tombstone = await self._read_tombstone(player_id)
                if tombstone is not None:
                    await self._release_removed_name(player_id)
                    step = "purge_data"
                    await self._purge_player_store(player_id)
                    if self.fences is None or not await self.fences.purge(tombstone):
                        raise RuntimeError("not every participant purged the role yet")
                step = "drop_removal_row"
                await self._drop_removal(player_id)
                return True
        except Exception as error:
            metrics.REMOVAL_SETTLE_FAILURES.inc(step=step)
            logger.error("[account-role-removal] removed role is not settled yet, the resume loop retries: "
                         "player=%d step=%s: %r", player_id, step, error)
            return False

    async def _read_tombstone(self, player_id: int) -> dict | None:
        """在役角色的名字和数据绝不清：不是墓碑就报错。没有角色行算清完。"""
        state = await self.role_fence_state(player_id)
        if state is not None and state["account"]:
            raise RuntimeError("the role is not removed")
        return state

    async def _release_removed_name(self, player_id: int) -> None:
        """按墓碑里留着的原名删名字行，不看预留还是已绑定；名字已经归了别人的不动。"""
        owned = await self._read_owner(player_id)
        name = self.role_type.FromString(owned.role).name
        if not name:
            return
        _, norm, _ = names.normalize(name)
        if not norm:
            logger.error("[player-name] name of a removed role cannot be normalized, clean it by hand: player=%d",
                         player_id)
            return
        await self._locked(self.shards.name(norm), "DELETE FROM player_name WHERE player_id=%s AND name_norm=%s",
                           (player_id, norm))
        await self._locked(self.shards.player(player_id), "DELETE FROM player_name_owner WHERE player_id=%s AND name_norm=%s",
                           (player_id, norm))

    async def _purge_player_store(self, player_id: int) -> None:
        """删落点存档库里的全部行；没有路由 = 从没写过存档。"""
        route = await self.route_detail(player_id)
        if route is not None:
            pool = self.storage_pools.get(route[1])
            if pool is None:
                raise RuntimeError(f"storage pool unavailable: {route[1]}")
            await self._one(pool, "DELETE FROM player_store WHERE player_id=%s", (player_id,))

    async def _drop_removal(self, player_id: int) -> None:
        async def work(cursor):
            state = await self._lock_fence(cursor, player_id)
            if state is not None and state["account"]:
                raise RuntimeError("the role is not removed, keeping its removal row")
            await cursor.execute("DELETE FROM account_role_rename WHERE player_id=%s", (player_id,))
            await cursor.execute("DELETE FROM account_role_removal WHERE player_id=%s", (player_id,))

        await self._tx(self.shards.player(player_id), work)

    async def resume_removals(self, older_than_ms: int, limit: int) -> dict[str, int]:
        """接着做开始超过 ``older_than_ms`` 的删角：没写墓碑的重走一遍，写了的接着收尾。多副本靠角色行锁和令牌串行。"""
        out = {"finished": 0, "abandoned": 0, "unsettled": 0, "failed": 0}
        if self.fences is None:
            return out
        rows = await self._sweep_shards(
            "SELECT player_id,account,owner_revision FROM account_role_removal "
            f"WHERE started_ms+%s<{_DB_NOW_MS} ORDER BY started_ms LIMIT %s", (older_than_ms,), limit)
        for player_id, account, revision in rows:
            try:
                settled = await self._remove_role(bytes(account).decode(), player_id, revision)
                out["finished" if settled else "unsettled"] += 1
            except Conflict:
                out["abandoned"] += 1
            except Exception as error:
                level = logging.INFO if isinstance(error, DirectoryError) else logging.ERROR
                logger.log(level, "[account-role-removal] resume failed: player=%d: %r", player_id, error)
                out["failed"] += 1
        for result, count in out.items():
            metrics.REMOVAL_RESUME.inc(count, result=result)
        return out

    async def close(self) -> None:
        """等在途的收尾做完（各自至多 4 秒），再关协调者。"""
        await asyncio.gather(*self._settling)
        if self.fences is not None:
            await self.fences.close()

    # -- account deletion precheck ---------------------------------------------------------------------
    async def _role_blockers(self, player_id: int) -> list[str] | None:
        """一名角色有没有挂起；None 表示没问全。只试探，目录和副本都不写。"""
        state = await self.role_fence_state(player_id)
        if state is None or not state["account"]:
            return []
        if state["freeze_token"]:
            return ["role_listed" if state["freeze_final"] else "role_preparing"]
        # 参与方按令牌的种类选判据：删角令牌走删角的挂起全集，过户令牌走过户的。
        outcome, reasons = await self.fences.ask({**state, "freeze_token": removal_token(player_id)}, dry_run=True)
        return None if outcome == RETRY else reasons
