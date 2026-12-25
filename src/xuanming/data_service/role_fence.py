"""角色护栏协调者：删角、寄售、注销预检先问六个业务有没有挂起，再由它们冻结、清数据（对齐 Go ``rolefencecoord``）。

规格见 C++ 仓 ``docs/design/horizontal-scale-logical-db.md`` §3.5 与 ``docs/design/account-deletion.md`` §6.1。
"""

import asyncio
import logging
import time

from ..grpc_runtime import GrpcClient, sign_service_call
from . import metrics

logger = logging.getLogger(__name__)

PARTICIPANTS = ("guild", "trade", "mail", "match", "player_inbox", "friend")
CALLER = "coordinator"
SERVICE = "/rolefence.RoleFenceParticipant/"
CLEAN, BLOCKED, RETRY = "clean", "blocked", "retry"
# 一轮里并行问全部参与方，单次调用的上限就是这一轮的上限。超时算没问到：令牌与待办行都留着，重放或后台接着做。
PREPARE_TIMEOUT_SEC, DRY_RUN_TIMEOUT_SEC, PUSH_TIMEOUT_SEC, PURGE_TIMEOUT_SEC = 1.5, 0.8, 2.0, 2.0


class FenceCoordinator:
    """``state`` 是 ``role_fence_state`` 的字典，键就是 ``rolefence.RoleFenceState`` 的字段。"""

    def __init__(self, protocol, endpoints: dict[str, str], secret: bytes, *, recall,
                 clock_ms=lambda: time.time_ns() // 1_000_000) -> None:
        if set(endpoints) != set(PARTICIPANTS):  # 少问一方就可能漏掉挂起
            raise ValueError(f"role_fence_participants must be exactly {sorted(PARTICIPANTS)}, got {sorted(endpoints)}")
        self.protocol, self.secret, self.clock_ms = protocol, secret, clock_ms
        self.recall = recall  # 本进程的第七方：GM 回收，护栏副本在流水库（``sql_recall``）。它不清数据，回收要留作审计
        self._clients = {name: GrpcClient(endpoints[name]) for name in PARTICIPANTS}
        self._pushes: set[asyncio.Task] = set()
        for name in PARTICIPANTS:
            for result in ("clean", "blocked", "stale", "unreachable"):
                metrics.ROLE_FENCE_PREPARE.inc(0, participant=name, result=result)
            for result in ("ok", "failed"):
                metrics.ROLE_FENCE_PUSH.inc(0, participant=name, result=result)

    async def _call(self, name: str, method: str, timeout: float, **fields):
        request = self.protocol.message(f"rolefence.{method}Request", **fields)
        path = SERVICE + method
        sign_service_call(path, request, CALLER, self.clock_ms(), self.secret)
        raw = await self._clients[name].call(path, request.SerializeToString(), timeout=timeout)
        return self.protocol.parse(f"rolefence.{method}Response", raw)

    async def _ask(self, name: str, state: dict, dry_run: bool) -> str | None:
        """一方的回答：空串是没有挂起，非空是挂起原因，None 是没问到或者没说清。"""
        try:
            out = await self._call(name, "PrepareRoleFreeze", DRY_RUN_TIMEOUT_SEC if dry_run else PREPARE_TIMEOUT_SEC,
                                   state=state, dry_run=dry_run)
        except Exception as error:
            metrics.ROLE_FENCE_PREPARE.inc(participant=name, result="unreachable")
            logger.error("[role-fence] prepare unreachable: participant=%s player=%d version=%d: %r",
                         name, state["player_id"], state["version"], error)
            return None
        if out.clean and not out.retry and not out.stale:
            metrics.ROLE_FENCE_PREPARE.inc(participant=name, result="clean")
            return ""
        metrics.ROLE_FENCE_PREPARE.inc(participant=name, result="stale" if out.stale else (
            "blocked" if out.blocker and not out.retry else "unreachable"))
        logger.info("[role-fence] prepare not clean: participant=%s player=%d version=%d blocker=%r retry=%s stale=%s",
                    name, state["player_id"], state["version"], out.blocker, out.retry, out.stale)
        return None if out.retry or out.stale else out.blocker or None

    async def _ask_recall(self, state: dict, dry_run: bool) -> str | None:
        try:
            async with asyncio.timeout(PREPARE_TIMEOUT_SEC):
                return "gm_recall_op" if await self.recall.prepare_recall_freeze(state, dry_run) else ""
        except Exception as error:
            logger.error("[role-fence] open recall check failed: player=%d: %r", state["player_id"], error)
            return None

    async def ask(self, state: dict, *, dry_run: bool = False) -> tuple[str, list[str]]:
        """有一方挂起就是 BLOCKED（附各方的原因），否则有一方没问到就是 RETRY，全部通过才是 CLEAN。

        ``dry_run`` 只问不冻结；不带它时，回 CLEAN 就表示各方都已经拒绝这名角色的业务写入。
        """
        answers = await asyncio.gather(*(self._ask(name, state, dry_run) for name in PARTICIPANTS),
                                       self._ask_recall(state, dry_run))
        reasons = [answer for answer in answers if answer]
        if reasons:
            return BLOCKED, reasons
        return (RETRY if None in answers else CLEAN), []

    async def purge(self, state: dict) -> bool:
        """让全部参与方清掉已删角色的个人数据；有一方没清完就是 False，待办行留着，下一轮整组再调。"""
        async def one(name: str) -> bool:
            try:
                out = await self._call(name, "PurgeRemovedRole", PURGE_TIMEOUT_SEC, state=state)
            except Exception as error:
                logger.error("[role-fence] purge unreachable: participant=%s player=%d: %r",
                             name, state["player_id"], error)
                return False
            if out.retry:
                logger.error("[role-fence] purge not finished: participant=%s player=%d", name, state["player_id"])
            return not out.retry

        return all(await asyncio.gather(*(one(name) for name in PARTICIPANTS)))

    def push(self, state: dict) -> None:
        """尽力推送新状态，不等结果；丢了由副本下一次访问自愈。"""
        for push in (*(self._push(name, state) for name in PARTICIPANTS), self._push_recall(state)):
            task = asyncio.create_task(push)
            self._pushes.add(task)
            task.add_done_callback(self._pushes.discard)

    async def _push(self, name: str, state: dict) -> None:
        try:
            out = await self._call(name, "ApplyRoleFence", PUSH_TIMEOUT_SEC, state=state)
            if out.retry:
                raise RuntimeError("participant answered retry")
            metrics.ROLE_FENCE_PUSH.inc(participant=name, result="ok")
        except Exception as error:
            metrics.ROLE_FENCE_PUSH.inc(participant=name, result="failed")
            logger.info("[role-fence] push failed, the replica self-heals: participant=%s player=%d version=%d: %r",
                        name, state["player_id"], state["version"], error)

    async def _push_recall(self, state: dict) -> None:
        try:
            await self.recall.apply_recall_fence(state)
        except Exception as error:
            logger.info("[role-fence] push failed, the replica self-heals: participant=gm_recall player=%d version=%d: %r",
                        state["player_id"], state["version"], error)

    async def close(self) -> None:
        for task in self._pushes:
            task.cancel()
        await asyncio.gather(*self._pushes, return_exceptions=True)
        await asyncio.gather(*(client.close() for client in self._clients.values()))
