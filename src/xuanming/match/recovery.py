"""成局恢复：中断的成局接着走，战斗服崩了的局提前作废，过了截止还没有终局的先向原战斗实例取证再作废。

对照 Go ``logic/global_match.go``（工作租约过期的成局重跑）、``authority/terminal_abort.go``、``ready_recovery.go``（到期作废）、
``logic/global_instance_loss.go``（提前作废）、``logic/global_admission_recovery.go``（点名局与单人局的准入恢复：Python 的意图、
票与成局在同一个事务里写，没有「有意图没成局」这种半截，要接着走的只有还没建好房的成局）。只读排期已到的行，每一局同时只有
一个副本在处理。

原进程不在了的证据有三种：原地址上应答的已经是另一个实例；原地址当场拒连而且节点登记里也没有它；K8s 里已经没有活着的 Pod
持有原地址。只有节点登记里查不到不算：它可能只是断了网，恢复以后还会补提交终局。
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum

from google.protobuf.message import Message

from .gather import BATTLE_CREATION_ABORTED, BATTLE_CREATION_PRESENT, GatherPipeline
from .model import (
    COMPLETION_SOURCE_DEADLINE_ABORT,
    COMPLETION_SOURCE_INSTANCE_GONE_ABORT,
    FORMATION_BUILT_STATES,
    TERMINAL_OUTCOME_GRACE_MS,
    completable_original,
    formation_outcome_decided,
)
from .store import MatchStore

logger = logging.getLogger(__name__)

RECOVERY_INTERVAL_SEC = 1.0
RECOVERY_PAGE = 64
EXPIRED_TICKET_PAGE = 256
WORK_LEASE_MS = 120_000
PROBE_TIMEOUT_SEC = 2.0

PROBE_BACKOFF_MS = 30_000
# 截止加宽限之后，拿不到「原实例没有冻结终局」的证据时最多再等这么久；过了就不要证据直接作废
HARD_CAP_MS = 10 * 60_000
# 过了上限第一次看到原实例还持有房间：再给它这么久提交
HELD_PATIENCE_MS = 2 * 60_000
# 原进程不在了要两次相隔不短于这么久的观察才算数：它停机前排空、最后一次提交都在这段时间之内
GONE_SETTLE_SEC = 30.0
GONE_RECHECK_MS = 32_000
SIGHTING_TTL_SEC = 600.0  # 一个实例的观察这么久没人再问就作废，从头数
UNREADABLE_RECHECK_MS = 10 * 60_000

SUSPECT_INTERVAL_SEC = 1.0
SUSPECT_PAGE = 256
MAX_SUSPECTS = 16_384  # 记满以后新来的不收：由下一次补签再记，或等截止裁决
SUSPECT_FAST_SEC = 5.0  # 判不了时从这么久起翻倍退避
SUSPECT_SLOW_SEC = 30.0


class Evidence(Enum):
    """原战斗实例手里还有没有这一局待提交的终局。"""

    UNDETERMINED = "undetermined"
    STILL_HOLDS = "battle_still_holds"
    NO_ROOM = "no_room"
    INSTANCE_GONE = "instance_gone"
    INSTANCE_GONE_PENDING = "instance_gone_pending"


@dataclass
class _Sighting:
    """看到一个实例不在了。"""

    first: float
    asked: float  # 最近一次有人问起它
    confirmed: bool = False


def judge_deadline_abort(deadline_ms: int, now_ms: int, retry_at_ms: int, evidence: Evidence) -> tuple[bool, int]:
    """返回 (现在作废, 不作废时下次取证的时刻；0 是不改排期)。

    排期晚于硬上限只会来自「看到过房间」这一支，所以它就是「持有宽限已经开始」的持久记号。
    """
    if now_ms < deadline_ms + TERMINAL_OUTCOME_GRACE_MS:
        return False, 0
    if evidence in (Evidence.NO_ROOM, Evidence.INSTANCE_GONE):
        return True, 0
    cap = deadline_ms + TERMINAL_OUTCOME_GRACE_MS + HARD_CAP_MS
    if now_ms < cap:
        wait = GONE_RECHECK_MS if evidence is Evidence.INSTANCE_GONE_PENDING else PROBE_BACKOFF_MS
        return False, min(now_ms + wait, cap)
    if retry_at_ms > cap and now_ms < retry_at_ms:
        return False, 0
    if evidence is Evidence.STILL_HOLDS and retry_at_ms <= cap:
        return False, now_ms + HELD_PATIENCE_MS
    return True, 0


class FormationRecovery:
    def __init__(
        self,
        store: MatchStore,
        gather: GatherPipeline,
        *,
        maintain_teams: Callable[[], Awaitable[None]] | None = None,
        on_aborted: Callable[[int], None] | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.store = store
        self.gather = gather
        self._maintain_teams = maintain_teams
        self._on_aborted = on_aborted
        self._clock = clock
        self.pod_gone: Callable[[str], Awaitable[bool]] | None = None  # K8s 里是不是没有活着的 Pod 持有这个地址了
        self._lost: dict[str, _Sighting] = {}  # 实例 -> 看到它不在的观察，期间亲口应答过就清掉
        self._suspects: dict[int, tuple[float, float]] = {}  # 可疑的局 -> (下次取证时刻, 判不了时再等多久)
        self._resuming: set[asyncio.Task] = set()

    async def run_once(self) -> None:
        """跑一轮，并等这一轮接手的局都走完。"""
        await self._round()
        await asyncio.gather(*self._resuming)

    async def _round(self) -> None:
        # 接着走的局各跑各的：备战要等场景应答，不能挡住到期作废与整队收尾
        if len(self._resuming) < RECOVERY_PAGE:
            for formation in await self.store.claim_stalled_formations(RECOVERY_PAGE, WORK_LEASE_MS):
                task = asyncio.create_task(self.gather.resume(formation), name=f"match-resume-{formation.battle_id}")
                self._resuming.add(task)
                task.add_done_callback(self._resuming.discard)
        expired = await self.store.due_expired_formations(RECOVERY_PAGE)
        results = await asyncio.gather(*(self._settle_expired(f) for f in expired), return_exceptions=True)
        for formation, result in zip(expired, results):
            if isinstance(result, Exception):
                logger.error("match recovery failed battle_id=%d", int(formation.battle_id), exc_info=result)
        if self._maintain_teams is not None:
            await self._maintain_teams()
        await self.store.close_queued_tickets(EXPIRED_TICKET_PAGE)

    async def _settle_expired(self, formation: Message) -> None:
        battle_id, retry_at_ms = int(formation.battle_id), int(formation.retry_at_ms)
        try:
            completable_original(self.gather.protocol, formation)
        except ValueError as exc:
            # 原件对不上，自动路径永远裁决不了，只能人工处置
            logger.error("match formation needs manual resolution battle_id=%d: %s", battle_id, exc)
            await self.store.reschedule_formation(battle_id, retry_at_ms, await self.store.now_ms() + UNREADABLE_RECHECK_MS)
            return
        evidence = await self.probe(formation)
        now_ms = await self.store.now_ms()
        abort, next_probe_ms = judge_deadline_abort(int(formation.deadline_ms), now_ms, retry_at_ms, evidence)
        if not abort:
            if next_probe_ms:
                await self.store.reschedule_formation(battle_id, retry_at_ms, next_probe_ms)
            return
        # 先占住这一行的排期：别的副本刚看到原实例还握着房间、已经改过排期的，这次不作废
        if not await self.store.reschedule_formation(battle_id, retry_at_ms, retry_at_ms + 1):
            return
        await self._abort(battle_id, COMPLETION_SOURCE_DEADLINE_ABORT)
        if evidence in (Evidence.NO_ROOM, Evidence.INSTANCE_GONE):
            logger.warning("match formation aborted past its deadline battle_id=%d evidence=%s", battle_id, evidence.value)
        else:
            logger.error(
                "match formation aborted at the hard cap without proof battle_id=%d evidence=%s; "
                "a result the battle could not commit in time is void", battle_id, evidence.value,
            )

    async def _abort(self, battle_id: int, source_kind: int) -> None:
        await self.store.commit_battle_abort(battle_id, source_kind)
        if self._on_aborted is not None:
            self._on_aborted(battle_id)

    async def probe(self, formation: Message) -> Evidence:
        """截止作废的取证：先立拒收墓碑再问，原实例回没有房间就是没有。取不到就是判不了，不会抛错。"""
        evidence, answer = await self._look(formation, self.gather.confirm_no_room)
        if answer is None:
            return evidence
        if answer.state == BATTLE_CREATION_ABORTED:
            return Evidence.NO_ROOM
        return Evidence.STILL_HOLDS if answer.state == BATTLE_CREATION_PRESENT else Evidence.UNDETERMINED

    async def _look(
        self, formation: Message, ask: Callable[[Message], Awaitable[Message]]
    ) -> tuple[Evidence, Message | None]:
        """问一次原实例：它亲口应答了就带回应答，否则看它的进程还在不在。结论按实例记，同一实例上的各局共用。"""
        instance, now = formation.target_instance_id, self._clock()
        self._lost = {key: seen for key, seen in self._lost.items() if now - seen.asked < SIGHTING_TTL_SEC}
        if seen := self._lost.get(instance):
            seen.asked = now
            if seen.confirmed:
                return Evidence.INSTANCE_GONE, None
        try:
            async with asyncio.timeout(PROBE_TIMEOUT_SEC):
                answer = await ask(formation)
        except Exception:
            gone = any(await asyncio.gather(self._address_abandoned(formation), self._pod_gone(formation)))
        else:
            if answer.target_instance_id == instance:
                self._lost.pop(instance, None)
                return Evidence.UNDETERMINED, answer
            gone = not answer.target_instance_id  # 原地址上应答的是另一个实例
        if not gone:
            return Evidence.UNDETERMINED, None
        now = self._clock()
        seen = self._lost.setdefault(instance, _Sighting(now, now))
        if now - seen.first < GONE_SETTLE_SEC:
            return Evidence.INSTANCE_GONE_PENDING, None
        if not seen.confirmed:
            seen.confirmed = True
            logger.error("battle instance %s is gone; its unfinished battles are aborted", instance)
        return Evidence.INSTANCE_GONE, None

    # -- 提前作废 ----------------------------------------------------------------------------------------

    def suspect(self, battle_id: int) -> None:
        """这一局的原战斗实例问不到了：记下来，下一轮就取证，不用等到战斗截止。只记在本副本，丢了由下一次补签再记。"""
        if battle_id not in self._suspects and len(self._suspects) < MAX_SUSPECTS:
            self._suspects[battle_id] = (0.0, SUSPECT_FAST_SEC)

    async def check_suspects(self) -> None:
        """给到期的可疑局取证，同一个实例只问一次。只查询、不立墓碑：可能还没过建房期限，不能把建得成的局作废掉。"""
        now = self._clock()
        by_instance: dict[str, list[Message]] = {}
        for battle_id in [b for b, (due, _) in self._suspects.items() if due <= now][:SUSPECT_PAGE]:
            with self._retry_later(battle_id):
                formation = await self.store.get_formation(battle_id)
                if formation is None or not self._may_abort_early(formation):
                    del self._suspects[battle_id]
                else:
                    by_instance.setdefault(formation.target_instance_id, []).append(formation)
        looks = await asyncio.gather(*(self._look(group[0], self.gather.query_creation) for group in by_instance.values()))
        for (instance, group), (evidence, answer) in zip(by_instance.items(), looks):
            for formation in group:
                battle_id = int(formation.battle_id)
                if evidence is Evidence.INSTANCE_GONE:
                    with self._retry_later(battle_id):
                        await self._abort(battle_id, COMPLETION_SOURCE_INSTANCE_GONE_ABORT)
                        del self._suspects[battle_id]
                elif answer is not None:  # 原实例还活着，以后再出事会重新记
                    del self._suspects[battle_id]
                elif seen := self._lost.get(instance):  # 等复核；到点了而这次没问到就快些再问
                    due = seen.first + GONE_SETTLE_SEC
                    self._suspects[battle_id] = (due if due > now else now + SUSPECT_FAST_SEC, SUSPECT_FAST_SEC)
                else:
                    wait = self._suspects[battle_id][1]
                    self._suspects[battle_id] = (now + wait, min(wait * 2, SUSPECT_SLOW_SEC))

    @contextmanager
    def _retry_later(self, battle_id: int) -> Iterator[None]:
        """这一局读写出错就留在表里，过几秒再来，不挡同一轮的别的局。"""
        try:
            yield
        except Exception:
            logger.error("match suspected battle not settled battle_id=%d", battle_id, exc_info=True)
            self._suspects[battle_id] = (self._clock() + SUSPECT_FAST_SEC, SUSPECT_FAST_SEC)

    def _may_abort_early(self, formation: Message) -> bool:
        """还在途、建房原件对得上才归自动作废管；对不上的留给人工处置。"""
        if int(formation.state) not in FORMATION_BUILT_STATES or formation_outcome_decided(formation):
            return False
        try:
            completable_original(self.gather.protocol, formation)
        except ValueError:
            return False
        return bool(formation.target_instance_id)

    async def watch_instances(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await self.check_suspects()
            except Exception:
                logger.error("match battle loss round failed", exc_info=True)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=SUSPECT_INTERVAL_SEC)
            except TimeoutError:
                pass

    async def _address_abandoned(self, formation: Message) -> bool:
        """原地址当场拒连（主机在、端口没人听），而且节点登记里也没有原实例。超时、不可达都不算。"""
        host, _, port = formation.target_endpoint.rpartition(":")
        if not port.isdigit():
            return False
        try:
            async with asyncio.timeout(PROBE_TIMEOUT_SEC):
                _, writer = await asyncio.open_connection(host.strip("[]"), int(port))
        except ConnectionRefusedError:
            try:
                return not await self.gather.battle_nodes.is_registered(formation.target_instance_id)
            except Exception:
                logger.warning("battle registry unreadable while probing battle_id=%d", int(formation.battle_id), exc_info=True)
                return False
        except (OSError, TimeoutError, ValueError):  # ValueError：登记的地址不是个合法主机名
            return False
        writer.close()
        return False

    async def _pod_gone(self, formation: Message) -> bool:
        if self.pod_gone is None:
            return False
        try:
            async with asyncio.timeout(PROBE_TIMEOUT_SEC):
                return await self.pod_gone(formation.target_endpoint)
        except Exception as exc:
            logger.error("battle pod lookup failed; battles on a deleted pod wait for their deadline: %r", exc)
            return False

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await self._round()
            except Exception:
                logger.error("match recovery round failed", exc_info=True)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=RECOVERY_INTERVAL_SEC)
            except TimeoutError:
                pass
        await asyncio.gather(*self._resuming, return_exceptions=True)
