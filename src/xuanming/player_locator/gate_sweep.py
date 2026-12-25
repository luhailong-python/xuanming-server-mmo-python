"""死 Gate 会话对账与清扫器（逐项对齐 Go ``gate_sweep.go`` 与 ``shared/liveview``）。

兜底「gate 整机崩溃 -> SetDisconnecting 永不到达 -> 会话永久停留在 ONLINE」缺口：
1. 每拍先读持有 slot 的 gate 登记集，再读 etcd/目录存活的 GateNodeService 实例集合（顺序不可颠倒）；
2. 经过存活集合理性闸门（空集永不放行、4+ gate 时骤降超半数压住等待稳定）与 2 拍连续缺席去抖；
3. 对确认死亡的 gate 逐页扫描 ``player:gate_index:{<slot>}:sessions:<dead_gate_uuid>``：
   - 仍在死 gate 上 ``ONLINE`` 的会话经整字节 CAS（``transition_to_disconnecting``，与 SetDisconnecting 同提交点）
     转为 ``DISCONNECTING`` 并挂断线租约；
   - 已迁移至存活 gate、已非 ONLINE、缺失或畸形的陈旧成员仅按字节守卫摘除索引，绝不触碰存活会话；
   - 索引清空后原子释放索引键并移出本 slot 的 gate 登记集。

漏进索引的会话清扫看不到，由 ``SessionIndexAuditor`` 每天一遍的全键扫描补（对齐 Go ``session_reconciler.go`` 的审计）。
Go 的就绪标记、旧写者检查与连续补建不移植：它们服务于「还有不维护索引的旧版在写会话」，本仓没有这样的版本。

每个副本只扫分给自己的 slot（``slot_share.py``），两个副本短暂扫到同一个 slot 时，重复的动作由整字节 CAS 与字节守卫挡住。
看不清 etcd 或 Redis 的副本让出自己的段；全部副本都看不清时没人清扫，与「宁可不清理」一致。
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Protocol as TypingProtocol

from google.protobuf import json_format
from google.protobuf.message import DecodeError

from ..cluster import GATE, EtcdDirectory
from ..ops.resilience import LiveViewGate, LiveViewVerdict
from ..protocol import Protocol
from . import keys, metrics
from .config import (
    DEFAULT_DISCONNECT_LEASE_SEC,
    MAX_DEAD_GATE_MEMBERS_PER_SEC,
    PlayerLocatorConfig,
)
from .store import SessionStore

logger = logging.getLogger(__name__)

# 基线 gate 数达到该门槛时才启用「消失超过一半」骤降压住（与 Go liveview.MinKnown 一致）
DEBOUNCE_TICKS = 2
_STEP_ASIDE_AFTER_ROUNDS = 3


class LiveGateView(TypingProtocol):
    """查询当前存活 GateNodeService 实例 ``node_uuid`` 集合的外部视图接口。"""

    async def live_gate_instances(self) -> set[str]: ...


class DirectoryLiveGateView:
    """复用 ``EtcdDirectory`` / ``LocalDirectory`` 读取全区存活 Gate 实例 UUID。"""

    def __init__(self, directory) -> None:
        self.directory = directory

    async def live_gate_instances(self) -> set[str]:
        if not isinstance(self.directory, EtcdDirectory):
            return {info.node_uuid for info in await self.directory.candidates(GATE, None) if info.node_uuid}
        # 连同占位键一起读，解析不了的值原样当 uuid 收下：多收只会晚清理，漏收一台活 gate 会把它上面的人全打成断线。
        prefix = f"{self.directory.types[GATE].name}.rpc/".encode()
        rows = (await self.directory._rpc("KV", "Range", key=prefix, range_end=prefix[:-1] + b"0")).kvs
        live = set()
        for row in rows:
            try:
                live.add(self.directory._info(row.value).node_uuid)
            except (UnicodeDecodeError, json_format.ParseError):
                live.add(row.value.decode("utf-8", errors="replace"))
        return live - {""}


class IndexedMemberAction(IntEnum):
    ONLINE_HERE = 0
    STALE = 1
    MISSING = 2
    MALFORMED = 3
    BAD_MEMBER = 4


def classify_indexed_member(
    protocol: Protocol,
    member: str,
    raw: bytes | None,
    gate_uuid: str,
) -> tuple[int, object | None, IndexedMemberAction]:
    """纯函数判定 gate 索引中的单个成员应当转换还是按守卫摘除。"""
    player_id = keys.parse_index_member(member)
    if player_id is None:
        return 0, None, IndexedMemberAction.BAD_MEMBER
    if raw is None:
        return player_id, None, IndexedMemberAction.MISSING
    try:
        session = protocol.parse("playerlocator.PlayerSession", raw)
    except DecodeError:
        return player_id, None, IndexedMemberAction.MALFORMED
    if int(session.player_id) != player_id:
        return player_id, None, IndexedMemberAction.MALFORMED
    if keys.indexed_gate(session) == gate_uuid:
        return player_id, session, IndexedMemberAction.ONLINE_HERE
    return player_id, session, IndexedMemberAction.STALE


@dataclass(slots=True)
class SweepRoundReport:
    """单拍死 Gate 清扫统计，供日志与单测断言。"""

    stage: str = "ok"
    held: bool = False
    error: str | None = None
    dead_gates: list[str] = field(default_factory=list)
    released: list[tuple[int, str]] = field(default_factory=list)
    dead_index_keys: int = 0
    live_index_keys: int = 0
    actions: dict[str, int] = field(default_factory=dict)


class GateSweeper:
    """按拍追踪缺席 Gate（2 拍去抖）并将确认死亡 Gate 上的孤儿 ONLINE 会话转为 DISCONNECTING。"""

    def __init__(
        self,
        protocol: Protocol,
        store: SessionStore,
        live_view: LiveGateView,
        config: PlayerLocatorConfig | None = None,
        *,
        slot_owner: Callable[[], Sequence[int]] | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self.live_view = live_view
        self.config = config or PlayerLocatorConfig()
        self._all_slots = tuple(range(keys.SLOT_COUNT))
        self._slot_owner = slot_owner
        self.clock = clock
        self._suspects: dict[str, int] = {}
        self._cursors: dict[tuple[int, str], int] = {}
        self._live_view_gate = LiveViewGate(self.config.live_view_hold_sec)
        self._failed_rounds = 0

    def owned_slots(self) -> Sequence[int]:
        return self._all_slots if self._slot_owner is None else self._slot_owner()

    def sees_clearly(self) -> bool:
        """连着三拍读不到 etcd 或 Redis 就该让出段；让出之后每拍照常试读，读成了再回来。

        被闸门压住的拍不算失败：可疑的是 etcd 给的视图，换个副本看到的也是同一份。
        """
        return self._failed_rounds < _STEP_ASIDE_AFTER_ROUNDS

    def _check_live_view(self, pairs: Sequence[tuple[int, str]], live: set[str]) -> LiveViewVerdict:
        registered = {gate for _, gate in pairs}
        missing = sum(1 for gate in registered if gate not in live)
        verdict = self._live_view_gate.observe(
            known=len(registered),
            missing=missing,
            empty=(len(live) == 0),
            now=self.clock(),
        )
        metrics.LIVE_VIEW_HOLDING.set(int(verdict.held))
        if verdict == LiveViewVerdict.RELEASE:
            metrics.LIVE_VIEW_RELEASED.inc()
            logger.error(
                "GateSweeper: live view gate released after hold; treating missing gates as dead "
                "registered_gates=%d missing=%d live=%d hold_sec=%.1f",
                len(registered), missing, len(live), self.config.live_view_hold_sec,
            )
        return verdict

    def _advance_suspects(
        self,
        pairs: Sequence[tuple[int, str]],
        live: set[str],
    ) -> tuple[list[str], list[tuple[int, str]], int]:
        in_registry = set(pairs)
        gates = {gate for _, gate in pairs}
        dead_set: set[str] = set()
        for gate in gates:
            if gate in live:
                self._suspects.pop(gate, None)
                continue
            misses = min(self._suspects.get(gate, 0) + 1, DEBOUNCE_TICKS)
            self._suspects[gate] = misses
            if misses >= DEBOUNCE_TICKS:
                dead_set.add(gate)

        for gate in list(self._suspects):
            if gate not in gates:
                self._suspects.pop(gate, None)

        for pair in list(self._cursors):
            if pair not in in_registry or pair[1] not in dead_set:
                self._cursors.pop(pair, None)

        dead_pairs = sorted((pair for pair in pairs if pair[1] in dead_set), key=lambda item: (item[1], item[0]))
        live_pairs = sum(1 for _, gate in pairs if gate in live)
        return sorted(dead_set), dead_pairs, live_pairs

    async def _transition_online(self, player_id: int, expected: bytes, session) -> bool:
        updated_session = type(session)()
        updated_session.CopyFrom(session)
        updated_session.state = keys.SESSION_STATE_DISCONNECTING
        updated_session.session_version += 1
        updated = updated_session.SerializeToString()

        ttl_sec = self.config.default_disconnect_lease_sec or DEFAULT_DISCONNECT_LEASE_SEC
        deadline_unix_sec = int(self.clock() + ttl_sec)
        swapped = await self.store.transition_to_disconnecting(
            player_id, expected, updated, deadline_unix_sec, str(session.gate_instance_id),
        )
        if swapped:
            logger.info(
                "GateSweeper: orphaned ONLINE session -> DISCONNECTING player=%d session=%d dead_gate_instance=%s",
                player_id, session.session_id, session.gate_instance_id,
            )
        return swapped

    async def _sweep_index_page(
        self,
        slot: int,
        gate_uuid: str,
        members: Sequence[str],
        actions: dict[str, int],
        *,
        gate_is_dead: bool = True,
    ) -> None:
        """处理索引的一页成员：陈旧成员摘除；仍在这台 gate 上 ONLINE 的，只有 gate 确认死亡时才转成断线中。"""
        valid_members: list[str] = []
        player_ids: list[int] = []
        for member in members:
            player_id = keys.parse_index_member(member)
            if player_id is None or keys.player_slot(player_id) != slot:
                await self.store.remove_bad_gate_index_member(slot, gate_uuid, member)
                actions["pruned_bad_member"] = actions.get("pruned_bad_member", 0) + 1
                logger.error(
                    "GateSweeper: pruned bad member=%r from gate_instance=%s slot=%d",
                    member, gate_uuid, slot,
                )
                continue
            valid_members.append(member)
            player_ids.append(player_id)

        if not player_ids:
            return

        raws = await self.store.mget_sessions_bytes(player_ids)
        for member, player_id, raw in zip(valid_members, player_ids, raws):
            parsed_pid, session, action = classify_indexed_member(self.protocol, member, raw, gate_uuid)
            if action == IndexedMemberAction.ONLINE_HERE:
                if not gate_is_dead:
                    continue
                assert raw is not None and session is not None
                swapped = await self._transition_online(parsed_pid, raw, session)
                key_name = "to_disconnecting" if swapped else "cas_conflict"
                actions[key_name] = actions.get(key_name, 0) + 1
                continue

            if action == IndexedMemberAction.MISSING:
                metric = "pruned_missing"
            elif action == IndexedMemberAction.MALFORMED:
                metric = "pruned_malformed"
                logger.error(
                    "GateSweeper: malformed session behind index member gate_instance=%s player=%d; pruning member",
                    gate_uuid, parsed_pid,
                )
            else:
                metric = "pruned_stale"

            removed = await self.store.prune_gate_index_member(parsed_pid, gate_uuid, member, raw)
            if removed:
                actions[metric] = actions.get(metric, 0) + 1

    async def _process_dead_gates(
        self,
        dead_pairs: Sequence[tuple[int, str]],
        report: SweepRoundReport,
    ) -> None:
        budget = self.config.dead_gate_members_per_round
        for slot, gate_uuid in dead_pairs:
            if budget <= 0:
                return
            pair = (slot, gate_uuid)
            while budget > 0:
                cursor = self._cursors.get(pair, 0)
                next_cursor, members = await self.store.scan_gate_index_members(
                    slot, gate_uuid, cursor=cursor, count=self.config.gate_scan_count,
                )
                await self._sweep_index_page(slot, gate_uuid, members, report.actions)
                await asyncio.sleep(len(members) / MAX_DEAD_GATE_MEMBERS_PER_SEC)
                budget -= len(members)
                if next_cursor != 0:
                    self._cursors[pair] = next_cursor
                    continue
                self._cursors.pop(pair, None)
                if await self.store.release_gate_index_if_empty(slot, gate_uuid):
                    report.released.append(pair)
                break

    async def sweep_round(self) -> SweepRoundReport:
        """执行一拍清扫，并把这一拍的结局记进指标。"""
        report = await self._sweep_round()
        self._failed_rounds = 0 if report.stage in ("ok", "view_held") else self._failed_rounds + 1
        metrics.ROUNDS.inc(loop="index", result={"etcd": "etcd_error", "redis": "redis_error"}.get(report.stage, report.stage))
        for action, count in report.actions.items():
            metrics.SESSIONS.inc(count, action=action)
        if report.stage == "ok":
            metrics.LAST_SUCCESS.mark(loop="index")
            metrics.DEAD_GATE_MEMBERS.set(report.dead_index_keys)
        return report

    async def _sweep_round(self) -> SweepRoundReport:
        """读登记集 -> 读存活集 -> 合理性闸门 -> 2 拍去抖 -> 预算内清扫死 Gate。"""
        report = SweepRoundReport()
        # 一个 slot 都没分到也照常走完：隔了一段再接手时，缺席的拍数从头数；让出段的副本也靠它知道能不能回来。
        slots = self.owned_slots()

        # a) 必须先读登记集再读 etcd 存活集，防止并发新注册的 gate 被误判缺席
        try:
            pairs = await self.store.list_registered_gates(slots)
        except Exception as exc:
            report.stage = "redis"
            report.error = str(exc)
            logger.error("GateSweeper: read gate registries failed error=%s", exc)
            return report

        # b) fail-closed：读不到 etcd 存活集或被合理性闸门压住时，不推进去抖、不转换会话
        try:
            live = await self.live_view.live_gate_instances()
        except Exception as exc:
            report.stage = "etcd"
            report.error = str(exc)
            logger.error("GateSweeper: list live gates failed error=%s", exc)
            return report

        verdict = self._check_live_view(pairs, live)
        if verdict.held:
            report.stage = "view_held"
            report.held = True
            report.error = f"live view held: {verdict.value}"
            logger.error(
                "GateSweeper: round held by live view gate verdict=%s pairs=%d live=%d",
                verdict.value, len(pairs), len(live),
            )
            return report

        # c) 推进 gate 级 2 拍去抖
        dead_gates, dead_pairs, live_pairs = self._advance_suspects(pairs, live)
        report.dead_gates = dead_gates

        # d) 在预算内处理已确认死亡的 gate 索引
        try:
            await self._process_dead_gates(dead_pairs, report)
        except Exception as exc:
            report.stage = "redis"
            report.error = str(exc)
            logger.error("GateSweeper: process dead gates failed error=%s", exc)
            return report

        released_set = set(report.released)
        report.dead_index_keys = sum(1 for pair in dead_pairs if pair not in released_set)
        report.live_index_keys = live_pairs
        if report.dead_gates or report.actions:
            logger.info(
                "GateSweeper: round dead_gates=%d released_keys=%d dead_index_keys_left=%d "
                "live_index_keys=%d actions=%s",
                len(report.dead_gates), len(report.released),
                report.dead_index_keys, report.live_index_keys, report.actions,
            )
        return report

    async def run(self, stop_event: asyncio.Event | None = None) -> None:
        interval = self.config.reconcile_interval_sec
        if interval <= 0:
            logger.info("GateSweeper disabled by config reconcile_interval_sec=%.1f", interval)
            return
        logger.info(
            "GateSweeper started interval_sec=%.1f members_per_round=%d live_view_hold_sec=%.1f",
            interval, self.config.dead_gate_members_per_round, self.config.live_view_hold_sec,
        )
        metrics.IS_LEADER.set(1)
        metrics.LAST_SUCCESS.mark(loop="index")
        try:
            while stop_event is None or not stop_event.is_set():
                try:
                    await self.sweep_round()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self._failed_rounds += 1
                    metrics.ROUNDS.inc(loop="index", result="panic")
                    logger.exception("GateSweeper: unexpected round failure")
                if stop_event is None:
                    await asyncio.sleep(interval)
                else:
                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=interval)
                        break
                    except TimeoutError:
                        continue
        finally:
            metrics.IS_LEADER.set(0)
            logger.info("GateSweeper stopped")


# 审计中途失败或进程没了，隔这么久再由任一副本重来；正在跑的一遍按它续占用。
_AUDIT_CLAIM_TTL_SEC = 3600
_AUDIT_PAGE_SIZE = 1000
_AUDIT_PAGES_PER_SEC = 200


class SessionIndexAuditor:
    """定期扫一遍全部会话键，补上漏进 gate 索引的 ONLINE 会话、清掉各 gate 索引里的脏成员。

    会话与索引在同一段脚本里写，正常不会漏；漏了的（外部篡改、局部恢复）在它的 gate 崩溃后没有别的自愈路径，会一直停在
    ONLINE。只补索引、清成员，不转换会话：转换只有死 gate 清扫一条路径，补进来的死 gate 成员由它在两拍内处理。

    shortcut: 一遍由一个副本独自扫完，每秒至多 200 页 × 1000 键；在线到千万级、一遍要跑几个小时时，再按 Go
    ``index_pass.go`` 按 slot 段分给各副本。扫描期间 Redis 换主或迁槽可能漏扫，留给下一遍，不像 Go 那样整遍作废。
    """

    def __init__(self, sweeper: GateSweeper) -> None:
        self.sweeper = sweeper
        self.store = sweeper.store
        self.interval_sec = sweeper.config.index_audit_interval_sec

    async def audit_if_due(self) -> dict[str, int] | None:
        """占到这一轮就跑一遍，返回各动作的次数；没到期或别的副本在跑返回 None。"""
        if self.interval_sec <= 0 or not await self.store.claim_index_audit(min(_AUDIT_CLAIM_TTL_SEC, self.interval_sec)):
            return None
        actions = {"repaired": 0}
        loop = asyncio.get_running_loop()
        held_at = loop.time()

        async def pace() -> None:
            nonlocal held_at
            await asyncio.sleep(1 / _AUDIT_PAGES_PER_SEC)
            if loop.time() - held_at >= 60:
                held_at = loop.time()
                await self.store.hold_index_audit(_AUDIT_CLAIM_TTL_SEC)

        async for player_ids in self.store.scan_session_player_ids(_AUDIT_PAGE_SIZE):
            for player_id, raw in zip(player_ids, await self.store.mget_sessions_bytes(player_ids)):
                if raw is None:
                    continue
                try:
                    session = self.sweeper.protocol.parse("playerlocator.PlayerSession", raw)
                except DecodeError:
                    logger.error("SessionIndexAuditor: malformed session left in place player=%d", player_id)
                    continue
                gate_uuid = keys.indexed_gate(session)
                if gate_uuid and int(session.player_id) == player_id:
                    actions["repaired"] += await self.store.repair_gate_index_member(player_id, gate_uuid, raw)
            await pace()
        for slot, gate_uuid in await self.store.list_registered_gates(range(keys.SLOT_COUNT)):
            cursor = -1
            while cursor != 0:
                cursor, members = await self.store.scan_gate_index_members(
                    slot, gate_uuid, cursor=max(cursor, 0), count=_AUDIT_PAGE_SIZE,
                )
                await self.sweeper._sweep_index_page(slot, gate_uuid, members, actions, gate_is_dead=False)
                await pace()
        await self.store.hold_index_audit(self.interval_sec)
        metrics.ROUNDS.inc(loop="audit", result="ok")
        metrics.LAST_SUCCESS.mark(loop="audit")
        for action, count in actions.items():
            metrics.SESSIONS.inc(count, action="audit_repaired" if action == "repaired" else action)
        level = logging.ERROR if actions["repaired"] else logging.INFO
        logger.log(level, "SessionIndexAuditor: pass done; repaired > 0 means a session was written without its index: %s",
                   actions)
        return actions

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await self.audit_if_due()
            except Exception:
                metrics.ROUNDS.inc(loop="audit", result="redis_error")
                logger.exception("SessionIndexAuditor: pass failed; retrying after the claim expires")
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=max(1.0, self.sweeper.config.reconcile_interval_sec))
            except TimeoutError:
                pass
