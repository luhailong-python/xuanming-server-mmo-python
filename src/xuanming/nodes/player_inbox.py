"""Scene 收件箱消费者。只有已持久化的游标才可用于确认投递。"""

import asyncio
import logging
import sqlite3
import time
from contextlib import closing
from enum import IntEnum
from inspect import isawaitable
from itertools import count

from google.protobuf.message import DecodeError

from ..data.asset_inventory import carries_unknown
from .battle_control import sign_service_call
from .battle_settlement import BAG_SPACE_DEFERRED

logger = logging.getLogger(__name__)
_SERVICE = "/player_inbox.PlayerInbox"
GM, BATTLE, COSMETIC_GIFT = 1, 2, 3
_DOMAINS = (BATTLE, GM, COSMETIC_GIFT)
APPLIED, REJECTED, SKIPPED, UNKNOWN = 1, 2, 3, 4
MAX_RECENT = 32
PAYLOAD_INVALID = 29003
COSMETIC_GIFT_INVALID_TARGET = 33024
TX_COSMETIC_GIFT_REFUND = 57
_INT64_MAX = (1 << 63) - 1
_CURRENCY_DIAMOND = 1


class ConsumerEvent(IntEnum):
    """Scene 收件箱消费端一次性事件枚举（对齐 C++ player_inbox_rules::ConsumerEvent）。"""

    UNKNOWN_TYPE = 0
    REPLAY_MISMATCH = 1
    ACK_ANOMALY = 2
    BATTLE_DUPLICATE_REQUEST = 3
    STALE_OWNER = 4


CONSUMER_EVENT_NAMES: tuple[str, ...] = (
    "unknown_type",
    "replay_mismatch",
    "ack_anomaly",
    "battle_duplicate_request",
    "stale_owner",
)
assert len(CONSUMER_EVENT_NAMES) == len(ConsumerEvent)


class LeaveAckResult(IntEnum):
    """玩家离开本节点时补发 Ack 的结局枚举（对齐 C++ player_inbox_rules::LeaveAckResult）。"""

    SENT = 0
    NOT_SENT = 1
    NOT_DURABLE = 2
    FETCH_INFLIGHT = 3
    ACK_INFLIGHT = 4
    DELIVERED_UNDECIDED = 5
    DECIDED_PREFIX_QUEUED = 6


LEAVE_ACK_RESULT_NAMES: tuple[str, ...] = (
    "sent",
    "not_sent",
    "not_durable",
    "fetch_inflight",
    "ack_inflight",
    "delivered_undecided",
    "decided_prefix_queued",
)
assert len(LEAVE_ACK_RESULT_NAMES) == len(LeaveAckResult)


class DeferReason(IntEnum):
    """Scene 收件箱域延后原因枚举（对齐 C++ PlayerInboxDeferReason）。"""

    NONE = 0
    DISABLED = 1
    FROZEN = 2
    HANDOFF = 3
    EXITING = 4
    EPOCH_ZERO = 5
    LEDGER_INVALID = 6
    IN_BATTLE = 7
    NO_NODE = 8
    TRANSPORT = 9
    UNIMPLEMENTED = 10
    STALE_OWNER = 11
    SERVER_ERROR = 12
    EXECUTOR_DEFER = 13


DEFER_REASON_NAMES: tuple[str, ...] = (
    "none",
    "disabled",
    "frozen",
    "handoff",
    "exiting",
    "epoch_zero",
    "ledger_invalid",
    "in_battle",
    "no_node",
    "transport",
    "unimplemented",
    "stale_owner",
    "server_error",
    "executor_defer",
)
assert len(DEFER_REASON_NAMES) == len(DeferReason)


class HaltReason(IntEnum):
    """Scene 收件箱域协议停用原因枚举（对齐 C++ PlayerInboxHaltReason）。"""

    NONE = 0
    EPOCH_REQUIRED = 1
    EPOCH_AHEAD = 2
    UNKNOWN_TYPE = 3
    REPLAY_MISMATCH = 4
    BATCH_MALFORMED = 5
    LEDGER_WRITE = 6
    ACK_ANOMALY = 7
    VERSION_SKEW = 8


HALT_REASON_NAMES: tuple[str, ...] = (
    "none",
    "epoch_required",
    "epoch_ahead",
    "unknown_type",
    "replay_mismatch",
    "batch_malformed",
    "ledger_write",
    "ack_anomaly",
    "version_skew",
)
assert len(HALT_REASON_NAMES) == len(HaltReason)


class InboxPeer:
    def __init__(self, protocol, call, node_id: int, secret: bytes):
        self.protocol, self.call, self.node_id, self.secret = protocol, call, node_id, secret

    async def _send(self, method, name, player, domain, correlation, **fields):
        identity = player.role_identity
        if identity is None or identity.owner_epoch != player.snapshot.owner_epoch:
            raise ValueError("角色未确认 SQL 入场身份")
        path = f"{_SERVICE}/{method}"
        req = self.protocol.message(
            f"player_inbox.{name}PlayerInboxRequest",
            player_id=player.player_id, domain=domain, owner_epoch=identity.owner_epoch,
            correlation_id=correlation, scene_node_id=self.node_id, admission=identity, **fields,
        )
        sign_service_call(path, req, "scene", time.time_ns() // 1_000_000, self.secret)
        raw = await self.call(path, req.SerializeToString(deterministic=True))
        return self.protocol.parse(f"player_inbox.{name}PlayerInboxResponse", raw)

    async def fetch(self, player, domain, correlation, cursor):
        return await self._send("FetchItems", "Fetch", player, domain, correlation,
                                consumer_decided_through=cursor, max_items=1 if domain == BATTLE else 16)

    async def ack(self, player, domain, correlation, reports):
        return await self._send("AckItems", "Ack", player, domain, correlation, decisions=reports)


class LocalInbox:
    """单机模式的持久终局入口，供本地 Battle 使用同一消费者。"""

    def __init__(self, protocol, database):
        self.protocol, self.database = protocol, database

    def _connect(self):
        connection = sqlite3.connect(self.database, timeout=10, isolation_level=None)
        try:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS local_battle_inbox (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    player TEXT NOT NULL,
                    battle TEXT NOT NULL,
                    payload BLOB NOT NULL,
                    applied INTEGER NOT NULL DEFAULT 0,
                    UNIQUE(player, battle)
                )
            """)
            return connection
        except BaseException:
            connection.close()
            raise

    async def enqueue(self, settlements) -> None:
        entries = [
            (str(item.player_id), str(item.battle_id), item.SerializeToString(deterministic=True))
            for item in settlements
        ]
        await asyncio.to_thread(self._enqueue, entries)

    def _enqueue(self, entries) -> None:
        with closing(self._connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            for player, battle, payload in entries:
                row = conn.execute(
                    "SELECT payload FROM local_battle_inbox WHERE player=? AND battle=?", (player, battle),
                ).fetchone()
                if row is not None and row[0] != payload:
                    raise ValueError("本地结算原件冲突")
                if row is None:
                    conn.execute("INSERT INTO local_battle_inbox(player,battle,payload) VALUES (?,?,?)",
                                 (player, battle, payload))

    async def fetch(self, player, domain, correlation, cursor):
        rows = await asyncio.to_thread(self._fetch, player.player_id) if domain == BATTLE else []
        reply = self.protocol.message("player_inbox.FetchPlayerInboxResponse",
                                      player_id=player.player_id, domain=domain, correlation_id=correlation, fence=3)
        for seq, battle, payload in rows[:1]:
            reply.items.add(seq=seq, request_id=int(battle), msg_type=4, payload=payload)
        reply.has_more = len(rows) > 1
        return reply

    def _fetch(self, player_id):
        with closing(self._connect()) as conn:
            return conn.execute("""
                SELECT seq, battle, payload FROM local_battle_inbox
                WHERE player=? AND applied=0 ORDER BY seq LIMIT 2
            """, (str(player_id),)).fetchall()

    async def ack(self, player, domain, correlation, reports):
        decisions = [(r.seq, str(r.request_id), r.outcome) for r in reports]
        results = await asyncio.to_thread(self._ack, player.player_id, decisions)
        reply = self.protocol.message("player_inbox.AckPlayerInboxResponse",
                                      player_id=player.player_id, domain=domain, correlation_id=correlation, fence=3)
        for seq, result, state in results:
            reply.results.add(seq=seq, result=result, state=state)
        return reply

    def _ack(self, player_id, decisions):
        results = []
        with closing(self._connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            for seq, battle, outcome in decisions:
                row = conn.execute(
                    "SELECT battle,applied FROM local_battle_inbox WHERE seq=? AND player=?", (seq, str(player_id)),
                ).fetchone()
                if row is None:
                    results.append((seq, 4, 0))
                elif row[0] != battle or outcome != APPLIED:
                    results.append((seq, 7, 2 if row[1] else 1))
                else:
                    if not row[1]:
                        conn.execute("UPDATE local_battle_inbox SET applied=1 WHERE seq=?", (seq,))
                    results.append((seq, 2 if row[1] else 1, 2))
        return results


class VersionSkew(ValueError):
    def __init__(self, message: str = "", *, halt_reason: HaltReason = HaltReason.VERSION_SKEW) -> None:
        super().__init__(message)
        self.halt_reason = halt_reason


class ReplayMismatch(VersionSkew):
    """A sequence maps to another original; native drops the entire ACK batch."""

    def __init__(self, message: str = "") -> None:
        super().__init__(message, halt_reason=HaltReason.REPLAY_MISMATCH)


class StaleOwner(RuntimeError):
    """A newer owner can re-acknowledge the durable ledger."""


class SceneInbox:
    def __init__(
        self,
        scene,
        peer,
        settlement,
        assets,
        *,
        poll_seconds=60,
        clock=time.monotonic,
        consumer_enabled: bool = True,
        registry_broken: bool = False,
        on_cosmetic_gift_refund=None,
    ):
        self.scene, self.protocol, self.peer = scene, scene.protocol, peer
        self.settlement, self.assets = settlement, assets
        self._poll_seconds, self._clock = poll_seconds, clock
        self.consumer_enabled = bool(consumer_enabled)
        self.registry_broken = bool(registry_broken)
        self.on_cosmetic_gift_refund = on_cosmetic_gift_refund
        self._due = {}
        self._jobs = {}
        self._halted = set()
        self._halted_reasons: dict[tuple[int, int], HaltReason] = {}
        self._pending_ack = {}
        self._bag_deferred = {}
        self._published = {}
        self._fetching: set[tuple[int, int]] = set()
        self._acking: set[tuple[int, int]] = set()
        self._last_defer_reason: dict[tuple[int, int], DeferReason] = {}
        self._ledger_invalid_players: set[int] = set()
        self._consumer_events: list[int] = [0] * len(CONSUMER_EVENT_NAMES)
        self._deferral_starts: list[int] = [0] * len(DEFER_REASON_NAMES)
        self._leave_acks: list[int] = [0] * len(LEAVE_ACK_RESULT_NAMES)
        self._serial = count(1)
        self._stopping = False

    def _count_event(self, event: ConsumerEvent) -> None:
        self._consumer_events[int(event)] += 1

    def _count_defer(self, key: tuple[int, int], reason: DeferReason) -> None:
        if self._last_defer_reason.get(key) != reason:
            self._last_defer_reason[key] = reason
            self._deferral_starts[int(reason)] += 1

    def record_leave_ack(self, result: LeaveAckResult) -> None:
        """记录玩家离场补确认结局（对齐 C++ PlayerInboxSystem::OnPlayerLeaving）。"""
        self._leave_acks[int(result)] += 1

    def consumer_event_count(self, event: ConsumerEvent) -> int:
        return self._consumer_events[int(event)]

    def deferral_start_count(self, reason: DeferReason) -> int:
        return self._deferral_starts[int(reason)]

    def leave_ack_count(self, result: LeaveAckResult) -> int:
        return self._leave_acks[int(result)]

    def render_metrics(self) -> str:
        """导出 Prometheus 文本格式收件箱指标（对齐 C++ PlayerInboxSystem::WriteMetrics）。"""
        halted_by_reason = [0] * len(HALT_REASON_NAMES)
        for key in self._halted:
            reason = self._halted_reasons.get(key, HaltReason.VERSION_SKEW)
            halted_by_reason[int(reason)] += 1

        lines = [
            "# HELP scene_player_inbox_consumer_enabled 1 when the player_inbox.consumer_enabled config switch of this scene node is on, 0 when it is off.",
            "# TYPE scene_player_inbox_consumer_enabled gauge",
            f"scene_player_inbox_consumer_enabled {1 if self.consumer_enabled else 0}",
            "# HELP scene_player_inbox_registry_broken 1 when the inbox executor registry self-check failed at startup.",
            "# TYPE scene_player_inbox_registry_broken gauge",
            f"scene_player_inbox_registry_broken {1 if self.registry_broken else 0}",
            "# HELP scene_player_inbox_halted_player_domains (player, domain) pairs on this scene node whose inbox domain is halted right now, by halt reason.",
            "# TYPE scene_player_inbox_halted_player_domains gauge",
        ]
        for idx in range(1, len(HALT_REASON_NAMES)):
            lines.append(
                f'scene_player_inbox_halted_player_domains{{reason="{HALT_REASON_NAMES[idx]}"}} {halted_by_reason[idx]}'
            )
        lines.extend([
            "# HELP scene_player_inbox_ledger_invalid_players Players on this scene node whose inbox is held back right now because their inbox ledger is invalid.",
            "# TYPE scene_player_inbox_ledger_invalid_players gauge",
            f"scene_player_inbox_ledger_invalid_players {len(self._ledger_invalid_players)}",
            "# HELP scene_player_inbox_events_total One-off inbox consumer events on this scene node since process start, by event.",
            "# TYPE scene_player_inbox_events_total counter",
        ])
        for idx, name in enumerate(CONSUMER_EVENT_NAMES):
            lines.append(f'scene_player_inbox_events_total{{event="{name}"}} {self._consumer_events[idx]}')
        lines.extend([
            "# HELP scene_player_inbox_deferral_starts_total Times an inbox domain of a player on this scene node started deferring for this reason since process start.",
            "# TYPE scene_player_inbox_deferral_starts_total counter",
        ])
        for idx in range(1, len(DEFER_REASON_NAMES)):
            lines.append(
                f'scene_player_inbox_deferral_starts_total{{reason="{DEFER_REASON_NAMES[idx]}"}} {self._deferral_starts[idx]}'
            )
        lines.extend([
            "# HELP scene_player_inbox_leave_ack_total Results of the best-effort Ack when a player leaves this scene node since process start, by result.",
            "# TYPE scene_player_inbox_leave_ack_total counter",
        ])
        for idx, name in enumerate(LEAVE_ACK_RESULT_NAMES):
            lines.append(f'scene_player_inbox_leave_ack_total{{result="{name}"}} {self._leave_acks[idx]}')
        return "\n".join(lines) + "\n"

    def landed(self, player):
        for domain in _DOMAINS:
            self.wake(player.player_id, domain)

    def departed(self, player):
        for domain in _DOMAINS:
            key = player.player_id, domain
            if key in self._acking:
                self.record_leave_ack(LeaveAckResult.ACK_INFLIGHT)
            elif key in self._fetching:
                self.record_leave_ack(LeaveAckResult.FETCH_INFLIGHT)
            elif key in self._pending_ack:
                self.record_leave_ack(LeaveAckResult.DECIDED_PREFIX_QUEUED)
                self.record_leave_ack(LeaveAckResult.NOT_SENT)
            self._due.pop(key, None)
            self._halted.discard(key)
            self._halted_reasons.pop(key, None)
            self._last_defer_reason.pop(key, None)
            self._pending_ack.pop(key, None)
            self._bag_deferred.pop(key, None)
        self._ledger_invalid_players.discard(player.player_id)
        self._published.pop(player.entity, None)

    def wake(self, player_id, domain):
        if domain in _DOMAINS and player_id in self.scene.locations:
            self._due[(player_id, domain)] = self._clock()

    def on_bag_space_freed(self, player):
        if self._player(player.player_id) is not player:
            return
        for domain in _DOMAINS:
            key = player.player_id, domain
            if self._bag_deferred.get(key) is player and key not in self._halted:
                self._due[key] = self._clock()

    def tick(self):
        if self._stopping or not self.consumer_enabled or self.registry_broken:
            return
        now = self._clock()
        for key, due in tuple(self._due.items()):
            if len(self._jobs) >= 16:
                return
            if due <= now and key not in self._jobs and (key not in self._halted or key in self._pending_ack):
                self._due[key] = now + self._poll_seconds
                self._jobs[key] = asyncio.create_task(self._poll(*key))

    def _player(self, player_id):
        world = self.scene.locations.get(player_id)
        return world.players.get(player_id) if world is not None else None

    @staticmethod
    def _identity(player):
        return player.entity, player.session_id, player.generation, player.snapshot.owner_epoch

    def _current(self, player, identity):
        return (player is not None and identity is not None
                and self._player(player.player_id) is player and self._identity(player) == identity)

    def _available(self, player, domain):
        return player and self.scene.mutable(player) and not (
            domain in (GM, COSMETIC_GIFT) and self.scene.battle and self.scene.battle.frozen(player.player_id)
        )

    def _halt(self, key: tuple[int, int], reason: HaltReason) -> None:
        self._halted.add(key)
        self._halted_reasons[key] = reason

    async def _poll(self, player_id, domain) -> None:
        key = player_id, domain
        self._bag_deferred.pop(key, None)
        player = identity = None
        try:
            if key in self._pending_ack:
                player, identity, _ = self._pending_ack[key]
                await self._ack_halted_prefix(key)
                return
            async with self.scene._lock(player_id):
                player = self._player(player_id)
                if player is None:
                    self._due.pop(key, None)
                    return
                if not self._available(player, domain):
                    defer_reason = (
                        DeferReason.IN_BATTLE
                        if domain in (GM, COSMETIC_GIFT) and self.scene.battle and self.scene.battle.frozen(player_id)
                        else DeferReason.FROZEN
                    )
                    self._count_defer(key, defer_reason)
                    self._due[key] = self._clock() + 2
                    return
                identity = self._identity(player)
                await self.scene.flush_player_rows(player)
                cursor = self._cursor(self.scene.rows.assemble(player.snapshot), domain, player_id=player_id)
                through = cursor.decided_through_seq if cursor is not None else 0
            correlation = next(self._serial)
            self._fetching.add(key)
            try:
                fetched = await self.peer.fetch(player, domain, correlation, through)
            finally:
                self._fetching.discard(key)
            self._check_reply(fetched, player_id, domain, correlation)
            if fetched.fence == 1 or not fetched.items:
                self._last_defer_reason.pop(key, None)
                return
            if len(fetched.items) > (1 if domain == BATTLE else 16) or any(
                a.seq >= b.seq for a, b in zip(fetched.items, fetched.items[1:])
            ):
                raise VersionSkew("inbox fetch items malformed or unordered", halt_reason=HaltReason.BATCH_MALFORMED)
            reports = []
            async with self.scene._lock(player_id):
                if self._player(player_id) is not player or self._identity(player) != identity or not self._available(player, domain):
                    return
                await self.scene.flush_player_rows(player)
                for item in fetched.items:
                    try:
                        report = await self._consume(player, domain, item)
                    except ReplayMismatch:
                        raise
                    except VersionSkew as error:
                        self._halt(key, error.halt_reason)
                        logger.error("Player inbox domain halted player_id=%s domain=%s reason=%s", player_id, domain, error)
                        break
                    if report is None:
                        self._count_defer(key, DeferReason.EXECUTOR_DEFER)
                        self._due[key] = self._clock() + 2
                        break
                    reports.append(report)
            if reports and self._current(player, identity):
                if key in self._halted:
                    self._pending_ack[key] = (player, identity, tuple(reports))
                    await self._ack_halted_prefix(key)
                else:
                    await self._ack_reports(player, domain, reports)
                if fetched.has_more and self._current(player, identity) and key not in self._halted:
                    self._due[key] = self._clock() + 1
            self._last_defer_reason.pop(key, None)
        except StaleOwner:
            if self._current(player, identity) and key not in self._halted:
                self._count_defer(key, DeferReason.STALE_OWNER)
                self._due[key] = self._clock() + 60
        except VersionSkew as error:
            if self._current(player, identity):
                self._halt(key, error.halt_reason)
                logger.error("Player inbox domain halted player_id=%s domain=%s reason=%s", player_id, domain, error)
        except Exception:
            if self._current(player, identity):
                self._count_defer(key, DeferReason.TRANSPORT)
                self._due[key] = self._clock() + 5
            logger.warning("Player inbox poll pending retry player_id=%s domain=%s", player_id, domain, exc_info=True)
        finally:
            self._jobs.pop(key, None)

    async def _ack_reports(self, player, domain, reports):
        key = player.player_id, domain
        correlation = next(self._serial)
        self._acking.add(key)
        try:
            ack = await self.peer.ack(player, domain, correlation, reports)
        finally:
            self._acking.discard(key)
        self._check_reply(ack, player.player_id, domain, correlation, ack=True)
        if len(ack.results) != len(reports) or any(
            result.seq != report.seq or result.result not in (1, 2) or result.state != report.outcome + 1
            for result, report in zip(ack.results, reports)
        ):
            self._count_event(ConsumerEvent.ACK_ANOMALY)
            raise VersionSkew("inbox ack response inconsistent with durable ledger", halt_reason=HaltReason.ACK_ANOMALY)

    async def _ack_halted_prefix(self, key):
        pending = self._pending_ack[key]
        player, identity, reports = pending
        if not self._current(player, identity):
            if self._pending_ack.get(key) is pending:
                self._pending_ack.pop(key, None)
            return
        try:
            await self._ack_reports(player, key[1], reports)
        except StaleOwner:
            if self._current(player, identity) and self._pending_ack.get(key) is pending:
                self._pending_ack.pop(key, None)
                self._due.pop(key, None)
            return
        except VersionSkew:
            if self._current(player, identity) and self._pending_ack.get(key) is pending:
                self._pending_ack.pop(key, None)
            raise
        if self._current(player, identity) and self._pending_ack.get(key) is pending:
            self._pending_ack.pop(key, None)
            self._due.pop(key, None)

    def _check_reply(self, reply, player_id, domain, correlation, *, ack=False):
        if any(actual not in (0, expected) for actual, expected in zip(
            (reply.player_id, reply.domain, reply.correlation_id), (player_id, domain, correlation)
        )):
            raise RuntimeError("inbox reply identity mismatch")
        if reply.fence == 5:
            self._count_event(ConsumerEvent.STALE_OWNER)
            raise StaleOwner("inbox ownership taken over by newer owner")
        if reply.fence == 6:
            raise VersionSkew("inbox owner_epoch required", halt_reason=HaltReason.EPOCH_REQUIRED)
        if reply.fence == 7:
            raise VersionSkew("inbox owner_epoch ahead", halt_reason=HaltReason.EPOCH_AHEAD)
        if ack and reply.error_message.id == 1005:
            self._count_event(ConsumerEvent.ACK_ANOMALY)
            raise VersionSkew("inbox ack rejected as invalid parameter", halt_reason=HaltReason.ACK_ANOMALY)
        if reply.error_message.id not in (0, 1000) or reply.fence not in (1, 2, 3, 4):
            raise RuntimeError("inbox rejected current ownership fence")

    def _cursor(self, data, domain, *, player_id: int | None = None):
        domains = {}
        for cursor in data.inbox_ledger.cursors:
            if not cursor.domain or cursor.domain in domains:
                if player_id is not None:
                    self._ledger_invalid_players.add(player_id)
                raise VersionSkew("inbox durable ledger has zero or duplicate domain", halt_reason=HaltReason.LEDGER_WRITE)
            if (
                len(cursor.recent) > MAX_RECENT
                or any(a.seq >= b.seq for a, b in zip(cursor.recent, cursor.recent[1:]))
                or any(not entry.seq or entry.seq > cursor.decided_through_seq
                       or entry.outcome not in (APPLIED, REJECTED, SKIPPED) for entry in cursor.recent)
            ):
                if player_id is not None:
                    self._ledger_invalid_players.add(player_id)
                raise VersionSkew("inbox durable ledger is corrupted", halt_reason=HaltReason.LEDGER_WRITE)
            domains[cursor.domain] = cursor
        cursor = domains.get(domain)
        if cursor is not None and carries_unknown(cursor):
            raise VersionSkew("inbox cursor carries unknown fields", halt_reason=HaltReason.VERSION_SKEW)
        return cursor

    async def _consume(self, player, domain, item):
        key = player.player_id, domain
        self._bag_deferred.pop(key, None)
        if not item.seq or not item.request_id:
            raise VersionSkew("inbox item missing seq or request_id", halt_reason=HaltReason.BATCH_MALFORMED)
        if domain == BATTLE and (item.msg_type != 4 or item.directive):
            self._count_event(ConsumerEvent.UNKNOWN_TYPE)
            raise VersionSkew("inbox item violates battle domain contract", halt_reason=HaltReason.UNKNOWN_TYPE)
        data = self.scene.rows.assemble(player.snapshot)
        cursor = self._cursor(data, domain, player_id=player.player_id)
        settlement = None
        audits = []
        if domain == BATTLE:
            settlement = self._payload("BattleSettlementData", item, 16 << 10)
            if (settlement.battle_id != item.request_id or settlement.player_id != player.player_id
                    or settlement.outcome not in (1, 2, 3, 4)):
                raise VersionSkew("battle settlement identity mismatch")
        if cursor is not None and item.seq <= cursor.decided_through_seq:
            saved = next((entry for entry in cursor.recent if entry.seq == item.seq), None)
            if saved is None:
                if domain == BATTLE:
                    raise VersionSkew("battle settlement must replay APPLIED outcome")
                return self._report(item, UNKNOWN, 0)
            if ((saved.request_id, saved.msg_type) != (item.request_id, item.msg_type)
                    or domain == BATTLE and saved.outcome != APPLIED):
                self._count_event(ConsumerEvent.REPLAY_MISMATCH)
                raise ReplayMismatch("inbox replay seq maps to different original")
            if settlement is not None:
                await self._publish(player, settlement)
            return self._report(item, saved.outcome, saved.reason)
        if settlement is not None:
            duplicate = cursor is not None and any(
                entry.request_id == item.request_id and entry.outcome == APPLIED and entry.msg_type == 4
                for entry in cursor.recent
            )
            if duplicate:
                self._count_event(ConsumerEvent.BATTLE_DUPLICATE_REQUEST)
            else:
                if settlement.outcome != 4 and self.settlement.currency_version_skew(settlement, data):
                    raise VersionSkew("battle settlement carries unknown currency or debt field")
                deferred = []
                if not await self.settlement.apply(player, data, settlement, audits=audits, defer_reasons=deferred):
                    if BAG_SPACE_DEFERRED in deferred:
                        self._bag_deferred[key] = player
                    return None
            outcome, reason = APPLIED, 0
        elif item.directive == 1:
            if item.void_reason not in (1, 2):
                self._count_event(ConsumerEvent.UNKNOWN_TYPE)
                raise VersionSkew("unknown inbox void reason", halt_reason=HaltReason.UNKNOWN_TYPE)
            outcome, reason = SKIPPED, item.void_reason
        elif item.directive == 0:
            if domain == COSMETIC_GIFT:
                result = self._cosmetic_gift(player, data, item, audits)
                if result is None:
                    return None
                outcome, reason = result
            elif domain == GM:
                if item.msg_type == 9:
                    result = self._cosmetic_gift_revoke(data, item)
                    if result is None:
                        return None
                    outcome, reason = result
                else:
                    outcome, reason = self._sanction(data, item)
            else:
                self._count_event(ConsumerEvent.UNKNOWN_TYPE)
                raise VersionSkew("unregistered inbox domain", halt_reason=HaltReason.UNKNOWN_TYPE)
        else:
            self._count_event(ConsumerEvent.UNKNOWN_TYPE)
            raise VersionSkew("unknown inbox directive", halt_reason=HaltReason.UNKNOWN_TYPE)
        if cursor is None:
            cursor = data.inbox_ledger.cursors.add(domain=domain)
        cursor.decided_through_seq = item.seq
        cursor.recent.add(seq=item.seq, request_id=item.request_id, msg_type=item.msg_type,
                          outcome=outcome, reason=reason)
        if len(cursor.recent) > MAX_RECENT:
            del cursor.recent[:-MAX_RECENT]

        async def committed(snapshot):
            for audit in audits:
                result = audit(snapshot)
                if isawaitable(result):
                    await result

        await self.scene.commit_player_data(player, data, on_committed=committed if audits else None)
        if settlement is not None and not duplicate:
            await self._publish(player, settlement)
        return self._report(item, outcome, reason)

    def _payload(self, name, item, limit):
        try:
            if len(item.payload) <= limit:
                result = self.protocol.parse(name, item.payload)
                if not carries_unknown(result):
                    return result
        except DecodeError:
            pass
        raise VersionSkew(f"cannot decode inbox payload {name}")

    def _payload_or_none(self, name: str, item, limit: int):
        try:
            return self._payload(name, item, limit)
        except VersionSkew:
            # 坏 protobuf 属于确定性拒绝；携带未知新字段的消息保持 VersionSkew。
            try:
                if len(item.payload) <= limit:
                    self.protocol.parse(name, item.payload)
            except DecodeError:
                return None
            raise

    def _cosmetic_gift(self, player, data, item, audits: list):
        if item.msg_type == 7:
            payload = self._payload_or_none("player_inbox.CosmeticGiftCreditPayload", item, 512)
            if (
                payload is None
                or int(payload.gift_id) == 0
                or int(payload.sender_player_id) == 0
                or not 1 <= int(payload.target_kind) <= 5
                or int(payload.paid_diamond) > _INT64_MAX
            ):
                return REJECTED, PAYLOAD_INVALID
            appearance = getattr(self.scene, "appearance", None)
            if appearance is None:
                return None
            ok, already_owned = appearance.apply_cosmetic_gift_credit(
                data,
                payload,
                travel_pass=getattr(self.scene, "travel_pass", None),
            )
            if not ok:
                return REJECTED, COSMETIC_GIFT_INVALID_TARGET
            if already_owned and int(payload.paid_diamond) > 0:
                refund = self.protocol.message(
                    "player_inbox.CosmeticGiftRefundPayload",
                    gift_id=payload.gift_id,
                    recipient_player_id=player.player_id,
                    refund_diamond=payload.paid_diamond,
                    reason="recipient_already_owned",
                )
                sender_id = int(payload.sender_player_id)
                refund_hook = self.on_cosmetic_gift_refund
                enqueue_hook = getattr(appearance, "enqueue_gift_inbox", None)

                def _dispatch_refund(_snapshot):
                    if refund_hook is not None:
                        refund_hook(sender_id, refund)
                    elif enqueue_hook is not None:
                        enqueue_hook(sender_id, 8, refund.SerializeToString(deterministic=True))
                    logger.info(
                        "[PlayerAppearance] metric=cosmetic_gift_race_refund_dispatched gift_id=%s sender_id=%s refund_diamond=%s",
                        int(payload.gift_id),
                        sender_id,
                        int(payload.paid_diamond),
                    )

                audits.append(_dispatch_refund)
            return APPLIED, 0

        if item.msg_type == 8:
            payload = self._payload_or_none("player_inbox.CosmeticGiftRefundPayload", item, 512)
            if payload is None or int(payload.gift_id) == 0 or not 0 < int(payload.refund_diamond) <= _INT64_MAX:
                return REJECTED, PAYLOAD_INVALID
            before_data = (
                type(data).FromString(data.SerializeToString())
                if getattr(self.assets, "audit_enabled", False)
                else None
            )
            err = self.assets.add_currency(data, _CURRENCY_DIAMOND, int(payload.refund_diamond))
            if err:
                return REJECTED, err
            if before_data is not None:
                audit_cb = self.assets.make_audit_callback(
                    player, before_data, data, TX_COSMETIC_GIFT_REFUND, correlation=int(payload.gift_id), credit=True,
                )
                if audit_cb is not None:
                    audits.append(audit_cb)
            logger.info(
                "[PlayerAppearance] metric=cosmetic_gift_refund_applied player_id=%s gift_id=%s refund_diamond=%s",
                player.player_id,
                int(payload.gift_id),
                int(payload.refund_diamond),
            )
            return APPLIED, 0

        self._count_event(ConsumerEvent.UNKNOWN_TYPE)
        raise VersionSkew("unregistered cosmetic gift message type", halt_reason=HaltReason.UNKNOWN_TYPE)

    def _cosmetic_gift_revoke(self, data, item):
        payload = self._payload_or_none("player_inbox.CosmeticGiftRevokePayload", item, 512)
        if payload is None or int(payload.gift_id) == 0 or not 1 <= int(payload.target_kind) <= 5:
            return REJECTED, PAYLOAD_INVALID
        appearance = getattr(self.scene, "appearance", None)
        if appearance is None:
            return None
        ok = appearance.apply_cosmetic_gift_revoke(
            data,
            payload,
            travel_pass=getattr(self.scene, "travel_pass", None),
        )
        if not ok:
            return REJECTED, COSMETIC_GIFT_INVALID_TARGET
        return APPLIED, 0

    def _sanction(self, data, item):
        if item.msg_type in (1, 2):
            payload = self._payload_or_none("player_inbox.GmCurrencyGainPayload", item, 64)
            if payload is None:
                return REJECTED, PAYLOAD_INVALID
            if payload.currency_type not in self.assets.currency_types:
                raise VersionSkew("unknown currency type in inbox sanction")
            values, key = data.currency.blocked_types, payload.currency_type
            active = item.msg_type == 1
        elif item.msg_type == 3:
            payload = self._payload_or_none("player_inbox.GmCurrencyDebtPayload", item, 1024)
            if payload is None or not 0 < payload.owe_amount < (1 << 63):
                return REJECTED, PAYLOAD_INVALID
            if payload.currency_type not in self.assets.currency_types:
                raise VersionSkew("unknown currency type in inbox debt")
            code = self.assets.attach_debt(data, payload.currency_type, payload.owe_amount,
                                           reason=payload.reason, operator=payload.gm_operator,
                                           expires_at=payload.expires_at)
            if code == 1006:
                raise VersionSkew("currency debt carries unknown fields")
            return (REJECTED, code) if code else (APPLIED, 0)
        elif item.msg_type in (5, 6):
            payload = self._payload_or_none("player_inbox.GmItemGainPayload", item, 64)
            if payload is None:
                return REJECTED, PAYLOAD_INVALID
            values, key = data.item_gain_block.item_config_ids, payload.item_config_id
            if not key:
                return REJECTED, PAYLOAD_INVALID
            active = item.msg_type == 5
        else:
            self._count_event(ConsumerEvent.UNKNOWN_TYPE)
            raise VersionSkew("unregistered inbox sanction type", halt_reason=HaltReason.UNKNOWN_TYPE)
        if active and key not in values:
            values.append(key)
            values.sort()
        elif not active and key in values:
            values.remove(key)
        return APPLIED, 0

    async def _publish(self, player, settlement):
        published = self._published.setdefault(player.entity, [])
        if settlement.battle_id not in published:
            await self.settlement.complete(player, settlement)
            published.append(settlement.battle_id)
            if len(published) > MAX_RECENT:
                del published[0]

    def _report(self, item, outcome, reason):
        return self.protocol.message("player_inbox.PlayerInboxDecisionReport",
                                     seq=item.seq, request_id=item.request_id, outcome=outcome, reason=reason)

    async def close(self):
        self._stopping = True
        await asyncio.gather(*tuple(self._jobs.values()), return_exceptions=True)
