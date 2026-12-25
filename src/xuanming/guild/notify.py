"""帮会对玩家的提示，都在提交之后发：在线的推一条「去拉一次」，落地摘要再记一笔「这个域变了」。

推送至多一次：离线不推、失败不重试。下线、传送途中漏掉的靠落地摘要：客户端落地后逐域比对，只拉变了的。
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from collections.abc import Collection, Coroutine, Iterable, Sequence

from google.protobuf.message import DecodeError, Message

from ..cluster import KafkaCommands
from ..friend.redis_client import SyncDigestBumper
from ..player_locator.keys import SESSION_STATE_ONLINE, session_key
from ..protocol import Protocol

logger = logging.getLogger(__name__)

AFTER_COMMIT_BUDGET_SEC = 3.0  # 一批提示的时限
STRICT_LOOKUP_TIMEOUT_SEC = 0.8


class PlayerSessions:
    """按玩家号批量读会话；同时就是帮会用的在线查询。"""

    def __init__(self, protocol: Protocol, player_redis) -> None:
        self._protocol = protocol
        # Redis Cluster 上这些键散在各个槽位，一条 MGET 会被拒，要分槽读。
        self._mget = getattr(player_redis, "mget_nonatomic", player_redis.mget)

    async def _read(self, player_ids: Collection[int]) -> dict[int, bytes | None]:
        ids = sorted({player_id for player_id in player_ids if player_id > 0})
        if not ids:
            return {}
        values = await self._mget([session_key(player_id) for player_id in ids])
        return dict(zip(ids, values, strict=True))

    def _parse_online(self, raw: bytes | None) -> Message | None:
        """不在线（没有会话，或者断线等重连）返回 None；解不开就抛 DecodeError。"""
        if raw is None:
            return None
        session = self._protocol.parse("playerlocator.PlayerSession", raw)
        return session if session.state == SESSION_STATE_ONLINE else None

    async def online(self, player_ids: Collection[int]) -> dict[int, Message]:
        """此刻在线的人和他们的会话。解不开的按不在线算：拿不准就不推，比推错会话安全。"""
        found: dict[int, Message] = {}
        for player_id, raw in (await self._read(player_ids)).items():
            try:
                session = self._parse_online(raw)
            except DecodeError:
                logger.error("guild player session cannot be decoded player=%d", player_id)
                continue
            if session is not None:
                found[player_id] = session
        return found

    async def batch_online(self, player_ids: Sequence[int], *, strict: bool = False) -> dict[int, bool]:
        """只含在线的人。

        `strict` 给写路径用：有一个人的状态读不到就整体抛错。当成离线会把故障说成「人没凑齐」，当成在线会多发奖。
        """
        if not strict:
            try:
                return dict.fromkeys(await self.online(player_ids), True)
            except Exception as exc:
                logger.error("guild online lookup failed players=%d err=%r", len(player_ids), exc)
                return {}
        async with asyncio.timeout(STRICT_LOOKUP_TIMEOUT_SEC):
            rows = await self._read(player_ids)
        return {player_id: True for player_id, raw in rows.items() if self._parse_online(raw) is not None}


class _AfterCommit:
    """尽力而为的收尾，在后台任务里做：不占玩家请求的时间，请求被取消也照做，做不成只记日志。"""

    def __init__(self) -> None:
        self._tasks: set[asyncio.Task] = set()

    def _start(self, what: str, work: Coroutine) -> None:
        task = asyncio.create_task(self._guard(what, work))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    @staticmethod
    async def _guard(what: str, work: Coroutine) -> None:
        try:
            async with asyncio.timeout(AFTER_COMMIT_BUDGET_SEC):
                await work
        except Exception as exc:
            logger.error("guild after-commit work failed what=%s err=%r", what, exc)

    async def close(self) -> None:
        """停机前等手上的做完，每一件都有自己的时限。"""
        await asyncio.gather(*self._tasks, return_exceptions=True)


class GuildSyncDigest(_AfterCommit):
    """给玩家的落地摘要记一笔「这些域变了」。没接玩家域 Redis 的部署不记。"""

    def __init__(self, bumper: SyncDigestBumper | None = None) -> None:
        super().__init__()
        self._bumper = bumper

    def bump(self, player_ids: Iterable[int], *domains: int) -> None:
        targets = tuple(player_ids)
        if self._bumper is not None and targets and domains:
            self._start("sync_digest", self._bumper.bump_all(targets, *domains))


class KafkaGuildNotifier(_AfterCommit):
    """经 gate 命令主题推给在线玩家。"""

    def __init__(self, protocol: Protocol, sessions: PlayerSessions, commands: KafkaCommands) -> None:
        super().__init__()
        self._protocol = protocol
        self._sessions = sessions
        self._commands = commands

    async def notify(
        self, kind: int, guild_id: int, actor_player_id: int, target_player_id: int, recipients: Sequence[int]
    ) -> None:
        change = self._protocol.message(
            "guildpb.GuildChangedS2C",
            kind=kind,
            guild_id=guild_id,
            actor_player_id=actor_player_id,
            target_player_id=target_player_id,
        )
        self._push_later("GuildServiceNotifyGuildChanged", change, recipients)

    async def notify_war_alert(self, alert: Message, recipients: Sequence[int]) -> None:
        self._push_later("GuildServiceNotifyGuildWarAlert", alert, recipients)

    def _push_later(self, message_name: str, payload: Message, recipients: Sequence[int]) -> None:
        # 先编码再进后台：调用方可能接着复用这条消息。
        content = self._protocol.content(self._protocol.message_ids[message_name], body=payload.SerializeToString())
        self._start(message_name, self._push(content, tuple(recipients)))

    async def _push(self, content: Message, recipients: tuple[int, ...]) -> None:
        gates: defaultdict[tuple[int, str], dict[int, int]] = defaultdict(dict)  # (gate 号, 实例号) -> {会话号: 玩家号}
        for player_id, session in (await self._sessions.online(recipients)).items():
            gate_id = int(session.gate_id) if session.gate_id.isdecimal() else 0
            if not gate_id or not session.gate_instance_id:
                # 没有实例号，gate 就拦不住发给上一个同号实例的旧命令，所以宁可不发。
                logger.error("guild push skipped player=%d: session has no usable gate", player_id)
                continue
            # 同一个会话号出现两次（其中一条是过期的会话记录）gate 会整批不收，只留一个。
            gates[gate_id, session.gate_instance_id].setdefault(session.session_id, player_id)
        for (gate_id, instance_id), targets in gates.items():
            try:
                await self._commands.publish("gate", gate_id, self._command(gate_id, instance_id, targets, content))
            except Exception as exc:
                logger.error("guild push failed gate=%d recipients=%d err=%r", gate_id, len(targets), exc)

    def _command(self, gate_id: int, instance_id: str, targets: dict[int, int], content: Message) -> Message:
        # gate 要求会话号升序、两个列表对齐，再逐个核对会话此刻是不是这名玩家的。
        sessions = sorted(targets)
        event = self._protocol.message(
            "contracts.kafka.BroadcastToPlayersEvent",
            session_list=sessions,
            player_list=[targets[session_id] for session_id in sessions],
            message_content=content,
        )
        return self._protocol.message(
            "contracts.kafka.GateCommand",
            event_id=self._protocol.event_ids["ContractsKafkaBroadcastToPlayersEvent"],
            target_gate_id=gate_id,
            target_instance_id=instance_id,
            payload=event.SerializeToString(),
        )
