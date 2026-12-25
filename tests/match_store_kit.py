"""匹配存储用例共用：同一套断言跑内存双生体与真正的 ``SqlMatchStore``（语句由 sqlite 执行）。

行锁、隔离级别与真正的并发这里验不了，要真库。
"""

from __future__ import annotations

import re
import uuid
from contextlib import asynccontextmanager

import sqlite_mysql

from xuanming.match.battle_scripts import BattleScriptManager
from xuanming.match.config import MatchConfig
from xuanming.match.gather import (
    BattleNodeEntry,
    GatherPipeline,
    Matchmaker,
    MemoryPresenceProvider,
    PlayerPresence,
    StaticBattleNodeResolver,
)
from xuanming.match.match_service import MatchGrpcService, MatchServer
from xuanming.match.model import MODE_1V1, CallerIdentity
from xuanming.match.outbox import OutcomeOutboxWorker
from xuanming.match.spectate import SpectateManager
from xuanming.match.sql_store import SqlMatchStore
from xuanming.match.store import MemoryMatchStore
from xuanming.match.team_service import TeamGrpcService
from xuanming.protocol import Protocol

BACKENDS = ("memory", "sql")
T0 = 1_760_000_000_000
PROTOCOL = Protocol()

_MATCH_REWRITES = [(re.compile(pattern), new) for pattern, new in (
    (r"CAST\(UNIX_TIMESTAMP\(NOW\(3\)\) \* 1000 AS UNSIGNED\)", "now_ms()"),
    (r"VALUES\(`(\w+)`\)", r"excluded.`\1`"),
    (r"ON DUPLICATE KEY UPDATE `(\w+)`=`\1`$", "ON CONFLICT DO NOTHING"),
    (r"^DELETE FROM (\S+) WHERE (.*) LIMIT (\d+)$", r"DELETE FROM \1 WHERE rowid IN (SELECT rowid FROM \1 WHERE \2 LIMIT \3)"),
)]


class _MatchCursor(sqlite_mysql._Cursor):
    async def execute(self, sql, args=()):
        if sql.startswith("SET TRANSACTION"):
            return 0
        for pattern, new in _MATCH_REWRITES:
            sql = pattern.sub(new, sql)
        return await super().execute(sql, args)


class _MatchConnection(sqlite_mysql._Connection):
    @asynccontextmanager
    async def cursor(self):
        yield _MatchCursor(self.pool)


class MatchSqlitePool(sqlite_mysql.SqlitePool):
    def __init__(self, clock) -> None:
        super().__init__("match")
        self._clock = clock

    def now_ms(self) -> int:
        return self._clock()

    @asynccontextmanager
    async def acquire(self):
        async with super().acquire():
            yield _MatchConnection(self)


class Clock:
    def __init__(self, now: int = T0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


def open_store(backend: str, protocol, clock):
    """两种存储，同一个假钟；局号、邀请号从 1001 起。"""
    if backend == "memory":
        return MemoryMatchStore(protocol, clock_ms=clock)
    ids = iter(range(1001, 1_000_000))

    async def next_id() -> int:
        return next(ids)

    return SqlMatchStore(MatchSqlitePool(clock), protocol, next_id=next_id, clock_ms=clock)


def give_work(store, shares) -> None:
    """让 ``store`` 只做归这个副本的后台活：``shares`` 是 {活的种类: 片}，没列出的活一片都没有。"""

    async def owned_work(kind: str) -> frozenset[int]:
        return frozenset(shares.get(kind, ()))

    store.owned_work = owned_work


def caller(player_id: int, *, track: str = "stable") -> CallerIdentity:
    return CallerIdentity(player_id, f"acct-{player_id}", 1, player_id, 1, "gate-1", 1, track)


class BattleWorld:
    """场景与一台战斗节点的替身：备战一律交快照，房间记在内存里。"""

    def __init__(self, protocol, instance: str = "battle-1") -> None:
        self.protocol = protocol
        self.instance = instance  # 登记地址上现在是哪个实例
        self.rooms: dict[int, bytes] = {}  # 局号 -> 建房原件
        self.tombstones: set[int] = set()
        self.cancelled: list[int] = []
        self.observers: dict[int, str] = {}  # 直连观众 -> 登记号
        self.refusing: dict[int, int] = {}  # 备战拒收：玩家 -> 原因码
        self.down: set[str] = set()  # 连不上的方法名

    async def call(self, endpoint, path, data, *, timeout=5.0) -> bytes:
        method = path.rpartition("/")[2]
        if method in self.down:
            raise ConnectionError(method)
        return getattr(self, f"_{method}")(data).SerializeToString()

    async def close(self) -> None:
        pass

    def _PrepareBattle(self, data):
        request = self.protocol.parse("PrepareBattleRequest", data)
        response = self.protocol.message("PrepareBattleResponse", table_fingerprint="fp")
        response.error_message.id = self.refusing.get(request.player_id, 0)
        if not response.error_message.id:
            response.snapshot.player_id = request.player_id
        return response

    def _CancelBattlePrepare(self, data):
        self.cancelled.append(self.protocol.parse("CancelBattlePrepareRequest", data).player_id)
        return self.protocol.message("CancelBattlePrepareRequest")

    def _DestroyBattle(self, data):
        request = self.protocol.parse("DestroyBattleRequest", data)
        if request.target_instance_id != self.instance:
            raise ConnectionAbortedError("destroy refused: another instance")  # C++ 战斗服不替别的实例立墓碑
        if request.battle_id not in self.rooms:
            self.tombstones.add(request.battle_id)
        return self.protocol.message("DestroyBattleRequest")

    def _QueryBattleCreation(self, data):
        request = self.protocol.parse("QueryBattleCreationRequest", data)
        if request.target_instance_id != self.instance:
            return self.protocol.message("QueryBattleCreationResponse")
        state = 1 if request.battle_id in self.rooms else 3 if request.battle_id in self.tombstones else 2
        return self.protocol.message(
            "QueryBattleCreationResponse", state=state, target_instance_id=self.instance,
            supported_outcome_protocol_version=1, adopted_outcome_protocol_version=int(state == 1),
        )

    def _IssueBattleTicket(self, data):
        request = self.protocol.parse("IssueBattleTicketRequest", data)
        response = self.protocol.message("IssueBattleTicketResponse")
        if request.battle_id in self.rooms and request.target_instance_id == self.instance:
            response.assignment.battle_id = request.battle_id
        else:
            response.error_message.id = 1
        return response

    def _AddObserver(self, data):
        request = self.protocol.parse("AddObserverRequest", data)
        response = self.protocol.message("AddObserverResponse")
        if request.battle_id in self.rooms and request.target_instance_id == self.instance:
            self.observers[request.observer_player_id] = request.spectator_operation_id
        else:
            response.error_message.id = 1
        return response

    def _RemoveObserver(self, data):
        request = self.protocol.parse("RemoveObserverRequest", data)
        if request.target_instance_id != self.instance:
            return self.protocol.message("RemoveObserverResponse")
        self.observers.pop(request.observer_player_id, None)
        return self.protocol.message(
            "RemoveObserverResponse", cancelled=True, target_instance_id=self.instance,
            spectator_operation_id=request.spectator_operation_id,
        )

    def _CreateBattle(self, data):
        request = self.protocol.parse("CreateBattleRequest", data)
        self.rooms[request.battle_id] = data
        return self.protocol.message(
            "CreateBattleResponse", battle_id=request.battle_id, adopted_outcome_protocol_version=1,
            target_instance_id=self.instance, room_count=len(self.rooms),
        )


class World:
    """一种存储，加上场景 / 战斗节点替身、开局管线和撮合；``players`` 都在线。"""

    def __init__(self, backend: str, players=(), **config) -> None:
        self.protocol = PROTOCOL
        self.clock = Clock()
        self.store = open_store(backend, self.protocol, self.clock)
        self.config = MatchConfig(**config)
        self.rpc = BattleWorld(self.protocol)
        self.nodes = StaticBattleNodeResolver([BattleNodeEntry(10, self.rpc.instance, "battle:1", physical_region=1)])
        self.presence = MemoryPresenceProvider()
        for player_id in players:
            session = caller(player_id)
            self.presence.set_presence(PlayerPresence(
                player_id=player_id, online=True, scene_grpc_endpoint="scene:1", session_id=session.session_id,
                gate_instance_id=session.gate_instance_id,
            ))
        self.gather = GatherPipeline(self.protocol, self.store, self.config, self.rpc, self.presence, self.nodes)
        self.scripts = BattleScriptManager(self.protocol, self.store)
        self.gather.resolve_team_scripts = self.scripts.resolve_team_scripts
        self.matchmaker = Matchmaker(self.protocol, self.store, self.config, self.gather, self.nodes)

    def server(self, **options) -> MatchServer:
        """装好的整套服务；玩家的请求直接拿玩家号当 context，代替 Gate 签名校验（另有用例）。"""
        shared = dict(
            gate_verifier=None, presence=self.presence, battle_nodes=self.nodes, gather=self.gather, inline_gather=True,
            clock_ms=self.clock,
        )
        spectate = SpectateManager(self.protocol, self.store, self.config, self.rpc, self.presence)
        server = MatchServer(
            protocol=self.protocol, store=self.store, config=self.config, gather=self.gather, matchmaker=self.matchmaker,
            spectate=spectate, team_service=TeamGrpcService(self.protocol, self.store, self.config, **shared),
            match_service=MatchGrpcService(
                self.protocol, self.store, self.config, spectate=spectate, **shared, **options
            ),
            outbox=OutcomeOutboxWorker(
                self.protocol, self.store, inbox_call=None, inbox_secret=b"", publish_result=None, clock_ms=self.clock
            ),
        )

        async def admit(player_id, _path):
            return caller(player_id)

        server.match_service._admit_client = server.team_service._admit_client = admit
        return server

    async def queue(self, player_id: int, *, mode: int = MODE_1V1, config_id: int = 1, team_size: int = 1, **fields):
        return await self.store.join_queue(caller(player_id), **(dict(
            mode=mode, config_id=config_id, team_size=team_size, zone_id=1, request_id=str(uuid.uuid4()),
            request_payload=b"", network_profile=b"", pool_region=1, queue_ttl_ms=600_000,
        ) | fields))

    async def ticket(self, player_id: int):
        return (await self.store.get_queue_status(caller(player_id))).ticket

    async def finish(self, battle_id: int, outcome: int = 1, *, replay: bytes = b"", settlement=None) -> int:
        """战斗打完，提交终局；``settlement`` 是每个人的个人结算都补上的字段。返回这一局的结论。"""
        create = self.protocol.parse("CreateBattleRequest", self.rpc.rooms.pop(battle_id))
        event = self.protocol.message(
            "contracts.kafka.BattleResultEvent", battle_id=battle_id, match_mode=create.match_mode,
            battle_config_id=create.battle_config_id, outcome=outcome, total_rounds=5,
            finished_at_ms=self.clock.now, settlement_format_version=1,
        )
        if create.HasField("ranked_context"):
            event.ranked_context.CopyFrom(create.ranked_context)
        if create.HasField("activity_context"):
            event.activity_context.CopyFrom(create.activity_context)
        for player in create.players:
            team = next((t for t in event.teams if t.team_index == player.team_index), None)
            (team or event.teams.add(team_index=player.team_index)).player_ids.append(player.player_id)
            event.participation_facts.add(player_id=player.player_id, entered_room=True, manual_action_accepted=True)
            event.settlements.add(
                player_id=player.player_id, battle_id=battle_id, outcome=outcome, player_team_index=player.team_index,
                total_rounds=5, participated=True, manual_action_rounds=3, effective_combat_contribution=True,
                **(settlement or {}),
            )
        formation = await self.store.get_formation(battle_id)
        return await self.store.commit_battle_outcome(self.protocol.message(
            "match.CommitBattleOutcomeRequest", battle_id=battle_id, placement_operation_id=formation.operation_id,
            target_instance_id=formation.target_instance_id, raw_result_payload=event.SerializeToString(deterministic=True),
            replay=dict(format_version=1, codec=1, payload=replay) if replay else None,
        ))
