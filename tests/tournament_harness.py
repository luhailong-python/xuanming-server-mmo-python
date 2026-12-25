"""锦标赛 gRPC 用例共用的整套 match 服务：真实验签、真实成局与终局提交，只把 scene、battle、资料与邮件换成替身。"""

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from xuanming.grpc_runtime import GrpcClient, serve_grpc, session_metadata, sign_service_call
from xuanming.login.caller_auth import CallerVerifier
from xuanming.match import (
    BattleNodeEntry,
    GatherPipeline,
    MatchConfig,
    MatchGrpcService,
    MemoryMatchStore,
    MemoryPresenceProvider,
    PlayerPresence,
    SpectateManager,
    StaticBattleNodeResolver,
    TournamentCatalog,
    TournamentManager,
)
from xuanming.match.gather import BATTLE_CREATION_ABSENT
from xuanming.match.model import SETTLEMENT_DISPATCH_APPLIED, SETTLEMENT_DISPATCH_PENDING
from xuanming.match.outbox import OutcomeOutboxWorker
from xuanming.match.spectate_chat import RedisSpectateChatHub
from xuanming.match.spectate_cheer import MemoryCheerStore, RedisCheerStore, SpectateCheerHub
from xuanming.match.tournament_authority import TallyCache
from xuanming.protocol import Protocol

BATTLE_SECRET = b"b" * 32
COMMIT_PATH = "/match.MatchInternal/CommitBattleOutcome"


class RecordingRpc:
    """记录 GatherPipeline 发出的 PrepareBattle / CreateBattle 请求原件并回显成功。"""

    def __init__(self, protocol: Protocol) -> None:
        self.protocol = protocol
        self.prepare_reqs: list = []
        self.create_reqs: list = []
        self.refuse: set[int] = set()  # 场景拒绝备战的玩家

    async def call(self, endpoint: str, path: str, data: bytes, *, timeout: float = 5.0) -> bytes:
        protocol = self.protocol
        if path == "/scene_node.SceneNodeGrpc/PrepareBattle":
            req = protocol.parse("PrepareBattleRequest", data)
            self.prepare_reqs.append(req)
            resp = protocol.message("PrepareBattleResponse", table_fingerprint="fp-v3")
            if req.player_id in self.refuse:
                resp.error_message.id = 3001
                return resp.SerializeToString()
            resp.snapshot.player_id = req.player_id
            resp.snapshot.player_name = f"Daoist{req.player_id}"
            resp.snapshot.class_id = 3
            resp.snapshot.gender = 2
            resp.snapshot.appearance_id = f"skin_{req.player_id}"
        elif path == "/BattleNode/QueryBattleCreation":
            req = protocol.parse("QueryBattleCreationRequest", data)
            resp = protocol.message(
                "QueryBattleCreationResponse", target_instance_id=req.target_instance_id, supported_outcome_protocol_version=1,
                state=BATTLE_CREATION_ABSENT,
            )
        elif path == "/BattleNode/CreateBattle":
            self.create_reqs.append(protocol.parse("CreateBattleRequest", data))
            resp = protocol.message("CreateBattleResponse", adopted_outcome_protocol_version=1, room_count=1)
        else:
            resp = protocol.message("Empty")
        return resp.SerializeToString()

    async def close(self) -> None:
        return None


class FakeRedis:
    """观战喝彩与观战交流用到的那几条命令，键按 ``clock`` 过期；两段脚本按原样逐步照做。"""

    def __init__(self, clock: list[int]) -> None:
        self._clock = clock
        self._data: dict[str, tuple] = {}  # 键 -> (值, 到期时刻)

    def _live(self, key, default=None):
        value, until = self._data.get(key, (default, 0))
        return value if until > self._clock[0] else default

    def _put(self, key, value, ttl_sec) -> None:
        assert ttl_sec > 0
        self._data[key] = (value, self._clock[0] + ttl_sec * 1000)

    async def set(self, key, value, *, nx=False, px=0, ex=0):
        if nx and self._live(key) is not None:
            return None
        self._put(key, str(value).encode(), ex or px / 1000)
        return True

    async def get(self, key):
        return self._live(key)

    async def exists(self, key):
        return int(self._live(key) is not None)

    async def expire(self, key, ttl_sec):
        if self._live(key) is not None:
            self._put(key, self._live(key), ttl_sec)

    async def hget(self, key, name):
        return self._live(key, {}).get(name.encode())

    async def hgetall(self, key):
        return self._live(key, {})

    async def lrange(self, key, start, stop):
        assert (start, stop) == (0, -1)
        return self._live(key, [])

    async def eval(self, script, numkeys, *args):
        keys = args[:numkeys]
        assert len({key.partition("{")[2] for key in keys}) == 1  # 一段脚本里的键必须在同一个 slot
        return {RedisCheerStore._RECORD_LUA: self._record_cheers, RedisSpectateChatHub._SEND_LUA: self._send_chat}[script](*args)

    def _record_cheers(self, room_key, recent_key, count_a, count_b, keep_from, ttl_sec, *items):
        room = self._live(room_key, {})
        added = {b"count_a": count_a, b"count_b": count_b, b"seq": len(items)}
        totals = {name: int(room.get(name, 0)) + n for name, n in added.items()}
        self._put(room_key, {name: b"%d" % n for name, n in totals.items()}, ttl_sec)
        numbered = [b"%d:%s" % (totals[b"seq"] - len(items) + n, item) for n, item in enumerate(items, start=1)]
        self._put(recent_key, [*self._live(recent_key, []), *numbered][keep_from:], ttl_sec)
        return 1

    def _send_chat(
        self, seq_key, msgs_key, cd_key, rate_key, closed_key,
        now_ms, cooldown_ms, player_id, room_limit, ttl_sec, ring_limit, payload,
    ):
        if self._live(closed_key) is not None:
            return [3, 0]
        cooldowns, player = self._live(cd_key, {}), b"%d" % player_id
        if int(cooldowns.get(player, 0)) > now_ms:
            return [1, int(cooldowns[player])]
        second, _, count = self._live(rate_key, b"0:0").partition(b":")
        said = int(count) if int(second) == now_ms // 1000 else 0
        if said >= room_limit:
            return [2, 0]
        self._put(rate_key, b"%d:%d" % (now_ms // 1000, said + 1), ttl_sec)
        self._put(cd_key, {**cooldowns, player: b"%d" % (now_ms + cooldown_ms)}, ttl_sec)
        seq = int(self._live(seq_key, 0)) + 1
        self._put(seq_key, b"%d" % seq, ttl_sec)
        self._put(msgs_key, [*self._live(msgs_key, []), b"%d:%s" % (seq, payload)][-ring_limit:], ttl_sec)
        return [0, seq]


class PlayerDirectory:
    """资料服务替身：默认满级；``levels[pid] = None`` 表示资料里没有这名玩家。"""

    def __init__(self) -> None:
        self.levels: dict[int, int | None] = {}
        self.fail = False

    async def batch_get_player_display(self, player_ids):
        if self.fail:
            raise ConnectionError("data service down")
        found = {pid: self.levels.get(pid, 60) for pid in player_ids}
        return {pid: SimpleNamespace(level=level) for pid, level in found.items() if level is not None}

    async def batch_get_names(self, player_ids):
        if self.fail:
            raise ConnectionError("data service down")
        return {pid: f"道友{pid}" for pid in player_ids if self.levels.get(pid, 60) is not None}


class TextGuard:
    """内容审核替身：名字里带「违规」的拒绝，``down`` 时不可达。"""

    def __init__(self) -> None:
        self.down = False

    async def check_text(self, scene: int, player_id: int, text: str) -> int:
        if self.down:
            raise ConnectionError("content guard down")
        return 3 if "违规" in text else 1


class MailBox:
    def __init__(self, protocol: Protocol) -> None:
        self.protocol = protocol
        self.sent: list = []
        self.tip = 0

    async def send_personal_mail(self, request):
        self.sent.append(request)
        resp = self.protocol.message("mailpb.SendMailResponse", mail_id=0 if self.tip else 70_000 + len(self.sent))
        if self.tip:
            resp.error_message.id = self.tip
        return resp


class TournamentHarness:
    def __init__(self, clock: list[int], *, gm_enabled: bool = False, **rule) -> None:
        self.clock = clock
        self.protocol = protocol = Protocol()
        self._key = Ed25519PrivateKey.generate()
        self.store = MemoryMatchStore(protocol, clock_ms=lambda: clock[0])
        self.config = MatchConfig(require_network_probe=False, battle_outcome_secret=BATTLE_SECRET)
        self.presence = MemoryPresenceProvider()
        self.rpc = RecordingRpc(protocol)
        nodes = StaticBattleNodeResolver(
            [BattleNodeEntry(node_id=10, node_uuid="battle-uuid-1", grpc_endpoint="battle-1:9100", physical_region=1)]
        )
        self.gather = GatherPipeline(protocol, self.store, self.config, self.rpc, self.presence, nodes)
        self.directory, self.guard, self.mail = PlayerDirectory(), TextGuard(), MailBox(protocol)
        catalog = TournamentCatalog.from_tables(None)
        self.manager = TournamentManager(
            protocol,
            self.store,
            catalog=TournamentCatalog(replace(catalog.rule, **rule), catalog.ordered_rewards, round_limit=catalog.round_limit),
            cheers=SpectateCheerHub(protocol, MemoryCheerStore(lambda: clock[0]), flush_interval_sec=0),
            directory=self.directory,
            content_guard=self.guard,
            presence=self.presence,
            mail_client=self.mail,
            mail_secret=b"m" * 32,
            gm_enabled=gm_enabled,
            clock_ms=lambda: clock[0],
        )
        self.manager.authority.tallies = TallyCache(lambda: clock[0] / 1000)
        self.service = MatchGrpcService(
            protocol,
            self.store,
            self.config,
            gate_verifier=CallerVerifier([self._key.public_key()], allowed_callers=("gate",)),
            presence=self.presence,
            battle_nodes=nodes,
            gather=self.gather,
            spectate=SpectateManager(protocol, self.store, self.config, self.rpc, self.presence),
            tournament=self.manager,
            outbox=OutcomeOutboxWorker(protocol, self.store, inbox_call=None, inbox_secret=b"", publish_result=None),
            inline_gather=True,
            clock_ms=lambda: clock[0],
        )

    def online(self, *player_ids: int) -> None:
        for pid in player_ids:
            self.presence.set_presence(
                PlayerPresence(player_id=pid, online=True, zone_id=1, scene_grpc_endpoint="scene-1:9001")
            )

    async def call(self, player_id: int, method: str, **fields):
        path = f"/match.MatchService/{method}"
        request = self.protocol.message(f"match.{method}Request", **fields)
        details = self.protocol.message(
            "SessionDetails", session_id=(1 << 17) | player_id, player_id=player_id, gate_node_id=1, gate_instance_id="gate-v3",
            session_incarnation=100 + player_id, owner_revision=1, authenticated_account=f"Immortal{player_id}",
        )
        metadata = session_metadata(details.SerializeToString(deterministic=True), path, self._key)
        raw = await self.client.call(path, request.SerializeToString(deterministic=True), metadata=metadata)
        return self.protocol.parse(f"match.{method}Response", raw)

    async def finish(self, battle_id: int, winner: int = 0, *, damage: dict[int, int] | None = None, apply: bool = True):
        """按成局原件拼一份终局，走真实的 CommitBattleOutcome；结算随即按已入账放票。"""
        protocol = self.protocol
        formation = await self.store.get_formation(battle_id)
        create = protocol.parse("CreateBattleRequest", bytes(formation.create_request))
        header = {"battle_id": battle_id, "outcome": winner + 1, "total_rounds": 8}
        event = protocol.message(
            "contracts.kafka.BattleResultEvent", battle_config_id=create.battle_config_id, match_mode=create.match_mode,
            finished_at_ms=self.clock[0], settlement_format_version=1, **header,
        )
        for team_index in (0, 1):
            members = [int(p.player_id) for p in create.players if p.team_index == team_index]
            event.teams.add(team_index=team_index, player_ids=members)
            for pid in members:
                event.settlements.add(
                    player_id=pid, player_team_index=team_index, health=500, max_health=1000,
                    total_damage_dealt=(damage or {}).get(pid, 100), **header,
                )
        request = protocol.message(
            "match.CommitBattleOutcomeRequest", battle_id=battle_id, placement_operation_id=formation.operation_id,
            target_instance_id=formation.target_instance_id, raw_result_payload=event.SerializeToString(),
        )
        if apply:
            sign_service_call(COMMIT_PATH, request, "battle", self.clock[0], BATTLE_SECRET)
            raw = await self.client.call(COMMIT_PATH, request.SerializeToString())
            assert protocol.parse("match.CommitBattleOutcomeResponse", raw).decision == 1
        else:
            await self.store.commit_battle_outcome(request)  # 提交之后副本就没了，战果留给结果发件箱补
        for settlement in event.settlements:
            row = await self.store.get_settlement_source(battle_id, int(settlement.player_id))
            assert row.dispatch_state == SETTLEMENT_DISPATCH_PENDING
            await self.store.update_settlement_source(
                battle_id, row.player_id, row.next_retry_ms, inbox_seq=1, inbox_state=1,
                dispatch_state=SETTLEMENT_DISPATCH_APPLIED, next_retry_ms=0,
            )

    async def form_squad(self, captain: int, name: str, *, size: int = 3, emblem_id: int = 0, register: bool = False) -> int:
        """队长 ``captain`` 带 ``captain+1..`` 建一支队，全员在线。"""
        self.online(*range(captain, captain + size))
        created = await self.call(captain, "CreateTournamentSquad", squad_name=name, emblem_id=emblem_id)
        assert not created.error_message.id, created
        for pid in range(captain + 1, captain + size):
            assert not (await self.call(captain, "InviteTournamentMember", target_player_id=pid)).error_message.id
            joined = await self.call(pid, "RespondTournamentInvite", squad_id=created.squad.squad_id, accept=True)
            assert not joined.error_message.id
        if register:
            assert not (await self.call(captain, "RegisterTournamentSquad")).error_message.id
        return int(created.squad.squad_id)

    async def start(self, *captains: int, **fields):
        """队长依次按开始，回最后一次的应答。"""
        for captain in captains:
            started = await self.call(captain, "StartTournamentMatch", **fields)
        return started

    async def stage(self) -> int:
        return (await self.manager.authority.current_season())[0].stage


@asynccontextmanager
async def tournament_harness(clock: list[int], **options):
    harness = TournamentHarness(clock, **options)
    server, port = await serve_grpc(harness.protocol, "127.0.0.1:0", harness.service.services(), pass_context=True)
    harness.client = GrpcClient(f"127.0.0.1:{port}", timeout=5.0)
    try:
        yield harness
    finally:
        await harness.client.close()
        await harness.service.close()
        await server.stop(0)
