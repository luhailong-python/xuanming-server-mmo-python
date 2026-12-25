"""guild 生产对等端到端测试：AssetOp 经济闭环（捐献/商店/粘性 27007/对账回档）与同道历练（大厅/MatchInternal 双向验签/战斗结算/owed 溢出/护栏阻断）。"""

from __future__ import annotations

import asyncio
import functools
from collections import defaultdict
from contextlib import AsyncExitStack
from dataclasses import replace

import grpc
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from wake_redis import check_parked_until_landing

from xuanming.asset_redelivery import ABANDON_AFTER_MS, ABANDON_SEND_GAP_MS
from xuanming.data.asset_ledger import (
    Outcome,
    WORDS as LEDGER_WORDS,
    authorized as ledger_authorized,
    classify as ledger_classify,
    record as ledger_record,
)
from xuanming.grpc_runtime import (
    GrpcClient,
    serve_grpc,
    service_digest,
    session_metadata,
    sign_service_call,
    verify_service_call,
)
from xuanming.guild import (
    ACTIVITY_TYPE_TRIAL,
    ASSET_STREAM_GUILD_CREDIT,
    ASSET_STREAM_GUILD_DEBIT,
    AssetOpRow,
    ERR_GUILD_ASSET_PENDING,
    ERR_GUILD_ASSET_REJECTED,
    ERR_GUILD_CURRENCY_INSUFFICIENT,
    ERR_GUILD_NOT_IN_GUILD,
    ERR_GUILD_SHOP_LIMIT,
    ERR_GUILD_TRIAL_TEAM_INVALID,
    ERR_INVALID_PARAMETER,
    ERR_OK,
    GrpcDataServiceLedgerReader,
    GuildAssetOpCaller,
    GuildAssetOpLoop,
    GuildConfig,
    GuildService,
    GuildTrialCoordinator,
    MATCH_INTERNAL_SECRET_ENV,
    MatchInternalClient,
    MemoryGuildRankStore,
    MemoryGuildStore,
    OP_KIND_ACTIVITY_REWARD,
    OP_KIND_DONATE,
    OP_KIND_SHOP,
    OP_STATUS_ABORTED,
    OP_STATUS_APPLIED,
    OP_STATUS_APPLIED_PARTIAL,
    OP_STATUS_PENDING,
    OP_STATUS_REJECTED,
    ROLE_BLOCKER_ASSET_OP,
    ROLE_BLOCKER_TRIAL_LAUNCH_ROLE,
    ROLE_BLOCKER_TRIAL_LOBBY_SLOT,
    ROLE_BLOCKER_TRIAL_REWARD_OWED,
    SERVICE_GUILD,
    SERVICE_GUILD_INTERNAL,
    SERVICE_ROLE_FENCE,
    SceneTarget,
    removal_token,
)
from xuanming.guild import cleanup as cleanup_module
from xuanming.guild.asset_loop import build_asset_op_request
from xuanming.guild.cleanup import GuildCleanup
from xuanming.guild.errors import (
    ERR_ASSET_CURRENCY_INSUFFICIENT,
    ERR_ASSET_PARTIAL_APPLIED,
    StoreUnavailableError,
    TrialMatchUnavailableError,
)
from xuanming.guild.model import (
    ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE,
    ACTIVITY_BATTLE_REJECT_NONE,
    ASSET_OP_MAX_PENDING,
    BATTLE_ACTIVITY_KIND_GUILD_TRIAL,
    BATTLE_OUTCOME_SIDE_A_WIN,
    COUNTER_KIND_DONATE,
    EMBLEM_REFUND_OWED,
    EmblemRefundOwed,
    MS_PER_DAY,
    MS_PER_HOUR,
    OP_STATUS_ABANDONED,
    ORDER_STATUS_APPLIED,
    ORDER_STATUS_APPLIED_PARTIAL,
    ORDER_STATUS_PENDING,
    ORDER_STATUS_REJECTED,
    OUTCOME_DECISION_COMPLETE,
    ROLE_OFFICER,
    RoleOriginal,
    SYNC_DOMAIN_GUILD as GUILD,
    SYNC_DOMAIN_GUILD_ACTIVITY as ACTIVITY,
    SYNC_DOMAIN_GUILD_APPLICATION as APPLICATION,
    SYNC_DOMAIN_GUILD_ECONOMY as ECONOMY,
    TRIAL_BATTLE_STATE_SETTLED,
    TRIAL_BATTLE_STATE_STARTED,
    TRIAL_LAUNCH_ROLE_ACTIVE,
    TRIAL_LAUNCH_ROLE_RELEASED,
    TRIAL_LAUNCH_STATE_LAUNCHED,
    TRIAL_LAUNCH_STATE_PREPARED,
    TRIAL_LAUNCH_STATE_TERMINAL,
    TRIAL_LOBBY_STATE_ENDED,
    TRIAL_LOBBY_STATE_LAUNCHED,
    TRIAL_LOBBY_STATE_PENDING,
    TRIAL_OCCUPANCY_REJECT_NONE,
    TRIAL_SETTLE_RESULT_POISON,
    TRIAL_SETTLE_RESULT_WIN,
    TX_GUILD_ACTIVITY_REWARD,
    TrialBattleKey,
    TrialLaunchRecord,
    TrialLaunchRoleRecord,
    TrialLobbyRecord,
    TrialLobbySlotRecord,
    TrialOwedRewardRecord,
    WarOwedConvertStatus,
    day_key,
    guild_period_key,
    week_key,
)
from xuanming.guild.notify import GuildSyncDigest
from xuanming.guild.war_rules import SETTLED_ROW_RETENTION_MS
from xuanming.login.caller_auth import CallerVerifier
from xuanming.protocol import Protocol

PROTOCOL = Protocol()

SECRET_COORDINATOR = b"role-fence-coordinator-secret-01234567"
SECRET_ASSET_GUILD = b"asset-op-secret-for-guild-caller-01234"
SECRET_MATCH_GUILD = b"match-internal-secret-for-guild-012345"


def _async_test(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        return asyncio.run(fn(*args, **kwargs))

    return wrapper


class FakeClock:
    def __init__(self, start_ms: int = 1_750_000_000_000) -> None:
        self.now_ms = start_ms

    def __call__(self) -> int:
        return self.now_ms

    def advance(self, delta_ms: int) -> int:
        self.now_ms += delta_ms
        return self.now_ms


class FakeHomeZones:
    def __init__(self, zones: dict[int, int] | None = None) -> None:
        self.zones = dict(zones or {})

    async def get_home_zone(self, player_id: int) -> int:
        return self.zones.get(player_id, 1)


class FakeOnline:
    def __init__(self, online: set[int] | None = None) -> None:
        self.online = set(online or ())

    async def batch_online(self, player_ids, *, strict: bool = False) -> dict[int, bool]:
        return {int(pid): int(pid) in self.online for pid in player_ids}


class RecordingNotifier:
    def __init__(self) -> None:
        self.events: list[tuple[int, int, int, int, tuple[int, ...]]] = []

    async def notify(self, kind: int, guild_id: int, actor_player_id: int, target_player_id: int, recipients) -> None:
        self.events.append((kind, guild_id, actor_player_id, target_player_id, tuple(recipients)))


class RecordingDigest(GuildSyncDigest):
    """记下谁的哪些域被标成变了。"""

    def __init__(self) -> None:
        super().__init__()
        self._marks: defaultdict[int, set[int]] = defaultdict(set)

    def bump(self, player_ids, *domains: int) -> None:
        for player_id in player_ids:
            self._marks[player_id].update(domains)

    def take(self) -> dict[int, set[int]]:
        marks = dict(self._marks)
        self._marks.clear()
        return marks


class FakeSceneAssetServer:
    """严格遵循 nodes/scene_assets.py + data/asset_ledger.py 签名与收据契约的真实 gRPC Scene 资产服务。"""

    def __init__(self, secret: bytes, clock: FakeClock) -> None:
        self.secret = secret
        self.clock = clock
        self.secrets = {"guild": secret}
        self.currencies: dict[tuple[int, int], int] = {}  # (player_id, currency_type) -> balance
        self.items: dict[tuple[int, int], int] = {}  # (player_id, config_id) -> count
        self.online: set[int] = set()
        self.ledgers: dict[int, object] = {}  # player_id -> PlayerAssetOpLedgerComp (内存态)
        self.sql_ledgers: dict[int, object] = {}  # player_id -> PlayerAssetOpLedgerComp (SQL 已提交态)
        self.player_released: set[int] = set()

        # 可编程注入开关
        self.delay_sql_commit: bool = False
        self.force_credit_reject_reason: int = 0
        self.force_credit_partial: bool = False
        self.calls: list[tuple[str, int, int, int]] = []  # (rpc, player_id, stream, seq)

    def set_currency(self, player_id: int, currency_type: int, amount: int) -> None:
        self.currencies[(player_id, currency_type)] = amount

    def flush_sql_ledgers(self) -> None:
        for pid, comp in self.ledgers.items():
            cloned = PROTOCOL.message("PlayerAssetOpLedgerComp")
            cloned.CopyFrom(comp)
            self.sql_ledgers[pid] = cloned

    def _get_ledger(self, player_id: int):
        comp = self.ledgers.get(player_id)
        if comp is None:
            comp = PROTOCOL.message("PlayerAssetOpLedgerComp")
            self.ledgers[player_id] = comp
        return comp

    def _commit_if_immediate(self, player_id: int) -> bool:
        if self.delay_sql_commit:
            return False
        cloned = PROTOCOL.message("PlayerAssetOpLedgerComp")
        cloned.CopyFrom(self._get_ledger(player_id))
        self.sql_ledgers[player_id] = cloned
        return True

    def _resp(self, outcome: Outcome, *, reason: int = 0, durable: bool = True, partial: bool = False):
        msg = PROTOCOL.message("AssetOpResponse", outcome=int(outcome), durable=durable, partial=partial)
        if reason:
            msg.reason.id = reason
        return msg

    async def _handle_scene_rpc(self, rpc: str, request, context, path: str):
        pid = int(request.player_id)
        stream = int(request.stream)
        seq = int(request.seq)
        self.calls.append((rpc, pid, stream, seq))

        # 复用生产 data/asset_ledger.authorized 强制校验签名与调用方白名单
        if not ledger_authorized(rpc, request, self.secrets, self.clock()):
            return self._resp(Outcome.REJECTED, reason=27008, durable=False)

        if pid not in self.online:
            return self._resp(Outcome.NOT_HERE, reason=27006, durable=False)

        comp = self._get_ledger(pid)
        existing_stream = next((st for st in comp.streams if int(st.stream) == stream), None)
        if existing_stream is not None:
            prev = ledger_classify(existing_stream, int(request.stream_epoch), seq)
            if prev in (Outcome.APPLIED, Outcome.REJECTED):
                durable = pid in self.sql_ledgers and not self.delay_sql_commit
                partial = seq in existing_stream.partial_seqs
                reason = ERR_ASSET_PARTIAL_APPLIED if partial else next(
                    (int(r.reason_tip_id) for r in existing_stream.rejections if int(r.seq) == seq), 0
                )
                return self._resp(prev, reason=reason, durable=durable, partial=partial)

        if rpc == "debit":
            if stream != ASSET_STREAM_GUILD_DEBIT or int(request.tx_type) not in (24, 62):
                return self._resp(Outcome.REJECTED, reason=27004, durable=False)
            for cur in request.bundle.currencies:
                bal = self.currencies.get((pid, int(cur.currency_type)), 0)
                if bal < int(cur.amount):
                    ledger_record(comp, request, Outcome.REJECTED, reason=ERR_ASSET_CURRENCY_INSUFFICIENT)
                    durable = self._commit_if_immediate(pid)
                    return self._resp(Outcome.REJECTED, reason=ERR_ASSET_CURRENCY_INSUFFICIENT, durable=durable)
            for cur in request.bundle.currencies:
                key = (pid, int(cur.currency_type))
                self.currencies[key] = self.currencies.get(key, 0) - int(cur.amount)
            ledger_record(comp, request, Outcome.APPLIED, 0)
            durable = self._commit_if_immediate(pid)
            return self._resp(Outcome.APPLIED, durable=durable)

        if rpc == "abort_debit":
            if stream != ASSET_STREAM_GUILD_DEBIT:
                return self._resp(Outcome.REJECTED, reason=27004, durable=False)
            ledger_record(comp, request, Outcome.REJECTED, 0)
            durable = self._commit_if_immediate(pid)
            return self._resp(Outcome.REJECTED, reason=0, durable=durable)

        if rpc == "credit":
            if stream != ASSET_STREAM_GUILD_CREDIT or int(request.tx_type) not in (25, 26, 64):
                return self._resp(Outcome.REJECTED, reason=27004, durable=False)
            if self.force_credit_reject_reason:
                reason = self.force_credit_reject_reason
                ledger_record(comp, request, Outcome.REJECTED, reason)
                durable = self._commit_if_immediate(pid)
                return self._resp(Outcome.REJECTED, reason=reason, durable=durable)
            for it in request.bundle.items:
                key = (pid, int(it.config_id))
                self.items[key] = self.items.get(key, 0) + int(it.count)
            for cur in request.bundle.currencies:
                key = (pid, int(cur.currency_type))
                self.currencies[key] = self.currencies.get(key, 0) + int(cur.amount)
            partial = self.force_credit_partial
            ledger_record(comp, request, Outcome.APPLIED, ERR_ASSET_PARTIAL_APPLIED if partial else 0, partial=partial)
            durable = self._commit_if_immediate(pid)
            return self._resp(
                Outcome.APPLIED,
                reason=ERR_ASSET_PARTIAL_APPLIED if partial else 0,
                durable=durable,
                partial=partial,
            )

        return self._resp(Outcome.UNKNOWN, durable=False)

    async def asset_debit(self, request, context, path: str):
        return await self._handle_scene_rpc("debit", request, context, path)

    async def asset_credit(self, request, context, path: str):
        return await self._handle_scene_rpc("credit", request, context, path)

    async def asset_abort_debit(self, request, context, path: str):
        return await self._handle_scene_rpc("abort_debit", request, context, path)

    async def get_player_asset_op_ledger(self, request, context, path: str):
        pid = int(request.player_id)
        comp = self.sql_ledgers.get(pid)
        resp = PROTOCOL.message(
            "data_service.GetPlayerAssetOpLedgerResponse",
            found=comp is not None,
            player_released=pid in self.player_released,
        )
        if comp is not None:
            resp.ledger.CopyFrom(comp)
        return resp

    def services(self) -> dict:
        return {
            "scene_node.SceneNodeGrpc": {
                "AssetDebit": self.asset_debit,
                "AssetCredit": self.asset_credit,
                "AssetAbortDebit": self.asset_abort_debit,
            },
            "data_service.DataService": {
                "GetPlayerAssetOpLedger": self.get_player_asset_op_ledger,
            },
        }


class DirectSceneResolver:
    def __init__(self, endpoint: str, client: GrpcClient, online_set: set[int]) -> None:
        self._endpoint = endpoint
        self._client = client
        self._online = online_set

    async def resolve(self, player_id: int) -> tuple[SceneTarget | None, bool]:
        if player_id not in self._online:
            return None, True
        return SceneTarget(endpoint=self._endpoint, call=self._client.call), False


class FakeMatchInternalServer:
    """严格遵循 match/match_service.py HMAC 双向签名契约的真实 gRPC MatchInternal 服务。"""

    def __init__(self, secret: bytes, clock: FakeClock) -> None:
        self.secret = secret
        self.clock = clock
        self.occupancies: dict[int, set[int]] = {}  # owner_id -> set(player_ids)
        self.started_battles: dict[int, int] = {}  # request_id -> battle_id
        self.next_battle_id: int = 80001
        self.completions: dict[int, tuple[int, bytes]] = {}  # battle_id -> (decision, raw_payload)
        self.calls: list[str] = []

        # 可编程注入开关
        self.force_start_reject: int = ACTIVITY_BATTLE_REJECT_NONE
        self.tamper_cancel_signature: bool = False
        self.tamper_cancel_digest: bool = False

    def _verify(self, path: str, request) -> bool:
        return verify_service_call(path, request, "guild", self.clock(), self.secret)

    async def acquire_trial_occupancy(self, request, context, path: str):
        self.calls.append("AcquireTrialOccupancy")
        resp = PROTOCOL.message("match.AcquireTrialOccupancyResponse")
        if not self._verify(path, request):
            resp.reject = 3
            return resp
        owner_id = int(request.owner_id)
        pids = {int(r.player_id) for r in request.roster}
        for other_owner, held in self.occupancies.items():
            if other_owner != owner_id:
                conflict = held & pids
                if conflict:
                    resp.reject = 1
                    resp.offender_player_id = min(conflict)
                    return resp
        self.occupancies[owner_id] = pids
        resp.reject = TRIAL_OCCUPANCY_REJECT_NONE
        return resp

    async def release_trial_occupancy(self, request, context, path: str):
        self.calls.append("ReleaseTrialOccupancy")
        resp = PROTOCOL.message("match.ReleaseTrialOccupancyResponse")
        if not self._verify(path, request):
            resp.reject = 3
            return resp
        owner_id = int(request.owner_id)
        held = self.occupancies.get(owner_id)
        if held is not None:
            held -= {int(p) for p in request.player_ids}
            if not held:
                del self.occupancies[owner_id]
        resp.reject = TRIAL_OCCUPANCY_REJECT_NONE
        return resp

    async def start_activity_battle(self, request, context, path: str):
        self.calls.append("StartActivityBattle")
        resp = PROTOCOL.message("match.StartActivityBattleResponse")
        if not self._verify(path, request):
            resp.reject = 5
            return resp
        if self.force_start_reject != ACTIVITY_BATTLE_REJECT_NONE:
            resp.reject = self.force_start_reject
            resp.offender_player_id = int(request.member_player_ids[0]) if request.member_player_ids else 0
            return resp
        req_id = int(request.request_id)
        bid = self.started_battles.get(req_id)
        if bid is None:
            bid = self.next_battle_id
            self.next_battle_id += 1
            self.started_battles[req_id] = bid
        resp.reject = ACTIVITY_BATTLE_REJECT_NONE
        resp.battle_id = bid
        resp.formation_state = 2
        return resp

    async def cancel_activity_battle(self, request, context, path: str):
        self.calls.append("CancelActivityBattle")
        if not self._verify(path, request):
            await context.abort(grpc.StatusCode.PERMISSION_DENIED, "bad guild hmac")
        req_id = int(request.original.request_id)
        bid = self.started_battles.get(req_id, 0)
        reply = PROTOCOL.message(
            "match.CancelActivityBattleResponse",
            battle_id=bid,
            request_cancelled=(bid == 0),
            formation_state=5 if bid == 0 else 2,
            terminal_decision=0,
        )
        reply.request_digest = "0" * 64 if self.tamper_cancel_digest else service_digest(request)
        sign_secret = (b"X" * 32) if self.tamper_cancel_signature else self.secret
        sign_service_call(path + "/reply", reply, "match", self.clock(), sign_secret)
        return reply

    async def get_battle_completion(self, request, context, path: str):
        self.calls.append("GetBattleCompletion")
        resp = PROTOCOL.message("match.GetBattleCompletionResponse")
        if not self._verify(path, request):
            resp.reject = 3
            return resp
        bid = int(request.battle_id)
        entry = self.completions.get(bid)
        if entry is not None:
            resp.decision, resp.raw_payload = entry
        return resp

    def services(self) -> dict:
        return {
            "match.MatchInternal": {
                "AcquireTrialOccupancy": self.acquire_trial_occupancy,
                "ReleaseTrialOccupancy": self.release_trial_occupancy,
                "StartActivityBattle": self.start_activity_battle,
                "CancelActivityBattle": self.cancel_activity_battle,
                "GetBattleCompletion": self.get_battle_completion,
            }
        }


class EconomyTrialHarness:
    """全链路真实 gRPC 集成脚手架：Guild + Scene/DataService + MatchInternal。"""

    def __init__(self, *, asset_op_enabled: bool = True, trials_enabled: bool = True) -> None:
        self.clock = FakeClock()
        self.gate_key = Ed25519PrivateKey.generate()
        self.verifier = CallerVerifier((self.gate_key.public_key(),), allowed_callers=("gate",))
        self.home_zones = FakeHomeZones()
        self.online = FakeOnline()
        self.notifier = RecordingNotifier()
        self.digest = RecordingDigest()
        self.scene_server = FakeSceneAssetServer(SECRET_ASSET_GUILD, self.clock)
        self.match_server = FakeMatchInternalServer(SECRET_MATCH_GUILD, self.clock)
        self.store = MemoryGuildStore(PROTOCOL, clock_ms=self.clock)
        self.rank_store = MemoryGuildRankStore(merged_zones=self.store.merged_zones, clock_ms=self.clock)
        self._asset_op_enabled = asset_op_enabled
        self._trials_enabled = trials_enabled
        self.stack = AsyncExitStack()

        self.guild_client: GrpcClient
        self.scene_client: GrpcClient
        self.match_client_grpc: GrpcClient
        self.asset_loop: GuildAssetOpLoop
        self.trials: GuildTrialCoordinator
        self.service: GuildService

    async def __aenter__(self) -> "EconomyTrialHarness":
        await self.stack.__aenter__()

        scene_srv, scene_port = await serve_grpc(
            PROTOCOL, "127.0.0.1:0", self.scene_server.services(), pass_context=True
        )
        self.stack.push_async_callback(scene_srv.stop, 0)
        scene_endpoint = f"127.0.0.1:{scene_port}"
        self.scene_client = GrpcClient(scene_endpoint, timeout=3.0, enable_retries=False)
        self.stack.push_async_callback(self.scene_client.close)

        match_srv, match_port = await serve_grpc(
            PROTOCOL, "127.0.0.1:0", self.match_server.services(), pass_context=True
        )
        self.stack.push_async_callback(match_srv.stop, 0)
        self.match_client_grpc = GrpcClient(f"127.0.0.1:{match_port}", timeout=3.0, enable_retries=False)
        self.stack.push_async_callback(self.match_client_grpc.close)

        resolver = DirectSceneResolver(scene_endpoint, self.scene_client, self.scene_server.online)
        caller = GuildAssetOpCaller(
            PROTOCOL,
            resolver,
            SECRET_ASSET_GUILD,
            requery_delays_sec=(0.0,),
            clock_ms=self.clock,
        )
        ledger_reader = GrpcDataServiceLedgerReader(PROTOCOL, self.scene_client.call)
        self.asset_loop = GuildAssetOpLoop(
            PROTOCOL,
            self.store,
            caller,
            ledger_reader,
            lease_ms=10_000,
            base_backoff_ms=1_000,
            max_backoff_ms=5_000,
            await_durable_delay_ms=100,
            clock_ms=self.clock,
            rnd=lambda: 0.5,
        )

        match_client = MatchInternalClient(
            PROTOCOL, self.match_client_grpc.call, SECRET_MATCH_GUILD, clock_ms=self.clock
        )
        self.trials = GuildTrialCoordinator(
            PROTOCOL,
            self.store,
            match_client,
            online_resolver=self.online,
            notifier=self.notifier,
            sync_digest=self.digest,
            asset_loop=self.asset_loop if self._asset_op_enabled else None,
            clock_ms=self.clock,
        )

        self.service = GuildService(
            PROTOCOL,
            self.store,
            rank_store=self.rank_store,
            caller_verifier=self.verifier,
            coordinator_secret=SECRET_COORDINATOR,
            home_zones=self.home_zones,
            online_resolver=self.online,
            notifier=self.notifier,
            sync_digest=self.digest,
            asset_loop=self.asset_loop if self._asset_op_enabled else None,
            trials=self.trials if self._trials_enabled else None,
            asset_op_enabled=self._asset_op_enabled,
            trials_enabled=self._trials_enabled,
            clock_ms=self.clock,
        )

        guild_srv, guild_port = await serve_grpc(
            PROTOCOL, "127.0.0.1:0", self.service.services(), pass_context=True
        )
        self.stack.push_async_callback(guild_srv.stop, 0)
        self.guild_client = GrpcClient(f"127.0.0.1:{guild_port}", timeout=3.0, enable_retries=False)
        self.stack.push_async_callback(self.guild_client.close)
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.stack.__aexit__(exc_type, exc, tb)

    def add_player(self, player_id: int, *, zone_id: int = 1, online: bool = True) -> None:
        self.home_zones.zones[player_id] = zone_id
        if online:
            self.online.online.add(player_id)
            self.scene_server.online.add(player_id)

    async def call_guild(self, method: str, req_type: str, resp_type: str, player_id: int, **fields):
        path = f"/{SERVICE_GUILD}/{method}"
        subject = PROTOCOL.message(
            "SessionDetails",
            player_id=player_id,
            authenticated_account=f"acc_{player_id}",
            owner_revision=1,
            session_id=player_id * 10,
            gate_node_id=1,
            gate_instance_id="gate-1",
            session_incarnation=1,
        ).SerializeToString(deterministic=True)
        md = session_metadata(subject, path, self.gate_key)
        req = PROTOCOL.message(req_type, **fields)
        raw = await self.guild_client.call(path, req.SerializeToString(deterministic=True), metadata=md)
        return PROTOCOL.parse(resp_type, raw)

    async def call_internal(self, method: str, req_type: str, resp_type: str, **fields):
        path = f"/{SERVICE_GUILD_INTERNAL}/{method}"
        req = PROTOCOL.message(req_type, **fields)
        raw = await self.guild_client.call(path, req.SerializeToString(deterministic=True))
        return PROTOCOL.parse(resp_type, raw)

    async def call_role_fence(self, method: str, req_type: str, resp_type: str, **fields):
        path = f"/{SERVICE_ROLE_FENCE}/{method}"
        req = PROTOCOL.message(req_type, **fields)
        sign_service_call(path, req, "coordinator", self.clock(), SECRET_COORDINATOR)
        raw = await self.guild_client.call(path, req.SerializeToString(deterministic=True))
        return PROTOCOL.parse(resp_type, raw)

    async def create_guild_with_members(self, name: str, leader_id: int, member_ids: list[int]) -> int:
        self.add_player(leader_id)
        resp = await self.call_guild(
            "CreateGuild", "guildpb.CreateGuildRequest", "guildpb.CreateGuildResponse", leader_id, name=name
        )
        assert resp.error_message.id == ERR_OK
        gid = int(resp.guild.guild_id)
        for pid in member_ids:
            self.add_player(pid)
            ar = await self.call_guild(
                "ApplyJoinGuild", "guildpb.ApplyJoinGuildRequest", "guildpb.ApplyJoinGuildResponse", pid, guild_id=gid
            )
            assert ar.error_message.id == ERR_OK
            rv = await self.call_guild(
                "ReviewGuildApplication",
                "guildpb.ReviewGuildApplicationRequest",
                "guildpb.ReviewGuildApplicationResponse",
                leader_id,
                applicant_player_id=pid,
                approve=True,
            )
            assert rv.error_message.id == ERR_OK
        return gid


@_async_test
async def test_donate_idempotency_scene_debit_ledger_proof_and_rejection_refund():
    async with EconomyTrialHarness(asset_op_enabled=True, trials_enabled=False) as h:
        gid = await h.create_guild_with_members("玄冥捐献堂", 1001, [])
        donate_cfg = next(iter(h.store.catalog.sorted_donates()))
        h.scene_server.set_currency(1001, donate_cfg.currency_type, donate_cfg.cost_amount * 5)

        # 1. 正常捐献：同步经 Scene AssetDebit 签名扣款 + DataService SQL 账本核验 -> 终结 APPLIED -> 资金与帮贡到账
        r1 = await h.call_guild(
            "DonateToGuild",
            "guildpb.DonateToGuildRequest",
            "guildpb.DonateToGuildResponse",
            1001,
            donate_id=donate_cfg.donate_id,
            client_request_id=9001,
            expected_guild_id=gid,
        )
        assert r1.error_message.id == ERR_OK
        assert r1.donation.status == ORDER_STATUS_APPLIED
        assert r1.guild.funds == donate_cfg.funds_gain
        contrib = await h.store.get_member_contribution(gid, 1001)
        assert contrib == (donate_cfg.contribution_gain, donate_cfg.contribution_gain)
        assert h.scene_server.currencies[(1001, donate_cfg.currency_type)] == donate_cfg.cost_amount * 4

        # 2. 相同 client_request_id 幂等重放：不重复扣款、不重复发资金/帮贡
        r1_replay = await h.call_guild(
            "DonateToGuild",
            "guildpb.DonateToGuildRequest",
            "guildpb.DonateToGuildResponse",
            1001,
            donate_id=donate_cfg.donate_id,
            client_request_id=9001,
            expected_guild_id=gid,
        )
        assert r1_replay.error_message.id == ERR_OK
        assert r1_replay.donation.op_id == r1.donation.op_id
        assert r1_replay.donation.status == ORDER_STATUS_APPLIED
        assert h.scene_server.currencies[(1001, donate_cfg.currency_type)] == donate_cfg.cost_amount * 4

        # 同 client_request_id 换参数 -> ERR_INVALID_PARAMETER
        r1_bad = await h.call_guild(
            "DonateToGuild",
            "guildpb.DonateToGuildRequest",
            "guildpb.DonateToGuildResponse",
            1001,
            donate_id=donate_cfg.donate_id + 1,
            client_request_id=9001,
            expected_guild_id=gid,
        )
        assert r1_bad.error_message.id == ERR_INVALID_PARAMETER

        # 3. 货币不足被 Scene 拒绝（27000）：返回 ERR_GUILD_CURRENCY_INSUFFICIENT 且退回每日捐献次数
        h.scene_server.set_currency(1001, donate_cfg.currency_type, 0)
        usage_before = await h.store.get_counter_usage(1001, 1, (day_key(h.clock()),))
        r_rej = await h.call_guild(
            "DonateToGuild",
            "guildpb.DonateToGuildRequest",
            "guildpb.DonateToGuildResponse",
            1001,
            donate_id=donate_cfg.donate_id,
            client_request_id=9002,
            expected_guild_id=gid,
        )
        assert r_rej.error_message.id == ERR_GUILD_CURRENCY_INSUFFICIENT
        assert r_rej.donation.status == ORDER_STATUS_REJECTED
        usage_after = await h.store.get_counter_usage(1001, 1, (day_key(h.clock()),))
        assert usage_after == usage_before

        # 4. 超期走 AssetAbortDebit 终止并退回计数器
        h.scene_server.online.discard(1001)  # 模拟离线，首次投递挂起 PENDING
        r_off = await h.call_guild(
            "DonateToGuild",
            "guildpb.DonateToGuildRequest",
            "guildpb.DonateToGuildResponse",
            1001,
            donate_id=donate_cfg.donate_id,
            client_request_id=9003,
            expected_guild_id=gid,
        )
        assert r_off.error_message.id == ERR_OK
        assert r_off.donation.status == ORDER_STATUS_PENDING
        abort_op_id = int(r_off.donation.op_id)

        # 推进时钟超过 deadline 后玩家重新上线，后台 tick 发送 AssetAbortDebit -> OP_STATUS_ABORTED 并退计数
        h.clock.advance((h.store.catalog.rule.asset_op_deadline_seconds + 10) * 1000)
        h.scene_server.online.add(1001)
        processed = await h.asset_loop.tick()
        assert processed == 1
        aborted = await h.store.get_asset_op(abort_op_id, 1001)
        assert aborted is not None and aborted.status == OP_STATUS_ABORTED
        assert any(call[0] == "abort_debit" for call in h.scene_server.calls)
        usage_after_abort = await h.store.get_counter_usage(1001, 1, (day_key(h.clock() - (h.store.catalog.rule.asset_op_deadline_seconds + 10) * 1000),))
        assert usage_after_abort == usage_before

    # 5. 显式关闭 asset_op_enabled=False 时仍返回 kGuildAssetPending (14026)
    async with EconomyTrialHarness(asset_op_enabled=False, trials_enabled=False) as h_off:
        gid = await h_off.create_guild_with_members("禁用通道帮", 1099, [])
        donate_cfg = next(iter(h_off.store.catalog.sorted_donates()))
        r_disabled = await h_off.call_guild(
            "DonateToGuild",
            "guildpb.DonateToGuildRequest",
            "guildpb.DonateToGuildResponse",
            1099,
            donate_id=donate_cfg.donate_id,
            client_request_id=1,
            expected_guild_id=gid,
        )
        assert r_disabled.error_message.id == ERR_GUILD_ASSET_PENDING


async def _unlock_emblem(h: EconomyTrialHarness, player_id: int, emblem_id: int, key: int):
    return await h.call_guild(
        "UnlockGuildEmblem",
        "guildpb.UnlockGuildEmblemRequest",
        "guildpb.UnlockGuildEmblemResponse",
        player_id,
        client_request_id=key,
        emblem_id=emblem_id,
        expected_price_diamond=180,
    )


@_async_test
async def test_emblem_unlock_in_flight_guard_pushes_and_wears_the_new_emblem():
    async with EconomyTrialHarness(trials_enabled=False) as h:
        gid = await h.create_guild_with_members("玄冥帮徽堂", 1101, [1102])
        h.scene_server.set_currency(1101, 1, 1000)

        # 帮主此刻不在线：下单成功但还没扣款；换一个键再买同一枚，挡下来，不能扣第二笔。
        h.scene_server.online.discard(1101)
        first = await _unlock_emblem(h, 1101, 1, 7001)
        assert first.error_message.id == ERR_OK and first.status == ORDER_STATUS_PENDING
        again = await _unlock_emblem(h, 1101, 1, 7002)
        assert again.error_message.id == ERR_GUILD_ASSET_PENDING
        assert (again.op_id, again.emblem_id, again.cost_diamond) == (0, 1, 180)
        assert not again.error_message.parameters

        # 后台补投到账：全帮都收到「帮徽变了」，包括一直在等结局的下单人。
        h.scene_server.online.add(1101)
        h.notifier.events.clear()
        h.clock.advance(11_000)
        assert await h.asset_loop.tick() == 1
        assert h.notifier.events == [(16, gid, 0, 1101, (1101, 1102))]
        assert h.scene_server.currencies[(1101, 1)] == 820

        # 同一个键重发回它自己的结局，而不是「已解锁」。
        replay = await _unlock_emblem(h, 1101, 1, 7001)
        assert replay.replayed and replay.status == ORDER_STATUS_APPLIED and replay.op_id == first.op_id

        # 当场到账：下单人手上有回包，只告诉别人；买下就换上新的这枚。
        h.notifier.events.clear()
        second = await _unlock_emblem(h, 1101, 2, 7003)
        assert second.status == ORDER_STATUS_APPLIED
        assert (second.guild.emblem_skin_id, second.guild.unlocked_emblem_bits) == (2, 0b11)
        assert h.notifier.events == [(16, gid, 1101, 0, (1102,))]

        # 灵石不够：当场被拒的结局在回包里，不再推；后台才被拒的推给本人「没扣成」。
        h.scene_server.set_currency(1101, 1, 10)
        h.notifier.events.clear()
        poor = await _unlock_emblem(h, 1101, 3, 7004)
        assert poor.error_message.id == ERR_GUILD_CURRENCY_INSUFFICIENT and h.notifier.events == []
        h.scene_server.online.discard(1101)
        assert (await _unlock_emblem(h, 1101, 3, 7005)).status == ORDER_STATUS_PENDING
        h.scene_server.online.add(1101)
        h.clock.advance(11_000)
        await h.asset_loop.tick()
        assert h.notifier.events == [(17, gid, 0, 1101, (1101,))]


@_async_test
async def test_emblem_charged_after_disband_is_refunded_exactly_once():
    async with EconomyTrialHarness(trials_enabled=False) as h:
        gid = await h.create_guild_with_members("玄冥散伙堂", 1201, [])
        h.scene_server.set_currency(1201, 1, 1000)

        # 场景已扣款但还没落库，帮主先解散：截止被提前，下一轮改发中止，而中止拦不住已经扣到账的这一笔。
        h.scene_server.delay_sql_commit = True
        bought = await _unlock_emblem(h, 1201, 1, 7101)
        assert bought.status == ORDER_STATUS_PENDING and h.scene_server.currencies[(1201, 1)] == 820
        assert (
            await h.call_guild("DisbandGuild", "guildpb.DisbandGuildRequest", "guildpb.DisbandGuildResponse", 1201)
        ).error_message.id == ERR_OK
        h.scene_server.delay_sql_commit = False
        h.scene_server.flush_sql_ledgers()
        h.notifier.events.clear()
        h.clock.advance(11_000)
        assert await h.asset_loop.tick() == 1
        assert h.scene_server.calls[-1][0] == "abort_debit"
        assert h.notifier.events == [(21, gid, 0, 1201, (1201,))]

        # 重发同一个键：到账了，但带着没解锁的原因。
        replay = await _unlock_emblem(h, 1201, 1, 7101)
        assert (replay.status, replay.reason_tip_id) == (ORDER_STATUS_APPLIED, 14001)

        # 欠着退款的角色不能过户、不能删。
        blocked = await h.call_role_fence(
            "PrepareRoleFreeze",
            "rolefence.PrepareRoleFreezeRequest",
            "rolefence.PrepareRoleFreezeResponse",
            state=PROTOCOL.message(
                "rolefence.RoleFenceState",
                player_id=1201,
                account="acc_1201",
                owner_revision=1,
                freeze_token=9,
                version=2,
                home_zone=1,
            ),
            dry_run=True,
        )
        assert blocked.blocker == "guild_emblem_refund_owed"

        # 两个副本同时转同一行：只有一个转成；到账后灵石原额回来，提示一次「到账」。
        (owed,) = await h.store.list_emblem_refund_owed()
        assert (await h.asset_loop.convert_emblem_refunds_once())["converted"] == 1
        assert await h.store.convert_emblem_refund_owed(owed, 99_001, h.clock()) == WarOwedConvertStatus.GONE
        assert not await h.asset_loop.convert_emblem_refunds_once()
        h.notifier.events.clear()
        assert await h.asset_loop.tick() == 1
        assert h.scene_server.currencies[(1201, 1)] == 1000
        assert h.notifier.events == [(13, gid, 0, 1201, (1201,))]


@_async_test
async def test_emblem_refund_waits_out_a_frozen_role_and_disband_aborts_an_uncharged_purchase():
    async with EconomyTrialHarness(trials_enabled=False) as h:
        gid = await h.create_guild_with_members("玄冥冻结堂", 1301, [])
        h.scene_server.set_currency(1301, 1, 1000)

        # 还没扣到款就解散：中止成功，一分没扣，也不欠退款。
        h.scene_server.online.discard(1301)
        assert (await _unlock_emblem(h, 1301, 1, 7201)).status == ORDER_STATUS_PENDING
        await h.call_guild("DisbandGuild", "guildpb.DisbandGuildRequest", "guildpb.DisbandGuildResponse", 1301)
        h.scene_server.online.add(1301)
        h.notifier.events.clear()
        h.clock.advance(11_000)
        assert await h.asset_loop.tick() == 1
        assert h.scene_server.currencies[(1301, 1)] == 1000
        assert h.notifier.events == [(17, gid, 0, 1301, (1301,))]
        assert await h.store.list_emblem_refund_owed() == []

        # 角色冻结时欠款留着，不发号也不入流；解冻后照常退。
        owed = EmblemRefundOwed(1301, 555, gid, 1, _diamond_bundle(180), h.clock())
        await h.store._run_tx(lambda tx: tx.war_insert(EMBLEM_REFUND_OWED, owed))
        fence = dict(player_id=1301, account="acc_1301", owner_revision=1, home_zone=1)
        await h.store.apply_role_fence(PROTOCOL.message("rolefence.RoleFenceState", freeze_token=9, version=2, **fence))
        assert (await h.asset_loop.convert_emblem_refunds_once())["waiting"] == 1
        await h.store.apply_role_fence(PROTOCOL.message("rolefence.RoleFenceState", version=3, **fence))
        assert (await h.asset_loop.convert_emblem_refunds_once())["converted"] == 1
        assert await h.asset_loop.tick() == 1
        assert h.scene_server.currencies[(1301, 1)] == 1180


def _diamond_bundle(amount: int) -> bytes:
    bundle = PROTOCOL.message("AssetBundle")
    bundle.currencies.add(currency_type=1, amount=amount)
    return bundle.SerializeToString(deterministic=True)


@_async_test
async def test_buy_shop_goods_credit_rejection_refund_and_sticky_partial_27007():
    async with EconomyTrialHarness(asset_op_enabled=True, trials_enabled=False) as h:
        gid = await h.create_guild_with_members("玄冥商行", 2001, [])
        goods = next(g for g in h.store.catalog.sorted_shops() if g.required_guild_level <= 1)
        init_balance = goods.cost_contribution * 10
        h.store.set_member_contribution_for_test(gid, 2001, init_balance, init_balance)

        # 1. 正常购买：预扣帮贡 -> Scene AssetCredit (tx_type=25) -> SQL 账本核验 -> APPLIED
        r_ok = await h.call_guild(
            "BuyGuildShopGoods",
            "guildpb.BuyGuildShopGoodsRequest",
            "guildpb.BuyGuildShopGoodsResponse",
            2001,
            goods_id=goods.goods_id,
            count=2,
            client_request_id=3001,
            expected_guild_id=gid,
        )
        assert r_ok.error_message.id == ERR_OK
        assert r_ok.order.status == ORDER_STATUS_APPLIED
        assert r_ok.contribution_balance == init_balance - goods.cost_contribution * 2
        assert h.scene_server.items[(2001, goods.item_id)] == goods.item_count * 2

        # 超出单次最大购买上限（min(20, max_stack // item_count)）被拒绝
        r_cap = await h.call_guild(
            "BuyGuildShopGoods",
            "guildpb.BuyGuildShopGoodsRequest",
            "guildpb.BuyGuildShopGoodsResponse",
            2001,
            goods_id=goods.goods_id,
            count=21,
            client_request_id=3002,
            expected_guild_id=gid,
        )
        assert r_cap.error_message.id == ERR_GUILD_SHOP_LIMIT

        # 2. Scene 拒绝发奖：自动退还帮贡余额与限购计数
        bal_before_rej = r_ok.contribution_balance
        h.scene_server.force_credit_reject_reason = 27004
        r_rej = await h.call_guild(
            "BuyGuildShopGoods",
            "guildpb.BuyGuildShopGoodsRequest",
            "guildpb.BuyGuildShopGoodsResponse",
            2001,
            goods_id=goods.goods_id,
            count=1,
            client_request_id=3003,
            expected_guild_id=gid,
        )
        h.scene_server.force_credit_reject_reason = 0
        assert r_rej.error_message.id == ERR_GUILD_ASSET_REJECTED
        assert r_rej.order.status == ORDER_STATUS_REJECTED
        assert r_rej.contribution_balance == bal_before_rej

        # 3. 粘性 27007 部分发放：先延迟 SQL 提交（校验重排保留 last_reason=27007），再落盘终结为 APPLIED_PARTIAL 且不退帮贡
        h.scene_server.force_credit_partial = True
        h.scene_server.delay_sql_commit = True
        r_part = await h.call_guild(
            "BuyGuildShopGoods",
            "guildpb.BuyGuildShopGoodsRequest",
            "guildpb.BuyGuildShopGoodsResponse",
            2001,
            goods_id=goods.goods_id,
            count=1,
            client_request_id=3004,
            expected_guild_id=gid,
        )
        assert r_part.error_message.id == ERR_OK
        assert r_part.order.status == ORDER_STATUS_PENDING
        part_op = await h.store.get_asset_op(int(r_part.order.op_id), 2001)
        assert part_op is not None
        assert part_op.last_reason == ERR_ASSET_PARTIAL_APPLIED

        # 落盘 SQL 账本并取消 partial 标志（测试粘性 27007），后台 tick 推进终结为 APPLIED_PARTIAL
        h.scene_server.delay_sql_commit = False
        h.scene_server.force_credit_partial = False
        h.scene_server.flush_sql_ledgers()
        h.clock.advance(500)
        assert await h.asset_loop.tick() == 1
        finalized_part = await h.store.get_asset_op(int(r_part.order.op_id), 2001)
        assert finalized_part is not None
        assert finalized_part.status == OP_STATUS_APPLIED_PARTIAL
        # APPLIED_PARTIAL 绝不做对侧退款
        contrib_after_part = await h.store.get_member_contribution(gid, 2001)
        assert contrib_after_part is not None
        assert contrib_after_part[1] == bal_before_rej - goods.cost_contribution

        # 4. ListAppliedAssetOpsSince 返回 APPLIED 与 APPLIED_PARTIAL（排除 REJECTED）
        since_ms = h.clock() - 60_000
        applied_resp = await h.call_internal(
            "ListAppliedAssetOpsSince",
            "guildpb.ListAppliedAssetOpsSinceRequest",
            "guildpb.ListAppliedAssetOpsSinceResponse",
            zone_id=1,
            player_ids=[2001],
            since_ms=since_ms,
            limit=10,
        )
        op_statuses = {int(o.op_id): int(o.status) for o in applied_resp.ops}
        assert op_statuses == {
            int(r_ok.order.op_id): OP_STATUS_APPLIED,
            int(r_part.order.op_id): OP_STATUS_APPLIED_PARTIAL,
        }


@_async_test
async def test_guild_trial_full_lifecycle_win_settlement_owed_overflow_and_fallback_sweep():
    async with EconomyTrialHarness(asset_op_enabled=True, trials_enabled=True) as h:
        # 成员入会需满 activity_join_min_hours（推进时钟 48h 满足条件）
        gid = await h.create_guild_with_members("同道历练宗", 3001, [3002, 3003])
        h.clock.advance(48 * MS_PER_HOUR)

        trial_row = next(r for r in h.store.catalog.activities if r.activity_type == ACTIVITY_TYPE_TRIAL)
        # 实表默认关闭日常帮会历练（反上班化）；本用例显式启用内存行以继续覆盖历练状态机与对账。
        trial_row = replace(trial_row, enabled=True)
        h.store.catalog.activities = tuple(
            trial_row if r.activity_id == trial_row.activity_id else r for r in h.store.catalog.activities
        )

        # 1. StartGuildTrial -> AcquireTrialOccupancy -> SQL lobby PENDING
        h.digest.take()
        st = await h.call_guild(
            "StartGuildTrial",
            "guildpb.StartGuildTrialRequest",
            "guildpb.StartGuildTrialResponse",
            3001,
            activity_id=trial_row.activity_id,
            member_player_ids=[3001, 3002, 3003],
        )
        assert st.error_message.id == ERR_OK
        assert st.activity.trial_lobby.state == TRIAL_LOBBY_STATE_PENDING
        lobby_id = int(st.activity.trial_lobby.lobby_id)
        assert lobby_id > 0
        assert lobby_id in h.match_server.occupancies
        assert h.match_server.occupancies[lobby_id] == {3001, 3002, 3003}
        # 逐个推给被邀请的人，对象就是他自己：客户端靠这个弹邀请框。
        assert h.notifier.events[-2:] == [(12, gid, 3001, pid, (pid,)) for pid in (3002, 3003)]
        assert h.digest.take() == dict.fromkeys((3001, 3002, 3003), {ACTIVITY})

        # 2. 队友 3002 同意（仍在等待 3003）
        r2 = await h.call_guild(
            "RespondGuildTrialInvite",
            "guildpb.RespondGuildTrialInviteRequest",
            "guildpb.RespondGuildTrialInviteResponse",
            3002,
            lobby_id=lobby_id,
            accept=True,
        )
        assert r2.error_message.id == ERR_OK
        assert r2.activity.trial_lobby.state == TRIAL_LOBBY_STATE_PENDING
        assert set(r2.activity.trial_lobby.accepted_player_ids) == {3001, 3002}

        # 3. 队友 3003 同意 -> 齐人发战 -> StartActivityBattle -> 登记 STARTED battle & LAUNCHED lobby
        r3 = await h.call_guild(
            "RespondGuildTrialInvite",
            "guildpb.RespondGuildTrialInviteRequest",
            "guildpb.RespondGuildTrialInviteResponse",
            3003,
            lobby_id=lobby_id,
            accept=True,
        )
        assert r3.error_message.id == ERR_OK
        assert r3.activity.trial_lobby.state == TRIAL_LOBBY_STATE_LAUNCHED
        battle_id = int(r3.activity.trial_lobby.battle_id)
        assert battle_id > 0
        battle_rec = await h.store.get_trial_battle(battle_id)
        assert battle_rec is not None and battle_rec.state == TRIAL_BATTLE_STATE_STARTED

        # 给 3002 预填满 16 条 GUILD_CREDIT pending 槽位，制造 guild_trial_reward_owed 溢出场景
        _, epoch_3002 = await h.store._run_tx(
            lambda tx: tx.ensure_and_lock_seq(3002, ASSET_STREAM_GUILD_CREDIT, h.clock())
        )
        filler_op_ids: list[int] = []
        for idx in range(ASSET_OP_MAX_PENDING):
            oid = await h.store.allocate_op_id()
            seq, ep = await h.store._run_tx(lambda tx: tx.allocate_seq(3002, ASSET_STREAM_GUILD_CREDIT, h.clock()))
            filler_op_ids.append(oid)
            h.store.seed_asset_op_for_test(
                AssetOpRow(
                    op_id=oid,
                    player_id=3002,
                    stream=ASSET_STREAM_GUILD_CREDIT,
                    seq=seq,
                    guild_id=gid,
                    kind=OP_KIND_SHOP,
                    status=OP_STATUS_PENDING,
                    durable=0,
                    attempts=0,
                    next_attempt_ms=h.clock() + 60_000,
                    deadline_ms=0,
                    payload=b"",
                    ref_id=1,
                    ref_count=1,
                    period_key=day_key(h.clock()),
                    contribution_delta=0,
                    funds_delta=0,
                    reason_tip_id=0,
                    created_ms=h.clock(),
                    updated_ms=h.clock(),
                    lease_until_ms=0,
                    lease_token=0,
                    tx_type=25,
                    last_outcome=0,
                    last_reason=0,
                    stream_epoch=ep,
                )
            )

        # 4. 消费 BattleResultEvent (WIN)：3001 存活、3002 阵亡（仍领奖且溢出 owed）、3003 逃跑（排除领奖）
        ev = PROTOCOL.message(
            "contracts.kafka.BattleResultEvent",
            battle_id=battle_id,
            outcome=BATTLE_OUTCOME_SIDE_A_WIN,
            winner_team_index=0,
            finished_at_ms=h.clock(),
            fled_player_ids=[3003],
            dead_player_ids=[3002],
        )
        ev.teams.add(team_index=0, player_ids=[3001, 3002, 3003])
        ev.activity_context.kind = BATTLE_ACTIVITY_KIND_GUILD_TRIAL
        ev.activity_context.guild_id = gid
        ev.activity_context.activity_id = trial_row.activity_id
        ev.activity_context.period_key = battle_rec.period_key
        ev.activity_context.guild_period_key = battle_rec.guild_period_key
        ev.activity_context.initiator_player_id = 3001
        ev.activity_context.launch_request_id = lobby_id

        h.digest.take()
        settle_res = await h.service.handle_battle_result_event(ev)
        assert h.digest.take() == dict.fromkeys((3001, 3002, 3003), {ACTIVITY, GUILD})  # 帮会资金也变了
        assert settle_res is not None
        assert settle_res.status == "settled"
        assert settle_res.result == TRIAL_SETTLE_RESULT_WIN
        assert set(settle_res.rewarded) == {3001, 3002}
        assert settle_res.funds_granted is True
        assert settle_res.owed == (3002,)
        # 占用已释放、launch 终结、大厅关闭
        assert lobby_id not in h.match_server.occupancies
        settled_b = await h.store.get_trial_battle(battle_id)
        assert settled_b is not None and settled_b.state == TRIAL_BATTLE_STATE_SETTLED
        launch_after = await h.store.get_trial_launch(lobby_id)
        assert launch_after is not None and launch_after.state == TRIAL_LAUNCH_STATE_TERMINAL

        # 3001 的道具奖励已同步经 Scene AssetCredit (tx_type=26) 发放；3003 未获得帮贡
        guild_after = await h.store.get_guild(gid)
        assert guild_after is not None and guild_after.funds == trial_row.guild_funds
        c1 = await h.store.get_member_contribution(gid, 3001)
        c2 = await h.store.get_member_contribution(gid, 3002)
        c3 = await h.store.get_member_contribution(gid, 3003)
        assert c1 == (trial_row.personal_contribution, trial_row.personal_contribution)
        assert c2 == (trial_row.personal_contribution, trial_row.personal_contribution)
        assert c3 == (0, 0)
        for item_id, cnt in h.store.catalog.reward_items(trial_row.reward_id):
            assert h.scene_server.items[(3001, item_id)] == cnt

        # 5. 清空 3002 挂起槽后，convert_owed_rewards_once 将 owed 转为 asset_op 并经 Scene 发放
        for oid in filler_op_ids:
            h.store.state.asset_ops[oid] = replace(h.store.state.asset_ops[oid], status=OP_STATUS_APPLIED)
        assert await h.trials.convert_owed_rewards_once() == 1
        assert await h.store.list_trial_rewards_owed() == []
        for item_id, cnt in h.store.catalog.reward_items(trial_row.reward_id):
            assert h.scene_server.items[(3002, item_id)] == cnt

        # 6. 兜底对账：GetBattleCompletion 补结算超时未收 Kafka 事件的 STARTED 对局
        overdue_bid = 90001
        await h.store.register_trial_battle(
            TrialBattleKey(
                battle_id=overdue_bid,
                guild_id=gid,
                activity_id=trial_row.activity_id,
                period_key=day_key(h.clock()),
                guild_period_key=guild_period_key(trial_row, h.clock()),
                initiator_player_id=3001,
                launch_request_id=0,
            ),
            h.clock(),
        )
        ev2 = PROTOCOL.message(
            "contracts.kafka.BattleResultEvent",
            battle_id=overdue_bid,
            outcome=BATTLE_OUTCOME_SIDE_A_WIN,
            winner_team_index=0,
            finished_at_ms=h.clock(),
        )
        ev2.teams.add(team_index=0, player_ids=[3001, 3003])
        ev2.activity_context.kind = BATTLE_ACTIVITY_KIND_GUILD_TRIAL
        ev2.activity_context.guild_id = gid
        ev2.activity_context.activity_id = trial_row.activity_id
        ev2.activity_context.period_key = day_key(h.clock())
        ev2.activity_context.guild_period_key = guild_period_key(trial_row, h.clock())
        ev2.activity_context.initiator_player_id = 3001
        h.match_server.completions[overdue_bid] = (
            OUTCOME_DECISION_COMPLETE,
            ev2.SerializeToString(deterministic=True),
        )
        h.clock.advance(400_000)
        assert await h.trials.sweep_overdue_battles_once(overdue_ms=300_000) == 1
        overdue_after = await h.store.get_trial_battle(overdue_bid)
        assert overdue_after is not None and overdue_after.state == TRIAL_BATTLE_STATE_SETTLED
        assert (await h.store.get_member_contribution(gid, 3003))[0] == trial_row.personal_contribution


@_async_test
async def test_guild_trial_cancel_activity_battle_and_reply_signature_verification():
    async with EconomyTrialHarness(asset_op_enabled=True, trials_enabled=True) as h:
        gid = await h.create_guild_with_members("取消验签堂", 4001, [4002])
        h.clock.advance(48 * MS_PER_HOUR)
        trial_row = next(r for r in h.store.catalog.activities if r.activity_type == ACTIVITY_TYPE_TRIAL)
        # 实表默认关闭日常帮会历练（反上班化）；本用例显式启用内存行以继续覆盖历练状态机与对账。
        trial_row = replace(trial_row, enabled=True)
        h.store.catalog.activities = tuple(
            trial_row if r.activity_id == trial_row.activity_id else r for r in h.store.catalog.activities
        )

        # 1. 发起历练并模拟 StartActivityBattle 被拒 + CancelActivityBattle 回包签名被篡改（fail-closed）
        st = await h.call_guild(
            "StartGuildTrial",
            "guildpb.StartGuildTrialRequest",
            "guildpb.StartGuildTrialResponse",
            4001,
            activity_id=trial_row.activity_id,
            member_player_ids=[4001, 4002],
        )
        assert st.error_message.id == ERR_OK
        lobby_id = int(st.activity.trial_lobby.lobby_id)

        h.match_server.force_start_reject = ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE
        h.match_server.tamper_cancel_signature = True
        r_fail = await h.call_guild(
            "RespondGuildTrialInvite",
            "guildpb.RespondGuildTrialInviteRequest",
            "guildpb.RespondGuildTrialInviteResponse",
            4002,
            lobby_id=lobby_id,
            accept=True,
        )
        assert r_fail.error_message.id == ERR_GUILD_TRIAL_TEAM_INVALID
        # 客户端按 [原因代号, 当事人] 选文案
        assert list(r_fail.error_message.parameters) == ["in_battle", "4001"]
        # 签名篡改被拒 -> launch 仍保持 PREPARED（绝不无证释放）
        launch_stuck = await h.store.get_trial_launch(lobby_id)
        assert launch_stuck is not None and launch_stuck.state == TRIAL_LAUNCH_STATE_PREPARED
        assert lobby_id in h.match_server.occupancies

        # 2. 篡改 request_digest 同样被 fail-closed 拒绝
        h.match_server.tamper_cancel_signature = False
        h.match_server.tamper_cancel_digest = True
        h.clock.advance(15_000)
        await h.trials.recover_launches_once()
        launch_still_stuck = await h.store.get_trial_launch(lobby_id)
        assert launch_still_stuck is not None and launch_still_stuck.state == TRIAL_LAUNCH_STATE_PREPARED

        # 3. 恢复正常 "match" 签名与摘要 -> recover_launches_once 凭终态回执释放 launch、角色与占用
        h.match_server.tamper_cancel_digest = False
        h.clock.advance(60_000)
        assert await h.trials.recover_launches_once() == 1
        launch_done = await h.store.get_trial_launch(lobby_id)
        assert launch_done is not None and launch_done.state == TRIAL_LAUNCH_STATE_TERMINAL
        assert lobby_id not in h.match_server.occupancies
        lobby_done = await h.store.get_trial_lobby(lobby_id)
        assert lobby_done is not None and lobby_done.state == TRIAL_LOBBY_STATE_ENDED
        view_done = PROTOCOL.parse("guildpb.GuildTrialLobbyView", lobby_done.view_proto)
        assert (view_done.end_tip_id, list(view_done.end_parameters)) == (14035, ["in_battle", "4001"])

        # 名单里有人不在线：发起时就挡下，点出是谁
        h.online.online.discard(4002)
        offline = await h.call_guild(
            "StartGuildTrial",
            "guildpb.StartGuildTrialRequest",
            "guildpb.StartGuildTrialResponse",
            4001,
            activity_id=trial_row.activity_id,
            member_player_ids=[4001, 4002],
        )
        assert (offline.error_message.id, list(offline.error_message.parameters)) == (14035, ["offline", "4002"])
        h.online.online.add(4002)

        # 4. 邀请拒绝路径：释放占用并立即关闭大厅
        h.match_server.force_start_reject = ACTIVITY_BATTLE_REJECT_NONE
        h.clock.advance(30_000)
        st2 = await h.call_guild(
            "StartGuildTrial",
            "guildpb.StartGuildTrialRequest",
            "guildpb.StartGuildTrialResponse",
            4001,
            activity_id=trial_row.activity_id,
            member_player_ids=[4001, 4002],
        )
        assert st2.error_message.id == ERR_OK
        lobby_id_2 = int(st2.activity.trial_lobby.lobby_id)
        assert lobby_id_2 in h.match_server.occupancies
        r_decl = await h.call_guild(
            "RespondGuildTrialInvite",
            "guildpb.RespondGuildTrialInviteRequest",
            "guildpb.RespondGuildTrialInviteResponse",
            4002,
            lobby_id=lobby_id_2,
            accept=False,
        )
        assert r_decl.error_message.id == ERR_OK
        assert lobby_id_2 not in h.match_server.occupancies
        lob2 = await h.store.get_trial_lobby(lobby_id_2)
        assert lob2 is not None and lob2.state == TRIAL_LOBBY_STATE_ENDED


@_async_test
async def test_role_fence_prepare_freeze_blocks_all_four_pending_blockers():
    async with EconomyTrialHarness(asset_op_enabled=True, trials_enabled=True) as h:
        pid = 5001
        tok = removal_token(1)

        async def _prepare(ver: int):
            state = PROTOCOL.message(
                "rolefence.RoleFenceState",
                player_id=pid,
                account=f"acc_{pid}",
                owner_revision=1,
                freeze_token=tok,
                freeze_final=False,
                version=ver,
                home_zone=1,
            )
            return await h.call_role_fence(
                "PrepareRoleFreeze",
                "rolefence.PrepareRoleFreezeRequest",
                "rolefence.PrepareRoleFreezeResponse",
                state=state,
                dry_run=False,
            )

        # 1. 非终态 guild_asset_op（PENDING 与 APPLIED_PARTIAL 均阻断）
        op_row = AssetOpRow(
            op_id=70001,
            player_id=pid,
            stream=ASSET_STREAM_GUILD_DEBIT,
            seq=1,
            guild_id=100,
            kind=OP_KIND_DONATE,
            status=OP_STATUS_PENDING,
            durable=0,
            attempts=0,
            next_attempt_ms=0,
            deadline_ms=0,
            payload=b"",
            ref_id=1,
            ref_count=1,
            period_key=20261123,
            contribution_delta=10,
            funds_delta=10,
            reason_tip_id=0,
            created_ms=h.clock(),
            updated_ms=h.clock(),
            lease_until_ms=0,
            lease_token=0,
            tx_type=24,
            last_outcome=0,
            last_reason=0,
            stream_epoch=1,
        )
        h.store.seed_asset_op_for_test(op_row)
        r1 = await _prepare(1)
        assert r1.clean is False and r1.blocker == ROLE_BLOCKER_ASSET_OP

        h.store.seed_asset_op_for_test(replace(op_row, status=OP_STATUS_APPLIED_PARTIAL))
        r1b = await _prepare(2)
        assert r1b.clean is False and r1b.blocker == ROLE_BLOCKER_ASSET_OP
        h.store.seed_asset_op_for_test(replace(op_row, status=OP_STATUS_APPLIED))

        # 2. guild_trial_reward_owed 阻断
        h.store.state.trial_reward_owed[(pid, 888)] = TrialOwedRewardRecord(
            player_id=pid,
            battle_id=888,
            guild_id=100,
            activity_id=3,
            period_key=20261123,
            payload=b"\x01",
            attempts=0,
            created_ms=h.clock(),
        )
        r2 = await _prepare(3)
        assert r2.clean is False and r2.blocker == ROLE_BLOCKER_TRIAL_REWARD_OWED
        del h.store.state.trial_reward_owed[(pid, 888)]

        # 3. 活跃 guild_trial_launch_role 阻断
        h.store.state.trial_launches[999] = TrialLaunchRecord(
            request_id=999,
            battle_id=0,
            state=TRIAL_LAUNCH_STATE_PREPARED,
            original_proto=b"",
            request_digest=b"",
            created_ms=h.clock(),
            updated_ms=h.clock(),
            cancel_receipt=b"",
            next_check_ms=h.clock(),
            check_attempts=0,
            realtime_end_tip=b"",
        )
        h.store.state.trial_launch_roles[(pid, 999)] = TrialLaunchRoleRecord(
            player_id=pid,
            request_id=999,
            account=f"acc_{pid}",
            owner_revision=1,
            state=TRIAL_LAUNCH_ROLE_ACTIVE,
        )
        r3 = await _prepare(4)
        assert r3.clean is False and r3.blocker == ROLE_BLOCKER_TRIAL_LAUNCH_ROLE
        h.store.state.trial_launches[999] = replace(
            h.store.state.trial_launches[999], state=TRIAL_LAUNCH_STATE_TERMINAL
        )
        h.store.state.trial_launch_roles[(pid, 999)] = replace(
            h.store.state.trial_launch_roles[(pid, 999)], state=TRIAL_LAUNCH_ROLE_RELEASED
        )

        # 4. 活跃 guild_trial_lobby_slot 阻断
        h.store.state.trial_lobbies[777] = TrialLobbyRecord(
            lobby_id=777,
            guild_id=100,
            activity_id=3,
            initiator_player_id=pid,
            state=TRIAL_LOBBY_STATE_PENDING,
            view_proto=b"",
            original_proto=b"",
            consent_proto=b"",
            expires_ms=h.clock() + 30_000,
            launch_deadline_ms=0,
            battle_id=0,
            created_ms=h.clock(),
            updated_ms=h.clock(),
        )
        h.store.state.trial_lobby_slots[pid] = TrialLobbySlotRecord(
            player_id=pid, lobby_id=777, cooldown_until_ms=0
        )
        r4 = await _prepare(5)
        assert r4.clean is False and r4.blocker == ROLE_BLOCKER_TRIAL_LOBBY_SLOT

        # 5. 全部终结/清理后放行 clean=True
        h.store.state.trial_lobbies[777] = replace(h.store.state.trial_lobbies[777], state=TRIAL_LOBBY_STATE_ENDED)
        r5 = await _prepare(6)
        assert r5.clean is True and r5.blocker == ""


def test_guild_config_requires_match_secret_when_trials_enabled():
    cfg = GuildConfig(
        advertise_host="127.0.0.1",
        data_service="127.0.0.1:19001",
        mysql_host="127.0.0.1",
        mysql_user="root",
        mysql_database="mmorpg_guild",
        coordinator_secret=SECRET_COORDINATOR,
        role_fence_secret=SECRET_COORDINATOR,
        asset_op_enabled=False,
        trials_enabled=True,
        match_service="127.0.0.1:19999",
        match_internal_secret=b"short",
    )
    try:
        cfg.validate()
        raise AssertionError("expected ValueError for short match_internal_secret")
    except ValueError as exc:
        assert MATCH_INTERNAL_SECRET_ENV in str(exc)


@_async_test
async def test_guild_trial_loss_settlement_and_daily_funded_win_cap():
    from xuanming.guild import REQUIRED_TABLES
    from xuanming.guild.model import TRIAL_SETTLE_RESULT_LOSS

    for tbl in (
        "guild_trial_lobby",
        "guild_trial_lobby_slot",
        "guild_trial_launch",
        "guild_trial_launch_role",
    ):
        assert tbl in REQUIRED_TABLES

    async with EconomyTrialHarness(asset_op_enabled=True, trials_enabled=True) as h:
        gid = await h.create_guild_with_members("封顶历练宗", 6001, [6002])
        h.clock.advance(48 * MS_PER_HOUR)
        trial_row = next(r for r in h.store.catalog.activities if r.activity_type == ACTIVITY_TYPE_TRIAL)
        # 实表默认关闭日常帮会历练（反上班化）；本用例显式启用内存行以继续覆盖历练状态机与对账。
        trial_row = replace(trial_row, enabled=True)
        h.store.catalog.activities = tuple(
            trial_row if r.activity_id == trial_row.activity_id else r for r in h.store.catalog.activities
        )
        assert trial_row.guild_threshold >= 1

        # 1. LOSS 结算：不发放资金与帮贡，但标记 SETTLED/LOSS
        loss_bid = 91001
        ev_loss = PROTOCOL.message(
            "contracts.kafka.BattleResultEvent",
            battle_id=loss_bid,
            outcome=2,  # BATTLE_OUTCOME_SIDE_B_WIN
            winner_team_index=1,
            finished_at_ms=h.clock(),
        )
        ev_loss.teams.add(team_index=0, player_ids=[6001, 6002])
        ev_loss.activity_context.kind = BATTLE_ACTIVITY_KIND_GUILD_TRIAL
        ev_loss.activity_context.guild_id = gid
        ev_loss.activity_context.activity_id = trial_row.activity_id
        ev_loss.activity_context.period_key = day_key(h.clock())
        ev_loss.activity_context.guild_period_key = guild_period_key(trial_row, h.clock())
        ev_loss.activity_context.initiator_player_id = 6001

        res_loss = await h.service.handle_battle_result_event(ev_loss)
        assert res_loss is not None
        assert res_loss.status == "settled"
        assert res_loss.result == TRIAL_SETTLE_RESULT_LOSS
        assert res_loss.funds_granted is False
        assert (await h.store.get_guild(gid)).funds == 0

        # 2. 连续获胜超过 guild_threshold 次：超出每日资助上限后不再增加帮会资金
        # 为测试多场获胜，准备多个帮会成员轮流领奖（避免单人 daily_limit 拦截）
        extra_members = list(range(6003, 6003 + trial_row.guild_threshold + 2))
        for pid in extra_members:
            h.add_player(pid)
            h.store.state.members_by_player[pid] = (
                gid,
                replace(h.store.state.members_by_player[6002][1], player_id=pid),
            )

        granted_count = 0
        for idx in range(trial_row.guild_threshold + 1):
            bid = 92000 + idx
            winner_pid = extra_members[idx]
            ev_win = PROTOCOL.message(
                "contracts.kafka.BattleResultEvent",
                battle_id=bid,
                outcome=BATTLE_OUTCOME_SIDE_A_WIN,
                winner_team_index=0,
                finished_at_ms=h.clock(),
            )
            ev_win.teams.add(team_index=0, player_ids=[winner_pid])
            ev_win.activity_context.kind = BATTLE_ACTIVITY_KIND_GUILD_TRIAL
            ev_win.activity_context.guild_id = gid
            ev_win.activity_context.activity_id = trial_row.activity_id
            ev_win.activity_context.period_key = day_key(h.clock())
            ev_win.activity_context.guild_period_key = guild_period_key(trial_row, h.clock())
            ev_win.activity_context.initiator_player_id = winner_pid
            res_win = await h.service.handle_battle_result_event(ev_win)
            assert res_win is not None and res_win.status == "settled"
            if res_win.funds_granted:
                granted_count += 1

        assert granted_count == trial_row.guild_threshold
        assert (await h.store.get_guild(gid)).funds == trial_row.guild_funds * trial_row.guild_threshold


def _enable_trial(h: EconomyTrialHarness):
    row = next(r for r in h.store.catalog.activities if r.activity_type == ACTIVITY_TYPE_TRIAL)
    row = replace(row, enabled=True)
    h.store.catalog.activities = tuple(row if r.activity_id == row.activity_id else r for r in h.store.catalog.activities)
    return row


@_async_test
async def test_trial_stuck_before_launch_is_closed_and_ended_trials_are_purged_as_a_group():
    async with EconomyTrialHarness(asset_op_enabled=False) as h:
        gid = await h.create_guild_with_members("玄冥收尾堂", 5101, [5102])
        h.clock.advance(48 * MS_PER_HOUR)
        row = _enable_trial(h)

        async def start() -> int:
            resp = await h.call_guild(
                "StartGuildTrial",
                "guildpb.StartGuildTrialRequest",
                "guildpb.StartGuildTrialResponse",
                5101,
                activity_id=row.activity_id,
                member_player_ids=[5101, 5102],
            )
            assert resp.error_message.id == ERR_OK
            return int(resp.activity.trial_lobby.lobby_id)

        # 全员同意之后进程断了，没写下开局原件：过了开局截止由后台收掉并放人，成员不会一直显示「正忙」。
        stuck = await start()
        mate = RoleOriginal(player_id=5102, account="acc_5102", owner_revision=1)
        status, _, _ = await h.store.respond_trial_lobby(
            mate, lobby_id=stuck, accept=True, launch_window_ms=5_000, now_ms=h.clock()
        )
        assert status == "launch" and await h.trials.expire_due_lobbies_once() == 0
        h.clock.advance(5_000)
        assert await h.trials.expire_due_lobbies_once() == 1
        lobby = await h.store.get_trial_lobby(stuck)
        view = PROTOCOL.parse("guildpb.GuildTrialLobbyView", lobby.view_proto)
        assert (lobby.state, view.end_tip_id) == (TRIAL_LOBBY_STATE_ENDED, 14041)
        assert stuck not in h.match_server.occupancies

        # 写下了开局原件的大厅只能沿原件的终局关，过了开局截止也不动它。
        h.clock.advance(MS_PER_HOUR)
        played = await start()
        accepted = await h.call_guild(
            "RespondGuildTrialInvite",
            "guildpb.RespondGuildTrialInviteRequest",
            "guildpb.RespondGuildTrialInviteResponse",
            5102,
            lobby_id=played,
            accept=True,
        )
        battle_id = int(accepted.activity.trial_lobby.battle_id)
        h.clock.advance(MS_PER_HOUR)
        assert battle_id and await h.trials.expire_due_lobbies_once() == 0

        # match 的保留期已清掉结果正文：这一局再也结算不了，标毒、关大厅、放人。
        h.match_server.completions[battle_id] = (OUTCOME_DECISION_COMPLETE, b"")
        assert await h.trials.sweep_overdue_battles_once() == 1
        assert (await h.store.get_trial_battle(battle_id)).settle_result == TRIAL_SETTLE_RESULT_POISON
        assert (await h.store.get_trial_lobby(played)).state == TRIAL_LOBBY_STATE_ENDED
        assert not h.match_server.occupancies

        # 保留期满之后整组清掉，占位不再指着已经不在的大厅，不挡删角。
        h.clock.advance(SETTLED_ROW_RETENTION_MS - 3 * MS_PER_HOUR)
        assert await h.trials.purge_ended_trials_once() == 0
        h.clock.advance(3 * MS_PER_HOUR)
        assert await h.trials.purge_ended_trials_once() == 2
        for lobby_id in (stuck, played):
            assert await h.store.get_trial_lobby(lobby_id) is None and await h.store.get_trial_launch(lobby_id) is None
        assert await h.store.get_trial_battle(battle_id) is None
        for pid in (5101, 5102):
            assert await h.store._run_tx(lambda tx, p=pid: tx.lock_trial_launch_role(p, played)) is None
            assert (await h.store._run_tx(lambda tx, p=pid: tx.get_trial_lobby_slot(p))).lobby_id == 0

        # 去重行已经清掉，迟到的旧结果在入口就丢，不会再入一次账。
        replayed = PROTOCOL.message(
            "contracts.kafka.BattleResultEvent",
            battle_id=battle_id,
            outcome=BATTLE_OUTCOME_SIDE_A_WIN,
            finished_at_ms=h.clock() - SETTLED_ROW_RETENTION_MS,
        )
        replayed.teams.add(team_index=0, player_ids=[5101, 5102])
        replayed.activity_context.kind = BATTLE_ACTIVITY_KIND_GUILD_TRIAL
        replayed.activity_context.guild_id = gid
        assert await h.service.handle_battle_result_event(replayed) is None
        assert await h.store.get_trial_battle(battle_id) is None


@_async_test
async def test_opening_a_new_activity_period_drops_only_stale_older_periods():
    now = 1_750_000_000_000
    store = MemoryGuildStore(PROTOCOL, clock_ms=lambda: now)

    async def write(guild_id: int, activity_id: int, period: int, at_ms: int) -> None:
        await store._run_tx(
            lambda tx: tx.upsert_and_lock_activity_progress(
                guild_id, activity_id, period, increment=True, now_ms=at_ms
            )
        )

    old, recent = now - 9 * MS_PER_DAY, now - 7 * MS_PER_DAY
    await write(1, 11, 20250601, old)
    await write(1, 11, 20250602, recent)  # 迟到的结算还可能写它
    await write(1, 11, 20250901, old)  # 期键更大：有档期的活动整个档期都用开始那天的键
    await write(1, 12, 20250601, old)  # 别的活动
    await write(2, 11, 20250601, old)  # 别的帮
    await write(1, 11, 20250610, now)
    periods = (20250601, 20250602, 20250610, 20250901)
    kept = await store.get_activity_progress(1, [(activity, period) for activity in (11, 12) for period in periods])
    assert set(kept) == {(11, 20250602), (11, 20250610), (11, 20250901), (12, 20250601)}
    assert set(await store.get_activity_progress(2, [(11, 20250601)])) == {(11, 20250601)}


@_async_test
async def test_removed_role_purge_runs_in_batches_and_keeps_committed_ones():
    async with EconomyTrialHarness(trials_enabled=False) as h:
        gid = await h.create_guild_with_members("玄冥注销堂", 5201, [5202, 5203])
        for pid in (5202, 5203):
            for key in range(1, 451):
                await h.store._run_tx(lambda tx, p=pid, k=key: tx.insert_client_request(p, k, k, h.clock()))
        owed = EmblemRefundOwed(5202, 77, gid, 1, _diamond_bundle(180), h.clock())
        await h.store._run_tx(lambda tx: tx.war_insert(EMBLEM_REFUND_OWED, owed))
        tombstone = PROTOCOL.message("rolefence.RoleFenceState", player_id=5202, owner_revision=1, version=9, home_zone=1)

        async def purge() -> bool:
            resp = await h.call_role_fence(
                "PurgeRemovedRole",
                "rolefence.PurgeRemovedRoleRequest",
                "rolefence.PurgeRemovedRoleResponse",
                state=tombstone,
            )
            return resp.retry

        async def left(player_id: int) -> int:
            async def count(tx) -> int:
                found = [await tx.get_client_request_op_id(player_id, key) for key in range(1, 451)]
                return sum(op_id is not None for op_id in found)

            return await h.store._run_tx(count, read_only=True)

        # 清到一半库断了：回 retry；离帮那一批已经提交并告诉了留下的人，清掉的行也不回来。
        original, calls = h.store.purge_removed_role, 0

        async def flaky(state):
            nonlocal calls
            calls += 1
            if calls == 3:
                raise StoreUnavailableError("database gone")
            return await original(state)

        h.store.purge_removed_role = flaky
        h.notifier.events.clear()
        assert await purge() is True
        assert (await h.store.get_guild(gid)).member(5202) is None
        assert h.notifier.events == [(2, gid, 5202, 5202, (5201, 5203))]
        assert await left(5202) == 250

        # 下一轮接着清完，不再重复提示；别人的行一条不少。
        assert await purge() is False
        assert len(h.notifier.events) == 1
        assert (await left(5202), await left(5203)) == (0, 450)
        assert await h.store.list_emblem_refund_owed() == []


@_async_test
async def test_owed_trial_rewards_of_a_full_player_do_not_starve_the_rest():
    async with EconomyTrialHarness() as h:
        for created_ms, player_id in ((1, 5301), (2, 5301), (3, 5302)):
            rec = TrialOwedRewardRecord(
                player_id=player_id,
                battle_id=created_ms,
                guild_id=1,
                activity_id=11,
                period_key=20250610,
                payload=b"x",
                attempts=0,
                created_ms=created_ms,
            )
            await h.store._run_tx(lambda tx, r=rec: tx.insert_trial_reward_owed(r))
        tried: list[tuple[int, int]] = []

        async def convert(owed, op_id, now_ms):
            tried.append((owed.player_id, owed.battle_id))
            return ("still_full", None) if owed.player_id == 5301 else ("gone", None)

        h.store.convert_owed_reward = convert
        for _ in range(4):
            await h.trials.convert_owed_rewards_once(limit=1)
        # 一轮只看一行：队头的人收不了，下一轮接着往后看，读到表尾才回到表头。
        assert tried == [(5301, 1), (5301, 2), (5302, 3)]
        tried.clear()
        await h.trials.convert_owed_rewards_once()
        assert tried == [(5301, 1), (5302, 3)]


async def _donate(h: EconomyTrialHarness, player_id: int, key: int):
    return await h.call_guild(
        "DonateToGuild",
        "guildpb.DonateToGuildRequest",
        "guildpb.DonateToGuildResponse",
        player_id,
        donate_id=1,
        client_request_id=key,
    )


@_async_test
async def test_a_late_duplicate_gets_the_first_result_instead_of_a_rejection():
    async with EconomyTrialHarness(trials_enabled=False) as h:
        await h.create_guild_with_members("玄冥重发堂", 1201, [1202])
        donate = h.store.catalog.donates[1]
        h.scene_server.set_currency(1202, donate.currency_type, donate.cost_amount * 5)

        # 同一个键并发两发：预留事务在锁内认出第二发，两边拿到同一笔，只扣一次。
        first, twin = await asyncio.gather(_donate(h, 1202, 1), _donate(h, 1202, 1))
        assert first.donation.op_id == twin.donation.op_id != 0
        assert h.scene_server.currencies[(1202, donate.currency_type)] == donate.cost_amount * 4

        # 重发的第一次查询赶在首次提交之前（查不到），或者干脆查询失败。
        lookup, answers = h.store.get_client_request, []

        async def scripted(player_id: int, key: int):
            answer = answers.pop(0) if answers else None
            if isinstance(answer, Exception):
                raise answer
            return answer or await lookup(player_id, key)

        h.store.get_client_request = scripted
        missed = (False, 0, None)
        for first_look in (missed, ConnectionError("db down")):
            answers[:] = [first_look]
            again = await _donate(h, 1202, 1)
            assert (again.error_message.id, again.donation.op_id) == (ERR_OK, first.donation.op_id)

        await h.call_guild("LeaveGuild", "guildpb.LeaveGuildRequest", "guildpb.LeaveGuildResponse", 1202)
        # 首次成了、人已经退帮：预判会说「不在帮里」，但这一单确实扣了，要回它的结果。
        answers[:] = [missed]
        again = await _donate(h, 1202, 1)
        assert (again.error_message.id, again.donation.op_id) == (ERR_OK, first.donation.op_id)
        # 从没成过的键，拒绝就是拒绝。
        assert (await _donate(h, 1202, 2)).error_message.id == ERR_GUILD_NOT_IN_GUILD
        # 说不清首次成没成：回故障，客户端留着这个键再来问。
        answers[:] = [missed, ConnectionError("db down")]
        with pytest.raises(grpc.aio.AioRpcError) as unknown:
            await _donate(h, 1202, 1)
        assert unknown.value.code() is grpc.StatusCode.UNAVAILABLE


@_async_test
async def test_landing_digest_marks_every_page_that_changed():
    async with EconomyTrialHarness(trials_enabled=False) as h:

        async def call(method: str, player_id: int, **fields):
            h.digest.take()
            resp = await h.call_guild(
                method, f"guildpb.{method}Request", f"guildpb.{method}Response", player_id, **fields
            )
            assert resp.error_message.id == ERR_OK, method
            return h.digest.take()

        h.add_player(1301)
        h.add_player(1302)
        assert await call("CreateGuild", 1301, name="玄冥摘要堂") == {1301: {GUILD, APPLICATION}}
        gid = await h.store.get_player_guild_id(1301)

        # 申请人的列表变了；看得到待审数的人也变了。撤回、拒绝同样。
        pending = {1302: {APPLICATION}, 1301: {GUILD}}
        assert await call("ApplyJoinGuild", 1302, guild_id=gid) == pending
        assert await call("CancelGuildApplication", 1302, guild_id=gid) == pending
        await call("ApplyJoinGuild", 1302, guild_id=gid)
        assert await call("ReviewGuildApplication", 1301, applicant_player_id=1302, approve=False) == pending
        await call("ApplyJoinGuild", 1302, guild_id=gid)
        joined = await call("ReviewGuildApplication", 1301, applicant_player_id=1302, approve=True)
        assert joined == {1302: {APPLICATION, GUILD}, 1301: {GUILD}}

        everyone = {1301: {GUILD}, 1302: {GUILD}}
        assert await call("SetAnnouncement", 1301, guild_id=gid, announcement="今晚自便") == everyone
        assert await call("SetGuildMemberRole", 1301, target_player_id=1302, role=ROLE_OFFICER) == everyone
        assert await call("SetGuildMemberRole", 1301, target_player_id=1302, role=ROLE_OFFICER) == {}  # 没有变化
        assert await call("TransferGuildLeader", 1301, target_player_id=1302) == everyone
        assert await call("TransferGuildLeader", 1302, target_player_id=1301) == everyone

        # 捐献当场到账：本人的捐献页，加上资金与帮贡所在的帮会页。没送到场景的先记捐献页。
        donate = h.store.catalog.donates[1]
        h.scene_server.set_currency(1302, donate.currency_type, donate.cost_amount * 3)
        for key in (1, 2):
            assert await call("DonateToGuild", 1302, donate_id=1, client_request_id=key) == {1302: {ECONOMY, GUILD}}
        h.scene_server.online.discard(1302)
        assert await call("DonateToGuild", 1302, donate_id=1, client_request_id=3) == {1302: {ECONOMY}}
        h.scene_server.online.add(1302)
        h.clock.advance(11_000)
        assert await h.asset_loop.tick() == 1
        assert h.digest.take() == {1302: {ECONOMY, GUILD}}  # 后台补到账

        order = await call("BuyGuildShopGoods", 1302, goods_id=101, count=1, client_request_id=4)
        assert order == {1302: {ECONOMY, ACTIVITY, GUILD}}
        upgraded = await call("UpgradeGuild", 1301, expected_level=1)  # 档位、商品、活动的解锁都看等级
        assert upgraded == dict.fromkeys((1301, 1302), {GUILD, ECONOMY, ACTIVITY})

        h.clock.advance(h.store.catalog.rule.rename_cooldown_ms)
        assert await call("RenameGuild", 1301, guild_id=gid, name="玄冥新摘要") == everyone
        assert await call("KickGuildMember", 1301, target_player_id=1302) == everyone
        assert await call("DisbandGuild", 1301) == {1301: {GUILD}}


@_async_test
async def test_retention_cleanup_drops_finished_history_in_batches():
    now = 1_750_000_000_000
    store = MemoryGuildStore(PROTOCOL, clock_ms=lambda: now)
    ranks = MemoryGuildRankStore()
    # 次数的保留期填得比 8 天短也按 8 天：上一周期还会被在途请求和迟到的结算写到。
    job = GuildCleanup(store, ranks, terminal_retention_days=30, counter_retention_days=7, clock_ms=lambda: now)
    player_id, expired, fresh = 1401, now - 31 * MS_PER_DAY, now - 29 * MS_PER_DAY
    finished = (OP_STATUS_APPLIED, OP_STATUS_REJECTED, OP_STATUS_ABORTED, OP_STATUS_ABANDONED)

    def op(op_id: int, status: int, ended_ms: int) -> AssetOpRow:
        zeros = dict.fromkeys(
            ("durable", "attempts", "deadline_ms", "ref_id", "ref_count", "period_key", "contribution_delta",
             "funds_delta", "reason_tip_id", "lease_until_ms", "lease_token", "last_outcome", "last_reason",
             "stream_epoch"), 0,
        )  # fmt: skip
        return AssetOpRow(
            **zeros, op_id=op_id, player_id=player_id, stream=ASSET_STREAM_GUILD_DEBIT, seq=op_id, guild_id=1,
            kind=OP_KIND_DONATE, status=status, next_attempt_ms=ended_ms, payload=b"", created_ms=expired,
            updated_ms=ended_ms, tx_type=24,
        )  # fmt: skip

    old_periods = (day_key(now - 8 * MS_PER_DAY), week_key(now - 8 * MS_PER_DAY))
    kept_periods = (1, day_key(now - 7 * MS_PER_DAY), week_key(now))  # 1 是终身限购

    async def seed(tx) -> None:
        for op_id, status in enumerate((*finished, OP_STATUS_APPLIED_PARTIAL, OP_STATUS_PENDING), start=1):
            await tx.insert_asset_op(op(op_id, status, expired))
            await tx.insert_client_request(player_id, op_id, op_id, expired)
        await tx.insert_asset_op(op(7, OP_STATUS_APPLIED, fresh))
        await tx.insert_client_request(player_id, 7, 7, fresh)
        for period in (*old_periods, *kept_periods):
            await tx.upsert_counter_with_limit(player_id, COUNTER_KIND_DONATE, 1, period, 1, 9, now)

    async def left() -> tuple[list[int], list[int], set[int]]:
        ops = [op_id for op_id in range(1, 8) if await store.get_asset_op(op_id, player_id)]
        keys = [key for key in range(1, 8) if (await store.get_client_request(player_id, key))[0]]
        used = await store.get_counter_usage(player_id, COUNTER_KIND_DONATE, (*old_periods, *kept_periods))
        return ops, keys, {period for _, period in used}

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(cleanup_module, "BATCH_ROWS", 2)
        patch.setattr(cleanup_module, "BATCH_PAUSE_SEC", 0)
        await store._run_tx(seed)

        async def elsewhere() -> frozenset[int]:
            return frozenset(range(64)) - {player_id % 64}

        # 他那一片归别的副本时一行都不碰。
        other = GuildCleanup(
            store, ranks, terminal_retention_days=30, counter_retention_days=7, owned=elsewhere, clock_ms=lambda: now
        )
        assert (await other.run_once()).total() == 0
        # 水位记不进去：指令一条都不删，其余照清。
        ranks.watermark_error = ConnectionError("redis down")
        assert await job.run_once() == {"client_request": 6, "counter": 2}
        assert await left() == ([1, 2, 3, 4, 5, 6, 7], [7], set(kept_periods))
        # 记上了才删；部分到账的留给人工补偿，没结束的和没过期的不动。
        ranks.watermark_error = None
        assert await job.run_once() == {"asset_op": 4, "client_request": 0, "counter": 0}
        assert (await left())[0] == [5, 6, 7]
        assert ranks.cleanup_watermark_ms == now - 30 * MS_PER_DAY


@_async_test
async def test_an_offline_players_op_waits_and_is_abandoned_only_when_provably_unseen():
    async with EconomyTrialHarness(trials_enabled=False) as h:
        gid = await h.create_guild_with_members("玄冥久别堂", 1501, [])
        scene, loop = h.scene_server, h.asset_loop
        donate = h.store.catalog.donates[1]
        scene.set_currency(1501, donate.currency_type, donate.cost_amount * 3)
        for key in (1, 2, 3):
            await _donate(h, 1501, key)
        scene.online.discard(1501)

        async def order(key: int) -> int:
            resp = await h.call_guild(
                "BuyGuildShopGoods",
                "guildpb.BuyGuildShopGoodsRequest",
                "guildpb.BuyGuildShopGoodsResponse",
                1501,
                goods_id=101,
                count=1,
                client_request_id=key,
            )
            assert resp.order.status == ORDER_STATUS_PENDING
            return int(resp.order.op_id)

        async def row(op_id: int) -> AssetOpRow:
            return await h.store.get_asset_op(op_id, 1501)

        unseen, delivered = await order(4), await order(5)
        assert await h.store.get_member_contribution(gid, 1501) == (60, 0)

        # 存完盘正常下线、写权已释放：这只是「此刻不在线」，挂多久都等他回来。
        scene.player_released.add(1501)
        for _ in range(8):
            h.clock.advance(70_000)
            assert await loop.tick() == 2
        assert {(await row(op_id)).status for op_id in (unseen, delivered)} == {OP_STATUS_PENDING}
        assert await loop.abandon_stale_once() == 0

        # 其中一笔场景其实发过、已落盘，只是回包没到：不许放弃，照账本的结局终结。
        saved = scene.sql_ledgers[1501]
        assert ledger_record(
            saved, build_asset_op_request(PROTOCOL, h.store.op_to_pending(await row(delivered))), Outcome.APPLIED, 0
        )
        h.clock.advance(ABANDON_AFTER_MS)
        parked = await row(unseen)

        async def refuses() -> None:
            """只还租约：投递次数、下次投递与最后发送的时刻都不动。"""
            assert await loop.abandon_stale_once() == 0
            assert replace(await row(unseen), updated_ms=parked.updated_ms) == parked

        scene.player_released.discard(1501)  # 有场景持有他，内存里可能还有没落库的账
        await refuses()
        scene.player_released.add(1501)

        def ledger(**stream):
            comp = PROTOCOL.message("PlayerAssetOpLedgerComp")
            comp.streams.add(stream=ASSET_STREAM_GUILD_CREDIT, **stream)
            return comp

        blank = [0] * LEDGER_WORDS
        no_proof = (
            None,  # 没有写权行
            ledger(stream_epoch=parked.stream_epoch + 1, seen_bits=blank, applied_bits=blank),  # 纪元比它新
            ledger(stream_epoch=parked.stream_epoch, seen_bits=blank, applied_bits=blank, watermark=9, max_seq=9),  # 滑出窗口
            ledger(stream_epoch=parked.stream_epoch),  # 位图残缺
        )
        for broken in no_proof:
            scene.sql_ledgers[1501] = broken
            await refuses()
        scene.sql_ledgers[1501] = saved

        # 刚刚可能发出过请求（没等到回包）：隔满一小时才算没有在途的。
        now = h.clock()
        op = await h.store.claim_asset_op(unseen, 1501, now, now + 10_000, now + 10_000, 77)
        await h.store.reschedule_asset_op(op, now + 1_000, int(Outcome.RETRY), 0, False, False, now)
        parked = await row(unseen)
        await refuses()
        # 发完就崩溃、租约没还的，按租约到期那一刻算最后发送。
        assert await h.store.claim_asset_op(unseen, 1501, now, now + 10_000, now + 10_000, 78)
        h.clock.advance(ABANDON_SEND_GAP_MS)
        parked = replace(await row(unseen), lease_until_ms=0, lease_token=0, last_send_ms=now + 10_000)
        await refuses()

        h.clock.advance(10_000)
        assert await loop.abandon_stale_once() == 1
        gone = await row(unseen)
        assert (gone.status, gone.next_attempt_ms) == (OP_STATUS_ABANDONED, h.clock())  # 保留期从这一刻算
        assert await h.store.get_member_contribution(gid, 1501) == (60, 30)  # 帮贡退回，与被拒同样
        assert (await row(delivered)).status == OP_STATUS_PENDING
        assert await loop.tick() == 1
        assert (await row(delivered)).status == OP_STATUS_APPLIED


@_async_test
async def test_an_offline_members_op_is_parked_and_sent_when_he_lands():
    async with EconomyTrialHarness(trials_enabled=False) as h:
        await h.create_guild_with_members("玄冥归来堂", 1511, [])
        donate = h.store.catalog.donates[1]
        h.scene_server.set_currency(1511, donate.currency_type, donate.cost_amount)
        h.scene_server.online.discard(1511)
        await _donate(h, 1511, 1)
        op_id, = await h.store.list_pending_asset_ops(1511, 9)

        async def row() -> AssetOpRow:
            return await h.store.get_asset_op(op_id, 1511)

        async def land() -> None:
            h.scene_server.online.add(1511)

        await check_parked_until_landing(
            lambda **options: GuildAssetOpLoop(
                PROTOCOL, h.store, h.asset_loop._caller, h.asset_loop._ledger_reader, clock_ms=h.clock, **options
            ),
            row, 1511, h.clock, h.clock.advance, land, "guild",
        )
        assert (await row()).status == OP_STATUS_ABORTED  # 捐献有时限，这么久才上线就改投取消，不再扣他的钱
