"""单机本地模式进程内全微服务聚合枢纽（LocalServiceHub）。

在 ``xuanming run local``（以及 Windows ``启动玄冥服务器.bat``）单进程模式下，
复用与集群模式完全一致的 10 个正式微服务实现（Friend / Chat / Mail / Guild /
Team / Match / Rank / Payment / Trade / ContentGuard）及其 ``Memory*Store``，
通过进程内真 Ed25519 签名上下文直接分发客户端 RPC，实现零外部中间件依赖下的
全系统平替运行。
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import logging
import secrets
import time
from collections.abc import Callable, Sequence
from itertools import count
from types import SimpleNamespace

import grpc
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from google.protobuf.message import DecodeError, Message

from ..chat.model import (
    PlayerProfile,
    REVIEW_MASKED,
    REVIEW_PASS,
    REVIEW_REJECT,
    ReviewResult,
)
from ..chat.service import ChatService
from ..chat.store import MemoryChatStore
from ..content_guard.engine import Engine as ContentGuardEngine, Verdict as GuardVerdict
from ..content_guard.service import ContentGuardService
from ..data.config_tables import ConfigTables
from ..data.player_rows import PlayerRowKind
from ..friend.model import OnlineStatus, PlayerBrief, ScanPageResult
from ..friend.service import FriendService
from ..friend.store import MemoryFriendStore
from ..grpc_runtime import GrpcUnavailable, session_metadata, sign_service_call
from ..guild.asset_loop import GuildAssetOpCaller, GuildAssetOpLoop, LedgerSnapshot, SceneTarget
from ..guild.rank_store import MemoryGuildRankStore
from ..guild.service import GuildService
from ..guild.store import MemoryGuildStore
from ..guild.trials import GuildTrialCoordinator, MatchInternalClient
from ..guild.war import GuildWarManager
from ..guild.war_lookups import GrpcFriendRelations
from ..guild.war_world import WAR_SCENE_CONFIG_IDS, PlayerScene
from ..login.caller_auth import CallerVerifier
from ..mail.service import MailService
from ..mail.store import MemoryMailStore
from ..match.config import MatchConfig
from ..match.gather import BattleNodeEntry, BattleNodeHealth, GatherPipeline, Matchmaker, PlayerPresence
from ..match.jianghu_remote import connect_jianghu
from ..match.match_service import MatchGrpcService, MatchServer
from ..match.ranked import RankedManager
from ..match.model import SETTLEMENT_DISPATCH_APPLIED, SETTLEMENT_DISPATCH_PENDING
from ..match.outbox import OutcomeOutboxWorker
from ..match.rating import RankOutboxPublisher
from ..match.spectate import SpectateManager
from ..match.spectate_chat import adapt_content_guard_engine
from ..match.store import MemoryMatchStore
from ..match.table_checks import check_match_tables
from ..match.team_service import TeamGrpcService
from ..match.tournament import DRIVER_INTERVAL_SEC, TournamentManager, gm_client_rpcs_allowed
from ..payment.service import (
    MallNotFoundError,
    PaymentCore,
    PaymentGrpcService,
    PaymentOptions,
)
from ..payment.store import MemoryPaymentStore
from ..protocol import Protocol
from ..rank.reward_worker import GrpcMailAdminClient
from ..rank.service import RankService
from ..rank.store import MemoryRankStore
from ..trade.service import TradeService
from ..trade.store import MemoryTradeStore
from .scene_mail_outbox import MailSender

logger = logging.getLogger(__name__)

_LOGIN_SERVICE = "loginpb.ClientPlayerLogin"
_TIP_UNAVAILABLE = 1003
_TIP_INVALID_PARAMETER = 1005
_COMMIT_OUTCOME_PATH = "/match.MatchInternal/CommitBattleOutcome"
_LOCAL_BATTLE_ENDPOINT = "local://battle"
_LOCAL_SCENE_ENDPOINT = "local://scene"


class _LocalGrpcAbort(Exception):
    """进程内 gRPC 上下文 ``context.abort`` 抛出的受控中断。"""

    def __init__(self, code: grpc.StatusCode, details: str = "") -> None:
        super().__init__(f"{code}: {details}")
        self.code = code
        self.details = details


class _LocalGrpcContext:
    """最小完整 ``grpc.aio.ServicerContext`` 进程内适配实现。"""

    def __init__(self, metadata: tuple[tuple[str, str | bytes], ...] = (), *, timeout_sec: float = 10.0) -> None:
        self._metadata = tuple(metadata)
        self._deadline = time.monotonic() + timeout_sec
        self.initial_metadata: list[tuple[str, str | bytes]] = []

    def invocation_metadata(self) -> tuple[tuple[str, str | bytes], ...]:
        return self._metadata

    async def send_initial_metadata(self, metadata) -> None:
        self.initial_metadata.extend(metadata)

    async def abort(self, code: grpc.StatusCode, details: str = "") -> None:
        raise _LocalGrpcAbort(code, details)

    def cancelled(self) -> bool:
        return False

    def time_remaining(self) -> float:
        return max(0.0, self._deadline - time.monotonic())


class _LocalDirectoryBridge:
    """为进程内微服务提供统一的角色护栏、档案、在线状态与公会归属查询。"""

    def __init__(self, protocol: Protocol, *, zone_id: int = 1) -> None:
        self.protocol = protocol
        self.zone_id = int(zone_id) or 1
        self.local_login = None
        self.gate = None
        self.scene = None
        self.battle = None
        self.guild_store: MemoryGuildStore | None = None
        self._id_gen = count(1)

    def _find_session(self, player_id: int):
        gate = self.gate
        if gate is None or not player_id:
            return None
        return gate.find_active_session_by_player(int(player_id))

    def _account_for(self, player_id: int) -> str:
        session = self._find_session(player_id)
        if session is not None and session.account:
            return str(session.account)
        if self.local_login is not None:
            account = self.local_login.account_of(player_id)
            if account:
                return account
        return ""

    def _player_display(self, player_id: int) -> PlayerBrief:
        """展示资料；等级 0 是没读到（不在线，或快照读不出来），读到的至少是 1。"""
        name = ""
        level = 0
        class_id = 1
        gender = 1
        appearance_id = ""
        if self.local_login is not None:
            role = self.local_login.role_of(player_id)
            if role is not None:
                name = str(role.name or name)
                class_id = int(role.class_id or class_id)
                gender = int(role.gender or gender)
                appearance_id = str(role.appearance_id or appearance_id)
        if self.scene is not None:
            try:
                brief = self.scene.snapshot_player_brief(player_id)
                if brief is not None:
                    name = str(brief["name"] or name)
                    level = int(brief["level"] or 1)
                    class_id = int(brief["class_id"] or class_id)
                    gender = int(brief["gender"] or gender)
                    appearance_id = str(brief["appearance_id"] or appearance_id)
            except Exception:
                logger.debug("local directory snapshot brief failed player_id=%s", player_id, exc_info=True)
        return PlayerBrief(
            name=name or f"player-{player_id}",
            level=level,
            class_id=class_id,
            gender=gender,
            appearance_id=appearance_id,
        )

    # -- RoleFenceDirectory / FriendDataServiceClient ------------------------------------------

    async def get_role_fence_state(self, player_id: int) -> Message | None:
        pid = int(player_id)
        if pid <= 0:
            return None
        account = self._account_for(pid)
        if not account:
            return None
        return self.protocol.message(
            "rolefence.RoleFenceState",
            player_id=pid,
            account=account,
            owner_revision=1,
            freeze_token=0,
            version=1,
            home_zone=self.zone_id,
            freeze_final=False,
        )

    async def allocate_request_id(self) -> int:
        return next(self._id_gen)

    async def batch_get_player_display(self, player_ids: Sequence[int]) -> dict[int, PlayerBrief]:
        """没读到的人不在返回里（同 data_service），不拿缺省等级冒充读到了。"""
        displays = {int(pid): self._player_display(int(pid)) for pid in player_ids if int(pid) > 0}
        return {pid: brief for pid, brief in displays.items() if brief.level}

    async def batch_get_player_name(self, player_ids: Sequence[int]) -> dict[int, str]:
        return {int(pid): self._player_display(int(pid)).name for pid in player_ids if int(pid) > 0}

    async def batch_get_names(self, player_ids: Sequence[int]) -> dict[int, str]:
        return await self.batch_get_player_name(player_ids)

    async def batch_get_player_home_zone(self, player_ids: Sequence[int]) -> dict[int, int]:
        return {int(pid): self.zone_id for pid in player_ids if int(pid) > 0}

    async def get_home_zone(self, player_id: int) -> int:
        return self.zone_id if int(player_id) > 0 else 0

    async def home_zone(self, player_id: int) -> int:
        return await self.get_home_zone(player_id)

    # -- Chat ActorVerifier / ProfileReader ----------------------------------------------------

    async def verify_actor(self, identity) -> None:
        pid = int(identity.player_id)
        account = self._account_for(pid)
        if not account or account != str(identity.account):
            raise PermissionError(f"local actor identity mismatch player_id={pid}")

    async def get_player_profile(self, player_id: int) -> PlayerProfile:
        brief = self._player_display(int(player_id))
        return PlayerProfile(level=max(1, brief.level), account_created_ms=1_700_000_000_000)

    # -- OnlineStatusResolver / PresenceProvider / GuildDirectory ------------------------------

    async def batch_online(self, player_ids: Sequence[int], *, strict: bool = False) -> dict[int, bool]:
        return {int(pid): self._find_session(int(pid)) is not None for pid in player_ids if int(pid) > 0}

    # -- Friend SessionStore -------------------------------------------------------------------

    async def batch_online_status(self, player_ids: Sequence[int]) -> dict[int, OnlineStatus]:
        now_ms = time.time_ns() // 1_000_000
        return {
            int(pid): OnlineStatus(
                online=self._find_session(int(pid)) is not None,
                last_active_ms=now_ms,
            )
            for pid in player_ids
            if int(pid) > 0
        }

    async def fill_online_status(self, player_ids: Sequence[int]) -> dict[int, OnlineStatus]:
        return await self.batch_online_status(player_ids)

    async def load_session(self, player_id: int) -> Message | None:
        return None

    async def scan_session_page(self, cursor, *, count: int = 100) -> ScanPageResult:
        return ScanPageResult(keys=(), current=cursor, next=None, restarted=False)

    async def mget_sessions_raw(self, keys: Sequence[str]) -> list[bytes | None]:
        return [None for _ in keys]

    async def get_presence(self, player_id: int) -> PlayerPresence:
        pid = int(player_id)
        session = self._find_session(pid)
        brief = self._player_display(pid)
        scene_info = self.scene.info if self.scene is not None else None
        gate_info = self.gate.info if self.gate is not None else None
        hosted = False
        afk_hosting_until_ms = 0
        if self.scene is not None:
            world = self.scene.locations.get(pid)
            player = world.players.get(pid) if world is not None else None
            holds = getattr(self.scene, "connection_holds", None)
            if player is not None:
                if session is None and holds is not None and holds.placement_eligible(player):
                    hosted = True
                    afk_hosting_until_ms = int(holds.placement_expiry(player)) * 1000
                elif session is not None:
                    # 在线月卡玩家也透传到期毫秒（对齐 Go stampOfflineHosting），供 battle 在中途断线时转托管。
                    rows = getattr(getattr(player, "snapshot", None), "rows", None)
                    if rows is not None:
                        profile_data = self.protocol.parse("player_database", rows.get(PlayerRowKind.PROFILE, b""))
                        expires_sec = int(profile_data.uint64_pb_component.afk_pass_expires_at)
                        if expires_sec > 0:
                            afk_hosting_until_ms = expires_sec * 1000
        return PlayerPresence(
            player_id=pid,
            online=session is not None,
            in_battle=bool(self.battle_id_of(pid)),
            zone_id=self.zone_id,
            scene_node_id=int(scene_info.node_id) if scene_info is not None else 0,
            scene_instance_id=str(scene_info.node_uuid) if scene_info is not None else "",
            scene_grpc_endpoint=_LOCAL_SCENE_ENDPOINT if scene_info is not None else "",
            session_id=int(session.session_id) if session is not None else 0,
            gate_node_id=int(gate_info.node_id) if gate_info is not None else 0,
            gate_instance_id=str(gate_info.node_uuid) if gate_info is not None else "",
            name=brief.name,
            level=brief.level or 1,
            class_id=brief.class_id,
            gender=brief.gender,
            appearance_id=brief.appearance_id,
            hosted=hosted,
            afk_hosting_until_ms=afk_hosting_until_ms,
            minor_play_deadline_ms=session.minor_play_deadline_ms if session is not None else 0,
        )

    def battle_id_of(self, player_id: int) -> int:
        """他正在打的那一局；没在战斗是 0。"""
        battle = getattr(self.scene, "battle", None)
        return 0 if battle is None else battle.current(player_id)

    async def guild_of(self, player_id: int) -> int:
        if self.guild_store is None:
            return 0
        guild = await self.guild_store.get_player_guild(int(player_id))
        return 0 if guild is None else guild.guild_id


class _LocalContentGuardAdapter:
    """将进程内 ``ContentGuardEngine`` 适配为 Chat / Guild / Trade 的文本审查接口。"""

    def __init__(self, engine: ContentGuardEngine) -> None:
        self._engine = engine

    async def check_text(
        self,
        scene: int,
        player_id: int,
        text: str,
        *,
        account: str = "",
        async_platform: bool = False,
    ):
        result = self._engine.check(scene, text)
        if result.verdict == GuardVerdict.REJECT:
            return ReviewResult(verdict=REVIEW_REJECT, masked=result.masked_text, category=int(result.category))
        if result.verdict == GuardVerdict.MASKED:
            return ReviewResult(verdict=REVIEW_MASKED, masked=result.masked_text, category=int(result.category))
        return ReviewResult(verdict=REVIEW_PASS, masked=text, category=int(result.category))

    async def check_platform_text(
        self,
        scene: int,
        player_id: int,
        text: str,
        *,
        account: str = "",
    ) -> ReviewResult:
        return await self.check_text(scene, player_id, text, account=account)


class _LocalGuildContentGuardAdapter:
    """将进程内 ``ContentGuardEngine`` 适配为 Guild/Trade 期望返回 ``int`` verdict 的接口。"""

    def __init__(self, engine: ContentGuardEngine) -> None:
        self._engine = engine

    async def check_text(self, scene: int, player_id: int, text: str) -> int:
        return int(self._engine.check(scene, text).verdict)


class _LocalGatePusher:
    """将进程内微服务的下推通知直接路由到 ``GateNode`` 对应在线会话。"""

    def __init__(self, protocol: Protocol, bridge: _LocalDirectoryBridge) -> None:
        self.protocol = protocol
        self.bridge = bridge

    def _emit_to_player(self, player_id: int, message_id: int, payload: Message) -> None:
        gate = self.bridge.gate
        if gate is None:
            return
        session = self.bridge._find_session(int(player_id))
        if session is None:
            return
        request = self.protocol.message(
            "NodeRouteMessageRequest",
            header={"session_id": session.session_id, "target_player_id": int(player_id)},
            message_content=self.protocol.content(message_id, body=payload.SerializeToString()),
        )
        gate.push(request)

    # -- Chat WorldPusher ----------------------------------------------------------------------

    async def push_world(self, message: Message) -> None:
        gate = self.bridge.gate
        if gate is None:
            return
        msg_id = self.protocol.message_ids.get("ClientPlayerChatNotifyWorldChat")
        if msg_id is None:
            return
        gate.broadcast_content(self.protocol.content(msg_id, body=message.SerializeToString()))

    async def push_world_retract(self, notify: Message) -> None:
        gate = self.bridge.gate
        if gate is None:
            return
        msg_id = self.protocol.message_ids.get("ClientPlayerChatNotifyWorldChatRetracted")
        if msg_id is None:
            return
        gate.broadcast_content(self.protocol.content(msg_id, body=notify.SerializeToString()))

    # -- FriendPusher --------------------------------------------------------------------------

    async def push_friend_event(self, to_player_id: int, reason: int, by_player_id: int) -> None:
        msg_id = self.protocol.message_ids.get("ClientPlayerFriendNotifyFriendEvent")
        if msg_id is None:
            return
        notify = self.protocol.message(
            "friendpb.FriendEventS2C",
            reason=int(reason),
            by_player_id=int(by_player_id),
            ts_ms=time.time_ns() // 1_000_000,
        )
        self._emit_to_player(to_player_id, msg_id, notify)

    # -- MailNotifier --------------------------------------------------------------------------

    async def personal(self, player_id: int, mail_id: int) -> None:
        msg_id = self.protocol.message_ids.get("ClientPlayerMailNotifyMailChanged")
        if msg_id is None:
            return
        notify = self.protocol.message("mailpb.MailChangedEvent", mail_id=int(mail_id))
        self._emit_to_player(player_id, msg_id, notify)

    # -- GuildNotifier -------------------------------------------------------------------------

    async def notify(
        self,
        kind: int,
        guild_id: int,
        actor_player_id: int,
        target_player_id: int,
        recipients: Sequence[int],
    ) -> None:
        payload = self.protocol.message(
            "guildpb.GuildChangedS2C",
            kind=int(kind),
            guild_id=int(guild_id),
            actor_player_id=int(actor_player_id),
            target_player_id=int(target_player_id),
        )
        for recipient in recipients:
            self._emit_to_player(recipient, self.protocol.message_ids["GuildServiceNotifyGuildChanged"], payload)

    async def notify_war_alert(self, alert: Message, recipients: Sequence[int]) -> None:
        for recipient in recipients:
            self._emit_to_player(recipient, self.protocol.message_ids["GuildServiceNotifyGuildWarAlert"], alert)

    # -- TeamNotifier --------------------------------------------------------------------------

    async def push_to_player(self, player_id: int, message_id: int, payload_msg: Message) -> None:
        self._emit_to_player(int(player_id), int(message_id), payload_msg)

    async def refresh_scene(self, player_id: int) -> None:
        scene = self.bridge.scene
        if scene is not None:
            scene.hint_team_refresh(int(player_id))


class _LocalBattleNodeResolver(BattleNodeHealth):
    """将进程内 ``BattleNode`` 暴露为 ``Match`` 集结流水线的可分配战斗节点。只有这一个节点，熔断记了不用：摘掉它就全停。"""

    def __init__(self, bridge: _LocalDirectoryBridge) -> None:
        super().__init__()
        self.bridge = bridge

    async def list_nodes(self, *, release_track: str | None = None) -> list[BattleNodeEntry]:
        battle = self.bridge.battle
        if battle is None or not battle.admitting:
            return []
        return [
            BattleNodeEntry(
                node_id=int(battle.node_id),
                node_uuid=str(battle.instance_id),
                grpc_endpoint=_LOCAL_BATTLE_ENDPOINT,
                physical_region=int(battle.physical_region or 1),
                client_host=str(battle.host or "127.0.0.1"),
                client_port=int(battle.port),
                release_track=release_track or "stable",
                admitting=bool(battle.admitting),
            )
        ]


class _LocalEndpointCaller:
    """进程内 ``EndpointCaller``，直连 ``BattleNode`` 与 ``SceneNode`` 内部方法。"""

    def __init__(self, protocol: Protocol, bridge: _LocalDirectoryBridge) -> None:
        self.protocol = protocol
        self.bridge = bridge

    async def call(
        self,
        endpoint: str,
        full_method: str,
        body: bytes,
        *,
        metadata: tuple = (),
        timeout: float | None = None,
    ) -> bytes:
        parts = full_method.lstrip("/").split("/", 1)
        if len(parts) != 2:
            raise ValueError(f"invalid local endpoint method: {full_method}")
        service_name, method_name = parts
        descriptor = self.protocol.pool.FindServiceByName(service_name)
        method_desc = descriptor.methods_by_name[method_name]
        request = self.protocol.parse(method_desc.input_type.full_name, body)

        if service_name == "BattleNode":
            battle = self.bridge.battle
            if battle is None:
                raise GrpcUnavailable("local battle node not ready")
            mapping = {
                "CreateBattle": battle.create,
                "QueryBattleCreation": battle.query_creation,
                "DestroyBattle": battle.destroy,
                "AddObserver": battle.add_observer,
                "RemoveObserver": battle.remove_observer,
                "QueryObserver": battle.query_observer,
                "IssueBattleTicket": battle.issue_ticket,
                "AttachRelayGate": battle.attach_relay_gate,
                "PromoteSpectateBroadcast": battle.promote_spectate_broadcast,
            }
            handler = mapping.get(method_name)
            if handler is None:
                raise GrpcUnavailable(f"unsupported local battle method: {method_name}")
            result = handler(request)
            if inspect.isawaitable(result):
                result = await result
            return result.SerializeToString()

        if service_name == "scene_node.SceneNodeGrpc":
            scene = self.bridge.scene
            if scene is None:
                raise GrpcUnavailable("local scene node not ready")
            mapping = {
                "PrepareBattle": scene.battle.prepare,
                "CancelBattlePrepare": scene.battle.cancel,
                "CaptureGarrisonSnapshot": scene.battle.capture_garrison,
                **scene.assets.grpc_methods(),
                **scene.jianghu.grpc_methods(),
            }
            handler = mapping.get(method_name)
            if handler is None:
                raise GrpcUnavailable(f"unsupported local scene method: {method_name}")
            result = handler(request)
            if inspect.isawaitable(result):
                result = await result
            return result.SerializeToString()

        raise GrpcUnavailable(f"unsupported local endpoint: {endpoint} {full_method}")

    async def close(self) -> None:
        return None


class _LocalGuildScenes:
    """帮会在单进程里看场景的口子：帮战要的位置与守旗快照，资产指令往哪投、投完到哪核对账本。"""

    def __init__(self, protocol: Protocol, bridge: _LocalDirectoryBridge, caller: _LocalEndpointCaller) -> None:
        self.protocol = protocol
        self.bridge = bridge
        self._target = SceneTarget(_LOCAL_SCENE_ENDPOINT, functools.partial(caller.call, _LOCAL_SCENE_ENDPOINT))

    def _world_of(self, player_id: int):
        scene = self.bridge.scene
        return None if scene is None else scene.locations.get(player_id)

    # -- SceneResolver / SqlCommittedLedgerReader ----------------------------------------------

    async def resolve(self, player_id: int) -> tuple[SceneTarget | None, bool]:
        return (None, True) if self._world_of(player_id) is None else (self._target, False)

    async def read_sql_committed_ledger(self, player_id: int) -> LedgerSnapshot:
        """场上玩家的快照就是最近一次落盘的内容。不在场的读不到，指令留着，等他上线再投。"""
        world = self._world_of(player_id)
        player = None if world is None else world.players.get(player_id)
        if player is None:
            return LedgerSnapshot(ledger=None)
        return LedgerSnapshot(ledger=self.bridge.scene.rows.assemble(player.snapshot).asset_op_ledger)

    # -- WarWorld ------------------------------------------------------------------------------

    @staticmethod
    def _war_map(world) -> int:
        """这个场景是帮战关心的哪张野外图；副本、镜像和别的图都是 0。"""
        info = world.info
        private = info.mirror_config_id or info.dungeon_config_id
        return 0 if private or info.scene_config_id not in WAR_SCENE_CONFIG_IDS else info.scene_config_id

    async def player_scene(self, player_id: int, zone_id: int) -> PlayerScene:
        world = self._world_of(player_id)
        if world is None:
            return PlayerScene()
        scene_config_id = self._war_map(world)
        # 单进程里每张图只有一条线
        return PlayerScene(True, scene_config_id, 1 if scene_config_id else 0, world.scene_id, zone_id)

    async def battle_id_of(self, player_id: int) -> int:
        return self.bridge.battle_id_of(player_id)

    async def recommended_channel(self, zone_id: int, scene_config_id: int) -> tuple[int, int]:
        scene = self.bridge.scene
        for world in scene.worlds.values() if scene is not None else ():
            if self._war_map(world) == scene_config_id:
                return world.scene_id, 1
        return 0, 0

    async def capture_garrison_snapshot(self, player_id: int) -> Message | None:
        if self._world_of(player_id) is None:
            return None
        request = self.protocol.message("CaptureGarrisonSnapshotRequest", player_id=player_id)
        return await self.bridge.scene.battle.capture_garrison(request)


class _LocalMallClient:
    """单机模式下供 ``PaymentCore`` 使用的轻量内存商城适配。"""

    async def order_view(self, order_id: int, *, timeout_sec: float = 2.0):
        raise MallNotFoundError(f"local order not found: {order_id}")

    async def record_payment(self, *args, **kwargs):
        raise MallNotFoundError("local mall payment recording disabled")

    async def pending_refunds(self, *args, **kwargs):
        return ()

    async def report_refund(self, *args, **kwargs):
        return None

    async def close_refund(self, *args, **kwargs):
        return None

    async def push_revision(self, *args, **kwargs):
        return None

    async def close(self) -> None:
        return None


class _LocalMailSender(MailSender):
    """出箱的信直投进程内 ``MailService``：收件人、附件与签名和集群模式同一份代码，只换传输。"""

    def __init__(self, hub: LocalServiceHub) -> None:
        super().__init__(hub.protocol, None)
        self._hub = hub

    def secret(self) -> bytes:
        return self._hub._mail_battle_secret

    async def call(self, path: str, data: bytes) -> bytes:
        return await self._hub.call_raw(path, data)


class LocalServiceHub:
    """单进程本地模式下托管全部 10 个客户端/内部微服务的统一进程内调度枢纽。

    采用惰性装配：构造阶段零耗时，首次收到非登录客户端 RPC 或内部调用时一次性
    实例化全部 10 个正式微服务及 ``Memory*Store``。
    """

    def __init__(
        self,
        protocol: Protocol,
        *,
        tables: ConfigTables | None = None,
        zone_id: int = 1,
    ) -> None:
        self.protocol = protocol
        self._tables = tables
        self.zone_id = int(zone_id) or 1
        # 用十六进制串：读密钥的地方会去掉首尾空白，随机字节的头尾可能正好是空白字符，去掉就不够长了。
        self._internal_secret = secrets.token_hex(32).encode()
        self._mail_battle_secret = secrets.token_bytes(32)
        self.bridge = _LocalDirectoryBridge(protocol, zone_id=self.zone_id)
        self.pusher = _LocalGatePusher(protocol, self.bridge)
        self._endpoint_caller = _LocalEndpointCaller(protocol, self.bridge)
        self._battle_nodes = _LocalBattleNodeResolver(self.bridge)
        self._services: dict[str, dict[str, Callable]] = {}
        self._initialized = False
        self._signer: Ed25519PrivateKey | None = None
        self.chat = None
        self.mail_sender = _LocalMailSender(self)

    @property
    def internal_secret(self) -> bytes:
        return self._internal_secret

    @property
    def tables(self) -> ConfigTables:
        if self._tables is None:
            self._tables = ConfigTables()
        return self._tables

    def ensure_ready(self) -> None:
        """确保 10 个进程内微服务已完成初始化（幂等）。"""
        if self._initialized:
            return
        self._initialized = True
        protocol = self.protocol
        tables = self.tables

        # 进程内同样走正式 Ed25519 签名与 CallerVerifier 验签链路，不绕过鉴权边界。
        self._signer = Ed25519PrivateKey.generate()
        self._verifier = CallerVerifier([self._signer.public_key()], allowed_callers=("gate",))

        # 1. ContentGuard
        self.content_guard_engine = ContentGuardEngine()
        self.content_guard = ContentGuardService(protocol, self.content_guard_engine)
        chat_reviewer = _LocalContentGuardAdapter(self.content_guard_engine)
        guild_guard = _LocalGuildContentGuardAdapter(self.content_guard_engine)

        # 2. Friend
        self.friend_store = MemoryFriendStore(protocol, self.bridge)
        self.friend = FriendService(
            protocol,
            self.friend_store,
            self._verifier,
            coordinator_secret=self._internal_secret,
            sessions=self.bridge,
            pusher=self.pusher,
        )

        # 3. Chat
        self.chat_store = MemoryChatStore(
            protocol,
            self.bridge,
            reviewer=chat_reviewer,
            profile_reader=self.bridge,
        )
        self.chat = ChatService(
            protocol,
            self.chat_store,
            self._verifier,
            world_pusher=self.pusher,
            platform_reviewer=chat_reviewer,
        )

        # 4. Guild
        self.guild_store = MemoryGuildStore(protocol, role_directory=self.bridge)
        self.bridge.guild_store = self.guild_store
        self.guild_rank_store = MemoryGuildRankStore()
        guild_scenes = _LocalGuildScenes(protocol, self.bridge, self._endpoint_caller)
        guild_match = MatchInternalClient(protocol, self.call_raw, self._internal_secret)
        self.guild_assets = GuildAssetOpLoop(
            protocol,
            self.guild_store,
            GuildAssetOpCaller(protocol, guild_scenes, self._internal_secret),
            guild_scenes,
        )
        self.guild_trials = GuildTrialCoordinator(
            protocol,
            self.guild_store,
            guild_match,
            online_resolver=self.bridge,
            notifier=self.pusher,
            asset_loop=self.guild_assets,
        )
        self.guild = GuildService(
            protocol,
            self.guild_store,
            rank_store=self.guild_rank_store,
            caller_verifier=self._verifier,
            coordinator_secret=self._internal_secret,
            home_zones=self.bridge,
            player_names=self.bridge,
            online_resolver=self.bridge,
            content_guard=guild_guard,
            notifier=self.pusher,
            asset_loop=self.guild_assets,
            asset_op_enabled=True,
            trials=self.guild_trials,
            trials_enabled=True,
            war=GuildWarManager(
                protocol,
                self.guild_store,
                tables=tables,
                player_names=self.bridge,
                online_resolver=self.bridge,
                world=guild_scenes,
                match=guild_match,
                player_displays=self.bridge,
                friends=GrpcFriendRelations(protocol, self.call_raw),
                asset_loop=self.guild_assets,
                notifier=self.pusher,
            ),
        )

        # 5. Mail
        item_table = self.tables["Item"]
        self.mail_store = MemoryMailStore(
            protocol,
            item_exists=lambda item_id: item_table.get(int(item_id)) is not None,
            guilds=self.bridge,
            role_directory=self.bridge,
        )
        self.mail = MailService(
            protocol,
            self.mail_store,
            caller_verifier=self._verifier,
            producer_secrets={
                "battle": self._mail_battle_secret, "scene": self._internal_secret, "match": self._internal_secret,
            },
            coordinator_secret=self._internal_secret,
            notifier=self.pusher,
        )

        # 6. Team + Match (+ Ranked + Tournament + Spectate)
        self.match_store = MemoryMatchStore(protocol)
        self.match_config = MatchConfig(
            zone_id=self.zone_id,
            battle_outcome_secret=self._internal_secret,
            scene_secret=self._internal_secret,
            coordinator_secret=self._internal_secret,
            player_inbox_secret=self._internal_secret,
            guild_secret=self._internal_secret,
            ops_secret=self._internal_secret,
            rank_secret=self._internal_secret,
            spectate_secret=secrets.token_bytes(32),
        )
        self.gather = GatherPipeline(
            protocol,
            self.match_store,
            self.match_config,
            self._endpoint_caller,
            self.bridge,
            self._battle_nodes,
        )
        self.spectate = SpectateManager(
            protocol,
            self.match_store,
            self.match_config,
            self._endpoint_caller,
            self.bridge,
        )
        check_match_tables(self.tables)
        self.ranked = RankedManager(protocol, self.match_store, tables=self.tables)
        self.tournament = TournamentManager(
            protocol,
            self.match_store,
            tables=self.tables,
            directory=self.bridge,
            content_guard=guild_guard,
            presence=self.bridge,
            mail_client=GrpcMailAdminClient(protocol, SimpleNamespace(call=self.call_raw)),
            mail_secret=self._internal_secret,
            hard_latency_ms=self.match_config.hard_latency_ms,
            probe_required=self.match_config.require_network_probe,
            gm_enabled=gm_client_rpcs_allowed(),
        )
        # 个人结算由 commit_battle_outcome 直接投本地收件箱，这里只管整局战果：落账，再交给帮会。
        self.outbox = OutcomeOutboxWorker(
            protocol, self.match_store, inbox_call=None, inbox_secret=b"", publish_result=self._guild_takes_result,
        )
        self.team = TeamGrpcService(
            protocol,
            self.match_store,
            self.match_config,
            gate_verifier=self._verifier,
            presence=self.bridge,
            battle_nodes=self._battle_nodes,
            gather=self.gather,
            notifier=self.pusher,
            ranked=self.ranked,
            outbox=self.outbox,
            inline_gather=True,
        )
        self.match = MatchGrpcService(
            protocol,
            self.match_store,
            self.match_config,
            gate_verifier=self._verifier,
            presence=self.bridge,
            battle_nodes=self._battle_nodes,
            gather=self.gather,
            spectate=self.spectate,
            ranked=self.ranked,
            tournament=self.tournament,
            jianghu=connect_jianghu(
                protocol, self.match_store, self.bridge, call_friend=self.call_raw, call_guild=self.call_raw,
                call_chat=self.call_raw, call_scene=self._endpoint_caller.call,
            ),
            outbox=self.outbox,
            notifier=self.pusher,
            inline_gather=True,
        )
        self.match.spectate_chat.content_guard = adapt_content_guard_engine(self.content_guard_engine)
        self.match_server = MatchServer(
            protocol=protocol,
            store=self.match_store,
            config=self.match_config,
            match_service=self.match,
            team_service=self.team,
            gather=self.gather,
            matchmaker=Matchmaker(protocol, self.match_store, self.match_config, self.gather, self._battle_nodes),
            outbox=self.outbox,
            spectate=self.spectate,
            rank_publisher=RankOutboxPublisher(
                protocol, self.match_store, rank_call=self.call_raw, rank_secret=self._internal_secret,
            ),
        )

        # 7. Rank
        self.rank_store = MemoryRankStore(
            protocol,
            item_exists=lambda item_id: item_table.get(int(item_id)) is not None,
        )
        self.rank = RankService(
            protocol,
            self.rank_store,
            producer_secrets={"scene": self._internal_secret, "match": self._internal_secret},
            caller_verifier=self._verifier,
            name_reader=self.bridge,
        )

        # 8. Payment
        self.payment_store = MemoryPaymentStore()
        self.payment_core = PaymentCore(
            self.payment_store,
            _LocalMallClient(),
            channels=(),
            platforms={},
            options=PaymentOptions(),
        )
        self.payment = PaymentGrpcService(
            protocol,
            self.payment_core,
            caller_verifier=self._verifier,
        )

        # 9. Trade (聚宝斋)
        self.trade_store = MemoryTradeStore(protocol, role_directory=self.bridge)
        self.trade = TradeService(
            protocol,
            self.trade_store,
            caller_verifier=self._verifier,
            coordinator_secret=self._internal_secret,
            home_zones=self.bridge,
            content_guard=guild_guard,
        )

        for service in (
            self.content_guard,
            self.friend,
            self.chat,
            self.mail,
            self.guild,
            self.team,
            self.match,
            self.rank,
            self.payment,
            self.trade,
        ):
            for svc_name, methods in service.services().items():
                self._services.setdefault(svc_name, {}).update(methods)

    def bind_runtime(self, *, local_login=None, gate=None, scene=None, battle=None) -> None:
        """在 ``Runtime`` 各节点启动就绪后绑定进程内引用。"""
        if local_login is not None:
            self.bridge.local_login = local_login
        if gate is not None:
            self.bridge.gate = gate
        if scene is not None:
            self.bridge.scene = scene
        if battle is not None:
            self.bridge.battle = battle

    @property
    def registered_services(self) -> tuple[str, ...]:
        self.ensure_ready()
        return tuple(sorted(self._services))

    async def dispatch_client(self, gate, session, route, request, seq):
        """按与 ``ClientRpcRouterService`` 相同的会话签名语义调度进程内微服务。"""
        self.ensure_ready()
        methods = self._services.get(route.service)
        if methods is None:
            return gate._error(request, _TIP_UNAVAILABLE)
        handler = methods.get(route.method)
        if handler is None:
            return gate._error(request, _TIP_UNAVAILABLE)
        try:
            payload = self.protocol.parse(route.request_type, request.body)
        except DecodeError:
            return gate._error(request, _TIP_INVALID_PARAMETER)
        subject = gate.details(session, seq).SerializeToString()
        metadata = session_metadata(subject, route.path, self._signer) + (("x-release-track", "stable"),)
        context = _LocalGrpcContext(metadata)
        try:
            result = handler(payload, context, route.path)
            if inspect.isawaitable(result):
                result = await result
        except _LocalGrpcAbort as exc:
            tip = _TIP_INVALID_PARAMETER if exc.code == grpc.StatusCode.INVALID_ARGUMENT else _TIP_UNAVAILABLE
            logger.debug("local hub rpc aborted path=%s code=%s details=%s", route.path, exc.code, exc.details)
            return gate._error(request, tip)
        except Exception:
            logger.warning("local hub rpc failed path=%s", route.path, exc_info=True)
            return gate._error(request, _TIP_UNAVAILABLE)
        return self.protocol.content(
            request.message_id,
            request.id,
            body=b"" if result is None else result.SerializeToString(),
        )

    async def call_raw(self, path: str, body: bytes, *, metadata: tuple = (), timeout: float | None = None) -> bytes:
        """兼容 ``GrpcClient.call(path, body)`` 的进程内原始字节调用入口。"""
        self.ensure_ready()
        parts = path.lstrip("/").split("/", 1)
        if len(parts) != 2:
            raise ValueError(f"invalid local rpc path: {path}")
        service_name, method_name = parts
        handler = self._services.get(service_name, {}).get(method_name)
        if handler is None:
            raise GrpcUnavailable(f"local service method unavailable: {path}")
        descriptor = self.protocol.pool.FindServiceByName(service_name)
        method_desc = descriptor.methods_by_name[method_name]
        request = self.protocol.parse(method_desc.input_type.full_name, body)
        context = _LocalGrpcContext(metadata, timeout_sec=10.0 if timeout is None else timeout)
        try:
            result = handler(request, context, path)
            if inspect.isawaitable(result):
                result = await result
        except _LocalGrpcAbort as exc:
            raise GrpcUnavailable(f"{exc.code}: {exc.details}") from exc
        return b"" if result is None else result.SerializeToString()

    async def commit_battle_outcome(self, outcome: Message) -> None:
        """把本地战斗的终局原件交给进程内 match：赛事、恩怨录、残局都靠它推进。

        个人结算已由调用方直投本地收件箱，随即按已入账放掉这一局的票，否则打过一局的人再也开不了下一局。
        """
        if not self._initialized or await self.match_store.get_formation(int(outcome.battle_id)) is None:
            return  # 野外遇敌这类不经 match 开的局
        try:
            sign_service_call(
                _COMMIT_OUTCOME_PATH, outcome, "battle", time.time_ns() // 1_000_000, self.match_config.battle_outcome_secret
            )
            await self.call_raw(_COMMIT_OUTCOME_PATH, outcome.SerializeToString())
            event = self.protocol.parse("contracts.kafka.BattleResultEvent", outcome.raw_result_payload)
            for settlement in event.settlements:
                row = await self.match_store.get_settlement_source(int(event.battle_id), int(settlement.player_id))
                if row is not None and row.dispatch_state == SETTLEMENT_DISPATCH_PENDING:
                    await self.match_store.update_settlement_source(
                        row.battle_id, row.player_id, row.next_retry_ms, inbox_seq=1, inbox_state=1,
                        dispatch_state=SETTLEMENT_DISPATCH_APPLIED, next_retry_ms=0,
                    )
            await self.outbox.run_once()  # 帮会当场收到结果，不用等后台那一轮
        except Exception:
            # 结算已经入账，这里不能再抛：抛了调用方会当成终局没保存
            logger.error("local match outcome commit failed battle_id=%s", int(outcome.battle_id), exc_info=True)

    async def _guild_takes_result(self, battle_id: int, raw_payload: bytes) -> None:
        """单进程里没有 Kafka，整局战果直接交给帮会；抛错时发件箱隔一会儿再交一次。"""
        await self.guild.handle_battle_result_event(
            self.protocol.parse("contracts.kafka.BattleResultEvent", raw_payload)
        )

    async def run_background(self) -> None:
        """单进程里替 match、guild 节点跑后台轮次；还没人用到这些服务时不装配。"""
        while not self._initialized:
            await asyncio.sleep(DRIVER_INTERVAL_SEC)
        never = asyncio.Event()  # 关停由取消这个任务完成
        await asyncio.gather(
            *(loop(never) for loop in self.match_server.background_loops().values()),
            self.guild_assets.run(),
            self.guild_trials.run(),
            self.guild.war.run(),
        )

    async def close(self) -> None:
        if not self._initialized:
            return
        closers = []
        for svc in (self.chat, self._endpoint_caller):
            if svc is None:
                continue
            close_fn = getattr(svc, "close", None)
            if callable(close_fn):
                res = close_fn()
                if inspect.isawaitable(res):
                    closers.append(res)
        if closers:
            await asyncio.gather(*closers, return_exceptions=True)


class LocalGatewayForwarder:
    """本地单进程 Gate 前置转发器：登录交由 ``LocalLogin``，其余客户端服务交由 ``LocalServiceHub``。"""

    def __init__(self, login, hub: LocalServiceHub) -> None:
        self.login = login
        self.hub = hub

    async def __call__(self, gate, session, route, request, seq):
        if route.service == _LOGIN_SERVICE:
            return await self.login(gate, session, route, request, seq)
        return await self.hub.dispatch_client(gate, session, route, request, seq)
