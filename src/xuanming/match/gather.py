"""回合制战斗 Gather 开局管线与按池撮合器（Matchmaker）。

完整对齐 Go 侧 gather 补偿矩阵：
1. 逐参与者 SceneNodeGrpc.PrepareBattle 冻结并收快照（记录真实备战端点）；
2. 校验配表指纹一致性；
3. BattleNode.QueryBattleCreation 预检（确认 supported_outcome_protocol_version == 1 且未拒收新房）；
4. 持久化确定性 CreateBattleRequest（不合法原件拒绝落库、绝不发 Create）；
5. 调用 BattleNode.CreateBattle：
   - 收到 battle_not_allocatable 或业务拒绝 -> 熔断节点 + DestroyBattle + CancelBattlePrepare 回滚 + 无辜者回队；
   - 发房前失败 -> CancelBattlePrepare 回滚 + abort_formation_pre_persist；
   - 落库后 Create 结果未知（传输/超时）-> 标记 UNKNOWN，绝不盲目解冻或释票，由恢复循环（recovery.py）查证后接着走。
"""

from __future__ import annotations

import asyncio
import logging
import math
import random
import secrets
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import replace
from functools import lru_cache
from typing import Protocol as TypingProtocol

import grpc
from google.protobuf.message import Message

from ..data.config_tables import ConfigTables
from ..data.id_segments import WORK_SHARDS
from ..grpc_runtime import GrpcClient
from ..protocol import Protocol
from . import metrics
from .config import MatchConfig
from .errors import (
    ERR_TEAM_MEMBER_NOT_READY,
    ERR_TEAM_MEMBER_OFFLINE,
    ERR_UNAVAILABLE,
    MatchBusinessError,
    StoreUnavailableError,
    UnterminableOriginalError,
)
from .model import (
    BATTLE_ACTIVITY_KIND_GUILD_WAR,
    BATTLE_NOT_ALLOCATABLE_MESSAGE,
    BATTLE_NODE_TYPE,
    COMPLETION_SOURCE_NO_ROOM_ABORT,
    DIRECT_KIND_GUILD_WAR,
    FORMATION_STATE_PREPARING,
    MAX_TEAM_SIZE,
    MODE_1V1,
    MODE_5V5,
    MODE_GUILD_WAR_SIEGE,
    MODE_POLARITY_5V5,
    MODE_PVE_SOLO,
    MODE_PVE_TEAM,
    MODE_PVP_TEAM,
    MODE_SKILL_CLONE,
    TICKET_STATE_QUEUED,
    BattleNodeEntry,
    PlayerPresence,
    offline_hosted_allowed,
    preferred_region,
    probe_latencies,
    record_replay_for,
    spectate_visibility_for,
)
from .play_modes import queue_pools
from .pool_group import PoolGroup, PoolPolicy, PoolUnit, balanced_sides, form_groups, unit_rating
from .ranked import RankedRuleConfig, _default_config_tables, dungeon_boss_trial_kind, ranked_spread_points
from .rating import is_rated_mode
from .spectate_chat import spectate_chat_enabled_for_battle
from .store import MatchStore, ticket_matchable
from .tactical_puzzle import deterministic_puzzle_seed
from .trial_cards import build_trial_battle_context
from .work_owner import MATCH_POOL, owns, pool_shard

logger = logging.getLogger(__name__)

PREPARE_BATTLE_PATH = "/scene_node.SceneNodeGrpc/PrepareBattle"
CANCEL_BATTLE_PREPARE_PATH = "/scene_node.SceneNodeGrpc/CancelBattlePrepare"
QUERY_BATTLE_CREATION_PATH = "/BattleNode/QueryBattleCreation"
CREATE_BATTLE_PATH = "/BattleNode/CreateBattle"
DESTROY_BATTLE_PATH = "/BattleNode/DestroyBattle"

# BattleCreationState
BATTLE_CREATION_PRESENT = 1
BATTLE_CREATION_ABSENT = 2
BATTLE_CREATION_ABORTED = 3


def _stamp_offline_hosting(
    snap: Message, pres: PlayerPresence, match_mode: int, battle_config_id: int, pvp_enabled: bool,
) -> bool:
    """离线托管只在 match 放行（对齐 Go `stampOfflineHosting`）：放行就盖上月卡到期毫秒。

    返回 False 表示本场不许托管、而他正在托管（预检之后才断线），要让他出局。不能只清标记：托管中的快照没有大厅路由，
    放进开局原件，战斗节点会拒绝整局建房，全队冻到终局。
    """
    snap.afk_hosting_until_ms = 0
    if not offline_hosted_allowed(match_mode, dungeon_boss_trial_kind(battle_config_id), pvp_enabled):
        return not snap.offline_hosted
    snap.afk_hosting_until_ms = pres.afk_hosting_until_ms
    return True


def garrison_defender_snapshots(stored: Iterable[Message], attacker: Message) -> list[Message]:
    """帮战守旗阵：开战请求里的守方快照改成这一局用得上的样子，第 0 名是守方队长。

    赛季号与本周词缀取进攻方的（守方没有备战，快照可能是上一季存的），别季的赛季印一并清掉；
    路由、道具、捕宠栏、开场状态与配表指纹都属于守方当时的场景，不带进来。
    """
    out = []
    for snapshot in stored:
        if not snapshot.player_id:
            raise ValueError("guild war garrison snapshot has no player id")
        guard = type(snapshot)()
        guard.CopyFrom(snapshot)
        guard.team_index = 1
        guard.ai_controlled = True
        guard.active_season_id = attacker.active_season_id
        guard.season_weekly_affix_id = attacker.season_weekly_affix_id
        effects = guard.equipment_effects
        if effects.HasField("season_seal") and effects.season_seal.season_id != guard.active_season_id:
            guard.equipment_effects.ClearField("season_seal")
        for name in ("routing", "items", "pet_capture_slots", "buffs", "table_fingerprint"):
            guard.ClearField(name)
        out.append(guard)
    return out


class EndpointCaller(TypingProtocol):
    async def call(self, endpoint: str, path: str, data: bytes, *, timeout: float = 5.0) -> bytes: ...
    async def close(self) -> None: ...


class GrpcEndpointPool:
    """按端点缓存 GrpcClient 连接，退出时统一关闭。连不上的当场换掉。"""

    def __init__(self, *, default_timeout: float = 5.0) -> None:
        self._timeout = default_timeout
        self._clients: dict[str, GrpcClient] = {}
        self._retired: set[asyncio.Task] = set()

    async def call(self, endpoint: str, path: str, data: bytes, *, timeout: float | None = None) -> bytes:
        client = self._clients.get(endpoint)
        if client is None:
            client = self._clients[endpoint] = GrpcClient(endpoint, timeout=self._timeout, enable_retries=False)
        try:
            return await client.call(path, data, timeout=self._timeout if timeout is None else timeout)
        except grpc.aio.AioRpcError as exc:
            if exc.code() is grpc.StatusCode.UNAVAILABLE and self._clients.get(endpoint) is client:
                # 断掉的通道自己按退避重连，间隔能涨到两分钟：同一地址上新起来的战斗服不能陪着等，下次调用另建一条
                del self._clients[endpoint]
                closing = asyncio.create_task(client.channel.close(self._timeout))  # 在途的请求再给一个超时的时间
                self._retired.add(closing)
                closing.add_done_callback(self._retired.discard)
            raise

    async def close(self) -> None:
        clients, self._clients = tuple(self._clients.values()), {}
        await asyncio.gather(*(c.close() for c in clients), *self._retired, return_exceptions=True)


class BattleNodeResolver(TypingProtocol):
    async def list_nodes(self, *, release_track: str | None = None) -> list[BattleNodeEntry]: ...
    def mark_unavailable(self, node_uuid: str) -> None: ...
    def mark_gone(self, node_uuid: str) -> None: ...
    def started(self, node_uuid: str) -> None: ...
    def finished(self, node_uuid: str) -> None: ...
    def observe_created(self, node_uuid: str, rooms: int) -> None: ...
    async def is_registered(self, node_uuid: str) -> bool: ...
    async def is_replaced(self, node_id: int, node_uuid: str) -> bool: ...


BREAK_BASE_SEC = 30.0
BREAK_MAX_SEC = 300.0
ROOM_REPORT_TTL_SEC = 60.0


class BattleNodeHealth:
    """本进程看到的战斗实例：连不上或拒新房的先熔断，房间数用来挑人少的。各副本各记各的，只影响选点。"""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._broken_until: dict[str, float] = {}
        self._failures: Counter[str] = Counter()  # 连续熔断次数
        self._gone: set[str] = set()
        self._inflight: Counter[str] = Counter()
        self._rooms: dict[str, tuple[int, float]] = {}

    def mark_unavailable(self, node_uuid: str) -> None:
        """拒新房或连不上：第 n 次连续熔断 30n 秒，最长 300 秒。熔断期内再报不加次数，也不延长。"""
        if not node_uuid:
            return
        now, until = self._clock(), self._broken_until.get(node_uuid)
        if until is not None and now < until:
            return
        if until is not None and now - until >= BREAK_MAX_SEC:
            self._failures.pop(node_uuid, None)
        self._failures[node_uuid] += 1
        self._broken_until[node_uuid] = now + min(BREAK_BASE_SEC * self._failures[node_uuid], BREAK_MAX_SEC)

    def mark_gone(self, node_uuid: str) -> None:
        """登记的地址上应答的已经是另一个实例：原实例不会再回来，从此不选它。"""
        if node_uuid:
            self._gone.add(node_uuid)

    def started(self, node_uuid: str) -> None:
        self._inflight[node_uuid] += 1

    def finished(self, node_uuid: str) -> None:
        self._inflight[node_uuid] -= 1
        if self._inflight[node_uuid] <= 0:
            del self._inflight[node_uuid]

    def observe_created(self, node_uuid: str, rooms: int) -> None:
        """建房成功：连续熔断从头计；``rooms`` 是节点回报的房间数。"""
        self._failures.pop(node_uuid, None)
        if rooms:
            self._rooms[node_uuid] = (rooms, self._clock() + ROOM_REPORT_TTL_SEC)

    async def is_registered(self, node_uuid: str) -> bool:
        """节点登记里还有没有这个实例；没有登记可查的部署一律当作还在。"""
        return True

    async def is_replaced(self, node_id: int, node_uuid: str) -> bool:
        """这个节点号已经登记给别的实例、原实例不在册了；没有登记可查的部署一律当作没换。"""
        return False

    def usable(self, nodes: Iterable[BattleNodeEntry]) -> list[BattleNodeEntry]:
        now = self._clock()
        out = []
        for node in nodes:
            if (
                not node.admitting or not node.grpc_endpoint or not node.node_uuid or node.node_uuid in self._gone
                or now < self._broken_until.get(node.node_uuid, 0.0)
            ):
                continue
            rooms, valid_until = self._rooms.get(node.node_uuid, (0, 0.0))
            out.append(replace(node, load=self._inflight[node.node_uuid] + (rooms if now < valid_until else 0)))
        return out


class StaticBattleNodeResolver(BattleNodeHealth):
    """内存/静态 Battle 节点发现器。"""

    def __init__(self, nodes: list[BattleNodeEntry] | None = None, *, clock: Callable[[], float] = time.monotonic) -> None:
        super().__init__(clock)
        self._nodes: list[BattleNodeEntry] = list(nodes or [])

    def set_nodes(self, nodes: list[BattleNodeEntry]) -> None:
        self._nodes = list(nodes)

    async def list_nodes(self, *, release_track: str | None = None) -> list[BattleNodeEntry]:
        return self.usable(n for n in self._nodes if release_track in (None, n.release_track or "stable"))


class EtcdBattleNodeResolver(BattleNodeHealth):
    """基于 EtcdDirectory 的 Battle 节点实时发现器（支持 release_track 过滤与熔断）。"""

    def __init__(self, directory) -> None:
        super().__init__()
        self._directory = directory

    async def is_registered(self, node_uuid: str) -> bool:
        return any(info.node_uuid == node_uuid for info in await self._directory.candidates(BATTLE_NODE_TYPE, None))

    async def is_replaced(self, node_id: int, node_uuid: str) -> bool:
        nodes = await self._directory.candidates(BATTLE_NODE_TYPE, None)
        return any(info.node_id == node_id for info in nodes) and all(info.node_uuid != node_uuid for info in nodes)

    async def list_nodes(self, *, release_track: str | None = None) -> list[BattleNodeEntry]:
        out: list[BattleNodeEntry] = []
        for info in await self._directory.candidates(BATTLE_NODE_TYPE, None):
            if not info.node_uuid or not info.grpc_endpoint.ip or not info.grpc_endpoint.port:
                continue
            track = info.release_track or "stable"
            if release_track is not None and track != release_track:
                continue
            if getattr(info, "admission", 0) == 2:  # NODE_ADMISSION_CLOSED
                continue
            host = f"[{info.grpc_endpoint.ip}]" if ":" in info.grpc_endpoint.ip else info.grpc_endpoint.ip
            c_ep = info.client_endpoint if info.HasField("client_endpoint") and info.client_endpoint.ip else info.endpoint
            out.append(
                BattleNodeEntry(
                    node_id=int(info.node_id),
                    node_uuid=str(info.node_uuid),
                    grpc_endpoint=f"{host}:{int(info.grpc_endpoint.port)}",
                    physical_region=int(info.physical_region) or 1,
                    client_host=str(c_ep.ip),
                    client_port=int(c_ep.port),
                    client_ws_url=str(getattr(info, "client_ws_url", "")),
                    release_track=track,
                    admitting=True,
                )
            )
        return self.usable(out)


class PresenceProvider(TypingProtocol):
    async def get_presence(self, player_id: int) -> PlayerPresence: ...


class MemoryPresenceProvider:
    """测试与本地运行用的内存玩家在线/场景位置目录。"""

    def __init__(self) -> None:
        self._players: dict[int, PlayerPresence] = {}

    def set_presence(self, presence: PlayerPresence) -> None:
        self._players[presence.player_id] = presence

    async def get_presence(self, player_id: int) -> PlayerPresence:
        return self._players.get(player_id, PlayerPresence(player_id=player_id, online=False))


def select_battle_node(
    nodes: list[BattleNodeEntry],
    *,
    preferred_regions: list[int] = (),
    release_track: str = "stable",
) -> BattleNodeEntry | None:
    """按发布轨道与首选机房挑一台可用 Battle 节点；同机房随机看两台取负载低的，多个副本不会扎堆到同一台。"""
    eligible = [n for n in nodes if (n.release_track or "stable") == release_track and n.admitting]
    if not eligible:
        return None
    available = {n.physical_region for n in eligible}
    region = next((r for r in preferred_regions if r in available), min(available))
    in_region = [n for n in eligible if n.physical_region == region]
    return min(random.sample(in_region, min(2, len(in_region))), key=lambda n: (n.load, n.node_id))


def _check_table_fingerprints(mode: str, prepared: list[tuple[int, str, Message, str]]) -> tuple[str, int, bool]:
    """比对全员战斗配表指纹（off / warn / enforce）。返回 (统一指纹, 肇事者 player_id, 是否放行)。"""
    fps = [fp for _, _, _, fp in prepared if fp]
    if not fps:
        return "", 0, True
    counts = Counter(fps)
    if len(counts) == 1 and len(fps) == len(prepared):
        return fps[0], 0, True
    majority_fp = counts.most_common(1)[0][0]
    if mode == "off":
        return "", 0, True
    if mode == "warn":
        logger.warning("match gather table fingerprint mismatch under warn mode fps=%s", dict(counts))
        return "", 0, True
    # enforce 模式下找出首个与多数派不一致的玩家
    offender = next((pid for pid, _, _, fp in prepared if fp != majority_fp), prepared[0][0])
    return "", offender, False


def _is_battle_not_allocatable(exc: grpc.RpcError) -> bool:
    return exc.code() == grpc.StatusCode.UNAVAILABLE and BATTLE_NOT_ALLOCATABLE_MESSAGE in (exc.details() or "")


class GatherPipeline:
    """推进单局成局（MatchFormationRecord）的完整 Gather 开局管线。"""

    def __init__(
        self,
        protocol: Protocol,
        store: MatchStore,
        config: MatchConfig,
        rpc: EndpointCaller,
        presence: PresenceProvider,
        battle_nodes: BattleNodeResolver,
        *,
        on_tournament_profiles: Callable[[int, list[tuple[int, str, int, int, str]]], Awaitable[None]] | None = None,
        on_tournament_captains: Callable[[int, int], Awaitable[Iterable[int]]] | None = None,
        on_jianghu_duel_started: Callable[[int, Message], Awaitable[None]] | None = None,
        on_formation_settled: Callable[[Iterable[int]], Awaitable[None]] | None = None,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self.config = config
        self.rpc = rpc
        self.presence = presence
        self.battle_nodes = battle_nodes
        self.on_tournament_profiles = on_tournament_profiles
        self.on_tournament_captains = on_tournament_captains
        self.on_jianghu_duel_started = on_jianghu_duel_started
        self.on_formation_settled = on_formation_settled  # 参数是这一局的成员：给整队开战单收尾
        # (成局, 守旗阵守方) -> 每一方的战斗剧本
        self.resolve_team_scripts: Callable[[Message, list[int]], Awaitable[list[Message]]] | None = None
        self.on_battle_unreachable: Callable[[int], None] | None = None  # 建房没成、或恢复时问不到原战斗实例的局

    async def _cancel_prepared(self, battle_id: int, prepared: list[tuple[int, str]]) -> None:
        """发房前失败补偿：逐人向原备战端点发 CancelBattlePrepare（幂等）。"""
        for player_id, endpoint in prepared:
            if not endpoint:
                continue
            req = self.protocol.message("CancelBattlePrepareRequest", player_id=player_id, battle_id=battle_id)
            try:
                await self.rpc.call(endpoint, CANCEL_BATTLE_PREPARE_PATH, req.SerializeToString(deterministic=True), timeout=3.0)
            except Exception:
                logger.warning(
                    "match gather cancel prepare failed battle_id=%d player_id=%d endpoint=%s",
                    battle_id, player_id, endpoint, exc_info=True,
                )

    async def _destroy_battle(self, formation: Message, reason: str) -> bool:
        """向原目标 Battle 实例发 DestroyBattle 立墓碑；仅确认成功返回 True。"""
        try:
            await self._ask_battle(DESTROY_BATTLE_PATH, "DestroyBattleRequest", formation, reason=reason)
            return True
        except Exception:
            logger.warning(
                "match gather destroy battle failed battle_id=%d endpoint=%s reason=%s",
                int(formation.battle_id), formation.target_endpoint, reason, exc_info=True,
            )
            return False

    async def _ask_battle(self, path: str, request_type: str, formation: Message, **fields) -> bytes:
        """按这一局的原操作号问它的原战斗实例。"""
        request = self.protocol.message(
            request_type,
            battle_id=formation.battle_id,
            placement_operation_id=formation.operation_id,
            target_instance_id=formation.target_instance_id,
            **fields,
        )
        return await self.rpc.call(
            formation.target_endpoint, path, request.SerializeToString(deterministic=True), timeout=3.0
        )

    async def _creation_unknown(self, battle_id: int) -> bool:
        """建房结果不明：几秒后由恢复循环查证；战斗服要是崩了，取证循环会提前作废这一局。"""
        self._report_unreachable(battle_id)
        await self.store.mark_formation_unknown(battle_id)
        return False

    def _report_unreachable(self, battle_id: int) -> None:
        if self.on_battle_unreachable is not None:
            self.on_battle_unreachable(battle_id)

    async def query_creation(self, formation: Message) -> Message:
        """原战斗实例上这一局的房间在不在；连不上原样抛出。"""
        raw = await self._ask_battle(QUERY_BATTLE_CREATION_PATH, "QueryBattleCreationRequest", formation)
        return self.protocol.parse("QueryBattleCreationResponse", raw)

    async def confirm_no_room(self, formation: Message) -> Message:
        """先立拒收墓碑再查，返回查询结果：回 ABORTED 就是没有房间、以后也建不了。连不上原样抛出。

        墓碑没立成也照样查：原地址上换了实例的话战斗服拒收墓碑，要靠查询回的空实例号认出来。
        """
        tombstoned = await self._destroy_battle(formation, "global_match_abort_if_absent")
        answer = await self.query_creation(formation)
        if not tombstoned and answer.state == BATTLE_CREATION_ABORTED:
            answer.ClearField("state")  # 这次没立成墓碑，不能当「没有房间」的证据
        return answer

    async def run_formation(
        self,
        formation: Message,
        *,
        ai_defender_snapshots: tuple[Message, ...] = (),
        boss_weekly_affix_id: int = 0,
    ) -> bool:
        """同步执行一局成局的 Prepare -> Preflight -> SaveIntent -> CreateBattle 管线，返回有没有开成。"""
        return await self._drive(formation, self._open_battle(
            formation, ai_defender_snapshots=ai_defender_snapshots, boss_weekly_affix_id=boss_weekly_affix_id
        ))

    async def resume(self, formation: Message) -> bool:
        """接着走一局中断的成局（进程重启、建房结果不明）；调用方已经抢到它的工作租约。"""
        return await self._drive(formation, self._resume(formation))

    async def _drive(self, formation: Message, work: Awaitable[bool]) -> bool:
        """半路的意外（读库、读目录失败）不往外抛：成局停在原处，由恢复循环接着走。"""
        self.battle_nodes.started(formation.target_instance_id)
        try:
            opened = await work
        except Exception:
            logger.error("match gather interrupted battle_id=%d", int(formation.battle_id), exc_info=True)
            self._report_unreachable(int(formation.battle_id))
            opened = False
        finally:
            self.battle_nodes.finished(formation.target_instance_id)
        if self.on_formation_settled is not None:
            try:
                await self.on_formation_settled([int(m.player_id) for m in formation.members])
            except Exception:
                logger.error("match team launch not finished battle_id=%d", int(formation.battle_id), exc_info=True)
        return opened

    async def _resume(self, formation: Message) -> bool:
        battle_id = int(formation.battle_id)
        if int(formation.state) == FORMATION_STATE_PREPARING:
            if await self.store.now_ms() + self.config.prepare_deadline_sec * 1000 < formation.deadline_ms:
                return await self._open_battle(formation)  # 建房原件还没落库，备战按局号幂等，整条重走
            await self._cancel_prepared(battle_id, [(int(p.player_id), p.endpoint) for p in formation.prepared])
            await self.store.abort_formation_pre_persist(battle_id)
            return False
        try:
            answer = await self.query_creation(formation)
        except Exception:
            logger.warning("match resume cannot reach the battle battle_id=%d", battle_id, exc_info=True)
            return await self._creation_unknown(battle_id)
        if answer.target_instance_id != formation.target_instance_id:
            return await self._creation_unknown(battle_id)
        if answer.state == BATTLE_CREATION_PRESENT:
            if answer.adopted_outcome_protocol_version != 1:
                await self.store.mark_formation_unknown(battle_id)
                return False
            return await self._mark_created(formation, 1)
        if answer.state == BATTLE_CREATION_ABSENT:
            request = self.protocol.parse("CreateBattleRequest", formation.create_request)
            if await self.store.now_ms() < request.admit_before_ms:
                raw = await self.rpc.call(
                    formation.target_endpoint, CREATE_BATTLE_PATH, formation.create_request, timeout=5.0
                )
                created = self.protocol.parse("CreateBattleResponse", raw)
                if created.error_message.id == 0:
                    self.battle_nodes.observe_created(formation.target_instance_id, int(created.room_count))
                    return await self._mark_created(formation, int(created.adopted_outcome_protocol_version) or 1)
            answer = await self.confirm_no_room(formation)
        if answer.state == BATTLE_CREATION_ABORTED and answer.target_instance_id == formation.target_instance_id:
            await self._cancel_prepared(battle_id, [(int(p.player_id), p.endpoint) for p in formation.prepared])
            await self.store.commit_battle_abort(battle_id, COMPLETION_SOURCE_NO_ROOM_ABORT)
        return False

    async def _open_battle(
        self,
        formation: Message,
        *,
        ai_defender_snapshots: tuple[Message, ...] = (),
        boss_weekly_affix_id: int = 0,
    ) -> bool:
        battle_id = int(formation.battle_id)
        now_ms = await self.store.now_ms()
        deadline_ms = int(formation.deadline_ms)
        prepare_deadline_ms = min(
            max(int(formation.created_ms), now_ms) + self.config.prepare_deadline_sec * 1000,
            deadline_ms - 1000 if deadline_ms > now_ms + 2000 else now_ms + self.config.prepare_deadline_sec * 1000,
        )
        prepared_endpoints: list[tuple[int, str]] = []
        prepared_members: list[tuple[int, str, Message, str]] = []

        async def fail_pre_persist(reason: str, culprit: int = 0) -> bool:
            logger.info(
                "match gather pre-persist rollback battle_id=%d reason=%s culprit=%d",
                battle_id, reason, culprit,
            )
            await self._cancel_prepared(battle_id, prepared_endpoints)
            await self.store.abort_formation_pre_persist(battle_id, culprit)
            return False

        # 解码成局时冻结的可选上下文（锦标赛 V2/V3、自定义切磋规则、排位上下文、天墉生死状、残局坊、试炼誓约）。
        raw_ranked = bytes(getattr(formation, "ranked_context", b""))
        raw_tournament = bytes(getattr(formation, "tournament_context", b""))
        raw_custom_duel = bytes(getattr(formation, "custom_duel_rules", b""))
        raw_jianghu = bytes(getattr(formation, "jianghu_duel_context", b""))
        raw_tactical_puzzle = bytes(getattr(formation, "tactical_puzzle_context", b""))
        is_wuxing_tower = bool(getattr(formation, "is_wuxing_tower", False))
        trial_vow_mask = int(getattr(formation, "trial_vow_mask", 0))
        ranked_ctx = None
        tournament_ctx = None
        custom_duel_rules = None
        jianghu_ctx = None
        tactical_puzzle_ctx = None
        try:
            if raw_ranked:
                ranked_ctx = self.protocol.parse("RankedMatchContext", raw_ranked)
            if raw_tournament:
                tournament_ctx = self.protocol.parse("TournamentBattleContext", raw_tournament)
            if raw_custom_duel:
                custom_duel_rules = self.protocol.parse("CustomDuelRules", raw_custom_duel)
            if raw_jianghu:
                jianghu_ctx = self.protocol.parse("JianghuDuelBattleContext", raw_jianghu)
            if raw_tactical_puzzle:
                tactical_puzzle_ctx = self.protocol.parse("TacticalPuzzleBattleContext", raw_tactical_puzzle)
        except Exception:
            logger.error("match gather invalid frozen context battle_id=%d", battle_id, exc_info=True)
            return await fail_pre_persist("invalid_frozen_context", 0)

        if int(formation.mode) == MODE_GUILD_WAR_SIEGE and not ai_defender_snapshots:
            attacker_guild_id = self.protocol.parse(
                "BattleActivityContext", formation.activity_context
            ).guild_war.attacker_guild_id
            payload = await self.store.direct_battle_payload(DIRECT_KIND_GUILD_WAR, attacker_guild_id, battle_id)
            stored = self.protocol.parse("match.StartGuildWarBattleRequest", payload)
            ai_defender_snapshots = tuple(stored.ai_defender_snapshots)

        tournament_captains: set[int] = set()
        if tournament_ctx is not None and self.on_tournament_captains is not None:
            try:
                tournament_captains = set(
                    await self.on_tournament_captains(int(tournament_ctx.squad_a_id), int(tournament_ctx.squad_b_id))
                )
            except Exception:
                # 不带队长标记照样开得了战，可是战前禁选同票时队长说了不算，而谁都看不出来
                logger.error("match gather tournament captain lookup failed battle_id=%d", battle_id, exc_info=True)
                return await fail_pre_persist("tournament_captain_lookup", 0)

        # 天墉生死状把发起方队长放到最后冻结收快照：其余任意成员掉线/拒绝时绝不触发发起方扣银两或金帖暂扣。
        ordered_members = list(formation.members)
        jianghu_rule = None
        if jianghu_ctx is not None and int(jianghu_ctx.challenger_captain_id) > 0:
            from .jianghu import load_jianghu_rule

            jianghu_rule = load_jianghu_rule()
            cap_id = int(jianghu_ctx.challenger_captain_id)
            cap_idx = next((idx for idx, m in enumerate(ordered_members) if int(m.player_id) == cap_id), -1)
            if 0 <= cap_idx < len(ordered_members) - 1:
                ordered_members.append(ordered_members.pop(cap_idx))

        # 1. 逐参与者 PrepareBattle 收快照
        for member in ordered_members:
            pid = int(member.player_id)
            try:
                pres = await self.presence.get_presence(pid)
            except Exception:
                logger.warning("match gather presence unavailable battle_id=%d player_id=%d", battle_id, pid, exc_info=True)
                return await fail_pre_persist("presence_unavailable", 0)
            if not pres.scene_grpc_endpoint:
                return await fail_pre_persist("no_location", pid)
            endpoint = pres.scene_grpc_endpoint
            await self.store.mark_formation_prepared(battle_id, pid, endpoint)
            req = self.protocol.message(
                "PrepareBattleRequest",
                player_id=pid,
                battle_id=battle_id,
                battle_node_id=int(formation.target_node_id),
                deadline_ms=deadline_ms,
                prepare_deadline_ms=prepare_deadline_ms,
                battle_config_id=int(formation.config_id),
                match_mode=int(formation.mode),
                is_wuxing_tower=is_wuxing_tower,
            )
            if formation.activity_context:
                req.activity_context.CopyFrom(
                    self.protocol.parse("BattleActivityContext", formation.activity_context)
                )
            if ranked_ctx is not None:
                req.ranked_context.CopyFrom(ranked_ctx)
            if custom_duel_rules is not None:
                req.custom_duel_rules.CopyFrom(custom_duel_rules)
            if jianghu_ctx is not None and pid == int(jianghu_ctx.challenger_captain_id):
                req.jianghu_duel_fee.CopyFrom(
                    self.protocol.message(
                        "JianghuDuelPrepareFee",
                        duel_invite_id=int(jianghu_ctx.duel_invite_id),
                        writ_tier=int(jianghu_ctx.writ_tier),
                        item_config_id=jianghu_rule.gold_writ_item_id if jianghu_rule is not None else 3415,
                        silver_cost=jianghu_rule.silver_writ_cost if jianghu_rule is not None else 500,
                    )
                )
            try:
                raw_resp = await self.rpc.call(
                    endpoint, PREPARE_BATTLE_PATH, req.SerializeToString(deterministic=True), timeout=3.0
                )
                resp = self.protocol.parse("PrepareBattleResponse", raw_resp)
            except Exception:
                logger.warning("match gather prepare rpc failed battle_id=%d player_id=%d", battle_id, pid, exc_info=True)
                # 未知结果不定罪，避免无辜者被踢出队
                prepared_endpoints.append((pid, endpoint))
                return await fail_pre_persist("prepare_rpc_error", 0)
            err_id = int(resp.error_message.id)
            if err_id != 0:
                culprit = 0 if err_id == ERR_UNAVAILABLE else pid
                return await fail_pre_persist(f"prepare_rejected_{err_id}", culprit)
            prepared_endpoints.append((pid, endpoint))
            if resp.snapshot.player_id != pid:
                # 玩家号对不上的快照进了原件，名单与成局成员不符，终局永远裁决不了。这是场景的协议异常，不定罪。
                logger.error("match gather snapshot belongs to another player battle_id=%d player_id=%d got=%d",
                             battle_id, pid, resp.snapshot.player_id)
                return await fail_pre_persist("snapshot_player_mismatch", 0)
            snap = self.protocol.message("BattlePlayerSnapshot")
            snap.CopyFrom(resp.snapshot)
            snap.team_index = int(member.team_index)
            if pid in tournament_captains:
                snap.is_team_captain = True
            # 无条件按会话目录覆盖未成年人截止时刻（0 = 成年人不限），防止 scene 快照越权伪造。
            if "minor_play_deadline_ms" in snap.DESCRIPTOR.fields_by_name:
                snap.minor_play_deadline_ms = int(getattr(pres, "minor_play_deadline_ms", 0))
            if not _stamp_offline_hosting(
                snap, pres, int(formation.mode), int(formation.config_id), self.config.offline_hosted_pvp,
            ):
                return await fail_pre_persist("offline_hosted_not_allowed", pid)
            prepared_members.append((pid, endpoint, snap, resp.table_fingerprint or snap.table_fingerprint))

        # 锦标赛 V3 模块 F：建房阶段顺手回填参战成员真实角色外观快照（最佳努力，不阻塞建房）。
        if tournament_ctx is not None and self.on_tournament_profiles is not None:
            try:
                profiles = [
                    (
                        pid,
                        str(getattr(snap, "player_name", "")),
                        int(getattr(snap, "class_id", 0)),
                        int(getattr(snap, "gender", 0)),
                        str(getattr(snap, "appearance_id", "")),
                    )
                    for pid, _, snap, _ in prepared_members
                ]
                await self.on_tournament_profiles(int(tournament_ctx.season_id), profiles)
            except Exception:
                logger.warning("match gather tournament profile backfill failed battle_id=%d", battle_id, exc_info=True)

        # 2. 校验配表指纹一致性
        table_fp, offender, fp_ok = _check_table_fingerprints(self.config.table_fingerprint_mode, prepared_members)
        if not fp_ok:
            return await fail_pre_persist("fingerprint_mismatch", offender)

        # 3. BattleNode.QueryBattleCreation 预检（确认 v1 终局协议与可分配状态）
        try:
            pf_resp = await self.query_creation(formation)
        except Exception:
            logger.warning("match gather preflight failed battle_id=%d endpoint=%s", battle_id, formation.target_endpoint, exc_info=True)
            self.battle_nodes.mark_unavailable(formation.target_instance_id)
            return await fail_pre_persist("preflight_rpc_error", 0)
        if not pf_resp.target_instance_id:
            self.battle_nodes.mark_gone(formation.target_instance_id)
            return await fail_pre_persist("battle_instance_replaced", 0)
        if (
            pf_resp.target_instance_id != formation.target_instance_id
            or pf_resp.supported_outcome_protocol_version != 1
            or pf_resp.state != BATTLE_CREATION_ABSENT
            or pf_resp.rejects_new_battles
        ):
            self.battle_nodes.mark_unavailable(formation.target_instance_id)
            return await fail_pre_persist("preflight_rejected", 0)

        # 4. 构造并持久化确定性 CreateBattleRequest
        now_ms = await self.store.now_ms()
        created_at_ms = max(now_ms, int(formation.created_ms))
        has_activity = bool(formation.activity_context)
        activity_msg = (
            self.protocol.parse("BattleActivityContext", bytes(formation.activity_context))
            if has_activity
            else None
        )
        is_guild_war_activity = (
            activity_msg is not None and int(getattr(activity_msg, "kind", 0)) == BATTLE_ACTIVITY_KIND_GUILD_WAR
        )
        allow_public_spectate = bool(custom_duel_rules.allow_public_spectate) if custom_duel_rules is not None else False
        ranked_public_spectate = (
            ranked_ctx is not None
            and not bool(getattr(ranked_ctx, "use_free_preset", False))
            and bool(getattr(ranked_ctx, "allow_public_spectate", False))
        )
        trial_ctx = None
        if not is_wuxing_tower and tactical_puzzle_ctx is None:
            trial_ctx = build_trial_battle_context(
                self.protocol,
                int(formation.mode),
                int(formation.config_id),
                vow_mask=trial_vow_mask,
                has_activity_context=has_activity,
                ranked_season_id=int(ranked_ctx.season_id) if ranked_ctx is not None else 0,
                now_ms=created_at_ms,
            )
        trial_entry_id = int(trial_ctx.journal_entry_id) if trial_ctx is not None else 0
        battle_seed = (
            deterministic_puzzle_seed(int(tactical_puzzle_ctx.puzzle_id), int(tactical_puzzle_ctx.spec_revision))
            if tactical_puzzle_ctx is not None
            else (secrets.randbits(64) or 1)
        )
        puzzle_author_verify = bool(tactical_puzzle_ctx.is_author_verify) if tactical_puzzle_ctx is not None else False
        spectate_visibility = spectate_visibility_for(
            int(formation.mode),
            has_activity,
            allow_public_spectate=allow_public_spectate,
            ranked_public_spectate=ranked_public_spectate,
            is_guild_war_activity=is_guild_war_activity,
        )
        fighters = [snap for _, _, snap, _ in prepared_members]
        guards = garrison_defender_snapshots(ai_defender_snapshots, fighters[0])
        fighters += guards
        spectate_chat_enabled = spectate_chat_enabled_for_battle(
            self.config.spectate_chat,
            int(formation.mode),
            spectate_visibility,
            activity_msg,
            fighters,
        )
        create_req = self.protocol.message(
            "CreateBattleRequest",
            battle_id=battle_id,
            battle_config_id=int(formation.config_id),
            seed=battle_seed,
            match_mode=int(formation.mode),
            created_at_ms=created_at_ms,
            deadline_ms=deadline_ms,
            table_fingerprint=table_fp,
            required_physical_region=int(formation.physical_region),
            placement_operation_id=formation.operation_id,
            target_instance_id=formation.target_instance_id,
            admit_before_ms=prepare_deadline_ms,
            outcome_protocol_version=1,
            spectate_visibility=spectate_visibility,
            record_replay=record_replay_for(
                int(formation.mode),
                trial_journal_entry_id=trial_entry_id,
                tactical_puzzle_author_verify=puzzle_author_verify,
            ),
        )
        if "spectate_chat_enabled" in create_req.DESCRIPTOR.fields_by_name:
            create_req.spectate_chat_enabled = spectate_chat_enabled
        if activity_msg is not None:
            create_req.activity_context.CopyFrom(activity_msg)
        if ranked_ctx is not None:
            create_req.ranked_context.CopyFrom(ranked_ctx)
        if trial_ctx is not None:
            create_req.trial_context.CopyFrom(trial_ctx)
        if tournament_ctx is not None:
            create_req.tournament_context.CopyFrom(tournament_ctx)
        if custom_duel_rules is not None:
            create_req.custom_duel_rules.CopyFrom(custom_duel_rules)
        if jianghu_ctx is not None:
            create_req.jianghu_duel_context.CopyFrom(jianghu_ctx)
        if tactical_puzzle_ctx is not None:
            create_req.tactical_puzzle_context.CopyFrom(tactical_puzzle_ctx)
        effective_boss_affix = int(boss_weekly_affix_id) or int(getattr(formation, "boss_weekly_affix_id", 0))
        if effective_boss_affix:
            create_req.boss_weekly_affix_id = effective_boss_affix
        create_req.players.extend(fighters)
        if self.resolve_team_scripts is not None and not (ranked_ctx is not None and ranked_ctx.use_free_preset):
            create_req.team_scripts.extend(
                await self.resolve_team_scripts(formation, [int(guard.player_id) for guard in guards])
            )

        create_bytes = create_req.SerializeToString(deterministic=True)
        try:
            formation = await self.store.save_formation_intent(battle_id, create_bytes, formation.target_instance_id)
        except (UnterminableOriginalError, StoreUnavailableError) as exc:
            logger.error("match gather intent persist rejected battle_id=%d err=%s", battle_id, exc)
            return await fail_pre_persist("intent_unterminable", 0)

        # 5. 调用 BattleNode.CreateBattle
        try:
            raw_create = await self.rpc.call(
                formation.target_endpoint, CREATE_BATTLE_PATH, create_bytes, timeout=5.0
            )
            create_resp = self.protocol.parse("CreateBattleResponse", raw_create)
        except grpc.RpcError as exc:
            if _is_battle_not_allocatable(exc):
                logger.warning(
                    "match gather battle_not_allocatable battle_id=%d instance=%s",
                    battle_id, formation.target_instance_id,
                )
                self.battle_nodes.mark_unavailable(formation.target_instance_id)
                await self._destroy_battle(formation, BATTLE_NOT_ALLOCATABLE_MESSAGE)
                await self._cancel_prepared(battle_id, prepared_endpoints)
                await self.store.abort_formation_pre_persist(battle_id, 0)
                return False
            # 落库后 Create 传输失败：结果未知，标记 UNKNOWN，禁止盲目取消或释票
            logger.error("match gather create battle outcome unknown battle_id=%d code=%s", battle_id, exc.code())
            return await self._creation_unknown(battle_id)
        except Exception:
            logger.error("match gather create battle unexpected error battle_id=%d", battle_id, exc_info=True)
            return await self._creation_unknown(battle_id)

        if int(create_resp.error_message.id) != 0:
            logger.warning(
                "match gather create battle rejected battle_id=%d err_id=%d",
                battle_id, int(create_resp.error_message.id),
            )
            await self._destroy_battle(formation, f"create_rejected_{int(create_resp.error_message.id)}")
            await self._cancel_prepared(battle_id, prepared_endpoints)
            await self.store.abort_formation_pre_persist(battle_id, 0)
            return False

        self.battle_nodes.observe_created(formation.target_instance_id, int(create_resp.room_count))
        await self._mark_created(formation, int(create_resp.adopted_outcome_protocol_version) or 1)
        if tournament_ctx is not None and not tournament_ctx.is_warmup:
            try:
                await self.store.set_formation_featured(battle_id, True)  # 正式赛在观战列表里置顶
            except Exception:
                logger.warning("match gather tournament featured mark failed battle_id=%d", battle_id, exc_info=True)
        if jianghu_ctx is not None and self.on_jianghu_duel_started is not None:
            try:
                await self.on_jianghu_duel_started(battle_id, jianghu_ctx)
            except Exception:
                logger.warning("match gather jianghu duel start notice failed battle_id=%d", battle_id, exc_info=True)
        logger.info(
            "match gather battle created battle_id=%d mode=%d node_id=%d room_count=%d",
            battle_id, int(formation.mode), int(formation.target_node_id), int(create_resp.room_count),
        )
        return True

    async def _mark_created(self, formation: Message, adopted_version: int) -> bool:
        await self.store.mark_formation_created(int(formation.battle_id), adopted_version)
        return True


class Matchmaker:
    """按池撮合循环：单排票与整队一起凑局，凑成的派发给 GatherPipeline。"""

    def __init__(
        self,
        protocol: Protocol,
        store: MatchStore,
        config: MatchConfig,
        gather: GatherPipeline,
        battle_nodes: BattleNodeResolver,
        *,
        withdraw_team: Callable[[Message, int, int], Awaitable[None]] | None = None,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self.config = config
        self.gather = gather
        self.battle_nodes = battle_nodes
        self.withdraw_team = withdraw_team  # (整队开战单, 原因码, 肇事者)
        self._running: set[asyncio.Task] = set()

    def _policy(self, mode: int, team_size: int) -> PoolPolicy | None:
        size = max(1, min(team_size or 1, MAX_TEAM_SIZE))
        ranked = RankedRuleConfig.from_config_tables()
        group_of = zone_group_of(_default_config_tables())
        if mode in (MODE_PVP_TEAM, MODE_SKILL_CLONE):
            return PoolPolicy(
                size * 2, sides=True, rated=mode == MODE_PVP_TEAM, group_of=group_of,
                tolerance_centi=lambda wait_ms: ranked_spread_points(wait_ms // 1000, ranked) * 100,
            )
        target = {
            MODE_PVE_SOLO: 1, MODE_PVE_TEAM: size, MODE_1V1: 2, MODE_5V5: MAX_TEAM_SIZE * 2, MODE_POLARITY_5V5: MAX_TEAM_SIZE * 2,
        }.get(mode)
        if target is None:
            return None
        return PoolPolicy(target, rated=is_rated_mode(mode), group_of=group_of, tolerance_centi=rating_tolerance_centi)

    def _group_release_track(self, tickets: list[Message]) -> str:
        """全员探测轨道均为 canary 才放 canary battle，其余一律放 stable（灰度隔离契约）。"""
        tracks = [self._profile(tk).release_track or "stable" for tk in tickets]
        return "canary" if (tracks and all(t == "canary" for t in tracks)) else "stable"

    def _profile(self, ticket: Message) -> Message:
        return self.protocol.parse("match.MatchNetworkProfile", bytes(ticket.network_profile))

    def _unit(self, tickets: list[Message], unit_id: int, enqueued_ms: int, now_ms: int, regions: set[int]) -> PoolUnit:
        rtt: dict[int, int] | None = None
        preferred: set[int] = set()
        for tk in tickets:
            if tk.network_profile:
                profile = self._profile(tk)
                delays = probe_latencies(profile, now_ms, self.config.hard_latency_ms)
                preferred.add(preferred_region(profile, now_ms))
            else:  # 没开区域探测的部署：哪个机房都去得，不等跨机房
                delays = dict.fromkeys(regions, 0)
                preferred.add(int(tk.pool_region) or min(regions))
            rtt = delays if rtt is None else {r: max(rtt[r], delays[r]) for r in rtt.keys() & delays.keys()}
        return PoolUnit(
            id=unit_id,
            players=tuple(int(tk.player_id) for tk in tickets),
            zones=tuple(int(tk.zone_id) for tk in tickets),
            enqueued_ms=enqueued_ms,
            wait_ms=min(max(0, now_ms - int(tk.enqueued_ms)) for tk in tickets),
            preferred=preferred.pop() if len(preferred) == 1 else 0,
            rtt=rtt or {},
            rating_centi=unit_rating([int(tk.rating_centi) for tk in tickets]),
        )

    async def run_once(self) -> list[int]:
        """执行一轮撮合并等这一轮成的局都走完开局管线，返回它们的 battle_id。"""
        formations = await self._match_round()
        await asyncio.gather(*(self.gather.run_formation(f) for f in formations))
        return [int(f.battle_id) for f in formations]

    async def _match_round(self) -> list[Message]:
        tracks = {track: await self.battle_nodes.list_nodes(release_track=track) for track in ("stable", "canary")}
        regions = {node.physical_region for nodes in tracks.values() for node in nodes}
        now_ms = await self.store.now_ms()
        formed: list[Message] = []
        pools, complete = await self.store.list_queue_pools()
        if not complete:
            pools = sorted({*pools, *queue_pools()})
        owned = await self.store.owned_work(MATCH_POOL)
        metrics.POOL_OWNED.set(WORK_SHARDS if owned is None else len(owned), role="pool")
        for mode, config_id, team_size in pools:
            pool = (mode, config_id, team_size)
            policy = self._policy(mode, team_size)
            if policy is None or not owns(owned, pool_shard(pool)):
                continue
            units: list[tuple[list[Message], Message | None]] = [
                ([tk], None) for tk in await self.store.list_queued_tickets(pool, limit=POOL_PAGE)
            ]
            for launch, tickets in await self.store.list_queued_team_units(pool, limit=POOL_TEAM_PAGE):
                if len(tickets) < int(launch.member_count) or any(
                    int(tk.state) != TICKET_STATE_QUEUED or int(tk.expires_ms) <= now_ms for tk in tickets
                ):
                    # 有人的票已经终止或过期，这支队伍凑不成局了：整单撤出，不能一直占着队伍
                    await self._withdraw(launch, ERR_TEAM_MEMBER_NOT_READY)
                elif all(ticket_matchable(tk, now_ms) for tk in tickets):
                    units.append((tickets, launch))
            if not regions:  # 没有可用的战斗节点：上面的到期撤单照做，只是不成局
                continue
            inputs = [
                self._unit(
                    tickets, int(launch.actor_id) if launch is not None else int(tickets[0].player_id),
                    int((launch if launch is not None else tickets[0]).enqueued_ms), now_ms, regions,
                )
                for tickets, launch in units
            ]
            for group in form_groups(inputs, regions, policy):
                formation = await self._claim(pool, group, [units[i] for i in group.units], tracks)
                if formation is not None:
                    formed.append(formation)
        return formed

    async def _claim(
        self, pool: tuple[int, int, int], group: PoolGroup, units: list[tuple[list[Message], Message | None]],
        tracks: dict[str, list[BattleNodeEntry]],
    ) -> Message | None:
        launches = [(launch, tickets) for tickets, launch in units if launch is not None]
        mode, config_id, _ = pool
        if not all([await self._still_together(launch, tickets) for launch, tickets in launches]):
            metrics.pool_claim(mode, group, "party_ended")
            return None
        tickets = [tk for unit, _ in units for tk in unit]
        track = self._group_release_track(tickets)
        node = None
        for candidate in dict.fromkeys((track, "stable")):  # 灰度组没有灰度节点可用时落到 stable
            in_region = [n for n in tracks[candidate] if n.physical_region == group.region]
            node = node or select_battle_node(in_region, preferred_regions=[group.region], release_track=candidate)
        if node is None:
            metrics.pool_claim(mode, group, "no_node")
            return None
        if group.sides:
            sides = [side for (unit, _), side in zip(units, group.sides) for _ in unit]
        elif mode in (MODE_5V5, MODE_POLARITY_5V5):
            sides = balanced_sides([int(tk.rating_centi) for tk in tickets])
        elif mode == MODE_1V1:
            sides = [0, 1]
        else:
            sides = [0] * len(tickets)
        captains = {int(launch.actor_id) for launch, _ in launches}
        try:
            formation = await self.store.claim_formation(
                mode=mode,
                config_id=config_id,
                members=[
                    (int(tk.player_id), tk.ticket, side, int(tk.player_id) in captains) for tk, side in zip(tickets, sides)
                ],
                physical_region=node.physical_region,
                target_node_id=node.node_id,
                target_instance_id=node.node_uuid,
                target_endpoint=node.grpc_endpoint,
                release_track=node.release_track or "stable",
                battle_deadline_ms=self.config.battle_deadline_sec * 1000,
                requeue_on_failure=True,
                team_launch_keys=[
                    (int(launch.actor_id), int(launch.request_high), int(launch.request_low)) for launch, _ in launches
                ],
            )
        except (StoreUnavailableError, MatchBusinessError) as exc:
            # 读页之后有人撤了票、赛季刚停招：这一组作废，其余的人下一轮再凑
            metrics.pool_claim(mode, group, "conflict")
            logger.info("match group not claimed pool=%s players=%d err=%s", pool, len(tickets), exc)
            return None
        metrics.pool_claim(mode, group, "committed")
        return formation

    async def _still_together(self, launch: Message, tickets: list[Message]) -> bool:
        """成局前再看一眼整队：有人已经离线就整队撤出。读不到在线状态不算离线，下一轮再看。"""
        for tk in tickets:
            presence = await self.gather.presence.get_presence(int(tk.player_id))
            if not (presence.online or presence.hosted or presence.reconnecting):
                await self._withdraw(launch, ERR_TEAM_MEMBER_OFFLINE, int(tk.player_id))
                return False
        return True

    async def _withdraw(self, launch: Message, tip_code: int, culprit_player_id: int = 0) -> None:
        if self.withdraw_team is not None:
            await self.withdraw_team(launch, tip_code, culprit_player_id)
            return
        key = (int(launch.actor_id), int(launch.request_high), int(launch.request_low))
        await self.store.withdraw_team_launch(key, tip_code, culprit_player_id)

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                if len(self._running) >= MAX_RUNNING_GATHERS:
                    metrics.pool_claim(0, None, "no_slot")
                else:
                    started = time.monotonic()
                    formations = await self._match_round()
                    metrics.POOL_ROUND_SECONDS.observe(time.monotonic() - started)
                    for formation in formations:
                        task = asyncio.create_task(
                            self.gather.run_formation(formation), name=f"match-gather-{formation.battle_id}"
                        )
                        self._running.add(task)
                        task.add_done_callback(self._running.discard)
            except Exception:
                logger.error("matchmaker loop round failed", exc_info=True)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.config.matcher_interval_sec)
            except TimeoutError:
                pass
        # 停机：已经成局的走完开局管线再退，剩下的由别的副本或重启后的恢复循环接着走
        await asyncio.gather(*self._running, return_exceptions=True)


# shortcut: 每个池一轮只看排在最前的一页，同一池里长期有上千人互相凑不成时要改成带游标翻页
POOL_PAGE = 512
POOL_TEAM_PAGE = 64
MAX_RUNNING_GATHERS = 256

RATING_TOLERANCE_BASE = 100
RATING_TOLERANCE_STEP_SEC = 5
RATING_TOLERANCE_STEP = 100
RATING_TOLERANCE_MAX = 1000
RATING_UNLIMITED_AFTER_SEC = 90


def rating_tolerance_centi(wait_ms: int) -> float:
    """计分单排允许的评分极差：起步 100 分，每多等 5 秒放宽 100，最多 1000；等满 90 秒不限。"""
    wait_sec = wait_ms // 1000
    if wait_sec >= RATING_UNLIMITED_AFTER_SEC:
        return math.inf
    steps = wait_sec // RATING_TOLERANCE_STEP_SEC
    return min(RATING_TOLERANCE_MAX, RATING_TOLERANCE_BASE + steps * RATING_TOLERANCE_STEP) * 100


@lru_cache(maxsize=4)
def zone_group_of(tables: ConfigTables | None) -> Callable[[int], int]:
    """区所在的大区；不在任何一段里的区没有大区，返回 0。"""
    rows = tables["ZoneGroup"].rows() if tables is not None and "ZoneGroup" in tables.tables else ()
    spans = [(int(row.zone_begin), int(row.zone_end), int(row.group_id)) for row in rows]
    return lambda zone: next((group for begin, end, group in spans if begin <= zone <= end), 0)
