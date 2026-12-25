"""match gRPC 服务层：match.MatchService、match.MatchInternal 与 rolefence.RoleFenceParticipant。

并与 TeamGrpcService 聚合为单一 gRPC 服务表（MatchServer），挂载全部 5 组服务到同一端口。
"""

from __future__ import annotations

import asyncio
import functools
import logging
import socket
import time
import uuid
from collections.abc import Awaitable, Callable, Iterable

import grpc
from google.protobuf.message import Message

from ..dualcontrol import ApprovalInvalidError, ApprovalMissingError, validate_admin_approval
from ..login.caller_auth import AuthError, CallerVerifier
from ..protocol import Protocol
from .battle_scripts import REVIEW_REJECT_DENIED, BattleScriptManager
from .config import MatchConfig
from .errors import (
    ActivityOutsideWindowError,
    BattleOutcomeOriginalError,
    DirectIntentConflictError,
    DirectMemberNotReadyError,
    DirectMemberOccupiedError,
    ERR_INVALID_PARAMETER,
    ERR_MATCH_ALREADY_QUEUED,
    ERR_MATCH_CHALLENGE_EXPIRED,
    ERR_MATCH_CHALLENGE_SELF,
    ERR_MATCH_CHALLENGE_SELF_BUSY,
    ERR_MATCH_CHALLENGE_TARGET_BUSY,
    ERR_MATCH_CHALLENGE_TARGET_OFFLINE,
    ERR_MATCH_IN_BATTLE,
    ERR_MATCH_INTERNAL,
    ERR_MATCH_MODE_NOT_OPEN,
    ERR_MATCH_NOT_IN_SCENE,
    ERR_MATCH_NO_REGION_WITHIN_LATENCY,
    ERR_MATCH_PROBE_REQUIRED,
    ERR_MATCH_RANKED_PRESET_INVALID,
    ERR_MATCH_TEAM_SIZE_NOT_CONFIGURED,
    InvalidRoleFenceStateError,
    MatchBusinessError,
    OriginalRoleError,
    StoreUnavailableError,
    set_tip,
)
from .gather import (
    BattleNodeResolver,
    GatherPipeline,
    Matchmaker,
    PresenceProvider,
    dungeon_boss_trial_kind,
    select_battle_node,
)
from .model import (
    ACTIVITY_BATTLE_REJECT_INTERNAL,
    ACTIVITY_BATTLE_REJECT_INVALID_ARGUMENT,
    ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE,
    ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY,
    ACTIVITY_BATTLE_REJECT_MEMBER_OFFLINE,
    ACTIVITY_BATTLE_REJECT_OUTSIDE_WINDOW,
    BATTLE_ACTIVITY_KIND_GUILD_WAR,
    COMPLETION_SOURCE_MANUAL_ABORT,
    DIRECT_KIND_FESTIVAL_BEAST,
    DIRECT_KIND_GUILD_TRIAL,
    DIRECT_KIND_GUILD_WAR,
    DIRECT_KIND_JIANGHU_DUEL,
    DIRECT_KIND_PLAYER,
    DIRECT_KIND_TACTICAL_PUZZLE,
    FORMATION_STATE_ABORTED,
    MAX_OPERATOR_BYTES,
    MAX_PROBE_REGIONS,
    MAX_REASON_BYTES,
    MAX_TEAM_SIZE,
    MODE_GUILD_WAR_PVP,
    MODE_GUILD_WAR_SIEGE,
    MODE_JIANGHU_DUEL,
    MODE_PVE_SOLO,
    MODE_PVE_TEAM,
    MODE_PVP_CHALLENGE,
    MODE_PVP_TEAM,
    MODE_SEASON_TOURNAMENT,
    MODE_SKILL_CLONE,
    OUTCOME_DECISION_ABORT,
    OUTCOME_DECISION_COMPLETE,
    OUTCOME_DECISION_UNKNOWN,
    PROBE_GRANT_DOMAIN,
    PROBE_RECEIPT_DOMAIN,
    QUEUE_STATE_ENTERING,
    QUEUE_STATE_MATCHED,
    QUEUE_STATE_NOT_QUEUED,
    QUEUE_STATE_QUEUED,
    QUEUE_STATE_READY,
    ROLE_BLOCKER_SETTLEMENT,
    ROLE_BLOCKER_SPECTATOR,
    ROLE_BLOCKER_TICKET,
    TICKET_STATE_FORMING,
    TICKET_STATE_QUEUED,
    TICKET_STATE_READY,
    CallerIdentity,
    DirectBattleStart,
    authenticate_gate_caller,
    has_custom_duel_rules,
    has_session_metadata,
    is_offline_hosted_presence,
    is_valid_uuid,
    offline_hosted_allowed,
    preferred_region,
    probe_latencies,
    session_binding,
    session_superseded,
    sign_internal_reply,
    sign_probe_message,
    uuid_to_pair,
    valid_operator_text,
    valid_trial_vow_mask,
    validate_custom_duel_rules,
    verify_internal_hmac,
    verify_probe_message,
)
from .jianghu import JianghuManager
from .metrics import ADMIN_UNAPPROVED
from .outbox import OutcomeOutboxWorker
from .play_modes import FIXED_SIZES, SIZED_MODES, open_team_sizes
from .player_teams import player_team_handlers
from .ranked import RankedManager, _default_config_tables, fair_ranked_context, ranked_spread_points
from .ranked_ledger import apply_rated_result, is_featured_replay
from .ranked_rollover import RankedRollover
from .rating import RankOutboxPublisher
from .recovery import FormationRecovery
from .retention import MatchRetention
from .spectate import SpectateManager
from .spectate_chat import SpectateChatManager
from .store import MatchStore, StrandedFormationEntry, TeamMutationOutcome
from .tactical_puzzle import WORKSHOP_DUNGEON_ID, TacticalPuzzleManager
from .team_service import NullTeamNotifier, TeamGrpcService, TeamNotifier
from .tournament import TournamentManager
from .tournament_launch import LaunchSpec
from .trial_cards import TrialChallengeCardManager, supports_trial_vows

logger = logging.getLogger(__name__)

SERVICE_MATCH = "match.MatchService"
SERVICE_MATCH_INTERNAL = "match.MatchInternal"
SERVICE_ROLE_FENCE = "rolefence.RoleFenceParticipant"
CODE = grpc.StatusCode

MSG_NOTIFY_CHALLENGE_RESULT = 154
MSG_NOTIFY_CHALLENGE_INVITE = 156

QUEUE_STATUS_RETRY_MS = 3000  # 客户端隔多久再问一次排队状态

# 「不服再战」：终局后 10 分钟内可发，邀请只挂 15 秒
RANKED_REMATCH_WINDOW_MS = 10 * 60 * 1000
RANKED_REMATCH_TTL_SEC = 15


class MatchGrpcService:
    """承载 MatchService、MatchInternal 与 RoleFenceParticipant 三组 gRPC 服务。"""

    def __init__(
        self,
        protocol: Protocol,
        store: MatchStore,
        config: MatchConfig,
        *,
        gate_verifier: CallerVerifier | None,
        presence: PresenceProvider,
        battle_nodes: BattleNodeResolver,
        gather: GatherPipeline,
        spectate: SpectateManager,
        battle_scripts: BattleScriptManager | None = None,
        ranked: RankedManager | None = None,
        tournament: TournamentManager | None = None,
        jianghu: JianghuManager | None = None,
        trial_cards: TrialChallengeCardManager | None = None,
        tactical_puzzles: TacticalPuzzleManager | None = None,
        spectate_chat: SpectateChatManager | None = None,
        outbox: OutcomeOutboxWorker | None = None,
        notifier: TeamNotifier | None = None,
        inline_gather: bool = False,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self.config = config
        self._gate_verifier = gate_verifier
        self.presence = presence
        self.battle_nodes = battle_nodes
        self.gather = gather
        self.spectate = spectate
        self.outbox = outbox
        self._inline_gather = inline_gather
        self._clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self.battle_scripts = battle_scripts if battle_scripts is not None else BattleScriptManager(protocol, store)
        self.ranked = ranked if ranked is not None else RankedManager(protocol, store, clock_ms=self._clock_ms)
        self.tournament = (
            tournament
            if tournament is not None
            else TournamentManager(
                protocol,
                store,
                presence=presence,
                hard_latency_ms=config.hard_latency_ms,
                probe_required=config.require_network_probe,
                clock_ms=self._clock_ms,
            )
        )
        if self.tournament.launcher is None:
            self.tournament.launcher = self._launch_tournament_formation
        self.jianghu = (
            jianghu
            if jianghu is not None
            else JianghuManager(protocol, store, presence, clock_ms=self._clock_ms)
        )
        if self.jianghu.battle_launcher is None:
            self.jianghu.battle_launcher = self._launch_jianghu_duel_formation
        self.notifier = notifier or NullTeamNotifier()
        # 队员撤了整队的排队之后把变更推给全队，(撤单的人, 变更)；由 MatchServer 接到组队服务
        self.publish_team_outcome: Callable[[int, TeamMutationOutcome], Awaitable[None]] | None = None
        if self.jianghu.push_sender is None:
            self.jianghu.push_sender = self.notifier.push_to_player
        self.trial_cards = trial_cards if trial_cards is not None else TrialChallengeCardManager(protocol, store)
        self.tactical_puzzles = (
            tactical_puzzles
            if tactical_puzzles is not None
            else TacticalPuzzleManager(
                protocol,
                store,
                ranked=self.ranked,
                author_name_lookup=self._lookup_player_display_name,
                content_guard=self.tournament.content_guard,
                clock_ms=self._clock_ms,
            )
        )
        if self.outbox is not None and self.outbox.apply_result is None:
            self.outbox.apply_result = self.apply_battle_result
        if self.tactical_puzzles.battle_launcher is None:
            self.tactical_puzzles.battle_launcher = self._launch_tactical_puzzle_formation
        self.spectate_chat = (
            spectate_chat
            if spectate_chat is not None
            else SpectateChatManager(
                protocol,
                store,
                config.spectate_chat,
                display_name_lookup=self._lookup_player_display_name,
                clock_ms=self._clock_ms,
            )
        )
        if getattr(self.spectate, "on_battle_forgotten", None) is None:
            # 放进独立任务：Redis 抖动不能拖慢终局回执
            self.spectate.on_battle_forgotten = lambda battle_id: self._spawn(
                self.spectate_chat.mark_battle_ended(battle_id), name=f"close-spectate-chat-{battle_id}"
            )
        if self.tournament.load_spectate_room is None:
            self.tournament.load_spectate_room = self.spectate_chat.load_room
        if self.gather.on_tournament_profiles is None:
            self.gather.on_tournament_profiles = self.tournament.authority.sync_member_profiles
        if getattr(self.gather, "on_tournament_captains", None) is None:
            self.gather.on_tournament_captains = self.tournament.authority.squad_captains
        if getattr(self.gather, "on_jianghu_duel_started", None) is None:
            self.gather.on_jianghu_duel_started = self.jianghu.publish_duel_start_notice
        if getattr(self.gather, "resolve_team_scripts", None) is None:
            self.gather.resolve_team_scripts = self.battle_scripts.resolve_team_scripts
        self._bg_tasks: set[asyncio.Task] = set()

    def services(self) -> dict[str, dict[str, Callable]]:
        return {
            SERVICE_MATCH: {
                "GetNetworkProbePlan": self.get_network_probe_plan,
                "CommitNetworkProbe": self.commit_network_probe,
                "JoinQueue": self.join_queue,
                "CancelQueue": self.cancel_queue,
                "GetQueueStatus": self.get_queue_status,
                "ChallengePlayer": self.challenge_player,
                "RespondChallenge": self.respond_challenge,
                "NotifyChallengeInvite": self.push_noop,
                "NotifyChallengeResult": self.push_noop,
                "WatchBattle": self.watch_battle,
                "ListWatchableBattles": self.list_watchable_battles,
                "RequestBattleTicket": self.request_battle_ticket,
                "ListBattleReports": self.list_battle_reports,
                "GetBattleReport": self.get_battle_report,
                "ListBattleScripts": self.list_battle_scripts,
                "SubmitBattleScript": self.submit_battle_script,
                "DeleteBattleScript": self.delete_battle_script,
                "SetBattleScriptLoadout": self.set_battle_script_loadout,
                "GetRankedProfile": self.get_ranked_profile,
                "SaveRankedPreset": self.save_ranked_preset,
                "UpdateRankedCosmetic": self.update_ranked_cosmetic,
                "GetRankedBattleResult": self.get_ranked_battle_result,
                "GetTournamentOverview": self.get_tournament_overview,
                "CreateTournamentSquad": self.create_tournament_squad,
                "InviteTournamentMember": self.invite_tournament_member,
                "RespondTournamentInvite": self.respond_tournament_invite,
                "LeaveTournamentSquad": self.leave_tournament_squad,
                "UpdateTournamentLineup": self.update_tournament_lineup,
                "RegisterTournamentSquad": self.register_tournament_squad,
                "ListTournamentStandings": self.list_tournament_standings,
                "StartTournamentMatch": self.start_tournament_match,
                "CheerTournamentSquad": self.cheer_tournament_squad,
                "ClaimTournamentReward": self.claim_tournament_reward,
                "SendTournamentSpectateCheer": self.send_tournament_spectate_cheer,
                "GetTournamentSpectateCheer": self.get_tournament_spectate_cheer,
                "UpdateTournamentSquadEmblem": self.update_tournament_squad_emblem,
                "StartTournamentWarmup": self.start_tournament_warmup,
                "PredictTournamentMatch": self.predict_tournament_match,
                "GetTournamentPredictionBoard": self.get_tournament_prediction_board,
                "BanTournamentLeyline": self.ban_tournament_leyline,
                "GetTournamentHighlights": self.get_tournament_highlights,
                "GmAdvanceTournamentStage": self.gm_advance_tournament_stage,
                "CreateJianghuDuelInvite": self.create_jianghu_duel_invite,
                "ConfirmJianghuDuelMember": self.confirm_jianghu_duel_member,
                "RespondJianghuDuelInvite": self.respond_jianghu_duel_invite,
                "ListJianghuGrudges": self.list_jianghu_grudges,
                "DismissJianghuGrudge": self.dismiss_jianghu_grudge,
                "NotifyJianghuDuelInvite": self.push_noop,
                "NotifyJianghuDuelStatus": self.push_noop,
                "CreateTrialChallengeCard": self.create_trial_challenge_card,
                "GetTrialChallengeCard": self.get_trial_challenge_card,
                "GetSharedTrialReplay": self.get_shared_trial_replay,
                "ListTacticalPuzzles": self.list_tactical_puzzles,
                "GetTacticalPuzzle": self.get_tactical_puzzle,
                "SaveTacticalPuzzleDraft": self.save_tactical_puzzle_draft,
                "DeleteTacticalPuzzle": self.delete_tactical_puzzle,
                "StartTacticalPuzzleBattle": self.start_tactical_puzzle_battle,
                "LikeTacticalPuzzle": self.like_tactical_puzzle,
                "GetTacticalPuzzleSolutionReplay": self.get_tactical_puzzle_solution_replay,
                "SendBattleSpectateChat": self.send_battle_spectate_chat,
                "PullBattleSpectateChat": self.pull_battle_spectate_chat,
            },
            SERVICE_MATCH_INTERNAL: {
                "CommitBattleOutcome": self.commit_battle_outcome,
                "GetBattleTerminalDecision": self.get_battle_terminal_decision,
                "StartActivityBattle": self.start_activity_battle,
                "CancelActivityBattle": self.cancel_activity_battle,
                "SetSpectateFeatured": self.set_spectate_featured,
                "AcquireTrialOccupancy": self.acquire_trial_occupancy,
                "ReleaseTrialOccupancy": self.release_trial_occupancy,
                "GetBattleCompletion": self.get_battle_completion,
                "ListStrandedFormations": self.list_stranded_formations,
                "ResolveStrandedFormation": self.resolve_stranded_formation,
                "ListPendingBattleScripts": self.list_pending_battle_scripts,
                "ReviewBattleScript": self.review_battle_script,
                "StartGuildWarBattle": self.start_guild_war_battle,
                **player_team_handlers(self),
            },
            SERVICE_ROLE_FENCE: {
                "PrepareRoleFreeze": self.prepare_role_freeze,
                "ApplyRoleFence": self.apply_role_fence,
                "PurgeRemovedRole": self.purge_removed_role,
            },
        }

    async def close(self) -> None:
        tasks = tuple(self._bg_tasks)
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def _spawn(self, coro, *, name: str) -> None:
        task = asyncio.create_task(coro, name=name)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    # -- 鉴权门禁（fail-closed）-----------------------------------------------------------------------

    async def _admit_client(self, context, path: str) -> CallerIdentity:
        try:
            caller = authenticate_gate_caller(self.protocol, self._gate_verifier, context, path)
        except AuthError as exc:
            await context.abort(CODE.PERMISSION_DENIED, f"gate identity rejected: {exc}")
        try:
            await self.store.verify_original_owner(caller.player_id, caller.account, caller.owner_revision)
        except OriginalRoleError as exc:
            await context.abort(CODE.PERMISSION_DENIED, f"role ownership rejected: {exc}")
        return caller

    async def _reject_client_on_internal(self, context, path: str) -> None:
        if has_session_metadata(context):
            await context.abort(CODE.PERMISSION_DENIED, f"{path} allows internal service calls only")

    async def _admit_internal(self, context, request: Message, path: str, caller: str, secret: bytes) -> None:
        await self._reject_client_on_internal(context, path)
        if not secret:
            await context.abort(CODE.PERMISSION_DENIED, f"{path} internal caller secret is not configured")
        if not verify_internal_hmac(path, request, caller, secret, int(self._clock_ms())):
            await context.abort(CODE.PERMISSION_DENIED, f"invalid {caller} service call signature")

    async def _release_finished_tickets(self, player_ids: Iterable[int]) -> None:
        """入口判占用之前，把上一局已经入账的票当场放掉，玩家不用等后台那一轮。"""
        if self.outbox is not None:
            await self.outbox.release_finished_tickets(player_ids)

    async def _open_direct_battle(
        self,
        start: DirectBattleStart,
        *,
        release_track: str = "stable",
        ai_defender_snapshots: tuple[Message, ...] = (),
        region_for: Callable[[set[int]], Awaitable[int]] | None = None,
    ) -> Message:
        """直接指定名单开一局，返回成局记录；备战同步跑完的形态下返回备战之后的状态。

        ``region_for`` 从有可用节点的机房里挑一个，回 0 表示不挑。

        同一笔请求重试时先回原来那一局：那时名单里的人已经在战斗里，再预检会把成功的开局报成失败。
        """
        existing = await self.store.find_direct_battle(start.intent_key, start.payload)
        if existing is not None:
            return existing
        await self._release_finished_tickets(start.player_ids)
        allow_hosted = offline_hosted_allowed(
            start.mode, self._dungeon_boss_trial_kind(start.config_id), self.config.offline_hosted_pvp,
        )
        now_ms = int(self._clock_ms())
        for index, player_id in enumerate(start.player_ids):
            presence = await self.presence.get_presence(player_id)
            if not presence.online and not (
                allow_hosted and index > 0 and is_offline_hosted_presence(presence, now_ms)
            ):
                raise DirectMemberNotReadyError(player_id, ACTIVITY_BATTLE_REJECT_MEMBER_OFFLINE)
            if presence.in_battle:
                raise DirectMemberNotReadyError(player_id, ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE)
            if not presence.scene_grpc_endpoint:
                raise DirectMemberNotReadyError(player_id, ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY)
        nodes = await self.battle_nodes.list_nodes(release_track=release_track)
        region = await region_for({n.physical_region for n in nodes if n.admitting}) if region_for is not None else 0
        node = select_battle_node(nodes, preferred_regions=[region], release_track=release_track)
        if node is None:
            raise RuntimeError("no battle node available for direct battle")
        for player_id in start.player_ids:
            if not await self.spectate.leave(player_id):
                raise DirectMemberNotReadyError(player_id, ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY)
        formation, created = await self.store.start_direct_battle(
            start,
            battle_node=(
                node.node_id, node.node_uuid, node.grpc_endpoint, node.physical_region, node.release_track or release_track,
            ),
            battle_deadline_ms=self.config.battle_deadline_sec * 1000,
        )
        if created:
            gathering = self.gather.run_formation(formation, ai_defender_snapshots=ai_defender_snapshots)
            if self._inline_gather:
                await gathering
                formation = await self.store.get_formation(int(formation.battle_id))
            else:
                self._spawn(gathering, name=f"direct-gather-{formation.battle_id}")
        return formation

    async def _open_solo_battle(self, start: DirectBattleStart, release_track: str) -> Message:
        """玩家自己当场开一局单人战斗，返回成局记录；开不了抛业务错误，带「战斗中 / 已在排队 / 不在场景」这类提示码。"""
        try:
            formation = await self._open_direct_battle(start, release_track=release_track)
        except DirectMemberNotReadyError as exc:
            in_battle = exc.reject == ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE
            raise MatchBusinessError(ERR_MATCH_IN_BATTLE if in_battle else ERR_MATCH_NOT_IN_SCENE) from exc
        except DirectMemberOccupiedError as exc:
            raise MatchBusinessError(ERR_MATCH_ALREADY_QUEUED if exc.queued else ERR_MATCH_IN_BATTLE) from exc
        except DirectIntentConflictError as exc:
            raise MatchBusinessError(ERR_INVALID_PARAMETER) from exc
        if int(formation.state) == FORMATION_STATE_ABORTED:
            raise MatchBusinessError(ERR_MATCH_INTERNAL)
        return formation

    async def _answer_direct_battle(
        self, resp: Message, start: DirectBattleStart, *, ai_defender_snapshots: tuple[Message, ...] = ()
    ) -> Message | None:
        """给帮会、场景发来的开局请求回包：开成了填对局号与成局状态并返回成局记录，没开成填拒绝码并返回空。"""
        try:
            formation = await self._open_direct_battle(start, ai_defender_snapshots=ai_defender_snapshots)
        except ActivityOutsideWindowError:
            resp.reject = ACTIVITY_BATTLE_REJECT_OUTSIDE_WINDOW
        except DirectIntentConflictError:
            resp.reject = ACTIVITY_BATTLE_REJECT_INVALID_ARGUMENT
        except DirectMemberNotReadyError as exc:
            resp.reject = exc.reject
            resp.offender_player_id = exc.player_id
        except DirectMemberOccupiedError as exc:
            resp.reject = ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY
            resp.offender_player_id = exc.player_id
        except (MatchBusinessError, OriginalRoleError) as exc:
            logger.warning("match direct battle refused key=%s err=%s", start.intent_key, exc)
            resp.reject = ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY
        except Exception:
            logger.error("match direct battle failed key=%s", start.intent_key, exc_info=True)
            resp.reject = ACTIVITY_BATTLE_REJECT_INTERNAL
        else:
            resp.battle_id = int(formation.battle_id)
            resp.formation_state = int(formation.state)
            return formation
        return None

    @staticmethod
    def _unsigned_payload(request: Message) -> bytes:
        """去掉签名后的请求正文，用作幂等原件：重发时签名时间会变，正文不变。"""
        original = type(request)()
        original.CopyFrom(request)
        original.ClearField("auth")
        return original.SerializeToString(deterministic=True)

    # -- MatchService RPCs ----------------------------------------------------------------------------

    async def push_noop(self, request: Message, context, path: str) -> Message:
        return self.protocol.message("Empty")

    async def unimplemented_rpc(self, request: Message, context, path: str) -> Message:
        await self._admit_client(context, path)
        await context.abort(CODE.UNIMPLEMENTED, f"{path} is not enabled on this server")

    async def get_network_probe_plan(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        if len(self.config.probe_secret) < 32:
            await context.abort(CODE.UNAVAILABLE, "network probe secret not configured")
        binding = session_binding(caller)
        if not binding:
            await context.abort(CODE.PERMISSION_DENIED, "incomplete session binding for network probe")
        if session_superseded(caller, await self.presence.get_presence(caller.player_id)):
            await context.abort(CODE.PERMISSION_DENIED, "player session is stale")
        now_ms = await self.store.now_ms()
        expires_ms = now_ms + self.config.probe_ttl_sec * 1000
        plan_id = str(uuid.uuid4())
        resp = self.protocol.message(
            "match.GetNetworkProbePlanResponse",
            plan_id=plan_id,
            expires_at_ms=expires_ms,
            required=self.config.require_network_probe,
        )
        nodes = await self.battle_nodes.list_nodes(release_track=caller.release_track)
        # 每个机房挑一台可探测节点，最多 MAX_PROBE_REGIONS 个机房
        by_region: dict[int, list] = {}
        for n in sorted(nodes, key=lambda item: item.node_id):
            if n.physical_region <= 0 or not n.client_host or not 0 < n.client_port <= 65535 or not n.node_uuid:
                continue
            if n.physical_region not in by_region and len(by_region) >= MAX_PROBE_REGIONS:
                continue
            by_region.setdefault(n.physical_region, []).append(n)
        for region, candidates in sorted(by_region.items()):
            node = candidates[caller.player_id % len(candidates)]
            grant = self.protocol.message(
                "match.NetworkProbeGrant",
                plan_id=plan_id,
                player_id=caller.player_id,
                session_binding=binding,
                physical_region=region,
                target_node_id=node.node_id,
                target_instance_id=node.node_uuid,
                expires_at_ms=expires_ms,
            )
            payload, sig = sign_probe_message(self.config.probe_secret, PROBE_GRANT_DOMAIN, grant)
            target = resp.targets.add(
                physical_region=region,
                host=node.client_host,
                port=node.client_port,
                ws_url=node.client_ws_url,
            )
            target.grant.payload = payload
            target.grant.signature = sig

        if not resp.targets:
            return set_tip(resp, ERR_MATCH_NO_REGION_WITHIN_LATENCY)

        profile = self.protocol.message(
            "match.MatchNetworkProfile",
            plan_id=plan_id,
            session_binding=binding,
            owner_account=caller.account,
            owner_revision=caller.owner_revision,
            release_track=caller.release_track,
        )
        await self.store.save_network_plan(caller.player_id, profile, expires_ms)
        return resp

    async def commit_network_probe(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        if len(self.config.probe_secret) < 32:
            await context.abort(CODE.UNAVAILABLE, "network probe secret not configured")
        binding = session_binding(caller)
        if not binding or not request.plan_id or not 1 <= len(request.receipts) <= MAX_PROBE_REGIONS:
            await context.abort(CODE.INVALID_ARGUMENT, "invalid network probe receipt arguments")
        if session_superseded(caller, await self.presence.get_presence(caller.player_id)):
            await context.abort(CODE.PERMISSION_DENIED, "player session is stale")
        now_ms = await self.store.now_ms()
        seen_regions: set[int] = set()
        verified: list[Message] = []
        min_expires = (1 << 64) - 1
        for signed in request.receipts:
            try:
                receipt = verify_probe_message(
                    self.protocol, self.config.probe_secret, PROBE_RECEIPT_DOMAIN, signed, "match.NetworkProbeReceipt"
                )
            except ValueError as exc:
                await context.abort(CODE.INVALID_ARGUMENT, str(exc))
            grant = receipt.grant
            region = int(grant.physical_region)
            if (
                grant.plan_id != request.plan_id
                or int(grant.player_id) != caller.player_id
                or grant.session_binding != binding
                or region == 0
                or region in seen_regions
                or int(receipt.sample_count) != 3
                or int(receipt.rtt_ms) == 0
                or int(receipt.measured_at_ms) > now_ms
                or int(receipt.expires_at_ms) <= now_ms
                or int(receipt.expires_at_ms) > int(grant.expires_at_ms)
            ):
                await context.abort(CODE.INVALID_ARGUMENT, "probe receipt identity or freshness invalid")
            seen_regions.add(region)
            verified.append(receipt)
            min_expires = min(min_expires, int(receipt.expires_at_ms))

        try:
            await self.store.commit_network_profile(caller.player_id, request.plan_id, binding, verified, min_expires)
        except OriginalRoleError as exc:
            await context.abort(CODE.FAILED_PRECONDITION, str(exc))
        return self.protocol.message("match.CommitNetworkProbeResponse", expires_at_ms=min_expires)

    async def join_queue(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        resp = self.protocol.message("match.JoinQueueResponse")

        def fail(code: int) -> Message:
            resp.error_code = code
            return set_tip(resp, code)

        mode, config_id = int(request.mode), int(request.battle_config_id)
        sizes = open_team_sizes(mode, config_id)
        if mode in SIZED_MODES:
            if not sizes:
                return fail(ERR_MATCH_TEAM_SIZE_NOT_CONFIGURED if mode == MODE_PVE_TEAM else ERR_MATCH_MODE_NOT_OPEN)
            team_size = int(request.team_size) or (sizes[-1] if mode == MODE_PVE_TEAM else 1)
            if team_size not in sizes:
                return fail(ERR_MATCH_MODE_NOT_OPEN)
        elif sizes is None or mode not in FIXED_SIZES:  # 切磋这类点名成局的模式不走排队入口
            return fail(ERR_MATCH_MODE_NOT_OPEN)
        else:
            team_size = FIXED_SIZES[mode]

        is_wuxing_tower = bool(getattr(request, "is_wuxing_tower", False))
        trial_vow_mask = int(getattr(request, "trial_vow_mask", 0))
        if is_wuxing_tower and mode != MODE_PVE_SOLO:
            return fail(ERR_MATCH_MODE_NOT_OPEN)
        if trial_vow_mask != 0:
            if not valid_trial_vow_mask(trial_vow_mask):
                return fail(ERR_MATCH_MODE_NOT_OPEN)
            is_solo_direct = mode == MODE_PVE_SOLO or (mode == MODE_PVE_TEAM and team_size == 1)
            if is_wuxing_tower or not is_solo_direct or not supports_trial_vows(config_id):
                return fail(ERR_MATCH_MODE_NOT_OPEN)

        pres = await self.presence.get_presence(caller.player_id)
        if not pres.in_battle and session_superseded(caller, pres):
            logger.info("match JoinQueue refused, not from the current session player_id=%d", caller.player_id)
            return fail(ERR_MATCH_NOT_IN_SCENE)

        if is_wuxing_tower or trial_vow_mask:
            # 单人试炼不进排队池，当场开局：排队票上没有地方带这两个标记，也没有人可等
            request_id = request.request_id if is_valid_uuid(request.request_id) else str(uuid.uuid4())
            request_high, request_low = uuid_to_pair(request_id)
            try:
                formation = await self._open_solo_battle(DirectBattleStart(
                    kind=DIRECT_KIND_PLAYER,
                    owner_id=caller.player_id,
                    request_high=request_high,
                    request_low=request_low,
                    payload=request.SerializeToString(deterministic=True),
                    mode=mode,
                    config_id=config_id,
                    teams=((caller.player_id,),),
                    ticket_prefix="trial",
                    is_wuxing_tower=is_wuxing_tower,
                    trial_vow_mask=trial_vow_mask,
                    caller=caller,
                ), caller.release_track)
            except MatchBusinessError as exc:
                return fail(exc.code)
            except OriginalRoleError as exc:
                await context.abort(CODE.PERMISSION_DENIED, str(exc))
            resp.queue_ticket = formation.members[0].ticket
            return resp

        if pres.in_battle:
            return fail(ERR_MATCH_IN_BATTLE)
        if not pres.scene_grpc_endpoint:
            return fail(ERR_MATCH_NOT_IN_SCENE)

        now_ms = await self.store.now_ms()
        profile_bytes = b""
        pool_reg = 0
        profile, exp = await self.store.get_network_profile(caller.player_id)
        if self.config.require_network_probe:
            if profile is None or exp <= now_ms or (request.network_plan_id and profile.plan_id != request.network_plan_id):
                return fail(ERR_MATCH_PROBE_REQUIRED)
            lats = probe_latencies(profile, now_ms, self.config.hard_latency_ms)
            if not lats:
                return fail(ERR_MATCH_NO_REGION_WITHIN_LATENCY)
            pool_reg = preferred_region(profile, now_ms, self.config.hard_latency_ms)
            profile_bytes = profile.SerializeToString(deterministic=True)
        elif profile is not None and exp > now_ms:
            pool_reg = preferred_region(profile, now_ms, self.config.hard_latency_ms)
            profile_bytes = profile.SerializeToString(deterministic=True)

        await self._release_finished_tickets([caller.player_id])
        if not await self.spectate.leave(caller.player_id):
            return fail(ERR_MATCH_INTERNAL)
        try:
            ticket = await self.store.join_queue(
                caller,
                mode=mode,
                config_id=config_id,
                team_size=team_size,
                zone_id=int(request.zone_id) or pres.zone_id or self.config.zone_id,
                request_id=request.request_id,
                request_payload=request.SerializeToString(deterministic=True),
                network_profile=profile_bytes,
                pool_region=pool_reg,
                queue_ttl_ms=self.config.queue_ttl_sec * 1000,
                ranked_rule_version=int(request.ranked_rule_version),
                presets=(int(request.character_preset_id), int(request.pet_preset_id)),
            )
        except MatchBusinessError as exc:
            return fail(exc.code)
        except OriginalRoleError as exc:
            await context.abort(CODE.PERMISSION_DENIED, str(exc))

        resp.queue_ticket = ticket.ticket
        return resp

    async def cancel_queue(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        try:
            withdrawn = await self.store.cancel_queue(caller, request.queue_ticket, request.request_id)
        except MatchBusinessError as exc:
            await context.abort(CODE.FAILED_PRECONDITION, f"cancel rejected code={exc.code}")
        except OriginalRoleError as exc:
            await context.abort(CODE.PERMISSION_DENIED, str(exc))
        if withdrawn is not None and self.publish_team_outcome is not None:
            await self.publish_team_outcome(caller.player_id, withdrawn)
        return self.protocol.message("Empty")

    async def get_queue_status(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        await self._release_finished_tickets([caller.player_id])
        info = await self.store.get_queue_status(caller, request.request_id)
        resp = self.protocol.message(
            "match.GetQueueStatusResponse",
            state=QUEUE_STATE_NOT_QUEUED,
            request_cancelled=info.request_cancelled,
        )
        tk = info.ticket
        if tk is None:
            return resp
        state = {
            TICKET_STATE_QUEUED: QUEUE_STATE_QUEUED,
            TICKET_STATE_FORMING: QUEUE_STATE_MATCHED,
            TICKET_STATE_READY: QUEUE_STATE_READY,
        }.get(int(tk.state))
        if state is None:
            return resp
        resp.state = state
        resp.queue_ticket = tk.ticket
        resp.battle_id = tk.formation_id
        resp.selected_region = tk.selected_region
        resp.queued_seconds = max(0, (info.now_ms - int(tk.enqueued_ms)) // 1000)
        resp.retry_after_ms = QUEUE_STATUS_RETRY_MS
        if tk.mode in (MODE_PVP_TEAM, MODE_SKILL_CLONE):
            resp.team_size = tk.team_size
            resp.wait_prompt_seconds = self.ranked.rule.wait_prompt_seconds
        if tk.mode == MODE_PVP_TEAM:
            resp.current_rating_spread = ranked_spread_points(int(resp.queued_seconds), self.ranked.rule)
            resp.season_id = self.protocol.parse("RankedMatchContext", tk.ranked_context).season_id
        return resp

    async def challenge_player(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        resp = self.protocol.message("match.ChallengePlayerResponse")
        target_id = int(request.target_player_id)
        if target_id == 0 or target_id == caller.player_id:
            return set_tip(resp, ERR_MATCH_CHALLENGE_SELF)
        if open_team_sizes(MODE_PVP_CHALLENGE, int(request.battle_config_id)) is None:
            return set_tip(resp, ERR_MATCH_MODE_NOT_OPEN)
        custom_rules = request.custom_rules if request.HasField("custom_rules") else None
        if not validate_custom_duel_rules(custom_rules):
            return set_tip(resp, ERR_INVALID_PARAMETER)
        if custom_rules is not None and custom_rules.use_free_preset and not custom_rules.skill_clone_rule:
            presets = self.ranked.with_default_presets(
                custom_rules.challenger_character_preset_id, custom_rules.challenger_pet_preset_id
            )
            if not self.ranked.is_valid_duel_preset_pair(*presets):
                return set_tip(resp, ERR_MATCH_RANKED_PRESET_INVALID)
        custom_payload = (
            custom_rules.SerializeToString(deterministic=True) if has_custom_duel_rules(custom_rules) else b""
        )
        ttl_sec = self.config.challenge_ttl_sec
        if custom_rules is not None and custom_rules.rematch_source_battle_id:
            if not await self._is_rematch_source(int(custom_rules.rematch_source_battle_id), caller.player_id, target_id):
                return set_tip(resp, ERR_MATCH_CHALLENGE_EXPIRED)
            ttl_sec = min(ttl_sec, RANKED_REMATCH_TTL_SEC)
        self_pres = await self.presence.get_presence(caller.player_id)
        target_pres = await self.presence.get_presence(target_id)
        if self_pres.in_battle:
            return set_tip(resp, ERR_MATCH_CHALLENGE_SELF_BUSY)
        if target_pres.in_battle:
            return set_tip(resp, ERR_MATCH_CHALLENGE_TARGET_BUSY)
        if not target_pres.online:
            return set_tip(resp, ERR_MATCH_CHALLENGE_TARGET_OFFLINE)
        await self._release_finished_tickets([caller.player_id, target_id])
        try:
            inv = await self.store.create_challenge(
                caller,
                target_id,
                int(request.battle_config_id),
                ttl_sec * 1000,
                custom_rules_payload=custom_payload,
            )
        except MatchBusinessError as exc:
            return set_tip(resp, exc.code, *exc.params)
        resp.challenge_id = int(inv.challenge_id)
        notice = self.protocol.message(
            "match.ChallengeInviteS2C",
            challenge_id=inv.challenge_id,
            challenger_id=caller.player_id,
            challenger_name=self_pres.name,
            battle_config_id=inv.config_id,
            expires_at_ms=inv.expires_ms,
            custom_rules=self.protocol.parse("CustomDuelRules", inv.custom_rules_payload) if custom_payload else None,
        )
        try:
            await self.notifier.push_to_player(target_id, MSG_NOTIFY_CHALLENGE_INVITE, notice)
        except Exception:
            # 邀请已落库，推送失败不撤销：同样的请求重试会再推一次原来那张
            logger.error("match challenge invite push failed target=%d", target_id, exc_info=True)
            return set_tip(resp, ERR_MATCH_INTERNAL)
        return resp

    async def _is_rematch_source(self, battle_id: int, challenger_id: int, target_id: int) -> bool:
        """「不服再战」只认双方刚打完的那局 1V1 论剑，防止拿任意对局号骚扰陌生人、或重放陈年旧局。"""
        formation = await self.store.get_formation(battle_id)
        if formation is None or int(formation.mode) != MODE_PVP_TEAM or not formation.ranked_season_id:
            return False
        sides = {int(m.player_id): int(m.team_index) for m in formation.members}
        if set(sides) != {challenger_id, target_id} or sides[challenger_id] == sides[target_id]:
            return False
        decision, raw_payload = await self.store.get_battle_completion(battle_id)
        if decision != OUTCOME_DECISION_COMPLETE or not raw_payload:
            return False
        finished_ms = int(self.protocol.parse("contracts.kafka.BattleResultEvent", raw_payload).finished_at_ms)
        return await self.store.now_ms() - finished_ms <= RANKED_REMATCH_WINDOW_MS

    async def _push_challenge_result(self, invitation: Message, accepted: bool, responder_id: int) -> None:
        """结果推给发起者，应战时也推给应战者；推送失败不影响已经落定的应答。"""
        result = self.protocol.message(
            "match.ChallengeResultS2C",
            challenge_id=invitation.challenge_id, accepted=accepted, responder_id=responder_id,
        )
        for player_id in (int(invitation.challenger_player_id), *((responder_id,) if accepted else ())):
            try:
                await self.notifier.push_to_player(player_id, MSG_NOTIFY_CHALLENGE_RESULT, result)
            except Exception:
                logger.error("match challenge result push failed player=%d", player_id, exc_info=True)

    async def respond_challenge(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        resp = self.protocol.message("match.RespondChallengeResponse")
        battle_node = None
        if request.accept:
            nodes = await self.battle_nodes.list_nodes(release_track=caller.release_track)
            node = select_battle_node(nodes, release_track=caller.release_track)
            if node is None:
                return set_tip(resp, ERR_MATCH_INTERNAL)
            battle_node = (node.node_id, node.node_uuid, node.grpc_endpoint, node.physical_region, node.release_track)
            invitation = await self.store.get_challenge(int(request.challenge_id))
            if invitation is not None:
                fighters = [caller.player_id, int(invitation.challenger_player_id)]
                for player_id in fighters:
                    if (await self.presence.get_presence(player_id)).in_battle:
                        return set_tip(resp, ERR_MATCH_CHALLENGE_SELF_BUSY)
                    if not await self.spectate.leave(player_id):
                        return set_tip(resp, ERR_MATCH_INTERNAL)
                await self._release_finished_tickets(fighters)
        try:
            invitation, formation = await self.store.respond_challenge(
                caller,
                int(request.challenge_id),
                bool(request.accept),
                battle_node=battle_node,
                battle_deadline_ms=self.config.battle_deadline_sec * 1000,
                ranked_context_for=lambda invitation: self.ranked.custom_duel_ranked_context(
                    invitation, (request.responder_character_preset_id, request.responder_pet_preset_id)
                ),
            )
        except MatchBusinessError as exc:
            return set_tip(resp, exc.code, *exc.params)
        await self._push_challenge_result(invitation, formation is not None, caller.player_id)
        if formation is not None:
            if self._inline_gather:
                await self.gather.run_formation(formation)
            else:
                self._spawn(self.gather.run_formation(formation), name=f"challenge-gather-{formation.battle_id}")
        return resp

    async def watch_battle(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        await self._release_finished_tickets([caller.player_id])
        return await self.spectate.watch_battle(caller, request)

    async def list_watchable_battles(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.spectate.list_watchable_battles(
            caller,
            int(request.limit),
            ranked_only=bool(getattr(request, "ranked_only", False)),
        )

    async def request_battle_ticket(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.spectate.request_battle_ticket(caller, int(request.battle_id))

    async def list_battle_reports(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        resp = self.protocol.message("match.ListBattleReportsResponse")
        for summary in await self.store.list_battle_reports(caller.player_id):
            resp.reports.add().CopyFrom(summary)
        return resp

    async def get_battle_report(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        resp = self.protocol.message("match.GetBattleReportResponse")
        battle_id = int(request.battle_id)
        try:
            allow_public = await self.tournament.authority.is_public_knockout_replay(battle_id)
            if not allow_public:
                allow_public = await self.store.run_row_tx(lambda tx: is_featured_replay(tx, battle_id))
            env = await self.store.get_battle_report(
                caller.player_id,
                battle_id,
                allow_public=allow_public,
            )
            resp.replay.CopyFrom(env)
            return resp
        except MatchBusinessError as exc:
            return set_tip(resp, exc.code, *exc.params)

    # -- BattleScripts 客户端 RPCs -------------------------------------------------------------------

    async def list_battle_scripts(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.battle_scripts.list_battle_scripts(caller)

    async def submit_battle_script(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.battle_scripts.submit_battle_script(caller, request)

    async def delete_battle_script(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.battle_scripts.delete_battle_script(caller, request)

    async def set_battle_script_loadout(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.battle_scripts.set_battle_script_loadout(caller, request)

    # -- Ranked Play V1 客户端 RPCs ------------------------------------------------------------------

    async def get_ranked_profile(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.ranked.get_ranked_profile(caller, request)

    async def save_ranked_preset(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.ranked.save_ranked_preset(caller, request)

    async def update_ranked_cosmetic(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.ranked.update_ranked_cosmetic(caller, request)

    async def get_ranked_battle_result(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.ranked.get_ranked_battle_result(caller, request)

    # -- Season Squad Tournament V1 客户端 RPCs ------------------------------------------------------

    async def get_tournament_overview(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.get_tournament_overview(caller, request)

    async def create_tournament_squad(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.create_tournament_squad(caller, request)

    async def invite_tournament_member(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.invite_tournament_member(caller, request)

    async def respond_tournament_invite(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.respond_tournament_invite(caller, request)

    async def leave_tournament_squad(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.leave_tournament_squad(caller, request)

    async def update_tournament_lineup(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.update_tournament_lineup(caller, request)

    async def register_tournament_squad(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.register_tournament_squad(caller, request)

    async def list_tournament_standings(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.list_tournament_standings(caller, request)

    async def start_tournament_match(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.start_tournament_match(caller, request)

    async def cheer_tournament_squad(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.cheer_tournament_squad(caller, request)

    async def claim_tournament_reward(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.claim_tournament_reward(caller, request)

    # -- Season Squad Tournament V2 / V3 客户端 RPCs（507..508, 511..514；506 已停用）----------------

    async def send_tournament_spectate_cheer(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.send_tournament_spectate_cheer(caller, request)

    async def get_tournament_spectate_cheer(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.get_tournament_spectate_cheer(caller, request)

    async def update_tournament_squad_emblem(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.update_tournament_squad_emblem(caller, request)

    async def start_tournament_warmup(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.start_tournament_warmup(caller, request)

    async def predict_tournament_match(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.predict_tournament_match(caller, request)

    async def get_tournament_prediction_board(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.get_tournament_prediction_board(caller, request)

    async def ban_tournament_leyline(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.ban_tournament_leyline(caller, request)

    async def get_tournament_highlights(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.get_tournament_highlights(caller, request)

    async def gm_advance_tournament_stage(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tournament.gm_advance_tournament_stage(caller, request)

    async def _launch_tournament_formation(self, start: DirectBattleStart, spec: LaunchSpec) -> Message:
        return await self._open_direct_battle(
            start, region_for=lambda available: self.tournament.authority.launch_region(spec, available)
        )

    # -- 江湖恩怨与天墉生死状一期客户端 RPCs（548..554）----------------------------------------------

    async def _launch_jianghu_duel_formation(
        self,
        invite_view: Message,
        side_a: list[int],
        side_b: list[int],
        duel_ctx: Message,
    ) -> int:
        """双方都确认后开一局生死状，返回对局号；没开成就抛错，战书由上层作废。"""
        payload = duel_ctx.SerializeToString(deterministic=True)
        captains = (int(duel_ctx.challenger_captain_id), int(duel_ctx.target_captain_id))
        formation = await self._open_direct_battle(
            DirectBattleStart(
                kind=DIRECT_KIND_JIANGHU_DUEL,
                owner_id=captains[0],
                request_high=int(invite_view.duel_invite_id),
                request_low=1,
                payload=payload,
                mode=MODE_JIANGHU_DUEL,
                config_id=0,
                teams=tuple(
                    tuple(sorted(side, key=lambda pid, captain=captain: pid != captain))
                    for side, captain in zip((side_a, side_b), captains)
                ),
                ticket_prefix="jh",
                jianghu_duel_context=payload,
            )
        )
        if int(formation.state) == FORMATION_STATE_ABORTED:
            raise RuntimeError(f"jianghu duel formation aborted battle_id={int(formation.battle_id)}")
        return int(formation.battle_id)

    async def create_jianghu_duel_invite(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.jianghu.create_invite(caller, request)

    async def confirm_jianghu_duel_member(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.jianghu.confirm_member(caller, request)

    async def respond_jianghu_duel_invite(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.jianghu.respond_invite(caller, request)

    async def list_jianghu_grudges(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.jianghu.list_grudges(caller)

    async def dismiss_jianghu_grudge(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.jianghu.dismiss_grudge(caller, request)

    # -- 五行试炼志 V3 好友约战帖与受控 PVE 录像客户端 RPCs（570..572）------------------------------

    async def create_trial_challenge_card(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.trial_cards.create_card(caller, request)

    async def get_trial_challenge_card(self, request: Message, context, path: str) -> Message:
        await self._admit_client(context, path)
        return await self.trial_cards.get_card(request)

    async def get_shared_trial_replay(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.trial_cards.get_shared_replay(caller, request)

    # -- 万象残局坊 V1 客户端 RPCs（575..581）--------------------------------------------------------

    async def _lookup_player_display_name(self, player_id: int) -> str:
        pres = await self.presence.get_presence(player_id)
        return str(pres.name or "")

    async def _launch_tactical_puzzle_formation(
        self,
        caller: CallerIdentity,
        pctx: Message,
        request_id: str,
    ) -> int:
        """开一局残局（副本 314），返回对局号；同一个 request_id 重试回到原来那一局。"""
        payload = pctx.SerializeToString(deterministic=True)
        request_high, request_low = uuid_to_pair(request_id)
        start = DirectBattleStart(
            kind=DIRECT_KIND_TACTICAL_PUZZLE,
            owner_id=caller.player_id,
            request_high=request_high,
            request_low=request_low,
            payload=payload,
            mode=MODE_PVE_SOLO,
            config_id=WORKSHOP_DUNGEON_ID,
            teams=((caller.player_id,),),
            ticket_prefix="pz",
            ranked_context=fair_ranked_context(
                self.protocol,
                {caller.player_id: (pctx.spec.character_preset_id, pctx.spec.pet_preset_id)},
                team_size=1,
                tables=self.ranked.tables,
            ).SerializeToString(deterministic=True),
            tactical_puzzle_context=payload,
            caller=caller,
        )
        return int((await self._open_solo_battle(start, caller.release_track)).battle_id)

    async def list_tactical_puzzles(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tactical_puzzles.list_puzzles(caller, request)

    async def get_tactical_puzzle(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tactical_puzzles.get_puzzle(caller, request)

    async def save_tactical_puzzle_draft(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tactical_puzzles.save_draft(caller, request)

    async def delete_tactical_puzzle(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tactical_puzzles.delete_puzzle(caller, request)

    async def start_tactical_puzzle_battle(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tactical_puzzles.start_battle(caller, request)

    async def like_tactical_puzzle(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tactical_puzzles.like_puzzle(caller, request)

    async def get_tactical_puzzle_solution_replay(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.tactical_puzzles.get_solution_replay(caller, request)

    # -- 局外人观战交流模式 V1 客户端 RPCs（587..588）------------------------------------------------

    async def send_battle_spectate_chat(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.spectate_chat.send_chat(caller, request)

    async def pull_battle_spectate_chat(self, request: Message, context, path: str) -> Message:
        caller = await self._admit_client(context, path)
        return await self.spectate_chat.pull_chat(caller, request)

    # -- 整局战果落账 ---------------------------------------------------------------------------------

    async def apply_battle_result(self, event: Message) -> None:
        """整局战果按玩法（``match_mode``）落账：赛事、生死状恩怨、评分与论剑。每一支都幂等。

        终局提交后当场调一次；没落成的由结果发件箱反复补，补成才算发布完。新玩法在这里加一支。
        """
        mode = int(event.match_mode)
        if mode == MODE_SEASON_TOURNAMENT:
            await self.tournament.apply_battle_result(event)
        elif mode == MODE_JIANGHU_DUEL:
            await self.jianghu.apply_battle_result(event)
        else:
            await apply_rated_result(self.store, self.protocol, event, self.ranked.rule)

    # -- MatchInternal RPCs ---------------------------------------------------------------------------

    async def commit_battle_outcome(self, request: Message, context, path: str) -> Message:
        await self._admit_internal(context, request, path, "battle", self.config.battle_outcome_secret)
        try:
            decision = await self.store.commit_battle_outcome(request)
        except BattleOutcomeOriginalError as exc:
            logger.error("match CommitBattleOutcome original rejected battle_id=%d err=%s", int(request.battle_id), exc)
            await context.abort(CODE.FAILED_PRECONDITION, str(exc))
        except Exception:
            logger.error("match CommitBattleOutcome failed battle_id=%d", int(request.battle_id), exc_info=True)
            await context.abort(CODE.UNAVAILABLE, "battle outcome commit unavailable")

        if decision == OUTCOME_DECISION_COMPLETE:
            try:
                await self.apply_battle_result(
                    self.protocol.parse("contracts.kafka.BattleResultEvent", bytes(request.raw_result_payload))
                )
            except Exception:
                logger.error("match battle result not applied yet battle_id=%d", int(request.battle_id), exc_info=True)
        if decision in (OUTCOME_DECISION_COMPLETE, OUTCOME_DECISION_ABORT):
            self.spectate.forget_battle(int(request.battle_id))

        reply = self.protocol.message("match.CommitBattleOutcomeResponse", decision=decision)
        sign_internal_reply(path, request, reply, "match", self.config.battle_outcome_secret, int(self._clock_ms()))
        return reply

    async def get_battle_terminal_decision(self, request: Message, context, path: str) -> Message:
        await self._admit_internal(context, request, path, "scene", self.config.scene_secret)
        battle_id = int(request.battle_id)
        if battle_id == 0:
            await context.abort(CODE.INVALID_ARGUMENT, "battle_id is required")

        reply = self.protocol.message("match.GetBattleTerminalDecisionResponse")
        try:
            decision, terminal_expected = await self.store.get_battle_terminal_state(battle_id)
            if decision not in (OUTCOME_DECISION_UNKNOWN, OUTCOME_DECISION_COMPLETE, OUTCOME_DECISION_ABORT):
                reply.retry = True
            else:
                reply.decision = decision
                reply.terminal_expected = terminal_expected
        except Exception:
            logger.error("match GetBattleTerminalDecision failed battle_id=%d", battle_id, exc_info=True)
            reply.retry = True

        sign_internal_reply(path, request, reply, "match", self.config.scene_secret, int(self._clock_ms()))
        return reply

    @staticmethod
    def _dungeon_boss_trial_kind(battle_config_id: int) -> int:
        return dungeon_boss_trial_kind(battle_config_id)

    async def _start_festival_beast_activity(self, request: Message, context, path: str) -> Message:
        """瑞兽迎春单人活动开局：只接受 scene 签名、校验 Kind=5 幂等与数据库时钟时间窗。"""
        resp = self.protocol.message("match.StartActivityBattleResponse")
        if (
            has_session_metadata(context)
            or not self.config.scene_secret
            or not verify_internal_hmac(path, request, "scene", self.config.scene_secret, int(self._clock_ms()))
        ):
            resp.reject = 5  # INTERNAL
            return resp
        mids = [int(x) for x in request.member_player_ids]
        act = request.activity_context
        fb = act.festival_beast if act.HasField("festival_beast") else None
        battle_config_id = int(request.battle_config_id)
        if (
            battle_config_id == 0
            or len(mids) != 1
            or mids[0] == 0
            or int(act.initiator_player_id) != mids[0]
            or (int(request.request_high) == 0 and int(request.request_low) == 0)
            or fb is None
            or int(fb.activity_instance_id) == 0
            or not fb.reward_identity
            or int(fb.required_wins) == 0
            or int(fb.locked_pet_id) == 0
            or int(fb.tier_id) == 0
            or int(fb.boss_health) == 0
            or int(fb.round_limit) == 0
            or int(fb.cycle_rounds) == 0
            or int(fb.first_heavy_round) == 0
            or int(fb.first_heavy_round) > int(fb.cycle_rounds)
            or int(fb.telegraph_lead_rounds) == 0
            or int(fb.telegraph_lead_rounds) >= int(fb.first_heavy_round)
            or int(fb.heavy_damage_percent) == 0
            or int(fb.effective_start_at_ms) == 0
            or int(fb.effective_end_at_ms) <= int(fb.effective_start_at_ms)
            or not fb.client_request_id
        ):
            resp.reject = 1  # INVALID_ARGUMENT
            return resp
        tables = _default_config_tables()
        if tables is not None and "Dungeon" in tables.tables and self._dungeon_boss_trial_kind(battle_config_id) != 7:
            resp.reject = 1  # INVALID_ARGUMENT
            return resp

        formation = await self._answer_direct_battle(
            resp,
            DirectBattleStart(
                kind=DIRECT_KIND_FESTIVAL_BEAST,
                owner_id=mids[0],
                request_high=int(request.request_high),
                request_low=int(request.request_low),
                payload=self._unsigned_payload(request),
                mode=MODE_PVE_SOLO,
                config_id=battle_config_id,
                teams=(tuple(mids),),
                ticket_prefix="fb",
                activity_context=act.SerializeToString(deterministic=True),
                window_ms=(int(fb.effective_start_at_ms), int(fb.effective_end_at_ms)),
            ),
        )
        if formation is not None:
            resp.admitted_at_ms = int(formation.created_ms)
        return resp

    async def start_activity_battle(self, request: Message, context, path: str) -> Message:
        if int(request.activity_context.kind) == 2:
            return await self._start_festival_beast_activity(request, context, path)
        await self._admit_internal(context, request, path, "guild", self.config.guild_secret)
        resp = self.protocol.message("match.StartActivityBattleResponse")
        mids = [int(x) for x in request.member_player_ids]
        act = request.activity_context
        if (
            int(request.battle_config_id) == 0
            or not 1 <= len(mids) <= MAX_TEAM_SIZE
            or len(set(mids)) != len(mids)
            or any(pid == 0 for pid in mids)
            or int(request.request_id) == 0
            or int(act.kind) != 1
            or int(act.guild_id) == 0
            or int(act.activity_id) == 0
            or int(act.initiator_player_id) != mids[0]
        ):
            resp.reject = 1  # INVALID_ARGUMENT
            return resp
        formation = await self._answer_direct_battle(
            resp,
            DirectBattleStart(
                kind=DIRECT_KIND_GUILD_TRIAL,
                owner_id=int(act.guild_id),
                request_high=0,
                request_low=int(request.request_id),
                payload=self._unsigned_payload(request),
                mode=MODE_PVE_TEAM,
                config_id=int(request.battle_config_id),
                teams=(tuple(mids),),
                ticket_prefix="act",
                activity_context=act.SerializeToString(deterministic=True),
            ),
        )
        if formation is not None:
            resp.admitted_at_ms = int(formation.created_ms)
        return resp

    async def start_guild_war_battle(self, request: Message, context, path: str) -> Message:
        """帮会全天帮战 V2 无匹配池直打入口：支持真人双侧直打（mode=9）与守旗 AI 快照踢馆（mode=10）。"""
        await self._admit_internal(context, request, path, "guild", self.config.guild_secret)
        resp = self.protocol.message("match.StartGuildWarBattleResponse")
        mode = int(request.match_mode)
        battle_config_id = int(request.battle_config_id)
        request_id = int(request.request_id)
        attackers = [int(x) for x in request.attacker_player_ids]
        defenders = [int(x) for x in request.defender_player_ids]
        act = request.activity_context
        gw = act.guild_war if act.HasField("guild_war") else None

        if (
            battle_config_id == 0
            or request_id == 0
            or mode not in (MODE_GUILD_WAR_PVP, MODE_GUILD_WAR_SIEGE)
            or not 1 <= len(attackers) <= MAX_TEAM_SIZE
            or len(set(attackers)) != len(attackers)
            or any(pid == 0 for pid in attackers)
            or int(act.kind) != BATTLE_ACTIVITY_KIND_GUILD_WAR
            or gw is None
            or int(gw.attacker_guild_id) == 0
        ):
            resp.reject = 1  # ACTIVITY_BATTLE_REJECT_INVALID_ARGUMENT
            return resp
        if mode == MODE_GUILD_WAR_PVP:
            if (
                not 1 <= len(defenders) <= MAX_TEAM_SIZE
                or len(set(defenders)) != len(defenders)
                or any(pid == 0 for pid in defenders)
                or set(attackers) & set(defenders)
                or request.ai_defender_snapshots
            ):
                resp.reject = 1
                return resp
        else:
            guards = [int(snap.player_id) for snap in request.ai_defender_snapshots]
            if (
                defenders
                or len(guards) > MAX_TEAM_SIZE
                or 0 in guards
                or len({*attackers, *guards}) != len(attackers) + len(guards)
            ):
                resp.reject = 1
                return resp

        ai_snapshots: list[Message] = []
        if mode == MODE_GUILD_WAR_SIEGE:
            for snap in request.ai_defender_snapshots:
                cloned = self.protocol.message("BattlePlayerSnapshot")
                cloned.CopyFrom(snap)
                cloned.team_index = 1
                cloned.ai_controlled = True
                ai_snapshots.append(cloned)

        await self._answer_direct_battle(
            resp,
            DirectBattleStart(
                kind=DIRECT_KIND_GUILD_WAR,
                owner_id=int(gw.attacker_guild_id),
                request_high=0,
                request_low=request_id,
                payload=self._unsigned_payload(request),
                mode=mode,
                config_id=battle_config_id,
                teams=(tuple(attackers), tuple(defenders)),
                ticket_prefix="gwar",
                activity_context=act.SerializeToString(deterministic=True),
            ),
            ai_defender_snapshots=tuple(ai_snapshots),
        )
        if resp.reject in (ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE, ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY):
            # 卡住开局的人正在打别的局时带上那一局，客户端可以一键去看
            offender_battle_id = await self.store.active_battle_id_of(resp.offender_player_id)
            if offender_battle_id:
                resp.reject = ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE
                resp.offender_battle_id = offender_battle_id
        return resp

    async def cancel_activity_battle(self, request: Message, context, path: str) -> Message:
        await self._admit_internal(context, request, path, "guild", self.config.guild_secret)
        original = request.original
        guild_id, request_id = int(original.activity_context.guild_id), int(original.request_id)
        if guild_id == 0 or request_id == 0:
            await context.abort(CODE.INVALID_ARGUMENT, "original.request_id and original.activity_context.guild_id are required")
        try:
            battle_id, cancelled, form_state, decision = await self.store.cancel_direct_battle(
                (DIRECT_KIND_GUILD_TRIAL, guild_id, 0, request_id), self._unsigned_payload(original)
            )
        except DirectIntentConflictError as exc:
            await context.abort(CODE.FAILED_PRECONDITION, str(exc))
        reply = self.protocol.message(
            "match.CancelActivityBattleResponse",
            battle_id=battle_id,
            request_cancelled=cancelled,
            formation_state=form_state,
            terminal_decision=decision,
        )
        sign_internal_reply(path, request, reply, "match", self.config.guild_secret, int(self._clock_ms()))
        return reply

    async def set_spectate_featured(self, request: Message, context, path: str) -> Message:
        await self._reject_client_on_internal(context, path)
        resp = self.protocol.message("match.SetSpectateFeaturedResponse")
        if not self.config.ops_secret or not verify_internal_hmac(
            path, request, "ops", self.config.ops_secret, int(self._clock_ms())
        ):
            resp.reject = 4  # SPECTATE_FEATURED_REJECT_DENIED
            return resp
        reject, tier = await self.spectate.set_spectate_featured(int(request.battle_id), bool(request.featured))
        if reject == 0:
            self.spectate.forget_battle(int(request.battle_id))
        resp.reject = reject
        resp.tier = tier
        return resp

    async def acquire_trial_occupancy(self, request: Message, context, path: str) -> Message:
        await self._reject_client_on_internal(context, path)
        resp = self.protocol.message("match.AcquireTrialOccupancyResponse")
        if not self.config.guild_secret or not verify_internal_hmac(
            path, request, "guild", self.config.guild_secret, int(self._clock_ms())
        ):
            resp.reject = 3  # DENIED
            return resp
        owner_id = int(request.owner_id)
        ttl_ms = int(request.ttl_ms)
        roster = [(int(r.player_id), r.account, int(r.owner_revision)) for r in request.roster]
        if owner_id == 0 or ttl_ms == 0 or not roster or any(pid == 0 for pid, _, _ in roster):
            resp.reject = 3
            return resp
        try:
            await self._release_finished_tickets([player_id for player_id, _, _ in roster])
            reject, offender = await self.store.acquire_trial_occupancy(owner_id, roster, ttl_ms)
            resp.reject = reject
            resp.offender_player_id = offender
        except Exception:
            logger.error("match AcquireTrialOccupancy failed owner_id=%d", owner_id, exc_info=True)
            resp.reject = 4  # RETRY
        return resp

    async def release_trial_occupancy(self, request: Message, context, path: str) -> Message:
        await self._reject_client_on_internal(context, path)
        resp = self.protocol.message("match.ReleaseTrialOccupancyResponse")
        if not self.config.guild_secret or not verify_internal_hmac(
            path, request, "guild", self.config.guild_secret, int(self._clock_ms())
        ):
            resp.reject = 3
            return resp
        try:
            await self.store.release_trial_occupancy(int(request.owner_id), [int(x) for x in request.player_ids])
        except Exception:
            logger.error("match ReleaseTrialOccupancy failed owner_id=%d", int(request.owner_id), exc_info=True)
            resp.reject = 4
        return resp

    async def get_battle_completion(self, request: Message, context, path: str) -> Message:
        await self._reject_client_on_internal(context, path)
        resp = self.protocol.message("match.GetBattleCompletionResponse")
        if not self.config.guild_secret or not verify_internal_hmac(
            path, request, "guild", self.config.guild_secret, int(self._clock_ms())
        ):
            resp.reject = 3
            return resp
        try:
            decision, raw = await self.store.get_battle_completion(int(request.battle_id))
            resp.decision = decision
            resp.raw_payload = raw
        except Exception:
            logger.error("match GetBattleCompletion failed battle_id=%d", int(request.battle_id), exc_info=True)
            resp.reject = 4
        return resp

    def _fill_stranded_proto(self, entry: StrandedFormationEntry) -> Message:
        f = entry.formation
        out = self.protocol.message(
            "match.StrandedFormation",
            battle_id=int(f.battle_id),
            state=int(f.state),
            operation_id=f.operation_id,
            target_instance_id=f.target_instance_id,
            preflight_instance_id=f.preflight_instance_id,
            match_mode=int(f.mode),
            config_id=int(f.config_id),
            member_count=len(f.members),
            activity=bool(f.activity_context),
            created_ms=int(f.created_ms),
            deadline_ms=int(f.deadline_ms),
            retry_at_ms=int(f.retry_at_ms),
            outcome_protocol_version=int(f.outcome_protocol_version),
            preflight_supported_version=int(f.preflight_supported_version),
            adopted_outcome_protocol_version=int(f.adopted_outcome_protocol_version),
            adopted_outcome_observed=bool(f.adopted_outcome_observed),
            create_request_bytes=len(f.create_request),
            create_decodable=entry.create_req is not None,
            formation_class=entry.formation_class,
            failed_check=entry.failed_check,
            effective_deadline_ms=entry.effective_deadline_ms,
            has_terminal_row=entry.has_terminal_row,
            terminal_decision=entry.terminal_decision,
            terminal_source_kind=entry.terminal_source_kind,
            digest=entry.digest,
            refusal=entry.refusal,
        )
        if entry.create_req is not None:
            out.create_created_at_ms = int(entry.create_req.created_at_ms)
            out.create_deadline_ms = int(entry.create_req.deadline_ms)
            out.create_admit_before_ms = int(entry.create_req.admit_before_ms)
            out.create_player_count = len(entry.create_req.players)
        for tk in entry.tickets:
            out.tickets.add(
                player_id=int(tk.player_id),
                state=int(tk.state),
                formation_id=int(tk.formation_id),
                owner_revision=int(tk.owner_revision),
            )
        return out

    async def list_stranded_formations(self, request: Message, context, path: str) -> Message:
        await self._admit_internal(
            context, request, path, "ops-formation", self.config.manual_resolution_secret
        )
        if not self.config.manual_resolution_env:
            await context.abort(CODE.PERMISSION_DENIED, "manual resolution environment not configured")
        limit = int(request.limit)
        if not 1 <= limit <= 100:
            await context.abort(CODE.INVALID_ARGUMENT, "limit must be in 1..100")
        resp = self.protocol.message("match.ListStrandedFormationsResponse", target=self.config.manual_resolution_env)
        try:
            entries, next_bid, now_ms = await self.store.list_stranded_formations(int(request.after_battle_id), limit)
            resp.next_battle_id = next_bid
            resp.now_ms = now_ms
            for entry in entries:
                resp.formations.add().CopyFrom(self._fill_stranded_proto(entry))
        except Exception:
            logger.error("match ListStrandedFormations failed", exc_info=True)
            resp.retry = True
        return resp

    async def resolve_stranded_formation(self, request: Message, context, path: str) -> Message:
        await self._admit_internal(
            context, request, path, "ops-formation", self.config.manual_resolution_secret
        )
        if not self.config.manual_resolution_env:
            await context.abort(CODE.PERMISSION_DENIED, "manual resolution environment not configured")
        battle_id = int(request.battle_id)
        mode = int(request.mode)
        if battle_id == 0 or mode not in (1, 2, 3):  # SHOW / DRY_RUN / ABORT
            await context.abort(CODE.INVALID_ARGUMENT, "invalid battle_id or mode")
        replica = socket.gethostname()
        resp = self.protocol.message(
            "match.ResolveStrandedFormationResponse",
            target=self.config.manual_resolution_env,
            replica=replica,
        )
        if mode in (2, 3):
            if request.expect_target != self.config.manual_resolution_env:
                resp.verdict = 2  # REFUSED
                resp.refusal = "target_mismatch"
                return resp
            if (
                not request.expect_digest
                or not valid_operator_text(request.operator_name, MAX_OPERATOR_BYTES, required=True)
                or not valid_operator_text(request.reason, MAX_REASON_BYTES, required=True)
            ):
                await context.abort(CODE.INVALID_ARGUMENT, "missing or invalid audit parameters")
        if mode == 3 or request.HasField("approval"):
            # 作废要双人复核：发起人就是操作人，批准号与批准人随处置落库
            try:
                approved = validate_admin_approval(
                    request.approval, operator=request.operator_name, require_operator=mode != 1,
                    allow_unapproved=self.config.manual_resolution_allow_unapproved,
                )
            except ApprovalMissingError:
                resp.verdict, resp.refusal = 2, "dual_control_approval_required"
                return resp
            except ApprovalInvalidError as exc:
                resp.verdict, resp.refusal = 2, f"dual_control_approval_invalid: {exc}"
                return resp
            if not approved:
                ADMIN_UNAPPROVED.inc()
                logger.error("[FormationManual] ABORT accepted without a dual-control approval battle_id=%d", battle_id)

        entry, now_ms = await self.store.inspect_stranded_formation(battle_id)
        resp.now_ms = now_ms
        if entry is None:
            resp.verdict = 5  # NOT_FOUND
            return resp
        resp.formation.CopyFrom(self._fill_stranded_proto(entry))
        if entry.has_terminal_row and entry.terminal_decision != OUTCOME_DECISION_UNKNOWN:
            resp.verdict = 4  # RESOLVED
            return resp
        if entry.refusal:
            resp.verdict = 2  # REFUSED
            resp.refusal = entry.refusal
            return resp
        if mode == 1:  # SHOW
            resp.verdict = 1  # ELIGIBLE
            return resp
        if entry.digest != request.expect_digest:
            resp.verdict = 3  # CHANGED
            return resp
        audit_line = (
            f"[FormationManual] mode={mode} target={self.config.manual_resolution_env} "
            f"battle_id={battle_id} operator={request.operator_name} approval_id={request.approval.approval_id!r} "
            f"approver={request.approval.approver!r} reason={request.reason}"
        )
        resp.audit_line = audit_line
        if mode == 2:  # DRY_RUN
            resp.verdict = 1
            return resp
        decision = await self.store.commit_battle_abort(
            battle_id,
            COMPLETION_SOURCE_MANUAL_ABORT,
            manual_audit={
                "action": 3,
                "formation_class": entry.formation_class,
                "failed_check": entry.failed_check,
                "operator_name": request.operator_name,
                "reason": request.reason,
                "formation_digest_before": entry.digest,
                "formation_before": entry.formation.SerializeToString(deterministic=True),
                "effective_deadline_ms": entry.effective_deadline_ms,
                "replica_instance": replica,
                "approval_id": request.approval.approval_id,
                "approver": request.approval.approver,
            },
        )
        if decision != OUTCOME_DECISION_ABORT:
            resp.verdict = 3 if decision == OUTCOME_DECISION_UNKNOWN else 4  # 核对之后变了 / 已有终局
            return resp
        self.spectate.forget_battle(battle_id)
        logger.warning("%s", audit_line)
        resp.verdict = 1  # ELIGIBLE (committed)
        return resp

    async def list_pending_battle_scripts(self, request: Message, context, path: str) -> Message:
        await self._reject_client_on_internal(context, path)
        if not self.config.ops_secret or not verify_internal_hmac(
            path, request, "ops", self.config.ops_secret, int(self._clock_ms())
        ):
            return self.protocol.message("match.ListPendingBattleScriptsResponse", reject=REVIEW_REJECT_DENIED)
        return await self.battle_scripts.list_pending_battle_scripts(request)

    async def review_battle_script(self, request: Message, context, path: str) -> Message:
        await self._reject_client_on_internal(context, path)
        if not self.config.ops_secret or not verify_internal_hmac(
            path, request, "ops", self.config.ops_secret, int(self._clock_ms())
        ):
            return self.protocol.message("match.ReviewBattleScriptResponse", reject=REVIEW_REJECT_DENIED)
        return await self.battle_scripts.review_battle_script(request)

    # -- RoleFenceParticipant RPCs --------------------------------------------------------------------

    async def _clear_settled(self, player_id: int, blocker: str) -> bool:
        """过户被已经结清、只是后台还没来得及收的东西挡住时，当场收掉；返回值不值得再判一遍。真没执行的照旧挡住。"""
        if blocker == ROLE_BLOCKER_SPECTATOR:
            return await self.spectate.leave(player_id, only_if_over=True)
        if self.outbox is None:
            return False
        if blocker == ROLE_BLOCKER_TICKET:
            await self.outbox.release_finished_tickets([player_id])
        elif blocker == ROLE_BLOCKER_SETTLEMENT:
            await self.outbox.confirm_settlements(player_id)
        else:
            return False
        return True

    async def prepare_role_freeze(self, request: Message, context, path: str) -> Message:
        await self._admit_internal(context, request, path, "coordinator", self.config.coordinator_secret)
        try:
            resp = await self.store.prepare_role_freeze(request.state, dry_run=bool(request.dry_run))
            for _ in range(3):  # 判定依次看票、在途结算、观战，各最多清一次
                if not await self._clear_settled(int(request.state.player_id), resp.blocker):
                    break
                resp = await self.store.prepare_role_freeze(request.state, dry_run=bool(request.dry_run))
            return resp
        except InvalidRoleFenceStateError as exc:
            await context.abort(CODE.INVALID_ARGUMENT, str(exc))
        except Exception:
            logger.error("match PrepareRoleFreeze failed player_id=%d", int(request.state.player_id), exc_info=True)
            return self.protocol.message("rolefence.PrepareRoleFreezeResponse", retry=True)

    async def apply_role_fence(self, request: Message, context, path: str) -> Message:
        await self._admit_internal(context, request, path, "coordinator", self.config.coordinator_secret)
        try:
            return await self.store.apply_role_fence(request.state)
        except InvalidRoleFenceStateError as exc:
            await context.abort(CODE.INVALID_ARGUMENT, str(exc))
        except Exception:
            logger.error("match ApplyRoleFence failed player_id=%d", int(request.state.player_id), exc_info=True)
            return self.protocol.message("rolefence.ApplyRoleFenceResponse", retry=True)

    async def purge_removed_role(self, request: Message, context, path: str) -> Message:
        await self._admit_internal(context, request, path, "coordinator", self.config.coordinator_secret)
        try:
            return await self.store.purge_removed_role(request.state)
        except InvalidRoleFenceStateError as exc:
            await context.abort(CODE.INVALID_ARGUMENT, str(exc))
        except Exception:
            logger.error("match PurgeRemovedRole failed player_id=%d", int(request.state.player_id), exc_info=True)
            return self.protocol.message("rolefence.PurgeRemovedRoleResponse", retry=True)


def _with_store_errors(handler: Callable[..., Awaitable[Message]]) -> Callable[..., Awaitable[Message]]:
    """处理函数没接住的两种存储错误换成状态码：角色已换主、注销或正在冻结是拒绝；库或角色目录一时读不了可以重试。"""

    @functools.wraps(handler)
    async def handle(request: Message, context, path: str) -> Message:
        try:
            return await handler(request, context, path)
        except OriginalRoleError as exc:
            await context.abort(CODE.PERMISSION_DENIED, str(exc))
        except StoreUnavailableError as exc:
            await context.abort(CODE.UNAVAILABLE, str(exc))

    return handle


class MatchServer:
    """将全部 5 组 gRPC 服务、撮合循环与发件箱装配为一个统一托管对象。"""

    def __init__(
        self,
        *,
        protocol: Protocol,
        store: MatchStore,
        config: MatchConfig,
        match_service: MatchGrpcService,
        team_service: TeamGrpcService,
        gather: GatherPipeline,
        matchmaker: Matchmaker,
        outbox: OutcomeOutboxWorker,
        spectate: SpectateManager,
        rank_publisher: RankOutboxPublisher | None = None,
        retention: MatchRetention | None = None,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self.config = config
        self.match_service = match_service
        self.team_service = team_service
        self.gather = gather
        self.matchmaker = matchmaker
        self.outbox = outbox
        self.spectate = spectate
        self.rank_publisher = rank_publisher
        self.retention = retention
        match_service.publish_team_outcome = team_service.publish_outcome
        if matchmaker.withdraw_team is None:
            matchmaker.withdraw_team = team_service.withdraw_team_launch
        self.recovery = FormationRecovery(
            store, gather, maintain_teams=team_service.maintain, on_aborted=spectate.forget_battle,
        )
        gather.on_battle_unreachable = spectate.on_battle_unreachable = self.recovery.suspect
        spectate.battle_nodes = match_service.battle_nodes
        team_service.leave_spectating = spectate.leave

    def background_loops(self) -> dict[str, Callable[[asyncio.Event], Awaitable[None]]]:
        """后台循环：名字 -> 入口，传入停止事件。每个 stable 副本都跑，各做归自己的片（``store.owned_work``）。

        canary 副本只跑可疑局的取证：可疑表记的是它自己收到的补签，别的副本看不到。其余全局循环归 stable。
        """
        loops = {"battle-loss": self.recovery.watch_instances}
        if not self.config.runs_global_background:
            return loops
        loops |= {
            "matcher": self.matchmaker.run_forever,
            "outbox": self.outbox.run_forever,
            "recovery": self.recovery.run_forever,
            "tournament": self.match_service.tournament.run_forever,
        }
        if self.rank_publisher is not None:
            loops["ranked-season"] = RankedRollover(
                self.protocol, self.store, self.match_service.ranked, self.rank_publisher,
                player_name=self.match_service.tournament.public_name,
            ).run_forever
            if self.rank_publisher.configured:
                loops["rank-publisher"] = self.rank_publisher.run_forever
        if self.retention is not None:
            loops["retention"] = self.retention.run_forever
        return loops

    def services(self) -> dict[str, dict[str, Callable]]:
        merged = self.match_service.services() | self.team_service.services()
        return {
            service: {method: _with_store_errors(handler) for method, handler in methods.items()}
            for service, methods in merged.items()
        }

    async def close(self) -> None:
        await self.match_service.close()
        await self.team_service.close()
