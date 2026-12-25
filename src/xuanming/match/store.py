"""match 与 team 权威存储抽象契约及确定性内存双胞胎（MemoryMatchStore）。

MemoryMatchStore 使用深拷贝快照事务语义（提交替换、异常整笔回滚），
与 SqlMatchStore 保持逐项一致的并发与状态机不变量，供单测和本地调试使用。
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Iterable, Protocol as TypingProtocol, runtime_checkable

from google.protobuf.message import Message

from ..protocol import Protocol
from .battle_scripts import (
    REVIEW_REJECT_INVALID,
    REVIEW_REJECT_STALE,
    REVIEW_STATE_APPROVED,
    REVIEW_STATE_PENDING,
    REVIEW_STATE_REJECTED,
    SCRIPT_ORIGIN_PLAYER,
    SCRIPT_ORIGIN_UNSPECIFIED,
    BattleScriptReviewError,
)
from .errors import (
    ActivityOutsideWindowError,
    BattleOutcomeOriginalError,
    DirectIntentConflictError,
    DirectMemberOccupiedError,
    ERR_INVALID_PARAMETER,
    ERR_RATE_LIMIT_EXCEEDED,
    ERR_MATCH_ALREADY_QUEUED,
    ERR_MATCH_BATTLE_REPORT_NOT_FOUND,
    ERR_MATCH_BATTLE_SCRIPT_LIMIT_REACHED,
    ERR_MATCH_BATTLE_SCRIPT_LOADOUT_FULL,
    ERR_MATCH_BATTLE_SCRIPT_NOT_APPROVED,
    ERR_MATCH_BATTLE_SCRIPT_NOT_FOUND,
    ERR_MATCH_BATTLE_SCRIPT_REVISION_CONFLICT,
    ERR_MATCH_CANCEL_TOO_LATE,
    ERR_MATCH_CHALLENGE_EXPIRED,
    ERR_MATCH_CHALLENGE_NOT_TARGET,
    ERR_MATCH_CHALLENGE_PENDING,
    ERR_MATCH_CHALLENGE_SELF,
    ERR_MATCH_CHALLENGE_SELF_BUSY,
    ERR_MATCH_CHALLENGE_TARGET_BUSY,
    ERR_MATCH_IN_BATTLE,
    ERR_MATCH_MODE_NOT_OPEN,
    ERR_MATCH_SPECTATE_WHILE_QUEUED,
    ERR_MATCH_TICKET_MISMATCH,
    ERR_TEAM_APPLICATION_NOT_FOUND,
    ERR_TEAM_APPOINT_NOT_LEADER,
    ERR_TEAM_APPOINT_SELF,
    ERR_TEAM_CROSS_ZONE_DENIED,
    ERR_TEAM_DISBAND_NOT_LEADER,
    ERR_TEAM_IN_MATCH,
    ERR_TEAM_INVITE_LIMIT,
    ERR_TEAM_INVITE_NOT_FOUND,
    ERR_TEAM_KICK_NOT_LEADER,
    ERR_TEAM_KICK_SELF,
    ERR_TEAM_MEMBERS_FULL,
    ERR_TEAM_MEMBER_IN_TEAM,
    ERR_TEAM_MEMBER_NOT_IN_TEAM,
    ERR_TEAM_MEMBER_NOT_READY,
    ERR_TEAM_NOT_LEADER,
    ERR_TEAM_NO_TEAM,
    ERR_TEAM_PLAYER_ID,
    ERR_TEAM_PLAYER_NOT_FOUND,
    ERR_TEAM_RATING_GAP_TOO_LARGE,
    ERR_TEAM_SIZE_EXCEEDED,
    InvalidRoleFenceStateError,
    MatchBusinessError,
    MatchError,
    OriginalRoleError,
    StoreUnavailableError,
    TeamBusinessError,
    UnterminableOriginalError,
)
from .model import (
    APPLICATION_TTL_MS,
    CHALLENGE_STATE_CLOSED,
    CHALLENGE_STATE_DECLINED,
    CHALLENGE_STATE_FORMED,
    CHALLENGE_STATE_PENDING,
    COMPLETION_SOURCE_BATTLE_RPC,
    COMPLETION_SOURCE_MANUAL_ABORT,
    DIRECT_KIND_GUILD_TRIAL,
    DIRECT_KIND_TOURNAMENT,
    FORMATION_BUILT_STATES,
    FORMATION_STATE_ABORTED,
    FORMATION_STATE_CREATED,
    FORMATION_STATE_PERSISTED,
    FORMATION_STATE_PREPARING,
    FORMATION_STATE_UNKNOWN,
    FORMATION_UNFINISHED_STATES,
    INVITE_TTL_MS,
    MAX_APPLICATIONS_PER_TEAM,
    MAX_BATTLE_REPORTS,
    MAX_INVITES_PER_PLAYER,
    MAX_TEAM_SIZE,
    MODE_PVE_TEAM,
    MODE_PVP_CHALLENGE,
    MODE_PVP_TEAM,
    MODE_SKILL_CLONE,
    OCCUPANCY_KIND_GUILD_TRIAL,
    OUTCOME_DECISION_ABORT,
    OUTCOME_DECISION_COMPLETE,
    OUTCOME_DECISION_UNKNOWN,
    RECALL_COOLDOWN_MS,
    REMOVAL_TOKEN_BIT,
    REQUEUE_DELAY_MS,
    ROLE_BLOCKER_CHALLENGE,
    ROLE_BLOCKER_OCCUPANCY,
    ROLE_BLOCKER_SETTLEMENT,
    ROLE_BLOCKER_SPECTATOR,
    ROLE_BLOCKER_TEAM,
    ROLE_BLOCKER_TEAM_APPLICATION,
    ROLE_BLOCKER_TEAM_INVITE,
    ROLE_BLOCKER_TEAM_LAUNCH,
    ROLE_BLOCKER_TICKET,
    SETTLEMENT_CONFIRM_LIMIT,
    SETTLEMENT_DISPATCH_APPLIED,
    SETTLEMENT_DISPATCH_PENDING,
    SPECTATOR_STATE_ACTIVE,
    SPECTATOR_STATE_CLOSED,
    SPECTATOR_STATE_PENDING_ADD,
    TEAM_IDLE_TTL_MS,
    TEAM_LAUNCH_CLOSED,
    TEAM_LAUNCH_FORMING,
    TEAM_LAUNCH_QUEUED,
    TEAM_REASON_MATCH_ENDED,
    TEAM_REASON_MATCH_FAILED,
    TEAM_REASON_MATCH_QUEUE_CANCELED,
    TEAM_STATE_ACTIVE,
    TEAM_STATE_DISBANDED,
    TERMINAL_OUTCOME_GRACE_MS,
    TERMINAL_OUTCOME_NO_RETRY_MS,
    TICKET_STATE_DONE,
    TICKET_STATE_FORMING,
    TICKET_STATE_QUEUED,
    TICKET_STATE_READY,
    UNKNOWN_RETRY_MS,
    VALID_TEAM_FOLLOW_FORMATIONS,
    CallerIdentity,
    DirectBattleStart,
    RoleFenceRow,
    build_battle_report_summary,
    build_direct_formation,
    classify_stranded_formation,
    completable_original,
    effective_deadline_ms,
    formation_digest,
    formation_outcome_decided,
    is_valid_uuid,
    pair_to_uuid,
    preferred_region,
    ticket_blocks_player,
    uuid_to_pair,
    valid_role_fence_state,
    validate_terminal_against_formation,
    validate_terminal_payload,
    void_settlements,
)
from .ranked_ledger import (
    freeze_queue_context,
    settle_ranked_battle,
    stamp_queue_tickets,
    track_ranked_formation,
    void_ranked_battle,
)
from .rating import is_rated_mode
from .role_fence import RoleStates, check_role_fence, check_role_fences, run_fenced
from .role_purge import purge_role_rows
from .rows import MatchTx, MemoryMatchTx
from .tactical_puzzle import record_puzzle_outcome
from .tournament_launch import (
    DEFAULT_INTERMISSION_MS,
    GAME_VOIDED,
    LAUNCH_FAILED,
    bind_launch,
    lock_launch,
    purge_tournament_leftovers,
    purge_tournament_seasons,
    release_battle,
)
from .tournament_rows import MemoryTournamentTx, TournamentTx, run_unsuspended, snapshot_tables
from .work_owner import OwnedWork, all_work

logger = logging.getLogger(__name__)

# -- 存储层结构化返回值（不可变）--------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TeamMutationOutcome:
    """队伍写操作的权威结果，供服务层构造响应并触发异步推送与场景刷新。"""

    team_id: int
    version: int
    record: Message | None
    epochs: dict[int, int]
    reason: int
    actor_id: int
    now_ms: int
    joined: tuple[int, ...] = ()
    kept: tuple[int, ...] = ()
    left: tuple[int, ...] = ()
    leader_changed: bool = False
    formation_changed: bool = False
    invited_player: int = 0
    rejected_applicant: int = 0
    revoked_invitees: tuple[int, ...] = ()
    recall_recipients: tuple[int, ...] = ()
    tip_code: int = 0  # 随快照推送的原因码
    tip_params: tuple[int, ...] = ()


@dataclass(frozen=True, slots=True)
class TeamLaunchVerdict:
    """整队开战这一单的结局：推给队员的变更原因，以及因谁撤单。"""

    reason: int
    tip_code: int = 0
    culprit_player_id: int = 0
    actor_id: int = 0  # 主动撤单的人；0 是系统撤的

    def outcome(
        self, launch: Message, version: int, record: Message | None, epochs: dict[int, int], now: int
    ) -> TeamMutationOutcome:
        return TeamMutationOutcome(
            team_id=int(launch.team_id), version=version, record=record, epochs=epochs, reason=self.reason,
            actor_id=self.actor_id, now_ms=now, kept=tuple(epochs), tip_code=self.tip_code,
            tip_params=(self.culprit_player_id,) if self.culprit_player_id else (),
        )


@dataclass(frozen=True, slots=True)
class TeamSnapshotResult:
    """玩家视角的队伍快照读结果。"""

    team_id: int
    membership_epoch: int
    version: int
    record: Message | None
    now_ms: int
    launch_state: int = 0
    launch_battle_id: int = 0
    launch_mode: int = 0
    launch_config_id: int = 0
    launch_target_size: int = 0
    launch_enqueued_ms: int = 0
    idle_expires_ms: int = 0  # 队伍闲置到这时就解散


@dataclass(frozen=True, slots=True)
class IncomingInviteInfo:
    team_id: int
    inviter_id: int
    leader_id: int
    member_count: int
    zone_id: int
    expire_at_ms: int


@dataclass(frozen=True, slots=True)
class CompletionOutboxRow:
    battle_id: int
    raw_payload: bytes
    payload_digest: bytes
    next_retry_ms: int


@dataclass(frozen=True, slots=True)
class SettlementOutboxRow:
    battle_id: int
    player_id: int
    settlement_proto: bytes
    payload_digest: bytes
    owner_account: str
    owner_revision: int
    issued_at_ms: int
    inbox_seq: int
    inbox_state: int
    dispatch_state: int
    next_retry_ms: int


@dataclass(frozen=True, slots=True)
class QueueStatusInfo:
    ticket: Message | None
    request_cancelled: bool
    now_ms: int


@dataclass(frozen=True, slots=True)
class StrandedFormationEntry:
    formation: Message
    formation_class: int
    failed_check: str
    create_req: Message | None
    effective_deadline_ms: int
    has_terminal_row: bool
    terminal_decision: int
    terminal_source_kind: int
    digest: str
    refusal: str
    tickets: tuple[Message, ...] = ()


# -- 组队与成局共享规则纯函数（MemoryMatchStore 与 SqlMatchStore 共用，防止语义分叉）----------------


def is_team_locked(rec: Message, now: int) -> bool:
    """判断队伍是否处于有效匹配锁内（对齐 Go team/rules.go locked）。"""
    if not rec.match_lock_token:
        return False
    exp = int(rec.match_lock_expire_at_ms)
    return exp == 0 or exp > now


def take_application(data: Message, player_id: int) -> list[Message]:
    """从 ``teampb.TeamAuthorityData`` 里取走一名申请人的归属原件；顺带清掉名单里已经没有的申请。"""
    waiting = {int(a.player_id) for a in data.record.applications} - {player_id}
    taken = [c.initiator for c in data.applications if int(c.player_id) == player_id]
    keep = [c for c in data.applications if int(c.player_id) in waiting]
    del data.applications[:]
    data.applications.extend(keep)
    return taken


def record_application(data: Message, caller: CallerIdentity) -> None:
    """申请时记下申请人的归属：队长批准时按它登记成员，开战才知道战果该投给谁。"""
    take_application(data, caller.player_id)
    data.applications.add(
        player_id=caller.player_id,
        initiator=dict(player_id=caller.player_id, owner_account=caller.account, owner_revision=caller.owner_revision),
    )


def lock_team_roster(rec: Message, lock_token: str, roster: list[int]) -> None:
    """开战中：名单冻结到这一局建房成功或确认没开成。"""
    rec.match_lock_token = lock_token
    rec.match_lock_expire_at_ms = 0
    rec.match_lock_roster[:] = roster


def clear_team_lock(rec: Message, lock_token: str) -> bool:
    """解开 ``lock_token`` 这一单的开战锁；已经是别的单、或本来就没锁时不动，返回假。"""
    if not rec.match_lock_token or rec.match_lock_token != lock_token:
        return False
    lock_team_roster(rec, "", [])
    return True


PARTY_RATING_GAP_CENTI = 50_000


def check_party_rating_gap(mode: int, tickets: list[Message]) -> None:
    """计分模式整队开战：队员在本模式的评分最高与最低相差超过 500 分就不收，防高分带低分刷分。"""
    ratings = [int(ticket.rating_centi) for ticket in tickets]
    if is_rated_mode(mode) and max(ratings) - min(ratings) > PARTY_RATING_GAP_CENTI:
        raise TeamBusinessError(ERR_TEAM_RATING_GAP_TOO_LARGE)


def ticket_matchable(ticket: Message, now: int) -> bool:
    return (
        int(ticket.state) == TICKET_STATE_QUEUED and int(ticket.not_before_ms) <= now and int(ticket.expires_ms) > now
    )


def settle_team_launch(launch: Message, formation_state: int, tickets: list[Message | None], now: int) -> TeamLaunchVerdict:
    """这一局有了结果，就地改好整队这一单与成员的票。

    建房成功、或没开成也不再重排的，直接关单：之后由各人自己的票挡住他自己，不用等全员结算。可以重排的整单回队列；
    有人的票已经终止或过期就整单撤出，少一个人的整队再也成不了局，放回去只会反复拖累别人。
    """
    if formation_state == FORMATION_STATE_CREATED:
        launch.state = TEAM_LAUNCH_CLOSED
        return TeamLaunchVerdict(TEAM_REASON_MATCH_ENDED)
    if int(launch.target_size) <= int(launch.member_count) and int(launch.mode) not in (MODE_PVP_TEAM, MODE_SKILL_CLONE):
        launch.state = TEAM_LAUNCH_CLOSED
        return TeamLaunchVerdict(TEAM_REASON_MATCH_FAILED)
    request_id = pair_to_uuid(int(launch.request_high), int(launch.request_low))
    mine = [t for t in tickets if t is not None and t.request_id == request_id and int(t.team_id) == int(launch.team_id)]
    ended = [t for t in mine if int(t.state) == TICKET_STATE_DONE and not t.formation_id]
    withdrawn = bool(ended) or len(mine) < len(tickets) or any(int(t.expires_ms) <= now for t in mine)
    for ticket in mine:
        ticket.state = TICKET_STATE_DONE if withdrawn else TICKET_STATE_QUEUED
        ticket.formation_id = ticket.selected_region = 0
        ticket.not_before_ms = now + REQUEUE_DELAY_MS
    launch.state = TEAM_LAUNCH_CLOSED if withdrawn else TEAM_LAUNCH_QUEUED
    launch.battle_id = 0
    launch.not_before_ms = now + REQUEUE_DELAY_MS
    if not withdrawn:
        return TeamLaunchVerdict(TEAM_REASON_MATCH_FAILED)
    culprit = next((int(t.player_id) for t in reversed(ended) if int(t.expires_ms) > now), 0)
    return TeamLaunchVerdict(TEAM_REASON_MATCH_QUEUE_CANCELED, ERR_TEAM_MEMBER_NOT_READY, culprit)


def prune_team_pending_records(rec: Message, now: int) -> tuple[set[int], set[int]]:
    """清理队伍记录里已过期的入队申请与邀请，返回被清理的 (applicant_ids, invitee_ids)。"""
    expired_apps: set[int] = set()
    keep_apps = [a for a in rec.applications if int(a.expire_at_ms) > now]
    if len(keep_apps) != len(rec.applications):
        expired_apps = {int(a.player_id) for a in rec.applications if int(a.expire_at_ms) <= now}
        del rec.applications[:]
        rec.applications.extend(keep_apps)
    expired_invs: set[int] = set()
    keep_invs = [inv for inv in rec.invites if int(inv.expire_at_ms) > now]
    if len(keep_invs) != len(rec.invites):
        expired_invs = {int(inv.invitee_id) for inv in rec.invites if int(inv.expire_at_ms) <= now}
        del rec.invites[:]
        rec.invites.extend(keep_invs)
    return expired_apps, expired_invs


def apply_invite_to_team_rule(
    rec: Message,
    *,
    caller_id: int,
    target_player_id: int,
    target_zone_id: int,
    target_in_team: bool,
    allow_cross_zone: bool,
    other_team_active_invite_count: int,
    now: int,
) -> tuple[int, set[int], set[int]]:
    """执行邀请入队规则校验并就地更新 rec.invites（对齐 Go rules.go invite + sql_mutate.go）。

    被邀请人的有效邀请上限仅按其他队伍（team_id != 本队）计数，同队重复邀请只刷新不占上限。
    返回 (expire_at_ms, expired_app_ids, expired_inv_ids)。
    """
    if int(rec.leader_id) != caller_id:
        raise TeamBusinessError(ERR_TEAM_NOT_LEADER)
    expired_apps, expired_invs = prune_team_pending_records(rec, now)
    if len(rec.members) >= MAX_TEAM_SIZE:
        raise TeamBusinessError(ERR_TEAM_MEMBERS_FULL)
    if target_in_team or any(int(m.player_id) == target_player_id for m in rec.members):
        raise TeamBusinessError(ERR_TEAM_MEMBER_IN_TEAM)
    if not allow_cross_zone and rec.zone_id and target_zone_id and int(rec.zone_id) != target_zone_id:
        raise TeamBusinessError(ERR_TEAM_CROSS_ZONE_DENIED)
    if other_team_active_invite_count >= MAX_INVITES_PER_PLAYER:
        raise TeamBusinessError(ERR_TEAM_INVITE_LIMIT)
    expire_at = now + INVITE_TTL_MS
    existing = next((inv for inv in rec.invites if int(inv.invitee_id) == target_player_id), None)
    if existing is not None:
        existing.inviter_id = caller_id
        existing.zone_id = target_zone_id
        existing.invited_at_ms = now
        existing.expire_at_ms = expire_at
    else:
        rec.invites.add(
            invitee_id=target_player_id,
            inviter_id=caller_id,
            zone_id=target_zone_id,
            invited_at_ms=now,
            expire_at_ms=expire_at,
        )
    return expire_at, expired_apps, expired_invs


def apply_kick_member_rule(
    rec: Message,
    *,
    caller_id: int,
    target_player_id: int,
    now: int,
) -> list[int]:
    """执行踢出队员规则校验并就地移除成员与重置排位预设确认（对齐 Go rules.go kick）。"""
    if int(rec.leader_id) != caller_id:
        raise TeamBusinessError(ERR_TEAM_KICK_NOT_LEADER)
    if target_player_id == caller_id:
        raise TeamBusinessError(ERR_TEAM_KICK_SELF)
    if not any(int(m.player_id) == target_player_id for m in rec.members):
        raise TeamBusinessError(ERR_TEAM_MEMBER_NOT_IN_TEAM)
    if is_team_locked(rec, now):
        raise TeamBusinessError(ERR_TEAM_IN_MATCH)
    remaining = [m for m in rec.members if int(m.player_id) != target_player_id]
    for m in remaining:
        m.ranked_preset_confirmed = False
    del rec.members[:]
    rec.members.extend(remaining)
    return [int(m.player_id) for m in rec.members]


def apply_confirm_ranked_preset_rule(
    rec: Message,
    *,
    caller_id: int,
    char_preset: int,
    pet_preset: int,
    rule_version: int,
    now: int,
) -> bool:
    """执行论剑排位预设确认规则（对齐 Go rules.go confirmRankedPreset）。

    相同选择与版本幂等返回 False（不递增 version），有变更则就地更新并返回 True。
    """
    found = next((m for m in rec.members if int(m.player_id) == caller_id), None)
    if found is None:
        raise TeamBusinessError(ERR_TEAM_NO_TEAM)
    if is_team_locked(rec, now):
        raise TeamBusinessError(ERR_TEAM_IN_MATCH)
    if (
        int(found.ranked_character_preset_id) == char_preset
        and int(found.ranked_pet_preset_id) == pet_preset
        and int(found.ranked_rule_version) == rule_version
        and bool(found.ranked_preset_confirmed)
    ):
        return False
    found.ranked_character_preset_id = char_preset
    found.ranked_pet_preset_id = pet_preset
    found.ranked_rule_version = rule_version
    found.ranked_preset_confirmed = True
    return True


def reuse_challenge(invitation: Message, challenger: CallerIdentity, config_id: int, custom_rules_payload: bytes) -> Message:
    """目标手上已有一张待应答的切磋邀请：同一个人发的同一份就回原来那张（客户端重试再推一次），否则让他等着。"""
    if (
        int(invitation.challenger_player_id) == challenger.player_id
        and invitation.challenger_account == challenger.account
        and int(invitation.challenger_revision) == challenger.owner_revision
        and int(invitation.config_id) == config_id
        and bytes(invitation.custom_rules_payload) == custom_rules_payload
    ):
        return invitation
    raise MatchBusinessError(ERR_MATCH_CHALLENGE_PENDING)


# -- 抽象存储协议 ------------------------------------------------------------------------------------


@runtime_checkable
class MatchStore(TypingProtocol):
    """match 与 team 服务的统一持久化端口，由 MemoryMatchStore 与 SqlMatchStore 共同实现。"""

    owned_work: OwnedWork  # 每类后台活归本副本的片。集群装配时接上，之后各种「取一批到期的」只看自己的片
    role_states: RoleStates | None  # 角色归属的权威状态。集群装配时接上，之后护栏副本缺行、落后都先补齐再判

    async def now_ms(self) -> int: ...
    async def next_id(self) -> int: ...

    # RoleFence
    async def get_role_fence(self, player_id: int) -> RoleFenceRow | None: ...
    async def verify_original_owner(
        self, player_id: int, account: str, owner_revision: int, *, check_freeze: bool = False
    ) -> None: ...
    async def prepare_role_freeze(self, state: Message, *, dry_run: bool = False) -> Message: ...
    async def apply_role_fence(self, state: Message) -> Message: ...
    async def purge_removed_role(self, state: Message) -> Message: ...

    # Team CRUD & TeamAuthority
    async def create_team(self, caller: CallerIdentity, zone_id: int, request_id: str) -> TeamMutationOutcome: ...
    async def get_my_team(
        self, player_id: int, *, match_request_id: str = "", caller: CallerIdentity | None = None
    ) -> TeamSnapshotResult: ...
    async def read_membership(
        self, player_id: int, *, owner_revision: int = 0
    ) -> tuple[int, int, int, Message | None]: ...
    async def apply_join_team(
        self, caller: CallerIdentity, target_player_id: int, zone_id: int, request_id: str, *, allow_cross_zone: bool
    ) -> TeamMutationOutcome: ...
    async def handle_application(
        self, caller: CallerIdentity, applicant_id: int, approve: bool, expected_team_id: int, request_id: str
    ) -> TeamMutationOutcome: ...
    async def invite_to_team(
        self,
        caller: CallerIdentity,
        target_player_id: int,
        target_zone_id: int,
        expected_team_id: int,
        request_id: str,
        *,
        allow_cross_zone: bool,
    ) -> TeamMutationOutcome: ...
    async def respond_invite(
        self, caller: CallerIdentity, team_id: int, accept: bool, zone_id: int, request_id: str
    ) -> TeamMutationOutcome: ...
    async def list_my_invites(self, player_id: int) -> tuple[list[IncomingInviteInfo], int]: ...
    async def leave_team(self, caller: CallerIdentity, expected_team_id: int, request_id: str) -> TeamMutationOutcome: ...
    async def kick_member(
        self, caller: CallerIdentity, target_player_id: int, expected_team_id: int, request_id: str
    ) -> TeamMutationOutcome: ...
    async def transfer_leader(
        self, caller: CallerIdentity, target_player_id: int, expected_team_id: int, request_id: str
    ) -> TeamMutationOutcome: ...
    async def disband_team(
        self, caller: CallerIdentity, expected_team_id: int, request_id: str
    ) -> TeamMutationOutcome: ...
    async def touch_team(self, team_id: int) -> None:
        """闲置期限重新计；已经到期的不救。"""

    async def idle_teams(self, after: tuple[int, int], limit: int) -> list[tuple[int, int]]:
        """闲置到期的队伍，按 (到期时刻, 队伍号) 从 ``after`` 之后取一页。"""

    async def expire_idle_team(self, team_id: int) -> TeamMutationOutcome | None:
        """解散一支闲置到期的队伍，返回要推给队员的变更；刚被人用过、正在开战的不动，返回空。"""

    async def confirm_ranked_preset(
        self,
        caller: CallerIdentity,
        expected_team_id: int,
        char_preset: int,
        pet_preset: int,
        rule_version: int,
        request_id: str,
    ) -> TeamMutationOutcome: ...
    async def set_team_formation(
        self,
        caller: CallerIdentity,
        expected_team_id: int,
        formation: int,
        request_id: str,
    ) -> TeamMutationOutcome: ...
    async def recall_team_members(
        self,
        caller: CallerIdentity,
        expected_team_id: int,
        request_id: str,
    ) -> TeamMutationOutcome: ...
    async def start_team_match(
        self,
        caller: CallerIdentity,
        *,
        expected_team_id: int,
        battle_config_id: int,
        mode: int,
        target_team_size: int,
        request_id: str,
        member_zones: dict[int, int],
        immediate_battle_node: tuple[int, str, str, int, str] | None,
        battle_deadline_ms: int,
        queue_ttl_ms: int,
        trial_vow_mask: int = 0,
        ranked_rule_version: int = 0,
    ) -> tuple[TeamMutationOutcome, Message | None, Message]: ...

    # Network probe
    async def save_network_plan(self, player_id: int, profile: Message, expires_ms: int) -> None: ...
    async def commit_network_profile(
        self, player_id: int, plan_id: str, binding: str, receipts: list[Message], expires_ms: int
    ) -> None: ...
    async def get_network_profile(self, player_id: int) -> tuple[Message | None, int]: ...

    # Queue & Challenge & Formation
    async def join_queue(
        self,
        caller: CallerIdentity,
        *,
        mode: int,
        config_id: int,
        team_size: int,
        zone_id: int,
        request_id: str,
        request_payload: bytes,
        network_profile: bytes,
        pool_region: int,
        queue_ttl_ms: int,
        ranked_rule_version: int = 0,
        presets: tuple[int, int] = (0, 0),
    ) -> Message:
        """单排入队；``ranked_rule_version``、``presets``（人物, 宝宝）是客户端报的排位规则版本与预设。"""

    async def cancel_queue(
        self, caller: CallerIdentity, queue_ticket: str, request_id: str
    ) -> TeamMutationOutcome | None:
        """撤掉他自己的排队；他正随整队排队时整单撤出，返回要推给队员的变更。"""

    async def get_queue_status(self, caller: CallerIdentity, request_id: str = "") -> QueueStatusInfo: ...
    async def list_queue_pools(self) -> tuple[list[tuple[int, int, int]], bool]:
        """有人排队的池 (模式, 副本, 人数档)，以及名单全不全：排队的人太多时只看一部分票。"""

    async def list_queued_tickets(self, pool: tuple[int, int, int], *, limit: int) -> list[Message]:
        """这个池里此刻能参加撮合的单排票，先来的在前。"""

    async def list_queued_team_units(
        self, pool: tuple[int, int, int], *, limit: int
    ) -> list[tuple[Message, list[Message]]]:
        """这个池里排队的整队开战单与成员属于这一单的票（票可能已经终止或过期，由调用方判），先来的在前。"""

    async def create_challenge(
        self,
        challenger: CallerIdentity,
        target_player_id: int,
        config_id: int,
        ttl_ms: int,
        *,
        custom_rules_payload: bytes = b"",
    ) -> Message: ...
    async def get_challenge(self, challenge_id: int) -> Message | None: ...
    async def respond_challenge(
        self,
        responder: CallerIdentity,
        challenge_id: int,
        accept: bool,
        *,
        battle_node: tuple[int, str, str, int, str] | None,
        battle_deadline_ms: int,
        ranked_context_for: Callable[[Message], bytes] = lambda invitation: b"",
    ) -> tuple[Message, Message | None]:
        """应战或拒战。接受时用 ``ranked_context_for(邀请)`` 冻结对局上下文，它抛业务错误就整单回滚、邀请仍待应答。"""

    async def claim_formation(
        self,
        *,
        mode: int,
        config_id: int,
        members: list[tuple[int, str, int, bool]],
        physical_region: int,
        target_node_id: int,
        target_instance_id: str,
        target_endpoint: str,
        release_track: str,
        battle_deadline_ms: int,
        requeue_on_failure: bool,
        activity_context: bytes = b"",
        team_launch_keys: list[tuple[int, int, int]] | None = None,
        tournament_context: bytes = b"",
        custom_duel_rules: bytes = b"",
        is_wuxing_tower: bool = False,
        ranked_context: bytes = b"",
        ranked_season_id: int = 0,
        jianghu_duel_context: bytes = b"",
        trial_vow_mask: int = 0,
        tactical_puzzle_context: bytes = b"",
        skip_ticket_check: bool = False,
    ) -> Message: ...
    async def mark_formation_prepared(self, battle_id: int, player_id: int, endpoint: str) -> None: ...
    async def save_formation_intent(
        self, battle_id: int, create_request_bytes: bytes, preflight_instance_id: str
    ) -> Message: ...
    async def mark_formation_created(self, battle_id: int, adopted_version: int) -> Message: ...
    async def mark_formation_unknown(self, battle_id: int) -> None:
        """建房结果不明：几秒后由恢复循环查证，不用等原来的工作租约过期。"""

    async def claim_stalled_formations(self, limit: int, lease_ms: int) -> list[Message]:
        """抢下一批没走完、工作租约又过了的成局（没到截止，或还没落库建房原件），租约续到 ``lease_ms`` 之后。"""

    async def due_expired_formations(self, limit: int) -> list[Message]:
        """已过截止加宽限、还没有终局、排期已到的成局。"""

    async def reschedule_formation(self, battle_id: int, observed_retry_ms: int, next_retry_ms: int) -> bool:
        """把下次处理的时刻改到 ``next_retry_ms``；别人已经动过这一局就不改，返回假。"""

    async def close_queued_tickets(self, limit: int, *, mode: int = 0, enqueued_before_ms: int = 0) -> int:
        """终止一页排队票，返回终止了几张。默认是过期的单排票；给了 ``mode`` 就是这个模式里那一刻之前入队的全部票。"""

    async def has_queued_tickets(self, mode: int, enqueued_before_ms: int) -> bool:
        """全服还有没有这个模式里那一刻之前入队、仍在排队的票；不看归属。"""

    async def abort_formation_pre_persist(self, battle_id: int, culprit_player_id: int = 0) -> None: ...
    async def finish_team_launches(self, player_ids: Iterable[int] | None = None) -> list[TeamMutationOutcome]:
        """成局已有结果（建房成功或没开成）的整队开战单逐个收尾，返回要推给队员的变更；不给名单就取最早的一批。"""

    async def withdraw_team_launch(
        self, key: tuple[int, int, int], tip_code: int, culprit_player_id: int = 0
    ) -> TeamMutationOutcome | None:
        """把一支还在排队的整队撤出队列；已经不在排队返回空。"""
    async def get_formation(self, battle_id: int) -> Message | None: ...
    async def list_active_formations(
        self, *, release_track: str = "stable", limit: int = 50
    ) -> list[tuple[Message, bool]]: ...
    async def set_formation_featured(self, battle_id: int, featured: bool) -> bool: ...

    # 群仙问道赛
    tournament_intermission_ms: int  # 局间换阵时长，由赛事配置目录装配；作废的一局退回换阵时用

    async def run_tournament_tx(self, work: Callable[[TournamentTx], Awaitable[Any]]) -> Any:
        """跑一个赛事事务：``work(tx)`` 出错就整笔作废。``work`` 可能因锁冲突重跑，不要在里面改外部状态。"""

    # Trial Occupancy & Activity Battles
    async def acquire_trial_occupancy(
        self, owner_id: int, roster: list[tuple[int, str, int]], ttl_ms: int
    ) -> tuple[int, int]: ...
    async def release_trial_occupancy(self, owner_id: int, player_ids: list[int]) -> None: ...
    async def find_direct_battle(self, key: tuple[int, int, int, int], payload: bytes) -> Message | None: ...
    async def direct_battle_payload(self, kind: int, owner_id: int, battle_id: int) -> bytes:
        """这一局开战请求的原件。"""

    async def start_direct_battle(
        self, start: DirectBattleStart, *, battle_node: tuple[int, str, str, int, str], battle_deadline_ms: int
    ) -> tuple[Message, bool]: ...
    async def cancel_direct_battle(
        self, key: tuple[int, int, int, int], payload: bytes
    ) -> tuple[int, bool, int, int]: ...
    async def active_battle_id_of(self, player_id: int) -> int: ...

    # Battle Outcome, Terminal Decision & Outbox
    async def commit_battle_outcome(self, req: Message) -> int: ...
    async def commit_battle_abort(
        self, battle_id: int, source_kind: int, *, manual_audit: dict | None = None
    ) -> int:
        """写作废终局，返回这一局最后的结论。人工处置时成局行与操作员核对过的不一样就什么都不写，返回未知。"""

    async def get_battle_completion(self, battle_id: int) -> tuple[int, bytes]: ...
    async def get_battle_terminal_state(self, battle_id: int) -> tuple[int, bool]: ...

    async def due_outcome_results(self, stamp_ms: int, limit: int) -> list[CompletionOutboxRow]: ...
    async def claim_outcome_result(self, battle_id: int, prev_retry_ms: int, lease_ms: int) -> bool: ...
    async def mark_outcome_result_published(self, battle_id: int, lease_ms: int) -> None: ...

    async def due_settlement_sources(
        self, stamp_ms: int, first_limit: int, waiting_limit: int
    ) -> list[SettlementOutboxRow]: ...
    async def oldest_undelivered_settlement_ms(self) -> int:
        """还没进收件箱的个人结算里最早的 issued_at_ms；一行都没有回 0。"""

    async def claim_settlement_source(
        self, battle_id: int, player_id: int, prev_retry_ms: int, lease_ms: int
    ) -> bool: ...
    async def update_settlement_source(
        self,
        battle_id: int,
        player_id: int,
        lease_ms: int,
        *,
        inbox_seq: int,
        inbox_state: int,
        dispatch_state: int,
        next_retry_ms: int,
    ) -> bool:
        """记下收件箱回执；标记为已入账时同一事务放掉这一局的票，不再投递的同时清掉原件。返回这次有没有放票。"""

    async def get_settlement_source(self, battle_id: int, player_id: int) -> SettlementOutboxRow | None: ...
    async def waiting_settlements_of(self, player_id: int) -> list[SettlementOutboxRow]:
        """他已入箱、还没销账的个人结算，按局号升序取前几行。"""

    # Battle Reports
    async def list_battle_reports(self, player_id: int) -> list[Message]: ...
    async def get_battle_report(self, player_id: int, battle_id: int, *, allow_public: bool = False) -> Message: ...

    # Spectator
    async def get_spectator(self, player_id: int) -> Message | None: ...
    async def prepare_spectator(
        self,
        caller: CallerIdentity,
        battle_id: int,
        operation_id: str,
        target_endpoint: str,
        target_instance_id: str,
        request_payload: bytes,
        add_request: bytes,
        request_id: str,
    ) -> Message: ...
    async def commit_spectator(self, player_id: int, operation_id: str) -> None: ...
    async def close_spectator(self, player_id: int, operation_id: str) -> None: ...

    # Stranded Formations
    async def list_stranded_formations(self, after_battle_id: int, limit: int) -> tuple[list[StrandedFormationEntry], int, int]: ...
    async def inspect_stranded_formation(self, battle_id: int) -> tuple[StrandedFormationEntry | None, int]: ...

    # Battle Scripts
    async def list_battle_scripts(self, player_id: int) -> list[Message]: ...
    async def list_battle_script_loadout(self, player_id: int) -> list[Message]: ...
    async def get_approved_battle_script(self, script_id: int, owner_player_id: int) -> tuple[int, bytes]: ...
    async def submit_battle_script(
        self,
        caller: CallerIdentity,
        *,
        script_id: int,
        expected_revision: int,
        content: bytes,
        max_scripts: int,
    ) -> Message: ...
    async def delete_battle_script(self, caller: CallerIdentity, script_id: int, expected_revision: int) -> None: ...
    async def set_battle_script_loadout(
        self,
        caller: CallerIdentity,
        *,
        match_mode: int,
        battle_config_id: int,
        origin: int,
        official_script_id: int,
        player_script_id: int,
        max_entries: int,
    ) -> list[Message]: ...
    async def list_pending_battle_scripts(self, limit: int) -> list[Message]: ...
    async def review_battle_script(
        self,
        *,
        script_id: int,
        revision: int,
        approve: bool,
        reviewer: str,
        reason: str,
        validate: Callable[[bytes], None] | None = None,
    ) -> None: ...

    # 评分、论剑、江湖恩怨、约战帖、残局坊（rows.py 各表）
    async def run_row_tx(self, work: Callable[[MatchTx], Awaitable[Any]]) -> Any:
        """跑一个行事务：``work(tx)`` 出错就整笔作废。``work`` 可能因锁冲突重跑，不要在里面改外部状态或等网络。"""


# -- 内存快照状态容器 --------------------------------------------------------------------------------


@dataclass
class _MemTeamRow:
    team_id: int
    version: int
    data: Message  # teampb.TeamAuthorityData
    state: int
    idle_expires_ms: int


@dataclass
class _MemMembershipRow:
    player_id: int
    team_id: int
    epoch: int


@dataclass
class _MemCompletionRow:
    battle_id: int
    raw_payload: bytes
    payload_digest: bytes
    format_version: int
    archived_ms: int
    decision: int
    source_kind: int
    placement_operation_id: str
    target_instance_id: str
    outcome_protocol_version: int
    result_published: bool
    next_retry_ms: int


@dataclass
class _MemSettlementRow:
    battle_id: int
    player_id: int
    settlement_proto: bytes
    payload_digest: bytes
    archived_ms: int
    owner_account: str
    owner_revision: int
    issued_at_ms: int
    inbox_seq: int
    inbox_state: int
    dispatch_state: int
    next_retry_ms: int


@dataclass
class _MemOccupancyRow:
    player_id: int
    owner_kind: int
    owner_id: int
    account: str
    owner_revision: int
    expires_ms: int


@dataclass
class _MemJoinIntentRow:
    player_id: int
    request_high: int
    request_low: int
    request_id: str
    ticket_record: bytes
    cancelled: bool
    owner_account: str
    owner_revision: int
    request_payload: bytes
    state: int


@dataclass
class _MemReportRow:
    battle_id: int
    created_ms: int
    match_mode: int
    battle_config_id: int
    envelope: bytes
    envelope_digest: bytes
    ref_count: int


@dataclass
class _MemState:
    role_fences: dict[int, RoleFenceRow] = field(default_factory=dict)
    teams: dict[int, _MemTeamRow] = field(default_factory=dict)
    memberships: dict[int, _MemMembershipRow] = field(default_factory=dict)
    invite_index: dict[tuple[int, int], int] = field(default_factory=dict)  # (invitee, team_id) -> expires_ms
    app_index: dict[tuple[int, int], int] = field(default_factory=dict)     # (applicant, team_id) -> expires_ms
    action_receipts: dict[tuple[int, int, int], tuple[int, bytes, str, int, TeamMutationOutcome]] = field(
        default_factory=dict
    )
    team_launches: dict[tuple[int, int, int], Message] = field(default_factory=dict)
    team_launch_roles: dict[tuple[int, int, int, int], int] = field(default_factory=dict)

    network_profiles: dict[int, tuple[bytes, int]] = field(default_factory=dict)
    tickets: dict[int, Message] = field(default_factory=dict)
    join_intents: dict[tuple[int, int, int], _MemJoinIntentRow] = field(default_factory=dict)
    occupancies: dict[int, _MemOccupancyRow] = field(default_factory=dict)
    challenges: dict[int, Message] = field(default_factory=dict)
    formations: dict[int, Message] = field(default_factory=dict)
    featured_battles: set[int] = field(default_factory=set)
    direct_intents: dict[tuple[int, int, int, int], tuple[int, bytes, bool]] = field(
        default_factory=dict
    )  # (kind, owner_id, req_high, req_low) -> (battle_id, payload, cancelled)

    completions: dict[int, _MemCompletionRow] = field(default_factory=dict)
    settlements: dict[tuple[int, int], _MemSettlementRow] = field(default_factory=dict)
    spectators: dict[int, Message] = field(default_factory=dict)
    reports: dict[int, _MemReportRow] = field(default_factory=dict)
    player_reports: dict[int, list[tuple[int, int, bytes]]] = field(default_factory=dict)  # pid -> [(created, bid, summary)]
    manual_resolutions: dict[int, dict] = field(default_factory=dict)

    # Battle Scripts
    battle_scripts: dict[int, Message] = field(default_factory=dict)  # script_id -> MatchBattleScriptRecord
    battle_script_reviews: dict[tuple[int, int], Message] = field(default_factory=dict)  # (script_id, rev) -> review
    battle_script_loadouts: dict[tuple[int, int, int], Message] = field(default_factory=dict)  # (pid, mode, cfg) -> loadout

    tournament: dict[str, dict[tuple, Any]] = field(default_factory=dict)  # 群仙问道赛：表名 -> 主键 -> 行
    rows: dict[str, dict[tuple, Any]] = field(default_factory=dict)  # rows.py 各表：表名 -> 主键 -> 行


class MemoryMatchStore:
    """确定性内存实现，与 SqlMatchStore 保持语义一致。"""

    def __init__(
        self,
        protocol: Protocol,
        *,
        clock_ms: Callable[[], int] | None = None,
        initial_id: int = 1000,
    ) -> None:
        self.protocol = protocol
        self._clock = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self._next_id = initial_id
        self._lock = asyncio.Lock()
        self._state = _MemState()
        self.tournament_intermission_ms = DEFAULT_INTERMISSION_MS
        self.role_states: RoleStates | None = None
        self.owned_work: OwnedWork = all_work  # 内存库只有一个进程在用，下面的扫描都不分片

    async def now_ms(self) -> int:
        return int(self._clock())

    async def next_id(self) -> int:
        async with self._lock:
            self._next_id += 1
            return self._next_id

    def _alloc_id_locked(self) -> int:
        self._next_id += 1
        return self._next_id

    async def _run_tx(self, fn):
        async def attempt():
            async with self._lock:
                snap = copy.deepcopy(self._state)
                result = fn(snap)
                self._state = snap
                return result

        return await run_fenced(attempt, self.role_states, self.apply_role_fence)

    # -- 群仙问道赛 -------------------------------------------------------------------------------------

    def _tournament_tx(self, s: _MemState, tables: dict[str, dict[tuple, Any]] | None = None) -> MemoryTournamentTx:
        async def check_owner(player_id: int, account: str, owner_revision: int) -> None:
            self._check_fence_locked(s, player_id, account, owner_revision)

        async def fighters(player_ids: list[int]) -> tuple[dict[int, tuple[bytes, int]], dict[int, Message]]:
            return (
                {pid: s.network_profiles[pid] for pid in player_ids if pid in s.network_profiles},
                {pid: s.tickets[pid] for pid in player_ids if pid in s.tickets},
            )

        async def removed_players(player_ids: Iterable[int], *, lock: bool = False) -> set[int]:
            return {pid for pid in player_ids if (fence := s.role_fences.get(pid)) is not None and fence.account == ""}

        return MemoryTournamentTx(
            s.tournament if tables is None else tables, self.now_ms, check_owner, fighters, removed_players
        )

    async def run_tournament_tx(self, work: Callable[[TournamentTx], Awaitable[Any]]) -> Any:
        async def attempt() -> Any:
            async with self._lock:
                tables = snapshot_tables(self._state.tournament)
                result = await work(self._tournament_tx(self._state, tables))
                self._state.tournament = tables
                return result

        return await run_fenced(attempt, self.role_states, self.apply_role_fence)

    # -- rows.py 各表 -----------------------------------------------------------------------------------

    def _row_tx(self, s: _MemState) -> MemoryMatchTx:
        async def team_of(player_id: int) -> tuple[int, int, list[int]]:
            membership = s.memberships.get(player_id)
            team = s.teams.get(membership.team_id) if membership is not None else None
            if team is None or team.state != TEAM_STATE_ACTIVE:
                return 0, player_id, [player_id]
            record = team.data.record
            return team.team_id, int(record.leader_id), sorted(int(m.player_id) for m in record.members)

        hooks = self._tournament_tx(s)
        return MemoryMatchTx(
            s.rows, s.reports, team_of, hooks.now_ms, hooks.check_owner, hooks.fighters, hooks.removed_players
        )

    async def run_row_tx(self, work: Callable[[MatchTx], Awaitable[Any]]) -> Any:
        return await self._run_tx(lambda s: run_unsuspended(work(self._row_tx(s))))

    # -- RoleFence ------------------------------------------------------------------------------------

    def _check_fence_locked(self, s: _MemState, player_id: int, account: str, owner_revision: int) -> None:
        self._check_fences_locked(s, [(player_id, account, owner_revision)])

    def _check_fences_locked(self, s: _MemState, originals: Iterable[tuple[int, str, int]]) -> None:
        check_role_fences(s.role_fences, originals, has_directory=self.role_states is not None)

    def _check_both_fences_locked(
        self, s: _MemState, caller: CallerIdentity, other: tuple[int, str, int], refusal: MatchError
    ) -> None:
        """核本人和对方的护栏；对方已注销、冻结或换了主人时抛 ``refusal``。"""
        try:
            self._check_fences_locked(s, [(caller.player_id, caller.account, caller.owner_revision), other])
        except OriginalRoleError as exc:
            if exc.player_id == caller.player_id:
                raise
            raise refusal from None

    async def get_role_fence(self, player_id: int) -> RoleFenceRow | None:
        async with self._lock:
            return self._state.role_fences.get(player_id)

    async def verify_original_owner(
        self, player_id: int, account: str, owner_revision: int, *, check_freeze: bool = False
    ) -> None:
        """入口的归属预检，只读。默认不看冻结：冻结的人照样能看自己的数据，写入在各自的事务里拒。"""
        async def attempt() -> None:
            check_role_fence(
                await self.get_role_fence(player_id), player_id, account, owner_revision,
                has_directory=self.role_states is not None, check_freeze=check_freeze,
            )

        await run_fenced(attempt, self.role_states, self.apply_role_fence)

    def _blocking_ticket(self, s: _MemState, player_id: int, now: int) -> Message | None:
        """玩家还占着的票；空闲返回 None。"""
        ticket = s.tickets.get(player_id)
        return ticket if ticket is not None and ticket_blocks_player(ticket, now) else None

    def _occupied(self, s: _MemState, player_id: int, now: int, *, own_trial: bool = False) -> bool:
        """玩家是不是被帮会历练大厅占着，或还没退出直连观战。``own_trial``：历练开战，占用就是自己的大厅登记的。"""
        occ, watching = s.occupancies.get(player_id), s.spectators.get(player_id)
        return (watching is not None and int(watching.state) != SPECTATOR_STATE_CLOSED) or (
            not own_trial and occ is not None and occ.expires_ms > now
        )

    def _pending_blocker_locked(self, s: _MemState, player_id: int, now: int, *, removing: bool) -> str:
        """挡住过户或删角的第一项。

        删角放行「已完赛、只等结算」的票与在途的个人结算：结算只改他自己的存档，冷静期他进不了游戏，永远等不到执行；
        墓碑之后票在收尾里释放，结算随角色作废。过户不放行，结算属于原主人。
        """
        ticket = self._blocking_ticket(s, player_id, now)
        if ticket is not None:
            completion = s.completions.get(int(ticket.formation_id))
            finished = completion is not None and completion.decision == OUTCOME_DECISION_COMPLETE
            if not (removing and int(ticket.state) == TICKET_STATE_READY and finished):
                return ROLE_BLOCKER_TICKET
        if not removing and any(
            pid == player_id and row.dispatch_state == SETTLEMENT_DISPATCH_PENDING
            for (_, pid), row in s.settlements.items()
        ):
            return ROLE_BLOCKER_SETTLEMENT
        mem = s.memberships.get(player_id)
        if mem is not None and mem.team_id != 0:
            return ROLE_BLOCKER_TEAM
        for blocker, index in ((ROLE_BLOCKER_TEAM_INVITE, s.invite_index), (ROLE_BLOCKER_TEAM_APPLICATION, s.app_index)):
            if any(pid == player_id and expires > now for (pid, _), expires in index.items()):
                return blocker
        for (a, h, l, pid), st in s.team_launch_roles.items():
            if pid == player_id and st != TEAM_LAUNCH_CLOSED:
                return ROLE_BLOCKER_TEAM_LAUNCH
        spec = s.spectators.get(player_id)
        if spec is not None and int(spec.state) != SPECTATOR_STATE_CLOSED:
            return ROLE_BLOCKER_SPECTATOR
        if any(
            player_id in (int(c.challenger_player_id), int(c.target_player_id))
            and int(c.state) == CHALLENGE_STATE_PENDING
            and int(c.expires_ms) > now
            for c in s.challenges.values()
        ):
            return ROLE_BLOCKER_CHALLENGE
        return ROLE_BLOCKER_OCCUPANCY if self._occupied(s, player_id, now) else ""

    async def prepare_role_freeze(self, state: Message, *, dry_run: bool = False) -> Message:
        if not valid_role_fence_state(state) or int(state.freeze_token) == 0 or bool(state.freeze_final):
            raise InvalidRoleFenceStateError("invalid RoleFenceState for PrepareRoleFreeze")
        now = await self.now_ms()
        pid = int(state.player_id)
        removing = bool(int(state.freeze_token) & REMOVAL_TOKEN_BIT)

        async with self._lock:
            if dry_run:
                blocker = self._pending_blocker_locked(self._state, pid, now, removing=removing)
                return self.protocol.message("rolefence.PrepareRoleFreezeResponse", clean=(blocker == ""), blocker=blocker)
            snap = copy.deepcopy(self._state)
            existing = snap.role_fences.get(pid)
            if existing is None or int(state.version) > existing.version:
                snap.role_fences[pid] = RoleFenceRow(
                    player_id=pid,
                    account=state.account,
                    owner_revision=int(state.owner_revision),
                    freeze_token=int(state.freeze_token),
                    freeze_final=bool(state.freeze_final),
                    version=int(state.version),
                    home_zone=int(state.home_zone),
                    updated_ms=now,
                )
            fence = snap.role_fences[pid]
            if fence.version != int(state.version) or fence.freeze_token != int(state.freeze_token):
                return self.protocol.message("rolefence.PrepareRoleFreezeResponse", stale=True)
            blocker = self._pending_blocker_locked(snap, pid, now, removing=removing)
            if blocker:
                return self.protocol.message("rolefence.PrepareRoleFreezeResponse", blocker=blocker)
            self._state = snap
            return self.protocol.message("rolefence.PrepareRoleFreezeResponse", clean=True)

    async def apply_role_fence(self, state: Message) -> Message:
        if not valid_role_fence_state(state):
            raise InvalidRoleFenceStateError("invalid RoleFenceState for ApplyRoleFence")
        now = await self.now_ms()
        pid = int(state.player_id)

        def work(s: _MemState):
            existing = s.role_fences.get(pid)
            if existing is None or int(state.version) > existing.version:
                s.role_fences[pid] = RoleFenceRow(
                    player_id=pid,
                    account=state.account,
                    owner_revision=int(state.owner_revision),
                    freeze_token=int(state.freeze_token),
                    freeze_final=bool(state.freeze_final),
                    version=int(state.version),
                    home_zone=int(state.home_zone),
                    updated_ms=now,
                )
            return self.protocol.message("rolefence.ApplyRoleFenceResponse")

        return await self._run_tx(work)

    async def purge_removed_role(self, state: Message) -> Message:
        if not valid_role_fence_state(state) or state.account != "" or int(state.freeze_token) != 0:
            raise InvalidRoleFenceStateError("PurgeRemovedRole requires tombstone state")
        now = await self.now_ms()
        pid = int(state.player_id)

        def work(s: _MemState):
            existing = s.role_fences.get(pid)
            if existing is None or int(state.version) > existing.version:
                s.role_fences[pid] = RoleFenceRow(
                    player_id=pid,
                    account="",
                    owner_revision=int(state.owner_revision),
                    freeze_token=0,
                    freeze_final=bool(state.freeze_final),
                    version=int(state.version),
                    home_zone=int(state.home_zone),
                    updated_ms=now,
                )
            fence = s.role_fences[pid]
            if fence.account != "":
                raise StoreUnavailableError("role_fence is not tombstone")
            # 走到这里还停在 3 的只会是「已完赛、只等结算」那一种（删角准备只放行它），这一局他本人的结算随角色作废
            ticket = s.tickets.get(pid)
            if ticket is not None and int(ticket.state) == TICKET_STATE_READY:
                ticket.state = TICKET_STATE_DONE
            tx = self._row_tx(s)
            released = s.player_reports.pop(pid, ())
            run_unsuspended(tx.adjust_report_refs({battle_id: -1 for _, battle_id, _ in released}))
            if run_unsuspended(purge_tournament_seasons(self._tournament_tx(s), self.protocol, pid)) or run_unsuspended(
                purge_role_rows(tx, self.protocol, pid)
            ):
                return self.protocol.message("rolefence.PurgeRemovedRoleResponse", retry=True)
            s.network_profiles.pop(pid, None)
            occupancy = s.occupancies.get(pid)
            if occupancy is not None and occupancy.expires_ms <= now:
                del s.occupancies[pid]
            spectator = s.spectators.get(pid)
            if spectator is not None and int(spectator.state) == SPECTATOR_STATE_CLOSED:
                del s.spectators[pid]
            for index in (s.invite_index, s.app_index, s.action_receipts, s.battle_script_loadouts):
                for key in [key for key in index if key[0] == pid]:
                    del index[key]
            for key in [key for key, row in s.join_intents.items() if key[0] == pid and row.state in (2, 3)]:
                del s.join_intents[key]
            for sid in [sid for sid, rec in s.battle_scripts.items() if int(rec.owner_player_id) == pid]:
                s.battle_scripts.pop(sid, None)
            more = run_unsuspended(purge_tournament_leftovers(self._tournament_tx(s), self.protocol, pid))
            return self.protocol.message("rolefence.PurgeRemovedRoleResponse", retry=more)

        return await self._run_tx(work)

    # -- Team Helpers & CRUD --------------------------------------------------------------------------

    def _bump_membership(self, s: _MemState, player_id: int, team_id: int) -> int:
        prev = s.memberships.get(player_id)
        epoch = (prev.epoch if prev is not None else 0) + 1
        s.memberships[player_id] = _MemMembershipRow(player_id=player_id, team_id=team_id, epoch=epoch)
        return epoch

    def _prune_team_pending(self, s: _MemState, team_row: _MemTeamRow, now: int) -> None:
        expired_apps, expired_invs = prune_team_pending_records(team_row.data.record, now)
        for pid in expired_apps:
            s.app_index.pop((pid, team_row.team_id), None)
        for pid in expired_invs:
            s.invite_index.pop((pid, team_row.team_id), None)

    def _epochs_for(self, s: _MemState, player_ids: list[int]) -> dict[int, int]:
        out: dict[int, int] = {}
        for pid in player_ids:
            m = s.memberships.get(pid)
            out[pid] = m.epoch if m is not None else 0
        return out

    def _team_locked(self, rec: Message, now: int) -> bool:
        return is_team_locked(rec, now)

    def _clone_msg(self, msg: Message | None) -> Message | None:
        if msg is None:
            return None
        cloned = type(msg)()
        cloned.CopyFrom(msg)
        return cloned

    def _check_receipt(
        self, s: _MemState, actor_id: int, request_id: str, method: int, payload: bytes, caller: CallerIdentity
    ) -> TeamMutationOutcome | None:
        if not is_valid_uuid(request_id):
            return None
        h, l = uuid_to_pair(request_id)
        row = s.action_receipts.get((actor_id, h, l))
        if row is None:
            return None
        r_method, r_payload, r_acct, r_rev, r_outcome = row
        if r_method != method or r_payload != payload or r_acct != caller.account or r_rev != caller.owner_revision:
            raise TeamBusinessError(ERR_INVALID_PARAMETER)
        return r_outcome

    def _save_receipt(
        self, s: _MemState, actor_id: int, request_id: str, method: int, payload: bytes, caller: CallerIdentity,
        outcome: TeamMutationOutcome,
    ) -> None:
        if not is_valid_uuid(request_id):
            return
        h, l = uuid_to_pair(request_id)
        s.action_receipts[(actor_id, h, l)] = (method, payload, caller.account, caller.owner_revision, outcome)

    def _cancel_queued_team_launch(self, s: _MemState, team_id: int) -> None:
        for key, launch in s.team_launches.items():
            if int(launch.team_id) == team_id and int(launch.state) == TEAM_LAUNCH_QUEUED:
                launch.state = TEAM_LAUNCH_CLOSED
                for (a, h, l, pid), _ in list(s.team_launch_roles.items()):
                    if (a, h, l) == key:
                        s.team_launch_roles[(a, h, l, pid)] = TEAM_LAUNCH_CLOSED
                        tk = s.tickets.get(pid)
                        if tk is not None and int(tk.state) == TICKET_STATE_QUEUED and int(tk.team_id) == team_id:
                            tk.state = TICKET_STATE_DONE

    async def create_team(self, caller: CallerIdentity, zone_id: int, request_id: str) -> TeamMutationOutcome:
        now = await self.now_ms()
        payload = b"create"

        def work(s: _MemState) -> TeamMutationOutcome:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            cached = self._check_receipt(s, caller.player_id, request_id, 1, payload, caller)
            if cached is not None:
                return cached
            mem = s.memberships.get(caller.player_id)
            if mem is not None and mem.team_id != 0:
                raise TeamBusinessError(ERR_TEAM_MEMBER_IN_TEAM)
            team_id = self._alloc_id_locked()
            data = self.protocol.message("teampb.TeamAuthorityData")
            rec = data.record
            rec.team_id = team_id
            rec.leader_id = caller.player_id
            rec.zone_id = zone_id
            rec.created_at_ms = now
            rec.next_join_seq = 2
            rec.members.add(player_id=caller.player_id, zone_id=zone_id, joined_at_ms=now, join_seq=1)
            data.members.add(
                player_id=caller.player_id, owner_account=caller.account, owner_revision=caller.owner_revision
            )
            s.teams[team_id] = _MemTeamRow(
                team_id=team_id, version=1, data=data, state=TEAM_STATE_ACTIVE, idle_expires_ms=now + TEAM_IDLE_TTL_MS
            )
            epoch = self._bump_membership(s, caller.player_id, team_id)
            outcome = TeamMutationOutcome(
                team_id=team_id,
                version=1,
                record=self._clone_msg(rec),
                epochs={caller.player_id: epoch},
                reason=1,  # CREATED
                actor_id=caller.player_id,
                now_ms=now,
                joined=(caller.player_id,),
            )
            self._save_receipt(s, caller.player_id, request_id, 1, payload, caller, outcome)
            return outcome

        return await self._run_tx(work)

    async def get_my_team(
        self, player_id: int, *, match_request_id: str = "", caller: CallerIdentity | None = None
    ) -> TeamSnapshotResult:
        if caller is not None:
            await self.verify_original_owner(caller.player_id, caller.account, caller.owner_revision)
        now = await self.now_ms()
        async with self._lock:
            s = self._state
            mem = s.memberships.get(player_id)
            team_id = mem.team_id if mem is not None else 0
            epoch = mem.epoch if mem is not None else 0
            version = idle_expires_ms = 0
            record = None
            if team_id:
                row = s.teams.get(team_id)
                if row is not None and row.state == TEAM_STATE_ACTIVE:
                    version, idle_expires_ms = row.version, row.idle_expires_ms
                    record = self._clone_msg(row.data.record)
                else:
                    team_id = 0
            launch_state = launch_battle_id = launch_mode = launch_config_id = launch_target_size = launch_enqueued_ms = 0
            if match_request_id and is_valid_uuid(match_request_id):
                h, l = uuid_to_pair(match_request_id)
                launch = s.team_launches.get((player_id, h, l))
                if launch is not None:
                    if caller is not None and (
                        launch.owner_account != caller.account or int(launch.owner_revision) != caller.owner_revision
                    ):
                        launch_state = 6
                    else:
                        launch_battle_id = int(launch.battle_id)
                        if launch_battle_id:
                            f = s.formations.get(launch_battle_id)
                            launch_state = int(f.state) if f is not None else int(launch.state)
                        else:
                            launch_state = int(launch.state)
                        launch_mode = int(launch.mode)
                        launch_config_id = int(launch.config_id)
                        launch_target_size = int(launch.target_size)
                        launch_enqueued_ms = int(launch.enqueued_ms)
            elif team_id:
                for launch in s.team_launches.values():
                    if int(launch.team_id) == team_id and int(launch.state) == TEAM_LAUNCH_QUEUED:
                        launch_state = TEAM_LAUNCH_QUEUED
                        launch_mode = int(launch.mode)
                        launch_config_id = int(launch.config_id)
                        launch_target_size = int(launch.target_size)
                        launch_enqueued_ms = int(launch.enqueued_ms)
                        break
            return TeamSnapshotResult(
                team_id=team_id,
                membership_epoch=epoch,
                version=version,
                record=record,
                now_ms=now,
                launch_state=launch_state,
                launch_battle_id=launch_battle_id,
                launch_mode=launch_mode,
                launch_config_id=launch_config_id,
                launch_target_size=launch_target_size,
                launch_enqueued_ms=launch_enqueued_ms,
                idle_expires_ms=idle_expires_ms,
            )

    async def read_membership(
        self, player_id: int, *, owner_revision: int = 0
    ) -> tuple[int, int, int, Message | None]:
        await self.verify_original_owner(player_id, "", owner_revision, check_freeze=True)
        async with self._lock:
            s = self._state
            mem = s.memberships.get(player_id)
            if mem is None or mem.team_id == 0:
                return 0, mem.epoch if mem is not None else 0, 0, None
            row = s.teams.get(mem.team_id)
            if row is None or row.state != TEAM_STATE_ACTIVE:
                return 0, mem.epoch, 0, None
            return mem.team_id, mem.epoch, row.version, self._clone_msg(row.data.record)

    async def apply_join_team(
        self, caller: CallerIdentity, target_player_id: int, zone_id: int, request_id: str, *, allow_cross_zone: bool
    ) -> TeamMutationOutcome:
        if target_player_id == 0 or target_player_id == caller.player_id:
            raise TeamBusinessError(ERR_TEAM_PLAYER_ID)
        now = await self.now_ms()
        payload = f"apply:{target_player_id}".encode()

        def work(s: _MemState) -> TeamMutationOutcome:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            cached = self._check_receipt(s, caller.player_id, request_id, 2, payload, caller)
            if cached is not None:
                return cached
            my_mem = s.memberships.get(caller.player_id)
            if my_mem is not None and my_mem.team_id != 0:
                raise TeamBusinessError(ERR_TEAM_MEMBER_IN_TEAM)
            target_mem = s.memberships.get(target_player_id)
            if target_mem is None or target_mem.team_id == 0:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            row = s.teams.get(target_mem.team_id)
            if row is None or row.state != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            self._prune_team_pending(s, row, now)
            rec = row.data.record
            if not allow_cross_zone and rec.zone_id and zone_id and int(rec.zone_id) != zone_id:
                raise TeamBusinessError(ERR_TEAM_CROSS_ZONE_DENIED)
            if len(rec.members) >= MAX_TEAM_SIZE:
                raise TeamBusinessError(ERR_TEAM_MEMBERS_FULL)
            if len(rec.applications) >= MAX_APPLICATIONS_PER_TEAM and not any(
                int(a.player_id) == caller.player_id for a in rec.applications
            ):
                raise TeamBusinessError(ERR_TEAM_INVITE_LIMIT)
            expire_at = now + APPLICATION_TTL_MS
            updated = False
            for app in rec.applications:
                if int(app.player_id) == caller.player_id:
                    app.applied_at_ms = now
                    app.expire_at_ms = expire_at
                    updated = True
                    break
            if not updated:
                rec.applications.add(
                    player_id=caller.player_id, zone_id=zone_id, applied_at_ms=now, expire_at_ms=expire_at
                )
            record_application(row.data, caller)
            s.app_index[(caller.player_id, row.team_id)] = expire_at
            row.version += 1
            row.idle_expires_ms = now + TEAM_IDLE_TTL_MS
            member_ids = [int(m.player_id) for m in rec.members]
            outcome = TeamMutationOutcome(
                team_id=row.team_id,
                version=row.version,
                record=self._clone_msg(rec),
                epochs=self._epochs_for(s, member_ids + [caller.player_id]),
                reason=8,  # APPLICATION_CHANGED
                actor_id=caller.player_id,
                now_ms=now,
                kept=tuple(member_ids),
            )
            self._save_receipt(s, caller.player_id, request_id, 2, payload, caller, outcome)
            return outcome

        return await self._run_tx(work)

    async def handle_application(
        self, caller: CallerIdentity, applicant_id: int, approve: bool, expected_team_id: int, request_id: str
    ) -> TeamMutationOutcome:
        if applicant_id == 0:
            raise TeamBusinessError(ERR_TEAM_PLAYER_ID)
        now = await self.now_ms()
        payload = f"handle_app:{applicant_id}:{int(approve)}:{expected_team_id}".encode()

        def work(s: _MemState) -> TeamMutationOutcome:
            if approve:
                self._check_both_fences_locked(
                    s, caller, (applicant_id, "", 0), TeamBusinessError(ERR_TEAM_APPLICATION_NOT_FOUND)
                )
            else:
                self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            cached = self._check_receipt(s, caller.player_id, request_id, 3, payload, caller)
            if cached is not None:
                return cached
            my_mem = s.memberships.get(caller.player_id)
            if my_mem is None or my_mem.team_id == 0 or (expected_team_id and my_mem.team_id != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            row = s.teams.get(my_mem.team_id)
            if row is None or row.state != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            rec = row.data.record
            if int(rec.leader_id) != caller.player_id:
                raise TeamBusinessError(ERR_TEAM_NOT_LEADER)
            self._prune_team_pending(s, row, now)
            app = next((a for a in rec.applications if int(a.player_id) == applicant_id), None)
            if app is None:
                raise TeamBusinessError(ERR_TEAM_APPLICATION_NOT_FOUND)
            if not approve:
                keep = [a for a in rec.applications if int(a.player_id) != applicant_id]
                del rec.applications[:]
                rec.applications.extend(keep)
                s.app_index.pop((applicant_id, row.team_id), None)
                row.version += 1
                row.idle_expires_ms = now + TEAM_IDLE_TTL_MS
                member_ids = [int(m.player_id) for m in rec.members]
                outcome = TeamMutationOutcome(
                    team_id=row.team_id,
                    version=row.version,
                    record=self._clone_msg(rec),
                    epochs=self._epochs_for(s, member_ids),
                    reason=8,
                    actor_id=caller.player_id,
                    now_ms=now,
                    kept=tuple(member_ids),
                    rejected_applicant=applicant_id,
                )
                self._save_receipt(s, caller.player_id, request_id, 3, payload, caller, outcome)
                return outcome
            if self._team_locked(rec, now):
                raise TeamBusinessError(ERR_TEAM_IN_MATCH)
            if len(rec.members) >= MAX_TEAM_SIZE:
                raise TeamBusinessError(ERR_TEAM_MEMBERS_FULL)
            app_mem = s.memberships.get(applicant_id)
            if app_mem is not None and app_mem.team_id != 0:
                raise TeamBusinessError(ERR_TEAM_MEMBER_IN_TEAM)
            self._cancel_queued_team_launch(s, row.team_id)
            for m in rec.members:
                m.ranked_preset_confirmed = False
            kept_ids = [int(m.player_id) for m in rec.members]
            seq = int(rec.next_join_seq) or (len(rec.members) + 1)
            rec.next_join_seq = seq + 1
            rec.members.add(player_id=applicant_id, zone_id=int(app.zone_id), joined_at_ms=now, join_seq=seq)
            row.data.members.extend(take_application(row.data, applicant_id))
            keep_apps = [a for a in rec.applications if int(a.player_id) != applicant_id]
            del rec.applications[:]
            rec.applications.extend(keep_apps)
            s.app_index.pop((applicant_id, row.team_id), None)
            revoked: list[int] = []
            if len(rec.members) >= MAX_TEAM_SIZE:
                revoked = [int(inv.invitee_id) for inv in rec.invites]
                del rec.invites[:]
                for inv_pid in revoked:
                    s.invite_index.pop((inv_pid, row.team_id), None)
            self._bump_membership(s, applicant_id, row.team_id)
            row.version += 1
            row.idle_expires_ms = now + TEAM_IDLE_TTL_MS
            all_ids = kept_ids + [applicant_id]
            outcome = TeamMutationOutcome(
                team_id=row.team_id,
                version=row.version,
                record=self._clone_msg(rec),
                epochs=self._epochs_for(s, all_ids),
                reason=2,  # MEMBER_JOINED
                actor_id=applicant_id,
                now_ms=now,
                joined=(applicant_id,),
                kept=tuple(kept_ids),
                revoked_invitees=tuple(revoked),
            )
            self._save_receipt(s, caller.player_id, request_id, 3, payload, caller, outcome)
            return outcome

        return await self._run_tx(work)

    async def invite_to_team(
        self,
        caller: CallerIdentity,
        target_player_id: int,
        target_zone_id: int,
        expected_team_id: int,
        request_id: str,
        *,
        allow_cross_zone: bool,
    ) -> TeamMutationOutcome:
        if target_player_id == 0 or target_player_id == caller.player_id:
            raise TeamBusinessError(ERR_TEAM_PLAYER_ID)
        now = await self.now_ms()
        payload = f"invite:{target_player_id}:{expected_team_id}".encode()

        def work(s: _MemState) -> TeamMutationOutcome:
            self._check_both_fences_locked(
                s, caller, (target_player_id, "", 0), TeamBusinessError(ERR_TEAM_PLAYER_NOT_FOUND)
            )
            cached = self._check_receipt(s, caller.player_id, request_id, 4, payload, caller)
            if cached is not None:
                return cached
            my_mem = s.memberships.get(caller.player_id)
            if my_mem is None or my_mem.team_id == 0 or (expected_team_id and my_mem.team_id != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            row = s.teams.get(my_mem.team_id)
            if row is None or row.state != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            rec = row.data.record
            target_mem = s.memberships.get(target_player_id)
            target_in_team = target_mem is not None and target_mem.team_id != 0
            other_active_invites = sum(
                1
                for (pid, tid), exp in s.invite_index.items()
                if pid == target_player_id and tid != row.team_id and exp > now
            )
            expire_at, expired_apps, expired_invs = apply_invite_to_team_rule(
                rec,
                caller_id=caller.player_id,
                target_player_id=target_player_id,
                target_zone_id=target_zone_id,
                target_in_team=target_in_team,
                allow_cross_zone=allow_cross_zone,
                other_team_active_invite_count=other_active_invites,
                now=now,
            )
            for pid in expired_apps:
                s.app_index.pop((pid, row.team_id), None)
            for pid in expired_invs:
                s.invite_index.pop((pid, row.team_id), None)
            s.invite_index[(target_player_id, row.team_id)] = expire_at
            row.version += 1
            row.idle_expires_ms = now + TEAM_IDLE_TTL_MS
            member_ids = [int(m.player_id) for m in rec.members]
            outcome = TeamMutationOutcome(
                team_id=row.team_id,
                version=row.version,
                record=self._clone_msg(rec),
                epochs=self._epochs_for(s, member_ids),
                reason=9,  # INVITE_CHANGED
                actor_id=caller.player_id,
                now_ms=now,
                kept=tuple(member_ids),
                invited_player=target_player_id,
            )
            self._save_receipt(s, caller.player_id, request_id, 4, payload, caller, outcome)
            return outcome

        return await self._run_tx(work)

    async def respond_invite(
        self, caller: CallerIdentity, team_id: int, accept: bool, zone_id: int, request_id: str
    ) -> TeamMutationOutcome:
        if team_id == 0:
            raise TeamBusinessError(ERR_TEAM_INVITE_NOT_FOUND)
        now = await self.now_ms()
        payload = f"respond_inv:{team_id}:{int(accept)}".encode()

        def work(s: _MemState) -> TeamMutationOutcome:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            cached = self._check_receipt(s, caller.player_id, request_id, 5, payload, caller)
            if cached is not None:
                return cached
            row = s.teams.get(team_id)
            if row is None or row.state != TEAM_STATE_ACTIVE:
                s.invite_index.pop((caller.player_id, team_id), None)
                raise TeamBusinessError(ERR_TEAM_INVITE_NOT_FOUND)
            self._prune_team_pending(s, row, now)
            rec = row.data.record
            inv = next((i for i in rec.invites if int(i.invitee_id) == caller.player_id), None)
            if inv is None:
                s.invite_index.pop((caller.player_id, team_id), None)
                raise TeamBusinessError(ERR_TEAM_INVITE_NOT_FOUND)
            if not accept:
                keep = [i for i in rec.invites if int(i.invitee_id) != caller.player_id]
                del rec.invites[:]
                rec.invites.extend(keep)
                s.invite_index.pop((caller.player_id, team_id), None)
                row.version += 1
                row.idle_expires_ms = now + TEAM_IDLE_TTL_MS
                member_ids = [int(m.player_id) for m in rec.members]
                outcome = TeamMutationOutcome(
                    team_id=team_id,
                    version=row.version,
                    record=self._clone_msg(rec),
                    epochs=self._epochs_for(s, member_ids + [caller.player_id]),
                    reason=9,
                    actor_id=caller.player_id,
                    now_ms=now,
                    kept=tuple(member_ids),
                )
                self._save_receipt(s, caller.player_id, request_id, 5, payload, caller, outcome)
                return outcome
            if self._team_locked(rec, now):
                raise TeamBusinessError(ERR_TEAM_IN_MATCH)
            my_mem = s.memberships.get(caller.player_id)
            if my_mem is not None and my_mem.team_id != 0:
                raise TeamBusinessError(ERR_TEAM_MEMBER_IN_TEAM)
            if len(rec.members) >= MAX_TEAM_SIZE:
                raise TeamBusinessError(ERR_TEAM_MEMBERS_FULL)
            self._cancel_queued_team_launch(s, team_id)
            for m in rec.members:
                m.ranked_preset_confirmed = False
            kept_ids = [int(m.player_id) for m in rec.members]
            seq = int(rec.next_join_seq) or (len(rec.members) + 1)
            rec.next_join_seq = seq + 1
            rec.members.add(player_id=caller.player_id, zone_id=zone_id, joined_at_ms=now, join_seq=seq)
            row.data.members.add(
                player_id=caller.player_id, owner_account=caller.account, owner_revision=caller.owner_revision
            )
            keep_inv = [i for i in rec.invites if int(i.invitee_id) != caller.player_id]
            del rec.invites[:]
            rec.invites.extend(keep_inv)
            s.invite_index.pop((caller.player_id, team_id), None)
            revoked: list[int] = []
            if len(rec.members) >= MAX_TEAM_SIZE:
                revoked = [int(i.invitee_id) for i in rec.invites]
                del rec.invites[:]
                for inv_pid in revoked:
                    s.invite_index.pop((inv_pid, team_id), None)
            self._bump_membership(s, caller.player_id, team_id)
            row.version += 1
            row.idle_expires_ms = now + TEAM_IDLE_TTL_MS
            all_ids = kept_ids + [caller.player_id]
            outcome = TeamMutationOutcome(
                team_id=team_id,
                version=row.version,
                record=self._clone_msg(rec),
                epochs=self._epochs_for(s, all_ids),
                reason=2,
                actor_id=caller.player_id,
                now_ms=now,
                joined=(caller.player_id,),
                kept=tuple(kept_ids),
                revoked_invitees=tuple(revoked),
            )
            self._save_receipt(s, caller.player_id, request_id, 5, payload, caller, outcome)
            return outcome

        return await self._run_tx(work)

    async def list_my_invites(self, player_id: int) -> tuple[list[IncomingInviteInfo], int]:
        now = await self.now_ms()
        async with self._lock:
            s = self._state
            out: list[IncomingInviteInfo] = []
            for (pid, tid), exp in list(s.invite_index.items()):
                if pid != player_id or exp <= now:
                    continue
                row = s.teams.get(tid)
                if row is None or row.state != TEAM_STATE_ACTIVE:
                    continue
                rec = row.data.record
                inv = next((i for i in rec.invites if int(i.invitee_id) == player_id and int(i.expire_at_ms) > now), None)
                if inv is None:
                    continue
                out.append(
                    IncomingInviteInfo(
                        team_id=tid,
                        inviter_id=int(inv.inviter_id),
                        leader_id=int(rec.leader_id),
                        member_count=len(rec.members),
                        zone_id=int(rec.zone_id),
                        expire_at_ms=int(inv.expire_at_ms),
                    )
                )
            out.sort(key=lambda item: item.expire_at_ms)
            return out, now

    async def leave_team(self, caller: CallerIdentity, expected_team_id: int, request_id: str) -> TeamMutationOutcome:
        now = await self.now_ms()
        payload = f"leave:{expected_team_id}".encode()

        def work(s: _MemState) -> TeamMutationOutcome:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            cached = self._check_receipt(s, caller.player_id, request_id, 6, payload, caller)
            if cached is not None:
                return cached
            mem = s.memberships.get(caller.player_id)
            if mem is None or mem.team_id == 0:
                return TeamMutationOutcome(
                    team_id=0, version=0, record=None, epochs={caller.player_id: mem.epoch if mem else 0},
                    reason=3, actor_id=caller.player_id, now_ms=now,
                )
            if expected_team_id and mem.team_id != expected_team_id:
                row = s.teams.get(mem.team_id)
                return TeamMutationOutcome(
                    team_id=mem.team_id,
                    version=row.version if row else 0,
                    record=self._clone_msg(row.data.record) if row else None,
                    epochs={caller.player_id: mem.epoch},
                    reason=0,
                    actor_id=caller.player_id,
                    now_ms=now,
                )
            row = s.teams.get(mem.team_id)
            if row is None or row.state != TEAM_STATE_ACTIVE:
                epoch = self._bump_membership(s, caller.player_id, 0)
                return TeamMutationOutcome(
                    team_id=0, version=0, record=None, epochs={caller.player_id: epoch},
                    reason=3, actor_id=caller.player_id, now_ms=now, left=(caller.player_id,),
                )
            rec = row.data.record
            if self._team_locked(rec, now):
                raise TeamBusinessError(ERR_TEAM_IN_MATCH)
            self._cancel_queued_team_launch(s, row.team_id)
            remaining = [m for m in rec.members if int(m.player_id) != caller.player_id]
            self._bump_membership(s, caller.player_id, 0)
            row.version += 1
            row.idle_expires_ms = now + TEAM_IDLE_TTL_MS
            if not remaining:
                revoked = [int(i.invitee_id) for i in rec.invites]
                for pid in revoked:
                    s.invite_index.pop((pid, row.team_id), None)
                for a in rec.applications:
                    s.app_index.pop((int(a.player_id), row.team_id), None)
                del rec.members[:]
                del rec.invites[:]
                del rec.applications[:]
                row.state = TEAM_STATE_DISBANDED
                outcome = TeamMutationOutcome(
                    team_id=row.team_id,
                    version=row.version,
                    record=None,
                    epochs=self._epochs_for(s, [caller.player_id]),
                    reason=7,  # DISBANDED
                    actor_id=caller.player_id,
                    now_ms=now,
                    left=(caller.player_id,),
                    revoked_invitees=tuple(revoked),
                )
            else:
                remaining.sort(key=lambda m: (int(m.join_seq), int(m.player_id)))
                for m in remaining:
                    m.ranked_preset_confirmed = False
                del rec.members[:]
                rec.members.extend(remaining)
                leader_changed = False
                if int(rec.leader_id) == caller.player_id:
                    rec.leader_id = int(remaining[0].player_id)
                    leader_changed = True
                kept_ids = [int(m.player_id) for m in rec.members]
                outcome = TeamMutationOutcome(
                    team_id=row.team_id,
                    version=row.version,
                    record=self._clone_msg(rec),
                    epochs=self._epochs_for(s, kept_ids + [caller.player_id]),
                    reason=3,  # MEMBER_LEFT
                    actor_id=caller.player_id,
                    now_ms=now,
                    kept=tuple(kept_ids),
                    left=(caller.player_id,),
                    leader_changed=leader_changed,
                )
            self._save_receipt(s, caller.player_id, request_id, 6, payload, caller, outcome)
            return outcome

        return await self._run_tx(work)

    async def kick_member(
        self, caller: CallerIdentity, target_player_id: int, expected_team_id: int, request_id: str
    ) -> TeamMutationOutcome:
        if target_player_id == 0:
            raise TeamBusinessError(ERR_TEAM_PLAYER_ID)
        now = await self.now_ms()
        payload = f"kick:{target_player_id}:{expected_team_id}".encode()

        def work(s: _MemState) -> TeamMutationOutcome:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            cached = self._check_receipt(s, caller.player_id, request_id, 7, payload, caller)
            if cached is not None:
                return cached
            mem = s.memberships.get(caller.player_id)
            if mem is None or mem.team_id == 0 or (expected_team_id and mem.team_id != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            row = s.teams.get(mem.team_id)
            if row is None or row.state != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            rec = row.data.record
            kept_ids = apply_kick_member_rule(
                rec,
                caller_id=caller.player_id,
                target_player_id=target_player_id,
                now=now,
            )
            self._cancel_queued_team_launch(s, row.team_id)
            self._bump_membership(s, target_player_id, 0)
            row.version += 1
            row.idle_expires_ms = now + TEAM_IDLE_TTL_MS
            outcome = TeamMutationOutcome(
                team_id=row.team_id,
                version=row.version,
                record=self._clone_msg(rec),
                epochs=self._epochs_for(s, kept_ids + [target_player_id]),
                reason=4,  # MEMBER_KICKED
                actor_id=caller.player_id,
                now_ms=now,
                kept=tuple(kept_ids),
                left=(target_player_id,),
            )
            self._save_receipt(s, caller.player_id, request_id, 7, payload, caller, outcome)
            return outcome

        return await self._run_tx(work)

    async def transfer_leader(
        self, caller: CallerIdentity, target_player_id: int, expected_team_id: int, request_id: str
    ) -> TeamMutationOutcome:
        if target_player_id == 0:
            raise TeamBusinessError(ERR_TEAM_PLAYER_ID)
        if target_player_id == caller.player_id:
            raise TeamBusinessError(ERR_TEAM_APPOINT_SELF)
        now = await self.now_ms()
        payload = f"transfer:{target_player_id}:{expected_team_id}".encode()

        def work(s: _MemState) -> TeamMutationOutcome:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            cached = self._check_receipt(s, caller.player_id, request_id, 8, payload, caller)
            if cached is not None:
                return cached
            mem = s.memberships.get(caller.player_id)
            if mem is None or mem.team_id == 0 or (expected_team_id and mem.team_id != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            row = s.teams.get(mem.team_id)
            if row is None or row.state != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            rec = row.data.record
            if int(rec.leader_id) != caller.player_id:
                raise TeamBusinessError(ERR_TEAM_APPOINT_NOT_LEADER)
            if not any(int(m.player_id) == target_player_id for m in rec.members):
                raise TeamBusinessError(ERR_TEAM_MEMBER_NOT_IN_TEAM)
            rec.leader_id = target_player_id
            row.version += 1
            row.idle_expires_ms = now + TEAM_IDLE_TTL_MS
            member_ids = [int(m.player_id) for m in rec.members]
            outcome = TeamMutationOutcome(
                team_id=row.team_id,
                version=row.version,
                record=self._clone_msg(rec),
                epochs=self._epochs_for(s, member_ids),
                reason=5,  # LEADER_TRANSFERRED
                actor_id=target_player_id,
                now_ms=now,
                kept=tuple(member_ids),
                leader_changed=True,
            )
            self._save_receipt(s, caller.player_id, request_id, 8, payload, caller, outcome)
            return outcome

        return await self._run_tx(work)

    async def disband_team(
        self, caller: CallerIdentity, expected_team_id: int, request_id: str
    ) -> TeamMutationOutcome:
        now = await self.now_ms()
        payload = f"disband:{expected_team_id}".encode()

        def work(s: _MemState) -> TeamMutationOutcome:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            cached = self._check_receipt(s, caller.player_id, request_id, 9, payload, caller)
            if cached is not None:
                return cached
            mem = s.memberships.get(caller.player_id)
            if mem is None or mem.team_id == 0 or (expected_team_id and mem.team_id != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            row = s.teams.get(mem.team_id)
            if row is None or row.state != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            rec = row.data.record
            if int(rec.leader_id) != caller.player_id:
                raise TeamBusinessError(ERR_TEAM_DISBAND_NOT_LEADER)
            if self._team_locked(rec, now):
                raise TeamBusinessError(ERR_TEAM_IN_MATCH)
            outcome = self._disband(s, row, now, actor_id=caller.player_id)
            self._save_receipt(s, caller.player_id, request_id, 9, payload, caller, outcome)
            return outcome

        return await self._run_tx(work)

    def _disband(self, s: _MemState, row: _MemTeamRow, now: int, *, actor_id: int) -> TeamMutationOutcome:
        rec = row.data.record
        self._cancel_queued_team_launch(s, row.team_id)
        member_ids = [int(m.player_id) for m in rec.members]
        revoked = [int(i.invitee_id) for i in rec.invites]
        for pid in member_ids:
            self._bump_membership(s, pid, 0)
        for pid in revoked:
            s.invite_index.pop((pid, row.team_id), None)
        for a in rec.applications:
            s.app_index.pop((int(a.player_id), row.team_id), None)
        del rec.members[:]
        del rec.invites[:]
        del rec.applications[:]
        row.state = TEAM_STATE_DISBANDED
        row.version += 1
        return TeamMutationOutcome(
            team_id=row.team_id,
            version=row.version,
            record=None,
            epochs=self._epochs_for(s, member_ids),
            reason=7,  # DISBANDED
            actor_id=actor_id,
            now_ms=now,
            left=tuple(member_ids),
            revoked_invitees=tuple(revoked),
        )

    async def touch_team(self, team_id: int) -> None:
        now = await self.now_ms()
        async with self._lock:
            row = self._state.teams.get(team_id)
            if row is not None and row.state == TEAM_STATE_ACTIVE and row.idle_expires_ms > now:
                row.idle_expires_ms = now + TEAM_IDLE_TTL_MS

    async def idle_teams(self, after: tuple[int, int], limit: int) -> list[tuple[int, int]]:
        now = await self.now_ms()
        async with self._lock:
            return sorted(
                (row.idle_expires_ms, row.team_id) for row in self._state.teams.values()
                if row.state == TEAM_STATE_ACTIVE and row.idle_expires_ms <= now
                and (row.idle_expires_ms, row.team_id) > after
            )[:limit]

    async def expire_idle_team(self, team_id: int) -> TeamMutationOutcome | None:
        now = await self.now_ms()

        def work(s: _MemState) -> TeamMutationOutcome | None:
            row = s.teams.get(team_id)
            if (
                row is None or row.state != TEAM_STATE_ACTIVE or row.idle_expires_ms > now
                or row.data.record.match_lock_token
            ):
                return None
            return self._disband(s, row, now, actor_id=0)

        return await self._run_tx(work)

    async def confirm_ranked_preset(
        self,
        caller: CallerIdentity,
        expected_team_id: int,
        char_preset: int,
        pet_preset: int,
        rule_version: int,
        request_id: str,
    ) -> TeamMutationOutcome:
        now = await self.now_ms()
        payload = f"preset:{expected_team_id}:{char_preset}:{pet_preset}:{rule_version}".encode()

        def work(s: _MemState) -> TeamMutationOutcome:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            cached = self._check_receipt(s, caller.player_id, request_id, 10, payload, caller)
            if cached is not None:
                return cached
            mem = s.memberships.get(caller.player_id)
            if mem is None or mem.team_id == 0 or (expected_team_id and mem.team_id != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            row = s.teams.get(mem.team_id)
            if row is None or row.state != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            rec = row.data.record
            changed = apply_confirm_ranked_preset_rule(
                rec,
                caller_id=caller.player_id,
                char_preset=char_preset,
                pet_preset=pet_preset,
                rule_version=rule_version,
                now=now,
            )
            if changed:
                row.version += 1
                row.idle_expires_ms = now + TEAM_IDLE_TTL_MS
            member_ids = [int(m.player_id) for m in rec.members]
            outcome = TeamMutationOutcome(
                team_id=row.team_id,
                version=row.version,
                record=self._clone_msg(rec),
                epochs=self._epochs_for(s, member_ids),
                reason=17,  # RANKED_PRESET_CONFIRMED
                actor_id=caller.player_id,
                now_ms=now,
                kept=tuple(member_ids),
            )
            self._save_receipt(s, caller.player_id, request_id, 10, payload, caller, outcome)
            return outcome

        return await self._run_tx(work)

    async def set_team_formation(
        self,
        caller: CallerIdentity,
        expected_team_id: int,
        formation: int,
        request_id: str,
    ) -> TeamMutationOutcome:
        if formation not in VALID_TEAM_FOLLOW_FORMATIONS:
            raise TeamBusinessError(ERR_INVALID_PARAMETER)
        now = await self.now_ms()
        payload = f"formation:{expected_team_id}:{formation}".encode()

        def work(s: _MemState) -> TeamMutationOutcome:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            cached = self._check_receipt(s, caller.player_id, request_id, 11, payload, caller)
            if cached is not None:
                return cached
            mem = s.memberships.get(caller.player_id)
            if mem is None or mem.team_id == 0 or (expected_team_id and mem.team_id != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            row = s.teams.get(mem.team_id)
            if row is None or row.state != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            rec = row.data.record
            if int(rec.leader_id) != caller.player_id:
                raise TeamBusinessError(ERR_TEAM_NOT_LEADER)
            if self._team_locked(rec, now):
                raise TeamBusinessError(ERR_TEAM_IN_MATCH)
            member_ids = [int(m.player_id) for m in rec.members]
            changed = int(rec.follow_formation) != formation
            if changed:
                rec.follow_formation = formation
                row.version += 1
                row.idle_expires_ms = now + TEAM_IDLE_TTL_MS
            outcome = TeamMutationOutcome(
                team_id=row.team_id,
                version=row.version,
                record=self._clone_msg(rec),
                epochs=self._epochs_for(s, member_ids),
                reason=18 if changed else 0,  # TEAM_CHANGE_REASON_FORMATION_CHANGED
                actor_id=caller.player_id,
                now_ms=now,
                kept=tuple(member_ids),
                formation_changed=changed,
            )
            self._save_receipt(s, caller.player_id, request_id, 11, payload, caller, outcome)
            return outcome

        return await self._run_tx(work)

    async def recall_team_members(
        self,
        caller: CallerIdentity,
        expected_team_id: int,
        request_id: str,
    ) -> TeamMutationOutcome:
        now = await self.now_ms()
        payload = f"recall:{expected_team_id}".encode()

        def work(s: _MemState) -> TeamMutationOutcome:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            cached = self._check_receipt(s, caller.player_id, request_id, 12, payload, caller)
            if cached is not None:
                return cached
            mem = s.memberships.get(caller.player_id)
            if mem is None or mem.team_id == 0 or (expected_team_id and mem.team_id != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            row = s.teams.get(mem.team_id)
            if row is None or row.state != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            rec = row.data.record
            if int(rec.leader_id) != caller.player_id:
                raise TeamBusinessError(ERR_TEAM_NOT_LEADER)
            last_recall = int(rec.last_recall_at_ms)
            if last_recall > 0 and now < last_recall + RECALL_COOLDOWN_MS:
                raise TeamBusinessError(ERR_RATE_LIMIT_EXCEEDED)
            rec.last_recall_at_ms = now
            row.version += 1
            row.idle_expires_ms = now + TEAM_IDLE_TTL_MS
            member_ids = [int(m.player_id) for m in rec.members]
            recipients = tuple(pid for pid in member_ids if pid != caller.player_id)
            outcome = TeamMutationOutcome(
                team_id=row.team_id,
                version=row.version,
                record=self._clone_msg(rec),
                epochs=self._epochs_for(s, member_ids),
                reason=0,
                actor_id=caller.player_id,
                now_ms=now,
                kept=tuple(member_ids),
                recall_recipients=recipients,
            )
            self._save_receipt(s, caller.player_id, request_id, 12, payload, caller, outcome)
            return outcome

        return await self._run_tx(work)

    async def start_team_match(
        self,
        caller: CallerIdentity,
        *,
        expected_team_id: int,
        battle_config_id: int,
        mode: int,
        target_team_size: int,
        request_id: str,
        member_zones: dict[int, int],
        immediate_battle_node: tuple[int, str, str, int, str] | None,
        battle_deadline_ms: int,
        queue_ttl_ms: int,
        trial_vow_mask: int = 0,
        ranked_rule_version: int = 0,
    ) -> tuple[TeamMutationOutcome, Message | None, Message]:
        now = await self.now_ms()
        req_uuid = request_id if is_valid_uuid(request_id) else str(uuid.uuid4())
        h, l = uuid_to_pair(req_uuid)

        def work(s: _MemState):
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            existing_launch = s.team_launches.get((caller.player_id, h, l))
            if existing_launch is not None:
                if (
                    existing_launch.owner_account != caller.account
                    or int(existing_launch.owner_revision) != caller.owner_revision
                ):
                    raise OriginalRoleError("team launch original owner mismatch")
                row = s.teams.get(int(existing_launch.team_id))
                rec = self._clone_msg(row.data.record) if row is not None else None
                mids = [int(m.player_id) for m in rec.members] if rec is not None else [caller.player_id]
                out = TeamMutationOutcome(
                    team_id=int(existing_launch.team_id),
                    version=row.version if row else 0,
                    record=rec,
                    epochs=self._epochs_for(s, mids),
                    reason=11 if int(existing_launch.battle_id) else 15,
                    actor_id=caller.player_id,
                    now_ms=now,
                    kept=tuple(mids),
                )
                form = s.formations.get(int(existing_launch.battle_id)) if int(existing_launch.battle_id) else None
                return out, self._clone_msg(form), self._clone_msg(existing_launch)

            mem = s.memberships.get(caller.player_id)
            if mem is None or mem.team_id == 0 or (expected_team_id and mem.team_id != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            row = s.teams.get(mem.team_id)
            if row is None or row.state != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            rec = row.data.record
            if int(rec.leader_id) != caller.player_id:
                raise TeamBusinessError(ERR_TEAM_NOT_LEADER)
            if self._team_locked(rec, now):
                raise TeamBusinessError(ERR_TEAM_IN_MATCH)
            member_ids = [int(m.player_id) for m in sorted(rec.members, key=lambda x: (int(x.join_seq), int(x.player_id)))]
            if target_team_size < len(member_ids) or target_team_size > MAX_TEAM_SIZE:
                raise TeamBusinessError(ERR_TEAM_SIZE_EXCEEDED)
            owners = {pid: self._member_owner(s, row, pid, caller) for pid in member_ids}
            try:
                self._check_fences_locked(s, [(pid, *owner) for pid, owner in owners.items()])
            except OriginalRoleError as exc:
                raise TeamBusinessError(ERR_TEAM_MEMBER_NOT_READY, exc.player_id) from None
            for pid in member_ids:
                if self._blocking_ticket(s, pid, now) is not None or self._occupied(s, pid, now):
                    raise TeamBusinessError(ERR_TEAM_MEMBER_NOT_READY, pid)

            lock_token = str(uuid.uuid4())
            is_immediate = mode == MODE_PVE_TEAM and target_team_size == len(member_ids)
            launch = self.protocol.message(
                "teampb.TeamLaunchRecord",
                actor_id=caller.player_id,
                request_high=h,
                request_low=l,
                team_id=row.team_id,
                team_version=row.version + 1,
                lock_token=lock_token,
                config_id=battle_config_id,
                target_size=target_team_size,
                member_count=len(member_ids),
                state=TEAM_LAUNCH_FORMING if is_immediate else TEAM_LAUNCH_QUEUED,
                enqueued_ms=now,
                mode=mode,
                owner_account=caller.account,
                owner_revision=caller.owner_revision,
            )
            formation = None
            if is_immediate:
                if immediate_battle_node is None:
                    raise TeamBusinessError(ERR_TEAM_MEMBER_NOT_READY, caller.player_id)
                b_node_id, b_uuid, b_endpoint, b_region, b_track = immediate_battle_node
                battle_id = self._alloc_id_locked()
                op_id = str(uuid.uuid4())
                launch.battle_id = battle_id
                rec.match_lock_token = lock_token
                rec.match_lock_expire_at_ms = 0
                del rec.match_lock_roster[:]
                rec.match_lock_roster.extend(member_ids)
                formation = self.protocol.message(
                    "match.MatchFormationRecord",
                    battle_id=battle_id,
                    operation_id=op_id,
                    state=FORMATION_STATE_PREPARING,
                    physical_region=b_region,
                    target_node_id=b_node_id,
                    target_instance_id=b_uuid,
                    target_endpoint=b_endpoint,
                    mode=mode,
                    config_id=battle_config_id,
                    created_ms=now,
                    deadline_ms=now + battle_deadline_ms,
                    retry_at_ms=now + 60_000,
                    requeue_on_failure=False,
                    release_track=b_track,
                    trial_vow_mask=int(trial_vow_mask),
                )
                for pid in member_ids:
                    tk_id = f"tk-{battle_id}-{pid}"
                    formation.members.add(player_id=pid, ticket=tk_id, team_index=0, captain=(pid == caller.player_id))
                    owner_acct, owner_rev = owners[pid]
                    s.tickets[pid] = self.protocol.message(
                        "match.MatchAuthorityTicketRecord",
                        player_id=pid,
                        ticket=tk_id,
                        request_id=req_uuid,
                        mode=mode,
                        config_id=battle_config_id,
                        team_size=target_team_size,
                        state=TICKET_STATE_FORMING,
                        enqueued_ms=now,
                        zone_id=member_zones.get(pid, int(rec.zone_id)),
                        formation_id=battle_id,
                        team_id=row.team_id,
                        expires_ms=now + queue_ttl_ms,
                        selected_region=b_region,
                        owner_account=owner_acct,
                        owner_revision=owner_rev,
                    )
                s.formations[battle_id] = formation
            else:
                queued = {}
                for pid in member_ids:
                    tk_id = f"tk-{req_uuid}-{pid}"
                    owner_acct, owner_rev = owners[pid]
                    queued[pid] = self.protocol.message(
                        "match.MatchAuthorityTicketRecord",
                        player_id=pid,
                        ticket=tk_id,
                        request_id=req_uuid,
                        mode=mode,
                        config_id=battle_config_id,
                        team_size=target_team_size,
                        state=TICKET_STATE_QUEUED,
                        enqueued_ms=now,
                        zone_id=member_zones.get(pid, int(rec.zone_id)),
                        team_id=row.team_id,
                        expires_ms=now + queue_ttl_ms,
                        owner_account=owner_acct,
                        owner_revision=owner_rev,
                    )
                run_unsuspended(stamp_queue_tickets(
                    self._row_tx(s), self.protocol, list(queued.values()), rule_version=ranked_rule_version
                ))
                check_party_rating_gap(mode, list(queued.values()))
                s.tickets.update(queued)

            s.team_launches[(caller.player_id, h, l)] = launch
            for pid in member_ids:
                s.team_launch_roles[(caller.player_id, h, l, pid)] = int(launch.state)
            row.version += 1
            row.idle_expires_ms = now + TEAM_IDLE_TTL_MS
            outcome = TeamMutationOutcome(
                team_id=row.team_id,
                version=row.version,
                record=self._clone_msg(rec),
                epochs=self._epochs_for(s, member_ids),
                reason=11 if is_immediate else 15,  # MATCH_STARTED / MATCH_QUEUED
                actor_id=caller.player_id,
                now_ms=now,
                kept=tuple(member_ids),
            )
            return outcome, self._clone_msg(formation), self._clone_msg(launch)

        return await self._run_tx(work)

    def _member_owner(
        self, s: _MemState, row: _MemTeamRow, pid: int, fallback: CallerIdentity
    ) -> tuple[str, int]:
        fence = s.role_fences.get(pid)
        if fence is not None and fence.account:
            return fence.account, fence.owner_revision
        orig = next((m for m in row.data.members if int(m.player_id) == pid), None)
        if orig is not None and orig.owner_account:
            return orig.owner_account, int(orig.owner_revision)
        if pid == fallback.player_id:
            return fallback.account, fallback.owner_revision
        return f"acct:{pid}", 1

    # -- Network Profile ------------------------------------------------------------------------------

    async def save_network_plan(self, player_id: int, profile: Message, expires_ms: int) -> None:
        raw = profile.SerializeToString(deterministic=True)

        def work(s: _MemState):
            self._check_fence_locked(s, player_id, profile.owner_account, int(profile.owner_revision))
            s.network_profiles[player_id] = (raw, expires_ms)

        await self._run_tx(work)

    async def commit_network_profile(
        self, player_id: int, plan_id: str, binding: str, receipts: list[Message], expires_ms: int
    ) -> None:
        now = await self.now_ms()

        def work(s: _MemState):
            self._check_fence_locked(s, player_id, "", 0)  # 归属由下面的 session_binding 比对
            stored = s.network_profiles.get(player_id)
            if stored is None:
                raise OriginalRoleError("network probe plan missing")
            raw, _ = stored
            profile = self.protocol.parse("match.MatchNetworkProfile", raw)
            if profile.plan_id != plan_id or profile.session_binding != binding:
                raise OriginalRoleError("network probe plan or binding mismatch")
            del profile.receipts[:]
            for r in receipts:
                profile.receipts.add().CopyFrom(r)
            encoded = profile.SerializeToString(deterministic=True)
            s.network_profiles[player_id] = (encoded, expires_ms)
            tk = s.tickets.get(player_id)
            if tk is not None and int(tk.state) == TICKET_STATE_QUEUED:
                tk.network_profile = encoded
                tk.pool_region = preferred_region(profile, now)

        await self._run_tx(work)

    async def get_network_profile(self, player_id: int) -> tuple[Message | None, int]:
        async with self._lock:
            stored = self._state.network_profiles.get(player_id)
            if stored is None:
                return None, 0
            raw, expires_ms = stored
            return self.protocol.parse("match.MatchNetworkProfile", raw), expires_ms

    # -- Queue, Challenge, Formation ------------------------------------------------------------------

    async def join_queue(
        self,
        caller: CallerIdentity,
        *,
        mode: int,
        config_id: int,
        team_size: int,
        zone_id: int,
        request_id: str,
        request_payload: bytes,
        network_profile: bytes,
        pool_region: int,
        queue_ttl_ms: int,
        ranked_rule_version: int = 0,
        presets: tuple[int, int] = (0, 0),
    ) -> Message:
        now = await self.now_ms()
        req_uuid = request_id if is_valid_uuid(request_id) else str(uuid.uuid4())
        h, l = uuid_to_pair(req_uuid)

        def work(s: _MemState) -> Message:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            intent = s.join_intents.get((caller.player_id, h, l))
            if intent is not None:
                if intent.owner_account != caller.account or intent.owner_revision != caller.owner_revision:
                    raise OriginalRoleError("join intent belongs to previous owner")
                if intent.cancelled:
                    raise MatchBusinessError(ERR_MATCH_CANCEL_TOO_LATE)
                if intent.ticket_record:
                    return self.protocol.parse("match.MatchAuthorityTicketRecord", intent.ticket_record)

            existing = self._blocking_ticket(s, caller.player_id, now)
            if existing is not None:
                queued = int(existing.state) == TICKET_STATE_QUEUED
                raise MatchBusinessError(ERR_MATCH_ALREADY_QUEUED if queued else ERR_MATCH_IN_BATTLE)
            if self._occupied(s, caller.player_id, now):
                raise MatchBusinessError(ERR_MATCH_IN_BATTLE)

            ticket_str = f"q-{self._alloc_id_locked()}-{caller.player_id}"
            ticket = self.protocol.message(
                "match.MatchAuthorityTicketRecord",
                player_id=caller.player_id,
                ticket=ticket_str,
                request_id=req_uuid,
                mode=mode,
                config_id=config_id,
                team_size=team_size,
                state=TICKET_STATE_QUEUED,
                enqueued_ms=now,
                zone_id=zone_id,
                network_profile=network_profile,
                expires_ms=now + queue_ttl_ms,
                owner_account=caller.account,
                owner_revision=caller.owner_revision,
                pool_region=pool_region,
            )
            run_unsuspended(stamp_queue_tickets(
                self._row_tx(s), self.protocol, [ticket], rule_version=ranked_rule_version, presets=presets
            ))
            s.tickets[caller.player_id] = ticket
            s.join_intents[(caller.player_id, h, l)] = _MemJoinIntentRow(
                player_id=caller.player_id,
                request_high=h,
                request_low=l,
                request_id=req_uuid,
                ticket_record=ticket.SerializeToString(deterministic=True),
                cancelled=False,
                owner_account=caller.account,
                owner_revision=caller.owner_revision,
                request_payload=request_payload,
                state=2,
            )
            return self._clone_msg(ticket)

        return await self._run_tx(work)

    async def cancel_queue(
        self, caller: CallerIdentity, queue_ticket: str, request_id: str
    ) -> TeamMutationOutcome | None:
        now = await self.now_ms()

        def work(s: _MemState) -> TeamMutationOutcome | None:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            if is_valid_uuid(request_id):
                h, l = uuid_to_pair(request_id)
                intent = s.join_intents.get((caller.player_id, h, l))
                if intent is None:
                    s.join_intents[(caller.player_id, h, l)] = _MemJoinIntentRow(
                        player_id=caller.player_id,
                        request_high=h,
                        request_low=l,
                        request_id=request_id,
                        ticket_record=b"",
                        cancelled=True,
                        owner_account=caller.account,
                        owner_revision=caller.owner_revision,
                        request_payload=b"",
                        state=3,
                    )
                else:
                    if intent.owner_account == caller.account and intent.owner_revision == caller.owner_revision:
                        intent.cancelled = True
                        intent.state = 3

            tk = s.tickets.get(caller.player_id)
            if tk is None or int(tk.state) == TICKET_STATE_DONE:
                return None
            if queue_ticket and tk.ticket != queue_ticket:
                raise MatchBusinessError(ERR_MATCH_TICKET_MISMATCH)
            if int(tk.state) in (TICKET_STATE_FORMING, TICKET_STATE_READY):
                raise MatchBusinessError(ERR_MATCH_CANCEL_TOO_LATE)
            key = next((
                (a, h, l) for (a, h, l, pid), state in s.team_launch_roles.items()
                if pid == caller.player_id and state == TEAM_LAUNCH_QUEUED
            ), None)
            tk.state = TICKET_STATE_DONE
            if key is None:
                return None
            launch, roster = s.team_launches[key], self._launch_roster(s, key)
            self._cancel_queued_team_launch(s, int(launch.team_id))
            verdict = TeamLaunchVerdict(TEAM_REASON_MATCH_QUEUE_CANCELED, actor_id=caller.player_id)
            return self._release_team_lock(s, launch, verdict, roster, now)

        return await self._run_tx(work)

    async def get_queue_status(self, caller: CallerIdentity, request_id: str = "") -> QueueStatusInfo:
        await self.verify_original_owner(caller.player_id, caller.account, caller.owner_revision)
        now = await self.now_ms()
        async with self._lock:
            s = self._state
            cancelled = False
            if is_valid_uuid(request_id):
                h, l = uuid_to_pair(request_id)
                intent = s.join_intents.get((caller.player_id, h, l))
                if intent is not None:
                    cancelled = bool(
                        intent.cancelled
                        or intent.owner_account != caller.account
                        or intent.owner_revision != caller.owner_revision
                    )
            tk = s.tickets.get(caller.player_id)
            if tk is not None and int(tk.state) == TICKET_STATE_QUEUED and int(tk.expires_ms) <= now:
                tk = None
            return QueueStatusInfo(ticket=self._clone_msg(tk), request_cancelled=cancelled, now_ms=now)

    async def list_queue_pools(self) -> tuple[list[tuple[int, int, int]], bool]:
        async with self._lock:
            tickets = self._state.tickets.values()
            return sorted({
                (int(tk.mode), int(tk.config_id), int(tk.team_size)) for tk in tickets if int(tk.state) == TICKET_STATE_QUEUED
            }), True

    async def list_queued_tickets(self, pool: tuple[int, int, int], *, limit: int) -> list[Message]:
        now = await self.now_ms()
        async with self._lock:
            rows = [
                self._clone_msg(tk)
                for tk in self._state.tickets.values()
                if (int(tk.mode), int(tk.config_id), int(tk.team_size)) == pool and int(tk.team_id) == 0
                and ticket_matchable(tk, now)
            ]
            rows.sort(key=lambda t: (int(t.enqueued_ms), int(t.player_id)))
            return rows[:limit]

    async def list_queued_team_units(
        self, pool: tuple[int, int, int], *, limit: int
    ) -> list[tuple[Message, list[Message]]]:
        async with self._lock:
            s = self._state
            keys = [
                key for key, launch in s.team_launches.items()
                if int(launch.state) == TEAM_LAUNCH_QUEUED
                and (int(launch.mode), int(launch.config_id), int(launch.target_size)) == pool
            ]
            keys.sort(key=lambda k: (int(s.team_launches[k].enqueued_ms), k))
            return [
                (self._clone_msg(s.team_launches[key]), [
                    self._clone_msg(tk) for pid in self._launch_roster(s, key)
                    if (tk := s.tickets.get(pid)) is not None and tk.request_id == pair_to_uuid(key[1], key[2])
                ])
                for key in keys[:limit]
            ]

    async def create_challenge(
        self,
        challenger: CallerIdentity,
        target_player_id: int,
        config_id: int,
        ttl_ms: int,
        *,
        custom_rules_payload: bytes = b"",
    ) -> Message:
        if target_player_id == 0 or target_player_id == challenger.player_id:
            raise MatchBusinessError(ERR_MATCH_CHALLENGE_SELF)
        now = await self.now_ms()

        def work(s: _MemState) -> Message:
            self._check_both_fences_locked(
                s, challenger, (target_player_id, "", 0), MatchBusinessError(ERR_MATCH_CHALLENGE_EXPIRED)
            )
            tk_self = s.tickets.get(challenger.player_id)
            if tk_self is not None and int(tk_self.state) in (TICKET_STATE_FORMING, TICKET_STATE_READY):
                raise MatchBusinessError(ERR_MATCH_CHALLENGE_SELF_BUSY)
            tk_target = s.tickets.get(target_player_id)
            if tk_target is not None and int(tk_target.state) in (TICKET_STATE_FORMING, TICKET_STATE_READY):
                raise MatchBusinessError(ERR_MATCH_CHALLENGE_TARGET_BUSY)
            for inv in s.challenges.values():
                if (
                    int(inv.target_player_id) == target_player_id
                    and int(inv.state) == CHALLENGE_STATE_PENDING
                    and int(inv.expires_ms) > now
                ):
                    return self._clone_msg(reuse_challenge(inv, challenger, config_id, custom_rules_payload))
            target_fence = s.role_fences.get(target_player_id)
            target_acct = target_fence.account if target_fence is not None else ""
            target_rev = target_fence.owner_revision if target_fence is not None else 0
            cid = self._alloc_id_locked()
            inv = self.protocol.message(
                "match.MatchChallengeInvitationRecord",
                challenge_id=cid,
                challenger_player_id=challenger.player_id,
                target_player_id=target_player_id,
                config_id=config_id,
                challenger_account=challenger.account,
                challenger_revision=challenger.owner_revision,
                target_account=target_acct,
                target_revision=target_rev,
                created_ms=now,
                expires_ms=now + ttl_ms,
                state=CHALLENGE_STATE_PENDING,
                custom_rules_payload=custom_rules_payload,
            )
            s.challenges[cid] = inv
            return self._clone_msg(inv)

        return await self._run_tx(work)

    async def get_challenge(self, challenge_id: int) -> Message | None:
        async with self._lock:
            invitation = self._state.challenges.get(int(challenge_id))
            return self._clone_msg(invitation) if invitation is not None else None

    async def respond_challenge(
        self,
        responder: CallerIdentity,
        challenge_id: int,
        accept: bool,
        *,
        battle_node: tuple[int, str, str, int, str] | None,
        battle_deadline_ms: int,
        ranked_context_for: Callable[[Message], bytes] = lambda invitation: b"",
    ) -> tuple[Message, Message | None]:
        now = await self.now_ms()

        def work(s: _MemState):
            inv = s.challenges.get(challenge_id)
            if inv is None:
                raise MatchBusinessError(ERR_MATCH_CHALLENGE_EXPIRED)
            self._check_both_fences_locked(
                s, responder,
                (int(inv.challenger_player_id), inv.challenger_account, int(inv.challenger_revision)),
                MatchBusinessError(ERR_MATCH_CHALLENGE_EXPIRED),
            )
            if int(inv.state) != CHALLENGE_STATE_PENDING or int(inv.expires_ms) <= now:
                raise MatchBusinessError(ERR_MATCH_CHALLENGE_EXPIRED)
            if int(inv.target_player_id) != responder.player_id:
                raise MatchBusinessError(ERR_MATCH_CHALLENGE_NOT_TARGET)
            if not accept:
                inv.state = CHALLENGE_STATE_DECLINED
                return self._clone_msg(inv), None

            for pid, err_code in (
                (responder.player_id, ERR_MATCH_CHALLENGE_SELF_BUSY),
                (int(inv.challenger_player_id), ERR_MATCH_CHALLENGE_TARGET_BUSY),
            ):
                if self._blocking_ticket(s, pid, now) is not None or self._occupied(s, pid, now):
                    raise MatchBusinessError(err_code)
            if battle_node is None:
                raise MatchBusinessError(ERR_MATCH_MODE_NOT_OPEN)

            b_node_id, b_uuid, b_endpoint, b_region, b_track = battle_node
            battle_id = self._alloc_id_locked()
            op_id = str(uuid.uuid4())
            challenger_id = int(inv.challenger_player_id)
            ranked_ctx_bytes = ranked_context_for(inv)
            formation = self.protocol.message(
                "match.MatchFormationRecord",
                battle_id=battle_id,
                operation_id=op_id,
                state=FORMATION_STATE_PREPARING,
                physical_region=b_region,
                target_node_id=b_node_id,
                target_instance_id=b_uuid,
                target_endpoint=b_endpoint,
                mode=MODE_PVP_CHALLENGE,
                config_id=int(inv.config_id),
                created_ms=now,
                deadline_ms=now + battle_deadline_ms,
                retry_at_ms=now + 60_000,
                requeue_on_failure=False,
                release_track=b_track,
                ranked_context=ranked_ctx_bytes,
                ranked_season_id=0,
                custom_duel_rules=inv.custom_rules_payload,
            )
            for pid, side, acct, rev in (
                (challenger_id, 0, inv.challenger_account, int(inv.challenger_revision)),
                (responder.player_id, 1, responder.account, responder.owner_revision),
            ):
                tk_id = f"ch-{battle_id}-{pid}"
                formation.members.add(player_id=pid, ticket=tk_id, team_index=side)
                s.tickets[pid] = self.protocol.message(
                    "match.MatchAuthorityTicketRecord",
                    player_id=pid,
                    ticket=tk_id,
                    request_id=op_id,
                    mode=MODE_PVP_CHALLENGE,
                    config_id=int(inv.config_id),
                    team_size=1,
                    state=TICKET_STATE_FORMING,
                    enqueued_ms=now,
                    formation_id=battle_id,
                    expires_ms=now + battle_deadline_ms,
                    selected_region=b_region,
                    owner_account=acct,
                    owner_revision=rev,
                )
            inv.state = CHALLENGE_STATE_FORMED
            inv.battle_id = battle_id
            s.formations[battle_id] = formation
            return self._clone_msg(inv), self._clone_msg(formation)

        return await self._run_tx(work)

    async def claim_formation(
        self,
        *,
        mode: int,
        config_id: int,
        members: list[tuple[int, str, int, bool]],
        physical_region: int,
        target_node_id: int,
        target_instance_id: str,
        target_endpoint: str,
        release_track: str,
        battle_deadline_ms: int,
        requeue_on_failure: bool,
        activity_context: bytes = b"",
        team_launch_keys: list[tuple[int, int, int]] | None = None,
        tournament_context: bytes = b"",
        custom_duel_rules: bytes = b"",
        is_wuxing_tower: bool = False,
        ranked_context: bytes = b"",
        ranked_season_id: int = 0,
        jianghu_duel_context: bytes = b"",
        trial_vow_mask: int = 0,
        tactical_puzzle_context: bytes = b"",
        skip_ticket_check: bool = False,
    ) -> Message:
        now = await self.now_ms()

        def work(s: _MemState) -> Message:
            tickets: list[Message] = []
            if not skip_ticket_check:
                try:
                    self._check_fences_locked(s, [(pid, "", 0) for pid, _, _, _ in members])
                except OriginalRoleError as exc:  # 撮合把这种错当「这一组作废」，其余的人下一轮再凑
                    raise StoreUnavailableError(f"ticket not claimable: {exc}") from None
                for pid, ticket_str, _, _ in members:
                    tk = s.tickets.get(pid)
                    if tk is None or tk.ticket != ticket_str or not ticket_matchable(tk, now):
                        raise StoreUnavailableError(f"ticket not claimable player={pid}")
                    tickets.append(tk)
            battle_id = self._alloc_id_locked()
            op_id = str(uuid.uuid4())
            formation = self.protocol.message(
                "match.MatchFormationRecord",
                battle_id=battle_id,
                operation_id=op_id,
                state=FORMATION_STATE_PREPARING,
                physical_region=physical_region,
                target_node_id=target_node_id,
                target_instance_id=target_instance_id,
                target_endpoint=target_endpoint,
                mode=mode,
                config_id=config_id,
                created_ms=now,
                deadline_ms=now + battle_deadline_ms,
                retry_at_ms=now + 60_000,
                activity_context=activity_context,
                requeue_on_failure=requeue_on_failure,
                release_track=release_track,
                ranked_context=ranked_context,
                ranked_season_id=ranked_season_id,
                tournament_context=tournament_context,
                custom_duel_rules=custom_duel_rules,
                is_wuxing_tower=is_wuxing_tower,
                jianghu_duel_context=jianghu_duel_context,
                trial_vow_mask=trial_vow_mask,
                tactical_puzzle_context=tactical_puzzle_context,
            )
            for pid, ticket_str, side, captain in members:
                formation.members.add(player_id=pid, ticket=ticket_str, team_index=side, captain=captain)
            row_tx = self._row_tx(s)
            if tickets and requeue_on_failure:
                run_unsuspended(freeze_queue_context(row_tx, self.protocol, formation, tickets))
            for tk in tickets:
                tk.state = TICKET_STATE_FORMING
                tk.formation_id = battle_id
                tk.selected_region = physical_region
            for key in team_launch_keys or ():
                launch = s.team_launches.get(key)
                roster = self._launch_roster(s, key)
                team = s.teams.get(int(launch.team_id)) if launch is not None else None
                if (
                    launch is None or int(launch.state) != TEAM_LAUNCH_QUEUED or not roster
                    or not set(roster) <= {pid for pid, _, _, _ in members}
                    or team is None or self._team_locked(team.data.record, now)
                ):
                    raise StoreUnavailableError(f"team launch not claimable actor={key[0]}")
                lock_team_roster(team.data.record, launch.lock_token, roster)
                team.version += 1
                team.idle_expires_ms = now + TEAM_IDLE_TTL_MS
                launch.battle_id = battle_id
                self._set_launch_state(s, key, TEAM_LAUNCH_FORMING)
            s.formations[battle_id] = formation
            run_unsuspended(track_ranked_formation(row_tx, battle_id, int(formation.ranked_season_id)))
            return self._clone_msg(formation)

        return await self._run_tx(work)

    @staticmethod
    def _launch_roster(s: _MemState, key: tuple[int, int, int]) -> list[int]:
        return sorted(pid for (a, h, l, pid) in s.team_launch_roles if (a, h, l) == key)

    def _set_launch_state(self, s: _MemState, key: tuple[int, int, int], state: int) -> None:
        s.team_launches[key].state = state
        for pid in self._launch_roster(s, key):
            s.team_launch_roles[(*key, pid)] = state

    async def mark_formation_prepared(self, battle_id: int, player_id: int, endpoint: str) -> None:
        def work(s: _MemState):
            f = s.formations.get(battle_id)
            if f is None:
                return
            for p in f.prepared:
                if int(p.player_id) == player_id:
                    p.endpoint = endpoint
                    return
            f.prepared.add(player_id=player_id, endpoint=endpoint)

        await self._run_tx(work)

    async def save_formation_intent(
        self, battle_id: int, create_request_bytes: bytes, preflight_instance_id: str
    ) -> Message:
        def work(s: _MemState) -> Message:
            f = s.formations.get(battle_id)
            if f is None or int(f.state) != FORMATION_STATE_PREPARING:
                raise StoreUnavailableError(f"formation not in preparing state battle={battle_id}")
            candidate = self._clone_msg(f)
            candidate.create_request = create_request_bytes
            candidate.outcome_protocol_version = 1
            candidate.preflight_supported_version = 1
            candidate.preflight_instance_id = preflight_instance_id
            try:
                completable_original(self.protocol, candidate)
            except ValueError as exc:
                raise UnterminableOriginalError(str(exc)) from exc
            f.CopyFrom(candidate)
            f.state = FORMATION_STATE_PERSISTED
            return self._clone_msg(f)

        return await self._run_tx(work)

    async def mark_formation_created(self, battle_id: int, adopted_version: int) -> Message:
        def work(s: _MemState) -> Message:
            f = s.formations.get(battle_id)
            if f is None:
                raise StoreUnavailableError(f"formation missing battle={battle_id}")
            if not (int(f.state) == FORMATION_STATE_ABORTED or formation_outcome_decided(f)):
                f.state = FORMATION_STATE_CREATED
                f.retry_at_ms = int(f.deadline_ms) + TERMINAL_OUTCOME_GRACE_MS
                f.adopted_outcome_protocol_version = adopted_version
                f.adopted_outcome_observed = True
                for m in f.members:
                    tk = s.tickets.get(int(m.player_id))
                    if tk is not None and int(tk.formation_id) == battle_id and int(tk.state) == TICKET_STATE_FORMING:
                        tk.state = TICKET_STATE_READY
            return self._clone_msg(f)

        return await self._run_tx(work)

    async def mark_formation_unknown(self, battle_id: int) -> None:
        now = await self.now_ms()

        def work(s: _MemState):
            f = s.formations.get(battle_id)
            if f is not None and int(f.state) in FORMATION_UNFINISHED_STATES:
                f.state = FORMATION_STATE_UNKNOWN
                f.retry_at_ms = now + UNKNOWN_RETRY_MS

        await self._run_tx(work)

    async def claim_stalled_formations(self, limit: int, lease_ms: int) -> list[Message]:
        now = await self.now_ms()

        def work(s: _MemState) -> list[Message]:
            due = sorted(
                (
                    f for f in s.formations.values()
                    if int(f.state) in FORMATION_UNFINISHED_STATES and int(f.retry_at_ms) <= now
                    and (int(f.deadline_ms) > now or int(f.state) == FORMATION_STATE_PREPARING)
                ),
                key=lambda f: (int(f.retry_at_ms), int(f.battle_id)),
            )[:limit]
            for f in due:
                f.retry_at_ms = now + lease_ms
            return [self._clone_msg(f) for f in due]

        return await self._run_tx(work)

    async def due_expired_formations(self, limit: int) -> list[Message]:
        now = await self.now_ms()
        async with self._lock:
            due = sorted(
                (
                    f for bid, f in self._state.formations.items()
                    if int(f.state) in FORMATION_BUILT_STATES and f.create_request and int(f.retry_at_ms) <= now
                    and int(f.deadline_ms) + TERMINAL_OUTCOME_GRACE_MS <= now and bid not in self._state.completions
                ),
                key=lambda f: (int(f.retry_at_ms), int(f.battle_id)),
            )
            return [self._clone_msg(f) for f in due[:limit]]

    async def reschedule_formation(self, battle_id: int, observed_retry_ms: int, next_retry_ms: int) -> bool:
        def work(s: _MemState) -> bool:
            f = s.formations.get(battle_id)
            if f is None or formation_outcome_decided(f) or int(f.retry_at_ms) != observed_retry_ms:
                return False
            f.retry_at_ms = next_retry_ms
            return True

        return await self._run_tx(work)

    async def close_queued_tickets(self, limit: int, *, mode: int = 0, enqueued_before_ms: int = 0) -> int:
        now = await self.now_ms()

        def work(s: _MemState) -> int:
            dead = sorted(
                (
                    t for t in s.tickets.values() if int(t.state) == TICKET_STATE_QUEUED and (
                        int(t.mode) == mode and int(t.enqueued_ms) < enqueued_before_ms if mode
                        else int(t.team_id) == 0 and int(t.expires_ms) <= now
                    )
                ),
                key=lambda t: (int(t.enqueued_ms), int(t.player_id)),
            )[:limit]
            for ticket in dead:
                ticket.state = TICKET_STATE_DONE
            return len(dead)

        return await self._run_tx(work)

    async def has_queued_tickets(self, mode: int, enqueued_before_ms: int) -> bool:
        return any(
            int(t.state) == TICKET_STATE_QUEUED and int(t.mode) == mode and int(t.enqueued_ms) < enqueued_before_ms
            for t in self._state.tickets.values()
        )

    async def abort_formation_pre_persist(self, battle_id: int, culprit_player_id: int = 0) -> None:
        now = await self.now_ms()

        def work(s: _MemState):
            f = s.formations.get(battle_id)
            if f is None or formation_outcome_decided(f):
                return
            f.state = FORMATION_STATE_ABORTED
            for m in f.members:
                pid = int(m.player_id)
                tk = s.tickets.get(pid)
                if tk is None or tk.ticket != m.ticket or int(tk.formation_id) != battle_id:
                    continue
                if f.requeue_on_failure:
                    tk.state = TICKET_STATE_DONE if pid == culprit_player_id else TICKET_STATE_QUEUED
                    tk.formation_id = tk.selected_region = 0
                    tk.not_before_ms = now + REQUEUE_DELAY_MS
                else:
                    tk.state = TICKET_STATE_DONE
            run_unsuspended(release_battle(
                self._tournament_tx(s), f, LAUNCH_FAILED, self.tournament_intermission_ms, (culprit_player_id,)
            ))
            run_unsuspended(settle_ranked_battle(self._row_tx(s), self.protocol, battle_id, int(f.ranked_season_id)))

        await self._run_tx(work)

    async def finish_team_launches(self, player_ids: Iterable[int] | None = None) -> list[TeamMutationOutcome]:
        now = await self.now_ms()
        wanted = None if player_ids is None else set(player_ids)

        def work(s: _MemState) -> list[TeamMutationOutcome]:
            done = []
            for key, launch in s.team_launches.items():
                formation = s.formations.get(int(launch.battle_id))
                roster = self._launch_roster(s, key)
                if (
                    int(launch.state) != TEAM_LAUNCH_FORMING
                    or formation is None or int(formation.state) not in (FORMATION_STATE_CREATED, FORMATION_STATE_ABORTED)
                    or (wanted is not None and wanted.isdisjoint(roster))
                ):
                    continue
                verdict = settle_team_launch(launch, int(formation.state), [s.tickets.get(pid) for pid in roster], now)
                self._set_launch_state(s, key, int(launch.state))
                done.append(self._release_team_lock(s, launch, verdict, roster, now))
            return done

        return await self._run_tx(work)

    async def withdraw_team_launch(
        self, key: tuple[int, int, int], tip_code: int, culprit_player_id: int = 0
    ) -> TeamMutationOutcome | None:
        now = await self.now_ms()

        def work(s: _MemState) -> TeamMutationOutcome | None:
            launch = s.team_launches.get(key)
            if launch is None or int(launch.state) != TEAM_LAUNCH_QUEUED:
                return None
            roster = self._launch_roster(s, key)
            self._cancel_queued_team_launch(s, int(launch.team_id))
            verdict = TeamLaunchVerdict(TEAM_REASON_MATCH_QUEUE_CANCELED, tip_code, culprit_player_id)
            return self._release_team_lock(s, launch, verdict, roster, now)

        return await self._run_tx(work)

    def _release_team_lock(
        self, s: _MemState, launch: Message, verdict: TeamLaunchVerdict, roster: list[int], now: int
    ) -> TeamMutationOutcome:
        team = s.teams.get(int(launch.team_id))
        record = None
        if team is not None and team.state == TEAM_STATE_ACTIVE:
            if clear_team_lock(team.data.record, launch.lock_token):
                team.version += 1
                team.idle_expires_ms = now + TEAM_IDLE_TTL_MS
            record = self._clone_msg(team.data.record)
            roster = [int(m.player_id) for m in record.members]
        return verdict.outcome(launch, team.version if team is not None else 0, record, self._epochs_for(s, roster), now)

    async def get_formation(self, battle_id: int) -> Message | None:
        async with self._lock:
            return self._clone_msg(self._state.formations.get(battle_id))

    async def list_active_formations(
        self, *, release_track: str = "stable", limit: int = 50
    ) -> list[tuple[Message, bool]]:
        now = await self.now_ms()
        async with self._lock:
            items: list[tuple[Message, bool]] = []
            for bid, f in self._state.formations.items():
                if int(f.state) != FORMATION_STATE_CREATED or formation_outcome_decided(f):
                    continue
                if int(f.deadline_ms) <= now:
                    continue
                track = f.release_track or "stable"
                if release_track == "stable" and track != "stable":
                    continue
                items.append((self._clone_msg(f), bid in self._state.featured_battles))
            items.sort(key=lambda pair: (not pair[1], -int(pair[0].created_ms), int(pair[0].battle_id)))
            return items[:limit]

    async def set_formation_featured(self, battle_id: int, featured: bool) -> bool:
        def work(s: _MemState) -> bool:
            f = s.formations.get(battle_id)
            if f is None or int(f.state) != FORMATION_STATE_CREATED or formation_outcome_decided(f):
                return False
            if featured:
                s.featured_battles.add(battle_id)
            else:
                s.featured_battles.discard(battle_id)
            return True

        return await self._run_tx(work)

    # -- Trial Occupancy & Activity Battles -----------------------------------------------------------

    async def acquire_trial_occupancy(
        self, owner_id: int, roster: list[tuple[int, str, int]], ttl_ms: int
    ) -> tuple[int, int]:
        now = await self.now_ms()

        def work(s: _MemState) -> tuple[int, int]:
            try:
                self._check_fences_locked(s, roster)
            except OriginalRoleError as exc:
                return 2, exc.player_id  # TRIAL_OCCUPANCY_REJECT_ROLE
            for pid, _, _ in roster:
                if self._blocking_ticket(s, pid, now) is not None:
                    return 1, pid  # OCCUPIED
                occ = s.occupancies.get(pid)
                if occ is not None and occ.expires_ms > now and (
                    occ.owner_kind != OCCUPANCY_KIND_GUILD_TRIAL or occ.owner_id != owner_id
                ):
                    return 1, pid
            exp = now + ttl_ms
            for pid, acct, rev in roster:
                prev = s.occupancies.get(pid)
                final_exp = max(prev.expires_ms, exp) if (prev is not None and prev.owner_id == owner_id) else exp
                fence = s.role_fences.get(pid)
                use_acct = acct or (fence.account if fence is not None else f"acct:{pid}")
                use_rev = rev or (fence.owner_revision if fence is not None else 1)
                s.occupancies[pid] = _MemOccupancyRow(
                    player_id=pid,
                    owner_kind=OCCUPANCY_KIND_GUILD_TRIAL,
                    owner_id=owner_id,
                    account=use_acct,
                    owner_revision=use_rev,
                    expires_ms=final_exp,
                )
            return 0, 0

        return await self._run_tx(work)

    async def release_trial_occupancy(self, owner_id: int, player_ids: list[int]) -> None:
        def work(s: _MemState):
            for pid in player_ids:
                occ = s.occupancies.get(pid)
                if occ is not None and occ.owner_kind == OCCUPANCY_KIND_GUILD_TRIAL and occ.owner_id == owner_id:
                    s.occupancies.pop(pid, None)

        await self._run_tx(work)

    def _find_direct_battle(self, s: _MemState, key: tuple[int, int, int, int], payload: bytes) -> Message | None:
        intent = s.direct_intents.get(key)
        if intent is None:
            return None
        battle_id, original, cancelled = intent
        if original != payload:
            raise DirectIntentConflictError(f"direct battle payload mismatch key={key}")
        if cancelled:
            raise MatchBusinessError(ERR_MATCH_CANCEL_TOO_LATE)
        return self._clone_msg(s.formations[battle_id])

    async def find_direct_battle(self, key: tuple[int, int, int, int], payload: bytes) -> Message | None:
        """这个幂等键以前开过的局，没开过返回 None；正文不同或已取消时报错。"""
        async with self._lock:
            return self._find_direct_battle(self._state, key, payload)

    async def direct_battle_payload(self, kind: int, owner_id: int, battle_id: int) -> bytes:
        async with self._lock:
            for key, (started, payload, _) in self._state.direct_intents.items():
                if key[:2] == (kind, owner_id) and started == battle_id:
                    return payload
        raise StoreUnavailableError(f"direct intent missing kind={kind} battle={battle_id}")

    def _ticket_owner(self, s: _MemState, player_id: int, caller: CallerIdentity | None) -> tuple[str, int]:
        """票据主人 (账号, 归属修订号)。战果只投给开局时的主人，对不上的会被收件箱一直拒收，票也就放不掉。"""
        if caller is not None and caller.player_id == player_id:
            return caller.account, caller.owner_revision
        fence = s.role_fences.get(player_id)
        if fence is not None and fence.account:
            return fence.account, fence.owner_revision
        if self.role_states is not None:
            return "", 0  # 缺行或已注销，随后核护栏时处理
        occ = s.occupancies.get(player_id)
        if occ is not None:
            return occ.account, occ.owner_revision
        profile = s.network_profiles.get(player_id)
        if profile is not None:
            recorded = self.protocol.parse("match.MatchNetworkProfile", profile[0])
            if recorded.owner_account:
                return recorded.owner_account, int(recorded.owner_revision)
        return f"acct:{player_id}", 1  # 单进程没有角色目录可查，按约定名补

    async def start_direct_battle(
        self, start: DirectBattleStart, *, battle_node: tuple[int, str, str, int, str], battle_deadline_ms: int
    ) -> tuple[Message, bool]:
        """直接指定名单开局，返回 (成局记录, 是不是这一次新开的)；全员的票在同一事务里占住。"""
        now = await self.now_ms()

        def work(s: _MemState) -> tuple[Message, bool]:
            existing = self._find_direct_battle(s, start.intent_key, start.payload)
            if existing is not None:
                return existing, False
            if start.window_ms is not None and not start.window_ms[0] <= now < start.window_ms[1]:
                raise ActivityOutsideWindowError(f"outside activity window kind={start.kind}")
            owners = {pid: self._ticket_owner(s, pid, start.caller) for pid in start.player_ids}
            self._check_fences_locked(s, [(pid, *owner) for pid, owner in owners.items()])
            for pid in start.player_ids:
                blocking = self._blocking_ticket(s, pid, now)
                if blocking is not None:
                    raise DirectMemberOccupiedError(pid, queued=int(blocking.state) == TICKET_STATE_QUEUED)
                if self._occupied(s, pid, now, own_trial=start.kind == DIRECT_KIND_GUILD_TRIAL):
                    raise DirectMemberOccupiedError(pid)
            match = None
            if start.kind == DIRECT_KIND_TOURNAMENT:
                match = run_unsuspended(lock_launch(self._tournament_tx(s), start))
            battle_id = self._alloc_id_locked()
            formation, tickets = build_direct_formation(
                self.protocol, start, battle_id=battle_id, now_ms=now, owners=owners,
                battle_node=battle_node, battle_deadline_ms=battle_deadline_ms,
            )
            s.formations[battle_id] = formation
            for ticket in tickets:
                s.tickets[int(ticket.player_id)] = ticket
            s.direct_intents[start.intent_key] = (battle_id, start.payload, False)
            if match is not None:
                run_unsuspended(bind_launch(self._tournament_tx(s), match, battle_id, now))
            return self._clone_msg(formation), True

        return await self._run_tx(work)

    async def cancel_direct_battle(
        self, key: tuple[int, int, int, int], payload: bytes
    ) -> tuple[int, bool, int, int]:
        """还没开的局记成永久取消；已经开了的回它现在的状态。返回 (battle_id, 是否已取消, 成局状态, 终局结论)。"""

        def work(s: _MemState) -> tuple[int, bool, int, int]:
            battle_id, original, cancelled = s.direct_intents.setdefault(key, (0, payload, True))
            if original != payload:
                raise DirectIntentConflictError(f"direct battle payload mismatch key={key}")
            if cancelled:
                return 0, True, 0, OUTCOME_DECISION_UNKNOWN
            completion = s.completions.get(battle_id)
            decision = completion.decision if completion is not None else OUTCOME_DECISION_UNKNOWN
            return battle_id, False, int(s.formations[battle_id].state), decision

        return await self._run_tx(work)

    async def active_battle_id_of(self, player_id: int) -> int:
        async with self._lock:
            tk = self._state.tickets.get(int(player_id))
            if tk is not None and int(tk.state) in (TICKET_STATE_FORMING, TICKET_STATE_READY):
                return int(tk.formation_id)
            return 0

    # -- Battle Outcome, Terminal Decision & Outbox ---------------------------------------------------

    async def commit_battle_outcome(self, req: Message) -> int:
        battle_id = int(req.battle_id)
        if not battle_id or not req.placement_operation_id or not req.target_instance_id:
            raise BattleOutcomeOriginalError("incomplete CommitBattleOutcomeRequest")
        raw_payload = bytes(req.raw_result_payload)
        try:
            event = validate_terminal_payload(self.protocol, raw_payload)
            orig_err = None
        except ValueError as exc:
            event = None
            orig_err = exc
        now = await self.now_ms()
        digest = hashlib.sha256(raw_payload).digest()

        def work(s: _MemState) -> int:
            old = s.completions.get(battle_id)
            if old is not None and old.decision != OUTCOME_DECISION_UNKNOWN:
                return self._replay_terminal(old, req, digest)
            if orig_err is not None or event is None:
                raise BattleOutcomeOriginalError(str(orig_err))
            f = s.formations.get(battle_id)
            if (
                f is None
                or f.operation_id != req.placement_operation_id
                or f.target_instance_id != req.target_instance_id
                or int(f.state) == FORMATION_STATE_ABORTED
            ):
                raise BattleOutcomeOriginalError("formation identity or state mismatch")
            try:
                create_req = validate_terminal_against_formation(self.protocol, f, event)
            except ValueError as exc:
                raise BattleOutcomeOriginalError(str(exc)) from exc

            for m in f.members:
                pid = int(m.player_id)
                tk = s.tickets.get(pid)
                if (
                    tk is None
                    or tk.ticket != m.ticket
                    or int(tk.formation_id) != battle_id
                    or int(tk.state) not in (TICKET_STATE_FORMING, TICKET_STATE_READY)
                    or not tk.owner_account
                    or int(tk.owner_revision) == 0
                ):
                    raise BattleOutcomeOriginalError(f"original ticket invalid player={pid}")
            self._check_fences_locked(s, [
                (pid, s.tickets[pid].owner_account, int(s.tickets[pid].owner_revision))
                for pid in (int(m.player_id) for m in f.members)
            ])

            s.completions[battle_id] = _MemCompletionRow(
                battle_id=battle_id,
                raw_payload=raw_payload,
                payload_digest=digest,
                format_version=1,
                archived_ms=now,
                decision=OUTCOME_DECISION_COMPLETE,
                source_kind=COMPLETION_SOURCE_BATTLE_RPC,
                placement_operation_id=f.operation_id,
                target_instance_id=f.target_instance_id,
                outcome_protocol_version=1,
                result_published=False,
                next_retry_ms=now,
            )
            for settlement in event.settlements:
                pid = int(settlement.player_id)
                s.settlements[(battle_id, pid)] = self._new_settlement(settlement, s.tickets[pid], now)

            # 写入战报回放（如果携带 replay 且为 PVP）
            self._write_battle_report_locked(s, f, create_req, event, req, now)
            if f.tactical_puzzle_context:
                run_unsuspended(record_puzzle_outcome(self._row_tx(s), self.protocol, f, event))

            f.state = FORMATION_STATE_CREATED
            f.retry_at_ms = TERMINAL_OUTCOME_NO_RETRY_MS
            for m in f.members:
                s.tickets[int(m.player_id)].state = TICKET_STATE_READY
            return OUTCOME_DECISION_COMPLETE

        return await self._run_tx(work)

    @staticmethod
    def _new_settlement(settlement: Message, ticket: Message, now: int) -> _MemSettlementRow:
        """一名成员的个人结算原件，归属取成局时的原票。"""
        body = settlement.SerializeToString(deterministic=True)
        return _MemSettlementRow(
            battle_id=int(settlement.battle_id),
            player_id=int(settlement.player_id),
            settlement_proto=body,
            payload_digest=hashlib.sha256(body).digest(),
            archived_ms=now,
            owner_account=ticket.owner_account,
            owner_revision=int(ticket.owner_revision),
            issued_at_ms=now,
            inbox_seq=0,
            inbox_state=0,
            dispatch_state=SETTLEMENT_DISPATCH_PENDING,
            next_retry_ms=now,
        )

    @staticmethod
    def _replay_terminal(old: _MemCompletionRow, req: Message, digest: bytes) -> int:
        if old.decision == OUTCOME_DECISION_ABORT:
            return OUTCOME_DECISION_ABORT
        # 只比摘要：原件过了保留期会清掉
        if (
            old.decision == OUTCOME_DECISION_COMPLETE
            and old.placement_operation_id == req.placement_operation_id
            and old.target_instance_id == req.target_instance_id
            and old.payload_digest == digest
        ):
            return OUTCOME_DECISION_COMPLETE
        raise BattleOutcomeOriginalError("replayed outcome differs from committed COMPLETE original")

    def _write_battle_report_locked(
        self, s: _MemState, f: Message, create_req: Message, event: Message, req: Message, now: int
    ) -> None:
        has_replay = req.HasField("replay") and bool(req.replay.payload)
        member_ids = [int(p.player_id) for p in create_req.players]
        if has_replay:
            env_bytes = req.replay.SerializeToString(deterministic=True)
            s.reports[int(f.battle_id)] = _MemReportRow(
                battle_id=int(f.battle_id),
                created_ms=now,
                match_mode=int(f.mode),
                battle_config_id=int(f.config_id),
                envelope=env_bytes,
                envelope_digest=hashlib.sha256(env_bytes).digest(),
                ref_count=len(member_ids),
            )
        summary_bytes = build_battle_report_summary(
            self.protocol, create_req, event, has_replay=has_replay
        ).SerializeToString(deterministic=True)
        for pid in member_ids:
            entries = s.player_reports.setdefault(pid, [])
            entries.append((now, int(f.battle_id), summary_bytes))
            entries.sort(key=lambda item: (-item[0], -item[1]))
            while len(entries) > MAX_BATTLE_REPORTS:
                _, evicted_bid, _ = entries.pop()
                rep = s.reports.get(evicted_bid)
                if rep is not None:
                    rep.ref_count -= 1
                    if rep.ref_count <= 0:
                        s.reports.pop(evicted_bid, None)

    async def commit_battle_abort(
        self, battle_id: int, source_kind: int, *, manual_audit: dict | None = None
    ) -> int:
        now = await self.now_ms()

        def work(s: _MemState) -> int:
            old = s.completions.get(battle_id)
            if old is not None and old.decision != OUTCOME_DECISION_UNKNOWN:
                return old.decision
            f = s.formations.get(battle_id)
            if f is None:
                raise StoreUnavailableError(f"formation missing battle={battle_id}")
            if manual_audit is not None and formation_digest(f) != manual_audit["formation_digest_before"]:
                return OUTCOME_DECISION_UNKNOWN
            s.completions[battle_id] = _MemCompletionRow(
                battle_id=battle_id,
                raw_payload=b"",
                payload_digest=b"",
                format_version=0,
                archived_ms=now,
                decision=OUTCOME_DECISION_ABORT,
                source_kind=source_kind,
                placement_operation_id=f.operation_id,
                target_instance_id=f.target_instance_id,
                outcome_protocol_version=int(f.outcome_protocol_version),
                result_published=True,
                next_retry_ms=now,
            )
            f.state = FORMATION_STATE_ABORTED
            f.retry_at_ms = TERMINAL_OUTCOME_NO_RETRY_MS
            settlements = void_settlements(self.protocol, f, now)
            for m in f.members:
                pid = int(m.player_id)
                tk = s.tickets.get(pid)
                if tk is None or tk.ticket != m.ticket or int(tk.formation_id) != battle_id:
                    logger.error("match void settlement skipped, no original ticket battle_id=%d player_id=%d", battle_id, pid)
                    continue
                tk.state = TICKET_STATE_DONE
                s.settlements[(battle_id, pid)] = self._new_settlement(settlements[pid], tk, now)
            row_tx = self._row_tx(s)
            run_unsuspended(void_ranked_battle(row_tx, self.protocol, f))
            run_unsuspended(release_battle(self._tournament_tx(s), f, GAME_VOIDED, self.tournament_intermission_ms))
            if manual_audit is not None:
                s.manual_resolutions[battle_id] = dict(manual_audit, resolved_ms=now)
            return OUTCOME_DECISION_ABORT

        return await self._run_tx(work)

    async def get_battle_completion(self, battle_id: int) -> tuple[int, bytes]:
        async with self._lock:
            row = self._state.completions.get(battle_id)
            if row is None or row.decision == OUTCOME_DECISION_UNKNOWN:
                return OUTCOME_DECISION_UNKNOWN, b""
            return row.decision, row.raw_payload if row.decision == OUTCOME_DECISION_COMPLETE else b""

    async def get_battle_terminal_state(self, battle_id: int) -> tuple[int, bool]:
        async with self._lock:
            row = self._state.completions.get(battle_id)
            if row is not None and row.decision != OUTCOME_DECISION_UNKNOWN:
                return row.decision, False
            f = self._state.formations.get(battle_id)
            if f is None or int(f.state) not in (FORMATION_STATE_PERSISTED, FORMATION_STATE_UNKNOWN, FORMATION_STATE_CREATED):
                return OUTCOME_DECISION_UNKNOWN, False
            try:
                completable_original(self.protocol, f)
                return OUTCOME_DECISION_UNKNOWN, True
            except ValueError:
                return OUTCOME_DECISION_UNKNOWN, False

    async def due_outcome_results(self, stamp_ms: int, limit: int) -> list[CompletionOutboxRow]:
        async with self._lock:
            rows = [
                CompletionOutboxRow(r.battle_id, r.raw_payload, r.payload_digest, r.next_retry_ms)
                for r in self._state.completions.values()
                if r.decision == OUTCOME_DECISION_COMPLETE and not r.result_published and r.next_retry_ms <= stamp_ms
            ]
            rows.sort(key=lambda r: (r.next_retry_ms, r.battle_id))
            return rows[:limit]

    async def claim_outcome_result(self, battle_id: int, prev_retry_ms: int, lease_ms: int) -> bool:
        def work(s: _MemState) -> bool:
            r = s.completions.get(battle_id)
            if r is None or r.decision != OUTCOME_DECISION_COMPLETE or r.result_published or r.next_retry_ms != prev_retry_ms:
                return False
            r.next_retry_ms = lease_ms
            return True

        return await self._run_tx(work)

    async def mark_outcome_result_published(self, battle_id: int, lease_ms: int) -> None:
        def work(s: _MemState):
            r = s.completions.get(battle_id)
            if r is not None and r.decision == OUTCOME_DECISION_COMPLETE and not r.result_published and r.next_retry_ms == lease_ms:
                r.result_published = True

        await self._run_tx(work)

    @staticmethod
    def _outbox_row(r: _MemSettlementRow) -> SettlementOutboxRow:
        return SettlementOutboxRow(
            r.battle_id, r.player_id, r.settlement_proto, r.payload_digest, r.owner_account,
            r.owner_revision, r.issued_at_ms, r.inbox_seq, r.inbox_state, r.dispatch_state, r.next_retry_ms,
        )

    async def get_settlement_source(self, battle_id: int, player_id: int) -> SettlementOutboxRow | None:
        async with self._lock:
            row = self._state.settlements.get((battle_id, player_id))
            return self._outbox_row(row) if row is not None else None

    async def due_settlement_sources(
        self, stamp_ms: int, first_limit: int, waiting_limit: int
    ) -> list[SettlementOutboxRow]:
        async with self._lock:
            first = [
                self._outbox_row(r)
                for r in self._state.settlements.values()
                if r.dispatch_state == SETTLEMENT_DISPATCH_PENDING and r.inbox_seq == 0 and r.next_retry_ms <= stamp_ms
            ]
            first.sort(key=lambda r: (r.next_retry_ms, r.battle_id, r.player_id))
            waiting = [
                self._outbox_row(r)
                for r in self._state.settlements.values()
                if r.dispatch_state == SETTLEMENT_DISPATCH_PENDING and r.inbox_seq > 0 and r.next_retry_ms <= stamp_ms
            ]
            waiting.sort(key=lambda r: (r.next_retry_ms, r.battle_id, r.player_id))
            return first[:first_limit] + waiting[:waiting_limit]

    async def oldest_undelivered_settlement_ms(self) -> int:
        async with self._lock:
            return min((int(r.issued_at_ms) for r in self._state.settlements.values()
                        if r.dispatch_state == SETTLEMENT_DISPATCH_PENDING and r.inbox_seq == 0), default=0)

    async def claim_settlement_source(
        self, battle_id: int, player_id: int, prev_retry_ms: int, lease_ms: int
    ) -> bool:
        def work(s: _MemState) -> bool:
            r = s.settlements.get((battle_id, player_id))
            if r is None or r.dispatch_state != SETTLEMENT_DISPATCH_PENDING or r.next_retry_ms != prev_retry_ms:
                return False
            r.next_retry_ms = lease_ms
            return True

        return await self._run_tx(work)

    async def update_settlement_source(
        self,
        battle_id: int,
        player_id: int,
        lease_ms: int,
        *,
        inbox_seq: int,
        inbox_state: int,
        dispatch_state: int,
        next_retry_ms: int,
    ) -> bool:
        def work(s: _MemState) -> bool:
            r = s.settlements.get((battle_id, player_id))
            if (
                r is None
                or r.dispatch_state != SETTLEMENT_DISPATCH_PENDING
                or r.next_retry_ms != lease_ms
                or (r.inbox_seq != 0 and r.inbox_seq != inbox_seq)
            ):
                return False
            r.inbox_seq = inbox_seq
            r.inbox_state = inbox_state
            r.dispatch_state = dispatch_state
            r.next_retry_ms = next_retry_ms
            if dispatch_state != SETTLEMENT_DISPATCH_PENDING:
                r.settlement_proto = b""
            if dispatch_state != SETTLEMENT_DISPATCH_APPLIED:
                return False

            tk = s.tickets.get(player_id)
            if (
                tk is None
                or int(tk.formation_id) != battle_id
                or int(tk.state) != TICKET_STATE_READY
                or tk.owner_account != r.owner_account
                or int(tk.owner_revision) != r.owner_revision
            ):
                return False
            tk.state = TICKET_STATE_DONE
            return True

        return await self._run_tx(work)

    async def waiting_settlements_of(self, player_id: int) -> list[SettlementOutboxRow]:
        async with self._lock:
            rows = [
                self._outbox_row(r) for (_, pid), r in sorted(self._state.settlements.items())
                if pid == player_id and r.dispatch_state == SETTLEMENT_DISPATCH_PENDING and r.inbox_seq
            ]
            return rows[:SETTLEMENT_CONFIRM_LIMIT]

    # -- Battle Reports -------------------------------------------------------------------------------

    async def list_battle_reports(self, player_id: int) -> list[Message]:
        async with self._lock:
            entries = self._state.player_reports.get(player_id, ())
            return [self.protocol.parse("match.BattleReportSummary", raw) for _, _, raw in entries[:MAX_BATTLE_REPORTS]]

    async def get_battle_report(self, player_id: int, battle_id: int, *, allow_public: bool = False) -> Message:
        async with self._lock:
            if not allow_public:
                entries = self._state.player_reports.get(player_id, ())
                if not any(bid == battle_id for _, bid, _ in entries):
                    raise MatchBusinessError(ERR_MATCH_BATTLE_REPORT_NOT_FOUND)
            rep = self._state.reports.get(battle_id)
            if rep is None or not rep.envelope:
                raise MatchBusinessError(ERR_MATCH_BATTLE_REPORT_NOT_FOUND)
            return self.protocol.parse("BattleReplayEnvelope", rep.envelope)

    # -- Spectator ------------------------------------------------------------------------------------

    async def get_spectator(self, player_id: int) -> Message | None:
        async with self._lock:
            return self._clone_msg(self._state.spectators.get(player_id))

    async def prepare_spectator(
        self,
        caller: CallerIdentity,
        battle_id: int,
        operation_id: str,
        target_endpoint: str,
        target_instance_id: str,
        request_payload: bytes,
        add_request: bytes,
        request_id: str,
    ) -> Message:
        now = await self.now_ms()
        h, l = uuid_to_pair(request_id) if is_valid_uuid(request_id) else (0, 0)

        def work(s: _MemState) -> Message:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            if self._blocking_ticket(s, caller.player_id, now) is not None:
                raise MatchBusinessError(ERR_MATCH_SPECTATE_WHILE_QUEUED)
            rec = self.protocol.message(
                "match.MatchSpectatorRecord",
                player_id=caller.player_id,
                operation_id=operation_id,
                battle_id=battle_id,
                target_endpoint=target_endpoint,
                target_instance_id=target_instance_id,
                state=SPECTATOR_STATE_PENDING_ADD,
                request_payload=request_payload,
                owner_account=caller.account,
                owner_revision=caller.owner_revision,
                add_request=add_request,
                updated_ms=now,
                request_high=h,
                request_low=l,
            )
            s.spectators[caller.player_id] = rec
            return self._clone_msg(rec)

        return await self._run_tx(work)

    async def commit_spectator(self, player_id: int, operation_id: str) -> None:
        now = await self.now_ms()

        def work(s: _MemState):
            rec = s.spectators.get(player_id)
            # 登记途中去排队已经退出了的，不能又变回观战中
            if rec is not None and rec.operation_id == operation_id and int(rec.state) != SPECTATOR_STATE_CLOSED:
                rec.state = SPECTATOR_STATE_ACTIVE
                rec.updated_ms = now

        await self._run_tx(work)

    async def close_spectator(self, player_id: int, operation_id: str) -> None:
        now = await self.now_ms()

        def work(s: _MemState):
            rec = s.spectators.get(player_id)
            if rec is not None and (not operation_id or rec.operation_id == operation_id):
                rec.state = SPECTATOR_STATE_CLOSED
                rec.updated_ms = now

        await self._run_tx(work)

    # -- Stranded Formations --------------------------------------------------------------------------

    def _build_stranded_locked(self, s: _MemState, f: Message, now: int, *, include_tickets: bool) -> StrandedFormationEntry:
        f_class, failed_check, create_req = classify_stranded_formation(self.protocol, f)
        eff_dl = effective_deadline_ms(f, create_req)
        comp = s.completions.get(int(f.battle_id))
        has_term = comp is not None
        term_dec = comp.decision if comp is not None else OUTCOME_DECISION_UNKNOWN
        term_src = comp.source_kind if comp is not None else 0
        refusal = ""
        if has_term and term_dec != OUTCOME_DECISION_UNKNOWN:
            refusal = "already_resolved"
        elif f_class == 1:
            refusal = "auto_recoverable"
        elif now < eff_dl + TERMINAL_OUTCOME_GRACE_MS:
            refusal = "deadline_not_elapsed"
        tickets: list[Message] = []
        if include_tickets:
            for m in f.members:
                tk = s.tickets.get(int(m.player_id))
                if tk is not None:
                    tickets.append(self._clone_msg(tk))
        return StrandedFormationEntry(
            formation=self._clone_msg(f),
            formation_class=f_class,
            failed_check=failed_check,
            create_req=create_req,
            effective_deadline_ms=eff_dl,
            has_terminal_row=has_term,
            terminal_decision=term_dec,
            terminal_source_kind=term_src,
            digest=formation_digest(f),
            refusal=refusal,
            tickets=tuple(tickets),
        )

    async def list_stranded_formations(
        self, after_battle_id: int, limit: int
    ) -> tuple[list[StrandedFormationEntry], int, int]:
        now = await self.now_ms()
        async with self._lock:
            s = self._state
            candidates = sorted(
                (
                    f
                    for bid, f in s.formations.items()
                    if bid > after_battle_id
                    and int(f.state) in (FORMATION_STATE_PERSISTED, FORMATION_STATE_UNKNOWN, FORMATION_STATE_CREATED)
                    and f.create_request
                    and not formation_outcome_decided(f)
                ),
                key=lambda x: int(x.battle_id),
            )
            entries: list[StrandedFormationEntry] = []
            for f in candidates:
                entry = self._build_stranded_locked(s, f, now, include_tickets=False)
                if now >= entry.effective_deadline_ms + TERMINAL_OUTCOME_GRACE_MS:
                    entries.append(entry)
                    if len(entries) >= limit + 1:
                        break
            has_more = len(entries) > limit
            page = entries[:limit]
            next_bid = int(page[-1].formation.battle_id) if (has_more and page) else 0
            return page, next_bid, now

    async def inspect_stranded_formation(self, battle_id: int) -> tuple[StrandedFormationEntry | None, int]:
        now = await self.now_ms()
        async with self._lock:
            f = self._state.formations.get(battle_id)
            if f is None:
                return None, now
            return self._build_stranded_locked(self._state, f, now, include_tickets=True), now

    # -- Battle Scripts -------------------------------------------------------------------------------

    async def list_battle_scripts(self, player_id: int) -> list[Message]:
        async with self._lock:
            items = [
                self._clone_msg(rec)
                for rec in self._state.battle_scripts.values()
                if int(rec.owner_player_id) == player_id
            ]
            items.sort(key=lambda r: (-int(r.submitted_ms), int(r.script_id)))
            return items

    async def list_battle_script_loadout(self, player_id: int) -> list[Message]:
        async with self._lock:
            items = [
                self._clone_msg(rec)
                for (pid, _, _), rec in self._state.battle_script_loadouts.items()
                if pid == player_id
            ]
            items.sort(key=lambda r: (int(r.match_mode), int(r.battle_config_id)))
            return items

    async def get_approved_battle_script(self, script_id: int, owner_player_id: int) -> tuple[int, bytes]:
        async with self._lock:
            rec = self._state.battle_scripts.get(script_id)
            if rec is None or int(rec.owner_player_id) != owner_player_id:
                raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_NOT_FOUND)
            if int(rec.approved_revision) == 0:
                raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_NOT_APPROVED)
            return int(rec.approved_revision), bytes(rec.approved_content)

    async def submit_battle_script(
        self,
        caller: CallerIdentity,
        *,
        script_id: int,
        expected_revision: int,
        content: bytes,
        max_scripts: int,
    ) -> Message:
        now = await self.now_ms()
        new_id = await self.next_id() if script_id == 0 else 0

        def work(s: _MemState) -> Message:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            if script_id == 0:
                owned = sum(1 for r in s.battle_scripts.values() if int(r.owner_player_id) == caller.player_id)
                if owned >= max_scripts:
                    raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_LIMIT_REACHED)
                rec = self.protocol.message(
                    "match.MatchBattleScriptRecord",
                    script_id=new_id,
                    owner_player_id=caller.player_id,
                    revision=1,
                    content=content,
                    review_state=REVIEW_STATE_PENDING,
                    approved_revision=0,
                    approved_content=b"",
                    reject_reason="",
                    submitted_ms=now,
                    reviewed_ms=0,
                )
                s.battle_scripts[new_id] = rec
                return self._clone_msg(rec)

            rec = s.battle_scripts.get(script_id)
            if rec is None or int(rec.owner_player_id) != caller.player_id:
                raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_NOT_FOUND)
            if int(rec.revision) != expected_revision:
                raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_REVISION_CONFLICT)
            rec.revision = int(rec.revision) + 1
            rec.content = content
            rec.review_state = REVIEW_STATE_PENDING
            rec.reject_reason = ""
            rec.submitted_ms = now
            return self._clone_msg(rec)

        return await self._run_tx(work)

    async def delete_battle_script(self, caller: CallerIdentity, script_id: int, expected_revision: int) -> None:
        def work(s: _MemState) -> None:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            rec = s.battle_scripts.get(script_id)
            if rec is None or int(rec.owner_player_id) != caller.player_id:
                raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_NOT_FOUND)
            if int(rec.revision) != expected_revision:
                raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_REVISION_CONFLICT)
            s.battle_scripts.pop(script_id, None)
            for key in [
                k
                for k, lr in s.battle_script_loadouts.items()
                if k[0] == caller.player_id and int(lr.player_script_id) == script_id
            ]:
                s.battle_script_loadouts.pop(key, None)

        await self._run_tx(work)

    async def set_battle_script_loadout(
        self,
        caller: CallerIdentity,
        *,
        match_mode: int,
        battle_config_id: int,
        origin: int,
        official_script_id: int,
        player_script_id: int,
        max_entries: int,
    ) -> list[Message]:
        now = await self.now_ms()

        def work(s: _MemState) -> list[Message]:
            self._check_fence_locked(s, caller.player_id, caller.account, caller.owner_revision)
            key = (caller.player_id, match_mode, battle_config_id)
            if origin == SCRIPT_ORIGIN_UNSPECIFIED:
                s.battle_script_loadouts.pop(key, None)
            else:
                if origin == SCRIPT_ORIGIN_PLAYER:
                    rec = s.battle_scripts.get(player_script_id)
                    if rec is None or int(rec.owner_player_id) != caller.player_id:
                        raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_NOT_FOUND)
                    if int(rec.approved_revision) == 0:
                        raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_NOT_APPROVED)
                others = sum(
                    1
                    for k in s.battle_script_loadouts
                    if k[0] == caller.player_id and k != key
                )
                if others >= max_entries:
                    raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_LOADOUT_FULL)
                s.battle_script_loadouts[key] = self.protocol.message(
                    "match.MatchBattleScriptLoadoutRecord",
                    player_id=caller.player_id,
                    match_mode=match_mode,
                    battle_config_id=battle_config_id,
                    origin=origin,
                    official_script_id=official_script_id,
                    player_script_id=player_script_id,
                    updated_ms=now,
                )
            items = [
                self._clone_msg(lr)
                for (pid, _, _), lr in s.battle_script_loadouts.items()
                if pid == caller.player_id
            ]
            items.sort(key=lambda r: (int(r.match_mode), int(r.battle_config_id)))
            return items

        return await self._run_tx(work)

    async def list_pending_battle_scripts(self, limit: int) -> list[Message]:
        async with self._lock:
            items = [
                self._clone_msg(rec)
                for rec in self._state.battle_scripts.values()
                if int(rec.review_state) == REVIEW_STATE_PENDING
            ]
            items.sort(key=lambda r: (int(r.submitted_ms), int(r.script_id)))
            return items[:limit]

    async def review_battle_script(
        self,
        *,
        script_id: int,
        revision: int,
        approve: bool,
        reviewer: str,
        reason: str,
        validate: Callable[[bytes], None] | None = None,
    ) -> None:
        now = await self.now_ms()

        def work(s: _MemState) -> None:
            rec = s.battle_scripts.get(script_id)
            if rec is None or int(rec.revision) != revision or int(rec.review_state) != REVIEW_STATE_PENDING:
                raise BattleScriptReviewError(REVIEW_REJECT_STALE, "script revision is stale or not pending")
            if approve and validate is not None:
                try:
                    validate(bytes(rec.content))
                except Exception as exc:
                    raise BattleScriptReviewError(REVIEW_REJECT_INVALID, str(exc)) from exc
            if approve:
                rec.review_state = REVIEW_STATE_APPROVED
                rec.approved_revision = int(rec.revision)
                rec.approved_content = bytes(rec.content)
                rec.reject_reason = ""
            else:
                rec.review_state = REVIEW_STATE_REJECTED
                rec.reject_reason = reason
            rec.reviewed_ms = now
            s.battle_script_reviews[(script_id, revision)] = self.protocol.message(
                "match.MatchBattleScriptReviewRecord",
                script_id=script_id,
                revision=revision,
                owner_player_id=int(rec.owner_player_id),
                approved=approve,
                reviewer=reviewer,
                reason=reason,
                reviewed_ms=now,
                content=bytes(rec.content),
            )

        await self._run_tx(work)
