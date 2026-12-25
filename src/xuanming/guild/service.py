"""guild 三组 gRPC 服务适配层与 fail-closed 鉴权。

对外暴露：
- ``guildpb.GuildService``（全部 29 个 RPC）
- ``guildpb.GuildInternal``（ListAppliedAssetOpsSince）
- ``rolefence.RoleFenceParticipant``（PrepareRoleFreeze / ApplyRoleFence / PurgeRemovedRole）
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from collections.abc import Awaitable, Callable, Sequence

import grpc
from google.protobuf.message import DecodeError, Message

from ..grpc_runtime import verify_service_call
from ..login.caller_auth import AuthError, CallerVerifier, SESSION_DETAIL, parse_details
from ..protocol import Protocol
from .asset_loop import GuildAssetOpLoop, is_sync_delivery, sync_delivery
from .errors import (
    ERR_ASSET_CURRENCY_INSUFFICIENT,
    ERR_GUILD_ACTIVITY_NOT_OPEN,
    ERR_GUILD_ANNOUNCEMENT_SENSITIVE,
    ERR_GUILD_ANNOUNCEMENT_TOO_LONG,
    ERR_GUILD_APPLICATION_NOT_FOUND,
    ERR_GUILD_ASSET_PENDING,
    ERR_GUILD_ASSET_REJECTED,
    ERR_GUILD_CANNOT_TARGET_SELF,
    ERR_GUILD_CURRENCY_INSUFFICIENT,
    ERR_GUILD_EMBLEM_INVALID,
    ERR_GUILD_EMBLEM_NOT_UNLOCKED,
    ERR_GUILD_EMBLEM_PRICE_CHANGED,
    ERR_GUILD_HOME_ZONE_UNKNOWN,
    ERR_GUILD_ID_GEN_UNAVAILABLE,
    ERR_GUILD_NAME_INVALID,
    ERR_GUILD_NAME_SENSITIVE,
    ERR_GUILD_NOT_FOUND,
    ERR_GUILD_NOT_IN_GUILD,
    ERR_GUILD_NOT_LEADER,
    ERR_GUILD_NOT_RANKED,
    ERR_GUILD_NO_PERMISSION,
    ERR_GUILD_RENAME_COOLDOWN,
    ERR_GUILD_SHOP_GOODS_NOT_FOUND,
    ERR_GUILD_SHOP_LEVEL_TOO_LOW,
    ERR_GUILD_SHOP_LIMIT,
    ERR_GUILD_TARGET_NOT_MEMBER,
    ERR_GUILD_TEXT_CHECK_UNAVAILABLE,
    ERR_INVALID_PARAMETER,
    ERR_RATE_LIMIT_EXCEEDED,
    GuildActivityNotOpenError,
    GuildClientRequestReplayedError,
    GuildEmblemAlreadyUnlockedError,
    GuildEmblemUnlockPendingError,
    GuildError,
    GuildNotFoundError,
    GuildNotInGuildError,
    GuildRankTooLowError,
    GuildRenameCooldownError,
    GuildTextCheckUnavailableError,
    GuildZoneMismatchError,
    InvalidRoleFenceStateError,
    StoreUnavailableError,
    TrialMatchUnavailableError,
    tip_for_error,
)
from .model import (
    ACTIVITY_STATE_DISABLED,
    ACTIVITY_STATE_OPEN,
    ACTIVITY_TYPE_LANTERN,
    ACTIVITY_TYPE_REUNION,
    ACTIVITY_TYPE_TRIAL,
    ASSET_OP_MAX_PENDING,
    ASSET_STREAM_GUILD_CREDIT,
    ASSET_STREAM_GUILD_DEBIT,
    ActivityProgress,
    ActivityRewardStatus,
    ActivityRuleRow,
    AssetOpRow,
    BATTLE_ACTIVITY_KIND_GUILD_TRIAL,
    COUNTER_KIND_ACTIVITY,
    COUNTER_KIND_DONATE,
    COUNTER_KIND_SHOP,
    DEFAULT_RANK_PAGE_SIZE,
    FinalizedAssetOp,
    GuildData,
    LIFETIME_PERIOD_KEY,
    MAX_APPLIED_OPS_PAGE_LIMIT,
    MAX_APPLIED_OPS_PLAYER_IDS,
    MAX_GUILD_EMBLEM_ID,
    MAX_RANK_PAGE_SIZE,
    MY_APPLICATIONS_LIMIT,
    OP_KIND_ACTIVITY_REWARD,
    OP_KIND_BOUNTY_ESCROW,
    OP_KIND_BOUNTY_PAYOUT,
    OP_KIND_DONATE,
    OP_KIND_EMBLEM_REFUND,
    OP_KIND_EMBLEM_UNLOCK,
    OP_KIND_SHOP,
    OP_KIND_WAR_REWARD,
    OP_STATUS_APPLIED,
    OP_STATUS_APPLIED_PARTIAL,
    ORDER_STATUS_REJECTED,
    RANK_OFFICER,
    RECENT_RESULT_LIMIT,
    RECENT_RESULT_WINDOW_MS,
    RECENT_SCAN_LIMIT,
    RETENTION_REJECTED_PREFIX,
    ROLE_OFFICER,
    RoleOriginal,
    RolePurgeResult,
    SYNC_DOMAIN_GUILD,
    SYNC_DOMAIN_GUILD_ACTIVITY,
    SYNC_DOMAIN_GUILD_APPLICATION,
    SYNC_DOMAIN_GUILD_ECONOMY,
    TEXT_SCENE_GUILD_ANNOUNCEMENT,
    TEXT_SCENE_GUILD_NAME,
    TEXT_VERDICT_PASS,
    activity_blocked,
    activity_state_of,
    announcement_valid,
    day_key,
    guild_emblem_price_diamond,
    guild_period_key,
    is_assignable_role,
    is_terminal_op_status,
    joined_long_enough,
    max_shop_buy_count,
    next_daily_reset_ms,
    next_weekly_reset_ms,
    normalize_guild_name,
    order_status_view,
    period_key,
    pick_activity_for_write,
    provable_cutoff_ms,
    reunion_observed,
    reunion_threshold,
    role_rank,
    select_visible_activities,
    week_key,
)
from .notify import GuildSyncDigest
from .rank_store import GuildRankStore, MemoryGuildRankStore
from .store import (
    ContentGuardChecker,
    GuildNotifier,
    GuildStoreCore,
    HomeZoneDirectory,
    NullContentGuardChecker,
    NullGuildNotifier,
    NullOnlineStatusResolver,
    NullPlayerNameResolver,
    OnlineStatusResolver,
    PlayerNameResolver,
)
from .trials import GuildTrialCoordinator
from .war import GuildWarManager
from .war_rules import RESULT_REPLAY_WINDOW_MS

logger = logging.getLogger(__name__)

SERVICE_GUILD = "guildpb.GuildService"
SERVICE_GUILD_INTERNAL = "guildpb.GuildInternal"
SERVICE_ROLE_FENCE = "rolefence.RoleFenceParticipant"

CODE = grpc.StatusCode

# GuildChangeKind 推送类型常量
CHANGE_MEMBER_JOINED = 1
CHANGE_MEMBER_LEFT = 2
CHANGE_MEMBER_KICKED = 3
CHANGE_ROLE_CHANGED = 4
CHANGE_LEADER_TRANSFERRED = 5
CHANGE_DISBANDED = 6
CHANGE_APPLICATION_RECEIVED = 7
CHANGE_APPLICATION_REJECTED = 8
CHANGE_FUNDS_CHANGED = 9
CHANGE_LEVEL_UP = 10
CHANGE_ANNOUNCEMENT_CHANGED = 11
CHANGE_ACTIVITY_CHANGED = 12
CHANGE_DELIVERY_DONE = 13
CHANGE_RENAMED = 14
CHANGE_WAR_UPDATED = 15
CHANGE_EMBLEM_CHANGED = 16
CHANGE_EMBLEM_UNLOCK_NOT_CHARGED = 17
CHANGE_WAR_BOUNTY_ACTIVATED = 18
CHANGE_WAR_BOUNTY_ESCROW_FAILED = 19
CHANGE_WAR_CREDIT_NOT_DELIVERED = 20
CHANGE_EMBLEM_UNLOCK_REFUNDING = 21


def _finalized_change_kind(ev: FinalizedAssetOp) -> int:
    """后台终结的资产指令推给本人的提示种类；0 表示不推。"""
    applied = ev.status == OP_STATUS_APPLIED
    if ev.kind == OP_KIND_DONATE:
        return CHANGE_FUNDS_CHANGED  # 没扣成也推：客户端据此重拉捐献页，看到次数已退回
    if ev.kind in (OP_KIND_SHOP, OP_KIND_ACTIVITY_REWARD):
        return CHANGE_DELIVERY_DONE  # 没进成也推：重拉的页面会列出这一笔的结局与原因
    if ev.kind in (OP_KIND_WAR_REWARD, OP_KIND_BOUNTY_PAYOUT):
        return CHANGE_DELIVERY_DONE if applied else CHANGE_WAR_CREDIT_NOT_DELIVERED
    if ev.kind == OP_KIND_BOUNTY_ESCROW:
        return CHANGE_WAR_BOUNTY_ACTIVATED if applied else CHANGE_WAR_BOUNTY_ESCROW_FAILED
    if ev.kind == OP_KIND_EMBLEM_UNLOCK:
        if ev.emblem_refund_owed:
            return CHANGE_EMBLEM_UNLOCK_REFUNDING
        # 只扣到一部分不推：「没扣成」对它不成立，由人工联系玩家。
        return 0 if ev.status == OP_STATUS_APPLIED_PARTIAL else CHANGE_EMBLEM_UNLOCK_NOT_CHARGED
    if ev.kind == OP_KIND_EMBLEM_REFUND:
        # 没送到的灵石没有回到背包，推「到账」是假话；存储层已打 ERROR 转人工。
        return CHANGE_DELIVERY_DONE if ev.status in (OP_STATUS_APPLIED, OP_STATUS_APPLIED_PARTIAL) else 0
    logger.error("guild asset op of unknown kind finalized, no push kind=%d op_id=%d", ev.kind, ev.op_id)
    return 0


_ASSET_SYNC_DOMAINS = (SYNC_DOMAIN_GUILD_ECONOMY, SYNC_DOMAIN_GUILD_ACTIVITY, SYNC_DOMAIN_GUILD)
# 一笔资产指令终结之后，本人哪些页面拉到的结果会变；没列出的（兑换、以后新加的）三页都算：多拉一次无害，漏拉才会一直显示旧数。
_FINALIZED_SYNC_DOMAINS = {
    OP_KIND_DONATE: (SYNC_DOMAIN_GUILD_ECONOMY, SYNC_DOMAIN_GUILD),
    # 活动页的「最近被拒」读的是本人入账流的最近几条，这几种里任何一条被拒都会挪动它。
    OP_KIND_ACTIVITY_REWARD: (SYNC_DOMAIN_GUILD_ACTIVITY,),
    OP_KIND_WAR_REWARD: (SYNC_DOMAIN_GUILD_ACTIVITY,),
    OP_KIND_BOUNTY_PAYOUT: (SYNC_DOMAIN_GUILD_ACTIVITY,),
    OP_KIND_EMBLEM_REFUND: (SYNC_DOMAIN_GUILD_ACTIVITY,),
    OP_KIND_EMBLEM_UNLOCK: (SYNC_DOMAIN_GUILD,),
    OP_KIND_BOUNTY_ESCROW: (),  # 只改帮战总览，那一页换连接就整页重拉
}


def _member_ids(guild: GuildData) -> list[int]:
    return [member.player_id for member in guild.members]


def _reviewer_ids(guild: GuildData | None) -> list[int]:
    """看得到待审数的人：长老与帮主。"""
    members = guild.members if guild is not None else ()
    return [member.player_id for member in members if role_rank(member.role) >= RANK_OFFICER]


def _has_session_metadata(context) -> bool:
    if context is None:
        return False
    for key, _ in context.invocation_metadata() or ():
        if key.lower() == SESSION_DETAIL:
            return True
    return False


class _SlidingQuota:
    """每玩家 60 秒滑动窗口申请配额（与 Go ApplicationQuotaPerMinute 口径一致）。"""

    def __init__(self, limit_per_minute: int) -> None:
        self._limit = max(1, int(limit_per_minute))
        self._hits: dict[int, deque[int]] = {}

    def allow(self, player_id: int, now_ms: int) -> bool:
        bucket = self._hits.setdefault(player_id, deque())
        cutoff = now_ms - 60_000
        while bucket and bucket[0] <= cutoff:
            bucket.popleft()
        if len(bucket) >= self._limit:
            return False
        bucket.append(now_ms)
        return True


class GuildService:
    """集中挂载 GuildService(29 RPC) / GuildInternal / RoleFenceParticipant 三个 gRPC 服务。"""

    def __init__(
        self,
        protocol: Protocol,
        store: GuildStoreCore,
        *,
        rank_store: GuildRankStore | None = None,
        caller_verifier: CallerVerifier | None = None,
        coordinator_secret: bytes = b"",
        home_zones: HomeZoneDirectory | None = None,
        player_names: PlayerNameResolver | None = None,
        online_resolver: OnlineStatusResolver | None = None,
        content_guard: ContentGuardChecker | None = None,
        notifier: GuildNotifier | None = None,
        sync_digest: GuildSyncDigest | None = None,
        asset_loop: GuildAssetOpLoop | None = None,
        trials: GuildTrialCoordinator | None = None,
        war: GuildWarManager | None = None,
        asset_op_enabled: bool = False,
        asset_op_lease_ms: int = 10_000,
        terminal_retention_days: int = 30,
        trials_enabled: bool = False,
        application_quota_per_minute: int = 10,
        request_budget_sec: float = 3.5,
        clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self.rank_store: GuildRankStore = rank_store or MemoryGuildRankStore(
            merged_zones=store.merged_zones, clock_ms=clock_ms
        )
        self._caller_verifier = caller_verifier
        self._coordinator_secret = coordinator_secret
        self._home_zones = home_zones
        self._player_names: PlayerNameResolver = player_names or NullPlayerNameResolver()
        self._online: OnlineStatusResolver = online_resolver or NullOnlineStatusResolver()
        self._content_guard: ContentGuardChecker = content_guard or NullContentGuardChecker()
        self._notifier: GuildNotifier = notifier or NullGuildNotifier()
        self._digest = sync_digest or GuildSyncDigest()
        self._asset_loop = asset_loop
        self._trials = trials
        self._asset_op_enabled = bool(asset_op_enabled)
        self._asset_op_lease_ms = int(asset_op_lease_ms)
        self._terminal_retention_days = int(terminal_retention_days)
        self._trials_enabled = bool(trials_enabled)
        self._quota = _SlidingQuota(application_quota_per_minute)
        self._budget_sec = float(request_budget_sec)
        self._clock_ms = clock_ms
        self.war: GuildWarManager = war if war is not None else GuildWarManager(
            protocol,
            store,
            player_names=self._player_names,
            online_resolver=self._online,
            asset_loop=asset_loop,
            notifier=self._notifier,
            asset_op_lease_ms=self._asset_op_lease_ms,
            clock_ms=clock_ms,
        )
        if self.store.on_asset_finalized is None:
            self.store.on_asset_finalized = self._on_asset_finalized

    async def _on_asset_finalized(self, ev: FinalizedAssetOp) -> None:
        """一笔资产指令终结并提交之后的提示，全部从这里出。

        玩家 RPC 里当场投递终结的不推本人：结局在他手上的回包里。其余只推本人，不向全帮广播；
        例外是帮徽买断到账，它改的是帮会的徽记，全帮都要知道。
        """
        # 摘要不分当场还是后台：手上的回包同样可能在断线时丢。
        self._digest.bump((ev.player_id,), *_FINALIZED_SYNC_DOMAINS.get(ev.kind, _ASSET_SYNC_DOMAINS))
        sync = is_sync_delivery()
        if ev.kind == OP_KIND_EMBLEM_UNLOCK and ev.status == OP_STATUS_APPLIED and not ev.emblem_refund_owed:
            guild = await self.store.get_guild(ev.guild_id)
            if guild is not None:
                actor_id, target_id = (ev.player_id, 0) if sync else (0, ev.player_id)
                recipients = [m.player_id for m in guild.members if not (sync and m.player_id == ev.player_id)]
                await self._notify_best_effort(CHANGE_EMBLEM_CHANGED, ev.guild_id, actor_id, target_id, recipients)
                self._digest.bump(_member_ids(guild), SYNC_DOMAIN_GUILD)
            return
        if sync:
            return
        change_kind = _finalized_change_kind(ev)
        if change_kind:
            await self._notify_best_effort(change_kind, ev.guild_id, 0, ev.player_id, [ev.player_id])

    async def _deliver_now(self, op: AssetOpRow) -> None:
        """玩家 RPC 里的同步首投。投不成只记日志，后台循环会接着投。"""
        if self._asset_loop is None:
            return
        try:
            with sync_delivery():
                await self._asset_loop.process_one(self.store.op_to_pending(op))
        except Exception as exc:
            logger.warning("guild sync asset delivery failed op_id=%d kind=%d err=%s", op.op_id, op.kind, exc)

    async def _settled_op(self, op: AssetOpRow) -> AssetOpRow:
        """首投之后回读这笔指令；读不到就按刚下单时的「正在结算」回，不能把已经写下的一单报成失败。"""
        try:
            return await self.store.get_asset_op(op.op_id, op.player_id) or op
        except Exception as exc:
            logger.warning("guild asset op reload failed op_id=%d err=%s", op.op_id, exc)
            return op

    def services(self) -> dict[str, dict[str, Callable]]:
        return {
            SERVICE_GUILD: {
                "CreateGuild": self.create_guild,
                "GetGuild": self.get_guild,
                "GetPlayerGuild": self.get_player_guild,
                "LeaveGuild": self.leave_guild,
                "DisbandGuild": self.disband_guild,
                "SetAnnouncement": self.set_announcement,
                "RenameGuild": self.rename_guild,
                "SetGuildMemberRole": self.set_guild_member_role,
                "KickGuildMember": self.kick_guild_member,
                "TransferGuildLeader": self.transfer_guild_leader,
                "ApplyJoinGuild": self.apply_join_guild,
                "CancelGuildApplication": self.cancel_guild_application,
                "ListMyGuildApplications": self.list_my_guild_applications,
                "ListGuildApplications": self.list_guild_applications,
                "ReviewGuildApplication": self.review_guild_application,
                "NotifyGuildChanged": self.notify_guild_changed,
                "UpdateGuildScore": self.update_guild_score,
                "GetGuildRank": self.get_guild_rank,
                "GetGuildRankByGuild": self.get_guild_rank_by_guild,
                "GetGuildDonateOptions": self.get_guild_donate_options,
                "DonateToGuild": self.donate_to_guild,
                "UpgradeGuild": self.upgrade_guild,
                "GetGuildShop": self.get_guild_shop,
                "BuyGuildShopGoods": self.buy_guild_shop_goods,
                "GetGuildActivities": self.get_guild_activities,
                "LightGuildLantern": self.light_guild_lantern,
                "ClaimGuildReunion": self.claim_guild_reunion,
                "StartGuildTrial": self.start_guild_trial,
                "RespondGuildTrialInvite": self.respond_guild_trial_invite,
                "GetGuildWarOverview": self.get_guild_war_overview,
                "SetGuildWarStance": self.set_guild_war_stance,
                "RegisterGuildWarGarrison": self.register_guild_war_garrison,
                "StartGuildWarBattle": self.start_guild_war_battle,
                "ClaimGuildWarMilestone": self.claim_guild_war_milestone,
                "ClaimGuildWarDividend": self.claim_guild_war_dividend,
                "PostGuildWarBounty": self.post_guild_war_bounty,
                "TrackGuildWarBounty": self.track_guild_war_bounty,
                "GetGuildWarBattleResult": self.get_guild_war_battle_result,
                "NotifyGuildWarAlert": self.notify_guild_war_alert,
                "InspectFieldWarTargets": self.inspect_field_war_targets,
                "IssueGuildWarFeud": self.issue_guild_war_feud,
                "RespondGuildWarFeud": self.respond_guild_war_feud,
                "GetGuildJianghuGrudgeWall": self.get_guild_jianghu_grudge_wall,
                "UnlockGuildEmblem": self.unlock_guild_emblem,
                "EquipGuildEmblem": self.equip_guild_emblem,
            },
            SERVICE_GUILD_INTERNAL: {
                "ListAppliedAssetOpsSince": self.list_applied_asset_ops_since,
            },
            SERVICE_ROLE_FENCE: {
                "PrepareRoleFreeze": self.prepare_role_freeze,
                "ApplyRoleFence": self.apply_role_fence,
                "PurgeRemovedRole": self.purge_removed_role,
            },
        }

    # -- 入口准入与原角色归属拦截（fail-closed） ------------------------------------------------

    async def _admit_client(self, context, path: str) -> RoleOriginal:
        if not _has_session_metadata(context):
            await context.abort(CODE.PERMISSION_DENIED, "client guild RPC requires verified gate session")
        if self._caller_verifier is None:
            await context.abort(CODE.UNAVAILABLE, "gate caller verifier not configured")
        try:
            raw = self._caller_verifier.authenticate(context.invocation_metadata(), path)
            if raw is None:
                await context.abort(CODE.PERMISSION_DENIED, "missing gate session identity")
            details = parse_details(self.protocol, raw)
        except AuthError as exc:
            await context.abort(CODE.UNAUTHENTICATED, f"invalid gate session signature: {exc}")
        if not details.player_id or not details.owner_revision or not details.authenticated_account:
            await context.abort(CODE.PERMISSION_DENIED, "incomplete online role identity in gate session")
        original = RoleOriginal(
            player_id=int(details.player_id),
            account=str(details.authenticated_account),
            owner_revision=int(details.owner_revision),
        )
        verdict = await self.store.verify_role_owner(original)
        if verdict == "reject":
            await context.abort(CODE.PERMISSION_DENIED, "role no longer belongs to this session identity")
        if verdict != "ok":
            await context.abort(CODE.ABORTED, "role ownership not verified, retry")
        return original

    async def _reject_session_metadata(self, context, what: str) -> None:
        if _has_session_metadata(context):
            await context.abort(CODE.PERMISSION_DENIED, f"client session cannot invoke {what}")

    async def _admit_coordinator(self, context, request: Message, path: str) -> None:
        await self._reject_session_metadata(context, "RoleFenceParticipant")
        if len(self._coordinator_secret) < 32:
            await context.abort(CODE.UNAVAILABLE, "role fence coordinator secret not configured")
        if not verify_service_call(path, request, "coordinator", self._clock_ms(), self._coordinator_secret):
            await context.abort(CODE.PERMISSION_DENIED, "invalid role fence coordinator signature")

    async def _with_budget(self, coro):
        if self._budget_sec > 0:
            async with asyncio.timeout(self._budget_sec):
                return await coro
        return await coro

    def _tip(self, tip_id: int, reason: str = "", *, params: Sequence[str] = ()) -> Message:
        """`reason` 是给运维看的英文说明，只进日志；玩家看到的只有提示码和文案要用的数字 `params`。"""
        logger.debug("guild request rejected tip=%d reason=%s", tip_id, reason)
        return self.protocol.message("TipInfoMessage", id=tip_id, parameters=params)

    async def _resolve_home_zone(self, player_id: int) -> tuple[int, Message | None]:
        if self._home_zones is None:
            return 0, self._tip(ERR_GUILD_HOME_ZONE_UNKNOWN, "home zone lookup not configured")
        try:
            zone_id = int(await self._home_zones.get_home_zone(player_id))
        except Exception as exc:
            logger.error("guild home zone lookup failed player=%d err=%s", player_id, exc)
            return 0, tip_for_error(self.protocol, StoreUnavailableError(str(exc)))
        if zone_id <= 0:
            return 0, self._tip(ERR_GUILD_HOME_ZONE_UNKNOWN, "home zone unknown")
        return zone_id, None

    async def _check_content(self, scene: int, player_id: int, text: str, sensitive_tip_id: int) -> Message | None:
        if not text:
            return None
        try:
            verdict = await self._content_guard.check_text(scene, player_id, text)
        except GuildTextCheckUnavailableError as exc:
            logger.error("guild content guard unavailable scene=%d player=%d err=%s", scene, player_id, exc)
            return self._tip(ERR_GUILD_TEXT_CHECK_UNAVAILABLE, "text check unavailable")
        if verdict != TEXT_VERDICT_PASS:
            return self._tip(sensitive_tip_id, "text contains sensitive content")
        return None

    async def _notify_best_effort(
        self, kind: int, guild_id: int, actor_id: int, target_id: int, recipients: Sequence[int]
    ) -> None:
        if not recipients:
            return
        try:
            await self._notifier.notify(kind, guild_id, actor_id, target_id, recipients)
        except Exception as exc:
            logger.error("guild notification failed kind=%d guild=%d err=%s", kind, guild_id, exc)

    # -- GuildInfo 与视图装配 -------------------------------------------------------------------

    async def _guild_info_for(self, guild: GuildData, viewer_id: int) -> Message:
        member_ids = [m.player_id for m in guild.members]
        name_ids = list(member_ids)
        if guild.leader_id > 0:
            name_ids.append(guild.leader_id)
        online_map = await self._online.batch_online(member_ids, strict=False)
        names = await self._player_names.batch_get_names(name_ids)

        lvl_cfg = self.store.catalog.levels.get(guild.level)
        max_officers = lvl_cfg.max_officers if lvl_cfg is not None else 0
        upgrade_cost = lvl_cfg.upgrade_cost_funds if lvl_cfg is not None else 0

        pending_count = 0
        if viewer_id > 0:
            viewer_member = guild.member(viewer_id)
            if viewer_member is not None and role_rank(viewer_member.role) >= RANK_OFFICER:
                try:
                    pending_count = await self.store.count_live_applications(guild.guild_id, self._clock_ms())
                except Exception as exc:
                    logger.error("guild count pending applications failed guild=%d err=%s", guild.guild_id, exc)

        officer_count = sum(1 for m in guild.members if m.role == ROLE_OFFICER)
        info = self.protocol.message(
            "guildpb.GuildInfo",
            guild_id=guild.guild_id,
            name=guild.name,
            leader_id=guild.leader_id,
            leader_name=names.get(guild.leader_id, ""),
            level=guild.level,
            announcement=guild.announcement,
            create_time_ms=guild.create_time_ms,
            max_members=guild.max_members,
            zone_id=self.store.merged_zones.final_zone(guild.zone_id),
            funds=guild.funds,
            max_officers=max_officers,
            officer_count=officer_count,
            upgrade_cost_funds=upgrade_cost,
            pending_application_count=pending_count,
            renamed_ms=guild.renamed_ms,
            emblem_skin_id=guild.emblem_skin_id,
            unlocked_emblem_bits=guild.unlocked_emblem_bits,
        )
        for m in guild.members:
            info.members.add(
                player_id=m.player_id,
                role=m.role,
                join_time_ms=m.join_time_ms,
                last_active_ms=m.last_active_ms,
                online=bool(online_map.get(m.player_id, False)),
                name=names.get(m.player_id, ""),
                contribution_total=m.contribution_total,
                contribution_balance=m.contribution_balance,
            )
        return info

    async def _current_guild_info(self, player_id: int) -> Message | None:
        try:
            guild = await self.store.get_player_guild(player_id)
        except Exception as exc:
            logger.warning("guild load current snapshot failed player=%d err=%s", player_id, exc)
            return None
        if guild is None:
            return None
        return await self._guild_info_for(guild, player_id)

    async def _bind_expected_guild(self, player_id: int, expected_guild_id: int) -> tuple[int, bool]:
        """返回 ``(guild_id, mismatched)``。"""
        actual = await self.store.get_player_guild_id(player_id)
        if expected_guild_id != 0:
            if actual != expected_guild_id:
                return 0, True
            return expected_guild_id, False
        return actual, False

    def _donation_view(self, op: AssetOpRow) -> Message:
        order_status, reason = order_status_view(op.status, op.last_reason, op.reason_tip_id)
        currency_type = 0
        cost_amount = 0
        if op.payload:
            try:
                bundle = self.protocol.parse("AssetBundle", op.payload)
                if len(bundle.currencies) == 1:
                    currency_type = int(bundle.currencies[0].currency_type)
                    cost_amount = int(bundle.currencies[0].amount)
            except DecodeError:
                pass
        return self.protocol.message(
            "guildpb.GuildDonationView",
            op_id=op.op_id,
            donate_id=op.ref_id,
            status=order_status,
            currency_type=currency_type,
            cost_amount=cost_amount,
            contribution_gain=op.contribution_delta,
            funds_gain=op.funds_delta,
            reason_tip_id=reason,
            created_ms=op.created_ms,
        )

    def _shop_order_view(self, op: AssetOpRow) -> Message:
        order_status, reason = order_status_view(op.status, op.last_reason, op.reason_tip_id)
        return self.protocol.message(
            "guildpb.GuildShopOrderView",
            op_id=op.op_id,
            goods_id=op.ref_id,
            count=op.ref_count,
            status=order_status,
            cost_contribution=op.contribution_delta,
            reason_tip_id=reason,
            created_ms=op.created_ms,
        )

    # -- 核心 CRUD / 信息 RPC（7 个） -----------------------------------------------------------

    async def create_guild(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        parsed = normalize_guild_name(str(request.name))
        if parsed is None:
            return self.protocol.message(
                "guildpb.CreateGuildResponse",
                error_message=self._tip(ERR_GUILD_NAME_INVALID, "invalid guild name"),
            )
        display_name, name_norm = parsed
        zone_id, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.CreateGuildResponse", error_message=tip)

        tip = await self._check_content(TEXT_SCENE_GUILD_NAME, actor.player_id, display_name, ERR_GUILD_NAME_SENSITIVE)
        if tip is not None:
            return self.protocol.message("guildpb.CreateGuildResponse", error_message=tip)

        now_ms = self._clock_ms()
        try:
            guild = await self._with_budget(
                self.store.create_guild(actor, name=display_name, name_norm=name_norm, zone_id=zone_id, now_ms=now_ms)
            )
        except StoreUnavailableError as exc:
            err_tip = (
                self._tip(ERR_GUILD_ID_GEN_UNAVAILABLE, "id generator unavailable")
                if "guild_id" in str(exc)
                else tip_for_error(self.protocol, exc)
            )
            return self.protocol.message("guildpb.CreateGuildResponse", error_message=err_tip)
        except Exception as exc:
            return self.protocol.message(
                "guildpb.CreateGuildResponse", error_message=tip_for_error(self.protocol, exc)
            )

        try:
            await self.rank_store.upsert_score(guild.guild_id, zone_id, 0, 0)
        except Exception as exc:
            logger.error("guild add new guild to rank failed guild=%d zone=%d err=%s", guild.guild_id, zone_id, exc)

        # 建帮同时清掉了他的全部申请。
        self._digest.bump((actor.player_id,), SYNC_DOMAIN_GUILD, SYNC_DOMAIN_GUILD_APPLICATION)
        return self.protocol.message(
            "guildpb.CreateGuildResponse", guild=await self._guild_info_for(guild, actor.player_id)
        )

    async def get_guild(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        zone_id, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.GetGuildResponse", error_message=tip)
        try:
            guild = await self._with_budget(self.store.get_guild(int(request.guild_id)))
        except Exception as exc:
            return self.protocol.message("guildpb.GetGuildResponse", error_message=tip_for_error(self.protocol, exc))
        if guild is None or not self.store.merged_zones.same_zone(guild.zone_id, zone_id):
            return self.protocol.message(
                "guildpb.GetGuildResponse", error_message=self._tip(ERR_GUILD_NOT_FOUND, "guild not found")
            )
        return self.protocol.message(
            "guildpb.GetGuildResponse", guild=await self._guild_info_for(guild, actor.player_id)
        )

    async def get_player_guild(self, request: Message, context, path: str) -> Message:
        # 匿名内部只读例外（mail 领附件按 req.player_id 查所在帮会，pending_application_count 恒 0）
        if _has_session_metadata(context):
            actor = await self._admit_client(context, path)
            player_id = actor.player_id
            viewer_id = actor.player_id
        else:
            player_id = int(request.player_id)
            viewer_id = 0
        if player_id <= 0:
            return self.protocol.message(
                "guildpb.GetPlayerGuildResponse", error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild")
            )
        try:
            guild = await self._with_budget(self.store.get_player_guild(player_id))
        except Exception as exc:
            return self.protocol.message(
                "guildpb.GetPlayerGuildResponse", error_message=tip_for_error(self.protocol, exc)
            )
        if guild is None:
            return self.protocol.message(
                "guildpb.GetPlayerGuildResponse", error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild")
            )
        return self.protocol.message(
            "guildpb.GetPlayerGuildResponse", guild=await self._guild_info_for(guild, viewer_id)
        )

    async def leave_guild(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        _, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.LeaveGuildResponse", error_message=tip)

        expected = int(request.expected_guild_id)
        try:
            guild_id, mismatched = await self._bind_expected_guild(actor.player_id, expected)
            if mismatched or guild_id == 0:
                return self.protocol.message(
                    "guildpb.LeaveGuildResponse", error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in guild")
                )
            res = await self._with_budget(self.store.leave_guild(actor, guild_id, self._clock_ms()))
        except (GuildNotFoundError, GuildNotInGuildError) as exc:
            if expected != 0:
                return self.protocol.message(
                    "guildpb.LeaveGuildResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in expected guild"),
                )
            return self.protocol.message(
                "guildpb.LeaveGuildResponse", error_message=tip_for_error(self.protocol, exc)
            )
        except Exception as exc:
            return self.protocol.message(
                "guildpb.LeaveGuildResponse", error_message=tip_for_error(self.protocol, exc)
            )

        await self._notify_best_effort(
            CHANGE_MEMBER_LEFT,
            guild_id,
            actor.player_id,
            actor.player_id,
            [m.player_id for m in res.guild.members if m.player_id != actor.player_id],
        )
        self._digest.bump((*_member_ids(res.guild), actor.player_id), SYNC_DOMAIN_GUILD)
        return self.protocol.message("guildpb.LeaveGuildResponse")

    async def disband_guild(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        _, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.DisbandGuildResponse", error_message=tip)

        expected = int(request.expected_guild_id)
        try:
            guild_id, mismatched = await self._bind_expected_guild(actor.player_id, expected)
            if mismatched or guild_id == 0:
                return self.protocol.message(
                    "guildpb.DisbandGuildResponse", error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in guild")
                )
            res = await self._with_budget(self.store.disband_guild(actor, guild_id, self._clock_ms()))
        except (GuildNotFoundError, GuildNotInGuildError) as exc:
            if expected != 0:
                return self.protocol.message(
                    "guildpb.DisbandGuildResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in expected guild"),
                )
            if isinstance(exc, GuildNotInGuildError):
                return self.protocol.message(
                    "guildpb.DisbandGuildResponse", error_message=self._tip(ERR_GUILD_NOT_LEADER, "not guild leader")
                )
            return self.protocol.message(
                "guildpb.DisbandGuildResponse", error_message=tip_for_error(self.protocol, exc)
            )
        except GuildRankTooLowError:
            return self.protocol.message(
                "guildpb.DisbandGuildResponse", error_message=self._tip(ERR_GUILD_NOT_LEADER, "not guild leader")
            )
        except Exception as exc:
            return self.protocol.message(
                "guildpb.DisbandGuildResponse", error_message=tip_for_error(self.protocol, exc)
            )

        await self._bury_rank(guild_id, res.zone_id)
        await self._notify_best_effort(
            CHANGE_DISBANDED,
            guild_id,
            actor.player_id,
            0,
            [pid for pid in res.member_ids if pid != actor.player_id],
        )
        await self.war.announce_feud_ended(res.forfeited_feud)
        self._digest.bump(res.member_ids, SYNC_DOMAIN_GUILD)
        return self.protocol.message("guildpb.DisbandGuildResponse")

    async def _bury_rank(self, guild_id: int, zone_id: int) -> None:
        """解散之后从所有榜上摘掉，失败只记日志。

        先摘它自己那一组：玩家看得见的就是这几张，墓碑也立在这里；后面那段没跑完，剩下的只是没人看的旧榜。
        """
        try:
            await self.rank_store.bury_guild(guild_id, zone_id)
            await self.rank_store.remove_guild(guild_id, await self.store.list_guild_zones())
        except Exception as exc:
            logger.error("guild bury rank failed guild=%d zone=%d err=%s", guild_id, zone_id, exc)

    async def set_announcement(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        text = str(request.announcement)
        if not announcement_valid(text):
            return self.protocol.message(
                "guildpb.SetAnnouncementResponse",
                error_message=self._tip(ERR_GUILD_ANNOUNCEMENT_TOO_LONG, "announcement too long"),
            )
        _, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.SetAnnouncementResponse", error_message=tip)

        tip = await self._check_content(
            TEXT_SCENE_GUILD_ANNOUNCEMENT, actor.player_id, text, ERR_GUILD_ANNOUNCEMENT_SENSITIVE
        )
        if tip is not None:
            return self.protocol.message("guildpb.SetAnnouncementResponse", error_message=tip)

        try:
            snap = await self._with_budget(self.store.set_announcement(actor, int(request.guild_id), text))
        except Exception as exc:
            return self.protocol.message(
                "guildpb.SetAnnouncementResponse", error_message=tip_for_error(self.protocol, exc)
            )

        await self._notify_best_effort(
            CHANGE_ANNOUNCEMENT_CHANGED,
            snap.guild_id,
            actor.player_id,
            0,
            [m.player_id for m in snap.members if m.player_id != actor.player_id],
        )
        self._digest.bump(_member_ids(snap), SYNC_DOMAIN_GUILD)
        return self.protocol.message(
            "guildpb.SetAnnouncementResponse", guild=await self._guild_info_for(snap, actor.player_id)
        )

    async def rename_guild(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        guild_id = int(request.guild_id)
        if guild_id == 0:
            return self.protocol.message(
                "guildpb.RenameGuildResponse", error_message=self._tip(ERR_GUILD_NOT_FOUND, "guild not found")
            )
        parsed = normalize_guild_name(str(request.name))
        if parsed is None:
            return self.protocol.message(
                "guildpb.RenameGuildResponse", error_message=self._tip(ERR_GUILD_NAME_INVALID, "invalid guild name")
            )
        display_name, new_norm = parsed
        _, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.RenameGuildResponse", error_message=tip)

        tip = await self._check_content(TEXT_SCENE_GUILD_NAME, actor.player_id, display_name, ERR_GUILD_NAME_SENSITIVE)
        if tip is not None:
            return self.protocol.message("guildpb.RenameGuildResponse", error_message=tip)

        try:
            snap, next_allowed_ms = await self._with_budget(
                self.store.rename_guild(
                    actor,
                    guild_id=guild_id,
                    new_name=display_name,
                    new_norm=new_norm,
                    now_ms=self._clock_ms(),
                )
            )
        except GuildRenameCooldownError as exc:
            return self.protocol.message(
                "guildpb.RenameGuildResponse",
                error_message=self._tip(ERR_GUILD_RENAME_COOLDOWN, "guild rename cooldown"),
                next_rename_time=exc.next_rename_ms // 1000,
            )
        except GuildRankTooLowError:
            return self.protocol.message(
                "guildpb.RenameGuildResponse",
                error_message=self._tip(ERR_GUILD_NOT_LEADER, "only leader can rename guild"),
            )
        except Exception as exc:
            return self.protocol.message(
                "guildpb.RenameGuildResponse", error_message=tip_for_error(self.protocol, exc)
            )

        await self._notify_best_effort(
            CHANGE_RENAMED,
            snap.guild_id,
            actor.player_id,
            0,
            [m.player_id for m in snap.members if m.player_id != actor.player_id],
        )
        self._digest.bump(_member_ids(snap), SYNC_DOMAIN_GUILD)
        return self.protocol.message(
            "guildpb.RenameGuildResponse",
            guild=await self._guild_info_for(snap, actor.player_id),
            next_rename_time=next_allowed_ms // 1000,
        )

    # -- 成员管理 RPC（3 个） -------------------------------------------------------------------

    def _target_tip(self, actor_id: int, target_id: int) -> Message | None:
        if target_id == 0:
            return self._tip(ERR_GUILD_TARGET_NOT_MEMBER, "target player id is zero")
        if target_id == actor_id:
            return self._tip(ERR_GUILD_CANNOT_TARGET_SELF, "cannot target self")
        return None

    async def set_guild_member_role(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        _, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.SetGuildMemberRoleResponse", error_message=tip)
        target_id = int(request.target_player_id)
        if (t_tip := self._target_tip(actor.player_id, target_id)) is not None:
            return self.protocol.message("guildpb.SetGuildMemberRoleResponse", error_message=t_tip)
        role = int(request.role)
        if not is_assignable_role(role):
            return self.protocol.message(
                "guildpb.SetGuildMemberRoleResponse",
                error_message=self._tip(ERR_GUILD_NO_PERMISSION, "role not assignable"),
            )

        expected = int(request.expected_guild_id)
        try:
            guild_id, mismatched = await self._bind_expected_guild(actor.player_id, expected)
            if mismatched:
                return self.protocol.message(
                    "guildpb.SetGuildMemberRoleResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in expected guild"),
                    guild=await self._current_guild_info(actor.player_id),
                )
            if guild_id == 0:
                return self.protocol.message(
                    "guildpb.SetGuildMemberRoleResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            res = await self._with_budget(self.store.set_member_role(actor, guild_id, target_id, role))
        except (GuildNotFoundError, GuildNotInGuildError) as exc:
            if expected != 0:
                return self.protocol.message(
                    "guildpb.SetGuildMemberRoleResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in expected guild"),
                    guild=await self._current_guild_info(actor.player_id),
                )
            return self.protocol.message(
                "guildpb.SetGuildMemberRoleResponse", error_message=tip_for_error(self.protocol, exc)
            )
        except Exception as exc:
            return self.protocol.message(
                "guildpb.SetGuildMemberRoleResponse", error_message=tip_for_error(self.protocol, exc)
            )

        if res.changed:
            await self._notify_best_effort(
                CHANGE_ROLE_CHANGED,
                guild_id,
                actor.player_id,
                target_id,
                [m.player_id for m in res.guild.members if m.player_id != actor.player_id],
            )
            self._digest.bump(_member_ids(res.guild), SYNC_DOMAIN_GUILD)
        return self.protocol.message(
            "guildpb.SetGuildMemberRoleResponse", guild=await self._guild_info_for(res.guild, actor.player_id)
        )

    async def kick_guild_member(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        _, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.KickGuildMemberResponse", error_message=tip)
        target_id = int(request.target_player_id)
        if (t_tip := self._target_tip(actor.player_id, target_id)) is not None:
            return self.protocol.message("guildpb.KickGuildMemberResponse", error_message=t_tip)

        expected = int(request.expected_guild_id)
        try:
            guild_id, mismatched = await self._bind_expected_guild(actor.player_id, expected)
            if mismatched:
                return self.protocol.message(
                    "guildpb.KickGuildMemberResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in expected guild"),
                    guild=await self._current_guild_info(actor.player_id),
                )
            if guild_id == 0:
                return self.protocol.message(
                    "guildpb.KickGuildMemberResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            res = await self._with_budget(self.store.kick_member(actor, guild_id, target_id, self._clock_ms()))
        except (GuildNotFoundError, GuildNotInGuildError) as exc:
            if expected != 0:
                return self.protocol.message(
                    "guildpb.KickGuildMemberResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in expected guild"),
                    guild=await self._current_guild_info(actor.player_id),
                )
            return self.protocol.message(
                "guildpb.KickGuildMemberResponse", error_message=tip_for_error(self.protocol, exc)
            )
        except Exception as exc:
            return self.protocol.message(
                "guildpb.KickGuildMemberResponse", error_message=tip_for_error(self.protocol, exc)
            )

        recipients = [m.player_id for m in res.guild.members if m.player_id != actor.player_id] + [target_id]
        await self._notify_best_effort(CHANGE_MEMBER_KICKED, guild_id, actor.player_id, target_id, recipients)
        self._digest.bump((*_member_ids(res.guild), target_id), SYNC_DOMAIN_GUILD)
        return self.protocol.message(
            "guildpb.KickGuildMemberResponse", guild=await self._guild_info_for(res.guild, actor.player_id)
        )

    async def transfer_guild_leader(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        _, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.TransferGuildLeaderResponse", error_message=tip)
        target_id = int(request.target_player_id)
        if (t_tip := self._target_tip(actor.player_id, target_id)) is not None:
            return self.protocol.message("guildpb.TransferGuildLeaderResponse", error_message=t_tip)

        expected = int(request.expected_guild_id)
        try:
            guild_id, mismatched = await self._bind_expected_guild(actor.player_id, expected)
            if mismatched:
                return self.protocol.message(
                    "guildpb.TransferGuildLeaderResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in expected guild"),
                    guild=await self._current_guild_info(actor.player_id),
                )
            if guild_id == 0:
                return self.protocol.message(
                    "guildpb.TransferGuildLeaderResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            res = await self._with_budget(self.store.transfer_leader(actor, guild_id, target_id))
        except (GuildNotFoundError, GuildNotInGuildError) as exc:
            if expected != 0:
                return self.protocol.message(
                    "guildpb.TransferGuildLeaderResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in expected guild"),
                    guild=await self._current_guild_info(actor.player_id),
                )
            return self.protocol.message(
                "guildpb.TransferGuildLeaderResponse", error_message=tip_for_error(self.protocol, exc)
            )
        except Exception as exc:
            return self.protocol.message(
                "guildpb.TransferGuildLeaderResponse", error_message=tip_for_error(self.protocol, exc)
            )

        await self._notify_best_effort(
            CHANGE_LEADER_TRANSFERRED,
            guild_id,
            actor.player_id,
            target_id,
            [m.player_id for m in res.guild.members if m.player_id != actor.player_id],
        )
        self._digest.bump(_member_ids(res.guild), SYNC_DOMAIN_GUILD)
        return self.protocol.message(
            "guildpb.TransferGuildLeaderResponse", guild=await self._guild_info_for(res.guild, actor.player_id)
        )

    # -- 入帮申请 RPC（5 个） -------------------------------------------------------------------

    async def apply_join_guild(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        zone_id, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.ApplyJoinGuildResponse", error_message=tip)
        guild_id = int(request.guild_id)
        if guild_id == 0:
            return self.protocol.message(
                "guildpb.ApplyJoinGuildResponse", error_message=self._tip(ERR_GUILD_NOT_FOUND, "guild id is zero")
            )
        now_ms = self._clock_ms()
        if not self._quota.allow(actor.player_id, now_ms):
            return self.protocol.message(
                "guildpb.ApplyJoinGuildResponse",
                error_message=self._tip(ERR_RATE_LIMIT_EXCEEDED, "too many guild applications, retry later"),
            )
        try:
            res = await self._with_budget(self.store.apply_to_guild(actor, guild_id, zone_id, now_ms))
        except Exception as exc:
            return self.protocol.message(
                "guildpb.ApplyJoinGuildResponse", error_message=tip_for_error(self.protocol, exc)
            )
        if res.inserted and res.reviewer_ids:
            await self._notify_best_effort(
                CHANGE_APPLICATION_RECEIVED, guild_id, actor.player_id, actor.player_id, res.reviewer_ids
            )
        self._digest.bump((actor.player_id,), SYNC_DOMAIN_GUILD_APPLICATION)
        if res.inserted:
            self._digest.bump(res.reviewer_ids, SYNC_DOMAIN_GUILD)  # 他们看得到待审数
        return self.protocol.message("guildpb.ApplyJoinGuildResponse")

    async def cancel_guild_application(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        _, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.CancelGuildApplicationResponse", error_message=tip)
        guild_id = int(request.guild_id)
        if guild_id == 0:
            return self.protocol.message(
                "guildpb.CancelGuildApplicationResponse",
                error_message=self._tip(ERR_GUILD_APPLICATION_NOT_FOUND, "guild id is zero"),
            )
        try:
            await self._with_budget(self.store.cancel_application(actor, guild_id, self._clock_ms()))
        except Exception as exc:
            return self.protocol.message(
                "guildpb.CancelGuildApplicationResponse", error_message=tip_for_error(self.protocol, exc)
            )
        self._digest.bump((actor.player_id,), SYNC_DOMAIN_GUILD_APPLICATION)
        try:
            self._digest.bump(_reviewer_ids(await self.store.get_guild(guild_id)), SYNC_DOMAIN_GUILD)
        except Exception as exc:
            logger.warning("guild reviewers not told about a cancelled application guild=%d err=%s", guild_id, exc)
        return self.protocol.message("guildpb.CancelGuildApplicationResponse")

    async def list_my_guild_applications(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        zone_id, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.ListMyGuildApplicationsResponse", error_message=tip)
        try:
            if await self.store.get_player_guild_id(actor.player_id) > 0:
                return self.protocol.message("guildpb.ListMyGuildApplicationsResponse")
            rows = await self._with_budget(
                self.store.list_my_applications(actor.player_id, self._clock_ms(), MY_APPLICATIONS_LIMIT)
            )
            guilds: list[tuple[GuildData, int, int]] = []
            leader_ids: list[int] = []
            for row in rows:
                g = await self.store.get_guild(row.guild_id)
                if g is None or not self.store.merged_zones.same_zone(g.zone_id, zone_id):
                    continue
                guilds.append((g, row.apply_ms, row.expire_ms))
                leader_ids.append(g.leader_id)
            names = await self._player_names.batch_get_names(leader_ids)
        except Exception as exc:
            return self.protocol.message(
                "guildpb.ListMyGuildApplicationsResponse", error_message=tip_for_error(self.protocol, exc)
            )
        resp = self.protocol.message("guildpb.ListMyGuildApplicationsResponse")
        for g, apply_ms, expire_ms in guilds:
            resp.applications.add(
                guild_id=g.guild_id,
                guild_name=g.name,
                level=g.level,
                member_count=len(g.members),
                max_members=g.max_members,
                leader_id=g.leader_id,
                leader_name=names.get(g.leader_id, ""),
                apply_ms=apply_ms,
                expire_ms=expire_ms,
            )
        return resp

    async def list_guild_applications(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        try:
            guild_id = await self.store.get_player_guild_id(actor.player_id)
            if guild_id == 0:
                return self.protocol.message(
                    "guildpb.ListGuildApplicationsResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            rows = await self._with_budget(
                self.store.list_guild_applications(
                    actor.player_id,
                    guild_id,
                    self._clock_ms(),
                    self.store.catalog.rule.max_pending_applications_per_guild,
                )
            )
            ids = [r.player_id for r in rows]
            online_map = await self._online.batch_online(ids, strict=False)
            names = await self._player_names.batch_get_names(ids)
        except Exception as exc:
            return self.protocol.message(
                "guildpb.ListGuildApplicationsResponse", error_message=tip_for_error(self.protocol, exc)
            )
        resp = self.protocol.message("guildpb.ListGuildApplicationsResponse")
        for r in rows:
            resp.applicants.add(
                player_id=r.player_id,
                name=names.get(r.player_id, ""),
                online=bool(online_map.get(r.player_id, False)),
                apply_ms=r.apply_ms,
                expire_ms=r.expire_ms,
            )
        return resp

    async def review_guild_application(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        applicant_id = int(request.applicant_player_id)
        if applicant_id == 0:
            return self.protocol.message(
                "guildpb.ReviewGuildApplicationResponse",
                error_message=self._tip(ERR_GUILD_APPLICATION_NOT_FOUND, "applicant player id is zero"),
            )
        if applicant_id == actor.player_id:
            return self.protocol.message(
                "guildpb.ReviewGuildApplicationResponse",
                error_message=self._tip(ERR_GUILD_CANNOT_TARGET_SELF, "cannot review own application"),
            )
        _, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.ReviewGuildApplicationResponse", error_message=tip)

        approve = bool(request.approve)
        applicant_zone = 0
        if approve:
            a_zone, a_tip = await self._resolve_home_zone(applicant_id)
            if a_tip is not None or a_zone <= 0:
                return self.protocol.message(
                    "guildpb.ReviewGuildApplicationResponse",
                    error_message=self._tip(ERR_GUILD_APPLICATION_NOT_FOUND, "applicant home zone unknown"),
                )
            applicant_zone = a_zone

        try:
            guild_id = await self.store.get_player_guild_id(actor.player_id)
            if guild_id == 0:
                return self.protocol.message(
                    "guildpb.ReviewGuildApplicationResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            res = await self._with_budget(
                self.store.review_application(
                    actor,
                    guild_id=guild_id,
                    applicant_id=applicant_id,
                    approve=approve,
                    applicant_zone=applicant_zone,
                    now_ms=self._clock_ms(),
                )
            )
        except GuildZoneMismatchError:
            return self.protocol.message(
                "guildpb.ReviewGuildApplicationResponse",
                error_message=self._tip(ERR_GUILD_APPLICATION_NOT_FOUND, "applicant is in another zone"),
            )
        except Exception as exc:
            return self.protocol.message(
                "guildpb.ReviewGuildApplicationResponse", error_message=tip_for_error(self.protocol, exc)
            )

        self._digest.bump((applicant_id,), SYNC_DOMAIN_GUILD_APPLICATION)
        self._digest.bump(_member_ids(res.guild) if res.approved else _reviewer_ids(res.guild), SYNC_DOMAIN_GUILD)
        if res.approved:
            await self._notify_best_effort(
                CHANGE_MEMBER_JOINED,
                guild_id,
                actor.player_id,
                applicant_id,
                [m.player_id for m in res.guild.members if m.player_id != actor.player_id],
            )
        else:
            await self._notify_best_effort(
                CHANGE_APPLICATION_REJECTED, guild_id, actor.player_id, applicant_id, [applicant_id]
            )
        return self.protocol.message(
            "guildpb.ReviewGuildApplicationResponse", guild=await self._guild_info_for(res.guild, actor.player_id)
        )

    # -- 推送占位（1 个） -----------------------------------------------------------------------

    async def notify_guild_changed(self, request: Message, context, path: str) -> Message:
        await self._reject_session_metadata(context, "NotifyGuildChanged")
        return self.protocol.message("Empty")

    # -- 排行榜 RPC（3 个） ---------------------------------------------------------------------

    async def update_guild_score(self, request: Message, context, path: str) -> Message:
        await self._reject_session_metadata(context, "UpdateGuildScore")
        guild_id = int(request.guild_id)
        req_zone = int(request.zone_id)
        score = int(request.score)
        try:
            auth_zone, new_version = await self._with_budget(self.store.update_guild_score(guild_id, score))
            if req_zone > 0 and not self.store.merged_zones.same_zone(req_zone, auth_zone):
                logger.warning(
                    "UpdateGuildScore ignored caller zone=%d; using authoritative guild zone=%d guild=%d",
                    req_zone,
                    auth_zone,
                    guild_id,
                )
            if auth_zone > 0:
                await self.rank_store.upsert_score(guild_id, auth_zone, score, new_version)
        except Exception as exc:
            return self.protocol.message(
                "guildpb.UpdateGuildScoreResponse", error_message=tip_for_error(self.protocol, exc)
            )
        return self.protocol.message("guildpb.UpdateGuildScoreResponse")

    async def get_guild_rank(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        zone_id, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.GetGuildRankResponse", error_message=tip)

        page = int(request.page) or 1
        page_size = min(int(request.page_size) or DEFAULT_RANK_PAGE_SIZE, MAX_RANK_PAGE_SIZE)
        try:
            entries, total = await self._with_budget(self.rank_store.get_page(zone_id, page, page_size))
            guilds_by_id: dict[int, GuildData] = {}
            leader_ids: list[int] = []
            for e in entries:
                g = await self.store.get_guild(e.guild_id)
                if g is not None:
                    guilds_by_id[e.guild_id] = g
                    leader_ids.append(g.leader_id)
            names = await self._player_names.batch_get_names(leader_ids)
        except Exception as exc:
            return self.protocol.message(
                "guildpb.GetGuildRankResponse", error_message=tip_for_error(self.protocol, exc)
            )

        resp = self.protocol.message(
            "guildpb.GetGuildRankResponse", total_count=total, page=page, page_size=page_size
        )
        for e in entries:
            g = guilds_by_id.get(e.guild_id)
            resp.entries.add(
                guild_id=e.guild_id,
                name=g.name if g else "",
                leader_id=g.leader_id if g else 0,
                level=g.level if g else 0,
                member_count=len(g.members) if g else 0,
                score=e.score,
                rank=e.rank,
                leader_name=names.get(g.leader_id, "") if g else "",
            )
        return resp

    async def get_guild_rank_by_guild(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        zone_id, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.GetGuildRankByGuildResponse", error_message=tip)

        guild_id = int(request.guild_id)
        try:
            entry = await self._with_budget(self.rank_store.get_rank(guild_id, zone_id))
            if entry.rank == 0:
                return self.protocol.message(
                    "guildpb.GetGuildRankByGuildResponse",
                    error_message=self._tip(ERR_GUILD_NOT_RANKED, "guild not ranked"),
                )
            g = await self.store.get_guild(guild_id)
            names = await self._player_names.batch_get_names([g.leader_id]) if g is not None else {}
        except Exception as exc:
            return self.protocol.message(
                "guildpb.GetGuildRankByGuildResponse", error_message=tip_for_error(self.protocol, exc)
            )

        pb_entry = self.protocol.message(
            "guildpb.GuildRankEntry",
            guild_id=entry.guild_id,
            score=entry.score,
            rank=entry.rank,
            name=g.name if g else "",
            leader_id=g.leader_id if g else 0,
            level=g.level if g else 0,
            member_count=len(g.members) if g else 0,
            leader_name=names.get(g.leader_id, "") if g else "",
        )
        return self.protocol.message("guildpb.GetGuildRankByGuildResponse", entry=pb_entry)

    # -- 帮会经济 RPC（5 个） -------------------------------------------------------------------

    async def upgrade_guild(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        try:
            guild = await self.store.get_player_guild(actor.player_id)
            if guild is None:
                return self.protocol.message(
                    "guildpb.UpgradeGuildResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            res = await self._with_budget(
                self.store.upgrade_guild(actor, guild.guild_id, int(request.expected_level))
            )
        except (GuildNotFoundError, GuildNotInGuildError) as exc:
            return self.protocol.message(
                "guildpb.UpgradeGuildResponse", error_message=tip_for_error(self.protocol, exc)
            )
        except Exception as exc:
            return self.protocol.message(
                "guildpb.UpgradeGuildResponse",
                error_message=tip_for_error(self.protocol, exc),
                guild=await self._current_guild_info(actor.player_id),
            )

        if res.changed:
            await self._notify_best_effort(
                CHANGE_LEVEL_UP,
                guild.guild_id,
                actor.player_id,
                0,
                [pid for pid in res.member_ids if pid != actor.player_id],
            )
            # 捐献档位、商品和活动的解锁都看帮会等级。
            self._digest.bump(
                res.member_ids, SYNC_DOMAIN_GUILD, SYNC_DOMAIN_GUILD_ECONOMY, SYNC_DOMAIN_GUILD_ACTIVITY
            )
        return self.protocol.message(
            "guildpb.UpgradeGuildResponse", guild=await self._current_guild_info(actor.player_id)
        )

    async def get_guild_donate_options(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        now_ms = self._clock_ms()
        try:
            guild = await self.store.get_player_guild(actor.player_id)
            if guild is None:
                return self.protocol.message(
                    "guildpb.GetGuildDonateOptionsResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            contrib = await self.store.get_member_contribution(guild.guild_id, actor.player_id)
            if contrib is None:
                return self.protocol.message(
                    "guildpb.GetGuildDonateOptionsResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not a member of the guild"),
                )
            total_c, balance_c = contrib
            w_key = week_key(now_ms)
            usage = await self.store.get_counter_usage(actor.player_id, COUNTER_KIND_DONATE, (w_key,))
            pending = await self.store.list_pending_ops(actor.player_id, ASSET_STREAM_GUILD_DEBIT, ASSET_OP_MAX_PENDING)
            recent = await self.store.list_recent_ops(actor.player_id, ASSET_STREAM_GUILD_DEBIT, RECENT_SCAN_LIMIT)
        except Exception as exc:
            return self.protocol.message(
                "guildpb.GetGuildDonateOptionsResponse", error_message=tip_for_error(self.protocol, exc)
            )

        resp = self.protocol.message(
            "guildpb.GetGuildDonateOptionsResponse",
            contribution_total=total_c,
            contribution_balance=balance_c,
            next_daily_reset_ms=next_weekly_reset_ms(now_ms),
        )
        for cfg in self.store.catalog.sorted_donates():
            resp.options.add(
                donate_id=cfg.donate_id,
                currency_type=cfg.currency_type,
                cost_amount=cfg.cost_amount,
                contribution_gain=cfg.contribution_gain,
                funds_gain=cfg.funds_gain,
                daily_limit=cfg.daily_limit,
                used_today=usage.get((cfg.donate_id, w_key), 0),
                min_guild_level=cfg.min_guild_level,
                unlocked=guild.level >= cfg.min_guild_level,
            )
        for op in pending:
            if op.kind == OP_KIND_DONATE and op.guild_id == guild.guild_id:
                resp.pending_donations.add().CopyFrom(self._donation_view(op))
        cutoff = max(0, now_ms - RECENT_RESULT_WINDOW_MS)
        recent_added = 0
        for op in recent:
            if recent_added >= RECENT_RESULT_LIMIT:
                break
            if (
                op.kind == OP_KIND_DONATE
                and op.guild_id == guild.guild_id
                and is_terminal_op_status(op.status)
                and op.updated_ms >= cutoff
            ):
                resp.recent_results.add().CopyFrom(self._donation_view(op))
                recent_added += 1
        return resp

    async def _at_most_once(
        self,
        request: Message,
        context,
        *,
        replay: Callable[[], Awaitable[Message | None]],
        execute: Callable[[], Awaitable[Message]],
        wrote: Callable[[Message], bool],
    ) -> Message:
        """同一个 `client_request_id` 至多写成一笔指令，重发的回首次那笔此刻的结果；键为 0 不去重。

        三道：执行之前查一次；并发的重发由预留事务在锁内认出来；这次没写成指令就再查一次——首次恰在第一道之后提交时，
        重发会先撞上次数、余额这些预判，照着回「没成」，客户端就作废这个键，玩家以为没扣。
        """
        if not request.client_request_id:
            return await execute()
        try:
            replayed = await replay()
        except Exception as exc:
            logger.warning("guild client request lookup failed, relying on the transaction check err=%r", exc)
            replayed = None
        if replayed is not None:
            return replayed
        response = None
        try:
            response = await execute()
            if wrote(response):
                return response
        except GuildClientRequestReplayedError:
            pass  # 锁内认出首次已提交，下面取它的结果
        try:
            replayed = await replay()
        except Exception:
            logger.exception("guild client request lookup failed after a rejection")
            response = None  # 不知道首次成没成，不能回「没成」
        if replayed is not None:
            return replayed
        if response is None:
            await context.abort(CODE.UNAVAILABLE, "client request outcome unknown, retry with the same key")
        return response

    async def _replay_donation(self, player_id: int, request: Message) -> Message | None:
        key = int(request.client_request_id)
        if key == 0:
            return None
        found, _, op = await self.store.get_client_request(player_id, key)
        if not found:
            return None
        expected_gid = int(request.expected_guild_id)
        if (
            op is None
            or op.kind != OP_KIND_DONATE
            or op.ref_id != int(request.donate_id)
            or op.ref_count != 1
            or (expected_gid != 0 and op.guild_id != expected_gid)
        ):
            return self.protocol.message(
                "guildpb.DonateToGuildResponse",
                error_message=self._tip(ERR_INVALID_PARAMETER, "client_request_id reused with different parameters"),
            )
        view = self._donation_view(op)
        err_tip = None
        if int(view.status) == ORDER_STATUS_REJECTED:
            err_tip = (
                self._tip(ERR_GUILD_CURRENCY_INSUFFICIENT, "currency insufficient")
                if int(view.reason_tip_id) == ERR_ASSET_CURRENCY_INSUFFICIENT
                else self._tip(ERR_GUILD_ASSET_REJECTED, "asset op rejected")
            )
        guild_msg = await self._current_guild_info(player_id)
        return self.protocol.message(
            "guildpb.DonateToGuildResponse",
            error_message=err_tip,
            donation=view,
            guild=guild_msg if guild_msg is not None and int(guild_msg.guild_id) == op.guild_id else None,
        )

    async def donate_to_guild(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._at_most_once(
            request,
            context,
            replay=lambda: self._replay_donation(actor.player_id, request),
            execute=lambda: self._donate(actor, request),
            wrote=lambda response: response.HasField("donation"),
        )

    async def _donate(self, actor: RoleOriginal, request: Message) -> Message:
        now_ms = self._clock_ms()
        try:
            guild = await self.store.get_player_guild(actor.player_id)
            if guild is None:
                return self.protocol.message(
                    "guildpb.DonateToGuildResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            expected_gid = int(request.expected_guild_id)
            if expected_gid != 0 and expected_gid != guild.guild_id:
                return self.protocol.message(
                    "guildpb.DonateToGuildResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "guild changed"),
                )
            if not self._asset_op_enabled:
                return self.protocol.message(
                    "guildpb.DonateToGuildResponse",
                    error_message=self._tip(ERR_GUILD_ASSET_PENDING, "guild asset channel disabled"),
                )
            donate_cfg = self.store.catalog.donates.get(int(request.donate_id))
            if donate_cfg is None:
                return self.protocol.message(
                    "guildpb.DonateToGuildResponse",
                    error_message=self._tip(ERR_GUILD_ASSET_REJECTED, "donate option not found"),
                )
            if guild.level < donate_cfg.min_guild_level:
                return self.protocol.message(
                    "guildpb.DonateToGuildResponse",
                    error_message=self._tip(ERR_GUILD_SHOP_LEVEL_TOO_LOW, "guild level too low"),
                )
            bundle = self.protocol.message("AssetBundle")
            bundle.currencies.add(currency_type=donate_cfg.currency_type, amount=donate_cfg.cost_amount)
            payload = bundle.SerializeToString(deterministic=True)
            deadline_ms = now_ms + self.store.catalog.rule.asset_op_deadline_seconds * 1000
            op = await self._with_budget(
                self.store.reserve_donation(
                    actor,
                    guild_id=guild.guild_id,
                    donate_id=donate_cfg.donate_id,
                    min_guild_level=donate_cfg.min_guild_level,
                    contribution_gain=donate_cfg.contribution_gain,
                    funds_gain=donate_cfg.funds_gain,
                    daily_limit=donate_cfg.daily_limit,
                    period_key_val=week_key(now_ms),
                    deadline_ms=deadline_ms,
                    lease_until_ms=now_ms + self._asset_op_lease_ms,
                    payload=payload,
                    client_request_id=int(request.client_request_id),
                    now_ms=now_ms,
                )
            )
        except GuildClientRequestReplayedError:
            raise
        except Exception as exc:
            return self.protocol.message(
                "guildpb.DonateToGuildResponse", error_message=tip_for_error(self.protocol, exc)
            )

        self._digest.bump((actor.player_id,), SYNC_DOMAIN_GUILD_ECONOMY)
        await self._deliver_now(op)
        op = await self._settled_op(op)
        view = self._donation_view(op)
        err_tip = None
        if int(view.status) == ORDER_STATUS_REJECTED:
            err_tip = (
                self._tip(ERR_GUILD_CURRENCY_INSUFFICIENT, "currency insufficient")
                if int(view.reason_tip_id) == ERR_ASSET_CURRENCY_INSUFFICIENT
                else self._tip(ERR_GUILD_ASSET_REJECTED, "asset op rejected")
            )
        return self.protocol.message(
            "guildpb.DonateToGuildResponse",
            error_message=err_tip,
            donation=view,
            guild=await self._current_guild_info(actor.player_id),
        )

    async def get_guild_shop(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        now_ms = self._clock_ms()
        try:
            guild = await self.store.get_player_guild(actor.player_id)
            if guild is None:
                return self.protocol.message(
                    "guildpb.GetGuildShopResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            contrib = await self.store.get_member_contribution(guild.guild_id, actor.player_id)
            if contrib is None:
                return self.protocol.message(
                    "guildpb.GetGuildShopResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not a member of the guild"),
                )
            _, balance_c = contrib
            d_key = day_key(now_ms)
            w_key = week_key(now_ms)
            usage = await self.store.get_counter_usage(
                actor.player_id, COUNTER_KIND_SHOP, (d_key, w_key, LIFETIME_PERIOD_KEY)
            )
            pending = await self.store.list_pending_ops(actor.player_id, ASSET_STREAM_GUILD_CREDIT, ASSET_OP_MAX_PENDING)
            recent = await self.store.list_recent_ops(actor.player_id, ASSET_STREAM_GUILD_CREDIT, RECENT_SCAN_LIMIT)
        except Exception as exc:
            return self.protocol.message(
                "guildpb.GetGuildShopResponse", error_message=tip_for_error(self.protocol, exc)
            )

        resp = self.protocol.message(
            "guildpb.GetGuildShopResponse",
            contribution_balance=balance_c,
            next_daily_reset_ms=next_daily_reset_ms(now_ms),
            next_weekly_reset_ms=next_weekly_reset_ms(now_ms),
        )
        for cfg in self.store.catalog.sorted_shops():
            pk, ok = period_key(cfg.limit_period, now_ms)
            used = usage.get((cfg.goods_id, pk), 0) if ok and pk > 0 else 0
            max_stack = self.store.catalog.item_max_stacks.get(cfg.item_id, 0)
            resp.goods.add(
                goods_id=cfg.goods_id,
                category=cfg.category,
                item_id=cfg.item_id,
                item_count=cfg.item_count,
                cost_contribution=cfg.cost_contribution,
                required_guild_level=cfg.required_guild_level,
                unlocked=guild.level >= cfg.required_guild_level,
                limit_period=cfg.limit_period,
                limit_count=cfg.limit_count,
                used_count=used,
                max_buy_count=max_shop_buy_count(cfg, max_stack),
            )
        for op in pending:
            if op.kind == OP_KIND_SHOP:
                resp.pending_orders.add().CopyFrom(self._shop_order_view(op))
        cutoff = max(0, now_ms - RECENT_RESULT_WINDOW_MS)
        recent_added = 0
        for op in recent:
            if recent_added >= RECENT_RESULT_LIMIT:
                break
            if op.kind == OP_KIND_SHOP and is_terminal_op_status(op.status) and op.updated_ms >= cutoff:
                resp.recent_orders.add().CopyFrom(self._shop_order_view(op))
                recent_added += 1
        return resp

    async def _replay_shop_order(self, player_id: int, request: Message, count: int) -> Message | None:
        key = int(request.client_request_id)
        if key == 0:
            return None
        found, _, op = await self.store.get_client_request(player_id, key)
        if not found:
            return None
        expected_gid = int(request.expected_guild_id)
        if (
            op is None
            or op.kind != OP_KIND_SHOP
            or op.ref_id != int(request.goods_id)
            or op.ref_count != count
            or (expected_gid != 0 and op.guild_id != expected_gid)
        ):
            return self.protocol.message(
                "guildpb.BuyGuildShopGoodsResponse",
                error_message=self._tip(ERR_INVALID_PARAMETER, "client_request_id reused with different parameters"),
            )
        view = self._shop_order_view(op)
        contrib = await self.store.get_member_contribution(op.guild_id, player_id)
        balance = contrib[1] if contrib is not None else 0
        err_tip = (
            self._tip(ERR_GUILD_ASSET_REJECTED, "asset op rejected")
            if int(view.status) == ORDER_STATUS_REJECTED
            else None
        )
        return self.protocol.message(
            "guildpb.BuyGuildShopGoodsResponse",
            error_message=err_tip,
            order=view,
            contribution_balance=balance,
        )

    async def buy_guild_shop_goods(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        count = int(request.count) or 1
        return await self._at_most_once(
            request,
            context,
            replay=lambda: self._replay_shop_order(actor.player_id, request, count),
            execute=lambda: self._buy_shop_goods(actor, request, count),
            wrote=lambda response: response.HasField("order"),
        )

    async def _buy_shop_goods(self, actor: RoleOriginal, request: Message, count: int) -> Message:
        now_ms = self._clock_ms()
        try:
            guild = await self.store.get_player_guild(actor.player_id)
            if guild is None:
                return self.protocol.message(
                    "guildpb.BuyGuildShopGoodsResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            expected_gid = int(request.expected_guild_id)
            if expected_gid != 0 and expected_gid != guild.guild_id:
                return self.protocol.message(
                    "guildpb.BuyGuildShopGoodsResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "guild changed"),
                )
            if not self._asset_op_enabled:
                return self.protocol.message(
                    "guildpb.BuyGuildShopGoodsResponse",
                    error_message=self._tip(ERR_GUILD_ASSET_PENDING, "guild asset channel disabled"),
                )
            goods = self.store.catalog.shops.get(int(request.goods_id))
            if goods is None:
                return self.protocol.message(
                    "guildpb.BuyGuildShopGoodsResponse",
                    error_message=self._tip(ERR_GUILD_SHOP_GOODS_NOT_FOUND, "shop goods not found"),
                )
            max_stack = self.store.catalog.item_max_stacks.get(goods.item_id, 0)
            if count > max_shop_buy_count(goods, max_stack):
                return self.protocol.message(
                    "guildpb.BuyGuildShopGoodsResponse",
                    error_message=self._tip(ERR_GUILD_SHOP_LIMIT, "count exceeds max buy count"),
                )
            if guild.level < goods.required_guild_level:
                return self.protocol.message(
                    "guildpb.BuyGuildShopGoodsResponse",
                    error_message=self._tip(ERR_GUILD_SHOP_LEVEL_TOO_LOW, "guild level too low"),
                )
            pk, ok = period_key(goods.limit_period, now_ms)
            if not ok:
                return self.protocol.message(
                    "guildpb.BuyGuildShopGoodsResponse",
                    error_message=self._tip(ERR_INVALID_PARAMETER, "invalid shop limit period"),
                )
            bundle = self.protocol.message("AssetBundle")
            bundle.items.add(config_id=goods.item_id, count=goods.item_count * count)
            payload = bundle.SerializeToString(deterministic=True)
            cost = goods.cost_contribution * count
            op, balance_after = await self._with_budget(
                self.store.reserve_shop_order(
                    actor,
                    guild_id=guild.guild_id,
                    goods_id=goods.goods_id,
                    count=count,
                    required_guild_level=goods.required_guild_level,
                    cost=cost,
                    limit_count=goods.limit_count if pk > 0 else 0,
                    period_key_val=pk,
                    lease_until_ms=now_ms + self._asset_op_lease_ms,
                    payload=payload,
                    client_request_id=int(request.client_request_id),
                    now_ms=now_ms,
                )
            )
        except GuildClientRequestReplayedError:
            raise
        except Exception as exc:
            return self.protocol.message(
                "guildpb.BuyGuildShopGoodsResponse", error_message=tip_for_error(self.protocol, exc)
            )

        self._digest.bump((actor.player_id,), SYNC_DOMAIN_GUILD_ECONOMY, SYNC_DOMAIN_GUILD)  # 帮贡已在预留里扣掉
        await self._deliver_now(op)
        op = await self._settled_op(op)
        if self._asset_loop is not None:
            contrib_after = await self.store.get_member_contribution(guild.guild_id, actor.player_id)
            if contrib_after is not None:
                balance_after = contrib_after[1]

        view = self._shop_order_view(op)
        err_tip = (
            self._tip(ERR_GUILD_ASSET_REJECTED, "asset op rejected")
            if int(view.status) == ORDER_STATUS_REJECTED
            else None
        )
        return self.protocol.message(
            "guildpb.BuyGuildShopGoodsResponse",
            error_message=err_tip,
            order=view,
            contribution_balance=balance_after,
        )

    # -- 帮会活动与同道历练 RPC（5 个） ---------------------------------------------------------

    def _build_activity_view(
        self,
        row: ActivityRuleRow,
        *,
        guild: GuildData,
        join_time_ms: int,
        used_count: int,
        progress: ActivityProgress,
        reunion_online: int,
        reward_status: ActivityRewardStatus,
        owed_count: int = 0,
        trial_lobby: Message | None = None,
        now_ms: int,
    ) -> Message:
        rule = self.store.catalog.rule
        state = activity_state_of(row, now_ms)
        threshold = row.guild_threshold
        prog_val = 0
        reached = False
        funds_granted = False
        if row.activity_type == ACTIVITY_TYPE_LANTERN:
            prog_val = progress.count
            reached, funds_granted = progress.latched, progress.funds_granted
        elif row.activity_type == ACTIVITY_TYPE_REUNION:
            threshold = reunion_threshold(row, rule.reunion_min_online_members)
            reached, funds_granted = progress.latched, progress.funds_granted
            prog_val = 0 if reached else reunion_online
        elif row.activity_type == ACTIVITY_TYPE_TRIAL:
            prog_val = progress.count

        blocked_tip_id, _ = activity_blocked(
            state=state,
            guild_level=guild.level,
            min_level=row.min_guild_level,
            joined=joined_long_enough(join_time_ms, now_ms, rule.activity_join_min_hours),
            join_min_hours=rule.activity_join_min_hours,
            used=used_count,
            daily_limit=row.daily_limit,
            activity_type=row.activity_type,
            threshold_reached=reached,
            progress=prog_val,
            threshold=threshold,
        )
        if row.activity_type == ACTIVITY_TYPE_TRIAL and not self._trials_enabled:
            state = ACTIVITY_STATE_DISABLED
            blocked_tip_id = ERR_GUILD_ACTIVITY_NOT_OPEN

        view = self.protocol.message(
            "guildpb.GuildActivityView",
            activity_id=row.activity_id,
            type=row.activity_type,
            state=state,
            start_at_ms=row.start_at_ms,
            end_at_ms=row.end_at_ms,
            min_guild_level=row.min_guild_level,
            period_key=day_key(now_ms),
            next_reset_ms=next_daily_reset_ms(now_ms),
            server_time_ms=now_ms,
            personal_contribution=row.personal_contribution,
            guild_funds=row.guild_funds,
            guild_threshold=threshold,
            daily_limit=row.daily_limit,
            my_used_count=used_count,
            progress=prog_val,
            threshold_reached=reached,
            funds_granted=funds_granted,
            blocked_tip_id=blocked_tip_id,
            dungeon_id=row.dungeon_id,
            team_size_min=row.team_size_min,
            team_size_max=row.team_size_max,
            my_pending_reward_count=reward_status.pending_count + owed_count,
            my_pending_reason_tip_id=reward_status.pending_reason_tip_id,
            my_last_reward_reject_tip_id=reward_status.last_reject_tip_id,
            join_min_hours=rule.activity_join_min_hours,
            guild_period_key=guild_period_key(row, now_ms),
        )
        if trial_lobby is not None:
            view.trial_lobby.CopyFrom(trial_lobby)
            if int(trial_lobby.battle_id) != 0:
                view.my_trial_battle_id = int(trial_lobby.battle_id)
        for item_id, count in self.store.catalog.reward_items(row.reward_id):
            view.reward_items.add(item_id=item_id, count=count)
        return view

    async def _count_reunion_online(self, guild: GuildData, now_ms: int, *, strict: bool) -> int:
        min_hours = self.store.catalog.rule.activity_join_min_hours
        eligible = [m.player_id for m in guild.members if joined_long_enough(m.join_time_ms, now_ms, min_hours)]
        if not eligible:
            return 0
        online_map = await self._online.batch_online(eligible, strict=strict)
        return sum(1 for pid in eligible if online_map.get(pid, False))

    async def get_guild_activities(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        zone_id, tip = await self._resolve_home_zone(actor.player_id)
        if tip is not None:
            return self.protocol.message("guildpb.GetGuildActivitiesResponse", error_message=tip)
        now_ms = self._clock_ms()
        try:
            guild = await self.store.get_player_guild(actor.player_id)
            if guild is None or not self.store.merged_zones.same_zone(guild.zone_id, zone_id):
                return self.protocol.message(
                    "guildpb.GetGuildActivitiesResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            me = guild.member(actor.player_id)
            if me is None:
                return self.protocol.message(
                    "guildpb.GetGuildActivitiesResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            rows = select_visible_activities(self.store.catalog.activities, now_ms)
            d_key = day_key(now_ms)
            usage = await self.store.get_counter_usage(actor.player_id, COUNTER_KIND_ACTIVITY, (d_key,))
            p_keys = [(r.activity_id, guild_period_key(r, now_ms)) for r in rows]
            progress_map = await self.store.get_activity_progress(guild.guild_id, p_keys)
            reward_map = await self.store.get_activity_reward_statuses(actor.player_id, now_ms)
            owed_map = await self.store.count_trial_rewards_owed_by_player(actor.player_id)
            reunion_online = 0
            for r in rows:
                if r.activity_type == ACTIVITY_TYPE_REUNION and activity_state_of(r, now_ms) == ACTIVITY_STATE_OPEN:
                    if not progress_map.get((r.activity_id, guild_period_key(r, now_ms)), ActivityProgress()).latched:
                        try:
                            reunion_online = await self._count_reunion_online(guild, now_ms, strict=False)
                        except Exception:
                            reunion_online = 0
                    break
        except Exception as exc:
            return self.protocol.message(
                "guildpb.GetGuildActivitiesResponse", error_message=tip_for_error(self.protocol, exc)
            )

        resp = self.protocol.message("guildpb.GetGuildActivitiesResponse")
        for r in rows:
            g_pk = guild_period_key(r, now_ms)
            lobby_view = None
            if r.activity_type == ACTIVITY_TYPE_TRIAL and self._trials_enabled and self._trials is not None:
                lobby_view = await self._trials.get_lobby_view_for_player(
                    actor.player_id, guild.guild_id, r.activity_id, now_ms
                )
            view = self._build_activity_view(
                r,
                guild=guild,
                join_time_ms=me.join_time_ms,
                used_count=usage.get((r.activity_id, d_key), 0),
                progress=progress_map.get((r.activity_id, g_pk), ActivityProgress()),
                reunion_online=reunion_online,
                reward_status=reward_map.get(r.activity_id, ActivityRewardStatus()),
                owed_count=owed_map.get(r.activity_id, 0),
                trial_lobby=lobby_view,
                now_ms=now_ms,
            )
            resp.activities.add().CopyFrom(view)
        return resp

    async def _participate(
        self, actor: RoleOriginal, activity_type: int, activity_id: int, resp_type: str
    ) -> Message:
        now_ms = self._clock_ms()
        try:
            guild = await self.store.get_player_guild(actor.player_id)
            if guild is None or (me := guild.member(actor.player_id)) is None:
                return self.protocol.message(
                    resp_type, error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild")
                )
            row = pick_activity_for_write(self.store.catalog.activities, activity_type, activity_id, now_ms)
            if row is None:
                return self.protocol.message(
                    resp_type, error_message=self._tip(ERR_GUILD_ACTIVITY_NOT_OPEN, "guild activity not open")
                )
            rule = self.store.catalog.rule
            d_key = day_key(now_ms)
            g_pk = guild_period_key(row, now_ms)
            usage = await self.store.get_counter_usage(actor.player_id, COUNTER_KIND_ACTIVITY, (d_key,))
            used = usage.get((row.activity_id, d_key), 0)
            blocked_tip_id, params = activity_blocked(
                state=ACTIVITY_STATE_OPEN,
                guild_level=guild.level,
                min_level=row.min_guild_level,
                joined=joined_long_enough(me.join_time_ms, now_ms, rule.activity_join_min_hours),
                join_min_hours=rule.activity_join_min_hours,
                used=used,
                daily_limit=row.daily_limit,
                activity_type=row.activity_type,
                threshold_reached=True,
                progress=0,
                threshold=0,
            )
            if blocked_tip_id != 0:
                return self.protocol.message(
                    resp_type, error_message=self._tip(blocked_tip_id, "guild activity blocked", params=params)
                )

            observed = False
            online = 0
            threshold = 0
            if activity_type == ACTIVITY_TYPE_REUNION:
                threshold = reunion_threshold(row, rule.reunion_min_online_members)
                prog_map = await self.store.get_activity_progress(guild.guild_id, ((row.activity_id, g_pk),))
                latched = prog_map.get((row.activity_id, g_pk), ActivityProgress()).latched
                if not latched:
                    online = await self._count_reunion_online(guild, now_ms, strict=True)
                    observed = reunion_observed(online, threshold)
                    if not observed:
                        b_tip, b_params = activity_blocked(
                            state=ACTIVITY_STATE_OPEN,
                            guild_level=guild.level,
                            min_level=row.min_guild_level,
                            joined=True,
                            join_min_hours=rule.activity_join_min_hours,
                            used=used,
                            daily_limit=row.daily_limit,
                            activity_type=ACTIVITY_TYPE_REUNION,
                            threshold_reached=False,
                            progress=online,
                            threshold=threshold,
                        )
                        return self.protocol.message(resp_type, error_message=self._tip(b_tip, params=b_params))

            reward_items = self.store.catalog.reward_items(row.reward_id)
            reward_payload = b""
            if reward_items:
                if not self._asset_op_enabled:
                    return self.protocol.message(
                        resp_type, error_message=self._tip(ERR_GUILD_ASSET_PENDING, "guild asset channel disabled")
                    )
                bundle = self.protocol.message("AssetBundle")
                for item_id, count in reward_items:
                    bundle.items.add(config_id=item_id, count=count)
                reward_payload = bundle.SerializeToString(deterministic=True)

            res = await self._with_budget(
                self.store.participate_activity(
                    actor,
                    guild_id=guild.guild_id,
                    row=row,
                    observed_reunion=observed,
                    online_for_error=online,
                    threshold_for_error=threshold,
                    reward_payload=reward_payload,
                    lease_until_ms=now_ms + self._asset_op_lease_ms,
                    now_ms=now_ms,
                )
            )
        except Exception as exc:
            return self.protocol.message(resp_type, error_message=tip_for_error(self.protocol, exc))

        self._digest.bump((actor.player_id,), SYNC_DOMAIN_GUILD_ACTIVITY, SYNC_DOMAIN_GUILD)
        others = [player_id for player_id in _member_ids(guild) if player_id != actor.player_id]
        if res.reached_now:
            self._digest.bump(others, SYNC_DOMAIN_GUILD_ACTIVITY)
        if res.funds_granted:
            self._digest.bump(others, SYNC_DOMAIN_GUILD)
        if res.op is not None:
            await self._deliver_now(res.op)

        if res.reached_now:
            await self._notify_best_effort(CHANGE_ACTIVITY_CHANGED, guild.guild_id, actor.player_id, 0, others)
        usage_after = await self.store.get_counter_usage(actor.player_id, COUNTER_KIND_ACTIVITY, (res.day_key_val,))
        reward_after = await self.store.get_activity_reward_statuses(actor.player_id, now_ms)
        owed_after = await self.store.count_trial_rewards_owed_by_player(actor.player_id)
        view = self._build_activity_view(
            row,
            guild=guild,
            join_time_ms=me.join_time_ms,
            used_count=usage_after.get((row.activity_id, res.day_key_val), used + 1),
            progress=res.progress,
            reunion_online=online,
            reward_status=reward_after.get(row.activity_id, ActivityRewardStatus()),
            owed_count=owed_after.get(row.activity_id, 0),
            now_ms=now_ms,
        )
        return self.protocol.message(resp_type, activity=view)

    async def light_guild_lantern(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._participate(
            actor, ACTIVITY_TYPE_LANTERN, int(request.activity_id), "guildpb.LightGuildLanternResponse"
        )

    async def claim_guild_reunion(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._participate(
            actor, ACTIVITY_TYPE_REUNION, int(request.activity_id), "guildpb.ClaimGuildReunionResponse"
        )

    async def _build_trial_activity_view(
        self, actor: RoleOriginal, guild: GuildData, activity_id: int, now_ms: int
    ) -> Message | None:
        row = pick_activity_for_write(self.store.catalog.activities, ACTIVITY_TYPE_TRIAL, activity_id, now_ms)
        if row is None:
            row = next(
                (
                    r
                    for r in self.store.catalog.activities
                    if r.activity_id == activity_id and r.activity_type == ACTIVITY_TYPE_TRIAL
                ),
                None,
            )
        if row is None:
            return None
        me = guild.member(actor.player_id)
        if me is None:
            return None
        d_key = day_key(now_ms)
        g_pk = guild_period_key(row, now_ms)
        usage = await self.store.get_counter_usage(actor.player_id, COUNTER_KIND_ACTIVITY, (d_key,))
        progress_map = await self.store.get_activity_progress(guild.guild_id, ((row.activity_id, g_pk),))
        reward_map = await self.store.get_activity_reward_statuses(actor.player_id, now_ms)
        owed_map = await self.store.count_trial_rewards_owed_by_player(actor.player_id)
        lobby_view = (
            await self._trials.get_lobby_view_for_player(actor.player_id, guild.guild_id, row.activity_id, now_ms)
            if self._trials is not None
            else None
        )
        return self._build_activity_view(
            row,
            guild=guild,
            join_time_ms=me.join_time_ms,
            used_count=usage.get((row.activity_id, d_key), 0),
            progress=progress_map.get((row.activity_id, g_pk), ActivityProgress()),
            reunion_online=0,
            reward_status=reward_map.get(row.activity_id, ActivityRewardStatus()),
            owed_count=owed_map.get(row.activity_id, 0),
            trial_lobby=lobby_view,
            now_ms=now_ms,
        )

    async def start_guild_trial(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        if not self._trials_enabled or self._trials is None:
            return self.protocol.message(
                "guildpb.StartGuildTrialResponse",
                error_message=self._tip(ERR_GUILD_ACTIVITY_NOT_OPEN, "guild trial not open"),
            )
        now_ms = self._clock_ms()
        try:
            guild = await self.store.get_player_guild(actor.player_id)
            if guild is None or guild.member(actor.player_id) is None:
                return self.protocol.message(
                    "guildpb.StartGuildTrialResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            tip_id, tip_params = await self._trials.start_trial(
                actor,
                guild,
                int(request.activity_id),
                [int(p) for p in request.member_player_ids],
            )
            if tip_id != 0:
                return self.protocol.message(
                    "guildpb.StartGuildTrialResponse",
                    error_message=self._tip(tip_id, "guild trial failed", params=tip_params),
                )
            view = await self._build_trial_activity_view(actor, guild, int(request.activity_id), now_ms)
            return self.protocol.message("guildpb.StartGuildTrialResponse", activity=view)
        except Exception as exc:
            return self.protocol.message(
                "guildpb.StartGuildTrialResponse", error_message=tip_for_error(self.protocol, exc)
            )

    async def respond_guild_trial_invite(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        if not self._trials_enabled or self._trials is None:
            return self.protocol.message(
                "guildpb.RespondGuildTrialInviteResponse",
                error_message=self._tip(ERR_GUILD_ACTIVITY_NOT_OPEN, "guild trial not open"),
            )
        now_ms = self._clock_ms()
        lobby_id = int(request.lobby_id)
        try:
            guild = await self.store.get_player_guild(actor.player_id)
            if guild is None or guild.member(actor.player_id) is None:
                return self.protocol.message(
                    "guildpb.RespondGuildTrialInviteResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            pre = await self.store.get_trial_lobby(lobby_id)
            activity_id = pre.activity_id if pre is not None else 0
            tip_id, tip_params = await self._trials.respond_invite(
                actor, guild, lobby_id, bool(request.accept)
            )
            if tip_id != 0:
                return self.protocol.message(
                    "guildpb.RespondGuildTrialInviteResponse",
                    error_message=self._tip(tip_id, "guild trial respond failed", params=tip_params),
                )
            view = (
                await self._build_trial_activity_view(actor, guild, activity_id, now_ms)
                if activity_id != 0
                else None
            )
            return self.protocol.message("guildpb.RespondGuildTrialInviteResponse", activity=view)
        except Exception as exc:
            return self.protocol.message(
                "guildpb.RespondGuildTrialInviteResponse", error_message=tip_for_error(self.protocol, exc)
            )

    # -- 帮会全天帮战 V2 RPC（11 个，含 1 个下推桩） ---------------------------------------------

    async def get_guild_war_overview(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._with_budget(self.war.get_overview(actor))

    async def set_guild_war_stance(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._with_budget(self.war.set_stance(actor, request))

    async def register_guild_war_garrison(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._with_budget(self.war.register_garrison(actor, request))

    async def start_guild_war_battle(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._with_budget(self.war.start_battle(actor, request))

    async def claim_guild_war_milestone(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        response = await self._with_budget(self.war.claim_milestone(actor, request))
        if not response.error_message.id:
            self._digest.bump((actor.player_id,), SYNC_DOMAIN_GUILD)  # 领取会记帮贡
        return response

    async def claim_guild_war_dividend(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        response = await self._with_budget(self.war.claim_dividend(actor, request))
        if not response.error_message.id:
            self._digest.bump((actor.player_id,), SYNC_DOMAIN_GUILD)  # 分红按份记帮贡
        return response

    async def post_guild_war_bounty(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._with_budget(self.war.post_bounty(actor, request))

    async def track_guild_war_bounty(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._with_budget(self.war.track_bounty(actor, request))

    async def get_guild_war_battle_result(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._with_budget(self.war.get_battle_result(actor, request))

    async def notify_guild_war_alert(self, request: Message, context, path: str) -> Message:
        await self._reject_session_metadata(context, "NotifyGuildWarAlert")
        return self.protocol.message("Empty")

    async def inspect_field_war_targets(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._with_budget(self.war.inspect_field_targets(actor, request))

    async def issue_guild_war_feud(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._with_budget(self.war.issue_feud(actor, request))

    async def respond_guild_war_feud(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._with_budget(self.war.respond_feud(actor, request))

    async def get_guild_jianghu_grudge_wall(self, request: Message, context, path: str) -> Message:
        actor = await self._admit_client(context, path)
        return await self._with_budget(self.war.get_jianghu_grudge_wall(actor))

    async def record_jianghu_duel_result(self, event: Message) -> bool:
        """消费 match-results 中的天墉生死状终局事件，幂等记入双方帮派恩怨墙。"""
        return await self.war.record_jianghu_duel_result(event)

    async def handle_battle_result_event(self, event: Message):
        """消费战斗结果事件：按 match_mode / activity_context.kind 分派至生死状恩怨墙、全天帮战或同道历练结算。"""
        finished_at_ms = int(event.finished_at_ms)
        if finished_at_ms and finished_at_ms + RESULT_REPLAY_WINDOW_MS < self._clock_ms():
            # 太旧的结果不再入账：它的去重行可能已经按保留期清掉，分不清是不是重复的一份。
            logger.error(
                "guild battle result dropped, past replay window battle=%d finished_at_ms=%d",
                event.battle_id,
                finished_at_ms,
            )
            return None
        if int(getattr(event, "match_mode", 0)) == 12:
            return await self.war.record_jianghu_duel_result(event)
        if event.HasField("activity_context") and int(event.activity_context.kind) == 3:
            settled = await self.war.settle_battle_result(event)
            if settled is not None:
                self._digest.bump(settled.facts.player_ids, SYNC_DOMAIN_GUILD)  # 结算给参战的人记帮贡
            return settled
        if event.activity_context.kind != BATTLE_ACTIVITY_KIND_GUILD_TRIAL:
            return None
        if self._trials is None:
            # 抛出去由消费方重试、转死信：悄悄越过，这一局的奖励就永远不发了。
            raise TrialMatchUnavailableError("guild trial settlement is not wired")
        return await self._trials.handle_battle_result_event(event)

    # -- GuildInternal.ListAppliedAssetOpsSince -------------------------------------------------

    async def list_applied_asset_ops_since(self, request: Message, context, path: str) -> Message:
        await self._reject_session_metadata(context, "GuildInternal.ListAppliedAssetOpsSince")
        player_ids = [int(pid) for pid in request.player_ids]
        if not player_ids:
            await context.abort(CODE.INVALID_ARGUMENT, "player_ids is required")
        if len(player_ids) > MAX_APPLIED_OPS_PLAYER_IDS:
            await context.abort(CODE.INVALID_ARGUMENT, f"player_ids has {len(player_ids)} entries, limit {MAX_APPLIED_OPS_PLAYER_IDS}")
        seen: set[int] = set()
        for pid in player_ids:
            if pid == 0:
                await context.abort(CODE.INVALID_ARGUMENT, "player_ids must not contain 0")
            if pid in seen:
                await context.abort(CODE.INVALID_ARGUMENT, "player_ids must not contain duplicates")
            seen.add(pid)
        since_ms = int(request.since_ms)
        if since_ms == 0:
            await context.abort(CODE.INVALID_ARGUMENT, "since_ms is required")
        raw_limit = int(request.limit)
        if raw_limit == 0:
            limit = MAX_APPLIED_OPS_PAGE_LIMIT
        elif raw_limit > MAX_APPLIED_OPS_PAGE_LIMIT:
            await context.abort(CODE.INVALID_ARGUMENT, f"limit {raw_limit} exceeds {MAX_APPLIED_OPS_PAGE_LIMIT}")
        else:
            limit = raw_limit

        if self._terminal_retention_days <= 0:
            await context.abort(CODE.UNAVAILABLE, "guild asset op retention not configured")
        try:
            watermark = await self.rank_store.terminal_cleanup_watermark_ms()
        except Exception as exc:
            logger.error("ListAppliedAssetOpsSince watermark unavailable err=%s", exc)
            await context.abort(CODE.UNAVAILABLE, "guild asset op cleanup watermark is not available")
        cutoff = provable_cutoff_ms(self._clock_ms(), self._terminal_retention_days, watermark)
        if since_ms < cutoff:
            await context.abort(CODE.FAILED_PRECONDITION, f"{RETENTION_REJECTED_PREFIX}{cutoff}")

        try:
            ops, next_after = await self._with_budget(
                self.store.list_applied_asset_ops_since(
                    zone_id=int(request.zone_id),
                    player_ids=player_ids,
                    since_ms=since_ms,
                    after_op_id=int(request.after_op_id),
                    limit=limit,
                )
            )
        except asyncio.TimeoutError:
            await context.abort(CODE.DEADLINE_EXCEEDED, "list applied asset ops timed out")
        except Exception as exc:
            logger.error("ListAppliedAssetOpsSince query failed players=%d err=%s", len(player_ids), exc)
            await context.abort(CODE.INTERNAL, "list applied asset ops failed")

        resp = self.protocol.message("guildpb.ListAppliedAssetOpsSinceResponse", next_after_op_id=next_after)
        for op in ops:
            resp.ops.add(
                op_id=op.op_id,
                player_id=op.player_id,
                guild_id=op.guild_id,
                stream=op.stream,
                kind=op.kind,
                status=op.status,
                funds_delta=op.funds_delta,
                contribution_delta=op.contribution_delta,
                updated_ms=op.updated_ms,
            )
        return resp

    # -- RoleFenceParticipant（3 个） -----------------------------------------------------------

    async def prepare_role_freeze(self, request: Message, context, path: str) -> Message:
        await self._admit_coordinator(context, request, path)
        try:
            outcome = await self._with_budget(
                self.store.prepare_role_freeze(request.state, dry_run=bool(request.dry_run))
            )
        except InvalidRoleFenceStateError as exc:
            await context.abort(CODE.INVALID_ARGUMENT, str(exc))
        except Exception as exc:
            logger.error("guild PrepareRoleFreeze failed player=%d err=%s", request.state.player_id, exc)
            return self.protocol.message("rolefence.PrepareRoleFreezeResponse", retry=True)
        return self.protocol.message(
            "rolefence.PrepareRoleFreezeResponse",
            clean=outcome.clean,
            blocker=outcome.blocker,
            stale=outcome.stale,
            retry=outcome.retry,
        )

    async def apply_role_fence(self, request: Message, context, path: str) -> Message:
        await self._admit_coordinator(context, request, path)
        try:
            await self._with_budget(self.store.apply_role_fence(request.state))
        except InvalidRoleFenceStateError as exc:
            await context.abort(CODE.INVALID_ARGUMENT, str(exc))
        except Exception as exc:
            logger.error("guild ApplyRoleFence failed player=%d err=%s", request.state.player_id, exc)
            return self.protocol.message("rolefence.ApplyRoleFenceResponse", retry=True)
        return self.protocol.message("rolefence.ApplyRoleFenceResponse", retry=False)

    async def purge_removed_role(self, request: Message, context, path: str) -> Message:
        await self._admit_coordinator(context, request, path)

        async def _purge_all() -> bool:
            while True:
                res = await self.store.purge_removed_role(request.state)
                if res is None:
                    return False
                # 离帮那一批的提交后动作只有这一次机会，预算用完或协调者断开也要做完。
                await asyncio.shield(self._after_role_purge(res))
                if not res.more:
                    return True

        try:
            # 预算内清不完就回 retry，协调者下一轮接着清；已提交的批次不会重来。
            done = await self._with_budget(_purge_all())
        except InvalidRoleFenceStateError as exc:
            await context.abort(CODE.INVALID_ARGUMENT, str(exc))
        except Exception as exc:
            logger.error("guild PurgeRemovedRole failed player=%d err=%r", request.state.player_id, exc)
            done = False
        return self.protocol.message("rolefence.PurgeRemovedRoleResponse", retry=not done)

    async def _after_role_purge(self, res: RolePurgeResult) -> None:
        if res.guild_id == 0:
            return
        self._digest.bump(res.members, SYNC_DOMAIN_GUILD)
        if res.disbanded:
            await self._bury_rank(res.guild_id, res.zone_id)
        elif res.successor != 0:
            await self._notify_best_effort(
                CHANGE_LEADER_TRANSFERRED, res.guild_id, res.player_id, res.successor, res.members
            )
        else:
            await self._notify_best_effort(CHANGE_MEMBER_LEFT, res.guild_id, res.player_id, res.player_id, res.members)

    # -- 帮会定制徽记（598 UnlockGuildEmblem / 599 EquipGuildEmblem） --------------------------------

    async def _replay_emblem_unlock(self, player_id: int, request: Message) -> Message | None:
        key = int(request.client_request_id)
        if key == 0:
            return None
        found, _, op = await self.store.get_client_request(player_id, key)
        if not found:
            return None
        if op is None or op.kind != OP_KIND_EMBLEM_UNLOCK or op.ref_id != int(request.emblem_id):
            return self.protocol.message(
                "guildpb.UnlockGuildEmblemResponse",
                error_message=self._tip(ERR_INVALID_PARAMETER, "client_request_id reused with different parameters"),
            )
        order_status, reason = order_status_view(op.status, op.last_reason, op.reason_tip_id)
        price = guild_emblem_price_diamond(op.ref_id) or 0
        err_tip = None
        if order_status == ORDER_STATUS_REJECTED:
            err_tip = (
                self._tip(ERR_GUILD_CURRENCY_INSUFFICIENT, "currency insufficient")
                if reason == ERR_ASSET_CURRENCY_INSUFFICIENT
                else self._tip(ERR_GUILD_ASSET_REJECTED, "asset op rejected")
            )
        guild_msg = await self._current_guild_info(player_id)
        return self.protocol.message(
            "guildpb.UnlockGuildEmblemResponse",
            error_message=err_tip,
            replayed=True,
            op_id=op.op_id,
            status=order_status,
            reason_tip_id=reason,
            emblem_id=op.ref_id,
            cost_diamond=price,
            guild=guild_msg if guild_msg is not None and int(guild_msg.guild_id) == op.guild_id else None,
        )

    async def unlock_guild_emblem(self, request: Message, context, path: str) -> Message:
        """598 帮主自愿以个人真实灵石买断本帮永久定制徽记（绝不扣帮会资金）。"""
        actor = await self._admit_client(context, path)
        if int(request.client_request_id) == 0:
            return self.protocol.message(
                "guildpb.UnlockGuildEmblemResponse",
                error_message=self._tip(ERR_INVALID_PARAMETER, "client_request_id required"),
            )
        return await self._at_most_once(
            request,
            context,
            replay=lambda: self._replay_emblem_unlock(actor.player_id, request),
            execute=lambda: self._buy_emblem(actor, request),
            wrote=lambda response: response.op_id != 0,
        )

    async def _buy_emblem(self, actor: RoleOriginal, request: Message) -> Message:
        now_ms = self._clock_ms()
        try:
            guild = await self.store.get_player_guild(actor.player_id)
            if guild is None:
                return self.protocol.message(
                    "guildpb.UnlockGuildEmblemResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            if not self._asset_op_enabled:
                return self.protocol.message(
                    "guildpb.UnlockGuildEmblemResponse",
                    error_message=self._tip(ERR_GUILD_ASSET_PENDING, "guild asset channel disabled"),
                )
            emblem_id = int(request.emblem_id)
            price = guild_emblem_price_diamond(emblem_id)
            if price is None:
                return self.protocol.message(
                    "guildpb.UnlockGuildEmblemResponse",
                    error_message=self._tip(ERR_GUILD_EMBLEM_INVALID, "invalid guild emblem"),
                )
            if int(request.expected_price_diamond) != price:
                return self.protocol.message(
                    "guildpb.UnlockGuildEmblemResponse",
                    error_message=self._tip(ERR_GUILD_EMBLEM_PRICE_CHANGED, "guild emblem price mismatch"),
                    emblem_id=emblem_id,
                    cost_diamond=price,
                )
            if guild.leader_id != actor.player_id:
                return self.protocol.message(
                    "guildpb.UnlockGuildEmblemResponse",
                    error_message=self._tip(ERR_GUILD_NOT_LEADER, "only leader can unlock guild emblem"),
                )
            # 「已解锁」留给预留事务判：它先认重放。在这里先判，并发重发的同一单会被告知「已解锁」而不是它自己的结局。
            bundle = self.protocol.message("AssetBundle")
            bundle.currencies.add(currency_type=1, amount=price)  # CURRENCY_TYPE_DIAMOND=1
            payload = bundle.SerializeToString(deterministic=True)
            deadline_ms = now_ms + self.store.catalog.rule.asset_op_deadline_seconds * 1000
            op = await self._with_budget(
                self.store.reserve_emblem_unlock(
                    actor,
                    guild_id=guild.guild_id,
                    emblem_id=emblem_id,
                    deadline_ms=deadline_ms,
                    lease_until_ms=now_ms + self._asset_op_lease_ms,
                    payload=payload,
                    client_request_id=int(request.client_request_id),
                    now_ms=now_ms,
                )
            )
        except GuildClientRequestReplayedError:
            raise
        except GuildEmblemAlreadyUnlockedError as exc:
            return self.protocol.message(
                "guildpb.UnlockGuildEmblemResponse",
                error_message=tip_for_error(self.protocol, exc),
                emblem_id=emblem_id,
                guild=await self._current_guild_info(actor.player_id),
            )
        except GuildEmblemUnlockPendingError as exc:
            return self.protocol.message(
                "guildpb.UnlockGuildEmblemResponse",
                error_message=tip_for_error(self.protocol, exc),
                emblem_id=emblem_id,
                cost_diamond=price,
            )
        except Exception as exc:
            return self.protocol.message(
                "guildpb.UnlockGuildEmblemResponse", error_message=tip_for_error(self.protocol, exc)
            )

        await self._deliver_now(op)
        op = await self._settled_op(op)
        order_status, reason = order_status_view(op.status, op.last_reason, op.reason_tip_id)
        err_tip = None
        if order_status == ORDER_STATUS_REJECTED:
            err_tip = (
                self._tip(ERR_GUILD_CURRENCY_INSUFFICIENT, "currency insufficient")
                if reason == ERR_ASSET_CURRENCY_INSUFFICIENT
                else self._tip(ERR_GUILD_ASSET_REJECTED, "asset op rejected")
            )
        fresh = await self._current_guild_info(actor.player_id)
        return self.protocol.message(
            "guildpb.UnlockGuildEmblemResponse",
            error_message=err_tip,
            op_id=op.op_id,
            status=order_status,
            reason_tip_id=reason,
            emblem_id=emblem_id,
            cost_diamond=price,
            guild=fresh,
        )

    async def equip_guild_emblem(self, request: Message, context, path: str) -> Message:
        """599 帮主免费切换默认帮徽（0）或本帮已解锁的定制帮徽（1..6）。"""
        actor = await self._admit_client(context, path)
        emblem_id = int(request.emblem_id)
        if emblem_id > MAX_GUILD_EMBLEM_ID:
            return self.protocol.message(
                "guildpb.EquipGuildEmblemResponse",
                error_message=self._tip(ERR_GUILD_EMBLEM_INVALID, "invalid guild emblem"),
            )
        try:
            guild_id = await self.store.get_player_guild_id(actor.player_id)
            if guild_id == 0:
                return self.protocol.message(
                    "guildpb.EquipGuildEmblemResponse",
                    error_message=self._tip(ERR_GUILD_NOT_IN_GUILD, "not in any guild"),
                )
            updated = await self._with_budget(self.store.equip_guild_emblem(actor, guild_id, emblem_id))
        except Exception as exc:
            return self.protocol.message(
                "guildpb.EquipGuildEmblemResponse", error_message=tip_for_error(self.protocol, exc)
            )
        others = [m.player_id for m in updated.members if m.player_id != actor.player_id]
        if others:
            await self._notify_best_effort(CHANGE_EMBLEM_CHANGED, guild_id, actor.player_id, 0, others)
        self._digest.bump(_member_ids(updated), SYNC_DOMAIN_GUILD)
        return self.protocol.message(
            "guildpb.EquipGuildEmblemResponse",
            guild=await self._guild_info_for(updated, actor.player_id),
        )
