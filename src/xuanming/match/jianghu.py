"""江湖恩怨与天墉生死状一期（548..554）业务逻辑（对照 Go ``jianghu_duel_logic.go``、``authority/jianghu_duel.go``、``jianghu_grudge.go``）。

- 1V1 直接进入 PENDING_TARGET，目标应战即成局；2V2–5V5 先发起方 30 秒全员确认，目标队长应战后目标队再 30 秒全员确认；
- 同目标 5 分钟冷却、UTC+8 05:00 游戏日未成局上限（成局回补）、一名队长手上同时只有一张待应答的战书；
- 名册变动自动作废（不扣费）、拉黑拦截、跨队全员互为好友绕过闭关免战；
- 个人恩怨录按 (player_id, owner_revision) 分桶，角色过户后新主人看不到旧恩怨；每人留 50 位宿敌、每位 20 条战报。

战书、冷却与恩怨录都在匹配库里（``rows.py``）。提示只发码；昵称查不到就留空，客户端按 player_id 显示占位。
要问好友、帮会、场景、聊天四个服务的事由 ``jianghu_remote.connect_jianghu`` 接上。
"""

from __future__ import annotations

import logging
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone

from google.protobuf.message import Message

from ..protocol import Protocol
from .errors import (
    ERR_JIANGHU_BLOCKED_BY_PEER,
    ERR_JIANGHU_DAILY_INVITE_LIMIT_REACHED,
    ERR_JIANGHU_DUEL_DISABLED,
    ERR_JIANGHU_DUEL_SILVER_FEE_PENDING,
    ERR_JIANGHU_GRUDGE_NOT_FOUND,
    ERR_JIANGHU_INSUFFICIENT_WRIT_OR_SILVER,
    ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED,
    ERR_JIANGHU_NOT_INVITE_PARTICIPANT,
    ERR_JIANGHU_SAME_TARGET_COOLDOWN,
    ERR_JIANGHU_SELF_REFUSES_STRANGERS,
    ERR_JIANGHU_SERVICE_BUSY,
    ERR_JIANGHU_TARGET_REFUSES_STRANGERS,
    ERR_JIANGHU_TEAM_CHANGED_ABORTED,
    ERR_JIANGHU_TEAM_SIZE_MISMATCH,
    ERR_MATCH_CHALLENGE_SELF,
    ERR_MATCH_CHALLENGE_TARGET_BUSY,
    ERR_MATCH_CHALLENGE_TARGET_OFFLINE,
    MatchBusinessError,
    OriginalRoleError,
    set_tip,
)
from .gather import PresenceProvider
from .model import MAX_TEAM_SIZE, CallerIdentity
from .ranked import _default_config_tables
from .rows import DuelCooldownRow, DuelInvitationRow, GrudgeAppliedRow, GrudgeLogRow, GrudgeRelationRow, MatchTx
from .store import MatchStore
from .tournament_rows import DuplicateRowError

logger = logging.getLogger(__name__)

# -- 协议常量（与 proto/match/match_service.proto、message_id.txt 严格一致）--------------------------

MSG_NOTIFY_JIANGHU_DUEL_INVITE = 553
MSG_NOTIFY_JIANGHU_DUEL_STATUS = 554

WRIT_TIER_SILVER = 1
WRIT_TIER_GOLD_ITEM = 2

INVITE_STATE_AWAITING_CHALLENGER_TEAM = 1
INVITE_STATE_PENDING_TARGET = 2
INVITE_STATE_AWAITING_TARGET_TEAM = 3
INVITE_STATE_MATCHED = 4
INVITE_STATE_DECLINED = 5
INVITE_STATE_ABORTED = 6

# Battle outcome（proto/battle/battle.proto EBattleOutcome）
_OUTCOME_SIDE_A_WIN = 1
_OUTCOME_SIDE_B_WIN = 2
_OUTCOME_DRAW = 3

# 系统世界频道模板 ID（proto/chat/chat.proto SystemWorldNoticeTemplate）
NOTICE_JIANGHU_DUEL_START_SILVER = 1
NOTICE_JIANGHU_DUEL_START_GOLD = 2
NOTICE_JIANGHU_DUEL_WIN_SILVER = 3
NOTICE_JIANGHU_DUEL_WIN_GOLD = 4
NOTICE_JIANGHU_DUEL_DRAW = 5
NOTICE_JIANGHU_DUEL_STREAK_MILESTONE = 6
NOTICE_JIANGHU_DUEL_STREAK_BROKEN = 7


# -- 规则配置（JianghuRule 表驱动）------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class JianghuRuleConfig:
    """JianghuRule 表 id=1 权威规则参数（对齐 Go loadJianghuRule）。"""

    enabled: bool = True
    silver_writ_cost: int = 500
    gold_writ_item_id: int = 3415
    clear_item_id: int = 3416
    silver_clear_cost: int = 1000
    invite_ttl_ms: int = 60_000
    team_confirm_ms: int = 30_000
    same_target_cooldown_ms: int = 300_000
    daily_unmatched_limit: int = 20
    duel_round_limit: int = 30
    streak_highlight_threshold: int = 3
    grudge_max_rivals: int = 50
    grudge_max_logs_per_rival: int = 20
    guild_wall_max_records: int = 20


def load_jianghu_rule(tables=None) -> JianghuRuleConfig:
    """读取 JianghuRule 表 id=1；表缺失时回落一期基准默认值，enabled=0 时严格关闭。"""
    source = tables if tables is not None else _default_config_tables()
    if source is None or "JianghuRule" not in source.tables:
        return JianghuRuleConfig()
    row = source["JianghuRule"].get(1)
    if row is None:
        return JianghuRuleConfig()
    return JianghuRuleConfig(
        enabled=int(getattr(row, "enabled", 1)) != 0,
        silver_writ_cost=int(getattr(row, "silver_writ_cost", 500)) or 500,
        gold_writ_item_id=int(getattr(row, "gold_writ_item_id", 3415)) or 3415,
        clear_item_id=int(getattr(row, "clear_item_id", 3416)) or 3416,
        silver_clear_cost=int(getattr(row, "silver_clear_cost", 1000)) or 1000,
        invite_ttl_ms=(int(getattr(row, "invite_ttl_sec", 60)) or 60) * 1000,
        team_confirm_ms=(int(getattr(row, "team_confirm_sec", 30)) or 30) * 1000,
        same_target_cooldown_ms=(int(getattr(row, "same_target_cooldown_sec", 300)) or 300) * 1000,
        daily_unmatched_limit=int(getattr(row, "daily_unmatched_invite_limit", 20)) or 20,
        duel_round_limit=int(getattr(row, "duel_round_limit", 30)) or 30,
        streak_highlight_threshold=int(getattr(row, "streak_highlight_threshold", 3)) or 3,
        grudge_max_rivals=int(getattr(row, "grudge_max_rivals", 50)) or 50,
        grudge_max_logs_per_rival=int(getattr(row, "grudge_max_logs_per_rival", 20)) or 20,
        guild_wall_max_records=int(getattr(row, "guild_wall_max_records", 20)) or 20,
    )


# -- 纯函数 -----------------------------------------------------------------------------------------


def jianghu_game_day_key(now_ms: int) -> int:
    """计算 UTC+8 每日 05:00 游戏日键（YYYYMMDD，与 Go JianghuGameDayKey 逐秒一致）。"""
    shifted_sec = (int(now_ms) // 1000) + 8 * 3600 - 5 * 3600
    dt = datetime.fromtimestamp(shifted_sec, tz=timezone.utc)
    return dt.year * 10000 + dt.month * 100 + dt.day


def normalize_jianghu_team_ids(captain_id: int, provided: Sequence[int]) -> tuple[list[int], bool]:
    """规范化一侧成员列表：确保队长位于首位、去重、不含 0 且人数在 1..5。"""
    cap = int(captain_id)
    if cap <= 0:
        return [], False
    seen: set[int] = {cap}
    out = [cap]
    for raw in provided:
        pid = int(raw)
        if pid <= 0:
            return [], False
        if pid in seen:
            continue
        seen.add(pid)
        out.append(pid)
    if not 1 <= len(out) <= MAX_TEAM_SIZE:
        return [], False
    return out, True


def evaluate_scene_eligibility_response(
    resp: Message,
    *,
    payer_player_id: int,
    side_a_ids: Sequence[int] = (),
    all_are_friends: bool = False,
) -> int:
    """解析 Scene CheckJianghuDuelEligibilityResponse（对齐 Go jianghu_duel_logic.go）。

    优先拦截发起方上一场普通战书预扣银两尚未结清（``payer_silver_fee_pending`` -> 40014），
    其次校验资费、在线与闭关免战开关。
    """
    if resp is None or int(resp.error_message.id) != 0:
        return ERR_JIANGHU_SERVICE_BUSY
    if payer_player_id != 0 and bool(getattr(resp, "payer_silver_fee_pending", False)):
        return ERR_JIANGHU_DUEL_SILVER_FEE_PENDING
    if payer_player_id != 0 and not bool(getattr(resp, "payer_has_sufficient_fee", False)):
        return ERR_JIANGHU_INSUFFICIENT_WRIT_OR_SILVER
    side_a_set = {int(pid) for pid in side_a_ids}
    for entry in getattr(resp, "players", ()):
        if not bool(getattr(entry, "online_on_node", False)):
            return ERR_MATCH_CHALLENGE_TARGET_OFFLINE
        if bool(getattr(entry, "duel_refuse_strangers", False)) and not all_are_friends:
            if int(entry.player_id) in side_a_set:
                return ERR_JIANGHU_SELF_REFUSES_STRANGERS
            return ERR_JIANGHU_TARGET_REFUSES_STRANGERS
    return 0


# -- 结果类型与外部协作者 ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class JianghuBattleGrudgeSummary:
    """单局生死状写入个人恩怨录后的连胜/雪耻摘要，供上层决定系统播报。"""

    winner_player_id: int = 0
    loser_player_id: int = 0
    winner_new_win_streak: int = 0
    loser_prev_win_streak: int = 0
    is_draw: bool = False


@dataclass(slots=True)
class _Step:
    """战书在一个事务里推进一步的结论：提交以后才推消息、才开局。"""

    invite: DuelInvitationRow
    code: int = 0
    invites_to: tuple[int, ...] = ()  # 推 553 邀请的人
    status_to: tuple[int, ...] = ()  # 推 554 状态的人
    reason: str = ""
    ready: bool = False  # 双方都确认了，可以开局


SocialRelationChecker = Callable[[Sequence[int], Sequence[int]], Awaitable[tuple[bool, bool]]]
EligibilityChecker = Callable[[list[int], list[int], int, int, JianghuRuleConfig, bool], Awaitable[int]]
GuildLookup = Callable[[int], Awaitable[tuple[int, str]]]
BattleLauncher = Callable[[Message, list[int], list[int], Message], Awaitable[int]]
WorldNoticePublisher = Callable[[Message], Awaitable[None]]
DuelPushSender = Callable[[int, int, Message], Awaitable[None]]


class JianghuManager:
    """江湖恩怨与天墉生死状一期管理器（548..554 + 终局恩怨入账与系统播报）。"""

    def __init__(
        self,
        protocol: Protocol,
        store: MatchStore,
        presence: PresenceProvider,
        *,
        rule: JianghuRuleConfig | None = None,
        social_checker: SocialRelationChecker | None = None,
        eligibility_checker: EligibilityChecker | None = None,
        guild_resolver: GuildLookup | None = None,
        battle_launcher: BattleLauncher | None = None,
        world_notice_publisher: WorldNoticePublisher | None = None,
        push_sender: DuelPushSender | None = None,
        clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self.presence = presence
        self.rule = rule if rule is not None else load_jianghu_rule()
        self.social_checker = social_checker
        self.eligibility_checker = eligibility_checker
        self.guild_resolver = guild_resolver
        self.battle_launcher = battle_launcher
        self.world_notice_publisher = world_notice_publisher
        self.push_sender = push_sender
        self._clock_ms = clock_ms

    def _now(self) -> int:
        return max(1, int(self._clock_ms()))

    # -- 推送与世界播报辅助 -------------------------------------------------------------------------

    async def _push(self, player_ids: Sequence[int], message_id: int, message: Message) -> None:
        """尽力推给这几个人；推不出去只记日志，客户端重连时从 551 恢复在途战书。"""
        if self.push_sender is None:
            return
        for player_id in player_ids:
            try:
                await self.push_sender(player_id, message_id, message)
            except Exception:
                logger.error("jianghu push failed player=%d message_id=%d", player_id, message_id, exc_info=True)

    async def _push_status(self, player_ids: Sequence[int], view: Message, reason_code: str) -> None:
        message = self.protocol.message("match.JianghuDuelStatusS2C", invite=view, reason_code=reason_code)
        await self._push(player_ids, MSG_NOTIFY_JIANGHU_DUEL_STATUS, message)

    async def _push_step(self, step: _Step, view: Message) -> None:
        if step.invites_to:
            message = self.protocol.message("match.JianghuDuelInviteS2C", invite=view)
            await self._push(step.invites_to, MSG_NOTIFY_JIANGHU_DUEL_INVITE, message)
        if step.status_to:
            await self._push_status(step.status_to, view, step.reason)

    async def publish_world_notice(self, **fields) -> None:
        """尽力发一条全服播报，不挡开局与结算。

        公告正文全服共用一份，补不了各人语种的占位名：缺任何一方的名字就不播。
        """
        if self.world_notice_publisher is None or not fields["actor_a_name"] or not fields["actor_b_name"]:
            return
        try:
            await self.world_notice_publisher(
                self.protocol.message("chatpb.PublishSystemWorldNoticeRequest", **fields)
            )
        except Exception:
            logger.error("jianghu publish world notice failed notice_id=%s", fields["notice_id"], exc_info=True)

    async def publish_duel_start_notice(self, battle_id: int, duel_ctx: Message) -> None:
        """成局建房后向全服播报天墉生死状开战信息（供 GatherPipeline 回调）。"""
        gold = int(duel_ctx.writ_tier) == WRIT_TIER_GOLD_ITEM
        await self.publish_world_notice(
            notice_id=f"jh_duel:{battle_id}:start",
            template_id=NOTICE_JIANGHU_DUEL_START_GOLD if gold else NOTICE_JIANGHU_DUEL_START_SILVER,
            battle_id=battle_id,
            actor_a_name=duel_ctx.challenger_captain_name,
            actor_b_name=duel_ctx.target_captain_name,
            team_size=duel_ctx.team_size,
        )

    # -- 视图构建与队伍核验 -------------------------------------------------------------------------

    def _members(self, invite: DuelInvitationRow) -> Message:
        """战书上的双方名单与确认态：借 ``JianghuDuelInviteView`` 的两个成员字段存，编码与 Go 版相同。"""
        return self.protocol.parse("match.JianghuDuelInviteView", invite.members_payload)

    @staticmethod
    def _name_of(members, player_id: int) -> str:
        return next((m.name for m in members if m.player_id == player_id), "")

    def _build_view(self, invite: DuelInvitationRow, now_ms: int) -> Message:
        view = self._members(invite)
        view.duel_invite_id = invite.duel_invite_id
        view.writ_tier = invite.writ_tier
        view.team_size = invite.team_size
        view.state = invite.state
        view.challenger_captain_id = invite.challenger_captain_id
        view.challenger_captain_name = self._name_of(view.challenger_members, invite.challenger_captain_id)
        view.target_captain_id = invite.target_captain_id
        view.target_captain_name = self._name_of(view.target_members, invite.target_captain_id)
        view.side_a_guild_id = invite.side_a_guild_id
        view.side_a_guild_name = invite.side_a_guild_name
        view.side_b_guild_id = invite.side_b_guild_id
        view.side_b_guild_name = invite.side_b_guild_name
        view.created_at_ms = invite.created_ms
        view.expires_at_ms = invite.expires_ms
        view.confirm_deadline_ms = invite.confirm_deadline_ms
        view.battle_id = invite.battle_id
        view.server_time_ms = now_ms
        return view

    async def _resolve_authoritative_side(self, captain_id: int, requested: Sequence[int]) -> list[int]:
        """按权威队伍定一侧名单；客户端传来的名单只用来发现它看的是旧队伍。"""
        team_id, leader_id, members = await self.store.run_row_tx(lambda tx: tx.team_of(captain_id))
        if leader_id != captain_id:
            raise MatchBusinessError(ERR_JIANGHU_NOT_INVITE_PARTICIPANT)
        side, ok = normalize_jianghu_team_ids(captain_id, members)
        if not ok:
            raise MatchBusinessError(ERR_JIANGHU_TEAM_SIZE_MISMATCH)
        if team_id == 0:
            if list(requested) not in ([], [captain_id]):
                raise MatchBusinessError(ERR_JIANGHU_TEAM_SIZE_MISMATCH)
        elif requested:
            asked, ok = normalize_jianghu_team_ids(captain_id, requested)
            if not ok or set(asked) != set(side):
                raise MatchBusinessError(ERR_JIANGHU_TEAM_CHANGED_ABORTED)
        return side

    @staticmethod
    async def _roster_unchanged(tx: MatchTx, captain_id: int, expected) -> bool:
        """队长还是他、人还是下战书时那几个；没有队伍的人就是他自己一个。"""
        _, leader_id, members = await tx.team_of(captain_id)
        return leader_id == captain_id and set(members) == {int(m.player_id) for m in expected}

    async def _require_players_available(self, player_ids: Sequence[int]) -> None:
        for pid in player_ids:
            pres = await self.presence.get_presence(pid)
            if pres.in_battle:
                raise MatchBusinessError(ERR_MATCH_CHALLENGE_TARGET_BUSY)
            if not pres.online:
                raise MatchBusinessError(ERR_MATCH_CHALLENGE_TARGET_OFFLINE)

    async def _require_no_block(self, side_a: Sequence[int], side_b: Sequence[int]) -> bool:
        """任意一对拉黑就拒绝；返回是不是全员互为好友。没接好友服就一场都不开：不能让被拉黑的人照样下战书。"""
        if self.social_checker is None:
            raise MatchBusinessError(ERR_JIANGHU_SERVICE_BUSY)
        has_block, all_are_friends = await self.social_checker(side_a, side_b)
        if has_block:
            raise MatchBusinessError(ERR_JIANGHU_BLOCKED_BY_PEER)
        return all_are_friends

    async def _resolve_pure_guild(self, members: Sequence[int]) -> tuple[int, str]:
        """全员同帮才算这个帮出战，否则 ``(0, "")``。查不通就往外抛，请求回「服务忙」：当成没有帮会，这一场就从帮派恩怨里漏掉了。"""
        if self.guild_resolver is None or not members:
            return 0, ""
        common_id = 0
        common_name = ""
        for pid in members:
            gid, gname = await self.guild_resolver(pid)
            if gid <= 0:
                return 0, ""
            if common_id == 0:
                common_id, common_name = gid, gname
            elif common_id != gid:
                return 0, ""
        return common_id, common_name

    @staticmethod
    async def _target_busy(tx: MatchTx, target_captain_id: int, now_ms: int, *, except_id: int) -> bool:
        """这名队长手上有没有别的待应答、待确认的战书。锁着他的护栏行再调，读到没有才真没有。"""
        return bool(
            await tx.select(
                DuelInvitationRow, limit=1, target_captain_id=target_captain_id, duel_invite_id__ne=except_id,
                state__in=(INVITE_STATE_PENDING_TARGET, INVITE_STATE_AWAITING_TARGET_TEAM), expires_ms__gt=now_ms,
            )
        )

    async def _answer(self, response_type: str, work: Callable[[Message], Awaitable[Message]]) -> Message:
        """跑一个客户端请求：业务拒绝回对应提示码，库或下游出错回「服务忙」。"""
        resp = self.protocol.message(response_type)
        if not self.rule.enabled:
            return set_tip(resp, ERR_JIANGHU_DUEL_DISABLED)
        try:
            return await work(resp)
        except MatchBusinessError as exc:
            return set_tip(resp, exc.code)
        except OriginalRoleError:  # 有一方队长已注销、冻结或换主：正常的拒绝，不是「服务忙」
            return set_tip(resp, ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED)
        except Exception:
            logger.error("jianghu request failed response=%s", response_type, exc_info=True)
            return set_tip(resp, ERR_JIANGHU_SERVICE_BUSY)

    # -- 548 CreateJianghuDuelInvite ----------------------------------------------------------------

    async def create_invite(self, caller: CallerIdentity, request: Message) -> Message:
        """548 发起天墉生死状战书（1V1 直接推送目标；2V2–5V5 先发起本队 30s 确认）。"""

        async def work(resp: Message) -> Message:
            target_id = int(request.target_player_id)
            if target_id in (0, caller.player_id):
                return set_tip(resp, ERR_MATCH_CHALLENGE_SELF)
            writ_tier = int(request.writ_tier)
            if writ_tier not in (WRIT_TIER_SILVER, WRIT_TIER_GOLD_ITEM):
                return set_tip(resp, ERR_JIANGHU_INSUFFICIENT_WRIT_OR_SILVER)
            side_a = await self._resolve_authoritative_side(caller.player_id, request.challenger_member_ids)
            side_b = await self._resolve_authoritative_side(target_id, request.target_member_ids)
            if len(side_a) != len(side_b) or set(side_a) & set(side_b):
                return set_tip(resp, ERR_JIANGHU_TEAM_SIZE_MISMATCH)
            await self._require_players_available((*side_a, *side_b))
            all_are_friends = await self._require_no_block(side_a, side_b)
            # 闭关免战开关与资费预检，只读不扣费
            if self.eligibility_checker is not None:
                code = await self.eligibility_checker(
                    side_a, side_b, caller.player_id, writ_tier, self.rule, all_are_friends
                )
                if code:
                    return set_tip(resp, code)

            invite_id = await self.store.next_id()
            members = self.protocol.message("match.JianghuDuelInviteView")
            for side, views in ((side_a, members.challenger_members), (side_b, members.target_members)):
                for pid in side:
                    name = (await self.presence.get_presence(pid)).name.strip()
                    views.add(player_id=pid, name=name, confirmed=pid == caller.player_id)
            side_a_guild_id, side_a_guild_name = await self._resolve_pure_guild(side_a)
            side_b_guild_id, side_b_guild_name = await self._resolve_pure_guild(side_b)
            now_ms = self._now()
            invite = DuelInvitationRow(
                duel_invite_id=invite_id,
                writ_tier=writ_tier,
                team_size=len(side_a),
                state=INVITE_STATE_PENDING_TARGET,
                challenger_captain_id=caller.player_id,
                target_captain_id=target_id,
                challenger_account=caller.account,
                challenger_revision=caller.owner_revision,
                side_a_guild_id=side_a_guild_id,
                side_a_guild_name=side_a_guild_name,
                side_b_guild_id=side_b_guild_id,
                side_b_guild_name=side_b_guild_name,
                members_payload=members.SerializeToString(deterministic=True),
                created_ms=now_ms,
                expires_ms=now_ms + self.rule.invite_ttl_ms,
                updated_ms=now_ms,
            )
            invites_to = (target_id,)
            if len(side_a) > 1:
                invite.state = INVITE_STATE_AWAITING_CHALLENGER_TEAM
                invite.confirm_deadline_ms = now_ms + self.rule.team_confirm_ms
                invite.expires_ms = invite.confirm_deadline_ms + self.rule.invite_ttl_ms
                invites_to = tuple(pid for pid in side_a if pid != caller.player_id)
            await self.store.run_row_tx(lambda tx: self._save_new_invite(tx, invite, now_ms))
            view = self._build_view(invite, now_ms)
            await self._push_step(_Step(invite, invites_to=invites_to), view)
            resp.invite.CopyFrom(view)
            return resp

        return await self._answer("match.CreateJianghuDuelInviteResponse", work)

    async def _require_target_open(self, tx: MatchTx, invite: DuelInvitationRow, now_ms: int) -> None:
        """同目标冷却没过、对方手上已经挂着一张，都约不了。"""
        cooldown = await tx.get(DuelCooldownRow, invite.challenger_captain_id, invite.target_captain_id)
        if cooldown is not None and cooldown.cooldown_until_ms > now_ms:
            raise MatchBusinessError(ERR_JIANGHU_SAME_TARGET_COOLDOWN)
        if await self._target_busy(tx, invite.target_captain_id, now_ms, except_id=invite.duel_invite_id):
            raise MatchBusinessError(ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED)

    async def _save_new_invite(self, tx: MatchTx, invite: DuelInvitationRow, now_ms: int) -> None:
        """写下战书。先按 ID 升序锁双方队长的护栏行：注销、冻结了的在这里拒；每日次数、同目标冷却、
        「对方同时只挂一张」都是先查后写，也靠这两行排队，甲约乙、乙约甲同时到不会互等。
        """
        challenger, target = invite.challenger_captain_id, invite.target_captain_id
        # 先不加锁看一眼，约不了的当场拒：很多人同时约一个人时不必都去排他的护栏行，他自己排队、组队也要锁那一行
        await self._require_target_open(tx, invite, now_ms)
        owners = {challenger: (invite.challenger_account, invite.challenger_revision), target: ("", 0)}
        for captain in sorted(owners):
            await tx.check_owner(captain, *owners[captain])
        await self._require_target_open(tx, invite, now_ms)
        daily = await tx.lock_row(DuelCooldownRow(challenger_player_id=challenger))
        day_key = jianghu_game_day_key(now_ms)
        used = daily.daily_unmatched_count if daily.day_key == day_key else 0
        if used >= self.rule.daily_unmatched_limit:
            raise MatchBusinessError(ERR_JIANGHU_DAILY_INVITE_LIMIT_REACHED)
        await tx.insert(invite)
        await tx.put(
            DuelCooldownRow(
                challenger_player_id=challenger, target_player_id=target, day_key=day_key, updated_ms=now_ms,
                cooldown_until_ms=now_ms + self.rule.same_target_cooldown_ms,
            )
        )
        await tx.update(daily, day_key=day_key, daily_unmatched_count=used + 1, updated_ms=now_ms)

    # -- 549 ConfirmJianghuDuelMember ---------------------------------------------------------------

    async def confirm_member(self, caller: CallerIdentity, request: Message) -> Message:
        """549 小队队员确认或退出天墉生死状；全员同意后流转至目标应战或直接成局。"""
        now_ms = self._now()
        return await self._advance(
            "match.ConfirmJianghuDuelMemberResponse", now_ms,
            lambda tx: self._confirm(tx, caller.player_id, int(request.duel_invite_id), bool(request.agree), now_ms),
        )

    async def _confirm(self, tx: MatchTx, player_id: int, invite_id: int, agree: bool, now_ms: int) -> _Step:
        invite, members = await self._lock_invite(tx, invite_id)
        if invite.state not in (INVITE_STATE_AWAITING_CHALLENGER_TEAM, INVITE_STATE_AWAITING_TARGET_TEAM):
            return _Step(invite, ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED)
        if invite.confirm_deadline_ms and now_ms > invite.confirm_deadline_ms:
            return await self._close(tx, invite, "expired", ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED)
        challenger_turn = invite.state == INVITE_STATE_AWAITING_CHALLENGER_TEAM
        side, captain = (
            (members.challenger_members, invite.challenger_captain_id)
            if challenger_turn
            else (members.target_members, invite.target_captain_id)
        )
        member = next((m for m in side if m.player_id == player_id), None)
        if member is None:
            return _Step(invite, ERR_JIANGHU_NOT_INVITE_PARTICIPANT)
        if not agree:
            return await self._close(tx, invite, "member_declined")
        if not await self._roster_unchanged(tx, captain, side):
            return await self._close(tx, invite, "team_changed", ERR_JIANGHU_TEAM_CHANGED_ABORTED)
        member.confirmed = True
        invite.members_payload = members.SerializeToString(deterministic=True)
        step = _Step(invite, status_to=tuple(m.player_id for m in side), reason="member_confirmed")
        if all(m.confirmed for m in side):
            if challenger_turn:
                if await self._target_busy(tx, invite.target_captain_id, now_ms, except_id=invite_id):
                    return await self._close(tx, invite, "aborted", ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED)
                invite.state, invite.confirm_deadline_ms = INVITE_STATE_PENDING_TARGET, 0
                invite.expires_ms = now_ms + self.rule.invite_ttl_ms
                step.invites_to, step.reason = (invite.target_captain_id,), "sent_to_target"
            else:
                if not await self._roster_unchanged(tx, invite.challenger_captain_id, members.challenger_members):
                    return await self._close(tx, invite, "team_changed", ERR_JIANGHU_TEAM_CHANGED_ABORTED)
                step = _Step(invite, ready=True)
        await tx.put(invite)
        return step

    # -- 550 RespondJianghuDuelInvite ---------------------------------------------------------------

    async def respond_invite(self, caller: CallerIdentity, request: Message) -> Message:
        """550 目标队长应战或拒战（1V1 直接成局；2V2–5V5 触发目标队 30s 全员确认）。"""
        now_ms = self._now()
        return await self._advance(
            "match.RespondJianghuDuelInviteResponse", now_ms,
            lambda tx: self._respond(tx, caller, int(request.duel_invite_id), bool(request.accept), now_ms),
        )

    async def _respond(self, tx: MatchTx, caller: CallerIdentity, invite_id: int, accept: bool, now_ms: int) -> _Step:
        invite, members = await self._lock_invite(tx, invite_id)
        if invite.target_captain_id != caller.player_id:
            return _Step(invite, ERR_JIANGHU_NOT_INVITE_PARTICIPANT)
        if invite.state != INVITE_STATE_PENDING_TARGET:
            return _Step(invite, ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED)
        if invite.expires_ms and now_ms > invite.expires_ms:
            return await self._close(tx, invite, "expired", ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED)
        if not accept:
            return await self._close(tx, invite, "declined", state=INVITE_STATE_DECLINED)
        if not (
            await self._roster_unchanged(tx, invite.challenger_captain_id, members.challenger_members)
            and await self._roster_unchanged(tx, invite.target_captain_id, members.target_members)
        ):
            return await self._close(tx, invite, "team_changed", ERR_JIANGHU_TEAM_CHANGED_ABORTED)
        invite.target_account, invite.target_revision = caller.account, caller.owner_revision
        for member in members.target_members:
            member.confirmed = member.confirmed or member.player_id == caller.player_id
        invite.members_payload = members.SerializeToString(deterministic=True)
        step = _Step(invite, ready=True)
        if invite.team_size > 1:
            invite.state = INVITE_STATE_AWAITING_TARGET_TEAM
            invite.confirm_deadline_ms = invite.expires_ms = now_ms + self.rule.team_confirm_ms
            step = _Step(
                invite,
                invites_to=tuple(m.player_id for m in members.target_members if m.player_id != caller.player_id),
                status_to=tuple(m.player_id for m in members.challenger_members),
                reason="awaiting_target_team",
            )
        await tx.put(invite)
        return step

    # -- 推进、作废与成局 ---------------------------------------------------------------------------

    async def _lock_invite(self, tx: MatchTx, invite_id: int) -> tuple[DuelInvitationRow, Message]:
        """锁战书。锁序：双方队长的护栏行（ID 升序）→ 战书 → 计数行。

        有一方队长已经注销的，按没有这张战书处理，行不动，等它自己过期。
        """
        expired = MatchBusinessError(ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED)
        seen = await tx.get(DuelInvitationRow, invite_id)
        if seen is None or await tx.removed_players((seen.challenger_captain_id, seen.target_captain_id), lock=True):
            raise expired
        invite = await tx.get(DuelInvitationRow, invite_id, lock=True)
        if invite is None:
            raise expired
        return invite, self._members(invite)

    async def _close(
        self, tx: MatchTx, invite: DuelInvitationRow, reason: str, code: int = 0, *, state: int = INVITE_STATE_ABORTED
    ) -> _Step:
        """战书到此为止，告诉双方全员。"""
        await tx.update(invite, state=state)
        return _Step(invite, code, status_to=self._everyone(invite), reason=reason)

    def _everyone(self, invite: DuelInvitationRow) -> tuple[int, ...]:
        members = self._members(invite)
        return tuple(m.player_id for m in (*members.challenger_members, *members.target_members))

    async def _advance(
        self, response_type: str, now_ms: int, decide: Callable[[MatchTx], Awaitable[_Step]]
    ) -> Message:
        async def work(resp: Message) -> Message:
            step = await self.store.run_row_tx(decide)
            view = self._build_view(step.invite, now_ms)
            await self._push_step(step, view)
            if step.ready:
                return await self._finalize(resp, step.invite, now_ms)
            resp.invite.CopyFrom(view)
            return set_tip(resp, step.code) if step.code else resp

        return await self._answer(response_type, work)

    async def _finalize(self, resp: Message, invite: DuelInvitationRow, now_ms: int) -> Message:
        """双方都同意了：再核一遍在线与拉黑，抢到 MATCHED 才开局，并发的拒战、超时就插不进来。"""
        members = self._members(invite)
        side_a = [m.player_id for m in members.challenger_members]
        side_b = [m.player_id for m in members.target_members]
        await self._require_players_available((*side_a, *side_b))
        await self._require_no_block(side_a, side_b)

        async def claim(tx: MatchTx) -> DuelInvitationRow:
            current, _ = await self._lock_invite(tx, invite.duel_invite_id)
            if (
                current.state != invite.state
                or 0 < current.confirm_deadline_ms < now_ms
                or 0 < current.expires_ms < now_ms
            ):
                raise MatchBusinessError(ERR_JIANGHU_INVITE_PENDING_OR_EXPIRED)
            await tx.update(current, state=INVITE_STATE_MATCHED, confirm_deadline_ms=0)
            return current

        invite = await self.store.run_row_tx(claim)
        duel_ctx = self.protocol.message(
            "JianghuDuelBattleContext",
            duel_invite_id=invite.duel_invite_id,
            writ_tier=invite.writ_tier,
            challenger_captain_id=invite.challenger_captain_id,
            challenger_captain_name=self._name_of(members.challenger_members, invite.challenger_captain_id),
            target_captain_id=invite.target_captain_id,
            target_captain_name=self._name_of(members.target_members, invite.target_captain_id),
            side_a_guild_id=invite.side_a_guild_id,
            side_a_guild_name=invite.side_a_guild_name,
            side_b_guild_id=invite.side_b_guild_id,
            side_b_guild_name=invite.side_b_guild_name,
            round_limit_override=self.rule.duel_round_limit,
            team_size=invite.team_size,
        )
        try:
            battle_id = int(await self.battle_launcher(self._build_view(invite, now_ms), side_a, side_b, duel_ctx))
        except Exception:
            logger.error("jianghu launch duel formation failed invite=%d", invite.duel_invite_id, exc_info=True)
            await self.store.run_row_tx(
                lambda tx: tx.update_where(
                    DuelInvitationRow, {"state": INVITE_STATE_ABORTED},
                    duel_invite_id=invite.duel_invite_id, state=INVITE_STATE_MATCHED, battle_id=0,
                )
            )
            view = self._build_view(replace(invite, state=INVITE_STATE_ABORTED), now_ms)
            await self._push_status((*side_a, *side_b), view, "aborted")
            resp.invite.CopyFrom(view)
            return set_tip(resp, ERR_JIANGHU_SERVICE_BUSY)

        async def settle(tx: MatchTx) -> None:
            await tx.update_where(
                DuelInvitationRow, {"battle_id": battle_id},
                duel_invite_id=invite.duel_invite_id, state=INVITE_STATE_MATCHED,
            )
            # 成局不计入每日未成局上限
            daily = await tx.get(DuelCooldownRow, invite.challenger_captain_id, 0, lock=True)
            if daily is not None and daily.day_key == jianghu_game_day_key(now_ms) and daily.daily_unmatched_count:
                await tx.update(daily, daily_unmatched_count=daily.daily_unmatched_count - 1, updated_ms=now_ms)

        await self.store.run_row_tx(settle)
        view = self._build_view(replace(invite, battle_id=battle_id), now_ms)
        await self._push_status((*side_a, *side_b), view, "matched")
        resp.invite.CopyFrom(view)
        return resp

    # -- 551 ListJianghuGrudges / 552 DismissJianghuGrudge ------------------------------------------

    async def list_grudges(self, caller: CallerIdentity) -> Message:
        """551 返回本人当前持有人代次下的个人恩怨录（仅含布尔在线态）及在途生死状。"""
        now_ms = self._now()

        async def read(tx: MatchTx) -> tuple[list, list, list]:
            bucket = {"player_id": caller.player_id, "owner_revision": caller.owner_revision}
            relations = await tx.select(
                GrudgeRelationRow, order=("-last_battle_ms", "-peer_player_id"), limit=self.rule.grudge_max_rivals,
                dismissed=False, **bucket,
            )
            logs = await tx.select(
                GrudgeLogRow, order=("-finished_ms", "-battle_id"),
                peer_player_id__in=[r.peer_player_id for r in relations], **bucket,
            )
            _, _, team = await tx.team_of(caller.player_id)
            captains = [caller.player_id, *(pid for pid in team if pid != caller.player_id)]
            pending = {
                "state__in": (
                    INVITE_STATE_AWAITING_CHALLENGER_TEAM, INVITE_STATE_PENDING_TARGET, INVITE_STATE_AWAITING_TARGET_TEAM
                ),
                "expires_ms__gt": now_ms,
            }
            # 两位队长各有一条索引，写成一条 OR 就两条都用不上
            found = await tx.select(DuelInvitationRow, challenger_captain_id__in=captains, **pending)
            found += await tx.select(DuelInvitationRow, target_captain_id__in=captains, **pending)
            invites = {r.duel_invite_id: r for r in found if caller.player_id in self._everyone(r)}

            def listing_order(row: DuelInvitationRow) -> tuple[int, int]:
                ours = [captains.index(c) for c in (row.challenger_captain_id, row.target_captain_id) if c in captains]
                return min(ours), -row.created_ms

            return relations, logs, sorted(invites.values(), key=listing_order)

        async def work(resp: Message) -> Message:
            relations, logs, invites = await self.store.run_row_tx(read)
            resp.server_time_ms = now_ms
            for relation in relations:
                entry = resp.grudges.add(
                    peer_player_id=relation.peer_player_id,
                    peer_name=relation.peer_name,
                    wins=relation.wins,
                    losses=relation.losses,
                    draws=relation.draws,
                    win_streak=relation.win_streak,
                    lose_streak=relation.lose_streak,
                    last_battle_ms=relation.last_battle_ms,
                    peer_online=(await self.presence.get_presence(relation.peer_player_id)).online,
                )
                for log in [r for r in logs if r.peer_player_id == relation.peer_player_id]:
                    entry.recent_logs.add(
                        battle_id=log.battle_id,
                        outcome_for_self=log.outcome_for_self,
                        total_rounds=log.total_rounds,
                        writ_tier=log.writ_tier,
                        team_size=log.team_size,
                        finished_at_ms=log.finished_ms,
                    )
            for invite in invites:
                resp.active_invites.append(self._build_view(invite, now_ms))
            return resp

        return await self._answer("match.ListJianghuGrudgesResponse", work)

    async def dismiss_grudge(self, caller: CallerIdentity, request: Message) -> Message:
        """552 单向一笔勾销指定宿敌（若再交手则自动重新显现）。"""

        async def work(resp: Message) -> Message:
            dismissed = await self.store.run_row_tx(
                lambda tx: tx.update_where(
                    GrudgeRelationRow, {"dismissed": True},
                    player_id=caller.player_id, owner_revision=caller.owner_revision,
                    peer_player_id=int(request.peer_player_id), dismissed=False,
                )
            )
            return resp if dismissed else set_tip(resp, ERR_JIANGHU_GRUDGE_NOT_FOUND)

        return await self._answer("match.DismissJianghuGrudgeResponse", work)

    # -- 终局恩怨入账与连胜/终结世界播报 -------------------------------------------------------------

    async def apply_battle_result(self, event: Message) -> JianghuBattleGrudgeSummary | None:
        """把一场天墉生死状记进双方队长的恩怨录并播报。作废局、零回合局、已经入过账的、有一方队长已注销的返回空，不播报。"""
        duel, outcome = event.jianghu_duel_context, int(event.outcome)
        if int(event.total_rounds) == 0 or outcome not in (_OUTCOME_SIDE_A_WIN, _OUTCOME_SIDE_B_WIN, _OUTCOME_DRAW):
            return None
        if not duel.challenger_captain_owner_revision or not duel.target_captain_owner_revision:
            # 归属只认成局时冻结进上下文的两个修订号。缺了重试也变不出来，记到谁名下都可能是错的，不记
            logger.error("jianghu duel result has no frozen owner revision; grudges skipped battle_id=%d", event.battle_id)
            return None
        summary = await self.store.run_row_tx(lambda tx: self._record_grudges(tx, event))
        if summary is not None:
            await self._publish_result_notices(event, summary)
        return summary

    async def _record_grudges(self, tx: MatchTx, event: Message) -> JianghuBattleGrudgeSummary | None:
        duel, outcome, battle_id = event.jianghu_duel_context, int(event.outcome), int(event.battle_id)
        cap_a, cap_b = int(duel.challenger_captain_id), int(duel.target_captain_id)
        # 打完到入账之间注销了的队长什么都不写；对手照常记，只是不留他的名字
        removed = await tx.removed_players((cap_a, cap_b), lock=True)
        try:
            # 入账只认这一行：战报行会被条数上限裁掉，当不了去重键
            await tx.insert(GrudgeAppliedRow(battle_id=battle_id, applied_ms=await tx.now_ms()))
        except DuplicateRowError:
            return None
        summary = {"is_draw": outcome == _OUTCOME_DRAW}
        if outcome != _OUTCOME_DRAW:
            winner, loser = (cap_a, cap_b) if outcome == _OUTCOME_SIDE_A_WIN else (cap_b, cap_a)
            summary.update(winner_player_id=winner, loser_player_id=loser)
        # 按 player_id 升序加锁，双方同时打完多局也不会交叉互等
        for pid, revision, peer_id, peer_name, won in sorted((
            (cap_a, int(duel.challenger_captain_owner_revision), cap_b, duel.target_captain_name,
             outcome == _OUTCOME_SIDE_A_WIN),
            (cap_b, int(duel.target_captain_owner_revision), cap_a, duel.challenger_captain_name,
             outcome == _OUTCOME_SIDE_B_WIN),
        )):
            if pid in removed:
                continue
            key = {"player_id": pid, "owner_revision": revision, "peer_player_id": peer_id}
            relation = await tx.lock_row(GrudgeRelationRow(**key))
            if outcome == _OUTCOME_DRAW:
                relation.draws += 1
            elif won:
                relation.wins += 1
                relation.win_streak += 1
                relation.lose_streak = 0
                summary["winner_new_win_streak"] = relation.win_streak
            else:
                summary["loser_prev_win_streak"] = relation.win_streak
                relation.losses += 1
                relation.win_streak = 0
                relation.lose_streak += 1
            # 这一局没查到对手昵称时保留上一局记下的名字
            relation.peer_name = ("" if peer_id in removed else peer_name) or relation.peer_name
            relation.last_battle_ms, relation.dismissed = int(event.finished_at_ms), False
            await tx.put(relation)
            await tx.insert(
                GrudgeLogRow(
                    battle_id=battle_id,
                    outcome_for_self=3 if outcome == _OUTCOME_DRAW else 1 if won else 2,
                    total_rounds=int(event.total_rounds),
                    writ_tier=int(duel.writ_tier),
                    team_size=int(duel.team_size),
                    finished_ms=int(event.finished_at_ms),
                    **key,
                )
            )
            await self._trim_grudges(tx, pid, revision, peer_id)
        return None if removed else JianghuBattleGrudgeSummary(**summary)

    async def _trim_grudges(self, tx: MatchTx, player_id: int, revision: int, peer_id: int) -> None:
        bucket = {"player_id": player_id, "owner_revision": revision}
        stale_logs = await tx.select(
            GrudgeLogRow, order=("-finished_ms", "-battle_id"), limit=100, offset=self.rule.grudge_max_logs_per_rival,
            peer_player_id=peer_id, **bucket,
        )
        if stale_logs:
            await tx.delete_where(
                GrudgeLogRow, peer_player_id=peer_id, battle_id__in=[r.battle_id for r in stale_logs], **bucket
            )
        stale_rivals = await tx.select(
            GrudgeRelationRow, order=("-last_battle_ms", "-peer_player_id"), limit=100,
            offset=self.rule.grudge_max_rivals, **bucket,
        )
        if stale_rivals:
            peers = [r.peer_player_id for r in stale_rivals]
            await tx.delete_where(GrudgeLogRow, peer_player_id__in=peers, **bucket)
            await tx.delete_where(GrudgeRelationRow, peer_player_id__in=peers, **bucket)

    async def _publish_result_notices(self, event: Message, summary: JianghuBattleGrudgeSummary) -> None:
        duel, battle_id = event.jianghu_duel_context, int(event.battle_id)
        names = duel.challenger_captain_name, duel.target_captain_name
        winner, loser = reversed(names) if int(event.outcome) == _OUTCOME_SIDE_B_WIN else names
        common = {
            "battle_id": battle_id, "actor_a_name": winner, "actor_b_name": loser, "team_size": int(duel.team_size),
        }
        if summary.is_draw:
            template = NOTICE_JIANGHU_DUEL_DRAW
        elif int(duel.writ_tier) == WRIT_TIER_GOLD_ITEM:
            template = NOTICE_JIANGHU_DUEL_WIN_GOLD
        else:
            template = NOTICE_JIANGHU_DUEL_WIN_SILVER
        await self.publish_world_notice(
            notice_id=f"jh_duel:{battle_id}:end", template_id=template, total_rounds=int(event.total_rounds), **common
        )
        for suffix, template, streak in (
            ("streak", NOTICE_JIANGHU_DUEL_STREAK_MILESTONE, summary.winner_new_win_streak),
            ("streak_break", NOTICE_JIANGHU_DUEL_STREAK_BROKEN, summary.loser_prev_win_streak),
        ):
            if streak >= self.rule.streak_highlight_threshold:
                await self.publish_world_notice(
                    notice_id=f"jh_duel:{battle_id}:{suffix}", template_id=template, streak_count=streak, **common
                )
