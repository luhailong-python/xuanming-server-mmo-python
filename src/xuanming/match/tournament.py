"""全服赛季战队锦标赛《群仙问道赛》：客户端 RPC、开局、领奖邮件、GM 推进与定时驱动（对照 Go ``logic/tournament*.go``）。

权威状态全在 match 的库里，读写都走 ``TournamentAuthority``；观战喝彩在 ``SpectateCheerHub``。
"""

from __future__ import annotations

import asyncio
import logging
import os
import struct
import time
from collections.abc import Awaitable, Callable, Iterable

from google.protobuf.message import DecodeError, Message

from ..grpc_runtime import sign_service_call
from ..protocol import Protocol
from .errors import (
    ERR_FEATURE_UNAVAILABLE,
    ERR_MAIL_RECIPIENT_BOX_FULL,
    ERR_MATCH_INTERNAL,
    ERR_MATCH_TOURNAMENT_LEVEL_TOO_LOW,
    ERR_MATCH_TOURNAMENT_MATCH_NOT_READY,
    ERR_MATCH_TOURNAMENT_REWARD_UNAVAILABLE,
    ERR_MATCH_TOURNAMENT_SPECTATE_CHEER_COOLDOWN,
    ERR_MATCH_TOURNAMENT_SPECTATE_CHEER_INVALID,
    ERR_MATCH_TOURNAMENT_SQUAD_NAME_INVALID,
    ERR_MATCH_TOURNAMENT_STAGE_CLOSED,
    DirectMemberNotReadyError,
    MatchBusinessError,
    set_tip,
)
from .model import (
    DIRECT_KIND_TOURNAMENT,
    FORMATION_STATE_ABORTED,
    MODE_SEASON_TOURNAMENT,
    CallerIdentity,
    DirectBattleStart,
)
from .spectate_cheer import CheerRoom, MemoryCheerStore, SpectateCheerHub
from .tournament_authority import GamesInFlightError, TournamentAuthority
from .tournament_launch import LaunchSpec
from .tournament_rows import RewardRow, SeasonRow
from .tournament_rules import (
    MATCH_WAITING_OPPONENT,
    PHASE_QUALIFIER,
    PHASE_WARMUP,
    STAGE_KNOCKOUT,
    STAGE_QUALIFIER,
    STAGE_REGISTRATION,
    STAGE_SETTLED,
    TournamentCatalog,
    is_valid_spectate_cheer_phrase,
    is_valid_spectate_cheer_side,
)
from .work_owner import TOURNAMENT, owns

logger = logging.getLogger(__name__)

RUN_MODE_ENV = "MATCH_RUN_MODE"
MAIL_SENDER_KIND = 6  # mail 的 SenderKind("match")
MAIL_CALLER = "match"
SEND_PERSONAL_MAIL_PATH = "/mailpb.MailAdmin/SendPersonalMail"
MAIL_TIMEOUT_SEC = 2.0
DIRECTORY_TIMEOUT_SEC = 1.0  # 查参赛等级、公开昵称的上限
TEXT_SCENE_GUILD_NAME = 2  # 队名与帮会名同一审核场景
TEXT_VERDICT_PASS = 1
DRIVER_INTERVAL_SEC = 5.0
DRIVER_TICK_TIMEOUT_SEC = 10.0


def gm_client_rpcs_allowed(environ=None) -> bool:
    """开发期 GM 指令开不开，只认启动时的 ``MATCH_RUN_MODE``；没写按生产，认不出的值也按生产并留一条警告。"""
    raw = (os.environ if environ is None else environ).get(RUN_MODE_ENV, "")
    mode = raw.strip().lower()
    if mode in ("dev", "development", "local", "test", "testing"):
        return True
    if mode not in ("", "prod", "production", "release", "live"):
        logger.warning("tournament unknown %s=%r; GM client RPCs stay closed", RUN_MODE_ENV, raw)
    return False


class TournamentManager:
    """群仙问道赛的服务层。可以挂在任意多个 match 副本上，正确性只靠库里的行锁与复核。

    ``directory`` 查等级与昵称，``content_guard`` 审队名，``mail_client`` 发领奖邮件：没接上的一律按失败处理，不当成通过。
    ``launcher``、``load_spectate_room`` 由 ``MatchGrpcService`` 接上。
    """

    def __init__(
        self,
        protocol: Protocol,
        store,
        *,
        catalog: TournamentCatalog | None = None,
        tables=None,
        cheers: SpectateCheerHub | None = None,
        directory=None,
        content_guard=None,
        presence=None,
        mail_client=None,
        mail_secret: bytes = b"",
        hard_latency_ms: int = 300,
        probe_required: bool = False,
        gm_enabled: bool = False,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self.catalog = catalog if catalog is not None else TournamentCatalog.from_tables(tables)
        self.authority = TournamentAuthority(
            store, protocol, self.catalog, hard_latency_ms=hard_latency_ms, probe_required=probe_required
        )
        self._clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self.cheers = cheers if cheers is not None else SpectateCheerHub(protocol, MemoryCheerStore(self._clock_ms))
        self.directory = directory
        self.content_guard = content_guard
        self.presence = presence
        self.mail_client = mail_client
        self.mail_secret = mail_secret
        self.gm_enabled = gm_enabled
        self.launcher: Callable[[DirectBattleStart, LaunchSpec], Awaitable[Message]] | None = None
        self.load_spectate_room: Callable[[int, int], Awaitable] | None = None

    # -- 回包与外部查询 ----------------------------------------------------------------------------------

    def _reply(self, rpc: str, code: int = 0, **fields) -> Message:
        return set_tip(
            self.protocol.message(f"match.{rpc}Response", **{k: v for k, v in fields.items() if v is not None}), code
        )

    async def _attempt(self, rpc: str, player_id: int, work: Awaitable) -> tuple[object, int]:
        """跑一次权威读写，返回 (结果, 提示码)。库错、超时一律内部错误，不冒充业务拒绝。"""
        try:
            return await work, 0
        except MatchBusinessError as exc:
            return None, exc.code
        except Exception:
            logger.error("tournament %s failed player=%s", rpc, player_id, exc_info=True)
            return None, ERR_MATCH_INTERNAL

    async def _level_tip(self, player_id: int) -> int:
        """参赛等级门槛，只在进入战队的两处查：建队、接受邀请。0 表示放行。

        读不到就不放行：没核实过等级的人不进战队。资料里没有他也算读不到，不能当成 0 级：他的存档库一时读不了，
        满级玩家也会被告知等级不足。等级只升不降，查完再写不会把不够格的人放进去。
        """
        min_level = self.catalog.rule.min_level
        if min_level <= 1:  # 还没存过盘的新角色读到的等级是 0
            return 0
        level = None
        if self.directory is not None:
            try:
                async with asyncio.timeout(DIRECTORY_TIMEOUT_SEC):
                    profile = (await self.directory.batch_get_player_display([player_id])).get(player_id)
                level = profile.level if profile is not None else None
            except Exception:
                logger.error("tournament level lookup failed player=%s", player_id, exc_info=True)
        if level is None:
            logger.error("tournament level lookup returned nothing player=%s", player_id)
            return ERR_MATCH_INTERNAL
        return ERR_MATCH_TOURNAMENT_LEVEL_TOO_LOW if level < min_level else 0

    async def _names(self, player_ids: Iterable[int]) -> dict[int, str]:
        """公开昵称；查不到的不在返回里，展示时留空，由客户端显示本地化占位。"""
        if self.directory is None:
            return {}
        try:
            async with asyncio.timeout(DIRECTORY_TIMEOUT_SEC):
                return await self.directory.batch_get_names(list(player_ids))
        except Exception:
            logger.warning("tournament name lookup failed", exc_info=True)
            return {}

    async def public_name(self, player_id: int) -> str:
        return (await self._names([player_id])).get(player_id, "")

    async def _zone(self, player_id: int) -> int:
        if self.presence is None:
            return 0
        try:
            return int((await self.presence.get_presence(player_id)).zone_id)
        except Exception:
            logger.warning("tournament zone lookup failed player=%s", player_id, exc_info=True)
            return 0

    async def _name_tip(self, player_id: int, squad_name: str) -> int:
        """队名先过内容审核；审核服务没接上或不可达时不建队，但那不是名字的问题，回内部错误让玩家稍后再试。"""
        if self.content_guard is None:
            logger.error("tournament squad name check is not configured player=%s", player_id)
            return ERR_MATCH_INTERNAL
        try:
            verdict = await self.content_guard.check_text(TEXT_SCENE_GUILD_NAME, player_id, squad_name)
        except Exception:
            logger.error("tournament squad name check failed player=%s", player_id, exc_info=True)
            return ERR_MATCH_INTERNAL
        return 0 if verdict == TEXT_VERDICT_PASS else ERR_MATCH_TOURNAMENT_SQUAD_NAME_INVALID

    # -- 报名期 ------------------------------------------------------------------------------------------

    async def get_tournament_overview(self, caller: CallerIdentity, request: Message) -> Message:
        resp, code = await self._attempt(
            "GetTournamentOverview", caller.player_id, self.authority.overview(caller.player_id, request.include_history)
        )
        return self._reply("GetTournamentOverview", code) if code else resp

    async def create_tournament_squad(self, caller: CallerIdentity, request: Message) -> Message:
        rpc, player_id = "CreateTournamentSquad", caller.player_id
        code = await self._level_tip(player_id) or await self._name_tip(player_id, request.squad_name)
        if code:
            return self._reply(rpc, code)
        squad, code = await self._attempt(rpc, player_id, self.authority.create_squad(
            caller, await self.public_name(player_id), await self._zone(player_id), request.squad_name, int(request.emblem_id),
            await self.store.next_id(),
        ))
        return self._reply(rpc, code, squad=squad)

    async def invite_tournament_member(self, caller: CallerIdentity, request: Message) -> Message:
        rpc = "InviteTournamentMember"
        invite, code = await self._attempt(rpc, caller.player_id, self.authority.invite_member(
            caller, int(request.target_player_id), await self.public_name(caller.player_id)
        ))
        return self._reply(rpc, code, invite=invite)

    async def respond_tournament_invite(self, caller: CallerIdentity, request: Message) -> Message:
        rpc, player_id = "RespondTournamentInvite", caller.player_id
        if request.accept:  # 拒绝邀请不入队，不看等级
            code = await self._level_tip(player_id)
            if code:
                return self._reply(rpc, code)
        squad, code = await self._attempt(rpc, player_id, self.authority.respond_invite(
            caller, await self.public_name(player_id), await self._zone(player_id), int(request.squad_id), request.accept
        ))
        return self._reply(rpc, code, squad=squad)

    async def leave_tournament_squad(self, caller: CallerIdentity, request: Message) -> Message:
        rpc = "LeaveTournamentSquad"
        left, code = await self._attempt(
            rpc, caller.player_id, self.authority.leave_squad(caller, int(request.target_player_id))
        )
        if code:
            return self._reply(rpc, code)
        disbanded, squad = left
        return self._reply(rpc, squad_disbanded=disbanded, squad=squad)

    async def update_tournament_lineup(self, caller: CallerIdentity, request: Message) -> Message:
        rpc = "UpdateTournamentLineup"
        squad, code = await self._attempt(
            rpc, caller.player_id, self.authority.update_lineup(caller, request.starter_player_ids)
        )
        return self._reply(rpc, code, squad=squad)

    async def register_tournament_squad(self, caller: CallerIdentity, request: Message) -> Message:
        rpc = "RegisterTournamentSquad"
        squad, code = await self._attempt(rpc, caller.player_id, self.authority.register_squad(caller))
        return self._reply(rpc, code, squad=squad)

    async def update_tournament_squad_emblem(self, caller: CallerIdentity, request: Message) -> Message:
        rpc = "UpdateTournamentSquadEmblem"
        squad, code = await self._attempt(
            rpc, caller.player_id, self.authority.update_emblem(caller, int(request.emblem_id))
        )
        return self._reply(rpc, code, squad=squad)

    async def list_tournament_standings(self, caller: CallerIdentity, request: Message) -> Message:
        rpc = "ListTournamentStandings"
        resp, code = await self._attempt(rpc, caller.player_id, self.authority.standings(
            caller.player_id, int(request.season_id), int(request.page), int(request.page_size)
        ))
        return self._reply(rpc, code) if code else resp

    # -- 备战与开局 ---------------------------------------------------------------------------------------

    async def start_tournament_match(self, caller: CallerIdentity, request: Message) -> Message:
        rpc = "StartTournamentMatch"
        # 海选可能新建等待单，对局号先在事务外分配
        new_match_id = 0 if request.match_id else await self.store.next_id()
        prepared, code = await self._attempt(rpc, caller.player_id, self.authority.prepare_match(
            caller, int(request.match_id), request.lineup_player_ids, new_match_id
        ))
        return self._reply(rpc, code) if code else await self._pair_and_launch(rpc, *prepared)

    async def start_tournament_warmup(self, caller: CallerIdentity, request: Message) -> Message:
        rpc = "StartTournamentWarmup"
        match, code = await self._attempt(rpc, caller.player_id, self.authority.prepare_warmup(
            caller, int(request.target_squad_id), int(request.leyline_element), request.lineup_player_ids,
            await self.store.next_id(),
        ))
        return self._reply(rpc, code) if code else await self._pair_and_launch(rpc, match, None)

    async def _pair_and_launch(self, rpc: str, match: Message, spec: LaunchSpec | None) -> Message:
        """双方就绪就当场开局、回包带战斗号；刚挂单的当场为本队配一次，没配上就继续等，驱动每轮还会整池配。"""
        if spec is None and match.state == MATCH_WAITING_OPPONENT and match.phase in (PHASE_QUALIFIER, PHASE_WARMUP):
            specs, _ = await self._attempt(
                rpc, 0, self.authority.pair_entries(match.phase, int(match.squad_a_id))
            )
            spec = specs[0] if specs else None
        if spec is None:
            return self._reply(rpc, match=match)
        try:
            battle_id = await self.launch(spec)
        except Exception:
            logger.error("tournament launch failed match=%s", spec.match.match_id, exc_info=True)
            return self._reply(rpc, ERR_MATCH_TOURNAMENT_MATCH_NOT_READY, match=match)
        return self._reply(rpc, match=self.authority.launched_view(spec, battle_id), battle_id=battle_id)

    async def launch(self, spec: LaunchSpec) -> int:
        """把一场双方已就绪的对局建成房，返回战斗号；没开出局就按就绪时刻释放。

        意图键 =（对局，局序，就绪时刻）：同一次就绪重试得到同一个成局，每次重新就绪都是新键，作废过的旧成局挡不住下一次。
        对局转在打与成局在同一事务里提交；已作废的成局由成局侧在同一事务里释放。
        """
        match = spec.match
        team_a, team_b = spec.lineups
        game_index = max(match.current_game_index, 1)
        context = self.protocol.message(
            "TournamentBattleContext",
            season_id=match.season_id, match_id=match.match_id, best_of=max(match.best_of, 1), game_index=game_index,
            wins_a=match.wins_a, wins_b=match.wins_b, leyline_element=match.current_leyline_element,
            squad_a_id=match.squad_a_id, squad_a_name=spec.squad_a.name, squad_a_emblem_id=spec.squad_a.emblem_id,
            squad_b_id=match.squad_b_id, squad_b_name=spec.squad_b.name, squad_b_emblem_id=spec.squad_b.emblem_id,
            is_warmup=match.phase == PHASE_WARMUP, is_third_place=match.is_third_place,
            skill_ban_slots_per_team=spec.skill_ban_slots,
        )
        start = DirectBattleStart(
            kind=DIRECT_KIND_TOURNAMENT,
            owner_id=match.match_id,
            request_high=game_index,
            request_low=spec.ready_ms,
            payload=struct.pack(
                f"<QIIII{len(team_a) + len(team_b)}Q", match.match_id, match.season_id, spec.battle_config_id, game_index,
                match.current_leyline_element, *team_a, *team_b,
            ),
            mode=MODE_SEASON_TOURNAMENT,
            config_id=spec.battle_config_id,
            teams=(team_a, team_b),
            ticket_prefix="tn",
            tournament_context=context.SerializeToString(deterministic=True),
        )
        try:
            if self.launcher is None:
                raise RuntimeError("tournament battle launcher is not configured")
            formation = await self.launcher(start, spec)
            if int(formation.state) == FORMATION_STATE_ABORTED:
                raise RuntimeError(f"tournament formation aborted battle={formation.battle_id}")
        except Exception as exc:
            culprits = (exc.player_id,) if isinstance(exc, DirectMemberNotReadyError) else ()
            try:
                await self.authority.release_launch(spec, culprits)
            except Exception:
                # 释放失败也不卡死：就绪超时由驱动兜底释放
                logger.error("tournament release launch failed match=%s", match.match_id, exc_info=True)
            raise
        return int(formation.battle_id)

    # -- 助威、竞猜、灵脉、名局录 ----------------------------------------------------------------------------

    async def cheer_tournament_squad(self, caller: CallerIdentity, request: Message) -> Message:
        rpc, squad_id = "CheerTournamentSquad", int(request.squad_id)
        count, code = await self._attempt(rpc, caller.player_id, self.authority.cheer_squad(caller, squad_id))
        return self._reply(rpc, code) if code else self._reply(rpc, squad_id=squad_id, squad_cheer_count=count)

    async def predict_tournament_match(self, caller: CallerIdentity, request: Message) -> Message:
        rpc, match_id, squad_id = "PredictTournamentMatch", int(request.match_id), int(request.predicted_squad_id)
        counts, code = await self._attempt(rpc, caller.player_id, self.authority.predict_match(
            caller, await self.public_name(caller.player_id), match_id, squad_id
        ))
        if code:
            return self._reply(rpc, code)
        return self._reply(
            rpc, match_id=match_id, predicted_squad_id=squad_id, predict_count_a=counts[0], predict_count_b=counts[1]
        )

    async def get_tournament_prediction_board(self, caller: CallerIdentity, request: Message) -> Message:
        rpc = "GetTournamentPredictionBoard"
        resp, code = await self._attempt(
            rpc, caller.player_id, self.authority.prediction_board(caller.player_id, int(request.season_id))
        )
        return self._reply(rpc, code) if code else resp

    async def ban_tournament_leyline(self, caller: CallerIdentity, request: Message) -> Message:
        rpc = "BanTournamentLeyline"
        match, code = await self._attempt(rpc, caller.player_id, self.authority.ban_leyline(
            caller, int(request.match_id), int(request.leyline_element)
        ))
        return self._reply(rpc, code, match=match)

    async def get_tournament_highlights(self, caller: CallerIdentity, request: Message) -> Message:
        rpc = "GetTournamentHighlights"
        resp, code = await self._attempt(rpc, caller.player_id, self.authority.highlights(int(request.season_id)))
        return self._reply(rpc, code) if code else resp

    # -- 领奖 --------------------------------------------------------------------------------------------

    async def claim_tournament_reward(self, caller: CallerIdentity, request: Message) -> Message:
        """逐条领取待领奖励。一条失败不挡其余：成功的照常落已领取，回包带上已领取的部分与第一条失败的提示。"""
        rpc = "ClaimTournamentReward"
        pending, code = await self._attempt(
            rpc, caller.player_id, self.authority.claimable_rewards(caller.player_id, int(request.season_id))
        )
        if code or not pending:
            return self._reply(rpc, code or ERR_MATCH_TOURNAMENT_REWARD_UNAVAILABLE)
        claimed, first_failure = [], 0
        for reward in pending:
            view, code = await self._claim_reward(rpc, caller, reward)
            if code:
                first_failure = first_failure or code
            else:
                claimed.append(view)
        return self._reply(rpc, first_failure, claimed_rewards=claimed)

    async def _claim_reward(self, rpc: str, caller: CallerIdentity, reward: RewardRow) -> tuple[Message | None, int]:
        """带附件的奖励只经邮件发，确认邮件已建（拿到邮件号）才落已领取；不带附件的荣誉奖励直接落。

        超时、断连、被拒一律不落，不把「结果不明」当「已发送」：行保持可领取，玩家重领即补。
        """
        try:
            attachments = self.protocol.parse("mailpb.MailAttachments", reward.attachments)
        except DecodeError:
            logger.error("tournament reward attachments corrupt reward=%s", reward.reward_id, exc_info=True)
            return None, ERR_MATCH_INTERNAL
        mail_id = 0
        if attachments.currencies or attachments.items:
            mail_id, code = await self._send_reward_mail(reward, attachments)
            if code:
                return None, code
        return await self._attempt(rpc, caller.player_id, self.authority.mark_reward_claimed(
            caller, reward.season_id, reward.tier_kind, mail_id
        ))

    async def _send_reward_mail(self, reward: RewardRow, attachments: Message) -> tuple[int, int]:
        """请求只由奖励行决定：同一条奖励每次重领逐字节相同，邮件服务按 (发件方, 请求号) 判重回原邮件号。"""
        if self.mail_client is None or not self.mail_secret:
            logger.error("tournament mail delivery is not configured reward=%s stays claimable", reward.reward_id)
            return 0, ERR_MATCH_INTERNAL
        request = self.protocol.message(
            "mailpb.SendMailRequest", sender_kind=MAIL_SENDER_KIND, request_id=reward.reward_id,
            recipient_player_id=reward.player_id, title=reward.mail_title, body=reward.mail_body, attachments=attachments,
        )
        sign_service_call(SEND_PERSONAL_MAIL_PATH, request, MAIL_CALLER, self._clock_ms(), self.mail_secret)
        try:
            async with asyncio.timeout(MAIL_TIMEOUT_SEC):
                resp = await self.mail_client.send_personal_mail(request)
        except Exception:
            logger.error("tournament reward mail failed reward=%s stays claimable", reward.reward_id, exc_info=True)
            return 0, ERR_MATCH_INTERNAL
        tip = int(resp.error_message.id)
        if tip == ERR_MAIL_RECIPIENT_BOX_FULL:
            return 0, tip  # 收件箱满是玩家自己能处理的，原样回提示，清出空位再领即补
        if tip or not resp.mail_id:
            logger.error("tournament reward mail refused reward=%s tip=%s stays claimable", reward.reward_id, tip)
            return 0, ERR_MATCH_INTERNAL
        return int(resp.mail_id), 0

    # -- 观战预设喝彩 --------------------------------------------------------------------------------------

    def _cheer_reply(self, rpc: str, battle_id: int, feed: CheerRoom, after_seq: int, cooldown_until_ms: int, code: int) -> Message:
        return self._reply(
            rpc, code, battle_id=battle_id, count_a=feed.count_a, count_b=feed.count_b,
            cooldown_until_ms=cooldown_until_ms, recent_cheers=feed.after(after_seq), server_time_ms=self._clock_ms(),
        )

    async def send_tournament_spectate_cheer(self, caller: CallerIdentity, request: Message) -> Message:
        """只收白名单短语；本局参战者不能给这场喝彩，人气条是观众的声音。"""
        rpc, battle_id = "SendTournamentSpectateCheer", int(request.battle_id)
        if (
            not battle_id or not is_valid_spectate_cheer_phrase(request.phrase_id)
            or not is_valid_spectate_cheer_side(request.side)
        ):
            return self._reply(rpc, ERR_MATCH_TOURNAMENT_SPECTATE_CHEER_INVALID)
        now_ms = self._clock_ms()
        try:
            room = await self.load_spectate_room(battle_id, now_ms)
            if room is None or not room.tournament or caller.player_id in room.participants:
                return self._reply(rpc, ERR_MATCH_TOURNAMENT_SPECTATE_CHEER_INVALID)
            feed, cooldown_until_ms = await self.cheers.send(
                battle_id, caller.player_id, int(request.phrase_id), int(request.side), now_ms, self._names
            )
            code = 0
            if feed is None:
                code = ERR_MATCH_TOURNAMENT_SPECTATE_CHEER_COOLDOWN
                feed = await self.cheers.feed(battle_id)
        except Exception:
            logger.error("tournament %s failed player=%s battle=%s", rpc, caller.player_id, battle_id, exc_info=True)
            return self._reply(rpc, ERR_MATCH_INTERNAL)
        return self._cheer_reply(rpc, battle_id, feed, 0, cooldown_until_ms, code)

    async def get_tournament_spectate_cheer(self, caller: CallerIdentity, request: Message) -> Message:
        rpc, battle_id, after_seq = "GetTournamentSpectateCheer", int(request.battle_id), int(request.after_seq)
        if not battle_id:
            return self._reply(rpc, ERR_MATCH_TOURNAMENT_SPECTATE_CHEER_INVALID)
        try:
            feed = await self.cheers.feed(battle_id)
            # 本人的冷却只在刚进场时读：之后每次发送的应答都带着它。还没人喝过彩，就没有人在冷却
            cooling = not after_seq and feed.recent
            cooldown_until_ms = await self.cheers.store.cooldown(battle_id, caller.player_id) if cooling else 0
        except Exception:
            logger.error("tournament %s failed player=%s battle=%s", rpc, caller.player_id, battle_id, exc_info=True)
            return self._reply(rpc, ERR_MATCH_INTERNAL)
        return self._cheer_reply(rpc, battle_id, feed, after_seq, cooldown_until_ms, 0)

    # -- 开发期 GM：推进赛季阶段 -----------------------------------------------------------------------------

    async def gm_advance_tournament_stage(self, caller: CallerIdentity, request: Message) -> Message:
        """把赛季时钟拨到当前阶段的结束时刻，走定时推进同一个入口，一次只走一步。

        调用方看到的（赛季，阶段）与现状一致才推进：重发不会连推两步，定时推进先走了一步也不会被跳过。
        """
        rpc, player_id = "GmAdvanceTournamentStage", caller.player_id
        if not self.gm_enabled:
            logger.error("tournament %s refused player=%s: GM client RPCs are closed", rpc, player_id)
            return self._reply(rpc, ERR_FEATURE_UNAVAILABLE)
        found, code = await self._attempt(rpc, player_id, self.authority.current_season())
        if code:
            return self._reply(rpc, code)
        season, view = found
        if season.season_id != request.season_id or season.stage != request.expected_stage:
            return self._reply(rpc, ERR_MATCH_TOURNAMENT_STAGE_CLOSED, season=view)
        try:
            await self.authority.advance_season(self._stage_end_ms(season))
        except GamesInFlightError:
            return self._reply(rpc, ERR_MATCH_TOURNAMENT_MATCH_NOT_READY, season=view)
        except Exception:
            logger.error("tournament %s failed season=%s stage=%s", rpc, season.season_id, season.stage, exc_info=True)
            return self._reply(rpc, ERR_MATCH_INTERNAL, season=view)
        found, code = await self._attempt(rpc, player_id, self.authority.current_season())
        if code:
            return self._reply(rpc, code)
        after, view = found
        if (after.season_id, after.stage) == (season.season_id, season.stage):
            # 时钟已拨到阶段结束时刻却没走动：报内部错误，别让调用方以为推进了
            logger.error("tournament %s did not move season=%s stage=%s", rpc, season.season_id, season.stage)
            return self._reply(rpc, ERR_MATCH_INTERNAL, season=view)
        logger.info(
            "tournament %s player=%s season=%s stage=%s -> season=%s stage=%s",
            rpc, player_id, season.season_id, season.stage, after.season_id, after.stage,
        )
        return self._reply(rpc, season=view)

    @staticmethod
    def _stage_end_ms(season: SeasonRow) -> int:
        return {
            STAGE_REGISTRATION: season.qualifier_start_ms,
            STAGE_QUALIFIER: season.knockout_start_ms,
            STAGE_KNOCKOUT: season.settle_start_ms,
            STAGE_SETTLED: season.end_ms,
        }[season.stage]

    # -- 战果与驱动 ----------------------------------------------------------------------------------------

    async def apply_battle_result(self, event: Message) -> bool:
        """终局提交后当场落定一次，没落成的由结果发件箱反复补；重投返回 False。"""
        return await self.authority.apply_battle_result(event)

    async def run_tick(self) -> None:
        """驱动的一轮：推进阶段 → 释放卡住的就绪 → 开到点的下一局 → 撤离线队的单 → 整池配对。

        每一步出错只记日志、不挡后面的；已经转 READY 的即使同一步后来出错也照样开局。
        """
        async def step(name: str, work: Awaitable):
            try:
                return await work
            except GamesInFlightError:
                return None  # 还有对局在打，等它们落定再切阶段
            except Exception:
                logger.error("tournament driver step failed step=%s", name, exc_info=True)
                return None

        async def launch_all(specs: list[LaunchSpec] | None) -> None:
            for spec in specs or ():
                await step("launch", self.launch(spec))

        await step("season advance", self.authority.advance_season())
        await step("stale ready release", self.authority.release_stale_launches())
        await launch_all(await step("intermission", self.authority.take_due_intermissions()))
        await step("offline entry withdraw", self.authority.withdraw_offline_entries())
        for phase in (PHASE_QUALIFIER, PHASE_WARMUP):
            await launch_all(await step("entry pairing", self.authority.pair_entries(phase)))

    async def run_forever(self, stop: asyncio.Event) -> None:
        """平时只有一个副本在驱动；换手的瞬间两个一起跑也只成一次，每一步都在行锁下复核。"""
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=DRIVER_INTERVAL_SEC)
            except TimeoutError:
                try:
                    async with asyncio.timeout(DRIVER_TICK_TIMEOUT_SEC):
                        if owns(await self.store.owned_work(TOURNAMENT)):
                            await self.run_tick()
                except Exception:
                    logger.error("tournament driver tick failed", exc_info=True)
