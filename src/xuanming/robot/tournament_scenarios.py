"""群仙问道赛三个冒烟场景（对照 C++ ``robot/tournament_{registration,season,bracket}_smoke_scenario.go``）。

都用一组新账号：报名锁定后不能退队，固定账号第二次跑会撞「已在队里」。``login`` 建新连接并让账号入场；要求 gate、scene、match
都跑在 dev / test 档（GM 升等级、GM 推赛季阶段）。失败抛 ``RobotError``，开头是步骤名。
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from typing import Any

from google.protobuf.message import Message

from .client import BattleRobotClient, GateRobotClient, RobotError, RobotRpcError

Login = Callable[[str], Awaitable[GateRobotClient]]

_REGISTRATION, _QUALIFIER, _KNOCKOUT, _SETTLED = 1, 2, 3, 4
_TIP_STAGE_CLOSED, _TIP_MATCH_NOT_READY = 16038, 16049
_TIP_CHEER_COOLDOWN, _TIP_LEVEL_TOO_LOW, _TIP_MEMBER_NOT_READY = 16058, 16079, 4026
_TIER_CHAMPION, _TIER_RUNNER_UP, _TIER_TOP4, _TIER_TOP8, _TIER_CHEER, _TIER_THIRD, _TIER_PREDICTION = 1, 2, 3, 4, 7, 8, 9
_MATCH_WAITING, _MATCH_IN_BATTLE, _MATCH_BYE, _MATCH_INTERMISSION = 1, 3, 5, 7
_REQUEST_GAP_SEC = 0.4  # 锦标赛的消息号吃 gate 默认限流档（3 次 / 秒）
_LEVEL_PERSIST_BUDGET_SEC = 90.0  # match 看的是已落盘的等级
_RESULT_BUDGET_SEC = 40.0  # 一局记进战绩、赛季结算各等这么久
_BATTLE_BUDGET_SEC = 300.0
_HEARTBEAT_GAP_SEC = 4.0  # 战斗服 10 秒只应答 3 次心跳
_ONLINE_BEAT_SEC = 10.0
_MAX_GM_STEPS = 8  # 推一整圈是 4 步，定时推进可能抢先走掉几步


class _TournamentRun:
    """一次冒烟：登录与收尾、按账号限速发请求、GM 推进与升级、建队报名、成局与打完一局。"""

    def __init__(self, login: Login, account_prefix: str) -> None:
        self._login = login
        self.stamp = time.time_ns() // 1_000_000
        self._prefix = f"{account_prefix}{self.stamp}"
        self._clients: list[GateRobotClient] = []
        self._online: asyncio.Task | None = None

    async def __aenter__(self) -> _TournamentRun:
        self._online = asyncio.create_task(self._keep_online())
        return self

    async def __aexit__(self, *exc) -> None:
        self._online.cancel()
        for client in self._clients:
            with suppress(Exception):  # 收尾尽力而为，别盖住场景本身的失败
                await client.leave_game()
            await client.close()

    async def _keep_online(self) -> None:
        """没轮到的人也报心跳：大厅连接空闲久了会被断开，掉线的队员开不了战。"""
        while True:
            await asyncio.sleep(_ONLINE_BEAT_SEC)
            await asyncio.gather(*(client.heartbeat() for client in self._clients), return_exceptions=True)

    async def enter(self, count: int) -> list[GateRobotClient]:
        for _ in range(count):
            self._clients.append(await self._login(f"{self._prefix}{len(self._clients)}"))
        return self._clients[-count:]

    @staticmethod
    async def ask(client: GateRobotClient, method: str, service: str = "match.MatchService", **fields: Any) -> Message:
        """发一个请求并返回应答（业务码留给调用方看）；同一账号相邻请求隔开，免得撞限流。"""
        reply = await client.rpc(service, method, fields, timeout=15.0)
        await asyncio.sleep(_REQUEST_GAP_SEC)
        return reply

    async def expect(self, step: str, client: GateRobotClient, method: str, tip: int = 0, **fields: Any) -> Message:
        reply = await self.ask(client, method, **fields)
        _require(reply.error_message.id == tip, step, f"{method} returned tip={reply.error_message.id}, want {tip}")
        return reply

    async def season(self, step: str, client: GateRobotClient) -> Message:
        return (await self.expect(step, client, "GetTournamentOverview")).current_season

    async def advance(self, step: str, client: GateRobotClient, season: Message) -> Message:
        """用 GM 推一步。期望的阶段已被定时推进走过时回包带着当前赛季，只要确实前进了就照单采用。"""
        reply = await self.ask(client, "GmAdvanceTournamentStage", season_id=season.season_id, expected_stage=season.stage)
        now, tip = reply.season, reply.error_message.id
        moved = now.season_id and (now.season_id, now.stage) != (season.season_id, season.stage)
        _require(
            bool(moved) and tip in (0, _TIP_STAGE_CLOSED), step,
            f"GmAdvanceTournamentStage(season={season.season_id} stage={season.stage}) returned tip={tip}; "
            "match must run with MATCH_RUN_MODE=dev or test and no game may still be ready or in battle",
        )
        return now

    async def roll_to_registration(self, step: str, client: GateRobotClient, *, fresh: bool) -> Message:
        """推到报名期；``fresh`` 时一定推到下一个新赛季，那时一支队都没有。"""
        season = await self.season(step, client)
        started = season.season_id
        for _ in range(_MAX_GM_STEPS):
            if season.stage == _REGISTRATION and (not fresh or season.season_id > started):
                return season
            season = await self.advance(step, client, season)
        raise RobotError(f"{step}: season {season.season_id} is in stage {season.stage} after {_MAX_GM_STEPS} GM steps")

    async def raise_level(self, step: str, clients: Sequence[GateRobotClient], level: int) -> None:
        for client in clients:
            reply = await self.ask(client, "GmSetPlayerLevel", "SceneAttributeClientPlayer", level=level)
            _require(not reply.error_message.id, step, f"GmSetPlayerLevel returned tip={reply.error_message.id}")

    async def until_level_saved(self, step: str, client: GateRobotClient, method: str, **fields: Any) -> Message:
        """重发到不再回等级不足：等级不足时服务端什么都不写，重发是安全的。"""
        deadline = time.monotonic() + _LEVEL_PERSIST_BUDGET_SEC
        while True:
            reply = await self.ask(client, method, **fields)
            tip = reply.error_message.id
            if tip != _TIP_LEVEL_TOO_LOW:
                _require(tip == 0, step, f"{method} returned tip={tip}")
                return reply
            _require(time.monotonic() < deadline, step, "the raised level was not saved in time")
            await asyncio.sleep(1.0)

    async def build_squad(self, step: str, name: str, members: Sequence[GateRobotClient]) -> int:
        """建队、逐个邀请入队、全员排进首发、锁定报名。"""
        captain = members[0]
        squad_id = (await self.until_level_saved(step, captain, "CreateTournamentSquad", squad_name=name)).squad.squad_id
        for member in members[1:]:
            await self.expect(step, captain, "InviteTournamentMember", target_player_id=member.player_id)
            await self.until_level_saved(step, member, "RespondTournamentInvite", squad_id=squad_id, accept=True)
        starters = [member.player_id for member in members]
        lineup = await self.expect(step, captain, "UpdateTournamentLineup", starter_player_ids=starters)
        slots = {m.player_id: m.starter_slot for m in lineup.squad.members}
        _require(slots == {pid: i + 1 for i, pid in enumerate(starters)}, step, f"starter slots are {slots}")
        squad = (await self.expect(step, captain, "RegisterTournamentSquad")).squad
        _require(squad.state == 2 and squad.member_count == len(members), step, f"squad state={squad.state} after registration")
        return squad_id

    async def probe(self, clients: Sequence[GateRobotClient]) -> None:
        """match 要求网络探测时，成局读的是每名成员自己存在服务端的探测结果，发起之前全员都要探测过。"""
        for client in clients:
            try:
                plan = await self.ask(client, "GetNetworkProbePlan")
            except RobotRpcError:
                return  # 没配探测密钥的本地服不出计划；真要求探测的话，开局那一步会回「有人不能开战」
            if not plan.required:
                return
            receipts = []
            for target in plan.targets:
                async with BattleRobotClient(client.protocol) as battle:
                    await battle.connect(target.host, target.port)
                    receipts.append((await battle.probe_latency(target.grant)).signed_receipt)
            await self.expect("probe", client, "CommitNetworkProbe", plan_id=plan.plan_id, receipts=receipts)

    async def launch(self, step: str, match_id: int, sides: Sequence[Sequence[GateRobotClient]]) -> int:
        """两队队长先后按开始，返回战斗号。上一局的票还没放掉、成局失败时隔一会儿整轮重来。"""
        deadline = time.monotonic() + _RESULT_BUDGET_SEC
        while True:
            await self.probe([client for side in sides for client in side])
            for side in sides:
                reply = await self.ask(side[0], "StartTournamentMatch", match_id=match_id)
                if reply.error_message.id or reply.battle_id:
                    break
            if reply.battle_id:
                return reply.battle_id
            tip = reply.error_message.id
            _require(
                tip in (_TIP_MATCH_NOT_READY, _TIP_MEMBER_NOT_READY) and time.monotonic() < deadline, step,
                f"no battle formed for match_id={match_id}: tip={tip} state={reply.match.state}",
            )
            await asyncio.sleep(2.0)

    async def fight(self, step: str, battle_id: int, sides: Sequence[Sequence[GateRobotClient]]) -> None:
        """参战者各自直连、锁定战前变阵、开自动战斗，打到终局。"""
        fights = (
            asyncio.wait_for(self._fight_one(client, battle_id), _BATTLE_BUDGET_SEC) for side in sides for client in side
        )
        errors = [repr(result) for result in await asyncio.gather(*fights, return_exceptions=True) if result is not None]
        _require(not errors, step, f"battle {battle_id} was not fought to the end by everyone: {errors}")

    async def _fight_one(self, client: GateRobotClient, battle_id: int) -> None:
        ticket = (await self.expect("ticket", client, "RequestBattleTicket", battle_id=battle_id)).assignment
        async with BattleRobotClient(client.protocol) as battle:
            await battle.connect(ticket.host, ticket.port)
            await battle.enter_battle(ticket.token_payload, ticket.token_signature)
            # 开了技能禁选的赛事先进战前变阵期，那时自动战斗会被拒；全员锁定就提前开打
            await self._try_battle(battle, "UpdateBattlePrep", battle_id=battle_id, ready=True)
            while not await self._try_battle(battle, "SetAutoBattle", battle_id=battle_id, enabled=True):
                await asyncio.sleep(0.5)
            connected = asyncio.create_task(self._stay_connected(battle))
            try:
                while True:  # 终局由场景记完账再从大厅连接推来
                    push = await client.wait_push("BattleClientPlayerNotifyBattleEnd", timeout=_BATTLE_BUDGET_SEC)
                    if client.protocol.parse("BattleEndS2C", push.serialized_message).battle_id == battle_id:
                        return
            finally:
                connected.cancel()

    @staticmethod
    async def _stay_connected(battle: BattleRobotClient) -> None:
        """收走直连上的回合推送、按时报心跳，直到战斗服收掉这条连接。"""
        with suppress(RobotError, OSError):
            while True:
                await battle.heartbeat()
                battle.pushes.clear()
                await asyncio.sleep(_HEARTBEAT_GAP_SEC)

    @staticmethod
    async def _try_battle(battle: BattleRobotClient, method: str, **fields: Any) -> bool:
        try:
            return not (await battle.rpc("BattleClientPlayer", method, fields)).error_message.id
        except RobotRpcError:
            return False

    async def until(self, step: str, what: str, check: Callable[[], Awaitable[Any]], budget: float = _RESULT_BUDGET_SEC) -> Any:
        deadline = time.monotonic() + budget
        while True:
            found = await check()
            if found:
                return found
            _require(time.monotonic() < deadline, step, f"{what} did not happen in {budget:.0f}s")
            await asyncio.sleep(0.5)

    async def play_qualifier(self, step: str, sides: Sequence[Sequence[GateRobotClient]], played: int) -> int:
        """打一场海选，等它记进先手队的战绩。"""
        battle_id = await self.launch(step, 0, sides)
        await self.fight(step, battle_id, sides)

        async def recorded() -> bool:
            mine = (await self.expect(step, sides[0][0], "GetTournamentOverview")).my_squad
            return mine.qualifier_played >= played

        await self.until(step, f"recording battle {battle_id}", recorded)
        return battle_id

    async def claim(self, step: str, client: GateRobotClient, season_id: int, *tiers: int) -> None:
        """恰好领到这几档各一条；带附件的必须发成了邮件。"""
        rewards = (await self.expect(step, client, "ClaimTournamentReward", season_id=season_id)).claimed_rewards
        _require(sorted(r.tier_kind for r in rewards) == sorted(tiers), step, f"claimed tiers {[r.tier_kind for r in rewards]}, want {tiers}")
        for reward in rewards:
            mailed = reward.mail_id or not (reward.gold_amount or reward.items)
            _require(reward.season_id == season_id and reward.delivery_state == 2 and bool(mailed), step, f"reward not mailed: {reward}")

    async def check_predictions(self, step: str, fan: GateRobotClient, season_id: int, outcomes: dict[int, bool]) -> None:
        board = await self.expect(step, fan, "GetTournamentPredictionBoard", season_id=season_id)
        states = {p.match_id: p.result_state for p in board.my_predictions}
        want = {match_id: 1 if hit else 2 for match_id, hit in outcomes.items()}
        _require(states == want and board.my_hit_count == sum(outcomes.values()), step, f"prediction states {states}, want {want}")


def _require(condition: bool, step: str, reason: str) -> None:
    if not condition:
        raise RobotError(f"{step}: {reason}")


async def run_tournament_registration_smoke(login: Login) -> str:
    """报名期的写路径：建队、邀请、入队、排阵、锁定报名，并验证建队与接受邀请两道参赛等级关。"""
    async with _TournamentRun(login, "robot_95") as run:
        (captain,) = await run.enter(1)
        season = await run.roll_to_registration("T1-registration", captain, fresh=False)
        level, team_size = season.min_level, season.battle_team_size
        members = await run.enter(team_size - 1)
        (newcomer,) = await run.enter(1)
        name = f"冒烟{run.stamp % 10_000_000_000}"
        if level > 1:
            await run.expect("T3-low-level-create", newcomer, "CreateTournamentSquad", tip=_TIP_LEVEL_TOO_LOW, squad_name=name)
            await run.raise_level("T4-gm-level", [captain, *members], level)
        created = await run.until_level_saved("T5-create", captain, "CreateTournamentSquad", squad_name=name)
        squad_id = created.squad.squad_id
        _require(
            bool(squad_id) and created.squad.state == 1 and created.squad.captain_player_id == captain.player_id,
            "T5-create", f"unexpected new squad: {created.squad}",
        )
        if level > 1:
            await run.expect("T6-low-level-invite", captain, "InviteTournamentMember", target_player_id=newcomer.player_id)
            await run.expect(
                "T6-low-level-accept", newcomer, "RespondTournamentInvite", tip=_TIP_LEVEL_TOO_LOW, squad_id=squad_id, accept=True
            )
        for joined, member in enumerate(members, start=2):
            await run.expect("T7-invite", captain, "InviteTournamentMember", target_player_id=member.player_id)
            reply = await run.until_level_saved(
                "T7-accept", member, "RespondTournamentInvite", squad_id=squad_id, accept=True
            )
            _require(reply.squad.member_count == joined, "T7-accept", f"member_count={reply.squad.member_count}, want {joined}")
        starters = [client.player_id for client in (captain, *members)]
        await run.expect("T8-lineup", captain, "UpdateTournamentLineup", starter_player_ids=starters)
        await run.expect("T9-register", captain, "RegisterTournamentSquad")
        mine = (await run.expect("T10-overview", captain, "GetTournamentOverview")).my_squad
        _require(
            (mine.squad_id, mine.state, mine.member_count) == (squad_id, 2, team_size), "T10-overview", f"my squad is {mine}"
        )
        other = await run.expect("T10-overview", newcomer, "GetTournamentOverview")
        _require(not other.HasField("my_squad"), "T10-overview", "the newcomer must not be in a squad")
        return f"squad_id={squad_id} season={season.season_id} members={team_size}"


async def run_tournament_season_smoke(login: Login) -> str:
    """报名之后的整季：海选、BO3 决赛（第二局由换阵到点自动开）、结算、领奖、下一季报名。战斗真打。"""
    async with _TournamentRun(login, "robot_96") as run:
        (fan,) = await run.enter(1)
        season = await run.roll_to_registration("S1-roll", fan, fresh=True)
        season_id, team_size = season.season_id, season.battle_team_size
        fighters = await run.enter(2 * team_size)
        sides = (fighters[:team_size], fighters[team_size:])
        await run.raise_level("S3-gm-level", fighters, season.min_level)
        suffix = run.stamp % 1_000_000_000
        squads = [
            await run.build_squad(f"S4-squad-{stem}", f"问道{stem}{suffix}", side) for stem, side in zip("甲乙", sides)
        ]
        _require(season.cheer_window_open, "S5-cheer", "cheering must be open during registration")
        await run.expect("S5-cheer", fan, "CheerTournamentSquad", squad_id=squads[0])

        season = await run.advance("S6-qualifier", fan, season)
        for played in range(1, season.participation_min_matches + 1):
            await run.play_qualifier(f"S7-qualifier-{played}", sides, played)

        season = await run.advance("S8-knockout", fan, season)
        _require(
            season.stage == _KNOCKOUT and season.knockout_team_count == 2 and season.cheer_window_open, "S8-knockout",
            f"stage={season.stage} teams={season.knockout_team_count} cheer_window_open={season.cheer_window_open}",
        )
        final = (await run.expect("S8-knockout", sides[0][0], "GetTournamentOverview")).my_active_match
        await run.expect("S9-predict", fan, "PredictTournamentMatch", match_id=final.match_id, predicted_squad_id=squads[0])

        async def active() -> Message:
            return (await run.expect("S10-final", sides[0][0], "GetTournamentOverview")).my_active_match

        async def auto_launched() -> int:
            current = await active()
            return current.battle_id if current.match_id == final.match_id and current.state == _MATCH_IN_BATTLE else 0

        games = 0
        for game in range(1, final.best_of + 1):
            step = f"S10-final-game-{game}"
            if game == 2:  # 谁都不点，等换阵到点由赛季驱动自动开
                await run.probe(fighters)
                current = await active()
                budget = max(0, current.intermission_deadline_ms - time.time_ns() // 1_000_000) / 1000 + 60
                battle_id = await run.until(step, "the automatic start of the next game", auto_launched, budget)
            else:
                battle_id = await run.launch(step, final.match_id, sides)
            if game == 1:
                await _spectate(run, fan, battle_id)
            await run.fight(step, battle_id, sides)
            games = game

            async def recorded(game=game) -> str:
                current = await active()
                if current.match_id != final.match_id:
                    return "decided"
                between = current.state == _MATCH_INTERMISSION and current.current_game_index == game + 1
                return "next" if between else ""

            if await run.until(step, f"recording battle {battle_id}", recorded) == "decided":
                break
        else:
            raise RobotError(f"S10-final: match {final.match_id} is not decided after {games} games")
        _require(not (await run.season("S10-final", fan)).cheer_window_open, "S10-final", "cheering must close once the final started")

        async def settled() -> Message | None:
            now = await run.season("S11-settle", fan)
            return now if now.stage == _SETTLED else None

        season = await run.until("S11-settle", "settling the season", settled)
        champion = season.champion_squad_id
        _require(season.season_id == season_id and champion in squads, "S11-settle", f"champion squad is {champion}")
        for squad_id, side in zip(squads, sides):
            tier = _TIER_CHAMPION if squad_id == champion else _TIER_RUNNER_UP
            for client in side:
                await run.claim("S12-claim", client, season_id, tier)
        await run.claim("S12-claim", fan, season_id, _TIER_CHEER)
        await run.check_predictions("S13-prediction-board", fan, season_id, {final.match_id: champion == squads[0]})
        after = await run.advance("S14-next-season", fan, season)
        _require((after.season_id, after.stage) == (season_id + 1, _REGISTRATION), "S14-next-season", f"season is {after.season_id}")
        return f"season={season_id} champion_squad={champion} final_games={games} next_season={after.season_id}"


async def _spectate(run: _TournamentRun, fan: GateRobotClient, battle_id: int) -> None:
    """观众在还没打完的局里喝一次彩、说一句话，再各拉一次；冷却里的第二次喝彩被拒、不计数。"""
    step = "S10-spectate"
    sent = await run.expect(step, fan, "SendTournamentSpectateCheer", battle_id=battle_id, phrase_id=1, side=0)
    await run.expect(step, fan, "SendTournamentSpectateCheer", tip=_TIP_CHEER_COOLDOWN, battle_id=battle_id, phrase_id=1, side=0)
    pulled = await run.expect(step, fan, "GetTournamentSpectateCheer", battle_id=battle_id)
    counts = (sent.count_a, len(sent.recent_cheers), pulled.count_a, len(pulled.recent_cheers))
    _require(counts == (1, 1, 1, 1), step, f"cheer counts are {counts}, want 1 everywhere")
    said = await run.expect(step, fan, "SendBattleSpectateChat", battle_id=battle_id, content="甲队加油")
    heard = await run.expect(step, fan, "PullBattleSpectateChat", battle_id=battle_id)
    _require([m.seq for m in heard.messages] == [said.message.seq], step, f"heard {len(heard.messages)} chat messages, want 1")


async def run_tournament_bracket_smoke(login: Login) -> str:
    """5 支队的 8 强对阵树：海选真打，淘汰赛一局不打，全部到期裁决；名次、奖励档、竞猜都能事先断言。"""
    async with _TournamentRun(login, "robot_97") as run:
        (fan,) = await run.enter(1)
        season = await run.roll_to_registration("B1-roll", fan, fresh=True)
        season_id, team_size = season.season_id, season.battle_team_size
        fighters = await run.enter(5 * team_size)
        sides = [fighters[i * team_size : (i + 1) * team_size] for i in range(5)]
        await run.raise_level("B3-gm-level", fighters, season.min_level)
        suffix = run.stamp % 1_000_000_000
        members = {
            await run.build_squad(f"B4-squad-{stem}", f"对阵{stem}{suffix}", side): side for stem, side in zip("甲乙丙丁戊", sides)
        }
        season = await run.advance("B5-qualifier", fan, season)
        played = [0] * 5
        for first in range(5):  # 打一个环：每队恰好 2 场，每对只交手一场
            second = (first + 1) % 5
            played[first] += 1
            played[second] += 1
            await run.play_qualifier(f"B6-qualifier-{first}{second}", (sides[first], sides[second]), played[first])

        season = await run.advance("B7-knockout", fan, season)
        seeded = await run.expect("B7-knockout", fan, "ListTournamentStandings", season_id=season_id, page=1)
        by_seed = [s.squad_id for s in sorted(seeded.standings, key=lambda s: s.seed_rank)]
        _require(
            season.knockout_team_count == 8 and set(by_seed) == set(members) and len(by_seed) == 5, "B7-knockout",
            f"bracket of {season.knockout_team_count} with seeds {by_seed}",
        )
        one, two, three, four, five = by_seed
        layout = [
            (m.round_index, m.slot_index, m.squad_a_id, m.squad_b_id, m.state, m.is_third_place) for m in seeded.knockout_bracket
        ]
        want = [
            (1, 0, one, 0, _MATCH_BYE, False), (1, 1, four, five, _MATCH_WAITING, False), (1, 2, two, 0, _MATCH_BYE, False),
            (1, 3, three, 0, _MATCH_BYE, False), (2, 0, one, 0, _MATCH_WAITING, False), (2, 1, two, three, _MATCH_WAITING, False),
            (3, 0, 0, 0, _MATCH_WAITING, False), (3, 1, 0, 0, _MATCH_WAITING, True),
        ]
        _require(layout == want, "B7-knockout", f"bracket layout is {layout}, want {want}")
        quarter_final, second_semi_final = seeded.knockout_bracket[1].match_id, seeded.knockout_bracket[5].match_id

        await run.expect("B8-cheer", fan, "CheerTournamentSquad", squad_id=one)
        for match_id, pick in ((quarter_final, five), (second_semi_final, two)):
            await run.expect("B8-predict", fan, "PredictTournamentMatch", match_id=match_id, predicted_squad_id=pick)
        await run.probe(members[five])
        ready = await run.expect("B9-ready", members[five][0], "StartTournamentMatch", match_id=quarter_final)
        _require(
            not ready.battle_id and ready.match.ready_b and not ready.match.ready_a, "B9-ready",
            f"after seed 5 readied: battle_id={ready.battle_id} ready={ready.match.ready_a},{ready.match.ready_b}",
        )

        season = await run.advance("B10-settle", fan, season)
        final = await run.expect("B10-settle", fan, "ListTournamentStandings", season_id=season_id, page=1)
        ranks = [(s.squad_id, s.final_rank) for s in final.standings]
        _require(
            season.stage == _SETTLED and ranks == [(one, 1), (two, 2), (three, 3), (five, 4), (four, 5)], "B10-settle",
            f"stage={season.stage} final ranks {ranks}; seeds {by_seed} should end 1, 2, 3, 5, 4",
        )
        _require(
            (season.champion_squad_id, season.third_place_squad_id) == (one, three), "B10-settle",
            f"champion={season.champion_squad_id} third={season.third_place_squad_id}",
        )
        for squad_id, tier in zip(by_seed, (_TIER_CHAMPION, _TIER_RUNNER_UP, _TIER_THIRD, _TIER_TOP8, _TIER_TOP4)):
            for client in members[squad_id]:
                await run.claim("B11-claim", client, season_id, tier)
        await run.claim("B11-claim", fan, season_id, _TIER_CHEER, _TIER_PREDICTION)
        await run.check_predictions("B12-prediction-board", fan, season_id, {quarter_final: True, second_semi_final: True})
        after = await run.advance("B13-next-season", fan, season)
        _require((after.season_id, after.stage) == (season_id + 1, _REGISTRATION), "B13-next-season", f"season is {after.season_id}")
        return f"season={season_id} champion_squad={one} qualifier_battles=5 bracket=8 next_season={after.season_id}"


TOURNAMENT_SMOKES: dict[str, Callable[[Login], Awaitable[str]]] = {
    "tournament-registration-smoke": run_tournament_registration_smoke,
    "tournament-season-smoke": run_tournament_season_smoke,
    "tournament-bracket-smoke": run_tournament_bracket_smoke,
}
