"""帮战用例共用的台子：规则、存储、开战、结算和资产投递都走真代码，只把匹配服、场景与玩家资料换成替身。"""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import replace
import functools
from types import SimpleNamespace

from xuanming.data.asset_ledger import Outcome
from xuanming.guild.asset_loop import AssetCallResult, GuildAssetOpLoop
from xuanming.guild.model import BATTLE_OUTCOME_SIDE_A_WIN, BATTLE_OUTCOME_SIDE_B_WIN, GuildData, RoleOriginal
from xuanming.guild.store import MemoryGuildStore
from xuanming.guild.war import GuildWarManager
from xuanming.guild.war_roster import PlayerTeam
from xuanming.guild.war_rows import LEYLINE, PLAYER_STATE, WAR_BATTLE, PlayerStateRow, WarBattleRow
from xuanming.guild.war_rules import TARGET_KIND_FIELD_PLAYER, TARGET_KIND_LEYLINE_GARRISON, BattleSummary
from xuanming.guild.war_world import PlayerScene
from xuanming.protocol import Protocol

PROTOCOL = Protocol()
ZONE = 1
MINUTE_MS = 60_000
HOUR_MS = 60 * MINUTE_MS
# 整点，这一小时的金脉是 3 号；离下一次每日重置 13 小时、每周重置 61 小时。
START_MS = 1_800_000_000_000
WILD = PlayerScene(online=True, channel_no=1, scene_id=500)

_REQUESTS = {
    "set_stance": "SetGuildWarStanceRequest",
    "register_garrison": "RegisterGuildWarGarrisonRequest",
    "start_battle": "StartGuildWarBattleRequest",
    "claim_milestone": "ClaimGuildWarMilestoneRequest",
    "claim_dividend": "ClaimGuildWarDividendRequest",
    "post_bounty": "PostGuildWarBountyRequest",
    "track_bounty": "TrackGuildWarBountyRequest",
    "get_battle_result": "GetGuildWarBattleResultRequest",
    "inspect_field_targets": "InspectFieldWarTargetsRequest",
    "issue_feud": "IssueGuildWarFeudRequest",
    "respond_feud": "RespondGuildWarFeudRequest",
}


def war_case(scenario):
    """把「收一个台子的协程」变成不带参数的 pytest 用例；`test_guild_sql_on_sqlite` 会换上真 SQL 存储再跑一遍。"""

    def case():
        asyncio.run(scenario(WarHarness()))

    functools.update_wrapper(case, scenario)
    del case.__wrapped__  # 留着的话 pytest 会把 h 当成 fixture 去找
    case.is_war_case = True
    return case


def actor(player_id: int) -> RoleOriginal:
    return RoleOriginal(player_id, f"acc_{player_id}", 1)


def name_of(player_id: int) -> str:
    return f"侠客{player_id}"


def fence_state(
    player_id: int, *, account: str = "", removed: bool = False, frozen: bool = False, version: int = 1
):
    """一个角色的护栏状态：正常、已删除，或者正在冻结。版本号要比上一次大才会生效。"""
    return PROTOCOL.message(
        "rolefence.RoleFenceState",
        player_id=player_id,
        account="" if removed else account or f"acc_{player_id}",
        owner_revision=1,
        freeze_token=9 if frozen else 0,
        version=version,
        home_zone=ZONE,
    )


class FakeMatch:
    """匹配服：记下开局请求，同一请求号返回原来那一局；`refusal` 不为空时照它回。"""

    def __init__(self) -> None:
        self.requests = []
        self.battles = {}  # 战斗号 -> 开局请求
        self.refusal = {}
        self.teams = {}  # 玩家 -> 他的队伍，没组队的不在里面
        self.teams_down = False  # 查队伍报错

    async def read_player_teams(self, player_ids):
        if self.teams_down:
            raise ConnectionError("match is down")
        return {player_id: self.teams[player_id] for player_id in player_ids if player_id in self.teams}

    async def start_guild_war_battle(self, request):
        self.requests.append(request)
        if self.refusal:
            return PROTOCOL.message("match.StartGuildWarBattleResponse", **self.refusal)
        battle_id = next(
            (known for known, opened in self.battles.items() if opened.request_id == request.request_id),
            9_001 + len(self.battles),
        )
        self.battles.setdefault(battle_id, request)
        return PROTOCOL.message("match.StartGuildWarBattleResponse", battle_id=battle_id)


class FakeWorld:
    """场景：没有特别摆放的人都在同一张野外图上，没在战斗。"""

    def __init__(self) -> None:
        self.scenes = {}
        self.battle_ids = {}
        self.captures = []
        self.down = False  # 查位置报错

    async def player_scene(self, player_id, zone_id):
        if self.down:
            raise ConnectionError("redis is down")
        scene = self.scenes.get(player_id, WILD)
        return scene if scene.zone_id else replace(scene, zone_id=zone_id)

    async def battle_id_of(self, player_id):
        return self.battle_ids.get(player_id, 0)

    async def recommended_channel(self, zone_id, scene_config_id):
        return scene_config_id * 10, 2

    async def capture_garrison_snapshot(self, player_id):
        self.captures.append(player_id)
        return PROTOCOL.message(
            "CaptureGarrisonSnapshotResponse",
            snapshot={
                "player_id": player_id,
                "player_name": name_of(player_id),
                "level": 40,
                "pets": [{"pet_name": "灵狐", "pet_table_id": 6}],
            },
        )


class FakePurse:
    """场景资产通道：每条指令当场落定。`silver` 是各人净得的银两，`broke` 里的人扣款会被拒。"""

    def __init__(self) -> None:
        self.silver = Counter()
        self.items = Counter()  # (玩家, 物品)
        self.tx_types = Counter()  # (玩家, 流水类型)
        self.broke = set()

    async def do(self, rpc, op):
        if rpc == "debit" and op.player_id in self.broke:
            return AssetCallResult(outcome=int(Outcome.REJECTED), durable=True, sql_committed=True), None
        self.tx_types[op.player_id, op.tx_type] += 1
        for currency in op.bundle.currencies:
            self.silver[op.player_id] += currency.amount if rpc == "credit" else -currency.amount
        for item in op.bundle.items:
            self.items[op.player_id, item.config_id] += item.count
        return AssetCallResult(outcome=int(Outcome.APPLIED), durable=True, sql_committed=True), None


class RecordingNotifier:
    def __init__(self) -> None:
        self.changes = []  # (变更种类, 帮会, 发起人, 对象, 收件人)
        self.alerts = []  # (警报, 收件人)

    async def notify(self, kind, guild_id, actor_player_id, target_player_id, recipients):
        self.changes.append((kind, guild_id, actor_player_id, target_player_id, tuple(recipients)))

    async def notify_war_alert(self, alert, recipients):
        self.alerts.append((alert, tuple(recipients)))

    def sent(self, kind: int):
        """某一种警报，按推送先后。"""
        return [(alert, recipients) for alert, recipients in self.alerts if alert.kind == kind]


class WarHarness:
    def __init__(self) -> None:
        self.now_ms = START_MS
        self.offline = set()
        self.levels = {}  # 玩家 -> 等级，没提到的都够参战门槛，None = 没读到
        self.friends = []  # 互为好友的两人
        self.friends_down = False  # 查好友报错
        self.old_battles = 0
        self.match, self.world, self.purse, self.notifier = FakeMatch(), FakeWorld(), FakePurse(), RecordingNotifier()
        self.store = MemoryGuildStore(PROTOCOL, clock_ms=self.clock)
        self.war = GuildWarManager(
            PROTOCOL,
            self.store,
            player_names=self,
            online_resolver=self,
            world=self.world,
            match=self.match,
            player_displays=self,
            friends=self,
            asset_loop=GuildAssetOpLoop(PROTOCOL, self.store, self.purse, self.purse, clock_ms=self.clock),
            notifier=self.notifier,
            clock_ms=self.clock,
        )

    def clock(self) -> int:
        return self.now_ms

    async def batch_get_names(self, player_ids):
        return {player_id: name_of(player_id) for player_id in player_ids}

    async def batch_online(self, player_ids, *, strict=False):
        return {player_id: player_id not in self.offline for player_id in player_ids}

    async def batch_get_player_display(self, player_ids):
        levels = {player_id: self.levels.get(player_id, 60) for player_id in player_ids}
        return {player_id: SimpleNamespace(level=level) for player_id, level in levels.items() if level is not None}

    async def are_friends(self, player_id, other_id):
        if self.friends_down:
            raise ConnectionError("friend service is down")
        return {player_id, other_id} in self.friends

    # -- 摆局面 ----------------------------------------------------------------------------------------

    async def guild(self, name: str, leader: int, *members: int, funds: int = 0, zone_id: int = ZONE) -> int:
        """建帮、收人，返回帮会号。"""
        guild_id = (
            await self.store.create_guild(
                actor(leader), name=name, name_norm=name, zone_id=zone_id, now_ms=self.now_ms
            )
        ).guild_id
        for member in members:
            await self.store.apply_to_guild(actor(member), guild_id, zone_id, self.now_ms)
            await self.store.review_application(
                actor(leader),
                guild_id=guild_id,
                applicant_id=member,
                approve=True,
                applicant_zone=zone_id,
                now_ms=self.now_ms,
            )
        if funds:
            await self.store._run_tx(lambda tx: tx.credit_guild_funds(guild_id, funds))
        return guild_id

    async def put(self, table, row) -> None:
        """把一行直接摆成想要的样子。"""

        async def _op(tx):
            if not await tx.war_insert(table, row):
                await tx.war_update(table, row)

        await self.store._run_tx(_op)

    async def set_state(self, player_id: int, **columns) -> None:
        """改一个人的帮战状态，没提到的列保持原样。"""
        row = await self.row(PLAYER_STATE, player_id) or PlayerStateRow(player_id=player_id, zone_id=ZONE)
        await self.put(PLAYER_STATE, replace(row, **columns))

    async def set_leyline(self, leyline_id: int, **columns) -> None:
        await self.war.repo.zone_leylines(ZONE, self.now_ms)  # 本区三座灵脉的行由它建好
        await self.put(LEYLINE, replace(await self.row(LEYLINE, ZONE, leyline_id), **columns))

    async def fence(self, player_id: int, **state) -> None:
        """改一个角色的护栏副本。"""
        await self.store.apply_role_fence(fence_state(player_id, **state))

    def team(self, leader: int, *mates: int) -> None:
        """组一支队。"""
        members = (leader, *mates)
        self.match.teams |= dict.fromkeys(members, PlayerTeam(leader, members))

    async def lose_to(self, winner: int, *losers: int, ago_ms: int = HOUR_MS) -> None:
        """直接写一局早先的战报：`losers` 打过去，输给了 `winner`。有了这个过节才能对他发追杀令。"""
        self.old_battles += 1
        summary = BattleSummary(
            attacker_names=tuple(name_of(loser) for loser in losers),
            defender_names=(name_of(winner),),
            attacker_ids=losers,
            defender_ids=(winner,),
        )
        await self.put(
            WAR_BATTLE,
            WarBattleRow(
                battle_id=self.old_battles,
                zone_id=ZONE,
                attacker_guild_id=(await self.guild_of(losers[0])).guild_id,
                defender_guild_id=(await self.guild_of(winner)).guild_id,
                outcome=BATTLE_OUTCOME_SIDE_B_WIN,
                summary_payload=summary.encode(),
                finished_at_ms=self.now_ms - ago_ms,
            ),
        )

    # -- 玩家操作与对局 ---------------------------------------------------------------------------------

    async def call(self, handler: str, player_id: int, **request):
        """以玩家身份发一个帮战请求，返回回包。"""
        method = getattr(self.war, handler)
        if handler not in _REQUESTS:
            return await method(actor(player_id))
        return await method(actor(player_id), PROTOCOL.message("guildpb." + _REQUESTS[handler], **request))

    def result(self, battle_id: int, outcome: int = BATTLE_OUTCOME_SIDE_A_WIN, *, fled=(), idle=(), finished_ms=0):
        """战斗服报上来的整局结果。`idle` 里的人全程挂机，没有出过力。"""
        request = self.match.battles[battle_id]
        # 战斗服报上来的名单按角色号升序，不是开战时的次序
        sides = (tuple(sorted(request.attacker_player_ids)), tuple(sorted(request.defender_player_ids)))
        return PROTOCOL.message(
            "contracts.kafka.BattleResultEvent",
            battle_id=battle_id,
            match_mode=request.match_mode,
            battle_config_id=request.battle_config_id,
            outcome=outcome,
            teams=[{"team_index": index, "player_ids": ids} for index, ids in enumerate(sides) if ids],
            total_rounds=8,
            finished_at_ms=finished_ms or self.now_ms,
            activity_context=request.activity_context,
            fled_player_ids=fled,
            settlements=[
                {
                    "player_id": player_id,
                    "total_rounds": 8,
                    "manual_action_rounds": 0 if player_id in idle else 4,
                    "effective_combat_contribution": player_id not in idle,
                }
                for player_id in sides[0] + sides[1]
            ],
        )

    async def open_battle(self, attacker: int, **target) -> int:
        """开一局，返回战斗号。"""
        started = await self.call("start_battle", attacker, **target)
        assert not started.error_message.id, started
        return started.battle_id

    async def attack(self, attacker: int, defender: int) -> int:
        """在野外走到跟前点人开一局，返回战斗号。"""
        return await self.open_battle(attacker, target_kind=TARGET_KIND_FIELD_PLAYER, target_player_id=defender)

    async def finish(self, battle_id: int, outcome: int = BATTLE_OUTCOME_SIDE_A_WIN, **result):
        """结算一局，再把时钟拨过战后 10 秒保护期。"""
        settled = await self.war.settle_battle_result(self.result(battle_id, outcome, **result))
        self.now_ms += 11_000
        return settled

    async def duel(self, attacker: int, defender: int, outcome: int = BATTLE_OUTCOME_SIDE_A_WIN, **result):
        """在野外点人打一局并结算。"""
        return await self.finish(await self.attack(attacker, defender), outcome, **result)

    async def siege(self, attacker: int, leyline_id: int, outcome: int = BATTLE_OUTCOME_SIDE_A_WIN, **result):
        """打一次守旗阵并结算。"""
        battle_id = await self.open_battle(
            attacker, target_kind=TARGET_KIND_LEYLINE_GARRISON, leyline_id=leyline_id
        )
        return await self.finish(battle_id, outcome, **result)

    # -- 查结果 ----------------------------------------------------------------------------------------

    async def row(self, table, *key):
        return await self.store._run_tx(lambda tx: tx.war_get(table, *key), read_only=True)

    async def guild_of(self, player_id: int) -> GuildData:
        return await self.store.get_player_guild(player_id)

    async def contribution(self, player_id: int) -> int:
        """本人的可用帮贡。"""
        return (await self.guild_of(player_id)).member(player_id).contribution_balance

    async def funds(self, guild_id: int) -> int:
        return (await self.store.get_guild(guild_id)).funds
