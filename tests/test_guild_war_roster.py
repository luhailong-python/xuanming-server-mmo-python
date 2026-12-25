"""帮战的参战名单规则：谁能被点、双方各上哪几个人、这一局按什么算，谁能被发追杀令，以及向别的服务问的几件事。

纯函数那一半照 C++ 仓 `go/guild/internal/logic/war_roster_test.go` 写。标了 `war_case` 的走真正的开战、结算与发令流程，
还会在 `test_guild_sql_on_sqlite` 里换成真正的 SQL 语句再跑一遍。
"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from functools import partial
from types import SimpleNamespace
import uuid

from guild_war_harness import HOUR_MS, ZONE, WarHarness, war_case
from match_store_kit import BACKENDS, PROTOCOL, World, caller
import pytest
from test_direct_battles import match_service
from test_match_outbox import SECRET

from xuanming.grpc_runtime import sign_service_call
from xuanming.guild.errors import (
    ERR_GUILD_RANK_TOO_LOW,
    ERR_GUILD_WAR_BOUNTY_ALREADY_ACTIVE,
    ERR_GUILD_WAR_BOUNTY_INVALID_TARGET,
    ERR_GUILD_WAR_LEVEL_TOO_LOW,
    ERR_GUILD_WAR_SAFE_ZONE,
    ERR_GUILD_WAR_SAME_GUILD,
    ERR_GUILD_WAR_SELF_PEACE_MODE,
    ERR_GUILD_WAR_SERVICE_BUSY,
    ERR_GUILD_WAR_TARGET_IN_BATTLE,
    ERR_GUILD_WAR_TARGET_OFFLINE,
    ERR_GUILD_WAR_TARGET_PEACE_MODE,
    ERR_GUILD_WAR_TARGET_PROTECTED,
    ERR_GUILD_WAR_TEAM_INVALID,
    ERR_GUILD_WAR_TEAM_SIZE_EXCEEDS_ROAD_LIMIT,
    ERR_TEAM_NOT_LEADER,
    GuildWarRejectedError,
)
from xuanming.guild.model import (
    ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE,
    ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY,
    ACTIVITY_BATTLE_REJECT_MEMBER_OFFLINE,
    BATTLE_OUTCOME_SIDE_A_WIN,
    BATTLE_OUTCOME_SIDE_B_WIN,
)
from xuanming.guild.trials import MatchInternalClient, TrialMatchUnavailableError
from xuanming.guild.war_lookups import GrpcFriendRelations, PlayerLevels
from xuanming.guild.war_roster import (
    LevelGate,
    PlayerTeam,
    WarPlayer,
    WarRoster,
    bounty_grievance,
    bounty_target_tip,
    in_frozen_order,
    lost_battles,
    most_repeated_pairing,
    most_sieges_by_one_attacker,
    recent_enemies,
    resolve_war_roster,
    start_refusal,
    war_self_tip,
    war_target_tip,
)
from xuanming.guild.war_rows import WarBattleRow
from xuanming.guild.war_rules import (
    BATTLE_KIND_BOUNTY_HUNT,
    BATTLE_KIND_FIELD_ROAD,
    BOUNTY_TIER_NORMAL_SILVER,
    LEYLINE_SCENE_CONFIG_IDS,
    SAFE_ZONE_SCENE_CONFIG_ID,
    TARGET_KIND_BOUNTY,
    TARGET_KIND_FIELD_PLAYER,
    TARGET_KIND_LIVE_PLAYER,
    TARGET_KIND_QUICK_AUTO,
    BattleSummary,
)
from xuanming.guild.war_world import PlayerScene
from xuanming.login.caller_auth import SESSION_DETAIL
from xuanming.match.model import ACTIVITY_BATTLE_REJECT_INTERNAL, ACTIVITY_BATTLE_REJECT_INVALID_ARGUMENT
from xuanming.match.player_teams import read_player_teams
from xuanming.nodes.local_services import _LocalGrpcContext

NOW_MS = 1_700_000_000_000
OURS, THEIRS, THIRD = 10, 20, 30

FIELD, LIVE = TARGET_KIND_FIELD_PLAYER, TARGET_KIND_LIVE_PLAYER
BOUNTY, QUICK = TARGET_KIND_BOUNTY, TARGET_KIND_QUICK_AUTO

# 每一项只改一名够格的玩家身上的一处，几处一起改用 | 并起来。
PEACE = {"peace": True}
OPEN = {"open_challenge": True}
GUILDLESS = {"guild_id": 0}
OF_US = {"guild_id": OURS}
OF_THIRD = {"guild_id": THIRD}
OTHER_ZONE = {"same_zone": False}
LOW_LEVEL = {"level": LevelGate.TOO_LOW}
LEVEL_UNREAD = {"level": LevelGate.UNREAD}
OFFLINE = {"scene": PlayerScene()}
OTHER_CHANNEL = {"scene": PlayerScene(online=True, scene_id=501)}
IN_MAIN_CITY = {"scene": PlayerScene(online=True, scene_config_id=SAFE_ZONE_SCENE_CONFIG_ID, scene_id=500)}
ON_LEYLINE = {"leyline_id": 2}
PROTECTED = {"protect_until_ms": NOW_MS + 1}
FIGHTING = {"battle_id": 5001}


def fighter(guild_id: int, /, **changes) -> WarPlayer:
    """一名够等级、带着战意、站在普通野外的玩家，再按 `changes` 改几处。"""
    on_the_road = PlayerScene(online=True, scene_id=500)
    return replace(WarPlayer(guild_id=guild_id, same_zone=True, level=LevelGate.REACHED, scene=on_the_road), **changes)


# -- 谁能被点 ------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("kind", "mine", "his", "tip_id"),
    [
        (FIELD, {}, {}, 0),
        (FIELD, {}, OTHER_CHANNEL, ERR_GUILD_WAR_TARGET_OFFLINE),
        (FIELD, IN_MAIN_CITY, IN_MAIN_CITY, ERR_GUILD_WAR_SAFE_ZONE),
        (LIVE, {}, {}, ERR_GUILD_WAR_TARGET_OFFLINE),  # 站在身边也不行：他没挂牌
        (LIVE, {}, OPEN | OTHER_CHANNEL, 0),
        (LIVE, {}, OPEN | IN_MAIN_CITY, 0),
        (LIVE, {}, ON_LEYLINE | OTHER_CHANNEL, 0),
        (QUICK, {}, {}, ERR_GUILD_WAR_TARGET_OFFLINE),
        (BOUNTY, {}, {}, 0),  # 追到了身边
        (BOUNTY, {}, OTHER_CHANNEL, ERR_GUILD_WAR_TARGET_OFFLINE),
        (BOUNTY, {}, OPEN | OTHER_CHANNEL, 0),
        (BOUNTY, {}, OPEN | IN_MAIN_CITY, ERR_GUILD_WAR_SAFE_ZONE),
        (FIELD, {}, OF_US, ERR_GUILD_WAR_SAME_GUILD),
        (FIELD, {}, GUILDLESS, ERR_GUILD_WAR_TARGET_OFFLINE),
        (LIVE, {}, OPEN | OTHER_ZONE, ERR_GUILD_WAR_TARGET_OFFLINE),
        (FIELD, {}, LOW_LEVEL, ERR_GUILD_WAR_TARGET_OFFLINE),
        (FIELD, {}, LEVEL_UNREAD, ERR_GUILD_WAR_SERVICE_BUSY),
        (LIVE, {}, OPEN | OFFLINE, ERR_GUILD_WAR_TARGET_OFFLINE),
        (FIELD, {}, PEACE, ERR_GUILD_WAR_TARGET_PEACE_MODE),
        (LIVE, {}, OPEN | PROTECTED, ERR_GUILD_WAR_TARGET_PROTECTED),
        (FIELD, {}, FIGHTING, ERR_GUILD_WAR_TARGET_IN_BATTLE),
    ],
)
def test_who_can_be_picked_from_each_entrance(kind, mine, his, tip_id):
    assert war_target_tip(kind, fighter(OURS, **mine), fighter(THEIRS, **his), NOW_MS) == tip_id


@pytest.mark.parametrize(
    ("mine", "tip_id"),
    [
        ({}, 0),
        (PEACE, ERR_GUILD_WAR_SELF_PEACE_MODE),
        (LOW_LEVEL, ERR_GUILD_WAR_LEVEL_TOO_LOW),
        (LEVEL_UNREAD, ERR_GUILD_WAR_SERVICE_BUSY),
    ],
)
def test_who_may_start_a_fight(mine, tip_id):
    assert war_self_tip(fighter(OURS, **mine)) == tip_id


# -- 双方名单：1、2、3 是一队，11、12、13 是一队，1 号点 11 号 -------------------------------------------

BOTH_TEAMS = {1: PlayerTeam(1, (1, 2, 3)), 11: PlayerTeam(11, (12, 11, 13))}


def _resolve(kind, teams, changes):
    players = {player_id: fighter(OURS, **changes.get(player_id, {})) for player_id in (1, 2, 3)}
    players |= {player_id: fighter(THEIRS, **changes.get(player_id, {})) for player_id in (11, 12, 13)}
    return resolve_war_roster(kind, 1, 11, teams, players, NOW_MS)


@pytest.mark.parametrize(
    ("kind", "teams", "changes", "attackers", "defenders", "leyline_id"),
    [
        (FIELD, {}, {}, (1,), (11,), 0),
        (FIELD, BOTH_TEAMS, {}, (1, 2, 3), (11, 12, 13), 0),
        (FIELD, {}, {11: ON_LEYLINE}, (1,), (11,), 2),
        # 面板点人不要求队友在身边；对方没挂牌的队友没答应过被隔空拉走
        (LIVE, BOTH_TEAMS, {2: OTHER_CHANNEL, 11: OPEN}, (1, 2, 3), (11,), 0),
        (LIVE, BOTH_TEAMS, {11: OPEN, 12: OPEN}, (1, 2, 3), (11, 12), 0),
        # 灵脉图上不限人数差；第三个帮的队友不拉也不拦
        (FIELD, BOTH_TEAMS, {11: ON_LEYLINE, 12: OFFLINE, 13: OTHER_CHANNEL}, (1, 2, 3), (11,), 2),
        (FIELD, BOTH_TEAMS, {12: OF_THIRD}, (1, 2, 3), (11, 13), 0),
    ],
)
def test_everyone_who_fights_is_on_the_roster(kind, teams, changes, attackers, defenders, leyline_id):
    assert _resolve(kind, teams, changes) == WarRoster(attackers, defenders, THEIRS, kind == FIELD, leyline_id)


@pytest.mark.parametrize(
    ("kind", "teams", "changes", "refusal"),
    [
        (BOUNTY, {}, {11: ON_LEYLINE | PEACE}, (ERR_GUILD_WAR_TARGET_PEACE_MODE, 11, 0)),
        (FIELD, {}, {11: FIGHTING}, (ERR_GUILD_WAR_TARGET_IN_BATTLE, 11, 5001)),
        (FIELD, {1: PlayerTeam(2, (1, 2))}, {}, (ERR_TEAM_NOT_LEADER, 0, 0)),
        # 自己的队友
        (FIELD, BOTH_TEAMS, {3: OF_THIRD}, (ERR_GUILD_WAR_TEAM_INVALID, 3, 0)),
        (FIELD, BOTH_TEAMS, {2: PEACE}, (ERR_GUILD_WAR_TEAM_INVALID, 2, 0)),
        (FIELD, BOTH_TEAMS, {2: LOW_LEVEL}, (ERR_GUILD_WAR_TEAM_INVALID, 2, 0)),
        (FIELD, BOTH_TEAMS, {2: LEVEL_UNREAD}, (ERR_GUILD_WAR_SERVICE_BUSY, 0, 0)),
        (FIELD, BOTH_TEAMS, {2: OTHER_CHANNEL}, (ERR_GUILD_WAR_TEAM_INVALID, 2, 0)),
        # 对方和他在一块的队友
        (FIELD, BOTH_TEAMS, {12: GUILDLESS}, (ERR_GUILD_WAR_TEAM_INVALID, 12, 0)),
        (FIELD, BOTH_TEAMS, {13: OF_US}, (ERR_GUILD_WAR_TEAM_INVALID, 13, 0)),
        (FIELD, BOTH_TEAMS, {12: PROTECTED}, (ERR_GUILD_WAR_TARGET_PROTECTED, 12, 0)),
        (FIELD, BOTH_TEAMS, {13: FIGHTING}, (ERR_GUILD_WAR_TARGET_IN_BATTLE, 13, 5001)),
        # 离线的、不在身边的队友不拦着，也不算人数：剩下 3 打 1，普通野外最多多一个
        (
            FIELD, BOTH_TEAMS, {12: GUILDLESS | OFFLINE, 13: PEACE | OTHER_CHANNEL},
            (ERR_GUILD_WAR_TEAM_SIZE_EXCEEDS_ROAD_LIMIT, 0, 0),
        ),
    ],
)
def test_a_roster_that_does_not_fit_names_who_is_in_the_way(kind, teams, changes, refusal):
    with pytest.raises(GuildWarRejectedError) as refused:
        _resolve(kind, teams, changes)
    assert (refused.value.tip_id, refused.value.offender_player_id, refused.value.offender_battle_id) == refusal


@pytest.mark.parametrize(
    ("reject", "offender_id", "tip_id"),
    [
        (ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE, 11, ERR_GUILD_WAR_TARGET_IN_BATTLE),
        (ACTIVITY_BATTLE_REJECT_MEMBER_OFFLINE, 11, ERR_GUILD_WAR_TARGET_OFFLINE),
        (ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY, 11, ERR_GUILD_WAR_TARGET_OFFLINE),  # 对方在排别的队
        (ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY, 1, ERR_GUILD_WAR_SERVICE_BUSY),
        (ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE, 2, ERR_GUILD_WAR_TEAM_INVALID),  # 自己的队友出问题
        (ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY, 2, ERR_GUILD_WAR_TEAM_INVALID),
        (ACTIVITY_BATTLE_REJECT_INTERNAL, 0, ERR_GUILD_WAR_SERVICE_BUSY),
    ],
)
def test_a_match_refusal_blames_the_right_side(reject, offender_id, tip_id):
    reply = PROTOCOL.message(
        "match.StartGuildWarBattleResponse", reject=reject, offender_player_id=offender_id, offender_battle_id=9
    )
    refusal = start_refusal(reply, (1, 2))
    assert (refusal.tip_id, refusal.offender_player_id, refusal.offender_battle_id) == (tip_id, offender_id, 9)


# -- 谁能被发追杀令 --------------------------------------------------------------------------------------


def test_grievances_and_enemies_come_from_the_same_lost_battles():
    def battle(battle_id, attacker_guild, defender_guild, outcome, attackers, defenders):
        summary = BattleSummary(
            attacker_ids=attackers, defender_ids=defenders, attacker_names=("攻方首人",), defender_names=("守方首人",)
        )
        return WarBattleRow(
            battle_id=battle_id, attacker_guild_id=attacker_guild, defender_guild_id=defender_guild, outcome=outcome,
            summary_payload=summary.encode(),
        )

    a_win, b_win = BATTLE_OUTCOME_SIDE_A_WIN, BATTLE_OUTCOME_SIDE_B_WIN
    lost = lost_battles(
        [
            battle(1, THEIRS, OURS, a_win, (11, 12), (1,)),
            battle(2, OURS, THEIRS, b_win, (2,), (11,)),  # 又输给 11 号：仇敌录只留最近的那一局
            battle(3, THIRD, OURS, a_win, (21,), ()),  # 守旗阵被踢：没有在场的受害者
            battle(4, OURS, THEIRS, a_win, (1,), (13,)),  # 我们赢的
            battle(5, THEIRS, THIRD, a_win, (14,), (21,)),  # 与本帮无关
            battle(6, OURS, 0, b_win, (1,), ()),  # 输给灵脉守卫
        ],
        OURS,
    )
    assert [one.row.battle_id for one in lost] == [1, 2, 3, 6]
    for target_id, grievance in {
        11: (True, True), 12: (True, True), 21: (True, False), 13: (False, False), 14: (False, False)
    }.items():
        assert bounty_grievance(lost, target_id, 1) == grievance, target_id
    assert {
        enemy_id: (one.row.battle_id, one.winner.lead_name, one.winner.guild_id, one.loser.lead_id)
        for enemy_id, one in recent_enemies(lost).items()
    } == {11: (1, "攻方首人", THEIRS, 1), 21: (3, "攻方首人", THIRD, 0)}


@pytest.mark.parametrize(
    ("target", "tip_id"),
    [
        (fighter(THEIRS, **PEACE | OFFLINE), 0),  # 不在线、开着免战都不碍事，他总会再上线
        (fighter(OURS), ERR_GUILD_WAR_SAME_GUILD),
        (fighter(THEIRS, **LOW_LEVEL), ERR_GUILD_WAR_BOUNTY_INVALID_TARGET),
        (fighter(THEIRS, **OTHER_ZONE), ERR_GUILD_WAR_BOUNTY_INVALID_TARGET),
        (fighter(0), ERR_GUILD_WAR_BOUNTY_INVALID_TARGET),
        (fighter(THEIRS, **LEVEL_UNREAD), ERR_GUILD_WAR_SERVICE_BUSY),
    ],
)
def test_who_can_be_wanted(target, tip_id):
    assert bounty_target_tip(target, OURS) == tip_id


# -- 结算认首人、数交手 ----------------------------------------------------------------------------------


def test_the_frozen_order_decides_who_leads_a_side():
    assert in_frozen_order((3, 5, 7), (7, 3, 5)) == (7, 3, 5)  # 发起人角色号最大，照样排第一
    assert in_frozen_order((3, 5, 7), (7,)) == (7, 3, 5)  # 没冻结进名单的留在后面，次序不变
    assert in_frozen_order((3, 5), ()) == (3, 5)


def test_repeated_fights_are_counted_by_the_most_familiar_pair():
    def fight(attackers, defenders=()):
        return BattleSummary(attacker_ids=attackers, defender_ids=defenders)

    def met(*fights):
        return most_repeated_pairing(fights, (1, 2), (3, 4))

    assert met(fight((1,), (3,)), fight((3,), (1,))) == 2  # 谁攻谁守都算
    assert met(*[fight((1,), (3,))] * 2, *[fight((2,), (3,))] * 2) == 2  # 两对各两场，不是四场
    assert met(fight((1,), (9,)), fight((1, 2), (3, 4)), BattleSummary.decode(b"\xff")) == 1

    sieges = [fight((1,)), fight((1, 2)), fight((2, 9)), fight((9, 1)), fight((9,))]
    assert most_sieges_by_one_attacker(sieges, (1, 2)) == 3
    assert most_sieges_by_one_attacker(sieges, (4,)) == 0


# -- 向资料服、好友服问的两件事 ----------------------------------------------------------------------------


def test_a_level_that_could_not_be_read_is_neither_enough_nor_too_low():
    class Directory:
        def __init__(self) -> None:
            self.levels, self.asked, self.down = {1: 15, 2: 14}, [], False

        async def batch_get_player_display(self, player_ids):
            self.asked.append(list(player_ids))
            if self.down:
                raise ConnectionError("data service is down")
            return {pid: SimpleNamespace(level=self.levels[pid]) for pid in player_ids if pid in self.levels}

    async def run():
        directory, now = Directory(), [NOW_MS]
        levels = PlayerLevels(directory, 15, lambda: now[0])
        assert await levels.gates_of([1, 2, 3]) == {
            1: LevelGate.REACHED, 2: LevelGate.TOO_LOW, 3: LevelGate.UNREAD
        }
        directory.down = True
        assert await levels.gates_of([1, 2]) == {1: LevelGate.REACHED, 2: LevelGate.UNREAD}
        await levels.gates_of([1])
        assert directory.asked == [[1, 2, 3], [2]]  # 到过门槛的人一小时内不再问
        now[0] += HOUR_MS
        assert await levels.gates_of([1]) == {1: LevelGate.UNREAD}
        assert await PlayerLevels(None, 15, lambda: NOW_MS).gates_of([1]) == {1: LevelGate.UNREAD}

    asyncio.run(run())


def test_friendship_is_asked_of_the_friend_service_and_never_guessed():
    async def run():
        reply = {}

        async def call(path, body):
            request = PROTOCOL.parse("friendpb.BatchCheckSocialRelationsRequest", body)
            assert path == "/friendpb.ClientPlayerFriend/BatchCheckSocialRelations"
            assert (list(request.side_a_player_ids), list(request.side_b_player_ids)) == ([1], [2])
            return PROTOCOL.message("friendpb.BatchCheckSocialRelationsResponse", **reply).SerializeToString()

        relations = GrpcFriendRelations(PROTOCOL, call)
        for friends in (True, False):
            reply["all_are_friends"] = friends
            assert await relations.are_friends(1, 2) is friends
        reply["error_message"] = {"id": 1}  # 好友服自己没查成
        with pytest.raises(RuntimeError):
            await relations.are_friends(1, 2)

    asyncio.run(run())


# -- 真正的开战、结算与发令 ------------------------------------------------------------------------------


@war_case
async def test_a_team_leader_brings_everyone_and_leads_the_side(h):
    """队长发起就是两队人一起打。名单连同次序冻结进开战上下文，结算按它认首人，不是认角色号最小的那个。"""
    await h.guild("青云", 1, 2, 3)
    await h.guild("烈火", 11, 12, 13)
    h.team(3, 1, 2)
    h.team(13, 11, 12)
    battle_id = await h.attack(3, 13)
    request = h.match.requests[-1]
    for roster in (request, request.activity_context.guild_war):
        assert (list(roster.attacker_player_ids), list(roster.defender_player_ids)) == ([3, 1, 2], [13, 11, 12])

    # 终结连胜的悬赏只看守方首人，也只发给攻方首人
    await h.set_state(13, streak_count=5, streak_distinct_count=3)
    await h.set_state(11, streak_count=8, streak_distinct_count=8)
    await h.finish(battle_id)
    assert [h.purse.silver[player_id] for player_id in (1, 2, 3)] == [3_000, 3_000, 3_000 + 6_000]


@war_case
async def test_taking_turns_as_leader_does_not_reset_diminishing_returns(h):
    """递减按交手最多的那一对数：同样两队人换个队长再打，照样算打过一场。"""
    await h.guild("青云", 1, 2)
    await h.guild("烈火", 11, 12)
    h.team(1, 2)
    h.team(11, 12)
    first = await h.duel(1, 11)
    h.team(2, 1)
    h.team(12, 11)
    second = await h.duel(2, 12)
    assert (first.plan.diminish_percent, first.plan.repeat_opponent) == (100, False)
    assert (second.plan.diminish_percent, second.plan.repeat_opponent) == (50, True)


@war_case
async def test_a_teammates_other_fight_counts_towards_the_result_being_settled(h):
    """算好之后、提交之前，队友刚打完的另一局先落了库：要发现它，按打过一场重算递减。"""
    await h.guild("青云", 1, 2)
    await h.guild("烈火", 11, 12)
    h.team(1, 2)
    h.team(11, 12)
    together = await h.attack(1, 11)
    h.match.teams.clear()
    apart = await h.attack(2, 12)
    commit = h.store.run_credit_tx

    async def beaten_to_it(fn):
        h.store.run_credit_tx = commit
        assert await h.war.settle_battle_result(h.result(apart)) is not None
        return await commit(fn)

    h.store.run_credit_tx = beaten_to_it
    settled = await h.war.settle_battle_result(h.result(together))
    assert settled.plan.diminish_percent == 50


@war_case
async def test_a_start_that_is_turned_back_never_reaches_the_match_service(h):
    await h.guild("青云", 1, 2, 3)
    await h.guild("烈火", 11)
    h.levels[3] = h.war.rule.min_level - 1

    async def refusal(player_id: int) -> tuple[int, int]:
        reply = await h.call("start_battle", player_id, target_kind=FIELD, target_player_id=11)
        return reply.error_message.id, reply.offender_player_id

    h.match.teams_down = True  # 不知道谁和谁一队就不开局，免得把一队人拆开打
    assert await refusal(1) == (ERR_GUILD_WAR_SERVICE_BUSY, 0)
    h.match.teams_down = False
    assert await refusal(3) == (ERR_GUILD_WAR_LEVEL_TOO_LOW, 0)
    h.team(1, 2)
    await h.set_state(2, peace_mode=1)
    assert await refusal(1) == (ERR_GUILD_WAR_TEAM_INVALID, 2)
    h.team(2, 1)
    assert await refusal(1) == (ERR_TEAM_NOT_LEADER, 0)
    assert not h.match.requests


@war_case
async def test_a_leyline_in_another_zone_is_just_a_road(h):
    """两人在别区串门时站的是别区的灵脉：当普通野外打，也不算开着能隔空点的状态。"""
    await h.guild("青云", 1)
    await h.guild("烈火", 11)
    abroad = PlayerScene(True, LEYLINE_SCENE_CONFIG_IDS[2], 1, 700, ZONE + 1)
    h.world.scenes = {1: abroad, 11: abroad}
    start = partial(h.call, "start_battle", 1, target_player_id=11)
    assert (await start(target_kind=FIELD)).war_battle_kind == BATTLE_KIND_FIELD_ROAD
    assert (await start(target_kind=LIVE)).error_message.id == ERR_GUILD_WAR_TARGET_OFFLINE


@war_case
async def test_fighting_a_wanted_player_claims_the_bounty_from_any_entrance(h):
    await h.guild("青云", 1)
    await h.guild("烈火", 11)
    await h.guild("玄冥", 21)
    await h.lose_to(11, 1)
    await h.set_state(11, open_challenge=1)
    posted = await h.call("post_bounty", 1, target_player_id=11, tier=BOUNTY_TIER_NORMAL_SILVER)
    bounty_id = posted.bounty.bounty_id
    for attacker, kind, claimed in (
        (1, FIELD, (BATTLE_KIND_BOUNTY_HUNT, bounty_id)),
        (1, LIVE, (BATTLE_KIND_BOUNTY_HUNT, bounty_id)),
        (21, FIELD, (BATTLE_KIND_FIELD_ROAD, 0)),  # 没挂江湖榜的，别帮接不了
    ):
        started = await h.call("start_battle", attacker, target_kind=kind, target_player_id=11)
        war = h.match.requests[-1].activity_context.guild_war
        assert (started.war_battle_kind, war.bounty_id) == claimed
        assert war.war_battle_kind == started.war_battle_kind


@war_case
async def test_a_bounty_needs_a_fresh_grievance_and_no_friendship(h):
    """只能对近一天里打赢过本帮的人发，而且他不是好友、不是自己的小号；问不到就不许发。"""
    await h.guild("青云", 1, 2, 3)
    await h.guild("烈火", 11, 12, 13)
    h.levels |= {12: h.war.rule.min_level - 1, 13: None}

    async def refusal(issuer: int, target: int = 11) -> int:
        reply = await h.call("post_bounty", issuer, target_player_id=target, tier=BOUNTY_TIER_NORMAL_SILVER)
        return reply.error_message.id

    assert await refusal(2, 12) == ERR_GUILD_WAR_BOUNTY_INVALID_TARGET  # 没到参战门槛
    assert await refusal(2, 13) == ERR_GUILD_WAR_SERVICE_BUSY  # 等级没读到
    assert await refusal(2) == ERR_GUILD_WAR_BOUNTY_INVALID_TARGET  # 没赢过我们
    await h.lose_to(11, 2, ago_ms=25 * HOUR_MS)
    assert await refusal(2) == ERR_GUILD_WAR_BOUNTY_INVALID_TARGET  # 一天以前的不算
    await h.lose_to(11, 2)
    assert await refusal(3) == ERR_GUILD_RANK_TOO_LOW  # 不是受害者本人，又不到长老
    h.friends.append({2, 11})
    assert await refusal(2) == ERR_GUILD_WAR_BOUNTY_INVALID_TARGET
    h.friends_down = True
    assert await refusal(2) == ERR_GUILD_WAR_SERVICE_BUSY
    h.friends_down = False
    h.friends.clear()
    await h.fence(11, account="acc_2")
    assert await refusal(2) == ERR_GUILD_WAR_BOUNTY_INVALID_TARGET
    await h.fence(11, version=2)
    assert await refusal(2) == 0
    assert await refusal(1) == ERR_GUILD_WAR_BOUNTY_ALREADY_ACTIVE  # 帮主能替他发，但已经有一张了


@war_case
async def test_the_overview_offers_only_what_the_viewer_may_do(h):
    """仇敌录的按钮和发追杀令同一个口径。挂牌的人带着几个人，匹配服问不到就下发 0，不拦整页。"""
    await h.guild("青云", 1, 2, 3)
    await h.guild("烈火", 11, 12)
    await h.lose_to(11, 2)
    await h.lose_to(12, 3, ago_ms=25 * HOUR_MS)  # 过了一天就不记了
    await h.set_state(11, open_challenge=1)
    h.team(11, 12)

    async def enemies(player_id: int):
        return [
            (enemy.player_id, enemy.victim_player_id, enemy.can_post_bounty, enemy.blocked_tip_id)
            for enemy in (await h.call("get_overview", player_id)).enemies
        ]

    for player_id in (1, 2):  # 帮主，和受害者本人
        assert await enemies(player_id) == [(11, 2, True, 0)]
    assert await enemies(3) == [(11, 2, False, ERR_GUILD_RANK_TOO_LOW)]
    for teams_down, party_size in ((False, 2), (True, 0)):
        h.match.teams_down = teams_down
        (target,) = (await h.call("get_overview", 1)).live_targets
        assert (target.player_id, target.party_size) == (11, party_size)


# -- 要等协议同步的几条：C++ 那边提交、`tools/sync_from_cpp.py` 同步过来之前会红 -----------------------------


def test_the_frenzy_round_comes_from_the_rule_table():
    """战斗服只认上下文里的狂暴起算回合，0 = 本局不启用：这里漏填，帮战就没有狂暴。"""

    async def run():
        h = WarHarness()
        await h.guild("青云", 1)
        await h.guild("烈火", 11)
        h.war.rule = replace(h.war.rule, frenzy_start_round=9)
        await h.attack(1, 11)
        assert h.match.requests[-1].activity_context.guild_war.frenzy_start_round == 9

    asyncio.run(run())


def test_the_match_service_registers_the_team_lookup():
    """注册时先看描述符里有没有这个方法，协议同步之后由这条盯着它真的注册上了。"""
    assert "ReadPlayerTeams" in match_service(World("memory")).services()["match.MatchInternal"]


@pytest.mark.parametrize("backend", BACKENDS)
def test_the_guild_service_reads_teams_from_the_match_service(backend):
    """帮会服的真客户端问匹配服的真处理函数。没读成一律回拒绝码，不回空结果：那是「这些人都没组队」的意思。"""

    async def run():
        world = World(backend, guild_secret=SECRET)
        store, service = world.store, match_service(world)
        team = await store.create_team(caller(1), 1, str(uuid.uuid4()))
        await store.apply_join_team(caller(2), 1, 1, str(uuid.uuid4()), allow_cross_zone=True)
        await store.handle_application(caller(1), 2, True, team.team_id, str(uuid.uuid4()))
        path = "/match.MatchInternal/ReadPlayerTeams"

        async def call(called_path, body, **_):
            request = PROTOCOL.parse("match.ReadPlayerTeamsRequest", body)
            return (await read_player_teams(service, request, _LocalGrpcContext(), called_path)).SerializeToString()

        client = MatchInternalClient(PROTOCOL, call, SECRET, clock_ms=world.clock)
        both = PlayerTeam(1, (1, 2))
        assert await client.read_player_teams([1, 2, 3]) == {1: both, 2: both}
        assert await client.read_player_teams([]) == {}

        async def reject_of(player_ids, *, secret=SECRET, metadata=()) -> int:
            request = PROTOCOL.message("match.ReadPlayerTeamsRequest", player_ids=player_ids)
            sign_service_call(path, request, "guild", world.clock(), secret)
            return (await read_player_teams(service, request, _LocalGrpcContext(metadata), path)).reject

        assert await reject_of([1]) == 0
        assert await reject_of([1], secret=b"x" * 32) == ACTIVITY_BATTLE_REJECT_INTERNAL
        # 玩家经网关发来的
        assert await reject_of([1], metadata=((SESSION_DETAIL, b"x"),)) == ACTIVITY_BATTLE_REJECT_INTERNAL
        for player_ids in ((), (0, 1), range(1, 66)):
            assert await reject_of(player_ids) == ACTIVITY_BATTLE_REJECT_INVALID_ARGUMENT

        async def store_down(_work):
            raise ConnectionError("database is down")

        store.run_row_tx = store_down
        assert await reject_of([1]) == ACTIVITY_BATTLE_REJECT_INTERNAL
        with pytest.raises(TrialMatchUnavailableError):
            await client.read_player_teams([1])

    asyncio.run(run())
