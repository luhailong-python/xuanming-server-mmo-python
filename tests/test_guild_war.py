"""全天帮战：奖励与旗势规则、开战挑对手、结算入账、领奖、追杀令、约战与后台收尾。

标了 `war_case` 的用例还会在 `test_guild_sql_on_sqlite` 里换成真正的 SQL 语句再跑一遍。
"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from functools import partial

from guild_war_harness import HOUR_MS, MINUTE_MS, PROTOCOL, START_MS, ZONE, actor, fence_state, name_of, war_case
import pytest

from xuanming.guild.asset_loop import SceneTarget
from xuanming.guild.errors import (
    ERR_GUILD_BUSY_RETRY,
    ERR_GUILD_CANNOT_TARGET_SELF,
    ERR_GUILD_FUNDS_INSUFFICIENT,
    ERR_GUILD_NOT_IN_GUILD,
    ERR_GUILD_RANK_TOO_LOW,
    ERR_GUILD_WAR_BOUNTY_ALREADY_ACTIVE,
    ERR_GUILD_WAR_BOUNTY_LIMIT,
    ERR_GUILD_WAR_BOUNTY_NOT_FOUND,
    ERR_GUILD_WAR_DIVIDEND_EMPTY,
    ERR_GUILD_WAR_FEUD_ALREADY_ACTIVE,
    ERR_GUILD_WAR_FEUD_COOLDOWN,
    ERR_GUILD_WAR_FEUD_INVALID_TARGET,
    ERR_GUILD_WAR_FEUD_NOT_FOUND,
    ERR_GUILD_WAR_GARRISON_COOLDOWN,
    ERR_GUILD_WAR_GARRISON_FULL,
    ERR_GUILD_WAR_LEYLINE_NOT_FOUND,
    ERR_GUILD_WAR_MILESTONE_CLAIMED,
    ERR_GUILD_WAR_MILESTONE_LOCKED,
    ERR_GUILD_WAR_PEACE_COOLDOWN,
    ERR_GUILD_WAR_SAFE_ZONE,
    ERR_GUILD_WAR_SAME_GUILD,
    ERR_GUILD_WAR_SELF_PEACE_MODE,
    ERR_GUILD_WAR_SERVICE_BUSY,
    ERR_GUILD_WAR_TARGET_IN_BATTLE,
    ERR_GUILD_WAR_TARGET_OFFLINE,
    ERR_GUILD_WAR_TARGET_PEACE_MODE,
    ERR_GUILD_WAR_TARGET_PROTECTED,
    ERR_GUILD_WAR_TRACK_COOLDOWN,
    ERR_SERVICE_UNAVAILABLE,
    GuildWarRejectedError,
)
from xuanming.guild.model import (
    ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE,
    ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY,
    ACTIVITY_BATTLE_REJECT_MEMBER_OFFLINE,
    BATTLE_ACTIVITY_KIND_GUILD_WAR,
    BATTLE_OUTCOME_DRAW,
    BATTLE_OUTCOME_SIDE_B_WIN,
    COUNTER_KIND_WAR_BOUNTY_PAYOUT,
    MATCH_MODE_GUILD_WAR_PVP,
    MATCH_MODE_GUILD_WAR_SIEGE,
    MATCH_MODE_JIANGHU_DUEL,
    ORDER_STATUS_APPLIED,
    ROLE_BLOCKER_WAR_CREDIT_OWED,
    TX_GUILD_BOUNTY_PAYOUT,
    TX_GUILD_BOUNTY_REFUND,
    TX_GUILD_WAR_REWARD,
    MergedZones,
    day_key,
    week_key,
)
from xuanming.guild.service import (
    CHANGE_DELIVERY_DONE,
    CHANGE_WAR_BOUNTY_ESCROW_FAILED,
    CHANGE_WAR_UPDATED,
    GuildService,
)
from xuanming.guild.war_repo import WAR_COUNTER_REF_ID
from xuanming.guild.war_rows import (
    BOUNTY,
    FEUD,
    GARRISON,
    LEYLINE,
    PLAYER_STATE,
    WAR_BATTLE,
    WEEKLY_PROGRESS,
    FeudRow,
    LeylineRow,
    PlayerStateRow,
    WeeklyProgressRow,
)
from xuanming.guild.war_rules import (
    ALERT_BOUNTY_RESOLVED,
    ALERT_FEUD_CHALLENGE,
    ALERT_FEUD_ENDED,
    ALERT_LEYLINE_CAPTURED,
    ALERT_LEYLINE_RETURNED_UNOWNED,
    ALERT_LEYLINE_UNDER_SIEGE,
    ALERT_PURSUER_ENTERED_MAP,
    ALERT_STREAK_BOUNTY,
    BANNER_BREAK_BONUS,
    BATTLE_KIND_FIELD_ROAD,
    BATTLE_KIND_GARRISON_SIEGE,
    BATTLE_KIND_LEYLINE_PVP,
    BATTLE_KIND_PANEL_PVP,
    BOUNTY_STATUS_ACTIVE,
    BOUNTY_STATUS_COMPLETED,
    BOUNTY_STATUS_ESCROW_FAILED,
    BOUNTY_STATUS_TORN_BY_TARGET,
    BOUNTY_TIER_GUILD_PUBLIC,
    BOUNTY_TIER_NORMAL_SILVER,
    FEUD_SETTLE_GRACE_SEC,
    FEUD_STATUS_ACTIVE,
    FEUD_STATUS_EXPIRED,
    FEUD_STATUS_FINISHED,
    LEYLINE_SCENE_CONFIG_IDS,
    NO_REWARD,
    RESULT_REPLAY_WINDOW_MS,
    SAFE_ZONE_SCENE_CONFIG_ID,
    SETTLED_ROW_RETENTION_MS,
    TARGET_KIND_BOUNTY,
    TARGET_KIND_FIELD_PLAYER,
    TARGET_KIND_LEYLINE_GARRISON,
    TARGET_KIND_LIVE_PLAYER,
    TARGET_KIND_QUICK_AUTO,
    WAR_BOUNTY_TERMINAL_RETENTION_MS,
    accrue_dividend,
    apply_banner_impact,
    claimable_dividend_shares,
    current_player_state,
    diminish_percent_for_count,
    earns_base_reward,
    gold_leyline_for,
    load_guild_war_tables,
    scale_reward,
    side_base_reward,
    siege_diminish_percent,
    streak_alert,
    with_weekly_mvp,
)
from xuanming.guild.war_world import ClusterWarWorld, PlayerScene

RULE, _ = load_guild_war_tables()

GARRISON_REGISTER, GARRISON_WITHDRAW, GARRISON_PROMOTE = 1, 2, 3


# -- 规则 ----------------------------------------------------------------------------------------------


def test_rewards_diminish_against_the_same_target_and_round_down_at_each_step():
    assert [diminish_percent_for_count(n) for n in range(5)] == [100, 50, 20, 0, 0]
    assert [diminish_percent_for_count(n, feud_active=True) for n in range(5)] == [100, 100, 100, 20, 0]
    assert [siege_diminish_percent(n) for n in range(5, 10)] == [100, 50, 20, 0, 0]
    # 35 减半是 17，乘金脉 1.5 倍是 25，再加宿敌 20% 是 30
    assert scale_reward(35, 50, gold_bps=15_000, rival_bps=2_000) == 30


def test_a_feud_bonus_replaces_the_rival_bonus():
    win = partial(side_base_reward, RULE, BATTLE_KIND_PANEL_PVP, won=True, diminish_percent=100, gold_leyline=False)
    assert win(rival=False, feud=False).silver == 3_000
    assert win(rival=True, feud=False).silver == 3_600
    assert win(rival=True, feud=True).silver == 3_750


@pytest.mark.parametrize(
    ("rounds", "manual_rounds", "contributed", "earns"),
    [(3, 2, True, True), (2, 2, True, False), (3, 1, True, False), (3, 2, False, False)],
)
def test_a_lost_fight_pays_only_those_who_really_fought(rounds, manual_rounds, contributed, earns):
    settlement = PROTOCOL.message(
        "BattleSettlementData",
        total_rounds=rounds,
        manual_action_rounds=manual_rounds,
        effective_combat_contribution=contributed,
    )
    assert earns_base_reward(won=False, fled=False, settlement=settlement) is earns
    assert earns_base_reward(won=True, fled=False, settlement=settlement)
    assert not earns_base_reward(won=True, fled=True, settlement=settlement)


def _banner_after(row: LeylineRow, **facts):
    usual = dict(
        attacker_guild_id=7,
        attacker_owns_other=False,
        attacker_guild_gone=False,
        attacker_won=True,
        live_pvp=True,
        gold_leyline=False,
        now_ms=START_MS,
    )
    return apply_banner_impact(RULE, row, **{**usual, **facts})


def test_the_banner_moves_with_the_result():
    row = LeylineRow(ZONE, 1, owner_guild_id=8, banner_hp=500)
    assert _banner_after(row).hp_after == 500 - RULE.pvp_win_banner_damage
    assert _banner_after(row, gold_leyline=True).hp_after == 500 - RULE.pvp_win_banner_damage * 3 // 2
    assert _banner_after(row, live_pvp=False).hp_after == 500 - RULE.siege_win_banner_damage
    assert _banner_after(row, attacker_won=False).hp_after == 500 + RULE.pvp_defend_banner_heal
    # 守旗快照守住了不回旗势；回旗势封顶；护盾里怎么打都不动
    assert _banner_after(row, attacker_won=False, live_pvp=False).hp_after == 500
    nearly_full = replace(row, banner_hp=RULE.leyline_max_banner_hp - 1)
    assert _banner_after(nearly_full, attacker_won=False).hp_after == RULE.leyline_max_banner_hp
    assert _banner_after(replace(row, shield_until_ms=START_MS + 1)).hp_after == 500


def test_an_emptied_banner_is_captured_or_returns_unowned():
    row = LeylineRow(ZONE, 1, owner_guild_id=8, banner_hp=10)
    captured = _banner_after(row)
    assert (captured.owner_after, captured.hp_after) == (7, RULE.leyline_capture_init_hp)
    assert captured.shield_until_after == START_MS + RULE.leyline_shield_sec * 1000
    assert captured.break_bonus == BANNER_BREAK_BONUS
    # 已经占着别座，或者攻方帮打到一半解散了，就只能让它回归无主
    for blocked in ({"attacker_owns_other": True}, {"attacker_guild_gone": True}):
        freed = _banner_after(row, **blocked)
        assert (freed.owner_after, freed.hp_after, freed.shield_until_after) == (0, RULE.leyline_capture_init_hp, 0)
    # 无主的旗打空没有首功，否则占着别座的帮能反复刷
    assert _banner_after(replace(row, owner_guild_id=0)).break_bonus == NO_REWARD


def test_dividends_accrue_by_whole_hours():
    row = LeylineRow(ZONE, 1, owner_guild_id=7, last_dividend_at_ms=START_MS)
    assert accrue_dividend(row, RULE, START_MS + HOUR_MS - 1) == (row, 0)
    accrued, shares = accrue_dividend(row, RULE, START_MS + 2 * HOUR_MS + 5)
    assert (shares, accrued.last_dividend_at_ms) == (2, START_MS + 2 * HOUR_MS)  # 不满一小时的零头接着攒


@pytest.mark.parametrize(
    ("produced", "claimed", "merit", "shares"), [(5, 2, 15, 3), (24, 2, 15, 10), (5, 5, 15, 0), (5, 0, 14, 0)]
)
def test_claimable_dividends_are_capped_per_player_and_need_merit(produced, claimed, merit, shares):
    state = PlayerStateRow(player_id=1, weekly_merit=merit, dividend_claimed_count=claimed)
    assert claimable_dividend_shares(RULE, produced, state) == shares


@pytest.mark.parametrize(
    ("grown", "ended", "jackpot_silver", "alert"),
    [
        (5, 0, 0, (5, 0)),
        (4, 0, 0, (0, 0)),
        (1, 6, 6_000, (6, 6_000)),
        (1, 6, 0, (0, 0)),  # 他那 6 连胜来来去去只赢了一两个人，没有悬赏，也就没什么可报
        (5, 3, 2_000, (5, 0)),  # 自己刚到 5 连胜，对方那 3 连胜不值得报：赏银不能带上，否则会念成「终结 5 连胜」
    ],
)
def test_a_streak_alert_is_either_a_streak_reached_or_one_ended(grown, ended, jackpot_silver, alert):
    assert streak_alert(grown, ended, jackpot_silver) == alert


def test_weekly_progress_only_rolls_forward():
    row = PlayerStateRow(
        player_id=1, weekly_week_key=202702, weekly_merit=40, milestone_claimed_mask=1, dividend_claimed_count=2, streak_count=3
    )
    fresh = current_player_state(row, 1, ZONE, 202703)
    assert (fresh.weekly_merit, fresh.milestone_claimed_mask, fresh.dividend_claimed_count) == (0, 0, 0)
    assert fresh.streak_count == 3
    assert current_player_state(row, 1, ZONE, 202701) is row


def test_gold_leyline_rotates_every_hour():
    assert [gold_leyline_for(START_MS + hour * HOUR_MS)[0] for hour in range(4)] == [3, 1, 2, 3]
    assert gold_leyline_for(START_MS + 5)[1] == START_MS + HOUR_MS


def test_weekly_mvps_keep_the_top_two():
    row = WeeklyProgressRow(guild_id=7)
    for player_id, merit in ((1, 30), (2, 12), (3, 20), (2, 42)):
        row = with_weekly_mvp(row, player_id, merit)
    assert (row.mvp1_player_id, row.mvp1_merit, row.mvp2_player_id, row.mvp2_merit) == (2, 42, 1, 30)


# -- 开战 ----------------------------------------------------------------------------------------------


@war_case
async def test_a_duel_request_carries_the_war_context_and_is_idempotent(h):
    mine, theirs = await h.guild("青云", 1), await h.guild("烈火", 11)
    await h.set_state(11, open_challenge=1)
    fields = dict(
        target_kind=TARGET_KIND_LIVE_PLAYER, target_player_id=11, leyline_id=2, bounty_id=5, client_request_id=77
    )
    started = await h.call("start_battle", 1, **fields)
    assert (started.error_message.id, started.war_battle_kind) == (0, BATTLE_KIND_PANEL_PVP)

    (request,) = h.match.requests
    assert (request.match_mode, request.battle_config_id) == (MATCH_MODE_GUILD_WAR_PVP, h.war.rule.battle_config_id)
    assert (list(request.attacker_player_ids), list(request.defender_player_ids)) == ([1], [11])
    context, war = request.activity_context, request.activity_context.guild_war
    assert (context.kind, context.guild_id, context.initiator_player_id) == (BATTLE_ACTIVITY_KIND_GUILD_WAR, mine, 1)
    assert request.request_id == context.launch_request_id == 77
    assert (war.attacker_guild_id, war.defender_guild_id, war.zone_id) == (mine, theirs, ZONE)
    assert (war.leyline_id, war.bounty_id) == (0, 0)  # 点人开打不认客户端带来的灵脉号和追杀令号

    assert (await h.call("start_battle", 1, **fields)).battle_id == started.battle_id


@war_case
async def test_a_siege_meets_the_registered_garrison_or_the_guardian(h):
    await h.guild("青云", 1)
    theirs = await h.guild("烈火", 11, 12, 13, 14)
    for leyline_id, guardian_config_id in ((1, 401), (2, 402), (3, 403)):
        await h.open_battle(1, target_kind=TARGET_KIND_LEYLINE_GARRISON, leyline_id=leyline_id)
        request = h.match.requests[-1]
        assert (request.match_mode, request.battle_config_id) == (MATCH_MODE_GUILD_WAR_SIEGE, guardian_config_id)
    siege = dict(target_kind=TARGET_KIND_LEYLINE_GARRISON, leyline_id=2)
    await h.set_leyline(2, owner_guild_id=theirs)
    await h.open_battle(1, **siege)
    assert h.match.requests[-1].battle_config_id == 402  # 有主但没人守旗，还是打镇守使

    for player_id in (11, 12, 13, 14):
        assert not (await h.call("register_garrison", player_id, action=GARRISON_REGISTER)).error_message.id
    # 一份解不开的快照跳过，由后面的槽位补上
    await h.put(GARRISON, replace(await h.row(GARRISON, theirs, 1), snapshot_payload=b"\xff"))
    await h.open_battle(1, **siege)
    request = h.match.requests[-1]
    assert request.battle_config_id == h.war.rule.battle_config_id
    assert not request.defender_player_ids
    assert [(s.player_id, s.team_index, s.ai_controlled) for s in request.ai_defender_snapshots] == [
        (12, 1, True), (13, 1, True), (14, 1, True)
    ]


@war_case
async def test_a_refused_start_tells_the_player_why(h):
    mine = await h.guild("青云", 1, 2, 3)
    await h.guild("烈火", 11, 12, 13)
    await h.set_leyline(2, owner_guild_id=mine)
    await h.set_state(3, peace_mode=1)
    await h.set_state(12, peace_mode=1)
    await h.set_state(13, protect_until_ms=h.now_ms + 1, open_challenge=1)

    async def refusal(player_id: int, **target) -> int:
        reply = await h.call("start_battle", player_id, **target)
        assert not reply.battle_id
        return reply.error_message.id

    challenge = partial(refusal, target_kind=TARGET_KIND_LIVE_PLAYER)
    besiege = partial(refusal, target_kind=TARGET_KIND_LEYLINE_GARRISON)
    assert await challenge(99, target_player_id=11) == ERR_GUILD_NOT_IN_GUILD
    assert await challenge(1, target_player_id=1) == ERR_GUILD_CANNOT_TARGET_SELF
    assert await challenge(1, target_player_id=2) == ERR_GUILD_WAR_SAME_GUILD
    for target_id in (99, 11):  # 没入帮的，和没挂牌迎战的
        assert await challenge(1, target_player_id=target_id) == ERR_GUILD_WAR_TARGET_OFFLINE
    assert await challenge(1, target_player_id=12) == ERR_GUILD_WAR_TARGET_PEACE_MODE
    assert await challenge(1, target_player_id=13) == ERR_GUILD_WAR_TARGET_PROTECTED
    assert await challenge(3, target_player_id=11) == ERR_GUILD_WAR_SELF_PEACE_MODE
    assert await besiege(1, leyline_id=2) == ERR_GUILD_WAR_SAME_GUILD
    assert await besiege(1, leyline_id=9) == ERR_GUILD_WAR_LEYLINE_NOT_FOUND
    assert await refusal(1, target_kind=TARGET_KIND_BOUNTY, bounty_id=5) == ERR_GUILD_WAR_BOUNTY_NOT_FOUND
    assert await refusal(1, target_kind=99) == ERR_GUILD_WAR_TARGET_OFFLINE
    assert not h.match.requests

    h.world.battle_ids[1] = 555
    reply = await h.call("start_battle", 1, target_kind=TARGET_KIND_LIVE_PLAYER, target_player_id=11)
    assert reply.error_message.id == ERR_GUILD_WAR_TARGET_IN_BATTLE
    assert (reply.offender_player_id, reply.offender_battle_id) == (1, 555)


@war_case
async def test_a_match_refusal_becomes_a_tip_the_client_can_act_on(h):
    await h.guild("青云", 1)
    await h.guild("烈火", 11)
    start = partial(h.call, "start_battle", 1, target_kind=TARGET_KIND_FIELD_PLAYER, target_player_id=11)

    h.match.refusal = dict(
        reject=ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE, offender_player_id=11, offender_battle_id=666
    )
    reply = await start()
    assert reply.error_message.id == ERR_GUILD_WAR_TARGET_IN_BATTLE
    assert (reply.offender_player_id, reply.offender_battle_id) == (11, 666)
    h.match.refusal = dict(reject=ACTIVITY_BATTLE_REJECT_MEMBER_OFFLINE, offender_player_id=11)
    reply = await start()
    assert (reply.error_message.id, reply.offender_player_id) == (ERR_GUILD_WAR_TARGET_OFFLINE, 11)
    # 自己没准备好，或者开出来的局当场就终止了：都算没开成
    not_ready = dict(reject=ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY, offender_player_id=1)
    for refusal in (not_ready, dict(battle_id=9, formation_state=5)):
        h.match.refusal = refusal
        reply = await start()
        assert (reply.error_message.id, reply.battle_id) == (ERR_GUILD_WAR_SERVICE_BUSY, 0)
    h.war.match = None  # 没配匹配服
    assert (await start()).error_message.id == ERR_GUILD_WAR_SERVICE_BUSY


@war_case
async def test_quick_start_prefers_a_free_challenger_and_falls_back_to_a_leyline(h):
    mine = await h.guild("青云", 1)
    await h.guild("烈火", 11, 12, 13)
    for player_id in (11, 12, 13):
        await h.call("set_stance", player_id, set_open_challenge=True)
        h.now_ms += 1
    h.offline.add(13)
    h.world.battle_ids[12] = 555

    async def quick_start(**hint):
        await h.open_battle(1, target_kind=TARGET_KIND_QUICK_AUTO, **hint)
        return h.match.requests[-1]

    assert list((await quick_start()).defender_player_ids) == [11]
    await h.call("set_stance", 11, set_peace_mode=True)  # 和平时自动摘牌
    assert (await quick_start(leyline_id=2)).activity_context.guild_war.leyline_id == 2
    war = (await quick_start()).activity_context.guild_war
    assert (war.war_battle_kind, war.leyline_id, war.gold_leyline_bonus) == (BATTLE_KIND_GARRISON_SIEGE, 3, True)
    await h.set_leyline(3, owner_guild_id=mine)  # 金脉已经是自家的，就换一座
    assert (await quick_start()).activity_context.guild_war.leyline_id == 1

    async def presence_down(_player_ids, *, strict=False):
        raise ConnectionError("presence is down")

    h.batch_online = presence_down  # 读不出谁在线就报错，不能当成没人挂牌，改去踢旗
    reply = await h.call("start_battle", 1, target_kind=TARGET_KIND_QUICK_AUTO)
    assert reply.error_message.id == ERR_SERVICE_UNAVAILABLE


@war_case
async def test_offline_challengers_do_not_crowd_out_those_online(h):
    await h.guild("青云", 1)
    await h.guild("烈火", 11, *range(100, 115))
    await h.guild("玄冥", *range(115, 130))
    await h.set_state(11, open_challenge=1, updated_ms=h.now_ms)
    for player_id in range(100, 130):  # 挂了牌就下线的人，牌子还留着
        await h.set_state(player_id, open_challenge=1, updated_ms=h.now_ms + 1)
        h.offline.add(player_id)
    assert [target.player_id for target in (await h.call("get_overview", 1)).live_targets] == [11]
    await h.open_battle(1, target_kind=TARGET_KIND_QUICK_AUTO)
    assert list(h.match.requests[-1].defender_player_ids) == [11]


@war_case
async def test_a_field_attack_needs_both_players_in_the_same_wild_scene(h):
    await h.guild("青云", 1)
    await h.guild("烈火", 11)
    attack = partial(
        h.call, "start_battle", 1, target_kind=TARGET_KIND_FIELD_PLAYER, target_player_id=11, leyline_id=1, bounty_id=5
    )
    assert (await attack()).war_battle_kind == BATTLE_KIND_FIELD_ROAD
    war = h.match.requests[-1].activity_context.guild_war
    assert (war.leyline_id, war.bounty_id) == (0, 0)  # 灵脉号看两人站在哪，不认客户端带来的

    by_the_leyline = PlayerScene(True, LEYLINE_SCENE_CONFIG_IDS[2], 1, 700)
    h.world.scenes = {1: by_the_leyline, 11: by_the_leyline}
    assert (await attack()).war_battle_kind == BATTLE_KIND_LEYLINE_PVP
    assert h.match.requests[-1].activity_context.guild_war.leyline_id == 2

    for his_scene, tip_id in (
        (replace(by_the_leyline, scene_id=701), ERR_GUILD_WAR_TARGET_OFFLINE),  # 同一张图的另一条线
        (PlayerScene(True, SAFE_ZONE_SCENE_CONFIG_ID, 1, 700), ERR_GUILD_WAR_SAFE_ZONE),
        (PlayerScene(), ERR_GUILD_WAR_TARGET_OFFLINE),
    ):
        h.world.scenes[11] = his_scene
        assert (await attack()).error_message.id == tip_id


@war_case
async def test_only_the_leyline_owner_hears_about_a_siege_and_once_a_minute(h):
    await h.guild("青云", 1)
    owner = await h.guild("烈火", 11, 12)
    await h.guild("玄冥", 21)
    await h.set_leyline(2, owner_guild_id=owner, banner_hp=450)
    siege = dict(target_kind=TARGET_KIND_LEYLINE_GARRISON, leyline_id=2)

    await h.open_battle(1, **siege)
    h.now_ms += MINUTE_MS - 1
    await h.open_battle(1, **siege)
    ((alert, recipients),) = h.notifier.sent(ALERT_LEYLINE_UNDER_SIEGE)
    assert recipients == (11, 12)
    assert (alert.leyline_id, alert.banner_hp_percent, alert.attacker_guild_name) == (2, 45, "青云")

    h.now_ms += 1
    # 两个外帮的人在灵脉图里互打，不惊动灵脉主人
    h.world.scenes = dict.fromkeys((1, 21), PlayerScene(True, LEYLINE_SCENE_CONFIG_IDS[2], 1, 700))
    await h.open_battle(1, target_kind=TARGET_KIND_FIELD_PLAYER, target_player_id=21)
    assert len(h.notifier.sent(ALERT_LEYLINE_UNDER_SIEGE)) == 1
    await h.open_battle(1, **siege)
    assert len(h.notifier.sent(ALERT_LEYLINE_UNDER_SIEGE)) == 2
    leylines = (await h.call("get_overview", 11)).leylines
    assert [(view.leyline_id, view.under_siege) for view in leylines] == [(1, False), (2, True), (3, False)]


@war_case
async def test_peace_cannot_be_used_to_dodge_the_next_fight(h):
    await h.guild("青云", 1)
    await h.guild("烈火", 11)
    assert (await h.call("set_stance", 1, set_peace_mode=True)).my_stance.peace_mode
    back = (await h.call("set_stance", 1, set_peace_mode=False)).my_stance
    assert (back.peace_mode, back.peace_ready_at_ms) == (False, h.now_ms + RULE.peace_cooldown_sec * 1000)
    assert (await h.call("set_stance", 1, set_peace_mode=True)).error_message.id == ERR_GUILD_WAR_PEACE_COOLDOWN
    # 打完一局双方都进冷却；只改挂牌那一项时，和平那一项不动
    await h.duel(1, 11)
    assert (await h.call("set_stance", 11, set_peace_mode=True)).error_message.id == ERR_GUILD_WAR_PEACE_COOLDOWN
    assert (await h.call("set_stance", 11, set_open_challenge=True)).my_stance.open_challenge
    h.world.scenes[11] = PlayerScene(True, SAFE_ZONE_SCENE_CONFIG_ID, 1, 10)  # 回到主城立刻生效
    assert (await h.call("set_stance", 11, set_peace_mode=True)).my_stance.peace_mode
    # 冷却过了，但人还在打：这一局的冷却要等结算才写下，先切成和平就没人能还手了
    h.now_ms += RULE.peace_cooldown_sec * 1000
    h.world.battle_ids[1] = 555
    assert (await h.call("set_stance", 1, set_peace_mode=True)).error_message.id == ERR_GUILD_WAR_PEACE_COOLDOWN
    h.world.battle_ids.clear()
    assert (await h.call("set_stance", 1, set_peace_mode=True)).my_stance.peace_mode


# -- 结算 ----------------------------------------------------------------------------------------------


@war_case
async def test_a_live_win_pays_both_sides_exactly_once(h):
    mine, theirs = await h.guild("青云", 1), await h.guild("烈火", 11)
    battle_id = await h.attack(1, 11)
    finished_ms, week = h.now_ms, week_key(h.now_ms)
    assert await h.finish(battle_id) is not None
    assert await h.finish(battle_id) is None  # 同一局的结果又送来一次

    assert (await h.contribution(1), await h.contribution(11)) == (80, 35)
    assert (await h.funds(mine), await h.funds(theirs)) == (400, 150)
    assert h.purse.silver == {1: 3_000, 11: 1_200}
    assert h.purse.tx_types == {(1, TX_GUILD_WAR_REWARD): 1, (11, TX_GUILD_WAR_REWARD): 1}
    winner, loser = await h.row(PLAYER_STATE, 1), await h.row(PLAYER_STATE, 11)
    assert (winner.weekly_merit, winner.streak_count) == (30, 1)
    assert (loser.weekly_merit, loser.streak_count) == (12, 0)
    protected_until_ms = finished_ms + RULE.post_battle_protect_sec * 1000
    assert winner.protect_until_ms == loser.protect_until_ms == protected_until_ms
    progress = await h.row(WEEKLY_PROGRESS, mine, week)
    assert (progress.guild_merit, progress.mvp1_player_id) == (30, 1)
    assert (await h.row(WEEKLY_PROGRESS, mine, 0)).first_win_player1_id == 1
    assert await h.row(WEEKLY_PROGRESS, theirs, 0) is None
    assert h.notifier.changes == [(CHANGE_WAR_UPDATED, mine, 0, 0, (1,)), (CHANGE_WAR_UPDATED, theirs, 0, 0, (11,))]


@war_case
async def test_the_result_page_shows_each_viewer_what_they_got(h):
    await h.guild("青云", 1, 2, 3)
    await h.guild("烈火", 11)
    battle_id = await h.attack(2, 11)
    assert not (await h.call("get_battle_result", 2, battle_id=battle_id)).settled
    await h.finish(battle_id, BATTLE_OUTCOME_SIDE_B_WIN)

    leader, loser, friend, winner = [
        await h.call("get_battle_result", player_id, battle_id=battle_id) for player_id in (1, 2, 3, 11)
    ]
    assert (loser.settled, loser.outcome, loser.rounds) == (True, BATTLE_OUTCOME_SIDE_B_WIN, 8)
    assert (loser.contribution_gain, loser.silver_gain, loser.merit_gain, loser.guild_funds_gain) == (35, 1_200, 12, 150)
    assert (loser.can_post_bounty, loser.bounty_candidate_player_id) == (True, 11)
    assert loser.bounty_candidate_name == name_of(11)
    # 没参战的同门看得到帮会进账；替他挂追杀令要长老以上
    for onlooker, can_post in ((leader, True), (friend, False)):
        assert (onlooker.contribution_gain, onlooker.guild_funds_gain) == (0, 150)
        assert (onlooker.can_post_bounty, onlooker.bounty_candidate_player_id) == (can_post, 11)
    assert (winner.contribution_gain, winner.streak_after, winner.can_post_bounty) == (80, 1, False)
    h.now_ms += 24 * HOUR_MS  # 过了一天就不能再为这一局挂了
    assert not (await h.call("get_battle_result", 2, battle_id=battle_id)).can_post_bounty


@war_case
async def test_players_who_fled_or_idled_get_no_base_reward(h):
    await h.guild("青云", 1)
    theirs = await h.guild("烈火", 11, 12)
    await h.duel(1, 11, fled=(11,))
    await h.duel(1, 12, idle=(12,))
    assert (h.purse.silver[11], h.purse.silver[12], await h.funds(theirs)) == (0, 0, 0)
    # 队伍赢了但他自己跑了：没有奖励，也不涨连胜
    await h.duel(11, 1, fled=(11,))
    assert h.purse.silver[11] == 0
    assert (await h.row(PLAYER_STATE, 11)).streak_count == 0


@war_case
async def test_beating_the_same_opponent_again_is_worth_less_and_adds_no_streak(h):
    await h.guild("青云", 1)
    await h.guild("烈火", 11)
    for _ in range(4):
        await h.duel(1, 11)
    assert h.purse.silver[1] == 3_000 + 1_500 + 600
    assert (await h.row(PLAYER_STATE, 1)).streak_count == 1
    h.now_ms += RULE.diminish_window_sec * 1000
    await h.duel(1, 11)
    assert h.purse.silver[1] == 5_100 + 3_000
    assert (await h.row(PLAYER_STATE, 1)).streak_count == 2


@war_case
async def test_ending_a_streak_pays_a_jackpot_and_is_announced(h):
    await h.guild("青云", 1)
    await h.guild("烈火", 11, 12, 13, 14, 15, 16)
    for opponent in (11, 12, 13, 14, 15):
        await h.duel(1, opponent)
    ((reached, recipients),) = h.notifier.sent(ALERT_STREAK_BOUNTY)  # 刚到 5 连胜时播一次
    assert (reached.streak_count, reached.actor_player_id, reached.reward_silver) == (5, 1, 0)
    assert recipients == (1, 11, 12, 13, 14, 15, 16)
    board = (await h.call("get_overview", 16)).streak_bounties
    assert [(view.player_id, view.streak, view.bonus_silver) for view in board] == [(1, 5, 6_000)]

    await h.duel(16, 1)
    # 两帮本周已经交手 5 次，结成宿敌：基础奖励加 20%，终结悬赏不加成
    assert h.purse.silver[16] == 3_600 + 6_000
    assert (await h.row(PLAYER_STATE, 1)).streak_count == 0
    ended = h.notifier.sent(ALERT_STREAK_BOUNTY)[-1][0]
    assert (ended.streak_count, ended.actor_player_id, ended.target_player_id, ended.reward_silver) == (5, 16, 1, 6_000)


@war_case
async def test_breaking_the_banner_hands_over_the_leyline(h):
    mine, theirs = await h.guild("青云", 1), await h.guild("烈火", 11)
    await h.set_leyline(1, owner_guild_id=theirs, banner_hp=30, last_dividend_at_ms=h.now_ms)
    h.now_ms += 2 * HOUR_MS + 5 * MINUTE_MS
    taken_ms = h.now_ms
    await h.siege(1, 1)

    row = await h.row(LEYLINE, ZONE, 1)
    assert (row.owner_guild_id, row.banner_hp, row.captured_at_ms) == (mine, RULE.leyline_capture_init_hp, taken_ms)
    assert row.shield_until_ms == taken_ms + RULE.leyline_shield_sec * 1000
    # 旧主守满的两个整小时结清给他，新主从占下的这一刻重新计时
    assert (await h.row(WEEKLY_PROGRESS, theirs, week_key(taken_ms))).dividend_pool_count == 2
    assert await h.funds(theirs) == 2 * 600
    assert row.last_dividend_at_ms == taken_ms
    # 刚才那次警报是旧主挨打时响的，换了主人就不再显示「正被踢馆」
    assert not any(view.under_siege for view in (await h.call("get_overview", 1)).leylines)
    # 踢旗胜加破旗首功
    assert (await h.funds(mine), h.purse.silver[1], await h.contribution(1)) == (150 + 800, 1_500 + 5_000, 40 + 120)
    ((alert, recipients),) = h.notifier.sent(ALERT_LEYLINE_CAPTURED)
    assert (alert.leyline_id, alert.defender_guild_name, recipients) == (1, "烈火", (1, 11))

    # 一个帮只能占一座：再打空别家的旗，那座灵脉回归无主
    await h.set_leyline(2, owner_guild_id=theirs, banner_hp=30)
    await h.siege(1, 2)
    assert (await h.row(LEYLINE, ZONE, 2)).owner_guild_id == 0
    assert len(h.notifier.sent(ALERT_LEYLINE_RETURNED_UNOWNED)) == 1


@war_case
async def test_a_result_arriving_after_the_weekly_reset_leaves_the_new_week_alone(h):
    mine = await h.guild("青云", 1)
    await h.guild("烈火", 11, 12)
    late = await h.attack(1, 11)
    finished_ms = h.now_ms
    h.now_ms += 62 * HOUR_MS
    await h.duel(1, 12)
    await h.finish(late, finished_ms=finished_ms)

    state = await h.row(PLAYER_STATE, 1)
    assert (state.weekly_week_key, state.weekly_merit) == (week_key(h.now_ms), 30)
    for week in (week_key(finished_ms), week_key(h.now_ms)):
        assert (await h.row(WEEKLY_PROGRESS, mine, week)).guild_merit == 30
    assert (await h.contribution(1), h.purse.silver[1]) == (160, 6_000)  # 帮贡和银两不分周，照给


@war_case
async def test_two_results_of_the_same_player_do_not_overwrite_each_other(h):
    await h.guild("青云", 1)
    await h.guild("烈火", 11, 12)
    first = await h.attack(1, 11)
    second = await h.attack(1, 12)
    commit = h.store.run_credit_tx

    async def beaten_to_it(fn):
        """第一局算好了还没提交，第二局先落了库。"""
        h.store.run_credit_tx = commit
        assert await h.war.settle_battle_result(h.result(second)) is not None
        return await commit(fn)

    h.store.run_credit_tx = beaten_to_it
    assert await h.war.settle_battle_result(h.result(first)) is not None
    state = await h.row(PLAYER_STATE, 1)
    assert (state.streak_count, state.streak_distinct_count, state.weekly_merit) == (2, 2, 60)
    assert h.purse.silver[1] == 6_000


@war_case
async def test_a_late_draw_counts_towards_the_result_being_settled(h):
    """先打完的平局后到，连胜、保护期和免战冷却都不动；正要提交的那一局也得发现它，按多打过一场重算递减。"""
    await h.guild("青云", 1)
    await h.guild("烈火", 11)
    drawn, drawn_ms = await h.attack(1, 11), h.now_ms
    h.now_ms += 1_000
    await h.duel(1, 11)
    last = await h.attack(1, 11)
    commit, before = h.store.run_credit_tx, await h.row(PLAYER_STATE, 1)

    async def beaten_to_it(fn):
        h.store.run_credit_tx = commit
        assert await h.war.settle_battle_result(h.result(drawn, BATTLE_OUTCOME_DRAW, finished_ms=drawn_ms)) is not None
        after = await h.row(PLAYER_STATE, 1)
        for column in ("streak_count", "protect_until_ms", "peace_ready_at_ms"):
            assert getattr(after, column) == getattr(before, column), column
        return await commit(fn)

    h.store.run_credit_tx = beaten_to_it
    settled = await h.war.settle_battle_result(h.result(last))
    assert settled.plan.diminish_percent == 20  # 半小时内的第 3 场；没发现那场平局就会按第 2 场给 50


@war_case
async def test_frozen_players_are_paid_later_and_removed_ones_never(h):
    await h.guild("青云", 1)
    await h.guild("烈火", 11)
    battle_id = await h.attack(1, 11)
    await h.fence(1, frozen=True)
    await h.fence(11, removed=True)
    await h.finish(battle_id)
    assert not h.purse.silver
    assert await h.contribution(1) == 80  # 帮贡不进背包，当场就记
    assert await h.row(PLAYER_STATE, 11) is None

    _, stats = await h.war.convert_war_credit_owed_round()
    assert (stats.frozen, stats.converted, len(await h.store.list_war_credit_owed())) == (1, 0, 1)
    await h.fence(1, version=2)
    _, stats = await h.war.convert_war_credit_owed_round()
    assert (stats.frozen, stats.converted, len(await h.store.list_war_credit_owed())) == (0, 1, 0)
    assert await h.war.asset_loop.tick() == 1
    assert h.purse.silver == {1: 3_000}


@war_case
async def test_results_come_in_through_the_service_and_stale_ones_are_refused(h):
    service = GuildService(
        PROTOCOL, h.store, war=h.war, asset_loop=h.war.asset_loop, notifier=h.notifier, clock_ms=h.clock
    )
    await h.guild("青云", 1)
    await h.guild("烈火", 11)
    await h.lose_to(11, 1)
    battle_id = await h.attack(1, 11)
    stale = h.result(battle_id, finished_ms=h.now_ms - RESULT_REPLAY_WINDOW_MS - 1)
    assert await service.handle_battle_result_event(stale) is None
    assert await h.row(WAR_BATTLE, battle_id) is None

    assert (await service.handle_battle_result_event(h.result(battle_id))).battle.battle_id == battle_id
    # 没有人拿着回包，银两到账由终结推送各自告诉本人
    delivered = [change for change in h.notifier.changes if change[0] == CHANGE_DELIVERY_DONE]
    assert sorted(recipients for *_, recipients in delivered) == [(1,), (11,)]
    # 玩家自己点出来的扣款，结局在回包里，不再推一次
    h.notifier.changes.clear()
    h.purse.broke.add(1)
    assert (await _post_bounty(h, 1, 11)).bounty.status == BOUNTY_STATUS_ESCROW_FAILED
    assert CHANGE_WAR_BOUNTY_ESCROW_FAILED not in [change[0] for change in h.notifier.changes]

    # 去重行比「最多接受多旧的结果」多留一天，之后才清
    h.now_ms += RESULT_REPLAY_WINDOW_MS
    await h.war.purge_expired_rows()
    assert await h.row(WAR_BATTLE, battle_id) is not None
    h.now_ms += SETTLED_ROW_RETENTION_MS - RESULT_REPLAY_WINDOW_MS + 1
    await h.war.purge_expired_rows()
    assert await h.row(WAR_BATTLE, battle_id) is None


# -- 守旗阵与领奖 --------------------------------------------------------------------------------------


@war_case
async def test_garrison_slots_are_capped_ordered_and_cooled_down(h):
    await h.guild("青云", 1, 2, 3, 4, 5, 6)
    act = partial(h.call, "register_garrison")
    for player_id in (1, 2, 3, 4, 5):
        registered = await act(player_id, action=GARRISON_REGISTER)
    assert [(slot.slot_index, slot.player_id) for slot in registered.garrison_slots] == [(n, n) for n in (1, 2, 3, 4, 5)]
    assert (registered.garrison_slots[0].player_name, registered.garrison_slots[0].pet_name) == (name_of(1), "灵狐")
    assert (await act(6, action=GARRISON_REGISTER)).error_message.id == ERR_GUILD_WAR_GARRISON_FULL
    assert (await act(2, action=GARRISON_REGISTER)).error_message.id == ERR_GUILD_WAR_GARRISON_COOLDOWN
    assert h.world.captures.count(2) == 1  # 冷却中不去打扰场景

    assert (await act(2, action=GARRISON_PROMOTE, target_player_id=2)).error_message.id == ERR_GUILD_RANK_TOO_LOW
    promoted = await act(1, action=GARRISON_PROMOTE, target_player_id=4)
    assert [slot.player_id for slot in promoted.garrison_slots] == [4, 1, 2, 3, 5]
    withdrawn = await act(5, action=GARRISON_WITHDRAW)
    assert [slot.player_id for slot in withdrawn.garrison_slots] == [4, 1, 2, 3]
    assert (await act(5, action=GARRISON_REGISTER)).error_message.id == ERR_GUILD_WAR_GARRISON_COOLDOWN
    assert [slot.player_id for slot in (await act(6, action=GARRISON_REGISTER)).garrison_slots] == [4, 1, 2, 3, 6]


@war_case
async def test_a_milestone_pays_items_silver_and_contribution_once(h):
    guild_id = await h.guild("青云", 1)
    stone, week = h.war.milestones[1], week_key(h.now_ms)
    claim = partial(h.call, "claim_milestone", 1, milestone_id=1)
    assert (await claim()).error_message.id == ERR_GUILD_WAR_MILESTONE_LOCKED
    await h.put(
        WEEKLY_PROGRESS, WeeklyProgressRow(guild_id=guild_id, week_key=week, guild_merit=stone.required_guild_merit)
    )
    assert (await claim()).error_message.id == ERR_GUILD_WAR_MILESTONE_LOCKED  # 本人这周还没出过力
    await h.set_state(1, weekly_week_key=week, weekly_merit=RULE.dividend_min_personal_merit)
    claimed = await claim()
    assert (claimed.error_message.id, claimed.milestone.claimed) == (0, True)
    assert claimed.asset_order_status == ORDER_STATUS_APPLIED
    assert (h.purse.silver[1], await h.contribution(1)) == (stone.reward_silver, stone.reward_contribution)
    assert h.purse.items == {(1, item_id): count for item_id, count in stone.reward_items}
    assert (await claim()).error_message.id == ERR_GUILD_WAR_MILESTONE_CLAIMED
    assert (await h.call("claim_milestone", 1, milestone_id=99)).error_message.id == ERR_GUILD_WAR_MILESTONE_LOCKED


@war_case
async def test_whole_hours_of_occupation_are_paid_out_as_dividends(h):
    guild_id = await h.guild("青云", 1)
    await h.set_leyline(1, owner_guild_id=guild_id, last_dividend_at_ms=h.now_ms)
    await h.set_state(1, weekly_week_key=week_key(h.now_ms), weekly_merit=RULE.dividend_min_personal_merit)
    assert (await h.call("claim_dividend", 1)).error_message.id == ERR_GUILD_WAR_DIVIDEND_EMPTY
    h.now_ms += 2 * HOUR_MS + MINUTE_MS
    (due,) = await h.war.repo.due_dividend_leylines(h.now_ms, 10)
    for _ in range(2):  # 两个副本都看中了这一座，也只算一次
        await h.war.repo.settle_dividend(due, h.now_ms)
    assert await h.funds(guild_id) == 1_200  # 帮会资金自动进账，不等人来领
    dividend = (await h.call("get_overview", 1)).dividend
    assert (dividend.claimable_count, dividend.guild_produced_this_week) == (2, 2)
    claimed = await h.call("claim_dividend", 1)
    assert (claimed.claimed_count, claimed.dividend.claimed_this_week, claimed.dividend.claimable_count) == (2, 2, 0)
    assert claimed.asset_order_status == ORDER_STATUS_APPLIED
    assert (h.purse.silver[1], await h.contribution(1)) == (3_000, 80)
    assert (await h.call("claim_dividend", 1)).error_message.id == ERR_GUILD_WAR_DIVIDEND_EMPTY


@war_case
async def test_a_claim_that_straddles_the_weekly_reset_takes_nothing(h):
    """请求算在旧的一周里，个人状态已经被另一个请求换到新一周：不能拿旧一周的进度去领、去占新一周的次数。"""
    guild_id, week = await h.guild("青云", 1), week_key(h.now_ms)
    merit = h.war.milestones[1].required_guild_merit
    await h.put(
        WEEKLY_PROGRESS,
        WeeklyProgressRow(guild_id=guild_id, week_key=week, guild_merit=merit, dividend_pool_count=3),
    )
    next_week = week_key(h.now_ms + 7 * 24 * HOUR_MS)
    await h.set_state(1, weekly_week_key=next_week, weekly_merit=RULE.dividend_min_personal_merit)
    assert (await h.call("claim_milestone", 1, milestone_id=1)).error_message.id == ERR_GUILD_BUSY_RETRY
    assert (await h.call("claim_dividend", 1)).error_message.id == ERR_GUILD_BUSY_RETRY
    assert (h.purse.silver[1], await h.contribution(1)) == (0, 0)


@war_case
async def test_hours_beyond_the_weekly_cap_are_not_saved_for_the_next_week(h):
    guild_id, cap = await h.guild("青云", 1), RULE.dividend_guild_weekly_cap
    await h.set_leyline(1, owner_guild_id=guild_id, last_dividend_at_ms=h.now_ms)
    h.now_ms += 60 * HOUR_MS  # 本周的最后一小时
    await h.war.settle_due_dividends()
    assert (await h.row(WEEKLY_PROGRESS, guild_id, week_key(h.now_ms))).dividend_pool_count == cap
    h.now_ms += 2 * HOUR_MS
    await h.war.settle_due_dividends()
    assert (await h.row(WEEKLY_PROGRESS, guild_id, week_key(h.now_ms))).dividend_pool_count == 2
    assert await h.funds(guild_id) == (cap + 2) * 600


@war_case
async def test_a_late_capture_does_not_pay_the_same_hours_twice(h):
    mine, theirs = await h.guild("青云", 1), await h.guild("烈火", 11)
    await h.set_leyline(1, owner_guild_id=theirs, banner_hp=30, last_dividend_at_ms=h.now_ms)
    battle_id, finished_ms = await h.open_battle(1, target_kind=TARGET_KIND_LEYLINE_GARRISON, leyline_id=1), h.now_ms
    h.now_ms += 3 * HOUR_MS
    await h.war.settle_due_dividends()  # 结果还在路上，这三个小时先算给了旧主
    await h.finish(battle_id, finished_ms=finished_ms)
    row = await h.row(LEYLINE, ZONE, 1)
    assert (row.owner_guild_id, row.last_dividend_at_ms) == (mine, finished_ms + 3 * HOUR_MS)
    assert await h.funds(theirs) == 3 * 600


@war_case
async def test_a_leyline_left_behind_by_a_zone_merge_pays_what_it_owes_and_stops(h):
    guild_id = await h.guild("青云", 1)
    await h.set_leyline(1, owner_guild_id=guild_id, last_dividend_at_ms=h.now_ms)
    h.store.set_merged_zones(MergedZones({ZONE: ZONE + 1}))
    for _ in range(2):
        h.now_ms += 2 * HOUR_MS
        await h.war.settle_due_dividends()
        assert ((await h.row(LEYLINE, ZONE, 1)).owner_guild_id, await h.funds(guild_id)) == (0, 1_200)


# -- 追杀令 --------------------------------------------------------------------------------------------


async def _post_bounty(h, issuer: int, target: int, tier: int = BOUNTY_TIER_NORMAL_SILVER, *, public_board=False):
    return await h.call("post_bounty", issuer, target_player_id=target, tier=tier, public_board=public_board)


async def _hunt(h, hunter: int, bounty_id: int, **result):
    """接这张追杀令打一局，返回打完之后的单子。"""
    battle_id = await h.open_battle(hunter, target_kind=TARGET_KIND_BOUNTY, bounty_id=bounty_id)
    await h.finish(battle_id, **result)
    return await h.row(BOUNTY, bounty_id)


@war_case
async def test_a_silver_bounty_goes_live_once_paid_for_and_rewards_the_hunter(h):
    await h.guild("青云", 1)
    await h.guild("烈火", 11)
    hunters = await h.guild("玄冥", 21)
    await h.lose_to(11, 1)
    posted = (await _post_bounty(h, 1, 11, public_board=True)).bounty
    assert (posted.status, posted.reward_silver) == (BOUNTY_STATUS_ACTIVE, 4_500)
    assert h.purse.silver[1] == -5_000
    assert (await _post_bounty(h, 1, 11)).error_message.id == ERR_GUILD_WAR_BOUNTY_ALREADY_ACTIVE
    assert h.purse.silver[1] == -5_000

    done = await _hunt(h, 21, posted.bounty_id)
    assert (done.status, done.hunter_player_id) == (BOUNTY_STATUS_COMPLETED, 21)
    assert (h.purse.silver[21], await h.contribution(21), await h.funds(hunters)) == (3_000 + 4_500, 80 + 100, 400 + 200)
    assert h.purse.tx_types[21, TX_GUILD_BOUNTY_PAYOUT] == 1
    ((alert, _),) = h.notifier.sent(ALERT_BOUNTY_RESOLVED)
    assert (alert.bounty_status, alert.reward_silver) == (BOUNTY_STATUS_COMPLETED, 4_500)
    # 刚被追杀到手的人，半小时内不能再挂
    assert (await _post_bounty(h, 1, 11)).error_message.id == ERR_GUILD_WAR_BOUNTY_ALREADY_ACTIVE
    h.now_ms += RULE.bounty_protect_sec * 1000
    assert (await _post_bounty(h, 1, 11)).bounty.status == BOUNTY_STATUS_ACTIVE


@war_case
async def test_a_merged_in_zone_shares_the_boards_and_bounties(h):
    """合服不改写行上的区号：并进来的那个区的人和追杀令，合服后照样上名单、上榜，能接也能结。"""
    source = ZONE + 1
    await h.guild("青云", 1)
    await h.guild("远客", 21, 22, zone_id=source)
    await h.guild("过客", 31, zone_id=source)
    await h.call("set_stance", 21, set_open_challenge=True)
    await h.set_state(21, streak_count=5, streak_distinct_count=3)
    for target in (21, 22):
        await h.lose_to(target, 31)
    bounty_id = (await _post_bounty(h, 31, 21, public_board=True)).bounty.bounty_id
    hunted_id = (await _post_bounty(h, 31, 22)).bounty.bounty_id
    hunt = await h.open_battle(31, target_kind=TARGET_KIND_BOUNTY, bounty_id=hunted_id)

    async def shown():
        view = await h.call("get_overview", 1)
        people = [[row.player_id for row in board] for board in (view.live_targets, view.streak_bounties)]
        return [*people, [row.bounty_id for row in view.bounties]]

    assert await shown() == [[], [], []]
    h.store.set_merged_zones(MergedZones({source: ZONE}))
    assert await shown() == [[21], [21], [bounty_id]]
    assert (await _hunt(h, 1, bounty_id)).status == BOUNTY_STATUS_COMPLETED
    await h.finish(hunt)  # 合服前开的局，合服后打完也照样结单
    assert (await h.row(BOUNTY, hunted_id)).status == BOUNTY_STATUS_COMPLETED


@war_case
async def test_a_bounty_that_could_not_be_paid_for_is_void(h):
    await h.guild("青云", 1)
    await h.guild("烈火", 11)
    await h.lose_to(11, 1)
    h.purse.broke.add(1)
    assert (await _post_bounty(h, 1, 11)).bounty.status == BOUNTY_STATUS_ESCROW_FAILED
    h.purse.broke.clear()
    assert (await _post_bounty(h, 1, 11)).bounty.status == BOUNTY_STATUS_ACTIVE  # 作废的单不挡下一张


@war_case
async def test_beating_two_different_hunters_tears_the_bounty_up(h):
    await h.guild("青云", 1, 2)
    await h.guild("烈火", 11)
    await h.lose_to(11, 1)
    bounty_id = (await _post_bounty(h, 1, 11)).bounty.bounty_id
    survives = partial(_hunt, h, bounty_id=bounty_id, outcome=BATTLE_OUTCOME_SIDE_B_WIN)
    assert (await survives(1)).counter_kills == 1
    assert (await survives(1)).counter_kills == 1  # 同一个人再来送一次不算
    torn = await survives(2)
    assert (torn.status, torn.counter_kills) == (BOUNTY_STATUS_TORN_BY_TARGET, 2)
    # 互挂过追杀令的两帮是宿敌，基础奖励都加 20%；每次反杀另得 3000，撕单再分一半托管
    assert h.purse.silver[11] == (3_600 + 3_000) + 1_800 + (3_600 + 3_000 + 2_250)
    assert h.purse.tx_types[11, TX_GUILD_BOUNTY_PAYOUT] == 2
    # 发布人：扣款、两局安慰奖，再退回另一半托管
    assert h.purse.silver[1] == -5_000 + 1_440 + 720 + 2_250
    assert h.purse.tx_types[1, TX_GUILD_BOUNTY_REFUND] == 1


@war_case
async def test_an_unclaimed_bounty_is_refunded_after_the_grace_period(h):
    mine = await h.guild("青云", 1, funds=2_000)
    await h.guild("烈火", 11, 12)
    for target in (11, 12):
        await h.lose_to(target, 1)
    bounty_id = (await _post_bounty(h, 1, 11)).bounty.bounty_id
    await _post_bounty(h, 1, 12, BOUNTY_TIER_GUILD_PUBLIC)
    assert await h.funds(mine) == 0
    h.now_ms += RULE.bounty_ttl_sec * 1000
    assert await h.war.expire_due_bounties() == 0  # 最后一刻开打的那一局可能还没结完
    h.now_ms += 15 * MINUTE_MS
    assert await h.war.expire_due_bounties() == 2
    assert await h.war.expire_due_bounties() == 0
    assert (h.purse.silver[1], await h.funds(mine)) == (-5_000 + 4_500, 2_000)  # 发布税不退
    assert h.purse.tx_types[1, TX_GUILD_BOUNTY_REFUND] == 1
    # 收完尾的单子再留 30 天备查
    await h.war.purge_expired_rows()
    assert await h.row(BOUNTY, bounty_id) is not None
    h.now_ms += WAR_BOUNTY_TERMINAL_RETENTION_MS
    await h.war.purge_expired_rows()
    assert await h.row(BOUNTY, bounty_id) is None


@war_case
async def test_a_refund_to_a_frozen_issuer_is_owed_until_they_can_take_it(h):
    mine = await h.guild("青云", 1, 2, 3)
    await h.guild("烈火", 11, 12)
    for issuer, target in ((2, 11), (3, 12)):
        await h.lose_to(target, issuer)
        await _post_bounty(h, issuer, target)
        await h.store.leave_guild(actor(issuer), mine, h.now_ms)
        await h.fence(issuer, frozen=True)
    h.now_ms += RULE.bounty_ttl_sec * 1000 + 15 * MINUTE_MS
    assert await h.war.expire_due_bounties() == 2
    owed = await h.store.list_war_credit_owed()
    assert [(row.player_id, row.tx_type) for row in owed] == [
        (2, TX_GUILD_BOUNTY_REFUND), (3, TX_GUILD_BOUNTY_REFUND)
    ]
    # 还欠着钱的角色不能过户，不然这笔钱会到别人手上
    freeze = await h.store.prepare_role_freeze(fence_state(2, frozen=True, version=2), dry_run=True)
    assert freeze.blocker == ROLE_BLOCKER_WAR_CREDIT_OWED

    await h.fence(2, version=2)
    await h.fence(3, removed=True, version=2)
    _, stats = await h.war.convert_war_credit_owed_round()
    assert (stats.converted, stats.abandoned) == (1, 1)
    # 沿用原来的指令号，同一笔转两次也只到账一次
    assert await h.store.get_asset_op(owed[0].op_id, 2) is not None
    await h.war.asset_loop.tick()
    assert (h.purse.silver[2], h.purse.silver[3]) == (-5_000 + 4_500, -5_000)


@war_case
async def test_removing_the_last_member_frees_the_leyline_and_clears_their_war_data(h):
    mine = await h.guild("青云", 1)
    await h.guild("烈火", 11)
    await h.set_leyline(1, owner_guild_id=mine, banner_hp=850)
    for player_id in (1, 11):
        await h.set_state(player_id, streak_count=3)
    assert not (await h.call("register_garrison", 1, action=GARRISON_REGISTER)).error_message.id

    tombstone = fence_state(1, removed=True)
    removed = await h.store.purge_removed_role(tombstone)
    assert (removed.guild_id, removed.disbanded) == (mine, True)
    while (await h.store.purge_removed_role(tombstone)).more:
        pass
    leyline = await h.row(LEYLINE, ZONE, 1)
    assert (leyline.owner_guild_id, leyline.banner_hp) == (0, 850)
    assert await h.row(GARRISON, mine, 1) is None
    assert await h.row(PLAYER_STATE, 1) is None
    assert await h.row(PLAYER_STATE, 11) is not None


@war_case
async def test_public_bounties_need_an_officer_guild_funds_and_a_daily_quota(h):
    mine = await h.guild("青云", 1, 2, funds=6_000)
    await h.guild("烈火", 11, 12, 13)
    for target in (11, 12, 13):
        await h.lose_to(target, 1, 2)
    post = partial(_post_bounty, h, tier=BOUNTY_TIER_GUILD_PUBLIC)
    assert (await post(2, 11)).error_message.id == ERR_GUILD_RANK_TOO_LOW
    for target in (11, 12):
        assert (await post(1, target)).bounty.reward_silver == 6_000
    assert (await post(1, 13)).error_message.id == ERR_GUILD_WAR_BOUNTY_LIMIT
    assert await h.funds(mine) == 2_000
    h.now_ms += 13 * HOUR_MS  # 过了每日重置
    assert (await post(1, 13)).bounty.status == BOUNTY_STATUS_ACTIVE
    assert await h.funds(mine) == 0
    assert (await post(1, 11)).error_message.id == ERR_GUILD_FUNDS_INSUFFICIENT


@war_case
async def test_a_hunter_at_the_daily_payout_limit_leaves_the_bounty_standing(h):
    await h.guild("青云", 1)
    await h.guild("烈火", 11)
    await h.lose_to(11, 1)
    bounty_id = (await _post_bounty(h, 1, 11)).bounty.bounty_id
    limit = RULE.bounty_daily_payout_limit
    await h.store._run_tx(
        lambda tx: tx.upsert_counter_with_limit(
            1, COUNTER_KIND_WAR_BOUNTY_PAYOUT, WAR_COUNTER_REF_ID, day_key(h.now_ms), limit, limit, h.now_ms
        )
    )
    assert (await _hunt(h, 1, bounty_id)).status == BOUNTY_STATUS_ACTIVE
    assert h.purse.tx_types[1, TX_GUILD_BOUNTY_PAYOUT] == 0
    h.now_ms += 13 * HOUR_MS
    assert (await _hunt(h, 1, bounty_id)).status == BOUNTY_STATUS_COMPLETED
    assert h.purse.tx_types[1, TX_GUILD_BOUNTY_PAYOUT] == 1


@war_case
async def test_tracking_finds_the_target_and_warns_them(h):
    await h.guild("青云", 1)
    await h.guild("烈火", 11)
    await h.guild("玄冥", 21)
    await h.lose_to(11, 1)
    bounty_id = (await _post_bounty(h, 1, 11)).bounty.bounty_id
    track = partial(h.call, "track_bounty", bounty_id=bounty_id)
    h.world.scenes[11] = PlayerScene(True, 34, 3, 700)
    h.world.down = True
    assert (await track(1)).error_message.id == ERR_SERVICE_UNAVAILABLE  # 没查到位置的这一次不扣冷却
    h.world.down = False
    found = await track(1)
    assert (found.target_online, found.scene_config_id, found.channel_no, found.scene_id) == (True, 34, 3, 700)
    ((alert, recipients),) = h.notifier.sent(ALERT_PURSUER_ENTERED_MAP)
    assert (recipients, alert.scene_config_id, alert.channel_no) == ((11,), 34, 3)
    assert (await track(1)).error_message.id == ERR_GUILD_WAR_TRACK_COOLDOWN
    h.now_ms += RULE.track_cooldown_sec * 1000
    h.world.scenes[11] = PlayerScene(True, SAFE_ZONE_SCENE_CONFIG_ID, 1, 10)
    hidden = await track(1)
    assert (hidden.in_safe_zone, hidden.scene_id) == (True, 0)
    assert len(h.notifier.sent(ALERT_PURSUER_ENTERED_MAP)) == 1
    assert (await track(21)).error_message.id == ERR_GUILD_WAR_BOUNTY_NOT_FOUND  # 没挂江湖榜，别帮接不了


@war_case
async def test_the_field_panel_shows_who_can_be_attacked(h):
    await h.guild("青云", 1, 2)
    await h.guild("烈火", 11, 12, 13, 14)
    await h.guild("玄冥", 21)
    await h.set_state(12, peace_mode=1)
    h.levels |= {13: RULE.min_level - 1, 14: None}  # 没到参战门槛，和等级没读到
    await h.lose_to(11, 1)
    bounty_id = (await _post_bounty(h, 1, 11)).bounty.bounty_id
    targets = (await h.call("inspect_field_targets", 1, player_ids=(1, 2, 11, 11, 12, 13, 14, 99))).targets
    assert [(t.player_id, t.can_attack_now, t.is_rival_guild, t.active_bounty_id) for t in targets] == [
        (2, False, False, 0), (11, True, True, bounty_id), (12, False, True, 0), (13, False, True, 0),
        (14, False, True, 0), (99, False, False, 0),
    ]
    # 没挂江湖榜的追杀令只给发单帮看
    (seen_by_others,) = (await h.call("inspect_field_targets", 21, player_ids=(11,))).targets
    assert not seen_by_others.active_bounty_id


# -- 约战、恩怨墙与总览 --------------------------------------------------------------------------------


@war_case
async def test_a_feud_scores_battles_and_names_a_winner(h):
    mine, theirs = await h.guild("青云", 1, 2), await h.guild("烈火", 11, 12)
    issue = partial(h.call, "issue_feud", target_guild_id=theirs)
    assert (await issue(2)).error_message.id == ERR_GUILD_RANK_TOO_LOW
    feud_id = (await issue(1)).feud.feud_id
    ((_, told),) = h.notifier.sent(ALERT_FEUD_CHALLENGE)
    assert told == (11, 12)
    respond = partial(h.call, "respond_feud", feud_id=feud_id, accept=True)
    assert (await respond(1)).error_message.id == ERR_GUILD_WAR_FEUD_NOT_FOUND  # 不能自己替对方应战
    feud = (await respond(11)).feud
    assert feud.status == FEUD_STATUS_ACTIVE

    await h.duel(1, 11)
    assert h.purse.silver[1] == 3_750
    await h.duel(12, 2, BATTLE_OUTCOME_SIDE_B_WIN)
    score = (await h.call("get_overview", 1)).active_feud
    assert (score.issuer_wins, score.target_wins) == (2, 0)

    h.now_ms = feud.ends_at_ms  # 到点之后还要等在路上的结果
    waiting = await h.call("get_overview", 1)
    assert not waiting.HasField("active_feud") and not waiting.HasField("last_finished_feud")
    h.now_ms += FEUD_SETTLE_GRACE_SEC * 1000
    for player_id in (1, 11):
        done = (await h.call("get_overview", player_id)).last_finished_feud
        assert (done.status, done.winner_guild_id) == (FEUD_STATUS_FINISHED, mine)
    assert len(h.notifier.sent(ALERT_FEUD_ENDED)) == 1
    assert (await issue(1)).error_message.id == ERR_GUILD_WAR_FEUD_COOLDOWN


@war_case
async def test_a_declined_or_unanswered_feud_frees_both_guilds(h):
    mine, theirs = await h.guild("青云", 1), await h.guild("烈火", 11)
    issue = partial(h.call, "issue_feud", 1, target_guild_id=theirs)
    declined = (await issue()).feud
    assert (await issue()).error_message.id == ERR_GUILD_WAR_FEUD_ALREADY_ACTIVE
    await h.call("respond_feud", 11, feud_id=declined.feud_id, accept=False)
    unanswered = (await issue()).feud  # 被拒的战书不计冷却
    h.now_ms = unanswered.accept_deadline_ms
    late = await h.call("respond_feud", 11, feud_id=unanswered.feud_id, accept=True)
    assert late.error_message.id == ERR_GUILD_WAR_FEUD_NOT_FOUND
    assert not (await issue()).error_message.id  # 过期的也不计

    nobody = 999_999
    elsewhere = await h.guild("远客", 21, zone_id=ZONE + 1)  # 别区的帮碰不上面
    for target_id in (nobody, elsewhere):
        refused = await h.call("issue_feud", 1, target_guild_id=target_id)
        assert refused.error_message.id == ERR_GUILD_WAR_FEUD_INVALID_TARGET
    with pytest.raises(GuildWarRejectedError) as refused:  # 查完名字之后对方才解散
        await h.war.repo.issue_feud(actor(1), FeudRow(feud_id=1, issuer_guild_id=mine, target_guild_id=nobody), h.now_ms)
    assert refused.value.tip_id == ERR_GUILD_WAR_FEUD_INVALID_TARGET


@war_case
async def test_disbanding_closes_the_open_feud_and_frees_the_other_guild(h):
    """约战的一方解散：没应的战书作废，正在打的当场判对手赢，对手马上能再接战书；到点只等结果的不动。"""
    theirs = await h.guild("烈火", 11)

    async def challenged_by(leader):
        guild_id = await h.guild(f"青云{leader}", leader)
        issued = await h.call("issue_feud", leader, target_guild_id=theirs)
        assert not issued.error_message.id
        return guild_id, issued.feud.feud_id

    async def disband(leader, guild_id):
        return (await h.store.disband_guild(actor(leader), guild_id, h.now_ms)).forfeited_feud

    accept = partial(h.call, "respond_feud", 11, accept=True)

    guild_id, feud_id = await challenged_by(1)
    assert await disband(1, guild_id) is None
    assert (await h.row(FEUD, feud_id)).status == FEUD_STATUS_EXPIRED

    guild_id, feud_id = await challenged_by(2)
    await accept(feud_id=feud_id)
    forfeited = await disband(2, guild_id)
    assert forfeited == await h.row(FEUD, feud_id)
    assert (forfeited.status, forfeited.winner_guild_id, forfeited.ends_at_ms) == (
        FEUD_STATUS_FINISHED, theirs, h.now_ms
    )

    guild_id, feud_id = await challenged_by(3)
    h.now_ms = (await accept(feud_id=feud_id)).feud.ends_at_ms
    assert await disband(3, guild_id) is None
    assert (await h.row(FEUD, feud_id)).status == FEUD_STATUS_ACTIVE

    h.now_ms += FEUD_SETTLE_GRACE_SEC * 1000
    guild_id, feud_id = await challenged_by(4)
    await accept(feud_id=feud_id)
    assert (await disband(11, theirs)).winner_guild_id == guild_id  # 收书方解散也一样


@war_case
async def test_a_death_duel_is_written_on_both_walls_once(h):
    mine, theirs = await h.guild("青云", 1), await h.guild("烈火", 11)
    event = PROTOCOL.message(
        "contracts.kafka.BattleResultEvent",
        battle_id=5,
        match_mode=MATCH_MODE_JIANGHU_DUEL,
        outcome=1,
        total_rounds=9,
        finished_at_ms=h.now_ms,
        jianghu_duel_context={
            "writ_tier": 2,
            "team_size": 1,
            "side_a_guild_id": mine,
            "side_a_guild_name": "青云",
            "side_b_guild_id": theirs,
            "side_b_guild_name": "烈火",
            "challenger_captain_name": name_of(1),
            "target_captain_name": name_of(11),
        },
    )
    assert await h.war.record_jianghu_duel_result(event)
    assert not await h.war.record_jianghu_duel_result(event)
    for player_id, rival, tally, enemy in ((1, theirs, (1, 0, 0), 11), (11, mine, (0, 1, 0), 1)):
        wall = await h.call("get_jianghu_grudge_wall", player_id)
        (summary,), (record,) = wall.rivals, wall.recent_records
        assert (summary.rival_guild_id, summary.wins, summary.losses, summary.draws) == (rival, *tally)
        assert (record.total_rounds, record.rival_captain_name) == (9, name_of(enemy))


@war_case
async def test_the_overview_collects_what_the_panel_needs(h):
    await h.guild("青云", 1)
    theirs = await h.guild("烈火", 11, 12)
    await h.set_leyline(2, owner_guild_id=theirs, banner_hp=500)
    await h.call("register_garrison", 11, action=GARRISON_REGISTER)
    await h.call("set_stance", 12, set_open_challenge=True)
    await h.duel(11, 1)
    bounty_id = (await _post_bounty(h, 1, 11)).bounty.bounty_id

    view = await h.call("get_overview", 1)
    assert (view.gold_leyline_id, view.gold_leyline_ends_at_ms) == (3, START_MS + HOUR_MS)
    assert view.next_weekly_reset_ms == START_MS + 61 * HOUR_MS
    leyline = view.leylines[1]
    assert (leyline.owner_guild_name, leyline.banner_hp, leyline.garrison_count) == ("烈火", 500, 1)
    assert (leyline.recommended_scene_id, leyline.recommended_channel_no) == (340, 2)
    assert [(target.player_id, target.guild_name, target.party_size) for target in view.live_targets] == [
        (12, "烈火", 1)
    ]
    (log,), (enemy,), (bounty,) = view.recent_logs, view.enemies, view.bounties
    assert (log.self_participated, list(log.attacker_names)) == (True, [name_of(11)])
    assert (enemy.player_id, enemy.victim_player_id) == (11, 1)
    assert (enemy.can_post_bounty, enemy.blocked_tip_id) == (False, ERR_GUILD_WAR_BOUNTY_ALREADY_ACTIVE)
    assert (bounty.bounty_id, bounty.target_name, bounty.can_direct_attack) == (bounty_id, name_of(11), True)
    assert list(view.banner_honor.rival_guild_ids) == [theirs]
    assert view.contribution_balance == 35


# -- 集群形态的场景事实 --------------------------------------------------------------------------------


class _Redis(dict):
    async def get(self, key):
        return self[key] if key in self else None

    async def mget(self, keys):
        return [await self.get(key) for key in keys]


def test_the_cluster_world_reads_scenes_from_redis_and_snapshots_from_the_scene_node():
    location = PROTOCOL.message("storage.PlayerLocation", scene_id=9_002, zone_id=ZONE)
    channels = PROTOCOL.message(
        "SceneChannelDirectory",
        channels=[{"scene_id": 9_001, "channel_no": 1, "state": 3}, {"scene_id": 9_002, "channel_no": 2, "state": 1}],
    )
    player_redis = _Redis({"player:{1}:location": location.SerializeToString(), "battle:lock:{1}": b"77"})
    control_redis = _Redis({f"world_channel_directory:{{ctl:{ZONE}}}:34": channels.SerializeToString()})
    asked = []

    async def scene_call(path, body, **_):
        asked.append((path, PROTOCOL.parse("CaptureGarrisonSnapshotRequest", body).player_id))
        return PROTOCOL.message("CaptureGarrisonSnapshotResponse", snapshot={"player_id": 1}).SerializeToString()

    class Scenes:
        async def resolve(self, player_id):
            return (SceneTarget(endpoint="scene", call=scene_call), False) if player_id == 1 else (None, True)

    async def run():
        world = ClusterWarWorld(PROTOCOL, player_redis, control_redis, Scenes())
        assert await world.player_scene(1, ZONE) == PlayerScene(True, 34, 2, 9_002, ZONE)
        assert await world.player_scene(2, ZONE) == PlayerScene()
        assert (await world.battle_id_of(1), await world.battle_id_of(2)) == (77, 0)
        assert await world.recommended_channel(ZONE, 34) == (9_002, 2)  # 1 线满了，推荐还进得去的
        assert await world.recommended_channel(ZONE, 9000) == (0, 0)
        assert (await world.capture_garrison_snapshot(1)).snapshot.player_id == 1
        assert asked == [("/scene_node.SceneNodeGrpc/CaptureGarrisonSnapshot", 1)]
        assert await world.capture_garrison_snapshot(2) is None

        async def broken(_key):
            raise ConnectionError("redis is down")

        player_redis.get = broken  # 读不到就报错，不能当成不在线、没在打
        for lookup in (world.player_scene(1, ZONE), world.battle_id_of(1)):
            with pytest.raises(ConnectionError):
                await lookup

    asyncio.run(run())
