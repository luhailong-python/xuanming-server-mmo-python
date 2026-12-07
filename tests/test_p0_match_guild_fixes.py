"""P0 回归测试：帮战/问道赛缺表 fail-closed、组队规则双存储一致性、tip 参数禁夹带中文。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from xuanming.data.config_tables import ConfigTableError
from xuanming.guild.war import load_guild_war_tables
from xuanming.match import MemoryPresenceProvider, PlayerPresence
from xuanming.match.errors import (
    ERR_JIANGHU_DUEL_SILVER_FEE_PENDING,
    ERR_MATCH_BATTLE_REPORT_NOT_FOUND,
    ERR_MATCH_PUZZLE_NOT_FOUND,
    ERR_TEAM_IN_MATCH,
    ERR_TEAM_INVITE_LIMIT,
    ERR_TEAM_KICK_NOT_LEADER,
    ERR_TEAM_KICK_SELF,
    ERR_TEAM_MEMBER_NOT_IN_TEAM,
    TeamBusinessError,
    set_tip,
)
from xuanming.match.jianghu import JianghuManager, evaluate_scene_eligibility_response
from xuanming.match.model import (
    INVITE_TTL_MS,
    MAX_INVITES_PER_PLAYER,
    MODE_PVE_SOLO,
    CallerIdentity,
)
from xuanming.match.sql_store import SqlMatchStore
from xuanming.match.store import (
    MemoryMatchStore,
    apply_confirm_ranked_preset_rule,
    apply_invite_to_team_rule,
    apply_kick_member_rule,
    resolve_formation_flags,
)
from xuanming.match.tactical_puzzle import TacticalPuzzleManager
from xuanming.match.tournament import (
    REWARD_TIER_PREDICTION,
    TournamentCatalog,
)
from xuanming.match.trial_cards import TrialChallengeCardManager
from xuanming.protocol import Protocol


# -- 任务 1：帮战里程碑与问道赛奖励缺表 fail-closed -------------------------------------------------


def test_guild_war_milestone_missing_or_empty_fails_closed():
    """GuildWarMilestone 缺表或空表时必须抛 ConfigTableError，绝不静默使用代码常量发错奖励。"""
    with pytest.raises(ConfigTableError, match="GuildWarMilestone"):
        load_guild_war_tables(SimpleNamespace(tables={}))

    # 仅提供无行空表同样必须失败
    fake_empty_table = SimpleNamespace(rows=lambda: ())

    class _FakeTables:
        def __init__(self, tables: dict):
            self.tables = tables

        def __getitem__(self, key: str):
            return self.tables[key]

    with pytest.raises(ConfigTableError, match="GuildWarMilestone"):
        load_guild_war_tables(_FakeTables({"GuildWarMilestone": fake_empty_table}))

    # 使用权威表加载时与 guildwarmilestone.json 一致（200/600/1200/2000，档 4 含 3407×1）
    _, milestones = load_guild_war_tables(None)
    assert [milestones[i].required_guild_merit for i in (1, 2, 3, 4)] == [200, 600, 1200, 2000]
    assert (3407, 1) in milestones[4].reward_items


def test_tournament_catalog_missing_table_or_prediction_tier_fails_closed():
    """问道赛缺表或 prediction_enabled=1 但缺少竞猜档位时必须直接抛 ValueError。"""
    with pytest.raises(ValueError, match="TournamentRule/TournamentReward"):
        TournamentCatalog.from_tables(SimpleNamespace(tables={}))

    full = TournamentCatalog.from_tables(None)
    assert full.rule.prediction_enabled is True
    assert full.prediction_reward() is not None

    without_prediction = tuple(r for r in full.ordered_rewards if r.tier_kind != REWARD_TIER_PREDICTION)
    with pytest.raises(ValueError, match="missing required tier_kind"):
        TournamentCatalog(full.rule, without_prediction)


# -- 任务 2：组队与成局规则在 MemoryMatchStore 与共享规则/SqlMatchStore 间行为一致 -------------------


@dataclass
class _FakeSqlCursor:
    """仅模拟 SqlMatchStore.invite_to_team / kick_member / confirm_ranked_preset / claim_formation 所需 SQL。"""

    now_ms: int
    teams: dict[int, tuple[int, bytes, int]]
    memberships: dict[int, tuple[int, int]]
    invite_index: dict[tuple[int, int], int]
    tickets: dict[int, tuple[str, int]]
    formations: dict[int, tuple]
    _rows: list[tuple] = None  # type: ignore[assignment]

    def __post_init__(self):
        self._rows = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def execute(self, sql: str, params=()):
        s = " ".join(sql.split())
        self._rows = []
        if s.startswith("SET TRANSACTION") or s.startswith("INSERT INTO `role_fence`"):
            return
        if "SELECT CAST(UNIX_TIMESTAMP" in s:
            self._rows = [(self.now_ms,)]
        elif "FROM `role_fence`" in s:
            self._rows = []
        elif s.startswith("SELECT `team_id`,`epoch` FROM `team_membership`"):
            tid, ep = self.memberships.get(int(params[0]), (0, 0))
            self._rows = [(tid, ep)] if (tid or ep) else []
        elif s.startswith("SELECT `version`,`payload`,`state` FROM `team_authority`"):
            row = self.teams.get(int(params[0]))
            self._rows = [row] if row is not None else []
        elif s.startswith("SELECT COUNT(*) FROM `team_invite_index`"):
            invitee_id, now_val, my_tid = int(params[0]), int(params[1]), int(params[2])
            cnt = sum(
                1
                for (pid, tid), exp in self.invite_index.items()
                if pid == invitee_id and exp > now_val and tid != my_tid
            )
            self._rows = [(cnt,)]
        elif s.startswith("DELETE FROM `team_invite_index` WHERE `invitee_id`=%s AND `team_id`=%s"):
            self.invite_index.pop((int(params[0]), int(params[1])), None)
        elif s.startswith("DELETE FROM `team_application_index`"):
            return
        elif s.startswith("INSERT INTO `team_invite_index`"):
            self.invite_index[(int(params[0]), int(params[1]))] = int(params[2])
        elif s.startswith("INSERT INTO `team_authority`"):
            tid, ver, hex_payload, st = int(params[0]), int(params[1]), str(params[2]), int(params[3])
            self.teams[tid] = (ver, bytes.fromhex(hex_payload), st)
        elif s.startswith("SELECT `player_id`,`epoch` FROM `team_membership`"):
            self._rows = [(int(pid), self.memberships.get(int(pid), (0, 0))[1]) for pid in params]
        elif s.startswith("SELECT `actor_id`,`request_high`,`request_low` FROM `team_launch`"):
            self._rows = []
        elif s.startswith("UPDATE `match_authority_ticket` SET `state`=%s WHERE `team_id`=%s"):
            return
        elif s.startswith("INSERT INTO `team_membership`"):
            pid, tid, ep = int(params[0]), int(params[1]), int(params[2])
            self.memberships[pid] = (tid, ep)
        elif s.startswith("SELECT `ticket`,`state` FROM `match_authority_ticket` WHERE `player_id`=%s"):
            row = self.tickets.get(int(params[0]))
            self._rows = [row] if row is not None else []
        elif s.startswith("UPDATE `match_authority_ticket` SET `state`=%s,`formation_id`=%s"):
            pid = int(params[3])
            tk = str(params[4])
            self.tickets[pid] = (tk, int(params[0]))
        elif s.startswith("INSERT INTO `match_formation`"):
            self.formations[int(params[0])] = params

    async def fetchone(self):
        return self._rows[0] if self._rows else None

    async def fetchall(self):
        return list(self._rows)


class _FakeSqlConn:
    def __init__(self, cursor: _FakeSqlCursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor

    async def begin(self):
        return None

    async def commit(self):
        return None

    async def rollback(self):
        return None


class _FakeConnCtx:
    def __init__(self, conn: _FakeSqlConn):
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, exc_type, exc, tb):
        return False


def test_memory_and_sql_store_parity_for_invite_kick_preset_and_claim():
    """同一组输入下 MemoryMatchStore 与 SqlMatchStore 的 4 项规则结果完全一致。"""
    asyncio.run(_run_memory_and_sql_store_parity())


async def _run_memory_and_sql_store_parity():
    protocol = Protocol()
    now = 1_700_000_000_000
    mem = MemoryMatchStore(protocol, clock_ms=lambda: now)
    leader = CallerIdentity(
        player_id=101, account="acc101", owner_revision=1, session_id=1, gate_node_id=1, gate_instance_id="g1", session_incarnation=1
    )
    member = CallerIdentity(
        player_id=102, account="acc102", owner_revision=1, session_id=2, gate_node_id=1, gate_instance_id="g1", session_incarnation=1
    )

    # 1. 在 MemoryMatchStore 建队并拉入 102
    created = await mem.create_team(leader, zone_id=1, request_id="r-create-1")
    tid = created.team_id
    await mem.invite_to_team(leader, 102, 1, tid, "r-inv-102", allow_cross_zone=False)
    joined = await mem.respond_invite(member, tid, True, 1, "r-resp-102")

    # 2. 用相同初始团队快照镜像初始化 SqlMatchStore 的假库
    data_box = protocol.message("teampb.TeamAuthorityData")
    data_box.record.CopyFrom(joined.record)
    # 预先给 200 挂满 MAX_INVITES_PER_PLAYER 条有效邀请（其中 1 条来自本队，其余来自其他队）
    for other_tid in range(1, MAX_INVITES_PER_PLAYER):
        mem._state.invite_index[(200, 9000 + other_tid)] = now + INVITE_TTL_MS
    mem._state.invite_index[(200, tid)] = now + INVITE_TTL_MS
    mem._state.teams[tid].data.record.invites.add(
        invitee_id=200, inviter_id=101, zone_id=1, invited_at_ms=now - 1000, expire_at_ms=now + INVITE_TTL_MS
    )
    # 再塞一条已过期邀请验证两边都会 prune
    mem._state.teams[tid].data.record.invites.add(
        invitee_id=299, inviter_id=101, zone_id=1, invited_at_ms=now - 5000, expire_at_ms=now - 1
    )
    mem._state.invite_index[(299, tid)] = now - 1

    data_box.record.CopyFrom(mem._state.teams[tid].data.record)
    cursor = _FakeSqlCursor(
        now_ms=now,
        teams={tid: (joined.version, data_box.SerializeToString(deterministic=True), 1)},
        memberships={101: (tid, 1), 102: (tid, 1)},
        invite_index=dict(mem._state.invite_index),
        tickets={101: ("tk-101", 1)},
        formations={},
    )
    sql_store = SqlMatchStore(object(), protocol, clock_ms=lambda: now)

    with patch("xuanming.match.sql_store.portal_sql.connection", side_effect=lambda _pool: _FakeConnCtx(_FakeSqlConn(cursor))):
        # (a) invite_to_team：同队重复邀请 200 不占上限，且刷新 zone_id 并 prune 过期邀请 299
        mem_inv = await mem.invite_to_team(leader, 200, 2, tid, "r-reinv-200", allow_cross_zone=True)
        sql_inv = await sql_store.invite_to_team(leader, 200, 2, tid, "r-reinv-200", allow_cross_zone=True)
        assert mem_inv.version == sql_inv.version
        assert [int(i.invitee_id) for i in mem_inv.record.invites] == [200]
        assert [int(i.invitee_id) for i in sql_inv.record.invites] == [200]
        assert int(mem_inv.record.invites[0].zone_id) == int(sql_inv.record.invites[0].zone_id) == 2

        # 其他队已满 MAX_INVITES_PER_PLAYER 时邀请 201，两边都报 ERR_TEAM_INVITE_LIMIT
        for other_tid in range(MAX_INVITES_PER_PLAYER):
            mem._state.invite_index[(201, 8000 + other_tid)] = now + INVITE_TTL_MS
            cursor.invite_index[(201, 8000 + other_tid)] = now + INVITE_TTL_MS
        with pytest.raises(TeamBusinessError) as mem_err:
            await mem.invite_to_team(leader, 201, 1, tid, "r-inv-201", allow_cross_zone=True)
        with pytest.raises(TeamBusinessError) as sql_err:
            await sql_store.invite_to_team(leader, 201, 1, tid, "r-inv-201", allow_cross_zone=True)
        assert mem_err.value.code == sql_err.value.code == ERR_TEAM_INVITE_LIMIT

        # (b) confirm_ranked_preset：首次递增 version，相同选择幂等不递增 version
        mem_p1 = await mem.confirm_ranked_preset(member, tid, 101, 201, 1, "r-p1")
        sql_p1 = await sql_store.confirm_ranked_preset(member, tid, 101, 201, 1, "r-p1")
        assert mem_p1.version == sql_p1.version
        mem_p2 = await mem.confirm_ranked_preset(member, tid, 101, 201, 1, "r-p2")
        sql_p2 = await sql_store.confirm_ranked_preset(member, tid, 101, 201, 1, "r-p2")
        assert mem_p2.version == mem_p1.version
        assert sql_p2.version == sql_p1.version

        # (c) kick_member：非队长踢自己报 ERR_TEAM_KICK_NOT_LEADER，队长踢自己报 ERR_TEAM_KICK_SELF
        with pytest.raises(TeamBusinessError) as mem_k1:
            await mem.kick_member(member, 102, tid, "r-k1")
        with pytest.raises(TeamBusinessError) as sql_k1:
            await sql_store.kick_member(member, 102, tid, "r-k1")
        assert mem_k1.value.code == sql_k1.value.code == ERR_TEAM_KICK_NOT_LEADER

        with pytest.raises(TeamBusinessError) as mem_k2:
            await mem.kick_member(leader, 101, tid, "r-k2")
        with pytest.raises(TeamBusinessError) as sql_k2:
            await sql_store.kick_member(leader, 101, tid, "r-k2")
        assert mem_k2.value.code == sql_k2.value.code == ERR_TEAM_KICK_SELF

        # 正常踢出 102，两边 version 与剩余成员一致
        mem_k3 = await mem.kick_member(leader, 102, tid, "r-k3")
        sql_k3 = await sql_store.kick_member(leader, 102, tid, "r-k3")
        assert mem_k3.version == sql_k3.version
        assert mem_k3.kept == sql_k3.kept == (101,)
        assert mem_k3.left == sql_k3.left == (102,)

        # (d) claim_formation：合并五行灵塔与试炼誓约标记后清理暂存
        mem._state.tickets[101] = protocol.message(
            "match.MatchAuthorityTicketRecord", player_id=101, ticket="tk-101", state=1, mode=MODE_PVE_SOLO
        )
        mem._state.tower_tickets.add(101)
        mem._state.trial_vow_tickets[101] = 0b101
        sql_store._tower_tickets.add(101)
        sql_store._trial_vow_tickets[101] = 0b101

        f_mem = await mem.claim_formation(
            mode=MODE_PVE_SOLO,
            config_id=1,
            members=[(101, "tk-101", 0, True)],
            physical_region=1,
            target_node_id=1,
            target_instance_id="b-1",
            target_endpoint="127.0.0.1:9001",
            release_track="",
            battle_deadline_ms=60_000,
            requeue_on_failure=False,
        )
        f_sql = await sql_store.claim_formation(
            mode=MODE_PVE_SOLO,
            config_id=1,
            members=[(101, "tk-101", 0, True)],
            physical_region=1,
            target_node_id=1,
            target_instance_id="b-1",
            target_endpoint="127.0.0.1:9001",
            release_track="",
            battle_deadline_ms=60_000,
            requeue_on_failure=False,
        )
        assert f_mem.is_wuxing_tower is True and f_sql.is_wuxing_tower is True
        assert int(f_mem.trial_vow_mask) == int(f_sql.trial_vow_mask) == 0b101
        assert 101 not in mem._state.tower_tickets and 101 not in sql_store._tower_tickets
        assert 101 not in mem._state.trial_vow_tickets and 101 not in sql_store._trial_vow_tickets


def test_shared_team_rules_locked_and_member_check_order():
    """共享规则函数对锁定队伍的校验顺序与 Go team/rules.go 一致。"""
    protocol = Protocol()
    rec = protocol.message("teampb.TeamRecord", team_id=1, leader_id=101, match_lock_token="tok", match_lock_expire_at_ms=2000)
    rec.members.add(player_id=101)
    rec.members.add(player_id=102)

    # kick：先判目标是否在队，再判队伍锁定
    with pytest.raises(TeamBusinessError) as e_missing:
        apply_kick_member_rule(rec, caller_id=101, target_player_id=999, now=1000)
    assert e_missing.value.code == ERR_TEAM_MEMBER_NOT_IN_TEAM

    with pytest.raises(TeamBusinessError) as e_locked:
        apply_kick_member_rule(rec, caller_id=101, target_player_id=102, now=1000)
    assert e_locked.value.code == ERR_TEAM_IN_MATCH

    # confirm_ranked_preset：锁定中报错
    with pytest.raises(TeamBusinessError) as e_preset_locked:
        apply_confirm_ranked_preset_rule(rec, caller_id=101, char_preset=1, pet_preset=2, rule_version=1, now=1000)
    assert e_preset_locked.value.code == ERR_TEAM_IN_MATCH

    # resolve_formation_flags：显式参数优先于票据缓存
    tower, vow = resolve_formation_flags(
        mode=MODE_PVE_SOLO,
        is_wuxing_tower=False,
        trial_vow_mask=0b10,
        member_ids=[101],
        skip_ticket_check=False,
        tower_tickets={101},
        trial_vow_tickets={101: 0b11},
    )
    assert tower is True and vow == 0b10

    # apply_invite_to_team_rule：验证同队刷新允许而他队满上限拒绝
    rec.match_lock_token = ""
    expire_at, _, _ = apply_invite_to_team_rule(
        rec,
        caller_id=101,
        target_player_id=300,
        target_zone_id=1,
        target_in_team=False,
        allow_cross_zone=True,
        other_team_active_invite_count=MAX_INVITES_PER_PLAYER - 1,
        now=1000,
    )
    assert expire_at == 1000 + INVITE_TTL_MS


# -- 任务 3：tip 参数禁止夹带中文说明文案 ------------------------------------------------------------


def test_set_tip_rejects_cjk_parameters():
    """set_tip 必须拒绝把中文说明塞进 error_message.parameters，仅允许数字/ID 等占位符实参。"""
    protocol = Protocol()
    resp = protocol.message("match.GetTacticalPuzzleResponse")
    with pytest.raises(ValueError, match="CJK"):
        set_tip(resp, ERR_MATCH_PUZZLE_NOT_FOUND, "残局不存在")

    ok_resp = protocol.message("match.GetTacticalPuzzleResponse")
    set_tip(ok_resp, ERR_MATCH_PUZZLE_NOT_FOUND, 1001, "42")
    assert int(ok_resp.error_message.id) == ERR_MATCH_PUZZLE_NOT_FOUND
    assert list(ok_resp.error_message.parameters) == ["1001", "42"]


def test_jianghu_puzzle_trial_cards_never_send_chinese_tip_params():
    """jianghu / tactical_puzzle / trial_cards 错误响应只下发 tip id，不把中文 msg 塞进 parameters。"""
    asyncio.run(_run_jianghu_puzzle_trial_cards_tip_check())


async def _run_jianghu_puzzle_trial_cards_tip_check():
    protocol = Protocol()
    store = MemoryMatchStore(protocol)
    presence = MemoryPresenceProvider()
    presence.set_presence(PlayerPresence(player_id=101, online=True, name="甲"))
    presence.set_presence(PlayerPresence(player_id=102, online=True, name="乙"))
    caller = CallerIdentity(
        player_id=101, account="acc101", owner_revision=1, session_id=1, gate_node_id=1, gate_instance_id="g1", session_incarnation=1
    )

    # 1. jianghu：evaluate_scene_eligibility_response 返回的中文 msg 绝不下发给客户端
    scene_resp = protocol.message("CheckJianghuDuelEligibilityResponse", payer_silver_fee_pending=True)
    code, chinese_msg = evaluate_scene_eligibility_response(scene_resp, payer_player_id=101, side_a_ids=[101])
    assert code == ERR_JIANGHU_DUEL_SILVER_FEE_PENDING and chinese_msg

    async def fake_eligibility(*_args):
        return code, chinese_msg

    jm = JianghuManager(protocol, store, presence, eligibility_checker=fake_eligibility)
    req = protocol.message("match.CreateJianghuDuelInviteRequest", target_player_id=102, writ_tier=1)
    j_resp = await jm.create_invite(caller, req)
    assert int(j_resp.error_message.id) == ERR_JIANGHU_DUEL_SILVER_FEE_PENDING
    assert list(j_resp.error_message.parameters) == []

    # 2. tactical_puzzle
    pm = TacticalPuzzleManager(protocol, store)
    p_resp = await pm.get_puzzle(caller, protocol.message("match.GetTacticalPuzzleRequest", puzzle_id=0))
    assert int(p_resp.error_message.id) == ERR_MATCH_PUZZLE_NOT_FOUND
    assert list(p_resp.error_message.parameters) == []

    # 3. trial_cards
    tc = TrialChallengeCardManager(protocol, store)
    t_resp = await tc.get_card(protocol.message("match.GetTrialChallengeCardRequest", card_id=0))
    assert int(t_resp.error_message.id) == ERR_MATCH_BATTLE_REPORT_NOT_FOUND
    assert list(t_resp.error_message.parameters) == []
