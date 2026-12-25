"""删角、寄售、改名、外观投影这些多步流程中途断掉之后仍会做完。跑的是 sqlite 上真正的 ``SqlStore``。"""

import asyncio
import uuid

import pytest

from data_service_fakes import (STORAGE, Databases, FakeFences, another_replica, assert_every_row_is_in_its_shard,
                                sqlite_store)
from xuanming.data_service.errors import Conflict, Missing, NameConflict, RetryLater
from xuanming.data_service.model import (DELETION_DELETING, DELETION_NONE, DELETION_OUTCOME_BLOCKED, DELETION_OUTCOME_OK,
                                         DELETION_OUTCOME_RETRY, DELETION_PENDING, DELETION_SOURCE_ADMIN,
                                         DELETION_SOURCE_USER, RENAME_EXPIRED, RENAME_OK, TRADE_FREEZING, removal_token)
from xuanming.data_service.role_fence import (BLOCKED, CALLER, CLEAN, PARTICIPANTS, RETRY, SERVICE, FenceCoordinator)
from xuanming.data_service.sql_store import SqlStore
from xuanming.data_service.sql_trade import PREPARE_DEADLINE_MS
from xuanming.grpc_runtime import serve_grpc, verify_service_call
from xuanming.protocol import Protocol

PROTOCOL = Protocol()
MINUTE = 60_000


class World:
    """一套库和它上面的一个副本；``restart()`` 换一个新副本，内存里的东西都丢掉。"""

    def __init__(self, store):
        self.store, self.pool, self.saves = store, Databases(store), store.storage_pools[STORAGE]

    @property
    def fences(self) -> FakeFences:
        return self.store.fences

    def restart(self) -> SqlStore:
        self.store = another_replica(self.store)
        return self.store

    def rows(self, sql, *args):
        return self.pool.execute(sql, args)

    async def role(self, player_id, account="acct", name="", **fields):
        await self.store.register_zone(player_id, 1, STORAGE)
        if name:
            await self.store.reserve_name(player_id, name, name, self.pool.now_ms())
        await self.store.create_role(account, PROTOCOL.message(
            "AccountSimplePlayer", player_id=player_id, class_id=1, gender=1, zone_id=1, name=name,
            appearance_id="01_hero", **fields))

    def admission(self, player_id, generation=1, instance=None, **fields):
        return PROTOCOL.message("common.base.RoleAdmissionIdentity", **dict(
            player_id=player_id, scene_instance_id=instance or str(uuid.uuid4()), generation=generation,
            owner_revision=1, owner_epoch=1, scene_node_id="scene-1", scene_id=7, zone_id=1, session_id=1,
            login_generation=1) | fields)


def scenario(work):
    """目录不分片、分 64 片各跑一遍。"""
    async def main(shards):
        world = World(await sqlite_store(PROTOCOL, shards))
        await work(world)
        assert_every_row_is_in_its_shard(world.store)

    for shards in (1, 64):
        asyncio.run(main(shards))


async def open_recall(world, player_id):
    """删角、寄售、注销之前的试探会不会被没结束的 GM 回收挡住。"""
    return await world.store.prepare_recall_freeze({"player_id": player_id}, dry_run=True)


def test_account_wide_facts_are_kept_with_the_account_whatever_shard_its_roles_are_in():
    async def work(world):
        store = world.store
        for player_id, name in ((11, "甲"), (12, "乙"), (13, "丙")):
            await world.role(player_id, name=name)
        await world.role(21, account="other")
        assert world.rows("SELECT name FROM player_name WHERE bound_ms=0") == []  # 名字都绑上了

        # 可交易材料的 60 份上限是全账号的，一个角色确认过的不再重复算
        sync = store.sync_account_stage1_tradable
        assert [await sync(11, 40), await sync(12, 40), await sync(12, 40), await sync(13, 5)] == [
            (True, 40, 40), (True, 20, 60), (True, 20, 60), (True, 0, 60)]
        assert await sync(21, 7) == (True, 7, 7) and await sync(99, 1) == (False, 0, 0)

        assert (await store.request_deletion("acct", DELETION_SOURCE_USER, MINUTE))["outcome"] == DELETION_OUTCOME_OK
        assert await store.account_deletion_state("acct") == DELETION_PENDING
        assert (await store.cancel_deletion("acct"))["lifecycle"]["deletion_state"] == DELETION_NONE
        assert await store.account_deletion_state("acct") == DELETION_NONE

    scenario(work)


def test_unfinished_purge_is_completed_by_another_instance_before_the_account_is_gone():
    async def work(world):
        await world.role(11, name="旧名")
        await world.store.upsert_channel_identity("acct", "wechat_minigame", "openid-1")
        assert (await world.store.request_deletion("acct", DELETION_SOURCE_USER, 0))["outcome"] == DELETION_OUTCOME_OK
        assert await world.store.claim_deletions(8) == ["acct"]
        assert await world.store.account_deletion_state("acct") == DELETION_DELETING

        world.fences.purge_ok = False
        await world.store.remove_roles("acct", [(11, 1)])  # 墓碑已提交，删角本身算成功
        with pytest.raises(Missing):
            await world.store.lookup_role(11)
        assert world.rows("SELECT player_id,account FROM account_role_removal") == [(11, "acct")]
        assert await world.store.finish_deletion("acct") == (False, 1)  # 数据没清完，不许走到注销完成

        second = world.restart()
        await second.maintain()  # 刚开始不久的不抢
        assert not second.fences.purged
        world.pool.clock_skew_ms = 6 * MINUTE
        await second.maintain()
        assert [(state["player_id"], state["account"]) for state in second.fences.purged] == [(11, "")]
        assert not world.rows("SELECT * FROM account_role_removal")
        assert not world.saves.db.execute("SELECT * FROM player_store").fetchall()
        assert not world.rows("SELECT * FROM player_name") and not world.rows("SELECT * FROM player_name_owner")

        assert await second.finish_deletion("acct") == (True, 0)
        assert not world.rows("SELECT * FROM account_directory") and not world.rows("SELECT * FROM account_channel_identity")
        with pytest.raises(Missing):  # 收尾之后才到的登录不能把 open_id 又写回来
            await second.upsert_channel_identity("acct", "wechat_minigame", "openid-1")

    scenario(work)


@pytest.mark.parametrize("statement", ["DELETE player_name FROM", "DELETE FROM player_store",
                                       "DELETE FROM account_role_rename", "UPDATE account_role SET account=''"])
def test_a_crash_at_any_step_leaves_a_todo_row_that_resumes(statement):
    async def work(world):
        await world.role(11, name="旧名")

        def crash(sql):
            if sql.startswith(statement.replace("DELETE player_name FROM", "DELETE FROM player_name")):
                raise RuntimeError("injected")

        world.pool.before_execute = world.saves.before_execute = crash
        try:
            await world.store.remove_roles("acct", [(11, 1)])
        except RuntimeError:
            assert statement.startswith("UPDATE")
        world.pool.before_execute = world.saves.before_execute = None
        assert world.rows("SELECT player_id FROM account_role_removal") == [(11,)]

        world.pool.clock_skew_ms = 6 * MINUTE
        assert await world.restart().resume_removals(5 * MINUTE, 64) == {
            "finished": 1, "abandoned": 0, "unsettled": 0, "failed": 0}
        assert not world.rows("SELECT * FROM account_role_removal") and not world.rows("SELECT * FROM player_name")
        assert not world.saves.db.execute("SELECT * FROM player_store").fetchall()

    scenario(work)


def test_removal_asks_every_participant_and_never_keeps_a_rejected_token():
    async def work(world):
        for player_id in (11, 12, 13):
            await world.role(player_id)
        store, fences = world.store, world.fences

        fences.prepare = (RETRY, [])
        with pytest.raises(RetryLater):  # 有一方没答上：令牌留着，角色还在
            await store.remove_roles("acct", [(11, 1)])
        frozen = await store.role_fence_state(11)
        assert (frozen["account"], frozen["freeze_token"], frozen["freeze_final"]) == ("acct", removal_token(11), False)
        assert fences.prepared == [frozen]

        fences.prepare = (BLOCKED, ["mail_asset_pending"])
        with pytest.raises(Conflict):
            await store.remove_roles("acct", [(11, 1)])
        thawed = await store.role_fence_state(11)
        assert (thawed["freeze_token"], thawed["version"]) == (0, frozen["version"] + 1)
        assert fences.pushed == [thawed] and not world.rows("SELECT * FROM account_role_removal")

        # 问参与方的这段时间里又有实例进场：同样撤回令牌
        async def admitted(state, *, dry_run=False):
            await store.register_admission(world.admission(11), b"\x01" * 32)
            return CLEAN, []

        fences.ask = admitted
        with pytest.raises(Conflict):
            await store.remove_roles("acct", [(11, 1)])
        assert (await store.role_fence_state(11))["freeze_token"] == 0
        del fences.ask

        # 一批里前面的已经删了，后面的再被拒也不能回确定的拒绝
        fences.prepare = (CLEAN, [])
        with pytest.raises(RetryLater):
            await store.remove_roles("acct", [(13, 2), (12, 1)])
        with pytest.raises(Missing):
            await store.lookup_role(12)
        with pytest.raises(Conflict):  # 11 还有实例在里面
            await store.remove_roles("acct", [(11, 1)])
        store.fences = None
        with pytest.raises(RetryLater):
            await store.remove_roles("acct", [(11, 1)])

    scenario(work)


def test_open_recall_and_unfinished_rename_block_the_removal():
    async def work(world):
        await world.role(11, name="旧名")
        world.pool.db.execute("INSERT INTO gm_recall_op(op_id,player_id,status,payload) VALUES (1,11,6,'')")
        assert await open_recall(world, 11) and not await open_recall(world, 12)

        def crash(sql):
            if sql.startswith("UPDATE player_name SET bound_ms"):
                raise RuntimeError("injected")

        world.pool.before_execute = crash
        renamed = await world.store.rename_role(11, 1, "新名", "新名", invalid=False, cooldown_ms=0,
                                                hold_ms=MINUTE, now_ms=world.pool.now_ms())
        world.pool.before_execute = None
        assert renamed["result"] == RENAME_OK  # 已提交，只是没收尾
        with pytest.raises(RetryLater):
            await world.store.remove_roles("acct", [(11, 1)])

        world.pool.clock_skew_ms = MINUTE
        assert await world.restart().resume_renames(30_000, 10 * MINUTE, 64) == {"finished": 1, "failed": 0}
        assert world.rows("SELECT name FROM player_name WHERE bound_ms>0 AND held_until_ms=0") == [("新名",)]
        assert world.rows("SELECT name FROM player_name WHERE held_until_ms>0") == [("旧名",)]
        await world.store.remove_roles("acct", [(11, 1)])
        assert not world.rows("SELECT * FROM account_role_rename")

    scenario(work)


def test_an_expired_rename_cannot_commit_and_gives_the_name_back():
    async def work(world):
        await world.role(11, name="旧名")
        store = world.store
        reserve = store._reserve_row

        async def slow_reserve(*args):  # 预留期间被后台作废
            world.pool.clock_skew_ms = 11 * MINUTE
            assert (await store.resume_renames(30_000, 10 * MINUTE, 64))["finished"] == 1
            return await reserve(*args)

        store._reserve_row = slow_reserve
        out = await store.rename_role(11, 1, "新名", "新名", invalid=False, cooldown_ms=0, hold_ms=0,
                                      now_ms=world.pool.now_ms())
        store._reserve_row = reserve
        assert out["result"] == RENAME_EXPIRED
        role = PROTOCOL.parse("AccountSimplePlayer", (await store.lookup_role(11)).role)
        assert role.name == "旧名" and world.rows("SELECT name FROM player_name") == [("旧名",)]

    scenario(work)


def test_a_name_reserved_by_a_rename_that_died_before_its_commit_is_given_back():
    async def work(world):
        await world.role(11, name="旧名")

        def crash(sql):
            if sql.startswith("UPDATE account_role SET role_proto"):
                raise RuntimeError("injected")

        world.pool.before_execute = crash
        with pytest.raises(RuntimeError, match="injected"):
            await world.store.rename_role(11, 1, "新名", "新名", invalid=False, cooldown_ms=0, hold_ms=0,
                                          now_ms=world.pool.now_ms())
        world.pool.before_execute = None
        assert ("新名",) in world.rows("SELECT name FROM player_name")
        world.pool.clock_skew_ms = 11 * MINUTE
        assert await world.restart().resume_renames(30_000, 10 * MINUTE, 64) == {"finished": 1, "failed": 0}
        assert world.rows("SELECT name FROM player_name") == [("旧名",)]

    scenario(work)


def test_two_reservations_racing_for_one_player_leave_only_the_first_name():
    async def work(world):
        store, now = world.store, world.pool.now_ms()
        await store.reserve_name(11, "甲", "甲", now)
        owned, stale = store._owned_norm, [None]

        async def read_before_the_first_one_landed(player_id):
            return stale.pop() if stale else await owned(player_id)

        store._owned_norm = read_before_the_first_one_landed
        with pytest.raises(NameConflict):
            await store.reserve_name(11, "乙", "乙", now)
        assert world.rows("SELECT name FROM player_name") == [("甲",)]

    scenario(work)


def begin(listing=101, player_id=11, revision=1):
    return PROTOCOL.message("data_service.BeginAccountRoleTradeRequest", listing_id=listing, player_id=player_id,
                            seller_account="acct", expected_owner_revision=revision)


def test_a_sale_refused_after_its_token_was_written_leaves_no_trace():
    async def work(world):
        await world.role(11)
        world.fences.prepare = (BLOCKED, ["guild_member"])  # 试探时还没有挂起，冻结时有了
        with pytest.raises(Conflict):
            await world.store.begin_role_trade(begin(), b"\x02" * 32)
        assert world.rows("SELECT * FROM account_role_trade") == []
        assert world.rows("SELECT prepare_token,trade_listing_id,fence_version FROM account_role") == [(0, 0, 3)]
        assert world.fences.pushed[-1]["freeze_token"] == 0

    scenario(work)


def test_trade_prepare_probes_first_and_withdraws_after_the_deadline():
    async def work(world):
        await world.role(11)
        store, fences, digest = world.store, world.fences, b"\x02" * 32

        fences.probe = (BLOCKED, ["guild_member"])
        with pytest.raises(Conflict):  # 注定被拒的不写令牌，不让参与方拦这名玩家
            await store.begin_role_trade(begin(), digest)
        assert not fences.prepared and not world.rows("SELECT * FROM account_role_trade")
        assert (await store.role_fence_state(11))["version"] == 1
        assert fences.probed[0]["freeze_token"] == 101 and not fences.probed[0]["freeze_final"]

        fences.probe, fences.prepare = (CLEAN, []), (RETRY, [])
        with pytest.raises(RetryLater):
            await store.begin_role_trade(begin(), digest)
        assert (await store.role_fence_state(11))["freeze_token"] == 101
        world.pool.clock_skew_ms = PREPARE_DEADLINE_MS + 1000
        assert await world.restart().abort_stale_preparing(64) == 1  # 没人重放的由后台撤销
        assert (await world.store.role_fence_state(11))["freeze_token"] == 0
        assert not world.rows("SELECT * FROM account_role_trade")

        receipt = await world.store.begin_role_trade(begin(), digest)
        assert receipt["state"] == TRADE_FREEZING
        final = await world.store.role_fence_state(11)
        assert (final["freeze_token"], final["freeze_final"]) == (101, True) and world.fences.pushed[-1] == final
        with pytest.raises(Conflict):
            await world.store.remove_roles("acct", [(11, 1)])
        with pytest.raises(Conflict):
            await world.store.register_admission(world.admission(11), b"\x01" * 32)

    scenario(work)


def test_deletion_request_needs_every_answer_and_admin_may_skip_the_guild_leader_rule():
    async def work(world):
        await world.role(11)
        store, fences = world.store, world.fences

        async def ask(source=DELETION_SOURCE_USER):
            out = await store.request_deletion("acct", source, 0)
            return out["outcome"], out["blockers"]

        fences.probe = (RETRY, [])
        assert await ask() == (DELETION_OUTCOME_RETRY, [])
        assert fences.probed[0]["freeze_token"] == removal_token(11)  # 参与方按删角令牌选判据
        store.fences = None
        assert await ask() == (DELETION_OUTCOME_RETRY, [])
        store.fences = fences
        fences.probe = (BLOCKED, ["guild_leader", "mail_asset_pending"])
        assert await ask() == (DELETION_OUTCOME_BLOCKED, [(11, "guild_leader"), (11, "mail_asset_pending")])
        assert await ask(DELETION_SOURCE_ADMIN) == (DELETION_OUTCOME_BLOCKED, [(11, "mail_asset_pending")])
        fences.probe = (BLOCKED, ["guild_leader"])
        assert (await ask(DELETION_SOURCE_ADMIN))[0] == DELETION_OUTCOME_OK

    scenario(work)


def test_appearance_projection_follows_the_committed_value():
    async def work(world):
        await world.role(11)
        store = world.store

        def commit(appearance_id):
            row = store.database_type(profile_component={"appearance_id": appearance_id}).SerializeToString()
            world.saves.db.execute("UPDATE player_store SET payload=? WHERE player_id=11 AND kind=4", (row,))

        async def replica():
            return PROTOCOL.parse("AccountSimplePlayer", (await store.lookup_role(11)).role).appearance_id

        commit("02_old")
        write = store._write_appearance

        async def raced(player_id, appearance_id):  # 读完存档、写目录之前又提交了一次
            commit("03_new")
            return await write(player_id, appearance_id)

        store._write_appearance = raced
        assert await store.update_role_appearance(11, "02_old") is True
        assert await replica() == "03_new"

        async def broken(player_id, appearance_id):
            await write(player_id, appearance_id)
            raise RuntimeError("commit outcome unknown")

        store._write_appearance = broken
        commit("04_next")
        with pytest.raises(RetryLater):  # 目录里可能停着没复核的值，要调用方重放
            await store.update_role_appearance(11, "04_next")

    scenario(work)


def test_closing_fence_covers_a_generation_that_never_landed():
    async def work(world):
        await world.role(11)
        store, instance = world.store, str(uuid.uuid4())

        def close(generation, **fields):
            return PROTOCOL.message(
                "data_service.CloseRoleAdmissionsRequest", player_id=11, scene_instance_id=instance, owner_revision=1,
                through_generation=generation, **fields)

        with pytest.raises(Missing):  # 不带原件只能关 SQL 里有的世代
            await store.close_admissions(close(1), b"\x03" * 32)
        first = world.admission(11, 1, instance)
        assert await store.close_admissions(close(1, identity=first), b"\x03" * 32) == 1
        with pytest.raises(Conflict):  # 迟到落地的同代登记被挡住
            await store.register_admission(first, b"\x01" * 32)

        assert await store.register_admission(world.admission(11, 2, instance), b"\x04" * 32) == 1
        with pytest.raises(Conflict):
            await store.close_admissions(close(3), b"\x05" * 32)
        third = world.admission(11, 3, instance, scene_node_id="scene-2")
        with pytest.raises(Conflict):  # 同一个进程不会换物理节点
            await store.close_admissions(close(3, identity=third), b"\x05" * 32)
        third.scene_node_id = "scene-1"
        assert await store.close_admissions(close(3, identity=third), b"\x05" * 32) == 3
        await store.remove_roles("acct", [(11, 1)])

        # 还是交易没排空的持有者：登记只能由排空 ACK 关
        await world.role(12)
        await store.register_admission(world.admission(12, 1, instance), b"\x06" * 32)
        world.saves.db.execute("UPDATE player_store SET holder_instance=? WHERE player_id=12 AND kind=0", (instance,))
        await store.begin_role_trade(begin(102, 12), b"\x07" * 32)
        request = close(1)
        request.player_id = 12
        with pytest.raises(Conflict):
            await store.close_admissions(request, b"\x08" * 32)

    scenario(work)


def test_coordinator_signs_and_merges_answers_over_grpc():
    async def main():
        secret, answers, seen = b"coordinator-secret-0123456789abcdef", {}, []

        def handler(method, response):
            async def handle(request, context, path):
                assert path == SERVICE + method
                assert verify_service_call(path, request, CALLER, FenceClock.now, secret)
                seen.append((method, request.state.player_id, getattr(request, "dry_run", None)))
                return PROTOCOL.message(f"rolefence.{response}", **answers.get(method, {}))
            return handle

        class FenceClock:
            now = 1_700_000_000_000

        server, port = await serve_grpc(PROTOCOL, "127.0.0.1:0", {"rolefence.RoleFenceParticipant": {
            method: handler(method, f"{method}Response")
            for method in ("PrepareRoleFreeze", "ApplyRoleFence", "PurgeRemovedRole")}}, pass_context=True)
        recall = False

        class Recall:
            async def prepare_recall_freeze(self, _state, _dry_run):
                return recall

            async def apply_recall_fence(self, state):
                applied.append(state)

        applied = []
        with pytest.raises(ValueError):  # 少一方就不装配
            FenceCoordinator(PROTOCOL, {"guild": "127.0.0.1:1"}, secret, recall=Recall())
        fences = FenceCoordinator(PROTOCOL, dict.fromkeys(PARTICIPANTS, f"127.0.0.1:{port}"), secret,
                                  recall=Recall(), clock_ms=lambda: FenceClock.now)
        state = dict(player_id=11, account="acct", owner_revision=1, freeze_token=5, version=2, home_zone=1,
                     freeze_final=False)
        assert await fences.ask(state) == (RETRY, [])  # 既没通过也没说原因，不算通过
        answers["PrepareRoleFreeze"] = {"clean": True}
        assert await fences.ask(state) == (CLEAN, [])
        recall = True
        assert await fences.ask(state, dry_run=True) == (BLOCKED, ["gm_recall_op"])
        answers["PrepareRoleFreeze"] = {"blocker": "trade_open"}
        assert (await fences.ask(state))[1] == ["trade_open"] * 6 + ["gm_recall_op"]
        assert await fences.purge(state)
        answers["PurgeRemovedRole"] = {"retry": True}
        assert not await fences.purge(state)
        fences.push(state)
        async with asyncio.timeout(5):
            while sum(item[0] == "ApplyRoleFence" for item in seen) < 6:
                await asyncio.sleep(0.01)
        assert [item for item in seen if item[0] == "ApplyRoleFence"] == [("ApplyRoleFence", 11, None)] * 6
        await server.stop(0)
        assert await fences.ask(state) == (BLOCKED, ["gm_recall_op"])
        recall = False
        assert await fences.ask(state) == (RETRY, [])
        await fences.close()

    asyncio.run(main())
