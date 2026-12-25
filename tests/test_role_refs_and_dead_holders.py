"""账号索引只在能证明陈旧时才删，以及寄售里已经死掉的 Scene 不会把角色卡住。跑的是 sqlite 上真正的 ``SqlStore``。"""

import uuid

import pytest

from data_service_fakes import STORAGE, another_replica
from test_role_removal import MINUTE, PROTOCOL, begin, scenario
from xuanming.data_service.errors import Conflict, Full, Missing, NotCommitted, RetryLater
from xuanming.data_service.model import (
    DELETION_SOURCE_USER,
    TRADE_CANCELLED,
    TRADE_CANCEL_PENDING,
    TRADE_FREEZING,
    TRADE_FROZEN,
)
from xuanming.data_service.sql_refs import REF_ACTIVE, REF_PENDING

LATER = 6 * MINUTE


def refs(world, account="acct"):
    return world.rows("SELECT player_id,state,held_reason FROM account_role_ref WHERE account=? ORDER BY player_id", account)


def writer_row(world, player_id=11):
    return world.saves.db.execute("SELECT owner_epoch,holder_instance,released FROM player_store WHERE player_id=? AND kind=0",
                                  (player_id,)).fetchone()


async def crash_before_commit(world, player_id, account="acct"):
    """建角写了索引和初始存档之后进程没了，角色行没提交。"""
    commit, world.store._commit_role = world.store._commit_role, None
    try:
        with pytest.raises(TypeError):
            await world.role(player_id, account)
    finally:
        world.store._commit_role = commit


async def sweep(world, skew_ms=LATER):
    world.pool.clock_skew_ms += skew_ms
    await world.store.maintain()


# -- 索引 ------------------------------------------------------------------------------------------


def test_an_abandoned_create_gives_its_slot_back_and_the_late_commit_is_refused():
    async def work(world):
        await crash_before_commit(world, 11)
        assert refs(world) == [(11, REF_PENDING, "")]
        await sweep(world, 4 * MINUTE)
        assert refs(world) == [(11, REF_PENDING, "")]  # 还可能是挂住的请求
        await sweep(world, 2 * MINUTE)
        assert refs(world) == [] and world.rows("SELECT account,owner_revision FROM account_role") == [("", 1)]
        with pytest.raises(Conflict):  # 迟到的提交撞上墓碑
            await world.role(11)
        assert refs(world) == []

    scenario(work)


@pytest.mark.parametrize("evidence", ["store_saved", "name_bound", "ref_active", "no_route", "storage_not_listed"])
def test_a_create_that_shows_committed_evidence_is_held_for_a_human_until_the_role_is_back(evidence):
    async def work(world):
        await crash_before_commit(world, 11)
        if evidence == "store_saved":
            world.saves.db.execute("UPDATE player_store SET save_seq=9 WHERE player_id=11 AND kind=4")
        elif evidence == "name_bound":
            await world.store.reserve_name(11, "旧名", "旧名", 1)
            world.pool.db.execute("UPDATE player_name SET bound_ms=5")
        elif evidence == "ref_active":
            world.store.shards.account("other").db.execute(
                "INSERT INTO account_role_ref(account,player_id,state,nonce,created_ms) VALUES ('other',11,2,1,1)")
        elif evidence == "no_route":
            world.pool.db.execute("DELETE FROM player_route")
        else:
            world.store.storage_pools = {STORAGE + 1: world.saves}
        await sweep(world)
        assert refs(world) == [(11, REF_PENDING, evidence)] and not world.rows("SELECT * FROM account_role")
        await sweep(world)  # 复核名额里轮着重判，还留着
        assert refs(world) == [(11, REF_PENDING, evidence)]
        role = PROTOCOL.message("AccountSimplePlayer", player_id=11, zone_id=1).SerializeToString()
        world.store.shards.player(11).db.execute(
            "INSERT INTO account_role(player_id,account,role_proto,owner_revision,updated_ms,"
            "initial_player_commit,fence_version) VALUES (11,'acct',?,1,1,1,1)", (role,))
        await sweep(world)
        assert refs(world) == [(11, REF_ACTIVE, "")]  # 角色行补回来了，标记自己摘掉

    scenario(work)


def test_a_create_that_fails_before_its_commit_returns_the_slot_at_once():
    async def work(world):
        def down(sql):
            if sql.startswith("INSERT INTO player_store"):
                raise RuntimeError("injected")

        world.saves.before_execute = down
        with pytest.raises(NotCommitted):
            await world.role(11)
        assert refs(world) == []

    scenario(work)


def test_a_full_account_first_drops_slots_that_are_provably_stale():
    async def work(world):
        world.store.max_roles = 2
        for player_id in (11, 12):
            await world.role(player_id)
        with pytest.raises(Full):
            await world.role(13)
        assert [player for player, _, _ in refs(world)] == [11, 12]
        world.pool.db.execute("UPDATE account_role SET account='other' WHERE player_id=11")  # 已经过户走了
        await world.role(13)
        assert refs(world) == [(12, REF_ACTIVE, ""), (13, REF_ACTIVE, "")]

        # 证明没读成时不能说是满了
        read_owner = world.store._read_owner

        async def broken(player_id):
            if player_id in (12, 13):
                raise ConnectionError("player shard down")
            return await read_owner(player_id)

        world.store._read_owner = broken
        with pytest.raises(Exception) as caught:
            await world.role(14)
        assert not isinstance(caught.value, Full)

    scenario(work)


def test_a_second_create_attempt_keeps_the_first_ones_row_and_a_taken_id_frees_the_slot():
    async def work(world):
        await crash_before_commit(world, 11)
        (nonce,), = world.rows("SELECT nonce FROM account_role_ref")
        await crash_before_commit(world, 11)
        assert world.rows("SELECT nonce FROM account_role_ref") == [(nonce,)]  # 上一次可能还在途，提交后靠它才看得见
        await world.role(11)
        assert refs(world) == [(11, REF_ACTIVE, "")]
        with pytest.raises(Conflict):
            await world.role(11, "other")
        assert refs(world, "other") == []

    scenario(work)


async def freeze(world, listing=101, revision=1, account="acct"):
    request = begin(listing, revision=revision)
    request.seller_account = account
    await world.store.begin_role_trade(request, b"\x02" * 32)
    receipt = await world.store.confirm_role_trade_freeze(PROTOCOL.message(
        "data_service.ConfirmAccountRoleTradeFreezeRequest", listing_id=listing, player_id=11, seller_account=account,
        expected_owner_revision=revision))
    assert receipt["state"] == TRADE_FROZEN


def transfer(tx_id, listing=101, seller="acct", buyer="buyer", revision=1):
    return PROTOCOL.message("data_service.TransferAccountRoleRequest", tx_id=tx_id, listing_id=listing, player_id=11,
                            seller_account=seller, buyer_account=buyer, expected_owner_revision=revision)


def cancel(listing=101):
    return PROTOCOL.message("data_service.CancelAccountRoleTradeRequest", listing_id=listing, player_id=11,
                            seller_account="acct", expected_owner_revision=1)


def test_a_purchase_in_flight_keeps_the_buyers_slot_and_blocks_finishing_the_buyers_deletion():
    async def work(world):
        await world.role(11)
        await freeze(world)
        store = world.store
        commit, store._lock_trade = store._lock_trade, None  # 占了买家名额之后、提交之前断掉
        with pytest.raises(TypeError):
            await store.transfer_role(transfer(1), b"\x03" * 32)
        store._lock_trade = commit
        await store.request_deletion("buyer", DELETION_SOURCE_USER, 0)
        assert await store.claim_deletions(8) == ["buyer"]
        await sweep(world)
        assert refs(world, "buyer") == [(11, REF_PENDING, "")]  # 寄售还是 FROZEN，这笔随时可能提交
        assert await store.finish_deletion("buyer") == (False, 1)
        receipt = await store.cancel_role_trade(cancel(), b"\x02" * 32)
        assert receipt["state"] == TRADE_CANCELLED
        assert await store.finish_deletion("buyer") == (True, 0) and refs(world, "buyer") == []

    scenario(work)


def test_replaying_an_old_sale_does_not_hide_a_role_that_was_bought_back():
    async def work(world):
        await world.role(11)
        store = world.store
        await freeze(world)
        await store.transfer_role(transfer(1), b"\x03" * 32)
        assert (refs(world), refs(world, "buyer")) == ([], [(11, REF_ACTIVE, "")])
        world.saves.db.execute("UPDATE player_store SET owner_epoch=5,save_seq=10 WHERE player_id=11")  # 买家玩过了
        await freeze(world, 102, 2, "buyer")
        await store.transfer_role(transfer(2, 102, "buyer", "acct", 2), b"\x04" * 32)
        assert (refs(world), refs(world, "buyer")) == ([(11, REF_ACTIVE, "")], [])
        again = await store.transfer_role(transfer(1), b"\x03" * 32)  # 第一笔的迟到重放
        assert again["buyer_account"] == "buyer"
        assert (refs(world), refs(world, "buyer")) == ([(11, REF_ACTIVE, "")], [])
        assert len(await store.read_account("acct", False)) == 1

    scenario(work)


def test_stale_rows_met_while_listing_roles_are_swept_and_corrupt_ones_are_not_guessed_at():
    async def work(world):
        await world.role(11)
        await world.role(12)
        world.pool.db.execute("UPDATE account_role SET account='other' WHERE player_id=11")
        world.pool.db.execute("DELETE FROM account_role WHERE player_id=12")
        assert await world.store.read_account("acct", False) == []
        await world.store.maintain()
        assert refs(world) == [(12, REF_ACTIVE, "")]  # ACTIVE 却没有角色行：库被人动过，留给人看
        assert not world.store._stale_refs

    scenario(work)


# -- 死掉的持有者 ----------------------------------------------------------------------------------


async def on_sale(world, *instances, incumbent="", epoch=9):
    """角色 11 登记在这些 Scene 上（代次都是 epoch），写权行的现任是 incumbent，再发起寄售。"""
    await world.role(11)
    for instance in instances:
        await world.store.register_admission(world.admission(11, 1, instance, owner_epoch=epoch), b"\x01" * 32)
    world.saves.db.execute("UPDATE player_store SET holder_instance=?,owner_epoch=? WHERE player_id=11 AND kind=0",
                           (incumbent, epoch if incumbent else 1))
    return await world.store.begin_role_trade(begin(), b"\x02" * 32)


def drained(receipt):
    return [holder["drained"] for holder in receipt["holders"]]


def test_a_crashed_scene_no_longer_blocks_the_sale_and_its_late_claim_is_fenced_off():
    async def work(world):
        dead = str(uuid.uuid4())
        receipt = await on_sale(world, dead)
        assert receipt["state"] == TRADE_FREEZING and drained(receipt) == [True]
        assert writer_row(world) == (10, "", 1)  # 迟到的认领带的是登记时的代次 9，会被判过期
        admission = world.rows("SELECT closed_through,length(close_digest) FROM account_role_admission")
        assert admission == [(1, 32)]  # 登记也关了，下一笔寄售不会再把它算进来
        ack = PROTOCOL.message("data_service.AckRoleTradeDrainRequest", seal=receipt["holders"][0]["seal"])
        await world.store.ack_role_trade_drain(ack, b"\x09" * 32)  # 其实没死、只是慢：迟到的真实 ACK 按成功重放
        frozen = await world.store.confirm_role_trade_freeze(PROTOCOL.message(
            "data_service.ConfirmAccountRoleTradeFreezeRequest", listing_id=101, player_id=11, seller_account="acct",
            expected_owner_revision=1))
        assert frozen["state"] == TRADE_FROZEN

    scenario(work)


def test_a_living_holder_is_left_alone_until_it_acknowledges_or_is_released():
    async def work(world):
        alive, dead = str(uuid.uuid4()), str(uuid.uuid4())
        receipt = await on_sale(world, alive, dead, incumbent=alive)
        assert drained(receipt) == [False, False] and writer_row(world) == (9, alive, 1)
        receipt = await world.store.cancel_role_trade(cancel(), b"\x02" * 32)
        assert receipt["state"] == TRADE_CANCEL_PENDING and writer_row(world)[1] == alive
        # 它后来也崩了，scene_manager 判死释放了写权行：重放取消就能收尾，角色解锁
        assert await world.store.release_dead_player_store_holder(11, 9)
        receipt = await world.store.cancel_role_trade(cancel(), b"\x02" * 32)
        assert receipt["state"] == TRADE_CANCELLED and drained(receipt) == [True, True]
        assert (await world.store.role_fence_state(11))["freeze_token"] == 0
        assert writer_row(world) == (10, "", 1)  # 写权行已经挡住它们，不再往上抬

    scenario(work)


def test_a_round_that_raced_or_crashed_never_kicks_a_new_holder_and_never_raises_twice():
    async def work(world):
        dead, fresh = str(uuid.uuid4()), str(uuid.uuid4())
        await world.role(11)
        await world.store.register_admission(world.admission(11, 1, dead, owner_epoch=9), b"\x01" * 32)
        read = world.store.read_player_store_holder

        async def claimed_meanwhile(player_id):
            seen = await read(player_id)
            world.saves.db.execute("UPDATE player_store SET holder_instance=?,claim_seq=claim_seq+1 WHERE player_id=11 AND kind=0",
                                   (fresh,))
            return seen

        world.store.read_player_store_holder = claimed_meanwhile
        receipt = await world.store.begin_role_trade(begin(), b"\x02" * 32)
        assert drained(receipt) == [False] and writer_row(world)[:2] == (1, fresh)  # 读完之后有人认领：这一轮不算数
        world.store.read_player_store_holder = read
        world.saves.db.execute("UPDATE player_store SET holder_instance='' WHERE player_id=11 AND kind=0")

        def crash(sql):
            if sql.startswith("UPDATE account_role_trade_holder SET drained=1"):
                raise RuntimeError("injected")

        world.pool.before_execute = crash
        with pytest.raises(RuntimeError):
            await world.store.begin_role_trade(begin(), b"\x02" * 32)
        world.pool.before_execute = None
        assert writer_row(world)[0] == 10  # 先抬了代次，还没记排空
        assert drained(await world.restart().begin_role_trade(begin(), b"\x02" * 32)) == [True]
        assert writer_row(world)[0] == 10

        # 已经写了东西之后的失败不能回确定的拒绝
        async def vanished(*_args):
            raise Missing("x")

        world.pool.db.execute("UPDATE account_role_trade_holder SET drained=0,ack_digest=''")
        world.store._mark_holders_drained = vanished
        with pytest.raises(RetryLater):
            await world.store.begin_role_trade(begin(), b"\x02" * 32)

    scenario(work)


def test_cancelling_without_holders_does_not_need_the_save_database():
    async def work(world):
        receipt = await on_sale(world)
        assert receipt["holders"] == []

        def down(_sql):
            raise ConnectionError("save database down")

        world.saves.before_execute = down
        assert (await world.store.cancel_role_trade(cancel(), b"\x02" * 32))["state"] == TRADE_CANCELLED

    scenario(work)


def test_a_role_without_a_known_save_database_keeps_waiting_for_the_real_ack():
    async def work(world):
        store = another_replica(world.store)
        receipt = await on_sale(world, str(uuid.uuid4()), incumbent="x")
        store.storage_pools = {}
        assert drained(receipt) == [True]  # 现任是别人：登记的这台写不了存档
        world.pool.db.execute("UPDATE account_role_trade_holder SET drained=0,ack_digest=''")
        assert (await store.cancel_role_trade(cancel(), b"\x02" * 32))["state"] == TRADE_CANCEL_PENDING

    scenario(work)
