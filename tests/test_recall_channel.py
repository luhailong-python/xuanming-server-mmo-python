"""GM 批量回收真的派出去、扣到、记账：sqlite 上真正的 ``SqlStore`` 加上 Python Scene 真正的扣款代码。"""

import asyncio
from types import SimpleNamespace

import pytest

from data_service_fakes import sqlite_store
from test_role_removal import PROTOCOL, World, open_recall
from test_scene_assets import _SECRETS, _scene
from wake_redis import check_parked_until_landing
from xuanming.data_service.config import RECALL_ASSET_SECRET_ENV, DataServiceConfig
from xuanming.data_service.errors import RetryLater
from xuanming.data_service.model import (
    RECALL_BATCH_FINISHED,
    RECALL_KIND_CURRENCY,
    RECALL_OP_ABORTED,
    RECALL_OP_APPLIED,
    RECALL_OP_CANCELLED,
    RECALL_OP_PARTIAL,
    RECALL_OP_PENDING,
    RECALL_OP_PLANNED,
    RECALL_OP_ROLE_GONE,
)
from xuanming.data_service.recall import judge_manual_resolve, recall_line_of
from xuanming.data_service.recall_channel import DISPATCH_DEFER_MS, RecallChannel, StoreLedgerReader
from xuanming.data_service.sql_recall import RecallDispatch
from xuanming.trade.asset_loop import SceneTarget

SECRET = _SECRETS["data_service"]
OP_COLUMNS = ("status", "seq", "attempts", "taken", "debt", "shortfall", "durable", "last_send_ms", "next_attempt_ms")


class Scene:
    """玩家 1 所在的 Scene：真的验签、扣款、落收据；``drop_reply`` 模拟扣完之后回包丢了。"""

    def __init__(self, scene, assets):
        self.scene, self.assets = scene, assets
        self.online, self.drop_reply, self.calls = True, 0, []

    async def resolve(self, player_id):
        return (SceneTarget("scene-1", self.call), False) if self.online and player_id == 1 else (None, True)

    async def call(self, path, payload, timeout=None):
        method = path.rsplit("/", 1)[1]
        self.calls.append(method)
        handler = self.assets.debit if method == "AssetDebit" else self.assets.abort_debit
        reply = await handler(PROTOCOL.parse("AssetOpRequest", payload))
        if self.drop_reply:
            self.drop_reply -= 1
            raise TimeoutError("reply lost")
        return reply.SerializeToString()

    def data(self):
        return self.scene.rows.assemble(self.scene.locations[1].players[1].snapshot)

    async def read_sql_committed_ledger(self, player_id):
        return self.data().asset_op_ledger if player_id == 1 else None


def recall(work, tmp_path):
    async def main():
        world = World(await sqlite_store(PROTOCOL, 64))
        await world.role(1)
        _, scene, assets, _ = await _scene(tmp_path)
        fake = Scene(scene, assets)

        def channel():
            return RecallChannel(PROTOCOL, world.store, fake, SECRET, ledger=fake, clock_ms=world.pool.now_ms)

        async def batch(request_id, *amounts, player_id=1):
            ops = [{"op_id": request_id * 100 + index, "player_id": player_id, "kind": RECALL_KIND_CURRENCY, "currency_type": 0,
                    "item_config_id": 0, "requested": amount, "source_tx_ids": [request_id * 1000 + index],
                    "payload": PROTOCOL.message("AssetBundle", currencies=[{"currency_type": 0, "amount": amount}])
                    .SerializeToString()} for index, amount in enumerate(amounts, 1)]
            await world.store.create_recall_batch({
                "request_id": request_id, "request_digest": b"r" * 32, "plan_digest": b"p" * 32,
                "kind": RECALL_KIND_CURRENCY, "item_config_id": 0, "currency_type": 0, "time_start": 1, "time_end": 2,
                "operator": "gm", "reason": "dup", "peer_addr": "", "player_count": 1, "op_count": len(ops),
                "source_rows": len(ops), "amount_requested": sum(amounts)}, ops, world.pool.now_ms())
            return [op["op_id"] for op in ops]

        def op(op_id):
            row, = world.rows(f"SELECT {','.join(OP_COLUMNS)} FROM gm_recall_op WHERE op_id=?", op_id)
            return SimpleNamespace(**dict(zip(OP_COLUMNS, row, strict=True)))

        env = SimpleNamespace(world=world, store=world.store, scene=fake, channel=channel(), another=channel, batch=batch, op=op,
                              sources=lambda: [tx for tx, in world.rows("SELECT tx_id FROM gm_recall_source ORDER BY tx_id")])

        async def round_trip(skip_ms=0):
            world.pool.clock_skew_ms += skip_ms
            await env.channel.dispatch_round()
            await env.channel.loop.tick()

        env.round = round_trip
        try:
            await work(env)
        finally:
            await scene.close()

    asyncio.run(main())


def test_a_recall_is_dispatched_debited_and_booked_from_the_receipt(tmp_path):
    async def work(env):
        first, second = await env.batch(7, 60, 90)
        assert not env.store.fences.pushed and await open_recall(env.world, 1)
        await env.round()
        assert env.op(first).__dict__ | {"last_send_ms": 0, "next_attempt_ms": 0} == dict(
            status=RECALL_OP_APPLIED, seq=1, attempts=0, taken=60, debt=0, shortfall=0, durable=1, last_send_ms=0,
            next_attempt_ms=0)
        # 余额不够的部分记成欠账，不是缺口
        booked = env.op(second)
        assert (booked.status, booked.seq, booked.taken, booked.debt, booked.shortfall) == (RECALL_OP_APPLIED, 2, 40, 50, 0)
        assert env.scene.data().currency.values[0] == 0
        batch = await env.store.read_recall_batch(7)
        assert (batch["state"], batch["open_ops"], batch["ops_complete"], batch["amount_taken"], batch["amount_debt"]) == (
            RECALL_BATCH_FINISHED, 0, 2, 100, 50)
        audits = env.world.rows("SELECT reason,players_affected,players_failed FROM rollback_audit_log ORDER BY id")
        assert audits[-1] == ("batch_recall FINISHED request_id=7 ops=2: dup", 1, 0)
        assert env.sources() == [7001, 7002] and not await open_recall(env.world, 1)
        await env.round(120_000)
        assert env.scene.calls == ["AssetDebit"] * 2  # 终结之后不再投

    recall(work, tmp_path)


def test_a_lost_reply_is_retried_with_the_same_number_and_debits_once(tmp_path):
    async def work(env):
        op_id, = await env.batch(7, 60)
        env.scene.drop_reply = 1
        await env.round()
        waiting = env.op(op_id)
        assert (waiting.status, waiting.attempts, env.scene.data().currency.values[0]) == (RECALL_OP_PENDING, 1, 40)
        assert await open_recall(env.world, 1)  # 还挂着：不能过户、不能删角
        # 换一个副本接着投：同一个号，Scene 凭收据回同一个结局
        env.world.pool.clock_skew_ms += 2000
        one, two = env.another(), env.another()
        assert sum(await asyncio.gather(one.loop.tick(), two.loop.tick())) == 1  # 两个副本只有一个领到
        done = env.op(op_id)
        assert (done.status, done.taken, env.scene.data().currency.values[0]) == (RECALL_OP_APPLIED, 60, 40)

    recall(work, tmp_path)


def test_offline_players_wait_and_a_cancelled_batch_closes_what_was_sent(tmp_path):
    async def work(env):
        env.scene.online = False
        ops = await env.batch(7, *[1] * 18)
        await env.round()
        # 同一名玩家至多 16 笔没了结的，其余的过一阵再派
        assert [env.op(op_id).status for op_id in ops] == [RECALL_OP_PENDING] * 16 + [RECALL_OP_PLANNED] * 2
        sent = env.op(ops[0])
        assert sent.attempts == 1 and sent.next_attempt_ms > env.world.pool.now_ms() - 1000
        assert env.op(ops[17]).next_attempt_ms >= env.world.pool.now_ms() + DISPATCH_DEFER_MS - 1000
        at = sent.last_send_ms
        await env.round(120_000)
        again = env.op(ops[0])
        assert again.attempts == 2 and again.last_send_ms <= at + 10_000 + 1000  # 没真的发出去，只算到上一个租约到期

        await env.store.cancel_recall_batch(7, "gm", "wrong filter", env.world.pool.now_ms())
        assert env.op(ops[17]).status == RECALL_OP_CANCELLED and len(env.sources()) == 16
        env.scene.online = True
        await env.round(120_000)
        assert set(env.scene.calls) == {"AssetAbortDebit"} and env.scene.data().currency.values[0] == 100
        assert env.op(ops[0]).status == RECALL_OP_ABORTED and env.sources() == []  # 没扣到，流水放回去下次还能回收
        batch = await env.store.read_recall_batch(7)
        assert (batch["state"], batch["ops_failed"], batch["amount_shortfall"]) == (RECALL_BATCH_FINISHED, 18, 18)

    recall(work, tmp_path)


def test_the_ledger_keeps_its_own_fence_so_a_role_being_removed_gets_no_new_recall(tmp_path):
    """目录与流水不在一个库：删角问过「没有回收」之后，拿着旧目录状态的派发也得撞上流水库里的副本。"""
    async def work(env):
        store, now = env.store, env.world.pool.now_ms
        await env.batch(7, 5)
        state = await store.role_fence_state(1)
        assert await store.prepare_recall_freeze(state, dry_run=True)  # 还没派发的也算挂着
        await store.cancel_recall_batch(7, "gm", "wrong filter", now())
        assert not await store.prepare_recall_freeze(state, dry_run=True)
        assert env.world.rows("SELECT * FROM role_fence") == []  # 试探不冻结

        frozen = {**state, "freeze_token": 5, "version": state["version"] + 1}
        assert not await store.prepare_recall_freeze(frozen, dry_run=False)
        op_id, = await env.batch(8, 5)
        assert await store.dispatch_recall_op(op_id, 1, now()) is RecallDispatch.DEFERRED
        with pytest.raises(RetryLater):  # 迟到的上一轮准备：副本已经更新，不能替它答「没有」
            await store.prepare_recall_freeze({**state, "freeze_token": 4}, dry_run=False)

        await store.apply_recall_fence({**state, "version": state["version"] + 2})  # 撤销冻结
        assert await store.dispatch_recall_op(op_id, 1, now()) is RecallDispatch.SENT
        assert await store.prepare_recall_freeze({**frozen, "version": state["version"] + 3}, dry_run=False)

    recall(work, tmp_path)


def test_frozen_roles_wait_and_deleted_roles_are_closed(tmp_path):
    async def work(env):
        store, now = env.store, env.world.pool.now_ms
        await env.world.role(2)
        gone, = await env.batch(7, 5, player_id=2)
        missing, = await env.batch(8, 5, player_id=3)
        env.world.pool.db.execute("UPDATE account_role SET prepare_token=99,fence_version=2 WHERE player_id=2")
        assert await store.dispatch_recall_op(gone, 2, now()) is RecallDispatch.DEFERRED
        env.world.pool.db.execute("UPDATE account_role SET prepare_token=0,account='',fence_version=3 WHERE player_id=2")
        await env.round()
        assert [env.op(op_id).status for op_id in (gone, missing)] == [RECALL_OP_ROLE_GONE] * 2
        assert env.sources() == [] and (await store.read_recall_batch(7))["state"] == RECALL_BATCH_FINISHED
        assert await store.dispatch_recall_op(gone, 2, now()) is RecallDispatch.LOST  # 已经终结，不会再结一次

        # 派发与取消抢同一行：先取消的，派发落空且不耗流水号
        op_id, after = await env.batch(9, 5, 5)
        env.world.pool.db.execute("UPDATE gm_recall_op SET status=? WHERE op_id=?", (RECALL_OP_CANCELLED, op_id))
        assert await store.dispatch_recall_op(op_id, 1, now()) is RecallDispatch.LOST
        assert await store.dispatch_recall_op(after, 1, now()) is RecallDispatch.SENT and env.op(after).seq == 1

    recall(work, tmp_path)


def test_a_damaged_row_is_postponed_and_a_receipt_without_a_line_never_settles(tmp_path):
    async def work(env):
        bad, good = await env.batch(7, 10, 10)
        env.world.pool.db.execute("UPDATE gm_recall_op SET payload=x'ff' WHERE op_id=?", (bad,))
        original = env.scene.read_sql_committed_ledger

        async def without_lines(player_id):
            ledger = PROTOCOL.message("PlayerAssetOpLedgerComp")
            ledger.CopyFrom(await original(player_id))
            for stream in ledger.streams:
                for receipt in stream.receipts:
                    del receipt.snapshot.recall_lines[:]
            return ledger

        env.scene.read_sql_committed_ledger = without_lines
        await env.round()
        now = env.world.pool.now_ms()
        assert env.op(bad).next_attempt_ms > now + 3_500_000 and env.op(good).status == RECALL_OP_PENDING
        env.scene.read_sql_committed_ledger = original
        await env.round(2000)
        assert env.op(good).status == RECALL_OP_APPLIED and env.scene.data().currency.values[0] == 90

    recall(work, tmp_path)


def test_manual_resolution_loses_to_any_delivery_after_the_evidence_was_read(tmp_path):
    async def work(env):
        env.scene.online = False
        op_id, = await env.batch(7, 10)
        await env.round()
        state = await env.store.read_recall_op_state(op_id)
        witness = (state["lease_until_ms"], state["last_send_ms"], state["attempts"])
        await env.round(120_000)  # 读完证据又排过一次
        resolve = env.store.resolve_recall_op_manually
        assert not await resolve(op_id, RECALL_OP_PARTIAL, "gm", "stuck", witness, env.world.pool.now_ms())
        state = await env.store.read_recall_op_state(op_id)
        witness = (state["lease_until_ms"], state["last_send_ms"], state["attempts"])
        assert await resolve(op_id, RECALL_OP_PARTIAL, "gm", "stuck", witness, env.world.pool.now_ms())
        assert env.op(op_id).shortfall == 10 and env.sources() == [7001]  # 部分应用：可能扣过了，流水不放回
        assert not await resolve(op_id, RECALL_OP_ABORTED, "gm", "again", witness, env.world.pool.now_ms())
        audits = env.world.rows("SELECT reason,players_affected,players_failed FROM rollback_audit_log ORDER BY id")
        assert audits[-1] == ("batch_recall FINISHED request_id=7 ops=1: dup", 0, 1)

    recall(work, tmp_path)
    # 「从未应用」要隔半小时没动静才认
    ledger = PROTOCOL.message("PlayerAssetOpLedgerComp")
    quiet = {"stream": 6, "stream_epoch": 5, "seq": 1, "op_id": 9, "lease_until_ms": 0, "last_send_ms": 1000}
    assert judge_manual_resolve((True, True, ledger), quiet, 1000 + 29 * 60_000)[0] == "none"
    assert judge_manual_resolve((True, True, ledger), quiet, 1000 + 30 * 60_000)[0] == "never_applied"
    # 投递到一半死掉的副本不会记发送时刻，只留下租约：从租约到期起算
    assert judge_manual_resolve((True, True, ledger), quiet | {"lease_until_ms": 5000}, 4999 + 30 * 60_000)[0] == "none"


def test_recall_lines_must_describe_exactly_what_was_asked():
    def line(bundle, **fields):
        return recall_line_of(PROTOCOL.message("AssetBundle", **bundle),
                              PROTOCOL.message("AssetSnapshot", recall_lines=[fields]))

    currency, item = {"currencies": [{"currency_type": 1, "amount": 10}]}, {"items": [{"config_id": 5, "count": 3}]}
    assert line(currency, currency_type=1, requested=10, taken=4, debt=5, shortfall=1)
    assert line(item, config_id=5, requested=3, taken=2, shortfall=1)
    for bundle, fields in (
            (currency, dict(currency_type=2, requested=10, taken=10)), (currency, dict(currency_type=1, requested=9, taken=9)),
            (currency, dict(currency_type=1, requested=10, taken=9)), (item, dict(config_id=6, requested=3, taken=3)),
            (item, dict(config_id=5, requested=3, taken=2, debt=1)),
            (currency | item, dict(currency_type=1, requested=10, taken=10))):
        assert line(bundle, **fields) is None
    assert recall_line_of(PROTOCOL.message("AssetBundle", **currency), PROTOCOL.message("AssetSnapshot")) is None


def test_the_ledger_comes_from_the_committed_wallet_row_and_recall_needs_its_secret():
    async def read(found, raw):
        async def row(player_id, kind):
            assert (player_id, kind) == (1, 7)
            return found, False, raw

        return await StoreLedgerReader(PROTOCOL, SimpleNamespace(read_store_row_with_release=row)).read_sql_committed_ledger(1)

    saved = PROTOCOL.message("player_database", asset_op_ledger={"streams": [{"stream": 6}]})
    assert asyncio.run(read(True, saved.SerializeToString())).streams[0].stream == 6
    assert asyncio.run(read(False, None)) is None and not asyncio.run(read(True, None)).streams

    environ = {"MMORPG_ACCOUNT_DIRECTORY_SECRET_LOGIN": "l" * 32, "MMORPG_ACCOUNT_DIRECTORY_SECRET_SCENE": "s" * 32}
    section = dict(node_id=1, advertise_host="h", id_issuer_region=1, recall_enabled=True)
    settings = SimpleNamespace(data_service_node=section, etcd="http://e", redis="redis://r")
    for secret, redis in (("", "redis://r"), ("short", "redis://r"), ("k" * 32, "")):
        settings.redis = redis
        with pytest.raises(ValueError):
            DataServiceConfig.from_settings(settings, environ | {RECALL_ASSET_SECRET_ENV: secret})
    settings.redis = "redis://r"
    assert DataServiceConfig.from_settings(settings, environ | {RECALL_ASSET_SECRET_ENV: "k" * 32}).recall_asset_secret == b"k" * 32


def test_an_offline_players_recall_is_parked_and_sent_when_he_lands(tmp_path):
    async def work(env):
        env.scene.online = False
        op_id, = await env.batch(7, 60)
        planned = env.world.pool.now_ms()
        assert await env.store.list_planned_recall_ops(planned, 9, owned_shards=frozenset({2})) == []  # 派发同样按片分
        assert await env.store.list_planned_recall_ops(planned, 9, owned_shards=frozenset({1})) == [(op_id, 1)]
        await env.channel.dispatch_round()

        async def row():
            return env.op(op_id)

        def advance(ms):
            env.world.pool.clock_skew_ms += ms

        async def land():
            env.world.pool.clock_skew_ms = 0  # Scene 验签看真实的钟，拨快的那些要还回去
            env.scene.online = True

        await check_parked_until_landing(
            lambda **options: RecallChannel(PROTOCOL, env.store, env.scene, SECRET, ledger=env.scene,
                                            clock_ms=env.world.pool.now_ms, **options).loop,
            row, 1, env.world.pool.now_ms, advance, land, "data_service")
        assert (env.op(op_id).status, env.op(op_id).taken) == (RECALL_OP_APPLIED, 60)

    recall(work, tmp_path)
