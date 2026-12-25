"""收件箱里的好友赠礼（到账、退款、收回）、角色注销收尾与后台循环；走真实 gRPC 与正式 SQL（内存 sqlite）。"""

import asyncio
import hashlib
import struct
from contextlib import asynccontextmanager

import grpc
import pytest
from test_player_inbox_service import ALL_ALLOWED, _battle_payload, running_inbox, SCENE_SECRET

from xuanming.data_service.model import removal_token
from xuanming.metrics import render
from xuanming.nodes.player_inbox import APPLIED, BATTLE, COSMETIC_GIFT, REJECTED
from xuanming.nodes.scene_cosmetic_gift import CosmeticGiftRemote, GiftOutcome
from xuanming.player_inbox import metrics
from xuanming.player_inbox.gifts import relay_backoff_ms, revoke_plan
from xuanming.player_inbox.loops import DAY_MS, MaintenanceLoops, notify_retry_due_ms
from xuanming.player_inbox.model import row_shard
from xuanming.player_inbox.notify import NotifyResult

SENDER, RECIPIENT = 501, 502


@asynccontextmanager
async def _env():
    async with running_inbox(allowed_types=ALL_ALLOWED | {7, 8, 9}) as env:
        env.directory.seed_player(SENDER, "acct_s")
        env.directory.seed_player(RECIPIENT, "acct_r")
        env.remote = CosmeticGiftRemote(env.protocol, None, env.client.call, SCENE_SECRET)
        env.recipient = env.make_player(RECIPIENT)
        env.query = env.store.driver.query

        async def credit(gift_id, *, issued_at_ms=None, sender=SENDER, recipient=RECIPIENT, **fields):
            fields = {"target_kind": 5, "target_id_u32": 2, "target_id_str": "k", "paid_diamond": 180, **fields}
            payload = env.protocol.message("player_inbox.CosmeticGiftCreditPayload", gift_id=gift_id,
                                           sender_player_id=sender, sender_name="林清源", **fields)
            return await env.remote.credit(recipient, payload, env.clock() if issued_at_ms is None else issued_at_ms)

        async def consume(player, domain, outcome, reason=0):
            """取一批并整批报同一个结局；返回取到的条目。"""
            items = (await env.peer.fetch(player, domain, 1, 0)).items
            if items:
                ack = await env.peer.ack(player, domain, 2, [
                    env.protocol.message("player_inbox.PlayerInboxDecisionReport", seq=item.seq, outcome=outcome,
                                         reason=reason, request_id=item.request_id) for item in items])
                assert all(result.result == 1 for result in ack.results)
            return list(items)

        async def revoke(**fields):
            request = env.protocol.message("player_inbox.RevokeCosmeticGiftsRequest", sender_player_id=SENDER, **fields)
            return await env.admin_call("RevokeCosmeticGifts", request, "player_inbox.RevokeCosmeticGiftsResponse")

        env.credit, env.consume, env.revoke = credit, consume, revoke
        env.relay_refunds = lambda: env.store.relay_gift_refunds(row_shard(SENDER))
        env.relay_revokes = lambda: env.store.relay_gift_revokes(row_shard(SENDER))
        env.refunds = lambda: env.query(
            "SELECT gift_id,refund_diamond,reason,issued_at_ms,attempts FROM player_inbox_gift_refund ORDER BY gift_id")
        yield env


def test_rejected_credit_is_refunded_to_the_sender_exactly_once():
    async def scenario():
        async with _env() as env:
            start = env.clock.now_ms
            assert await env.credit(1) is GiftOutcome.ACCEPTED
            assert await env.credit(1) is GiftOutcome.ACCEPTED  # 重投按礼单号判重
            assert await env.credit(1, paid_diamond=1) is GiftOutcome.UNKNOWN  # 同号换内容：告警，不当结论
            assert await env.credit(2, paid_diamond=0) is GiftOutcome.ACCEPTED
            assert await env.credit(3, issued_at_ms=start - 7 * DAY_MS - 1) is GiftOutcome.ISSUE_EXPIRED
            assert await env.query("SELECT gift_id,recipient_player_id,paid_diamond,credit_issued_at_ms "
                                   "FROM player_inbox_gift_ledger") == [(1, RECIPIENT, 180, start)]  # 只记付费的

            assert len(await env.consume(env.recipient, COSMETIC_GIFT, REJECTED, 33022)) == 2
            assert await env.refunds() == [(1, 180, "recipient_already_owned", start, 0)]

            # 送礼方冻结中：退避重投，不丢。
            env.directory.seed_player(SENDER, "acct_s", freeze_token=9, version=2)
            await env.store.apply_role_fence(env.directory.fences[SENDER])
            await env.relay_refunds()
            await env.relay_refunds()  # 还没到点
            assert (await env.refunds())[0][-1] == 1
            env.directory.seed_player(SENDER, "acct_s", version=3)
            env.clock.now_ms += 2_000
            await env.relay_refunds()
            assert not await env.refunds()
            (item,) = await env.consume(env.make_player(SENDER), COSMETIC_GIFT, APPLIED)
            refund = env.protocol.parse("player_inbox.CosmeticGiftRefundPayload", item.payload)
            assert (item.msg_type, item.request_id, refund.gift_id, refund.refund_diamond) == (8, 1, 1, 180)
            assert (refund.recipient_player_id, refund.reason) == (RECIPIENT, "recipient_already_owned")

            # 投出去之后没来得及删行、又投一次：对方按礼单号判重，不会退两次。
            await env.store.driver.execute(
                "INSERT INTO player_inbox_gift_refund VALUES (%s,%s,1,%s,180,'recipient_already_owned',%s,0,0,0)",
                (row_shard(SENDER), SENDER, RECIPIENT, start))
            await env.relay_refunds()
            assert not await env.refunds() and not (await env.peer.fetch(env.make_player(SENDER), COSMETIC_GIFT, 1, 0)).items

            # 欠着的退款签发过期而对方没有收据：换新的签发时刻再投。
            assert await env.credit(4) is GiftOutcome.ACCEPTED
            await env.consume(env.recipient, COSMETIC_GIFT, REJECTED, 33000)
            env.clock.now_ms += 8 * DAY_MS
            await env.relay_refunds()
            assert await env.refunds() == [(4, 180, "recipient_grant_rejected", env.clock.now_ms, 0)]
            await env.relay_refunds()
            assert not await env.refunds()

    asyncio.run(scenario())
    assert [relay_backoff_ms(attempts) for attempts in (0, 1, 7, 8, 99)] == [2_000, 4_000, 256_000, 300_000, 300_000]


def test_gift_receipts_survive_an_owner_change_but_other_receipts_do_not():
    async def scenario():
        async with _env() as env:
            assert await env.credit(1) is GiftOutcome.ACCEPTED
            issued_at_ms = env.clock.now_ms
            await env.consume(env.recipient, COSMETIC_GIFT, APPLIED)
            env.directory.seed_player(RECIPIENT, "acct_new", owner_revision=2, version=2)
            await env.store.apply_role_fence(env.directory.fences[RECIPIENT])
            assert await env.credit(1, issued_at_ms=issued_at_ms) is GiftOutcome.ACCEPTED
            assert await env.query("SELECT COUNT(*) FROM player_inbox_item") == [(1,)]  # 只答，不给新主人建条目
            assert await env.credit(2) is GiftOutcome.ACCEPTED

            # 冻结在途：核不过归属，不给业务结论。
            env.directory.seed_player(RECIPIENT, "acct_new", owner_revision=2, version=3, freeze_token=9)
            await env.store.apply_role_fence(env.directory.fences[RECIPIENT])
            assert await env.credit(3) is GiftOutcome.UNKNOWN

    asyncio.run(scenario())


def test_role_removal_voids_open_items_refunds_senders_and_keeps_receipts():
    async def scenario():
        async with _env() as env:
            env.directory.seed_player(RECIPIENT, "acct_r", owner_revision=3)

            def settlement(battle_id, **changed):
                fields = {"player_id": RECIPIENT, "battle_id": battle_id, "expected_owner_account": "acct_r",
                          "expected_owner_revision": 3, "issued_at_ms": start,
                          "settlement_payload": _battle_payload(env.protocol, RECIPIENT, battle_id), **changed}
                return env.protocol.message("player_inbox.BattleSettlementInboxRequest", **fields)

            start = env.clock.now_ms
            assert (await env.match_call("EnqueueBattleSettlement", settlement(70))).state == 1
            for gift_id in (1, 2):
                assert await env.credit(gift_id) is GiftOutcome.ACCEPTED

            async def prepare(token):
                state = env.protocol.message("rolefence.RoleFenceState", player_id=RECIPIENT, account="acct_r",
                                             owner_revision=3, freeze_token=token, version=2, home_zone=1)
                reply = await env.coord_call(
                    "PrepareRoleFreeze", env.protocol.message("rolefence.PrepareRoleFreezeRequest", state=state, dry_run=True),
                    "rolefence.PrepareRoleFreezeResponse")
                return reply.clean, reply.blocker

            assert await prepare(9) == (False, "player_inbox_item")  # 过户要等条目终结
            assert await prepare(removal_token(RECIPIENT)) == (True, "")  # 注销不等
            await env.store.driver.execute(
                "INSERT INTO player_inbox_gift_refund VALUES (%s,%s,99,1,5,'recipient_removed',1,1,0,1)",
                (row_shard(RECIPIENT), RECIPIENT))
            await env.store.driver.execute("UPDATE player_inbox_item SET state=2 WHERE player_id=%s", (RECIPIENT,))
            assert await prepare(9) == (False, "player_inbox_gift_refund")  # 欠着他的退款也不能过户
            assert await prepare(removal_token(RECIPIENT)) == (True, "")
            await env.store.driver.execute("UPDATE player_inbox_item SET state=1 WHERE player_id=%s", (RECIPIENT,))
            await env.store.driver.execute("DELETE FROM player_inbox_gift_refund")

            tombstone = env.protocol.message("rolefence.RoleFenceState", player_id=RECIPIENT, account="",
                                             owner_revision=3, version=3, home_zone=1)
            env.directory.fences[RECIPIENT] = tombstone
            reply = await env.coord_call(
                "PurgeRemovedRole", env.protocol.message("rolefence.PurgeRemovedRoleRequest", state=tombstone),
                "rolefence.PurgeRemovedRoleResponse")
            assert not reply.retry
            rows = await env.query("SELECT domain,state,finalized_by,payload,owner_account FROM player_inbox_item ORDER BY domain,seq")
            assert rows == [(2, 4, 3, b"", ""), (3, 4, 3, b"", ""), (3, 4, 3, b"", "")]
            assert [row[:3] for row in await env.refunds()] == [(1, 180, "recipient_removed"), (2, 180, "recipient_removed")]

            # 墓碑之后只按永久收据答：同一张单、同一局照旧，新的一律说角色已注销。
            assert await env.credit(1, issued_at_ms=start) is GiftOutcome.ACCEPTED
            assert await env.credit(9) is GiftOutcome.TARGET_GONE
            for method in ("EnqueueBattleSettlement", "LookupBattleSettlement"):
                known, unknown = await env.match_call(method, settlement(70)), await env.match_call(method, settlement(71))
                assert (known.state, known.error_message.id, len(known.content_sha256)) == (4, 0, 32)
                assert (unknown.seq, unknown.error_message.id) == (0, 29015)
                for conflict in ({"issued_at_ms": start + 1}, {"expected_owner_revision": 2}):
                    with pytest.raises(grpc.aio.AioRpcError) as failure:
                        await env.match_call(method, settlement(70, **conflict))
                    assert failure.value.code() == grpc.StatusCode.FAILED_PRECONDITION

    asyncio.run(scenario())


def test_removal_purge_keeps_going_until_every_batch_is_done(monkeypatch):
    async def scenario():
        monkeypatch.setattr("xuanming.player_inbox.store.PURGE_BATCH_STATEMENTS", 4)
        monkeypatch.setattr("xuanming.player_inbox.store.PURGE_BATCH_ROWS", 2)
        async with _env() as env:
            for gift_id in range(1, 6):
                assert await env.credit(gift_id) is GiftOutcome.ACCEPTED
            tombstone = env.protocol.message("rolefence.RoleFenceState", player_id=RECIPIENT, account="",
                                             owner_revision=1, version=2, home_zone=1)
            await env.store.purge_removed_role(tombstone)
            assert await env.query("SELECT COUNT(*) FROM player_inbox_item WHERE state=4 AND payload='' AND owner_account=''") == [(5,)]
            assert len(await env.refunds()) == 5

    asyncio.run(scenario())


def test_revoke_plan_is_rehearsed_approved_and_never_applied_twice():
    async def scenario():
        async with _env() as env:
            start = env.clock.now_ms
            for gift_id, kind in ((11, 5), (12, 2), (13, 3)):
                assert await env.credit(gift_id, target_kind=kind) is GiftOutcome.ACCEPTED
            await env.consume(env.recipient, COSMETIC_GIFT, APPLIED)
            env.clock.now_ms += 60_000
            assert await env.credit(14) is GiftOutcome.ACCEPTED

            rehearsal = await env.revoke(dry_run=True, issued_until_ms=start)
            assert list(rehearsal.planned_gift_ids) == [11, 12, 13] and not rehearsal.newly_requested
            assert rehearsal.plan_digest == hashlib.sha256(
                b"player_inbox.gift_revoke_plan.v1" + struct.pack(">4Q", SENDER, 11, 12, 13)).hexdigest()
            assert [(view.gift_id, view.credit_state, view.revoke_state) for view in rehearsal.gifts] == [
                (11, 2, 0), (12, 2, 0), (13, 2, 0)]

            order = {"issued_until_ms": start, "expected_plan_digest": rehearsal.plan_digest, "request_id": 900,
                     "operator": "alice", "reason": "chargeback CB-1"}
            for broken in ({"request_id": 0}, {"expected_plan_digest": ""}, {"operator": ""}, {"reason": ""},
                           {"issued_since_ms": start + 1}, {"gift_ids": [0]}):
                assert (await env.revoke(**{**order, **broken})).error_message.id == 1005, broken
            wrong = await env.revoke(**{**order, "issued_until_ms": 0})  # 演练之后多出一张单
            assert wrong.error_message.id == 29013 and list(wrong.planned_gift_ids) == [11, 12, 13, 14]
            assert (await env.revoke(**order)).newly_requested == 3
            replay = await env.revoke(**order)
            assert not replay.error_message.id and not replay.newly_requested and list(replay.planned_gift_ids) == [11, 12, 13]
            # 同一批准号换别的礼单、或别的批准号再收同几张，都不行。
            other = {**order, "expected_plan_digest": revoke_plan(SENDER, [14])[1], "gift_ids": [14], "issued_until_ms": 0}
            assert (await env.revoke(**other)).error_message.id == 29013
            assert (await env.revoke(**{**order, "request_id": 901})).error_message.id == 29013

            await env.relay_revokes()
            items = await env.consume(env.recipient, COSMETIC_GIFT, APPLIED)
            assert [(item.msg_type, item.request_id) for item in items] == [(7, 14), (9, 11), (9, 12), (9, 13)]
            payload = env.protocol.parse("player_inbox.CosmeticGiftRevokePayload", items[1].payload)
            assert (payload.sender_player_id, payload.target_kind, payload.target_id_u32, payload.target_id_str,
                    payload.reason) == (SENDER, 5, 2, "k", "payment_reversed")
            views = (await env.revoke(dry_run=True)).gifts
            assert [(view.gift_id, view.revoke_state, view.revoke_item_state, view.revoke_request_id) for view in views] == [
                (11, 2, 2, 900), (12, 2, 2, 900), (13, 2, 2, 900), (14, 0, 0, 0)]
            assert views[0].revoke_operator == "alice" and views[0].revoke_reason == "chargeback CB-1"

    asyncio.run(scenario())


def test_revoke_needs_a_second_approver_except_for_rehearsals():
    async def scenario():
        async with _env() as env:
            env.service._allow_unapproved = False
            await env.credit(1)
            digest = (await env.revoke(dry_run=True)).plan_digest
            order = {"expected_plan_digest": digest, "request_id": 7, "operator": "alice", "reason": "r"}
            approval = {"approval_id": "7", "proposer": "alice", "approver": "bob", "approved_at_ms": 1}
            for broken in (None, {**approval, "approval_id": "8"}, {**approval, "approver": "alice"}):
                with pytest.raises(grpc.aio.AioRpcError) as failure:
                    await env.revoke(**order, **({"approval": broken} if broken else {}))
                assert failure.value.code() == grpc.StatusCode.PERMISSION_DENIED
            assert (await env.revoke(**order, approval=approval)).newly_requested == 1
            assert await env.query("SELECT revoke_operator,revoke_approver FROM player_inbox_gift_ledger") == [("alice", "bob")]

            # 处罚与作废的批准号、批准人写进审计行。
            sanction = env.protocol.message(
                "player_inbox.GmSanctionPlayerRequest", player_id=RECIPIENT, request_id=8, issued_at_ms=env.clock(),
                block_gain={"currency_type": 0}, operator="alice", reason="r", approval={**approval, "approval_id": "8"})
            seq = (await env.admin_call("GmSanctionPlayer", sanction, "player_inbox.GmSanctionPlayerResponse")).seq
            void = env.protocol.message(
                "player_inbox.VoidPlayerInboxItemRequest", player_id=RECIPIENT, domain=1, seq=seq, reason=1,
                operator="alice", approval={**approval, "approval_id": "9"})
            assert not (await env.admin_call("VoidItem", void, "player_inbox.VoidPlayerInboxItemResponse")).error_message.id
            assert await env.query("SELECT action,operator,approval_id,approver FROM player_inbox_audit ORDER BY action") == [
                (1, "alice", "8", "bob"), (2, "alice", "9", "bob")]

    asyncio.run(scenario())


def test_revoke_waits_for_the_credit_and_skips_gifts_that_never_arrived():
    async def scenario():
        async with _env() as env:
            for gift_id in (21, 22):
                await env.credit(gift_id)
            digest = revoke_plan(SENDER, [21, 22])[1]
            assert (await env.revoke(expected_plan_digest=digest, request_id=5, operator="a", reason="r")).newly_requested == 2

            async def states():
                return await env.query("SELECT gift_id,revoke_state,revoke_attempts,revoke_due_ms=0 "
                                       "FROM player_inbox_gift_ledger ORDER BY gift_id")

            await env.relay_revokes()
            assert await states() == [(21, 1, 1, 0), (22, 1, 1, 0)]  # 受赠方还没上线，礼没到手
            items = (await env.peer.fetch(env.recipient, COSMETIC_GIFT, 1, 0)).items
            await env.peer.ack(env.recipient, COSMETIC_GIFT, 2, [
                env.protocol.message("player_inbox.PlayerInboxDecisionReport", seq=item.seq, outcome=outcome,
                                     reason=reason, request_id=item.request_id)
                for item, outcome, reason in zip(items, (APPLIED, REJECTED), (0, 33000))])
            env.clock.now_ms += 5_000
            await env.relay_revokes()
            assert await states() == [(21, 2, 1, 1), (22, 3, 1, 1)]  # 到手的投收回；没到手的早已退款，不用收
            await env.store.driver.execute("DELETE FROM player_inbox_item WHERE request_id=21 AND msg_type=7")
            await env.store.driver.execute("UPDATE player_inbox_gift_ledger SET revoke_state=1,revoke_due_ms=1 WHERE gift_id=21")
            await env.relay_revokes()
            assert (await states())[0][1] == 4  # 台账有、收据没了：转人工

    asyncio.run(scenario())


def test_gift_items_cannot_be_voided_by_hand():
    async def scenario():
        async with _env() as env:
            await env.credit(1)
            ((seq,),) = await env.query("SELECT seq FROM player_inbox_item")
            request = env.protocol.message("player_inbox.VoidPlayerInboxItemRequest", player_id=RECIPIENT,
                                           domain=COSMETIC_GIFT, seq=seq, reason=1, operator="gm")
            reply = await env.admin_call("VoidItem", request, "player_inbox.VoidPlayerInboxItemResponse")
            assert reply.error_message.id == 29013

    asyncio.run(scenario())


def _loops(env, *, leader=True, owned=None):
    async def every_shard():
        return list(range(64)) if owned is None else owned
    return MaintenanceLoops(env.store, is_leader=lambda: leader, owned=every_shard, payload_retention_days=14, clock_ms=env.clock)


def test_terminal_payloads_are_cleared_after_retention_and_receipts_still_match():
    async def scenario():
        async with _env() as env:
            issued = env.clock.now_ms
            original = env.protocol.message(
                "player_inbox.BattleSettlementInboxRequest", player_id=RECIPIENT, battle_id=70, expected_owner_account="acct_r",
                expected_owner_revision=1, issued_at_ms=issued, settlement_payload=_battle_payload(env.protocol, RECIPIENT, 70))
            first = await env.match_call("EnqueueBattleSettlement", original)
            await env.consume(env.recipient, BATTLE, APPLIED)
            await env.credit(1)  # 一直没人领的不清

            async def payloads():
                return [row[0] for row in await env.query("SELECT LENGTH(payload)>0 FROM player_inbox_item ORDER BY domain")]

            loops = _loops(env)
            env.clock.now_ms += 14 * DAY_MS
            await loops.payload_clear_round()
            assert await payloads() == [1, 1]  # 刚好满期还没过
            env.clock.now_ms += 1
            await _loops(env, owned=[]).payload_clear_round()
            await _loops(env, owned=[shard for shard in range(64) if shard != row_shard(RECIPIENT)]).payload_clear_round()
            assert await payloads() == [1, 1]  # 不归本副本的片不动
            await loops.payload_clear_round()
            assert await payloads() == [0, 1]
            for method in ("EnqueueBattleSettlement", "LookupBattleSettlement"):
                again = await env.match_call(method, original)
                assert (again.seq, again.state, again.error_message.id) == (first.seq, 2, 0)

    asyncio.run(scenario())


def test_undelivered_notifications_are_resent_with_backoff():
    async def scenario():
        async with _env() as env:
            env.notifier.result = NotifyResult.ERROR
            await env.credit(1)
            loops, start = _loops(env), env.clock.now_ms

            async def due():
                return (await env.query("SELECT notify_due_ms FROM player_inbox_stream"))[0][0]

            await loops.notify_round()
            assert len(env.notifier.events) == 1  # 刚提交的不抢
            env.clock.now_ms += 5_000
            await loops.notify_round()
            assert len(env.notifier.events) == 2 and await due() == env.clock.now_ms + 30_000
            env.notifier.result = NotifyResult.NODE_MISSING
            env.clock.now_ms = start + 3_600_000 - 1
            await loops.notify_round()
            assert await due() == env.clock.now_ms + 1_800_000
            env.clock.now_ms += 1_805_000
            await loops.notify_round()
            assert await due() == 0  # 节点一直查不到：不再追，留给上线时自己来取

            env.notifier.result = NotifyResult.ERROR
            await env.credit(2)
            env.notifier.result = NotifyResult.SENT
            env.clock.now_ms += 5_000
            await loops.notify_round()
            assert await due() == 0

    asyncio.run(scenario())
    assert notify_retry_due_ms(100_000, 0) == 130_000


def test_gauges_read_bounded_pages_and_traffic_is_counted():
    async def scenario():
        async with _env() as env:
            for gift_id in (1, 2, 3, 3):
                await env.credit(gift_id)
            await env.peer.fetch(env.recipient, COSMETIC_GIFT, 1, 0)
            env.clock.now_ms += 400_000
            await _loops(env).gauge_round()
            shard = row_shard(RECIPIENT)
            assert (await env.store.driver.scan_gauges(shard, env.clock.now_ms, limit=2))["open_items"] == 2

    asyncio.run(scenario())
    assert {name: gauge.value() for name, gauge in metrics.SCAN_GAUGES.items()} == {
        "open_items": 3, "delivered_unacked": 3, "delivered_unacked_stale": 0, "notify_backlog": 0, "max_delivery_count": 1,
        "oldest_open_age_seconds": 400, "delivered_unacked_oldest_seconds": 400}
    enqueued = [metrics.ENQUEUE.value(type="cosmetic_gift_credit", result=result) for result in ("created", "duplicate")]
    assert enqueued == [3, 1]
    assert metrics.FETCH.value(domain="scene_cosmetic_gift", fence="first", path="locked") == 1


def test_a_stale_fence_is_told_apart_from_a_rolled_back_redis():
    async def scenario():
        epochs = [7]

        async def owner_epoch(_player_id):
            return epochs[0]

        async with _env() as env:
            env.store._owner_epoch = owner_epoch
            await env.credit(1)

            async def fetch_at(epoch):
                return await env.peer.fetch(env.make_player(RECIPIENT, owner_epoch=epoch), COSMETIC_GIFT, 1, 0)

            await fetch_at(9)
            stale = await fetch_at(7)
            assert stale.error_message.id == 29009 and metrics.FENCE_REGRESSED.value() == 1  # 核心 Redis 自己也只到 7：倒退了
            epochs[0] = 9
            await fetch_at(7)
            assert metrics.FENCE_REGRESSED.value() == 1  # 归属早换过，只是旧场景还在拉
            epochs.clear()
            await fetch_at(7)
        assert metrics.FENCE_REGRESSED.value() == 1  # 分类读失败不改变结论
        assert metrics.FETCH.value(domain="scene_cosmetic_gift", fence="stale", path="locked") == 3

    asyncio.run(scenario())


def test_a_save_older_than_the_confirmed_outcomes_is_reported(caplog):
    async def scenario():
        async with _env() as env:
            for gift_id in (1, 2):
                await env.credit(gift_id)
            await env.consume(env.recipient, COSMETIC_GIFT, APPLIED)
            await env.credit(3)

            async def land(owner_epoch, decided_through):
                player = env.make_player(RECIPIENT, owner_epoch=owner_epoch)
                items = (await env.peer.fetch(player, COSMETIC_GIFT, 1, decided_through)).items
                return [item.seq for item in items], metrics.CURSOR_BEHIND.value()

            assert await land(101, 2) == ([3], 0)  # 存档记到 2，收件箱也确认到 2
            assert await land(102, 1) == ([3], 1)  # 存档回到了更早的时刻：2 号的效果丢了，只报警，不重投
            assert await land(102, 1) == ([3], 1)  # 同一归属再拉不重复报

    asyncio.run(scenario())
    assert "acked_seqs=[2]" in caplog.text


def test_a_failing_round_does_not_stop_its_loop_and_followers_stay_idle():
    async def scenario():
        rounds, leader = [], [False]
        loops = MaintenanceLoops(None, is_leader=lambda: leader[0], owned=None, payload_retention_days=0, clock_ms=None)

        async def flaky():
            rounds.append(len(rounds))
            if len(rounds) == 1:
                raise RuntimeError("database is away")

        def running():
            return "player_inbox_loop_last_run_unixtime{" in render()

        task = asyncio.create_task(loops._every("flaky", 0.001, flaky, leader_only=True))
        await asyncio.sleep(0.05)
        assert not rounds and not running()
        leader[0] = True
        async with asyncio.timeout(5):
            while len(rounds) < 3:
                await asyncio.sleep(0.001)
            assert running()
            leader[0] = False
            while running():  # 让位之后不再报，停摆告警不会冤枉它
                await asyncio.sleep(0.001)
        task.cancel()

    asyncio.run(scenario())
