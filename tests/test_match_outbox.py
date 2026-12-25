"""终局发件箱：没接 Kafka 也落账、收件箱回「作废」就停投、过户冻结当场收掉已经结清的；内存双生体与 SQL 跑同一套断言。"""

import asyncio

import pytest

from match_store_kit import BACKENDS, PROTOCOL, World, caller
from xuanming.grpc_runtime import service_digest, sign_service_call
from xuanming.match.match_service import MatchGrpcService
from xuanming.match.metrics import OUTBOX_OLDEST
from xuanming.match.model import (
    INBOX_ITEM_STATE_APPLIED,
    INBOX_ITEM_STATE_PENDING,
    INBOX_ITEM_STATE_VOIDED,
    INBOX_MSG_BATTLE_SETTLEMENT,
    ROLE_BLOCKER_TICKET,
    SETTLEMENT_DISPATCH_APPLIED,
    SETTLEMENT_DISPATCH_VOIDED,
    TICKET_STATE_DONE,
    TICKET_STATE_READY,
    inbox_content_sha256,
)
from xuanming.match.outbox import OUTBOX_LEASE_MS, OutcomeOutboxWorker
from xuanming.match.spectate import SpectateManager
from xuanming.nodes.local_services import _LocalGrpcContext

SECRET = b"0123456789abcdef0123456789abcdef"
ROLE_REMOVED = 29015


class _Inbox:
    """收件箱替身：``states`` 是每名玩家的结算走到哪一步，``removed`` 的角色从没收过。"""

    def __init__(self, clock):
        self.clock, self.states, self.removed, self.down = clock, {}, set(), False

    async def __call__(self, path, body):
        if self.down:
            raise ConnectionError("inbox is down")
        request = PROTOCOL.parse("player_inbox.BattleSettlementInboxRequest", body)
        digest = service_digest(request)
        response = PROTOCOL.message(
            "player_inbox.BattleSettlementInboxResponse", player_id=request.player_id, battle_id=request.battle_id,
            request_digest=digest,
            content_sha256=inbox_content_sha256(
                INBOX_MSG_BATTLE_SETTLEMENT, request.issued_at_ms, request.settlement_payload,
            ),
        )
        if request.player_id in self.removed:
            response.error_message.id = ROLE_REMOVED
        else:
            response.seq, response.state = 9, self.states.get(request.player_id, INBOX_ITEM_STATE_PENDING)
        sign_service_call(path + "/reply", response, "inbox", self.clock(), SECRET)
        return response.SerializeToString()


async def _finished_duel(world) -> int:
    for player_id in (1, 2):
        await world.queue(player_id)
    (battle_id,) = await world.matchmaker.run_once()
    assert await world.finish(battle_id) == 1
    return battle_id


@pytest.mark.parametrize("backend", BACKENDS)
def test_results_are_applied_without_kafka_and_retried_after_an_error(backend):
    async def run():
        world, applied, broken = World(backend, players=(1, 2)), [], [True]

        async def apply(event):
            if broken[0]:
                raise RuntimeError("ledger is down")
            applied.append(int(event.battle_id))

        outbox = OutcomeOutboxWorker(
            PROTOCOL, world.store, inbox_call=None, inbox_secret=b"", publish_result=None, apply_result=apply,
        )
        battle_id = await _finished_duel(world)
        assert (await outbox.run_once()).errors == 1
        broken[0] = False
        assert (await outbox.run_once()).results_published == 0  # 租约没到期，不抢
        world.clock.now += OUTBOX_LEASE_MS
        assert (await outbox.run_once()).results_published == 1 and applied == [battle_id]
        world.clock.now += OUTBOX_LEASE_MS
        await outbox.run_once()
        assert applied == [battle_id]

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_settlements_that_can_never_run_are_voided(backend):
    async def run():
        world = World(backend, players=(1, 2, 3, 4))
        inbox = _Inbox(world.clock)
        outbox = OutcomeOutboxWorker(
            PROTOCOL, world.store, inbox_call=inbox, inbox_secret=SECRET, publish_result=None, clock_ms=world.clock,
        )
        battle_id = await _finished_duel(world)
        world.clock.now += 5_000
        await outbox.report_backlog()
        assert OUTBOX_OLDEST.value(kind="first") >= 5
        inbox.states[1], inbox.removed = INBOX_ITEM_STATE_APPLIED, {2}
        stats = await outbox.run_once()
        await outbox.report_backlog()
        assert OUTBOX_OLDEST.value(kind="first") == 0
        assert (stats.settlements_applied, stats.settlements_voided, stats.tickets_released) == (1, 1, 1)
        for player_id, dispatch in ((1, SETTLEMENT_DISPATCH_APPLIED), (2, SETTLEMENT_DISPATCH_VOIDED)):
            row = await world.store.get_settlement_source(battle_id, player_id)
            assert (row.dispatch_state, row.settlement_proto) == (dispatch, b"")  # 不再投递就清掉原件
        assert (await world.ticket(1)).state == TICKET_STATE_DONE

        # 收过的一行后来随删角作废
        for player_id in (3, 4):
            await world.queue(player_id)
        (second,) = await world.matchmaker.run_once()
        await world.finish(second)
        assert (await outbox.run_once()).settlements_pending == 2
        inbox.states[3] = INBOX_ITEM_STATE_VOIDED
        world.clock.now += 60_000
        assert (await outbox.run_once()).settlements_voided == 1

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_role_freeze_clears_what_is_already_settled(backend):
    async def run():
        world = World(backend, players=(1, 2), coordinator_secret=SECRET)
        inbox = _Inbox(world.clock)
        outbox = OutcomeOutboxWorker(
            PROTOCOL, world.store, inbox_call=inbox, inbox_secret=SECRET, publish_result=None, clock_ms=world.clock,
        )
        service = MatchGrpcService(
            PROTOCOL, world.store, world.config, gate_verifier=None, presence=world.presence, battle_nodes=world.nodes,
            gather=world.gather, spectate=SpectateManager(PROTOCOL, world.store, world.config, world.rpc, world.presence),
            outbox=outbox, clock_ms=world.clock,
        )

        async def freeze():
            path = "/rolefence.RoleFenceParticipant/PrepareRoleFreeze"
            request = PROTOCOL.message(
                "rolefence.PrepareRoleFreezeRequest",
                state=dict(player_id=1, account=caller(1).account, owner_revision=1, freeze_token=55, version=2, home_zone=1),
            )
            sign_service_call(path, request, "coordinator", world.clock(), SECRET)
            return await service.prepare_role_freeze(request, _LocalGrpcContext(()), path)

        battle_id = await _finished_duel(world)
        await outbox.run_once()  # 入箱了，场景还没执行
        assert (await world.ticket(1)).state == TICKET_STATE_READY
        assert (await freeze()).blocker == ROLE_BLOCKER_TICKET
        inbox.down = True
        assert (await freeze()).blocker == ROLE_BLOCKER_TICKET  # 问不到就照旧挡住
        inbox.down = False
        inbox.states[1] = INBOX_ITEM_STATE_APPLIED
        world.clock.now += OUTBOX_LEASE_MS
        assert (await freeze()).clean  # 执行完了，不用等后台那一轮
        assert (await world.store.get_settlement_source(battle_id, 1)).dispatch_state == SETTLEMENT_DISPATCH_APPLIED

    asyncio.run(run())
