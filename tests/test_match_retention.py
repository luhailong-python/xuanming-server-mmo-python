"""保留期清理：请求收据、一局的两份原件、观战请求；真正的 SQL 由 sqlite 执行。"""

import asyncio
import uuid

import pytest

from match_store_kit import BACKENDS, PROTOCOL, World, caller
from xuanming.match import retention
from xuanming.match.metrics import RETENTION_OLDEST
from xuanming.match.errors import ERR_MATCH_ALREADY_WATCHING, ERR_MATCH_BATTLE_NOT_WATCHABLE, MatchBusinessError
from xuanming.match.model import DIRECT_KIND_PLAYER, MODE_PVE_SOLO, MODE_PVE_TEAM, DirectBattleStart, uuid_to_pair
from xuanming.match.retention import RETENTION_MS, SCRIPT_REVIEW_RETENTION_MS, MatchRetention
from xuanming.match.rows import SpectatorIntentRow
from xuanming.match.watch_intents import INTENT_RETENTION_MS, conclude_watch_intent, open_watch_intent, purge_closed_intents


async def _count(store, table: str, where: str = "1=1") -> int:
    async def work(cur):
        await cur.execute(f"SELECT COUNT(*) FROM `{table}` WHERE {where}")
        return int((await cur.fetchone())[0])

    return await store._run_tx(work)


def test_receipts_and_payloads_go_after_thirty_days(monkeypatch):
    monkeypatch.setattr(retention, "RECEIPT_PAGE", 2)  # 逼着翻页接着清
    monkeypatch.setattr(retention, "PAYLOAD_PAGE", 1)

    async def run():
        world = World("sql", players=range(1, 10))
        store, sweep = world.store, MatchRetention(world.protocol, world.store)
        # 三种终态收据：撤掉的入队、开成的五行幻境（点名意图）、整队开战
        for player_id in (1, 2, 3):
            ticket = await world.queue(player_id)
            await store.cancel_queue(caller(player_id), ticket.ticket, ticket.request_id)
        keep_queued = await world.queue(4)
        script = await store.submit_battle_script(
            caller(9), script_id=0, expected_revision=0, content=b"draft", max_scripts=9,
        )
        await store.review_battle_script(script_id=script.script_id, revision=1, approve=False, reviewer="ops", reason="no")
        solo = DirectBattleStart(
            kind=DIRECT_KIND_PLAYER, owner_id=5, request_high=1, request_low=2, payload=b"solo", mode=MODE_PVE_SOLO,
            config_id=1, teams=((5,),), ticket_prefix="solo", caller=caller(5),
        )
        node = (10, "battle-1", "battle:1", 1, "stable")
        formation, _ = await store.start_direct_battle(solo, battle_node=node, battle_deadline_ms=600_000)
        assert await world.gather.run_formation(formation)
        team = await store.create_team(caller(6), 1, str(uuid.uuid4()))
        _, team_formation, _ = await store.start_team_match(
            caller(6), expected_team_id=team.team_id, battle_config_id=1, mode=MODE_PVE_TEAM, target_team_size=1,
            request_id=str(uuid.uuid4()), member_zones={6: 1}, immediate_battle_node=node, battle_deadline_ms=600_000,
            queue_ttl_ms=600_000,
        )
        assert await world.gather.run_formation(team_formation)
        await store.finish_team_launches()

        # 三种终局：普通一局、还能签发约战帖的试炼局、作废的一局
        async def fought(a, b):
            for player_id in (a, b):
                await world.queue(player_id)
            return (await world.matchmaker.run_once())[0]

        plain = int(team_formation.battle_id)
        assert await world.finish(plain) == 1
        assert await world.finish(int(formation.battle_id), settlement=dict(trial_facts=dict(journal_entry_id=101))) == 1
        voided = await fought(7, 8)
        await store.commit_battle_abort(voided, 4)
        for battle_id in (plain, int(formation.battle_id)):
            (row,) = [r for r in await store.due_outcome_results(world.clock.now, 10) if r.battle_id == battle_id]
            await store.claim_outcome_result(battle_id, row.next_retry_ms, world.clock.now + 1)
            await store.mark_outcome_result_published(battle_id, world.clock.now + 1)

        world.clock.now += RETENTION_MS - 1000
        await sweep.run_once()
        ages = {purge: world.clock.now / 1000 - RETENTION_OLDEST.value(purge=purge) for purge in ("request_receipt", "completion_payload")}
        assert all(0 < RETENTION_MS / 1000 - age < 3600 for age in ages.values()), ages  # 快到期了，还没到
        assert await _count(store, "match_join_intent") == 6 and await _count(store, "team_launch") == 1
        assert await _count(store, "team_action_receipt") == 1
        world.clock.now += 2000
        await sweep.run_once()
        assert await _count(store, "match_join_intent") == 0  # 入队意图提交了票就是终态，排没排完都删
        assert await _count(store, "match_direct_intent") == 0 and await _count(store, "team_action_receipt") == 0
        assert await _count(store, "team_launch") == 0 and await _count(store, "team_launch_role") == 0
        assert (await world.ticket(4)).ticket == keep_queued.ticket  # 票本身不归这里管
        _, raw = await store.get_battle_completion(plain)
        assert raw == b"" and (await store.get_formation(plain)).create_request == b""
        assert (await store.get_formation(voided)).create_request == b""
        _, raw = await store.get_battle_completion(int(formation.battle_id))
        assert raw and (await store.get_formation(int(formation.battle_id))).create_request  # 还要核验约战帖
        assert await _count(store, "match_battle_completion", "`next_retry_ms`>0") == 0  # 处置过就离开扫描区间

        assert await _count(store, "match_battle_script_review") == 1  # 审核流水留 180 天
        world.clock.now += SCRIPT_REVIEW_RETENTION_MS - RETENTION_MS
        await sweep.run_once()
        assert await _count(store, "match_battle_script_review") == 0
        assert {RETENTION_OLDEST.value(purge=purge) for purge in ("request_receipt", "completion_payload", "battle_script_review")} == {
            world.clock.now / 1000}

    asyncio.run(run())


@pytest.mark.parametrize("backend", BACKENDS)
def test_one_watch_request_has_one_answer(backend):
    async def run():
        world = World(backend)
        store, viewer = world.store, caller(1)

        def ask(battle_id=0):
            return PROTOCOL.message("match.WatchBattleRequest", battle_id=battle_id, request_id=str(uuid.uuid4()))

        async def open_(request, who=viewer):
            return await store.run_row_tx(lambda tx: open_watch_intent(tx, PROTOCOL, who, request))

        async def conclude(request, **answer):
            response = PROTOCOL.message("match.WatchBattleResponse", **answer)
            await store.run_row_tx(lambda tx: conclude_watch_intent(tx, PROTOCOL, 1, request, response))

        first = ask()
        assert (await open_(first)).battle_id == 0
        await conclude(first, battle_id=77, delivery=1)
        assert (await open_(first)).battle_id == 77  # 随机观战重试回同一局
        changed = ask(battle_id=5)
        changed.request_id = first.request_id
        with pytest.raises(MatchBusinessError):  # 同一个请求号换了内容
            await open_(changed)

        second = ask(battle_id=88)
        await open_(second)
        assert (await open_(first)).tip_code == ERR_MATCH_ALREADY_WATCHING  # 迟到的旧请求不能顶掉后来的
        await conclude(second, error_message=dict(id=ERR_MATCH_BATTLE_NOT_WATCHABLE))
        assert (await open_(second)).tip_code == ERR_MATCH_BATTLE_NOT_WATCHABLE

        async def left():
            rows = await store.run_row_tx(lambda tx: tx.select(SpectatorIntentRow))
            return {(row.request_high, row.request_low) for row in rows}

        world.clock.now += INTENT_RETENTION_MS + 1
        after = ()
        for _ in range(3):
            after = await store.run_row_tx(lambda tx, after=after: purge_closed_intents(tx, after, 1))
        assert after == () and await left() == {uuid_to_pair(second.request_id)}  # 他当前的那一个留着

    asyncio.run(run())
