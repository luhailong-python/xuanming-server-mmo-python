"""论剑用例共用：拼一局计分结果、入账、直接读写行。"""

from __future__ import annotations

from xuanming.match.model import MODE_PVP_TEAM
from xuanming.match.ranked_ledger import apply_rated_result
from xuanming.match.rows import RankedBattleRow, RankedSeasonRow, RatingRow


def ranked_event(
    protocol, season: RankedSeasonRow, battle_id: int, team_a, team_b, outcome: int, *,
    rounds: int = 6, stamp: int = 1_760_000_000_000, presets=(102, 201), member=None,
):
    """一局论剑的整局结果，人人都有效参赛；``member`` 按玩家补个人结算的字段。"""
    event = protocol.message(
        "contracts.kafka.BattleResultEvent",
        battle_id=battle_id, match_mode=MODE_PVP_TEAM, battle_config_id=5, outcome=outcome, total_rounds=rounds,
        finished_at_ms=stamp, settlement_format_version=1,
    )
    context = event.ranked_context
    context.season_id, context.season_key, context.rank_generation = season.season_id, season.season_key, season.generation
    context.team_size = len(team_a)
    for side, players in enumerate((team_a, team_b)):
        event.teams.add(team_index=side, player_ids=players)
        for pid in players:
            loadout = context.members.add(player_id=pid)
            loadout.presets.character_preset_id, loadout.presets.pet_preset_id = presets
            event.participation_facts.add(player_id=pid, entered_room=True, manual_action_accepted=True)
            settlement = event.settlements.add(
                player_id=pid, battle_id=battle_id, outcome=outcome, player_team_index=side, total_rounds=rounds,
                participated=True, manual_action_rounds=3, effective_combat_contribution=True,
                is_dead=outcome == 2 - side,
            )
            settlement.MergeFrom(protocol.message("BattleSettlementData", **(member or {}).get(pid, {})))
    return event


async def settle(store, protocol, event) -> dict[int, object]:
    """入账并返回每个人的单局摘要。"""
    await apply_rated_result(store, protocol, event)
    rows = await store.run_row_tx(lambda tx: tx.select(RankedBattleRow, battle_id=int(event.battle_id)))
    return {row.player_id: protocol.parse("match.RankedBattleSettlementView", row.summary) for row in rows}


async def set_rating(store, player_id: int, rating_centi: int, mode: int = MODE_PVP_TEAM) -> None:
    row = await store.run_row_tx(lambda tx: tx.get(RatingRow, player_id, mode)) or RatingRow(player_id=player_id, mode=mode)
    row.rating_centi = rating_centi
    await store.run_row_tx(lambda tx: tx.put(row))


async def rating_of(store, player_id: int, mode: int) -> tuple[int, int]:
    """(评分×100, 场次)。"""
    row = await store.run_row_tx(lambda tx: tx.get(RatingRow, player_id, mode))
    return row.rating_centi, row.games
