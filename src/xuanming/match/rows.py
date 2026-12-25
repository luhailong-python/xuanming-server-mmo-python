"""评分与投榜、论剑、江湖恩怨、约战帖、残局坊的库表行。

行类型、事务与读写原语沿用 ``tournament_rows``，业务逻辑只写一份，这里只补它没有的几样（``MatchTx``）。
列与 ``proto/match/match_authority.proto`` 的表消息一一对应，建表语句在 ``config/match_schema.sql``。
"""

from __future__ import annotations

import copy
from collections.abc import Awaitable, Callable
from typing import Any

from .tournament_rows import MemoryTournamentTx, SqlTournamentTx, TournamentTx, _table

# -- 全局策略与观战请求 ---------------------------------------------------------------------------------


@_table("match_global_policy", "policy_id")
class GlobalPolicyRow:
    policy_id: int = 0
    contract_digest: bytes = b""


@_table("match_spectator_head", "player_id")
class SpectatorHeadRow:
    player_id: int = 0
    operation_id: str = ""  # 他最近一次观战请求的 request_id


@_table("match_spectator_intent", "player_id", "request_high", "request_low")
class SpectatorIntentRow:
    player_id: int = 0
    request_high: int = 0
    request_low: int = 0
    original: bytes = b""  # match.MatchSpectatorRecord；还没有结论是空串
    request_payload: bytes = b""
    owner_account: str = ""
    owner_revision: int = 0
    state: int = 0
    close_tip: int = 0
    delivery: int = 0
    created_ms: int = 0


# -- 评分与投榜 -----------------------------------------------------------------------------------------


@_table("match_rating", "player_id", "mode")
class RatingRow:
    player_id: int = 0
    rating_centi: int = 0
    games: int = 0  # 投榜批次的 score_version
    updated_ms: int = 0
    score_changed_ms: int = 0  # 分数最后一次变化的时刻，榜上同分按它决先后
    mode: int = 0


@_table("match_rating_applied", "battle_id")
class RatingAppliedRow:
    battle_id: int = 0
    payload_digest: bytes = b""
    applied_ms: int = 0


@_table("match_rank_source", "source_epoch", "mode", "shard")
class RankSourceRow:
    source_epoch: int = 0
    produced_cursor: int = 0
    committed_cursor: int = 0
    board_id: int = 0
    stopped: bool = False
    shard: int = 0
    mode: int = 0

    @property
    def backlog(self) -> int:
        return max(0, self.produced_cursor - self.committed_cursor)


@_table("match_rank_outbox", "source_epoch", "mode", "shard", "source_cursor")
class RankOutboxRow:
    source_epoch: int = 0
    source_cursor: int = 0
    request_id: int = 0
    entries: bytes = b""
    shard: int = 0
    mode: int = 0


@_table("match_rank_removal", "mode", "player_id")
class RankRemovalRow:
    mode: int = 0
    player_id: int = 0
    created_ms: int = 0


# -- 论剑 -----------------------------------------------------------------------------------------------


@_table("match_ranked_season", "season_id")
class RankedSeasonRow:
    season_id: int = 0
    season_key: str = ""
    rank_generation: int = 0
    source_epoch: int = 0
    rule_version: int = 0
    state: int = 0
    rollover_stage: int = 0
    start_ms: int = 0
    end_ms: int = 0
    rank_board_id: int = 0
    expected_rank_cursor: int = 0
    champion_player_id: int = 0
    champion_name: str = ""
    champion_rating_centi: int = 0
    updated_ms: int = 0
    rollover_cursor_high: int = 0
    rollover_cursor_low: int = 0
    ranked_player_count: int = 0

    @property
    def epoch(self) -> int:
        """本季投榜来源的世代。"""
        return self.source_epoch or self.season_id

    @property
    def generation(self) -> int:
        """本季榜单的世代。"""
        return self.rank_generation or self.season_id


@_table("match_ranked_unsettled", "battle_id")
class RankedUnsettledRow:
    battle_id: int = 0
    season_id: int = 0
    featured_builds: bytes = b""


@_table("match_ranked_admission_gate", "stripe_id")
class RankedAdmissionGateRow:
    stripe_id: int = 0
    closed_season_id: int = 0


@_table("match_ranked_player_prefs", "player_id")
class RankedPlayerPrefsRow:
    player_id: int = 0
    character_preset_id: int = 0
    pet_preset_id: int = 0
    rule_version: int = 0
    cosmetic_loadout: bytes = b""
    updated_ms: int = 0


@_table("match_ranked_player_season", "season_id", "player_id")
class RankedPlayerSeasonRow:
    season_id: int = 0
    player_id: int = 0
    qualified: bool = False
    qualified_at_ms: int = 0
    rating_centi: int = 0
    peak_rating_centi: int = 0
    peak_tier: int = 0
    valid_matches: int = 0
    wins: int = 0
    losses: int = 0
    draws: int = 0
    milestone_bits: int = 0
    honor_bits: int = 0
    final_rank: int = 0
    updated_ms: int = 0
    current_win_streak: int = 0
    best_win_streak: int = 0
    rank_achieved_ms: int = 0
    standing_key: int = 0


@_table("match_ranked_reward", "player_id", "season_id", "reward_kind")
class RankedRewardRow:
    player_id: int = 0
    season_id: int = 0
    reward_kind: int = 0
    tier_value: int = 0
    item_code: str = ""
    granted_at_ms: int = 0


@_table("match_ranked_battle", "battle_id", "player_id")
class RankedBattleRow:
    battle_id: int = 0
    player_id: int = 0
    season_id: int = 0
    settled_at_ms: int = 0
    summary: bytes = b""


@_table("match_ranked_rivalry", "season_id", "player_id", "opponent_id")
class RankedRivalryRow:
    season_id: int = 0
    player_id: int = 0
    opponent_id: int = 0
    opponent_name: str = ""
    wins: int = 0
    losses: int = 0
    draws: int = 0
    last_outcome: int = 0  # 1=胜 2=负 3=平
    last_battle_id: int = 0
    updated_ms: int = 0
    decided_battles: int = 0  # wins+losses，单独存一列进索引


@_table(
    "match_ranked_featured_build", "season_id", "build_key_high", "build_key_low", unique=("season_id", "build_key")
)
class RankedFeaturedBuildRow:
    season_id: int = 0
    build_key: str = ""
    season_seal_id: int = 0
    starter_pet_table_id: int = 0
    core_skill_ids: str = ""
    appearances: int = 0
    wins: int = 0
    high_tier_wins: int = 0
    featured_battle_id: int = 0
    featured_player_id: int = 0
    featured_player_name: str = ""
    featured_rating_centi: int = 0
    featured_team_size: int = 0
    featured_total_rounds: int = 0
    updated_ms: int = 0
    build_key_high: int = 0
    build_key_low: int = 0


# -- 江湖生死状与恩怨录 ---------------------------------------------------------------------------------


@_table("match_jianghu_duel_invitation", "duel_invite_id")
class DuelInvitationRow:
    duel_invite_id: int = 0
    writ_tier: int = 0
    team_size: int = 0
    state: int = 0
    challenger_captain_id: int = 0
    target_captain_id: int = 0
    challenger_account: str = ""
    challenger_revision: int = 0
    target_account: str = ""
    target_revision: int = 0
    zone_id: int = 0
    side_a_guild_id: int = 0
    side_a_guild_name: str = ""
    side_b_guild_id: int = 0
    side_b_guild_name: str = ""
    members_payload: bytes = b""
    created_ms: int = 0
    expires_ms: int = 0
    confirm_deadline_ms: int = 0
    battle_id: int = 0
    updated_ms: int = 0


@_table("match_jianghu_duel_cooldown", "challenger_player_id", "target_player_id")
class DuelCooldownRow:
    """``target_player_id=0`` 是这名队长当日的未成局计数行，兼作他下战书的锁；其余是对同一目标的冷却。"""

    challenger_player_id: int = 0
    target_player_id: int = 0
    cooldown_until_ms: int = 0
    day_key: int = 0
    daily_unmatched_count: int = 0
    updated_ms: int = 0


@_table("match_grudge_relation", "player_id", "owner_revision", "peer_player_id")
class GrudgeRelationRow:
    player_id: int = 0
    owner_revision: int = 0
    peer_player_id: int = 0
    peer_name: str = ""
    wins: int = 0
    losses: int = 0
    draws: int = 0
    win_streak: int = 0
    lose_streak: int = 0
    last_battle_ms: int = 0
    dismissed: bool = False


@_table("match_grudge_log", "player_id", "owner_revision", "peer_player_id", "battle_id")
class GrudgeLogRow:
    player_id: int = 0
    owner_revision: int = 0
    peer_player_id: int = 0
    battle_id: int = 0
    outcome_for_self: int = 0
    total_rounds: int = 0
    writ_tier: int = 0
    team_size: int = 0
    finished_ms: int = 0


@_table("match_grudge_applied", "battle_id")
class GrudgeAppliedRow:
    battle_id: int = 0
    applied_ms: int = 0


# -- 约战帖与残局坊 -------------------------------------------------------------------------------------


@_table("match_trial_challenge_card", "card_id")
class TrialChallengeCardRow:
    card_id: int = 0
    owner_player_id: int = 0
    battle_id: int = 0
    journal_entry_id: int = 0
    vow_mask: int = 0
    total_rounds: int = 0
    created_ms: int = 0
    expires_ms: int = 0
    card_view: bytes = b""


@_table("match_tactical_puzzle", "puzzle_id")
class TacticalPuzzleRow:
    puzzle_id: int = 0
    author_player_id: int = 0
    author_name: str = ""
    state: int = 0
    spec_revision: int = 0
    title: str = ""
    hint_text: str = ""
    tag_mask: int = 0
    spec_payload: bytes = b""
    verified_battle_id: int = 0
    author_best_rounds: int = 0
    attempt_count: int = 0
    clear_count: int = 0
    global_best_rounds: int = 0
    like_count: int = 0
    created_ms: int = 0
    published_ms: int = 0
    updated_ms: int = 0


@_table("match_tactical_puzzle_clear", "puzzle_id", "player_id")
class TacticalPuzzleClearRow:
    puzzle_id: int = 0
    player_id: int = 0
    attempts: int = 0
    cleared: bool = False
    best_rounds: int = 0
    liked: bool = False
    first_cleared_ms: int = 0
    updated_ms: int = 0


ROW_TYPES = (
    GlobalPolicyRow, SpectatorHeadRow, SpectatorIntentRow,
    RatingRow, RatingAppliedRow, RankSourceRow, RankOutboxRow, RankRemovalRow,
    RankedSeasonRow, RankedUnsettledRow, RankedAdmissionGateRow, RankedPlayerPrefsRow, RankedPlayerSeasonRow,
    RankedRewardRow, RankedBattleRow, RankedRivalryRow, RankedFeaturedBuildRow,
    DuelInvitationRow, DuelCooldownRow, GrudgeRelationRow, GrudgeLogRow, GrudgeAppliedRow,
    TrialChallengeCardRow, TacticalPuzzleRow, TacticalPuzzleClearRow,
)


# -- 事务 -----------------------------------------------------------------------------------------------


TeamLookup = Callable[[int], Awaitable[tuple[int, int, list[int]]]]


class MatchTx(TournamentTx):
    """在 ``TournamentTx`` 上补整行写回、分页、战报引用数与读队伍。"""

    team_of: TeamLookup  # 这名玩家此刻的 (队伍, 队长, 成员)；没有队伍就是他自己一个

    async def lock_row(self, row):
        """锁住 ``row`` 主键那一行并返回库里的内容，没有就先按 ``row`` 插入。

        凡是「拿一行当闸」或「没有就新建」都走这里：两个事务同时发现没有这一行时，后到的会等先到的提交，读到它写的。
        """
        key = [getattr(row, c) for c in row.PK]
        found = await self.get(type(row), *key, lock=True)
        if found is None:
            await self.insert_ignore(row)
            found = await self.get(type(row), *key, lock=True)
        return found

    async def page_after(self, cls, order: tuple[str, ...], after: tuple, limit: int, *, lock: bool = False, **where):
        """按 ``order`` 升序取排在 ``after`` 之后的一页。逐段定位（前几列相等、下一列更大），每一段都走索引。"""
        rows: list[Any] = []
        for i in reversed(range(len(order))):
            if len(rows) >= limit:
                break
            position = dict(zip(order[:i], after)) | {f"{order[i]}__gt": after[i]}
            rows += await self.select(cls, order=order[i:], limit=limit - len(rows), lock=lock, **where, **position)
        return rows

    async def put(self, *rows) -> None:
        """整行写回，没有就插入；同一次调用里的行必须是同一张表。"""
        raise NotImplementedError

    async def reports_present(self, battle_ids) -> set[int]:
        """这些局里哪些还存着战报正文。"""
        raise NotImplementedError

    async def adjust_report_refs(self, deltas: dict[int, int]) -> None:
        """按 ``battle_id`` 升序增减战报正文的引用数，减到 0 就删正文；放在事务最后做，各处的锁序才一致。"""
        raise NotImplementedError


class MemoryMatchTx(MatchTx, MemoryTournamentTx):
    def __init__(
        self, tables: dict[str, dict[tuple, Any]], reports: dict[int, Any], team_of: TeamLookup, *hooks
    ) -> None:
        super().__init__(tables, *hooks)
        self.reports = reports
        self.team_of = team_of

    async def put(self, *rows) -> None:
        for row in rows:
            self._rows(type(row))[tuple(getattr(row, c) for c in row.PK)] = copy.copy(row)

    async def reports_present(self, battle_ids) -> set[int]:
        return {battle_id for battle_id in battle_ids if battle_id in self.reports}

    async def adjust_report_refs(self, deltas: dict[int, int]) -> None:
        for battle_id, delta in deltas.items():
            report = self.reports.get(battle_id)
            if report is None or delta == 0:
                continue
            report.ref_count = max(0, report.ref_count + delta)
            if delta < 0 and report.ref_count == 0:
                del self.reports[battle_id]


class SqlMatchTx(MatchTx, SqlTournamentTx):
    def __init__(self, cur, is_duplicate: Callable[[BaseException], bool], team_of: TeamLookup, *hooks) -> None:
        super().__init__(cur, is_duplicate, *hooks)
        self.team_of = team_of

    async def put(self, *rows) -> None:
        if rows:
            changes = ",".join(f"`{c}`=VALUES(`{c}`)" for c in rows[0].COLUMNS if c not in rows[0].PK)
            await self._insert("INSERT", rows, f" ON DUPLICATE KEY UPDATE {changes}")

    async def reports_present(self, battle_ids) -> set[int]:
        ids = sorted(battle_ids)
        if not ids:
            return set()
        await self.cur.execute(
            f"SELECT `battle_id` FROM `match_battle_report` WHERE `battle_id` IN ({','.join(['%s'] * len(ids))})", ids
        )
        return {int(row[0]) for row in await self.cur.fetchall()}

    async def adjust_report_refs(self, deltas: dict[int, int]) -> None:
        for battle_id, delta in sorted(deltas.items()):
            if delta > 0:
                await self.cur.execute(
                    "UPDATE `match_battle_report` SET `ref_count`=`ref_count`+%s WHERE `battle_id`=%s", (delta, battle_id)
                )
            elif delta < 0:
                await self.cur.execute(
                    "UPDATE `match_battle_report` SET `ref_count`=IF(`ref_count`>%s,`ref_count`-%s,0) WHERE `battle_id`=%s",
                    (-delta, -delta, battle_id),
                )
                await self.cur.execute(
                    "DELETE FROM `match_battle_report` WHERE `battle_id`=%s AND `ref_count`=0", (battle_id,)
                )
