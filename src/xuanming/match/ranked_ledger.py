"""论剑的行事务：成局冻结与登记、入账、作废摘要、名局流派合并（对照 Go ``authority/ranked.go``、``ranked_rollover.go``）。

每个函数都在调用方给的 ``MatchTx`` 里跑，内存双生体与 SQL 共用一份。锁序：待了结行之外，
参战者的护栏行 → 赛季行 → 投榜来源片 → 每名玩家（ID 升序）的评分行与赛季行 → 宿敌行 → 战报正文。
"""

from __future__ import annotations

import logging
from collections.abc import Iterable

from google.protobuf.message import Message

from ..data.ranked_presets import config_fingerprint
from ..protocol import Protocol
from .errors import (
    ERR_MATCH_RANKED_PRESET_INVALID,
    ERR_MATCH_RANKED_RULE_VERSION_MISMATCH,
    ERR_MATCH_RANKED_SEASON_SETTLING,
    MatchBusinessError,
    StoreUnavailableError,
)
from .model import (
    MODE_POLARITY_5V5,
    MODE_PVP_TEAM,
    MODE_SKILL_CLONE,
    skill_clone_rule_from_boss_trial_kind,
)
from .ranked import (
    DAY_MS,
    RANKED_MATCH_RATING_CONFIRMED,
    RANKED_MATCH_RATING_VOID,
    RANKED_MATCH_RATING_ZERO_ROUND,
    ROLE_KIND_CHARACTER,
    ROLE_KIND_PET,
    RankedRuleConfig,
    _default_config_tables,
    admission_open,
    dungeon_boss_trial_kind,
    canonical_build_key,
    evaluate_ranked_participation,
    fair_ranked_context,
    featured_build_key_hash,
    is_rivalry_revenge_target,
    load_ranked_presets,
    milestone_specs,
    newest_season,
    next_rivalry_row,
    require_admission_open,
    skill_clone_ranked_context,
    tier_for_rating,
    win_milestone_spec,
)
from .rating import (
    DEFAULT_RATING_CENTI,
    RATING_OUTCOME_DUPLICATE,
    RATING_OUTCOME_IGNORED,
    RatingApplyResult,
    advance_rating,
    append_rank_batch,
    apply_rating,
    claim_rating,
    compute_elo_delta,
    is_rated_mode,
    lock_rating,
    rank_source_shard,
    rated_score_a,
    ratings_before,
    result_members,
    split_result_teams,
)
from .rows import (
    MatchTx,
    RankedAdmissionGateRow,
    RankedBattleRow,
    RankedFeaturedBuildRow,
    RankedPlayerPrefsRow,
    RankedPlayerSeasonRow,
    RankedRewardRow,
    RankedRivalryRow,
    RankedSeasonRow,
    RankedUnsettledRow,
    RankSourceRow,
    RatingRow,
)
from .tournament_rows import DuplicateRowError

logger = logging.getLogger(__name__)

# 成局闸的条数：同一条上的成局提交要排队，停招要改全部闸条
ADMISSION_GATE_STRIPES = 256
# 连胜到这个数才写进成局上下文、才算「终结连胜」
STREAK_ANNOUNCE_MIN = 3
# 单局结算摘要只有刚打完的那一局有人读，过期的由他之后的对局顺手删
RANKED_BATTLE_RETENTION_MS = 30 * DAY_MS
RANKED_BATTLE_TRIM_BATCH = 20
FEATURED_BUILD_MERGE_BATTLES = 200
# Dungeon.boss_trial_kind：护卫救援固定用免费预设，另两种选了预设才用
BOSS_TRIAL_ESCORT = 5
FREE_PRESET_OPTIONAL_TRIALS = (10, 11)


# -- 入队 -----------------------------------------------------------------------------------------------


def _uses_free_preset(mode: int, config_id: int) -> bool:
    """轮换娱乐场（物法易势、护卫救援）人人用免费预设上场。"""
    return mode == MODE_POLARITY_5V5 or dungeon_boss_trial_kind(config_id) == BOSS_TRIAL_ESCORT


def _check_rule_version(version: int, rule: RankedRuleConfig) -> None:
    if version not in (0, rule.rule_version):
        raise MatchBusinessError(ERR_MATCH_RANKED_RULE_VERSION_MISMATCH)


async def stamp_queue_tickets(
    tx: MatchTx, protocol: Protocol, tickets: list[Message], *, rule_version: int = 0, presets: tuple[int, int] = (0, 0)
) -> None:
    """入队事务里给票写评分快照与排位上下文，之后撮合、成局都只认票上这一份。``rule_version``、``presets`` 是客户端报的。"""
    mode, config_id = int(tickets[0].mode), int(tickets[0].config_id)
    tables = _default_config_tables()
    rule = RankedRuleConfig.from_config_tables(tables)
    if is_rated_mode(mode):
        for ticket in tickets:
            row = await tx.get(RatingRow, int(ticket.player_id), mode)
            ticket.rating_centi = row.rating_centi if row is not None else DEFAULT_RATING_CENTI
    if mode in (MODE_PVP_TEAM, MODE_SKILL_CLONE):
        _check_rule_version(rule_version, rule)
    if mode == MODE_PVP_TEAM and (config_id == rule.battle_config_id or rule_version or any(presets)):
        season = await require_admission_open(tx, rule)
        context = protocol.message(
            "RankedMatchContext",
            season_id=season.season_id,
            season_key=season.season_key,
            rank_generation=season.rank_generation,
            rule_version=rule.rule_version,
            team_size=tickets[0].team_size,
            config_fingerprint=config_fingerprint(tables),
        ).SerializeToString(deterministic=True)
        for ticket in tickets:
            ticket.ranked_context = context
    elif _uses_free_preset(mode, config_id) or (dungeon_boss_trial_kind(config_id) in FREE_PRESET_OPTIONAL_TRIALS and any(presets)):
        _check_rule_version(rule_version, rule)
        for ticket in tickets:
            pair = await _chosen_presets(tx, rule, int(ticket.player_id), presets)
            ticket.ranked_context = fair_ranked_context(
                protocol, {int(ticket.player_id): pair}, team_size=int(ticket.team_size), tables=tables
            ).SerializeToString(deterministic=True)


async def _chosen_presets(tx: MatchTx, rule: RankedRuleConfig, player_id: int, presets: tuple[int, int]) -> tuple[int, int]:
    """他这次用的 (人物, 宝宝) 预设：请求里选的，其次上次存的，最后表里的默认；与存的不同就记下来。"""
    prefs = await tx.get(RankedPlayerPrefsRow, player_id) or RankedPlayerPrefsRow(player_id=player_id)
    character = presets[0] or prefs.character_preset_id or rule.default_character_preset_id
    pet = presets[1] or prefs.pet_preset_id or rule.default_pet_preset_id
    kinds = {preset.preset_id: preset.role_kind for preset in load_ranked_presets(_default_config_tables())}
    if kinds.get(character) != ROLE_KIND_CHARACTER or kinds.get(pet) != ROLE_KIND_PET:
        raise MatchBusinessError(ERR_MATCH_RANKED_PRESET_INVALID)
    if (prefs.character_preset_id, prefs.pet_preset_id, prefs.rule_version) != (character, pet, rule.rule_version):
        prefs.character_preset_id, prefs.pet_preset_id, prefs.rule_version = character, pet, rule.rule_version
        prefs.updated_ms = await tx.now_ms()
        await tx.put(prefs)
    return character, pet


# -- 成局 -----------------------------------------------------------------------------------------------


async def freeze_queue_context(tx: MatchTx, protocol: Protocol, formation: Message, tickets: list[Message]) -> None:
    """撮合成局时冻结整局的排位上下文：人宠会武按赛季，技能克隆与轮换娱乐场按免费预设，其余玩法没有。"""
    mode, config_id = int(formation.mode), int(formation.config_id)
    if mode == MODE_PVP_TEAM:
        await freeze_ranked_context(tx, protocol, formation, tickets)
        return
    player_ids = sorted(int(ticket.player_id) for ticket in tickets)
    team_size = len(tickets) // 2 if mode in (MODE_SKILL_CLONE, MODE_POLARITY_5V5) else len(tickets)
    if mode == MODE_SKILL_CLONE:
        clone_rule = skill_clone_rule_from_boss_trial_kind(dungeon_boss_trial_kind(config_id))
        if clone_rule == 0:
            raise MatchBusinessError(ERR_MATCH_RANKED_PRESET_INVALID)
        context = skill_clone_ranked_context(protocol, player_ids, team_size=team_size, skill_clone_rule=clone_rule)
    elif _uses_free_preset(mode, config_id):
        rule = RankedRuleConfig.from_config_tables()
        presets = {}
        for ticket in sorted(tickets, key=lambda t: int(t.player_id)):
            chosen = protocol.parse("RankedMatchContext", ticket.ranked_context)
            _check_rule_version(int(chosen.rule_version), rule)
            mine = next((m.presets for m in chosen.members if m.player_id == ticket.player_id), None)
            pair = (mine.character_preset_id, mine.pet_preset_id) if mine is not None else (0, 0)
            presets[int(ticket.player_id)] = await _chosen_presets(tx, rule, int(ticket.player_id), pair)
        context = fair_ranked_context(protocol, presets, team_size=team_size)
    else:
        return
    formation.ranked_context = context.SerializeToString(deterministic=True)


async def freeze_ranked_context(tx: MatchTx, protocol: Protocol, formation: Message, tickets: list[Message]) -> None:
    """人宠会武（PVP_TEAM）成局时冻结整局的排位上下文并写进成局行。

    票都没带排位上下文就不计入论剑（普通计分），但赛季停招时同样不收。
    """
    tables = _default_config_tables()
    rule = RankedRuleConfig.from_config_tables(tables)
    if not any(ticket.ranked_context for ticket in tickets):
        season = await newest_season(tx)
        if season is not None and not admission_open(season, await tx.now_ms()):
            raise MatchBusinessError(ERR_MATCH_RANKED_SEASON_SETTLING)
        return
    season = await require_admission_open(tx, rule)
    if int(formation.config_id) != rule.battle_config_id:
        raise MatchBusinessError(ERR_MATCH_RANKED_PRESET_INVALID)
    for ticket in tickets:
        if not ticket.ranked_context:
            raise MatchBusinessError(ERR_MATCH_RANKED_PRESET_INVALID)
        _check_rule_version(int(protocol.parse("RankedMatchContext", ticket.ranked_context).rule_version), rule)

    player_ids = [int(ticket.player_id) for ticket in tickets]
    progress = {
        row.player_id: row
        for row in await tx.select(RankedPlayerSeasonRow, season_id=season.season_id, player_id__in=player_ids)
    }
    # 看票上的评分快照：分数跨季沿用，本季还没打过的人没有赛季行，照赛季行算会把他当成 1500
    ratings = [int(ticket.rating_centi) for ticket in tickets]
    frozen = protocol.message(
        "RankedMatchContext",
        season_id=season.season_id,
        season_key=season.season_key,
        rank_generation=season.rank_generation,
        rule_version=rule.rule_version,
        team_size=len(tickets) // 2,
        config_fingerprint=config_fingerprint(tables),
        # 低段不禁招：全员过线才给禁招位
        skill_ban_slots_per_team=(
            rule.skill_ban_slots_per_team if min(ratings) >= rule.skill_ban_min_rating_centi else 0
        ),
        allow_public_spectate=max(ratings) >= rule.tier_qingfeng_centi,
        peak_rating_centi=max(ratings),
    )
    for pid, row in progress.items():
        if row.current_win_streak >= STREAK_ANNOUNCE_MIN:
            frozen.member_win_streaks[pid] = row.current_win_streak
    for encounter in await rivalry_encounters(tx, season.season_id, formation.members):
        frozen.rivalry_encounters.add(
            player_id=encounter.player_id,
            opponent_id=encounter.opponent_id,
            opponent_name=encounter.opponent_name,
            wins=encounter.wins,
            losses=encounter.losses,
            revenge_target=is_rivalry_revenge_target(encounter),
        )
    formation.ranked_context = frozen.SerializeToString(deterministic=True)
    formation.ranked_season_id = season.season_id


async def _rivalries_among(
    tx: MatchTx, season_id: int, player_ids: Iterable[int]
) -> dict[tuple[int, int], RankedRivalryRow]:
    """这些人彼此之间的宿敌行，按 (本人, 对手) 升序；没交过手的不在里面。

    5 对 5 有 50 行，一条语句读完：逐行去读，10 个人的护栏行就要多锁 50 次来回。不加锁也不会读到旧值，调用方已经锁着
    这些人的护栏行，而改这些行的事务（战果入账、删角收尾）都先锁其中一人的护栏行。
    """
    ids = tuple(player_ids)
    rows = await tx.select(
        RankedRivalryRow, order=("player_id", "opponent_id"), season_id=season_id, player_id__in=ids, opponent_id__in=ids,
    )
    return {(row.player_id, row.opponent_id): row for row in rows}


async def rivalry_encounters(tx: MatchTx, season_id: int, members: Iterable[Message]) -> list[RankedRivalryRow]:
    """这一局里打过、分过胜负的对手，按 (本人, 对手) 升序。"""
    sides = {int(m.player_id): int(m.team_index) for m in members}
    rivals = await _rivalries_among(tx, season_id, sides)
    return [r for r in rivals.values() if r.wins + r.losses and sides[r.player_id] != sides[r.opponent_id]]


async def track_ranked_formation(tx: MatchTx, battle_id: int, season_id: int) -> None:
    """成局事务的最后一步：登记这一局待了结，本季已经停招就拒绝。

    先锁自己那一条成局闸再读：停招要改全部闸条，等得到所有还没提交的成局，所以停招提交以后不会再冒出旧季的局。
    """
    if season_id == 0:
        return
    gate = await tx.lock_row(RankedAdmissionGateRow(stripe_id=battle_id % ADMISSION_GATE_STRIPES))
    if season_id <= gate.closed_season_id:
        raise MatchBusinessError(ERR_MATCH_RANKED_SEASON_SETTLING)
    await tx.insert(RankedUnsettledRow(battle_id=battle_id, season_id=season_id))


async def settle_ranked_battle(
    tx: MatchTx, protocol: Protocol, battle_id: int, season_id: int, builds: list[RankedFeaturedBuildRow] = ()
) -> None:
    """这一局落定，销掉它的待了结行。有流派可记的把本局汇总留在行上，后台并进汇总表以后再删。"""
    if season_id == 0:
        return
    if not builds:
        await tx.delete_where(RankedUnsettledRow, battle_id=battle_id)
        return
    listing = protocol.message("match.MatchRankedFeaturedBuildList")
    for build in builds:
        listing.builds.add(**{column: getattr(build, column) for column in build.COLUMNS})
    await tx.put(
        RankedUnsettledRow(
            battle_id=battle_id, season_id=season_id, featured_builds=listing.SerializeToString(deterministic=True)
        )
    )


# -- 入账 -----------------------------------------------------------------------------------------------


async def apply_ranked_rating(
    tx: MatchTx,
    protocol: Protocol,
    rule: RankedRuleConfig,
    event: Message,
    team_a: list[int],
    team_b: list[int],
    score_a: float,
) -> RatingApplyResult:
    """论剑一局入账：Elo、亮段与里程碑、宿敌账、流派增量、本人摘要、投榜批次同一事务落库；重放不重复。

    打完到入账之间注销了的人什么都不写（同 ``apply_rating``），对手的账照记，只是不留他的名字。
    """
    battle_id, context, stamp = int(event.battle_id), event.ranked_context, await tx.now_ms()
    members = result_members(team_a, team_b)
    removed = await tx.removed_players(members, lock=True)
    if not await claim_rating(tx, event, stamp):
        return RatingApplyResult(outcome=RATING_OUTCOME_DUPLICATE, battle_id=battle_id, mode=MODE_PVP_TEAM)
    season = await tx.get(RankedSeasonRow, int(context.season_id))
    if season is None:
        raise StoreUnavailableError(f"ranked season row missing season={int(context.season_id)} battle_id={battle_id}")
    source = await tx.lock_row(
        RankSourceRow(source_epoch=season.epoch, mode=MODE_PVP_TEAM, shard=rank_source_shard(battle_id))
    )
    present = [pid for pid in members if pid not in removed]
    ratings: dict[int, RatingRow] = {}
    progress: dict[int, RankedPlayerSeasonRow] = {}
    for pid in present:
        ratings[pid] = await lock_rating(tx, pid, MODE_PVP_TEAM, stamp)
        progress[pid] = await tx.get(RankedPlayerSeasonRow, season.season_id, pid, lock=True) or RankedPlayerSeasonRow(
            season_id=season.season_id, player_id=pid, rating_centi=ratings[pid].rating_centi
        )

    settlements = {int(s.player_id): s for s in event.settlements}
    facts = {int(f.player_id): f for f in event.participation_facts}
    loadouts = {int(m.player_id): m for m in context.members}
    rounds, team_size = int(event.total_rounds), int(context.team_size) or len(team_a)
    delta = 0
    rivals: dict[tuple[int, int], RankedRivalryRow] = {}
    if rounds:
        delta = compute_elo_delta(ratings_before(ratings, team_a), ratings_before(ratings, team_b), score_a)
        rivals = await _rivalries_among(tx, season.season_id, members)
    # 终结连胜看的是开打前的连胜，下面逐人推进之前先记下来；成局时冻结过的以冻结值为准
    streaks = {pid: row.current_win_streak for pid, row in progress.items()}
    streaks |= {pid: int(streak) for pid, streak in context.member_win_streaks.items() if streak}
    streaks = {pid: streak for pid, streak in streaks.items() if streak >= STREAK_ANNOUNCE_MIN}

    builds: dict[str, RankedFeaturedBuildRow] = {}
    entries: list[dict] = []
    advanced_rivals: list[RankedRivalryRow] = []
    for pid in present:
        side, opponents = (0, team_b) if pid in team_a else (1, team_a)
        score = score_a if side == 0 else 1.0 - score_a
        rating, season_row, settlement = ratings[pid], progress[pid], settlements.get(pid)
        won = rounds > 0 and score == 1.0
        participated = evaluate_ranked_participation(facts.get(pid), settlement, rounds, won)
        presets = loadouts[pid].presets if pid in loadouts else None
        before, was_qualified = rating.rating_centi, season_row.qualified
        view = protocol.message(
            "match.RankedBattleSettlementView",
            battle_id=battle_id,
            season_id=season.season_id,
            team_size=team_size,
            status=RANKED_MATCH_RATING_CONFIRMED if rounds else RANKED_MATCH_RATING_ZERO_ROUND,
            outcome=event.outcome,
            player_team_index=side,
            total_rounds=rounds,
            participated=participated,
            fled=settlement is not None and settlement.fled,
            rating_before_centi=before,
            tier_before=tier_for_rating(before, qualified=was_qualified, rule=rule),
            settled_at_ms=stamp,
            character_preset_id=presets.character_preset_id if presets else 0,
            pet_preset_id=presets.pet_preset_id if presets else 0,
        )
        if rounds:
            advance_rating(rating, delta if side == 0 else -delta, stamp)
            advance_player_season(season_row, rating, rule, score=score, participated=participated, stamp=stamp)
            view.newly_qualified = season_row.qualified and not was_qualified
            if participated:
                for reward in await _grant_milestones(tx, season_row, rule, season.season_key, stamp):
                    view.newly_unlocked_rewards.add(
                        season_id=reward.season_id, kind=reward.reward_kind, tier_value=reward.tier_value,
                        item_code=reward.item_code, granted_at_ms=reward.granted_at_ms,
                    )
            if won:
                ended = int(settlement.ended_opponent_streak) if settlement is not None else 0
                view.ended_opponent_streak = (
                    ended if ended >= STREAK_ANNOUNCE_MIN else max((streaks.get(o, 0) for o in opponents), default=0)
                )
            advanced_rivals += _advance_rivalries(
                view, season_row, opponents, removed, rivals, settlements, score, stamp
            )
            if participated and settlement is not None and not context.use_free_preset:
                collect_featured_build(builds, rule, pid, settlement, rating.rating_centi, won)
            await tx.put(rating)
            await tx.put(season_row)
            if season_row.qualified:
                entries.append(
                    dict(
                        entity_id=pid, score=rating.rating_centi, achieved_ms=season_row.rank_achieved_ms,
                        score_version=rating.games,
                    )
                )
        view.rating_after_centi = rating.rating_centi
        view.rating_delta_centi = rating.rating_centi - before
        view.tier_after = tier_for_rating(rating.rating_centi, qualified=season_row.qualified, rule=rule)
        view.season_valid_matches_after = season_row.valid_matches
        view.win_streak_after = season_row.current_win_streak
        await _write_battle_view(tx, view, pid)
        await tx.delete_page(
            RankedBattleRow, RANKED_BATTLE_TRIM_BATCH,
            player_id=pid, settled_at_ms__lt=stamp - RANKED_BATTLE_RETENTION_MS,
        )
    await tx.put(*advanced_rivals)

    for build in builds.values():
        build.season_id = season.season_id
        build.featured_battle_id, build.featured_team_size = battle_id, team_size
        build.featured_total_rounds, build.updated_ms = rounds, stamp
    await settle_ranked_battle(tx, protocol, battle_id, season.season_id, [builds[key] for key in sorted(builds)])
    return await append_rank_batch(tx, protocol, source, battle_id, season.generation, entries)


def advance_player_season(
    row: RankedPlayerSeasonRow, rating: RatingRow, rule: RankedRuleConfig, *, score: float, participated: bool, stamp: int
) -> None:
    """推进一局的赛季进度；``rating`` 已是这一局之后的评分。首次有效参赛即亮段，之后不会收回。"""
    newly_qualified = participated and not row.qualified
    if newly_qualified:
        row.qualified, row.qualified_at_ms = True, stamp
    row.valid_matches += participated
    if score == 0.5:
        row.draws += 1  # 平局不断连胜
    elif score == 1.0:
        row.wins += 1
        row.current_win_streak += 1
        row.best_win_streak = max(row.best_win_streak, row.current_win_streak)
    else:
        row.losses += 1
        row.current_win_streak = 0
    row.rating_centi, row.updated_ms = rating.rating_centi, stamp
    row.rank_achieved_ms = stamp if newly_qualified else rating.score_changed_ms
    if row.qualified:
        row.peak_rating_centi = (
            rating.rating_centi if newly_qualified else max(row.peak_rating_centi, rating.rating_centi)
        )
        row.peak_tier = max(row.peak_tier, tier_for_rating(rating.rating_centi, rule=rule))


async def _grant_milestones(
    tx: MatchTx, row: RankedPlayerSeasonRow, rule: RankedRuleConfig, season_key: str, stamp: int
) -> list[RankedRewardRow]:
    """按有效场次与胜场发里程碑，返回这一局真正新发的。"""
    reached = [(spec, row.valid_matches) for spec in milestone_specs(season_key, rule)]
    if (win_spec := win_milestone_spec(season_key, rule)) is not None:
        reached.append((win_spec, row.wins))
    granted = []
    for (threshold, bit, kind, item_code), count in reached:
        if row.milestone_bits & bit or count < threshold:
            continue
        row.milestone_bits |= bit
        reward = RankedRewardRow(
            player_id=row.player_id, season_id=row.season_id, reward_kind=kind, tier_value=threshold,
            item_code=item_code, granted_at_ms=stamp,
        )
        try:
            await tx.insert(reward)
        except DuplicateRowError:
            continue
        granted.append(reward)
    return granted


def _advance_rivalries(
    view: Message,
    row: RankedPlayerSeasonRow,
    opponents: list[int],
    removed: set[int],
    rivals: dict[tuple[int, int], RankedRivalryRow],
    settlements: dict[int, Message],
    score: float,
    stamp: int,
) -> list[RankedRivalryRow]:
    """推进与每个对手的交手账，返回要写回的行；本局有没有雪耻记进 ``view``：可复仇的对手里取败场最多的，再比胜场、再取较小的 ID。"""
    pid, won = row.player_id, score == 1.0
    revenge: tuple[RankedRivalryRow, str] | None = None
    changed = []
    for opponent in opponents:
        prior = rivals.get((pid, opponent))
        name = settlements[opponent].player_display_name if opponent in settlements else ""
        name = "" if opponent in removed else name or (prior.opponent_name if prior else "")
        if won and is_rivalry_revenge_target(prior):
            if revenge is None or (prior.losses, prior.wins, -opponent) > (
                revenge[0].losses, revenge[0].wins, -revenge[0].opponent_id
            ):
                revenge = prior, name
        changed.append(
            next_rivalry_row(
                row.season_id, pid, opponent, name, prior,
                is_draw=score == 0.5, player_won=won, battle_id=int(view.battle_id), stamp=stamp,
            )
        )
    settlement = settlements.get(pid)
    if revenge is not None:
        view.revenged_rival, view.revenged_opponent_name = True, revenge[1]
        view.revenged_wins_after, view.revenged_losses_after = revenge[0].wins + 1, revenge[0].losses
    elif won and settlement is not None and settlement.revenged_rival:
        # 战斗服只给了名字，没说是哪一个：对面有人注销了就不留
        view.revenged_rival, view.revenged_opponent_name = True, "" if removed else settlement.revenged_opponent_name
        view.revenged_wins_after, view.revenged_losses_after = (
            settlement.revenged_wins_after, settlement.revenged_losses_after
        )
    return changed


async def _write_battle_view(tx: MatchTx, view: Message, player_id: int) -> None:
    await tx.insert_ignore(
        RankedBattleRow(
            battle_id=int(view.battle_id), player_id=player_id, season_id=int(view.season_id),
            settled_at_ms=int(view.settled_at_ms), summary=view.SerializeToString(deterministic=True),
        )
    )


async def void_ranked_battle(tx: MatchTx, protocol: Protocol, formation: Message) -> None:
    """作废的论剑局给每人写一行「本局作废」摘要并销掉待了结行：分数、场次、权益都不动。"""
    season_id, battle_id = int(formation.ranked_season_id), int(formation.battle_id)
    if season_id == 0:
        return
    rule, stamp = RankedRuleConfig.from_config_tables(), await tx.now_ms()
    context = protocol.parse("RankedMatchContext", formation.ranked_context)
    presets = {int(m.player_id): m.presets for m in context.members}
    for member in formation.members:
        pid = int(member.player_id)
        rating = await tx.get(RatingRow, pid, MODE_PVP_TEAM)
        centi = rating.rating_centi if rating else DEFAULT_RATING_CENTI
        row = await tx.get(RankedPlayerSeasonRow, season_id, pid) or RankedPlayerSeasonRow()
        tier = tier_for_rating(centi, qualified=row.qualified, rule=rule)
        view = protocol.message(
            "match.RankedBattleSettlementView",
            battle_id=battle_id,
            season_id=season_id,
            team_size=int(context.team_size) or len(formation.members) // 2,
            status=RANKED_MATCH_RATING_VOID,
            player_team_index=member.team_index,
            rating_before_centi=centi,
            rating_after_centi=centi,
            tier_before=tier,
            tier_after=tier,
            season_valid_matches_after=row.valid_matches,
            settled_at_ms=stamp,
            character_preset_id=presets[pid].character_preset_id if pid in presets else 0,
            pet_preset_id=presets[pid].pet_preset_id if pid in presets else 0,
        )
        await _write_battle_view(tx, view, pid)
    await settle_ranked_battle(tx, protocol, battle_id, season_id)


# -- 名局流派 -------------------------------------------------------------------------------------------


def collect_featured_build(
    builds: dict[str, RankedFeaturedBuildRow],
    rule: RankedRuleConfig,
    player_id: int,
    settlement: Message,
    after_centi: int,
    won: bool,
) -> None:
    """把一名玩家的配招计进本局的流派汇总；代表玩家取胜者里分数最高的，同分取较小的 ID。"""
    seal_id, pet_id = int(settlement.final_season_seal_id), int(settlement.starter_pet_table_id)
    key, skills, _ = canonical_build_key(seal_id, pet_id, settlement.core_skill_ids)
    if not key:
        return
    build = builds.get(key)
    if build is None:
        high, low = featured_build_key_hash(key)
        build = builds[key] = RankedFeaturedBuildRow(
            build_key=key, build_key_high=high, build_key_low=low,
            season_seal_id=seal_id, starter_pet_table_id=pet_id, core_skill_ids=skills,
        )
    build.appearances += 1
    if not won:
        return
    build.wins += 1
    build.high_tier_wins += after_centi >= rule.tier_qingfeng_centi
    if build.featured_player_id == 0 or (after_centi, -player_id) > (
        build.featured_rating_centi, -build.featured_player_id
    ):
        build.featured_player_id, build.featured_rating_centi = player_id, after_centi
        build.featured_player_name = settlement.player_display_name


async def merge_featured_builds(tx: MatchTx, protocol: Protocol, after_battle_id: int, limit: int) -> int:
    """把 ``after_battle_id`` 之后一批局的流派增量并进汇总表，返回这一批的最后一局；没有要并的返回 0。

    先锁最新赛季行：多个副本各拿到一批时，一个还没有汇总行的流派会被两边都当成第一次出现，后写的盖掉先写的。
    """
    if await newest_season(tx, lock=True) is None:
        return 0
    pending = await tx.select(
        RankedUnsettledRow, order=("battle_id",), limit=limit, lock=True,
        battle_id__gt=after_battle_id, featured_builds__ne=b"",
    )
    if not pending:
        return 0
    reports = await tx.reports_present(row.battle_id for row in pending)
    totals: dict[tuple[int, int, int], RankedFeaturedBuildRow] = {}
    report_refs: dict[int, int] = {}
    for row in pending:
        for delta in protocol.parse("match.MatchRankedFeaturedBuildList", row.featured_builds).builds:
            key = (row.season_id, int(delta.build_key_high), int(delta.build_key_low))
            if key not in totals:
                totals[key] = await tx.get(RankedFeaturedBuildRow, *key, lock=True) or RankedFeaturedBuildRow(
                    season_id=row.season_id, build_key_high=key[1], build_key_low=key[2], build_key=delta.build_key,
                    season_seal_id=delta.season_seal_id, starter_pet_table_id=delta.starter_pet_table_id,
                    core_skill_ids=delta.core_skill_ids,
                )
            _fold_featured_build(totals[key], delta, row.battle_id in reports, report_refs)
    # 代表玩家已经注销的不写名字。只读不锁：手里已有赛季行，再锁护栏行次序就反了；他的收尾清名字之前也锁最新赛季行，
    # 要么已经提交、这里看得到墓碑，要么排在后面、把这里写的清掉
    removed = await tx.removed_players(total.featured_player_id for total in totals.values())
    for total in totals.values():
        if total.featured_player_id in removed:
            total.featured_player_name = ""
    await tx.put(*totals.values())
    await tx.delete_where(RankedUnsettledRow, battle_id__in=[row.battle_id for row in pending])
    await tx.adjust_report_refs(report_refs)
    return pending[-1].battle_id


def _fold_featured_build(
    total: RankedFeaturedBuildRow, delta: Message, has_report: bool, report_refs: dict[int, int]
) -> None:
    """累加一局的增量。本局存着战报、且代表玩家分数不低于现任时才换代表战报：新的加一份引用护住正文，旧的减一份。"""
    total.appearances += delta.appearances
    total.wins += delta.wins
    total.high_tier_wins += delta.high_tier_wins
    total.updated_ms = max(total.updated_ms, delta.updated_ms)
    if (
        delta.featured_player_id == 0
        or not has_report
        or (total.featured_battle_id and delta.featured_rating_centi < total.featured_rating_centi)
    ):
        return
    report_refs[delta.featured_battle_id] = report_refs.get(delta.featured_battle_id, 0) + 1
    if total.featured_battle_id:
        report_refs[total.featured_battle_id] = report_refs.get(total.featured_battle_id, 0) - 1
    total.featured_battle_id, total.featured_player_id = delta.featured_battle_id, delta.featured_player_id
    total.featured_player_name, total.featured_rating_centi = delta.featured_player_name, delta.featured_rating_centi
    total.featured_team_size, total.featured_total_rounds = delta.featured_team_size, delta.featured_total_rounds


async def is_featured_replay(tx: MatchTx, battle_id: int) -> bool:
    """这一局是不是某个热门流派的代表战报；是就允许任何人观摩。"""
    return bool(await tx.select(RankedFeaturedBuildRow, limit=1, featured_battle_id=battle_id))


# -- 计分局的统一入口 -----------------------------------------------------------------------------------


async def apply_rated_result(
    store, protocol: Protocol, event: Message, rule: RankedRuleConfig | None = None
) -> RatingApplyResult:
    """计分局（1V1、5V5、人宠会武）的战果入账，带排位上下文的走论剑；其余模式与没分胜负的局忽略。同一局重放不重复。"""
    battle_id, mode = int(event.battle_id), int(event.match_mode)
    ignored = RatingApplyResult(outcome=RATING_OUTCOME_IGNORED, battle_id=battle_id, mode=mode)
    if battle_id == 0 or not is_rated_mode(mode):
        return ignored
    score_a, round_cap, rated = rated_score_a(event)
    team_a, team_b, ok = split_result_teams(event)
    if not rated or not ok:
        logger.info("rating battle result ignored battle_id=%d mode=%d outcome=%d", battle_id, mode, event.outcome)
        return ignored
    if round_cap:
        logger.info(
            "rating round limit reached; settling as draw battle_id=%d mode=%d basis=%s rounds=%d",
            battle_id, mode, round_cap, event.total_rounds,
        )
    if mode == MODE_PVP_TEAM and event.ranked_context.season_id:
        rule = rule or RankedRuleConfig.from_config_tables()
        result = await store.run_row_tx(
            lambda tx: apply_ranked_rating(tx, protocol, rule, event, team_a, team_b, score_a)
        )
    else:
        result = await store.run_row_tx(lambda tx: apply_rating(tx, protocol, event, team_a, team_b, score_a))
    if result.unpublished:
        logger.error("rating saved after its board source stopped; not published battle_id=%d mode=%d", battle_id, mode)
    return result
