"""删角收尾：清一名角色在 ``rows.py`` 各表里的行（对照 Go ``authority/role_fence_purge.go``）。

打得越久行越多（论剑每名对手一行、每局一行，热门残局的闯关记录上万行），一个事务清不完，所以每次只清一批，
没清完返回 True，协调者下一轮接着来。每一批自己是完整的：宿敌行和对手那一行上他的名字、待摘榜和评分行各在同一个事务里。

``match_rating_applied``、``match_grudge_applied`` 按对局记「这一局只入账一次」，删了重放会给同局其他人再算一次，保留。
"""

from __future__ import annotations

from ..protocol import Protocol
from .model import PURGE_BATCH_ROWS, PURGE_BATCH_STATEMENTS
from .ranked import newest_season
from .rating import is_rated_mode
from .rows import (
    DuelCooldownRow,
    GrudgeLogRow,
    GrudgeRelationRow,
    MatchTx,
    RankedBattleRow,
    RankedFeaturedBuildRow,
    RankedPlayerPrefsRow,
    RankedPlayerSeasonRow,
    RankedRewardRow,
    RankedRivalryRow,
    RankedSeasonRow,
    RankRemovalRow,
    RatingRow,
    SpectatorHeadRow,
    SpectatorIntentRow,
    TacticalPuzzleClearRow,
    TacticalPuzzleRow,
    TrialChallengeCardRow,
)


async def purge_role_rows(tx: MatchTx, protocol: Protocol, player_id: int) -> bool:
    """清一批；返回还有没有剩。调用方已锁着他的护栏行、核过是墓碑。"""
    if (
        # 按赛季行找他打过哪几季，要排在删赛季行之前
        await _purge_rivalries(tx, player_id)
        or await _purge_grudges(tx, player_id)
        # 锁着他的残局行，排在后面：清别的表时不挡别人闯关
        or await purge_puzzle_clears(tx, player_id)
    ):
        return True

    # 名局流派里代表玩家是他的只清展示名。增量并进汇总表（merge_featured_builds）也先锁最新赛季行：
    # 要么它先提交、名字在这里清掉，要么它等我们提交、看到墓碑就不写。锁序是 赛季行 → 汇总行 → 战报正文，所以排在减引用之前
    await newest_season(tx, lock=True)
    await tx.update_where(RankedFeaturedBuildRow, {"featured_player_name": ""}, featured_player_id=player_id)

    report_refs: dict[int, int] = {}
    for card in await tx.select(TrialChallengeCardRow, owner_player_id=player_id):
        if protocol.parse("match.TrialChallengeCardView", card.card_view).has_replay:
            report_refs[card.battle_id] = report_refs.get(card.battle_id, 0) - 1
    await tx.delete_where(TrialChallengeCardRow, owner_player_id=player_id)
    for puzzle in await tx.select(TacticalPuzzleRow, author_player_id=player_id):
        if puzzle.verified_battle_id:
            report_refs[puzzle.verified_battle_id] = report_refs.get(puzzle.verified_battle_id, 0) - 1
    await tx.delete_where(TacticalPuzzleRow, author_player_id=player_id)
    await tx.adjust_report_refs(report_refs)

    # 评分行在，榜上就可能有他：先记待摘榜再删评分行
    stamp = await tx.now_ms()
    for rating in await tx.select(RatingRow, player_id=player_id):
        if is_rated_mode(rating.mode):
            await tx.insert_ignore(RankRemovalRow(mode=rating.mode, player_id=player_id, created_ms=stamp))
    for cls, column in (
        (RatingRow, "player_id"),
        (RankedPlayerPrefsRow, "player_id"),
        (RankedPlayerSeasonRow, "player_id"),
        (RankedRewardRow, "player_id"),
        (RankedBattleRow, "player_id"),
        (SpectatorIntentRow, "player_id"),
        (SpectatorHeadRow, "player_id"),
        # 他下战书的冷却与当日计数；别人对他的冷却行只有双方 ID 与时刻，是对方的数据
        (DuelCooldownRow, "challenger_player_id"),
    ):
        if await tx.delete_page(cls, PURGE_BATCH_ROWS, **{column: player_id}) == PURGE_BATCH_ROWS:
            return True
    # 放在删赛季行之后：换季定榜首要先锁他那一行，走到这里时要么名字已经写上、在这里清掉，要么那一行没了、不会再写他
    await tx.update_where(RankedSeasonRow, {"champion_name": ""}, champion_player_id=player_id)
    return False


async def _purge_rivalries(tx: MatchTx, player_id: int) -> bool:
    """宿敌关系是对称的：清掉一批对手那一行上他的名字（对手自己的胜负不动），再删他自己的这一批行。

    他有行的赛季一条语句找出来。逐季各查一次的话，赛季只增不删，语句数跟着开服时间涨，总有一天一轮做不完、永远注销不掉。
    """
    seasons = {row.season_id for row in await tx.select(RankedPlayerSeasonRow, player_id=player_id)}
    seasons |= {row.season_id for row in await tx.select(RankedSeasonRow)}
    rows = await tx.select(
        RankedRivalryRow, order=("season_id", "opponent_id"), limit=PURGE_BATCH_ROWS,
        season_id__in=seasons, player_id=player_id,
    )
    opponents_by_season: dict[int, list[int]] = {}
    for row in rows:
        opponents_by_season.setdefault(row.season_id, []).append(row.opponent_id)
    # 每季两条语句。赛季与对手两个 IN 列表不能合进一条：范围数是两边相乘，超出优化器的内存上限就退回全表扫描
    for season_id in sorted(opponents_by_season)[: PURGE_BATCH_STATEMENTS // 2]:
        opponents = opponents_by_season[season_id]
        await tx.update_where(
            RankedRivalryRow, {"opponent_name": ""}, season_id=season_id, player_id__in=opponents, opponent_id=player_id
        )
        await tx.delete_where(RankedRivalryRow, season_id=season_id, player_id=player_id, opponent_id__in=opponents)
    return bool(rows)


async def _purge_grudges(tx: MatchTx, player_id: int) -> bool:
    """他自己的恩怨整删；别人恩怨录里指向他的只清名字，对方的胜负是对方的历史。

    镜像行全部清完才删他自己的行。不按他自己的行回查对端：两边各自只留最近 50 位，他裁掉的对手可能还留着他。
    """
    mirrors = await tx.select(
        GrudgeRelationRow, order=("player_id", "owner_revision"), limit=PURGE_BATCH_STATEMENTS,
        peer_player_id=player_id, peer_name__ne="",
    )
    for row in mirrors:
        await tx.update(row, peer_name="")
    if mirrors:
        return True
    return (
        await tx.delete_page(GrudgeLogRow, PURGE_BATCH_ROWS, player_id=player_id) == PURGE_BATCH_ROWS
        or await tx.delete_page(GrudgeRelationRow, PURGE_BATCH_ROWS, player_id=player_id) == PURGE_BATCH_ROWS
    )


async def purge_puzzle_clears(tx: MatchTx, player_id: int) -> bool:
    """删一批闯关记录：别人在他出的残局上的、他自己的。先锁残局行，锁住之后没有人能再给它添记录。"""
    for puzzle in await tx.select(TacticalPuzzleRow, author_player_id=player_id):
        await tx.get(TacticalPuzzleRow, puzzle.puzzle_id, lock=True)
        deleted = await tx.delete_page(TacticalPuzzleClearRow, PURGE_BATCH_ROWS, puzzle_id=puzzle.puzzle_id)
        if deleted == PURGE_BATCH_ROWS:
            return True
    return await tx.delete_page(TacticalPuzzleClearRow, PURGE_BATCH_ROWS, player_id=player_id) == PURGE_BATCH_ROWS
