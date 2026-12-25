"""一局全天帮战的结算。

先按普通读把这一局怎么分账算成 `WarPlan`，再开一笔事务按锁序加锁、核对算的时候看到的东西都没变、一起写库。
同一座灵脉、同一个人身上的几局会同时结算：谁先提交谁算数，后提交的发现依据变了就整笔回滚，重读重算。
`guild_war_battle` 的主键保证一局只结算一次，结果消息重复送达也不会重复发奖。
"""

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace

from google.protobuf.message import Message

from .model import (
    AssetOpRow,
    BATTLE_OUTCOME_DRAW,
    BATTLE_OUTCOME_SIDE_A_WIN,
    BATTLE_OUTCOME_SIDE_B_WIN,
    COUNTER_KIND_WAR_BOUNTY_PAYOUT,
    CreditFenceVerdict,
    OP_KIND_BOUNTY_PAYOUT,
    OP_KIND_WAR_REWARD,
    TX_GUILD_BOUNTY_PAYOUT,
    TX_GUILD_BOUNTY_REFUND,
    TX_GUILD_WAR_REWARD,
    WarCreditOwed,
    day_key,
    week_key,
)
from .store import GuildTx, _TxRollbackReturn
from .war_repo import (
    WAR_COUNTER_REF_ID,
    GuildWarRepo,
    add_dividend_shares,
    lock_player_state,
    lock_weekly_progress,
    mark_rivalry,
    open_feud_between,
)
from .war_roster import in_frozen_order, most_repeated_pairing, most_sieges_by_one_attacker
from .war_rows import (
    BOUNTY,
    FEUD,
    LEYLINE,
    PLAYER_STATE,
    WAR_BATTLE,
    WEEKLY_PROGRESS,
    BountyRow,
    FeudRow,
    PlayerStateRow,
    WarBattleRow,
    WeeklyProgressRow,
)
from .war_rules import (
    BATTLE_KIND_BOUNTY_HUNT,
    BATTLE_KIND_GARRISON_SIEGE,
    BOUNTY_STATUS_COMPLETED,
    BOUNTY_TAG_BANNER_BREAK,
    BOUNTY_TAG_NONE,
    BOUNTY_TAG_STREAK_END,
    BannerDelta,
    BattleSummary,
    BountyResolution,
    FEUD_STATUS_ACTIVE,
    NO_BOUNTY_CHANGE,
    NO_REWARD,
    WORK_SHARDS,
    WarReward,
    accrue_dividend,
    apply_banner_impact,
    current_player_state,
    diminish_percent_for_count,
    earns_base_reward,
    find_leyline_basis,
    resolve_bounty,
    score_feud_battle,
    side_base_reward,
    siege_diminish_percent,
    streak_jackpot,
    with_streak_result,
    with_weekly_mvp,
)

logger = logging.getLogger(__name__)

# 同一座灵脉上同时收官的局数有限，三次之内基本都能落定；还冲突就抛给消费者，隔一会儿重投。
_SETTLE_ATTEMPTS = 3
# 递减到第 9 场就归零，半小时内的 200 场足够数清。
_RECENT_BATTLE_SCAN_LIMIT = 200

_LockFences = Callable[[Iterable[int]], Awaitable[dict[int, int]]]


class WarSettleStaleError(Exception):
    """算这一局时读到的东西已经被别的事务改掉，要重读重算。"""


@dataclass(frozen=True, slots=True)
class WarSide:
    """一局里的一方。`player_ids` 按开战时冻结的次序；守方是灵脉守卫或守旗快照时没有真人，为空。"""

    guild_id: int
    player_ids: tuple[int, ...]
    won: bool

    @property
    def lead_id(self) -> int:
        """这一方的首人：攻方是发起人，守方是被挑战的人；没有真人时是 0。"""
        return self.player_ids[0] if self.player_ids else 0


@dataclass(frozen=True, slots=True)
class WarBattleFacts:
    """一局帮战的终局事实，全部取自战斗服的结果事件。"""

    battle_id: int
    zone_id: int
    battle_kind: int
    leyline_id: int
    bounty_id: int
    outcome: int
    total_rounds: int
    finished_ms: int
    gold_leyline: bool
    rival: bool
    attacker: WarSide
    defender: WarSide
    fled_ids: frozenset[int]
    settlements: Mapping[int, Message]

    @classmethod
    def from_event(cls, event: Message, now_ms: int) -> "WarBattleFacts | None":
        """从结果事件取出事实。缺战斗号或攻方帮、终局不是胜负平的没法结算，返回 None。"""
        war = event.activity_context.guild_war
        if not event.battle_id or not war.attacker_guild_id:
            logger.error("guild war result skipped: battle_id or attacker_guild_id is missing battle_id=%d", event.battle_id)
            return None
        if event.outcome not in (BATTLE_OUTCOME_SIDE_A_WIN, BATTLE_OUTCOME_SIDE_B_WIN, BATTLE_OUTCOME_DRAW):
            # 作废的对局按约定不会发到这里；万一到了也不能当平局发奖。
            logger.error("guild war result skipped: outcome %d is not a win, loss or draw battle_id=%d", event.outcome, event.battle_id)
            return None
        players: dict[int, tuple[int, ...]] = defaultdict(tuple)
        for team in event.teams:
            players[team.team_index] += tuple(team.player_ids)
        attacker_ids = in_frozen_order(players[0], war.attacker_player_ids)
        defender_ids = in_frozen_order(players[1], war.defender_player_ids)
        return cls(
            battle_id=event.battle_id,
            zone_id=war.zone_id,
            battle_kind=war.war_battle_kind,
            leyline_id=war.leyline_id,
            bounty_id=war.bounty_id,
            outcome=event.outcome,
            total_rounds=event.total_rounds,
            finished_ms=event.finished_at_ms or now_ms,
            gold_leyline=war.gold_leyline_bonus,
            rival=war.rivalry_bonus,
            attacker=WarSide(war.attacker_guild_id, attacker_ids, event.outcome == BATTLE_OUTCOME_SIDE_A_WIN),
            defender=WarSide(war.defender_guild_id, defender_ids, event.outcome == BATTLE_OUTCOME_SIDE_B_WIN),
            fled_ids=frozenset(event.fled_player_ids),
            settlements={row.player_id: row for row in event.settlements},
        )

    @property
    def player_ids(self) -> tuple[int, ...]:
        return self.attacker.player_ids + self.defender.player_ids

    @property
    def live_pvp(self) -> bool:
        return self.battle_kind != BATTLE_KIND_GARRISON_SIEGE

    @property
    def hunts_bounty(self) -> bool:
        return self.battle_kind == BATTLE_KIND_BOUNTY_HUNT and self.bounty_id != 0


@dataclass(frozen=True, slots=True)
class PlayerCredit:
    """一名参战者这一局的入账。帮会资金一方只有一份，记在这一方第一个拿到基础奖励的人名下。"""

    player_id: int
    guild_id: int
    reward: WarReward
    won: bool  # 本方赢了并且他没逃跑
    opponent_id: int


@dataclass(frozen=True, slots=True)
class WarPlan:
    """按普通读算好的一局分账，带着算的时候看到的状态；提交前逐项核对它们没变。"""

    week: int
    feud: FeudRow | None
    fighter_states: dict[int, PlayerStateRow]
    diminish_percent: int
    repeat_opponent: bool
    attacker_reward: WarReward
    defender_reward: WarReward
    banner: BannerDelta | None
    ended_streak: int
    streak_bonus: WarReward
    winner_bonus: WarReward
    outcome_tag: int
    credits: tuple[PlayerCredit, ...]
    no_base_reward_ids: tuple[int, ...]
    guild_names: dict[int, str]


@dataclass(frozen=True, slots=True)
class WarSettlement:
    """一局已经落库的结算，当场投递和播报要用的都在这里。"""

    facts: WarBattleFacts
    plan: WarPlan
    battle: WarBattleRow
    bounty: BountyRow | None
    resolution: BountyResolution
    asset_ops: tuple[AssetOpRow, ...]
    new_winner_streak: int  # 胜方首人这一局刚涨到的连胜数；没涨是 0


async def settle_war_battle(
    repo: GuildWarRepo,
    facts: WarBattleFacts,
    *,
    player_names: Mapping[int, str],
    encode_silver: Callable[[int], bytes],
    lease_until_ms: int,
) -> WarSettlement | None:
    """结算一局并返回结果；这一局早已结算过就返回 None。抛异常表示什么都没提交，可以重投。"""
    if facts.leyline_id:
        await repo.zone_leylines(facts.zone_id, facts.finished_ms)
    # 指令号在事务外发好，重算时沿用，没用上的作废。
    allocate = repo.store.allocate_op_id
    reward_op_ids = {player_id: await allocate() for player_id in facts.player_ids}
    bounty_op_ids = (await allocate(), await allocate()) if facts.hunts_bounty else (0, 0)

    attempt = 1
    while True:
        plan = await repo.store._run_tx(lambda tx: _plan_settlement(tx, repo, facts), read_only=True)
        if plan is None:
            return None
        try:
            committed = await repo.store.run_credit_tx(
                lambda tx, lock_fences: _SettleTx(
                    repo, tx, lock_fences, facts, plan, player_names, encode_silver, reward_op_ids, bounty_op_ids, lease_until_ms
                ).run()
            )
            break
        except WarSettleStaleError as stale:
            if attempt == _SETTLE_ATTEMPTS:
                raise
            logger.info(
                "guild war settlement basis changed, recomputing battle_id=%d attempt=%d reason=%s",
                facts.battle_id, attempt, stale,
            )
            attempt += 1
    if committed is None:
        return None
    settlement, notes = committed
    notes.log(facts)
    return settlement


# -- 第一步：定计划 ------------------------------------------------------------------------------------


async def _plan_settlement(tx: GuildTx, repo: GuildWarRepo, facts: WarBattleFacts) -> WarPlan | None:
    """按普通读算这一局怎么分；已经结算过返回 None。"""
    if await tx.war_get(WAR_BATTLE, facts.battle_id) is not None:
        return None
    rule, now_ms = repo.rule, facts.finished_ms
    attacker, defender = facts.attacker, facts.defender
    week = week_key(now_ms)
    guild_names = await tx.get_guild_names(tuple({attacker.guild_id, defender.guild_id} - {0}))
    feud = await open_feud_between(tx, attacker.guild_id, defender.guild_id, now_ms)
    # 全部参战者的状态要先于近期对局读：两次读之间落定的那一局，提交时核对他们的状态才能发现。
    fighter_states = {
        pid: current_player_state(await tx.war_get(PLAYER_STATE, pid), pid, facts.zone_id, week)
        for pid in facts.player_ids
    }
    diminish_percent, repeat_opponent = await _diminish(tx, facts, rule.diminish_window_sec, feud is not None)

    def _base_reward(side: WarSide) -> WarReward:
        return side_base_reward(
            rule,
            facts.battle_kind,
            won=side.won,
            diminish_percent=diminish_percent,
            gold_leyline=facts.gold_leyline,
            rival=facts.rival,
            feud=feud is not None,
        )

    attacker_reward, defender_reward = _base_reward(attacker), _base_reward(defender)
    banner = await _plan_banner(tx, repo, facts, attacker_guild_gone=attacker.guild_id not in guild_names)

    # 额外奖励只给胜方首人，而且要他自己打到最后：首功和终结都得是本人打下来的。
    winner, loser = (attacker, defender) if attacker.won else (defender, attacker)
    earns_bonus = facts.outcome != BATTLE_OUTCOME_DRAW and winner.lead_id != 0 and winner.lead_id not in facts.fled_ids
    ended_streak, streak_bonus, winner_bonus, outcome_tag = 0, NO_REWARD, NO_REWARD, BOUNTY_TAG_NONE
    if facts.outcome != BATTLE_OUTCOME_DRAW and loser.lead_id:
        beaten = fighter_states[loser.lead_id]
        ended_streak = beaten.streak_count
        if earns_bonus:
            streak_bonus = streak_jackpot(beaten.streak_count, beaten.streak_distinct_count)
    if streak_bonus != NO_REWARD:
        winner_bonus, outcome_tag = streak_bonus, BOUNTY_TAG_STREAK_END
    if earns_bonus and banner is not None and banner.break_bonus != NO_REWARD:
        winner_bonus, outcome_tag = winner_bonus + banner.break_bonus, BOUNTY_TAG_BANNER_BREAK

    credits: list[PlayerCredit] = []
    no_base_reward_ids: list[int] = []
    for side, opponent, base in ((attacker, defender, attacker_reward), (defender, attacker, defender_reward)):
        funds_paid = False
        for player_id in side.player_ids:
            fled = player_id in facts.fled_ids
            reward = NO_REWARD
            if earns_base_reward(won=side.won, fled=fled, settlement=facts.settlements.get(player_id)):
                reward = replace(base, funds=0) if funds_paid else base
                funds_paid = True
            else:
                no_base_reward_ids.append(player_id)
            if side.won and player_id == side.lead_id:
                reward += winner_bonus
            credits.append(PlayerCredit(player_id, side.guild_id, reward, side.won and not fled, opponent.lead_id))

    return WarPlan(
        week=week,
        feud=feud,
        fighter_states=fighter_states,
        diminish_percent=diminish_percent,
        repeat_opponent=repeat_opponent,
        attacker_reward=attacker_reward,
        defender_reward=defender_reward,
        banner=banner,
        ended_streak=ended_streak,
        streak_bonus=streak_bonus,
        winner_bonus=winner_bonus,
        outcome_tag=outcome_tag,
        credits=tuple(credits),
        no_base_reward_ids=tuple(no_base_reward_ids),
        guild_names=guild_names,
    )


async def _diminish(tx: GuildTx, facts: WarBattleFacts, window_sec: int, feud_active: bool) -> tuple[int, bool]:
    """半小时内反复打同一个目标的收益递减，返回 (百分比, 这个对手半小时内打过没有)。

    真人局看交手最多的那一对，两个方向的对局都数；攻旗看来得最多的那名攻方。
    """
    attacker, defender = facts.attacker, facts.defender
    since = ("finished_at_ms", ">=", facts.finished_ms - window_sec * 1000)

    async def _recent(attacker_guild: int, defender_guild: int, *where) -> list[BattleSummary]:
        rows = await tx.war_find(
            WAR_BATTLE,
            ("attacker_guild_id", "=", attacker_guild),
            ("defender_guild_id", "=", defender_guild),
            since,
            *where,
            order=("-finished_at_ms",),
            limit=_RECENT_BATTLE_SCAN_LIMIT,
        )
        return [BattleSummary.decode(row.summary_payload) for row in rows]

    if not facts.live_pvp:
        sieges = await _recent(
            attacker.guild_id,
            defender.guild_id,
            ("war_battle_kind", "=", BATTLE_KIND_GARRISON_SIEGE),
            ("leyline_id", "=", facts.leyline_id),
        )
        return siege_diminish_percent(most_sieges_by_one_attacker(sieges, attacker.player_ids)), False
    if not attacker.lead_id or not defender.lead_id:
        return 100, False

    recent = await _recent(attacker.guild_id, defender.guild_id) + await _recent(defender.guild_id, attacker.guild_id)
    fights = most_repeated_pairing(recent, attacker.player_ids, defender.player_ids)
    return diminish_percent_for_count(fights, feud_active=feud_active), fights > 0


async def _plan_banner(
    tx: GuildTx, repo: GuildWarRepo, facts: WarBattleFacts, *, attacker_guild_gone: bool
) -> BannerDelta | None:
    """这一局怎么动旗势。守方帮已经不是灵脉主人时不动：别家在这里打架，或者开战之后灵脉易主，都不能动第三方的旗。"""
    if not facts.leyline_id:
        return None
    rows = await tx.war_find(LEYLINE, ("zone_id", "=", facts.zone_id), order=("leyline_id",))
    current, attacker_owns_other = find_leyline_basis(rows, facts.leyline_id, facts.attacker.guild_id)
    if current is None or current.owner_guild_id != facts.defender.guild_id:
        return None
    return apply_banner_impact(
        repo.rule,
        current,
        attacker_guild_id=facts.attacker.guild_id,
        attacker_owns_other=attacker_owns_other,
        attacker_guild_gone=attacker_guild_gone,
        attacker_won=facts.attacker.won,
        live_pvp=facts.live_pvp,
        gold_leyline=facts.gold_leyline,
        now_ms=facts.finished_ms,
    )


# -- 第二步：落库 --------------------------------------------------------------------------------------


@dataclass(slots=True)
class _SettleNotes:
    """结算照常提交、但有人没拿到或晚到账的情况，提交之后写进日志。"""

    bounty_kept_reason: str = ""
    owed: list[WarCreditOwed] = field(default_factory=list)
    removed_player_ids: tuple[int, ...] = ()
    issuer_guild_gone: bool = False

    def log(self, facts: WarBattleFacts) -> None:
        if self.bounty_kept_reason:
            logger.info(
                "guild war bounty kept active battle_id=%d bounty_id=%d reason=%s",
                facts.battle_id, facts.bounty_id, self.bounty_kept_reason,
            )
        for credit in self.owed:
            logger.info(
                "guild war credit deferred to the owed queue battle_id=%d op_id=%d player_id=%d",
                facts.battle_id, credit.op_id, credit.player_id,
            )
        if self.removed_player_ids:
            logger.error(
                "guild war players have been removed, nothing is written for them battle_id=%d player_ids=%s",
                facts.battle_id, self.removed_player_ids,
            )
        if self.issuer_guild_gone:
            logger.error(
                "guild war bounty torn but its issuer guild is gone, the funds half is not refunded battle_id=%d bounty_id=%d",
                facts.battle_id, facts.bounty_id,
            )


class _SettleTx:
    """一笔结算事务。`run` 里各步的先后就是加锁顺序，不能调换。"""

    def __init__(
        self,
        repo: GuildWarRepo,
        tx: GuildTx,
        lock_fences: _LockFences,
        facts: WarBattleFacts,
        plan: WarPlan,
        player_names: Mapping[int, str],
        encode_silver: Callable[[int], bytes],
        reward_op_ids: Mapping[int, int],
        bounty_op_ids: tuple[int, int],
        lease_until_ms: int,
    ) -> None:
        self._repo = repo
        self._rule = repo.rule
        self._tx = tx
        self._lock_fences = lock_fences
        self._facts = facts
        self._plan = plan
        self._player_names = player_names
        self._encode_silver = encode_silver
        self._reward_op_ids = reward_op_ids
        self._payout_op_id, self._refund_op_id = bounty_op_ids
        self._lease_until_ms = lease_until_ms
        self._now_ms = facts.finished_ms

        self._bounty: BountyRow | None = None
        self._resolution = NO_BOUNTY_CHANGE
        self._verdicts: dict[int, int] = {}
        self._credits = plan.credits
        self._asset_ops: list[AssetOpRow] = []
        self._former_owner_shares = 0
        self._progress: dict[int, WeeklyProgressRow] = {}
        self._new_winner_streak = 0
        self._notes = _SettleNotes()

    async def run(self) -> tuple[WarSettlement, _SettleNotes]:
        await self._decide_bounty()
        await self._pay_guilds()
        await self._pay_contribution()
        await self._insert_asset_ops()
        await self._move_banner()
        await self._add_weekly_progress()
        await self._update_player_states()
        await self._write_bounty()
        battle = await self._insert_battle()
        await self._record_rivalry_and_feud()
        for owed in self._notes.owed:
            await self._tx.insert_war_credit_owed(owed)
        settlement = WarSettlement(
            facts=self._facts,
            plan=self._plan,
            battle=battle,
            bounty=self._bounty,
            resolution=self._resolution,
            asset_ops=tuple(self._asset_ops),
            new_winner_streak=self._new_winner_streak,
        )
        return settlement, self._notes

    def _removed(self, player_id: int) -> bool:
        return self._verdicts[player_id] == CreditFenceVerdict.REMOVED

    def _guild_reward(self, guild_id: int) -> WarReward:
        return sum((credit.reward for credit in self._credits if credit.guild_id == guild_id), NO_REWARD)

    def _resolve(self, bounty: BountyRow | None) -> BountyResolution:
        attacker, defender, fled = self._facts.attacker, self._facts.defender, self._facts.fled_ids
        return resolve_bounty(
            bounty,
            self._rule,
            war_battle_kind=self._facts.battle_kind,
            zones=self._repo.same_zones(self._facts.zone_id),
            hunter_guild_id=attacker.guild_id,
            hunter_id=attacker.lead_id,
            target_id=defender.lead_id,
            hunter_won=attacker.won and attacker.lead_id not in fled,
            target_won=defender.won and defender.lead_id not in fled,
            now_ms=self._now_ms,
        )

    async def _decide_bounty(self) -> None:
        """定追杀令的去向，并锁住全部入账目标的护栏副本（事务里的第一把锁）。

        领赏人今天领满了或者已经删角，这张单就原样保留：托管不动，反杀数也不加，不会有人白打或者钱凭空没了。
        """
        resolution = NO_BOUNTY_CHANGE
        if self._facts.hunts_bounty:
            self._bounty = await self._tx.war_get(BOUNTY, self._facts.bounty_id)
            resolution = self._resolve(self._bounty)
        if resolution.payout_silver:
            day = day_key(self._now_ms)
            used = await self._tx.get_counter_usage(resolution.recipient_id, COUNTER_KIND_WAR_BOUNTY_PAYOUT, (day,))
            if used.get((WAR_COUNTER_REF_ID, day), 0) >= self._rule.bounty_daily_payout_limit:
                self._notes.bounty_kept_reason = f"player {resolution.recipient_id} reached the daily payout limit"
                resolution = NO_BOUNTY_CHANGE

        targets = {credit.player_id for credit in self._credits}
        if resolution.issuer_refund_silver:
            targets.add(self._bounty.issuer_player_id)
        self._verdicts = await self._lock_fences(targets)
        self._notes.removed_player_ids = tuple(pid for pid in sorted(targets) if self._removed(pid))
        if resolution.recipient_id and self._removed(resolution.recipient_id):
            self._notes.bounty_kept_reason = f"player {resolution.recipient_id} has been removed"
            resolution = NO_BOUNTY_CHANGE

        self._resolution = resolution
        # 追杀和反杀奖励里的银两和托管合成一条领赏指令，其余几项并进领赏人这一局的入账。
        extra = replace(resolution.bonus, silver=0)
        self._credits = tuple(
            replace(credit, reward=credit.reward + extra) if credit.player_id == resolution.recipient_id else credit
            for credit in self._credits
        )

    async def _pay_guilds(self) -> None:
        funds: dict[int, int] = defaultdict(int)
        for credit in self._credits:
            funds[credit.guild_id] += credit.reward.funds
        refund = self._resolution.issuer_refund_funds
        if refund:
            funds[self._bounty.issuer_guild_id] += refund
        locks = {guild_id for guild_id, amount in funds.items() if amount}
        attacker_guild, banner = self._facts.attacker.guild_id, self._plan.banner
        captures = banner is not None and banner.broke_banner
        if captures:
            # 攻方帮还在不在决定占不占得了；旧主下面要结清分红，会加帮会资金。
            locks |= {attacker_guild, banner.owner_before}
        for guild_id in sorted(locks - {0}):
            exists = await self._tx.lock_guild(guild_id) is not None
            if captures and guild_id == attacker_guild and exists == banner.attacker_guild_gone:
                raise WarSettleStaleError("attacker guild was disbanded")
            if exists and funds[guild_id]:
                await self._tx.credit_guild_funds(guild_id, funds[guild_id])
            if not exists and refund and guild_id == self._bounty.issuer_guild_id:
                self._notes.issuer_guild_gone = True

    async def _pay_contribution(self) -> None:
        """给还在帮里的人加帮贡；打完已经退帮的人没有这一项。"""
        for credit in sorted(self._credits, key=lambda credit: (credit.guild_id, credit.player_id)):
            if not credit.guild_id or not credit.reward.contribution or self._removed(credit.player_id):
                continue
            if await self._tx.lock_member(credit.guild_id, credit.player_id) is not None:
                await self._tx.credit_member_contribution(
                    credit.guild_id, credit.player_id, credit.reward.contribution
                )

    async def _insert_asset_ops(self) -> None:
        """银两走资产指令：战后奖励、领赏、撕单退给发布人的托管。此刻收不了的人记待入账，不拖累其他人。"""
        facts, resolution = self._facts, self._resolution
        day = day_key(self._now_ms)

        def _silver(
            op_id: int, player_id: int, guild_id: int, kind: int, tx_type: int, ref_id: int, period: int, silver: int
        ) -> WarCreditOwed:
            return WarCreditOwed(
                player_id=player_id,
                op_id=op_id,
                guild_id=guild_id,
                kind=kind,
                tx_type=tx_type,
                ref_id=ref_id,
                period_key=period,
                payload=self._encode_silver(silver),
                source_id=facts.battle_id,
                created_ms=self._now_ms,
            )

        transfers = [
            _silver(
                self._reward_op_ids[credit.player_id], credit.player_id, credit.guild_id,
                OP_KIND_WAR_REWARD, TX_GUILD_WAR_REWARD, facts.leyline_id, self._plan.week, credit.reward.silver,
            )
            for credit in self._credits
            if credit.reward.silver
        ]
        if resolution.payout_silver:
            recipient_guild = next(c.guild_id for c in self._credits if c.player_id == resolution.recipient_id)
            transfers.append(
                _silver(
                    self._payout_op_id, resolution.recipient_id, recipient_guild,
                    OP_KIND_BOUNTY_PAYOUT, TX_GUILD_BOUNTY_PAYOUT, self._bounty.tier, day, resolution.payout_silver,
                )
            )
        if resolution.issuer_refund_silver:
            transfers.append(
                _silver(
                    self._refund_op_id, self._bounty.issuer_player_id, self._bounty.issuer_guild_id,
                    OP_KIND_BOUNTY_PAYOUT, TX_GUILD_BOUNTY_REFUND, self._bounty.tier, 0, resolution.issuer_refund_silver,
                )
            )
        for transfer in sorted(transfers, key=lambda transfer: transfer.player_id):
            if self._removed(transfer.player_id):
                continue
            op, owed = await self._repo.store.insert_war_credit(
                self._tx,
                transfer,
                self._verdicts[transfer.player_id],
                self._now_ms,
                lease_until_ms=self._lease_until_ms,
                lease_token=facts.battle_id,
            )
            if owed is not None:
                self._notes.owed.append(owed)
            else:
                self._asset_ops.append(op)
        # 记进待入账的领赏也占次数：钱只是晚到，不是没领。
        if resolution.payout_silver and not await self._tx.upsert_counter_with_limit(
            resolution.recipient_id, COUNTER_KIND_WAR_BOUNTY_PAYOUT, WAR_COUNTER_REF_ID, day, 1,
            self._rule.bounty_daily_payout_limit, self._now_ms,
        ):
            raise WarSettleStaleError("the daily bounty payout limit was just reached")

    async def _move_banner(self) -> None:
        banner, facts, now_ms = self._plan.banner, self._facts, self._now_ms
        if banner is None:
            return
        rows = [
            await self._tx.war_get(LEYLINE, seen.zone_id, seen.leyline_id, lock=True)
            for seen in await self._tx.war_find(LEYLINE, ("zone_id", "=", facts.zone_id), order=("leyline_id",))
        ]
        current, attacker_owns_other = find_leyline_basis(rows, facts.leyline_id, facts.attacker.guild_id)
        if not banner.basis_holds(current, attacker_owns_other):
            raise WarSettleStaleError("the leyline was changed by another battle")
        row = replace(
            current,
            owner_guild_id=banner.owner_after,
            banner_hp=banner.hp_after,
            shield_until_ms=banner.shield_until_after,
            updated_ms=now_ms,
        )
        if banner.owner_before and banner.owner_after != banner.owner_before:
            # 易主之前先给旧主结清他守满的整小时，这些份数下一步记进他本周的分红池。
            _, self._former_owner_shares = accrue_dividend(current, self._rule, now_ms)
        if banner.captured_by_winner:
            # 新主从占下的这一刻重新计时。结算来得晚时，后面那几个小时可能已经算给旧主，时钟不往回拨。
            row = replace(row, captured_at_ms=now_ms, last_dividend_at_ms=max(current.last_dividend_at_ms, now_ms))
        await self._tx.war_update(LEYLINE, row)

    async def _add_weekly_progress(self) -> None:
        """两帮加本周战功，赢的一方记建帮首胜。没进账的一方也锁住本周行，下一步更新功臣榜要整行写回。"""
        now_ms, week = self._now_ms, self._plan.week
        for side in sorted((self._facts.attacker, self._facts.defender), key=lambda side: side.guild_id):
            if not side.guild_id:
                continue
            progress = await lock_weekly_progress(self._tx, side.guild_id, week)
            merit = self._guild_reward(side.guild_id).merit
            progress = replace(progress, guild_merit=progress.guild_merit + merit, updated_ms=now_ms)
            if self._former_owner_shares and side.guild_id == self._plan.banner.owner_before:
                progress = await add_dividend_shares(self._tx, self._rule, progress, self._former_owner_shares, now_ms)
            self._progress[side.guild_id] = progress
            if not side.won or not side.player_ids:  # 守旗快照守住了不算首胜
                continue
            history = await lock_weekly_progress(self._tx, side.guild_id, 0)
            if not history.first_win_at_ms:
                first, second = (sorted(side.player_ids) + [0])[:2]
                await self._tx.war_update(
                    WEEKLY_PROGRESS,
                    replace(
                        history,
                        first_win_player1_id=first,
                        first_win_player2_id=second,
                        first_win_at_ms=now_ms,
                        updated_ms=now_ms,
                    ),
                )

    async def _update_player_states(self) -> None:
        """战后保护、和平冷却、连胜、周战功和功臣榜。"""
        facts, plan, rule, now_ms = self._facts, self._plan, self._rule, self._now_ms
        hunted_down = self._resolution.after is not None and self._resolution.after.status == BOUNTY_STATUS_COMPLETED
        for credit in sorted(self._credits, key=lambda credit: credit.player_id):
            if self._removed(credit.player_id):
                continue
            before = await lock_player_state(self._tx, credit.player_id, facts.zone_id, plan.week)
            if before != plan.fighter_states[credit.player_id]:
                # 整行比：先打完的平局后到，连胜和保护期都不动，只看得出更新时刻变了。
                raise WarSettleStaleError(f"player {credit.player_id} was changed by another battle")
            state = replace(
                before,
                protect_until_ms=max(before.protect_until_ms, now_ms + rule.post_battle_protect_sec * 1000),
                peace_ready_at_ms=max(before.peace_ready_at_ms, now_ms + rule.peace_cooldown_sec * 1000),
                updated_ms=now_ms,
            )
            if facts.live_pvp and facts.outcome != BATTLE_OUTCOME_DRAW:
                state = with_streak_result(
                    state, won=credit.won, opponent_id=credit.opponent_id, repeat_opponent=plan.repeat_opponent
                )
            is_lead = credit.player_id in (facts.attacker.lead_id, facts.defender.lead_id)
            if is_lead and credit.won and state.streak_count > before.streak_count:
                self._new_winner_streak = state.streak_count
            if hunted_down and credit.player_id == self._bounty.target_player_id:
                state = replace(state, bounty_protect_until_ms=now_ms + rule.bounty_protect_sec * 1000)
            if state.weekly_week_key == plan.week:  # 跨周后才送到的旧对局，不能记进新一周
                state = replace(state, weekly_merit=state.weekly_merit + credit.reward.merit)
                if credit.guild_id and state.weekly_merit:
                    self._progress[credit.guild_id] = with_weekly_mvp(
                        self._progress[credit.guild_id], credit.player_id, state.weekly_merit
                    )
            await self._tx.war_update(PLAYER_STATE, state)
        for progress in self._progress.values():
            await self._tx.war_update(WEEKLY_PROGRESS, progress)

    async def _write_bounty(self) -> None:
        if self._resolution.after is None:
            return
        locked = await self._tx.war_get(BOUNTY, self._facts.bounty_id, lock=True)
        if self._resolve(locked) != self._resolution:
            raise WarSettleStaleError("the bounty was changed by another transaction")
        await self._tx.war_update(BOUNTY, self._resolution.after)

    async def _insert_battle(self) -> WarBattleRow:
        facts, plan, resolution = self._facts, self._plan, self._resolution
        attacker, defender, banner = facts.attacker, facts.defender, plan.banner or BannerDelta()
        summary = BattleSummary(
            # 名字查不到就存空串，客户端按帮会号、玩家号补本地化的占位。
            attacker_guild_name=plan.guild_names.get(attacker.guild_id, ""),
            defender_guild_name=plan.guild_names.get(defender.guild_id, ""),
            attacker_names=tuple(self._player_names.get(pid, "") for pid in attacker.player_ids),
            defender_names=tuple(self._player_names.get(pid, "") for pid in defender.player_ids),
            attacker_ids=attacker.player_ids,
            defender_ids=defender.player_ids,
            gold_leyline=facts.gold_leyline,
            rivalry_bonus=facts.rival,
            feud_bonus=plan.feud is not None,
            no_base_reward_ids=plan.no_base_reward_ids,
        )
        battle = WarBattleRow(
            battle_id=facts.battle_id,
            zone_id=facts.zone_id,
            war_battle_kind=facts.battle_kind,
            leyline_id=facts.leyline_id,
            bounty_id=facts.bounty_id,
            attacker_guild_id=attacker.guild_id,
            defender_guild_id=defender.guild_id,
            outcome=facts.outcome,
            total_rounds=facts.total_rounds,
            banner_hp_before=banner.hp_before,
            banner_hp_after=banner.hp_after,
            banner_shielded=int(self._now_ms < banner.shield_until_after and not banner.broke_banner),
            bounty_outcome_tag=resolution.outcome_tag or plan.outcome_tag,
            # 结算页给胜方首人看的额外奖励：终结连胜、破旗首功、追杀令三项合计。
            jackpot_contribution=plan.winner_bonus.contribution + resolution.bonus.contribution,
            jackpot_silver=plan.winner_bonus.silver + resolution.payout_silver,
            jackpot_merit=plan.winner_bonus.merit + resolution.bonus.merit,
            diminish_percent=plan.diminish_percent,
            attacker_contribution=plan.attacker_reward.contribution,
            attacker_silver=plan.attacker_reward.silver,
            attacker_funds=self._guild_reward(attacker.guild_id).funds,
            attacker_merit=plan.attacker_reward.merit,
            defender_contribution=plan.defender_reward.contribution,
            defender_silver=plan.defender_reward.silver,
            defender_funds=self._guild_reward(defender.guild_id).funds,
            defender_merit=plan.defender_reward.merit,
            summary_payload=summary.encode(),
            finished_at_ms=self._now_ms,
            work_shard=facts.battle_id % WORK_SHARDS,
        )
        if not await self._tx.war_insert(WAR_BATTLE, battle):
            raise _TxRollbackReturn(None)  # 同一条结果被两个副本同时消费，另一个先提交了
        return battle

    async def _record_rivalry_and_feud(self) -> None:
        attacker, defender, now_ms = self._facts.attacker, self._facts.defender, self._now_ms
        if defender.guild_id:
            await mark_rivalry(self._tx, attacker.guild_id, defender.guild_id, self._plan.week, now_ms, clashes=1)
        if self._plan.feud is None:
            return
        feud = await self._tx.war_get(FEUD, self._plan.feud.feud_id, lock=True)
        if feud is None or feud.status != FEUD_STATUS_ACTIVE or now_ms >= feud.ends_at_ms:
            raise WarSettleStaleError("the feud has just ended")
        await self._tx.war_update(
            FEUD,
            score_feud_battle(
                feud,
                attacker.guild_id,
                attacker_won=attacker.won,
                defender_won=defender.won,
                attacker_merit=self._guild_reward(attacker.guild_id).merit,
                defender_merit=self._guild_reward(defender.guild_id).merit,
                now_ms=now_ms,
            ),
        )
