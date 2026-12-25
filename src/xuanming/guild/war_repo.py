"""全天帮战的事务层：一个公开方法就是一笔事务。规则在 `war_rules`，结算在 `war_settlement`，RPC 编排在 `war`。

所有写事务按同一顺序加锁，彼此不会互相等死：
护栏副本（按玩家号）→ 帮会（按帮会号）→ 成员 → 资产序号与指令 → 每日计数 → 灵脉（按编号）→ 守旗阵 →
周进度（按帮会号）→ 个人帮战状态（按玩家号）→ 追杀令 → 对局 → 宿敌 → 恩怨墙 → 约战 → 恩怨墙闸门 → 待入账。
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Collection, Sequence
from dataclasses import dataclass, replace
from typing import TypeVar

from .errors import (
    ERR_GUILD_WAR_BOUNTY_ALREADY_ACTIVE,
    ERR_GUILD_WAR_BOUNTY_INVALID_TARGET,
    ERR_GUILD_WAR_BOUNTY_LIMIT,
    ERR_GUILD_WAR_DIVIDEND_EMPTY,
    ERR_GUILD_WAR_FEUD_ALREADY_ACTIVE,
    ERR_GUILD_WAR_FEUD_COOLDOWN,
    ERR_GUILD_WAR_FEUD_INVALID_TARGET,
    ERR_GUILD_WAR_FEUD_NOT_FOUND,
    ERR_GUILD_WAR_GARRISON_COOLDOWN,
    ERR_GUILD_WAR_GARRISON_FULL,
    ERR_GUILD_WAR_MILESTONE_CLAIMED,
    ERR_GUILD_WAR_MILESTONE_LOCKED,
    ERR_GUILD_WAR_PEACE_COOLDOWN,
    ERR_GUILD_WAR_TRACK_COOLDOWN,
    GuildAssetPendingError,
    GuildFundsInsufficientError,
    GuildNotFoundError,
    GuildNotInGuildError,
    GuildRankTooLowError,
    GuildWarRejectedError,
    GuildWriteConflictError,
)
from .model import (
    ASSET_STREAM_GUILD_DEBIT,
    AssetOpRow,
    BATTLE_OUTCOME_SIDE_A_WIN,
    BATTLE_OUTCOME_SIDE_B_WIN,
    COUNTER_KIND_WAR_BOUNTY_PAYOUT,
    COUNTER_KIND_WAR_PUBLIC_BOUNTY,
    CreditFenceVerdict,
    OP_KIND_BOUNTY_ESCROW,
    OP_KIND_BOUNTY_PAYOUT,
    OP_KIND_WAR_REWARD,
    OP_STATUS_PENDING,
    RANK_OFFICER,
    RoleOriginal,
    TX_GUILD_BOUNTY_ESCROW,
    TX_GUILD_BOUNTY_REFUND,
    TX_GUILD_WAR_REWARD,
    WarCreditOwed,
    day_key,
    role_rank,
    week_key,
)
from .store import GuildStoreCore, GuildTx, _new_lease_token, _TxCommitThen, _TxRollbackReturn
from .war_rows import (
    BOUNTY,
    FEUD,
    GARRISON,
    JIANGHU_APPLIED,
    JIANGHU_RECORD,
    JIANGHU_RIVAL,
    LEYLINE,
    PLAYER_STATE,
    RIVALRY,
    WAR_BATTLE,
    WEEKLY_PROGRESS,
    BountyRow,
    FeudRow,
    GarrisonRow,
    JianghuAppliedRow,
    JianghuRecordRow,
    JianghuRivalRow,
    LeylineRow,
    PlayerStateRow,
    RivalryRow,
    WarBattleRow,
    WeeklyProgressRow,
)
from .war_rules import (
    BOUNTY_STATUS_ACTIVE,
    BOUNTY_STATUS_EXPIRED,
    BOUNTY_TIER_GUILD_PUBLIC,
    DIVIDEND_CONTRIBUTION_PER_SHARE,
    DIVIDEND_FUNDS_PER_SHARE,
    FEUD_COOLDOWN_SEC,
    FEUD_DURATION_SEC,
    FEUD_STATUS_ACTIVE,
    FEUD_STATUS_DECLINED,
    FEUD_STATUS_EXPIRED,
    FEUD_STATUS_FINISHED,
    FEUD_STATUS_PENDING,
    GuildWarMilestoneConfig,
    GuildWarRuleConfig,
    LEYLINE_SCENE_CONFIG_IDS,
    MAX_GUILD_JIANGHU_WALL_RECORDS,
    OPEN_BOUNTY_STATUSES,
    OPEN_FEUD_STATUSES,
    RIVALRY_CLASH_THRESHOLD,
    SETTLED_ROW_RETENTION_MS,
    STREAK_MIN,
    STREAK_MIN_DISTINCT,
    TERMINAL_BOUNTY_STATUSES,
    WORK_SHARDS,
    accrue_dividend,
    bounty_expiry_refund,
    claimable_dividend_shares,
    close_feud,
    current_player_state,
    feud_is_due,
)

T = TypeVar("T")

WAR_COUNTER_REF_ID = 1  # 领赏次数、公费次数都只有一种，计数行的 ref_id 固定写 1

_OPEN_CHALLENGER_SCAN = 64  # 挂牌标记下线后还留着，多看一些，离线的才占不满名单
_STREAK_BOARD_LIMIT = 8
_BOUNTY_BOARD_LIMIT = 50
_RECENT_BATTLE_LIMIT = 30
_LOST_BATTLE_LIMIT = 200  # 攻方输、守方输各最多看这么多局


# -- 结算也要用的行操作 --------------------------------------------------------------------------------


async def lock_player_state(tx: GuildTx, player_id: int, zone_id: int, week: int) -> PlayerStateRow:
    """锁住个人帮战状态并换算到本周；还没有行就先插一行默认状态占位再锁（锁不住不存在的行）。"""
    row = await tx.war_get(PLAYER_STATE, player_id, lock=True)
    if row is None:
        await tx.war_insert(PLAYER_STATE, current_player_state(None, player_id, zone_id, week))
        row = await tx.war_get(PLAYER_STATE, player_id, lock=True)
    return current_player_state(row, player_id, zone_id, week)


async def lock_weekly_progress(tx: GuildTx, guild_id: int, week: int) -> WeeklyProgressRow:
    """锁住本帮这一周的进度行，没有就先建。往周的行没有读者，谁建了新一周的行谁顺手删掉它们。"""
    row = await tx.war_get(WEEKLY_PROGRESS, guild_id, week, lock=True)
    if row is None:
        created = await tx.war_insert(WEEKLY_PROGRESS, WeeklyProgressRow(guild_id=guild_id, week_key=week))
        if created and week > 0:  # week_key=0 是首胜史记，一直留着
            past = (("guild_id", "=", guild_id), ("week_key", ">", 0), ("week_key", "<", week))
            for old in await tx.war_find(WEEKLY_PROGRESS, *past):
                await tx.war_delete(WEEKLY_PROGRESS, guild_id, old.week_key)
        row = await tx.war_get(WEEKLY_PROGRESS, guild_id, week, lock=True)
    return row


async def add_dividend_shares(
    tx: GuildTx, rule: GuildWarRuleConfig, progress: WeeklyProgressRow, shares: int, now_ms: int
) -> WeeklyProgressRow:
    """新增分红份数进这个帮本周的分红池（封顶），每份另给帮会资金。调用前已锁住帮会行和周进度行。"""
    added = min(shares, rule.dividend_guild_weekly_cap - progress.dividend_pool_count)
    if added <= 0:
        return progress
    progress = replace(progress, dividend_pool_count=progress.dividend_pool_count + added, updated_ms=now_ms)
    await tx.war_update(WEEKLY_PROGRESS, progress)
    await tx.credit_guild_funds(progress.guild_id, added * DIVIDEND_FUNDS_PER_SHARE)
    return progress


async def mark_rivalry(
    tx: GuildTx, guild_a: int, guild_b: int, week: int, now_ms: int, *, clashes: int = 0, bounty: bool = False
) -> None:
    """给一对帮记交手次数，或记下互挂过追杀令。一对帮只留最近一周的一行，新的一周从头计。"""
    low, high = sorted((guild_a, guild_b))
    row = await tx.war_get(RIVALRY, low, high, lock=True)
    if row is None:
        await tx.war_insert(RIVALRY, RivalryRow(guild_id_low=low, guild_id_high=high, week_key=week))
        row = await tx.war_get(RIVALRY, low, high, lock=True)
    if row.week_key > week:
        return  # 跨周后才提交的旧对局，不能盖回新一周的计数
    if row.week_key < week:
        row = replace(row, week_key=week, clash_count=0, bounty_marked=0)
    await tx.war_update(
        RIVALRY,
        replace(
            row,
            clash_count=row.clash_count + clashes,
            bounty_marked=int(row.bounty_marked or bounty),
            updated_ms=now_ms,
        ),
    )


async def open_feud_between(tx: GuildTx, guild_a: int, guild_b: int, now_ms: int) -> FeudRow | None:
    """两帮之间此刻正在进行、还没到点的约战；不加锁。"""
    for issuer, target in ((guild_a, guild_b), (guild_b, guild_a)):
        for feud in await tx.war_find(
            FEUD, ("issuer_guild_id", "=", issuer), ("target_guild_id", "=", target), ("status", "=", FEUD_STATUS_ACTIVE)
        ):
            if now_ms < feud.ends_at_ms:
                return feud
    return None


async def _feuds_of(tx: GuildTx, guild_id: int, *where, order: Sequence[str], limit: int) -> list[FeudRow]:
    """本帮发出和收到的战书。两列各查一次再合并：写成一条 OR，两条索引都用不上。"""
    rows: list[FeudRow] = []
    for column in ("issuer_guild_id", "target_guild_id"):
        rows += await tx.war_find(FEUD, (column, "=", guild_id), *where, order=order, limit=limit)
    return rows


async def _open_feud_of(tx: GuildTx, guild_id: int) -> FeudRow | None:
    rows = await _feuds_of(tx, guild_id, ("status", "in", OPEN_FEUD_STATUSES), order=("-created_at_ms",), limit=1)
    return max(rows, key=lambda feud: (feud.created_at_ms, feud.feud_id), default=None)


async def _feud_cooldown_ends_at(tx: GuildTx, issuer_guild_id: int, now_ms: int) -> int:
    """这个帮下次可以发战书的时刻；不在冷却返回 0。被拒绝或过期的战书不计冷却。"""
    cooldown_ms = FEUD_COOLDOWN_SEC * 1000
    rows = await tx.war_find(
        FEUD,
        ("issuer_guild_id", "=", issuer_guild_id),
        ("status", "in", (*OPEN_FEUD_STATUSES, FEUD_STATUS_FINISHED)),
        ("created_at_ms", ">", now_ms - cooldown_ms),
        order=("-created_at_ms",),
        limit=1,
    )
    return rows[0].created_at_ms + cooldown_ms if rows else 0


async def _garrison_slots(tx: GuildTx, guild_id: int) -> list[GarrisonRow]:
    """守旗阵的展示列，按槽号升序。战斗快照一份有几十 KiB，只在开战时才取。"""
    return await tx.war_find(
        GARRISON, ("guild_id", "=", guild_id), order=("slot_index",), omit=("snapshot_payload",)
    )


# -- 读写结果 ------------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class WarOverviewRows:
    """帮战总览要用到的行，一次读齐。"""

    state: PlayerStateRow
    week: WeeklyProgressRow
    first_win: WeeklyProgressRow
    garrison: list[GarrisonRow]
    garrison_counts: dict[int, int]  # 占着灵脉的帮 -> 守旗人数
    challengers: list[PlayerStateRow]
    streak_leaders: list[PlayerStateRow]
    bounties: list[BountyRow]
    rival_guild_ids: list[int]
    battles: list[WarBattleRow]
    contribution_balance: int
    bounty_payouts_today: int
    public_bounties_today: int


@dataclass(frozen=True, slots=True)
class DividendClaim:
    """一次领分红的结果。"""

    shares: int
    state: PlayerStateRow
    pool_count: int
    op: AssetOpRow


@dataclass(frozen=True, slots=True)
class BountyExpiry:
    """一张到期追杀令的收尾结果；托管银两收不了时是待入账行，发单人已删角或发单帮已解散时钱作废。"""

    refund_op: AssetOpRow | None = None
    refund_owed: WarCreditOwed | None = None
    refunded_funds: int = 0
    abandoned: bool = False


class GuildWarRepo:
    def __init__(self, store: GuildStoreCore, rule: GuildWarRuleConfig) -> None:
        self.store = store
        self.rule = rule

    async def _read(self, fn: Callable[[GuildTx], Awaitable[T]]) -> T:
        return await self.store._run_tx(fn, read_only=True)

    def same_zones(self, zone_id: int) -> tuple[int, ...]:
        """合服后和这个区算同一个区的全部区号。行上的区号写下就不改，按区查都要把并进来的区一起查。"""
        return self.store.merged_zones.zone_members(zone_id)

    # -- 总览与个人状态 --------------------------------------------------------------------------------

    async def zone_leylines(self, zone_id: int, now_ms: int) -> list[LeylineRow]:
        """本区全部灵脉，按编号升序；这个区第一次用到时先建行。"""

        async def _load(tx: GuildTx) -> list[LeylineRow]:
            return await tx.war_find(LEYLINE, ("zone_id", "=", zone_id), order=("leyline_id",))

        rows = await self._read(_load)
        if len(rows) == len(LEYLINE_SCENE_CONFIG_IDS):
            return rows

        async def _create(tx: GuildTx) -> list[LeylineRow]:
            for leyline_id in LEYLINE_SCENE_CONFIG_IDS:
                await tx.war_insert(
                    LEYLINE,
                    LeylineRow(
                        zone_id=zone_id,
                        leyline_id=leyline_id,
                        banner_hp=self.rule.leyline_capture_init_hp,
                        last_dividend_at_ms=now_ms,
                        updated_ms=now_ms,
                    ),
                )
            return await _load(tx)

        return await self.store._run_tx(_create)

    async def player_states(
        self, player_ids: Collection[int], zone_id: int, now_ms: int
    ) -> dict[int, PlayerStateRow]:
        """一批玩家此刻的个人帮战状态；没有行的人给默认状态。"""
        rows = await self._read(lambda tx: tx.war_find(PLAYER_STATE, ("player_id", "in", tuple(player_ids))))
        found = {row.player_id: row for row in rows}
        week = week_key(now_ms)
        return {pid: current_player_state(found.get(pid), pid, zone_id, week) for pid in player_ids}

    async def overview(
        self, guild_id: int, player_id: int, zone_id: int, leylines: Sequence[LeylineRow], now_ms: int
    ) -> WarOverviewRows:
        week, day, zones = week_key(now_ms), day_key(now_ms), self.same_zones(zone_id)

        async def _op(tx: GuildTx) -> WarOverviewRows:
            state = await tx.war_get(PLAYER_STATE, player_id)
            week_row = await tx.war_get(WEEKLY_PROGRESS, guild_id, week)
            first_win = await tx.war_get(WEEKLY_PROGRESS, guild_id, 0)
            garrison_counts = {
                owner: len(await _garrison_slots(tx, owner))
                for owner in {row.owner_guild_id for row in leylines if row.owner_guild_id}
            }
            contribution = await tx.get_member_contribution(guild_id, player_id)
            payouts = await tx.get_counter_usage(player_id, COUNTER_KIND_WAR_BOUNTY_PAYOUT, (day,))
            # 公费次数按帮计，计数行的 player_id 列放的是帮会号。
            public_bounties = await tx.get_counter_usage(guild_id, COUNTER_KIND_WAR_PUBLIC_BOUNTY, (day,))
            return WarOverviewRows(
                state=current_player_state(state, player_id, zone_id, week),
                week=week_row or WeeklyProgressRow(guild_id=guild_id, week_key=week),
                first_win=first_win or WeeklyProgressRow(guild_id=guild_id),
                garrison=await _garrison_slots(tx, guild_id),
                garrison_counts=garrison_counts,
                challengers=await self._open_challengers(tx, zones),
                streak_leaders=await tx.war_find(
                    PLAYER_STATE,
                    ("zone_id", "in", zones),
                    ("streak_count", ">=", STREAK_MIN),
                    ("streak_distinct_count", ">=", STREAK_MIN_DISTINCT),
                    order=("-streak_count", "-updated_ms"),
                    limit=_STREAK_BOARD_LIMIT,
                ),
                bounties=await self._bounty_board(tx, zones, guild_id, now_ms),
                rival_guild_ids=await self._rivals(tx, guild_id, week),
                battles=await self._recent_battles(tx, guild_id),
                contribution_balance=contribution[1] if contribution else 0,
                bounty_payouts_today=payouts.get((WAR_COUNTER_REF_ID, day), 0),
                public_bounties_today=public_bounties.get((WAR_COUNTER_REF_ID, day), 0),
            )

        return await self._read(_op)

    @staticmethod
    async def _open_challengers(tx: GuildTx, zones: Collection[int]) -> list[PlayerStateRow]:
        return await tx.war_find(
            PLAYER_STATE,
            ("zone_id", "in", zones),
            ("open_challenge", "=", 1),
            ("peace_mode", "=", 0),
            order=("-updated_ms",),
            limit=_OPEN_CHALLENGER_SCAN,
        )

    async def open_challengers(self, zone_id: int) -> list[PlayerStateRow]:
        """本区挂牌迎战的人，最近动过的在前。"""
        return await self._read(lambda tx: self._open_challengers(tx, self.same_zones(zone_id)))

    async def set_stance(
        self,
        actor: RoleOriginal,
        zone_id: int,
        *,
        peace_mode: bool | None,
        open_challenge: bool | None,
        in_safe_zone: bool,
        in_battle: bool,
        now_ms: int,
    ) -> PlayerStateRow:
        """改和平免战与挂牌迎战；传 None 的那一项不动。和平时不能挂牌。

        切回和平要脱战满冷却，人在主城立刻生效。冷却由结算写下，正在打的这一局还没写，所以另看 `in_battle`：
        不看它，打到一半切成和平，一出战斗就没人能还手。
        """

        async def _op(tx: GuildTx) -> PlayerStateRow:
            state = await lock_player_state(tx, actor.player_id, zone_id, week_key(now_ms))
            peace = bool(state.peace_mode) if peace_mode is None else peace_mode
            challenge = bool(state.open_challenge) if open_challenge is None else open_challenge
            if (
                peace
                and not state.peace_mode
                and not in_safe_zone
                and (in_battle or now_ms < state.peace_ready_at_ms)
            ):
                raise GuildWarRejectedError(ERR_GUILD_WAR_PEACE_COOLDOWN)
            ready_at_ms = state.peace_ready_at_ms
            if state.peace_mode and not peace:
                # 一开战意就进冷却，免得打完立刻切回和平躲反击。
                ready_at_ms = now_ms + self.rule.peace_cooldown_sec * 1000
            state = replace(
                state,
                zone_id=zone_id,
                peace_mode=int(peace),
                peace_ready_at_ms=ready_at_ms,
                open_challenge=int(challenge and not peace),
                updated_ms=now_ms,
            )
            await tx.war_update(PLAYER_STATE, state)
            return state

        return await self.store._run_write_tx(_op, actor=actor)

    # -- 守旗阵 ----------------------------------------------------------------------------------------

    async def garrison_snapshots(self, guild_id: int) -> list[GarrisonRow]:
        """守旗阵的完整行（带战斗快照），给攻旗开局挑守方用。"""
        return await self._read(
            lambda tx: tx.war_find(GARRISON, ("guild_id", "=", guild_id), order=("slot_index",))
        )

    async def register_garrison(
        self, actor: RoleOriginal, zone_id: int, entry: GarrisonRow, now_ms: int
    ) -> tuple[list[GarrisonRow], int]:
        """登记或刷新本人的守旗阵；`entry` 的槽号由这里定。返回本帮槽位和下次可刷新的时刻。

        守旗阵的写者都先锁本帮行，锁住之后读到的槽位就是全部，选空槽不会和别人撞上。
        """
        guild_id, player_id = entry.guild_id, actor.player_id
        cooldown_ms = self.rule.garrison_refresh_cooldown_sec * 1000

        async def _op(tx: GuildTx) -> tuple[list[GarrisonRow], int]:
            await self._lock_garrison(tx, guild_id, player_id, player_id)
            slots = await _garrison_slots(tx, guild_id)
            mine = next((slot.slot_index for slot in slots if slot.player_id == player_id), 0)
            if mine:
                await tx.war_update(GARRISON, replace(entry, slot_index=mine, updated_ms=now_ms))
            else:
                taken = {slot.slot_index for slot in slots}
                free = next((i for i in range(1, self.rule.garrison_max_slots + 1) if i not in taken), 0)
                if not free:
                    raise GuildWarRejectedError(ERR_GUILD_WAR_GARRISON_FULL)
                if not await tx.war_insert(GARRISON, replace(entry, slot_index=free, updated_ms=now_ms)):
                    raise GuildWriteConflictError(f"player {player_id} still holds a garrison slot in another guild")
            # 冷却看本人上次登记的时刻，和此刻有没有槽位无关，先下阵再登记绕不过去。
            state = await lock_player_state(tx, player_id, zone_id, week_key(now_ms))
            if state.last_garrison_refresh_ms and now_ms < state.last_garrison_refresh_ms + cooldown_ms:
                raise GuildWarRejectedError(ERR_GUILD_WAR_GARRISON_COOLDOWN)
            await tx.war_update(PLAYER_STATE, replace(state, last_garrison_refresh_ms=now_ms, updated_ms=now_ms))
            return await _garrison_slots(tx, guild_id), now_ms + cooldown_ms

        return await self.store._run_write_tx(_op, actor=actor)

    async def withdraw_garrison(self, actor: RoleOriginal, guild_id: int, target_id: int) -> list[GarrisonRow]:
        """撤下一名守旗弟子：撤自己不限职位，撤别人要长老以上。没有槽位也算成功。"""

        async def _op(tx: GuildTx) -> list[GarrisonRow]:
            await self._lock_garrison(tx, guild_id, actor.player_id, target_id, officer=actor.player_id != target_id)
            await self.store.delete_garrison_of_member(tx, guild_id, target_id)
            return await _garrison_slots(tx, guild_id)

        return await self.store._run_write_tx(_op, actor=actor)

    async def promote_garrison(self, actor: RoleOriginal, guild_id: int, target_id: int) -> list[GarrisonRow]:
        """把一名守旗弟子置顶：攻旗开局按槽号取前三名，置顶就是让他一定上场。

        只在已占用的槽号之间轮换，空槽留在原处；没有槽位或已经在最前也算成功。
        """

        async def _op(tx: GuildTx) -> list[GarrisonRow]:
            await self._lock_garrison(tx, guild_id, actor.player_id, target_id, officer=True)
            slots = await tx.war_find(GARRISON, ("guild_id", "=", guild_id), order=("slot_index",))
            at = next((i for i, slot in enumerate(slots) if slot.player_id == target_id), 0)
            if at > 0:
                reordered = [slots[at], *slots[:at]]
                for slot in slots[: at + 1]:  # 先全部腾空再放回，免得撞主键
                    await tx.war_delete(GARRISON, guild_id, slot.slot_index)
                for slot, place in zip(reordered, slots):
                    await tx.war_insert(GARRISON, replace(slot, slot_index=place.slot_index))
            return await _garrison_slots(tx, guild_id)

        return await self.store._run_write_tx(_op, actor=actor)

    async def _lock_garrison(
        self, tx: GuildTx, guild_id: int, actor_id: int, target_id: int, *, officer: bool = False
    ) -> None:
        if await tx.lock_guild(guild_id) is None:
            raise GuildNotFoundError("guild not found")
        if actor_id == target_id:
            member = await tx.lock_member(guild_id, actor_id)
            if member is None:
                raise GuildNotInGuildError("not a member of the guild")
        else:
            member, _ = await self.store._lock_member_pair(tx, guild_id, actor_id, target_id)
        if officer and role_rank(member.role) < RANK_OFFICER:
            raise GuildRankTooLowError("officer or leader required")

    # -- 里程碑与分红 ----------------------------------------------------------------------------------

    async def _insert_claim_op(
        self,
        tx: GuildTx,
        *,
        op_id: int,
        player_id: int,
        guild_id: int,
        ref_id: int,
        ref_count: int,
        week: int,
        payload: bytes,
        lease_until_ms: int,
        now_ms: int,
    ) -> AssetOpRow:
        """插一条领奖指令，带租约由本次请求当场投递；本人未决指令已满就整笔失败，让他稍后再领。"""
        credit = WarCreditOwed(
            player_id=player_id,
            op_id=op_id,
            guild_id=guild_id,
            kind=OP_KIND_WAR_REWARD,
            tx_type=TX_GUILD_WAR_REWARD,
            ref_id=ref_id,
            period_key=week,
            payload=payload,
            source_id=0,
            created_ms=now_ms,
        )
        op, owed = await self.store.insert_war_credit(
            tx,
            credit,
            CreditFenceVerdict.OPEN,
            now_ms,
            ref_count=ref_count,
            lease_until_ms=lease_until_ms,
            lease_token=_new_lease_token(),
        )
        if owed is not None:
            raise GuildAssetPendingError("too many pending asset ops")
        return op

    async def claim_milestone(
        self,
        actor: RoleOriginal,
        guild_id: int,
        zone_id: int,
        milestone: GuildWarMilestoneConfig,
        *,
        op_id: int,
        payload: bytes,
        lease_until_ms: int,
        now_ms: int,
    ) -> AssetOpRow | None:
        """领一档里程碑：置已领位、加帮贡、插物品与银两指令。没有物品和银两的档位不插指令。"""
        week, bit = week_key(now_ms), 1 << (milestone.milestone_id - 1)

        async def _op(tx: GuildTx) -> AssetOpRow | None:
            if await tx.lock_member(guild_id, actor.player_id) is None:
                raise GuildNotInGuildError("not a member of the guild")
            progress = await tx.war_get(WEEKLY_PROGRESS, guild_id, week)
            if progress is None or progress.guild_merit < milestone.required_guild_merit:
                raise GuildWarRejectedError(ERR_GUILD_WAR_MILESTONE_LOCKED)
            op = None
            if payload:
                op = await self._insert_claim_op(
                    tx,
                    op_id=op_id,
                    player_id=actor.player_id,
                    guild_id=guild_id,
                    ref_id=milestone.milestone_id,
                    ref_count=1,
                    week=week,
                    payload=payload,
                    lease_until_ms=lease_until_ms,
                    now_ms=now_ms,
                )
            state = await lock_player_state(tx, actor.player_id, zone_id, week)
            if state.weekly_week_key != week:  # 请求跨过了换周，这一行已经是新一周的
                raise GuildWriteConflictError("the week rolled over while claiming")
            if state.weekly_merit < self.rule.dividend_min_personal_merit:
                raise GuildWarRejectedError(ERR_GUILD_WAR_MILESTONE_LOCKED)
            if state.milestone_claimed_mask & bit:
                raise GuildWarRejectedError(ERR_GUILD_WAR_MILESTONE_CLAIMED)
            await tx.war_update(
                PLAYER_STATE,
                replace(state, milestone_claimed_mask=state.milestone_claimed_mask | bit, updated_ms=now_ms),
            )
            if milestone.reward_contribution:
                await tx.credit_member_contribution(guild_id, actor.player_id, milestone.reward_contribution)
            return op

        return await self.store._run_write_tx(_op, actor=actor)

    async def due_dividend_leylines(self, now_ms: int, limit: int) -> list[LeylineRow]:
        """守满了一份分红、还没入账的灵脉，最久没结的在前。"""
        due_ms = now_ms - self.rule.dividend_interval_sec * 1000
        return await self._read(
            lambda tx: tx.war_find(
                LEYLINE,
                ("owner_guild_id", ">", 0),
                ("last_dividend_at_ms", "<=", due_ms),
                order=("last_dividend_at_ms",),
                limit=limit,
            )
        )

    async def settle_dividend(self, leyline: LeylineRow, now_ms: int) -> None:
        """给占领帮结一座灵脉守满的整小时：份数进本帮本周的分红池，每份另给帮会资金。

        时钟就在灵脉行上，锁住之后现算：几个副本撞在一起，或者撞上易主结算，同一段时间也只算一次。
        """
        owner_id = leyline.owner_guild_id

        async def _op(tx: GuildTx) -> None:
            if await tx.lock_guild(owner_id) is None:
                return  # 刚解散，解散的事务已经放掉这座灵脉
            current = await tx.war_get(LEYLINE, leyline.zone_id, leyline.leyline_id, lock=True)
            if current is None or current.owner_guild_id != owner_id:
                return
            accrued, shares = accrue_dividend(current, self.rule, now_ms)
            if self.store.merged_zones.final_zone(current.zone_id) != current.zone_id:
                # 合服之后旧区的灵脉没人看得见、打得到：守满的结清就收回，不然占着的帮一直白拿分红。
                accrued = replace(accrued, owner_guild_id=0, shield_until_ms=0, updated_ms=now_ms)
            if accrued != current:
                await tx.war_update(LEYLINE, accrued)
            if shares:
                progress = await lock_weekly_progress(tx, owner_id, week_key(now_ms))
                await add_dividend_shares(tx, self.rule, progress, shares, now_ms)

        await self.store._run_tx(_op)

    async def claim_dividend(
        self,
        actor: RoleOriginal,
        guild_id: int,
        zone_id: int,
        *,
        op_id: int,
        encode_shares: Callable[[int], bytes],
        lease_until_ms: int,
        now_ms: int,
    ) -> DividendClaim:
        """把本人此刻能领的分红一次领完。

        指令里要写份数，而它排在个人状态前面加锁，所以先按普通读定下份数，锁住个人状态之后再核一遍。
        """
        week, player_id = week_key(now_ms), actor.player_id

        async def _op(tx: GuildTx) -> DividendClaim:
            if await tx.lock_member(guild_id, player_id) is None:
                raise GuildNotInGuildError("not a member of the guild")
            # 分红池一周之内只增不减，读到的份数一定还在，不用锁全帮共用的这一行。
            progress = await tx.war_get(WEEKLY_PROGRESS, guild_id, week)
            produced = progress.dividend_pool_count if progress else 0
            seen = current_player_state(await tx.war_get(PLAYER_STATE, player_id), player_id, zone_id, week)
            if seen.weekly_merit < self.rule.dividend_min_personal_merit:
                raise GuildWarRejectedError(ERR_GUILD_WAR_MILESTONE_LOCKED)
            shares = claimable_dividend_shares(self.rule, produced, seen)
            if not shares:
                raise GuildWarRejectedError(ERR_GUILD_WAR_DIVIDEND_EMPTY)
            op = await self._insert_claim_op(
                tx,
                op_id=op_id,
                player_id=player_id,
                guild_id=guild_id,
                ref_id=week,
                ref_count=shares,
                week=week,
                payload=encode_shares(shares),
                lease_until_ms=lease_until_ms,
                now_ms=now_ms,
            )
            state = await lock_player_state(tx, player_id, zone_id, week)
            if (state.weekly_week_key, state.dividend_claimed_count) != (week, seen.dividend_claimed_count):
                raise GuildWriteConflictError("dividend shares changed while claiming")
            state = replace(state, dividend_claimed_count=state.dividend_claimed_count + shares, updated_ms=now_ms)
            await tx.war_update(PLAYER_STATE, state)
            await tx.credit_member_contribution(guild_id, player_id, shares * DIVIDEND_CONTRIBUTION_PER_SHARE)
            return DividendClaim(shares=shares, state=state, pool_count=produced, op=op)

        return await self.store._run_write_tx(_op, actor=actor)

    # -- 追杀令 ----------------------------------------------------------------------------------------

    @staticmethod
    async def _bounty_board(tx: GuildTx, zones: Collection[int], guild_id: int, now_ms: int) -> list[BountyRow]:
        """本区江湖榜上的单，加上本帮自己发的；最近发的在前。"""
        live = (("zone_id", "in", zones), ("status", "in", OPEN_BOUNTY_STATUSES), ("expires_at_ms", ">", now_ms))
        found = {}
        for scope in (("public_board", "=", 1), ("issuer_guild_id", "=", guild_id)):
            for row in await tx.war_find(
                BOUNTY, *live, scope, order=("-created_at_ms",), limit=_BOUNTY_BOARD_LIMIT
            ):
                found[row.bounty_id] = row
        newest = sorted(found.values(), key=lambda b: (b.created_at_ms, b.bounty_id), reverse=True)
        return newest[:_BOUNTY_BOARD_LIMIT]

    async def bounty(self, bounty_id: int) -> BountyRow | None:
        return await self._read(lambda tx: tx.war_get(BOUNTY, bounty_id))

    async def active_bounties_on(self, player_ids: Collection[int], now_ms: int) -> dict[int, BountyRow]:
        """这些人身上生效中的追杀令；一个人同时最多一张。"""
        rows = await self._read(
            lambda tx: tx.war_find(
                BOUNTY,
                ("target_player_id", "in", tuple(player_ids)),
                ("status", "=", BOUNTY_STATUS_ACTIVE),
                ("expires_at_ms", ">", now_ms),
            )
        )
        return {row.target_player_id: row for row in rows}

    async def post_bounty(
        self,
        actor: RoleOriginal,
        bounty: BountyRow,
        *,
        need_officer: bool,
        escrow_payload: bytes,
        escrow_deadline_ms: int,
        lease_until_ms: int,
        now_ms: int,
    ) -> AssetOpRow | None:
        """发一张追杀令。公费档当场扣帮会资金并生效；银两档插扣款指令，扣到了才生效。

        `need_officer` 表示发布人自己没输给过目标，只有长老以上能代帮里发。公费档一律要长老以上。
        """
        rule, day = self.rule, day_key(now_ms)
        guild_id, player_id = bounty.issuer_guild_id, actor.player_id
        public = bounty.tier == BOUNTY_TIER_GUILD_PUBLIC

        async def _op(tx: GuildTx) -> AssetOpRow | None:
            # 没有护栏副本就无从比对，算不是同一个账号。
            fence = await tx.lock_role_fence(bounty.target_player_id)
            if fence is not None and fence.account == actor.account:
                raise GuildWarRejectedError(ERR_GUILD_WAR_BOUNTY_INVALID_TARGET)
            if public:
                guild = await tx.lock_guild(guild_id)
                if guild is None:
                    raise GuildNotFoundError("guild not found")
                if guild.funds < bounty.escrow_guild_funds:
                    raise GuildFundsInsufficientError("guild funds insufficient")
                await tx.set_guild_funds(guild_id, guild.funds - bounty.escrow_guild_funds)
            member = await tx.lock_member(guild_id, player_id)
            if member is None:
                raise GuildNotInGuildError("not a member of the guild")
            if (need_officer or public) and role_rank(member.role) < RANK_OFFICER:
                raise GuildRankTooLowError("officer or leader required")
            op = None
            if public:
                if not await tx.upsert_counter_with_limit(
                    guild_id, COUNTER_KIND_WAR_PUBLIC_BOUNTY, WAR_COUNTER_REF_ID, day, 1,
                    rule.bounty_public_daily_limit, now_ms,
                ):
                    raise GuildWarRejectedError(ERR_GUILD_WAR_BOUNTY_LIMIT)
            else:
                op = await self._insert_escrow_op(
                    tx, bounty, escrow_payload, escrow_deadline_ms, lease_until_ms, now_ms
                )
            target = await lock_player_state(tx, bounty.target_player_id, bounty.zone_id, week_key(now_ms))
            if now_ms < target.bounty_protect_until_ms:
                raise GuildWarRejectedError(ERR_GUILD_WAR_BOUNTY_ALREADY_ACTIVE)
            if await tx.war_find(
                BOUNTY,
                ("target_player_id", "=", bounty.target_player_id),
                ("status", "in", OPEN_BOUNTY_STATUSES),
                ("expires_at_ms", ">", now_ms),
                limit=1,
            ):
                raise GuildWarRejectedError(ERR_GUILD_WAR_BOUNTY_ALREADY_ACTIVE)
            if not await tx.war_insert(BOUNTY, bounty):
                raise GuildWriteConflictError(f"bounty id {bounty.bounty_id} already exists")
            await mark_rivalry(tx, guild_id, bounty.target_guild_id, week_key(now_ms), now_ms, bounty=True)
            return op

        return await self.store._run_write_tx(_op, actor=actor, extra_targets=(bounty.target_player_id,))

    @staticmethod
    async def _insert_escrow_op(
        tx: GuildTx, bounty: BountyRow, payload: bytes, deadline_ms: int, lease_until_ms: int, now_ms: int
    ) -> AssetOpRow:
        player_id = bounty.issuer_player_id
        seq, epoch = await tx.allocate_seq(player_id, ASSET_STREAM_GUILD_DEBIT, now_ms)
        op = AssetOpRow(
            op_id=bounty.escrow_op_id,
            player_id=player_id,
            stream=ASSET_STREAM_GUILD_DEBIT,
            seq=seq,
            guild_id=bounty.issuer_guild_id,
            kind=OP_KIND_BOUNTY_ESCROW,
            status=OP_STATUS_PENDING,
            durable=0,
            attempts=0,
            next_attempt_ms=lease_until_ms,
            deadline_ms=deadline_ms,
            payload=payload,
            ref_id=bounty.tier,
            ref_count=1,
            period_key=day_key(now_ms),
            contribution_delta=0,
            funds_delta=0,
            reason_tip_id=0,
            created_ms=now_ms,
            updated_ms=now_ms,
            lease_until_ms=lease_until_ms,
            lease_token=_new_lease_token(),
            tx_type=TX_GUILD_BOUNTY_ESCROW,
            last_outcome=0,
            last_reason=0,
            stream_epoch=epoch,
            last_send_ms=0,
        )
        await tx.insert_asset_op(op)
        return op

    async def mark_tracked(self, actor: RoleOriginal, zone_id: int, now_ms: int) -> int:
        """记一次追踪并返回下次可追踪的时刻；还在冷却就拒绝。"""
        cooldown_ms = self.rule.track_cooldown_sec * 1000

        async def _op(tx: GuildTx) -> int:
            state = await lock_player_state(tx, actor.player_id, zone_id, week_key(now_ms))
            if state.last_track_ms and now_ms < state.last_track_ms + cooldown_ms:
                raise GuildWarRejectedError(ERR_GUILD_WAR_TRACK_COOLDOWN)
            await tx.war_update(PLAYER_STATE, replace(state, last_track_ms=now_ms, updated_ms=now_ms))
            return now_ms + cooldown_ms

        return await self.store._run_write_tx(_op, actor=actor)

    async def due_bounties(self, now_ms: int, after: tuple[int, int], limit: int) -> list[BountyRow]:
        """到期还没收口的追杀令，按 (到期时刻, 编号) 翻页；`after` 是上一页最后一张。"""
        after_ms, after_id = after

        async def _op(tx: GuildTx) -> list[BountyRow]:
            shards = ("work_shard", "in", tuple(range(WORK_SHARDS)))
            active = ("status", "=", BOUNTY_STATUS_ACTIVE)
            order = ("expires_at_ms", "bounty_id")
            same_moment = await tx.war_find(
                BOUNTY, shards, active, ("expires_at_ms", "=", after_ms), ("bounty_id", ">", after_id),
                order=order, limit=limit,
            )
            later = await tx.war_find(
                BOUNTY, shards, active, ("expires_at_ms", ">", after_ms), ("expires_at_ms", "<=", now_ms),
                order=order, limit=limit,
            )
            return (same_moment + later)[:limit]

        return await self._read(_op)

    async def expire_bounty(self, seen: BountyRow, refund_op_id: int, refund_payload: bytes, now_ms: int) -> BountyExpiry | None:
        """给一张到期的追杀令收口：公费档退帮会资金，银两档把托管退给发单人。已经被别人收口就返回 None。"""
        silver, funds = bounty_expiry_refund(seen)
        issuer_id, guild_id = seen.issuer_player_id, seen.issuer_guild_id

        async def _op(tx: GuildTx, lock_fences) -> BountyExpiry:
            refund = BountyExpiry()
            owed = None
            if silver:
                verdict = (await lock_fences((issuer_id,)))[issuer_id]
                if verdict == CreditFenceVerdict.REMOVED:
                    refund = BountyExpiry(abandoned=True)
                else:
                    credit = WarCreditOwed(
                        player_id=issuer_id,
                        op_id=refund_op_id,
                        guild_id=guild_id,
                        kind=OP_KIND_BOUNTY_PAYOUT,
                        tx_type=TX_GUILD_BOUNTY_REFUND,
                        ref_id=seen.tier,
                        period_key=0,
                        payload=refund_payload,
                        source_id=seen.bounty_id,
                        created_ms=now_ms,
                    )
                    op, owed = await self.store.insert_war_credit(tx, credit, verdict, now_ms)
                    refund = BountyExpiry(refund_op=op, refund_owed=owed)
            elif funds:
                if await tx.lock_guild(guild_id) is None:
                    refund = BountyExpiry(abandoned=True)
                else:
                    await tx.credit_guild_funds(guild_id, funds)
                    refund = BountyExpiry(refunded_funds=funds)
            bounty = await tx.war_get(BOUNTY, seen.bounty_id, lock=True)
            if bounty is None or bounty.status != BOUNTY_STATUS_ACTIVE:
                raise _TxRollbackReturn(None)
            await tx.war_update(BOUNTY, replace(bounty, status=BOUNTY_STATUS_EXPIRED, resolved_at_ms=now_ms))
            if owed is not None:
                await tx.insert_war_credit_owed(owed)
            return refund

        return await self.store.run_credit_tx(_op)

    async def purge_terminal_bounties(self, expired_before_ms: int, limit: int) -> int:
        """删到期很久、早已有结果的追杀令。"""

        async def _op(tx: GuildTx) -> int:
            rows = await tx.war_find(
                BOUNTY,
                ("work_shard", "in", tuple(range(WORK_SHARDS))),
                ("status", "in", TERMINAL_BOUNTY_STATUSES),
                ("expires_at_ms", "<", expired_before_ms),
                limit=limit,
            )
            for row in rows:  # 终态不会再变，读到的就能删
                await tx.war_delete(BOUNTY, row.bounty_id)
            return len(rows)

        return await self.store._run_tx(_op)

    # -- 宿敌与战报 ------------------------------------------------------------------------------------

    @staticmethod
    async def _rivals(tx: GuildTx, guild_id: int, week: int) -> list[int]:
        rivals = set()
        for mine, other in (("guild_id_low", "guild_id_high"), ("guild_id_high", "guild_id_low")):
            for row in await tx.war_find(RIVALRY, (mine, "=", guild_id), ("week_key", "=", week)):
                if row.bounty_marked or row.clash_count >= RIVALRY_CLASH_THRESHOLD:
                    rivals.add(getattr(row, other))
        return sorted(rivals)

    async def rivals(self, guild_id: int, now_ms: int) -> list[int]:
        """本周的宿敌帮会：交手够次数，或者互挂过追杀令。"""
        return await self._read(lambda tx: self._rivals(tx, guild_id, week_key(now_ms)))

    @staticmethod
    async def _recent_battles(tx: GuildTx, guild_id: int) -> list[WarBattleRow]:
        found = {}
        for column in ("attacker_guild_id", "defender_guild_id"):
            for row in await tx.war_find(
                WAR_BATTLE, (column, "=", guild_id), order=("-finished_at_ms",), limit=_RECENT_BATTLE_LIMIT
            ):
                found[row.battle_id] = row
        newest = sorted(found.values(), key=lambda row: (row.finished_at_ms, row.battle_id), reverse=True)
        return newest[:_RECENT_BATTLE_LIMIT]

    async def lost_battles(self, guild_id: int, since_ms: int) -> list[WarBattleRow]:
        """这个帮从 `since_ms` 起输掉的对局，新的在前。"""

        async def _op(tx: GuildTx) -> list[WarBattleRow]:
            found: list[WarBattleRow] = []
            for column, lost in (
                ("attacker_guild_id", BATTLE_OUTCOME_SIDE_B_WIN),
                ("defender_guild_id", BATTLE_OUTCOME_SIDE_A_WIN),
            ):
                found += await tx.war_find(
                    WAR_BATTLE,
                    (column, "=", guild_id),
                    ("finished_at_ms", ">=", since_ms),
                    ("outcome", "=", lost),
                    order=("-finished_at_ms",),
                    limit=_LOST_BATTLE_LIMIT,
                )
            return sorted(found, key=lambda row: (row.finished_at_ms, row.battle_id), reverse=True)

        return await self._read(_op)

    async def battle(self, battle_id: int) -> WarBattleRow | None:
        return await self._read(lambda tx: tx.war_get(WAR_BATTLE, battle_id))

    async def begin_siege_alert(
        self, zone_id: int, leyline_id: int, owner_guild_id: int, cooldown_ms: int, now_ms: int
    ) -> bool:
        """占用一次踢馆警报。这个帮已经不是灵脉主人，或距上次不到冷却时间，就不打扰他们。"""

        async def _op(tx: GuildTx) -> bool:
            row = await tx.war_get(LEYLINE, zone_id, leyline_id, lock=True)
            if (
                row is None
                or row.owner_guild_id != owner_guild_id
                or now_ms < row.last_siege_alert_ms + cooldown_ms
            ):
                return False
            await tx.war_update(LEYLINE, replace(row, last_siege_alert_ms=now_ms))
            return True

        return await self.store._run_tx(_op)

    async def purge_settled_rows(self, now_ms: int, limit: int) -> int:
        """删过了保留期的对局去重行。更早的结果入口已经一律拒收，删掉不会重复发奖。"""
        cutoff_ms = now_ms - SETTLED_ROW_RETENTION_MS
        deleted = 0
        for table, column in ((WAR_BATTLE, "finished_at_ms"), (JIANGHU_APPLIED, "applied_ms")):

            async def _op(tx: GuildTx) -> int:
                rows = await tx.war_find(
                    table, ("work_shard", "in", tuple(range(WORK_SHARDS))), (column, "<", cutoff_ms), limit=limit
                )
                for row in rows:
                    await tx.war_delete(table, row.battle_id)
                return len(rows)

            deleted += await self.store._run_tx(_op)
        return deleted

    # -- 宿敌约战 --------------------------------------------------------------------------------------

    async def current_feud(self, guild_id: int, now_ms: int) -> tuple[FeudRow | None, FeudRow | None]:
        """本帮没结束的战书，和这次查询刚好收官的那一封。到点的战书由查询它的人顺手收口。"""
        seen = await self._read(lambda tx: _open_feud_of(tx, guild_id))
        if seen is None or not feud_is_due(seen, now_ms):
            return seen, None

        async def _op(tx: GuildTx) -> tuple[FeudRow | None, FeudRow | None]:
            feud = await tx.war_get(FEUD, seen.feud_id, lock=True)
            if feud is None or not feud_is_due(feud, now_ms):  # 别人先收了口，或者刚好被应战
                return (feud if feud is not None and feud.status in OPEN_FEUD_STATUSES else None), None
            closed = close_feud(feud, now_ms)
            await tx.war_update(FEUD, closed)
            return None, closed if closed.status == FEUD_STATUS_FINISHED else None

        return await self.store._run_tx(_op)

    async def feud_history(self, guild_id: int, now_ms: int) -> tuple[FeudRow | None, int]:
        """最近收官的一封约战，和本帮下次可以发战书的时刻（不在冷却是 0）。"""

        async def _op(tx: GuildTx) -> tuple[FeudRow | None, int]:
            finished = await _feuds_of(
                tx, guild_id, ("status", "=", FEUD_STATUS_FINISHED), order=("-created_at_ms",), limit=1
            )
            last = max(finished, key=lambda feud: (feud.created_at_ms, feud.feud_id), default=None)
            return last, await _feud_cooldown_ends_at(tx, guild_id, now_ms)

        return await self._read(_op)

    async def issue_feud(self, actor: RoleOriginal, feud: FeudRow, now_ms: int) -> None:
        """发一封战书。一个帮同时最多一封没结束的；调用前先用 `current_feud` 给两帮到点的战书收口。"""

        async def _op(tx: GuildTx) -> None:
            for guild_id in sorted((feud.issuer_guild_id, feud.target_guild_id)):
                if await tx.lock_guild(guild_id) is None:  # 两帮之一刚解散
                    raise GuildWarRejectedError(ERR_GUILD_WAR_FEUD_INVALID_TARGET)
            for guild_id in (feud.issuer_guild_id, feud.target_guild_id):
                if await _open_feud_of(tx, guild_id) is not None:
                    raise GuildWarRejectedError(ERR_GUILD_WAR_FEUD_ALREADY_ACTIVE)
            if await _feud_cooldown_ends_at(tx, feud.issuer_guild_id, now_ms):
                raise GuildWarRejectedError(ERR_GUILD_WAR_FEUD_COOLDOWN)
            if not await tx.war_insert(FEUD, feud):
                raise GuildWriteConflictError(f"feud id {feud.feud_id} already exists")

        await self.store._run_write_tx(_op, actor=actor)

    async def respond_feud(
        self, actor: RoleOriginal, feud_id: int, guild_id: int, accept: bool, now_ms: int
    ) -> FeudRow:
        """应战、拒战，或者发书方撤回。只有收到战书的帮能应战。"""
        not_found = GuildWarRejectedError(ERR_GUILD_WAR_FEUD_NOT_FOUND)

        async def _op(tx: GuildTx) -> FeudRow:
            feud = await tx.war_get(FEUD, feud_id, lock=True)
            if feud is None or feud.status != FEUD_STATUS_PENDING:
                raise not_found
            if now_ms >= feud.accept_deadline_ms:
                await tx.war_update(FEUD, replace(feud, status=FEUD_STATUS_EXPIRED, updated_ms=now_ms))
                raise _TxCommitThen(not_found)
            allowed = (feud.target_guild_id,) if accept else (feud.target_guild_id, feud.issuer_guild_id)
            if guild_id not in allowed:
                raise not_found
            if accept:
                feud = replace(
                    feud,
                    status=FEUD_STATUS_ACTIVE,
                    started_at_ms=now_ms,
                    ends_at_ms=now_ms + FEUD_DURATION_SEC * 1000,
                    updated_ms=now_ms,
                )
            else:
                feud = replace(feud, status=FEUD_STATUS_DECLINED, updated_ms=now_ms)
            await tx.war_update(FEUD, feud)
            return feud

        return await self.store._run_write_tx(_op, actor=actor)

    # -- 帮派恩怨墙 ------------------------------------------------------------------------------------

    async def record_jianghu_duel(self, records: Sequence[JianghuRecordRow], now_ms: int) -> bool:
        """把一场生死状记进双方的恩怨墙，一场只记一次；`records` 是双方各一条。"""
        battle_id = records[0].battle_id

        async def _op(tx: GuildTx) -> bool:
            if await tx.war_get(JIANGHU_APPLIED, battle_id) is not None:
                return False
            ordered = sorted(records, key=lambda record: record.guild_id)
            for record in ordered:
                await self._add_jianghu_result(tx, record)
            for record in ordered:
                if not await tx.war_insert(JIANGHU_RECORD, record):
                    raise _TxRollbackReturn(False)
                newest_first = await tx.war_find(
                    JIANGHU_RECORD, ("guild_id", "=", record.guild_id), order=("-finished_ms", "-battle_id")
                )
                for old in newest_first[MAX_GUILD_JIANGHU_WALL_RECORDS:]:
                    await tx.war_delete(JIANGHU_RECORD, old.guild_id, old.battle_id)
            if not await tx.war_insert(
                JIANGHU_APPLIED,
                JianghuAppliedRow(battle_id=battle_id, applied_ms=now_ms, work_shard=battle_id % WORK_SHARDS),
            ):
                raise _TxRollbackReturn(False)
            return True

        return await self.store._run_tx(_op)

    @staticmethod
    async def _add_jianghu_result(tx: GuildTx, record: JianghuRecordRow) -> None:
        key = (record.guild_id, record.rival_guild_id)
        row = await tx.war_get(JIANGHU_RIVAL, *key, lock=True)
        if row is None:
            await tx.war_insert(JIANGHU_RIVAL, JianghuRivalRow(*key))
            row = await tx.war_get(JIANGHU_RIVAL, *key, lock=True)
        await tx.war_update(
            JIANGHU_RIVAL,
            replace(
                row,
                rival_guild_name=record.rival_guild_name,
                wins=row.wins + (record.outcome_for_guild == 1),
                losses=row.losses + (record.outcome_for_guild == 2),
                draws=row.draws + (record.outcome_for_guild == 3),
                last_battle_ms=max(row.last_battle_ms, record.finished_ms),
            ),
        )

    async def jianghu_wall(self, guild_id: int) -> tuple[list[JianghuRivalRow], list[JianghuRecordRow]]:
        """本帮的恩怨墙：对手汇总和最近战绩，都是最近的在前。"""

        async def _op(tx: GuildTx) -> tuple[list[JianghuRivalRow], list[JianghuRecordRow]]:
            mine = ("guild_id", "=", guild_id)
            limit = MAX_GUILD_JIANGHU_WALL_RECORDS
            return (
                await tx.war_find(JIANGHU_RIVAL, mine, order=("-last_battle_ms", "-rival_guild_id"), limit=limit),
                await tx.war_find(JIANGHU_RECORD, mine, order=("-finished_ms", "-battle_id"), limit=limit),
            )

        return await self._read(_op)
