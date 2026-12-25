"""match 与 team MySQL/TiDB 权威存储实现（SqlMatchStore）。

所有二进制字段统一通过 ``UNHEX(%s)`` 绑定，避免 utf8mb4 连接下二进制字节损坏；
全部写事务运行在 ``READ COMMITTED`` 隔离级别下，对 1205/1213/9007 瞬态冲突做有界重试。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import random
import time
import uuid
from collections.abc import Iterable
from dataclasses import fields
from typing import Awaitable, Callable

import aiomysql
import pymysql
from google.protobuf.message import Message

from .. import portal_sql
from ..data.id_segments import mod_shard_filter
from ..protocol import Protocol
from .battle_scripts import (
    REVIEW_REJECT_INVALID,
    REVIEW_REJECT_STALE,
    REVIEW_STATE_APPROVED,
    REVIEW_STATE_PENDING,
    REVIEW_STATE_REJECTED,
    SCRIPT_ORIGIN_PLAYER,
    SCRIPT_ORIGIN_UNSPECIFIED,
    BattleScriptReviewError,
)
from .errors import (
    ActivityOutsideWindowError,
    BattleOutcomeOriginalError,
    DirectIntentConflictError,
    DirectMemberOccupiedError,
    ERR_INVALID_PARAMETER,
    ERR_RATE_LIMIT_EXCEEDED,
    ERR_MATCH_ALREADY_QUEUED,
    ERR_MATCH_BATTLE_REPORT_NOT_FOUND,
    ERR_MATCH_BATTLE_SCRIPT_LIMIT_REACHED,
    ERR_MATCH_BATTLE_SCRIPT_LOADOUT_FULL,
    ERR_MATCH_BATTLE_SCRIPT_NOT_APPROVED,
    ERR_MATCH_BATTLE_SCRIPT_NOT_FOUND,
    ERR_MATCH_BATTLE_SCRIPT_REVISION_CONFLICT,
    ERR_MATCH_CANCEL_TOO_LATE,
    ERR_MATCH_CHALLENGE_EXPIRED,
    ERR_MATCH_CHALLENGE_NOT_TARGET,
    ERR_MATCH_CHALLENGE_SELF,
    ERR_MATCH_CHALLENGE_SELF_BUSY,
    ERR_MATCH_CHALLENGE_TARGET_BUSY,
    ERR_MATCH_IN_BATTLE,
    ERR_MATCH_MODE_NOT_OPEN,
    ERR_MATCH_SPECTATE_WHILE_QUEUED,
    ERR_MATCH_TICKET_MISMATCH,
    ERR_TEAM_APPLICATION_NOT_FOUND,
    ERR_TEAM_APPOINT_NOT_LEADER,
    ERR_TEAM_APPOINT_SELF,
    ERR_TEAM_CROSS_ZONE_DENIED,
    ERR_TEAM_DISBAND_NOT_LEADER,
    ERR_TEAM_IN_MATCH,
    ERR_TEAM_INVITE_LIMIT,
    ERR_TEAM_INVITE_NOT_FOUND,
    ERR_TEAM_KICK_NOT_LEADER,
    ERR_TEAM_KICK_SELF,
    ERR_TEAM_MEMBERS_FULL,
    ERR_TEAM_MEMBER_IN_TEAM,
    ERR_TEAM_MEMBER_NOT_IN_TEAM,
    ERR_TEAM_MEMBER_NOT_READY,
    ERR_TEAM_NOT_LEADER,
    ERR_TEAM_NO_TEAM,
    ERR_TEAM_PLAYER_ID,
    ERR_TEAM_PLAYER_NOT_FOUND,
    ERR_TEAM_SIZE_EXCEEDED,
    InvalidRoleFenceStateError,
    MatchBusinessError,
    MatchError,
    OriginalRoleError,
    StoreUnavailableError,
    TeamBusinessError,
    UnterminableOriginalError,
)
from .featured import MemoryFeatured
from .model import (
    APPLICATION_TTL_MS,
    CHALLENGE_STATE_DECLINED,
    CHALLENGE_STATE_FORMED,
    CHALLENGE_STATE_PENDING,
    COMPLETION_SOURCE_BATTLE_RPC,
    DIRECT_KIND_GUILD_TRIAL,
    DIRECT_KIND_TOURNAMENT,
    FORMATION_BUILT_STATES,
    FORMATION_STATE_ABORTED,
    FORMATION_STATE_CREATED,
    FORMATION_STATE_PERSISTED,
    FORMATION_STATE_PREPARING,
    FORMATION_STATE_UNKNOWN,
    FORMATION_UNFINISHED_STATES,
    MAX_APPLICATIONS_PER_TEAM,
    MAX_BATTLE_REPORTS,
    MAX_TEAM_SIZE,
    MODE_PVE_TEAM,
    MODE_PVP_CHALLENGE,
    OCCUPANCY_KIND_GUILD_TRIAL,
    OUTCOME_DECISION_ABORT,
    OUTCOME_DECISION_COMPLETE,
    OUTCOME_DECISION_UNKNOWN,
    PURGE_BATCH_ROWS,
    PURGE_BATCH_STATEMENTS,
    RECALL_COOLDOWN_MS,
    REMOVAL_TOKEN_BIT,
    REQUEUE_DELAY_MS,
    ROLE_BLOCKER_CHALLENGE,
    ROLE_BLOCKER_OCCUPANCY,
    ROLE_BLOCKER_SETTLEMENT,
    ROLE_BLOCKER_SPECTATOR,
    ROLE_BLOCKER_TEAM,
    ROLE_BLOCKER_TEAM_APPLICATION,
    ROLE_BLOCKER_TEAM_INVITE,
    ROLE_BLOCKER_TEAM_LAUNCH,
    ROLE_BLOCKER_TICKET,
    SETTLEMENT_CONFIRM_LIMIT,
    SETTLEMENT_DISPATCH_APPLIED,
    SETTLEMENT_DISPATCH_PENDING,
    SPECTATOR_STATE_ACTIVE,
    SPECTATOR_STATE_CLOSED,
    SPECTATOR_STATE_PENDING_ADD,
    TEAM_IDLE_TTL_MS,
    TEAM_LAUNCH_CLOSED,
    TEAM_LAUNCH_FORMING,
    TEAM_LAUNCH_QUEUED,
    TEAM_REASON_MATCH_QUEUE_CANCELED,
    TEAM_STATE_ACTIVE,
    TEAM_STATE_DISBANDED,
    TERMINAL_OUTCOME_GRACE_MS,
    TERMINAL_OUTCOME_NO_RETRY_MS,
    TICKET_STATE_DONE,
    TICKET_STATE_FORMING,
    TICKET_STATE_QUEUED,
    TICKET_STATE_READY,
    UNKNOWN_RETRY_MS,
    VALID_TEAM_FOLLOW_FORMATIONS,
    CallerIdentity,
    DirectBattleStart,
    RoleFenceRow,
    build_battle_report_summary,
    build_direct_formation,
    classify_stranded_formation,
    completable_original,
    effective_deadline_ms,
    formation_digest,
    formation_outcome_decided,
    is_valid_uuid,
    pair_to_uuid,
    preferred_region,
    ticket_blocks_player,
    uuid_to_pair,
    valid_role_fence_state,
    validate_terminal_against_formation,
    validate_terminal_payload,
    void_settlements,
)
from .ranked_ledger import (
    freeze_queue_context,
    settle_ranked_battle,
    stamp_queue_tickets,
    track_ranked_formation,
    void_ranked_battle,
)
from .metrics import TX_ROLLED_BACK
from .role_fence import RoleStates, check_role_fence, check_role_fences, run_fenced
from .role_purge import purge_role_rows
from .rows import ROW_TYPES, SqlMatchTx
from .tactical_puzzle import record_puzzle_outcome
from .tournament_launch import (
    DEFAULT_INTERMISSION_MS,
    GAME_VOIDED,
    LAUNCH_FAILED,
    bind_launch,
    lock_launch,
    purge_tournament_leftovers,
    purge_tournament_seasons,
    release_battle,
)
from .tournament_rows import ROW_TYPES as TOURNAMENT_ROW_TYPES, SqlTournamentTx
from .store import (
    CompletionOutboxRow,
    IncomingInviteInfo,
    QueueStatusInfo,
    SettlementOutboxRow,
    StrandedFormationEntry,
    TeamLaunchVerdict,
    TeamMutationOutcome,
    TeamSnapshotResult,
    apply_confirm_ranked_preset_rule,
    apply_invite_to_team_rule,
    apply_kick_member_rule,
    check_party_rating_gap,
    clear_team_lock,
    is_team_locked,
    lock_team_roster,
    record_application,
    reuse_challenge,
    settle_team_launch,
    take_application,
    ticket_matchable,
)
from .work_owner import (
    FORMATION_RECOVERY,
    OUTCOME_RESULT,
    OUTCOME_SETTLEMENT,
    RANKED_TICKET_CLOSE,
    TEAM_IDLE,
    TEAM_LAUNCH,
    TICKET_EXPIRY,
    OwnedWork,
    all_work,
)

logger = logging.getLogger(__name__)

DB_NOW_MS = "CAST(UNIX_TIMESTAMP(NOW(3)) * 1000 AS UNSIGNED)"
LOCK_ERRORS = (1205, 1213, 9007)
TX_MAX_ATTEMPTS = 3
TEAM_LAUNCH_PAGE = 32  # 后台一轮最多收尾几支整队
QUEUE_POOL_SCAN_ROWS = 10_000  # 每轮撮合为了看哪些池有人，最多读这么多排队票

# 代码用到的表，用例核对它们都在 config/match_schema.sql 里声明了（库里有没有由启动时的 require_schema 核对）。
REQUIRED_TABLES = (
    "team_authority",
    "team_membership",
    "team_invite_index",
    "team_application_index",
    "team_action_receipt",
    "team_launch",
    "team_launch_role",
    "match_network_profile",
    "match_authority_ticket",
    "match_role_occupancy",
    "match_join_intent",
    "match_direct_intent",
    "match_challenge_invitation",
    "match_formation",
    "match_battle_completion",
    "match_battle_settlement_source",
    "match_manual_resolution",
    "match_spectator",
    "match_battle_report",
    "match_player_battle_report",
    "match_battle_script",
    "match_battle_script_review",
    "match_battle_script_loadout",
    *(cls.TABLE for cls in ROW_TYPES),
    *(cls.TABLE for cls in TOURNAMENT_ROW_TYPES),
    "role_fence",
)

_APPLY_ROLE_FENCE_SQL = (
    "INSERT INTO `role_fence`(`player_id`,`account`,`owner_revision`,`freeze_token`,"
    "`freeze_final`,`version`,`home_zone`,`updated_ms`) "
    f"VALUES (%s,UNHEX(%s),%s,%s,%s,%s,%s,{DB_NOW_MS}) "
    "ON DUPLICATE KEY UPDATE "
    "`account`=IF(VALUES(`version`)>`version`,VALUES(`account`),`account`),"
    "`owner_revision`=IF(VALUES(`version`)>`version`,VALUES(`owner_revision`),`owner_revision`),"
    "`freeze_token`=IF(VALUES(`version`)>`version`,VALUES(`freeze_token`),`freeze_token`),"
    "`freeze_final`=IF(VALUES(`version`)>`version`,VALUES(`freeze_final`),`freeze_final`),"
    "`home_zone`=IF(VALUES(`version`)>`version`,VALUES(`home_zone`),`home_zone`),"
    "`updated_ms`=IF(VALUES(`version`)>`version`,VALUES(`updated_ms`),`updated_ms`),"
    "`version`=IF(VALUES(`version`)>`version`,VALUES(`version`),`version`)"
)

_FORMATION_COLS = (
    "`battle_id`,`operation_id`,`state`,`physical_region`,`target_node_id`,`target_instance_id`,"
    "`target_endpoint`,`mode`,`config_id`,`members`,`create_request`,`created_ms`,`deadline_ms`,"
    "`retry_at_ms`,`activity_context`,`requeue_on_failure`,`prepared`,`outcome_protocol_version`,"
    "`preflight_supported_version`,`preflight_instance_id`,`adopted_outcome_protocol_version`,"
    "`adopted_outcome_observed`,`release_track`,`ranked_context`,`ranked_season_id`,"
    "`tournament_context`,`custom_duel_rules`,`is_wuxing_tower`,`jianghu_duel_context`,"
    "`trial_vow_mask`,`tactical_puzzle_context`"
)

_TICKET_COLS = (
    "`player_id`,`ticket`,`request_id`,`mode`,`config_id`,`team_size`,`state`,`enqueued_ms`,"
    "`not_before_ms`,`zone_id`,`rating_centi`,`formation_id`,`team_id`,`network_profile`,"
    "`expires_ms`,`selected_region`,`owner_account`,`owner_revision`,`pool_region`,`ranked_context`"
)


_TEAM_LAUNCH_COLS = (
    "`actor_id`,`request_high`,`request_low`,`team_id`,`team_version`,`lock_token`,`config_id`,`target_size`,"
    "`member_count`,`state`,`enqueued_ms`,`battle_id`,`owner_account`,`owner_revision`,`mode`"
)

_SETTLEMENT_COLS = (
    "`battle_id`,`player_id`,`settlement_proto`,`payload_digest`,`owner_account`,`owner_revision`,"
    "`issued_at_ms`,`inbox_seq`,`inbox_state`,`dispatch_state`,`next_retry_ms`"
)

_CHALLENGE_COLS = (
    "`challenge_id`,`challenger_player_id`,`target_player_id`,`config_id`,`challenger_account`,"
    "`challenger_revision`,`created_ms`,`expires_ms`,`state`,`battle_id`,`custom_rules_payload`"
)

_DIRECT_INTENT_KEY = "`kind`=%s AND `owner_id`=%s AND `request_high`=%s AND `request_low`=%s"


def _to_bytes(value) -> bytes:
    if value is None:
        return b""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    return str(value).encode("utf-8")


def _to_str(value) -> str:
    if value is None:
        return ""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).decode("utf-8")
    return str(value)


def _hex(data: bytes) -> str:
    return data.hex() if data else ""


def _dump_team_outcome(outcome: TeamMutationOutcome) -> bytes:
    values = {field.name: getattr(outcome, field.name) for field in fields(outcome)}
    values["record"] = None if outcome.record is None else outcome.record.SerializeToString(deterministic=True).hex()
    values["epochs"] = list(outcome.epochs.items())
    return json.dumps(values).encode()


def _load_team_outcome(protocol: Protocol, raw: bytes) -> TeamMutationOutcome:
    values = {name: tuple(value) if isinstance(value, list) else value for name, value in json.loads(raw).items()}
    if values["record"] is not None:
        values["record"] = protocol.parse("teampb.TeamRecord", bytes.fromhex(values["record"]))
    return TeamMutationOutcome(**{**values, "epochs": dict(values["epochs"])})


def _mysql_errno(exc: BaseException) -> int:
    if isinstance(exc, pymysql.MySQLError) and exc.args:
        try:
            return int(exc.args[0])
        except (TypeError, ValueError):
            return 0
    return 0


async def open_pool(
    *,
    host: str,
    port: int,
    user: str,
    password: str,
    database: str,
    maxsize: int = 20,
    minsize: int = 1,
):
    """打开 aiomysql 连接池（autocommit=True，由事务块显式控制 BEGIN/COMMIT）。"""
    return portal_sql.track_pool("match", await aiomysql.create_pool(
        host=host,
        port=port,
        user=user,
        password=password,
        db=database,
        minsize=minsize,
        maxsize=maxsize,
        autocommit=True,
        charset="utf8mb4",
        init_command=f"SET SESSION {portal_sql.STRICT_MODE}",
    ))


class _FreezeRefused(Exception):
    """冻结没通过：整笔回滚，副本不留下这次冻结；``response`` 是回给协调者的结论。"""

    def __init__(self, response: Message) -> None:
        super().__init__("role freeze refused")
        self.response = response


class SqlMatchStore:
    """基于 aiomysql 的 mmorpg_match 权威存储实现。"""

    def __init__(
        self,
        pool,
        protocol: Protocol,
        *,
        next_id: Callable[[], Awaitable[int]] | None = None,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.pool = pool
        self.protocol = protocol
        # battle_id、challenge_id、team_id、剧本号等全部由 data_service 发（与 Go 共用业务键 battle）。必须是打散过的号：
        # 表按 id % 64 分区，投榜来源按 battle_id % 64 分片，低位恒为 0 的号会全挤在一片里。
        self.next_id = next_id
        self._clock = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self.featured = MemoryFeatured()  # 运营置顶的对局；多副本时换成 RedisFeatured
        self.tournament_intermission_ms = DEFAULT_INTERMISSION_MS
        self.owned_work: OwnedWork = all_work
        self.role_states: RoleStates | None = None

    async def owned_rows(self, kind: str, column: str) -> tuple[str, tuple[int, ...]]:
        """``kind`` 这类活里归本副本的行：接在 WHERE 里、LIMIT 之前的条件与实参，片号由 ``column`` 取模。"""
        return mod_shard_filter(column, await self.owned_work(kind))

    async def now_ms(self) -> int:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(f"SELECT {DB_NOW_MS}")
                row = await cur.fetchone()
                return int(row[0]) if row else int(self._clock())

    async def _run_tx(self, work):
        """跑一笔写事务；护栏副本判不了的人先补齐再从头来（``role_fence.run_fenced``）。"""
        return await run_fenced(lambda: self._attempt_tx(work), self.role_states, self.apply_role_fence)

    async def _attempt_tx(self, work):
        """在 READ COMMITTED 隔离级别下执行事务，并对 1205/1213/9007 做有界重试。"""
        for attempt in range(TX_MAX_ATTEMPTS):
            try:
                async with portal_sql.connection(self.pool) as conn:
                    async with conn.cursor() as cur:
                        await cur.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                        await conn.begin()
                        try:
                            result = await work(cur)
                        except BaseException:
                            try:
                                await conn.rollback()
                            except Exception:
                                pass
                            raise
                        await conn.commit()
                        return result
            except pymysql.MySQLError as exc:
                if _mysql_errno(exc) in LOCK_ERRORS:
                    TX_ROLLED_BACK.inc(cause=_mysql_errno(exc))
                    if attempt + 1 < TX_MAX_ATTEMPTS:
                        await asyncio.sleep(0.02 * (attempt + 1) + random.uniform(0.0, 0.02))
                        continue
                raise StoreUnavailableError(f"sql transaction failed: {exc}") from exc

    async def _db_now(self, cur) -> int:
        await cur.execute(f"SELECT {DB_NOW_MS}")
        row = await cur.fetchone()
        return int(row[0])

    # -- 群仙问道赛 -----------------------------------------------------------------------------------

    def _tournament_tx(self, cur) -> SqlTournamentTx:
        async def fighters(player_ids: list[int]) -> tuple[dict[int, tuple[bytes, int]], dict[int, Message]]:
            if not player_ids:
                return {}, {}
            marks = ",".join(["%s"] * len(player_ids))
            await cur.execute(
                "SELECT `player_id`,`payload`,`expires_ms` FROM `match_network_profile` "
                f"WHERE `player_id` IN ({marks})", player_ids,
            )
            profiles = {int(r[0]): (_to_bytes(r[1]), int(r[2])) for r in await cur.fetchall()}
            await cur.execute(
                f"SELECT {_TICKET_COLS} FROM `match_authority_ticket` WHERE `player_id` IN ({marks})", player_ids
            )
            return profiles, {int(r[0]): self._scan_ticket(r) for r in await cur.fetchall()}

        return SqlTournamentTx(
            cur,
            lambda exc: _mysql_errno(exc) == 1062,
            lambda: self._db_now(cur),
            lambda player_id, account, revision: self._check_fence_tx(cur, player_id, account, revision),
            fighters,
            lambda player_ids, *, lock=False: self._removed_players_tx(cur, player_ids, lock=lock),
        )

    async def run_tournament_tx(self, work):
        """跑一个赛事事务：``work(tx)`` 出错就整笔回滚；锁冲突时 ``work`` 会重跑。"""
        return await self._run_tx(lambda cur: work(self._tournament_tx(cur)))

    # -- rows.py 各表 ---------------------------------------------------------------------------------

    def _row_tx(self, cur) -> SqlMatchTx:
        async def team_of(player_id: int) -> tuple[int, int, list[int]]:
            # 一条语句读出编号与原件，出自同一时刻；原件解不开就报错，不能当成没有队伍放过去
            await cur.execute(
                "SELECT m.`team_id`,t.`payload` FROM `team_membership` m JOIN `team_authority` t "
                "ON t.`team_id`=m.`team_id` AND t.`state`=%s WHERE m.`player_id`=%s",
                (TEAM_STATE_ACTIVE, player_id),
            )
            row = await cur.fetchone()
            if row is None:
                return 0, player_id, [player_id]
            record = self.protocol.parse("teampb.TeamAuthorityData", _to_bytes(row[1])).record
            return int(row[0]), int(record.leader_id), sorted(int(m.player_id) for m in record.members)

        hooks = self._tournament_tx(cur)
        return SqlMatchTx(
            cur, hooks._is_duplicate, team_of, hooks.now_ms, hooks.check_owner, hooks.fighters, hooks.removed_players
        )

    async def run_row_tx(self, work):
        """跑一个行事务：``work(tx)`` 出错就整笔回滚；锁冲突时 ``work`` 会重跑。"""
        return await self._run_tx(lambda cur: work(self._row_tx(cur)))

    # -- 编解码辅助 -----------------------------------------------------------------------------------

    def _encode_members_blob(self, members) -> bytes:
        box = self.protocol.message("match.MatchFormationRecord")
        for m in members:
            box.members.add().CopyFrom(m)
        return box.SerializeToString(deterministic=True)

    def _encode_prepared_blob(self, prepared) -> bytes:
        box = self.protocol.message("match.MatchFormationRecord")
        for p in prepared:
            box.prepared.add().CopyFrom(p)
        return box.SerializeToString(deterministic=True)

    def _scan_formation(self, row) -> Message:
        f = self.protocol.message(
            "match.MatchFormationRecord",
            battle_id=int(row[0]),
            operation_id=_to_str(row[1]),
            state=int(row[2]),
            physical_region=int(row[3]),
            target_node_id=int(row[4]),
            target_instance_id=_to_str(row[5]),
            target_endpoint=_to_str(row[6]),
            mode=int(row[7]),
            config_id=int(row[8]),
            create_request=_to_bytes(row[10]),
            created_ms=int(row[11]),
            deadline_ms=int(row[12]),
            retry_at_ms=int(row[13]),
            activity_context=_to_bytes(row[14]),
            requeue_on_failure=bool(row[15]),
            outcome_protocol_version=int(row[17]),
            preflight_supported_version=int(row[18]),
            preflight_instance_id=_to_str(row[19]),
            adopted_outcome_protocol_version=int(row[20]),
            adopted_outcome_observed=bool(row[21]),
            release_track=_to_str(row[22]),
            ranked_context=_to_bytes(row[23]),
            ranked_season_id=int(row[24]),
            tournament_context=_to_bytes(row[25]),
            custom_duel_rules=_to_bytes(row[26]),
            is_wuxing_tower=bool(row[27]),
            jianghu_duel_context=_to_bytes(row[28]),
            trial_vow_mask=int(row[29]),
            tactical_puzzle_context=_to_bytes(row[30]),
        )
        raw_members = _to_bytes(row[9])
        if raw_members:
            box = self.protocol.parse("match.MatchFormationRecord", raw_members)
            f.members.extend(box.members)
        raw_prepared = _to_bytes(row[16])
        if raw_prepared:
            box = self.protocol.parse("match.MatchFormationRecord", raw_prepared)
            f.prepared.extend(box.prepared)
        return f

    def _scan_ticket(self, row) -> Message:
        return self.protocol.message(
            "match.MatchAuthorityTicketRecord",
            player_id=int(row[0]),
            ticket=_to_str(row[1]),
            request_id=_to_str(row[2]),
            mode=int(row[3]),
            config_id=int(row[4]),
            team_size=int(row[5]),
            state=int(row[6]),
            enqueued_ms=int(row[7]),
            not_before_ms=int(row[8]),
            zone_id=int(row[9]),
            rating_centi=int(row[10]),
            formation_id=int(row[11]),
            team_id=int(row[12]),
            network_profile=_to_bytes(row[13]),
            expires_ms=int(row[14]),
            selected_region=int(row[15]),
            owner_account=_to_str(row[16]),
            owner_revision=int(row[17]),
            pool_region=int(row[18]),
            ranked_context=_to_bytes(row[19]),
        )

    def _scan_fence(self, row) -> RoleFenceRow:
        return RoleFenceRow(
            player_id=int(row[0]),
            account=_to_str(row[1]),
            owner_revision=int(row[2]),
            freeze_token=int(row[3]),
            freeze_final=bool(row[4]),
            version=int(row[5]),
            home_zone=int(row[6]),
            updated_ms=int(row[7]),
        )

    async def _lock_fence(self, cur, player_id: int) -> RoleFenceRow | None:
        await cur.execute(
            "SELECT `player_id`,`account`,`owner_revision`,`freeze_token`,`freeze_final`,"
            "`version`,`home_zone`,`updated_ms` FROM `role_fence` WHERE `player_id`=%s FOR UPDATE",
            (player_id,),
        )
        row = await cur.fetchone()
        return self._scan_fence(row) if row else None

    async def _lock_fences_tx(self, cur, player_ids: Iterable[int]) -> dict[int, RoleFenceRow | None]:
        """按编号从小到大逐行锁住这些人的护栏行；库里没有的是 None。"""
        return {pid: await self._lock_fence(cur, pid) for pid in sorted(set(player_ids))}

    async def _removed_players_tx(self, cur, player_ids: Iterable[int], *, lock: bool) -> set[int]:
        """这些人里已经注销的（护栏行是墓碑）。``lock`` 时锁住每个人的护栏行再看，否则只读。"""
        ids = sorted({int(pid) for pid in player_ids})
        if lock:
            fences = await self._lock_fences_tx(cur, ids)
            return {pid for pid, fence in fences.items() if fence is not None and fence.account == ""}
        if not ids:
            return set()
        await cur.execute(
            f"SELECT `player_id` FROM `role_fence` WHERE `account`='' AND `player_id` IN ({','.join(['%s'] * len(ids))})", ids
        )
        return {int(row[0]) for row in await cur.fetchall()}

    async def _check_fence_tx(self, cur, player_id: int, account: str, owner_revision: int) -> None:
        await self._check_fences_tx(cur, [(player_id, account, owner_revision)])

    async def _check_fences_tx(self, cur, originals: list[tuple[int, str, int]]) -> None:
        fences = await self._lock_fences_tx(cur, [player_id for player_id, _, _ in originals])
        check_role_fences(fences, originals, has_directory=self.role_states is not None)

    async def _check_both_fences_tx(
        self, cur, caller: CallerIdentity, other: tuple[int, str, int], refusal: MatchError
    ) -> None:
        """锁住并核本人和对方的护栏；对方已注销、冻结或换了主人时抛 ``refusal``。"""
        try:
            await self._check_fences_tx(cur, [(caller.player_id, caller.account, caller.owner_revision), other])
        except OriginalRoleError as exc:
            if exc.player_id == caller.player_id:
                raise
            raise refusal from None

    # -- RoleFence ------------------------------------------------------------------------------------

    async def get_role_fence(self, player_id: int) -> RoleFenceRow | None:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `player_id`,`account`,`owner_revision`,`freeze_token`,`freeze_final`,"
                    "`version`,`home_zone`,`updated_ms` FROM `role_fence` WHERE `player_id`=%s",
                    (player_id,),
                )
                row = await cur.fetchone()
                return self._scan_fence(row) if row else None

    async def verify_original_owner(
        self, player_id: int, account: str, owner_revision: int, *, check_freeze: bool = False
    ) -> None:
        """入口的归属预检，只读不加锁。默认不看冻结：冻结的人照样能看自己的数据，写入在各自的事务里拒。"""
        async def attempt() -> None:
            check_role_fence(
                await self.get_role_fence(player_id), player_id, account, owner_revision,
                has_directory=self.role_states is not None, check_freeze=check_freeze,
            )

        await run_fenced(attempt, self.role_states, self.apply_role_fence)

    async def _occupied_tx(self, cur, player_id: int, now: int, *, own_trial: bool = False) -> bool:
        """玩家是不是被帮会历练大厅占着，或还没退出直连观战。``own_trial``：历练开战，占用就是自己的大厅登记的。

        登记占用、开始观战和开局都先锁这名玩家的票据行再互相检查，所以这里不用再加锁读。
        """
        await cur.execute(
            "SELECT EXISTS(SELECT 1 FROM `match_role_occupancy` WHERE `player_id`=%s AND `expires_ms`>%s),"
            "EXISTS(SELECT 1 FROM `match_spectator` WHERE `player_id`=%s AND `state`<>%s)",
            (player_id, now, player_id, SPECTATOR_STATE_CLOSED),
        )
        in_trial, watching = await cur.fetchone()
        return bool(watching) or (bool(in_trial) and not own_trial)

    async def _pending_blocker_tx(self, cur, player_id: int, now: int, *, removing: bool) -> str:
        """挡住过户或删角的第一项。

        删角放行「已完赛、只等结算」的票与在途的个人结算：结算只改他自己的存档，冷静期他进不了游戏，永远等不到执行；
        墓碑之后票在收尾里释放，结算随角色作废。过户不放行，结算属于原主人。未知状态一律挡住。
        """
        ticket = "`player_id`=%s AND (`state` IN (2,3) OR (`state`=1 AND `expires_ms`>%s))"
        if removing:
            ticket += (
                " AND (`state`<>3 OR NOT EXISTS (SELECT 1 FROM `match_battle_completion` c "
                f"WHERE c.`battle_id`=`match_authority_ticket`.`formation_id` AND c.`decision`={OUTCOME_DECISION_COMPLETE}))"
            )
        challenge = f"=%s AND (`state` NOT IN (1,2,3,5) OR (`state`={CHALLENGE_STATE_PENDING} AND `expires_ms`>%s))"
        for blocker, table, where, args in (
            (ROLE_BLOCKER_TICKET, "match_authority_ticket", ticket, (player_id, now)),
            (
                ROLE_BLOCKER_SETTLEMENT, "match_battle_settlement_source",
                f"`player_id`=%s AND `dispatch_state` NOT IN ({'0,1,2,3' if removing else '0,2,3'})", (player_id,),
            ),
            (ROLE_BLOCKER_TEAM, "team_membership", "`player_id`=%s AND `team_id`<>0", (player_id,)),
            (ROLE_BLOCKER_TEAM_INVITE, "team_invite_index", "`invitee_id`=%s AND `expires_ms`>%s", (player_id, now)),
            (
                ROLE_BLOCKER_TEAM_APPLICATION, "team_application_index",
                "`applicant_id`=%s AND `expires_ms`>%s", (player_id, now),
            ),
            (
                ROLE_BLOCKER_TEAM_LAUNCH, "team_launch_role",
                "`player_id`=%s AND `state`<>%s", (player_id, TEAM_LAUNCH_CLOSED),
            ),
            (
                ROLE_BLOCKER_SPECTATOR, "match_spectator",
                "`player_id`=%s AND `state`<>%s", (player_id, SPECTATOR_STATE_CLOSED),
            ),
            # 双方各有一条索引，写成一条 OR 只用得上其中一条
            (ROLE_BLOCKER_CHALLENGE, "match_challenge_invitation", "`challenger_player_id`" + challenge, (player_id, now)),
            (ROLE_BLOCKER_CHALLENGE, "match_challenge_invitation", "`target_player_id`" + challenge, (player_id, now)),
            (ROLE_BLOCKER_OCCUPANCY, "match_role_occupancy", "`player_id`=%s AND `expires_ms`>%s", (player_id, now)),
        ):
            await cur.execute(f"SELECT 1 FROM `{table}` WHERE {where} LIMIT 1", args)
            if await cur.fetchone():
                return blocker
        return ""

    async def prepare_role_freeze(self, state: Message, *, dry_run: bool = False) -> Message:
        if not valid_role_fence_state(state) or int(state.freeze_token) == 0 or bool(state.freeze_final):
            raise InvalidRoleFenceStateError("invalid RoleFenceState for PrepareRoleFreeze")
        pid = int(state.player_id)
        removing = bool(int(state.freeze_token) & REMOVAL_TOKEN_BIT)
        if dry_run:
            async with portal_sql.connection(self.pool) as conn:
                async with conn.cursor() as cur:
                    now = await self._db_now(cur)
                    blocker = await self._pending_blocker_tx(cur, pid, now, removing=removing)
                    return self.protocol.message(
                        "rolefence.PrepareRoleFreezeResponse", clean=(blocker == ""), blocker=blocker
                    )

        async def work(cur):
            now = await self._db_now(cur)
            await cur.execute(
                _APPLY_ROLE_FENCE_SQL,
                (
                    pid,
                    _hex(state.account.encode("utf-8")),
                    int(state.owner_revision),
                    int(state.freeze_token),
                    int(bool(state.freeze_final)),
                    int(state.version),
                    int(state.home_zone),
                ),
            )
            fence = await self._lock_fence(cur, pid)
            if fence is None:
                raise StoreUnavailableError("role_fence missing after apply")
            if fence.version != int(state.version) or fence.freeze_token != int(state.freeze_token):
                raise _FreezeRefused(self.protocol.message("rolefence.PrepareRoleFreezeResponse", stale=True))
            blocker = await self._pending_blocker_tx(cur, pid, now, removing=removing)
            if blocker:
                raise _FreezeRefused(self.protocol.message("rolefence.PrepareRoleFreezeResponse", blocker=blocker))
            return self.protocol.message("rolefence.PrepareRoleFreezeResponse", clean=True)

        try:
            return await self._run_tx(work)
        except _FreezeRefused as refused:
            return refused.response

    async def apply_role_fence(self, state: Message) -> Message:
        if not valid_role_fence_state(state):
            raise InvalidRoleFenceStateError("invalid RoleFenceState for ApplyRoleFence")

        async def work(cur):
            await cur.execute(
                _APPLY_ROLE_FENCE_SQL,
                (
                    int(state.player_id),
                    _hex(state.account.encode("utf-8")),
                    int(state.owner_revision),
                    int(state.freeze_token),
                    int(bool(state.freeze_final)),
                    int(state.version),
                    int(state.home_zone),
                ),
            )
            return self.protocol.message("rolefence.ApplyRoleFenceResponse")

        return await self._run_tx(work)

    async def purge_removed_role(self, state: Message) -> Message:
        if not valid_role_fence_state(state) or state.account != "" or int(state.freeze_token) != 0:
            raise InvalidRoleFenceStateError("PurgeRemovedRole requires tombstone state")
        pid = int(state.player_id)

        async def work(cur):
            await cur.execute(
                _APPLY_ROLE_FENCE_SQL,
                (pid, "", int(state.owner_revision), 0, int(bool(state.freeze_final)), int(state.version), int(state.home_zone)),
            )
            fence = await self._lock_fence(cur, pid)
            if fence is None or fence.account != "":
                raise StoreUnavailableError("role_fence is not tombstone")
            # 走到这里还停在 3 的只会是「已完赛、只等结算」那一种（删角准备只放行它），这一局他本人的结算随角色作废
            await cur.execute(
                "UPDATE `match_authority_ticket` SET `state`=%s WHERE `player_id`=%s AND `state`=%s",
                (TICKET_STATE_DONE, pid, TICKET_STATE_READY),
            )
            tx = self._row_tx(cur)
            more = (
                await self._purge_report_list_tx(cur, tx, pid)
                or await purge_tournament_seasons(self._tournament_tx(cur), self.protocol, pid)
                or await purge_role_rows(tx, self.protocol, pid)
                or await self._purge_role_leftovers_tx(cur, pid)
            )
            return self.protocol.message("rolefence.PurgeRemovedRoleResponse", retry=more)

        return await self._run_tx(work)

    async def _purge_report_list_tx(self, cur, tx: SqlMatchTx, player_id: int) -> bool:
        """删一批战报列表行并给正文减引用。删过就先提交：正文按局号升序加锁，约战帖和残局随后也要减，放在一起升序就断了。"""
        await cur.execute(
            "SELECT `created_ms`,`battle_id` FROM `match_player_battle_report` WHERE `player_id`=%s "
            "ORDER BY `created_ms`,`battle_id` LIMIT %s",
            (player_id, PURGE_BATCH_STATEMENTS // 3),
        )
        released: dict[int, int] = {}
        rows = await cur.fetchall()
        for created_ms, battle_id in rows:
            await cur.execute(
                "DELETE FROM `match_player_battle_report` WHERE `player_id`=%s AND `created_ms`=%s AND `battle_id`=%s",
                (player_id, created_ms, battle_id),
            )
            if cur.rowcount == 1:
                released[int(battle_id)] = released.get(int(battle_id), 0) - 1
        await tx.adjust_report_refs(released)
        return bool(rows)

    async def _purge_role_leftovers_tx(self, cur, player_id: int) -> bool:
        """``rows.py`` 之外按玩家整删的行（观战与入队意图只删终态），最后是问道赛里其余的行。返回还有没有剩。"""
        for table, where, args in (
            ("match_network_profile", "`player_id`=%s", (player_id,)),
            ("match_role_occupancy", f"`player_id`=%s AND `expires_ms`<={DB_NOW_MS}", (player_id,)),
            ("match_spectator", "`player_id`=%s AND `state`=%s", (player_id, SPECTATOR_STATE_CLOSED)),
            ("match_join_intent", "`player_id`=%s AND `state` IN (2,3)", (player_id,)),
            ("team_action_receipt", "`actor_id`=%s", (player_id,)),
            ("team_invite_index", "`invitee_id`=%s", (player_id,)),
            ("team_application_index", "`applicant_id`=%s", (player_id,)),
            ("match_battle_script_loadout", "`player_id`=%s", (player_id,)),
            ("match_battle_script", "`owner_player_id`=%s", (player_id,)),
        ):
            await cur.execute(f"DELETE FROM `{table}` WHERE {where} LIMIT {PURGE_BATCH_ROWS}", args)
            if cur.rowcount == PURGE_BATCH_ROWS:
                return True
        return await purge_tournament_leftovers(self._tournament_tx(cur), self.protocol, player_id)

    # -- Team Helpers & CRUD --------------------------------------------------------------------------

    async def _bump_membership_tx(self, cur, player_id: int, team_id: int) -> int:
        await cur.execute("SELECT `epoch` FROM `team_membership` WHERE `player_id`=%s FOR UPDATE", (player_id,))
        row = await cur.fetchone()
        epoch = (int(row[0]) if row else 0) + 1
        await cur.execute(
            "INSERT INTO `team_membership`(`player_id`,`team_id`,`epoch`) VALUES (%s,%s,%s) "
            "ON DUPLICATE KEY UPDATE `team_id`=VALUES(`team_id`),`epoch`=VALUES(`epoch`)",
            (player_id, team_id, epoch),
        )
        return epoch

    async def _epochs_tx(self, cur, player_ids: list[int]) -> dict[int, int]:
        out: dict[int, int] = {}
        for pid in set(player_ids):
            await cur.execute("SELECT `epoch` FROM `team_membership` WHERE `player_id`=%s", (pid,))
            row = await cur.fetchone()
            out[pid] = int(row[0]) if row else 0
        return out

    async def _load_team_for_update(self, cur, team_id: int) -> tuple[int, Message, int] | None:
        await cur.execute(
            "SELECT `version`,`payload`,`state` FROM `team_authority` WHERE `team_id`=%s FOR UPDATE",
            (team_id,),
        )
        row = await cur.fetchone()
        if not row:
            return None
        data = self.protocol.parse("teampb.TeamAuthorityData", _to_bytes(row[1]))
        return int(row[0]), data, int(row[2])

    async def _save_team_tx(self, cur, team_id: int, version: int, data: Message, state: int, idle_expires_ms: int) -> None:
        raw = data.SerializeToString(deterministic=True)
        await cur.execute(
            "INSERT INTO `team_authority`(`team_id`,`version`,`payload`,`state`,`idle_expires_ms`) "
            "VALUES (%s,%s,UNHEX(%s),%s,%s) "
            "ON DUPLICATE KEY UPDATE `version`=VALUES(`version`),`payload`=VALUES(`payload`),"
            "`state`=VALUES(`state`),`idle_expires_ms`=VALUES(`idle_expires_ms`)",
            (team_id, version, _hex(raw), state, idle_expires_ms),
        )

    async def _get_membership_tx(self, cur, player_id: int, *, for_update: bool = False) -> tuple[int, int]:
        suffix = " FOR UPDATE" if for_update else ""
        await cur.execute(f"SELECT `team_id`,`epoch` FROM `team_membership` WHERE `player_id`=%s{suffix}", (player_id,))
        row = await cur.fetchone()
        return (int(row[0]), int(row[1])) if row else (0, 0)

    def _team_locked(self, rec: Message, now: int) -> bool:
        return is_team_locked(rec, now)

    async def _cancel_queued_team_launch_tx(self, cur, team_id: int) -> None:
        await cur.execute(
            "SELECT `actor_id`,`request_high`,`request_low` FROM `team_launch` WHERE `team_id`=%s AND `state`=%s FOR UPDATE",
            (team_id, TEAM_LAUNCH_QUEUED),
        )
        rows = await cur.fetchall()
        for a, h, l in rows:
            await cur.execute(
                "UPDATE `team_launch` SET `state`=%s WHERE `actor_id`=%s AND `request_high`=%s AND `request_low`=%s",
                (TEAM_LAUNCH_CLOSED, int(a), int(h), int(l)),
            )
            await cur.execute(
                "UPDATE `team_launch_role` SET `state`=%s WHERE `actor_id`=%s AND `request_high`=%s AND `request_low`=%s",
                (TEAM_LAUNCH_CLOSED, int(a), int(h), int(l)),
            )
        await cur.execute(
            "UPDATE `match_authority_ticket` SET `state`=%s WHERE `team_id`=%s AND `state`=%s",
            (TICKET_STATE_DONE, team_id, TICKET_STATE_QUEUED),
        )

    async def _run_team_action(
        self, caller: CallerIdentity, request_id: str, method: int, arguments: tuple, work
    ) -> TeamMutationOutcome:
        """同一个 ``request_id`` 只办一次：重试回第一次的结果，换了操作或参数的拒绝。被业务拒绝的整笔回滚，不留收据。

        ``arguments`` 只放客户端请求里的参数；所在区这种按当时在线状态查出来的，重试时可能变，不算换了参数。
        """
        if not is_valid_uuid(request_id):
            return await self._run_tx(work)
        key = (caller.player_id, *uuid_to_pair(request_id))
        original = (method, repr(arguments).encode(), caller.account, caller.owner_revision)
        where = "`actor_id`=%s AND `request_high`=%s AND `request_low`=%s"

        async def once(cur) -> TeamMutationOutcome:
            # 先占住收据行再办：同时到的两份同一请求，后一份等前一份提交，读到它的结果
            await cur.execute(
                "INSERT IGNORE INTO `team_action_receipt`(`actor_id`,`request_high`,`request_low`,`method`,`payload`,"
                "`owner_account`,`owner_revision`,`result`,`created_ms`) VALUES (%s,%s,%s,%s,UNHEX(%s),%s,%s,UNHEX(''),%s)",
                (*key, method, _hex(original[1]), caller.account, caller.owner_revision, await self._db_now(cur)),
            )
            await cur.execute(
                f"SELECT `method`,`payload`,`owner_account`,`owner_revision`,`result` FROM `team_action_receipt` "
                f"WHERE {where} FOR UPDATE", key,
            )
            row = await cur.fetchone()
            if (int(row[0]), _to_bytes(row[1]), _to_str(row[2]), int(row[3])) != original:
                raise TeamBusinessError(ERR_INVALID_PARAMETER)
            if recorded := _to_bytes(row[4]):
                return _load_team_outcome(self.protocol, recorded)
            outcome = await work(cur)
            await cur.execute(
                f"UPDATE `team_action_receipt` SET `result`=UNHEX(%s) WHERE {where}", (_hex(_dump_team_outcome(outcome)), *key)
            )
            return outcome

        return await self._run_tx(once)

    async def create_team(self, caller: CallerIdentity, zone_id: int, request_id: str) -> TeamMutationOutcome:
        team_id = await self.next_id()

        async def work(cur) -> TeamMutationOutcome:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            cur_tid, _ = await self._get_membership_tx(cur, caller.player_id, for_update=True)
            if cur_tid != 0:
                raise TeamBusinessError(ERR_TEAM_MEMBER_IN_TEAM)
            now = await self._db_now(cur)
            data = self.protocol.message("teampb.TeamAuthorityData")
            rec = data.record
            rec.team_id = team_id
            rec.leader_id = caller.player_id
            rec.zone_id = zone_id
            rec.created_at_ms = now
            rec.next_join_seq = 2
            rec.members.add(player_id=caller.player_id, zone_id=zone_id, joined_at_ms=now, join_seq=1)
            data.members.add(player_id=caller.player_id, owner_account=caller.account, owner_revision=caller.owner_revision)
            await self._save_team_tx(cur, team_id, 1, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
            epoch = await self._bump_membership_tx(cur, caller.player_id, team_id)
            return TeamMutationOutcome(
                team_id=team_id, version=1, record=rec, epochs={caller.player_id: epoch},
                reason=1, actor_id=caller.player_id, now_ms=now, joined=(caller.player_id,),
            )

        return await self._run_team_action(caller, request_id, 1, (), work)

    async def get_my_team(
        self, player_id: int, *, match_request_id: str = "", caller: CallerIdentity | None = None
    ) -> TeamSnapshotResult:
        if caller is not None:
            await self.verify_original_owner(caller.player_id, caller.account, caller.owner_revision)
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                now = await self._db_now(cur)
                team_id, epoch = await self._get_membership_tx(cur, player_id)
                version = idle_expires_ms = 0
                record = None
                if team_id:
                    await cur.execute(
                        "SELECT `version`,`payload`,`state`,`idle_expires_ms` FROM `team_authority` WHERE `team_id`=%s",
                        (team_id,),
                    )
                    row = await cur.fetchone()
                    if row and int(row[2]) == TEAM_STATE_ACTIVE:
                        version, idle_expires_ms = int(row[0]), int(row[3])
                        record = self.protocol.parse("teampb.TeamAuthorityData", _to_bytes(row[1])).record
                    else:
                        team_id = 0
                l_state = l_bid = l_mode = l_cfg = l_target = l_enq = 0
                if match_request_id and is_valid_uuid(match_request_id):
                    h, l = uuid_to_pair(match_request_id)
                    await cur.execute(
                        "SELECT `state`,`battle_id`,`mode`,`config_id`,`target_size`,`enqueued_ms`,"
                        "`owner_account`,`owner_revision` FROM `team_launch` "
                        "WHERE `actor_id`=%s AND `request_high`=%s AND `request_low`=%s",
                        (player_id, h, l),
                    )
                    lr = await cur.fetchone()
                    if lr:
                        if caller is not None and (
                            _to_str(lr[6]) != caller.account or int(lr[7]) != caller.owner_revision
                        ):
                            l_state = 6
                        else:
                            l_state, l_bid, l_mode, l_cfg, l_target, l_enq = (
                                int(lr[0]), int(lr[1]), int(lr[2]), int(lr[3]), int(lr[4]), int(lr[5])
                            )
                            if l_bid and (formation := await self._read_formation(cur, l_bid)) is not None:
                                l_state = int(formation.state)
                elif team_id:
                    await cur.execute(
                        "SELECT `mode`,`config_id`,`target_size`,`enqueued_ms` FROM `team_launch` "
                        "WHERE `team_id`=%s AND `state`=%s ORDER BY `enqueued_ms` LIMIT 1",
                        (team_id, TEAM_LAUNCH_QUEUED),
                    )
                    lr = await cur.fetchone()
                    if lr:
                        l_state = TEAM_LAUNCH_QUEUED
                        l_mode, l_cfg, l_target, l_enq = int(lr[0]), int(lr[1]), int(lr[2]), int(lr[3])
                return TeamSnapshotResult(
                    team_id=team_id, membership_epoch=epoch, version=version, record=record, now_ms=now,
                    launch_state=l_state, launch_battle_id=l_bid, launch_mode=l_mode,
                    launch_config_id=l_cfg, launch_target_size=l_target, launch_enqueued_ms=l_enq,
                    idle_expires_ms=idle_expires_ms,
                )

    async def read_membership(
        self, player_id: int, *, owner_revision: int = 0
    ) -> tuple[int, int, int, Message | None]:
        await self.verify_original_owner(player_id, "", owner_revision, check_freeze=True)
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                team_id, epoch = await self._get_membership_tx(cur, player_id)
                if team_id == 0:
                    return 0, epoch, 0, None
                await cur.execute(
                    "SELECT `version`,`payload`,`state` FROM `team_authority` WHERE `team_id`=%s",
                    (team_id,),
                )
                row = await cur.fetchone()
                if not row or int(row[2]) != TEAM_STATE_ACTIVE:
                    return 0, epoch, 0, None
                data = self.protocol.parse("teampb.TeamAuthorityData", _to_bytes(row[1]))
                return team_id, epoch, int(row[0]), data.record

    async def apply_join_team(
        self, caller: CallerIdentity, target_player_id: int, zone_id: int, request_id: str, *, allow_cross_zone: bool
    ) -> TeamMutationOutcome:
        if target_player_id == 0 or target_player_id == caller.player_id:
            raise TeamBusinessError(ERR_TEAM_PLAYER_ID)

        async def work(cur) -> TeamMutationOutcome:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            my_tid, _ = await self._get_membership_tx(cur, caller.player_id, for_update=True)
            if my_tid != 0:
                raise TeamBusinessError(ERR_TEAM_MEMBER_IN_TEAM)
            target_tid, _ = await self._get_membership_tx(cur, target_player_id)
            if target_tid == 0:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            loaded = await self._load_team_for_update(cur, target_tid)
            if loaded is None or loaded[2] != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            version, data, _ = loaded
            rec = data.record
            now = await self._db_now(cur)
            if not allow_cross_zone and rec.zone_id and zone_id and int(rec.zone_id) != zone_id:
                raise TeamBusinessError(ERR_TEAM_CROSS_ZONE_DENIED)
            if len(rec.members) >= MAX_TEAM_SIZE:
                raise TeamBusinessError(ERR_TEAM_MEMBERS_FULL)
            keep_apps = [a for a in rec.applications if int(a.expire_at_ms) > now]
            del rec.applications[:]
            rec.applications.extend(keep_apps)
            if len(rec.applications) >= MAX_APPLICATIONS_PER_TEAM and not any(
                int(a.player_id) == caller.player_id for a in rec.applications
            ):
                raise TeamBusinessError(ERR_TEAM_INVITE_LIMIT)
            expire_at = now + APPLICATION_TTL_MS
            existing = next((a for a in rec.applications if int(a.player_id) == caller.player_id), None)
            if existing is not None:
                existing.applied_at_ms = now
                existing.expire_at_ms = expire_at
            else:
                rec.applications.add(player_id=caller.player_id, zone_id=zone_id, applied_at_ms=now, expire_at_ms=expire_at)
            record_application(data, caller)
            await cur.execute(
                "INSERT INTO `team_application_index`(`applicant_id`,`team_id`,`expires_ms`) VALUES (%s,%s,%s) "
                "ON DUPLICATE KEY UPDATE `expires_ms`=VALUES(`expires_ms`)",
                (caller.player_id, target_tid, expire_at),
            )
            version += 1
            await self._save_team_tx(cur, target_tid, version, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
            mids = [int(m.player_id) for m in rec.members]
            return TeamMutationOutcome(
                team_id=target_tid, version=version, record=rec,
                epochs=await self._epochs_tx(cur, mids + [caller.player_id]),
                reason=8, actor_id=caller.player_id, now_ms=now, kept=tuple(mids),
            )

        return await self._run_team_action(caller, request_id, 2, (target_player_id,), work)

    async def handle_application(
        self, caller: CallerIdentity, applicant_id: int, approve: bool, expected_team_id: int, request_id: str
    ) -> TeamMutationOutcome:
        if applicant_id == 0:
            raise TeamBusinessError(ERR_TEAM_PLAYER_ID)

        async def work(cur) -> TeamMutationOutcome:
            if approve:
                await self._check_both_fences_tx(
                    cur, caller, (applicant_id, "", 0), TeamBusinessError(ERR_TEAM_APPLICATION_NOT_FOUND)
                )
            else:
                await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            my_tid, _ = await self._get_membership_tx(cur, caller.player_id, for_update=True)
            if my_tid == 0 or (expected_team_id and my_tid != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            loaded = await self._load_team_for_update(cur, my_tid)
            if loaded is None or loaded[2] != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            version, data, _ = loaded
            rec = data.record
            now = await self._db_now(cur)
            if int(rec.leader_id) != caller.player_id:
                raise TeamBusinessError(ERR_TEAM_NOT_LEADER)
            app = next((a for a in rec.applications if int(a.player_id) == applicant_id and int(a.expire_at_ms) > now), None)
            if app is None:
                raise TeamBusinessError(ERR_TEAM_APPLICATION_NOT_FOUND)
            if not approve:
                keep = [a for a in rec.applications if int(a.player_id) != applicant_id]
                del rec.applications[:]
                rec.applications.extend(keep)
                await cur.execute("DELETE FROM `team_application_index` WHERE `applicant_id`=%s AND `team_id`=%s", (applicant_id, my_tid))
                version += 1
                await self._save_team_tx(cur, my_tid, version, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
                mids = [int(m.player_id) for m in rec.members]
                return TeamMutationOutcome(
                    team_id=my_tid, version=version, record=rec, epochs=await self._epochs_tx(cur, mids),
                    reason=8, actor_id=caller.player_id, now_ms=now, kept=tuple(mids), rejected_applicant=applicant_id,
                )
            if self._team_locked(rec, now):
                raise TeamBusinessError(ERR_TEAM_IN_MATCH)
            if len(rec.members) >= MAX_TEAM_SIZE:
                raise TeamBusinessError(ERR_TEAM_MEMBERS_FULL)
            app_tid, _ = await self._get_membership_tx(cur, applicant_id, for_update=True)
            if app_tid != 0:
                raise TeamBusinessError(ERR_TEAM_MEMBER_IN_TEAM)
            await self._cancel_queued_team_launch_tx(cur, my_tid)
            for m in rec.members:
                m.ranked_preset_confirmed = False
            kept = [int(m.player_id) for m in rec.members]
            seq = int(rec.next_join_seq) or (len(rec.members) + 1)
            rec.next_join_seq = seq + 1
            rec.members.add(player_id=applicant_id, zone_id=int(app.zone_id), joined_at_ms=now, join_seq=seq)
            data.members.extend(take_application(data, applicant_id))
            keep = [a for a in rec.applications if int(a.player_id) != applicant_id]
            del rec.applications[:]
            rec.applications.extend(keep)
            await cur.execute("DELETE FROM `team_application_index` WHERE `applicant_id`=%s AND `team_id`=%s", (applicant_id, my_tid))
            await self._bump_membership_tx(cur, applicant_id, my_tid)
            version += 1
            await self._save_team_tx(cur, my_tid, version, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
            return TeamMutationOutcome(
                team_id=my_tid, version=version, record=rec, epochs=await self._epochs_tx(cur, kept + [applicant_id]),
                reason=2, actor_id=applicant_id, now_ms=now, joined=(applicant_id,), kept=tuple(kept),
            )

        return await self._run_team_action(caller, request_id, 3, (applicant_id, approve, expected_team_id), work)

    async def invite_to_team(
        self,
        caller: CallerIdentity,
        target_player_id: int,
        target_zone_id: int,
        expected_team_id: int,
        request_id: str,
        *,
        allow_cross_zone: bool,
    ) -> TeamMutationOutcome:
        if target_player_id == 0 or target_player_id == caller.player_id:
            raise TeamBusinessError(ERR_TEAM_PLAYER_ID)

        async def work(cur) -> TeamMutationOutcome:
            await self._check_both_fences_tx(
                cur, caller, (target_player_id, "", 0), TeamBusinessError(ERR_TEAM_PLAYER_NOT_FOUND)
            )
            my_tid, _ = await self._get_membership_tx(cur, caller.player_id, for_update=True)
            if my_tid == 0 or (expected_team_id and my_tid != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            loaded = await self._load_team_for_update(cur, my_tid)
            if loaded is None or loaded[2] != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            version, data, _ = loaded
            rec = data.record
            now = await self._db_now(cur)
            target_tid, _ = await self._get_membership_tx(cur, target_player_id)
            await cur.execute(
                "SELECT COUNT(*) FROM `team_invite_index` WHERE `invitee_id`=%s AND `expires_ms`>%s AND `team_id`<>%s",
                (target_player_id, now, my_tid),
            )
            other_active_invites = int((await cur.fetchone())[0])
            expire_at, expired_apps, expired_invs = apply_invite_to_team_rule(
                rec,
                caller_id=caller.player_id,
                target_player_id=target_player_id,
                target_zone_id=target_zone_id,
                target_in_team=target_tid != 0,
                allow_cross_zone=allow_cross_zone,
                other_team_active_invite_count=other_active_invites,
                now=now,
            )
            for pid in expired_apps:
                await cur.execute(
                    "DELETE FROM `team_application_index` WHERE `applicant_id`=%s AND `team_id`=%s",
                    (pid, my_tid),
                )
            for pid in expired_invs:
                await cur.execute(
                    "DELETE FROM `team_invite_index` WHERE `invitee_id`=%s AND `team_id`=%s",
                    (pid, my_tid),
                )
            await cur.execute(
                "INSERT INTO `team_invite_index`(`invitee_id`,`team_id`,`expires_ms`) VALUES (%s,%s,%s) "
                "ON DUPLICATE KEY UPDATE `expires_ms`=VALUES(`expires_ms`)",
                (target_player_id, my_tid, expire_at),
            )
            version += 1
            await self._save_team_tx(cur, my_tid, version, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
            mids = [int(m.player_id) for m in rec.members]
            return TeamMutationOutcome(
                team_id=my_tid, version=version, record=rec, epochs=await self._epochs_tx(cur, mids),
                reason=9, actor_id=caller.player_id, now_ms=now, kept=tuple(mids), invited_player=target_player_id,
            )

        return await self._run_team_action(caller, request_id, 4, (target_player_id, expected_team_id), work)

    async def respond_invite(
        self, caller: CallerIdentity, team_id: int, accept: bool, zone_id: int, request_id: str
    ) -> TeamMutationOutcome:
        if team_id == 0:
            raise TeamBusinessError(ERR_TEAM_INVITE_NOT_FOUND)

        async def work(cur) -> TeamMutationOutcome:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            loaded = await self._load_team_for_update(cur, team_id)
            if loaded is None or loaded[2] != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_INVITE_NOT_FOUND)
            version, data, _ = loaded
            rec = data.record
            now = await self._db_now(cur)
            inv = next((i for i in rec.invites if int(i.invitee_id) == caller.player_id and int(i.expire_at_ms) > now), None)
            if inv is None:
                raise TeamBusinessError(ERR_TEAM_INVITE_NOT_FOUND)
            keep = [i for i in rec.invites if int(i.invitee_id) != caller.player_id]
            del rec.invites[:]
            rec.invites.extend(keep)
            await cur.execute("DELETE FROM `team_invite_index` WHERE `invitee_id`=%s AND `team_id`=%s", (caller.player_id, team_id))
            if not accept:
                version += 1
                await self._save_team_tx(cur, team_id, version, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
                mids = [int(m.player_id) for m in rec.members]
                return TeamMutationOutcome(
                    team_id=team_id, version=version, record=rec, epochs=await self._epochs_tx(cur, mids + [caller.player_id]),
                    reason=9, actor_id=caller.player_id, now_ms=now, kept=tuple(mids),
                )
            if self._team_locked(rec, now):
                raise TeamBusinessError(ERR_TEAM_IN_MATCH)
            my_tid, _ = await self._get_membership_tx(cur, caller.player_id, for_update=True)
            if my_tid != 0:
                raise TeamBusinessError(ERR_TEAM_MEMBER_IN_TEAM)
            if len(rec.members) >= MAX_TEAM_SIZE:
                raise TeamBusinessError(ERR_TEAM_MEMBERS_FULL)
            await self._cancel_queued_team_launch_tx(cur, team_id)
            for m in rec.members:
                m.ranked_preset_confirmed = False
            kept = [int(m.player_id) for m in rec.members]
            seq = int(rec.next_join_seq) or (len(rec.members) + 1)
            rec.next_join_seq = seq + 1
            rec.members.add(player_id=caller.player_id, zone_id=zone_id, joined_at_ms=now, join_seq=seq)
            data.members.add(player_id=caller.player_id, owner_account=caller.account, owner_revision=caller.owner_revision)
            await self._bump_membership_tx(cur, caller.player_id, team_id)
            version += 1
            await self._save_team_tx(cur, team_id, version, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
            return TeamMutationOutcome(
                team_id=team_id, version=version, record=rec, epochs=await self._epochs_tx(cur, kept + [caller.player_id]),
                reason=2, actor_id=caller.player_id, now_ms=now, joined=(caller.player_id,), kept=tuple(kept),
            )

        return await self._run_team_action(caller, request_id, 5, (team_id, accept), work)

    async def list_my_invites(self, player_id: int) -> tuple[list[IncomingInviteInfo], int]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                now = await self._db_now(cur)
                await cur.execute(
                    "SELECT `team_id`,`expires_ms` FROM `team_invite_index` "
                    "WHERE `invitee_id`=%s AND `expires_ms`>%s ORDER BY `expires_ms`,`team_id`",
                    (player_id, now),
                )
                rows = await cur.fetchall()
                out: list[IncomingInviteInfo] = []
                for tid, _ in rows:
                    await cur.execute(
                        "SELECT `payload`,`state` FROM `team_authority` WHERE `team_id`=%s",
                        (int(tid),),
                    )
                    tr = await cur.fetchone()
                    if not tr or int(tr[1]) != TEAM_STATE_ACTIVE:
                        continue
                    rec = self.protocol.parse("teampb.TeamAuthorityData", _to_bytes(tr[0])).record
                    inv = next((i for i in rec.invites if int(i.invitee_id) == player_id and int(i.expire_at_ms) > now), None)
                    if inv is not None:
                        out.append(
                            IncomingInviteInfo(
                                team_id=int(tid), inviter_id=int(inv.inviter_id), leader_id=int(rec.leader_id),
                                member_count=len(rec.members), zone_id=int(rec.zone_id), expire_at_ms=int(inv.expire_at_ms),
                            )
                        )
                return out, now

    async def leave_team(self, caller: CallerIdentity, expected_team_id: int, request_id: str) -> TeamMutationOutcome:
        async def work(cur) -> TeamMutationOutcome:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            my_tid, my_epoch = await self._get_membership_tx(cur, caller.player_id, for_update=True)
            now = await self._db_now(cur)
            if my_tid == 0:
                return TeamMutationOutcome(
                    team_id=0, version=0, record=None, epochs={caller.player_id: my_epoch},
                    reason=3, actor_id=caller.player_id, now_ms=now,
                )
            if expected_team_id and my_tid != expected_team_id:
                loaded = await self._load_team_for_update(cur, my_tid)
                return TeamMutationOutcome(
                    team_id=my_tid, version=loaded[0] if loaded else 0,
                    record=loaded[1].record if loaded else None, epochs={caller.player_id: my_epoch},
                    reason=0, actor_id=caller.player_id, now_ms=now,
                )
            loaded = await self._load_team_for_update(cur, my_tid)
            if loaded is None or loaded[2] != TEAM_STATE_ACTIVE:
                ep = await self._bump_membership_tx(cur, caller.player_id, 0)
                return TeamMutationOutcome(
                    team_id=0, version=0, record=None, epochs={caller.player_id: ep},
                    reason=3, actor_id=caller.player_id, now_ms=now, left=(caller.player_id,),
                )
            version, data, _ = loaded
            rec = data.record
            if self._team_locked(rec, now):
                raise TeamBusinessError(ERR_TEAM_IN_MATCH)
            await self._cancel_queued_team_launch_tx(cur, my_tid)
            remaining = [m for m in rec.members if int(m.player_id) != caller.player_id]
            await self._bump_membership_tx(cur, caller.player_id, 0)
            version += 1
            if not remaining:
                del rec.members[:]
                await self._save_team_tx(cur, my_tid, version, data, TEAM_STATE_DISBANDED, now)
                return TeamMutationOutcome(
                    team_id=my_tid, version=version, record=None,
                    epochs=await self._epochs_tx(cur, [caller.player_id]),
                    reason=7, actor_id=caller.player_id, now_ms=now, left=(caller.player_id,),
                )
            remaining.sort(key=lambda m: (int(m.join_seq), int(m.player_id)))
            for m in remaining:
                m.ranked_preset_confirmed = False
            del rec.members[:]
            rec.members.extend(remaining)
            leader_changed = False
            if int(rec.leader_id) == caller.player_id:
                rec.leader_id = int(remaining[0].player_id)
                leader_changed = True
            await self._save_team_tx(cur, my_tid, version, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
            kept = [int(m.player_id) for m in rec.members]
            return TeamMutationOutcome(
                team_id=my_tid, version=version, record=rec,
                epochs=await self._epochs_tx(cur, kept + [caller.player_id]),
                reason=3, actor_id=caller.player_id, now_ms=now,
                kept=tuple(kept), left=(caller.player_id,), leader_changed=leader_changed,
            )

        return await self._run_team_action(caller, request_id, 6, (expected_team_id,), work)

    async def kick_member(
        self, caller: CallerIdentity, target_player_id: int, expected_team_id: int, request_id: str
    ) -> TeamMutationOutcome:
        if target_player_id == 0:
            raise TeamBusinessError(ERR_TEAM_PLAYER_ID)

        async def work(cur) -> TeamMutationOutcome:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            my_tid, _ = await self._get_membership_tx(cur, caller.player_id, for_update=True)
            if my_tid == 0 or (expected_team_id and my_tid != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            loaded = await self._load_team_for_update(cur, my_tid)
            if loaded is None or loaded[2] != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            version, data, _ = loaded
            rec = data.record
            now = await self._db_now(cur)
            kept = apply_kick_member_rule(
                rec,
                caller_id=caller.player_id,
                target_player_id=target_player_id,
                now=now,
            )
            await self._cancel_queued_team_launch_tx(cur, my_tid)
            await self._bump_membership_tx(cur, target_player_id, 0)
            version += 1
            await self._save_team_tx(cur, my_tid, version, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
            return TeamMutationOutcome(
                team_id=my_tid, version=version, record=rec,
                epochs=await self._epochs_tx(cur, kept + [target_player_id]),
                reason=4, actor_id=caller.player_id, now_ms=now, kept=tuple(kept), left=(target_player_id,),
            )

        return await self._run_team_action(caller, request_id, 7, (target_player_id, expected_team_id), work)

    async def transfer_leader(
        self, caller: CallerIdentity, target_player_id: int, expected_team_id: int, request_id: str
    ) -> TeamMutationOutcome:
        if target_player_id == 0:
            raise TeamBusinessError(ERR_TEAM_PLAYER_ID)
        if target_player_id == caller.player_id:
            raise TeamBusinessError(ERR_TEAM_APPOINT_SELF)

        async def work(cur) -> TeamMutationOutcome:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            my_tid, _ = await self._get_membership_tx(cur, caller.player_id, for_update=True)
            if my_tid == 0 or (expected_team_id and my_tid != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            loaded = await self._load_team_for_update(cur, my_tid)
            if loaded is None or loaded[2] != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            version, data, _ = loaded
            rec = data.record
            now = await self._db_now(cur)
            if int(rec.leader_id) != caller.player_id:
                raise TeamBusinessError(ERR_TEAM_APPOINT_NOT_LEADER)
            if not any(int(m.player_id) == target_player_id for m in rec.members):
                raise TeamBusinessError(ERR_TEAM_MEMBER_NOT_IN_TEAM)
            rec.leader_id = target_player_id
            version += 1
            await self._save_team_tx(cur, my_tid, version, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
            mids = [int(m.player_id) for m in rec.members]
            return TeamMutationOutcome(
                team_id=my_tid, version=version, record=rec, epochs=await self._epochs_tx(cur, mids),
                reason=5, actor_id=target_player_id, now_ms=now, kept=tuple(mids), leader_changed=True,
            )

        return await self._run_team_action(caller, request_id, 8, (target_player_id, expected_team_id), work)

    async def disband_team(
        self, caller: CallerIdentity, expected_team_id: int, request_id: str
    ) -> TeamMutationOutcome:
        async def work(cur) -> TeamMutationOutcome:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            my_tid, _ = await self._get_membership_tx(cur, caller.player_id, for_update=True)
            if my_tid == 0 or (expected_team_id and my_tid != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            loaded = await self._load_team_for_update(cur, my_tid)
            if loaded is None or loaded[2] != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            version, data, _ = loaded
            rec = data.record
            now = await self._db_now(cur)
            if int(rec.leader_id) != caller.player_id:
                raise TeamBusinessError(ERR_TEAM_DISBAND_NOT_LEADER)
            if self._team_locked(rec, now):
                raise TeamBusinessError(ERR_TEAM_IN_MATCH)
            return await self._disband_tx(cur, my_tid, version, data, now, actor_id=caller.player_id)

        return await self._run_team_action(caller, request_id, 9, (expected_team_id,), work)

    async def _disband_tx(
        self, cur, team_id: int, version: int, data: Message, now: int, *, actor_id: int
    ) -> TeamMutationOutcome:
        rec = data.record
        await self._cancel_queued_team_launch_tx(cur, team_id)
        mids = [int(m.player_id) for m in rec.members]
        revoked = [int(i.invitee_id) for i in rec.invites]
        for pid in sorted(mids):
            await self._bump_membership_tx(cur, pid, 0)
        await cur.execute("DELETE FROM `team_invite_index` WHERE `team_id`=%s", (team_id,))
        await cur.execute("DELETE FROM `team_application_index` WHERE `team_id`=%s", (team_id,))
        del rec.members[:]
        del rec.invites[:]
        del rec.applications[:]
        await self._save_team_tx(cur, team_id, version + 1, data, TEAM_STATE_DISBANDED, now)
        return TeamMutationOutcome(
            team_id=team_id, version=version + 1, record=None, epochs=await self._epochs_tx(cur, mids),
            reason=7, actor_id=actor_id, now_ms=now, left=tuple(mids), revoked_invitees=tuple(revoked),
        )

    async def touch_team(self, team_id: int) -> None:
        async def work(cur) -> None:
            now = await self._db_now(cur)
            await cur.execute(
                "UPDATE `team_authority` SET `idle_expires_ms`=%s "
                "WHERE `team_id`=%s AND `state`=%s AND `idle_expires_ms`>%s",
                (now + TEAM_IDLE_TTL_MS, team_id, TEAM_STATE_ACTIVE, now),
            )

        await self._run_tx(work)

    async def idle_teams(self, after: tuple[int, int], limit: int) -> list[tuple[int, int]]:
        expiry, team_id = after
        mine, shards = await self.owned_rows(TEAM_IDLE, "`team_id`")
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `idle_expires_ms`,`team_id` FROM `team_authority` WHERE `state`=%s AND `idle_expires_ms`<=%s "
                    f"AND (`idle_expires_ms`>%s OR (`idle_expires_ms`=%s AND `team_id`>%s)) AND {mine} "
                    "ORDER BY `idle_expires_ms`,`team_id` LIMIT %s",
                    (TEAM_STATE_ACTIVE, await self._db_now(cur), expiry, expiry, team_id, *shards, limit),
                )
                return [(int(row[0]), int(row[1])) for row in await cur.fetchall()]

    async def expire_idle_team(self, team_id: int) -> TeamMutationOutcome | None:
        async def work(cur) -> TeamMutationOutcome | None:
            # 锁住以后再看一遍：刚被人用过、解散过、正在开战的都不动
            loaded = await self._load_team_for_update(cur, team_id)
            if loaded is None or loaded[2] != TEAM_STATE_ACTIVE or loaded[1].record.match_lock_token:
                return None
            await cur.execute("SELECT `idle_expires_ms` FROM `team_authority` WHERE `team_id`=%s", (team_id,))
            idle_expires_ms, now = int((await cur.fetchone())[0]), await self._db_now(cur)
            if idle_expires_ms > now:
                return None
            return await self._disband_tx(cur, team_id, loaded[0], loaded[1], now, actor_id=0)

        return await self._run_tx(work)

    async def confirm_ranked_preset(
        self,
        caller: CallerIdentity,
        expected_team_id: int,
        char_preset: int,
        pet_preset: int,
        rule_version: int,
        request_id: str,
    ) -> TeamMutationOutcome:
        async def work(cur) -> TeamMutationOutcome:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            my_tid, _ = await self._get_membership_tx(cur, caller.player_id, for_update=True)
            if my_tid == 0 or (expected_team_id and my_tid != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            loaded = await self._load_team_for_update(cur, my_tid)
            if loaded is None or loaded[2] != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            version, data, _ = loaded
            rec = data.record
            now = await self._db_now(cur)
            changed = apply_confirm_ranked_preset_rule(
                rec,
                caller_id=caller.player_id,
                char_preset=char_preset,
                pet_preset=pet_preset,
                rule_version=rule_version,
                now=now,
            )
            if changed:
                version += 1
                await self._save_team_tx(cur, my_tid, version, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
            mids = [int(m.player_id) for m in rec.members]
            return TeamMutationOutcome(
                team_id=my_tid, version=version, record=rec, epochs=await self._epochs_tx(cur, mids),
                reason=17, actor_id=caller.player_id, now_ms=now, kept=tuple(mids),
            )

        return await self._run_team_action(
            caller, request_id, 10, (expected_team_id, char_preset, pet_preset, rule_version), work
        )

    async def set_team_formation(
        self,
        caller: CallerIdentity,
        expected_team_id: int,
        formation: int,
        request_id: str,
    ) -> TeamMutationOutcome:
        if formation not in VALID_TEAM_FOLLOW_FORMATIONS:
            raise TeamBusinessError(ERR_INVALID_PARAMETER)

        async def work(cur) -> TeamMutationOutcome:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            my_tid, _ = await self._get_membership_tx(cur, caller.player_id, for_update=True)
            if my_tid == 0 or (expected_team_id and my_tid != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            loaded = await self._load_team_for_update(cur, my_tid)
            if loaded is None or loaded[2] != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            version, data, _ = loaded
            rec = data.record
            now = await self._db_now(cur)
            if int(rec.leader_id) != caller.player_id:
                raise TeamBusinessError(ERR_TEAM_NOT_LEADER)
            if self._team_locked(rec, now):
                raise TeamBusinessError(ERR_TEAM_IN_MATCH)
            changed = int(rec.follow_formation) != formation
            if changed:
                rec.follow_formation = formation
                version += 1
                await self._save_team_tx(cur, my_tid, version, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
            mids = [int(m.player_id) for m in rec.members]
            return TeamMutationOutcome(
                team_id=my_tid, version=version, record=rec, epochs=await self._epochs_tx(cur, mids),
                reason=18 if changed else 0, actor_id=caller.player_id, now_ms=now,
                kept=tuple(mids), formation_changed=changed,
            )

        return await self._run_team_action(caller, request_id, 11, (expected_team_id, formation), work)

    async def recall_team_members(
        self,
        caller: CallerIdentity,
        expected_team_id: int,
        request_id: str,
    ) -> TeamMutationOutcome:
        async def work(cur) -> TeamMutationOutcome:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            my_tid, _ = await self._get_membership_tx(cur, caller.player_id, for_update=True)
            if my_tid == 0 or (expected_team_id and my_tid != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            loaded = await self._load_team_for_update(cur, my_tid)
            if loaded is None or loaded[2] != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            version, data, _ = loaded
            rec = data.record
            now = await self._db_now(cur)
            if int(rec.leader_id) != caller.player_id:
                raise TeamBusinessError(ERR_TEAM_NOT_LEADER)
            last_recall = int(rec.last_recall_at_ms)
            if last_recall > 0 and now < last_recall + RECALL_COOLDOWN_MS:
                raise TeamBusinessError(ERR_RATE_LIMIT_EXCEEDED)
            rec.last_recall_at_ms = now
            version += 1
            await self._save_team_tx(cur, my_tid, version, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
            mids = [int(m.player_id) for m in rec.members]
            recipients = tuple(pid for pid in mids if pid != caller.player_id)
            return TeamMutationOutcome(
                team_id=my_tid, version=version, record=rec, epochs=await self._epochs_tx(cur, mids),
                reason=0, actor_id=caller.player_id, now_ms=now,
                kept=tuple(mids), recall_recipients=recipients,
            )

        return await self._run_team_action(caller, request_id, 12, (expected_team_id,), work)

    async def _lock_ticket_tx(self, cur, player_id: int) -> Message:
        """锁住这名玩家的票据行并返回。没有行就先插一条空占位（state=0，不算占用）。

        READ COMMITTED 下 FOR UPDATE 锁不住不存在的行：两笔开局事务会同时读到「没票」，把同一个人开进两局。
        一次要锁多人时按 player_id 升序锁，避免互相等锁。
        """
        await cur.execute("INSERT IGNORE INTO `match_authority_ticket`(`player_id`) VALUES (%s)", (player_id,))
        await cur.execute(
            f"SELECT {_TICKET_COLS} FROM `match_authority_ticket` WHERE `player_id`=%s FOR UPDATE", (player_id,)
        )
        return self._scan_ticket(await cur.fetchone())

    async def _insert_ticket_tx(self, cur, tk: Message) -> None:
        await cur.execute(
            f"REPLACE INTO `match_authority_ticket`({_TICKET_COLS}) VALUES "
            "(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,UNHEX(%s),%s,%s,%s,%s,%s,UNHEX(%s))",
            (
                int(tk.player_id), tk.ticket, tk.request_id, int(tk.mode), int(tk.config_id), int(tk.team_size),
                int(tk.state), int(tk.enqueued_ms), int(tk.not_before_ms), int(tk.zone_id), int(tk.rating_centi),
                int(tk.formation_id), int(tk.team_id), _hex(bytes(tk.network_profile)), int(tk.expires_ms),
                int(tk.selected_region), tk.owner_account, int(tk.owner_revision), int(tk.pool_region),
                _hex(bytes(tk.ranked_context)),
            ),
        )

    async def _insert_formation_tx(self, cur, f: Message) -> None:
        await cur.execute(
            f"INSERT INTO `match_formation`({_FORMATION_COLS}) VALUES "
            "(%s,%s,%s,%s,%s,%s,%s,%s,%s,UNHEX(%s),UNHEX(%s),%s,%s,%s,UNHEX(%s),%s,UNHEX(%s),%s,%s,%s,%s,%s,%s,UNHEX(%s),%s,"
            "UNHEX(%s),UNHEX(%s),%s,UNHEX(%s),%s,UNHEX(%s))",
            (
                int(f.battle_id), f.operation_id, int(f.state), int(f.physical_region), int(f.target_node_id),
                f.target_instance_id, f.target_endpoint, int(f.mode), int(f.config_id),
                _hex(self._encode_members_blob(f.members)), _hex(bytes(f.create_request)),
                int(f.created_ms), int(f.deadline_ms), int(f.retry_at_ms), _hex(bytes(f.activity_context)),
                int(bool(f.requeue_on_failure)), _hex(self._encode_prepared_blob(f.prepared)),
                int(f.outcome_protocol_version), int(f.preflight_supported_version), f.preflight_instance_id,
                int(f.adopted_outcome_protocol_version), int(bool(f.adopted_outcome_observed)),
                f.release_track, _hex(bytes(f.ranked_context)), int(f.ranked_season_id),
                _hex(bytes(f.tournament_context)), _hex(bytes(f.custom_duel_rules)), int(bool(f.is_wuxing_tower)),
                _hex(bytes(f.jianghu_duel_context)), int(f.trial_vow_mask), _hex(bytes(f.tactical_puzzle_context)),
            ),
        )

    def _scan_team_launch(self, r) -> Message:
        return self.protocol.message(
            "teampb.TeamLaunchRecord",
            actor_id=int(r[0]), request_high=int(r[1]), request_low=int(r[2]), team_id=int(r[3]),
            team_version=int(r[4]), lock_token=_to_str(r[5]), config_id=int(r[6]),
            target_size=int(r[7]), member_count=int(r[8]), state=int(r[9]),
            enqueued_ms=int(r[10]), battle_id=int(r[11]), owner_account=_to_str(r[12]),
            owner_revision=int(r[13]), mode=int(r[14]),
        )

    async def _replay_team_launch_tx(
        self, cur, caller: CallerIdentity, launch: Message, now: int
    ) -> tuple[TeamMutationOutcome, Message | None, Message]:
        """同一个请求号重试整队开战：回第一次的结果，不再开第二局。"""
        if launch.owner_account != caller.account or int(launch.owner_revision) != caller.owner_revision:
            raise OriginalRoleError("team launch original owner mismatch")
        loaded = await self._load_team_for_update(cur, int(launch.team_id))
        rec = loaded[1].record if loaded is not None else None
        mids = [int(m.player_id) for m in rec.members] if rec is not None else [caller.player_id]
        battle_id = int(launch.battle_id)
        formation = await self._read_formation(cur, battle_id) if battle_id else None
        outcome = TeamMutationOutcome(
            team_id=int(launch.team_id), version=loaded[0] if loaded is not None else 0, record=rec,
            epochs=await self._epochs_tx(cur, mids), reason=11 if battle_id else 15,
            actor_id=caller.player_id, now_ms=now, kept=tuple(mids),
        )
        return outcome, formation, launch

    async def start_team_match(
        self,
        caller: CallerIdentity,
        *,
        expected_team_id: int,
        battle_config_id: int,
        mode: int,
        target_team_size: int,
        request_id: str,
        member_zones: dict[int, int],
        immediate_battle_node: tuple[int, str, str, int, str] | None,
        battle_deadline_ms: int,
        queue_ttl_ms: int,
        trial_vow_mask: int = 0,
        ranked_rule_version: int = 0,
    ) -> tuple[TeamMutationOutcome, Message | None, Message]:
        req_uuid = request_id if is_valid_uuid(request_id) else str(uuid.uuid4())
        h, l = uuid_to_pair(req_uuid)
        battle_id_alloc = await self.next_id()

        async def work(cur):
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            now = await self._db_now(cur)
            await cur.execute(
                f"SELECT {_TEAM_LAUNCH_COLS} FROM `team_launch` "
                "WHERE `actor_id`=%s AND `request_high`=%s AND `request_low`=%s",
                (caller.player_id, h, l),
            )
            launched = await cur.fetchone()
            if launched:
                return await self._replay_team_launch_tx(cur, caller, self._scan_team_launch(launched), now)
            my_tid, _ = await self._get_membership_tx(cur, caller.player_id, for_update=True)
            if my_tid == 0 or (expected_team_id and my_tid != expected_team_id):
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            loaded = await self._load_team_for_update(cur, my_tid)
            if loaded is None or loaded[2] != TEAM_STATE_ACTIVE:
                raise TeamBusinessError(ERR_TEAM_NO_TEAM)
            version, data, _ = loaded
            rec = data.record
            if int(rec.leader_id) != caller.player_id:
                raise TeamBusinessError(ERR_TEAM_NOT_LEADER)
            if self._team_locked(rec, now):
                raise TeamBusinessError(ERR_TEAM_IN_MATCH)
            mids = [int(m.player_id) for m in sorted(rec.members, key=lambda x: (int(x.join_seq), int(x.player_id)))]
            if target_team_size < len(mids) or target_team_size > MAX_TEAM_SIZE:
                raise TeamBusinessError(ERR_TEAM_SIZE_EXCEEDED)
            is_immediate = mode == MODE_PVE_TEAM and target_team_size == len(mids)
            if is_immediate and immediate_battle_node is None:
                raise TeamBusinessError(ERR_TEAM_MEMBER_NOT_READY, caller.player_id)

            joined_as = {int(m.player_id): (m.owner_account, int(m.owner_revision)) for m in data.members}
            owners: dict[int, tuple[str, int]] = {}
            fences = await self._lock_fences_tx(cur, mids)
            for pid, fence in fences.items():
                if fence is not None and fence.account:
                    owners[pid] = (fence.account, fence.owner_revision)
                elif pid == caller.player_id:
                    owners[pid] = (caller.account, caller.owner_revision)
                else:
                    owners[pid] = joined_as.get(pid, ("", 0))
            try:
                check_role_fences(
                    fences, [(pid, *owner) for pid, owner in owners.items()], has_directory=self.role_states is not None
                )
            except OriginalRoleError as exc:
                raise TeamBusinessError(ERR_TEAM_MEMBER_NOT_READY, exc.player_id) from None
            for pid, (account, _) in owners.items():
                if not account:
                    logger.warning("match team start refused, ticket owner unknown player_id=%d", pid)
                    raise TeamBusinessError(ERR_TEAM_MEMBER_NOT_READY, pid)
            for pid in sorted(mids):
                if ticket_blocks_player(await self._lock_ticket_tx(cur, pid), now) or await self._occupied_tx(cur, pid, now):
                    raise TeamBusinessError(ERR_TEAM_MEMBER_NOT_READY, pid)

            lock_token = str(uuid.uuid4())
            launch = self.protocol.message(
                "teampb.TeamLaunchRecord",
                actor_id=caller.player_id, request_high=h, request_low=l,
                team_id=my_tid, team_version=version + 1, lock_token=lock_token,
                config_id=battle_config_id, target_size=target_team_size, member_count=len(mids),
                state=TEAM_LAUNCH_FORMING if is_immediate else TEAM_LAUNCH_QUEUED,
                enqueued_ms=now, mode=mode, owner_account=caller.account, owner_revision=caller.owner_revision,
            )
            formation = None
            if is_immediate:
                b_node_id, b_uuid, b_endpoint, b_region, b_track = immediate_battle_node
                op_id = str(uuid.uuid4())
                launch.battle_id = battle_id_alloc
                rec.match_lock_token = lock_token
                rec.match_lock_expire_at_ms = 0
                del rec.match_lock_roster[:]
                rec.match_lock_roster.extend(mids)
                formation = self.protocol.message(
                    "match.MatchFormationRecord",
                    battle_id=battle_id_alloc, operation_id=op_id, state=FORMATION_STATE_PREPARING,
                    physical_region=b_region, target_node_id=b_node_id, target_instance_id=b_uuid,
                    target_endpoint=b_endpoint, mode=mode, config_id=battle_config_id,
                    created_ms=now, deadline_ms=now + battle_deadline_ms, retry_at_ms=now + 60_000,
                    requeue_on_failure=False, release_track=b_track, trial_vow_mask=int(trial_vow_mask),
                )
                for pid in mids:
                    tk_id = f"tk-{battle_id_alloc}-{pid}"
                    formation.members.add(player_id=pid, ticket=tk_id, team_index=0, captain=(pid == caller.player_id))
                    tk = self.protocol.message(
                        "match.MatchAuthorityTicketRecord",
                        player_id=pid, ticket=tk_id, request_id=req_uuid, mode=mode, config_id=battle_config_id,
                        team_size=target_team_size, state=TICKET_STATE_FORMING, enqueued_ms=now,
                        zone_id=member_zones.get(pid, int(rec.zone_id)), formation_id=battle_id_alloc,
                        team_id=my_tid, expires_ms=now + queue_ttl_ms, selected_region=b_region,
                        owner_account=owners[pid][0], owner_revision=owners[pid][1],
                    )
                    await self._insert_ticket_tx(cur, tk)
                await self._insert_formation_tx(cur, formation)
            else:
                queued = [
                    self.protocol.message(
                        "match.MatchAuthorityTicketRecord",
                        player_id=pid, ticket=f"tk-{req_uuid}-{pid}", request_id=req_uuid, mode=mode,
                        config_id=battle_config_id, team_size=target_team_size, state=TICKET_STATE_QUEUED,
                        enqueued_ms=now, zone_id=member_zones.get(pid, int(rec.zone_id)), team_id=my_tid,
                        expires_ms=now + queue_ttl_ms,
                        owner_account=owners[pid][0], owner_revision=owners[pid][1],
                    )
                    for pid in mids
                ]
                await stamp_queue_tickets(self._row_tx(cur), self.protocol, queued, rule_version=ranked_rule_version)
                check_party_rating_gap(mode, queued)
                for tk in queued:
                    await self._insert_ticket_tx(cur, tk)

            await cur.execute(
                "INSERT INTO `team_launch`(`actor_id`,`request_high`,`request_low`,`team_id`,`team_version`,"
                "`lock_token`,`config_id`,`target_size`,`member_count`,`state`,`enqueued_ms`,`not_before_ms`,"
                "`battle_id`,`payload`,`owner_account`,`owner_revision`,`mode`,`pool_region`) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,0,%s,UNHEX(%s),%s,%s,%s,0)",
                (
                    caller.player_id, h, l, my_tid, version + 1, lock_token, battle_config_id,
                    target_team_size, len(mids), int(launch.state), now, int(launch.battle_id), "",
                    caller.account, caller.owner_revision, mode,
                ),
            )
            for pid in mids:
                await cur.execute(
                    "INSERT INTO `team_launch_role`(`actor_id`,`request_high`,`request_low`,`player_id`,`state`) "
                    "VALUES (%s,%s,%s,%s,%s)",
                    (caller.player_id, h, l, pid, int(launch.state)),
                )
            version += 1
            await self._save_team_tx(cur, my_tid, version, data, TEAM_STATE_ACTIVE, now + TEAM_IDLE_TTL_MS)
            outcome = TeamMutationOutcome(
                team_id=my_tid, version=version, record=rec, epochs=await self._epochs_tx(cur, mids),
                reason=11 if is_immediate else 15, actor_id=caller.player_id, now_ms=now, kept=tuple(mids),
            )
            return outcome, formation, launch

        return await self._run_tx(work)

    # -- Network Profile ------------------------------------------------------------------------------

    async def save_network_plan(self, player_id: int, profile: Message, expires_ms: int) -> None:
        raw = profile.SerializeToString(deterministic=True)

        async def work(cur):
            await self._check_fence_tx(cur, player_id, profile.owner_account, int(profile.owner_revision))
            await cur.execute(
                "REPLACE INTO `match_network_profile`(`player_id`,`payload`,`expires_ms`) VALUES (%s,UNHEX(%s),%s)",
                (player_id, _hex(raw), expires_ms),
            )

        await self._run_tx(work)

    async def commit_network_profile(
        self, player_id: int, plan_id: str, binding: str, receipts: list[Message], expires_ms: int
    ) -> None:
        async def work(cur):
            await self._check_fence_tx(cur, player_id, "", 0)  # 归属由下面的 session_binding 比对
            now = await self._db_now(cur)
            await cur.execute(
                "SELECT `payload` FROM `match_network_profile` WHERE `player_id`=%s FOR UPDATE",
                (player_id,),
            )
            row = await cur.fetchone()
            if not row:
                raise OriginalRoleError("network probe plan missing")
            profile = self.protocol.parse("match.MatchNetworkProfile", _to_bytes(row[0]))
            if profile.plan_id != plan_id or profile.session_binding != binding:
                raise OriginalRoleError("network probe plan or binding mismatch")
            del profile.receipts[:]
            for r in receipts:
                profile.receipts.add().CopyFrom(r)
            raw = profile.SerializeToString(deterministic=True)
            await cur.execute(
                "UPDATE `match_network_profile` SET `payload`=UNHEX(%s),`expires_ms`=%s WHERE `player_id`=%s",
                (_hex(raw), expires_ms, player_id),
            )
            region = preferred_region(profile, now)
            await cur.execute(
                "UPDATE `match_authority_ticket` SET `network_profile`=UNHEX(%s),`pool_region`=%s "
                "WHERE `player_id`=%s AND `state`=%s",
                (_hex(raw), region, player_id, TICKET_STATE_QUEUED),
            )

        await self._run_tx(work)

    async def get_network_profile(self, player_id: int) -> tuple[Message | None, int]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `payload`,`expires_ms` FROM `match_network_profile` WHERE `player_id`=%s",
                    (player_id,),
                )
                row = await cur.fetchone()
                if not row:
                    return None, 0
                return self.protocol.parse("match.MatchNetworkProfile", _to_bytes(row[0])), int(row[1])

    # -- Queue, Challenge, Formation ------------------------------------------------------------------

    async def join_queue(
        self,
        caller: CallerIdentity,
        *,
        mode: int,
        config_id: int,
        team_size: int,
        zone_id: int,
        request_id: str,
        request_payload: bytes,
        network_profile: bytes,
        pool_region: int,
        queue_ttl_ms: int,
        ranked_rule_version: int = 0,
        presets: tuple[int, int] = (0, 0),
    ) -> Message:
        req_uuid = request_id if is_valid_uuid(request_id) else str(uuid.uuid4())
        h, l = uuid_to_pair(req_uuid)
        seq_id = await self.next_id()

        async def work(cur) -> Message:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            now = await self._db_now(cur)
            await cur.execute(
                "SELECT `ticket_record`,`cancelled`,`owner_account`,`owner_revision` FROM `match_join_intent` "
                "WHERE `player_id`=%s AND `request_high`=%s AND `request_low`=%s FOR UPDATE",
                (caller.player_id, h, l),
            )
            ir = await cur.fetchone()
            if ir:
                if _to_str(ir[2]) != caller.account or int(ir[3]) != caller.owner_revision:
                    raise OriginalRoleError("join intent belongs to previous owner")
                if bool(ir[1]):
                    raise MatchBusinessError(ERR_MATCH_CANCEL_TOO_LATE)
                raw_tk = _to_bytes(ir[0])
                if raw_tk:
                    return self.protocol.parse("match.MatchAuthorityTicketRecord", raw_tk)

            existing = await self._lock_ticket_tx(cur, caller.player_id)
            if ticket_blocks_player(existing, now):
                queued = int(existing.state) == TICKET_STATE_QUEUED
                raise MatchBusinessError(ERR_MATCH_ALREADY_QUEUED if queued else ERR_MATCH_IN_BATTLE)
            if await self._occupied_tx(cur, caller.player_id, now):
                raise MatchBusinessError(ERR_MATCH_IN_BATTLE)

            tk = self.protocol.message(
                "match.MatchAuthorityTicketRecord",
                player_id=caller.player_id, ticket=f"q-{seq_id}-{caller.player_id}", request_id=req_uuid,
                mode=mode, config_id=config_id, team_size=team_size, state=TICKET_STATE_QUEUED,
                enqueued_ms=now, zone_id=zone_id, network_profile=network_profile, expires_ms=now + queue_ttl_ms,
                owner_account=caller.account, owner_revision=caller.owner_revision, pool_region=pool_region,
            )
            await stamp_queue_tickets(
                self._row_tx(cur), self.protocol, [tk], rule_version=ranked_rule_version, presets=presets
            )
            await self._insert_ticket_tx(cur, tk)
            await cur.execute(
                "INSERT INTO `match_join_intent`(`player_id`,`request_high`,`request_low`,`request_id`,"
                "`ticket_record`,`cancelled`,`owner_account`,`owner_revision`,`spectator_exit`,"
                "`exit_prepared`,`request_payload`,`state`,`created_ms`) "
                "VALUES (%s,%s,%s,%s,UNHEX(%s),0,%s,%s,UNHEX(''),0,UNHEX(%s),2,%s)",
                (
                    caller.player_id, h, l, req_uuid, _hex(tk.SerializeToString(deterministic=True)),
                    caller.account, caller.owner_revision, _hex(request_payload), now,
                ),
            )
            return tk

        return await self._run_tx(work)

    async def cancel_queue(
        self, caller: CallerIdentity, queue_ticket: str, request_id: str
    ) -> TeamMutationOutcome | None:
        async def work(cur) -> TeamMutationOutcome | None:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            now = await self._db_now(cur)
            if is_valid_uuid(request_id):
                h, l = uuid_to_pair(request_id)
                await cur.execute(
                    "INSERT INTO `match_join_intent`(`player_id`,`request_high`,`request_low`,`request_id`,"
                    "`ticket_record`,`cancelled`,`owner_account`,`owner_revision`,`spectator_exit`,"
                    "`exit_prepared`,`request_payload`,`state`,`created_ms`) "
                    "VALUES (%s,%s,%s,%s,UNHEX(''),1,%s,%s,UNHEX(''),0,UNHEX(''),3,%s) "
                    "ON DUPLICATE KEY UPDATE `cancelled`=IF(`owner_account`=%s AND `owner_revision`=%s,1,`cancelled`),"
                    "`state`=IF(`owner_account`=%s AND `owner_revision`=%s,3,`state`)",
                    (
                        caller.player_id, h, l, request_id, caller.account, caller.owner_revision, now,
                        caller.account, caller.owner_revision, caller.account, caller.owner_revision,
                    ),
                )
            await cur.execute(
                f"SELECT {_TICKET_COLS} FROM `match_authority_ticket` WHERE `player_id`=%s FOR UPDATE",
                (caller.player_id,),
            )
            row = await cur.fetchone()
            if not row:
                return None
            tk = self._scan_ticket(row)
            if int(tk.state) == TICKET_STATE_DONE:
                return None
            if queue_ticket and tk.ticket != queue_ticket:
                raise MatchBusinessError(ERR_MATCH_TICKET_MISMATCH)
            if int(tk.state) in (TICKET_STATE_FORMING, TICKET_STATE_READY):
                raise MatchBusinessError(ERR_MATCH_CANCEL_TOO_LATE)
            await cur.execute("UPDATE `match_authority_ticket` SET `state`=%s WHERE `player_id`=%s", (TICKET_STATE_DONE, caller.player_id))
            await cur.execute(
                "SELECT `actor_id`,`request_high`,`request_low` FROM `team_launch_role` "
                "WHERE `player_id`=%s AND `state`=%s LIMIT 1",
                (caller.player_id, TEAM_LAUNCH_QUEUED),
            )
            key = await cur.fetchone()
            locked = await self._lock_team_launch_tx(cur, tuple(int(v) for v in key)) if key else None
            if locked is None or int(locked[0].state) != TEAM_LAUNCH_QUEUED:
                return None
            launch, roster, team = locked
            await self._cancel_queued_team_launch_tx(cur, int(launch.team_id))
            verdict = TeamLaunchVerdict(TEAM_REASON_MATCH_QUEUE_CANCELED, actor_id=caller.player_id)
            return await self._release_team_lock_tx(cur, launch, team, verdict, roster, now)

        return await self._run_tx(work)

    async def get_queue_status(self, caller: CallerIdentity, request_id: str = "") -> QueueStatusInfo:
        await self.verify_original_owner(caller.player_id, caller.account, caller.owner_revision)
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                now = await self._db_now(cur)
                cancelled = False
                if is_valid_uuid(request_id):
                    h, l = uuid_to_pair(request_id)
                    await cur.execute(
                        "SELECT `cancelled`,`owner_account`,`owner_revision` FROM `match_join_intent` "
                        "WHERE `player_id`=%s AND `request_high`=%s AND `request_low`=%s",
                        (caller.player_id, h, l),
                    )
                    ir = await cur.fetchone()
                    if ir:
                        cancelled = bool(ir[0]) or _to_str(ir[1]) != caller.account or int(ir[2]) != caller.owner_revision
                await cur.execute(f"SELECT {_TICKET_COLS} FROM `match_authority_ticket` WHERE `player_id`=%s", (caller.player_id,))
                tr = await cur.fetchone()
                tk = self._scan_ticket(tr) if tr else None
                if tk is not None and int(tk.state) == TICKET_STATE_QUEUED and int(tk.expires_ms) <= now:
                    tk = None
                return QueueStatusInfo(ticket=tk, request_cancelled=cancelled, now_ms=now)

    async def list_queue_pools(self) -> tuple[list[tuple[int, int, int]], bool]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `mode`,`config_id`,`team_size`,COUNT(*) FROM (SELECT `mode`,`config_id`,`team_size` "
                    "FROM `match_authority_ticket` WHERE `state`=%s LIMIT %s) AS queued GROUP BY `mode`,`config_id`,`team_size`",
                    (TICKET_STATE_QUEUED, QUEUE_POOL_SCAN_ROWS),
                )
                rows = [tuple(int(v) for v in r) for r in await cur.fetchall()]
                return sorted(r[:3] for r in rows), sum(r[3] for r in rows) < QUEUE_POOL_SCAN_ROWS

    async def list_queued_tickets(self, pool: tuple[int, int, int], *, limit: int) -> list[Message]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                now = await self._db_now(cur)
                await cur.execute(
                    f"SELECT {_TICKET_COLS} FROM `match_authority_ticket` WHERE `state`=%s AND `mode`=%s "
                    "AND `config_id`=%s AND `team_size`=%s AND `team_id`=0 AND `expires_ms`>%s AND `not_before_ms`<=%s "
                    "ORDER BY `enqueued_ms`,`player_id` LIMIT %s",
                    (TICKET_STATE_QUEUED, *pool, now, now, limit),
                )
                return [self._scan_ticket(r) for r in await cur.fetchall()]

    async def list_queued_team_units(
        self, pool: tuple[int, int, int], *, limit: int
    ) -> list[tuple[Message, list[Message]]]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_TEAM_LAUNCH_COLS} FROM `team_launch` WHERE `state`=%s AND `mode`=%s AND `config_id`=%s "
                    "AND `target_size`=%s ORDER BY `enqueued_ms`,`actor_id`,`request_high`,`request_low` LIMIT %s",
                    (TEAM_LAUNCH_QUEUED, *pool, limit),
                )
                launches = [self._scan_team_launch(r) for r in await cur.fetchall()]
                units = []
                for launch in launches:
                    ticket_cols = ",".join(f"t.{column}" for column in _TICKET_COLS.split(","))
                    await cur.execute(
                        f"SELECT {ticket_cols} FROM `team_launch_role` r JOIN `match_authority_ticket` t "
                        "ON t.`player_id`=r.`player_id` AND t.`request_id`=%s "
                        "WHERE r.`actor_id`=%s AND r.`request_high`=%s AND r.`request_low`=%s ORDER BY r.`player_id`",
                        (
                            pair_to_uuid(int(launch.request_high), int(launch.request_low)),
                            int(launch.actor_id), int(launch.request_high), int(launch.request_low),
                        ),
                    )
                    units.append((launch, [self._scan_ticket(r) for r in await cur.fetchall()]))
                return units

    async def create_challenge(
        self,
        challenger: CallerIdentity,
        target_player_id: int,
        config_id: int,
        ttl_ms: int,
        *,
        custom_rules_payload: bytes = b"",
    ) -> Message:
        if target_player_id == 0 or target_player_id == challenger.player_id:
            raise MatchBusinessError(ERR_MATCH_CHALLENGE_SELF)
        cid = await self.next_id()

        async def work(cur) -> Message:
            await self._check_both_fences_tx(
                cur, challenger, (target_player_id, "", 0), MatchBusinessError(ERR_MATCH_CHALLENGE_EXPIRED)
            )
            now = await self._db_now(cur)
            # 双方的票据行兼作锁：「同一目标同时只有一张待应答的邀请」是先查后写，两人同时约他时后到的要等先到的提交
            tickets = {pid: await self._lock_ticket_tx(cur, pid) for pid in sorted((challenger.player_id, target_player_id))}
            for pid, code in (
                (challenger.player_id, ERR_MATCH_CHALLENGE_SELF_BUSY), (target_player_id, ERR_MATCH_CHALLENGE_TARGET_BUSY)
            ):
                if int(tickets[pid].state) in (TICKET_STATE_FORMING, TICKET_STATE_READY):
                    raise MatchBusinessError(code)
            await cur.execute(
                f"SELECT {_CHALLENGE_COLS} FROM `match_challenge_invitation` "
                "WHERE `target_player_id`=%s AND `state`=%s AND `expires_ms`>%s LIMIT 1",
                (target_player_id, CHALLENGE_STATE_PENDING, now),
            )
            row = await cur.fetchone()
            if row:
                return reuse_challenge(self._scan_challenge(row), challenger, config_id, custom_rules_payload)
            inv = self.protocol.message(
                "match.MatchChallengeInvitationRecord",
                challenge_id=cid, challenger_player_id=challenger.player_id, target_player_id=target_player_id,
                config_id=config_id, challenger_account=challenger.account, challenger_revision=challenger.owner_revision,
                created_ms=now, expires_ms=now + ttl_ms, state=CHALLENGE_STATE_PENDING,
                custom_rules_payload=custom_rules_payload,
            )
            await cur.execute(
                "INSERT INTO `match_challenge_invitation`(`challenge_id`,`challenger_player_id`,`target_player_id`,"
                "`config_id`,`challenger_account`,`challenger_revision`,`target_account`,`target_revision`,"
                "`created_ms`,`expires_ms`,`state`,`battle_id`,`custom_rules_payload`) "
                "VALUES (%s,%s,%s,%s,%s,%s,'',0,%s,%s,%s,0,UNHEX(%s))",
                (
                    cid, challenger.player_id, target_player_id, config_id, challenger.account, challenger.owner_revision,
                    now, now + ttl_ms, CHALLENGE_STATE_PENDING, _hex(custom_rules_payload),
                ),
            )
            return inv

        return await self._run_tx(work)

    def _scan_challenge(self, row) -> Message:
        return self.protocol.message(
            "match.MatchChallengeInvitationRecord",
            challenge_id=int(row[0]), challenger_player_id=int(row[1]), target_player_id=int(row[2]),
            config_id=int(row[3]), challenger_account=_to_str(row[4]), challenger_revision=int(row[5]),
            created_ms=int(row[6]), expires_ms=int(row[7]), state=int(row[8]), battle_id=int(row[9]),
            custom_rules_payload=_to_bytes(row[10]),
        )

    async def _read_challenge(self, cur, challenge_id: int, *, lock: bool = False) -> Message | None:
        await cur.execute(
            f"SELECT {_CHALLENGE_COLS} FROM `match_challenge_invitation` WHERE `challenge_id`=%s"
            + (" FOR UPDATE" if lock else ""),
            (challenge_id,),
        )
        row = await cur.fetchone()
        return self._scan_challenge(row) if row else None

    async def get_challenge(self, challenge_id: int) -> Message | None:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                return await self._read_challenge(cur, challenge_id)

    async def respond_challenge(
        self,
        responder: CallerIdentity,
        challenge_id: int,
        accept: bool,
        *,
        battle_node: tuple[int, str, str, int, str] | None,
        battle_deadline_ms: int,
        ranked_context_for: Callable[[Message], bytes] = lambda invitation: b"",
    ) -> tuple[Message, Message | None]:
        battle_id_alloc = await self.next_id()

        async def work(cur):
            # 先不加锁看一眼是谁下的战书：双方的护栏行要排在战书行之前锁
            inv = await self._read_challenge(cur, challenge_id)
            if inv is None:
                raise MatchBusinessError(ERR_MATCH_CHALLENGE_EXPIRED)
            await self._check_both_fences_tx(
                cur, responder,
                (int(inv.challenger_player_id), inv.challenger_account, int(inv.challenger_revision)),
                MatchBusinessError(ERR_MATCH_CHALLENGE_EXPIRED),
            )
            now = await self._db_now(cur)
            inv = await self._read_challenge(cur, challenge_id, lock=True)
            if inv is None or int(inv.state) != CHALLENGE_STATE_PENDING or int(inv.expires_ms) <= now:
                raise MatchBusinessError(ERR_MATCH_CHALLENGE_EXPIRED)
            if int(inv.target_player_id) != responder.player_id:
                raise MatchBusinessError(ERR_MATCH_CHALLENGE_NOT_TARGET)
            if not accept:
                await cur.execute("UPDATE `match_challenge_invitation` SET `state`=%s WHERE `challenge_id`=%s", (CHALLENGE_STATE_DECLINED, challenge_id))
                inv.state = CHALLENGE_STATE_DECLINED
                return inv, None
            challenger_id = int(inv.challenger_player_id)
            occupied = {
                pid: ticket_blocks_player(await self._lock_ticket_tx(cur, pid), now) or await self._occupied_tx(cur, pid, now)
                for pid in sorted((challenger_id, responder.player_id))
            }
            if occupied[responder.player_id]:
                raise MatchBusinessError(ERR_MATCH_CHALLENGE_SELF_BUSY)
            if occupied[challenger_id]:
                raise MatchBusinessError(ERR_MATCH_CHALLENGE_TARGET_BUSY)
            if battle_node is None:
                raise MatchBusinessError(ERR_MATCH_MODE_NOT_OPEN)
            b_node_id, b_uuid, b_endpoint, b_region, b_track = battle_node
            op_id = str(uuid.uuid4())
            formation = self.protocol.message(
                "match.MatchFormationRecord",
                battle_id=battle_id_alloc, operation_id=op_id, state=FORMATION_STATE_PREPARING,
                physical_region=b_region, target_node_id=b_node_id, target_instance_id=b_uuid,
                target_endpoint=b_endpoint, mode=MODE_PVP_CHALLENGE, config_id=int(inv.config_id),
                created_ms=now, deadline_ms=now + battle_deadline_ms, retry_at_ms=now + 60_000,
                requeue_on_failure=False, release_track=b_track,
                ranked_context=ranked_context_for(inv), custom_duel_rules=inv.custom_rules_payload,
            )
            for pid, side, acct, rev in (
                (challenger_id, 0, inv.challenger_account, int(inv.challenger_revision)),
                (responder.player_id, 1, responder.account, responder.owner_revision),
            ):
                tk_id = f"ch-{battle_id_alloc}-{pid}"
                formation.members.add(player_id=pid, ticket=tk_id, team_index=side)
                tk = self.protocol.message(
                    "match.MatchAuthorityTicketRecord",
                    player_id=pid, ticket=tk_id, request_id=op_id, mode=MODE_PVP_CHALLENGE,
                    config_id=int(inv.config_id), team_size=1, state=TICKET_STATE_FORMING,
                    enqueued_ms=now, formation_id=battle_id_alloc, expires_ms=now + battle_deadline_ms,
                    selected_region=b_region, owner_account=acct, owner_revision=rev,
                )
                await self._insert_ticket_tx(cur, tk)
            await self._insert_formation_tx(cur, formation)
            await cur.execute(
                "UPDATE `match_challenge_invitation` SET `state`=%s,`battle_id`=%s WHERE `challenge_id`=%s",
                (CHALLENGE_STATE_FORMED, battle_id_alloc, challenge_id),
            )
            inv.state = CHALLENGE_STATE_FORMED
            inv.battle_id = battle_id_alloc
            return inv, formation

        return await self._run_tx(work)

    async def claim_formation(
        self,
        *,
        mode: int,
        config_id: int,
        members: list[tuple[int, str, int, bool]],
        physical_region: int,
        target_node_id: int,
        target_instance_id: str,
        target_endpoint: str,
        release_track: str,
        battle_deadline_ms: int,
        requeue_on_failure: bool,
        activity_context: bytes = b"",
        team_launch_keys: list[tuple[int, int, int]] | None = None,
        tournament_context: bytes = b"",
        custom_duel_rules: bytes = b"",
        is_wuxing_tower: bool = False,
        ranked_context: bytes = b"",
        ranked_season_id: int = 0,
        jianghu_duel_context: bytes = b"",
        trial_vow_mask: int = 0,
        tactical_puzzle_context: bytes = b"",
        skip_ticket_check: bool = False,
    ) -> Message:
        battle_id = await self.next_id()

        async def work(cur) -> Message:
            now = await self._db_now(cur)
            tickets: list[Message] = []
            if not skip_ticket_check:
                try:
                    await self._check_fences_tx(cur, [(pid, "", 0) for pid, _, _, _ in members])
                except OriginalRoleError as exc:  # 撮合把这种错当「这一组作废」，其余的人下一轮再凑
                    raise StoreUnavailableError(f"ticket not claimable: {exc}") from None
                tickets = await self._lock_tickets_tx(cur, [pid for pid, _, _, _ in members])
                want = {pid: tk_id for pid, tk_id, _, _ in members}
                for tk in tickets:
                    if tk.ticket != want.pop(int(tk.player_id)) or not ticket_matchable(tk, now):
                        raise StoreUnavailableError(f"ticket not claimable player={int(tk.player_id)}")
                if want:
                    raise StoreUnavailableError(f"ticket not claimable players={sorted(want)}")
            op_id = str(uuid.uuid4())
            formation = self.protocol.message(
                "match.MatchFormationRecord",
                battle_id=battle_id, operation_id=op_id, state=FORMATION_STATE_PREPARING,
                physical_region=physical_region, target_node_id=target_node_id, target_instance_id=target_instance_id,
                target_endpoint=target_endpoint, mode=mode, config_id=config_id,
                created_ms=now, deadline_ms=now + battle_deadline_ms, retry_at_ms=now + 60_000,
                activity_context=activity_context, requeue_on_failure=requeue_on_failure, release_track=release_track,
                ranked_context=ranked_context, ranked_season_id=ranked_season_id,
                tournament_context=tournament_context, custom_duel_rules=custom_duel_rules,
                is_wuxing_tower=is_wuxing_tower,
                jianghu_duel_context=jianghu_duel_context,
                trial_vow_mask=trial_vow_mask,
                tactical_puzzle_context=tactical_puzzle_context,
            )
            for pid, tk_id, side, captain in members:
                formation.members.add(player_id=pid, ticket=tk_id, team_index=side, captain=captain)
            row_tx = self._row_tx(cur)
            if tickets and requeue_on_failure:
                await freeze_queue_context(row_tx, self.protocol, formation, tickets)
            for tk in tickets:
                await cur.execute(
                    "UPDATE `match_authority_ticket` SET `state`=%s,`formation_id`=%s,`selected_region`=%s "
                    "WHERE `player_id`=%s AND `ticket`=%s",
                    (TICKET_STATE_FORMING, battle_id, physical_region, int(tk.player_id), tk.ticket),
                )
            for key in sorted(team_launch_keys or ()):
                locked = await self._lock_team_launch_tx(cur, key)
                if (
                    locked is None or int(locked[0].state) != TEAM_LAUNCH_QUEUED or not locked[1]
                    or not set(locked[1]) <= {pid for pid, _, _, _ in members}
                    or locked[2] is None or locked[2][2] != TEAM_STATE_ACTIVE
                    or self._team_locked(locked[2][1].record, now)
                ):
                    raise StoreUnavailableError(f"team launch not claimable actor={key[0]}")
                launch, roster, (version, data, state) = locked
                lock_team_roster(data.record, launch.lock_token, roster)
                await self._save_team_tx(cur, int(launch.team_id), version + 1, data, state, now + TEAM_IDLE_TTL_MS)
                launch.state, launch.battle_id = TEAM_LAUNCH_FORMING, battle_id
                await self._save_launch_state_tx(cur, launch)
            await self._insert_formation_tx(cur, formation)
            await track_ranked_formation(row_tx, battle_id, int(formation.ranked_season_id))
            return formation

        return await self._run_tx(work)

    async def _lock_tickets_tx(self, cur, player_ids: list[int]) -> list[Message]:
        """按 player_id 升序锁住这些人的票，返回库里有的那些。"""
        found = []
        for pid in sorted(set(player_ids)):
            await cur.execute(f"SELECT {_TICKET_COLS} FROM `match_authority_ticket` WHERE `player_id`=%s FOR UPDATE", (pid,))
            row = await cur.fetchone()
            if row:
                found.append(self._scan_ticket(row))
        return found

    async def _lock_team_launch_tx(
        self, cur, key: tuple[int, int, int]
    ) -> tuple[Message, list[int], tuple[int, Message, int] | None] | None:
        """锁住整队开战单与它的队伍（先队伍后单），返回 (单, 名单, 队伍行)。"""
        where = "WHERE `actor_id`=%s AND `request_high`=%s AND `request_low`=%s"
        await cur.execute(f"SELECT `team_id` FROM `team_launch` {where}", key)
        row = await cur.fetchone()
        if not row:
            return None
        team = await self._load_team_for_update(cur, int(row[0]))
        await cur.execute(f"SELECT {_TEAM_LAUNCH_COLS} FROM `team_launch` {where} FOR UPDATE", key)
        launch = self._scan_team_launch(await cur.fetchone())
        await cur.execute(f"SELECT `player_id` FROM `team_launch_role` {where} ORDER BY `player_id`", key)
        return launch, [int(r[0]) for r in await cur.fetchall()], team

    async def _save_launch_state_tx(self, cur, launch: Message) -> None:
        key = (int(launch.actor_id), int(launch.request_high), int(launch.request_low))
        await cur.execute(
            "UPDATE `team_launch` SET `state`=%s,`battle_id`=%s,`not_before_ms`=%s "
            "WHERE `actor_id`=%s AND `request_high`=%s AND `request_low`=%s",
            (int(launch.state), int(launch.battle_id), int(launch.not_before_ms), *key),
        )
        await cur.execute(
            "UPDATE `team_launch_role` SET `state`=%s WHERE `actor_id`=%s AND `request_high`=%s AND `request_low`=%s",
            (int(launch.state), *key),
        )

    async def mark_formation_prepared(self, battle_id: int, player_id: int, endpoint: str) -> None:
        async def work(cur):
            await cur.execute(f"SELECT {_FORMATION_COLS} FROM `match_formation` WHERE `battle_id`=%s FOR UPDATE", (battle_id,))
            row = await cur.fetchone()
            if not row:
                return
            f = self._scan_formation(row)
            found = next((p for p in f.prepared if int(p.player_id) == player_id), None)
            if found is not None:
                found.endpoint = endpoint
            else:
                f.prepared.add(player_id=player_id, endpoint=endpoint)
            await cur.execute(
                "UPDATE `match_formation` SET `prepared`=UNHEX(%s) WHERE `battle_id`=%s",
                (_hex(self._encode_prepared_blob(f.prepared)), battle_id),
            )

        await self._run_tx(work)

    async def save_formation_intent(
        self, battle_id: int, create_request_bytes: bytes, preflight_instance_id: str
    ) -> Message:
        async def work(cur) -> Message:
            await cur.execute(f"SELECT {_FORMATION_COLS} FROM `match_formation` WHERE `battle_id`=%s FOR UPDATE", (battle_id,))
            row = await cur.fetchone()
            if not row:
                raise StoreUnavailableError(f"formation missing battle={battle_id}")
            f = self._scan_formation(row)
            if int(f.state) != FORMATION_STATE_PREPARING:
                raise StoreUnavailableError(f"formation not preparing battle={battle_id}")
            f.create_request = create_request_bytes
            f.outcome_protocol_version = 1
            f.preflight_supported_version = 1
            f.preflight_instance_id = preflight_instance_id
            try:
                completable_original(self.protocol, f)
            except ValueError as exc:
                raise UnterminableOriginalError(str(exc)) from exc
            f.state = FORMATION_STATE_PERSISTED
            await cur.execute(
                "UPDATE `match_formation` SET `state`=%s,`create_request`=UNHEX(%s),`outcome_protocol_version`=1,"
                "`preflight_supported_version`=1,`preflight_instance_id`=%s WHERE `battle_id`=%s",
                (FORMATION_STATE_PERSISTED, _hex(create_request_bytes), preflight_instance_id, battle_id),
            )
            return f

        return await self._run_tx(work)

    async def mark_formation_created(self, battle_id: int, adopted_version: int) -> Message:
        async def work(cur) -> Message:
            await cur.execute(f"SELECT {_FORMATION_COLS} FROM `match_formation` WHERE `battle_id`=%s FOR UPDATE", (battle_id,))
            row = await cur.fetchone()
            if not row:
                raise StoreUnavailableError(f"formation missing battle={battle_id}")
            f = self._scan_formation(row)
            if not formation_outcome_decided(f):
                f.state = FORMATION_STATE_CREATED
                f.retry_at_ms = int(f.deadline_ms) + TERMINAL_OUTCOME_GRACE_MS
                f.adopted_outcome_protocol_version = adopted_version
                f.adopted_outcome_observed = True
                await cur.execute(
                    "UPDATE `match_formation` SET `state`=%s,`retry_at_ms`=%s,`adopted_outcome_protocol_version`=%s,"
                    "`adopted_outcome_observed`=1 WHERE `battle_id`=%s",
                    (FORMATION_STATE_CREATED, int(f.retry_at_ms), adopted_version, battle_id),
                )
                for m in sorted(f.members, key=lambda x: int(x.player_id)):
                    await cur.execute(
                        "UPDATE `match_authority_ticket` SET `state`=%s WHERE `player_id`=%s AND `formation_id`=%s AND `state`=%s",
                        (TICKET_STATE_READY, int(m.player_id), battle_id, TICKET_STATE_FORMING),
                    )
            return f

        return await self._run_tx(work)

    async def mark_formation_unknown(self, battle_id: int) -> None:
        async def work(cur):
            await cur.execute(
                "UPDATE `match_formation` SET `state`=%s,`retry_at_ms`=%s WHERE `battle_id`=%s AND `state` IN (%s,%s,%s)",
                (
                    FORMATION_STATE_UNKNOWN, await self._db_now(cur) + UNKNOWN_RETRY_MS, battle_id,
                    *FORMATION_UNFINISHED_STATES,
                ),
            )

        await self._run_tx(work)

    async def claim_stalled_formations(self, limit: int, lease_ms: int) -> list[Message]:
        mine, shards = await self.owned_rows(FORMATION_RECOVERY, "`battle_id`")
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                now = await self._db_now(cur)
                await cur.execute(
                    f"SELECT {_FORMATION_COLS} FROM `match_formation` WHERE `state` IN (%s,%s,%s) AND `retry_at_ms`<=%s "
                    f"AND (`deadline_ms`>%s OR `state`=%s) AND {mine} ORDER BY `retry_at_ms`,`battle_id` LIMIT %s",
                    (*FORMATION_UNFINISHED_STATES, now, now, FORMATION_STATE_PREPARING, *shards, limit),
                )
                due = [self._scan_formation(r) for r in await cur.fetchall()]
        claimed = []
        for f in due:
            if await self.reschedule_formation(int(f.battle_id), int(f.retry_at_ms), now + lease_ms):
                f.retry_at_ms = now + lease_ms
                claimed.append(f)
        return claimed

    async def due_expired_formations(self, limit: int) -> list[Message]:
        mine, shards = await self.owned_rows(FORMATION_RECOVERY, "f.`battle_id`")
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                now = await self._db_now(cur)
                columns = ",".join(f"f.{column}" for column in _FORMATION_COLS.split(","))
                await cur.execute(
                    f"SELECT {columns} FROM `match_formation` f WHERE f.`state` IN (%s,%s,%s) AND f.`retry_at_ms`<=%s "
                    f"AND f.`deadline_ms`<=%s AND LENGTH(f.`create_request`)>0 AND {mine} "
                    "AND NOT EXISTS (SELECT 1 FROM `match_battle_completion` c WHERE c.`battle_id`=f.`battle_id`) "
                    "ORDER BY f.`retry_at_ms`,f.`battle_id` LIMIT %s",
                    (*FORMATION_BUILT_STATES, now, now - TERMINAL_OUTCOME_GRACE_MS, *shards, limit),
                )
                return [self._scan_formation(r) for r in await cur.fetchall()]

    async def reschedule_formation(self, battle_id: int, observed_retry_ms: int, next_retry_ms: int) -> bool:
        async def work(cur) -> bool:
            await cur.execute(
                "UPDATE `match_formation` SET `retry_at_ms`=%s WHERE `battle_id`=%s AND `retry_at_ms`=%s "
                "AND `state`<>%s AND `retry_at_ms`<>%s",
                (next_retry_ms, battle_id, observed_retry_ms, FORMATION_STATE_ABORTED, TERMINAL_OUTCOME_NO_RETRY_MS),
            )
            return cur.rowcount > 0

        return await self._run_tx(work)

    async def close_queued_tickets(self, limit: int, *, mode: int = 0, enqueued_before_ms: int = 0) -> int:
        mine, shards = await self.owned_rows(RANKED_TICKET_CLOSE if mode else TICKET_EXPIRY, "`player_id`")

        async def work(cur) -> int:
            if mode:
                await cur.execute(
                    "SELECT `player_id`,`ticket` FROM `match_authority_ticket` WHERE `state`=%s AND `mode`=%s "
                    f"AND `enqueued_ms`<%s AND {mine} LIMIT %s",
                    (TICKET_STATE_QUEUED, mode, enqueued_before_ms, *shards, limit),
                )
            else:
                # 排队时长都一样，过期的都在队首：只看最老的一页，人再多也不会读穿整张队列
                await cur.execute(
                    "SELECT `player_id`,`ticket` FROM (SELECT `player_id`,`ticket`,`team_id`,`expires_ms` "
                    f"FROM `match_authority_ticket` WHERE `state`=%s AND {mine} "
                    "ORDER BY `enqueued_ms`,`player_id` LIMIT %s) AS oldest WHERE `team_id`=0 AND `expires_ms`<=%s",
                    (TICKET_STATE_QUEUED, *shards, limit, await self._db_now(cur)),
                )
            dead = sorted((int(r[0]), _to_str(r[1])) for r in await cur.fetchall())
            for player_id, ticket in dead:
                await cur.execute(
                    "UPDATE `match_authority_ticket` SET `state`=%s WHERE `player_id`=%s AND `ticket`=%s AND `state`=%s",
                    (TICKET_STATE_DONE, player_id, ticket, TICKET_STATE_QUEUED),
                )
            return len(dead)

        return await self._run_tx(work)

    async def has_queued_tickets(self, mode: int, enqueued_before_ms: int) -> bool:
        async with portal_sql.connection(self.pool) as conn, conn.cursor() as cur:
            await cur.execute(
                "SELECT 1 FROM `match_authority_ticket` WHERE `state`=%s AND `mode`=%s AND `enqueued_ms`<%s LIMIT 1",
                (TICKET_STATE_QUEUED, mode, enqueued_before_ms),
            )
            return await cur.fetchone() is not None

    async def abort_formation_pre_persist(self, battle_id: int, culprit_player_id: int = 0) -> None:
        async def work(cur):
            await cur.execute(f"SELECT {_FORMATION_COLS} FROM `match_formation` WHERE `battle_id`=%s FOR UPDATE", (battle_id,))
            row = await cur.fetchone()
            if not row:
                return
            f = self._scan_formation(row)
            if formation_outcome_decided(f):
                return
            now = await self._db_now(cur)
            await cur.execute("UPDATE `match_formation` SET `state`=%s WHERE `battle_id`=%s", (FORMATION_STATE_ABORTED, battle_id))
            for m in sorted(f.members, key=lambda x: int(x.player_id)):
                pid = int(m.player_id)
                if f.requeue_on_failure:
                    await cur.execute(
                        "UPDATE `match_authority_ticket` SET `state`=%s,`formation_id`=0,`selected_region`=0,`not_before_ms`=%s "
                        "WHERE `player_id`=%s AND `ticket`=%s AND `formation_id`=%s",
                        (
                            TICKET_STATE_DONE if pid == culprit_player_id else TICKET_STATE_QUEUED,
                            now + REQUEUE_DELAY_MS, pid, m.ticket, battle_id,
                        ),
                    )
                else:
                    await cur.execute(
                        "UPDATE `match_authority_ticket` SET `state`=%s WHERE `player_id`=%s AND `ticket`=%s AND `formation_id`=%s",
                        (TICKET_STATE_DONE, pid, m.ticket, battle_id),
                    )
            await release_battle(
                self._tournament_tx(cur), f, LAUNCH_FAILED, self.tournament_intermission_ms, (culprit_player_id,)
            )
            await settle_ranked_battle(self._row_tx(cur), self.protocol, battle_id, int(f.ranked_season_id))

        await self._run_tx(work)

    async def finish_team_launches(self, player_ids: Iterable[int] | None = None) -> list[TeamMutationOutcome]:
        ids = None if player_ids is None else sorted(set(player_ids))
        mine, shards = await self.owned_rows(TEAM_LAUNCH, "l.`actor_id`") if ids is None else ("", ())
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                if ids is None:
                    await cur.execute(
                        "SELECT l.`actor_id`,l.`request_high`,l.`request_low` FROM `team_launch` l "
                        "JOIN `match_formation` f ON f.`battle_id`=l.`battle_id` WHERE l.`state`=%s AND f.`state` IN (%s,%s) "
                        f"AND {mine} ORDER BY l.`enqueued_ms`,l.`actor_id` LIMIT %s",
                        (TEAM_LAUNCH_FORMING, FORMATION_STATE_CREATED, FORMATION_STATE_ABORTED, *shards, TEAM_LAUNCH_PAGE),
                    )
                elif ids:
                    await cur.execute(
                        "SELECT DISTINCT `actor_id`,`request_high`,`request_low` FROM `team_launch_role` "
                        f"WHERE `player_id` IN ({','.join(['%s'] * len(ids))}) AND `state`=%s",
                        (*ids, TEAM_LAUNCH_FORMING),
                    )
                keys = [(int(r[0]), int(r[1]), int(r[2])) for r in await cur.fetchall()] if ids != [] else []
        done = []
        for key in keys:
            if (outcome := await self._run_tx(lambda cur, key=key: self._finish_team_launch_tx(cur, key))) is not None:
                done.append(outcome)
        return done

    async def _finish_team_launch_tx(self, cur, key: tuple[int, int, int]) -> TeamMutationOutcome | None:
        locked = await self._lock_team_launch_tx(cur, key)
        if locked is None or int(locked[0].state) != TEAM_LAUNCH_FORMING:
            return None
        launch, roster, team = locked
        await cur.execute("SELECT `state` FROM `match_formation` WHERE `battle_id`=%s FOR UPDATE", (int(launch.battle_id),))
        row = await cur.fetchone()
        if not row or int(row[0]) not in (FORMATION_STATE_CREATED, FORMATION_STATE_ABORTED):
            return None
        now = await self._db_now(cur)
        tickets = {int(t.player_id): t for t in await self._lock_tickets_tx(cur, roster)}
        verdict = settle_team_launch(launch, int(row[0]), [tickets.get(pid) for pid in roster], now)
        if int(launch.battle_id) == 0:  # 回队列或整单撤出：成员的票也改过
            for tk in tickets.values():
                await cur.execute(
                    "UPDATE `match_authority_ticket` SET `state`=%s,`formation_id`=%s,`selected_region`=%s,`not_before_ms`=%s "
                    "WHERE `player_id`=%s AND `ticket`=%s",
                    (
                        int(tk.state), int(tk.formation_id), int(tk.selected_region), int(tk.not_before_ms),
                        int(tk.player_id), tk.ticket,
                    ),
                )
        await self._save_launch_state_tx(cur, launch)
        return await self._release_team_lock_tx(cur, launch, team, verdict, roster, now)

    async def withdraw_team_launch(
        self, key: tuple[int, int, int], tip_code: int, culprit_player_id: int = 0
    ) -> TeamMutationOutcome | None:
        async def work(cur) -> TeamMutationOutcome | None:
            locked = await self._lock_team_launch_tx(cur, key)
            if locked is None or int(locked[0].state) != TEAM_LAUNCH_QUEUED:
                return None
            launch, roster, team = locked
            await self._cancel_queued_team_launch_tx(cur, int(launch.team_id))
            verdict = TeamLaunchVerdict(TEAM_REASON_MATCH_QUEUE_CANCELED, tip_code, culprit_player_id)
            return await self._release_team_lock_tx(cur, launch, team, verdict, roster, await self._db_now(cur))

        return await self._run_tx(work)

    async def _release_team_lock_tx(
        self, cur, launch: Message, team: tuple[int, Message, int] | None, verdict: TeamLaunchVerdict,
        roster: list[int], now: int,
    ) -> TeamMutationOutcome:
        version, record = team[0] if team is not None else 0, None
        if team is not None and team[2] == TEAM_STATE_ACTIVE:
            _, data, state = team
            if clear_team_lock(data.record, launch.lock_token):
                version += 1
                await self._save_team_tx(cur, int(launch.team_id), version, data, state, now + TEAM_IDLE_TTL_MS)
            record = data.record
            roster = [int(m.player_id) for m in record.members]
        return verdict.outcome(launch, version, record, await self._epochs_tx(cur, roster), now)

    async def _read_formation(self, cur, battle_id: int) -> Message | None:
        await cur.execute(f"SELECT {_FORMATION_COLS} FROM `match_formation` WHERE `battle_id`=%s", (battle_id,))
        row = await cur.fetchone()
        return self._scan_formation(row) if row else None

    async def get_formation(self, battle_id: int) -> Message | None:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                return await self._read_formation(cur, battle_id)

    async def list_active_formations(
        self, *, release_track: str = "stable", limit: int = 50
    ) -> list[tuple[Message, bool]]:
        try:
            featured = await self.featured.marked(await self.now_ms())
        except Exception:
            logger.error("match featured battles unreadable; the list goes out without them on top", exc_info=True)
            featured = set()
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                now = await self._db_now(cur)
                query = (
                    f"SELECT {_FORMATION_COLS} FROM `match_formation` "
                    "WHERE `state`=%s AND `deadline_ms`>%s AND `retry_at_ms`<>%s"
                )
                live = (FORMATION_STATE_CREATED, now, TERMINAL_OUTCOME_NO_RETRY_MS)
                await cur.execute(query + " ORDER BY `created_ms` DESC,`battle_id` DESC LIMIT %s", (*live, limit * 2))
                rows = {int(row[0]): row for row in await cur.fetchall()}
                if older := sorted(featured - rows.keys()):  # 置顶的局可能早就不在最新的一页里
                    await cur.execute(f"{query} AND `battle_id` IN ({','.join(['%s'] * len(older))})", (*live, *older))
                    rows |= {int(row[0]): row for row in await cur.fetchall()}
                items: list[tuple[Message, bool]] = []
                for battle_id, row in rows.items():
                    f = self._scan_formation(row)
                    track = f.release_track or "stable"
                    if release_track == "stable" and track != "stable":
                        continue
                    items.append((f, battle_id in featured))
                items.sort(key=lambda pair: (not pair[1], -int(pair[0].created_ms), int(pair[0].battle_id)))
                return items[:limit]

    async def set_formation_featured(self, battle_id: int, featured: bool) -> bool:
        f = await self.get_formation(battle_id)
        if f is None or int(f.state) != FORMATION_STATE_CREATED or formation_outcome_decided(f):
            return False
        if featured:
            await self.featured.mark(battle_id, int(f.deadline_ms), await self.now_ms())
        else:
            await self.featured.unmark(battle_id)
        return True

    # -- Trial Occupancy & Activity Battles -----------------------------------------------------------

    async def acquire_trial_occupancy(
        self, owner_id: int, roster: list[tuple[int, str, int]], ttl_ms: int
    ) -> tuple[int, int]:
        async def work(cur) -> tuple[int, int]:
            now = await self._db_now(cur)
            try:
                await self._check_fences_tx(cur, roster)
            except OriginalRoleError as exc:
                return 2, exc.player_id
            for pid in sorted(pid for pid, _, _ in roster):
                if ticket_blocks_player(await self._lock_ticket_tx(cur, pid), now):
                    return 1, pid
                await cur.execute(
                    "SELECT `owner_kind`,`owner_id`,`expires_ms` FROM `match_role_occupancy` WHERE `player_id`=%s FOR UPDATE",
                    (pid,),
                )
                occ = await cur.fetchone()
                if occ and int(occ[2]) > now and (int(occ[0]) != OCCUPANCY_KIND_GUILD_TRIAL or int(occ[1]) != owner_id):
                    return 1, pid
            exp = now + ttl_ms
            for pid, acct, rev in roster:
                await cur.execute(
                    "INSERT INTO `match_role_occupancy`(`player_id`,`owner_kind`,`owner_id`,`account`,`owner_revision`,`expires_ms`) "
                    "VALUES (%s,%s,%s,%s,%s,%s) "
                    "ON DUPLICATE KEY UPDATE `owner_kind`=VALUES(`owner_kind`),`owner_id`=VALUES(`owner_id`),"
                    "`account`=VALUES(`account`),`owner_revision`=VALUES(`owner_revision`),"
                    "`expires_ms`=GREATEST(`expires_ms`,VALUES(`expires_ms`))",
                    (pid, OCCUPANCY_KIND_GUILD_TRIAL, owner_id, acct, rev, exp),
                )
            return 0, 0

        return await self._run_tx(work)

    async def release_trial_occupancy(self, owner_id: int, player_ids: list[int]) -> None:
        async def work(cur):
            for pid in player_ids:
                await cur.execute(
                    "DELETE FROM `match_role_occupancy` WHERE `player_id`=%s AND `owner_kind`=%s AND `owner_id`=%s",
                    (pid, OCCUPANCY_KIND_GUILD_TRIAL, owner_id),
                )

        await self._run_tx(work)

    @staticmethod
    def _checked_direct_intent(row, key: tuple[int, int, int, int], payload: bytes) -> tuple[int, bool]:
        """意图行的 (battle_id, 是否已取消)；同一个幂等键换了正文就报错。"""
        if _to_bytes(row[1]) != payload:
            raise DirectIntentConflictError(f"direct battle payload mismatch key={key}")
        return int(row[0]), bool(row[2])

    async def _lock_direct_intent_tx(
        self, cur, key: tuple[int, int, int, int], payload: bytes, now: int, *, cancelled: bool
    ) -> tuple[int, bool]:
        """锁住这个幂等键的意图行，没有就先插一行；开局与取消因此总是一先一后。"""
        await cur.execute(
            "INSERT IGNORE INTO `match_direct_intent`(`kind`,`owner_id`,`request_high`,`request_low`,"
            "`payload`,`cancelled`,`created_ms`) VALUES (%s,%s,%s,%s,UNHEX(%s),%s,%s)",
            (*key, _hex(payload), int(cancelled), now),
        )
        await cur.execute(
            f"SELECT `battle_id`,`payload`,`cancelled` FROM `match_direct_intent` WHERE {_DIRECT_INTENT_KEY} FOR UPDATE",
            key,
        )
        return self._checked_direct_intent(await cur.fetchone(), key, payload)

    async def find_direct_battle(self, key: tuple[int, int, int, int], payload: bytes) -> Message | None:
        """这个幂等键以前开过的局，没开过返回 None；正文不同或已取消时报错。"""
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT `battle_id`,`payload`,`cancelled` FROM `match_direct_intent` WHERE {_DIRECT_INTENT_KEY}",
                    key,
                )
                row = await cur.fetchone()
                if not row:
                    return None
                battle_id, cancelled = self._checked_direct_intent(row, key, payload)
                if cancelled:
                    raise MatchBusinessError(ERR_MATCH_CANCEL_TOO_LATE)
                return await self._read_formation(cur, battle_id)

    async def direct_battle_payload(self, kind: int, owner_id: int, battle_id: int) -> bytes:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `payload` FROM `match_direct_intent` WHERE `kind`=%s AND `owner_id`=%s AND `battle_id`=%s LIMIT 1",
                    (kind, owner_id, battle_id),
                )
                row = await cur.fetchone()
        if not row:
            raise StoreUnavailableError(f"direct intent missing kind={kind} battle={battle_id}")
        return _to_bytes(row[0])

    async def _ticket_owner_tx(
        self, cur, player_id: int, fence: RoleFenceRow | None, caller: CallerIdentity | None
    ) -> tuple[str, int]:
        """票据主人 (账号, 归属修订号)，查不到就不让开局。

        战果只投给开局时的主人，对不上的会被收件箱一直拒收，票也就放不掉。
        """
        if caller is not None and caller.player_id == player_id:
            return caller.account, caller.owner_revision
        if fence is not None and fence.account:
            return fence.account, fence.owner_revision
        if self.role_states is not None:
            return "", 0  # 缺行或已注销，随后核护栏时处理
        await cur.execute(
            "SELECT `account`,`owner_revision` FROM `match_role_occupancy` WHERE `player_id`=%s", (player_id,)
        )
        row = await cur.fetchone()
        if row and _to_str(row[0]):
            return _to_str(row[0]), int(row[1])
        await cur.execute("SELECT `payload` FROM `match_network_profile` WHERE `player_id`=%s", (player_id,))
        row = await cur.fetchone()
        if row:
            profile = self.protocol.parse("match.MatchNetworkProfile", _to_bytes(row[0]))
            if profile.owner_account:
                return profile.owner_account, int(profile.owner_revision)
        raise OriginalRoleError(f"ticket owner unknown player={player_id}", player_id)

    async def start_direct_battle(
        self, start: DirectBattleStart, *, battle_node: tuple[int, str, str, int, str], battle_deadline_ms: int
    ) -> tuple[Message, bool]:
        """直接指定名单开局，返回 (成局记录, 是不是这一次新开的)；全员的票在同一事务里占住。

        锁顺序：全员护栏 → 意图行 → 票据，同一类按 player_id 升序。被拒就整笔回滚，不留意图。
        """
        battle_id = await self.next_id()
        roster = sorted(start.player_ids)

        async def work(cur) -> tuple[Message, bool]:
            now = await self._db_now(cur)
            fences = await self._lock_fences_tx(cur, roster)
            owners = {pid: await self._ticket_owner_tx(cur, pid, fences[pid], start.caller) for pid in roster}
            check_role_fences(
                fences, [(pid, *owner) for pid, owner in owners.items()], has_directory=self.role_states is not None
            )
            started_battle_id, cancelled = await self._lock_direct_intent_tx(
                cur, start.intent_key, start.payload, now, cancelled=False
            )
            if cancelled:
                raise MatchBusinessError(ERR_MATCH_CANCEL_TOO_LATE)
            if started_battle_id:
                return await self._read_formation(cur, started_battle_id), False
            if start.window_ms is not None and not start.window_ms[0] <= now < start.window_ms[1]:
                raise ActivityOutsideWindowError(f"outside activity window kind={start.kind}")
            for pid in roster:
                ticket = await self._lock_ticket_tx(cur, pid)
                if ticket_blocks_player(ticket, now):
                    raise DirectMemberOccupiedError(pid, queued=int(ticket.state) == TICKET_STATE_QUEUED)
                if await self._occupied_tx(cur, pid, now, own_trial=start.kind == DIRECT_KIND_GUILD_TRIAL):
                    raise DirectMemberOccupiedError(pid)
            match = None
            if start.kind == DIRECT_KIND_TOURNAMENT:
                match = await lock_launch(self._tournament_tx(cur), start)
            formation, tickets = build_direct_formation(
                self.protocol, start, battle_id=battle_id, now_ms=now, owners=owners,
                battle_node=battle_node, battle_deadline_ms=battle_deadline_ms,
            )
            for ticket in tickets:
                await self._insert_ticket_tx(cur, ticket)
            await self._insert_formation_tx(cur, formation)
            await cur.execute(
                f"UPDATE `match_direct_intent` SET `battle_id`=%s WHERE {_DIRECT_INTENT_KEY}",
                (battle_id, *start.intent_key),
            )
            if match is not None:
                await bind_launch(self._tournament_tx(cur), match, battle_id, now)
            return formation, True

        return await self._run_tx(work)

    async def cancel_direct_battle(
        self, key: tuple[int, int, int, int], payload: bytes
    ) -> tuple[int, bool, int, int]:
        """还没开的局记成永久取消；已经开了的回它现在的状态。返回 (battle_id, 是否已取消, 成局状态, 终局结论)。"""

        async def work(cur) -> tuple[int, bool, int, int]:
            battle_id, cancelled = await self._lock_direct_intent_tx(
                cur, key, payload, await self._db_now(cur), cancelled=True
            )
            if cancelled:
                return 0, True, 0, OUTCOME_DECISION_UNKNOWN
            formation = await self._read_formation(cur, battle_id)
            await cur.execute("SELECT `decision` FROM `match_battle_completion` WHERE `battle_id`=%s", (battle_id,))
            row = await cur.fetchone()
            return battle_id, False, int(formation.state), int(row[0]) if row else OUTCOME_DECISION_UNKNOWN

        return await self._run_tx(work)

    async def active_battle_id_of(self, player_id: int) -> int:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `state`,`formation_id` FROM `match_authority_ticket` WHERE `player_id`=%s",
                    (int(player_id),),
                )
                row = await cur.fetchone()
                if row and int(row[0]) in (TICKET_STATE_FORMING, TICKET_STATE_READY):
                    return int(row[1])
                return 0

    # -- Battle Outcome, Terminal Decision & Outbox ---------------------------------------------------

    async def commit_battle_outcome(self, req: Message) -> int:
        battle_id = int(req.battle_id)
        if not battle_id or not req.placement_operation_id or not req.target_instance_id:
            raise BattleOutcomeOriginalError("incomplete CommitBattleOutcomeRequest")
        raw_payload = bytes(req.raw_result_payload)
        try:
            event = validate_terminal_payload(self.protocol, raw_payload)
            orig_err = None
        except ValueError as exc:
            event = None
            orig_err = exc
        digest = hashlib.sha256(raw_payload).digest()

        async def work(cur) -> int:
            # 护栏行最先锁，和其余写入同一个次序；归属留到下面核，重放的终局只回原来的结论
            if (seen := await self._read_formation(cur, battle_id)) is not None:
                await self._lock_fences_tx(cur, [int(m.player_id) for m in seen.members])
            # 成局行兼作这一局的终局锁：终局行还不存在时锁不住，两份终局会同时看见「没有」
            await cur.execute(f"SELECT {_FORMATION_COLS} FROM `match_formation` WHERE `battle_id`=%s FOR UPDATE", (battle_id,))
            frow = await cur.fetchone()
            await cur.execute(
                "SELECT `decision`,`payload_digest`,`placement_operation_id`,`target_instance_id` "
                "FROM `match_battle_completion` WHERE `battle_id`=%s",
                (battle_id,),
            )
            old = await cur.fetchone()
            if old and int(old[0]) != OUTCOME_DECISION_UNKNOWN:
                dec = int(old[0])
                if dec == OUTCOME_DECISION_ABORT:
                    return OUTCOME_DECISION_ABORT
                # 只比摘要：原件过了保留期会清掉
                if (
                    dec == OUTCOME_DECISION_COMPLETE
                    and _to_str(old[2]) == req.placement_operation_id
                    and _to_str(old[3]) == req.target_instance_id
                    and _to_bytes(old[1]) == digest
                ):
                    return OUTCOME_DECISION_COMPLETE
                raise BattleOutcomeOriginalError("replayed outcome differs from committed COMPLETE")

            if orig_err is not None or event is None:
                raise BattleOutcomeOriginalError(str(orig_err))
            if not frow:
                raise BattleOutcomeOriginalError("formation not found")
            f = self._scan_formation(frow)
            if (
                f.operation_id != req.placement_operation_id
                or f.target_instance_id != req.target_instance_id
                or int(f.state) == FORMATION_STATE_ABORTED
            ):
                raise BattleOutcomeOriginalError("formation identity or state mismatch")
            try:
                create_req = validate_terminal_against_formation(self.protocol, f, event)
            except ValueError as exc:
                raise BattleOutcomeOriginalError(str(exc)) from exc

            tickets = {int(t.player_id): t for t in await self._lock_tickets_tx(cur, [int(m.player_id) for m in f.members])}
            for m in f.members:
                pid = int(m.player_id)
                tk = tickets.get(pid)
                if (
                    tk is None
                    or tk.ticket != m.ticket
                    or int(tk.formation_id) != battle_id
                    or int(tk.state) not in (TICKET_STATE_FORMING, TICKET_STATE_READY)
                    or not tk.owner_account
                    or int(tk.owner_revision) == 0
                ):
                    raise BattleOutcomeOriginalError(f"ticket invalid player={pid}")
            await self._check_fences_tx(
                cur, [(pid, tickets[pid].owner_account, int(tickets[pid].owner_revision)) for pid in tickets]
            )

            now = await self._db_now(cur)
            await cur.execute(
                "INSERT INTO `match_battle_completion`(`battle_id`,`raw_payload`,`payload_digest`,`format_version`,"
                "`archived_ms`,`source_topic`,`source_partition`,`source_offset`,`decision`,`source_kind`,"
                "`placement_operation_id`,`target_instance_id`,`outcome_protocol_version`,`result_published`,`next_retry_ms`) "
                "VALUES (%s,UNHEX(%s),UNHEX(%s),1,%s,'',0,0,%s,%s,%s,%s,1,0,%s)",
                (
                    battle_id, _hex(raw_payload), _hex(digest), now, OUTCOME_DECISION_COMPLETE,
                    COMPLETION_SOURCE_BATTLE_RPC, f.operation_id, f.target_instance_id, now,
                ),
            )
            for settlement in event.settlements:
                await self._insert_settlement_tx(cur, settlement, tickets[int(settlement.player_id)], now)

            has_replay = req.HasField("replay") and bool(req.replay.payload)
            member_ids = [int(p.player_id) for p in create_req.players]
            if has_replay:
                env_bytes = req.replay.SerializeToString(deterministic=True)
                await cur.execute(
                    "REPLACE INTO `match_battle_report`(`battle_id`,`created_ms`,`match_mode`,`battle_config_id`,"
                    "`envelope`,`envelope_digest`,`ref_count`) VALUES (%s,%s,%s,%s,UNHEX(%s),UNHEX(%s),%s)",
                    (battle_id, now, int(f.mode), int(f.config_id), _hex(env_bytes), _hex(hashlib.sha256(env_bytes).digest()), len(member_ids)),
                )
            summary_bytes = build_battle_report_summary(
                self.protocol, create_req, event, has_replay=has_replay
            ).SerializeToString(deterministic=True)
            for pid in member_ids:
                await cur.execute(
                    "REPLACE INTO `match_player_battle_report`(`player_id`,`created_ms`,`battle_id`,`summary`) "
                    "VALUES (%s,%s,%s,UNHEX(%s))",
                    (pid, now, battle_id, _hex(summary_bytes)),
                )
            if f.tactical_puzzle_context:
                await record_puzzle_outcome(self._row_tx(cur), self.protocol, f, event)

            await cur.execute(
                "UPDATE `match_formation` SET `state`=%s,`retry_at_ms`=%s WHERE `battle_id`=%s",
                (FORMATION_STATE_CREATED, TERMINAL_OUTCOME_NO_RETRY_MS, battle_id),
            )
            for pid in tickets:
                await cur.execute(
                    "UPDATE `match_authority_ticket` SET `state`=%s WHERE `player_id`=%s AND `formation_id`=%s AND `state`=%s",
                    (TICKET_STATE_READY, pid, battle_id, TICKET_STATE_FORMING),
                )
            return OUTCOME_DECISION_COMPLETE

        return await self._run_tx(work)

    async def _insert_settlement_tx(self, cur, settlement: Message, ticket: Message, now: int) -> None:
        """写一名成员的个人结算原件，归属取成局时的原票。"""
        body = settlement.SerializeToString(deterministic=True)
        await cur.execute(
            "INSERT INTO `match_battle_settlement_source`(`battle_id`,`player_id`,`settlement_proto`,"
            "`payload_digest`,`archived_ms`,`owner_account`,`owner_revision`,`issued_at_ms`,"
            "`inbox_seq`,`inbox_state`,`dispatch_state`,`next_retry_ms`) "
            "VALUES (%s,%s,UNHEX(%s),UNHEX(%s),%s,%s,%s,%s,0,0,%s,%s)",
            (
                int(settlement.battle_id), int(settlement.player_id), _hex(body), _hex(hashlib.sha256(body).digest()), now,
                ticket.owner_account, int(ticket.owner_revision), now, SETTLEMENT_DISPATCH_PENDING, now,
            ),
        )

    async def commit_battle_abort(
        self, battle_id: int, source_kind: int, *, manual_audit: dict | None = None
    ) -> int:
        async def work(cur) -> int:
            await cur.execute(f"SELECT {_FORMATION_COLS} FROM `match_formation` WHERE `battle_id`=%s FOR UPDATE", (battle_id,))
            frow = await cur.fetchone()
            await cur.execute("SELECT `decision` FROM `match_battle_completion` WHERE `battle_id`=%s", (battle_id,))
            old = await cur.fetchone()
            if old and int(old[0]) != OUTCOME_DECISION_UNKNOWN:
                return int(old[0])
            if not frow:
                raise StoreUnavailableError(f"formation missing battle={battle_id}")
            f = self._scan_formation(frow)
            if manual_audit is not None and formation_digest(f) != manual_audit["formation_digest_before"]:
                return OUTCOME_DECISION_UNKNOWN
            now = await self._db_now(cur)
            await cur.execute(
                "INSERT INTO `match_battle_completion`(`battle_id`,`raw_payload`,`payload_digest`,`format_version`,"
                "`archived_ms`,`source_topic`,`source_partition`,`source_offset`,`decision`,`source_kind`,"
                "`placement_operation_id`,`target_instance_id`,`outcome_protocol_version`,`result_published`,`next_retry_ms`) "
                "VALUES (%s,UNHEX(''),UNHEX(''),0,%s,'',0,0,%s,%s,%s,%s,%s,1,%s)",
                (
                    battle_id, now, OUTCOME_DECISION_ABORT, source_kind, f.operation_id, f.target_instance_id,
                    int(f.outcome_protocol_version), now,
                ),
            )
            await cur.execute(
                "UPDATE `match_formation` SET `state`=%s,`retry_at_ms`=%s WHERE `battle_id`=%s",
                (FORMATION_STATE_ABORTED, TERMINAL_OUTCOME_NO_RETRY_MS, battle_id),
            )
            settlements = void_settlements(self.protocol, f, now)
            tickets = {int(t.player_id): t for t in await self._lock_tickets_tx(cur, list(settlements))}
            for m in f.members:
                pid = int(m.player_id)
                tk = tickets.get(pid)
                if tk is None or tk.ticket != m.ticket or int(tk.formation_id) != battle_id:
                    logger.error("match void settlement skipped, no original ticket battle_id=%d player_id=%d", battle_id, pid)
                    continue
                await cur.execute("UPDATE `match_authority_ticket` SET `state`=%s WHERE `player_id`=%s", (TICKET_STATE_DONE, pid))
                await self._insert_settlement_tx(cur, settlements[pid], tk, now)
            await void_ranked_battle(self._row_tx(cur), self.protocol, f)
            await release_battle(self._tournament_tx(cur), f, GAME_VOIDED, self.tournament_intermission_ms)
            if manual_audit is not None:
                await cur.execute(
                    "INSERT INTO `match_manual_resolution`(`battle_id`,`action`,`formation_class`,`failed_check`,"
                    "`operator_name`,`reason`,`resolved_ms`,`formation_digest_before`,`formation_before`,"
                    "`tickets_before`,`effective_deadline_ms`,`replica_instance`,`approval_id`,`approver`) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,UNHEX(%s),UNHEX(%s),%s,%s,%s,%s)",
                    (
                        battle_id, manual_audit.get("action", 3), manual_audit.get("formation_class", 0),
                        manual_audit.get("failed_check", ""), manual_audit.get("operator_name", ""),
                        manual_audit.get("reason", ""), now, manual_audit.get("formation_digest_before", ""),
                        _hex(manual_audit.get("formation_before", b"")), _hex(manual_audit.get("tickets_before", b"")),
                        manual_audit.get("effective_deadline_ms", 0), manual_audit.get("replica_instance", ""),
                        manual_audit.get("approval_id", ""), manual_audit.get("approver", ""),
                    ),
                )
            return OUTCOME_DECISION_ABORT

        return await self._run_tx(work)

    async def get_battle_completion(self, battle_id: int) -> tuple[int, bytes]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `decision`,`raw_payload` FROM `match_battle_completion` WHERE `battle_id`=%s",
                    (battle_id,),
                )
                row = await cur.fetchone()
                if not row or int(row[0]) == OUTCOME_DECISION_UNKNOWN:
                    return OUTCOME_DECISION_UNKNOWN, b""
                dec = int(row[0])
                return dec, _to_bytes(row[1]) if dec == OUTCOME_DECISION_COMPLETE else b""

    async def get_battle_terminal_state(self, battle_id: int) -> tuple[int, bool]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT `decision` FROM `match_battle_completion` WHERE `battle_id`=%s", (battle_id,))
                row = await cur.fetchone()
                if row and int(row[0]) != OUTCOME_DECISION_UNKNOWN:
                    return int(row[0]), False
                await cur.execute(f"SELECT {_FORMATION_COLS} FROM `match_formation` WHERE `battle_id`=%s", (battle_id,))
                frow = await cur.fetchone()
                if not frow:
                    return OUTCOME_DECISION_UNKNOWN, False
                f = self._scan_formation(frow)
                if int(f.state) not in (FORMATION_STATE_PERSISTED, FORMATION_STATE_UNKNOWN, FORMATION_STATE_CREATED):
                    return OUTCOME_DECISION_UNKNOWN, False
                try:
                    completable_original(self.protocol, f)
                    return OUTCOME_DECISION_UNKNOWN, True
                except ValueError:
                    return OUTCOME_DECISION_UNKNOWN, False

    async def due_outcome_results(self, stamp_ms: int, limit: int) -> list[CompletionOutboxRow]:
        mine, shards = await self.owned_rows(OUTCOME_RESULT, "`battle_id`")
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `battle_id`,`raw_payload`,`payload_digest`,`next_retry_ms` FROM `match_battle_completion` "
                    f"WHERE `decision`=1 AND `result_published`=0 AND `next_retry_ms`<=%s AND {mine} "
                    "ORDER BY `next_retry_ms`,`battle_id` LIMIT %s",
                    (stamp_ms, *shards, limit),
                )
                return [
                    CompletionOutboxRow(int(r[0]), _to_bytes(r[1]), _to_bytes(r[2]), int(r[3]))
                    for r in await cur.fetchall()
                ]

    async def claim_outcome_result(self, battle_id: int, prev_retry_ms: int, lease_ms: int) -> bool:
        async def work(cur) -> bool:
            await cur.execute(
                "UPDATE `match_battle_completion` SET `next_retry_ms`=%s "
                "WHERE `battle_id`=%s AND `decision`=1 AND `result_published`=0 AND `next_retry_ms`=%s",
                (lease_ms, battle_id, prev_retry_ms),
            )
            return cur.rowcount > 0

        return await self._run_tx(work)

    async def mark_outcome_result_published(self, battle_id: int, lease_ms: int) -> None:
        async def work(cur):
            await cur.execute(
                "UPDATE `match_battle_completion` SET `result_published`=1 "
                "WHERE `battle_id`=%s AND `decision`=1 AND `result_published`=0 AND `next_retry_ms`=%s",
                (battle_id, lease_ms),
            )

        await self._run_tx(work)

    async def due_settlement_sources(
        self, stamp_ms: int, first_limit: int, waiting_limit: int
    ) -> list[SettlementOutboxRow]:
        mine, shards = await self.owned_rows(OUTCOME_SETTLEMENT, "`player_id`")
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                out: list[SettlementOutboxRow] = []
                # 按 inbox_state（0 = 未入箱，1 = 已入箱待 APPLIED）分两页：它和「inbox_seq 是否为 0」同一条语句写、始终一致，
                # 且是扫描索引 (dispatch_state, inbox_state, next_retry_ms, …) 的第二列；按 inbox_seq 分要逐行回表翻过等待行。
                for inbox_state, lim in ((0, first_limit), (1, waiting_limit)):
                    await cur.execute(
                        f"SELECT {_SETTLEMENT_COLS} FROM `match_battle_settlement_source` "
                        "WHERE `dispatch_state`=1 AND `inbox_state`=%s "
                        f"AND `next_retry_ms`<=%s AND {mine} ORDER BY `next_retry_ms`,`battle_id`,`player_id` LIMIT %s",
                        (inbox_state, stamp_ms, *shards, lim),
                    )
                    out.extend(self._scan_settlement(r) for r in await cur.fetchall())
                return out

    async def oldest_undelivered_settlement_ms(self) -> int:
        async with portal_sql.connection(self.pool) as conn, conn.cursor() as cur:
            await cur.execute(
                "SELECT MIN(`issued_at_ms`) FROM (SELECT `issued_at_ms` FROM `match_battle_settlement_source` "
                "WHERE `dispatch_state`=1 AND `inbox_state`=0 ORDER BY `next_retry_ms` LIMIT 10000) AS `head`"
            )
            return int((await cur.fetchone())[0] or 0)

    @staticmethod
    def _scan_settlement(r) -> SettlementOutboxRow:
        return SettlementOutboxRow(
            int(r[0]), int(r[1]), _to_bytes(r[2]), _to_bytes(r[3]), _to_str(r[4]),
            int(r[5]), int(r[6]), int(r[7]), int(r[8]), int(r[9]), int(r[10]),
        )

    async def get_settlement_source(self, battle_id: int, player_id: int) -> SettlementOutboxRow | None:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_SETTLEMENT_COLS} FROM `match_battle_settlement_source` "
                    "WHERE `battle_id`=%s AND `player_id`=%s",
                    (battle_id, player_id),
                )
                row = await cur.fetchone()
                return self._scan_settlement(row) if row else None

    async def claim_settlement_source(
        self, battle_id: int, player_id: int, prev_retry_ms: int, lease_ms: int
    ) -> bool:
        async def work(cur) -> bool:
            await cur.execute(
                "UPDATE `match_battle_settlement_source` SET `next_retry_ms`=%s "
                "WHERE `battle_id`=%s AND `player_id`=%s AND `dispatch_state`=1 AND `next_retry_ms`=%s",
                (lease_ms, battle_id, player_id, prev_retry_ms),
            )
            return cur.rowcount > 0

        return await self._run_tx(work)

    async def update_settlement_source(
        self,
        battle_id: int,
        player_id: int,
        lease_ms: int,
        *,
        inbox_seq: int,
        inbox_state: int,
        dispatch_state: int,
        next_retry_ms: int,
    ) -> bool:
        async def work(cur) -> bool:
            await cur.execute(
                "UPDATE `match_battle_settlement_source` SET `inbox_seq`=%s,`inbox_state`=%s,"
                "`dispatch_state`=%s,`next_retry_ms`=%s,`settlement_proto`=IF(%s,'',`settlement_proto`) "
                "WHERE `battle_id`=%s AND `player_id`=%s "
                "AND `dispatch_state`=1 AND `next_retry_ms`=%s AND (`inbox_seq`=0 OR `inbox_seq`=%s)",
                (
                    inbox_seq, inbox_state, dispatch_state, next_retry_ms, int(dispatch_state != SETTLEMENT_DISPATCH_PENDING),
                    battle_id, player_id, lease_ms, inbox_seq,
                ),
            )
            if cur.rowcount == 0 or dispatch_state != SETTLEMENT_DISPATCH_APPLIED:
                return False
            await cur.execute(
                "SELECT `owner_account`,`owner_revision` FROM `match_battle_settlement_source` "
                "WHERE `battle_id`=%s AND `player_id`=%s",
                (battle_id, player_id),
            )
            row = await cur.fetchone()
            await cur.execute(
                "UPDATE `match_authority_ticket` SET `state`=%s WHERE `player_id`=%s AND `formation_id`=%s "
                "AND `state`=%s AND `owner_account`=%s AND `owner_revision`=%s",
                (TICKET_STATE_DONE, player_id, battle_id, TICKET_STATE_READY, _to_str(row[0]), int(row[1])),
            )
            return cur.rowcount > 0

        return await self._run_tx(work)

    async def waiting_settlements_of(self, player_id: int) -> list[SettlementOutboxRow]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    f"SELECT {_SETTLEMENT_COLS} FROM `match_battle_settlement_source` WHERE `player_id`=%s "
                    "AND `dispatch_state`=%s AND `inbox_seq`>0 ORDER BY `battle_id` LIMIT %s",
                    (player_id, SETTLEMENT_DISPATCH_PENDING, SETTLEMENT_CONFIRM_LIMIT),
                )
                return [self._scan_settlement(r) for r in await cur.fetchall()]

    # -- Battle Reports -------------------------------------------------------------------------------

    async def list_battle_reports(self, player_id: int) -> list[Message]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `summary` FROM `match_player_battle_report` WHERE `player_id`=%s "
                    "ORDER BY `created_ms` DESC,`battle_id` DESC LIMIT %s",
                    (player_id, MAX_BATTLE_REPORTS),
                )
                return [self.protocol.parse("match.BattleReportSummary", _to_bytes(r[0])) for r in await cur.fetchall()]

    async def get_battle_report(self, player_id: int, battle_id: int, *, allow_public: bool = False) -> Message:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                if not allow_public:
                    await cur.execute(
                        "SELECT 1 FROM `match_player_battle_report` WHERE `player_id`=%s AND `battle_id`=%s LIMIT 1",
                        (player_id, battle_id),
                    )
                    if not await cur.fetchone():
                        raise MatchBusinessError(ERR_MATCH_BATTLE_REPORT_NOT_FOUND)
                await cur.execute("SELECT `envelope` FROM `match_battle_report` WHERE `battle_id`=%s", (battle_id,))
                row = await cur.fetchone()
                if not row or not _to_bytes(row[0]):
                    raise MatchBusinessError(ERR_MATCH_BATTLE_REPORT_NOT_FOUND)
                return self.protocol.parse("BattleReplayEnvelope", _to_bytes(row[0]))

    # -- Spectator ------------------------------------------------------------------------------------

    async def get_spectator(self, player_id: int) -> Message | None:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `player_id`,`operation_id`,`battle_id`,`target_endpoint`,`target_instance_id`,"
                    "`state`,`request_payload`,`owner_account`,`owner_revision`,`add_request`,`updated_ms`,"
                    "`request_high`,`request_low` FROM `match_spectator` WHERE `player_id`=%s",
                    (player_id,),
                )
                r = await cur.fetchone()
                if not r:
                    return None
                return self.protocol.message(
                    "match.MatchSpectatorRecord",
                    player_id=int(r[0]), operation_id=_to_str(r[1]), battle_id=int(r[2]),
                    target_endpoint=_to_str(r[3]), target_instance_id=_to_str(r[4]), state=int(r[5]),
                    request_payload=_to_bytes(r[6]), owner_account=_to_str(r[7]), owner_revision=int(r[8]),
                    add_request=_to_bytes(r[9]), updated_ms=int(r[10]), request_high=int(r[11]), request_low=int(r[12]),
                )

    async def prepare_spectator(
        self,
        caller: CallerIdentity,
        battle_id: int,
        operation_id: str,
        target_endpoint: str,
        target_instance_id: str,
        request_payload: bytes,
        add_request: bytes,
        request_id: str,
    ) -> Message:
        h, l = uuid_to_pair(request_id) if is_valid_uuid(request_id) else (0, 0)

        async def work(cur) -> Message:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            now = await self._db_now(cur)
            if ticket_blocks_player(await self._lock_ticket_tx(cur, caller.player_id), now):
                raise MatchBusinessError(ERR_MATCH_SPECTATE_WHILE_QUEUED)
            await cur.execute(
                "REPLACE INTO `match_spectator`(`player_id`,`operation_id`,`battle_id`,`target_endpoint`,"
                "`target_instance_id`,`state`,`request_payload`,`owner_account`,`owner_revision`,"
                "`add_request`,`updated_ms`,`request_high`,`request_low`) "
                "VALUES (%s,%s,%s,%s,%s,%s,UNHEX(%s),%s,%s,UNHEX(%s),%s,%s,%s)",
                (
                    caller.player_id, operation_id, battle_id, target_endpoint, target_instance_id,
                    SPECTATOR_STATE_PENDING_ADD, _hex(request_payload), caller.account, caller.owner_revision,
                    _hex(add_request), now, h, l,
                ),
            )
            return self.protocol.message(
                "match.MatchSpectatorRecord",
                player_id=caller.player_id, operation_id=operation_id, battle_id=battle_id,
                target_endpoint=target_endpoint, target_instance_id=target_instance_id,
                state=SPECTATOR_STATE_PENDING_ADD, request_payload=request_payload,
                owner_account=caller.account, owner_revision=caller.owner_revision,
                add_request=add_request, updated_ms=now, request_high=h, request_low=l,
            )

        return await self._run_tx(work)

    async def commit_spectator(self, player_id: int, operation_id: str) -> None:
        async def work(cur):
            now = await self._db_now(cur)
            await cur.execute(
                "UPDATE `match_spectator` SET `state`=%s,`updated_ms`=%s "
                "WHERE `player_id`=%s AND `operation_id`=%s AND `state`<>%s",  # 登记途中去排队已经退出了的，不能又变回观战中
                (SPECTATOR_STATE_ACTIVE, now, player_id, operation_id, SPECTATOR_STATE_CLOSED),
            )

        await self._run_tx(work)

    async def close_spectator(self, player_id: int, operation_id: str) -> None:
        async def work(cur):
            now = await self._db_now(cur)
            if operation_id:
                await cur.execute(
                    "UPDATE `match_spectator` SET `state`=%s,`updated_ms`=%s WHERE `player_id`=%s AND `operation_id`=%s",
                    (SPECTATOR_STATE_CLOSED, now, player_id, operation_id),
                )
            else:
                await cur.execute(
                    "UPDATE `match_spectator` SET `state`=%s,`updated_ms`=%s WHERE `player_id`=%s",
                    (SPECTATOR_STATE_CLOSED, now, player_id),
                )

        await self._run_tx(work)

    # -- Stranded Formations --------------------------------------------------------------------------

    async def _build_stranded_sql(self, cur, f: Message, now: int, *, include_tickets: bool) -> StrandedFormationEntry:
        f_class, failed_check, create_req = classify_stranded_formation(self.protocol, f)
        eff_dl = effective_deadline_ms(f, create_req)
        await cur.execute(
            "SELECT `decision`,`source_kind` FROM `match_battle_completion` WHERE `battle_id`=%s",
            (int(f.battle_id),),
        )
        crow = await cur.fetchone()
        has_term = crow is not None
        term_dec = int(crow[0]) if crow else OUTCOME_DECISION_UNKNOWN
        term_src = int(crow[1]) if crow else 0
        refusal = ""
        if has_term and term_dec != OUTCOME_DECISION_UNKNOWN:
            refusal = "already_resolved"
        elif f_class == 1:
            refusal = "auto_recoverable"
        elif now < eff_dl + TERMINAL_OUTCOME_GRACE_MS:
            refusal = "deadline_not_elapsed"
        tickets: list[Message] = []
        if include_tickets:
            for m in f.members:
                await cur.execute(f"SELECT {_TICKET_COLS} FROM `match_authority_ticket` WHERE `player_id`=%s", (int(m.player_id),))
                trow = await cur.fetchone()
                if trow:
                    tickets.append(self._scan_ticket(trow))
        return StrandedFormationEntry(
            formation=f, formation_class=f_class, failed_check=failed_check, create_req=create_req,
            effective_deadline_ms=eff_dl, has_terminal_row=has_term, terminal_decision=term_dec,
            terminal_source_kind=term_src, digest=formation_digest(f), refusal=refusal, tickets=tuple(tickets),
        )

    async def list_stranded_formations(
        self, after_battle_id: int, limit: int
    ) -> tuple[list[StrandedFormationEntry], int, int]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                now = await self._db_now(cur)
                await cur.execute(
                    f"SELECT {_FORMATION_COLS} FROM `match_formation` "
                    "WHERE `battle_id`>%s AND `state` IN (2,3,4) AND `retry_at_ms`<>%s AND LENGTH(`create_request`)>0 "
                    "ORDER BY `battle_id` ASC LIMIT %s",
                    (after_battle_id, TERMINAL_OUTCOME_NO_RETRY_MS, limit * 2 + 1),
                )
                entries: list[StrandedFormationEntry] = []
                for row in await cur.fetchall():
                    f = self._scan_formation(row)
                    entry = await self._build_stranded_sql(cur, f, now, include_tickets=False)
                    if now >= entry.effective_deadline_ms + TERMINAL_OUTCOME_GRACE_MS:
                        entries.append(entry)
                        if len(entries) >= limit + 1:
                            break
                has_more = len(entries) > limit
                page = entries[:limit]
                next_bid = int(page[-1].formation.battle_id) if (has_more and page) else 0
                return page, next_bid, now

    async def inspect_stranded_formation(self, battle_id: int) -> tuple[StrandedFormationEntry | None, int]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                now = await self._db_now(cur)
                await cur.execute(f"SELECT {_FORMATION_COLS} FROM `match_formation` WHERE `battle_id`=%s", (battle_id,))
                row = await cur.fetchone()
                if not row:
                    return None, now
                return await self._build_stranded_sql(cur, self._scan_formation(row), now, include_tickets=True), now

    # -- Battle Scripts -------------------------------------------------------------------------------

    def _scan_battle_script(self, row) -> Message:
        return self.protocol.message(
            "match.MatchBattleScriptRecord",
            script_id=int(row[0]),
            owner_player_id=int(row[1]),
            revision=int(row[2]),
            content=_to_bytes(row[3]),
            review_state=int(row[4]),
            approved_revision=int(row[5]),
            approved_content=_to_bytes(row[6]),
            reject_reason=_to_str(row[7]),
            submitted_ms=int(row[8]),
            reviewed_ms=int(row[9]),
        )

    def _scan_battle_script_loadout(self, row) -> Message:
        return self.protocol.message(
            "match.MatchBattleScriptLoadoutRecord",
            player_id=int(row[0]),
            match_mode=int(row[1]),
            battle_config_id=int(row[2]),
            origin=int(row[3]),
            official_script_id=int(row[4]),
            player_script_id=int(row[5]),
            updated_ms=int(row[6]),
        )

    async def list_battle_scripts(self, player_id: int) -> list[Message]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `script_id`,`owner_player_id`,`revision`,`content`,`review_state`,"
                    "`approved_revision`,`approved_content`,`reject_reason`,`submitted_ms`,`reviewed_ms` "
                    "FROM `match_battle_script` WHERE `owner_player_id`=%s "
                    "ORDER BY `submitted_ms` DESC, `script_id` ASC",
                    (player_id,),
                )
                return [self._scan_battle_script(r) for r in await cur.fetchall()]

    async def list_battle_script_loadout(self, player_id: int) -> list[Message]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `player_id`,`match_mode`,`battle_config_id`,`origin`,`official_script_id`,"
                    "`player_script_id`,`updated_ms` FROM `match_battle_script_loadout` "
                    "WHERE `player_id`=%s ORDER BY `match_mode` ASC, `battle_config_id` ASC",
                    (player_id,),
                )
                return [self._scan_battle_script_loadout(r) for r in await cur.fetchall()]

    async def get_approved_battle_script(self, script_id: int, owner_player_id: int) -> tuple[int, bytes]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `owner_player_id`,`approved_revision`,`approved_content` "
                    "FROM `match_battle_script` WHERE `script_id`=%s",
                    (script_id,),
                )
                row = await cur.fetchone()
                if not row or int(row[0]) != owner_player_id:
                    raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_NOT_FOUND)
                if int(row[1]) == 0:
                    raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_NOT_APPROVED)
                return int(row[1]), _to_bytes(row[2])

    async def submit_battle_script(
        self,
        caller: CallerIdentity,
        *,
        script_id: int,
        expected_revision: int,
        content: bytes,
        max_scripts: int,
    ) -> Message:
        new_id = await self.next_id() if script_id == 0 else 0

        async def work(cur) -> Message:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            now = await self._db_now(cur)
            if script_id == 0:
                await cur.execute(
                    "SELECT COUNT(*) FROM `match_battle_script` WHERE `owner_player_id`=%s",
                    (caller.player_id,),
                )
                cnt_row = await cur.fetchone()
                if cnt_row and int(cnt_row[0]) >= max_scripts:
                    raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_LIMIT_REACHED)
                await cur.execute(
                    "INSERT INTO `match_battle_script`(`script_id`,`owner_player_id`,`revision`,`content`,"
                    "`review_state`,`approved_revision`,`approved_content`,`reject_reason`,`submitted_ms`,`reviewed_ms`) "
                    "VALUES (%s,%s,1,UNHEX(%s),%s,0,UNHEX(%s),'',%s,0)",
                    (new_id, caller.player_id, _hex(content), REVIEW_STATE_PENDING, "", now),
                )
                return self.protocol.message(
                    "match.MatchBattleScriptRecord",
                    script_id=new_id,
                    owner_player_id=caller.player_id,
                    revision=1,
                    content=content,
                    review_state=REVIEW_STATE_PENDING,
                    submitted_ms=now,
                )

            await cur.execute(
                "SELECT `script_id`,`owner_player_id`,`revision`,`content`,`review_state`,"
                "`approved_revision`,`approved_content`,`reject_reason`,`submitted_ms`,`reviewed_ms` "
                "FROM `match_battle_script` WHERE `script_id`=%s FOR UPDATE",
                (script_id,),
            )
            row = await cur.fetchone()
            if not row or int(row[1]) != caller.player_id:
                raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_NOT_FOUND)
            rec = self._scan_battle_script(row)
            if int(rec.revision) != expected_revision:
                raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_REVISION_CONFLICT)
            rec.revision = int(rec.revision) + 1
            rec.content = content
            rec.review_state = REVIEW_STATE_PENDING
            rec.reject_reason = ""
            rec.submitted_ms = now
            await cur.execute(
                "UPDATE `match_battle_script` SET `revision`=%s,`content`=UNHEX(%s),`review_state`=%s,"
                "`reject_reason`='',`submitted_ms`=%s WHERE `script_id`=%s",
                (int(rec.revision), _hex(content), REVIEW_STATE_PENDING, now, script_id),
            )
            return rec

        return await self._run_tx(work)

    async def delete_battle_script(self, caller: CallerIdentity, script_id: int, expected_revision: int) -> None:
        async def work(cur) -> None:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            await cur.execute(
                "SELECT `owner_player_id`,`revision` FROM `match_battle_script` WHERE `script_id`=%s FOR UPDATE",
                (script_id,),
            )
            row = await cur.fetchone()
            if not row or int(row[0]) != caller.player_id:
                raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_NOT_FOUND)
            if int(row[1]) != expected_revision:
                raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_REVISION_CONFLICT)
            await cur.execute("DELETE FROM `match_battle_script` WHERE `script_id`=%s", (script_id,))
            await cur.execute(
                "DELETE FROM `match_battle_script_loadout` WHERE `player_id`=%s AND `player_script_id`=%s",
                (caller.player_id, script_id),
            )

        await self._run_tx(work)

    async def set_battle_script_loadout(
        self,
        caller: CallerIdentity,
        *,
        match_mode: int,
        battle_config_id: int,
        origin: int,
        official_script_id: int,
        player_script_id: int,
        max_entries: int,
    ) -> list[Message]:
        async def work(cur) -> list[Message]:
            await self._check_fence_tx(cur, caller.player_id, caller.account, caller.owner_revision)
            if origin == SCRIPT_ORIGIN_UNSPECIFIED:
                await cur.execute(
                    "DELETE FROM `match_battle_script_loadout` "
                    "WHERE `player_id`=%s AND `match_mode`=%s AND `battle_config_id`=%s",
                    (caller.player_id, match_mode, battle_config_id),
                )
            else:
                if origin == SCRIPT_ORIGIN_PLAYER:
                    await cur.execute(
                        "SELECT `owner_player_id`,`approved_revision` FROM `match_battle_script` "
                        "WHERE `script_id`=%s FOR UPDATE",
                        (player_script_id,),
                    )
                    row = await cur.fetchone()
                    if not row or int(row[0]) != caller.player_id:
                        raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_NOT_FOUND)
                    if int(row[1]) == 0:
                        raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_NOT_APPROVED)
                await cur.execute(
                    "SELECT COUNT(*) FROM `match_battle_script_loadout` "
                    "WHERE `player_id`=%s AND NOT (`match_mode`=%s AND `battle_config_id`=%s)",
                    (caller.player_id, match_mode, battle_config_id),
                )
                cnt = await cur.fetchone()
                if cnt and int(cnt[0]) >= max_entries:
                    raise MatchBusinessError(ERR_MATCH_BATTLE_SCRIPT_LOADOUT_FULL)
                now = await self._db_now(cur)
                await cur.execute(
                    "INSERT INTO `match_battle_script_loadout`(`player_id`,`match_mode`,`battle_config_id`,"
                    "`origin`,`official_script_id`,`player_script_id`,`updated_ms`) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s) ON DUPLICATE KEY UPDATE "
                    "`origin`=VALUES(`origin`),`official_script_id`=VALUES(`official_script_id`),"
                    "`player_script_id`=VALUES(`player_script_id`),`updated_ms`=VALUES(`updated_ms`)",
                    (caller.player_id, match_mode, battle_config_id, origin, official_script_id, player_script_id, now),
                )
            await cur.execute(
                "SELECT `player_id`,`match_mode`,`battle_config_id`,`origin`,`official_script_id`,"
                "`player_script_id`,`updated_ms` FROM `match_battle_script_loadout` "
                "WHERE `player_id`=%s ORDER BY `match_mode` ASC, `battle_config_id` ASC",
                (caller.player_id,),
            )
            return [self._scan_battle_script_loadout(r) for r in await cur.fetchall()]

        return await self._run_tx(work)

    async def list_pending_battle_scripts(self, limit: int) -> list[Message]:
        async with portal_sql.connection(self.pool) as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT `script_id`,`owner_player_id`,`revision`,`content`,`review_state`,"
                    "`approved_revision`,`approved_content`,`reject_reason`,`submitted_ms`,`reviewed_ms` "
                    "FROM `match_battle_script` WHERE `review_state`=%s "
                    "ORDER BY `submitted_ms` ASC, `script_id` ASC LIMIT %s",
                    (REVIEW_STATE_PENDING, limit),
                )
                return [self._scan_battle_script(r) for r in await cur.fetchall()]

    async def review_battle_script(
        self,
        *,
        script_id: int,
        revision: int,
        approve: bool,
        reviewer: str,
        reason: str,
        validate: Callable[[bytes], None] | None = None,
    ) -> None:
        async def work(cur) -> None:
            await cur.execute(
                "SELECT `script_id`,`owner_player_id`,`revision`,`content`,`review_state`,"
                "`approved_revision`,`approved_content`,`reject_reason`,`submitted_ms`,`reviewed_ms` "
                "FROM `match_battle_script` WHERE `script_id`=%s FOR UPDATE",
                (script_id,),
            )
            row = await cur.fetchone()
            if not row:
                raise BattleScriptReviewError(REVIEW_REJECT_STALE, "script not found")
            rec = self._scan_battle_script(row)
            if int(rec.revision) != revision or int(rec.review_state) != REVIEW_STATE_PENDING:
                raise BattleScriptReviewError(REVIEW_REJECT_STALE, "script revision stale or not pending")
            content = bytes(rec.content)
            if approve and validate is not None:
                try:
                    validate(content)
                except Exception as exc:
                    raise BattleScriptReviewError(REVIEW_REJECT_INVALID, str(exc)) from exc
            now = await self._db_now(cur)
            if approve:
                await cur.execute(
                    "UPDATE `match_battle_script` SET `review_state`=%s,`approved_revision`=%s,"
                    "`approved_content`=UNHEX(%s),`reject_reason`='',`reviewed_ms`=%s WHERE `script_id`=%s",
                    (REVIEW_STATE_APPROVED, revision, _hex(content), now, script_id),
                )
            else:
                await cur.execute(
                    "UPDATE `match_battle_script` SET `review_state`=%s,`reject_reason`=%s,`reviewed_ms`=%s "
                    "WHERE `script_id`=%s",
                    (REVIEW_STATE_REJECTED, reason, now, script_id),
                )
            await cur.execute(
                "INSERT INTO `match_battle_script_review`(`script_id`,`revision`,`owner_player_id`,"
                "`approved`,`reviewer`,`reason`,`reviewed_ms`,`content`) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,UNHEX(%s))",
                (script_id, revision, int(rec.owner_player_id), int(approve), reviewer, reason, now, _hex(content)),
            )

        await self._run_tx(work)
