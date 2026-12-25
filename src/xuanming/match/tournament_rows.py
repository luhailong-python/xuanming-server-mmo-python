"""群仙问道赛的库表行与行级事务：赛事逻辑只写一份，内存双生体与 SQL 各实现下面几个读写原语。

列与 ``proto/match/match_authority.proto`` 的 ``MatchTournament*Record`` 一一对应，建表语句在 ``config/match_schema.sql``。
"""

from __future__ import annotations

import copy
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, fields
from operator import attrgetter
from typing import Any

from google.protobuf.message import Message

TALLY_SHARDS = 64


class DuplicateRowError(Exception):
    """插入撞上主键或唯一键。"""


def _table(name: str, *primary_key: str, unique: tuple[str, ...] = ()):
    def wrap(cls):
        cls = dataclass(slots=True)(cls)
        cls.TABLE, cls.PK, cls.UNIQUE = name, primary_key, unique
        cls.COLUMNS = {f.name: type(f.default) for f in fields(cls)}
        return cls

    return wrap


@_table("match_tournament_season", "season_id")
class SeasonRow:
    season_id: int = 0
    season_key: str = ""
    rule_version: int = 0
    stage: int = 0
    registration_start_ms: int = 0
    qualifier_start_ms: int = 0
    knockout_start_ms: int = 0
    settle_start_ms: int = 0
    end_ms: int = 0
    battle_team_size: int = 0
    roster_max_size: int = 0
    knockout_team_count: int = 0
    champion_squad_id: int = 0
    champion_squad_name: str = ""
    champion_member_summary: str = ""
    settled_ms: int = 0
    updated_ms: int = 0
    champion_members_blob: bytes = b""
    champion_emblem_id: int = 0
    third_place_squad_id: int = 0
    third_place_squad_name: str = ""
    third_place_emblem_id: int = 0
    final_mvp_player_id: int = 0
    final_mvp_player_name: str = ""
    final_mvp_score: int = 0
    champion_honor_bits: int = 0
    knockout_ranked_count: int = 0
    settle_step: int = 0
    settle_cursor_player_id: int = 0


@_table("match_tournament_squad", "squad_id", unique=("season_id", "name_norm"))
class SquadRow:
    squad_id: int = 0
    season_id: int = 0
    name: str = ""
    name_norm: str = ""
    captain_player_id: int = 0
    state: int = 0
    member_count: int = 0
    qualifier_points: int = 0
    qualifier_played: int = 0
    qualifier_wins: int = 0
    qualifier_losses: int = 0
    qualifier_draws: int = 0
    seed_rank: int = 0
    final_rank: int = 0
    registered_ms: int = 0
    updated_ms: int = 0
    emblem_id: int = 1
    honor_bits: int = 0
    standings_key: int = 0


@_table("match_tournament_member", "season_id", "player_id")
class MemberRow:
    season_id: int = 0
    player_id: int = 0
    squad_id: int = 0
    role: int = 0
    starter_slot: int = 0
    player_name: str = ""
    zone_id: int = 0
    joined_ms: int = 0
    class_id: int = 0
    gender: int = 0
    appearance_id: str = ""


@_table("match_tournament_invite", "squad_id", "invitee_player_id")
class InviteRow:
    squad_id: int = 0
    invitee_player_id: int = 0
    season_id: int = 0
    inviter_player_id: int = 0
    state: int = 0
    created_ms: int = 0
    expires_ms: int = 0


@_table("match_tournament_match", "match_id")
class MatchRow:
    match_id: int = 0
    season_id: int = 0
    phase: int = 0
    round_index: int = 0
    slot_index: int = 0
    squad_a_id: int = 0
    squad_b_id: int = 0
    lineup_a: bytes = b""
    lineup_b: bytes = b""
    ready_a: bool = False
    ready_b: bool = False
    state: int = 0
    battle_id: int = 0
    winner_squad_id: int = 0
    outcome: int = 0
    featured_spectate: bool = False
    scheduled_start_ms: int = 0
    deadline_ms: int = 0
    finished_ms: int = 0
    updated_ms: int = 0
    best_of: int = 1
    current_game_index: int = 1
    wins_a: int = 0
    wins_b: int = 0
    current_leyline_element: int = 0
    leyline_sequence: str = ""
    intermission_deadline_ms: int = 0
    is_third_place: bool = False
    mvp_player_id: int = 0
    mvp_player_name: str = ""
    mvp_squad_id: int = 0
    mvp_score: int = 0
    mvp_damage: int = 0
    mvp_healing: int = 0
    mvp_controls: int = 0
    banned_leyline_a: int = 0
    banned_leyline_b: int = 0


@_table("match_tournament_match_game", "match_id", "game_index", unique=("battle_id",))
class MatchGameRow:
    match_id: int = 0
    game_index: int = 0
    season_id: int = 0
    phase: int = 0
    battle_id: int = 0
    leyline_element: int = 0
    winner_squad_id: int = 0
    outcome: int = 0
    finished_ms: int = 0


@_table("match_tournament_cheer", "season_id", "player_id")
class CheerRow:
    season_id: int = 0
    player_id: int = 0
    squad_id: int = 0
    rewarded: bool = False
    created_ms: int = 0


@_table("match_tournament_reward", "season_id", "player_id", "tier_kind")
class RewardRow:
    season_id: int = 0
    player_id: int = 0
    tier_kind: int = 0
    reward_id: int = 0
    squad_id: int = 0
    final_rank: int = 0
    tier_id: int = 0
    gold_amount: int = 0
    attachments: bytes = b""
    title_code: str = ""
    badge_code: str = ""
    delivery_state: int = 0
    mail_id: int = 0
    claimed_ms: int = 0
    updated_ms: int = 0
    mail_title: str = ""
    mail_body: str = ""


@_table("match_tournament_prediction", "season_id", "player_id", "match_id")
class PredictionRow:
    season_id: int = 0
    player_id: int = 0
    match_id: int = 0
    predicted_squad_id: int = 0
    round_index: int = 0
    is_third_place: bool = False
    player_name: str = ""
    result_state: int = 0
    earned_points: int = 0
    created_ms: int = 0
    updated_ms: int = 0


@_table("match_tournament_predictor", "season_id", "player_id")
class PredictorRow:
    season_id: int = 0
    player_id: int = 0
    player_name: str = ""
    total_predictions: int = 0
    hit_count: int = 0
    total_points: int = 0
    last_hit_ms: int = 0
    board_key: int = 0
    updated_ms: int = 0


@_table("match_tournament_tally", "shard_id", "season_id", "tally_kind", "subject_id")
class TallyRow:
    season_id: int = 0
    tally_kind: int = 0
    subject_id: int = 0
    shard_id: int = 0
    tally_count: int = 0
    updated_ms: int = 0


@_table("match_tournament_gate", "stripe_id", "season_id", "gate_kind")
class GateRow:
    season_id: int = 0
    gate_kind: int = 0
    stripe_id: int = 0


ROW_TYPES = (
    SeasonRow, SquadRow, MemberRow, InviteRow, MatchRow, MatchGameRow,
    CheerRow, RewardRow, PredictionRow, PredictorRow, TallyRow, GateRow,
)

_OPS = {
    "eq": ("=", lambda a, b: a == b),
    "ne": ("<>", lambda a, b: a != b),
    "lt": ("<", lambda a, b: a < b),
    "lte": ("<=", lambda a, b: a <= b),
    "gt": (">", lambda a, b: a > b),
    "gte": (">=", lambda a, b: a >= b),
    "in": ("IN", lambda a, b: a in b),
}


def _conditions(where: dict[str, Any]) -> list[tuple[str, str, Any]]:
    """``state=1``、``state__in=(1, 2)``、``updated_ms__lt=x`` 三种写法拆成 (列, 比较, 值)。"""
    out = []
    for key, value in where.items():
        column, _, op = key.partition("__")
        out.append((column, op or "eq", tuple(value) if op == "in" else value))
    return out


class TournamentTx:
    """一个赛事事务。``where`` 用列名加比较后缀（见 ``_conditions``）；``order`` 里前缀 ``-`` 表示降序。

    加锁顺序：玩家护栏（ID 升序）→ 成局与票据 → 赛季 → 闸 → 战队（ID 升序）→ 对局（ID 升序）→ 局行 →
    竞猜或助威行 → 竞猜者行 → 计数分片。成局那一侧的事务只锁对局与局行，不锁赛季与战队。
    """

    def __init__(
        self,
        now_ms: Callable[[], Awaitable[int]],
        check_owner: Callable[[int, str, int], Awaitable[None]],
        fighters: Callable[[list[int]], Awaitable[tuple[dict[int, tuple[bytes, int]], dict[int, Message]]]],
        removed_players: Callable[..., Awaitable[set[int]]],
    ) -> None:
        self.now_ms = now_ms  # 库时钟
        self.check_owner = check_owner  # 锁玩家护栏并核归属（账号、修订号留空就只查有没有注销或冻结）
        self.fighters = fighters  # 出战人的 (探测档案正文与过期时刻, 票据)
        # 这些人里已经注销的（护栏行是墓碑）；``lock=True`` 时按编号从小到大逐行锁住护栏行。没有护栏行的人从没冻结过，算没注销
        self.removed_players = removed_players

    async def get(self, cls, *key, lock: bool = False):
        rows = await self.select(cls, limit=1, lock=lock, **dict(zip(cls.PK, key, strict=True)))
        return rows[0] if rows else None

    async def update(self, row, **changes) -> None:
        for column, value in changes.items():
            setattr(row, column, value)
        await self.update_where(type(row), changes, **{c: getattr(row, c) for c in row.PK})

    async def update_rows(self, rows: list, columns: tuple[str, ...]) -> None:
        """一次写回一批已经锁住的行的这几列（每行的值各不相同时用）。"""
        for row in rows:
            await self.update(row, **{c: getattr(row, c) for c in columns})

    async def tally_sums(self, season_id: int, kind: int, subject_ids: Iterable[int]) -> dict[int, int]:
        """把各分片加总；一个分片可能是负数（改投时在别的分片加、在这个分片减），合计不会。"""
        raise NotImplementedError

    async def select(self, cls, *, order=(), limit=0, offset=0, lock=False, **where) -> list:
        raise NotImplementedError

    async def count(self, cls, **where) -> int:
        raise NotImplementedError

    async def insert(self, *rows) -> None:
        raise NotImplementedError

    async def insert_ignore(self, *rows) -> None:
        raise NotImplementedError

    async def update_where(self, cls, changes: dict[str, Any], *, limit=0, **where) -> int:
        raise NotImplementedError

    async def delete_where(self, cls, **where) -> int:
        raise NotImplementedError

    async def delete_page(self, cls, limit: int, **where) -> int:
        """至多删 ``limit`` 行，返回删掉的行数。"""
        raise NotImplementedError

    async def add_tally(self, row: TallyRow) -> None:
        raise NotImplementedError


class MemoryTournamentTx(TournamentTx):
    """内存实现：行只整条替换、读出来都是副本，所以表的浅拷贝就能当事务快照（见 ``snapshot_tables``）。"""

    def __init__(self, tables: dict[str, dict[tuple, Any]], *hooks) -> None:
        super().__init__(*hooks)
        self.tables = tables

    def _rows(self, cls) -> dict[tuple, Any]:
        return self.tables.setdefault(cls.TABLE, {})

    def _match(self, cls, where) -> list:
        conditions = [(attrgetter(c), _OPS[op][1], v) for c, op, v in _conditions(where)]
        key = tuple(where.get(c) for c in cls.PK)
        rows = self._rows(cls)
        candidates = rows.values()
        if None not in key:
            candidates = [rows[key]] if key in rows else []
        return [r for r in candidates if all(test(read(r), v) for read, test, v in conditions)]

    async def select(self, cls, *, order=(), limit=0, offset=0, lock=False, **where) -> list:
        rows = self._match(cls, where)
        # 不写次序时按主键，与 SQL 顺主键读出来的一样
        for column in reversed(order or cls.PK):
            rows.sort(key=attrgetter(column.lstrip("-")), reverse=column.startswith("-"))
        return [copy.copy(r) for r in rows[offset : offset + limit if limit else None]]

    async def count(self, cls, **where) -> int:
        return len(self._match(cls, where))

    async def insert(self, *rows) -> None:
        for row in rows:
            if self._taken(row):
                raise DuplicateRowError(row.TABLE)
            self._rows(type(row))[tuple(getattr(row, c) for c in row.PK)] = copy.copy(row)

    async def insert_ignore(self, *rows) -> None:
        for row in rows:
            if not self._taken(row):
                await self.insert(row)

    def _taken(self, row) -> bool:
        cls = type(row)
        return any(
            columns and self._match(cls, {c: getattr(row, c) for c in columns}) for columns in (cls.PK, cls.UNIQUE)
        )

    async def update_where(self, cls, changes: dict[str, Any], *, limit=0, **where) -> int:
        matched = self._match(cls, where)[: limit or None]
        for old in matched:
            new = copy.copy(old)
            for column, value in changes.items():
                setattr(new, column, value)
            self._rows(cls)[tuple(getattr(old, c) for c in cls.PK)] = new
        return len(matched)

    async def delete_where(self, cls, **where) -> int:
        matched = self._match(cls, where)
        for row in matched:
            del self._rows(cls)[tuple(getattr(row, c) for c in cls.PK)]
        return len(matched)

    async def delete_page(self, cls, limit: int, **where) -> int:
        doomed = await self.select(cls, limit=limit, **where)
        for row in doomed:
            del self._rows(cls)[tuple(getattr(row, c) for c in cls.PK)]
        return len(doomed)

    async def add_tally(self, row: TallyRow) -> None:
        old = await self.get(TallyRow, *(getattr(row, c) for c in TallyRow.PK))
        if old is None:
            await self.insert(row)
        else:
            await self.update(old, tally_count=old.tally_count + row.tally_count, updated_ms=row.updated_ms)

    async def tally_sums(self, season_id: int, kind: int, subject_ids: Iterable[int]) -> dict[int, int]:
        sums: dict[int, int] = {}
        for row in self._match(TallyRow, {"season_id": season_id, "tally_kind": kind, "subject_id__in": tuple(subject_ids)}):
            sums[row.subject_id] = sums.get(row.subject_id, 0) + row.tally_count
        return sums


def snapshot_tables(tables: dict[str, dict[tuple, Any]]) -> dict[str, dict[tuple, Any]]:
    return {name: dict(rows) for name, rows in tables.items()}


def run_unsuspended(coro):
    """内存事务从头到尾不会挂起，直接跑完取结果，好接进 ``MemoryMatchStore`` 的同步事务函数。"""
    try:
        coro.send(None)
    except StopIteration as done:
        return done.value
    coro.close()
    raise RuntimeError("tournament memory transaction must not suspend")


class SqlTournamentTx(TournamentTx):
    """SQL 实现：语句由行类型的列拼出来，值一律走参数。"""

    def __init__(self, cur, is_duplicate: Callable[[BaseException], bool], *hooks) -> None:
        super().__init__(*hooks)
        self.cur = cur
        self._is_duplicate = is_duplicate

    @staticmethod
    def _bind(value) -> tuple[str, Any]:
        """二进制按十六进制传：驱动拼不了非 UTF-8 的 bytes 参数。"""
        if isinstance(value, bytes):
            return "UNHEX(%s)", value.hex()
        return "%s", int(value) if isinstance(value, bool) else value

    def _where(self, where: dict[str, Any]) -> tuple[str, list]:
        parts, params = [], []
        for column, op, value in _conditions(where):
            if op == "in":
                # 空集合不命中任何行；拼成 IN () 是语法错误
                parts.append(f"`{column}` IN ({','.join(['%s'] * len(value))})" if value else "1=0")
                params.extend(int(v) if isinstance(v, bool) else v for v in value)
            else:
                mark, param = self._bind(value)
                parts.append(f"`{column}`{_OPS[op][0]}{mark}")
                params.append(param)
        return (" WHERE " + " AND ".join(parts) if parts else ""), params

    @staticmethod
    def _load(cls, raw):
        values = {}
        for (column, kind), value in zip(cls.COLUMNS.items(), raw, strict=True):
            if kind is str:
                values[column] = value.decode("utf-8") if isinstance(value, bytes) else value or ""
            elif kind is bytes:
                values[column] = bytes(value or b"")
            else:
                values[column] = kind(int(value or 0))
        return cls(**values)

    async def select(self, cls, *, order=(), limit=0, offset=0, lock=False, **where) -> list:
        clause, params = self._where(where)
        sql = f"SELECT {','.join(f'`{c}`' for c in cls.COLUMNS)} FROM `{cls.TABLE}`{clause}"
        if order:
            sql += " ORDER BY " + ",".join(f"`{c[1:]}` DESC" if c.startswith("-") else f"`{c}`" for c in order)
        if limit:
            sql += f" LIMIT {int(limit)}"
        if offset:
            sql += f" OFFSET {int(offset)}"
        await self.cur.execute(sql + (" FOR UPDATE" if lock else ""), params)
        return [self._load(cls, raw) for raw in await self.cur.fetchall()]

    async def count(self, cls, **where) -> int:
        clause, params = self._where(where)
        await self.cur.execute(f"SELECT COUNT(*) FROM `{cls.TABLE}`{clause}", params)
        return int((await self.cur.fetchone())[0])

    async def _insert(self, verb: str, rows, suffix: str = "") -> None:
        if not rows:
            return
        cls = type(rows[0])
        marks, params = [], []
        for row in rows:
            bound = [self._bind(getattr(row, c)) for c in cls.COLUMNS]
            marks.append(f"({','.join(m for m, _ in bound)})")
            params.extend(p for _, p in bound)
        await self.cur.execute(
            f"{verb} INTO `{cls.TABLE}`({','.join(f'`{c}`' for c in cls.COLUMNS)}) VALUES {','.join(marks)}{suffix}", params
        )

    async def insert(self, *rows) -> None:
        try:
            await self._insert("INSERT", rows)
        except Exception as exc:
            if self._is_duplicate(exc):
                raise DuplicateRowError(rows[0].TABLE) from exc
            raise

    async def insert_ignore(self, *rows) -> None:
        await self._insert("INSERT IGNORE", rows)

    async def update_where(self, cls, changes: dict[str, Any], *, limit=0, **where) -> int:
        clause, params = self._where(where)
        if limit:
            clause += f" LIMIT {int(limit)}"
        bound = [(c, *self._bind(v)) for c, v in changes.items()]
        await self.cur.execute(
            f"UPDATE `{cls.TABLE}` SET {','.join(f'`{c}`={mark}' for c, mark, _ in bound)}{clause}",
            [p for _, _, p in bound] + params,
        )
        return self.cur.rowcount

    async def delete_where(self, cls, **where) -> int:
        clause, params = self._where(where)
        await self.cur.execute(f"DELETE FROM `{cls.TABLE}`{clause}", params)
        return self.cur.rowcount

    async def delete_page(self, cls, limit: int, **where) -> int:
        clause, params = self._where(where)
        await self.cur.execute(f"DELETE FROM `{cls.TABLE}`{clause} LIMIT {int(limit)}", params)
        return self.cur.rowcount

    async def update_rows(self, rows: list, columns: tuple[str, ...]) -> None:
        # 行都锁着、一定在，只会走改的那一半；写成多行 INSERT 是为了一条语句改完一批，逐行改一批要几百次往返
        await self._insert(
            "INSERT", rows, " ON DUPLICATE KEY UPDATE " + ",".join(f"`{c}`=VALUES(`{c}`)" for c in columns)
        )

    async def add_tally(self, row: TallyRow) -> None:
        await self._insert(
            "INSERT", [row],
            " ON DUPLICATE KEY UPDATE `tally_count`=`tally_count`+VALUES(`tally_count`),`updated_ms`=VALUES(`updated_ms`)",
        )

    async def tally_sums(self, season_id: int, kind: int, subject_ids: Iterable[int]) -> dict[int, int]:
        clause, params = self._where({
            "shard_id__in": range(TALLY_SHARDS), "season_id": season_id, "tally_kind": kind,
            "subject_id__in": tuple(subject_ids),
        })
        await self.cur.execute(
            f"SELECT `subject_id`,SUM(`tally_count`) FROM `{TallyRow.TABLE}`{clause} GROUP BY `subject_id`", params
        )
        return {int(subject): int(total) for subject, total in await self.cur.fetchall()}
