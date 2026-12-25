"""全库 Schema 校验与幂等迁移工具（对应 Go 侧 ``schemamigrate``）。

建表只由 ``python -m xuanming schemamigrate`` 做，常驻服务启动时只核对、不建表：

1. 词法与结构级解析 ``config/*_schema.sql``：全部 ``CREATE TABLE``，以及建表后要有的种子行（``INSERT IGNORE``）；
2. ``read_drift`` 只读地比对实库与声明：缺的表、缺的列、列类型、主键、索引，TiDB 上再核聚簇与分区；
3. ``apply_plan`` 补建缺的表和列、写种子行、在 TiDB 上设表属性并预切。它补不了的差异（类型、主键、索引、聚簇、分区）
   只报出来并给出改法，命令以退出码 4 结束；
4. ``require_schema`` 给常驻服务启动时用：有差异、读库出错或超过 30 秒都拒绝启动，并给出补救命令。
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import logging
import re
import sys
import tomllib
from collections.abc import Awaitable, Callable, Collection, Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path

import pymysql

from ..data_service.shards import (
    directory_databases,
    ledger_database,
    require_shard_row,
    shard_schema,
    valid_shard_count,
)
from ..portal_sql import STRICT_MODE

logger = logging.getLogger(__name__)

STARTUP_CHECK_TIMEOUT_SEC = 30
DDL_TIMEOUT_SEC = 120  # 每条 DDL 单独计时，整次迁移不限时
LOCK_WAIT_SEC = 10
KILL_TIMEOUT_SEC = 10
EXIT_LOCK_BUSY = 3  # 另一处正在迁移同一个库，可以重试
EXIT_MANUAL = 4  # 有迁移补不了、要人处理的差异（与 Go schemamigrate 的退出码一致）

# 仓库内已登记的服务 Schema SQL 文件。
KNOWN_SCHEMA_FILES: tuple[str, ...] = (
    "portal_schema.sql",
    "login_schema.sql",
    "data_service_schema.sql",
    "data_service_ledger_schema.sql",
    "db_schema.sql",
    "player_inbox_schema.sql",
    "match_schema.sql",
    "chat_schema.sql",
    "mail_schema.sql",
    "rank_schema.sql",
    "friend_schema.sql",
    "payment_schema.sql",
    "trade_schema.sql",
    "guild_schema.sql",
    "mall_game_schema.sql",
    "gm_admin_schema.sql",
    "satoken_auth_schema.sql",
)

# MySQL / TiDB 标识符最大长度 64 字符，仅允许字母、数字与下划线。
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
_CREATE_HEADER_RE = re.compile(
    r"^CREATE\s+TABLE\s+(?:(?P<if_not_exists>IF\s+NOT\s+EXISTS)\s+)?"
    r"(?:`(?P<quoted>[^`]+)`|(?P<bare>[A-Za-z_][A-Za-z0-9_]*))\s*\(",
    re.IGNORECASE,
)
_LEADING_CONSTRAINT_RE = re.compile(
    r"^CONSTRAINT\s+(?:`[^`]+`|[A-Za-z_][A-Za-z0-9_]*)\s+",
    re.IGNORECASE,
)
_PRIMARY_KEY_RE = re.compile(r"^PRIMARY\s+KEY\s*\(", re.IGNORECASE)
_UNIQUE_KEY_RE = re.compile(
    r"^UNIQUE(?:\s+(?:KEY|INDEX))?(?:\s+(?:`(?P<quoted>[^`]+)`|(?P<bare>[A-Za-z_][A-Za-z0-9_]*)))?\s*\(",
    re.IGNORECASE,
)
_INDEX_RE = re.compile(
    r"^(?:KEY|INDEX)(?:\s+(?:`(?P<quoted>[^`]+)`|(?P<bare>[A-Za-z_][A-Za-z0-9_]*)))?\s*\(",
    re.IGNORECASE,
)
_CHECK_RE = re.compile(r"^CHECK\s*\(", re.IGNORECASE)
_SEED_RE = re.compile(r"^INSERT\s+IGNORE\s+INTO\s", re.IGNORECASE)
_PARTITION_RE = re.compile(r"/\*T!\s*PARTITION BY HASH\(`(\w+)`\) PARTITIONS (\d+)\s*\*/")
_COLUMN_TYPE_RE = re.compile(r"^([a-z]+)\s*(\([^)]*\))?\s*(unsigned)?", re.IGNORECASE)
_INT_TYPES = frozenset({"tinyint", "smallint", "mediumint", "int", "bigint"})
_COLUMN_HEAD_RE = re.compile(
    r"^(?:`(?P<quoted>[^`]+)`|(?P<bare>[A-Za-z_][A-Za-z0-9_]*))\s+(?P<rest>.+)$",
    re.DOTALL,
)
_INLINE_PK_RE = re.compile(r"\bPRIMARY\s+KEY\b", re.IGNORECASE)
_INDEX_COL_RE = re.compile(
    r"^(?:`(?P<quoted>[^`]+)`|(?P<bare>[A-Za-z_][A-Za-z0-9_]*))"
    r"(?:\s*\(\s*\d+\s*\))?(?:\s+(?:ASC|DESC))?$",
    re.IGNORECASE,
)


# TiDB 上建表后就切开的表：一张新表只有一个 Region，不切的话开服流量全压在一个 TiKV 上。值是首列的切点与要一起切的索引
# （None = 全部索引）。首列要在切点上均匀：发号器打散过的 63 位 ID 用 16 等分点，片号打头的按片号等分。
# 清单与 Go 的 table_placement.go、player_inbox/presplit.go、rolefence.go、db/cmd/migrate/presplit.go 一致。
_SCATTERED_ID_CUTS = tuple(i << 59 for i in range(1, 16))


# 迁移台账。建表语句、锁名都与 Go schemamigrate、go/db 相同：几个工具迁移同一个库时互斥，也看得到对方没跑完的那次。
_LEDGER = "schema_migrations"
_LEDGER_DDL = f"""CREATE TABLE IF NOT EXISTS `{_LEDGER}` (
  version BIGINT UNSIGNED NOT NULL,
  name VARCHAR(191) NOT NULL,
  checksum CHAR(64) NOT NULL,
  dirty TINYINT(1) NOT NULL DEFAULT 0,
  started_at DATETIME NOT NULL,
  finished_at DATETIME NULL,
  PRIMARY KEY (version),
  KEY idx_schema_migrations_checksum (checksum)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='db schema migration ledger'"""


def _shard_cuts(shards: int) -> tuple[int, ...]:
    return tuple(range(shards // 16, shards, shards // 16))


PRESPLIT_TABLES: dict[str, tuple[tuple[int, ...], tuple[str, ...] | None]] = {
    "role_fence": (_SCATTERED_ID_CUTS, ()),
    "player_store": (_SCATTERED_ID_CUTS, ()),
    "player_audit_outbox": (_shard_cuts(16), ()),
    "player_inbox_stream": (_shard_cuts(64), None),
    "player_inbox_item": (_shard_cuts(64), None),
    "player_inbox_audit": (_shard_cuts(64), None),
    "match_network_profile": (_SCATTERED_ID_CUTS, ()),
    "match_battle_report": (_SCATTERED_ID_CUTS, ()),
    "match_player_battle_report": (_SCATTERED_ID_CUTS, ()),
    "team_membership": (_SCATTERED_ID_CUTS, ()),
    "team_invite_index": (_SCATTERED_ID_CUTS, ("idx_team_invite_index_0",)),
    "team_application_index": (_SCATTERED_ID_CUTS, ("idx_team_application_index_0",)),
    "team_launch_role": (_SCATTERED_ID_CUTS, ("idx_team_launch_role_0",)),
    "match_ranked_unsettled": (_SCATTERED_ID_CUTS, ()),
    "match_ranked_admission_gate": (_shard_cuts(256), ()),
    "match_tournament_tally": (_shard_cuts(64), ()),
    "match_tournament_gate": (_shard_cuts(256), ()),
}
# 先插后删的队列不设禁止合并：删空的旧 Region 要靠 PD 合并回收，否则越积越多。
_MERGEABLE_PRESPLIT_TABLES = frozenset({"player_audit_outbox"})


class SchemaValidationError(ValueError):
    """Schema SQL 存在语法错误、重复定义或结构不合法。"""


class SchemaNotReadyError(RuntimeError):
    """实库的表结构与声明不一致，或核对不了：常驻服务拒绝启动。"""


@dataclass(frozen=True)
class ColumnSpec:
    """表内单个列的定义。"""

    name: str
    definition: str

    @property
    def base_type(self) -> str:
        return _normalize_type(self.definition)


@dataclass(frozen=True)
class IndexSpec:
    """表内普通索引或唯一索引的定义。"""

    name: str
    columns: tuple[str, ...]
    unique: bool = False


@dataclass(frozen=True)
class TablePlan:
    """单张表的建表迁移计划。"""

    db_name: str
    table_name: str
    columns: tuple[ColumnSpec, ...]
    primary_key: tuple[str, ...]
    indexes: tuple[IndexSpec, ...]
    sql: str
    source_file: str

    @property
    def partition(self) -> tuple[str, int] | None:
        """TiDB 上哈希分区的列与分区数；没有分区子句是 None。"""
        match = _PARTITION_RE.search(self.sql)
        return (match.group(1), int(match.group(2))) if match else None

    @property
    def idempotent_sql(self) -> str:
        """返回保证带 ``IF NOT EXISTS`` 的幂等建表语句。"""
        match = _CREATE_HEADER_RE.match(self.sql)
        if match and match.group("if_not_exists"):
            return self.sql
        return re.sub(
            r"^CREATE\s+TABLE\s+",
            "CREATE TABLE IF NOT EXISTS ",
            self.sql,
            count=1,
            flags=re.IGNORECASE,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "db_name": self.db_name,
            "table_name": self.table_name,
            "columns": [{"name": c.name, "definition": c.definition} for c in self.columns],
            "primary_key": list(self.primary_key),
            "indexes": [
                {"name": idx.name, "columns": list(idx.columns), "unique": idx.unique}
                for idx in self.indexes
            ],
            "source_file": self.source_file,
        }


@dataclass(frozen=True)
class DatabaseMigrationPlan:
    """单个逻辑库的完整 Schema 计划与确定性摘要。"""

    db_name: str
    source_file: str
    tables: tuple[TablePlan, ...]
    digest: str
    seeds: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, object]:
        return {
            "db_name": self.db_name,
            "source_file": self.source_file,
            "table_count": len(self.tables),
            "digest": self.digest,
            "tables": [t.to_dict() for t in self.tables],
        }


@dataclass(frozen=True)
class MigrationPlan:
    """多库汇总 Schema 迁移计划与全局摘要。"""

    schema_dir: str
    databases: tuple[DatabaseMigrationPlan, ...]
    digest: str

    @property
    def tables(self) -> tuple[TablePlan, ...]:
        return tuple(table for db in self.databases for table in db.tables)

    @property
    def seeds(self) -> tuple[str, ...]:
        return tuple(seed for db in self.databases for seed in db.seeds)

    @property
    def table_count(self) -> int:
        return sum(len(db.tables) for db in self.databases)

    def by_db(self, db_name: str) -> DatabaseMigrationPlan:
        normalized = _normalize_db_name(db_name)
        for db in self.databases:
            if db.db_name == normalized:
                return db
        raise KeyError(f"database plan not found: {db_name}")

    def to_dict(self) -> dict[str, object]:
        return {
            "schema_dir": self.schema_dir,
            "database_count": len(self.databases),
            "table_count": self.table_count,
            "digest": self.digest,
            "databases": [db.to_dict() for db in self.databases],
        }


@dataclass(frozen=True)
class ApplyReport:
    """``apply_plan`` 的执行结果报告。applied / pending 里是表名，补列写成 ``表名.列名``；manual 是要人处理的差异。"""

    dry_run: bool
    digest: str
    applied: tuple[str, ...]
    skipped: tuple[str, ...]
    pending: tuple[str, ...]
    statements: tuple[str, ...]
    manual: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, object]:
        return {
            "dry_run": self.dry_run,
            "digest": self.digest,
            "applied": list(self.applied),
            "skipped": list(self.skipped),
            "pending": list(self.pending),
            "statement_count": len(self.statements),
            "manual": list(self.manual),
        }


@dataclass(frozen=True)
class SchemaDrift:
    """实库与声明的差异。create、add_columns 由迁移补；manual 只报出来，每条都写明怎么改。"""

    tidb: bool
    create: tuple[TablePlan, ...]
    add_columns: tuple[tuple[str, ColumnSpec], ...]
    manual: tuple[str, ...]

    @property
    def problems(self) -> tuple[str, ...]:
        return (
            *(f"missing table {t.table_name}" for t in self.create),
            *(f"missing column {table}.{column.name}" for table, column in self.add_columns),
            *self.manual,
        )


def _normalize_type(definition: str) -> str:
    """列类型的可比形式。整数只看基本类型与有无符号（显示宽度没有意义）；其余连长度一起比，短了会写不进去。"""
    match = _COLUMN_TYPE_RE.match(definition.strip())
    base, size, unsigned = (part.lower() if part else "" for part in match.groups())
    if base in _INT_TYPES:
        return f"{base} {unsigned}".strip()
    return base + size.replace(" ", "")


def _normalize_db_name(name: str) -> str:
    cleaned = name.strip()
    if cleaned.endswith("_schema.sql"):
        cleaned = cleaned[: -len("_schema.sql")]
    return cleaned


def _collapse_sql(statement: str) -> str:
    return " ".join(statement.split())


def _compute_digest(parts: Iterable[str]) -> str:
    hasher = hashlib.sha256()
    for part in parts:
        hasher.update(part.encode("utf-8"))
        hasher.update(b"\n")
    return hasher.hexdigest()


def _strip_leading_comments(text: str) -> str:
    """剥离语句前导的纯空白与注释（保留语句内部的 TiDB 可执行注释）。"""
    n = len(text)
    i = 0
    while i < n:
        while i < n and text[i].isspace():
            i += 1
        if i >= n:
            return ""
        if text.startswith("--", i) and (i + 2 == n or text[i + 2].isspace() or text[i + 2] == "-"):
            newline = text.find("\n", i + 2)
            if newline < 0:
                return ""
            i = newline + 1
            continue
        if text[i] == "#":
            newline = text.find("\n", i + 1)
            if newline < 0:
                return ""
            i = newline + 1
            continue
        if text.startswith("/*", i):
            end = text.find("*/", i + 2)
            if end < 0:
                raise SchemaValidationError("unterminated block comment in SQL")
            i = end + 2
            continue
        break
    return text[i:].strip()


def _strip_comments_and_strings(text: str, *, mask_strings: bool = False) -> str:
    """移除注释以便做结构分析；可选把字符串字面量替换成空占位，避免注释/默认值干扰关键字识别。"""
    out: list[str] = []
    n = len(text)
    i = 0
    while i < n:
        ch = text[i]
        if ch == "'" or ch == '"':
            quote = ch
            start = i
            i += 1
            while i < n:
                if text[i] == "\\" and i + 1 < n:
                    i += 2
                    continue
                if text[i] == quote:
                    if i + 1 < n and text[i + 1] == quote:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            else:
                raise SchemaValidationError(f"unterminated string literal starting with {quote}")
            out.append("''" if mask_strings else text[start:i])
            continue
        if ch == "`":
            start = i
            i += 1
            while i < n:
                if text[i] == "`":
                    if i + 1 < n and text[i + 1] == "`":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            else:
                raise SchemaValidationError("unterminated backtick identifier")
            out.append(text[start:i])
            continue
        if text.startswith("--", i) and (i + 2 == n or text[i + 2].isspace() or text[i + 2] == "-"):
            newline = text.find("\n", i + 2)
            if newline < 0:
                break
            out.append(" ")
            i = newline + 1
            continue
        if ch == "#":
            newline = text.find("\n", i + 1)
            if newline < 0:
                break
            out.append(" ")
            i = newline + 1
            continue
        if text.startswith("/*", i):
            end = text.find("*/", i + 2)
            if end < 0:
                raise SchemaValidationError("unterminated block comment")
            out.append(" ")
            i = end + 2
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _split_sql_statements(sql_text: str, source_label: str) -> list[str]:
    """按顶层分号切分 SQL 语句，同时校验引号、注释与括号配对。"""
    statements: list[str] = []
    buf: list[str] = []
    depth = 0
    n = len(sql_text)
    i = 0

    while i < n:
        ch = sql_text[i]
        if ch in ("'", '"'):
            quote = ch
            buf.append(ch)
            i += 1
            while i < n:
                cur = sql_text[i]
                buf.append(cur)
                if cur == "\\" and i + 1 < n:
                    buf.append(sql_text[i + 1])
                    i += 2
                    continue
                if cur == quote:
                    if i + 1 < n and sql_text[i + 1] == quote:
                        buf.append(sql_text[i + 1])
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            else:
                raise SchemaValidationError(f"{source_label}: unterminated string literal")
            continue

        if ch == "`":
            buf.append(ch)
            i += 1
            while i < n:
                cur = sql_text[i]
                buf.append(cur)
                if cur == "`":
                    if i + 1 < n and sql_text[i + 1] == "`":
                        buf.append(sql_text[i + 1])
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            else:
                raise SchemaValidationError(f"{source_label}: unterminated backtick identifier")
            continue

        if sql_text.startswith("--", i) and (
            i + 2 == n or sql_text[i + 2].isspace() or sql_text[i + 2] == "-"
        ):
            newline = sql_text.find("\n", i + 2)
            if newline < 0:
                buf.append(sql_text[i:])
                break
            buf.append(sql_text[i : newline + 1])
            i = newline + 1
            continue

        if ch == "#":
            newline = sql_text.find("\n", i + 1)
            if newline < 0:
                buf.append(sql_text[i:])
                break
            buf.append(sql_text[i : newline + 1])
            i = newline + 1
            continue

        if sql_text.startswith("/*", i):
            end = sql_text.find("*/", i + 2)
            if end < 0:
                raise SchemaValidationError(f"{source_label}: unterminated block comment")
            buf.append(sql_text[i : end + 2])
            i = end + 2
            continue

        if ch == "(":
            depth += 1
            buf.append(ch)
            i += 1
            continue

        if ch == ")":
            depth -= 1
            if depth < 0:
                raise SchemaValidationError(f"{source_label}: unexpected closing parenthesis")
            buf.append(ch)
            i += 1
            continue

        if ch == ";" and depth == 0:
            stmt = _strip_leading_comments("".join(buf))
            if stmt:
                statements.append(stmt)
            buf.clear()
            i += 1
            continue

        buf.append(ch)
        i += 1

    if depth != 0:
        raise SchemaValidationError(f"{source_label}: unbalanced parentheses in SQL")

    trailing = _strip_leading_comments("".join(buf))
    if trailing:
        statements.append(trailing)
    return statements


def _find_matching_paren(text: str, open_idx: int, source_label: str) -> int:
    """从指定左括号位置找到与之配对的右括号索引（跳过字符串、反引号与注释）。"""
    depth = 0
    n = len(text)
    i = open_idx
    while i < n:
        ch = text[i]
        if ch in ("'", '"'):
            quote = ch
            i += 1
            while i < n:
                if text[i] == "\\" and i + 1 < n:
                    i += 2
                    continue
                if text[i] == quote:
                    if i + 1 < n and text[i + 1] == quote:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            else:
                raise SchemaValidationError(f"{source_label}: unterminated string literal")
            continue
        if ch == "`":
            i += 1
            while i < n:
                if text[i] == "`":
                    if i + 1 < n and text[i + 1] == "`":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            else:
                raise SchemaValidationError(f"{source_label}: unterminated backtick identifier")
            continue
        if text.startswith("--", i) and (i + 2 == n or text[i + 2].isspace() or text[i + 2] == "-"):
            newline = text.find("\n", i + 2)
            if newline < 0:
                break
            i = newline + 1
            continue
        if text.startswith("/*", i):
            end = text.find("*/", i + 2)
            if end < 0:
                raise SchemaValidationError(f"{source_label}: unterminated block comment")
            i = end + 2
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    raise SchemaValidationError(f"{source_label}: missing closing parenthesis for CREATE TABLE body")


def _split_top_level_commas(body: str, source_label: str) -> list[str]:
    """按顶层逗号切分建表体内的列、索引与约束项。"""
    items: list[str] = []
    buf: list[str] = []
    depth = 0
    n = len(body)
    i = 0

    while i < n:
        ch = body[i]
        if ch in ("'", '"'):
            quote = ch
            buf.append(ch)
            i += 1
            while i < n:
                cur = body[i]
                buf.append(cur)
                if cur == "\\" and i + 1 < n:
                    buf.append(body[i + 1])
                    i += 2
                    continue
                if cur == quote:
                    if i + 1 < n and body[i + 1] == quote:
                        buf.append(body[i + 1])
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            else:
                raise SchemaValidationError(f"{source_label}: unterminated string literal")
            continue
        if ch == "`":
            buf.append(ch)
            i += 1
            while i < n:
                cur = body[i]
                buf.append(cur)
                if cur == "`":
                    if i + 1 < n and body[i + 1] == "`":
                        buf.append(body[i + 1])
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            else:
                raise SchemaValidationError(f"{source_label}: unterminated backtick identifier")
            continue
        if body.startswith("--", i) and (i + 2 == n or body[i + 2].isspace() or body[i + 2] == "-"):
            newline = body.find("\n", i + 2)
            if newline < 0:
                break
            i = newline + 1
            continue
        if body.startswith("/*", i):
            end = body.find("*/", i + 2)
            if end < 0:
                raise SchemaValidationError(f"{source_label}: unterminated block comment")
            buf.append(body[i : end + 2])
            i = end + 2
            continue
        if ch == "(":
            depth += 1
            buf.append(ch)
            i += 1
            continue
        if ch == ")":
            depth -= 1
            if depth < 0:
                raise SchemaValidationError(f"{source_label}: unexpected ')' inside CREATE TABLE body")
            buf.append(ch)
            i += 1
            continue
        if ch == "," and depth == 0:
            item = "".join(buf).strip()
            if not item:
                raise SchemaValidationError(f"{source_label}: empty clause or trailing comma in CREATE TABLE")
            items.append(item)
            buf.clear()
            i += 1
            continue
        buf.append(ch)
        i += 1

    if depth != 0:
        raise SchemaValidationError(f"{source_label}: unbalanced parentheses inside CREATE TABLE body")
    tail = "".join(buf).strip()
    if not tail:
        raise SchemaValidationError(f"{source_label}: trailing comma before ')' in CREATE TABLE")
    items.append(tail)
    return items


def _parse_column_list(clause: str, open_idx: int, source_label: str) -> tuple[str, ...]:
    close_idx = _find_matching_paren(clause, open_idx, source_label)
    inner = clause[open_idx + 1 : close_idx].strip()
    if not inner:
        raise SchemaValidationError(f"{source_label}: empty key column list in {clause!r}")
    cols: list[str] = []
    for raw_part in _split_top_level_commas(inner, source_label):
        match = _INDEX_COL_RE.match(raw_part.strip())
        if not match:
            raise SchemaValidationError(f"{source_label}: invalid index column specification {raw_part!r}")
        col = match.group("quoted") or match.group("bare")
        if not _IDENT_RE.match(col):
            raise SchemaValidationError(f"{source_label}: invalid identifier {col!r}")
        cols.append(col)
    return tuple(cols)


def _parse_create_table(statement: str, *, db_name: str, source_file: str) -> TablePlan:
    source_label = f"{source_file or db_name}"
    match = _CREATE_HEADER_RE.match(statement)
    if not match:
        raise SchemaValidationError(
            f"{source_label}: expected CREATE TABLE statement, got: {_collapse_sql(statement)[:120]}"
        )
    table_name = match.group("quoted") or match.group("bare")
    if not _IDENT_RE.match(table_name):
        raise SchemaValidationError(f"{source_label}: invalid table name {table_name!r}")

    open_idx = match.end() - 1
    close_idx = _find_matching_paren(statement, open_idx, f"{source_label}.{table_name}")
    tail = _strip_comments_and_strings(statement[close_idx + 1 :], mask_strings=True).strip()
    if re.search(r"\bCREATE\s+TABLE\b", tail, re.IGNORECASE):
        raise SchemaValidationError(
            f"{source_label}.{table_name}: missing semicolon between CREATE TABLE statements"
        )
    body = statement[open_idx + 1 : close_idx].strip()
    if not body:
        raise SchemaValidationError(f"{source_label}.{table_name}: empty CREATE TABLE body")

    columns: list[ColumnSpec] = []
    seen_columns: set[str] = set()
    primary_key: tuple[str, ...] = ()
    indexes: list[IndexSpec] = []
    seen_indexes: set[str] = set()
    unnamed_idx_counter = 0

    for raw_item in _split_top_level_commas(body, f"{source_label}.{table_name}"):
        cleaned = _strip_comments_and_strings(raw_item, mask_strings=False).strip()
        if not cleaned:
            raise SchemaValidationError(f"{source_label}.{table_name}: empty clause in CREATE TABLE")

        # 剥离可选前导 CONSTRAINT <name>，统一识别 CHECK / PRIMARY KEY / UNIQUE。
        clause_no_constraint = _LEADING_CONSTRAINT_RE.sub("", cleaned, count=1).strip()

        if _CHECK_RE.match(clause_no_constraint):
            continue

        if _PRIMARY_KEY_RE.match(clause_no_constraint):
            if primary_key:
                raise SchemaValidationError(f"{source_label}.{table_name}: duplicate PRIMARY KEY definition")
            pk_open = clause_no_constraint.find("(")
            primary_key = _parse_column_list(clause_no_constraint, pk_open, f"{source_label}.{table_name}")
            continue

        unique_match = _UNIQUE_KEY_RE.match(clause_no_constraint)
        if unique_match:
            idx_name = unique_match.group("quoted") or unique_match.group("bare")
            if not idx_name:
                unnamed_idx_counter += 1
                idx_name = f"uk_{table_name}_{unnamed_idx_counter}"
            if idx_name in seen_indexes:
                raise SchemaValidationError(f"{source_label}.{table_name}: duplicate index name {idx_name!r}")
            idx_cols = _parse_column_list(
                clause_no_constraint, unique_match.end() - 1, f"{source_label}.{table_name}"
            )
            seen_indexes.add(idx_name)
            indexes.append(IndexSpec(name=idx_name, columns=idx_cols, unique=True))
            continue

        index_match = _INDEX_RE.match(clause_no_constraint)
        if index_match:
            idx_name = index_match.group("quoted") or index_match.group("bare")
            if not idx_name:
                unnamed_idx_counter += 1
                idx_name = f"idx_{table_name}_{unnamed_idx_counter}"
            if idx_name in seen_indexes:
                raise SchemaValidationError(f"{source_label}.{table_name}: duplicate index name {idx_name!r}")
            idx_cols = _parse_column_list(
                clause_no_constraint, index_match.end() - 1, f"{source_label}.{table_name}"
            )
            seen_indexes.add(idx_name)
            indexes.append(IndexSpec(name=idx_name, columns=idx_cols, unique=False))
            continue

        # 按列定义解析。
        col_match = _COLUMN_HEAD_RE.match(cleaned)
        if not col_match:
            raise SchemaValidationError(
                f"{source_label}.{table_name}: malformed column or constraint clause: {raw_item!r}"
            )
        col_name = col_match.group("quoted") or col_match.group("bare")
        if not _IDENT_RE.match(col_name):
            raise SchemaValidationError(f"{source_label}.{table_name}: invalid column name {col_name!r}")
        if col_name in seen_columns:
            raise SchemaValidationError(f"{source_label}.{table_name}: duplicate column {col_name!r}")
        col_def = col_match.group("rest").strip()
        if not col_def:
            raise SchemaValidationError(f"{source_label}.{table_name}: column {col_name!r} has empty type definition")

        seen_columns.add(col_name)
        columns.append(ColumnSpec(name=col_name, definition=col_def))

        # 识别列内联 PRIMARY KEY（如 portal_schema.sql 中的 `zone_id BIGINT PRIMARY KEY`）。
        masked_def = _strip_comments_and_strings(col_def, mask_strings=True)
        if _INLINE_PK_RE.search(masked_def):
            if primary_key:
                raise SchemaValidationError(f"{source_label}.{table_name}: duplicate PRIMARY KEY definition")
            primary_key = (col_name,)

    if not columns:
        raise SchemaValidationError(f"{source_label}.{table_name}: table has no columns")
    if not primary_key:
        raise SchemaValidationError(f"{source_label}.{table_name}: table is missing PRIMARY KEY")

    for col in primary_key:
        if col not in seen_columns:
            raise SchemaValidationError(
                f"{source_label}.{table_name}: PRIMARY KEY references unknown column {col!r}"
            )
    for idx in indexes:
        for col in idx.columns:
            if col not in seen_columns:
                raise SchemaValidationError(
                    f"{source_label}.{table_name}: index {idx.name!r} references unknown column {col!r}"
                )

    return TablePlan(
        db_name=db_name,
        table_name=table_name,
        columns=tuple(columns),
        primary_key=primary_key,
        indexes=tuple(indexes),
        sql=statement,
        source_file=source_file,
    )


def parse_schema_sql(
    sql_text: str,
    *,
    db_name: str,
    source_file: str = "",
) -> DatabaseMigrationPlan:
    """解析并校验单份 ``*_schema.sql`` 文本，产出 ``DatabaseMigrationPlan``。"""
    normalized_db = _normalize_db_name(db_name)
    if not normalized_db:
        raise SchemaValidationError("db_name must not be empty")

    statements = _split_sql_statements(sql_text, source_file or normalized_db)
    if not statements:
        raise SchemaValidationError(f"{source_file or normalized_db}: schema contains no CREATE TABLE statements")

    tables: list[TablePlan] = []
    seeds: list[str] = []
    seen_tables: set[str] = set()
    for stmt in statements:
        if _SEED_RE.match(stmt):
            seeds.append(stmt)
            continue
        table = _parse_create_table(stmt, db_name=normalized_db, source_file=source_file)
        if table.table_name in seen_tables:
            raise SchemaValidationError(
                f"{source_file or normalized_db}: duplicate table definition {table.table_name!r}"
            )
        seen_tables.add(table.table_name)
        tables.append(table)

    digest_parts = sorted(f"{t.table_name}:{_collapse_sql(t.sql)}" for t in tables) + seeds
    return DatabaseMigrationPlan(
        db_name=normalized_db,
        source_file=source_file,
        tables=tuple(tables),
        digest=_compute_digest(digest_parts),
        seeds=tuple(seeds),
    )


def parse_schema_file(path: Path | str, *, db_name: str | None = None) -> DatabaseMigrationPlan:
    """从磁盘读取并校验单份 ``*_schema.sql`` 文件。"""
    file_path = Path(path)
    if not file_path.is_file():
        raise SchemaValidationError(f"schema file not found: {file_path}")
    inferred_db = _normalize_db_name(db_name if db_name is not None else file_path.name)
    text = file_path.read_text(encoding="utf-8")
    return parse_schema_sql(text, db_name=inferred_db, source_file=file_path.name)


def plan_migrations(
    schema_dir: Path | str,
    db_filter: str | Collection[str] | None = None,
) -> MigrationPlan:
    """扫描并校验 ``schema_dir`` 下全部（或过滤后的）``*_schema.sql``，生成确定性迁移计划。"""
    root = Path(schema_dir)
    if not root.is_dir():
        raise SchemaValidationError(f"schema directory not found: {root}")

    discovered = {
        _normalize_db_name(path.name): path
        for path in sorted(root.glob("*_schema.sql"), key=lambda p: p.name)
        if path.is_file()
    }
    if not discovered:
        raise SchemaValidationError(f"no *_schema.sql files found in {root}")

    if db_filter is None:
        selected_dbs = sorted(discovered.keys())
    else:
        raw_items = [db_filter] if isinstance(db_filter, str) else list(db_filter)
        wanted = [_normalize_db_name(item) for item in raw_items if item.strip()]
        if not wanted:
            raise SchemaValidationError("db_filter must contain at least one database name")
        missing = sorted(set(wanted) - set(discovered.keys()))
        if missing:
            raise SchemaValidationError(
                f"unknown database(s) in db_filter: {', '.join(missing)}"
            )
        selected_dbs = sorted(set(wanted))

    db_plans = tuple(parse_schema_file(discovered[name], db_name=name) for name in selected_dbs)
    overall_digest = _compute_digest(f"{db.db_name}:{db.digest}" for db in db_plans)

    logger.info(
        "schemamigrate plan ready: schema_dir=%s databases=%d tables=%d digest=%s",
        root,
        len(db_plans),
        sum(len(db.tables) for db in db_plans),
        overall_digest[:12],
    )
    return MigrationPlan(
        schema_dir=str(root),
        databases=db_plans,
        digest=overall_digest,
    )


def _text(value) -> str:
    return value.decode("utf-8") if isinstance(value, (bytes, bytearray)) else str(value or "")


async def read_drift(cur, tables: Sequence[TablePlan]) -> SchemaDrift:
    """只读地比对当前库与声明。库里多出来的表、列、索引不管：同一个库可以放几个服务的表。"""
    await cur.execute("SELECT VERSION()")
    tidb = "tidb" in _text((await cur.fetchone())[0]).lower()

    columns: dict[str, dict[str, str]] = {}
    await cur.execute(
        "SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE()"
    )
    for table, column, column_type in await cur.fetchall():
        columns.setdefault(_text(table).lower(), {})[_text(column).lower()] = _normalize_type(_text(column_type))
    if _LEDGER in columns:
        # 上一次迁移死在半路：不知道哪些语句生效了，不在上面接着加，也不让服务带着它起来。
        await cur.execute(f"SELECT version,name,started_at FROM {_LEDGER} WHERE dirty=1 ORDER BY version LIMIT 1")
        if unfinished := await cur.fetchone():
            raise RuntimeError(
                f"migration version={unfinished[0]} ({_text(unfinished[1])}, started {unfinished[2]}) did not finish: check which "
                f"statements took effect, then set dirty=0 on that row of {_LEDGER} and run schemamigrate again"
            )

    keys: dict[str, dict[str, tuple[bool, tuple[str, ...]]]] = {}
    await cur.execute(
        "SELECT TABLE_NAME, INDEX_NAME, NON_UNIQUE, COLUMN_NAME FROM information_schema.STATISTICS "
        "WHERE TABLE_SCHEMA=DATABASE() ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX"
    )
    for table, index, non_unique, column in await cur.fetchall():
        by_name = keys.setdefault(_text(table).lower(), {})
        _, seen = by_name.get(_text(index).lower(), (False, ()))
        by_name[_text(index).lower()] = (not int(non_unique), (*seen, _text(column).lower()))

    clustered: dict[str, str] = {}
    partitions: dict[str, tuple[str, int]] = {}
    if tidb:
        if any(re.search(r"\bCHECK\s*\(", table.sql, re.IGNORECASE) for table in tables):
            # TiDB 缺省不执行 CHECK，关着的时候建表会把约束丢掉，建完再开不补。所以要在建表之前就拦住。
            await cur.execute("SELECT @@GLOBAL.tidb_enable_check_constraint")
            if _text((await cur.fetchone())[0]).upper() not in ("1", "ON"):
                raise RuntimeError(
                    "TiDB is not enforcing CHECK constraints: run SET GLOBAL tidb_enable_check_constraint=ON, "
                    "then recreate the tables that were created while it was off"
                )
        await cur.execute("SELECT TABLE_NAME, TIDB_PK_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()")
        clustered = {_text(table).lower(): _text(pk_type).upper() for table, pk_type in await cur.fetchall()}
        await cur.execute(
            "SELECT TABLE_NAME, PARTITION_METHOD, PARTITION_EXPRESSION, COUNT(*) FROM information_schema.PARTITIONS "
            "WHERE TABLE_SCHEMA=DATABASE() AND PARTITION_METHOD IS NOT NULL "
            "GROUP BY TABLE_NAME, PARTITION_METHOD, PARTITION_EXPRESSION"
        )
        for table, method, expression, count in await cur.fetchall():
            expr = _text(expression).replace("`", "").strip().lower()
            partitions[_text(table).lower()] = (expr if _text(method).upper() == "HASH" else f"{method} {expr}", int(count))

    create: dict[str, TablePlan] = {}
    add_columns: list[tuple[str, ColumnSpec]] = []
    manual: list[str] = []
    for table in tables:
        name = table.table_name
        live_columns = columns.get(name.lower())
        if live_columns is None:
            create[name] = table
            continue
        for column in table.columns:
            live_type = live_columns.get(column.name.lower())
            if live_type is None:
                add_columns.append((name, column))
            elif live_type != column.base_type:
                manual.append(
                    f"column {name}.{column.name} is {live_type}, declared {column.base_type}: "
                    f"ALTER TABLE `{name}` MODIFY COLUMN `{column.name}` {column.definition}"
                )
        live_keys = keys.get(name.lower(), {})
        live_pk = live_keys.get("primary", (True, ()))[1]
        if live_pk != tuple(c.lower() for c in table.primary_key):
            manual.append(
                f"primary key of {name} is ({','.join(live_pk)}), declared ({','.join(table.primary_key)}): recreate the table"
            )
        for index in table.indexes:
            live = live_keys.get(index.name.lower())
            if live == (index.unique, tuple(c.lower() for c in index.columns)):
                continue
            kind = "UNIQUE KEY" if index.unique else "INDEX"
            add = f"ADD {kind} `{index.name}` ({','.join(f'`{c}`' for c in index.columns)})"
            if live is None:
                manual.append(f"missing index {name}.{index.name}: ALTER TABLE `{name}` {add}")
            else:
                manual.append(
                    f"index {name}.{index.name} is {'unique ' if live[0] else ''}({','.join(live[1])}), declared "
                    f"{'unique ' if index.unique else ''}({','.join(index.columns)}): "
                    f"ALTER TABLE `{name}` DROP INDEX `{index.name}`, {add}"
                )
        if tidb and clustered.get(name.lower()) != "CLUSTERED":
            manual.append(f"table {name} is not clustered, TiDB cannot convert it in place: recreate the table")
        if tidb and partitions.get(name.lower()) != table.partition:
            manual.append(
                f"partitions of {name} are {partitions.get(name.lower())}, declared {table.partition}: recreate the table"
            )
    return SchemaDrift(tidb, tuple(create.values()), tuple(add_columns), tuple(manual))


def split_statements(table: TablePlan) -> list[str]:
    """TiDB 上切开一张表的行数据与索引的语句。每个切点要给全键的每一列，首列之后补 0。"""
    if table.table_name not in PRESPLIT_TABLES:
        return []
    cuts, names = PRESPLIT_TABLES[table.table_name]

    def bounds(columns: Sequence[str]) -> str:
        return ", ".join(f"({cut}{',0' * (len(columns) - 1)})" for cut in cuts)

    return [
        f"SPLIT TABLE `{table.table_name}` BY {bounds(table.primary_key)}",
        *(
            f"SPLIT TABLE `{table.table_name}` INDEX `{index.name}` BY {bounds(index.columns)}"
            for index in table.indexes
            if names is None or index.name in names
        ),
    ]


class MigrationLockBusy(RuntimeError):
    """另一处正在迁移同一个库。"""


async def _lock_database(cur) -> str:
    """同一个库同一时刻只有一处在迁移。锁跟着会话走，进程崩溃、连接断开服务端都会放掉。"""
    await cur.execute("SELECT DATABASE()")
    name = f"mmorpg_db_migrate:{_text((await cur.fetchone())[0])}"[:64]
    await cur.execute("SELECT GET_LOCK(%s, %s)", (name, LOCK_WAIT_SEC))
    got = (await cur.fetchone())[0]
    if got is None:
        raise RuntimeError(f"GET_LOCK({name}) returned NULL: server error or the session was killed")
    if int(got) != 1:
        raise MigrationLockBusy(f"another migration holds {name}, waited {LOCK_WAIT_SEC}s")
    # 缺省等表锁要等一年，期间这张表后面的读写全堵在队列里；几秒拿不到就失败。
    await cur.execute("SET SESSION lock_wait_timeout=5, innodb_lock_wait_timeout=5")
    return name


async def _start_run(cur, digest: str, changes: int) -> int:
    """动手之前先记一行 dirty=1，全部做完才改成 0：中途死掉，下一次迁移和服务启动都会停在这一行上。"""
    await cur.execute(_LEDGER_DDL)
    await cur.execute(f"SELECT COALESCE(MAX(version),0)+1 FROM {_LEDGER}")
    version = int((await cur.fetchone())[0])
    await cur.execute(
        f"INSERT INTO {_LEDGER} (version,name,checksum,dirty,started_at) VALUES (%s,%s,%s,1,NOW())",
        (version, f"python schemamigrate, {changes} changes", digest),
    )
    return version


async def _execute_ddl(pool, session: int, cur, statement: str) -> None:
    try:
        await asyncio.wait_for(cur.execute(statement), DDL_TIMEOUT_SEC)
    except (TimeoutError, asyncio.CancelledError):  # 取消 = 操作的人按了 Ctrl-C
        # 放手的只是客户端，服务端还在跑、还占着表锁，要从另一条连接上停掉它。
        try:
            async with asyncio.timeout(KILL_TIMEOUT_SEC), pool.acquire() as other, other.cursor() as killer:
                await killer.execute(f"KILL QUERY {session}")
        except Exception:
            logger.exception("KILL QUERY %d failed, the server may still be running: %s", session, statement[:200])
        raise


async def _place_on_tidb(pool, session: int, cur, tables: Iterable[TablePlan]) -> None:
    """设表属性并预切。每次迁移都做：已有的属性不再设，已有的边界再切不产生新 Region，搬库和恢复丢掉的由重跑补回。"""
    await cur.execute("SELECT DATABASE()")
    database = _text((await cur.fetchone())[0])
    for table in tables:
        name, option = table.table_name, ""
        if table.partition:
            option = "merge_option=allow"  # 有任何一个属性，PD 就不再跨分区合并；分区里面照常合并
        elif name in PRESPLIT_TABLES and name not in _MERGEABLE_PRESPLIT_TABLES:
            option = "merge_option=deny"
        if option:
            await cur.execute(
                "SELECT COUNT(*) FROM information_schema.attributes WHERE id=%s AND attributes LIKE %s",
                (f"schema/{database}/{name}".lower(), f"%{option}%"),
            )
            if not int((await cur.fetchone())[0]):
                await _execute_ddl(pool, session, cur, f"ALTER TABLE `{name}` ATTRIBUTES '{option}'")
        for statement in split_statements(table):
            await _execute_ddl(pool, session, cur, statement)
            if await cur.fetchone() is None:
                raise RuntimeError(f"no result row, cannot tell whether it was split: {statement[:80]}")


async def _require_every_table_clustered(cur) -> None:
    """聚簇属性建表后改不了，带着一张非聚簇的表上线就换不回来，所以迁移最后把整个库都核一遍（没有主键的表也报非聚簇）。"""
    await cur.execute(
        "SELECT TABLE_NAME FROM information_schema.TABLES "
        "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_TYPE='BASE TABLE' AND TIDB_PK_TYPE<>'CLUSTERED' ORDER BY TABLE_NAME"
    )
    names = [_text(row[0]) for row in await cur.fetchall()]
    if names:
        raise RuntimeError(f"tables without a clustered primary key, drop and recreate them: {', '.join(names)}")


async def apply_plan(
    pool,
    plan: MigrationPlan | DatabaseMigrationPlan,
    *,
    dry_run: bool = False,
) -> ApplyReport:
    """对连接池执行幂等迁移；``dry_run=True`` 时只比对现状，不执行任何写语句。"""
    if pool is None and not dry_run:
        raise ValueError("pool is required when dry_run is False")
    tables = tuple({table.table_name: table for table in plan.tables}.values())  # role_fence 在几份声明里是同一张表
    if pool is None:
        drift = SchemaDrift(False, tables, (), ())
        changes = _drift_statements(drift)
        return ApplyReport(True, plan.digest, (), (), tuple(changes), tuple(changes.values()))

    async with pool.acquire() as conn, conn.cursor() as cur:
        lock = None if dry_run else await _lock_database(cur)
        drift = await read_drift(cur, tables)
        changes = _drift_statements(drift)
        if not dry_run:
            await cur.execute("SELECT CONNECTION_ID()")
            session = int((await cur.fetchone())[0])
            if drift.tidb:
                await cur.execute("SET SESSION tidb_enable_clustered_index=ON")
            if changes:
                version = await _start_run(cur, plan.digest, len(changes))
                for name, statement in changes.items():
                    logger.info("schemamigrate applying %s", name)
                    await _execute_ddl(pool, session, cur, statement)
                await cur.execute(f"UPDATE {_LEDGER} SET dirty=0,finished_at=NOW() WHERE version=%s", (version,))
            if not drift.manual:
                for seed in plan.seeds:
                    await cur.execute(seed)
                if drift.tidb:
                    await _require_every_table_clustered(cur)
                    await _place_on_tidb(pool, session, cur, tables)
            await conn.commit()
            # 出错时不走到这里：调用方会关掉连接池，锁随会话结束放掉。
            await cur.execute("SELECT RELEASE_LOCK(%s)", (lock,))
            await cur.fetchone()

    created = {table.table_name for table in drift.create}
    report = ApplyReport(
        dry_run=dry_run,
        digest=plan.digest,
        applied=() if dry_run else tuple(changes),
        skipped=tuple(table.table_name for table in tables if table.table_name not in created),
        pending=tuple(changes) if dry_run else (),
        statements=tuple(changes.values()),
        manual=drift.manual,
    )
    logger.info(
        "schemamigrate %s finished: digest=%s changes=%d skipped=%d manual=%d",
        "dry-run" if dry_run else "apply",
        plan.digest[:12],
        len(changes),
        len(report.skipped),
        len(drift.manual),
    )
    return report


def _drift_statements(drift: SchemaDrift) -> dict[str, str]:
    """迁移能自己补的差异 → 语句。"""
    return {
        **{table.table_name: table.idempotent_sql for table in drift.create},
        **{
            f"{name}.{column.name}": f"ALTER TABLE `{name}` ADD COLUMN `{column.name}` {column.definition}"
            for name, column in drift.add_columns
        },
    }


async def require_schema(
    pool,
    db_name: str,
    extra_check: Callable[[], Awaitable[None]] | None = None,
    *,
    shape: Callable[[DatabaseMigrationPlan], DatabaseMigrationPlan] = lambda plan: plan,
) -> None:
    """常驻服务启动时核对自己的表，只读。不建表：建表账号的权限不给常驻进程，几个副本也不会同时改表。

    有任何差异、读库出错或超过 30 秒都抛 SchemaNotReadyError，服务不启动。extra_check 是服务自己另加的核对，算在同一个 30 秒里；
    shape 把声明改成这个库该有的样子（账号目录的各片不全一样）。
    """
    rescue = (
        f"python -m xuanming schemamigrate --db {db_name} --config <cluster toml> --host <host> --port <port> "
        "--user <schema account> --password <password>"
    )
    try:
        async with asyncio.timeout(STARTUP_CHECK_TIMEOUT_SEC):
            plan = shape(parse_schema_file(_default_schema_dir() / f"{db_name}_schema.sql"))
            async with pool.acquire() as conn, conn.cursor() as cur:
                problems = (await read_drift(cur, plan.tables)).problems
            if not problems and extra_check is not None:
                await extra_check()
    except Exception as exc:
        raise SchemaNotReadyError(f"cannot check the {db_name} schema ({exc!r}); fix it or run: {rescue}") from exc
    if problems:
        raise SchemaNotReadyError(f"{db_name} schema differs from the declaration: {'; '.join(problems)}; run: {rescue}")


def _default_schema_dir() -> Path:
    in_repo = Path(__file__).resolve().parents[3] / "config"
    return in_repo if in_repo.is_dir() else Path("config")  # 容器里包装在 venv，声明在工作目录 /app/config


@dataclass(frozen=True, slots=True)
class MigrationTarget:
    """要迁移的一个库：用哪份声明、库名；账号目录的库再加上它是几片里的第几片。"""

    name: str
    database: str
    slot: int = 0
    shards: int = 0  # 0 = 不是账号目录


def targets_from_config(paths: Iterable[Path]) -> list[MigrationTarget]:
    """集群 TOML 里每个服务实际用的库。和服务读同一份配置，库名就不会对不上。"""
    targets: list[MigrationTarget] = []
    for path in paths:
        with path.open("rb") as file:
            values = tomllib.load(file)
        for filename in KNOWN_SCHEMA_FILES:
            name = _normalize_db_name(filename)
            section = values.get(f"{name}_node") or values.get(name) or {}
            database = section.get("mysql_database")
            if database and name == "data_service":
                shards = section.get("logical_shards", 1)
                if not valid_shard_count(shards):
                    raise SchemaValidationError(f"data_service_node.logical_shards must be a divisor of 64, got {shards!r}")
                targets += [MigrationTarget(name, one, slot, shards)
                            for slot, one in enumerate(directory_databases(database, shards))]
                targets.append(MigrationTarget("data_service_ledger", ledger_database(database)))
            elif database:
                targets.append(MigrationTarget(name, database))
        targets += [MigrationTarget("db", f"player_store_{storage}_db")
                    for storage in values.get("db_node", {}).get("storage_ids", ())]
    if not targets:
        raise SchemaValidationError("no mysql_database found in the given config files")
    return targets


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="schemamigrate",
        description="Validate and apply MySQL/TiDB *_schema.sql migrations idempotently.",
    )
    parser.add_argument(
        "--schema-dir",
        type=Path,
        default=_default_schema_dir(),
        help="Directory containing *_schema.sql files.",
    )
    parser.add_argument(
        "--db",
        action="append",
        default=None,
        help="Filter to specific database name(s) (repeatable or comma-separated).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Plan and check without executing DDL statements.",
    )
    parser.add_argument("--host", default="", help="MySQL/TiDB host for live apply/dry-run.")
    parser.add_argument("--port", type=int, default=3306, help="MySQL/TiDB port.")
    parser.add_argument("--user", default="root", help="MySQL/TiDB username.")
    parser.add_argument("--password", default="", help="MySQL/TiDB password.")
    parser.add_argument("--database", default="", help="Target MySQL/TiDB database name.")
    parser.add_argument(
        "--config",
        type=Path,
        action="append",
        default=None,
        help="Cluster TOML (repeatable): migrate every service's own database, creating missing databases first.",
    )
    return parser


def _parse_db_filter(values: list[str] | None) -> list[str] | None:
    if not values:
        return None
    out: list[str] = []
    for item in values:
        out.extend(part.strip() for part in item.split(",") if part.strip())
    return out or None


async def _run_cli_async(args: argparse.Namespace) -> int:
    db_filter = _parse_db_filter(args.db)
    if args.config:
        if args.database or not args.host:
            raise ValueError("--config needs --host and cannot be combined with --database")
        targets = [t for t in targets_from_config(args.config) if db_filter is None or t.name in db_filter]
    elif args.host and "data_service" in (db_filter or ("data_service",)):
        raise ValueError("the account directory is sharded, its databases need --config <cluster toml>")
    else:
        targets = [MigrationTarget(name, args.database) for name in db_filter or ()]
    if not args.host:
        plan = plan_migrations(args.schema_dir, db_filter=db_filter)
        # 没给连接参数：只校验声明并输出计划。
        result = (await apply_plan(None, plan, dry_run=True)).to_dict() if args.dry_run else plan.to_dict()
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return 0

    import aiomysql

    connection = dict(host=args.host, port=args.port, user=args.user, password=args.password, autocommit=True)
    exit_code = 0
    for target in targets:
        plan = plan_migrations(args.schema_dir, db_filter=[target.name]).databases[0]
        if target.shards:
            plan = shard_schema(plan, target.slot, target.shards)
        if args.config and not args.dry_run:
            conn = await aiomysql.connect(**connection)
            try:
                async with conn.cursor() as cur:
                    await cur.execute(
                        f"CREATE DATABASE IF NOT EXISTS `{target.database}` CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
            finally:
                conn.close()
        pool = await aiomysql.create_pool(**connection, db=target.database, init_command=f"SET SESSION {STRICT_MODE}")
        try:
            report = await apply_plan(pool, plan, dry_run=args.dry_run)
            if target.shards and not args.dry_run and not report.manual:
                await require_shard_row(pool, target.slot, target.shards)
        finally:
            pool.close()
            await pool.wait_closed()
        print(json.dumps({"database": target.database, **report.to_dict()}, indent=2, ensure_ascii=False))
        if report.manual:
            exit_code = EXIT_MANUAL
    return exit_code


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    try:
        return asyncio.run(_run_cli_async(args))
    except MigrationLockBusy as exc:
        logger.error("schemamigrate: %s; retry when it is done", exc)
        return EXIT_LOCK_BUSY
    except (ValueError, OSError, RuntimeError, pymysql.MySQLError) as exc:
        logger.error("schemamigrate failed: %r", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
