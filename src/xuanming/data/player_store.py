"""Scene 与玩家存储之间的事务、围栏和存盘重试边界。"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import random
import sqlite3
import tempfile
import time
from collections.abc import Awaitable, Callable, Mapping
from contextlib import closing
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import MappingProxyType
from weakref import WeakValueDictionary

from filelock import FileLock, Timeout as FileLockTimeout
from google.protobuf import json_format
from google.protobuf.message import DecodeError, Message

from ..grpc_runtime import sign_service_call
from ..metrics import Counter
from .player_rows import PlayerRowKind

logger = logging.getLogger(__name__)
# 与 C++ 一样只数这几种：写权、序号、数据世代被拒是换手或版本先后，由 db 那边的指标看
_REFUSALS = {"SAVE_PLAYER_TOO_LARGE": "too_large", "SAVE_PLAYER_INVALID": "invalid", "SAVE_PLAYER_RESULT_UNSPECIFIED": "other"}
_SAVE_REFUSED = Counter(
    "scene_player_store_save_refused_total",
    "Player saves finally refused by a deterministic player store verdict on this scene node, by result; every one should stay 0.",
    {"result": ("too_large", "invalid", "other")})
_CLAIM_FLOOR_IGNORED = Counter(
    "scene_player_store_claim_save_seq_floor_ignored_total",
    "Successful player store claims where the store did not raise the save sequence to the requested floor (store older than scene).")
_AUDIT_STORE_TOO_OLD = Counter(
    "scene_audit_outbox_store_too_old_total",
    "Saves carrying audit records that committed without the store writing them to the audit outbox (the store is older than this "
    "scene). Should stay 0.")

_MAX_UINT64 = (1 << 64) - 1
_MAX_WIRE_BYTES = (4 * 1024 - 64) * 1024
_MAX_SAVE_BYTES = 3 << 20
_MAX_ROW_BYTES = 1 << 20
_STORE = "/playerstore.PlayerStore"
_DETACHED_SETTLED = {
    "SAVE_PLAYER_COMMITTED", "SAVE_PLAYER_EQUAL", "SAVE_PLAYER_NO_OWNER",
    "SAVE_PLAYER_UNCLAIMED", "SAVE_PLAYER_STALE_OWNER", "SAVE_PLAYER_NOT_HOLDER",
    "SAVE_PLAYER_OLDER_SEQ",
}


class StoreRejected(RuntimeError):
    """服务明确拒绝了认领或存盘。row_owner_epoch 是认领被拒时写权行现在的归属代次，不知道为 0。"""

    def __init__(self, result: str, *, row_owner_epoch: int = 0) -> None:
        self.result = result
        self.row_owner_epoch = row_owner_epoch
        super().__init__(result)


class StoreUnavailable(RuntimeError):
    """存储请求在预算内未获得结论。"""


class SaveInDoubt(StoreUnavailable):
    """同一个存盘请求仍需原样重试。"""


@dataclass(frozen=True, slots=True)
class PlayerSnapshot:
    player_id: int
    owner: bytes
    owner_epoch: int
    save_seq: int
    rows: Mapping[int, bytes]
    storage_id: int = 1
    schema_gen: int = 1
    released: bool = False
    has_saved: bool = False
    _revision: _Revision | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "rows", MappingProxyType(dict(self.rows)))


@dataclass(slots=True, weakref_slot=True)
class _Revision:
    save_seq: int
    deferred_since: float | None = None


class _SnapshotStore:
    def __init__(self, *, piggyback_fallback: float = 300.0) -> None:
        if piggyback_fallback < 0:
            raise ValueError("piggyback_fallback 不能为负")
        self._piggyback_fallback = piggyback_fallback
        self._locks: WeakValueDictionary[int, asyncio.Lock] = WeakValueDictionary()
        self._active: WeakValueDictionary[int, _Revision] = WeakValueDictionary()

    def _lock(self, player_id: int) -> asyncio.Lock:
        lock = self._locks.get(player_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[player_id] = lock
        return lock

    def _claimed(self, snapshot: PlayerSnapshot) -> PlayerSnapshot:
        revision = _Revision(snapshot.save_seq)
        self._active[snapshot.player_id] = revision
        return replace(snapshot, _revision=revision)

    def _revision(self, snapshot: PlayerSnapshot) -> _Revision:
        revision = self._active.get(snapshot.player_id)
        if revision is None or revision is not snapshot._revision:
            raise StoreRejected("SAVE_PLAYER_STALE_OWNER")
        if revision.save_seq != snapshot.save_seq:
            raise StoreRejected("SAVE_PLAYER_OLDER_SEQ")
        return revision

    async def release(self, snapshot: PlayerSnapshot) -> PlayerSnapshot:
        return await self.commit(snapshot, snapshot.rows, release=True)

    def _changes(
        self,
        snapshot: PlayerSnapshot,
        revision: _Revision,
        rows: Mapping[int, bytes],
        *,
        release: bool,
        force: bool,
        periodic: bool,
    ) -> dict[int, bytes] | None:
        changes = {
            kind: rows.get(kind, b"")
            for kind in sorted(set(rows) | set(snapshot.rows))
            if snapshot.rows.get(kind, b"") != rows.get(kind, b"")
        }
        if release or force or snapshot.released or not snapshot.has_saved:
            return changes
        if not changes:
            revision.deferred_since = None
            return None
        if periodic and set(changes) == {PlayerRowKind.LOCATION}:
            now = time.monotonic()
            if revision.deferred_since is None:
                revision.deferred_since = now
            if now - revision.deferred_since < self._piggyback_fallback:
                return None
        return changes

    def _saved(
        self,
        snapshot: PlayerSnapshot,
        revision: _Revision,
        changes: Mapping[int, bytes],
        save_seq: int,
        release: bool,
    ) -> PlayerSnapshot:
        revision.deferred_since = None
        revision.save_seq = save_seq
        return replace(
            snapshot,
            rows={**snapshot.rows, **changes},
            save_seq=save_seq,
            released=release,
            has_saved=True,
        )


class SqlitePlayerStore(_SnapshotStore):
    """本地配置使用 SQLite 保存相同的行和写权边界。"""

    def __init__(
        self, path: str | Path, *, auto_create: bool = True, piggyback_fallback: float = 300.0
    ) -> None:
        super().__init__(piggyback_fallback=piggyback_fallback)
        self._path = Path(path)
        if self._path == Path(":memory:"):
            raise ValueError("SQLite 本地档需要持久化文件路径")
        self._auto_create = auto_create

    def _connect(self) -> sqlite3.Connection:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self._path, timeout=10.0, isolation_level=None)
        try:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS player_owner (
                    player_id TEXT PRIMARY KEY, owner_epoch TEXT NOT NULL,
                    holder BLOB NOT NULL, save_seq TEXT NOT NULL,
                    released INTEGER NOT NULL, schema_gen INTEGER NOT NULL
                )
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS player_row (
                    player_id TEXT NOT NULL, kind INTEGER NOT NULL, payload BLOB NOT NULL,
                    PRIMARY KEY (player_id, kind)
                )
                """
            )
        except BaseException:
            connection.close()
            raise
        return connection

    async def load_and_claim(
        self, player_id: int, owner: bytes, owner_epoch: int = 0
    ) -> PlayerSnapshot:
        _check_owner(player_id, owner, owner_epoch, allow_zero=True)
        async with self._lock(player_id):
            try:
                snapshot = await asyncio.to_thread(self._claim, player_id, owner, owner_epoch)
            except (sqlite3.Error, OSError) as exc:
                raise StoreUnavailable("SQLite 玩家认领暂不可用") from exc
            return self._claimed(snapshot)

    async def release_detached(self, player_id: int, owner: bytes, owner_epoch: int) -> bool:
        _check_owner(player_id, owner, owner_epoch)
        async with self._lock(player_id):
            try:
                await asyncio.to_thread(self._release_detached, player_id, owner, owner_epoch)
            except (sqlite3.Error, OSError, StoreRejected):
                return False
            return True

    def _release_detached(self, player_id: int, owner: bytes, owner_epoch: int) -> None:
        key = str(player_id)
        with closing(self._connect()) as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            current = connection.execute(
                "SELECT owner_epoch, holder, save_seq, schema_gen FROM player_owner WHERE player_id = ?",
                (key,),
            ).fetchone()
            if current is None:
                return
            epoch, holder, sequence, generation = current
            if owner_epoch < int(epoch) or holder != owner:
                return
            if generation != 1:
                raise StoreRejected("SAVE_PLAYER_SCHEMA_REGRESSED")
            connection.execute(
                "UPDATE player_owner SET owner_epoch = ?, save_seq = ?, released = 1 WHERE player_id = ?",
                (str(owner_epoch), str(_next(int(sequence))), key),
            )

    def _claim(self, player_id: int, owner: bytes, owner_epoch: int) -> PlayerSnapshot:
        key = str(player_id)
        with closing(self._connect()) as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                """
                SELECT owner_epoch, holder, save_seq, schema_gen
                FROM player_owner WHERE player_id = ?
                """,
                (key,),
            ).fetchone()
            if row is None:
                if not self._auto_create:
                    raise StoreRejected("LOAD_AND_CLAIM_NO_OWNER")
                epoch = owner_epoch or 1
                connection.execute(
                    "INSERT INTO player_owner VALUES (?, ?, ?, '0', 0, 1)",
                    (key, str(epoch), owner),
                )
                return PlayerSnapshot(player_id, owner, epoch, 0, {})
            stored_epoch, holder, save_seq, schema_gen = row
            stored_epoch = int(stored_epoch)
            epoch = owner_epoch or (stored_epoch if holder == owner else _next(stored_epoch))
            if epoch < stored_epoch:
                raise StoreRejected("LOAD_AND_CLAIM_STALE_OWNER")
            if epoch == stored_epoch and holder and holder != owner:
                raise StoreRejected("LOAD_AND_CLAIM_NOT_HOLDER")
            if schema_gen > 1:
                raise StoreRejected("LOAD_AND_CLAIM_SCHEMA_TOO_NEW")
            rows = dict(
                connection.execute(
                    "SELECT kind, payload FROM player_row WHERE player_id = ?", (key,)
                ).fetchall()
            )
            rows = _validate_rows(rows)
            connection.execute(
                "UPDATE player_owner SET owner_epoch = ?, holder = ?, released = 0 WHERE player_id = ?",
                (str(epoch), owner, key),
            )
            return PlayerSnapshot(player_id, owner, epoch, int(save_seq), rows, schema_gen=schema_gen)

    async def commit(
        self,
        snapshot: PlayerSnapshot,
        rows: Mapping[int, bytes],
        *,
        release: bool = False,
        force: bool = False,
        periodic: bool = False,
    ) -> PlayerSnapshot:
        rows = _validate_rows(rows)
        _check_owner(snapshot.player_id, snapshot.owner, snapshot.owner_epoch)
        async with self._lock(snapshot.player_id):
            revision = self._revision(snapshot)
            changes = self._changes(
                snapshot, revision, rows, release=release, force=force, periodic=periodic
            )
            if changes is None:
                return snapshot
            _check_save_size(changes)
            save_seq = _next(snapshot.save_seq)
            try:
                await asyncio.to_thread(self._write, snapshot, changes, save_seq, release)
            except (sqlite3.Error, OSError) as exc:
                raise StoreUnavailable("SQLite 玩家存档未获确认") from exc
            return self._saved(snapshot, revision, changes, save_seq, release)

    def _write(
        self, snapshot: PlayerSnapshot, changes: Mapping[int, bytes], save_seq: int, release: bool
    ) -> None:
        key = str(snapshot.player_id)
        with closing(self._connect()) as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                """
                SELECT owner_epoch, holder, save_seq, schema_gen, released
                FROM player_owner WHERE player_id = ?
                """,
                (key,),
            ).fetchone()
            if row is None:
                raise StoreRejected("SAVE_PLAYER_NO_OWNER")
            epoch, holder, old_seq, schema_gen, was_released = row
            if snapshot.owner_epoch < int(epoch):
                raise StoreRejected("SAVE_PLAYER_STALE_OWNER")
            if holder != snapshot.owner:
                result = "SAVE_PLAYER_NOT_HOLDER" if snapshot.owner_epoch == int(epoch) else "SAVE_PLAYER_UNCLAIMED"
                raise StoreRejected(result)
            if save_seq == int(old_seq):
                # 同一序号只能重放同一批内容，拒绝过期快照带来的序号碰撞。
                existing = dict(connection.execute(
                    "SELECT kind, payload FROM player_row WHERE player_id = ?", (key,)
                ).fetchall())
                expected = {**snapshot.rows, **changes}
                if existing == expected and bool(was_released) == release:
                    return
            if save_seq <= int(old_seq):
                raise StoreRejected("SAVE_PLAYER_OLDER_SEQ")
            if snapshot.schema_gen != schema_gen:
                raise StoreRejected("SAVE_PLAYER_SCHEMA_REGRESSED")
            connection.executemany(
                """
                INSERT INTO player_row (player_id, kind, payload) VALUES (?, ?, ?)
                ON CONFLICT (player_id, kind) DO UPDATE SET payload = excluded.payload
                """,
                ((key, kind, payload) for kind, payload in changes.items()),
            )
            connection.execute(
                "UPDATE player_owner SET owner_epoch = ?, save_seq = ?, released = ? WHERE player_id = ?",
                (str(snapshot.owner_epoch), str(save_seq), int(release), key),
            )


class JsonPlayerStore(_SnapshotStore):
    """本地角色行存档。跨进程串行化，完整快照通过同目录原子替换提交。"""

    _FORMAT_VERSION = 1
    _PROTOJSON_FORMAT_VERSION = 2
    _REPLACE_RETRY_COUNT = 12
    _REPLACE_RETRY_BASE_SECONDS = 0.04

    def __init__(
        self, path: str | Path, *, legacy_sqlite: str | Path | None = None,
        auto_create: bool = True, piggyback_fallback: float = 300.0, protocol=None,
    ) -> None:
        super().__init__(piggyback_fallback=piggyback_fallback)
        self._path = Path(path)
        if self._path == Path("") or self._path == Path(":memory:"):
            raise ValueError("JSON 玩家存档需要持久化文件路径")
        self._legacy_sqlite = Path(legacy_sqlite) if legacy_sqlite is not None else None
        self._auto_create = auto_create
        self._protocol = protocol

    @property
    def _write_format_version(self) -> int:
        return self._PROTOJSON_FORMAT_VERSION if self._protocol is not None else self._FORMAT_VERSION

    def _locked(self):
        self._path.parent.mkdir(parents=True, exist_ok=True)
        return FileLock(str(self._path) + ".lock", timeout=30)

    def _read_document(self) -> dict:
        if not self._path.exists():
            return {"format_version": self._write_format_version, "players": {}}
        try:
            document = json.loads(self._path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise StoreUnavailable("JSON 玩家存档损坏或不可读") from exc
        allowed_versions = (
            (self._FORMAT_VERSION, self._PROTOJSON_FORMAT_VERSION)
            if self._protocol is not None
            else (self._FORMAT_VERSION,)
        )
        if (
            not isinstance(document, dict)
            or type(document.get("format_version")) is not int
            or document.get("format_version") not in allowed_versions
            or not isinstance(document.get("players"), dict)
        ):
            raise StoreUnavailable("JSON 玩家存档格式版本无效")
        return document

    def _read_or_import_document(self) -> dict:
        if self._path.exists() or self._legacy_sqlite is None or not self._legacy_sqlite.exists():
            return self._read_document()
        try:
            with closing(sqlite3.connect(self._legacy_sqlite, timeout=10.0)) as connection:
                tables = {row[0] for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('player_owner','player_row')"
                )}
                if "player_owner" not in tables or "player_row" not in tables:
                    return self._read_document()
                owners = connection.execute(
                    "SELECT player_id, owner_epoch, holder, save_seq, released, schema_gen FROM player_owner"
                ).fetchall()
                stored_rows: dict[str, dict[int, bytes]] = {}
                for player_id, kind, payload in connection.execute(
                    "SELECT player_id, kind, payload FROM player_row"
                ):
                    stored_rows.setdefault(str(player_id), {})[int(kind)] = bytes(payload)
        except (sqlite3.Error, OSError) as exc:
            raise StoreUnavailable("从旧 SQLite 玩家存档迁移失败") from exc
        players = {}
        for player_id, epoch, owner, save_seq, released, schema_gen in owners:
            players[str(player_id)] = self._encode_player(
                int(epoch), bytes(owner), int(save_seq), bool(released), int(schema_gen),
                _validate_rows(stored_rows.get(str(player_id), {})),
            )
        document = {"format_version": self._write_format_version, "players": players}
        self._write_document(document)
        logger.info("Imported %s player snapshots from legacy SQLite to JSON", len(players))
        return document

    def _decode_rows_v1(self, raw: dict) -> dict[int, bytes]:
        encoded_rows = raw["rows"]
        if not isinstance(encoded_rows, dict):
            raise ValueError("invalid v1 rows")
        return _validate_rows({
            int(kind): base64.b64decode(payload, validate=True)
            for kind, payload in encoded_rows.items()
        })

    def _decode_rows_v2(self, raw: dict) -> dict[int, bytes]:
        if self._protocol is None:
            raise ValueError("protojson requires protocol")
        encoded_rows = raw["rows_json"]
        if not isinstance(encoded_rows, dict):
            raise ValueError("invalid v2 rows_json")
        raw_fallbacks = raw.get("rows_raw")
        if raw_fallbacks is not None and (
            not isinstance(raw_fallbacks, dict) or not set(raw_fallbacks).issubset(encoded_rows)
        ):
            raise ValueError("invalid v2 rows_raw")
        decoded: dict[int, bytes] = {}
        for kind_name, payload_dict in encoded_rows.items():
            if (
                not isinstance(kind_name, str)
                or kind_name not in PlayerRowKind.__members__
                or not isinstance(payload_dict, dict)
            ):
                raise ValueError(f"invalid protojson row: {kind_name!r}")
            kind = PlayerRowKind[kind_name]
            message = self._protocol.message("player_database")
            json_format.ParseDict(payload_dict, message)
            if raw_fallbacks is not None and kind_name in raw_fallbacks:
                decoded[int(kind)] = base64.b64decode(raw_fallbacks[kind_name], validate=True)
            else:
                decoded[int(kind)] = message.SerializeToString(deterministic=True)
        return _validate_rows(decoded)

    def _decode_player(
        self, raw: object, *, format_version: int | None = None
    ) -> tuple[int, bytes, int, bool, dict[int, bytes]]:
        if not isinstance(raw, dict):
            raise StoreUnavailable("JSON 玩家记录格式无效")
        try:
            epoch = int(raw["owner_epoch"])
            owner = base64.b64decode(raw["holder"], validate=True)
            save_seq = int(raw["save_seq"])
            schema_gen = raw["schema_gen"]
            released = raw["released"]
            if (
                type(schema_gen) is not int
                or schema_gen < 1
                or type(released) is not bool
                or not 0 <= epoch <= _MAX_UINT64
                or not 0 <= save_seq <= _MAX_UINT64
                or not 1 <= len(owner) <= 64
            ):
                raise ValueError("invalid player record")
            if format_version == self._PROTOJSON_FORMAT_VERSION:
                rows = self._decode_rows_v2(raw)
            elif format_version == self._FORMAT_VERSION:
                rows = self._decode_rows_v1(raw)
            elif "rows_json" in raw:
                rows = self._decode_rows_v2(raw)
            else:
                rows = self._decode_rows_v1(raw)
        except (KeyError, TypeError, ValueError, UnicodeError, json_format.ParseError) as exc:
            raise StoreUnavailable("JSON 玩家记录内容无效") from exc
        return epoch, owner, save_seq, released, rows

    def _encode_player(
        self, epoch: int, owner: bytes, save_seq: int, released: bool,
        schema_gen: int, rows: Mapping[int, bytes],
    ) -> dict:
        record: dict[str, object] = {
            "owner_epoch": str(epoch),
            "holder": base64.b64encode(owner).decode("ascii"),
            "save_seq": str(save_seq),
            "released": released,
            "schema_gen": schema_gen,
        }
        if self._protocol is None:
            record["rows"] = {
                str(kind): base64.b64encode(payload).decode("ascii")
                for kind, payload in sorted(rows.items())
            }
            return record
        rows_json: dict[str, dict] = {}
        rows_raw: dict[str, str] = {}
        try:
            for kind, payload in sorted(rows.items()):
                kind_name = PlayerRowKind(kind).name
                message = self._protocol.parse("player_database", payload)
                row_dict = json_format.MessageToDict(message, preserving_proto_field_name=True)
                rows_json[kind_name] = row_dict
                # ProtoJSON 会丢弃未知 wire 字段；仅当往返字节不一致时附带原字节保真。
                roundtrip = self._protocol.message("player_database")
                json_format.ParseDict(row_dict, roundtrip)
                if roundtrip.SerializeToString(deterministic=True) != message.SerializeToString(deterministic=True):
                    rows_raw[kind_name] = base64.b64encode(payload).decode("ascii")
        except (DecodeError, TypeError, ValueError, json_format.ParseError) as exc:
            raise StoreUnavailable("JSON 玩家记录编码失败") from exc
        record["rows_json"] = rows_json
        if rows_raw:
            record["rows_raw"] = rows_raw
        return record

    def _normalize_document_for_write(self, document: dict) -> dict:
        # 从 v1 升格至 v2 时把同文件其余未改写玩家一并转为 ProtoJSON，避免单文件混存两套行格式。
        if self._protocol is None or document.get("format_version") == self._PROTOJSON_FORMAT_VERSION:
            return document
        upgraded_players = {}
        for player_key, raw in document["players"].items():
            if isinstance(raw, dict) and "rows_json" in raw and "rows" not in raw:
                upgraded_players[player_key] = raw
                continue
            epoch, owner, save_seq, released, rows = self._decode_player(
                raw, format_version=self._FORMAT_VERSION
            )
            upgraded_players[player_key] = self._encode_player(
                epoch, owner, save_seq, released, raw["schema_gen"], rows
            )
        return {"format_version": self._PROTOJSON_FORMAT_VERSION, "players": upgraded_players}

    def _write_document(self, document: dict) -> None:
        document = self._normalize_document_for_write(document)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        if self._protocol is not None:
            encoded = json.dumps(document, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")
        else:
            encoded = json.dumps(document, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
        fd, temporary = tempfile.mkstemp(prefix=f".{self._path.name}.", suffix=".tmp", dir=self._path.parent)
        try:
            with os.fdopen(fd, "wb") as output:
                output.write(encoded)
                output.flush()
                os.fsync(output.fileno())
            # Windows 上杀毒或索引器可能短暂占用目标文件，对原子替换做线性退避重试。
            for attempt in range(self._REPLACE_RETRY_COUNT):
                try:
                    os.replace(temporary, self._path)
                    break
                except PermissionError:
                    if attempt + 1 >= self._REPLACE_RETRY_COUNT:
                        raise
                    time.sleep(self._REPLACE_RETRY_BASE_SECONDS * (attempt + 1))
            if os.name != "nt":
                directory_fd = os.open(self._path.parent, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
        finally:
            try:
                os.unlink(temporary)
            except OSError:
                pass

    async def load_and_claim(
        self, player_id: int, owner: bytes, owner_epoch: int = 0
    ) -> PlayerSnapshot:
        _check_owner(player_id, owner, owner_epoch, allow_zero=True)
        async with self._lock(player_id):
            try:
                snapshot = await asyncio.to_thread(self._claim, player_id, owner, owner_epoch)
            except (OSError, FileLockTimeout) as exc:
                raise StoreUnavailable("JSON 玩家认领暂不可用") from exc
            return self._claimed(snapshot)

    def _claim(self, player_id: int, owner: bytes, owner_epoch: int) -> PlayerSnapshot:
        key = str(player_id)
        with self._locked():
            document = self._read_or_import_document()
            doc_version = document["format_version"]
            raw = document["players"].get(key)
            if raw is None:
                if not self._auto_create:
                    raise StoreRejected("LOAD_AND_CLAIM_NO_OWNER")
                epoch = owner_epoch or 1
                document["players"][key] = self._encode_player(epoch, owner, 0, False, 1, {})
                self._write_document(document)
                return PlayerSnapshot(player_id, owner, epoch, 0, {})
            stored_epoch, holder, save_seq, _released, rows = self._decode_player(
                raw, format_version=doc_version
            )
            epoch = owner_epoch or (stored_epoch if holder == owner else _next(stored_epoch))
            if epoch < stored_epoch:
                raise StoreRejected("LOAD_AND_CLAIM_STALE_OWNER")
            if epoch == stored_epoch and holder and holder != owner:
                raise StoreRejected("LOAD_AND_CLAIM_NOT_HOLDER")
            if raw["schema_gen"] > 1:
                raise StoreRejected("LOAD_AND_CLAIM_SCHEMA_TOO_NEW")
            document["players"][key] = self._encode_player(epoch, owner, save_seq, False, raw["schema_gen"], rows)
            self._write_document(document)
            return PlayerSnapshot(player_id, owner, epoch, save_seq, rows, schema_gen=raw["schema_gen"])

    async def release_detached(self, player_id: int, owner: bytes, owner_epoch: int) -> bool:
        _check_owner(player_id, owner, owner_epoch)
        async with self._lock(player_id):
            try:
                return await asyncio.to_thread(self._release_detached, player_id, owner, owner_epoch)
            except (OSError, FileLockTimeout, StoreRejected):
                return False

    def _release_detached(self, player_id: int, owner: bytes, owner_epoch: int) -> bool:
        key = str(player_id)
        with self._locked():
            document = self._read_or_import_document()
            doc_version = document["format_version"]
            raw = document["players"].get(key)
            if raw is None:
                return True
            epoch, holder, save_seq, _released, rows = self._decode_player(
                raw, format_version=doc_version
            )
            if owner_epoch < epoch or holder != owner:
                return True
            if raw["schema_gen"] != 1:
                raise StoreRejected("SAVE_PLAYER_SCHEMA_REGRESSED")
            document["players"][key] = self._encode_player(
                owner_epoch, owner, _next(save_seq), True, 1, rows,
            )
            self._write_document(document)
            return True

    async def commit(
        self,
        snapshot: PlayerSnapshot,
        rows: Mapping[int, bytes],
        *,
        release: bool = False,
        force: bool = False,
        periodic: bool = False,
    ) -> PlayerSnapshot:
        rows = _validate_rows(rows)
        _check_owner(snapshot.player_id, snapshot.owner, snapshot.owner_epoch)
        async with self._lock(snapshot.player_id):
            revision = self._revision(snapshot)
            changes = self._changes(
                snapshot, revision, rows, release=release, force=force, periodic=periodic,
            )
            if changes is None:
                return snapshot
            _check_save_size(changes)
            save_seq = _next(snapshot.save_seq)
            try:
                await asyncio.to_thread(self._write, snapshot, changes, save_seq, release)
            except (OSError, FileLockTimeout) as exc:
                raise StoreUnavailable("JSON 玩家存档未获确认") from exc
            return self._saved(snapshot, revision, changes, save_seq, release)

    def _write(
        self, snapshot: PlayerSnapshot, changes: Mapping[int, bytes], save_seq: int, release: bool
    ) -> None:
        key = str(snapshot.player_id)
        with self._locked():
            document = self._read_or_import_document()
            doc_version = document["format_version"]
            raw = document["players"].get(key)
            if raw is None:
                raise StoreRejected("SAVE_PLAYER_NO_OWNER")
            epoch, holder, old_seq, was_released, existing = self._decode_player(
                raw, format_version=doc_version
            )
            if snapshot.owner_epoch < epoch:
                raise StoreRejected("SAVE_PLAYER_STALE_OWNER")
            if holder != snapshot.owner:
                result = "SAVE_PLAYER_NOT_HOLDER" if snapshot.owner_epoch == epoch else "SAVE_PLAYER_UNCLAIMED"
                raise StoreRejected(result)
            expected = {**snapshot.rows, **changes}
            if save_seq == old_seq and existing == expected and was_released == release:
                return
            if save_seq <= old_seq:
                raise StoreRejected("SAVE_PLAYER_OLDER_SEQ")
            if snapshot.schema_gen != raw["schema_gen"]:
                raise StoreRejected("SAVE_PLAYER_SCHEMA_REGRESSED")
            updated = {**existing, **changes}
            document["players"][key] = self._encode_player(
                snapshot.owner_epoch, snapshot.owner, save_seq, release, snapshot.schema_gen, updated,
            )
            self._write_document(document)


class DataServicePlayerStore(_SnapshotStore):
    """通过签名 gRPC 请求调用 Go DB 节点上的 PlayerStore。"""

    def __init__(
        self,
        protocol,
        call: Callable[[str, bytes], Awaitable[bytes]],
        secret: str | bytes,
        *,
        schema_gen: int = 1,
        retry_budget: float = 30.0,
        piggyback_fallback: float = 300.0,
    ) -> None:
        super().__init__(piggyback_fallback=piggyback_fallback)
        self._protocol = protocol
        self._call = call
        self._secret = (secret.encode() if isinstance(secret, str) else secret).strip()
        if len(self._secret) < 32:
            raise ValueError("MMORPG_PLAYER_STORE_SECRET_SCENE 至少需要 32 字节")
        if retry_budget <= 0:
            raise ValueError("retry_budget 必须大于 0")
        if not 1 <= schema_gen <= (1 << 32) - 1:
            raise ValueError("schema_gen 必须是非零 uint32")
        self._schema_gen = schema_gen
        self._retry_budget = retry_budget
        self._unsettled: dict[int, bytes] = {}
        self._issued_seq = 0
        # 发出去、还没确认提交的最大存盘序号：它之后仍可能落库（哪怕重试先拿到了「被拒」，或空行释放没有回音），
        # 和重新认领之后的新实体拼在一起。下一次认领把它带给存档节点作废。
        self._unconfirmed_seq: dict[int, int] = {}

    async def load_and_claim(
        self, player_id: int, owner: bytes, owner_epoch: int = 0
    ) -> PlayerSnapshot:
        _check_owner(player_id, owner, owner_epoch)
        async with self._lock(player_id):
            if player_id in self._unsettled:
                raise SaveInDoubt("玩家仍有结果未明的存盘")
            floor = self._unconfirmed_seq.get(player_id, 0)
            request = self._protocol.message(
                "playerstore.LoadAndClaimRequest",
                player_id=player_id,
                owner_epoch=owner_epoch,
                instance_id=owner,
                binary_schema_gen=self._schema_gen,
                save_seq_floor=floor,
            )
            result = await self._request("LoadAndClaim", request)
            self._row_seq_reached(player_id, result.save_seq)
            self._check_result(result, {"LOAD_AND_CLAIM_CLAIMED"})
            if result.save_seq < floor:
                _CLAIM_FLOOR_IGNORED.inc()
                logger.error(
                    "[player_store] metric=player_store_claim_save_seq_floor_ignored player_id=%s floor=%s row_save_seq=%s "
                    "(store older than scene?); an earlier unconfirmed save of this process may still land",
                    player_id, floor, result.save_seq,
                )
            if (
                result.owner_epoch != owner_epoch or result.storage_id == 0
                or not 1 <= result.schema_gen <= self._schema_gen
            ):
                raise StoreUnavailable("认领响应的写权代次、数据世代或落点无效")
            rows: dict[int, bytes] = {}
            for row in result.rows:
                if row.kind in rows:
                    raise StoreUnavailable("认领响应含重复玩家数据行")
                rows[row.kind] = row.payload
            return self._claimed(PlayerSnapshot(
                player_id, owner, result.owner_epoch, result.save_seq, _validate_rows(rows),
                result.storage_id, result.schema_gen,
            ))

    async def release_detached(self, player_id: int, owner: bytes, owner_epoch: int) -> bool:
        _check_owner(player_id, owner, owner_epoch)
        async with self._lock(player_id):
            if player_id in self._unsettled or self._issued_seq == _MAX_UINT64:
                return False
            self._issued_seq = max(time.time_ns() // 1000, self._issued_seq + 1)
            request = self._protocol.message(
                "playerstore.SavePlayerRequest", player_id=player_id, owner_epoch=owner_epoch,
                instance_id=owner, save_seq=self._issued_seq, schema_gen=self._schema_gen, release=True,
            )
            self._note_unconfirmed(player_id, request.save_seq)
            path = f"{_STORE}/SavePlayer"
            try:
                # 无实体释放由下一次 LeaveScene 重试，本调用只发送一遍。
                async with asyncio.timeout(min(5.0, self._retry_budget)):
                    sign_service_call(path, request, "scene", time.time_ns() // 1_000_000, self._secret)
                    body = await self._call(path, request.SerializeToString(deterministic=True))
                result = self._protocol.parse("playerstore.SavePlayerResponse", body)
            except (OSError, DecodeError):
                return False
            except Exception as exc:
                if callable(getattr(exc, "code", None)):
                    return False
                raise
            enum = result.DESCRIPTOR.fields_by_name["result"].enum_type
            value = enum.values_by_number.get(result.result)
            self._save_answered(request, result, value)
            return value is not None and value.name in _DETACHED_SETTLED

    async def commit(
        self,
        snapshot: PlayerSnapshot,
        rows: Mapping[int, bytes],
        *,
        release: bool = False,
        force: bool = False,
        periodic: bool = False,
        audit_snapshots: tuple[Message, ...] = (),
    ) -> PlayerSnapshot:
        rows = _validate_rows(rows)
        _check_owner(snapshot.player_id, snapshot.owner, snapshot.owner_epoch)
        async with self._lock(snapshot.player_id):
            revision = self._revision(snapshot)
            previous = self._unsettled.get(snapshot.player_id)
            changes = self._changes(
                snapshot, revision, rows,
                release=release, force=force or previous is not None, periodic=periodic,
            )
            if changes is None:
                return snapshot
            request = self._protocol.message(
                "playerstore.SavePlayerRequest",
                player_id=snapshot.player_id,
                storage_id=snapshot.storage_id,
                owner_epoch=snapshot.owner_epoch,
                schema_gen=self._schema_gen,
                instance_id=snapshot.owner,
                release=release,
            )
            for kind, payload in changes.items():
                request.rows.add(kind=kind, payload=payload)
            request.audit_snapshots.extend(audit_snapshots)
            if previous is None:
                request.save_seq = max(
                    time.time_ns() // 1000, _next(snapshot.save_seq), _next(self._issued_seq)
                )
                self._issued_seq = request.save_seq
            else:
                sent = self._protocol.parse("playerstore.SavePlayerRequest", previous)
                request.save_seq = sent.save_seq
                if request != sent:
                    raise SaveInDoubt("请先用相同的快照和提交选项重试上一笔存盘")
            if request.ByteSize() > _MAX_WIRE_BYTES:
                _SAVE_REFUSED.inc(result="too_large")
                raise StoreRejected("SAVE_PLAYER_TOO_LARGE")
            self._unsettled[snapshot.player_id] = request.SerializeToString(deterministic=True)
            self._note_unconfirmed(snapshot.player_id, request.save_seq)
            try:
                result = await self._request("SavePlayer", request, prior_unknown=previous is not None)
            except StoreRejected:
                self._unsettled.pop(snapshot.player_id, None)
                raise
            except StoreUnavailable as exc:
                raise SaveInDoubt(f"玩家 {snapshot.player_id} 存盘结果待定") from exc
            verdict = result.DESCRIPTOR.fields_by_name["result"].enum_type.values_by_number.get(result.result)
            self._save_answered(request, result, verdict)
            if refused := _REFUSALS.get(verdict.name) if verdict else "other":
                _SAVE_REFUSED.inc(result=refused)
            self._check_result(result, {"SAVE_PLAYER_COMMITTED", "SAVE_PLAYER_EQUAL"}, snapshot.player_id)
            if audit_snapshots and not result.audit_outbox_written:
                _AUDIT_STORE_TOO_OLD.inc()
                logger.error("[player_store] save of player %s committed without its audit snapshot (store older than scene?)",
                             snapshot.player_id)
            return replace(
                self._saved(snapshot, revision, changes, request.save_seq, release),
                schema_gen=self._schema_gen,
            )

    def _note_unconfirmed(self, player_id: int, save_seq: int) -> None:
        self._unconfirmed_seq[player_id] = max(save_seq, self._unconfirmed_seq.get(player_id, 0))

    def _row_seq_reached(self, player_id: int, row_save_seq: int) -> None:
        """写权行的序号只升不降：它到过这个值，不大于它的旧请求就再也提交不了。"""
        if self._unconfirmed_seq.get(player_id, 0) <= row_save_seq:
            self._unconfirmed_seq.pop(player_id, None)

    def _save_answered(self, request: Message, result: Message, value) -> None:
        # 提交了，写权行就到了这一笔的序号；被拒时看应答带回的写权行序号（没读到写权行就拒的带 0）。
        committed = value is not None and value.name in {"SAVE_PLAYER_COMMITTED", "SAVE_PLAYER_EQUAL"}
        self._row_seq_reached(request.player_id, request.save_seq if committed else result.row_save_seq)

    def _check_result(self, result: Message, accepted: set[str], player_id: int = 0) -> None:
        enum = result.DESCRIPTOR.fields_by_name["result"].enum_type
        value = enum.values_by_number.get(result.result)
        if value is None or result.result == 0:
            error = SaveInDoubt if player_id else StoreUnavailable
            raise error("玩家存储响应结果未知")
        if player_id:
            self._unsettled.pop(player_id, None)
        if value.name not in accepted:
            raise StoreRejected(value.name, row_owner_epoch=0 if player_id else result.owner_epoch)

    async def _request(
        self, method: str, request: Message, *, prior_unknown: bool = False
    ) -> Message:
        path = f"{_STORE}/{method}"
        delay = 0.5
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._retry_budget
        try:
            async with asyncio.timeout_at(deadline):
                while True:
                    try:
                        sign_service_call(path, request, "scene", time.time_ns() // 1_000_000, self._secret)
                        reply = await self._call(path, request.SerializeToString(deterministic=True))
                        response = self._protocol.parse(f"playerstore.{method}Response", reply)
                        enum = response.DESCRIPTOR.fields_by_name["result"].enum_type
                        if response.result and response.result in enum.values_by_number:
                            return response
                    except (OSError, DecodeError):
                        pass
                    except Exception as exc:
                        if not callable(getattr(exc, "code", None)):
                            raise
                        status = exc.code().name
                        if status in {"PERMISSION_DENIED", "UNAUTHENTICATED", "UNIMPLEMENTED"}:
                            if prior_unknown:
                                raise StoreUnavailable(f"{path} 重试被拒，先前请求结果待定") from exc
                            raise StoreRejected(status) from exc
                    prior_unknown = True
                    await asyncio.sleep(random.uniform(delay / 2, delay))
                    delay = min(delay * 2, 5.0)
        except TimeoutError as exc:
            raise StoreUnavailable(f"{path} 超出重试预算") from exc


def _validate_rows(rows: Mapping[int, bytes]) -> dict[int, bytes]:
    result = dict(rows)
    for kind, payload in result.items():
        if not isinstance(kind, int) or kind not in PlayerRowKind._value2member_map_ or not isinstance(payload, bytes):
            raise ValueError(f"玩家数据行无效: {kind}")
    return result


def _check_save_size(changes: Mapping[int, bytes]) -> None:
    sizes = [len(payload) for payload in changes.values()]
    if sum(sizes) > _MAX_SAVE_BYTES or any(size > _MAX_ROW_BYTES for size in sizes):
        _SAVE_REFUSED.inc(result="too_large")
        raise StoreRejected("SAVE_PLAYER_TOO_LARGE")


def _check_owner(player_id: int, owner: bytes, epoch: int, *, allow_zero: bool = False) -> None:
    if type(player_id) is not int or not 1 <= player_id <= _MAX_UINT64:
        raise ValueError("player_id 必须是非零 uint64")
    if not isinstance(owner, bytes) or not 1 <= len(owner) <= 64:
        raise ValueError("owner 必须是 1 至 64 字节")
    if type(epoch) is not int or not int(not allow_zero) <= epoch <= _MAX_UINT64:
        raise ValueError("owner_epoch 超出有效范围")


def _next(value: int) -> int:
    if value >= _MAX_UINT64:
        raise StoreRejected("SAVE_SEQ_EXHAUSTED")
    return value + 1
