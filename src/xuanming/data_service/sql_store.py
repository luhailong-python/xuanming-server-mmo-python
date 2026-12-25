"""MySQL/TiDB store for data_service: the account directory (1..64 logical shards) and the ledger database.

Every SQL statement is the Go one (``go/data_service/internal/store``) with ``?`` turned into ``%s``.
Transactions run through ``portal_sql.connection`` (bounded acquire, a failed connection is discarded).
The pool must use READ-COMMITTED and autocommit; ``open_pool`` sets both.
"""

import asyncio
import hashlib
import logging
import random
import time

import aiomysql
import pymysql
from google.protobuf.message import DecodeError

from .. import portal_sql
from ..data.id_segments import reserve_ids
from ..grpc_runtime import service_digest
from .errors import (Conflict, DirectoryError, Full, Invalid, Missing, NameConflict, NameInUse, NameOutsideWindow,
                     NotCommitted, RetryLater, TxNeverBegan, ZoneConflict)
from .model import (
    AccountDirectoryRead,
    DELETION_DELETING,
    DELETION_LEASE_MS,
    DELETION_NONE,
    DELETION_OUTCOME_BLOCKED,
    DELETION_OUTCOME_NOT_FOUND,
    DELETION_OUTCOME_OK,
    DELETION_OUTCOME_RETRY,
    DELETION_OUTCOME_TOO_LATE,
    DELETION_PENDING,
    DELETION_SOURCE_ADMIN,
    DELETION_SOURCE_USER,
    INITIAL_OWNER_EPOCH,
    INITIAL_SAVE_SEQ,
    MAX_APPEARANCE_ID_BYTES,
    MAX_DELETION_CLAIM,
    MAX_DELETION_COOLING_OFF_MS,
    MAX_ROLE_BYTES,
    MAX_UINT64,
    NAME_BATCH_LIMIT,
    RENAME_BUSY,
    RENAME_COOLDOWN,
    RENAME_EXPIRED,
    RENAME_FROZEN,
    RENAME_INVALID,
    RENAME_NOT_FOUND,
    RENAME_OK,
    RENAME_SAME_NAME,
    RENAME_STALE_SEQ,
    RENAME_STATE_COMMITTED,
    RENAME_STATE_PENDING,
    RENAME_STATE_REJECTED,
    RENAME_STATE_REJECTED_DIRTY,
    RENAME_STATE_SETTLED,
    RENAME_TAKEN,
    ROUTE_BATCH_LIMIT,
    ROUTE_SHARDS,
    SCHEMA_GEN,
    STAGE1_TRADABLE_MATERIAL_LIFETIME_LIMIT,
    Ownership,
    valid_account,
    valid_pi,
)
from . import metrics, names
from .shards import DirectoryShards
from .sql_audit import _SqlAuditMixin
from .sql_recall import _SqlRecallChannelMixin
from .sql_refs import PENDING_GRACE_MS, RoleRef, _SqlRefMixin, new_ref_nonce
from .sql_removal import _SqlRemovalMixin
from .sql_trade import _SqlTradeMixin

logger = logging.getLogger(__name__)

DB_NOW_MS = "CAST(UNIX_TIMESTAMP(NOW(3)) * 1000 AS UNSIGNED)"   # route_store.go dbNowMsSQL
OWNERSHIP_COLUMNS = "account,role_proto,owner_revision,trade_listing_id,prepare_token"
ROUTE_COLUMNS = "home_zone, storage_id, placement_version, rev, updated_by, created_at_ms, updated_at_ms"
LOCK_ERRORS = (1205, 1213, 9007)  # lock wait timeout, deadlock, TiDB write conflict
DUP_ENTRY = 1062
DEAD_HOLDER_ACK_DIGEST = hashlib.sha256(b"account-role-dead-holder-v1").digest()  # account_role_dead_holder.go
NAME_ATTEMPTS = 3             # playerNameReserveAttempts / playerNameReleaseAttempts
RENAME_OPEN_STATES = (RENAME_STATE_PENDING, RENAME_STATE_COMMITTED, RENAME_STATE_REJECTED_DIRTY)  # 没收完的改名
RENAME_FINISH_TIMEOUT_SEC = 2.0
# 后台收尾（maintain）：静置这么久才接着做，前台请求自己会收尾，不和它抢。
MAINTAIN_BATCH = 64
REMOVAL_RESUME_AFTER_MS = 5 * 60_000
RENAME_RESUME_AFTER_MS, RENAME_STALE_AFTER_MS = 30_000, 10 * 60_000
DELETION_OVERDUE_MS = 24 * 3600_000

LOCK_OWNERSHIP = f"SELECT {OWNERSHIP_COLUMNS} FROM account_role WHERE player_id=%s FOR UPDATE"
ROUTE_LOCK_ROW = f"SELECT {ROUTE_COLUMNS} FROM player_route WHERE route_shard = %s AND player_id = %s FOR UPDATE"
ROUTE_READ_ROW = f"SELECT {ROUTE_COLUMNS} FROM player_route WHERE route_shard = %s AND player_id = %s"
ROUTE_INSERT_NEW = (
    "INSERT INTO player_route (route_shard, player_id, home_zone, storage_id, placement_version,"
    f" rev, updated_by, created_at_ms, updated_at_ms) VALUES (%s, %s, %s, %s, %s, 1, %s, {DB_NOW_MS}, {DB_NOW_MS})"
    " ON DUPLICATE KEY UPDATE player_id = player_id")
ROUTE_FILL_HOME = (f"UPDATE player_route SET home_zone = %s, rev = rev + 1, updated_by = %s, updated_at_ms = {DB_NOW_MS}"
                   " WHERE route_shard = %s AND player_id = %s AND rev = %s AND home_zone IS NULL")
ROUTE_FILL_HOME_PLACEMENT = (
    "UPDATE player_route SET home_zone = %s, storage_id = %s, placement_version = 1, rev = rev + 1,"
    f" updated_by = %s, updated_at_ms = {DB_NOW_MS}"
    " WHERE route_shard = %s AND player_id = %s AND rev = %s AND home_zone IS NULL AND storage_id IS NULL")
NAME_RESERVE = ("INSERT INTO player_name (player_id, name, name_norm, created_ms) VALUES (%s, %s, %s, %s)"
                " ON DUPLICATE KEY UPDATE player_id = player_id")
NAME_OWNER_UPSERT = ("INSERT INTO player_name_owner (player_id, name_norm, name) VALUES (%s, %s, %s)"
                     " ON DUPLICATE KEY UPDATE player_id = player_id")
NAME_OWNER_DELETE = "DELETE FROM player_name_owner WHERE player_id = %s AND name_norm = %s"
NAME_RELEASE = ("DELETE player_name FROM player_name FORCE INDEX (PRIMARY)"
                " WHERE player_id = %s AND name_norm = %s AND created_ms >= %s AND bound_ms = 0")
NAME_TAKE_OVER = ("UPDATE player_name SET player_id = %s, name = %s, created_ms = %s, bound_ms = 0, held_until_ms = 0"
                  " WHERE name_norm = %s AND player_id = %s AND held_until_ms = %s AND held_until_ms <= %s")
NAME_BIND = "UPDATE player_name SET bound_ms = %s WHERE name_norm = %s AND player_id = %s AND bound_ms = 0"
NAME_HOLDER = "SELECT player_id, held_until_ms FROM player_name WHERE name_norm = %s"
NAME_ROW_STATE = "SELECT created_ms, bound_ms FROM player_name WHERE player_id = %s AND name_norm = %s"
ACCOUNT_ROLE_TRADABLE_QUOTA_TABLE = "account_role_tradable_quota"
# 按账号建的个人数据，和账号行在同一个事务里删。每张带身份字段的表归哪一类见 tests/test_account_deletion_inventory.py。
ACCOUNT_KEYED_TABLES = (ACCOUNT_ROLE_TRADABLE_QUOTA_TABLE, "account_channel_identity", "account_directory")


APPEARANCE_PROJECT_ROUNDS = 3  # 一次投影最多写几次目录
PLAYER_STORE_KIND_PROFILE = 4
PLAYER_STORE_KIND_CHARACTER = 6
SHOWCASE_SLOT_CHAT_BUBBLE = 3
SHOWCASE_SLOT_SHARE_CARD = 4
# 替聊天读存档库的时限。聊天整次调用给 2 秒(chat/store.py 的 _PROFILE_TIMEOUT_SEC),存档库卡住时到点放手,目录那一半还来得及交回去。
CHAT_PROFILE_READ_TIMEOUT_SEC = 1.0


def extract_chat_showcase_skins(database_type, payload: bytes) -> tuple[int, int]:
    """从 player_store PROFILE(kind=4) payload 只读提取聊天气泡(slot=3)与分享卡底纹(slot=4)；非法或无拥有位图返回 (0, 0)。"""
    if not payload:
        return 0, 0
    try:
        row = database_type.FromString(bytes(payload))
    except DecodeError:
        return 0, 0
    if not row.HasField("profile_component"):
        return 0, 0
    prof = row.profile_component
    if len(prof.showcase_cosmetic_owned_bits) == 0:
        return 0, 0
    equipped = prof.equipped_showcase_cosmetics
    return int(equipped.get(SHOWCASE_SLOT_CHAT_BUBBLE, 0)), int(equipped.get(SHOWCASE_SLOT_SHARE_CARD, 0))


def _chunks(items, size):
    for start in range(0, len(items), size):
        yield items[start:start + size]


def _marks(count: int) -> str:
    return ",".join(["%s"] * count)


class SqlStore(_SqlTradeMixin, _SqlAuditMixin, _SqlRecallChannelMixin, _SqlRefMixin, _SqlRemovalMixin):
    """``pools`` 是目录各片的连接池，下标就是片号；``ledger`` 是流水、快照、GM 回收那个库的。每条语句、每个事务都要写明在哪个库上跑。"""

    def __init__(self, pools, ledger, protocol, *, max_roles: int = 5, storage_pools=None,
                 writer: str = "data_service@py", id_region: int = 0) -> None:
        self.shards, self.ledger = DirectoryShards(pools), ledger
        self.protocol, self.max_roles = protocol, max_roles
        self.storage_pools = storage_pools or {}  # storage_id -> pool; also the storage allow-list
        self.writer = writer
        self.id_region = id_region
        self._settling: set[asyncio.Task] = set()  # 在途的删角收尾，close() 等它们做完
        self._stale_refs: dict[tuple[str, int], None] = {}  # 读列表时发现的陈旧索引，等后台清
        self.role_type = protocol.message_class("AccountSimplePlayer")
        self.database_type = protocol.message_class("player_database")

    # -- plumbing ------------------------------------------------------------------------------------
    async def _tx(self, pool, work):
        """Run ``work(cursor)`` in one transaction on ``pool``. Business outcomes roll back cleanly and keep the connection."""
        failure, began = None, False
        try:
            async with portal_sql.connection(pool) as conn:
                await conn.begin()
                began = True
                try:
                    async with conn.cursor() as cursor:
                        result = await work(cursor)
                except DirectoryError as error:
                    await conn.rollback()
                    failure = error
                else:
                    await conn.commit()
                    return result
        except Exception as error:
            if not began:
                raise TxNeverBegan(str(error)) from error
            raise
        raise failure

    async def _one(self, pool, sql, args=()):
        """One auto-committed statement on ``pool``; returns ``(rowcount, rows)``."""
        async with portal_sql.connection(pool) as conn, conn.cursor() as cursor:
            await cursor.execute(sql, args)
            return cursor.rowcount, await cursor.fetchall()

    async def _all_shards(self, sql, args=()) -> list:
        """每一片都查一遍，结果拼在一起。任何一片失败整次报错：少一片的结果会被当成「没有」。"""
        results = await asyncio.gather(*(self._one(pool, sql, args) for pool in self.shards.pools))
        return [row for _, rows in results for row in rows]

    async def _sweep_shards(self, sql, args: tuple, limit: int) -> list:
        """后台清扫用：从随机一片起逐片找，凑够 ``limit`` 行就停；``sql`` 的最后一个占位符是行数。

        起点随机，积压多的片才不会一直占着名额；一片连不上不挡别的片，一行都没找到时才把错误抛出去。
        """
        pools, rows, failure = self.shards.pools, [], None
        start = random.randrange(len(pools))
        for offset in range(len(pools)):
            try:
                _, found = await self._one(pools[(start + offset) % len(pools)], sql, (*args, limit - len(rows)))
            except Exception as error:
                failure = error
                logger.error("[account-directory] shard %d is skipped this round: %r", (start + offset) % len(pools), error)
                continue
            rows += found
            if len(rows) >= limit:
                break
        if failure is not None and not rows:
            raise failure
        return rows

    async def _rows_of_players(self, sql: str, player_ids) -> list:
        """按玩家片拆组并行读，``sql`` 里的 ``{ids}`` 换成占位符。任一片失败整批报错。"""
        results = await asyncio.gather(*(self._one(pool, sql.replace("{ids}", _marks(len(ids))), ids)
                                         for pool, ids in self.shards.by_player(player_ids)))
        return [row for _, rows in results for row in rows]

    async def _locked(self, pool, sql, args=()):
        """Retry a single statement after lock errors (1205/1213/9007) with jitter, like the name store."""
        for attempt in range(1, NAME_ATTEMPTS + 1):
            try:
                return await self._one(pool, sql, args)
            except pymysql.err.MySQLError as error:
                if error.args[0] not in LOCK_ERRORS or attempt == NAME_ATTEMPTS:
                    raise
                await asyncio.sleep(random.uniform(0.01, 0.05))

    @staticmethod
    def _decode(player: int, account: bytes, raw: bytes, rev: int, listing: int, prepare: int, role_type):
        role = role_type()
        if len(raw) > MAX_ROLE_BYTES:
            raise RuntimeError("角色归属原件越界")
        role.ParseFromString(raw)
        account = bytes(account).decode()
        if (role.player_id != player or not player or not rev or (account and not valid_account(account))
                or (not account and (listing or prepare)) or (listing and prepare)):
            raise RuntimeError("角色归属原件损坏")
        return Ownership(account, bytes(raw), rev, listing, prepare)

    # -- account directory ---------------------------------------------------------------------------
    async def _read_account_detail_in(self, cursor, account: str):
        await cursor.execute(
            "SELECT account,deletion_state,deletion_execute_after_ms,real_name_pi "
            "FROM account_directory WHERE account=%s", (account,),
        )
        row = await cursor.fetchone()
        if row is None:
            return None, []
        refs = await self._read_refs(cursor, account)
        detail = {
            "deletion_state": int(row[1]),
            "deletion_execute_after_ms": int(row[2]),
            "real_name_pi": bytes(row[3] or b"").decode("utf-8"),
        }
        return detail, refs

    async def _read_account(self, account: str):
        """无锁读取目录行存在性与有序 ref 列表。"""
        detail, refs = await self._tx(self.shards.account(account),
                                      lambda cursor: self._read_account_detail_in(cursor, account))
        return detail is not None, refs

    @staticmethod
    async def _lock_directory(cursor, account: str, create: bool) -> int:
        if not valid_account(account):
            raise Invalid("account")
        if create:
            await cursor.execute(
                "INSERT INTO account_directory(account,created_ms) VALUES (%s,UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000)"
                " ON DUPLICATE KEY UPDATE account=account", (account,),
            )
        await cursor.execute("SELECT account,deletion_state FROM account_directory WHERE account=%s FOR UPDATE",
                             (account,))
        row = await cursor.fetchone()
        if row is None:
            raise Missing(account)
        return int(row[1])

    async def _roles_of_refs(self, account: str, refs: list[RoleRef]) -> list[bytes]:
        """按真相 account_role.account 过滤 ref，返回有序角色序列化字节列表。陈旧的不进列表，交给后台清。"""
        if not refs:
            return []
        rows = await self._rows_of_players(f"SELECT player_id,{OWNERSHIP_COLUMNS} FROM account_role WHERE player_id IN ({{ids}})",
                                           [ref.player_id for ref in refs])
        owners = {row[0]: self._decode(*row, self.role_type) for row in rows}
        roles = []
        for ref in refs:
            owned = owners.get(ref.player_id)
            if owned is not None and owned.account == account:
                roles.append(owned.role)
            elif not ref.held_ms:  # 已标保留的在后台的复核名额里轮着重判，不再排队
                self._note_stale_ref(account, ref.player_id)
        return roles

    async def _ensure_account_with_receipt(self, account: str) -> int:
        """建账号行并查询是否曾注销过（返回 previous_deleted_ms）。"""
        digest = hashlib.sha256(account.encode("utf-8")).digest()

        async def work(cursor):
            await self._lock_directory(cursor, account, True)
            await cursor.execute(
                "SELECT deleted_ms FROM account_deletion_receipt WHERE account_digest=UNHEX(%s)",
                (digest.hex(),),
            )
            row = await cursor.fetchone()
            return int(row[0]) if row else 0

        return await self._tx(self.shards.account(account), work)

    async def read_account_with_lifecycle(self, account: str, create: bool) -> AccountDirectoryRead:
        """同一次读取账号角色列表、注销生命周期与实名 pi。"""
        if not valid_account(account):
            raise Invalid("account")
        async def read(cursor):
            return await self._read_account_detail_in(cursor, account)

        detail, refs = await self._tx(self.shards.account(account), read)
        previous_deleted_ms = 0
        if detail is None:
            if not create:
                raise Missing(account)
            previous_deleted_ms = await self._ensure_account_with_receipt(account)
            detail, refs = await self._tx(self.shards.account(account), read)
            if detail is None:
                detail = {"deletion_state": 0, "deletion_execute_after_ms": 0, "real_name_pi": ""}
        roles = await self._roles_of_refs(account, refs)
        return AccountDirectoryRead(
            roles=roles,
            deletion_state=detail["deletion_state"],
            deletion_execute_after_ms=detail["deletion_execute_after_ms"],
            previous_deleted_ms=previous_deleted_ms,
            real_name_pi=detail["real_name_pi"],
        )

    async def read_account(self, account: str, create: bool) -> list[bytes]:
        return (await self.read_account_with_lifecycle(account, create)).roles

    async def account_deletion_state(self, account: str) -> int:
        """点读账号注销状态；账号行不存在返回 DELETION_NONE(0)。"""
        if not valid_account(account):
            raise Invalid("account")
        _, rows = await self._one(self.shards.account(account),
                                  "SELECT deletion_state FROM account_directory WHERE account=%s", (account,))
        return int(rows[0][0]) if rows else DELETION_NONE

    async def _read_owner(self, player: int) -> Ownership | None:
        _, rows = await self._one(self.shards.player(player), f"SELECT {OWNERSHIP_COLUMNS},initial_player_commit "
                                  "FROM account_role WHERE player_id=%s", (player,))
        if not rows:
            return None
        account, raw, rev, listing, prepare, initial = rows[0]
        owned = self._decode(player, account, raw, rev, listing, prepare, self.role_type)
        return Ownership(owned.account, owned.role, rev, listing, prepare, initial == 1)

    async def lookup_role(self, player_id: int) -> Ownership:
        if not player_id:
            raise Invalid("player_id")
        owned = await self._read_owner(player_id)
        if owned is None or not owned.account:  # a tombstone counts as missing
            raise Missing(player_id)
        return Ownership(owned.account, owned.role, owned.owner_revision, owned.trade_listing_id, 0,
                         owned.initial_player_commit)

    def _check_replay(self, old: Ownership, account: str, role) -> None:
        """checkCreateReplay: same account, same role, no trade token, not a tombstone."""
        if (not old.account or old.trade_listing_id or old.prepare_token or old.account != account
                or self.role_type.FromString(old.role) != role):
            raise Conflict("role exists with a different owner or content")

    async def create_role(self, account: str, role) -> list[bytes]:
        """The four create steps of Go ``createRoleWithInitialRows`` (single shard)."""
        if not valid_account(account) or not role.player_id or role.ByteSize() > MAX_ROLE_BYTES:
            raise Invalid("role")
        raw = role.SerializeToString()
        try:
            old = await self._read_owner(role.player_id)
        except Exception as error:
            raise NotCommitted(str(error)) from error
        if old is not None:  # replay of a committed create: no store writes, errors here are not "not committed"
            self._check_replay(old, account, role)
            await self._bind_name(role)
            await self._activate_created_ref(account, role.player_id)
            return await self._role_list(account)
        nonce = new_ref_nonce()
        try:
            storage = await self._initial_storage(role)
            try:
                await self._reserve_ref(account, role.player_id, role.zone_id, nonce)
                await self._write_initial_rows(storage, role)
            except Full:  # 满位时什么都没写
                raise
            except Exception:
                await self._release_own_ref(account, role.player_id, nonce)  # 写没写成都按这次的 nonce 删
                raise
        except (Conflict, Full, Invalid):
            raise
        except Exception as error:
            raise NotCommitted(str(error)) from error
        try:
            await self._commit_role(account, role, raw, storage)
        except NotCommitted:
            await self._release_own_ref(account, role.player_id, nonce)
            raise
        except TxNeverBegan as error:  # BEGIN itself failed: no role row was written
            await self._release_own_ref(account, role.player_id, nonce)
            raise NotCommitted(str(error)) from error
        except Conflict:  # 别人先建了或已删除：这条索引现在就能证明陈旧，证明不了的（路由不符）留给后台
            await self._reap_own_ref(account, role.player_id)
            raise
        await self._bind_name(role)
        await self._activate_created_ref(account, role.player_id)
        return await self._role_list(account)

    async def _role_list(self, account: str) -> list[bytes]:
        _, refs = await self._read_account(account)
        return await self._roles_of_refs(account, refs)

    async def _initial_storage(self, role) -> int:
        if not role.zone_id:
            raise RuntimeError("role has no home zone")
        _, rows = await self._one(self.shards.player(role.player_id), ROUTE_READ_ROW,
                                  (role.player_id % ROUTE_SHARDS, role.player_id))
        if not rows or rows[0][0] is None:
            raise RuntimeError(f"player {role.player_id} has no route")
        home, storage, version, rev, *_ = rows[0]
        if home != role.zone_id or not rev or storage is None:
            raise Conflict("route does not match the role")
        if storage not in self.storage_pools:
            raise RuntimeError(f"storage {storage} is not allowed")
        return storage

    async def _activate_created_ref(self, account: str, player: int) -> None:
        """建角已经提交，写 ACTIVE 失败不改结果：后台按真相补。"""
        try:
            await self._activate_ref(account, player)
        except Exception:
            logger.exception("[account-role-ref] activate failed: player=%d", player)

    async def _bind_name(self, role) -> None:
        """Best effort after commit: reserved -> bound. shortcut: no Restore path when the name row is gone."""
        if not role.name:
            return
        try:
            _, norm, verdict = names.normalize(role.name)
            owned = await self._read_owner(role.player_id)
            if verdict == names.OK and owned is not None and self.role_type.FromString(owned.role).name == role.name:
                await self._one(self.shards.name(norm), NAME_BIND, (await self._now_ms(), norm, role.player_id))
        except Exception:
            metrics.NAME_BIND_FAILURES.inc(reason="error")
            logger.exception("[player-name] name of a committed role is not bound: player=%d", role.player_id)

    async def _now_ms(self) -> int:
        _, rows = await self._one(self.shards.pools[0], f"SELECT {DB_NOW_MS}")
        return rows[0][0]

    async def _write_initial_rows(self, storage: int, role) -> None:
        """upsertInitialPlayerStoreRows: two player_store rows, ODKU no-op, read back and compare."""
        database = self.database_type(uint32_pb_component={"class": role.class_id},
                                      profile_component={"name": role.name, "appearance_id": role.appearance_id,
                                                         "gender": role.gender})
        rows = [(0, 1, b""), (4, 0, database.SerializeToString(deterministic=True))]  # OWNER released, PROFILE
        values = ",".join(["(%s,%s,%s,%s,%s,'',%s,UNHEX(%s))"] * len(rows))
        args = []
        for kind, released, payload in rows:
            args += [role.player_id, kind, INITIAL_OWNER_EPOCH, INITIAL_SAVE_SEQ, SCHEMA_GEN, released, payload.hex()]

        async def work(cursor):
            await cursor.execute("INSERT INTO player_store (player_id,kind,owner_epoch,save_seq,schema_gen,"
                                 f"holder_instance,released,payload) VALUES {values} "
                                 "ON DUPLICATE KEY UPDATE player_id=player_id", args)
            await cursor.execute("SELECT kind,owner_epoch,save_seq,schema_gen,holder_instance,released,payload "
                                 "FROM player_store WHERE player_id=%s ORDER BY kind FOR UPDATE", (role.player_id,))
            existing = await cursor.fetchall()
            same = len(existing) == len(rows) and all(
                (got[0], got[1], got[2], got[5], len(got[4] or b""), bytes(got[6])) ==
                (kind, INITIAL_OWNER_EPOCH, INITIAL_SAVE_SEQ, released, 0, payload) and got[3] <= SCHEMA_GEN
                for got, (kind, released, payload) in zip(existing, rows))
            if not same:
                raise Conflict("player_store already holds other rows")

        await self._tx(self.storage_pools[storage], work)

    async def _commit_role(self, account: str, role, raw: bytes, storage: int) -> None:
        """The commit point: route row check, then a strict INSERT into account_role."""
        async def work(cursor):
            await self._require_writable(cursor)
            await cursor.execute(ROUTE_LOCK_ROW, (role.player_id % ROUTE_SHARDS, role.player_id))
            route = await cursor.fetchone()
            if route is None:
                raise Conflict("route row missing")
            home, route_storage, _, rev, *_ = route
            if home != role.zone_id or not rev or route_storage != storage:
                raise Conflict("route changed")
            await cursor.execute(LOCK_OWNERSHIP, (role.player_id,))
            row = await cursor.fetchone()
            if row is not None:
                owned = self._decode(role.player_id, row[0], row[1], row[2], row[3], row[4], self.role_type)
                return self._check_replay(owned, account, role)
            try:
                await cursor.execute(
                    "INSERT INTO account_role(player_id,account,role_proto,owner_revision,updated_ms,"
                    "initial_player_commit,fence_version) VALUES (%s,%s,UNHEX(%s),1,"
                    "UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000,1,1)", (role.player_id, account, raw.hex()))
            except pymysql.err.IntegrityError as error:
                if error.args[0] == DUP_ENTRY:
                    raise Conflict("role row already exists") from error
                raise

        await self._tx(self.shards.player(role.player_id), work)

    @staticmethod
    async def _require_writable(cursor) -> None:
        await cursor.execute("SELECT writable FROM route_meta WHERE id = 1")
        row = await cursor.fetchone()
        if row is None:
            raise RuntimeError("route_meta: row id=1 missing; apply config/data_service_schema.sql")
        if row[0] != 1:
            raise RuntimeError(f"route_meta: writable!=1, route writers are frozen (writable={row[0]})")

    # -- role admissions -----------------------------------------------------------------------------
    @staticmethod
    async def _lock_admission_role(cursor, player: int, revision: int) -> Ownership:
        await cursor.execute(LOCK_OWNERSHIP, (player,))
        row = await cursor.fetchone()
        if row is None:
            raise Missing(player)
        return Ownership(bytes(row[0]).decode(), bytes(row[1]), row[2], row[3], row[4])

    @staticmethod
    async def _read_admission(cursor, identity_type, player: int, instance: str):
        await cursor.execute(
            "SELECT highest_generation,closed_through,identity_proto,request_digest,required_owner_epoch,"
            "required_save_seq,close_digest,updated_ms FROM account_role_admission "
            "WHERE player_id=%s AND scene_instance_id=%s FOR UPDATE", (player, instance))
        row = await cursor.fetchone()
        if row is None:
            return None
        highest, closed, raw, digest, epoch, seq, close_digest, _ = row
        identity = identity_type.FromString(bytes(raw))
        if (len(raw) > 1024 or identity.player_id != player or identity.scene_instance_id != instance
                or identity.generation != highest or closed > highest or len(digest) != 32
                or len(close_digest or b"") not in (0, 32) or (epoch == 0) != (seq == 0)):
            raise RuntimeError("角色入场登记原件损坏")
        return dict(highest=highest, closed=closed, identity=identity, digest=bytes(digest), epoch=epoch,
                    seq=seq, close_digest=bytes(close_digest or b""))

    async def register_admission(self, identity, digest: bytes) -> int:
        """Go ``AccountRoleAdmissionStore.Register``: one player-shard transaction, idempotent per generation."""
        raw = identity.SerializeToString()

        async def work(cursor):
            owned = await self._lock_admission_role(cursor, identity.player_id, identity.owner_revision)
            if owned.owner_revision != identity.owner_revision or owned.trade_listing_id:
                raise Conflict("owner revision changed or role is frozen")
            row = await self._read_admission(cursor, type(identity), identity.player_id, identity.scene_instance_id)
            if row is None:
                await cursor.execute(
                    "INSERT INTO account_role_admission(player_id,scene_instance_id,highest_generation,closed_through,"
                    "identity_proto,request_digest,required_owner_epoch,required_save_seq,close_digest,updated_ms) "
                    f"VALUES (%s,%s,%s,0,UNHEX(%s),UNHEX(%s),0,0,'',{DB_NOW_MS})",
                    (identity.player_id, identity.scene_instance_id, identity.generation, raw.hex(), digest.hex()))
                return 0
            if identity.generation <= row["closed"] or identity.generation < row["highest"]:
                raise Conflict("generation is closed or stale")
            if identity.generation == row["highest"]:
                if row["digest"] != digest:
                    raise Conflict("same generation, different request")
                return row["closed"]
            old = row["identity"]
            if old.scene_node_id != identity.scene_node_id or old.zone_id != identity.zone_id:
                raise Conflict("scene instance moved to another node or zone")
            await cursor.execute(
                f"UPDATE account_role_admission SET highest_generation=%s,identity_proto=UNHEX(%s),request_digest=UNHEX(%s),"
                f"updated_ms={DB_NOW_MS} WHERE player_id=%s AND scene_instance_id=%s",
                (identity.generation, raw.hex(), digest.hex(), identity.player_id, identity.scene_instance_id))
            return row["closed"]

        return await self._tx(self.shards.player(identity.player_id), work)

    async def close_admissions(self, request, digest: bytes) -> int:
        """Go ``CloseAdmissions``. ``identity`` lets it close a generation SQL has never seen (closing fence)."""
        async def work(cursor):
            await cursor.execute(LOCK_OWNERSHIP, (request.player_id,))
            role = await cursor.fetchone()
            if role is None:
                raise Missing(request.player_id)
            if role[2] > request.owner_revision:  # transferred away: nothing left to close
                return request.through_generation
            if role[2] != request.owner_revision:
                raise Conflict("owner revision differs")
            identity_type = self.protocol.message_class("common.base.RoleAdmissionIdentity")
            row = await self._read_admission(cursor, identity_type, request.player_id, request.scene_instance_id)
            if row is None:
                return await self._write_closing_fence(cursor, request, None, digest)
            # 本实例还是当前交易没排空的持有者：登记只能由 AckDrain 或判死关，这里先关了交易就卡在 FREEZING。
            await cursor.execute("SELECT 1 FROM account_role_trade_holder WHERE listing_id=%s AND scene_instance_id=%s "
                                 "AND drained=0", (role[3], request.scene_instance_id))
            if await cursor.fetchone() is not None:
                raise Conflict("this instance still holds the role for a trade")
            if request.through_generation > row["highest"]:
                return await self._write_closing_fence(cursor, request, row, digest)
            if row["identity"].owner_revision != request.owner_revision or request.through_generation < row["closed"]:
                raise Conflict("close range")
            if request.through_generation == row["closed"]:
                if row["close_digest"] not in (digest, DEAD_HOLDER_ACK_DIGEST):
                    raise Conflict("closed with a different request")
            else:
                epoch, seq = self._raised_floor(request, row)
                await cursor.execute(
                    f"UPDATE account_role_admission SET closed_through=%s,required_owner_epoch=%s,required_save_seq=%s,"
                    f"close_digest=UNHEX(%s),updated_ms={DB_NOW_MS} WHERE player_id=%s AND scene_instance_id=%s",
                    (request.through_generation, epoch, seq, digest.hex(), request.player_id,
                     request.scene_instance_id))
            return request.through_generation

        return await self._tx(self.shards.player(request.player_id), work)

    @staticmethod
    def _raised_floor(request, row) -> tuple[int, int]:
        return max((request.required_owner_epoch, request.required_save_seq), (row["epoch"], row["seq"]))

    async def _write_closing_fence(self, cursor, request, row, digest: bytes) -> int:
        """Go ``writeClosingFence``：登记结局未知、其实没落地的这一代，据 scene 的原件写一行直接关到这一代。

        迟到落地的同代登记被 closed_through 挡住，scene 不用一直重发。没带原件只能关 SQL 里已有的世代。
        """
        if not request.HasField("identity"):
            raise Missing("admission") if row is None else Conflict("close range")
        identity, raw = request.identity, request.identity.SerializeToString().hex()
        registered = service_digest(self.protocol.message("data_service.RegisterRoleAdmissionRequest", identity=identity))
        generation = request.through_generation
        if row is None:
            await cursor.execute(
                "INSERT INTO account_role_admission(player_id,scene_instance_id,highest_generation,closed_through,"
                "identity_proto,request_digest,required_owner_epoch,required_save_seq,close_digest,updated_ms) "
                f"VALUES (%s,%s,%s,%s,UNHEX(%s),UNHEX(%s),%s,%s,UNHEX(%s),{DB_NOW_MS})",
                (request.player_id, request.scene_instance_id, generation, generation, raw, registered,
                 request.required_owner_epoch, request.required_save_seq, digest.hex()))
            return generation
        old = row["identity"]
        if ((old.scene_node_id, old.zone_id) != (identity.scene_node_id, identity.zone_id)
                or (row["closed"] < row["highest"] and old.owner_revision != request.owner_revision)):
            raise Conflict("scene instance moved, or an older revision is still open")
        epoch, seq = self._raised_floor(request, row)
        await cursor.execute(
            "UPDATE account_role_admission SET highest_generation=%s,closed_through=%s,identity_proto=UNHEX(%s),"
            "request_digest=UNHEX(%s),required_owner_epoch=%s,required_save_seq=%s,close_digest=UNHEX(%s),"
            f"updated_ms={DB_NOW_MS} WHERE player_id=%s AND scene_instance_id=%s",
            (generation, generation, raw, registered, epoch, seq, digest.hex(), request.player_id,
             request.scene_instance_id))
        return generation

    # -- routing -------------------------------------------------------------------------------------
    async def register_zone(self, player_id: int, home: int, storage: int) -> str:
        """Go ``RegisterHome`` (W1), returns what it did. Never overwrites a mapped home; conflict raises ``ZoneConflict``."""
        shard = player_id % ROUTE_SHARDS

        async def work(cursor):
            await self._require_writable(cursor)
            await cursor.execute(ROUTE_INSERT_NEW, (shard, player_id, home, storage, 1, self.writer))
            if cursor.rowcount == 1:
                return "inserted"
            await cursor.execute(ROUTE_LOCK_ROW, (shard, player_id))
            row = await cursor.fetchone()
            if row is None:
                raise RuntimeError("player_route: row vanished between ON DUPLICATE KEY and the locking read")
            existing, existing_storage, _, rev, *_ = row
            if existing == home:
                return "already_same"
            if existing is not None:
                raise ZoneConflict(existing)
            outcome = "filled_home" if existing_storage is None else "filled_home_placement_kept"
            if existing_storage is None:
                await cursor.execute(ROUTE_FILL_HOME_PLACEMENT, (home, storage, self.writer, shard, player_id, rev))
            else:  # the stored placement points at where the data really is: keep it
                logger.error("placement already present in player_route, kept: player=%d storage=%d",
                             player_id, storage)
                await cursor.execute(ROUTE_FILL_HOME, (home, self.writer, shard, player_id, rev))
            if cursor.rowcount != 1:
                raise RuntimeError("player_route: rev CAS lost under a row lock")
            return outcome

        return await self._tx(self.shards.player(player_id), work)

    async def _route_rows(self, player_ids: list[int]) -> list[tuple[int, int | None, int | None]]:
        """(player_id, raw home zone, storage_id) of every existing route row. Any chunk failure fails the batch."""
        found = []

        async def read(pool, ids) -> None:
            for chunk in _chunks(sorted((pid % ROUTE_SHARDS, pid) for pid in ids), ROUTE_BATCH_LIMIT):
                sql = (f"SELECT route_shard, player_id, {ROUTE_COLUMNS} FROM player_route WHERE (route_shard, player_id) "
                       f"IN ({','.join(['(%s, %s)'] * len(chunk))}) ORDER BY route_shard, player_id")
                _, rows = await self._one(pool, sql, [value for key in chunk for value in key])
                for shard, pid, home, storage, *_ in rows:
                    if shard != pid % ROUTE_SHARDS:
                        raise RuntimeError(f"player_route: stored route_shard mismatch for player {pid}")
                    found.append((pid, home, storage))

        await asyncio.gather(*(read(pool, ids) for pool, ids in self.shards.by_player({pid for pid in player_ids if pid})))
        return found

    async def routes(self, player_ids: list[int]) -> dict[int, int]:
        """player_id -> raw home zone; ids without a mapped home are absent."""
        return {pid: home for pid, home, _ in await self._route_rows(player_ids) if home is not None}

    async def merged_zones(self) -> dict[int, int]:
        _, rows = await self._one(self.shards.pools[0], "SELECT src_zone, dst_zone, run_id, merged_at_ms "
                                  "FROM zone_merged_into ORDER BY src_zone")
        return {src: dst for src, dst, *_ in rows}

    async def route_detail(self, player_id: int) -> tuple[int, int] | None:
        """读取原始 (home_zone, storage_id)，不做合服折叠；缺失任一字段返回 None。"""
        shard = player_id % ROUTE_SHARDS
        _, rows = await self._one(self.shards.player(player_id), ROUTE_READ_ROW, (shard, player_id))
        if not rows:
            return None
        home, storage = rows[0][0], rows[0][1]
        if home is None or storage is None:
            return None
        return int(home), int(storage)

    async def count_zone_roles(self, zones: list[int]) -> int:
        if not zones:
            return 0
        rows = await self._all_shards(f"SELECT COUNT(*) FROM player_route WHERE home_zone IN ({_marks(len(zones))})", zones)
        return sum(int(count) for count, in rows)

    async def verify_admission(self, identity) -> bool:
        """强读校验该实例入场登记是否为当前未关闭最高世代且原件一致。"""
        owned = await self._read_owner(identity.player_id)
        if owned is None or not owned.account or owned.owner_revision != identity.owner_revision:
            return False
        _, rows = await self._one(
            self.shards.player(identity.player_id),
            "SELECT highest_generation, closed_through, identity_proto "
            "FROM account_role_admission WHERE player_id=%s AND scene_instance_id=%s",
            (identity.player_id, identity.scene_instance_id),
        )
        if not rows:
            return False
        highest, closed, raw_identity = rows[0]
        if int(identity.generation) != int(highest) or int(identity.generation) <= int(closed):
            return False
        stored = type(identity).FromString(bytes(raw_identity))
        return stored == identity

    async def read_store_row(self, player_id: int, kind: int) -> tuple[bool, bytes]:
        """读取玩家落盘表 player_store 的指定 kind payload，用于收件箱账本与物品封禁查询。"""
        found, _released, payload = await self.read_store_row_with_release(player_id, kind)
        return found, payload

    async def read_store_row_with_release(self, player_id: int, kind: int) -> tuple[bool, bool, bytes]:
        """读取玩家写权行释放状态及指定 kind payload。"""
        route = await self.route_detail(player_id)
        if route is None:
            return False, False, b""
        pool = self.storage_pools.get(route[1])
        if pool is None:
            raise RuntimeError(f"storage pool unavailable: {route[1]}")
        _, owner_rows = await self._one(
            pool, "SELECT released FROM player_store WHERE player_id=%s AND kind=0", (player_id,),
        )
        if not owner_rows:
            return False, False, b""
        released = bool(owner_rows[0][0])
        _, rows = await self._one(
            pool, "SELECT payload FROM player_store WHERE player_id=%s AND kind=%s", (player_id, kind),
        )
        if not rows or rows[0][0] is None:
            return True, released, b""
        return True, released, bytes(rows[0][0])

    async def read_chat_profile(self, player_id: int) -> dict[str, int]:
        """强读聊天要的存档资料：等级、聊天气泡、分享卡底纹，键名就是 GetPlayerChannelIdentityResponse 的字段名。

        读不到、等级行解不开、没有存档行都抛错：聊天拿等级判世界频道门槛，不能用 0 级顶替。
        资料行建角时就写了，所以只有资料行 = 新角色还没存过盘，等级是 0。
        """
        route = await self.route_detail(player_id)
        if route is None:
            raise Missing(f"player {player_id} has no route")
        pool = self.storage_pools.get(route[1])
        if pool is None:
            raise RuntimeError(f"storage pool unavailable: {route[1]}")
        _, rows = await self._one(
            pool, "SELECT kind,payload FROM player_store WHERE player_id=%s AND kind IN (%s,%s)",
            (player_id, PLAYER_STORE_KIND_CHARACTER, PLAYER_STORE_KIND_PROFILE),
        )
        if not rows:
            raise Missing(f"player {player_id} has no player_store rows")
        payloads = {int(kind): bytes(payload) for kind, payload in rows}
        character = self.database_type.FromString(payloads.get(PLAYER_STORE_KIND_CHARACTER, b""))
        bubble_skin_id, share_card_skin_id = extract_chat_showcase_skins(
            self.database_type, payloads.get(PLAYER_STORE_KIND_PROFILE, b""))
        return {
            "player_level": int(character.level_component.level),
            "chat_bubble_skin_id": bubble_skin_id,
            "share_card_skin_id": share_card_skin_id,
        }

    async def _saved_levels(self, player_ids: list[int]) -> dict[int, int]:
        """已落盘的角色等级；还没存过盘的新角色是 0。读不到的玩家不在结果里：没读到不能当成 0 级。"""
        by_storage: dict[int, list[int]] = {}
        for pid, _, storage in await self._route_rows(player_ids):
            if storage is not None:
                by_storage.setdefault(storage, []).append(pid)

        async def read(storage: int, players: list[int]) -> dict[int, int]:
            try:
                _, rows = await self._one(
                    self.storage_pools[storage], "SELECT player_id,payload FROM player_store WHERE kind=%s "
                    f"AND player_id IN ({_marks(len(players))})",
                    [PLAYER_STORE_KIND_CHARACTER, *players],
                )
            except Exception as error:
                logger.error("[player-display] storage %d is unavailable; %d players skipped: %r",
                             storage, len(players), error)
                return {}
            levels = dict.fromkeys(players, 0)
            for pid, payload in rows:
                try:
                    levels[pid] = int(self.database_type.FromString(bytes(payload)).level_component.level)
                except DecodeError as error:
                    logger.error("[player-display] corrupt player_store row skipped: player_id=%d kind=%d: %s",
                                 pid, PLAYER_STORE_KIND_CHARACTER, error)
                    del levels[pid]
            return levels

        found: dict[int, int] = {}
        for levels in await asyncio.gather(*(read(*item) for item in by_storage.items())):
            found |= levels
        return found

    async def player_displays(self, player_ids: list[int]) -> dict[int, dict]:
        """批量查询角色展示资料：名字、职业、性别、外观来自账号目录，等级来自存档库。

        结果里没有的 id：角色不存在，或者他的存档库这一次读不到。拿等级判门槛的调用方要按「没读到」处理，不能当成 0 级。
        """
        if not player_ids:
            return {}
        rows = await self._rows_of_players(
            f"SELECT player_id, {OWNERSHIP_COLUMNS} FROM account_role WHERE player_id IN ({{ids}})", player_ids)
        roles = {}
        for row in rows:
            owned = self._decode(*row, self.role_type)
            if owned.account:
                roles[int(row[0])] = self.role_type.FromString(owned.role)
        levels = await self._saved_levels(list(roles))
        return {
            pid: {
                "name": role.name,
                "level": levels[pid],
                "class_id": int(role.class_id),
                "gender": int(role.gender),
                "appearance_id": role.appearance_id,
            }
            for pid, role in roles.items() if pid in levels
        }

    async def upsert_channel_identity(self, account: str, channel: str, open_id: str) -> None:
        """登记第三方登录渠道标识与 open_id。每次第三方登录都来，没变化时只有一次无锁读。

        要写时先锁账号行：注销收尾在同一把锁里把账号行和这一行一起删，之后才到的登录回 Missing，
        不会把已注销的人的 open_id 又写回来。
        """
        if not valid_account(account) or not channel or len(channel) > 32 or len(open_id) > 191:
            raise Invalid("channel identity")
        shard = self.shards.account(account)
        _, rows = await self._one(shard, "SELECT channel,open_id FROM account_channel_identity WHERE account=%s", (account,))
        if rows and (str(rows[0][0]), str(rows[0][1])) == (channel, open_id):
            return

        async def work(cursor):
            await self._lock_directory(cursor, account, False)
            await cursor.execute(
                "INSERT INTO account_channel_identity(account,channel,open_id,updated_ms) "
                f"VALUES (%s,%s,%s,{DB_NOW_MS}) ON DUPLICATE KEY UPDATE "
                "channel=VALUES(channel),open_id=VALUES(open_id),updated_ms=VALUES(updated_ms)",
                (account, channel, open_id),
            )

        await self._tx(shard, work)

    async def account_channel_identity(self, account: str) -> dict:
        """按账号读渠道身份与建号时间。口令登录的账号没有渠道身份，两个字段是空串，不报错。"""
        if not valid_account(account):
            raise Invalid("account")
        shard = self.shards.account(account)
        _, rows = await self._one(shard, "SELECT created_ms FROM account_directory WHERE account=%s", (account,))
        _, identities = await self._one(shard, "SELECT channel,open_id FROM account_channel_identity WHERE account=%s",
                                        (account,))
        channel, open_id = identities[0] if identities else ("", "")
        return {"account": account, "channel": channel, "open_id": open_id,
                "account_created_ms": rows[0][0] if rows else 0}

    async def player_channel_identity(self, player_id: int, with_profile: bool) -> dict | None:
        """按玩家读渠道身份；``with_profile`` 再从存档库读聊天要的资料（等级、气泡、底纹）。

        存档资料读不到时结果里没有那三个键，别的照给：等级留空，世界频道才分得清「没读到」和「等级不足」
        (C++ 仓 docs/design/rename-and-content-safety.md §7.6)。
        """
        owned = await self._read_owner(player_id)
        if owned is None or not owned.account:
            return None
        info = await self.account_channel_identity(owned.account)
        if with_profile:
            try:
                async with asyncio.timeout(CHAT_PROFILE_READ_TIMEOUT_SEC):
                    info |= await self.read_chat_profile(player_id)
            except Exception as error:
                logger.error("[chat-profile] level of player %d cannot be read now; answered without it: %r",
                             player_id, error)
        return info

    # -- real name -----------------------------------------------------------------------------------
    async def set_real_name(self, account: str, pi: str) -> str:
        """只写一次实名 pi；已有不同 pi 时不改并返回库里现存值，账号不存在抛 Missing。"""
        if not valid_account(account) or not valid_pi(pi):
            raise Invalid("real_name")

        async def work(cursor):
            await cursor.execute(
                "UPDATE account_directory SET real_name_pi=%s WHERE account=%s AND real_name_pi=''",
                (pi, account),
            )
            await cursor.execute("SELECT real_name_pi FROM account_directory WHERE account=%s", (account,))
            row = await cursor.fetchone()
            if row is None:
                raise Missing(account)
            return bytes(row[0] or b"").decode("utf-8")

        return await self._tx(self.shards.account(account), work)

    async def reset_real_name(self, account: str) -> bool:
        """客服重置实名：清空账号行上的 real_name_pi，返回重置前是否存在实名。"""
        if not valid_account(account):
            raise Invalid("account")

        async def work(cursor):
            await cursor.execute(
                "SELECT real_name_pi FROM account_directory WHERE account=%s FOR UPDATE", (account,),
            )
            row = await cursor.fetchone()
            if row is None:
                raise Missing(account)
            had = len(bytes(row[0] or b"")) > 0
            if had:
                await cursor.execute("UPDATE account_directory SET real_name_pi='' WHERE account=%s", (account,))
            return had

        return await self._tx(self.shards.account(account), work)

    async def get_real_name_of_player(self, player_id: int) -> tuple[bool, str]:
        """按玩家查所属账号的实名 pi；角色不存在/已删或账号不存在返回 (False, '')。"""
        if not player_id:
            raise Invalid("player_id")
        owned = await self._read_owner(player_id)
        if owned is None or not owned.account:
            return False, ""
        _, rows = await self._one(self.shards.account(owned.account),
                                  "SELECT real_name_pi FROM account_directory WHERE account=%s", (owned.account,))
        if not rows:
            return False, ""
        return True, bytes(rows[0][0] or b"").decode("utf-8")

    async def sync_account_stage1_tradable(self, player_id: int, desired_char_total: int) -> tuple[bool, int, int]:
        """在账号分片单片事务内幂等确认单角色阶段一可交易材料份数并累加到账号终身 60 份硬上限（删角不重置）。"""
        if not player_id or desired_char_total > STAGE1_TRADABLE_MATERIAL_LIFETIME_LIMIT:
            raise Invalid("stage1_tradable")
        owned = await self._read_owner(player_id)
        if owned is None or not owned.account:
            return False, 0, 0
        account_bytes = owned.account.encode("utf-8")

        async def work(cursor):
            await cursor.execute(
                "SELECT stage1_tradable_material_used FROM account_directory WHERE account=%s FOR UPDATE",
                (account_bytes,),
            )
            row = await cursor.fetchone()
            if row is None:
                raise Missing(owned.account)
            used = min(int(row[0] or 0), STAGE1_TRADABLE_MATERIAL_LIFETIME_LIMIT)
            await cursor.execute(
                f"SELECT confirmed_units FROM {ACCOUNT_ROLE_TRADABLE_QUOTA_TABLE} "
                "WHERE account=%s AND player_id=%s FOR UPDATE",
                (account_bytes, player_id),
            )
            qrow = await cursor.fetchone()
            prev_confirmed = int(qrow[0] or 0) if qrow is not None else 0
            confirmed_char = prev_confirmed
            account_used = used
            if desired_char_total > prev_confirmed and used < STAGE1_TRADABLE_MATERIAL_LIFETIME_LIMIT:
                want = desired_char_total - prev_confirmed
                remaining = STAGE1_TRADABLE_MATERIAL_LIFETIME_LIMIT - used
                grant = min(want, remaining)
                if grant > 0:
                    confirmed_char = prev_confirmed + grant
                    account_used = used + grant
                    await cursor.execute(
                        f"INSERT INTO {ACCOUNT_ROLE_TRADABLE_QUOTA_TABLE}"
                        f"(account,player_id,confirmed_units,updated_ms) VALUES (%s,%s,%s,{DB_NOW_MS}) "
                        "ON DUPLICATE KEY UPDATE confirmed_units=VALUES(confirmed_units),updated_ms=VALUES(updated_ms)",
                        (account_bytes, player_id, confirmed_char),
                    )
                    await cursor.execute(
                        "UPDATE account_directory SET stage1_tradable_material_used=%s WHERE account=%s",
                        (account_used, account_bytes),
                    )
            return True, confirmed_char, account_used

        try:
            return await self._tx(self.shards.account(owned.account), work)
        except Missing:
            return False, 0, 0

    # -- repair roles --------------------------------------------------------------------------------
    def _merge_role(self, old_raw: bytes, patch):
        merged = self.role_type.FromString(old_raw)
        if patch.class_id:
            if merged.class_id and merged.class_id != patch.class_id:
                raise Conflict("class_id mismatch")
            merged.class_id = patch.class_id
        if patch.gender:
            if merged.gender and merged.gender != patch.gender:
                raise Conflict("gender mismatch")
            merged.gender = patch.gender
        if patch.appearance_id:
            if merged.appearance_id and merged.appearance_id != patch.appearance_id:
                raise Conflict("appearance_id mismatch")
            merged.appearance_id = patch.appearance_id
        if patch.name:
            if merged.name and merged.name != patch.name:
                raise Conflict("name mismatch")
            merged.name = patch.name
        return merged

    async def repair_role(self, account: str, role, expected_owner_revision: int) -> list[bytes]:
        """仅补齐缺失的身份字段，不改变归属或 owner_revision。"""
        if (not valid_account(account) or not role.player_id or role.ByteSize() > MAX_ROLE_BYTES
                or not expected_owner_revision):
            raise Invalid("repair")

        async def work(cursor):
            await cursor.execute(LOCK_OWNERSHIP, (role.player_id,))
            row = await cursor.fetchone()
            if row is None:
                raise Missing(role.player_id)
            owned = self._decode(role.player_id, *row, self.role_type)
            if (owned.account != account or owned.owner_revision != expected_owner_revision
                    or owned.trade_listing_id != 0 or owned.prepare_token != 0):
                raise Conflict("ownership changed or frozen")
            merged = self._merge_role(owned.role, role)
            raw = merged.SerializeToString()
            if raw != owned.role:
                await cursor.execute(
                    f"UPDATE account_role SET role_proto=UNHEX(%s),updated_ms={DB_NOW_MS} "
                    "WHERE player_id=%s AND account=%s AND owner_revision=%s",
                    (raw.hex(), role.player_id, account, expected_owner_revision),
                )

        await self._tx(self.shards.player(role.player_id), work)
        return await self._role_list(account)

    # -- account deletion (0 -> 1 -> 2 -> deleted + receipt) -----------------------------------------
    async def request_deletion(self, account: str, source: int, cooling_off_ms: int) -> dict:
        """申请账号注销：全部角色都没有在途业务才 0 -> 1；已是 1/2 幂等原样回；没问全回 RETRY。"""
        if (not valid_account(account) or source not in (DELETION_SOURCE_USER, DELETION_SOURCE_ADMIN)
                or not 0 <= cooling_off_ms <= MAX_DELETION_COOLING_OFF_MS):
            raise Invalid("request_deletion")
        shard = self.shards.account(account)
        detail, refs = await self._tx(shard, lambda cursor: self._read_account_detail_in(cursor, account))
        if detail is None:
            return {"outcome": DELETION_OUTCOME_NOT_FOUND, "lifecycle": None, "blockers": []}
        if detail["deletion_state"] != DELETION_NONE:
            return {
                "outcome": DELETION_OUTCOME_OK,
                "lifecycle": {
                    "deletion_state": detail["deletion_state"],
                    "deletion_execute_after_ms": detail["deletion_execute_after_ms"],
                },
                "blockers": [],
            }
        roles = [self.role_type.FromString(raw).player_id for raw in await self._roles_of_refs(account, refs)]
        reasons = (await asyncio.gather(*(self._role_blockers(pid) for pid in roles))
                   if self.fences is not None else [None])
        if None in reasons:  # 少问一方就可能漏掉挂起，不能当没有
            return {"outcome": DELETION_OUTCOME_RETRY, "lifecycle": None, "blockers": []}
        # 帮主由删角收尾自动让位或解散：本人申请照拦，让他自己决定交给谁；客服代办没有玩家可以去处理，不拦。
        blockers = [(pid, reason) for pid, found in zip(roles, reasons) for reason in found
                    if source != DELETION_SOURCE_ADMIN or reason != "guild_leader"]
        if blockers:
            return {"outcome": DELETION_OUTCOME_BLOCKED, "lifecycle": {"deletion_state": 0, "deletion_execute_after_ms": 0},
                    "blockers": blockers}

        async def work(cursor):
            state = await self._lock_directory(cursor, account, False)
            if state == DELETION_NONE:
                await cursor.execute(
                    f"UPDATE account_directory SET deletion_state=%s,deletion_requested_ms={DB_NOW_MS},"
                    f"deletion_execute_after_ms={DB_NOW_MS}+%s,deletion_lease_until_ms=0,deletion_source=%s "
                    "WHERE account=%s",
                    (DELETION_PENDING, cooling_off_ms, source, account),
                )
            await cursor.execute(
                "SELECT deletion_state,deletion_execute_after_ms FROM account_directory WHERE account=%s",
                (account,),
            )
            st, exec_after = await cursor.fetchone()
            return {"deletion_state": int(st), "deletion_execute_after_ms": int(exec_after)}

        try:
            lifecycle = await self._tx(shard, work)
        except Missing:
            return {"outcome": DELETION_OUTCOME_NOT_FOUND, "lifecycle": None, "blockers": []}
        return {"outcome": DELETION_OUTCOME_OK, "lifecycle": lifecycle, "blockers": []}

    async def cancel_deletion(self, account: str) -> dict:
        """撤销注销：1 -> 0，0 原样回，2 回 TOO_LATE。"""
        if not valid_account(account):
            raise Invalid("account")

        async def work(cursor):
            state = await self._lock_directory(cursor, account, False)
            outcome = DELETION_OUTCOME_OK
            if state == DELETION_PENDING:
                await cursor.execute(
                    "UPDATE account_directory SET deletion_state=0,deletion_requested_ms=0,"
                    "deletion_execute_after_ms=0,deletion_lease_until_ms=0,deletion_source=0 WHERE account=%s",
                    (account,),
                )
            elif state == DELETION_DELETING:
                outcome = DELETION_OUTCOME_TOO_LATE
            await cursor.execute(
                "SELECT deletion_state,deletion_execute_after_ms FROM account_directory WHERE account=%s",
                (account,),
            )
            st, exec_after = await cursor.fetchone()
            return {
                "outcome": outcome,
                "lifecycle": {"deletion_state": int(st), "deletion_execute_after_ms": int(exec_after)},
                "blockers": [],
            }

        try:
            return await self._tx(self.shards.account(account), work)
        except Missing:
            return {"outcome": DELETION_OUTCOME_NOT_FOUND, "lifecycle": None, "blockers": []}

    async def claim_deletions(self, limit: int) -> list[str]:
        """认领冷静期满的 1 与租约过期的 2，条件置为 2 并写租约（不可撤销）。"""
        if not 1 <= limit <= MAX_DELETION_CLAIM:
            raise Invalid("limit")
        due_rows = await self._sweep_shards(
            f"SELECT account FROM account_directory WHERE deletion_state IN (1,2) "
            f"AND deletion_execute_after_ms<={DB_NOW_MS} AND deletion_lease_until_ms<={DB_NOW_MS} "
            "ORDER BY deletion_execute_after_ms LIMIT %s", (), limit)
        claimed: list[str] = []
        for (account_b,) in due_rows:
            acct = bytes(account_b).decode("utf-8")

            async def claim_one(cursor, target=acct):
                await cursor.execute(
                    f"UPDATE account_directory SET deletion_state=%s,deletion_lease_until_ms={DB_NOW_MS}+%s "
                    f"WHERE account=%s AND deletion_state IN (1,2) "
                    f"AND deletion_execute_after_ms<={DB_NOW_MS} AND deletion_lease_until_ms<={DB_NOW_MS}",
                    (DELETION_DELETING, DELETION_LEASE_MS, target),
                )
                return cursor.rowcount == 1

            if await self._tx(self.shards.account(acct), claim_one):
                claimed.append(acct)
        return claimed

    async def finish_deletion(self, account: str) -> tuple[bool, int]:
        """收尾账号注销：角色都删了、每名角色的数据也都清完，才写回执并删账号行。返回 (完成没有, 还剩几名角色)。"""
        if not valid_account(account):
            raise Invalid("account")
        shard = self.shards.account(account)
        detail, refs = await self._tx(shard, lambda cursor: self._read_account_detail_in(cursor, account))
        if detail is None:
            return True, 0
        if detail["deletion_state"] != DELETION_DELETING:
            raise Conflict("account is not in deleting state")
        await self._reap_refs(refs)  # 证明不了陈旧的留着：可能是买进来还没提交的角色，等它有了结局再收尾
        _, refs = await self._read_account(account)
        if refs:
            return False, len(refs)
        # 数据还没清完的删角在各玩家片上。要等索引都没了再数：删角先写待办、后删索引，反过来数会漏掉刚开始的那一笔；
        # 账号已经在注销，不会再有新的角色进来。
        removing = await self._all_shards("SELECT player_id FROM account_role_removal WHERE account=%s", (account,))
        if removing:
            return False, len(removing)

        digest = hashlib.sha256(account.encode("utf-8")).digest()

        async def work(cursor):
            try:
                state = await self._lock_directory(cursor, account, False)
            except Missing:
                return True, 0
            if state != DELETION_DELETING:
                raise Conflict("account is not in deleting state")
            await cursor.execute("SELECT player_id FROM account_role_ref WHERE account=%s", (account,))
            left = await cursor.fetchall()
            if left:
                return False, len(left)
            await cursor.execute(
                "SELECT deletion_requested_ms,deletion_source FROM account_directory WHERE account=%s", (account,),
            )
            requested_ms, source = await cursor.fetchone()
            await cursor.execute(
                f"INSERT INTO account_deletion_receipt(account_digest,requested_ms,deleted_ms,source) "
                f"VALUES (UNHEX(%s),%s,{DB_NOW_MS},%s) ON DUPLICATE KEY UPDATE "
                f"requested_ms=%s,deleted_ms={DB_NOW_MS},source=%s",
                (digest.hex(), int(requested_ms), int(source), int(requested_ms), int(source)),
            )
            for table in ACCOUNT_KEYED_TABLES:
                await cursor.execute(f"DELETE FROM {table} WHERE account=%s", (account,))
            return True, 0

        return await self._tx(shard, work)

    async def maintain(self) -> None:
        """目录的后台收尾一轮（对齐 Go ``StartRoleRemovalResumer``）。各段互不影响，多副本可以同时跑。"""
        for step, *args in (
            (self.resume_removals, REMOVAL_RESUME_AFTER_MS, MAINTAIN_BATCH),
            (self.resume_renames, RENAME_RESUME_AFTER_MS, RENAME_STALE_AFTER_MS, MAINTAIN_BATCH),
            (self.abort_stale_preparing, MAINTAIN_BATCH),
            (self.sweep_stale_refs, PENDING_GRACE_MS, MAINTAIN_BATCH),
            (self._report_held_refs,),
            (self._report_overdue_deletions,),
        ):
            try:
                await step(*args)
            except Exception:
                logger.exception("[account-directory] %s failed, the next round retries", step.__name__)

    async def _report_overdue_deletions(self) -> None:
        """到执行时刻一天还没删完的注销要人看：对玩家的承诺是冷静期满就删。"""
        rows = await self._all_shards(
            "SELECT COUNT(*) FROM account_directory WHERE deletion_state IN (1,2) "
            f"AND deletion_execute_after_ms+%s<{DB_NOW_MS}", (DELETION_OVERDUE_MS,))
        overdue = sum(count for count, in rows)
        metrics.DELETION_OVERDUE.set(overdue)
        metrics.BACKLOG_COUNTED_AT.mark(count="deletion_overdue")
        if overdue:
            logger.error("[account-deletion] %d account deletions are overdue by more than a day", overdue)

    # -- role appearance & rename --------------------------------------------------------------------
    async def update_role_appearance(self, player_id: int, appearance_id: str) -> bool:
        """把角色已提交的永久外观投影到 account_role.role_proto，返回写没写；不动 owner_revision 与 fence_version。

        写进目录的值只取自存档的资料行，``appearance_id`` 只是「可能变了，请对一下」的触发：迟到、重发、乱序的请求
        都只会把目录刷成这一刻的已提交值。规格见 C++ 仓 docs/design/role-appearance-directory-projection.md。
        """
        if not player_id or not appearance_id or len(appearance_id.encode("utf-8")) > MAX_APPEARANCE_ID_BYTES:
            raise Invalid("appearance")
        committed, written, attempted = await self._committed_appearance(player_id), "", False
        try:
            for _ in range(APPEARANCE_PROJECT_ROUNDS):
                # 先不加锁地比：载入对账几乎总是到此为止。存档里没有外观、目录已是这个值、角色已删除都不写。
                if not committed or not await self._appearance_differs(player_id, committed):
                    return bool(written)
                attempted = True
                if not await self._write_appearance(player_id, committed):
                    return bool(written)
                # 读存档和写目录不在同一个事务里，中间可能插进一次新的提交：写完复核，变了就按新值再写一轮。
                written, committed = committed, await self._committed_appearance(player_id)
                if committed == written:
                    if written != appearance_id:
                        logger.info("[role-appearance] wrote the committed appearance, not the trigger: player=%d",
                                    player_id)
                    return True
        except Exception as error:
            if not attempted:
                raise
            raise RetryLater("the directory may hold an unconfirmed appearance") from error  # 要调用方重放
        raise RetryLater("role appearance kept changing while it was projected")

    async def _committed_appearance(self, player_id: int) -> str:
        """强读存档里已提交的永久外观；没有存档或没有外观回空串，读不到要报错。"""
        _, payload = await self.read_store_row(player_id, PLAYER_STORE_KIND_PROFILE)
        return self.database_type.FromString(payload).profile_component.appearance_id

    async def _appearance_differs(self, player_id: int, appearance_id: str) -> bool:
        owned = await self._read_owner(player_id)
        return (owned is not None and bool(owned.account)
                and self.role_type.FromString(owned.role).appearance_id != appearance_id)

    async def _write_appearance(self, player_id: int, appearance_id: str) -> bool:
        async def work(cursor):
            await cursor.execute(LOCK_OWNERSHIP, (player_id,))
            row = await cursor.fetchone()
            if row is None:
                return False
            owned = self._decode(player_id, *row, self.role_type)
            role = self.role_type.FromString(owned.role)
            if not owned.account or role.appearance_id == appearance_id:
                return False
            role.appearance_id = appearance_id
            await cursor.execute(
                f"UPDATE account_role SET role_proto=UNHEX(%s),updated_ms={DB_NOW_MS} WHERE player_id=%s",
                (role.SerializeToString().hex(), player_id),
            )
            return True

        return await self._tx(self.shards.player(player_id), work)

    @staticmethod
    async def _rename_open_tx(cursor, player_id: int) -> bool:
        await cursor.execute("SELECT state FROM account_role_rename WHERE player_id=%s", (player_id,))
        row = await cursor.fetchone()
        return row is not None and int(row[0]) in RENAME_OPEN_STATES

    async def rename_role(
        self, player_id: int, seq: int, display: str, norm: str, *,
        invalid: bool, cooldown_ms: int, hold_ms: int, now_ms: int,
    ) -> dict:
        """角色改名（按 seq 幂等与防倒流）：登记进行中 → 预留新名 → 提交 account_role → 绑定新名并保护旧名。

        中途断掉的由 ``resume_renames`` 接着做：没收完的改名挡着删角与寄售，不能一直停着。
        """
        if not player_id or not seq or cooldown_ms < 0 or hold_ms < 0:
            raise Invalid("rename")

        def answer(result, current_seq=seq, name="", renamed_ms=0, next_allowed_ms=0) -> dict:
            return {"result": result, "current_seq": current_seq, "name": name, "renamed_ms": renamed_ms,
                    "next_allowed_ms": next_allowed_ms}

        async def lock_record(cursor):
            await cursor.execute("SELECT seq,state,result,new_name,new_norm,renamed_ms FROM account_role_rename "
                                 "WHERE player_id=%s FOR UPDATE", (player_id,))
            return await cursor.fetchone()

        def replay(record) -> dict | None:
            """记录已经不是本次的「进行中」时的答案；还是进行中返回 None。"""
            if record is None or record[0] != seq or record[4] != norm:
                return answer(RENAME_STALE_SEQ, record[0] if record else seq)
            _, state, result, new_name, _, renamed_ms = record
            if state == RENAME_STATE_PENDING:
                return None
            if state in (RENAME_STATE_COMMITTED, RENAME_STATE_SETTLED):
                return answer(RENAME_OK, name=new_name, renamed_ms=renamed_ms)
            return answer(result, next_allowed_ms=renamed_ms + cooldown_ms if result == RENAME_COOLDOWN else 0)

        async def begin(cursor) -> tuple[str, dict | None]:
            """返回 (下一步, 答案)：done 有答案了，proceed 接着做，finish 先把本次收完，resolve 先把上一次做完。"""
            await cursor.execute(LOCK_OWNERSHIP, (player_id,))
            row = await cursor.fetchone()
            owned = self._decode(player_id, *row, self.role_type) if row is not None else None
            if owned is None or not owned.account:
                return "done", answer(RENAME_NOT_FOUND, 0)
            record = await lock_record(cursor)
            prev_renamed_ms = record[5] if record is not None else 0
            if record is not None and record[0] >= seq:
                out = replay(record)
                return ("proceed" if out is None else
                        "finish" if record[0] == seq and record[1] in RENAME_OPEN_STATES else "done"), out
            if record is not None and record[1] in RENAME_OPEN_STATES:
                return "resolve", answer(RENAME_BUSY, record[0])
            _, current_norm, _ = names.normalize(self.role_type.FromString(owned.role).name)
            verdict, next_allowed = 0, 0
            if invalid:
                verdict = RENAME_INVALID
            elif owned.trade_listing_id or owned.prepare_token:
                verdict = RENAME_FROZEN
            elif current_norm == norm:
                verdict = RENAME_SAME_NAME
            elif prev_renamed_ms and now_ms < prev_renamed_ms + cooldown_ms:
                verdict, next_allowed = RENAME_COOLDOWN, prev_renamed_ms + cooldown_ms
            await cursor.execute(
                "INSERT INTO account_role_rename(player_id,seq,state,result,new_name,new_norm,old_norm,"
                "renamed_ms,held_until_ms,updated_ms) VALUES (%s,%s,%s,%s,%s,%s,'',0,0,%s) "
                "ON DUPLICATE KEY UPDATE seq=VALUES(seq),state=VALUES(state),result=VALUES(result),"
                "new_name=VALUES(new_name),new_norm=VALUES(new_norm),old_norm='',held_until_ms=0,updated_ms=VALUES(updated_ms)",
                (player_id, seq, RENAME_STATE_REJECTED if verdict else RENAME_STATE_PENDING, verdict, display, norm,
                 now_ms),
            )
            return ("done", answer(verdict, next_allowed_ms=next_allowed)) if verdict else ("proceed", None)

        shard = self.shards.player(player_id)
        step, out = await self._tx(shard, begin)
        if step == "resolve":  # scene 的存档回过档，或者上一次的收尾卡住了：接着做一遍再重来
            try:
                await self._finish_rename(player_id, expire=True)
            except Exception:
                logger.exception("[role-rename] previous rename is not resolved yet, the caller retries: player=%d",
                                 player_id)
                return out
            step, out = await self._tx(shard, begin)
        if step == "finish":
            await self._finish_rename_later(player_id)
        if step != "proceed":
            return out

        outcome, _owner = await self._reserve_row(player_id, display, norm, now_ms)

        async def commit(cursor) -> dict:
            await cursor.execute(LOCK_OWNERSHIP, (player_id,))
            row = await cursor.fetchone()
            if row is None:
                raise Missing(player_id)
            owned = self._decode(player_id, *row, self.role_type)
            replayed = replay(await lock_record(cursor))
            if replayed is not None:  # 预留期间被后台作废，或者更大的 seq 先到了：不提交
                return replayed
            if outcome == names.RESERVE_TAKEN:
                await cursor.execute(
                    "UPDATE account_role_rename SET state=%s,result=%s,updated_ms=%s WHERE player_id=%s",
                    (RENAME_STATE_REJECTED, RENAME_TAKEN, now_ms, player_id))
                return answer(RENAME_TAKEN)
            if not owned.account or owned.trade_listing_id or owned.prepare_token:
                raise Conflict("role removed or frozen during rename")
            role = self.role_type.FromString(owned.role)
            _, old_norm, _ = names.normalize(role.name)
            role.name = display
            await cursor.execute("UPDATE account_role SET role_proto=UNHEX(%s),updated_ms=%s WHERE player_id=%s",
                                 (role.SerializeToString().hex(), now_ms, player_id))
            await cursor.execute(
                "INSERT INTO player_name_owner(player_id,name_norm,name) VALUES (%s,%s,%s) "
                "ON DUPLICATE KEY UPDATE name_norm=VALUES(name_norm),name=VALUES(name)",
                (player_id, norm, display),
            )
            await cursor.execute(
                "UPDATE account_role_rename SET state=%s,old_norm=%s,renamed_ms=%s,held_until_ms=%s,updated_ms=%s "
                "WHERE player_id=%s",
                (RENAME_STATE_COMMITTED, old_norm, now_ms, max(1, now_ms + hold_ms), now_ms, player_id),
            )
            return answer(RENAME_OK, name=display, renamed_ms=now_ms)

        out = await self._tx(shard, commit)
        if out["result"] == RENAME_OK:
            await self._finish_rename_later(player_id)
        elif outcome != names.RESERVE_TAKEN and out["result"] != RENAME_STALE_SEQ:
            # 后台清理可能跑在本次预留之前：刚预留的新名自己放掉。更大的 seq 来了就不能删，那可能是它的预留。
            await self._locked(self.shards.name(norm), NAME_RELEASE, (player_id, norm, 0))
        return out

    async def _finish_rename_later(self, player_id: int) -> None:
        """结局已经定了，收尾失败不影响答案，后台接着做。"""
        try:
            async with asyncio.timeout(RENAME_FINISH_TIMEOUT_SEC):
                await self._finish_rename(player_id)
        except Exception:
            logger.exception("[role-rename] rename is not finished yet, the resume loop retries: player=%d", player_id)

    async def _finish_rename(self, player_id: int, *, expire: bool = False) -> None:
        """把没收完的改名做完，可重复：已提交的绑定新名、旧名进保护期；已拒绝的放掉预留；``expire`` 时进行中的先作废。"""
        shard = self.shards.player(player_id)
        _, rows = await self._one(shard, "SELECT seq,state,new_name,new_norm,old_norm,held_until_ms "
                                  "FROM account_role_rename WHERE player_id=%s", (player_id,))
        if not rows:
            return
        seq, state, new_name, new_norm, old_norm, held_until = rows[0]
        advance = (f"UPDATE account_role_rename SET state=%s,result=%s,updated_ms={DB_NOW_MS} "
                   "WHERE player_id=%s AND seq=%s AND state=%s")
        if state == RENAME_STATE_PENDING and expire:
            count, _ = await self._one(shard, advance, (RENAME_STATE_REJECTED_DIRTY, RENAME_EXPIRED, player_id, seq, state))
            if count != 1:
                return  # 别的路径刚把它推走了
            state = RENAME_STATE_REJECTED_DIRTY
        if state == RENAME_STATE_COMMITTED:
            now_ms = await self._now_ms()
            # 通常已在自己名下；预留在提交之前丢了就在这里补登记。
            outcome, owner = await self._reserve_row(player_id, new_name, new_norm, now_ms)
            if outcome == names.RESERVE_TAKEN:
                raise RuntimeError(f"the new name of player {player_id} now belongs to {owner}")
            await self._locked(self.shards.name(new_norm), NAME_BIND, (now_ms, new_norm, player_id))
            if old_norm and old_norm != new_norm:
                await self._locked(self.shards.name(old_norm),
                                   "UPDATE player_name SET held_until_ms=%s WHERE name_norm=%s AND player_id=%s",
                                   (held_until, old_norm, player_id))
            await self._one(shard, advance, (RENAME_STATE_SETTLED, 0, player_id, seq, state))
        elif state == RENAME_STATE_REJECTED_DIRTY:
            if new_norm:
                await self._locked(self.shards.name(new_norm), NAME_RELEASE, (player_id, new_norm, 0))
            await self._one(shard, f"UPDATE account_role_rename SET state=%s,updated_ms={DB_NOW_MS} "
                            "WHERE player_id=%s AND seq=%s AND state=%s",
                            (RENAME_STATE_REJECTED, player_id, seq, state))

    async def resume_renames(self, older_than_ms: int, pending_stale_ms: int, limit: int) -> dict[str, int]:
        """后台接着做没收完的改名；进行中的要超过 ``pending_stale_ms`` 才作废，它远大于 scene 重发一轮的间隔。"""
        out = {"finished": 0, "failed": 0}
        rows = await self._sweep_shards(
            f"SELECT player_id,state,{DB_NOW_MS}-updated_ms FROM account_role_rename WHERE state IN (%s,%s,%s) "
            f"AND updated_ms+%s<{DB_NOW_MS} ORDER BY updated_ms LIMIT %s", (*RENAME_OPEN_STATES, older_than_ms), limit)
        for player_id, state, age_ms in rows:
            if state == RENAME_STATE_PENDING and age_ms < pending_stale_ms:
                continue
            try:
                await self._finish_rename(player_id, expire=True)
                out["finished"] += 1
            except Exception:
                logger.exception("[role-rename] resume failed: player=%d", player_id)
                out["failed"] += 1
        return out

    # -- player_store dead holder read / release -----------------------------------------------------
    async def read_player_store_holder(self, player_id: int) -> tuple[int, bytes, int] | None:
        """读取 player_store 写权行 (owner_epoch, holder_instance, claim_seq)；无路由或写权行返回 None。"""
        if not player_id:
            raise Invalid("player_id")
        route = await self.route_detail(player_id)
        if route is None:
            return None
        pool = self.storage_pools.get(route[1])
        if pool is None:
            raise RuntimeError(f"storage pool unavailable: {route[1]}")
        _, rows = await self._one(
            pool, "SELECT owner_epoch,holder_instance,claim_seq FROM player_store WHERE player_id=%s AND kind=0",
            (player_id,),
        )
        if not rows:
            return None
        return int(rows[0][0]), bytes(rows[0][1] or b""), int(rows[0][2])

    async def release_dead_player_store_holder(
        self, player_id: int, owner_epoch: int, seen: tuple[int, bytes, int] | None = None,
    ) -> bool:
        """判死释放 player_store 写权行：抬代次至 owner_epoch+1、清 holder_instance、置 released=1。返回这次释放了没有。"""
        if not player_id or not owner_epoch or owner_epoch == MAX_UINT64:
            raise Invalid("release_dead_holder")
        route = await self.route_detail(player_id)
        if route is None:
            return False
        pool = self.storage_pools.get(route[1])
        if pool is None:
            raise RuntimeError(f"storage pool unavailable: {route[1]}")

        async def work(cursor):
            await cursor.execute(
                "SELECT owner_epoch,holder_instance,claim_seq FROM player_store "
                "WHERE player_id=%s AND kind=0 FOR UPDATE",
                (player_id,),
            )
            row = await cursor.fetchone()
            if row is None:
                return False
            cur = (int(row[0]), bytes(row[1] or b""), int(row[2]))
            if cur[0] > owner_epoch:
                return False
            if seen is not None and cur != seen:
                raise Conflict("player store holder changed since read")
            await cursor.execute(
                "UPDATE player_store SET owner_epoch=%s,holder_instance='',released=1 "
                "WHERE player_id=%s AND kind=0",
                (owner_epoch + 1, player_id),
            )
            return True

        return await self._tx(pool, work)

    # -- names ---------------------------------------------------------------------------------------
    async def _owned_norm(self, player_id: int):
        _, rows = await self._one(self.shards.player(player_id), "SELECT name_norm FROM player_name_owner WHERE player_id = %s",
                                  (player_id,))
        return rows[0][0] if rows else None

    async def reserve_name(self, player_id: int, name: str, norm: str, now_ms: int) -> tuple[int, int]:
        """Go ``PlayerNameStore.Reserve``: the unique key on name_norm decides; returns (result, owner)."""
        shard = self.shards.player(player_id)
        owned = await self._owned_norm(player_id)
        if owned is not None and owned != norm:
            _, rows = await self._one(self.shards.name(owned), NAME_HOLDER, (owned,))
            if rows and rows[0][0] == player_id:
                raise NameConflict(f"player {player_id} already holds {owned!r}, refused {norm!r}")
            await self._locked(shard, NAME_OWNER_DELETE, (player_id, owned))
            owned = None
        outcome, owner = await self._reserve_row(player_id, name, norm, now_ms)
        if outcome == names.RESERVE_TAKEN:
            if owned is not None:
                await self._locked(shard, NAME_OWNER_DELETE, (player_id, norm))
            return names.RESERVE_TAKEN, owner
        count, _ = await self._locked(shard, NAME_OWNER_UPSERT, (player_id, norm, name))
        if count != 1:  # the owner row existed already: compare
            other = await self._owned_norm(player_id)
            if other is None:
                raise RuntimeError("player_name_owner: duplicate row vanished (concurrent release)")
            if other != norm:
                if outcome == "inserted":
                    await self._locked(self.shards.name(norm), NAME_RELEASE, (player_id, norm, now_ms))
                raise NameConflict(f"player {player_id} already holds {other!r}, refused {norm!r}")
        return names.RESERVE_OK, 0

    async def _reserve_row(self, player_id: int, name: str, norm: str, now_ms: int):
        shard = self.shards.name(norm)
        for _ in range(NAME_ATTEMPTS):
            count, _ = await self._locked(shard, NAME_RESERVE, (player_id, name, norm, now_ms))
            if count == 1:
                return "inserted", 0
            _, rows = await self._one(shard, NAME_HOLDER, (norm,))
            if not rows:  # the row vanished (concurrent release): insert again
                continue
            owner, held_until = rows[0]
            if owner == player_id:
                return "owned", 0
            if held_until == 0 or held_until > now_ms:
                return names.RESERVE_TAKEN, owner
            taken, _ = await self._locked(shard, NAME_TAKE_OVER,
                                          (player_id, name, now_ms, norm, owner, held_until, now_ms))
            if taken == 1:
                return "inserted", 0
        raise RuntimeError(f"player_name reserve: player_id={player_id} exhausted {NAME_ATTEMPTS} attempts")

    async def _name_state(self, player_id: int, norm: str):
        _, rows = await self._one(self.shards.name(norm), NAME_ROW_STATE, (player_id, norm))
        return rows[0] if rows else None

    async def release_name(self, player_id: int, norm: str, min_created_ms: int) -> None:
        """Go ``logic.ReleasePlayerName`` (non-admin): read, prove the role never commits, conditional delete."""
        def check(state):
            if state is None:
                return False
            created, bound = state
            if bound:
                raise NameInUse(f"player {player_id}: name is bound to a role")
            if created < min_created_ms:
                raise NameOutsideWindow(f"player {player_id}: registered before the release window")
            return True

        if not check(await self._name_state(player_id, norm)):
            return
        if await self._seal_uncommitted_role(player_id) == "committed":
            raise NameInUse(f"player {player_id}: name belongs to a committed role")
        for _ in range(NAME_ATTEMPTS):
            count, _ = await self._locked(self.shards.name(norm), NAME_RELEASE, (player_id, norm, min_created_ms))
            if count > 0 or not check(await self._name_state(player_id, norm)):
                break  # deleted, or gone already
        else:
            raise RuntimeError(f"player_name release: player_id={player_id} exhausted {NAME_ATTEMPTS} attempts")
        await self._locked(self.shards.player(player_id), NAME_OWNER_DELETE, (player_id, norm))

    async def _seal_uncommitted_role(self, player_id: int) -> str:
        """Go ``sealRoleTx``: route row lock, then role row lock; an unowned routed id gets a tombstone."""
        async def work(cursor):
            await cursor.execute(ROUTE_LOCK_ROW, (player_id % ROUTE_SHARDS, player_id))
            route = await cursor.fetchone()
            await cursor.execute(LOCK_OWNERSHIP, (player_id,))
            row = await cursor.fetchone()
            if row is not None:
                return "committed" if bytes(row[0]) else "removed"
            if route is None or route[0] is None:
                return "unrouted"
            tombstone = self.role_type(player_id=player_id, zone_id=route[0]).SerializeToString()
            await cursor.execute(
                "INSERT INTO account_role(player_id,account,role_proto,owner_revision,updated_ms,"
                f"initial_player_commit,fence_version) VALUES (%s,'',UNHEX(%s),1,{DB_NOW_MS},0,1)",
                (player_id, tombstone.hex()))
            return "sealed"

        for attempt in (1, 2):  # a concurrent tombstone makes the INSERT fail once; the retry reads it
            try:
                return await self._tx(self.shards.player(player_id), work)
            except pymysql.err.IntegrityError as error:
                if error.args[0] != DUP_ENTRY or attempt == 2:
                    raise

    async def player_names(self, player_ids: list[int]) -> dict[int, str]:
        if len(player_ids) > NAME_BATCH_LIMIT:
            raise Invalid("too many ids")
        if not player_ids:
            return {}
        return dict(await self._rows_of_players(
            "SELECT player_id, name FROM player_name_owner WHERE player_id IN ({ids})", player_ids))

    # -- id segments ---------------------------------------------------------------------------------
    async def allocate(self, step: int) -> tuple[int, int]:
        """All tags share one counter in ``data_service_id_counter`` (Go keeps it in etcd, same layout)."""
        async def work(cursor):
            await cursor.execute("INSERT INTO data_service_id_counter(id,next_id) VALUES (0,1) ON DUPLICATE KEY UPDATE id=id")
            await cursor.execute("SELECT next_id FROM data_service_id_counter WHERE id=0 FOR UPDATE")
            lo, hi = reserve_ids((await cursor.fetchone())[0], step, self.id_region, int(time.time()))
            await cursor.execute("UPDATE data_service_id_counter SET next_id=%s WHERE id=0", (hi,))
            return lo, hi

        return await self._tx(self.shards.pools[0], work)


async def open_pool(*, host, port, user, password, database, maxsize=8, minsize=1):
    """Pool with the session the Go route store probes for: READ-COMMITTED, autocommit, utf8mb4."""
    return portal_sql.track_pool("data_service", await aiomysql.create_pool(
        host=host, port=port, user=user, password=password, db=database, minsize=minsize, maxsize=maxsize,
        connect_timeout=3, autocommit=True, charset="utf8mb4",
        init_command=f"SET SESSION transaction_isolation='READ-COMMITTED', {portal_sql.STRICT_MODE}"))
