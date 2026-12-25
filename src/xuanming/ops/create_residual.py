"""核对并修复时间点恢复之后的建角残留（对应 Go ``data_service/cmd/create_residual`` 与 ``store/create_residual.go``）。

一次建角跨几个库分步写：名字片登记名字，玩家片登记路由，账号片写索引，存档库写初始行，最后在玩家片插角色行（提交点）。几个库各自恢复到
同一个时刻时，实际恢复点前后错开，贴着那一刻建的角会留下半截。角色行在，就说明前面几步当时都做过，缺了的能照角色行补回来；反过来
名字在、角色不在，是没建成的建角。

缺省只报告。``--repair`` 写明修哪几类才写库，每一项修之前重读复核，修完再核一遍；全部可以重放。修完再跑一次，退出码 0 才算干净。
退出码：0 没有要人看的；1 有要人看的，或扫到一半出错；2 参数错误或库打不开。
"""

from __future__ import annotations

import logging
import os
import sys
import time
from contextlib import AsyncExitStack
from dataclasses import dataclass, field

from google.protobuf.message import DecodeError

from ..data_service import names
from ..data_service.errors import Conflict, NameConflict, NameInUse
from ..data_service.model import ROUTE_SHARDS
from ..data_service.shards import directory_databases, require_shard_row, valid_shard_count
from ..data_service.sql_store import SqlStore, open_pool
from ..login.password_auth import parse_mysql_dsn

logger = logging.getLogger(__name__)

BATCH = 256
ORPHAN_NAME_MIN_AGE_MS = 30 * 60_000  # 更新的预留可能是在途的建角
OWNER_KIND = 0  # player_store 的写权行
REPAIRS = {
    "ref": {"ref_missing"},
    "name": {"name_missing", "name_unbound", "name_index_stale", "removed_role_name", "orphan_name"},
    "initial_rows": {"initial_rows_missing"},
}
_ROLE_SQL = (
    "SELECT a.player_id,a.account,a.role_proto,a.owner_revision,a.trade_listing_id,a.prepare_token,a.initial_player_commit,"
    "r.home_zone,r.storage_id,n.name_norm,d.player_id FROM account_role a "
    f"LEFT JOIN player_route r ON r.route_shard=a.player_id%%{ROUTE_SHARDS} AND r.player_id=a.player_id "
    "LEFT JOIN player_name_owner n ON n.player_id=a.player_id LEFT JOIN account_role_removal d ON d.player_id=a.player_id "
)


@dataclass(slots=True)
class Finding:
    shard: int
    player_id: int
    kind: str
    result: str = "planned"  # planned 能修没修 / manual 不自动修 / repaired / unchanged / refused / failed
    reason: str = ""
    holder: int = 0
    norm: str = field(default="", repr=False)

    @property
    def needs_attention(self) -> bool:
        return self.result != "unchanged" and (self.result != "repaired" or bool(self.reason))

    def __str__(self) -> str:
        text = f"finding shard={self.shard} player={self.player_id} kind={self.kind} result={self.result}"
        text += f" reason={self.reason}" if self.reason else ""
        text += f" holder={self.holder}" if self.holder else ""
        return text + (" attention=true" if self.needs_attention else "")


@dataclass(frozen=True, slots=True)
class RoleFacts:
    player_id: int
    account: str  # 空串 = 墓碑
    raw: bytes
    owner_revision: int
    busy: bool  # 挂着寄售或删角的令牌
    removing: bool
    initial_commit: bool
    storage: int | None
    owned_norm: str


class CreateResidualAuditor:
    def __init__(self, store: SqlStore, repairs: set[str], clock_ms=lambda: time.time_ns() // 1_000_000) -> None:
        self.store, self.clock_ms = store, clock_ms
        self.kinds = set().union(*(REPAIRS[name] for name in repairs))

    # -- 读 ------------------------------------------------------------------------------------------
    async def _roles(self, pool, condition: str, *args) -> list[RoleFacts]:
        _, rows = await self.store._one(pool, _ROLE_SQL + condition, args)
        return [RoleFacts(int(pid), bytes(account).decode(), bytes(raw), int(revision), bool(listing or token), removal is not None,
                          int(initial) == 1, None if home is None or storage is None else int(storage), norm or "")
                for pid, account, raw, revision, listing, token, initial, home, storage, norm, removal in rows]

    async def _lookup(self, keys, pool_of, sql: str) -> list:
        """按各自的库拆组批量读；``{keys}`` 换成占位符，键可以是一个值或一组值。"""
        groups: dict = {}
        for key in keys:
            groups.setdefault(pool_of(key), []).append(key if isinstance(key, tuple) else (key,))
        found = []
        for pool, group in groups.items():
            one = ",".join(["%s"] * len(group[0]))
            marks = ",".join([f"({one})" if len(group[0]) > 1 else one] * len(group))
            found += (await self.store._one(pool, sql.replace("{keys}", marks), [value for key in group for value in key]))[1]
        return found

    def _role(self, facts: RoleFacts):
        try:
            return self.store.role_type.FromString(facts.raw)
        except DecodeError:
            return None

    # -- 按玩家片扫角色行 ------------------------------------------------------------------------------
    async def judge_roles(self, shard: int, page: list[RoleFacts]) -> list[Finding]:
        store, roles, norms = self.store, {}, {}
        for facts in page:
            roles[facts.player_id] = role = self._role(facts)
            if role is not None and role.name:
                _, norm, verdict = names.normalize(role.name)
                norms[facts.player_id] = norm if verdict == names.OK else ""
        live = [facts for facts in page if facts.account and roles[facts.player_id] is not None]
        refs = {(bytes(account).decode(), int(pid)) for account, pid in await self._lookup(
            [(facts.account, facts.player_id) for facts in live], lambda key: store.shards.account(key[0]),
            "SELECT account,player_id FROM account_role_ref WHERE (account,player_id) IN ({keys})")}
        holders = {norm: (int(pid), int(bound)) for norm, pid, bound in await self._lookup(
            sorted({norm for norm in norms.values() if norm}), store.shards.name,
            "SELECT name_norm,player_id,bound_ms FROM player_name WHERE name_norm IN ({keys})")}
        placed = {facts.player_id: facts.storage for facts in live if facts.storage in store.storage_pools}
        kinds: dict[int, set[int]] = {}
        for pid, kind in await self._lookup(placed, lambda pid: store.storage_pools[placed[pid]],
                                            "SELECT player_id,kind FROM player_store WHERE player_id IN ({keys})"):
            kinds.setdefault(int(pid), set()).add(int(kind))

        out: list[Finding] = []
        for facts in page:
            pid = facts.player_id

            def report(kind: str, reason: str = "", holder: int = 0) -> None:
                """给了原因就是只报告。"""
                out.append(Finding(shard, pid, kind, "manual" if reason else "planned", reason, holder))

            if roles[pid] is None:
                report("role_row_corrupt", "corrupt_role_row")
                continue
            norm = norms.get(pid)
            holder, bound = holders.get(norm, (0, 0))
            if not facts.account:  # 墓碑只看名字：索引由后台清，存档没有人再读。还有待办行的由删角收尾去放
                if not facts.removing and (norm and holder == pid or facts.owned_norm):
                    report("removed_role_name", "" if norm and facts.owned_norm in ("", norm) else "player_holds_other_name")
                continue
            if (facts.account, pid) not in refs:
                report("ref_missing")
            # 删角进行中的不补名字：可能赶在收尾放名字之后，补回去就绑在墓碑上没有人放
            hold = "role_removing" if facts.removing else ""
            if norm == "":
                report("name_unverifiable", "name_rules_changed")
            elif norm and not holder:
                report("name_missing", hold)
            elif norm and holder != pid:
                report("name_taken", "name_held_by_other", holder)
            elif norm and not bound:
                report("name_unbound", hold)
            elif norm and facts.owned_norm != norm:
                report("name_index_stale", hold)
            rows = kinds.get(pid, set())
            if facts.storage is None:
                report("route_missing", "no_route_or_placement")
            elif facts.storage not in store.storage_pools:
                report("storage_not_listed", "storage_not_listed")
            elif rows and OWNER_KIND not in rows:
                report("owner_row_missing", "partial_store_rows")
            elif not rows:
                # 过过户的丢的不只是建角那几行，重写初始行等于把买来的角色悄悄重置
                report("initial_rows_missing", "legacy_role" if not facts.initial_commit else
                       "transferred_role" if facts.owner_revision != 1 else "role_busy" if facts.busy else "")
        return out

    async def _repair_role(self, finding: Finding, seen: RoleFacts) -> None:
        store, pid, pool = self.store, finding.player_id, self.store.shards.pools[finding.shard]
        if await self._roles(pool, "WHERE a.player_id=%s", pid) != [seen]:
            finding.result, finding.reason = "refused", "role_changed"
            return
        role = self._role(seen)
        reason = ""
        if finding.kind == "ref_missing":
            await store._activate_ref(seen.account, pid)
            if len((await store._read_account(seen.account))[1]) > store.max_roles:
                reason = "over_role_cap"  # 角色是真的，补回来比藏着对；多出来的名额只挡以后建角，要不要清由人定
        elif finding.kind == "removed_role_name":
            await store._release_removed_name(pid)
        elif finding.kind == "initial_rows_missing":
            await store._write_initial_rows(seen.storage, role)
        else:
            display, norm, _ = names.normalize(role.name)
            outcome, finding.holder = await store.reserve_name(pid, display, norm, self.clock_ms())
            if outcome == names.RESERVE_TAKEN:
                finding.result, finding.reason = "refused", "name_held_by_other"
                return
            await store._bind_name(role)
        again = await self._roles(pool, "WHERE a.player_id=%s", pid)
        still = any(other.kind == finding.kind for other in await self.judge_roles(finding.shard, again))
        finding.result, finding.reason = "failed" if still else "repaired", reason

    # -- 按名字片扫名字行 ------------------------------------------------------------------------------
    async def judge_name(self, shard: int, norm: str, pid: int, created_ms: int, bound_ms: int) -> Finding | None:
        if not bound_ms and created_ms >= self.clock_ms() - ORPHAN_NAME_MIN_AGE_MS:
            return None
        finding = Finding(shard, pid, "orphan_name", norm=norm)
        roles = await self._roles(self.store.shards.player(pid), "WHERE a.player_id=%s", pid)
        if bound_ms:  # 绑定只在角色行提交之后做，角色行又从不删除：玩家片的恢复点早于提交。谁都登记不了这个名字，要人定
            if roles:
                return None
            finding.kind, finding.result, finding.reason = "bound_name_role_missing", "manual", "role_row_missing"
            return finding
        if not roles:  # 清它要先写墓碑，不可逆：有提交过的证据就只报告
            finding.reason = await self.store._committed_evidence(pid)
        elif (role := self._role(roles[0])) is None:
            finding.reason = "corrupt_role_row"
        elif role.name and names.normalize(role.name)[1] == norm:
            return None  # 就是这名角色的名字，按角色行扫的时候核过
        elif roles[0].account:
            finding.reason = "live_role_holds_other_name"
        finding.result = "manual" if finding.reason else "planned"
        return finding

    async def _repair_name(self, finding: Finding, entry: tuple) -> None:
        if await self.judge_name(finding.shard, *entry) != finding:
            finding.result, finding.reason = "refused", "role_changed"
            return
        await self.store.release_name(finding.player_id, finding.norm, 0)  # 先封住这个 player_id，再删预留
        finding.result = "repaired"

    # -- 扫一片 ---------------------------------------------------------------------------------------
    async def scan(self, shard: int, target: str, after, emit) -> tuple[int, object]:
        """扫到片尾，返回 (扫了几行, 最后一行的键)。每一页判完、修完才前进，中途出错从上一页的末尾接着扫。"""
        pool, scanned = self.store.shards.pools[shard], 0
        while True:
            if target == "roles":
                page = await self._roles(pool, "WHERE a.player_id>%s ORDER BY a.player_id LIMIT %s", after, BATCH)
                seen = {facts.player_id: facts for facts in page}
                found = [(finding, seen[finding.player_id]) for finding in await self.judge_roles(shard, page)]
                repair, last = self._repair_role, page[-1].player_id if page else after
            else:
                _, page = await self.store._one(pool, "SELECT name_norm,player_id,created_ms,bound_ms FROM player_name "
                                                "WHERE name_norm>%s ORDER BY name_norm LIMIT %s", (after, BATCH))
                have_role = {pid for pid, in await self._lookup(
                    {pid for _, pid, _, bound_ms in page if bound_ms}, self.store.shards.player,
                    "SELECT player_id FROM account_role WHERE player_id IN ({keys})")}
                suspects = [entry for entry in page if not (entry[3] and entry[1] in have_role)]
                found = [(finding, entry) for entry in suspects if (finding := await self.judge_name(shard, *entry)) is not None]
                repair, last = self._repair_name, page[-1][0] if page else after
            for finding, seen_row in found:
                if finding.result == "planned" and finding.kind in self.kinds:
                    try:
                        await repair(finding, seen_row)
                    except (Conflict, NameConflict, NameInUse) as error:
                        finding.result, finding.reason = "refused", type(error).__name__
                    except Exception:
                        finding.result = "failed"  # 写可能成了也可能没成，重跑一遍再看
                        logger.exception("[create-residual] repair outcome unknown: kind=%s player=%d", finding.kind, finding.player_id)
                emit(finding)
            scanned, after = scanned + len(page), last
            emit(None, scanned=len(page), after=after)
            if len(page) < BATCH:
                return scanned, after


async def _open_store(args, protocol, stack: AsyncExitStack) -> SqlStore:
    dsn = parse_mysql_dsn(os.environ.get(args.dsn_env, ""))
    base = dsn.pop("database")

    async def pool_of(database: str):
        pool = await open_pool(**dsn, database=database, maxsize=2)

        async def close() -> None:
            pool.close()
            await pool.wait_closed()

        stack.push_async_callback(close)
        return pool

    shards = [await pool_of(database) for database in directory_databases(base, args.logical_shards)]
    for slot, pool in enumerate(shards):  # 片数给错的话，每名角色看着都像缺了东西，还会补进错的库
        await require_shard_row(pool, slot, args.logical_shards)
    stores = {storage: await pool_of(f"player_store_{storage}_db") for storage in args.storage_ids}
    return SqlStore(shards, None, protocol, max_roles=args.max_roles, storage_pools=stores)


async def audit(args, *, open_store=_open_store) -> int:
    targets = ("roles", "names") if args.target == "all" else (args.target,)
    repairs = set(filter(None, args.repair.split(",")))
    if not valid_shard_count(args.logical_shards) or not -1 <= args.shard < args.logical_shards or repairs - REPAIRS.keys():
        print("--logical-shards must be a divisor of 64, --shard one of its shards or -1, --repair a list of "
              f"{','.join(REPAIRS)}", file=sys.stderr)
        return 2
    if args.after and (args.shard < 0 or len(targets) != 1 or targets[0] == "roles" and not args.after.isdecimal()):
        print("--after continues one scan: it needs --shard and --target roles or names", file=sys.stderr)
        return 2
    async with AsyncExitStack() as stack:
        try:
            store = await open_store(args, args.protocol, stack)
        except Exception as error:
            print(f"cannot open the databases: {error!r}", file=sys.stderr)
            return 2
        auditor, totals = CreateResidualAuditor(store, repairs), {"scanned": 0, "findings": 0, "attention": 0}
        for shard in range(args.logical_shards) if args.shard < 0 else (args.shard,):
            for target in targets:
                after = args.after or ("0" if target == "roles" else "")
                position = int(after) if target == "roles" else after

                def emit(finding, *, scanned=0, after=None) -> None:
                    nonlocal position
                    if finding is None:
                        totals["scanned"], position = totals["scanned"] + scanned, after
                        return
                    totals["findings"] += 1
                    totals["attention"] += finding.needs_attention
                    print(finding)

                try:
                    await auditor.scan(shard, target, position, emit)
                except Exception:
                    logger.exception("[create-residual] scan stopped")
                    print(f"scan stopped on shard {shard}; rerun with --shard {shard} --target {target} --after {position!r}",
                          file=sys.stderr)
                    return 1
        print(f"summary repair={args.repair or '-'} target={args.target} " + " ".join(f"{k}={v}" for k, v in totals.items()))
        return 1 if totals["attention"] else 0


def add_parser(sub) -> None:
    parser = sub.add_parser("create-residual", help="Report and repair half-created roles after a point-in-time restore.")
    parser.set_defaults(handler=audit)
    parser.add_argument("--dsn-env", default="CREATE_RESIDUAL_DSN", help="Environment variable with the DSN; its database is the base name.")
    parser.add_argument("--logical-shards", type=int, required=True, help="data_service_node.logical_shards.")
    parser.add_argument("--storage-ids", type=lambda text: [int(part) for part in text.split(",")], required=True,
                        help="data_service_node.storage_ids, comma separated.")
    parser.add_argument("--max-roles", type=int, default=5, help="data_service_node.max_players_per_account.")
    parser.add_argument("--target", choices=("all", "roles", "names"), default="all")
    parser.add_argument("--shard", type=int, default=-1, help="Scan one shard; -1 scans all.")
    parser.add_argument("--after", default="", help="Continue after this key, printed when a scan stopped.")
    parser.add_argument("--repair", default="", help="Write: comma separated list of ref,name,initial_rows. Empty only reports.")
