"""目录分片（对齐 Go ``shared/dirshard`` 与 ``store/directory_shards.go``）。

目录按账号、玩家、名字哈希分成 K 个逻辑库，K 是 64 的约数；流水、快照、GM 回收单独放一个 ledger 库，不和目录抢连接。
事务只开在一个库上，跨库一律分步。这里的结果上线后不能变，K 也不能改：变了就是把已有的行路由到别的库
（docs/design/launch-irreversible-parameters.md 1.3）。
"""

from dataclasses import replace
import zlib

from .. import portal_sql

SLOTS = 64
# 只在第 0 片的表：合服映射全局一份；发号计数器是 Python 版自己的，Go 放在 etcd。
SHARD_ZERO_TABLES = frozenset(("zone_merged_into", "data_service_id_counter"))


def valid_shard_count(k: int) -> bool:
    return type(k) is int and 1 <= k <= SLOTS and SLOTS % k == 0


def slot_of_player(player_id: int, k: int) -> int:
    return player_id % SLOTS % k


def slot_of_key(key: str, k: int) -> int:
    """账号与名字共用。账号按原字节算，不去空白、不转大小写；名字传归一化之后的判重键。"""
    return zlib.crc32(key.encode()) % SLOTS % k


def directory_databases(base: str, k: int) -> list[str]:
    """下标就是片号；K = 1 时就是基名。"""
    return [base] if k == 1 else [f"{base}_{slot:02d}" for slot in range(k)]


def ledger_database(base: str) -> str:
    return f"{base}_ledger"


def shard_schema(plan, slot: int, k: int):
    """把目录的建表声明改成第 ``slot`` 片该有的样子：只在第 0 片的表去掉，种上记着片号的那一行。"""
    return replace(
        plan, tables=tuple(t for t in plan.tables if slot == 0 or t.table_name not in SHARD_ZERO_TABLES),
        seeds=(*plan.seeds, f"INSERT IGNORE INTO directory_shard(id,logical_shards,slot) VALUES (1,{k},{slot})"))


async def require_shard_row(pool, slot: int, k: int) -> None:
    """核这个库确实是 K 片里的第 ``slot`` 片。配错 K 会把玩家路由到别的片，读到「角色不存在」而且不报错。"""
    async with portal_sql.connection(pool) as conn, conn.cursor() as cursor:
        await cursor.execute("SELECT slot,logical_shards FROM directory_shard WHERE id=1")
        row = await cursor.fetchone()
    if row is None or tuple(map(int, row)) != (slot, k):
        raise RuntimeError(f"directory_shard says {row}, the config says slot {slot} of {k}; "
                           "the shard count cannot change after the tables are created")


class DirectoryShards:
    """K 片的连接池，下标就是片号。只回答「这个键在哪个库」，不给跨库事务。"""

    def __init__(self, pools) -> None:
        self.pools = tuple(pools)
        if not valid_shard_count(len(self.pools)):
            raise ValueError(f"目录片数必须是 64 的约数，现在是 {len(self.pools)}")

    def player(self, player_id: int):
        """角色行、路由行、入场登记、寄售、过户收据、改名与删角记录、名字副本。"""
        return self.pools[slot_of_player(player_id, len(self.pools))]

    def account(self, account: str):
        """账号行、账号到角色的索引、注销回执、可交易额度、第三方渠道身份。"""
        return self.pools[slot_of_key(account, len(self.pools))]

    def name(self, norm: str):
        """名字行 ``player_name``。"""
        return self.pools[slot_of_key(norm, len(self.pools))]

    def by_player(self, player_ids) -> list[tuple[object, list[int]]]:
        """批量读按片拆组。任一组失败整批报错，由调用方保证：半份结果会被当成「这些人没有」。"""
        groups: dict[int, list[int]] = {}
        for player_id in player_ids:
            groups.setdefault(slot_of_player(player_id, len(self.pools)), []).append(player_id)
        return [(self.pools[slot], ids) for slot, ids in groups.items()]
