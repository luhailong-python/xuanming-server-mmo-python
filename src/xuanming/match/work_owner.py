"""匹配服后台活按副本分工（对照 Go ``authority/work_owner.go``）：每类活分成 64 片，各副本只做归自己的片，加副本就分摊。

片归谁由 etcd 上登记的 stable 匹配副本一起算（``cluster.owned_work_shards``），每类活各分各的。分工只省重复劳动，不承担
正确性：互斥都在各自的提交点（工作租约、行锁、条件更新），成员表变化的瞬间某一片两个副本都做，或暂时没人做，都不影响结果。
"""

from __future__ import annotations

import zlib
from collections.abc import Awaitable, Callable, Collection

from ..data.id_segments import WORK_SHARDS

OwnedWork = Callable[[str], Awaitable[Collection[int] | None]]  # 活的种类 -> 归本副本的片，None 是全部

# 活的种类；片号是注明的那个 id 对 64 取模
MATCH_POOL = "pool:"  # 撮合，见 pool_shard
FORMATION_RECOVERY = "formation:"  # 成局恢复与到期裁决：battle_id
TEAM_LAUNCH = "team-launch:"  # 整队开战单收尾：发起者
TEAM_IDLE = "team-idle:"  # 解散闲置队伍：team_id
TICKET_EXPIRY = "ticket-expiry:"  # 终止过期的单排票：玩家
OUTCOME_RESULT = "outcome-result:"  # 整局结果发 Kafka：battle_id
OUTCOME_SETTLEMENT = "outcome-settlement:"  # 个人结算入收件箱、销账：玩家
COMPLETION_PAYLOAD = "completion-payload:"  # 清空过了保留期的终局原件：battle_id
REQUEST_RECEIPT = "request-receipt:"  # 删过了保留期的收据：主键的第一列，多半是发起请求的玩家
RANKED_TICKET_CLOSE = "ranked-ticket-close:"  # 换季时关旧季的排队票：玩家
# 不分片的活，整件归拿到第 0 片的副本
RANKED_SEASON = "ranked-season:"  # 论剑换季：全服只有一个当前赛季
TOURNAMENT = "tournament:"  # 群仙问道赛的驱动


def rank_source_work(mode: int) -> str:
    """投榜：每个计分模式各分各的，片号就是来源片号。"""
    return f"rank-source:{mode}:"


def pool_shard(pool: tuple[int, int, int]) -> int:
    """撮合池 (模式, 副本, 人数档) 的片号：一个池只由一个副本撮合，不会几个副本凑出同一组人再互相推翻。"""
    return zlib.crc32(b"%d:%d:%d" % pool) % WORK_SHARDS


def owns(owned: Collection[int] | None, shard: int = 0) -> bool:
    return owned is None or shard in owned


async def all_work(kind: str) -> None:
    """没接归属时（单进程、用例）什么活都归本副本。"""
