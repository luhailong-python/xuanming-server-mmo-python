"""护栏副本的判定与自愈（对照 Go ``shared/rolefence``），两种存储共用。

每笔写事务先锁住相关玩家的护栏行再动业务行；冻结、过户、注销也先锁同一行，两边因此排得出先后。行不在就没有东西可锁，
进行中的写入和随后的冻结互相看不见，所以缺行不能当成没问题放过去：整笔回滚，向 data_service 读一次权威状态写进副本，再从头来。
读只发生在两次尝试之间，事务里不调 RPC。
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterable, Mapping
from contextvars import ContextVar
from typing import TypeVar

from google.protobuf.message import Message

from .errors import OriginalRoleError, RoleFenceStaleError, StoreUnavailableError
from .model import RoleFenceRow

RoleStates = Callable[[int], Awaitable[Message | None]]  # 角色归属的权威状态；目录里没有这名角色返回空
T = TypeVar("T")

# 这一笔事务里已经读过权威状态的人：写进副本之后还判不过，就是真的不放行
_refreshed: ContextVar[frozenset[int]] = ContextVar("match_refreshed_roles", default=frozenset())


def check_role_fence(
    fence: RoleFenceRow | None, player_id: int, account: str, owner_revision: int, *,
    has_directory: bool, check_freeze: bool = True,
) -> None:
    """核一名玩家的护栏行，不放行就抛错。``account`` 空、``owner_revision`` 为 0 表示不知道原主人，只核没注销、没冻结。

    副本可能停在过去（缺行、修订号更小、停在冻结）时抛 ``RoleFenceStaleError``，由 ``run_fenced`` 读过权威状态再来。
    没有目录可查的（单进程、单测、没配密钥的开发档）缺行放行。
    """
    can_refresh = has_directory and player_id not in _refreshed.get()
    if fence is None:
        if can_refresh:
            raise RoleFenceStaleError(player_id)
        if has_directory:
            raise OriginalRoleError(f"role not in the directory player={player_id}", player_id)
        return
    if fence.account == "":
        raise OriginalRoleError(f"role deleted player={player_id}", player_id)
    frozen = fence.freeze_token != 0 or fence.freeze_final
    if can_refresh and (frozen or fence.owner_revision < owner_revision):
        raise RoleFenceStaleError(player_id)
    if owner_revision and fence.owner_revision != owner_revision:
        raise OriginalRoleError(f"role owner_revision mismatch player={player_id}", player_id)
    if account and fence.account != account:
        raise OriginalRoleError(f"role account mismatch player={player_id}", player_id)
    if frozen and check_freeze:
        raise OriginalRoleError(f"role frozen player={player_id}", player_id)


def check_role_fences(
    fences: Mapping[int, RoleFenceRow | None], originals: Iterable[tuple[int, str, int]], *, has_directory: bool
) -> None:
    """核一组人 (玩家, 账号, 归属修订号)。副本判不了的一次收齐再抛，免得缺几行就整笔重来几次。"""
    behind = []
    for player_id, account, owner_revision in originals:
        try:
            check_role_fence(fences.get(player_id), player_id, account, owner_revision, has_directory=has_directory)
        except RoleFenceStaleError:
            behind.append(player_id)
    if behind:
        raise RoleFenceStaleError(*behind)


async def run_fenced(
    attempt: Callable[[], Awaitable[T]], role_states: RoleStates | None, apply_state: Callable[[Message], Awaitable[object]]
) -> T:
    """跑一笔事务；副本判不了的人读一次权威状态、写进副本，再从头来一遍。每人最多读一次，所以一定会停。

    ``attempt`` 每次都要能从头再做：自己开事务、自己回滚，外层变量只赋值不累加。
    """
    refreshed: frozenset[int] = frozenset()
    while True:
        token = _refreshed.set(refreshed)
        try:
            return await attempt()
        except RoleFenceStaleError as stale:
            behind = stale.player_ids
        finally:
            _refreshed.reset(token)
        for player_id in behind:
            try:
                state = await role_states(player_id)
            except Exception as exc:
                raise StoreUnavailableError(f"role fence state unreadable player={player_id}: {exc}") from exc
            if state is not None:  # 目录里没有这名角色就不写：再来一遍时还缺行，按拒绝处理
                await apply_state(state)
        refreshed |= set(behind)
