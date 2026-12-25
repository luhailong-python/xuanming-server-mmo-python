"""GM 后台的权限、角色与已认证的操作人（对应 Java GmAccess 与 GmInstallation 里写死的角色迁移）。"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

OPS_TARGETS = ("mall", "account", "recall", "inbox", "rank", "match")
GATEWAY_WRITE = "gm:gateway:write"

_READ = frozenset(("gm:zone:read", "gm:player:read", "gm:audit:read"))
# 七项玩家命令各只有一个权限串，发起和放行共用，所以发起人与批准人都持有；区分全靠「两人不同」。
_PLAYER_COMMANDS = frozenset((
    "gm:currency:add", "gm:currency:deduct", "gm:currency:block", "gm:currency:unblock",
    "gm:player:level", "gm:pet:grant", "gm:item:grant",
))


def _on_every_target(action: str) -> frozenset[str]:
    return frozenset(f"gm:{target}:{action}" for target in ("trade", *OPS_TARGETS))


# 发起与批准分成两个角色，同一个人可以两个都有：双人复核只看一条命令上的两个人是否不同。
ROLE_PERMISSIONS: dict[str, frozenset[str]] = {
    "gm_operator": _READ | _PLAYER_COMMANDS | _on_every_target("read") | _on_every_target("prepare")
    | {"gm:mail:prepare", "gm:system-mail:prepare", GATEWAY_WRITE},
    "gm_approver": _READ | _PLAYER_COMMANDS | _on_every_target("read") | _on_every_target("approve")
    | {"gm:mail:send", "gm:system-mail:send", GATEWAY_WRITE},
    "gm_auditor": _READ | _on_every_target("read"),
}
ALL_GM_PERMISSIONS: frozenset[str] = frozenset().union(*ROLE_PERMISSIONS.values())
ROLE_PERMISSIONS["admin"] = ALL_GM_PERMISSIONS


@dataclass(frozen=True, slots=True)
class Principal:
    """已认证的操作人与他的权限集。"""

    operator: str
    permissions: frozenset[str]

    @classmethod
    def with_roles(cls, operator: str, roles: Iterable[str]) -> Principal:
        return cls(operator, frozenset().union(*(ROLE_PERMISSIONS.get(role, ()) for role in roles)))

    def has_permission(self, permission: str) -> bool:
        return permission in self.permissions
