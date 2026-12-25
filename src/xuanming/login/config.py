"""Login settings with the Go ``etc/login.yaml`` defaults."""

import os
from dataclasses import dataclass

from ..settings import secret
from .cellroute import CellRouteConfig


def is_production(environ) -> bool:
    """只有显式写了 ``LOGIN_RUN_MODE=dev`` / ``test`` 才算开发环境；没写或认不出都按生产（fail-closed）。"""
    return environ.get("LOGIN_RUN_MODE", "").strip().lower() not in ("dev", "test")


@dataclass(frozen=True, slots=True)
class LoginConfig:
    zone_id: int
    gate_token_secret: bytes
    directory_secret: bytes = b""
    dev_password_secret: str = ""
    dev_password_prefixes: tuple[str, ...] = ("robot_", "dev_")
    session_ttl_ms: int = 30 * 60_000
    account_lock_ttl_ms: int = 20_000
    player_lock_ttl_ms: int = 120_000
    max_devices_per_account: int = 3
    legacy_gate_login_enabled: bool = True
    scene_manager_timeout: float = 13.5
    placement_region: int = 0
    storage_shards: int = 1
    enter_chain_budget: float = 300
    enter_chain_pool_size: int = 512  # 同时在跑的入场链；停着等待的不算（ServiceContext.pause_chain）
    gate_token_ttl: int = 600
    # 运维面鉴权口令（空串表示停用 LoginAdmin，fail-closed）
    admin_token: str = ""
    # 生产环境由 from_env 默认关闭（强制双人复核）；本机开发/单测默认 True 兼容既有调用方
    admin_allow_unapproved: bool = True
    # 登录排队配置（默认关闭，开启后 AssignGate / QueryQueueStatus 走完整排队链）
    queue_enabled: bool = False
    queue_entry_ttl_s: int = 3600
    queue_admit_ttl_s: int = 60
    queue_max_length: int = 1_000_000
    queue_soft_cap_multiplier: float = 1.2
    queue_default_retry_after_ms: int = 2000
    queue_zone_capacity: int = 0
    # gate 排空与会话迁移配置
    gate_drain_migrate_enabled: bool = False
    gate_drain_below_players: int = 0
    gate_drain_deadline_s: int = 0
    gate_drain_migrate_rate_per_s: int = 50
    gate_drain_migrate_start_after_s: int = 0
    gate_drain_interval_s: float = 10.0
    gate_migration_token_ttl: int = 300
    # 合服归属区重定向与区创角开关
    redirect_on_enter_enabled: bool = False
    create_role_closed: bool = False
    # 可选 4096 槽位确定性单元路由（默认 mode="" 停用）
    cell_route: CellRouteConfig = CellRouteConfig()

    @classmethod
    def from_env(cls, zone_id: int, environ=None):
        environ = os.environ if environ is None else environ
        if zone_id < 1:
            raise ValueError("Login 需要非零 zone_id")
        config = cls(
            zone_id=zone_id, gate_token_secret=secret("MMORPG_GATE_TOKEN_SECRET"),
            directory_secret=secret("MMORPG_ACCOUNT_DIRECTORY_SECRET_LOGIN"),
            # 新号落哪个存档库，写进目录后不再变；上线后改不了（docs/design/launch-irreversible-parameters.md 1.1、1.2）。
            # 算出来的编号都要列在 data_service 的 storage_ids 里，漏了就建不了角。
            placement_region=int(environ.get("LOGIN_PLACEMENT_REGION") or 0),
            storage_shards=int(environ.get("LOGIN_STORAGE_SHARDS") or 1),
            dev_password_secret=environ.get("LOGIN_DEV_PASSWORD_SHARED_SECRET", ""),
            admin_token=environ.get("MMORPG_LOGIN_ADMIN_TOKEN", ""),
            admin_allow_unapproved=environ.get("LOGIN_ADMIN_ALLOW_UNAPPROVED", "").lower() in ("1", "true", "yes"),
            queue_enabled=environ.get("LOGIN_QUEUE_ENABLED", "").lower() in ("1", "true", "yes"),
            gate_drain_migrate_enabled=environ.get("LOGIN_GATE_DRAIN_MIGRATE_ENABLED", "").lower() in ("1", "true", "yes"),
        )
        config.storage_id_for(1)  # 地域或库数不合法就拒绝启动，不等到建角才报
        return config

    def storage_id_for(self, player_id: int) -> int:
        # placement.RegionStorageIDForPlayer: FirstStorageID + region * stride + player_id % shards.
        if not 0 <= self.placement_region <= 63 or not 1 <= self.storage_shards <= 1000 or not player_id:
            raise ValueError("placement 配置无效")
        return 1_000_000 + self.placement_region * 1000 + player_id % self.storage_shards
