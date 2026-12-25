"""data_service node settings: ``[data_service_node]`` in the cluster TOML plus secrets/passwords from the environment."""

import os
from dataclasses import dataclass, fields

from ..data.id_segments import MAX_ID_REGION
from ..settings import Settings
from .model import DEFAULT_ID_TAGS
from .shards import valid_shard_count

SECRET_ENVS = {
    "login": "MMORPG_ACCOUNT_DIRECTORY_SECRET_LOGIN",
    "payment": "MMORPG_ACCOUNT_DIRECTORY_SECRET_PAYMENT",
    "scene": "MMORPG_ACCOUNT_DIRECTORY_SECRET_SCENE",
    "scene_manager": "MMORPG_ACCOUNT_DIRECTORY_SECRET_SCENE_MANAGER",
    "trade": "MMORPG_ACCOUNT_DIRECTORY_SECRET_TRADE",
    "trade_role_fence": "MMORPG_ROLE_FENCE_SECRET_TRADE",  # trade 读角色护栏签的是这一把，不是角色交易那一把
    "db": "MMORPG_ROLE_FENCE_SECRET_DB",
    "player_inbox": "MMORPG_ROLE_FENCE_SECRET_PLAYER_INBOX",
    "match": "MMORPG_ROLE_FENCE_SECRET_MATCH",
    "mail": "MMORPG_ROLE_FENCE_SECRET_MAIL",
    "guild": "MMORPG_ROLE_FENCE_SECRET_GUILD",
    "friend": "MMORPG_ROLE_FENCE_SECRET_FRIEND",
    "chat": "MMORPG_ROLE_FENCE_SECRET_CHAT",
    "content_guard": "MMORPG_ACCOUNT_DIRECTORY_SECRET_CONTENT_GUARD",
    "coordinator": "MMORPG_ROLE_FENCE_SECRET_COORDINATOR",  # 不是来调用的：data_service 拿它去签六个参与方
}
RECALL_ASSET_SECRET_ENV = "MMORPG_ASSET_OP_SECRET_DATA_SERVICE"
REQUIRED_CALLERS = ("login", "scene")  # 生产环境按需增配其余调用方密钥，缺配即 fail-closed 停用对应能力


@dataclass(frozen=True, slots=True)
class DataServiceConfig:
    node_id: int = 0  # 0 = 登记到 etcd 时自动占号
    host: str = "0.0.0.0"
    grpc_port: int = 9000
    advertise_host: str = ""
    mysql_host: str = "127.0.0.1"
    mysql_port: int = 3306
    mysql_user: str = "appuser"
    mysql_database: str = "mmorpg_global"
    mysql_password: str = ""
    admin_token: str = ""
    admin_allow_unapproved: bool = False
    deletion_cooling_off_sec: int = 7 * 86400
    recall_enabled: bool = False
    logical_shards: int = 1  # 账号目录分几个库，64 的约数；建表后不能改，上线环境按 64 建
    id_issuer_region: int = 0  # 发号地域码 1..63，永久 id 的最高位；每个地域一个，用过的永不再给别人
    max_players_per_account: int = 5
    max_open_conn: int = 8  # 目录各片合计的连接上限；流水库另有同样多的一份
    audit_snapshot_days: int = 14
    audit_transaction_log_days: int = 180
    storage_ids: tuple[int, ...] = (1_000_000,)
    merged_zone_refresh_sec: int = 5
    id_tags: tuple[str, ...] = DEFAULT_ID_TAGS
    role_fence_participants: dict[str, str] | None = None  # 参与方名 -> host:port；六个齐全才能删角、寄售、申请注销
    secrets: dict = None
    recall_asset_secret: bytes = b""  # 给 Scene 签 GM 回收的那一把，与 Scene 同名同值

    @classmethod
    def from_settings(cls, settings: Settings, environ=None) -> "DataServiceConfig":
        environ = os.environ if environ is None else environ
        section = dict(settings.data_service_node)
        forbidden = {"secrets", "mysql_password", "admin_token", "recall_asset_secret"}
        unknown = set(section) - {field.name for field in fields(cls)} | (set(section) & forbidden)
        if unknown or not section:
            raise ValueError(f"[data_service_node] 缺失或含未知字段: {sorted(unknown)}")
        for key in ("storage_ids", "id_tags"):
            if key in section:
                section[key] = tuple(section[key])
        if pod_ip := environ.get("POD_IP", "").strip():  # 副本各登记各的地址；advertise_host 写的是几个副本共用的服务名
            section["advertise_host"] = pod_ip
        config = cls(**section, mysql_password=environ.get("DATA_SERVICE_MYSQL_PASSWORD", ""),
                     admin_token=environ.get("DATA_SERVICE_ADMIN_TOKEN", ""),
                     secrets=caller_secrets(environ),
                     recall_asset_secret=environ.get(RECALL_ASSET_SECRET_ENV, "").strip().encode())
        config.validate(settings)
        return config

    def validate(self, settings: Settings) -> None:
        if not valid_shard_count(self.logical_shards):
            raise ValueError("data_service_node.logical_shards 必须是 64 的约数")
        if min(self.audit_snapshot_days, self.audit_transaction_log_days) < 1:
            raise ValueError("审计数据至少保留 1 天")  # 0 会把刚落库的全删掉
        if type(self.id_issuer_region) is not int or not 1 <= self.id_issuer_region <= MAX_ID_REGION:
            # 漏写就是 0：两个地域都漏写会发出相同的 id，而且不报错。
            raise ValueError(f"data_service_node.id_issuer_region 必须是 1..{MAX_ID_REGION}")
        if (not 0 <= self.node_id < 1 << 17 or not 0 <= self.grpc_port <= 65535 or not self.advertise_host
                or not 1 <= self.max_players_per_account <= 100 or not 1 <= self.max_open_conn <= 128
                or not 1 <= self.merged_zone_refresh_sec <= 60 or not self.storage_ids
                or not 0 <= self.deletion_cooling_off_sec <= 30 * 86400
                or any(storage < 1_000_000 for storage in self.storage_ids)):
            raise ValueError("data_service_node 配置无效")
        if not settings.etcd:
            raise ValueError("data_service 需要 etcd 地址")
        if self.recall_enabled and (len(self.recall_asset_secret) < 32 or not settings.redis):
            # 开了回收却投不出去，指令会一直挂着，还挡住这些角色的注销和寄售
            raise ValueError(f"recall_enabled 需要 {RECALL_ASSET_SECRET_ENV}（至少 32 字节）和 redis 地址")


def caller_secrets(environ) -> dict[str, bytes]:
    """Required callers must be valid (>= 32 bytes); every configured secret must be distinct (global_caller_secrets.go)."""
    found = {}
    for caller, name in SECRET_ENVS.items():
        if caller in REQUIRED_CALLERS or environ.get(name):
            found[caller] = _checked(environ, name)
    if len(set(found.values())) != len(found):
        raise ValueError("账号目录调用方密钥必须互不相同")
    return found


def _checked(environ, name: str) -> bytes:
    value = environ.get(name, "").encode()
    if len(value) < 32:
        raise ValueError(f"{name} 至少需要 32 字节")
    return value
