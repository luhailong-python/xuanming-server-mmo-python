import ipaddress
import os
import tomllib
from dataclasses import dataclass, field, fields
from pathlib import Path


@dataclass(frozen=True, slots=True)
class NodeSettings:
    node_id: int
    host: str = "127.0.0.1"
    port: int = 0
    websocket_port: int | None = None
    grpc_port: int = 0
    advertise_host: str = ""
    client_host: str = ""
    client_port: int = 0
    rpc_port: int | None = None


@dataclass(frozen=True, slots=True)
class Settings:
    gate: NodeSettings = NodeSettings(1, port=8610)
    scene: NodeSettings = NodeSettings(2, port=8611, grpc_port=8612)
    battle: NodeSettings = NodeSettings(3, port=8613, grpc_port=8614)
    login: NodeSettings = NodeSettings(1, grpc_port=53000)
    zone_id: int = 1
    scene_node_type: int = 0
    physical_region: int = 1
    release_track: str = "stable"
    max_gate_connections: int = 1024
    max_battle_connections: int = 4096
    scene_tick_seconds: float = 0.05
    database: Path = Path("run/players.sqlite3")
    local_player_store: Path | None = None
    anomaly_journal: Path | None = None
    etcd: str = ""
    kafka: str = ""
    kafka_generation: int = 1
    audit_generation: int = 1
    kafka_partitions: int = 256
    router: str = ""
    player_store: str = ""
    player_inbox: str = ""
    data_service: str = ""
    scene_manager: str = ""
    player_locator: str = ""
    redis: str = ""
    login_redis: str = ""
    redis_cluster: bool = False
    scene_control_redis: str = ""
    match: str = ""
    cosmetic_gift_send_enabled: bool = False  # 本区好友赠礼的发行开关；关着也照常走完已经扣款的单
    # 进场、离场各拍一份整档供 GM 回看，只影响审计证据；抽样是千分比，按玩家号稳定抽，进场和离场成对。
    audit_snapshot_login: bool = True
    audit_snapshot_logout: bool = True
    audit_snapshot_sample_per_mille: int = 1000
    # 各进程 /metrics 的监听地址（host:port），键是子命令或 run 的角色名；没写就不开，环境变量 MMORPG_METRICS_PORT 优先
    metrics_listen_addr: dict = field(default_factory=dict)
    data_service_node: dict = field(default_factory=dict)  # raw [data_service_node], parsed by data_service.config
    router_node: dict = field(default_factory=dict)  # raw [router_node], parsed by client_rpc_router.config
    db_node: dict = field(default_factory=dict)  # raw [db_node], parsed by db.config
    player_locator_node: dict = field(default_factory=dict)  # raw [player_locator_node], parsed by player_locator.config
    player_inbox_node: dict = field(default_factory=dict)  # raw [player_inbox_node], parsed by player_inbox.config
    scene_manager_node: dict = field(default_factory=dict)  # raw [scene_manager_node], parsed by scene_manager.config
    match_node: dict = field(default_factory=dict)  # raw [match_node], parsed by match.config
    content_guard_node: dict = field(default_factory=dict)  # raw [content_guard_node], parsed by content_guard.config
    chat_node: dict = field(default_factory=dict)  # raw [chat_node], parsed by chat.config
    mail_node: dict = field(default_factory=dict)  # raw [mail_node], parsed by mail.config
    rank_node: dict = field(default_factory=dict)  # raw [rank_node], parsed by rank.config
    friend_node: dict = field(default_factory=dict)  # raw [friend_node], parsed by friend.config
    payment_node: dict = field(default_factory=dict)  # raw [payment_node], parsed by payment.config
    trade_node: dict = field(default_factory=dict)  # raw [trade_node], parsed by trade.config
    guild_node: dict = field(default_factory=dict)  # raw [guild_node], parsed by guild.config
    mall_game_node: dict = field(default_factory=dict)  # raw [mall_game_node], parsed by mall_game.config
    gm_admin_node: dict = field(default_factory=dict)  # raw [gm_admin_node], parsed by gm_admin.config
    config_node: dict = field(default_factory=dict)  # raw [config_node], parsed by config_node.node
    satoken_auth_node: dict = field(default_factory=dict)  # raw [satoken_auth_node], parsed by satoken_auth.config

    def __post_init__(self) -> None:
        # topic 的代号与分区数是寻址契约：写错就拒绝启动，不按猜的值起来，否则命令会发进没人读的分区。
        for name in ("kafka_generation", "audit_generation", "kafka_partitions"):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} 必须是正整数，现在是 {value!r}")

    @classmethod
    def load(cls, path: Path | None):
        if path is None:
            return cls()
        with path.open("rb") as config:
            values = tomllib.load(config)
        defaults = cls()
        for role in ("gate", "scene", "battle", "login"):
            if role in values:
                settings = getattr(defaults, role)
                merged = {field.name: getattr(settings, field.name) for field in fields(settings)}
                if values.get("etcd"):
                    merged["node_id"] = 0  # 登记到 etcd 的节点没写节点号就自动占号；本地模式仍用固定号
                values[role] = NodeSettings(**(merged | values[role]))
        for name in ("database", "local_player_store", "anomaly_journal"):
            if name in values and values[name] is not None:
                values[name] = path.parent / values[name]
        return cls(**values)

    def gate_uses_router(self) -> bool:
        mode = os.getenv("GATE_CLIENT_RPC_ROUTER", "").strip().lower()
        return mode in ("1", "true", "on") if mode else bool(self.router)

    def validate(self, role: str) -> None:
        if (self.zone_id < 1 or self.release_track not in ("stable", "canary")
                or self.max_gate_connections < 1 or not 1 <= self.max_battle_connections <= 65535
                or not 0.01 <= self.scene_tick_seconds <= 1):
            raise ValueError("区服或节点公共配置无效")
        if not isinstance(self.cosmetic_gift_send_enabled, bool):  # 写成带引号的 "false" 会被当成开
            raise ValueError("cosmetic_gift_send_enabled 只能是 true 或 false")
        if (not isinstance(self.audit_snapshot_login, bool) or not isinstance(self.audit_snapshot_logout, bool)
                or type(self.audit_snapshot_sample_per_mille) is not int
                or not 0 <= self.audit_snapshot_sample_per_mille <= 1000):
            raise ValueError("audit_snapshot_login / logout 只能是 true 或 false，audit_snapshot_sample_per_mille 要在 0..1000")
        active = ("gate", "scene", "battle") if role == "local" else (role,)
        for name in active:
            node = getattr(self, name)
            if not int(role == "local") <= node.node_id < (1 << (15 if name == "gate" else 17)):
                raise ValueError(f"{name} 节点号无效")
            ports = [node.port, node.grpc_port, node.client_port, node.rpc_port or 0]
            if node.websocket_port is not None:
                ports.append(node.websocket_port)
            if any(not 0 <= port <= 65535 for port in ports):
                raise ValueError(f"{name} 端口无效")
            if role == "local" and not ipaddress.ip_address(node.host).is_loopback:
                raise ValueError("本地开发模式只允许监听回环地址")
            if role != "local" and not node.advertise_host:
                raise ValueError(f"集群模式必须设置 {name}.advertise_host")
        if role != "local" and not self.etcd:
            raise ValueError("集群模式需要 etcd 地址")
        if role != "local" and not self.kafka:
            raise ValueError("集群模式需要 Kafka 地址")
        if role == "gate" and self.gate_uses_router() and not self.router:
            raise ValueError("Gate 路由模式需要客户端 RPC Router 的 gRPC 地址")
        if role == "scene" and not self.player_store:
            raise ValueError("集群 Scene 需要 PlayerStore 的 gRPC 地址")
        if role == "scene" and not all((self.data_service, self.scene_manager, self.redis, self.player_inbox)):
            raise ValueError("集群 Scene 需要 DataService、SceneManager、PlayerInbox 和玩家域 Redis")
        if role in ("scene", "battle") and not self.match:
            raise ValueError(f"集群 {role} 需要 Match 的 gRPC 地址")
        if role == "login" and not all((self.data_service, self.scene_manager, self.player_locator, self.redis)):
            raise ValueError("集群 Login 需要 DataService、SceneManager、PlayerLocator 和玩家域 Redis")


def secret(name: str, *, fallback: bytes = b"") -> bytes:
    value = os.environ.get(name, "").encode() or fallback
    if len(value) < 32:
        raise ValueError(f"{name} 至少需要 32 字节")
    return value
