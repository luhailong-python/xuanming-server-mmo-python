"""scene_manager 服务配置、world.json 加载与启动期参数校验。"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

from ..settings import Settings
from .owner_authority import OwnerAuthorityConfig, parse_sql_backend

SCENE_MANAGER_NODE_TYPE = 25   # common.base.eNodeType.SceneManagerNodeService
SCENE_NODE_TYPE = 3            # common.base.eNodeType.SceneNodeService
GATE_NODE_TYPE = 4             # common.base.eNodeType.GateNodeService

DEFAULT_GRPC_PORT = 60000
DEFAULT_ETCD_LEASE_TTL_SEC = 60
DEFAULT_WORLD_CHANNEL_COUNT = 1
DEFAULT_CHANNEL_MAX_PLAYERS = 2000
DEFAULT_CHANNEL_SWITCH_COOLDOWN_SEC = 10
DEFAULT_CHANNEL_BUSY_PERCENT = 60
DEFAULT_CHANNEL_DIRECTORY_REFRESH_SEC = 2.0
DEFAULT_CHANNEL_DIRECTORY_TTL_ROUNDS = 3
DEFAULT_LEADER_CAMPAIGN_INTERVAL_SEC = 2
DEFAULT_LEADER_LOCK_TTL_SEC = 30
DEFAULT_INSTANCE_IDLE_TIMEOUT_SEC = 300
DEFAULT_MIRROR_IDLE_TIMEOUT_SEC = 30
DEFAULT_INSTANCE_CHECK_INTERVAL_SEC = 30.0
DEFAULT_TEARDOWN_SWEEP_INTERVAL_SEC = 15.0
DEFAULT_TEARDOWN_JOB_LEASE_SEC = 90
DEFAULT_TEARDOWN_SWEEP_BATCH = 100
DEFAULT_DEAD_NODE_SWEEP_INTERVAL_SEC = 5.0
DEFAULT_DEAD_NODE_GIVE_UP_SEC = 600
DEFAULT_LEAVE_RELEASE_WAIT_SEC = 600
DEFAULT_REENTRY_BARRIER_SEC = 20
# 无资格持有者撤销的宽限：下界（不含）= C++ 入场登记截止 15 秒 + 交接冻结硬上限 70 秒，上界（含）只防配错。
DEFAULT_UNQUALIFIED_HOLDER_REVOKE_GRACE_SEC = 120
MIN_UNQUALIFIED_HOLDER_REVOKE_GRACE_SEC = 85
MAX_UNQUALIFIED_HOLDER_REVOKE_GRACE_SEC = 600
DEFAULT_HOME_ZONE_TIMEOUT_SEC = 1.5
DEFAULT_ROLE_DIRECTORY_TIMEOUT_SEC = 1.5
DEFAULT_SCENE_NODE_RPC_TIMEOUT_SEC = 5.0
DEFAULT_KAFKA_WRITE_TIMEOUT_SEC = 5.0
DEFAULT_NODE_SYNC_INTERVAL_SEC = 5.0
DEFAULT_MEMBER_RECONCILE_INTERVAL_SEC = 10.0
DEFAULT_MEMBER_RECONCILE_MEMBERS_PER_ROUND = 2000
DEFAULT_MEMBER_RECONCILE_SCANS_PER_ROUND = 512
DEFAULT_WORLD_CHANNEL_SOFT_FILL = 200
DEFAULT_WORLD_AUTOSCALE_INTERVAL_SEC = 30.0
DEFAULT_WORLD_AUTOSCALE_COOLDOWN_SEC = 120
DEFAULT_WORLD_AUTOSCALE_DRAIN_TTL_SEC = 300

HANDOFF_TTL_SEC = 300
REDIRECT_TOKEN_TTL_SEC = 300
ENTER_SCENE_DEDUPE_TTL_SEC = 60
SCENE_REGISTRATION_RECORD_TTL_SEC = 600
WORLD_INIT_LOCK_TTL_SEC = 60
NODE_HOLDER_TTL_SEC = 24 * 3600
MEMBER_SCAN_COUNT = 64  # 一条 SSCAN 的 COUNT，也是一次读 location 的批量

ROLE_DIRECTORY_SECRET_ENV = "MMORPG_ACCOUNT_DIRECTORY_SECRET_SCENE_MANAGER"
GATE_TOKEN_SECRET_ENV = "GATE_TOKEN_SECRET"

DEFAULT_WORLD_JSON_PATH = Path(__file__).resolve().parent.parent / "data" / "tables" / "world.json"


_WORLD_MAINTENANCE_FIELDS = (
    "member_reconcile_interval_sec", "member_reconcile_members_per_round", "member_reconcile_scans_per_round",
    "world_channel_soft_fill", "max_rebalance_migrations_per_round", "cleanup_orphan_channels",
    "world_autoscale_enabled", "world_autoscale_interval_sec", "world_autoscale_scale_out_players",
    "world_autoscale_scale_in_players", "world_autoscale_min_channels", "world_autoscale_max_channels",
    "world_autoscale_cooldown_sec", "world_autoscale_drain_ttl_sec",
)


def parse_release_track(raw: str) -> str | None:
    """严格解析发布轨道：仅接受空串/stable/canary。"""
    if raw in ("", "stable"):
        return "stable"
    if raw == "canary":
        return "canary"
    return None


def load_world_conf_ids(path: Path | None = None) -> tuple[int, ...]:
    """从 world.json 读取大世界地图 scene_id 列表（保持表序，去重且忽略非正数）。"""
    target = DEFAULT_WORLD_JSON_PATH if path is None else path
    if not target.exists():
        return ()
    with target.open("r", encoding="utf-8") as fh:
        payload = json.load(fh)
    rows = payload.get("data", []) if isinstance(payload, dict) else []
    seen: set[int] = set()
    ordered: list[int] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        conf_id = int(row.get("scene_id") or row.get("id") or 0)
        if conf_id > 0 and conf_id not in seen:
            seen.add(conf_id)
            ordered.append(conf_id)
    return tuple(ordered)


@dataclass(frozen=True, slots=True)
class SceneManagerConfig:
    """scene_manager 进程配置，字段语义与 Go config.Config 对齐。"""

    node_id: int = 0  # 0 = 登记到 etcd 时自动占号
    host: str = "0.0.0.0"
    grpc_port: int = DEFAULT_GRPC_PORT
    advertise_host: str = "127.0.0.1"
    zone_id: int = 1
    physical_region: int = 1
    release_track: str = "stable"
    etcd_lease_ttl_sec: int = DEFAULT_ETCD_LEASE_TTL_SEC
    world_channel_count: int = DEFAULT_WORLD_CHANNEL_COUNT
    world_channel_count_by_conf_id: dict[int, int] = field(default_factory=dict)
    strict_node_type_separation: bool = True
    allow_unsafe_cross_node_handoff: bool = False
    allow_gate_zone_as_home_zone: bool = False
    home_zone_lookup_timeout_sec: float = DEFAULT_HOME_ZONE_TIMEOUT_SEC
    role_directory_timeout_sec: float = DEFAULT_ROLE_DIRECTORY_TIMEOUT_SEC
    scene_node_rpc_timeout_sec: float = DEFAULT_SCENE_NODE_RPC_TIMEOUT_SEC
    kafka_write_timeout_sec: float = DEFAULT_KAFKA_WRITE_TIMEOUT_SEC
    node_sync_interval_sec: float = DEFAULT_NODE_SYNC_INTERVAL_SEC
    mirror_source_node_load_cap: int = 0
    mirror_dedup_by_source: bool = False
    gate_token_secret: bytes = b""
    require_client_endpoint: bool = False
    channel_switch_disabled: bool = False
    channel_switch_cooldown_sec: int = DEFAULT_CHANNEL_SWITCH_COOLDOWN_SEC
    channel_max_players: int = DEFAULT_CHANNEL_MAX_PLAYERS
    channel_busy_percent: int = DEFAULT_CHANNEL_BUSY_PERCENT
    channel_directory_refresh_sec: float = DEFAULT_CHANNEL_DIRECTORY_REFRESH_SEC
    channel_directory_ttl_rounds: int = DEFAULT_CHANNEL_DIRECTORY_TTL_ROUNDS
    leader_campaign_interval_sec: int = DEFAULT_LEADER_CAMPAIGN_INTERVAL_SEC
    leader_lock_ttl_sec: int = DEFAULT_LEADER_LOCK_TTL_SEC
    # 金丝雀副本必须设 false：它只接 RPC 流量，新版本的编排逻辑不能作用于整个 zone。同一 zone 全设 false 则无人编排。
    leader_eligible: bool = True
    instance_idle_timeout_sec: int = DEFAULT_INSTANCE_IDLE_TIMEOUT_SEC
    mirror_idle_timeout_sec: int = DEFAULT_MIRROR_IDLE_TIMEOUT_SEC
    instance_check_interval_sec: float = DEFAULT_INSTANCE_CHECK_INTERVAL_SEC
    teardown_sweep_interval_sec: float = DEFAULT_TEARDOWN_SWEEP_INTERVAL_SEC
    teardown_job_lease_sec: int = DEFAULT_TEARDOWN_JOB_LEASE_SEC
    teardown_sweep_batch: int = DEFAULT_TEARDOWN_SWEEP_BATCH
    dead_node_sweep_interval_sec: float = DEFAULT_DEAD_NODE_SWEEP_INTERVAL_SEC
    dead_node_give_up_sec: int = DEFAULT_DEAD_NODE_GIVE_UP_SEC
    enable_dead_holder_release: bool = True
    leave_holder_release_wait_sec: int = DEFAULT_LEAVE_RELEASE_WAIT_SEC
    reentry_barrier_sec: int = DEFAULT_REENTRY_BARRIER_SEC
    unqualified_holder_revoke_grace_sec: int = 0
    # 成员集合对账：每轮最多读多少名成员的 location、最多发多少条 SSCAN；间隔 <= 0 不对账。
    member_reconcile_interval_sec: float = DEFAULT_MEMBER_RECONCILE_INTERVAL_SEC
    member_reconcile_members_per_round: int = DEFAULT_MEMBER_RECONCILE_MEMBERS_PER_ROUND
    member_reconcile_scans_per_round: int = DEFAULT_MEMBER_RECONCILE_SCANS_PER_ROUND
    # 自动选线先把人凑到一起：按线号取第一条不到这个人数的，全都到了才取最空的。0 = 只取最空的（压测用）。
    world_channel_soft_fill: int = DEFAULT_WORLD_CHANNEL_SOFT_FILL
    # 每轮最多迁多少条世界频道；0 = 不主动迁（计划下线的节点照迁）。
    max_rebalance_migrations_per_round: int = 10
    # 只有 World 表不同的几个版本共用一套控制 Redis 时才关：关掉后，已下架地图的频道没人清。
    cleanup_orphan_channels: bool = True
    # 世界频道按人数自动扩缩，缺省关，与 Go 一致。
    world_autoscale_enabled: bool = False
    world_autoscale_interval_sec: float = DEFAULT_WORLD_AUTOSCALE_INTERVAL_SEC
    world_autoscale_scale_out_players: int = 2000
    world_autoscale_scale_in_players: int = 100
    world_autoscale_min_channels: int = 1
    world_autoscale_max_channels: int = 16
    world_autoscale_cooldown_sec: int = DEFAULT_WORLD_AUTOSCALE_COOLDOWN_SEC
    world_autoscale_drain_ttl_sec: int = DEFAULT_WORLD_AUTOSCALE_DRAIN_TTL_SEC
    world_table_path: Path = DEFAULT_WORLD_JSON_PATH
    world_conf_ids: tuple[int, ...] = ()
    owner_authority: OwnerAuthorityConfig = OwnerAuthorityConfig()

    def effective_world_conf_ids(self) -> tuple[int, ...]:
        if self.world_conf_ids:
            return self.world_conf_ids
        return load_world_conf_ids(self.world_table_path)

    def channel_count_for(self, conf_id: int) -> int:
        override = self.world_channel_count_by_conf_id.get(conf_id, 0)
        if override > 0:
            return override
        return max(1, self.world_channel_count)

    def effective_channel_switch_cooldown_sec(self) -> int:
        if self.channel_switch_cooldown_sec < 0:
            return 0
        if self.channel_switch_cooldown_sec == 0:
            return DEFAULT_CHANNEL_SWITCH_COOLDOWN_SEC
        return min(self.channel_switch_cooldown_sec, 86400)

    def effective_channel_max_players(self) -> int:
        if self.channel_max_players <= 0:
            return DEFAULT_CHANNEL_MAX_PLAYERS
        return min(self.channel_max_players, 0xFFFFFFFF)

    def effective_channel_busy_percent(self) -> int:
        if self.channel_busy_percent == 0:
            return DEFAULT_CHANNEL_BUSY_PERCENT
        if self.channel_busy_percent < 1:
            return 1
        return min(self.channel_busy_percent, 100)

    def effective_channel_directory_refresh_sec(self) -> float:
        if self.channel_directory_refresh_sec < 0:
            return 0.0
        if self.channel_directory_refresh_sec == 0:
            return DEFAULT_CHANNEL_DIRECTORY_REFRESH_SEC
        return min(float(self.channel_directory_refresh_sec), 86400.0)

    def effective_channel_directory_ttl_sec(self) -> int:
        refresh = self.effective_channel_directory_refresh_sec()
        if refresh <= 0:
            return 0
        rounds = max(1, int(self.channel_directory_ttl_rounds))
        campaign = max(0, int(self.leader_campaign_interval_sec))
        return max(1, int(refresh * rounds) + campaign)

    def effective_mirror_idle_timeout_sec(self) -> int:
        if self.mirror_idle_timeout_sec > 0:
            return self.mirror_idle_timeout_sec
        return self.instance_idle_timeout_sec

    def effective_leave_release_wait_sec(self) -> int:
        return self.leave_holder_release_wait_sec if self.leave_holder_release_wait_sec > 0 else DEFAULT_LEAVE_RELEASE_WAIT_SEC

    def effective_leader_lock_ttl_sec(self) -> int:
        return self.leader_lock_ttl_sec if self.leader_lock_ttl_sec > 0 else DEFAULT_LEADER_LOCK_TTL_SEC

    def effective_unqualified_holder_revoke_grace_sec(self) -> int:
        return self.unqualified_holder_revoke_grace_sec or DEFAULT_UNQUALIFIED_HOLDER_REVOKE_GRACE_SEC

    def validate(self) -> None:
        if not 0 <= self.node_id < (1 << 17):
            raise ValueError(f"scene_manager node_id 无效: {self.node_id}")
        if not 0 <= self.grpc_port <= 65535:
            raise ValueError(f"scene_manager grpc_port 无效: {self.grpc_port}")
        if self.zone_id < 1:
            raise ValueError(f"scene_manager zone_id 必须 >= 1: {self.zone_id}")
        if parse_release_track(self.release_track) is None:
            raise ValueError(f"scene_manager release_track 无效: {self.release_track!r}")
        if self.etcd_lease_ttl_sec <= 0:
            raise ValueError("scene_manager etcd_lease_ttl_sec 必须 > 0")
        if self.world_channel_count < 1:
            raise ValueError("scene_manager world_channel_count 必须 >= 1")
        if self.home_zone_lookup_timeout_sec <= 0 or self.role_directory_timeout_sec <= 0:
            raise ValueError("scene_manager DataService 超时配置必须 > 0")
        if self.scene_node_rpc_timeout_sec <= 0 or self.kafka_write_timeout_sec <= 0:
            raise ValueError("scene_manager 下游 RPC/Kafka 超时配置必须 > 0")
        if self.reentry_barrier_sec < 0:
            raise ValueError("scene_manager reentry_barrier_sec 不能为负数")
        if self.member_reconcile_members_per_round < 1 or self.member_reconcile_scans_per_round < 1:
            raise ValueError("scene_manager member_reconcile_*_per_round 必须 >= 1")
        if self.world_channel_soft_fill < 0 or self.max_rebalance_migrations_per_round < 0:
            raise ValueError("scene_manager world_channel_soft_fill 与 max_rebalance_migrations_per_round 不能为负数")
        if self.world_autoscale_enabled:
            scale_in, scale_out = self.world_autoscale_scale_in_players, self.world_autoscale_scale_out_players
            minimum, maximum = self.world_autoscale_min_channels, self.world_autoscale_max_channels
            if (min(self.world_autoscale_interval_sec, self.world_autoscale_cooldown_sec, self.world_autoscale_drain_ttl_sec) <= 0
                    or scale_out < 1 or not 1 <= minimum or maximum and maximum < minimum):
                raise ValueError("scene_manager world_autoscale_* 配置无效（最少 1 个频道；上限 0 = 不限）")
            # 凑人的软上限要离两条线都远：太低刚凑起来的线就被缩掉，太高还没凑满就触发扩容，来回抖。
            if self.world_channel_soft_fill and not 2 * scale_in <= self.world_channel_soft_fill < scale_out:
                raise ValueError(
                    "scene_manager world_channel_soft_fill 必须 >= 2 倍缩容线且 < 扩容线："
                    f"{self.world_channel_soft_fill}（缩容 {scale_in}，扩容 {scale_out}）"
                )
        grace = self.unqualified_holder_revoke_grace_sec
        if grace != 0 and not MIN_UNQUALIFIED_HOLDER_REVOKE_GRACE_SEC < grace <= MAX_UNQUALIFIED_HOLDER_REVOKE_GRACE_SEC:
            raise ValueError(
                f"scene_manager unqualified_holder_revoke_grace_sec 必须在 ({MIN_UNQUALIFIED_HOLDER_REVOKE_GRACE_SEC}, "
                f"{MAX_UNQUALIFIED_HOLDER_REVOKE_GRACE_SEC}] 内（0 = 缺省 {DEFAULT_UNQUALIFIED_HOLDER_REVOKE_GRACE_SEC}）: {grace}"
            )
        if self.owner_authority.enabled():
            if self.owner_authority.mode not in ("", "shadow", "enforce"):
                raise ValueError(
                    f"scene_manager owner_authority.mode 无效: {self.owner_authority.mode!r}"
                )
            parse_sql_backend(self.owner_authority.backend)
            if self.owner_authority.skew_margin_ms < 0:
                raise ValueError("scene_manager owner_authority.skew_margin_ms 不能为负数")

    @classmethod
    def from_settings(cls, settings: Settings) -> "SceneManagerConfig":
        raw = dict(getattr(settings, "scene_manager_node", {}) or {})
        env_track = os.environ.get("MMORPG_RELEASE_TRACK")
        track_raw = env_track if env_track is not None else raw.get("release_track", settings.release_track)
        parsed_track = parse_release_track(track_raw)
        if parsed_track is None:
            raise ValueError(f"scene_manager release_track 无效: {track_raw!r}")
        advertise = os.environ.get("POD_IP") or raw.get("advertise_host") or raw.get("host") or "127.0.0.1"
        if advertise in ("0.0.0.0", "::"):
            advertise = "127.0.0.1"

        raw_overrides = raw.get("world_channel_count_by_conf_id") or {}
        overrides = {int(k): int(v) for k, v in raw_overrides.items()}

        gate_secret_env = str(raw.get("gate_token_secret_env") or GATE_TOKEN_SECRET_ENV)
        gate_secret_raw = os.environ.get(gate_secret_env) or str(raw.get("gate_token_secret") or "")

        raw_oa = raw.get("owner_authority") or {}
        owner_authority_cfg = OwnerAuthorityConfig(
            mode=str(raw_oa.get("mode", "")),
            dsn=str(raw_oa.get("dsn", "")),
            dsn_env=str(raw_oa.get("dsn_env", "")),
            database=str(raw_oa.get("database", "")),
            backend=str(raw_oa.get("backend", "")),
            max_open_conns=int(raw_oa.get("max_open_conns", 0)),
            skew_margin_ms=int(raw_oa.get("skew_margin_ms", 0)),
        )
        world_path = Path(raw["world_table_path"]) if raw.get("world_table_path") else DEFAULT_WORLD_JSON_PATH
        cfg = cls(
            node_id=int(raw.get("node_id", 0)),
            host=str(raw.get("host", "0.0.0.0")),
            grpc_port=int(raw.get("grpc_port", DEFAULT_GRPC_PORT)),
            advertise_host=str(advertise),
            zone_id=int(raw.get("zone_id", settings.zone_id)),
            physical_region=int(raw.get("physical_region", settings.physical_region)),
            release_track=parsed_track,
            etcd_lease_ttl_sec=int(raw.get("etcd_lease_ttl_sec", raw.get("lease_ttl_sec", DEFAULT_ETCD_LEASE_TTL_SEC))),
            world_channel_count=int(raw.get("world_channel_count", DEFAULT_WORLD_CHANNEL_COUNT)),
            world_channel_count_by_conf_id=overrides,
            strict_node_type_separation=bool(raw.get("strict_node_type_separation", True)),
            allow_unsafe_cross_node_handoff=bool(raw.get("allow_unsafe_cross_node_handoff", False)),
            allow_gate_zone_as_home_zone=bool(raw.get("allow_gate_zone_as_home_zone", False)),
            home_zone_lookup_timeout_sec=float(raw.get("home_zone_lookup_timeout_sec", DEFAULT_HOME_ZONE_TIMEOUT_SEC)),
            role_directory_timeout_sec=float(raw.get("role_directory_timeout_sec", DEFAULT_ROLE_DIRECTORY_TIMEOUT_SEC)),
            scene_node_rpc_timeout_sec=float(raw.get("scene_node_rpc_timeout_sec", DEFAULT_SCENE_NODE_RPC_TIMEOUT_SEC)),
            kafka_write_timeout_sec=float(raw.get("kafka_write_timeout_sec", DEFAULT_KAFKA_WRITE_TIMEOUT_SEC)),
            node_sync_interval_sec=float(raw.get("node_sync_interval_sec", DEFAULT_NODE_SYNC_INTERVAL_SEC)),
            mirror_source_node_load_cap=int(raw.get("mirror_source_node_load_cap", 0)),
            mirror_dedup_by_source=bool(raw.get("mirror_dedup_by_source", False)),
            gate_token_secret=gate_secret_raw.encode("utf-8"),
            require_client_endpoint=bool(raw.get("require_client_endpoint", False)),
            channel_switch_disabled=bool(raw.get("channel_switch_disabled", False)),
            channel_switch_cooldown_sec=int(raw.get("channel_switch_cooldown_sec", DEFAULT_CHANNEL_SWITCH_COOLDOWN_SEC)),
            channel_max_players=int(raw.get("channel_max_players", DEFAULT_CHANNEL_MAX_PLAYERS)),
            channel_busy_percent=int(raw.get("channel_busy_percent", DEFAULT_CHANNEL_BUSY_PERCENT)),
            channel_directory_refresh_sec=float(raw.get("channel_directory_refresh_sec", DEFAULT_CHANNEL_DIRECTORY_REFRESH_SEC)),
            instance_idle_timeout_sec=int(raw.get("instance_idle_timeout_sec", DEFAULT_INSTANCE_IDLE_TIMEOUT_SEC)),
            mirror_idle_timeout_sec=int(raw.get("mirror_idle_timeout_sec", DEFAULT_MIRROR_IDLE_TIMEOUT_SEC)),
            instance_check_interval_sec=float(raw.get("instance_check_interval_sec", DEFAULT_INSTANCE_CHECK_INTERVAL_SEC)),
            teardown_sweep_interval_sec=float(raw.get("teardown_sweep_interval_sec", DEFAULT_TEARDOWN_SWEEP_INTERVAL_SEC)),
            teardown_job_lease_sec=int(raw.get("teardown_job_lease_sec", DEFAULT_TEARDOWN_JOB_LEASE_SEC)),
            teardown_sweep_batch=int(raw.get("teardown_sweep_batch", DEFAULT_TEARDOWN_SWEEP_BATCH)),
            dead_node_sweep_interval_sec=float(raw.get("dead_node_sweep_interval_sec", DEFAULT_DEAD_NODE_SWEEP_INTERVAL_SEC)),
            dead_node_give_up_sec=int(raw.get("dead_node_give_up_sec", DEFAULT_DEAD_NODE_GIVE_UP_SEC)),
            enable_dead_holder_release=bool(raw.get("enable_dead_holder_release", True)),
            leave_holder_release_wait_sec=int(raw.get("leave_holder_release_wait_sec", DEFAULT_LEAVE_RELEASE_WAIT_SEC)),
            reentry_barrier_sec=int(raw.get("reentry_barrier_sec", DEFAULT_REENTRY_BARRIER_SEC)),
            unqualified_holder_revoke_grace_sec=int(raw.get("unqualified_holder_revoke_grace_sec", 0)),
            leader_lock_ttl_sec=int(raw.get("leader_lock_ttl_sec", DEFAULT_LEADER_LOCK_TTL_SEC)),
            leader_eligible=bool(raw.get("leader_eligible", True)),
            **{name: raw[name] for name in _WORLD_MAINTENANCE_FIELDS if name in raw},
            world_table_path=world_path,
            owner_authority=owner_authority_cfg,
        )
        cfg.validate()
        return cfg
