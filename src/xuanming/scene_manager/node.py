"""scene_manager 节点生命周期：配置校验 -> 两域 Redis/DataService/Kafka/etcd 连接 -> 世界初始化 -> gRPC 服务 -> 优雅下线。"""

from __future__ import annotations

import asyncio
import logging
import signal
import socket
import time
import uuid
from contextlib import AsyncExitStack, asynccontextmanager
from urllib.parse import unquote, urlsplit

import aiomysql

from .. import portal_sql
from ..cluster import EtcdDirectory
from ..grpc_runtime import GrpcClient, serve_grpc
from ..kill_switch import EtcdKillSwitch, KillSwitch
from ..ops.schemamigrate import SchemaNotReadyError, parse_schema_sql, read_drift
from ..protocol import Protocol
from ..settings import Settings, secret as require_secret
from .channel_directory import WorldChannelDirectoryPublisher
from .config import (
    ROLE_DIRECTORY_SECRET_ENV,
    SCENE_MANAGER_NODE_TYPE,
    SceneManagerConfig,
)
from .dead_holder import DeadHolderReleaser
from .errors import FAULT_ERROR_CODES
from .keys import leader_lock_key
from .leader import LeaderCandidacy, LeaderElector
from .member_reconcile import SceneMemberReconciler
from .metrics import SceneManagerMetrics
from .node_holder import publish_node_holders
from .owner_authority import DDL_MYSQL, DDL_TIDB, OwnerAuthorityConfig, SqlOwnerAuthorityStore, parse_sql_backend
from .service import (
    EtcdNodeRegistry,
    GrpcDataServiceClient,
    GrpcSceneNodeClient,
    KafkaCommandPublisher,
    SceneManagerService,
)
from .store import (
    RedisPlayerPlacementStore,
    RedisSceneControlStore,
    SceneIdGenerator,
    open_redis,
)
from .sweepers import DeadNodeSweeper, IdleInstanceSweeper, TeardownJobSweeper
from .world_channels import WorldChannelKeeper

logger = logging.getLogger(__name__)

# 在册节点没变时，领导者隔多久再把本 zone 的世界频道补一遍（自愈：频道登记丢了、节点上的实体没了）。
WORLD_INIT_INTERVAL_SEC = 300.0


def _parse_mysql_dsn(dsn: str) -> dict:
    try:
        url = urlsplit(dsn)
        if url.scheme == "mysql" and url.hostname and url.username and url.path[1:]:
            return dict(
                host=url.hostname, port=url.port or 3306, user=unquote(url.username),
                password=unquote(url.password or ""), db=url.path[1:],
            )
    except ValueError:
        pass  # 原文里有口令，标准库的报错会带出其中一段
    raise ValueError("owner_authority dsn must look like mysql://user:password@host:port/database")


@asynccontextmanager
async def open_owner_authority(config: OwnerAuthorityConfig):
    """配了归属权威库就连上它（影子双写，只记分歧），没配给 None。表由运维重放那份 DDL，这里只核对，对不上不启动。"""
    dsn = config.resolve_dsn()
    if not dsn:
        yield None
        return
    target = _parse_mysql_dsn(dsn)
    if config.database and target["db"] != config.database:
        raise ValueError(f"owner_authority dsn must point at database {config.database}")
    ddl = DDL_TIDB if parse_sql_backend(config.backend) == "tidb" else DDL_MYSQL
    async with aiomysql.create_pool(
        **target, maxsize=config.max_open_conns or 16, connect_timeout=3, autocommit=True, charset="utf8mb4",
        init_command=f"SET SESSION transaction_isolation='READ-COMMITTED', {portal_sql.STRICT_MODE}",
    ) as pool:
        portal_sql.track_pool("owner_authority", pool)
        async with asyncio.timeout(5), pool.acquire() as conn, conn.cursor() as cur:
            problems = (await read_drift(cur, parse_schema_sql(ddl, db_name="owner_authority").tables)).problems
        if problems:
            raise SchemaNotReadyError(
                f"owner_authority tables differ from DDL_TIDB / DDL_MYSQL in scene_manager/owner_authority.py: {'; '.join(problems)}"
            )
        yield SqlOwnerAuthorityStore(pool, skew_margin_ms=config.skew_margin_ms)


async def _close_redis(client) -> None:
    close = getattr(client, "aclose", None) or getattr(client, "close", None)
    if close is not None:
        result = close()
        if asyncio.iscoroutine(result):
            await result


async def _cancel_task(task: asyncio.Task) -> None:
    if not task.done():
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def _start_periodic_task(stack: AsyncExitStack, coro, *, name: str) -> asyncio.Task:
    task = asyncio.create_task(coro, name=name)
    stack.push_async_callback(_cancel_task, task)
    return task


async def _wait_any(*events: asyncio.Event, timeout_sec: float) -> None:
    waiters = [asyncio.create_task(event.wait()) for event in events]
    try:
        await asyncio.wait(waiters, timeout=timeout_sec, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for waiter in waiters:
            waiter.cancel()
        await asyncio.gather(*waiters, return_exceptions=True)


async def _node_sync_loop(
    registry: EtcdNodeRegistry,
    service: SceneManagerService,
    interval_sec: float,
    stop: asyncio.Event,
) -> None:
    """每个副本都周期刷新本 zone 的注册表镜像；写负载集、登记死节点、补建世界频道只由领导者做。

    世界频道在刚当选、被请求重同步、在册节点变了（新进程要重新建出它名下的频道），或满一个 WORLD_INIT_INTERVAL_SEC 时补建、
    迁移并清孤儿；变化之后等再入屏障过了还要再来一轮，死节点名下的频道那时才搬得动。计划下线的节点等不起，每轮都迁它名下的频道。

    shortcut: 只轮询、不订阅注册表，看到节点上下线最多晚一个 ``interval_sec``（缺省 5 秒）；计划下线头几秒疏散出来的玩家会先去同图的
    别的频道。要做到同一条频道无缝接住，再像 Go 那样订阅注册表。
    """
    channels = WorldChannelKeeper(service)
    zone_id = service.config.zone_id
    initialized_for: list[tuple[str, str]] | None = None  # 上次补建成功时在册的节点；None = 该补建了
    next_init_at = 0.0
    while not stop.is_set():
        if registry.resync_requested.is_set():
            initialized_for = None
        registry.resync_requested.clear()
        try:
            leading = service.is_leader()
            baseline = [node_id for node_id, _ in await service.control_store.get_node_load_pairs(zone_id)] if leading else ()
            nodes = await registry.sync_zone(baseline)
            if leading and service.is_leader():
                await service.sync_nodes_to_control_store()
                await publish_node_holders(service, registry)
                registered = sorted((str(node.node_id), node.node_uuid) for node in nodes)
                changed = registered != initialized_for
                if changed or time.monotonic() >= next_init_at:
                    await service.init_world_scenes(zone_id, wait_for_lock=False)
                    await channels.rebalance()
                    if service.config.cleanup_orphan_channels:
                        await channels.cleanup_orphans()
                    settled_sec = service.config.reentry_barrier_sec + 2 * interval_sec
                    next_init_at = time.monotonic() + (settled_sec if changed else WORLD_INIT_INTERVAL_SEC)
                    initialized_for = registered
                elif any(registry.is_node_draining(zone_id, str(node.node_id)) for node in nodes):
                    await channels.rebalance(draining_only=True)
            else:
                initialized_for = None
        except Exception as exc:
            # 镜像停在上一次成功的那一刻；连续读不到超过上限时，参选资格会让本副本让位（leader.py LeaderCandidacy）。
            logger.warning("scene_manager periodic node sync failed zone=%d error=%r", zone_id, exc)
        await _wait_any(stop, registry.resync_requested, timeout_sec=interval_sec)


async def _every(stop: asyncio.Event, interval_sec: float, step, name: str) -> None:
    """每隔一段时间做一次 ``step``；失败只记日志，下一拍再来。"""
    while True:
        await _wait_any(stop, timeout_sec=interval_sec)
        if stop.is_set():
            return
        try:
            await step()
        except Exception as exc:
            logger.error("%s round failed: %r", name, exc)


def _start_leader_election(
    stack: AsyncExitStack, cfg: SceneManagerConfig, control_redis, registry: EtcdNodeRegistry, service: SceneManagerService,
    metrics: SceneManagerMetrics,
) -> None:
    """装上选主并开始参选。退出时先停选主、按属主校验放掉锁，再轮到更早入栈的 Redis 连接关闭。"""
    def on_state_change(leading: bool) -> None:
        metrics.set("is_leader", int(leading))
        registry.request_resync()  # 把跟随期间没做的一次补齐：负载集、死节点收尾、世界频道

    elector = LeaderElector(
        control_redis,
        leader_lock_key(cfg.zone_id),
        ttl_sec=cfg.effective_leader_lock_ttl_sec(),
        elector_id=socket.gethostname(),
        on_state_change=on_state_change,
    )
    service.leader = elector
    metrics.set("is_leader", 0)
    if not cfg.leader_eligible:
        logger.info("scene_manager replica is not leader eligible: data plane only zone=%d", cfg.zone_id)
        return
    candidacy = LeaderCandidacy(elector, registry.probe, cfg.zone_id, metrics)
    _start_periodic_task(stack, candidacy.run(), name="scene-manager-leader-candidacy")


async def run(settings: Settings) -> None:
    cfg = SceneManagerConfig.from_settings(settings)
    if not settings.etcd:
        raise ValueError("scene_manager 需要配置 etcd 地址")
    if not settings.redis:
        raise ValueError("scene_manager 需要配置玩家域 Redis 地址")
    control_redis_url = settings.scene_control_redis or settings.redis
    if settings.redis_cluster and not settings.scene_control_redis:
        raise ValueError("Redis Cluster 模式下 scene_manager 必须分别配置 scene_control_redis 与 redis（玩家域）")
    if not settings.data_service:
        raise ValueError("scene_manager 需要配置 DataService 地址")
    role_secret = require_secret(ROLE_DIRECTORY_SECRET_ENV)

    protocol = Protocol()
    node_uuid = str(uuid.uuid4())
    info = protocol.message(
        "NodeInfo",
        node_id=cfg.node_id,
        node_type=SCENE_MANAGER_NODE_TYPE,
        zone_id=cfg.zone_id,
        launch_time=int(time.time()),
        node_uuid=node_uuid,
        physical_region=cfg.physical_region,
        release_track=cfg.release_track,
        protocol_type=1,
    )
    kill_switch = KillSwitch(protocol, info)

    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    previous = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, lambda *_: loop.call_soon_threadsafe(stop.set))
    try:
        async with AsyncExitStack() as stack:
            # 严格两域分离：控制域与玩家域各自持有独立 Redis 客户端
            control_redis = open_redis(control_redis_url, cluster=settings.redis_cluster)
            stack.push_async_callback(_close_redis, control_redis)
            await control_redis.ping()
            control_store = RedisSceneControlStore(control_redis)

            player_redis = open_redis(settings.redis, cluster=settings.redis_cluster)
            stack.push_async_callback(_close_redis, player_redis)
            await player_redis.ping()
            player_store = RedisPlayerPlacementStore(player_redis)

            data_grpc = GrpcClient(settings.data_service, timeout=max(cfg.role_directory_timeout_sec, cfg.home_zone_lookup_timeout_sec))
            stack.push_async_callback(data_grpc.close)
            data_service = GrpcDataServiceClient(
                protocol,
                data_grpc,
                role_secret,
                role_timeout_sec=cfg.role_directory_timeout_sec,
                home_zone_timeout_sec=cfg.home_zone_lookup_timeout_sec,
            )

            publisher = None
            if settings.kafka:
                publisher = KafkaCommandPublisher(
                    settings.kafka,
                    partitions=settings.kafka_partitions,
                    generation=settings.kafka_generation,
                    write_timeout_sec=cfg.kafka_write_timeout_sec,
                )
                await publisher.start()
                stack.push_async_callback(publisher.close)

            etcd_ks = EtcdKillSwitch(protocol, settings.etcd, kill_switch)
            etcd_ks.start()
            stack.push_async_callback(etcd_ks.close)

            directory = EtcdDirectory(protocol, settings.etcd, ttl=cfg.etcd_lease_ttl_sec)
            stack.push_async_callback(directory.close)
            await directory.claim_node_id(info)  # 场景号里带着节点号，占到才能发
            metrics = SceneManagerMetrics()
            registry = EtcdNodeRegistry(directory, own_zone_id=cfg.zone_id, metrics=metrics)

            scene_node_client = GrpcSceneNodeClient(
                protocol,
                registry,
                own_zone_id=cfg.zone_id,
                timeout_sec=cfg.scene_node_rpc_timeout_sec,
            )
            stack.push_async_callback(scene_node_client.close)

            dead_holder_releaser = (
                DeadHolderReleaser(
                    data_service, registry, player_store,
                    elsewhere_grace_sec=cfg.effective_unqualified_holder_revoke_grace_sec(), metrics=metrics,
                )
                if cfg.enable_dead_holder_release
                else None
            )

            service = SceneManagerService(
                protocol,
                cfg,
                control_store=control_store,
                player_store=player_store,
                data_service=data_service,
                scene_nodes=scene_node_client,
                node_registry=registry,
                publisher=publisher,
                dead_holder_releaser=dead_holder_releaser,
                owner_authority=await stack.enter_async_context(open_owner_authority(cfg.owner_authority)),
                metrics=metrics,
                id_gen=SceneIdGenerator(info.node_id),
            )
            stack.push_async_callback(service.close)

            # 先有镜像再接请求；负载集与世界频道由当选的副本在同步循环里补，之前到的进场请求按需建频道。
            await registry.sync_zone()
            _start_leader_election(stack, cfg, control_redis, registry, service, metrics)
            _start_periodic_task(
                stack,
                _node_sync_loop(registry, service, cfg.node_sync_interval_sec, stop),
                name="scene-manager-node-sync",
            )
            if cfg.effective_channel_directory_refresh_sec() > 0:
                channel_publisher = WorldChannelDirectoryPublisher(
                    protocol, cfg, control_store=control_store, node_registry=registry, is_leader=service.is_leader,
                )
                _start_periodic_task(stack, channel_publisher.run(stop), name="scene-manager-channel-directory")
            if cfg.instance_idle_timeout_sec > 0 or cfg.effective_mirror_idle_timeout_sec() > 0:
                idle_sweeper = IdleInstanceSweeper(service)
                _start_periodic_task(stack, idle_sweeper.run(stop), name="scene-manager-idle-sweeper")
            if cfg.teardown_sweep_interval_sec > 0:
                teardown_sweeper = TeardownJobSweeper(service)
                _start_periodic_task(stack, teardown_sweeper.run(stop), name="scene-manager-teardown-sweeper")
            if cfg.dead_node_sweep_interval_sec > 0:
                dead_node_sweeper = DeadNodeSweeper(service)
                _start_periodic_task(stack, dead_node_sweeper.run(stop), name="scene-manager-dead-node-sweeper")
            loops = [("scene-manager-member-reconcile", cfg.member_reconcile_interval_sec, SceneMemberReconciler(service).run_round)]
            if cfg.world_autoscale_enabled:
                loops.append(("scene-manager-world-autoscale", cfg.world_autoscale_interval_sec, WorldChannelKeeper(service).autoscale))
            for name, interval_sec, step in loops:
                if interval_sec > 0:
                    _start_periodic_task(stack, _every(stop, interval_sec, step, name), name=name)

            server, port = await serve_grpc(
                protocol,
                f"{cfg.host}:{cfg.grpc_port}",
                service.services(),
                kill_switch=kill_switch,
                pass_context=True,
                error_code_faults=FAULT_ERROR_CODES,
            )
            stack.push_async_callback(server.stop, max(3.0, cfg.scene_node_rpc_timeout_sec))
            stack.push_async_callback(directory.withdraw)  # 停机先撤登记，再停 gRPC

            info.grpc_endpoint.ip = info.endpoint.ip = cfg.advertise_host
            info.grpc_endpoint.port = info.endpoint.port = port
            await directory.register(info)
            keepalive = asyncio.create_task(directory.maintain(info), name="scene-manager-etcd-lease")
            stack.callback(keepalive.cancel)

            logger.info(
                "scene_manager ready node_id=%d zone=%d track=%s grpc=%s:%d",
                info.node_id, cfg.zone_id, cfg.release_track, cfg.advertise_host, port,
            )
            done, _ = await asyncio.wait(
                {keepalive, asyncio.ensure_future(stop.wait())},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if keepalive in done:
                keepalive.result()
    finally:
        signal.signal(signal.SIGTERM, previous)
