"""guild 节点生命周期：配置校验 -> 建池验表 -> 装配 gRPC/排行榜 -> 注册 etcd(ttl=60) -> 优雅下线。"""

from __future__ import annotations

import asyncio
import logging
import signal
import time
import uuid
from contextlib import AsyncExitStack
from functools import partial
from pathlib import Path

from ..asset_redelivery import LandingWake, OwnedShards
from ..cluster import EtcdDirectory, KafkaCommands, owned_work_shards
from ..data import ConfigTables
from ..friend.model import FRIEND_NODE_TYPE
from ..friend.redis_client import RedisSyncDigestBumper
from ..grpc_runtime import GrpcClient, serve_grpc
from ..kill_switch import EtcdKillSwitch, KillSwitch
from ..login.caller_auth import CallerVerifier
from ..match.outbound import GrpcPlayerDirectory
from ..nodes.scene_mail_outbox import DiscoveredClient
from ..ops.schemamigrate import require_schema
from ..player_locator.store import open_player_redis
from ..protocol import Protocol
from ..settings import Settings
from .asset_loop import (
    GrpcDataServiceLedgerReader,
    GuildAssetOpCaller,
    GuildAssetOpLoop,
    RedisEtcdSceneResolver,
)
from .cleanup import CLEANUP_KIND, GuildCleanup
from .config import GuildConfig
from .metrics import MERGED_ZONE_REFRESH, watch_backlog
from .model import GUILD_NODE_TYPE, GuildTableCatalog
from .notify import GuildSyncDigest, KafkaGuildNotifier, PlayerSessions
from .rank_store import GuildRankStore, MemoryGuildRankStore, RedisGuildRankStore
from .result_consumer import BattleResultConsumer, KafkaResultSource
from .service import GuildService
from .sql_store import SqlGuildStore, open_pool
from .store import (
    ContentGuardChecker,
    GrpcContentGuardChecker,
    GrpcHomeZoneDirectory,
    GrpcMergedZoneDirectory,
    GrpcPlayerNameResolver,
    GrpcRoleFenceDirectory,
    GuildNotifier,
    IdSegmentAllocator,
    NullContentGuardChecker,
    NullGuildNotifier,
    NullOnlineStatusResolver,
    OnlineStatusResolver,
)
from .trials import GuildTrialCoordinator, MatchInternalClient
from .war import GuildWarManager
from .war_lookups import GrpcFriendRelations
from .war_world import ClusterWarWorld

logger = logging.getLogger(__name__)


MERGED_ZONE_REFRESH_SEC = 5.0  # 同 Go：合服之后，归属判断最多旧这么久


async def close_pool(pool) -> None:
    pool.close()
    await pool.wait_closed()


async def _stop(task: asyncio.Task) -> None:
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def refresh_merged_zones(directory: GrpcMergedZoneDirectory, *stores) -> None:
    """定时重读合服映射，每个副本都跑。读不到就沿用上一份（启动时读不到已经拒启）。"""
    while True:
        await asyncio.sleep(MERGED_ZONE_REFRESH_SEC)
        try:
            async with asyncio.timeout(3):
                zones = await directory.get_merged_zones()
        except Exception as error:
            MERGED_ZONE_REFRESH.inc(result="error")
            logger.error("guild merged zone refresh failed, keeping the previous mapping: %r", error)
            continue
        MERGED_ZONE_REFRESH.inc(result="ok")
        for store in stores:
            store.set_merged_zones(zones)


async def open_service(
    config: GuildConfig,
    protocol: Protocol,
    stack: AsyncExitStack,
    *,
    node_uuid: str,
    directory: EtcdDirectory | None = None,
    stop_event: asyncio.Event | None = None,
    environ=None,
) -> tuple[GuildService, set[asyncio.Task]]:
    """打开独占库连接池、验表、加载合服映射，装配 GuildService；stable 副本再起全部后台任务，一并返回。"""
    tables = ConfigTables(Path(config.tables_dir)) if config.tables_dir else ConfigTables()
    pool = await open_pool(
        host=config.mysql_host,
        port=config.mysql_port,
        user=config.mysql_user,
        password=config.mysql_password,
        database=config.mysql_database,
        maxsize=config.max_open_conn,
        minsize=config.min_open_conn,
    )
    stack.push_async_callback(close_pool, pool)

    ds_client = GrpcClient(config.data_service, timeout=config.request_budget_sec)
    stack.push_async_callback(ds_client.close)

    merged_dir = GrpcMergedZoneDirectory(protocol, ds_client.call)
    merged_zones = await merged_dir.get_merged_zones()

    role_directory = GrpcRoleFenceDirectory(protocol, ds_client.call, config.role_fence_secret)
    home_zones = GrpcHomeZoneDirectory(protocol, ds_client.call)
    player_names = GrpcPlayerNameResolver(protocol, ds_client.call)
    guild_ids = IdSegmentAllocator(protocol, ds_client.call, "guild")
    op_ids = IdSegmentAllocator(protocol, ds_client.call, "guild_asset_op")

    content_guard: ContentGuardChecker = NullContentGuardChecker()
    if config.content_guard:
        cg_client = GrpcClient(config.content_guard, timeout=1.5, enable_retries=False)
        stack.push_async_callback(cg_client.close)
        content_guard = GrpcContentGuardChecker(protocol, cg_client.call)

    store = SqlGuildStore(
        pool,
        protocol,
        catalog=GuildTableCatalog.from_config_tables(tables),
        guild_ids=guild_ids,
        op_ids=op_ids,
        role_directory=role_directory,
        merged_zones=merged_zones,
    )
    await require_schema(pool, "guild")

    redis_clients: dict[str, object] = {}

    def open_redis(url: str):
        """几个用途常常是同一个地址，同一个地址只开一个客户端；没配地址就没有。"""
        if url and url not in redis_clients:
            redis_clients[url] = open_player_redis(url, cluster=config.redis_cluster)
            stack.push_async_callback(redis_clients[url].aclose)
        return redis_clients.get(url)

    guild_redis = open_redis(config.redis)
    player_redis = open_redis(config.player_redis or config.redis)
    control_redis = open_redis(config.scene_control_redis or config.redis)
    rank_store: GuildRankStore = (
        RedisGuildRankStore(guild_redis, merged_zones=merged_zones)
        if guild_redis is not None
        else MemoryGuildRankStore(merged_zones=merged_zones)
    )

    online: OnlineStatusResolver = NullOnlineStatusResolver()
    notifier: GuildNotifier = NullGuildNotifier()
    sync_digest = GuildSyncDigest()
    commands: KafkaCommands | None = None
    if config.kafka:
        commands = KafkaCommands(
            config.kafka, partitions=config.kafka_partitions, generation=config.kafka_generation
        )
        await commands.start()
        stack.push_async_callback(commands.close)
    if player_redis is not None:
        online = sessions = PlayerSessions(protocol, player_redis)
        sync_digest = GuildSyncDigest(RedisSyncDigestBumper(player_redis, service="guild"))
        stack.push_async_callback(sync_digest.close)
        if commands is not None:
            notifier = KafkaGuildNotifier(protocol, sessions, commands)
            stack.push_async_callback(notifier.close)
    if isinstance(notifier, NullGuildNotifier):
        logger.warning("guild pushes disabled: kafka or player_redis is not configured, clients only see changes by polling")

    scenes: RedisEtcdSceneResolver | None = None
    if player_redis is not None and directory is not None:
        scenes = RedisEtcdSceneResolver(protocol, player_redis, directory)
        stack.push_async_callback(scenes.close)

    def owned_shards(kind: str) -> OwnedShards:
        return OwnedShards(partial(owned_work_shards, directory, GUILD_NODE_TYPE, node_uuid, kind, zone=config.zone_id))

    asset_loop: GuildAssetOpLoop | None = None
    if config.asset_op_enabled and scenes is not None:
        owned = owned_shards("guild-assetop:")
        # 没配控制域时场景不发唤醒，这里就不能退到别的 Redis 上去等
        wake_redis = open_redis(config.scene_control_redis)
        asset_loop = GuildAssetOpLoop(
            protocol,
            store,
            GuildAssetOpCaller(protocol, scenes, config.asset_op_secret),
            GrpcDataServiceLedgerReader(protocol, ds_client.call),
            lease_ms=config.asset_op_lease_ms,
            owned=owned,
            wake=LandingWake(wake_redis, "guild", owned) if wake_redis is not None else None,
        )
    else:
        logger.warning("guild asset channel disabled: rewards and refunds stay pending until it is enabled")

    match_client: MatchInternalClient | None = None
    trials: GuildTrialCoordinator | None = None
    if config.match_service and config.match_internal_secret:
        match_grpc = GrpcClient(config.match_service, timeout=2.0, enable_retries=False)
        stack.push_async_callback(match_grpc.close)
        match_client = MatchInternalClient(protocol, match_grpc.call, config.match_internal_secret)
        # 关掉历练只是不让人再开：关之前留下的在途对局和待入账奖励仍要处理完，所以照样装配、照样跑后台。
        trials = GuildTrialCoordinator(
            protocol,
            store,
            match_client,
            online_resolver=online,
            notifier=notifier,
            sync_digest=sync_digest,
            asset_loop=asset_loop,
            asset_op_lease_ms=config.asset_op_lease_ms,
        )
    else:
        logger.warning("guild match client disabled: match_service or its secret is missing, trials and war battles cannot start")

    friends: GrpcFriendRelations | None = None
    if directory is not None:
        friend_client = DiscoveredClient(directory, FRIEND_NODE_TYPE)
        stack.push_async_callback(friend_client.close)
        friends = GrpcFriendRelations(protocol, friend_client.call)
    else:
        logger.warning("guild war bounties disabled: friend nodes cannot be discovered without etcd")

    war = GuildWarManager(
        protocol,
        store,
        tables=tables,
        player_names=player_names,
        online_resolver=online,
        world=ClusterWarWorld(protocol, player_redis, control_redis, scenes) if scenes is not None else None,
        match=match_client,
        player_displays=GrpcPlayerDirectory(protocol, ds_client.call),
        friends=friends,
        asset_loop=asset_loop,
        notifier=notifier,
        asset_op_lease_ms=config.asset_op_lease_ms,
    )

    caller_verifier = CallerVerifier.from_env(environ, allowed_callers=("gate",))
    service = GuildService(
        protocol,
        store,
        rank_store=rank_store,
        caller_verifier=caller_verifier,
        coordinator_secret=config.coordinator_secret,
        home_zones=home_zones,
        player_names=player_names,
        online_resolver=online,
        content_guard=content_guard,
        notifier=notifier,
        sync_digest=sync_digest,
        asset_loop=asset_loop,
        trials=trials,
        war=war,
        asset_op_enabled=config.asset_op_enabled,
        asset_op_lease_ms=config.asset_op_lease_ms,
        terminal_retention_days=config.terminal_retention_days,
        trials_enabled=config.trials_enabled,
        application_quota_per_minute=config.application_quota_per_minute,
        request_budget_sec=config.request_budget_sec,
    )

    background: set[asyncio.Task] = set()
    loops = {"guild-merged-zones": refresh_merged_zones(merged_dir, store, rank_store)}
    if config.runs_background_work:
        try:
            rank_rows = await store.list_rank_rows()
            await rank_store.rebuild_ranks(rank_rows)
            logger.info("guild rank reconciled rows=%d", len(rank_rows))
        except Exception:
            logger.error("guild rank initial rebuild failed", exc_info=True)

        cleanup = GuildCleanup(
            store,
            rank_store,
            terminal_retention_days=config.terminal_retention_days,
            counter_retention_days=config.counter_retention_days,
            owned=owned_shards(CLEANUP_KIND) if directory is not None else None,
        )
        loops |= {
            "guild-war": war.run(stop_event=stop_event),
            "guild-cleanup": cleanup.run(config.cleanup_interval_minutes * 60),
            "guild-backlog": watch_backlog(pool),
        }
        if asset_loop is not None:
            loops["guild-asset-op"] = asset_loop.run(stop_event=stop_event)
            loops["guild-asset-pending"] = asset_loop.metrics.watch_pending(pool, "guild_asset_op", owned)
        if trials is not None:
            loops["guild-trial"] = trials.run(stop_event=stop_event)
        if commands is not None:
            consumer = BattleResultConsumer(
                protocol,
                KafkaResultSource(config.kafka, config.result_topic, commands),
                service.handle_battle_result_event,
            )
            loops["guild-battle-results"] = consumer.run()
    for name, loop in loops.items():
        task = asyncio.create_task(loop, name=name)
        background.add(task)
        # 后进先出：停机时先停这些任务，再关它们用着的 Kafka、Redis 和库。
        stack.push_async_callback(_stop, task)
    return service, background


async def run(settings: Settings) -> None:
    """运行 guild 节点直至收到 SIGTERM，或节点号被别的进程接走。"""
    protocol = Protocol()
    config = GuildConfig.from_settings(settings)
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    previous = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, lambda *_: loop.call_soon_threadsafe(stop.set))
    try:
        async with AsyncExitStack() as stack:
            info = protocol.message(
                "NodeInfo",
                node_id=config.node_id,
                node_type=GUILD_NODE_TYPE,
                zone_id=config.zone_id,
                launch_time=int(time.time()),
                node_uuid=str(uuid.uuid4()),
                physical_region=config.physical_region,
                release_track=config.release_track,
                protocol_type=1,
            )

            directory = EtcdDirectory(protocol, settings.etcd, ttl=config.lease_ttl_sec)
            stack.push_async_callback(directory.close)

            service, background = await open_service(
                config, protocol, stack, node_uuid=info.node_uuid, directory=directory, stop_event=stop
            )

            kill_switch = KillSwitch(protocol, info)
            etcd_ks = EtcdKillSwitch(protocol, settings.etcd, kill_switch)
            etcd_ks.start()
            stack.push_async_callback(etcd_ks.close)

            server, port = await serve_grpc(
                protocol,
                f"{config.host}:{config.grpc_port}",
                service.services(),
                kill_switch=kill_switch,
                pass_context=True,
            )
            grace_sec = max(3.0, config.request_budget_sec)
            stack.push_async_callback(server.stop, grace_sec)
            stack.push_async_callback(directory.withdraw)  # 停机先撤登记，再停 gRPC

            info.grpc_endpoint.ip = info.endpoint.ip = config.advertise_host
            info.grpc_endpoint.port = info.endpoint.port = port
            await directory.register(info)
            keepalive = asyncio.create_task(directory.maintain(info), name="guild-etcd-lease")
            stack.callback(keepalive.cancel)

            logger.info(
                "guild ready node_id=%d zone=%d grpc=%s:%d ttl=%d track=%s",
                info.node_id,
                config.zone_id,
                config.advertise_host,
                port,
                config.lease_ttl_sec,
                config.release_track,
            )
            done, _ = await asyncio.wait(
                {keepalive, *background, asyncio.ensure_future(stop.wait())},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in done:
                task.result()  # 租约或哪条后台循环意外断了，退出让守护进程重启，不带病运行
    finally:
        signal.signal(signal.SIGTERM, previous)
