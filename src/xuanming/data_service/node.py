"""data_service node: SQL store + gRPC server + etcd registration (Go ``data_service.go`` startup order)."""

import asyncio
import functools
import logging
import signal
import time
import uuid
from contextlib import AsyncExitStack

from ..cluster import EtcdDirectory, owned_work_shards
from ..grpc_runtime import serve_grpc
from ..ops.schemamigrate import require_schema
from ..protocol import Protocol
from ..settings import Settings
from .audit_consumer import (
    SNAPSHOT_GROUP,
    TRANSACTION_LOG_GROUP,
    AuditConsumer,
    KafkaAuditSource,
    decode_player_snapshot,
    decode_transaction_log,
    run_audit_retention,
)
from .config import DataServiceConfig
from .model import FAULT_ERROR_CODES
from .role_fence import FenceCoordinator
from .service import DataService
from .shards import directory_databases, ledger_database, require_shard_row, shard_schema
from .sql_store import SqlStore, open_pool

logger = logging.getLogger(__name__)

DATA_SERVICE_NODE = 26  # base.ENodeType DataServiceNodeService


async def close_pool(pool) -> None:
    pool.close()
    await pool.wait_closed()


async def open_service(config: DataServiceConfig, protocol: Protocol, stack: AsyncExitStack) -> DataService:
    """Pools -> DDL -> merged-zone first read (fatal) -> handlers. Nothing is listening yet."""
    credentials = dict(host=config.mysql_host, port=config.mysql_port, user=config.mysql_user,
                       password=config.mysql_password)
    shards = config.logical_shards
    pools = [await open_pool(**credentials, database=database, maxsize=max(2, -(-config.max_open_conn // shards)))
             for database in directory_databases(config.mysql_database, shards)]
    ledger = await open_pool(**credentials, database=ledger_database(config.mysql_database), maxsize=config.max_open_conn)
    stores = {storage: await open_pool(**credentials, database=f"player_store_{storage}_db", maxsize=2)
              for storage in config.storage_ids}  # placement.StoreDBName; also the storage allow-list
    for item in (*pools, ledger, *stores.values()):
        stack.push_async_callback(close_pool, item)
    store = SqlStore(pools, ledger, protocol, max_roles=config.max_players_per_account, storage_pools=stores,
                     id_region=config.id_issuer_region)
    await asyncio.gather(
        require_schema(ledger, "data_service_ledger"),
        *(require_schema(pool, "data_service", functools.partial(require_shard_row, pool, slot, shards),
                         shape=functools.partial(shard_schema, slot=slot, k=shards)) for slot, pool in enumerate(pools)))
    try:
        store.fences = FenceCoordinator(protocol, config.role_fence_participants or {}, config.secrets["coordinator"],
                                        recall=store)
    except (KeyError, ValueError) as error:
        logger.error("[role-fence] coordinator not assembled; role removals, role trades and account deletion requests "
                     "stay rejected: %r", error)
    service = DataService(
        protocol, store, config.secrets, id_tags=config.id_tags,
        zone_refresh=config.merged_zone_refresh_sec,
        admin_token=config.admin_token,
        admin_allow_unapproved=config.admin_allow_unapproved,
        deletion_cooling_off_ms=config.deletion_cooling_off_sec * 1000,
        recall_enabled=config.recall_enabled,
    )
    await service.start()
    stack.push_async_callback(service.close)
    return service


async def start_recall_channel(settings: Settings, secret: bytes, protocol: Protocol, store, directory, node_uuid: str,
                               stack: AsyncExitStack) -> None:
    """起 GM 回收的派发与重投；玩家在哪台 Scene 按玩家域 Redis 的位置键找。"""
    from ..asset_redelivery import LandingWake, OwnedShards
    from ..player_locator.store import open_player_redis
    from ..trade.asset_loop import RedisEtcdSceneResolver
    from .recall_channel import RECALL_CALLER, RecallChannel

    async def open_redis(url: str):
        redis = open_player_redis(url, cluster=settings.redis_cluster)
        stack.push_async_callback(redis.aclose)
        await redis.ping()
        return redis

    def owned(kind: str, zone: int | None) -> OwnedShards:
        return OwnedShards(functools.partial(owned_work_shards, directory, DATA_SERVICE_NODE, node_uuid, kind, zone=zone))

    resolver = RedisEtcdSceneResolver(protocol, await open_redis(settings.redis), directory)
    stack.push_async_callback(resolver.close)
    # 流水库全服一份，哪个区的副本都投得了任何人的行：唤醒在全服的副本里分，不随区数多收。漏订的片退回原来的节拍
    wake = (LandingWake(await open_redis(settings.scene_control_redis), RECALL_CALLER, owned("gm-recall-wake:", None))
            if settings.scene_control_redis else None)
    channel = RecallChannel(protocol, store, resolver, secret, owned=owned("gm-recall-assetop:", settings.zone_id), wake=wake)
    run_in_background(stack, channel.run(), "gm-recall")


def run_in_background(stack: AsyncExitStack, work, name: str) -> None:
    """跑到服务退出；退出时先等它停下，再关它用的连接。"""
    task = asyncio.create_task(work, name=name)

    async def stop():
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    stack.push_async_callback(stop)


def start_audit(settings: Settings, config: DataServiceConfig, protocol: Protocol, store, stack: AsyncExitStack) -> None:
    """起流水与快照的落库，以及过期清理。"""
    generation = settings.audit_generation
    for name, group, decode, insert, batch_rows in (
        ("transaction_log", TRANSACTION_LOG_GROUP, decode_transaction_log, store.insert_transaction_logs, 200),
        # 快照一条一条落：一条就有几十 KB 到几 MB，攒批会撑破 max_allowed_packet
        ("player_snapshot", SNAPSHOT_GROUP, decode_player_snapshot, store.insert_player_snapshots, 1),
    ):
        topic = f"{name}_topic_g{generation}"
        consumer = AuditConsumer(name, KafkaAuditSource(settings.kafka, topic, group), functools.partial(decode, protocol),
                                 insert, batch_rows=batch_rows)
        run_in_background(stack, consumer.run(), topic)
    run_in_background(stack, run_audit_retention(store, snapshot_days=config.audit_snapshot_days,
                                                 transaction_log_days=config.audit_transaction_log_days), "audit-retention")


async def run(settings: Settings) -> None:
    config = DataServiceConfig.from_settings(settings)
    protocol = Protocol()
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    previous = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, lambda *_: loop.call_soon_threadsafe(stop.set))
    try:
        async with AsyncExitStack() as stack:
            service = await open_service(config, protocol, stack)
            server, port = await serve_grpc(protocol, f"{config.host}:{config.grpc_port}", service.services(),
                                            pass_context=True, error_code_faults=FAULT_ERROR_CODES)
            stack.push_async_callback(server.stop, 3)
            # Registration comes last and is fatal, like Go: no etcd entry means scene never finds the service.
            info = protocol.message(
                "NodeInfo", node_id=config.node_id, node_type=DATA_SERVICE_NODE, zone_id=settings.zone_id,
                launch_time=int(time.time()), node_uuid=str(uuid.uuid4()), physical_region=settings.physical_region,
                release_track=settings.release_track, protocol_type=1)
            info.grpc_endpoint.ip = info.endpoint.ip = config.advertise_host
            info.grpc_endpoint.port = info.endpoint.port = port
            directory = EtcdDirectory(protocol, settings.etcd)
            stack.push_async_callback(directory.close)
            await directory.register(info)
            keepalive = asyncio.create_task(directory.maintain(info), name="etcd-lease")
            stack.callback(keepalive.cancel)
            start_audit(settings, config, protocol, service.store, stack)
            if config.recall_enabled:
                await start_recall_channel(settings, config.recall_asset_secret, protocol, service.store, directory,
                                           info.node_uuid, stack)
            logger.info("data_service 就绪 node_id=%d zone=%d grpc=%s:%d", info.node_id, settings.zone_id,
                        config.advertise_host, port)
            done, _ = await asyncio.wait({keepalive, asyncio.ensure_future(stop.wait())},
                                         return_when=asyncio.FIRST_COMPLETED)
            if keepalive in done:
                keepalive.result()  # node id taken over by another process: exit non-zero so the supervisor restarts the node
    finally:
        signal.signal(signal.SIGTERM, previous)
