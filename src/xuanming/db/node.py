"""db（player_store）节点生命周期：配置校验 -> 建池验表 -> 启动 gRPC -> 注册 etcd -> 优雅下线。"""

from __future__ import annotations

import asyncio
import inspect
import logging
import signal
import time
import uuid
from contextlib import AsyncExitStack
from functools import partial

from ..asset_redelivery import OwnedShards
from ..cluster import EtcdDirectory, owned_work
from ..grpc_runtime import GrpcClient, serve_grpc
from ..ops.schemamigrate import require_schema
from ..protocol import Protocol
from ..settings import Settings
from .audit_relay import AuditRelay, KafkaAuditProducer
from .config import DbConfig
from .metrics import RELAY_ENABLED, STORE_OPENS
from .model import AUDIT_OUTBOX_SHARDS, MAX_SAVE_REQUEST_BYTES, PLAYER_STORE_NODE_TYPE
from .service import DataServiceRouteResolver, DbService
from .sql_store import SqlPlayerStore, open_storage_pool

logger = logging.getLogger(__name__)


async def close_pool(pool) -> None:
    pool.close()
    await pool.wait_closed()


def start_audit_relay(
    pools: dict[int, object], settings: Settings, directory: EtcdDirectory, node_uuid: str, stack: AsyncExitStack,
) -> None:
    """起审计发件箱的转发循环；停机时先停它，再关连接池。

    每个副本都连着本地域的全部存档库，所以（存档库, 片）在本地域全部 stable 副本里分，不按区。归属键同 Go ``auditoutbox.UnitKey``。
    """
    units = {f"audit-outbox:{storage}:{shard}": (storage, shard)
             for storage in pools for shard in range(AUDIT_OUTBOX_SHARDS)}
    owned = OwnedShards(partial(owned_work, directory, PLAYER_STORE_NODE_TYPE, node_uuid, units), total=len(units))
    producer = KafkaAuditProducer(settings.kafka, settings.audit_generation)
    stack.push_async_callback(producer.stop)
    relay = asyncio.create_task(AuditRelay(pools, producer, owned=owned).run(), name="audit-outbox-relay")

    async def stop() -> None:
        relay.cancel()
        await asyncio.gather(relay, return_exceptions=True)

    stack.push_async_callback(stop)


async def open_service(config: DbConfig, protocol: Protocol, stack: AsyncExitStack) -> tuple[DbService, dict[int, object]]:
    """打开本地域全部存档库的连接池、验表并装配 ``DbService``（尚未监听端口）；连接池一并交回，起转发要用。"""
    pools: dict[int, object] = {}
    for storage_id in config.storage_ids:
        pool = await open_storage_pool(
            host=config.mysql_host,
            port=config.mysql_port,
            user=config.mysql_user,
            password=config.mysql_password,
            storage_id=storage_id,
            maxsize=config.max_open_conn,
            minsize=config.min_open_conn,
            lock_wait_timeout_sec=config.lock_wait_timeout_sec,
        )
        stack.push_async_callback(close_pool, pool)
        STORE_OPENS.inc(result="ok")
        pools[storage_id] = pool

    store = SqlPlayerStore(
        pools,
        protocol,
        known_gen=config.known_gen,
        limits=config.limits,
        sql_timeout_sec=config.sql_timeout_sec,
    )
    for pool in pools.values():
        await require_schema(pool, "db")

    route_client = GrpcClient(config.data_service, timeout=config.route_timeout_sec)
    stack.push_async_callback(route_client.close)
    resolver = DataServiceRouteResolver(
        protocol,
        route_client.call,
        config.route_secret,
        timeout_sec=config.route_timeout_sec,
    )
    return DbService(protocol, store, resolver, config.scene_secret), pools


async def run(settings: Settings) -> None:
    """运行 db 节点直至收到 SIGTERM，或节点号被别的进程接走。"""
    config = DbConfig.from_settings(settings)
    protocol = Protocol()
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    previous = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, lambda *_: loop.call_soon_threadsafe(stop.set))
    try:
        async with AsyncExitStack() as stack:
            service, pools = await open_service(config, protocol, stack)
            server, port = await serve_grpc(
                protocol,
                f"{config.host}:{config.grpc_port}",
                service.services(),
                pass_context=True,
                max_receive_message_length=MAX_SAVE_REQUEST_BYTES,
            )
            grace_sec = max(3.0, config.sql_timeout_sec)
            stack.push_async_callback(server.stop, grace_sec)

            info = protocol.message(
                "NodeInfo",
                node_id=config.node_id,
                node_type=PLAYER_STORE_NODE_TYPE,
                zone_id=config.zone_id,
                launch_time=int(time.time()),
                node_uuid=str(uuid.uuid4()),
                physical_region=config.physical_region,
                release_track=config.release_track,
                protocol_type=1,
            )
            info.grpc_endpoint.ip = info.endpoint.ip = config.advertise_host
            info.grpc_endpoint.port = info.endpoint.port = port

            directory = EtcdDirectory(protocol, settings.etcd, ttl=config.lease_ttl_sec)
            # AsyncExitStack 为 LIFO：先注销 etcd，再停止 gRPC 排空请求，最后关闭数据库连接池。
            stack.push_async_callback(directory.close)
            await directory.register(info)
            keepalive = asyncio.create_task(directory.maintain(info), name="db-etcd-lease")
            stack.callback(keepalive.cancel)
            if config.release_track == "stable":  # 全局的后台活只由 stable 副本承担
                start_audit_relay(pools, settings, directory, info.node_uuid, stack)
            else:
                RELAY_ENABLED.set(0)
                logger.info("audit outbox relay stays on the stable replicas release_track=%s", config.release_track)

            logger.info(
                "db ready node_id=%d zone=%d grpc=%s:%d storages=%s ttl=%d",
                info.node_id,
                config.zone_id,
                config.advertise_host,
                port,
                config.storage_ids,
                config.lease_ttl_sec,
            )
            done, _ = await asyncio.wait(
                {keepalive, asyncio.ensure_future(stop.wait())},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if keepalive in done:
                keepalive.result()
    finally:
        signal.signal(signal.SIGTERM, previous)
