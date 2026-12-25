"""trade 节点生命周期：配置校验 -> 建池验表 -> 装配 gRPC/资产与合同后台循环 -> 注册 etcd(ttl=60) -> 优雅下线。"""

from __future__ import annotations

import asyncio
import logging
import signal
import time
import uuid
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from functools import partial

from ..asset_redelivery import ABANDON_INTERVAL_SEC, LandingWake, OwnedShards
from ..cluster import EtcdDirectory, owned_work_shards
from ..grpc_runtime import GrpcClient, serve_grpc
from ..kill_switch import EtcdKillSwitch, KillSwitch
from ..login.caller_auth import CallerVerifier
from ..ops.schemamigrate import require_schema
from ..player_locator.store import open_player_redis
from ..protocol import Protocol
from ..settings import Settings
from . import metrics
from .asset_loop import (
    AssetOpCaller,
    AssetOpLoop,
    GrpcDataServiceLedgerReader,
    RedisEtcdSceneResolver,
)
from .commerce_engine import CommerceEngine, make_redis_afk_pass_checker
from .config import TradeConfig
from .economy_credit import (
    DirectoryOwnershipLookup,
    PlayerTradeGuard,
    SellerCreditService,
    StoreDailyPlayerTradeTracker,
    StoreOwnershipLookup,
    StoreReferencePriceReader,
)
from .mall_adapter import MallAdapter, MallPoller
from .market_quotes import CachedMarketQuotes
from .model import MergedZones, TRADE_NODE_TYPE, TableWantedSkillCatalog
from .rmb import RmbConsignments
from .role_trade import GrpcContentGuardChecker, GrpcRoleSealer, GrpcRoleTradeDirectory, RmbIdentity
from .service import TradeService
from .sql_store import SqlTradeStore, open_pool
from .store import (
    CLEANUP_BATCH_ROWS,
    GrpcHomeZoneDirectory,
    GrpcMergedZonesDirectory,
    GrpcRoleFenceDirectory,
    IdSegmentAllocator,
)

logger = logging.getLogger(__name__)

ASSET_OP_RETENTION_MS = 30 * 86_400_000
ASSET_OP_CLEANUP_INTERVAL_SEC = 600.0


async def close_pool(pool) -> None:
    pool.close()
    await pool.wait_closed()


async def _stop(task: asyncio.Task) -> None:
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def _run_commerce_loop(engine: CommerceEngine, interval_sec: float, stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        try:
            await engine.tick()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.error("trade commerce engine tick failed", exc_info=True)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_sec)
            return
        except asyncio.TimeoutError:
            pass


def _owned_shards(config: TradeConfig, directory, node_uuid: str, kind: str) -> OwnedShards | None:
    """``kind`` 这类后台活分给本副本的片，在本区的 stable 副本里分；没接目录就不分，全部自己做。归属键与 Go trade 同值。"""
    if directory is None:
        return None
    return OwnedShards(partial(owned_work_shards, directory, TRADE_NODE_TYPE, node_uuid, kind, zone=config.zone_id))


async def _cleanup_asset_ops(store: SqlTradeStore, owned: OwnedShards) -> None:
    """清终结满 30 天的资产指令，各副本清自己那几片；换片时两个副本清到同一片也无害，删除幂等。"""
    shards = await owned()
    for _ in range(20):
        if await store.cleanup_terminal_ops(store.now_ms() - ASSET_OP_RETENTION_MS, shards) < CLEANUP_BATCH_ROWS:
            break
    metrics.CLEANUP_LOOP.mark()


async def _every(interval_sec: float, name: str, step: Callable[[], Awaitable[object]], stop_event: asyncio.Event) -> None:
    """每隔一段时间做一轮，直到停机；一轮出错只丢这一轮。"""
    while not stop_event.is_set():
        try:
            await step()
        except Exception:
            logger.error("trade %s round failed", name, exc_info=True)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_sec)
        except asyncio.TimeoutError:
            pass


async def _run_mall_loop(
    poller: MallPoller | None,
    rmb: RmbConsignments | None,
    interval_sec: float,
    stop_event: asyncio.Event,
) -> None:
    while not stop_event.is_set():
        if poller is not None:
            try:
                await poller.tick()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.error("trade mall poller tick failed", exc_info=True)
        if rmb is not None:
            try:
                await rmb.tick()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.error("trade rmb poller tick failed", exc_info=True)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_sec)
            return
        except asyncio.TimeoutError:
            pass


async def _run_merged_zones_loop(
    directory: GrpcMergedZonesDirectory,
    holder: list[MergedZones],
    interval_sec: float,
    stop_event: asyncio.Event,
) -> None:
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_sec)
            return
        except asyncio.TimeoutError:
            pass
        try:
            holder[0] = await directory.get_merged_zones()
            metrics.MERGED_ZONE_REFRESH.inc(result="ok")
        except asyncio.CancelledError:
            raise
        except Exception:
            metrics.MERGED_ZONE_REFRESH.inc(result="error")
            logger.warning("trade merged zones refresh failed", exc_info=True)


async def open_service(
    config: TradeConfig,
    protocol: Protocol,
    stack: AsyncExitStack,
    *,
    node_uuid: str,
    etcd_directory: EtcdDirectory | None = None,
    environ=None,
) -> tuple[TradeService, SqlTradeStore, AssetOpLoop | None, CommerceEngine | None, GrpcMergedZonesDirectory, list[MergedZones]]:
    """打开独占库连接池、验表并装配 TradeService、CommerceEngine 与 AssetOpLoop（canary 停用后台循环）。"""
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

    role_directory = GrpcRoleFenceDirectory(protocol, ds_client.call, config.role_fence_secret)
    home_zones = GrpcHomeZoneDirectory(protocol, ds_client.call)
    merged_zones_dir = GrpcMergedZonesDirectory(protocol, ds_client.call)
    listing_ids = IdSegmentAllocator(protocol, ds_client.call, "trade_listing")
    op_ids = IdSegmentAllocator(protocol, ds_client.call, "trade_asset_op")

    store = SqlTradeStore(pool, protocol, role_directory=role_directory)
    await require_schema(pool, "trade")

    try:
        initial_zones = await merged_zones_dir.get_merged_zones()
    except Exception:
        logger.warning("trade initial merged zones fetch failed, starting with identity map", exc_info=True)
        initial_zones = MergedZones()
    zones_holder = [initial_zones]

    asset_loop: AssetOpLoop | None = None
    asset_caller: AssetOpCaller | None = None
    ledger_reader: GrpcDataServiceLedgerReader | None = None
    redis_client = None
    if config.asset_op_enabled and config.redis and etcd_directory is not None:
        redis_client = open_player_redis(config.redis, cluster=config.redis_cluster)
        stack.push_async_callback(redis_client.aclose)
        resolver = RedisEtcdSceneResolver(protocol, redis_client, etcd_directory)
        stack.push_async_callback(resolver.close)
        asset_caller = AssetOpCaller(protocol, resolver, config.asset_op_secret)
        ledger_reader = GrpcDataServiceLedgerReader(protocol, ds_client.call)
        if config.runs_background_work:
            owned = _owned_shards(config, etcd_directory, node_uuid, "trade-assetop:")
            wake = None
            if config.scene_control_redis:
                wake_redis = open_player_redis(config.scene_control_redis, cluster=config.redis_cluster)
                stack.push_async_callback(wake_redis.aclose)
                wake = LandingWake(wake_redis, "trade", owned)
            asset_loop = AssetOpLoop(
                protocol,
                store,
                asset_caller,
                ledger_reader,
                interval_sec=config.asset_loop_interval_sec,
                batch=config.asset_loop_batch,
                workers=config.asset_loop_workers,
                owned=owned,
                wake=wake,
            )

    commerce_engine: CommerceEngine | None = None
    mall_adapter: MallAdapter | None = None
    mall_poller: MallPoller | None = None
    rmb_consignments: RmbConsignments | None = None
    rmb_identity: RmbIdentity | None = None
    content_guard_checker: GrpcContentGuardChecker | None = None
    quotes = CachedMarketQuotes(store, StoreReferencePriceReader(store))
    daily_outflow = StoreDailyPlayerTradeTracker(store)
    seller_credits: SellerCreditService | None = SellerCreditService(
        store=store,
        ownership=StoreOwnershipLookup(store),
        policy=config.seller_credit,
    )

    if config.content_guard:
        cg_client = GrpcClient(config.content_guard, timeout=config.request_budget_sec)
        stack.push_async_callback(cg_client.close)
        content_guard_checker = GrpcContentGuardChecker(protocol, cg_client.call)

    if config.asset_op_enabled:
        player_trade_guard = PlayerTradeGuard(
            policy=config.player_trade,
            prices=quotes,
            daily_out=daily_outflow,
        )
        commerce_engine = CommerceEngine(
            protocol,
            store,
            commerce_ids=listing_ids,
            op_ids=op_ids,
            policy=config.policy,
            asset_caller=asset_caller,
            ledger_reader=ledger_reader,
            credits=seller_credits,
            player_trade_guard=player_trade_guard,
            wanted_skills=TableWantedSkillCatalog() if config.wanted_skill_book_enabled else None,
            afk_pass_active=make_redis_afk_pass_checker(redis_client) if redis_client is not None else None,
            owned_contracts=_owned_shards(config, etcd_directory, node_uuid, "trade-commerce:"),
            owned_receipts=_owned_shards(config, etcd_directory, node_uuid, "trade-receipt-ack:"),
        )
        if config.mall_url:
            mall_adapter = MallAdapter(
                protocol,
                config.mall_url,
                config.mall_gateway_secret,
                config.mall_delivery_secret,
            )
            stack.push_async_callback(mall_adapter.close)
            mall_poller = MallPoller(mall_adapter, commerce_engine)
        if len(config.account_directory_secret) >= 32:
            role_trade_dir = GrpcRoleTradeDirectory(protocol, ds_client.call, config.account_directory_secret)
            rmb_identity = RmbIdentity(role_trade_dir)
            seller_credits = SellerCreditService(
                store=store,
                ownership=DirectoryOwnershipLookup(role_trade_dir),
                policy=config.seller_credit,
            )
            commerce_engine.credits = seller_credits
            if config.rmb_enabled and mall_adapter is not None:
                sealer = GrpcRoleSealer(protocol, etcd_directory, config.account_directory_secret)
                stack.push_async_callback(sealer.close)
                rmb_consignments = RmbConsignments(
                    protocol,
                    commerce_engine,
                    mall_adapter,
                    role_trade_dir,
                    sealer,
                    credits=seller_credits,
                    currency_types=config.rmb_currencies,
                )
                commerce_engine.rmb = rmb_consignments

    caller_verifier = CallerVerifier.from_env(environ, allowed_callers=("gate",))
    service = TradeService(
        protocol,
        store,
        caller_verifier=caller_verifier,
        coordinator_secret=config.coordinator_secret,
        home_zones=home_zones,
        listing_ids=listing_ids,
        commerce=commerce_engine,
        market=config.market,
        zones_provider=lambda: zones_holder[0],
        mode=config.mode,
        mall_url=config.mall_url,
        rmb_enabled=config.rmb_enabled,
        mall=mall_adapter,
        rmb=rmb_consignments,
        rmb_identity=rmb_identity,
        content_guard=content_guard_checker,
        credits=seller_credits,
        reference_prices=quotes,
        market_depth=quotes.market_depth,
        player_trade_policy=config.player_trade,
        daily_outflow=daily_outflow,
        manual_resolution_secret=config.manual_resolution_secret,
        manual_resolution_environment=config.manual_resolution_environment,
        manual_resolution_allow_unapproved=config.manual_resolution_allow_unapproved,
        request_budget_sec=config.request_budget_sec,
    )
    service.mall_poller = mall_poller
    return service, store, asset_loop, commerce_engine, merged_zones_dir, zones_holder


async def run(settings: Settings) -> None:
    """运行 trade 节点直至收到 SIGTERM，或节点号被别的进程接走。"""
    protocol = Protocol()
    config = TradeConfig.from_settings(settings)
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    previous = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, lambda *_: loop.call_soon_threadsafe(stop.set))
    try:
        async with AsyncExitStack() as stack:
            info = protocol.message(
                "NodeInfo",
                node_id=config.node_id,
                node_type=TRADE_NODE_TYPE,
                zone_id=config.zone_id,
                launch_time=int(time.time()),
                node_uuid=str(uuid.uuid4()),
                physical_region=config.physical_region,
                release_track=config.release_track,
                protocol_type=1,
            )
            scene_directory = EtcdDirectory(protocol, settings.etcd, ttl=config.lease_ttl_sec)
            stack.push_async_callback(scene_directory.close)

            service, store, asset_loop, commerce_engine, merged_zones_dir, zones_holder = await open_service(
                config, protocol, stack, node_uuid=info.node_uuid, etcd_directory=scene_directory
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

            if config.runs_background_work:
                if asset_loop is not None:
                    t_asset = asyncio.create_task(asset_loop.run(stop_event=stop), name="trade-asset-loop")
                    stack.push_async_callback(_stop, t_asset)
                    t_pending = asyncio.create_task(
                        asset_loop.metrics.watch_pending(store._pool, "trade_asset_op", asset_loop._owned), name="trade-asset-pending"
                    )
                    stack.push_async_callback(_stop, t_pending)
                    # 每个 stable 副本都跑：逐行认领互斥，多跑只是多读几页候选
                    t_abandon = asyncio.create_task(
                        _every(ABANDON_INTERVAL_SEC, "asset op abandon", asset_loop.abandon_once, stop),
                        name="trade-asset-op-abandon",
                    )
                    stack.callback(t_abandon.cancel)
                if commerce_engine is not None:
                    t_comm = asyncio.create_task(
                        _run_commerce_loop(commerce_engine, config.commerce_tick_interval_sec, stop),
                        name="trade-commerce-loop",
                    )
                    stack.callback(t_comm.cancel)
                    mall_poller = getattr(service, "mall_poller", None)
                    if mall_poller is not None or commerce_engine.rmb is not None:
                        t_mall = asyncio.create_task(
                            _run_mall_loop(mall_poller, commerce_engine.rmb, config.mall_poll_interval_sec, stop),
                            name="trade-mall-loop",
                        )
                        stack.callback(t_mall.cancel)
                t_zones = asyncio.create_task(
                    _run_merged_zones_loop(merged_zones_dir, zones_holder, config.merged_zones_refresh_sec, stop),
                    name="trade-merged-zones-loop",
                )
                stack.callback(t_zones.cancel)
                metrics.CLEANUP_LOOP.mark()
                owned_cleanup = _owned_shards(config, scene_directory, info.node_uuid, "trade-assetop-cleanup:")
                t_cleanup = asyncio.create_task(
                    _every(
                        ASSET_OP_CLEANUP_INTERVAL_SEC, "asset op cleanup", partial(_cleanup_asset_ops, store, owned_cleanup), stop
                    ),
                    name="trade-asset-op-cleanup",
                )
                stack.callback(t_cleanup.cancel)
            else:
                logger.info(
                    "trade release_track=%s: background loops disabled (canary serves RPCs only)",
                    config.release_track,
                )

            info.grpc_endpoint.ip = info.endpoint.ip = config.advertise_host
            info.grpc_endpoint.port = info.endpoint.port = port
            directory = EtcdDirectory(protocol, settings.etcd, ttl=config.lease_ttl_sec)
            stack.push_async_callback(directory.close)
            await directory.register(info)
            keepalive = asyncio.create_task(directory.maintain(info), name="trade-etcd-lease")
            stack.callback(keepalive.cancel)

            logger.info(
                "trade ready node_id=%d zone=%d grpc=%s:%d ttl=%d track=%s",
                info.node_id,
                config.zone_id,
                config.advertise_host,
                port,
                config.lease_ttl_sec,
                config.release_track,
            )
            done, _ = await asyncio.wait(
                {keepalive, asyncio.ensure_future(stop.wait())},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if keepalive in done:
                keepalive.result()
    finally:
        signal.signal(signal.SIGTERM, previous)
