"""match（含 team）节点生命周期：建池验表 -> 装配 5 组 gRPC 服务 -> 双节点 etcd 注册 -> 优雅下线。

支持 release_track = stable | canary：
- stable：运行全部后台循环（``MatchServer.background_loops``），各副本只做归自己的片（``work_owner``）；
- canary：响应客户端 RPC 与数据面补签，后台只给自己收到的可疑对局取证。
"""

from __future__ import annotations

import asyncio
import functools
import hashlib
import logging
import signal
import time
import uuid
from contextlib import AsyncExitStack

from ..asset_redelivery import OwnedShards
from ..cluster import EtcdDirectory, KafkaCommands, owned_work_shards
from ..data.id_segments import IdSegments
from ..grpc_runtime import GrpcClient, serve_grpc
from ..kill_switch import EtcdKillSwitch, KillSwitch
from ..login.caller_auth import CallerVerifier
from ..nodes.scene_mail_outbox import DiscoveredClient
from ..ops.schemamigrate import require_schema
from ..player_locator.store import open_player_redis
from ..protocol import Protocol
from ..rank.reward_worker import GrpcMailAdminClient
from ..settings import Settings
from ..tip_axis import FAULT_TIPS
from .battle_scripts import BattleScriptManager
from .battle_pods import in_cluster
from .config import MatchConfig
from .featured import RedisFeatured
from .gather import (
    EtcdBattleNodeResolver,
    GatherPipeline,
    GrpcEndpointPool,
    Matchmaker,
    MemoryPresenceProvider,
    StaticBattleNodeResolver,
)
from .jianghu_remote import ServiceCall, connect_jianghu
from .match_service import MatchGrpcService, MatchServer
from .metrics import LOOPS, OUTBOX_LOOP
from .model import CHAT_NODE_TYPE, FRIEND_NODE_TYPE, GUILD_NODE_TYPE, MATCH_NODE_TYPE, TEAM_NODE_TYPE
from .outbound import GrpcPlayerDirectory, GrpcRoleStates, GrpcTextGuard
from .outbox import OutcomeOutboxWorker
from .presence import RedisPresenceProvider
from .ranked import RankedManager, _default_config_tables
from .rating import RankOutboxPublisher
from .retention import MatchRetention
from .rows import GlobalPolicyRow
from .spectate import SpectateManager
from .spectate_chat import RedisSpectateChatHub, SpectateChatManager
from .spectate_cheer import MemoryCheerStore, RedisCheerStore, SpectateCheerHub
from .sql_store import SqlMatchStore, open_pool
from .store import MatchStore, MemoryMatchStore
from .table_checks import check_match_tables
from .team_service import KafkaTeamNotifier, NullTeamNotifier, TeamGrpcService
from .team_voice import TeamVoiceConfig, TeamVoiceIssuer
from .tournament import TournamentManager, gm_client_rpcs_allowed

logger = logging.getLogger(__name__)


async def ensure_global_policy(store: MatchStore, config: MatchConfig) -> None:
    """同一套库上的全部副本必须用同一组撮合口径：成局事务按本进程的配置复核，两边不一样会互相推翻。

    第一个起来的副本登记摘要，之后对不上的拒绝启动；要改口径得先停掉全部副本、删掉这一行。
    """
    parts = (
        "match-global-policy/py1", config.hard_latency_ms, config.probe_ttl_sec, config.require_network_probe,
        config.queue_ttl_sec, config.challenge_ttl_sec, config.allow_cross_zone, config.offline_hosted_pvp,
    )
    digest = hashlib.sha256(repr(parts).encode()).digest()
    row = await store.run_row_tx(lambda tx: tx.lock_row(GlobalPolicyRow(policy_id=1, contract_digest=digest)))
    if row.contract_digest != digest:
        raise ValueError("match global policy differs from the other replicas on this database; stop them all before changing it")


def _require_production_dependencies(config: MatchConfig) -> None:
    """缺了这些就别起来：没审过的字会上屏，玩家领不到奖、收不到结算，论剑赛季到期封不了榜。只有开发、测试档放行。"""
    if gm_client_rpcs_allowed():
        return
    required = (
        "data_service", "role_fence_secret", "content_guard", "mail_service", "mail_secret", "redis", "player_inbox",
        "player_inbox_secret", "rank_endpoint", "rank_secret",
    )
    missing = [name for name in required if not getattr(config, name)]
    if missing:
        raise ValueError(f"match node is missing required settings outside dev/test run mode: {', '.join(missing)}")


async def _close_pool(pool) -> None:
    pool.close()
    await pool.wait_closed()


async def open_service(
    config: MatchConfig,
    protocol: Protocol,
    stack: AsyncExitStack,
    *,
    gate_verifier: CallerVerifier | None = None,
    store: MatchStore | None = None,
    etcd_directory: EtcdDirectory | None = None,
    node_uuid: str = "",
) -> MatchServer:
    """装配存储、发现、Kafka 通知、发件箱与全部 5 组 gRPC 服务（尚未监听端口）；配表不合法就不装配。

    ``node_uuid`` 是本副本登记匹配节点用的实例号，后台活按它分工；不给就什么活都归本副本。
    """
    check_match_tables(_default_config_tables())
    if store is None:
        pool = await open_pool(
            host=config.mysql_host,
            port=config.mysql_port,
            user=config.mysql_user,
            password=config.mysql_password,
            database=config.mysql_database,
            maxsize=config.max_open_conn,
            minsize=config.min_open_conn,
        )
        stack.push_async_callback(_close_pool, pool)
        if not config.data_service:
            raise ValueError("match needs data_service: it mints battle_id, challenge_id and team_id")
        id_client = GrpcClient(config.data_service, timeout=2.0)
        stack.push_async_callback(id_client.close)
        sql_store = SqlMatchStore(pool, protocol, next_id=IdSegments.remote(protocol, id_client.call, "battle"))
        await require_schema(pool, "match")
        store = sql_store
        await ensure_global_policy(sql_store, config)
    if etcd_directory is not None and node_uuid:
        @functools.cache  # 每类活一份成员表缓存
        def owned_shards(kind: str) -> OwnedShards:
            return OwnedShards(lambda: owned_work_shards(etcd_directory, MATCH_NODE_TYPE, node_uuid, kind))

        store.owned_work = lambda kind: owned_shards(kind)()

    rpc_pool = GrpcEndpointPool(default_timeout=config.request_budget_sec)
    stack.push_async_callback(rpc_pool.close)

    def client(endpoint: str, timeout: float) -> GrpcClient:
        opened = GrpcClient(endpoint, timeout=timeout, enable_retries=False)
        stack.push_async_callback(opened.close)
        return opened

    directory = None
    if config.data_service:
        data_service = client(config.data_service, 1.0)
        directory = GrpcPlayerDirectory(protocol, data_service.call)
        if config.role_fence_secret:
            store.role_states = GrpcRoleStates(protocol, data_service.call, config.role_fence_secret)
    redis = None
    if config.redis:
        redis = open_player_redis(config.redis, cluster=config.redis_cluster)
        stack.push_async_callback(redis.aclose)
        if isinstance(store, SqlMatchStore):
            store.featured = RedisFeatured(redis)

    if etcd_directory is not None and redis is not None:
        battle_nodes = EtcdBattleNodeResolver(etcd_directory)
        presence = RedisPresenceProvider(
            protocol, redis, etcd_directory.lookup, directory.batch_get_player_display if directory is not None else None
        )
    else:  # 没有节点登记与会话目录就只能单机调试
        battle_nodes = StaticBattleNodeResolver() if etcd_directory is None else EtcdBattleNodeResolver(etcd_directory)
        presence = MemoryPresenceProvider()

    kafka_commands: KafkaCommands | None = None
    publish_result = None
    team_notifier = NullTeamNotifier()
    if config.kafka:
        kafka_commands = KafkaCommands(
            config.kafka,
            partitions=config.kafka_partitions,
            generation=config.kafka_generation,
        )
        await kafka_commands.start()
        stack.push_async_callback(kafka_commands.close)

        async def _publish_command(role: str, node_id: int, player_id: int, command) -> None:
            await kafka_commands.publish(role, node_id, command, key=str(player_id).encode())

        team_notifier = KafkaTeamNotifier(protocol, presence, _publish_command)

        async def _pub_result(battle_id: int, raw_payload: bytes) -> None:
            await kafka_commands.producer.send_and_wait(
                config.result_topic,
                value=raw_payload,
                key=str(battle_id).encode("utf-8"),
            )

        publish_result = _pub_result

    inbox_call = None
    if config.player_inbox:
        inbox_client = GrpcClient(config.player_inbox, timeout=3.0, enable_retries=False)
        stack.push_async_callback(inbox_client.close)
        inbox_call = inbox_client.call

    rank_call = None
    if config.rank_endpoint:
        rank_client = GrpcClient(config.rank_endpoint, timeout=3.0, enable_retries=False)
        stack.push_async_callback(rank_client.close)
        rank_call = rank_client.call

    gather = GatherPipeline(protocol, store, config, rpc_pool, presence, battle_nodes)
    matchmaker = Matchmaker(protocol, store, config, gather, battle_nodes)
    outbox = OutcomeOutboxWorker(
        protocol,
        store,
        inbox_call=inbox_call,
        inbox_secret=config.player_inbox_secret,
        publish_result=publish_result,
        interval_sec=config.outbox_interval_sec,
    )
    rank_publisher = RankOutboxPublisher(
        protocol,
        store,
        rank_call=rank_call,
        rank_secret=config.rank_secret,
        interval_sec=config.rank_publish_interval_sec,
    )
    spectate = SpectateManager(protocol, store, config, rpc_pool, presence)
    battle_scripts = BattleScriptManager(protocol, store)
    ranked = RankedManager(protocol, store)

    text_guard = GrpcTextGuard(protocol, client(config.content_guard, 1.5).call) if config.content_guard else None
    tournament = TournamentManager(
        protocol,
        store,
        cheers=SpectateCheerHub(protocol, RedisCheerStore(redis, protocol) if redis is not None else MemoryCheerStore()),
        directory=directory,
        content_guard=text_guard,
        presence=presence,
        mail_client=GrpcMailAdminClient(protocol, client(config.mail_service, 2.0)) if config.mail_service else None,
        mail_secret=config.mail_secret,
        hard_latency_ms=config.hard_latency_ms,
        probe_required=config.require_network_probe,
        gm_enabled=gm_client_rpcs_allowed(),
    )
    jianghu = None
    if etcd_directory is not None:
        def discovered(node_type: int) -> ServiceCall:
            found = DiscoveredClient(etcd_directory, node_type)
            stack.push_async_callback(found.close)
            return found.call

        jianghu = connect_jianghu(
            protocol, store, presence, call_friend=discovered(FRIEND_NODE_TYPE), call_guild=discovered(GUILD_NODE_TYPE),
            call_chat=discovered(CHAT_NODE_TYPE), call_scene=rpc_pool.call,
        )
    else:
        logger.warning("jianghu duels disabled: friend, guild and chat nodes cannot be discovered without etcd")
    spectate_chat = SpectateChatManager(
        protocol,
        store,
        config.spectate_chat,
        hub=RedisSpectateChatHub(redis, protocol) if redis is not None else None,
        content_guard=text_guard.review_chat if text_guard is not None else None,
        display_name_lookup=tournament.public_name,
    )

    verifier = gate_verifier if gate_verifier is not None else CallerVerifier.from_env()
    team_svc = TeamGrpcService(
        protocol,
        store,
        config,
        gate_verifier=verifier,
        presence=presence,
        battle_nodes=battle_nodes,
        gather=gather,
        notifier=team_notifier,
        ranked=ranked,
        outbox=outbox,
        voice=TeamVoiceIssuer(TeamVoiceConfig.from_env(production=not gm_client_rpcs_allowed())),
    )
    match_svc = MatchGrpcService(
        protocol,
        store,
        config,
        gate_verifier=verifier,
        presence=presence,
        battle_nodes=battle_nodes,
        gather=gather,
        spectate=spectate,
        battle_scripts=battle_scripts,
        ranked=ranked,
        tournament=tournament,
        jianghu=jianghu,
        spectate_chat=spectate_chat,
        outbox=outbox,
        notifier=team_notifier,
    )
    server = MatchServer(
        protocol=protocol,
        store=store,
        config=config,
        match_service=match_svc,
        team_service=team_svc,
        gather=gather,
        matchmaker=matchmaker,
        outbox=outbox,
        spectate=spectate,
        rank_publisher=rank_publisher,
        retention=MatchRetention(protocol, store) if isinstance(store, SqlMatchStore) else None,
    )
    if (pods := in_cluster(config.battle_pod_namespace)) is not None:
        server.recovery.pod_gone = pods.gone
    stack.push_async_callback(server.close)
    return server


async def run(settings: Settings) -> None:
    """运行 match（含 team）节点直至收到 SIGTERM，或任一节点号被别的进程接走。"""
    protocol = Protocol()
    config = MatchConfig.from_settings(settings)
    _require_production_dependencies(config)
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    previous = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, lambda *_: loop.call_soon_threadsafe(stop.set))
    try:
        async with AsyncExitStack() as stack:
            launch_ts = int(time.time())
            match_info = protocol.message(
                "NodeInfo",
                node_id=config.node_id,
                node_type=MATCH_NODE_TYPE,
                zone_id=config.zone_id,
                launch_time=launch_ts,
                node_uuid=str(uuid.uuid4()),
                physical_region=config.physical_region,
                release_track=config.release_track,
                protocol_type=1,
            )
            team_info = protocol.message(
                "NodeInfo",
                node_id=config.team_node_id,
                node_type=TEAM_NODE_TYPE,
                zone_id=config.zone_id,
                launch_time=launch_ts,
                node_uuid=str(uuid.uuid4()),
                physical_region=config.physical_region,
                release_track=config.release_track,
                protocol_type=1,
            )

            discovery = EtcdDirectory(protocol, config.etcd, ttl=config.lease_ttl_sec) if config.etcd else None
            if discovery is not None:
                stack.push_async_callback(discovery.close)

            match_server = await open_service(
                config, protocol, stack, etcd_directory=discovery, node_uuid=match_info.node_uuid
            )

            kill_switch = KillSwitch(protocol, match_info)
            if config.etcd:
                etcd_ks = EtcdKillSwitch(protocol, config.etcd, kill_switch)
                etcd_ks.start()
                stack.push_async_callback(etcd_ks.close)

            grpc_server, port = await serve_grpc(
                protocol,
                f"{config.host}:{config.grpc_port}",
                match_server.services(),
                kill_switch=kill_switch,
                pass_context=True,
                error_code_faults=FAULT_TIPS,  # 匹配服的 error_code 也是 tip 码
            )
            stack.push_async_callback(grpc_server.stop, max(3.0, config.request_budget_sec))

            loops = [
                asyncio.create_task(
                    loop(OUTBOX_LOOP.following(stop) if name == "outbox" else LOOPS.following(stop, point=name)), name=f"match-{name}")
                for name, loop in match_server.background_loops().items()
            ]

            async def drain_loops() -> None:
                """让手上的一轮和正在开的局走完，超时才打断，剩下的由别的副本接着走。"""
                stop.set()
                _, running = await asyncio.wait(loops, timeout=config.request_budget_sec)
                for task in running:
                    task.cancel()

            stack.push_async_callback(drain_loops)
            if not config.runs_global_background:
                logger.info("match release_track=%s: global background loops stay on the stable replicas", config.release_track)

            wait_set: set[asyncio.Task] = {asyncio.create_task(stop.wait(), name="match-stop-wait")}
            if config.etcd:
                # 双注册：先注册 TeamNodeService(10)，再注册 MatchNodeService(16)；退出时 LIFO 先注销 Match 再注销 Team
                for role_name, info in (("team", team_info), ("match", match_info)):
                    info.grpc_endpoint.ip = info.endpoint.ip = config.advertise_host
                    info.grpc_endpoint.port = info.endpoint.port = port
                    reg_dir = EtcdDirectory(protocol, config.etcd, ttl=config.lease_ttl_sec)
                    stack.push_async_callback(reg_dir.close)
                    await reg_dir.register(info)
                    ka = asyncio.create_task(reg_dir.maintain(info), name=f"match-{role_name}-etcd-lease")
                    stack.callback(ka.cancel)
                    wait_set.add(ka)

            logger.info(
                "match service ready match_node=%d team_node=%d zone=%d track=%s grpc=%s:%d background=%s",
                match_info.node_id,
                team_info.node_id,
                config.zone_id,
                config.release_track,
                config.advertise_host,
                port,
                config.runs_global_background,
            )
            done, pending = await asyncio.wait(wait_set, return_when=asyncio.FIRST_COMPLETED)
            stop.set()
            for t in pending:
                t.cancel()
            for t in done:
                if not t.cancelled():
                    exc = t.exception()
                    if exc is not None:
                        raise exc
    finally:
        signal.signal(signal.SIGTERM, previous)
