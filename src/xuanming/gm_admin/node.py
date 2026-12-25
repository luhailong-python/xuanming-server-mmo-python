"""gm_admin 节点生命周期：配置校验 -> 打开存储与下游客户端 -> 启动 HTTP 服务 -> 优雅 SIGTERM 关闭。"""

from __future__ import annotations

import asyncio
import logging
import signal
from contextlib import AsyncExitStack

from aiohttp import web

from ..ops.schemamigrate import require_schema
from ..payment.channel_crypto import ChannelHttpClient
from ..protocol import Protocol
from ..settings import Settings
from .app import READY_STATE_KEY, create_gm_app
from .clients import GameServicesClient
from .config import GmAdminConfig
from .journal import BaseGmJournal, MemoryGmJournal, SqlGmJournal, open_pool
from .ops import GameOpsClient
from .sso import GmSso, OidcProvider

logger = logging.getLogger(__name__)


async def _close_pool(pool) -> None:
    pool.close()
    await pool.wait_closed()


async def run(settings: Settings, *, environ=None) -> None:
    """运行 gm_admin HTTP 管理节点直到收到停止信号。"""
    config = GmAdminConfig.from_settings(settings, environ=environ)
    protocol = Protocol()
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    previous_sigterm = signal.getsignal(signal.SIGTERM)
    previous_sigint = signal.getsignal(signal.SIGINT)

    def _request_shutdown(*_args) -> None:
        loop.call_soon_threadsafe(stop_event.set)

    signal.signal(signal.SIGTERM, _request_shutdown)
    signal.signal(signal.SIGINT, _request_shutdown)

    try:
        async with AsyncExitStack() as stack:
            journal: BaseGmJournal
            journal_options = {"dual_control": config.dual_control_enforced, "approval_ttl_hours": config.approval_ttl_hours}
            sso = None
            if config.use_memory_journal:
                journal = MemoryGmJournal(**journal_options)
            else:
                pool = await open_pool(
                    host=config.mysql_host,
                    port=config.mysql_port,
                    user=config.mysql_user,
                    password=config.mysql_password,
                    database=config.mysql_database,
                    minsize=config.min_open_conn,
                    maxsize=config.max_open_conn,
                    connect_timeout=min(config.sql_timeout_sec, 5.0),
                )
                stack.push_async_callback(_close_pool, pool)
                await require_schema(pool, "gm_admin")
                journal = SqlGmJournal(pool, **journal_options)
                if config.oidc:
                    identity_http = ChannelHttpClient()
                    stack.push_async_callback(identity_http.close)
                    sso = GmSso(pool, OidcProvider(config, identity_http), config)

            services = GameServicesClient(protocol, config)
            stack.push_async_callback(services.close)
            ops = GameOpsClient(protocol, config)
            stack.push_async_callback(ops.close)

            app = create_gm_app(journal, services, config, ops, sso=sso, ready=True)
            runner = web.AppRunner(app, access_log=None)
            await runner.setup()
            stack.push_async_callback(runner.cleanup)

            if not config.dual_control_enforced:
                logger.warning("gm_admin dual control is off: GM commands need no second administrator (native identity mode only)")
            site = web.TCPSite(runner, config.host, config.port)
            await site.start()
            logger.info(
                "gm_admin started host=%s port=%d identity_mode=%s mail_enabled=%s player_commands_enabled=%s trade_enabled=%s ops=%s",
                config.host,
                config.port,
                config.identity_mode,
                services.mail_enabled,
                services.player_commands_enabled,
                ops.enabled("trade"),
                ops.status(),
            )
            await stop_event.wait()
            app[READY_STATE_KEY]["ready"] = False
            logger.info("gm_admin shutting down gracefully")
    finally:
        signal.signal(signal.SIGTERM, previous_sigterm)
        signal.signal(signal.SIGINT, previous_sigint)
