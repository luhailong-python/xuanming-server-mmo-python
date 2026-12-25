import argparse
import asyncio
import base64
import importlib
import json
import logging
import signal
import sys
from pathlib import Path

from . import metrics
from .nodes.gate import issue_gate_ticket
from .ops.startup_checks import check_clock, raise_open_file_limit
from .protocol import Protocol
from .runtime import Runtime
from .settings import Settings, secret

logger = logging.getLogger(__name__)

# 服务子命令 -> 提供 ``run(settings)`` 的模块
SERVICES = {
    "data-service": "data_service.node", "router": "client_rpc_router.node", "db": "db.node",
    "player-locator": "player_locator.node", "player-inbox": "player_inbox.node",
    "scene-manager": "scene_manager.node", "match": "match.node", "content-guard": "content_guard.node",
    "chat": "chat.node", "mail": "mail.node", "rank": "rank.node", "friend": "friend.node", "payment": "payment.node",
    "trade": "trade.node", "guild": "guild.node", "mall-game": "mall_game.node", "gm-admin": "gm_admin.node",
    "config-node": "config_node.node", "satoken-auth": "satoken_auth.node",
}

ROLES = ("local", "gate", "scene", "battle", "login")  # ``run`` 起的节点
REPAIR_COMMANDS = ("assetopfix", "commercefix", "formationfix", "mailadmin", "create-residual")


async def with_metrics(service: str, settings: Settings, work) -> None:
    """过启动门槛，在管理端口上开 ``/metrics``（配了才开），再跑这个进程的服务。"""
    if unknown := settings.metrics_listen_addr.keys() - {*SERVICES, *ROLES}:  # 名字写错的那个服务会悄悄没有指标
        raise ValueError(f"metrics_listen_addr has unknown services: {sorted(unknown)}")
    raise_open_file_limit(service, {
        "gate": settings.max_gate_connections, "battle": settings.max_battle_connections, "scene": 0,
    }.get(service))
    await check_clock(service)
    async with metrics.serving(metrics.listen_address(service, settings.metrics_listen_addr)):
        await work()


async def run(args) -> None:
    settings = Settings.load(args.config)
    await with_metrics(args.role, settings, lambda: run_nodes(args.role, settings))


async def run_nodes(role: str, settings: Settings) -> None:
    runtime = Runtime(settings, role)
    loop = asyncio.get_running_loop()
    previous = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGTERM, lambda *_: loop.call_soon_threadsafe(runtime.request_shutdown))
    try:
        async with runtime:
            infos = [node.info for node in (runtime.gate, runtime.scene) if node]
            infos.extend(info for info in (runtime.battle_info, runtime.login_info) if info)
            for info in infos:
                logger.info(
                    "节点就绪 type=%d zone=%d node_id=%d tcp=%s:%d grpc_port=%d",
                    info.node_type, info.zone_id, info.node_id, info.endpoint.ip,
                    info.endpoint.port, info.grpc_endpoint.port,
                )
            await runtime.wait()
    finally:
        signal.signal(signal.SIGTERM, previous)


def main() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="玄冥 Python 服务端")
    parser.add_argument("--log-level", choices=("DEBUG", "INFO", "WARNING", "ERROR"), default="INFO")
    commands = parser.add_subparsers(dest="command", required=True)
    server = commands.add_parser("run", help="启动服务端节点")
    server.add_argument("role", choices=("local", "gate", "scene", "battle", "login"))
    server.add_argument("--config", type=Path)
    commands.add_parser("smoke", help="用真实 TCP 与 gRPC 运行本地端到端验证")
    ticket = commands.add_parser("gate-ticket", help="使用本机设置的密钥签发开发 Gate 票据")
    ticket.add_argument("--config", type=Path)
    portal = commands.add_parser("portal", help="启动 HTTP 门户")
    portal.add_argument("--config", type=Path, required=True)
    data_service = commands.add_parser("data-service", help="启动 data_service（账号目录/路由/名字/号段）")
    data_service.add_argument("--config", type=Path, required=True)
    router = commands.add_parser("router", help="启动 client_rpc_router（Gate 客户端 RPC 路由服务）")
    router.add_argument("--config", type=Path, required=True)
    db_cmd = commands.add_parser("db", help="启动 db（PlayerStore 玩家存档服务）")
    db_cmd.add_argument("--config", type=Path, required=True)
    locator_cmd = commands.add_parser("player-locator", help="启动 player_locator（玩家在线态与租约定位服务）")
    locator_cmd.add_argument("--config", type=Path, required=True)
    inbox_cmd = commands.add_parser("player-inbox", help="启动 player_inbox（玩家可靠收件箱服务）")
    inbox_cmd.add_argument("--config", type=Path, required=True)
    sm_cmd = commands.add_parser("scene-manager", help="启动 scene_manager（场景生命周期与路由调度服务）")
    sm_cmd.add_argument("--config", type=Path, required=True)
    match_cmd = commands.add_parser("match", help="启动 match（组队、匹配、战斗房间分配与结算协调服务）")
    match_cmd.add_argument("--config", type=Path, required=True)
    cg_cmd = commands.add_parser("content-guard", help="启动 content_guard（文本敏感词与广告审核服务）")
    cg_cmd.add_argument("--config", type=Path, required=True)
    chat_cmd = commands.add_parser("chat", help="启动 chat（世界与私聊权威服务）")
    chat_cmd.add_argument("--config", type=Path, required=True)
    mail_cmd = commands.add_parser("mail", help="启动 mail（邮件与附件发放服务）")
    mail_cmd.add_argument("--config", type=Path, required=True)
    rank_cmd = commands.add_parser("rank", help="启动 rank（排行榜与结算发奖服务）")
    rank_cmd.add_argument("--config", type=Path, required=True)
    friend_cmd = commands.add_parser("friend", help="启动 friend（好友关系、黑名单与在线推荐服务）")
    friend_cmd.add_argument("--config", type=Path, required=True)
    payment_cmd = commands.add_parser("payment", help="启动 payment（充值意图、渠道回调与退款服务）")
    payment_cmd.add_argument("--config", type=Path, required=True)
    trade_cmd = commands.add_parser("trade", help="启动 trade（聚宝斋目录、寄售/市集/拍卖与资产交割服务）")
    trade_cmd.add_argument("--config", type=Path, required=True)
    guild_cmd = commands.add_parser("guild", help="启动 guild（公会、成员权限、排行与活动服务）")
    guild_cmd.add_argument("--config", type=Path, required=True)
    mall_cmd = commands.add_parser("mall-game", help="启动 mall_game（官方固定价商城、交付/退款/扣回与 RMB 寄售服务）")
    mall_cmd.add_argument("--config", type=Path, required=True)
    gm_cmd = commands.add_parser("gm-admin", help="启动 gm_admin（GM 后台邮件活动、在线玩家命令与审计服务）")
    gm_cmd.add_argument("--config", type=Path, required=True)
    cfg_cmd = commands.add_parser("config-node", help="启动 config_node（配置表只读查询与热重载 HTTP 服务）")
    cfg_cmd.add_argument("--config", type=Path, required=True)
    satoken_cmd = commands.add_parser("satoken-auth", help="启动 satoken_auth（Sa-Token 登录、OAuth 与 dev 登录门禁服务）")
    satoken_cmd.add_argument("--config", type=Path, required=True)
    migrate_cmd = commands.add_parser("schemamigrate", help="校验并执行全库 SQL Schema 幂等迁移", add_help=False)
    sync_cmd = commands.add_parser("table-sync", help="打包、校验或解包配置表与指针文件", add_help=False)
    commands.add_parser("kafka-topics", help="按契约预建并核对 Kafka topic（部署时在服务启动前跑一次）", add_help=False)
    dbcheck_cmd = commands.add_parser("dbcheck", help="只读巡检全库表登记、清理索引、容量、大字段与出箱积压", add_help=False)
    commands.add_parser("identitykeygen", help="生成 Ed25519 内部调用身份密钥对", add_help=False)
    commands.add_parser("password-admin", help="管理 login 口令账号凭据（哈希/校验/设置/禁用）", add_help=False)
    commands.add_parser("lexicon", help="校验与检查 content_guard 敏感词库", add_help=False)
    commands.add_parser("merge-zone", help="校验并执行合服路由计划（zone_merged_into）", add_help=False)
    commands.add_parser("data-consistency-check", help="只读跨库一致性巡检（路由/角色/邮件/公会排行）", add_help=False)
    commands.add_parser("kafka-dlq", help="巡检与规划 Kafka 死信队列（DLQ）重放", add_help=False)
    commands.add_parser("devpay-notify", help="签名并发送本地开发支付回调（devpay）", add_help=False)
    commands.add_parser("battle-script-review", help="审核待审批战斗脚本（list/approve/reject）", add_help=False)
    commands.add_parser("assetopfix", help="按已提交账本人工终结卡死的帮会、交易资产指令", add_help=False)
    commands.add_parser("commercefix", help="查看与处置转人工的交易合同", add_help=False)
    commands.add_parser("formationfix", help="查看与终止永久 UNKNOWN 的全球成局", add_help=False)
    commands.add_parser("mailadmin", help="以 admin 身份发个人、系统邮件，导入与封存活动名单", add_help=False)
    commands.add_parser("create-residual", help="核对并修复时间点恢复之后的建角残留", add_help=False)
    commands.add_parser("robot", help="纯 Python 压测与端到端冒烟机器人客户端", add_help=False)
    commands.add_parser("table-export", help="纯 Python Excel/CSV/JSON 导表与校验工具", add_help=False)
    commands.add_parser("dbmove", help="物理分库在线搬迁、分片回填、校验和核对与切流工具", add_help=False)
    commands.add_parser("navmesh-baker", help="纯 Python 导航网格/手绘平面烘焙、校验与寻路查询工具", add_help=False)
    commands.add_parser("battle-art-gen", help="纯标准库 PNG 战斗美术与特效素材生成器", add_help=False)
    args, extra = parser.parse_known_args()
    passthrough_commands = (
        "schemamigrate",
        "kafka-topics",
        "table-sync",
        "dbcheck",
        "identitykeygen",
        "password-admin",
        "lexicon",
        "merge-zone",
        "data-consistency-check",
        "kafka-dlq",
        "devpay-notify",
        "battle-script-review",
        *REPAIR_COMMANDS,
        "robot",
        "table-export",
        "dbmove",
        "navmesh-baker",
        "battle-art-gen",
    )
    if args.command not in passthrough_commands and extra:
        parser.error(f"unrecognized arguments: {' '.join(extra)}")
    logging.basicConfig(
        level=getattr(logging, args.log_level), format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        if args.command == "smoke":
            from .smoke import smoke

            for result in asyncio.run(smoke()):
                print(result)
        elif args.command == "gate-ticket":
            settings = Settings.load(args.config)
            settings.validate("local")
            request = issue_gate_ticket(
                Protocol(), settings.gate.node_id, settings.zone_id, secret("MMORPG_GATE_TOKEN_SECRET"),
            )
            print(json.dumps({
                "payload_b64": base64.b64encode(request.payload).decode(),
                "signature_hex": request.signature.decode(),
            }))
        elif args.command == "portal":
            from .portal import load_settings, run_portal

            asyncio.run(run_portal(load_settings(args.config)))
        elif args.command in SERVICES:
            node = importlib.import_module(f".{SERVICES[args.command]}", __package__)
            settings = Settings.load(args.config)
            asyncio.run(with_metrics(args.command, settings, lambda: node.run(settings)))
        elif args.command == "schemamigrate":
            from .ops.schemamigrate import main as run_schemamigrate

            raise SystemExit(run_schemamigrate(extra))
        elif args.command == "kafka-topics":
            from .ops.kafka_topics import main as run_kafka_topics

            raise SystemExit(run_kafka_topics(extra))
        elif args.command == "table-sync":
            from .ops.table_sync import main as run_table_sync

            raise SystemExit(run_table_sync(extra))
        elif args.command == "dbcheck":
            from .ops.dbcheck import main as run_dbcheck

            raise SystemExit(run_dbcheck(extra))
        elif args.command in (
            "identitykeygen",
            "password-admin",
            "lexicon",
            "merge-zone",
            "data-consistency-check",
            "kafka-dlq",
            "devpay-notify",
            "battle-script-review",
            *REPAIR_COMMANDS,
        ):
            from .ops.admin_cli import main as run_admin_cli

            raise SystemExit(run_admin_cli([args.command, *extra]))
        elif args.command == "robot":
            from .robot.cli import main as run_robot

            raise SystemExit(run_robot(extra))
        elif args.command == "table-export":
            from .ops.table_exporter import main as run_table_export

            raise SystemExit(run_table_export(extra))
        elif args.command == "dbmove":
            from .ops.dbmove import main as run_dbmove

            raise SystemExit(run_dbmove(extra))
        elif args.command == "navmesh-baker":
            from .ops.navmesh_baker import main as run_navmesh_baker

            raise SystemExit(run_navmesh_baker(extra))
        elif args.command == "battle-art-gen":
            from .ops.battle_art_gen import main as run_battle_art_gen

            raise SystemExit(run_battle_art_gen(extra))
        else:
            asyncio.run(run(args))
    except KeyboardInterrupt:
        return


if __name__ == "__main__":
    main()
