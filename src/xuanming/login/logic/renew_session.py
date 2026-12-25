"""RenewSession, sent by the gate for live connections (Go ``renewsessionlogic.go``)."""

import logging

from ...grpc_runtime import GrpcUnavailable
from .. import gate_commands, login_session, session_fence, tips

logger = logging.getLogger(__name__)


async def run(ctx, request, details):
    response = ctx.protocol.message("loginpb.RenewSessionResponse")
    conn = session_fence.connection_of(details)
    if conn is None:
        return response
    ttl_ms = ctx.config.session_ttl_ms
    try:
        kept = await login_session.renew(ctx.login_redis, conn, ttl_ms)
    except Exception as error:
        logger.exception("RenewSession 失败，gate 稍后重试 session=%s", conn)
        raise GrpcUnavailable("login session renewal unavailable, retry later") from error
    if not kept:
        # 账本里若还留着它（绑定半途失败的），现在收尾，不等租约到期
        if ctx.anti_addiction is not None:
            await ctx.anti_addiction.end_session(conn)
        return response
    if ctx.anti_addiction is not None:
        await _renew_watched(ctx, conn, details)
    response.renewed = True
    response.renew_after_seconds = max(1, ttl_ms // 3000)
    return response


async def _renew_watched(ctx, conn: str, details) -> None:
    """给防沉迷账本里的会话顺延租约，并兜底未成年人的截止时刻。

    到点断开由 gate 自己做，不依赖 login。过了截止时刻续租还能送到，说明那台 gate 没关它：这里补一次踢线并打 ERROR。
    账本读不了时不踢：续租会重试，截止时刻下一次还在。
    """
    aa = ctx.anti_addiction
    try:
        deadline_ms = await aa.ledger.renew(conn)
    except Exception:
        logger.exception("[anti-addiction] renew session lease failed, retried on the next renewal session=%s", conn)
        return
    if not deadline_ms or aa.now().timestamp() * 1000 < deadline_ms:
        return
    logger.error("[anti-addiction] a minor is still connected past the play deadline, the gate did not close it; "
                 "kicking session=%s deadline_ms=%d", conn, deadline_ms)
    try:
        await ctx.send_gate(gate_commands.kick_player(
            ctx.protocol, str(details.gate_node_id), details.gate_instance_id, details.session_id,
            details.player_id, 0, reason_tip=tips.MINOR_PLAY_TIME_OVER), details.player_id)
    except Exception:
        logger.exception("[anti-addiction] backstop kick failed session=%s", conn)
