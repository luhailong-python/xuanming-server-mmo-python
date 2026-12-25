"""Login: HTTP 路径（无会话）或经 gate 绑定会话（对应 Go ``loginlogic.go``）。"""

import asyncio
import logging

from .. import keys, login_session, session_fence, tips
from ..auth_providers import AuthProviderUnavailable, AuthResult
from ..directory import REMOVED_APPEARANCE, DirectoryError, Missing
from ..locker import RedisLock
from ..passport import PASSPORT_AUTH_TYPE
from ..password_auth import DevPasswordProvider
from ..queue import ticket_issued_to
from ..tokens import AccessRejected
from . import tip

logger = logging.getLogger(__name__)
_APPEARANCE_RECHECK_SEC = 1.0


class PassportSessionRefused(PermissionError):
    """官方通行证核对不认这次身份令牌：改密之前签的，或者用户被封、被删。"""


def auth_failure_tip(error) -> int:
    if isinstance(error, AuthProviderUnavailable):
        return tips.AUTH_PROVIDER_UNAVAILABLE
    return tips.PASSPORT_CREDENTIAL_CHANGED if isinstance(error, PassportSessionRefused) else tips.ACCOUNT_NOT_FOUND


async def resolve_account(ctx, request) -> AuthResult:
    """根据 ``auth_type`` 认证凭证，供 Login 与 RequestAccountDeletion 复用；失败对应的提示码见 ``auth_failure_tip``。"""
    auth_type = request.auth_type or "password"
    if auth_type == "password":
        provider = ctx.password_provider
        if provider is None:
            provider = DevPasswordProvider(ctx.config.dev_password_secret, ctx.config.dev_password_prefixes)
        account = await provider.validate_password(request.account, request.password)
        return AuthResult(account, auth_type)
    if auth_type == "access_token":
        try:
            data = await ctx.tokens.validate_access(request.auth_token)
        except AccessRejected:
            raise PermissionError("access token invalid") from None
        except Exception as error:
            raise AuthProviderUnavailable("access token lookup failed") from error
        return AuthResult(data.account, data.auth_type)
    identity = await ctx.auth_providers.validate(auth_type, request.auth_token)
    if (auth_type == PASSPORT_AUTH_TYPE and ctx.passport_sessions is not None
            and await ctx.passport_sessions.check_login(identity.account, identity.identity_issued_at)):
        raise PassportSessionRefused("passport credential changed, user forbidden or gone")
    return identity


def _directory_tip(error) -> int:
    return tips.ACCOUNT_NOT_FOUND if isinstance(error, Missing) else tips.ACCOUNT_DATA_LOAD_FAILED


async def run(ctx, request, details):
    protocol, config = ctx.protocol, ctx.config
    response = protocol.message("loginpb.LoginResponse")
    http = details is None or not details.session_id
    if not http and request.auth_type != "access_token" and not config.legacy_gate_login_enabled:
        response.error_message.CopyFrom(tip(protocol, tips.LEGACY_GATE_LOGIN_DISABLED))
        return response
    conn = None
    if not http:
        conn = session_fence.connection_of(details)
        if conn is None:
            response.error_message.CopyFrom(tip(protocol, tips.SESSION_ID_NOT_FOUND))
            return response
    try:
        identity = await resolve_account(ctx, request)
    except (PermissionError, AuthProviderUnavailable) as error:
        logger.log(logging.ERROR if isinstance(error, AuthProviderUnavailable) else logging.INFO,
                   "Authentication failed type=%s err=%s", request.auth_type, error)
        response.error_message.CopyFrom(tip(protocol, auth_failure_tip(error)))
        return response
    account = identity.account
    if not http and not ticket_issued_to(bytes(getattr(details, "ticket_account_digest", b"")), account):
        logger.error("Login rejected: gate ticket issued to another account account=%s session_id=%d",
                     account, int(details.session_id))
        response.error_message.CopyFrom(tip(protocol, tips.GATE_TICKET_ACCOUNT_MISMATCH))
        return response
    lock = RedisLock(ctx.login_redis, keys.account_login_lock_key(account), config.account_lock_ttl_ms)
    try:
        locked = await lock.acquire()
    except Exception:
        logger.exception("Login account lock failed account=%s", account)
        locked = False
    if not locked:
        response.error_message.CopyFrom(tip(protocol, tips.IN_PROGRESS))
        return response
    try:
        return await _login_locked(ctx, request, response, identity, conn)
    finally:
        await lock.release_detached()


async def _login_locked(ctx, request, response, identity, conn):
    protocol, config = ctx.protocol, ctx.config
    account, channel = identity.account, identity.channel
    auth_type = request.auth_type or "password"
    # access_token 只签发给已有账号，目录缺失说明已注销，绝不建回
    try:
        players, real_name_pi, lifecycle = await ctx.data.read_account_with_lifecycle(
            account, auth_type != "access_token",
        )
    except DirectoryError as error:
        response.error_message.CopyFrom(tip(protocol, _directory_tip(error)))
        return response
    if identity.open_id:
        try:
            await ctx.data.upsert_channel_identity(account, channel, identity.open_id)
        except Exception:
            # 记不上不挡登录，但这个账号的名字和发言到下次登录之前只过本地词库、不送平台审核
            logger.exception("[channel-identity] upsert failed account=%s channel=%s", account, channel)

    if conn is None:
        response.account_deletion_state = int(lifecycle.deletion_state)
        response.account_deletion_execute_after = int(lifecycle.deletion_execute_after_ms // 1000)
        response.previous_account_deleted_at = int(lifecycle.previous_deleted_ms // 1000)
        if auth_type != "access_token":
            try:
                pair = await ctx.tokens.issue(account, auth_type, identity_issued_at=identity.identity_issued_at)
            except Exception:
                logger.exception("Issue token pair failed account=%s", account)
                response.error_message.CopyFrom(tip(protocol, tips.TOKEN_ISSUE_FAILED))
                return response
            _fill_tokens(response, pair)
        if ctx.anti_addiction is not None:
            pi = real_name_pi
            if not pi and ctx.anti_addiction.self_managed(channel):
                pi = await ctx.anti_addiction.real_name.resolve_pending(account)
            verdict = ctx.anti_addiction.evaluate(channel, pi)
            if verdict.status is not None:
                response.anti_addiction.CopyFrom(verdict.status)
        response.players.extend(await _role_list(ctx, account, players))
        return response

    # gate 绑定路径：防沉迷拦截必须在写 login_session 之前执行（拒绝时不留登录态）
    verdict = None
    if ctx.anti_addiction is not None:
        verdict = ctx.anti_addiction.evaluate(channel, real_name_pi)
        if verdict.status is not None:
            response.anti_addiction.CopyFrom(verdict.status)
        if verdict.reject_tip:
            logger.info("Login rejected by anti-addiction account=%s channel=%s tip=%d",
                        account, channel, verdict.reject_tip)
            response.error_message.CopyFrom(tip(protocol, verdict.reject_tip))
            return response

    redis = ctx.login_redis
    await login_session.prune_stale_devices(redis, account)
    try:
        # 设备数在写任何东西之前查：超限被拒的连接不能留下登录态、占住设备名额，也不该向国家系统报上线。
        if not await login_session.device_allowed(redis, account, conn, config.max_devices_per_account):
            response.error_message.CopyFrom(tip(protocol, tips.TOO_MANY_DEVICES))
            return response
        # 之后的步骤失败时不撤账本里这条登记：连接还在，它断开或再登录时自然收尾。
        if verdict is not None:
            await ctx.anti_addiction.begin_session(conn, verdict)
        if not await session_fence.commit_login(redis, conn, account, config.session_ttl_ms):
            # 连接已断开，断线通知已经处理过、不会再来，账本里刚登记的那条在这里收尾
            if verdict is not None:
                await ctx.anti_addiction.end_session(conn)
            response.error_message.CopyFrom(tip(protocol, tips.SESSION_NOT_FOUND))
            return response
        await login_session.register_device(redis, account, conn, config.session_ttl_ms)
    except Exception:
        logger.exception("Login commit failed account=%s session=%s", account, conn)
        response.error_message.CopyFrom(tip(protocol, tips.REDIS_SET_FAILED))
        return response
    if auth_type != "access_token":
        try:
            _fill_tokens(response, await ctx.tokens.issue(account, auth_type,
                                                          identity_issued_at=identity.identity_issued_at))
        except Exception:
            # gate 路径上会话已绑定，发票失败不回滚绑定
            logger.exception("Issue token pair failed on gate path account=%s", account)
    response.players.extend(await _role_list(ctx, account, players))
    return response


async def _role_list(ctx, account: str, players) -> list:
    """选角列表。目录里的外观只是存档的副本：不列出删除名单里的外观之前，先向存档对一次账。

    副本停在后来被删的旧外观上时，角色进不去就不会载入，scene 的对账也跑不到，这个错自己好不了。
    对账是展示路径上的自愈，失败不拦登录，那名角色这次照旧不列出。
    """
    removed = [player for player in players if player.appearance_id == REMOVED_APPEARANCE]
    if removed:
        try:
            async with asyncio.timeout(_APPEARANCE_RECHECK_SEC):
                rewritten = await asyncio.gather(
                    *(ctx.data.project_role_appearance(role.player_id, role.appearance_id) for role in removed),
                    return_exceptions=True)
                if True in rewritten:
                    players = await ctx.data.read_account(account, False)
                failed = [result for result in rewritten if isinstance(result, Exception)]
                if failed:
                    logger.error("[role-appearance] role list recheck failed account=%s: %r", account, failed)
        except Exception:
            logger.exception("[role-appearance] role list recheck failed account=%s", account)
    return await ctx.data.role_list(players)


def _fill_tokens(response, pair) -> None:
    response.access_token = pair.access_token
    response.refresh_token = pair.refresh_token
    response.access_token_expire = pair.access_expire
    response.refresh_token_expire = pair.refresh_expire
