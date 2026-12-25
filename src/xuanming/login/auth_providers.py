"""第三方登录渠道（对应 Go ``pkg/auth`` 与 ``config/auth_providers.go``）。

每个渠道把客户端送来的凭证换成账号串：``wx_`` / ``qq_`` / ``dy_`` + unionid，``apple_`` / ``google_`` / ``passport_`` + sub。
渠道名是客户端协议的一部分，已发布的包里写死，只能加不能改。

两类失败分开：凭证本身无效抛 ``PermissionError``；网络、渠道或本服务配置的问题抛 ``AuthProviderUnavailable``，玩家稍后重试。
没开的渠道、Sa-Token 查不了 Redis，和 Go 一样归前一类。
拿不准的错误码一律按凭证无效：把玩家侧拒绝误标成故障会刷满屏假告警。错误文案不带 URL、凭证与令牌原文。

环境变量（缺省一个渠道都不开；某个渠道配了一半就拒绝启动；``*_ENDPOINT`` 只给沙箱用）：

- ``LOGIN_WECHAT_`` / ``LOGIN_WECHAT_MINIGAME_`` / ``LOGIN_DOUYIN_MINIGAME_``：``APP_ID``、``APP_SECRET``、
  ``REQUIRE_UNIONID``（缺省 true）、``ENDPOINT``
- ``LOGIN_QQ_``：``APP_ID``、``REQUEST_UNIONID`` 与 ``REQUIRE_UNIONID``（缺省 true）、``ENDPOINT``
- ``LOGIN_APPLE_``：``CLIENT_ID``、``ENDPOINT``；撤销授权用的 ``TEAM_ID``、``KEY_ID``、``PRIVATE_KEY``（.p8 原文）
- ``LOGIN_GOOGLE_``：``CLIENT_ID``、``ENDPOINT``
- ``LOGIN_PASSPORT_``：``ISSUER``、``CLIENT_ID``、``ENDPOINT``、``ADMIN_CLIENT_ID``、``ADMIN_CLIENT_SECRET``（后两项生产必填）
- ``LOGIN_SATOKEN_``：``REDIS``（认证服务的 Redis 地址）、``TOKEN_NAME``、``LOGIN_TYPE``
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import time
from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import urlencode, urlsplit

from cryptography.hazmat.primitives.asymmetric import ec, rsa

from ..payment.channel_crypto import (
    ChannelHttpClient,
    b64url_decode,
    es256_sign_raw,
    jwt_sign,
    parse_ec_private_key,
    rs256_verify_raw,
    split_jws,
)
from ..payment.errors import ChannelError
from . import keys
from .config import is_production
from .passport import PASSPORT_ACCOUNT_PREFIX, PASSPORT_AUTH_TYPE, HttpPassportAdmin

logger = logging.getLogger(__name__)

WECHAT, QQ = "wechat", "qq"
WECHAT_MINIGAME, DOUYIN_MINIGAME = "wechat_minigame", "douyin_minigame"
APPLE, GOOGLE, SATOKEN = "apple", "google", "satoken"
CHANNELS = (WECHAT, QQ, WECHAT_MINIGAME, DOUYIN_MINIGAME, APPLE, GOOGLE, PASSPORT_AUTH_TYPE, SATOKEN)

_HTTP_TIMEOUT_S = 5.0
_WECHAT_API = "https://api.weixin.qq.com"
_QQ_API = "https://graph.qq.com"
_DOUYIN_API = "https://minigame.zijieapi.com"
_APPLE_ISSUER = "https://appleid.apple.com"
_GOOGLE_API = "https://www.googleapis.com"
_GOOGLE_ISSUERS = ("https://accounts.google.com", "accounts.google.com")
_GOOGLE_CLIENT_SUFFIX = ".apps.googleusercontent.com"

# 指向本服务的渠道配置或微信自身状态，不是玩家凭证：系统繁忙、AppId / AppSecret 无效或缺失、出口 IP 不在白名单、接口调用量超限。
_WECHAT_FAULTS = frozenset((-1, 40001, 40013, 40125, 40164, 41002, 41004, 45009, 45011))
_USER_RATE_LIMITED = 45011  # 小游戏 code2Session 上它是按用户限频，是那个玩家的问题
_QQ_JSONP = re.compile(r"callback\s*\(\s*(\{.*\})\s*\)\s*;?", re.S)

# 公钥缓存在本进程：一小时内直接用；过期后先照用旧公钥、后台重拉；不认识的 kid 等一次重拉，但一分钟内只拉一次，
# 免得随手编 kid 的请求把渠道接口刷爆；重拉一直失败时旧公钥最多用一天。
_JWKS_FRESH_S = 3600
_JWKS_STALE_S = 86400
_JWKS_MIN_REFETCH_S = 60
_CLOCK_LEEWAY_S = 60
_MAX_ID_TOKEN_BYTES = 16 << 10
_MIN_RSA_BITS = 2048

# Casdoor 一次换票给出身份、访问、刷新三枚同一把钥匙签的 JWT，只有 tokenType 不同，只收身份令牌。
_PASSPORT_TOKEN_TYPE = "id-token"
_PASSPORT_MAX_LIFETIME_S = 2 * 3600
_MAX_ACCOUNT_BYTES = 191

_APPLE_SECRET_LIFETIME_S = 300
_MAX_APPLE_CODE_BYTES = 4096

# 一眼就是占位串的密钥：进过仓库或文档，等于公开值，生产拒绝。
_PLACEHOLDER_PREFIXES = (
    "change-me", "changeme", "change_me", "please-change", "replace-me", "<replace", "placeholder", "example", "sample",
    "your-secret", "yoursecret", "test-secret", "dev-secret", "secret", "123456", "password", "local-dev",
)


class AuthProviderUnavailable(Exception):
    """不是玩家凭证的问题：网络 / 超时、渠道非 2xx 或应答不认识、渠道配置被拒、拿不到必需的 unionid、渠道没开。"""


@dataclass(frozen=True, slots=True)
class AuthResult:
    account: str
    channel: str  # 凭证最初来自哪个渠道；access_token 取签发令牌时的渠道，防沉迷按它判定由谁实名
    open_id: str = ""  # 渠道内用户标识，内容安全接口按它标识发言者
    identity_issued_at: int = 0  # 身份令牌的签发时刻（签发方的时钟，Unix 秒），只有官方通行证填


# -- 微信 / QQ / 抖音 ------------------------------------------------------------------------------


async def _get_text(http: ChannelHttpClient, channel: str, url: str, query: Mapping[str, str] | None = None,
                    headers: Mapping[str, str] | None = None) -> str:
    """发一次渠道 GET。这里的失败都是渠道故障：还没轮到看玩家凭证，业务拒绝会以 200 + 错误码返回。"""
    try:
        reply = await http.request("GET", f"{url}?{urlencode(query)}" if query else url, headers=headers)
    except ChannelError:
        raise AuthProviderUnavailable(f"{channel}: request failed") from None
    if not 200 <= reply.status <= 299:
        raise AuthProviderUnavailable(f"{channel}: http status {reply.status}")
    return reply.body.decode("utf-8", "replace").strip()


def _parse_object(channel: str, text: str) -> dict:
    try:
        parsed = json.loads(text)
    except ValueError:
        parsed = None
    if not isinstance(parsed, dict):
        raise AuthProviderUnavailable(f"{channel}: bad json")
    return parsed


def _field(channel: str, reply: dict, name: str, zero):
    """取一个字段；没有或为 null 按零值，类型不对说明应答不合约。"""
    value = reply.get(name)
    if value is None:
        return zero
    if type(value) is not type(zero):
        raise AuthProviderUnavailable(f"{channel}: bad json")
    return value


def _open_id(channel: str, reply: dict) -> str:
    open_id = _field(channel, reply, "openid", "")
    if not open_id:  # 没有错误码却没有 openid：应答不合约
        raise AuthProviderUnavailable(f"{channel}: empty openid")
    return open_id


def _union_account(channel: str, prefix: str, reply: dict, open_id: str, require_unionid: bool) -> str:
    """openid 按应用区分，回落后同一玩家在第二个应用里会变成另一个账号，且无法事后合并，所以缺省拒绝。"""
    union_id = _field(channel, reply, "unionid", "")
    if not union_id and require_unionid:
        raise AuthProviderUnavailable(f"{channel}: unionid missing, bind the app to the platform's open account")
    return prefix + (union_id or open_id)


class WeChatProvider:
    """微信 App 授权的 code 与小游戏 ``wx.login`` 的 code。

    两者只能各用各的 AppId 换身份，账号名都用 unionid，同一主体下同一个人从 App 和小游戏进来是同一个账号。
    小游戏应答里的 session_key 登录用不到，不取。
    """

    def __init__(self, http, channel: str, app_id: str, app_secret: str, *, endpoint: str = _WECHAT_API,
                 require_unionid: bool = True) -> None:
        self._http, self._channel, self._app_id, self._app_secret = http, channel, app_id, app_secret
        self._endpoint, self._require_unionid = endpoint, require_unionid
        self._mini = channel == WECHAT_MINIGAME

    async def validate(self, code: str) -> AuthResult:
        channel = self._channel
        path, code_name = ("/sns/jscode2session", "js_code") if self._mini else ("/sns/oauth2/access_token", "code")
        reply = _parse_object(channel, await _get_text(self._http, channel, self._endpoint + path, {
            "appid": self._app_id, "secret": self._app_secret, code_name: code, "grant_type": "authorization_code"}))
        errcode = _field(channel, reply, "errcode", 0)
        if errcode in _WECHAT_FAULTS and not (self._mini and errcode == _USER_RATE_LIMITED):
            raise AuthProviderUnavailable(f"{channel}: errcode={errcode}")
        if errcode:
            raise PermissionError(f"{channel}: errcode={errcode}")
        open_id = _open_id(channel, reply)
        return AuthResult(_union_account(channel, "wx_", reply, open_id, self._require_unionid), channel, open_id)


class DouyinMiniGameProvider:
    """抖音小游戏 ``tt.login`` 的 code。匿名用户只有 anonymousCode，换设备就变，不能当账号，不接受。"""

    def __init__(self, http, app_id: str, app_secret: str, *, endpoint: str = _DOUYIN_API,
                 require_unionid: bool = True) -> None:
        self._http, self._app_id, self._app_secret = http, app_id, app_secret
        self._endpoint, self._require_unionid = endpoint, require_unionid

    async def validate(self, code: str) -> AuthResult:
        reply = _parse_object(DOUYIN_MINIGAME, await _get_text(
            self._http, DOUYIN_MINIGAME, self._endpoint + "/mgplatform/api/apps/jscode2session",
            {"appid": self._app_id, "secret": self._app_secret, "code": code}, {"Content-Type": "application/json"}))
        error, errcode = _field(DOUYIN_MINIGAME, reply, "error", 0), _field(DOUYIN_MINIGAME, reply, "errcode", 0)
        if error or errcode:  # 文档没给错误码表，分不清哪些是应用侧故障
            raise PermissionError(f"{DOUYIN_MINIGAME}: error={error} errcode={errcode}")
        open_id = _open_id(DOUYIN_MINIGAME, reply)
        account = _union_account(DOUYIN_MINIGAME, "dy_", reply, open_id, self._require_unionid)
        return AuthResult(account, DOUYIN_MINIGAME, open_id)


class QQProvider:
    """QQ 互联的 access_token（不是 code）。openid 恒由令牌换出，不信客户端送来的。"""

    def __init__(self, http, app_id: str, *, endpoint: str = _QQ_API, require_unionid: bool = True,
                 request_unionid: bool = True) -> None:
        self._http, self._app_id, self._endpoint = http, app_id, endpoint
        self._require_unionid, self._request_unionid = require_unionid, request_unionid

    async def validate(self, access_token: str) -> AuthResult:
        query = {"access_token": access_token, "fmt": "json"}
        if self._request_unionid:
            query["unionid"] = "1"
        text = await _get_text(self._http, QQ, self._endpoint + "/oauth2.0/me", query)
        if wrapped := _QQ_JSONP.search(text):  # 旧接口返回 callback({...});
            text = wrapped.group(1)
        reply = _parse_object(QQ, text)
        if error := _field(QQ, reply, "error", 0):
            raise PermissionError(f"{QQ}: error={error}")
        open_id = _open_id(QQ, reply)
        if _field(QQ, reply, "client_id", "") != self._app_id:  # 发给别的应用的令牌，对本服务就是无效凭证
            raise PermissionError(f"{QQ}: client_id mismatch")
        return AuthResult(_union_account(QQ, "qq_", reply, open_id, self._require_unionid), QQ)


# -- 身份令牌（Apple / Google / 官方通行证）---------------------------------------------------------


def _usable_rsa_key(item) -> rsa.RSAPublicKey | None:
    if (not isinstance(item, dict) or item.get("kty") != "RSA" or item.get("use", "sig") not in ("", "sig")
            or item.get("alg", "RS256") not in ("", "RS256")):
        return None
    try:
        n = int.from_bytes(b64url_decode(item["n"]), "big")
        e = int.from_bytes(b64url_decode(item["e"]), "big")
        if n.bit_length() < _MIN_RSA_BITS or not 3 <= e < 1 << 31 or not e & 1:
            return None
        return rsa.RSAPublicNumbers(e, n).public_key()
    except (KeyError, TypeError, ValueError):
        return None


class IdTokenVerifier:
    """校验一个渠道的 OIDC 身份令牌：先按 kid 取公钥验签名，签名对了才看声明。

    头部的 alg 只接受 RS256，不信令牌自己声明的算法。取不到公钥是渠道故障；令牌本身的问题是凭证无效。
    """

    def __init__(self, http, channel: str, issuers: tuple[str, ...], audience: str, jwks_url: str, *,
                 clock=time.time) -> None:
        self._http, self._channel, self._issuers, self._audience = http, channel, issuers, audience
        self._jwks_url, self._clock = jwks_url, clock
        self._keys: dict[str, rsa.RSAPublicKey] = {}
        self._fresh_until = self._stale_until = 0.0
        self._last_fetch: float | None = None
        self._fetch: asyncio.Task | None = None

    async def verify(self, token: str) -> dict:
        channel = self._channel
        if len(token) > _MAX_ID_TOKEN_BYTES:
            raise PermissionError(f"{channel}: identity token too long")
        try:
            parts = split_jws(token)
            header = json.loads(parts.header)
        except (ValueError, RecursionError):
            raise PermissionError(f"{channel}: identity token is malformed") from None
        if not isinstance(header, dict) or header.get("alg") != "RS256":
            raise PermissionError(f"{channel}: unsupported token alg")
        kid = header.get("kid")
        if not isinstance(kid, str) or not kid:
            raise PermissionError(f"{channel}: token header has no kid")
        key = await self._key(kid)
        try:
            rs256_verify_raw(key, parts.signing_input, parts.signature)
            claims = json.loads(parts.payload)
        except (ValueError, RecursionError):
            raise PermissionError(f"{channel}: token signature or claims invalid") from None
        self._check(claims)
        return claims

    def used_for_ms(self, claims: dict) -> int:
        """一枚已校验的令牌在一次性消费登记里该留多久：到过期加时钟偏差为止，至少 1 秒。"""
        return max(1000, int((claims["exp"] + _CLOCK_LEEWAY_S - self._clock()) * 1000))

    def _check(self, claims) -> None:
        channel, now = self._channel, self._clock()
        if not isinstance(claims, dict) or claims.get("iss") not in self._issuers:
            raise PermissionError(f"{channel}: unexpected token issuer")
        audience = claims.get("aud")
        if self._audience not in (audience if isinstance(audience, list) else [audience]):
            raise PermissionError(f"{channel}: token audience does not include this app")
        if not isinstance(claims.get("sub"), str) or not claims["sub"]:
            raise PermissionError(f"{channel}: token has no subject")
        times = [claims.get(name) for name in ("exp", "iat")] + [claims.get("nbf", 0)]
        if any(type(value) is not int for value in times):
            raise PermissionError(f"{channel}: token has no valid exp, iat or nbf")
        expires, issued, not_before = times
        if now >= expires + _CLOCK_LEEWAY_S:
            raise PermissionError(f"{channel}: token expired")
        if max(issued, not_before) > now + _CLOCK_LEEWAY_S:
            raise PermissionError(f"{channel}: token not valid yet")

    async def _key(self, kid: str) -> rsa.RSAPublicKey:
        now, error = self._clock(), None
        if kid in self._keys and now < self._stale_until:
            if now >= self._fresh_until and self._may_fetch(now):
                self._start_fetch(now)  # 过了新鲜期：照用认识的公钥，后台换新，不让登录等这次拉取
            return self._keys[kid]
        if self._fetch is not None or self._may_fetch(now):
            # 拉取用自己的超时，不挂在某个请求上：先来的请求走了不会让后面等着的一起失败
            error = await asyncio.shield(self._fetch or self._start_fetch(now))
            now = self._clock()
            if kid in self._keys and now < self._stale_until:
                return self._keys[kid]
        if error is not None:
            raise AuthProviderUnavailable(str(error))
        if now < self._fresh_until:
            raise PermissionError(f"{self._channel}: signing key not found")
        raise AuthProviderUnavailable(f"{self._channel}: signing keys unavailable")

    def _may_fetch(self, now: float) -> bool:
        return self._fetch is None and (self._last_fetch is None or now - self._last_fetch >= _JWKS_MIN_REFETCH_S)

    def _start_fetch(self, now: float) -> asyncio.Task:
        self._last_fetch = now
        self._fetch = asyncio.create_task(self._refresh(), name=f"jwks-{self._channel}")
        return self._fetch

    async def _refresh(self) -> Exception | None:
        try:
            document = _parse_object(self._channel, await _get_text(self._http, self._channel, self._jwks_url))
            listed = document.get("keys")
            found = {item["kid"]: key for item in (listed if isinstance(listed, list) else ())
                     if (key := _usable_rsa_key(item)) is not None and isinstance(item.get("kid"), str) and item["kid"]}
            if not found:  # 不让所有令牌都被当成「不认识的 kid」
                raise AuthProviderUnavailable(f"{self._channel}: JWKS has no usable RS256 key")
            now = self._clock()
            self._keys, self._fresh_until, self._stale_until = found, now + _JWKS_FRESH_S, now + _JWKS_STALE_S
            return None
        except Exception as error:
            logger.error("[auth] fetching signing keys failed channel=%s err=%s", self._channel, error)
            return error
        finally:
            self._fetch = None


class IdTokenProvider:
    """用渠道签发的身份令牌登录，``sub`` 本身就是跨应用稳定的标识。

    令牌在有效期内可以反复用，这里做成一次性的：验签通过后登记令牌摘要，同一枚第二次来按凭证无效拒绝，
    截获的令牌在合法客户端用过之后就用不了。
    """

    def __init__(self, channel: str, prefix: str, verifier: IdTokenVerifier, redis) -> None:
        self._channel, self._prefix, self._verifier, self._redis = channel, prefix, verifier, redis

    async def validate(self, token: str) -> AuthResult:
        claims = await self._verifier.verify(token)
        issued_at = 0
        if self._channel == PASSPORT_AUTH_TYPE:
            _check_passport_claims(claims)
            issued_at = claims["iat"]
        await self._consume(token, self._verifier.used_for_ms(claims))
        return AuthResult(self._prefix + claims["sub"], self._channel, identity_issued_at=issued_at)

    async def _consume(self, token: str, ttl_ms: int) -> None:
        """必须在验签之后调：没验过签的串不能占用登记，否则随手编的串就能把合法令牌提前用掉。"""
        key = keys.id_token_used_key(self._channel, hashlib.sha256(token.encode()).hexdigest())
        try:
            fresh = await self._redis.set(key, "1", nx=True, px=ttl_ms)
        except Exception as error:  # 登记不了就判断不了是不是重放
            raise AuthProviderUnavailable(f"{self._channel}: record identity token use failed") from error
        if not fresh:
            raise PermissionError(f"{self._channel}: identity token already used")


def _check_passport_claims(claims: dict) -> None:
    channel, sub = PASSPORT_AUTH_TYPE, claims["sub"]
    # 先核类型再核有效期：刷新令牌的有效期本来就长，任何玩家都拿得到自己的，不能让他凭这个刷出故障
    if claims.get("tokenType") != _PASSPORT_TOKEN_TYPE:
        raise PermissionError(f"{channel}: token is not an ID token")
    if any(char.isspace() for char in sub) or len((PASSPORT_ACCOUNT_PREFIX + sub).encode()) > _MAX_ACCOUNT_BYTES:
        raise PermissionError(f"{channel}: token subject is not a valid account")
    lifetime = claims["exp"] - claims["iat"]
    if lifetime <= 0:
        raise PermissionError(f"{channel}: token exp is not after iat")
    if lifetime > _PASSPORT_MAX_LIFETIME_S:
        raise AuthProviderUnavailable(f"{channel}: token lifetime {lifetime}s is too long, lower expireInHours")


class SaTokenProvider:
    """认证服务签发的 Sa-Token，按令牌在它的 Redis 里查登录 id。"""

    def __init__(self, redis, token_name: str = "satoken", login_type: str = "login") -> None:
        self._redis, self._prefix = redis, f"{token_name}:{login_type}:token:"

    async def validate(self, token: str) -> AuthResult:
        try:
            login_id = await self._redis.get(self._prefix + token)
        except Exception as error:
            raise PermissionError(f"{SATOKEN}: token lookup failed") from error
        if not login_id:
            raise PermissionError(f"{SATOKEN}: not found or expired")
        return AuthResult(login_id.decode() if isinstance(login_id, bytes) else str(login_id), SATOKEN)


class AppleRevoker:
    """注销账号时撤销一次 Sign in with Apple 授权：授权码换票，注销提交后撤销，什么都不保存。

    client_secret 用 Sign in with Apple 私钥现签（ES256 JWT，5 分钟有效）。授权码无效、已用或过期抛 ``PermissionError``，
    玩家重新授权即可；其余都是渠道故障。
    """

    def __init__(self, http, client_id: str, team_id: str, key_id: str, private_key_pem: str, *,
                 endpoint: str = _APPLE_ISSUER, clock=time.time) -> None:
        key = parse_ec_private_key(private_key_pem)
        if not isinstance(key.curve, ec.SECP256R1):
            raise ValueError("Sign in with Apple 私钥必须是 EC P-256")
        self._http, self._client_id, self._team_id, self._key_id = http, client_id, team_id, key_id
        self._key, self._endpoint, self._clock = key, endpoint, clock

    async def exchange_code(self, code: str) -> tuple[str, str]:
        """返回一枚可撤销的令牌与它的类型，只在内存里、只用于紧接着的撤销。"""
        if not code or len(code) > _MAX_APPLE_CODE_BYTES:
            raise PermissionError("apple: authorization code missing or malformed")
        status, body = await self._post("/auth/token", code=code, grant_type="authorization_code")
        if status != 200:
            error = _apple_error(body)
            if error == "invalid_grant":
                raise PermissionError("apple: authorization code invalid or already used")
            raise AuthProviderUnavailable(f"apple: token endpoint status {status} ({error})")
        reply = _parse_object(APPLE, body)
        for hint in ("refresh_token", "access_token"):
            if token := _field(APPLE, reply, hint, ""):
                return token, hint
        raise AuthProviderUnavailable("apple: token response carries no token")

    async def revoke(self, grant: tuple[str, str]) -> None:
        token, hint = grant
        status, body = await self._post("/auth/revoke", token=token, token_type_hint=hint)
        if status != 200:
            raise AuthProviderUnavailable(f"apple: revoke endpoint status {status} ({_apple_error(body)})")

    async def _post(self, path: str, **form: str) -> tuple[int, str]:
        now = int(self._clock())
        secret = jwt_sign({"alg": "ES256", "kid": self._key_id}, {
            "iss": self._team_id, "iat": now, "exp": now + _APPLE_SECRET_LIFETIME_S, "aud": _APPLE_ISSUER,
            "sub": self._client_id}, lambda text: es256_sign_raw(self._key, text))
        body = urlencode({"client_id": self._client_id, "client_secret": secret, **form}).encode()
        try:
            reply = await self._http.request("POST", self._endpoint + path, body=body,
                                             headers={"Content-Type": "application/x-www-form-urlencoded"})
        except ChannelError:
            raise AuthProviderUnavailable("apple: request failed") from None
        return reply.status, reply.body.decode("utf-8", "replace")


def _apple_error(body: str) -> str:
    try:
        error = json.loads(body).get("error")
    except (ValueError, AttributeError):
        error = None
    return error if isinstance(error, str) and 0 < len(error) <= 64 else "unknown"


# -- 装配与启动期门禁 ------------------------------------------------------------------------------


class _ChannelEnv:
    """一个渠道的环境变量 ``LOGIN_<渠道>_*``。报错只点变量名，不回显任何值。"""

    def __init__(self, environ: Mapping[str, str], channel: str, production: bool) -> None:
        self._environ, self._prefix, self._production = environ, f"LOGIN_{channel.upper()}_", production

    def any(self, *names: str) -> bool:
        return any(self._environ.get(self._prefix + name, "").strip() for name in names)

    def text(self, name: str) -> str:
        value = self._environ.get(self._prefix + name, "")
        if not value.strip():
            raise ValueError(f"{self._prefix}{name} 必填：这个渠道的变量只配了一部分")
        if "${" in value or value != value.strip():  # 常见于没展开的模板、Secret 带进来的行尾换行
            raise ValueError(f"{self._prefix}{name} 含没展开的 ${{...}} 或首尾空白")
        return value

    def secret(self, name: str) -> str:
        value = self.text(name)
        if self._production and value.lower().startswith(_PLACEHOLDER_PREFIXES):
            raise ValueError(f"{self._prefix}{name} 是占位串，等于公开值")
        return value

    def flag(self, name: str) -> bool:
        """缺省为开；只认明确的真假写法。"""
        value = self._environ.get(self._prefix + name, "").strip().lower()
        if value in ("", "1", "true", "yes"):
            return True
        if value in ("0", "false", "no"):
            return False
        raise ValueError(f"{self._prefix}{name} 只能写 true 或 false")

    def url(self, name: str, default: str = "") -> str:
        """渠道地址覆盖（沙箱）。生产只接受 https：请求带着密钥，公钥被链路上的人换掉就能冒充任何玩家。"""
        if not self.any(name) and default:
            return default
        value = self.text(name)
        try:
            parts = urlsplit(value)
            valid = bool(parts.hostname) and (parts.port is None or parts.port > 0)
        except ValueError:
            valid = False
        if (not valid or parts.scheme not in (("https",) if self._production else ("https", "http"))
                or "@" in parts.netloc or "?" in value or "#" in value):
            raise ValueError(f"{self._prefix}{name} 必须是 https://主机[:端口][/路径]（http 只许开发环境）")
        return value.rstrip("/")


class AuthProviders:
    """已开启的渠道。没配的渠道缺省关闭，和不认识的渠道名一样按凭证无效。"""

    def __init__(self, providers: Mapping[str, object] | None = None, *, http: ChannelHttpClient | None = None,
                 apple_revoker: AppleRevoker | None = None, passport_admin: HttpPassportAdmin | None = None) -> None:
        self._providers, self._http = dict(providers or {}), http
        self.apple_revoker, self.passport_admin = apple_revoker, passport_admin

    @property
    def enabled(self) -> tuple[str, ...]:
        return tuple(self._providers)

    async def validate(self, channel: str, credential: str) -> AuthResult:
        provider = self._providers.get(channel)
        if provider is None:
            raise PermissionError(f"unknown auth type: {channel}")
        if not credential:
            raise PermissionError(f"{channel}: empty credential")
        return await provider.validate(credential)

    async def close(self) -> None:
        if self._http is not None:
            await self._http.close()

    @classmethod
    def from_env(cls, environ: Mapping[str, str], redis, *, satoken_redis=None, clock=time.time) -> AuthProviders:
        """按环境变量开启渠道；配了一半、地址或密钥不像样的直接拒启，不等到玩家登录时才发现。"""
        production = is_production(environ)
        http = ChannelHttpClient(timeout_sec=_HTTP_TIMEOUT_S)
        providers: dict[str, object] = {}
        revoker = admin = None
        app_ids = {}

        for channel in (WECHAT, WECHAT_MINIGAME, DOUYIN_MINIGAME):
            env = _ChannelEnv(environ, channel, production)
            if not env.any("APP_ID", "APP_SECRET"):
                continue
            app_ids[channel], secret = env.text("APP_ID"), env.secret("APP_SECRET")
            require = _require_unionid(env, channel)
            if channel == DOUYIN_MINIGAME:
                providers[channel] = DouyinMiniGameProvider(
                    http, app_ids[channel], secret, endpoint=env.url("ENDPOINT", _DOUYIN_API), require_unionid=require)
            else:
                providers[channel] = WeChatProvider(
                    http, channel, app_ids[channel], secret, endpoint=env.url("ENDPOINT", _WECHAT_API),
                    require_unionid=require)
        if WECHAT in app_ids and app_ids[WECHAT] == app_ids.get(WECHAT_MINIGAME):
            raise ValueError("LOGIN_WECHAT_APP_ID 与 LOGIN_WECHAT_MINIGAME_APP_ID 相同：App 与小游戏是两个应用，有一处抄错了")

        env = _ChannelEnv(environ, QQ, production)
        if env.any("APP_ID"):
            request, require = env.flag("REQUEST_UNIONID"), _require_unionid(env, QQ)
            if require and not request:
                raise ValueError("LOGIN_QQ_REQUEST_UNIONID=false 永远拿不到 unionid，必须同时把 LOGIN_QQ_REQUIRE_UNIONID 设为 false")
            providers[QQ] = QQProvider(http, env.text("APP_ID"), endpoint=env.url("ENDPOINT", _QQ_API),
                                       require_unionid=require, request_unionid=request)

        def id_token(channel, prefix, issuers, client_id, jwks_url):
            verifier = IdTokenVerifier(http, channel, issuers, client_id, jwks_url, clock=clock)
            providers[channel] = IdTokenProvider(channel, prefix, verifier, redis)

        env = _ChannelEnv(environ, APPLE, production)
        if env.any("CLIENT_ID", "TEAM_ID", "KEY_ID", "PRIVATE_KEY"):
            client_id, endpoint = env.text("CLIENT_ID"), env.url("ENDPOINT", _APPLE_ISSUER)
            id_token(APPLE, "apple_", (_APPLE_ISSUER,), client_id, endpoint + "/auth/keys")
            if env.any("TEAM_ID", "KEY_ID", "PRIVATE_KEY"):
                team_id, key_id = env.text("TEAM_ID"), env.text("KEY_ID")
                if not all(re.fullmatch(r"[A-Z0-9]{10}", value) for value in (team_id, key_id)):
                    raise ValueError("LOGIN_APPLE_TEAM_ID 与 LOGIN_APPLE_KEY_ID 都是 Apple 开发者后台的 10 位标识")
                try:
                    revoker = AppleRevoker(http, client_id, team_id, key_id, environ.get("LOGIN_APPLE_PRIVATE_KEY", ""),
                                           endpoint=endpoint, clock=clock)
                except ValueError as error:
                    raise ValueError("LOGIN_APPLE_PRIVATE_KEY 必须是 .p8 私钥原文（PEM，EC P-256）") from error
            else:
                logger.warning("[auth] Apple 没配 TEAM_ID / KEY_ID / PRIVATE_KEY：注销账号时不会撤销 Sign in with Apple 授权")

        env = _ChannelEnv(environ, GOOGLE, production)
        if env.any("CLIENT_ID"):
            client_id = env.text("CLIENT_ID")
            if not client_id.endswith(_GOOGLE_CLIENT_SUFFIX) or client_id == _GOOGLE_CLIENT_SUFFIX:
                raise ValueError(f"LOGIN_GOOGLE_CLIENT_ID 必须是以 {_GOOGLE_CLIENT_SUFFIX} 结尾的 OAuth 客户端 ID")
            id_token(GOOGLE, "google_", _GOOGLE_ISSUERS, client_id, env.url("ENDPOINT", _GOOGLE_API) + "/oauth2/v3/certs")

        env = _ChannelEnv(environ, PASSPORT_AUTH_TYPE, production)
        if env.any("ISSUER", "CLIENT_ID", "ADMIN_CLIENT_ID", "ADMIN_CLIENT_SECRET"):
            issuer, client_id = env.url("ISSUER"), env.text("CLIENT_ID")
            if issuer != env.text("ISSUER"):
                raise ValueError("LOGIN_PASSPORT_ISSUER 不带末尾斜杠，要与令牌里的签发方逐字一致")
            endpoint = env.url("ENDPOINT", issuer)
            id_token(PASSPORT_AUTH_TYPE, PASSPORT_ACCOUNT_PREFIX, (issuer,), client_id, endpoint + "/.well-known/jwks")
            if env.any("ADMIN_CLIENT_ID", "ADMIN_CLIENT_SECRET"):
                admin_id = env.text("ADMIN_CLIENT_ID")
                if admin_id == client_id:
                    raise ValueError("LOGIN_PASSPORT_ADMIN_CLIENT_ID 必须是另一个机密应用，不能是客户端用的公开应用")
                admin = HttpPassportAdmin(issuer, endpoint=endpoint, client_id=admin_id,
                                          client_secret=env.secret("ADMIN_CLIENT_SECRET"), timeout_sec=_HTTP_TIMEOUT_S)
            elif production:
                raise ValueError("生产必须配 LOGIN_PASSPORT_ADMIN_CLIENT_ID 与 _SECRET：注销要删通行证里的个人信息，改密与封禁要踢掉游戏登录")
            else:
                logger.warning("[auth] 通行证没配管理凭据：注销删不掉通行证用户，改密与封禁也踢不掉游戏登录")

        if satoken_redis is not None:
            providers[SATOKEN] = SaTokenProvider(
                satoken_redis, environ.get("LOGIN_SATOKEN_TOKEN_NAME", "").strip() or "satoken",
                environ.get("LOGIN_SATOKEN_LOGIN_TYPE", "").strip() or "login")
        logger.info("[auth] third-party channels enabled: %s", ", ".join(providers) or "none")
        return cls(providers, http=http, apple_revoker=revoker, passport_admin=admin)


def _require_unionid(env: _ChannelEnv, channel: str) -> bool:
    require = env.flag("REQUIRE_UNIONID")
    if not require:
        logger.warning("[auth] %s 允许没有 unionid 时用 openid 建号：以后同一玩家从另一个应用进来会变成另一个账号，且无法合并", channel)
    return require
