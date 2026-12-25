"""企业登录：标准 OIDC 授权码 + PKCE，换码后签发后台自己的会话（对应 Java GmOidcProvider 与 GmOidcLogin）。

- 操作人就是身份提供方的主体声明，原样使用，不建绑定表：绑定表能被本地改绑，改绑后同一个人就能以两个名字出现，
  双人复核就挡不住自己批自己；
- 角色每次登录按身份提供方的分组整体替换，本地不管角色：离职、调岗在那边改，下次登录生效；
- 会话到期不续，到期时刻就是硬上限；
- 身份提供方返回的令牌只到这里为止，不进浏览器，也不进日志。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import re
import secrets
import time
from collections.abc import Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from urllib.parse import quote_plus, urlencode, urlsplit

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec, padding, rsa
from cryptography.hazmat.primitives.asymmetric.utils import encode_dss_signature

from ..payment.channel_crypto import ChannelHttpClient, JwsParts, b64url_decode, b64url_encode, split_jws
from ..payment.errors import ChannelError
from .access import Principal
from .config import GmAdminConfig, validate_oidc_url
from .journal import GmHttpError

logger = logging.getLogger(__name__)

# 一次登录从发起授权到带着授权码回来最多这么久。发起不需要登录，每次落一行，所以未完成的行数也有上限。
ATTEMPT_TTL_MS = 300_000
MAX_PENDING_ATTEMPTS = 10_000

_CLOCK_SKEW_SEC = 60
_MAX_ID_TOKEN_CHARS = 16 << 10
_MIN_RSA_BITS = 2048
# 操作人标识会下传给游戏服务写进留痕，所以只收这一小撮字符。
_SUBJECT_RE = re.compile(r"[A-Za-z0-9._@-]{1,64}")
_ERROR_CODE_RE = re.compile(r"[A-Za-z0-9_]{1,64}")

# 只认非对称签名：HS* 会让持有客户端密钥的任何一方都能伪造身份令牌，none 等于不验。
_HASHES = {"256": hashes.SHA256(), "384": hashes.SHA384(), "512": hashes.SHA512()}
_CURVES = {"ES256": ("P-256", ec.SECP256R1()), "ES384": ("P-384", ec.SECP384R1()), "ES512": ("P-521", ec.SECP521R1())}
_ALGORITHMS = {f"{family}{size}" for family in ("RS", "PS", "ES") for size in _HASHES}


class LoginFailure(Exception):
    """登录没走通。``unavailable`` 是身份提供方或配置的问题，否则是这一次登录的问题；文字只进日志，不含令牌与密钥。"""

    def __init__(self, detail: str, *, unavailable: bool = False) -> None:
        super().__init__(detail)
        self.unavailable = unavailable


@dataclass(frozen=True, slots=True)
class Identity:
    subject: str
    groups: frozenset[str]


# -- 身份令牌 ----------------------------------------------------------------------------------------


def _verify(jwk: Mapping, algorithm: str, parts: JwsParts) -> None:
    """用一把公钥验签；类型、曲线、长度不对或签名不符都抛错。"""

    def number(name: str) -> int:
        return int.from_bytes(b64url_decode(jwk[name]), "big")

    digest = _HASHES[algorithm[2:]]
    if algorithm in _CURVES:
        name, curve = _CURVES[algorithm]
        size = (curve.key_size + 7) // 8
        if (jwk["kty"], jwk["crv"], len(parts.signature)) != ("EC", name, 2 * size):
            raise ValueError("key does not fit the algorithm")
        signature = encode_dss_signature(
            int.from_bytes(parts.signature[:size], "big"), int.from_bytes(parts.signature[size:], "big"))
        key = ec.EllipticCurvePublicNumbers(number("x"), number("y"), curve).public_key()
        key.verify(signature, parts.signing_input, ec.ECDSA(digest))
        return
    key = rsa.RSAPublicNumbers(number("e"), number("n")).public_key()
    if jwk["kty"] != "RSA" or key.key_size < _MIN_RSA_BITS:
        raise ValueError("key does not fit the algorithm")
    scheme = padding.PKCS1v15() if algorithm.startswith("RS") else padding.PSS(padding.MGF1(digest), digest.digest_size)
    key.verify(parts.signature, parts.signing_input, scheme, digest)


def _verified_claims(id_token: str, jwks: Mapping) -> dict:
    """签名对了才解析声明；加密的令牌、带 crit 的、不是身份令牌类型的一律不收。"""
    if len(id_token) > _MAX_ID_TOKEN_CHARS:
        raise ValueError("token is too long")
    parts = split_jws(id_token)
    header = json.loads(parts.header)
    if (not isinstance(header, dict) or header.get("alg") not in _ALGORITHMS or "crit" in header
            or str(header.get("typ") or "JWT").upper() != "JWT"):
        raise ValueError("unsupported token header")
    listed = jwks.get("keys")
    for jwk in listed if isinstance(listed, list) else ():
        if (not isinstance(jwk, dict) or jwk.get("use", "sig") != "sig" or jwk.get("alg", header["alg"]) != header["alg"]
                or header.get("kid") not in (None, jwk.get("kid"))):
            continue
        try:
            _verify(jwk, header["alg"], parts)
        except (InvalidSignature, KeyError, TypeError, ValueError):
            continue
        claims = json.loads(parts.payload)
        if isinstance(claims, dict):
            return claims
        break
    raise ValueError("no published key verifies the token")


def _is_time(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


class OidcProvider:
    """协议端：发现文档、授权地址、换码、身份令牌校验。不碰后台会话。"""

    def __init__(self, config: GmAdminConfig, http: ChannelHttpClient, *, clock: Callable[[], float] = time.time) -> None:
        self._config, self._http, self._clock = config, http, clock
        self._endpoints: dict | None = None

    async def authorization_url(self, state: str, nonce: str, code_verifier: str) -> str:
        base = (await self._discover())["authorization_endpoint"]
        challenge = b64url_encode(hashlib.sha256(code_verifier.encode()).digest())
        return base + ("&" if urlsplit(base).query else "?") + urlencode({
            "response_type": "code", "client_id": self._config.oidc_client_id,
            "redirect_uri": self._config.oidc_redirect_uri, "scope": self._config.oidc_scope,
            "state": state, "nonce": nonce, "code_challenge": challenge, "code_challenge_method": "S256",
        })

    async def redeem(self, code: str, code_verifier: str, nonce: str) -> Identity:
        """用授权码换身份令牌并校验；``nonce`` 是发起授权时存下的那一个。"""
        endpoints, client = await self._discover(), (self._config.oidc_client_id, self._config.oidc_client_secret)
        form = {"grant_type": "authorization_code", "code": code, "code_verifier": code_verifier,
                "redirect_uri": self._config.oidc_redirect_uri}
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        # 没声明就是 client_secret_basic（规范的缺省）；明说不支持它时才把密钥放进表单。
        methods = endpoints.get("token_endpoint_auth_methods_supported")
        if isinstance(methods, list) and "client_secret_basic" not in methods and "client_secret_post" in methods:
            form["client_id"], form["client_secret"] = client
        else:
            basic = ":".join(map(quote_plus, client)).encode()
            headers["Authorization"] = "Basic " + base64.b64encode(basic).decode()
        reply = await self._fetch("token endpoint", "POST", endpoints["token_endpoint"], headers, urlencode(form).encode())
        id_token = reply.get("id_token")
        if not isinstance(id_token, str) or not id_token:
            raise LoginFailure("token endpoint returned no id_token")
        # 每次登录现取公钥：登录本来就要调一次身份提供方，省掉缓存与换钥处理。
        jwks = await self._fetch("JWKS", "GET", endpoints["jwks_uri"])
        try:
            claims = _verified_claims(id_token, jwks)
        except (ValueError, RecursionError) as error:
            raise LoginFailure(f"id_token rejected: {error}") from None
        return self._identity(claims, nonce)

    def _identity(self, claims: dict, nonce: str) -> Identity:
        config, now = self._config, self._clock()
        audience = claims.get("aud") if isinstance(claims.get("aud"), list) else [claims.get("aud")]
        party, issued, expires, not_before = (claims.get(name) for name in ("azp", "iat", "exp", "nbf"))
        wrong = [name for name, bad in {
            "issuer": claims.get("iss") != config.oidc_issuer,
            "audience": config.oidc_client_id not in audience,
            # 发给多个受众的令牌必须点名本客户端是被授权方，否则可能是别的应用的令牌被拿来冒用。
            "authorized party": len(audience) > 1 if party is None else party != config.oidc_client_id,
            "lifetime": (not _is_time(issued) or not _is_time(expires) or now >= expires + _CLOCK_SKEW_SEC
                         or not_before is not None and (not _is_time(not_before) or not_before > now + _CLOCK_SKEW_SEC)),
            "nonce": not hmac.compare_digest(str(claims.get("nonce")).encode("utf-8", "surrogatepass"), nonce.encode()),
        }.items() if bad]
        if wrong:
            raise LoginFailure("id_token has a wrong " + ", ".join(wrong))
        subject, groups = claims.get(config.oidc_subject_claim), claims.get(config.oidc_groups_claim)
        if not isinstance(subject, str) or not _SUBJECT_RE.fullmatch(subject):
            raise LoginFailure(f"claim {config.oidc_subject_claim} is missing or outside {_SUBJECT_RE.pattern}; "
                               "choose another stable claim via oidc_subject_claim")
        if isinstance(groups, str):
            groups = [groups]
        return Identity(subject, frozenset(item for item in groups if isinstance(item, str)) if isinstance(groups, list)
                        else frozenset())

    async def _discover(self) -> dict:
        """取成功后在进程内不变：身份提供方换端点要重启后台。取失败不缓存。"""
        if self._endpoints is None:
            issuer = self._config.oidc_issuer
            document = await self._fetch("discovery document", "GET", issuer.removesuffix("/") + "/.well-known/openid-configuration")
            # 自报的发行方必须与配置逐字相等，防止被指到另一家身份提供方。
            if document.get("issuer") != issuer:
                raise LoginFailure("discovery document issuer differs from oidc_issuer", unavailable=True)
            for name in ("authorization_endpoint", "token_endpoint", "jwks_uri"):
                try:
                    validate_oidc_url(str(document.get(name, "")), label=name)
                except ValueError as error:
                    raise LoginFailure(f"discovery document rejected: {error}", unavailable=True) from None
            self._endpoints = document
        return self._endpoints

    async def _fetch(self, what: str, method: str, url: str, headers: Mapping[str, str] | None = None,
                     body: bytes | None = None) -> dict:
        try:
            reply = await self._http.request(method, url, headers={"Accept": "application/json", **(headers or {})}, body=body)
        except ChannelError as error:
            raise LoginFailure(f"{what} is unreachable: {error}", unavailable=True) from None
        try:
            parsed = json.loads(reply.body)
        except (ValueError, RecursionError):
            parsed = None
        if reply.status != 200:
            # 换码被拒（授权码过期、重放、PKCE 不符）回 4xx；error 只取规范里的短码字符，别的内容不带进日志。
            error = parsed.get("error") if isinstance(parsed, dict) else None
            detail = f" error={error}" if isinstance(error, str) and _ERROR_CODE_RE.fullmatch(error) else ""
            raise LoginFailure(f"{what} answered HTTP {reply.status}{detail}", unavailable=reply.status // 100 != 4)
        if not isinstance(parsed, dict):
            raise LoginFailure(f"{what} did not return a JSON object", unavailable=True)
        return parsed


# -- 登录与会话 --------------------------------------------------------------------------------------


def _token_hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8", "surrogatepass")).hexdigest()


class GmSso:
    """后台一半：登录中间态、角色映射与会话，都放管理库，多副本之间天然一致。"""

    def __init__(self, pool, provider: OidcProvider, config: GmAdminConfig,
                 *, clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000) -> None:
        self._pool, self._provider, self._clock_ms = pool, provider, clock_ms
        self._role_by_group = dict(config.oidc_role_mapping)
        self._session_ms = config.oidc_session_hours * 3_600_000

    @asynccontextmanager
    async def _transaction(self):
        async with self._pool.acquire() as conn:
            try:
                async with conn.cursor() as cur:
                    yield cur
                await conn.commit()
            except BaseException:
                await conn.rollback()
                raise

    async def authorize(self) -> str:
        """浏览器要去的授权地址。"""
        now_ms = self._clock_ms()
        state, nonce, code_verifier = (secrets.token_urlsafe(32) for _ in range(3))
        url = await self._provider.authorization_url(state, nonce, code_verifier)
        async with self._transaction() as cur:
            await cur.execute("DELETE FROM gm_oidc_attempt WHERE created_ms<%s", (now_ms - ATTEMPT_TTL_MS,))
            await cur.execute("SELECT COUNT(*) FROM gm_oidc_attempt")
            if (await cur.fetchone())[0] >= MAX_PENDING_ATTEMPTS:
                raise GmHttpError(503, "登录请求过多，请稍后再试")
            await cur.execute("INSERT INTO gm_oidc_attempt (state,nonce,code_verifier,created_ms) VALUES (%s,%s,%s,%s)",
                              (state, nonce, code_verifier, now_ms))
        return url

    async def login(self, code: str, state: str) -> str:
        """授权码换后台会话令牌。"""
        nonce, code_verifier = await self._consume(state)
        identity = await self._provider.redeem(code, code_verifier, nonce)
        roles = ",".join(sorted({self._role_by_group[group] for group in identity.groups if group in self._role_by_group}))
        if not roles:
            logger.warning("GM OIDC login denied subject=%s: no identity provider group maps to a GM role", identity.subject)
            raise GmHttpError(403, "该账号没有可用的 GM 权限，请联系管理员")
        token, now_ms = secrets.token_urlsafe(32), self._clock_ms()
        operator = identity.subject.encode().hex()
        async with self._transaction() as cur:
            await cur.execute("DELETE FROM gm_session WHERE expires_ms<=%s", (now_ms,))
            # 角色整体换成这次分组映射出来的，他别处还没到期的会话也一起换。
            await cur.execute("UPDATE gm_session SET roles=%s WHERE operator_name=UNHEX(%s)", (roles, operator))
            await cur.execute("INSERT INTO gm_session (token_sha256,operator_name,roles,expires_ms) "
                              "VALUES (UNHEX(%s),UNHEX(%s),%s,%s)", (_token_hash(token), operator, roles, now_ms + self._session_ms))
        logger.info("GM OIDC login accepted subject=%s roles=%s", identity.subject, roles)
        return token

    async def _consume(self, state: str) -> tuple[str, str]:
        """取出即删：同一个 state 只能换一次，两个并发请求里只有删到行的那一个继续。"""
        async with self._transaction() as cur:
            await cur.execute("SELECT nonce,code_verifier,created_ms FROM gm_oidc_attempt WHERE state=%s", (state,))
            row = await cur.fetchone()
            await cur.execute("DELETE FROM gm_oidc_attempt WHERE state=%s", (state,))
            taken = cur.rowcount == 1
        if row is None or not taken or self._clock_ms() - row[2] > ATTEMPT_TTL_MS:
            raise GmHttpError(401, "登录已过期或已使用，请重新登录")
        return row[0], row[1]

    async def principal(self, token: str) -> Principal | None:
        async with self._transaction() as cur:
            await cur.execute("SELECT operator_name,roles FROM gm_session WHERE token_sha256=UNHEX(%s) AND expires_ms>%s",
                              (_token_hash(token), self._clock_ms()))
            row = await cur.fetchone()
        return None if row is None else Principal.with_roles(bytes(row[0]).decode(), row[1].split(","))

    async def logout(self, token: str) -> None:
        async with self._transaction() as cur:
            await cur.execute("DELETE FROM gm_session WHERE token_sha256=UNHEX(%s)", (_token_hash(token),))
