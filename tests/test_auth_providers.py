"""第三方登录渠道：请求形状、账号串、故障与凭证无效的区分、身份令牌一次性消费、Apple 撤销、启动期配置门禁。

渠道全部由本地假服务端扮演，不连外网。
"""

import asyncio
import json
import logging
from types import SimpleNamespace

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa

from login_fakes import FakeRedis
from test_login_flow import Cluster, details, make_context
from xuanming.http_body import read_limited
from xuanming.login import keys, tips
from xuanming.login.account_deletion import AccountDeletionService
from xuanming.login.auth_providers import CHANNELS, AuthProviders, AuthProviderUnavailable, AuthResult
from xuanming.login.logic import account_deletion, login
from xuanming.login.passport import PassportSessionEnforcer, PassportUserStatus
from xuanming.payment.channel_crypto import b64url_decode, b64url_encode, es256_verify_raw, jwt_sign, rs256_sign_raw
from xuanming.protocol import Protocol

NOW = 1_800_000_000
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
OTHER_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
APPLE_KEY = ec.generate_private_key(ec.SECP256R1())
APPLE_PEM = APPLE_KEY.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                    serialization.NoEncryption()).decode()
GOOGLE_ID = "app.apps.googleusercontent.com"
ISSUERS = {"apple": "https://appleid.apple.com", "google": "accounts.google.com", "passport": "https://passport.test"}
AUDIENCES = {"apple": "com.x.game", "google": GOOGLE_ID, "passport": "game-client"}
JWKS_PATHS = {"apple": "/auth/keys", "google": "/oauth2/v3/certs", "passport": "/.well-known/jwks"}


def jwk(key, kid="k1", **extra):
    numbers = key.public_key().public_numbers()
    n = numbers.n.to_bytes((numbers.n.bit_length() + 7) // 8, "big")
    return {"kty": "RSA", "kid": kid, "use": "sig", "alg": "RS256", "n": b64url_encode(n), "e": "AQAB"} | extra


def make_token(channel, key=KEY, header=None, **claims):
    values = {"iss": ISSUERS[channel], "aud": AUDIENCES[channel], "sub": "user-1", "iat": NOW - 10, "exp": NOW + 600}
    if channel == "passport":
        values["tokenType"] = "id-token"
    values = {name: value for name, value in (values | claims).items() if value is not None}
    return jwt_sign({"alg": "RS256", "kid": "k1"} | (header or {}), values, lambda text: rs256_sign_raw(key, text))


class Platform:
    """扮演各渠道：记下请求，按路径回 ``(status, body)``；body 给列表时分几个包慢慢写。"""

    def __init__(self):
        self.seen, self.replies, self.gate = [], {}, None

    async def handle(self, request):
        form = dict(await request.post()) if request.method == "POST" else {}
        self.seen.append(SimpleNamespace(path=request.path, query=dict(request.query), form=form,
                                         content_type=request.headers.get("Content-Type", "")))
        if self.gate is not None:
            await self.gate.wait()
        status, body = self.replies[request.path]
        if isinstance(body, dict):
            body = json.dumps(body)
        if not isinstance(body, list):
            return web.Response(status=status, text=body)
        response = web.StreamResponse(status=status)
        await response.prepare(request)
        for part in body:
            await response.write(part.encode())
            await asyncio.sleep(0.02)
        return response


def on_platform(work, **variables):
    """起假服务端，按环境变量装好渠道，再跑 ``work(env)``。变量名不带 ``LOGIN_`` 前缀。"""

    async def main():
        platform, app, now = Platform(), web.Application(), [float(NOW)]
        app.router.add_route("*", "/{tail:.*}", platform.handle)
        for path in JWKS_PATHS.values():
            platform.replies[path] = (200, {"keys": [jwk(KEY)]})
        async with TestServer(app) as server:
            base = str(server.make_url("/")).rstrip("/")
            environ = {"LOGIN_RUN_MODE": "test"}
            for name, value in ({f"{channel.upper()}_ENDPOINT": base for channel in CHANNELS} | variables).items():
                environ[f"LOGIN_{name}"] = value
            redis = FakeRedis(clock_ms=lambda: now[0] * 1000)
            providers = AuthProviders.from_env(environ, redis, satoken_redis=redis, clock=lambda: now[0])
            try:
                await work(SimpleNamespace(platform=platform, providers=providers, redis=redis, now=now, server=server,
                                           validate=providers.validate))
            finally:
                await providers.close()

    asyncio.run(main())


ALL = dict(WECHAT_APP_ID="wx-app", WECHAT_APP_SECRET="s-app", WECHAT_MINIGAME_APP_ID="wx-mini",
           WECHAT_MINIGAME_APP_SECRET="s-mini", DOUYIN_MINIGAME_APP_ID="tt", DOUYIN_MINIGAME_APP_SECRET="s-tt",
           QQ_APP_ID="1101", APPLE_CLIENT_ID="com.x.game", GOOGLE_CLIENT_ID=GOOGLE_ID,
           PASSPORT_ISSUER="https://passport.test", PASSPORT_CLIENT_ID="game-client")
OPENID_OK = {f"{channel}_REQUIRE_UNIONID": "false" for channel in ("WECHAT", "WECHAT_MINIGAME", "DOUYIN_MINIGAME", "QQ")}
APP, MINI, DOUYIN, ME = ("/sns/oauth2/access_token", "/sns/jscode2session", "/mgplatform/api/apps/jscode2session",
                         "/oauth2.0/me")


async def rejected(env, channel, credential="cred-7Zq"):
    """返回这份凭证被拒时的错误类别，并核对错误文案里没有凭证与密钥。"""
    with pytest.raises((PermissionError, AuthProviderUnavailable)) as caught:
        await env.validate(channel, credential)
    text = f"{caught.value!r} {caught.value.__cause__!r}"
    assert credential not in text and "s-mini" not in text and "s-app" not in text
    return type(caught.value)


# -- 微信 / QQ / 抖音 ------------------------------------------------------------------------------


def test_each_channel_calls_its_own_endpoint_and_names_the_account_by_unionid():
    async def work(env):
        env.platform.replies |= {
            APP: (200, {"openid": "o-app", "unionid": "U1", "access_token": "x"}),
            MINI: (200, {"openid": "o-mini", "unionid": "U1", "session_key": "never", "errcode": 0}),
            DOUYIN: (200, {"error": 0, "openid": "o-tt", "unionid": "U2"}),
            ME: (200, 'callback( {"client_id":"1101","openid":"o-qq","unionid":"U3"} );\n'),
        }
        assert await env.validate("wechat", "code-1") == AuthResult("wx_U1", "wechat", "o-app")
        # 同一主体下同一个人从 App 和小游戏进来是同一个账号
        assert await env.validate("wechat_minigame", "code-2") == AuthResult("wx_U1", "wechat_minigame", "o-mini")
        assert await env.validate("douyin_minigame", "code-3") == AuthResult("dy_U2", "douyin_minigame", "o-tt")
        assert await env.validate("qq", "tok") == AuthResult("qq_U3", "qq")
        app, mini, douyin, qq = env.platform.seen
        assert (app.path, app.query) == (APP, {"appid": "wx-app", "secret": "s-app", "code": "code-1",
                                               "grant_type": "authorization_code"})
        assert (mini.path, mini.query) == (MINI, {"appid": "wx-mini", "secret": "s-mini", "js_code": "code-2",
                                                  "grant_type": "authorization_code"})
        assert (douyin.path, douyin.query) == (DOUYIN, {"appid": "tt", "secret": "s-tt", "code": "code-3"})
        assert douyin.content_type == "application/json"
        assert (qq.path, qq.query) == (ME, {"access_token": "tok", "fmt": "json", "unionid": "1"})

    on_platform(work, **ALL)


def test_a_missing_unionid_is_refused_unless_openid_accounts_are_allowed():
    replies = {APP: (200, {"openid": "o1"}), MINI: (200, {"openid": "o1"}), DOUYIN: (200, {"openid": "o1"}),
               ME: (200, {"client_id": "1101", "openid": "o1"})}

    async def strict(env):
        env.platform.replies |= replies
        for channel in ("wechat", "wechat_minigame", "douyin_minigame", "qq"):
            assert await rejected(env, channel) is AuthProviderUnavailable

    async def relaxed(env):
        env.platform.replies |= replies
        accounts = [(await env.validate(channel, "c")).account
                    for channel in ("wechat", "wechat_minigame", "douyin_minigame", "qq")]
        assert accounts == ["wx_o1", "wx_o1", "dy_o1", "qq_o1"]
        assert "unionid" not in env.platform.seen[-1].query

    on_platform(strict, **ALL)
    on_platform(relaxed, **ALL, **OPENID_OK, QQ_REQUEST_UNIONID="false")


def test_platform_faults_are_told_apart_from_bad_credentials():
    bad, fault = PermissionError, AuthProviderUnavailable
    cases = [(channel, path, (status, body), fault) for channel, path in
             (("wechat", APP), ("wechat_minigame", MINI), ("douyin_minigame", DOUYIN), ("qq", ME))
             for status, body in ((500, "{}"), (302, ""), (200, "oops"), (200, "[]"), (200, {"openid": 5}), (200, {}),
                                  (200, " " * (1 << 20) + "{}"))]
    cases += [("wechat", APP, (200, {"errcode": code}), fault) for code in (-1, 40001, 40013, 40125, 40164, 41002, 45009, 45011)]
    cases += [("wechat", APP, (200, {"errcode": code}), bad) for code in (40029, 40163, 42003)]
    cases += [("wechat_minigame", MINI, (200, {"errcode": code}), kind) for code, kind in
              ((40013, fault), (45011, bad), (40029, bad), (40226, bad))]  # 45011 在小游戏接口上按用户限频
    cases += [("douyin_minigame", DOUYIN, (200, {"error": 1, "errcode": 40018}), bad),
              ("douyin_minigame", DOUYIN, (200, {"error": 0, "errcode": 7}), bad),
              ("qq", ME, (200, {"error": 100016, "error_description": "cred-7Zq"}), bad),
              ("qq", ME, (200, {"client_id": "other", "openid": "o"}), bad)]  # 发给别的应用的令牌

    async def work(env):
        for channel, path, reply, expected in cases:
            env.platform.replies[path] = reply
            assert await rejected(env, channel) is expected, (channel, reply[0], str(reply[1])[:80])
        await env.server.close()
        assert await rejected(env, "wechat") is fault

    on_platform(work, **ALL)


def test_channels_are_closed_by_default_and_empty_credentials_never_reach_the_platform():
    async def closed(env):
        assert env.providers.enabled == ("satoken",)
        for channel in ("wechat", "qq", "wechat_minigame", "douyin_minigame", "apple", "google", "passport", "steam"):
            assert await rejected(env, channel) is PermissionError  # 没开的和不认识的一样，回账号不存在

    async def empty(env):
        for channel in CHANNELS:
            with pytest.raises(PermissionError):
                await env.validate(channel, "")
        assert env.platform.seen == []

    on_platform(closed)
    on_platform(empty, **ALL)


def test_a_reply_arriving_in_several_packets_is_read_to_the_end():
    async def work(env):
        env.platform.replies[APP] = (200, ['{"openid":"o1",', '"unionid":', '"U1"}'])
        assert (await env.validate("wechat", "c")).account == "wx_U1"
        document = json.dumps({"keys": [jwk(KEY)]})
        env.platform.replies["/auth/keys"] = (200, [document[:100], document[100:]])
        assert (await env.validate("apple", make_token("apple"))).account == "apple_user-1"

    class Trickle:
        def __init__(self, *parts):
            self.parts = list(parts)

        async def read(self, limit):
            return self.parts.pop(0)[:limit] if self.parts else b""

    assert asyncio.run(read_limited(Trickle(b"ab", b"cd"), 4)) == b"abcd"
    assert len(asyncio.run(read_limited(Trickle(b"ab", b"cd", b"ef"), 4))) == 5  # 超限时只多读一个字节
    on_platform(work, **ALL)


def test_satoken_logins_come_from_the_auth_service_redis():
    async def work(env):
        await env.redis.set("satoken:login:token:T1", "alice")
        assert await env.validate("satoken", "T1") == AuthResult("alice", "satoken")
        assert await rejected(env, "satoken", "T2") is PermissionError
        env.redis.fail.add("get")
        assert await rejected(env, "satoken", "T1") is PermissionError

    on_platform(work)


# -- 身份令牌 --------------------------------------------------------------------------------------


def test_identity_tokens_are_verified_and_used_once():
    async def work(env):
        token = make_token("apple")
        assert await env.validate("apple", token) == AuthResult("apple_user-1", "apple")
        assert env.platform.seen[0].path == "/auth/keys"
        assert await rejected(env, "apple", token) is PermissionError  # 截获的令牌在合法客户端用过之后就用不了
        (used,) = (key for key in env.redis.data if key.startswith(b"login:idtoken:used:v1:apple:{"))
        assert token.encode() not in used and b"user-1" not in used
        assert env.redis.ttl_ms(used) == 660_000  # 到令牌过期加一分钟时钟偏差
        for issuer in ("accounts.google.com", "https://accounts.google.com"):
            token = make_token("google", iss=issuer, aud=["x", GOOGLE_ID], sub=issuer[-3:] + issuer[:5])
            assert (await env.validate("google", token)).account.startswith("google_")
        env.redis.fail.add("set")
        assert await rejected(env, "apple", make_token("apple", sub="u2")) is AuthProviderUnavailable  # 登记不了就不放行
        env.redis.fail.clear()
        edge = make_token("apple", exp=NOW - 59, iat=NOW + 59, nbf=NOW + 59)
        assert (await env.validate("apple", edge)).account == "apple_user-1"

    on_platform(work, **ALL)


def test_identity_tokens_with_bad_claims_signatures_or_shapes_are_refused():
    good = make_token("apple")
    head, body, signature = good.split(".")
    none = b64url_encode(b'{"alg":"none","kid":"k1"}') + f".{body}."
    bad = [make_token("apple", **claims) for claims in (
        {"iss": "https://evil"}, {"iss": None}, {"aud": "other"}, {"aud": ["other"]}, {"aud": None}, {"sub": ""},
        {"sub": None}, {"sub": 7}, {"exp": NOW - 60}, {"exp": None}, {"exp": str(NOW + 9)}, {"exp": NOW + 9.5},
        {"iat": NOW + 61}, {"iat": None}, {"nbf": NOW + 61}, {"exp": True})]
    bad += [make_token("apple", key=OTHER_KEY), make_token("apple", header={"alg": "HS256"}), none,
            make_token("apple", header={"kid": ""}), make_token("apple", header={"kid": None}),
            f"{head}.{b64url_encode(b64url_decode(body).replace(b'user-1', b'user-2'))}.{signature}",
            f"{head}.{body}.{signature[:-4]}AAAA", f"{head}.{body}", "a.b.c", "", "x" * 17_000, f"{head}=.{body}.{signature}",
            b64url_encode(b"[]") + f".{body}.{signature}"]

    async def work(env):
        for index, token in enumerate(bad):
            with pytest.raises(PermissionError):
                await env.validate("apple", token)
                pytest.fail(f"accepted bad token #{index}")
        assert not [key for key in env.redis.data if b"idtoken" in key]  # 验签不过的不占用登记
        assert (await env.validate("apple", good)).account == "apple_user-1"

    on_platform(work, **ALL)


def test_signing_keys_are_cached_refetched_sparingly_and_survive_an_outage():
    async def work(env):
        platform, path = env.platform, "/auth/keys"
        fetches = lambda: sum(request.path == path for request in platform.seen)  # noqa: E731

        async def settle():
            while tasks := [task for task in asyncio.all_tasks() if task.get_name() == "jwks-apple"]:
                await asyncio.gather(*tasks)

        def token(kid="k1", key=KEY, sub="u"):
            when = int(env.now[0])
            return make_token("apple", key=key, header={"kid": kid}, sub=f"{sub}{when}", iat=when, exp=when + 600)

        # 并发的第一批登录共用一次拉取；先走的那个不会让后面等着的一起失败
        platform.gate = asyncio.Event()
        waiting = [asyncio.create_task(env.validate("apple", token(sub=f"c{n}"))) for n in range(4)]
        await asyncio.sleep(0.05)
        waiting[0].cancel()
        platform.gate.set()
        results = await asyncio.gather(*waiting, return_exceptions=True)
        assert isinstance(results[0], asyncio.CancelledError) and all(isinstance(r, AuthResult) for r in results[1:])
        platform.gate = None
        assert fetches() == 1
        # 不认识的 kid：一分钟内不重拉，按凭证无效；渠道换了密钥之后等一次重拉就认得
        assert await rejected(env, "apple", token("k2", OTHER_KEY)) is PermissionError and fetches() == 1
        platform.replies[path] = (200, {"keys": [jwk(KEY), jwk(OTHER_KEY, "k2")]})
        env.now[0] += 60
        assert await env.validate("apple", token("k2", OTHER_KEY)) and fetches() == 2
        # 过了新鲜期照用认识的公钥，后台换新；渠道坏了最多再撑一天
        platform.replies[path] = (503, "")
        env.now[0] += 3600
        assert await env.validate("apple", token())
        await settle()
        assert fetches() == 3
        assert await rejected(env, "apple", token("k9")) is AuthProviderUnavailable  # 公钥过了期又拉不到：分不清，按故障
        env.now[0] += 86400 - 3600 - 1
        assert await env.validate("apple", token())
        await settle()
        env.now[0] += 61
        assert await rejected(env, "apple", token()) is AuthProviderUnavailable

    on_platform(work, **ALL)


def test_a_key_set_without_a_usable_key_is_a_platform_fault():
    weak = rsa.generate_private_key(public_exponent=65537, key_size=1024)
    useless = [jwk(KEY, use="enc"), jwk(KEY, alg="RS512"), jwk(KEY, kty="EC"), jwk(weak), jwk(KEY, e="Ag"), jwk(KEY, kid=""),
               jwk(KEY, n="!!"), "k1", {"kty": "RSA", "kid": "k1"}]

    async def work(env):
        for document in ({"keys": useless}, {"keys": {}}, {}, "nope"):
            env.platform.replies["/auth/keys"] = (200, document)
            assert await rejected(env, "apple", make_token("apple")) is AuthProviderUnavailable
            env.now[0] += 60
        env.platform.replies["/auth/keys"] = (200, {"keys": [*useless, jwk(KEY)]})
        assert await env.validate("apple", make_token("apple"))

    on_platform(work, **ALL)


def test_the_official_passport_takes_only_short_lived_identity_tokens():
    async def work(env):
        assert await env.validate("passport", make_token("passport")) == AuthResult(
            "passport_user-1", "passport", identity_issued_at=NOW - 10)
        for claims, expected in (({"tokenType": "access-token"}, PermissionError), ({"tokenType": None}, PermissionError),
                                 ({"tokenType": "refresh-token", "exp": NOW + 90_000}, PermissionError),
                                 ({"sub": "a b"}, PermissionError), ({"sub": "x" * 183}, PermissionError),
                                 ({"exp": NOW - 10, "iat": NOW - 10}, PermissionError),
                                 ({"exp": NOW + 7300}, AuthProviderUnavailable)):  # 有效期配太长是部署的问题
            assert await rejected(env, "passport", make_token("passport", **claims)) is expected, claims

    on_platform(work, **ALL)


# -- Apple 撤销 ------------------------------------------------------------------------------------

REVOKE = dict(APPLE_TEAM_ID="TEAM123456", APPLE_KEY_ID="KEY1234567", APPLE_PRIVATE_KEY=APPLE_PEM)


def test_apple_revocation_exchanges_the_code_then_revokes_the_refresh_token():
    async def work(env):
        revoker, replies = env.providers.apple_revoker, env.platform.replies
        replies["/auth/token"] = (200, {"access_token": "a1", "refresh_token": "r1"})
        replies["/auth/revoke"] = (200, "")
        grant = await revoker.exchange_code("code-1")
        await revoker.revoke(grant)
        exchange, revoke = env.platform.seen
        head, body, signature = exchange.form.pop("client_secret").split(".")
        es256_verify_raw(APPLE_KEY.public_key(), f"{head}.{body}".encode(), b64url_decode(signature))
        assert json.loads(b64url_decode(head)) == {"alg": "ES256", "kid": "KEY1234567"}
        assert json.loads(b64url_decode(body)) == {"iss": "TEAM123456", "iat": NOW, "exp": NOW + 300,
                                                   "aud": "https://appleid.apple.com", "sub": "com.x.game"}
        assert exchange.form == {"client_id": "com.x.game", "code": "code-1", "grant_type": "authorization_code"}
        assert (revoke.path, revoke.form["token"], revoke.form["token_type_hint"]) == ("/auth/revoke", "r1", "refresh_token")

        replies["/auth/token"] = (200, {"access_token": "a1"})
        assert await revoker.exchange_code("code-2") == ("a1", "access_token")
        for reply, expected in (((400, {"error": "invalid_grant"}), PermissionError),
                                ((400, {"error": "invalid_client"}), AuthProviderUnavailable),
                                ((500, ""), AuthProviderUnavailable), ((200, "oops"), AuthProviderUnavailable),
                                ((200, {}), AuthProviderUnavailable)):
            replies["/auth/token"] = reply
            with pytest.raises(expected):
                await revoker.exchange_code("code-3")
        replies["/auth/revoke"] = (400, {"error": "invalid_client"})
        with pytest.raises(AuthProviderUnavailable):
            await revoker.revoke(grant)
        calls = len(env.platform.seen)
        for code in ("", "x" * 4097):
            with pytest.raises(PermissionError):
                await revoker.exchange_code(code)
        assert len(env.platform.seen) == calls

    on_platform(work, **ALL, **REVOKE)


# -- 启动期门禁 ------------------------------------------------------------------------------------


def test_half_configured_or_unsafe_channels_refuse_to_start(caplog):
    def load(mode="prod", **variables):
        return AuthProviders.from_env({"LOGIN_RUN_MODE": mode} | {f"LOGIN_{k}": v for k, v in variables.items()}, None)

    wechat = dict(WECHAT_APP_ID="wx1", WECHAT_APP_SECRET="9f8e7d")
    passport = dict(PASSPORT_ISSUER="https://p.example", PASSPORT_CLIENT_ID="game", PASSPORT_ADMIN_CLIENT_ID="admin",
                    PASSPORT_ADMIN_CLIENT_SECRET="9f8e7d")
    apple = dict(APPLE_CLIENT_ID="com.x.game")
    p384 = ec.generate_private_key(ec.SECP384R1()).private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
    assert load().enabled == () and load(WECHAT_APP_ID="", WECHAT_APP_SECRET=" ").enabled == ()
    assert load(**wechat).enabled == ("wechat",) and load(**passport).passport_admin is not None
    assert load(**apple, **REVOKE).apple_revoker is not None and load(**apple).apple_revoker is None
    assert "不会撤销 Sign in with Apple" in caplog.text
    assert load(QQ_APP_ID="1", QQ_REQUEST_UNIONID="false", QQ_REQUIRE_UNIONID="false").enabled == ("qq",)
    bad = [
        {"WECHAT_APP_ID": "wx1"}, {"WECHAT_APP_SECRET": "9f8e7d"}, wechat | {"WECHAT_APP_ID": "${WX}"},
        wechat | {"WECHAT_APP_SECRET": "9f8e7d\n"}, wechat | {"WECHAT_APP_SECRET": "change-me-please"},
        wechat | {"WECHAT_ENDPOINT": "http://127.0.0.1:1"}, wechat | {"WECHAT_ENDPOINT": "https://u@h"},
        wechat | {"WECHAT_ENDPOINT": "https://h/?a=1"}, wechat | {"WECHAT_ENDPOINT": "https://"},
        wechat | {"WECHAT_REQUIRE_UNIONID": "maybe"},
        wechat | {"WECHAT_MINIGAME_APP_ID": "wx1", "WECHAT_MINIGAME_APP_SECRET": "abc"},
        {"DOUYIN_MINIGAME_APP_ID": "tt"}, {"QQ_APP_ID": "1", "QQ_REQUEST_UNIONID": "false"},
        {"GOOGLE_CLIENT_ID": "12345"}, {"GOOGLE_CLIENT_ID": ".apps.googleusercontent.com"},
        apple | {"APPLE_TEAM_ID": "TEAM123456"}, apple | REVOKE | {"APPLE_KEY_ID": "short"},
        apple | REVOKE | {"APPLE_PRIVATE_KEY": "not a key"}, apple | REVOKE | {"APPLE_PRIVATE_KEY": p384}, dict(REVOKE),
        passport | {"PASSPORT_ISSUER": "https://p.example/"}, passport | {"PASSPORT_ADMIN_CLIENT_ID": "game"},
        {"PASSPORT_ISSUER": "https://p.example", "PASSPORT_CLIENT_ID": "game"},
        {"PASSPORT_ISSUER": "http://p.example", "PASSPORT_CLIENT_ID": "game"},
    ]
    for variables in bad:
        with pytest.raises(ValueError) as caught:
            load(**variables)
        assert "9f8e7d" not in str(caught.value)
    # 开发环境放行沙箱地址与占位密钥
    assert load("dev", **wechat | {"WECHAT_ENDPOINT": "http://127.0.0.1:1", "WECHAT_APP_SECRET": "dev-secret"}).enabled


# -- 登录与注销 ------------------------------------------------------------------------------------


class ChannelCluster(Cluster):
    identities, deletions = (), ()

    async def data_service(self, path, data, timeout=None):
        method, p = path.rsplit("/", 1)[1], self.protocol
        if method == "UpsertAccountChannelIdentity":
            self.calls.append(method)
            if method in self.unavailable:
                raise ConnectionError("down")
            request = p.parse("data_service.UpsertAccountChannelIdentityRequest", data)
            assert request.auth.caller == "login" and len(request.auth.signature_hex) == 64
            self.identities += ((request.account, request.channel, request.open_id),)
            return b""
        if method == "RequestAccountDeletion":
            self.deletions += (p.parse("data_service.RequestAccountDeletionRequest", data).account,)
            return p.message("data_service.AccountDeletionResponse", outcome=1,
                             lifecycle={"deletion_state": 1, "deletion_execute_after_ms": 5000}).SerializeToString()
        return await super().data_service(path, data, timeout)


def channel_login(work, providers):
    async def main():
        protocol = Protocol()
        cluster = ChannelCluster(protocol)
        ctx = make_context(protocol, cluster, [])
        ctx.auth_providers = providers

        async def run(auth_type, token="t", session=None):
            return await login.run(ctx, protocol.message("loginpb.LoginRequest", auth_type=auth_type, auth_token=token),
                                   session)

        await work(SimpleNamespace(protocol=protocol, cluster=cluster, ctx=ctx, run=run))

    asyncio.run(main())


class Fixed:
    """按预置结果回答的渠道。"""

    apple_revoker = passport_admin = None

    def __init__(self, *outcomes):
        self.outcomes = list(outcomes)

    async def validate(self, channel, credential):
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    async def close(self):
        pass


def test_a_channel_login_issues_tokens_and_records_the_openid():
    async def work(env):
        first = await env.run("wechat_minigame")
        assert not first.HasField("error_message") and first.access_token
        assert env.cluster.identities == (("wx_U1", "wechat_minigame", "o1"),)
        assert (await env.ctx.tokens.validate_access(first.access_token)).auth_type == "wechat_minigame"
        bound = await env.run("access_token", first.access_token, details(env.protocol))
        assert not bound.HasField("error_message") and len(env.cluster.identities) == 1
        assert await env.ctx.login_redis.get(keys.login_session_key("gate-uuid:91")) == b"wx_U1"
        env.cluster.unavailable.add("UpsertAccountChannelIdentity")  # 记不上不挡登录
        assert (await env.run("wechat_minigame")).access_token
        assert (await env.run("qq")).access_token and env.cluster.calls.count("UpsertAccountChannelIdentity") == 2
        assert (await env.run("wechat")).error_message.id == tips.AUTH_PROVIDER_UNAVAILABLE
        assert (await env.run("wechat")).error_message.id == tips.ACCOUNT_NOT_FOUND

    mini = AuthResult("wx_U1", "wechat_minigame", "o1")
    channel_login(work, Fixed(mini, mini, AuthResult("qq_U1", "qq"), AuthProviderUnavailable("down"), PermissionError("bad")))


def test_a_passport_login_is_refused_when_the_password_changed_after_the_token():
    async def work(env):
        async def lookup(sub):
            return PassportUserStatus(sub=sub, password_changed_at=100)

        env.ctx.passport_sessions = PassportSessionEnforcer(SimpleNamespace(lookup_user=lookup), env.ctx.tokens)
        assert (await env.run("passport")).error_message.id == tips.PASSPORT_CREDENTIAL_CHANGED
        fresh = await env.run("passport")
        assert (await env.ctx.tokens.validate_access(fresh.access_token)).identity_issued_at == 101
        request = env.protocol.message("loginpb.AccountDeletionRequest", auth_type="passport", auth_token="t")
        refused = await account_deletion.request_deletion(env.ctx, request, None)
        assert refused.error_message.id == tips.PASSPORT_CREDENTIAL_CHANGED and env.cluster.deletions == ()

    old, new = (AuthResult("passport_u1", "passport", identity_issued_at=when) for when in (100, 101))
    channel_login(work, Fixed(old, new, old))


def test_deleting_an_apple_account_revokes_the_grant_after_the_deletion_is_scheduled(caplog):
    events = []

    class Revoker:
        error = None

        async def exchange_code(self, code):
            events.append(("exchange", code))
            if self.error is not None:
                raise self.error
            return "r1", "refresh_token"

        async def revoke(self, grant):
            events.append(("revoke", grant))
            raise AuthProviderUnavailable("down")  # 注销已经提交，撤销失败不改结果

    async def work(env):
        ctx, revoker = env.ctx, Revoker()
        ctx.account_deletion = AccountDeletionService(env.protocol, ctx.data, ctx.tokens, None, None, revoker)
        request = env.protocol.message("loginpb.AccountDeletionRequest", auth_type="apple", auth_token="t",
                                       authorization_code="code-1")
        for error, expected in ((PermissionError("used"), tips.ACCOUNT_DELETION_REAUTH_REQUIRED),
                                (AuthProviderUnavailable("down"), tips.AUTH_PROVIDER_UNAVAILABLE)):
            revoker.error = error
            reply = await account_deletion.request_deletion(ctx, request, None)
            assert reply.error_message.id == expected and env.cluster.deletions == ()  # 授权码不对，注销状态不动
        revoker.error = None
        events.clear()
        reply = await account_deletion.request_deletion(ctx, request, None)
        assert not reply.HasField("error_message") and env.cluster.deletions == ("apple_u1",)
        assert events == [("exchange", "code-1"), ("revoke", ("r1", "refresh_token"))]

    with caplog.at_level(logging.ERROR):
        channel_login(work, Fixed(*[AuthResult("apple_u1", "apple")] * 3))
    assert "Apple token revoke failed" in caplog.text and "code-1" not in caplog.text
