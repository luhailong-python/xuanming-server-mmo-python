"""GM 后台的企业登录：身份令牌校验、授权码流程、会话与角色，以及它对双人复核里「两个人」的约束。"""

import base64
import contextlib
import dataclasses
import hashlib
import hmac
import json
import uuid
from types import SimpleNamespace
from urllib.parse import parse_qs, unquote_plus, urlsplit

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec, padding, rsa
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature
from sqlite_mysql import SqlitePool
from test_gm_admin import _async_test, _FakeClock

from xuanming.gm_admin import GameOpsClient, GameServicesClient, GmAdminConfig, GmSso, OidcProvider, SqlGmJournal, create_gm_app
from xuanming.gm_admin.sso import LoginFailure, _verified_claims
from xuanming.payment.channel_crypto import ChannelHttpClient, b64url_encode, jwt_sign
from xuanming.protocol import Protocol

CLIENT_ID, CLIENT_SECRET = "gm console", "client-secret/with+odd=chars"
RSA_KEY, OTHER_RSA_KEY = (rsa.generate_private_key(65537, 2048) for _ in range(2))
EC_KEYS = {"ES256": ec.generate_private_key(ec.SECP256R1()), "ES384": ec.generate_private_key(ec.SECP384R1()),
           "ES512": ec.generate_private_key(ec.SECP521R1())}
CURVES = {"ES256": "P-256", "ES384": "P-384", "ES512": "P-521"}
HASHES = {"256": hashes.SHA256(), "384": hashes.SHA384(), "512": hashes.SHA512()}


def number(value: int) -> str:
    return b64url_encode(value.to_bytes((value.bit_length() + 7) // 8, "big"))


def rsa_jwk(key, **extra):
    numbers = key.public_key().public_numbers()
    return {"kty": "RSA", "kid": "rsa", "use": "sig", "n": number(numbers.n), "e": number(numbers.e), **extra}


def ec_jwk(algorithm):
    numbers = EC_KEYS[algorithm].public_key().public_numbers()
    return {"kty": "EC", "kid": algorithm, "crv": CURVES[algorithm], "x": number(numbers.x), "y": number(numbers.y)}


JWKS = {"keys": [{"kty": "oct", "k": "AAAA"}, rsa_jwk(RSA_KEY), *map(ec_jwk, EC_KEYS)]}


def signed(claims, algorithm="RS256", key=None, **header):
    def sign(data: bytes) -> bytes:
        digest = HASHES[algorithm[2:]]
        if algorithm in EC_KEYS:
            size = (EC_KEYS[algorithm].key_size + 7) // 8
            r, s = decode_dss_signature(EC_KEYS[algorithm].sign(data, ec.ECDSA(digest)))
            return r.to_bytes(size, "big") + s.to_bytes(size, "big")
        scheme = padding.PKCS1v15() if algorithm[0] == "R" else padding.PSS(padding.MGF1(digest), digest.digest_size)
        return (key or RSA_KEY).sign(data, scheme, digest)

    kid = algorithm if algorithm in EC_KEYS else "rsa"
    return jwt_sign({"alg": algorithm, "kid": kid, **header}, claims, sign)


def test_only_published_asymmetric_keys_verify_a_token():
    for algorithm in ("RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512"):
        assert _verified_claims(signed({"sub": "a"}, algorithm), JWKS) == {"sub": "a"}, algorithm
    assert _verified_claims(signed({"sub": "a"}, typ="JWT", kid=None), JWKS)  # 没写 kid 就逐把试

    good = signed({"sub": "a"})
    header, payload, signature = good.split(".")
    forged_with_public_key = jwt_sign({"alg": "HS256", "kid": "rsa"}, {"sub": "a"}, lambda data: hmac.digest(
        CLIENT_SECRET.encode(), data, "sha256"))
    weak = rsa.generate_private_key(65537, 1024)
    refused = {
        "别人的钥匙": (signed({"sub": "a"}, key=OTHER_RSA_KEY), JWKS),
        "对称签名": (forged_with_public_key, JWKS),
        "不签名": (jwt_sign({"alg": "none"}, {"sub": "a"}, lambda _: b"x"), JWKS),
        "改过内容": (f"{header}.{b64url_encode(b'{}')}.{signature}", JWKS),
        "没公布的 kid": (signed({"sub": "a"}, kid="gone"), JWKS),
        "钥匙只给别的算法": (good, {"keys": [rsa_jwk(RSA_KEY, alg="PS256")]}),
        "加密用的钥匙": (good, {"keys": [rsa_jwk(RSA_KEY, use="enc")]}),
        "太短的钥匙": (signed({"sub": "a"}, key=weak), {"keys": [rsa_jwk(weak)]}),
        "不认识的 crit": (signed({"sub": "a"}, crit=["b64"]), JWKS),
        "访问令牌": (signed({"sub": "a"}, typ="at+jwt"), JWKS),
        "空的 JWKS": (good, {}),
        "不是令牌": ("abc", JWKS),
    }
    for why, (token, jwks) in refused.items():
        with pytest.raises(ValueError):
            print(why, _verified_claims(token, jwks))


class FakeIdentityProvider:
    """发现文档、公钥、按授权码换身份令牌；像真的一样核对 PKCE、回调地址与客户端口令，一个授权码只换一次。"""

    def __init__(self, clock) -> None:
        self.clock, self.codes, self.document, self.token_calls = clock, {}, {}, 0

    async def start(self, stack) -> str:
        app = web.Application()
        app.router.add_get("/realm/.well-known/openid-configuration", lambda _: self._json(self.document))
        app.router.add_get("/realm/keys", lambda _: self._json(JWKS))
        app.router.add_post("/realm/token", self._token)
        server = await stack.enter_async_context(TestServer(app))
        self.issuer = str(server.make_url("/realm"))
        self.document = {
            "issuer": self.issuer, "authorization_endpoint": self.issuer + "/auth?tenant=1",
            "token_endpoint": self.issuer + "/token", "jwks_uri": self.issuer + "/keys",
        }
        return self.issuer

    async def _json(self, body):
        return web.json_response(body)

    async def _token(self, request):
        self.token_calls += 1
        form = await request.post()
        user, _, password = base64.b64decode(request.headers["Authorization"].removeprefix("Basic ")).decode().partition(":")
        assert (unquote_plus(user), unquote_plus(password)) == (CLIENT_ID, CLIENT_SECRET)
        grant = self.codes.pop(form["code"], None)
        challenge = b64url_encode(hashlib.sha256(form["code_verifier"].encode()).digest())
        if grant is None or (challenge, form["redirect_uri"]) != (grant["code_challenge"], grant["redirect_uri"]):
            return web.json_response({"error": "invalid_grant", "error_description": "secret detail"}, status=400)
        now = self.clock() // 1000
        return web.json_response({"access_token": "never-forwarded", "id_token": signed({
            "iss": self.issuer, "aud": CLIENT_ID, "iat": now, "exp": now + 60, "nonce": grant["nonce"], **grant["claims"]})})

    def sign_in(self, url: str, subject: str, *groups: str, **claims) -> dict[str, str]:
        """用户在身份提供方登录完，浏览器带着 code 与 state 回来。"""
        query = {name: values[0] for name, values in parse_qs(urlsplit(url).query).items()}
        assert query["tenant"] == "1" and query["client_id"] == CLIENT_ID and query["code_challenge_method"] == "S256"
        assert (query["response_type"], query["scope"]) == ("code", "openid profile")
        code = uuid.uuid4().hex
        self.codes[code] = {**query, "claims": {"sub": subject, "groups": list(groups), **claims}}
        return {"code": code, "state": query["state"]}


@contextlib.asynccontextmanager
async def enterprise_backend():
    clock = _FakeClock(start_ms=1_760_000_000_000)
    idp, protocol, pool = FakeIdentityProvider(clock), Protocol(), SqlitePool("gm_admin")
    async with contextlib.AsyncExitStack() as stack:
        config = GmAdminConfig(
            host="0.0.0.0", identity_mode="oidc", oidc_issuer=await idp.start(stack), oidc_client_id=CLIENT_ID,
            oidc_client_secret=CLIENT_SECRET, oidc_redirect_uri="https://gm.example.com/login",
            oidc_role_mapping=(("gm-ops", "gm_operator"), ("gm-leads", "gm_approver"), ("gm-audit", "gm_auditor")),
            admin_token="shared-token-from-native-mode", inbox_service="127.0.0.1:1", inbox_admin_token="x" * 16,
        )
        config.validate()
        http = ChannelHttpClient()
        stack.push_async_callback(http.close)
        sso = GmSso(pool, OidcProvider(config, http, clock=lambda: clock() / 1000), config, clock_ms=clock)
        services, ops = GameServicesClient(protocol, config, clock_ms=clock), GameOpsClient(protocol, config, clock_ms=clock)
        stack.push_async_callback(services.close)
        stack.push_async_callback(ops.close)
        journal = SqlGmJournal(pool, dual_control=config.dual_control_enforced, clock_ms=clock)
        client = await stack.enter_async_context(TestClient(TestServer(
            create_gm_app(journal, services, config, ops, sso=sso, clock_ms=clock))))

        async def call(method, path, token="", headers=None, **body):
            headers = {**({"X-Access-Token": token} if token else {}), **(headers or {})}
            async with client.request(method, path, json=body or None, headers=headers) as response:
                return response.status, (await response.json()).get("result")

        async def login(subject, *groups, **claims):
            _, started = await call("GET", "/gm/sso/authorize")
            status, result = await call("POST", "/gm/sso/token", **idp.sign_in(started["url"], subject, *groups, **claims))
            return result["token"] if status == 200 else status

        yield SimpleNamespace(clock=clock, idp=idp, call=call, login=login, pool=pool, config=config, sso=sso)


ORDER = {"target": "inbox", "command": "RevokeCosmeticGifts", "reason": "渠道拒付", "body": {"senderPlayerId": "7"}}


@_async_test
async def test_dual_control_needs_two_people_the_identity_provider_vouches_for():
    async with enterprise_backend() as h:
        assert await h.call("GET", "/gm/sso/config") == (200, {"mode": "oidc"})
        alice, bob = await h.login("alice", "gm-ops", "gm-leads"), await h.login("bob@corp", "gm-leads", "someone-else")
        status, draft = await h.call("POST", "/gm/ops/drafts", alice, clientRequestId=str(uuid.uuid4()), **ORDER)
        assert (status, draft["operator"]) == (200, "alice")
        send = f"/gm/ops/commands/{draft['id']}/send"
        # 她两种权限都有，还是批不了自己的；自报操作人、共用口令在这个模式下都不算数。
        assert (await h.call("POST", send, alice))[0] == 403
        assert (await h.call("POST", send, alice, {"X-Gm-Operator": "bob@corp"}))[0] == 403
        shared = {"X-Admin-Key": h.config.admin_token, "X-Gm-Operator": "bob@corp"}
        for path in ("/gm/overview", "/gm/ops/commands", "/gm/no-such-route"):
            assert (await h.call("GET", path, headers=shared))[0] == 401, path
        _, sent = await h.call("POST", send, bob)
        assert (sent["status"], sent["approver"]) == ("UNKNOWN", "bob@corp")  # 下游没起，结果未知
        assert (await h.call("POST", "/gm/ops/drafts", bob, clientRequestId=str(uuid.uuid4()), **ORDER))[0] == 403
        assert (await h.call("GET", "/gm/overview", bob))[1]["dualControl"] is True


@_async_test
async def test_a_login_attempt_works_once_and_only_for_five_minutes():
    async with enterprise_backend() as h:
        _, started = await h.call("GET", "/gm/sso/authorize")
        callback = h.idp.sign_in(started["url"], "alice", "gm-ops")
        for broken in ({**callback, "code": ""}, {"code": callback["code"]}, {**callback, "state": "x" * 65}):
            assert (await h.call("POST", "/gm/sso/token", **broken))[0] == 400
        assert (await h.call("POST", "/gm/sso/token", **{**callback, "state": "guessed"}))[0] == 401
        assert (await h.call("POST", "/gm/sso/token", **callback))[0] == 200
        assert (await h.call("POST", "/gm/sso/token", **callback))[0] == 401 and h.idp.token_calls == 1

        # 别人那次登录的授权码：PKCE 与 nonce 都对不上。
        _, first = await h.call("GET", "/gm/sso/authorize")
        _, second = await h.call("GET", "/gm/sso/authorize")
        stolen, mine = h.idp.sign_in(first["url"], "alice", "gm-ops"), h.idp.sign_in(second["url"], "mallory", "gm-ops")
        assert (await h.call("POST", "/gm/sso/token", code=stolen["code"], state=mine["state"]))[0] == 401

        _, late = await h.call("GET", "/gm/sso/authorize")
        h.clock.advance(300_001)
        assert (await h.call("POST", "/gm/sso/token", **h.idp.sign_in(late["url"], "alice", "gm-ops")))[0] == 401
        await h.call("GET", "/gm/sso/authorize")
        assert h.pool.db.execute("SELECT COUNT(*) FROM gm_oidc_attempt").fetchone() == (1,)  # 过期的在下一次发起时清掉


@_async_test
async def test_roles_follow_the_groups_and_sessions_end_on_time():
    async with enterprise_backend() as h:
        assert await h.login("carol") == 403 and await h.login("carol", "unmapped") == 403
        assert await h.login("no spaces", "gm-ops") == 401 and await h.login("x" * 65, "gm-ops") == 401
        assert h.pool.db.execute("SELECT COUNT(*) FROM gm_session").fetchone() == (0,)

        first = await h.login("alice", "gm-ops")
        draft = {"clientRequestId": str(uuid.uuid4()), **ORDER}
        assert (await h.call("POST", "/gm/ops/drafts", first, **draft))[0] == 200
        h.clock.advance(3_600_000)
        second = await h.login("alice", groups="gm-audit")  # 调岗了；有的身份提供方只有一个分组时给字符串
        for token in (first, second):  # 他还没到期的旧会话也只剩新角色
            assert (await h.call("GET", "/gm/ops/commands", token))[0] == 200
            assert (await h.call("POST", "/gm/ops/drafts", token, **draft))[0] == 403
        assert (await h.call("GET", "/sys/logout", second))[0] == 200
        assert (await h.call("GET", "/gm/overview", second))[0] == 401
        assert (await h.call("GET", "/gm/overview", first))[0] == 200
        h.clock.advance(11 * 3_600_000)
        assert (await h.call("GET", "/gm/overview", first))[0] == 401  # 从登录起满 12 小时，用着也不续
        assert first not in str(h.pool.db.execute("SELECT * FROM gm_session").fetchall())  # 库里只有摘要


@_async_test
async def test_provider_faults_are_told_apart_from_rejected_logins(caplog):
    async with enterprise_backend() as h:
        assert await h.sso.principal("nobody") is None
        good = dict(h.idp.document)
        for broken in ({"issuer": h.idp.issuer + "/"}, {"token_endpoint": "http://idp.example.com/token"}, {"jwks_uri": None}):
            h.idp.document = {**good, **broken}
            assert (await h.call("GET", "/gm/sso/authorize"))[0] == 502, broken
        assert h.pool.db.execute("SELECT COUNT(*) FROM gm_oidc_attempt").fetchone() == (0,)
        h.idp.document = good
        _, started = await h.call("GET", "/gm/sso/authorize")
        state = h.idp.sign_in(started["url"], "alice", "gm-ops")["state"]
        assert (await h.call("POST", "/gm/sso/token", code="made-up", state=state))[0] == 401
        assert "HTTP 400 error=invalid_grant" in caplog.text and "secret detail" not in caplog.text


def test_id_token_claims_are_checked_one_by_one():
    config = GmAdminConfig(identity_mode="oidc", oidc_issuer="https://idp", oidc_client_id=CLIENT_ID)
    provider = OidcProvider(config, None, clock=lambda: 1000.0)
    good = {"iss": "https://idp", "aud": CLIENT_ID, "iat": 990, "exp": 1010, "nonce": "n", "sub": "alice", "groups": ["g", 5]}
    identity = provider._identity(good, "n")
    assert (identity.subject, identity.groups) == ("alice", {"g"})
    assert provider._identity({**good, "exp": 941, "nbf": 1060}, "n")  # 时钟偏差容 60 秒
    assert provider._identity({**good, "aud": [CLIENT_ID, "other"], "azp": CLIENT_ID, "groups": None}, "n").groups == frozenset()
    for wrong, why in (
        ({"iss": "https://idp/"}, "issuer"), ({"aud": "other"}, "audience"), ({"aud": None}, "audience"),
        ({"aud": [CLIENT_ID, "other"]}, "authorized party"), ({"azp": "other"}, "authorized party"),
        ({"exp": 940}, "lifetime"), ({"exp": None}, "lifetime"), ({"exp": True}, "lifetime"), ({"iat": None}, "lifetime"),
        ({"nbf": 1061}, "lifetime"), ({"nonce": "m"}, "nonce"), ({"nonce": None}, "nonce"),
        ({"sub": None}, "sub"), ({"sub": "a|b"}, "sub"), ({"sub": "a\n"}, "sub"), ({"sub": 5}, "sub"),
    ):
        with pytest.raises(LoginFailure, match=why):
            provider._identity({**good, **wrong}, "n")


def test_identity_mode_decides_who_may_listen_and_who_may_approve():
    native = GmAdminConfig(host="127.0.0.1", use_memory_journal=True)
    native.validate()
    assert not native.dual_control_enforced and dataclasses.replace(native, dual_control=True).dual_control_enforced
    oidc = GmAdminConfig(
        host="0.0.0.0", identity_mode="oidc", oidc_issuer="https://idp.example.com", oidc_client_id="gm", oidc_client_secret="s",
        oidc_redirect_uri="https://gm.example.com/login", oidc_role_mapping=(("admins", "admin"),),
    )
    oidc.validate()
    assert oidc.dual_control_enforced
    for config, change in (
        (native, {"host": "0.0.0.0"}), (native, {"host": "10.0.0.5"}), (native, {"identity_mode": "OIDC"}),
        (native, {"approval_ttl_hours": 0}), (oidc, {"dual_control": False}), (oidc, {"use_memory_journal": True}),
        (oidc, {"oidc_client_secret": ""}), (oidc, {"oidc_issuer": "http://idp.example.com"}),
        (oidc, {"oidc_redirect_uri": "https://gm.example.com/#login"}), (oidc, {"oidc_scope": "profile"}),
        (oidc, {"oidc_role_mapping": ()}), (oidc, {"oidc_role_mapping": (("admins", "root"),)}), (oidc, {"oidc_session_hours": 25}),
    ):
        with pytest.raises(ValueError):
            dataclasses.replace(config, **change).validate()

    env = {
        "GM_IDENTITY_MODE": "oidc", "GM_HTTP_ADDRESS": "0.0.0.0", "GM_OIDC_ISSUER": "https://idp.example.com", "GM_OIDC_CLIENT_ID": "gm",
        "GM_OIDC_CLIENT_SECRET": "s", "GM_OIDC_REDIRECT_URI": "https://gm.example.com/login",
        "GM_OIDC_ROLE_MAPPING_JSON": json.dumps({"admins": "admin"}), "GM_TRADE_TARGET": "trade.game.svc:9000",
        "MMORPG_TRADE_MANUAL_RESOLUTION_SECRET": "t" * 32,
    }
    loaded = GmAdminConfig.from_settings(SimpleNamespace(gm_admin_node={"oidc_session_hours": 8}), env)
    assert (loaded.oidc_role_mapping, loaded.oidc_session_hours, loaded.trade_admin_secret) == ((("admins", "admin"),), 8, "t" * 32)
    assert loaded.trade_service == "trade.game.svc:9000"  # 集群内 Service 名可以走明文
    for name, value in (("GM_DUAL_CONTROL_ENFORCE", "yes"), ("GM_TRADE_TARGET", "trade.game.svc.evil.com:9000")):
        with pytest.raises(ValueError):
            GmAdminConfig.from_settings(SimpleNamespace(gm_admin_node={}), {**env, name: value})
