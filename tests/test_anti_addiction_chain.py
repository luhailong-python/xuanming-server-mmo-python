"""未成年人到点下线整条链与国家实名系统。

真实接口的加解密签名（本地假服务端）、会话账本、上报循环、登录 / 进场 / 续租 / 断线接线、Gate 到点断开。
"""

import asyncio
import base64
import datetime as dt
import json
from types import SimpleNamespace

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from login_fakes import FakeRedis
from test_login_enter_chain import Backend
from test_login_flow import PASSWORD, details, make_context
from xuanming.login import keys, nppa, tips
from xuanming.login.anti_addiction import (
    BEIJING,
    AntiAddictionService,
    InvalidIdentityError,
    NoRecordError,
    NppaAuthResult,
    RealNameService,
    SandboxNppaVerifier,
    pi_birth_prefix,
)
from xuanming.login.logic import disconnect, enter_game, login, renew_session
from xuanming.nodes.gate import GateNode, Session
from xuanming.nodes.gate_minor_deadline import CLOSE_LEAD_MS, LOGIN_MINOR_PLAY_TIME_OVER, MinorPlayDeadline
from xuanming.protocol import Protocol

# 技术规范 V1.9 第四、五节的样例
SECRET = "2836e95fcd10e04b0069bb1ee659955b"
SAMPLE_PLAIN = '{"ai":"test-accountId","name":"用户姓名","idNum":"371321199012310912"}'
SAMPLE_CIPHER = ("CqT/33f3jyoiYqT8MtxEFk3x2rlfhmgzhxpHqWosSj4d3hq2EbrtVyx2aLj565ZQNTcPrcDipnvpq/D/vQDaLKW70O83Q42zvR0//"
                 "OfnYLcIjTPMnqa+SOhsjQrSdu66ySSORCAo")
SAMPLE_SIGN = "386c03b776a28c06b8032a958fbd89337424ef45c62d0422706cca633d8ad5fd"
PI = "1hpfml09b57f3f8185f8cb5094ea3f26278efb"
MINOR_PI = pi_birth_prefix(2012, 6, 1) + "0" * 32
ADULT_PI = pi_birth_prefix(1990, 1, 2) + "1" * 32
FRIDAY = dt.datetime(2026, 6, 5, tzinfo=BEIJING)
LEASE = 30 * 60_000
CONN = "gate-uuid:91"


def at(hour, minute, second=0) -> int:
    return int(FRIDAY.replace(hour=hour, minute=minute, second=second).timestamp() * 1000)


def decrypt(sealed: str) -> str:
    raw = base64.b64decode(sealed)
    return AESGCM(bytes.fromhex(SECRET)).decrypt(raw[:12], raw[12:], None).decode()


# -- 国家系统客户端 --------------------------------------------------------------------------------


def test_signature_and_cipher_layout_match_the_published_sample():
    params = {"appId": "test-appId", "bizId": "test-bizId", "timestamps": "1584949895758", "id": "test-id",
              "name": "test-name"}
    assert nppa._sign(SECRET, params, f'{{"data":"{SAMPLE_CIPHER}"}}') == SAMPLE_SIGN
    assert decrypt(SAMPLE_CIPHER) == SAMPLE_PLAIN


def test_client_signs_encrypts_and_classifies_replies():
    seen, replies = [], []

    async def handle(request):
        body = (await request.read()).decode()
        params = {name: request.headers[name] for name in ("appId", "bizId", "timestamps")}
        assert params == {"appId": "app", "bizId": "biz", "timestamps": "1700000000000"}
        assert request.headers["sign"] == nppa._sign(SECRET, params | dict(request.query), body)
        plain = json.loads(decrypt(json.loads(body)["data"])) if body else dict(request.query)
        seen.append((request.method, request.path, plain))
        status, text = replies.pop(0)
        return web.Response(status=status, text=text, headers={"Location": "/check"} if status == 302 else {})

    def ok(status, pi=""):
        return 200, json.dumps({"errcode": 0, "data": {"result": {"status": status, "pi": pi}}})

    async def main():
        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", handle)
        async with TestServer(app) as server:
            base = str(server.make_url("/"))
            client = nppa.NppaClient("app", "biz", SECRET, check_url=base + "check", query_url=base + "query",
                                     loginout_url=base + "loginout", clock=lambda: 1_700_000_000)
            try:
                replies.append(ok(0, PI))
                assert await client.check("a1", "张三", "11010519491231002X") == NppaAuthResult(0, PI)
                replies.extend([ok(1), ok(2, PI)])
                assert await client.query("a1") == NppaAuthResult(1)
                assert await client.check("a2", "张三", "1") == NppaAuthResult(2)
                assert seen == [("POST", "/check", {"ai": "a1", "name": "张三", "idNum": "11010519491231002X"}),
                                ("GET", "/query", {"ai": "a1"}),
                                ("POST", "/check", {"ai": "a2", "name": "张三", "idNum": "1"})]
                for reply, expected in (
                    ((200, '{"errcode":2001}'), InvalidIdentityError), ((200, '{"errcode":2005}'), InvalidIdentityError),
                    ((200, '{"errcode":2003}'), NoRecordError), ((200, '{"errcode":1011}'), nppa.NppaUnavailableError),
                    ((500, ""), nppa.NppaUnavailableError), ((200, "oops"), nppa.NppaUnavailableError),
                    ((302, ""), nppa.NppaUnavailableError), ((200, "x" * 70_000), nppa.NppaUnavailableError),
                    (ok(0, "short"), nppa.NppaUnavailableError), (ok(9), nppa.NppaUnavailableError),
                    ((200, '{"errcode":0,"data":{}}'), nppa.NppaUnavailableError),
                ):
                    replies.append(reply)
                    with pytest.raises(expected):
                        await client.check("a", "张三", "1")
                batch = [nppa.Behavior("s1", 1, 100, PI), nppa.Behavior("s2", 0, 101, PI)]
                replies.extend([
                    (200, '{"errcode":0}'),
                    (200, '{"errcode":3001,"data":{"results":[{"no":2,"errcode":3002},{"no":1,"errcode":0}]}}')])
                assert await client.loginout(batch) == [] and await client.loginout(batch) == [2]
                assert seen[-1][2]["collections"][1] == {"no": 2, "si": "s2", "bt": 0, "ot": 101, "ct": 0, "pi": PI}
            finally:
                await client.close()
        with pytest.raises(nppa.NppaUnavailableError):  # 服务端已经关了
            fresh = nppa.NppaClient("app", "biz", SECRET, check_url=base + "check")
            try:
                await fresh.check("a", "张三", "1")
            finally:
                await fresh.close()

    asyncio.run(main())


def test_credentials_come_from_the_environment_and_production_refuses_to_start_without_them():
    full = {"LOGIN_NPPA_APP_ID": "app", "LOGIN_NPPA_BIZ_ID": "biz", "LOGIN_NPPA_SECRET_KEY": SECRET}
    assert isinstance(nppa.client_from_env(full), nppa.NppaClient)
    for mode in ("dev", "test"):
        assert isinstance(nppa.client_from_env({"LOGIN_RUN_MODE": mode}), SandboxNppaVerifier)
    for bad in ({}, {"LOGIN_RUN_MODE": "prod"}, {"LOGIN_RUN_MODE": "Development"},
                {"LOGIN_RUN_MODE": "dev", "LOGIN_NPPA_APP_ID": "app"},  # 只配一半：开发环境也不许悄悄退回沙箱
                full | {"LOGIN_NPPA_SECRET_KEY": "zz"}, full | {"LOGIN_NPPA_CHECK_URL": "ftp://x"}):
        with pytest.raises(ValueError):
            nppa.client_from_env(bad)


# -- 会话账本与上报 --------------------------------------------------------------------------------


def make_ledger(now):
    return nppa.SessionLedger(FakeRedis(clock_ms=lambda: now[0]), LEASE)


async def events(ledger):
    claimed = await ledger.claim(128)
    await ledger.ack(claimed)
    return sorted((e.behavior.ot, -e.behavior.bt, e.behavior.si) for e in claimed)


def test_ledger_pairs_every_login_with_one_logout():
    async def main():
        now = [at(20, 30)]
        ledger = make_ledger(now)
        await ledger.begin(CONN, "s1", ADULT_PI, 0)
        now[0] += 60_000
        await ledger.begin(CONN, "s2", ADULT_PI, 0)  # 同一条连接再登录：先给上一次的会话排下线
        assert await events(ledger) == [(at(20, 30) // 1000, -1, "s1"), (at(20, 31) // 1000, -1, "s2"),
                                        (at(20, 31) // 1000, 0, "s1")]
        assert await ledger.renew(CONN) == 0
        await ledger.end(CONN)
        await ledger.end(CONN)  # 重放无害
        assert await events(ledger) == [(at(20, 31) // 1000, 0, "s2")]
        assert await ledger.renew(CONN) == 0 and await ledger.renew("nobody:1") == 0

    asyncio.run(main())


def test_ledger_ends_a_minor_at_the_deadline_but_keeps_it_for_the_backstop_kick():
    async def main():
        now, deadline = [at(20, 55)], at(21, 0)  # 两次清扫隔不到租约的三分之一，不触发暂停
        ledger = make_ledger(now)
        await ledger.begin(CONN, "s1", MINOR_PI, deadline)
        assert await ledger.renew(CONN) == deadline and await ledger.sweep() == 0
        await events(ledger)
        now[0] = deadline - 1
        assert await ledger.sweep() == 0
        now[0] = deadline
        assert await ledger.sweep() == 1
        assert await events(ledger) == [(deadline // 1000, 0, "s1")]  # 下线按截止时刻补，不会报成 21:00 之后还在线
        now[0] += 60_000
        assert await ledger.renew(CONN) == deadline  # 连接若还活着，login 照样拿到截止时刻兜底踢线
        await ledger.end(CONN)
        assert await events(ledger) == [] and await ledger.renew(CONN) == 0

    asyncio.run(main())


def test_ledger_sweep_holds_off_after_every_login_replica_was_down_and_backfills_two_minutes():
    async def main():
        now = [at(10, 0)]
        ledger = make_ledger(now)
        await ledger.begin(CONN, "s1", ADULT_PI, 0)
        assert await ledger.sweep() == 0
        await events(ledger)
        now[0] += 2 * LEASE  # 没人清扫、gate 的续租也送不进来
        assert await ledger.sweep() == 0 and await ledger.renew(CONN) == 0  # 先暂停一个租约，活着的能续上
        for _ in range(3):
            now[0] += LEASE // 4
            assert await ledger.sweep() == 0
        now[0] += 594_000  # 续上的租约 144 秒前到期：下线只往回填 120 秒，再早国家系统不收
        assert await ledger.sweep() == 1
        assert await events(ledger) == [(now[0] // 1000 - 120, 0, "s1")]

    asyncio.run(main())


def test_reporter_sends_once_retries_failures_and_drops_what_is_too_old():
    async def main():
        now = [at(20, 0)]
        redis = FakeRedis(clock_ms=lambda: now[0])
        ledger, sent, outcomes = nppa.SessionLedger(redis, LEASE), [], []

        class Client:
            async def loginout(self, batch):
                sent.append([(b.si, b.bt) for b in batch])
                outcome = outcomes.pop(0) if outcomes else []
                if isinstance(outcome, Exception):
                    raise outcome
                return outcome

        reporter = nppa.LoginoutReporter(Client(), ledger, nppa.NppaQuota(redis), clock=lambda: now[0] / 1000)
        await ledger.begin(CONN, "s1", ADULT_PI, 0)
        await reporter.tick()
        assert sent == []  # 事件时刻不早于现在，留到下一拍
        now[0] += 15_000
        outcomes.append(nppa.NppaUnavailableError("down"))
        await reporter.tick()
        now[0] += 1000
        await reporter.tick()
        assert sent == [[("s1", 1)]]  # 失败的批次 15 秒内不重发
        now[0] += 15_000
        outcomes.append([1])  # 系统拒收的重发也没用，照样删掉
        await reporter.tick()
        now[0] += 60_000
        await reporter.tick()
        assert len(sent) == 2
        await ledger.end(CONN)
        now[0] += 200_000
        await reporter.tick()
        assert len(sent) == 2 and await ledger.claim(8) == []  # 过了 150 秒报不上去，丢掉

    asyncio.run(main())


def test_shared_quota_spaces_calls():
    async def main():
        now = [1_000_000]
        redis = FakeRedis(clock_ms=lambda: now[0])
        first, second = nppa.NppaQuota(redis), nppa.NppaQuota(redis)  # 两个副本
        assert await first.allow("loginout") and not await second.allow("loginout")
        now[0] += 125
        assert await second.allow("loginout")
        assert sum([await first.allow("check") for _ in range(50)]) == 11  # 80/s，允许连着多放 10 个

    asyncio.run(main())


# -- 登录 / 进场 / 续租 / 断线 ---------------------------------------------------------------------


class RealNameBackend(Backend):
    pi = ""

    async def data_service(self, path, data, timeout=None):
        raw = await super().data_service(path, data, timeout)
        if path.endswith("/ReadAccountDirectory"):
            reply = self.protocol.parse("data_service.AccountDirectoryResponse", raw)
            reply.real_name_pi = self.pi
            raw = reply.SerializeToString()
        return raw

    async def player_locator(self, path, data, timeout=None):
        if path.endswith("/Reconnect"):
            self.reconnects.append(self.protocol.parse("playerlocator.ReconnectRequest", data))
            session = self.sessions[42]
            session.state = 1
            return self.protocol.message("playerlocator.ReconnectResponse", success=True,
                                         session=session).SerializeToString()
        return await super().player_locator(path, data, timeout)


def chain(work, pi, *, platform_managed=()):
    async def main():
        protocol, now, published = Protocol(), [at(20, 30)], []
        cluster = RealNameBackend(protocol)
        cluster.pi, cluster.reconnects = pi, []
        ctx = make_context(protocol, cluster, published)
        ctx.login_redis._clock_ms = lambda: now[0]
        ledger = nppa.SessionLedger(ctx.login_redis, LEASE)
        ctx.anti_addiction = AntiAddictionService(
            protocol, RealNameService(ctx.login_redis, SandboxNppaVerifier(), ctx.data), ledger,
            platform_managed=platform_managed, clock=lambda: dt.datetime.fromtimestamp(now[0] / 1000, BEIJING))
        cluster.roles["robot_1"] = [protocol.message("AccountSimplePlayer", player_id=42, class_id=1, gender=1,
                                                     zone_id=1, name="a")]

        async def bind(**fields):
            return await login.run(ctx, protocol.message("loginpb.LoginRequest", account="robot_1", password=PASSWORD),
                                   details(protocol, **fields))

        async def enter():
            reply = await enter_game.run(ctx, protocol.message("loginpb.EnterGameRequest", player_id=42), details(protocol))
            await asyncio.gather(*ctx.tasks)
            return reply.error_message.id

        await work(SimpleNamespace(protocol=protocol, ctx=ctx, cluster=cluster, now=now, published=published,
                                   ledger=ledger, bind=bind, enter=enter))

    asyncio.run(main())


def test_minor_deadline_reaches_the_session_record_on_entry_and_reconnect():
    async def work(env):
        reply = await env.bind()
        assert reply.anti_addiction.minor and reply.anti_addiction.play_deadline_ms == at(21, 0)
        assert await env.enter() == 0
        assert env.cluster.sessions[42].minor_play_deadline_ms == at(21, 0)
        env.cluster.sessions[42].state = env.protocol.message(
            "playerlocator.PlayerSession").DESCRIPTOR.fields_by_name["state"].enum_type.values_by_name[
                "SESSION_STATE_DISCONNECTING"].number
        assert await env.enter() == 0
        assert [r.minor_play_deadline_ms for r in env.cluster.reconnects] == [at(21, 0)]  # 重连带同一个时刻

    chain(work, MINOR_PI)


def test_renewal_after_the_deadline_kicks_with_the_minor_tip_and_disconnect_ends_the_session():
    async def work(env):
        await env.bind()
        request = env.protocol.message("loginpb.RenewSessionRequest")
        env.now[0] = at(20, 59, 59)
        assert (await renew_session.run(env.ctx, request, details(env.protocol))).renewed and not env.published
        env.now[0] = at(21, 0)
        assert (await renew_session.run(env.ctx, request, details(env.protocol, player_id=42))).renewed
        (node_id, command, _), = env.published
        kick = env.protocol.parse("contracts.kafka.KickPlayerEvent", command.payload)
        assert (node_id, command.target_instance_id) == (7, "gate-uuid")
        assert (kick.reason_tip, kick.session_id, kick.player_id, kick.login_generation) == (2049, 917505, 42, 0)
        assert [bt for _, bt, _ in await events(env.ledger)] == [-1]
        await disconnect.run(env.ctx, env.protocol.message("loginpb.LoginNodeDisconnectRequest"), details(env.protocol))
        assert [bt for _, bt, _ in await events(env.ledger)] == [0]

    chain(work, MINOR_PI)


def test_an_unreachable_ledger_refuses_the_login_and_the_entry():
    async def work(env):
        async def broken(*_):
            raise ConnectionError("redis down")

        begin, env.ledger.begin = env.ledger.begin, broken
        assert (await env.bind()).error_message.id == tips.REDIS_SET_FAILED
        assert await env.ctx.login_redis.get(keys.login_session_key(CONN)) is None  # 不留下能拿去进游戏的登录态
        env.ledger.begin = begin
        assert not (await env.bind()).HasField("error_message")
        env.ledger.renew = broken
        assert await env.enter() == tips.REDIS_ERROR and 42 not in env.cluster.sessions

    chain(work, MINOR_PI)


def test_adults_are_reported_only_on_channels_we_verify_ourselves():
    async def own(env):
        await env.bind()
        assert await env.enter() == 0 and env.cluster.sessions[42].minor_play_deadline_ms == 0
        assert [bt for _, bt, _ in await events(env.ledger)] == [-1]

    async def platform(env):
        await env.bind()
        assert await events(env.ledger) == [] and await env.enter() == 0

    chain(own, ADULT_PI)
    chain(platform, ADULT_PI, platform_managed={"password"})


def test_a_device_over_the_limit_leaves_no_login_state_and_no_ledger_entry():
    async def work(env):
        for number in range(1, 4):
            assert not (await env.bind(session_incarnation=number)).HasField("error_message")
        await events(env.ledger)
        assert (await env.bind()).error_message.id == tips.TOO_MANY_DEVICES
        assert await env.ctx.login_redis.get(keys.login_session_key(CONN)) is None
        assert await events(env.ledger) == []
        assert not (await env.bind(session_incarnation=2)).HasField("error_message")  # 名单里的连接可以再登

    chain(work, ADULT_PI)


# -- Gate 到点断开 ---------------------------------------------------------------------------------


class Writer:
    def __init__(self):
        self.frames, self.closed = [], False
        self.transport = SimpleNamespace(abort=lambda: None, get_write_buffer_size=lambda: 0)

    def write(self, data):
        self.frames.append(bytes(data))

    def is_closing(self):
        return self.closed

    def close(self):
        self.closed = True


def test_gate_closes_minors_just_before_the_deadline_and_only_once():
    async def main():
        protocol, deadline = Protocol(), at(21, 0)
        gate = GateNode(protocol, protocol.message("NodeInfo", node_id=1, zone_id=1, node_uuid="gate-1"), b"x" * 32,
                        SimpleNamespace())
        now = [deadline - CLOSE_LEAD_MS - 1]
        gate.minor_deadline = watch = MinorPlayDeadline(gate, clock_ms=lambda: now[0])
        watch._runner = asyncio.current_task()  # 拍子由用例来打

        def connect(number, incarnation=1):
            gate.sessions[number] = Session(number, incarnation, Writer(), verified=True)
            return gate.sessions[number]

        def logged_in(session, ms):
            route = SimpleNamespace(response_type="loginpb.LoginResponse")
            reply = protocol.message("loginpb.LoginResponse", anti_addiction={"play_deadline_ms": ms})
            gate._login_replied(session, route, protocol.content(1, 1, body=reply.SerializeToString()))

        minor, adult, relogged, reused = (connect(number) for number in range(1, 5))
        logged_in(minor, deadline)
        logged_in(minor, deadline)  # 同一条连接重复登录
        logged_in(adult, 0)
        logged_in(relogged, deadline)
        logged_in(relogged, 0)  # 换成成年人的账号登录，截止时刻随之清掉
        logged_in(reused, deadline)
        reused = connect(4, incarnation=2)  # 会话号被新连接复用
        assert all(session.logged_in for session in (minor, adult, relogged))
        watch.tick()
        assert not watch._closing
        now[0] += 1
        watch.tick()
        await asyncio.gather(*watch._closing)
        assert minor.writer.closed and minor.exit_scene_immediately_on_close and len(minor.writer.frames) == 1
        assert not any(session.writer.closed for session in (adult, relogged, reused))
        kick = protocol.message("GameKickPlayerRequest", reason={"id": LOGIN_MINOR_PLAY_TIME_OVER}).SerializeToString()
        assert kick in minor.writer.frames[0] and LOGIN_MINOR_PLAY_TIME_OVER == tips.MINOR_PLAY_TIME_OVER
        watch.tick()
        assert len(minor.writer.frames) == 1 and not watch._due
        watch._runner = None
        await gate.close()

    asyncio.run(main())
