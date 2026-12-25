"""进场链在服务端限时等待、删除名单对账、锁的结局不明，以及账号注销的执行者。"""

import asyncio
from types import SimpleNamespace

import grpc
import pytest

from test_login_flow import Cluster, details, make_context
from xuanming.login import keys, tips
from xuanming.login.account_deletion import STATE_DELETING, AccountDeletionService
from xuanming.login.directory import REMOVED_APPEARANCE
from xuanming.login.locker import RedisLock
from xuanming.login.logic import disconnect, enter_game, login
from xuanming.login.tokens import AccessRejected
from xuanming.protocol import Protocol


class RpcError(Exception):
    def __init__(self, code: str) -> None:
        self._code = grpc.StatusCode[code]

    def code(self):
        return self._code


class Backend(Cluster):
    """在 ``Cluster`` 上按脚本回错：``locator_errors`` / ``enter_errors`` 逐次弹出，弹空就成功。"""

    def __init__(self, protocol):
        super().__init__(protocol)
        self.locator_errors: list[str] = []
        self.enter_errors: list[int] = []
        self.enter_requests: list[bytes] = []
        self.on_enter = lambda: None
        self.ownership: dict = {}       # LookupAccountRole 应答里要盖掉的字段
        self.saved_appearance = ""      # 存档里已提交的外观；投影把它写进目录
        self.deletion_state = 0
        self.claimed: list[str] = []
        self.finish_replies: list[tuple[bool, int]] = []
        self.removal_errors: list[str] = []

    async def data_service(self, path, data, timeout=None):
        p, method = self.protocol, path.rsplit("/", 1)[1]
        if method == "LookupAccountRole":
            request = p.parse("data_service.LookupAccountRoleRequest", data)
            if not any(role.player_id == request.player_id for roles in self.roles.values() for role in roles):
                self.calls.append(method)
                raise RpcError("NOT_FOUND")
            owned = p.parse("data_service.AccountRoleOwnership", await super().data_service(path, data))
            for name, value in self.ownership.items():
                setattr(owned, name, value)
            if request.include_account_state:
                owned.account_deletion_state = self.deletion_state
            return owned.SerializeToString()
        if method == "ReadAccountDirectory" and self.deletion_state:
            reply = p.parse("data_service.AccountDirectoryResponse", await super().data_service(path, data))
            reply.lifecycle.deletion_state = self.deletion_state
            return reply.SerializeToString()
        if method in ("UpdateRoleAppearance", "ClaimAccountDeletions", "FinishAccountDeletion", "RemoveAccountRoles"):
            self.calls.append(method)
            if method in self.unavailable:
                raise RpcError("UNAVAILABLE")
            request = p.parse(f"data_service.{method}Request", data)
        if method == "UpdateRoleAppearance":
            updated = False
            for role in (r for roles in self.roles.values() for r in roles if r.player_id == request.player_id):
                updated = role.appearance_id != self.saved_appearance
                role.appearance_id = self.saved_appearance
            return p.message("data_service.UpdateRoleAppearanceResponse", updated=updated).SerializeToString()
        if method == "ClaimAccountDeletions":
            accounts, self.claimed = self.claimed, []
            return p.message("data_service.ClaimAccountDeletionsResponse", accounts=accounts).SerializeToString()
        if method == "FinishAccountDeletion":
            done, left = self.finish_replies.pop(0)
            return p.message("data_service.FinishAccountDeletionResponse", done=done,
                             remaining_refs=left).SerializeToString()
        if method == "RemoveAccountRoles":
            if self.removal_errors:
                raise RpcError(self.removal_errors.pop(0))
            gone = {role.player_id for role in request.roles}
            self.roles[request.account] = [r for r in self.roles[request.account] if r.player_id not in gone]
            return b""
        return await super().data_service(path, data, timeout)

    async def player_locator(self, path, data, timeout=None):
        if path.endswith(("/SetSession", "/Reconnect")) and self.locator_errors:
            self.calls.append(path.rsplit("/", 1)[1])
            raise RpcError(self.locator_errors.pop(0))
        return await super().player_locator(path, data, timeout)

    async def scene_manager(self, path, data, timeout=None):
        self.enter_requests.append(data)
        self.on_enter()
        self.enter_error = self.enter_errors.pop(0) if self.enter_errors else 0
        return await super().scene_manager(path, data, timeout)


@pytest.fixture(autouse=True)
def fast_waits(monkeypatch):
    monkeypatch.setattr(enter_game, "_FIRST_WAIT", 0.002)
    monkeypatch.setattr(enter_game, "_MAX_WAIT", 0.004)


async def setup(protocol, **role):
    cluster, published = Backend(protocol), []
    ctx = make_context(protocol, cluster, published)
    cluster.roles["robot_1"] = [protocol.message("AccountSimplePlayer", **(dict(
        player_id=42, class_id=1, gender=1, zone_id=1, name="a") | role))]
    await ctx.login_redis.set(keys.login_session_key("gate-uuid:91"), "robot_1")

    async def enter(request_id="r1"):
        reply = await enter_game.run(ctx, protocol.message("loginpb.EnterGameRequest", player_id=42,
                                                           request_id=request_id), details(protocol))
        await asyncio.gather(*ctx.tasks)
        return reply.error_message.id

    def tip():
        """最近一条发给 gate 的命令是不是进场失败提示。"""
        command = published[-1][1]
        for name in ("ContractsKafkaPushToPlayerEvent", "ContractsKafkaPushToSessionEvent"):
            if command.event_id == protocol.event_ids.get(name):
                push = protocol.parse("contracts.kafka." + name.removeprefix("ContractsKafka"), command.payload)
                return protocol.parse("TipInfoMessage", push.message_content.serialized_message).id
        return 0

    return SimpleNamespace(protocol=protocol, cluster=cluster, ctx=ctx, published=published, enter=enter, tip=tip,
                           lock=keys.player_locker_key(42))


def scenario(work, **role):
    async def main():
        await work(await setup(Protocol(), **role))

    asyncio.run(main())


def test_transient_rejections_resend_the_same_request_until_the_scene_lets_the_player_in():
    async def work(env):
        env.cluster.locator_errors = ["FAILED_PRECONDITION", "FAILED_PRECONDITION", "ABORTED"]
        env.cluster.enter_errors = [17, 18, 19, 15]
        assert await env.enter() == 0
        assert env.tip() == 0 and env.cluster.calls.count("SetSession") == 4  # 等清理的重做不占那 3 遍
        assert len(env.cluster.enter_requests) == 5 and len(set(env.cluster.enter_requests)) == 1
        assert await env.ctx.player_redis.get(env.lock) is None

        env.cluster.enter_errors = [12, 0]  # 不可重试的拒绝立刻收尾
        await env.enter("r2")
        assert len(env.cluster.enter_requests) == 6 and env.tip() == tips.ENTER_SCENE_FAILED

    scenario(work)


def test_waiting_stops_at_the_budget_at_shutdown_and_when_the_connection_is_gone(monkeypatch):
    async def work(env):
        cluster, ctx = env.cluster, env.ctx
        monkeypatch.setattr(enter_game, "_WAIT_BUDGET", 0.02)
        cluster.enter_errors = [18] * 1000
        assert await env.enter() == 0
        assert 1 < len(cluster.enter_requests) < 30 and env.tip() == tips.ENTER_SCENE_FAILED

        # 等待期间连接断开：复查栅栏，不再发
        monkeypatch.setattr(enter_game, "_WAIT_BUDGET", 25.0)
        cluster.enter_requests.clear()

        async def leave():
            await disconnect.run(ctx, env.protocol.message("loginpb.LoginNodeDisconnectRequest"), details(env.protocol))

        cluster.on_enter = lambda: asyncio.ensure_future(leave())
        await env.enter("r2")
        assert len(cluster.enter_requests) <= 2 and await ctx.player_redis.get(env.lock) is None

    scenario(work)


def test_a_paused_chain_gives_its_slot_back_and_wakes_at_shutdown(monkeypatch):
    async def work(env):
        monkeypatch.setattr(enter_game, "_FIRST_WAIT", 20.0)
        monkeypatch.setattr(enter_game, "_MAX_WAIT", 20.0)
        env.cluster.enter_errors = [18] * 10
        ctx, slots = env.ctx, env.ctx.config.enter_chain_pool_size
        entering = asyncio.create_task(env.enter())
        while not ctx.paused_chains:
            await asyncio.sleep(0)
        for _ in range(slots):
            assert ctx.submit(asyncio.sleep(0.01))
        refused = asyncio.sleep(0)
        assert not ctx.submit(refused)
        async with asyncio.timeout(2):
            await ctx.close()  # 停机立刻叫醒，按最后一次拒绝收尾，玩家收得到失败提示
        assert await entering == 0 and env.tip() == tips.ENTER_SCENE_FAILED and not ctx.paused_chains
        assert not await ctx.pause_chain(0)

    scenario(work)


def test_admission_codes_and_the_account_deletion_gate(monkeypatch):
    async def work(env):
        env.cluster.ownership = {"trade_listing_id": 7}
        assert await env.enter() == tips.ROLE_TRADE_FROZEN
        env.cluster.deletion_state = 1  # 冷静期里的账号不能进游戏；先于交易冻结判
        assert await env.enter() == tips.ACCOUNT_DELETION_PENDING
        env.cluster.deletion_state, env.cluster.ownership = 0, {}
        monkeypatch.setattr(type(env.ctx), "submit", lambda _ctx, chain: chain.close() or False)
        assert await env.enter() == tips.ENTER_GAME_BUSY
        assert await env.ctx.player_redis.get(env.lock) is None

    scenario(work)


def test_removed_appearance_is_reconciled_with_the_save_before_refusing():
    async def work(env):
        cluster, protocol = env.cluster, env.protocol
        role = cluster.roles["robot_1"][0]
        request = protocol.message("loginpb.LoginRequest", auth_type="access_token",
                                   auth_token=(await env.ctx.tokens.issue("robot_1", "password")).access_token)

        async def listed():
            return [item.player.appearance_id for item in (await login.run(env.ctx, request, None)).players]

        cluster.saved_appearance = REMOVED_APPEARANCE  # 存档里确实是删除名单里的外观
        assert await env.enter() == tips.ENTER_GAME_GUID and await listed() == []

        cluster.unavailable = {"UpdateRoleAppearance"}  # 对不上账：不放行，也不说成没有这名角色；登录照旧
        assert await env.enter() == tips.ACCOUNT_DATA_LOAD_FAILED and await listed() == []

        cluster.unavailable, cluster.saved_appearance = set(), "01_ice_sword_girl"
        assert await listed() == ["01_ice_sword_girl"]
        role.appearance_id = REMOVED_APPEARANCE
        assert await env.enter() == 0

    scenario(work, appearance_id=REMOVED_APPEARANCE)


@pytest.mark.parametrize("lost", ["set", "get"])
def test_an_unknown_lock_outcome_does_not_block_the_account_until_the_ttl(lost):
    async def work(env):
        redis = env.ctx.login_redis
        real = {"set": redis.set, "get": redis.get}

        async def reply_lost(*args, **kwargs):
            await real[lost](*args, **kwargs)
            raise asyncio.CancelledError if lost == "set" else ConnectionError("reply lost")

        lock = RedisLock(redis, "lock", 60_000)
        if lost == "get":  # 首发已写入、回包丢了，重发看到「已存在」，再核对属主时又断了
            await redis.set("lock", lock.value)
        setattr(redis, lost, reply_lost)
        with pytest.raises((asyncio.CancelledError, ConnectionError)):
            await lock.acquire()
        setattr(redis, lost, real[lost])
        assert await redis.get("lock") is None

        await redis.set("lock", "someone else")
        await lock.release_detached()
        assert await redis.get("lock") == b"someone else"

    scenario(work)


def test_deletion_executor_moves_forward_one_step_at_a_time():
    async def work(env):
        cluster, ctx, protocol = env.cluster, env.ctx, env.protocol
        cluster.roles["robot_1"].append(protocol.message("AccountSimplePlayer", player_id=43, name="b"))
        deletion = AccountDeletionService(protocol, ctx.data, ctx.tokens, ctx.locator, ctx.publish)
        token = (await ctx.tokens.issue("robot_1", "password")).access_token
        await env.enter()  # 42 在线
        cluster.deletion_state = STATE_DELETING

        cluster.claimed, cluster.removal_errors = ["robot_1"], ["FAILED_PRECONDITION"]
        assert await deletion.execute_due() == 0  # 一名还有在途的事，另一名照删；不收尾
        assert [role.player_id for role in cluster.roles["robot_1"]] == [42]
        assert "FinishAccountDeletion" not in cluster.calls and "MarkOffline" in cluster.calls
        with pytest.raises(AccessRejected):
            await ctx.tokens.validate_access(token)

        cluster.claimed, cluster.finish_replies = ["robot_1"], [(False, 1)]
        assert await deletion.execute_due() == 0  # 角色删了，数据还没清完：还不是注销完成
        cluster.claimed, cluster.finish_replies = ["robot_1"], [(True, 0)]
        assert await deletion.execute_due() == 1

        cluster.claimed, cluster.deletion_state = ["robot_1"], 1  # 认领过却不是执行中：不删
        cluster.roles["robot_1"].append(protocol.message("AccountSimplePlayer", player_id=44, name="c"))
        assert await deletion.execute_due() == 0 and len(cluster.roles["robot_1"]) == 1

    scenario(work)
