"""资产指令重投的公共部分：按片分工、落地唤醒的订阅。停放与落地就投由各家自己的用例跑（``wake_redis.check_parked_until_landing``）。"""

import asyncio
from collections import defaultdict
from contextlib import AsyncExitStack
from types import SimpleNamespace

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from wake_redis import WakeRedis, everything

from xuanming import asset_redelivery, metrics
from xuanming.asset_redelivery import LandingWake, OwnedShards, wake_channel
from xuanming.cluster import LocalDirectory
from xuanming.data_service import node as data_service_node
from xuanming.data_service import recall_channel
from xuanming.mail import node as mail_node
from xuanming.mail.config import MailConfig
from xuanming.nodes.scene_landing import SceneLanding
from xuanming.player_locator import store as locator_store
from xuanming.protocol import Protocol
from xuanming.trade import node as trade_node
from xuanming.trade.config import TradeConfig

PROTOCOL = Protocol()
SECRET = b"s" * 32


def test_wake_channel_is_the_one_cpp_and_go_use():
    assert wake_channel(130 % 64) == "assetop:wake:{aw:2}"


def test_owned_shards_are_reread_and_outlive_a_short_outage():
    now, answers, reads = 0.0, [[1, 2]], 0

    async def read():
        nonlocal reads
        reads += 1
        if not answers:
            raise ConnectionError("etcd down")
        return answers[-1]

    async def scenario():
        nonlocal now
        owned = OwnedShards(read, clock=lambda: now)
        assert [await owned(), await owned()] == [frozenset({1, 2})] * 2 and reads == 1
        now, answers[:] = 5.0, [range(64)]
        assert await owned() is None  # 全部片都归它就不必过滤
        now, answers[:] = 10.0, [[]]
        assert await owned() == frozenset()  # 别的副本都在，自己一片没有
        answers.clear()
        now = 39.0
        assert await owned() == frozenset()  # 读不到先照旧
        now = 45.0
        assert await owned() is None  # 太久读不到就当没有别的副本

    asyncio.run(scenario())


def test_owned_units_count_against_their_own_total():
    async def read():
        return [(1, 0), (1, 1)]

    assert asyncio.run(OwnedShards(read, total=2)()) is None  # 一共就这么多，全归它
    assert asyncio.run(OwnedShards(read, total=3)()) == {(1, 0), (1, 1)}


class Rows:
    """每名玩家两条待办。"""

    def __init__(self) -> None:
        self.delivered: dict[int, list[int]] = defaultdict(list)
        self.block: asyncio.Event | None = None

    async def pending(self, player_id: int, limit: int) -> list[int]:
        assert limit == 32
        return [player_id * 10 + 1, player_id * 10 + 2]

    async def deliver(self, op_id: int, player_id: int) -> None:
        if self.block:
            await self.block.wait()
        self.delivered[player_id].append(op_id)
        if op_id % 10 == 1:
            raise RuntimeError("one bad row must not stop the next one")

    async def got(self, player_id: int) -> None:
        async with asyncio.timeout(10):
            while len(self.delivered[player_id]) < 2:
                await asyncio.sleep(0.01)
        assert self.delivered[player_id] == [player_id * 10 + 1, player_id * 10 + 2]


@pytest.fixture(autouse=True)
def quick(monkeypatch):
    monkeypatch.setattr(asset_redelivery, "WAKE_POLL_SEC", 0.05)
    monkeypatch.setattr(asset_redelivery.random, "uniform", lambda *_: 0.01)


def test_a_landing_reaches_the_service_once_whichever_replica_listens():
    async def scenario():
        async with WakeRedis() as server:
            redis, rows = server.client(), Rows()
            scene = SimpleNamespace(protocol=PROTOCOL, mutable=lambda player: True)
            landing = SceneLanding(scene, control_redis=redis)
            first, second = LandingWake(redis, "guild", everything), LandingWake(redis, "guild", everything)
            async with first.listening(rows.pending, rows.deliver), second.listening(rows.pending, rows.deliver):
                await server.listening(2, copies=2)  # 换片的那几秒两个副本都订着
                landing.wake(SimpleNamespace(player_id=130, asset_wake_after=0.0))
                await rows.got(130)
                for junk in ("0", "-1", "x", str(1 << 64)):
                    await redis.spublish(wake_channel(2), junk)
                await redis.spublish(wake_channel(2), "66")
                await rows.got(66)
            assert set(rows.delivered) == {130, 66} and len(rows.delivered[130]) == 2
            assert server.keys == {b"assetop:wake:guild:130", b"assetop:wake:guild:66"}
            await landing.close()

    asyncio.run(scenario())


def test_subscription_follows_the_shards_and_comes_back_after_every_kind_of_loss():
    async def scenario():
        async with WakeRedis() as server:
            redis, rows, shards = server.client(), Rows(), {1, 2}

            async def owned():
                return frozenset(shards)

            async with LandingWake(redis, "trade", owned).listening(rows.pending, rows.deliver):
                await server.listening(1)
                shards.symmetric_difference_update({2, 3})
                await server.listening(3)
                await server.listening(2, copies=0)
                await redis.spublish(wake_channel(3), "3")
                await rows.got(3)
                assert 'assetop_wake_subscribed_shards{service="trade"} 2\n' in metrics.render()

                server.push(b"sunsubscribe", wake_channel(3))  # 槽位搬走
                await server.listening(3)
                await redis.spublish(wake_channel(3), "67")
                await rows.got(67)

                server.refuse_subscribe = True  # 连上了也订不了
                server.drop_connections()
                await server.listening(3, copies=0)
                await asyncio.sleep(0.1)
                server.refuse_subscribe = False
                await server.listening(3)
                await redis.spublish(wake_channel(3), "131")
                await rows.got(131)

                shards.clear()
                await server.listening(3, copies=0)
                shards.add(3)
                await server.listening(3)

    asyncio.run(scenario())


def test_a_flood_of_landings_is_dropped_and_rows_in_flight_are_finished_on_shutdown():
    async def scenario():
        async with WakeRedis() as server:
            redis, rows = server.client(), Rows()
            rows.block = asyncio.Event()
            async with LandingWake(redis, "mail", everything).listening(rows.pending, rows.deliver):
                await server.listening(1)
                for player_id in (1, 65, 129, 193, 257, 321):
                    await redis.spublish(wake_channel(1), str(player_id))
                async with asyncio.timeout(10):
                    while len(server.keys) < 4:
                        await asyncio.sleep(0.01)
                await asyncio.sleep(0.1)
                asyncio.get_running_loop().call_later(0.05, rows.block.set)
            assert {player for player, ops in rows.delivered.items() if len(ops) == 2} == {1, 65, 129, 193}

    asyncio.run(scenario())


async def _nothing(*_args, **_fields) -> None:
    return None


async def _open_pool(**_fields):
    return SimpleNamespace(close=lambda: None, wait_closed=_nothing)


def _environ() -> dict[str, str]:
    public_key = Ed25519PrivateKey.generate().public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
    return {"MMORPG_INTERNAL_AUTH_PUBLIC_KEYS": public_key}


async def _trade_loop(monkeypatch, stack, control: str, **node):
    async def no_merges(_directory):
        return trade_node.MergedZones()

    monkeypatch.setattr(trade_node.GrpcMergedZonesDirectory, "get_merged_zones", no_merges)
    config = TradeConfig(advertise_host="trade", data_service="127.0.0.1:1", redis="redis://player", scene_control_redis=control,
                         asset_op_secret=SECRET, coordinator_secret=SECRET, role_fence_secret=SECRET)
    _, _, loop, engine, *_ = await trade_node.open_service(config, PROTOCOL, stack, environ=_environ(), **node)
    cleanup = trade_node._owned_shards(config, node["etcd_directory"], node["node_uuid"], "trade-assetop-cleanup:")
    return loop, (loop._owned, engine._owned_contracts, engine._owned_receipts, cleanup)


async def _mail_loop(_monkeypatch, stack, _control: str, **node):
    config = MailConfig(advertise_host="mail", data_service="127.0.0.1:1", redis="redis://player", asset_op_secret=SECRET,
                        coordinator_secret=SECRET, role_fence_secret=SECRET,
                        producer_secrets=(("admin", SECRET),))
    _, _, loop, sweeper = await mail_node.open_service(config, PROTOCOL, stack, environ=_environ(), **node)
    return loop, (loop._owned, sweeper._owned)


async def _recall_loop(monkeypatch, stack, control: str, *, node_uuid, etcd_directory):
    made = []

    def channel(_protocol, _store, _resolver, _secret, *, owned, wake):
        made.append(SimpleNamespace(_owned=owned, _wake=wake))
        return SimpleNamespace(run=_nothing)

    monkeypatch.setattr(recall_channel, "RecallChannel", channel)
    settings = SimpleNamespace(redis="redis://player", scene_control_redis=control, redis_cluster=False, zone_id=1)
    await data_service_node.start_recall_channel(settings, SECRET, PROTOCOL, None, etcd_directory, node_uuid, stack)
    return made[0], (made[0]._owned,)


@pytest.mark.parametrize("open_loop, node_type, wake_zones", (
    (_trade_loop, trade_node.TRADE_NODE_TYPE, {1}),
    (_mail_loop, mail_node.MAIL_NODE_TYPE, None),  # 和 Go 一样，邮件不订唤醒
    (_recall_loop, data_service_node.DATA_SERVICE_NODE, {1, 2}),  # 流水库全服一份，唤醒在全服的副本里分
), ids=("trade", "mail", "recall"))
def test_each_node_shares_the_work_and_listens_where_the_scene_publishes(monkeypatch, open_loop, node_type, wake_zones):
    redis = {}

    def open_redis(url, *, cluster=False):
        return redis.setdefault(url, SimpleNamespace(aclose=_nothing, ping=_nothing))

    for module in (trade_node, mail_node):
        monkeypatch.setattr(module, "open_pool", _open_pool)
        monkeypatch.setattr(module, "require_schema", _nothing)
        monkeypatch.setattr(module, "open_player_redis", open_redis)
    monkeypatch.setattr(locator_store, "open_player_redis", open_redis)

    async def scenario():
        directory = LocalDirectory()
        zones = {"a": 1, "b": 1, "far": 2}
        for number, (uuid, zone) in enumerate(zones.items(), 1):
            directory.publish(PROTOCOL.message(
                "NodeInfo", node_type=node_type, zone_id=zone, node_id=number, node_uuid=uuid, release_track="stable"))
        async with AsyncExitStack() as stack:
            loops, shares = zip(*[
                await open_loop(monkeypatch, stack, "redis://control", node_uuid=uuid, etcd_directory=directory)
                for uuid in ("a", "b")])
            split = set()
            for replicas in zip(*shares, strict=True):  # 每一类后台活
                mine, others = [await owned() for owned in replicas]
                assert mine and others and not mine & others and mine | others == set(range(64))  # 只在本区的两个副本里分
                split.add(mine)
            assert len(split) == len(shares[0])  # 各类各分各的，不会都压在同一个副本上
            if wake_zones is None:
                return
            assert all(loop._wake._redis is redis["redis://control"] for loop in loops)
            heard = [await loop._wake._owned() for loop in loops]
            assert (heard[0] | heard[1] == set(range(64))) == (wake_zones == {1})
            silent, _ = await open_loop(monkeypatch, stack, "", node_uuid="a", etcd_directory=directory)
            assert silent._wake is None  # 场景不发唤醒，就不订也不停放

    asyncio.run(scenario())
