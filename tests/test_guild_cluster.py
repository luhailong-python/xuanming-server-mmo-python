"""帮会集群部署才有的部分：查在线、推送、落地摘要、消费对局结果，以及把它们接起来的节点装配。Kafka、Redis、库都是替身。"""

import asyncio
import sys
from collections import deque
from contextlib import AsyncExitStack
from types import SimpleNamespace

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from google.protobuf.message import DecodeError

from xuanming.asset_metrics import AssetOpMetrics
from xuanming.cluster import LocalDirectory
from xuanming.friend.redis_client import RedisSyncDigestBumper
from xuanming.guild import node as guild_node
from xuanming.guild import result_consumer
from xuanming.guild.config import GuildConfig
from xuanming.guild.model import (
    BATTLE_ACTIVITY_KIND_GUILD_TRIAL,
    BATTLE_ACTIVITY_KIND_GUILD_WAR,
    MATCH_MODE_JIANGHU_DUEL,
    MergedZones,
    SYNC_DOMAIN_GUILD,
    SYNC_DOMAIN_GUILD_ACTIVITY,
)
from xuanming.guild.notify import GuildSyncDigest, KafkaGuildNotifier, PlayerSessions
from xuanming.guild.result_consumer import BattleResultConsumer, KafkaResultSource, concerns_guild
from xuanming.kafka_lag import GroupLag
from xuanming.nodes.gate import GateNode
from xuanming.player_locator.keys import SESSION_STATE_ONLINE, session_key
from xuanming.protocol import Protocol

PROTOCOL = Protocol()
SECRET = b"0123456789abcdef0123456789abcdef"


class FakeRedis:
    def __init__(self) -> None:
        self.values: dict[str, bytes] = {}
        self.bumped: list[tuple] = []
        self.error: Exception | None = None

    def add_session(self, player_id: int, **fields) -> None:
        fields = {"state": SESSION_STATE_ONLINE, "gate_id": "7", "gate_instance_id": "g7"} | fields
        session = PROTOCOL.message("playerlocator.PlayerSession", player_id=player_id, **fields)
        self.values[session_key(player_id)] = session.SerializeToString()

    async def mget(self, keys):
        if self.error is not None:
            raise self.error
        return [self.values.get(key) for key in keys]

    async def eval(self, _script, _count, key, *args):
        if self.error is not None:
            raise self.error
        self.bumped.append((key, *args[1:]))

    def register_script(self, _script):
        return None

    async def aclose(self) -> None:
        pass


class FakeCommands:
    """``KafkaCommands`` 的替身。"""

    def __init__(self, *_brokers, **_layout) -> None:
        self.sent: list[tuple[int, object]] = []
        self.dead: list[tuple[str, dict]] = []
        self.broken_gates: set[int] = set()
        self.producer = SimpleNamespace(send_and_wait=self._send)

    async def _send(self, topic, _value, **fields) -> None:
        self.dead.append((topic, fields))

    async def start(self) -> None:
        pass

    async def close(self) -> None:
        pass

    async def publish(self, role: str, node_id: int, message, *, key=None) -> None:
        assert role == "gate"
        if node_id in self.broken_gates:
            raise ConnectionError("gate topic down")
        self.sent.append((node_id, message))


def test_online_lookup_counts_only_live_sessions_and_strict_mode_never_guesses():
    redis = FakeRedis()
    redis.add_session(1)
    redis.add_session(2, state=2)  # 断线等重连
    sessions = PlayerSessions(PROTOCOL, redis)

    async def scenario() -> None:
        for strict in (False, True):
            assert await sessions.batch_online([1, 2, 3, 0, 1], strict=strict) == {1: True}
        # 有一个人读不出来：展示用的当他不在线，写路径用的整体抛错。
        redis.values[session_key(3)] = b"\xff"
        assert await sessions.batch_online([1, 3]) == {1: True}
        with pytest.raises(DecodeError):
            await sessions.batch_online([1, 3], strict=True)
        redis.error = ConnectionError("redis down")
        assert await sessions.batch_online([1]) == {}
        with pytest.raises(ConnectionError):
            await sessions.batch_online([1], strict=True)
        assert await sessions.batch_online([], strict=True) == {}

        # Redis Cluster 的客户端拒绝跨槽 MGET，要用它分槽读的那个。
        clustered = SimpleNamespace(mget=None, mget_nonatomic=FakeRedis.mget.__get__(FakeRedis()))
        assert await PlayerSessions(PROTOCOL, clustered).batch_online([1], strict=True) == {}

    asyncio.run(scenario())


def test_push_goes_once_per_gate_and_survives_a_broken_one():
    redis, commands = FakeRedis(), FakeCommands()
    redis.add_session(1, session_id=30)
    redis.add_session(2, session_id=10)
    redis.add_session(3, session_id=20, gate_id="8", gate_instance_id="g8")
    redis.add_session(4, session_id=40, state=2)  # 离线不推
    redis.add_session(5, session_id=50, gate_instance_id="")  # 认不出是哪个 gate 实例，不发
    redis.add_session(6, session_id=30)  # 过期的会话记录，会话号已经归玩家 1：不能连累整批
    commands.broken_gates = {8}
    delivered = []
    gate = SimpleNamespace(
        _deliver_to_session=lambda session_id, player_id, content: delivered.append((session_id, player_id, content)),
        _clone_content_from_bytes=GateNode._clone_content_from_bytes,
    )

    async def scenario() -> None:
        notifier = KafkaGuildNotifier(PROTOCOL, PlayerSessions(PROTOCOL, redis), commands)
        await notifier.notify(3, 77, 1, 2, [1, 2, 3, 4, 5, 6, 7, 2])
        await notifier.close()
        assert [node_id for node_id, _ in commands.sent] == [7]
        redis.error = ConnectionError("redis down")
        await notifier.notify_war_alert(PROTOCOL.message("guildpb.GuildWarAlertS2C"), [1])
        await notifier.close()  # 推不出去只记日志

    asyncio.run(scenario())
    command = commands.sent[0][1]
    assert (command.target_gate_id, command.target_instance_id) == (7, "g7")
    # 交给真 gate 的广播解码：会话号乱序或两个列表对不齐都会被它整批丢掉。
    assert command.event_id == PROTOCOL.event_ids["ContractsKafkaBroadcastToPlayersEvent"]
    GateNode.broadcast(
        gate, "BroadcastToPlayers", PROTOCOL.parse("contracts.kafka.BroadcastToPlayersEvent", command.payload)
    )
    assert [(session_id, player_id) for session_id, player_id, _ in delivered] == [(10, 2), (30, 1)]
    content = delivered[0][2]
    assert content.message_id == PROTOCOL.message_ids["GuildServiceNotifyGuildChanged"]
    change = PROTOCOL.parse("guildpb.GuildChangedS2C", content.serialized_message)
    assert (change.kind, change.guild_id, change.actor_player_id, change.target_player_id) == (3, 77, 1, 2)


def test_digest_is_written_in_the_background_and_never_fails_the_caller():
    redis = FakeRedis()

    async def scenario() -> None:
        digest = GuildSyncDigest(RedisSyncDigestBumper(redis, service="guild"))
        digest.bump([1, 2], SYNC_DOMAIN_GUILD, SYNC_DOMAIN_GUILD_ACTIVITY)
        digest.bump([], SYNC_DOMAIN_GUILD)
        assert redis.bumped == []
        await digest.close()
        redis.error = ConnectionError("redis down")
        digest.bump([3], SYNC_DOMAIN_GUILD)
        await digest.close()
        GuildSyncDigest().bump([4], SYNC_DOMAIN_GUILD)  # 单进程没有玩家域 Redis

    asyncio.run(scenario())
    assert {(key, *map(int, domains)) for key, *domains in redis.bumped} == {
        (f"player:{{{player_id}}}:sync_digest", SYNC_DOMAIN_GUILD, SYNC_DOMAIN_GUILD_ACTIVITY) for player_id in (1, 2)
    }


def _result(battle_id: int, **fields):
    return PROTOCOL.message("contracts.kafka.BattleResultEvent", battle_id=battle_id, **fields)


def _duel(side_a: int, side_b: int, mode: int = MATCH_MODE_JIANGHU_DUEL):
    guilds = {"side_a_guild_id": side_a, "side_b_guild_id": side_b}
    return _result(1, match_mode=mode, jianghu_duel_context=guilds)


@pytest.mark.parametrize(
    ("event", "expected"),
    [
        (_result(1, activity_context={"kind": BATTLE_ACTIVITY_KIND_GUILD_TRIAL}), True),
        (_result(1, activity_context={"kind": BATTLE_ACTIVITY_KIND_GUILD_WAR}), True),
        (_result(1, activity_context={"kind": 2}), False),
        (_result(1), False),
        (_duel(5, 6), True),
        (_duel(5, 5), False),
        (_duel(5, 0), False),
        (_duel(5, 6, mode=1), False),
    ],
)
def test_only_guild_battles_are_settled_here(event, expected):
    assert concerns_guild(event) is expected


class ScriptedSource:
    """一条接一条地吐记录；退回去的下次还先吐它，吐完就像停机那样取消。头一次连不上。"""

    def __init__(self, *values: bytes) -> None:
        self.queue = deque(
            SimpleNamespace(partition=0, offset=offset, value=value) for offset, value in enumerate(values)
        )
        self.log: list[tuple] = []
        self.delays: list[float] = []
        self.dead_letter_down = 0
        self.open_failures = 1

    async def open(self) -> None:
        if self.open_failures:
            self.open_failures -= 1
            raise ConnectionError("no broker yet")

    async def next(self):
        if not self.queue:
            raise asyncio.CancelledError
        return self.queue.popleft()

    async def commit(self, record) -> None:
        self.log.append(("commit", record.offset))

    async def lag(self) -> GroupLag:
        return GroupLag(lost=3, stalled_sec=7)

    def retry_later(self, record, delay_sec: float) -> None:
        self.queue.appendleft(record)
        self.delays.append(delay_sec)

    async def dead_letter(self, record, cause: str, attempts: int, reason: str) -> None:
        if self.dead_letter_down:
            self.dead_letter_down -= 1
            raise ConnectionError("dead letter topic down")
        self.log.append(("dead", record.offset, cause, attempts))

    async def close(self) -> None:
        self.log.append(("close",))


def test_results_are_committed_only_after_they_settled_or_reached_the_dead_letters():
    trial = {"kind": BATTLE_ACTIVITY_KIND_GUILD_TRIAL}
    events = [_result(battle_id, activity_context=trial) for battle_id in (100, 101, 102)]
    source = ScriptedSource(
        events[0].SerializeToString(),
        _result(999).SerializeToString(),  # 和帮会无关：只越过
        events[1].SerializeToString(),  # 前两次失败，第三次成
        b"\xff",  # 解不开；死信第一次也没写进去
        events[2].SerializeToString(),  # 怎么都不成
    )
    source.dead_letter_down = 1
    handled, naps = [], []

    async def handle(event) -> None:
        handled.append(event.battle_id)
        if event.battle_id == 102 or (event.battle_id == 101 and handled.count(101) < 3):
            raise RuntimeError("database down")

    async def nap(seconds: float) -> None:
        naps.append(seconds)

    async def scenario() -> None:
        with pytest.raises(asyncio.CancelledError):
            await BattleResultConsumer(PROTOCOL, source, handle, sleep=nap).run()

    asyncio.run(scenario())
    assert source.log == [
        ("close",),  # 没连上的也关掉
        ("commit", 0),
        ("commit", 1),
        ("commit", 2),
        ("dead", 3, "unprocessable", 2),
        ("commit", 3),
        ("dead", 4, "exhausted", result_consumer.MAX_ATTEMPTS),
        ("commit", 4),
        ("close",),
    ]
    assert handled == [100, 101, 101, 101] + [102] * result_consumer.MAX_ATTEMPTS
    assert naps == [result_consumer.REOPEN_DELAY_SEC]
    assert source.delays[:3] == [1, 2, 1]  # 101 退避两次；死信没写进去一次
    assert max(source.delays) == result_consumer.MAX_BACKOFF_SEC


def test_kafka_source_commits_past_the_record_and_keeps_the_original_in_the_dead_letter(monkeypatch):
    calls = []

    class Consumer:
        def __init__(self, topic, **options) -> None:
            calls.append((topic, options))

        async def start(self) -> None:
            pass

        async def commit(self, offsets) -> None:
            calls.append(offsets)

        def assignment(self):
            return {("match-results", 1)}

        def seek(self, partition, offset) -> None:
            calls.append(("seek", partition, offset))

        def pause(self, partition) -> None:
            calls.append(("pause", partition))

        def resume(self, partition) -> None:
            calls.append(("resume", partition))

        async def stop(self) -> None:
            calls.append("stop")

    stub = SimpleNamespace(AIOKafkaConsumer=Consumer, TopicPartition=lambda topic, partition: (topic, partition))
    monkeypatch.setitem(sys.modules, "aiokafka", stub)
    commands = FakeCommands()
    record = SimpleNamespace(
        topic="match-results", partition=1, offset=41, timestamp=1_700, key=b"900", value=b"raw",
        headers=[("trace", b"t"), ("dlq.cause", b"stale")],
    )  # fmt: skip
    moved_away = SimpleNamespace(topic="match-results", partition=2, offset=5)

    async def scenario() -> None:
        source = KafkaResultSource("kafka:9092", "match-results", commands)
        await source.open()
        await source.commit(record)
        source.retry_later(record, 0)
        source.retry_later(moved_away, 0)  # 再均衡走了的分区不能再动
        await asyncio.sleep(0.01)
        await source.dead_letter(record, "exhausted", 20, "x" * 5_000)
        await source.close()
        await source.close()

    asyncio.run(scenario())
    topic, options = calls[0]
    assert (topic, options["group_id"], options["enable_auto_commit"]) == ("match-results", "guild-trial", False)
    assert options["auto_offset_reset"] == "earliest"
    ours = ("match-results", 1)
    assert calls[1:] == [{ours: 42}, ("seek", ours, 41), ("pause", ours), ("resume", ours), "stop"]
    [(topic, sent)] = commands.dead
    headers = dict(sent["headers"])
    assert (topic, sent["key"], len(sent["headers"])) == ("guild-trial-dlq", b"900", len(headers))
    assert headers["trace"] == b"t" and headers["dlq.cause"] == b"exhausted" and headers["dlq.attempts"] == b"20"
    assert (headers["dlq.original.partition"], headers["dlq.original.offset"]) == (b"1", b"41")
    assert len(headers["dlq.reason"]) <= 1024


def test_merged_zones_are_reread_and_a_failed_read_keeps_the_old_mapping(monkeypatch):
    monkeypatch.setattr(guild_node, "MERGED_ZONE_REFRESH_SEC", 0)
    answers = [ConnectionError("data_service down"), MergedZones({2: 1})]
    seen = []

    class Directory:
        async def get_merged_zones(self):
            if not answers:
                await asyncio.Event().wait()
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

    async def run():
        task = asyncio.create_task(guild_node.refresh_merged_zones(
            Directory(), SimpleNamespace(set_merged_zones=lambda zones: seen.append(zones.final_zone(2)))))
        async with asyncio.timeout(2):
            while not seen:
                await asyncio.sleep(0)
        task.cancel()

    asyncio.run(run())
    assert seen == [1]


@pytest.mark.parametrize("track", ("stable", "canary"))
def test_node_wires_the_cluster_dependencies_and_stops_background_work_first(monkeypatch, track):
    """历练开关关着也一样：在途对局与待入账奖励还得有人收尾。"""
    log: list[str] = []
    redis: dict[str, FakeRedis] = {}

    async def nothing(*_args, **_fields):
        return None

    async def open_pool(**_fields):
        return SimpleNamespace(close=lambda: log.append("pool closed"), wait_closed=nothing)

    async def no_merges(_directory):
        return MergedZones()

    async def no_ranks(_store):
        return []

    def loop(name: str):
        async def run(*_args, **_fields) -> None:
            log.append(f"{name} started")
            try:
                await asyncio.Event().wait()
            finally:
                log.append(f"{name} stopped")

        return run

    class Commands(FakeCommands):
        async def close(self) -> None:
            log.append("kafka closed")

    monkeypatch.setattr(guild_node, "open_pool", open_pool)
    monkeypatch.setattr(guild_node, "require_schema", nothing)
    monkeypatch.setattr(guild_node, "KafkaCommands", Commands)
    monkeypatch.setattr(guild_node.GrpcMergedZoneDirectory, "get_merged_zones", no_merges)
    monkeypatch.setattr(guild_node.SqlGuildStore, "list_rank_rows", no_ranks)
    monkeypatch.setattr("redis.asyncio.Redis.from_url", lambda url, **_: redis.setdefault(url, FakeRedis()))
    jobs = {
        "assets": guild_node.GuildAssetOpLoop, "trials": guild_node.GuildTrialCoordinator,
        "war": guild_node.GuildWarManager, "cleanup": guild_node.GuildCleanup, "results": BattleResultConsumer,
    }  # fmt: skip
    for name, job in jobs.items():
        monkeypatch.setattr(job, "run", loop(name))
    monkeypatch.setattr(guild_node, "watch_backlog", loop("backlog"))
    monkeypatch.setattr(AssetOpMetrics, "watch_pending", loop("pending"))
    names = {*jobs, "backlog", "pending"}

    public_key = Ed25519PrivateKey.generate().public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
    config = GuildConfig(
        advertise_host="guild", data_service="127.0.0.1:1", content_guard_optional=True, release_track=track,
        redis="redis://guild", player_redis="redis://player", scene_control_redis="redis://control",
        kafka="kafka:9092", match_service="127.0.0.1:1", match_internal_secret=SECRET,
        asset_op_enabled=True, asset_op_secret=SECRET, coordinator_secret=SECRET, role_fence_secret=SECRET,
    )  # fmt: skip
    config.validate()

    async def scenario() -> None:
        async with AsyncExitStack() as stack:
            service, background = await guild_node.open_service(
                config, PROTOCOL, stack, node_uuid="g1", directory=LocalDirectory(),
                environ={"MMORPG_INTERNAL_AUTH_PUBLIC_KEYS": public_key},
            )  # fmt: skip
            await asyncio.sleep(0)
            expected = {f"{name} started" for name in names} if track == "stable" else set()
            # 合服映射每个副本都要定时重读，不分轨道
            assert set(log) == expected and len(background) == len(expected) + 1

            # 在线与会话读玩家域；推送、摘要真的发得出去；帮战拿到了场景与匹配。
            redis["redis://player"].add_session(1, session_id=9)
            assert await service._online.batch_online([1], strict=True) == {1: True}
            await service._notifier.notify(1, 77, 0, 0, [1])
            service._digest.bump([1], SYNC_DOMAIN_GUILD)
            await service._notifier.close()
            await service._digest.close()
            assert len(service._notifier._commands.sent) == 1 and len(redis["redis://player"].bumped) == 1
            assert service._trials._notifier is service.war.notifier is service._notifier
            assert service.war.match is service._trials.match_client
            assert service.war.world._control_redis is redis["redis://control"]
            assert service.war.levels._directory is not None and service.war.friends is not None
            assert service._asset_loop._wake._redis is redis["redis://control"]
            log.clear()

        assert set(log[:-2]) == ({f"{name} stopped" for name in names} if track == "stable" else set())
        assert log[-2:] == ["kafka closed", "pool closed"]

    asyncio.run(scenario())
