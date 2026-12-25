"""落地唤醒的测试夹具：本机回环上的迷你 Redis（真的 redis-py 客户端连它），和各家共用的「停放、落地就投」检查。"""

import asyncio
import contextlib

from xuanming.asset_redelivery import PARK_MS, LandingWake, wake_channel
from xuanming.data.id_segments import WORK_SHARDS, work_shard
from xuanming.player_locator.store import open_player_redis


def _push(*parts) -> bytes:
    body = b"".join(b":%d\r\n" % part if isinstance(part, int) else b"$%d\r\n%s\r\n" % (len(part), part) for part in parts)
    return b">%d\r\n%s" % (len(parts), body)


class WakeRedis:
    """说 RESP3，只认握手、分片频道的订阅与发布、SET NX；别的命令一律回 OK。"""

    def __init__(self) -> None:
        self.subscribers: dict[bytes, set[asyncio.StreamWriter]] = {}
        self.keys: set[bytes] = set()
        self.refuse_subscribe = False
        self._writers: set[asyncio.StreamWriter] = set()
        self._clients: list = []

    async def __aenter__(self) -> "WakeRedis":
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        return self

    async def __aexit__(self, *_exc) -> None:
        for client in self._clients:
            await client.aclose()
        self._server.close()
        self.drop_connections()

    def client(self):
        client = open_player_redis(f"redis://127.0.0.1:{self._server.sockets[0].getsockname()[1]}/0")
        self._clients.append(client)
        return client

    def drop_connections(self) -> None:
        for writer in list(self._writers):
            writer.close()

    def push(self, kind: bytes, channel: str) -> None:
        """服务端主动说话，比如槽位搬走时的 sunsubscribe。"""
        for writer in self.subscribers.pop(channel.encode(), ()):
            writer.write(_push(kind, channel.encode(), 0))

    async def listening(self, shard: int, *, copies: int = 1) -> None:
        async with asyncio.timeout(10):
            while len(self.subscribers.get(wake_channel(shard).encode(), ())) != copies:
                await asyncio.sleep(0.01)

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._writers.add(writer)
        try:
            with contextlib.suppress(ConnectionError, asyncio.IncompleteReadError):
                while line := await reader.readline():
                    args = []
                    for _ in range(int(line[1:])):
                        size = int((await reader.readline())[1:])
                        args.append((await reader.readexactly(size + 2))[:-2])
                    self._handle(writer, args[0].upper(), args[1:])
        finally:
            self._writers.discard(writer)
            for members in self.subscribers.values():
                members.discard(writer)
            writer.close()

    def _handle(self, writer: asyncio.StreamWriter, command: bytes, args: list[bytes]) -> None:
        if command == b"HELLO":
            writer.write(b"%1\r\n$5\r\nproto\r\n:3\r\n")
        elif command == b"SSUBSCRIBE" and self.refuse_subscribe:
            writer.write(b"-ERR unknown command 'SSUBSCRIBE'\r\n")
        elif command in (b"SSUBSCRIBE", b"SUNSUBSCRIBE"):
            for channel in args:
                members = self.subscribers.setdefault(channel, set())
                members.add(writer) if command == b"SSUBSCRIBE" else members.discard(writer)
                writer.write(_push(command.lower(), channel, 1))
        elif command == b"SPUBLISH":
            members = self.subscribers.get(args[0], ())
            for member in members:
                member.write(_push(b"smessage", args[0], args[1]))
            writer.write(b":%d\r\n" % len(members))
        elif command == b"SET":
            taken = args[0] in self.keys
            self.keys.add(args[0])
            writer.write(b"$-1\r\n" if taken else b"+OK\r\n")
        else:
            writer.write(b"+OK\r\n")


async def everything() -> None:
    """独自一个副本：全部片都归它。"""


async def check_parked_until_landing(build_loop, read_row, player_id: int, clock_ms, advance, land, service: str) -> None:
    """玩家不在线：没接唤醒的照旧每分钟重投，接了的停放半小时；他一落地就投，不等停放期满。

    ``build_loop(owned=, wake=)`` 造循环；``read_row()`` 回他唯一一条待办；``land()`` 让他上线，回来之后这条待办应当投得成。
    """

    async def every_other_shard() -> frozenset[int]:
        return frozenset(range(WORK_SHARDS)) - {work_shard(player_id)}

    async def only_his_shard() -> frozenset[int]:
        return frozenset({work_shard(player_id)})

    async with WakeRedis() as server:
        redis = server.client()
        plain = build_loop(owned=only_his_shard, wake=None)
        parking = build_loop(owned=only_his_shard, wake=LandingWake(redis, service, everything))
        pending = (await read_row()).status
        advance(70_000)
        assert await build_loop(owned=every_other_shard, wake=None).tick() == 0  # 不归本副本的片不扫
        for _ in range(6):
            advance(70_000)
            assert await plain.tick() == 1
        row = await read_row()
        assert row.attempts >= 6 and row.next_attempt_ms - clock_ms() <= 72_000

        advance(80_000)
        assert await parking.tick() == 1
        row = await read_row()
        assert PARK_MS * 0.79 <= row.next_attempt_ms - clock_ms() <= PARK_MS * 1.2
        advance(120_000)
        assert await parking.tick() == 0  # 停放着，不再空转

        await land()
        running = asyncio.create_task(parking.run())
        try:
            await server.listening(work_shard(player_id))
            await redis.spublish(wake_channel(work_shard(player_id)), str(player_id))
            async with asyncio.timeout(10):
                while (await read_row()).status == pending:
                    await asyncio.sleep(0.01)
        finally:
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
        assert not any(server.subscribers.values())  # 停下来就退订
