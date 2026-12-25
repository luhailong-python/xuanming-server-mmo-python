"""节点身份不确认期间：续持有者租约、加密补存；恢复之后核对一次写权。"""

import asyncio
from collections import Counter
from types import SimpleNamespace

from xuanming.data import PlayerRowCodec, SqlitePlayerStore, StoreRejected
from xuanming.nodes import scene as scene_module
from xuanming.nodes.scene import SceneNode
from xuanming.nodes.scene_identity import SceneIdentityGuard
from xuanming.protocol import Protocol

PLAYERS = range(1, 7)


class _Store:
    """包一层真存储，记下真正写进去的每一笔；taken 里的玩家写权已经被别的节点接走。"""

    def __init__(self, inner) -> None:
        self.inner, self.written, self.taken = inner, Counter(), set()

    def __getattr__(self, name):
        return getattr(self.inner, name)

    async def commit(self, snapshot, rows, **options):
        if snapshot.player_id in self.taken:
            raise StoreRejected("SAVE_PLAYER_STALE_OWNER")
        saved = await self.inner.commit(snapshot, rows, **options)
        self.written[snapshot.player_id] += saved.save_seq != snapshot.save_seq
        return saved


class _Redis:
    def __init__(self) -> None:
        self.leased, self.down = Counter(), False

    def pipeline(self, *, transaction):
        assert not transaction
        redis, batch = self, []

        class Pipe:
            def set(self, key, value, *, px):
                assert (value, px) == ("scene", 15_000)
                batch.append(int(key.split("{")[1].split("}")[0]))

            async def execute(self):
                if redis.down:
                    raise ConnectionError("player redis down")
                redis.leased.update(batch)

        return Pipe()


def test_players_are_leased_and_saved_until_the_identity_is_confirmed_again(tmp_path, monkeypatch):
    async def exercise():
        clock = SimpleNamespace(now=1_000.)
        monkeypatch.setattr(scene_module, "time", SimpleNamespace(monotonic=lambda: clock.now))
        p, redis = Protocol(), _Redis()
        store = _Store(SqlitePlayerStore(tmp_path / "players.sqlite3"))
        scene = SceneNode(p, p.message("NodeInfo", node_id=3, node_uuid="scene", zone_id=1), store,
                          PlayerRowCodec(p), lambda *_: None)
        identity = SimpleNamespace(confirmed=False)
        guard = scene.identity_guard = SceneIdentityGuard(
            scene, redis, lambda: identity.confirmed, clock=lambda: clock.now)
        scene.create(p.message("CreateSceneRequest", scene_id=1, config_id=1))
        await guard.tick()  # 启动时还没登记上：没有玩家，什么都不做
        assert guard.save_interval is None

        identity.confirmed = True
        for player_id in PLAYERS:
            await scene.enter(p.message("PlayerEnterGameNodeRequest", player_id=player_id, scene_id=1,
                                        session_id=(7 << 17) | player_id, owner_revision=1), "gate")
        world = scene.worlds[1]

        async def run(seconds, *, moving=()):
            redis.leased.clear()
            store.written.clear()
            for _ in range(seconds):
                clock.now += 1
                for player_id in moving:
                    player = world.players[player_id]
                    x, y, z = player.transform.position
                    player.transform.position = (x + 1, y, z)
                await guard.tick()
                await scene.tick(0)
                await asyncio.gather(*scene._maintenance.values())
            return dict(redis.leased), dict(+store.written)

        everyone = dict.fromkeys(PLAYERS, 1)
        assert await run(5, moving=PLAYERS) == ({}, {})  # 平时：不续租，也没到定时存盘

        identity.confirmed = False
        assert await run(6) == (dict.fromkeys(PLAYERS, 2), everyone)  # 租约 3 秒一次；先前没存的改动 5 秒之内都存下
        leased, written = await run(15, moving=(1, 2, 3))
        assert leased == dict.fromkeys(PLAYERS, 5) and written == dict.fromkeys((1, 2, 3), 3)  # 有改动的 5 秒一次
        redis.down = True  # 租约续不上，补存照样兜底
        leased, written = await run(5, moving=PLAYERS)
        assert leased == {} and written == everyone

        await run(5)

        identity.confirmed, redis.down = True, False
        leased, written = await run(25, moving=(1,))
        assert leased == {} and written == {1: 5} and guard.save_interval == 5
        # 最后核对一轮：没有改动也写一笔；写权已经被接走的，这时就清掉。
        store.taken = {6}
        assert await run(6) == ({}, dict.fromkeys(range(1, 6), 1))
        assert set(world.players) == set(range(1, 6)) and guard.save_interval is None
        assert await run(20) == ({}, {})
        await scene.close()

    asyncio.run(exercise())
