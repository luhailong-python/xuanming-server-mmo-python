"""场景节点按控制面的期望状态对账本地场景归属。"""

import asyncio
from types import SimpleNamespace

from xuanming import metrics
from xuanming.nodes import scene as scene_module
from xuanming.nodes.scene import SceneNode
from xuanming.nodes.scene_ownership import SceneOwnership
from xuanming.protocol import Protocol


def test_unowned_scenes_are_drained_then_removed_and_owned_ones_are_kept(monkeypatch):
    async def exercise():
        clock = SimpleNamespace(now=1_000.)
        monkeypatch.setattr(scene_module, "time", SimpleNamespace(monotonic=lambda: clock.now))
        p = Protocol()
        scene = SceneNode(p, p.message("NodeInfo", node_id=7, zone_id=2, node_uuid="scene"), None, None, lambda *_: None)
        drained = []
        scene.travel = SimpleNamespace(drain=lambda world: drained.append(world.scene_id))
        owners = {}

        class Redis:
            async def mget(self, keys):
                if owners is None:
                    raise ConnectionError("control redis down")
                return [owners.get(key) for key in keys]

        def owner(scene_id, node):
            owners[f"scene:{{ctl:2}}:{scene_id}:node"] = node

        def create(scene_id, **fields):
            scene.create(p.message("CreateSceneRequest", scene_id=scene_id, config_id=1, **fields))
            return scene.worlds[scene_id]

        def people(world, count):
            world.players = {number: SimpleNamespace(player_id=number) for number in range(count)}

        async def sweep():
            clock.now += 10
            drained.clear()
            await ownership.sweep()
            return drained[:]

        identity = SimpleNamespace(confirmed=True)
        ownership = SceneOwnership(scene, Redis(), lambda: identity.confirmed, clock=lambda: clock.now)
        for scene_id in range(1, 8):
            create(scene_id)
            owner(scene_id, b"7")
        for scene_id, count in ((2, 1), (3, 150), (4, 100), (5, 50), (6, 999)):
            people(scene.worlds[scene_id], count)
        for _ in range(3):
            assert await sweep() == []
        for scene_id in (2, 3, 4, 5):
            owner(scene_id, b"8")  # 改派走了
        del owners["scene:{ctl:2}:7:node"]  # 被拆除，DestroyScene 没送到
        assert await sweep() == [] and 7 in scene.worlds  # 只有一次读数：可能正落在两步写入中间
        clock.now = 1_039.  # 第二次读数也说不是，但离建场景还不满 60 秒
        assert await sweep() == [] and 7 in scene.worlds

        owners, saved = None, owners
        clock.now = 1_100.
        assert await sweep() == []  # 读不到不当证据
        owners = saved
        assert await sweep() == [2, 3]  # 1 + 150 人，剩下的预算不够 100 人那个，够 50 人那个的下面再说
        assert 7 not in scene.worlds and set(scene.worlds) == {1, 2, 3, 4, 5, 6}
        text = metrics.render()
        for line in ('scene_ownership_releases_total{stage="drain_started"} 3', 'scene_ownership_releases_total{stage="destroyed"} 1',
                     "scene_ownership_tracked_scenes 6", "scene_ownership_releasing_scenes 2",
                     "scene_ownership_release_deferred_scenes 2", 'scene_ownership_sweeps_total{outcome="redis_unavailable"} 1'):
            assert f"{line}\n" in text
        assert await sweep() == [2, 3, 4, 5]  # 已在疏散的不再占预算
        people(scene.worlds[2], 0)
        assert await sweep() == [3, 4, 5] and 2 not in scene.worlds  # 人走完就拆

        owner(3, b"7")  # 又迁了回来
        world = scene.worlds[3]
        assert world.draining and await sweep() == [4, 5] and not world.draining
        assert not scene.worlds[1].draining and not scene.worlds[6].draining

        # 又被点到的场景从头算宽限，之前的疏散作废。
        world = create(4)
        assert not world.draining
        assert await sweep() == [5] and not world.draining
        for _ in range(4):
            await sweep()
        assert not world.draining
        await sweep()
        assert world.draining

        # 节点号被别的进程接走：属主里还是同一个号，靠登记记录认出来；本地场景全部放手。
        holder = "node:{ctl:2}:7:holder"
        for record in (b"9:other", b"bad", b"5:scene", b"4:other", b"6:other"):
            owners[holder] = record  # 没见过自己的、坏值、自己的、比自己旧的、登记还确认有效
            assert not {1, 3, 6} & set(await sweep()) and not scene.worlds[1].draining
        identity.confirmed = False
        assert not {1, 3, 6} & set(await sweep())  # 也要连着两次读数
        assert {3, 6} & set(await sweep()) and 1 not in scene.worlds  # 没人的当场拆

    asyncio.run(exercise())
