"""进场、离场审计快照：scene 只递请求，存档节点在同一笔存盘里拼出整档写进发件箱。"""

import asyncio
from itertools import count

from test_db_service import STORAGE_ID, running_db
from xuanming.data import ConfigTables, PlayerRowCodec
from xuanming.nodes.scene import SceneNode
from xuanming.nodes.scene_audit_snapshot import SNAPSHOT_LOGIN, SNAPSHOT_LOGOUT, SceneAuditSnapshots
from xuanming.protocol import Protocol


def test_only_session_boundaries_are_snapshotted():
    async def exercise():
        async with running_db() as env:
            protocol, ids, epochs = env.protocol, count(700), count(2)
            issuer_down = False

            async def allocate():
                if issuer_down:
                    raise OSError("issuer unreachable")
                return next(ids)

            scene = SceneNode(
                protocol, protocol.message("NodeInfo", node_id=8, node_uuid="audit-scene", zone_id=3),
                env.ps, PlayerRowCodec(protocol), lambda *_: None,
            )
            scene.tables = ConfigTables()
            scene.audit_snapshots = SceneAuditSnapshots(protocol, 3, allocate)
            scene.create(protocol.message("CreateSceneRequest", scene_id=1, config_id=1))
            env.store.seed_player(STORAGE_ID, 1001, released=1)

            async def enter(enter_gs_type):
                await scene.enter(protocol.message(
                    "PlayerEnterGameNodeRequest", player_id=1001, session_id=1101, scene_id=1, owner_revision=1,
                    login_generation=1, owner_epoch=next(epochs), enter_gs_type=enter_gs_type,
                ), "gate")
                await asyncio.gather(*scene._actor_tasks)

            def taken():
                rows = [row for row in env.store.get_audit_rows(STORAGE_ID, 1001) if row.kind == 2]
                return [protocol.parse("PlayerSnapshotEntry", row.payload) for row in rows]

            # 登录进场拍一份：整档、大小由存档节点按提交后的行填。
            await enter(1)
            (login,) = taken()
            assert (login.snapshot_id, login.trigger, login.zone_id, login.schema_version) == (700, SNAPSHOT_LOGIN, 3, "v1")
            assert protocol.parse("player_database", login.player_database_blob).player_id == 1001 and login.total_bytes

            # 换到别的节点接着玩、再以「非登录」进场：同一段会话，两头都不拍。
            await scene.release(protocol.message("scene_node.ReleasePlayerRequest", player_id=1001, session_ended=False))
            assert 1001 not in scene.locations
            await enter(0)
            assert len(taken()) == 1

            # 会话真的结束：随带释放的最终存盘拍一份。
            player = scene.locations[1001].players[1001]
            data = scene.rows.assemble(player.snapshot)
            data.level_component.level = 33
            await scene.commit_player_data(player, data)
            await scene.lease_expired(1001, 1101, "gate", 1)
            assert 1001 not in scene.locations
            _, logout = taken()
            assert (logout.snapshot_id, logout.trigger) == (701, SNAPSHOT_LOGOUT)
            assert protocol.parse("player_database", logout.player_database_blob).level_component.level == 33

            # 领不到号只少一份证据，进场、存盘、离场照旧。
            issuer_down = True
            await enter(1)
            assert 1001 in scene.locations
            await scene.lease_expired(1001, 1101, "gate", 1)
            assert 1001 not in scene.locations and len(taken()) == 2

    asyncio.run(exercise())


def test_switches_and_sampling_are_stable_per_player():
    async def exercise():
        protocol = Protocol()

        async def allocate():
            return 1

        off = SceneAuditSnapshots(protocol, 1, allocate, login=False)
        assert not await off.request(5, SNAPSHOT_LOGIN) and await off.request(5, SNAPSHOT_LOGOUT)
        assert not await SceneAuditSnapshots(protocol, 1, allocate, sample_per_mille=0).request(5, SNAPSHOT_LOGIN)
        half = SceneAuditSnapshots(protocol, 1, allocate, sample_per_mille=500)
        login = [bool(await half.request(player_id, SNAPSHOT_LOGIN)) for player_id in range(1, 401)]
        logout = [bool(await half.request(player_id, SNAPSHOT_LOGOUT)) for player_id in range(1, 401)]
        assert login == logout and 120 < sum(login) < 280

    asyncio.run(exercise())
