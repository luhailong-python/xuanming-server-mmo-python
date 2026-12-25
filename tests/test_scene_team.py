import asyncio
from math import dist, hypot
from types import SimpleNamespace

from xuanming.data import ConfigTables, PlayerRowCodec, SqlitePlayerStore
from xuanming.nodes.scene import SceneNode
from xuanming.nodes.scene_buffs import ACTOR_COMBAT, SceneBuffs
from xuanming.nodes.scene_team import SceneTeam, _AWAIT_LEADER_FRAMES, _LEADER_GONE, _Membership
from xuanming.protocol import Protocol


def test_follow_respects_native_membership_and_scene_fences(tmp_path):
    async def exercise():
        protocol = Protocol()
        messages = []
        scene = SceneNode(
            protocol, protocol.message("NodeInfo", node_id=5, zone_id=1, node_uuid="test"),
            SqlitePlayerStore(tmp_path / "team.sqlite"), PlayerRowCodec(protocol),
            lambda player, content: messages.append((player.player_id, content)),
        )
        for scene_id in (1, 2):
            scene.create(protocol.message("CreateSceneRequest", scene_id=scene_id, config_id=1))
        roles = {}
        for player_id in (1, 2):
            await scene.enter(protocol.message(
                "PlayerEnterGameNodeRequest", scene_id=1, session_id=player_id, player_id=player_id,
                owner_revision=1, login_generation=1,
            ), "gate")
            roles[player_id] = scene.locations[player_id].players[player_id]
        leader, follower = roles.values()
        replies = {
            i: protocol.message("teampb.ReadTeamMembershipResponse", team_id=20, membership_epoch=5, version=9,
                                record={"team_id": 20, "leader_id": 1,
                                        "members": [{"player_id": n, "join_seq": n} for n in roles]})
            for i in roles
        }
        locations = [protocol.message("storage.PlayerLocation", scene_id=1, zone_id=1, node_id="5")]
        requested = []
        location_started, location_release = asyncio.Event(), asyncio.Event()
        location_release.set()

        async def read_membership(player):
            return replies[player.player_id]

        async def read_location(player_id, leader_id):
            assert (player_id, leader_id) == (2, 1)
            location_started.set()
            await location_release.wait()
            return locations[0]

        team = SceneTeam(scene, SimpleNamespace(
            read_team_membership=read_membership, team_leader_location=read_location,
            follow_scene=lambda player, scene_id: requested.append((player.player_id, scene_id)),
        ))
        scene.team = team

        async def drain():
            while team._tasks:
                await asyncio.gather(*tuple(team._tasks.values()))

        def refresh(player):
            player.admission = SimpleNamespace(identity=protocol.message("Empty"))
            team.entered(player)

        def states():
            notify = protocol.message_ids["SceneMovementClientPlayerNotifyTeamFollowState"]
            return [protocol.parse("TeamFollowStateS2C", msg.serialized_message) for player, msg in messages
                    if player == 2 and msg.message_id == notify]

        try:
            world = scene.locations[1]
            refresh(leader)
            refresh(follower)
            await drain()
            assert not team.driven(2)
            # 「战斗」中不能加入跟随:声明了也不接上,离得远也不瞬移到队长脚下;离开「战斗」后再声明就接上。
            scene.buffs = SceneBuffs(protocol, ConfigTables().tables)
            spawn = follower.transform.position
            away = (spawn[0] + 30., *spawn[1:])
            scene._move_position(world, follower, away)
            scene.buffs.set_action_state(follower, ACTOR_COMBAT)
            team.follow(world, follower, None, protocol.message("TeamFollowC2S", follow=True))
            await drain()
            assert not team.driven(2) and follower.transform.position == away
            scene.buffs.set_action_state(follower, ACTOR_COMBAT, False)
            scene._move_position(world, follower, spawn)
            team.follow(world, follower, None, protocol.message("TeamFollowC2S", follow=True))
            await drain()
            assert team.driven(2) and states()[-1].slot == 1
            x, y, z = leader.transform.position
            scene._move_position(world, leader, (x + 3.6, y, z))
            team.tick(0.2)
            assert abs(follower.transform.position[0] - (x + 0.6)) < 0.0001
            assert follower.motion.velocity[0] > 0
            replies[2] = protocol.message("teampb.ReadTeamMembershipResponse", membership_epoch=6)
            team.hint(2)
            await drain()
            assert not team.driven(2) and states()[-1].reason == 2
            replies[2] = replies[1]
            team.hint(2)
            await drain()
            assert team.membership[2].stamp == (6, 0) and not team.driven(2)

            replies[2] = protocol.message("teampb.ReadTeamMembershipResponse", team_id=20, membership_epoch=7,
                                          version=10, record=replies[1].record)
            locations[0].scene_id = 2
            locations[0].node_id = "6"
            team.hint(2)
            await drain()
            assert requested == [(2, 2)]
            requested.clear()
            locations[0].node_id = "5"
            location_started.clear()
            location_release.clear()
            team.hint(2)
            await location_started.wait()
            follower.admission.identity = None
            location_release.set()
            await drain()
            assert not requested
            refresh(follower)
            await drain()
            assert requested == [(2, 2)]
        finally:
            for player in roles.values():
                player.admission = None
            await team.close()
            await scene.close()

    asyncio.run(exercise())


def test_follower_walks_within_the_regroup_distance_and_teleports_beyond_it(tmp_path):
    async def exercise():
        protocol = Protocol()
        scene = SceneNode(protocol, protocol.message("NodeInfo", node_id=5, zone_id=1, node_uuid="test"),
                          SqlitePlayerStore(tmp_path / "regroup.sqlite"), PlayerRowCodec(protocol), lambda *_: None)
        scene.create(protocol.message("CreateSceneRequest", scene_id=1, config_id=1))
        for player_id in (1, 2):
            await scene.enter(protocol.message("PlayerEnterGameNodeRequest", scene_id=1, session_id=player_id,
                                               player_id=player_id, owner_revision=1, login_generation=1), "gate")
        world = scene.worlds[1]
        leader, follower = world.players[1], world.players[2]
        x, y, z = leader.transform.position
        team = scene.team = SceneTeam(scene, None)
        try:
            # 离队长多远、路先往旁边绕多远、是不是走过去。后两条的路长约 40 米和 52 米，上限 48 米。
            for distance, detour, walks in ((24., 0., True), (24.5, 0., False), (10., 19., True), (10., 25., False)):
                start = (x - distance, y, z)
                world.nav = SimpleNamespace(mask=None, find_path=lambda a, b: (a, (a[0], a[1] + detour, a[2]), b))
                scene._move_position(world, follower, start)
                team._attach(world, follower, leader, _Membership(20, (1, 1), 1, 2),
                             team._near(world, follower, leader))
                assert team.driven(2)
                assert (follower.transform.position == start) is walks
                team.follow(world, follower, None, protocol.message("TeamFollowC2S", follow=False))
                assert not team.driven(2)
        finally:
            await team.close()
            await scene.close()

    asyncio.run(exercise())


def test_team_formation_reaches_the_scene_and_switches_while_walking(tmp_path):
    async def exercise():
        protocol = Protocol()
        scene = SceneNode(protocol, protocol.message("NodeInfo", node_id=5, zone_id=1, node_uuid="test"),
                          SqlitePlayerStore(tmp_path / "formation.sqlite"), PlayerRowCodec(protocol), lambda *_: None)
        scene.create(protocol.message("CreateSceneRequest", scene_id=1, config_id=1))
        for player_id in (1, 2, 3):
            await scene.enter(protocol.message("PlayerEnterGameNodeRequest", scene_id=1, session_id=player_id,
                                               player_id=player_id, owner_revision=1, login_generation=1), "gate")
        world = scene.worlds[1]
        leader, second, third = players = [world.players[i] for i in (1, 2, 3)]
        x, y, z = leader.transform.position
        reply = protocol.message("teampb.ReadTeamMembershipResponse", team_id=20, membership_epoch=1, version=1,
                                 record={"team_id": 20, "leader_id": 1, "follow_formation": 1,
                                         "members": [{"player_id": n, "join_seq": n} for n in (1, 2, 3)]})

        async def read_membership(_player):
            return reply

        async def leader_location(_player_id, _leader_id):
            return protocol.message("storage.PlayerLocation", scene_id=1, zone_id=1, node_id="5")

        team = scene.team = SceneTeam(scene, SimpleNamespace(
            read_team_membership=read_membership, team_leader_location=leader_location))

        async def drain():
            while team._tasks:
                await asyncio.gather(*tuple(team._tasks.values()))

        async def join(player):
            team.follow(world, player, None, protocol.message("TeamFollowC2S", follow=True))
            await drain()

        def lead_to(distance):
            scene._move_position(world, leader, (x + distance, y, z))
            team.tick(.2)

        def offset(player):
            return tuple(round(a - b, 6) for a, b in zip(player.transform.position, (x, y, z)))

        def straight_only(start, end):
            """只许横着或竖着走，斜着走不通。"""
            return min(abs(a - b) for a, b in zip(start[:2], end[:2])) < 1e-9, end

        try:
            for player in players:
                player.admission = SimpleNamespace(identity=protocol.message("Empty"))
            team.entered(leader)
            await drain()
            await join(second)
            # 雁行两翼：走不到翼位时退回队长走过的路上，不脱队；走得到了就站过去。
            world.nav = SimpleNamespace(mask=object(), validate_move=straight_only)
            lead_to(3.6)
            assert team.driven(2) and offset(second) == (.6, 0, 0)
            world.nav = None
            lead_to(4)
            assert offset(second) == (1, 2, 0)
            # 离得远的人加入，直接放进自己的翼位，下一步不用再挪。
            scene._move_position(world, third, (x + 40, y, z))
            await join(third)
            assert offset(third) == (1, -2, 0)
            lead_to(4)
            assert offset(third) == (1, -2, 0) and third.motion.velocity == (0, 0, 0)

            # 队长走着切成五行聚阵，组队服提醒之后下一步就开始变。
            reply.version, reply.record.follow_formation = 2, 2
            team.hint(1)
            await drain()
            lead_to(5)
            assert offset(second) == (2.45, 2.4, 0) and offset(third) == (2.45, -2.4, 0)
            assert tuple(round(v, 6) for v in second.motion.velocity) == (7.25, 2, 0)

            # 队长一步跳出 4 米以上会重建队形，阵型照旧。
            for _ in range(9):
                lead_to(15)
            assert [round(dist(player.transform.position, leader.transform.position), 4)
                    for player in (second, third)] == [round(hypot(2.55, 2.4), 4)] * 2
        finally:
            for player in players:
                player.admission = None
            await team.close()
            await scene.close()

    asyncio.run(exercise())


def test_member_stopped_by_a_formation_rebuild_still_announces_the_stop(tmp_path):
    async def exercise():
        protocol = Protocol()
        sent = []
        scene = SceneNode(protocol, protocol.message("NodeInfo", node_id=5, zone_id=1, node_uuid="test"),
                          SqlitePlayerStore(tmp_path / "rebuild.sqlite"), PlayerRowCodec(protocol),
                          lambda player, content: sent.append((player.player_id, content)))
        scene.create(protocol.message("CreateSceneRequest", scene_id=1, config_id=1))
        for player_id in (1, 2):
            await scene.enter(protocol.message("PlayerEnterGameNodeRequest", scene_id=1, session_id=player_id,
                                               player_id=player_id, owner_revision=1, login_generation=1), "gate")
        world = scene.worlds[1]
        leader, follower = world.players[1], world.players[2]
        x, y, z = leader.transform.position
        team = scene.team = SceneTeam(scene, None)
        move_id = protocol.message_ids["SceneMovementClientPlayerNotifyActorMove"]

        def lead_to(distance):
            scene._move_position(world, leader, (x + distance, y, z))
            team.tick(.2)

        def seen_by_leader():
            """队长依次收到的移动广播里，队员是在走（1）还是停了（0）。"""
            return [protocol.parse("ActorMoveS2C", content.serialized_message).move_state
                    for player_id, content in sent if player_id == 1 and content.message_id == move_id]

        try:
            # 队员正走着，队长一步跳开，队形重建：跳回他身边，他不用再走；跳到远处，瞬移又被导航拒绝，他就脱队。
            unreachable = SimpleNamespace(mask=object(), snap=lambda _: None)
            for distance, nav, driven in ((-1.5, None, True), (30., unreachable, False)):
                world.nav = None
                for player in (leader, follower):
                    scene._move_position(world, player, (x, y, z))
                team._attach(world, follower, leader, _Membership(20, (1, 1), 1, 2), True)
                sent.clear()
                lead_to(3.9)
                assert seen_by_leader() == [1]
                world.nav = nav
                lead_to(distance)
                team.tick(.2)
                assert team.driven(2) is driven and seen_by_leader() == [1, 0]
                team.follow(world, follower, None, protocol.message("TeamFollowC2S", follow=False))
        finally:
            await team.close()
            await scene.close()

    asyncio.run(exercise())


def test_follow_rechecks_after_leader_handoff_settles(tmp_path):
    async def exercise():
        protocol = Protocol()
        scene = SceneNode(
            protocol, protocol.message("NodeInfo", node_id=5, zone_id=1, node_uuid="test"),
            SqlitePlayerStore(tmp_path / "await-team.sqlite"), PlayerRowCodec(protocol), lambda *args: None,
        )
        scene.create(protocol.message("CreateSceneRequest", scene_id=1, config_id=1))
        for player_id in (1, 2):
            await scene.enter(protocol.message(
                "PlayerEnterGameNodeRequest", scene_id=1, session_id=player_id, player_id=player_id,
                owner_revision=1, login_generation=1,
            ), "gate")
        world = scene.worlds[1]
        leader, follower = world.players[1], world.players[2]
        frozen = set()
        scene.travel = SimpleNamespace(frozen=lambda player_id: player_id in frozen)
        team = scene.team = SceneTeam(scene, None)
        refreshed = []
        team.refresh = lambda player, **kwargs: refreshed.append(player.player_id)

        def attach():
            team.intents.add(2)
            team._attach(world, follower, leader, _Membership(20, (1, 1), 1, 2), True)
            assert team.driven(2)

        try:
            attach()
            frozen.add(1)
            team.tick(.05)
            assert not team.driven(2) and 2 in team._await_leader and not refreshed
            frozen.clear()
            team.tick(.05)
            assert refreshed == [2] and 2 not in team._await_leader

            attach()
            frozen.add(1)
            team.tick(.05)
            team.follow(world, follower, None, protocol.message("TeamFollowC2S", follow=False))
            frozen.clear()
            team.tick(.05)
            assert refreshed == [2] and not team._await_leader

            attach()
            frozen.add(1)
            scene.current_frame = 0xfffffff0
            team.tick(.05)
            scene.current_frame = (scene.current_frame + _AWAIT_LEADER_FRAMES) & 0xffffffff
            team.tick(.05)
            assert refreshed == [2] and not team._await_leader

            frozen.clear()
            attach()
            team._dissolve(1, _LEADER_GONE)
            world.players.pop(1)
            scene.locations.pop(1)
            team.tick(.05)
            assert refreshed == [2, 2] and not team._await_leader
        finally:
            # The last scenario removes the leader directly to simulate completed exit.
            world.players[1] = leader
            scene.locations[1] = world
            scene.travel = None
            await team.close()
            await scene.close()

    asyncio.run(exercise())


def test_offline_hosted_follower_periodically_rechecks_team(tmp_path):
    async def exercise():
        protocol = Protocol()
        scene = SceneNode(protocol, protocol.message("NodeInfo", node_id=5, zone_id=1, node_uuid="test"),
                          SqlitePlayerStore(tmp_path / "hosted-team.sqlite"), PlayerRowCodec(protocol), lambda *_: None)
        scene.create(protocol.message("CreateSceneRequest", scene_id=1, config_id=1))
        await scene.enter(protocol.message("PlayerEnterGameNodeRequest", scene_id=1, session_id=1 << 17 | 2,
                                           player_id=2, owner_revision=1, login_generation=1), "gate")
        player = scene.worlds[1].players[2]
        clock = [103]
        scene.connection_holds.unix_clock = lambda: clock[0]

        async def read_pass(_):
            return b"200"

        scene.connection_holds.read_pass = read_pass
        team = scene.team = SceneTeam(scene, None)
        refreshed = []
        team.refresh = lambda actor, **kwargs: refreshed.append(actor.player_id)
        try:
            await scene._connection_lost(scene.worlds[1], player)
            await asyncio.gather(*tuple(scene.connection_holds._probes))
            assert refreshed == [2] and 2 in team.intents  # 成员关系还没读回来，也先挂上跟随意图
            refreshed.clear()
            team.membership[2] = _Membership(20, (1, 1), 1, 2)
            team.tick(.05)
            team.tick(.05)
            assert refreshed == [2]
            clock[0] = 118
            team.tick(.05)
            assert refreshed == [2, 2]
            clock[0] = 208
            team.tick(.05)
            assert refreshed == [2, 2]
            clock[0] = 133
            for view in (_Membership(0, (2, 1), 0, 0), _Membership(20, (3, 1), 2, 2)):  # 不在队伍里、自己是队长
                team.membership[2], team._last_hosted_recheck_second = view, None
                team.tick(.05)
            assert refreshed == [2, 2]
            team.intents.clear()
            team.membership[2] = _Membership(0, (4, 1), 0, 0)
            team.hosting(player)
            assert not team.intents and refreshed == [2, 2]
        finally:
            await team.close()
            await scene.close()

    asyncio.run(exercise())


def test_membership_reads_retry_forever_then_reconcile_without_following(tmp_path):
    async def exercise():
        protocol = Protocol()
        scene = SceneNode(protocol, protocol.message("NodeInfo", node_id=5, zone_id=1, node_uuid="test"),
                          SqlitePlayerStore(tmp_path / "reads.sqlite"), PlayerRowCodec(protocol), lambda *_: None)
        scene.create(protocol.message("CreateSceneRequest", scene_id=1, config_id=1))
        await scene.enter(protocol.message("PlayerEnterGameNodeRequest", scene_id=1, session_id=2, player_id=2,
                                           owner_revision=1, login_generation=1), "gate")
        player = scene.worlds[1].players[2]
        player.admission = SimpleNamespace(identity=protocol.message("Empty"))
        reply, followed = OSError("team authority down"), []

        async def read_membership(_player):
            if isinstance(reply, Exception):
                raise reply
            return reply

        async def leader_location(player_id, leader_id):
            followed.append((player_id, leader_id))

        def membership(epoch, team_id=20, version=1):
            return protocol.message(
                "teampb.ReadTeamMembershipResponse", team_id=team_id, membership_epoch=epoch, version=version,
                record={"team_id": team_id, "leader_id": 1, "members": [{"player_id": n, "join_seq": n} for n in (1, 2)]}
                if team_id else {})

        team = scene.team = SceneTeam(scene, SimpleNamespace(
            read_team_membership=read_membership, team_leader_location=leader_location))
        loop = asyncio.get_running_loop()

        async def read_due():
            """把排着的那次读提前到现在，返回之后排的下一次还要等几秒。"""
            schedule = team._reads[2]
            schedule.timer.cancel()
            team._read_again(2)
            await team._tasks[2]
            return round(schedule.timer.when() - loop.time())

        try:
            team.entered(player)
            await team._tasks[2]
            schedule = team._reads[2]
            assert schedule.failures == 1 and round(schedule.timer.when() - loop.time()) == 1
            team.hint(2)  # 重试已经排着，期间别的读没读成不另排
            await team._tasks[2]
            assert schedule.failures == 1
            assert [await read_due() for _ in range(7)] == [2, 4, 8, 16, 30, 30, 30]
            assert 2 not in team.membership and not followed

            reply = membership(5)
            assert await read_due() == 300 + 2  # 读成：补做欠下的跟随，排下一次对账
            assert schedule.failures == 0 and team.team_id(2) == 20 and followed == [(2, 1)]
            reply = membership(6, version=2)
            assert await read_due() == 302 and followed == [(2, 1)]  # 对账只对账，不去跟随
            reply = membership(5, team_id=0)
            assert await read_due() == 1 and team.team_id(2) == 20  # 比已应用的旧：不用，再读
            reply = membership(7, team_id=0)
            assert await read_due() == 302 and team.team_id(2) == 0

            timer = schedule.timer
            await scene._remove(scene.worlds[1], player)
            assert timer.cancelled() and not team._reads
        finally:
            player.admission = None
            await team.close()
            await scene.close()

    asyncio.run(exercise())
