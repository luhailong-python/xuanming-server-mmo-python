import asyncio

from xuanming.data import PlayerRowCodec, SqlitePlayerStore
from xuanming.nodes.scene import ZERO, SceneNode
from xuanming.nodes.scene_aoi import (
    FollowGrant,
    FollowKind,
    FollowSource,
    Policy,
    Priority,
    SceneAoi,
    VisibilityChange,
    effective_capacity,
    hex_at,
    net_changes,
    priority_weight,
)
from xuanming.protocol import Protocol


def test_native_weights_capacity_and_flat_hex():
    assert [priority_weight(p) for p in Priority] == [0, 1, 2, 3, 4, 255, 5]
    assert [priority_weight(p, Policy.DUNGEON) for p in Priority] == [0, 2, 3, 1, 4, 255, 5]
    assert [priority_weight(p, Policy.PVP_ARENA) for p in Priority] == [0, 2, 4, 1, 3, 255, 5]
    assert effective_capacity() == 100
    assert effective_capacity(0) == 20 and effective_capacity(201) == 200
    assert effective_capacity(180, .5) == 110 and effective_capacity(200, 1.) == 20
    assert hex_at((0., 0., 0.)) == (0, 0)
    assert hex_at((75., 43.3, 99.)) == (1, 0)
    assert hex_at((-75., -43.3, -99.)) == (-1, 0)
    assert hex_at((0., 86.6, 0.)) == (0, 1)


def test_spatial_visibility_is_directed_and_uses_3d_radius_at_admission():
    aoi = SceneAoi()
    assert not aoi.enter(10, (0., 0., 0.), radius=5.)
    assert aoi.enter(20, (0., 0., 50.)) == (VisibilityChange(20, 10, True),)
    assert aoi.visible_targets(10) == ()
    assert aoi.visible_targets(20) == (10,)
    assert aoi.visible_watchers(10) == (20,) and aoi.visible_watchers(20) == ()
    assert not aoi.enter(30, (0., 0., 101.))
    assert aoi.leave(10) == (VisibilityChange(20, 10, False),)
    assert not aoi.leave(10) and aoi.visible_targets(20) == ()


def test_leave_radius_hysteresis_and_teleport_rebuild():
    aoi = SceneAoi()
    aoi.enter(1, (0., 0., 0.))
    pair = (VisibilityChange(1, 2, True), VisibilityChange(2, 1, True))
    lost = (VisibilityChange(1, 2, False), VisibilityChange(2, 1, False))
    assert aoi.enter(2, (49., 0., 0.)) == pair
    # 在 50 米边界来回走，一直走到 100 米（含），都不创建也不移除。
    for x in (51., 49., 51., 49., 75., 100.):
        assert not aoi.move(2, (x, 0., 0.))
        assert aoi.sees(1, 2) and aoi.sees(2, 1)
    assert aoi.nearby(1) == set()
    assert aoi.move(2, (100.5, 0., 0.)) == lost
    # 走出去以后，要回到 50 米（含）才重新看见。
    for x in (99., 51.):
        assert not aoi.move(2, (x, 0., 0.))
    assert aoi.move(2, (50., 0., 0.)) == pair
    # 瞬移不等 100 米：旧位置的人立刻看不见，新位置首次入格立即判，在移动也一样。
    assert aoi.reset(2, (49., 0., 0.)) == lost
    assert not aoi.ready(2) and aoi.nearby(1) == set()
    assert aoi.move(2, (49., 0., 0.), moving=True) == pair
    assert aoi.ready(2) and aoi.nearby(1) == {2}
    assert not net_changes(pair + lost)


def test_approach_inside_one_cell_becomes_visible_to_both_sides():
    aoi = SceneAoi()
    here, far, near = (-30., 0., 0.), (30., 0., 0.), (20., 0., 0.)
    assert hex_at(here) == hex_at(far) == hex_at(near)
    aoi.enter(1, here)
    assert not aoi.enter(2, far)
    # 1 一直站着，自己不会来判，靠走近的 2 替它判。
    assert aoi.move(2, near) == (VisibilityChange(1, 2, True), VisibilityChange(2, 1, True))


def test_moving_actor_is_reevaluated_per_metre_and_once_it_stops():
    aoi = SceneAoi()
    aoi.enter(1, (0., 0., 0.))
    # 都是走 0.75 米进到 50 米以内，先不判。2 再走半米，满 1 米；3 就地停下，位置没再变，也要补判。
    for entity, side, last, moving in ((2, 1., 49.25, True), (3, -1., 49.75, False)):
        assert not aoi.enter(entity, (50.5 * side, 0., 0.))
        assert not aoi.move(entity, (49.75 * side, 0., 0.), moving=True)
        assert aoi.move(entity, (last * side, 0., 0.), moving=moving) == (
            VisibilityChange(1, entity, True), VisibilityChange(entity, 1, True),
        )


def test_team_change_reaches_visible_actors_outside_the_seven_cells():
    aoi = SceneAoi()
    aoi.enter(1, (40., 0., 0.), desired_capacity=20, team_id=9)
    for entity in range(2, 22):
        aoi.enter(entity, (80., 0., 0.))
    assert not aoi.move(21, (120., 0., 0.)) and aoi.sees(1, 21)
    q, r = hex_at((120., 0., 0.))
    assert hex_at((40., 0., 0.)) == (0, 0) and max(abs(q), abs(r), abs(q + r)) > 1
    # 满表时新队友挤掉一个普通人：21 已是队友，轮不到它。
    aoi.set_team(21, 9)
    aoi.enter(22, (40., 0., 0.), team_id=9)
    assert aoi.sees(1, 21) and not aoi.sees(1, 20)
    aoi.set_team(21, 0)
    aoi.enter(23, (40., 0., 0.), team_id=9)
    assert not aoi.sees(1, 21) and aoi.sees(1, 22) and aoi.sees(1, 23)


def test_spatial_eviction_is_strict_weight_and_team_upgrade_is_directed():
    aoi = SceneAoi()
    origin = (0., 0., 0.)
    aoi.enter(1, origin, desired_capacity=20, team_id=9)
    for entity in range(2, 22):
        aoi.enter(entity, origin)
    assert aoi.visible_targets(1) == tuple(range(2, 22))
    aoi.enter(22, origin)
    assert not aoi.sees(1, 22) and aoi.sees(22, 1)
    aoi.set_team(21, 9)
    changes = aoi.enter(23, origin, team_id=9)
    assert VisibilityChange(1, 20, False) in changes and VisibilityChange(1, 23, True) in changes
    assert aoi.sees(1, 21) and not aoi.sees(1, 20)
    aoi.set_team(20, 9)
    assert not aoi.sees(1, 20)
    aoi.leave(23)
    assert not aoi.sees(1, 20) and not aoi.sees(1, 22)
    assert len(aoi.visible_targets(1)) == 19
    # 空出来的名额在下一次扫描补上，谁都不用走动；补满以后不再重复。
    assert aoi.move(1, origin) == (VisibilityChange(1, 20, True),)
    assert not aoi.move(1, origin)


def test_explicit_sources_merge_restore_in_order_and_survive_spatial_reset():
    aoi = SceneAoi()
    aoi.enter(1, (0., 0., 0.), desired_capacity=20)
    source = FollowSource(FollowKind.SKILL, 10)
    for entity in range(2, 24):
        aoi.enter(entity, (100. + 60 * entity, 0., 0.))
    for entity in range(2, 23):
        aoi.follow(1, entity, FollowGrant(source))
    assert aoi.visible_targets(1) == tuple(range(2, 22))
    assert aoi.follow(1, 23, FollowGrant(source, Priority.PINNED)) == (
        VisibilityChange(1, 21, False), VisibilityChange(1, 23, True),
    )
    assert not aoi.sees(1, 21) and not aoi.sees(1, 22)
    assert aoi.unfollow(1, 23, source) == (VisibilityChange(1, 23, False), VisibilityChange(1, 21, True))
    assert aoi.leave(21) == (VisibilityChange(1, 21, False), VisibilityChange(1, 22, True))
    assert not aoi.reset(2, (0., 0., 0.))
    assert VisibilityChange(2, 1, True) in aoi.move(2, (0., 0., 0.))
    assert aoi.reset(2, (200., 0., 0.)) == (VisibilityChange(2, 1, False),)
    assert aoi.sees(1, 2)


def test_stealth_revokes_only_non_detecting_watchers_and_reconciles_sources():
    aoi = SceneAoi()
    origin = (0., 0., 0.)
    for entity in (1, 2, 3):
        aoi.enter(entity, origin)
    team = FollowSource(FollowKind.TEAM, 8)
    scan = FollowSource(FollowKind.SKILL, 8)
    assert not aoi.follow(1, 3, FollowGrant(team, Priority.TEAMMATE))
    assert not aoi.follow(1, 3, FollowGrant(scan, Priority.PINNED, True))
    assert aoi.set_stealth(3, True) == (VisibilityChange(2, 3, False),)
    assert aoi.visible_watchers(3) == (1,)
    assert aoi.unfollow(1, 3, scan) == (VisibilityChange(1, 3, False),)
    assert aoi.visible_watchers(3) == ()
    assert aoi.set_stealth(3, False) == (VisibilityChange(1, 3, True), VisibilityChange(2, 3, True))
    assert not aoi.unfollow(1, 3, team) and aoi.sees(1, 3)
    assert not aoi.follow(3, 3, FollowGrant(scan))
    assert not aoi.follow(3, 999, FollowGrant(scan))


def test_scene_tick_settles_visibility_after_teleport_and_after_a_freeze_clears_velocity(tmp_path):
    async def exercise():
        p, sent = Protocol(), []
        scene = SceneNode(p, p.message("NodeInfo", node_id=5, zone_id=1, node_uuid="aoi-stop"),
                          SqlitePlayerStore(tmp_path / "aoi-stop.sqlite"), PlayerRowCodec(p),
                          lambda player, content: sent.append((player.player_id, content.message_id)))
        scene.create(p.message("CreateSceneRequest", scene_id=1, config_id=1))
        for player_id in (1, 2):
            await scene.enter(p.message("PlayerEnterGameNodeRequest", player_id=player_id, session_id=player_id,
                                        owner_revision=1, login_generation=1, scene_id=1), "gate")
        world = scene.worlds[1]
        walker, observer = world.players[1], world.players[2]
        x, y, z = observer.transform.position

        def watching(actor):
            return tuple(scene.watchers(world, actor))

        try:
            assert watching(walker) == (observer,)
            assert scene.teleport(world, walker, (x + 50.5, y, z), ZERO, reason=5)
            assert watching(walker) == () and not world.aoi.ready(walker.entity)
            await scene.tick(.05)
            assert watching(walker) == () and world.aoi.ready(walker.entity)
            # 走进 50 米，但移动中不满 1 米，先攒着。
            scene.set_velocity(walker, (-1., 0., 0.))
            scene._move_position(world, walker, (x + 49.75, y, z))
            assert watching(walker) == ()
            # 进战斗、换场景时直接清速度，位置不再变：下一步也要互相看见。
            walker.motion.velocity = ZERO
            sent.clear()
            await scene.tick(.05)
            assert watching(walker) == (observer,) and watching(observer) == (walker,)
            created = p.message_ids["SceneSceneClientPlayerNotifyActorListCreate"]
            assert [player for player, message in sent if message == created] == [1, 2]
        finally:
            await scene.close()

    asyncio.run(exercise())
