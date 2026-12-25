from math import ceil, cos, hypot, radians, sin

import pytest

from xuanming.nodes.team_follow_formation import (
    SPACING,
    FeedResult,
    TeamFollowBroadcastState,
    TeamFollowFormation,
    TeamFollowMember,
    TeamFollowStyle,
    TeamFollowTrail,
    horizontal_distance,
    should_broadcast,
)


def _point(x, y=0.0, z=0.0):
    return x, y, z


# 手算坐标的用例固定用 1.4，改生产间距时不用重算；生产间距由直走那条用例覆盖。
def _column(size, spacing=1.4):
    formation = TeamFollowFormation(_point(0), spacing)
    for i in range(1, 41):
        formation.tick(_point(i * 0.5), 0.05)
    for rank in reversed(range(size)):
        member = TeamFollowMember(100 + rank, rank + 1, formation.slot_odo(rank))
        assert formation.add(member)
    return formation


def _walk(formation, start, end):
    length = horizontal_distance(start, end)
    for i in range(1, ceil(length / 0.45 - 1e-9) + 1):
        t = min(1.0, 0.45 * i / length)
        point = tuple(a + (b - a) * t for a, b in zip(start, end))
        yield formation.tick(point, 0.05)


def _positions(formation):
    return [formation.trail.point_at(member.cursor_odo) for member in formation.members]


def test_straight_walk_keeps_every_member_at_the_production_spacing():
    formation = _column(4, SPACING)
    for steps in _walk(formation, _point(20), _point(29)):
        assert len(steps) == 4
        assert all(not step.placed and step.moved == pytest.approx(0.45) for step in steps)
    assert [point[0] for point in _positions(formation)] == pytest.approx([26, 23, 20, 17])


def test_followers_move_on_the_same_tick_and_take_the_leaders_corner():
    formation = _column(4)
    for steps in _walk(formation, _point(20), _point(20, 5.4)):
        assert [step.player_id for step in steps] == [100, 101, 102, 103]
        for step in steps:
            assert not step.placed and not step.suspended
            assert step.moved == pytest.approx(0.45)
            x, y, _ = step.position
            assert (y == 0 and x <= 20) or (x == 20 and y >= 0)
    for actual, expected in zip(_positions(formation), (
        _point(20, 4), _point(20, 2.6), _point(20, 1.2), _point(19.8),
    )):
        assert actual == pytest.approx(expected)
    assert all(step.moved == 0 for step in formation.tick(_point(20, 5.4), 0.05))


def test_short_rewinds_do_not_move_members_but_a_real_reversal_preserves_order():
    formation = _column(4)
    points = len(formation.trail)
    starting_positions = _positions(formation)
    for back in (1.0, 0.8) * 5:
        for start, end in ((_point(20), _point(20 - back)), (_point(20 - back), _point(20))):
            assert all(step.moved == pytest.approx(0) for steps in _walk(formation, start, end) for step in steps)
    assert _positions(formation) == starting_positions
    assert len(formation.trail) <= points + 3

    for steps in _walk(formation, _point(20), _point(10)):
        assert all(step.moved >= 0 and step.position[1] == 0 for step in steps)
    assert [point[0] for point in _positions(formation)] == pytest.approx([11.4, 12.8, 14.2, 15.6])


def test_trail_rewind_respects_navigation_and_the_leading_members_cursor():
    trail = TeamFollowTrail()
    assert trail.nearest_odo(_point(0), 1) is None
    assert trail.feed(_point(0)) is FeedResult.APPENDED
    assert trail.feed(_point(0.01, z=12)) is FeedResult.IGNORED
    for i in range(1, 5):
        assert trail.feed(_point(0.45 * i)) is FeedResult.APPENDED
    assert trail.feed(_point(1.35), 1.2) is FeedResult.REWOUND
    assert trail.feed(_point(0.9), 1.2) is FeedResult.REWOUND
    assert trail.point_at(1.2) == pytest.approx(_point(1.2))
    assert trail.head == _point(0.9) and trail.head_odo == pytest.approx(1.5)
    assert trail.nearest_odo(_point(1.1), 0.5) == pytest.approx(1.3)

    blocked = TeamFollowTrail(_point(0))
    blocked.feed(_point(0.45))
    blocked.feed(_point(0.9))
    shortcuts = []

    def cannot_walk(start, end):
        shortcuts.append((start, end))
        return False

    assert blocked.feed(_point(0.6), walkable=cannot_walk) is FeedResult.APPENDED
    assert len(shortcuts) == 1 and blocked.head_odo == pytest.approx(1.2)


def test_trail_prepend_and_prune_keep_interpolation_and_height():
    trail = TeamFollowTrail(_point(0))
    trail.feed(_point(2, z=4))
    trail.feed(_point(2, 2, 6))
    assert trail.point_at(1) == _point(1, z=2)
    assert trail.point_at(3) == _point(2, 1, 5)
    assert trail.point_at(100) == _point(2, 2, 6)
    assert trail.nearest_odo(_point(2.3, 1.5, 30), 0.5) == pytest.approx(3.5)
    assert trail.nearest_odo(_point(4, 4), 0.5) is None

    trail.trim_tail_to(1)
    assert trail.tail_odo == 1 and trail.tail == _point(1, z=2)
    trail.prepend_path((_point(1, -3, 2), _point(1, -1, 2), trail.tail))
    assert trail.tail_odo == -2 and trail.point_at(-1.5) == _point(1, -2.5, 2)
    trail.prune_before(3)
    assert trail.tail_odo == 2 and trail.point_at(3) == _point(2, 1, 5)


def test_ranked_newcomer_catches_up_and_removal_keeps_spatial_slots():
    formation = _column(2)
    rank = formation.rank_for(3, 105)
    assert rank == 2
    formation.trim_tail_for_newcomer(rank)
    assert formation.trail.tail == pytest.approx(_point(15.8))
    formation.trail.prepend_path((_point(16, 2), formation.trail.tail))
    assert formation.add(TeamFollowMember(105, 3, formation.trail.tail_odo))
    assert not formation.add(TeamFollowMember(105, 1))
    assert formation.rank_for(3, 104) == 2
    assert formation.rank_for(3, 106) == 3
    assert formation.add(TeamFollowMember(106, 3, formation.slot_odo(3)))
    assert not formation.add(TeamFollowMember(107, 4))
    assert formation.remove(106)
    for _ in range(10):
        steps = formation.tick(_point(20), 0.05)
        assert all(step.moved == 0 for step in steps[:2])
        assert 0 <= steps[2].moved <= 0.54 + 1e-9
    assert _positions(formation)[2] == pytest.approx(_point(15.8))
    assert formation.remove(100)
    for _ in range(4):
        assert all(step.moved <= 0.54 + 1e-9 for step in formation.tick(_point(20), 0.05))
    assert [point[0] for point in _positions(formation)] == pytest.approx([18.6, 17.2])


def test_suspended_follower_teleports_only_after_the_native_lag_threshold():
    formation = _column(2)
    formation.set_suspended(100, True)
    for steps in _walk(formation, _point(20), _point(44)):
        assert steps[0].suspended and not steps[0].placed
        assert not steps[1].suspended and not steps[1].placed
    member = formation.find(100)
    assert not member.needs_placement and member.cursor_odo == pytest.approx(18.6)
    assert formation.trail.tail_odo <= member.cursor_odo
    assert formation.tick(_point(44.1), 0.05)[0].suspended
    assert member.needs_placement
    assert formation.trail.length < 8

    formation.set_suspended(100, False)
    first, second = formation.tick(_point(44.1), 0.05)
    assert first.placed and first.moved == 0 and not first.suspended
    assert first.position == pytest.approx(_point(42.7))
    assert not second.placed and not member.needs_placement
    for i in range(1, 800):
        formation.tick(_point(44.1 + 0.45 * i), 0.05)
    assert len(formation.trail) <= 20 and 5.6 <= formation.trail.length < 8


def test_broadcast_throttle_matches_native_start_stop_turn_speed_and_interval():
    still = TeamFollowBroadcastState()
    east = TeamFollowBroadcastState(True, 10, 0)
    assert should_broadcast(still, east, 0) and should_broadcast(east, still, 0)
    assert not should_broadcast(still, still, 100)
    assert not should_broadcast(east, east, 4) and should_broadcast(east, east, 5)
    for angle, expected in ((10, False), (30, True)):
        now = TeamFollowBroadcastState(True, 10 * cos(radians(angle)), 10 * sin(radians(angle)))
        assert should_broadcast(east, now, 1) is expected
    assert not should_broadcast(east, TeamFollowBroadcastState(True, 11.5), 1)
    assert should_broadcast(east, TeamFollowBroadcastState(True, 11.501), 1)
    assert should_broadcast(TeamFollowBroadcastState(True), east, 1)


def _march(formation, start, ticks, walkable=None, step=0.25):
    """沿 X 轴一步一步走，返回每一步的结果；一步 0.1 秒，横移一步最多 1.08 米。"""
    return [formation.tick(_point(start + step * i), 0.1, walkable) for i in range(1, ticks + 1)]


def _spread(style):
    """四名队员从队长脚下出发，跟着走 15 米，按阵型站满。"""
    formation = TeamFollowFormation(_point(0), style=style)
    for rank in range(4):
        assert formation.add(TeamFollowMember(100 + rank, rank + 1))
    return formation, _march(formation, 0, 60)[-1]


def _assert_at(steps, *points):
    assert [axis for step in steps for axis in step.position] == pytest.approx(
        [axis for x, y in points for axis in _point(x, y)])


# 沿 +X 走时右手边是 -Y，所以负的横移落在 +Y 一侧。
@pytest.mark.parametrize("style, points", (
    (TeamFollowStyle.COLUMN, ((12, 0), (9, 0), (6, 0), (3, 0))),
    (TeamFollowStyle.ECHELON, ((12, 2), (12, -2), (9, 3.6), (9, -3.6))),
    (TeamFollowStyle.WUXING, ((12.45, 2.4), (12.45, -2.4), (9.9, 0), (7.35, 0))),
    (9, ((12, 0), (9, 0), (6, 0), (3, 0))),  # 不认识的取值按长蛇纵队走
))
def test_each_formation_style_stands_in_the_native_slots(style, points):
    _, steps = _spread(style)
    _assert_at(steps, *points)
    assert all(step.trail_position == (step.position[0], 0, 0) for step in steps)


def test_switching_style_while_walking_slides_members_into_their_new_slots():
    formation, _ = _spread(TeamFollowStyle.ECHELON)
    formation.style = TeamFollowStyle.WUXING
    marched = _march(formation, 15, 20)
    assert not any(step.placed for steps in marched for step in steps)
    assert [steps[2].position[1] for steps in marched[:4]] == pytest.approx([2.52, 1.44, 0.36, 0])
    _assert_at(marched[-1], (17.45, 2.4), (17.45, -2.4), (14.9, 0), (12.35, 0))


def test_side_members_fold_onto_the_leaders_path_in_a_narrow_corridor_and_spread_again():
    formation, _ = _spread(TeamFollowStyle.WUXING)
    marched = _march(formation, 15, 20, lambda start, end: abs(end[1]) <= 0.5)
    assert all(step.position == step.trail_position and step.moved > 0 for steps in marched for step in steps)
    _assert_at(marched[-1], (17.45, 0), (17.45, 0), (14.9, 0), (12.35, 0))
    # 全宽站不下、一半站得下时横移减半；路一宽就重新站开。
    half = _march(formation, 20, 3, lambda start, end: abs(end[1]) <= 1.9)
    assert [steps[0].position[1] for steps in half] == pytest.approx([1.08, 1.2, 1.2])
    assert [steps[0].position[1] for steps in _march(formation, 20.75, 2)] == pytest.approx([2.28, 2.4])


def test_members_walk_across_to_fill_a_gap_behind_a_standing_leader_and_then_stop():
    formation, _ = _spread(TeamFollowStyle.ECHELON)
    assert formation.remove(100)
    for _ in range(7):  # 后面的人各补前一位，左右都要换边
        steps = formation.tick(_point(15), 0.1)
        assert all(not step.placed and step.moved <= hypot(1.08, 1.08) + 1e-9 for step in steps)
    _assert_at(steps, (12, 2), (12, -2), (9, 3.6))
    assert all(step.moved == 0 for step in formation.tick(_point(15), 0.1))


def test_member_left_too_far_behind_is_placed_straight_into_the_side_slot():
    formation, _ = _spread(TeamFollowStyle.ECHELON)
    formation.set_suspended(100, True)
    _march(formation, 15, 100)
    formation.set_suspended(100, False)
    step = formation.tick(_point(40), 0.1)[0]
    assert step.placed and step.position == pytest.approx(_point(37, 2))
    assert formation.tick(_point(40), 0.1)[0].moved == 0


def test_leader_turning_back_on_the_same_path_swaps_sides_without_placing_anyone():
    formation, _ = _spread(TeamFollowStyle.ECHELON)
    for steps in _march(formation, 15, 48, step=-0.25):  # 折返的那一点前后重合，分不出左右，只能站在路中间
        assert not any(step.placed for step in steps)
    _assert_at(steps, (6, -2), (6, 2), (9, -3.6), (9, 3.6))
