"""按队长实际走过的轨迹推进队形。坐标、里程和速度均使用米制。

侧翼（雁行、五行）的槽位在路的左右两侧，方向取前后各半米的轨迹，所以拐弯时槽位一两步就甩到弯的另一侧。人不跟着甩：
从自己站的地方朝槽位走，每步实际挪动和沿路走同一个上限；槽位甩到了身后就原地等它过来；走不通就沿来时验过的直线退回路上，
路宽了再从路上走出去。
"""

from bisect import bisect_left, bisect_right
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from enum import IntEnum
from math import hypot, sqrt
from operator import attrgetter
from sys import float_info

FollowPoint = tuple[float, float, float]
WalkableCheck = Callable[[FollowPoint, FollowPoint], bool]

SPACING = 3.0  # 与 C++、Java 版相同；要改先过 scene_team.py 里归队距离那条 assert
MAX_MEMBERS = 4
CATCH_UP_SPEED = 10.8
MAX_LAG = 24.0
MAX_LEADER_JUMP = 4.0
TRAIL_MIN_STEP = 0.05
TRAIL_REWIND_RADIUS = 0.6
TRAIL_REWIND_MIN_GAIN = 0.05
TRAIL_REWIND_SEARCH_LENGTH = 4.0
TANGENT_HALF_WINDOW = 0.5  # 行进方向按前后各这么长（米）的一段轨迹来定
LATERAL_TOLERANCE = 1e-4  # 横移或挪动不到这么多（米）就当没有
BROADCAST_INTERVAL_FRAMES = 5
TURN_BROADCAST_COS = 0.94
SPEED_CHANGE_RATIO = 0.15

_NO_PROTECTION = -float_info.max
_ZERO = (0.0, 0.0, 0.0)


class TeamFollowStyle(IntEnum):
    """跑图阵型，取值与 proto 的 TeamFollowFormationStyle 相同。"""

    COLUMN = 0  # 长蛇纵队
    ECHELON = 1  # 雁行两翼
    WUXING = 2  # 五行聚阵


# 各阵型按名次排的槽位：落后队长几个间距、向右横移几米（负数向左）。数值与 C++、Java 版相同。
_SLOTS = {
    TeamFollowStyle.COLUMN: ((1, 0.0), (2, 0.0), (3, 0.0), (4, 0.0)),
    TeamFollowStyle.ECHELON: ((1, -2.0), (1, 2.0), (2, -3.6), (2, 3.6)),
    TeamFollowStyle.WUXING: ((0.85, -2.4), (0.85, 2.4), (1.7, 0.0), (2.55, 0.0)),
}


class FeedResult(IntEnum):
    IGNORED = 0
    APPENDED = 1
    REWOUND = 2


def horizontal_distance(a: FollowPoint, b: FollowPoint) -> float:
    dx, dy = a[0] - b[0], a[1] - b[1]
    return sqrt(dx * dx + dy * dy)


def _step_toward(start: FollowPoint, end: FollowPoint, max_step: float) -> FollowPoint:
    """从 start 朝 end 走一步，水平距离不超过 max_step；够得着就到 end。"""
    distance = horizontal_distance(start, end)
    if distance <= max_step:
        return end
    t = max_step / distance
    (ax, ay, az), (bx, by, bz) = start, end
    return ax + (bx - ax) * t, ay + (by - ay) * t, az + (bz - az) * t


@dataclass(frozen=True, slots=True)
class _Node:
    point: FollowPoint
    odo: float


_ODO = attrgetter("odo")


def _lerp(a: _Node, b: _Node, t: float) -> _Node:
    ax, ay, az = a.point
    bx, by, bz = b.point
    return _Node((ax + (bx - ax) * t, ay + (by - ay) * t, az + (bz - az) * t), a.odo + (b.odo - a.odo) * t)


def _at_odo(a: _Node, b: _Node, odo: float) -> _Node:
    span = b.odo - a.odo
    return _lerp(a, b, min(1.0, max(0.0, (odo - a.odo) / span)) if span > 0 else 0.0)


def _project(a: _Node, b: _Node, point: FollowPoint) -> _Node:
    dx, dy = b.point[0] - a.point[0], b.point[1] - a.point[1]
    squared = dx * dx + dy * dy
    if squared <= 0:
        return a
    t = ((point[0] - a.point[0]) * dx + (point[1] - a.point[1]) * dy) / squared
    return _lerp(a, b, min(1.0, max(0.0, t)))


class TeamFollowTrail:
    def __init__(self, head: FollowPoint | None = None) -> None:
        self._nodes: list[_Node] = []
        if head is not None:
            self.reset(head)

    def __len__(self) -> int:
        return len(self._nodes)

    def reset(self, head: FollowPoint) -> None:
        self._nodes[:] = [_Node(head, 0.0)]

    @property
    def head(self) -> FollowPoint:
        return self._nodes[-1].point

    @property
    def tail(self) -> FollowPoint:
        return self._nodes[0].point

    @property
    def head_odo(self) -> float:
        return self._nodes[-1].odo

    @property
    def tail_odo(self) -> float:
        return self._nodes[0].odo

    @property
    def length(self) -> float:
        return self.head_odo - self.tail_odo

    def _append(self, point: FollowPoint) -> None:
        self._nodes.append(_Node(point, self.head_odo + horizontal_distance(self.head, point)))

    def feed(
        self, leader: FollowPoint, protect_odo: float = _NO_PROTECTION, walkable: WalkableCheck | None = None,
    ) -> FeedResult:
        if not self._nodes:
            self.reset(leader)
            return FeedResult.APPENDED
        head_odo = self.head_odo
        step = horizontal_distance(self.head, leader)
        if step < TRAIL_MIN_STEP:
            return FeedResult.IGNORED

        # 只剪队员还没走到的头部折返，并且先确认捷径可走。
        floor_odo = max(protect_odo, head_odo - TRAIL_REWIND_SEARCH_LENGTH)
        best, best_end, best_gain = None, 0, TRAIL_REWIND_MIN_GAIN
        for end in range(len(self._nodes) - 1, 0, -1):
            a, b = self._nodes[end - 1], self._nodes[end]
            if b.odo <= floor_odo:
                break
            candidate = _project(a, b, leader)
            if candidate.odo < floor_odo:
                candidate = _at_odo(a, b, floor_odo)
            shortcut = horizontal_distance(candidate.point, leader)
            gain = (head_odo - candidate.odo) + step - shortcut
            if shortcut <= TRAIL_REWIND_RADIUS and gain > best_gain:
                best, best_end, best_gain = candidate, end, gain

        if best is not None and (walkable is None or walkable(best.point, leader)):
            del self._nodes[best_end:]
            if horizontal_distance(self.head, best.point) >= TRAIL_MIN_STEP:
                self._nodes.append(best)
            if horizontal_distance(self.head, leader) >= TRAIL_MIN_STEP:
                self._append(leader)
            return FeedResult.REWOUND
        self._append(leader)
        return FeedResult.APPENDED

    def point_at(self, odo: float) -> FollowPoint:
        if odo <= self.tail_odo:
            return self.tail
        if odo >= self.head_odo:
            return self.head
        end = bisect_left(self._nodes, odo, key=_ODO)
        return _at_odo(self._nodes[end - 1], self._nodes[end], odo).point

    def nearest_odo(self, point: FollowPoint, max_distance: float) -> float | None:
        if not self._nodes:
            return None
        best_distance, best_odo = horizontal_distance(self.tail, point), self.tail_odo
        for end in range(1, len(self._nodes)):
            candidate = _project(self._nodes[end - 1], self._nodes[end], point)
            distance = horizontal_distance(candidate.point, point)
            # 发夹弯等距时，接到离队长更近的那一趟。
            if distance <= best_distance:
                best_distance, best_odo = distance, candidate.odo
        return best_odo if best_distance <= max_distance else None

    def prepend_path(self, path: Sequence[FollowPoint]) -> None:
        if not self._nodes:
            return
        tail, odo = self.tail, self.tail_odo
        added = []
        for point in reversed(path):
            distance = horizontal_distance(point, tail)
            if distance >= TRAIL_MIN_STEP:
                odo -= distance
                added.append(_Node(point, odo))
                tail = point
        self._nodes[:0] = reversed(added)

    def trim_tail_to(self, odo: float) -> None:
        if len(self._nodes) < 2 or odo <= self.tail_odo:
            return
        if odo >= self.head_odo:
            self._nodes[:] = [self._nodes[-1]]
            return
        cut = self.point_at(odo)
        self.prune_before(odo)
        self._nodes[0] = _Node(cut, odo)

    def prune_before(self, odo: float) -> None:
        # 留下覆盖该里程的线段起点，后续插值不变。
        end = bisect_right(self._nodes, odo, key=_ODO) - 1
        if end > 0:
            del self._nodes[:end]


@dataclass(slots=True)
class TeamFollowMember:
    player_id: int
    join_seq: int
    cursor_odo: float = 0.0  # 自己站在轨迹上的里程；站到侧翼时是对应的路上那一点
    # 离开队长走过的路时人实际站的点，None 就是站在 cursor_odo 处（长蛇、窄道里）。
    # 从 cursor_odo 处直着走到这一点走得通，所以随时能沿这条线退回路上。
    off_trail_position: FollowPoint | None = None
    suspended: bool = False
    needs_placement: bool = False


@dataclass(frozen=True, slots=True)
class TeamFollowStep:
    player_id: int
    position: FollowPoint = _ZERO
    moved: float = 0.0
    placed: bool = False
    suspended: bool = False


class TeamFollowFormation:
    def __init__(self, leader: FollowPoint, spacing: float = SPACING, style: int = TeamFollowStyle.COLUMN) -> None:
        self.trail, self.spacing, self.style = TeamFollowTrail(leader), spacing, style
        self._members: list[TeamFollowMember] = []

    @property
    def members(self) -> tuple[TeamFollowMember, ...]:
        return tuple(self._members)

    def rank_of(self, player_id: int) -> int | None:
        return next((i for i, member in enumerate(self._members) if member.player_id == player_id), None)

    def find(self, player_id: int) -> TeamFollowMember | None:
        rank = self.rank_of(player_id)
        return self._members[rank] if rank is not None else None

    def rank_for(self, join_seq: int, player_id: int) -> int:
        return sum(member.player_id != player_id and (member.join_seq, member.player_id) < (join_seq, player_id)
                   for member in self._members)

    def add(self, member: TeamFollowMember) -> bool:
        if not member.player_id or self.find(member.player_id) is not None or len(self._members) >= MAX_MEMBERS:
            return False
        self._members.insert(self.rank_for(member.join_seq, member.player_id), replace(member))
        return True

    def remove(self, player_id: int) -> bool:
        rank = self.rank_of(player_id)
        if rank is None:
            return False
        del self._members[rank]
        return True

    def set_suspended(self, player_id: int, suspended: bool) -> None:
        if (member := self.find(player_id)) is not None:
            member.suspended = suspended

    def _slot(self, rank: int) -> tuple[float, float]:
        return _SLOTS.get(self.style, _SLOTS[TeamFollowStyle.COLUMN])[rank]  # 不认识的取值按长蛇纵队走

    def _ideal_slot(self, rank: int) -> float:
        return self.trail.head_odo - self._slot(rank)[0] * self.spacing

    def slot_odo(self, rank: int) -> float:
        return max(self.trail.tail_odo, self._ideal_slot(rank))

    def resolve_slot_point(self, odo: float, lateral: float, walkable: WalkableCheck | None = None) -> FollowPoint:
        """里程 odo 处向右横移 lateral 米的落点。

        横着走不过去就减半再试，还不行就留在队长走过的路上，所以不会穿墙，也不会卡在窄道外面。
        """
        center = self.trail.point_at(odo)
        if abs(lateral) < LATERAL_TOLERANCE or self.trail.length < TRAIL_MIN_STEP:
            return center
        back, front = self.trail.point_at(odo - TANGENT_HALF_WINDOW), self.trail.point_at(odo + TANGENT_HALF_WINDOW)
        dx, dy = front[0] - back[0], front[1] - back[1]
        length = hypot(dx, dy)
        if length < 1e-3:  # 队长原路折返的那一点前后重合，分不出左右
            return center
        for offset in (lateral, lateral / 2):
            point = center[0] + dy / length * offset, center[1] - dx / length * offset, center[2]
            if walkable is None or walkable(center, point):
                return point
        return center

    def _stand_at(self, member: TeamFollowMember, odo: float, position: FollowPoint) -> None:
        """记下队员对应的里程和实际站的点；就站在路上时不另记点。"""
        member.cursor_odo = odo
        member.off_trail_position = None if position == self.trail.point_at(odo) else position

    def place_in_slot(self, member: TeamFollowMember, rank: int, walkable: WalkableCheck | None = None) -> FollowPoint:
        """把 member 直接放进第 rank 名的槽位，返回槽位点；调用方按瞬移处理。"""
        slot = self.slot_odo(rank)
        position = self.resolve_slot_point(slot, self._slot(rank)[1], walkable)
        self._stand_at(member, slot, position)
        member.needs_placement = False
        return position

    def protect_odo(self) -> float:
        return max((member.cursor_odo for member in self._members if not member.needs_placement), default=_NO_PROTECTION)

    def _keep_from(self, odo: float) -> float:
        for member in self._members:
            if not member.needs_placement:
                odo = min(odo, member.cursor_odo)
        return odo

    def keep_odo(self) -> float:
        return self._keep_from(self.trail.head_odo - (MAX_MEMBERS + 1) * self.spacing)

    def trim_tail_for_newcomer(self, rank: int) -> None:
        self.trail.trim_tail_to(self._keep_from(self._ideal_slot(rank)))

    def _walk(
        self, member: TeamFollowMember, rank: int, max_step: float, walkable: WalkableCheck | None,
    ) -> TeamFollowStep:
        """一名能动的队员走一步，水平挪动不超过 max_step。"""
        # 槽位回退时游标不退，原地等队长继续走。
        prior = member.cursor_odo
        odo = max(prior, min(self.slot_odo(rank), prior + max_step))
        trail_now, trail_next = self.trail.point_at(prior), self.trail.point_at(odo)
        slot_point = self.resolve_slot_point(odo, self._slot(rank)[1], walkable)
        if member.off_trail_position is None and slot_point == trail_next:
            # 人在路上，槽位也在路上（长蛇、窄道里）：沿路走，移动距离按里程算。
            member.cursor_odo = odo
            return TeamFollowStep(member.player_id, trail_next, odo - prior)

        start = trail_now if member.off_trail_position is None else member.off_trail_position
        # 队长拐弯会把弯内侧的槽位甩到队员身后：原地等它过来，不倒着走。里程没推进时（队长停了）不等，直接走到位。
        slot_behind = ((slot_point[0] - start[0]) * (trail_next[0] - trail_now[0])
                       + (slot_point[1] - start[1]) * (trail_next[1] - trail_now[1])) < 0
        position = start if slot_behind else _step_toward(start, slot_point, max_step)

        def clear(a: FollowPoint, b: FollowPoint) -> bool:
            return walkable is None or walkable(a, b)

        # 两条线都要走得通：这一步本身，以及从路上到新位置那条线（下一步退回路上要靠它；到槽位点的已经验过）。
        if ((position == start or clear(start, position))
                and (position == slot_point or clear(trail_next, position))):
            self._stand_at(member, odo, position)
        elif member.off_trail_position is None:
            member.cursor_odo, position = odo, trail_next  # 本来就在路上：继续沿路走
        else:
            position = _step_toward(start, trail_now, max_step)  # 沿验过的那条线退回路上，里程先不动
            self._stand_at(member, prior, position)
        moved = horizontal_distance(start, position)
        return TeamFollowStep(member.player_id, position, moved if moved > LATERAL_TOLERANCE else 0.0)

    def tick(
        self, leader: FollowPoint, delta_seconds: float, walkable: WalkableCheck | None = None,
    ) -> tuple[TeamFollowStep, ...]:
        head_before = self.trail.head_odo
        self.trail.feed(leader, self.protect_odo(), walkable)
        advance = max(0.0, self.trail.head_odo - head_before)
        max_step = max(advance, CATCH_UP_SPEED * max(0.0, delta_seconds))
        steps = []
        for rank, member in enumerate(self._members):
            lag = self.slot_odo(rank) - member.cursor_odo
            if member.suspended:
                if lag > MAX_LAG:
                    member.needs_placement = True
                steps.append(TeamFollowStep(member.player_id, suspended=True))
            elif member.needs_placement or lag > MAX_LAG:
                steps.append(TeamFollowStep(member.player_id, self.place_in_slot(member, rank, walkable), placed=True))
            else:
                steps.append(self._walk(member, rank, max_step, walkable))
        self.trail.prune_before(self.keep_odo())
        return tuple(steps)


@dataclass(frozen=True, slots=True)
class TeamFollowBroadcastState:
    moving: bool = False
    velocity_x: float = 0.0
    velocity_y: float = 0.0


def should_broadcast(last: TeamFollowBroadcastState, now: TeamFollowBroadcastState, frames_since_last: int) -> bool:
    if last.moving != now.moving:
        return True
    if not now.moving:
        return False
    if frames_since_last >= BROADCAST_INTERVAL_FRAMES:
        return True
    old_speed = hypot(last.velocity_x, last.velocity_y)
    speed = hypot(now.velocity_x, now.velocity_y)
    if old_speed <= 0.0 or speed <= 0.0:
        return True
    direction = (last.velocity_x * now.velocity_x + last.velocity_y * now.velocity_y) / (old_speed * speed)
    return direction < TURN_BROADCAST_COS or abs(speed - old_speed) > SPEED_CHANGE_RATIO * old_speed
