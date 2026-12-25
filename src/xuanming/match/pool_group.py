"""在一个匹配池（同模式、副本、人数档）的一页排队单位里，一次切出尽可能多的组（对照 Go ``internal/poolgroup``、``scope``）。

纯函数：不读库、不看时钟、不选节点。挑错人不会成错局，只会让提交失败，正确性只在成局事务里。挑人次序：

1. 先本机房（组内全员首选机房相同），再跨机房（全员都等满 ``cross_region_after_ms``）；
2. 每个机房阶段内范围从窄到宽：同区 → 同大区 → 全服，双方都得等到那一层；
3. 不分边的计分模式按评分就近，组内极差不超过锚点容差；不计分的按排队序装箱；分边模式再切成人数相等、总分接近的两侧。
   整队任何时候都不拆。
"""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field

LEVEL_ZONE, LEVEL_GROUP, LEVEL_GLOBAL = 0, 1, 2

MAX_PER_SIDE = 5
MAX_ANCHORS_PER_PASS = 256
MAX_CANDIDATES = 64
MAX_RATED_CANDIDATES = 512


@dataclass(frozen=True, slots=True)
class PoolUnit:
    """不可拆的撮合单位：一张单排票，或一支完整的整队。"""

    id: int  # 单排是玩家，整队是发起者；只参与确定性排序
    players: tuple[int, ...]
    zones: tuple[int, ...]  # 与 players 一一对应
    enqueued_ms: int
    wait_ms: int  # 单位里等待最短的那名成员
    preferred: int  # 全体成员共同的首选机房，不一致为 0
    rtt: dict[int, int]  # 全体成员都到得了的机房 → 成员中的最大往返时延
    rating_centi: int = 0


@dataclass(frozen=True, slots=True)
class PoolPolicy:
    target: int  # 一组的总人数
    sides: bool = False  # 分成人数相等的两侧，整队落在同一侧
    rated: bool = False
    tolerance_centi: Callable[[int], float] = lambda wait_ms: math.inf  # 锚点等了这么久允许的组内评分极差
    group_of: Callable[[int], int] = lambda zone: 0  # 区所在的大区，没有为 0
    group_after_ms: int = 10_000
    global_after_ms: int = 20_000
    cross_region_after_ms: int = 30_000
    premade_gap_step_ms: int = 10_000  # 两侧最大车队人数差超过 1 时，吃亏一侧每多容忍 1 人要多等的时长


@dataclass(frozen=True, slots=True)
class PoolGroup:
    units: tuple[int, ...]  # 输入的下标，第一个是锚点
    region: int
    sides: tuple[int, ...] = field(default=())  # 与 units 一一对应，只在分边模式填
    level: int = LEVEL_ZONE  # 放宽到哪一层范围才凑齐，指标用
    cross: bool = False  # 跨机房那一遍凑成的，指标用


def unit_rating(ratings: list[int], bonus_per_member: int = 2500) -> int:
    """队伍分：成员平均分，每多一名队友加 25 分。"""
    return math.floor(sum(ratings) / len(ratings) + 0.5) + bonus_per_member * (len(ratings) - 1)


def balanced_sides(ratings: list[int]) -> list[int]:
    """5V5 单排十人按评分蛇形分两队（0/1/1/0/0/1/1/0/0/1），返回与输入同下标的队号。"""
    sides = [0] * len(ratings)
    for rank, index in enumerate(sorted(range(len(ratings)), key=lambda i: -ratings[i])):
        sides[index] = rank % 2 if rank // 2 % 2 == 0 else 1 - rank % 2
    return sides


def form_groups(units: list[PoolUnit], regions: set[int], policy: PoolPolicy) -> list[PoolGroup]:
    """返回本页能切出的全部候选组，组与组之间不共用单位。``regions`` 是当前有可用战斗节点的机房。"""
    if not units or not regions or (policy.sides and policy.target % 2):
        return []
    former = _Former(units, regions, policy)
    out: list[PoolGroup] = []
    for cross in (False, True):
        tried = 0
        for anchor in former.order:
            if tried >= MAX_ANCHORS_PER_PASS:
                break
            if anchor in former.used or not former.can_anchor(anchor, cross):
                continue
            tried += 1
            group = former.form_around(anchor, cross)
            if group is not None:
                former.used.update(group.units)
                out.append(group)
    return out


class _Former:
    def __init__(self, units: list[PoolUnit], regions: set[int], policy: PoolPolicy) -> None:
        self.units = units
        self.regions = regions
        self.policy = policy
        self.order = sorted(range(len(units)), key=lambda i: (units[i].enqueued_ms, units[i].id))
        self.used: set[int] = set()
        seen = Counter(player for unit in units for player in unit.players)
        largest = policy.target // 2 if policy.sides else 1 if policy.rated else policy.target
        self.levels = {}
        for i, unit in enumerate(units):
            # 同一名玩家出现在两个单位里说明这一页读到的状态不一致，涉及的单位本轮都不参加
            if not 0 < len(unit.players) <= largest or any(seen[p] > 1 for p in unit.players):
                self.used.add(i)
            self.levels[i] = max(self._common_level(unit.zones), self._level_by_wait(unit.wait_ms))

    # -- 范围 --------------------------------------------------------------------------------------------

    def _level_by_wait(self, wait_ms: int) -> int:
        if wait_ms >= self.policy.global_after_ms:
            return LEVEL_GLOBAL
        return LEVEL_GROUP if wait_ms >= self.policy.group_after_ms else LEVEL_ZONE

    def _common_level(self, zones: tuple[int, ...]) -> int:
        if len(set(zones)) == 1:
            return LEVEL_ZONE
        groups = {self.policy.group_of(zone) for zone in zones}
        return LEVEL_GROUP if len(groups) == 1 and 0 not in groups else LEVEL_GLOBAL

    def _admitted(self, members: list[int]) -> bool:
        """这一组跨到的范围，每个单位都已经等到了。"""
        if len(members) == 1:
            return True
        level = self._common_level(tuple(zone for i in members for zone in self.units[i].zones))
        return all(self.levels[i] >= level for i in members)

    # -- 成组 --------------------------------------------------------------------------------------------

    def can_anchor(self, anchor: int, cross: bool) -> bool:
        unit = self.units[anchor]
        if not self.regions & unit.rtt.keys():
            return False
        if len(unit.players) == self.policy.target:
            return not cross
        if cross:
            return unit.wait_ms >= self.policy.cross_region_after_ms
        return unit.preferred in unit.rtt and unit.preferred in self.regions

    def form_around(self, anchor: int, cross: bool) -> PoolGroup | None:
        unit = self.units[anchor]
        if len(unit.players) == self.policy.target:  # 没有陌生人可等：首选机房能用就用，否则取最近的
            region = unit.preferred
            if region not in unit.rtt or region not in self.regions:
                region = min(self.regions & unit.rtt.keys(), key=lambda r: (unit.rtt[r], r))
            return PoolGroup((anchor,), region)
        tolerance = self.policy.tolerance_centi(unit.wait_ms) if self.policy.rated else math.inf
        candidates = sorted(self.regions & unit.rtt.keys()) if cross else [unit.preferred]
        for level in range(LEVEL_ZONE, self.levels[anchor] + 1):
            found = []
            for region in candidates:
                packed = self._pack(anchor, self._peers(anchor, level, cross, tolerance, region), tolerance)
                if packed is not None and self._admitted(packed[0]):
                    members, sides = packed
                    delays = [self.units[i].rtt[region] for i in members]
                    found.append(((max(delays), sum(delays), region), PoolGroup(tuple(members), region, tuple(sides), level, cross)))
            if found:
                return min(found, key=lambda item: item[0])[1]
        return None

    def _peers(self, anchor: int, level: int, cross: bool, tolerance: float, region: int) -> list[int]:
        unit = self.units[anchor]
        room = self.policy.target - len(unit.players)
        limit = MAX_RATED_CANDIDATES if self.policy.rated and not self.policy.sides else MAX_CANDIDATES
        out: list[int] = []
        for i in self.order:
            if len(out) >= limit:
                break
            peer = self.units[i]
            if (
                i != anchor and i not in self.used and len(peer.players) <= room and self.levels[i] >= level
                and self._common_level(unit.zones + peer.zones) <= level and region in peer.rtt
                and (peer.wait_ms >= self.policy.cross_region_after_ms if cross else peer.preferred == unit.preferred)
                and abs(peer.rating_centi - unit.rating_centi) <= tolerance
            ):
                out.append(i)
        return out

    def _pack(self, anchor: int, peers: list[int], tolerance: float) -> tuple[list[int], list[int]] | None:
        if self.policy.sides:
            return self._pack_sides(anchor, peers, tolerance)
        members = self._pack_rated(anchor, peers, tolerance) if self.policy.rated else self._pack_fifo(anchor, peers)
        return (members, []) if members is not None else None

    def _pack_fifo(self, anchor: int, peers: list[int]) -> list[int] | None:
        """按排队序做精确装箱，优先排在前面的单位。"""
        target = self.policy.target
        solutions = {len(self.units[anchor].players): [anchor]}
        for i in peers:
            size = len(self.units[i].players)
            for count in sorted(solutions, reverse=True):
                if count + size <= target:
                    solutions.setdefault(count + size, [*solutions[count], i])
            if target in solutions:
                break
        return solutions.get(target)

    def _pack_rated(self, anchor: int, peers: list[int], tolerance: float) -> list[int] | None:
        """包含锚点、评分极差最小且不超过容差的一组。"""
        target = self.policy.target
        pool = sorted([anchor, *peers], key=lambda i: self.units[i].rating_centi)
        at = pool.index(anchor)
        windows = [
            (self.units[pool[start + target - 1]].rating_centi - self.units[pool[start]].rating_centi, start)
            for start in range(max(0, at - target + 1), at + 1) if start + target <= len(pool)
        ]
        if not windows or min(windows)[0] > tolerance:
            return None
        start = min(windows)[1]
        rank = {i: n for n, i in enumerate(self.order)}
        return [anchor, *sorted((i for i in pool[start:start + target] if i != anchor), key=rank.get)]

    # -- 分边 --------------------------------------------------------------------------------------------

    def _pack_sides(self, anchor: int, peers: list[int], tolerance: float) -> tuple[list[int], list[int]] | None:
        """选人并分成人数相等的两侧，锚点固定在 0 侧。先来的先成局：最晚用到的排队位置越小越优先。"""
        selections = self._selections(anchor, peers, tolerance)
        for last in sorted({position for position, _ in selections}):
            best = None
            for position, members in selections:
                if position == last and (split := self._split(members)) is not None and (best is None or split[0] < best[0]):
                    best = split
            if best is not None:
                return best[1], best[2]
        return None

    def _selections(self, anchor: int, peers: list[int], tolerance: float) -> list[tuple[int, list[int]]]:
        """每种人数拆法、每个评分窗口里各取排得最靠前的一组，返回 (最晚用到的位置, 成员)。"""
        rating = {i: self.units[i].rating_centi for i in (anchor, *peers)}
        if math.isfinite(tolerance):
            lows = {r for r in rating.values() if 0 <= rating[anchor] - r <= tolerance}
        else:
            lows = {min(rating.values())}
        out: dict[tuple[int, ...], int] = {}
        need = self.policy.target - len(self.units[anchor].players)
        for low in sorted(lows):
            buckets: dict[int, list[int]] = {}
            for position, i in enumerate(peers):
                if low <= rating[i] <= low + tolerance:
                    buckets.setdefault(len(self.units[i].players), []).append(position)
            for sizes in _partitions(need, self.policy.target // 2):
                counts = Counter(sizes)
                if all(len(buckets.get(size, ())) >= count for size, count in counts.items()):
                    positions = sorted(p for size, count in counts.items() for p in buckets[size][:count])
                    out[tuple(positions)] = positions[-1] if positions else -1
        return [(last, [anchor, *(peers[p] for p in positions)]) for positions, last in sorted(out.items())]

    def _split(self, members: list[int]) -> tuple[tuple[int, int, int], list[int], list[int]] | None:
        """把选好的人切成两侧；切不平、或大车队打小车队而吃亏一侧还没等够，返回空。"""
        units = [self.units[i] for i in members]
        per_side = self.policy.target // 2
        spread = max(u.rating_centi for u in units) - min(u.rating_centi for u in units)
        best = None
        for mask in range(1 << (len(units) - 1)):
            sides = [0, *((mask >> n) & 1 for n in range(len(units) - 1))]
            if sum(len(u.players) for u, side in zip(units, sides) if side == 0) != per_side:
                continue
            largest = [max(len(u.players) for u, s in zip(units, sides) if s == side) for side in (0, 1)]
            gap = abs(largest[0] - largest[1])
            weaker = 1 if largest[1] < largest[0] else 0
            if gap > 1 and self.policy.premade_gap_step_ms and any(
                1 + min(u.wait_ms // self.policy.premade_gap_step_ms, MAX_PER_SIDE - 1) < gap
                for u, side in zip(units, sides) if side == weaker
            ):
                continue
            totals = [sum(u.rating_centi * len(u.players) for u, s in zip(units, sides) if s == side) for side in (0, 1)]
            score = (gap, abs(totals[0] - totals[1]) if self.policy.rated else 0, spread)
            if best is None or score < best[0]:
                best = (score, members, sides)
        return best


def _partitions(total: int, largest: int) -> list[list[int]]:
    """``total`` 人拆成若干单位，每个不超过 ``largest`` 人的全部拆法。"""
    if total == 0:
        return [[]]
    return [
        [size, *rest] for size in range(min(total, largest), 0, -1) for rest in _partitions(total - size, size)
    ]
