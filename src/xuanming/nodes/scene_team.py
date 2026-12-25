"""Scene 侧的权威队伍刷新、归队和服务端跟随。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import logging
import math

from .scene import ZERO
from .scene_afk import FRAME_MASK
from .scene_aoi import VIEW_RADIUS
from .scene_buffs import JOIN_FOLLOW
from .scene_facing import rotation_toward
from .team_follow_formation import (
    MAX_LEADER_JUMP, MAX_MEMBERS, SPACING, TeamFollowBroadcastState, TeamFollowFormation,
    TeamFollowMember, TeamFollowStyle, horizontal_distance, should_broadcast,
)

_LOG = logging.getLogger(__name__)
_LEFT, _TEAM_CHANGED, _LEADER_CHANGED, _BECAME_LEADER, _SCENE_CHANGED, _LEADER_GONE, _LEAVING = range(1, 8)
_REGROUP_DISTANCE = 24.0  # 离队长的水平距离超过它（米）就瞬移归队
# 整列不超过归队距离，正常落后才不会触发瞬移；归队距离小于视野半径，没被瞬移的队员才一定看得见队长。
assert MAX_MEMBERS * SPACING <= _REGROUP_DISTANCE < VIEW_RADIUS
_MAX_APPROACH_PATH = 2 * _REGROUP_DISTANCE  # 加入时走到队尾的路比它长（米）就不走了，直接放进槽位
_REGROUP_TELEPORT = 5
_AWAIT_LEADER_FRAMES = 90 * 20
# 组队读连续没读成时隔几秒再读，最后一档一直重复：放弃就等于让过时的成员关系一直留着。
_RETRY_DELAYS = (1, 2, 4, 8, 16, 30)
_RETRY_WARN_FAILURES = 8
# 刷新之后做到哪一步：只对账、跟随队长、跟随队长并让本节点成员也刷新。数值大的包含小的。
_REFRESH_ONLY, _FOLLOW, _FOLLOW_AND_FANOUT = range(3)


def _reconcile_delay(player_id: int) -> int:
    """读成之后隔几秒再对一次账：5 分钟，按玩家号错开，同一批进场的人不会同时去读。"""
    return 300 + player_id % 60


@dataclass(frozen=True, slots=True)
class _Membership:
    team_id: int
    stamp: tuple[int, int]
    leader: int
    join_seq: int
    style: int = TeamFollowStyle.COLUMN  # 本队的跑图阵型；队形只认队长自己读到的这一份


@dataclass(slots=True)
class _ReadSchedule:
    """一名玩家的组队读排程。组队事件只发一次、会丢，成员关系靠这里收敛到组队权威。

    同一玩家的读是一个接一个发的，读成的那次必然比之前没读成的都发得晚，所以读成就能结清。
    """

    failures: int = 0  # 连续没读成的次数，非零时排着的一定是重试
    unfinished: int = _REFRESH_ONLY  # 没读成的读本来要做到哪一步，由结清它们的那次补做
    timer: asyncio.TimerHandle | None = None


@dataclass(slots=True)
class _Follower:
    leader: int
    last: TeamFollowBroadcastState = field(default_factory=TeamFollowBroadcastState)
    frames: int = 0


@dataclass(slots=True)
class _Formation:
    world: object
    team_id: int
    trail: TeamFollowFormation


class SceneTeam:
    def __init__(self, scene, travel) -> None:
        self.scene = scene
        self.travel = travel
        self.membership: dict[int, _Membership] = {}
        self.intents: set[int] = set()
        self._followers: dict[int, _Follower] = {}
        self._formations: dict[int, _Formation] = {}
        self._await_leader: dict[int, tuple[int, int]] = {}
        self._last_hosted_recheck_second: int | None = None
        self._pending: dict[int, int] = {}
        self._reads: dict[int, _ReadSchedule] = {}
        self._tasks: dict[int, asyncio.Task] = {}
        self._closing = False

    def register(self) -> None:
        self.scene.register("SceneMovementClientPlayer", "TeamFollow", self.follow)
        if self.scene.buffs is not None:
            self.scene.buffs.register_exit_hook(1, self._on_follow_state_exited)

    def _on_follow_state_exited(self, actor, _state: int, reason: int) -> None:
        if reason == 1 and getattr(actor, "player_id", 0) in self._followers:
            self._detach(actor.player_id, _LEFT)

    def follow(self, world, player, route, request) -> None:
        if request.follow:
            self.intents.add(player.player_id)
            self.refresh(player)
        else:
            self.intents.discard(player.player_id)
            self._await_leader.pop(player.player_id, None)
            self._detach(player.player_id, _LEFT)

    def _player(self, player_id):
        world = self.scene.locations.get(player_id)
        return world.players.get(player_id) if world is not None else None

    def hint(self, player_id: int) -> None:
        if (player := self._player(player_id)) is not None:
            self.refresh(player)

    def entered(self, player) -> None:
        if (follower := self._followers.get(player.player_id)) is not None:
            self._send_slot(player.player_id, follower.leader)
        self.refresh(player, fanout=True)

    def refresh(self, player, *, fanout: bool = False) -> None:
        self._request(player, _FOLLOW_AND_FANOUT if fanout else _FOLLOW)

    def _request(self, player, mode: int) -> None:
        # 没有已确认的入场资格就不读也不排重试：玩家正在离开，或者新一代资格激活后进场会重新读。
        if self._closing or self.travel is None or player.role_identity is None:
            return
        player_id = player.player_id
        self._pending[player_id] = max(mode, self._pending.get(player_id, _REFRESH_ONLY))
        if player_id not in self._tasks:
            self._tasks[player_id] = asyncio.create_task(self._refresh(player_id), name=f"team-refresh-{player_id}")

    @staticmethod
    def _identity(player):
        identity = player.role_identity
        return identity.SerializeToString(deterministic=True) if identity is not None else None

    async def _refresh(self, player_id: int) -> None:
        try:
            while player_id in self._pending:
                mode = self._pending.pop(player_id)
                player = self._player(player_id)
                if player is None or (identity := self._identity(player)) is None:
                    continue
                try:
                    reply = await self.travel.read_team_membership(player)
                except Exception as error:
                    if self._player(player_id) is player:
                        self._retry_later(player_id, mode, error)
                    continue
                if self._player(player_id) is not player or self._identity(player) != identity:
                    continue
                previous = self.membership.get(player_id)
                stamp = reply.membership_epoch, reply.version
                if previous and (previous.stamp > stamp or
                                 (previous.stamp[0] == stamp[0] and previous.team_id != reply.team_id)):
                    self._retry_later(player_id, mode, "回复比已应用的旧，或同一个成员代次给出两支队伍")
                    continue
                if mode == _REFRESH_ONLY and previous and previous.team_id != reply.team_id:
                    _LOG.info("metric=team_membership_corrected_by_reconcile player_id=%d old_team_id=%d new_team_id=%d",
                              player_id, previous.team_id, reply.team_id)
                try:
                    await self._apply(player, identity, reply, self._settle(player_id, mode))
                except Exception:
                    _LOG.debug("组队刷新后的跟随未完成 player=%d", player_id, exc_info=True)
        finally:
            self._tasks.pop(player_id, None)

    def _retry_later(self, player_id: int, mode: int, reason) -> None:
        schedule = self._reads.setdefault(player_id, _ReadSchedule())
        schedule.unfinished = max(schedule.unfinished, mode)
        if schedule.failures and schedule.timer is not None:
            return  # 已排着一次重试，到点读到的就是那时的权威
        schedule.failures += 1
        delay = _RETRY_DELAYS[min(schedule.failures, len(_RETRY_DELAYS)) - 1]
        if not schedule.failures & (schedule.failures - 1):  # 只在第 1、2、4、8……次记一行，长时间不可用时日志按对数涨
            _LOG.log(logging.WARNING if schedule.failures >= _RETRY_WARN_FAILURES else logging.INFO,
                     "组队关系没读成 player=%d failures=%d next_read_in_seconds=%d reason=%s",
                     player_id, schedule.failures, delay, reason)
        self._read_after(player_id, schedule, delay)

    def _settle(self, player_id: int, mode: int) -> int:
        """读成了：排下一次对账，返回要做到哪一步。之前没读成的读欠下的跟随由这次补做。"""
        schedule = self._reads.setdefault(player_id, _ReadSchedule())
        mode = max(mode, schedule.unfinished)
        schedule.failures, schedule.unfinished = 0, _REFRESH_ONLY
        self._read_after(player_id, schedule, _reconcile_delay(player_id))
        return mode

    def _read_after(self, player_id: int, schedule: _ReadSchedule, delay: float) -> None:
        if schedule.timer is not None:
            schedule.timer.cancel()
        schedule.timer = asyncio.get_running_loop().call_later(delay, self._read_again, player_id)

    def _read_again(self, player_id: int) -> None:
        schedule = self._reads[player_id]
        schedule.timer = None
        if (player := self._player(player_id)) is not None:
            self._request(player, schedule.unfinished)

    async def _apply(self, player, identity, reply, mode: int) -> None:
        player_id = player.player_id
        record = reply.record
        member = next((entry for entry in record.members if entry.player_id == player_id), None)
        view = _Membership(reply.team_id, (reply.membership_epoch, reply.version),
                           record.leader_id if reply.team_id else 0, member.join_seq if member else 0,
                           record.follow_formation)
        previous = self.membership.get(player_id)
        self.membership[player_id] = view
        self.scene.locations[player_id].aoi.set_team(player.entity, view.team_id)
        if previous and previous.team_id != view.team_id:
            self._detach(player_id, _TEAM_CHANGED)
            self._dissolve(player_id, _LEADER_CHANGED)
        if not view.team_id:
            return
        if view.leader == player_id:
            self._detach(player_id, _BECAME_LEADER)
            if (group := self._formations.get(player_id)) is not None:
                group.trail.style = view.style  # 队伍已经在走也当场换，队员从下一步开始挪过去
            if mode == _FOLLOW_AND_FANOUT or mode == _FOLLOW and (
                    previous is None or previous.leader != player_id or previous.team_id != view.team_id):
                for entry in record.members:
                    if entry.player_id != player_id:
                        self.hint(entry.player_id)
            return
        self._dissolve(player_id, _LEADER_CHANGED)
        if (follower := self._followers.get(player_id)) is not None and follower.leader != view.leader:
            self._detach(player_id, _LEADER_CHANGED)
        if mode == _REFRESH_ONLY or self._leaving(player) or self._held(player):
            return
        location = await self.travel.team_leader_location(player_id, view.leader)
        if (self._player(player_id) is not player or self._identity(player) != identity
                or self._leaving(player) or self._held(player) or location is None
                or not location.scene_id or location.zone_id != self.scene.info.zone_id):
            return
        world = self.scene.locations[player_id]
        if location.scene_id != world.info.scene_id:
            self.travel.follow_scene(player, location.scene_id)
            return
        leader = world.players.get(view.leader)
        if leader is None or self._leaving(leader):
            return
        near = self._near(world, player, leader)
        leader_view = self.membership.get(view.leader)
        if player_id in self.intents and leader_view and leader_view.team_id == view.team_id:
            self._attach(world, player, leader, view, near)
        elif not near and player.disconnect_at is None:
            self.scene.teleport(world, player, leader.transform.position, leader.transform.rotation,
                                reason=_REGROUP_TELEPORT)

    def _leaving(self, player) -> bool:
        return self.scene._closing or self.scene._releasing(player) or (
            self.scene.travel is not None and self.scene.travel.frozen(player.player_id)
        )

    def _held(self, player) -> bool:
        return bool(self.scene.battle and self.scene.battle.frozen(player.player_id))

    def _near(self, world, player, leader) -> bool:
        if horizontal_distance(player.transform.position, leader.transform.position) > _REGROUP_DISTANCE:
            return False
        aoi = world.aoi
        if not (aoi.ready(player.entity) and aoi.ready(leader.entity)):
            return True
        return aoi.sees(player.entity, leader.entity) and aoi.sees(leader.entity, player.entity)

    def _attach(self, world, player, leader, view: _Membership, walk: bool) -> None:
        if self.scene.buffs is not None and self.scene.buffs.validate_action(player, JOIN_FOLLOW):
            return  # 行为互斥表不许(放过技能还在「战斗」):留在原地,等下一次跟随检查
        player_id, leader_id = player.player_id, leader.player_id
        if (follower := self._followers.get(player_id)) is not None and follower.leader == leader_id:
            self._send_slot(player_id, leader_id)
            return
        self._detach(player_id, _LEADER_CHANGED)
        self._dissolve(player_id, _LEADER_CHANGED)
        self._detach(leader_id, _BECAME_LEADER)
        group = self._formations.get(leader_id)
        if group and (group.world is not world or group.team_id != view.team_id):
            self._dissolve(leader_id, _LEADER_CHANGED)
            group = None
        if group is None:
            leader_view = self.membership.get(leader_id)
            group = self._formations[leader_id] = _Formation(world, view.team_id, TeamFollowFormation(
                leader.transform.position, style=leader_view.style if leader_view else TeamFollowStyle.COLUMN,
            ))
        if len(group.trail.members) < MAX_MEMBERS:
            self._await_leader.pop(player_id, None)
            self._place(group, player, leader, view.join_seq, walk)

    def _walkable(self, world):
        """判两点之间能不能直着走过去。旧图没有导航数据，返回 None，不限制；该有却没加载到的，一律走不通。"""
        if world.nav is not None:
            return lambda a, b: world.nav.validate_move(a, b)[0]
        return (lambda a, b: False) if self.scene._missing_required_navigation(world) else None

    def _approach(self, group, rank, position) -> bool:
        formation = group.trail
        formation.trim_tail_for_newcomer(rank)
        tail = formation.trail.tail
        if self.scene._missing_required_navigation(group.world):
            return False
        path = group.world.nav.find_path(position, tail) if group.world.nav else (position, tail)
        if not path or horizontal_distance(path[-1], tail) > 0.5:
            return False
        points = (position, *path, tail)
        if sum(horizontal_distance(a, b) for a, b in zip(points, points[1:])) > _MAX_APPROACH_PATH:
            return False
        formation.trail.prepend_path(points)
        return True

    def _place(self, group, player, leader, join_seq: int, walk: bool) -> None:
        formation = group.trail
        player_id, leader_id = player.player_id, leader.player_id
        rank = formation.rank_for(join_seq, player_id)
        member, slot = TeamFollowMember(player_id, join_seq), None
        cursor = formation.trail.nearest_odo(player.transform.position, 0.75)
        if cursor is not None:
            member.cursor_odo = cursor
        elif walk and self._approach(group, rank, player.transform.position):
            member.cursor_odo = formation.trail.tail_odo
        elif self._held(player):
            member.cursor_odo, member.needs_placement = formation.slot_odo(rank), True
        else:
            slot = formation.place_in_slot(member, rank, self._walkable(group.world))
        formation.add(member)
        # 重建队形时沿用原来的广播状态：接下来不用动，或者瞬移被拒，才知道还欠旁人一次停步广播。
        follower = self._followers.setdefault(player_id, _Follower(leader_id))
        if self.scene.buffs is not None:
            self.scene.buffs.set_action_state(player, 1, True)
        self.scene.set_velocity(player, ZERO)
        player.motion.teleport_until = 0.0
        if slot is not None:
            if not self.scene.teleport(group.world, player, slot, leader.transform.rotation,
                                       reason=_REGROUP_TELEPORT):
                self._detach(player_id, _LEFT)
                return
            follower.last, follower.frames = TeamFollowBroadcastState(), 0
        self._send_slot(player_id, leader_id)

    def _send_slot(self, player_id, leader_id) -> None:
        leader = self._player(leader_id)
        group = self._formations.get(leader_id)
        if leader is not None and group is not None and (rank := group.trail.rank_of(player_id)) is not None:
            self._state(player_id, driven=True, leader_entity=leader.entity, slot=rank + 1)

    def _state(self, player_id, **fields) -> None:
        player = self._player(player_id)
        if player is not None and player.disconnect_at is None:
            self.scene._push(player, "SceneMovementClientPlayerNotifyTeamFollowState",
                             self.scene.protocol.message("TeamFollowStateS2C", **fields))

    def _detach(self, player_id: int, reason: int) -> None:
        follower = self._followers.pop(player_id, None)
        if follower is None:
            return
        if (group := self._formations.get(follower.leader)) is not None:
            group.trail.remove(player_id)
            if not group.trail.members:
                self._formations.pop(follower.leader, None)
        player = self._player(player_id)
        if player is not None:
            if self.scene.buffs is not None:
                self.scene.buffs.set_action_state(player, 1, False)
            if reason == _LEADER_GONE and player_id in self.intents:
                self._await_leader[player_id] = follower.leader, self.scene.current_frame
            player.motion.teleport_target = None
            self._motion(self.scene.locations[player_id], player, follower, ZERO)
            self._state(player_id, reason=reason)

    def _dissolve(self, leader_id: int, reason: int) -> None:
        if (group := self._formations.pop(leader_id, None)) is not None:
            for member in group.trail.members:
                self._detach(member.player_id, reason)

    def moved_scene(self, player) -> None:
        self._detach(player.player_id, _SCENE_CHANGED)
        self._dissolve(player.player_id, _SCENE_CHANGED)

    def departed(self, player) -> None:
        player_id = player.player_id
        self._detach(player_id, _LEAVING)
        self._dissolve(player_id, _LEADER_GONE)
        self.intents.discard(player_id)
        self._await_leader.pop(player_id, None)
        self.membership.pop(player_id, None)
        self._pending.pop(player_id, None)
        if (schedule := self._reads.pop(player_id, None)) is not None and schedule.timer is not None:
            schedule.timer.cancel()

    def driven(self, player_id: int) -> bool:
        return player_id in self._followers

    def team_id(self, player_id: int) -> int:
        view = self.membership.get(player_id)
        return view.team_id if view else 0

    def _may_follow(self, player_id: int) -> bool:
        """有没有人可跟：还没读到成员关系也算有，确认不在队伍里或自己就是队长的不算。"""
        view = self.membership.get(player_id)
        return view is None or bool(view.team_id) and view.leader != player_id

    def hosting(self, player) -> None:
        # 跨节点托管落点刚建出角色时成员关系还没读回来，也要先挂上跟随意图，否则读回来时没有意图、永远接不上。
        view = self.membership.get(player.player_id)
        if view is not None and not view.team_id:
            return
        self.intents.add(player.player_id)
        if self._may_follow(player.player_id) and not self.driven(player.player_id):
            self.refresh(player)

    def _motion(self, world, player, follower, velocity) -> None:
        stopped_elsewhere = follower.last.moving and player.motion.velocity == ZERO
        self.scene.set_velocity(player, velocity)
        moving = velocity != ZERO
        if (rotation := rotation_toward(velocity[0], velocity[1])) is not None:
            player.transform.rotation = rotation
        now = TeamFollowBroadcastState(moving, velocity[0], velocity[1])
        follower.frames += 1
        last = TeamFollowBroadcastState() if stopped_elsewhere and moving else follower.last
        if should_broadcast(last, now, follower.frames):
            self.scene._broadcast_move(world, player, include_self=True)
            follower.last, follower.frames = now, 0

    def tick(self, delta: float) -> None:
        if delta <= 0:
            return
        now_unix = int(self.scene.connection_holds.unix_clock())
        if now_unix != self._last_hosted_recheck_second:
            self._last_hosted_recheck_second = now_unix
            for player_id in tuple(self.intents):
                player = self._player(player_id)
                if (player is not None and self._may_follow(player_id) and not self.driven(player_id)
                        and (player_id + now_unix) % 15 == 0
                        and self.scene.connection_holds.placement_eligible(player)):
                    self.refresh(player)
        for leader_id, group in tuple(self._formations.items()):
            world = group.world
            leader = world.players.get(leader_id)
            if leader is None or self._leaving(leader):
                self._dissolve(leader_id, _LEADER_GONE)
                continue
            for member in group.trail.members:
                player = world.players.get(member.player_id)
                if player is None or self._leaving(player):
                    self._detach(member.player_id, _LEAVING)
            if not group.trail.members:
                continue
            if self._held(leader):
                for member in group.trail.members:
                    self._motion(world, world.players[member.player_id], self._followers[member.player_id], ZERO)
                continue
            position = leader.transform.position
            if horizontal_distance(group.trail.trail.head, position) > MAX_LEADER_JUMP:
                members = group.trail.members
                group.trail = TeamFollowFormation(position, style=group.trail.style)
                for member in members:
                    player = world.players[member.player_id]
                    self._place(group, player, leader, member.join_seq,
                                horizontal_distance(position, player.transform.position) <= _REGROUP_DISTANCE)
                continue
            for member in group.trail.members:
                group.trail.set_suspended(member.player_id, self._held(world.players[member.player_id]))

            missing_navigation = self.scene._missing_required_navigation(world)
            for step in group.trail.tick(position, delta, self._walkable(world)):
                player, follower = world.players[step.player_id], self._followers[step.player_id]
                if step.suspended:
                    self._motion(world, player, follower, ZERO)
                elif step.placed:
                    if not self.scene.teleport(world, player, step.position, leader.transform.rotation,
                                               reason=_REGROUP_TELEPORT):
                        self._detach(step.player_id, _LEFT)
                        continue
                    follower.last, follower.frames = TeamFollowBroadcastState(), 0
                elif step.moved:
                    if missing_navigation:
                        self._detach(step.player_id, _LEFT)
                        continue
                    previous = player.transform.position
                    position = step.position
                    if world.nav is not None and world.nav.mask is not None:
                        # 侧翼走不通时往路上退由队形层决定，它要记住人实际站在哪；这里只做写位置前的最后一验。
                        walkable, position = world.nav.validate_move(previous, position)
                        if not walkable or position is None:
                            self._detach(step.player_id, _LEFT)
                            continue
                    self.scene._move_position(world, player, position)
                    self._motion(world, player, follower, tuple((b - a) / delta for a, b in zip(previous, position)))
                else:
                    self._motion(world, player, follower, ZERO)

        for player_id, (leader_id, since) in tuple(self._await_leader.items()):
            leader = self._player(leader_id)
            if leader is None or not self._leaving(leader):
                del self._await_leader[player_id]
                player = self._player(player_id)
                if player is not None and player_id in self.intents and not self._leaving(player):
                    self.refresh(player)
            elif (self.scene.current_frame - since) & FRAME_MASK >= _AWAIT_LEADER_FRAMES:
                del self._await_leader[player_id]

    async def close(self) -> None:
        self._closing = True
        tasks = tuple(self._tasks.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for schedule in self._reads.values():
            if schedule.timer is not None:
                schedule.timer.cancel()
        self._reads.clear()
        self._pending.clear()
        self._await_leader.clear()
