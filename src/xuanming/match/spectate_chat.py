"""局外人观战交流模式 V1（587 SendBattleSpectateChat / 588 PullBattleSpectateChat）。

对齐 C++/Go 仓 ``go/match/internal/spectatechat/hub.go``、``logic/spectate_chat_policy.go`` 与
``logic/spectate_chat_logic.go``：
- 开局冻结策略矩阵：显式覆盖全部 MatchMode，未知模式 fail-closed 禁止；关闭交流绝不影响正常观战可见性；
- 全房唯一公开室：按参战者集合由服务端权威标注 ``PARTICIPANT`` / ``SPECTATOR`` 角色；
- 自由文本强制经过 ContentGuard 审核（fail-closed：不可达拒发，敏感词拒发，辱骂打码后放行）；
- 单房有界 60 条环形队列、单人差异化冷却（参战者 2s / 观战者 4s）、单房每秒总流速上限（默认 8 条/秒）、
  终局关闭后保留消息供尾帧增量拉取并拒收新发言。
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field, replace
from enum import IntEnum

from google.protobuf.message import DecodeError, Message

from ..content_guard.engine import Engine as ContentGuardEngine, SceneClass, Verdict as GuardVerdict
from ..protocol import Protocol
from .config import SpectateChatConfig
from .errors import (
    ERR_INVALID_PARAMETER,
    ERR_MATCH_BATTLE_NOT_WATCHABLE,
    ERR_MATCH_INTERNAL,
    ERR_MATCH_SPECTATE_CHAT_CHECK_UNAVAILABLE,
    ERR_MATCH_SPECTATE_CHAT_CONTENT_REJECTED,
    ERR_MATCH_SPECTATE_CHAT_COOLDOWN,
    ERR_MATCH_SPECTATE_CHAT_DISABLED,
    ERR_MATCH_SPECTATE_CHAT_ENDED,
    ERR_MATCH_SPECTATE_CHAT_ROOM_BUSY,
    set_tip,
)
from .model import (
    BATTLE_ACTIVITY_KIND_GUILD_WAR,
    MODE_1V1,
    MODE_3V3,
    MODE_5V5,
    MODE_GUILD_WAR_PVP,
    MODE_GUILD_WAR_SIEGE,
    MODE_JIANGHU_DUEL,
    MODE_POLARITY_5V5,
    MODE_PVE_SOLO,
    MODE_PVE_TEAM,
    MODE_PVP_CHALLENGE,
    MODE_PVP_TEAM,
    MODE_SEASON_TOURNAMENT,
    MODE_SKILL_CLONE,
    MODE_UNSPECIFIED,
    SPECTATE_VISIBILITY_PUBLIC,
    CallerIdentity,
    formation_outcome_decided,
)
from .spectate_cheer import FEED_CACHE_TTL_SEC, ROOM_CACHE_TTL_SEC, SpectateRoomCache
from .store import MatchStore

logger = logging.getLogger(__name__)

# -- 常量与枚举（与 proto/match/match_service.proto & player_comp.proto 对齐）------------------------

RING_LIMIT = 60
DEFAULT_PULL_LIMIT = 20
MAX_SENDER_NAME_RUNES = 16
MEM_IDLE_TTL_MS = 2 * 3600 * 1000
ROOM_TTL_SEC = 3600 + 120 + 60  # 最长的一局 + 成局工作租约 + 余量
CLOSED_GRACE_SEC = 120  # 封房后消息再留这么久，供观众拉尾帧
MEM_COOLDOWN_PRUNE_THRESHOLD = 1024

# eSpectateChatPreference
SPECTATE_CHAT_PREF_UNSPECIFIED = 0
SPECTATE_CHAT_PREF_ALLOW = 1
SPECTATE_CHAT_PREF_FORBID = 2

# BattleSpectateChatRole
SPECTATE_CHAT_ROLE_UNSPECIFIED = 0
SPECTATE_CHAT_ROLE_PARTICIPANT = 1
SPECTATE_CHAT_ROLE_SPECTATOR = 2


class SpectateChatGuardVerdict(IntEnum):
    """内容安全审核裁决（对应 Go contentguard.Verdict）。"""

    PASS = 1
    MASKED = 2
    REJECT = 3
    UNAVAILABLE = 4


@dataclass(frozen=True, slots=True)
class SpectateChatGuardResult:
    """单次文本审核结果。"""

    verdict: SpectateChatGuardVerdict
    masked: str = ""


SpectateChatGuardFn = Callable[
    [int, str],
    SpectateChatGuardResult | Awaitable[SpectateChatGuardResult],
]
DisplayNameLookupFn = Callable[[int], Awaitable[str]]


def adapt_content_guard_engine(engine: ContentGuardEngine) -> SpectateChatGuardFn:
    """将内置 ``content_guard.Engine`` 适配为观战交流审核回调（CHAT 场景大类）。"""

    def _check(player_id: int, text: str) -> SpectateChatGuardResult:
        res = engine.check(SceneClass.CHAT, text)
        if res.verdict == GuardVerdict.PASS:
            return SpectateChatGuardResult(SpectateChatGuardVerdict.PASS)
        if res.verdict == GuardVerdict.MASKED:
            return SpectateChatGuardResult(SpectateChatGuardVerdict.MASKED, masked=res.masked)
        return SpectateChatGuardResult(SpectateChatGuardVerdict.REJECT)

    return _check


# -- 开局冻结策略矩阵（对齐 Go spectate_chat_policy.go）---------------------------------------------


class SpectateChatModeRule(IntEnum):
    """各 MatchMode 对应的观战交流裁决规则。"""

    FORBID = 0
    PVE_SOLO = 1
    PVE_TEAM = 2
    PVP_ALL_HUMANS = 3
    PVP_TEAM = 4
    TOURNAMENT = 5


_MODE_RULES: dict[int, SpectateChatModeRule] = {
    MODE_PVE_SOLO: SpectateChatModeRule.PVE_SOLO,
    MODE_PVE_TEAM: SpectateChatModeRule.PVE_TEAM,
    MODE_PVP_CHALLENGE: SpectateChatModeRule.PVP_ALL_HUMANS,
    MODE_JIANGHU_DUEL: SpectateChatModeRule.PVP_ALL_HUMANS,
    MODE_PVP_TEAM: SpectateChatModeRule.PVP_TEAM,
    MODE_SKILL_CLONE: SpectateChatModeRule.PVP_TEAM,
    MODE_GUILD_WAR_PVP: SpectateChatModeRule.PVP_TEAM,
    MODE_GUILD_WAR_SIEGE: SpectateChatModeRule.PVP_TEAM,
    MODE_SEASON_TOURNAMENT: SpectateChatModeRule.TOURNAMENT,
    MODE_1V1: SpectateChatModeRule.FORBID,
    MODE_3V3: SpectateChatModeRule.FORBID,
    MODE_5V5: SpectateChatModeRule.FORBID,
    MODE_POLARITY_5V5: SpectateChatModeRule.FORBID,
    MODE_UNSPECIFIED: SpectateChatModeRule.FORBID,
}


def spectate_chat_rule_of_mode(mode: int) -> tuple[SpectateChatModeRule, bool]:
    """为每个 MatchMode 显式表态；未登记模式返回 ``(FORBID, False)``（fail-closed）。"""
    rule = _MODE_RULES.get(int(mode))
    if rule is None:
        return SpectateChatModeRule.FORBID, False
    return rule, True


def resolve_player_spectate_chat_allow(pref: int, default_allow: bool) -> bool:
    """解析单个玩家的个人观战交流偏好。"""
    p = int(pref)
    if p == SPECTATE_CHAT_PREF_ALLOW:
        return True
    if p == SPECTATE_CHAT_PREF_FORBID:
        return False
    return bool(default_allow)


def _all_humans_allow(humans: Sequence[Message], default_allow: bool) -> bool:
    for snap in humans:
        if not resolve_player_spectate_chat_allow(int(getattr(snap, "spectate_chat_pref", 0)), default_allow):
            return False
    return True


def _team_captains_allow(humans: Sequence[Message], default_allow: bool) -> bool:
    """按队伍找显式队长；某队无显式队长标记时回退检查该队全部真人（fail-closed）。"""
    by_team: dict[int, list[Message]] = {}
    for snap in humans:
        by_team.setdefault(int(getattr(snap, "team_index", 0)), []).append(snap)
    for members in by_team.values():
        found_captain = False
        for snap in members:
            if bool(getattr(snap, "is_team_captain", False)):
                found_captain = True
                if not resolve_player_spectate_chat_allow(
                    int(getattr(snap, "spectate_chat_pref", 0)), default_allow
                ):
                    return False
        if not found_captain and not _all_humans_allow(members, default_allow):
            return False
    return True


def spectate_chat_enabled_for_battle(
    cfg: SpectateChatConfig,
    mode: int,
    visibility: int,
    activity: Message | None,
    players: Sequence[Message],
) -> bool:
    """在 Gather 建房时一次性裁决本场战斗是否开放「局外人观战交流」。"""
    if not cfg.is_enabled or int(visibility) != SPECTATE_VISIBILITY_PUBLIC:
        return False
    if activity is not None:
        kind = int(getattr(activity, "kind", 0))
        if kind != 0 and kind != BATTLE_ACTIVITY_KIND_GUILD_WAR:
            return False
    rule, decided = spectate_chat_rule_of_mode(mode)
    if not decided or rule == SpectateChatModeRule.FORBID:
        return False

    default_allow = cfg.default_allows_when_unset
    humans = [p for p in players if p is not None and not bool(getattr(p, "ai_controlled", False))]
    if not humans:
        return False

    if rule == SpectateChatModeRule.PVE_SOLO:
        return resolve_player_spectate_chat_allow(int(getattr(humans[0], "spectate_chat_pref", 0)), default_allow)
    if rule == SpectateChatModeRule.PVE_TEAM:
        for snap in humans:
            if bool(getattr(snap, "is_team_captain", False)):
                return resolve_player_spectate_chat_allow(
                    int(getattr(snap, "spectate_chat_pref", 0)), default_allow
                )
        return resolve_player_spectate_chat_allow(int(getattr(humans[0], "spectate_chat_pref", 0)), default_allow)
    if rule == SpectateChatModeRule.PVP_ALL_HUMANS:
        return _all_humans_allow(humans, default_allow)
    if rule == SpectateChatModeRule.PVP_TEAM:
        if cfg.team_pvp_captain_only:
            return _team_captains_allow(humans, default_allow)
        return _all_humans_allow(humans, default_allow)
    if rule == SpectateChatModeRule.TOURNAMENT:
        if not cfg.is_tournament_enabled:
            return False
        if cfg.team_pvp_captain_only:
            return _team_captains_allow(humans, default_allow)
        return _all_humans_allow(humans, default_allow)
    return False


# -- 有界环形缓冲与限流中枢（对齐 Go spectatechat/hub.go）-------------------------------------------


def sanitize_sender_name(raw: str) -> str:
    """截断发言者公开展示名（最多 16 个字符）。缺名字就下发空串，客户端按 role 显示本地化占位。"""
    return (raw or "").strip()[:MAX_SENDER_NAME_RUNES]


@dataclass(frozen=True, slots=True)
class SpectateChatSendResult:
    """单次发送尝试的原子裁决结果。"""

    message: Message | None = None
    cooldown_until_ms: int = 0
    hit_cooldown: bool = False
    hit_room_busy: bool = False
    room_closed: bool = False


@dataclass(frozen=True, slots=True)
class SpectateChatFeed:
    """一场交流室此刻的近期消息（``seq`` 升序）与封房标记；多个请求共用同一份，只读。"""

    messages: tuple[Message, ...] = ()
    closed: bool = False

    @property
    def latest_seq(self) -> int:
        return self.messages[-1].seq if self.messages else 0

    def after(self, after_seq: int, limit: int) -> list[Message]:
        """``seq`` 更大的消息里最近的 ``limit`` 条；不填时首次拉取给 ``DEFAULT_PULL_LIMIT`` 条，增量拉取给全部。"""
        if limit <= 0 and after_seq == 0:
            limit = DEFAULT_PULL_LIMIT
        elif not 0 < limit <= RING_LIMIT:
            limit = RING_LIMIT
        return [message for message in self.messages if message.seq > after_seq][-limit:]


@dataclass(slots=True)
class _ChatRoom:
    next_seq: int = 0
    last_active_ms: int = 0
    closed: bool = False
    rate_sec: int = 0
    rate_count: int = 0
    messages: list[Message] = field(default_factory=list)
    cooldowns: dict[int, int] = field(default_factory=dict)


class MemorySpectateChatHub:
    """单进程与单测用的内存双生体，语义同 ``RedisSpectateChatHub``。"""

    def __init__(self) -> None:
        self._rooms: dict[int, _ChatRoom] = {}

    async def send(
        self, battle_id: int, message: Message, *, ttl_sec: int, cooldown_ms: int, room_rate_limit: int
    ) -> SpectateChatSendResult:
        now_ms, player_id = message.created_ms, message.sender_player_id
        if len(self._rooms) >= 64:
            self._rooms = {k: r for k, r in self._rooms.items() if now_ms - r.last_active_ms < MEM_IDLE_TTL_MS}
        room = self._rooms.setdefault(battle_id, _ChatRoom())
        if room.closed:
            return SpectateChatSendResult(room_closed=True)
        room.last_active_ms = now_ms
        until = room.cooldowns.get(player_id, 0)
        if until > now_ms:
            return SpectateChatSendResult(cooldown_until_ms=until, hit_cooldown=True)
        if room.rate_sec != now_ms // 1000:
            room.rate_sec, room.rate_count = now_ms // 1000, 0
        if room.rate_count >= room_rate_limit:
            return SpectateChatSendResult(hit_room_busy=True)
        room.rate_count += 1
        room.next_seq += 1
        message.seq = room.next_seq
        room.messages = [*room.messages, message][-RING_LIMIT:]
        room.cooldowns[player_id] = now_ms + cooldown_ms
        if len(room.cooldowns) > MEM_COOLDOWN_PRUNE_THRESHOLD:
            room.cooldowns = {pid: u for pid, u in room.cooldowns.items() if u > now_ms}
        return SpectateChatSendResult(message=message, cooldown_until_ms=now_ms + cooldown_ms)

    async def feed(self, battle_id: int) -> SpectateChatFeed:
        room = self._rooms.get(battle_id)
        return SpectateChatFeed(tuple(room.messages), room.closed) if room is not None else SpectateChatFeed()

    async def cooldown(self, battle_id: int, player_id: int, now_ms: int) -> int:
        room = self._rooms.get(battle_id)
        until = room.cooldowns.get(player_id, 0) if room is not None else 0
        return until if until > now_ms else 0

    async def mark_ended(self, battle_id: int) -> None:
        room = self._rooms.get(battle_id)
        if room is not None:
            room.closed = True


class RedisSpectateChatHub:
    """各副本共用的交流室。一场的五个键共用 hash tag ``{battle_id}``，在一段 Lua 里原子更新。"""

    # KEYS: 1=seq 2=近期消息(list，元素是 "<seq>:<消息原件>") 3=个人冷却(hash) 4=每秒总流速 5=封房标记
    # ARGV: 1=现在 2=冷却毫秒 3=玩家 4=每秒总条数上限 5=保留秒数 6=近期消息条数上限 7=消息原件
    # 返回 {0, 新 seq} 成功 / {1, 冷却结束时刻} / {2, 0} 本秒说话的人太多 / {3, 0} 已封房
    _SEND_LUA = """
if redis.call('EXISTS', KEYS[5]) == 1 then
  return {3, 0}
end
local nowMs = tonumber(ARGV[1])
local cooldownMs = tonumber(ARGV[2])
local playerId = ARGV[3]
local roomLimit = tonumber(ARGV[4])
local ttlSec = tonumber(ARGV[5])
local ringLimit = tonumber(ARGV[6])
local payload = ARGV[7]

local prevUntil = tonumber(redis.call('HGET', KEYS[3], playerId) or '0')
if prevUntil > nowMs then
  return {1, prevUntil}
end

local nowSec = math.floor(nowMs / 1000)
local rateRaw = redis.call('GET', KEYS[4])
local rateSec = 0
local rateCount = 0
if rateRaw then
  local sep = string.find(rateRaw, ':', 1, true)
  if sep then
    rateSec = tonumber(string.sub(rateRaw, 1, sep - 1)) or 0
    rateCount = tonumber(string.sub(rateRaw, sep + 1)) or 0
  end
end
if rateSec == nowSec then
  if rateCount >= roomLimit then
    return {2, 0}
  end
  rateCount = rateCount + 1
else
  rateSec = nowSec
  rateCount = 1
end
redis.call('SET', KEYS[4], tostring(rateSec) .. ':' .. tostring(rateCount), 'EX', ttlSec)

local nextUntil = nowMs + cooldownMs
redis.call('HSET', KEYS[3], playerId, tostring(nextUntil))
redis.call('EXPIRE', KEYS[3], ttlSec)

local seq = redis.call('INCR', KEYS[1])
redis.call('EXPIRE', KEYS[1], ttlSec)

redis.call('RPUSH', KEYS[2], tostring(seq) .. ':' .. payload)
redis.call('LTRIM', KEYS[2], -ringLimit, -1)
redis.call('EXPIRE', KEYS[2], ttlSec)
return {0, seq}
"""

    def __init__(self, redis, protocol: Protocol) -> None:
        self._redis = redis  # decode_responses=False：消息原件是二进制
        self._protocol = protocol

    @staticmethod
    def _key(name: str, battle_id: int) -> str:
        return f"spectate:chat:{name}:{{{battle_id}}}"

    async def send(
        self, battle_id: int, message: Message, *, ttl_sec: int, cooldown_ms: int, room_rate_limit: int
    ) -> SpectateChatSendResult:
        keys = [self._key(name, battle_id) for name in ("seq", "msgs", "cd", "rate", "closed")]
        status, value = await self._redis.eval(
            self._SEND_LUA, len(keys), *keys, message.created_ms, cooldown_ms, message.sender_player_id, room_rate_limit,
            ttl_sec, RING_LIMIT, message.SerializeToString(),
        )
        if status == 0:
            message.seq = value
            return SpectateChatSendResult(message=message, cooldown_until_ms=message.created_ms + cooldown_ms)
        return SpectateChatSendResult(
            cooldown_until_ms=value, hit_cooldown=status == 1, hit_room_busy=status == 2, room_closed=status == 3
        )

    async def feed(self, battle_id: int) -> SpectateChatFeed:
        entries, closed = await asyncio.gather(
            self._redis.lrange(self._key("msgs", battle_id), 0, -1), self._redis.exists(self._key("closed", battle_id))
        )
        messages = []
        for entry in entries:
            seq, _, payload = entry.partition(b":")
            message = self._protocol.parse("match.BattleSpectateChatMessage", payload)
            message.seq = int(seq)
            messages.append(message)
        return SpectateChatFeed(tuple(messages), bool(closed))

    async def cooldown(self, battle_id: int, player_id: int, now_ms: int) -> int:
        until = int(await self._redis.hget(self._key("cd", battle_id), str(player_id)) or 0)
        return until if until > now_ms else 0

    async def mark_ended(self, battle_id: int) -> None:
        await self._redis.set(self._key("closed", battle_id), 1, ex=CLOSED_GRACE_SEC)
        for name in ("msgs", "seq", "cd", "rate"):
            await self._redis.expire(self._key(name, battle_id), CLOSED_GRACE_SEC)


# -- 房间事实加载与 587/588 业务逻辑（对齐 Go spectate_chat_logic.go）--------------------------------


@dataclass(frozen=True, slots=True)
class SpectateChatRoomInfo:
    """从权威成局原件提取的不可变房间事实，观战交流与喝彩共用。"""

    battle_id: int
    visibility: int
    chat_enabled: bool
    ended: bool
    deadline_ms: int
    participants: frozenset[int]
    tournament: bool = False  # 锦标赛对局（含热身），只有它能喝彩


RoomLoaderFn = Callable[[int, int], Awaitable[SpectateChatRoomInfo | None]]


def _is_valid_utf8_text(text: str) -> bool:
    try:
        text.encode("utf-8")
        return True
    except UnicodeEncodeError:
        return False


class SpectateChatManager:
    """承载 587 SendBattleSpectateChat 与 588 PullBattleSpectateChat 权威业务逻辑。"""

    def __init__(
        self,
        protocol: Protocol,
        store: MatchStore,
        config: SpectateChatConfig | None = None,
        *,
        hub: MemorySpectateChatHub | RedisSpectateChatHub | None = None,
        content_guard: SpectateChatGuardFn | None = None,
        display_name_lookup: DisplayNameLookupFn | None = None,
        room_loader: RoomLoaderFn | None = None,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self.config = config if config is not None else SpectateChatConfig()
        self.hub = hub if hub is not None else MemorySpectateChatHub()
        self.content_guard = content_guard
        self.display_name_lookup = display_name_lookup
        self.room_loader = room_loader
        self._clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
        self._rooms = SpectateRoomCache(ROOM_CACHE_TTL_SEC)
        self._feeds = SpectateRoomCache(FEED_CACHE_TTL_SEC)

    def _now_ms(self) -> int:
        return int(self._clock_ms())

    async def mark_battle_ended(self, battle_id: int) -> None:
        """终局或回收时封房，尽力而为：没封成也只到成局记录上的终局、截止时刻为止。"""
        try:
            await self.hub.mark_ended(battle_id)
        except Exception:
            logger.warning("match spectate_chat close failed battle_id=%d", battle_id, exc_info=True)

    async def load_room(self, battle_id: int, now_ms: int) -> SpectateChatRoomInfo | None:
        """读房间事实，经本副本的 2 秒缓存；缓存里的终局标记可能旧，截止时刻按本次调用的时刻再判一次。"""
        room = await self._rooms.load(battle_id, lambda: self._read_room(battle_id, now_ms))
        if room is not None and not room.ended and 0 < room.deadline_ms < now_ms:
            return replace(room, ended=True)
        return room

    async def _read_room(self, battle_id: int, now_ms: int) -> SpectateChatRoomInfo | None:
        if self.room_loader is not None:
            return await self.room_loader(battle_id, now_ms)
        formation = await self.store.get_formation(battle_id)
        if formation is None or not formation.create_request:
            return None
        try:
            create_req = self.protocol.parse("CreateBattleRequest", bytes(formation.create_request))
        except DecodeError:
            return None
        participants = frozenset(
            int(p.player_id)
            for p in create_req.players
            if not bool(getattr(p, "ai_controlled", False)) and int(p.player_id) != 0
        )
        deadline_ms = int(getattr(formation, "deadline_ms", 0))
        ended = formation_outcome_decided(formation) or (deadline_ms > 0 and now_ms > deadline_ms)
        return SpectateChatRoomInfo(
            battle_id=int(formation.battle_id),
            visibility=int(getattr(create_req, "spectate_visibility", 0)),
            chat_enabled=bool(getattr(create_req, "spectate_chat_enabled", False)),
            ended=ended,
            deadline_ms=deadline_ms,
            participants=participants,
            tournament=int(create_req.match_mode) == MODE_SEASON_TOURNAMENT,
        )

    async def _check_content(self, player_id: int, text: str) -> SpectateChatGuardResult:
        if self.content_guard is None:
            return SpectateChatGuardResult(SpectateChatGuardVerdict.PASS)
        try:
            res = self.content_guard(player_id, text)
            if inspect.isawaitable(res):
                res = await res
            if isinstance(res, SpectateChatGuardResult):
                return res
            return SpectateChatGuardResult(SpectateChatGuardVerdict.UNAVAILABLE)
        except Exception:
            logger.warning("match spectate_chat content_guard check failed player_id=%d", player_id, exc_info=True)
            return SpectateChatGuardResult(SpectateChatGuardVerdict.UNAVAILABLE)

    async def send_chat(self, caller: CallerIdentity, request: Message) -> Message:
        """587 SendBattleSpectateChat：校验开关/终局/文本审核/冷却/流速并落盘到有界环形队列。"""
        now_ms = self._now_ms()
        battle_id = int(getattr(request, "battle_id", 0))
        resp = self.protocol.message(
            "match.SendBattleSpectateChatResponse",
            battle_id=battle_id,
            server_time_ms=now_ms,
        )
        if caller.player_id <= 0:
            return set_tip(resp, ERR_MATCH_INTERNAL)

        cfg = self.config
        raw_content = str(getattr(request, "content", ""))
        trimmed = raw_content.strip()
        if (
            battle_id <= 0
            or not trimmed
            or not _is_valid_utf8_text(trimmed)
            or len(trimmed.encode("utf-8")) > cfg.effective_max_content_bytes
        ):
            return set_tip(resp, ERR_INVALID_PARAMETER)

        if not cfg.is_enabled:
            resp.enabled = False
            return set_tip(resp, ERR_MATCH_SPECTATE_CHAT_DISABLED)

        try:
            room = await self.load_room(battle_id, now_ms)
        except Exception:
            logger.error("match spectate_chat load formation failed battle_id=%d", battle_id, exc_info=True)
            return set_tip(resp, ERR_MATCH_INTERNAL)

        if room is None:
            resp.battle_ended = True
            return set_tip(resp, ERR_MATCH_BATTLE_NOT_WATCHABLE)

        if room.visibility != SPECTATE_VISIBILITY_PUBLIC or not room.chat_enabled:
            resp.enabled = False
            resp.battle_ended = room.ended
            return set_tip(resp, ERR_MATCH_SPECTATE_CHAT_DISABLED)

        if room.ended:
            resp.enabled = True
            resp.battle_ended = True
            return set_tip(resp, ERR_MATCH_SPECTATE_CHAT_ENDED)

        # 自由文本强制走 ContentGuard 审核（fail-closed）
        final_content = trimmed
        guard_res = await self._check_content(caller.player_id, trimmed)
        if guard_res.verdict == SpectateChatGuardVerdict.PASS:
            pass
        elif guard_res.verdict == SpectateChatGuardVerdict.MASKED:
            masked = guard_res.masked
            if (
                not masked.strip()
                or not _is_valid_utf8_text(masked)
                or len(masked.encode("utf-8")) > cfg.effective_max_content_bytes
            ):
                resp.enabled = True
                return set_tip(resp, ERR_MATCH_SPECTATE_CHAT_CONTENT_REJECTED)
            final_content = masked
        elif guard_res.verdict == SpectateChatGuardVerdict.UNAVAILABLE:
            resp.enabled = True
            return set_tip(resp, ERR_MATCH_SPECTATE_CHAT_CHECK_UNAVAILABLE)
        else:
            resp.enabled = True
            return set_tip(resp, ERR_MATCH_SPECTATE_CHAT_CONTENT_REJECTED)

        if caller.player_id in room.participants:
            role = SPECTATE_CHAT_ROLE_PARTICIPANT
            cooldown_ms = cfg.effective_participant_cooldown_ms
        else:
            role = SPECTATE_CHAT_ROLE_SPECTATOR
            cooldown_ms = cfg.effective_spectator_cooldown_ms

        sender_name = ""
        if self.display_name_lookup is not None:
            try:
                sender_name = await self.display_name_lookup(caller.player_id)
            except Exception:
                logger.warning(
                    "match spectate_chat lookup sender name failed player_id=%d", caller.player_id, exc_info=True
                )

        ttl_sec = ROOM_TTL_SEC
        if room.deadline_ms > now_ms:
            ttl_sec = min(ttl_sec, (room.deadline_ms - now_ms) // 1000 + 300)
        message = self.protocol.message(
            "match.BattleSpectateChatMessage", sender_player_id=caller.player_id, sender_name=sanitize_sender_name(sender_name),
            role=role, content=final_content, created_ms=now_ms,
        )
        resp.enabled = True
        try:
            send_res = await self.hub.send(
                battle_id, message, ttl_sec=ttl_sec, cooldown_ms=cooldown_ms,
                room_rate_limit=cfg.effective_room_rate_limit_per_sec,
            )
        except Exception:
            logger.error("match spectate_chat send failed battle_id=%d", battle_id, exc_info=True)
            return set_tip(resp, ERR_MATCH_INTERNAL)
        if send_res.room_closed:
            resp.battle_ended = True
            return set_tip(resp, ERR_MATCH_SPECTATE_CHAT_ENDED)
        if send_res.hit_cooldown:
            resp.cooldown_until_ms = send_res.cooldown_until_ms
            return set_tip(resp, ERR_MATCH_SPECTATE_CHAT_COOLDOWN)
        if send_res.hit_room_busy:
            return set_tip(resp, ERR_MATCH_SPECTATE_CHAT_ROOM_BUSY)

        resp.battle_ended = False
        resp.cooldown_until_ms = send_res.cooldown_until_ms
        if send_res.message is not None:
            resp.message.CopyFrom(send_res.message)
        return resp

    async def pull_chat(self, caller: CallerIdentity, request: Message) -> Message:
        """588 PullBattleSpectateChat：按 ``seq > after_seq`` 增量拉取观战交流消息。"""
        now_ms = self._now_ms()
        battle_id = int(getattr(request, "battle_id", 0))
        resp = self.protocol.message(
            "match.PullBattleSpectateChatResponse",
            battle_id=battle_id,
            server_time_ms=now_ms,
        )
        if battle_id <= 0:
            return set_tip(resp, ERR_INVALID_PARAMETER)

        cfg = self.config
        if not cfg.is_enabled:
            resp.enabled = False
            return resp

        try:
            room = await self.load_room(battle_id, now_ms)
        except Exception:
            logger.error("match spectate_chat pull load formation failed battle_id=%d", battle_id, exc_info=True)
            return set_tip(resp, ERR_MATCH_INTERNAL)

        if room is None:
            resp.battle_ended = True
            return set_tip(resp, ERR_MATCH_BATTLE_NOT_WATCHABLE)

        if room.visibility != SPECTATE_VISIBILITY_PUBLIC or not room.chat_enabled:
            resp.enabled = False
            resp.battle_ended = room.ended
            return resp

        resp.enabled = True
        resp.battle_ended = room.ended
        after_seq = int(request.after_seq)
        try:
            feed = await self._feeds.load(battle_id, lambda: self.hub.feed(battle_id))
            # 本人的冷却只在刚进场时读：之后每次发言的应答都带着它，客户端自己倒数；还没人说过话就没有人在冷却
            if after_seq == 0 and feed.messages:
                resp.cooldown_until_ms = await self.hub.cooldown(battle_id, caller.player_id, now_ms)
        except Exception:
            logger.error("match spectate_chat pull failed battle_id=%d", battle_id, exc_info=True)
            return set_tip(resp, ERR_MATCH_INTERNAL)
        resp.battle_ended = room.ended or feed.closed
        resp.latest_seq = feed.latest_seq
        resp.messages.extend(feed.after(after_seq, int(request.limit)))
        return resp
