"""参战名单规则：谁能被点、双方各上哪几个人、谁能被发追杀令，以及反复打同一个人怎么数。

规则见 C++ 仓 `docs/planning/guild-play-v2.md` §2.1，取舍见 `docs/planning/guild-play-v2-implementation-plan.md`
「参战名单规则」，逐条对照 `go/guild/internal/logic/war_roster.go`。这里全是纯函数，要用的事实由 `war` 一次读齐再传进来。
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import Enum, auto
from itertools import product

from google.protobuf.message import Message

from .errors import (
    ERR_GUILD_WAR_BOUNTY_INVALID_TARGET,
    ERR_GUILD_WAR_LEVEL_TOO_LOW,
    ERR_GUILD_WAR_SAFE_ZONE,
    ERR_GUILD_WAR_SAME_GUILD,
    ERR_GUILD_WAR_SELF_PEACE_MODE,
    ERR_GUILD_WAR_SERVICE_BUSY,
    ERR_GUILD_WAR_TARGET_IN_BATTLE,
    ERR_GUILD_WAR_TARGET_OFFLINE,
    ERR_GUILD_WAR_TARGET_PEACE_MODE,
    ERR_GUILD_WAR_TARGET_PROTECTED,
    ERR_GUILD_WAR_TEAM_INVALID,
    ERR_GUILD_WAR_TEAM_SIZE_EXCEEDS_ROAD_LIMIT,
    ERR_MATCH_ALREADY_QUEUED,
    ERR_MATCH_IN_BATTLE,
    ERR_MATCH_NOT_IN_SCENE,
    ERR_TEAM_NOT_LEADER,
    GuildWarRejectedError,
)
from .model import (
    ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE,
    ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY,
    ACTIVITY_BATTLE_REJECT_MEMBER_OFFLINE,
    BATTLE_OUTCOME_SIDE_A_WIN,
    BATTLE_OUTCOME_SIDE_B_WIN,
    MS_PER_DAY,
)
from .war_rows import WarBattleRow
from .war_rules import TARGET_KIND_BOUNTY, TARGET_KIND_FIELD_PLAYER, BattleSummary
from .war_world import PlayerScene

BOUNTY_GRIEVANCE_WINDOW_MS = MS_PER_DAY  # 近多久里打赢过本帮的人能被本帮发追杀令；仇敌录也只看这么久


# -- 一名玩家的参战资格 ------------------------------------------------------------------------------


class LevelGate(Enum):
    """一名玩家的等级对照参战门槛。没读到单独算一种：既不能当他够格，也不能当他不够格。"""

    UNREAD = auto()
    TOO_LOW = auto()
    REACHED = auto()


@dataclass(frozen=True, slots=True)
class WarPlayer:
    """判一名玩家能不能参战要用到的全部事实。"""

    guild_id: int = 0  # 0 = 没入帮
    same_zone: bool = False  # 他的帮和发起人的帮同区（合服后按最终区）
    level: LevelGate = LevelGate.UNREAD
    peace: bool = False
    open_challenge: bool = False  # 挂牌迎战
    protect_until_ms: int = 0
    battle_id: int = 0  # 0 = 没在打
    scene: PlayerScene = PlayerScene()
    leyline_id: int = 0  # 正站在本区哪座灵脉的图上，0 = 不在

    @property
    def challengeable_remotely(self) -> bool:
        """能不能隔空点他：挂着「迎战」的，或者带着战意站在本区灵脉图上的可以；其余的人只能在身边当面点。"""
        return self.scene.online and not self.peace and (self.open_challenge or self.leyline_id != 0)

    @property
    def exempt(self) -> bool:
        """规则不许把他拖进帮战：没入帮、没到等级门槛，或者开着和平免战。"""
        return not self.guild_id or self.level is LevelGate.TOO_LOW or self.peace


def war_self_tip(myself: WarPlayer) -> int:
    """发起人自己能不能开战，0 = 能。

    「你正在战斗中」「请先进入场景」借匹配服的提示码：帮战自己的码说的都是「目标」，回给他等于把他自己说成对手，
    客户端还会弹出「去观战」。
    """
    if myself.battle_id:
        return ERR_MATCH_IN_BATTLE
    if not myself.scene.online:
        return ERR_MATCH_NOT_IN_SCENE
    if myself.peace:
        return ERR_GUILD_WAR_SELF_PEACE_MODE
    if myself.level is LevelGate.TOO_LOW:
        return ERR_GUILD_WAR_LEVEL_TOO_LOW
    if myself.level is LevelGate.UNREAD:
        return ERR_GUILD_WAR_SERVICE_BUSY
    return 0


def war_target_tip(kind: int, myself: WarPlayer, target: WarPlayer, now_ms: int) -> int:
    """`myself` 能不能按 `kind` 点中 `target`，0 = 能。只看被点的这一个人，他的队友由 `defenders_of` 判。

    当面点：两人在同一条分线上，都不在主城。
    追杀榜：目标不在主城；要么追到了同一条分线上，要么他正开着能隔空点的状态。
    面板点人、一键开战与约战直打：目标正开着能隔空点的状态，站在哪里都行。
    """
    if target.guild_id and target.guild_id == myself.guild_id:
        return ERR_GUILD_WAR_SAME_GUILD
    if not (target.scene.online and target.guild_id and target.same_zone) or target.level is LevelGate.TOO_LOW:
        return ERR_GUILD_WAR_TARGET_OFFLINE  # 这个码的意思是「已离线或不在可挑战状态」
    if target.level is LevelGate.UNREAD:
        return ERR_GUILD_WAR_SERVICE_BUSY
    if target.peace:
        return ERR_GUILD_WAR_TARGET_PEACE_MODE

    same_channel = myself.scene.scene_id == target.scene.scene_id
    if kind == TARGET_KIND_FIELD_PLAYER:
        if myself.scene.in_safe_zone or target.scene.in_safe_zone:
            return ERR_GUILD_WAR_SAFE_ZONE
        reachable = same_channel
    elif kind == TARGET_KIND_BOUNTY:
        if target.scene.in_safe_zone:
            return ERR_GUILD_WAR_SAFE_ZONE
        reachable = same_channel or target.challengeable_remotely
    else:
        reachable = target.challengeable_remotely
    if not reachable:
        return ERR_GUILD_WAR_TARGET_OFFLINE

    if now_ms < target.protect_until_ms:
        return ERR_GUILD_WAR_TARGET_PROTECTED
    return ERR_GUILD_WAR_TARGET_IN_BATTLE if target.battle_id else 0


# -- 双方名单 ----------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PlayerTeam:
    """一支队伍：队长，和包括队长在内的全部队员。"""

    leader_id: int
    member_ids: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class WarRoster:
    """一局真人帮战的名单：攻方发起人排第一，守方被点的人排第一。"""

    attackers: tuple[int, ...]
    defenders: tuple[int, ...]
    defender_guild_id: int
    on_site: bool  # 当面点的，双方在同一条分线上；False = 隔空点名
    leyline_id: int  # 当面点时双方所在的灵脉，0 = 普通野外


def with_teammates(player_ids: Iterable[int], teams: Mapping[int, PlayerTeam]) -> list[int]:
    """这些人连同他们的全部队友，去重升序。"""
    return sorted({*player_ids, *(member_id for team in teams.values() for member_id in team.member_ids)})


def attackers_of(
    players: Mapping[int, WarPlayer], team: PlayerTeam | None, my_id: int, *, on_site: bool
) -> tuple[int, ...]:
    """定进攻方名单：没组队就是本人；组着队时只有队长能点，全队一起上。凑不齐就抛 `GuildWarRejectedError`。

    队友都要同帮、够等级、没开免战，当面点人时还要在同一条分线上。离线和正在打的队友由匹配服开局前逐人核。
    """
    if team is None:
        return (my_id,)
    if team.leader_id != my_id:
        raise GuildWarRejectedError(ERR_TEAM_NOT_LEADER)
    myself, mates = players[my_id], tuple(member_id for member_id in team.member_ids if member_id != my_id)
    for mate_id in mates:
        mate = players[mate_id]
        left_behind = on_site and mate.scene.scene_id != myself.scene.scene_id
        if mate.guild_id != myself.guild_id or mate.exempt or left_behind:
            raise GuildWarRejectedError(ERR_GUILD_WAR_TEAM_INVALID, mate_id)
        if mate.level is LevelGate.UNREAD:
            raise GuildWarRejectedError(ERR_GUILD_WAR_SERVICE_BUSY)
    return (my_id, *mates)


def defenders_of(
    players: Mapping[int, WarPlayer],
    team: PlayerTeam | None,
    target_id: int,
    attacker_guild_id: int,
    *,
    on_site: bool,
    now_ms: int,
) -> tuple[int, ...]:
    """定防守方名单：被点的人，加上此刻和他在一块的同帮队友（当面点时在同一条分线上的，隔空点名时在线的）。

    在一块的队友里有人没入帮、没到门槛、开着免战，或者是进攻方的同帮，整局不开，抛 `GuildWarRejectedError`。
    不在一块的队友不拉进来，也不拦着：不然队里挂一个没入帮的小号，就永远没人点得动他。
    隔空点名时，自己没开着能隔空点的状态的队友也不拉，他没答应过被隔空拉走。
    第三个帮的队友同样不拉也不拦：一局帮战只记攻守两个帮的账，他进来了没有账可记。
    """
    target, defenders = players[target_id], [target_id]
    for mate_id in team.member_ids if team else ():
        mate = players[mate_id]
        if mate_id == target_id or not mate.scene.online:
            continue
        if on_site and mate.scene.scene_id != target.scene.scene_id:
            continue
        if mate.exempt or mate.guild_id == attacker_guild_id:
            raise GuildWarRejectedError(ERR_GUILD_WAR_TEAM_INVALID, mate_id)
        if mate.level is LevelGate.UNREAD:
            raise GuildWarRejectedError(ERR_GUILD_WAR_SERVICE_BUSY)
        if mate.guild_id != target.guild_id or (not on_site and not mate.challengeable_remotely):
            continue
        if now_ms < mate.protect_until_ms:
            raise GuildWarRejectedError(ERR_GUILD_WAR_TARGET_PROTECTED, mate_id)
        if mate.battle_id:
            raise GuildWarRejectedError(ERR_GUILD_WAR_TARGET_IN_BATTLE, mate_id, mate.battle_id)
        defenders.append(mate_id)
    return tuple(defenders)


def resolve_war_roster(
    kind: int,
    my_id: int,
    target_id: int,
    teams: Mapping[int, PlayerTeam],
    players: Mapping[int, WarPlayer],
    now_ms: int,
) -> WarRoster:
    """按 `kind` 点 `target_id` 能开局就给出双方名单，不能就抛 `GuildWarRejectedError`。发起人自己由 `war_self_tip` 判。"""
    myself, target = players[my_id], players[target_id]
    if tip_id := war_target_tip(kind, myself, target, now_ms):
        raise GuildWarRejectedError(tip_id, target_id, target.battle_id)
    # 从追杀榜点一个不能隔空点的人，就是追到了他身边。
    on_site = kind == TARGET_KIND_FIELD_PLAYER or (kind == TARGET_KIND_BOUNTY and not target.challengeable_remotely)
    attackers = attackers_of(players, teams.get(my_id), my_id, on_site=on_site)
    defenders = defenders_of(
        players, teams.get(target_id), target_id, myself.guild_id, on_site=on_site, now_ms=now_ms
    )
    leyline_id = target.leyline_id if on_site else 0
    # 普通野外路上最多比对方多一个人；灵脉图上和隔空点名不限。
    if on_site and not leyline_id and len(attackers) > len(defenders) + 1:
        raise GuildWarRejectedError(ERR_GUILD_WAR_TEAM_SIZE_EXCEEDS_ROAD_LIMIT)
    return WarRoster(attackers, defenders, target.guild_id, on_site, leyline_id)


def start_refusal(reply: Message, attackers: Sequence[int]) -> GuildWarRejectedError:
    """把匹配服不开局的原因换成给发起人（`attackers` 的第一个）的答复。

    问题出在他自己身上就说他自己，出在队友身上说「队伍里有人不行」，都不说成目标不行。
    """
    offender_id = reply.offender_player_id
    if reply.reject == ACTIVITY_BATTLE_REJECT_MEMBER_IN_BATTLE:
        self_tip, target_tip = ERR_MATCH_IN_BATTLE, ERR_GUILD_WAR_TARGET_IN_BATTLE
    elif reply.reject == ACTIVITY_BATTLE_REJECT_MEMBER_NOT_READY:
        # 在排别的队，或者还没进到地图里；发起人在不在地图里已由 `war_self_tip` 判过
        self_tip, target_tip = ERR_MATCH_ALREADY_QUEUED, ERR_GUILD_WAR_TARGET_OFFLINE
    elif reply.reject == ACTIVITY_BATTLE_REJECT_MEMBER_OFFLINE:
        # 请求就是发起人发来的，查出他离线只可能是会话正在换，让他稍后再试
        self_tip, target_tip = ERR_GUILD_WAR_SERVICE_BUSY, ERR_GUILD_WAR_TARGET_OFFLINE
    else:
        return GuildWarRejectedError(ERR_GUILD_WAR_SERVICE_BUSY, offender_id, reply.offender_battle_id)
    if offender_id == attackers[0]:
        tip_id = self_tip
    elif offender_id in attackers:
        tip_id = ERR_GUILD_WAR_TEAM_INVALID
    else:
        tip_id = target_tip
    return GuildWarRejectedError(tip_id, offender_id, reply.offender_battle_id)


# -- 追杀令的发布资格 --------------------------------------------------------------------------------


def bounty_target_tip(target: WarPlayer, guild_id: int) -> int:
    """`guild_id` 能不能对 `target` 发追杀令，0 = 能。只看他此刻的身份，有没有过节见 `bounty_grievance`。"""
    if target.guild_id and target.guild_id == guild_id:
        return ERR_GUILD_WAR_SAME_GUILD
    if not target.guild_id or not target.same_zone or target.level is LevelGate.TOO_LOW:
        return ERR_GUILD_WAR_BOUNTY_INVALID_TARGET
    return ERR_GUILD_WAR_SERVICE_BUSY if target.level is LevelGate.UNREAD else 0


@dataclass(frozen=True, slots=True)
class BattleSide:
    """一局帮战里的一方。名字是结算时的快照，和玩家号按下标对应，查不到的是空串。"""

    guild_id: int
    player_ids: tuple[int, ...]
    names: tuple[str, ...]

    @property
    def lead_id(self) -> int:
        """首人：发起人，或者被点的那个人。没有真人的一方（守旗阵、灵脉守卫）是 0。"""
        return self.player_ids[0] if self.player_ids else 0

    @property
    def lead_name(self) -> str:
        return self.names[0] if self.names else ""


@dataclass(frozen=True, slots=True)
class LostBattle:
    """某个帮输掉的一局。"""

    row: WarBattleRow
    winner: BattleSide
    loser: BattleSide


def lost_battle(row: WarBattleRow, guild_id: int) -> LostBattle | None:
    """`guild_id` 输掉的一局里的两方；这个帮赢了、打平或没参战时是 None。"""
    summary = BattleSummary.decode(row.summary_payload)
    attacker = BattleSide(row.attacker_guild_id, summary.attacker_ids, summary.attacker_names)
    defender = BattleSide(row.defender_guild_id, summary.defender_ids, summary.defender_names)
    if row.outcome == BATTLE_OUTCOME_SIDE_A_WIN and defender.guild_id == guild_id:
        return LostBattle(row, attacker, defender)
    if row.outcome == BATTLE_OUTCOME_SIDE_B_WIN and attacker.guild_id == guild_id:
        return LostBattle(row, defender, attacker)
    return None


def lost_battles(battles: Iterable[WarBattleRow], guild_id: int) -> list[LostBattle]:
    """这些对局里 `guild_id` 输掉的几局，先后不变。"""
    return [lost for row in battles if (lost := lost_battle(row, guild_id))]


def bounty_grievance(lost: Iterable[LostBattle], target_id: int, player_id: int) -> tuple[bool, bool]:
    """本帮和 `target_id` 的过节：(他赢过本帮没有, 那几局里 `player_id` 在不在场，也就是不是受害者本人)。"""
    victims = [battle.loser.player_ids for battle in lost if target_id in battle.winner.player_ids]
    return bool(victims), any(player_id in ids for ids in victims)


def recent_enemies(lost: Iterable[LostBattle]) -> dict[int, LostBattle]:
    """仇敌录：赢过本帮的首人，各留最近的一局。`lost` 新的在前。"""
    enemies: dict[int, LostBattle] = {}
    for battle in lost:
        if battle.winner.guild_id and battle.winner.lead_id:
            enemies.setdefault(battle.winner.lead_id, battle)
    return enemies


# -- 结算：认首人、数交手 ----------------------------------------------------------------------------


def in_frozen_order(player_ids: Iterable[int], frozen_ids: Sequence[int]) -> tuple[int, ...]:
    """把 `player_ids` 排成开战时冻结的次序，发起人、被点的人在前；不在冻结名单里的留在后面。

    结果事件里的名单按角色号升序，直接取第一个会认错首人：连胜悬赏、破旗首功和追杀令都只看首人。
    """
    position = {player_id: index for index, player_id in enumerate(frozen_ids)}
    return tuple(sorted(player_ids, key=lambda player_id: position.get(player_id, len(position))))


def most_repeated_pairing(
    battles: Iterable[BattleSummary], attackers: Collection[int], defenders: Collection[int]
) -> int:
    """在近期对局里数这一局每一对对手交过几次手（谁攻谁守都算），取最多的那一对。

    不是「任意两人打过就算一场」：那样五人队每一局都会撞上别人打过的，一起玩的人越多越拿不到收益。
    """
    met: Counter[tuple[int, int]] = Counter()
    for battle in battles:
        for one, other in product(attackers, defenders):
            if (one in battle.attacker_ids and other in battle.defender_ids) or (
                one in battle.defender_ids and other in battle.attacker_ids
            ):
                met[one, other] += 1
    return max(met.values(), default=0)


def most_sieges_by_one_attacker(sieges: Iterable[BattleSummary], attackers: Collection[int]) -> int:
    """近期打同一座守旗阵的对局里，这一局的攻方来得最多的那个人上过几场。"""
    fought = Counter(player_id for siege in sieges for player_id in attackers if player_id in siege.attacker_ids)
    return max(fought.values(), default=0)
