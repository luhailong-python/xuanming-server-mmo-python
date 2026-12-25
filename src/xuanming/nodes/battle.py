"""Authoritative in-memory battle rooms and their direct client contract."""

from __future__ import annotations

import hmac
import heapq
import logging
import os
import re
import time
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from math import isfinite
from typing import TYPE_CHECKING

from google.protobuf.message import DecodeError, Message

from ..localization import encode_table
from .battle_dropin_effects import (
    BOON_EARTH_CLUTCH_SHIELD,
    BOON_EARTH_DOUBLE_REFLECT,
    BOON_EARTH_SHIELD_STRIKE,
    BOON_FIRE_LOW_HP_FURY,
    BOON_FIRE_ROUND_END_BURN,
    BOON_FIRE_SHIELD_BLAST,
    BOON_MAX_PROC_DEPTH,
    BOON_METAL_BREAK_REFUND,
    BOON_METAL_CRIT_SPLASH,
    BOON_METAL_FIRST_PIERCE,
    BOON_ROUND_END_BURN_CAP,
    BOON_SHIELD_ATTACK_BONUS_CAP,
    BOON_SHIELD_SHATTER_DAMAGE_CAP,
    BOON_WATER_EXTEND_CONTROL,
    BOON_WATER_FREE_FIRST_CAST,
    BOON_WATER_SKILL_ECHO,
    BOON_WOOD_DOT_SPREAD,
    BOON_WOOD_HEAL_EMPOWER,
    BOON_WOOD_PET_FOLLOW_UP,
    BOSS_AFFIX_METAL,
    BOSS_AFFIX_METAL_ENEMY_OPENING_SHIELD_PCT,
    BOSS_AFFIX_METAL_EXPOSED_CRIT_BONUS_PCT,
    BOSS_TRIAL_ACTION_TIMEOUT_MS,
    BOSS_TRIAL_KIND_BARRIER,
    BOSS_TRIAL_KIND_CHARACTER_TALE,
    BOSS_TRIAL_KIND_FESTIVAL_BEAST,
    BOSS_TRIAL_KIND_GUARDIAN_RESCUE,
    BOSS_TRIAL_KIND_NONE,
    BOSS_TRIAL_KIND_POLARITY_5V5,
    BOSS_TRIAL_KIND_PRACTICE_DUMMY,
    BOSS_TRIAL_KIND_SKILL_CLONE_GLOBAL,
    BOSS_TRIAL_KIND_SKILL_CLONE_SINGLE,
    BOSS_TRIAL_KIND_SKILL_CLONE_TEAM_SPLIT,
    BOSS_TRIAL_KIND_TACTICAL_PUZZLE,
    BUFF_TYPE_INVINCIBILITY,
    CLONE_POOL_MASK_GENERAL,
    CLONE_POOL_MASK_SINGLE,
    CLUTCH_COMEBACK_LOW_HP_DENOMINATOR,
    CLUTCH_COMEBACK_MIN_ESCALATION_STACKS,
    DIRECT_DAMAGE_ORIGINS,
    ERR_RATE_LIMIT_EXCEEDED,
    ERR_SURRENDER_ALREADY_VOTED,
    ERR_SURRENDER_COOLDOWN,
    ERR_SURRENDER_NOT_ALLOWED,
    ERR_SURRENDER_TOO_EARLY,
    EVENT_SUMMON_PET,
    EVENT_WUXING_SYNERGY,
    HIGHLIGHT_CONTROL_MIN_COUNT,
    JIANGHU_DUEL_DEFAULT_MAX_ROUNDS,
    GUILD_WAR_DEFAULT_MAX_ROUNDS,
    GUILD_WAR_ESCALATION_STEP_PCT,
    MATCH_MODE_GUILD_WAR_PVP,
    MATCH_MODE_GUILD_WAR_SIEGE,
    MATCH_MODE_JIANGHU_DUEL,
    MATCH_MODE_POLARITY_5V5,
    MATCH_MODE_PVE_SOLO,
    MATCH_MODE_PVE_TEAM,
    MATCH_MODE_SEASON_TOURNAMENT,
    MATCH_MODE_SKILL_CLONE,
    MAX_BATTLE_PINGS_PER_ROUND,
    MIN_WIN_STREAK_HIGHLIGHT,
    POLARITY_DEFAULT_MAX_ROUNDS,
    PREP_CLONE_FALLBACK_HASH_SALT,
    PREP_CLONE_GLOBAL_HASH_SALT,
    PREP_CLONE_GLOBAL_SLOTS,
    PREP_CLONE_SINGLE_HASH_SALT,
    PREP_CLONE_SINGLE_SLOTS,
    PREP_CLONE_TEAM_HASH_SALT,
    PREP_CLONE_TEAM_SPLIT_SLOTS,
    PREP_PROTECT_HASH_SALT,
    PREP_SKILL_BAN_SLOTS_PER_TEAM,
    PREP_SKILL_PROTECT_SLOTS_PER_TEAM,
    PVP_DAMAGE_SCALE,
    PVP_ESCALATION_LEAD_ROUNDS,
    PVP_ESCALATION_MIN_MAX_ROUNDS,
    PVP_ESCALATION_STEP_PCT,
    PVP_ESCALATION_SUPPORT_FLOOR_PCT,
    PVP_SUMMON_PET_UNLOCK_ROUND,
    PVP_SURRENDER_EXPIRE_COOLDOWN_ROUNDS,
    PVP_SURRENDER_IDLE_EXCLUDE_ROUNDS,
    PVP_SURRENDER_REJECT_COOLDOWN_ROUNDS,
    PVP_SURRENDER_UNLOCK_ROUND,
    RANKED_DEFAULT_MAX_ROUNDS,
    SKILL_CLONE_BASE_MANA_RESTORE_SKILL_ID,
    SKILL_CLONE_DEFAULT_MAX_ROUNDS,
    SKILL_CLONE_FALLBACK_DAMAGE_SKILL_ID,
    SKILL_CLONE_GLOBAL_SET,
    SKILL_CLONE_NONE,
    SKILL_CLONE_SINGLE_MAX_ROUNDS,
    SKILL_CLONE_SINGLE_SKILL,
    SKILL_CLONE_TEAM_SPLIT,
    TACTICAL_PREP_CLONE_SINGLE_DURATION_SECONDS,
    TACTICAL_PREP_CLONE_SINGLE_TIMEOUT_MS,
    TACTICAL_PREP_DURATION_SECONDS,
    TACTICAL_PREP_TIMEOUT_MS,
    TACTICAL_PREP_WITH_BAN_DURATION_SECONDS,
    TACTICAL_PREP_WITH_BAN_TIMEOUT_MS,
    TACTICAL_PUZZLE_POISON_MAX_HP_PCT,
    TACTICAL_PUZZLE_SHIELD_BUFF_ID,
    TACTICAL_PUZZLE_WORKSHOP_DUNGEON_ID,
    TOURNAMENT_LEYLINE_EARTH,
    TOURNAMENT_LEYLINE_FIRE,
    TOURNAMENT_LEYLINE_METAL,
    TOURNAMENT_LEYLINE_UNSPECIFIED,
    TOURNAMENT_LEYLINE_WATER,
    VOW_BAN_CONTROL,
    VOW_NO_PET,
    VOW_SINGLE_ARTIFACT,
    VOW_TIGHT_ROUNDS,
    WUXING_ELEMENT_EARTH,
    WUXING_ELEMENT_FIRE,
    WUXING_ELEMENT_METAL,
    WUXING_ELEMENT_WATER,
    WUXING_ELEMENT_WOOD,
    WUXING_FIRE_CRIT_BURN_CAP_PER_HIT,
    WUXING_REALM_V2_MAX_NODES,
    WUXING_REALM_V2_VERSION,
    WUXING_SYNERGY_BONUS_PCT,
    WUXING_TOWER_MAX_FLOORS,
    BattleDamageOrigin,
    BattleEffectOp,
    BattleModifier,
    BattleStateKind,
    BattleTrigger,
    ConfiguredAbilitiesController,
    DungeonMonsterAiProfile,
    EffectContext,
    EncounterV2Controller,
    EquipmentBattleEffects,
    MonsterAiDirectorDirective,
    MonsterAiRuntime,
    MonsterAiTacticalSummary,
    PetAndSupportEffects,
    SeasonBattleRules,
    TrialContext,
    TrialFactTracker,
    WuxingBoonRuntime,
    WuxingTowerSigilBonuses,
    aggregate_tower_sigils,
    are_elements_mutually_generating,
    choose_monster_action,
    compute_active_resonance_element,
    compute_realm_boon_mask,
    discount_water_mana_cost,
    element_of_class,
    element_of_pet,
    floor_bps,
    formation_counter_bonus_pct,
    formation_of,
    is_boss_trial_kind,
    is_realm_combat_node_kind,
    is_skill_clone_boss_trial_kind,
    is_synergy_round,
    is_valid_boss_affix_override,
    is_valid_custom_duel_round_limit,
    is_valid_formation_id,
    is_valid_realm_boon_id,
    is_valid_skill_clone_rule,
    is_valid_tactical_puzzle_context,
    is_valid_tower_sigil_id,
    is_valid_vow_mask,
    minor_play_deadline_reached,
    minor_ticket_expire_at_ms,
    mix_seed_u64,
    realm_boon_bit,
    realm_monster_attack_pct,
    realm_monster_health_pct,
    skill_clone_rule_from_boss_trial_kind,
    skill_clone_vote_slots,
    tactical_puzzle_apply_speed_delta,
    tactical_puzzle_enemy_buff_table_id,
    tactical_puzzle_player_debuff_table_id,
    tactical_puzzle_scale_pct,
    tighten_round_limit,
    tower_monster_attack_pct,
    tower_monster_health_pct,
)
from .battle_effects import CONTROL_TYPES, FREEZE, SILENCE, STUN, U64_MAX, BattleEffects, rank_factor, rounded_damage, scaled
from .battle_replay import ENGINE_ONLY_ACTOR_FIELDS, OWNER_ONLY_ACTOR_FIELDS, BattleReplayRecorder
from .battle_script import BattleScriptRuntime
from .battle_skills import BattleSkills, active as _active, base_stat
from .battle_spectate import END, STATE, TURN, SpectateChannels, SpectateSink
from .battle_tables import BattleBuff, BattleItem, BattleSkill, BattleTables, _Mt19937_64
from .pve_llm_director import PveLlmConfig, PveLlmDirector

if TYPE_CHECKING:
    from xuanming.data import ConfigTables
    from xuanming.protocol import Protocol

_LOG = logging.getLogger(__name__)
_ENGINE_ACTOR_FLAG = 1 << 63
_MONSTER_ACTOR_BASE = _ENGINE_ACTOR_FLAG | (1 << 32)
_PET_ACTOR_BASE = _ENGINE_ACTOR_FLAG | (2 << 32)
_PVE_MODES = {4, 5}
_PLAYER, _MONSTER, _PET = 1, 2, 3
_PARTICIPANT, _OBSERVER = 1, 2
_ATTACK, _SKILL, _DEFEND, _ITEM, _FLEE, _CAPTURE, _RECALL_PET, _SUMMON_PET = range(1, 9)
_INVALID_TABLE, _UNAVAILABLE, _MISSING, _INVALID, _FEATURE = range(1002, 1007)
_AT_CAPACITY, _INACTIVE = 1008, 1009
_INVALID_TARGET, _WRONG_TARGET = 7001, 7002
_SPECTATE_FULL = 16021
_ACTION_MS, _ROUND_MS, _MAX_ROUNDS = 25_000, 6_000, 300
_ACTIVITY_KIND_GUILD_WAR = 3
AUTO_COMMAND_WINDOW_MS = 3_000
_OBSERVER_GRACE_MS = 30_000
_MAX_SPECTATOR_OPERATIONS = 100_000
_MAX_OUTCOME_PAYLOAD = 960 * 1024
_UUID_PATTERN = re.compile(r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}")

CLIENT_REQUESTS = {140: "GetBattleStateRequest", 149: "SubmitBattleActionRequest",
                   162: "SetAutoBattleRequest", 165: "StopWatchBattleRequest",
                   479: "SurrenderBattleRequest", 504: "UpdateBattlePrepRequest",
                   532: "SendBattlePingRequest"}


def estimate_turn_playback_ms(result: Message) -> int:
    """按客户端 TurnPlan 1.0x 拍表同构估算本回合攻击演出时长（毫秒；空事件为 0）。"""
    events = result.events
    if not events:
        return 0
    any_group = any(ev.group_id != 0 for ev in events)
    beats: list[dict[str, object]] = []
    current_idx: int | None = None
    pending_deaths: list[int] = []

    def _flush_deaths() -> None:
        for victim in pending_deaths:
            beats.append({"kind": "death", "actor_id": victim, "group_id": 0,
                          "duration_ms": 1200, "overlap_next_ms": 600, "target_segments": {}})
        pending_deaths.clear()

    for ev in events:
        et = ev.event_type
        if et in (1, 2):  # ATTACK / SKILL
            _flush_deaths()
            is_skill = et == 2
            beats.append({"kind": "cast" if is_skill else "attack", "actor_id": ev.source_id,
                          "group_id": ev.group_id, "duration_ms": 1450 if is_skill else 900,
                          "overlap_next_ms": 0, "target_segments": {}})
            current_idx = len(beats) - 1
        elif et in (3, 12, 13):  # DAMAGE / MISS / BLOCK
            can_merge = current_idx is not None and (
                (ev.group_id != 0 and ev.group_id == beats[current_idx]["group_id"])
                if any_group
                else beats[current_idx]["kind"] in ("attack", "cast")
            )
            if not can_merge:
                _flush_deaths()
                beats.append({"kind": "other", "actor_id": ev.source_id, "group_id": ev.group_id,
                              "duration_ms": 600, "overlap_next_ms": 0, "target_segments": {}})
                current_idx = len(beats) - 1
            cur = beats[current_idx]
            segments: dict[int, int] = cur["target_segments"]  # type: ignore[assignment]
            seg = segments.get(ev.target_id, 0)
            segments[ev.target_id] = seg + 1
            hit_tail_ms = (850 if cur["kind"] == "cast" else 550) + seg * 120 + 280
            if hit_tail_ms > cur["duration_ms"]:  # type: ignore[operator]
                cur["duration_ms"] = hit_tail_ms
        elif et in (17, 18, 19, 20):  # REVIVE / MAX_HEALTH / PET_RETREAT / SHIELD
            _flush_deaths()
            if beats and beats[-1]["kind"] == "death":
                beats[-1]["overlap_next_ms"] = 0
            if et == 17:
                for beat in reversed(beats):
                    if beat["kind"] == "death" and beat["actor_id"] == ev.target_id:
                        beat["overlap_next_ms"] = 0
                        break
            beats.append({"kind": "other", "actor_id": ev.source_id, "group_id": ev.group_id,
                          "duration_ms": 500, "overlap_next_ms": 0, "target_segments": {ev.target_id: 1}})
            current_idx = None
        elif et in (4, 5, 6):  # HEAL / BUFF_ADD / BUFF_REMOVE
            can_merge = current_idx is not None and (
                (ev.group_id != 0 and ev.group_id == beats[current_idx]["group_id"])
                if any_group
                else (beats[current_idx]["kind"] in ("attack", "cast", "item")
                      and (ev.source_id == 0 or ev.source_id == beats[current_idx]["actor_id"]))
            )
            if can_merge:
                segments = beats[current_idx]["target_segments"]  # type: ignore[assignment]
                segments.setdefault(ev.target_id, 1)
            else:
                _flush_deaths()
                beats.append({"kind": "other", "actor_id": ev.source_id, "group_id": ev.group_id,
                              "duration_ms": 800 if et == 4 else 500, "overlap_next_ms": 0,
                              "target_segments": {ev.target_id: 1}})
                current_idx = len(beats) - 1
        elif et == 14:  # MANA
            if current_idx is None:
                _flush_deaths()
                beats.append({"kind": "other", "actor_id": ev.source_id, "group_id": ev.group_id,
                              "duration_ms": 300, "overlap_next_ms": 0, "target_segments": {}})
                current_idx = None
        elif et == 7:  # BUFF_TICK
            _flush_deaths()
            beats.append({"kind": "other", "actor_id": ev.source_id, "group_id": ev.group_id,
                          "duration_ms": 250, "overlap_next_ms": 0, "target_segments": {}})
            current_idx = None
        elif et == 8:  # DEATH
            who = ev.target_id if ev.target_id != 0 else ev.source_id
            can_defer = (
                current_idx is not None and who != 0
                and (not any_group or (ev.group_id != 0 and ev.group_id == beats[current_idx]["group_id"]))
                and who in beats[current_idx]["target_segments"]  # type: ignore[operator]
            )
            if can_defer:
                pending_deaths.append(who)
            else:
                _flush_deaths()
                beats.append({"kind": "death", "actor_id": who, "group_id": 0,
                              "duration_ms": 1200, "overlap_next_ms": 600, "target_segments": {}})
                current_idx = None
        elif et in (9, 11, 16):  # DEFEND / FLEE / CAPTURE
            _flush_deaths()
            beats.append({"kind": "other", "actor_id": ev.source_id, "group_id": ev.group_id,
                          "duration_ms": 600, "overlap_next_ms": 0, "target_segments": {}})
            current_idx = None
        elif et == 10:  # ITEM
            _flush_deaths()
            beats.append({"kind": "item", "actor_id": ev.source_id, "group_id": ev.group_id,
                          "duration_ms": 600, "overlap_next_ms": 0, "target_segments": {}})
            current_idx = len(beats) - 1
        elif et == 22:  # BOSS_MECHANIC
            _flush_deaths()
            beats.append({"kind": "other", "actor_id": ev.source_id, "group_id": ev.group_id,
                          "duration_ms": 500, "overlap_next_ms": 0, "target_segments": {}})
            current_idx = None

    _flush_deaths()
    if not beats:
        return 0
    total_ms = 0
    for idx, beat in enumerate(beats):
        eff: int = beat["duration_ms"]  # type: ignore[assignment]
        overlap: int = beat["overlap_next_ms"]  # type: ignore[assignment]
        if idx + 1 < len(beats) and overlap < eff:
            eff -= overlap
        total_ms += eff
    return total_ms + 150


class BattleError(ValueError):
    """The direct battle request or its verified identity was rejected."""


@dataclass(frozen=True, slots=True)
class Ticket:
    battle_id: int
    player_id: int
    role: int
    expires_ms: int
    spectator_operation_id: str = ""


@dataclass(slots=True)
class _Connection:
    emit: Callable[[int, Message], None]
    close: Callable[[], None]
    is_live: Callable[[], bool] | None = None


@dataclass(slots=True)
class _Observer:
    operation_id: int | str
    expires_ms: int
    was_connected: bool = False


@dataclass(slots=True)
class BattleEventCounters:
    """战斗节点事件累计计数器（对齐 C++ BattleRoomManager::EventCounters，由 collect_metrics_text 导出）。"""

    frames_dropped_no_direct: int = 0
    fingerprint_rejected: int = 0
    fingerprint_continued: int = 0
    observer_seats_reclaimed_connect_timeout: int = 0
    observer_seats_reclaimed_reconnect_timeout: int = 0
    spectate_frames_not_sent: int = 0
    settlement_source_invalid: int = 0


@dataclass(slots=True)
class _MinorPlayLimit:
    """未成年人单场直连服务截止状态（与 C++ BattleRoom::MinorPlayLimit 对齐）。"""

    deadline_ms: int
    ended: bool = False


@dataclass(slots=True)
class _Receipt:
    operation_id: str
    expires_ms: int
    canonical: bytes = b""
    aborted: bool = False


@dataclass(slots=True)
class _ObserverReceipt:
    expires_ms: int
    canonical: bytes = b""
    error: int = _INVALID


@dataclass(slots=True)
class _PrepPlayerOptions:
    """论剑 V3~V5 战前明牌变阵与 3-Ban 单人可选配置与锁定态（对照 C++ `PrepPlayerOptions`）。"""

    team_index: int
    active_season_id: int
    ai_controlled: bool
    is_team_captain: bool = False
    selected_seal_id: int = 0
    selected_pet_id: int = 0
    ready: bool = False
    available_seals: list[Message] = field(default_factory=list)
    available_pets: list[Message] = field(default_factory=list)
    nominated_ban_skill_ids: list[int] = field(default_factory=list)
    nominated_protect_skill_id: int = 0
    nominated_clone_skill_ids: list[int] = field(default_factory=list)


def _uuid(value: str) -> bool:
    return _UUID_PATTERN.fullmatch(value) is not None and int(value.replace("-", ""), 16) != 0


class TurnEngine:
    """Table-driven turn state owned by one event loop, independent of network I/O."""

    def __init__(
        self, protocol: Protocol, request: Message, *, monsters: Iterable[Message] = (),
        skills: Mapping[int, BattleSkill], items: Mapping[int, BattleItem], max_rounds: int,
        buffs: Mapping[int, BattleBuff] | None = None, silence_permissions: tuple[int, ...] | None = None,
        monster_ids: set[int] | None = None, capture_rates: Mapping[int, int] | None = None,
        monster_ai_profiles: Mapping[int, DungeonMonsterAiProfile] | None = None,
        auto_human_like_monster_ai: bool = False,
        trial_context: Message | TrialContext | None = None,
        boss_trial_kind: int = BOSS_TRIAL_KIND_NONE,
        battle_difficulty: int = 0,
        has_explicit_round_limit: bool = False,
        ranked_context: Message | None = None,
    ):
        if not request.battle_id or not request.players:
            raise BattleError("battle needs an identity and players")
        self.protocol = protocol
        self.create_request = request
        if ranked_context is not None:
            self.ranked_context: Message | None = ranked_context
        elif "ranked_context" in request.DESCRIPTOR.fields_by_name and request.HasField("ranked_context"):
            self.ranked_context = request.ranked_context
        else:
            self.ranked_context = None
        if "tournament_context" in request.DESCRIPTOR.fields_by_name and request.HasField("tournament_context"):
            self.tournament_context: Message | None = request.tournament_context
        else:
            self.tournament_context = None
        if "custom_duel_rules" in request.DESCRIPTOR.fields_by_name and request.HasField("custom_duel_rules"):
            self.custom_duel_rules: Message | None = request.custom_duel_rules
        else:
            self.custom_duel_rules = None
        if "jianghu_duel_context" in request.DESCRIPTOR.fields_by_name and request.HasField("jianghu_duel_context"):
            self.jianghu_duel_context: Message | None = request.jianghu_duel_context
        else:
            self.jianghu_duel_context = None
        if self.custom_duel_rules is not None:
            if not is_valid_custom_duel_round_limit(self.custom_duel_rules.round_limit_override):
                raise BattleError("invalid custom duel round_limit_override")
            ban_slots = int(getattr(self.custom_duel_rules, "skill_ban_slots_per_team", 0))
            if ban_slots not in (0, PREP_SKILL_BAN_SLOTS_PER_TEAM):
                raise BattleError("invalid custom duel skill_ban_slots_per_team")
            if ban_slots > 0 and bool(self.custom_duel_rules.use_free_preset):
                raise BattleError("custom duel skill ban cannot be enabled with use_free_preset")
            duel_clone = int(getattr(self.custom_duel_rules, "skill_clone_rule", 0))
            if not is_valid_skill_clone_rule(duel_clone):
                raise BattleError("invalid custom duel skill_clone_rule")
            if duel_clone != SKILL_CLONE_NONE:
                if (
                    not bool(self.custom_duel_rules.use_free_preset)
                    or ban_slots != 0
                    or int(getattr(self.custom_duel_rules, "rematch_source_battle_id", 0)) != 0
                ):
                    raise BattleError("invalid custom duel skill_clone_rule combination")
            if self.custom_duel_rules.round_limit_override > 0:
                max_rounds = self.custom_duel_rules.round_limit_override
        if not is_valid_boss_affix_override(int(getattr(request, "boss_weekly_affix_id", 0))):
            raise BattleError("invalid boss_weekly_affix_id")
        self.battle_id = request.battle_id
        self.match_mode = request.match_mode
        self.pve = request.match_mode in _PVE_MODES
        self.rng = _Mt19937_64(request.seed)
        self.item_rules = items
        if self.is_guild_war_battle and not (
            request.activity_context.kind == _ACTIVITY_KIND_GUILD_WAR and request.activity_context.HasField("guild_war")
        ):
            raise BattleError("guild war battle needs its guild war activity context")

        # 提取并校验五行幻境 V2/V1 上下文（仅单人 PVE 携带，V2 校验战斗节点与 601..643 奇策共鸣）。
        self.tower_context: Message | None = None
        self.tower_sigil_bonuses: WuxingTowerSigilBonuses = WuxingTowerSigilBonuses()
        self.boon_runtime: WuxingBoonRuntime = WuxingBoonRuntime()
        for snap in request.players:
            if "tower_context" in snap.DESCRIPTOR.fields_by_name and snap.HasField("tower_context"):
                tc = snap.tower_context
                if tc.run_id != 0 or tc.floor != 0 or tc.active_sigil_ids:
                    is_v2 = int(getattr(tc, "realm_version", 0)) >= WUXING_REALM_V2_VERSION
                    max_floor = WUXING_REALM_V2_MAX_NODES if is_v2 else WUXING_TOWER_MAX_FLOORS
                    if (
                        not self.pve
                        or len(request.players) != 1
                        or tc.run_id == 0
                        or not (1 <= tc.floor <= max_floor)
                        or (is_v2 and not is_realm_combat_node_kind(int(getattr(tc, "node_kind", 0))))
                    ):
                        raise BattleError("invalid wuxing tower battle context")
                    boon_mask = 0
                    for sid in tc.active_sigil_ids:
                        if is_valid_tower_sigil_id(sid):
                            continue
                        if is_v2 and is_valid_realm_boon_id(sid):
                            boon_mask |= realm_boon_bit(sid)
                        else:
                            raise BattleError("invalid wuxing tower battle context")
                    tc_copy = self.protocol.message("WuxingTowerBattleContext")
                    tc_copy.CopyFrom(tc)
                    self.tower_context = tc_copy
                    self.tower_sigil_bonuses = aggregate_tower_sigils(tc.active_sigil_ids)
                    if is_v2:
                        computed_resonance = compute_active_resonance_element(tc.active_sigil_ids)
                        self.boon_runtime.boon_mask = boon_mask
                        self.boon_runtime.resonance_element = computed_resonance
                        self.tower_context.active_resonance_element = computed_resonance
                    break

        # 排位与帮战默认回合上限收敛到 20，物法易势 5V5 默认 16，天墉生死状默认 30，瑞兽迎春硬性校验并取冻结 round_limit。
        if self.is_ranked_battle and not has_explicit_round_limit:
            max_rounds = min(max_rounds, RANKED_DEFAULT_MAX_ROUNDS)
        if self.is_guild_war_battle and not has_explicit_round_limit:
            max_rounds = min(max_rounds, GUILD_WAR_DEFAULT_MAX_ROUNDS)
        if self.is_jianghu_duel_battle:
            duel_rounds = JIANGHU_DUEL_DEFAULT_MAX_ROUNDS
            if self.jianghu_duel_context is not None and self.jianghu_duel_context.round_limit_override > 0:
                duel_rounds = max(1, min(100, int(self.jianghu_duel_context.round_limit_override)))
            max_rounds = duel_rounds
        if request.match_mode == MATCH_MODE_POLARITY_5V5 and boss_trial_kind == BOSS_TRIAL_KIND_NONE:
            boss_trial_kind = BOSS_TRIAL_KIND_POLARITY_5V5
            if max_rounds == _MAX_ROUNDS:
                max_rounds = POLARITY_DEFAULT_MAX_ROUNDS

        # 万法同源 · 技能克隆规则解析与 fail-closed 前置校验（支持匹配入口 13 与道友切磋坊自定义规则）。
        clone_from_duel = (
            int(getattr(self.custom_duel_rules, "skill_clone_rule", 0))
            if self.custom_duel_rules is not None
            else SKILL_CLONE_NONE
        )
        clone_from_ranked = (
            int(getattr(self.ranked_context, "skill_clone_rule", 0))
            if self.ranked_context is not None
            else SKILL_CLONE_NONE
        )
        if not is_valid_skill_clone_rule(clone_from_ranked):
            raise BattleError("invalid ranked_context skill_clone_rule")
        clone_from_dungeon = skill_clone_rule_from_boss_trial_kind(boss_trial_kind)
        resolved_clone = SKILL_CLONE_NONE
        for candidate in (clone_from_duel, clone_from_ranked, clone_from_dungeon):
            if candidate == SKILL_CLONE_NONE:
                continue
            if resolved_clone != SKILL_CLONE_NONE and resolved_clone != candidate:
                raise BattleError("conflicting skill_clone_rule sources")
            resolved_clone = candidate
        if request.match_mode == MATCH_MODE_SKILL_CLONE and resolved_clone == SKILL_CLONE_NONE:
            raise BattleError("MATCH_MODE_SKILL_CLONE requires valid skill_clone_rule")
        self.skill_clone_rule: int = resolved_clone
        if self.skill_clone_rule != SKILL_CLONE_NONE:
            if (
                self.pve
                or not self.uses_free_preset
                or self.is_ranked_battle
                or self.tournament_context is not None
                or self.tower_context is not None
                or request.match_mode in (MATCH_MODE_GUILD_WAR_PVP, MATCH_MODE_GUILD_WAR_SIEGE, MATCH_MODE_JIANGHU_DUEL)
                or any(len(p.pets) > 0 or len(getattr(p, "standby_pets", ())) > 0 for p in request.players)
            ):
                raise BattleError("skill clone preconditions violated")
            if not has_explicit_round_limit and (
                self.custom_duel_rules is None or self.custom_duel_rules.round_limit_override == 0
            ):
                max_rounds = (
                    SKILL_CLONE_SINGLE_MAX_ROUNDS
                    if self.skill_clone_rule == SKILL_CLONE_SINGLE_SKILL
                    else SKILL_CLONE_DEFAULT_MAX_ROUNDS
                )

        # 万象残局坊（Dungeon 314）开局门禁：必须携带合法 TacticalPuzzleBattleContext 且为单人免费公平预设局。
        self.tactical_puzzle_context: Message | None = None
        has_puzzle_ctx_field = (
            "tactical_puzzle_context" in request.DESCRIPTOR.fields_by_name
            and request.HasField("tactical_puzzle_context")
        )
        is_workshop_dungeon = int(request.battle_config_id) == TACTICAL_PUZZLE_WORKSHOP_DUNGEON_ID
        if has_puzzle_ctx_field or is_workshop_dungeon:
            if (
                not has_puzzle_ctx_field
                or not is_workshop_dungeon
                or int(request.match_mode) != MATCH_MODE_PVE_SOLO
                or len(request.players) != 1
                or boss_trial_kind != BOSS_TRIAL_KIND_TACTICAL_PUZZLE
                or not self.uses_free_preset
                or self.tower_context is not None
                or self.custom_duel_rules is not None
                or not is_valid_tactical_puzzle_context(request.tactical_puzzle_context, request.players[0])
            ):
                raise BattleError("invalid tactical puzzle battle context")
            self.tactical_puzzle_context = request.tactical_puzzle_context
            max_rounds = int(self.tactical_puzzle_context.spec.round_limit)

        effective_trial_ctx = trial_context
        if effective_trial_ctx is None and hasattr(request, "trial_context") and request.HasField("trial_context"):
            effective_trial_ctx = request.trial_context

        # 五行试炼志 V3 自选试炼誓约校验与冻结（bit0 禁控 / bit1 单宝 / bit2 无宠 / bit3 紧缩回合）。
        self.trial_vow_mask: int = 0
        requested_vow_mask = (
            int(getattr(effective_trial_ctx, "challenge_vow_mask", 0))
            if effective_trial_ctx is not None
            else 0
        )
        if not is_valid_vow_mask(requested_vow_mask):
            raise BattleError("invalid trial challenge_vow_mask")
        if requested_vow_mask != 0:
            is_pve_request = request.match_mode in (MATCH_MODE_PVE_SOLO, MATCH_MODE_PVE_TEAM)
            is_npc_isolated = BOSS_TRIAL_KIND_PRACTICE_DUMMY <= boss_trial_kind <= BOSS_TRIAL_KIND_CHARACTER_TALE
            if (
                not is_pve_request
                or not is_boss_trial_kind(boss_trial_kind)
                or self.tower_context is not None
                or self.custom_duel_rules is not None
                or is_npc_isolated
            ):
                raise BattleError("trial challenge_vow_mask unsupported for battle")
            self.trial_vow_mask = requested_vow_mask
            if self.has_trial_vow(VOW_TIGHT_ROUNDS):
                max_rounds = tighten_round_limit(max_rounds)

        has_festival_activity = (
            request.HasField("activity_context") and request.activity_context.kind == 2
        )
        if boss_trial_kind == BOSS_TRIAL_KIND_FESTIVAL_BEAST or has_festival_activity:
            if (
                boss_trial_kind != BOSS_TRIAL_KIND_FESTIVAL_BEAST
                or not has_festival_activity
                or request.match_mode != MATCH_MODE_PVE_SOLO
                or len(request.players) != 1
                or len(request.players[0].pets) != 1
                or not request.activity_context.HasField("festival_beast")
            ):
                raise BattleError("invalid festival beast battle admission")
            fb = request.activity_context.festival_beast
            if (
                fb.activity_instance_id == 0
                or not fb.reward_identity
                or fb.required_wins == 0
                or fb.locked_pet_id == 0
                or request.players[0].pets[0].pet_id != fb.locked_pet_id
                or fb.boss_health == 0
                or fb.round_limit == 0
                or fb.cycle_rounds == 0
                or fb.first_heavy_round == 0
                or fb.first_heavy_round > fb.cycle_rounds
                or fb.telegraph_lead_rounds == 0
                or fb.telegraph_lead_rounds >= fb.first_heavy_round
                or fb.heavy_damage_percent == 0
            ):
                raise BattleError("invalid festival beast frozen context")
            max_rounds = fb.round_limit

        self.max_rounds = max_rounds
        self.round_index = 1
        self.outcome = 0
        self.surrendered_team: int | None = None
        self.team_surrender_votes: list[Message] = [
            protocol.message("BattleSurrenderVoteState"),
            protocol.message("BattleSurrenderVoteState"),
        ]
        self.consecutive_idle_rounds_by_player: dict[int, int] = {}
        self.actors: dict[int, Message] = {}
        self.items: dict[int, list[Message]] = {}
        self.pending: dict[int, Message] = {}
        self.items_used: Counter[int] = Counter()
        self.items_consumed: dict[int, Counter[int]] = {}
        self.capture_rates = capture_rates or {}  # 怪物表号 → 满血时的捕捉成功率（万分比）
        self.captured_pets: dict[int, list[int]] = {}  # 本人本局捉到的宠物种类，随结算入账
        self.last_action_order: list[int] = []
        self.defeated_monsters: list[int] = []
        self.effects = BattleEffects(self, buffs or {})
        self.skills = BattleSkills(self, skills, silence_permissions)
        self.configured = ConfiguredAbilitiesController(self)
        self.equipment_effects = EquipmentBattleEffects(self)
        self.pet_support = PetAndSupportEffects(self)
        self.season_rules = SeasonBattleRules
        self.trial_tracker = TrialFactTracker(self, effective_trial_ctx)
        self.monster_ai = MonsterAiRuntime(
            self, monster_ai_profiles, auto_human_like=auto_human_like_monster_ai,
        )
        self.encounter = EncounterV2Controller(
            self, request, boss_trial_kind=boss_trial_kind, battle_difficulty=battle_difficulty,
        )
        self.round_start_speeds: dict[int, int] = {}
        self.ai_controlled_players: set[int] = set()
        self.prep_active: bool = False
        self.prep_skill_ban_slots_per_team: int = 0
        self.prep_skill_protect_slots_per_team: int = 0
        self.ban_candidate_skill_ids: list[int] = []
        self.ban_candidate_skill_set: set[int] = set()
        self.team_a_banned_skill_ids: list[int] = []
        self.team_b_banned_skill_ids: list[int] = []
        self.team_a_protected_skill_id: int = 0
        self.team_b_protected_skill_id: int = 0
        self.countered_ban_skill_ids: list[int] = []
        self.banned_skill_ids: list[int] = []
        self.banned_skill_set: set[int] = set()
        self.prep_clone_vote_slots_per_player: int = 0
        self.clone_candidate_skill_ids: list[int] = []
        self.clone_candidate_skill_set: set[int] = set()
        self.cloned_skill_ids: list[int] = []
        self.team_a_cloned_skill_ids: list[int] = []
        self.team_b_cloned_skill_ids: list[int] = []
        self.validated_pets_by_player: dict[int, list[Message]] = {}
        self.standby_pet_pool_by_player: dict[int, list[Message]] = {}
        self.summon_pet_remaining_by_player: dict[int, int] = {}
        self.team_pings: list[dict[int, Message]] = [{}, {}]
        self.round_ping_count_by_player: dict[int, int] = {}
        self.active_season_weekly_affix_id: int = 0
        if (
            self.tower_context is None
            and self.custom_duel_rules is None
            and self.tactical_puzzle_context is None
            and not self.is_skill_clone_battle
            and self.active_leyline == TOURNAMENT_LEYLINE_UNSPECIFIED
            and boss_trial_kind != BOSS_TRIAL_KIND_FESTIVAL_BEAST
            and not has_festival_activity
            and request.players
        ):
            unanimous_affix = 0
            consistent = True
            for snap in request.players:
                cand = int(getattr(snap, "season_weekly_affix_id", 0))
                if not SeasonBattleRules.is_valid_weekly_affix_id(cand):
                    consistent = False
                    break
                if unanimous_affix == 0:
                    unanimous_affix = cand
                elif unanimous_affix != cand:
                    consistent = False
                    break
            if consistent and SeasonBattleRules.is_valid_weekly_affix_id(unanimous_affix):
                self.active_season_weekly_affix_id = unanimous_affix
        self._next_pet_actor_index: int = 0
        self.prep_options_by_player: dict[int, _PrepPlayerOptions] = {}
        self.team_formation_ids: list[int] = [0, 0]
        self.opening_shield_by_actor: dict[int, int] = {}
        self.opening_shield_capacity_by_actor: dict[int, int] = {}  # 每次加厚后等于当时的余额
        self.synergy_active_actor_ids: set[int] = set()
        self.total_damage_dealt_by_player: dict[int, int] = {}
        self.total_healing_done_by_player: dict[int, int] = {}
        self.total_controls_landed_by_player: dict[int, int] = {}
        self.primary_focus_damage_by_player: dict[int, int] = {}
        self.total_shield_granted_by_player: dict[int, int] = {}
        self.total_dispels_landed_by_player: dict[int, int] = {}
        self.damage_taken_by_player: dict[int, int] = {}
        self.low_hp_experienced_players: set[int] = set()
        self.peak_escalation_stacks: int = 0
        self._group = 0
        self._team_slots = [0, 0]
        slots = self._team_slots
        team_formation_min_slot: list[int | None] = [None, None]
        for player in request.players:
            actor_id = player.player_id
            if not 0 < actor_id < _ENGINE_ACTOR_FLAG or actor_id in self.actors or player.team_index > 1:
                raise BattleError("invalid player snapshot")
            if slots[player.team_index] >= 5:
                raise BattleError("too many players on one side")
            actor = self._actor(player, actor_id, _PLAYER, player.team_index, slots, player.player_name)
            fid = 0 if self.is_skill_clone_battle else int(getattr(player, "formation_id", 0))
            if team_formation_min_slot[player.team_index] is None or actor.formation_slot < team_formation_min_slot[player.team_index]:
                team_formation_min_slot[player.team_index] = actor.formation_slot
                self.team_formation_ids[player.team_index] = fid if is_valid_formation_id(fid) else 0
            if self.is_skill_clone_battle:
                mirror_atk = max(int(actor.physical_attack), int(actor.magic_attack))
                actor.physical_attack = mirror_atk
                actor.magic_attack = mirror_atk
            actor.appearance_id = player.appearance_id
            for skill_id, vfx_id in dict(getattr(player, "equipped_skill_vfx", {})).items():
                if skill_id and vfx_id:
                    actor.equipped_skill_vfx[int(skill_id)] = int(vfx_id)
            actor.formation_skin_id = int(getattr(player, "formation_skin_id", 0))
            actor.entrance_victory_skin_id = int(getattr(player, "entrance_victory_skin_id", 0))
            actor.class_id = player.class_id
            actor.gender = player.gender
            if self.is_ranked_battle and self.ranked_context is not None:
                streak = int(self.ranked_context.member_win_streaks.get(actor_id, 0))
                if streak >= MIN_WIN_STREAK_HIGHLIGHT:
                    actor.win_streak = streak
            if bool(getattr(player, "ai_controlled", False)):
                actor.is_auto = True
                self.ai_controlled_players.add(actor_id)
            elif bool(getattr(player, "offline_hosted", False)):
                # 挂机月卡离线托管：无客户端来开自动，开局即托管并计入进房与显式自动；不入 ai_controlled，重连后可取消。
                actor.is_auto = True
                self.trial_tracker.explicit_auto_players.add(actor_id)
                self.trial_tracker.entered_players.add(actor_id)
            if player.HasField("combat"):
                actor.combat.CopyFrom(player.combat)
            actor.buffs.extend(player.buffs)
            self.skills.initialize(actor, player)
            if player.HasField("equipment_effects"):
                if (
                    player.team_index == 0
                    and self.has_trial_vow(VOW_SINGLE_ARTIFACT)
                    and len(player.equipment_effects.artifacts) > 1
                ):
                    trimmed = type(player.equipment_effects)()
                    trimmed.CopyFrom(player.equipment_effects)
                    del trimmed.artifacts[1:]
                    if not self.equipment_effects.initialize_equipment(actor, trimmed):
                        raise BattleError("invalid equipment effects snapshot")
                elif not self.equipment_effects.initialize_equipment(actor, player.equipment_effects):
                    # 守旗阵托管快照是成员登记时抓拍的，之后改过配表就可能对不上：不带装备效果照常上阵，
                    # 不让一份旧快照拦住整局攻旗。真人快照取自这一刻，对不上照旧拒绝开局。
                    if actor_id not in self.ai_controlled_players:
                        raise BattleError("invalid equipment effects snapshot")
                    _LOG.warning(
                        "garrison snapshot equipment effects rejected; fighting without them: battle_id=%s player_id=%s",
                        self.battle_id, actor_id,
                    )
            if self.is_skill_clone_battle and actor.HasField("equipment_effects"):
                if actor.equipment_effects.HasField("season_seal"):
                    actor.equipment_effects.ClearField("season_seal")
                actor.ClearField("season_seal_state")
                self.equipment_effects.clear_season_seal_runtime(actor_id)
            self.items[actor_id] = []
            for item in () if self.is_guild_war_battle else player.items:  # 帮战不用局外背包里的道具
                if item.count:
                    entry = type(item)()
                    entry.CopyFrom(item)
                    self.items[actor_id].append(entry)

        # 守旗阵托管快照里的灵宠，登记之后可能已交易给本局的进攻方或别的守旗成员：真人快照里的优先，
        # 托管快照里重号或已失效的那只不上场（托管之间先到先得），不让一份旧快照拦住整局攻旗。
        live_pet_ids = {
            pet.pet_id for player in request.players if player.player_id not in self.ai_controlled_players
            for pet in player.pets if pet.pet_id
        }
        joined_pet_ids: set[int] = set()
        for player in request.players:
            if player.team_index == 0 and self.has_trial_vow(VOW_NO_PET):
                continue
            hosted = player.player_id in self.ai_controlled_players
            for pet in player.pets:
                if hosted and pet.pet_id in live_pet_ids | joined_pet_ids:
                    _LOG.warning(
                        "garrison snapshot pet already fights in this battle; skipped: battle_id=%s player_id=%s pet_id=%s",
                        self.battle_id, player.player_id, pet.pet_id,
                    )
                    continue
                if pet.pet_id in joined_pet_ids:
                    raise BattleError("invalid pet snapshot")
                try:
                    actor = self._build_pet_actor(
                        player, pet, _PET_ACTOR_BASE + self._next_pet_actor_index, slots[player.team_index],
                    )
                except BattleError as error:
                    if not hosted:
                        raise
                    _LOG.warning(
                        "garrison snapshot pet rejected; skipped: battle_id=%s player_id=%s pet_id=%s error=%s",
                        self.battle_id, player.player_id, pet.pet_id, error,
                    )
                    continue
                slots[player.team_index] += 1
                self._next_pet_actor_index += 1
                self.actors[actor.actor_id] = actor
                if pet.pet_id:
                    joined_pet_ids.add(pet.pet_id)
        self._init_tactical_prep(request)
        monster_list = list(monsters)
        if self.encounter.is_festival_beast:
            if len(monster_list) != 1:
                raise BattleError("festival beast battle requires exactly 1 boss monster")
        for index, monster in enumerate(monster_list):
            actor = self.protocol.message("BattleActorState")
            actor.CopyFrom(monster)
            actor.actor_id = _MONSTER_ACTOR_BASE + index
            actor.actor_type = _MONSTER
            actor.team_index = 1
            if self.encounter.is_festival_beast:
                fb = request.activity_context.festival_beast
                actor.is_boss = True
                if fb.boss_name:
                    actor.name = fb.boss_name
                actor.max_health = fb.boss_health
                actor.attributes.health = fb.boss_health
                actor.attributes.strength = 0
                actor.physical_attack = fb.boss_physical_attack
                actor.magic_attack = 0
                actor.attributes.armor = 0
                actor.defense = fb.boss_defense
                actor.attributes.resistance = fb.boss_resistance
                actor.attributes.speed = fb.boss_speed
                actor.attributes.critchance = 0
                actor.ClearField("combat")
                actor.ClearField("equipment_effects")
                actor.ClearField("pet_cultivation")
                actor.ClearField("skill_table_ids")
                actor.ClearField("runtime_skills")
                actor.capture_pet_table_id = 0
            if self.tower_context is not None and not self.encounter.is_festival_beast:
                if self.is_wuxing_realm_v2:
                    hp_pct = realm_monster_health_pct(self.tower_context.floor, self.tower_context.node_kind)
                    atk_pct = realm_monster_attack_pct(self.tower_context.floor, self.tower_context.node_kind)
                else:
                    hp_pct = tower_monster_health_pct(self.tower_context.floor)
                    atk_pct = tower_monster_attack_pct(self.tower_context.floor)
                actor.max_health = max(1, (actor.max_health * hp_pct) // 100)
                actor.attributes.health = actor.max_health
                if actor.attributes.strength > 0:
                    actor.attributes.strength = max(1, (actor.attributes.strength * atk_pct) // 100)
                if actor.physical_attack > 0:
                    actor.physical_attack = max(1, (actor.physical_attack * atk_pct) // 100)
                if actor.magic_attack > 0:
                    actor.magic_attack = max(1, (actor.magic_attack * atk_pct) // 100)
            if self.tactical_puzzle_context is not None:
                enemies = self.tactical_puzzle_context.spec.enemies
                if index < len(enemies):
                    enemy_spec = enemies[index]
                    base_max_hp = int(actor.max_health)
                    init_hp = tactical_puzzle_scale_pct(base_max_hp, int(enemy_spec.initial_hp_pct))
                    if init_hp > base_max_hp:
                        actor.max_health = init_hp
                    actor.attributes.health = init_hp
                    actor.attributes.speed = tactical_puzzle_apply_speed_delta(
                        int(actor.attributes.speed), int(enemy_spec.speed_delta_pct),
                    )
                    actor.capture_pet_table_id = 0
            if (
                self.encounter.boss_trial_kind == BOSS_TRIAL_KIND_GUARDIAN_RESCUE
                and not actor.is_boss
                and not self.encounter.protected_guard_actor_id
            ):  # 护卫救援：首个非首领单位站到玩家一侧受保护
                actor.team_index = 0
                self.encounter.protected_guard_actor_id = actor.actor_id
            actor.formation_slot = slots[actor.team_index]
            slots[actor.team_index] += 1
            self.actors[actor.actor_id] = actor
        if {actor.team_index for actor in self.actors.values()} != {0, 1}:
            raise BattleError("both sides need a unit")
        self.effects.sanitize()
        self.scripts = BattleScriptRuntime(self, request, monster_ids)
        # 战前明牌变阵期间延迟到 finalize_prep_phase 锁阵后再初始化开场光环/被动与中局唤灵池，防止替换首发宠残留旧光环。
        if not self.prep_active:
            self.rebuild_mid_battle_standby_pools()
            self.configured.initialize_abilities()
        self.trial_tracker.initialize(request)
        self.encounter.init_special_encounter_state()
        self.monster_ai.bind_actors()
        if self.tactical_puzzle_context is not None:
            self._apply_tactical_puzzle_setup()
        self._init_opening_shields()

    @property
    def is_in_prep_phase(self) -> bool:
        """当前是否处于战前明牌变阵/3-Ban 期。"""
        return self.prep_active

    @property
    def is_skill_clone_battle(self) -> bool:
        return self.skill_clone_rule != SKILL_CLONE_NONE

    def is_effective_single_cloned_skill(self, skill_id: int) -> bool:
        """单技克隆局里被选中的那一招：耗蓝减半、冷却更短的快节奏只给它，保底回蓝技能不吃。"""
        return self.skill_clone_rule == SKILL_CLONE_SINGLE_SKILL and self.cloned_skill_ids[:1] == [skill_id]

    @property
    def prep_timeout_ms(self) -> int:
        if self.skill_clone_rule == SKILL_CLONE_SINGLE_SKILL:
            return TACTICAL_PREP_CLONE_SINGLE_TIMEOUT_MS
        if self.is_skill_clone_battle or self.prep_skill_ban_slots_per_team > 0:
            return TACTICAL_PREP_WITH_BAN_TIMEOUT_MS
        return TACTICAL_PREP_TIMEOUT_MS

    @property
    def prep_duration_seconds(self) -> int:
        if self.skill_clone_rule == SKILL_CLONE_SINGLE_SKILL:
            return TACTICAL_PREP_CLONE_SINGLE_DURATION_SECONDS
        if self.is_skill_clone_battle or self.prep_skill_ban_slots_per_team > 0:
            return TACTICAL_PREP_WITH_BAN_DURATION_SECONDS
        return TACTICAL_PREP_DURATION_SECONDS

    def is_skill_banned(self, skill_id: int) -> bool:
        return skill_id != 0 and skill_id in self.banned_skill_set

    @property
    def is_summon_pet_enabled(self) -> bool:
        return (
            not self.pve
            and not self.uses_free_preset
            and (self.is_ranked_battle or self.match_mode == MATCH_MODE_SEASON_TOURNAMENT)
        )

    @property
    def summon_pet_unlock_round(self) -> int:
        return PVP_SUMMON_PET_UNLOCK_ROUND if self.is_summon_pet_enabled else 0

    def _build_pet_actor(
        self, owner_snapshot: Message, pet: Message, actor_id: int, formation_slot: int,
    ) -> Message:
        """按 C++ `BuildPetActor` 校验并构造单个灵宠战斗单位（供开局与变阵换宠复用）。"""
        allow_temp_pet = self.uses_free_preset
        is_temp_pet = bool(getattr(pet, "competitive_temporary", False))
        if is_temp_pet and not allow_temp_pet:
            raise BattleError("competitive_temporary pet rejected when use_free_preset is false")
        if not pet.pet_id and not (is_temp_pet and allow_temp_pet):
            raise BattleError("invalid pet snapshot")
        if pet.owner_player_id not in (0, owner_snapshot.player_id):
            raise BattleError("invalid pet snapshot")
        if pet.HasField("pet_cultivation") and not PetAndSupportEffects.valid_pet_cultivation(pet.pet_cultivation):
            raise BattleError("invalid pet cultivation snapshot")

        attributes = pet.base_attributes
        actor = self.protocol.message(
            "BattleActorState",
            actor_id=actor_id,
            actor_type=_PET,
            team_index=owner_snapshot.team_index,
            level=pet.level,
            attributes=attributes,
            max_health=pet.max_health or attributes.health,
            max_mana=pet.max_mana or attributes.mana,
            physical_attack=pet.physical_attack,
            magic_attack=pet.magic_attack,
            defense=pet.defense,
            formation_slot=formation_slot,
            owner_player_id=owner_snapshot.player_id,
            pet_table_id=pet.pet_table_id,
            pet_id=pet.pet_id,
            competitive_temporary=is_temp_pet,
            is_auto=True,
        )
        # 玩家起过名就用玩家的名；没起过发 Pet 表令牌，客户端按当前语种显示物种名。
        actor.name = pet.pet_name or encode_table("Pet", pet.pet_table_id, "name")
        if getattr(pet, "cosmetic_art_key", ""):
            actor.pet_cosmetic_art_key = pet.cosmetic_art_key
        self.skills.initialize(actor, pet, pet=True)
        if (
            actor.skill_ranks
            and owner_snapshot.player_id not in self.ai_controlled_players
            and not bool(getattr(owner_snapshot, "offline_hosted", False))
        ):
            # 会放技能的宝宝由主人下指令；守旗阵托管快照与离线托管没有真人出指令，它的灵宠一直自动，否则每回合都要等到超时。
            actor.is_auto = False
        if pet.HasField("pet_cultivation"):
            self.pet_support.initialize_pet_cultivation(actor, pet.pet_cultivation)
        return actor

    def _init_tactical_prep(self, request: Message) -> None:
        """初始化论剑 V3~V5 战前明牌变阵与 3-Ban 禁招配置（对照 C++ `InitTacticalPrep`）。"""
        self.prep_active = False
        self.prep_skill_ban_slots_per_team = 0
        self.prep_skill_protect_slots_per_team = 0
        self.ban_candidate_skill_ids.clear()
        self.ban_candidate_skill_set.clear()
        self.team_a_banned_skill_ids.clear()
        self.team_b_banned_skill_ids.clear()
        self.team_a_protected_skill_id = 0
        self.team_b_protected_skill_id = 0
        self.countered_ban_skill_ids.clear()
        self.banned_skill_ids.clear()
        self.banned_skill_set.clear()
        self.prep_clone_vote_slots_per_player = 0
        self.clone_candidate_skill_ids.clear()
        self.clone_candidate_skill_set.clear()
        self.cloned_skill_ids.clear()
        self.team_a_cloned_skill_ids.clear()
        self.team_b_cloned_skill_ids.clear()
        self.prep_options_by_player.clear()
        self.validated_pets_by_player.clear()
        self.standby_pet_pool_by_player.clear()
        self.summon_pet_remaining_by_player.clear()

        if self.is_skill_clone_battle:
            required_mask = (
                CLONE_POOL_MASK_SINGLE
                if self.skill_clone_rule == SKILL_CLONE_SINGLE_SKILL
                else CLONE_POOL_MASK_GENERAL
            )
            battle_active_season_id = 0
            for snap in request.players:
                if snap.active_season_id:
                    battle_active_season_id = int(snap.active_season_id)
                    break
            for sid, rule in sorted(self.skills.rules.items()):
                if (
                    rule.battle_model != 1
                    or rule.ability_kind != 1
                    or (rule.clone_pool_mask & required_mask) != required_mask
                ):
                    continue
                if rule.season_id != 0 and (battle_active_season_id == 0 or rule.season_id != battle_active_season_id):
                    continue
                if self.ban_control_skills and self.is_control_skill(rule):
                    continue
                if sid not in self.clone_candidate_skill_set:
                    self.clone_candidate_skill_set.add(sid)
                    self.clone_candidate_skill_ids.append(sid)
            self.clone_candidate_skill_ids.sort()
            if not self.clone_candidate_skill_ids:
                raise BattleError("empty skill clone candidate pool")
            self.prep_clone_vote_slots_per_player = skill_clone_vote_slots(self.skill_clone_rule)
            has_human = False
            for snapshot in request.players:
                ai_ctrl = bool(getattr(snapshot, "ai_controlled", False))
                opt = _PrepPlayerOptions(
                    team_index=snapshot.team_index,
                    active_season_id=0,
                    ai_controlled=ai_ctrl,
                    is_team_captain=bool(getattr(snapshot, "is_team_captain", False)),
                    ready=ai_ctrl,
                )
                if not ai_ctrl:
                    has_human = True
                self.prep_options_by_player[snapshot.player_id] = opt
            if has_human:
                self.prep_active = True
            else:
                self._resolve_skill_clone_selection()
                self._apply_cloned_skills_to_players()
            return

        is_formal_competitive = (
            not self.pve
            and not self.uses_free_preset
            and (self.is_ranked_battle or request.match_mode == MATCH_MODE_SEASON_TOURNAMENT)
        )
        requested_ban_slots = 0
        if not self.pve and not self.uses_free_preset:
            if request.match_mode == MATCH_MODE_SEASON_TOURNAMENT and self.tournament_context is not None:
                requested_ban_slots = int(getattr(self.tournament_context, "skill_ban_slots_per_team", 0))
            elif self.is_ranked_battle and self.ranked_context is not None:
                requested_ban_slots = int(getattr(self.ranked_context, "skill_ban_slots_per_team", 0))
            elif self.custom_duel_rules is not None and not self.custom_duel_rules.use_free_preset:
                requested_ban_slots = int(getattr(self.custom_duel_rules, "skill_ban_slots_per_team", 0))
        if requested_ban_slots > PREP_SKILL_BAN_SLOTS_PER_TEAM:
            raise BattleError("invalid skill_ban_slots_per_team")
        is_custom_duel_ban = not is_formal_competitive and requested_ban_slots > 0
        if not is_formal_competitive and not is_custom_duel_ban:
            return

        if requested_ban_slots > 0:
            battle_active_season_id = 0
            for snap in request.players:
                if snap.active_season_id:
                    battle_active_season_id = int(snap.active_season_id)
                    break
            for sid, rule in sorted(self.skills.rules.items()):
                if rule.battle_model != 1 or rule.ability_kind != 1 or not (1 <= rule.ban_pool_category <= 4):
                    continue
                if rule.season_id != 0 and (battle_active_season_id == 0 or rule.season_id != battle_active_season_id):
                    continue
                if self.ban_control_skills and self.is_control_skill(rule):
                    continue
                if sid not in self.ban_candidate_skill_set:
                    self.ban_candidate_skill_set.add(sid)
                    self.ban_candidate_skill_ids.append(sid)
            self.ban_candidate_skill_ids.sort()
            if self.ban_candidate_skill_ids:
                self.prep_skill_ban_slots_per_team = requested_ban_slots
                self.prep_skill_protect_slots_per_team = PREP_SKILL_PROTECT_SLOTS_PER_TEAM

        all_battle_pet_ids = {
            actor.pet_id
            for actor in self.actors.values()
            if actor.actor_type == _PET and actor.pet_id != 0
        }
        has_any_choice = False
        for snapshot in request.players:
            ai_ctrl = bool(getattr(snapshot, "ai_controlled", False))
            opt = _PrepPlayerOptions(
                team_index=snapshot.team_index,
                active_season_id=snapshot.active_season_id,
                ai_controlled=ai_ctrl,
                is_team_captain=bool(getattr(snapshot, "is_team_captain", False)),
                ready=ai_ctrl,
            )
            if is_formal_competitive:
                seen_seal_ids: set[int] = set()
                if snapshot.HasField("equipment_effects") and snapshot.equipment_effects.HasField("season_seal"):
                    equipped_seal = snapshot.equipment_effects.season_seal
                    opt.selected_seal_id = equipped_seal.seal_id
                    if equipped_seal.seal_id not in seen_seal_ids:
                        seen_seal_ids.add(equipped_seal.seal_id)
                        opt.available_seals.append(equipped_seal)
                for seal in getattr(snapshot, "available_season_seals", ()):
                    if not SeasonBattleRules.valid_seal_definition(
                        seal.season_id,
                        seal.seal_id,
                        seal.effect_id,
                        seal.bonus_bps,
                        seal.cap_bps,
                        seal.per_round_limit,
                        seal.battle_limit,
                        seal.active_rounds,
                        seal.health_threshold_bps,
                        int(getattr(seal, "resonance_skill_id", 0)),
                        int(getattr(seal, "resonance_kind", 0)),
                        int(getattr(seal, "resonance_param", 0)),
                    ):
                        raise BattleError("invalid available_season_seal snapshot")
                    if snapshot.active_season_id != 0 and seal.season_id != snapshot.active_season_id:
                        raise BattleError("available_season_seal season mismatch")
                    if seal.seal_id not in seen_seal_ids:
                        seen_seal_ids.add(seal.seal_id)
                        opt.available_seals.append(seal)
                opt.available_seals.sort(key=lambda s: s.seal_id)

                if snapshot.pets:
                    opt.available_pets.append(snapshot.pets[0])
                    opt.selected_pet_id = snapshot.pets[0].pet_id
                for standby in getattr(snapshot, "standby_pets", ()):
                    if bool(getattr(standby, "competitive_temporary", False)) or standby.pet_id == 0:
                        raise BattleError("invalid standby pet id or temporary flag")
                    if standby.owner_player_id not in (0, snapshot.player_id):
                        raise BattleError("standby pet ownership mismatch")
                    if standby.HasField("pet_cultivation") and not PetAndSupportEffects.valid_pet_cultivation(standby.pet_cultivation):
                        raise BattleError("invalid standby pet_cultivation")
                    if standby.pet_id == opt.selected_pet_id:
                        continue
                    if standby.pet_id in all_battle_pet_ids:
                        raise BattleError("duplicate standby pet_id across battle")
                    all_battle_pet_ids.add(standby.pet_id)
                    opt.available_pets.append(standby)

            if not opt.ai_controlled and (
                self.prep_skill_ban_slots_per_team > 0
                or len(opt.available_seals) > 1
                or len(opt.available_pets) > 1
                or (opt.selected_pet_id == 0 and len(opt.available_pets) > 0)
            ):
                has_any_choice = True
            if is_formal_competitive and not opt.ai_controlled and opt.available_pets:
                self.validated_pets_by_player[snapshot.player_id] = list(opt.available_pets)
            self.prep_options_by_player[snapshot.player_id] = opt

        if has_any_choice:
            self.prep_active = True
        else:
            self.prep_skill_ban_slots_per_team = 0
            self.prep_skill_protect_slots_per_team = 0
            self.ban_candidate_skill_ids.clear()
            self.ban_candidate_skill_set.clear()
            self.prep_options_by_player.clear()

    @staticmethod
    def _is_damage_clone_skill(rule: BattleSkill | None) -> bool:
        if rule is None:
            return False
        return (rule.action_tags & 3) != 0 or (rule.clone_pool_mask & CLONE_POOL_MASK_SINGLE) != 0

    def aggregate_team_clone_votes(self, team_index: int, max_slots: int) -> list[int]:
        """按队内得票 → 顺位 → 队长优先 → SplitMix64(seed^TEAM_SALT^sid) → sid 确定性聚合本队克隆意向。"""
        if not self.is_skill_clone_battle or max_slots <= 0:
            return []
        tally: dict[int, list[int | bool]] = {}
        for opt in self.prep_options_by_player.values():
            if opt.ai_controlled or opt.team_index != team_index:
                continue
            for idx, sid in enumerate(opt.nominated_clone_skill_ids):
                entry = tally.get(sid)
                if entry is None:
                    tally[sid] = [1, idx, opt.is_team_captain]
                else:
                    entry[0] = int(entry[0]) + 1
                    if idx < int(entry[1]):
                        entry[1] = idx
                    if opt.is_team_captain:
                        entry[2] = True
        if not tally:
            return []
        seed = int(self.create_request.seed) & U64_MAX
        team_salt = (PREP_CLONE_TEAM_HASH_SALT ^ ((int(team_index) & 0xFFFFFFFF) << 32)) & U64_MAX
        ordered = sorted(
            tally.items(),
            key=lambda item: (
                -int(item[1][0]),
                int(item[1][1]),
                not bool(item[1][2]),
                mix_seed_u64(seed ^ team_salt ^ (int(item[0]) & 0xFFFFFFFF)),
                int(item[0]),
            ),
        )
        return [sid for sid, _ in ordered[:max_slots]]

    def aggregate_global_clone_votes(self, max_slots: int, hash_salt: int) -> list[int]:
        """按全场得票 → 顺位 → SplitMix64(seed^SALT^sid) → sid 确定性聚合全场克隆投票。"""
        if not self.is_skill_clone_battle or max_slots <= 0:
            return []
        tally: dict[int, list[int]] = {}
        for opt in self.prep_options_by_player.values():
            if opt.ai_controlled:
                continue
            for idx, sid in enumerate(opt.nominated_clone_skill_ids):
                entry = tally.get(sid)
                if entry is None:
                    tally[sid] = [1, idx]
                else:
                    entry[0] += 1
                    if idx < entry[1]:
                        entry[1] = idx
        if not tally:
            return []
        seed = int(self.create_request.seed) & U64_MAX
        salt = int(hash_salt) & U64_MAX
        ordered = sorted(
            tally.items(),
            key=lambda item: (
                -item[1][0],
                item[1][1],
                mix_seed_u64(seed ^ salt ^ (int(item[0]) & 0xFFFFFFFF)),
                int(item[0]),
            ),
        )
        return [sid for sid, _ in ordered[:max_slots]]

    def _pick_deterministic_clone_fallback(self, count: int, extra_salt: int, ensure_damage: bool) -> list[int]:
        if count <= 0 or not self.clone_candidate_skill_ids:
            return []
        seed = int(self.create_request.seed) & U64_MAX
        salt = (PREP_CLONE_FALLBACK_HASH_SALT ^ int(extra_salt)) & U64_MAX

        def hash_key(sid: int) -> tuple[int, int]:
            return (mix_seed_u64(seed ^ salt ^ (int(sid) & 0xFFFFFFFF)), int(sid))

        result: list[int] = []
        picked: set[int] = set()
        if ensure_damage:
            damage_pool = [
                sid for sid in self.clone_candidate_skill_ids
                if self._is_damage_clone_skill(self.skills.rules.get(sid))
            ]
            damage_pool.sort(key=hash_key)
            min_damage = min(len(damage_pool), 2 if count >= 4 else 1)
            for sid in damage_pool[:min_damage]:
                if len(result) >= count:
                    break
                if sid not in picked:
                    picked.add(sid)
                    result.append(sid)
        combined = sorted(self.clone_candidate_skill_ids, key=hash_key)
        for sid in combined:
            if len(result) >= count:
                break
            if sid not in picked:
                picked.add(sid)
                result.append(sid)
        return result

    def _resolve_skill_clone_selection(self) -> None:
        self.team_a_cloned_skill_ids.clear()
        self.team_b_cloned_skill_ids.clear()
        self.cloned_skill_ids.clear()
        if self.skill_clone_rule == SKILL_CLONE_GLOBAL_SET:
            self.cloned_skill_ids.extend(
                self.aggregate_global_clone_votes(PREP_CLONE_GLOBAL_SLOTS, PREP_CLONE_GLOBAL_HASH_SALT)
            )
            if not self.cloned_skill_ids:
                self.cloned_skill_ids.extend(self._pick_deterministic_clone_fallback(PREP_CLONE_GLOBAL_SLOTS, 1, True))
        elif self.skill_clone_rule == SKILL_CLONE_TEAM_SPLIT:
            self.team_a_cloned_skill_ids.extend(self.aggregate_team_clone_votes(0, PREP_CLONE_TEAM_SPLIT_SLOTS))
            self.team_b_cloned_skill_ids.extend(self.aggregate_team_clone_votes(1, PREP_CLONE_TEAM_SPLIT_SLOTS))
            if not self.team_a_cloned_skill_ids:
                self.team_a_cloned_skill_ids.extend(
                    self._pick_deterministic_clone_fallback(PREP_CLONE_TEAM_SPLIT_SLOTS, 0x10, True)
                )
            if not self.team_b_cloned_skill_ids:
                self.team_b_cloned_skill_ids.extend(
                    self._pick_deterministic_clone_fallback(PREP_CLONE_TEAM_SPLIT_SLOTS, 0x20, True)
                )
            merged = sorted(set(self.team_a_cloned_skill_ids) | set(self.team_b_cloned_skill_ids))
            self.cloned_skill_ids.extend(merged)
        elif self.skill_clone_rule == SKILL_CLONE_SINGLE_SKILL:
            self.cloned_skill_ids.extend(
                self.aggregate_global_clone_votes(PREP_CLONE_SINGLE_SLOTS, PREP_CLONE_SINGLE_HASH_SALT)
            )
            if not self.cloned_skill_ids:
                self.cloned_skill_ids.extend(
                    self._pick_deterministic_clone_fallback(PREP_CLONE_SINGLE_SLOTS, 0x30, True)
                )

    def _apply_cloned_skills_to_players(self) -> None:
        if not self.is_skill_clone_battle:
            return
        final_skills = list(self.cloned_skill_ids)
        if self.skill_clone_rule != SKILL_CLONE_SINGLE_SKILL:
            has_damage = any(self._is_damage_clone_skill(self.skills.rules.get(sid)) for sid in final_skills)
            if not has_damage:
                fallback_damage_id = 0
                if SKILL_CLONE_FALLBACK_DAMAGE_SKILL_ID in self.skills.rules:
                    fallback_damage_id = SKILL_CLONE_FALLBACK_DAMAGE_SKILL_ID
                else:
                    for sid in self.clone_candidate_skill_ids:
                        if self._is_damage_clone_skill(self.skills.rules.get(sid)):
                            fallback_damage_id = sid
                            break
                if fallback_damage_id != 0 and fallback_damage_id not in final_skills:
                    final_skills.append(fallback_damage_id)
                    self.cloned_skill_ids.append(fallback_damage_id)
                    self.cloned_skill_ids.sort()
        if (
            SKILL_CLONE_BASE_MANA_RESTORE_SKILL_ID in self.skills.rules
            and SKILL_CLONE_BASE_MANA_RESTORE_SKILL_ID not in final_skills
        ):
            final_skills.append(SKILL_CLONE_BASE_MANA_RESTORE_SKILL_ID)
        for actor in self.actors.values():
            if actor.actor_type != _PLAYER:
                continue
            actor.ClearField("skill_table_ids")
            actor.skill_ranks.clear()
            for sid in final_skills:
                actor.skill_table_ids.append(sid)
                actor.skill_ranks[sid] = 1

    def aggregate_team_bans(self, team_index: int) -> list[int]:
        """按队内得票 → 顺位 → 队长优先 → SplitMix64(seed^sid) → sid 确定性聚合本队禁招。"""
        if self.prep_skill_ban_slots_per_team == 0:
            return []
        tally: dict[int, list[int | bool]] = {}
        for opt in self.prep_options_by_player.values():
            if opt.ai_controlled or opt.team_index != team_index:
                continue
            for idx, sid in enumerate(opt.nominated_ban_skill_ids):
                entry = tally.get(sid)
                if entry is None:
                    tally[sid] = [1, idx, opt.is_team_captain]
                else:
                    entry[0] = int(entry[0]) + 1
                    if idx < int(entry[1]):
                        entry[1] = idx
                    if opt.is_team_captain:
                        entry[2] = True
        if not tally:
            return []
        seed = int(self.create_request.seed)
        ordered = sorted(
            tally.items(),
            key=lambda item: (
                -int(item[1][0]),
                int(item[1][1]),
                not bool(item[1][2]),
                mix_seed_u64(seed ^ item[0]),
                item[0],
            ),
        )
        return [sid for sid, _ in ordered[: self.prep_skill_ban_slots_per_team]]

    def aggregate_team_protect(self, team_index: int) -> int:
        """按队内得票 → 队长优先 → SplitMix64(seed^SALT^sid) → sid 确定性聚合本队护招。"""
        if self.prep_skill_protect_slots_per_team == 0:
            return 0
        tally: dict[int, list[int | bool]] = {}
        for opt in self.prep_options_by_player.values():
            if opt.ai_controlled or opt.team_index != team_index or opt.nominated_protect_skill_id == 0:
                continue
            sid = opt.nominated_protect_skill_id
            entry = tally.get(sid)
            if entry is None:
                tally[sid] = [1, opt.is_team_captain]
            else:
                entry[0] = int(entry[0]) + 1
                if opt.is_team_captain:
                    entry[1] = True
        if not tally:
            return 0
        seed = int(self.create_request.seed)
        ordered = sorted(
            tally.items(),
            key=lambda item: (
                -int(item[1][0]),
                not bool(item[1][1]),
                mix_seed_u64(seed ^ PREP_PROTECT_HASH_SALT ^ item[0]),
                item[0],
            ),
        )
        return ordered[0][0]

    def all_prep_players_ready(self) -> bool:
        """判定全部非 AI 参战者是否已完成变阵锁定。"""
        if not self.prep_active:
            return True
        return all(opt.ready for opt in self.prep_options_by_player.values() if not opt.ai_controlled)

    def update_battle_prep(
        self,
        player_id: int,
        selected_seal_id: int,
        selected_pet_id: int,
        ready: bool,
        *,
        deadline_ms: int = 0,
        update_banned_skills: bool = False,
        banned_skill_ids: Iterable[int] = (),
        update_protected_skill: bool = False,
        protected_skill_id: int = 0,
        update_cloned_skills: bool = False,
        cloned_skill_ids: Iterable[int] = (),
    ) -> tuple[int, Message | None]:
        """处理单个参战者的战前变阵、3-Ban + 1-Protect 与技能克隆投票提名提交，返回 `(tip_error, viewer_prep_state)`。"""
        if self.outcome != 0 or not self.prep_active:
            return _FEATURE, None
        opt = self.prep_options_by_player.get(player_id)
        if opt is None or opt.ai_controlled:
            return _INVALID, None

        ban_list = [int(sid) for sid in banned_skill_ids]
        protect_id = int(protected_skill_id)
        clone_list = [int(sid) for sid in cloned_skill_ids]
        if opt.ready:
            seal_changed = selected_seal_id != 0 and selected_seal_id != opt.selected_seal_id
            pet_changed = selected_pet_id != 0 and selected_pet_id != opt.selected_pet_id
            ban_changed = update_banned_skills and ban_list != opt.nominated_ban_skill_ids
            protect_changed = update_protected_skill and protect_id != opt.nominated_protect_skill_id
            clone_changed = update_cloned_skills and clone_list != opt.nominated_clone_skill_ids
            if seal_changed or pet_changed or ban_changed or protect_changed or clone_changed:
                return _FEATURE, None
            return 0, self.build_prep_state_for_viewer(player_id, deadline_ms)

        if selected_seal_id != 0 and not any(s.seal_id == selected_seal_id for s in opt.available_seals):
            return _INVALID, None
        if selected_pet_id != 0 and not any(p.pet_id == selected_pet_id for p in opt.available_pets):
            return _INVALID, None
        if update_banned_skills:
            if self.prep_skill_ban_slots_per_team == 0:
                if ban_list:
                    return _FEATURE, None
            else:
                if len(ban_list) > self.prep_skill_ban_slots_per_team:
                    return _INVALID, None
                seen_bans: set[int] = set()
                for sid in ban_list:
                    if sid not in self.ban_candidate_skill_set or sid in seen_bans:
                        return _INVALID, None
                    seen_bans.add(sid)
        if update_protected_skill:
            if self.prep_skill_protect_slots_per_team == 0:
                if protect_id != 0:
                    return _FEATURE, None
            elif protect_id != 0 and protect_id not in self.ban_candidate_skill_set:
                return _INVALID, None
        if update_cloned_skills:
            if not self.is_skill_clone_battle or self.prep_clone_vote_slots_per_player == 0:
                if clone_list:
                    return _FEATURE, None
            else:
                if len(clone_list) > self.prep_clone_vote_slots_per_player:
                    return _INVALID, None
                seen_clones: set[int] = set()
                for sid in clone_list:
                    if sid not in self.clone_candidate_skill_set or sid in seen_clones:
                        return _INVALID, None
                    seen_clones.add(sid)
        resulting_bans = ban_list if update_banned_skills else opt.nominated_ban_skill_ids
        resulting_protect = protect_id if update_protected_skill else opt.nominated_protect_skill_id
        if resulting_protect != 0 and resulting_protect in resulting_bans:
            return _INVALID, None

        if selected_seal_id != 0:
            opt.selected_seal_id = selected_seal_id
        if selected_pet_id != 0:
            opt.selected_pet_id = selected_pet_id
        if update_banned_skills:
            opt.nominated_ban_skill_ids = ban_list
        if update_protected_skill:
            opt.nominated_protect_skill_id = protect_id
        if update_cloned_skills:
            opt.nominated_clone_skill_ids = clone_list
        if ready:
            opt.ready = True
        return 0, self.build_prep_state_for_viewer(player_id, deadline_ms)

    def finalize_prep_phase(self) -> bool:
        """锁定战前变阵与双方 3-Ban + 1-Protect：应用赛季印、首发宠，重建中局唤灵池并初始化全部开场光环/被动。"""
        if not self.prep_active:
            return False

        if self.prep_skill_ban_slots_per_team > 0:
            self.team_a_banned_skill_ids = self.aggregate_team_bans(0)
            self.team_b_banned_skill_ids = self.aggregate_team_bans(1)
            self.team_a_protected_skill_id = (
                self.aggregate_team_protect(0) if self.prep_skill_protect_slots_per_team > 0 else 0
            )
            self.team_b_protected_skill_id = (
                self.aggregate_team_protect(1) if self.prep_skill_protect_slots_per_team > 0 else 0
            )
            banned_set: set[int] = set()
            countered_set: set[int] = set()
            for sid in self.team_a_banned_skill_ids:
                if self.team_b_protected_skill_id and sid == self.team_b_protected_skill_id:
                    countered_set.add(sid)
                else:
                    banned_set.add(sid)
            for sid in self.team_b_banned_skill_ids:
                if self.team_a_protected_skill_id and sid == self.team_a_protected_skill_id:
                    countered_set.add(sid)
                else:
                    banned_set.add(sid)
            countered_set -= banned_set
            self.banned_skill_set = banned_set
            self.banned_skill_ids = sorted(banned_set)
            self.countered_ban_skill_ids = sorted(countered_set)

        if self.is_skill_clone_battle:
            self._resolve_skill_clone_selection()
            self._apply_cloned_skills_to_players()

        snap_by_player = {snap.player_id: snap for snap in self.create_request.players}
        for player_id, opt in sorted(self.prep_options_by_player.items()):
            # 1. 仅替换单槽赛季印机制（不重算基础气血/防御万分比）。
            if opt.selected_seal_id != 0:
                actor = self.actors.get(player_id)
                if actor is not None:
                    for seal in opt.available_seals:
                        if seal.seal_id == opt.selected_seal_id:
                            if (
                                not actor.equipment_effects.HasField("season_seal")
                                or actor.equipment_effects.season_seal.seal_id != opt.selected_seal_id
                            ):
                                actor.equipment_effects.season_seal.CopyFrom(seal)
                                actor.ClearField("season_seal_state")
                                self.equipment_effects.clear_season_seal_runtime(player_id)
                            break

            # 2. 替换或补发首发灵宠（原地保留局内 actor_id 与阵位）。
            if opt.selected_pet_id != 0:
                chosen_pet = next((p for p in opt.available_pets if p.pet_id == opt.selected_pet_id), None)
                owner_snap = snap_by_player.get(player_id)
                if chosen_pet is not None and owner_snap is not None:
                    existing_pet = next(
                        (a for a in self.actors.values() if a.actor_type == _PET and a.owner_player_id == player_id),
                        None,
                    )
                    if existing_pet is not None:
                        if existing_pet.pet_id != chosen_pet.pet_id:
                            rebuilt = self._build_pet_actor(
                                owner_snap, chosen_pet, existing_pet.actor_id, existing_pet.formation_slot,
                            )
                            self.actors[existing_pet.actor_id] = rebuilt
                    else:
                        new_actor_id = _PET_ACTOR_BASE + self._next_pet_actor_index
                        self._next_pet_actor_index += 1
                        slot = self._team_slots[opt.team_index]
                        self._team_slots[opt.team_index] += 1
                        added = self._build_pet_actor(owner_snap, chosen_pet, new_actor_id, slot)
                        self.actors[new_actor_id] = added

        self.prep_active = False
        self.round_ping_count_by_player.clear()
        self.rebuild_mid_battle_standby_pools()
        self.configured.initialize_abilities()
        self._init_opening_shields()
        return True

    @staticmethod
    def _populate_pet_option(pet: Message, dst: Message) -> None:
        dst.pet_id = pet.pet_id
        dst.pet_table_id = pet.pet_table_id
        dst.pet_name = pet.pet_name
        dst.level = pet.level
        dst.max_health = pet.max_health or pet.base_attributes.health
        dst.speed = pet.base_attributes.speed
        dst.physical_attack = pet.physical_attack
        dst.magic_attack = pet.magic_attack
        dst.defense = pet.defense
        dst.skill_table_ids.extend(pet.skill_table_ids)

    def rebuild_mid_battle_standby_pools(self) -> None:
        """战前锁阵后构建每名自养竞技玩家的中局备选灵宠池与单局限 1 次唤灵配额。"""
        self.standby_pet_pool_by_player.clear()
        self.summon_pet_remaining_by_player.clear()
        if not self.is_summon_pet_enabled:
            return
        for player_id, all_pets in self.validated_pets_by_player.items():
            active_pet_id = next(
                (a.pet_id for a in self.actors.values() if a.actor_type == _PET and a.owner_player_id == player_id and a.pet_id),
                0,
            )
            reserve = [p for p in all_pets if p.pet_id and p.pet_id != active_pet_id]
            if reserve:
                self.standby_pet_pool_by_player[player_id] = reserve
                self.summon_pet_remaining_by_player[player_id] = 1

    def summon_pet_remaining(self, player_id: int) -> int:
        if self.prep_active or not self.is_summon_pet_enabled:
            return 0
        return self.summon_pet_remaining_by_player.get(player_id, 0)

    def check_summon_pet(self, actor: Message, summon_pet_id: int) -> int:
        """校验第 2 回合起中局临阵唤灵动作合法性（对照 C++ `CheckSummonPet`）。"""
        if actor.actor_type != _PLAYER:
            return _INVALID
        if not self.is_summon_pet_enabled or self.round_index < PVP_SUMMON_PET_UNLOCK_ROUND:
            return _FEATURE
        if self.summon_pet_remaining(actor.actor_id) == 0:
            return _FEATURE
        if not summon_pet_id:
            return _INVALID
        pool = self.standby_pet_pool_by_player.get(actor.actor_id)
        if not pool:
            return _FEATURE
        if not any(p.pet_id == summon_pet_id for p in pool):
            return _INVALID
        if any(a.actor_type == _PET and a.owner_player_id == actor.actor_id and a.pet_id == summon_pet_id for a in self.actors.values()):
            return _INVALID
        return 0

    def execute_summon_pet(self, actor: Message, summon_pet_id: int, turn: Message, group: int) -> None:
        """执行中局临阵唤灵：以新 actor_id 原位替换旧宠、清旧宠待执行动作并初始化新宠被动/光环。"""
        if self.check_summon_pet(actor, summon_pet_id) != 0:
            return
        owner_id = actor.actor_id
        owner_snap = next((s for s in self.create_request.players if s.player_id == owner_id), None)
        pool = self.standby_pet_pool_by_player.get(owner_id)
        if owner_snap is None or not pool:
            return
        chosen_pet = next((p for p in pool if p.pet_id == summon_pet_id), None)
        if chosen_pet is None:
            return
        existing_pet = next(
            (a for a in self.actors.values() if a.actor_type == _PET and a.owner_player_id == owner_id),
            None,
        )
        if existing_pet is not None:
            formation_slot = existing_pet.formation_slot
        else:
            formation_slot = self._team_slots[actor.team_index]
            self._team_slots[actor.team_index] += 1
        new_actor_id = _PET_ACTOR_BASE + self._next_pet_actor_index
        self._next_pet_actor_index += 1
        summoned = self._build_pet_actor(owner_snap, chosen_pet, new_actor_id, formation_slot)
        if summoned.skill_ranks:
            # 会放技能的新宠跟主人此刻的自动状态走，与 set_auto 同口径，不看开局快照。
            summoned.is_auto = actor.is_auto
        if existing_pet is None:
            self.actors[new_actor_id] = summoned
        else:
            # 新宠占旧宠的次序：回合末按单位次序结算，挪到最后会改变结算先后。
            self.pending.pop(existing_pet.actor_id, None)
            self.actors = {
                unit.actor_id: unit
                for unit in (summoned if unit is existing_pet else unit for unit in self.actors.values())
            }
        self.summon_pet_remaining_by_player[owner_id] = 0
        self.standby_pet_pool_by_player.pop(owner_id, None)
        self._event(
            turn, group, EVENT_SUMMON_PET, actor, summoned,
            skill_table_id=summoned.pet_table_id,
            success=True,
            target_health_after=summoned.attributes.health,
            target_mana_after=summoned.attributes.mana,
        )
        self.configured.initialize_abilities_for_actor(summoned, turn, group)

    def fill_summon_state_for_viewer(self, state: Message, viewer_player_id: int) -> None:
        state.ClearField("self_standby_pets")
        state.ClearField("self_summon_pet_remaining")
        if not viewer_player_id or self.prep_active or not self.is_summon_pet_enabled:
            return
        remaining = self.summon_pet_remaining(viewer_player_id)
        state.self_summon_pet_remaining = remaining
        if remaining == 0:
            return
        for pet in self.standby_pet_pool_by_player.get(viewer_player_id, ()):
            self._populate_pet_option(pet, state.self_standby_pets.add())

    def fill_skill_block_reasons_for_viewer(self, state: Message, viewer_player_id: int) -> None:
        """给观看者本人和他的宝宝填上此刻放不出来的技能与原因；对局结束后不再提示（对照 `FillSkillCastStateForViewer`）。"""
        if self.outcome:
            return
        for visible in state.actors:
            actor = self.actors.get(visible.actor_id)
            if (
                actor is None or not _active(actor)
                or viewer_player_id not in (actor.actor_id, actor.owner_player_id)
            ):
                continue
            for skill_id, reason in self.configured.skill_block_reasons(actor).items():
                visible.skill_block_reasons[skill_id] = reason

    def submit_battle_ping(self, player_id: int, target_actor_id: int, kind: int) -> tuple[int, Message | None]:
        """队内一键战术标点（532/533）：每回合限 2 次，仅同队可见且校验目标阵营。"""
        if self.outcome != 0:
            return _FEATURE, None
        sender = self.actors.get(player_id)
        if sender is None or sender.actor_type != _PLAYER or sender.fled or sender.team_index > 1:
            return _INVALID, None
        sender_team = sender.team_index
        team_player_count = sum(
            1 for a in self.actors.values() if a.actor_type == _PLAYER and a.team_index == sender_team
        )
        if team_player_count < 2:
            return _FEATURE, None
        if kind not in (1, 2, 3, 4):
            return _INVALID, None
        target = self.actors.get(target_actor_id)
        if target is None or not _active(target):
            return _INVALID, None
        if kind in (1, 2) and target.team_index == sender_team:
            return _INVALID, None
        if kind == 3 and target.team_index != sender_team:
            return _INVALID, None
        used = self.round_ping_count_by_player.get(player_id, 0)
        if used >= MAX_BATTLE_PINGS_PER_ROUND:
            return ERR_RATE_LIMIT_EXCEEDED, None
        self.round_ping_count_by_player[player_id] = used + 1
        ping = self.protocol.message(
            "BattleTacticalPing",
            sender_player_id=player_id,
            target_actor_id=target_actor_id,
            kind=kind,
            round_index=0 if self.prep_active else self.round_index,
        )
        self.team_pings[sender_team][player_id] = ping
        out = self.protocol.message("BattleTacticalPing")
        out.CopyFrom(ping)
        return 0, out

    def fill_team_pings_for_viewer(self, state: Message, viewer_player_id: int) -> None:
        state.ClearField("team_pings")
        if not viewer_player_id or self.outcome != 0:
            return
        team = self.team_index_of_player(viewer_player_id)
        if team is None or team > 1:
            return
        for _, ping in sorted(self.team_pings[team].items()):
            state.team_pings.add().CopyFrom(ping)

    def build_prep_state_for_viewer(self, viewer_player_id: int, deadline_ms: int = 0) -> Message:
        """按收信视角脱敏构建 `BattlePrepState`（本人看全部可选+同队态+宿敌提示，观众仅看倒计时）。"""
        out = self.protocol.message("BattlePrepState")
        if not self.prep_active:
            return out
        out.active = True
        out.deadline_ms = deadline_ms
        out.duration_seconds = self.prep_duration_seconds
        out.skill_ban_slots_per_team = self.prep_skill_ban_slots_per_team
        out.skill_protect_slots_per_team = self.prep_skill_protect_slots_per_team
        if self.is_skill_clone_battle:
            out.skill_clone_rule = self.skill_clone_rule
            out.clone_vote_slots_per_player = self.prep_clone_vote_slots_per_player
        if not viewer_player_id:
            return out
        self_opt = self.prep_options_by_player.get(viewer_player_id)
        if self_opt is None:
            return out
        for seal in self_opt.available_seals:
            out.self_available_seals.add(seal_id=seal.seal_id, effect_id=seal.effect_id)
        for pet in self_opt.available_pets:
            self._populate_pet_option(pet, out.self_available_pets.add())
        out.ban_candidate_skill_ids.extend(self.ban_candidate_skill_ids)
        if self.is_skill_clone_battle:
            out.clone_candidate_skill_ids.extend(self.clone_candidate_skill_ids)
        teammate_equipped: set[int] = set()
        for member_id, opt in sorted(self.prep_options_by_player.items()):
            if opt.team_index != self_opt.team_index:
                continue
            ps = out.team_states.add(
                player_id=member_id,
                team_index=opt.team_index,
                selected_seal_id=opt.selected_seal_id,
                selected_pet_id=opt.selected_pet_id,
                ready=opt.ready,
            )
            ps.nominated_ban_skill_ids.extend(opt.nominated_ban_skill_ids)
            if opt.nominated_protect_skill_id:
                ps.nominated_protect_skill_id = opt.nominated_protect_skill_id
            if self.is_skill_clone_battle and opt.nominated_clone_skill_ids:
                ps.nominated_clone_skill_ids.extend(opt.nominated_clone_skill_ids)
            if opt.selected_pet_id != 0:
                chosen = next((p for p in opt.available_pets if p.pet_id == opt.selected_pet_id), None)
                if chosen is not None:
                    ps.selected_pet_table_id = chosen.pet_table_id
                    ps.selected_pet_name = chosen.pet_name
            if member_id != viewer_player_id and self.ban_candidate_skill_set:
                member_actor = self.actors.get(member_id)
                if member_actor is not None:
                    for sid in member_actor.skill_table_ids:
                        if sid in self.ban_candidate_skill_set:
                            teammate_equipped.add(int(sid))
                pet_handled = False
                if opt.selected_pet_id != 0:
                    chosen_pet = next((p for p in opt.available_pets if p.pet_id == opt.selected_pet_id), None)
                    if chosen_pet is not None:
                        for sid in chosen_pet.skill_table_ids:
                            if sid in self.ban_candidate_skill_set:
                                teammate_equipped.add(int(sid))
                        pet_handled = True
                if not pet_handled:
                    for actor in self.actors.values():
                        if actor.actor_type == _PET and actor.owner_player_id == member_id:
                            for sid in actor.skill_table_ids:
                                if sid in self.ban_candidate_skill_set:
                                    teammate_equipped.add(int(sid))
        out.team_effective_ban_skill_ids.extend(self.aggregate_team_bans(self_opt.team_index))
        if self.is_skill_clone_battle:
            out.team_effective_clone_skill_ids.extend(
                self.aggregate_team_clone_votes(self_opt.team_index, self.prep_clone_vote_slots_per_player)
            )
        if self.prep_skill_protect_slots_per_team > 0:
            effective_protect = self.aggregate_team_protect(self_opt.team_index)
            if effective_protect:
                out.team_effective_protected_skill_id = effective_protect
        if teammate_equipped:
            out.teammate_equipped_skill_ids.extend(sorted(teammate_equipped))
        if self.ranked_context is not None:
            for enc in getattr(self.ranked_context, "rivalry_encounters", ()):
                if enc.player_id != viewer_player_id or not enc.opponent_id:
                    continue
                opp = self.actors.get(enc.opponent_id)
                if opp is None or opp.actor_type != _PLAYER or opp.team_index == self_opt.team_index:
                    continue
                dst = out.self_rivalries.add()
                dst.CopyFrom(enc)
                if not dst.opponent_name and opp.name:
                    dst.opponent_name = opp.name
        return out

    def fill_prep_state_for_viewer(self, state: Message, viewer_player_id: int, deadline_ms: int = 0) -> None:
        state.ClearField("prep_state")
        if not self.prep_active:
            return
        state.prep_state.CopyFrom(self.build_prep_state_for_viewer(viewer_player_id, deadline_ms))

    @property
    def is_ranked_battle(self) -> bool:
        return self.ranked_context is not None and self.ranked_context.season_id != 0

    @property
    def uses_free_preset(self) -> bool:
        return (
            (self.ranked_context is not None and bool(self.ranked_context.use_free_preset))
            or (self.custom_duel_rules is not None and bool(self.custom_duel_rules.use_free_preset))
            or (self.tower_context is not None and bool(getattr(self.tower_context, "use_free_preset", False)))
        )

    @property
    def is_wuxing_realm_v2(self) -> bool:
        """当前战斗是否为五行幻境 V2（6 关分岔奇策秘境）。"""
        return (
            self.tower_context is not None
            and int(getattr(self.tower_context, "realm_version", 0)) >= WUXING_REALM_V2_VERSION
        )

    def has_realm_boon(self, boon_id: int) -> bool:
        """判定本场五行幻境 V2 是否激活指定奇策。"""
        return self.is_wuxing_realm_v2 and (self.boon_runtime.boon_mask & realm_boon_bit(boon_id)) != 0

    def has_realm_resonance(self, element: int) -> bool:
        """判定本场五行幻境 V2 是否点亮指定五行 3 同系共鸣。"""
        return self.is_wuxing_realm_v2 and element != 0 and self.boon_runtime.resonance_element == element

    def is_wuxing_free_first_cast(self, actor: Message) -> bool:
        """621 润脉免耗：判定该友方单位本回合首招主动技能是否免蓝耗。"""
        return (
            actor.team_index == 0
            and self.has_realm_boon(BOON_WATER_FREE_FIRST_CAST)
            and actor.actor_id not in self.boon_runtime.free_mana_used_this_round
        )

    def mark_wuxing_free_first_cast_used(self, actor: Message) -> None:
        """消耗 621 润脉免耗本回合首招免蓝标记。"""
        if actor.team_index == 0 and self.has_realm_boon(BOON_WATER_FREE_FIRST_CAST):
            self.boon_runtime.free_mana_used_this_round.add(actor.actor_id)

    def mark_wuxing_heal_shield_empowered(self, target: Message) -> None:
        """612 灵露蓄势：友方获得治疗或护盾后标记下次直击 +20% 伤害。"""
        if target.team_index == 0 and self.has_realm_boon(BOON_WOOD_HEAL_EMPOWER):
            self.boon_runtime.heal_shield_empowered_actors.add(target.actor_id)

    def has_extend_control_boon(self, caster: Message, target: Message) -> bool:
        """622 寒渊延控：己方给敌方挂的硬控多持续 1 回合，没挂上则改挂易伤。"""
        return caster.team_index == 0 and target.team_index != 0 and self.has_realm_boon(BOON_WATER_EXTEND_CONTROL)

    def mark_vulnerable_by_failed_control(self, target: Message) -> None:
        """622 寒渊延控：硬控被免疫或抵抗后，目标 2 回合内受直伤 +18%。"""
        self.boon_runtime.vulnerable_until_round[target.actor_id] = self.round_index + 2

    def water_resonance_cooldown(self, actor: Message, rounds: int) -> int:
        """3 水共鸣：己方主动技能冷却少 1 回合（最低 1 回合），挂冷却时就减好，回合末照常每回合减 1。"""
        return rounds - 1 if rounds > 1 and actor.team_index == 0 and self.has_realm_resonance(WUXING_ELEMENT_WATER) else rounds

    def water_resonance_mana_regen(self, receiver: Message, amount: int) -> int:
        """3 水共鸣：己方法力回复 +30%。凡是「回复」都过这里，返还耗蓝的不算。"""
        return amount * 130 // 100 if receiver.team_index == 0 and self.has_realm_resonance(WUXING_ELEMENT_WATER) else amount

    def shield_totals_of(self, target: Message) -> tuple[int, int]:
        """单位身上没耗尽的护盾合计，返回（余额, 上限）：首领灵障、开局护盾与护盾条目（对照 `ShieldTotalsOf`）。"""
        actor_id, encounter = target.actor_id, self.encounter
        shields = [(self.opening_shield_by_actor.get(actor_id, 0), self.opening_shield_capacity_by_actor.get(actor_id, 0))]
        if encounter.boss_trial_kind == BOSS_TRIAL_KIND_BARRIER and target.is_boss:
            shields.append((encounter.boss_barrier_shield, encounter.boss_barrier_shield_capacity))
        shields += [
            (entry.remaining_capacity, entry.snapshot_value)
            for entry in target.buffs if self.equipment_effects.is_shield_entry(entry)
        ]
        alive = [(remaining, capacity) for remaining, capacity in shields if remaining > 0]
        return min(U64_MAX, sum(remaining for remaining, _ in alive)), min(U64_MAX, sum(capacity for _, capacity in alive))

    def trigger_clutch_shield(self, target: Message) -> None:
        """642 绝境磐石：每战首次气血跌破 35% 获得 25% 最大气血的护盾；掉血、付气血都算。"""
        if (
            target.team_index != 0
            or not _active(target)
            or not self.has_realm_boon(BOON_EARTH_CLUTCH_SHIELD)
            or target.attributes.health * 100 >= target.max_health * 35
            or target.actor_id in self.boon_runtime.emergency_shield_triggered
        ):
            return
        self.boon_runtime.emergency_shield_triggered.add(target.actor_id)
        self.add_opening_shield(target.actor_id, max(1, target.max_health * 25 // 100))
        self.mark_wuxing_heal_shield_empowered(target)

    def apply_shield_shatter_blast(
        self, attacker: Message, target: Message, broken_capacity: int, turn: Message, group: int, hit_index: int = 0,
    ) -> None:
        """631 焚盾爆炎：任意护盾碎裂时，按碎掉的护盾上限 30% 对敌方全体造成真伤（封顶 1800）。"""
        if broken_capacity <= 0 or not self.has_realm_boon(BOON_FIRE_SHIELD_BLAST):
            return
        blast = min(BOON_SHIELD_SHATTER_DAMAGE_CAP, max(1, broken_capacity * 30 // 100))
        source_id = attacker.actor_id if attacker.team_index == 0 else target.actor_id
        for enemy in self.actors.values():
            if enemy.team_index == 1:
                self._deal_true_proc_damage(turn, group, source_id, enemy, blast, hit_index)

    @property
    def active_leyline(self) -> int:
        """返回本场生效的五行灵脉（残局坊 V1.5 灵脉优先，其次锦标赛 BO3 灵脉，最后五行幻境层灵脉）。"""
        if self.tactical_puzzle_context is not None:
            puzzle_leyline = int(getattr(self.tactical_puzzle_context.spec, "leyline_element", 0))
            if puzzle_leyline:
                return puzzle_leyline
        if self.tournament_context is not None and self.tournament_context.leyline_element:
            return int(self.tournament_context.leyline_element)
        if self.tower_context is not None and self.tower_context.leyline_element:
            return int(self.tower_context.leyline_element)
        return TOURNAMENT_LEYLINE_UNSPECIFIED

    @property
    def ban_control_skills(self) -> bool:
        return self.custom_duel_rules is not None and bool(self.custom_duel_rules.ban_control_skills)

    def has_trial_vow(self, vow_bit: int) -> bool:
        return bool(self.trial_vow_mask & vow_bit)

    def is_control_banned_for_actor(self, actor: Message) -> bool:
        return self.ban_control_skills or (actor.team_index == 0 and self.has_trial_vow(VOW_BAN_CONTROL))

    @property
    def is_guild_war_battle(self) -> bool:
        return self.match_mode in (MATCH_MODE_GUILD_WAR_PVP, MATCH_MODE_GUILD_WAR_SIEGE)

    @property
    def is_jianghu_duel_battle(self) -> bool:
        return self.match_mode == MATCH_MODE_JIANGHU_DUEL

    @property
    def is_tactical_puzzle_battle(self) -> bool:
        return self.tactical_puzzle_context is not None

    def _attach_tactical_puzzle_initial_buff(
        self,
        target: Message,
        buff_table_id: int,
        caster_id: int,
        shield_capacity: int = 0,
        periodic_damage: int = 0,
    ) -> None:
        """为残局坊参战双方挂载开局护盾/减益/增益（与 C++ AttachTacticalPuzzleInitialBuff 同源）。"""
        if not buff_table_id:
            return
        rule = self.effects.rules.get(buff_table_id)
        if rule is None:
            return
        added = target.buffs.add()
        added.buff_id = self.effects.next_buff_id()
        added.buff_table_id = buff_table_id
        added.caster_id = caster_id
        added.layer = 1
        op = int(rule.battle_op)
        if op == int(BattleEffectOp.SHIELD):
            added.remaining_capacity = max(0, int(shield_capacity))
            added.remain_rounds = self.max_rounds
        elif op == int(BattleEffectOp.PERIODIC_DAMAGE):
            added.snapshot_value = max(0, int(periodic_damage))
            ticks = rule.tick_count or self.max_rounds
            added.remaining_ticks = ticks
            added.remain_rounds = ticks
        else:
            dur = int(rule.config_duration_rounds) if int(rule.config_duration_rounds) > 0 else self.max_rounds
            added.remain_rounds = dur
        added.remaining_hits = int(rule.hit_limit)
        added.applied_round = 1
        added.tick_round = 1 if rule.tick_on_apply else 2

    def _apply_tactical_puzzle_setup(self) -> None:
        """落地残局开局气血/法力百分比、护盾、玩家减益、敌方增益与阵法配置。"""
        if self.tactical_puzzle_context is None:
            return
        spec = self.tactical_puzzle_context.spec
        self.team_formation_ids[0] = int(spec.formation_id)
        self.team_formation_ids[1] = 0
        banned_skill_id = int(getattr(spec, "banned_skill_id", 0))
        if banned_skill_id:
            if banned_skill_id not in self.banned_skill_set:
                self.banned_skill_ids.append(banned_skill_id)
                self.banned_skill_set.add(banned_skill_id)

        first_enemy_id = next(
            (a.actor_id for a in self.actors.values() if a.team_index == 1 and a.actor_type == _MONSTER),
            0,
        )
        enemy_idx = 0
        for actor in self.actors.values():
            if actor.team_index == 0 and actor.actor_type in (_PLAYER, _PET):
                actor.attributes.health = tactical_puzzle_scale_pct(actor.max_health, int(spec.player_initial_hp_pct))
                if actor.max_mana > 0:
                    actor.attributes.mana = tactical_puzzle_scale_pct(actor.max_mana, int(spec.player_initial_mp_pct))
                if actor.actor_type == _PLAYER:
                    if int(spec.player_initial_shield_pct) > 0:
                        cap = tactical_puzzle_scale_pct(actor.max_health, int(spec.player_initial_shield_pct))
                        self._attach_tactical_puzzle_initial_buff(
                            actor, TACTICAL_PUZZLE_SHIELD_BUFF_ID, actor.actor_id, shield_capacity=cap,
                        )
                    debuff_id = tactical_puzzle_player_debuff_table_id(int(spec.player_initial_debuff_kind))
                    if debuff_id:
                        dot = tactical_puzzle_scale_pct(actor.max_health, TACTICAL_PUZZLE_POISON_MAX_HP_PCT)
                        self._attach_tactical_puzzle_initial_buff(
                            actor,
                            debuff_id,
                            first_enemy_id if first_enemy_id else actor.actor_id,
                            periodic_damage=dot,
                        )
            elif actor.team_index == 1 and actor.actor_type == _MONSTER:
                if enemy_idx < len(spec.enemies):
                    enemy_spec = spec.enemies[enemy_idx]
                    if int(enemy_spec.initial_shield_pct) > 0:
                        cap = tactical_puzzle_scale_pct(actor.max_health, int(enemy_spec.initial_shield_pct))
                        self._attach_tactical_puzzle_initial_buff(
                            actor, TACTICAL_PUZZLE_SHIELD_BUFF_ID, actor.actor_id, shield_capacity=cap,
                        )
                    buff_id = tactical_puzzle_enemy_buff_table_id(int(enemy_spec.initial_buff_kind))
                    if buff_id:
                        self._attach_tactical_puzzle_initial_buff(actor, buff_id, actor.actor_id)
                enemy_idx += 1

    @property
    def custom_duel_polarity_enabled(self) -> bool:
        return self.custom_duel_rules is not None and bool(self.custom_duel_rules.enable_polarity_rotation)

    def tournament_earth_shield_of(self, actor_id: int) -> int:
        """返回指定单位当前剩余开场护盾余额（土厚灵脉 / 地载阵 / 幻境厚土符印）。"""
        return self.opening_shield_by_actor.get(actor_id, 0)

    def add_opening_shield(self, actor_id: int, amount: int) -> int:
        """加厚开局护盾并返回新余额；上限跟着变成当前余额，碎盾类效果按上限算（对照 `AddEarthShield`）。"""
        remaining = min(U64_MAX, self.opening_shield_by_actor.get(actor_id, 0) + amount)
        self.opening_shield_by_actor[actor_id] = self.opening_shield_capacity_by_actor[actor_id] = remaining
        return remaining

    def _init_opening_shields(self) -> None:
        self.opening_shield_by_actor.clear()
        self.opening_shield_capacity_by_actor.clear()
        earth_leyline = self.active_leyline == TOURNAMENT_LEYLINE_EARTH
        metal_boss_affix = self.encounter.boss_weekly_affix_id == BOSS_AFFIX_METAL
        for actor in self.actors.values():
            if not _active(actor) or actor.max_health <= 0:
                continue
            pct = 8 if earth_leyline else 0
            if actor.team_index in (0, 1):
                pct += formation_of(self.team_formation_ids[actor.team_index]).opening_shield_pct
            if actor.team_index == 0 and self.tower_context is not None:
                pct += self.tower_sigil_bonuses.opening_shield_pct
                if self.has_realm_boon(BOON_EARTH_SHIELD_STRIKE):
                    pct += 18
                if self.has_realm_resonance(WUXING_ELEMENT_EARTH):
                    pct += 10
            if metal_boss_affix and actor.team_index == 1:
                pct += BOSS_AFFIX_METAL_ENEMY_OPENING_SHIELD_PCT
            if pct > 0:
                self.add_opening_shield(actor.actor_id, max(1, (actor.max_health * pct) // 100))

    def has_any_active_shield(self, actor: Message) -> bool:
        """判定单位是否持有任意未耗尽护盾（含配置盾/开场盾/首领灵障盾）。"""
        return self.shield_totals_of(actor)[0] > 0

    def _absorb_opening_shield(self, actor_id: int, remaining: int) -> tuple[int, int]:
        if remaining <= 0 or not self.opening_shield_by_actor:
            return remaining, 0
        avail = self.opening_shield_by_actor.get(actor_id, 0)
        if avail <= 0:
            return remaining, 0
        absorbed = min(remaining, avail)
        left = avail - absorbed
        if left > 0:
            self.opening_shield_by_actor[actor_id] = left
        else:
            self.opening_shield_by_actor.pop(actor_id, None)
            self.opening_shield_capacity_by_actor.pop(actor_id, None)
        return remaining - absorbed, absorbed

    def is_control_skill(self, rule: BattleSkill) -> bool:
        """判定技能是否包含任意硬控/封印效果（供自定义切磋禁控规则校验）。"""
        buff_rules = self.effects.rules
        for buff_id in rule.effects:
            b = buff_rules.get(buff_id)
            if b is None:
                continue
            if b.buff_type in CONTROL_TYPES:
                return True
            if b.battle_op == BattleEffectOp.CONTROL and 1 <= b.state_kind <= 6:
                return True
        return False

    def wuxing_speed_bonus_pct(self, actor: Message) -> int:
        """阵法速度只加人物，宝宝按自身速度出手。"""
        if actor.actor_type == _PLAYER and actor.team_index in (0, 1):
            return formation_of(self.team_formation_ids[actor.team_index]).speed_bonus_pct
        return 0

    def wuxing_support_bonus_pct(self, actor: Message) -> int:
        pct = 0
        if actor.team_index in (0, 1):
            pct += formation_of(self.team_formation_ids[actor.team_index]).heal_shield_bonus_pct
        if actor.actor_id in self.synergy_active_actor_ids:
            pct += WUXING_SYNERGY_BONUS_PCT
        if actor.team_index == 0 and self.tower_context is not None:
            pct += self.tower_sigil_bonuses.heal_shield_pct
        return pct

    def wuxing_control_resist_pct(self, actor: Message) -> int:
        pct = 0
        if actor.team_index in (0, 1):
            pct += formation_of(self.team_formation_ids[actor.team_index]).control_resist_pct
        if actor.team_index == 0 and self.tower_context is not None:
            pct += self.tower_sigil_bonuses.control_resist_pct
        return pct

    def _synergy_pairs_this_round(self) -> list[tuple[Message, Message]]:
        if not is_synergy_round(self.round_index):
            return []
        pairs: list[tuple[Message, Message]] = []
        players = sorted(
            (a for a in self.actors.values() if a.actor_type == _PLAYER and _active(a)),
            key=lambda a: a.actor_id,
        )
        for player in players:
            p_elem = element_of_class(player.class_id)
            if not p_elem:
                continue
            for pet in sorted(
                (a for a in self.actors.values() if a.actor_type == _PET and a.owner_player_id == player.actor_id and _active(a)),
                key=lambda a: a.actor_id,
            ):
                pet_elem = element_of_pet(pet.pet_table_id)
                if pet_elem and are_elements_mutually_generating(p_elem, pet_elem):
                    pairs.append((player, pet))
        return pairs

    def has_any_active_synergy_this_round(self) -> bool:
        return bool(self._synergy_pairs_this_round())

    def _is_hard_control_buff(self, buff_table_id: int) -> bool:
        if not buff_table_id:
            return False
        row = self.effects.rules.get(buff_table_id)
        if row is None:
            return False
        if row.buff_type in (STUN, SILENCE, FREEZE):
            return True
        if row.battle_op == BattleEffectOp.CONTROL:
            return BattleStateKind.SEAL_ACTIVE <= row.state_kind <= BattleStateKind.FREEZE
        return False

    def record_dispel_landed(self, caster_actor_id: int, count: int) -> None:
        if count <= 0 or not caster_actor_id:
            return
        caster = self.actors.get(caster_actor_id)
        if caster is None:
            return
        owner_id = (
            caster.actor_id if caster.actor_type == _PLAYER
            else (caster.owner_player_id if caster.actor_type == _PET else 0)
        )
        if owner_id:
            self.total_dispels_landed_by_player[owner_id] = (
                self.total_dispels_landed_by_player.get(owner_id, 0) + count
            )

    def _accumulate_round_mvp_metrics(self, turn: Message) -> None:
        if self.escalation_stacks > self.peak_escalation_stacks:
            self.peak_escalation_stacks = self.escalation_stacks
        for ev in turn.events:
            source = self.actors.get(ev.source_id)
            target = self.actors.get(ev.target_id)
            et = ev.event_type
            # 承伤与残血绝境记录（以受击者归属玩家计）
            if target is not None and et in (3, 7):
                t_owner = (
                    target.actor_id if target.actor_type == _PLAYER
                    else (target.owner_player_id if target.actor_type == _PET else 0)
                )
                if t_owner and (source is None or source.team_index != target.team_index):
                    taken = min(U64_MAX, ev.value + (ev.absorbed if et == 3 else 0))
                    if taken > 0:
                        self.damage_taken_by_player[t_owner] = min(
                            U64_MAX, self.damage_taken_by_player.get(t_owner, 0) + taken,
                        )
            if source is None:
                continue
            if source.actor_type == _PLAYER:
                owner_id = source.actor_id
            elif source.actor_type == _PET:
                owner_id = source.owner_player_id
            else:
                continue
            if not owner_id:
                continue
            if et == 3:  # BATTLE_EVENT_DAMAGE
                if target is None or target.team_index != source.team_index:
                    dealt = min(U64_MAX, ev.value + ev.absorbed)
                    if dealt > 0:
                        self.total_damage_dealt_by_player[owner_id] = min(
                            U64_MAX, self.total_damage_dealt_by_player.get(owner_id, 0) + dealt,
                        )
                        if ev.is_primary_focus:
                            self.primary_focus_damage_by_player[owner_id] = min(
                                U64_MAX, self.primary_focus_damage_by_player.get(owner_id, 0) + dealt,
                            )
            elif et in (4, 20):  # BATTLE_EVENT_HEAL, BATTLE_EVENT_SHIELD
                if ev.value > 0 and (target is None or target.team_index == source.team_index):
                    self.total_healing_done_by_player[owner_id] = min(
                        U64_MAX, self.total_healing_done_by_player.get(owner_id, 0) + ev.value,
                    )
            elif et == 7:  # BATTLE_EVENT_BUFF_TICK
                if ev.value > 0 and target is not None:
                    if target.team_index != source.team_index:
                        self.total_damage_dealt_by_player[owner_id] = min(
                            U64_MAX, self.total_damage_dealt_by_player.get(owner_id, 0) + ev.value,
                        )
                    else:
                        self.total_healing_done_by_player[owner_id] = min(
                            U64_MAX, self.total_healing_done_by_player.get(owner_id, 0) + ev.value,
                        )
            elif et == 5:  # BATTLE_EVENT_BUFF_ADD
                if (
                    ev.buff_table_id != 0
                    and target is not None
                    and target.team_index != source.team_index
                    and self._is_hard_control_buff(ev.buff_table_id)
                ):
                    self.total_controls_landed_by_player[owner_id] = (
                        self.total_controls_landed_by_player.get(owner_id, 0) + 1
                    )
        for actor in self.actors.values():
            if (
                actor.actor_type == _PLAYER
                and _active(actor)
                and actor.max_health > 0
                and actor.attributes.health * CLUTCH_COMEBACK_LOW_HP_DENOMINATOR <= actor.max_health
            ):
                self.low_hp_experienced_players.add(actor.actor_id)

    def compute_highlight_kind(self, player_id: int, team_index: int, player_won: bool, is_dead: bool) -> int:
        """按 C++ `ComputeHighlightKind` 口径计算单局高光标签枚举（0..5）。"""
        if player_won and (
            self.peak_escalation_stacks >= CLUTCH_COMEBACK_MIN_ESCALATION_STACKS
            or (not is_dead and player_id in self.low_hp_experienced_players)
        ):
            return 5  # BATTLE_HIGHLIGHT_CLUTCH_COMEBACK

        def ctrl_plus_dispel(pid: int) -> int:
            return self.total_controls_landed_by_player.get(pid, 0) + self.total_dispels_landed_by_player.get(pid, 0)

        max_focus = 0
        max_ctrl = 0
        max_support = 0
        max_taken = 0
        for member in self.actors.values():
            if member.actor_type != _PLAYER or member.team_index != team_index:
                continue
            pid = member.actor_id
            max_focus = max(max_focus, self.primary_focus_damage_by_player.get(pid, 0))
            max_ctrl = max(max_ctrl, ctrl_plus_dispel(pid))
            max_support = max(max_support, self.total_healing_done_by_player.get(pid, 0))
            max_taken = max(max_taken, self.damage_taken_by_player.get(pid, 0))

        self_focus = self.primary_focus_damage_by_player.get(player_id, 0)
        if self_focus > 0 and self_focus == max_focus:
            return 1  # BATTLE_HIGHLIGHT_PRIMARY_FOCUS
        self_ctrl = ctrl_plus_dispel(player_id)
        if self_ctrl >= HIGHLIGHT_CONTROL_MIN_COUNT and self_ctrl == max_ctrl:
            return 2  # BATTLE_HIGHLIGHT_TACTICAL_CONTROL
        self_support = self.total_healing_done_by_player.get(player_id, 0)
        if self_support > 0 and self_support == max_support:
            return 3  # BATTLE_HIGHLIGHT_SAVIOR_SUPPORT
        self_taken = self.damage_taken_by_player.get(player_id, 0)
        if self_taken > 0 and self_taken == max_taken:
            return 4  # BATTLE_HIGHLIGHT_IRON_GUARD
        return 0  # BATTLE_HIGHLIGHT_NONE

    def build_tower_settlement_echo(self) -> Message | None:
        """构建五行幻境 V2/V1 单关结算回传载荷（非幻境局返回 None）。"""
        if self.tower_context is None:
            return None
        return self.protocol.message(
            "WuxingTowerSettlementEcho",
            week_key=self.tower_context.week_key,
            run_id=self.tower_context.run_id,
            floor=self.tower_context.floor,
            total_rounds=self.completed_rounds(),
            realm_version=int(getattr(self.tower_context, "realm_version", 0)),
            node_kind=int(getattr(self.tower_context, "node_kind", 0)),
            use_free_preset=bool(getattr(self.tower_context, "use_free_preset", False)),
        )

    @property
    def is_competitive_pvp_battle(self) -> bool:
        return not self.pve and (
            self.is_ranked_battle
            or self.encounter.boss_trial_kind == BOSS_TRIAL_KIND_POLARITY_5V5
            or self.match_mode in (MATCH_MODE_POLARITY_5V5, MATCH_MODE_SEASON_TOURNAMENT, MATCH_MODE_SKILL_CLONE)
            or self.is_skill_clone_battle
            or self.is_guild_war_battle
            or self.is_jianghu_duel_battle
        )

    @property
    def is_boss_trial_battle(self) -> bool:
        return self.encounter.is_boss_trial

    @property
    def is_festival_beast_battle(self) -> bool:
        return self.encounter.is_festival_beast

    @property
    def escalation_start_round(self) -> int:
        if self.is_guild_war_battle:
            # 帮会开战时按 GuildWarRule.frenzy_start_round 冻结；协议同步到有这个字段之前按 12 算。
            start = int(getattr(self.create_request.activity_context.guild_war, "frenzy_start_round", 12))
            return start if self.max_rounds >= start else 0
        if self.is_competitive_pvp_battle and self.max_rounds >= PVP_ESCALATION_MIN_MAX_ROUNDS:
            return self.max_rounds - PVP_ESCALATION_LEAD_ROUNDS
        return 0

    @property
    def escalation_stacks(self) -> int:
        start = self.escalation_start_round
        return (self.round_index - start + 1) if (start > 0 and self.round_index >= start) else 0

    @property
    def escalation_step_pct(self) -> int:
        """战意渐盛（帮战叫「决胜煞气」）每层的百分点：增伤与疗盾削减同幅。"""
        return GUILD_WAR_ESCALATION_STEP_PCT if self.is_guild_war_battle else PVP_ESCALATION_STEP_PCT

    @property
    def escalation_damage_pct(self) -> int:
        return 100 + self.escalation_stacks * self.escalation_step_pct

    @property
    def escalation_support_pct(self) -> int:
        drop = self.escalation_stacks * self.escalation_step_pct
        max_drop = 100 - PVP_ESCALATION_SUPPORT_FLOOR_PCT
        return PVP_ESCALATION_SUPPORT_FLOOR_PCT if drop >= max_drop else (100 - drop)

    @property
    def surrender_unlock_round(self) -> int:
        return 0 if self.pve else PVP_SURRENDER_UNLOCK_ROUND

    def team_index_of_player(self, player_id: int) -> int | None:
        actor = self.actors.get(player_id)
        if actor is None or actor.actor_type != _PLAYER or actor.team_index > 1:
            return None
        return actor.team_index

    def completed_rounds(self) -> int:
        if self.outcome == 0 or self.surrendered_team is not None:
            return max(0, self.round_index - 1)
        return self.round_index

    def _expire_surrender_votes_for_round_advance(self) -> None:
        for vote in self.team_surrender_votes:
            if not vote.active:
                continue
            vote.active = False
            vote.rejected = True
            vote.passed = False
            vote.ClearField("agreed_player_ids")
            vote.next_allowed_round = self.round_index + PVP_SURRENDER_EXPIRE_COOLDOWN_ROUNDS

    def submit_surrender_vote(self, player_id: int, agree: bool) -> tuple[int, Message | None]:
        """PVP 第 5 回合起投降 / 同队投降投票表态；返回 `(tip_error, vote_state)`。"""
        if self.outcome != 0:
            return _INVALID, None
        if self.prep_active:
            return _FEATURE, None
        if self.pve:
            return ERR_SURRENDER_NOT_ALLOWED, None
        actor = self.actors.get(player_id)
        if actor is None or actor.actor_type != _PLAYER or actor.team_index > 1:
            return _INVALID, None
        if self.round_index < PVP_SURRENDER_UNLOCK_ROUND:
            return ERR_SURRENDER_TOO_EARLY, None

        team_idx = actor.team_index
        vote = self.team_surrender_votes[team_idx]
        if not vote.active:
            if not agree:
                return _INVALID, None
            if vote.next_allowed_round > 0 and self.round_index < vote.next_allowed_round:
                return ERR_SURRENDER_COOLDOWN, None
            active_voters = 0
            for member in self.actors.values():
                if member.actor_type != _PLAYER or member.team_index != team_idx:
                    continue
                idle_rounds = self.consecutive_idle_rounds_by_player.get(member.actor_id, 0)
                if member.actor_id == player_id or idle_rounds < PVP_SURRENDER_IDLE_EXCLUDE_ROUNDS:
                    active_voters += 1
            vote.Clear()
            vote.active = True
            vote.team_index = team_idx
            vote.initiator_player_id = player_id
            vote.initiated_round = self.round_index
            vote.agreed_player_ids.append(player_id)
            vote.required_agrees = max(1, active_voters)
        else:
            if player_id in vote.agreed_player_ids:
                return ERR_SURRENDER_ALREADY_VOTED, None
            if not agree:
                vote.active = False
                vote.rejected = True
                vote.passed = False
                vote.ClearField("agreed_player_ids")
                vote.next_allowed_round = self.round_index + PVP_SURRENDER_REJECT_COOLDOWN_ROUNDS
                out = self.protocol.message("BattleSurrenderVoteState")
                out.CopyFrom(vote)
                return 0, out
            agreed = sorted((*vote.agreed_player_ids, player_id))
            vote.ClearField("agreed_player_ids")
            vote.agreed_player_ids.extend(agreed)

        if vote.active and len(vote.agreed_player_ids) >= vote.required_agrees:
            vote.active = False
            vote.passed = True
            vote.rejected = False
            self.surrendered_team = team_idx
            self.outcome = 2 if team_idx == 0 else 1
            self.encounter.active_telegraphs.clear()

        out = self.protocol.message("BattleSurrenderVoteState")
        out.CopyFrom(vote)
        return 0, out

    def fill_surrender_vote_for_viewer(self, state: Message, viewer_player_id: int) -> None:
        state.ClearField("surrender_vote")
        team = self.team_index_of_player(viewer_player_id)
        if team is None:
            return
        vote = self.team_surrender_votes[team]
        if (
            vote.active
            or vote.passed
            or vote.rejected
            or (vote.next_allowed_round > 0 and self.round_index < vote.next_allowed_round)
        ):
            state.surrender_vote.CopyFrom(vote)

    def set_monster_ai_profiles(self, profiles: Mapping[int, DungeonMonsterAiProfile]) -> None:
        """为本场战斗动态挂载副本怪物战术 AI 档案。"""
        self.monster_ai.set_profiles(profiles)

    def set_auto_human_like_monster_ai(self, enabled: bool) -> None:
        """开启或关闭普通 PvE 怪物自动类玩家性格绑定。"""
        self.monster_ai.set_auto_human_like(enabled)

    @property
    def has_monster_ai_controllers(self) -> bool:
        return self.monster_ai.active

    @property
    def active_monster_ai_directive(self) -> MonsterAiDirectorDirective | None:
        return self.monster_ai.active_directive

    @property
    def last_monster_ai_callout(self) -> str:
        return self.monster_ai.last_callout

    def apply_monster_ai_director_directive(self, directive: MonsterAiDirectorDirective) -> bool:
        """注入节点层异步慢脑导演产出的纯值策略指令（epoch/阶段校验 + 硬限幅 + 喊话清洗）。"""
        return self.monster_ai.apply_director_directive(directive)

    def build_monster_ai_tactical_summary(self) -> MonsterAiTacticalSummary | None:
        """构造脱敏公开局势摘要供节点层慢脑导演异步读取。"""
        return self.monster_ai.build_tactical_summary()

    def support_summary(self, actor_id: int) -> Message | None:
        """指定单位当前回合的治疗 / 护盾加成明细，只读。"""
        actor = self.actors.get(actor_id)
        return self.pet_support.build_support_summary(actor, self.round_index) if actor is not None else None

    def _actor(self, snapshot: Message, actor_id: int, actor_type: int, team: int,
               slots: list[int], name: str) -> Message:
        attributes = snapshot.base_attributes
        actor = self.protocol.message(
            "BattleActorState", actor_id=actor_id, actor_type=actor_type, team_index=team,
            level=snapshot.level, attributes=attributes, max_health=snapshot.max_health or attributes.health,
            max_mana=snapshot.max_mana or attributes.mana, physical_attack=snapshot.physical_attack,
            magic_attack=snapshot.magic_attack, defense=snapshot.defense, formation_slot=slots[team],
        )
        actor.name = name
        slots[team] += 1
        self.actors[actor_id] = actor
        return actor

    def is_action_locked(self, actor: Message) -> bool:
        """本回合自己选的行动一定不执行（眩晕、冰冻、昏睡、混乱）：就绪判定不等它，提交也会被拒。"""
        return self.effects.has(actor, STUN, FREEZE) or any(
            self.configured.has_state(actor, state)
            for state in (BattleStateKind.FREEZE, BattleStateKind.SLEEP, BattleStateKind.CONFUSION)
        )

    def pending_actor_ids(self) -> list[int]:
        """本回合还在等指令的单位：玩家和由主人指挥的宝宝；挂自动的、受控的不等。"""
        if self.outcome or self.prep_active:
            return []
        return [actor.actor_id for actor in self.actors.values()
                if actor.actor_type in (_PLAYER, _PET) and _active(actor) and not actor.is_auto
                and actor.actor_id not in self.pending and not self.is_action_locked(actor)]

    def set_auto(self, player_id: int, enabled: bool) -> int:
        """切换挂机自动，会放技能的宝宝跟着主人切；返回 tip，0 为成功（对照 `SetActorAuto`）。"""
        if self.outcome:
            return _INVALID
        if self.prep_active:
            return _FEATURE
        if player_id in self.ai_controlled_players:
            return _INVALID
        actor = self.actors.get(player_id)
        if actor is None or actor.actor_type != _PLAYER:
            return _INVALID
        if not _active(actor):
            return _INACTIVE
        actor.is_auto = enabled
        if enabled:
            self.trial_tracker.explicit_auto_players.add(player_id)
        for pet in self.actors.values():
            if pet.actor_type == _PET and pet.owner_player_id == player_id and pet.skill_ranks:
                pet.is_auto = enabled
        return 0

    def commanded_actor(self, player_id: int, request: Message) -> Message | None:
        """这条行动指令指挥的单位；不归这名玩家指挥、或回合号对不上时为空（对照 `CanCommandBattleActor`）。

        票据只授权本人和本人的出战宝宝，同队不代表有指令权。老客户端指挥人物时可以不带单位号和回合号；
        指挥宝宝必须带回合号，而且只能普攻、放技能或防御。
        """
        if request.round_index not in (0, self.round_index):
            return None
        actor = self.actors.get(request.actor_id or player_id)
        if actor is None:
            return None
        if actor.actor_type == _PET:
            allowed = (
                actor.owner_player_id == player_id and request.round_index != 0
                and request.action.action_type in (_ATTACK, _SKILL, _DEFEND)
            )
        else:
            allowed = actor.actor_id == player_id
        return actor if allowed else None

    def snapshot(
        self, deadline_ms: int, viewer: int = 0, *, unredacted: bool = False,
        prep_deadline_ms: int = 0, action_window_start_ms: int = 0,
    ) -> Message:
        state = self.protocol.message(
            "BattleStateS2C", battle_id=self.battle_id, round_index=self.round_index,
            action_deadline_ms=deadline_ms, action_window_start_ms=action_window_start_ms,
            outcome=self.outcome, pending_actor_ids=self.pending_actor_ids(),
            round_limit=self.max_rounds,
            spectate_chat_enabled=bool(getattr(self.create_request, "spectate_chat_enabled", False)),
        )
        state.actors.extend(self.actors.values())
        self.encounter.fill_state_snapshot(state)
        esc_start = self.escalation_start_round
        if esc_start > 0:
            state.escalation_start_round = esc_start
            state.escalation_stacks = self.escalation_stacks
            if hasattr(state, "escalation_step_pct"):  # 协议同步到有这个字段之后才有
                state.escalation_step_pct = self.escalation_step_pct
        surrender_unlock = self.surrender_unlock_round
        if surrender_unlock > 0:
            state.surrender_unlock_round = surrender_unlock
        if self.tournament_context is not None and self.tournament_context.match_id != 0:
            state.tournament_context.CopyFrom(self.tournament_context)
        if self.team_formation_ids[0]:
            state.team_a_formation_id = self.team_formation_ids[0]
        if self.team_formation_ids[1]:
            state.team_b_formation_id = self.team_formation_ids[1]
        if self.tower_context is not None:
            state.tower_context.CopyFrom(self.tower_context)
        if self.custom_duel_rules is not None:
            state.custom_duel_rules.CopyFrom(self.custom_duel_rules)
        if self.has_any_active_synergy_this_round():
            state.wuxing_synergy_active_this_round = True
        if self.active_season_weekly_affix_id:
            state.season_weekly_affix_id = self.active_season_weekly_affix_id
        if self.trial_vow_mask:
            state.trial_vow_mask = self.trial_vow_mask
        if self.tactical_puzzle_context is not None and "tactical_puzzle_context" in state.DESCRIPTOR.fields_by_name:
            state.tactical_puzzle_context.CopyFrom(self.tactical_puzzle_context)
        if self.banned_skill_ids:
            state.banned_skill_ids.extend(self.banned_skill_ids)
        if self.team_a_banned_skill_ids:
            state.team_a_banned_skill_ids.extend(self.team_a_banned_skill_ids)
        if self.team_b_banned_skill_ids:
            state.team_b_banned_skill_ids.extend(self.team_b_banned_skill_ids)
        if self.team_a_protected_skill_id:
            state.team_a_protected_skill_id = self.team_a_protected_skill_id
        if self.team_b_protected_skill_id:
            state.team_b_protected_skill_id = self.team_b_protected_skill_id
        if self.countered_ban_skill_ids:
            state.countered_ban_skill_ids.extend(self.countered_ban_skill_ids)
        if self.is_skill_clone_battle:
            state.skill_clone_rule = self.skill_clone_rule
            if self.cloned_skill_ids:
                state.cloned_skill_ids.extend(self.cloned_skill_ids)
            if self.team_a_cloned_skill_ids:
                state.team_a_cloned_skill_ids.extend(self.team_a_cloned_skill_ids)
            if self.team_b_cloned_skill_ids:
                state.team_b_cloned_skill_ids.extend(self.team_b_cloned_skill_ids)
        if self.summon_pet_unlock_round:
            state.summon_pet_unlock_round = self.summon_pet_unlock_round
        if unredacted:
            if self.prep_active:
                state.prep_state.active = True
                state.prep_state.duration_seconds = self.prep_duration_seconds
                state.prep_state.skill_ban_slots_per_team = self.prep_skill_ban_slots_per_team
                state.prep_state.skill_protect_slots_per_team = self.prep_skill_protect_slots_per_team
                if self.is_skill_clone_battle:
                    state.prep_state.skill_clone_rule = self.skill_clone_rule
                    state.prep_state.clone_vote_slots_per_player = self.prep_clone_vote_slots_per_player
                if prep_deadline_ms:
                    state.prep_state.deadline_ms = prep_deadline_ms
        else:
            self.personalize(state, viewer, prep_deadline_ms=prep_deadline_ms)
        return state

    def personalize(self, state: Message, viewer: int, *, prep_deadline_ms: int = 0) -> None:
        for actor in state.actors:
            for field_name in ENGINE_ONLY_ACTOR_FIELDS:
                actor.ClearField(field_name)
            if not viewer or viewer not in (actor.actor_id, actor.owner_player_id):
                for field_name in OWNER_ONLY_ACTOR_FIELDS:
                    actor.ClearField(field_name)
            if viewer and actor.actor_id == viewer:  # 加成明细只给本人
                actor.support_effects.CopyFrom(self.support_summary(viewer))
            else:
                actor.ClearField("support_effects")
        state.ClearField("self_items")
        state.ClearField("surrender_vote")
        state.ClearField("prep_state")
        state.ClearField("team_pings")
        state.ClearField("self_standby_pets")
        state.ClearField("self_summon_pet_remaining")
        for item in sorted(self.items.get(viewer, ()), key=lambda entry: entry.item_table_id):
            if item.count:
                state.self_items.add().CopyFrom(item)
        if viewer:
            self.fill_surrender_vote_for_viewer(state, viewer)
            self.fill_team_pings_for_viewer(state, viewer)
            self.fill_summon_state_for_viewer(state, viewer)
            self.fill_skill_block_reasons_for_viewer(state, viewer)
        if self.prep_active:
            self.fill_prep_state_for_viewer(state, viewer, prep_deadline_ms)

    def validate(self, actor: Message, action: Message) -> int:
        if self.prep_active:
            return _FEATURE
        if not _active(actor):
            return _INACTIVE
        if (
            self.effects.has(actor, STUN, FREEZE)
            or self.configured.has_state(actor, BattleStateKind.FREEZE)
            or self.configured.has_state(actor, BattleStateKind.SLEEP)
        ):
            return 7006
        action_type = action.action_type
        if action_type == _ATTACK:
            return 7004 if self.configured.is_basic_attack_blocked(actor) else 0
        if action_type == _DEFEND:
            return 0
        if action_type == _FLEE:
            return 0 if self.pve else _INVALID
        if action_type == _SKILL:
            return self.skills.validate(actor, action)
        if action_type == _ITEM:
            if self.is_festival_beast_battle:
                return _INVALID
            return self._validate_item(actor, action.item_table_id, action.target_id)
        if action_type == _CAPTURE:
            return 0 if self._capturable_monster(actor, action.target_id) is not None else _INVALID
        if action_type == _RECALL_PET:
            return 0 if self._recallable_pet(actor, action.target_id) is not None else _INVALID
        if action_type == _SUMMON_PET:
            return self.check_summon_pet(actor, int(getattr(action, "summon_pet_id", 0)))
        return _INVALID

    def _recallable_pet(self, actor: Message, pet_actor_id: int) -> Message | None:
        """被劝退、且已到归队回合的本人宝宝；不满足返回空。"""
        pet = self.actors.get(pet_actor_id)
        if (
            actor.actor_type == _PLAYER
            and pet is not None
            and pet.actor_type == _PET
            and pet.owner_player_id == actor.actor_id
            and pet.fled
            and not pet.is_dead
            and 0 < pet.withdraw_until_round <= self.round_index
        ):
            return pet
        return None

    def _capturable_monster(self, actor: Message, target_id: int) -> Message | None:
        """本人此刻能捉的那只野怪，不满足返回空；提交时和出手时各查一次（对照 `CheckCapture`）。"""
        target = self.actors.get(target_id)
        slots = next((player.pet_capture_slots for player in self.create_request.players
                      if player.player_id == actor.actor_id), 0)
        if (
            self.pve
            and not self.is_festival_beast_battle
            and actor.actor_type == _PLAYER
            and actor.team_index == 0
            and self._enemy(actor, target)
            and target.actor_type == _MONSTER
            and target.capture_pet_table_id
            and actor.level >= target.capture_min_level
            and len(self.captured_pets.get(actor.actor_id, ())) < slots
        ):
            return target
        return None

    def _capture(self, turn: Message, group: int, actor: Message, target_id: int) -> None:
        """捕捉野外灵宠：满血按表上的成功率，血越少越容易，见底时三倍（对照 `ExecuteCapture`）。"""
        event = turn.events.add(event_type=16, source_id=actor.actor_id, target_id=target_id, group_id=group)
        target = self._capturable_monster(actor, target_id)
        if target is None:  # 同回合被别人捉走或打死了：这一手照样用掉，不改选别的目标
            return
        lost_ratio = 1.0 - target.attributes.health / target.max_health
        chance = min(1.0, self.capture_rates.get(target.monster_table_id, 0) / 10_000 * (1.0 + 2.0 * lost_ratio))
        event.success = chance >= 1.0 or self.rng.unit() < chance
        event.value, event.target_health_after = target.capture_pet_table_id, target.attributes.health
        if event.success:
            target.captured_by_player_id = actor.actor_id
            target.fled = True
            self.captured_pets.setdefault(actor.actor_id, []).append(target.capture_pet_table_id)

    def _validate_item(self, actor: Message, item_id: int, target_id: int) -> int:
        if self.is_festival_beast_battle:
            return _INVALID
        rule = self.item_rules.get(item_id)
        if rule is None:
            return 1001
        if not rule.usable or not (rule.heal_health or rule.heal_mana):
            return _INVALID
        if not any(item.item_table_id == item_id and item.count
                   for item in self.items.get(actor.actor_id, ())):
            return 6007
        if not self.pve and self.items_used[actor.actor_id] >= 5:
            return _INVALID
        if target_id in (0, actor.actor_id):
            return 0
        target = self.actors.get(target_id)
        if target is None or not _active(target):
            return _INVALID_TARGET
        return 0 if target.team_index == actor.team_index else _WRONG_TARGET

    @staticmethod
    def _enemy(actor: Message, target: Message | None) -> bool:
        return target is not None and _active(target) and actor.team_index != target.team_index

    def _target(self, actor: Message, target_id: int) -> Message | None:
        target = self.actors.get(target_id)
        if self._enemy(actor, target):
            return target
        enemies = [other for other in self.actors.values() if self._enemy(actor, other)]
        return enemies[self.rng.next() % len(enemies)] if enemies else None

    def _update_outcome(self) -> None:
        if self.outcome:
            return
        if self.encounter.boss_trial_kind == BOSS_TRIAL_KIND_GUARDIAN_RESCUE:
            # 受保护护卫阵亡即判负，同一回合击倒首领也不算赢；玩家全倒、回合用尽同样判负。
            guard = self.actors.get(self.encounter.protected_guard_actor_id)
            standing = [actor for actor in self.actors.values() if _active(actor)]
            if guard is None or guard.is_dead or not any(
                actor.actor_type == _PLAYER and actor.team_index == 0 for actor in standing
            ):
                self.outcome = 2
            elif not any(actor.team_index == 1 for actor in standing):
                self.outcome = 1
            elif self.round_index >= self.max_rounds:
                self.outcome = 2
            return
        side_a, side_b = (any(_active(actor) and actor.team_index == side for actor in self.actors.values())
                          for side in (0, 1))
        if not side_a and not side_b:
            self.outcome = 3
        elif not side_a:
            self.outcome = 2
        elif not side_b:
            self.outcome = 1
        elif self.round_index >= self.max_rounds:
            if self.tactical_puzzle_context is not None:
                self.outcome = 2
            elif (
                self.is_ranked_battle
                or self.encounter.boss_trial_kind == BOSS_TRIAL_KIND_POLARITY_5V5
                or self.match_mode in (MATCH_MODE_POLARITY_5V5, MATCH_MODE_SKILL_CLONE)
                or self.is_skill_clone_battle
                or self.is_guild_war_battle
                or self.custom_duel_rules is not None
                or self.is_jianghu_duel_battle
            ):
                self.outcome = 3
            else:
                self.outcome = 2

    def resolve(self) -> Message:
        turn = self.protocol.message("TurnResultS2C", battle_id=self.battle_id, round_index=self.round_index)
        if self.outcome:
            turn.state.CopyFrom(self.snapshot(0, unredacted=True))
            return turn
        if self.prep_active:
            self.finalize_prep_phase()
        # 整回合被控住的玩家交不了手，不算「连续未手动提交」。
        locked_players = {
            actor.actor_id for actor in self.actors.values()
            if actor.actor_type == _PLAYER and _active(actor) and self.is_action_locked(actor)
        }
        self.configured.begin_round()
        # 回合初：五行相生合击判定与广播 + 水润灵脉 / 云垂阵 / 幻境符印与共鸣回合初气血法力回复。
        self.boon_runtime.free_mana_used_this_round.clear()
        self.boon_runtime.first_attack_used_this_round.clear()
        self.boon_runtime.pet_assist_used_this_round.clear()
        self.synergy_active_actor_ids.clear()
        for player_actor, pet_actor in self._synergy_pairs_this_round():
            self.synergy_active_actor_ids.add(player_actor.actor_id)
            self.synergy_active_actor_ids.add(pet_actor.actor_id)
            self._event(
                turn, 0, EVENT_WUXING_SYNERGY, player_actor, pet_actor,
                value=WUXING_SYNERGY_BONUS_PCT,
            )
        water_leyline = self.active_leyline == TOURNAMENT_LEYLINE_WATER
        for actor in self.actors.values():
            if not _active(actor):
                continue
            mana_pct = 5 if water_leyline else 0
            if actor.team_index in (0, 1):
                mana_pct += formation_of(self.team_formation_ids[actor.team_index]).round_mana_regen_pct
            if actor.team_index == 0 and self.tower_context is not None:
                mana_pct += self.tower_sigil_bonuses.round_mana_regen_pct
            if mana_pct > 0 and actor.max_mana > 0 and actor.attributes.mana < actor.max_mana:
                regen = self.water_resonance_mana_regen(actor, max(1, (actor.max_mana * mana_pct) // 100))
                actor.attributes.mana = min(actor.max_mana, actor.attributes.mana + regen)
            hp_regen_pct = self.tower_sigil_bonuses.round_hp_regen_pct if (actor.team_index == 0 and self.tower_context is not None) else 0
            if actor.team_index == 0 and self.has_realm_resonance(WUXING_ELEMENT_WOOD):
                hp_regen_pct += 6
            if hp_regen_pct > 0 and actor.max_health > 0 and actor.attributes.health < actor.max_health:
                hp_regen = max(1, (actor.max_health * hp_regen_pct) // 100)
                actor.attributes.health = min(actor.max_health, actor.attributes.health + hp_regen)
        self._apply_wuxing_round_start_boon_effects(turn)
        self._fill_default_actions()
        order = sorted((actor for actor in self.actors.values() if _active(actor)), key=self._sort_key)
        self.round_start_speeds = {actor.actor_id: self.configured.effective_speed(actor) for actor in order}
        self.last_action_order = [actor.actor_id for actor in order]
        turn.action_order.extend(self.last_action_order)
        self._group = 0
        for actor_id in self.last_action_order:
            actor = self.actors.get(actor_id)  # 主人先手唤灵会把还没出手的旧宠换下场，要按号重新找
            if actor is None or not _active(actor) or self.encounter.is_slow_phase_actor(actor_id):
                continue
            if actor.actor_type == _PLAYER and not self.is_action_locked(actor):
                self.trial_tracker.had_operable_turn_players.add(actor_id)
            self._group += 1
            self._execute(turn, self._group, actor, self.pending[actor_id])
        self.encounter.execute_slow_and_guardian_actions(turn)
        for actor in self.actors.values():
            if _active(actor) and actor.buffs:
                self._group += 1
                self.effects.tick(actor, turn, self._group)
        self.configured.tick_buffs(turn)
        self._apply_wuxing_round_end_boon_effects(turn)
        for actor in self.actors.values():
            actor.is_defending = False
            for skill_id, remaining in list(actor.skill_cooldown_rounds.items()):
                if remaining:
                    actor.skill_cooldown_rounds[skill_id] = remaining - 1
        self._update_outcome()
        if not self.outcome and self.is_boss_trial_battle:
            self._group += 1
            self.encounter.process_boss_trial_round_end(turn, self._group)
            self._update_outcome()
        self._accumulate_round_mvp_metrics(turn)
        self.monster_ai.update_memory_after_round(turn)
        self.trial_tracker.on_round_complete(self.round_index)
        for actor in self.actors.values():
            if actor.actor_type != _PLAYER:
                continue
            manual_rounds = self.trial_tracker.manual_action_rounds.get(actor.actor_id)
            if manual_rounds is not None and self.round_index in manual_rounds:
                self.consecutive_idle_rounds_by_player[actor.actor_id] = 0
            elif actor.actor_id not in locked_players:
                self.consecutive_idle_rounds_by_player[actor.actor_id] = (
                    self.consecutive_idle_rounds_by_player.get(actor.actor_id, 0) + 1
                )
        self.pending.clear()
        if not self.outcome:
            self._expire_surrender_votes_for_round_advance()
            self.round_ping_count_by_player.clear()
            self.team_pings[0].clear()
            self.team_pings[1].clear()
            self.round_index += 1
            self.encounter.advance_round_cleanup()
        else:
            self.encounter.active_telegraphs.clear()
        turn.state.CopyFrom(self.snapshot(0, unredacted=True))
        return turn

    def _fill_default_actions(self) -> None:
        self.scripts.fill()
        if self.monster_ai.active:
            self.monster_ai.fill_actions()
        for actor in self.actors.values():
            if not _active(actor) or actor.actor_id in self.pending:
                continue
            default = None
            if actor.actor_id == self.encounter.protected_guard_actor_id:  # 受保护护卫只防御保命
                default = self.protocol.message("BattleAction", action_type=_DEFEND)
            elif actor.actor_type == _MONSTER:
                default = choose_monster_action(self, actor)
            elif actor.actor_type == _PET:
                default = self.configured.auto_action(actor) or self._legacy_pet_action(actor)
            elif actor.is_auto:
                default = self.configured.auto_action(actor) or self.skills.auto_action(actor)
            fallback_type = _DEFEND if self.configured.is_physical_forbidden(actor) else _ATTACK
            self.pending[actor.actor_id] = (
                default if default is not None else self.protocol.message("BattleAction", action_type=fallback_type)
            )

    def _legacy_pet_action(self, actor: Message) -> Message | None:
        """宝宝没有配置化技能可放时，按技能栏顺序对首个敌人放旧技能。"""
        target = next((other for other in self.actors.values() if self._enemy(actor, other)), None)
        if target is None:
            return None
        for skill_id in actor.skill_table_ids:
            action = self.protocol.message(
                "BattleAction", action_type=_SKILL, skill_table_id=skill_id, target_id=target.actor_id,
            )
            if not self.validate(actor, action):
                return action
        return None

    def _sort_key(self, actor: Message) -> tuple[int, int, int]:
        action = self.pending.get(actor.actor_id)
        return (-self.skills.initiative(actor, action), -self.configured.effective_speed(actor), actor.actor_id)

    def _effective_stat(self, actor: Message, kind: int) -> int:
        value = base_stat(actor, kind)
        rate = self.effects.multiplier(actor, kind)
        if kind == 10:
            rate *= self.encounter.effective_physical_attack_multiplier(actor)
        elif kind == 11:
            rate *= self.encounter.effective_defense_multiplier(actor)
        return value if rate == 1.0 else scaled(value, rate)

    @staticmethod
    def _event(turn: Message, group: int, kind: int, source: Message, target: Message, **fields) -> Message:
        return turn.events.add(event_type=kind, source_id=source.actor_id, target_id=target.actor_id,
                               group_id=group, **fields)

    def _execute(self, turn: Message, group: int, actor: Message, action: Message) -> None:
        if self.configured.execute_prepared_cast_if_ready(actor, turn, group):
            return
        if self.configured.execute_control(actor, action, turn, group) or self.effects.has(actor, STUN, FREEZE):
            return
        if action.action_type == _DEFEND:
            self._defend(turn, group, actor)
            return
        if action.action_type == _CAPTURE:
            self._capture(turn, group, actor, action.target_id)
            return
        if action.action_type == _RECALL_PET:
            pet = self._recallable_pet(actor, action.target_id)
            if pet is not None:  # 归队当回合不插入行动
                pet.fled = False
                pet.withdraw_until_round = 0
                self._event(turn, group, 19, actor, pet, success=True, target_health_after=pet.attributes.health)
            return
        if action.action_type == _SUMMON_PET:
            self.execute_summon_pet(actor, int(getattr(action, "summon_pet_id", 0)), turn, group)
            return
        if action.action_type == _FLEE:
            if self.is_boss_trial_battle and actor.actor_type == _PLAYER:
                # 首领试炼确定退出：不消耗 RNG，本人及名下出战宠原子离场。
                actor.fled = True
            elif self.pve:
                top_speed = max((self._effective_stat(other, 13) for other in self.actors.values() if self._enemy(actor, other)), default=0)
                difference = float(self._effective_stat(actor, 13)) - float(top_speed)
                chance = max(0.05, min(0.95, 0.5 + difference * (0.01 / 12)))
                actor.fled = self.rng.unit() < chance
            self._event(turn, group, 11, actor, actor, success=actor.fled)
            if actor.fled and (self.is_boss_trial_battle or self.is_festival_beast_battle) and actor.actor_type == _PLAYER:
                for other in self.actors.values():
                    if other.actor_type == _PET and other.owner_player_id == actor.actor_id and not other.fled:
                        was_active = _active(other)
                        other.fled = True
                        if was_active:
                            self._event(turn, group, 11, other, other, success=True)
            return
        if action.action_type == _ITEM:
            self._use_item(turn, group, actor, action)
            return
        if action.action_type == _SKILL:
            self.skills.execute(actor, action, turn, group)
            return
        if action.action_type == _ATTACK:
            self._attack_target(turn, group, actor, action.target_id)

    def _defend(self, turn: Message, group: int, actor: Message, *, with_equipment: bool = True) -> None:
        """进入防御；混乱时被迫的防御不触发防御类法宝（`with_equipment` 为假），赛季回蓝照发。"""
        actor.is_defending = True
        event = self._event(turn, group, 9, actor, actor)
        affix_mana_bps = SeasonBattleRules.defend_bonus_mana_regen_bps(self.active_season_weekly_affix_id)
        missing = actor.max_mana - actor.attributes.mana
        if affix_mana_bps > 0 and missing > 0:  # 灵息充盈周：回蓝量写在防御事件的 value 里，不另发法力事件
            event.value = min(missing, self.water_resonance_mana_regen(
                actor, max(1, floor_bps(actor.max_mana, affix_mana_bps)),
            ))
            actor.attributes.mana += event.value
        if with_equipment and actor.HasField("equipment_effects"):
            self.equipment_effects.on_defend(actor, self.round_index, turn, group)

    def _attack_target(self, turn: Message, group: int, actor: Message, target_id: int) -> None:
        target = self._target(actor, target_id)
        if target is not None:
            self._basic_attack(turn, group, actor, target, primary=target_id in (0, target.actor_id))

    def _use_item(self, turn: Message, group: int, actor: Message, action: Message) -> None:
        target_id = action.target_id
        if self._validate_item(actor, action.item_table_id, target_id):
            if target_id in (0, actor.actor_id) or self._validate_item(actor, action.item_table_id, actor.actor_id):
                return
            target_id = actor.actor_id
        rule = self.item_rules[action.item_table_id]
        target = self.actors.get(target_id, actor)
        healed = self.configured._apply_heal(target, float(rule.heal_health))
        restored_mana = min(
            max(0, target.max_mana - target.attributes.mana), self.water_resonance_mana_regen(target, rule.heal_mana),
        )
        target.attributes.mana += restored_mana
        item = next(entry for entry in self.items[actor.actor_id]
                    if entry.item_table_id == action.item_table_id and entry.count)
        item.count -= 1
        self.items_used[actor.actor_id] += 1
        self.items_consumed.setdefault(actor.actor_id, Counter())[action.item_table_id] += 1
        event = self._event(turn, group, 10, actor, target, item_table_id=action.item_table_id,
                            value=healed or restored_mana,
                            target_health_after=target.attributes.health, target_mana_after=target.attributes.mana)
        if rule.heal_mana:
            event.mana_delta = restored_mana

    def _basic_attack(self, turn: Message, group: int, actor: Message, target: Message, *, primary: bool = True) -> None:
        self._event(turn, group, 1, actor, target)
        begin = len(turn.events)
        if not self._basic_attack_hit(turn, group, actor, target, primary=primary):
            # 整段被护盾接住也算打出去了，单次物理攻击标记照花；被闪避、打在冰冻目标上则留着。
            if _active(actor) and self.configured.inspect_direct_strike(turn, begin, actor.actor_id, 0)[0]:
                self.configured.consume_one_shot_attack_modifiers(actor, 1, turn, group)
            return
        if _active(actor) and _active(target) and self.rng.percent(actor.combat.combo_rate):
            self._basic_attack_hit(turn, group, actor, target, hit_kind=1)
        # 单次物理攻击标记覆盖整次普攻行动（含连击），行动末一次性消耗。
        if _active(actor):
            self.configured.consume_one_shot_attack_modifiers(actor, 1, turn, group)
        if (
            _active(actor)
            and _active(target)
            and not self.effects.has(target, STUN, FREEZE)
            and not self.configured.has_state(target, BattleStateKind.FREEZE)
            and not self.configured.has_state(target, BattleStateKind.SLEEP)
            and not self.configured.is_physical_forbidden(target)
            and self.rng.percent(target.combat.counter_rate)
        ):
            self._group += 1
            self._event(turn, self._group, 1, target, actor, hit_kind=2)
            self._basic_attack_hit(turn, self._group, target, actor, hit_kind=2)

    def _basic_attack_hit(
        self, turn: Message, group: int, actor: Message, target: Message, *, hit_kind: int = 0, primary: bool = False,
    ) -> bool:
        """普攻的一段（首段、连击、反击），返回后续连击与反击是否还能判（对照 `ResolveBasicAttackHit`）。"""
        combo = int(hit_kind == 1)
        damage, critical = self._roll_damage(
            actor, target, BattleSkill(10, physical=True), 10, scale=0.5 if combo else 1.0,
        )
        if hit_kind == 0:  # 连击与反击不消费「下一次普攻」，免得本次行动刚挂上就用掉
            damage = self.effects.trigger_next_basic_attack(actor, target, damage, turn, group)
        ctx = EffectContext(
            origin=BattleDamageOrigin.MIRROR if hit_kind == 2 else BattleDamageOrigin.DIRECT,
            primary_target_id=target.actor_id if primary else 0, hit_index=combo, hit_ordinal=combo, critical=critical,
        )
        dealt = self._resolve_damage(turn, group, actor, target, damage, 1, ctx, hit_kind=hit_kind)
        self.encounter.apply_breaker_sunder_on_basic_hit(actor, target, dealt, hit_kind, turn, group)
        if dealt > 0 and hit_kind == 0 and _active(actor):
            self.configured.trigger_buffs(
                actor, target, BattleTrigger.AFTER_BASIC, 1, replace(ctx, actual_damage=dealt), turn, group,
            )
        if hit_kind != 2:
            self._try_reflect(turn, group, actor, target, dealt, combo)
        return dealt > 0

    def _try_reflect(
        self, turn: Message, group: int, actor: Message, target: Message, dealt: int, hit_index: int,
    ) -> None:
        """受击方按反震率把实际扣血的一半弹回去；条件都满足才掷骰，不白耗随机数。"""
        if dealt <= 0 or not _active(actor) or not _active(target) or not self.rng.percent(target.combat.reflect_rate):
            return
        self._resolve_damage(
            turn, group, target, actor, float(max(1, (dealt + 1) // 2)), 1,
            EffectContext(origin=BattleDamageOrigin.REFLECT, hit_index=hit_index), hit_kind=3,
        )

    def _damage_before_critical(
        self, actor: Message, target: Message, rule: BattleSkill, base: float, *, attack: int | None = None,
    ) -> float:
        """掷骰之前就能算定的伤害：攻防抗性、对人战系数、灵脉、周词缀与五行加减（对照 `DamageBeforeCriticalRoll`）。"""
        damage_kind = rule.damage_kind
        if attack is None:
            attack = (
                self.configured.effective_physical_attack(actor)
                if damage_kind == 1
                else self.configured.effective_magic_attack(actor)
                if damage_kind == 0
                else 0
            )
        resist_bonus = target.combat.physical_resist if damage_kind == 1 else target.combat.magic_resist if damage_kind == 0 else 0
        resistance = min(100, target.attributes.resistance + resist_bonus) / 100
        level_factor = 360 + 120 * min(85, max(1, target.level))
        armor, defense = target.attributes.armor, self.configured.effective_defense(target)
        penetration = max(0.0, min(0.5, self.configured.modifier(actor, BattleModifier.DEFENSE_PENETRATION)))
        if penetration > 0.0:
            armor, defense = int(armor * (1.0 - penetration)), int(defense * (1.0 - penetration))
        ratio = max(1.0 - 0.60, level_factor / (float(armor) + float(defense) + level_factor) * (1 - resistance))
        multiplier = rule.attack_multiplier
        if not isfinite(multiplier) or multiplier < 0:
            multiplier = 0.0
        raw = 0.0  # 没有基础伤害就是纯辅助技能，攻击再高也不变成伤害
        if isfinite(base) and base > 0:
            raw = base * (1 + float(actor.attributes.strength) * 0.1) + float(attack) * multiplier
        damage = raw * ratio if isfinite(raw) and raw > 0 else 0.0
        damage = self.equipment_effects.apply_equipment_resist(target, damage, damage_kind, armor, defense)
        damage = damage * (1.0 if self.pve else PVP_DAMAGE_SCALE)
        leyline = self.active_leyline
        if leyline == TOURNAMENT_LEYLINE_METAL:
            damage *= 104.0 / 100.0
        elif leyline == TOURNAMENT_LEYLINE_FIRE:
            damage *= 106.0 / 100.0
        elif leyline == TOURNAMENT_LEYLINE_EARTH:
            damage *= 95.0 / 100.0
        if self.active_season_weekly_affix_id:  # 周环境词缀：开局两回合减伤、打无盾目标增伤
            open_guard_pct = SeasonBattleRules.opening_guard_damage_reduce_pct(
                self.active_season_weekly_affix_id, self.round_index,
            )
            if open_guard_pct > 0:
                damage *= (100.0 - open_guard_pct) / 100.0
            sharp_pct = SeasonBattleRules.sharp_tempo_damage_bonus_pct(
                self.active_season_weekly_affix_id, self.has_any_active_shield(target),
            )
            if sharp_pct > 0:
                damage *= (100.0 + sharp_pct) / 100.0
        bonus_pct = self._wuxing_damage_bonus_pct(actor, target)
        if bonus_pct > 0:
            damage *= (100.0 + bonus_pct) / 100.0
        if actor.team_index == 0 and self.has_realm_boon(BOON_EARTH_SHIELD_STRIKE):
            shield = self.shield_totals_of(actor)[0]
            if shield > 0:
                damage += float(min(BOON_SHIELD_ATTACK_BONUS_CAP, max(1, (shield * 25) // 100)))
        reduce_pct = 0
        if target.team_index in (0, 1):
            reduce_pct += formation_of(self.team_formation_ids[target.team_index]).damage_taken_reduce_pct
        if target.team_index == 0 and self.tower_context is not None:
            reduce_pct += self.tower_sigil_bonuses.damage_taken_reduce_pct
        if reduce_pct > 0:
            damage *= (100.0 - min(80, reduce_pct)) / 100.0
        return damage

    def _wuxing_damage_bonus_pct(self, actor: Message, target: Message) -> int:
        """出手方的五行增伤合计：阵法与克制、人宠相生、幻境符印与奇策；402 只给单体，在首领规则那一步单独乘。"""
        bonus, is_pet, boons = 0, actor.actor_type == _PET, self.boon_runtime
        if actor.team_index in (0, 1):
            formation_id = self.team_formation_ids[actor.team_index]
            formation = formation_of(formation_id)
            bonus += formation.damage_bonus_pct + (formation.pet_damage_bonus_pct if is_pet else 0)
            if target.team_index in (0, 1):
                bonus += formation_counter_bonus_pct(formation_id, self.team_formation_ids[target.team_index])
        if actor.actor_id in self.synergy_active_actor_ids:
            bonus += WUXING_SYNERGY_BONUS_PCT
        if actor.team_index == 0 and self.tower_context is not None:
            sigils = self.tower_sigil_bonuses
            bonus += sigils.damage_pct + (sigils.pet_damage_pct if is_pet else 0)
            if self.round_index <= 3:
                bonus += sigils.first3_rounds_damage_pct
            if sigils.shield_break_bonus_pct > 0 and self.has_any_active_shield(target):
                bonus += sigils.shield_break_bonus_pct
            if self.has_realm_boon(BOON_METAL_FIRST_PIERCE) and actor.actor_id not in boons.first_attack_used_this_round:
                bonus += 35
            if self.has_realm_boon(BOON_WOOD_HEAL_EMPOWER) and actor.actor_id in boons.heal_shield_empowered_actors:
                bonus += 20
            if self.has_realm_boon(BOON_FIRE_LOW_HP_FURY) and actor.max_health > 0:
                hp_pct = (actor.attributes.health * 100) // actor.max_health
                if hp_pct < 60:
                    bonus += ((60 - hp_pct) * 35) // 60
        if self.is_wuxing_realm_v2:
            if boons.vulnerable_until_round.get(target.actor_id, 0) >= self.round_index:
                bonus += 18
            if boons.armor_broken_until_round.get(target.actor_id, 0) >= self.round_index:
                bonus += 15
        return bonus

    def _critical_chance(self, actor: Message, rule: BattleSkill) -> float:
        kind = rule.damage_kind
        bonus = actor.combat.physical_crit_rate if kind == 1 else actor.combat.magic_crit_rate if kind == 0 else 0
        if self.active_leyline == TOURNAMENT_LEYLINE_METAL:
            bonus += 5
        if actor.team_index in (0, 1):
            bonus += formation_of(self.team_formation_ids[actor.team_index]).crit_bonus_pct
        if actor.team_index == 0 and self.tower_context is not None:
            bonus += self.tower_sigil_bonuses.crit_pct
        if actor.team_index == 0 and self.has_realm_boon(BOON_FIRE_LOW_HP_FURY) and actor.max_health > 0:
            hp_pct = (actor.attributes.health * 100) // actor.max_health
            if hp_pct < 60:
                bonus += ((60 - hp_pct) * 20) // 60
        base = min(100, actor.attributes.critchance + bonus) / 100
        if not actor.HasField("equipment_effects"):
            return base
        equip_crit = (
            actor.equipment_effects.physical_crit_bps
            if kind == 1
            else actor.equipment_effects.magic_crit_bps
            if kind == 0
            else 0
        )
        return max(0.0, min(1.0, base + equip_crit / 10_000.0)) if equip_crit else base

    def _expected_damage(self, actor: Message, target: Message, rule: BattleSkill, base: float) -> float:
        return self._damage_before_critical(actor, target, rule, base) * (1 + self._critical_chance(actor, rule))

    def _damage(self, turn: Message, group: int, actor: Message, target: Message, rule: BattleSkill,
                *, skill_id: int = 0, hit_index: int = 0, base: float | None = None, rank: int = 0,
                is_multi_target: bool = False, primary_target_id: int = 0, attack: int | None = None) -> int:
        """旧技能、职业技能与首领重击的一段直接伤害，返回实际扣血。"""
        damage, critical = self._roll_damage(
            actor, target, rule, rule.base_damage if base is None else base, rank=rank, attack=attack,
        )
        return self._resolve_damage(
            turn, group, actor, target, damage, rule.damage_kind,
            EffectContext(
                skill_id=skill_id, rank=rank, primary_target_id=primary_target_id, hit_index=hit_index,
                critical=critical, is_multi_target=is_multi_target,
            ),
        )

    def pvp_skill_damage_factor(self, rule: BattleSkill | None) -> float:
        """技能表 pvp_damage_pct 折成的倍数：只在对人战生效，0 或没有技能行为 1。"""
        return rule.pvp_damage_pct / 100.0 if not self.pve and rule is not None and rule.pvp_damage_pct else 1.0

    def _roll_damage(
        self, actor: Message, target: Message, rule: BattleSkill, base: float, *, rank: int = 0, scale: float = 1.0,
        attack: int | None = None,
    ) -> tuple[float, bool]:
        """掷暴击并算出一段攻击的出手伤害，返回（伤害, 是否暴击）；增减伤、护盾与加时在 `_resolve_damage`。"""
        damage = self._damage_before_critical(actor, target, rule, base, attack=attack)
        critical_rate = self._critical_chance(actor, rule)
        if (
            self.is_boss_trial_battle
            and self.encounter.boss_weekly_affix_id == BOSS_AFFIX_METAL
            and actor.team_index == 0
            and target.team_index == 1
            and self.encounter.is_actor_exposed(target.actor_id)
        ):
            critical_rate = min(1.0, critical_rate + BOSS_AFFIX_METAL_EXPOSED_CRIT_BONUS_PCT / 100.0)
        critical = critical_rate > 0 and self.rng.unit() < critical_rate
        if critical:
            crit_mult = 2.0
            if actor.team_index == 0 and self.tower_context is not None and self.tower_sigil_bonuses.crit_damage_pct > 0:
                crit_mult += self.tower_sigil_bonuses.crit_damage_pct / 100.0
            damage *= crit_mult
        return damage * rank_factor(rank) * scale * self.pvp_skill_damage_factor(rule), critical

    def _resolve_damage(
        self, turn: Message, group: int, source: Message, target: Message, damage: float, damage_kind: int,
        ctx: EffectContext, *, hit_kind: int = 0,
    ) -> int:
        """结算一段伤害：闪避、增减伤、首领规则、护盾、扣血与触发，返回实际扣血（对照 `ResolveConfiguredDamage`）。"""
        if not _active(target) or self.configured.has_state(target, BattleStateKind.FREEZE):
            return 0
        origin = ctx.origin
        strike = origin in DIRECT_DAMAGE_ORIGINS
        # 出手方主动打出的那一段（反击记作 MIRROR）：首领规则、五行派生与试炼统计只认它。
        direct_primary = origin == BattleDamageOrigin.DIRECT
        if strike:
            dodge = max(0.0, min(0.75, self.configured.modifier(target, BattleModifier.EVASION)))
            if dodge > 0.0 and self.rng.unit() < dodge:
                self._event(turn, group, 12, source, target, skill_table_id=ctx.skill_id, hit_index=ctx.hit_index,
                            target_health_after=target.attributes.health)
                if origin == BattleDamageOrigin.DIRECT:
                    self.configured.trigger_buffs(
                        target, source, BattleTrigger.AFTER_DODGE, damage_kind, ctx, turn, group,
                    )
                return 0
            damage = self.configured.scale_direct_damage(source, target, damage, damage_kind, ctx, hit_kind, turn, group)
        elif origin == BattleDamageOrigin.PERIODIC:
            damage *= max(0.0, 1.0 + self.configured.modifier(source, BattleModifier.PERIODIC_DAMAGE_BONUS))
        if self.effects.has(target, BUFF_TYPE_INVINCIBILITY):
            damage = 0.0
        if target.is_defending and origin not in (BattleDamageOrigin.REFLECT, BattleDamageOrigin.REDIRECT):
            damage *= 0.5
        if self.escalation_stacks > 0 and origin != BattleDamageOrigin.REDIRECT:
            damage *= self.escalation_damage_pct / 100.0
        if origin == BattleDamageOrigin.REFLECT and source.team_index == 0 and self.has_realm_boon(BOON_EARTH_DOUBLE_REFLECT):
            # 641 镇岳倍反：己方弹回的伤害翻倍，被弹的一方挂 2 回合破甲
            damage *= 2.0
            self.boon_runtime.armor_broken_until_round[target.actor_id] = self.round_index + 2

        capacity_before, barrier_before = self.shield_totals_of(target)[1], self.encounter.boss_barrier_shield
        remaining, splash_reduced = self.encounter.apply_encounter_damage_modifiers(
            source, target, rounded_damage(damage), damage_kind, direct_primary, turn, group,
            is_multi_target_skill=ctx.is_multi_target,
            is_primary_target=ctx.primary_target_id in (0, target.actor_id),
            is_charged_or_periodic=ctx.is_prepared_cast or origin == BattleDamageOrigin.PERIODIC,
            is_pursuit=origin == BattleDamageOrigin.PURSUIT,
            hit_index=ctx.hit_index,
        )
        # 灵障自带护盾事件与贡献，不进伤害事件的 absorbed
        barrier_absorbed = barrier_before - self.encounter.boss_barrier_shield
        absorbed, shield_damage, breakable = 0, remaining, []
        if strike:
            remaining, absorbed, shield_damage, breakable = self.configured.resolve_defenses(
                source, target, remaining, damage_kind, ctx, turn, group,
            )
        remaining = self.equipment_effects.reduce_damage(
            source, target, remaining, self.round_index, turn, group,
            direct_or_pursuit_or_mirror=origin in (
                BattleDamageOrigin.DIRECT, BattleDamageOrigin.PURSUIT, BattleDamageOrigin.MIRROR,
            ),
        )
        remaining, opening_absorbed = self._absorb_opening_shield(target.actor_id, remaining)
        absorbed += opening_absorbed

        dealt = min(target.attributes.health, remaining)
        target.attributes.health -= dealt
        total = dealt + absorbed
        if total > 0:
            if direct_primary:
                self.trial_tracker.record_direct_damage(source, target, damage_kind, total)
                self.encounter.record_player_direct_damage(source, target, damage_kind, total)
            self.trial_tracker.record_effective_contribution(source)
        self._event(
            turn, group, 3, source, target, value=dealt, absorbed=absorbed, is_critical=ctx.critical,
            skill_table_id=ctx.skill_id, hit_kind=hit_kind, hit_index=ctx.hit_index, damage_origin=origin,
            instigator_id=ctx.instigator_id, is_splash_reduced=splash_reduced, is_primary_focus=ctx.is_primary_focus,
            target_health_after=target.attributes.health, target_mana_after=target.attributes.mana,
        )
        if dealt > 0:
            self._wake_sleeping(turn, group, target, ctx.hit_index)
        # 倒下会清掉剩下的护盾，那不算被打碎：先按倒下前的样子记，活着的再把法宝破盾算进去。
        capacity_after = self.shield_totals_of(target)[1]
        self._death(turn, group, target, source.actor_id, ctx.hit_index)
        if total > 0 and origin in (BattleDamageOrigin.DIRECT, BattleDamageOrigin.PURSUIT) and _active(target):
            self.configured.increment_hit_vulnerability(target, self.round_index, group)
        if (
            origin == BattleDamageOrigin.DIRECT
            and ctx.hit_ordinal == 0
            and ctx.primary_target_id == target.actor_id
        ):
            self.equipment_effects.break_shields(
                source, target, shield_damage, damage_kind, self.round_index, turn, group, breakable,
                skill_id=ctx.skill_id, paid_mana=ctx.paid_mana,
            )
        if not target.is_dead:
            capacity_after = self.shield_totals_of(target)[1]
        broken_capacity = max(0, capacity_before - capacity_after)
        self.trigger_clutch_shield(target)
        self.apply_shield_shatter_blast(source, target, broken_capacity, turn, group, ctx.hit_index)
        if strike:
            self.equipment_effects.apply_lifesteal(source, dealt, turn, group)
        if direct_primary:
            self._apply_wuxing_post_direct_hit_effects(
                turn, group, source, target, dealt, ctx.critical, hit_index=ctx.hit_index,
                shield_absorbed=absorbed + barrier_absorbed, broken_shield_capacity=broken_capacity,
                skill_id=ctx.skill_id, is_multi_target=ctx.is_multi_target,
            )
        if origin == BattleDamageOrigin.PERIODIC and target.team_index == 1:
            self._apply_wuxing_periodic_spread(source.actor_id, target, dealt, turn, group, ctx.hit_index)
        if dealt > 0:
            taken = replace(ctx, actual_damage=dealt)
            if origin in (BattleDamageOrigin.DIRECT, BattleDamageOrigin.REDIRECT) and _active(target):
                self.configured.trigger_buffs(target, source, BattleTrigger.AFTER_TAKE, damage_kind, taken, turn, group)
            elif origin == BattleDamageOrigin.PERIODIC and _active(source):
                self.configured.trigger_buffs(
                    source, target, BattleTrigger.AFTER_PERIODIC, damage_kind, taken, turn, group,
                )
        return dealt

    def _wake_sleeping(self, turn: Message, group: int, target: Message, hit_index: int) -> None:
        """扣到血就打醒昏睡。"""
        for buff_id in [
            entry.buff_id for entry in target.buffs
            if (row := self.effects.rules.get(entry.buff_table_id)) is not None
            and row.battle_op == BattleEffectOp.CONTROL
            and row.state_kind == BattleStateKind.SLEEP
        ]:
            self.configured.remove_buff(target, buff_id, turn, group, hit_index)

    def _deal_true_proc_damage(
        self, turn: Message, group: int, source_id: int, dst: Message, dmg: int, hit_index: int = 0,
    ) -> None:
        """五行幻境 V2 派生真伤结算（直接扣血、产出伤害事件并触发死亡判定）。"""
        if dmg <= 0 or not _active(dst):
            return
        applied = min(dst.attributes.health, dmg)
        if applied <= 0:
            return
        dst.attributes.health -= applied
        turn.events.add(
            event_type=3,
            source_id=source_id,
            target_id=dst.actor_id,
            group_id=group,
            hit_index=hit_index,
            value=applied,
            target_health_after=dst.attributes.health,
            target_mana_after=dst.attributes.mana,
        )
        self._death(turn, group, dst, source_id, hit_index)

    def _apply_wuxing_periodic_spread(
        self, source_actor_id: int, victim: Message, dealt: int, turn: Message, group: int, hit_index: int = 0,
    ) -> None:
        """611 毒蔓蔓延：敌方持续伤害跳字向其余存活敌方传染 50%（封顶 1500，受 proc_depth 守卫）。"""
        if (
            dealt <= 0
            or not self.has_realm_boon(BOON_WOOD_DOT_SPREAD)
            or self.boon_runtime.proc_depth >= BOON_MAX_PROC_DEPTH
        ):
            return
        spread = min(BOON_ROUND_END_BURN_CAP, max(1, dealt // 2))
        self.boon_runtime.proc_depth += 1
        try:
            for other in self.actors.values():
                if other.actor_id == victim.actor_id or other.team_index != 1 or not _active(other):
                    continue
                self._deal_true_proc_damage(turn, group, source_actor_id, other, spread, hit_index)
        finally:
            self.boon_runtime.proc_depth -= 1

    def _apply_wuxing_round_start_boon_effects(self, turn: Message) -> None:
        """3 木共鸣·生生不息：敌方持续灼伤/玄毒在回合初额外结算 1 次 50% 伤害。"""
        if not self.has_realm_resonance(WUXING_ELEMENT_WOOD) or self.boon_runtime.proc_depth >= BOON_MAX_PROC_DEPTH:
            return
        owner_id = next(
            (a.actor_id for a in self.actors.values() if a.team_index == 0 and a.actor_type == _PLAYER),
            0,
        )
        self.boon_runtime.proc_depth += 1
        try:
            for enemy in self.actors.values():
                if enemy.team_index != 1 or not _active(enemy):
                    continue
                extra = 0
                stacks = self.boon_runtime.fire_burn_stacks.get(enemy.actor_id, 0)
                if stacks > 0 and enemy.max_health > 0:
                    stack_burn = min(BOON_ROUND_END_BURN_CAP, max(1, (enemy.max_health * 4 * stacks) // 100))
                    extra = min(U64_MAX, extra + max(1, stack_burn // 2))
                for b in enemy.buffs:
                    row = self.effects.rules.get(b.buff_table_id)
                    if row is None:
                        continue
                    if row.buff_type in (50, 51) or row.battle_op == BattleEffectOp.PERIODIC_DAMAGE:
                        tick_val = b.snapshot_value
                        if tick_val <= 0 and row.interval_damage:
                            tick_val = max(1, int(row.interval_damage))
                        if tick_val > 0:
                            extra = min(U64_MAX, extra + max(1, tick_val // 2))
                if extra > 0:
                    self._deal_true_proc_damage(turn, 0, owner_id, enemy, min(BOON_ROUND_END_BURN_CAP, extra))
        finally:
            self.boon_runtime.proc_depth -= 1

    def _apply_wuxing_round_end_boon_effects(self, turn: Message) -> None:
        """633 离火燃魂：回合末对最高气血敌人叠 1 层灼伤（至多 3 层，每层 4% 上限 1500）并联动 611 传染。"""
        if not self.has_realm_boon(BOON_FIRE_ROUND_END_BURN) or self.boon_runtime.proc_depth >= BOON_MAX_PROC_DEPTH:
            return
        owner_id = next(
            (a.actor_id for a in self.actors.values() if a.team_index == 0 and a.actor_type == _PLAYER),
            0,
        )
        highest_enemy: Message | None = None
        for actor in self.actors.values():
            if actor.team_index == 1 and _active(actor):
                if (
                    highest_enemy is None
                    or actor.attributes.health > highest_enemy.attributes.health
                    or (
                        actor.attributes.health == highest_enemy.attributes.health
                        and actor.actor_id < highest_enemy.actor_id
                    )
                ):
                    highest_enemy = actor
        if highest_enemy is None or highest_enemy.max_health <= 0:
            return
        stacks = min(3, self.boon_runtime.fire_burn_stacks.get(highest_enemy.actor_id, 0) + 1)
        self.boon_runtime.fire_burn_stacks[highest_enemy.actor_id] = stacks
        raw_burn = max(1, (highest_enemy.max_health * 4 * stacks) // 100)
        burn = min(highest_enemy.attributes.health, BOON_ROUND_END_BURN_CAP, raw_burn)
        if burn <= 0:
            return
        self._group += 1
        self._deal_true_proc_damage(turn, self._group, owner_id, highest_enemy, burn)
        self._apply_wuxing_periodic_spread(owner_id, highest_enemy, burn, turn, self._group)

    def _apply_wuxing_post_direct_hit_effects(
        self,
        turn: Message,
        group: int,
        attacker: Message,
        target: Message,
        dealt: int,
        is_critical: bool,
        *,
        hit_index: int = 0,
        shield_absorbed: int = 0,
        broken_shield_capacity: int = 0,
        skill_id: int = 0,
        is_multi_target: bool = False,
    ) -> None:
        """统一处理五行幻境 V1 符印与 V2 奇策/共鸣的全部直击后派生效果（对齐 ApplyWuxingPostDirectHitEffects）。"""
        if self.tower_context is None or (dealt == 0 and shield_absorbed == 0):
            return
        # 消耗本回合首攻与治疗增伤标记（仅一次行动主段生效）。
        if attacker.team_index == 0 and self.boon_runtime.proc_depth == 0:
            if self.has_realm_boon(BOON_METAL_FIRST_PIERCE):
                self.boon_runtime.first_attack_used_this_round.add(attacker.actor_id)
            if self.has_realm_boon(BOON_WOOD_HEAL_EMPOWER):
                self.boon_runtime.heal_shield_empowered_actors.discard(attacker.actor_id)

        sb = self.tower_sigil_bonuses
        # V1 403 祝融烈焰：暴击附加目标最大气血 3% 灼伤（单段封顶 1500）。
        if dealt > 0 and is_critical and attacker.team_index == 0 and sb.crit_burn_max_hp_pct > 0 and _active(target) and target.max_health > 0:
            burn = min(
                target.attributes.health,
                WUXING_FIRE_CRIT_BURN_CAP_PER_HIT,
                max(1, (target.max_health * sb.crit_burn_max_hp_pct) // 100),
            )
            if burn > 0:
                self._apply_damage(turn, group, attacker, target, burn, hit_index=hit_index)
        # V1 302 玄冰护心：受直接伤害回复 4% 最大法力。
        if dealt > 0 and target.team_index == 0 and sb.on_hit_mana_regen_pct > 0 and _active(target) and target.max_mana > 0:
            gain = self.water_resonance_mana_regen(target, max(1, (target.max_mana * sb.on_hit_mana_regen_pct) // 100))
            target.attributes.mana = min(target.max_mana, target.attributes.mana + gain)
        # 土系反震（V1 502/503 + V2 641 镇岳倍反 ×2 破甲 + 3 土共鸣护盾承伤亦反震）。
        reflect_base = (dealt + shield_absorbed) if self.has_realm_resonance(WUXING_ELEMENT_EARTH) else dealt
        reflect_pct = sb.reflect_pct + (12 if self.has_realm_boon(BOON_EARTH_DOUBLE_REFLECT) else 0)
        if target.team_index == 0 and _active(target) and _active(attacker) and attacker.team_index != 0 and reflect_base > 0 and reflect_pct > 0:
            raw_reflect = max(1, (reflect_base * reflect_pct) // 100)
            if self.has_realm_boon(BOON_EARTH_DOUBLE_REFLECT):
                raw_reflect *= 2
                self.boon_runtime.armor_broken_until_round[attacker.actor_id] = self.round_index + 2
            tower_reflected = min(attacker.attributes.health, raw_reflect)
            if tower_reflected > 0:
                self._apply_damage(turn, group, target, attacker, tower_reflected, hit_kind=3, hit_index=hit_index)

        if not self.is_wuxing_realm_v2 or self.boon_runtime.proc_depth >= BOON_MAX_PROC_DEPTH:
            return

        # 全部 V2 奇策与共鸣派生段均受 proc_depth 守卫（最大深度 1），杜绝循环递归。
        self.boon_runtime.proc_depth += 1
        try:
            # 601 破盾返元：击碎敌方任意护盾时返还 50% 最大法力并追加 60% 威力斩击。
            if (
                broken_shield_capacity > 0
                and attacker.team_index == 0
                and target.team_index == 1
                and self.has_realm_boon(BOON_METAL_BREAK_REFUND)
                and _active(attacker)
            ):
                if attacker.max_mana > 0:
                    refund = max(1, attacker.max_mana // 2)
                    attacker.attributes.mana = min(attacker.max_mana, attacker.attributes.mana + refund)
                if _active(target):
                    atk = max(
                        self.configured.effective_physical_attack(attacker),
                        self.configured.effective_magic_attack(attacker),
                        1,
                    )
                    self._deal_true_proc_damage(
                        turn, group, attacker.actor_id, target, max(1, (atk * 60) // 100), hit_index,
                    )

            # 602 绝锋连斩：单体暴击向另一存活敌方溅射 40% 实伤。
            if (
                dealt > 0
                and attacker.team_index == 0
                and is_critical
                and not is_multi_target
                and self.has_realm_boon(BOON_METAL_CRIT_SPLASH)
            ):
                for other in self.actors.values():
                    if other.team_index == 1 and other.actor_id != target.actor_id and _active(other):
                        self._deal_true_proc_damage(
                            turn, group, attacker.actor_id, other, max(1, (dealt * 40) // 100), hit_index,
                        )
                        break

            # 613 灵宠协战：主角普攻/单体技能后存活灵宠免费追击 70% 普攻（每回合 1 次）。
            if (
                attacker.team_index == 0
                and attacker.actor_type == _PLAYER
                and not is_multi_target
                and self.has_realm_boon(BOON_WOOD_PET_FOLLOW_UP)
                and attacker.actor_id not in self.boon_runtime.pet_assist_used_this_round
            ):
                pet = next(
                    (
                        c for c in self.actors.values()
                        if c.actor_type == _PET and c.owner_player_id == attacker.actor_id and _active(c)
                    ),
                    None,
                )
                if pet is not None:
                    assist_target = target if _active(target) else next(
                        (e for e in self.actors.values() if e.team_index == 1 and _active(e)),
                        None,
                    )
                    if assist_target is not None:
                        self.boon_runtime.pet_assist_used_this_round.add(attacker.actor_id)
                        pet_atk = max(
                            self.configured.effective_physical_attack(pet), self.configured.effective_magic_attack(pet), 1,
                        )
                        self._deal_true_proc_damage(
                            turn, group, pet.actor_id, assist_target, max(1, (pet_atk * 70) // 100), hit_index,
                        )

            # 623 镜花水月：主角每第 3 次主动进攻技能，这一次的每段命中都额外以 55% 威力连发。
            if (
                dealt > 0
                and attacker.team_index == 0
                and attacker.actor_type == _PLAYER
                and skill_id != 0
                and self.has_realm_boon(BOON_WATER_SKILL_ECHO)
            ):
                casts, *last_cast = self.boon_runtime.offensive_casts_by_player.get(attacker.actor_id, (0, 0, 0))
                if last_cast != [self.round_index, group]:
                    casts += 1
                    self.boon_runtime.offensive_casts_by_player[attacker.actor_id] = (casts, self.round_index, group)
                if casts % 3 == 0:
                    self._deal_true_proc_damage(
                        turn, group, attacker.actor_id, target, max(1, (dealt * 55) // 100), hit_index,
                    )

            # 3 火共鸣·焚城烈焰：己方直击附带 15% 溅射灼伤至另一存活敌方。
            if dealt > 0 and attacker.team_index == 0 and self.has_realm_resonance(WUXING_ELEMENT_FIRE):
                for other in self.actors.values():
                    if other.team_index == 1 and other.actor_id != target.actor_id and _active(other):
                        self._deal_true_proc_damage(
                            turn, group, attacker.actor_id, other, max(1, (dealt * 15) // 100), hit_index,
                        )
                        break

            # 3 金共鸣·破军锋芒：敌方受击后气血跌至斩杀阈值（首领 12% / 非首领 20%）直接斩杀。
            if (
                attacker.team_index == 0
                and target.team_index == 1
                and _active(target)
                and self.has_realm_resonance(WUXING_ELEMENT_METAL)
                and target.max_health > 0
            ):
                exec_pct = 12 if target.is_boss else 20
                if target.attributes.health * 100 <= target.max_health * exec_pct:
                    self._deal_true_proc_damage(
                        turn, group, attacker.actor_id, target, target.attributes.health, hit_index,
                    )
        finally:
            self.boon_runtime.proc_depth -= 1

    def _apply_damage(self, turn: Message, group: int, source: Message, target: Message, value: int,
                      *, hit_kind: int = 0, hit_index: int = 0) -> None:
        """反震、灼伤等派生伤害直接扣血，不再过减伤与护盾；`value` 不得超过当前气血。"""
        target.attributes.health -= value
        self._event(turn, group, 3, source, target, value=value, hit_kind=hit_kind, hit_index=hit_index,
                    target_health_after=target.attributes.health, target_mana_after=target.attributes.mana)
        self._death(turn, group, target, source.actor_id, hit_index)

    def _death(self, turn: Message, group: int, target: Message, source_id: int, hit: int = 0) -> None:
        if target.is_dead or target.attributes.health:
            return
        source = self.actors.get(source_id)
        owner = self.actors.get(source.owner_player_id) if source is not None and source.actor_type == _PET else source
        if (target.actor_type == _MONSTER and target.team_index == 1 and target.monster_table_id
                and source is not None and source.team_index == 0 and owner is not None
                and owner.actor_type == _PLAYER and owner.team_index == 0):
            self.defeated_monsters.append(target.monster_table_id)
        target.is_dead = True
        target.is_defending = False
        target.charging_skill_id = 0
        if target.artifact_states:
            self.equipment_effects.clear_pending_echoes_on_death(target)
        if not self.configured.has_configured_buffs(target):
            target.ClearField("buffs")
        else:
            # 有配置化条目时逐条移除并发事件；临时气血要借移除把上限退回去，被动与监听条目留着等复活。
            doomed = []
            for entry in target.buffs:
                row = self.effects.rules.get(entry.buff_table_id)
                if row is None or not (
                    row.keep_on_death or self.effects.is_listener(entry) or "Passive" in row.tags
                ):
                    doomed.append(entry.buff_id)
            for buff_id in doomed:
                self.configured.remove_buff(target, buff_id, turn, group, hit)
            self.configured.reset_volatile_growing_stacks(target)
        self.trial_tracker.record_death(target)
        self.monster_ai.notify_dead(target.actor_id)
        self._event(turn, group, 8, target, target, hit_index=hit)
        self.encounter.handle_boss_trial_monster_death(target, turn, group)


@dataclass(slots=True)
class _Room:
    engine: TurnEngine
    original: Message
    deadline_ms: int
    action_deadline_ms: int
    routing: dict[int, Message]
    action_window_start_ms: int = 0
    action_due_steady_ms: int = 0
    battle_due_steady_ms: int = 0
    prep_deadline_ms: int = 0
    prep_due_steady_ms: int = 0
    reward_profile: Message | None = None
    observers: dict[int, _Observer] = field(default_factory=dict)
    connections: dict[int, _Connection] = field(default_factory=dict)
    visible_before_terminal: dict[int, Message] = field(default_factory=dict)
    final_turn: Message | None = None
    proposed_outcome: int = 0
    outcome_retry_ms: int = 0
    outcome_finished_ms: int = 0
    outcome_since_ms: int = 0
    outcome_exhausted: bool = False
    outcome_payload: bytes = b""
    confirm_retry_steady_ms: int = 0
    confirm_until_ms: int = 0
    replay: BattleReplayRecorder | None = None
    outcome_replay: Message | None = None
    spectate: SpectateChannels = field(default_factory=SpectateChannels)
    minor_play_limits: dict[int, _MinorPlayLimit] = field(default_factory=dict)
    afk_hosting_until_ms: dict[int, int] = field(default_factory=dict)


class BattleNode:
    """Own battle rooms, client identity, admissions, and their deadline-driven lifecycle."""

    def __init__(
        self, protocol: Protocol, *, node_id: int, instance_id: str, host: str, port: int,
        ticket_secret: bytes | str, physical_region: int = 1, max_rooms: int = 1024,
        max_observers: int = 20, max_connections: int = 4096, now_ms: Callable[[], int] | None = None,
        steady_ms: Callable[[], int] | None = None,
        on_lobby_push: Callable[[Message, int, int, Message], None] | None = None,
        on_confirm: Callable[[Message, int, int, int], None] | None = None,
        on_outcome: Callable[[int, int], None] | None = None,
        on_spectate_frame: SpectateSink | None = None,
        monster_factory: Callable[[Message], Iterable[Message]] | None = None,
        skills: Mapping[int, BattleSkill] | None = None, items: Mapping[int, BattleItem] | None = None,
        max_rounds: int = _MAX_ROUNDS, tables: ConfigTables | None = None,
        buffs: Mapping[int, BattleBuff] | None = None, fingerprint_mode: str | None = None,
        on_rooms_changed: Callable[[int], None] | None = None,
        monster_ai_profiles: Mapping[int, DungeonMonsterAiProfile] | None = None,
        trial_context_resolver: Callable[[Message], TrialContext | Message | None] | None = None,
        auto_human_like_pve_ai: bool | None = None,
        pve_llm_director: PveLlmDirector | None = None,
    ):
        if not 0 < node_id < 1 << 32 or not instance_id or not host or not 0 <= port <= 65535:
            raise ValueError("invalid battle node endpoint or identity")
        if physical_region <= 0 or min(max_rooms, max_observers, max_rounds) <= 0:
            raise ValueError("battle capacity and physical region must be positive")
        if not 1 <= max_connections <= 65535:
            raise ValueError("battle connection capacity must be between 1 and 65535")
        self.protocol = protocol
        self.node_id = node_id
        self.instance_id = instance_id
        self.host = host
        self.port = port
        self.ws_url = ""  # 小程序客户端连的地址，监听口开好才知道
        self.ticket_secret = ticket_secret.encode() if isinstance(ticket_secret, str) else ticket_secret
        self.physical_region = physical_region
        self.max_rooms = max_rooms
        self.max_observers = max_observers
        self.max_connections = max_connections
        self.max_rounds = max_rounds
        self.now_ms = now_ms or (lambda: time.time_ns() // 1_000_000)
        self._steady_ms = steady_ms or (lambda: time.monotonic_ns() // 1_000_000)
        self.on_lobby_push = on_lobby_push
        self.on_confirm = on_confirm
        self.on_outcome = on_outcome
        self.on_spectate_frame = on_spectate_frame
        self.on_rooms_changed = on_rooms_changed
        self.monster_ai_profiles = dict(monster_ai_profiles) if monster_ai_profiles else None
        self.trial_context_resolver = trial_context_resolver
        if auto_human_like_pve_ai is None:
            raw_pve_ai = (os.environ.get("MMORPG_PVE_MONSTER_AI_ENABLED") or "1").strip().lower()
            self.auto_human_like_pve_ai: bool = raw_pve_ai not in ("0", "false", "no", "off")
        else:
            self.auto_human_like_pve_ai = bool(auto_human_like_pve_ai)
        if pve_llm_director is not None:
            self.pve_llm_director: PveLlmDirector | None = pve_llm_director
        else:
            llm_cfg = PveLlmConfig.from_env()
            self.pve_llm_director = PveLlmDirector(llm_cfg) if llm_cfg.enabled else None
        self.tables = BattleTables(protocol, tables, rewards_path=os.environ.get("BATTLE_REWARD_CONFIG_PATH")) if tables is not None else None
        self.monster_factory = monster_factory or (self.tables.monsters if self.tables else None)
        self.skills = (self.tables.skills if self.tables else {}) | dict(skills or {})
        self.items = (self.tables.items if self.tables else {}) | dict(items or {})
        self.buffs = (self.tables.buffs if self.tables else {}) | dict(buffs or {})
        self.fingerprint_mode = fingerprint_mode or os.environ.get("BATTLE_TABLE_FINGERPRINT_MODE", "warn")
        if self.fingerprint_mode not in ("off", "warn", "enforce"):
            _LOG.warning("invalid Battle table fingerprint mode %r; falling back to warn", self.fingerprint_mode)
            self.fingerprint_mode = "warn"
        self.rooms: dict[int, _Room] = {}
        self.receipts: dict[int, _Receipt] = {}
        self.observer_receipts: dict[tuple[int, int, str], _ObserverReceipt] = {}
        self._observer_deadlines: list[tuple[int, tuple[int, int, str]]] = []
        self.admitting = True
        self._draining = False
        self.event_counters = BattleEventCounters()

    @staticmethod
    def _error(response: Message, error: int) -> Message:
        if error:
            response.error_message.id = error
        return response

    def create(
        self,
        request: Message,
        *,
        trial_context: TrialContext | Message | None = None,
        monster_ai_profiles: Mapping[int, DungeonMonsterAiProfile] | None = None,
        ranked_context: Message | None = None,
    ) -> Message:
        response = self.protocol.message("CreateBattleResponse", battle_id=request.battle_id)
        if self._draining:
            return self._error(response, _UNAVAILABLE)
        now = self.now_ms()
        if (request.outcome_protocol_version != 1 or not request.placement_operation_id
                or request.target_instance_id != self.instance_id
                or request.required_physical_region != self.physical_region):
            return self._error(response, _INVALID)
        self._prune_creation_receipts(now)
        canonical = request.SerializeToString(deterministic=True)
        receipt = self.receipts.get(request.battle_id)
        if receipt is not None:
            if receipt.aborted or receipt.canonical != canonical or request.battle_id not in self.rooms:
                return self._error(response, _INVALID)
            return self._create_success(response)
        if not self.admitting or len(self.rooms) >= self.max_rooms:
            return self._error(response, _UNAVAILABLE)
        if request.admit_before_ms <= now or not request.battle_id or not request.players:
            return self._error(response, _INVALID)
        human_count = 0
        for player in request.players:
            if bool(getattr(player, "ai_controlled", False)):
                continue
            human_count += 1
            # 开战时离线托管的人没有大厅连接，大厅路由本来就是空的；场景路由谁都不能缺。
            if not (player.routing.gate_instance_id or player.offline_hosted) or not player.routing.scene_instance_id:
                return self._error(response, _INVALID)
        if human_count == 0:
            return self._error(response, _INVALID)
        if self.on_outcome is None:
            return self._error(response, _FEATURE)
        if not self.ticket_secret or not self.port:
            return self._error(response, _UNAVAILABLE)
        fingerprint_mismatches = self._fingerprint_mismatches(request)
        if fingerprint_mismatches:
            mode = self.fingerprint_mode
            if mode == "enforce":
                self.event_counters.fingerprint_rejected += 1
                _LOG.error("metric=battle_table_fingerprint_reject battle_id=%s mode=%s fields=%s",
                           request.battle_id, mode, fingerprint_mismatches)
                response.error_message.parameters.append(
                    f"battle table fingerprint mismatch: node={self.tables.fingerprint} request={request.table_fingerprint}"
                )
                return self._error(response, _FEATURE)
            self.event_counters.fingerprint_continued += 1
            _LOG.warning("metric=battle_table_fingerprint_mismatch battle_id=%s mode=%s fields=%s",
                         request.battle_id, mode, fingerprint_mismatches)
        try:
            reward_profile = (self.tables.reward_profile(request.battle_config_id)
                              if self.tables and request.match_mode in _PVE_MODES else None)
            has_puzzle_ctx = (
                "tactical_puzzle_context" in request.DESCRIPTOR.fields_by_name
                and request.HasField("tactical_puzzle_context")
            )
            # 攻打没有守旗快照的灵脉：守方是副本表里的镇守使怪物，奖励由帮会结算，不取 PVE 奖励档。
            guardian_siege = request.match_mode == MATCH_MODE_GUILD_WAR_SIEGE and all(
                player.team_index != 1 for player in request.players
            )
            if guardian_siege and self.tables is not None and not self.tables.has_monster_group(request.battle_config_id):
                return self._error(response, _INVALID_TABLE)
            if has_puzzle_ctx and self.tables is not None:
                monsters = self._build_tactical_puzzle_monsters(request)
            elif self.monster_factory and (request.match_mode in _PVE_MODES or guardian_siege):
                monsters = self.monster_factory(request)
            else:
                monsters = ()
            max_rounds = self.tables.max_rounds(request, self.max_rounds) if self.tables else self.max_rounds
            boss_trial_kind, battle_difficulty, explicit_round_limit = (
                self.tables.dungeon_meta(request.battle_config_id)
                if self.tables is not None else (0, 0, 0)
            )
            resolved_trial_ctx = trial_context
            if resolved_trial_ctx is None and self.trial_context_resolver is not None:
                resolved_trial_ctx = self.trial_context_resolver(request)
            resolved_ai_profiles = monster_ai_profiles if monster_ai_profiles is not None else self.monster_ai_profiles
            auto_pve_ai = self.auto_human_like_pve_ai and request.match_mode in _PVE_MODES
            engine = TurnEngine(self.protocol, request, monsters=monsters, skills=self.skills, items=self.items,
                                max_rounds=max_rounds, buffs=self.buffs,
                                silence_permissions=self.tables.silence_permissions if self.tables else None,
                                monster_ids={row.id for row in self.tables.tables["Monster"].rows()} if self.tables else None,
                                capture_rates={row.id: row.capture_rate for row in self.tables.tables["Monster"].rows()
                                               if row.capture_rate} if self.tables else None,
                                monster_ai_profiles=resolved_ai_profiles,
                                auto_human_like_monster_ai=auto_pve_ai,
                                trial_context=resolved_trial_ctx,
                                boss_trial_kind=boss_trial_kind,
                                battle_difficulty=battle_difficulty,
                                has_explicit_round_limit=explicit_round_limit > 0,
                                ranked_context=ranked_context)
        except (BattleError, ValueError):
            return self._error(response, _INVALID_TABLE)
        now = self.now_ms()
        if request.admit_before_ms <= now:
            return self._error(response, _INVALID)
        deadline = request.deadline_ms if request.deadline_ms > now else now + (_MAX_ROUNDS + 2) * _ROUND_MS
        original = self.protocol.message("CreateBattleRequest")
        original.CopyFrom(request)
        # 真人快照的路由在上面逐个核过；守旗阵托管快照没有真人在场，不发票、不推帧、不结算个人收益。
        routing = {player.player_id: player.routing for player in original.players if not player.ai_controlled}
        in_prep_phase = engine.is_in_prep_phase
        minor_play_limits: dict[int, _MinorPlayLimit] = {}
        afk_hosting_until_ms: dict[int, int] = {}
        for player in original.players:
            if bool(getattr(player, "ai_controlled", False)):
                continue
            dl = int(getattr(player, "minor_play_deadline_ms", 0))
            if dl > 0:
                minor_play_limits[int(player.player_id)] = _MinorPlayLimit(deadline_ms=dl)
            hosting_until = int(getattr(player, "afk_hosting_until_ms", 0))
            if hosting_until > 0:
                afk_hosting_until_ms[int(player.player_id)] = hosting_until
        room = _Room(engine, original, deadline, 0, routing,
                     reward_profile=reward_profile,
                     confirm_until_ms=now + 180_000,
                     minor_play_limits=minor_play_limits,
                     afk_hosting_until_ms=afk_hosting_until_ms)
        # 战前明牌变阵期延迟录制回放起点至 _finalize_battle_prep 亮牌后再录。
        if request.record_replay and not in_prep_phase:
            fingerprint = self.tables.fingerprint if self.tables else ""
            room.replay = BattleReplayRecorder(self.protocol, original, fingerprint, engine.snapshot(0))
            self._populate_replay_actor_builds(room.replay, original, engine)
        assignments = {player: self._assignment(room, player, _PARTICIPANT) for player in routing}
        # Preparing the engine, replay and every ticket can exhaust the
        # placement window; do not commit a room after it has expired.
        admitted_at = self.now_ms()
        if request.admit_before_ms <= admitted_at:
            return self._error(response, _INVALID)
        armed_at = self._steady_ms()
        if in_prep_phase:
            prep_timeout_ms = engine.prep_timeout_ms
            room.prep_deadline_ms = admitted_at + prep_timeout_ms
            room.prep_due_steady_ms = armed_at + prep_timeout_ms
        else:
            self._arm_round_timer(room)
        room.battle_due_steady_ms = armed_at + deadline - now
        self.rooms[request.battle_id] = room
        if not in_prep_phase:
            self._maybe_request_pve_llm_advice(room)
        if self.on_rooms_changed:
            self._publish(self.on_rooms_changed, len(self.rooms))
        self.receipts[request.battle_id] = _Receipt(
            request.placement_operation_id, request.deadline_ms + 60_000, canonical,
        )
        for player, route in routing.items():
            self._push_lobby(room, route, player, 177, assignments[player])
            self._push_lobby(room, route, player, 143, self.protocol.message(
                "BattleStartS2C",
                battle_id=request.battle_id,
                state=engine.snapshot(
                    room.action_deadline_ms, player,
                    prep_deadline_ms=room.prep_deadline_ms,
                    action_window_start_ms=room.action_window_start_ms,
                ),
            ))
            if self.on_confirm:
                self._publish(self.on_confirm, route, player, request.battle_id, deadline)
        room.confirm_retry_steady_ms = self._steady_ms() + 10_000
        return self._create_success(response)

    def _build_tactical_puzzle_monsters(self, request: Message) -> list[Message]:
        """按残局规格 enemies 列表从 Monster 表逐项构造敌方单位（与 C++ InitMonsters 同源）。"""
        assert self.tables is not None
        level = max(1, max((int(p.level) for p in request.players), default=1))
        return [
            self.tables.monster_actor(request, enemy.monster_table_id, level)
            for enemy in request.tactical_puzzle_context.spec.enemies
        ]

    def _fingerprint_mismatches(self, request: Message) -> list[str]:
        if self.tables is None or self.fingerprint_mode == "off":
            return []
        expected = self.tables.fingerprint
        fingerprints = [("request", request.table_fingerprint)]
        fingerprints.extend((f"player_{player.player_id}", player.table_fingerprint) for player in request.players)
        return [f"{name}={fingerprint}" for name, fingerprint in fingerprints if fingerprint and fingerprint != expected]

    def _create_success(self, response: Message) -> Message:
        response.adopted_outcome_protocol_version = 1
        response.target_instance_id = self.instance_id
        response.room_count = len(self.rooms)
        return response

    def query_creation(self, request: Message) -> Message:
        response = self.protocol.message("QueryBattleCreationResponse")
        if request.target_instance_id != self.instance_id or not request.placement_operation_id:
            return response
        response.target_instance_id = self.instance_id
        response.supported_outcome_protocol_version = int(self.on_outcome is not None)
        response.rejects_new_battles = not self.admitting or len(self.rooms) >= self.max_rooms
        receipt = self.receipts.get(request.battle_id)
        if receipt is None:
            response.state = 2
        elif receipt.operation_id == request.placement_operation_id:
            if receipt.aborted:
                response.state = 3
            elif request.battle_id in self.rooms:
                response.state = 1
                response.adopted_outcome_protocol_version = 1
            else:
                response.state = 2
        return response

    def accepts_placement_operation(self, request: Message) -> bool:
        receipt = self.receipts.get(request.battle_id)
        if not request.placement_operation_id:
            return not request.target_instance_id and receipt is None
        return request.target_instance_id == self.instance_id and (
            receipt is None or receipt.operation_id == request.placement_operation_id
        )

    def destroy(self, request: Message) -> Message:
        receipt = self.receipts.get(request.battle_id)
        if (request.battle_id not in self.rooms and request.placement_operation_id
                and self.accepts_placement_operation(request)):
            expires = max(receipt.expires_ms if receipt else 0, self.now_ms() + 360_000)
            self.receipts[request.battle_id] = _Receipt(request.placement_operation_id, expires, aborted=True)
        return self.protocol.message("Empty")

    def _assignment(self, room: _Room, player: int, role: int, operation: str = "") -> Message:
        minor_limit = room.minor_play_limits.get(player)
        expire_at_ms = minor_ticket_expire_at_ms(
            room.deadline_ms, minor_limit.deadline_ms if minor_limit is not None else 0,
        )
        payload = self.protocol.message(
            "BattleTicketPayload", battle_id=room.engine.battle_id, player_id=player,
            battle_node_id=self.node_id, battle_instance_id=self.instance_id, expire_at_ms=expire_at_ms,
            role=role, spectator_operation_id=operation,
        ).SerializeToString(deterministic=True)
        signature = hmac.new(self.ticket_secret, payload, "sha256").hexdigest().encode("ascii")
        return self.protocol.message(
            "BattleAssignedS2C", battle_id=room.engine.battle_id, host=self.host, port=self.port, ws_url=self.ws_url,
            token_payload=payload, token_signature=signature, expire_at_ms=expire_at_ms, role=role,
        )

    def issue_ticket(self, request: Message) -> Message:
        response = self.protocol.message("IssueBattleTicketResponse")
        room = self.rooms.get(request.battle_id)
        if not request.player_id or request.target_instance_id != self.instance_id or room is None:
            return self._error(response, _INVALID)
        player = request.player_id
        operation = request.spectator_operation_id
        if player in room.routing and not operation:
            role = _PARTICIPANT
        elif player in room.observers and room.observers[player].operation_id == operation:
            role = _OBSERVER
        else:
            return self._error(response, _INVALID)
        if room.deadline_ms <= self.now_ms() or not self.ticket_secret or not self.port:
            return self._error(response, _UNAVAILABLE)
        response.assignment.CopyFrom(self._assignment(room, player, role, operation))
        return response

    def authorize(self, payload: bytes, signature: bytes) -> Ticket:
        expected = hmac.new(self.ticket_secret, payload, "sha256").hexdigest().encode("ascii")
        if not self.ticket_secret or not hmac.compare_digest(expected, signature):
            raise BattleError("invalid ticket signature")
        try:
            token = self.protocol.parse("BattleTicketPayload", payload)
        except (DecodeError, ValueError) as error:
            raise BattleError("malformed ticket payload") from error
        if not token.battle_id or not token.player_id:
            raise BattleError("ticket rejected: empty_identity")
        if token.battle_node_id != self.node_id:
            raise BattleError("ticket rejected: node_mismatch")
        if token.battle_instance_id != self.instance_id:
            raise BattleError("ticket rejected: instance_mismatch")
        if token.expire_at_ms <= self.now_ms():
            raise BattleError("ticket rejected: expired")
        if token.role not in (_PARTICIPANT, _OBSERVER):
            raise BattleError("ticket rejected: role_invalid")
        if token.role == _OBSERVER and not _uuid(token.spectator_operation_id) or token.role == _PARTICIPANT and token.spectator_operation_id:
            raise BattleError("ticket rejected: spectator_operation_invalid")
        ticket = Ticket(token.battle_id, token.player_id, token.role, token.expire_at_ms, token.spectator_operation_id)
        if not self._member(ticket):
            raise BattleError("battle not found or player not in this battle")
        return ticket

    def _member(self, ticket: Ticket) -> _Room | None:
        room = self.rooms.get(ticket.battle_id)
        if room is not None:
            if ticket.role == _PARTICIPANT and ticket.player_id in room.routing:
                return room
            observer = room.observers.get(ticket.player_id)
            if ticket.role == _OBSERVER and observer is not None and observer.operation_id == ticket.spectator_operation_id:
                return room
        return None

    def attach(
        self, ticket: Ticket, emit: Callable[[int, Message], None], close: Callable[[], None],
        *, is_live: Callable[[], bool] | None = None,
    ) -> None:
        room = self._member(ticket)
        now = self.now_ms()
        if self._draining or room is None or ticket.expires_ms <= now:
            raise BattleError("battle not found or player not in this battle")
        minor_limit = room.minor_play_limits.get(ticket.player_id)
        if minor_limit is not None and (minor_limit.ended or minor_play_deadline_reached(minor_limit.deadline_ms, now)):
            _LOG.info(
                "battle direct connection attachment rejected: minor play deadline reached battle_id=%d player_id=%d play_deadline_ms=%d",
                ticket.battle_id, ticket.player_id, minor_limit.deadline_ms,
            )
            raise BattleError("minor play deadline reached")
        old = room.connections.get(ticket.player_id)
        room.connections[ticket.player_id] = _Connection(emit, close, is_live)
        if ticket.role == _PARTICIPANT:
            room.engine.trial_tracker.entered_players.add(ticket.player_id)
        if ticket.role == _OBSERVER:
            obs = room.observers[ticket.player_id]
            obs.expires_ms = 0
            obs.was_connected = True
        if old is not None and old.close is not close:
            self._publish(old.close)

    def on_verified(self, ticket: Ticket) -> None:
        room = self._member(ticket)
        if room is not None and ticket.role == _OBSERVER:
            self._push_observer_state(room, ticket.player_id)

    def _push_observer_state(self, room: _Room, player_id: int) -> None:
        live = {
            player for player, connection in room.connections.items()
            if player in room.observers and (connection.is_live is None or connection.is_live())
        }
        if player_id in live:
            state = self.protocol.message("SpectateStateS2C", state=self._snapshot(room, 0),
                                          observer_count=len(live))
            self._emit(room, player_id, 161, state)

    def owns_connection(self, ticket: Ticket, close: Callable[[], None]) -> bool:
        room = self._member(ticket)
        connection = room.connections.get(ticket.player_id) if room is not None else None
        return connection is not None and connection.close is close

    def detach(self, ticket: Ticket, close: Callable[[], None]) -> None:
        room = self._member(ticket)
        if room is not None and self.owns_connection(ticket, close):
            del room.connections[ticket.player_id]
            if ticket.role == _OBSERVER:
                room.observers[ticket.player_id].expires_ms = self._steady_ms() + _OBSERVER_GRACE_MS
            elif ticket.role == _PARTICIPANT and ticket.player_id in room.routing:
                self._host_disconnected_player(room, ticket.player_id)

    def _host_disconnected_player(self, room: _Room, player_id: int) -> None:
        until_ms = room.afk_hosting_until_ms.get(player_id)
        if until_ms is None or self.now_ms() >= until_ms or room.proposed_outcome:
            return
        was_ready = not room.engine.pending_actor_ids()
        # 已阵亡 / 已逃 / 变阵期 / 托管态校验在引擎内，置不上就算了。
        if room.engine.set_auto(player_id, True):
            return
        _LOG.info(
            "Battle player disconnected with an active AFK pass; switched to auto: battle_id=%s player_id=%s",
            room.engine.battle_id, player_id,
        )
        if not was_ready and not room.engine.pending_actor_ids():
            self._rearm_command_window(room)

    def add_observer(self, request: Message) -> Message:
        response = self.protocol.message("AddObserverResponse")
        player, operation = request.observer_player_id, request.spectator_operation_id
        now = self.now_ms()
        if (not player or not request.battle_id or not _uuid(operation) or request.target_instance_id != self.instance_id
                or not now < request.admit_before_ms <= now + 30_000):
            return self._error(response, _INVALID)
        self._prune_observer_receipts(now)
        key = request.battle_id, player, operation
        canonical = request.SerializeToString(deterministic=True)
        receipt = self.observer_receipts.get(key)
        room = self.rooms.get(request.battle_id)
        if receipt is not None:
            if receipt.canonical != canonical or receipt.error:
                return self._error(response, receipt.error or _INVALID)
            if room is None or player not in room.observers or room.observers[player].operation_id != operation:
                return self._error(response, _INVALID)
        else:
            if len(self.observer_receipts) >= _MAX_SPECTATOR_OPERATIONS:
                return self._error(response, _AT_CAPACITY)
            receipt = _ObserverReceipt(request.admit_before_ms, canonical)
            self.observer_receipts[key] = receipt
            heapq.heappush(self._observer_deadlines, (receipt.expires_ms, key))
            if room is None:
                receipt.error = _MISSING
            elif not request.routing.gate_instance_id:
                receipt.error = _INVALID
            elif not self.admitting or room.proposed_outcome or room.deadline_ms <= now:
                receipt.error = _UNAVAILABLE
            elif room.original.spectate_visibility != 2 or player in room.routing or player in room.observers:
                receipt.error = _INVALID
            elif (len(room.observers) >= self.max_observers
                  or sum(len(current.observers) for current in self.rooms.values())
                  >= max(self.max_observers, self.max_connections // 4)):
                receipt.error = _SPECTATE_FULL
            elif not self.ticket_secret or not self.port:
                receipt.error = _UNAVAILABLE
            else:
                room.minor_play_limits.pop(player, None)
                obs_dl = int(getattr(request, "minor_play_deadline_ms", 0))
                if obs_dl > 0:
                    room.minor_play_limits[player] = _MinorPlayLimit(deadline_ms=obs_dl)
                room.observers[player] = _Observer(operation, self._steady_ms() + _OBSERVER_GRACE_MS)
                receipt.error = 0
            if receipt.error:
                return self._error(response, receipt.error)
        # A replay must be signed again, just like a new admission.  If the
        # signing endpoint becomes unavailable, Match rolls back its marker;
        # retire the local seat as well and retain the original rejection.
        if not self.ticket_secret or not self.port:
            self._drop_observer(room, player, notify=False)
            receipt.error = _UNAVAILABLE
            return self._error(response, _UNAVAILABLE)
        assignment = self._assignment(room, player, _OBSERVER, operation)
        if self.on_lobby_push:
            self._publish(self.on_lobby_push, request.routing, player, 177, assignment)
        self._push_observer_state(room, player)
        return response

    def query_observer(self, request: Message) -> Message:
        response = self.protocol.message("QueryObserverResponse")
        if (request.target_instance_id != self.instance_id or not request.battle_id or not request.observer_player_id
                or not _uuid(request.spectator_operation_id)):
            return response
        response.target_instance_id = self.instance_id
        response.spectator_operation_id = request.spectator_operation_id
        room = self.rooms.get(request.battle_id)
        observer = room.observers.get(request.observer_player_id) if room is not None else None
        response.state = 1 if observer is not None and observer.operation_id == request.spectator_operation_id else 2
        return response

    def remove_observer(self, request: Message) -> Message:
        response = self.protocol.message("RemoveObserverResponse")
        now = self.now_ms()
        player, operation = request.observer_player_id, request.spectator_operation_id
        if (not player or not request.battle_id or not _uuid(operation) or request.target_instance_id != self.instance_id
                or not 0 < request.admit_before_ms <= now + 30_000):
            return response
        self._prune_observer_receipts(now)
        key = request.battle_id, player, operation
        previous = self.observer_receipts.get(key)
        if previous is not None and previous.expires_ms != request.admit_before_ms:
            return response
        if request.admit_before_ms > now:
            if previous is None and len(self.observer_receipts) >= _MAX_SPECTATOR_OPERATIONS:
                return response
            self.observer_receipts[key] = _ObserverReceipt(request.admit_before_ms)
            if previous is None:
                heapq.heappush(self._observer_deadlines, (request.admit_before_ms, key))
        elif previous is not None:
            del self.observer_receipts[key]
        room = self.rooms.get(request.battle_id)
        if room is not None:
            observer = room.observers.get(player)
            if observer is not None and observer.operation_id == operation:
                self._drop_observer(room, player)
        response.cancelled = True
        response.target_instance_id = self.instance_id
        response.spectator_operation_id = operation
        return response

    def _drop_observer(self, room: _Room, player: int, *, notify: bool = True) -> None:
        observer = room.observers.pop(player)
        room.minor_play_limits.pop(player, None)
        key = room.engine.battle_id, player, observer.operation_id
        receipt = self.observer_receipts.get(key)
        if receipt is not None:
            if receipt.expires_ms <= self.now_ms():
                del self.observer_receipts[key]
            else:
                receipt.error = _INVALID
        if notify:
            self._emit(room, player, 166, self.protocol.message("SpectateEndS2C", battle_id=room.engine.battle_id, reason=3))
        connection = room.connections.pop(player, None)
        if connection is not None:
            self._publish(connection.close)

    def _prune_observer_receipts(self, now: int) -> None:
        while self._observer_deadlines and self._observer_deadlines[0][0] <= now:
            expires, key = heapq.heappop(self._observer_deadlines)
            receipt = self.observer_receipts.get(key)
            if receipt is not None and receipt.expires_ms == expires and receipt.error:
                del self.observer_receipts[key]

    def _prune_creation_receipts(self, now: int) -> None:
        for battle_id, receipt in tuple(self.receipts.items()):
            if receipt.expires_ms < now and battle_id not in self.rooms:
                del self.receipts[battle_id]

    def _spectate_room(self, request):
        if request.target_instance_id != self.instance_id:
            return None, _INVALID
        room = self.rooms.get(request.battle_id)
        if room is None:
            return None, _MISSING
        if not self.admitting or self.on_spectate_frame is None:
            return None, _UNAVAILABLE
        if room.original.spectate_visibility != 2:
            return None, _INVALID
        return room, 0

    def attach_relay_gate(self, request):
        response = self.protocol.message("AttachRelayGateResponse")
        room, error = self._spectate_room(request)
        if room is None:
            return self._error(response, error)
        if not request.gate_node_id or not request.gate_instance_id:
            return self._error(response, _INVALID)
        response.battle_instance_id = self.instance_id
        response.deadline_ms = room.deadline_ms
        response.broadcast = room.spectate.broadcast
        if room.spectate.attach(request.gate_node_id, request.gate_instance_id, self._steady_ms()):
            self._spectate_state(room, targets=(("relay", request.gate_node_id, request.gate_instance_id),))
        return response

    def promote_spectate_broadcast(self, request):
        response = self.protocol.message("PromoteSpectateBroadcastResponse")
        room, error = self._spectate_room(request)
        if room is None:
            return self._error(response, error)
        response.battle_instance_id = self.instance_id
        response.deadline_ms = room.deadline_ms
        if not room.spectate.broadcast:
            room.spectate.broadcast = True
            self._spectate_state(room)
        return response

    def _spectate_state(self, room: _Room, targets=None) -> None:
        state = self._snapshot(room, 0)
        message = self.protocol.message("SpectateStateS2C", state=state)
        self._spectate_frame(room, STATE, state.round_index, message, targets=targets)

    def _spectate_frame(self, room: _Room, kind: int, round_index: int, message: Message, *, targets=None) -> None:
        if self.on_spectate_frame is None:
            return
        if targets is None:
            targets = room.spectate.targets()
            if not targets:
                return
            room.spectate.last_frame_steady_ms = None if kind == END else self._steady_ms()
        original = room.spectate.frame(self.protocol, battle_id=room.engine.battle_id, instance_id=self.instance_id,
                                       deadline_ms=room.deadline_ms, kind=kind, round_index=round_index, message=message)
        for channel, gate_id, gate_instance in targets:
            event = type(original)()
            event.CopyFrom(original)
            event.target_gate_id, event.target_instance_id = gate_id, gate_instance
            try:
                self.on_spectate_frame(channel, gate_id, event.battle_id, event)
            except Exception:
                failures = self.event_counters.spectate_frames_not_sent
                self.event_counters.spectate_frames_not_sent = failures + 1
                if (failures & 0x3FF) == 0:
                    _LOG.warning(
                        "metric=battle_spectate_frame_send_failed channel=%s kind=%s failed_total=%s",
                        channel, kind, failures + 1,
                    )

    def dispatch(self, ticket: Ticket, message_id: int, request: Message) -> Message:
        steady = self._steady_ms()
        room = self._member(ticket) if request.battle_id == ticket.battle_id else None
        if message_id == 140:
            if room is None:
                return self.protocol.message("BattleStateS2C")
            if ticket.role != _PARTICIPANT:
                return self._snapshot(room, 0)
            room.engine.trial_tracker.entered_players.add(ticket.player_id)
            return self._snapshot(room, ticket.player_id)
        responses = {
            149: "SubmitBattleActionResponse",
            162: "SetAutoBattleResponse",
            165: "StopWatchBattleResponse",
            479: "SurrenderBattleResponse",
            504: "UpdateBattlePrepResponse",
            532: "SendBattlePingResponse",
        }
        if message_id not in responses:
            raise BattleError("message_id_not_allowed")
        response = self.protocol.message(responses[message_id])
        if message_id == 165:
            if room is not None and ticket.role == _OBSERVER:
                self._drop_observer(room, ticket.player_id, notify=False)
            return response
        if room is None:
            return self._error(response, _INVALID)
        if ticket.role != _PARTICIPANT:
            return self._error(response, _INVALID)
        if room.proposed_outcome or room.battle_due_steady_ms <= steady:
            return self._error(response, _UNAVAILABLE)
        engine = room.engine
        if message_id in (504, 532):  # 战前布置和标点都说明人在房里，没被接受也算
            engine.trial_tracker.entered_players.add(ticket.player_id)
        if message_id == 532:
            if engine.is_in_prep_phase and room.prep_due_steady_ms and steady >= room.prep_due_steady_ms:
                self._finalize_battle_prep(room)
            err, ping = engine.submit_battle_ping(ticket.player_id, request.target_actor_id, int(request.kind))
            if err:
                return self._error(response, err)
            response.ping.CopyFrom(ping)
            actor_team = engine.team_index_of_player(ticket.player_id)
            if actor_team is not None:
                notify = self.protocol.message("BattlePingS2C", battle_id=engine.battle_id, ping=ping)
                for member_id in tuple(room.routing):
                    if engine.team_index_of_player(member_id) == actor_team:
                        self._emit(room, member_id, 533, notify)
            return response
        if message_id == 504:
            if engine.is_in_prep_phase and room.prep_due_steady_ms and steady >= room.prep_due_steady_ms:
                self._finalize_battle_prep(room)
            err, prep_state = engine.update_battle_prep(
                ticket.player_id,
                request.selected_seal_id,
                request.selected_pet_id,
                bool(request.ready),
                deadline_ms=room.prep_deadline_ms,
                update_banned_skills=bool(getattr(request, "update_banned_skills", False)),
                banned_skill_ids=getattr(request, "banned_skill_ids", ()),
                update_protected_skill=bool(getattr(request, "update_protected_skill", False)),
                protected_skill_id=int(getattr(request, "protected_skill_id", 0)),
                update_cloned_skills=bool(getattr(request, "update_cloned_skills", False)),
                cloned_skill_ids=getattr(request, "cloned_skill_ids", ()),
            )
            if err:
                return self._error(response, err)
            response.prep_state.CopyFrom(prep_state)
            if engine.all_prep_players_ready():
                self._finalize_battle_prep(room)
                return response
            # 仅向同队成员推送 505 变阵同步（各自保留本人可选列表 + 共享本队选择），绝不向对手或观众泄密。
            actor_team = engine.team_index_of_player(ticket.player_id)
            if actor_team is not None:
                for member_id in tuple(room.routing):
                    if engine.team_index_of_player(member_id) != actor_team:
                        continue
                    notify = self.protocol.message("BattlePrepUpdateS2C", battle_id=engine.battle_id)
                    notify.prep_state.CopyFrom(engine.build_prep_state_for_viewer(member_id, room.prep_deadline_ms))
                    self._emit(room, member_id, 505, notify)
            return response
        if message_id == 479:
            visible_before = self._terminal_visibility(room)
            err, vote_state = engine.submit_surrender_vote(ticket.player_id, bool(request.agree))
            if err:
                return self._error(response, err)
            response.vote_state.CopyFrom(vote_state)
            notify = self.protocol.message("SurrenderVoteS2C", battle_id=engine.battle_id)
            notify.vote_state.CopyFrom(vote_state)
            for member_id in tuple(room.routing):
                if engine.team_index_of_player(member_id) == vote_state.team_index:
                    self._emit(room, member_id, 480, notify)
            if engine.outcome:
                if room.replay is not None:
                    room.replay.mark_deadline_draw(engine.snapshot(0))
                room.visible_before_terminal = visible_before
                self._propose_outcome(room, engine.outcome, self.now_ms())
            return response
        if engine.is_in_prep_phase:
            if room.prep_due_steady_ms and steady >= room.prep_due_steady_ms:
                self._finalize_battle_prep(room)
            else:
                return self._error(response, _FEATURE)
        if steady >= room.action_due_steady_ms:
            self._resolve(room)
            return self._error(response, _INVALID)
        if message_id == 162:
            was_ready = not engine.pending_actor_ids()
            error = engine.set_auto(ticket.player_id, request.enabled)
            if error:
                return self._error(response, error)
            now_ms = self.now_ms()
            if request.enabled and not was_ready and not engine.pending_actor_ids():
                if now_ms >= room.action_window_start_ms:
                    self._resolve(room)
                else:
                    self._rearm_command_window(room, now_ms, steady)
            elif not request.enabled and was_ready and engine.pending_actor_ids():
                self._rearm_command_window(room, now_ms, steady)
            if not room.proposed_outcome:
                response.action_window_start_ms = room.action_window_start_ms
                response.action_deadline_ms = room.action_deadline_ms
        else:
            actor = engine.commanded_actor(ticket.player_id, request)
            if actor is None:
                return self._error(response, _INVALID)
            if not _active(actor):
                return self._error(response, _INACTIVE)
            error = 7004 if engine.is_action_locked(actor) else engine.validate(actor, request.action)
            if error:
                return self._error(response, error)
            command = self.protocol.message("BattleAction")
            command.CopyFrom(request.action)
            engine.pending[actor.actor_id] = command
            engine.trial_tracker.record_manual_action(ticket.player_id, engine.round_index)
            if not engine.pending_actor_ids():
                self._resolve(room)
        return response

    def _finalize_battle_prep(self, room: _Room) -> None:
        """结束论剑 V3 战前 15 秒明牌变阵：锁阵、启动第 1 回合计时、补录回放起点并向参战者/观众亮牌。"""
        if room.proposed_outcome or not room.engine.is_in_prep_phase:
            return
        room.prep_deadline_ms = 0
        room.prep_due_steady_ms = 0
        if not room.engine.finalize_prep_phase():
            return
        self._arm_round_timer(room)
        if room.original.record_replay and room.replay is None:
            fingerprint = self.tables.fingerprint if self.tables else ""
            room.replay = BattleReplayRecorder(self.protocol, room.original, fingerprint, room.engine.snapshot(0))
            self._populate_replay_actor_builds(room.replay, room.original, room.engine)
        for player, route in room.routing.items():
            start = self.protocol.message(
                "BattleStartS2C",
                battle_id=room.engine.battle_id,
                state=room.engine.snapshot(
                    room.action_deadline_ms, player,
                    action_window_start_ms=room.action_window_start_ms,
                ),
            )
            self._push_lobby(room, route, player, 143, start)
        for observer_id in tuple(room.observers):
            self._push_observer_state(room, observer_id)
        if room.spectate.targets():
            self._spectate_state(room)
        _LOG.info(
            "battle tactical prep finalized battle=%s action_deadline_ms=%s",
            room.engine.battle_id,
            room.action_deadline_ms,
        )

    @staticmethod
    def _populate_replay_actor_builds(replay: BattleReplayRecorder, original: Message, engine: TurnEngine) -> None:
        """为战报录制器冻结参战者脱敏公开构筑摘要（严禁含私密概率、冷却或背包）。"""
        pb_replay = getattr(replay, "_replay", None)
        if pb_replay is None or "actor_builds" not in pb_replay.DESCRIPTOR.fields_by_name:
            return
        for snap in original.players:
            actor = engine.actors.get(snap.player_id)
            fielded = next(
                (a.pet_id for a in engine.actors.values()
                 if a.actor_type == _PET and a.owner_player_id == snap.player_id),
                None,
            )
            # 种类与名字取入场快照：局内单位的 pet_table_id 是外观，没起名时 name 是本地化令牌，而客户端这一栏不解析令牌。
            pet = next((p for p in (*snap.pets, *snap.standby_pets) if p.pet_id == fielded), None)
            pet_table_id = (pet.combat_pet_table_id or pet.pet_table_id) if pet is not None else 0
            fid = 0 if engine.is_skill_clone_battle else int(getattr(snap, "formation_id", 0))
            if not is_valid_formation_id(fid):
                fid = 0
            summary = pb_replay.actor_builds.add(
                player_id=snap.player_id,
                name=snap.player_name,
                team_index=snap.team_index,
                class_id=snap.class_id,
                level=snap.level,
                formation_id=fid,
                wuxing_element=element_of_class(snap.class_id),
                season_seal_id=actor.equipment_effects.season_seal.seal_id if actor is not None else 0,
                active_pet_table_id=pet_table_id,
                active_pet_name=pet.pet_name if pet is not None else "",
                active_pet_element=element_of_pet(pet_table_id) if pet is not None else 0,
                used_free_preset=engine.uses_free_preset,
            )
            skills_src = actor.skill_table_ids if actor is not None else snap.skill_table_ids
            summary.skill_table_ids.extend(list(skills_src)[:12])
            if engine.tower_context is not None and snap.team_index == 0:
                summary.wuxing_sigil_ids.extend(engine.tower_context.active_sigil_ids)

    @staticmethod
    def _snapshot(room: _Room, viewer: int) -> Message:
        if room.proposed_outcome:
            return room.visible_before_terminal.get(viewer, room.visible_before_terminal[0])
        return room.engine.snapshot(
            room.action_deadline_ms, viewer,
            prep_deadline_ms=room.prep_deadline_ms,
            action_window_start_ms=room.action_window_start_ms,
        )

    def _arm_round_timer(self, room: _Room, playback_ms: int = 0) -> None:
        now_ms = self.now_ms()
        steady = self._steady_ms()
        manual_window_ms = BOSS_TRIAL_ACTION_TIMEOUT_MS if room.engine.is_boss_trial_battle else _ACTION_MS
        command_window_ms = manual_window_ms if room.engine.pending_actor_ids() else AUTO_COMMAND_WINDOW_MS
        room.action_window_start_ms = now_ms + playback_ms
        room.action_deadline_ms = room.action_window_start_ms + command_window_ms
        room.action_due_steady_ms = steady + playback_ms + command_window_ms

    def _rearm_command_window(self, room: _Room, now_ms: int | None = None, steady_ms: int | None = None) -> None:
        now = self.now_ms() if now_ms is None else now_ms
        steady = self._steady_ms() if steady_ms is None else steady_ms
        base_start_ms = max(now, room.action_window_start_ms)
        manual_window_ms = BOSS_TRIAL_ACTION_TIMEOUT_MS if room.engine.is_boss_trial_battle else _ACTION_MS
        command_window_ms = manual_window_ms if room.engine.pending_actor_ids() else AUTO_COMMAND_WINDOW_MS
        room.action_window_start_ms = base_start_ms
        room.action_deadline_ms = base_start_ms + command_window_ms
        room.action_due_steady_ms = steady + (room.action_deadline_ms - now)

    def _resolve(self, room: _Room) -> None:
        visible = self._terminal_visibility(room)
        turn = room.engine.resolve()
        if room.replay is not None:
            room.replay.add_round(turn)
        if room.engine.outcome:
            room.visible_before_terminal = visible
            room.final_turn = turn
            self._propose_outcome(room, room.engine.outcome, self.now_ms())
            return
        self._arm_round_timer(room, estimate_turn_playback_ms(turn))
        self._broadcast_turn(room, turn)
        self._maybe_request_pve_llm_advice(room)

    def _maybe_request_pve_llm_advice(self, room: _Room) -> None:
        director = self.pve_llm_director
        if director is None or not director.enabled:
            return
        if room.proposed_outcome or room.engine.outcome or not room.engine.pve:
            return
        if not director.should_trigger_on_round(room.engine.round_index):
            return
        summary = room.engine.build_monster_ai_tactical_summary()
        if summary is None:
            return

        def _apply(battle_id: int, directive: MonsterAiDirectorDirective) -> bool:
            target_room = self.rooms.get(battle_id)
            if target_room is None or target_room.proposed_outcome or target_room.engine.outcome:
                return False
            return target_room.engine.apply_monster_ai_director_directive(directive)

        director.request_advice(summary, _apply)

    @staticmethod
    def _terminal_visibility(room: _Room) -> dict[int, Message]:
        return {
            viewer: room.engine.snapshot(
                room.action_deadline_ms, viewer,
                prep_deadline_ms=room.prep_deadline_ms,
                action_window_start_ms=room.action_window_start_ms,
            )
            for viewer in (0, *room.routing)
        }

    def _broadcast_turn(self, room: _Room, original: Message) -> None:
        recipients = list(dict.fromkeys((*room.routing, *room.connections)))
        for player in recipients:
            viewer = player if player in room.routing else 0
            turn = self.protocol.message("TurnResultS2C")
            turn.CopyFrom(original)
            turn.state.CopyFrom(room.engine.snapshot(
                room.action_deadline_ms, viewer, action_window_start_ms=room.action_window_start_ms,
            ))
            self._emit(room, player, 139 if viewer else 158, turn)
        if room.spectate.targets():
            turn = type(original)()
            turn.CopyFrom(original)
            turn.state.CopyFrom(room.engine.snapshot(
                room.action_deadline_ms, action_window_start_ms=room.action_window_start_ms,
            ))
            self._spectate_frame(room, TURN, turn.round_index, turn)

    def _propose_outcome(self, room: _Room, outcome: int, now: int) -> None:
        steady = self._steady_ms()
        if not room.proposed_outcome:
            room.proposed_outcome = outcome
            room.outcome_finished_ms = now
            room.outcome_since_ms = steady
            room.action_window_start_ms = 0
            room.action_deadline_ms = 0
            room.prep_deadline_ms = 0
            room.prep_due_steady_ms = 0
            for state in room.visible_before_terminal.values():
                state.action_window_start_ms = 0
                state.action_deadline_ms = 0
                for actor in state.actors:
                    actor.ClearField("skill_block_reasons")
            try:
                result = self._result(room)
                payload = result.SerializeToString(deterministic=True)
                if len(payload) > _MAX_OUTCOME_PAYLOAD:
                    raise ValueError(f"battle result is {len(payload)} bytes, limit {_MAX_OUTCOME_PAYLOAD}")
            except Exception:  # 终局只算一次，不重算：这一局保持未知，到期由匹配服裁决；房间算滞留，告警会报
                room.outcome_exhausted = True
                self.event_counters.settlement_source_invalid += 1
                _LOG.exception("metric=battle_settlement_source_invalid battle_id=%s; terminal remains unknown",
                               room.engine.battle_id)
            else:
                room.outcome_payload = payload
                if room.replay is not None:
                    room.outcome_replay = room.replay.freeze(outcome, result.total_rounds, now)
                    room.replay = None
        age = steady - room.outcome_since_ms
        if age >= 6 * 3_600_000:
            room.outcome_exhausted = True
        room.outcome_retry_ms = steady + (5000 if age < 6 * 3_600_000 else 60_000)
        if self.on_outcome:
            self._publish(self.on_outcome, room.engine.battle_id, outcome)

    def _result(self, room: _Room) -> Message:
        engine = room.engine
        request = room.original
        rounds = engine.completed_rounds()
        event = self.protocol.message(
            "contracts.kafka.BattleResultEvent", battle_id=engine.battle_id, match_mode=request.match_mode,
            battle_config_id=request.battle_config_id, outcome=room.proposed_outcome,
            winner_team_index=int(room.proposed_outcome == 2), total_rounds=rounds,
            finished_at_ms=room.outcome_finished_ms, settlement_format_version=1,
        )
        if request.activity_context.kind:
            event.activity_context.CopyFrom(request.activity_context)
        if engine.is_ranked_battle and engine.ranked_context is not None:
            event.ranked_context.CopyFrom(engine.ranked_context)
        if engine.jianghu_duel_context is not None:
            event.jianghu_duel_context.CopyFrom(engine.jianghu_duel_context)
        teams: dict[int, list[int]] = {}
        for player in sorted(room.routing):
            actor = engine.actors[player]
            teams.setdefault(actor.team_index, []).append(player)
            player_won = (
                (actor.team_index == 0 and room.proposed_outcome == 1)
                or (actor.team_index == 1 and room.proposed_outcome == 2)
            )
            highlight_kind = engine.compute_highlight_kind(player, actor.team_index, player_won, actor.is_dead)
            ended_opponent_streak = 0
            if player_won:
                for other in engine.actors.values():
                    if (
                        other.actor_type == _PLAYER
                        and other.team_index != actor.team_index
                        and other.win_streak >= MIN_WIN_STREAK_HIGHLIGHT
                    ):
                        ended_opponent_streak = max(ended_opponent_streak, int(other.win_streak))
            settlement = event.settlements.add(
                battle_id=engine.battle_id, player_id=player, outcome=room.proposed_outcome,
                player_team_index=actor.team_index, health=actor.attributes.health, max_health=actor.max_health,
                mana=actor.attributes.mana, is_dead=actor.is_dead, fled=actor.fled, total_rounds=rounds,
                finished_at_ms=event.finished_at_ms, match_mode=request.match_mode,
                battle_config_id=request.battle_config_id,
                surrendered=(engine.surrendered_team is not None and actor.team_index == engine.surrendered_team),
                use_free_preset=engine.uses_free_preset,
                boss_trial_kind=engine.encounter.boss_trial_kind,
                battle_difficulty=engine.encounter.battle_difficulty,
                total_damage_dealt=engine.total_damage_dealt_by_player.get(player, 0),
                total_healing_done=engine.total_healing_done_by_player.get(player, 0),
                total_controls_landed=engine.total_controls_landed_by_player.get(player, 0),
                primary_focus_damage_dealt=engine.primary_focus_damage_by_player.get(player, 0),
                total_shield_granted=engine.total_shield_granted_by_player.get(player, 0),
                total_dispels_landed=engine.total_dispels_landed_by_player.get(player, 0),
                damage_taken=engine.damage_taken_by_player.get(player, 0),
                highlight_kind=highlight_kind,
                ended_opponent_streak=ended_opponent_streak,
                player_display_name=actor.name,
            )
            if not engine.pve:  # 只有对人战的负 / 平局奖励看这两项
                settlement.manual_action_rounds = len(engine.trial_tracker.manual_action_rounds.get(player, ()))
                settlement.effective_combat_contribution = player in engine.trial_tracker.effective_contribution_players
            if actor.HasField("equipment_effects") and actor.equipment_effects.HasField("season_seal"):
                settlement.final_season_seal_id = actor.equipment_effects.season_seal.seal_id
                seal_rt = engine.equipment_effects.find_season_seal_runtime(player)
                if seal_rt is not None:
                    settlement.season_seal_contribution_value = seal_rt.contribution_value
                    settlement.season_seal_trigger_count = seal_rt.trigger_count
                    settlement.season_seal_resonance_count = seal_rt.resonance_count
            if engine.is_ranked_battle and engine.ranked_context is not None:
                if player_won and rounds > 0:
                    best_revenge = None
                    best_revenge_name = ""
                    for enc in getattr(engine.ranked_context, "rivalry_encounters", ()):
                        if enc.player_id != player or not enc.revenge_target or not enc.opponent_id:
                            continue
                        opp = engine.actors.get(enc.opponent_id)
                        if opp is None or opp.actor_type != _PLAYER or opp.team_index == actor.team_index:
                            continue
                        if best_revenge is None or (enc.losses, enc.wins, -enc.opponent_id) > (
                            best_revenge.losses, best_revenge.wins, -best_revenge.opponent_id,
                        ):
                            best_revenge = enc
                            best_revenge_name = enc.opponent_name or opp.name
                    if best_revenge is not None:
                        settlement.revenged_rival = True
                        settlement.revenged_opponent_name = best_revenge_name
                        settlement.revenged_wins_after = best_revenge.wins + 1
                        settlement.revenged_losses_after = best_revenge.losses
                if not engine.uses_free_preset:
                    starter_pet_table_id = 0
                    opt = engine.prep_options_by_player.get(player)
                    if opt is not None and opt.selected_pet_id:
                        chosen = next((p for p in opt.available_pets if p.pet_id == opt.selected_pet_id), None)
                        if chosen is not None:
                            starter_pet_table_id = chosen.pet_table_id
                    if starter_pet_table_id == 0:
                        pet_actor = next(
                            (a for a in engine.actors.values() if a.actor_type == _PET and a.owner_player_id == player and a.pet_table_id),
                            None,
                        )
                        if pet_actor is not None:
                            starter_pet_table_id = pet_actor.pet_table_id
                    settlement.starter_pet_table_id = starter_pet_table_id
                    seen_skills: set[int] = set()
                    for sid in actor.skill_table_ids:
                        if sid and sid not in seen_skills:
                            seen_skills.add(sid)
                            settlement.core_skill_ids.append(sid)
                            if len(settlement.core_skill_ids) >= 4:
                                break
                    # 正式 1V1 打完带上对手，供结算页发「不服再战」切磋邀请（不计排位分）。
                    fighters = [other for other in engine.actors.values() if other.actor_type == _PLAYER]
                    if (engine.outcome and rounds > 0
                            and len(fighters) == 2 and fighters[0].team_index != fighters[1].team_index):
                        opponent = next(other for other in fighters if other.actor_id != player)
                        settlement.rematch_opponent_id = opponent.actor_id
                        settlement.rematch_opponent_name = opponent.name
            if (tower_echo := engine.build_tower_settlement_echo()) is not None:
                settlement.tower_settlement.CopyFrom(tower_echo)
            if engine.is_festival_beast_battle:
                settlement.festival_beast.CopyFrom(request.activity_context.festival_beast)
            if engine.is_ranked_battle and engine.ranked_context is not None:
                settlement.competitive_ranked = True
                settlement.season_id = engine.ranked_context.season_id
                settlement.ranked_rule_version = engine.ranked_context.rule_version
                settlement.participated = engine.trial_tracker.did_participate(player)
            if engine.jianghu_duel_context is not None:
                settlement.jianghu_duel.CopyFrom(engine.jianghu_duel_context)
            if (
                engine.tactical_puzzle_context is not None
                and "tactical_puzzle_context" in settlement.DESCRIPTOR.fields_by_name
            ):
                settlement.tactical_puzzle_context.CopyFrom(engine.tactical_puzzle_context)
            if actor.fled:
                event.fled_player_ids.append(player)
            if actor.is_dead:
                event.dead_player_ids.append(player)
            for item_id, count in engine.items_consumed.get(player, {}).items():
                settlement.items_consumed.add(item_table_id=item_id, count=count)
            settlement.captured_pet_table_ids.extend(engine.captured_pets.get(player, ()))
            for pet in engine.actors.values():
                if pet.actor_type == _PET and pet.owner_player_id == player and not pet.competitive_temporary:
                    settlement.pets.add(pet_id=pet.pet_id, health=pet.attributes.health, max_health=pet.max_health,
                                        mana=pet.attributes.mana, is_dead=pet.is_dead)
            # 瑞兽迎春、五行幻境和残局各有自己的结算，不发常规击杀与掉落。
            if (engine.pve and not engine.is_festival_beast_battle and not engine.is_tactical_puzzle_battle
                    and engine.tower_context is None
                    and engine.outcome == 1 and actor.team_index == 0 and _active(actor)):
                for monster_id in engine.defeated_monsters:
                    settlement.defeated_monsters.add(monster_config_id=monster_id, count=1)
                if self.tables:
                    self.tables.add_rewards(request, settlement, profile=room.reward_profile)
            if engine.trial_tracker.enabled:
                engine.trial_tracker.populate_settlement(settlement, player)
            event.participation_facts.add().CopyFrom(engine.trial_tracker.participation_fact(player))
        for side, players in sorted(teams.items()):
            event.teams.add(team_index=side, player_ids=players)
        return event

    def outcome_request(self, battle_id: int) -> Message | None:
        room = self.rooms.get(battle_id)
        if room is None or not room.outcome_payload:
            return None
        request = self.protocol.message(
            "match.CommitBattleOutcomeRequest", battle_id=battle_id,
            placement_operation_id=room.original.placement_operation_id,
            target_instance_id=self.instance_id, raw_result_payload=room.outcome_payload,
        )
        if room.outcome_replay is not None:
            request.replay.CopyFrom(room.outcome_replay)
        return request

    def pending_outcome_ids(self) -> tuple[int, ...]:
        return tuple(battle_id for battle_id, room in self.rooms.items() if room.outcome_payload)

    def decide_outcome(self, battle_id: int, *, committed: bool) -> bool:
        """Apply the terminal decision from the outcome authority once."""
        room = self.rooms.get(battle_id)
        if room is None or not room.proposed_outcome:
            return False
        room.action_window_start_ms = 0
        room.action_deadline_ms = 0
        if committed and room.final_turn is not None:
            self._broadcast_turn(room, room.final_turn)
        reason = 1 if committed and (room.final_turn is not None or room.engine.surrendered_team is not None) else 2
        end = self.protocol.message("SpectateEndS2C", battle_id=battle_id,
                                    outcome=room.proposed_outcome if committed else 0, reason=reason)
        self._spectate_frame(room, END, room.engine.round_index, end)
        for player, connection in tuple(room.connections.items()):
            if player in room.observers:
                self._emit(room, player, 166, end)
            self._publish(connection.close)
        room.connections.clear()
        for player in tuple(room.observers):
            self._drop_observer(room, player, notify=False)
        del self.rooms[battle_id]
        if self.on_rooms_changed:
            self._publish(self.on_rooms_changed, len(self.rooms))
        return True

    def enforce_minor_play_deadlines(self, now: int | None = None) -> int:
        """强制断开所有已达未成年人防沉迷直连截止时刻的玩家直连，同时保持战斗照常按超时推进。"""
        now_ms = self.now_ms() if now is None else int(now)
        closed_count = 0
        for room in tuple(self.rooms.values()):
            for player_id, limit in tuple(room.minor_play_limits.items()):
                if limit.ended or not minor_play_deadline_reached(limit.deadline_ms, now_ms):
                    continue
                limit.ended = True
                conn = room.connections.pop(player_id, None)
                closing = conn is not None and (conn.is_live is None or conn.is_live())
                if conn is not None:
                    self._publish(conn.close)
                if closing:
                    closed_count += 1
                _LOG.info(
                    "metric=battle_minor_play_deadline_reached battle_id=%d player_id=%d role=%s play_deadline_ms=%d direct_connection_closed=%d",
                    room.engine.battle_id,
                    player_id,
                    "participant" if player_id in room.routing else "observer",
                    limit.deadline_ms,
                    1 if closing else 0,
                )
        return closed_count

    def tick(self) -> None:
        if self._draining:
            return
        now = self.now_ms()
        steady = self._steady_ms()
        self._prune_creation_receipts(now)
        self._prune_observer_receipts(now)
        self.enforce_minor_play_deadlines(now)
        for room in tuple(self.rooms.values()):
            for player, observer in tuple(room.observers.items()):
                if 0 < observer.expires_ms <= steady:
                    if observer.was_connected:
                        self.event_counters.observer_seats_reclaimed_reconnect_timeout += 1
                        cause = "reconnect_timeout"
                    else:
                        self.event_counters.observer_seats_reclaimed_connect_timeout += 1
                        cause = "connect_timeout"
                    _LOG.info(
                        "metric=battle_observer_seat_reclaimed cause=%s battle_id=%s observer=%s",
                        cause, room.engine.battle_id, player,
                    )
                    self._drop_observer(room, player)
            if room.proposed_outcome:
                if steady - room.outcome_since_ms >= 30 * 3_600_000:
                    for connection in room.connections.values():
                        self._publish(connection.close)
                    room.connections.clear()
                    for player in tuple(room.observers):
                        self._drop_observer(room, player, notify=False)
                    del self.rooms[room.engine.battle_id]
                    if self.on_rooms_changed:
                        self._publish(self.on_rooms_changed, len(self.rooms))
                    _LOG.error("battle outcome still unconfirmed after replay window: %s", room.engine.battle_id)
                elif room.outcome_retry_ms <= steady:
                    self._propose_outcome(room, room.proposed_outcome, now)
            elif room.battle_due_steady_ms <= steady:
                room.prep_deadline_ms = 0
                room.prep_due_steady_ms = 0
                room.visible_before_terminal = self._terminal_visibility(room)
                if room.replay is not None:
                    room.replay.mark_deadline_draw(room.visible_before_terminal[0])
                self._propose_outcome(room, 3, now)
            elif room.engine.is_in_prep_phase:
                if room.prep_due_steady_ms and room.prep_due_steady_ms <= steady:
                    self._finalize_battle_prep(room)
            elif room.action_due_steady_ms <= steady:
                self._resolve(room)
            elif (self.on_confirm and room.confirm_retry_steady_ms
                  and room.confirm_retry_steady_ms <= steady):
                if now >= room.confirm_until_ms:
                    room.confirm_retry_steady_ms = 0
                else:
                    room.confirm_retry_steady_ms = steady + 10_000
                    for player, route in room.routing.items():
                        self._publish(self.on_confirm, route, player, room.engine.battle_id, room.deadline_ms)
        self.pump_spectate_keepalive()

    def pump_spectate_keepalive(self) -> None:
        steady, now = self._steady_ms(), self.now_ms()
        for room in tuple(self.rooms.values()):
            if room.spectate.due(steady, now, room.deadline_ms):
                self._spectate_state(room)

    def stop_spectate_keepalive(self) -> None:
        for room in self.rooms.values():
            room.spectate.last_frame_steady_ms = None

    def begin_shutdown(self) -> None:
        if self._draining:
            return
        self._draining = True
        self.admitting = False
        if self.pve_llm_director is not None:
            self.pve_llm_director.stop()
        for room in self.rooms.values():
            end = self.protocol.message("SpectateEndS2C", battle_id=room.engine.battle_id, reason=4)
            if not room.proposed_outcome:
                self._spectate_frame(room, END, room.engine.round_index, end)
            for player, connection in tuple(room.connections.items()):
                if player in room.observers and not room.proposed_outcome:
                    self._emit(room, player, 166, end)
                self._publish(connection.close)
            room.connections.clear()
            if not room.proposed_outcome:
                for player in tuple(room.observers):
                    self._drop_observer(room, player, notify=False)

    def close(self) -> None:
        self.begin_shutdown()

    @staticmethod
    def _outcome_stuck(room: _Room) -> bool:
        """判定房间是否处于 SQL 终局迟迟未决定的滞留状态（对齐 C++ OutcomeStuck）。"""
        return bool(room.proposed_outcome and room.outcome_exhausted)

    def collect_metrics_text(self) -> str:
        """导出与 C++ BattleRoomManager::CollectMetrics 同口径的 Prometheus 文本指标。"""
        stuck_rooms = sum(1 for room in self.rooms.values() if self._outcome_stuck(room))
        c = self.event_counters
        lines = [
            "# HELP battle_rooms Battle rooms on this node, including aborted rooms still waiting for a SQL outcome decision.",
            "# TYPE battle_rooms gauge",
            f"battle_rooms {len(self.rooms)}",
            "# HELP battle_sql_outcome_stuck_rooms Battle rooms on this node whose SQL outcome still has no decision after the fast replay span.",
            "# TYPE battle_sql_outcome_stuck_rooms gauge",
            f"battle_sql_outcome_stuck_rooms {stuck_rooms}",
            "# HELP battle_frames_dropped_no_direct_total Battle frames dropped because the player had no live direct connection.",
            "# TYPE battle_frames_dropped_no_direct_total counter",
            f"battle_frames_dropped_no_direct_total {c.frames_dropped_no_direct}",
            "# HELP battle_table_fingerprint_mismatches_total CreateBattle requests whose battle table fingerprint did not match this node.",
            "# TYPE battle_table_fingerprint_mismatches_total counter",
            f'battle_table_fingerprint_mismatches_total{{result="rejected"}} {c.fingerprint_rejected}',
            f'battle_table_fingerprint_mismatches_total{{result="continued"}} {c.fingerprint_continued}',
            "# HELP battle_observer_seats_reclaimed_total Observer seats reclaimed due to connect or reconnect timeout.",
            "# TYPE battle_observer_seats_reclaimed_total counter",
            f'battle_observer_seats_reclaimed_total{{cause="connect_timeout"}} {c.observer_seats_reclaimed_connect_timeout}',
            f'battle_observer_seats_reclaimed_total{{cause="reconnect_timeout"}} {c.observer_seats_reclaimed_reconnect_timeout}',
            "# HELP battle_spectate_frames_not_sent_total Spectate relay and broadcast frames not handed to the sink.",
            "# TYPE battle_spectate_frames_not_sent_total counter",
            f"battle_spectate_frames_not_sent_total {c.spectate_frames_not_sent}",
            "# HELP battle_settlement_source_failures_total Battle results that could not be frozen for submission; the terminal stays unknown.",
            "# TYPE battle_settlement_source_failures_total counter",
            f'battle_settlement_source_failures_total{{kind="invalid"}} {c.settlement_source_invalid}',
        ]
        if self.pve_llm_director is not None:
            lines.extend(self.pve_llm_director.collect_metrics_lines())
        return "\n".join(lines) + "\n"

    def _emit(self, room: _Room, player: int, message_id: int, message: Message) -> None:
        connection = room.connections.get(player)
        if connection is not None and (connection.is_live is None or connection.is_live()):
            BattleNode._publish(connection.emit, message_id, message)
            return
        self.event_counters.frames_dropped_no_direct += 1
        _LOG.info(
            "metric=battle_frame_dropped_no_direct battle_id=%s player_id=%s message_id=%s",
            room.engine.battle_id, player, message_id,
        )

    def _push_lobby(self, room: _Room, route: Message, player: int, message_id: int, message: Message) -> None:
        """参战者的大厅公告（落点分配、开战包）：有活直连就直发，没有才回落大厅。
        开战时离线托管的人没有大厅路由，不发；他重连进场后由场景推重连提示。"""
        connection = room.connections.get(player)
        if connection is not None and (connection.is_live is None or connection.is_live()):
            self._publish(connection.emit, message_id, message)
        elif self.on_lobby_push and route.gate_instance_id:
            self._publish(self.on_lobby_push, route, player, message_id, message)

    @staticmethod
    def _publish(callback: Callable, *args: object) -> None:
        try:
            callback(*args)
        except Exception:
            _LOG.exception("battle output callback failed")
