"""Original battle skill targeting, casting and automatic choices."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

from google.protobuf.message import Message

from .battle_effects import (
    SILENCE, STAT_TYPES, U64_MAX, effective_rank, landed_damage, landed_heal, rank_factor, scaled,
)
from .battle_tables import BattleSkill

if TYPE_CHECKING:
    from .battle import TurnEngine

ENEMY, ALLY, SELF = 1, 2, 3


def active(actor: Message) -> bool:
    return not actor.is_dead and not actor.fled


def health_ratio(actor: Message) -> float:
    return actor.attributes.health / actor.max_health if actor.max_health else 1.0


def mana_ratio(actor: Message) -> float:
    return actor.attributes.mana / actor.max_mana if actor.max_mana else 1.0


def mana_cost(actor: Message, skill: BattleSkill) -> int:
    if skill.class_id or skill.battle_model == 1:
        return max(1, scaled(actor.max_mana, skill.mana_percent, up=True)) if skill.mana_percent > 0 else 0
    return skill.mana_cost


def restored_mana(target: Message, skill: BattleSkill, rank: int, before: int) -> int:
    return min(max(0, target.max_mana - before), scaled(target.max_mana, skill.restore_mana_percent * rank_factor(rank), up=True))


def base_stat(actor: Message, kind: int) -> int:
    if kind == 10:
        return actor.physical_attack
    if kind == 11:
        return actor.defense
    return actor.attributes.speed if kind == 13 else 0


class BattleSkills:
    def __init__(self, engine: TurnEngine, rules: Mapping[int, BattleSkill], permissions: tuple[int, ...] | None):
        self.engine = engine
        self.rules = rules
        self.permissions = permissions

    def initialize(self, actor: Message, snapshot: Message, *, pet: bool = False) -> None:
        active_season_id = 0 if pet else int(getattr(snapshot, "active_season_id", 0))
        mask = 2 if pet else 1
        occupied_exclusive_groups: set[int] = set()
        for skill_id, stored_rank in sorted(snapshot.skill_ranks.items()):
            rule = self.rules.get(skill_id)
            if rule is None:
                continue
            if rule.battle_model == 1:
                if not pet and rule.season_id != 0 and (active_season_id == 0 or rule.season_id != active_season_id):
                    continue
                if (rule.caster_mask & mask) == 0 or actor.level < rule.unlock_level:
                    continue
                rank = effective_rank(stored_rank, actor.level, rule.unlock_level, rule.max_rank)
                if not rank:
                    continue
                if not pet and rule.exclusive_group != 0:
                    if rule.exclusive_group in occupied_exclusive_groups:
                        continue
                    occupied_exclusive_groups.add(rule.exclusive_group)
                actor.skill_ranks[skill_id] = rank
                continue
            if pet or not rule.class_id or rule.class_id != actor.class_id:
                continue
            rank = effective_rank(stored_rank, actor.level, rule.unlock_level, rule.max_rank)
            if rank:
                actor.skill_ranks[skill_id] = rank
        for skill_id in snapshot.skill_table_ids:
            rule = self.rules.get(skill_id)
            if rule is None or not rule.castable:
                continue
            if rule.battle_model == 1:
                if not pet and rule.season_id != 0 and (active_season_id == 0 or rule.season_id != active_season_id):
                    continue
                if (rule.caster_mask & mask) == 0 or actor.level < rule.unlock_level:
                    continue
                if skill_id not in actor.skill_ranks:
                    if skill_id in snapshot.skill_ranks or not effective_rank(1, actor.level, rule.unlock_level, rule.max_rank):
                        continue
                    if not pet and rule.exclusive_group != 0:
                        if rule.exclusive_group in occupied_exclusive_groups:
                            continue
                        occupied_exclusive_groups.add(rule.exclusive_group)
                    actor.skill_ranks[skill_id] = 1
                actor.skill_table_ids.append(skill_id)
                continue
            if not rule.class_id or (not pet and actor.skill_ranks.get(skill_id)):
                actor.skill_table_ids.append(skill_id)

    def validate(self, actor: Message, action: Message) -> int:
        skill_id = action.skill_table_id
        rule = self.rules.get(skill_id)
        if rule is None:
            return 1001
        if rule.battle_model == 1:
            if skill_id not in actor.skill_table_ids or not actor.skill_ranks.get(skill_id):
                return 1005
            return self.engine.configured.check_skill(actor, action, rule)
        if skill_id not in actor.skill_table_ids or rule.class_id and not actor.skill_ranks.get(skill_id):
            return 1005
        if getattr(self.engine, "is_skill_banned", lambda _sid: False)(skill_id):
            return 7028
        if not rule.castable:
            return 7004
        if getattr(self.engine, "ban_control_skills", False) and self.engine.is_control_skill(rule):
            return 7004
        error = self._validate_target(actor, rule, action.target_id)
        if error:
            return error
        if rule.class_id:
            if actor.skill_cooldown_rounds.get(skill_id, 0):
                return 7003
        else:
            for cooling, remaining in actor.skill_cooldown_rounds.items():
                other = self.rules.get(cooling)
                if remaining and other and not other.class_id and other.cooldown_group == rule.cooldown_group:
                    return 7003
        if self.engine.effects.has(actor, SILENCE):
            if self.permissions is None:
                return 1002
            for bit in rule.skill_types:
                if bit >= len(self.permissions) or self.permissions[bit] == 0:
                    return 1002
                if self.permissions[bit] != 1000:
                    return self.permissions[bit]
        cost = mana_cost(actor, rule)
        if getattr(self.engine, "is_skill_clone_single_skill_rapid_rhythm", False):
            cost //= 2
        return 7004 if cost > actor.attributes.mana else 0

    def _validate_target(self, actor: Message, rule: BattleSkill, target_id: int) -> int:
        target = self.engine.actors.get(target_id)
        if rule.class_id:
            if rule.target_team == SELF:
                return 0 if target_id in (0, actor.actor_id) else 7002
            if rule.target_team not in (ENEMY, ALLY):
                return 1002
            if not target_id:
                return 0
            if target is None:
                return 7001
            same_team = target.team_index == actor.team_index
            return 0 if same_team == (rule.target_team == ALLY) else 7002
        if (rule.target_modes or rule.requires_target) and not target_id:
            return 7001
        for mode in rule.target_modes or ((1,) if rule.requires_target else ()):
            if mode in (0, 2):
                return 0
            if mode == 1:
                return 0 if target is not None and active(target) else 7001
        return 0

    def _class_targets(self, actor: Message, rule: BattleSkill, primary: int) -> list[Message]:
        if rule.target_team == SELF:
            return [actor] if active(actor) else []
        want_ally = rule.target_team == ALLY
        targets = [other for other in self.engine.actors.values() if active(other)
                   and (other.team_index == actor.team_index) == want_ally]
        healing = rule.heal_multiplier > 0 or rule.heal_per_level > 0
        targets.sort(key=lambda other: (other.actor_id != primary, health_ratio(other) if healing else 0.0,
                                        other.formation_slot, other.actor_id))
        return targets[:max(1, rule.max_targets)]

    def execute(self, actor: Message, action: Message, turn: Message, group: int) -> None:
        skill_id = action.skill_table_id
        rule = self.rules.get(skill_id)
        if rule is not None and rule.battle_model == 1:
            self.engine.configured.execute_skill(actor, action, rule, turn, group)
            return
        if rule is None or self.validate(actor, action):
            if rule is None or not rule.class_id or rule.target_team == ENEMY:
                self.engine._attack_target(turn, group, actor, action.target_id)
            return
        if rule.class_id:
            targets = self._class_targets(actor, rule, action.target_id)
        elif 2 in rule.target_modes:
            targets = [other for other in self.engine.actors.values() if self.engine._enemy(actor, other)]
        else:
            target = self.engine.actors.get(action.target_id)
            if target is None or not active(target):
                target = self.engine._target(actor, 0)
            targets = [target] if target is not None else []
        if not targets:
            return
        rank = actor.skill_ranks.get(skill_id, 0)
        if rule.cooldown_rounds:
            stored_cd = rule.cooldown_rounds + bool(rule.class_id)
            if getattr(self.engine, "is_skill_clone_single_skill_rapid_rhythm", False):
                stored_cd = min(stored_cd, 2)
            actor.skill_cooldown_rounds[skill_id] = stored_cd
        self.engine._event(turn, group, 2, actor, targets[0], skill_table_id=skill_id)
        cost = mana_cost(actor, rule)
        if getattr(self.engine, "is_skill_clone_single_skill_rapid_rhythm", False):
            cost //= 2
        if cost:
            cost = min(cost, actor.attributes.mana)
            actor.attributes.mana -= cost
            self._mana_event(turn, group, 0, actor, actor, skill_id, -cost)
        base = self._base_damage(actor, rule) if not rule.class_id or rule.target_team == ENEMY else 0.0
        subject_max_targets = (
            (rule.pet_max_targets or rule.max_targets) if actor.actor_type == 3 else rule.max_targets
        )
        is_multi_target = (subject_max_targets > 1) or (not rule.class_id and 2 in rule.target_modes)
        explicit_primary = action.target_id != 0 and targets[0].actor_id == action.target_id
        primary_focus_bonus = (
            getattr(self.engine, "is_competitive_pvp_battle", False)
            and actor.actor_type == 1
            and subject_max_targets > 1
            and explicit_primary
            and len(targets) < subject_max_targets
        )
        for hit, target in enumerate(targets):
            if rule.class_id and not active(target):
                continue
            if base > 0:
                is_primary_target = (target.actor_id == targets[0].actor_id)
                self.engine._damage(
                    turn, group, actor, target, rule, skill_id=skill_id, hit_index=hit,
                    base=base, rank=rank,
                    is_multi_target=is_multi_target,
                    is_primary_target=is_primary_target,
                    is_primary_focus=(primary_focus_bonus and is_primary_target),
                )
            if target.is_dead:
                continue
            if rule.class_id:
                self._apply_support(turn, group, hit, actor, target, rule, skill_id, rank)
            percent = rule.buff_percent * rank_factor(rank) if rule.class_id else 0.0
            for buff_id in rule.effects:
                self.engine.effects.add(target, buff_id, actor.actor_id, turn, group, hit, percent=percent)

    @staticmethod
    def _base_damage(actor: Message, rule: BattleSkill) -> float:
        return rule.damage(min(U64_MAX, actor.level + actor.combat.skill_level_bonus))

    def _apply_support(self, turn: Message, group: int, hit: int, actor: Message, target: Message,
                       rule: BattleSkill, skill_id: int, rank: int) -> None:
        if rule.heal_multiplier > 0 or rule.heal_per_level > 0:
            raw_heal = self._heal_amount(actor, target, rule, rank)
            if getattr(self.engine, "active_leyline", 0) == 2:  # TOURNAMENT_LEYLINE_WOOD
                raw_heal *= 110.0 / 100.0
            support_bonus_pct = getattr(self.engine, "wuxing_support_bonus_pct", lambda _a: 0)(actor)
            if support_bonus_pct > 0:
                raw_heal *= (100.0 + support_bonus_pct) / 100.0
            if getattr(self.engine, "escalation_stacks", 0) > 0:
                raw_heal *= self.engine.escalation_support_pct / 100.0
            value = landed_heal(target, raw_heal)
            target.attributes.health += value
            self.engine._event(turn, group, 4, actor, target, skill_table_id=skill_id, hit_index=hit, value=value,
                               target_health_after=target.attributes.health, target_mana_after=target.attributes.mana)
        if rule.restore_mana_percent > 0:
            value = restored_mana(target, rule, rank, target.attributes.mana)
            target.attributes.mana += value
            self._mana_event(turn, group, hit, actor, target, skill_id, value)
        if rule.dispel_count:
            encounter = getattr(self.engine, "encounter", None)
            if encounter is not None:
                if actor.team_index != target.team_index:
                    encounter.try_dispel_boss_stance(actor, target, turn, group)
                else:
                    encounter.clear_sunder_on_ally_dispel(actor, target, turn, group)
            removed = self.engine.effects.dispel(target, rule.dispel_count, turn, group, hit)
            if removed:
                if hasattr(self.engine, "record_dispel_landed"):
                    self.engine.record_dispel_landed(actor.actor_id, removed)
                if encounter is not None:
                    encounter.on_boss_weekly_affix_dispel_triggered(actor.actor_id, turn, group)

    def _mana_event(self, turn: Message, group: int, hit: int, source: Message, target: Message,
                    skill_id: int, delta: int) -> None:
        delta = min(max(delta, -(1 << 63)), (1 << 63) - 1)
        self.engine._event(turn, group, 14, source, target, skill_table_id=skill_id, value=abs(delta),
                           hit_index=hit, target_health_after=target.attributes.health,
                           target_mana_after=target.attributes.mana, mana_delta=delta)

    def _heal_amount(self, actor: Message, target: Message, rule: BattleSkill, rank: int) -> float:
        bonus = 0.0
        for skill_id, passive_rank in sorted(actor.skill_ranks.items()):
            passive = self.rules.get(skill_id)
            if passive is not None and passive.passive_stat == "outgoingHeal":
                bonus += passive.passive_percent * rank_factor(passive_rank, 0.05)
        amount = (actor.magic_attack * rule.heal_multiplier + actor.level * rule.heal_per_level) * rank_factor(rank) * (1 + bonus)
        if rule.execute_heal_threshold > 0 and health_ratio(target) < rule.execute_heal_threshold:
            amount *= 1 + rule.execute_heal_bonus
        return amount

    def initiative(self, actor: Message, action: Message | None) -> int:
        if action is None or action.action_type != 2:
            return 0
        skill = self.rules.get(action.skill_table_id)
        if skill is None or not skill.class_id or not skill.initiative or self.engine.validate(actor, action):
            return 0
        return skill.initiative

    def auto_action(self, actor: Message) -> Message | None:
        engine = self.engine
        basic = self._basic_expectation(actor)
        best = None
        for skill_id in actor.skill_table_ids:
            if getattr(engine, "is_skill_banned", lambda _sid: False)(skill_id):
                continue
            rule = self.rules.get(skill_id)
            if rule is None or not rule.class_id:
                continue
            probe = engine.protocol.message("BattleAction", action_type=2, skill_table_id=skill_id)
            if engine.validate(actor, probe):
                continue
            rank, cost = actor.skill_ranks[skill_id], mana_cost(actor, rule)
            candidates = self._candidates(actor, rule, rank, cost, basic)
            for purpose, gain, target in candidates:
                if gain <= 0:
                    continue
                candidate = (purpose, -min(gain, U64_MAX), cost, rule.cooldown_rounds, skill_id, target)
                if best is None or candidate < best:
                    best = candidate
        return (engine.protocol.message("BattleAction", action_type=2, skill_table_id=best[4], target_id=best[5])
                if best is not None else None)

    def _candidates(self, actor: Message, rule: BattleSkill, rank: int, cost: int, basic: float):
        hostile = rule.target_team == ENEMY
        if not hostile:
            targets = self._class_targets(actor, rule, 0)
            if targets and health_ratio(targets[0]) <= 0.70:
                gain = sum(landed_heal(target, self._heal_amount(actor, target, rule, rank)) for target in targets)
                yield (0 if health_ratio(targets[0]) < 0.30 else 2), gain, 0
        if rule.target_team == SELF:
            primary = [actor]
        else:
            primary = [other for other in self.engine.actors.values() if active(other)
                       and (other.team_index != actor.team_index) == hostile]
        base = self._base_damage(actor, rule) if hostile else 0.0
        for candidate in primary:
            targets = self._class_targets(actor, rule, candidate.actor_id)
            if hostile:
                damage = min(U64_MAX, sum(landed_damage(target, self.engine._expected_damage(actor, target, rule, base) *
                                                        rank_factor(rank)) for target in targets))
                if damage > basic:
                    yield 5, damage, candidate.actor_id
            else:
                dispel = [min(rule.dispel_count, sum(self.engine.effects.is_debuff(buff) for buff in target.buffs))
                          for target in targets]
                if dispel and dispel[0]:
                    yield 1, sum(dispel), candidate.actor_id
                if any(mana_ratio(target) <= 0.30 for target in targets):
                    mana = sum(restored_mana(target, rule, rank, max(0, target.attributes.mana -
                                               (cost if target.actor_id == actor.actor_id else 0))) for target in targets)
                    yield 3, min(U64_MAX, mana) - cost, candidate.actor_id
            yield 4, self._stat_gain(rule, rank, targets), candidate.actor_id

    def _stat_gain(self, rule: BattleSkill, rank: int, targets: list[Message]) -> int:
        percent = rule.buff_percent * rank_factor(rank)
        if not percent or (percent > 0) == (rule.target_team == ENEMY):
            return 0
        effects = self.engine.effects
        gain = 0
        for target in targets:
            for buff_id in rule.effects:
                buff = effects.rules.get(buff_id)
                if buff is None or buff.buff_type not in STAT_TYPES or effects.immune(target, buff):
                    continue
                kind = buff.buff_type
                base = base_stat(target, kind)
                before = scaled(base, effects.multiplier(target, kind))
                after = scaled(base, effects.multiplier(target, kind, percent))
                if kind == 11 and percent > 0 and health_ratio(target) > 0.60:
                    continue
                if kind == 13 and not self._speed_flips(target, before, after):
                    continue
                gain += abs(after - before)
        return gain

    def _speed_flips(self, target: Message, before: int, after: int) -> bool:
        for other in self.engine.actors.values():
            if not self.engine._enemy(target, other):
                continue
            comparison = (self.engine._effective_stat(other, 13), -other.actor_id)
            if ((before, -target.actor_id) > comparison) != ((after, -target.actor_id) > comparison):
                return True
        return False

    def _basic_expectation(self, actor: Message) -> float:
        rule = BattleSkill(10, physical=True)
        targets = [other for other in self.engine.actors.values() if self.engine._enemy(actor, other)]
        factor = 1 + min(actor.combat.combo_rate / 100, 1.0) * 0.5
        total = sum(landed_damage(other, self.engine._expected_damage(actor, other, rule, 10) * factor) for other in targets)
        return min(total, U64_MAX) / len(targets) if targets else 0.0
