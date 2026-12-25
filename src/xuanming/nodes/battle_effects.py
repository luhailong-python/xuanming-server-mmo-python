"""Battle buff lifecycle and the shared numeric rules for class skills."""

from __future__ import annotations

from collections.abc import Mapping
from math import ceil, floor, isfinite
from typing import TYPE_CHECKING

from google.protobuf.message import Message

from .battle_tables import BattleBuff

if TYPE_CHECKING:
    from .battle import TurnEngine


U64_MAX = (1 << 64) - 1
STUN, SILENCE, FREEZE = 30, 31, 52
NEXT_BASIC_ATTACK = 36
CONTROL_TYPES = {STUN, SILENCE, FREEZE}
DEBUFF_TYPES = CONTROL_TYPES | {50, 51}
STAT_TYPES = {10, 11, 13}
_AILMENT_RESIST = {30: "resist_sleep", 31: "resist_forget", 50: "resist_poison", 52: "resist_freeze"}
_RATIO_SCALE = 1_000_000


def effective_rank(stored: int, level: int, unlock_level: int, max_rank: int) -> int:
    return min(stored, max_rank, 1 + (level - unlock_level) // 2) if level >= unlock_level else 0


def rank_factor(rank: int, growth: float = 0.02) -> float:
    return 1.0 + growth * max(0, rank - 1)


def scaled(value: int, ratio: float, *, up: bool = False) -> int:
    if ratio <= 0 or not isfinite(ratio):
        return 0
    maximum_ppm = U64_MAX // _RATIO_SCALE
    ppm = floor(min(maximum_ppm, ratio * _RATIO_SCALE) + 0.5)
    numerator = value * ppm + (_RATIO_SCALE - 1 if up else 0)
    return min(U64_MAX, numerator // _RATIO_SCALE)


def rounded_damage(amount: float) -> int:
    """伤害向上取整，非正数与非有限数算 0。这里不按当前气血封顶：先过护盾再封顶，残血不该让一记重击被小盾全吃。"""
    return min(U64_MAX, ceil(amount)) if amount > 0 and isfinite(amount) else 0


def landed_damage(target: Message, amount: float) -> int:
    return min(target.attributes.health, rounded_damage(amount * (0.5 if target.is_defending else 1)))


def landed_heal(target: Message, amount: float) -> int:
    if amount <= 0 or not isfinite(amount) or target.is_dead:
        return 0
    missing = max(0, target.max_health - target.attributes.health)
    return min(missing, int(amount))


class BattleEffects:
    def __init__(self, engine: TurnEngine, rules: Mapping[int, BattleBuff]):
        self.engine = engine
        self.rules = rules
        self._next_id = 1

    def sanitize(self) -> None:
        for actor in self.engine.actors.values():
            for entry in actor.buffs:
                self._next_id = max(self._next_id, entry.buff_id + 1)
            kept = []
            for entry in actor.buffs:
                rule = self.rules.get(entry.buff_table_id)
                if rule is None or rule.buff_type in CONTROL_TYPES or not (rule.infinite or rule.duration_rounds):
                    continue
                copy = type(entry)()
                copy.CopyFrom(entry)
                copy.ClearField("stat_percent")
                copy.ClearField("applied_round")
                if copy.caster_id not in self.engine.actors:
                    copy.caster_id = 0
                if not rule.infinite and (not copy.remain_rounds or copy.remain_rounds > rule.duration_rounds):
                    copy.remain_rounds = rule.duration_rounds
                kept.append(copy)
            actor.ClearField("buffs")
            actor.buffs.extend(kept)

    def has(self, actor: Message, *kinds: int) -> bool:
        return any(self.rules[entry.buff_table_id].buff_type in kinds
                   for entry in actor.buffs if entry.buff_table_id in self.rules)

    def multiplier(self, actor: Message, kind: int, extra: float = 0.0) -> float:
        rates = [extra, 0.0]
        rates.extend(entry.stat_percent for entry in actor.buffs if entry.buff_table_id in self.rules
                     and self.rules[entry.buff_table_id].buff_type == kind)
        return max(0.1, 1.0 + max(rates) + min(rates))

    def is_debuff(self, entry: Message) -> bool:
        rule = self.rules.get(entry.buff_table_id)
        if rule is None:
            return entry.stat_percent < 0
        if rule.battle_op:
            if "Debuff" in rule.tags:
                return True
            if "Buff" in rule.tags:
                return False
            if rule.battle_op in (7, 13):  # 持续伤害、控制
                return True
            if rule.battle_op in (6, 25):  # 属性修正、成长光环：耗蓝(9)与承伤(16)是升高才算减益
                return rule.ratio > 0 if rule.modifier_stat in (9, 16) else rule.ratio < 0
            return False
        return entry.stat_percent < 0 or rule.buff_type in DEBUFF_TYPES or "Debuff" in rule.tags

    def is_listener(self, entry: Message) -> bool:
        """配置化被动 / 触发技能开场挂上的监听条目：驱散与死亡都不摘。"""
        skill = self.engine.skills.rules.get(entry.source_skill_id)
        return (skill is not None and skill.battle_model == 1 and skill.ability_kind in (2, 3)
                and entry.buff_table_id in skill.init_effects)

    def immune(self, actor: Message, incoming: BattleBuff) -> bool:
        return any(incoming.tags & self.rules[entry.buff_table_id].immune_tags
                   for entry in actor.buffs if entry.buff_table_id in self.rules)

    def _resisted(self, actor: Message, rule: BattleBuff, caster_id: int) -> bool:
        caster = self.engine.actors.get(caster_id)
        specific = _AILMENT_RESIST.get(rule.buff_type)
        if specific is None or caster is None or actor.team_index == caster.team_index:
            return False
        total = min(U64_MAX, getattr(actor.combat, specific) + actor.combat.resist_all_ailment)
        if rule.buff_type in CONTROL_TYPES:
            if getattr(self.engine, "active_leyline", 0) == 3:  # TOURNAMENT_LEYLINE_WATER
                total = min(U64_MAX, total + 8)
            wuxing_resist = getattr(self.engine, "wuxing_control_resist_pct", lambda _a: 0)(actor)
            if wuxing_resist > 0:
                total = min(U64_MAX, total + wuxing_resist)
        return self.engine.rng.percent(max(0, total - caster.combat.ignore_ailment_resist))

    def next_buff_id(self) -> int:
        buff_id = self._next_id & U64_MAX
        self._next_id += 1
        return buff_id

    def _remove(self, target: Message, index: int, turn: Message, group: int, hit: int) -> None:
        entry = target.buffs[index]
        rule = self.rules.get(entry.buff_table_id)
        if rule is not None and rule.battle_op == 18:  # 临时气血：先把加上去的上限退回
            target.max_health = max(1, target.max_health - entry.secondary_value)
            target.attributes.health = min(target.max_health, target.attributes.health)
            turn.events.add(event_type=18, source_id=entry.caster_id, target_id=target.actor_id, group_id=group,
                            target_max_health_after=target.max_health,
                            target_health_after=target.attributes.health)
        turn.events.add(event_type=6, source_id=entry.caster_id, target_id=target.actor_id,
                        buff_table_id=entry.buff_table_id, buff_instance_id=entry.buff_id,
                        group_id=group, hit_index=hit)
        del target.buffs[index]
        if rule is not None and rule.battle_op == 27:
            configured = getattr(self.engine, "configured", None)
            if configured is not None:
                configured.sync_charging_skill_id(target)

    def dispel(self, target: Message, count: int, turn: Message, group: int, hit: int) -> int:
        index = 0
        removed = 0
        while index < len(target.buffs) and count:
            if not self.is_listener(target.buffs[index]) and self.is_debuff(target.buffs[index]):
                self._remove(target, index, turn, group, hit)
                count -= 1
                removed += 1
            else:
                index += 1
        return removed

    def _index(self, target: Message, buff_id: int) -> int | None:
        return next((index for index, entry in enumerate(target.buffs) if entry.buff_id == buff_id), None)

    def add(self, target: Message, table_id: int, caster_id: int, turn: Message, group: int, hit: int,
            *, percent: float = 0.0, depth: int = 0) -> None:
        rule = self.rules.get(table_id)
        if rule is None or depth > 8 or target.is_dead:
            return
        engine = self.engine
        caster = engine.actors.get(caster_id)
        hard_control = caster is not None and engine._is_hard_control_buff(table_id)
        extend_control = hard_control and engine.has_extend_control_boon(caster, target)
        if self.immune(target, rule):
            if extend_control:
                engine.mark_vulnerable_by_failed_control(target)
            return
        # 被动与子效果带出的控制不经过选技能，禁控要在施加时再判；被禁控拦下的不算控制尝试。
        banned = hard_control and caster.team_index != target.team_index and engine.is_control_banned_for_actor(caster)
        if banned or self._resisted(target, rule, caster_id):
            if extend_control and not banned:
                engine.mark_vulnerable_by_failed_control(target)
            turn.events.add(event_type=15, source_id=caster_id, target_id=target.actor_id,
                            buff_table_id=table_id, group_id=group, hit_index=hit)
            return
        removed_by_tag = 0
        if rule.dispel_tags:
            for index in range(len(target.buffs) - 1, -1, -1):
                existing_rule = self.rules.get(target.buffs[index].buff_table_id)
                if (existing_rule is not None and rule.dispel_tags & existing_rule.tags
                        and not self.is_listener(target.buffs[index])):
                    self._remove(target, index, turn, group, hit)
                    removed_by_tag += 1
        if removed_by_tag:
            engine.record_dispel_landed(caster_id, removed_by_tag)
        if caster is not None:
            hostile = caster.team_index != target.team_index
            if rule.buff_type == 35 and hostile:
                engine.encounter.try_dispel_boss_stance(caster, target, turn, group)
            if removed_by_tag or (hard_control and hostile):  # 真摘掉了东西、真控住了敌人才算贡献，挂增益不算
                engine.trial_tracker.record_effective_contribution(caster)
        if rule.buff_type == 35:
            return
        for entry in target.buffs:
            if entry.buff_table_id != table_id or not (rule.no_caster or entry.caster_id == caster_id):
                continue
            if entry.layer < rule.max_layer:
                entry.layer += 1
            if entry.remain_rounds and rule.duration_rounds:
                entry.remain_rounds = rule.duration_rounds
            if abs(percent) > abs(entry.stat_percent):
                entry.stat_percent = percent
            if percent or rule.buff_type == NEXT_BASIC_ATTACK:
                entry.applied_round = engine.round_index
            turn.events.add(event_type=5, source_id=caster_id, target_id=target.actor_id, value=entry.layer,
                            buff_table_id=table_id, group_id=group, hit_index=hit)
            return
        buff_id = self._next_id & U64_MAX
        self._next_id += 1
        remain = 0 if rule.infinite else max(1, rule.duration_rounds)
        if extend_control and remain and rule.duration_rounds:
            remain += 1
        entry = target.buffs.add(buff_id=buff_id, buff_table_id=table_id, caster_id=caster_id, layer=1,
                                 remain_rounds=remain)
        entry.stat_percent = percent
        if percent or rule.buff_type == NEXT_BASIC_ATTACK:  # 留满下一回合，不在挂上的当轮末就到期
            entry.applied_round = engine.round_index
        turn.events.add(event_type=5, source_id=caster_id, target_id=target.actor_id, value=1,
                        buff_table_id=table_id, group_id=group, hit_index=hit)
        if rule.buff_type != NEXT_BASIC_ATTACK:  # 这类的子效果留到下一次普攻命中时才挂
            for child in rule.sub_buffs:
                if self._index(target, buff_id) is None:  # 已被前一个子效果驱散
                    break
                self.add(target, child, caster_id, turn, group, hit, depth=depth + 1)
        if not rule.infinite and not rule.duration_rounds:
            index = self._index(target, buff_id)
            if index is not None:
                self._remove(target, index, turn, group, hit)

    def trigger_next_basic_attack(
        self, attacker: Message, target: Message, damage: float, turn: Message, group: int,
    ) -> float:
        """「下一次普攻」类增益在普攻首段生效：加上附伤、挂出子效果并消耗，返回加成后的伤害。"""
        pending = [
            entry.buff_id for entry in attacker.buffs
            if (rule := self.rules.get(entry.buff_table_id)) is not None and rule.buff_type == NEXT_BASIC_ATTACK
        ]
        for buff_id in pending:
            index = self._index(attacker, buff_id)
            if index is None:  # 已被前一条的子效果驱散
                continue
            entry = attacker.buffs[index]
            caster_id, rule = entry.caster_id, self.rules[entry.buff_table_id]
            if isfinite(rule.bonus_damage) and rule.bonus_damage > 0:
                damage += rule.bonus_damage
            for child in rule.sub_buffs:
                self.add(attacker, child, caster_id, turn, group, 0, depth=1)
            for child in rule.target_sub_buffs:
                self.add(target, child, caster_id, turn, group, 0, depth=1)
            index = self._index(attacker, buff_id)
            if index is not None:
                self._remove(attacker, index, turn, group, 0)
        return damage

    def tick(self, actor: Message, turn: Message, group: int) -> None:
        for buff_id in [entry.buff_id for entry in actor.buffs]:
            index = self._index(actor, buff_id)
            if index is None:
                continue
            entry = actor.buffs[index]
            rule = self.rules.get(entry.buff_table_id)
            if rule is None or rule.battle_op:  # 配置化条目由 ConfiguredAbilitiesController.tick_buffs 结算
                continue
            if rule.interval_rounds:
                elapsed = (max(1, rule.duration_rounds - entry.remain_rounds + 1) if entry.remain_rounds
                           else self.engine.round_index)
                ticks, remainder = divmod(elapsed, rule.interval_rounds)
                if not remainder and (not rule.interval_count or ticks <= rule.interval_count):
                    self._tick_effect(actor, entry, rule, turn, group)
            if actor.is_dead:
                return
            index = self._index(actor, buff_id)  # 跳伤会打醒昏睡、触发监听，条目位置可能变了
            if index is None:
                continue
            entry = actor.buffs[index]
            if entry.remain_rounds and entry.applied_round != self.engine.round_index:
                if entry.remain_rounds == 1:
                    self._remove(actor, index, turn, group, 0)
                else:
                    entry.remain_rounds -= 1

    def _tick_effect(self, target: Message, entry: Message, rule: BattleBuff, turn: Message, group: int) -> None:
        """旧式周期状态跳一次（对照 `ApplyBuffIntervalEffect`）；目标带配置化条目时转走配置化结算。"""
        if rule.buff_type in (40, 42) and rule.health_regeneration is not None:
            self._tick_heal(target, entry, rule, turn, group)
        elif rule.buff_type in (50, 51) and rule.interval_damage is not None:
            self._tick_damage(target, entry, rule, turn, group)

    def _tick_heal(self, target: Message, entry: Message, rule: BattleBuff, turn: Message, group: int) -> None:
        from .battle_dropin_effects import EffectContext  # 该模块引用本模块，只能在函数内引入

        engine = self.engine
        caster = engine.actors.get(entry.caster_id)
        amount = rule.health_regeneration(target.level, (target.max_health - target.attributes.health) & U64_MAX)
        if engine.configured.has_configured_buffs(target):  # 与直接治疗同一套受疗加成、战报与贡献
            engine.configured.resolve_heal(
                target if caster is None else caster, target, amount,
                EffectContext(skill_id=entry.source_skill_id), turn, group,
            )
            return
        healed = engine.configured._apply_heal(target, amount)
        if not healed:
            return
        if caster is not None:
            engine.trial_tracker.record_monster_heal(caster, target, healed)
            engine.trial_tracker.record_effective_contribution(caster)
        self._tick_event(target, entry, healed, 0, turn, group)

    def _tick_damage(self, target: Message, entry: Message, rule: BattleBuff, turn: Message, group: int) -> None:
        from .battle_dropin_effects import (  # 该模块引用本模块，只能在函数内引入
            BOSS_AFFIX_WATER, BOSS_AFFIX_WATER_CHARGE_OR_PERIODIC_DAMAGE_BONUS_PCT, BUFF_TYPE_INVINCIBILITY,
            BattleDamageOrigin, BattleStateKind, EffectContext,
        )

        engine = self.engine
        caster = engine.actors.get(entry.caster_id)
        source = target if caster is None else caster
        damage = rule.interval_damage * max(1, entry.layer)
        if engine.configured.has_configured_buffs(target):
            state = BattleStateKind.POISON if rule.buff_type == 50 else BattleStateKind.BURN
            engine._resolve_damage(
                turn, group, source, target, damage, 0,
                EffectContext(origin=BattleDamageOrigin.PERIODIC, periodic_state=state),
            )
            return
        if (
            engine.encounter.boss_weekly_affix_id == BOSS_AFFIX_WATER
            and caster is not None and caster.team_index == 0 and target.team_index == 1
        ):
            damage *= (100 + BOSS_AFFIX_WATER_CHARGE_OR_PERIODIC_DAMAGE_BONUS_PCT) / 100
        if self.has(target, BUFF_TYPE_INVINCIBILITY):
            damage = 0
        if target.is_defending:
            damage *= 0.5
        if engine.escalation_stacks > 0:
            damage *= engine.escalation_damage_pct / 100
        capacity_before = engine.shield_totals_of(target)[1]
        remaining, absorbed = engine._absorb_opening_shield(target.actor_id, rounded_damage(damage))
        broken_capacity = capacity_before - engine.shield_totals_of(target)[1]
        dealt = min(target.attributes.health, remaining)
        target.attributes.health -= dealt
        if dealt or absorbed:
            if caster is not None:
                engine.trial_tracker.record_effective_contribution(caster)
            self._tick_event(target, entry, dealt, absorbed, turn, group)
        engine._death(turn, group, target, entry.caster_id)
        engine.trigger_clutch_shield(target)
        engine.apply_shield_shatter_blast(source, target, broken_capacity, turn, group)
        if target.team_index == 1:
            engine._apply_wuxing_periodic_spread(entry.caster_id, target, dealt, turn, group)

    @staticmethod
    def _tick_event(target: Message, entry: Message, value: int, absorbed: int, turn: Message, group: int) -> None:
        turn.events.add(event_type=7, source_id=entry.caster_id, target_id=target.actor_id,
                        buff_table_id=entry.buff_table_id, value=value, absorbed=absorbed, group_id=group,
                        target_health_after=target.attributes.health, target_mana_after=target.attributes.mana)
