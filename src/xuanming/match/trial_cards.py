"""五行试炼志 V3：好友约战帖（570..572）与试炼誓约目录辅助（对齐 Go trial_challenge_card.go / catalog.go）。

职责：
- 根据 Dungeon 与 TrialJournalEntry 配表映射常驻首领试炼上下文（journal_entry_id / trial_rule_version）与誓约支持判定；
- CreateTrialChallengeCard (570)：核验本人有效通关的试炼志 PVE 战报，幂等复用未过期约战帖，每人最多 10 张 FIFO 淘汰，
  14 天有效期，并与录像 ref_count 联动钉住/释放回放正文；约战帖存在匹配库里（``rows.py``）；
- GetTrialChallengeCard (571)：凭未过期 card_id 只读查询约战帖详情；
- GetSharedTrialReplay (572)：仅凭有效未过期 card_id 受控开放试炼回放播放，不破坏既有 GetBattleReport 隐私边界。
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass

from google.protobuf.message import Message

from ..protocol import Protocol
from .errors import ERR_MATCH_BATTLE_REPORT_NOT_FOUND, ERR_MATCH_INTERNAL, MatchBusinessError, set_tip
from .model import (
    MODE_POLARITY_5V5,
    MODE_PVE_SOLO,
    MODE_PVE_TEAM,
    OUTCOME_DECISION_COMPLETE,
    CallerIdentity,
    is_permanent_boss_trial_kind,
)
from .ranked import _default_config_tables
from .rows import MatchTx, TrialChallengeCardRow
from .store import MatchStore

logger = logging.getLogger(__name__)

MAX_TRIAL_CHALLENGE_CARDS_PER_PLAYER = 10
TRIAL_CHALLENGE_CARD_TTL_MS = 14 * 24 * 60 * 60 * 1000

_OUTCOME_SIDE_A_WIN = 1
_OUTCOME_SIDE_B_WIN = 2

_BOSS_TRIAL_VARIANTS: dict[int, tuple[int, str]] = {
    1: (1, "rejuvenation"),
    2: (1, "bulwark"),
    3: (1, "barrier"),
    4: (1, "venom"),
    5: (2, "rescue"),
    6: (3, "polarity_5v5"),
    8: (1, "dual_guard"),
    12: (1, "wild_wind"),
    13: (1, "wild_bell"),
    14: (1, "wild_tide"),
}


@dataclass(frozen=True, slots=True)
class TrialCatalogEntry:
    """单个 Dungeon 对应的试炼志条目与规则版本。"""

    journal_entry_id: int
    trial_rule_version: int
    season_id: int
    boss_trial_kind: int


def _resolve_active_season_id(tables, now_ms: int | None = None) -> int:
    """按 SeasonRule 无限循环排期解析指定时刻的活跃赛季 ID（缺表或无活跃赛季返回 0）。"""
    if tables is None or "SeasonRule" not in tables.tables:
        return 0
    from ..nodes.scene_season import find_active_season_rule

    stamp = int(now_ms) if now_ms is not None else int(time.time() * 1000)
    rule = find_active_season_rule(tables, stamp)
    return int(getattr(rule, "id", 0)) if rule is not None else 0


def lookup_trial_catalog_entry(
    config_id: int,
    tables=None,
    *,
    active_season_id: int | None = None,
    now_ms: int | None = None,
) -> TrialCatalogEntry | None:
    """按 Dungeon.id 与活跃赛季查对应的 TrialJournalEntry（对齐 Go catalog.TrialContextForAt）。"""
    source = tables if tables is not None else _default_config_tables()
    if source is None or "Dungeon" not in source.tables or "TrialJournalEntry" not in source.tables:
        return None
    d_row = source["Dungeon"].get(int(config_id))
    if d_row is None:
        return None
    kind = int(getattr(d_row, "boss_trial_kind", 0))
    variant = _BOSS_TRIAL_VARIANTS.get(kind)
    if variant is None:
        return None
    source_kind, variant_key = variant
    difficulty = int(getattr(d_row, "difficulty", 0))
    resolved_season_id: int | None = int(active_season_id) if active_season_id is not None else None
    seasonal_matches: dict[int, TrialCatalogEntry] = {}
    for entry in source["TrialJournalEntry"].rows():
        if not getattr(entry, "enabled", True):
            continue
        if (
            int(getattr(entry, "source_kind", 0)) == source_kind
            and int(getattr(entry, "difficulty", 0)) == difficulty
            and str(getattr(entry, "variant_key", "")) == variant_key
        ):
            entry_season = int(getattr(entry, "season_id", 0))
            cat = TrialCatalogEntry(
                journal_entry_id=int(getattr(entry, "id", 0)),
                trial_rule_version=int(getattr(entry, "rule_version", 1)) or 1,
                season_id=entry_season,
                boss_trial_kind=kind,
            )
            if entry_season == 0:
                return cat
            seasonal_matches.setdefault(entry_season, cat)
    if not seasonal_matches:
        return None
    if resolved_season_id is None:
        resolved_season_id = _resolve_active_season_id(source, now_ms)
    if resolved_season_id > 0:
        return seasonal_matches.get(resolved_season_id)
    return None


def lookup_ranked_trial_catalog_entry(season_id: int, tables=None) -> TrialCatalogEntry | None:
    """按正式自养竞技赛季 ID 查卷三对应正式竞技条目（source_kind=4）。"""
    if int(season_id) <= 0:
        return None
    source = tables if tables is not None else _default_config_tables()
    if source is None or "TrialJournalEntry" not in source.tables:
        return None
    for entry in source["TrialJournalEntry"].rows():
        if not getattr(entry, "enabled", True):
            continue
        if int(getattr(entry, "source_kind", 0)) == 4 and int(getattr(entry, "season_id", 0)) == int(season_id):
            return TrialCatalogEntry(
                journal_entry_id=int(getattr(entry, "id", 0)),
                trial_rule_version=int(getattr(entry, "rule_version", 1)) or 1,
                season_id=int(season_id),
                boss_trial_kind=0,
            )
    return None


def supports_trial_vows(config_id: int, tables=None) -> bool:
    """报告该副本模板是否支持挂载试炼誓约（仅常驻卷一/卷二/卷四首领试炼，且非赛季限时项）。"""
    entry = lookup_trial_catalog_entry(config_id, tables=tables)
    if entry is None:
        return False
    return (
        entry.journal_entry_id > 0
        and entry.season_id == 0
        and is_permanent_boss_trial_kind(entry.boss_trial_kind)
    )


def build_trial_battle_context(
    protocol: Protocol,
    mode: int,
    config_id: int,
    *,
    vow_mask: int = 0,
    has_activity_context: bool = False,
    ranked_season_id: int = 0,
    active_season_id: int | None = None,
    now_ms: int | None = None,
    tables=None,
) -> Message | None:
    """为试炼志常驻首领、卷三季游（含护卫救援/物法易势/正式天梯）构造 TrialBattleContext。"""
    if has_activity_context:
        return None
    if int(ranked_season_id) > 0:
        entry = lookup_ranked_trial_catalog_entry(int(ranked_season_id), tables=tables)
        if entry is None or entry.journal_entry_id <= 0:
            return None
        return protocol.message(
            "TrialBattleContext",
            journal_entry_id=entry.journal_entry_id,
            trial_rule_version=entry.trial_rule_version,
            season_id=entry.season_id,
            challenge_vow_mask=0,
        )
    if mode not in (MODE_PVE_SOLO, MODE_PVE_TEAM, MODE_POLARITY_5V5):
        return None
    entry = lookup_trial_catalog_entry(
        config_id,
        tables=tables,
        active_season_id=active_season_id,
        now_ms=now_ms,
    )
    if entry is None or entry.journal_entry_id <= 0:
        if vow_mask and mode in (MODE_PVE_SOLO, MODE_PVE_TEAM):
            return protocol.message("TrialBattleContext", challenge_vow_mask=int(vow_mask))
        return None
    return protocol.message(
        "TrialBattleContext",
        journal_entry_id=entry.journal_entry_id,
        trial_rule_version=entry.trial_rule_version,
        season_id=entry.season_id,
        challenge_vow_mask=int(vow_mask) if entry.season_id == 0 else 0,
    )


def _is_trial_victory_for_player(event: Message, settlement: Message | None) -> bool:
    if event is None or settlement is None or bool(settlement.fled) or int(event.total_rounds) == 0:
        return False
    outcome = int(event.outcome)
    team_index = int(settlement.player_team_index)
    return (outcome == _OUTCOME_SIDE_A_WIN and team_index == 0) or (
        outcome == _OUTCOME_SIDE_B_WIN and team_index == 1
    )


def trial_card_eligible(event: Message, settlement: Message | None) -> bool:
    """这名成员能不能凭这一局签发约战帖：PVE 单人或组队、他是没逃跑的胜方、带试炼志条目。

    签发核验与终局原件的保留期清空共用这一组条件：可签发的局原件不清，最佳誓约纪录可以是很久以前的一局。
    """
    return (
        int(event.match_mode) in (MODE_PVE_SOLO, MODE_PVE_TEAM)
        and _is_trial_victory_for_player(event, settlement)
        and int(settlement.trial_facts.journal_entry_id) != 0
    )


class TrialChallengeCardManager:
    """五行试炼志 V3 好友约战帖与受控录像分享管理器（570..572）。"""

    def __init__(self, protocol: Protocol, store: MatchStore) -> None:
        self.protocol = protocol
        self.store = store

    async def create_card(self, caller: CallerIdentity, request: Message) -> Message:
        """570 CreateTrialChallengeCard：将本人有效通关的试炼志 PVE 战报签发为可分享约战帖。"""
        resp = self.protocol.message("match.CreateTrialChallengeCardResponse")
        battle_id = int(request.battle_id)
        try:
            # 只认本人参战列表里的局，防止拿别人的对局来签
            summaries = await self.store.list_battle_reports(caller.player_id)
            if not any(int(s.battle_id) == battle_id for s in summaries):
                return set_tip(resp, ERR_MATCH_BATTLE_REPORT_NOT_FOUND)
            draft = await self._draft_card(caller.player_id, battle_id)
            card_id = await self.store.next_id()  # 事务外发号；复用已有约战帖时这个号就不用了
            view = await self.store.run_row_tx(lambda tx: self._issue(tx, caller, battle_id, card_id, draft))
        except MatchBusinessError as exc:
            return set_tip(resp, exc.code)
        except Exception:
            logger.error(
                "trial card create failed player=%d battle_id=%d", caller.player_id, battle_id, exc_info=True
            )
            return set_tip(resp, ERR_MATCH_INTERNAL)
        resp.card.CopyFrom(view)
        return resp

    async def _draft_card(self, player_id: int, battle_id: int) -> Message | None:
        """按终局原件与建房原件拼出约战帖内容；不是本人有效通关的试炼局返回空。"""
        decision, raw_completion = await self.store.get_battle_completion(battle_id)
        formation = await self.store.get_formation(battle_id)
        if decision != OUTCOME_DECISION_COMPLETE or not raw_completion or formation is None:
            return None
        event = self.protocol.parse("contracts.kafka.BattleResultEvent", raw_completion)
        settlement = next((s for s in event.settlements if int(s.player_id) == player_id), None)
        if not trial_card_eligible(event, settlement):
            return None
        original = self.protocol.parse("CreateBattleRequest", bytes(formation.create_request))
        facts = settlement.trial_facts
        return self.protocol.message(
            "match.TrialChallengeCardView",
            owner_player_id=player_id,
            owner_name=next((p.player_name for p in original.players if int(p.player_id) == player_id), ""),
            battle_id=battle_id,
            journal_entry_id=facts.journal_entry_id,
            trial_rule_version=facts.trial_rule_version,
            vow_mask=facts.challenge_vow_mask,
            total_rounds=event.total_rounds,
            party_size=facts.initial_human_count,
            pet_table_id=facts.used_pet_table_id,
            artifact_effect_ids=sorted(facts.used_artifact_effect_ids),
            season_seal_id=facts.used_season_seal_id,
        )

    async def _issue(
        self, tx: MatchTx, caller: CallerIdentity, battle_id: int, card_id: int, view: Message | None
    ) -> Message:
        """同一局已有没过期的约战帖就复用；否则淘汰过期与超出上限的旧帖、签一张新的。"""
        await tx.check_owner(caller.player_id, caller.account, caller.owner_revision)
        now_ms = await tx.now_ms()
        cards = await tx.select(
            TrialChallengeCardRow, order=("created_ms", "card_id"), lock=True, owner_player_id=caller.player_id
        )
        live = [card for card in cards if card.expires_ms > now_ms]
        for card in live:
            if card.battle_id == battle_id:
                return self.protocol.parse("match.TrialChallengeCardView", card.card_view)
        if view is None:
            raise MatchBusinessError(ERR_MATCH_BATTLE_REPORT_NOT_FOUND)
        keep = live[max(0, len(live) - MAX_TRIAL_CHALLENGE_CARDS_PER_PLAYER + 1):]
        evicted = [card for card in cards if card not in keep]
        await tx.delete_where(TrialChallengeCardRow, card_id__in=[card.card_id for card in evicted])
        report_refs = {battle_id: 1}
        for card in evicted:
            if self.protocol.parse("match.TrialChallengeCardView", card.card_view).has_replay:
                report_refs[card.battle_id] = report_refs.get(card.battle_id, 0) - 1
        # 先加引用再看正文在不在：加引用就锁住了那一行，看到的结果到提交前不会变
        await tx.adjust_report_refs(report_refs)
        view.card_id, view.created_ms, view.expires_ms = card_id, now_ms, now_ms + TRIAL_CHALLENGE_CARD_TTL_MS
        view.has_replay = battle_id in await tx.reports_present([battle_id])
        await tx.insert(
            TrialChallengeCardRow(
                card_id=card_id,
                owner_player_id=caller.player_id,
                battle_id=battle_id,
                journal_entry_id=view.journal_entry_id,
                vow_mask=view.vow_mask,
                total_rounds=view.total_rounds,
                created_ms=view.created_ms,
                expires_ms=view.expires_ms,
                card_view=view.SerializeToString(deterministic=True),
            )
        )
        return view

    async def _live_card(self, card_id: int) -> TrialChallengeCardRow:
        async def read(tx: MatchTx) -> TrialChallengeCardRow:
            card = await tx.get(TrialChallengeCardRow, card_id)
            if card is None or card.expires_ms <= await tx.now_ms():
                raise MatchBusinessError(ERR_MATCH_BATTLE_REPORT_NOT_FOUND)
            return card

        return await self.store.run_row_tx(read)

    async def get_card(self, request: Message) -> Message:
        """571 GetTrialChallengeCard：按约战帖 ID 只读查询未过期约战帖详情。"""
        resp = self.protocol.message("match.GetTrialChallengeCardResponse")
        try:
            card = await self._live_card(int(request.card_id))
        except MatchBusinessError as exc:
            return set_tip(resp, exc.code)
        except Exception:
            logger.error("trial card read failed card_id=%d", int(request.card_id), exc_info=True)
            return set_tip(resp, ERR_MATCH_INTERNAL)
        resp.card.CopyFrom(self.protocol.parse("match.TrialChallengeCardView", card.card_view))
        return resp

    async def get_shared_replay(self, caller: CallerIdentity, request: Message) -> Message:
        """572 GetSharedTrialReplay：仅凭有效未过期约战帖 card_id 读取对应试炼回放正文。"""
        resp = self.protocol.message("match.GetSharedTrialReplayResponse")
        try:
            card = await self._live_card(int(request.card_id))
            resp.replay.CopyFrom(
                await self.store.get_battle_report(caller.player_id, card.battle_id, allow_public=True)
            )
        except MatchBusinessError:
            return set_tip(resp, ERR_MATCH_BATTLE_REPORT_NOT_FOUND)
        except Exception:
            logger.error("trial shared replay read failed card_id=%d", int(request.card_id), exc_info=True)
            return set_tip(resp, ERR_MATCH_INTERNAL)
        return resp
