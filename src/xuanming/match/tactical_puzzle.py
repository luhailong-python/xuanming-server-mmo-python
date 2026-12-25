"""万象残局坊 V1（UGC 回合解谜工坊，RPC 575..581）。

残局与闯关记录存在匹配库里（``rows.py``），提示只发码。严格对齐 C++ / Go 权威契约：
- 规则校验与确定性种子：`go/match/internal/puzzle/spec.go` 与 `cpp/libs/services/battle/system/tactical_puzzle_rules.h`；
- 权威存储与结算语义：`go/match/internal/authority/tactical_puzzle.go`；
- 7 条客户端 RPC：`go/match/internal/logic/tactical_puzzle_logic.go`。
"""

from __future__ import annotations

import logging
import time
import unicodedata
import uuid
from collections.abc import Awaitable, Callable
from fractions import Fraction
from typing import TYPE_CHECKING

from google.protobuf.message import Message

from ..protocol import Protocol
from .errors import (
    ERR_MATCH_INTERNAL,
    ERR_MATCH_PUZZLE_CANNOT_LIKE_OWN,
    ERR_MATCH_PUZZLE_CLEAR_REQUIRED_TO_LIKE,
    ERR_MATCH_PUZZLE_LIMIT_REACHED,
    ERR_MATCH_PUZZLE_NOT_FOUND,
    ERR_MATCH_PUZZLE_NOT_OWNER,
    ERR_MATCH_PUZZLE_NOT_PUBLISHED,
    ERR_MATCH_PUZZLE_SOLUTION_REPLAY_NOT_FOUND,
    ERR_MATCH_PUZZLE_SPEC_INVALID,
    ERR_MATCH_PUZZLE_TEXT_REJECTED,
    MatchBusinessError,
    set_tip,
)
from .model import PURGE_BATCH_ROWS, CallerIdentity, is_valid_uuid
from .ranked import RankedManager
from .rows import MatchTx, TacticalPuzzleClearRow, TacticalPuzzleRow

if TYPE_CHECKING:
    from .store import MatchStore

logger = logging.getLogger(__name__)

# -- 残局白名单常量（与 Go puzzle/spec.go 及 C++ tactical_puzzle_rules.h 逐项同源）----------------

WORKSHOP_DUNGEON_ID = 314
WORKSHOP_PLAYMODE_ID = 475

MAX_PUZZLES_PER_PLAYER = 10
DEFAULT_LIST_LIMIT = 20
MAX_LIST_LIMIT = 30
LIST_FETCH_CAP = 200

MIN_TITLE_RUNES = 4
MAX_TITLE_RUNES = 20
MAX_HINT_RUNES = 40

MAX_TAG_BIT_COUNT = 6
MAX_TAG_MASK = (1 << MAX_TAG_BIT_COUNT) - 1
MAX_TAGS_PER_ITEM = 2

MIN_ROUND_LIMIT = 1
MAX_ROUND_LIMIT = 6

MIN_CHAR_PRESET_ID = 101
MAX_CHAR_PRESET_ID = 103
MIN_PET_PRESET_ID = 201
MAX_PET_PRESET_ID = 203
MAX_FORMATION_ID = 5

MIN_PLAYER_HP_PCT = 15
MAX_PLAYER_HP_PCT = 100
MIN_PLAYER_MP_PCT = 20
MAX_PLAYER_MP_PCT = 100
MAX_PLAYER_SHIELD_PCT = 50
MAX_PLAYER_DEBUFF_KIND = 3

MIN_ENEMIES = 1
MAX_ENEMIES = 3
MIN_MONSTER_ID = 311
MAX_MONSTER_ID = 316
MIN_ENEMY_HP_PCT = 10
MAX_ENEMY_HP_PCT = 150
MAX_ENEMY_SHIELD_PCT = 60
MIN_SPEED_DELTA_PCT = -30
MAX_SPEED_DELTA_PCT = 30
MAX_ENEMY_BUFF_KIND = 4
MAX_LEYLINE_ELEMENT = 5

STATE_UNSPECIFIED = 0
STATE_DRAFT = 1
STATE_PUBLISHED = 2

TAB_UNSPECIFIED = 0
TAB_HOT = 1
TAB_NEWEST = 2
TAB_HARDEST = 3
TAB_MY_CREATED = 4
TAB_MY_CLEARED = 5

_OUTCOME_SIDE_A_WIN = 1

TEXT_SCENE_GUILD_NAME = 2  # 残局标题与提示和帮会名同一审核场景
TEXT_VERDICT_PASS = 1
_MASK64 = (1 << 64) - 1


# -- 纯校验与确定性派生工具函数 ----------------------------------------------------------------------


def validate_tactical_puzzle_spec(spec: Message | None, presets: RankedManager) -> bool:
    """强校验残局题面全部白名单参数，与 Go ValidateSpec 及 C++ IsValidTacticalPuzzleSpec 逐项同源。

    禁招（0 = 不禁）只能选所选人宠预设带着的技能，按现行论剑目录（RankedPreset 表）查，不另抄名单。
    """
    if spec is None:
        return False
    if not (MIN_ROUND_LIMIT <= int(spec.round_limit) <= MAX_ROUND_LIMIT):
        return False
    if not (MIN_CHAR_PRESET_ID <= int(spec.character_preset_id) <= MAX_CHAR_PRESET_ID):
        return False
    pet = int(spec.pet_preset_id)
    if pet != 0 and not (MIN_PET_PRESET_ID <= pet <= MAX_PET_PRESET_ID):
        return False
    if int(spec.formation_id) > MAX_FORMATION_ID:
        return False
    if not (MIN_PLAYER_HP_PCT <= int(spec.player_initial_hp_pct) <= MAX_PLAYER_HP_PCT):
        return False
    if not (MIN_PLAYER_MP_PCT <= int(spec.player_initial_mp_pct) <= MAX_PLAYER_MP_PCT):
        return False
    if int(spec.player_initial_shield_pct) > MAX_PLAYER_SHIELD_PCT:
        return False
    if int(spec.player_initial_debuff_kind) > MAX_PLAYER_DEBUFF_KIND:
        return False
    leyline = int(getattr(spec, "leyline_element", 0))
    if not (0 <= leyline <= MAX_LEYLINE_ELEMENT):
        return False
    banned_skill_id = int(getattr(spec, "banned_skill_id", 0))
    if banned_skill_id != 0 and not any(
        presets.preset_carries_skill(preset_id, banned_skill_id) for preset_id in (spec.character_preset_id, pet)
    ):
        return False
    enemies = list(spec.enemies)
    if not (MIN_ENEMIES <= len(enemies) <= MAX_ENEMIES):
        return False
    for enemy in enemies:
        if enemy is None:
            return False
        if not (MIN_MONSTER_ID <= int(enemy.monster_table_id) <= MAX_MONSTER_ID):
            return False
        if not (MIN_ENEMY_HP_PCT <= int(enemy.initial_hp_pct) <= MAX_ENEMY_HP_PCT):
            return False
        if int(enemy.initial_shield_pct) > MAX_ENEMY_SHIELD_PCT:
            return False
        if not (MIN_SPEED_DELTA_PCT <= int(enemy.speed_delta_pct) <= MAX_SPEED_DELTA_PCT):
            return False
        if int(enemy.initial_buff_kind) > MAX_ENEMY_BUFF_KIND:
            return False
    return True


def validate_tag_mask(mask: int) -> bool:
    """校验标签掩码仅含合法 6 位且至多选 2 项。"""
    m = int(mask)
    if m < 0 or (m & ~MAX_TAG_MASK) != 0:
        return False
    return m.bit_count() <= MAX_TAGS_PER_ITEM


def _has_control_rune(text: str) -> bool:
    return any(unicodedata.category(ch) == "Cc" for ch in text)


def normalize_and_validate_text(title: str, hint: str) -> tuple[str, str] | None:
    """清理首尾空白并拒绝控制字符与超长/过短文本；非法时返回 None。"""
    t = (title or "").strip()
    h = (hint or "").strip()
    if _has_control_rune(t) or _has_control_rune(h):
        return None
    if not (MIN_TITLE_RUNES <= len(t) <= MAX_TITLE_RUNES):
        return None
    if len(h) > MAX_HINT_RUNES:
        return None
    return t, h


def deterministic_puzzle_seed(puzzle_id: int, spec_revision: int) -> int:
    """按 (puzzle_id, spec_revision) 确定性派生非零 64 位战斗 RNG 种子（SplitMix64，与 Go 逐位一致）。"""
    x = (
        (int(puzzle_id) & _MASK64)
        ^ (((int(spec_revision) & _MASK64) * 0x9E3779B97F4A7C15) & _MASK64)
        ^ 0xA0761D6478BD642F
    )
    x = (x + 0x9E3779B97F4A7C15) & _MASK64
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & _MASK64
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & _MASK64
    x = (x ^ (x >> 31)) & _MASK64
    return x if x != 0 else 1


def derive_honor(published: int, cleared: int, likes: int) -> int:
    """派生纯展示的荣誉档位；称谓由客户端按档位本地化。"""
    if cleared >= 30 or (published >= 3 and likes >= 20):
        return 4
    if cleared >= 15 or (published >= 1 and likes >= 5):
        return 3
    if cleared >= 5 or published >= 1:
        return 2
    return 1 if cleared >= 1 else 0


def _hardest_first(row: TacticalPuzzleRow) -> tuple:
    """有人试过的在前；通过率低的在前，同率试的人多的在前。"""
    return row.attempt_count == 0, Fraction(row.clear_count, max(row.attempt_count, 1)), -row.attempt_count, -row.puzzle_id


# -- 终局落账 ---------------------------------------------------------------------------------------


async def record_puzzle_outcome(tx: MatchTx, protocol: Protocol, formation: Message, event: Message) -> None:
    """在终局提交的同一事务里结算作者自证发布或挑战者破局；终局行挡着重放，同一局只会结算一次。"""
    context = protocol.parse("TacticalPuzzleBattleContext", bytes(formation.tactical_puzzle_context))
    settlement = next((s for s in event.settlements if s.player_id), None)
    if not context.puzzle_id or settlement is None:
        return
    player_id, rounds, battle_id = int(settlement.player_id), int(event.total_rounds), int(formation.battle_id)
    won = (
        int(event.outcome) == _OUTCOME_SIDE_A_WIN
        and settlement.player_team_index == 0
        and not settlement.fled
        and rounds > 0
    )
    puzzle = await tx.get(TacticalPuzzleRow, int(context.puzzle_id), lock=True)
    if puzzle is None:
        return
    stamp = await tx.now_ms()

    def best(current: int) -> int:
        return rounds if won and (current == 0 or rounds < current) else current

    if context.is_author_verify:
        if not won or player_id != puzzle.author_player_id or context.spec_revision != puzzle.spec_revision:
            return
        changes = {
            "state": STATE_PUBLISHED,
            "author_best_rounds": best(puzzle.author_best_rounds),
            "global_best_rounds": best(puzzle.global_best_rounds),
            "published_ms": puzzle.published_ms or stamp,
            "updated_ms": stamp,
        }
        # 有录像才换标准解：新的加一份引用护住正文，旧的减一份
        if battle_id in await tx.reports_present([battle_id]) and puzzle.verified_battle_id != battle_id:
            replaced = puzzle.verified_battle_id
            await tx.adjust_report_refs({battle_id: 1} | ({replaced: -1} if replaced else {}))
            changes["verified_battle_id"] = battle_id
        await tx.update(puzzle, **changes)
        return

    if puzzle.state != STATE_PUBLISHED:
        return
    clear = await tx.lock_row(TacticalPuzzleClearRow(puzzle_id=puzzle.puzzle_id, player_id=player_id))
    newly_cleared = won and not clear.cleared
    clear.attempts += 1
    clear.best_rounds, clear.updated_ms = best(clear.best_rounds), stamp
    if newly_cleared:
        clear.cleared, clear.first_cleared_ms = True, stamp
    await tx.put(clear)
    await tx.update(
        puzzle,
        attempt_count=puzzle.attempt_count + 1,
        clear_count=puzzle.clear_count + newly_cleared,
        global_best_rounds=best(puzzle.global_best_rounds),
        updated_ms=stamp,
    )


# -- 客户端 RPC -------------------------------------------------------------------------------------


class TacticalPuzzleManager:
    """万象残局坊 V1 管理器（575..581 七条 RPC）。"""

    def __init__(
        self,
        protocol: Protocol,
        store: MatchStore,
        *,
        ranked: RankedManager | None = None,
        battle_launcher: Callable[[CallerIdentity, Message, str], Awaitable[int]] | None = None,
        author_name_lookup: Callable[[int], Awaitable[str]] | None = None,
        content_guard=None,
        clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
    ) -> None:
        self.protocol = protocol
        self.store = store
        self.ranked = ranked if ranked is not None else RankedManager(protocol, store, clock_ms=clock_ms)
        self.battle_launcher = battle_launcher
        self.author_name_lookup = author_name_lookup
        self.content_guard = content_guard  # check_text(场景, 玩家, 文本) -> 审核结论

    async def _answer(self, response_type: str, player_id: int, work: Callable[[Message], Awaitable[None]]) -> Message:
        """跑一个客户端请求：业务拒绝回对应提示码，其余出错记日志、回内部错误。"""
        resp = self.protocol.message(response_type)
        try:
            await work(resp)
            return resp
        except MatchBusinessError as exc:
            return set_tip(self.protocol.message(response_type), exc.code, *exc.params)
        except Exception:
            logger.error("tactical puzzle request failed response=%s player_id=%d", response_type, player_id, exc_info=True)
            return set_tip(self.protocol.message(response_type), ERR_MATCH_INTERNAL)

    async def _require_clean_text(self, player_id: int, *texts: str) -> None:
        """玩家写的标题与提示先过内容审核。审核没接上或不可达时抛出去，按内部错误让他稍后再试，不当成通过。"""
        for text in filter(None, texts):
            if self.content_guard is None:
                raise RuntimeError("tactical puzzle content guard is not configured")
            if await self.content_guard.check_text(TEXT_SCENE_GUILD_NAME, player_id, text) != TEXT_VERDICT_PASS:
                raise MatchBusinessError(ERR_MATCH_PUZZLE_TEXT_REJECTED)

    def _summary(self, puzzle: TacticalPuzzleRow, clear: TacticalPuzzleClearRow | None = None) -> Message:
        view = self.protocol.message(
            "match.TacticalPuzzleSummaryView",
            puzzle_id=puzzle.puzzle_id,
            author_player_id=puzzle.author_player_id,
            author_name=puzzle.author_name,
            state=puzzle.state,
            spec_revision=puzzle.spec_revision,
            title=puzzle.title,
            hint_text=puzzle.hint_text,
            tag_mask=puzzle.tag_mask,
            spec=self.protocol.parse("TacticalPuzzleSpec", puzzle.spec_payload),
            author_best_rounds=puzzle.author_best_rounds,
            attempt_count=puzzle.attempt_count,
            clear_count=puzzle.clear_count,
            global_best_rounds=puzzle.global_best_rounds,
            like_count=puzzle.like_count,
            has_solution_replay=puzzle.verified_battle_id != 0,
            published_ms=puzzle.published_ms,
            updated_ms=puzzle.updated_ms,
        )
        if clear is not None:
            view.self_cleared, view.self_best_rounds, view.self_liked = clear.cleared, clear.best_rounds, clear.liked
        return view

    # -- 575 ListTacticalPuzzles ---------------------------------------------------------------------

    async def list_puzzles(self, caller: CallerIdentity, request: Message) -> Message:
        """575 ListTacticalPuzzles：按 5 大页签与可选标签掩码分页列出残局及个人荣誉档案。"""
        player_id, tab = caller.player_id, int(request.tab)
        limit = min(int(request.limit) or DEFAULT_LIST_LIMIT, MAX_LIST_LIMIT)
        tag_filter = int(request.tag_filter_mask) & MAX_TAG_MASK

        async def read(tx: MatchTx) -> tuple[list, dict, list, int]:
            if tab == TAB_MY_CREATED:
                rows = await tx.select(
                    TacticalPuzzleRow, order=("-updated_ms", "-puzzle_id"), limit=LIST_FETCH_CAP,
                    author_player_id=player_id,
                )
            elif tab == TAB_MY_CLEARED:
                cleared = await tx.select(
                    TacticalPuzzleClearRow, order=("-updated_ms", "-puzzle_id"), limit=LIST_FETCH_CAP,
                    player_id=player_id, cleared=True,
                )
                found = await tx.select(TacticalPuzzleRow, puzzle_id__in=[row.puzzle_id for row in cleared])
                by_id = {row.puzzle_id: row for row in found}
                rows = [by_id[row.puzzle_id] for row in cleared if row.puzzle_id in by_id]
            else:
                order = (
                    ("-published_ms", "-puzzle_id")
                    if tab == TAB_NEWEST
                    else ("-like_count", "-clear_count", "-puzzle_id")
                )
                rows = await tx.select(TacticalPuzzleRow, order=order, limit=LIST_FETCH_CAP, state=STATE_PUBLISHED)
            rows = [row for row in rows if not tag_filter or row.tag_mask & tag_filter]
            if tab == TAB_HARDEST:
                rows.sort(key=_hardest_first)
            page = [row.puzzle_id for row in rows[int(request.offset):int(request.offset) + limit]]
            clears = await tx.select(TacticalPuzzleClearRow, puzzle_id__in=page, player_id=player_id)
            return (
                rows,
                {row.puzzle_id: row for row in clears},
                await tx.select(TacticalPuzzleRow, author_player_id=player_id),
                await tx.count(TacticalPuzzleClearRow, player_id=player_id, cleared=True),
            )

        async def work(resp: Message) -> None:
            rows, clears, authored, cleared_count = await self.store.run_row_tx(read)
            for row in rows[int(request.offset):int(request.offset) + limit]:
                resp.puzzles.append(self._summary(row, clears.get(row.puzzle_id)))
            resp.total_count = len(rows)
            published = [row for row in authored if row.state == STATE_PUBLISHED]
            likes = sum(row.like_count for row in published)
            resp.profile.published_count = len(published)
            resp.profile.draft_count = len(authored) - len(published)
            resp.profile.total_cleared_count = cleared_count
            resp.profile.total_likes_received = likes
            resp.profile.honor_tier = derive_honor(len(published), cleared_count, likes)

        return await self._answer("match.ListTacticalPuzzlesResponse", player_id, work)

    # -- 576 GetTacticalPuzzle -----------------------------------------------------------------------

    async def get_puzzle(self, caller: CallerIdentity, request: Message) -> Message:
        """576 GetTacticalPuzzle：只读查询单题详情（草稿仅作者本人可见）。"""

        async def read(tx: MatchTx) -> tuple[TacticalPuzzleRow, TacticalPuzzleClearRow | None]:
            puzzle = await tx.get(TacticalPuzzleRow, int(request.puzzle_id))
            if puzzle is None or (puzzle.state != STATE_PUBLISHED and puzzle.author_player_id != caller.player_id):
                raise MatchBusinessError(ERR_MATCH_PUZZLE_NOT_FOUND)
            return puzzle, await tx.get(TacticalPuzzleClearRow, puzzle.puzzle_id, caller.player_id)

        async def work(resp: Message) -> None:
            resp.puzzle.CopyFrom(self._summary(*await self.store.run_row_tx(read)))

        return await self._answer("match.GetTacticalPuzzleResponse", caller.player_id, work)

    # -- 577 SaveTacticalPuzzleDraft -----------------------------------------------------------------

    async def save_draft(self, caller: CallerIdentity, request: Message) -> Message:
        """577 SaveTacticalPuzzleDraft：新建或编辑本人残局草稿（编辑已发布题重置为草稿并递增版本）。"""

        async def work(resp: Message) -> None:
            texts = normalize_and_validate_text(request.title, request.hint_text)
            if texts is None:
                raise MatchBusinessError(ERR_MATCH_PUZZLE_TEXT_REJECTED)
            if not validate_tag_mask(request.tag_mask) or not (
                request.HasField("spec") and validate_tactical_puzzle_spec(request.spec, self.ranked)
            ):
                raise MatchBusinessError(ERR_MATCH_PUZZLE_SPEC_INVALID)
            await self._require_clean_text(caller.player_id, *texts)
            content = {
                "author_name": await self._author_name(caller.player_id),
                "state": STATE_DRAFT,
                "title": texts[0],
                "hint_text": texts[1],
                "tag_mask": int(request.tag_mask),
                "spec_payload": request.spec.SerializeToString(deterministic=True),
            }
            puzzle_id = int(request.puzzle_id)
            new_id = 0 if puzzle_id else await self.store.next_id()  # 事务外发号
            puzzle = await self.store.run_row_tx(lambda tx: self._save(tx, caller, puzzle_id, new_id, content))
            resp.puzzle.CopyFrom(self._summary(puzzle))

        return await self._answer("match.SaveTacticalPuzzleDraftResponse", caller.player_id, work)

    async def _author_name(self, player_id: int) -> str:
        """查不到就留空，客户端按 player_id 显示占位。"""
        if self.author_name_lookup is None:
            return ""
        try:
            return (await self.author_name_lookup(player_id)) or ""
        except Exception:
            logger.warning("tactical puzzle author name lookup failed player_id=%d", player_id, exc_info=True)
            return ""

    async def _save(
        self, tx: MatchTx, caller: CallerIdentity, puzzle_id: int, new_id: int, content: dict
    ) -> TacticalPuzzleRow:
        await tx.check_owner(caller.player_id, caller.account, caller.owner_revision)
        stamp = await tx.now_ms()
        if puzzle_id == 0:
            owned = await tx.select(TacticalPuzzleRow, lock=True, author_player_id=caller.player_id)
            if len(owned) >= MAX_PUZZLES_PER_PLAYER:
                raise MatchBusinessError(ERR_MATCH_PUZZLE_LIMIT_REACHED)
            puzzle = TacticalPuzzleRow(
                puzzle_id=new_id, author_player_id=caller.player_id, spec_revision=1,
                created_ms=stamp, updated_ms=stamp, **content,
            )
            await tx.insert(puzzle)
            return puzzle
        puzzle = await self._lock_own(tx, caller, puzzle_id)
        replaced = puzzle.verified_battle_id
        await tx.update(
            puzzle, spec_revision=puzzle.spec_revision + 1, verified_battle_id=0, author_best_rounds=0,
            updated_ms=stamp, **content,
        )
        if replaced:
            await tx.adjust_report_refs({replaced: -1})
        return puzzle

    @staticmethod
    async def _lock_own(tx: MatchTx, caller: CallerIdentity, puzzle_id: int) -> TacticalPuzzleRow:
        puzzle = await tx.get(TacticalPuzzleRow, puzzle_id, lock=True)
        if puzzle is None:
            raise MatchBusinessError(ERR_MATCH_PUZZLE_NOT_FOUND)
        if puzzle.author_player_id != caller.player_id:
            raise MatchBusinessError(ERR_MATCH_PUZZLE_NOT_OWNER)
        return puzzle

    # -- 578 DeleteTacticalPuzzle --------------------------------------------------------------------

    async def delete_puzzle(self, caller: CallerIdentity, request: Message) -> Message:
        """578 DeleteTacticalPuzzle：删除本人残局，连同全部通关记录，并释放标准解录像引用。

        热门残局有上万行通关记录，一个事务删不完：每个事务删一批，最后一个才删残局行。请求中断只回滚正在删的
        那一批，作者再点一次接着删。
        """

        async def work(_: Message) -> None:
            while await self.store.run_row_tx(lambda tx: self._delete_batch(tx, caller, int(request.puzzle_id))):
                pass

        return await self._answer("match.DeleteTacticalPuzzleResponse", caller.player_id, work)

    async def _delete_batch(self, tx: MatchTx, caller: CallerIdentity, puzzle_id: int) -> bool:
        await tx.check_owner(caller.player_id, caller.account, caller.owner_revision)
        puzzle = await self._lock_own(tx, caller, puzzle_id)
        if await tx.delete_page(TacticalPuzzleClearRow, PURGE_BATCH_ROWS, puzzle_id=puzzle_id) == PURGE_BATCH_ROWS:
            # 没删完先退回草稿：别人看不到、也不能再闯和点赞，不会有人对着只剩一半的记录
            await tx.update(puzzle, state=STATE_DRAFT)
            return True
        await tx.delete_where(TacticalPuzzleRow, puzzle_id=puzzle_id)
        if puzzle.verified_battle_id:
            await tx.adjust_report_refs({puzzle.verified_battle_id: -1})
        return False

    # -- 579 StartTacticalPuzzleBattle ---------------------------------------------------------------

    async def start_battle(self, caller: CallerIdentity, request: Message) -> Message:
        """579 StartTacticalPuzzleBattle：校验开战资格、冻结残局上下文并触发统一开局管线。"""

        async def work(resp: Message) -> None:
            puzzle = await self.store.run_row_tx(lambda tx: tx.get(TacticalPuzzleRow, int(request.puzzle_id)))
            if puzzle is None:
                raise MatchBusinessError(ERR_MATCH_PUZZLE_NOT_FOUND)
            if request.is_author_verify:
                if puzzle.author_player_id != caller.player_id:
                    raise MatchBusinessError(ERR_MATCH_PUZZLE_NOT_OWNER)
            elif puzzle.state != STATE_PUBLISHED:
                raise MatchBusinessError(ERR_MATCH_PUZZLE_NOT_PUBLISHED)
            spec = self.protocol.parse("TacticalPuzzleSpec", puzzle.spec_payload)
            if not validate_tactical_puzzle_spec(spec, self.ranked):
                raise MatchBusinessError(ERR_MATCH_PUZZLE_SPEC_INVALID)
            context = self.protocol.message(
                "TacticalPuzzleBattleContext",
                puzzle_id=puzzle.puzzle_id,
                spec_revision=puzzle.spec_revision,
                is_author_verify=request.is_author_verify,
                puzzle_title=puzzle.title,
                author_player_id=puzzle.author_player_id,
                author_name=puzzle.author_name,
                spec=spec,
            )
            request_id = request.request_id if is_valid_uuid(request.request_id) else str(uuid.uuid4())
            resp.battle_id = await self.battle_launcher(caller, context, request_id)
            resp.spec_revision = puzzle.spec_revision

        return await self._answer("match.StartTacticalPuzzleBattleResponse", caller.player_id, work)

    # -- 580 LikeTacticalPuzzle ----------------------------------------------------------------------

    async def like_puzzle(self, caller: CallerIdentity, request: Message) -> Message:
        """580 LikeTacticalPuzzle：仅允许已通关该题的非作者玩家幂等点赞。"""

        async def like(tx: MatchTx) -> int:
            await tx.check_owner(caller.player_id, caller.account, caller.owner_revision)
            puzzle = await tx.get(TacticalPuzzleRow, int(request.puzzle_id), lock=True)
            if puzzle is None:
                raise MatchBusinessError(ERR_MATCH_PUZZLE_NOT_FOUND)
            if puzzle.state != STATE_PUBLISHED:
                raise MatchBusinessError(ERR_MATCH_PUZZLE_NOT_PUBLISHED)
            if puzzle.author_player_id == caller.player_id:
                raise MatchBusinessError(ERR_MATCH_PUZZLE_CANNOT_LIKE_OWN)
            clear = await tx.get(TacticalPuzzleClearRow, puzzle.puzzle_id, caller.player_id, lock=True)
            if clear is None or not clear.cleared:
                raise MatchBusinessError(ERR_MATCH_PUZZLE_CLEAR_REQUIRED_TO_LIKE)
            if not clear.liked:
                stamp = await tx.now_ms()
                await tx.update(clear, liked=True, updated_ms=stamp)
                await tx.update(puzzle, like_count=puzzle.like_count + 1, updated_ms=stamp)
            return puzzle.like_count

        async def work(resp: Message) -> None:
            resp.like_count, resp.self_liked = await self.store.run_row_tx(like), True

        return await self._answer("match.LikeTacticalPuzzleResponse", caller.player_id, work)

    # -- 581 GetTacticalPuzzleSolutionReplay ---------------------------------------------------------

    async def get_solution_replay(self, caller: CallerIdentity, request: Message) -> Message:
        """581 GetTacticalPuzzleSolutionReplay：仅凭 puzzle_id 读取作者钉住的标准解回放。"""

        async def work(resp: Message) -> None:
            puzzle = await self.store.run_row_tx(lambda tx: tx.get(TacticalPuzzleRow, int(request.puzzle_id)))
            if puzzle is None:
                raise MatchBusinessError(ERR_MATCH_PUZZLE_NOT_FOUND)
            if puzzle.state != STATE_PUBLISHED and puzzle.author_player_id != caller.player_id:
                raise MatchBusinessError(ERR_MATCH_PUZZLE_NOT_PUBLISHED)
            try:
                replay = await self.store.get_battle_report(
                    caller.player_id, puzzle.verified_battle_id, allow_public=True
                )
            except MatchBusinessError:
                raise MatchBusinessError(ERR_MATCH_PUZZLE_SOLUTION_REPLAY_NOT_FOUND) from None
            resp.replay.CopyFrom(replay)

        return await self._answer("match.GetTacticalPuzzleSolutionReplayResponse", caller.player_id, work)
