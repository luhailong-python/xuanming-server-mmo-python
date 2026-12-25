"""匹配库的保留期清理（对照 Go ``authority/request_receipt_purge.go``、``completion_payload_purge.go``，以及观战意图、剧本审核流水的清理）。

- 请求收据：客户端落盘的请求原件只留 7 天，过期不再重放；服务端留够 30 天再删终态的行。过了保留期的 ``request_id``
  再来按新请求办，照常过全部准入校验。
- 一局的两份原件（建房原件、终局原件）：终局发布满 30 天后清空，行与摘要留作唯一终局的收据；还能签发约战帖的局都留着。

每分钟一轮，按 (时间, 主键) 翻页接着上一页清：TiDB 删掉的索引项在回收前还占着区间前端，每次从头删会越来越慢。
收据与原件按副本分工（``work_owner``）；删除语句带原条件复核，换手时两个副本同时清到一行也没有害处。
内存双生体不清：单进程开发用，进程一停就没了。
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from ..protocol import Protocol
from .model import (
    DIRECT_KIND_GUILD_WAR,
    DIRECT_KIND_PLAYER,
    DIRECT_KIND_TACTICAL_PUZZLE,
    FORMATION_STATE_ABORTED,
    FORMATION_STATE_CREATED,
    OUTCOME_DECISION_ABORT,
    OUTCOME_DECISION_COMPLETE,
    TEAM_LAUNCH_CLOSED,
    TERMINAL_OUTCOME_NO_RETRY_MS,
)
from .metrics import RETENTION_FAILURES, RETENTION_MAX_AGE, RETENTION_OLDEST
from .sql_store import SqlMatchStore
from .trial_cards import trial_card_eligible
from .watch_intents import purge_closed_intents
from .work_owner import COMPLETION_PAYLOAD, REQUEST_RECEIPT

logger = logging.getLogger(__name__)

DAY_MS = 24 * 3_600_000
RETENTION_MS = 30 * DAY_MS
SCRIPT_REVIEW_RETENTION_MS = 180 * DAY_MS  # 审核流水留给审计与追责
PURGE_INTERVAL_SEC = 60.0
RECEIPT_PAGE = 1000
PAYLOAD_PAGE = 100
PAGES_PER_ROUND = 20
ROUND_BUDGET_SEC = 10.0

Page = Callable[[tuple], Awaitable[tuple]]  # 上一页的位置 -> 这一页的位置；空元组是从头开始 / 清到底了


@dataclass(frozen=True, slots=True)
class _Receipt:
    table: str
    stamp: str  # 请求第一次落库的时刻
    key: tuple[str, ...]  # 主键
    terminal: str  # 终态条件：读页时筛选，删除时复核
    keep_ms: int = RETENTION_MS

    @property
    def expired(self) -> str:
        return f"{self.terminal} AND `{self.stamp}`>0 AND `{self.stamp}`<%s"


_REQUEST = ("request_high", "request_low")
_TEAM_LAUNCH = _Receipt("team_launch", "enqueued_ms", ("actor_id", *_REQUEST), f"`state`={TEAM_LAUNCH_CLOSED}")
_CLOSED_INTENT = "(`battle_id`<>0 OR `cancelled`=1)"
# 点名成局意图只删这三种：玩家发起与残局的 request_id 是客户端发的，帮战的每次开战现发，都不会很久以后重放。
# 帮会活动、赛事、瑞兽、生死状的原件由发起它的业务持有，可能很久以后重放
RECEIPTS = (
    _Receipt("team_action_receipt", "created_ms", ("actor_id", *_REQUEST), "1=1"),
    _Receipt("match_join_intent", "created_ms", ("player_id", *_REQUEST), "`state` IN (2,3)"),
    *(
        _Receipt("match_direct_intent", "created_ms", ("owner_id", *_REQUEST, "kind"), f"`kind`={kind} AND {_CLOSED_INTENT}")
        for kind in (DIRECT_KIND_PLAYER, DIRECT_KIND_TACTICAL_PUZZLE, DIRECT_KIND_GUILD_WAR)
    ),
    _TEAM_LAUNCH,
    _Receipt("match_battle_script_review", "reviewed_ms", ("script_id", "revision"), "1=1", SCRIPT_REVIEW_RETENTION_MS),
)


def _purge_label(name: str) -> str:
    """指标上的分类与 Go 相同：各张请求收据表算一类，两种原件算一类。"""
    if name == "watch_intents":
        return "spectator_intent"
    if name.startswith("match_battle_script_review"):
        return "battle_script_review"
    return "completion_payload" if name.endswith("_payloads") else "request_receipt"


# (指标上的分类, 保留多久, 表, 时刻列, 还归清理管的行)。观战意图不报：每人最近一个请求一直留着，最老的那行说明不了清没清
_AGED = (
    *((_purge_label(receipt.table), receipt.keep_ms, receipt.table, receipt.stamp, receipt.terminal) for receipt in RECEIPTS),
    *(("completion_payload", RETENTION_MS, "match_battle_completion", "next_retry_ms", f"`decision`={decision} AND `result_published`=1")
      for decision in (OUTCOME_DECISION_COMPLETE, OUTCOME_DECISION_ABORT)),
)


def _columns(names) -> str:
    return ",".join(f"`{name}`" for name in names)


def _tuples(rows) -> str:
    return ",".join(f"({','.join(['%s'] * len(row))})" for row in rows)


class MatchRetention:
    def __init__(self, protocol: Protocol, store: SqlMatchStore) -> None:
        self.protocol = protocol
        self.store = store
        self._pages: dict[str, Page] = {
            **{f"{receipt.table}#{i}": self._receipt_page(receipt) for i, receipt in enumerate(RECEIPTS)},
            "completed_payloads": self._payload_page(OUTCOME_DECISION_COMPLETE),
            "aborted_payloads": self._payload_page(OUTCOME_DECISION_ABORT),
            "watch_intents": self._watch_intent_page,
        }
        self._after: dict[str, tuple] = {}

    async def run_once(self) -> None:
        for name, page in self._pages.items():
            started = time.monotonic()
            try:
                for _ in range(PAGES_PER_ROUND):
                    self._after[name] = await page(self._after.get(name, ()))
                    if not self._after[name] or time.monotonic() - started >= ROUND_BUDGET_SEC:
                        break
            except Exception:
                RETENTION_FAILURES.inc(purge=_purge_label(name))
                logger.error("match retention purge failed purge=%s; retrying next round", name, exc_info=True)
        try:
            await self._report_oldest()
        except Exception:
            logger.warning("match retention ages cannot be read", exc_info=True)

    async def _report_oldest(self) -> None:
        """每类还没清掉的最老一行是什么时候的；一行都没有就报现在。"""

        async def work(cur) -> list[int]:
            stamps = []
            for _, _, table, stamp, rows in _AGED:
                await cur.execute(f"SELECT `{stamp}` FROM `{table}` WHERE {rows} AND `{stamp}`>0 ORDER BY `{stamp}` LIMIT 1")
                row = await cur.fetchone()
                stamps.append(int(row[0]) if row else 0)
            return stamps

        now, oldest = await self.store.now_ms(), {}
        for (label, keep_ms, *_), stamp in zip(_AGED, await self.store._run_tx(work)):
            oldest[label] = min(oldest.get(label, now), stamp or now)
            RETENTION_MAX_AGE.set(keep_ms // 1000, purge=label)
        for label, stamp in oldest.items():
            RETENTION_OLDEST.set(stamp / 1000, purge=label)

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            await self.run_once()
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=PURGE_INTERVAL_SEC)
            except TimeoutError:
                pass

    def _receipt_page(self, receipt: _Receipt) -> Page:
        order = (receipt.stamp, *receipt.key)

        async def page(after: tuple) -> tuple:
            cutoff = await self.store.now_ms() - receipt.keep_ms
            position = after or (0,) * len(order)
            mine, shards = await self.store.owned_rows(REQUEST_RECEIPT, f"`{receipt.key[0]}`")

            async def work(cur) -> tuple:
                await cur.execute(
                    f"SELECT {_columns(order)} FROM `{receipt.table}` WHERE {receipt.expired} AND `{receipt.stamp}`>=%s "
                    f"AND ({_columns(order)})>({','.join(['%s'] * len(order))}) AND {mine} "
                    f"ORDER BY {_columns(order)} LIMIT %s",
                    (cutoff, position[0], *position, *shards, RECEIPT_PAGE),
                )
                rows = [tuple(int(v) for v in row) for row in await cur.fetchall()]
                keys = [row[1:] for row in rows]
                if receipt is _TEAM_LAUNCH:
                    keys = await self._drop_team_launch_parts(cur, keys, cutoff)
                if keys:
                    await cur.execute(
                        f"DELETE FROM `{receipt.table}` WHERE ({_columns(receipt.key)}) IN ({_tuples(keys)}) AND {receipt.expired}",
                        (*(value for key in keys for value in key), cutoff),
                    )
                return rows[-1] if len(rows) == RECEIPT_PAGE else ()

            return await self.store._run_tx(work)

        return page

    @staticmethod
    async def _drop_team_launch_parts(cur, keys: list[tuple], cutoff: int) -> list[tuple]:
        """锁住仍已关单且过期的整队，删掉同一主键的开局意图与成员名单，返回锁到的整队。

        意图在而整队不在时，同一个 request_id 再来会新建整队、再撞上旧意图，永远开不了战；名单只能顺着整队行找到。
        """
        if not keys:
            return []
        launch = f"({_columns(_TEAM_LAUNCH.key)}) IN "
        await cur.execute(
            f"SELECT {_columns(_TEAM_LAUNCH.key)} FROM `team_launch` WHERE {launch}({_tuples(keys)}) AND {_TEAM_LAUNCH.expired} "
            f"ORDER BY {_columns(_TEAM_LAUNCH.key)} FOR UPDATE",
            (*(value for key in keys for value in key), cutoff),
        )
        locked = [tuple(int(v) for v in row) for row in await cur.fetchall()]
        if locked:
            flat = [value for key in locked for value in key]
            await cur.execute(
                f"DELETE FROM `match_direct_intent` WHERE `kind`={DIRECT_KIND_PLAYER} AND (`owner_id`,`request_high`,`request_low`) "
                f"IN ({_tuples(locked)}) AND {_CLOSED_INTENT}", flat,
            )
            await cur.execute(f"DELETE FROM `team_launch_role` WHERE {launch}({_tuples(locked)})", flat)
        return locked

    def _payload_page(self, decision: int) -> Page:
        async def page(after: tuple) -> tuple:
            cutoff = await self.store.now_ms() - RETENTION_MS
            position = after or (0, 0)
            mine, shards = await self.store.owned_rows(COMPLETION_PAYLOAD, "`battle_id`")

            async def work(cur) -> tuple:
                # 已发布的行上 next_retry_ms 是落定时刻，处置过原件就归零，不再回到这个区间
                await cur.execute(
                    "SELECT `next_retry_ms`,`battle_id`,`raw_payload` FROM `match_battle_completion` WHERE `decision`=%s "
                    "AND `result_published`=1 AND `next_retry_ms`>0 AND `next_retry_ms`<%s AND `next_retry_ms`>=%s "
                    f"AND (`next_retry_ms`,`battle_id`)>(%s,%s) AND {mine} ORDER BY `next_retry_ms`,`battle_id` LIMIT %s",
                    (decision, cutoff, position[0], *position, *shards, PAYLOAD_PAGE),
                )
                rows = [(int(row[0]), int(row[1]), bytes(row[2] or b"")) for row in await cur.fetchall()]
                kept = [battle_id for _, battle_id, raw in rows if self._still_issues_cards(decision, raw)]
                cleared = [battle_id for _, battle_id, _ in rows if battle_id not in kept]
                if cleared:
                    await cur.execute(
                        f"UPDATE `match_formation` SET `create_request`='' WHERE `battle_id` IN ({','.join(['%s'] * len(cleared))}) "
                        "AND (`state`=%s OR (`state`=%s AND `retry_at_ms`=%s))",
                        (*cleared, FORMATION_STATE_ABORTED, FORMATION_STATE_CREATED, TERMINAL_OUTCOME_NO_RETRY_MS),
                    )
                for battle_ids, changes in ((cleared, "`raw_payload`='',`next_retry_ms`=0"), (kept, "`next_retry_ms`=0")):
                    if battle_ids:
                        await cur.execute(
                            f"UPDATE `match_battle_completion` SET {changes} WHERE `battle_id` IN "
                            f"({','.join(['%s'] * len(battle_ids))}) AND `result_published`=1 AND `next_retry_ms`<%s",
                            (*battle_ids, cutoff),
                        )
                return rows[-1][:2] if len(rows) == PAYLOAD_PAGE else ()

            return await self.store._run_tx(work)

        return page

    def _still_issues_cards(self, decision: int, raw_payload: bytes) -> bool:
        """还有成员能凭这一局签发约战帖：玩家的最佳誓约纪录可以是很久以前的一局。"""
        if decision != OUTCOME_DECISION_COMPLETE:
            return False
        event = self.protocol.parse("contracts.kafka.BattleResultEvent", raw_payload)
        return any(trial_card_eligible(event, settlement) for settlement in event.settlements)

    async def _watch_intent_page(self, after: tuple) -> tuple:
        return await self.store.run_row_tx(lambda tx: purge_closed_intents(tx, after, RECEIPT_PAGE))
