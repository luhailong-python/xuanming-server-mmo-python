"""群仙问道赛权威层：同一套断言跑内存双生体与拼出来的 SQL（用 sqlite 执行），覆盖赛季全程、开局生命周期、规模分批与注销。"""

import asyncio
import inspect
import re
import sqlite3
import time
from dataclasses import replace
from pathlib import Path

import pytest

from xuanming.match.errors import (
    ERR_MATCH_TOURNAMENT_ALREADY_CHEERED,
    ERR_MATCH_TOURNAMENT_ALREADY_IN_SQUAD,
    ERR_MATCH_TOURNAMENT_INVITE_NOT_FOUND,
    ERR_MATCH_TOURNAMENT_MATCH_NOT_READY,
    ERR_MATCH_TOURNAMENT_NOT_CAPTAIN,
    ERR_MATCH_TOURNAMENT_PREDICTION_CLOSED,
    ERR_MATCH_TOURNAMENT_SQUAD_NAME_INVALID,
    ERR_MATCH_TOURNAMENT_STAGE_CLOSED,
    ERR_TEAM_INVITE_LIMIT,
    ERR_TEAM_MEMBER_NOT_READY,
    ERR_TEAM_PLAYER_NOT_FOUND,
    MatchBusinessError,
    OriginalRoleError,
)
from xuanming.match.model import DIRECT_KIND_TOURNAMENT, MODE_SEASON_TOURNAMENT, CallerIdentity, DirectBattleStart
from xuanming.match.tournament_authority import (
    FRESH_ENTRY_MS,
    GATE_STRIPES,
    NO_SHOW_GRACE_MS,
    STALE_READY_MS,
    GamesInFlightError,
    TallyCache,
    TournamentAuthority,
)
from xuanming.match.tournament_launch import (
    GAME_VOIDED,
    LAUNCH_FAILED,
    LAUNCH_RETRY_MS,
    bind_launch,
    lock_launch,
    purge_tournament_leftovers,
    purge_tournament_seasons,
    release_battle,
    reopened,
)
from xuanming.match.tournament_rows import (
    ROW_TYPES,
    CheerRow,
    DuplicateRowError,
    GateRow,
    InviteRow,
    MatchGameRow,
    MatchRow,
    MemberRow,
    MemoryTournamentTx,
    PredictionRow,
    PredictorRow,
    RewardRow,
    SeasonRow,
    SqlTournamentTx,
    SquadRow,
    TallyRow,
    snapshot_tables,
)
from xuanming.match.tournament_rules import (
    MATCH_BYE,
    MATCH_FINISHED,
    MATCH_FORFEIT,
    MATCH_IN_BATTLE,
    MATCH_INTERMISSION,
    MATCH_READY,
    MATCH_WAITING_OPPONENT,
    PHASE_KNOCKOUT,
    PHASE_QUALIFIER,
    PHASE_WARMUP,
    ROLE_CAPTAIN,
    ROLE_SUBSTITUTE,
    SQUAD_CHAMPION,
    SQUAD_DISBANDED,
    SQUAD_DRAFT,
    SQUAD_ELIMINATED,
    SQUAD_REGISTERED,
    STAGE_KNOCKOUT,
    STAGE_QUALIFIER,
    STAGE_REGISTRATION,
    STAGE_SETTLED,
    TournamentCatalog,
    decode_lineup,
    draw_leylines_with_bans,
    encode_lineup,
    normalize_squad_name,
    prediction_board_key,
    standings_key,
)
from xuanming.protocol import Protocol

T0 = 1_700_000_000_000
PROTOCOL = Protocol()
CATALOG = TournamentCatalog.from_tables(None)

# -- 测试用存储：只有赛事表，两种事务实现 -------------------------------------------------------------------

# sqlite 的改、删不能带 LIMIT：换成按行号挑出前几行
_LIMITED_WRITES = [(re.compile(pattern), new) for pattern, new in (
    (r"^UPDATE (\S+) SET (.*) WHERE (.*) LIMIT (\d+)$", r"UPDATE \1 SET \2 WHERE rowid IN (SELECT rowid FROM \1 WHERE \3 LIMIT \4)"),
    (r"^DELETE FROM (\S+) WHERE (.*) LIMIT (\d+)$", r"DELETE FROM \1 WHERE rowid IN (SELECT rowid FROM \1 WHERE \2 LIMIT \3)"),
)]


class _SqliteCursor:
    """让 ``SqlTournamentTx`` 拼出来的 MySQL 语句在 sqlite 上真跑一遍（本机没有 MySQL）；``sent`` 记下原来的语句。"""

    def __init__(self, conn, sent):
        self._cur = conn.cursor()
        self._sent = sent

    @property
    def rowcount(self):
        return self._cur.rowcount

    async def execute(self, sql, params=()):
        self._sent.append(sql)
        for pattern, new in _LIMITED_WRITES:
            sql = pattern.sub(new, sql)
        sql = sql.replace(" FOR UPDATE", "").replace("INSERT IGNORE", "INSERT OR IGNORE").replace("%s", "?")
        if " ON DUPLICATE KEY UPDATE " in sql:
            sql = re.sub(r"VALUES\((`\w+`)\)", r"excluded.\1", sql.replace(" ON DUPLICATE KEY UPDATE ", " ON CONFLICT DO UPDATE SET "))
        # sqlite 的整数是有符号 64 位；名次序键在 2^63 以上，折成负数保序
        self._cur.execute(sql, [p - (1 << 64) if isinstance(p, int) and p >= 1 << 63 else p for p in params])

    @staticmethod
    def _unsigned(row):
        return tuple(v + (1 << 64) if isinstance(v, int) and v < 0 else v for v in row)

    async def fetchall(self):
        return [self._unsigned(r) for r in self._cur.fetchall()]

    async def fetchone(self):
        row = self._cur.fetchone()
        return self._unsigned(row) if row is not None else None


class _Store:
    """赛事权威层要用到的那几样：库时钟、发号、玩家护栏、出战条件与行级事务。"""

    def __init__(self, backend):
        self.now = T0
        self._next = 9000
        self.removed: set[int] = set()
        self.profiles: dict[int, tuple[bytes, int]] = {}
        self.tickets: dict = {}
        self.tables: dict = {}
        self.sent: list[str] = []  # 发给库的语句（只有 SQL 那一种有）
        self.commits = 0
        self.conn = None
        if backend == "sql":
            self.conn = sqlite3.connect(":memory:", isolation_level=None)
            self.conn.create_function("UNHEX", 1, bytes.fromhex)
            for cls in ROW_TYPES:
                keys = [f"PRIMARY KEY ({','.join(cls.PK)})"] + ([f"UNIQUE ({','.join(cls.UNIQUE)})"] if cls.UNIQUE else [])
                self.conn.execute(f"CREATE TABLE {cls.TABLE} ({','.join(cls.COLUMNS)},{','.join(keys)})")

    async def now_ms(self):
        return self.now

    async def next_id(self):
        self._next += 1
        return self._next

    async def _check_owner(self, player_id, account, revision):
        if player_id in self.removed:
            raise OriginalRoleError(f"role removed player={player_id}")

    async def _removed_players(self, player_ids, *, lock=False):
        return self.removed & set(player_ids)

    async def _fighters(self, player_ids):
        return (
            {p: self.profiles[p] for p in player_ids if p in self.profiles},
            {p: self.tickets[p] for p in player_ids if p in self.tickets},
        )

    async def run_tournament_tx(self, work):
        hooks = (self.now_ms, self._check_owner, self._fighters, self._removed_players)
        if self.conn is None:
            tables = snapshot_tables(self.tables)
            result = await work(MemoryTournamentTx(tables, *hooks))
            self.tables = tables
        else:
            self.conn.execute("BEGIN")
            try:
                result = await work(
                    SqlTournamentTx(
                        _SqliteCursor(self.conn, self.sent), lambda e: isinstance(e, sqlite3.IntegrityError), *hooks
                    )
                )
            except BaseException:
                self.conn.execute("ROLLBACK")
                raise
            self.conn.execute("COMMIT")
        self.commits += 1
        return result


def _caller(player_id):
    return CallerIdentity(player_id, f"acct-{player_id}", 1, player_id, 1, "gate", 1)


class _Cup:
    """一届赛事的驾驶员：每支队 3 人，队长是 ``squad*10``。"""

    def __init__(self, backend="memory", **rule):
        self.store = _Store(backend)
        catalog = TournamentCatalog(replace(CATALOG.rule, **rule), CATALOG.ordered_rewards, round_limit=20)
        self.auth = TournamentAuthority(self.store, PROTOCOL, catalog)
        self.auth.tallies = TallyCache(lambda: self.store.now / 1000)
        self._battle = 500_000

    async def tx(self, work):
        return await self.store.run_tournament_tx(work)

    async def rows(self, cls, **where):
        return await self.tx(lambda tx: tx.select(cls, **where))

    async def row(self, cls, *key):
        return await self.tx(lambda tx: tx.get(cls, *key))

    async def season(self):
        return (await self.auth.current_season())[0]

    async def squad(self, number, *, members=3, register=True):
        captain = number * 10
        view = await self.auth.create_squad(_caller(captain), f"队长{number}", 1, f"问道战队{number}", 0, await self.store.next_id())
        for extra in range(1, members):
            await self.auth.invite_member(_caller(captain), captain + extra, "")
            await self.auth.respond_invite(_caller(captain + extra), f"队员{captain + extra}", 1, view.squad_id, True)
        self.store.now += 1
        if register:
            await self.auth.register_squad(_caller(captain))
        return int(view.squad_id)

    async def remove(self, player_id):
        """这名玩家注销：立墓碑，收尾一批一批清到没有剩。"""
        self.store.removed.add(player_id)
        for step in (purge_tournament_seasons, purge_tournament_leftovers):
            while await self.tx(lambda tx: step(tx, PROTOCOL, player_id)):
                pass

    async def advance_to(self, stage):
        """走到某一阶段：拨到阶段边界、推进到扫尾也做完。"""
        while (season := await self.season()).stage != stage:
            edge = {1: season.qualifier_start_ms, 2: season.knockout_start_ms, 3: season.settle_start_ms, 4: season.end_ms}
            self.store.now = max(self.store.now, edge[season.stage])
            await self.auth.advance_season()
        return season

    async def play(self, spec, winner=0, *, rounds=8, hp=(1000, 1000), outcome=None, damage=0):
        """把一份开局规格绑成在打，再落定结果；``winner`` 是 0/1 队。返回战斗号。"""
        battle_id = await self.bind(spec)
        assert await self.auth.apply_battle_result(self.event(battle_id, spec, winner, rounds, hp, outcome, damage))
        return battle_id

    async def bind(self, spec):
        self._battle += 1
        battle_id = self._battle

        async def work(tx):
            start = DirectBattleStart(
                kind=DIRECT_KIND_TOURNAMENT, owner_id=spec.match.match_id, request_high=spec.match.current_game_index,
                request_low=spec.ready_ms, payload=b"", mode=MODE_SEASON_TOURNAMENT, config_id=5, teams=spec.lineups,
                ticket_prefix="tn",
            )
            await bind_launch(tx, await lock_launch(tx, start), battle_id, await tx.now_ms())

        await self.tx(work)
        return battle_id

    @staticmethod
    def event(battle_id, spec, winner=0, rounds=8, hp=(1000, 1000), outcome=None, damage=0):
        event = PROTOCOL.message(
            "contracts.kafka.BattleResultEvent", battle_id=battle_id, match_mode=MODE_SEASON_TOURNAMENT,
            outcome=winner + 1 if outcome is None else outcome, total_rounds=rounds, settlement_format_version=1,
        )
        for team, lineup in enumerate(spec.lineups):
            for player_id in lineup:
                event.settlements.add(
                    battle_id=battle_id, player_id=player_id, player_team_index=team, health=hp[team], max_health=1000,
                    is_dead=hp[team] == 0, total_damage_dealt=damage + player_id,
                )
        return event

    async def qualify(self, *numbers, winner=0):
        """这两支队打一场海选，``winner`` 是 ``numbers`` 里的第几支。"""
        captains = [n * 10 for n in numbers]
        for captain in captains:
            await self.auth.prepare_match(_caller(captain), 0, (), await self.store.next_id())
            self.store.now += 1
        specs = await self.auth.pair_entries(PHASE_QUALIFIER, (await self.row(MemberRow, 1, captains[0])).squad_id)
        assert len(specs) == 1
        side = next(i for i, lineup in enumerate(specs[0].lineups) if captains[winner] in lineup)
        await self.play(specs[0], side)

    async def knockout_ready(self, *captains):
        """双方队长按开始，回开局规格。"""
        spec = None
        for captain in captains:
            _, spec = await self.auth.prepare_match(_caller(captain), 0, (), 0)
        assert spec is not None
        return spec


def _refused(code):
    return pytest.raises(MatchBusinessError, check=lambda exc: exc.code == code)


@pytest.fixture(params=["memory", "sql"])
def backend(request):
    return request.param


# -- 纯规则 ----------------------------------------------------------------------------------------------


def test_rules_follow_go_final_form():
    # 名次序键：积分、胜场、平局降序，报名时刻升序；没打过的都在后面
    order = [(9, 3, 0, 5), (9, 3, 0, 9), (7, 2, 1, 1), (6, 2, 0, 1), (0, 0, 0, 1)]
    keys = [standings_key(p, w, d, T0 + r, T0) for p, w, d, r in order]
    assert keys == sorted(keys) and len(set(keys)) == 5 and keys[0] < 1 << 64
    assert standings_key(300, 0, 0, T0 - 1, T0) == (0 << 56) | (255 << 48) | (255 << 40)
    assert prediction_board_key(8, 3, T0 + 5, T0) < prediction_board_key(8, 3, T0 + 6, T0) < prediction_board_key(5, 9, T0, T0)
    # 禁选混进抽取种子：禁掉一条之后不只是跳过它
    assert draw_leylines_with_bans(1, 42, 3, 2, 0) != tuple(e for e in draw_leylines_with_bans(1, 42, 3) if e != 2)
    assert 2 not in draw_leylines_with_bans(1, 42, 3, 2, 4) and 4 not in draw_leylines_with_bans(1, 42, 3, 2, 4)
    # 零宽字符归内容审核管，控制字符在这里就拦
    assert normalize_squad_name("青​云阁")[2] and not normalize_squad_name("青\x00云阁")[2]
    assert decode_lineup(encode_lineup((1, 2**63))) == (1, 2**63) and decode_lineup(b"123") == ()


def test_catalog_refuses_unusable_tables():
    rule, rewards = CATALOG.rule, CATALOG.ordered_rewards
    with pytest.raises(ValueError, match="standings key"):
        TournamentCatalog(replace(rule, qualifier_max_matches=86), rewards)  # 86 场 × 3 分超过 8 位
    with pytest.raises(ValueError, match="mail_title"):
        TournamentCatalog(rule, (replace(rewards[0], mail_body=""), *rewards[1:]))
    assert CATALOG.round_limit == 20  # 锦标赛模板 Dungeon 5 的回合上限


def test_schema_matches_the_row_types():
    """建表语句与行类型一列不差：拼出来的 SQL 才不会在真库上缺列。"""
    text = (Path(__file__).resolve().parents[1] / "config" / "match_schema.sql").read_text(encoding="utf-8")
    for cls in ROW_TYPES:
        body = re.search(rf"CREATE TABLE IF NOT EXISTS `{cls.TABLE}` \((.*?)\n\) ENGINE", text, re.S).group(1)
        assert set(re.findall(r"^  `(\w+)`", body, re.M)) == set(cls.COLUMNS), cls.TABLE
        assert f"PRIMARY KEY ({','.join(f'`{c}`' for c in cls.PK)})" in body
        assert not cls.UNIQUE or f"UNIQUE KEY `uk_{cls.TABLE}` ({','.join(f'`{c}`' for c in cls.UNIQUE)})" in body


def test_row_transaction_primitives_agree(backend):
    async def run():
        store = _Store(backend)

        async def work(tx):
            await tx.insert(*(SquadRow(squad_id=i, season_id=1, name_norm=f"n{i}", standings_key=(1 << 64) - i) for i in (1, 2, 3)))
            assert [r.squad_id for r in await tx.select(SquadRow, order=("standings_key",))] == [3, 2, 1]
            assert [r.squad_id for r in await tx.select(SquadRow, order=("-squad_id",), limit=1, offset=1)] == [2]
            assert (await tx.get(SquadRow, 1)).standings_key == (1 << 64) - 1
            assert await tx.count(SquadRow, squad_id__in=(1, 3, 9), squad_id__ne=3) == 1
            assert await tx.count(SquadRow, squad_id__in=()) == 0
            await tx.insert_ignore(SquadRow(squad_id=1, season_id=9), SquadRow(squad_id=4, season_id=2, name_norm="n1"))
            assert (await tx.get(SquadRow, 1)).season_id == 1 and await tx.get(SquadRow, 4) is not None
            rows = await tx.select(SquadRow, squad_id__lte=2)
            for row in rows:
                row.seed_rank = row.squad_id * 10
            await tx.update_rows(rows, ("seed_rank",))
            await tx.update_rows([], ("seed_rank",))
            assert [r.seed_rank for r in await tx.select(SquadRow, season_id=1)] == [10, 20, 0]
            assert await tx.update_where(SquadRow, {"state": 7}, squad_id=1, state=0) == 1
            assert await tx.update_where(SquadRow, {"state": 8}, squad_id=1, state=0) == 0
            assert await tx.delete_where(SquadRow, season_id=2) == 1
            match = MatchRow(match_id=5, lineup_a=b"\x00\xff'%s", ready_a=True)
            await tx.insert(match)
            assert await tx.get(MatchRow, 5) == match
            for shard, delta in ((1, 3), (1, 2), (2, -1)):
                await tx.add_tally(TallyRow(season_id=1, tally_kind=1, subject_id=8, shard_id=shard, tally_count=delta))
            assert await tx.tally_sums(1, 1, [8, 9]) == {8: 4}

        await store.run_tournament_tx(work)
        for clash in (SquadRow(squad_id=1), SquadRow(squad_id=9, season_id=1, name_norm="n2")):
            with pytest.raises(DuplicateRowError):
                await store.run_tournament_tx(lambda tx, row=clash: tx.insert(row))

        async def fail(tx):
            await tx.delete_where(SquadRow, season_id=1)
            raise RuntimeError("boom")

        with pytest.raises(RuntimeError):
            await store.run_tournament_tx(fail)
        assert await store.run_tournament_tx(lambda tx: tx.count(SquadRow)) == 3  # 出错整笔作废

    asyncio.run(run())


# -- 报名期 -----------------------------------------------------------------------------------------------


def test_every_player_write_locks_its_own_fence_first():
    """玩家的每个写入口，事务第一步都锁本人的护栏；新加的入口忘了锁，这里会红。"""
    checked = []
    for name, method in inspect.getmembers(TournamentAuthority, inspect.iscoroutinefunction):
        if "caller" not in inspect.signature(method).parameters or name == "_lock_actor":
            continue
        work = inspect.getsource(method).partition("async def work(tx")[2].splitlines()[1:]
        first = next(line.strip() for line in work if not line.strip().startswith("#"))
        if name == "invite_member":  # 要锁两个人，按玩家 ID 升序，本人那把也在这个循环里
            assert first.startswith("for player_id in sorted(")
        else:
            assert first == "await self._lock_actor(tx, caller)", name
        checked.append(name)
    assert len(checked) >= 13, checked


def test_registration_rules(backend):
    async def run():
        cup = _Cup(backend)
        squad_id = await cup.squad(1, members=2, register=False)
        with _refused(ERR_MATCH_TOURNAMENT_ALREADY_IN_SQUAD):
            await cup.auth.create_squad(_caller(10), "", 1, "另一支队", 0, 77)
        with _refused(ERR_MATCH_TOURNAMENT_SQUAD_NAME_INVALID):
            await cup.auth.create_squad(_caller(99), "", 1, "问道 战队1", 0, 78)  # 去空白后同名
        assert await cup.row(SquadRow, 78) is None and await cup.row(MemberRow, 1, 99) is None
        with _refused(ERR_MATCH_TOURNAMENT_NOT_CAPTAIN):
            await cup.auth.invite_member(_caller(11), 12, "")

        # 对方已注销：回「没有这名玩家」，不给他留邀请行
        cup.store.removed.add(13)
        with _refused(ERR_TEAM_PLAYER_NOT_FOUND):
            await cup.auth.invite_member(_caller(10), 13, "")
        assert await cup.rows(InviteRow, invitee_player_id=13) == []

        # 待应答的邀请至多 20 张；同一支队重邀不受限
        await cup.tx(lambda tx: tx.insert(*(
            InviteRow(squad_id=600 + i, invitee_player_id=14, season_id=1, state=1, expires_ms=T0 + 10**9) for i in range(20)
        )))
        with _refused(ERR_TEAM_INVITE_LIMIT):
            await cup.auth.invite_member(_caller(10), 14, "")
        await cup.tx(lambda tx: tx.delete_where(InviteRow, squad_id=600))
        invite = await cup.auth.invite_member(_caller(10), 14, "青云子")
        assert invite.inviter_name == "青云子"
        await cup.auth.invite_member(_caller(10), 14, "青云子")

        # 入队时其余邀请一起作废；再应别的队回「已在队里」而不是「邀请不存在」
        view = await cup.auth.respond_invite(_caller(14), "丁", 1, squad_id, True)
        assert [(m.player_id, m.role, m.starter_slot) for m in view.members][0] == (10, ROLE_CAPTAIN, 1)
        assert view.member_count == 3
        assert {i.state for i in await cup.rows(InviteRow, invitee_player_id=14, squad_id__ne=squad_id)} == {4}
        with _refused(ERR_MATCH_TOURNAMENT_ALREADY_IN_SQUAD):
            await cup.auth.respond_invite(_caller(14), "丁", 1, 601, True)
        with _refused(ERR_MATCH_TOURNAMENT_INVITE_NOT_FOUND):
            await cup.auth.respond_invite(_caller(15), "", 1, squad_id, False)

        # 队长退队：交给名单里排最前的人；热身等待单记着旧阵容，跟着关掉
        await cup.auth.prepare_warmup(_caller(10), 0, 3, (), 901)
        disbanded, _ = await cup.auth.leave_squad(_caller(10), 0)
        squad = await cup.row(SquadRow, squad_id)
        assert not disbanded and squad.captain_player_id == 11 and squad.member_count == 2
        assert (await cup.row(MatchRow, 901)).state == MATCH_FORFEIT
        disbanded, view = await cup.auth.leave_squad(_caller(11), 14)
        assert not disbanded and [m.player_id for m in view.members] == [11]
        assert (await cup.auth.leave_squad(_caller(11), 0))[0]
        squad = await cup.row(SquadRow, squad_id)
        assert squad.state == SQUAD_DISBANDED
        await cup.auth.create_squad(_caller(99), "", 1, "问道战队1", 0, 79)  # 解散后原名让出来

    asyncio.run(run())


def test_cheer_window_and_tally(backend):
    async def run():
        cup = _Cup(backend)
        squads = [await cup.squad(n) for n in (1, 2)]
        assert (await cup.auth.current_season())[1].cheer_window_open
        assert await cup.auth.cheer_squad(_caller(5001), squads[0]) == 1
        assert await cup.auth.cheer_squad(_caller(5002), squads[0]) == 2
        with _refused(ERR_MATCH_TOURNAMENT_ALREADY_CHEERED):
            await cup.auth.cheer_squad(_caller(5001), squads[1])
        overview = await cup.auth.overview(10, False)
        assert overview.my_squad.cheer_count == 2 and overview.current_season.registered_squad_count == 2

        await cup.advance_to(STAGE_QUALIFIER)
        for _ in range(2):
            await cup.qualify(1, 2)
        await cup.advance_to(STAGE_KNOCKOUT)
        board = await cup.auth.standings(5003, 0, 1, 20)
        assert board.season.cheer_window_open and await cup.auth.cheer_squad(_caller(5003), squads[1]) == 1
        # 决赛一就绪就停收，入口与给客户端的开关同一判定
        await cup.knockout_ready(10, 20)
        assert not (await cup.auth.overview(5004, False)).current_season.cheer_window_open
        with _refused(ERR_MATCH_TOURNAMENT_STAGE_CLOSED):
            await cup.auth.cheer_squad(_caller(5004), squads[1])

    asyncio.run(run())


def test_season_without_a_bracket_gives_no_champion(backend):
    """达标队不足 2 支不办淘汰赛：孤队没有名次、拿不到冠军档，也没有四强可以助威。"""

    async def run():
        cup = _Cup(backend, participation_min_matches=1)
        squads = [await cup.squad(1), await cup.squad(2)]
        await cup.advance_to(STAGE_QUALIFIER)
        # 只有一支打满场次：另一支的场次记录改回 0，模拟没打满
        await cup.qualify(1, 2)
        await cup.tx(lambda tx: tx.update_where(SquadRow, {"qualifier_played": 0}, squad_id=squads[1]))
        cup.store.now = (await cup.season()).knockout_start_ms
        await cup.auth.advance_season()
        season = await cup.season()
        assert (season.stage, season.knockout_team_count, season.knockout_ranked_count) == (STAGE_KNOCKOUT, 0, 1)
        assert not (await cup.auth.current_season())[1].cheer_window_open
        with _refused(ERR_MATCH_TOURNAMENT_STAGE_CLOSED):
            await cup.auth.cheer_squad(_caller(5001), squads[0])
        await cup.advance_to(STAGE_SETTLED)
        first, second = [await cup.row(SquadRow, s) for s in squads]
        assert (first.state, first.final_rank) == (SQUAD_ELIMINATED, 0) == (second.state, second.final_rank)
        rewards = await cup.rows(RewardRow)
        assert {(r.player_id, r.tier_kind) for r in rewards} == {(p, 6) for p in (10, 11, 12)}  # 只有参与奖
        assert rewards[0].mail_title == f"@@i18n:tbl:TournamentReward:{rewards[0].tier_id}:mail_title"
        assert (await cup.auth.standings(10, 0, 1, 20)).total_squads == 0

    asyncio.run(run())


# -- 赛季全程 ----------------------------------------------------------------------------------------------


def test_full_season_in_small_batches(backend):
    """5 支报名、4 支达标：分批扫尾、BO3、季军战、竞猜与三步发奖，直到开下一季。"""

    async def run():
        cup = _Cup(backend)
        cup.auth.sweep_batch_size = 2
        cup.auth.advance_budget_sec = 0.0  # 预算用完也得一拍一批往前走
        squads = {n: await cup.squad(n) for n in (1, 2, 3, 4)}
        squads[5] = await cup.squad(5, register=False)  # 人数够的草稿队，截止时自动转已报名
        lonely = await cup.squad(6, members=1, register=False)
        season = await cup.advance_to(STAGE_QUALIFIER)
        for _ in range(3):
            await cup.auth.advance_season()
        assert (await cup.row(SquadRow, squads[5])).registered_ms == season.qualifier_start_ms
        assert (await cup.row(SquadRow, lonely)).state == SQUAD_DISBANDED
        cup.store.now += 1000  # 展示用的计数缓存 1 秒
        assert (await cup.auth.current_season())[1].registered_squad_count == 5

        # 全服 5 队时同一对只交手一场：再配就没有对手
        await cup.qualify(1, 2)
        for captain in (10, 20):
            await cup.auth.prepare_match(_caller(captain), 0, (), await cup.store.next_id())
        cup.store.now += FRESH_ENTRY_MS
        assert await cup.auth.pair_entries(PHASE_QUALIFIER) == []
        for pair in ((1, 3), (2, 4), (3, 4)):
            await cup.qualify(*pair)
        board = await cup.auth.standings(30, 0, 1, 2)
        assert board.total_squads == 5 and [s.name for s in board.standings] == ["问道战队1", "问道战队2"]
        assert [s.name for s in (await cup.auth.standings(30, 0, 3, 2)).standings] == ["问道战队5"]

        season = await cup.season()
        cup.store.now = season.knockout_start_ms
        await cup.auth.advance_season()
        while any(s.state == SQUAD_REGISTERED and not s.seed_rank for s in await cup.rows(SquadRow)):
            await cup.auth.advance_season()
        season = await cup.season()
        assert (season.stage, season.knockout_team_count, season.knockout_ranked_count) == (STAGE_KNOCKOUT, 4, 4)
        fifth = await cup.row(SquadRow, squads[5])
        assert (fifth.state, fifth.seed_rank, fifth.final_rank) == (SQUAD_ELIMINATED, 0, 0)  # 没打满场次，不定名次
        assert {m.state for m in await cup.rows(MatchRow, phase=PHASE_QUALIFIER)} <= {MATCH_FINISHED, MATCH_FORFEIT}
        assert await cup.tx(lambda tx: tx.count(GateRow, gate_kind=1)) == GATE_STRIPES

        # 对阵：1-4、2-3 种子
        seeds = {s.seed_rank: s for s in await cup.rows(SquadRow, seed_rank__gt=0)}
        semi_a, semi_b, final, third = await cup.rows(MatchRow, phase=PHASE_KNOCKOUT, order=("round_index", "slot_index"))
        assert (semi_a.squad_a_id, semi_a.squad_b_id) == (seeds[1].squad_id, seeds[4].squad_id)
        assert third.is_third_place and final.best_of == semi_a.best_of == 3 and final.deadline_ms <= season.settle_start_ms
        captain = {s.squad_id: s.captain_player_id for s in seeds.values()}

        # 竞猜：改投一次，两边人数跟着动；重猜同一边不重复计
        guess = cup.auth.predict_match
        assert await guess(_caller(6001), "甲", semi_a.match_id, semi_a.squad_b_id) == (0, 1)
        assert await guess(_caller(6001), "甲", semi_a.match_id, semi_a.squad_a_id) == (1, 0)
        assert await guess(_caller(6001), "甲", semi_a.match_id, semi_a.squad_a_id) == (1, 0)
        assert await guess(_caller(6002), "乙", semi_a.match_id, semi_a.squad_b_id) == (1, 1)
        await guess(_caller(6001), "甲", semi_b.match_id, semi_b.squad_b_id)
        await cup.auth.cheer_squad(_caller(6001), seeds[1].squad_id)

        # 队长禁灵脉：首局就绪前有效
        view = await cup.auth.ban_leyline(_caller(captain[semi_a.squad_a_id]), semi_a.match_id, 2)
        assert view.banned_leyline_a == 2 and 2 not in view.leyline_sequence and len(view.leyline_sequence) == 3

        async def series(match_id, *winners):
            match = await cup.row(MatchRow, match_id)
            spec = await cup.knockout_ready(captain[match.squad_a_id], captain[match.squad_b_id])
            for i, winner in enumerate(winners):
                if i:
                    cup.store.now = (await cup.row(MatchRow, match_id)).intermission_deadline_ms
                    (spec,) = await cup.auth.take_due_intermissions()
                await cup.play(spec, winner, damage=1000 * (i + 1))
            return await cup.row(MatchRow, match_id)

        with _refused(ERR_MATCH_TOURNAMENT_PREDICTION_CLOSED):
            spec = await cup.knockout_ready(captain[semi_b.squad_a_id], captain[semi_b.squad_b_id])
            await cup.play(spec, 1)
            await guess(_caller(6003), "丙", semi_b.match_id, semi_b.squad_b_id)  # 已经 0:1，不再收
        match = await cup.row(MatchRow, semi_b.match_id)
        assert (match.state, match.wins_b, match.current_game_index, match.ready_a) == (MATCH_INTERMISSION, 1, 2, False)
        cup.store.now = match.intermission_deadline_ms
        (spec,) = await cup.auth.take_due_intermissions()
        await cup.play(spec, 1)
        done = await series(semi_a.match_id, 0, 1, 0)
        assert (done.state, done.wins_a, done.wins_b, done.winner_squad_id) == (MATCH_FINISHED, 2, 1, semi_a.squad_a_id)
        assert done.mvp_score > 0 and (await cup.row(SquadRow, semi_a.squad_a_id)).honor_bits & 8  # 逆转乾坤

        final, third = await cup.row(MatchRow, final.match_id), await cup.row(MatchRow, third.match_id)
        assert (final.squad_a_id, final.squad_b_id) == (semi_a.squad_a_id, semi_b.squad_b_id)
        assert (third.squad_a_id, third.squad_b_id) == (semi_a.squad_b_id, semi_b.squad_a_id)
        await series(final.match_id, 0, 0)
        await cup.auth.advance_season()
        assert (await cup.season()).settle_step == 0  # 季军战还没打完
        await series(third.match_id, 1, 1)

        for _ in range(60):
            if (await cup.season()).stage == STAGE_SETTLED:
                break
            await cup.auth.advance_season()
        season = await cup.season()
        assert season.stage == STAGE_SETTLED and season.champion_squad_id == final.squad_a_id
        assert season.third_place_squad_id == third.squad_b_id and season.final_mvp_player_id
        assert " / " in season.champion_member_summary
        champion = await cup.row(SquadRow, final.squad_a_id)
        assert (champion.state, champion.final_rank) == (SQUAD_CHAMPION, 1)

        tiers = {(r.player_id, r.tier_kind): r for r in await cup.rows(RewardRow)}
        assert len({r.reward_id for r in tiers.values()}) == len(tiers)
        assert all((p, 1) in tiers for p in range(champion.captain_player_id, champion.captain_player_id + 3))
        assert (6001, 7) in tiers and (6001, 9) in tiers and (6002, 9) not in tiers  # 助威进四强；命中 2 场才有竞猜礼
        ranks = {s.squad_id: s.final_rank for s in await cup.rows(SquadRow, final_rank__gt=0)}
        assert sorted(ranks.values()) == [1, 2, 3, 4]
        board = await cup.auth.prediction_board(6001, 0)
        assert (board.my_rank, board.my_hit_count, board.my_total_points) == (1, 2, 6)
        assert [p.result_state for p in board.my_predictions] == [1, 1]

        shown = await cup.auth.highlights(0)
        assert [h.tag for h in shown.highlights][:2] == [1, 2] and len(shown.highlights) == 4
        assert len(shown.highlights[1].match.game_battle_ids) == 3
        assert await cup.auth.is_public_knockout_replay(shown.highlights[1].match.game_battle_ids[0])
        assert not await cup.auth.is_public_knockout_replay(500_001)  # 海选不公开

        # 领奖幂等
        reward = (await cup.auth.claimable_rewards(6001, 0))[0]
        first = await cup.auth.mark_reward_claimed(_caller(6001), 1, reward.tier_kind, 88)
        again = await cup.auth.mark_reward_claimed(_caller(6001), 1, reward.tier_kind, 99)
        assert first.mail_id == again.mail_id == 88 and first.items

        await cup.advance_to(STAGE_REGISTRATION)
        season = await cup.season()
        assert season.season_id == 2 and season.registration_start_ms == cup.store.now
        history = await cup.auth.overview(6001, True)
        assert [s.season_id for s in history.hall_of_fame] == [1] and len(history.hall_of_fame[0].champion_members) == 3
        assert len(history.my_rewards) == 2 and not (await cup.auth.overview(6001, False)).my_rewards

    asyncio.run(run())


def test_three_squads_bye_and_automatic_third_place(backend):
    """3 支达标：1 号种子轮空，半决赛败者没有季军战对手，直接拿第 3。"""

    async def run():
        cup = _Cup(backend, bo3_top4_enabled=False)
        squads = [await cup.squad(n) for n in (1, 2, 3)]
        await cup.advance_to(STAGE_QUALIFIER)
        for pair in ((1, 2), (1, 3), (2, 3)):
            await cup.qualify(*pair)
        await cup.advance_to(STAGE_KNOCKOUT)
        matches = await cup.rows(MatchRow, phase=PHASE_KNOCKOUT, order=("round_index", "slot_index"))
        assert [m.state for m in matches] == [MATCH_BYE] + [MATCH_WAITING_OPPONENT] * 3
        assert matches[2].squad_a_id == squads[0]  # 轮空的胜者已填进决赛
        await cup.play(await cup.knockout_ready(20, 30), 0)
        third = await cup.row(MatchRow, matches[3].match_id)
        assert (third.state, third.winner_squad_id) == (MATCH_BYE, squads[2])
        assert (await cup.row(SquadRow, squads[2])).final_rank == 3
        assert (await cup.season()).third_place_squad_id == squads[2]

    asyncio.run(run())


def test_knockout_games_are_judged_by_remaining_health_share(backend):
    """打满回合：引擎一律判 1 队胜，0 队还有人站着就按平局，比各自剩下几成，不比气血数。"""

    async def run():
        cup = _Cup(backend, bo3_top4_enabled=False)
        await cup.squad(1), await cup.squad(2)
        await cup.advance_to(STAGE_QUALIFIER)
        for captain in (10, 20):
            await cup.auth.prepare_match(_caller(captain), 0, (), await cup.store.next_id())
        (spec,) = await cup.auth.pair_entries(PHASE_QUALIFIER, (await cup.row(MemberRow, 1, 10)).squad_id)
        await cup.play(spec, 1, rounds=20, hp=(10, 900))  # 海选：回合打满记平局
        squads = await cup.rows(SquadRow)
        assert [(s.qualifier_draws, s.qualifier_points, s.qualifier_wins) for s in squads] == [(1, 1, 0)] * 2
        await cup.qualify(1, 2)
        await cup.advance_to(STAGE_KNOCKOUT)
        spec = await cup.knockout_ready(10, 20)
        battle_id = await cup.bind(spec)
        event = cup.event(battle_id, spec, 1, 20, (900, 500))
        for settlement in event.settlements:
            if settlement.player_team_index == 1:
                settlement.health, settlement.max_health = 5000, 10_000  # 气血数多，但只剩五成
        assert await cup.auth.apply_battle_result(event)
        assert (await cup.row(MatchRow, spec.match.match_id)).winner_squad_id == spec.match.squad_a_id
        # 重投、迟到的结果只认同一个战斗号，不再改名次
        assert not await cup.auth.apply_battle_result(event)

    asyncio.run(run())


# -- 开局生命周期 ------------------------------------------------------------------------------------------


def test_reopened_rows_by_phase_and_cause():
    stamp, gap = T0, 60_000
    qualifier = MatchRow(phase=PHASE_QUALIFIER, state=MATCH_READY, squad_a_id=1, squad_b_id=2, lineup_a=b"a" * 8, lineup_b=b"b" * 8, updated_ms=T0 + 9)
    row = reopened(qualifier, LAUNCH_FAILED, True, False, stamp, gap)
    assert (row.squad_a_id, row.lineup_a, row.squad_b_id, row.state, row.ready_a) == (2, b"b" * 8, 0, MATCH_WAITING_OPPONENT, True)
    assert row.updated_ms == T0 + 10  # 库时钟落后也严格变大
    assert reopened(qualifier, LAUNCH_FAILED, False, False, stamp, gap).squad_a_id == 1  # 认不出谁缺席就是 B 退出
    for cause, absent in ((LAUNCH_FAILED, True), (GAME_VOIDED, False)):
        closed = reopened(qualifier, cause, absent, absent, stamp, gap)
        assert (closed.state, closed.squad_b_id, closed.finished_ms) == (MATCH_FORFEIT, 0, stamp)
    knockout = replace(qualifier, phase=PHASE_KNOCKOUT, state=MATCH_IN_BATTLE, ready_a=True, ready_b=True)
    row = reopened(knockout, LAUNCH_FAILED, False, True, stamp, gap)
    assert (row.state, row.ready_a, row.ready_b, row.squad_b_id) == (MATCH_WAITING_OPPONENT, True, False, 2)
    row = reopened(knockout, GAME_VOIDED, False, True, stamp, gap)
    assert not row.ready_a and not row.ready_b
    between = replace(knockout, wins_a=1, scheduled_start_ms=T0 - 5)
    row = reopened(between, LAUNCH_FAILED, False, False, stamp, gap)
    assert (row.state, row.intermission_deadline_ms, row.scheduled_start_ms) == (MATCH_INTERMISSION, T0 + LAUNCH_RETRY_MS, T0 - 5)
    row = reopened(between, GAME_VOIDED, False, False, stamp, gap)
    assert row.intermission_deadline_ms == row.scheduled_start_ms == T0 + gap
    assert reopened(replace(qualifier, phase=PHASE_WARMUP), LAUNCH_FAILED, False, False, stamp, gap).state == MATCH_FORFEIT


def test_launch_is_bound_to_one_ready_moment(backend):
    async def run():
        cup = _Cup(backend)
        await cup.squad(1), await cup.squad(2)
        await cup.advance_to(STAGE_QUALIFIER)
        for captain in (10, 20):
            await cup.auth.prepare_match(_caller(captain), 0, (), await cup.store.next_id())
        squad_a = (await cup.row(MemberRow, 1, 10)).squad_id
        (first,) = await cup.auth.pair_entries(PHASE_QUALIFIER, squad_a)
        # 海选有对局已就绪或在打，就不切淘汰赛
        cup.store.now = (await cup.season()).knockout_start_ms
        with pytest.raises(GamesInFlightError):
            await cup.auth.advance_season()
        assert (await cup.season()).stage == STAGE_QUALIFIER
        cup.store.now -= 10**7

        # 建房前失败：按就绪时刻退回，B 退出、A 接着等；旧的那次就绪再也绑不上
        await cup.auth.release_launch(first, culprits=(20,))
        entry = await cup.row(MatchRow, first.match.match_id)
        assert (entry.state, entry.squad_a_id, entry.squad_b_id) == (MATCH_WAITING_OPPONENT, squad_a, 0)
        with _refused(ERR_MATCH_TOURNAMENT_MATCH_NOT_READY):
            await cup.bind(first)
        await cup.auth.release_launch(first)
        assert (await cup.row(MatchRow, first.match.match_id)) == entry

        # 重新配上是新的就绪时刻；作废的一局关单，局行跟着删掉，结果再来也不认
        await cup.auth.prepare_match(_caller(20), 0, (), await cup.store.next_id())
        (second,) = await cup.auth.pair_entries(PHASE_QUALIFIER, squad_a)
        assert second.ready_ms > first.ready_ms
        battle_id = await cup.bind(second)
        assert await cup.rows(MatchGameRow, battle_id=battle_id)
        formation = PROTOCOL.message("match.MatchFormationRecord", battle_id=battle_id, mode=MODE_SEASON_TOURNAMENT)
        await cup.tx(lambda tx: release_battle(tx, formation, GAME_VOIDED, 60_000))
        assert (await cup.row(MatchRow, second.match.match_id)).state == MATCH_FORFEIT
        assert not await cup.rows(MatchGameRow, battle_id=battle_id)
        assert not await cup.auth.apply_battle_result(cup.event(battle_id, second))

        # 发起方中途退出：就绪超过 30 秒由驱动释放
        for captain in (10, 20):
            await cup.auth.prepare_match(_caller(captain), 0, (), await cup.store.next_id())
        (third,) = await cup.auth.pair_entries(PHASE_QUALIFIER, squad_a)
        await cup.auth.release_stale_launches()
        assert (await cup.row(MatchRow, third.match.match_id)).state == MATCH_READY
        cup.store.now = third.ready_ms + STALE_READY_MS
        await cup.auth.release_stale_launches()
        assert (await cup.row(MatchRow, third.match.match_id)).state == MATCH_WAITING_OPPONENT

    asyncio.run(run())


def _probe(store, player_id, region=1, ttl=300_000):
    profile = PROTOCOL.message("match.MatchNetworkProfile")
    profile.receipts.add(
        grant={"physical_region": region, "expires_at_ms": store.now + ttl}, measured_at_ms=store.now,
        expires_at_ms=store.now + ttl, sample_count=5, rtt_ms=40,
    )
    store.profiles[player_id] = (profile.SerializeToString(), store.now + ttl)


def test_probe_required_pairing_and_offline_withdrawal(backend):
    """要求网络探测的部署：阵容里有人离线就按不了开始，没有共同机房的配不上，离线队的等待单由驱动撤掉。"""

    async def run():
        cup = _Cup(backend)
        cup.auth._probe_required = True
        for n in (1, 2, 3):
            await cup.squad(n)
        await cup.advance_to(STAGE_QUALIFIER)
        with _refused(ERR_TEAM_MEMBER_NOT_READY):
            await cup.auth.prepare_match(_caller(10), 0, (), 901)
        for player_id in (10, 11, 12, 30, 31, 32):
            _probe(cup.store, player_id)
        for player_id in (20, 21, 22):
            _probe(cup.store, player_id, region=2, ttl=30_000)
        for captain in (10, 20):
            await cup.auth.prepare_match(_caller(captain), 0, (), await cup.store.next_id())
        cup.store.now += FRESH_ENTRY_MS
        assert await cup.auth.pair_entries(PHASE_QUALIFIER) == []  # 没有共同机房
        await cup.auth.prepare_match(_caller(30), 0, (), await cup.store.next_id())
        assert await cup.auth.pair_entries(PHASE_QUALIFIER) == []  # 刚挂的单留给按开始的那次请求
        cup.store.now += FRESH_ENTRY_MS
        (spec,) = await cup.auth.pair_entries(PHASE_QUALIFIER)
        assert {p // 10 for lineup in spec.lineups for p in lineup} == {1, 3}
        assert await cup.auth.launch_region(spec, {1, 2, 3}) == 1 and await cup.auth.launch_region(spec, {2}) == 0
        cup.store.now += 40_000
        await cup.auth.withdraw_offline_entries()
        assert await cup.rows(MatchRow, phase=PHASE_QUALIFIER, state=MATCH_WAITING_OPPONENT) == []
        busy = PROTOCOL.message("match.MatchAuthorityTicketRecord", player_id=31, state=2)
        cup.store.tickets[31] = busy
        await cup.auth.release_launch(spec)
        with _refused(ERR_TEAM_MEMBER_NOT_READY):
            await cup.auth.prepare_match(_caller(30), 0, (), 902)  # 有人正占着别的对局

    asyncio.run(run())


async def _to_final(cup):
    """两支队打进决赛，返回决赛对局号。"""
    await cup.squad(1), await cup.squad(2)
    await cup.advance_to(STAGE_QUALIFIER)
    for _ in range(2):
        await cup.qualify(1, 2)
    await cup.advance_to(STAGE_KNOCKOUT)
    return (await cup.rows(MatchRow, phase=PHASE_KNOCKOUT))[0].match_id


def test_intermission_no_show_and_overdue_judgement(backend):
    async def run():
        cup = _Cup(backend)
        match_id = await _to_final(cup)
        await cup.play(await cup.knockout_ready(10, 20), 0)
        match = await cup.row(MatchRow, match_id)
        cup.store.tickets[21] = PROTOCOL.message("match.MatchAuthorityTicketRecord", player_id=21, state=2)
        cup.store.now = match.scheduled_start_ms
        assert await cup.auth.take_due_intermissions() == []  # 有一方凑不齐，15 秒后再看
        match = await cup.row(MatchRow, match_id)
        assert match.intermission_deadline_ms == cup.store.now + LAUNCH_RETRY_MS
        cup.store.now = match.scheduled_start_ms + NO_SHOW_GRACE_MS
        assert await cup.auth.take_due_intermissions() == []
        match = await cup.row(MatchRow, match_id)
        assert (match.state, match.wins_a, match.wins_b) == (MATCH_FORFEIT, 2, 0)  # 这一局判负，系列赛收场
        view = (await cup.auth.standings(10, 0, 1, 20)).knockout_bracket[0]
        assert len(view.game_battle_ids) == 1 and view.winner_squad_id == match.squad_a_id
        winner = await cup.row(SquadRow, match.squad_a_id)
        assert winner.honor_bits & 32 and not winner.honor_bits & 16  # 只发冠军荣誉，不发零封

        # 到期裁决：先看已打的胜场，不按种子推翻比分
        cup = _Cup(backend)
        match_id = await _to_final(cup)
        await cup.play(await cup.knockout_ready(10, 20), 1)
        match = await cup.row(MatchRow, match_id)
        cup.store.now = match.deadline_ms
        await cup.auth.advance_season()
        match = await cup.row(MatchRow, match_id)
        assert (match.state, match.winner_squad_id) == (MATCH_FORFEIT, match.squad_b_id)

        # 到了结算时刻还有在打的：不裁、不结算，等它落定
        cup = _Cup(backend)
        match_id = await _to_final(cup)
        battle_id = await cup.bind(spec := await cup.knockout_ready(10, 20))
        cup.store.now = (await cup.season()).settle_start_ms
        with pytest.raises(GamesInFlightError):
            await cup.auth.advance_season()
        assert (await cup.season()).settle_step == 0
        await cup.auth.apply_battle_result(cup.event(battle_id, spec, 1))
        await cup.auth.advance_season()
        assert (await cup.season()).stage == STAGE_SETTLED

    asyncio.run(run())


def test_warmup_pairs_named_targets_without_touching_scores(backend):
    async def run():
        cup = _Cup(backend)
        squads = {n: await cup.squad(n, register=False) for n in (1, 2, 3)}
        await cup.auth.prepare_warmup(_caller(10), squads[3], 0, (), 901)  # 1 队只约 3 队
        cup.store.now += 1
        await cup.auth.prepare_warmup(_caller(20), 0, 4, (), 902)
        assert await cup.auth.pair_entries(PHASE_WARMUP, squads[2]) == []
        cup.store.now += 1
        view = await cup.auth.prepare_warmup(_caller(30), 0, 5, (), 903)
        assert view.current_leyline_element == 5
        (spec,) = await cup.auth.pair_entries(PHASE_WARMUP, squads[3])
        assert (spec.match.match_id, spec.match.current_leyline_element) == (901, 5)  # 先挂的做主，它没选灵脉就用后来者的
        await cup.play(spec, 1)
        assert (await cup.row(MatchRow, 901)).winner_squad_id == squads[3]
        assert {s.qualifier_played for s in await cup.rows(SquadRow)} == {0}

    asyncio.run(run())


# -- 注销、缓存与规模 ---------------------------------------------------------------------------------------


def test_purge_hands_over_captain_and_blanks_shared_records(backend):
    async def run():
        cup = _Cup(backend)
        match_id = await _to_final(cup)
        draft_rows = await cup.rows(SquadRow)
        final = await cup.row(MatchRow, match_id)
        await cup.auth.predict_match(_caller(10), "甲", match_id, final.squad_a_id)
        await cup.auth.cheer_squad(_caller(10), final.squad_a_id)
        spec = await cup.knockout_ready(10, 20)
        await cup.play(spec, 0)
        # 已报名的队：队长注销，队长交给队友，成员行留着、只去掉名字
        await cup.remove(10)
        squad = await cup.row(SquadRow, draft_rows[0].squad_id)
        gone, heir = await cup.row(MemberRow, 1, 10), await cup.row(MemberRow, 1, 11)
        assert squad.captain_player_id == 11 and heir.role == ROLE_CAPTAIN and (gone.player_name, gone.role) == ("", 2)
        assert not await cup.rows(PredictionRow) and not await cup.rows(PredictorRow)
        cup.store.now = (await cup.row(MatchRow, match_id)).intermission_deadline_ms
        (spec,) = await cup.auth.take_due_intermissions()
        await cup.play(spec, 0)
        mvp = (await cup.season()).final_mvp_player_id
        await cup.remove(mvp)
        season = await cup.season()
        assert season.final_mvp_player_name == "" and f"#{mvp}" in season.champion_member_summary
        assert (await cup.row(MatchRow, match_id)).mvp_player_name == ""

        # 草稿队按退队处理：名额让出来
        cup = _Cup(backend)
        squad_id = await cup.squad(1, register=False)
        await cup.remove(12)
        assert (await cup.row(SquadRow, squad_id)).member_count == 2 and await cup.row(MemberRow, 1, 12) is None
        assert (await cup.row(SquadRow, squad_id)).state == SQUAD_DRAFT

    asyncio.run(run())


def test_captain_goes_to_a_teammate_who_is_still_here(backend):
    """交给谁看的是注销没注销，不是名字空不空：入队时没查到名字的人名字也是空的。"""

    async def run():
        cup = _Cup(backend)
        squad_id = await cup.squad(1)
        await cup.tx(lambda tx: tx.update_where(MemberRow, {"player_name": ""}, season_id=1))
        captains = []
        for player_id in (11, 10, 12):
            await cup.remove(player_id)
            captains.append((await cup.row(SquadRow, squad_id)).captain_player_id)
        assert captains == [10, 12, 12]  # 11 已经不在，交给 12；全队都注销了就不动

    asyncio.run(run())


def test_nobody_who_left_the_game_gets_a_prize(backend):
    """赛季中途注销的人，奖励没有人能领，结算不再建行。助威、竞猜的人正好在注销时，取行要等他的收尾提交，所以那两页加锁读。"""

    async def run():
        cup = _Cup(backend)
        match_id = await _to_final(cup)
        winner = (await cup.row(MatchRow, match_id)).squad_a_id
        for fan in (5001, 5002):
            await cup.auth.cheer_squad(_caller(fan), winner)
        await cup.play(await cup.knockout_ready(10, 20), 0)
        cup.store.now = (await cup.row(MatchRow, match_id)).intermission_deadline_ms
        (spec,) = await cup.auth.take_due_intermissions()
        await cup.play(spec, 0)
        for player_id in (12, 22, 5002):
            await cup.remove(player_id)
        cup.store.sent.clear()
        await cup.advance_to(STAGE_SETTLED)
        assert {r.player_id for r in await cup.rows(RewardRow)} == {10, 11, 20, 21, 5001}
        for cls in (CheerRow, PredictorRow) if backend == "sql" else ():
            pages = [sql for sql in cup.store.sent if sql.startswith("SELECT") and f"FROM `{cls.TABLE}`" in sql]
            assert pages and all(sql.endswith(" FOR UPDATE") for sql in pages), cls.TABLE

    asyncio.run(run())


def test_tally_cache_lets_one_request_reload():
    async def run():
        now, loads, gate = [100.0], [], asyncio.Event()

        class _Tx:
            async def tally_sums(self, season_id, kind, ids):
                loads.append(tuple(ids))
                await gate.wait()
                return {i: len(loads) for i in ids}

        cache = TallyCache(lambda: now[0])
        gate.set()
        assert await cache.sums(_Tx(), 1, 1, [7, 8]) == {7: 1, 8: 1}
        assert await cache.sums(_Tx(), 1, 1, [7]) == {7: 1} and len(loads) == 1
        now[0] += 1.0
        gate.clear()
        first = asyncio.create_task(cache.sums(_Tx(), 1, 1, [7]))
        await asyncio.sleep(0)
        assert await cache.sums(_Tx(), 1, 1, [7]) == {7: 1}  # 正在回源的这一瞬间，其余请求用旧值
        gate.set()
        assert await first == {7: 2} and len(loads) == 2

    asyncio.run(run())


def test_database_errors_are_not_mistaken_for_missing_rows():
    async def run():
        cup = _Cup("sql")
        await cup.squad(1)
        cup.store.conn.execute("DROP TABLE match_tournament_cheer")
        with pytest.raises(sqlite3.OperationalError):
            await cup.auth.cheer_squad(_caller(5001), (await cup.rows(SquadRow))[0].squad_id)
        with pytest.raises(sqlite3.OperationalError):
            await cup.auth.overview(10, False)

    asyncio.run(run())


def test_substitutes_and_stored_lineup(backend):
    async def run():
        cup = _Cup(backend)
        await cup.squad(1, members=4)
        view = await cup.auth.update_lineup(_caller(10), (13, 11, 12))
        roles = {m.player_id: (m.role, m.starter_slot) for m in view.members}
        assert roles[10] == (ROLE_CAPTAIN, 0) and roles[13][1] == 1 and ROLE_SUBSTITUTE not in {r for r, _ in roles.values()}
        await cup.advance_to(STAGE_QUALIFIER)
        await cup.auth.prepare_match(_caller(10), 0, (), 901)
        assert set(decode_lineup((await cup.row(MatchRow, 901)).lineup_a)) == {11, 12, 13}
        await cup.auth.prepare_match(_caller(10), 0, (10, 11, 12), 902)  # 刷新同一张单，不另挂
        assert decode_lineup((await cup.row(MatchRow, 901)).lineup_a) == (10, 11, 12) and await cup.row(MatchRow, 902) is None

    asyncio.run(run())


def test_driver_step_stays_bounded():
    """推进一拍有总预算：积压再多，一拍也只做到预算用完为止。"""

    async def run():
        cup = _Cup("memory")
        cup.auth.sweep_batch_size = 1
        cup.auth.advance_budget_sec = 0.0
        for n in range(1, 7):
            await cup.squad(n, register=False)
        cup.store.now = (await cup.season()).qualifier_start_ms
        started = time.perf_counter()
        await cup.auth.advance_season()
        assert len(await cup.rows(SquadRow, state=SQUAD_DRAFT)) == 5 and time.perf_counter() - started < 5
        for _ in range(6):
            await cup.auth.advance_season()
        assert await cup.rows(SquadRow, state=SQUAD_DRAFT) == []

    asyncio.run(run())


def test_season_row_keeps_one_open_season(backend):
    async def run():
        cup = _Cup(backend)
        assert (await cup.season()).season_key == "ts1"
        assert await cup.tx(lambda tx: tx.count(SeasonRow)) == 1
        cup.store.now = (await cup.season()).end_ms
        assert (await cup.advance_to(STAGE_SETTLED)).season_id == 1
        cup.store.now = (await cup.season()).end_ms
        await cup.auth.advance_season()
        await cup.auth.advance_season()
        assert await cup.tx(lambda tx: tx.count(SeasonRow)) == 2 and (await cup.season()).stage == STAGE_REGISTRATION

    asyncio.run(run())
