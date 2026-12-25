"""群仙问道赛的常量、纯规则与配置目录：队名归一、对阵树、灵脉抽取、判平、名次序键、MVP（对照 Go ``internal/tournament``）。"""

from __future__ import annotations

import unicodedata
from collections.abc import Iterable
from dataclasses import dataclass

from google.protobuf.message import Message

from ..localization import encode_table
from .ranked import _default_config_tables

# -- 协议枚举常量（与 proto/match/match_service.proto 严格对齐）----------------------------------------

STAGE_REGISTRATION = 1
STAGE_QUALIFIER = 2
STAGE_KNOCKOUT = 3
STAGE_SETTLED = 4

SQUAD_DRAFT = 1
SQUAD_REGISTERED = 2
SQUAD_ELIMINATED = 3
SQUAD_CHAMPION = 4
SQUAD_DISBANDED = 5

ROLE_CAPTAIN = 1
ROLE_STARTER = 2
ROLE_SUBSTITUTE = 3

PHASE_QUALIFIER = 1
PHASE_KNOCKOUT = 2
PHASE_WARMUP = 3

MATCH_WAITING_OPPONENT = 1
MATCH_READY = 2
MATCH_IN_BATTLE = 3
MATCH_FINISHED = 4
MATCH_BYE = 5
MATCH_FORFEIT = 6
MATCH_INTERMISSION = 7

INVITE_PENDING = 1
INVITE_ACCEPTED = 2
INVITE_DECLINED = 3
INVITE_VOID = 4

REWARD_TIER_CHAMPION = 1
REWARD_TIER_RUNNER_UP = 2
REWARD_TIER_TOP4 = 3
REWARD_TIER_TOP8 = 4
REWARD_TIER_TOP16 = 5
REWARD_TIER_PARTICIPANT = 6
REWARD_TIER_CHEER = 7
REWARD_TIER_THIRD_PLACE = 8
REWARD_TIER_PREDICTION = 9

DELIVERY_CLAIMABLE = 1
DELIVERY_CLAIMED = 2
DELIVERY_ABANDONED = 3

OUTCOME_SIDE_A_WIN = 1
OUTCOME_SIDE_B_WIN = 2
OUTCOME_DRAW = 3

LEYLINE_UNSPECIFIED = 0
LEYLINE_METAL = 1
LEYLINE_WOOD = 2
LEYLINE_WATER = 3
LEYLINE_FIRE = 4
LEYLINE_EARTH = 5

PREDICTION_PENDING = 0
PREDICTION_HIT = 1
PREDICTION_MISS = 2

# V4 模块 J：战队荣耀铭牌单调位图（与 Go internal/tournament/rules.go 逐位一致）
HONOR_BIT_DEBUT = 1 << 0
HONOR_BIT_STREAK = 1 << 1
HONOR_BIT_UNBEATEN = 1 << 2
HONOR_BIT_COMEBACK = 1 << 3
HONOR_BIT_SWEEP = 1 << 4
HONOR_BIT_CHAMPION = 1 << 5

MIN_SQUAD_NAME_CHARS = 2
MAX_SQUAD_NAME_CHARS = 12
MILLIS_PER_DAY = 86_400_000

MIN_SPECTATE_CHEER_PHRASE_ID = 1
MAX_SPECTATE_CHEER_PHRASE_ID = 6
SPECTATE_CHEER_COOLDOWN_MS = 5_000
SPECTATE_CHEER_RING_LIMIT = 32
SPECTATE_CHEER_INITIAL_RETURN = 12
SPECTATE_CHEER_ROOM_IDLE_TTL_MS = 2 * 3_600_000
MAX_CHEER_SENDER_NAME_CHARS = 16
DEFAULT_INTERMISSION_SEC = 60
MIN_SQUAD_EMBLEM_ID = 1
MAX_SQUAD_EMBLEM_ID = 8
DEFAULT_EMBLEM_ID = 1

_MASK64 = (1 << 64) - 1


# -- 纯规则辅助（与 Go internal/tournament/rules.go 一致）---------------------------------------------


def normalize_squad_name(raw: str) -> tuple[str, str, bool]:
    """校验并归一化战队名：去首尾空白后长度 2..12，禁控制字符与替换符，返回 (display, norm, ok)。"""
    trimmed = raw.strip()
    if not MIN_SQUAD_NAME_CHARS <= len(trimmed) <= MAX_SQUAD_NAME_CHARS:
        return "", "", False
    norm_chars: list[str] = []
    for ch in trimmed:
        # 只拦控制字符（Cc）与替换符，与 Go unicode.IsControl 同口径；其余交给内容审核
        if unicodedata.category(ch) == "Cc" or ch == "\ufffd":
            return "", "", False
        if ch.isspace():
            continue
        norm_chars.append(ch.lower())
    norm = "".join(norm_chars)
    if len(norm) < MIN_SQUAD_NAME_CHARS:
        return "", "", False
    return trimmed, norm, True


def knockout_bracket_size(qualified_count: int, max_teams: int) -> int:
    """按海选有效战队数动态计算单败淘汰赛规模（0 / 2 / 4 / 8 / 16）。"""
    if qualified_count < 2:
        return 0
    cap_limit = min(max(int(max_teams), 2), 16)
    effective = min(qualified_count, cap_limit)
    size = 2
    while size * 2 <= effective:
        size *= 2
    if effective > size and size * 2 <= cap_limit:
        size *= 2
    return size


def total_knockout_rounds(bracket_size: int) -> int:
    """返回淘汰赛总轮数（2->1, 4->2, 8->3, 16->4）。"""
    rounds = 0
    size = bracket_size
    while size >= 2:
        rounds += 1
        size //= 2
    return rounds


def seed_pairs(bracket_size: int) -> tuple[tuple[int, int], ...]:
    """标准单败淘汰赛首轮对阵种子对（1-based），确保 1/2 号种子分守上下半区。"""
    if bracket_size == 2:
        return ((1, 2),)
    if bracket_size == 4:
        return ((1, 4), (2, 3))
    if bracket_size == 8:
        return ((1, 8), (4, 5), (2, 7), (3, 6))
    if bracket_size == 16:
        return (
            (1, 16), (8, 9), (4, 13), (5, 12),
            (2, 15), (7, 10), (3, 14), (6, 11),
        )
    return ()


def rank_for_eliminated_round(bracket_size: int, round_index: int) -> int:
    """计算在淘汰赛第 round_index（1-based）轮落败的战队所获最终名次下界。"""
    total = total_knockout_rounds(bracket_size)
    if total == 0 or not 1 <= round_index <= total:
        return 0
    remaining = bracket_size
    for _ in range(1, round_index):
        remaining //= 2
    return remaining // 2 + 1


def _capped_offset_ms(at_ms: int, start_ms: int) -> int:
    """相对报名开始的毫秒，占键的低 40 位（约 34 年）；不晚于起点记 0。"""
    return min(at_ms - start_ms, (1 << 40) - 1) if at_ms > start_ms else 0


def standings_key(points: int, wins: int, draws: int, registered_ms: int, registration_start_ms: int) -> int:
    """海选名次序编成一个升序键：积分、胜场、平局降序，锁定报名时刻升序；键相同再按 SquadID 升序。

    存在战队行上并建索引，积分榜翻页、切淘汰赛排对阵树、定名次都顺着索引读，不必把整季的队读出来排序。
    """
    return (
        (255 - min(points, 255)) << 56
        | (255 - min(wins, 255)) << 48
        | (255 - min(draws, 255)) << 40
        | _capped_offset_ms(registered_ms, registration_start_ms)
    )


def prediction_board_key(points: int, hits: int, last_hit_ms: int, registration_start_ms: int) -> int:
    """神机问道榜的升序键：命中积分、命中场次降序，最后一次命中早的在前；键相同按玩家 ID 升序。"""
    return (
        (0xFFFF - min(points, 0xFFFF)) << 48
        | (0xFF - min(hits, 0xFF)) << 40
        | _capped_offset_ms(last_hit_ms, registration_start_ms)
    )


def final_rank_without_knockout(bracket_size: int, seed: int) -> int:
    """达标却没进对阵树的队的最终名次：名次就是海选名次；没有对阵树的赛季没有名次，孤队也不拿冠军档。"""
    return 0 if bracket_size == 0 or seed < 1 else seed


def encode_lineup(player_ids: Iterable[int]) -> bytes:
    """首发名单按 u64 小端紧排。"""
    return b"".join(int(pid).to_bytes(8, "little") for pid in player_ids)


def decode_lineup(raw: bytes) -> tuple[int, ...]:
    """解首发名单；长度不是 8 的倍数按空名单处理。"""
    if len(raw) % 8:
        return ()
    return tuple(int.from_bytes(raw[i : i + 8], "little") for i in range(0, len(raw), 8))


@dataclass(frozen=True, slots=True)
class KnockoutTieMetrics:
    """淘汰赛打满回合判平时的四级确定性决胜事实。"""

    squad_id: int
    seed_rank: int = 0
    surviving_units: int = 0
    remaining_hp_bps_sum: int = 0


def resolve_knockout_draw_winner(side_a: KnockoutTieMetrics, side_b: KnockoutTieMetrics) -> int:
    """淘汰赛平局确定性决胜：存活单位多 -> 剩余血量万分比和 -> 海选种子高 -> SquadID 小；0=A 胜，1=B 胜。"""
    if side_a.surviving_units != side_b.surviving_units:
        return 0 if side_a.surviving_units > side_b.surviving_units else 1
    if side_a.remaining_hp_bps_sum != side_b.remaining_hp_bps_sum:
        return 0 if side_a.remaining_hp_bps_sum > side_b.remaining_hp_bps_sum else 1
    if side_a.seed_rank != side_b.seed_rank and side_a.seed_rank > 0 and side_b.seed_rank > 0:
        return 0 if side_a.seed_rank < side_b.seed_rank else 1
    return 0 if side_a.squad_id <= side_b.squad_id else 1


def best_of_for_knockout(bracket_size: int, round_index: int, bo3_top4_enabled: bool) -> int:
    """判定淘汰赛某一轮是否为 BO3（半决赛与总决赛，即该轮参赛队数 remaining <= 4）。"""
    if not bo3_top4_enabled or bracket_size < 2 or round_index < 1:
        return 1
    remaining = bracket_size >> (round_index - 1)
    if 2 <= remaining <= 4:
        return 3
    return 1


def _splitmix64(x: int) -> int:
    x = (x + 0x9E3779B97F4A7C15) & _MASK64
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & _MASK64
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & _MASK64
    return (x ^ (x >> 31)) & _MASK64


def is_valid_leyline_element(element: int) -> bool:
    """校验五行灵脉枚举是否为 1..5（金/木/水/火/土）。"""
    return LEYLINE_METAL <= int(element) <= LEYLINE_EARTH


def draw_leylines_with_bans(
    season_id: int,
    match_id: int,
    best_of: int,
    banned_a: int = 0,
    banned_b: int = 0,
) -> tuple[int, ...]:
    """V4 模块 H：从五行灵脉池剔除双方队长禁选后再以 SplitMix64 确定性无放回抽取 best_of 条灵脉。"""
    if best_of <= 1:
        return ()
    all_elems = [LEYLINE_METAL, LEYLINE_WOOD, LEYLINE_WATER, LEYLINE_FIRE, LEYLINE_EARTH]
    ba = int(banned_a)
    bb = int(banned_b)
    pool = [
        e for e in all_elems
        if not ((is_valid_leyline_element(ba) and e == ba) or (is_valid_leyline_element(bb) and e == bb))
    ]
    if not pool:
        pool = list(all_elems)
    count = min(int(best_of), len(pool))
    state = (((int(season_id) & _MASK64) << 32) ^ (int(match_id) & _MASK64)) & _MASK64
    if is_valid_leyline_element(ba) or is_valid_leyline_element(bb):
        state ^= ((ba << 56) ^ (bb << 48)) & _MASK64
    out: list[int] = []
    for i in range(count):
        state = _splitmix64((state + i + 1) & _MASK64)
        rem = len(pool) - i
        pick = i + int(state % rem)
        pool[i], pool[pick] = pool[pick], pool[i]
        out.append(pool[i])
    return tuple(out)


def draw_leylines(season_id: int, match_id: int, best_of: int) -> tuple[int, ...]:
    """为一场 BO3 淘汰赛确定性无放回抽取五行灵脉顺序（与 Go/Java 逐字节同源）。"""
    return draw_leylines_with_bans(season_id, match_id, best_of, 0, 0)


def compute_qualifier_honor_bits(
    existing: int,
    played: int,
    wins: int,
    losses: int,
    min_participation: int,
) -> int:
    """V4 模块 J：海选每场结束后单调累加战队荣耀铭牌（问道初成/连胜破竹/不败金身）。"""
    bits = int(existing)
    req = min_participation if min_participation > 0 else 2
    if played >= req:
        bits |= HONOR_BIT_DEBUT
    if wins >= 3:
        bits |= HONOR_BIT_STREAK
    if played >= 3 and losses == 0:
        bits |= HONOR_BIT_UNBEATEN
    return bits


def compute_knockout_series_honor_bits(
    existing: int,
    best_of: int,
    winner_wins: int,
    loser_wins: int,
    is_champion: bool,
) -> int:
    """V4 模块 J：淘汰赛大场决胜后单调累加胜方战队荣耀铭牌（逆转乾坤/零封强敌/问鼎群仙）。"""
    bits = int(existing)
    if best_of >= 3:
        if winner_wins + loser_wins >= 3:
            bits |= HONOR_BIT_COMEBACK
        if winner_wins >= 2 and loser_wins == 0:
            bits |= HONOR_BIT_SWEEP
    if is_champion:
        bits |= HONOR_BIT_CHAMPION
    return bits


def classify_highlight_tag(
    is_third_place: bool,
    round_index: int,
    max_round: int,
    best_of: int,
    wins_a: int,
    wins_b: int,
) -> tuple[int, int]:
    """V4 模块 I：为已完赛的公开淘汰赛判定名局录标签与排序优先级（0 最高）；标签文字由客户端按枚举拼。"""
    if not is_third_place and max_round > 0 and round_index >= max_round:
        return 1, 0
    if best_of >= 3 and wins_a + wins_b >= 3:
        return 2, 1
    if is_third_place:
        return 3, 2
    return 4, 3


def encode_leyline_sequence(seq: Iterable[int]) -> str:
    """将灵脉枚举序列编码为逗号分隔整数串（如 '1,4,2'）。"""
    return ",".join(str(int(e)) for e in seq if 1 <= int(e) <= 5)


def decode_leyline_sequence(raw: str) -> tuple[int, ...]:
    """解析逗号分隔的灵脉序列。"""
    trimmed = raw.strip()
    if not trimmed:
        return ()
    out: list[int] = []
    for part in trimmed.split(","):
        p = part.strip()
        if not p:
            continue
        try:
            n = int(p)
        except ValueError:
            continue
        if 1 <= n <= 5:
            out.append(n)
    return tuple(out)


def leyline_for_game(seq: tuple[int, ...] | list[int], game_index: int) -> int:
    """返回 1-based 小局对应的灵脉；不存在返回 0（UNSPECIFIED）。"""
    if game_index <= 0 or game_index > len(seq):
        return LEYLINE_UNSPECIFIED
    return int(seq[game_index - 1])


def is_valid_spectate_cheer_phrase(phrase_id: int) -> bool:
    """校验观战预设喝彩白名单 ID（严格 1..6，零自由文本）。"""
    return MIN_SPECTATE_CHEER_PHRASE_ID <= int(phrase_id) <= MAX_SPECTATE_CHEER_PHRASE_ID


def is_valid_spectate_cheer_side(side: int) -> bool:
    """校验喝彩支持阵营（0=A 队，1=B 队）。"""
    return int(side) in (0, 1)


def is_valid_emblem_id(emblem_id: int) -> bool:
    """校验官方预设道家队徽白名单（1..8）。"""
    return MIN_SQUAD_EMBLEM_ID <= int(emblem_id) <= MAX_SQUAD_EMBLEM_ID


def normalize_emblem_id(emblem_id: int) -> tuple[int, bool]:
    """建队时将 0 归一化为默认 1 青剑；非 0 须落在 1..8。"""
    eid = int(emblem_id)
    if eid == 0:
        return DEFAULT_EMBLEM_ID, True
    if is_valid_emblem_id(eid):
        return eid, True
    return 0, False


def prediction_weight_for_round(bracket_size: int, round_index: int, is_third_place: bool) -> int:
    """返回一场淘汰赛命中神机预测对应的慧眼分权重：十六强=1, 八强=2, 半决赛=3, 季军战=3, 总决赛=5。"""
    if is_third_place:
        return 3
    total = total_knockout_rounds(bracket_size)
    if total == 0 or not 1 <= round_index <= total:
        return 1
    remaining = bracket_size >> (round_index - 1)
    if remaining == 2:
        return 5
    if remaining == 4:
        return 3
    if remaining == 8:
        return 2
    return 1


@dataclass(frozen=True, slots=True)
class MatchMvpResult:
    """单局权威问鼎之星（MVP）评定结果。"""

    player_id: int
    team_index: int
    score: int
    damage: int
    healing: int
    controls: int


def compute_match_mvp(settlements: Iterable[Message], winner_team_index: int) -> MatchMvpResult | None:
    """基于 BattleSettlementData 权威累计统计确定性评定本局 MVP（与 Go/Java 逐条对齐）。"""
    best: MatchMvpResult | None = None
    best_win = False
    best_alive = False
    best_contrib = 0
    for s in settlements:
        if s is None:
            continue
        pid = int(getattr(s, "player_id", 0))
        if pid == 0:
            continue
        dmg = int(getattr(s, "total_damage_dealt", 0))
        heal = int(getattr(s, "total_healing_done", 0))
        ctrl = int(getattr(s, "total_controls_landed", 0))
        alive = not bool(getattr(s, "is_dead", False)) and not bool(getattr(s, "fled", False))
        team_idx = int(getattr(s, "player_team_index", 0))
        on_win = winner_team_index >= 0 and team_idx == winner_team_index
        raw = dmg // 100 + heal // 80 + ctrl * 60
        if alive:
            raw += 120
        if on_win:
            raw += 180
        score = min(raw, 100_000)
        contrib = dmg + heal
        cand = MatchMvpResult(
            player_id=pid,
            team_index=team_idx,
            score=score,
            damage=dmg,
            healing=heal,
            controls=ctrl,
        )
        if (
            best is None
            or cand.score > best.score
            or (cand.score == best.score and contrib > best_contrib)
            or (cand.score == best.score and contrib == best_contrib and on_win and not best_win)
            or (cand.score == best.score and contrib == best_contrib and on_win == best_win and alive and not best_alive)
            or (
                cand.score == best.score
                and contrib == best_contrib
                and on_win == best_win
                and alive == best_alive
                and cand.player_id < best.player_id
            )
        ):
            best = cand
            best_win = on_win
            best_alive = alive
            best_contrib = contrib
    return best


# -- 配置目录（读取 ConfigTables.TournamentRule / TournamentReward，无表时回落默认首测目录）------------


@dataclass(frozen=True, slots=True)
class TournamentRuleSpec:
    id: int = 1
    rule_version: int = 4
    enabled: bool = True
    battle_config_id: int = 5
    battle_team_size: int = 3
    roster_max_size: int = 4
    min_level: int = 15
    registration_days: int = 42
    qualifier_days: int = 7
    knockout_days: int = 2
    settle_display_days: int = 5
    qualifier_max_matches: int = 6
    participation_min_matches: int = 2
    knockout_max_teams: int = 16
    knockout_round_timeout_seconds: int = 14400
    qualifier_win_points: int = 3
    qualifier_draw_points: int = 1
    qualifier_loss_points: int = 0
    invite_ttl_seconds: int = 259200
    bo3_top4_enabled: bool = True
    intermission_seconds: int = 60
    public_knockout_replay: bool = True
    warmup_spar_enabled: bool = True
    prediction_enabled: bool = True
    prediction_reward_min_hits: int = 2
    third_place_match_enabled: bool = True
    leyline_ban_enabled: bool = True
    skill_ban_slots_per_team: int = 3


@dataclass(frozen=True, slots=True)
class TournamentRewardSpec:
    id: int
    tier_kind: int
    min_rank: int
    max_rank: int
    gold_amount: int
    items: tuple[tuple[int, int], ...]
    title_code: str = ""
    badge_code: str = ""
    mail_title: str = ""
    mail_body: str = ""


def required_reward_tiers(rule: TournamentRuleSpec) -> set[int]:
    """按规则返回必须在 TournamentReward 表中存在的档位（淘汰赛规模/季军战/神机竞猜开关决定）。"""
    tiers = {REWARD_TIER_CHAMPION, REWARD_TIER_RUNNER_UP, REWARD_TIER_PARTICIPANT, REWARD_TIER_CHEER}
    if rule.knockout_max_teams >= 4:
        tiers.add(REWARD_TIER_TOP4)
    if rule.knockout_max_teams >= 8:
        tiers.add(REWARD_TIER_TOP8)
    if rule.knockout_max_teams >= 16:
        tiers.add(REWARD_TIER_TOP16)
    if rule.third_place_match_enabled:
        tiers.add(REWARD_TIER_THIRD_PLACE)
    if rule.prediction_enabled:
        tiers.add(REWARD_TIER_PREDICTION)
    return tiers


def _engine_round_limit(tables, battle_config_id: int) -> int:
    """与战斗节点同一换算：表里直接给的优先，否则按时限折成 6 秒一回合，都没有就是 300。"""
    dungeon = tables["Dungeon"].get(battle_config_id) if "Dungeon" in tables.tables else None
    if dungeon is None:
        return 300
    return int(dungeon.round_limit) or -(-int(dungeon.time_limit) * 1000 // 6000) or 300


def reward_mail_text(tier_id: int) -> tuple[str, str]:
    """领奖邮件标题与正文的配表令牌，结算时写进奖励行；客户端按当前语种查自己的语言包，服务端不下发文字。"""
    return (
        encode_table("TournamentReward", tier_id, "mail_title"),
        encode_table("TournamentReward", tier_id, "mail_body"),
    )


class TournamentCatalog:
    """不可变锦标赛规则与奖励目录，支持从 ConfigTables 加载并做边界校验。"""

    def __init__(
        self, rule: TournamentRuleSpec, rewards: tuple[TournamentRewardSpec, ...], *, round_limit: int = 300
    ) -> None:
        self.round_limit = round_limit  # 引擎给这个战斗模板定的回合上限，回合打满的胜负要改判
        if rule.battle_config_id == 0:
            raise ValueError("tournament: battle_config_id must be > 0")
        if not 1 <= rule.battle_team_size <= 5:
            raise ValueError(f"tournament: battle_team_size={rule.battle_team_size} out of [1,5]")
        if not rule.battle_team_size <= rule.roster_max_size <= 7:
            raise ValueError(f"tournament: roster_max_size={rule.roster_max_size} invalid")
        if min(rule.registration_days, rule.qualifier_days, rule.knockout_days, rule.settle_display_days) <= 0:
            raise ValueError("tournament: all four stage durations must be > 0 days")
        if rule.qualifier_max_matches <= 0:
            raise ValueError("tournament: qualifier_max_matches must be > 0")
        # 名次序键里积分、胜场、平局各占 8 位（standings_key）：打满场次也得放得下，否则不同战绩编成同一个键
        per_match = max(rule.qualifier_win_points, rule.qualifier_draw_points, rule.qualifier_loss_points)
        if rule.qualifier_max_matches > 255 or rule.qualifier_max_matches * per_match > 255:
            raise ValueError(
                f"tournament: qualifier_max_matches={rule.qualifier_max_matches} with up to {per_match} points "
                "per match overflows the 8-bit standings key fields (max 255)"
            )
        if rule.knockout_max_teams not in (2, 4, 8, 16):
            raise ValueError(f"tournament: knockout_max_teams={rule.knockout_max_teams} invalid")
        if rule.knockout_round_timeout_seconds <= 0:
            raise ValueError("tournament: knockout_round_timeout_seconds must be > 0")
        if not 0 <= rule.skill_ban_slots_per_team <= 3:
            raise ValueError(f"tournament: skill_ban_slots_per_team={rule.skill_ban_slots_per_team} out of [0,3]")
        self.rule = rule
        seen: set[int] = set()
        ordered = sorted((r for r in rewards if r.id > 0), key=lambda r: r.id)
        for row in ordered:
            if row.id in seen:
                raise ValueError(f"tournament: duplicate TournamentReward id={row.id}")
            seen.add(row.id)
            # 领奖邮件只下发指向这两格的令牌，配表空着玩家会收到一封没字的信
            if not row.mail_title or not row.mail_body:
                raise ValueError(f"tournament: TournamentReward id={row.id} mail_title and mail_body must not be empty")
        self.ordered_rewards: tuple[TournamentRewardSpec, ...] = tuple(ordered)
        self.rewards_by_id: dict[int, TournamentRewardSpec] = {r.id: r for r in ordered}
        by_tier: dict[int, list[TournamentRewardSpec]] = {}
        for r in ordered:
            by_tier.setdefault(r.tier_kind, []).append(r)
        self.rewards_by_tier: dict[int, tuple[TournamentRewardSpec, ...]] = {
            k: tuple(v) for k, v in by_tier.items()
        }
        # 奖励只认权威表：规则会发的档位缺行即构造失败（fail-closed），绝不用代码常量补发
        missing = sorted(t for t in required_reward_tiers(rule) if t not in self.rewards_by_tier)
        if missing:
            raise ValueError(f"tournament: TournamentReward missing required tier_kind={missing}")

    @classmethod
    def from_tables(cls, tables) -> TournamentCatalog:
        source = tables if tables is not None else _default_config_tables()
        if (
            source is None
            or "TournamentRule" not in source.tables
            or "TournamentReward" not in source.tables
        ):
            raise ValueError("tournament: TournamentRule/TournamentReward table is missing")
        tables = source
        row = tables["TournamentRule"].get(1)
        if row is None:
            raise ValueError("tournament: TournamentRule id=1 is missing")
        rule = TournamentRuleSpec(
            id=int(row.id),
            rule_version=int(row.rule_version),
            enabled=bool(row.enabled),
            battle_config_id=int(row.battle_config_id),
            battle_team_size=int(row.battle_team_size),
            roster_max_size=int(row.roster_max_size),
            min_level=int(row.min_level),
            registration_days=int(row.registration_days),
            qualifier_days=int(row.qualifier_days),
            knockout_days=int(row.knockout_days),
            settle_display_days=int(row.settle_display_days),
            qualifier_max_matches=int(row.qualifier_max_matches),
            participation_min_matches=int(row.participation_min_matches),
            knockout_max_teams=int(row.knockout_max_teams),
            knockout_round_timeout_seconds=int(row.knockout_round_timeout_seconds),
            qualifier_win_points=int(row.qualifier_win_points),
            qualifier_draw_points=int(row.qualifier_draw_points),
            qualifier_loss_points=int(row.qualifier_loss_points),
            invite_ttl_seconds=int(row.invite_ttl_seconds),
            bo3_top4_enabled=bool(getattr(row, "bo3_top4_enabled", True)),
            intermission_seconds=int(getattr(row, "intermission_seconds", DEFAULT_INTERMISSION_SEC)) or DEFAULT_INTERMISSION_SEC,
            public_knockout_replay=bool(getattr(row, "public_knockout_replay", True)),
            warmup_spar_enabled=bool(getattr(row, "warmup_spar_enabled", True)),
            prediction_enabled=bool(getattr(row, "prediction_enabled", True)),
            prediction_reward_min_hits=int(getattr(row, "prediction_reward_min_hits", 2)) or 2,
            third_place_match_enabled=bool(getattr(row, "third_place_match_enabled", True)),
            leyline_ban_enabled=bool(getattr(row, "leyline_ban_enabled", True)),
            skill_ban_slots_per_team=int(getattr(row, "skill_ban_slots_per_team", 3)),
        )
        rewards: list[TournamentRewardSpec] = []
        for r in tables["TournamentReward"].rows():
            pairs = tuple(
                (int(iid), int(cnt))
                for iid, cnt in zip(r.item_ids, r.item_counts)
                if int(iid) > 0 and int(cnt) > 0
            )
            rewards.append(
                TournamentRewardSpec(
                    id=int(r.id),
                    tier_kind=int(r.tier_kind),
                    min_rank=int(r.min_rank),
                    max_rank=int(r.max_rank),
                    gold_amount=int(r.gold_amount),
                    items=pairs,
                    title_code=str(r.title_code),
                    badge_code=str(r.badge_code),
                    mail_title=str(r.mail_title),
                    mail_body=str(r.mail_body),
                )
            )
        return cls(rule, tuple(rewards), round_limit=_engine_round_limit(source, rule.battle_config_id))

    def reward_for_placement(self, final_rank: int, qualifier_played: int) -> TournamentRewardSpec | None:
        if final_rank == 3 and self.rule.third_place_match_enabled:
            rows = self.rewards_by_tier.get(REWARD_TIER_THIRD_PLACE)
            if rows:
                return rows[0]
        if final_rank > 0:
            for row in self.ordered_rewards:
                if row.tier_kind == REWARD_TIER_THIRD_PLACE and not self.rule.third_place_match_enabled:
                    continue
                if row.min_rank > 0 and row.min_rank <= final_rank <= row.max_rank:
                    return row
        if qualifier_played >= self.rule.participation_min_matches:
            rows = self.rewards_by_tier.get(REWARD_TIER_PARTICIPANT)
            if rows:
                return rows[0]
        return None

    def cheer_reward(self) -> TournamentRewardSpec | None:
        rows = self.rewards_by_tier.get(REWARD_TIER_CHEER)
        return rows[0] if rows else None

    def prediction_reward(self) -> TournamentRewardSpec | None:
        rows = self.rewards_by_tier.get(REWARD_TIER_PREDICTION)
        if rows:
            return rows[0]
        return None
