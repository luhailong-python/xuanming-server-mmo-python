"""青云游历手记（526-529）与活动 UI 低打扰种草聚合单测（对齐 C++ 权威规则）。"""

from __future__ import annotations

import asyncio

from xuanming.data import ConfigTables, PlayerRowCodec, SqlitePlayerStore
from xuanming.data.asset_inventory import INVALID, balance
from xuanming.data.id_segments import IdSegments
from xuanming.nodes.scene import SceneNode
from xuanming.nodes.battle_settlement import BattleSettlement
from xuanming.nodes.scene_activity import Activities
from xuanming.nodes.scene_appearance import SceneAppearance
from xuanming.nodes.scene_assets import SceneAssets
from xuanming.nodes.scene_mission import Missions
from xuanming.nodes.scene_spirit_shop import SceneSpiritShop
from xuanming.nodes.scene_travel_pass import (
    ACTIVITY_ID_APPEARANCE_SHOWCASE,
    ACTIVITY_ID_SPIRIT_SHOP_SHOWCASE,
    ACTIVITY_ID_TRAVEL_PASS,
    COSMETIC_SLOT_FRAME,
    COSMETIC_SLOT_TITLE,
    CURRENCY_BIND_DIAMOND,
    CURRENCY_DIAMOND,
    CURRENCY_GOLD,
    ENTRY_KIND_APPEARANCE_SHOWCASE,
    ENTRY_KIND_SPIRIT_SHOP_SHOWCASE,
    ENTRY_KIND_TRAVEL_PASS,
    MAX_PASS_RECORDS,
    TRAVEL_PASS_ALREADY_UNLOCKED,
    TRAVEL_PASS_BAG_FULL,
    TRAVEL_PASS_COSMETIC_NOT_OWNED,
    TRAVEL_PASS_CURRENCY_NOT_ENOUGH,
    TRAVEL_PASS_NOT_REACHED,
    TRAVEL_PASS_PREMIUM_REQUIRED,
    TRAVEL_PASS_NOT_OPEN,
    TRAVEL_PASS_PRICE_CHANGED,
    TRAVEL_PASS_UNAVAILABLE,
    SceneTravelPass,
    evaluate_battle_points,
    grant_bonus_cosmetic,
    is_valid_cosmetic_key,
    validate_comp,
)
from xuanming.protocol import Protocol

# 2026-11-26 00:00:00 UTC（处于 202601 期开放窗口内）
_NOW_MS = 1_795_564_800_000


async def _make_harness(tmp_path, *, diamond: int = 300, bind_diamond: int = 5000, clock_box=None):
    protocol = Protocol()
    tables = ConfigTables()
    db_path = tmp_path / "scene_travel_pass.sqlite"
    store = SqlitePlayerStore(db_path)
    rows = PlayerRowCodec(protocol)
    emitted_audits = []
    tx_seq = iter(range(910_000, 999_999))

    async def emit_audit(entry):
        emitted_audits.append(entry)

    async def alloc_tx():
        return next(tx_seq)

    info = protocol.message("NodeInfo", node_id=1, node_type=3, zone_id=1, node_uuid="scene-travel-pass")
    scene = SceneNode(protocol, info, store, rows, lambda *args, **kwargs: None)
    scene.tables = tables
    scene.create(protocol.message("CreateSceneRequest", config_id=1, scene_id=1))
    assets = SceneAssets(
        scene,
        tables,
        allow_gm=True,
        allocate_item_id=IdSegments.local(db_path, "item"),
        emit_audit=emit_audit,
        allocate_tx_id=alloc_tx,
        anomaly_journal_path=tmp_path / "anomaly.json",
    )
    await assets.anomaly.start()
    assets.register_client_handlers()
    scene.assets = assets

    clock_val = clock_box if clock_box is not None else [_NOW_MS]
    tp = SceneTravelPass(scene, tables, assets, clock=lambda: clock_val[0])
    tp.register()
    scene.travel_pass = tp
    scene.appearance = SceneAppearance(scene, tables, assets)
    scene.spirit_shop = SceneSpiritShop(scene, tables, assets, now_ms=lambda: clock_val[0])

    missions = Missions(scene, tables, assets, clock=lambda: clock_val[0])
    activities = Activities(missions, clock=lambda: clock_val[0])
    activities.register()

    enter_req = protocol.message(
        "PlayerEnterGameNodeRequest",
        player_id=2001,
        scene_id=1,
        home_zone_id=1,
        owner_epoch=1,
        session_id=1,
        login_generation=1,
        owner_revision=1,
    )
    await scene.enter(enter_req, "gate-test")
    player = scene.locations[2001].players[2001]
    data = scene.rows.assemble(player.snapshot)
    if diamond:
        assert assets.add_currency(data, CURRENCY_DIAMOND, diamond) == 0
    if bind_diamond:
        assert assets.add_currency(data, CURRENCY_BIND_DIAMOND, bind_diamond) == 0
    await scene.commit_player_data(player, data)
    return protocol, tables, scene, assets, tp, player, emitted_audits


async def _dispatch(scene: SceneNode, player, method: str, request):
    route = next(
        r for r in scene.protocol.routes.values()
        if r.service == "SceneActivityClientPlayer" and r.method == method
    )
    handler = scene._handlers["SceneActivityClientPlayer"][method]
    world = scene.locations[player.player_id]
    res = handler(world, player, route, request)
    if asyncio.iscoroutine(res):
        res = await res
    return res


def test_travel_pass_tables_and_battle_rules(tmp_path):
    async def run():
        protocol, tables, scene, assets, tp, player, _ = await _make_harness(tmp_path)
        assert tp.validate_tables() is True
        assert is_valid_cosmetic_key("frame_travel_qingyun_s1")
        assert is_valid_cosmetic_key("title_travel_qingyun_s1")
        assert not is_valid_cosmetic_key("bad_key")
        assert not is_valid_cosmetic_key("frame_")

        season, _ = tp._resolve_season(1)
        assert season is not None
        assert season.premium_price == 180
        assert season.max_points == 300
        assert len(season.tiers) == 10

        # 常规 PVE 胜 +20，高难 PVE 胜 +30，PVP 有效负场 +15，逃跑/挂机 0
        s_pve = protocol.message("BattleSettlementData", battle_id=10, player_id=2001, match_mode=4, battle_difficulty=1, outcome=1, player_team_index=0, total_rounds=4)
        assert evaluate_battle_points(season, s_pve) == 20
        s_hard = protocol.message("BattleSettlementData", battle_id=11, player_id=2001, match_mode=4, battle_difficulty=2, outcome=1, player_team_index=0, total_rounds=5)
        assert evaluate_battle_points(season, s_hard) == 30
        s_pvp_qual = protocol.message(
            "BattleSettlementData", battle_id=12, player_id=2001, match_mode=3, outcome=2, player_team_index=0, total_rounds=4,
            manual_action_rounds=2, effective_combat_contribution=True,
        )
        assert evaluate_battle_points(season, s_pvp_qual) == 15
        s_pvp_afk = protocol.message(
            "BattleSettlementData", battle_id=13, player_id=2001, match_mode=3, outcome=2, player_team_index=0, total_rounds=4,
            manual_action_rounds=1, effective_combat_contribution=True,
        )
        assert evaluate_battle_points(season, s_pvp_afk) == 0
        # participated 只有正式排位才填：易势、技能克隆、帮战胜局照给；帮战胜局与普通 PVE 同档；排位没有有效参与不给。
        win = dict(battle_id=15, player_id=2001, outcome=1, player_team_index=0, total_rounds=4)
        for mode, ranked, participated, points in (
            (8, False, False, 30), (13, False, False, 30), (9, False, False, 20), (10, False, False, 20),
            (7, True, True, 30), (7, True, False, 0),
        ):
            settled = protocol.message("BattleSettlementData", match_mode=mode, competitive_ranked=ranked,
                                       participated=participated, **win)
            assert evaluate_battle_points(season, settled) == points, mode
        s_fled = protocol.message("BattleSettlementData", battle_id=14, player_id=2001, match_mode=4, battle_difficulty=2, outcome=1, player_team_index=0, total_rounds=5, fled=True)
        assert evaluate_battle_points(season, s_fled) == 0

    asyncio.run(run())


def test_play_first_buy_later_bound_rewards_and_never_expires(tmp_path):
    async def run():
        clock_box = [_NOW_MS]
        protocol, tables, scene, assets, tp, player, audits = await _make_harness(
            tmp_path, diamond=200, bind_diamond=9999, clock_box=clock_box,
        )
        # 先玩：打 10 场高难 PVE 胜直接满 300 点
        data = scene.rows.assemble(player.snapshot)
        s_hard = protocol.message("BattleSettlementData", battle_id=20, player_id=2001, match_mode=4, battle_difficulty=2, outcome=1, player_team_index=0, total_rounds=5)
        for _ in range(10):
            tp.apply_battle_credit(data, s_hard, clock_box[0])
        await scene.commit_player_data(player, data)

        # 查第 1 期状态：300/300，10 档免费可领，10 档典藏待解锁可补领，不混淆绑定灵石（满档后自动切到第 2 期）
        st = await _dispatch(scene, player, "GetTravelPassState", protocol.message("GetTravelPassStateRequest", pass_id=1))
        assert st.error_message.id == 0
        assert st.snapshot.pass_id == 1
        assert st.snapshot.active_pass_id == 2
        assert len(st.snapshot.bookshelf) == 6
        assert st.snapshot.progress_points == 300
        assert st.snapshot.claimable_free_count == 10
        assert st.snapshot.claimable_premium_count == 0
        assert st.snapshot.retroactive_premium_count == 10
        assert st.snapshot.diamond_balance == 200
        assert st.snapshot.bind_diamond_balance == 9999

        # 查活动目录：出现游历手记(有红点) + 两张低打扰种草卡(无红点)
        act = await _dispatch(scene, player, "GetActivityList", protocol.message("GetActivityListRequest"))
        by_id = {a.activity_id: a for a in act.activities}
        assert ACTIVITY_ID_TRAVEL_PASS in by_id
        card = by_id[ACTIVITY_ID_TRAVEL_PASS]
        assert card.entry_kind == ENTRY_KIND_TRAVEL_PASS
        assert card.has_claimable_reward is True
        # 名称、说明只发令牌：卡片跟着在研的第 2 期，可领档数是整个书架的合计。
        assert card.name == "@@i18n:tbl:TravelPassSeason:2:name"
        assert (card.description, card.definition_key) == ("@@i18n:202196|10", "activity.travel_pass.2")
        assert [(r.item_config_id, r.count) for r in card.rewards] == [(3405, 1), (3402, 2)]
        assert ACTIVITY_ID_APPEARANCE_SHOWCASE in by_id
        assert by_id[ACTIVITY_ID_APPEARANCE_SHOWCASE].entry_kind == ENTRY_KIND_APPEARANCE_SHOWCASE
        assert by_id[ACTIVITY_ID_APPEARANCE_SHOWCASE].has_claimable_reward is False
        assert ACTIVITY_ID_SPIRIT_SHOP_SHOWCASE in by_id
        assert by_id[ACTIVITY_ID_SPIRIT_SHOP_SHOWCASE].entry_kind == ENTRY_KIND_SPIRIT_SHOP_SHOWCASE
        assert by_id[ACTIVITY_ID_SPIRIT_SHOP_SHOWCASE].has_claimable_reward is False
        assert by_id[ACTIVITY_ID_SPIRIT_SHOP_SHOWCASE].completion_limit == 300

        # 未解锁领典藏档被拒
        bad_prem = await _dispatch(
            scene, player, "ClaimTravelPassReward",
            protocol.message("ClaimTravelPassRewardRequest", client_request_id=101, pass_id=1, tier_index=1, premium_track=True),
        )
        assert bad_prem.error_message.id == TRAVEL_PASS_PREMIUM_REQUIRED

        # 报价防呆：错价被拒
        bad_price = await _dispatch(
            scene, player, "UnlockTravelPassPremium",
            protocol.message(
                "UnlockTravelPassPremiumRequest",
                client_request_id=102, pass_id=1, expected_currency_type=1, expected_price=100, expected_config_revision=1,
            ),
        )
        assert bad_price.error_message.id == TRAVEL_PASS_PRICE_CHANGED

        # 正确解锁典藏（扣 180 真实灵石，绑定灵石丝毫不动）
        unlock_req = protocol.message(
            "UnlockTravelPassPremiumRequest",
            client_request_id=103, pass_id=1, expected_currency_type=1, expected_price=180, expected_config_revision=1,
        )
        unlock_res = await _dispatch(scene, player, "UnlockTravelPassPremium", unlock_req)
        assert unlock_res.error_message.id == 0
        assert unlock_res.replayed is False
        assert unlock_res.snapshot.premium_unlocked is True
        assert unlock_res.snapshot.diamond_balance == 20
        assert unlock_res.snapshot.bind_diamond_balance == 9999
        assert unlock_res.snapshot.claimable_premium_count == 10

        # 同幂等键重放不二次扣灵石
        replay = await _dispatch(scene, player, "UnlockTravelPassPremium", unlock_req)
        assert replay.error_message.id == 0
        assert replay.replayed is True
        assert replay.snapshot.diamond_balance == 20

        # 换键重复买被拒
        dup = await _dispatch(
            scene, player, "UnlockTravelPassPremium",
            protocol.message(
                "UnlockTravelPassPremiumRequest",
                client_request_id=104, pass_id=1, expected_currency_type=1, expected_price=180, expected_config_revision=1,
            ),
        )
        assert dup.error_message.id == TRAVEL_PASS_ALREADY_UNLOCKED

        # 模拟活动窗口早已过期（2099 年）：已解锁典藏永不过期，仍可一键领完全部 20 轨奖励！
        clock_box[0] = 4_000_000_000_000
        claim_all = await _dispatch(
            scene, player, "ClaimTravelPassReward",
            protocol.message("ClaimTravelPassRewardRequest", client_request_id=201, pass_id=1, tier_index=0),
        )
        assert claim_all.error_message.id == 0
        assert claim_all.claimed_count == 20
        assert claim_all.snapshot.claimable_free_count == 0
        assert claim_all.snapshot.claimable_premium_count == 0
        # 所有游历手记发放道具必须 bound=True 且份数严格对齐配表
        tp_item_ids = {3401, 3402, 3403, 3405, 3406, 3407, 3408}
        tp_items = [item for item in claim_all.bag.items if item.config_id in tp_item_ids]
        assert len(tp_items) > 0
        assert all(item.bound for item in tp_items)
        by_cfg = {}
        for item in tp_items:
            by_cfg[item.config_id] = by_cfg.get(item.config_id, 0) + item.count
        assert by_cfg[3401] == 1   # 改名卡
        assert by_cfg[3402] == 2   # 角色形象卡
        assert by_cfg[3403] == 12  # 重铸砂（免费6+典藏6）
        assert by_cfg[3405] == 3   # 定星保底符（免费1+典藏2）
        assert by_cfg[3406] == 25  # 悟道残页
        assert by_cfg[3407] == 1   # 绝学残卷
        assert by_cfg[3408] == 1   # 天工秘墨
        # 银两正确到账（免费 38000 + 典藏 10000 = 48000）
        after_data = scene.rows.assemble(player.snapshot)
        assert balance(after_data, CURRENCY_GOLD) == 48_000

        # 领完后活动目录游历手记不再有红点
        act2 = await _dispatch(scene, player, "GetActivityList", protocol.message("GetActivityListRequest"))
        by_id2 = {a.activity_id: a for a in act2.activities}
        assert by_id2[ACTIVITY_ID_TRAVEL_PASS].has_claimable_reward is False

        # 零战力纪念头像框与称谓佩戴/卸下
        eq1 = await _dispatch(
            scene, player, "EquipTravelPassCosmetic",
            protocol.message("EquipTravelPassCosmeticRequest", cosmetic_slot=COSMETIC_SLOT_FRAME, cosmetic_key="frame_travel_qingyun_s1"),
        )
        assert eq1.error_message.id == 0
        assert eq1.snapshot.equipped_frame_key == "frame_travel_qingyun_s1"

        eq_bad = await _dispatch(
            scene, player, "EquipTravelPassCosmetic",
            protocol.message("EquipTravelPassCosmeticRequest", cosmetic_slot=COSMETIC_SLOT_TITLE, cosmetic_key="title_not_owned"),
        )
        assert eq_bad.error_message.id == TRAVEL_PASS_COSMETIC_NOT_OWNED

        eq2 = await _dispatch(
            scene, player, "EquipTravelPassCosmetic",
            protocol.message("EquipTravelPassCosmeticRequest", cosmetic_slot=COSMETIC_SLOT_TITLE, cosmetic_key="title_travel_qingyun_s1"),
        )
        assert eq2.error_message.id == 0
        assert eq2.snapshot.equipped_title_key == "title_travel_qingyun_s1"

        unequip = await _dispatch(
            scene, player, "EquipTravelPassCosmetic",
            protocol.message("EquipTravelPassCosmeticRequest", cosmetic_slot=COSMETIC_SLOT_FRAME, cosmetic_key=""),
        )
        assert unequip.error_message.id == 0
        assert unequip.snapshot.equipped_frame_key == ""

    asyncio.run(run())


def test_bind_diamond_never_pays_for_premium_and_zero_key_rejected(tmp_path):
    async def run():
        protocol, _, scene, _, _, player, _ = await _make_harness(tmp_path, diamond=100, bind_diamond=50_000)
        # 真实灵石 100 < 180，即使绑定灵石有 50,000 也严禁扣款
        res = await _dispatch(
            scene, player, "UnlockTravelPassPremium",
            protocol.message(
                "UnlockTravelPassPremiumRequest",
                client_request_id=301, pass_id=1, expected_currency_type=1, expected_price=180, expected_config_revision=1,
            ),
        )
        assert res.error_message.id == TRAVEL_PASS_CURRENCY_NOT_ENOUGH

        # client_request_id == 0 必须拒
        zero_req = await _dispatch(
            scene, player, "UnlockTravelPassPremium",
            protocol.message(
                "UnlockTravelPassPremiumRequest",
                client_request_id=0, pass_id=1, expected_currency_type=1, expected_price=180, expected_config_revision=1,
            ),
        )
        assert zero_req.error_message.id == INVALID

        # 未达档位领取被拒
        unreached = await _dispatch(
            scene, player, "ClaimTravelPassReward",
            protocol.message("ClaimTravelPassRewardRequest", client_request_id=302, pass_id=1, tier_index=1, premium_track=False),
        )
        assert unreached.error_message.id == TRAVEL_PASS_NOT_REACHED

    asyncio.run(run())


def test_bookshelf_select_active_pass_and_single_active_credit(tmp_path):
    async def run():
        clock_box = [_NOW_MS]
        protocol, _, scene, _, tp, player, _ = await _make_harness(tmp_path, diamond=500, clock_box=clock_box)
        sel = await _dispatch(
            scene, player, "SelectActiveTravelPass",
            protocol.message("SelectActiveTravelPassRequest", pass_id=3),
        )
        assert sel.error_message.id == 0
        assert sel.snapshot.active_pass_id == 3
        assert sel.snapshot.pass_id == 3
        assert len(sel.snapshot.bookshelf) == 6

        data = scene.rows.assemble(player.snapshot)
        s_pve = protocol.message(
            "BattleSettlementData", battle_id=99, player_id=2001, match_mode=4,
            battle_difficulty=1, outcome=1, player_team_index=0, total_rounds=4,
        )
        assert tp.apply_battle_credit(data, s_pve, clock_box[0]) == 20
        await scene.commit_player_data(player, data)

        st3 = await _dispatch(scene, player, "GetTravelPassState", protocol.message("GetTravelPassStateRequest", pass_id=3))
        st1 = await _dispatch(scene, player, "GetTravelPassState", protocol.message("GetTravelPassStateRequest", pass_id=1))
        assert st3.snapshot.progress_points == 20
        assert st1.snapshot.progress_points == 0

    asyncio.run(run())


def test_table_rules_that_keep_player_records_bounded(tmp_path):
    async def run():
        _, tables, _, _, tp, _, _ = await _make_harness(tmp_path)
        seasons, tiers = tables["TravelPassSeason"].rows(), tables["TravelPassTier"].rows()

        class _Rows:
            def __init__(self, rows):
                self._rows = tuple(rows)

            def rows(self):
                return self._rows

            def get(self, key):
                return next((row for row in self._rows if row.id == key), None)

        def patched(season_rows, tier_rows):
            fake = {"TravelPassSeason": _Rows(season_rows), "TravelPassTier": _Rows(tier_rows)}
            tp._table = lambda name: fake.get(name) or tables[name]
            return tp.validate_tables()

        def changed(row, **fields):
            copy = type(row).FromString(row.SerializeToString())
            for key, value in fields.items():
                setattr(copy, key, value)
            return copy

        assert patched(seasons, tiers) is True
        # 档位 id 固定为「期次 × 100 + 序号」；序号只到 32；点数要求严格递增；档位不能指向没有的期次。
        assert patched(seasons, (changed(tiers[0], id=199), *tiers[1:])) is False
        assert patched(seasons, (*tiers, changed(tiers[9], id=133, tier_index=33, required_points=300))) is False
        assert patched(seasons, (tiers[0], changed(tiers[1], required_points=tiers[0].required_points), *tiers[2:])) is False
        assert patched(seasons, (*tiers, changed(tiers[0], id=9901, pass_id=99))) is False
        # 停用的期次也算进行数：每个玩家每期留一条进度，表里超过上限就会有人记不下。
        extra_ids = range(100, 100 + MAX_PASS_RECORDS - len(seasons) + 1)
        extra_seasons = [changed(seasons[0], id=pass_id, enabled=0) for pass_id in extra_ids]
        extra_tiers = [changed(tiers[0], id=pass_id * 100 + 1, pass_id=pass_id) for pass_id in extra_ids]
        assert patched((*seasons, *extra_seasons[:-1]), (*tiers, *extra_tiers[:-1])) is True
        assert patched((*seasons, *extra_seasons), (*tiers, *extra_tiers)) is False

    asyncio.run(run())


def test_bonus_frame_is_granted_once_per_plan():
    comp = Protocol().message("PlayerTravelPassComp")
    assert grant_bonus_cosmetic(comp, 1, "frame_lightcard_s1")
    first = comp.SerializeToString()
    # 再开同一个套餐（哪怕策划给它换了框）不再送。
    assert grant_bonus_cosmetic(comp, 1, "frame_lightcard_s2")
    assert comp.SerializeToString() == first
    # 别的套餐送同一个框：只置位，不多一个键。
    assert grant_bonus_cosmetic(comp, 64, "frame_lightcard_s1")
    assert list(comp.bonus_cosmetic_keys) == ["frame_lightcard_s1"]
    assert comp.bonus_frame_granted_plan_mask == 1 | 1 << 63 and comp.pass_revision == 2
    assert validate_comp(comp) is None
    # 越界套餐、非法键：不改组件。
    assert not grant_bonus_cosmetic(comp, 65, "frame_x") and not grant_bonus_cosmetic(comp, 2, "bad")
    # 键比送过的套餐多，就是存档坏了。
    comp.bonus_cosmetic_keys.extend(["frame_a", "frame_b"])
    assert validate_comp(comp) is not None


def test_broken_save_is_reported_and_defers_the_settlement(tmp_path):
    async def run():
        protocol, tables, scene, assets, tp, player, _ = await _make_harness(tmp_path, diamond=500)
        data = scene.rows.assemble(player.snapshot)
        data.travel_pass.bonus_cosmetic_keys.append("frame_ghost")
        await scene.commit_player_data(player, data)

        state = await _dispatch(scene, player, "GetTravelPassState", protocol.message("GetTravelPassStateRequest"))
        assert state.error_message.id == TRAVEL_PASS_UNAVAILABLE
        assert not state.snapshot.available and not state.snapshot.tiers

        settlement = BattleSettlement(scene, tables, assets, Missions(scene, tables, assets))
        win = protocol.message(
            "BattleSettlementData", battle_id=31, player_id=2001, match_mode=4, outcome=1, player_team_index=0,
            total_rounds=4, health=10, mana=10,
        )
        assert await settlement.apply(player, data, win) is False
        # 不积点的对局（没打赢的 PVE）不看手记存档，照常结算。
        win.battle_id, win.outcome = 32, 2
        assert await settlement.apply(player, data, win) is True

    asyncio.run(run())


def test_gift_price_window_and_expired_season_keeps_unlocked_progress(tmp_path):
    async def run():
        protocol, tables, scene, _, tp, player, _ = await _make_harness(tmp_path, diamond=500)
        assert tp.premium_gift_price_diamond(1, _NOW_MS) == 180
        assert tp.premium_gift_price_diamond(99, _NOW_MS) == 0

        data = scene.rows.assemble(player.snapshot)
        assert tp.grant_premium_from_gift(data, 0, _NOW_MS) == (INVALID, False)
        assert tp.grant_premium_from_gift(data, 99, _NOW_MS) == (TRAVEL_PASS_NOT_OPEN, False)
        assert tp.grant_premium_from_gift(data, 1, _NOW_MS) == (0, False)
        assert tp.grant_premium_from_gift(data, 1, _NOW_MS) == (0, True)

        # 第 1 期停售之后：不能再送、不能再买，但已解锁的没满点仍可推点；别人的书架上就没有它了。
        row = type(tables["TravelPassSeason"].get(1)).FromString(tables["TravelPassSeason"].get(1).SerializeToString())
        row.ends_at_ms = _NOW_MS
        rows = (row, *tables["TravelPassSeason"].rows()[1:])

        class _Seasons:
            @staticmethod
            def rows():
                return rows

            @staticmethod
            def get(key):
                return next((item for item in rows if item.id == key), None)

        tp._table = lambda name: _Seasons if name == "TravelPassSeason" else tables[name]
        assert tp.premium_gift_price_diamond(1, _NOW_MS) == 0
        win = protocol.message(
            "BattleSettlementData", battle_id=41, player_id=2001, match_mode=4, outcome=1, player_team_index=0, total_rounds=4,
        )
        assert tp.apply_battle_credit(data, win, _NOW_MS) == 20
        assert data.travel_pass.active_pass_id == 1
        fresh = protocol.message("player_database")
        assert tp.apply_battle_credit(fresh, win, _NOW_MS) == 20
        assert fresh.travel_pass.active_pass_id == 2

        assert tp.revoke_premium_from_chargeback(data, 1) is True
        assert tp.revoke_premium_from_chargeback(data, 0) is False
        assert not data.travel_pass.seasons[0].premium_unlocked

    asyncio.run(run())
