"""Batch B4（激励视频 4 槽合规扩容 + M-7 幻境每局限 1 次 + 神秘商人个人换货）与 B5（M-8 渠道分发门控矩阵）单测。"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from types import SimpleNamespace

from xuanming.data import ConfigTables, PlayerRowCodec, SqlitePlayerStore
from xuanming.data.asset_inventory import balance
from xuanming.data.id_segments import IdSegments
from xuanming.nodes.scene import SceneNode
from xuanming.nodes.scene_assets import SceneAssets
from xuanming.nodes.scene_merchant import SceneMerchant
from xuanming.nodes.scene_rewarded_ad import (
    CURRENCY_BIND_GOLD,
    REWARD_KIND_BIND_GOLD,
    REWARD_KIND_MERCHANT_PERSONAL_REFRESH,
    REWARD_KIND_TOWER_BOON_REROLL,
    REWARD_KIND_WARDROBE_1H_TRIAL,
    REWARDED_AD_DAILY_LIMIT_REACHED,
    SceneRewardedAd,
    SlotConfig,
    resolve_distribution_policy,
    validate_slot_config,
)
from xuanming.protocol import Protocol

_NOW_MS = 1_795_579_200_000


class _FakeTable:
    def __init__(self, rows):
        self._rows = list(rows)
        self._by_id = {int(r.id): r for r in self._rows}

    def rows(self):
        return tuple(self._rows)

    def get(self, key: int):
        return self._by_id.get(int(key))

    def bit_index(self, key: int) -> int:
        return int(key) - 1


def _slot_row(slot_id: int, reward_kind: int, *, enabled: int = 1, daily_limit: int = 7, reward_amount: int = 0):
    return SimpleNamespace(
        id=slot_id,
        enabled=enabled,
        min_level=10,
        daily_limit=daily_limit,
        cooldown_sec=0,
        min_watch_sec=15,
        session_ttl_sec=300,
        currency_type=CURRENCY_BIND_GOLD,
        reward_amount=reward_amount,
        require_ssv=0,
        platform_mask=15,
        reward_kind=reward_kind,
    )


def test_real_rewarded_ad_table_defaults_disabled_and_valid():
    tables = ConfigTables()
    table = tables.tables["RewardedAdSlot"]
    rows = sorted(table.rows(), key=lambda r: int(r.id))
    assert [int(r.id) for r in rows] == [1, 2, 3, 4]
    assert [int(r.reward_kind) for r in rows] == [1, 2, 3, 4]
    for row in rows:
        # 苹果/微信首审硬红线：4 个槽位默认全关（enabled=0）。
        assert int(row.enabled) == 0
        assert int(row.currency_type) == CURRENCY_BIND_GOLD
        if int(row.reward_kind) != REWARD_KIND_BIND_GOLD:
            assert int(row.reward_amount) == 0


def test_validate_slot_config_rejects_currency_on_non_currency_kinds():
    bad = SlotConfig(
        slot_id=2,
        enabled=True,
        min_level=10,
        daily_limit=7,
        cooldown_sec=0,
        min_watch_sec=15,
        session_ttl_sec=300,
        currency_type=CURRENCY_BIND_GOLD,
        reward_amount=100,
        require_ssv=False,
        platform_mask=15,
        reward_kind=REWARD_KIND_TOWER_BOON_REROLL,
    )
    assert validate_slot_config(bad) is not None
    good = replace(bad, reward_amount=0)
    assert validate_slot_config(good) is None


def test_batch_b4_multi_kind_slots_end_to_end(tmp_path):
    async def _run():
        protocol = Protocol()
        tables = ConfigTables()
        tables.tables = dict(tables.tables)
        tables.tables["RewardedAdSlot"] = _FakeTable(
            [
                _slot_row(1, REWARD_KIND_BIND_GOLD, daily_limit=14, reward_amount=300),
                _slot_row(2, REWARD_KIND_TOWER_BOON_REROLL, daily_limit=7, reward_amount=0),
                _slot_row(3, REWARD_KIND_WARDROBE_1H_TRIAL, daily_limit=7, reward_amount=0),
                _slot_row(4, REWARD_KIND_MERCHANT_PERSONAL_REFRESH, daily_limit=5, reward_amount=0),
            ]
        )
        db_path = tmp_path / "b4_scene.sqlite"
        store = SqlitePlayerStore(db_path)
        rows = PlayerRowCodec(protocol)
        tx_seq = iter(range(950_000, 999_999))

        async def alloc_tx():
            return next(tx_seq)

        async def emit_audit(_entry):
            return None

        info = protocol.message("NodeInfo", node_id=1, node_type=3, zone_id=1, node_uuid="scene-b4")
        scene = SceneNode(protocol, info, store, rows, lambda *a, **k: None)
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

        clock_box = [_NOW_MS]
        merchant = SceneMerchant(scene, tables, assets, clock=lambda: clock_box[0])
        merchant.register()
        scene.merchant = merchant
        ad = SceneRewardedAd(scene, tables, assets, clock=lambda: clock_box[0])
        ad.register()
        scene.rewarded_ad = ad

        await scene.enter(
            protocol.message(
                "PlayerEnterGameNodeRequest",
                player_id=4001,
                scene_id=1,
                home_zone_id=1,
                owner_epoch=1,
                session_id=1,
                login_generation=1,
                owner_revision=1,
            ),
            "gate-test",
        )
        player = scene.locations[4001].players[4001]
        world = scene.locations[4001]

        # 准备角色状态：10 级 + 在途幻境 V2（run_id=77）+ 默认未拥有外观 02。
        data = scene.rows.assemble(player.snapshot)
        data.level_component.level = 10
        data.profile_component.appearance_id = "00"
        tower = data.season_component.wuxing_tower
        tower.run_active = True
        tower.run_id = 77
        tower.run_week_key = 3000
        tower.current_floor = 2
        tower.current_node_kind = 1
        tower.pending_offer_sigil_ids.extend([601, 602, 603])
        await scene.commit_player_data(player, data)

        route_begin = SimpleNamespace(response_type="BeginRewardedAdSessionResponse")
        route_claim = SimpleNamespace(response_type="ClaimRewardedAdResponse")

        # ── 1) Slot 2：五行幻境奇策重随 + M-7 每局最多 1 次硬闸 ──
        b2 = await ad.begin_session(
            world, player, route_begin,
            protocol.message("BeginRewardedAdSessionRequest", slot_id=2, client_platform=1),
        )
        assert not b2.error_message.id
        clock_box[0] += 20_000
        c2 = await ad.claim(
            world, player, route_claim,
            protocol.message(
                "ClaimRewardedAdRequest",
                client_request_id=20001,
                slot_id=2,
                ad_session_id=b2.ad_session_id,
                target_param_u32=77,
            ),
        )
        assert not c2.error_message.id
        assert c2.reward_kind == REWARD_KIND_TOWER_BOON_REROLL
        assert c2.reward_amount == 0
        assert len(c2.rerolled_sigil_ids) == 3
        after_c2 = scene.rows.assemble(player.snapshot)
        assert balance(after_c2, CURRENCY_BIND_GOLD) == 0
        assert after_c2.season_component.wuxing_tower.ad_reroll_used_run_id == 77

        # 同一局 run_id=77 二次重随必须被 M-7 硬闸拒绝。
        clock_box[0] += 10_000
        b2_dup = await ad.begin_session(
            world, player, route_begin,
            protocol.message("BeginRewardedAdSessionRequest", slot_id=2, client_platform=1),
        )
        assert not b2_dup.error_message.id
        clock_box[0] += 20_000
        c2_dup = await ad.claim(
            world, player, route_claim,
            protocol.message(
                "ClaimRewardedAdRequest",
                client_request_id=20002,
                slot_id=2,
                ad_session_id=b2_dup.ad_session_id,
                target_param_u32=77,
            ),
        )
        assert c2_dup.error_message.id == REWARDED_AD_DAILY_LIMIT_REACHED

        # ── 2) Slot 3：衣柜额外 1 小时试穿（绝不置位永久拥有位图）──
        char_rows = [r for r in tables.tables["CharacterAppearance"].rows() if int(r.enabled) == 1 and str(r.appearance_id) != "00"]
        assert char_rows
        target_app_id = str(char_rows[0].appearance_id)
        owned_before = bytes(scene.rows.assemble(player.snapshot).profile_component.appearance_owned_bits)

        clock_box[0] += 10_000
        b3 = await ad.begin_session(
            world, player, route_begin,
            protocol.message("BeginRewardedAdSessionRequest", slot_id=3, client_platform=1),
        )
        assert not b3.error_message.id
        clock_box[0] += 20_000
        c3 = await ad.claim(
            world, player, route_claim,
            protocol.message(
                "ClaimRewardedAdRequest",
                client_request_id=30001,
                slot_id=3,
                ad_session_id=b3.ad_session_id,
                target_param_str=target_app_id,
            ),
        )
        assert not c3.error_message.id
        assert c3.reward_kind == REWARD_KIND_WARDROBE_1H_TRIAL
        assert c3.reward_amount == 0
        after_c3 = scene.rows.assemble(player.snapshot)
        assert after_c3.profile_component.trial_appearance_id == target_app_id
        assert int(after_c3.profile_component.trial_expires_at) > clock_box[0] // 1000
        assert bytes(after_c3.profile_component.appearance_owned_bits) == owned_before

        # ── 3) Slot 4：神秘商人个人换货（每轮限 1 次，且货架确实切换到确定性个人货架）──
        m_state = protocol.message(
            "MysteryMerchantState",
            zone_id=1,
            round_id=501,
            scene_id=1,
            appear_at_ms=_NOW_MS,
            expire_at_ms=_NOW_MS + 3_600_000,
        )
        m_state.position.x = player.transform.position[0]
        m_state.position.y = player.transform.position[1]
        goods_ids = [int(r.id) for r in tables.tables["MysteryMerchantGoods"].rows() if int(r.weight) > 0]
        assert goods_ids
        m_state.shelf.add(goods_id=goods_ids[0], discount_percent=60)
        assert merchant.apply_state(m_state)

        clock_box[0] += 10_000
        b4 = await ad.begin_session(
            world, player, route_begin,
            protocol.message("BeginRewardedAdSessionRequest", slot_id=4, client_platform=1),
        )
        assert not b4.error_message.id
        clock_box[0] += 20_000
        c4 = await ad.claim(
            world, player, route_claim,
            protocol.message(
                "ClaimRewardedAdRequest",
                client_request_id=40001,
                slot_id=4,
                ad_session_id=b4.ad_session_id,
                target_param_u32=501,
            ),
        )
        assert not c4.error_message.id
        assert c4.reward_kind == REWARD_KIND_MERCHANT_PERSONAL_REFRESH
        after_c4 = scene.rows.assemble(player.snapshot)
        assert int(after_c4.client_request_ledger.rewarded_ad.merchant_reroll_round_id) == 501
        assert int(after_c4.client_request_ledger.rewarded_ad.merchant_reroll_seq) == 1
        # 查询神秘商人界面能看到个人刷新后的货架。
        info_resp = merchant.query(world, player, None, protocol.message("GetMysteryMerchantInfoRequest"))
        assert info_resp.info.active and len(info_resp.info.goods) >= 1

        # 同轮二次换货必须被拒绝（_LIMIT_REACHED = 30004）。
        clock_box[0] += 10_000
        b4_dup = await ad.begin_session(
            world, player, route_begin,
            protocol.message("BeginRewardedAdSessionRequest", slot_id=4, client_platform=1),
        )
        assert not b4_dup.error_message.id
        clock_box[0] += 20_000
        c4_dup = await ad.claim(
            world, player, route_claim,
            protocol.message(
                "ClaimRewardedAdRequest",
                client_request_id=40002,
                slot_id=4,
                ad_session_id=b4_dup.ad_session_id,
                target_param_u32=501,
            ),
        )
        assert c4_dup.error_message.id == 30004

        await assets.close()

    asyncio.run(_run())


def test_batch_b5_distribution_policy_matrix():
    for ch in ("wechat_minigame_unlicensed", "douyin_minigame_unlicensed"):
        p = resolve_distribution_policy(ch)
        assert not p.allow_iap and not p.allow_gifting and not p.allow_steam_dlc
        assert p.allow_rewarded_ads and not p.allow_external_payment

    steam = resolve_distribution_policy("steam_pc")
    assert steam.allow_iap and steam.allow_gifting and steam.allow_steam_dlc
    assert not steam.allow_rewarded_ads and not steam.allow_external_payment

    for ch in ("ios_app_store", "google_play", "cn_android", "wechat_minigame_licensed"):
        p = resolve_distribution_policy(ch)
        assert p.allow_iap and p.allow_gifting and p.allow_rewarded_ads
        assert not p.allow_steam_dlc and not p.allow_external_payment

    unknown = resolve_distribution_policy("unknown_store")
    assert not unknown.allow_iap and not unknown.allow_gifting and not unknown.allow_rewarded_ads
    assert not unknown.allow_steam_dlc and not unknown.allow_external_payment
