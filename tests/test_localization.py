"""服务端多语言令牌的编码、共用的方案名校验，以及属性面板治疗 / 护盾小结里的来源与参考值。"""

import asyncio

import pytest

from test_cpp_1212_scene_loadouts_progression import _make_full_scene
from xuanming.localization import encode, encode_table
from xuanming.nodes.scene_stats import default_loadout_scheme_name, validate_loadout_scheme_name


def test_tokens_use_the_cpp_wire_encoding():
    assert encode(202211) == "@@i18n:202211"
    assert encode_table("Item", 3101, "name") == "@@i18n:tbl:Item:3101:name"
    assert encode(202214, encode_table("Item", 3101, "name"), "a|b\\c\r\n") == (
        "@@i18n:202214|@@i18n:tbl:Item:3101:name|a\\|b\\\\c\\r\\n"
    )
    assert [default_loadout_scheme_name(n) for n in (1, 9, 10)] == ["@@i18n:202076", "@@i18n:202084", "@@i18n:202085|10"]


@pytest.mark.parametrize("name", [
    "", "　", "\u200b", "十三个字的方案名就超过上限了", "@@i18n:1", " \t@@i18n:tbl:Item:1:name", "<b>", "a\x07", "官方方案", "GM专用",
])
def test_player_written_names_are_refused(name):
    assert not validate_loadout_scheme_name(name)


def test_player_written_names_are_accepted():
    assert all(map(validate_loadout_scheme_name, ("日常方案", "十二个字正好不超过上限啊", "a@@i18n:1", "Build 2")))


def test_support_summary_projects_sources_and_skill_previews_like_cpp(tmp_path):
    async def run():
        env = await _make_full_scene(tmp_path, level=30)
        try:
            player = env.scene.locations[1].players[1]
            data = env.scene.rows.assemble(player.snapshot)
            data.skill_list.skill_list.add(skill_table_id=12005, rank=1)  # 被动：施放治疗提高
            data.skill_list.skill_list.add(skill_table_id=12007, rank=1)  # 被动：法力消耗降低
            heal_bps, mana_bps = (round(env.tables["Buff"].get(buff_id).ratio * 10_000) for buff_id in (120050, 120070))
            assert heal_bps > 0 > mana_bps
            for pos, (guid, config_id) in enumerate(((9001, 3304), (9002, 3305)), start=9):  # 济生佩、固元印
                item = {"item_id": guid, "config_id": config_id, "size": 1, "equip": {}}
                data.bag_component.items.add(bag_type=2, pos=pos, instance=item)
            await env.scene.commit_player_data(player, data)
            summary = (await env.rpc("SceneAttributeClientPlayer", "GetAttributePanel")).panel.support_effects

            passive, artifact = sorted(summary.healing.sources, key=lambda source: source.kind)
            assert (passive.kind, passive.skill_table_id, passive.name) == (2, 12005, "@@i18n:tbl:Skill:12005:name")
            assert passive.effective_bonus_bps == passive.raw_bonus_bps == pytest.approx(heal_bps) and not passive.reason
            # 条件法宝只列出来，不计入常驻总计；原因里带触发条件。
            assert (artifact.kind, artifact.item_id, artifact.conditional) == (4, 9001, True)
            assert artifact.name == "@@i18n:tbl:EquipArtifact:4:name" and artifact.reason.startswith("@@i18n:2020")
            assert summary.healing.complete and summary.healing.total_bonus_bps == pytest.approx(heal_bps)
            assert [source.name for source in summary.shield.sources] == ["@@i18n:tbl:EquipArtifact:5:name"]
            assert summary.shield.total_bonus_bps == 0

            previews = {preview.skill_table_id: preview for preview in summary.previews}
            heal, shield = previews[10010], previews[10040]
            assert (heal.effect_kind, shield.effect_kind) == (1, 2)
            assert heal.reference_value == int(heal.base_value * (1 + heal_bps / 10_000)) > heal.base_value
            assert shield.reference_value == int(shield.base_value)
            assert heal.mana_cost == heal.original_mana_cost - heal.original_mana_cost * -mana_bps // 10_000
        finally:
            await env.scene.close()

    asyncio.run(run())
