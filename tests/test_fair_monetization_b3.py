"""公平商业化 B3 回归测试（Python 端全闭环）：仓库扩容 / 灵宠编队预设 / 战报收藏扩容 / 帮徽买断 / 技能卷宗 8-9 配表校验。"""

from __future__ import annotations

import asyncio
from itertools import count
from types import SimpleNamespace

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from test_monopoly import TOKEN, _enter, _settings
from xuanming.data import ConfigTables
from xuanming.data.asset_ledger import Outcome
from xuanming.grpc_runtime import session_metadata
from xuanming.login.caller_auth import CallerVerifier
from xuanming.guild.errors import (
    ERR_GUILD_EMBLEM_ALREADY_UNLOCKED,
    ERR_GUILD_EMBLEM_NOT_UNLOCKED,
    ERR_GUILD_EMBLEM_PRICE_CHANGED,
    ERR_GUILD_NOT_LEADER,
)
from xuanming.guild.model import (
    OP_STATUS_APPLIED,
    ORDER_STATUS_APPLIED,
    GuildTableCatalog,
)
from xuanming.guild.service import GuildService
from xuanming.guild.store import MemoryGuildStore
from xuanming.nodes.scene_pets import PET_SQUAD_SLOT_LOCKED
from xuanming.protocol import Protocol
from xuanming.runtime import Runtime


async def _rpc(client, calls, service: str, method: str, **fields):
    protocol = client.protocol
    message_id = protocol.message_ids[service + method]
    req = protocol.message(protocol.routes[message_id].request_type, **fields)
    return await client.rpc(message_id, next(calls), req)


def test_b3_warehouse_pet_squad_bookmark_and_skill_scrolls(tmp_path, monkeypatch):
    monkeypatch.setenv("GATE_RUN_MODE", "test")
    monkeypatch.setenv("SCENE_RUN_MODE", "test")

    # 1. 验证技能卷宗 8 & 9（横向机制技能库，稀世占比 <= 10%）
    tables = ConfigTables()
    scroll8 = tables["SkillScrollCraft"].get(8)
    scroll9 = tables["SkillScrollCraft"].get(9)
    assert scroll8 is not None and scroll9 is not None
    assert scroll8.rarity_tier == 0 and scroll8.enabled == 1
    assert scroll9.rarity_tier == 1 and scroll9.enabled == 1
    s8_skills = sorted(r.id for r in tables["Skill"].rows() if int(getattr(r, "scroll_id", 0)) == 8)
    s9_skills = sorted(r.id for r in tables["Skill"].rows() if int(getattr(r, "scroll_id", 0)) == 9)
    assert s8_skills == list(range(16001, 16011))
    assert s9_skills == [16011]
    assert len(s9_skills) / (len(s8_skills) + len(s9_skills)) <= 0.10

    async def exercise():
        settings = _settings(tmp_path)
        calls = count(3)
        async with Runtime(settings, "local", dev_token=TOKEN) as runtime:
            async with _enter(runtime) as (client, _player_id):
                # 发真实灵石 600 + 绑定灵石 999（验证绝不扣绑石）
                assert not (
                    await _rpc(client, calls, "SceneCurrencyClientPlayer", "GmAddCurrency", currency_type=1, amount=600)
                ).error_message.id
                assert not (
                    await _rpc(client, calls, "SceneCurrencyClientPlayer", "GmAddCurrency", currency_type=2, amount=999)
                ).error_message.id

                # 2. 仓库扩容（+20 格，60 真实灵石，同键幂等重放）
                exp1 = await _rpc(
                    client,
                    calls,
                    "SceneBagClientPlayer",
                    "ExpandBagCapacity",
                    client_request_id=93001,
                    bag_type=1,
                    expected_capacity=200,
                    expected_price_diamond=60,
                )
                assert not exp1.error_message.id
                assert not exp1.replayed and exp1.new_capacity == 220 and exp1.spent_diamond == 60
                assert exp1.bag.layout.capacity == 220

                exp_replay = await _rpc(
                    client,
                    calls,
                    "SceneBagClientPlayer",
                    "ExpandBagCapacity",
                    client_request_id=93001,
                    bag_type=1,
                    expected_capacity=200,
                    expected_price_diamond=60,
                )
                assert not exp_replay.error_message.id and exp_replay.replayed and exp_replay.new_capacity == 220

                wallet = await _rpc(client, calls, "SceneCurrencyClientPlayer", "GetCurrencyList")
                assert wallet.currency.values[1] == 540 and wallet.currency.values[2] == 999

                # 3. 灵宠编队快捷预设（默认 2 套免费，第 3 套未解锁拒，解锁后可保存）
                g1 = await _rpc(client, calls, "ScenePetClientPlayer", "GmGrantPet", pet_table_id=1)
                assert not g1.error_message.id and g1.pet_id
                locked = await _rpc(
                    client,
                    calls,
                    "ScenePetClientPlayer",
                    "SavePetSquadPreset",
                    slot_id=3,
                    tag=2,
                    pet_ids=[g1.pet_id],
                )
                assert locked.error_message.id == PET_SQUAD_SLOT_LOCKED

                unlock = await _rpc(
                    client,
                    calls,
                    "ScenePetClientPlayer",
                    "UnlockPetSquadPresetSlot",
                    client_request_id=93002,
                    expected_unlocked_slots=2,
                    expected_price_diamond=60,
                )
                assert not unlock.error_message.id and unlock.unlocked_slots == 3 and unlock.spent_diamond == 60
                assert unlock.pets.unlocked_squad_preset_slots == 3

                saved = await _rpc(
                    client,
                    calls,
                    "ScenePetClientPlayer",
                    "SavePetSquadPreset",
                    slot_id=3,
                    tag=2,
                    pet_ids=[g1.pet_id],
                )
                assert not saved.error_message.id and len(saved.pets.squad_presets) == 1
                assert list(saved.pets.squad_presets[0].pet_ids) == [g1.pet_id]

                # 4. 战报配装收藏夹扩容（12 -> 24，支持第 13 条 + pin_replay）
                bm_exp = await _rpc(
                    client,
                    calls,
                    "SceneSeasonClientPlayer",
                    "ExpandSavedBuildSlots",
                    client_request_id=93003,
                    expected_capacity=12,
                    expected_price_diamond=60,
                )
                assert not bm_exp.error_message.id and bm_exp.new_capacity == 24 and bm_exp.spent_diamond == 60
                assert bm_exp.state.saved_build_capacity == 24

                # 预置前 12 条（避开单秒 1008 频控），再经真实 RPC 写入第 13 条带 pin_replay=True
                role = runtime.scene.locations[_player_id].players[_player_id]
                saved_data = runtime.scene.rows.assemble(role.snapshot)
                for i in range(12):
                    saved_data.season_component.saved_builds.add(
                        bookmark_id=i + 1,
                        title=f"配装{i + 1}",
                        source_battle_id=80001 + i,
                        formation_id=1,
                    )
                await runtime.scene.commit_player_data(role, saved_data)

                bm13 = runtime.protocol.message(
                    "SavedBattleBuildBookmarkView",
                    title="配装13-置顶",
                    source_battle_id=80013,
                    formation_id=1,
                    pin_replay=True,
                )
                res = await _rpc(client, calls, "SceneSeasonClientPlayer", "SaveBattleBuildBookmark", bookmark=bm13)
                assert not res.error_message.id
                assert res.saved.pin_replay is True and len(res.all_bookmarks) == 13

                wallet_end = await _rpc(client, calls, "SceneCurrencyClientPlayer", "GetCurrencyList")
                assert wallet_end.currency.values[1] == 420 and wallet_end.currency.values[2] == 999

    asyncio.run(exercise())


def test_b3_guild_emblem_leader_personal_diamond_never_guild_funds():
    protocol = Protocol()
    catalog = GuildTableCatalog.from_config_tables(ConfigTables())
    store = MemoryGuildStore(protocol, catalog=catalog)

    class _ImmediateApplyLoop:
        async def process_one(self, pending):
            await store.finalize_asset_op(
                pending,
                OP_STATUS_APPLIED,
                int(Outcome.APPLIED),
                0,
                1_800_000_000_000,
            )

    class _HomeZones:
        async def get_home_zone(self, _pid: int) -> int:
            return 1

    gate_key = Ed25519PrivateKey.generate()
    svc = GuildService(
        protocol,
        store,
        caller_verifier=CallerVerifier((gate_key.public_key(),), allowed_callers=("gate",)),
        home_zones=_HomeZones(),
        asset_loop=_ImmediateApplyLoop(),
        asset_op_enabled=True,
        clock_ms=lambda: 1_800_000_000_000,
    )

    def _ctx(player_id: int, account: str, path: str):
        details = protocol.message(
            "SessionDetails",
            session_id=player_id * 10 + 1,
            gate_instance_id="gate-1",
            session_incarnation=1,
            player_id=player_id,
            authenticated_account=account,
            owner_revision=1,
        )
        md = session_metadata(details.SerializeToString(deterministic=True), path, gate_key)
        return SimpleNamespace(invocation_metadata=lambda: md)

    async def exercise():
        created = await svc.create_guild(
            protocol.message("guildpb.CreateGuildRequest", name="留灯院测试帮"),
            _ctx(1001, "acc_leader", "/guildpb.GuildService/CreateGuild"),
            "/guildpb.GuildService/CreateGuild",
        )
        assert not created.error_message.id
        gid = created.guild.guild_id

        # 存入帮会资金 5000，确保买帮徽绝不扣帮会资金
        await store._run_tx(lambda tx: tx.set_guild_funds(gid, 5000))

        # 拉入普通成员 1002
        await svc.apply_join_guild(
            protocol.message("guildpb.ApplyJoinGuildRequest", guild_id=gid),
            _ctx(1002, "acc_member", "/guildpb.GuildService/ApplyJoinGuild"),
            "/guildpb.GuildService/ApplyJoinGuild",
        )
        await svc.review_guild_application(
            protocol.message("guildpb.ReviewGuildApplicationRequest", applicant_player_id=1002, approve=True),
            _ctx(1001, "acc_leader", "/guildpb.GuildService/ReviewGuildApplication"),
            "/guildpb.GuildService/ReviewGuildApplication",
        )

        # 普通成员尝试买断帮徽 -> 拒绝 ERR_GUILD_NOT_LEADER
        non_leader = await svc.unlock_guild_emblem(
            protocol.message(
                "guildpb.UnlockGuildEmblemRequest",
                client_request_id=7001,
                emblem_id=2,
                expected_price_diamond=180,
            ),
            _ctx(1002, "acc_member", "/guildpb.GuildService/UnlockGuildEmblem"),
            "/guildpb.GuildService/UnlockGuildEmblem",
        )
        assert non_leader.error_message.id == ERR_GUILD_NOT_LEADER

        # 报价错误 -> 拒绝 ERR_GUILD_EMBLEM_PRICE_CHANGED
        bad_price = await svc.unlock_guild_emblem(
            protocol.message(
                "guildpb.UnlockGuildEmblemRequest",
                client_request_id=7002,
                emblem_id=4,
                expected_price_diamond=180,
            ),
            _ctx(1001, "acc_leader", "/guildpb.GuildService/UnlockGuildEmblem"),
            "/guildpb.GuildService/UnlockGuildEmblem",
        )
        assert bad_price.error_message.id == ERR_GUILD_EMBLEM_PRICE_CHANGED

        # 未解锁切换 -> 拒绝 ERR_GUILD_EMBLEM_NOT_UNLOCKED
        unowned_equip = await svc.equip_guild_emblem(
            protocol.message("guildpb.EquipGuildEmblemRequest", emblem_id=2),
            _ctx(1001, "acc_leader", "/guildpb.GuildService/EquipGuildEmblem"),
            "/guildpb.GuildService/EquipGuildEmblem",
        )
        assert unowned_equip.error_message.id == ERR_GUILD_EMBLEM_NOT_UNLOCKED

        # 帮主以个人真实灵石买断 #2 (180) -> 成功、帮会资金分文未动、自动装备
        ok = await svc.unlock_guild_emblem(
            protocol.message(
                "guildpb.UnlockGuildEmblemRequest",
                client_request_id=7003,
                emblem_id=2,
                expected_price_diamond=180,
            ),
            _ctx(1001, "acc_leader", "/guildpb.GuildService/UnlockGuildEmblem"),
            "/guildpb.GuildService/UnlockGuildEmblem",
        )
        assert not ok.error_message.id and ok.status == ORDER_STATUS_APPLIED
        assert ok.guild.emblem_skin_id == 2
        assert ok.guild.unlocked_emblem_bits == (1 << 1)
        assert ok.guild.funds == 5000

        # 重复买断 -> 拒绝 ERR_GUILD_EMBLEM_ALREADY_UNLOCKED
        dup = await svc.unlock_guild_emblem(
            protocol.message(
                "guildpb.UnlockGuildEmblemRequest",
                client_request_id=7004,
                emblem_id=2,
                expected_price_diamond=180,
            ),
            _ctx(1001, "acc_leader", "/guildpb.GuildService/UnlockGuildEmblem"),
            "/guildpb.GuildService/UnlockGuildEmblem",
        )
        assert dup.error_message.id == ERR_GUILD_EMBLEM_ALREADY_UNLOCKED

        # 切回默认帮徽 0 -> 成功
        eq0 = await svc.equip_guild_emblem(
            protocol.message("guildpb.EquipGuildEmblemRequest", emblem_id=0),
            _ctx(1001, "acc_leader", "/guildpb.GuildService/EquipGuildEmblem"),
            "/guildpb.GuildService/EquipGuildEmblem",
        )
        assert not eq0.error_message.id and eq0.guild.emblem_skin_id == 0

    asyncio.run(exercise())
