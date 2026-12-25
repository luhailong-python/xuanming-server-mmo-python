"""好友赠礼 Scene 一侧：两段式送礼、送礼方发件箱、收件箱赠礼域执行器与三封通知信。"""

import asyncio
import logging
from contextlib import asynccontextmanager
from itertools import count
from types import SimpleNamespace

import grpc
import pytest
from test_scene_gm_afk_appearance import _enter_player, _invoke_client_rpc, _make_scene_env

from xuanming.data.asset_inventory import balance
from xuanming.grpc_runtime import service_digest, sign_service_call, verify_service_call
from xuanming.localization import encode, encode_table
from xuanming.nodes import appearance_directory_sync, scene_cosmetic_gift
from xuanming.nodes.appearance_directory_sync import AppearanceDirectorySync
from xuanming.nodes.player_inbox import APPLIED, COSMETIC_GIFT, REJECTED, SceneInbox
from xuanming.nodes.scene_appearance import SceneAppearance, set_packed_bit
from xuanming.nodes.scene_cosmetic_gift import CosmeticGiftRemote, GiftOutcome, SceneCosmeticGifts
from xuanming.nodes.scene_mail_outbox import SceneMailOutbox
from xuanming.nodes.scene_travel_pass import SceneTravelPass
from xuanming.protocol import Protocol
from xuanming.settings import Settings

SENDER, FRIEND = 1001, 1002
STEAM_PC = 5
SHOWCASE = {"target_kind": 5, "target_id_u32": 2, "expected_price_diamond": 80}
RESULT_ID = Protocol().message_ids["SceneAppearanceClientPlayerNotifyCosmeticGiftSendResult"]
NOW_S = 1_800_000_000


class _Tables(dict):
    """只替换其中几张表，其余读正式配表。"""

    def __init__(self, base, **replaced):
        super().__init__(replaced)
        self.base = base

    def __missing__(self, name):
        return self.base[name]


class _Remote:
    """可编排答复的好友服与收件箱替身。"""

    def __init__(self):
        self.friends, self.outcome, self.credits = True, GiftOutcome.ACCEPTED, []

    async def friends_for_7_days(self, sender_id, target_id):
        return self.friends

    async def credit(self, target_player_id, payload, issued_at_ms):
        self.credits.append((target_player_id, payload.SerializeToString(deterministic=True), issued_at_ms))
        return self.outcome


@asynccontextmanager
async def _gift_env(tmp_path, *, diamond=1000):
    env = await _make_scene_env(tmp_path, now_sec=NOW_S)
    scene, env.now_s, env.clock, ids = env.scene, [NOW_S], [100.0], count(9001)

    async def allocate():
        if env.ids_broken:
            raise RuntimeError("no id segment")
        return next(ids)

    env.ids_broken, env.secret, env.remote = False, b"k" * 32, _Remote()
    scene.mail_outbox = SceneMailOutbox(scene, allocate, SimpleNamespace(secret=lambda: env.secret), clock=lambda: 0)
    scene.travel_pass = SceneTravelPass(scene, env.tables, scene.assets)
    env.synced = []
    directory_sync = SimpleNamespace(request=lambda player_id, appearance_id, until_acked: env.synced.append(
        (player_id, appearance_id, until_acked, env.data().profile_component.appearance_id if until_acked else None)))
    env.appearance = scene.appearance = SceneAppearance(
        scene, env.tables, scene.assets, now_s=lambda: env.now_s[0], gift_send_enabled=True, directory_sync=directory_sync)
    env.appearance.register()
    env.gifts = scene.cosmetic_gifts = SceneCosmeticGifts(env.appearance, env.remote, clock=lambda: env.clock[0])
    env.gifts.register()
    _, env.player = await _enter_player(env)
    if diamond:
        await _edit(env, env.player, lambda data: scene.assets.add_currency(data, 1, diamond))

    async def send(request_id, **fields):
        fields = {"target_player_id": FRIEND, "client_channel": STEAM_PC, **SHOWCASE, **fields}
        return await _invoke_client_rpc(env, env.player, "SceneAppearanceClientPlayer", "SendCosmeticGift",
                                        client_request_id=request_id, **fields)

    async def settle():
        while env.gifts._jobs:
            await asyncio.gather(*env.gifts._jobs)

    async def send_and_settle(request_id, **fields):
        """发一次并等到结果推送；返回推送内容。"""
        env.pushes.clear()
        reply = await send(request_id, **fields)
        assert reply.pending and not reply.error_message.id
        await settle()
        raw = [body for _, message_id, body in env.pushes if message_id == RESULT_ID]
        assert len(raw) == 1
        return env.protocol.parse("CosmeticGiftSendResultNotify", raw[0])

    async def pump(seconds=0.0):
        env.clock[0] += seconds
        env.gifts.tick()
        await settle()

    env.send, env.send_and_settle, env.settle, env.pump = send, send_and_settle, settle, pump
    env.data = lambda: scene.rows.assemble(env.player.snapshot)
    try:
        yield env
    finally:
        scene.mail_outbox = None
        await scene.close()
        await scene.assets.close()


async def _edit(env, player, change):
    async with env.scene._lock(player.player_id):
        data = env.scene.rows.assemble(player.snapshot)
        change(data)
        await env.scene.commit_player_data(player, data)


def test_send_asks_friend_service_before_charging_and_never_charges_a_request_twice(tmp_path):
    async def exercise():
        async with _gift_env(tmp_path) as env:
            reply = await env.send(1)
            assert reply.pending and balance(env.data(), 1) == 1000  # 问好友服期间什么都没扣
            assert (await env.send(1)).pending  # 同一请求重发仍在等
            assert (await env.send(2)).error_message.id == 1008  # 同时只问一次
            assert (await env.send(1, target_id_u32=3)).error_message.id == 1005  # 同号换内容
            await env.settle()

            saved = env.data()
            record = saved.profile_component.cosmetic_gift_pending_deliveries[0]
            assert balance(saved, 1) == 920 and record.paid_diamond == 80
            assert (record.target_player_id, record.target_kind, record.target_id_u32) == (FRIEND, 5, 2)
            assert record.target_id_str == env.tables["CosmeticShowcase"].get(2).cosmetic_key
            assert record.sender_name == "测试角色" and record.issued_at_ms == NOW_S * 1000
            assert not env.remote.credits  # 落盘之后才投
            await env.pump()
            assert env.remote.credits[0][0] == FRIEND and len(env.remote.credits) == 1
            assert not env.data().profile_component.cosmetic_gift_pending_deliveries and not env.gifts._outbox

            # 结果推送丢了、期间本区关了赠礼：同一请求号重发照账本回成交，不再扣。
            env.appearance.gift_send_enabled = False
            replay = await env.send(1)
            assert replay.replayed and replay.gift_order_id == record.gift_order_id
            assert (replay.spent_diamond, replay.diamond_balance, replay.sent_this_week, replay.weekly_limit) == (80, 920, 1, 5)
            assert (await env.send(3)).error_message.id == 1006
            assert balance(env.data(), 1) == 920

    asyncio.run(exercise())


@pytest.mark.parametrize("friends, tip", [(False, 33021), (None, 33027)])
def test_refused_or_unanswered_friend_check_charges_nothing(tmp_path, friends, tip):
    async def exercise():
        async with _gift_env(tmp_path) as env:
            env.remote.friends = friends
            assert (await env.send_and_settle(1)).error_message.id == tip
            assert balance(env.data(), 1) == 1000 and not env.data().client_request_ledger.records

    asyncio.run(exercise())


def test_send_gates_and_prechecks(tmp_path):
    async def exercise():
        async with _gift_env(tmp_path, diamond=100) as env:
            for channel in (0, 1, 2, 99):  # 没声明渠道、国内小游戏、不认识的渠道
                assert (await env.send(1, client_channel=channel)).error_message.id == 1006
            assert (await env.send(0)).error_message.id == 1005
            assert (await env.send(1, target_player_id=SENDER)).error_message.id == 1005
            assert (await env.send(1, target_id_u32=13)).error_message.id == 33024  # 福气解锁的不卖卡
            assert (await env.send(1, target_id_u32=999)).error_message.id == 33024
            assert (await env.send(1, target_kind=9)).error_message.id == 33024
            assert (await env.send(1, expected_price_diamond=79)).error_message.id == 33026
            assert (await env.send(1, target_kind=4, target_id_u32=1, expected_price_diamond=180)).error_message.id == 33025
            await _edit(env, env.player, lambda data: env.scene.assets.add_currency(data, 1, 1000))

            # 好友服答复期间钱花掉了：落账前重做预检。
            await env.send(1)
            await _edit(env, env.player, lambda data: env.scene.assets.deduct_currency(data, 1, 1050))
            env.pushes.clear()
            await env.settle()
            notify = env.protocol.parse("CosmeticGiftSendResultNotify", env.pushes[0][2])
            assert notify.client_request_id == 1 and notify.error_message.id == 33025
            await _edit(env, env.player, lambda data: env.scene.assets.add_currency(data, 1, 1000))

            # 取不到礼单号：什么都没扣。
            env.ids_broken = True
            assert (await env.send_and_settle(2)).error_message.id == 33027 and balance(env.data(), 1) == 1050
            env.ids_broken = False

            # 投不出去时至多压 5 笔；送满 5 笔也到了周上限，跨周归零后仍被没投完的挡住。
            env.remote.outcome = GiftOutcome.UNKNOWN
            for request_id in range(10, 15):
                assert not (await env.send_and_settle(request_id)).error_message.id
            assert (await env.send(20)).error_message.id == 33023
            env.now_s[0] += 7 * 86_400
            assert (await env.send(20)).error_message.id == 33027
            env.remote.outcome = GiftOutcome.ACCEPTED
            await env.pump(60)
            result = await env.send_and_settle(20)
            assert not result.error_message.id and result.sent_this_week == 1

    asyncio.run(exercise())


def test_gift_price_follows_the_everyday_shop_row(tmp_path):
    async def exercise():
        async with _gift_env(tmp_path) as env:
            async def info():
                return (await _invoke_client_rpc(
                    env, env.player, "SceneAppearanceClientPlayer", "GetAppearanceInfo")).info

            shown = await info()
            assert shown.cosmetic_gift_send_enabled and shown.character_gift_price_diamond == 100
            assert {row.config_id: row.gift_price_diamond for row in shown.showcase_cosmetics if row.config_id in (2, 13)} == {2: 80, 13: 0}
            assert {row.gift_price_diamond for row in shown.pet_cosmetics if row.card_item_id} == {120}
            assert {row.gift_price_diamond for row in shown.skill_vfx_cosmetics if row.card_item_id} == {180}

            def reprice(**columns):
                goods = env.tables["SpiritShopGoods"].get(307)
                for column, value in columns.items():
                    setattr(goods, column, value)
                env.appearance.tables = _Tables(env.tables, SpiritShopGoods=SimpleNamespace(rows=lambda: [goods]))

            now_ms = NOW_S * 1000
            for columns in ({"enabled": 0}, {"limit_count": 1}, {"min_level": 30}, {"item_count_1": 2},
                            {"currency_type": 2}, {"end_time_ms": now_ms}, {"start_time_ms": now_ms + 1}):
                reprice(**columns)
                assert not env.appearance.gift_unit_prices(now_ms), columns
            assert (await env.send(1)).error_message.id == 33024  # 自己现在也买不到
            reprice(price=70)  # 改价后旧报价被拒，新价照收
            assert (await env.send(1)).error_message.id == 33026
            assert (await env.send_and_settle(1, expected_price_diamond=70)).spent_diamond == 70
            env.appearance.gift_send_enabled = False
            assert not (await info()).cosmetic_gift_send_enabled

    asyncio.run(exercise())


def test_outbox_only_refunds_on_a_proven_dead_end(tmp_path):
    async def exercise():
        async with _gift_env(tmp_path) as env:
            env.remote.outcome = GiftOutcome.UNKNOWN
            sent = await env.send_and_settle(1)
            for delay in (0, 2, 4, 8):  # 说不清：按 2、4、8 秒退避，原样重投，不退款
                await env.pump(delay)
            assert len(env.remote.credits) == 4 and len(set(env.remote.credits)) == 1
            await env.pump(15)
            assert len(env.remote.credits) == 4 and balance(env.data(), 1) == 920

            # 下线再上线（换节点同理）：从存档重新登记，接着投。
            await env.scene._remove(env.scene.locations[SENDER], env.player)
            assert not env.gifts._outbox
            _, env.player = await _enter_player(env, session_id=12, generation=2)
            env.remote.outcome = GiftOutcome.ISSUE_EXPIRED
            env.now_s[0] = NOW_S + 7 * 86_400 + 3_599  # 本地钟还没过 7 天加 1 小时：不采信
            await env.pump()
            assert len(env.remote.credits) == 5 and balance(env.data(), 1) == 920
            env.ids_broken = True  # 退款信的请求号暂取不到：整笔暂缓
            env.now_s[0] += 1
            await env.pump(60)
            assert balance(env.data(), 1) == 920 and not env.data().mail_outbox.entries
            env.ids_broken = False
            await env.pump(60)
            saved = env.data()
            assert balance(saved, 1) == 1000 and not saved.profile_component.cosmetic_gift_pending_deliveries
            letter = saved.mail_outbox.entries[0]
            assert (letter.source, letter.source_id, letter.title) == (5, sent.gift_order_id, encode(201014))
            assert letter.body == encode(201016, 80, sent.gift_order_id) and not letter.items
            await env.pump(60)
            assert len(env.remote.credits) == 7 and balance(env.data(), 1) == 1000

            # 发件密钥没配：退款照做，只少一封信。
            env.secret, env.remote.outcome = b"", GiftOutcome.TARGET_GONE
            await env.send_and_settle(2)
            await env.pump()
            assert balance(env.data(), 1) == 1000 and len(env.data().mail_outbox.entries) == 1

    asyncio.run(exercise())


def test_remote_trusts_only_signed_receipts():
    async def exercise():
        protocol, secret, seen = Protocol(), b"s" * 32, []
        reply, tamper = {}, []

        async def inbox(path, body):
            request = protocol.parse("player_inbox.CosmeticGiftCreditInboxRequest", body)
            assert verify_service_call(path, request, "scene", request.auth.timestamp_ms, secret)
            assert request.recipient_player_id == FRIEND and request.issued_at_ms == 7
            message = protocol.message("player_inbox.CosmeticGiftCreditInboxResponse",
                                       request_digest=service_digest(request), **reply)
            sign_service_call(path + "/reply", message, "inbox", request.auth.timestamp_ms, secret)
            for change in tamper:
                change(message)
            return message.SerializeToString()

        async def friends(path, body):
            seen.append((path, protocol.parse("friendpb.BatchCheckSocialRelationsRequest", body)))
            return protocol.message("friendpb.BatchCheckSocialRelationsResponse", **reply).SerializeToString()

        remote = CosmeticGiftRemote(protocol, friends, inbox, secret)
        payload = protocol.message("player_inbox.CosmeticGiftCreditPayload", gift_id=5, sender_player_id=SENDER)
        for tip, outcome in ((0, GiftOutcome.ACCEPTED), (29015, GiftOutcome.TARGET_GONE),
                             (29006, GiftOutcome.ISSUE_EXPIRED), (29007, GiftOutcome.UNKNOWN),
                             (29002, GiftOutcome.UNKNOWN), (29008, GiftOutcome.UNKNOWN), (29000, GiftOutcome.UNKNOWN)):
            reply["error_message"] = {"id": tip}
            assert await remote.credit(FRIEND, payload, 7) is outcome, tip
        reply["error_message"] = {"id": 29015}
        for change in (lambda m: setattr(m, "request_digest", "0" * 64), lambda m: m.ClearField("auth"),
                       lambda m: setattr(m.error_message, "id", 29006)):
            tamper[:] = [change]  # 伪造「角色已删除 / 签发过期」骗不到退款
            assert await remote.credit(FRIEND, payload, 7) is GiftOutcome.UNKNOWN
        assert await CosmeticGiftRemote(protocol, friends, friends, secret).credit(FRIEND, payload, 7) is GiftOutcome.UNKNOWN

        reply.clear()
        reply.update(all_are_friends=True)
        assert await remote.friends_for_7_days(SENDER, FRIEND) is True
        path, request = seen[-1]
        assert path == "/friendpb.ClientPlayerFriend/BatchCheckSocialRelations"
        assert (list(request.side_a_player_ids), list(request.side_b_player_ids)) == ([SENDER], [FRIEND])
        assert request.min_friend_duration_ms == 7 * 86_400_000
        reply["has_any_block"] = True
        assert await remote.friends_for_7_days(SENDER, FRIEND) is False
        reply["error_message"] = {"id": 1003}
        assert await remote.friends_for_7_days(SENDER, FRIEND) is None

    asyncio.run(exercise())


async def _deliver(env, *items):
    """把几条赠礼域消息投给在线玩家消费一轮；返回 [(seq, 结局, 原因)]。"""
    protocol, acks = env.protocol, []
    start = next((cursor.decided_through_seq for cursor in env.data().inbox_ledger.cursors
                  if cursor.domain == COSMETIC_GIFT), 0)
    rows = [{"seq": start + index, "request_id": fields["gift_id"], "msg_type": msg_type,
             "payload": protocol.message(f"player_inbox.CosmeticGift{name}Payload", **fields).SerializeToString()}
            for index, (msg_type, name, fields) in enumerate(items, 1)]

    async def fetch(player, domain, correlation, cursor):
        return protocol.message("player_inbox.FetchPlayerInboxResponse", player_id=player.player_id, domain=domain,
                                correlation_id=correlation, fence=3, items=rows)

    async def ack(player, domain, correlation, reports):
        acks.extend((report.outcome, report.reason) for report in reports)
        return protocol.message(
            "player_inbox.AckPlayerInboxResponse", player_id=player.player_id, domain=domain,
            correlation_id=correlation, fence=3,
            results=[{"seq": report.seq, "result": 1, "state": report.outcome + 1} for report in reports])

    inbox = SceneInbox(env.scene, SimpleNamespace(fetch=fetch, ack=ack), None, env.scene.assets)
    await inbox._poll(env.player.player_id, COSMETIC_GIFT)
    return acks


def _credit(gift_id, kind, row_id, key="", **fields):
    return 7, "Credit", {"gift_id": gift_id, "sender_player_id": 88, "sender_name": "林清源", "target_kind": kind,
                         "target_id_u32": row_id, "target_id_str": key, "paid_diamond": 180, **fields}


def _refund(gift_id, reason):
    return 8, "Refund", {"gift_id": gift_id, "recipient_player_id": 99, "refund_diamond": 180, "reason": reason}


def _revoke(gift_id, kind, row_id, key=""):
    return 9, "Revoke", {"gift_id": gift_id, "sender_player_id": 88, "target_kind": kind, "target_id_u32": row_id,
                         "target_id_str": key, "reason": "payment_reversed"}


def test_inbox_credits_every_kind_once_and_mails_the_recipient(tmp_path):
    async def exercise():
        async with _gift_env(tmp_path, diamond=0) as env:
            wukong = env.tables["CharacterAppearance"].get(12)
            assert await _deliver(
                env, _credit(1, 1, 12, wukong.appearance_id), _credit(2, 2, 1), _credit(3, 3, 1),
                _credit(4, 4, 1, sender_name=""), _credit(5, 5, 2), _credit(6, 5, 2), _credit(7, 4, 1),
                _credit(8, 1, 2, "00_reference_topright_boy"), _credit(9, 5, 999), _credit(10, 6, 1), _credit(11, 5, 1, sender_player_id=0),
            ) == [(APPLIED, 0)] * 5 + [(REJECTED, 33022)] * 3 + [(REJECTED, 33000)] + [(REJECTED, 29003)] * 2
            saved = env.data()
            shown = env.protocol.message("PlayerAppearanceInfo")
            env.appearance.fill_info(saved, NOW_S, shown)
            assert next(row for row in shown.appearances if row.config_id == 12).owned
            assert next(row for row in shown.pet_cosmetics if row.config_id == 1).owned
            assert next(row for row in shown.skill_vfx_cosmetics if row.config_id == 1).owned
            assert next(row for row in shown.showcase_cosmetics if row.config_id == 2).owned
            assert saved.travel_pass.seasons[0].premium_unlocked and balance(saved, 1) == 0
            # 收到的五份各一封信；落不到他身上的不打扰他，退款由收件箱记给送礼方。
            letters = saved.mail_outbox.entries
            assert [(entry.source, entry.source_id, entry.title) for entry in letters] == [
                (4, gift_id, encode(201012)) for gift_id in range(1, 6)]
            assert letters[0].body == encode(201013, "林清源", encode_table("CharacterAppearance", 12, "name"), 1)
            assert letters[3].body == encode(201013, 88, encode_table("TravelPassSeason", 1, "name"), 4)

            env.ids_broken = True  # 请求号暂取不到：整条暂缓，不改存档、不确认
            assert await _deliver(env, _credit(12, 5, 3)) == []
            env.ids_broken = False
            assert await _deliver(env, _credit(12, 5, 3)) == [(APPLIED, 0)]

    asyncio.run(exercise())


def test_inbox_refund_ignores_gain_block_and_explains_why(tmp_path):
    async def exercise():
        async with _gift_env(tmp_path, diamond=0) as env:
            await _edit(env, env.player, lambda data: data.currency.blocked_types.append(1))
            assert await _deliver(env, _refund(1, "recipient_already_owned"), _refund(2, "recipient_removed")) == [(APPLIED, 0)] * 2
            saved = env.data()
            assert balance(saved, 1) == 360
            assert [entry.body for entry in saved.mail_outbox.entries] == [encode(201015, 180, 1), encode(201016, 180, 2)]
            # 待寄太多：钱照退，这一封不寄。
            def crowd(data):
                for request_id in range(1, 15):
                    data.mail_outbox.entries.add(request_id=request_id, source=5, title="满")
            await _edit(env, env.player, crowd)
            assert await _deliver(env, _refund(3, "recipient_removed")) == [(APPLIED, 0)]
            assert balance(env.data(), 1) == 540 and len(env.data().mail_outbox.entries) == 16

    asyncio.run(exercise())


def test_inbox_revoke_takes_the_gift_back_even_while_worn(tmp_path):
    async def exercise():
        async with _gift_env(tmp_path, diamond=0) as env:
            wukong, monk = (env.tables["CharacterAppearance"].get(row_id) for row_id in (12, 13))

            def wear(data):
                profile = data.profile_component
                env.scene.travel_pass.grant_premium_from_gift(data, 1, NOW_S * 1000)
                for row in (wukong, monk):
                    profile.appearance_owned_bits = set_packed_bit(
                        profile.appearance_owned_bits, env.appearance._bit_index(row.id))
                profile.appearance_id = wukong.appearance_id
                profile.showcase_cosmetic_owned_bits = set_packed_bit(
                    b"", env.tables["CosmeticShowcase"].bit_index(2))
                profile.skill_vfx_owned_bits = set_packed_bit(b"", env.tables["SkillVfxCosmetic"].bit_index(1))
                profile.equipped_showcase_cosmetics[1] = 2
                profile.equipped_skill_vfx[1201] = 1

            await _edit(env, env.player, wear)
            changed = env.protocol.message_ids["SceneAppearanceClientPlayerNotifyActorAppearanceChanged"]
            env.pushes.clear()
            assert await _deliver(env, _revoke(1, 1, 12, wukong.appearance_id)) == [(APPLIED, 0)]
            profile = env.data().profile_component
            assert profile.appearance_id == monk.appearance_id and profile.appearance_switch_seq == 1
            body = next(body for _, message_id, body in env.pushes if message_id == changed)
            assert env.protocol.parse("ActorAppearanceChangedS2C", body).appearance_id == monk.appearance_id
            assert env.synced[-1] == (SENDER, monk.appearance_id, True, monk.appearance_id)

            # 一件都不剩：换开局形象。行号为 0 时按字符串键找。
            assert await _deliver(env, _revoke(2, 1, 0, monk.appearance_id)) == [(APPLIED, 0)]
            fallback = env.data().profile_component.appearance_id
            assert any(row.starter_creatable and row.appearance_id == fallback
                       for row in env.tables["CharacterAppearance"].rows())

            # 其余种类连同已穿戴的一起收回；本来就没有的算已收回；认不出的标的按拒绝记账。
            assert await _deliver(env, _revoke(3, 3, 1), _revoke(4, 4, 1), _revoke(5, 5, 2), _revoke(6, 2, 1),
                                  _revoke(7, 5, 999), _revoke(8, 4, 0)) == [(APPLIED, 0)] * 4 + [(REJECTED, 33024)] * 2
            saved = env.data()
            assert not saved.profile_component.equipped_skill_vfx and not saved.profile_component.equipped_showcase_cosmetics
            assert not saved.profile_component.showcase_cosmetic_owned_bits and not saved.travel_pass.seasons[0].premium_unlocked
            letters = [(entry.source, entry.source_id) for entry in saved.mail_outbox.entries]
            assert letters == [(3, gift_id) for gift_id in range(1, 7)]
            assert saved.mail_outbox.entries[4].body == encode(201011, encode_table("CosmeticShowcase", 2, "name"), 5)

    asyncio.run(exercise())


def test_expired_trial_is_cleared_on_load_and_running_trial_is_tracked(tmp_path):
    async def exercise():
        async with _gift_env(tmp_path, diamond=0) as env:
            def trial(data):
                data.profile_component.trial_appearance_id = "01_sun_wukong"
                data.profile_component.trial_expires_at = NOW_S + 10

            await _edit(env, env.player, trial)
            await env.scene._remove(env.scene.locations[SENDER], env.player)
            _, env.player = await _enter_player(env, session_id=12, generation=2)
            assert env.appearance._active_trials == {SENDER: NOW_S + 10}
            data = env.data()
            env.now_s[0] += 10
            env.appearance.initialize_on_load(data)
            assert not data.profile_component.trial_appearance_id and not data.profile_component.trial_expires_at

    asyncio.run(exercise())


def test_directory_copy_follows_the_committed_appearance(tmp_path):
    async def exercise():
        async with _gift_env(tmp_path, diamond=0) as env:
            boy = "00_reference_topright_boy"
            assert env.synced == [(SENDER, boy, False, None)]  # 载入对账只发一次
            await _edit(env, env.player, lambda data: setattr(
                data.profile_component, "appearance_owned_bits", set_packed_bit(b"", env.appearance._bit_index(3))))
            switch = {"client_request_id": 1, "appearance_id": "01_ice_sword_girl", "expect_free_switch": True}
            service = "SceneAppearanceClientPlayer"
            assert not (await _invoke_client_rpc(env, env.player, service, "SwitchAppearance", **switch)).error_message.id
            assert (await _invoke_client_rpc(env, env.player, service, "SwitchAppearance", **switch)).replayed
            # 提交之后才发，发的就是已提交的值；重放不再发。
            assert env.synced[1:] == [(SENDER, "01_ice_sword_girl", True, "01_ice_sword_girl")]

    asyncio.run(exercise())


def test_directory_sync_retries_until_acked_and_never_blocks_on_failure(monkeypatch, caplog):
    class _Failure(grpc.RpcError):
        def __init__(self, code):
            self._code = code

        def code(self):
            return self._code

    async def exercise():
        monkeypatch.setattr(appearance_directory_sync, "_MAX_RETRY_DELAY_S", 0.001)
        protocol, secret, sent, answers, gate = Protocol(), b"s" * 32, [], [], asyncio.Event()

        async def call(path, body):
            request = protocol.parse("data_service.UpdateRoleAppearanceRequest", body)
            assert path == "/data_service.DataService/UpdateRoleAppearance"
            assert verify_service_call(path, request, "scene", request.auth.timestamp_ms, secret)
            sent.append((request.player_id, request.appearance_id))
            await gate.wait()
            if answers:
                raise answers.pop(0)
            return b""

        sync = AppearanceDirectorySync(protocol, call, secret)

        async def run(*requests, failing=()):
            sent.clear()
            answers[:] = failing
            for appearance_id, until_acked in requests:
                sync.request(7, appearance_id, until_acked=until_acked)
                await asyncio.sleep(0)
            gate.set()
            await asyncio.gather(*sync._tasks)
            gate.clear()
            assert not sync._pending
            return [appearance_id for _, appearance_id in sent]

        unavailable, aborted = _Failure(grpc.StatusCode.UNAVAILABLE), _Failure(grpc.StatusCode.ABORTED)
        assert await run(("a", True), failing=[unavailable, OSError("away")]) == ["a"] * 3
        assert await run(("a", False), failing=[unavailable]) == ["a"]  # 载入对账只发一次
        assert await run(("a", False), failing=[aborted, unavailable]) == ["a"] * 3  # 对方要求重放：重试到确认
        assert await run(("a", True), ("b", True)) == ["a", "b"]  # 在途时又换了：补发最新的
        assert await run(("a", True), failing=[_Failure(grpc.StatusCode.PERMISSION_DENIED)]) == ["a"]
        await sync.close()

    with caplog.at_level(logging.ERROR, appearance_directory_sync.__name__):
        asyncio.run(exercise())
    assert caplog.text.count("directory_appearance_sync_abandoned") == 1


def test_zone_switch_defaults_off_and_rejects_quoted_booleans(tmp_path):
    assert Settings().cosmetic_gift_send_enabled is False
    path = tmp_path / "scene.toml"
    path.write_text('cosmetic_gift_send_enabled = "false"\n', encoding="utf-8")
    with pytest.raises(ValueError, match="cosmetic_gift_send_enabled"):
        Settings.load(path).validate("local")


def test_retry_backoff_is_capped():
    delays = [min(2 ** min(attempt, 6), scene_cosmetic_gift._MAX_RETRY_DELAY_S) for attempt in range(1, 9)]
    assert delays == [2, 4, 8, 16, 32, 60, 60, 60]
