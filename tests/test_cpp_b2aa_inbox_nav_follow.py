"""对照 C++ da97bfb11..b2aa309f9 增量的 PlayerInbox/外观赠礼/出箱/资产/战斗/跟随指标与凌河渡贴近寻路单测。"""

from __future__ import annotations

import asyncio
from dataclasses import replace
import hmac
import time
from importlib.resources import files
from types import SimpleNamespace

import grpc
import pytest

from test_scene_assets import _scene
from xuanming.data import ConfigTables
from xuanming.data.asset_inventory import balance
from xuanming.data.asset_ledger import Outcome, canonical
from xuanming.data.navigation import NavigationMesh, load_navigation
from xuanming.nodes.player_inbox import (
    APPLIED,
    BATTLE,
    COSMETIC_GIFT,
    COSMETIC_GIFT_INVALID_TARGET,
    GM,
    PAYLOAD_INVALID,
    REJECTED,
    ConsumerEvent,
    DeferReason,
    LeaveAckResult,
    SceneInbox,
)
from xuanming.nodes.scene_appearance import SceneAppearance, test_packed_bit
from xuanming.nodes.scene_assets import AssetOpVersionSkewWhere
from xuanming.nodes.scene_battle import Freeze, RecentResultEvent, SceneBattle
from xuanming.nodes.scene_mail_outbox import MailOutboxStuckReason, SceneMailOutbox
from xuanming.nodes.team_follow_formation import (
    TeamFollowAttachPlacement,
    TeamFollowIntentChange,
    TeamFollowMetrics,
    TeamFollowRecheckReason,
    TeamFollowSkipReason,
)
from xuanming.player_inbox.errors import ERR_PAYLOAD_INVALID
from xuanming.player_inbox.model import (
    DOMAIN_COSMETIC_GIFT,
    DOMAIN_GM_SANCTION,
    INT64_MAX,
    MSG_COSMETIC_GIFT_CREDIT,
    MSG_COSMETIC_GIFT_REFUND,
    MSG_COSMETIC_GIFT_REVOKE,
    PRODUCER_SCENE,
    VALID_PRODUCERS,
)
from xuanming.player_inbox.registry import InboxRegistry
from xuanming.protocol import Protocol


class _FakeInboxPeer:
    def __init__(self, protocol: Protocol, items_by_domain: dict[int, list[dict]], *, fence: int = 3):
        self.protocol = protocol
        self.items_by_domain = items_by_domain
        self.fence = fence
        self.acks: list[tuple[int, list[tuple[int, int, int]]]] = []
        self.ack_results_override = None

    async def fetch(self, player, domain, correlation, cursor):
        items = self.items_by_domain.get(domain, [])
        return self.protocol.message(
            "player_inbox.FetchPlayerInboxResponse",
            player_id=player.player_id,
            domain=domain,
            correlation_id=correlation,
            fence=self.fence,
            items=items,
        )

    async def ack(self, player, domain, correlation, reports):
        self.acks.append((domain, [(r.seq, r.outcome, r.reason) for r in reports]))
        if self.ack_results_override is not None:
            return self.ack_results_override(player, domain, correlation, reports)
        return self.protocol.message(
            "player_inbox.AckPlayerInboxResponse",
            player_id=player.player_id,
            domain=domain,
            correlation_id=correlation,
            fence=3,
            results=[{"seq": r.seq, "result": 1, "state": r.outcome + 1} for r in reports],
        )


def test_player_inbox_registry_validates_cosmetic_gift_types_and_domain():
    protocol = Protocol()
    registry = InboxRegistry(protocol)

    assert PRODUCER_SCENE in VALID_PRODUCERS
    gift_domain = registry.domain_spec(DOMAIN_COSMETIC_GIFT)
    assert gift_domain is not None and gift_domain.max_pending == 64 and gift_domain.requires_out_of_battle

    assert registry.type_entry(MSG_COSMETIC_GIFT_CREDIT).domain == DOMAIN_COSMETIC_GIFT
    assert registry.type_entry(MSG_COSMETIC_GIFT_REFUND).domain == DOMAIN_COSMETIC_GIFT
    assert registry.type_entry(MSG_COSMETIC_GIFT_REVOKE).domain == DOMAIN_GM_SANCTION

    allowed = registry.parse_enqueue_types([
        "PLAYER_INBOX_MSG_COSMETIC_GIFT_CREDIT",
        "PLAYER_INBOX_MSG_COSMETIC_GIFT_REFUND",
        "PLAYER_INBOX_MSG_COSMETIC_GIFT_REVOKE",
    ])
    assert allowed == frozenset((MSG_COSMETIC_GIFT_CREDIT, MSG_COSMETIC_GIFT_REFUND, MSG_COSMETIC_GIFT_REVOKE))

    good_credit = protocol.message(
        "player_inbox.CosmeticGiftCreditPayload",
        gift_id=101,
        sender_player_id=88,
        sender_name="林清源",
        target_kind=5,
        target_id_u32=1,
        paid_diamond=180,
    ).SerializeToString(deterministic=True)
    entry, err = registry.validate_payload(MSG_COSMETIC_GIFT_CREDIT, allowed, good_credit)
    assert err == 0 and entry is not None

    bad_credit = protocol.message(
        "player_inbox.CosmeticGiftCreditPayload",
        gift_id=101,
        sender_player_id=88,
        target_kind=6,
        paid_diamond=180,
    ).SerializeToString(deterministic=True)
    _, err = registry.validate_payload(MSG_COSMETIC_GIFT_CREDIT, allowed, bad_credit)
    assert err == ERR_PAYLOAD_INVALID

    good_refund = protocol.message(
        "player_inbox.CosmeticGiftRefundPayload",
        gift_id=101,
        recipient_player_id=99,
        refund_diamond=180,
        reason="recipient_already_owned",
    ).SerializeToString(deterministic=True)
    _, err = registry.validate_payload(MSG_COSMETIC_GIFT_REFUND, allowed, good_refund)
    assert err == 0

    bad_refund = protocol.message(
        "player_inbox.CosmeticGiftRefundPayload",
        gift_id=101,
        refund_diamond=INT64_MAX + 1,
    ).SerializeToString(deterministic=True)
    _, err = registry.validate_payload(MSG_COSMETIC_GIFT_REFUND, allowed, bad_refund)
    assert err == ERR_PAYLOAD_INVALID

    good_revoke = protocol.message(
        "player_inbox.CosmeticGiftRevokePayload",
        gift_id=101,
        sender_player_id=88,
        target_kind=5,
        target_id_u32=1,
        reason="chargeback",
    ).SerializeToString(deterministic=True)
    _, err = registry.validate_payload(MSG_COSMETIC_GIFT_REVOKE, allowed, good_revoke)
    assert err == 0

    bad_revoke = protocol.message(
        "player_inbox.CosmeticGiftRevokePayload",
        gift_id=0,
        target_kind=5,
    ).SerializeToString(deterministic=True)
    _, err = registry.validate_payload(MSG_COSMETIC_GIFT_REVOKE, allowed, bad_revoke)
    assert err == ERR_PAYLOAD_INVALID


def test_scene_inbox_cosmetic_gift_credit_duplicate_refund_and_revoke(tmp_path):
    async def exercise():
        protocol, scene, assets, _ = await _scene(tmp_path)
        tables = assets.tables
        appearance = scene.appearance = SceneAppearance(scene, tables, assets)
        showcase_rows = [row for row in tables["CosmeticShowcase"].rows() if int(row.enabled) != 0]
        assert showcase_rows
        showcase = showcase_rows[0]
        showcase_id = int(showcase.id)
        showcase_bit = int(tables["CosmeticShowcase"].bit_index(showcase_id))

        dispatched_refunds: list[tuple[int, object]] = []
        credit_payload = protocol.message(
            "player_inbox.CosmeticGiftCreditPayload",
            gift_id=7001,
            sender_player_id=502,
            sender_name="赠礼道友",
            target_kind=5,
            target_id_u32=showcase_id,
            paid_diamond=180,
        ).SerializeToString(deterministic=True)
        dup_credit_payload = protocol.message(
            "player_inbox.CosmeticGiftCreditPayload",
            gift_id=7002,
            sender_player_id=502,
            sender_name="赠礼道友",
            target_kind=5,
            target_id_u32=showcase_id,
            paid_diamond=180,
        ).SerializeToString(deterministic=True)
        bad_credit_payload = protocol.message(
            "player_inbox.CosmeticGiftCreditPayload",
            gift_id=7003,
            sender_player_id=502,
            target_kind=5,
            target_id_u32=999999,
            paid_diamond=180,
        ).SerializeToString(deterministic=True)
        refund_payload = protocol.message(
            "player_inbox.CosmeticGiftRefundPayload",
            gift_id=7002,
            recipient_player_id=503,
            refund_diamond=180,
            reason="recipient_already_owned",
        ).SerializeToString(deterministic=True)
        revoke_payload = protocol.message(
            "player_inbox.CosmeticGiftRevokePayload",
            gift_id=7001,
            sender_player_id=502,
            target_kind=5,
            target_id_u32=showcase_id,
            reason="payment_reversal",
        ).SerializeToString(deterministic=True)

        peer = _FakeInboxPeer(
            protocol,
            {
                COSMETIC_GIFT: [
                    {"seq": 1, "request_id": 7001, "msg_type": MSG_COSMETIC_GIFT_CREDIT, "payload": credit_payload},
                    {"seq": 2, "request_id": 7002, "msg_type": MSG_COSMETIC_GIFT_CREDIT, "payload": dup_credit_payload},
                    {"seq": 3, "request_id": 7003, "msg_type": MSG_COSMETIC_GIFT_CREDIT, "payload": bad_credit_payload},
                    {"seq": 4, "request_id": 7004, "msg_type": MSG_COSMETIC_GIFT_REFUND, "payload": refund_payload},
                ],
                GM: [
                    {"seq": 1, "request_id": 8001, "msg_type": MSG_COSMETIC_GIFT_REVOKE, "payload": revoke_payload},
                ],
            },
        )
        inbox = scene.inbox = SceneInbox(
            scene,
            peer,
            None,
            assets,
            on_cosmetic_gift_refund=lambda sid, msg: dispatched_refunds.append((sid, msg)),
        )
        player = scene.locations[1].players[1]
        try:
            await inbox._poll(1, COSMETIC_GIFT)
            assert (1, COSMETIC_GIFT) not in inbox._halted
            assert peer.acks[0] == (
                COSMETIC_GIFT,
                [
                    (1, APPLIED, 0),
                    (2, APPLIED, 0),
                    (3, REJECTED, COSMETIC_GIFT_INVALID_TARGET),
                    (4, APPLIED, 0),
                ],
            )
            saved = scene.rows.assemble(player.snapshot)
            assert test_packed_bit(bytes(saved.profile_component.showcase_cosmetic_owned_bits), showcase_bit)
            assert balance(saved, 1) == 180
            assert len(dispatched_refunds) == 1
            assert dispatched_refunds[0][0] == 502
            assert dispatched_refunds[0][1].gift_id == 7002
            assert dispatched_refunds[0][1].refund_diamond == 180

            # 穿戴该排面装饰后再经 GM 域收件箱撤单回收，位图与已穿戴槽位须同时清空。
            saved.profile_component.equipped_showcase_cosmetics[int(showcase.slot_kind)] = showcase_id
            await scene.commit_player_data(player, saved)

            await inbox._poll(1, GM)
            assert peer.acks[1] == (GM, [(1, APPLIED, 0)])
            after_revoke = scene.rows.assemble(player.snapshot)
            assert not test_packed_bit(bytes(after_revoke.profile_component.showcase_cosmetic_owned_bits), showcase_bit)
            assert int(showcase.slot_kind) not in dict(after_revoke.profile_component.equipped_showcase_cosmetics)

            # 校验无效载荷按确定性 REJECTED + PAYLOAD_INVALID 拒绝而不停域。
            peer.items_by_domain[COSMETIC_GIFT] = [
                {"seq": 5, "request_id": 7005, "msg_type": MSG_COSMETIC_GIFT_REFUND, "payload": b"\x80"},
            ]
            await inbox._poll(1, COSMETIC_GIFT)
            assert (1, COSMETIC_GIFT) not in inbox._halted
            assert peer.acks[2] == (COSMETIC_GIFT, [(5, REJECTED, PAYLOAD_INVALID)])
        finally:
            await scene.close()

    asyncio.run(exercise())


def test_scene_inbox_metrics_consumer_events_and_leave_ack(tmp_path):
    async def exercise():
        protocol, scene, assets, _ = await _scene(tmp_path)
        stale_peer = _FakeInboxPeer(protocol, {GM: []}, fence=5)
        inbox = scene.inbox = SceneInbox(scene, stale_peer, None, assets)
        player = scene.locations[1].players[1]
        try:
            await inbox._poll(1, GM)
            assert inbox.consumer_event_count(ConsumerEvent.STALE_OWNER) == 1
            assert inbox.deferral_start_count(DeferReason.STALE_OWNER) == 1
            # 同一原因连续延后不重复增加 deferral_starts。
            await inbox._poll(1, GM)
            assert inbox.consumer_event_count(ConsumerEvent.STALE_OWNER) == 2
            assert inbox.deferral_start_count(DeferReason.STALE_OWNER) == 1

            # 未知消息类型触发 UNKNOWN_TYPE 计数并停域。
            stale_peer.fence = 3
            stale_peer.items_by_domain[GM] = [{"seq": 1, "request_id": 91, "msg_type": 999}]
            await inbox._poll(1, GM)
            assert inbox.consumer_event_count(ConsumerEvent.UNKNOWN_TYPE) == 1
            assert (1, GM) in inbox._halted

            inbox.record_leave_ack(LeaveAckResult.SENT)
            inbox.record_leave_ack(LeaveAckResult.NOT_DURABLE)
            metrics_text = inbox.render_metrics()
            assert "scene_player_inbox_consumer_enabled 1" in metrics_text
            assert "scene_player_inbox_registry_broken 0" in metrics_text
            assert 'scene_player_inbox_halted_player_domains{reason="unknown_type"} 1' in metrics_text
            assert 'scene_player_inbox_events_total{event="stale_owner"} 2' in metrics_text
            assert 'scene_player_inbox_events_total{event="unknown_type"} 1' in metrics_text
            assert 'scene_player_inbox_deferral_starts_total{reason="stale_owner"} 1' in metrics_text
            assert 'scene_player_inbox_leave_ack_total{result="sent"} 1' in metrics_text
            assert 'scene_player_inbox_leave_ack_total{result="not_durable"} 1' in metrics_text
            assert "scene_player_inbox_consumer_enabled 1" in scene.render_prometheus_metrics()
        finally:
            await scene.close()

    asyncio.run(exercise())


def test_mail_outbox_stuck_metrics_and_asset_op_metrics(tmp_path):
    async def exercise():
        protocol, scene, assets, _ = await _scene(tmp_path)
        player = scene.locations[1].players[1]

        class _UnauthError(grpc.RpcError):
            def code(self):
                return grpc.StatusCode.UNAUTHENTICATED

        mode = {"step": 0}

        class _StubSender:
            def secret(self):
                return b"" if mode["step"] == 0 else b"k" * 32

            async def __call__(self, _player_id, _entry):
                if mode["step"] == 1:
                    return SimpleNamespace(error_message=SimpleNamespace(id=17002), mail_id=0)
                raise _UnauthError()

            async def close(self):
                pass

        async def _alloc():
            return 301

        outbox = scene.mail_outbox = SceneMailOutbox(scene, _alloc, _StubSender())
        try:
            data = scene.rows.assemble(player.snapshot)
            entry = data.mail_outbox.entries.add(
                request_id=301, source=1, source_id=10, title="补偿", body="正文",
            )
            entry.items.add(config_id=1, count=1)
            await scene.commit_player_data(player, data)

            # 1) no_secret
            await outbox._send_one(player)
            assert outbox.stuck_count(MailOutboxStuckReason.NO_SECRET) == 1
            # 2) mail_rejected (tip=17002)
            mode["step"] = 1
            await outbox._send_one(player)
            assert outbox.stuck_count(MailOutboxStuckReason.MAIL_REJECTED) == 1
            # 3) signature_rejected (UNAUTHENTICATED)
            mode["step"] = 2
            await outbox._send_one(player)
            assert outbox.stuck_count(MailOutboxStuckReason.SIGNATURE_REJECTED) == 1

            outbox_metrics = outbox.render_metrics()
            assert 'scene_mail_outbox_stuck_total{reason="no_secret"} 1' in outbox_metrics
            assert 'scene_mail_outbox_stuck_total{reason="mail_rejected"} 1' in outbox_metrics
            assert 'scene_mail_outbox_stuck_total{reason="signature_rejected"} 1' in outbox_metrics

            # AssetOp 指标：owner_epoch 未知 + 未知币种 + 未知物品配置。
            secret = b"s" * 32
            assets._secrets["guild"] = secret
            req_currency = protocol.message(
                "AssetOpRequest",
                player_id=1,
                stream=1,
                stream_epoch=1,
                seq=1,
                tx_type=24,
                bundle={"currencies": [{"currency_type": 999, "amount": 5}]},
            )
            req_currency.auth.caller = "guild"
            req_currency.auth.timestamp_ms = time.time_ns() // 1_000_000
            req_currency.auth.signature_hex = hmac.digest(secret, canonical("debit", req_currency), "sha256").hex()
            resp = await assets.debit(req_currency)
            assert resp.outcome == Outcome.RETRY
            assert assets.version_skew_count(AssetOpVersionSkewWhere.CURRENCY) == 1

            player.snapshot = replace(player.snapshot, owner_epoch=0)
            resp2 = await assets.debit(req_currency)
            assert resp2.outcome == Outcome.RETRY
            assert assets.owner_epoch_unknown_count() == 1

            asset_metrics = assets.render_metrics()
            assert 'scene_asset_op_version_skew_total{where="asset_currency"} 1' in asset_metrics
            assert "scene_asset_op_owner_epoch_unknown_total 1" in asset_metrics
        finally:
            await outbox.close()
            await scene.close()

    asyncio.run(exercise())


def test_battle_terminal_query_unknown_and_team_follow_metrics():
    async def exercise():
        protocol = Protocol()
        clock = SimpleNamespace(now=10_000)
        scene = SimpleNamespace(
            protocol=protocol,
            locations={},
            rows=SimpleNamespace(assemble=lambda s: s),
        )

        async def _retry_match(_path, _body):
            return protocol.message("match.GetBattleTerminalDecisionResponse", retry=True).SerializeToString()

        battle = SceneBattle(
            scene,
            None,
            now_ms=lambda: clock.now,
            match_call=_retry_match,
            terminal_secret=b"t" * 32,
        )
        assert await battle._decision(8801) is None
        assert battle.terminal_query_unknown_count() == 1
        battle.record_recent_result_event(RecentResultEvent.RECORDED)
        battle.record_recent_result_event(RecentResultEvent.PUBLISHED)
        battle.record_item_guid_shortage(requested=True)
        battle.record_item_guid_shortage(requested=False)

        settlement_metrics = battle.render_battle_settlement_metrics()
        assert 'scene_battle_result_events_total{event="recorded"} 1' in settlement_metrics
        assert 'scene_battle_result_events_total{event="published"} 1' in settlement_metrics
        assert 'scene_battle_settlement_item_guid_shortage_total{top_up="requested"} 1' in settlement_metrics
        assert 'scene_battle_settlement_item_guid_shortage_total{top_up="cannot_help"} 1' in settlement_metrics
        assert "scene_battle_terminal_query_unknown_total 1" in settlement_metrics

        tf = TeamFollowMetrics()
        tf.count_skipped(TeamFollowSkipReason.FORMATION_FULL)
        tf.count_recheck(TeamFollowRecheckReason.LEADER_SETTLED)
        tf.count_intent(TeamFollowIntentChange.CLIENT_FOLLOW)
        tf.count_attached(TeamFollowAttachPlacement.WALK)
        tf.count_detached(1)
        tf.count_dissolved(6)
        tf.count_placed_fell_behind()
        tf.count_restarted()
        tf.count_await_leader_expired()

        tf_text = tf.render_metrics()
        assert 'scene_team_follow_events_total{event="skipped",reason="formation_full"} 1' in tf_text
        assert 'scene_team_follow_events_total{event="recheck",reason="leader_settled"} 1' in tf_text
        assert 'scene_team_follow_events_total{event="intent",reason="client_follow"} 1' in tf_text
        assert 'scene_team_follow_events_total{event="detached",reason="TEAM_FOLLOW_STOP_REASON_LEFT_FOLLOW"} 1' in tf_text
        assert 'scene_team_follow_events_total{event="dissolved",reason="TEAM_FOLLOW_STOP_REASON_LEADER_GONE"} 1' in tf_text
        assert 'scene_team_follow_events_total{event="placed",reason="fell_behind"} 1' in tf_text
        assert 'scene_team_follow_events_total{event="restarted"} 1' in tf_text
        assert 'scene_team_follow_events_total{event="await_leader_expired"} 1' in tf_text
        assert 'scene_team_follow_attached_total{placement="walk"} 1' in tf_text

    asyncio.run(exercise())


def test_linghe_ferry_and_mesh_approach_pathfinding_parity():
    tables = ConfigTables()
    meshes = load_navigation(tables)
    ferry = meshes[7]
    row7 = tables["BaseScene"].get(7)
    spawn = (row7.spawn_x, row7.spawn_y, row7.spawn_z)
    assert ferry.snap(spawn) == spawn

    # 严格寻路拒绝阻挡点与越界点；贴近寻路返回起点连通域最近合法岸边且逐段合法。
    blocked = (407.6453857421875, 0.75, 0.0)
    assert ferry.find_path(spawn, blocked) is None
    path = ferry.find_approach_path(spawn, blocked)
    assert path is not None and len(path) >= 2
    assert all(ferry.validate_move(a, b)[0] for a, b in zip(path, path[1:]))
    assert ferry.find_approach_path(path[-1], blocked) == (path[-1],)
    assert ferry.find_approach_path(spawn, (float("inf"), 0.0, 0.0)) is None

    # 纯 Detour 网格贴近寻路（含拐点擦墙修复与逐段验真）。
    main = NavigationMesh.from_bytes(files("xuanming.data").joinpath("nav", "main_scene.bin").read_bytes())
    start = (133.0, 199.0, 0.0)
    target_in_wall = (210.0, 199.0, 0.0)
    assert main.find_path(start, target_in_wall) is None
    mesh_path = main.find_approach_path(start, target_in_wall)
    assert mesh_path is not None and len(mesh_path) >= 2
    assert all(main.validate_move(a, b)[0] for a, b in zip(mesh_path, mesh_path[1:]))
    assert main.find_approach_path(mesh_path[-1], target_in_wall) == (mesh_path[-1],)
