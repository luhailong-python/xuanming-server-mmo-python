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
from xuanming import metrics
from xuanming.data import ConfigTables
from xuanming.data.asset_ledger import Outcome, canonical
from xuanming.data.navigation import NavigationMesh, load_navigation
from xuanming.nodes.player_inbox import GM, ConsumerEvent, DeferReason, LeaveAckResult, SceneInbox
from xuanming.nodes.scene_assets import AssetOpVersionSkewWhere
from xuanming.nodes.scene_battle import Freeze, RecentResultEvent, SceneBattle
from xuanming.nodes.scene_mail_outbox import MailOutboxStuckReason, SceneMailOutbox
from xuanming.player_inbox.errors import ERR_PAYLOAD_INVALID
from xuanming.player_inbox.model import (
    DOMAIN_COSMETIC_GIFT,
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
    # 收回与到账同一个域：按投递顺序消费，收回不会跑到到账前面。
    assert registry.type_entry(MSG_COSMETIC_GIFT_REVOKE).domain == DOMAIN_COSMETIC_GIFT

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
            metrics_text = metrics.render()
            assert "scene_player_inbox_consumer_enabled 1" in metrics_text
            assert "scene_player_inbox_registry_broken 0" in metrics_text
            assert 'scene_player_inbox_halted_player_domains{reason="unknown_type"} 1' in metrics_text
            assert 'scene_player_inbox_events_total{event="stale_owner"} 2' in metrics_text
            assert 'scene_player_inbox_events_total{event="unknown_type"} 1' in metrics_text
            assert 'scene_player_inbox_deferral_starts_total{reason="stale_owner"} 1' in metrics_text
            assert 'scene_player_inbox_leave_ack_total{result="sent"} 1' in metrics_text
            assert 'scene_player_inbox_leave_ack_total{result="not_durable"} 1' in metrics_text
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
                    return SimpleNamespace(error_message=SimpleNamespace(id=mode["tip"]), mail_id=0)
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
            # 2) 邮箱满（17002）等玩家删信，不算卡住；附件无效（17003）要人处理
            mode.update(step=1, tip=17002)
            await outbox._send_one(player)
            assert outbox.stuck_count(MailOutboxStuckReason.MAIL_REJECTED) == 0
            mode["tip"] = 17003
            await outbox._send_one(player)
            assert outbox.stuck_count(MailOutboxStuckReason.MAIL_REJECTED) == 1
            # 3) signature_rejected (UNAUTHENTICATED)
            mode["step"] = 2
            await outbox._send_one(player)
            assert outbox.stuck_count(MailOutboxStuckReason.SIGNATURE_REJECTED) == 1

            outbox_metrics = metrics.render()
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

            asset_metrics = metrics.render()
            assert 'scene_asset_op_version_skew_total{where="asset_currency"} 1' in asset_metrics
            assert "scene_asset_op_owner_epoch_unknown_total 1" in asset_metrics
        finally:
            await outbox.close()
            await scene.close()

    asyncio.run(exercise())


def test_battle_terminal_query_unknown_is_counted():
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
        battle.record_recent_result_event(RecentResultEvent.RECORDED)
        battle.record_recent_result_event(RecentResultEvent.PUBLISHED)
        battle.record_item_guid_shortage(requested=True)
        battle.record_item_guid_shortage(requested=False)

        settlement_metrics = metrics.render()
        assert 'scene_battle_result_events_total{event="recorded"} 1' in settlement_metrics
        assert 'scene_battle_result_events_total{event="published"} 1' in settlement_metrics
        assert 'scene_battle_settlement_item_guid_shortage_total{top_up="requested"} 1' in settlement_metrics
        assert 'scene_battle_settlement_item_guid_shortage_total{top_up="cannot_help"} 1' in settlement_metrics
        assert "scene_battle_terminal_query_unknown_total 1" in settlement_metrics

    asyncio.run(exercise())


def test_strict_mask_and_mesh_approach_pathfinding_parity():
    tables = ConfigTables()
    meshes = load_navigation(tables)
    strict = meshes[30]
    row = tables["BaseScene"].get(30)
    spawn = (row.spawn_x, row.spawn_y, row.spawn_z)
    assert strict.snap(spawn) == spawn

    # 严格寻路拒绝阻挡点与越界点；贴近寻路返回起点连通域最近合法点且逐段合法。
    blocked = (88.75, 73.25, 0.0)
    assert strict.find_path(spawn, blocked) is None
    path = strict.find_approach_path(spawn, blocked)
    assert path is not None and len(path) >= 2
    assert all(strict.validate_move(a, b)[0] for a, b in zip(path, path[1:]))
    assert strict.find_approach_path(path[-1], blocked) == (path[-1],)
    assert strict.find_approach_path(spawn, (float("inf"), 0.0, 0.0)) is None

    # 纯 Detour 网格贴近寻路（含拐点擦墙修复与逐段验真）。
    main = NavigationMesh.from_bytes(files("xuanming.data").joinpath("nav", "main_scene.bin").read_bytes())
    start = (133.0, 199.0, 0.0)
    target_in_wall = (210.0, 199.0, 0.0)
    assert main.find_path(start, target_in_wall) is None
    mesh_path = main.find_approach_path(start, target_in_wall)
    assert mesh_path is not None and len(mesh_path) >= 2
    assert all(main.validate_move(a, b)[0] for a, b in zip(mesh_path, mesh_path[1:]))
    assert main.find_approach_path(mesh_path[-1], target_in_wall) == (mesh_path[-1],)
