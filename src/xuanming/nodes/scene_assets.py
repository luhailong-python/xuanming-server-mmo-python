"""Scene 资产权限、结局账本以及客户端货币和背包写入口。"""

from __future__ import annotations

import logging
import os
import time
from enum import IntEnum
from inspect import isawaitable
from secrets import randbelow

from google.protobuf.message import DecodeError

from ..data import StoreRejected, StoreUnavailable
from ..data.asset_anomaly import AssetAnomaly
from ..data.asset_audit import AssetAudit
from ..data.asset_inventory import (
    BAG_CAPACITY, BAG_FULL, BAG_INSUFFICIENT, BLOCKED, FEATURE_UNAVAILABLE, INSUFFICIENT,
    INVALID, INVALID_DATA, UNAVAILABLE, AssetInventory, bag_capacity, balance, carries_unknown,
    clone, held_item_count,
)
from ..data.asset_ledger import (
    CALLERS, INSTANCE_LIMIT, INT64_MAX, UINT64_MAX, Outcome, authorized, classify,
    find_receipt, find_stream, receipt_matches, record, valid,
)
from ..data.asset_anomaly import AssetGain
from ..data import client_request
from ..metrics import Counter
from .scene_equip_tables import equipment_table_problems
from .scene_player import _bag, _scaled

logger = logging.getLogger(__name__)

_ASSET_BAG_FULL = 27001
_IN_BATTLE = 27002
_FROZEN = 27003
_INVALID_BUNDLE = 27004
_NOT_HERE = 27006
_PARTIAL = 27007
_AUTH_FAILED = 27008
_EQUIP_GRANT_INVALID = 28009
_EQUIP_FROZEN = 28008
_EQUIP_IN_BATTLE = 28007
_EQUIP_INTERNAL = 28010
_ENHANCE_UNAVAILABLE = 28011
_ENHANCE_MAX = 28012
_ENHANCE_MATERIAL = 28013
_ENHANCE_GOLD = 28014
_ENHANCE_LEVEL_CHANGED = 28022
_EQUIP_BIND_CONFIRM_REQUIRED = 28027
_V1_GUARANTEED_MAX_ENHANCE_LEVEL = 10
_V1_MAX_ENHANCE_LEVEL = 15
_V1_ENHANCE_BONUS_PER_LEVEL = 200
_V1_HIGH_ENHANCE_BONUS_PER_LEVEL = 100
_V1_TOP_ENHANCE_BONUS_PERMYRIAD = 2500
_PERMYRIAD_BASE = 10_000
_GEM_INVALID = 28015
_GEM_NOT_OWNED = 28016
_SOCKET_INVALID = 28017
_SOCKET_OCCUPIED = 28018
_SOCKET_EMPTY = 28019
_GEM_TYPE_MISMATCH = 28020
_GEM_BAG_FULL = 28021
_TEMPORARY_BUSY = 6017
_BAG_EXPAND_MAX_REACHED = 6018
_BAG_EXPAND_PRICE_CHANGED = 6019
_CLIENT_REQUEST_KIND_BAG_EXPAND = 36
_TX_BAG_EXPAND = 59
_WAREHOUSE_BAG_TYPE = 1
_WAREHOUSE_DEFAULT_CAPACITY = 200
_WAREHOUSE_EXPAND_STEP = 20
_WAREHOUSE_MAX_CAPACITY = 300
_WAREHOUSE_EXPAND_PRICE_DIAMOND = 60
_TX_AUCTION_RETURN = 30
_TX_PAYMENT_REVERSAL = 31  # 真钱付款被渠道撤销后，把官方订单发放的东西扣回
_TX_GUILD_BOUNTY_REFUND = 63
_TX_GUILD_EMBLEM_REFUND = 64
# 帮会流上不判获取封禁的两种退款（追杀令本金退还发布人、帮徽买断原额退回）：只许退回当初扣走的那一种货币。
_GUILD_REFUND_TX = frozenset({_TX_GUILD_BOUNTY_REFUND, _TX_GUILD_EMBLEM_REFUND})
CURRENCY_GOLD = 0
CURRENCY_DIAMOND = 1
CURRENCY_BIND_DIAMOND = 2
CURRENCY_BIND_GOLD = 3
# 策划口径永久仅自用绑定道具（商店 / 邮件 / 系统入包均强制 bound = True，禁止经任何发奖通道洗成可交易）。
ALWAYS_BOUND_ITEM_IDS = frozenset({3404, 3405, 3408, 3409, 3410, 3421})
SEALED_SKILL_BOOK_CONFIG_ID = 3414
_RULES = {
    1: ("debit", (24, 41, 62)),
    2: ("credit", (25, 26, 42, 43, _TX_GUILD_BOUNTY_REFUND, _TX_GUILD_EMBLEM_REFUND)),
    3: ("debit", (1, 3, 4, _TX_PAYMENT_REVERSAL)),
    4: ("credit", (1, 4, 30)),
    5: ("credit", (2, 8, 9)),
    6: ("debit", (19,)),
}


class AssetOpVersionSkewWhere(IntEnum):
    """资产通道遇到版本错位回 RETRY+kFeatureUnavailable 的位置枚举（对齐 C++ asset_op_system::VersionSkewWhere）。"""

    DEBIT = 0
    RECALL_DEBT = 1
    RECALL = 2
    REQUEST = 3
    CURRENCY = 4
    CONFIG = 5


ASSET_OP_VERSION_SKEW_NAMES: tuple[str, ...] = (
    "asset_debit",
    "asset_recall_debt",
    "asset_recall",
    "asset_request",
    "asset_currency",
    "asset_config",
)
assert len(ASSET_OP_VERSION_SKEW_NAMES) == len(AssetOpVersionSkewWhere)
_VERSION_SKEW = Counter(
    "scene_asset_op_version_skew_total",
    "Asset channel requests on this scene node since process start answered RETRY with kFeatureUnavailable because this version "
    "cannot interpret them, by where.", {"where": ASSET_OP_VERSION_SKEW_NAMES})
_OWNER_EPOCH_UNKNOWN = Counter(
    "scene_asset_op_owner_epoch_unknown_total",
    "Asset channel requests on this scene node since process start answered RETRY because the player's ownership epoch was never minted.")


class SceneAssets(AssetInventory):
    def __init__(
        self,
        scene,
        tables,
        secrets=None,
        *,
        allow_gm: bool = False,
        allocate_item_id=None,
        blocked_gain=None,
        in_battle=None,
        emit_audit=None,
        allocate_tx_id=None,
        emit_anomaly=None,
        anomaly_journal_path=None,
    ) -> None:
        super().__init__(scene.protocol, tables, allocate_item_id, blocked_gain=blocked_gain)
        self.scene = scene
        supplied = (
            {caller: os.environ.get(f"MMORPG_ASSET_OP_SECRET_{caller.upper()}", "") for caller in set(CALLERS.values())}
            if secrets is None else secrets
        )
        self._secrets = {
            caller: (secret.encode("utf-8") if isinstance(secret, str) else secret).strip()
            for caller, secret in supplied.items()
        }
        self.allow_gm = allow_gm
        self._in_battle = in_battle
        if (emit_audit is None) != (allocate_tx_id is None):
            raise ValueError("资产流水发布器与流水号段必须同时配置")
        self._audit = None if emit_audit is None else AssetAudit(
            self.protocol, scene.info.zone_id, self.currency_types, tables, emit_audit, allocate_tx_id,
        )
        self.anomaly = AssetAnomaly(
            self._is_current_player, emit_anomaly, journal_path=anomaly_journal_path,
        )

    @staticmethod
    def _count_version_skew(where: AssetOpVersionSkewWhere) -> None:
        _VERSION_SKEW.inc(where=ASSET_OP_VERSION_SKEW_NAMES[where])

    @staticmethod
    def version_skew_count(where: AssetOpVersionSkewWhere) -> int:
        """读取进程内指定资产通道版本错位累计计数。"""
        return _VERSION_SKEW.value(where=ASSET_OP_VERSION_SKEW_NAMES[where])

    @staticmethod
    def owner_epoch_unknown_count() -> int:
        """读取进程内因 owner_epoch 未铸造被拦截的资产请求累计计数。"""
        return _OWNER_EPOCH_UNKNOWN.value()

    async def close(self) -> None:
        await self.anomaly.close()
        if self._audit is not None:
            await self._audit.close()

    def _is_current_player(self, player) -> bool:
        world = self.scene.locations.get(player.player_id)
        return world is not None and world.players.get(player.player_id) is player

    @property
    def audit_enabled(self) -> bool:
        return self._audit is not None

    def make_audit_callback(self, player, before_data, after_data, tx_type, *, gains=(), **options):
        batch = None
        if self._audit is not None and before_data is not None and tx_type:
            batch = self._audit.prepare(player.player_id, before_data, after_data, tx_type, **options)
        if not gains and (batch is None or not batch.entries):
            return None
        earned = tuple(gains)
        timestamp = self.anomaly.now()

        async def committed(_snapshot):
            if batch is not None and batch.entries:
                self._audit.enqueue(batch)
            for gain in earned:
                await self.anomaly.record(player, gain, timestamp)

        return committed

    def validate_tables(self) -> bool:
        problems = equipment_table_problems(self)
        for problem in problems:
            logger.error("Equipment table validation failed: %s", problem)
        return not problems

    def grpc_methods(self) -> dict:
        return {
            "AssetDebit": self.debit,
            "AssetCredit": self.credit,
            "AssetAbortDebit": self.abort_debit,
            "AssetAckReceipt": self.ack_receipt,
        }

    def register_client_handlers(self) -> None:
        register = self.scene.register
        for method in ("GmAddCurrency", "GmDeductCurrency", "GmBlockCurrency", "GmUnblockCurrency"):
            register("SceneCurrencyClientPlayer", method, self._wallet_rpc, mutating=True)
        register("SceneBagClientPlayer", "SortBag", self._sort_rpc, mutating=True)
        register("SceneBagClientPlayer", "GmGrantItem", self._grant_rpc, mutating=True)
        register("SceneBagClientPlayer", "EquipItem", self._wear_rpc, mutating=True)
        register("SceneBagClientPlayer", "UnequipItem", self._wear_rpc, mutating=True)
        register("SceneBagClientPlayer", "RetrieveTemporaryItems", self._retrieve_rpc, mutating=True)
        register("SceneBagClientPlayer", "EnhanceEquip", self._enhance_rpc, mutating=True)
        register("SceneBagClientPlayer", "InlayGem", self._gem_rpc, mutating=True)
        register("SceneBagClientPlayer", "RemoveGem", self._gem_rpc, mutating=True)
        register("SceneBagClientPlayer", "ExpandBagCapacity", self._expand_bag_rpc, mutating=True)
        # 包装默认 GetBag 处理器，补充 bound / V1 强化预览 / will_bind_on_enhance / tradable_material_available。
        bag_handlers = getattr(self.scene, "_handlers", {}).get("SceneBagClientPlayer")
        if isinstance(bag_handlers, dict) and "GetBag" in bag_handlers and not getattr(bag_handlers["GetBag"], "_tb_wrapped", False):
            orig_get_bag = bag_handlers["GetBag"]

            def _wrapped_get_bag(world, player, route, request):
                resp = orig_get_bag(world, player, route, request)
                if not resp.error_message.id and resp.HasField("bag"):
                    data = self.scene.rows.assemble(player.snapshot)
                    self.enrich_bag_enhance_preview(data, request.bag_type, resp.bag)
                    equip_craft = getattr(self.scene, "equip_craft", None)
                    if equip_craft is not None:
                        equip_craft._enrich_bag_snapshot(data, request.bag_type, resp.bag)
                return resp

            _wrapped_get_bag._tb_wrapped = True
            bag_handlers["GetBag"] = _wrapped_get_bag

    async def debit(self, request):
        return await self._handle("debit", request)

    async def credit(self, request):
        return await self._handle("credit", request)

    async def abort_debit(self, request):
        return await self._handle("abort_debit", request)

    async def ack_receipt(self, request):
        return await self._handle("ack_receipt", request)

    def _answer(self, outcome: Outcome, reason: int = 0, *, durable=False, partial=False, snapshot=None):
        response = self.protocol.message(
            "AssetOpResponse", outcome=outcome, durable=durable, partial=partial,
        )
        response.reason.id = reason
        if snapshot is not None:
            response.snapshot.CopyFrom(snapshot)
        return response

    async def _handle(self, rpc: str, request):
        ack = rpc == "ack_receipt"
        rule = _RULES.get(request.stream)
        if not (request.player_id and request.seq and request.stream_epoch) or rule is None:
            return self._answer(Outcome.UNKNOWN, _AUTH_FAILED if ack else _INVALID_BUNDLE)
        if rpc in ("debit", "credit") and (rpc != rule[0] or request.tx_type not in rule[1]):
            return self._answer(Outcome.UNKNOWN, _INVALID_BUNDLE)
        if ack and (request.auth.caller != "trade" or not request.correlation_id):
            return self._answer(Outcome.UNKNOWN, _AUTH_FAILED)
        if not authorized(rpc, request, self._secrets, time.time_ns() // 1_000_000):
            return self._answer(Outcome.UNKNOWN, _AUTH_FAILED)
        if request.ByteSize() > 1 << 20:
            return self._answer(Outcome.UNKNOWN, _INVALID_BUNDLE)

        async with self.scene._lock(request.player_id):
            world = self.scene.locations.get(request.player_id)
            player = None if world is None else world.players.get(request.player_id)
            if player is None:
                return self._answer(Outcome.NOT_HERE, _NOT_HERE)
            try:
                await self.scene.flush_player_rows(player)
            except (StoreRejected, StoreUnavailable, OSError):
                return self._answer(Outcome.RETRY)
            base = self.scene.rows.assemble(player.snapshot)
            if not valid(base.asset_op_ledger):
                logger.error("资产账本损坏，暂停玩家资产操作 player_id=%s", request.player_id)
                return self._answer(Outcome.RETRY, _FROZEN if ack else BLOCKED)
            if ack:
                return await self._ack(player, base, request)
            return await self._decide(rpc, player, base, request)

    async def _decide(self, rpc: str, player, base, request):
        stream = find_stream(base.asset_op_ledger, request.stream)
        outcome = classify(stream, request.stream_epoch, request.seq)
        if outcome == Outcome.UNKNOWN:
            return self._answer(Outcome.UNKNOWN)
        if outcome is not None:
            return self._replay(stream, request, outcome)
        if not player.snapshot.owner_epoch:
            _OWNER_EPOCH_UNKNOWN.inc()
            logger.warning(
                "[AssetOp] blocked: owner_epoch unknown rpc=%s player_id=%s stream=%s seq=%s",
                rpc, request.player_id, request.stream, request.seq,
            )
            return self._answer(Outcome.RETRY, _FROZEN)
        if not self.scene.mutable(player):
            reason = _NOT_HERE if getattr(player, "disconnect_at", None) is not None else _FROZEN
            return self._answer(Outcome.RETRY, reason)

        data = clone(base)
        # 带完整实例的收据预检随后再次核算，防止滑窗裁掉的旧回执占预算。
        if record(data.asset_op_ledger, request, Outcome.APPLIED, 0) is None:
            return self._answer(Outcome.RETRY, _ASSET_BAG_FULL)
        data.asset_op_ledger.CopyFrom(base.asset_op_ledger)
        if rpc == "abort_debit":
            return await self._finish(player, data, request, Outcome.REJECTED)
        if self._player_in_battle(player):
            return self._answer(Outcome.RETRY, _IN_BATTLE)

        if not self._valid_bundle(rpc, request):
            return await self._finish(player, data, request, Outcome.REJECTED, _INVALID_BUNDLE)
        if carries_unknown(request):
            self._count_version_skew(AssetOpVersionSkewWhere.REQUEST)
            logger.warning(
                "[AssetOp] metric=persist_version_skew where=asset_request rpc=%s player_id=%s stream=%s seq=%s",
                rpc, request.player_id, request.stream, request.seq,
            )
            return self._answer(Outcome.RETRY, FEATURE_UNAVAILABLE)
        if any(value.currency_type not in self.currency_types for value in request.bundle.currencies):
            self._count_version_skew(AssetOpVersionSkewWhere.CURRENCY)
            logger.warning(
                "[AssetOp] metric=persist_version_skew where=asset_currency rpc=%s player_id=%s stream=%s seq=%s",
                rpc, request.player_id, request.stream, request.seq,
            )
            return self._answer(Outcome.RETRY, FEATURE_UNAVAILABLE)
        if (any(self.tables["Item"].get(value.config_id) is None
                for value in (*request.bundle.items, *request.bundle.item_instances))
                or (request.bundle.HasField("pet_instance") and
                    self.tables["Pet"].get(request.bundle.pet_instance.pet_table_id) is None)):
            self._count_version_skew(AssetOpVersionSkewWhere.CONFIG)
            logger.warning(
                "[AssetOp] metric=persist_version_skew where=asset_config rpc=%s player_id=%s stream=%s seq=%s",
                rpc, request.player_id, request.stream, request.seq,
            )
            return self._answer(Outcome.RETRY, FEATURE_UNAVAILABLE)
        snapshot = self.protocol.message("AssetSnapshot")
        gains = []
        if request.stream == 6:
            outcome, reason, partial = self._recall(data, request, snapshot)
        elif rpc == "debit":
            outcome, reason, partial = self._apply_debit(data, request, snapshot)
        else:
            outcome, reason, partial = await self._apply_credit(data, request, gains)
        if outcome == Outcome.RETRY:
            return self._answer(outcome, reason)
        if outcome == Outcome.REJECTED:
            # 校验使用 detached 快照，即使已试算也只提交原数据和拒绝回执。
            data = clone(base)
            return await self._finish(player, data, request, outcome, reason)
        expose = request.stream == 6 or rpc == "debit" and not self._single_currency(request.bundle)
        return await self._finish(
            player, data, request, outcome, reason, snapshot if expose else None,
            partial=partial, gains=gains,
        )

    def _replay(self, stream, request, outcome: Outcome):
        receipt = find_receipt(stream, request.seq)
        if not receipt_matches(receipt, request):
            return self._answer(Outcome.UNKNOWN, _INVALID_BUNDLE)
        partial = request.seq in stream.partial_seqs
        reason = _PARTIAL if partial else 0
        if outcome == Outcome.REJECTED:
            reason = next((row.reason_tip_id for row in stream.rejections if row.seq == request.seq), 0)
        snapshot = receipt.snapshot if receipt.HasField("snapshot") else None
        return self._answer(outcome, reason, durable=True, partial=partial, snapshot=snapshot)

    async def _finish(self, player, data, request, outcome, reason=0, snapshot=None, *, partial=False, gains=()):
        if record(data.asset_op_ledger, request, outcome, reason, snapshot, partial=partial) is None:
            return self._answer(Outcome.RETRY, _ASSET_BAG_FULL)
        tx_type = request.tx_type if outcome == Outcome.APPLIED else 0
        if not await self._save(
            player, data, tx_type, correlation=request.correlation_id, credit=request.stream in (2, 4, 5), gains=gains,
        ):
            return self._answer(Outcome.RETRY)
        return self._answer(outcome, reason, durable=True, partial=partial, snapshot=snapshot)

    async def _ack(self, player, base, request):
        if not self.scene.mutable(player) or not player.snapshot.owner_epoch:
            return self._answer(Outcome.RETRY, _FROZEN)
        data = clone(base)
        stream = find_stream(data.asset_op_ledger, request.stream)
        if stream is None or stream.stream_epoch != request.stream_epoch:
            return self._answer(Outcome.UNKNOWN, _INVALID_BUNDLE)
        if request.seq <= stream.watermark:
            return self._answer(Outcome.APPLIED)
        receipt = find_receipt(stream, request.seq)
        if (
            not receipt_matches(receipt, request)
            or classify(stream, request.stream_epoch, request.seq) != Outcome.APPLIED
            or request.seq in stream.partial_seqs
        ):
            return self._answer(Outcome.UNKNOWN, _INVALID_BUNDLE)
        if receipt.HasField("snapshot"):
            receipt.ClearField("snapshot")
            if not await self._save(player, data):
                return self._answer(Outcome.RETRY)
        return self._answer(Outcome.APPLIED, durable=True)

    def _valid_bundle(self, rpc: str, request) -> bool:
        bundle = request.bundle
        currencies, grants = bundle.currencies, bundle.items
        guids, instances = bundle.item_uuids, bundle.item_instances
        has_pet = bundle.HasField("pet_instance")
        if any(not 1 <= entry.amount <= INT64_MAX for entry in currencies):
            return False
        if len({entry.currency_type for entry in currencies}) != len(currencies):
            return False
        if len({entry.config_id for entry in grants}) != len(grants):
            return False
        if any(not item.config_id or not item.count for item in grants):
            return False
        if guids and (0 in guids or len(set(guids)) != len(guids)):
            return False
        if request.stream == 6:
            return not (bundle.pet_id or instances or has_pet) and (
                len(currencies) == 1 and not (grants or guids)
                or not currencies and len(grants) == 1 and len(guids) <= 64
            )
        if len(currencies) > 4 or len(grants) > 16 or len(guids) > 8 or len(instances) > 8:
            return False
        # 帮会扣款与两种帮会退款：恰好一条货币，不带任何物品与宝宝。
        if request.stream == 1 or request.tx_type in _GUILD_REFUND_TX:
            return self._single_currency(bundle) and not (instances or has_pet)
        if request.stream not in (3, 4) and (guids or instances or bundle.pet_id or has_pet):
            return False
        if rpc == "debit":
            if instances or has_pet or not (currencies or grants or guids or bundle.pet_id):
                return False
            # 官方发放什么就能扣回什么；其余按数量扣的只收可叠加的非装备，装备的强化、镶嵌只能随实例转走。
            return all(
                item.count <= 4096 and (
                    request.tx_type == _TX_PAYMENT_REVERSAL or row is None or row.max_stack_size > 1 and not row.equip_kind
                )
                for item in grants for row in (self.tables["Item"].get(item.config_id),)
            )
        if guids or bundle.pet_id or not (currencies or grants or instances or has_pet):
            return False
        if sum(item.count for item in grants) > 4096:
            return False
        return self._valid_transfers(bundle)

    def _valid_transfers(self, bundle) -> bool:
        ids = set()
        try:
            for transfer in bundle.item_instances:
                if not 1 <= len(transfer.instance_proto) <= INSTANCE_LIMIT:
                    return False
                item = self.protocol.parse("ItemComp", transfer.instance_proto)
                row = self.tables["Item"].get(item.config_id)
                if (
                    not item.item_id or not transfer.config_id or item.item_id in ids or item.item_id != transfer.item_uuid
                    or item.config_id != transfer.config_id or item.size != 1 or transfer.stack_size != 1
                    or (row is not None and row.max_stack_size != 1)
                ):
                    return False
                ids.add(item.item_id)
            if bundle.HasField("pet_instance"):
                transfer = bundle.pet_instance
                if not 1 <= len(transfer.instance_proto) <= INSTANCE_LIMIT:
                    return False
                pet = self.protocol.parse("PetInstance", transfer.instance_proto)
                if (
                    not pet.pet_id or pet.pet_id != transfer.pet_id or pet.pet_table_id != transfer.pet_table_id
                    or pet.level != transfer.level or pet.name != transfer.name or not pet.pet_table_id
                ):
                    return False
        except DecodeError:
            return False
        return True

    @staticmethod
    def _single_currency(bundle) -> bool:
        return len(bundle.currencies) == 1 and not (bundle.items or bundle.item_uuids or bundle.pet_id)

    def _apply_debit(self, data, request, snapshot):
        bundle = request.bundle
        if any(balance(data, entry.currency_type) < entry.amount for entry in bundle.currencies):
            return Outcome.REJECTED, INSUFFICIENT, False
        ids = set(bundle.item_uuids)
        quantities = {item.config_id: item.count for item in bundle.items}
        reversal = request.tx_type == _TX_PAYMENT_REVERSAL and quantities and not ids
        # 差额在认不出的新字段里（skew）或押在没结算的战斗里（held）都会自己消失：先把其余确定性检查跑完，再回重试。
        skew = held = False
        if reversal:
            for config, needed in quantities.items():
                row, order = self.tables["Item"].get(config), self._recall_order(data, config)
                if sum(limit for _, limit in order) < needed:
                    if any(not self.countable(item) for own, _ in order for _, item in own):
                        skew = True
                    elif held_item_count(data, config):
                        held = True
                    else:
                        return Outcome.REJECTED, _INVALID_BUNDLE, False
                    continue
                removed, left = set(), needed
                for own, limit in order:
                    want = min(left, limit)
                    if row.max_stack_size > 1 and not row.equip_kind:
                        left -= self._drain(own, config, want)[0]
                        removed.update(item.item_id for _, item in own if not item.size)
                    else:
                        picks = sorted(item.item_id for _, item in own if item.size == 1 and self.countable(item))[:want]
                        removed.update(picks)
                        left -= len(picks)
                if left:
                    return Outcome.REJECTED, _INVALID_BUNDLE, False
                self._remove_ids(data.bag_component, removed)
        elif quantities:
            stored = {config: [item for _, item in self.entries(data.bag_component, 0) if item.config_id == config]
                      for config in quantities}
            if any(sum(item.size for item in stored[config]) < count for config, count in quantities.items()):
                return Outcome.REJECTED, _INVALID_BUNDLE, False
            skew = any(sum(item.size for item in stored[config] if self.countable(item)) < count
                       for config, count in quantities.items())
            # 只收可交易的：连绑定堆一起扣，自用道具就被洗成了可交易资产。
            if not skew and any(count > self.total_tradable_count(data, config) for config, count in quantities.items()):
                return Outcome.REJECTED, _INVALID_BUNDLE, False
            held = any(count > self.removable_tradable_count(data, config) for config, count in quantities.items())
        if ids:
            entries = {item.item_id: item for _, item in self.entries(data.bag_component, 0)}
            removing = {}
            for guid in bundle.item_uuids:
                item = entries.get(guid)
                row = None if item is None else self.tables["Item"].get(item.config_id)
                if row is None or row.max_stack_size != 1 or item.size != 1 or item.bound:
                    return Outcome.REJECTED, _INVALID_BUNDLE, False
                if self.countable(item):
                    removing[item.config_id] = removing.get(item.config_id, 0) + item.size
                payload = item.SerializeToString(deterministic=True)
                if len(payload) > INSTANCE_LIMIT:
                    return Outcome.REJECTED, _INVALID_BUNDLE, False
                snapshot.items.add(
                    item_uuid=guid, config_id=item.config_id, stack_size=item.size, instance_proto=payload,
                )
            held |= any(count > self.removable_count(data, config) for config, count in removing.items())
        pet_index = None
        if bundle.pet_id:
            if data.pet_component.active_pet_id == bundle.pet_id:
                return Outcome.REJECTED, _INVALID_BUNDLE, False
            for index, pet in enumerate(data.pet_component.pets):
                if pet.pet_id != bundle.pet_id:
                    continue
                pet_row = self.tables["Pet"].get(pet.pet_table_id)
                if pet_row is None or int(getattr(pet_row, "transfer_policy", 0)) != 0:
                    return Outcome.REJECTED, 26018, False
                payload = pet.SerializeToString(deterministic=True)
                if len(payload) > INSTANCE_LIMIT:
                    return Outcome.REJECTED, _INVALID_BUNDLE, False
                snapshot.pet.CopyFrom(self.protocol.message(
                    "AssetPetInstance", pet_id=pet.pet_id, pet_table_id=pet.pet_table_id,
                    name=pet.name, level=pet.level, instance_proto=payload,
                ))
                pet_index = index
                break
            if pet_index is None:
                return Outcome.REJECTED, _INVALID_BUNDLE, False
        if skew:
            self._count_version_skew(AssetOpVersionSkewWhere.DEBIT)
            logger.warning(
                "[AssetOp] metric=persist_version_skew where=asset_debit player_id=%s seq=%s correlation_id=%s",
                request.player_id, request.seq, request.correlation_id,
            )
            return Outcome.RETRY, FEATURE_UNAVAILABLE, False
        if held:
            logger.warning(
                "[AssetOp] metric=asset_debit_items_held player_id=%s seq=%s correlation_id=%s",
                request.player_id, request.seq, request.correlation_id,
            )
            return Outcome.RETRY, _IN_BATTLE, False
        if quantities and not reversal:
            result, _ = self.consume_items_tb(data, quantities, tradable_only=True)
            if result:
                return Outcome.RETRY, result, False
        self._remove_ids(data.bag_component, ids)
        if pet_index is not None:
            del data.pet_component.pets[pet_index]
        for entry in bundle.currencies:
            result = self.deduct_currency(data, entry.currency_type, entry.amount)
            if result:
                return Outcome.RETRY, result, False
        return Outcome.APPLIED, 0, False

    async def _apply_credit(self, data, request, gains):
        bundle = request.bundle
        # 退回本人托管或付出过的资产不是新增获得，不判获取封禁。
        counts_as_gain = request.tx_type != _TX_AUCTION_RETURN and request.tx_type not in _GUILD_REFUND_TX
        if counts_as_gain and (any(self.currency_blocked(data, value.currency_type) for value in bundle.currencies) or any(
            self.item_gain_blocked(data, item.config_id) for item in (*bundle.items, *bundle.item_instances)
        )):
            return Outcome.REJECTED, BLOCKED, False
        if any(self.credit_overflows(data, entry.currency_type, entry.amount) for entry in bundle.currencies):
            return Outcome.REJECTED, _INVALID_BUNDLE, False
        items = [self.protocol.parse("ItemComp", item.instance_proto) for item in bundle.item_instances]
        stored_ids = self.all_ids(data.bag_component)
        if any(item.item_id in stored_ids for item in items):
            return Outcome.REJECTED, _INVALID_BUNDLE, False
        pet = None
        if bundle.HasField("pet_instance"):
            pet = self.protocol.parse("PetInstance", bundle.pet_instance.instance_proto)
            pet_row = self.tables["Pet"].get(pet.pet_table_id)
            if pet_row is None or int(getattr(pet_row, "transfer_policy", 0)) != 0:
                return Outcome.REJECTED, 26018, False
            rules = self.tables["PetRule"].rows()
            capacity = (rules[0].max_pets if rules else 0) or 1
            normal_pets = sum(
                1 for existing in data.pet_component.pets
                if int(getattr(self.tables["Pet"].get(existing.pet_table_id), "exclusive_gift_slots", 0)) == 0
            )
            if normal_pets >= capacity:
                return Outcome.RETRY, _ASSET_BAG_FULL, False
            if any(existing.pet_id == pet.pet_id for existing in data.pet_component.pets):
                return Outcome.REJECTED, _INVALID_BUNDLE, False
        counts = {item.config_id: item.count for item in bundle.items}
        normal_counts = {cid: qty for cid, qty in counts.items() if cid not in ALWAYS_BOUND_ITEM_IDS}
        bound_counts = {cid: qty for cid, qty in counts.items() if cid in ALWAYS_BOUND_ITEM_IDS}
        for inst in items:
            if inst.config_id in ALWAYS_BOUND_ITEM_IDS:
                inst.bound = True
        result = await self.add_items(data, normal_counts, instances=items, gains=gains, counts_as_gain=counts_as_gain)
        if not result and bound_counts:
            result = await self.add_bound_items(data, bound_counts, gains=gains, counts_as_gain=counts_as_gain)
        if result in (BLOCKED, INVALID):
            return Outcome.REJECTED, BLOCKED, False
        if result:
            tip = _ASSET_BAG_FULL if result == BAG_FULL else 0 if result == UNAVAILABLE else result
            return Outcome.RETRY, tip, False
        # Item allocation awaits an external source. Re-evaluate debt expiry
        # after that wait, before committing any of the detached asset changes,
        # and use one timestamp for both the check and every currency credit.
        credit_at = int(time.time())
        if any(self.credit_overflows(data, entry.currency_type, entry.amount, now_seconds=credit_at)
               for entry in bundle.currencies):
            return Outcome.REJECTED, _INVALID_BUNDLE, False
        if pet is not None:
            data.pet_component.pets.add().CopyFrom(pet)
        mutated = bool(normal_counts or bound_counts or items or pet is not None)
        for entry in bundle.currencies:
            result = self.add_currency(data, entry.currency_type, entry.amount, gains=gains,
                                       counts_as_gain=counts_as_gain, now_seconds=credit_at)
            if result:
                return (Outcome.APPLIED, _PARTIAL, True) if mutated else (Outcome.RETRY, result, False)
            mutated = True
        return Outcome.APPLIED, 0, False

    def _recall(self, data, request, snapshot):
        if not request.correlation_id:
            return Outcome.REJECTED, _INVALID_BUNDLE, False
        if request.bundle.currencies:
            return self._recall_currency(data, request, snapshot)
        return self._recall_items(data, request, snapshot)

    def _recall_currency(self, data, request, snapshot):
        currency = request.bundle.currencies[0]
        kind, requested = currency.currency_type, currency.amount
        taken = min(balance(data, kind), requested)
        debt = requested - taken
        if debt:
            error = self.attach_debt(data, kind, debt, request.correlation_id)
            if error == FEATURE_UNAVAILABLE:
                self._count_version_skew(AssetOpVersionSkewWhere.RECALL_DEBT)
                logger.warning(
                    "[AssetOp] metric=persist_version_skew where=asset_recall_debt player_id=%s seq=%s currency_type=%s",
                    request.player_id, request.seq, kind,
                )
                return Outcome.RETRY, error, False
            if error and not taken:
                return Outcome.REJECTED, _INVALID_BUNDLE, False
        else:
            error = 0
        if taken:
            self.deduct_currency(data, kind, taken)
        snapshot.recall_lines.add(
            currency_type=kind, requested=requested, taken=taken,
            debt=0 if error else debt, shortfall=debt if error else 0,
        )
        return Outcome.APPLIED, _PARTIAL if error else 0, bool(error)

    def _recall_order(self, data, config):
        """一种物品在全部包里的条目与最多能收走的数量，按收回次序：人物背包、仓库、临时格、动态包（按编号）、装备栏。

        穿在身上的最后才动；押在没结算的战斗里的份额只占人物背包，不收。
        """
        bag = data.bag_component
        groups = [[entry for entry in bag.items if entry.bag_type == kind] for kind in (0, 1, 3)]
        groups.extend(box.items for box in sorted(bag.dynamic_bags, key=lambda box: box.bag_id))
        groups.append([entry for entry in bag.items if entry.bag_type == 2])
        order = []
        for entries in groups:
            own = [(entry, self.item(entry)) for entry in entries if entry.instance.config_id == config]
            order.append((own, sum(item.size for _, item in own if self.countable(item))))
        order[0] = (order[0][0], max(0, order[0][1] - held_item_count(data, config)))
        return order

    @staticmethod
    def _remove_ids(bag, ids) -> None:
        for entries in (bag.items, *(box.items for box in bag.dynamic_bags)):
            for index in range(len(entries) - 1, -1, -1):
                if entries[index].instance.item_id in ids:
                    del entries[index]

    def _recall_items(self, data, request, snapshot):
        """有多少收多少，差额记缺口。差额押在没结算的战斗里、或在认不出的新字段里时先不记账，等下次收全。"""
        config, requested = request.bundle.items[0].config_id, request.bundle.items[0].count
        order = self._recall_order(data, config)
        if sum(limit for _, limit in order) < requested:
            if any(not self.countable(item) for own, _ in order for _, item in own):
                self._count_version_skew(AssetOpVersionSkewWhere.RECALL)
                logger.warning(
                    "[AssetOp] metric=persist_version_skew where=asset_recall player_id=%s seq=%s correlation_id=%s "
                    "config_id=%s", request.player_id, request.seq, request.correlation_id, config,
                )
                return Outcome.RETRY, FEATURE_UNAVAILABLE, False
            if held_item_count(data, config):
                logger.warning(
                    "[AssetOp] metric=asset_recall_items_held player_id=%s seq=%s correlation_id=%s config_id=%s",
                    request.player_id, request.seq, request.correlation_id, config,
                )
                return Outcome.RETRY, _IN_BATTLE, False
        taken, removed = 0, set()
        if self.tables["Item"].get(config).max_stack_size > 1:
            for own, limit in order:
                taken += self._drain(own, config, min(requested - taken, limit))[0]
                removed.update(item.item_id for _, item in own if not item.size)
        else:
            # 不可叠加的只收流水点名的那几件：同款的别的实例可能是正当得来、强化过的，毁了补不回来。
            room = [limit for _, limit in order]
            place = {item.item_id: index for index, (own, _) in enumerate(order) for _, item in own
                     if item.size == 1 and self.countable(item)}
            for guid in request.bundle.item_uuids:
                if len(removed) < requested and guid in place and room[place[guid]]:
                    room[place[guid]] -= 1
                    removed.add(guid)
            taken = len(removed)
        self._remove_ids(data.bag_component, removed)
        snapshot.recall_lines.add(config_id=config, requested=requested, taken=taken, shortfall=requested - taken)
        return Outcome.APPLIED, 0, False

    def _player_in_battle(self, player) -> bool:
        if self._in_battle is not None:
            return self._in_battle(player)
        battle = getattr(self.scene, "battle", None)
        return battle is not None and battle.frozen(player.player_id)

    async def _save(self, player, data, tx_type=0, *, on_committed=None, **audit_options) -> bool:
        before = self.scene.rows.assemble(player.snapshot)
        worn_changed = self.entries(before.bag_component, 2) != self.entries(data.bag_component, 2)
        if worn_changed:
            self._update_worn_stats(before, data)
        audit = self.make_audit_callback(player, before, data, tx_type, **audit_options)
        attributes = getattr(self.scene, "attributes", None) if worn_changed else None

        async def committed(snapshot):
            if audit is not None:
                result = audit(snapshot)
                if isawaitable(result):
                    await result
            if attributes is not None:
                attributes.notify(player)
            if on_committed is not None:
                result = on_committed(snapshot)
                if isawaitable(result):
                    await result

        callback = committed if attributes is not None or on_committed is not None else audit
        try:
            await self.scene.commit_player_data(player, data, on_committed=callback)
        except (StoreRejected, StoreUnavailable, OSError):
            logger.warning("玩家资产存盘未获确认 player_id=%s", player.player_id, exc_info=True)
            return False
        return True

    def _update_worn_stats(self, before, data) -> None:
        from .scene_skills import _rescale
        from .scene_stats import player_stats

        old = player_stats(self.protocol, self.tables, before)
        new = player_stats(self.protocol, self.tables, data)
        base = data.derived_attributes_component
        base.health = _rescale(base.health, old.max_health, new.max_health)
        base.mana = _rescale(base.mana, old.max_mana, new.max_mana)
        base.speed = new.speed

    def _client_answer(self, route, tip=0):
        response = self.protocol.message(route.response_type)
        if tip:
            response.error_message.id = tip
        return response

    async def _wallet_rpc(self, world, player, route, request):
        if not self.allow_gm:
            return self._client_answer(route, FEATURE_UNAVAILABLE)
        data = self.scene.rows.assemble(player.snapshot)
        kind = request.currency_type
        if kind not in self.currency_types:
            return self._client_answer(route, INVALID)
        method = route.method
        if not self.scene.mutable(player):
            error = _FROZEN if method in ("GmAddCurrency", "GmDeductCurrency") else INVALID
            return self._client_answer(route, error)
        gains = []
        if method == "GmAddCurrency":
            error = self.add_currency(data, kind, request.amount, gains=gains)
        elif method == "GmDeductCurrency":
            error = self.deduct_currency(data, kind, request.amount)
        elif method == "GmBlockCurrency":
            if kind not in data.currency.blocked_types:
                data.currency.blocked_types.append(kind)
            error = 0
        else:
            if kind in data.currency.blocked_types:
                data.currency.blocked_types.remove(kind)
            error = 0
        if error:
            return self._client_answer(route, error)
        tx_type = {"GmAddCurrency": 9, "GmDeductCurrency": 10}.get(method, 0)
        if not await self._save(player, data, tx_type, credit=method == "GmAddCurrency", gains=gains):
            return self._client_answer(route, UNAVAILABLE)
        response = self._client_answer(route)
        if method in ("GmAddCurrency", "GmDeductCurrency"):
            response.balance_after = balance(data, kind)
        return response

    async def _sort_rpc(self, world, player, route, request):
        if not self.scene.mutable(player) or self._player_in_battle(player):
            return self._client_answer(route, INVALID)
        data = self.scene.rows.assemble(player.snapshot)
        error, changed = self.sort_bag(data, request.bag_type)
        if error:
            return self._client_answer(route, error)
        if changed and not await self._save(player, data, 13, retirement_only=True):
            return self._client_answer(route, UNAVAILABLE)
        return self._bag_reply(route, player, request.bag_type, changed=changed)

    async def _expand_bag_rpc(self, world, player, route, request):
        """600 仓库永久扩容（每次 +20 格，最高 300 格，60 真实灵石，绝不扣绑石，带 client_request_id 幂等）。"""
        def _expand_error(tip: int, *, cur_cap: int = 0, diamond_bal: int | None = None):
            resp = self._client_answer(route, tip)
            resp.max_capacity = _WAREHOUSE_MAX_CAPACITY
            if cur_cap:
                resp.new_capacity = cur_cap
            if diamond_bal is not None:
                resp.diamond_balance = diamond_bal
            return resp

        if not request.client_request_id or request.bag_type != _WAREHOUSE_BAG_TYPE:
            return _expand_error(INVALID)
        data = self.scene.rows.assemble(player.snapshot)
        ledger = data.client_request_ledger
        err, fingerprint, prior = client_request.check(ledger, request, _CLIENT_REQUEST_KIND_BAG_EXPAND)
        if err:
            return _expand_error(err)
        if prior is not None:
            resp = self._bag_reply(route, player, _WAREHOUSE_BAG_TYPE)
            resp.replayed = True
            resp.new_capacity = int(prior.bag_expand_new_capacity)
            resp.max_capacity = _WAREHOUSE_MAX_CAPACITY
            resp.spent_diamond = int(prior.bag_expand_spent_diamond)
            resp.diamond_balance = balance(data, CURRENCY_DIAMOND)
            return resp
        if not self.scene.mutable(player) or self._player_in_battle(player):
            return _expand_error(_EQUIP_IN_BATTLE if self._player_in_battle(player) else _EQUIP_FROZEN)
        cur_cap = bag_capacity(data.bag_component, _WAREHOUSE_BAG_TYPE)
        if cur_cap < _WAREHOUSE_DEFAULT_CAPACITY:
            cur_cap = _WAREHOUSE_DEFAULT_CAPACITY
        cur_diamond = balance(data, CURRENCY_DIAMOND)
        if cur_cap >= _WAREHOUSE_MAX_CAPACITY:
            return _expand_error(_BAG_EXPAND_MAX_REACHED, cur_cap=cur_cap, diamond_bal=cur_diamond)
        if (
            int(request.expected_capacity) != cur_cap
            or int(request.expected_price_diamond) != _WAREHOUSE_EXPAND_PRICE_DIAMOND
        ):
            return _expand_error(_BAG_EXPAND_PRICE_CHANGED, cur_cap=cur_cap, diamond_bal=cur_diamond)
        if cur_diamond < _WAREHOUSE_EXPAND_PRICE_DIAMOND:
            return _expand_error(INSUFFICIENT, cur_cap=cur_cap, diamond_bal=cur_diamond)
        deduct_err = self.deduct_currency(data, CURRENCY_DIAMOND, _WAREHOUSE_EXPAND_PRICE_DIAMOND)
        if deduct_err:
            return _expand_error(deduct_err, cur_cap=cur_cap, diamond_bal=balance(data, CURRENCY_DIAMOND))
        caps = data.bag_component.capacities
        while len(caps) < len(BAG_CAPACITY):
            caps.append(BAG_CAPACITY[len(caps)])
        new_cap = min(_WAREHOUSE_MAX_CAPACITY, cur_cap + _WAREHOUSE_EXPAND_STEP)
        caps[_WAREHOUSE_BAG_TYPE] = new_cap
        client_request.remember(
            ledger,
            request.client_request_id,
            _CLIENT_REQUEST_KIND_BAG_EXPAND,
            fingerprint,
            bag_expand_new_capacity=new_cap,
            bag_expand_spent_diamond=_WAREHOUSE_EXPAND_PRICE_DIAMOND,
        )
        if not await self._save(player, data, _TX_BAG_EXPAND, correlation=request.client_request_id):
            return _expand_error(UNAVAILABLE)
        resp = self._bag_reply(route, player, _WAREHOUSE_BAG_TYPE)
        resp.replayed = False
        resp.new_capacity = new_cap
        resp.max_capacity = _WAREHOUSE_MAX_CAPACITY
        resp.spent_diamond = _WAREHOUSE_EXPAND_PRICE_DIAMOND
        resp.diamond_balance = balance(data, CURRENCY_DIAMOND)
        return resp

    async def _grant_rpc(self, world, player, route, request):
        if not self.allow_gm:
            return self._client_answer(route, FEATURE_UNAVAILABLE)
        if not self.scene.mutable(player):
            return self._client_answer(route, _EQUIP_FROZEN)
        if self._player_in_battle(player):
            return self._client_answer(route, _EQUIP_IN_BATTLE)
        if (
            not 0 < request.count <= 99
            or not request.config_id
            or self.tables["Item"].get(request.config_id) is None
        ):
            return self._client_answer(route, _EQUIP_GRANT_INVALID)
        data = self.scene.rows.assemble(player.snapshot)
        gains = []
        error = await self.add_items(data, {request.config_id: request.count}, gains=gains)
        if error:
            return self._client_answer(route, error)
        if not await self._save(player, data, 9, gains=gains):
            return self._client_answer(route, UNAVAILABLE)
        return self._bag_reply(route, player, 0)

    async def _wear_rpc(self, world, player, route, request):
        if not request.item_id:
            return self._client_answer(route, INVALID)
        if not self.scene.mutable(player):
            return self._client_answer(route, _EQUIP_FROZEN)
        if self._player_in_battle(player):
            return self._client_answer(route, _EQUIP_IN_BATTLE)
        data = self.scene.rows.assemble(player.snapshot)
        error = self.equip_item(data, request.item_id, wear=route.method == "EquipItem")
        if error:
            return self._client_answer(route, error)
        if not await self._save(player, data):
            return self._client_answer(route, UNAVAILABLE)
        return self._paired_bags(route, player, 2, "equipment")

    async def _retrieve_rpc(self, world, player, route, request):
        if bool(request.item_id) == request.take_all:
            return self._client_answer(route, INVALID)
        if not self.scene.mutable(player):
            return self._client_answer(route, _TEMPORARY_BUSY)
        data = self.scene.rows.assemble(player.snapshot)
        error, changed = self.retrieve_temporary(data, request.item_id, request.take_all)
        if error:
            return self._client_answer(route, error)
        inbox = self.scene.inbox
        if changed and not await self._save(
            player, data, 13, retirement_only=True, item_extra={"source": "temporary-retrieve"},
            on_committed=(lambda _snapshot: inbox.on_bag_space_freed(player)) if inbox is not None else None,
        ):
            return self._client_answer(route, UNAVAILABLE)
        return self._paired_bags(route, player, 3, "temporary")

    def _equipment_entry(self, data, item_id):
        for kind in (0, 2):
            for entry, item in self.entries(data.bag_component, kind):
                if item.item_id != item_id:
                    continue
                row = self.tables["Item"].get(item.config_id)
                if row is None or not row.equip_kind or row.max_stack_size != 1:
                    return 28001, None, None, None
                if item.size != 1:
                    return 28000, None, None, None
                return 0, entry, item, row
        return 28000, None, None, None

    def _gear_gate(self, player) -> int:
        if not self.scene.mutable(player):
            return _EQUIP_FROZEN
        return _EQUIP_IN_BATTLE if self._player_in_battle(player) else 0

    async def _enhance_rpc(self, world, player, route, request):
        if not request.item_id:
            return self._client_answer(route, INVALID)
        data = self.scene.rows.assemble(player.snapshot)
        ledger = data.client_request_ledger
        error, fingerprint, prior = client_request.check(ledger, request, 1)
        if error:
            return self._client_answer(route, error)
        if prior is not None:
            response = self._paired_bags(route, player, 2, "equipment")
            response.replayed = True
            if not response.error_message.id:
                response.success, response.enhance_level = prior.enhance_success, prior.enhance_level
            return response
        error = self._gear_gate(player)
        if error:
            return self._client_answer(route, error)
        error, success, level = self._enhance(data, request)
        if error:
            return self._client_answer(route, error)
        client_request.remember(
            ledger, request.client_request_id, 1, fingerprint,
            enhance_success=success, enhance_level=level,
        )
        if not await self._save(
            player, data, 27, correlation=request.item_id,
            item_extra={"from": request.expected_level, "success": success},
        ):
            return self._client_answer(route, UNAVAILABLE)
        response = self._paired_bags(route, player, 2, "equipment")
        if not response.error_message.id:
            response.success, response.enhance_level = success, level
        return response

    # ── 双轨银两（流通银两 + 绑定银两）与强制绑定入包辅助 ──

    @staticmethod
    def is_always_bound_item(config_id: int) -> bool:
        """判断配置 ID 是否属于策划口径永久仅自用绑定道具。"""
        return config_id in ALWAYS_BOUND_ITEM_IDS

    @staticmethod
    def spendable_gold_with_bind(data) -> int:
        """返回可共同用于仅自用消耗的银两总额（流通银两 + 绑定银两，饱和至 UINT64_MAX）。"""
        gold = balance(data, CURRENCY_GOLD)
        bind_gold = balance(data, CURRENCY_BIND_GOLD)
        total = gold + bind_gold
        return UINT64_MAX if total > UINT64_MAX else total

    def can_afford_gold_with_bind(self, data, amount: int) -> bool:
        """判断流通银两 + 绑定银两是否足够支付指定绑定自用银两开销。"""
        if amount == 0:
            return True
        if amount > INT64_MAX:
            return False
        return self.spendable_gold_with_bind(data) >= amount

    def can_afford_split_gold(self, data, strict_gold: int, prefer_bind_gold: int) -> bool:
        """校验拆分银两支付：strict_gold 严格只认流通银两，prefer_bind_gold 优先扣绑定银两不足再补流通银两。"""
        if strict_gold < 0 or prefer_bind_gold < 0:
            return False
        if strict_gold > INT64_MAX or prefer_bind_gold > INT64_MAX or strict_gold + prefer_bind_gold > INT64_MAX:
            return False
        gold = balance(data, CURRENCY_GOLD)
        if gold < strict_gold:
            return False
        bind_gold = balance(data, CURRENCY_BIND_GOLD)
        return (gold - strict_gold) + bind_gold >= prefer_bind_gold

    def deduct_split_gold(self, data, strict_gold: int, prefer_bind_gold: int) -> int:
        """原子执行拆分银两扣除：优先消耗绑定银两抵扣 prefer_bind_gold，余量及 strict_gold 扣流通银两。"""
        if not self.can_afford_split_gold(data, strict_gold, prefer_bind_gold):
            return INSUFFICIENT
        bind_avail = balance(data, CURRENCY_BIND_GOLD)
        bind_take = min(prefer_bind_gold, bind_avail)
        gold_take = strict_gold + (prefer_bind_gold - bind_take)
        if bind_take > 0:
            err = self.deduct_currency(data, CURRENCY_BIND_GOLD, bind_take)
            if err:
                return err
        if gold_take > 0:
            err = self.deduct_currency(data, CURRENCY_GOLD, gold_take)
            if err:
                return err
        return 0

    def deduct_gold_prefer_bind(self, data, amount: int) -> int:
        """仅自用银两消耗：优先扣绑定银两（CURRENCY_TYPE_BIND_GOLD=3），不足再补流通银两。"""
        return self.deduct_split_gold(data, 0, amount)

    async def add_bound_items(self, data, counts, *, gains=None, counts_as_gain: bool = True) -> int:
        """向主背包发放强制 bound=True 物品，仅与同配置绑定堆叠合并，永不混入可交易堆。"""
        if not counts:
            return 0
        bag = clone(data.bag_component)
        entries = self.entries(bag, 0)
        cap = bag_capacity(bag, 0)
        if not self._usable(entries, cap):
            return INVALID_DATA
        occupied = {entry.pos for entry, _ in entries}
        free_slots = (slot for slot in range(cap) if slot not in occupied)
        plan: list[tuple[int, int, int]] = []
        for config, amount in sorted(counts.items()):
            if amount <= 0:
                continue
            row = self.tables["Item"].get(config)
            if row is None or row.max_stack_size == 0:
                return INVALID
            if counts_as_gain and self.item_gain_blocked(data, config):
                return BLOCKED
            max_stack = row.max_stack_size
            remaining = amount
            if max_stack > 1:
                for entry, item in sorted(entries, key=lambda pair: (pair[1].acquire_seq, pair[1].item_id)):
                    if item.config_id == config and item.bound and self._mergeable(item, max_stack):
                        added = min(remaining, max_stack - item.size)
                        if added > 0:
                            item.size += added
                            remaining -= added
                            self.write_entry(entry, item)
                            if remaining == 0:
                                break
            while remaining > 0:
                slot = next(free_slots, None)
                if slot is None:
                    return BAG_FULL
                stack = min(remaining, max_stack)
                plan.append((slot, config, stack))
                remaining -= stack
        if plan and self.allocate_item_id is None:
            return UNAVAILABLE
        ids = self.all_ids(bag)
        watermark = max((item.acquire_seq for _, item in entries), default=0)
        for slot, config, stack in plan:
            try:
                guid = await self.allocate_item_id()
            except (OSError, RuntimeError, ValueError):
                return UNAVAILABLE
            if type(guid) is not int or not 1 <= guid <= UINT64_MAX or guid in ids:
                return UNAVAILABLE
            ids.add(guid)
            watermark += 1
            item = self.protocol.message(
                "ItemComp", item_id=guid, config_id=config, size=stack, bound=True, acquire_seq=watermark,
            )
            self.write_entry(bag.items.add(pos=slot, bag_type=0), item)
        self._order(bag.items)
        data.bag_component.CopyFrom(bag)
        if gains is not None and counts_as_gain:
            for config, amount in sorted(counts.items()):
                if amount > 0:
                    gains.append(AssetGain(kind="item", id=config, amount=amount))
        return 0

    # ── T/B 可交易隔离扣除与强化预览补齐 ──

    def removable_tradable_count(self, data, config: int, *, except_hold_id: int = 0) -> int:
        """返回人物背包中当前可移除的纯可交易（bound=False）材料数量（不含战斗预留）。"""
        entries = self.entries(data.bag_component, 0)
        tradable = sum(
            item.size for _, item in entries
            if item.config_id == config and self.countable(item) and not item.bound
        )
        total = sum(
            item.size for _, item in entries
            if item.config_id == config and self.countable(item)
        )
        held = held_item_count(data, config, except_hold_id=except_hold_id)
        return min(tradable, max(0, total - held))

    def total_tradable_count(self, data, config: int, *, bag_type: int = 0) -> int:
        """返回指定背包中指定物品的纯可交易总数量。"""
        return sum(
            item.size for _, item in self.entries(data.bag_component, bag_type)
            if item.config_id == config and not item.bound and self.countable(item)
        )

    def consume_items_tb(
        self,
        data,
        counts,
        *,
        bag_type: int = 0,
        except_hold_id: int = 0,
        tradable_only: bool = False,
    ) -> tuple[int, bool]:
        """按 T/B 隔离语义原子扣减背包物品，返回 (error, consumed_any_bound)。"""
        if not 0 <= bag_type < len(BAG_CAPACITY):
            return INVALID, False
        bag = clone(data.bag_component)
        entries = self.entries(bag, bag_type)
        if not self._usable(entries, bag_capacity(bag, bag_type)):
            return INVALID_DATA, False
        consumed_bound = False
        skew = False
        for config, amount in sorted(counts.items()):
            if not 0 < amount <= 0xFFFFFFFF or self.tables["Item"].get(config) is None:
                return INVALID, False
            held = held_item_count(data, config, except_hold_id=except_hold_id) if bag_type == 0 else 0
            matching = [(entry, item) for entry, item in entries if item.config_id == config]
            total_all = sum(item.size for _, item in matching if not tradable_only or not item.bound)
            known_all = sum(
                item.size for _, item in matching
                if self.countable(item) and (not tradable_only or not item.bound)
            )
            if bag_type == 0:
                avail = (
                    self.removable_tradable_count(data, config, except_hold_id=except_hold_id)
                    if tradable_only else self.removable_count(data, config, except_hold_id=except_hold_id)
                )
                if held and known_all >= amount and amount > avail:
                    return BAG_INSUFFICIENT, False
            if known_all < amount:
                if total_all >= amount:
                    skew = True
                    continue
                return BAG_INSUFFICIENT, False
            # 先扣绑定堆，把可交易堆留给玩家（同 C++ ItemStore::DrainStacks）；扣到绑定堆即标 consumed_bound=True。
            ordered = sorted(
                (
                    (entry, item) for entry, item in matching
                    if self.countable(item) and (not tradable_only or not item.bound)
                ),
                key=lambda pair: (not pair[1].bound, pair[0].pos, pair[1].acquire_seq, pair[1].item_id),
            )
            remaining = amount
            for entry, item in ordered:
                if remaining <= 0:
                    break
                take = min(remaining, item.size)
                if take:
                    if item.bound:
                        consumed_bound = True
                    item.size -= take
                    remaining -= take
                    self.write_entry(entry, item)
            if remaining:
                return BAG_INSUFFICIENT, False
        if skew:
            return FEATURE_UNAVAILABLE, False
        self._drop_empty(bag.items, bag_type)
        data.bag_component.CopyFrom(bag)
        return 0, consumed_bound

    @staticmethod
    def _enhance_row_level(row) -> int:
        return int(getattr(row, "level", 0) or row.id)

    def _enhance_row(self, profile: int, level: int):
        table = self.tables["EquipEnhance"]
        if profile == 0:
            row = table.get(level)
            if row is not None and int(getattr(row, "profile_id", 0)) == 0 and getattr(row, "level", 0) in (0, level):
                return row
            return None
        found = None
        for row in table.rows():
            if int(getattr(row, "profile_id", 0)) != profile:
                continue
            if self._enhance_row_level(row) != level:
                continue
            if found is not None:
                return None
            found = row
        return found

    def _max_enhance_level(self, profile: int) -> int:
        level = 0
        while self._enhance_row(profile, level + 1) is not None:
            level += 1
        return level

    @staticmethod
    def _v1_expected_enhance_bonus_permyriad(level: int) -> int:
        if not 1 <= level <= _V1_MAX_ENHANCE_LEVEL:
            return 0
        if level <= _V1_GUARANTEED_MAX_ENHANCE_LEVEL:
            return _V1_ENHANCE_BONUS_PER_LEVEL * level
        return (
            _V1_ENHANCE_BONUS_PER_LEVEL * _V1_GUARANTEED_MAX_ENHANCE_LEVEL
            + _V1_HIGH_ENHANCE_BONUS_PER_LEVEL * (level - _V1_GUARANTEED_MAX_ENHANCE_LEVEL)
        )

    def _enhance_row_available(self, row) -> bool:
        profile = int(getattr(row, "profile_id", 0))
        if profile == 0:
            return row.success_rate > 0
        if profile != 1:
            return False
        level = self._enhance_row_level(row)
        material = self.tables["Item"].get(row.material_id) if row.material_id else None
        base_ok = (
            row.fail_level_loss == 0
            and row.cost_gold == 0
            and row.material_id != 0
            and row.material_count > 0
            and material is not None
            and not material.equip_kind
            and not material.battle_usable
        )
        if not base_ok or not 1 <= level <= _V1_MAX_ENHANCE_LEVEL:
            return False
        pity_limit = int(getattr(row, "pity_limit", 0))
        extra_id = int(getattr(row, "extra_material_id", 0))
        extra_count = int(getattr(row, "extra_material_count", 0))
        expected_bonus = self._v1_expected_enhance_bonus_permyriad(level)
        if level <= _V1_GUARANTEED_MAX_ENHANCE_LEVEL:
            return (
                row.bonus_permyriad == expected_bonus
                and row.success_rate == _PERMYRIAD_BASE
                and pity_limit == 0
                and extra_id == 0
                and extra_count == 0
            )
        extra_material = self.tables["Item"].get(extra_id) if extra_id else None
        extra_ok = (
            extra_id != 0
            and extra_count > 0
            and extra_id != row.material_id
            and extra_material is not None
            and not extra_material.equip_kind
            and not extra_material.battle_usable
        )
        return (
            extra_ok
            and row.bonus_permyriad == expected_bonus
            and 0 < row.success_rate < _PERMYRIAD_BASE
            and pity_limit > 0
        )

    def enrich_bag_enhance_preview(self, data, bag_type: int, bag_info) -> None:
        """为 BagInfo 装备项补齐 bound、V1 分型强化预览、保底进度与 T/B 染毒提示字段。"""
        by_id = {item.item_id: item for _, item in self.entries(data.bag_component, bag_type)}
        for info in bag_info.items:
            stored = by_id.get(info.item_id)
            if stored is None:
                continue
            info.bound = bool(stored.bound)
            if stored.HasField("sealed_skill_book") and stored.sealed_skill_book.skill_table_id:
                sealed = stored.sealed_skill_book
                out_sealed = info.sealed_skill_book
                out_sealed.Clear()
                out_sealed.skill_table_id = int(sealed.skill_table_id)
                out_sealed.scroll_id = int(sealed.scroll_id)
                out_sealed.rarity_tier = int(sealed.rarity_tier)
                out_sealed.crafter_name = info.crafter_name = sealed.crafter_name
                out_sealed.crafter_player_id = info.crafter_player_id = int(sealed.crafter_player_id)
                out_sealed.crafter_title_id = info.crafter_title_id = int(sealed.crafter_title_id)
            row = self.tables["Item"].get(stored.config_id)
            if row is not None and row.equip_kind and stored.HasField("equip"):
                info.enhance_pity_count = int(stored.equip.enhance_pity_count)
                info.crafter_name = stored.equip.crafter_name
                info.crafter_player_id = int(stored.equip.crafter_player_id)
                info.crafter_title_id = int(stored.equip.crafter_title_id)
                profile = int(getattr(row, "equip_profile", 0))
                if profile != 0:
                    max_lvl = self._max_enhance_level(profile)
                    level = min(int(stored.equip.enhance_level), max_lvl)
                    cur_row = self._enhance_row(profile, level) if level else None
                    bonus = cur_row.bonus_permyriad if cur_row is not None else 0
                    info.enhance_level = level
                    info.enhance_max_level = max_lvl
                    info.enhance_bonus_permyriad = bonus
                    next_row = self._enhance_row(profile, level + 1) if level < max_lvl else None
                    if next_row is not None and not self._enhance_row_available(next_row):
                        next_row = None
                    if next_row is not None:
                        preview = info.enhance_next
                        preview.Clear()
                        preview.next_level = self._enhance_row_level(next_row)
                        preview.success_rate = next_row.success_rate
                        preview.cost_gold = next_row.cost_gold
                        preview.bonus_permyriad = next_row.bonus_permyriad
                        preview.fail_level_loss = next_row.fail_level_loss
                        if next_row.material_id and next_row.material_count:
                            preview.material_config_id = next_row.material_id
                            preview.material_count = next_row.material_count
                            mat = self.tables["Item"].get(next_row.material_id)
                            if mat is not None:
                                preview.material_icon_key = mat.icon_key
                        extra_id = int(getattr(next_row, "extra_material_id", 0))
                        extra_count = int(getattr(next_row, "extra_material_count", 0))
                        if extra_id and extra_count:
                            preview.extra_material_config_id = extra_id
                            preview.extra_material_count = extra_count
                            extra_mat = self.tables["Item"].get(extra_id)
                            if extra_mat is not None:
                                preview.extra_material_icon_key = extra_mat.icon_key
                        pity_limit = int(getattr(next_row, "pity_limit", 0))
                        cur_pity = int(stored.equip.enhance_pity_count) if pity_limit else 0
                        preview.pity_limit = pity_limit
                        preview.current_pity_count = cur_pity
                        preview.pity_guaranteed_next = bool(pity_limit and cur_pity + 1 >= pity_limit)
                    else:
                        info.ClearField("enhance_next")
                    from .scene_player import _accepted_attribute, _enhances_base_attribute
                    base_idx = 0
                    for base in row.base_attr:
                        attr = _accepted_attribute(self.tables, base.base_attr_id)
                        if attr is None or base_idx >= len(info.base_attrs):
                            continue
                        enhances = _enhances_base_attribute(profile, attr)
                        val = _scaled(base.base_attr_value, bonus) if enhances else base.base_attr_value
                        info.base_attrs[base_idx].value = val
                        info.base_attrs[base_idx].enhance_bonus = val - base.base_attr_value
                        if next_row is not None:
                            info.base_attrs[base_idx].enhance_next_value = (
                                _scaled(base.base_attr_value, next_row.bonus_permyriad)
                                if enhances else base.base_attr_value
                            )
                        base_idx += 1
                elif info.HasField("enhance_next"):
                    next_row = self._enhance_row(0, info.enhance_next.next_level)
                    pity_limit = int(getattr(next_row, "pity_limit", 0)) if next_row is not None else 0
                    cur_pity = int(stored.equip.enhance_pity_count) if pity_limit else 0
                    info.enhance_next.pity_limit = pity_limit
                    info.enhance_next.current_pity_count = cur_pity
                    info.enhance_next.pity_guaranteed_next = bool(pity_limit and cur_pity + 1 >= pity_limit)
            if info.HasField("enhance_next"):
                has_primary = bool(info.enhance_next.material_config_id and info.enhance_next.material_count)
                has_extra = bool(info.enhance_next.extra_material_config_id and info.enhance_next.extra_material_count)
                if has_primary or has_extra:
                    has_enough_total = True
                    needs_bound = False
                    if has_primary:
                        mat_id = info.enhance_next.material_config_id
                        mat_count = info.enhance_next.material_count
                        tradable_avail = self.removable_tradable_count(data, mat_id)
                        total_avail = self.removable_count(data, mat_id)
                        info.enhance_next.tradable_material_available = tradable_avail
                        if total_avail < mat_count:
                            has_enough_total = False
                        if tradable_avail < mat_count:
                            needs_bound = True
                    if has_extra:
                        extra_id = info.enhance_next.extra_material_config_id
                        extra_count = info.enhance_next.extra_material_count
                        tradable_extra = self.removable_tradable_count(data, extra_id)
                        total_extra = self.removable_count(data, extra_id)
                        info.enhance_next.tradable_extra_material_available = tradable_extra
                        if total_extra < extra_count:
                            has_enough_total = False
                        if tradable_extra < extra_count:
                            needs_bound = True
                    info.enhance_next.will_bind_on_enhance = (
                        not stored.bound and has_enough_total and needs_bound
                    )

    def _enhance(self, data, request) -> tuple[int, bool, int]:
        error, _, item, item_row = self._equipment_entry(data, request.item_id)
        if error:
            return error, False, 0
        if not item.HasField("equip"):
            return _ENHANCE_UNAVAILABLE, False, 0
        profile = int(getattr(item_row, "equip_profile", 0))
        maximum = self._max_enhance_level(profile)
        if not maximum:
            return _ENHANCE_UNAVAILABLE, False, 0
        current = min(int(item.equip.enhance_level), maximum)
        current_pity = int(item.equip.enhance_pity_count)
        if request.expected_level != current or (
            request.HasField("expected_pity_count") and request.expected_pity_count != current_pity
        ):
            return _ENHANCE_LEVEL_CHANGED, False, 0
        if current >= maximum:
            return _ENHANCE_MAX, False, 0
        rule = self._enhance_row(profile, current + 1)
        if rule is None:
            return _EQUIP_INTERNAL, False, 0
        if not self._enhance_row_available(rule):
            return _ENHANCE_UNAVAILABLE, False, 0

        material_id = int(rule.material_id)
        material_count = int(rule.material_count)
        needs_material = material_id != 0 and material_count > 0
        extra_material_id = int(getattr(rule, "extra_material_id", 0))
        extra_material_count = int(getattr(rule, "extra_material_count", 0))
        if bool(extra_material_id) != bool(extra_material_count):
            return _EQUIP_INTERNAL, False, 0
        needs_extra = extra_material_id != 0 and extra_material_count > 0
        if needs_extra and extra_material_id == material_id:
            return _EQUIP_INTERNAL, False, 0

        def _check_material_stock(cfg_id: int, req_count: int) -> int:
            mat = self.tables["Item"].get(cfg_id)
            if mat is None or mat.equip_kind or (profile != 0 and mat.battle_usable):
                return _EQUIP_INTERNAL
            total_avail = self.removable_count(data, cfg_id)
            if total_avail < req_count:
                raw_total = sum(
                    it.size for _, it in self.entries(data.bag_component, 0)
                    if it.config_id == cfg_id
                )
                held = held_item_count(data, cfg_id)
                if raw_total >= req_count and held:
                    return FEATURE_UNAVAILABLE
                if raw_total >= req_count:
                    return FEATURE_UNAVAILABLE
                return _ENHANCE_MATERIAL
            return 0

        if needs_material:
            stock_err = _check_material_stock(material_id, material_count)
            if stock_err:
                return stock_err, False, 0
        if needs_extra:
            stock_err = _check_material_stock(extra_material_id, extra_material_count)
            if stock_err:
                return stock_err, False, 0

        equip_currently_bound = bool(item.bound)
        materials = {material_id: material_count} if needs_material else {}
        if needs_extra:
            materials[extra_material_id] = extra_material_count
        # 可交易装备强化 T/B 隔离：全部所需材料的可交易库存都够，才严格仅扣可交易堆；任一材料须动用绑定堆
        # （+11～+15 必耗绑定天工淬灵符 3421）时默认拒回 28027，玩家确认后照常先扣绑定堆，装备随之转绑。
        tradable_only = not equip_currently_bound and all(
            self.removable_tradable_count(data, cfg_id) >= count for cfg_id, count in materials.items()
        )
        if not equip_currently_bound and not tradable_only and not request.allow_bound_materials:
            return _EQUIP_BIND_CONFIRM_REQUIRED, False, 0

        cost_gold = int(rule.cost_gold)
        if cost_gold > 0:
            if equip_currently_bound:
                if not self.can_afford_gold_with_bind(data, cost_gold):
                    return _ENHANCE_GOLD, False, 0
            elif cost_gold > INT64_MAX or balance(data, CURRENCY_GOLD) < cost_gold:
                return _ENHANCE_GOLD, False, 0

        pity_limit = int(getattr(rule, "pity_limit", 0))
        if pity_limit > 0 and current_pity + 1 >= pity_limit:
            success, next_pity = True, 0
        else:
            success = randbelow(_PERMYRIAD_BASE) < rule.success_rate
            next_pity = 0 if success else (current_pity + 1 if pity_limit > 0 else 0)

        if cost_gold > 0:
            deduct_err = (
                self.deduct_gold_prefer_bind(data, cost_gold)
                if equip_currently_bound
                else self.deduct_currency(data, CURRENCY_GOLD, cost_gold)
            )
            if deduct_err:
                return _ENHANCE_GOLD, False, 0

        consumed_bound = False
        if materials:
            error, consumed_bound = self.consume_items_tb(data, materials, tradable_only=tradable_only)
            if error == BAG_INSUFFICIENT:
                return _ENHANCE_MATERIAL, False, 0
            if error:
                return error, False, 0

        error, entry, item, _ = self._equipment_entry(data, request.item_id)
        if error:
            return _EQUIP_INTERNAL, False, 0
        level = current + 1 if success else max(0, current - rule.fail_level_loss)
        item.equip.enhance_level = level
        item.equip.enhance_pity_count = next_pity
        if not equip_currently_bound and consumed_bound:
            item.bound = True
        self.write_entry(entry, item)
        return 0, success, level

    async def _gem_rpc(self, world, player, route, request):
        inlay = route.method == "InlayGem"
        if not request.item_id or inlay and not request.gem_config_id:
            return self._client_answer(route, INVALID)
        error = self._gear_gate(player)
        if error:
            return self._client_answer(route, error)
        data = self.scene.rows.assemble(player.snapshot)
        error, _, item, row = self._equipment_entry(data, request.item_id)
        if error:
            return self._client_answer(route, error)
        socket = request.socket
        occupied = next((gem for gem in item.equip.gems if gem.socket == socket and gem.gem_config_id), None)
        gains = []
        if inlay:
            error = self._inlay(data, item, row, socket, occupied, request.gem_config_id)
        else:
            error = await self._remove_gem(data, occupied, gains)
        if error:
            return self._client_answer(route, error)
        error, entry, item, _ = self._equipment_entry(data, request.item_id)
        if error:
            return self._client_answer(route, _EQUIP_INTERNAL)
        if inlay:
            item.equip.gems.add(socket=socket, gem_config_id=request.gem_config_id)
        else:
            for index in range(len(item.equip.gems) - 1, -1, -1):
                if item.equip.gems[index].socket == socket:
                    del item.equip.gems[index]
        self.write_entry(entry, item)
        if not await self._save(
            player, data, 28 if inlay else 29, correlation=request.item_id, item_extra={"socket": socket}, gains=gains,
        ):
            return self._client_answer(route, UNAVAILABLE)
        return self._paired_bags(route, player, 2, "equipment")

    def _inlay(self, data, item, row, socket: int, occupied, config: int) -> int:
        # 新档装备的宝石规则未定，不沿用同部位的旧孔位；已有记录仍可显示、生效与取下。
        if row.equip_profile or not item.HasField("equip"):
            return _SOCKET_INVALID
        gem = self.tables["EquipGem"].get(config)
        gem_item = self.tables["Item"].get(config)
        if gem is None or gem_item is None or gem_item.equip_kind:
            return _GEM_INVALID
        definition = next(
            (slot for slot in self.tables["EquipGemSocket"].find_all(row.equip_kind, field="equip_kind")
             if slot.socket == socket), None,
        )
        if definition is None:
            return _SOCKET_INVALID
        if occupied is not None:
            return _SOCKET_OCCUPIED
        if definition.gem_type and definition.gem_type != gem.gem_type:
            return _GEM_TYPE_MISMATCH
        if len(item.equip.gems) >= 8:
            return _EQUIP_INTERNAL
        error = self.consume_items(data, {config: 1})
        return _GEM_NOT_OWNED if error == BAG_INSUFFICIENT else error

    async def _remove_gem(self, data, occupied, gains) -> int:
        if occupied is None:
            return _SOCKET_EMPTY
        config = occupied.gem_config_id
        item = self.tables["Item"].get(config)
        if item is None or item.equip_kind:
            return _EQUIP_INTERNAL
        error = await self.add_items(data, {config: 1}, gains=gains)
        if error == BAG_FULL:
            return _GEM_BAG_FULL
        return error if error in (0, BLOCKED) else _EQUIP_INTERNAL

    def _paired_bags(self, route, player, bag_type: int, field: str):
        first = _bag(self.scene, self.tables, player, 0)
        second = _bag(self.scene, self.tables, player, bag_type)
        response = self._client_answer(route, first.error_message.id or second.error_message.id)
        if not response.error_message.id:
            data = self.scene.rows.assemble(player.snapshot)
            response.bag.CopyFrom(first.bag)
            getattr(response, field).CopyFrom(second.bag)
            self.enrich_bag_enhance_preview(data, 0, response.bag)
            self.enrich_bag_enhance_preview(data, bag_type, getattr(response, field))
        return response

    def _bag_reply(self, route, player, bag_type, *, changed=None):
        result = _bag(self.scene, self.tables, player, bag_type)
        response = self._client_answer(route, result.error_message.id)
        if result.HasField("bag"):
            response.bag.CopyFrom(result.bag)
            data = self.scene.rows.assemble(player.snapshot)
            self.enrich_bag_enhance_preview(data, bag_type, response.bag)
        if changed is not None:
            response.changed = changed
        return response
