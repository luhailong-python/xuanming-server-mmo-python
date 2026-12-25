"""Persist battle overflow before delivering idempotent personal mail."""

import asyncio
import logging
import os
import random
import time
from enum import IntEnum

import grpc

from ..data import PlayerRowKind
from ..data.asset_inventory import carries_unknown
from ..grpc_runtime import GrpcClient, sign_service_call
from ..localization import encode
from ..metrics import Counter

_LOG = logging.getLogger(__name__)
_PATH = "/mailpb.MailAdmin/SendPersonalMail"
# 文本号出自 ServerText.xlsx，客户端按当前语种查表显示。
_BATTLE_OVERFLOW_TITLE, _BATTLE_OVERFLOW_BODY = encode(201003), encode(201004)
_CRAFT_PROXY_FEE_TITLE, _CRAFT_PROXY_FEE_BODY_FMT = encode(201005), 201006
_MAX_ENTRIES = 32
# 通知信没有附件，少寄一封只少一句话：待寄不到一半才收，不挤掉带物品和带钱的信。
_MAX_ENTRIES_FOR_NOTICE = _MAX_ENTRIES // 2
_MAX_LINES = 16
_MAX_ITEMS = 4096
_MAX_CURRENCIES = 4
_MAX_INT64 = (1 << 63) - 1
SOURCE_BATTLE_OVERFLOW = 1
SOURCE_CRAFT_PROXY_FEE = 2
# 好友赠礼的通知信：只有标题正文，source_id = 礼单号。
SOURCE_GIFT_REVOKED = 3
SOURCE_GIFT_RECEIVED = 4
SOURCE_GIFT_REFUNDED = 5
_NOTICE_SOURCES = {SOURCE_GIFT_REVOKED, SOURCE_GIFT_RECEIVED, SOURCE_GIFT_REFUNDED}
_BOX_FULL = 17002
_REJECTED = {1005, _BOX_FULL, 17003, 17004}
_RECIPIENT_DELETED = 17011


class MailOutboxStuckReason(IntEnum):
    """出箱寄送重试无法自愈的失败原因枚举（对齐 C++ player_mail_outbox::StuckReason）。"""

    NO_SECRET = 0
    INVALID_ENTRY = 1
    SIGN_FAILED = 2
    SIGNATURE_REJECTED = 3
    MAIL_REJECTED = 4


MAIL_OUTBOX_STUCK_REASON_NAMES: tuple[str, ...] = (
    "no_secret",
    "invalid_entry",
    "sign_failed",
    "signature_rejected",
    "mail_rejected",
)
assert len(MAIL_OUTBOX_STUCK_REASON_NAMES) == len(MailOutboxStuckReason)
_STUCK = Counter(
    "scene_mail_outbox_stuck_total",
    "Battle overflow mail send attempts on this scene node since process start that failed in a way retrying will not fix, by reason.",
    {"reason": MAIL_OUTBOX_STUCK_REASON_NAMES})


def split_items(items):
    result, current, total = [], {}, 0
    for config, count in sorted(items.items()):
        if config <= 0 or count <= 0:
            continue
        while count:
            if len(current) == _MAX_LINES or total == _MAX_ITEMS:
                result.append(current)
                current, total = {}, 0
            take = min(count, _MAX_ITEMS - total)
            current[config] = take
            total += take
            count -= take
            if len(result) >= _MAX_ENTRIES:
                return None
    if current:
        result.append(current)
    return result


def valid_entry(entry):
    if not entry.request_id or not entry.source or not entry.title:
        return False
    items = entry.items
    currencies = getattr(entry, "currencies", ())
    # 通知信带了附件反而不合法，其余来源必须带附件。
    if (entry.source in _NOTICE_SOURCES) == bool(items or currencies):
        return False
    if len(items) > _MAX_LINES or len(currencies) > _MAX_CURRENCIES:
        return False
    last = total = 0
    for item in items:
        if item.config_id <= last or not item.count:
            return False
        last = item.config_id
        total += item.count
        if total > _MAX_ITEMS:
            return False
    last_currency = -1
    known = entry.DESCRIPTOR.file.pool.FindEnumTypeByName("common.base.CurrencyType").values_by_number
    for currency in currencies:
        ctype = int(currency.currency_type)
        amount = int(currency.amount)
        if ctype <= last_currency or ctype not in known or not 1 <= amount <= _MAX_INT64:
            return False
        last_currency = ctype
    return not carries_unknown(entry)


class DiscoveredClient:
    """从 etcd 登记的节点里随机挑一个副本调用；这类服务各副本读写同一份全局库，挑哪个都行。"""

    def __init__(self, directory, node_type: int):
        self.directory, self.node_type = directory, node_type
        self.clients = {}
        self._inflight = {}
        self._retired = set()

    async def call(self, path, data):
        nodes = await self.directory.candidates(self.node_type, None)
        nodes = [node for node in nodes if node.node_type == self.node_type and node.protocol_type == 1
                 and node.node_uuid and node.grpc_endpoint.ip and 0 < node.grpc_endpoint.port < 65536]
        if not nodes:
            raise RuntimeError(f"no ready node type={self.node_type}")
        addresses = [
            f"[{ep.ip}]:{ep.port}" if ":" in ep.ip and not ep.ip.startswith("[") else f"{ep.ip}:{ep.port}"
            for ep in (node.grpc_endpoint for node in nodes)
        ]
        active = set(addresses)
        retired = []
        for ep in tuple(self.clients):
            if ep not in active:
                stale = self.clients.pop(ep)
                if self._inflight.get(stale, 0):
                    self._retired.add(stale)
                else:
                    retired.append(stale)
        if retired:
            await asyncio.gather(*(client.close() for client in retired), return_exceptions=True)
        address = random.choice(addresses)
        client = self.clients.get(address)
        if client is None:
            client = self.clients[address] = GrpcClient(address, timeout=5, enable_retries=False)
        self._inflight[client] = self._inflight.get(client, 0) + 1
        try:
            return await client.call(path, data)
        finally:
            remaining = self._inflight.get(client, 1) - 1
            if remaining > 0:
                self._inflight[client] = remaining
            else:
                self._inflight.pop(client, None)
                if client in self._retired:
                    self._retired.discard(client)
                    await client.close()

    async def close(self):
        clients = set(self.clients.values()) | self._retired
        self.clients.clear()
        self._retired.clear()
        await asyncio.gather(*(client.close() for client in clients), return_exceptions=True)


class MailSender(DiscoveredClient):
    def __init__(self, protocol, directory):
        super().__init__(directory, 8)
        self.protocol = protocol

    @staticmethod
    def secret():
        value = os.getenv("MAIL_PRODUCER_SECRET_BATTLE", "").encode()
        return value if len(value.strip()) >= 32 else b""

    async def __call__(self, player_id, entry):
        secret = self.secret()
        if not secret or not valid_entry(entry):
            raise RuntimeError("mail producer key or outbox entry invalid")
        recipient = int(getattr(entry, "recipient_player_id", 0)) or player_id
        request = self.protocol.message("mailpb.SendMailRequest", sender_kind=5, request_id=entry.request_id,
                                        recipient_player_id=recipient, title=entry.title, body=entry.body)
        for item in entry.items:
            request.attachments.items.add(config_id=item.config_id, count=item.count)
        for currency in getattr(entry, "currencies", ()):
            request.attachments.currencies.add(currency_type=currency.currency_type, amount=currency.amount)
        sign_service_call(_PATH, request, "battle", time.time_ns() // 1_000_000, secret)
        return self.protocol.parse("mailpb.SendMailResponse", await self.call(_PATH, request.SerializeToString()))


class SceneMailOutbox:
    def __init__(self, scene, allocate_id, sender, *, clock=time.monotonic):
        self.scene, self.allocate_id, self.sender, self.clock = scene, allocate_id, sender, clock
        self._jobs, self._due, self._failures = {}, {}, {}
        self._next_tick = 0.0
        self._closed = False

    @staticmethod
    def _count_stuck(reason: MailOutboxStuckReason) -> None:
        _STUCK.inc(reason=MAIL_OUTBOX_STUCK_REASON_NAMES[reason])

    @staticmethod
    def stuck_count(reason: MailOutboxStuckReason) -> int:
        """读取进程内指定不可自愈出箱失败原因的累计计数。"""
        return _STUCK.value(reason=MAIL_OUTBOX_STUCK_REASON_NAMES[reason])

    def can_accept(self, data) -> bool:
        return (
            self.allocate_id is not None
            and bool(self.sender.secret())
            and len(data.mail_outbox.entries) < _MAX_ENTRIES
        )

    async def prepare_proxy_fee(
        self,
        data,
        *,
        recipient_player_id: int,
        net_gold: int,
        source_id: int,
        buyer_name: str,
    ) -> bool:
        """将跨节点/离线名匠代打 95% 净银两分成写入买家同事务 WALLET 出箱。"""
        if not recipient_player_id or not source_id or not 0 < net_gold <= _MAX_INT64 or not self.can_accept(data):
            return False
        try:
            request_id = await self.allocate_id()
        except Exception:
            _LOG.warning("mail outbox cannot allocate proxy fee request id", exc_info=True)
            return False
        if not 0 < request_id < (1 << 64) - 1:
            return False
        if any(entry.request_id == request_id for entry in data.mail_outbox.entries):
            return False
        entry = data.mail_outbox.entries.add(
            request_id=request_id,
            source=SOURCE_CRAFT_PROXY_FEE,
            source_id=source_id,
            title=_CRAFT_PROXY_FEE_TITLE,
            body=encode(_CRAFT_PROXY_FEE_BODY_FMT, buyer_name or data.player_id),
            created_at_ms=time.time_ns() // 1_000_000,
            recipient_player_id=recipient_player_id,
        )
        entry.currencies.add(currency_type=0, amount=net_gold)
        return True

    async def notice_request_id(self, data, source_id: int) -> int | None:
        """给写给这名玩家自己的通知信取请求号，排在信里说的那笔改动之前。

        0 = 寄不了（没配发件密钥、待寄太多）：改动照做，这一封不寄；None = 请求号暂取不到：整笔改动暂缓。
        """
        if self.allocate_id is None or not self.sender.secret():
            _LOG.warning("mail notice skipped: sender is not configured player=%s source_id=%s", data.player_id, source_id)
            return 0
        if len(data.mail_outbox.entries) >= _MAX_ENTRIES_FOR_NOTICE:
            _LOG.warning("[MailOutbox] metric=mail_outbox_full player_id=%s source_id=%s queued=%s notice skipped",
                         data.player_id, source_id, len(data.mail_outbox.entries))
            return 0
        try:
            return await self.allocate_id()
        except Exception:
            _LOG.warning("[MailOutbox] metric=mail_outbox_request_id_shortage player_id=%s source_id=%s",
                         data.player_id, source_id, exc_info=True)
            return None

    @staticmethod
    def add_notice(data, request_id: int, source: int, source_id: int, title: str, body: str) -> None:
        """与信里说的那笔改动写进同一份存档；request_id 为 0（没备成）时什么都不做。"""
        if request_id:
            data.mail_outbox.entries.add(request_id=request_id, source=source, source_id=source_id,
                                         title=title, body=body, created_at_ms=time.time_ns() // 1_000_000)

    async def prepare(self, data, battle_id, items):
        if not battle_id or self.allocate_id is None or not self.sender.secret():
            return False
        batches = split_items(items)
        if not batches or len(data.mail_outbox.entries) + len(batches) > _MAX_ENTRIES:
            return False
        ids = []
        try:
            for _ in batches:
                request_id = await self.allocate_id()
                if not 0 < request_id < (1 << 64) - 1 or request_id in ids:
                    return False
                ids.append(request_id)
        except Exception:
            _LOG.warning("mail outbox cannot allocate request id", exc_info=True)
            return False
        existing = {entry.request_id for entry in data.mail_outbox.entries}
        if any(request_id in existing for request_id in ids):
            return False
        stamp = time.time_ns() // 1_000_000
        for request_id, batch in zip(ids, batches):
            entry = data.mail_outbox.entries.add(request_id=request_id, source=SOURCE_BATTLE_OVERFLOW,
                                                 source_id=battle_id, title=_BATTLE_OVERFLOW_TITLE,
                                                 body=_BATTLE_OVERFLOW_BODY, created_at_ms=stamp)
            for config, count in batch.items():
                entry.items.add(config_id=config, count=count)
        return True

    def tick(self):
        now = self.clock()
        if self._closed or now < self._next_tick:
            return
        self._next_tick = now + 1.0
        for world in tuple(self.scene.worlds.values()):
            for player in tuple(world.players.values()):
                key = player.player_id
                if len(self._jobs) >= 16:
                    return
                if key not in self._jobs and self._due.get(key, 0) <= now and self.scene.mutable(player):
                    # Only scan the committed snapshot: sending an unconfirmed
                    # settlement could duplicate rewards after a crash.
                    try:
                        row = player.snapshot.rows.get(PlayerRowKind.WALLET, b"")
                        if not self.scene.protocol.parse("player_database", row).mail_outbox.entries:
                            continue
                    except Exception:
                        _LOG.exception("cannot read mail outbox player=%s", key)
                        self._due[key] = now + 60
                        continue
                    task = asyncio.create_task(self._send_one(player))
                    self._jobs[key] = task
                    task.add_done_callback(lambda _, player_id=key: self._jobs.pop(player_id, None))

    def _current(self, player):
        world = self.scene.locations.get(player.player_id)
        return world is not None and world.players.get(player.player_id) is player and self.scene.mutable(player)

    def departed(self, player):
        self._due.pop(player.player_id, None)
        self._failures.pop(player.player_id, None)

    async def _send_one(self, player):
        key = player.player_id
        rejected = False
        entry_request_id = 0
        try:
            async with self.scene._lock(key):
                if not self._current(player):
                    return
                await self.scene.flush_player_rows(player)
                data = self.scene.rows.assemble(player.snapshot)
                if not data.mail_outbox.entries:
                    self._due.pop(key, None)
                    self._failures.pop(key, None)
                    return
                entry = type(data.mail_outbox.entries[0])()
                entry.CopyFrom(data.mail_outbox.entries[0])
                entry_request_id = int(entry.request_id)
                secret_fn = getattr(self.sender, "secret", None)
                if callable(secret_fn) and not secret_fn():
                    self._count_stuck(MailOutboxStuckReason.NO_SECRET)
                    _LOG.error(
                        "[MailOutbox] metric=mail_outbox_stuck player_id=%s request_id=%s reason=no_secret",
                        key, entry_request_id,
                    )
                    raise RuntimeError("mail producer secret missing")
                if not valid_entry(entry):
                    self._count_stuck(MailOutboxStuckReason.INVALID_ENTRY)
                    _LOG.error(
                        "[MailOutbox] metric=mail_outbox_stuck player_id=%s request_id=%s reason=invalid_entry",
                        key, entry_request_id,
                    )
                    raise ValueError("invalid persisted mail outbox entry")
            reply = await self.sender(key, entry)
            err_id = reply.error_message.id
            if err_id == _RECIPIENT_DELETED:
                _LOG.warning(
                    "mail_outbox_recipient_deleted player=%s recipient=%s request_id=%s; dropping entry",
                    key, getattr(entry, "recipient_player_id", 0) or key, entry.request_id,
                )
            elif err_id not in (0, 1000) or not reply.mail_id:
                rejected = err_id in _REJECTED
                if rejected and err_id != _BOX_FULL:  # 邮箱满等玩家删信就好，不要人处理。
                    self._count_stuck(MailOutboxStuckReason.MAIL_REJECTED)
                    _LOG.error(
                        "[MailOutbox] metric=mail_outbox_stuck player_id=%s request_id=%s reason=mail_rejected tip=%s",
                        key, entry_request_id, err_id,
                    )
                raise RuntimeError(f"mail did not confirm delivery: {err_id}")
            async with self.scene._lock(key):
                if not self._current(player):
                    return
                await self.scene.flush_player_rows(player)
                data = self.scene.rows.assemble(player.snapshot)
                raw = entry.SerializeToString(deterministic=True)
                for index, saved in enumerate(data.mail_outbox.entries):
                    if saved.request_id == entry.request_id and saved.SerializeToString(deterministic=True) == raw:
                        del data.mail_outbox.entries[index]
                        await self.scene.commit_player_data(player, data)
                        break
            self._failures.pop(key, None)
            self._due[key] = self.clock()
        except Exception as exc:
            if not self._current(player):
                return
            if isinstance(exc, grpc.RpcError) and exc.code() == grpc.StatusCode.UNAUTHENTICATED:
                rejected = True
                self._count_stuck(MailOutboxStuckReason.SIGNATURE_REJECTED)
                _LOG.error(
                    "[MailOutbox] metric=mail_outbox_stuck player_id=%s request_id=%s reason=signature_rejected",
                    key, entry_request_id,
                )
            streak = min(self._failures.get(key, 0) + 1, 256)
            self._failures[key] = streak
            delay = min((30 if rejected else 1) * (1 << min(streak - 1, 8)), 300 if rejected else 60)
            self._due[key] = self.clock() + delay
            if streak == 1 or streak % 8 == 0:
                _LOG.warning("mail outbox retry player=%s streak=%s delay=%s", key, streak, delay, exc_info=True)

    async def close(self):
        self._closed = True
        tasks = tuple(self._jobs.values())
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        close_fn = getattr(self.sender, "close", None)
        if callable(close_fn):
            await close_fn()
