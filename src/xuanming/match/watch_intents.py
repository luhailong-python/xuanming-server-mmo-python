"""观战请求的原意图（对照 Go ``authority/spectator.go`` 的 ``match_spectator_intent`` / ``match_spectator_head``）。

同一个 ``request_id`` 只算一次观战：重试回第一次的结论；迟到的旧请求不能清退他后来的观战。
"""

from __future__ import annotations

from dataclasses import dataclass

from google.protobuf.message import Message

from ..protocol import Protocol
from .errors import ERR_INVALID_PARAMETER, ERR_MATCH_ALREADY_WATCHING, MatchBusinessError
from .model import SPECTATE_DELIVERY_DIRECT, SPECTATE_DELIVERY_LOBBY, CallerIdentity, pair_to_uuid, uuid_to_pair
from .rows import MatchTx, SpectatorHeadRow, SpectatorIntentRow

INTENT_OPEN = 1  # 还没有结论
INTENT_WATCHING = 2  # 已直连进场
INTENT_CLOSED = 5
INTENT_RETENTION_MS = 7 * 24 * 3_600_000


@dataclass(frozen=True, slots=True)
class WatchReplay:
    """这个请求以前的结论；从没见过的请求全是零值。"""

    tip_code: int = 0
    battle_id: int = 0  # 上次进的那一局：随机观战重试也回到同一局
    lobby: bool = False


async def open_watch_intent(tx: MatchTx, protocol: Protocol, caller: CallerIdentity, request: Message) -> WatchReplay:
    """登记一次观战请求，成为他当前的请求；已有结论的回原结论，不再选场。"""
    await tx.check_owner(caller.player_id, caller.account, caller.owner_revision)
    high, low = uuid_to_pair(request.request_id)
    payload = request.SerializeToString(deterministic=True)
    head = await tx.lock_row(SpectatorHeadRow(player_id=caller.player_id))
    intent = await tx.get(SpectatorIntentRow, caller.player_id, high, low, lock=True)
    if intent is not None:
        if (intent.owner_account, intent.owner_revision, intent.request_payload) != (
            caller.account, caller.owner_revision, payload
        ):
            raise MatchBusinessError(ERR_INVALID_PARAMETER)
        if intent.close_tip:
            return WatchReplay(tip_code=intent.close_tip)
        if head.operation_id != request.request_id:
            return WatchReplay(tip_code=ERR_MATCH_ALREADY_WATCHING)
        watched = protocol.parse("match.MatchSpectatorRecord", intent.original)
        return WatchReplay(battle_id=int(watched.battle_id), lobby=intent.delivery == SPECTATE_DELIVERY_LOBBY)
    if head.operation_id:
        previous = await tx.get(SpectatorIntentRow, caller.player_id, *uuid_to_pair(head.operation_id), lock=True)
        if previous is not None and previous.state != INTENT_CLOSED:
            await tx.update(previous, state=INTENT_CLOSED, close_tip=ERR_MATCH_ALREADY_WATCHING)
    await tx.insert(SpectatorIntentRow(
        player_id=caller.player_id, request_high=high, request_low=low, request_payload=payload,
        owner_account=caller.account, owner_revision=caller.owner_revision, state=INTENT_OPEN, created_ms=await tx.now_ms(),
    ))
    await tx.update(head, operation_id=request.request_id)
    return WatchReplay()


async def conclude_watch_intent(
    tx: MatchTx, protocol: Protocol, player_id: int, request: Message, response: Message
) -> None:
    """记下这次请求的结论；被后来的请求顶掉了就不再改。"""
    intent = await tx.get(SpectatorIntentRow, player_id, *uuid_to_pair(request.request_id), lock=True)
    if intent is None or intent.close_tip:
        return
    if response.delivery == SPECTATE_DELIVERY_DIRECT:
        changes = dict(state=INTENT_WATCHING)
    elif response.delivery == SPECTATE_DELIVERY_LOBBY:
        changes = dict(state=INTENT_CLOSED, delivery=SPECTATE_DELIVERY_LOBBY)
    else:
        changes = dict(state=INTENT_CLOSED, close_tip=int(response.error_message.id))
    watched = protocol.message(
        "match.MatchSpectatorRecord",
        player_id=player_id, battle_id=response.battle_id, operation_id=response.spectator_operation_id,
        state=changes["state"], request_high=intent.request_high, request_low=intent.request_low,
    )
    await tx.update(intent, original=watched.SerializeToString(deterministic=True), **changes)


async def purge_closed_intents(tx: MatchTx, after: tuple, limit: int) -> tuple:
    """从 ``after`` 往后删一页过了保留期、已有结论的旧请求，返回翻到哪一行；空元组是清到底了。

    他当前的那一个请求留着，迟到的更早的请求仍认得出来。
    """
    order = ("created_ms", "player_id", "request_high", "request_low")
    old = await tx.page_after(
        SpectatorIntentRow, order, after or (0, 0, 0, 0), limit,
        state=INTENT_CLOSED, created_ms__lt=await tx.now_ms() - INTENT_RETENTION_MS,
    )
    heads = {
        row.player_id: row.operation_id
        for row in await tx.select(SpectatorHeadRow, player_id__in={intent.player_id for intent in old})
    }
    for intent in old:
        if heads.get(intent.player_id) != pair_to_uuid(intent.request_high, intent.request_low):
            await tx.delete_where(SpectatorIntentRow, **{column: getattr(intent, column) for column in SpectatorIntentRow.PK})
    return tuple(getattr(old[-1], column) for column in order) if len(old) == limit else ()
