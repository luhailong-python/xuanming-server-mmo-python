"""MatchInternal.ReadPlayerTeams：帮会服定帮战参战名单时，一次读一批玩家各自在哪支队伍、谁是队长。

对照 C++ 仓 `go/match/internal/logic/player_teams.go`。
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Callable
from typing import TYPE_CHECKING

from google.protobuf.message import Message

from .model import (
    ACTIVITY_BATTLE_REJECT_INTERNAL,
    ACTIVITY_BATTLE_REJECT_INVALID_ARGUMENT,
    has_session_metadata,
    verify_internal_hmac,
)

if TYPE_CHECKING:
    from .match_service import MatchGrpcService

logger = logging.getLogger(__name__)

_MAX_PLAYERS = 64  # 帮战总览一次问二十来人，开战只问几个人


def player_team_handlers(service: MatchGrpcService) -> dict[str, Callable]:
    """这个方法在 MatchInternal 里的注册项。"""
    # shortcut: 协议还没同步到这个方法时先不注册，写死会让整个匹配服起不来；同步之后删掉这个判断。
    methods = service.protocol.pool.FindServiceByName("match.MatchInternal").methods_by_name
    if "ReadPlayerTeams" not in methods:
        return {}
    return {"ReadPlayerTeams": functools.partial(read_player_teams, service)}


async def read_player_teams(service: MatchGrpcService, request: Message, context, path: str) -> Message:
    """没组队的人不在结果里。没读成一律用 reject 说明，不回空结果：空结果的意思是「这些人都没组队」。"""
    resp = service.protocol.message("match.ReadPlayerTeamsResponse")
    if has_session_metadata(context) or not verify_internal_hmac(
        path, request, "guild", service.config.guild_secret, int(service._clock_ms())
    ):
        resp.reject = ACTIVITY_BATTLE_REJECT_INTERNAL
        return resp
    player_ids = set(request.player_ids)
    if not 1 <= len(request.player_ids) <= _MAX_PLAYERS or 0 in player_ids:
        logger.error("read player teams needs 1 to %d non-zero ids, got %d", _MAX_PLAYERS, len(request.player_ids))
        resp.reject = ACTIVITY_BATTLE_REJECT_INVALID_ARGUMENT
        return resp

    async def _teams(tx) -> dict[int, tuple[int, int, list[int]]]:
        # shortcut: 一人一条主键查询，一次最多 64 条；帮战请求量涨上来再合成一条 IN 查询
        return {player_id: await tx.team_of(player_id) for player_id in player_ids}

    try:
        found = await service.store.run_row_tx(_teams)
    except Exception as exc:
        logger.error("read player teams failed players=%d err=%r", len(player_ids), exc)
        resp.reject = ACTIVITY_BATTLE_REJECT_INTERNAL
        return resp
    for player_id, (team_id, leader_id, member_ids) in found.items():
        if team_id:
            team = resp.teams[player_id]
            team.leader_id = leader_id
            team.member_ids.extend(member_ids)
    return resp
