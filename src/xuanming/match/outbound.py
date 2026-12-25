"""match 的出站查询：data_service 的公开资料与角色归属、content_guard 的文本审核。

查不成一律抛错，放不放行由调用方按各自的口径定；绝不把「没查到」和「没查成」混成一种。
"""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable, Iterable

from google.protobuf.message import Message

from ..grpc_runtime import sign_service_call
from ..protocol import Protocol
from .spectate_chat import SpectateChatGuardResult, SpectateChatGuardVerdict

TEXT_SCENE_CHAT_WORLD = 5


class GrpcRoleStates:
    """角色归属的权威状态（``rolefence.RoleFenceState``）；目录里没有这名角色返回空。"""

    def __init__(
        self, protocol: Protocol, call: Callable[..., Awaitable[bytes]], secret: bytes,
        clock_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
    ) -> None:
        self._protocol = protocol
        self._call = call
        self._secret = secret
        self._clock_ms = clock_ms

    async def __call__(self, player_id: int) -> Message | None:
        path = "/data_service.DataService/GetRoleFenceState"
        request = self._protocol.message("data_service.GetRoleFenceStateRequest", player_id=player_id)
        sign_service_call(path, request, "match", self._clock_ms(), self._secret)
        raw = await self._call(path, request.SerializeToString(deterministic=True))
        response = self._protocol.parse("data_service.GetRoleFenceStateResponse", raw)
        if response.retry:
            raise RuntimeError(f"GetRoleFenceState asked to retry player={player_id}")
        return response.state if response.found else None


class GrpcPlayerDirectory:
    """玩家的公开资料与昵称；返回里没有的人是没查到（没有这名玩家，或他的存档库一时读不了）。"""

    def __init__(self, protocol: Protocol, call: Callable[..., Awaitable[bytes]]) -> None:
        self._protocol = protocol
        self._call = call

    async def _ask(self, method: str, player_ids: Iterable[int]) -> Message:
        request = self._protocol.message(f"data_service.{method}Request", player_ids=sorted(set(player_ids)))
        raw = await self._call(f"/data_service.DataService/{method}", request.SerializeToString())
        return self._protocol.parse(f"data_service.{method}Response", raw)

    async def batch_get_player_display(self, player_ids: Iterable[int]) -> dict[int, Message]:
        return dict((await self._ask("BatchGetPlayerDisplay", player_ids)).players)

    async def batch_get_names(self, player_ids: Iterable[int]) -> dict[int, str]:
        return dict((await self._ask("BatchGetPlayerName", player_ids)).names)


class GrpcTextGuard:
    """文本审核：``check_text`` 给队名这类只要结论的，``review_chat`` 给要用打码结果的观战交流。"""

    def __init__(self, protocol: Protocol, call: Callable[..., Awaitable[bytes]]) -> None:
        self._protocol = protocol
        self._call = call

    async def _check(self, scene: int, player_id: int, text: str) -> Message:
        request = self._protocol.message("content_guard.CheckTextRequest", scene=scene, text=text, player_id=player_id)
        raw = await self._call("/content_guard.ContentGuard/CheckText", request.SerializeToString())
        return self._protocol.parse("content_guard.CheckTextResponse", raw)

    async def check_text(self, scene: int, player_id: int, text: str) -> int:
        return int((await self._check(scene, player_id, text)).verdict)

    async def review_chat(self, player_id: int, text: str) -> SpectateChatGuardResult:
        checked = await self._check(TEXT_SCENE_CHAT_WORLD, player_id, text)
        verdict = {
            1: SpectateChatGuardVerdict.PASS, 2: SpectateChatGuardVerdict.MASKED,
        }.get(int(checked.verdict), SpectateChatGuardVerdict.REJECT)
        return SpectateChatGuardResult(verdict, checked.masked_text)
