"""把已提交的永久外观同步到 data_service 的账号角色目录（对齐 C++ player_appearance.cpp 的 RequestDirectorySync）。

选角列表读的是目录里的这份副本。请求只是「请对一下」：data_service 写的是它自己从存档读到的已提交值，
所以重发、迟到、从上一个持有节点发来的旧请求都不会盖回旧外观，玩家下线之后也照样重试到确认。
"""

import asyncio
import logging
import time
from dataclasses import dataclass, field

import grpc

from ..grpc_runtime import sign_service_call

logger = logging.getLogger(__name__)
_PATH = "/data_service.DataService/UpdateRoleAppearance"
# 请求不合法、两边密钥不一致：重发同一个请求不会变好，要人处理。
_REJECTED = (grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.PERMISSION_DENIED)
_MAX_RETRY_DELAY_S = 30
_LOG_EVERY_RETRIES = 20


@dataclass(slots=True)
class _Sync:
    target: str = ""
    until_acked: bool = False
    changed: asyncio.Event = field(default_factory=asyncio.Event)


class AppearanceDirectorySync:
    def __init__(self, protocol, call, secret: bytes) -> None:
        self.protocol, self.call, self.secret = protocol, call, secret
        self._pending: dict[int, _Sync] = {}
        self._tasks: set[asyncio.Task] = set()

    def request(self, player_id: int, appearance_id: str, *, until_acked: bool) -> None:
        """``until_acked``：刚提交了一次更换，重试到确认；否则是载入时的对账，只发一次，不成等下次载入。"""
        sync = self._pending.get(player_id)
        started = sync is not None
        if not started:
            sync = self._pending[player_id] = _Sync()
        sync.target = appearance_id
        sync.until_acked |= until_acked
        sync.changed.set()
        if not started:
            task = asyncio.create_task(self._run(player_id, sync))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _run(self, player_id: int, sync: _Sync) -> None:
        attempts = 0
        while True:
            sync.changed.clear()
            target = sync.target
            error = await self._send(player_id, target)
            if sync.target != target:  # 在途期间又换了一次，立即改发新的
                attempts = 0
                continue
            if error in _REJECTED:
                logger.error("metric=directory_appearance_sync_abandoned player_id=%s appearance_id=%s reason=%s",
                             player_id, target, error)
            elif error is not None:
                # Aborted：它可能已写下一个没复核上的值，对账也得重试到确认。
                sync.until_acked |= error is grpc.StatusCode.ABORTED
                if sync.until_acked:
                    attempts += 1
                    if attempts == 1 or attempts % _LOG_EVERY_RETRIES == 0:
                        logger.warning("metric=directory_appearance_sync_retry player_id=%s appearance_id=%s attempts=%s"
                                       " reason=%s", player_id, target, attempts, error)
                    try:
                        async with asyncio.timeout(min(2 ** min(attempts, 5), _MAX_RETRY_DELAY_S)):
                            await sync.changed.wait()
                        attempts = 0
                    except TimeoutError:
                        pass
                    continue
            del self._pending[player_id]
            return

    async def _send(self, player_id: int, appearance_id: str):
        """None = 已确认；否则是 gRPC 状态码或异常。"""
        request = self.protocol.message(
            "data_service.UpdateRoleAppearanceRequest", player_id=player_id, appearance_id=appearance_id)
        sign_service_call(_PATH, request, "scene", time.time_ns() // 1_000_000, self.secret)
        try:
            await self.call(_PATH, request.SerializeToString())
        except grpc.RpcError as error:
            return error.code()
        except Exception as error:
            return error
        return None

    async def close(self) -> None:
        """没确认的不等：下次载入会再对一次。"""
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
