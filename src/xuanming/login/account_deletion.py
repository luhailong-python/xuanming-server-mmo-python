"""账号注销编排服务（对应 Go ``pkg/accountdeletion/service.go`` 与 ``executor.go``）。

状态与互斥全部落在 data_service 账号行上，本模块只负责：
- 申请/撤销注销调用与响应码映射；
- 申请进入冷静期后尽力吊销令牌家族并踢掉在线设备；
- 冷静期满之后的执行：每个 login 副本一个后台循环，认领、踢线、逐名删角、收尾。哪一步没成留到下一轮，只会前滚。
"""

from __future__ import annotations

import asyncio
import logging

from . import gate_commands, tips
from .directory import Conflict, Missing
from .passport import passport_subject

logger = logging.getLogger(__name__)

# 申请来源（与 data_service DeletionSourceUser / DeletionSourceAdmin 同值）
SOURCE_USER = 1
SOURCE_ADMIN = 2

# data_service.AccountDeletionOutcome 枚举值
OUTCOME_OK = 1
OUTCOME_NOT_FOUND = 2
OUTCOME_BLOCKED = 3
OUTCOME_RETRY = 4
OUTCOME_TOO_LATE = 5

# data_service.AccountDeletionState 枚举值
STATE_NONE = 0
STATE_PENDING = 1
STATE_DELETING = 2

EXECUTE_INTERVAL_SEC = 30.0
CLAIM_BATCH = 8


def mask_account(account: str) -> str:
    """日志脱敏：仅保留账号前 4 位与后 2 位。"""
    if len(account) <= 8:
        return "***"
    return f"{account[:4]}***{account[-2:]}"


def _tip_response(protocol, tip_id: int):
    return protocol.message("loginpb.AccountDeletionResponse", error_message={"id": tip_id})


def build_reply(protocol, ds_response):
    """将 ``data_service.AccountDeletionResponse`` 转换为 ``loginpb.AccountDeletionResponse``。"""
    lifecycle = ds_response.lifecycle
    response = protocol.message(
        "loginpb.AccountDeletionResponse",
        state=int(lifecycle.deletion_state),
        execute_after=int(lifecycle.deletion_execute_after_ms // 1000),
    )
    outcome = int(ds_response.outcome)
    if outcome == OUTCOME_OK:
        return response
    if outcome == OUTCOME_NOT_FOUND:
        response.error_message.id = tips.ACCOUNT_NOT_FOUND
        return response
    if outcome == OUTCOME_BLOCKED:
        response.error_message.id = tips.ACCOUNT_DELETION_BLOCKED
        for blocker in ds_response.blockers:
            response.blockers.add(player_id=blocker.player_id, reason=blocker.reason)
        return response
    if outcome == OUTCOME_TOO_LATE:
        response.error_message.id = tips.ACCOUNT_DELETION_IN_PROGRESS
        return response
    response.error_message.id = tips.ACCOUNT_DELETION_BUSY
    return response


async def kick_account_players(
    protocol,
    data,
    locator,
    publish,
    account: str,
    *,
    reason_tip: int = 0,
) -> None:
    """将账号名下全部在线角色踢下线（供账号注销冷静期与官方通行证会话吊销共用）。"""
    if data is None or locator is None or publish is None:
        return
    try:
        players = await data.read_account(account, False)
    except Exception as error:
        logger.info("Read roles for sign-out kick failed account=%s err=%s", mask_account(account), error)
        return
    for role in players:
        await kick_player(protocol, locator, publish, role.player_id, reason_tip)


async def kick_player(protocol, locator, publish, player_id: int, reason_tip: int) -> None:
    """尽力把一名角色踢下线并按正常登出收尾；失败只记日志。"""
    if locator is None or publish is None:
        return
    try:
        session = await locator.get(player_id)
        if session is not None and session.gate_id and session.gate_instance_id:
            node_id, command = gate_commands.kick_player(
                protocol,
                session.gate_id,
                session.gate_instance_id,
                session.session_id,
                player_id,
                session.login_generation + 1,
                reason_tip=reason_tip,
            )
            await publish(node_id, command, str(player_id).encode())
            await locator.delete(player_id, session.session_id, session.gate_instance_id)
    except Exception as error:
        logger.info("Kick player failed player_id=%d err=%s", player_id, error)


class AccountDeletionService:
    """账号注销申请与撤销编排器。"""

    def __init__(
        self,
        protocol,
        data,
        tokens,
        locator=None,
        publish=None,
        apple_revoker=None,
        passport_admin=None,
    ) -> None:
        self.protocol = protocol
        self.data = data
        self.tokens = tokens
        self.locator = locator
        self.publish = publish
        self.apple_revoker = apple_revoker
        self.passport_admin = passport_admin

    async def delete_passport_user(self, account: str) -> None:
        """注销执行阶段删除官方通行证（Casdoor）一侧的用户记录（幂等）。"""
        sub = passport_subject(account)
        if not sub or self.passport_admin is None:
            return
        await self.passport_admin.delete_user(sub)

    async def request(self, account: str, source: int, *, is_apple: bool = False, apple_code: str = ""):
        """提交账号注销（用户本人或客服代办），进入冷静期后吊销全部令牌并踢线。"""
        grant = None
        if is_apple and self.apple_revoker is not None:
            try:
                grant = await self.apple_revoker.exchange_code(apple_code)
            except PermissionError:
                return _tip_response(self.protocol, tips.ACCOUNT_DELETION_REAUTH_REQUIRED)
            except Exception as error:
                logger.error("Apple authorization code exchange failed: %s", error)
                return _tip_response(self.protocol, tips.AUTH_PROVIDER_UNAVAILABLE)

        try:
            ds_reply = await self.data.request_account_deletion(account, source)
        except Exception as error:
            logger.error("RequestAccountDeletion failed account=%s err=%s", mask_account(account), error)
            return _tip_response(self.protocol, tips.ACCOUNT_DELETION_BUSY)

        reply = build_reply(self.protocol, ds_reply)
        if int(ds_reply.outcome) != OUTCOME_OK or int(ds_reply.lifecycle.deletion_state) == STATE_NONE:
            return reply

        if grant is not None:
            try:
                await self.apple_revoker.revoke(grant)
            except Exception as error:
                logger.error("Apple token revoke failed after deletion scheduled account=%s err=%s",
                             mask_account(account), error)

        await self._sign_out(account)
        logger.info("Account deletion scheduled account=%s source=%d execute_after=%d",
                    mask_account(account), source, reply.execute_after)
        return reply

    async def cancel(self, account: str):
        """撤销冷静期内的账号注销。"""
        try:
            ds_reply = await self.data.cancel_account_deletion(account)
        except Exception as error:
            logger.error("CancelAccountDeletion failed account=%s err=%s", mask_account(account), error)
            return _tip_response(self.protocol, tips.ACCOUNT_DELETION_BUSY)
        if int(ds_reply.outcome) == OUTCOME_OK:
            logger.info("Account deletion cancelled account=%s", mask_account(account))
        return build_reply(self.protocol, ds_reply)

    async def _sign_out(self, account: str) -> None:
        """尽力吊销令牌并踢出在线角色；失败仅记日志，冷静期拦截仍由目录状态兜底。"""
        if self.tokens is not None:
            try:
                await self.tokens.revoke_all(account)
            except Exception as error:
                logger.error("Revoke tokens failed during account deletion account=%s err=%s",
                             mask_account(account), error)
        await kick_account_players(self.protocol, self.data, self.locator, self.publish, account,
                                   reason_tip=tips.ACCOUNT_DELETION_PENDING)

    # -- executor --------------------------------------------------------------------------------------
    async def run_executor(self) -> None:
        """冷静期满的开始删，没删完的接着删。每个副本都跑，由目录里的租约互斥。"""
        while True:
            await asyncio.sleep(EXECUTE_INTERVAL_SEC)
            try:
                await self.execute_due()
            except Exception:
                logger.exception("[account-deletion] executor round failed, the next one retries")

    async def execute_due(self) -> int:
        """认领一批到期账号逐个处理，返回删完了几个。"""
        finished = 0
        for account in await self.data.claim_account_deletions(CLAIM_BATCH):
            try:
                finished += await self._execute(account)
            except Exception:
                logger.exception("[account-deletion] executor failed, retried next round account=%s",
                                 mask_account(account))
        return finished

    async def _execute(self, account: str) -> bool:
        """推进一个已认领的账号，返回账号行删掉没有。"""
        try:
            await self.tokens.revoke_all(account)
        except Exception as error:
            logger.error("[account-deletion] executor revoke tokens failed account=%s err=%s", mask_account(account), error)
        try:
            players, _, lifecycle = await self.data.read_account_with_lifecycle(account, False)
        except Missing:
            return True  # 别的副本已经收尾
        if lifecycle.deletion_state != STATE_DELETING:
            raise RuntimeError(f"a claimed account is not DELETING: state={lifecycle.deletion_state}")
        if not all([await self._remove_role(account, role.player_id) for role in players]):
            return False
        # 排在收尾之前：账号行一删，就再没有记录能让执行者想起通行证那边还留着这个人的邮箱、手机号。
        if passport_subject(account) and self.passport_admin is None:
            logger.error("[account-deletion] passport user NOT deleted, no admin client configured account=%s",
                         mask_account(account))
        await self.delete_passport_user(account)
        done, remaining = await self.data.finish_account_deletion(account)
        logger.info("[account-deletion] account=%s done=%s remaining=%d", mask_account(account), done, remaining)
        return done

    async def _remove_role(self, account: str, player_id: int) -> bool:
        """踢线并删一名角色，返回是否已经删掉。"""
        await kick_player(self.protocol, self.locator, self.publish, player_id, tips.ACCOUNT_DELETION_IN_PROGRESS)
        try:
            owned = await self.data.lookup_role(player_id)
            if owned.account != account:  # 冷静期前已在途的寄售成交了，不再是这个账号的角色
                return True
            await self.data.remove_account_roles(account, [(player_id, owned.owner_revision)])
        except Missing:
            return True  # 已经是墓碑
        except Conflict:
            # 多半是踢线后持有节点还在存盘，或者资产指令、组队在途：会自己结束。一直不结束由逾期告警报出来。
            logger.info("[account-deletion] role still has unfinished business, retried next round player=%d", player_id)
            return False
        except Exception as error:
            logger.info("[account-deletion] role removal not finished, retried next round player=%d err=%r", player_id, error)
            return False
        return True
