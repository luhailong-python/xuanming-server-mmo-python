"""C++ 提交 0f9bc81d6 增量移植回归测试：

覆盖四大领域：
1. DataService.SyncAccountStage1Tradable (498)：鉴权、参数校验、跨角色终身 60 份硬上限与删角不重置；
2. TradeAdmin.ResolveManualContract 的卖家信用动作：登记 / 撤销违约、补回误清的信用，双人复核、不改合同行；
3. MatchInternal.StartGuildWarBattle (495) + Mode 9/10：无匹配池真人直打、守旗 AI 快照强制托管、公开观战与并发占坑返回 offender_battle_id；
4. GuildService 全天帮战 V2 (485..494, 499) 的两个真入口：签名 gRPC，以及 Runtime("local") 里从 Gate 打完一局；规则与结算见 test_guild_war。
"""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from itertools import count

import grpc
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from data_service_fakes import MemoryStore as BaseDataMemoryStore
from guild_war_harness import WarHarness, actor
from test_monopoly import TOKEN, _enter, _settings
from xuanming.data_service.errors import Invalid
from xuanming.data_service.model import (
    STAGE1_TRADABLE_MATERIAL_LIFETIME_LIMIT,
    Stage1TradableQuotaLedger,
)
from xuanming.data_service.service import DataService
from xuanming.grpc_runtime import GrpcClient, serve_grpc, session_metadata, sign_service_call
from xuanming.guild.model import BATTLE_OUTCOME_SIDE_A_WIN
from xuanming.guild.service import GuildService
from xuanming.guild.war_rules import (
    BATTLE_KIND_PANEL_PVP,
    BOUNTY_STATUS_ESCROW_FAILED,
    BOUNTY_TIER_NORMAL_SILVER,
    TARGET_KIND_FIELD_PLAYER,
    TARGET_KIND_LEYLINE_GARRISON,
    TARGET_KIND_QUICK_AUTO,
)
from xuanming.login.caller_auth import CallerVerifier
from xuanming.match.config import MatchConfig
from xuanming.match.gather import (
    BattleNodeEntry,
    GatherPipeline,
    MemoryPresenceProvider,
    StaticBattleNodeResolver,
)
from xuanming.match.match_service import MatchGrpcService
from xuanming.match.model import (
    BATTLE_ACTIVITY_KIND_GUILD_WAR,
    MODE_GUILD_WAR_PVP,
    MODE_GUILD_WAR_SIEGE,
    SPECTATE_VISIBILITY_PUBLIC,
    PlayerPresence,
    record_replay_for,
    spectate_visibility_for,
)
from xuanming.match.spectate import SpectateManager
from xuanming.match.store import MemoryMatchStore
from xuanming.protocol import Protocol
from xuanming.runtime import Runtime
from xuanming.trade.commerce_engine import CommerceEngine
from xuanming.trade.economy_credit import SellerCreditService, SellerEnvironmentEvent
from xuanming.trade.model import MANUAL_RESOLUTION_CALLER, TradePolicy
from xuanming.trade.service import TradeService
from xuanming.trade.store import MemoryTradeStore


class _QuotaMemoryStore(BaseDataMemoryStore):
    """在既有 DataService 内存替身上叠加账号级阶段一可交易材料终身配额账本。"""

    def __init__(self, protocol, **kwargs) -> None:
        super().__init__(protocol, **kwargs)
        self.quota_ledger = Stage1TradableQuotaLedger()

    async def sync_account_stage1_tradable(self, player_id: int, desired_char_total: int) -> tuple[bool, int, int]:
        if not player_id or desired_char_total > STAGE1_TRADABLE_MATERIAL_LIFETIME_LIMIT:
            raise Invalid("stage1_tradable")
        row = self.roles.get(int(player_id))
        if row is None or not row["account"] or row["account"] not in self.accounts:
            return False, 0, 0
        confirmed, used = self.quota_ledger.sync(row["account"], int(player_id), int(desired_char_total))
        return True, confirmed, used


# ==================================================================================================
# 1. DataService.SyncAccountStage1Tradable (498)
# ==================================================================================================


def test_data_service_sync_account_stage1_tradable():
    async def scenario():
        protocol = Protocol()
        now_ms = 1_760_000_000_000
        secrets = {
            "login": b"login-secret-0123456789abcdef0123",
            "scene": b"scene-secret-0123456789abcdef0123",
        }
        store = _QuotaMemoryStore(protocol, clock_ms=lambda: now_ms)
        svc = DataService(protocol, store, secrets, zone_refresh=60.0, clock_ms=lambda: now_ms)
        await svc.start()

        async with AsyncExitStack() as stack:
            stack.push_async_callback(svc.close)
            server, port = await serve_grpc(protocol, "127.0.0.1:0", svc.services(), pass_context=True)
            stack.push_async_callback(server.stop, 0)
            client = GrpcClient(f"127.0.0.1:{port}")
            stack.push_async_callback(client.close)

            path = "/data_service.DataService/SyncAccountStage1Tradable"

            async def call_sync(pid: int, desired: int, *, caller: str = "scene", tamper: bool = False, sign: bool = True):
                req = protocol.message(
                    "data_service.SyncAccountStage1TradableRequest",
                    player_id=pid,
                    desired_char_total=desired,
                )
                if sign:
                    sign_service_call(path, req, caller, now_ms, secrets[caller])
                if tamper:
                    req.desired_char_total = desired + 1
                raw = await client.call(path, req.SerializeToString(deterministic=True))
                return protocol.parse("data_service.SyncAccountStage1TradableResponse", raw)

            # 1) 鉴权与参数校验
            for kwargs, expected_code in (
                ({"sign": False}, grpc.StatusCode.PERMISSION_DENIED),
                ({"caller": "login"}, grpc.StatusCode.PERMISSION_DENIED),
                ({"tamper": True}, grpc.StatusCode.PERMISSION_DENIED),
            ):
                with pytest.raises(grpc.aio.AioRpcError) as exc_info:
                    await call_sync(1001, 5, **kwargs)
                assert exc_info.value.code() == expected_code

            for pid, desired in ((0, 1), (1001, 61)):
                with pytest.raises(grpc.aio.AioRpcError) as exc_info:
                    await call_sync(pid, desired)
                assert exc_info.value.code() == grpc.StatusCode.INVALID_ARGUMENT

            # 2) 不存在的角色返回 found=False
            missing = await call_sync(99999, 5)
            assert not missing.found
            assert missing.confirmed_char_total == 0
            assert missing.account_used_total == 0

            # 3) 同账号两角色共享终身 60 份硬上限，且删角不重置
            await store.read_account("acct-quota", True)
            for pid in (1001, 1002, 1003):
                await store.register_zone(pid, 1, 1_000_000)
                role = protocol.message(
                    "AccountSimplePlayer", player_id=pid, class_id=1, gender=1, zone_id=1, name=f"r{pid}"
                )
                await store.create_role("acct-quota", role)

            r1 = await call_sync(1001, 40)
            assert r1.found and r1.confirmed_char_total == 40 and r1.account_used_total == 40

            # 幂等重放与只查询 (desired=0) 不重加
            r1_replay = await call_sync(1001, 40)
            assert r1_replay.confirmed_char_total == 40 and r1_replay.account_used_total == 40
            r1_query = await call_sync(1001, 0)
            assert r1_query.confirmed_char_total == 40 and r1_query.account_used_total == 40

            # 角色 2 申请 35 份 -> 被截断到剩余 20 份，账号总额封顶 60
            r2 = await call_sync(1002, 35)
            assert r2.found and r2.confirmed_char_total == 20 and r2.account_used_total == 60

            # 删除角色 1 后：角色 1 返回 found=False；角色 3 申请仍为 0 / 60（删角不重置）
            await store.remove_roles("acct-quota", [(1001, 1)])
            r1_gone = await call_sync(1001, 45)
            assert not r1_gone.found
            r3 = await call_sync(1003, 10)
            assert r3.found and r3.confirmed_char_total == 0 and r3.account_used_total == 60

            # 4) 未实现配额接口的 store 必须返回 UNAVAILABLE
            bare_svc = DataService(protocol, BaseDataMemoryStore(protocol), secrets, clock_ms=lambda: now_ms)
            await bare_svc.start()
            stack.push_async_callback(bare_svc.close)
            b_server, b_port = await serve_grpc(protocol, "127.0.0.1:0", bare_svc.services(), pass_context=True)
            stack.push_async_callback(b_server.stop, 0)
            b_client = GrpcClient(f"127.0.0.1:{b_port}")
            stack.push_async_callback(b_client.close)
            req_b = protocol.message(
                "data_service.SyncAccountStage1TradableRequest", player_id=1002, desired_char_total=1
            )
            sign_service_call(path, req_b, "scene", now_ms, secrets["scene"])
            with pytest.raises(grpc.aio.AioRpcError) as exc_info:
                await b_client.call(path, req_b.SerializeToString(deterministic=True))
            assert exc_info.value.code() == grpc.StatusCode.UNAVAILABLE

    asyncio.run(scenario())


# ==================================================================================================
# 2. TradeAdmin.ResolveManualContract 的三个卖家信用动作：登记违约、撤销违约、补回误清的信用
# ==================================================================================================


def test_trade_admin_seller_credit_ops():
    async def scenario():
        protocol = Protocol()
        now_ms = 1_760_000_000_000
        manual_secret = b"trade-manual-admin-secret-0123456"
        path = "/trade.TradeAdmin/ResolveManualContract"
        store = MemoryTradeStore(protocol, clock_ms=lambda: now_ms)
        credits = SellerCreditService(store)
        engine = CommerceEngine(
            protocol, store, commerce_ids=None, op_ids=None, policy=TradePolicy(), credits=credits, clock_ms=lambda: now_ms
        )
        svc = TradeService(
            protocol,
            store,
            caller_verifier=None,
            coordinator_secret=b"trade-coordinator-secret-01234567",
            commerce=engine,
            credits=credits,
            manual_resolution_secret=manual_secret,
            manual_resolution_environment="staging",
            manual_resolution_allow_unapproved=False,
            clock_ms=lambda: now_ms,
        )
        assert "RecordSellerViolation" not in svc.services()["trade.TradeAdmin"]

        # 一张早已结案的寄售单（kind 3）与一张没有卖家的官方订单（kind 1）
        settled = protocol.message(
            "trade.TradeCommerceRecord", commerce_id=9001, request_key="k-9001", kind=3, status=11,
            seller_player_id=7010, buyer_player_id=7020, created_ms=now_ms - 9_000, updated_ms=now_ms - 5_000, version=4,
        )
        workflow = protocol.message("trade.TradeCommerceWorkflow", stage="done")
        workflow.seller_identity.account = "acct-7010"
        workflow.seller_identity.owner_revision = 1
        settled.workflow_proto = workflow.SerializeToString()
        official = protocol.message(
            "trade.TradeCommerceRecord", commerce_id=9002, request_key="k-9002", kind=1, status=11,
            buyer_player_id=7020, version=1,
        )

        async def seed(tx) -> None:
            for player_id in (7010, 7020):
                await tx.upsert_role_fence(
                    protocol.message(
                        "rolefence.RoleFenceState", player_id=player_id, account=f"acct-{player_id}",
                        owner_revision=1, version=1, home_zone=1,
                    ),
                    now_ms,
                )
            await tx.insert_commerce(settled)
            await tx.insert_commerce(official)

        await store.run_tx(seed)
        for ip, device in (("203.0.113.5", "phone-a"), ("192.0.2.99", "stranger-pc")):
            await credits.record_seller_environment(
                SellerEnvironmentEvent(7010, "acct-7010", 1, ip, device, observed_at_ms=now_ms)
            )
        assert (await store.get_credit_profile(7010)).env_reset_count == 1

        server, port = await serve_grpc(protocol, "127.0.0.1:0", svc.services(), pass_context=True)
        client = GrpcClient(f"127.0.0.1:{port}")
        async with AsyncExitStack() as stack:
            stack.push_async_callback(server.stop, 0)
            stack.push_async_callback(client.close)

            async def resolve(action: str = "", *, mode: int = 3, approval: str = "", **fields):
                req = protocol.message(
                    "trade.ResolveManualContractRequest",
                    **{
                        "commerce_id": 9001, "expect_version": 4, "action": action, "mode": mode,
                        "expect_target": "staging", "operator": "alice.w", "reason": "ticket-77", **fields,
                    },
                )
                if approval:
                    req.approval.approval_id = approval
                    req.approval.proposer = "alice.w"
                    req.approval.approver = "bob.k"
                    req.approval.approved_at_ms = now_ms
                sign_service_call(path, req, MANUAL_RESOLUTION_CALLER, now_ms, manual_secret)
                return protocol.parse(
                    "trade.ResolveManualContractResponse", await client.call(path, req.SerializeToString())
                )

            # SHOW：不收转人工之外的合同的动作照旧拒绝，三个信用动作给出试算；补回要带的清 0 次数在说明里
            shown = {row.action: row for row in (await resolve(mode=1)).actions}
            assert not shown["refund"].allowed and not shown["close-as-is"].allowed
            assert shown["seller-violation"].allowed and "violations=0->1" in shown["seller-violation"].detail
            assert not shown["seller-violation-revoke"].allowed
            assert shown["seller-credit-restore"].allowed
            assert "env_reset_count=1" in shown["seller-credit-restore"].detail

            # 没有批准记录不许执行；试算不写
            refused = await resolve("seller-violation")
            assert refused.verdict == 3 and refused.refusal == "dual_control_approval_required"
            assert (await resolve("seller-violation", mode=2)).verdict == 1
            assert (await store.get_credit_profile(7010)).violation_count == 0

            done = await resolve("seller-violation", approval="7001")
            assert done.verdict == 1 and not done.already_executed
            assert done.plan.party == "seller" and done.plan.from_player_id == 7010 and done.plan.version_before == 4
            assert "violations=0->1" in done.plan.credit_change and "credit_change=" in done.audit_line
            replay = await resolve("seller-violation", approval="7001", expect_version=3)
            assert replay.verdict == 1 and replay.already_executed and replay.plan.approval_id == "7001"
            assert (await resolve("seller-violation", approval="7002")).verdict == 3
            assert (await resolve("seller-violation-revoke", approval="7003", expect_version=3)).verdict == 4
            assert (await store.get_credit_profile(7010)).violation_count == 1

            # 补回：不带看过的清 0 次数拒绝，次数对不上是「版本已变」
            assert (await resolve("seller-credit-restore", approval="7004")).verdict == 3
            assert (await resolve("seller-credit-restore", approval="7004", linked_version=9)).verdict == 4
            assert (await resolve("seller-credit-restore", approval="7004", linked_version=1)).verdict == 1
            assert (await resolve("seller-violation-revoke", approval="7005")).verdict == 1
            profile = await store.get_credit_profile(7010)
            assert profile.violation_count == 0 and not profile.env_credit_cleared

            # 合同一个字段都没改：updated_ms 是评价窗口的起点
            after = await store.get_commerce(9001)
            assert (after.version, after.updated_ms) == (4, now_ms - 5_000)
            # 没有卖家的合同不收
            assert (await resolve("seller-violation", mode=2, commerce_id=9002, expect_version=1)).verdict == 3

    asyncio.run(scenario())


# ==================================================================================================
# 3. MatchInternal.StartGuildWarBattle (495) + MatchMode 9/10
# ==================================================================================================


class _FakeGatherRpc:
    """记录 PrepareBattle / CreateBattle 请求供断言的最小内存端点桩。"""

    def __init__(self, protocol: Protocol, battle_uuid: str) -> None:
        self.protocol = protocol
        self.battle_uuid = battle_uuid
        self.prepared_players: list[int] = []
        self.create_requests: list = []

    async def call(self, endpoint: str, path: str, data: bytes, *, timeout: float = 5.0) -> bytes:
        if path.endswith("/PrepareBattle"):
            req = self.protocol.parse("PrepareBattleRequest", data)
            self.prepared_players.append(int(req.player_id))
            resp = self.protocol.message("PrepareBattleResponse", table_fingerprint="fp-v1")
            resp.snapshot.player_id = int(req.player_id)
            resp.snapshot.player_name = f"hero-{int(req.player_id)}"
            resp.snapshot.level = 30
            resp.snapshot.table_fingerprint = "fp-v1"
            return resp.SerializeToString(deterministic=True)
        if path.endswith("/QueryBattleCreation"):
            resp = self.protocol.message(
                "QueryBattleCreationResponse", state=2,
                target_instance_id=self.battle_uuid,
                supported_outcome_protocol_version=1,
                rejects_new_battles=False,
            )
            return resp.SerializeToString(deterministic=True)
        if path.endswith("/CreateBattle"):
            req = self.protocol.parse("CreateBattleRequest", data)
            self.create_requests.append(req)
            resp = self.protocol.message(
                "CreateBattleResponse",
                adopted_outcome_protocol_version=1,
                room_count=len(self.create_requests),
            )
            return resp.SerializeToString(deterministic=True)
        return b""

    async def close(self) -> None:
        return None


def test_match_internal_start_guild_war_battle_pvp_and_siege():
    async def scenario():
        protocol = Protocol()
        now_ms = 1_760_000_000_000
        guild_secret = b"match-guild-internal-secret-01234"
        battle_uuid = "11111111-1111-1111-1111-111111111111"

        assert spectate_visibility_for(MODE_GUILD_WAR_PVP, True) == SPECTATE_VISIBILITY_PUBLIC
        assert spectate_visibility_for(MODE_GUILD_WAR_SIEGE, True) == SPECTATE_VISIBILITY_PUBLIC
        assert record_replay_for(MODE_GUILD_WAR_PVP) is True
        assert record_replay_for(MODE_GUILD_WAR_SIEGE) is False

        store = MemoryMatchStore(protocol, clock_ms=lambda: now_ms)
        cfg = MatchConfig(guild_secret=guild_secret, battle_deadline_sec=720)
        presence = MemoryPresenceProvider()
        for pid in (101, 102, 103, 104):
            presence.set_presence(
                PlayerPresence(
                    player_id=pid,
                    online=True,
                    in_battle=False,
                    zone_id=1,
                    scene_grpc_endpoint="fake://scene",
                    name=f"p{pid}",
                    level=30,
                )
            )
        nodes = StaticBattleNodeResolver(
            [
                BattleNodeEntry(
                    node_id=1,
                    node_uuid=battle_uuid,
                    grpc_endpoint="fake://battle",
                    physical_region=1,
                    admitting=True,
                )
            ]
        )
        rpc = _FakeGatherRpc(protocol, battle_uuid)
        gather = GatherPipeline(protocol, store, cfg, rpc, presence, nodes)
        spectate = SpectateManager(protocol, store, cfg, rpc, presence)
        svc = MatchGrpcService(
            protocol,
            store,
            cfg,
            gate_verifier=None,
            presence=presence,
            battle_nodes=nodes,
            gather=gather,
            spectate=spectate,
            inline_gather=True,
            clock_ms=lambda: now_ms,
        )

        async with AsyncExitStack() as stack:
            stack.push_async_callback(svc.close)
            server, port = await serve_grpc(protocol, "127.0.0.1:0", svc.services(), pass_context=True)
            stack.push_async_callback(server.stop, 0)
            client = GrpcClient(f"127.0.0.1:{port}")
            stack.push_async_callback(client.close)
            path = "/match.MatchInternal/StartGuildWarBattle"

            def make_req(mode: int, req_id: int, attackers: list[int], defenders: list[int], ai_ids: list[int] = ()):
                req = protocol.message(
                    "match.StartGuildWarBattleRequest",
                    battle_config_id=1,
                    match_mode=mode,
                    attacker_player_ids=attackers,
                    defender_player_ids=defenders,
                    request_id=req_id,
                )
                req.activity_context.kind = BATTLE_ACTIVITY_KIND_GUILD_WAR
                req.activity_context.guild_id = 5001
                req.activity_context.initiator_player_id = attackers[0]
                req.activity_context.guild_war.zone_id = 1
                req.activity_context.guild_war.attacker_guild_id = 5001
                req.activity_context.guild_war.defender_guild_id = 5002
                req.activity_context.guild_war.leyline_id = 1
                req.activity_context.guild_war.war_battle_kind = 1 if mode == MODE_GUILD_WAR_PVP else 2
                for aid in ai_ids:
                    snap = req.ai_defender_snapshots.add()
                    snap.player_id = aid
                    snap.player_name = f"guard-{aid}"
                    snap.level = 30
                    snap.team_index = 0  # 刻意传错，验证服务端强制覆盖为 team_index=1, ai_controlled=True
                    snap.ai_controlled = False
                sign_service_call(path, req, "guild", now_ms, guild_secret)
                return req

            # 1) 真人帮战直打（MODE_GUILD_WAR_PVP = 9）+ 幂等重放
            pvp_req = make_req(MODE_GUILD_WAR_PVP, 8801, [101], [102])
            r1 = protocol.parse(
                "match.StartGuildWarBattleResponse",
                await client.call(path, pvp_req.SerializeToString(deterministic=True)),
            )
            assert r1.reject == 0 and r1.battle_id > 0
            r1_dup = protocol.parse(
                "match.StartGuildWarBattleResponse",
                await client.call(path, pvp_req.SerializeToString(deterministic=True)),
            )
            assert r1_dup.reject == 0 and r1_dup.battle_id == r1.battle_id

            # 校验 CreateBattleRequest 冻结公开观战、开启回放与双侧站位
            assert len(rpc.create_requests) == 1
            c_pvp = rpc.create_requests[0]
            assert c_pvp.match_mode == MODE_GUILD_WAR_PVP
            assert c_pvp.spectate_visibility == SPECTATE_VISIBILITY_PUBLIC
            assert c_pvp.record_replay is True
            assert {int(p.player_id): int(p.team_index) for p in c_pvp.players} == {101: 0, 102: 1}

            # 2) 另一攻方 103 并发抢点已在战中的 102 -> 返回 MEMBER_IN_BATTLE + offender_battle_id 供一键观战
            r_busy = protocol.parse(
                "match.StartGuildWarBattleResponse",
                await client.call(path, make_req(MODE_GUILD_WAR_PVP, 8802, [103], [102]).SerializeToString(deterministic=True)),
            )
            assert r_busy.reject == 3
            assert r_busy.offender_player_id == 102
            assert r_busy.offender_battle_id == r1.battle_id

            # 3) 守旗踢馆（MODE_GUILD_WAR_SIEGE = 10）：不 Prepare 守旗快照主人，强制置 team_index=1 & ai_controlled=True
            rpc.prepared_players.clear()
            siege_req = make_req(MODE_GUILD_WAR_SIEGE, 8803, [104], [], ai_ids=[9001, 9002])
            r_siege = protocol.parse(
                "match.StartGuildWarBattleResponse",
                await client.call(path, siege_req.SerializeToString(deterministic=True)),
            )
            assert r_siege.reject == 0 and r_siege.battle_id > 0
            assert rpc.prepared_players == [104]  # 守旗快照拥有者 9001/9002 绝不被冻结或拉入 PrepareBattle
            c_siege = rpc.create_requests[-1]
            assert c_siege.match_mode == MODE_GUILD_WAR_SIEGE
            assert c_siege.spectate_visibility == SPECTATE_VISIBILITY_PUBLIC
            assert c_siege.record_replay is False
            ai_defs = [p for p in c_siege.players if int(p.player_id) in (9001, 9002)]
            assert len(ai_defs) == 2
            assert all(int(p.team_index) == 1 and bool(p.ai_controlled) for p in ai_defs)

    asyncio.run(scenario())


# ==================================================================================================
# 4. 全天帮战的两个真入口
# ==================================================================================================


def test_guild_war_calls_travel_over_signed_grpc():
    async def scenario():
        h = WarHarness()
        await h.guild("青云", 101)
        await h.guild("烈火", 201)
        signer = Ed25519PrivateKey.generate()
        service = GuildService(
            h.war.protocol,
            h.store,
            war=h.war,
            caller_verifier=CallerVerifier([signer.public_key()], allowed_callers=("gate",)),
            clock_ms=h.clock,
        )
        protocol = service.protocol

        async with AsyncExitStack() as stack:
            server, port = await serve_grpc(protocol, "127.0.0.1:0", service.services(), pass_context=True)
            stack.push_async_callback(server.stop, 0)
            client = GrpcClient(f"127.0.0.1:{port}")
            stack.push_async_callback(client.close)

            async def call(method: str, request_type: str, response_type: str, **fields):
                path = f"/guildpb.GuildService/{method}"
                caller = actor(101)
                details = protocol.message(
                    "SessionDetails",
                    session_id=1011,
                    gate_instance_id="gate-1",
                    session_incarnation=1,
                    player_id=caller.player_id,
                    authenticated_account=caller.account,
                    owner_revision=caller.owner_revision,
                )
                metadata = session_metadata(details.SerializeToString(deterministic=True), path, signer)
                request = protocol.message(request_type, **fields).SerializeToString(deterministic=True)
                return protocol.parse(response_type, await client.call(path, request, metadata=metadata))

            async def war_call(method: str, **fields):
                reply = await call(method, f"guildpb.{method}Request", f"guildpb.{method}Response", **fields)
                assert not reply.error_message.id, reply.error_message
                return reply

            overview = await war_call("GetGuildWarOverview")
            assert [leyline.leyline_id for leyline in overview.leylines] == [1, 2, 3]
            assert [stone.required_merit for stone in overview.milestones] == [200, 600, 1200, 2000]

            started = await war_call("StartGuildWarBattle", target_kind=TARGET_KIND_FIELD_PLAYER, target_player_id=201)
            assert not (await war_call("GetGuildWarBattleResult", battle_id=started.battle_id)).settled
            await service.handle_battle_result_event(h.result(started.battle_id))
            result = await war_call("GetGuildWarBattleResult", battle_id=started.battle_id)
            assert (result.settled, result.contribution_gain, result.silver_gain) == (True, 80, 3_000)

            # 警报只由服务端推，客户端不能直接调
            with pytest.raises(grpc.aio.AioRpcError) as refused:
                await call("NotifyGuildWarAlert", "guildpb.GuildWarAlertS2C", "Empty", kind=1)
            assert refused.value.code() == grpc.StatusCode.PERMISSION_DENIED

    asyncio.run(scenario())


async def _tcp_call(client, call_id: int, message_name: str, **fields):
    p = client.protocol
    message_id = p.message_ids[message_name]
    request = p.message(p.routes[message_id].request_type, **fields)
    return await client.rpc(message_id, call_id, request)


def test_guild_war_end_to_end_via_local_runtime_gate_tcp(tmp_path):
    """单进程整服：从 Gate 开战，真开出一局；战斗节点报上结果后帮会结算、银两进背包，人也放出来接着打。

    开战要先向匹配服问队伍，协议同步到 ReadPlayerTeams 之前这条会红。
    """

    async def scenario():
        async with Runtime(_settings(tmp_path), "local", dev_token=TOKEN) as runtime:
            async with (
                _enter(runtime, account="war-alpha") as (client_a, player_a),
                _enter(runtime, account="war-beta") as (client_b, player_b),
            ):
                battle, scene, call_ids = runtime.battle, runtime.scene, count(100)

                async def rpc(client, method: str, **fields):
                    reply = await _tcp_call(client, next(call_ids), f"GuildService{method}", **fields)
                    assert not reply.error_message.id, (method, reply.error_message)
                    return reply

                def silver(player_id: int) -> int:
                    data = scene.rows.assemble(scene.locations[player_id].players[player_id].snapshot)
                    return sum(data.currency.values[:1])

                for player_id in (player_a, player_b):  # 新号 1 级，先升过帮战的参战门槛
                    player = scene.locations[player_id].players[player_id]
                    data = scene.rows.assemble(player.snapshot)
                    data.level_component.level = 30
                    await scene.commit_player_data(player, data)

                await rpc(client_a, "CreateGuild", name="玄冥剑宗")
                await rpc(client_b, "CreateGuild", name="太虚仙盟")
                assert len((await rpc(client_a, "GetGuildWarOverview")).leylines) == 3
                garrison = await rpc(client_a, "RegisterGuildWarGarrison", action=1)
                assert [slot.player_id for slot in garrison.garrison_slots] == [player_a]
                await rpc(client_b, "SetGuildWarStance", set_open_challenge=True)
                (target,) = (await rpc(client_a, "InspectFieldWarTargets", player_ids=[player_b])).targets
                assert target.can_attack_now

                # 一键开战先找挂牌迎战的活人
                started = await rpc(client_a, "StartGuildWarBattle", target_kind=TARGET_KIND_QUICK_AUTO)
                assert started.war_battle_kind == BATTLE_KIND_PANEL_PVP
                silver_before = silver(player_a)
                battle._propose_outcome(battle.rooms[started.battle_id], BATTLE_OUTCOME_SIDE_A_WIN, battle.now_ms())
                async with asyncio.timeout(20):
                    while (
                        any(scene.battle.current(player_id) for player_id in (player_a, player_b))
                        or silver(player_a) == silver_before
                    ):
                        await asyncio.sleep(0.05)
                result = await rpc(client_a, "GetGuildWarBattleResult", battle_id=started.battle_id)
                assert (result.settled, result.contribution_gain, result.silver_gain) == (True, 80, 3_000)
                assert silver(player_a) == silver_before + 3_000

                # 新号没有银两：追杀令的扣款当场被场景拒掉，单子作废
                posted = await rpc(
                    client_b, "PostGuildWarBounty", target_player_id=player_a, tier=BOUNTY_TIER_NORMAL_SILVER
                )
                assert posted.bounty.status == BOUNTY_STATUS_ESCROW_FAILED
                # 上一局的占用已经放掉，马上能去踢旗
                siege = await rpc(
                    client_a, "StartGuildWarBattle", target_kind=TARGET_KIND_LEYLINE_GARRISON, leyline_id=1
                )
                assert siege.battle_id in battle.rooms

    asyncio.run(scenario())
