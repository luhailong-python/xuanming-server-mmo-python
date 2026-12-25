"""scene_manager 选主：控制域 Redis 锁 + 「读得到本 zone 注册表」的参选资格。

对齐 Go ``shared/leader/leader.go`` 与 ``scene_manager/internal/logic/leader_candidacy.go``：

- ``LeaderElector`` 只保证「最终只有一个领导者」，不保证任一时刻只有一个：自我降级靠本地时钟，进程卡顿或 Redis
  主从切换丢了锁时，旧领导者在下一次心跳前仍以为自己在任。所以只凭 ``is_leader()`` 做的写必须本身幂等、带按对象的
  条件，或把 ``key`` 与 ``token()`` 带进写脚本里核对；
- ``LeaderCandidacy`` 管谁有资格参选：锁在 Redis 上，领导者的输入却来自 etcd。够不着 etcd、够得着 Redis 的副本照样续得上
  锁，它的注册表镜像停在失联那一刻，负载集跟着停住，而读得到 etcd 的副本当不上领导者。所以连续读不到本 zone 注册表的
  副本让位并停止竞选，读到了再参选。
"""

from __future__ import annotations

import asyncio
import logging
import secrets
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

from .metrics import SceneManagerMetrics

logger = logging.getLogger(__name__)

LUA_LEADER_RENEW = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
"""

LUA_LEADER_RELEASE = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""

LUA_LEADER_OWNED = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return 1
end
return 0
"""

# 没当选时两次竞选的间隔。与心跳间隔（TTL/3）分开：它只决定「锁空出来之后多久有人接任」。
DEFAULT_RETRY_PERIOD_SEC = 2.0
# 连续竞选失败多少次之后按「持续失败」告警。
ESCALATE_AFTER_FAILURES = 15
_RELEASE_TIMEOUT_SEC = 2.0

# 每个可参选的副本按这个间隔探一次本 zone 注册表；单次探测等满一个间隔还没回来就算没读到。
REGISTRY_PROBE_INTERVAL_SEC = DEFAULT_RETRY_PERIOD_SEC
# 连续这么久没读到就让位：盖得住 etcd 自己换主的几秒抖动，又小于再入屏障下限（20 秒），
# 视图对的副本赶得上在判死节点过屏障之前接任。
REGISTRY_UNREACHABLE_LIMIT_SEC = 10.0


@dataclass(slots=True)
class _LeaderTerm:
    """一次竞选写进锁键的值，与它的双时钟本地安全截止。"""

    token: str
    sent_mono: float
    sent_wall: float
    # 这个值可能还在锁里（含结局不明）：退出时必须按属主校验删掉。
    may_hold_lock: bool = True
    valid_until_mono: float = 0.0
    valid_until_wall: float = 0.0
    fenced: bool = False


class LeaderElector:
    """基于 Redis ``SET NX PX`` 的单领导者选举；锁值每次竞选新生成，续期与释放都带属主校验。"""

    def __init__(
        self,
        redis_client,
        key: str,
        *,
        ttl_sec: float = 30.0,
        retry_period_sec: float = DEFAULT_RETRY_PERIOD_SEC,
        elector_id: str = "unknown",
        on_state_change: Callable[[bool], None] | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        wall: Callable[[], float] = time.time,
    ) -> None:
        if ttl_sec <= 0 or retry_period_sec <= 0:
            raise ValueError("leader ttl_sec and retry_period_sec must be positive")
        self.redis = redis_client
        self.key = key
        self.ttl_sec = float(ttl_sec)
        self.elector_id = elector_id
        self._on_state_change = on_state_change
        self._monotonic = monotonic
        self._wall = wall
        self._heartbeat_sec = self.ttl_sec / 3
        self._campaign_sec = min(float(retry_period_sec), self._heartbeat_sec)
        # 单次 Redis 调用的上限；取消会打断在途读写，所以它就是一次续期的最坏耗时。
        self._call_timeout_sec = min(2.0, self.ttl_sec / 8)
        # 本地自栅栏窗口：小于 TTL、大于两个心跳间隔，既容忍一次续期抖动，又赶在服务端 key 过期之前停笔。
        self._hold_sec = self.ttl_sec - self._call_timeout_sec
        self._term: _LeaderTerm | None = None
        self._campaign_failures = 0  # 连续失败次数

    # ── 查询 ────────────────────────────────────────────────────────────────

    def is_leader(self) -> bool:
        """本副本此刻是否在任。自带单调钟 + 墙钟截止：长停顿或挂起越过窗口后立即为假，不等心跳先醒。"""
        return self._term is not None and not self._expired(self._term)

    def token(self) -> str:
        """本任期写进锁键的值；不在任时为空串。"""
        return self._term.token if self.is_leader() else ""

    # ── 生命周期 ────────────────────────────────────────────────────────────

    async def run(self) -> None:
        """一直参选，直到本任务被取消。取消就是停止参选：在任则让位，落在一次竞选途中也不会上任，都先按属主校验放锁再退出。"""
        while True:
            term = _LeaderTerm(
                token=f"{self.elector_id}:{secrets.token_hex(16)}",
                sent_mono=self._monotonic(),
                sent_wall=self._wall(),
            )
            try:
                won = await self._campaign(term)
                if won:
                    await self._serve(term)
            finally:
                # 赢了之后退任、结局不明（报错 / 在途被取消）都走这里：写进去却没人续期的锁会空占到 TTL，期间没有领导者。
                if term.may_hold_lock:
                    await self._release(term.token)
            if not won:
                await asyncio.sleep(self._campaign_sec)

    async def _campaign(self, term: _LeaderTerm) -> bool:
        try:
            async with asyncio.timeout(self._call_timeout_sec):
                won = bool(await self.redis.set(self.key, term.token, nx=True, px=int(self.ttl_sec * 1000)))
                if not won:
                    # 「已存在」不一定是别人在任：客户端重发了首发已写入、回包丢了的 SETNX 时，看到的正是自己的值。
                    won = await self._eval(LUA_LEADER_OWNED, term.token) == 1
        except Exception as exc:
            self._campaign_failures += 1
            persistently = "failing persistently (check redis connectivity/ACL)" if (
                self._campaign_failures >= ESCALATE_AFTER_FAILURES) else "failed"
            logger.error(
                "[leader] campaign setnx %s key=%s id=%s consecutive=%d err=%r",
                persistently, self.key, self.elector_id, self._campaign_failures, exc,
            )
            return False
        self._campaign_failures = 0
        term.may_hold_lock = won
        return won

    async def _serve(self, term: _LeaderTerm) -> None:
        if not self._extend(term, term.sent_mono, term.sent_wall):
            logger.error(
                "[leader] elected key=%s id=%s but initial campaign RTT exceeded local hold window; releasing before serving",
                self.key, self.elector_id,
            )
            return
        logger.info("[leader] elected key=%s id=%s ttl=%.1fs", self.key, self.elector_id, self.ttl_sec)
        self._term = term
        self._notify(True)
        try:
            reason = await self._heartbeat(term)
            logger.error("[leader] lost leadership key=%s id=%s: %s", self.key, self.elector_id, reason)
        finally:
            term.fenced = True
            self._term = None
            self._notify(False)

    async def _heartbeat(self, term: _LeaderTerm) -> str:
        """续期到失去领导权，返回原因。"""
        # 门槛 = 两个心跳间隔：第 1 个出错拍够不到、第 2 个必定降级，且赶在服务端 key 过期之前。
        # 不能等「续期读到 0」才认输：Redis 单边不可达时永远读不到 0，key 却照常过期、被别的副本抢走。
        fence_after = 2 * self._heartbeat_sec
        last_ok_mono, last_ok_wall = term.sent_mono, term.sent_wall
        next_beat = term.sent_mono + self._heartbeat_sec
        while True:
            await asyncio.sleep(max(0.0, next_beat - self._monotonic()))
            if self._expired(term):
                return "local dual-clock safety deadline expired, self-fencing"
            sent_mono, sent_wall = self._monotonic(), self._wall()
            try:
                async with asyncio.timeout(self._call_timeout_sec):
                    renewed = await self._eval(LUA_LEADER_RENEW, term.token, str(int(self.ttl_sec * 1000)))
            except Exception as exc:
                logger.error("[leader] heartbeat renew error key=%s: %r", self.key, exc)
                since = max(self._monotonic() - last_ok_mono, self._wall() - last_ok_wall)
                if since >= fence_after or self._expired(term):
                    return f"no successful renew for {since:.1f}s (ttl {self.ttl_sec:.1f}s), self-fencing: last err: {exc!r}"
                next_beat += self._heartbeat_sec
                continue
            if renewed != 1:
                term.may_hold_lock = False
                return "lock is no longer owned by this replica"
            if not self._extend(term, sent_mono, sent_wall):
                return "self-fenced during renew"
            last_ok_mono, last_ok_wall = sent_mono, sent_wall
            next_beat = sent_mono + self._heartbeat_sec

    # ── 内部 ────────────────────────────────────────────────────────────────

    async def _eval(self, script: str, *args: str) -> int:
        return int(await self.redis.eval(script, 1, self.key, *args))

    async def _release(self, token: str) -> None:
        try:
            async with asyncio.timeout(_RELEASE_TIMEOUT_SEC):
                await self._eval(LUA_LEADER_RELEASE, token)
        except Exception as exc:
            # 放不掉只会让接任者多等一个 TTL，不会出两个领导者。
            logger.error("[leader] release lock key=%s failed: %r", self.key, exc)

    def _expired(self, term: _LeaderTerm) -> bool:
        if term.fenced or self._monotonic() >= term.valid_until_mono or self._wall() >= term.valid_until_wall:
            term.fenced = True
        return term.fenced

    def _extend(self, term: _LeaderTerm, sent_mono: float, sent_wall: float) -> bool:
        """把截止推到「请求发出时刻 + 本地窗口」；往返本身已耗尽窗口时永久自栅栏。"""
        if term.fenced:
            return False
        term.valid_until_mono = sent_mono + self._hold_sec
        term.valid_until_wall = sent_wall + self._hold_sec
        return not self._expired(term)

    def _notify(self, leading: bool) -> None:
        if self._on_state_change is not None:
            self._on_state_change(leading)


@dataclass(slots=True)
class LeaderCandidacy:
    """按「读不读得到本 zone 的注册表」起、停本副本的参选。

    ``probe`` 做一次线性一致读，读不到就抛错；``elector.run`` 被取消时会放锁并返回，让位因此不用等锁过期。
    """

    elector: LeaderElector
    probe: Callable[[], Awaitable[object]]
    zone_id: int
    metrics: SceneManagerMetrics
    probe_interval_sec: float = REGISTRY_PROBE_INTERVAL_SEC
    unreachable_limit_sec: float = REGISTRY_UNREACHABLE_LIMIT_SEC
    monotonic: Callable[[], float] = time.monotonic
    _last_reachable_at: float | None = field(default=None, init=False)
    _campaign: asyncio.Task | None = field(default=None, init=False)
    _announced: bool = field(default=False, init=False)

    async def run(self) -> None:
        """先探一次，之后每个间隔探一次，直到本任务被取消；退出前先收回参选。"""
        try:
            while True:
                await self._round()
                await asyncio.sleep(self.probe_interval_sec)
        finally:
            await self._withdraw()

    async def _round(self) -> None:
        error: Exception | None = None
        try:
            async with asyncio.timeout(self.probe_interval_sec):
                await self.probe()
        except Exception as exc:
            error = exc
        now = self.monotonic()
        if error is None:
            self._last_reachable_at = now
        unreachable_sec = 0.0 if self._last_reachable_at is None else now - self._last_reachable_at
        reachable = self._last_reachable_at is not None and unreachable_sec <= self.unreachable_limit_sec

        if self._campaign is not None and self._campaign.done():
            # 选主循环不会自己结束，走到这里是它抛了意料之外的错；重新参选，不让本 zone 一直没有领导者。
            logger.error("[LeaderCandidacy] The election loop ended unexpectedly; restarting it: zone=%d",
                         self.zone_id, exc_info=self._campaign.exception())
            self._campaign = None
        if reachable and self._campaign is None:
            self._campaign = asyncio.create_task(self.elector.run(), name="scene-manager-leader-elector")
            self._announced = False
            self.metrics.set("leader_candidacy_suspended", 0)
            logger.info(
                "[LeaderCandidacy] Zone registry is readable from etcd; campaigning for leadership: zone=%d", self.zone_id,
            )
        elif not reachable and self._campaign is not None:
            await self._withdraw()
            self._announced = True
            self.metrics.set("leader_candidacy_suspended", 1)
            self.metrics.inc("leader_candidacy_withdrawals_total")
            logger.error(
                "[LeaderCandidacy] Zone registry has been unreadable from etcd for %.1fs (limit %.1fs); withdrew from the "
                "election (leadership released if held) until it is readable again: zone=%d last_err=%r",
                unreachable_sec, self.unreachable_limit_sec, self.zone_id, error,
            )
        elif not reachable and not self._announced:
            self._announced = True
            self.metrics.set("leader_candidacy_suspended", 1)
            logger.error(
                "[LeaderCandidacy] Zone registry is not readable from etcd yet; not campaigning for leadership until it is: "
                "zone=%d err=%r", self.zone_id, error,
            )

    async def _withdraw(self) -> None:
        """收回参选并等选主器放完锁；没在参选时什么都不做。"""
        campaign, self._campaign = self._campaign, None
        if campaign is not None:
            campaign.cancel()
            await asyncio.gather(campaign, return_exceptions=True)
