"""国家新闻出版署「网络游戏防沉迷实名认证系统」（对应 Go ``pkg/nppa``，《接口对接技术规范》V1.9）。

实名认证、认证结果查询、上下线上报的客户端与全服调用额度，以及登录域 Redis 里的防沉迷会话账本。
姓名和身份证号只出现在加密后的报文体里：本模块的错误文案只带系统回的错误码，不带请求内容。
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import os
import secrets
import time
from dataclasses import dataclass
from urllib.parse import urlencode

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from ..payment.channel_crypto import ChannelHttpClient
from ..payment.errors import ChannelError
from . import keys
from .anti_addiction import (
    AUTH_FAILED,
    AUTH_OK,
    AUTH_PENDING,
    InvalidIdentityError,
    NoRecordError,
    NppaAuthResult,
    SandboxNppaVerifier,
    birth_date,
)
from .config import is_production

logger = logging.getLogger(__name__)

# 官方地址。查询与上报是 http：报文体已经加密，照规范写。接口测试阶段由配置换成企业端给的测试地址。
CHECK_URL = "https://api.wlc.nppa.gov.cn/idcard/authentication/check"
QUERY_URL = "http://api2.wlc.nppa.gov.cn/idcard/authentication/query"
LOGINOUT_URL = "http://api2.wlc.nppa.gov.cn/behavior/collection/loginout"
REQUEST_TIMEOUT_S = 5
MAX_BATCH = 128

BEHAVIOR_LOGOUT = 0
BEHAVIOR_LOGIN = 1

# 每秒平均、允许一次连着多放几个。规范限流是认证 100、查询 300、上报 10 QPS，超出被封 1 分钟，而且按运营单位算；
# 只用到八成，任何 1 秒内的调用都留在额定值以下。
_QUOTAS = {"check": (80, 10), "query": (240, 20), "loginout": (8, 0)}

_CLAIM_VISIBILITY_MS = 15_000  # 领走的事件对别的副本不可见这么久：比一次上报的超时长
_SWEEP_BATCH = 200
_SWEEP_BACKFILL_S = 120  # 国家系统要求事件距上报不到 180 秒，回填 120 秒，留一分钟给发送
_REPORT_INTERVAL_S = 1.0
_REPORT_MAX_AGE_S = 150

# GCRA：键里存理论到达时刻（微秒），按 Redis 服务器的时钟算，各副本的时钟差不影响结论。
GCRA_SCRIPT = """
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
local interval = tonumber(ARGV[1])
local tat = tonumber(redis.call('GET', KEYS[1]) or '0')
if tat < now then
  tat = now
end
if tat - now > tonumber(ARGV[2]) then
  return 0
end
local later = tat + interval
redis.call('SET', KEYS[1], string.format('%.0f', later), 'PX', math.ceil((later - now) / 1000) + 1000)
return 1
"""

# 各段脚本共用的开头。lease_end：截止时刻（cap_ms，0 = 不限）还没到时租约封顶在截止时刻；已经过了就不封顶：
# 过了截止时刻还在续租的连接是 gate 没关掉的，它的登记要留着给 login 兜底，不能每次续租都当场到期。
_PRELUDE = """
local t = redis.call('TIME')
local now_s = tonumber(t[1])
local now_ms = now_s * 1000 + math.floor(tonumber(t[2]) / 1000)
local function num(n) return string.format('%.0f', n) end
local function emit(outbox, kind, ot, si, pi)
  redis.call('ZADD', outbox, num(now_ms), kind .. '|' .. num(ot) .. '|' .. si .. '|' .. pi)
end
local function lease_end(lease_ms, cap_ms)
  local e = now_ms + lease_ms
  if cap_ms > now_ms and cap_ms < e then e = cap_ms end
  return e
end
"""

# KEYS: 会话表、租约、待发事件。ARGV: 连接身份、si、pi、租约毫秒、截止毫秒。
BEGIN_SCRIPT = _PRELUDE + """
local old = redis.call('HGET', KEYS[1], ARGV[1])
if old then
  local si, pi = string.match(old, '^([^|]*)|([^|]*)|')
  if si ~= '' then emit(KEYS[3], 'out', now_s, si, pi) end
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2] .. '|' .. ARGV[3] .. '|' .. ARGV[5])
redis.call('ZADD', KEYS[2], num(lease_end(tonumber(ARGV[4]), tonumber(ARGV[5]))), ARGV[1])
if ARGV[2] ~= '' then emit(KEYS[3], 'in', now_s, ARGV[2], ARGV[3]) end
return 1
"""

# KEYS: 会话表、租约。ARGV: 连接身份、租约毫秒。返回截止毫秒（0 = 不限），没有登记返回 -1。
RENEW_SCRIPT = _PRELUDE + """
local v = redis.call('HGET', KEYS[1], ARGV[1])
if not v then return '-1' end
local cap = tonumber(string.match(v, '|([^|]*)$'))
redis.call('ZADD', KEYS[2], num(lease_end(tonumber(ARGV[2]), cap)), ARGV[1])
return num(cap)
"""

# KEYS: 会话表、租约、待发事件。ARGV: 连接身份。
END_SCRIPT = _PRELUDE + """
local v = redis.call('HGET', KEYS[1], ARGV[1])
if not v then return 0 end
redis.call('HDEL', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
local si, pi = string.match(v, '^([^|]*)|([^|]*)|')
if si ~= '' then emit(KEYS[3], 'out', now_s, si, pi) end
return 1
"""

# KEYS: 会话表、租约、待发事件、清扫记录。ARGV: 租约毫秒、一次至多几个、最多回填几秒。返回收尾了几条会话。
#
# 清扫停过（所有 login 副本都不在）超过租约的三分之一时先暂停一个租约那么久：那段时间 gate 的续租也送不进来，活着的
# 连接不能当成断了。租约正好在截止时刻到期的是未成年人玩到了点：照样补一条下线，但登记改成只带截止时刻、不再上报的
# 条目再续一个租约，连接若还活着，下一次续租照样拿到截止时刻，login 兜底踢线。
SWEEP_SCRIPT = _PRELUDE + """
local lease = tonumber(ARGV[1])
local last = tonumber(redis.call('HGET', KEYS[4], 'last') or '0')
redis.call('HSET', KEYS[4], 'last', num(now_ms))
if last > 0 and now_ms - last > lease / 3 then
  redis.call('HSET', KEYS[4], 'hold_until', num(now_ms + lease))
end
if now_ms < tonumber(redis.call('HGET', KEYS[4], 'hold_until') or '0') then
  return 0
end
local backfill = tonumber(ARGV[3])
local due = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', num(now_ms), 'WITHSCORES', 'LIMIT', 0, tonumber(ARGV[2]))
local ended = 0
for i = 1, #due, 2 do
  local conn, lease_ended = due[i], tonumber(due[i + 1])
  local v = redis.call('HGET', KEYS[1], conn)
  if not v then
    redis.call('ZREM', KEYS[2], conn)
  else
    local si, pi, cap = string.match(v, '^([^|]*)|([^|]*)|([^|]*)$')
    cap = tonumber(cap)
    if si ~= '' then
      local ot = math.floor(lease_ended / 1000)
      if ot > now_s then ot = now_s end
      if ot < now_s - backfill then ot = now_s - backfill end
      emit(KEYS[3], 'out', ot, si, pi)
    end
    if cap > 0 and lease_ended == cap then
      redis.call('HSET', KEYS[1], conn, '||' .. num(cap))
      redis.call('ZADD', KEYS[2], num(now_ms + lease), conn)
      ended = ended + 1
    else
      redis.call('HDEL', KEYS[1], conn)
      redis.call('ZREM', KEYS[2], conn)
      if si ~= '' or cap == 0 or lease_ended < cap then ended = ended + 1 end
    end
  end
end
return ended
"""

# KEYS: 待发事件。ARGV: 一次至多几条、领走后不可见的毫秒数。
CLAIM_SCRIPT = _PRELUDE + """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', num(now_ms), 'LIMIT', 0, tonumber(ARGV[1]))
for _, member in ipairs(due) do
  redis.call('ZADD', KEYS[1], num(now_ms + tonumber(ARGV[2])), member)
end
return due
"""


class NppaUnavailableError(Exception):
    """网络、非 2xx、应答不可解析、系统类错误码（签名、IP、限流、权限等）。服务端故障，玩家稍后重试。"""


@dataclass(frozen=True, slots=True)
class Behavior:
    """一条上下线记录。``si`` 是会话标识，一次上线配一次下线；``ot`` 是发生时刻（Unix 秒）。"""

    si: str
    bt: int
    ot: int
    pi: str


def _sign(secret_key: str, params: dict[str, str], body: str) -> str:
    """除 sign 之外的系统参数与 URL 参数按键名排序拼成「键值」串，接请求体原文，最前面加 secretKey，取 SHA-256。"""
    joined = "".join(name + params[name] for name in sorted(params))
    return hashlib.sha256((secret_key + joined + body).encode()).hexdigest()


class NppaClient:
    """国家系统的 HTTP 客户端。报文体用 secretKey 做 AES-128-GCM 后 Base64，请求头按规范签名。"""

    def __init__(self, app_id: str, biz_id: str, secret_key: str, *, check_url: str = CHECK_URL,
                 query_url: str = QUERY_URL, loginout_url: str = LOGINOUT_URL, clock=time.time) -> None:
        try:
            key = bytes.fromhex(secret_key)
        except ValueError:
            key = b""
        if len(key) != 16 or len(secret_key) != 32:
            raise ValueError("NPPA secretKey 必须是 32 位十六进制")
        if not app_id or not biz_id:
            raise ValueError("NPPA AppId 与 BizId 必填")
        self._app_id, self._biz_id, self._secret_key = app_id, biz_id, secret_key
        self._gcm = AESGCM(key)
        self._check_url, self._query_url, self._loginout_url = check_url, query_url, loginout_url
        self._clock = clock
        self._http = ChannelHttpClient(timeout_sec=REQUEST_TIMEOUT_S)

    async def close(self) -> None:
        await self._http.close()

    async def check(self, ai: str, name: str, id_number: str) -> NppaAuthResult:
        """提交一次实名认证。ai 每次提交都要新生成。"""
        return _auth_result(await self._post(self._check_url, {"ai": ai, "name": name, "idNum": id_number}))

    async def query(self, ai: str) -> NppaAuthResult:
        """查询认证中的结果。"""
        return _auth_result(await self._request("GET", self._query_url, query={"ai": ai}))

    async def loginout(self, batch: list[Behavior]) -> list[int]:
        """上报一批（1..MAX_BATCH 条）。整批失败抛错，可以重试；返回被系统拒收的条目序号，这些重发也不会被接受。"""
        if not 1 <= len(batch) <= MAX_BATCH:
            raise ValueError(f"nppa: batch size {len(batch)} out of range 1..{MAX_BATCH}")
        code, data = await self._post(self._loginout_url, {"collections": [
            {"no": no, "si": item.si, "bt": item.bt, "ot": item.ot, "ct": 0, "pi": item.pi}
            for no, item in enumerate(batch, 1)
        ]})
        if code == 0:
            return []
        if code != 3001:  # 3001 = 部分上报失败，逐条看结果
            raise NppaUnavailableError(f"errcode={code}")
        try:
            return [int(item["no"]) for item in data["results"] if int(item.get("errcode", 0)) != 0]
        except (KeyError, TypeError, ValueError, AttributeError) as error:
            raise NppaUnavailableError("partial failure without parsable results") from error

    async def _post(self, url: str, plain: dict):
        nonce = secrets.token_bytes(12)
        sealed = nonce + self._gcm.encrypt(nonce, json.dumps(plain, ensure_ascii=False).encode(), None)
        return await self._request("POST", url, body=json.dumps({"data": base64.b64encode(sealed).decode()}))

    async def _request(self, method: str, url: str, *, query: dict[str, str] | None = None, body: str = ""):
        params = {"appId": self._app_id, "bizId": self._biz_id, "timestamps": str(int(self._clock() * 1000))}
        headers = {**params, "sign": _sign(self._secret_key, {**params, **(query or {})}, body)}
        if body:
            headers["Content-Type"] = "application/json;charset=utf-8"
        try:
            response = await self._http.request(method, f"{url}?{urlencode(query)}" if query else url, headers=headers,
                                                body=body.encode() or None)
        except ChannelError:
            raise NppaUnavailableError("request failed") from None
        if not 200 <= response.status <= 299:
            raise NppaUnavailableError(f"http status {response.status}")
        try:
            reply = json.loads(response.body)
            return int(reply["errcode"]), reply.get("data")
        except (KeyError, TypeError, ValueError, AttributeError) as error:
            raise NppaUnavailableError("unparsable response") from error


def _auth_result(reply) -> NppaAuthResult:
    code, data = reply
    if code in (2001, 2005):
        raise InvalidIdentityError(f"errcode={code}")
    if code == 2003:  # 多半是已过 48 小时或结果已被取走
        raise NoRecordError(f"errcode={code}")
    if code != 0:
        raise NppaUnavailableError(f"errcode={code}")
    try:
        status, pi = int(data["result"]["status"]), str(data["result"].get("pi") or "")
    except (KeyError, TypeError, ValueError, AttributeError) as error:
        raise NppaUnavailableError("unparsable result") from error
    if status not in (AUTH_OK, AUTH_PENDING, AUTH_FAILED):
        raise NppaUnavailableError(f"unknown status {status}")
    if status == AUTH_OK and birth_date(pi) is None:
        raise NppaUnavailableError("malformed pi in a successful result")
    return NppaAuthResult(status=status, pi=pi if status == AUTH_OK else "")


def client_from_env(environ=None):
    """国家系统的接入凭据三项齐全就连真系统；一项都没配时，开发 / 测试模式用离线沙箱，生产拒启。

    离线沙箱放行任何格式合法的身份证号，等于没有实名，绝不能在生产上悄悄顶替。
    """
    env = os.environ if environ is None else environ
    names = ("LOGIN_NPPA_APP_ID", "LOGIN_NPPA_BIZ_ID", "LOGIN_NPPA_SECRET_KEY")
    values = [env.get(name, "").strip() for name in names]
    if not any(values) and not is_production(env):
        logger.warning("[anti-addiction] 没配国家系统凭据，实名用离线沙箱：任何格式合法的身份证号都会通过")
        return SandboxNppaVerifier()
    missing = [name for name, value in zip(names, values, strict=True) if not value]
    if missing:
        raise ValueError(f"实名核验缺少 {'、'.join(missing)}，拒绝启动；开发联调设 LOGIN_RUN_MODE=dev 可用离线沙箱")
    urls = {}
    for option, name in (("check_url", "LOGIN_NPPA_CHECK_URL"), ("query_url", "LOGIN_NPPA_QUERY_URL"),
                         ("loginout_url", "LOGIN_NPPA_LOGINOUT_URL")):
        url = env.get(name, "").strip()
        if url:
            if not url.startswith(("http://", "https://")):
                raise ValueError(f"{name} 必须是 http(s) 地址")
            urls[option] = url
    return NppaClient(*values, **urls)


class NppaQuota:
    """所有 login 副本共用的国家系统调用额度。取不到或读不了都按没有名额处理，不冒被封 1 分钟的险。"""

    def __init__(self, redis) -> None:
        self._redis = redis

    async def allow(self, api: str) -> bool:
        per_second, burst = _QUOTAS[api]
        interval = 1_000_000 // per_second
        return int(await self._redis.eval(GCRA_SCRIPT, 1, keys.nppa_quota_key(api), interval, interval * burst)) == 1


@dataclass(frozen=True, slots=True)
class ClaimedEvent:
    """领到的一条待发事件；``behavior`` 为 None 说明原样解不出来，只能删掉。"""

    shard: int
    member: bytes
    behavior: Behavior | None


def _parse_event(member: bytes) -> Behavior | None:
    parts = member.decode("utf-8", "replace").split("|")
    if len(parts) != 4 or not parts[2] or not parts[3]:
        return None
    bt = {"in": BEHAVIOR_LOGIN, "out": BEHAVIOR_LOGOUT}.get(parts[0])
    try:
        return None if bt is None else Behavior(si=parts[2], bt=bt, ot=int(parts[1]), pi=parts[3])
    except ValueError:
        return None


class SessionLedger:
    """防沉迷会话账本：要上报上下线的会话与未成年人的截止时刻，所有 login 副本共用。

    按连接身份分 16 片，每片四把键同一个槽，每个动作一段脚本。时刻一律取 Redis 服务器的时钟。它保证两件事：
    报过上线的会话一定会报下线；事件在发给国家系统之前不因为 login 退出而丢。
    """

    def __init__(self, redis, lease_ms: int) -> None:
        self._redis, self._lease_ms = redis, lease_ms
        self._claim_cursor = 0

    @staticmethod
    def _keys(conn: str) -> tuple[str, str, str]:
        return keys.nppa_ledger_keys(keys.nppa_shard(conn))[:3]

    async def begin(self, conn: str, si: str, pi: str, deadline_ms: int) -> None:
        """登记一条会话。要上报的给 si 与 pi；只有截止时刻的两者都给空串。同一连接上一次的会话先排下线。"""
        await self._redis.eval(BEGIN_SCRIPT, 3, *self._keys(conn), conn, si, pi, self._lease_ms, deadline_ms)

    async def renew(self, conn: str) -> int:
        """给还活着的连接顺延租约，返回截止毫秒（0 = 不限，或账本里没有这条连接）。"""
        return max(0, int(await self._redis.eval(RENEW_SCRIPT, 2, *self._keys(conn)[:2], conn, self._lease_ms)))

    async def end(self, conn: str) -> None:
        """收尾一条会话并排一条下线。没有登记时什么都不做，所以重放无害。"""
        await self._redis.eval(END_SCRIPT, 3, *self._keys(conn), conn)

    async def sweep(self) -> int:
        """逐片收尾租约到期的会话，要上报的补一条下线。一片失败不耽误别的片，最后再报错。"""
        total, failure = 0, None
        for shard in range(keys.NPPA_LEDGER_SHARDS):
            try:
                total += int(await self._redis.eval(SWEEP_SCRIPT, 4, *keys.nppa_ledger_keys(shard), self._lease_ms,
                                                    _SWEEP_BATCH, _SWEEP_BACKFILL_S))
            except Exception as error:
                failure = error
        if failure is not None:
            raise failure
        return total

    async def claim(self, limit: int) -> list[ClaimedEvent]:
        """轮询各片领走至多 limit 条到期的事件。领走的 15 秒内别的副本看不见。"""
        start, claimed, failure = self._claim_cursor, [], None
        self._claim_cursor = (start + 1) % keys.NPPA_LEDGER_SHARDS
        for step in range(keys.NPPA_LEDGER_SHARDS):
            if len(claimed) >= limit:
                break
            shard = (start + step) % keys.NPPA_LEDGER_SHARDS
            try:
                members = await self._redis.eval(CLAIM_SCRIPT, 1, keys.nppa_ledger_keys(shard)[2],
                                                 limit - len(claimed), _CLAIM_VISIBILITY_MS)
            except Exception as error:
                failure = error
                continue
            claimed += [ClaimedEvent(shard, bytes(member), _parse_event(bytes(member))) for member in members]
        if failure is not None and not claimed:
            raise failure
        return claimed

    async def ack(self, events: list[ClaimedEvent]) -> None:
        """删掉已经发给国家系统（或已经过期、解不出来）的事件。"""
        for shard in {event.shard for event in events}:
            await self._redis.zrem(keys.nppa_ledger_keys(shard)[2],
                                   *(event.member for event in events if event.shard == shard))

    async def release(self, events: list[ClaimedEvent]) -> None:
        """把领走却没发的放回去，马上可以再领。只改还在的，已经 ack 的不会被放回来。"""
        for shard in {event.shard for event in events}:
            await self._redis.zadd(keys.nppa_ledger_keys(shard)[2],
                                   {event.member: 0 for event in events if event.shard == shard}, xx=True)


class LoginoutReporter:
    """上下线上报循环，每个 login 副本一份。事件都在账本里，停机不用排空：没发完的由别的副本接着发。"""

    def __init__(self, client, ledger: SessionLedger, quota: NppaQuota, *, clock=time.time) -> None:
        self._client, self._ledger, self._quota, self._clock = client, ledger, quota, clock

    async def run(self) -> None:
        while True:
            await asyncio.sleep(_REPORT_INTERVAL_S)
            await self.tick()

    async def tick(self) -> None:
        try:
            swept = await self._ledger.sweep()
            if swept:
                logger.info("[nppa] filled in logouts for %d sessions whose lease ran out", swept)
        except Exception:
            logger.exception("[nppa] ledger sweep failed, retrying next tick")
        try:
            while await self._send_batch():
                pass
        except Exception:
            logger.exception("[nppa] loginout report failed, retrying next tick")

    async def _send_batch(self) -> bool:
        """领一批发一批；返回 True = 可能还有，接着领。"""
        claimed = await self._ledger.claim(MAX_BATCH)
        if not claimed:
            return False
        # 过期的报了也会被拒，删掉；时刻不早于现在的（本副本的钟比 Redis 慢）留着，领取到期后再发。
        now = int(self._clock())
        ready, dropped = [], []
        for event in claimed:
            if event.behavior is None or event.behavior.ot < now - _REPORT_MAX_AGE_S:
                dropped.append(event)
            elif event.behavior.ot < now:
                ready.append(event)
        if dropped:
            logger.error("[nppa] %d behaviors can no longer be reported (unreadable or older than %ds)",
                         len(dropped), _REPORT_MAX_AGE_S)
            await self._ledger.ack(dropped)
        if not ready:
            return bool(dropped)
        if not await self._quota.allow("loginout"):
            await self._ledger.release(ready)
            return False
        try:
            rejected = await self._client.loginout([event.behavior for event in ready])
        except NppaUnavailableError as error:
            # 不放回去：留到领取到期（15 秒）再发，国家系统故障时不会每拍都打过去。
            logger.error("[nppa] Loginout report failed, retried later batch=%d err=%s", len(ready), error)
            return False
        await self._ledger.ack(ready)
        if rejected:
            logger.error("[nppa] %d of %d behaviors rejected by the system numbers=%s", len(rejected), len(ready), rejected)
        return True
