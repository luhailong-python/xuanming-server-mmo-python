"""PvE 异步 LLM 慢脑战术导演（纯标准库 asyncio 非阻塞实现，零额外线程、零第三方依赖）。

与 C++ `cpp/nodes/battle/logic/pve_llm_director.{h,cpp}` 及 Java `PveLlmDirector.java` 保持同口径：
1. 默认关闭（`MMORPG_PVE_LLM_ENABLED=0`），开启时兼容任意 OpenAI-compatible 端点（本地 Ollama 或云端免费额度）。
2. 仅输出硬限幅权重补丁、宏观姿态与清洗后的短喊话，不碰战斗主 RNG，不阻塞回合推进。
3. 支持并发上限信号量、连续故障/429 熔断器与半开单探恢复、停机 `stop()` 安全取消（零幽灵回调）。
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import ssl
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Protocol
from urllib.parse import urlsplit

from .battle_dropin_effects import (
    MAX_DIRECTOR_CALLOUT_BYTES,
    MAX_DIRECTOR_TTL_ROUNDS,
    MAX_DIRECTOR_WEIGHT_DELTA,
    MonsterAiDirectorDirective,
    MonsterAiStance,
    MonsterAiTacticalSummary,
    boss_phase_name,
    monster_ai_archetype_name,
    monster_ai_stance_name,
    parse_monster_ai_stance,
    sanitize_and_clamp_directive,
)

_LOG = logging.getLogger(__name__)
_MAX_RESPONSE_BYTES = 256 * 1024
_SYSTEM_PROMPT = (
    "You are a turn-based RPG boss tactician. Reply with ONLY one compact JSON object: "
    '{"stance":"none|hunt_healer|burst_low_hp|disrupt_carry|fortify|pressure_all",'
    '"preferred_target_id":0,"ttl_rounds":2,'
    '"weight_patch":{"focus_low_hp":0,"focus_healer":0,"focus_threat":0,"skill_bias":0,"defend_bias":0},'
    '"callout":"short in-character battle shout"}. '
    "Keep every weight_patch value in [-4000,4000] and ttl_rounds in [1,5]."
)


def _clamp_int(val: int, lo: int, hi: int) -> int:
    return lo if val < lo else (hi if val > hi else val)


def _parse_bool_env(raw: str | None) -> bool:
    if not raw:
        return False
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _parse_int_env(raw: str | None, default: int, lo: int, hi: int) -> int:
    if not raw:
        return default
    try:
        return _clamp_int(int(raw.strip()), lo, hi)
    except ValueError:
        return default


@dataclass(frozen=True, slots=True)
class ParsedEndpointUrl:
    scheme: str
    host: str
    port: int
    path: str

    @property
    def use_tls(self) -> bool:
        return self.scheme == "https"


def parse_openai_endpoint_url(url: str | None) -> ParsedEndpointUrl | None:
    """校验 OpenAI-compatible 端点 URL（仅允许 http/https，禁止 userinfo 与空白/控制字符）。"""
    if not url:
        return None
    if any(ord(ch) <= 0x20 or ord(ch) == 0x7F for ch in url):
        return None
    try:
        parts = urlsplit(url)
    except ValueError:
        return None
    scheme = parts.scheme.lower()
    if scheme not in ("http", "https"):
        return None
    if parts.username is not None or parts.password is not None:
        return None
    host = parts.hostname
    if not host:
        return None
    try:
        port = parts.port or (443 if scheme == "https" else 80)
    except ValueError:
        return None
    if not 1 <= port <= 65535:
        return None
    path = parts.path or "/v1/chat/completions"
    if parts.query:
        path = f"{path}?{parts.query}"
    return ParsedEndpointUrl(scheme=scheme, host=host, port=port, path=path)


@dataclass(frozen=True, slots=True)
class PveLlmConfig:
    enabled: bool = False
    endpoint_url: str = ""
    api_key: str = ""
    model: str = "qwen2.5:3b"
    timeout_ms: int = 2500
    interval_rounds: int = 3
    max_inflight: int = 8
    failure_threshold: int = 5
    cooldown_ms: int = 30_000

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> PveLlmConfig:
        src = os.environ if env is None else env
        enabled = _parse_bool_env(src.get("MMORPG_PVE_LLM_ENABLED"))
        endpoint_url = (src.get("MMORPG_PVE_LLM_BASE_URL") or "").strip()
        api_key = (src.get("MMORPG_PVE_LLM_API_KEY") or "").strip()
        model = (src.get("MMORPG_PVE_LLM_MODEL") or "qwen2.5:3b").strip() or "qwen2.5:3b"
        timeout_ms = _parse_int_env(src.get("MMORPG_PVE_LLM_TIMEOUT_MS"), 2500, 300, 10_000)
        interval_rounds = _parse_int_env(src.get("MMORPG_PVE_LLM_INTERVAL_ROUNDS"), 3, 1, 10)
        max_inflight = _parse_int_env(src.get("MMORPG_PVE_LLM_MAX_INFLIGHT"), 8, 1, 64)
        failure_threshold = _parse_int_env(src.get("MMORPG_PVE_LLM_CIRCUIT_FAILURES"), 5, 1, 50)
        cooldown_ms = _parse_int_env(src.get("MMORPG_PVE_LLM_CIRCUIT_COOLDOWN_MS"), 30_000, 1000, 300_000)
        if enabled and parse_openai_endpoint_url(endpoint_url) is None:
            _LOG.warning("MMORPG_PVE_LLM_ENABLED is set but MMORPG_PVE_LLM_BASE_URL is invalid; disabling director")
            enabled = False
        return cls(
            enabled=enabled,
            endpoint_url=endpoint_url,
            api_key=api_key,
            model=model,
            timeout_ms=timeout_ms,
            interval_rounds=interval_rounds,
            max_inflight=max_inflight,
            failure_threshold=failure_threshold,
            cooldown_ms=cooldown_ms,
        )


@dataclass(frozen=True, slots=True)
class HttpRequestSpec:
    endpoint: ParsedEndpointUrl
    body_json: str
    api_key: str
    timeout_ms: int


@dataclass(frozen=True, slots=True)
class HttpResult:
    ok: bool
    timed_out: bool
    status_code: int
    body: str
    error: str = ""


class SlowBrainTransport(Protocol):
    """慢脑 HTTP 传输策略接口（支持单测注入假传输，生产默认走纯 asyncio Socket/TLS）。"""

    async def send(self, request: HttpRequestSpec) -> HttpResult: ...

    def cancel_all(self) -> None: ...


def _decode_chunked_body(raw: bytes) -> bytes:
    out = bytearray()
    pos = 0
    total = len(raw)
    while pos < total:
        line_end = raw.find(b"\r\n", pos)
        if line_end < 0:
            break
        size_token = raw[pos:line_end].split(b";", 1)[0].strip()
        try:
            chunk_len = int(size_token, 16)
        except ValueError:
            break
        pos = line_end + 2
        if chunk_len <= 0:
            break
        out.extend(raw[pos:pos + chunk_len])
        pos += chunk_len + 2
        if len(out) > _MAX_RESPONSE_BYTES:
            return bytes(out[:_MAX_RESPONSE_BYTES])
    return bytes(out)


class AsyncioHttpSlowBrainTransport:
    """基于 Python 标准库 `asyncio.open_connection` 的零线程 HTTP/HTTPS 传输实现。"""

    def __init__(self) -> None:
        self._writers: set[asyncio.StreamWriter] = set()

    def cancel_all(self) -> None:
        for writer in tuple(self._writers):
            try:
                writer.close()
            except Exception:
                pass
        self._writers.clear()

    async def send(self, request: HttpRequestSpec) -> HttpResult:
        timeout_sec = max(0.05, request.timeout_ms / 1000.0)
        try:
            return await asyncio.wait_for(self._exchange(request), timeout=timeout_sec)
        except asyncio.TimeoutError:
            return HttpResult(ok=False, timed_out=True, status_code=0, body="", error="timeout")
        except asyncio.CancelledError:
            return HttpResult(ok=False, timed_out=False, status_code=0, body="", error="cancelled")
        except Exception as exc:
            return HttpResult(ok=False, timed_out=False, status_code=0, body="", error=str(exc))

    async def _exchange(self, request: HttpRequestSpec) -> HttpResult:
        ep = request.endpoint
        ssl_ctx = ssl.create_default_context() if ep.use_tls else None
        reader, writer = await asyncio.open_connection(
            ep.host,
            ep.port,
            ssl=ssl_ctx,
            server_hostname=ep.host if ep.use_tls else None,
        )
        self._writers.add(writer)
        try:
            body_bytes = request.body_json.encode("utf-8")
            host_header = ep.host if (ep.port == (443 if ep.use_tls else 80)) else f"{ep.host}:{ep.port}"
            headers = [
                f"POST {ep.path} HTTP/1.1",
                f"Host: {host_header}",
                "Content-Type: application/json",
                "Accept: application/json",
                f"Content-Length: {len(body_bytes)}",
                "Connection: close",
            ]
            if request.api_key:
                headers.append(f"Authorization: Bearer {request.api_key}")
            wire_req = ("\r\n".join(headers) + "\r\n\r\n").encode("ascii") + body_bytes
            writer.write(wire_req)
            await writer.drain()

            raw = bytearray()
            while len(raw) < _MAX_RESPONSE_BYTES:
                chunk = await reader.read(8192)
                if not chunk:
                    break
                raw.extend(chunk)
        finally:
            self._writers.discard(writer)
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

        sep = raw.find(b"\r\n\r\n")
        if sep < 0:
            return HttpResult(ok=False, timed_out=False, status_code=0, body="", error="malformed_http_response")
        head_lines = bytes(raw[:sep]).decode("iso-8859-1", errors="replace").split("\r\n")
        if not head_lines:
            return HttpResult(ok=False, timed_out=False, status_code=0, body="", error="empty_status_line")
        status_parts = head_lines[0].split(" ", 2)
        if len(status_parts) < 2:
            return HttpResult(ok=False, timed_out=False, status_code=0, body="", error="invalid_status_line")
        try:
            status_code = int(status_parts[1])
        except ValueError:
            return HttpResult(ok=False, timed_out=False, status_code=0, body="", error="invalid_status_code")

        headers_map: dict[str, str] = {}
        for line in head_lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                headers_map[k.strip().lower()] = v.strip()

        body_raw = bytes(raw[sep + 4:])
        if "chunked" in headers_map.get("transfer-encoding", "").lower():
            body_raw = _decode_chunked_body(body_raw)
        elif "content-length" in headers_map:
            try:
                expected_len = max(0, int(headers_map["content-length"]))
                body_raw = body_raw[:expected_len]
            except ValueError:
                pass

        return HttpResult(
            ok=True,
            timed_out=False,
            status_code=status_code,
            body=body_raw.decode("utf-8", errors="replace"),
            error="",
        )


def build_openai_chat_request_json(config: PveLlmConfig, summary: MonsterAiTacticalSummary) -> str:
    """将脱敏战术摘要编码为 OpenAI `/v1/chat/completions` JSON 请求体。"""
    tactical_payload = {
        "battle_id": summary.battle_id,
        "round": summary.round_index,
        "boss_table_id": summary.boss_table_id,
        "boss_phase": boss_phase_name(summary.boss_phase),
        "boss_hp_permyriad": summary.boss_hp_permyriad,
        "boss_archetype": monster_ai_archetype_name(summary.boss_archetype),
        "alive_monsters": summary.alive_monster_count,
        "alive_enemies": summary.alive_enemy_count,
        "active_stance": monster_ai_stance_name(summary.active_stance),
        "boss_skill_ids": list(summary.boss_skill_ids),
        "enemies": [
            {
                "actor_id": e.actor_id,
                "is_player": e.is_player,
                "hp_permyriad": e.hp_permyriad,
                "controlled": e.controlled,
                "defend_streak": e.defend_streak,
                "healer_score": e.healer_score,
                "damage_score": e.damage_score,
            }
            for e in summary.enemies
        ],
    }
    body = {
        "model": config.model,
        "temperature": 0.3,
        "max_tokens": 220,
        "messages": [
            {"role": "system", "content": _SYSTEM_PROMPT},
            {"role": "user", "content": json.dumps(tactical_payload, ensure_ascii=False, separators=(",", ":"))},
        ],
    }
    return json.dumps(body, ensure_ascii=False, separators=(",", ":"))


def _strip_json_markdown_fence(text: str) -> str:
    s = text.strip()
    if s.startswith("```"):
        first_nl = s.find("\n")
        if first_nl >= 0:
            s = s[first_nl + 1:]
        else:
            s = s[3:]
        if s.rstrip().endswith("```"):
            s = s.rstrip()[:-3]
        s = s.strip()
    start = s.find("{")
    end = s.rfind("}")
    if 0 <= start <= end:
        return s[start:end + 1]
    return s


def _safe_int(value: object, default: int = 0) -> int:
    if isinstance(value, bool):
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            return default
    return default


def parse_openai_director_response(
    response_body: str,
    issued_round: int,
    expected_phase: int,
) -> MonsterAiDirectorDirective | None:
    """解析 OpenAI 风格响应体，剥离 Markdown 围栏并按硬上限夹紧权重与喊话。"""
    if not response_body:
        return None
    try:
        envelope = json.loads(response_body)
    except (ValueError, TypeError):
        return None
    if not isinstance(envelope, dict):
        return None
    choices = envelope.get("choices")
    if not isinstance(choices, list) or not choices:
        return None
    first = choices[0]
    if not isinstance(first, dict):
        return None
    message = first.get("message")
    if not isinstance(message, dict):
        return None
    content = message.get("content")
    if not isinstance(content, str) or not content.strip():
        return None

    inner_text = _strip_json_markdown_fence(content)
    try:
        inner = json.loads(inner_text)
    except (ValueError, TypeError):
        return None
    if not isinstance(inner, dict):
        return None

    stance_val = MonsterAiStance.NONE
    if isinstance(inner.get("stance"), str):
        parsed_stance = parse_monster_ai_stance(inner["stance"])
        if parsed_stance is not None:
            stance_val = parsed_stance

    preferred_target_id = max(0, _safe_int(inner.get("preferred_target_id"), 0))
    ttl_rounds = _safe_int(inner.get("ttl_rounds"), 2)
    patch = inner.get("weight_patch") if isinstance(inner.get("weight_patch"), dict) else {}
    callout = inner.get("callout") if isinstance(inner.get("callout"), str) else ""

    raw_directive = MonsterAiDirectorDirective(
        issued_round=issued_round,
        expected_phase=expected_phase,
        ttl_rounds=ttl_rounds,
        stance=stance_val,
        preferred_target_id=preferred_target_id,
        focus_low_hp_delta=_safe_int(patch.get("focus_low_hp"), 0),
        focus_healer_delta=_safe_int(patch.get("focus_healer"), 0),
        focus_threat_delta=_safe_int(patch.get("focus_threat"), 0),
        skill_bias_delta=_safe_int(patch.get("skill_bias"), 0),
        defend_bias_delta=_safe_int(patch.get("defend_bias"), 0),
        callout=callout,
    )
    return sanitize_and_clamp_directive(raw_directive)


@dataclass(frozen=True, slots=True)
class PveLlmMetricsSnapshot:
    applied: int = 0
    stale: int = 0
    timeout: int = 0
    rate_limited: int = 0
    transport_error: int = 0
    parse_error: int = 0
    circuit_open_rejected: int = 0
    concurrency_full_rejected: int = 0
    inflight: int = 0
    circuit_open: bool = False


class PveLlmDirector:
    """PvE 异步慢脑导演调度器（单事件循环非阻塞，支持熔断、并发上限与停机安全取消）。"""

    def __init__(
        self,
        config: PveLlmConfig,
        *,
        transport: SlowBrainTransport | None = None,
        now_ms: Callable[[], int] | None = None,
    ) -> None:
        self.config = config
        self._endpoint = parse_openai_endpoint_url(config.endpoint_url) if config.enabled else None
        self._transport: SlowBrainTransport = transport or AsyncioHttpSlowBrainTransport()
        self._now_ms: Callable[[], int] = now_ms or (lambda: time.monotonic_ns() // 1_000_000)

        self._stopped: bool = False
        self._inflight: int = 0
        self._consecutive_failures: int = 0
        self._circuit_open_until_ms: int = 0
        self._half_open_probe_inflight: bool = False
        self._tasks: set[asyncio.Task[None]] = set()

        self._applied: int = 0
        self._stale: int = 0
        self._timeout: int = 0
        self._rate_limited: int = 0
        self._transport_error: int = 0
        self._parse_error: int = 0
        self._circuit_open_rejected: int = 0
        self._concurrency_full_rejected: int = 0

    @property
    def enabled(self) -> bool:
        return self.config.enabled and self._endpoint is not None and not self._stopped

    def should_trigger_on_round(self, round_index: int) -> bool:
        if not self.enabled or round_index <= 0:
            return False
        interval = max(1, self.config.interval_rounds)
        return round_index == 1 or ((round_index - 1) % interval == 0)

    def _is_circuit_open(self, now: int) -> bool:
        return self._circuit_open_until_ms > now

    def metrics_snapshot(self) -> PveLlmMetricsSnapshot:
        return PveLlmMetricsSnapshot(
            applied=self._applied,
            stale=self._stale,
            timeout=self._timeout,
            rate_limited=self._rate_limited,
            transport_error=self._transport_error,
            parse_error=self._parse_error,
            circuit_open_rejected=self._circuit_open_rejected,
            concurrency_full_rejected=self._concurrency_full_rejected,
            inflight=self._inflight,
            circuit_open=self._is_circuit_open(self._now_ms()),
        )

    def collect_metrics_lines(self) -> list[str]:
        m = self.metrics_snapshot()
        return [
            "# HELP battle_pve_llm_requests_total Async PvE LLM slow-brain director request outcomes.",
            "# TYPE battle_pve_llm_requests_total counter",
            f'battle_pve_llm_requests_total{{result="applied"}} {m.applied}',
            f'battle_pve_llm_requests_total{{result="stale"}} {m.stale}',
            f'battle_pve_llm_requests_total{{result="timeout"}} {m.timeout}',
            f'battle_pve_llm_requests_total{{result="rate_limited"}} {m.rate_limited}',
            f'battle_pve_llm_requests_total{{result="transport_error"}} {m.transport_error}',
            f'battle_pve_llm_requests_total{{result="parse_error"}} {m.parse_error}',
            f'battle_pve_llm_requests_total{{result="circuit_open"}} {m.circuit_open_rejected}',
            f'battle_pve_llm_requests_total{{result="concurrency_full"}} {m.concurrency_full_rejected}',
            "# HELP battle_pve_llm_inflight Current in-flight async PvE LLM director requests.",
            "# TYPE battle_pve_llm_inflight gauge",
            f"battle_pve_llm_inflight {m.inflight}",
            "# HELP battle_pve_llm_circuit_open Whether the PvE LLM director circuit breaker is currently open (1=open, 0=closed).",
            "# TYPE battle_pve_llm_circuit_open gauge",
            f"battle_pve_llm_circuit_open {1 if m.circuit_open else 0}",
        ]

    def request_advice(
        self,
        summary: MonsterAiTacticalSummary,
        applier: Callable[[int, MonsterAiDirectorDirective], bool],
    ) -> bool:
        """非阻塞发起单次慢脑导演请求；若无运行中事件循环/已熔断/达并发上限则立即返回 False。"""
        if not self.enabled or self._endpoint is None:
            return False
        now = self._now_ms()
        is_half_open_probe = False
        if self._circuit_open_until_ms > 0:
            if now < self._circuit_open_until_ms:
                self._circuit_open_rejected += 1
                return False
            if self._half_open_probe_inflight:
                self._circuit_open_rejected += 1
                return False
            is_half_open_probe = True

        if self._inflight >= self.config.max_inflight:
            self._concurrency_full_rejected += 1
            return False

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return False

        req = HttpRequestSpec(
            endpoint=self._endpoint,
            body_json=build_openai_chat_request_json(self.config, summary),
            api_key=self.config.api_key,
            timeout_ms=self.config.timeout_ms,
        )
        self._inflight += 1
        if is_half_open_probe:
            self._half_open_probe_inflight = True

        task = loop.create_task(self._run_request(summary, req, applier, is_half_open_probe))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return True

    async def _run_request(
        self,
        summary: MonsterAiTacticalSummary,
        req: HttpRequestSpec,
        applier: Callable[[int, MonsterAiDirectorDirective], bool],
        is_half_open_probe: bool,
    ) -> None:
        try:
            result = await self._transport.send(req)
        except asyncio.CancelledError:
            result = HttpResult(ok=False, timed_out=False, status_code=0, body="", error="cancelled")
        except Exception as exc:
            result = HttpResult(ok=False, timed_out=False, status_code=0, body="", error=str(exc))
        finally:
            self._inflight = max(0, self._inflight - 1)
            if is_half_open_probe:
                self._half_open_probe_inflight = False

        if self._stopped:
            return

        if result.timed_out:
            self._timeout += 1
            self._record_failure()
            return
        if not result.ok:
            self._transport_error += 1
            self._record_failure()
            return
        if result.status_code == 429:
            self._rate_limited += 1
            self._record_failure()
            return
        if not (200 <= result.status_code < 300):
            self._transport_error += 1
            self._record_failure()
            return

        directive = parse_openai_director_response(
            result.body,
            issued_round=summary.round_index,
            expected_phase=int(summary.boss_phase),
        )
        if directive is None:
            self._parse_error += 1
            self._record_failure()
            return

        # 响应本身合法即视为远端健康，清零连续故障与熔断态（即使战场已推进导致 stale 也不应误开熔断）
        self._consecutive_failures = 0
        self._circuit_open_until_ms = 0

        if applier(summary.battle_id, directive):
            self._applied += 1
        else:
            self._stale += 1

    def _record_failure(self) -> None:
        self._consecutive_failures += 1
        if self._consecutive_failures >= self.config.failure_threshold:
            self._circuit_open_until_ms = self._now_ms() + self.config.cooldown_ms

    def stop(self) -> None:
        """停机/析构前终止所有在途异步请求并封锁滞后回调。"""
        if self._stopped:
            return
        self._stopped = True
        self._transport.cancel_all()
        for task in tuple(self._tasks):
            task.cancel()
        self._tasks.clear()


__all__ = [
    "AsyncioHttpSlowBrainTransport",
    "HttpRequestSpec",
    "HttpResult",
    "ParsedEndpointUrl",
    "PveLlmConfig",
    "PveLlmDirector",
    "PveLlmMetricsSnapshot",
    "SlowBrainTransport",
    "build_openai_chat_request_json",
    "parse_openai_director_response",
    "parse_openai_endpoint_url",
]
