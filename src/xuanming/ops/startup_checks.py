"""进程启动门槛：可打开文件数与本机时钟，开端口、连依赖之前各核一次，不合格就拒绝启动。

规则、开关和日志行与 C++ 节点、Go 服务、Java 服务同一套。运维说明在 C++ 仓 docs/ops/gate-kernel-tuning-runbook.md §3.1
（打开文件数）与 docs/ops/clock-sync-runbook.md（时钟）。
"""

from __future__ import annotations

import email.utils
import logging
import math
import os
import ssl
import time
from collections.abc import Mapping

from ..metrics import Gauge

try:
    import resource
except ImportError:  # 本机开发用的 Windows 没有这道限制
    resource = None

logger = logging.getLogger(__name__)

OPEN_FILE_MODE_ENV = "NODE_OPEN_FILE_LIMIT_MODE"
CLOCK_MODE_ENV = "MMORPG_CLOCK_CHECK_MODE"
NON_CLIENT_RESERVE = 4096  # 客户端连接之外的描述符：节点间连接、Redis / Kafka / etcd、日志，和被拒的连接关完之前仍占着的
MAX_CLOCK_OFFSET_SEC = 30
_SOFT_LIMIT_CEILING = 1_048_576  # 硬上限是「不限」或十亿级时只抬到这里
_CLUSTER_CA = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"

_REQUIRED = Gauge(
    "cpp_node_open_file_limit_required",
    "Open files this node needs at startup: client-facing connection cap plus the non-client reserve.")
_EXEMPTED = Gauge(
    "cpp_node_open_file_limit_exempted",
    "1 when the node started below its required open file limit because NODE_OPEN_FILE_LIMIT_MODE=warn; 0 otherwise.")


def raise_open_file_limit(role: str, client_connections: int | None = None, environ: Mapping[str, str] = os.environ) -> None:
    """把可打开文件数的软上限抬到硬上限。Go 运行时和 JVM 自己会抬，Python 不会，容器里常常只有 1024。

    ``client_connections`` 是节点的客户端连接上限，没有客户端口的场景写 0：抬完仍装不下「上限 + 余量」就拒绝启动。
    不拦的话连接上限形同虚设，描述符用完时最先坏的是 etcd 续约和 Redis 重连，节点运行到一半被摘掉。
    其余服务不写，只抬不判。
    """
    if resource is None:
        return
    before, hard = (math.inf if value == resource.RLIM_INFINITY else value
                    for value in resource.getrlimit(resource.RLIMIT_NOFILE))
    required = (client_connections or 0) + NON_CLIENT_RESERVE
    target = max(before, min(hard, max(_SOFT_LIMIT_CEILING, required)))
    soft, raised = before, "none"
    if target > before:
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (target, resource.RLIM_INFINITY if hard == math.inf else hard))
            soft, raised = target, "ok"
        except (OSError, ValueError) as error:
            raised = f"failed({error})"
    if client_connections is None:
        logger.info("[open_file_limit] role=%s soft_before=%s soft=%s hard=%s raise=%s", role, before, soft, hard, raised)
        return

    mode = environ.get(OPEN_FILE_MODE_ENV, "")
    if mode not in ("", "enforce", "warn"):
        logger.warning("[open_file_limit] WARN invalid %s=%r, falling back to enforce (accepted: enforce|warn)", OPEN_FILE_MODE_ENV, mode)
    enough = soft >= required
    state = (f"role={role} verdict={'ok' if enough else 'insufficient'} mode={'warn' if mode == 'warn' else 'enforce'} "
             f"required={required} client_cap={client_connections} reserve={NON_CLIENT_RESERVE} "
             f"soft_before={before} soft={soft} hard={hard} raise={raised}")
    logger.log(logging.INFO if enough else logging.WARNING, "[open_file_limit] %s", state)
    if not enough and mode != "warn":
        raise RuntimeError(
            f"open file limit: {state}; the soft limit cannot exceed the hard limit, which is set by the container runtime or "
            f"systemd (LimitNOFILE). Raise the hard limit, or lower the client connection cap, or set {OPEN_FILE_MODE_ENV}=warn "
            "as a temporary operator exemption")
    _REQUIRED.set(required)
    _EXEMPTED.set(int(not enough))
    if not enough:
        logger.warning(
            "[open_file_limit] WARN exemption active (%s=warn): role=%s; starting anyway. Once the descriptors run out, peer, Redis, "
            "Kafka and etcd reconnects fail too, so the node may be deregistered", OPEN_FILE_MODE_ENV, role)


async def check_clock(service: str, environ: Mapping[str, str] = os.environ) -> None:
    """本机时钟和 Kubernetes API server 差太多就拒绝启动：令牌过期、每日重置、活动开关都按墙钟算，错了也不报错。

    不在 Kubernetes 里没有参照，不核。参照读不到只告警：读不到不等于时钟错了，为此拒绝启动会把 API server 的一次抖动
    放大成重启的服务全都起不来。
    """
    host, port = environ.get("KUBERNETES_SERVICE_HOST", ""), environ.get("KUBERNETES_SERVICE_PORT", "")
    if not host or not port:
        return
    from aiohttp import ClientError

    try:
        offset = await clock_offset(f"https://{f'[{host}]' if ':' in host else host}:{port}/version",
                                    ssl.create_default_context(cafile=_CLUSTER_CA))
    except (OSError, ValueError, ClientError) as error:
        logger.warning("clock check skipped: cannot read the Kubernetes API server clock: %r", error)
        return
    judge_clock(service, offset, environ.get(CLOCK_MODE_ENV, ""))


async def clock_offset(url: str, tls: ssl.SSLContext | bool = True) -> float:
    """本机时钟减参照时钟，秒。

    参照是回应的 ``Date`` 头，不论状态码都带，也不要权限。它只到秒，取那一秒的中点；本机取请求前后的中点。
    """
    from aiohttp import ClientSession, ClientTimeout

    async with ClientSession(timeout=ClientTimeout(total=3)) as http:
        sent = time.time()
        async with http.get(url, ssl=tls) as response:
            received = time.time()
    reference = email.utils.parsedate_to_datetime(response.headers.get("Date", "")).timestamp()
    return (sent + received) / 2 - (reference + 0.5)


def judge_clock(service: str, offset: float, mode: str) -> None:
    measured = f"the local clock is {offset:+.3f}s off the Kubernetes API server clock"
    if abs(offset) <= MAX_CLOCK_OFFSET_SEC:
        logger.info("clock check passed: %s", measured)
        return
    reason = (f"{measured}, more than the {MAX_CLOCK_OFFSET_SEC}s allowed; fix the node clock (docs/ops/clock-sync-runbook.md), "
              f"or set {CLOCK_MODE_ENV}=warn to start anyway")
    if mode != "warn":
        raise RuntimeError(f"{service} refuses to start: {reason}")
    logger.warning("clock check failed but %s=warn: %s", CLOCK_MODE_ENV, reason)
