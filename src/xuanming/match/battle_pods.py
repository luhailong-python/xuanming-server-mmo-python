"""经 Kubernetes API 看原来那个战斗 Pod 还在不在（对照 Go ``internal/battlepods``）。

战斗服在 K8s 里登记的内部地址就是 POD_IP：它所在的命名空间里已经没有活着的 Pod 持有这个 IP，原进程就死了。Pod 对象要等
kubelet 确认容器都停了才消失，或停在 Succeeded / Failed。强删 Pod（``--force --grace-period=0``）和手工删 Node 对象例外：
对象先没了、进程可能还活着，它上面在打的局会被误作废，运维上不许这么做。
"""

from __future__ import annotations

import asyncio
import ipaddress
import logging
import os
import ssl
from pathlib import Path

logger = logging.getLogger(__name__)

SERVICE_ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
POD_PAGE = 20  # 同一个 IP 上通常只有一个 Pod，偶尔多一个已经停了的


class BattlePods:
    def __init__(self, namespace: str, api: str, credentials: Path = SERVICE_ACCOUNT) -> None:
        self._url = f"{api}/api/v1/namespaces/{namespace}/pods"
        self._credentials = credentials

    async def gone(self, endpoint: str) -> bool:
        """``endpoint``（ip:端口）的 IP 是不是已经没有活着的 Pod 持有。地址不是 IP、问不到、一页没取完都抛错，不算没有。"""
        from aiohttp import ClientSession  # 只有集群部署才装

        ip = ipaddress.ip_address(endpoint.rpartition(":")[0].strip("[]"))
        token, trust = await asyncio.to_thread(self._read_credentials)
        async with ClientSession(raise_for_status=True) as http, http.get(
            self._url, params={"fieldSelector": f"status.podIP={ip}", "limit": POD_PAGE}, ssl=trust,
            headers={"Authorization": f"Bearer {token}"},
        ) as response:
            pods = await response.json()
        if pods["kind"] != "PodList" or pods["metadata"].get("continue"):
            raise ValueError("unexpected or incomplete pod list")
        return all(pod["status"]["phase"] in ("Succeeded", "Failed") for pod in pods.get("items") or ())

    def _read_credentials(self) -> tuple[str, ssl.SSLContext]:
        """令牌会轮换，每次都重读；只信集群自己的 CA。"""
        trust = ssl.create_default_context(cafile=self._credentials / "ca.crt")
        trust.verify_flags &= ~ssl.VERIFY_X509_STRICT  # 集群自签的证书常缺 AKI 扩展，Python 3.13 起缺省的严格校验会拒收
        return (self._credentials / "token").read_text("ascii").strip(), trust


def in_cluster(namespace: str) -> BattlePods | None:
    """按 Pod 里的标准环境变量构造；不在 K8s 里、或没配战斗服所在的命名空间就不查。"""
    host, port = os.environ.get("KUBERNETES_SERVICE_HOST"), os.environ.get("KUBERNETES_SERVICE_PORT")
    if not host or not port:
        return None
    if not namespace:
        logger.error("battle_pod_namespace is empty inside Kubernetes: battles on a deleted battle pod wait for their deadline")
        return None
    return BattlePods(namespace, f"https://{f'[{host}]' if ':' in host else host}:{port}")
