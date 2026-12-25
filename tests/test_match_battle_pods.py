"""K8s 里还有没有活着的 Pod 持有原战斗地址：真实 HTTPS 环回，证书由测试自签的集群 CA 签发。"""

import asyncio
import datetime as dt
import ipaddress
import re
import ssl
import tomllib
from pathlib import Path

import pytest
from aiohttp import web
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from xuanming.match.battle_pods import BattlePods, in_cluster

ROOT = Path(__file__).resolve().parents[1]


def _cluster_certs(directory):
    """集群 CA 与它签的服务端证书，写进 ``directory``；和不少现网集群一样不带 AKI 扩展。"""
    now = dt.datetime.now(dt.timezone.utc)
    ca_key, key = ec.generate_private_key(ec.SECP256R1()), ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test-cluster-ca")])

    def build(subject, public_key, extension):
        return (
            x509.CertificateBuilder().subject_name(subject).issuer_name(ca_name).public_key(public_key)
            .serial_number(x509.random_serial_number()).not_valid_before(now - dt.timedelta(days=1))
            .not_valid_after(now + dt.timedelta(days=1)).add_extension(extension, critical=False)
            .sign(ca_key, hashes.SHA256()).public_bytes(serialization.Encoding.PEM)
        )

    (directory / "ca.crt").write_bytes(build(ca_name, ca_key.public_key(), x509.BasicConstraints(ca=True, path_length=None)))
    (directory / "server.pem").write_bytes(build(
        x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "kube-apiserver")]), key.public_key(),
        x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]),
    ) + key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ))


def _pods(*phases, **metadata):
    return {"kind": "PodList", "metadata": metadata, "items": [{"status": {"phase": phase}} for phase in phases]}


def test_only_a_clear_answer_counts_as_gone(tmp_path):
    async def run():
        _cluster_certs(tmp_path)
        (tmp_path / "token").write_text("first\n")
        served, status, seen = _pods(), 200, []

        async def pods(request):
            seen.append((request.path, dict(request.query), request.headers["Authorization"]))
            return web.json_response(served, status=status)

        app = web.Application()
        app.router.add_get("/api/v1/namespaces/{namespace}/pods", pods)
        runner = web.AppRunner(app)
        await runner.setup()
        tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        tls.load_cert_chain(tmp_path / "server.pem")
        site = web.TCPSite(runner, "127.0.0.1", 0, ssl_context=tls)
        await site.start()
        lookup = BattlePods("arena", f"https://127.0.0.1:{site._server.sockets[0].getsockname()[1]}", tmp_path)
        try:
            assert await lookup.gone("10.1.2.3:8614")  # 没有 Pod 持有它
            assert seen == [("/api/v1/namespaces/arena/pods", {"fieldSelector": "status.podIP=10.1.2.3", "limit": "20"}, "Bearer first")]
            for phases, gone in ((("Failed", "Succeeded"), True), (("Failed", "Running"), False), (("Unknown",), False)):
                served = _pods(*phases)
                assert await lookup.gone("10.1.2.3:8614") is gone, phases
            (tmp_path / "token").write_text("rotated")
            await lookup.gone("[fd00::7]:8614")
            assert seen[-1][1]["fieldSelector"] == "status.podIP=fd00::7" and seen[-1][2] == "Bearer rotated"

            for served, status in ((_pods(**{"continue": "more"}), 200), ({"kind": "Status"}, 200), (_pods(), 403)):
                with pytest.raises(Exception):  # 没取完、不是 Pod 列表、没有权限：都不能当成没有
                    await lookup.gone("10.1.2.3:8614")
            served, status, asked = _pods(), 200, len(seen)
            with pytest.raises(ValueError):
                await lookup.gone("battle.xuanming.svc:8614")
            _cluster_certs(tmp_path)  # 换了一个集群的 CA：不认
            with pytest.raises(Exception):
                await lookup.gone("10.1.2.3:8614")
            assert len(seen) == asked
        finally:
            await runner.cleanup()

    asyncio.run(run())


def test_lookup_needs_both_the_cluster_and_the_namespace(monkeypatch):
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    assert in_cluster("xuanming") is None
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "fd00::1")
    monkeypatch.setenv("KUBERNETES_SERVICE_PORT", "443")
    assert in_cluster("") is None
    assert in_cluster("xuanming")._url == "https://[fd00::1]:443/api/v1/namespaces/xuanming/pods"


def test_sample_points_at_the_namespace_battle_runs_in():
    """命名空间写错会一直回「没有」，把好好的局作废。"""
    manifest = (ROOT / "deploy/k8s/services.yaml").read_text("utf-8")
    deployments = {
        re.search(r"^  name: (\S+)", doc, re.M).group(1): doc
        for doc in re.split(r"^---\s*$", manifest, flags=re.M) if "kind: Deployment" in doc
    }
    config = tomllib.loads((ROOT / "config/cluster.example.toml").read_text("utf-8"))["match_node"]
    assert f"\n  namespace: {config['battle_pod_namespace']}\n" in deployments["battle"]
    assert "\n      serviceAccountName: match\n" in deployments["match"]
    rbac = "match-battle-pod-reader-rbac.yaml"
    assert rbac in (ROOT / "deploy/k8s/kustomization.yaml").read_text("utf-8")
    assert (ROOT / "deploy/k8s" / rbac).read_text("utf-8").count(f"namespace: {config['battle_pod_namespace']}\n") == 4
