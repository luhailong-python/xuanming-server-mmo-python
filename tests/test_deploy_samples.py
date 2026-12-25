"""部署样例（compose、k8s、集群 TOML）与代码对得上：照样例起，每个服务都过得了自己的配置校验。"""

from __future__ import annotations

import asyncio
import hashlib
import importlib
import os
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from xuanming.data_service.config import SECRET_ENVS as DATA_SERVICE_CALLERS
from xuanming.grpc_runtime import gate_signing_key
from xuanming.data_service.audit_consumer import SNAPSHOT_GROUP, TRANSACTION_LOG_GROUP
from xuanming.guild.result_consumer import DEAD_LETTER_TOPIC
from xuanming.login.caller_auth import CallerVerifier
from xuanming.login.config import LoginConfig
from xuanming.login.nppa import client_from_env
from xuanming.ops.admin_cli import generate_identity_keypair
from xuanming.ops.kafka_topics import ensure_topics, replication_factor, topic_specs
from xuanming.ops.schemamigrate import KNOWN_SCHEMA_FILES, MigrationTarget, targets_from_config
from xuanming.portal import load_settings as load_portal
from xuanming.protocol import Protocol
from xuanming.settings import Settings

ROOT = Path(__file__).resolve().parents[1]
CLUSTER_TOML, PORTAL_TOML = ROOT / "config" / "cluster.example.toml", ROOT / "config" / "portal.example.toml"
SOURCES = "\n".join(p.read_text("utf-8-sig") for p in sorted((ROOT / "src" / "xuanming").rglob("*.py")))
KEYPAIR = generate_identity_keypair()

# 服务 -> 起服务时实际执行的配置加载。核心节点没有一个统一的配置类，列出它们启动时必读的密钥。
CONFIGS = {
    "data-service": "data_service.config:DataServiceConfig", "db": "db.config:DbConfig",
    "player-locator": "player_locator.config:PlayerLocatorConfig", "player-inbox": "player_inbox.config:PlayerInboxConfig",
    "router": "client_rpc_router.config:RouterConfig", "scene-manager": "scene_manager.config:SceneManagerConfig",
    "match": "match.config:MatchConfig", "content-guard": "content_guard.config:ContentGuardConfig",
    "chat": "chat.config:ChatConfig", "mail": "mail.config:MailConfig", "rank": "rank.config:RankConfig",
    "friend": "friend.config:FriendConfig", "payment": "payment.config:PaymentConfig", "trade": "trade.config:TradeConfig",
    "guild": "guild.config:GuildConfig", "mall-game": "mall_game.config:MallGameConfig",
    "gm-admin": "gm_admin.config:GmAdminConfig", "config-node": "config_node.node:ConfigNodeConfig",
}
NEEDS_PROTOCOL = {"player-inbox", "router"}
READ_OUTSIDE_CONFIG = {
    "scene-manager": {"MMORPG_ACCOUNT_DIRECTORY_SECRET_SCENE_MANAGER"},
    "scene": {"MMORPG_ACCOUNT_DIRECTORY_SECRET_SCENE", "MMORPG_PLAYER_STORE_SECRET_SCENE", "MMORPG_INTERNAL_AUTH_PUBLIC_KEYS",
              "MMORPG_BATTLE_TOKEN_SECRET"},
    "battle": {"MMORPG_BATTLE_TOKEN_SECRET", "MMORPG_MATCH_OUTCOME_SECRET_BATTLE"},
    "gate": {"MMORPG_GATE_TOKEN_SECRET"},
}


REQUIRED, OPTIONAL = object(), object()  # 样例里从外面注入的变量；其余是样例写死的值


def compose_env() -> dict[str, dict[str, object]]:
    env: dict[str, dict[str, object]] = {}
    service = None
    for line in (ROOT / "deploy" / "docker-compose.yml").read_text("utf-8").splitlines():
        if match := re.match(r"^  ([a-z0-9-]+):\s*$", line):
            service = env.setdefault(match.group(1), {})
        elif service is not None and (match := re.match(r"^      ([A-Z][A-Z0-9_]+): (.*)$", line)):
            name, value = match.groups()
            service[name] = OPTIONAL if value.endswith(":-}") else REQUIRED if value.startswith("${") else value.strip('"')
    return env


def k8s_env() -> dict[str, dict[str, object]]:
    env = {}
    for doc in re.split(r"^---\s*$", (ROOT / "deploy" / "k8s" / "services.yaml").read_text("utf-8"), flags=re.M):
        if "kind: Deployment" not in doc:
            continue
        values = {}
        for name, body in re.findall(r"- name: ([A-Z][A-Z0-9_]+)\n((?: {14,}.*\n)*)", doc):
            literal = re.search(r"^ +value: (.*)$", body, re.M)
            values[name] = ("10.0.0.7" if "fieldPath: status.podIP" in body else literal.group(1).strip('"') if literal
                            else OPTIONAL if "optional: true" in body else REQUIRED)
        env[re.search(r"^metadata:\n\s+name: (\S+)", doc, re.M).group(1)] = values
    return env


SAMPLES = {"compose": compose_env(), "k8s": k8s_env()}
SERVICES = list(SAMPLES["k8s"])


def fake_secret(name: str) -> str:
    return {
        "MMORPG_INTERNAL_AUTH_PUBLIC_KEYS": KEYPAIR.public_key_hex,
        "MMORPG_INTERNAL_AUTH_SIGNING_KEY": KEYPAIR.signing_key_hex,
        "LOGIN_NPPA_SECRET_KEY": "0" * 32,  # 国家系统规定是 32 位十六进制
    }.get(name) or hashlib.sha256(name.encode()).hexdigest()


@pytest.mark.parametrize("service", SERVICES)
@pytest.mark.parametrize("sample", SAMPLES)
def test_service_accepts_the_sample_config_and_variables(sample, service, monkeypatch):
    """只给样例里声明的变量：必填的给假值，可选的留空，跑一遍这个服务自己的配置校验。"""
    for name in list(os.environ):
        if re.search(r"^(MMORPG|COMMERCE|GM|MATCH|PAYMENT|LOGIN)_|SECRET|PASSWORD|TOKEN", name):
            monkeypatch.delenv(name)
    declared = SAMPLES[sample][service]
    for name, value in declared.items():
        monkeypatch.setenv(name, fake_secret(name) if value is REQUIRED else "" if value is OPTIONAL else value)
    assert READ_OUTSIDE_CONFIG.get(service, set()) - {n for n, value in declared.items() if value is REQUIRED} == set()

    if service == "portal":
        load_portal(PORTAL_TOML)
        return
    settings = Settings.load(CLUSTER_TOML)
    if service in ("gate", "scene", "battle", "login"):
        settings.validate(service)
        if service == "gate":
            gate_signing_key()
        elif service == "login":
            LoginConfig.from_env(settings.zone_id)
            CallerVerifier.from_env()
            client_from_env()
        return
    module, _, name = CONFIGS[service].partition(":")
    config = getattr(importlib.import_module(f"xuanming.{module}"), name)
    loaded = config.from_settings(settings, *([Protocol()] if service in NEEDS_PROTOCOL else []))
    if pod_ip := declared.get("POD_IP"):  # 几个副本照同一份样例起：各登记各的地址，节点号自动占
        assert (loaded.advertise_host, loaded.node_id) == (pod_ip, 0)
    if service == "match":
        importlib.import_module("xuanming.match.node")._require_production_dependencies(loaded)


def test_compose_and_k8s_require_the_same_variables():
    assert len(SERVICES) == 23
    real_name = {"LOGIN_NPPA_APP_ID", "LOGIN_NPPA_BIZ_ID", "LOGIN_NPPA_SECRET_KEY"}
    for service in SERVICES:
        compose, k8s = ({n for n, value in SAMPLES[sample][service].items() if value is REQUIRED} for sample in ("compose", "k8s"))
        # 只有本地联调的 compose 能用离线实名；正式清单必须配国家系统的凭据，也不许出现开发模式。
        assert compose | (real_name if service == "login" else set()) == k8s, service
        # 登记到 etcd 的节点有几个副本，就要有几个不同的登记地址。
        assert ("POD_IP" in SAMPLES["k8s"][service]) == (service not in ("portal", "mall-game", "gm-admin", "config-node")), service
    assert SAMPLES["compose"]["login"]["LOGIN_RUN_MODE"] == "dev"
    assert "LOGIN_RUN_MODE" not in SAMPLES["k8s"]["login"]


def test_payment_samples_open_no_channel():
    payment = Settings.load(CLUSTER_TOML).payment_node
    assert payment["mode"] == "prod" and payment["platforms"] == {}
    assert [name for name, value in payment.items() if name.endswith("_enabled") and value] == []


def test_every_sample_variable_is_read_by_the_code():
    names = {name for sample in SAMPLES.values() for service in SERVICES for name in sample[service]}
    assert {n for n in names if f'"{n}"' not in SOURCES and not n.startswith("MMORPG_ASSET_OP_SECRET_")} == set()


def test_shared_secrets_reach_both_sides():
    holders: dict[str, set[str]] = {}
    for service in SERVICES:
        for name in SAMPLES["k8s"][service]:
            if re.match(r"(MMORPG_.*_SECRET_|MAIL_PRODUCER_|RANK_PRODUCER_|COMMERCE_.*_SECRET$)", name):
                holders.setdefault(name, set()).add(service)
    assert {name for name, services in holders.items() if len(services) < 2} == set()
    # GM 后台替运营调各服务的运维入口：服务那一头没有同一把，后台的按钮就只会被拒。
    for service, name in {"login": "MMORPG_LOGIN_ADMIN_TOKEN", "data-service": "DATA_SERVICE_ADMIN_TOKEN",
                          "player-inbox": "PLAYER_INBOX_ADMIN_TOKEN", "rank": "RANK_PRODUCER_SECRET_ADMIN",
                          "match": "MMORPG_MATCH_MANUAL_RESOLUTION_SECRET", "trade": "MMORPG_TRADE_MANUAL_RESOLUTION_SECRET",
                          "mall-game": "COMMERCE_ADMIN_SECRET"}.items():
        for sample in SAMPLES.values():
            assert name in sample[service] and name in sample["gm-admin"], name
    # 谁拿密钥去调 data_service，data_service 就得有同一把，否则那个服务每次调用都被拒。
    for name in set(DATA_SERVICE_CALLERS.values()):
        if holders.get(name):
            assert "data-service" in holders[name], name


def test_cluster_service_names_in_the_config_exist_in_both_samples():
    addresses = set(re.findall(r"([a-z-]+)\.xuanming\.svc:(\d+)", CLUSTER_TOML.read_text("utf-8")))
    assert len(addresses) >= 10
    compose = (ROOT / "deploy" / "docker-compose.yml").read_text("utf-8")
    services = {}
    for doc in re.split(r"^---\s*$", (ROOT / "deploy" / "k8s" / "services.yaml").read_text("utf-8"), flags=re.M):
        if "kind: Service\n" in doc:
            services[re.search(r"^metadata:\n\s+name: (\S+)", doc, re.M).group(1)] = set(re.findall(r"\bport: (\d+)", doc))
    for name, port in addresses:
        assert port in services.get(name, ()), f"k8s: {name}:{port}"
        block = re.search(rf"^  {name}:\n((?:    .*\n|\n)*)", compose, re.M).group(1)
        assert f"- {name}.xuanming.svc\n" in block and f'"{port}' in block, f"compose: {name}:{port}"


def test_a_node_that_clients_reach_by_its_own_address_runs_one_replica():
    settings = Settings.load(CLUSTER_TOML)
    manifest = (ROOT / "deploy" / "k8s" / "services.yaml").read_text("utf-8")
    for name in ("gate", "battle"):  # 票据绑定具体一台，几个副本共用一个地址会连错
        assert getattr(settings, name).client_host
        assert re.search(rf"kind: Deployment\nmetadata:\n  name: {name}\n(?:(?!---).*\n)*?  replicas: 1\n", manifest), name


def test_k8s_secret_keys_are_all_listed_in_the_readme():
    manifests = "".join(p.read_text("utf-8") for p in (ROOT / "deploy" / "k8s").glob("*.yaml"))
    keys = {key for key, optional in re.findall(r"key: ([a-z0-9-]+)\n(\s+optional: true)?", manifests) if not optional}
    listed = set(re.findall(r"--from-literal=([a-z0-9-]+)=", (ROOT / "deploy" / "README.md").read_text("utf-8")))
    assert keys == listed


def test_schemamigrate_uses_the_databases_the_services_use():
    targets = targets_from_config([CLUSTER_TOML, PORTAL_TOML])
    assert {MigrationTarget("match", "mmorpg_match"), MigrationTarget("db", "player_store_1000000_db"),
            MigrationTarget("portal", "gateway"), MigrationTarget("data_service_ledger", "mmorpg_global_ledger")} <= set(targets)
    # login 的口令库可选，由 LOGIN_PASSWORD_AUTH_DSN 单独指定。
    assert {target.name for target in targets} == {f.removesuffix("_schema.sql") for f in KNOWN_SCHEMA_FILES} - {"login"}
    assert len({target.database for target in targets}) == len(targets)


# -- Kafka topic ----------------------------------------------------------------


class FakeAdmin:
    def __init__(self, topics: dict[str, tuple[int, int]]) -> None:
        self.topics, self.created = dict(topics), []

    async def list_topics(self):
        return list(self.topics)

    async def describe_topics(self, names):
        return [{"topic": n, "partitions": [{"replicas": [0] * self.topics[n][1]}] * self.topics[n][0]} for n in names]

    async def create_topics(self, topics):
        for topic in topics:
            self.created.append(topic)
            self.topics[topic.name] = (topic.num_partitions, topic.replication_factor)
        return SimpleNamespace(topic_errors=[(topic.name, 0, None) for topic in topics])


def ensure(admin, replicas=1):
    return asyncio.run(ensure_topics(admin, topic_specs(Settings()), replicas, lambda **kw: SimpleNamespace(**kw), wait_sec=0))


def test_topics_are_created_once_and_verified():
    admin = FakeAdmin({"gate-cmd_g1": (256, 3), "transaction_log_topic_g1": (12, 3)})  # 审计 topic 允许分区更多
    created = ensure(admin, replicas=3)
    assert "scene-cmd_g1" in created and "gate-cmd_g1" not in created and "transaction_log_topic_g1" not in created
    by_name = {topic.name: topic for topic in admin.created}
    assert by_name["scene-cmd_g1"].num_partitions == 256 and by_name["scene-cmd_g1"].replication_factor == 3
    assert by_name["match-results"].topic_configs == {"retention.ms": str(7 * 86_400_000)}
    assert by_name["player_snapshot_topic_g1"].topic_configs["max.message.bytes"] == str(16 << 20)
    assert ensure(admin, replicas=3) == []

    for broken, message in (((1, 3), "has 1 partitions, the contract is 256"), ((512, 3), "has 512 partitions"),
                            ((256, 1), "fewer than 3 replicas")):
        with pytest.raises(RuntimeError, match=message):
            ensure(FakeAdmin({**admin.topics, "gate-cmd_g1": broken}), replicas=3)


def test_illegal_topic_contract_refuses_to_start():
    for field in ("kafka_partitions", "kafka_generation", "audit_generation"):
        for value in (0, -1, "256", 1.5, True):
            with pytest.raises(ValueError, match=field):
                Settings(**{field: value})
    assert replication_factor({}) == 1 and replication_factor({"KAFKA_TOPIC_REPLICATION_FACTOR": " 3 "}) == 3
    for raw in ("0", "-1", "three", "1.5"):
        with pytest.raises(ValueError, match="KAFKA_TOPIC_REPLICATION_FACTOR"):
            replication_factor({"KAFKA_TOPIC_REPLICATION_FACTOR": raw})


def test_every_topic_the_code_uses_has_a_creator():
    code = "\n".join(p.read_text("utf-8-sig") for p in sorted((ROOT / "src" / "xuanming").rglob("*.py"))
                     if p.name not in ("kafka_topics.py", "admin_cli.py"))
    used = {f"{base}_g" for base in re.findall(r'f"([a-z][a-z_-]+)_g\{', code)}
    used |= {f"{role}-cmd_g" for role in ("gate", "scene")}
    used |= set(re.findall(r'(?:await self\._send|send_and_wait)\("([a-z_-]+)"', code)) | set(re.findall(r'result_topic: str = "([a-z-]+)"', code))
    used |= {DEAD_LETTER_TOPIC, f"{TRANSACTION_LOG_GROUP}-dlq", f"{SNAPSHOT_GROUP}-dlq"}
    created = {re.sub(r"_g\d+$", "_g", spec.name) for spec in topic_specs(Settings())}
    assert used == created
    assert 'KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"' in (ROOT / "deploy" / "docker-compose.yml").read_text("utf-8")
