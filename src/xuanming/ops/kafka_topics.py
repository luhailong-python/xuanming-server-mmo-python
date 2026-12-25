"""按契约预建并核对 Kafka topic。

broker 不许自动建 topic：自动建出来的只有 1 个分区、保留期取 broker 缺省值，按分区寻址的命令会发进没人读的分区。所以每个 topic 都要有
建立方——服务启动前跑一次 ``python -m xuanming kafka-topics --config <集群 TOML>``。清单与 C++ 仓 deploy/docker-compose.yml 的
kafka-topic-init 以及 match、data_service 启动时的 EnsureTopics 一致。
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from ..settings import Settings

logger = logging.getLogger(__name__)

REPLICATION_FACTOR_ENV = "KAFKA_TOPIC_REPLICATION_FACTOR"
TOPIC_ALREADY_EXISTS = 36
_MINUTE, _HOUR, _DAY = 60_000, 3_600_000, 86_400_000


@dataclass(frozen=True, slots=True)
class TopicSpec:
    name: str
    partitions: int
    retention_ms: int
    max_message_bytes: int = 0  # 0 = 沿用 broker 缺省值
    may_grow: bool = False  # 消费端不靠分区内顺序，broker 上分区更多也行；其余 topic 的分区数是寻址契约，必须相等


def topic_specs(settings: Settings) -> list[TopicSpec]:
    """Python 各服务读写的全部 topic。"""
    generation, audit = settings.kafka_generation, settings.audit_generation
    return [
        TopicSpec(f"gate-cmd_g{generation}", settings.kafka_partitions, _HOUR),
        TopicSpec(f"scene-cmd_g{generation}", settings.kafka_partitions, _HOUR),
        TopicSpec(f"gate-spectate_g{generation}", settings.kafka_partitions, 10 * _MINUTE),
        TopicSpec(f"spectate-bcast_g{generation}", 16, 10 * _MINUTE),
        TopicSpec(f"chat-world-bcast_g{generation}", 4, 10 * _MINUTE),
        TopicSpec(f"transaction_log_topic_g{audit}", 6, 30 * _DAY, may_grow=True),
        TopicSpec(f"player_snapshot_topic_g{audit}", 3, 30 * _DAY, max_message_bytes=16 << 20, may_grow=True),
        # 审计数据的死信；快照那个要装得下整条原件再加死信头
        TopicSpec("data_service-transaction-log-dlq", 1, 90 * _DAY, max_message_bytes=2 << 20),
        TopicSpec("data_service-player-snapshot-dlq", 1, 90 * _DAY, max_message_bytes=17 << 20),
        TopicSpec("match-results", 3, 7 * _DAY),
        TopicSpec("guild-trial-dlq", 1, 90 * _DAY, max_message_bytes=2 << 20),  # 帮会消费 match-results 的死信
        TopicSpec("anomaly_alert_topic", 3, 7 * _DAY),
    ]


def replication_factor(environ: Mapping[str, str]) -> int:
    """副本数由部署决定：不写是 1；写了却不合法就报错。猜成 1 会在多 broker 集群上把 topic 建成单副本，看着有冗余，其实是单点。"""
    raw = environ.get(REPLICATION_FACTOR_ENV, "").strip()
    if not raw:
        return 1
    if not raw.isdecimal() or int(raw) < 1:
        raise ValueError(f"{REPLICATION_FACTOR_ENV} must be a positive integer, got {raw!r}")
    return int(raw)


async def _partitions_of(admin, specs: Sequence[TopicSpec]) -> dict[str, list]:
    # 先列出已有的再查细节：直接按名字查不存在的 topic，开着自动建的 broker 会顺手把它建成 1 分区。
    names = set(await admin.list_topics()) & {spec.name for spec in specs}
    if not names:
        return {}
    return {topic["topic"]: topic["partitions"] for topic in await admin.describe_topics(sorted(names))}


async def ensure_topics(
    admin, specs: Sequence[TopicSpec], replicas: int, new_topic: Callable[..., object], *, wait_sec: float = 0.5
) -> list[str]:
    """补建缺的 topic，再核对每个 topic 的分区数与副本数；对不上就报错，不改已有的 topic。返回新建的名字。"""
    existing = await _partitions_of(admin, specs)
    missing = [spec for spec in specs if spec.name not in existing]
    if missing:
        response = await admin.create_topics([
            new_topic(
                name=spec.name,
                num_partitions=spec.partitions,
                replication_factor=replicas,
                topic_configs={
                    "retention.ms": str(spec.retention_ms),
                    **({"max.message.bytes": str(spec.max_message_bytes)} if spec.max_message_bytes else {}),
                },
            )
            for spec in missing
        ])
        rejected = [(name, code) for name, code, *_ in response.topic_errors if code not in (0, TOPIC_ALREADY_EXISTS)]
        if rejected:
            raise RuntimeError(f"Kafka rejected topic creation (name, error code): {rejected}")
        for _ in range(20):  # 建成之后要过一会儿每个 broker 才都看得到
            existing = await _partitions_of(admin, specs)
            if len(existing) == len(specs):
                break
            await asyncio.sleep(wait_sec)

    problems = []
    for spec in specs:
        partitions = existing.get(spec.name)
        if partitions is None:
            problems.append(f"{spec.name} is still missing after creation")
            continue
        count = len(partitions)
        if count != spec.partitions and not (spec.may_grow and count > spec.partitions):
            problems.append(f"{spec.name} has {count} partitions, the contract is {spec.partitions}")
        if any(len(partition["replicas"]) < replicas for partition in partitions):
            problems.append(f"{spec.name} has fewer than {replicas} replicas")
    if problems:
        raise RuntimeError(
            "; ".join(problems) + ". Never add partitions to an existing command topic (it re-maps node_id % partitions): "
            "drain it and switch every service to a new generation"
        )
    return [spec.name for spec in missing]


async def _run(settings: Settings, brokers: str) -> list[str]:
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic

    replicas = replication_factor(os.environ)
    admin = AIOKafkaAdminClient(bootstrap_servers=brokers, request_timeout_ms=30_000)
    await admin.start()
    try:
        return await ensure_topics(admin, topic_specs(settings), replicas, NewTopic)
    finally:
        await admin.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="kafka-topics", description="Create missing Kafka topics and verify their contract.")
    parser.add_argument("--config", type=Path, required=True, help="Cluster TOML used by the services.")
    parser.add_argument("--brokers", default="", help="Override the broker list from the config.")
    args = parser.parse_args(argv)
    try:
        settings = Settings.load(args.config)
        brokers = args.brokers or settings.kafka
        if not brokers:
            raise ValueError("no Kafka brokers in the config")
        created = asyncio.run(_run(settings, brokers))
    except Exception as exc:
        logger.error("kafka-topics failed: %r", exc)
        return 1
    print(f"created {len(created)} topics: {', '.join(created) or '-'}; the partition and replica contract holds for all topics")
    return 0
