"""节点号的当前持有者（Go ``node_holder.go``）。

节点号按「最小空闲号」分配。一个场景节点只和 etcd 失联、租约到期之后，它的号会分给新起的进程，场景映射里的那个号从此指新进程，
失联的老进程只看映射分不清。这里把每个号最近一次登记的进程写进控制域；老进程读到持有者换了一代、又比自己那次登记新，就知道号已经
不归自己、该放手本地场景了（``nodes/scene_ownership.py``）。节点消失时不删：它是这个号最后一次登记的进程仍是事实。
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


async def publish_node_holders(service, registry) -> None:
    """领导者每轮同步之后调用：先认 etcd 修订号有没有倒退，再把在册的登记逐个写一遍并续期。

    修订号只在同一个 etcd 纪元里可比。etcd 换了集群或从备份恢复之后修订号倒退，不换纪元的话，倒退之前写下的记录会一直压住
    修订号更小的新登记。判据靠顺序：水位里的值都是某一任领导者读 etcd 得到的，先读水位、后读 etcd，同一个 etcd 里后读到的一定不小于它。
    """
    store, zone_id = service.control_store, service.config.zone_id
    seen_raw = await store.get_etcd_revision_seen(zone_id)
    current = await registry.probe()
    if seen_raw.isascii() and seen_raw.isdigit() and int(seen_raw) > current and service.is_leader():
        if epoch := await store.start_new_etcd_epoch(zone_id, seen_raw, current):
            service.metrics.inc("etcd_revision_regressions_total")
            logger.error(
                "[NodeHolder] etcd revision went back in zone %d: current revision %d is below the recorded %s (etcd replaced "
                "or restored from a backup?); started etcd epoch %d, records written before give way to new registrations",
                zone_id, current, seen_raw, epoch,
            )
    for entry in registry.observations.entries:
        if entry.instance and entry.mod_revision > 0:
            await store.publish_node_holder(zone_id, entry.node_id, entry.instance, entry.mod_revision)
    await store.raise_etcd_revision_seen(zone_id, current)
