"""scene_manager 的指标：名字、标签与取值对齐 Go ``internal/metrics``。玩家号等高基数值不进标签。"""

from __future__ import annotations

from ..metrics import Counter, Gauge, Histogram
from . import errors

_PREFIX = "scene_manager_"
NODE_ROLES = {
    errors.SCENE_NODE_TYPE_MAIN_WORLD: "main_world", errors.SCENE_NODE_TYPE_MAIN_WORLD_CROSS: "main_world_cross",
    errors.SCENE_NODE_TYPE_INSTANCE: "instance", errors.SCENE_NODE_TYPE_INSTANCE_CROSS: "instance_cross",
}
_METRICS = {metric.name.removeprefix(_PREFIX): metric for metric in (
    Gauge("scene_manager_is_leader", "Whether this replica leads the mutating background loops (1 leader / 0 follower)."),
    Gauge("scene_manager_leader_candidacy_suspended",
          "1 while this replica stays out of the leader election because it cannot read its zone's scene-node registry from etcd "
          "(it steps down first if it was the leader), 0 while it campaigns or is not leader-eligible."),
    Counter("scene_manager_leader_candidacy_withdrawals_total",
            "Times this replica withdrew from the leader election (releasing leadership if it held it) because its zone's scene-node "
            "registry stayed unreadable from etcd beyond the limit."),
    Counter("scene_manager_own_zone_gone_recheck_total",
            "etcd re-checks made before treating a holder node (scope=node), the whole zone (scope=zone) or the owner of a world "
            "channel (scope=channel_owner) of this replica's own zone as gone from the registry, by result (absent|present|error).",
            ("zone_id", "scope", "result")),
    Counter("scene_manager_owner_replaced_recheck_total",
            "etcd re-checks made while deciding whether a player's holding scene process was replaced by a new process reusing its "
            "node id, by result.", ("zone_id", "result")),
    Counter("scene_manager_foreign_zone_registry_reads_total",
            "Direct etcd reads of another zone's scene node registry, used to judge holders of locations in that zone, by zone and "
            "outcome (ok|error).", ("zone_id", "outcome")),
    Counter("scene_manager_reentry_barrier_blocked_total",
            "Ownership changes refused because the dead node's re-entry barrier had not elapsed, by site.", ("zone_id", "site")),
    Counter("scene_manager_holder_lease_blocked_total",
            "Dead-owner takeovers and dead-holder releases not performed because the holder process still renews its holder lease "
            "(state=held) or the lease could not be read (state=unknown), by site.", ("zone_id", "site", "state")),
    Counter("scene_manager_dead_holder_release_total",
            "Player store claim releases for dead holders during LeaveScene, by result (released|released_holder_elsewhere|no_row|"
            "newer_owner|holder_on_judged_node|holder_elsewhere_waiting|handoff_marker_present|location_changed|row_changed|"
            "registry_unavailable|error).", ("result",)),
    Counter("scene_manager_leave_holder_release_total",
            "LeaveScene holder-release verdicts before deleting a player location (released|owner_dead|no_holder|pending|"
            "pending_unproven|revoked_unqualified).", ("verdict",)),
    Counter("scene_manager_enter_holder_release_total",
            "EnterScene holder-release requests after a cross-node handoff-gate rejection (delivered|failed|not_login|"
            "identity_not_newer|legacy_epoch0|holder_unaddressable|revoked_unqualified).", ("verdict",)),
    Counter("scene_manager_owner_epoch_mint_store_ahead_total",
            "owner_epoch mints where the player_store write row reported by a refused claim was ahead of the Redis owner_epoch "
            "counter; the mint jumped above the row (zone Redis regression signal)."),
    Counter("scene_manager_owner_epoch_mint_clock_behind_total",
            "owner_epoch mints whose wall-clock floor did not apply (current ms <= stored epoch), so the mint fell back to stored+1; "
            "a host clock skew signal."),
    Gauge("scene_manager_node_view_holding",
          "1 while this replica's last registry sync was held by the etcd liveness gate (more than half of the zone's known scene "
          "nodes missing and the missing count not yet stable for the hold time), 0 once a sync is accepted."),
    Counter("scene_manager_node_view_released_total",
            "Times the etcd liveness gate released a held drop for the zone (the missing node count stayed unchanged for the hold "
            "time); the missing nodes are then treated as gone."),
    Counter("scene_manager_etcd_revision_regressions_total",
            "Times the zone leader found the current etcd revision below the highest revision it had recorded (etcd replaced by a new "
            "cluster or restored from a backup) and started a new etcd epoch, so node holder records written before give way to new "
            "registrations."),
    Counter("scene_manager_scene_member_reconcile_members_total",
            "Members checked by the scene member reconcile against player location, by outcome.",
            {"outcome": ("ok", "removed", "skipped", "malformed", "error")}),
    Counter("scene_manager_scene_member_reconcile_passes_total",
            "Completed passes of the scene member reconcile over all live member sets."),
    Counter("scene_manager_rebalance_migrations_total",
            "World channel migrations by outcome (migrated|failed|withheld) and reason (node_draining|node_gone|better_home).",
            ("zone_id", "reason", "outcome")),
    Counter("scene_manager_owner_authority_ops_total",
            "Linearizable SQL owner authority operations by mode (shadow|enforce), op (enter|leave), and result.",
            ("mode", "op", "result")),
    Gauge("scene_manager_rebalance_pending", "Channels currently queued for migration, broken down by reason.", ("zone_id", "reason")),
    Counter("scene_manager_world_autoscale_total",
            "World-channel autoscale actions by action (scale_out|scale_in) and outcome (ok|drained|max_reached).",
            ("zone_id", "action", "outcome")),
    Gauge("scene_manager_nodes_by_role", "Count of live scene nodes per zone and declared role.", ("zone_id", "role")),
    Gauge("scene_manager_node_player_count", "Online players reported by each scene node.", ("node_id", "zone_id", "role")),
    Gauge("scene_manager_node_load_score", "Composite load score used for scheduling (lower = more attractive).",
          ("node_id", "zone_id", "role")),
    Counter("scene_manager_load_refresh_total", "Leader load-score refresh ticks by outcome.",
            {"outcome": ("ok", "partial", "read_failed", "write_failed", "lost_leadership")}),
    Histogram("scene_manager_load_refresh_duration_seconds", "Wall time of one leader load-score refresh tick.",
              buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5)),
    Counter("scene_manager_load_refresh_node_errors_total",
            "Scene nodes whose load counter could not be read during a leader load refresh (counted as empty)."),
    Counter("scene_manager_enter_scene_rejected_total",
            "EnterScene rejections by reason (handoff_pending_no_marker|handoff_pending_stale_marker|handoff_pending_withdrawn|"
            "epoch_conflict|home_zone_unavailable|home_zone_unmapped_travel|scene_gone).", ("zone_id", "reason")),
    Counter("scene_manager_enter_scene_rollback_total",
            "EnterScene placement rollbacks after a failed gate route/redirect push, by outcome.",
            {"outcome": ("rolled_back", "already_rolled_back", "superseded", "marker_gone", "target_registered", "fence_not_proof",
                         "plan_error", "redis_error")}),
    Counter("scene_manager_home_zone_lookup_total", "EnterScene home-zone lookups by outcome (mapped|unmapped|unconfigured|error).",
            ("zone_id", "outcome")),
    Counter("scene_manager_placement_identity_total",
            "Placement session-identity verdicts by site (enter|leave) and verdict (enter: fresh|same_session|legacy|newer|stale|"
            "conflict; leave: legacy|keep_newer|keep_conflict|deleted).", ("site", "verdict")),
    Counter("scene_manager_instance_destroyed_total",
            "Instance/mirror destroys by kind (instance|mirror) and reason (idle|explicit|cascade|node_death|source_migrated|"
            "source_scaled_in).", ("zone_id", "kind", "reason")),
    Counter("scene_manager_scene_orphans_reconciled_total", "Orphan scenes cleaned up after a node death.", ("zone_id",)),
    Counter("scene_manager_dead_node_reconcile_total",
            "Dead scene node reconcile passes by outcome (completed|retry|abandoned|instance_back).", ("zone_id", "outcome")),
    Gauge("scene_manager_dead_node_reconcile_pending",
          "Dead scene nodes whose orphan-scene reconciliation has not finished yet.", ("zone_id",)),
    Counter("scene_manager_mirror_source_missing_total",
            "CreateScene mirror requests rejected because source_scene_id is gone.", ("zone_id",)),
    Counter("scene_manager_mirror_colocate_total",
            "Mirror placement outcomes: hit (co-located) vs fallback (picked best node).", ("zone_id", "outcome", "reason")),
    Counter("scene_manager_scene_registration_total",
            "New scene registration outcomes by kind (instance|world_channel) and outcome (registered|conflict|aborted|fenced|"
            "over_desired|unknown).", ("zone_id", "kind", "outcome")),
    Gauge("scene_manager_scene_teardown_oldest_pending_seconds",
          "Age in seconds of the oldest scene teardown job past its lease (0 when none).", ("zone_id",)),
    Counter("scene_manager_gate_redirect_fallback_total",
            "Cross-zone redirects where no gate of the target zone was fully eligible, by target zone and reason: stale = every gate "
            "is stale; degraded = only draining or full gates are left.", ("zone_id", "reason")),
)}


class SceneManagerMetrics:
    """按名字计数；没列在上面的名字直接报错，不会悄悄多出一条没人看的指标。数在进程级的登记里，几个实例共用。"""

    @staticmethod
    def inc(name: str, amount: float = 1, /, **labels: object) -> None:
        _METRICS[name].inc(amount, **labels)

    @staticmethod
    def set(name: str, value: float, /, **labels: object) -> None:
        _METRICS[name].set(value, **labels)

    @staticmethod
    def observe(name: str, value: float, /, **labels: object) -> None:
        _METRICS[name].observe(value, **labels)

    @staticmethod
    def value(name: str, **labels: object) -> float:
        return _METRICS[name].value(**labels)

    @staticmethod
    def report_nodes(zone_id: int, nodes: list[tuple[str, int, int, float]]) -> None:
        """整个区换成这一批节点：(节点号, 类型, 在线人数, 负载分)；下线的节点不留旧读数。"""
        zone = str(zone_id)
        for name in ("nodes_by_role", "node_player_count", "node_load_score"):
            _METRICS[name].drop(zone_id=zone)
        counts = dict.fromkeys(NODE_ROLES.values(), 0)
        for node_id, node_type, players, score in nodes:
            role = NODE_ROLES.get(node_type, "unknown")
            counts[role] = counts.get(role, 0) + 1
            _METRICS["node_player_count"].set(players, node_id=node_id, zone_id=zone, role=role)
            _METRICS["node_load_score"].set(score, node_id=node_id, zone_id=zone, role=role)
        for role, count in counts.items():
            _METRICS["nodes_by_role"].set(count, zone_id=zone, role=role)
