from functools import cache

from ..metrics import Counter, Gauge, Histogram

# 与 C++ accept_admission.h 相同，毫秒；最后一格等于握手期限。
HANDSHAKE_BUCKETS_MS = (10, 25, 50, 100, 250, 500, 1000, 2000, 3000, 5000, 7500, 10000)
REJECT_REASONS = (
    "capacity", "accept_rate", "shutting_down", "preauth_budget", "preauth_early_drop", "source_rate", "not_ready", "no_token_secret",
)


class ClientConnectionMetrics:
    """客户端直连入口的指标，Gate 与 Battle 同一套，只差前缀（对应 C++ connection_admission.cpp、battle_connection_admission.cpp）。"""

    def __init__(self, prefix: str) -> None:
        self.current = Gauge(
            f"{prefix}_connections_current",
            "Client connections currently held: authenticated sessions plus connections still waiting for authentication.")
        self.maximum = Gauge(f"{prefix}_connections_max", "Client connection cap in effect.")
        self.unauthenticated = Gauge(
            f"{prefix}_unauthenticated_connections",
            "Client connections that have not authenticated yet. High and not turning over means connections are holding slots "
            "without authenticating.")
        self.accept_rate = Gauge(
            f"{prefix}_accept_rate_limit_per_second", "Sustained new-connection rate the accept rate gate allows.")
        self.accept_burst = Gauge(
            f"{prefix}_accept_burst", "New connections the accept rate gate allows at once when its bucket is full.")
        self.budget = Gauge(
            f"{prefix}_preauth_budget",
            "Unauthenticated connections allowed at most when none of them is old enough to be evicted.")
        self.early_drop_start = Gauge(
            f"{prefix}_preauth_early_drop_start",
            "Unauthenticated connections at which the pool counts as under pressure: the oldest are evicted for newcomers, "
            "or newcomers are refused with a probability rising linearly to 1 at the budget.")
        self.evictable_age = Gauge(
            f"{prefix}_preauth_evictable_age_ms",
            "How long an unauthenticated connection must have been open before it can be evicted.")
        self.source_rate = Gauge(
            f"{prefix}_source_rate_limit_per_second",
            "Sustained new-connection rate allowed per public source prefix (IPv4 /24, IPv6 /64) while under pressure; "
            "0 when per-source limiting is off.")
        self.source_burst = Gauge(
            f"{prefix}_source_burst",
            "New connections one source prefix may open at once while under pressure; 0 when off.")
        self.source_active = Gauge(
            f"{prefix}_source_rate_active",
            "1 when per-source limiting applied to the most recent admission decision (enabled and under pressure), else 0.")
        self.source_tracked = Gauge(
            f"{prefix}_source_tracked", "Source prefixes currently tracked by the per-source rate gate.")
        self.accepted = Counter(
            f"{prefix}_accepted_total",
            "Client connections admitted since process start; rate() of this series is the accept rate.")
        self.rejected = Counter(
            f"{prefix}_rejected_total",
            "Client connections refused since process start, by reason. They are reset right after accept, before any "
            "per-connection state is built.",
            {"reason": REJECT_REASONS})
        self.reaped = Counter(
            f"{prefix}_preauth_reaped_total",
            "Connections closed because they had not authenticated when the handshake deadline expired.")
        self.evicted = Counter(
            f"{prefix}_preauth_evicted_total",
            "Unauthenticated connections closed to admit a new one while the unauthenticated pool was under pressure "
            "(the oldest goes first, and only once it has been open for the minimum evictable age).")
        self.source_untracked = Counter(
            f"{prefix}_source_untracked_total",
            "Connections admitted without per-source accounting because the source prefix table was full.")
        self.handshake = Histogram(
            f"{prefix}_handshake_duration_ms", "Time from connection accept to successful authentication, in milliseconds.",
            buckets=HANDSHAKE_BUCKETS_MS)


@cache
def client_connections(prefix: str) -> ClientConnectionMetrics:
    """节点起来时才建：网关与战斗的代码都在一个包里，光是导入不该让别的进程报出 ``gate_*``。"""
    return ClientConnectionMetrics(prefix)
