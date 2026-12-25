"""content_guard 的指标，名字和标签与 Go ``internal/metrics`` 相同。"""

from ..metrics import Counter, Gauge

CHECKS = Counter(
    "content_guard_checks_total",
    "Text checks by scene, verdict (pass / masked / reject / unavailable / invalid) and deciding category.",
    ("scene", "verdict", "category"))
PLATFORM_REVIEWS = Counter(
    "content_guard_platform_reviews_total",
    "Calls to an external platform reviewer, by provider (wechat / douyin) and outcome. deferred: the world channel let the message "
    "through and rechecks it later.",
    {"provider": ("wechat", "douyin"), "outcome": ("pass", "reject", "unavailable", "skip", "deferred")})
LEXICON_VERSION = Gauge(
    "content_guard_lexicon_version", "Version of the lexicon in use; 0 means only the built-in words are loaded.")
LEXICON_LOAD_FAILURES = Counter(
    "content_guard_lexicon_load_failures_total",
    "Failed attempts to load the lexicon from etcd, by reason. The previous lexicon stays in use.",
    {"reason": ("etcd", "corrupt", "apply", "watch")})
