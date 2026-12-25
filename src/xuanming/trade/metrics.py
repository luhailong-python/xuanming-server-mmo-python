"""trade 的指标，名字和标签与 Go ``go/trade`` 相同。"""

from ..metrics import Counter, LoopClock

_FAILURE_CLASSES = {"class": ("retry", "too_many_pending", "corrupt", "role_conflict", "conflict")}
ROW_FAILURES = Counter(
    "trade_commerce_tick_row_failures_total",
    "Per-row failures while advancing trade contracts by class. A failed row is deferred, quarantined or left alone.", _FAILURE_CLASSES)
MATCH_FAILURES = Counter(
    "trade_commerce_market_match_failures_total",
    "Matching failures after a market order advanced successfully, by class. The taker is woken up again.", _FAILURE_CLASSES)
QUARANTINED = Counter(
    "trade_commerce_quarantined_total",
    "Trade contracts quarantined as manual because of deterministic bad data. Above 0 needs manual handling.")
MANUAL_UNAPPROVED = Counter(
    "trade_manual_resolution_unapproved_execute_total",
    "ResolveManualContract EXECUTE calls accepted without a dual-control approval record (only while "
    "manual_resolution_allow_unapproved is on).")
MERGED_ZONE_REFRESH = Counter(
    "trade_merged_zone_refresh_total",
    "Periodic reads of the merged zone mapping from data_service; on error the previous mapping stays in use.",
    {"result": ("ok", "error")})
SELLER_CREDIT_CLEARED = Counter(
    "trade_seller_credit_cleared_total",
    "Seller credit profiles cleared because an unfamiliar device showed up on an unfamiliar network.")
CLEANUP_LOOP = LoopClock(
    "trade_assetop_cleanup_last_run_unixtime", "Unix time at which the terminal asset op cleanup loop last finished a round.")
