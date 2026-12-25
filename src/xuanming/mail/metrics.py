"""mail 的指标，名字和标签与 Go ``internal/metrics`` 相同。"""

from ..metrics import Counter, LoopClock

SWEEP_LOOP = LoopClock("mail_sweep_last_run_unixtime", "Unix time at which the retention sweep loop last finished a round.")
SWEEP_INVALID_ROWS = Counter(
    "mail_sweep_invalid_rows_total",
    "Rows with expire_ms = 0 seen by sweep (counted, never deleted; send-side validation was bypassed), by table.",
    {"table": ("personal_mail", "system_mail")})
ADMIN_UNAPPROVED = Counter(
    "mail_admin_unapproved_command_total",
    "MailAdmin sends accepted without a dual-control approval record from callers that require one, by caller and method.",
    {"caller": ("admin",), "method": ("SendPersonalMail", "SendSystemMail")})
