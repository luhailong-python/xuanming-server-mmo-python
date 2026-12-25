"""服务端发给客户端的多语言令牌，客户端按当前语种查表拼出文字。

与 C++ 的 ``localization/server_text_ids.h``、Go 的 ``shared/localization`` 同一编码；文本号来自 ``ServerText.xlsx``。
"""

TOKEN_PREFIX = "@@i18n:"
_ARG_ESCAPES = str.maketrans({"\\": "\\\\", "|": "\\|", "\n": "\\n", "\r": "\\r"})


def encode(text_id: int, *args) -> str:
    """服务端文案令牌：``@@i18n:<文本号>|<参数>|…``；参数可以是另一个令牌。"""
    return "|".join((f"{TOKEN_PREFIX}{text_id}", *(str(arg).translate(_ARG_ESCAPES) for arg in args)))


def encode_table(table: str, row_id: int, column: str) -> str:
    """配置表文字令牌：``@@i18n:tbl:<表>:<行号>:<列>``。"""
    return f"{TOKEN_PREFIX}tbl:{table}:{row_id}:{column}"


def has_reserved_prefix(name: str) -> bool:
    """玩家写的名字冒充系统文字（前面垫空格、制表符也算）。"""
    return name.lstrip(" \t").startswith(TOKEN_PREFIX)
