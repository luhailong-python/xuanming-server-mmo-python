"""Tip 码轴：哪些码是服务端内部故障、哪些码已经分配。

数据是 C++ 仓导表器写的 ``generated/tables/tip_axis.json``，随配表整目录同步过来，与 Go 的 ``shared/generated/tip``、
Java 的 ``TipFaults.java`` 出自同一份 ``Tip.xlsx``。代码里写的码跟着包走，所以这里也只认包里这一份，不跟热更的表目录；
缺了它起不来，先同步配表。
"""

import json
from pathlib import Path

_AXIS = json.loads((Path(__file__).parent / "data" / "tables" / "tip_axis.json").read_bytes())
SUCCESS_TIP = 1000  # kSuccess；多数回包成功时留 0，排行榜等几个服务写它
FAULT_TIPS = frozenset(row["code"] for row in _AXIS["faults"])
_ALLOCATED = tuple(range(row["lo"], row["hi"] + 1) for row in _AXIS["segments"] if row["count"])


def is_fault_tip(code: int) -> bool:
    """服务端内部故障码（``Tip.xlsx`` 的 ``fault`` 列）；其余是业务拒绝。"""
    return code in FAULT_TIPS


def is_allocated_tip(code: int) -> bool:
    """落在某个段已分配的区间内；不在就是对端的码表比本进程新（同 Go ``tip.InAllocatedRange``）。"""
    return any(code in allocated for allocated in _ALLOCATED)
