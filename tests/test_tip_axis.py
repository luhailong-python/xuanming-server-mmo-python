"""Tip 码轴：源码里不许留退役的码；定性与 Go ``shared/serverbase/tipcode.go`` 一致。"""

import ast
import json
from pathlib import Path

import pytest

from xuanming import tip_axis
from xuanming.login import tips
from xuanming.rank.reward_worker import tip_verdict

_SOURCE = Path(tip_axis.__file__).parent
_NOT_TIPS = {("nodes/scene_equip_craft.py", 3001)}  # 打造材料的物品 id


def test_source_never_uses_a_retired_tip_code():
    """本版按数字发码，退役一个码时不会像 C++ / Go 那样编译失败，靠这里扫出来。"""
    active = {int(code) for code in json.loads((_SOURCE / "data" / "tables" / "tip_text.json").read_bytes())}
    retired = {code for allocated in tip_axis._ALLOCATED for code in allocated} - active
    found = {
        (path.relative_to(_SOURCE).as_posix(), node.value)
        for path in _SOURCE.rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8-sig")))
        if isinstance(node, ast.Constant) and type(node.value) is int and node.value in retired
    }
    assert retired and found == _NOT_TIPS


@pytest.mark.parametrize("code,verdict", [
    (0, "ok"),
    (tips.INVALID_PARAMETER, "biz_reject"),
    (tips.CREATE_PLAYER_BUSY, "fault"),
    (999_999, "unknown_code"),
])
def test_verdict_follows_the_generated_axis(code, verdict):
    assert tip_verdict(code) == verdict
