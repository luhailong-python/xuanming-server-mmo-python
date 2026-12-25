"""Tip 码轴：源码里不许留退役的码；定性与 Go ``shared/serverbase/tipcode.go`` 一致。"""

import ast
import json
from pathlib import Path

import pytest

from xuanming import tip_axis
from xuanming.login import tips
from xuanming.rank.reward_worker import tip_verdict

_SOURCE = Path(tip_axis.__file__).parent
_TABLES = _SOURCE / "data" / "tables"
_NOT_TIPS = {
    ("nodes/scene_equip_craft.py", 3001),  # 打造材料的物品 id
    ("login/nppa.py", 3001),  # 国家防沉迷系统「上下线部分上报失败」的返回码（《接口对接技术规范》V1.9），不是我们的提示码
}


def _active_codes() -> set[int]:
    return {int(code) for code in json.loads((_TABLES / "tip_text.json").read_bytes())}


def test_source_never_uses_a_retired_tip_code():
    """本版按数字发码，退役一个码时不会像 C++ / Go 那样编译失败，靠这里扫出来。"""
    active = _active_codes()
    retired = {code for allocated in tip_axis._ALLOCATED for code in allocated} - active
    found = {
        (path.relative_to(_SOURCE).as_posix(), node.value)
        for path in _SOURCE.rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8-sig")))
        if isinstance(node, ast.Constant) and type(node.value) is int and node.value in retired
    }
    assert retired and found == _NOT_TIPS


def test_tip_text_and_axis_come_from_the_same_export():
    """两份文件出自 C++ 仓同一次导表，要和整个配表目录一起同步。

    2026-12-13 那次只同步了一部分：``tip_axis.json`` 没拷、``tip_text.json`` 停在旧版，portal 登录导入即失败。
    缺文件在导入时就报；一份新一份旧由这里报。
    """
    active = _active_codes()
    allocated = {code for codes in tip_axis._ALLOCATED for code in codes}
    assert active <= allocated, "tip_text.json is newer than tip_axis.json; sync generated/tables as a whole"
    assert tip_axis._FAULTS <= active, "tip_axis.json is newer than tip_text.json; sync generated/tables as a whole"


def test_named_tip_codes_exist_in_the_packaged_tables():
    """代码里起了名字的码必须在随包的码表里：新加的码先导表、整目录同步，再改代码。"""
    active = _active_codes()
    missing = {name: code for name, code in vars(tips).items() if name.isupper() and type(code) is int and code not in active}
    assert not missing, f"tip codes not in the packaged tip_text.json (sync generated/tables first): {missing}"


@pytest.mark.parametrize("code,verdict", [
    (0, "ok"),
    (tips.INVALID_PARAMETER, "biz_reject"),
    (tips.CREATE_PLAYER_BUSY, "fault"),
    (999_999, "unknown_code"),
])
def test_verdict_follows_the_generated_axis(code, verdict):
    assert tip_verdict(code) == verdict
