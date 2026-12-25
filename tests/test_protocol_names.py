"""守卫：代码里按名字用到的协议消息和字段，当前协议里都要有。

协议删了字段、改了请求类型，C++ 和 Go 编译就会失败，Python 要运行到那一行才抛异常。2026-12-24 一次查出两处：
论剑和锦标赛的备战局还在写已删的 ``name``，一开局就崩；帮会节点启动时用了不存在的 ``GetMergedZonesRequest``，集群模式起不来。
红了照报出的文件和行号改代码，不要在这里加例外。只查按关键字构造的写法，读写属性（``msg.name = …``）查不到。
"""

import ast
from collections import defaultdict
from importlib.resources import files
from pathlib import Path

import pytest
from google.protobuf import descriptor_pb2
from google.protobuf.descriptor import Descriptor

from xuanming.protocol import Protocol

ROOT = Path(__file__).resolve().parents[1]
PROTOCOL = Protocol()


def _repeated_messages() -> dict[str, list[Descriptor]]:
    """重复消息字段名 -> 可能的元素类型；``<字段>.add(…)`` 只看得到字段名。"""
    found = defaultdict(list)

    def walk(message: Descriptor) -> None:
        for field in message.fields:
            if field.message_type is not None:
                found[field.name].append(field.message_type)
        for nested in message.nested_types:
            walk(nested)

    schema = files("xuanming").joinpath("contracts", "schema.pb").read_bytes()
    for file in descriptor_pb2.FileDescriptorSet.FromString(schema).file:
        for message in PROTOCOL.pool.FindFileByName(file.name).message_types_by_name.values():
            walk(message)
    return found


REPEATED = _repeated_messages()


def _missing(message: Descriptor, fields: list[tuple[str, ast.expr]]) -> list[str]:
    """``message`` 里没有的字段；值是字典字面量时按字段类型往下查。"""
    missing = []
    for name, value in fields:
        field = message.fields_by_name.get(name)
        if field is None:
            missing.append(f"{message.full_name}.{name}")
        elif field.message_type is not None and not field.message_type.GetOptions().map_entry:
            for item in value.elts if isinstance(value, ast.List | ast.Tuple) else [value]:
                if isinstance(item, ast.Dict):
                    nested = [(k.value, v) for k, v in zip(item.keys, item.values) if isinstance(k, ast.Constant)]
                    missing += _missing(field.message_type, nested)
    return missing


def _message_name(call: ast.expr) -> str | None:
    """``x.message("名字", …)``、``x.message_class("名字")``、``protocol.parse("名字", …)`` 里写死的消息名。"""
    if not isinstance(call, ast.Call) or not isinstance(call.func, ast.Attribute) or not call.args:
        return None
    owner, name = call.func.value, call.args[0]
    by_name = call.func.attr in ("message", "message_class") or (
        call.func.attr == "parse" and getattr(owner, "attr", getattr(owner, "id", "")).endswith("protocol")
    )
    return name.value if by_name and isinstance(name, ast.Constant) and isinstance(name.value, str) else None


def unknown_names(source: str) -> list[tuple[int, str]]:
    problems = []
    for call in ast.walk(ast.parse(source)):
        if not isinstance(call, ast.Call):
            continue
        fields = [(keyword.arg, keyword.value) for keyword in call.keywords if keyword.arg]
        name = _message_name(call) or _message_name(call.func)  # 后者是 message_class("名字")(字段=…)
        if name is not None:
            try:
                missing = _missing(PROTOCOL.pool.FindMessageTypeByName(name), fields)
            except KeyError:
                missing = [name]
        elif fields and not call.args and isinstance(call.func, ast.Attribute) and call.func.attr == "add":
            # 协议的 add 只收关键字参数；同名字段有几种元素类型时，有一种放得下就算对。
            candidates = REPEATED.get(getattr(call.func.value, "attr", ""), [])
            missing = min((_missing(message, fields) for message in candidates), key=len, default=[])
        else:
            continue
        problems += [(call.lineno, item) for item in missing]
    return problems


def test_messages_and_fields_named_in_code_exist():
    problems = [
        f"{path.relative_to(ROOT).as_posix()}:{line} {name}"
        for folder in ("src", "tools")
        for path in sorted((ROOT / folder).rglob("*.py"))
        for line, name in unknown_names(path.read_text(encoding="utf-8-sig"))
    ]
    assert not problems, "\n".join(problems)


@pytest.mark.parametrize(("source", "missing"), [
    ('p.message("BattleAction", target_id=1)', []),
    ('p.message("BattleAction", target=1)', ["BattleAction.target"]),
    ('p.message_class("BattleAction")(target=1)', ["BattleAction.target"]),
    ('p.message("NoSuchMessage")', ["NoSuchMessage"]),
    ('self._protocol.parse("NoSuchMessage", raw)', ["NoSuchMessage"]),
    ('state.actors.add(nickname="a")', ["BattleActorState.nickname"]),
    ('p.message("BattleStateS2C", actors=[{"actor_id": 1, "nickname": "a"}])', ["BattleActorState.nickname"]),
    ("self.effects.add(target, buff_id, percent=1)", []),  # 引擎自己的 add，不是协议消息
])  # fmt: skip
def test_scan_catches_every_way_of_naming_a_field(source, missing):
    assert [name for _, name in unknown_names(source)] == missing
