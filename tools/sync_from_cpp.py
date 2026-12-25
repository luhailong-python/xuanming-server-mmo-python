"""把 C++ 仓一次提交里的配表、表描述符、协议、在用地图导航同步进来，再重建 contracts。

    python tools/sync_from_cpp.py [C++ 仓目录] [提交]      # 缺省 ../xuanming-server-mmo-cpp、HEAD

只取已提交的内容，C++ 工作区里改到一半的文件进不来。大富翁是 Python 自有的玩法，它的协议由这里保住：
12-07 手工整目录覆盖时丢过字段，查棋盘一直报错；12-13 手工挑着拷又漏了 tip_axis.json。
"""

import io
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

import build_protocol

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "src" / "xuanming" / "data"
SOURCES = ("proto", "generated/tables", "generated/code/proto", "data/schema", "data/scene_nav_bin/current_maps")

OWN_PROTOS = {"monopoly/board_state.proto", "scene/monopoly.proto"}
OWN_MESSAGE_ID_FROM = 10000
LEDGER = "common/component/client_request_ledger_comp.proto"
LEDGER_IMPORT = '\nimport "proto/monopoly/board_state.proto";'
LEDGER_FIELDS = """
  // Python 玩法扩展保留最近回执，随 WALLET 行与奖励一起提交。
  monopoly.RollResult monopoly_last_roll = 10000;
  // 地标进度和扣款回执使用独立序号，同一 WALLET 行保存。
  monopoly.LandmarkProgress monopoly_landmarks = 10001;
  // 当前骰子余额独立保存，掷骰重放不改写历史回执。
  monopoly.DiceRecovery monopoly_dice = 10002;
"""


def with_own_ledger_fields(text: str) -> str:
    """大富翁的三个字段加在账本消息末尾（它是文件里最后一个消息）。"""
    head, tail = text.split("\n", 1)
    end = tail.rindex("}")
    return f"{head}\n{LEDGER_IMPORT}\n{tail[:end]}{LEDGER_FIELDS}{tail[end:]}"


def with_own_message_ids(cpp: str, current: str) -> str:
    own = [line for line in current.splitlines()
           if line.split("=")[0].isdigit() and int(line.split("=")[0]) >= OWN_MESSAGE_ID_FROM]
    return "\n".join([*cpp.splitlines(), *own]) + "\n"


def _text(path: Path) -> str:
    return path.read_text("utf-8").replace("\r\n", "\n")


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, "utf-8", newline="\n")


def _mirror(source: Path, target: Path) -> None:
    """整目录照搬：源里没有的文件也删掉，不挑文件。"""
    for stale in {p.name for p in target.iterdir()} - {p.name for p in source.iterdir()}:
        (target / stale).unlink()
        print("removed", target.name, stale)
    shutil.copytree(source, target, dirs_exist_ok=True)


def main(cpp: Path, revision: str) -> int:
    archive = subprocess.run(["git", "-C", str(cpp), "archive", revision, *SOURCES], check=True, stdout=subprocess.PIPE)
    with tempfile.TemporaryDirectory() as temp:
        with tarfile.open(fileobj=io.BytesIO(archive.stdout)) as tar:
            tar.extractall(temp, filter="data")
        snapshot = Path(temp)

        _mirror(snapshot / "generated" / "tables", DATA / "tables")
        tables = [p.relative_to(snapshot).as_posix() for folder in ("data/schema", "generated/code/proto")
                  for p in sorted((snapshot / folder).glob("*_table.proto"))]
        subprocess.run([sys.executable, "-m", "grpc_tools.protoc", "-I.", "-Idata/schema", "--include_imports",
                        f"--descriptor_set_out={DATA / '_table_descriptors.pb'}", *tables], cwd=snapshot, check=True)

        source, target = snapshot / "proto", ROOT / "proto"
        protos = {name for p in source.rglob("*.proto")
                  if not (name := p.relative_to(source).as_posix()).startswith("opentelemetry/")}
        for path in list(target.rglob("*.proto")):
            if (name := path.relative_to(target).as_posix()) not in protos | OWN_PROTOS:
                path.unlink()
                print("removed proto", name)
        for name in sorted(protos):
            text = _text(source / name)
            _write(target / name, with_own_ledger_fields(text) if name == LEDGER else text)
        _write(target / "event_id.txt", _text(source / "event_id.txt"))
        _write(target / "message_id.txt",
               with_own_message_ids(_text(source / "message_id.txt"), _text(target / "message_id.txt")))

        source, target = snapshot / "data" / "scene_nav_bin" / "current_maps", DATA / "nav" / "current_maps"
        shutil.copytree(source, target, dirs_exist_ok=True)
        retired = {p.name for p in target.iterdir()} - {p.name for p in source.iterdir()}
        if retired:
            print("maps retired in C++ but still here:", *sorted(retired))
    return build_protocol.main()


if __name__ == "__main__":
    raise SystemExit(main(Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT.parent / "xuanming-server-mmo-cpp",
                          sys.argv[2] if len(sys.argv) > 2 else "HEAD"))
