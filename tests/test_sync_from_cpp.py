import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))

import sync_from_cpp as sync  # noqa: E402


def test_sync_keeps_the_python_only_protocol_parts():
    ledger = (ROOT / "proto" / sync.LEDGER).read_text("utf-8")
    from_cpp = ledger.replace(sync.LEDGER_IMPORT + "\n", "").replace(sync.LEDGER_FIELDS, "")
    assert "monopoly" not in from_cpp
    assert sync.with_own_ledger_fields(from_cpp) == ledger

    ids = (ROOT / "proto" / "message_id.txt").read_text("utf-8")
    from_cpp = "".join(line for line in ids.splitlines(True) if not line.startswith("1000"))
    assert from_cpp != ids and sync.with_own_message_ids(from_cpp, ids) == ids
