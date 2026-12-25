"""上线后改不了的参数：每一项一条字面金样（docs/design/launch-irreversible-parameters.md）。

期望值写死数字，不引用被测常量：用被测常量拼期望值，常量改了它照样通过。两版必须一致的，向量与 Go 的金样是同一组。
红了怎么办：上线前，代码、文档那一行、这里三处一起改；上线后，按文档那一行「真要改」办。
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from xuanming.chat.model import WORLD_STREAM_KEYS, world_stream_key
from xuanming.data.id_segments import (
    ID_EPOCH_UNIX,
    ID_SEQ_BITS,
    ID_TIME_BITS,
    MAX_ID_REGION,
    WORK_SHARDS,
    mix_guid,
    reserve_ids,
    work_shard,
)
from xuanming.data_service import names
from xuanming.data_service.config import DataServiceConfig
from xuanming.data_service.model import ROUTE_SHARDS
from xuanming.data_service.shards import (
    directory_databases,
    ledger_database,
    slot_of_key,
    slot_of_player,
    valid_shard_count,
)
from xuanming.data_service.sql_audit import _EVERY_AUDIT_SHARD, AUDIT_SHARDS
from xuanming.db.model import AUDIT_OUTBOX_SHARDS, audit_shard_of, storage_db_name
from xuanming.guild.model import guild_name_norm
from xuanming.login.auth_providers import CHANNELS
from xuanming.login.config import LoginConfig
from xuanming.login.passport import passport_account
from xuanming.match.rating import RANK_SOURCE_SHARDS, rank_source_shard
from xuanming.ops.schemamigrate import MigrationTarget, SchemaValidationError, targets_from_config
from xuanming.player_inbox.model import SHARD_COUNT, mix64, row_shard
from xuanming.rank.model import MAX_SOURCE_SHARDS

ROOT = Path(__file__).resolve().parents[1]
DOC = (ROOT / "docs" / "design" / "launch-irreversible-parameters.md").read_text("utf-8")


# -- 1. 分片 --------------------------------------------------------------------


def test_player_store_placement(monkeypatch, tmp_path):
    for region, shards, player, storage in ((0, 1, 7, 1000000), (1, 64, 71, 1001007), (63, 1000, 1999, 1063999)):
        config = LoginConfig(zone_id=1, gate_token_secret=b"", placement_region=region, storage_shards=shards)
        assert config.storage_id_for(player) == storage
    assert storage_db_name(1001007) == "player_store_1001007_db"
    toml = tmp_path / "cluster.toml"
    toml.write_text("[db_node]\nstorage_ids = [1001007]\n", "utf-8")
    assert targets_from_config([toml]) == [MigrationTarget("db", "player_store_1001007_db")]  # 建表与服务用同一个库名
    assert 'f"player_store_{storage}_db"' in (ROOT / "src/xuanming/data_service/node.py").read_text("utf-8")

    monkeypatch.setenv("MMORPG_GATE_TOKEN_SECRET", "k" * 32)
    monkeypatch.setenv("MMORPG_ACCOUNT_DIRECTORY_SECRET_LOGIN", "d" * 32)
    config = LoginConfig.from_env(1, {"LOGIN_PLACEMENT_REGION": "1", "LOGIN_STORAGE_SHARDS": "64"})
    assert config.storage_id_for(71) == 1001007
    assert LoginConfig.from_env(1, {}).storage_id_for(71) == 1000000
    for bad in ({"LOGIN_PLACEMENT_REGION": "64"}, {"LOGIN_STORAGE_SHARDS": "0"}, {"LOGIN_STORAGE_SHARDS": "1001"}):
        with pytest.raises(ValueError):
            LoginConfig.from_env(1, bad)


def test_directory_slots():
    """期望值由 Go ``go/shared/dirshard`` 算出；每一列是一个片数 K。"""
    shard_counts = (1, 2, 4, 8, 16, 32, 64)
    assert tuple(k for k in range(-1, 200) if valid_shard_count(k)) == shard_counts
    players = {
        1: (0, 1, 1, 1, 1, 1, 1), 63: (0, 1, 3, 7, 15, 31, 63), 64: (0, 0, 0, 0, 0, 0, 0), 4242: (0, 0, 2, 2, 2, 18, 18),
        (1 << 63) - 1: (0, 1, 3, 7, 15, 31, 63), 9000000000000000001: (0, 1, 1, 1, 1, 1, 1),
    }
    assert {player: tuple(slot_of_player(player, k) for k in shard_counts) for player in players} == players
    keys = {
        "a": (0, 1, 3, 3, 3, 3, 3), "Account": (0, 0, 0, 0, 8, 24, 56), "seller": (0, 0, 0, 4, 12, 28, 60),
        "buyer": (0, 1, 3, 3, 3, 19, 51), "yunzhongjun": (0, 1, 1, 1, 9, 9, 41), "账号": (0, 1, 1, 1, 1, 1, 33),
        "云中君": (0, 0, 2, 2, 10, 10, 42),
    }
    assert {key: tuple(slot_of_key(key, k) for k in shard_counts) for key in keys} == keys


def test_directory_database_names(tmp_path):
    config = DataServiceConfig()
    assert (config.logical_shards, config.mysql_database) == (1, "mmorpg_global")
    assert directory_databases("mmorpg_global", 1) == ["mmorpg_global"]
    databases = directory_databases("mmorpg_global", 64)
    assert (len(databases), databases[0], databases[63]) == (64, "mmorpg_global_00", "mmorpg_global_63")
    assert ledger_database("mmorpg_global") == "mmorpg_global_ledger"

    toml = tmp_path / "cluster.toml"  # 建表与服务用同一组库名
    toml.write_text('[data_service_node]\nmysql_database = "g"\nlogical_shards = 2\n', "utf-8")
    assert targets_from_config([toml]) == [
        MigrationTarget("data_service", "g_00", 0, 2), MigrationTarget("data_service", "g_01", 1, 2),
        MigrationTarget("data_service_ledger", "g_ledger")]
    toml.write_text('[data_service_node]\nmysql_database = "g"\nlogical_shards = 3\n', "utf-8")
    with pytest.raises(SchemaValidationError, match="logical_shards"):
        targets_from_config([toml])


def test_route_row_shard():
    assert ROUTE_SHARDS == 64
    ddl = (ROOT / "config" / "data_service_schema.sql").read_text("utf-8")
    assert "CHECK (`route_shard` = `player_id` % 64)" in ddl and "PRIMARY KEY (`route_shard`, `player_id`)" in ddl


def test_inbox_row_shard():
    assert SHARD_COUNT == 64
    vectors = {0: 0, 1: 37, 2: 10, 63: 21, 64: 19, 65: 43, 12345: 17, (1 << 63) + 5: 26, (1 << 64) - 1: 59}
    assert {player: row_shard(player) for player in vectors} == vectors
    # splitmix64 以种子 0 起步的前两个输出，以及 mix64(1)
    assert mix64(0x9E3779B97F4A7C15) == 0xE220A8397B1DCDAF
    assert mix64(2 * 0x9E3779B97F4A7C15) == 0x6E789E6AA1B965F4
    assert mix64(1) == 0x5692161D100B05E5


def test_audit_outbox_shard():
    vectors = {0: 0, 1: 5, 7: 4, 16: 13, 23: 5, 64: 3}
    assert AUDIT_OUTBOX_SHARDS == 16 and {player: audit_shard_of(player) for player in vectors} == vectors


def test_audit_buckets_are_all_scanned():
    assert AUDIT_SHARDS == 16 and _EVERY_AUDIT_SHARD == "shard IN (0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15)"


def test_rank_source_shard():
    vectors = {1: 1, 63: 63, 64: 0, 65: 1, 4242: 18, 6400: 0, 6401: 1, (1 << 63) - 1: 63}
    assert RANK_SOURCE_SHARDS == 64 and {battle: rank_source_shard(battle) for battle in vectors} == vectors
    assert MAX_SOURCE_SHARDS == 1024


def test_world_stream_key():
    assert [world_stream_key(player) for player in (3, 11, 16)] == ["world-v3:3", "world-v3:3", "world-v3:0"]
    assert len(WORLD_STREAM_KEYS) == 8


def test_work_shards():
    assert WORK_SHARDS == 64 and [work_shard(i) for i in (1, 63, 64, 4242)] == [1, 63, 0, 18]
    partitions = {f.name: re.findall(r"PARTITIONS (\d+)", f.read_text("utf-8")) for f in (ROOT / "config").glob("*.sql")}
    assert {name: found for name, found in partitions.items() if found} == {
        "match_schema.sql": ["64"] * 9, "guild_schema.sql": ["64"] * 3, "mail_schema.sql": ["64"] * 2, "trade_schema.sql": ["64"],
    }


# -- 2. 发号 --------------------------------------------------------------------


def test_id_counter_layout():
    assert (ID_TIME_BITS, ID_SEQ_BITS, MAX_ID_REGION, ID_EPOCH_UNIX) == (33, 24, 63, 1767225600)
    now = 1767225600 + 26_000_000
    # 与 Go TestCounterLayoutGolden 相同：地域 1、纪元后 26000000 秒、空记录上的第一个号
    assert reserve_ids(1, 100, 1, now) == (144551395691855872, 144551395691855972)
    assert reserve_ids(144551395691855972, 7, 1, now) == (144551395691855972, 144551395691855979)  # 同一秒接着记录走
    assert reserve_ids(144551395691855972, 1, 1, now + 1)[0] == 144551395708633088  # 下一秒抬到时间下限
    # 坏时钟只是不采用时间下限；0 不是合法 id
    assert reserve_ids(1, 1, 63, 0)[0] == 9079256848778919936 and reserve_ids(0, 1, 0, 0) == (1, 2)
    # 记录已经在别的地域的区间里（地域码往回改了），或本地域用完了：拒绝，不发重号
    for recorded in (288230376151711744, 288230376151711743):
        with pytest.raises(OverflowError):
            reserve_ids(recorded, 2, 1, now)


def test_mix_guid():
    vectors = {
        0: 0,
        1: 2558316640067307269,
        2: 6616413020432831626,
        3: 2185194620014831856,
        100: 6504034234019148180,
        16777216: 6406066033425044679,
        16777217: 442559913109642155,
        4294967295: 806922830091569532,
        4294967296: 6350277681932728639,
        436207616000000: 1867450719239334575,
        436207616000001: 3294820914267284580,
        144115188075855871: 1772925764027790080,
        144115188075855872: 5350149144691749192,
        9223372036854775807: 6514504133438201533,
    }
    assert {counter: mix_guid(counter) for counter in vectors} == vectors


# -- 3. 账号与名字的键 -------------------------------------------------------------


def test_account_keys_and_auth_types():
    assert passport_account("3F2A-ab") == "passport_3F2A-ab"  # 按原字节，大小写不动
    assert set(CHANNELS) == {"wechat", "qq", "wechat_minigame", "douyin_minigame", "apple", "google", "passport", "satoken"}
    login = (ROOT / "src/xuanming/login/logic/login.py").read_text("utf-8")
    assert 'if auth_type == "password":' in login and 'if auth_type == "access_token":' in login


def test_name_normalization():
    for raw, display, norm in (("  云中君 ", "云中君", "云中君"), ("ＡＢ１２", "AB12", "ab12"), ("Ab12", "Ab12", "ab12"), ("aB12", "aB12", "ab12")):
        assert names.normalize(raw)[:2] == (display, norm)
    guild = {"青云门": "青云门", "  ABC ": "abc", "ＡＢＣ": "abc", "Ab\u3000": "ab",
             "ΟΔΟΣ": "οδοσ", "İ帮": "i帮"}  # 后两个是真 Go strings.ToLower 的输出；整串 str.lower() 会算成 οδος、i̇帮
    assert {raw: guild_name_norm(raw) for raw in guild} == guild
    assert [guild_name_norm(raw) for raw in ("", "   ", "㍿" * 13)] == [None, None, None]
    assert guild_name_norm("帮" * 24) == "帮" * 24


# -- 文档自己 --------------------------------------------------------------------


def test_document_names_real_files_and_guards():
    rows = dict(re.findall(r"^\| \*\*(\d\.\d+) [^*]*\*\* (.*)$", DOC, re.M))
    assert list(rows) == [*(f"1.{i}" for i in range(1, 14)), *(f"2.{i}" for i in range(1, 6)),
                          *(f"3.{i}" for i in range(1, 5)), *(f"4.{i}" for i in range(1, 9))]
    tests = set(re.findall(r"^def (test_\w+)", "\n".join(p.read_text("utf-8-sig") for p in (ROOT / "tests").glob("test_*.py")), re.M))
    for number, text in rows.items():
        cited = set(re.findall(r"`(test_\w+)`", text))
        assert cited <= tests, number
        assert cited or "Python 没有" in text, f"{number}: 没有用例守着"
    for path in set(re.findall(r"`((?:src|tests|config|tools|docs)/[^`\s]+)`", DOC)):
        assert (ROOT / path).exists(), path
