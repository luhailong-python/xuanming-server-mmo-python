"""建表声明与 SQL 的静态核对，不连库。

- 列、主键、唯一键、索引：照 C++ 仓 proto 表消息的选项（``OptionTableName`` 等，取自随包的 schema.pb），proto 再变这里就红；
- 分区与聚簇、末尾热点索引、「按主键的语句只读一个分区」：规则见 C++ 仓 docs/design/horizontal-scale-logical-db.md §8.6、§8.7。
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest
from google.protobuf import message_factory
from google.protobuf.descriptor import FieldDescriptor

from xuanming.data.id_segments import WORK_SHARDS
from xuanming.ops.schemamigrate import plan_migrations
from xuanming.protocol import Protocol

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src" / "xuanming"
PLAN = plan_migrations(ROOT / "config")
TABLES = {table.table_name: table for table in PLAN.tables}

# -- proto 表选项 --------------------------------------------------------------

F = FieldDescriptor
# proto2mysql 的类型映射。文本、二进制列在这里允许写得更窄（VARCHAR / VARBINARY / BINARY），整数的符号必须一致。
COLUMN_TYPES = {
    F.TYPE_INT32: {"int"}, F.TYPE_ENUM: {"int"}, F.TYPE_UINT32: {"int unsigned", "tinyint unsigned"},
    F.TYPE_INT64: {"bigint"}, F.TYPE_UINT64: {"bigint unsigned"}, F.TYPE_BOOL: {"tinyint"},
    F.TYPE_FLOAT: {"float"}, F.TYPE_DOUBLE: {"double"},
    F.TYPE_STRING: {"varchar", "varbinary", "mediumtext", "text"},
    F.TYPE_BYTES: {"varbinary", "binary", "mediumblob"}, F.TYPE_MESSAGE: {"mediumblob"},
}
# 目录库的表由 Go 手写建表语句，这些索引不在 proto 选项里。
HAND_WRITTEN_INDEXES = {
    "account_directory": {"idx_account_directory_deletion"},
    "account_role_ref": {"idx_account_role_ref_state", "idx_account_role_ref_player"},
    "account_role_rename": {"idx_account_role_rename_open"},
    "account_role_trade": {"idx_account_role_trade_state"},
    "player_route": {"idx_route_home", "idx_route_storage"},
}
# proto 里有、这里没有的列：登录账号表只存口令，早期的角色列表字段早就不落库。
UNUSED_COLUMNS = {("user_accounts", "simple_players")}
# proto 声明了、Python 没有的表。
NOT_USED_HERE = {
    "zone_merge_history": "合服历史只有 Go 的合服工具写",
    "writer_registry": "写者准入闸：Python 没有这套登记", "writer_slot": "同上", "writer_lifecycle_receipt": "同上",
    "sql_writer_drain_run": "同上", "sql_writer_freeze_ticket": "同上", "sql_writer_maintenance_receipt": "同上",
    "rollback_audit": "C++ 仓也没有建它", "player_debt": "同上",
    "user": "早期账号模型，没有服务读写", "user_oauth": "同上", "user_password": "同上", "user_phone": "同上",
    "account_share_database": "同上", "player_centre_database": "同上",
}
# 没有 proto 表消息、建表语句就是声明的表。
WITHOUT_PROTO = {
    "announcement", "zone_config", "zone_whitelist", "sys_user", "sys_user_oauth", "gm_command", "gm_command_audit", "gm_oidc_attempt", "gm_session",
    "chat_send_authority", "chat_policy", "chat_world_retraction", "chat_report", "chat_repeat_event",
    "chat_private_daily_target", "chat_platform_recheck", "chat_platform_recheck_claim", "chat_platform_recheck_done",
    "role_fence", "data_service_id_counter",
    *(name for name in TABLES if name.startswith(("commerce_", "oms_", "pms_"))),
}


def proto_tables():
    protocol = Protocol()
    options_type = message_factory.GetMessageClass(protocol.pool.FindMessageTypeByName("google.protobuf.MessageOptions"))
    extension = protocol.pool.FindExtensionByName
    for path in {file.file.name for file in _table_messages(protocol)}:
        stack = list(protocol.pool.FindFileByName(path).message_types_by_name.values())
        while stack:
            message = stack.pop()
            stack += message.nested_types
            options = options_type.FromString(message.GetOptions().SerializeToString())
            if table := options.Extensions[extension("OptionTableName")]:
                yield table, message, *(
                    options.Extensions[extension(name)] for name in ("OptionPrimaryKey", "OptionUniqueKey", "OptionIndex")
                )


def _table_messages(protocol):
    from importlib.resources import files

    from google.protobuf import descriptor_pb2

    raw = files("xuanming.contracts").joinpath("schema.pb").read_bytes()
    for file in descriptor_pb2.FileDescriptorSet.FromString(raw).file:
        if file.message_type:
            yield protocol.pool.FindFileByName(file.name).message_types_by_name[file.message_type[0].name]


def split_key(text: str) -> tuple[str, ...]:
    return tuple(column.strip() for column in text.split(",") if column.strip())


def declaration_problems() -> list[str]:
    problems, seen = [], set()
    for name, message, primary, unique, indexes in proto_tables():
        seen.add(name)
        table = TABLES.get(name)
        if table is None:
            if name not in NOT_USED_HERE:
                problems.append(f"{name}: declared in proto, missing from config/*.sql")
            continue
        columns = {column.name: column.base_type.split("(")[0] for column in table.columns}
        for field in message.fields:
            if field.name not in columns:
                if (name, field.name) not in UNUSED_COLUMNS:
                    problems.append(f"{name}.{field.name}: missing column (pb:{field.number})")
                continue
            kind = F.TYPE_MESSAGE if field.is_repeated else field.type
            allowed = COLUMN_TYPES[kind]
            if field.type == F.TYPE_MESSAGE and field.message_type.full_name == "google.protobuf.Timestamp":
                allowed = {"datetime"}
            if columns[field.name] not in allowed:
                problems.append(f"{name}.{field.name}: {columns[field.name]}, proto says {sorted(allowed)}")
        for extra in columns.keys() - {field.name for field in message.fields}:
            problems.append(f"{name}.{extra}: column is not in the proto message")
        if table.primary_key != split_key(primary):
            problems.append(f"{name}: primary key {table.primary_key}, proto says {split_key(primary)}")
        expected = {f"idx_{name}_{i}": (False, split_key(key)) for i, key in enumerate(filter(None, indexes.split(";")))}
        if unique:
            expected[f"uk_{name}"] = (True, split_key(unique))
        actual = {index.name: (index.unique, index.columns) for index in table.indexes}
        for index in sorted(expected.keys() | actual.keys() - HAND_WRITTEN_INDEXES.get(name, set())):
            if expected.get(index) != actual.get(index):
                problems.append(f"{name}.{index}: {actual.get(index)}, proto says {expected.get(index)}")
    problems += [f"{name}: neither in proto nor in WITHOUT_PROTO" for name in TABLES.keys() - seen - WITHOUT_PROTO]
    problems += [f"{name}: stale entry, the proto table is gone" for name in NOT_USED_HERE.keys() - seen]
    problems += [f"{name}: stale entry, the table is now in config/*.sql" for name in NOT_USED_HERE.keys() & TABLES.keys()]
    return sorted(problems)


def test_schema_files_match_the_proto_table_options():
    assert declaration_problems() == []


# -- 分区与聚簇 ----------------------------------------------------------------

# 分区列与各服务的 table_placement.go 一致；分区号 = 列值 % 64 = 后台分工的片号。上线后改不了。
HASH_PARTITIONS = {
    "guild_asset_op": "player_id", "guild_client_request": "player_id", "guild_daily_counter": "player_id",
    "mail_asset_op": "player_id", "mail_state": "player_id", "trade_asset_op": "player_id",
    "match_authority_ticket": "player_id", "match_battle_completion": "battle_id",
    "match_battle_settlement_source": "player_id", "match_direct_intent": "owner_id", "match_formation": "battle_id",
    "match_join_intent": "player_id", "team_action_receipt": "actor_id", "team_authority": "team_id",
    "team_launch": "actor_id",
}


def test_hash_partitions():
    assert {t.table_name: t.partition for t in PLAN.tables if t.partition} == {
        name: (column, WORK_SHARDS) for name, column in HASH_PARTITIONS.items()
    }
    for name, column in HASH_PARTITIONS.items():
        keys = [TABLES[name].primary_key, *(index.columns for index in TABLES[name].indexes if index.unique)]
        assert all(column in key for key in keys), name  # TiDB 的限制：主键和唯一键都得含分区列


def test_every_primary_key_is_clustered():
    # 聚簇建表后改不了。没写子句的表靠迁移会话的 tidb_enable_clustered_index=ON，迁移最后整库再核一遍。
    old_layout = re.compile(r"\bNONCLUSTERED\b|SHARD_ROW_ID_BITS|PRE_SPLIT_REGIONS")
    files = [*(ROOT / "config").glob("*.sql"), *(p for p in SRC.rglob("*.py"))]
    assert [f.name for f in files if old_layout.search(f.read_text("utf-8-sig"))] == []


# -- 末尾热点索引 ---------------------------------------------------------------

# 规则与登记照 C++ 仓 tools/scripts/check_hot_tail_indexes.py：键里第一个时间列之前没有一列能把写入打散，全服的写入就都落在末尾
# 一个 Region 上，加节点分不开。新加这样的索引：没有读者就别加；能分区就分区；分不了就在最前面加 work_shard 列。
TIME_COLUMN = re.compile(
    r"(?:_ms|_at|_time|_until|_deadline|_ts|_day|_date|_ymd|period_key|week_key)$|^(?:created|updated|expires?)$"
)
SCATTERING_COLUMN = re.compile(
    r"(?:_id|_id_low|_id_high|_hi|_lo|_high|_low|shard|account|_hash|_token|stream_key|name_norm|pod_name)$|^(?:id|account)$"
)
FEW_VALUED_ID = re.compile(r"^(?:season_id|activity_id|dungeon_id|sku_id|market_id|\w*config_id)$")

_EXCEPTION_PATH = "只在例外路径写，平时近空"
_OPERATOR = "运营或审核操作才写，不随在线人数涨"
_ACCOUNT = "一个账号一生只写一两次（注销、改名、挂售），不随在线操作涨"
_MATCH_MANUAL = "玩家主动发起的功能或发奖时才写，不是每场战斗必经"
_PAID_ORDER = "付费单才写，不随在线操作涨"
JUDGED = {
    ("trade_commerce", "item_config_id,currency_type,fill_settled_ms,commerce_id"):
        "一种物品一个末尾，几百上千种；不是结案成交的行 fill_settled_ms 恒为 0，按打散的合同号散开",
    ("friend_capacity", "friend_count,created_ms"): "一个玩家一生只建一两次行；改计数的条目按建号时间散在段内",
    ("guild_trial_reward_owed", "created_ms"): _EXCEPTION_PATH,
    ("guild_war_credit_owed", "created_ms"): _EXCEPTION_PATH,
    ("guild_emblem_refund_owed", "created_ms"): _EXCEPTION_PATH,
    ("rank_mail_reward", "status,next_attempt_ms"): "封榜时成批插入，一次至多 1 万行；发奖由服务自己的循环按批领取",
    ("gm_recall_batch", "state,created_ms"): _OPERATOR,
    ("gm_recall_op", "status,next_attempt_ms,op_id,player_id"): _OPERATOR,
    ("gm_command", "command_type,created_ms,id"): _OPERATOR,
    ("gm_command", "command_type,status,created_ms,id"): _OPERATOR,
    ("chat_world_retraction", "accepted_ms,sender_player_id"): _OPERATOR,
    ("chat_platform_recheck", "accepted_ms,sender_player_id"): _EXCEPTION_PATH + "（平台在先行时限里没答复才补审）",
    ("account_directory", "deletion_state,deletion_execute_after_ms"): _ACCOUNT,
    ("account_role_ref", "state,held_ms,created_ms"): _ACCOUNT,
    ("account_role_rename", "state,updated_ms"): _ACCOUNT,
    ("account_role_trade", "state,created_ms"): _ACCOUNT,
    ("match_spectator", "updated_ms,player_id"): _MATCH_MANUAL,
    ("match_spectator_intent", "state,created_ms,player_id,request_high,request_low"): _MATCH_MANUAL,
    ("match_battle_script", "review_state,submitted_ms,script_id"): _MATCH_MANUAL,
    ("match_battle_script_review", "reviewed_ms,script_id,revision"): _MATCH_MANUAL,
    ("match_tournament_reward", "delivery_state,updated_ms,reward_id"): _MATCH_MANUAL,
    ("match_trial_challenge_card", "expires_ms,card_id"): _MATCH_MANUAL,
    ("match_tactical_puzzle", "state,published_ms,puzzle_id"): _MATCH_MANUAL,
    ("oms_order", "status,payment_deadline_ms"): _PAID_ORDER,
    ("commerce_delivery_intent", "status,created_ms,order_sn"): _PAID_ORDER,
    ("commerce_reversal_intent", "status,updated_ms,order_sn"): _PAID_ORDER,
    ("commerce_request_nonce", "expires_ms"): "商城内部签名请求一次一行、过期即删，频率跟着付费单走",
}


def hot_tail(columns) -> bool:
    for column in columns:
        if TIME_COLUMN.search(column):
            return True
        if SCATTERING_COLUMN.search(column) and not FEW_VALUED_ID.search(column):
            return False
    return False


def test_hot_tail_rule():
    assert hot_tail(("status", "next_attempt_ms")) and hot_tail(("created_ms",)) and hot_tail(("season_id", "updated_ms"))
    assert not hot_tail(("work_shard", "status", "updated_ms")) and not hot_tail(("player_id", "created_ms"))
    assert not hot_tail(("status", "category"))


def test_no_new_index_puts_every_write_at_one_tail():
    found = {
        (table.table_name, ",".join(key))
        for table in PLAN.tables
        if not table.partition  # 分了区的每条索引有 64 个末尾
        for key in (table.primary_key, *(index.columns for index in table.indexes))
        if hot_tail(key)
    }
    # match_spectator_intent 由观战那一路建表，没建之前不在 found 里
    assert found - JUDGED.keys() == set()
    assert {key for key in JUDGED.keys() - found if key[0] in TABLES} == set()


# -- 按主键的语句只读一个分区 ------------------------------------------------------

PARTITIONED_BY_PLAYER = "guild_asset_op|guild_client_request|guild_daily_counter|mail_asset_op|mail_state|trade_asset_op"
# 有意读多个分区的语句（按语句里的一段认）与原因。新写的语句不带 player_id 就会在这里红：先想能不能带上，再登记。
MULTI_PARTITION = {
    "guild": {
        "SELECT `player_id` FROM `guild_asset_op` WHERE `op_id`=%s LIMIT 2": "人工入口只有 op_id，先查它属于哪个玩家",
        "WHERE `status`=%s AND `next_attempt_ms`<=%s AND `lease_until_ms`<=%s AND `attempts`": "到期扫描，要看全部玩家",
        "WHERE `status`=%s AND `created_ms`<%s AND `op_id`>%s ORDER BY `op_id` LIMIT %s": "自动放弃的候选读，要看全部玩家",
        "WHERE `guild_id`=%s AND `kind`=%s AND `status`=%s AND `deadline_ms`>%s": "解散时按帮找还能中止的在途买断",
        "WHERE `guild_id`=%s AND `kind`=%s AND `ref_id`=%s AND `status`=%s LIMIT 1": "按帮查在途的徽记买断，下单的帮主可能已退帮",
        "o.`updated_ms` FROM `guild_asset_op` o": "回档对账按玩家列表查，player_id IN (…) 拼在下一段里",
        "FROM `guild_client_request` WHERE `created_ms`<%s LIMIT %s": "过期幂等记录清理的候选读，要看全部玩家",
        "FROM `guild_asset_op` WHERE `status` IN ( ) AND `next_attempt_ms`<%s LIMIT %s": "终态指令清理的候选读，要看全部玩家",
        "FROM `guild_asset_op` WHERE `status`=%s AND `created_ms`<%s AND `op_id`>%s": "自动放弃的候选读，要看全部玩家",
        "FROM `guild_asset_op` WHERE `status`=%s AND `created_ms`<%s ORDER BY `created_ms`": "人工处置列卡死的指令，要看全部玩家",
        "FROM `guild_daily_counter` WHERE `period_key` BETWEEN %s AND %s LIMIT %s": "过期计数清理的候选读，要看全部玩家",
    },
    "mail": {
        "FROM `mail_asset_op` WHERE `status`=": "到期扫描，要看全部玩家",
        "FROM `mail_asset_op` WHERE `status` IN (2,3,5)": "终态指令清理的候选读，要看全部玩家",
        "FROM `mail_state` s WHERE s.`mail_id`=m.`mail_id`": "过期清理：广播邮件的状态行散在全部玩家的分区里",
        "DELETE FROM `mail_state` WHERE `mail_id`=%s AND `claim_state` IN (0,1,3)": "删广播邮件的状态行，每个点开过它的玩家各一行",
        "NOT EXISTS(SELECT 1 FROM `mail_state` s WHERE s.`mail_id`=%s)": "删广播邮件之前确认各分区都没有状态行了",
    },
    "trade": {
        "FROM `trade_asset_op` WHERE `status`=%s AND `next_attempt_ms`<=%s": "到期扫描，要看全部玩家",
        "FROM `trade_asset_op` WHERE `status`=%s AND `stream`=%s AND `tx_type`<>%s": "自动放弃的候选读，要看全部玩家",
        "FROM `trade_asset_op` WHERE `receipt_ack_pending`=1": "托管回执确认的翻页，要看全部玩家",
        "FROM `trade_asset_op` WHERE `status` IN ( ) AND `next_attempt_ms`<%s": "终态指令清理的候选读，要看全部玩家",
        "FROM `trade_asset_op` WHERE `ref_kind`=2 AND `ref_id`=%s": "按合同找名下的全部指令行，不能按当前买卖双方收窄",
        "FROM `trade_asset_op` WHERE `op_id`=%s LIMIT 2": "人工入口只有 op_id",
        "FROM `trade_asset_op` WHERE `status`=%s AND `created_ms`<%s ORDER BY `created_ms`": "人工处置列卡死的指令，要看全部玩家",
    },
}


def sql_strings(path: Path) -> list[str]:
    """源码里每个字符串表达式的文本；模块级、类级的常量按值代入，求不出值的项换成一个空格。"""
    tree = ast.parse(path.read_text("utf-8-sig"))
    constants = {
        item.targets[0].id: item.value
        for scope in ast.walk(tree) if isinstance(scope, (ast.Module, ast.ClassDef))
        for item in scope.body
        if isinstance(item, ast.Assign) and len(item.targets) == 1 and isinstance(item.targets[0], ast.Name)
    }

    def text(node, depth=0) -> str:
        if isinstance(node, ast.Constant):
            return str(node.value)
        if depth < 8:
            if isinstance(node, ast.JoinedStr):
                return "".join(text(value, depth + 1) for value in node.values)
            if isinstance(node, ast.FormattedValue):
                return text(node.value, depth + 1)
            if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
                return text(node.left, depth + 1) + text(node.right, depth + 1)
            name = node.id if isinstance(node, ast.Name) else node.attr if isinstance(node, ast.Attribute) else None
            if name in constants:
                return text(constants[name], depth + 1)
        return " "

    found: list[str] = []

    def visit(node) -> None:
        if isinstance(node, (ast.JoinedStr, ast.BinOp)) or isinstance(node, ast.Constant) and isinstance(node.value, str):
            found.append(text(node))
        else:
            for child in ast.iter_child_nodes(node):
                visit(child)

    visit(tree)
    return found


@pytest.mark.parametrize("service", sorted(MULTI_PARTITION))
def test_statements_on_partitioned_tables_name_the_player(service):
    table_use = re.compile(rf"\b(?:FROM|JOIN|UPDATE)\s+`?(?:{PARTITIONED_BY_PLAYER})\b")
    player_equals = re.compile(r"\bplayer_id`?\s*(?:=\s*(?:%s|\w+\.)|IN\s*\()")
    registered, used, problems, checked = MULTI_PARTITION[service], set(), [], 0
    for path in sorted((SRC / service).glob("*.py")):
        for sql in (" ".join(text.split()) for text in sql_strings(path)):
            uses = len(table_use.findall(sql))
            if not uses:
                continue
            checked += 1
            if len(player_equals.findall(sql)) >= uses:
                continue
            matches = {fragment for fragment in registered if fragment in sql}
            used |= matches
            if not matches:
                problems.append(f"{path.name}: {sql[:200]}")
    assert problems == []
    assert registered.keys() - used == set()  # 语句没了，登记也要删
    assert checked >= 10
