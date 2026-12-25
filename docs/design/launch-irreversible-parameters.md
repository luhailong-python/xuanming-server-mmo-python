# 上线后改不了的参数（Python 版）

> 状态：2026-12-24 第一版，对照 C++ 仓同名文档（`docs/design/launch-irreversible-parameters.md`，提交 `1b3848507`）。行号与 C++ 版相同，方便逐行对账；为什么这样取值、历次改动看 C++ 版。
> 项目还没上线：表里的值现在都能改，改完清库即可。从上线那一刻起按本表执行。
> 位置只写文件和符号名，不写行号。文件、用例是否真的存在，由 `tests/test_launch_irreversible_parameters.py` 核对。

## 0. 什么算单向门

满足任意一条，上线后就不能随手改：

1. 它算出的结果写进了持久数据的主键、索引或行内容，读的时候要按同一个公式再算一遍才找得到；
2. 它决定了已经发出去的 id，改了之后新 id 可能撞上老 id；
3. 它在别人手里：已发布的客户端、第三方平台、别的地域。

「真要改」分三档。**永不**：没有迁移路径，或等于重建整套数据。**只加**：只能加，已有的值不能动。**重建**：能改，要停写重建表、排空队列，或丢一段可丢的数据。

每一行都由字面金样守着：期望值写死数字，不引用被测常量（用被测常量拼期望值，常量改了它照样通过）。两版必须一致的，向量与 Go 的金样是同一组。

**红了怎么办。** 上线前：代码、本表那一行、金样三处一起改，C++ 版也要改的先改 C++ 版。上线后：先看那一行的「真要改」，写着「永不」就撤回改动。

## 1. 分片常量与分片函数

| 参数 | 值与位置 | 为什么定死 | 谁守着 | 真要改 |
|---|---|---|---|---|
| **1.1 存档库数 K 与新号落库** | 新号落第 `player_id % K` 个库，K 为 1..1000，由环境变量 `LOGIN_STORAGE_SHARDS` 给，缺省 1（生产 TiDB 用 64）。`src/xuanming/login/config.py` 的 `LoginConfig.storage_id_for`；`src/xuanming/data_service/config.py` 的 `storage_ids`、`src/xuanming/db/config.py` 的 `storage_ids` 要恰好列全这 K 个编号 | 落点在建角时写进目录，之后只认目录。减 K 会让后面的库掉出清单，里面的老号存不了盘 | `test_player_store_placement`。编号不在 `storage_ids` 里，data_service 拒绝建角 | 只加：预建新库、改清单，新库只收新号 |
| **1.2 存档库编号与库名** | `storage_id = 1000000 + 地域码 × 1000 + 片号`，库名 `player_store_<storage_id>_db`。`src/xuanming/db/model.py` 的 `FIRST_STORAGE_ID`、`storage_db_name` | 编号写在每名玩家的目录行里，库名由编号唯一派生 | `test_player_store_placement`（字面值 1001007、1063999） | 永不 |
| **1.3 目录片数与片号** | K 个库，K 是 64 的约数，`[data_service_node].logical_shards`，缺省 1；**上线环境按 64 建**。玩家片 `player_id % 64 % K`，账号片、名字片 `crc32(原字节) % 64 % K`。`src/xuanming/data_service/shards.py` 的 `slot_of_player`、`slot_of_key`；库名 `<基名>_00`…（K = 1 时就是基名），由同一文件的 `directory_databases` 派生 | 片号是按键算出来的寻址，后面没有别的目录兜底。以 K = 1 上线，以后就只能一直是 1。每个库的 `directory_shard` 记着自己是几片里的第几片，建表时写，服务启动时核，对不上拒绝启动 | `test_directory_slots`（向量由 Go `dirshard` 算出）、`test_a_directory_shard_knows_which_slot_it_is_and_only_slot_zero_has_the_global_tables` | 永不 |
| **1.4 路由行分片** | `route_shard = player_id % 64`，`player_route` 主键 `(route_shard, player_id)`。`src/xuanming/data_service/model.py` 的 `ROUTE_SHARDS`、`config/data_service_schema.sql` | 片号是聚簇主键的第一列 | `test_route_row_shard`；建表语句里的 CHECK `chk_route_shard` | 永不 |
| **1.5 收件箱行分片** | 64 片，`shard = mix64(player_id) % 64`，`mix64` 是 splitmix64 的终结函数。`src/xuanming/player_inbox/model.py` 的 `SHARD_COUNT`、`mix64`、`row_shard` | 改了之后按玩家读写找不到老行，幂等判重跟着失效，同一条指令可能入账两次 | `test_inbox_row_shard`（与 Go `TestRowShard`、`TestMix64MatchesSplitMix64` 同一组向量） | 永不 |
| **1.6 审计发件箱片号** | 每个存档库 16 片，`mix64(player_id) % 16`。`src/xuanming/db/model.py` 的 `AUDIT_OUTBOX_SHARDS`、`audit_shard_of` | 片号是主键第一列。它是队列表：转发每轮扫全部片、按行键删，不按玩家重算 | `test_audit_outbox_shard`（与 Go `TestAuditShardOf` 同一组向量） | 重建：换算法随时可以；减片之前先把发件箱排空 |
| **1.7 流水与快照分桶** | 16 桶，`shard = id % 16`。`src/xuanming/data_service/sql_audit.py` 的 `AUDIT_SHARDS` | 桶号写在 `transaction_log`、`player_snapshot` 每一行里，按时间的查询用 `shard IN (0..15)` 枚举；减桶之后高桶号的老行查不到 | `test_audit_buckets_are_all_scanned` | 永不 |
| **1.8 写者闸门槽** | Python 没有这张表（多个 data_service 副本靠行锁与唯一键互斥） | — | — | — |
| **1.9 投榜来源片** | 64 片，`battle_id % 64`；榜侧上限 1024。`src/xuanming/match/rating.py` 的 `RANK_SOURCE_SHARDS`、`rank_source_shard`，`src/xuanming/rank/model.py` 的 `MAX_SOURCE_SHARDS` | 片号在 `match_rank_source`、`match_rank_outbox` 的主键里，封榜时比对各片游标之和，加片减片都会对不上账 | `test_rank_source_shard`（与 Go `TestRankSourceShardGolden` 同一组向量） | 永不 |
| **1.10 聊天世界频道段** | 8 段，流键 `world-v3:<player_id % 8>`。`src/xuanming/chat/model.py` 的 `WORLD_STREAM_SHARDS`、`world_stream_key` | 流键写在每条世界消息行里，换键之后旧历史读不到 | `test_world_stream_key` | 重建：只在清聊天库时改 |
| **1.11 主键聚簇属性** | 所有表的主键在 TiDB 上都是聚簇的。建表会话钉 `tidb_enable_clustered_index=ON`，迁移最后整库再核一遍。`src/xuanming/ops/schemamigrate.py` 的 `apply_plan` | TiDB 不能把聚簇与非聚簇互转 | `test_every_primary_key_is_clustered`、`test_tidb_layout_is_set_up_and_repeatable` | 重建整张表 |
| **1.12 匹配库热表分区数** | 64。九张表在 TiDB 上各按一列 id 哈希分区，MySQL 上不分区。`config/match_schema.sql` | 分区子句在建表语句里，改不了已经建好的表；分区列必须在主键里 | `test_hash_partitions`、`test_tidb_layout_that_cannot_change_in_place_is_manual` | 重建：逐张 `ALTER TABLE … PARTITION BY`，期间停写 |
| **1.13 后台分工片数与按玩家分区的表** | 64。`src/xuanming/data/id_segments.py` 的 `WORK_SHARDS`、`work_shard`。按 `player_id` 分 64 区的六张表：`mail_asset_op`、`mail_state`、`guild_asset_op`、`guild_client_request`、`guild_daily_counter`、`trade_asset_op`。存成 `work_shard` 列的：`friend_request`、`trade_commerce`、`mail_message`、`payment_intent`、`payment_txn`、`guild_trial_lobby`、`guild_trial_launch`、`guild_trial_battle`、`guild_war_bounty`、`guild_war_battle`、`guild_jianghu_grudge_applied` | 分区数建表后改不了；片数改小，存量行里超出范围的片号没有人扫 | `test_work_shards`、`test_hash_partitions` | 重建，同 1.12 |

读这张表要记住：存档库的落点记在目录里，K 只是新号的分母，所以「只加」；1.4、1.5 的片号是算出来的寻址，所以「永不」。队列表会排空，算法可以换；账本、收件箱的行要长期按片号读，不能换。

**取模之前 id 必须是打散过的。** `id % 64` 只有在低位均匀时才均匀。永久 id 一律由 data_service 发、经 `mix_guid` 打散；不要用「毫秒 + 节点 + 序号」拼 id：序号每毫秒从 0 起，低 6 位几乎恒为 0，所有行挤进第 0 片、第 0 个分区。

**第二级分片落在按 `id % N` 分出来的库或片里时，要先 `mix64` 再取模**（1.6 就是这样），否则同一个库里的玩家只用到第二级的少数几片。

## 2. 发号

| 参数 | 值与位置 | 为什么定死 | 谁守着 | 真要改 |
|---|---|---|---|---|
| **2.1 计数器位布局** | 63 位：`[地域 6][时间 33，秒][序号 24]`。`src/xuanming/data/id_segments.py` 的 `reserve_ids`、`ID_TIME_BITS`、`ID_SEQ_BITS` | 各地域靠最高 6 位互不相交；时间下限保证库从备份恢复、记录退回去之后，新号仍在发过的号之上 | `test_id_counter_layout`（字面值 `144551395691855872`，与 Go `TestCounterLayoutGolden` 相同） | 永不 |
| **2.2 时间纪元** | `1767225600`（2026-01-01 00:00:00 UTC），同一文件的 `ID_EPOCH_UNIX` | 纪元调晚，时间下限变小，可能落到发过的号之下 | `test_id_counter_layout` | 永不 |
| **2.3 打散函数** | 63 位上的 splitmix64 变体，同一文件的 `mix_guid` | 对外的 id = `mix_guid(计数器值)`，是一一映射。换了常量，新号会落到老号占用的值上 | `test_mix_guid`（与 Go `TestMixID_Golden`、C++ `MixGuidMatchesGoGolden` 同一组 14 个向量） | 永不 |
| **2.4 发号地域码** | 1..63，`[data_service_node].id_issuer_region`，漏写拒绝启动。`src/xuanming/data_service/config.py` 的 `id_issuer_region` | 两个地域用同一个码会发出相同的 id | `test_cluster_example_config_and_secret_rules` | 只加：可以换一个没用过的新码，旧码永不再用 |
| **2.5 发号记录** | `data_service_id_counter` 一行（目录分片时在第 0 片），`src/xuanming/data_service/sql_store.py` 的 `allocate`。Python 没有 C++ 版那套全局登记处（两套 etcd 加登记处互相作证） | 记录只增不减是唯一性的前提 | `test_id_segments_and_unimplemented` | 没有「改」。地域码由运维登记，一个码一生只给一个部署用；**同一个地域从 C++ 版切到 Python 版（或切回去）必须换一个没用过的码**，因为 C++ 版按 2^32 个号一块预留，发过的号可能超前时钟几分钟到几小时 |

## 3. 账号与名字的键

| 参数 | 值与位置 | 为什么定死 | 谁守着 | 真要改 |
|---|---|---|---|---|
| **3.1 账号键** | 前缀 + 平台给的用户标识，按原字节存。`apple_`、`google_`、`wx_`（微信与微信小游戏）、`qq_`、`dy_`：`src/xuanming/login/auth_providers.py`；`passport_`：`src/xuanming/login/passport.py` 的 `PASSPORT_ACCOUNT_PREFIX` | 账号键是账号目录的主键。前缀或大小写处理一改，老玩家登录进来就是另一个空账号 | `test_account_keys_and_auth_types`、`test_each_channel_calls_its_own_endpoint_and_names_the_account_by_unionid`、`test_identity_tokens_are_verified_and_used_once` | 只加新前缀 |
| **3.2 缺 unionid 时不回落 openid** | 微信、QQ、小游戏的 `LOGIN_<渠道>_REQUIRE_UNIONID` 缺省都是 true。`src/xuanming/login/auth_providers.py` 的 `_require_unionid` | openid 每个 App 各不相同。开了回落，同一个人在不同 App 下变成几个合不回来的账号 | `test_a_missing_unionid_is_refused_unless_openid_accounts_are_allowed` | 开过回落之后建的账号永久按 openid。上线前把各 App 绑到同一个开放平台主体，保持缺省 |
| **3.3 登录方式名** | `password`、`access_token`：`src/xuanming/login/logic/login.py` 的 `resolve_account`；`wechat`、`qq`、`wechat_minigame`、`douyin_minigame`、`apple`、`google`、`passport`、`satoken`：`src/xuanming/login/auth_providers.py` 的 `CHANNELS` | 客户端用这个字符串选登录方式，写死在已发布的包里 | `test_account_keys_and_auth_types` | 只加 |
| **3.4 名字归一化** | `NFKC → 去首尾空白 → 逐字小写`。玩家名 `src/xuanming/data_service/names.py` 的 `normalize`，帮名 `src/xuanming/guild/model.py` 的 `guild_name_norm`；空白与小写的口径是同一文件的 `GO_SPACE`、`go_lower` | 归一结果是名字表的主键、帮名的唯一键。公式一改，重名漏判，老名字找不到 | `test_name_normalization`（与 Go `TestNormalize`、`TestGuildNameNorm` 同一组向量，另加两个 Python `str.lower()` 会算错的字） | 永不。升级 Python 大版本之前先跑这一条：Unicode 表更新也算改公式 |

## 4. 每次部署必须照传的参数

一个地域以后每次部署都要给同样的值，回滚也一样。

| 参数 | 值 | 为什么定死 | 谁守着 | 真要改 |
|---|---|---|---|---|
| **4.1 存档库地域码** | 环境变量 `LOGIN_PLACEMENT_REGION`，0..63，缺省 0。它和发号地域码是两回事：发号码可以换，它不动 | 决定存档库编号和库名（1.2） | `test_player_store_placement` | 永不 |
| **4.2 发号地域码** | `id_issuer_region` | 见 2.4 | `test_cluster_example_config_and_secret_rules` | 只加（换码） |
| **4.3 目录片数** | `logical_shards`，64 的约数 | 见 1.3 | `test_directory_slots` | 永不 |
| **4.4 存档库数** | 环境变量 `LOGIN_STORAGE_SHARDS`，连同 data_service、db 两处的 `storage_ids` | 见 1.1 | `test_player_store_placement` | 只加 |
| **4.5 全局号源登记处** | Python 没有。地域码台账由运维自己记，规则见 2.5 | 地域码的唯一性只能靠共用的台账 | — | — |
| **4.6 全局库名** | `mmorpg_global`（目录各片与流水库 `mmorpg_global_ledger` 都从它派生），以及各服务自己的库名（`config/cluster.example.toml` 的 `mysql_database`） | 建表工具与服务读同一份配置，改名等于换一个空库 | `test_directory_database_names`、`test_schemamigrate_uses_the_databases_the_services_use` | 重建（停服改库名） |
| **4.7 TiDB `tidb_enable_check_constraint`** | ON，建表之前打开 | TiDB 缺省不执行 CHECK，关着的时候建表会把约束丢掉，建完再开不补 | `test_tidb_must_enforce_checks_before_tables_with_checks_are_created`（没开就拒绝建表，服务也拒绝启动） | 开了不要再关 |
| **4.8 TiDB `new_collations_enabled_on_first_bootstrap`** | true。Python 没有核对它，开服时人工确认 | 只在集群首次初始化时生效 | — | 重建集群 |

## 5. 已有规则，这里只引用

- proto 字段号、枚举值、消息号：删了写 `reserved`，不复用。大富翁是 Python 自有的玩法，它的消息号从 10000 起、账本字段号 10000～10002，由 `tools/sync_from_cpp.py` 保住，上线后同样不能改。
- 配表行 id 与位图：删掉的行 id 永不复用，`src/xuanming/ops/table_exporter.py` 的台账（`retired=<id>`）与位序表检查守着；规则见 `docs/rules/bit-storage-and-table-ids.md`。
- tip 码：只由 C++ 仓的 `Tip.xlsx` 导表发号，Python 只读。

## 6. 判过、不算单向门的

- **Kafka 分区数**（`src/xuanming/ops/kafka_topics.py`）：分区数是寻址的一部分，不能原地改，但有换代机制（所有服务一起换 `kafka_generation`，用新的 `_g<N>` topic）。
- **TiDB 预切的切点与 `merge_option`**：只影响写入分散，随时能在线再切。
- **发号的步长**：记录里存的是绝对计数器值，一次领多少随时可调。
- **Redis 里的短暂分桶、Kafka 副本数、连接池大小**：不进持久数据。
