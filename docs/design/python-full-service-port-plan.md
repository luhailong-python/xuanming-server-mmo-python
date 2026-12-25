# Python 全业务服务去 Go 化移植设计方案

> 关联权威参考源：`xuanming-server-mmo-cpp/go/`（只读参照，不修改 C++/Go 仓库任何代码）
> 目标仓库：`xuanming-server-mmo-python`（全部在 `main` 分支推进，每阶段联调验证通过后提交并推送）

## 1. 需求分析

- **核心目标**：将 `xuanming-server-mmo-python` 集群模式目前仍依赖的外部 Go 业务服务全部移植为纯 Python 服务，使整个业务集群（Gate、Scene、Battle、Portal、Login、DataService 及所有微服务）均由 Python 实现；仅保留 Redis、etcd、Kafka、MySQL/TiDB 等基础设施组件。
- **兼容性要求**：
  - 沿用 C++/Go 权威 `proto/` 契约与 `tools/build_protocol.py` 代码/描述符生成机制；
  - 线协议、gRPC 路径、服务间 HMAC/Ed25519 鉴权、Redis 键与 Lua 脚本、MySQL/TiDB 表结构、etcd 注册键、Kafka 主题分区与 C++/Go 保持对齐，确保单服务独立替换与端到端联调一致；
  - 战斗玩法保持现有 Python 实现不变。
- **技术栈约束**：全部基于 Python 标准库与项目既有依赖（`asyncio`、`grpcio`/`grpc.aio`、`protobuf`、`aiomysql`、`redis.asyncio`、`aiokafka`、`cryptography`、`aiohttp`），不引入未经程序确认的新第三方库。

## 2. 思想分析

- **以契约和状态机为中心，不照搬 Go 样板**：
  - Go 侧因历史演进与 go-zero 脚手架存在大量生成包装、运维子命令与多套历史兼容路径；Python 版严格以**对外 RPC 契约、持久化状态机、并发防错（Fence/CAS/幂等键）**为单一事实源，用 Python `asyncio` + `dataclass(frozen=True)` + `Protocol` 表达同等语义。
- **Actor / 边界隔离原则**：
  - 跨服务、跨节点通信全部走不可变 Protobuf 消息（gRPC / Kafka）；服务内部按职责拆分为 `config`（配置校验）、`model`/`errors`（领域值对象与错误码）、`store`（SQL/Redis 持久化）、`service`（gRPC 适配与鉴权）、`node`（生命周期与 etcd 注册）。
  - 服务内部采用清晰直接的方法调用，避免无意义的内部消息化过度设计。
- **模式选型说明**：
  - **Repository / Adapter（仓储与适配器模式）**：将 SQL/Redis 存储抽象为 `Protocol`，在单元测试中注入内存双生体（in-memory twin）并在具备真实 MySQL/Redis 时无缝切换真实存储，解决外部基础设施不可达时无法回归测试的痛点。
  - **Chain of Responsibility / Decorator（鉴权包装器）**：统一复用于 `grpc_runtime.serve_grpc` 的服务间 HMAC 校验与 Gate Ed25519 会话校验，避免每个 RPC 重复编写验签逻辑且防止漏校验（fail-closed）。
  - **Strategy（路由与分派策略）**：`client_rpc_router` 与 `match` 房间分配将节点发现、释放轨道过滤与负载均衡策略解耦，便于水平扩展与独立测试。

## 3. 设计分析

### 3.1 服务分层与移植全量清单

| 阶段 | 服务 | 端口 | 核心存储 / 依赖 | 现状 |
|---|---|---|---|---|
| 已完成 | `login` | 53000 | LoginRedis / PlayerRedis / Kafka / DataService / PlayerLocator / SceneManager | 已移植主链路（`src/xuanming/login/`） |
| 已完成 | `data_service` | 9000 | MySQL/TiDB / etcd | 已移植主链路 11 RPC（`src/xuanming/data_service/`） |
| 阶段 1A | `db` (`player_store`) | 6000 | MySQL/TiDB / etcd | 待移植：玩家数据 Load/Save/CAS 与入场围栏 |
| 阶段 1A | `player_locator` | 50300 | PlayerRedis (Lua) / etcd | 待移植：玩家在线态、租约、世代与位置路由 |
| 阶段 1B | `client_rpc_router` | 50600 | etcd / 下游 gRPC | 待移植：Gate ForwardRequest 路由、元数据透传与白名单 |
| 阶段 1B | `player_inbox` | 50950 | MySQL/TiDB / etcd | 待移植：GM/战斗/邮件/交易收件箱 Enqueue/Fetch/Ack 游标 |
| 阶段 1C | `scene_manager` | 60000 | SceneControlRedis / etcd / Scene gRPC / Kafka | 待移植：场景注册、EnterScene、跨线/切图与负载调度 |
| 阶段 1C | `match` | 50500 | Redis / etcd / Battle gRPC / Scene gRPC | 待移植：组队、匹配、战斗房间分配与结算协调 |
| 阶段 2A | `content_guard` | 50700 | 词库 / 内存 / etcd | 待移植：敏感词检测、替换与限流 |
| 阶段 2A | `chat` | 50200 | MySQL/TiDB / Redis / Kafka / ContentGuard | 待移植：世界/区服/队伍/私聊发送、窗口与历史查询 |
| 阶段 2A | `mail` | 50400 | MySQL/TiDB / PlayerInbox / DataService | 待移植：系统与玩家邮件投递、读取、附件领取与删除 |
| 阶段 2A | `rank` | 50800 | Redis ZSET / MySQL/TiDB / Mail | 待移植：榜单更新、分页查询与结算快照 |
| 阶段 2B | `friend` | 50100 | MySQL/TiDB / Redis / PlayerLocator | 待移植：好友申请、关系维护、黑名单与在线态 |
| 阶段 2B | `payment` | 50900 | MySQL/TiDB / PlayerInbox / DataService | 待移植：订单创建、回调核销幂等与发货投递 |
| 阶段 2B | `trade` | 50920 | MySQL/TiDB / DataService / PlayerInbox | 待移植：上架/购买/撤销/托管与资产一致性围栏 |
| 阶段 2B | `guild` | 50930 | MySQL/TiDB / Redis / DataService | 待移植：公会创建、审批、权限、仓库与公告 |

### 3.2 统一工程规范

- **包结构**：每个独立服务位于 `src/xuanming/<service_name>/`，包含 `__init__.py`、`config.py`、`errors.py`、`model.py`、`store.py`（及 `sql_store.py`/`redis_store.py`）、`service.py`、`node.py`。
- **CLI 入口**：统一接入 `python -m xuanming <service-cmd> --config <toml>`（或 `run <role>`），配置段集中在 `config/cluster.example.toml`。
- **Schema 文件**：每个需要 MySQL/TiDB 的服务在 `config/<service>_schema.sql` 维护与 Go 一致的权威 DDL。
- **鉴权与协议**：复用 `src/xuanming/grpc_runtime.py` 的 `serve_grpc`、`GrpcClient`、`sign_service_call`、`verify_service_call` 与 `cluster.EtcdDirectory`。若发现 `proto/` 落后于 C++ 权威源，先同步 `.proto` 并通过 `python tools/build_protocol.py` 重新生成 `src/xuanming/contracts/schema.pb`。

## 4. 漏洞分析与风险控制

1. **鉴权与越权风险**：
   - 所有涉及资产/角色/状态的内部 RPC（`db`、`player_inbox`、`data_service`、`scene_manager`、`match`、`payment`、`trade`）必须强制 fail-closed：未配置密钥或验签失败直接返回 `PERMISSION_DENIED` / `UNAUTHENTICATED`，严禁开发默认放行。
   - `client_rpc_router` 必须严格校验客户端 `message_id` 是否允许外网路由（`client_protocol=True` 或显式允许的内部消息如 Gate 签名的 `RenewSession`），同时透传并校验 `x-session-detail-bin` 请求/响应头，防止伪造会话身份。
2. **并发与脏写风险（Fence / Epoch / CAS）**：
   - `db` 写入必须校验 `owner_epoch` / `version`（CAS），旧 Scene 迟到写包不得覆盖新主人的持久化快照。
   - `player_locator` 必须使用与 Go 字节级一致的 Redis Lua 原子脚本处理登录世代、租约续期与离线清理，防止并发登录导致的双在线或旧连接误踢新连接。
   - `player_inbox` 游标确认与 `payment` 回调核销必须使用数据库唯一键 + 事务状态机保证严格幂等，杜绝重复发奖/刷物。
3. **协议与依赖漂移风险**：
   - `aiomysql` 0.3.2 与 `PyMySQL` 1.2.4 存在 `bytes` 参数转义缺陷，SQL 二进制字段统一使用 `UNHEX(%s)` 或 `hex()` 安全编码，避免静默写坏 blob。
   - 任何从 C++ 同步的 proto 变更都需跑全量 `pytest`，确保不破坏已有 Gate/Scene/Battle/Login 测试。
4. **验证边界风险**：
   - 单元测试默认以内存双生体 + 真实 `grpc.aio` 环回验证；对 SQL/Redis/etcd 服务提供可选的真实基础设施集成测试，同时构建纯 Python 进程级主链路联调测试（Gate → Router → Login → DataService → PlayerLocator → SceneManager → Scene → DB → PlayerInbox → Match → Battle）。

## 5. 步骤分析

1. **阶段 1A（存储与定位底座）**：移植 `db`（`player_store`）与 `player_locator`，打通玩家数据持久化与在线态围栏；编写单测与全量回归，提交并推送。
2. **阶段 1B（路由与可靠投递）**：移植 `client_rpc_router` 与 `player_inbox`，打通 Gate 路由转发与 Scene 异步发奖/终局投递；编写单测与全量回归，提交并推送。
3. **阶段 1C（场景调度与匹配编排）**：移植 `scene_manager` 与 `match`，彻底闭合“登录 → 选区 → 进场景 → 切图 → 组队匹配 → 进战斗 → 结算回写”纯 Python 全集群主链路；补充端到端联调测试，提交并推送。
4. **阶段 2A（内容安全、聊天、邮件、排行）**：移植 `content_guard`、`chat`、`mail`、`rank`，提交并推送。
5. **阶段 2B（社交与经济系统）**：移植 `friend`、`payment`、`trade`、`guild`，完成全业务服务去 Go 化并跑通全量验证，最终提交并推送。

## 6. 执行步骤

每个阶段均严格执行以下闭环：
1. 只读分析 `xuanming-server-mmo-cpp/go/<service>` 契约、鉴权、DDL/Lua/etcd 细节并核对 `proto/` 差异；
2. 如有协议缺口，同步权威 `.proto` 并运行 `.venv\Scripts\python tools/build_protocol.py`；
3. 按 `src/xuanming/<service>/` 分层实现服务、配置、Schema、CLI 入口；
4. 编写面向真实 `serve_grpc` 环回与已有 Python 客户端对接的 `pytest` 回归测试（含异常/越权/并发围栏用例）；
5. 运行 `.venv\Scripts\python -m pytest -q` 全量通过后，在 `main` 分支按中文提交规范 `git commit` 并 `git push origin main`。

## 7. 阶段 3：全功能生产级补齐（零遗留停用面）

在 14 个核心与外围微服务主干全部跑通之后，阶段 3 彻底消除各服务的“可选/未移植/停用占位”缺口，分两批并行闭环：

- **Wave 3A**：
  1. `data_service`：补齐实名、账号注销、角色过户（Begin/Confirm/Cancel/Transfer/CheckSlot/AckDrain）、改名、外观同步、渠道身份、PlayerStore 写权核查与快照查询；
  2. `login`：补齐登录排队（ControlRedis 队列）、Gate 排空迁移、区服角色数查询、实名/防沉迷/账号注销、`LoginAdmin` 管理接口、生产口令认证与 `ContentGuard` 接入；
  3. `payment`：补齐微信支付、支付宝、微信小游戏、抖音小游戏、Apple AppStore、Google Play 六大生产渠道签名校验/加解密/查询退款适配器与 `MinorSpendingGate="realname"` 接入；
  4. `trade`：补齐官方商城 HTTP HMAC 轮询与支付撤销（`REVERSING`/`REVERSED`）、11 个 RMB 寄售/提现接口与角色过户协调流程；
  5. `guild`：补齐公会捐献/商店完整 `AssetOp` 扣发账本闭环与公会试炼大厅/匹配发车/战果结算；
  6. `match`：补齐战斗剧本 CRUD 与审核、Elo 积分与排行出箱推送、排位赛 V1 接口与队伍预设确认。
     **2026-12-25 更正**：当时只有天梯分和排位的计算函数，没有生产代码调用，对局打完并不入账。12-24 才接上，由对齐窗口重写，见 [python-parity-20261225.md](python-parity-20261225.md)「匹配、论剑」一行。
- **Wave 3B**：
  7. `content_guard`：补齐微信/抖音外部平台审核适配器与 `GetPlayerChannelIdentity` 缓存路由器；
  8. `player_locator`：补齐月卡托管恢复（`hosted_resume`）与死 Gate 清理对账器；
  9. `scene_manager`：补齐世界分线目录定时发布、空闲实例/拆场/死节点后台清理与死写权释放；
  10. `mail`：补齐 Kafka 邮件变更提醒推送（`event_id=39`, `msg_id=264`）与过期邮件清扫器；
  11. `ops` 运维工具：补齐 Python 版全库 Schema 校验迁移器（对应 Go `schemamigrate`）与配置表打包校验工具（对应 Go `table_sync`）。
- **阶段四（Java 剩余服务全量移植、门户补齐与运行时接线，已完成）**：
  1. `mall_game`（`src/xuanming/mall_game/`、`config/mall_game_schema.sql`）：完整移植 46 组官方商城/支付/修订/交付/退款/扣回/RMB 寄售/人工兜底/Mock HTTP 路由与 28 张表 DDL，并与 `payment.mall_client`、`trade.mall_adapter` 真回环互通（门户的商城转发后来删掉了，后台直接连商城）。
  2. `gm_admin`（`src/xuanming/gm_admin/`、`config/gm_admin_schema.sql`）：完整移植 23 组 GM 路由（概览、玩家查询、个人/系统/三阶段全服邮件活动、7 类在线玩家 GM 命令与审计流水）。
  3. `portal` 补齐与 `config_node`（`src/xuanming/portal_account.py`、`portal_admin_tables.py`、`config_node/`）：补齐 `/api/real-name`、`/api/account/delete`、`/api/account/delete/cancel` 与 `/admin/tables`（etcd CAS 配置表指针），并移植 `config_node` 只读查询与原子热重载服务。
  4. 运行时装配与配置表同步：`src/xuanming/runtime.py` `_login()` 接入排队、防沉迷、口令库（`config/login_schema.sql`）、注销、内容风控、合服刷新与 `KillSwitch`；`player_locator` 支持按区路由 `SceneManager`；同步 12 张缺失配置表（总计 61 张，含 `RankedPreset`/`RankedRule`）并接入 `match/ranked.py`；`schemamigrate` 覆盖全部 15 库 154 表。
- **阶段五（C++ Scene 新增系统 + Go 运维 CLI & 生产加固原语，已完成）**：
  1. 协议同步：补齐 `player_afk_pass`、`player_appearance`、`player_season`、`player_trial_journal`、`player_bag`（装备打造 5 RPC）、`player_pet`（宠物商店/词条洗炼 5 RPC）与 `message_id.txt`（453–458）并重编 `schema.pb`。
  2. Scene 新系统接入 `runtime.py`：`SceneGmCommands`（`SceneNodeGrpc.GmExecutePlayerCommand` 7 类在线 GM 命令与 `gm_admin` 字节级兼容）、`SceneAfkPass`、`SceneAppearance`（含试用自动到期）、`SceneSeason`、`SceneTrialJournal`、`SceneEquipCraft` 与 `ScenePets` 扩展。
  3. 生产加固与运维 CLI：`ops/resilience.py`（`ClockCheck`、`DbGuard`、`LiveViewGate`、`LoopLiveness`）、`grpc_runtime.py`（服务端 `MaxConnectionAge=15m` + 客户端 Keepalive）、`ops/dbcheck.py` 与 `ops/admin_cli.py`（`identitykeygen`、`password-admin`、`lexicon`、`merge-zone`、`data-consistency-check`），全部接入 `__main__.py`。
- **阶段六（角色改名、结算联动、纯 Python 压测机器人与容器/K8s 编排，已完成）**：
  1. `SceneRename`（`src/xuanming/nodes/scene_rename.py`）与 `BattleSettlement` 成长联动（`season` / `trial_journal` / `equip_craft`）全部接入 `runtime.py`；同步 `client_player_common.proto` 与 `transaction_log.proto` 并重编 `schema.pb`。
  2. 纯 Python `robot` 客户端（`src/xuanming/robot/`，支持 Portal HTTP + Gate TCP/WebSocket + Battle TCP、8 组全功能冒烟场景与并发压测器），已接入 `xuanming robot`。
  3. 纯 Python 容器与编排清单（`deploy/Dockerfile` 非 root UID 10001、`deploy/docker-compose.yml` 全 23 服务零 Go/Java、`deploy/k8s/` Kustomize 清单）与最后 3 项运维小工具（`kafka-dlq`、`devpay-notify`、`battle-script-review`）。
- **阶段七（全部离线工具、物理搬库与 Sa-Token 认证全量纯 Python 化，已完成）**：
  1. `table_exporter`（`src/xuanming/ops/table_exporter.py` + `tools/data_table_exporter/run.py`）：纯标准库 `.xlsx`/`.csv`/`.json` 导表器，支持 PK/FK/永久 ID/`bit_index`/`Tip.xlsx` 单轴校验、`_table_descriptors.pb` 编译与 `ConfigTables` 全兼容产物导出，接入 `xuanming table-export`。
  2. `dbmove`（`src/xuanming/ops/dbmove.py`）：物理分库在线搬迁状态机、分片回填、确定性 SHA-256 校验和核对、延迟/哨兵/防脑裂切流门禁，接入 `xuanming dbmove`。
  3. `satoken_auth`（`src/xuanming/satoken_auth/` + `config/satoken_auth_schema.sql`）：Sa-Token 兼容 HTTP/Redis/MySQL 认证与 OAuth/dev 门禁服务，接入 `xuanming satoken-auth` 与 `schemamigrate`（16 库 156 表）。
  4. `navmesh_baker`（`src/xuanming/ops/navmesh_baker.py`）与 `battle_art_gen`（`src/xuanming/ops/battle_art_gen.py`）：纯标准库 Detour MSET v1 导航网格/手绘平面烘焙、SHA-256 配对校验与寻路，以及零 Pillow 7 类 83 张确定性 PNG 战斗美术生成器，接入 `xuanming navmesh-baker` 与 `xuanming battle-art-gen`。

## C++ 仓库对账基线与后续增量移植约定

- **已校对 C++ 基线提交**：
  - 仓库：`xuanming-server-mmo-cpp`（分支 `main`）
  - Commit SHA：`1b3848507225a219ff9912f470d57f6137da92d2`（短哈希 `1b3848507`；574 条路由、84 张配表 v177；战斗引擎与全天帮战由同期另两个会话核销）
  - 本次范围 `b2aa309f9..1b3848507`（63 笔提交，2026-12-25 收口）：逐模块结论、部署变化、上线前必做与没移植的部分见 [python-parity-20261225.md](python-parity-20261225.md)。
  - 上一个基线 `b2aa309f9`（2026-11-28）：
  - 追平范围：涵盖 `da97bfb11..b2aa309f9` 全部 8 笔提交及工作区增量（新增 13 条 RPC `591~603`、新表 `CosmeticShowcase` 与 5 张新地图严格导航包）：公平商业化 V2（B1–B5 游历通行证切档 `591`、外观套装直购 `592`、展示外观穿戴 `593`、全城庆典撒喜与领礼 `594~596`、好友外观赠礼 `597` 与 PlayerInbox 赠礼/重复退还/撤回域 `7~9`、帮会定制徽记 `598~599`、背包/灵宠预设/战法构筑收藏扩容 `600~603`、Steam DLC 官方核验通道与 M-8 发行渠道策略、聚宝斋轻享卡挂单上限 10→20、Friend 结交时长门槛、DataService/Chat 气泡与分享卡皮肤权威覆写）、Scene 收件箱/外发箱/资产/战斗终端/组队跟随 Prometheus 观测指标聚合，以及青岚镇/水车庭院/沧澜港/凌雪峰/灵河渡口严格导航与就近可走点寻路。
- **基线外的专题对齐（不改基线 SHA）**：
  - 2026-11-27 名匠代打共享摊位目录、口碑待回账与西市热榜从进程内存改走按区控制 Redis，键、字段与取走脚本同 C++ r2-craft#4 → [craft-proxy-shared-ledger-redis.md](craft-proxy-shared-ledger-redis.md)（已通过全量回归）。
  - 2026-12-22 `Skill`、`Buff`、`Monster`、`SkillScrollCraft` 四张战斗表，以及同一次导表带来的 `Dungeon`、`Pet`、`RankedPreset`、`RankedRule`、`AttributeAutoPlan`，连同读这些列的战斗规则。配表、描述符和协议 12-24 已同步到 C++ `1b3848507`（version 177）。战斗规则当天又对着 C++ 逐个函数核过一遍，改动见下一条。
    - **来源**：C++ 12-11～12-15 入库的五条战斗规则与灵脉守卫（`81189e208`、`3ede93711`、`7a42bd5f6`、`8d07bd0b1`），加上还在 C++ 工作区的第二轮（12-19）、第三轮（12-21，设计见 C++ 仓 `docs/design/battle-balance-round3-engine.md`）、第四轮（12-21～12-22）。代码对照到 12-22 09:06，配表对照到 version 176（12-22 07:46 导出；之后改的 `Skill`、`Buff`、`Dungeon`、`Monster` 还没导出，逐条看过只有取值，没有新列）。第二轮只改数值，Python 不用改代码。第四轮的规则和代码位置见 C++ 仓 `docs/design/battle-balance-round4-engine.md`；移植时它还没落盘，当时对的是 C++ 代码注释和用例。
    - **列的变化**：`Skill` 删 `category`（「主动 / 被动」这类中文分类，客户端改按 `ability_kind` 推），加 `pvp_damage_pct`、`pet_pvp_value_pct`（0 都表示不调整）；`Dungeon` 加 `scale_by_entry_level`；`Pet` 加 `auto_plan_id`；`RankedPreset` 加 `min_pvp_team_size`。`Buff`、`Monster`、`SkillScrollCraft` 的列没变。
    - **含义的变化**：`Buff` 的催动（`battle_op` 14）两格标签都填表示两种状态都要有，延长（15）和触发类两格都填表示有其一即可，所以引火毒爆 16006 拆成了 160061、160062 两行。`Monster` 新增 17、18、117、118 和灵脉镇守使 401～403。`Dungeon.scale_by_entry_level` 打开后，本副本所有怪物的气血、力量按队伍最高等级缩放，`Monster` 表的数值当作 15 级基准；第四轮起护卫救援和野外六个副本也打开（野外的在 version 176 之后才改）。`Skill` 的 16001～16007 补了禁选页签。`SkillScrollCraft` 只改了说明文字。
    - **改了哪里**：
      - `nodes/battle_dropin_effects.py`：`ConfiguredAbilitiesController` 按 C++ 重写。原来只是骨架，而且操作、修正、状态、触发四组枚举和 C++ 对不上。新规则都在这里：按属性折算的持续伤害对人战打折，主目标倒下后补位（付气血的技能改为整手作废），法攻增减益处处生效，职业技能与配置化技能共用收尾，控制递减，对人战行动控制的目标上限、共用冷却与命中系数，两个对人战百分比列。
      - `nodes/battle.py`、`battle_skills.py`、`battle_effects.py`：被控的玩家不等、也不算挂机；混乱、封灵、劝退、复活、临时气血、法力盾、援护与反击类效果生效；开场挂上的被动不会被驱散；攻灵脉没有守旗玩家时用副本的怪物组开局，没有怪物组就拒绝开局。
      - `nodes/battle_tables.py`：读新列；怪物按入场等级和难度缩放气血、力量，只看副本开关，首领试炼、护卫救援、野外共用一条曲线，五行幻境不叠加。
      - `nodes/battle_replay.py`：装备概率、修炼、法宝这类只供引擎判定的字段不再下发；冷却、被动清单和技能等级只给本人看，公开录像里都去掉。
      - `guild/war.py`、`war_rules.py`：攻无主灵脉、或对方没登记守旗阵时，用守卫副本 401～403；启动时查这三个副本有没有怪物组。
      - `match/ranked.py`、`model.py`、`match_service.py`：守心 103、护主 203 只在每侧 3 人起提供，切磋坊选不了；默认宝宝预设 203 → 201，且默认预设必须 1V1 可用。`match/tactical_puzzle.py`：残局坊禁招改查现行论剑目录，不再另抄名单。
      - `nodes/scene_pets.py`：宝宝自动加点先用种类指定的方案，配错记一条错误日志，退回通用方案。
      - `nodes/scene_skills.py`、`scene_season.py`：技能目录与赛季技能摘要不再填 `category`。列删掉以后还去读会抛异常，技能面板和赛季面板都打不开。
    - **顺带改正的旧错**：配置化技能的冷却以前多存 1 回合；残局坊禁招名单是手抄的，早已过期；几条用例写死了战斗表指纹、论剑规则版本和外观数量，每次同步配表都会过期，改成读表。
    - **用例**：新增 `tests/test_cpp_wt_battle_rules.py`、`tests/test_cpp_wt_ranked_pet_guild_rules.py`；另改了 15 个旧用例文件里过期的断言。
    - **C++ 里写死、Python 跟着抄的常量**，C++ 再调时要一起改：

      | C++ / Go | Python |
      |---|---|
      | `turn_battle_constants.h` 的 `kPvpDamageScale`、`kPvp*ActionControl*`、`kControlDiminish*` | `battle_dropin_effects.py` 的 `PVP_*`、`CONTROL_DIMINISH_*` |
      | `turn_battle_constants.h` 的 `kEntryLevelScales`、`kBossTrialHard*Pct` | `battle_tables.py` 的 `_ENTRY_LEVEL_SCALES`、`_BOSS_TRIAL_HARD_*` |
      | `wuxing_expansion_rules.h` 的 `kFormations` | `battle_dropin_effects.py` 的 `WUXING_FORMATIONS` |
      | `go/match/internal/ranked/catalog.go` 的 `DefaultFallback` | `match/ranked.py` 的 `OFFICIAL_RANKED_PRESETS`、`DEFAULT_*`（和表不一致时 `test_runtime_wiring_and_tables.py` 会红） |
      | `go/guild/internal/war/rules.go` 的 `GuardianBattleConfigID` | `guild/war_rules.py` 的 `LEYLINE_GUARDIAN_BATTLE_CONFIG_IDS` |

    - **当时没做的，12-25 前都已补上**：全天帮战的开战与结算、公平预设快照、切磋坊自定义规则落库，见下面「全天帮战、公平局预设……」一条；护卫救援阵营、守旗阵托管快照、挂机自动放配置化技能、幻境怪物的力量、结算取整与事件，见下一条。
  - 2026-12-22～12-24 战斗规则对着 C++ 逐个函数再核一遍。代码和用例已写，写这一条时没跑 pytest。
    - **为什么再核**：上一条做完，功能都在，但成批地方算法不一样，看功能清单看不出来，有两处还一碰就抛异常（下面标「会崩」）。这次改成按 C++ 的函数一个一个对，先对判据和次序，再对数值。以后增量移植战斗也这样做。
    - **直接伤害只有一条结算路径**：普攻、旧技能、职业技能、配置化技能、反震、首领重击都走 `TurnEngine._resolve_damage`。次序、有效贡献和幻境奇策的口径同 C++ 仓 `docs/design/turn-based-battle-server.md` §25。顺带改正的：
      - 开局护盾先吸收，再按当前气血封顶；护盾是否被打碎按每一面的容量判。
      - 反击记作镜像伤害，首领规则、五行派生和试炼统计只认主动打出的那一下；旧式中毒不吃宝宝的毒伤加成。
      - 装备减耗、出疗加成、急救法宝只给配置化技能；主目标凝锋只给配置化的多目标技能；喝药不吃出疗加成。
      - 填了先手的配置化技能和职业技能一样抢先出手。
      - 物法易势的「法势」曾存成 0，等于没有易势；单技克隆只有投中的那一招能用；木周首领的回蓝会重复触发。
    - **首领试炼**：锁脉先掷抵抗，抗住不扣蓝；回春护卫给首领回血时，首领带着受疗降低就按折后回，并且颓势到下一回合；进阶回春再净化一项减益；木周的首领先回血再判二阶段。
    - **指令、挂机与计时**
      - 一条指令能指挥谁只由 `commanded_actor` 判：本人和本人的出战宝宝；宝宝必须带回合号，只能普攻、放技能、防御。
      - 本回合还在等谁只由 `pending_actor_ids` 判，由主人指挥的宝宝也等。没人要等时，收指令的时间用全自动的短时长，第一回合也一样（以前第一回合恒按手动）。
      - `set_auto` 连会放技能的宝宝一起切。挂机的人和宝宝会自动放配置化技能（`auto_action`，对应 C++ `SelectAutoConfiguredSkill`）。
      - 临阵唤灵：新宝宝接旧宝宝的站位和结算次序，会放技能的跟主人此刻的自动状态走。主人先手唤灵、旧宝宝还没出手时**会崩**，已修。
    - **捕捉灵宠**：整块补上。能不能捉、成功率、同一回合抢一只，在 `battle.py` 的 `_capturable_monster`、`_capture`；捉到的随个人结算进场景，由 `scene_pets.py` 的 `add_captured_pets` 一批一起入，入不了就整笔结算延后重试，不会只入一半。造怪合成一个入口 `battle_tables.py` 的 `monster_actor`。
    - **守旗阵的托管快照**：是以前登记的养成，装备对不上现在的规则就不带装备照常上阵；宝宝和真人的重号、托管之间重号、已不归本人的都不上场。真人的快照取自开战这一刻，对不上仍拒绝开局。
    - **离线托管的人参战**（规则见 C++ 仓 `docs/design/afk-offline-hosted-battle.md` §3）：他没有大厅连接，场景快照里 gate 路由留空，`offline_hosted` 按「没有会话号」标；战斗节点只对他放行空 gate 路由，也不给他发大厅公告；本场不许托管时，匹配在开局前让他出局。
    - **场外的气血和法力**：首领试炼、护卫救援、切磋满血满蓝入场，不带道具，战后不写回。备战（`scene_battle.py`）和结算（`battle_settlement.py`）的判据必须相同，只改一头会变成残血进去、满血出来，阵亡还白送一次回满。
    - **结算**：有效参与看 `participation_facts`（亲手下过令，或人在房里且开过自动、整局没机会行动）；补上气血上限和再战对手；幻境不发常规奖励。游历手记只在正式排位里看有没有有效参与，因为 `participated` 只有正式排位才填；帮战胜局 20 点，平局负局 15 点。
    - **只发给本人的内容**：技能灰显原因（`fill_skill_block_reasons_for_viewer`）和治疗、护盾的加成明细（战斗里是 `build_support_summary`；场景面板共用它的 `fill_equipment_sources`、`add_skill_preview`，两处的数对得上）。
    - **显示文字**：单位没有自己起的名字时发 `@@i18n:` 令牌，不发中文。战报「看配装」的印、宝宝、技能按亮牌后真正上场的填，宝宝只发玩家起的名。
    - **战斗配表指纹**补上 `Pet` 表：能捉的怪按这张表造，两边的表不一样时以前查不出来。
    - **协议删了东西、Python 还在用**：
      - 变阵期给赛季印写已删的 `name`，论剑和锦标赛一开局**会崩**；帮会节点启动时用不存在的 `GetMergedZonesRequest`，集群模式起不来。都已修。
      - C++、Go 遇到这种情况编译就会失败，Python 要运行到那一行才报。新增守卫 `tests/test_protocol_names.py`：扫 `src` 和 `tools` 里按名字构造的协议消息，消息名和字段名在当前协议里都要有。它随全量用例跑，CI「Python 单测」每次推送和 PR 都会跑到；红了照报出的文件和行号改代码，不要加例外。
    - **和 C++ 不同、不要当成漏的**
      - 面板加成（四项万分比和赛季印的气血、防御）：C++ 在场景里就乘好，引擎不再乘；Python 场景不乘，引擎的 `initialize_equipment` 里乘。改一边必须同时改另一边，否则会乘两次或一次都没乘。
      - 攻击吸血 `apply_lifesteal` 是 Python 独有的，没有生产代码去开它。
    - **对照时发现 C++ 自己不对的**，同一批改在 C++ 仓，两版现在一致：物法易势、唤灵新宝宝的自动状态、战报看配装、队伍阵法只认 1 号位、首领试炼与护卫救援与切磋不动场外血蓝、游历手记点数、离线托管的人进不了场。见 C++ 仓 `docs/PROGRESS.md` 2026-12-24「核对 Python 版战斗时查出 C++ 的七处」。
    - **用例**：规则在 `tests/test_cpp_wt_battle_rules.py`；房间、计时与结算在 `tests/test_battle.py`；捕捉入账与场外血蓝在 `tests/test_battle_void_settlement.py`；备战在 `tests/test_scene_battle_admission.py`；变阵与看配装在 `tests/test_cpp_0f9b_battle_prep_and_flaws.py`；游历手记在 `tests/test_cpp_wt_travel_pass.py`。
  - 2026-12-22～12-25 全天帮战、公平局预设、直开局占用。代码和用例已写，写这一条时没跑 pytest。天梯分、论剑、生死状的赛后入账由对齐窗口写，不在这一条里。
    - **为什么要补**：规则和计算函数大多早就有，缺的是有人调用。帮战点了开战不会真的开局，打完也没人结算；公平局用的是玩家自己的技能和属性；一个人能同时进两局。清单上却写着「已补齐」。以后判断做没做，要从客户端消息一路跟到落库，只看到类和单测不算。
    - **全天帮战**：`guild/war.py` 重写。规则在 `war_rules.py`，一局怎么分账在 `war_settlement.py`，落库在 `war_repo.py`、`war_rows.py`，位置、战斗锁、守旗抓拍在 `war_world.py`。
      - 开战：帮会服只挑对手、验规则，占人和建房由匹配服 `StartGuildWarBattle` 在一笔事务里做完。同一个请求号重发，回原来那一局。
      - 结算：只认战斗服经匹配服发布的结果。先算好怎么分账，再开一笔事务按固定次序加锁，依据没变才写，变了就重算。`guild_war_battle` 的主键保证一局只结算一次。
      - 奖励：银两和物品走帮会原有的资产指令。收件人此刻收不了（角色正被冻结，或他没投递完的指令已经排满）时先记进 `guild_war_credit_owed`，由后台补发。
      - 灵脉分红：后台约每分钟结一轮，守满一小时一份，进分红池，同时给帮会资金 600；领取只管领，没人点也照样有。时钟记在灵脉行上、只往前走，几个副本一起跑也只算一次。一周满 24 份之后多守的不攒到下周。
      - 查不到位置、战斗锁或分线就整个请求报错，不当成「不在线、没在打」：否则打到一半能切成和平，追踪没查到人也扣冷却。
      - 单进程（`nodes/local_services.py`）和集群（`guild/node.py`）都接了开战、结果消费、奖励投递、推送和到期追杀令收口。单进程没有 SceneManager，`World` 表里的图各自带一条分线（场景号就是地图号），灵脉所在的三张野外图都走得过去。
    - **公平局预设**：成局时匹配服冻结双方选的预设、规则版本和配表指纹，备战时场景照着它生成快照（`nodes/scene_ranked_presets.py`，对应 C++ `BuildCompetitiveBattleSnapshot`）。等级、属性、技能都按预设，装备、加点、道具不带进去，宝宝只借玩家自己那只的外形。版本或指纹对不上、预设在本局人数下不能用，都拒绝备战。匹配和场景共用的规则在 `data/ranked_presets.py`。
    - **直开局**（切磋、帮战、历练、生死状、残局坊、整队开战）：
      - 先占住全员再建房，占到本局的个人结算入账为止。
      - 占用在开局入口先尝试放一次，打完马上能再开，不用等下一轮扫描。
      - 同一个请求号只开一局；换了内容再用旧请求号会被拒绝。请求记录在新表 `match_direct_intent`。
      - 角色归属取自在线会话、归属护栏、占用记录或网络档案，不再写死。都查不到时 SQL 存储不开局，单进程的内存存储用占位账号。
    - **场景两处规则**：困难首领要先通关任意一只普通首领，组队时每人各自满足；灵潮候选图改用场景配置号 9000、34、23007。
    - **和基线 `1b3848507` 的 Go 不同、不要改回去的**（基线那一版的缺陷；来龙去脉见 C++ 仓 `docs/PROGRESS.md` 2026-12-25「Python 版接通全天帮战」和「灵脉分红从来没发出去过」两条。Go 工作区 12-25 已按同样的口径改，还没提交）：
      - 分红由后台按时入账。基线等人点领取才算，而客户端的按钮要有份数才亮，结果谁也领不到，帮会资金也没涨过。
      - 灵脉易主先给旧主结清守满的整小时，新主从占领那一刻重新计时；换主之前响的踢馆警报不再算在新主头上。
      - 上周的对局晚到，不清掉玩家新一周的进度。先打完的一局后到，也不把保护期往回拨；它一落库，正在算的另一局要按多打过一场重算递减。
      - 踢馆警报每座灵脉 60 秒一次，只告诉灵脉主人，并带剩余旗势。
      - 连胜捷报只报一件事：终结了有悬赏的 5 连胜以上，就报被终结的场数和赏银；否则自己刚涨到 5 或 8 才报。客户端按有没有赏银念「终结」还是「达成」。
      - 一键开战没有活人可打、挑中的又是自家灵脉时，换一座打，不直接拒绝。
      - 总览多填今日赏金次数、公费追杀令已用次数和下次周重置时刻，客户端界面要用。
      - 挂牌的人先查在线再截断，挂了牌就下线的人不占名单。
      - 切回和平：在主城立刻生效，正在打的时候不许。追踪先查到位置再扣冷却。约战只能约同区的帮。
      - 帮会解散时，没打完的约战当场了结：没应的战书作废；正在打的算对手赢，并通知对手；已经到点、只等结果的不动，照常按比分收官。基线什么都不做，对手最长 2 小时 10 分钟发不了也接不了新战书。
      - `guild_war_leyline` 比基线的 `GuildWarLeylineRecord` 少 `dividend_week_key`、`weekly_dividend_count` 两列：本周产了几份只记在分红池里。旧库里留着这两列不影响。
      - 合服不改写行上的区号。并进来的那个区的人和追杀令照样上名单、上榜、能接能结；旧区的灵脉没人看得见、打不到，后台把守满的分红结清就收回。
    - **参战名单规则**（12-25 补上；规则和取舍见 C++ 仓 `docs/planning/guild-play-v2-implementation-plan.md`「参战名单规则」，Go 的代码还在工作区，没提交）：
      - 谁能被点、双方各上哪几个人、谁能被发追杀令，都在 `guild/war_roster.py`，全是纯函数。开战、总览、点人面板用同一个判定，不各写一份。
      - 要用的事实由 `war.py` 的 `_war_players` 一批读齐。等级和好友关系在 `guild/war_lookups.py`；队伍向匹配服 `MatchInternal.ReadPlayerTeams` 问，那一头在 `match/player_teams.py`。
      - 没读到不当成「没有」：队伍、等级、好友没读到，开战和发追杀令回「服务繁忙」；点人面板只把按钮置灰，总览照常打开。
      - 双方名单连同次序冻结在开战上下文里，结算按它认首人。战斗服送回来的名单按角色号排，直接取第一个会认错。
      - 收益递减看这一局里交手最多的那一对，换个人当队长绕不过去。提交前核对全部参战者的状态，有人刚结完别的局就重算。
      - 从哪个入口点到追杀目标，都算追杀战。
      - 帮会服启动时照 Go 的口径校验规则行、里程碑和守卫副本，有一处不对就不起。
      - 两处写法和 Go 不同，不用改：Go 要核对玩家此刻的帮和缓存是否一致，这里每次直接读库；Go 的等级记录带着门槛值，这里规则只在启动时读一次。
    - **等协议同步**：当前协议里还没有 `MatchInternal.ReadPlayerTeams` 和 `GuildWarBattleContext.frenzy_start_round`。等 C++ 仓提交后，照下面「后续增量移植流程」同步。
      - 同步之前，帮战一律开不了局，回「服务繁忙」；总览里的几人队下发 0，客户端显示「?」。匹配服照常启动，只是没注册这个方法。
      - 同步之前会红的用例，不要绕开：`tests/test_protocol_names.py` 的 `test_messages_and_fields_named_in_code_exist`（报 3 处，都是 `ReadPlayerTeams` 的消息）；`tests/test_cpp_0f9b_guild_war_trade_data.py` 的 `test_guild_war_end_to_end_via_local_runtime_gate_tcp`；`tests/test_guild_war_roster.py` 的 `test_the_frenzy_round_comes_from_the_rule_table`、`test_the_match_service_registers_the_team_lookup`、`test_the_guild_service_reads_teams_from_the_match_service`（内存和 SQL 各一条）。
      - CI「Python 单测」每次推送都跑全量，所以要先同步协议，再推这批代码。
      - 同步之后这几条应转绿，再删两处临时判断：`match/player_teams.py` 的「协议里没有就不注册」，`guild/war.py` 的「字段没有就不填」。
    - **部署**：
      - 匹配库、帮会库都加了表（帮战 12 张）。常驻进程启动时只核对、不建表，旧库先跑 `schemamigrate`；还没上线，也可以清库重建。
      - 集群的 `[guild_node]` 要打开 `asset_op_enabled` 和 `trials_enabled`，并配两把密钥：`MMORPG_ASSET_OP_SECRET_GUILD` 与场景相同，`MMORPG_MATCH_INTERNAL_SECRET_GUILD` 与匹配服相同，少一把就启动失败。帮战不看 `trials_enabled`，但要有匹配服地址和密钥才能开战。
      - 发追杀令要向好友服核好友关系，地址走 etcd 发现，没有新配置。帮会服没连 etcd 时发不了追杀令，启动日志有一条警告。
    - **用例**：
      - 帮战：`tests/test_guild_war.py`；参战名单规则、发令资格、队伍与等级查询在 `tests/test_guild_war_roster.py`。台子是 `guild_war_harness.py`；两个文件里走存储的用例，在 `tests/test_guild_sql_on_sqlite.py` 里再用 SQL 存储跑一遍。
      - 帮战配表改坏了要拒绝启动：`tests/test_cpp_wt_ranked_pet_guild_rules.py`。
      - 单进程从开战打到奖励入账：`tests/test_cpp_0f9b_guild_war_trade_data.py`。
      - 直开局的占用与幂等：`tests/test_direct_battles.py`。
      - 公平快照：`tests/test_fair_match_presets.py`。
- **本地/多节点运行范式（已写入 [docs/rules/runtime-modes-and-startup.md](../rules/runtime-modes-and-startup.md)）**：
  - Windows 单进程一键启动（`启动玄冥服务器.bat`）、PB 直转可读 ProtoJSON 本地存档（`JsonPlayerStore` v2 `rows_json`）、条件路由工厂（`create_player_store`，集群模式严禁静默降级）以及纯标准库并行多进程监管器（`tools/supervisor.py` + `启动-本地存档.bat` + `启动-多节点集群.bat`）。
- **后续增量移植流程**：
  1. 在 `xuanming-server-mmo-cpp` 查看该基线之后的新提交：`git log --oneline 1b3848507225a219ff9912f470d57f6137da92d2..HEAD`。
  2. 按需同步底层/框架及新增业务逻辑，确保 Python 端持续具备平替 C++ 服务端的能力；回归通过后同步更新本节、[README.md](../../README.md) 与 [AGENTS.md](../../AGENTS.md) 的基线 Commit SHA。
  3. 同步配表、协议和在用地图导航：在本仓根目录执行 `.venv/Scripts/python.exe tools/sync_from_cpp.py`（可带 C++ 仓目录和提交号，缺省同级目录的 `HEAD`）。它只取已提交的内容，配表整目录照搬，重新生成 `_table_descriptors.pb` 和 `contracts/`，并保住大富翁这份 Python 自有协议。不要再手工复制：12-07 手工覆盖丢过大富翁的三个字段，12-13 漏拷过 `tip_axis.json`，两次都把功能弄坏了。C++ 已经退役、本仓还留着的地图目录它只列出来，不删。
  4. 同步完先跑 `.venv/Scripts/python.exe -m pytest tests/test_protocol_names.py -q`，它会报出还在用已删消息、已删字段的地方。直接读写属性（`msg.字段`）的旧用法它查不到：拿新旧两份 `contracts/schema.pb` 对出删掉的字段名，再全仓搜一遍。
