# 玄冥纯 Python 服务端部署指南

本目录提供全量纯 Python 服务端（共 23 个业务服务，外加建表与建 topic 两个一次性任务）的容器镜像、Docker Compose 本地/测试集群编排与 Kubernetes（Kustomize）生产清单，**零 Go/Java 工具链依赖**。

## 1. 构建统一镜像

在仓库根目录执行：

```bash
docker build -f deploy/Dockerfile -t xuanming-python:latest .
```

镜像特性：
- 基于 `python:3.13-slim` 多阶段构建，仅安装 `.[cluster]` 纯 Python 运行时依赖；
- 默认以非 root 用户 `xuanming`（UID/GID `10001:10001`）运行；
- 入口固定为 `ENTRYPOINT ["python", "-m", "xuanming"]`，默认执行 `smoke`。

本地快速验证镜像：

```bash
docker run --rm xuanming-python:latest smoke
```

## 2. 密钥与环境变量准备

仓库严禁写入任何生产密钥。启动前需通过 `.env`（仅供本机且加入 `.gitignore`）或 Secret 管理系统注入密钥：

1. 生成 Gate 内部 Ed25519 密钥对：
   ```bash
   python -m xuanming identitykeygen
   ```
2. 设置数据库密码与各服务间 ≥32 字节 HMAC 密钥（完整清单就是 `docker-compose.yml` 里全部 `${变量:?set 变量}`，少一个 compose 会点名报错；同名变量在调用双方要填同一个值，不同变量要填不同的值）。

## 3. Docker Compose 启动（本地 / 集成联调）

```bash
docker compose -f deploy/docker-compose.yml up -d --build
```

编排包含：
- **基础设施**：`mysql`（8.0）、`redis`（7，附带 `redis-player`/`redis-login`/`redis-scene-control` 别名）、`etcd`（v3.5）、`kafka`（KRaft 单节点开发态）；
- **初始化容器**：`schemamigrate` 用 root 按 `cluster.example.toml`、`portal.example.toml` 里写的库名给每个服务建库建表；`kafka-topic-init` 按契约建全部 topic（broker 已关自动建）。两个都成功后业务服务才启动；
- **23 个业务服务**：`portal`、`data-service`、`db`、`player-locator`、`player-inbox`、`router`、`scene-manager`、`match`、`content-guard`、`chat`、`mail`、`rank`、`friend`、`payment`、`trade`、`guild`、`mall-game`、`gm-admin`、`config-node`、`login`、`gate`、`scene`、`battle`。

账号目录分几个库由 `cluster.example.toml` 的 `[data_service_node].logical_shards` 决定，建好之后永远不能改（`docs/design/launch-irreversible-parameters.md` 1.3）：**正式环境第一次建库之前先改成 64**，建出来是 `mmorpg_global_00`～`_63`；样例的 1 建出来是一个 `mmorpg_global`。流水与快照另放在 `mmorpg_global_ledger`。

常驻服务不建表：启动时只读核对自己的表（至多 30 秒），缺表、缺列、索引或布局不一致都拒绝启动，并打印要执行的命令。只迁移一个服务的库：

```bash
docker run --rm xuanming-python:latest schemamigrate \
  --host mysql --port 3306 --user root --password "$MYSQL_ROOT_PASSWORD" \
  --db match --config /app/config/cluster.example.toml
```

退出码：0 = 已一致；1 = 执行失败；3 = 另一处正在迁移同一个库，等它跑完再来；4 = 有迁移补不了的差异（列类型、主键、索引、TiDB 聚簇或分区），输出的 `manual` 里写着每一条怎么改。

迁移中途断掉时，那个库的 `schema_migrations` 里会留一行 `dirty=1`：之后的迁移和服务启动都会停在这里。先按错误里的版本号核对哪些语句已经生效，再把这一行改成 `dirty=0`，重跑迁移。

## 4. Kubernetes（Kustomize）部署

1. 先创建命名空间与 `xuanming-secrets` Secret（以下仅为字段名示例，请由外部 KMS / ExternalSecrets 注入真实值）：
   ```bash
   kubectl apply -f deploy/k8s/namespace.yaml
   kubectl -n xuanming create secret generic xuanming-secrets \
     --from-literal=schema-mysql-user='<REPLACE_ME>' \
     --from-literal=schema-mysql-password='<REPLACE_ME>' \
     --from-literal=portal-mysql-password='<REPLACE_ME>' \
     --from-literal=portal-cdn-signing-secret='<REPLACE_ME>' \
     --from-literal=portal-admin-api-key='<REPLACE_ME>' \
     --from-literal=commerce-admin-secret='<REPLACE_ME>' \
     --from-literal=mysql-password='<REPLACE_ME>' \
     --from-literal=internal-auth-public-keys='<REPLACE_ME>' \
     --from-literal=account-directory-secret-login='<REPLACE_ME>' \
     --from-literal=account-directory-secret-scene='<REPLACE_ME>' \
     --from-literal=account-directory-secret-payment='<REPLACE_ME>' \
     --from-literal=role-fence-secret-coordinator='<REPLACE_ME>' \
     --from-literal=account-directory-secret-scene-manager='<REPLACE_ME>' \
     --from-literal=account-directory-secret-trade='<REPLACE_ME>' \
     --from-literal=role-fence-secret-db='<REPLACE_ME>' \
     --from-literal=role-fence-secret-player-inbox='<REPLACE_ME>' \
     --from-literal=role-fence-secret-mail='<REPLACE_ME>' \
     --from-literal=role-fence-secret-guild='<REPLACE_ME>' \
     --from-literal=role-fence-secret-friend='<REPLACE_ME>' \
     --from-literal=role-fence-secret-chat='<REPLACE_ME>' \
     --from-literal=role-fence-secret-match='<REPLACE_ME>' \
     --from-literal=player-store-secret-scene='<REPLACE_ME>' \
     --from-literal=player-inbox-secret-match='<REPLACE_ME>' \
     --from-literal=match-outcome-secret-battle='<REPLACE_ME>' \
     --from-literal=match-ops-caller-secret='<REPLACE_ME>' \
     --from-literal=match-internal-secret-guild='<REPLACE_ME>' \
     --from-literal=rank-producer-secret-match='<REPLACE_ME>' \
     --from-literal=asset-op-secret-mail='<REPLACE_ME>' \
     --from-literal=asset-op-secret-guild='<REPLACE_ME>' \
     --from-literal=mail-producer-secret-admin='<REPLACE_ME>' \
     --from-literal=mail-producer-secret-rank='<REPLACE_ME>' \
     --from-literal=mail-producer-secret-match='<REPLACE_ME>' \
     --from-literal=mail-producer-secret-battle='<REPLACE_ME>' \
     --from-literal=rank-producer-secret-admin='<REPLACE_ME>' \
     --from-literal=commerce-payment-secret='<REPLACE_ME>' \
     --from-literal=asset-op-secret-trade='<REPLACE_ME>' \
     --from-literal=role-fence-secret-trade='<REPLACE_ME>' \
     --from-literal=commerce-gateway-secret='<REPLACE_ME>' \
     --from-literal=commerce-delivery-secret='<REPLACE_ME>' \
     --from-literal=gm-oidc-client-secret='<REPLACE_ME>' \
     --from-literal=gate-token-secret='<REPLACE_ME>' \
     --from-literal=internal-auth-signing-key='<REPLACE_ME>' \
     --from-literal=battle-token-secret='<REPLACE_ME>' \
     --from-literal=login-nppa-app-id='<REPLACE_ME>' \
     --from-literal=login-nppa-biz-id='<REPLACE_ME>' \
     --from-literal=login-nppa-secret-key='<REPLACE_ME>'
   ```
   可选的运维口令、密钥（`login-admin-token`、`data-service-admin-token`、`player-inbox-admin-token`、`match-manual-resolution-secret`、`trade-manual-resolution-secret`）由对应的服务和 `gm-admin` 共用一个 key，不建就是关着那一项运营处置。
2. 先跑建表与建 topic 两个 Job，都成功了再起服务（服务启动时核对表结构，表没建好会拒绝启动）。`schema-mysql-user` 是单独的建表账号，要有建库、建表、改表权限；各服务连库用的 `appuser` 只给读写数据的权限：
   ```bash
   kubectl apply -f deploy/k8s/schemamigrate-job.yaml -f deploy/k8s/kafka-topic-init-job.yaml
   kubectl -n xuanming wait --for=condition=complete job/schemamigrate job/kafka-topic-init --timeout=600s
   kubectl apply -k deploy/k8s
   kubectl -n xuanming get pods,svc
   ```

不要用 `--force --grace-period=0` 强删 `battle` 的 Pod，也不要手工删 Node 对象：`match` 看到战斗服连不上、K8s 里又没有活着的 Pod 持有它的 IP，就把它上面在打的局提前作废，而强删时 Pod 对象先没了、进程可能还活着。

所有 Pod 均强制配置：
- `runAsNonRoot: true`、`runAsUser: 10001`、`allowPrivilegeEscalation: false`、`readOnlyRootFilesystem: true`、`capabilities.drop: ["ALL"]`；
- HTTP 服务（`portal` / `mall-game` / `gm-admin` / `config-node`）配置 `/actuator/health*` HTTP 探针；gRPC/TCP 服务配置 `tcpSocket` 探针。

## 5. 人工处置命令

下面几条缺省只看不写，写库要另加参数；每条的 `--help` 与退出码说明在 `src/xuanming/ops/repair.py`、`create_residual.py` 的文件头。`commercefix`、`formationfix`、`mailadmin` 在正式环境只能查看和演练：写入要双人复核，走 GM 后台。

```bash
# 卡死的帮会、交易资产指令：先 list 看证据，再按已提交账本终结
ASSETOPFIX_DSN='user:pw@tcp(mysql:3306)/mmorpg_trade' python -m xuanming assetopfix --service trade \
  --data-service data-service:9000 list
# 转人工的交易合同、永久 UNKNOWN 的全球成局
python -m xuanming commercefix --endpoint trade:50800 show --commerce 12345
python -m xuanming formationfix --endpoint match:50500 list
# 数据库做过时间点恢复之后：核对建角残留，确认清单后再加 --repair ref,name,initial_rows
CREATE_RESIDUAL_DSN='user:pw@tcp(mysql:3306)/mmorpg_global' python -m xuanming create-residual \
  --logical-shards 64 --storage-ids 1000000
```

## 6. 常用运维 CLI 命令

```bash
# 1) 死信 JSONL 巡检与重放计划
python -m xuanming.ops.admin_cli kafka-dlq inspect --file dlq.jsonl --json
python -m xuanming.ops.admin_cli kafka-dlq replay-plan --file dlq.jsonl --topic match-results --json

# 2) 开发环境支付回调签名投递（支持 --dry-run）
PAYMENT_DEVPAY_SECRET='<32+ bytes secret>' python -m xuanming.ops.admin_cli devpay-notify \
  --url http://127.0.0.1:18130/notify/devpay \
  --order-id 11111111-2222-3333-4444-555555555555 \
  --amount-minor 600 --currency CNY --dry-run --json

# 3) 运营审核玩家战斗剧本（真实 gRPC 调用 match.MatchInternal）
MMORPG_MATCH_OPS_CALLER_SECRET='<32+ bytes secret>' python -m xuanming.ops.admin_cli battle-script-review \
  list --endpoint 127.0.0.1:50500 --limit 20 --json
MMORPG_MATCH_OPS_CALLER_SECRET='<32+ bytes secret>' python -m xuanming.ops.admin_cli battle-script-review \
  approve --endpoint 127.0.0.1:50500 --script-id 1001 --revision 1 --reviewer ops-alice --note "ok" --json
```
