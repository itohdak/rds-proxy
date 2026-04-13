# RDS Proxy lab for Go `lib/pq`

このディレクトリは、Go アプリケーションが `lib/pq` で Aurora PostgreSQL に接続するケースを再現し、RDS Proxy 経由時に `DEALLOCATE ALL` が増える条件を比較するための検証環境です。

含まれるもの:

- `cmd/rdsproxy-lab`: `database/sql` + `lib/pq` を使う負荷生成アプリ
- `schema/init.sql`: 検証スキーマの DDL
- `infra/database-stack.yaml`: Aurora PostgreSQL を作る CloudFormation
- `infra/proxy-stack.yaml`: RDS Proxy を作る CloudFormation
- `infra/app-stack.yaml`: ECS Fargate 上でサンプルアプリを動かす CloudFormation
- `scripts/*.sh`: ECR push / stack deploy / one-off task 実行スクリプト

## 検証の狙い

`lib/pq` で bind 変数を使うクエリを実行すると、PostgreSQL では拡張クエリプロトコルが使われます。  
実アプリに合わせて、このサンプルの既定動作は「bind あり、明示的な `PrepareContext` なし」です。必要なら比較用に `PrepareContext` を使う経路も残しています。

- bind あり + `QUERY_MODE=simple` (既定。実アプリに近い)
- bind あり + `QUERY_MODE=prepare` (比較用)
- 直接接続 (`DbHost`) と Proxy 接続 (`ProxyHost`) の差
- `MAX_OPEN_CONNS`, `MAX_IDLE_CONNS`, `CONN_MAX_LIFETIME` を変えたときの差

`prepare` モードでは接続ごとに server-side prepared statement を保持するため、RDS Proxy の接続再利用時にセッションクリーンアップの影響が見えやすくなります。

## ワークロード

既定クエリは `lab_orders`, `lab_customers`, `lab_order_items` を横断する集計系の読み取りです。  
7 個の bind を使います。

- `$1`: tenant id
- `$2`, `$3`: customer id の範囲
- `$4`: 参照開始時刻
- `$5`: recent orders CTE の上限
- `$6`: customer tier の閾値
- `$7`: 最終結果件数の上限

クエリの形:

```sql
WITH recent_orders AS (
  SELECT o.id, o.customer_id, o.status, o.created_at, o.order_total_cents
  FROM lab_orders o
  WHERE o.tenant_id = $1
    AND o.customer_id BETWEEN $2 AND $3
    AND o.created_at >= $4
  ORDER BY o.created_at DESC
  LIMIT $5
)
SELECT ro.customer_id,
       count(*),
       sum(ro.order_total_cents),
       coalesce(sum(oi.qty * oi.unit_price_cents), 0),
       max(ro.created_at)
FROM recent_orders ro
JOIN lab_customers c ON c.tenant_id = $1 AND c.id = ro.customer_id
JOIN lab_order_items oi ON oi.tenant_id = $1 AND oi.order_id = ro.id
WHERE c.tier >= $6
GROUP BY ro.customer_id
ORDER BY sum(ro.order_total_cents) DESC, max(ro.created_at) DESC
LIMIT $7
```

## アプリモード

- `APP_MODE=init`: スキーマだけ作成
- `APP_MODE=seed`: スキーマ作成後、検証データを投入して `ANALYZE`
- `APP_MODE=load`: 負荷試験を実行

主な環境変数:

- `DATABASE_URL`: `postgres://user:pass@host:5432/dbname?sslmode=require`
- `QUERY_MODE`: `simple` または `prepare`
  - `simple`: `db.QueryContext(..., args...)`。明示的な prepare は行わない
  - `prepare`: `PrepareContext` を使う比較用モード
- `DURATION`, `WORKERS`, `QPS`
- `TENANT_COUNT`, `CUSTOMERS_PER_TENANT`, `ORDERS_PER_CUSTOMER`, `ITEMS_PER_ORDER`
- `CUSTOMER_WINDOW`, `RECENT_WINDOW`, `RECENT_ORDER_LIMIT`, `RESULT_LIMIT`, `MIN_TIER`
- `SEED_TRUNCATE=true`: 再投入前に truncate

ローカル例:

```bash
go run ./cmd/rdsproxy-lab \
  -dsn 'postgres://user:pass@host:5432/app?sslmode=require' \
  -mode seed \
  -seed-truncate \
  -tenant-count 8 \
  -customers-per-tenant 2000 \
  -orders-per-customer 40 \
  -items-per-order 4
```

```bash
go run ./cmd/rdsproxy-lab \
  -dsn 'postgres://user:pass@host:5432/app?sslmode=require' \
  -mode load \
  -duration 15m \
  -workers 32 \
  -qps 2000 \
  -query-mode simple
```

## デプロイ手順

### 1. Aurora PostgreSQL を作成

```bash
./scripts/deploy_database.sh rds-proxy-lab-db \
  --parameter-overrides \
    ProjectName=rds-proxy-lab \
    VpcId=vpc-xxxxxxxx \
    SubnetIds='subnet-a,subnet-b,subnet-c'
```

主な出力:

- `ClusterIdentifier`
- `WriterEndpoint`
- `DatabaseSecretArn`
- `DbSecurityGroupId`

### 2. イメージを ECR に push

```bash
./scripts/build_and_push.sh ap-northeast-1 123456789012 $(date +%Y%m%d%H%M%S)
```

### 3. 必要なら RDS Proxy を作成

```bash
./scripts/deploy_proxy.sh rds-proxy-lab-proxy \
  --parameter-overrides \
    ProjectName=rds-proxy-lab \
    VpcId=vpc-xxxxxxxx \
    PrivateSubnetIds='subnet-a,subnet-b,subnet-c' \
    AuroraClusterIdentifier=rds-proxy-lab-cluster \
    DatabaseSecretArn=arn:aws:secretsmanager:ap-northeast-1:123456789012:secret:rds-proxy-lab/database \
    AppSecurityGroupId=sg-app-placeholder
```

`AppSecurityGroupId` はアプリスタック作成後の SG を使う想定ですが、先に proxy を作るなら仮 SG を用意してください。

### 4. アプリを ECS に配置

```bash
./scripts/deploy_app.sh rds-proxy-lab-app \
  --parameter-overrides \
    ProjectName=rds-proxy-lab \
    VpcId=vpc-xxxxxxxx \
    PrivateSubnetIds='subnet-a,subnet-b,subnet-c' \
    AssignPublicIp=ENABLED \
    AppImageUri=123456789012.dkr.ecr.ap-northeast-1.amazonaws.com/rds-proxy-lab:20260412 \
    DatabaseSecretArn=arn:aws:secretsmanager:ap-northeast-1:123456789012:secret:rds-proxy-lab/database \
    DbHost=my-cluster.cluster-xxxx.ap-northeast-1.rds.amazonaws.com \
    ProxyHost=my-proxy.proxy-xxxx.ap-northeast-1.rds.amazonaws.com \
    DbSecurityGroupId=sg-database \
    DatabaseName=app \
    AppMode=load \
    Workers=32 \
    Qps=2000 \
    Duration=15m \
    QueryMode=simple \
    TenantCount=8 \
    CustomersPerTenant=2000 \
    OrdersPerCustomer=40 \
    ItemsPerOrder=4
```

### 5. スキーマ作成とデータ投入

アプリスタックの出力から `ClusterName`, `TaskDefinitionArn`, `AppSecurityGroupId` を取得し、one-off task を流します。

```bash
./scripts/run_ecs_task.sh \
  rds-proxy-lab-cluster \
  arn:aws:ecs:ap-northeast-1:123456789012:task-definition/rds-proxy-lab-task:1 \
  'subnet-a,subnet-b,subnet-c' \
  sg-app \
  init
```

```bash
./scripts/run_ecs_task.sh \
  rds-proxy-lab-cluster \
  arn:aws:ecs:ap-northeast-1:123456789012:task-definition/rds-proxy-lab-task:1 \
  'subnet-a,subnet-b,subnet-c' \
  sg-app \
  seed
```

必要なら `--overrides` 相当を追加して、seed 用の件数パラメータを上書きします。

## 比較の進め方

最低限、以下の4パターンを同一 QPS で比較すると差分を切り分けやすいです。

1. 直接接続 + `QUERY_MODE=simple`
2. Proxy 接続 + `QUERY_MODE=simple`
3. 直接接続 + `QUERY_MODE=prepare`
4. Proxy 接続 + `QUERY_MODE=prepare`

観測ポイント:

- Performance Insights の `DEALLOCATE ALL` 実行回数
- DB CPU 使用率
- `pg_stat_statements` 上の `DEALLOCATE ALL` 平均時間
- ECS ログ上の `interval_qps`, `avg_latency_ms`, `rows_total`

まず `simple` 同士で差が出るか確認してください。ここで差が小さいのに `prepare` でだけ差が拡大するなら、prepared statement と Proxy のセッションリセットが相互作用している可能性が高いです。  
さらに `CONN_MAX_LIFETIME` を短くして差が拡大するなら、connection churn による cleanup コストの寄与も疑えます。

## 環境削除

コスト削減のために、検証後は CloudFormation stack を削除してください。  
削除順は依存関係の都合で `app -> proxy -> db` です。スクリプトはこの順で待機付き削除を行います。

```bash
./scripts/destroy_environment.sh ap-northeast-1 rds-proxy-lab
```

削除対象:

- `rds-proxy-lab-app`
- `rds-proxy-lab-proxy`
- `rds-proxy-lab-db`

この操作で、Aurora / RDS Proxy / ECS / 関連 SG / Secret など、stack 配下の主要リソースは削除されます。  
ECR リポジトリと push 済みイメージは残すので、再開時は再 build なしでも進められます。

## 再構築の準備

直近の実環境パラメータは [rebuild/last_deployment.env](/home/itohdak/sandbox/aws/rds-proxy/rebuild/last_deployment.env) に保存しています。  
再開時はこれを見れば、少なくとも前回と同じ `VPC / Subnet / instance class / image tag` で再作成できます。

再構築の最短手順:

```bash
source rebuild/last_deployment.env
```

```bash
./scripts/deploy_database.sh "$DB_STACK_NAME" \
  --region "$AWS_REGION" \
  --parameter-overrides \
    ProjectName="$PROJECT_NAME" \
    VpcId="$VPC_ID" \
    SubnetIds="$PRIVATE_SUBNET_IDS" \
    DbName="$DB_NAME" \
    MasterUsername="$DB_MASTER_USERNAME" \
    EngineVersion="$DB_ENGINE_VERSION" \
    DbInstanceClass="$DB_INSTANCE_CLASS" \
    PubliclyAccessible="$DB_PUBLICLY_ACCESSIBLE" \
    EnablePerformanceInsights="$DB_ENABLE_PERFORMANCE_INSIGHTS" \
    PerformanceInsightsRetentionPeriod="$DB_PERFORMANCE_INSIGHTS_RETENTION_PERIOD"
```

```bash
./scripts/deploy_app.sh "$APP_STACK_NAME" \
  --region "$AWS_REGION" \
  --parameter-overrides \
    ProjectName="$PROJECT_NAME" \
    VpcId="$VPC_ID" \
    PrivateSubnetIds="$PRIVATE_SUBNET_IDS" \
    AssignPublicIp="$APP_ASSIGN_PUBLIC_IP" \
    AppImageUri="$APP_IMAGE_URI" \
    DatabaseSecretArn=<db-stack output> \
    DbHost=<db-stack writer endpoint> \
    ProxyHost= \
    DbPort=5432 \
    DatabaseName="$DB_NAME" \
    DbSecurityGroupId=<db-stack output> \
    DesiredCount="$APP_DESIRED_COUNT" \
    Cpu="$APP_CPU" \
    Memory="$APP_MEMORY" \
    Workers="$DEFAULT_WORKERS" \
    Qps="$DEFAULT_QPS" \
    Duration="$DEFAULT_DURATION" \
    QueryMode="$DEFAULT_QUERY_MODE" \
    MaxOpenConns="$DEFAULT_MAX_OPEN_CONNS" \
    MaxIdleConns="$DEFAULT_MAX_IDLE_CONNS" \
    ConnMaxLifetime="$DEFAULT_CONN_MAX_LIFETIME" \
    ConnMaxIdleTime="$DEFAULT_CONN_MAX_IDLE_TIME" \
    TenantCount="$DEFAULT_TENANT_COUNT" \
    CustomersPerTenant="$DEFAULT_CUSTOMERS_PER_TENANT" \
    OrdersPerCustomer="$DEFAULT_ORDERS_PER_CUSTOMER" \
    ItemsPerOrder="$DEFAULT_ITEMS_PER_ORDER" \
    CustomerWindow="$DEFAULT_CUSTOMER_WINDOW" \
    RecentWindow="$DEFAULT_RECENT_WINDOW" \
    RecentOrderLimit="$DEFAULT_RECENT_ORDER_LIMIT" \
    ResultLimit="$DEFAULT_RESULT_LIMIT" \
    MinTier="$DEFAULT_MIN_TIER" \
    SeedTruncate=false
```

```bash
./scripts/deploy_proxy.sh "$PROXY_STACK_NAME" \
  --region "$AWS_REGION" \
  --parameter-overrides \
    ProjectName="$PROJECT_NAME" \
    VpcId="$VPC_ID" \
    PrivateSubnetIds="$PRIVATE_SUBNET_IDS" \
    AuroraClusterIdentifier=<db-stack output> \
    DatabaseSecretArn=<db-stack output> \
    AppSecurityGroupId=<app-stack output> \
    DbSecurityGroupId=<db-stack output>
```

補足:

- 既存の ECR イメージを使うなら、そのまま `APP_IMAGE_URI` を再利用できます
- 再 build したい場合は `./scripts/build_and_push.sh "$AWS_REGION" "$AWS_ACCOUNT_ID" <new-tag>` を実行してください
- `infra/proxy-stack.yaml` は Proxy SG から Aurora SG への ingress を含んでいるので、前回のような手動 SG 追加は不要です
