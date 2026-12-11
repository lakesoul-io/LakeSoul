---
sidebar_position: 2
---

# 快速开始：PostgreSQL 端点

<!--
SPDX-FileCopyrightText: 2023 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

这一页启动 LakeSoul 引擎，通过 PostgreSQL wire protocol 暴露出来，并用 `psql` 跑第一条 `CREATE TABLE` / `INSERT` / `SELECT`。有两种方式：单容器快速体验，以及元数据库和端点分开的手动部署。

## 单容器快速体验

单容器镜像内含 PostgreSQL 元数据库、一个分布式 worker 和 coordinator：

```bash
docker run -d --name lakesoul-all-in-one \
  --restart unless-stopped \
  -p 127.0.0.1:5433:5433 \
  -v "$PWD/warehouse:/warehouse" \
  -v "$PWD/pgdata:/var/lib/postgresql/data" \
  ghcr.io/lakesoul-io/lakesoul-all-in-one:latest

psql "postgresql://lakesoul:lakesoul@127.0.0.1:5433/default"
```

warehouse 是 `./warehouse`，元数据目录是 `./pgdata`。需要把 spill/临时文件放到
容器外时，加上 `-v "$PWD/scratch:/var/scratch"`；在 ARM 主机上，给命令加上
`--platform linux/amd64`。要固定版本时，把 `:latest` 换成具体版本 tag；开发
镜像使用 `:dev-latest` / `:dev-<short-sha>`。
配置和注意事项见
[`docker/lakesoul-all-in-one`](https://github.com/lakesoul-io/LakeSoul/tree/main/docker/lakesoul-all-in-one)。

## 手动部署

手动方式把元数据库和端点分别作为容器启动。

### 前置条件

- Docker 和 `docker` CLI。
- 连接机器上有 `psql`。
- 一份本仓库 checkout，用于 `script/meta_init.sql`。
- 可选：S3 兼容对象存储的凭证。

### 1. 启动元数据库

创建 Docker 网络（如果已存在可跳过）：

```bash
docker network create lakesoul
```

LakeSoul 把表和提交元数据存在 PostgreSQL 里。这个数据库**不是**用户连接的端点，而是元数据存储。

```bash
docker run -d --name lakesoul-pg --network lakesoul -p 5432:5432 \
  -e POSTGRES_USER=lakesoul_test \
  -e POSTGRES_PASSWORD=lakesoul_test \
  -e POSTGRES_DB=lakesoul_test \
  swr.ap-southeast-3.myhuaweicloud.com/dmetasoul-repo/postgres:18

docker cp script/meta_init.sql lakesoul-pg:/
docker exec -i lakesoul-pg sh -c \
  "PGPASSWORD=lakesoul_test psql -U lakesoul_test -f meta_init.sql"
```

schema 会创建 `default` namespace。如果你已经有 PostgreSQL，直接对它执行 `script/meta_init.sql`，并让端点的 `LAKESOUL_PG_URL` 指向那个数据库。

### 2. 启动端点

先创建本地 warehouse 目录：

```bash
mkdir -p warehouse
```

`ghcr.io/lakesoul-io/lakesoul` 镜像里有 `lakesoul` 可执行文件（endpoint、worker、
subscriber 和 runner），默认启动 `lakesoul pg_endpoint`；没有配置 worker 时在本地
执行。

```bash
docker run -d --name lakesoul-endpoint --network lakesoul \
  --user "$(id -u):$(id -g)" \
  -p 127.0.0.1:5433:5433 \
  -e LAKESOUL_PG_URL='jdbc:postgresql://lakesoul-pg:5432/lakesoul_test?stringtype=unspecified' \
  -e LAKESOUL_PG_USERNAME=lakesoul_test \
  -e LAKESOUL_PG_PASSWORD=lakesoul_test \
  -v "$PWD/warehouse:/warehouse" \
  ghcr.io/lakesoul-io/lakesoul:latest \
  --bind 0.0.0.0 --port 5433 --warehouse-prefix file:///warehouse
```

端点发布在 `127.0.0.1:5433`，本地 warehouse 是 `./warehouse`。命令用宿主机
UID 运行，保证 bind mount 可写；Kubernetes 里同一个镜像以 `65534` 运行。
元数据库在别处时，覆盖 `LAKESOUL_PG_*` 环境变量。`CREATE TABLE` 需要
`--warehouse-prefix`：它是新表数据的写入位置，可以是本地路径（`file:///...`），
也可以是对象存储前缀（`s3://bucket/warehouse`）。需要分布式执行时，用
`--entrypoint /app/lakesoul` 并把容器命令设为 `worker ...`，配合相同的
`--user` 和 warehouse volume 启动 worker，然后给端点加上
`--distributed-workers http://lakesoul-worker:50051`。
日常开发镜像可以把 `:latest` 换成 `:dev-latest`。

### 3. 连接

在 PostgreSQL 里，database 映射到一个 LakeSoul namespace。快速开始使用 `meta_init.sql` 创建的 `default`：

```bash
psql "postgresql://lakesoul_test:lakesoul_test@127.0.0.1:5433/default"
```

任何 PostgreSQL 客户端都可以：`psql`、JDBC、`pgx`、DBeaver 或 BI 工具。

Database 就是 LakeSoul namespace。其内部 `public` 是共享 schema；如果表只应
由 PostgreSQL 端点访问，可以另建 schema（例如 `marts`）。未限定表名按会话
`search_path` 解析，默认是 `public, pg_catalog`：

```sql
CREATE SCHEMA marts;
CREATE TABLE marts.orders (id bigint primary key);
SET search_path = marts, public;
SELECT count(*) FROM orders;   -- marts.orders
```

层级、连接默认值、`SET search_path` 行为和 database/schema DDL 见
[目录与 Schema](../engine/postgres/catalog.md)。

### 4. 建表、写入、查询

```sql
CREATE TABLE orders (
  id     bigint primary key,
  region text,
  amount numeric(20,4)
) WITH (hash_bucket_num = 8);

INSERT INTO orders VALUES (1, 'APAC', 42.00)
ON CONFLICT (id) DO UPDATE
SET region = EXCLUDED.region,
    amount = EXCLUDED.amount;

SELECT region, sum(amount) FROM orders GROUP BY 1;
```

`hash_bucket_num` 控制主键表的哈希分区数。`numeric` 必须显式写出精度和小数位；不带参数的 `numeric` 会被拒绝。

`psql \d orders` 和 `pg_catalog` 查询也都可以用。

### 5. 下一步

- [目录与 Schema](../engine/postgres/catalog.md) —— database/schema 层级、默认解析、
  `search_path` 以及 database/schema DDL。
- [DDL](../engine/postgres/ddl.md) —— 表选项、类型、分区，以及会被拒绝的子句。
- [写入与 Upsert](../engine/postgres/insert-and-upsert.md) —— `ON CONFLICT` 语义、重复键和写入路径。
- [增量 SQL](../engine/incremental-sql/getting-started.md) —— 用 `INSERT ... SELECT` 基于 commit log 维护目标表。
- [PostgreSQL 订阅](../engine/postgres/subscription.md) —— 把源 PostgreSQL publication 复制到 LakeSoul CDC 表。
- [向量检索](../engine/vector-search/api.md) —— 湖上 ANN 索引上兼容 pgvector 的 SQL 与 Python API。

### 对象存储

当 warehouse 前缀在 S3 或兼容 S3 的存储上时，传入对象存储凭证。先替换第 2 步的端点容器：

```bash
docker rm -f lakesoul-endpoint
docker run -d --name lakesoul-endpoint --network lakesoul \
  --add-host=host.docker.internal:host-gateway \
  -p 127.0.0.1:5433:5433 \
  -e LAKESOUL_PG_URL='jdbc:postgresql://lakesoul-pg:5432/lakesoul_test?stringtype=unspecified' \
  -e LAKESOUL_PG_USERNAME=lakesoul_test \
  -e LAKESOUL_PG_PASSWORD=lakesoul_test \
  ghcr.io/lakesoul-io/lakesoul:latest \
  --bind 0.0.0.0 --port 5433 \
  --warehouse-prefix s3://lakesoul-test-bucket/warehouse \
  --endpoint http://host.docker.internal:9000 \
  --s3-bucket lakesoul-test-bucket \
  --s3-access-key rustfsadmin \
  --s3-secret-key rustfsadmin
```

对象存储和端点在同一个 Docker 网络时，把 `host.docker.internal` 换成对象存储的服务名。需要 virtual-hosted 请求的存储加 `--s3-virtual-host-style`。

### 常见问题

- **`FATAL: database ... does not exist`** —— 连接一个已存在的 namespace。快速开始用 `default`；其他 namespace 通过管理 API 或 Python catalog 创建。
- **`CREATE TABLE needs a configured warehouse`** —— 给端点容器传 `--warehouse-prefix`。
- **Connection refused** —— 检查端口映射、`--bind` / `--port` 参数，以及 `docker logs lakesoul-endpoint`。
