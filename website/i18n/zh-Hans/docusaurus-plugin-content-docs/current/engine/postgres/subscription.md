---
sidebar_position: 7
sidebar_label: PostgreSQL 订阅
---

# 订阅

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`lakesoul pg_endpoint` 可以订阅 PostgreSQL 逻辑复制 publication 或 MySQL 8.0/8.4 binlog 流，把变更写入 LakeSoul CDC 表。订阅通过 PostgreSQL 端点创建：`CREATE SUBSCRIPTION` 校验源库和目标表，把定义和进度写入元数据 PostgreSQL，并拉起受监管的订阅进程。

这是把逻辑复制写入 LakeSoul，不是 PostgreSQL 扩展，也不是另一套 CDC 集群。每张源表对应一张目标表，一张目标表只能被一个订阅使用。多表订阅共享同一个源数据流和一个订阅进程。

## 支持的源库

### PostgreSQL

PostgreSQL 源库需要满足：

- PostgreSQL 14 或更新版本，且必须是主库（不能是 hot standby）；
- 配置 `wal_level = logical`，并设置足够的 `max_replication_slots` 和 `max_wal_senders`；
- 源表是 `public` schema 下的普通表，有主键，并设置 `REPLICA IDENTITY FULL`；
- 创建 publication 时发布 `insert`、`update` 和 `delete`（不支持 `truncate`）。

源库用户需要 `REPLICATION` 权限以及源表的 `SELECT` 权限。建议使用只具备所需权限的专用复制用户。

```conf
wal_level = logical
max_replication_slots = 4
max_wal_senders = 4
```

修改 `wal_level` 后重启 PostgreSQL。创建表、replica identity 和 publication：

```sql
CREATE TABLE public.users (
  id         bigint PRIMARY KEY,
  name       text NOT NULL,
  amount     numeric(20,4),
  updated_at timestamptz
);

ALTER TABLE public.users REPLICA IDENTITY FULL;

CREATE PUBLICATION app_pub
  FOR TABLE public.users
  WITH (publish = 'insert,update,delete');
```

必须使用 `REPLICA IDENTITY FULL`，因为 `UPDATE` 和 `DELETE` 需要完整 old tuple（包括未变化的 TOAST 值）。订阅端会从 old tuple 补齐未变化的 TOAST 列；没有 FULL 时这些值不可得。把 `max_slot_wal_keep_size` 设置为能容纳订阅可能保留的 WAL 的大小，并尽量在业务低峰执行大表初始拷贝。

#### PostgreSQL 类型映射

| PostgreSQL 源类型 | LakeSoul/Arrow 类型 | 说明 |
| --- | --- | --- |
| `boolean` | `Boolean` | |
| `smallint`、`int2` | `Int16` | |
| `integer`、`int`、`int4` | `Int32` | |
| `bigint`、`int8` | `Int64` | |
| `real`、`float4` | `Float32` | |
| `double precision`、`float8` | `Float64` | |
| `numeric(p,s)` | `Decimal128(p,s)` | `1 <= p <= 38`，`0 <= s <= p` |
| `text`、`varchar`、`char`、`name` | `Utf8` | |
| `bytea` | `Binary` | |
| `date` | `Date32` | |
| `time` | `Time64(Microsecond)` | |
| `timestamp` | `Timestamp(Microsecond)` | 无时区 |
| `timestamptz` | `Timestamp(Microsecond, UTC)` | |
| `uuid` | `Utf8` | |
| `json`、`jsonb` | `Utf8` | 目标保留 JSON 逻辑类型标记；`jsonb` 值会被规范化 |

无精度的 `numeric` 不会被自动创建为目标表，请手工创建并指定 `numeric(precision, scale)`。支持的 schema 变更见 [Schema 演进](#schema-演进)。

### MySQL

MySQL 源库需要是 MySQL 8.0 或 8.4 主库，并配置：

- `binlog_format=ROW`
- `binlog_row_image=FULL`
- `binlog_row_metadata=FULL`
- 清空 `binlog_row_value_options`

源用户需要 `SELECT`、`REPLICATION SLAVE`（或 `REPLICATION REPLICA`）和 `REPLICATION CLIENT`。MySQL 订阅必须指定 `server_id`，且不能等于源库自身的 id 或其他订阅的 id。

MySQL 订阅读取 `ROW` binlog 事件，没有 `PUBLICATION` 和 replication slot；binlog 位点和 GTID 集合保存在元数据中。如果订阅恢复前 binlog 已被 purge，订阅会停止并要求重新 snapshot。

#### MySQL 类型映射

| MySQL 源类型 | LakeSoul/Arrow 类型 | 说明 |
| --- | --- | --- |
| `TINYINT` | `Int8` / `UInt8` | `UNSIGNED` 映射为 `UInt8` |
| `SMALLINT` | `Int16` / `UInt16` | |
| `MEDIUMINT` | `Int32` / `UInt32` | |
| `INT`、`INTEGER` | `Int32` / `UInt32` | |
| `BIGINT` | `Int64` / `UInt64` | |
| `DECIMAL(p,s)`、`NUMERIC(p,s)` | `Decimal128(p,s)` | `p <= 38` |
| `FLOAT` | `Float32` | |
| `DOUBLE`、`REAL` | `Float64` | |
| `BIT` | `Binary` | |
| `DATE` | `Date32` | |
| `DATETIME` | `Timestamp(Microsecond)` | 无时区 |
| `TIMESTAMP` | `Timestamp(Microsecond, UTC)` | |
| `TIME` | `Int64` | 微秒 |
| `YEAR` | `Int16` | |
| `CHAR`、`VARCHAR`、`TEXT` 系列 | `Utf8` | |
| `BINARY`、`VARBINARY`、`BLOB` 系列 | `Binary` | |
| `ENUM`、`SET` | `Utf8` | |
| `JSON` | `Utf8` | 目标保留 JSON 逻辑类型标记 |

不支持的 MySQL 源类型包括 `GEOMETRY`、`VECTOR`、超过 38 位的 `DECIMAL`、按声明字符集无法解码的文本以及 zero date。

## 目标表

目标表可以自动创建。设置 `auto_create = true` 后，缺失的目标表会创建在服务器 warehouse 下：

```text
<warehouse>/<target_namespace>/<target_table>
```

自动创建的表使用源列名和类型、源主键，并带有 `hash_bucket_num = 4`、
`file_format = vortex-compact` 和 `rowKinds text` CDC 列。源表本身不能已经有与 `cdc_column` 同名的列。

SQL 服务器使用自己的 `--warehouse-prefix`；CLI 订阅需要传 `--warehouse-prefix`（或 `LAKESOUL_WAREHOUSE`）。`DROP SUBSCRIPTION` 不会删除自动创建的目标表。

也可以通过 PostgreSQL 端点手工创建目标表。连接使用的 database 就是目标 LakeSoul namespace：

```sql
CREATE TABLE users (
  id         bigint PRIMARY KEY,
  name       text NOT NULL,
  amount     numeric(20,4),
  updated_at timestamptz,
  "rowKinds" text
) WITH (
  use_cdc = true,
  lakesoul_cdc_change_column = 'rowKinds',
  hash_bucket_num = 4
);
```

目标表的非 CDC 列要和源列同名、类型兼容，主键要和源表一致，且不能是 range partition 表。managed 快照要求目标表为空。CDC 列不需要出现在源表中，由订阅端填写。

### Schema 演进

`schema_evolution = 'auto'` 是默认值。目标 schema 只会向前演进：

- 源端新增列时，目标追加 nullable 列；已有目标行读到 `NULL`；
- `smallint → integer → bigint`、`real → double precision` 以及 decimal 精度/scale 放宽会更新目标类型；旧数据文件在读取时 cast；
- 源端 `DROP NOT NULL` 会把目标列放宽为 nullable；
- text/varchar/char、json/jsonb、uuid/text 等 Arrow 表示都是 `Utf8` 的变化不需要改目标；订阅创建或新增的 `json`/`jsonb` 目标会保留 `arrow.json` / `pg.json` 标记；
- 源端类型变窄时，保留已经更宽的目标类型。

PostgreSQL 订阅端在下一次 pgoutput `Relation` 消息（该表下一次被使用时）获知 schema 变化。订阅停止期间发生的 DDL 会在启动时通过源 catalog 对齐。读取旧 WAL 时仍按当时的 `Relation` 版本解析：后来新增的列填 `NULL`，旧类型 cast 到新目标类型。

MySQL 的 `ALTER TABLE` 支持 `ADD COLUMN`、安全数值放宽和放宽 `NOT NULL`；拒绝 `DROP`、`RENAME`、`TRUNCATE` 和类型收窄。

以下变化会直接报错，不做猜测：

- `DROP COLUMN` 和 `RENAME COLUMN`；
- 主键名称或类型变化；
- 目标类型无法容纳源类型时继续变窄；
- `integer → text` 等跨类型族变化；
- `timestamp` ↔ `timestamptz`；
- 带默认值的新增列（无法回填已有目标行）；
- 自动创建无精度 `numeric` 的表（请手工创建并指定 `numeric(precision, scale)`）。

设置 `schema_evolution = 'none'` 可以在任何 schema 不匹配时停止订阅，而不修改目标表。

## 创建订阅

`CONNECTION` 对 PostgreSQL 是 `postgresql://`/`postgres://` URL，对 MySQL 是 `mysql://` URL。PostgreSQL 使用普通 libpq 风格连接串；订阅端会在内部补上 replication 参数。

### PostgreSQL 单表订阅

```sql
CREATE SUBSCRIPTION users_from_app
CONNECTION 'postgresql://user:pass@source:5432/app'
PUBLICATION app_pub
WITH (
  source_table         = 'public.users',
  target_table         = 'users',
  snapshot             = 'managed',
  auto_create          = true,
  schema_evolution     = 'auto',
  cdc_column           = 'rowKinds',
  slot_name            = 'users_from_app',
  primary_key          = 'id',
  commit_rows          = 50000,
  commit_interval_ms   = 1000,
  snapshot_batch_rows  = 50000,
  snapshot_batch_bytes = 67108864,
  snapshot_parallelism = 4,
  snapshot_memory_bytes = 1073741824
);
```

`CREATE SUBSCRIPTION` 会先校验源库和目标表，再写元数据。命令在本地订阅进程启动后返回，初始快照在后台继续。目标 namespace 默认是连接使用的 database；也可以在 `target_table` 中写成 `namespace.table`。

### PostgreSQL 多表订阅

一个订阅可以把同一 publication 中的多张源表映射到多张 LakeSoul 目标表。所有表共享一个 replication slot 和一个订阅进程；每张表仍然有独立的 LakeSoul commit 和进度。

```sql
CREATE SUBSCRIPTION app_all
CONNECTION 'postgresql://user:pass@source:5432/app'
PUBLICATION app_pub
TABLES (
  public.users    TO users,
  public.orders   TO analytics.orders,
  public.payments TO billing.payments
)
WITH (
  snapshot = 'managed',
  commit_rows = 50000
);
```

`TO` 后面没有 namespace 时使用当前端点 database；写成 `analytics.orders` 时使用对应的 LakeSoul namespace。目标表可以预先创建，也可以在 `auto_create = true` 时自动创建；每张表独立演进，并且只能属于一个订阅。

多表 managed 快照按表执行。每张表使用自己的临时 slot 和 snapshot LSN，完成一张就提交一张；没有跨表快照原子性。`max_replication_slots` 需要为这张临时 slot 留出余量。`snapshot = 'none'` 仍然表示使用已初始化的目标表。

每张表独立 commit，没有跨表原子性。`processed_lsn` 只有在批次内所有表都 commit 成功后才推进。

### MySQL 订阅

```sql
CREATE SUBSCRIPTION mysql_users
CONNECTION 'mysql://user:pass@mysql:3306/app'
TABLES (users TO users)
WITH (
  server_id = 1001,          -- 必填，在同一 MySQL 实例内唯一
  gtid_mode = 'auto',        -- auto | on | off
  snapshot = 'auto',
  snapshot_locking = 'none', -- none | flush
  auto_create = true,
  schema_evolution = 'auto'
);
```

`snapshot_locking = 'none'` 先记录 binlog 位点，再开启一致性快照；快照和增量流会有重叠，依赖目标主键 merge 收敛。`flush` 在记录位点和建立快照事务时持有 `FLUSH TABLES WITH READ LOCK`，边界精确，但需要 `RELOAD` 权限并会短暂阻塞写入。managed snapshot 要求目标表为空；`snapshot = 'none'` 接受预加载目标，会从当前 binlog head 开始，因此预加载期间应暂停写入。

`snapshot_parallelism`（默认 4）会打开最多这么多快照 reader。单列整数主键会按主键范围切分；复合主键或非整数主键则按表并行。每个范围/表独立提交；binlog 从 reader 启动前记录的 boundary 开始，重叠范围靠主键 merge 收敛。`snapshot_locking = 'flush'` 时所有 reader 的 read view 都在锁内打开并固定；`none` 时不同 reader 可能看到略微不同的时间点，流追上后最终一致。

数据按 batch 提交到 LakeSoul，没有跨 worker task 的全局事务。

### 参数说明

| 选项 | 适用源 | 默认值 | 含义 |
| --- | --- | --- | --- |
| `source_table` | PostgreSQL、MySQL | 必填 | 单表订阅的源表。PostgreSQL 支持 `public.users` 或 `users`；MySQL 支持 `users` 或 `database.users`（需与连接 database 一致）。不能与 `TABLES` 同时使用 |
| `target_table` | PostgreSQL、MySQL | 必填 | 目标表，`table` 或 `namespace.table`；未指定 namespace 时使用当前 database |
| `TABLES (...)` | PostgreSQL、MySQL | 无 | 多表映射 `source TO target`；不能与 `source_table`、`target_table` 或 `primary_key` 同时使用 |
| `snapshot` | PostgreSQL、MySQL | `auto` | `auto`、`managed` 会拷贝初始表；`none` 跳过拷贝，从源当前位点开始 |
| `auto_create` | PostgreSQL、MySQL | `false` | 目标不存在时按源 schema 自动创建；需要 warehouse |
| `schema_evolution` | PostgreSQL、MySQL | `auto` | `auto` 自动加 nullable 列、放宽安全类型、放宽 `NOT NULL`；`none` 遇到不匹配直接报错 |
| `cdc_column` | PostgreSQL、MySQL | `rowKinds` | 自动创建目标时使用的 CDC 变更列 |
| `slot_name` | PostgreSQL | 订阅名 | replication slot 名称，不能已存在 |
| `primary_key` | PostgreSQL、MySQL | 自动推断 | 源/目标主键列；省略时从目标表推断。不能与 `TABLES` 同时使用 |
| `commit_rows` | PostgreSQL、MySQL | `50000` | 流式批次达到多少个不同 key 后提交 |
| `commit_interval_ms` | PostgreSQL、MySQL | `1000` | 流式批次最长等待时间 |
| `snapshot_batch_rows` | PostgreSQL、MySQL | `50000` | 快照文件批次行数 |
| `snapshot_batch_bytes` | PostgreSQL | `67108864` | 快照文件批次字节数 |
| `snapshot_parallelism` | PostgreSQL、MySQL | `4` | 并行快照 reader 数。PostgreSQL 使用并行 COPY reader 导入同一 exported snapshot；MySQL 按主键范围/表并行 |
| `snapshot_memory_bytes` | PostgreSQL、MySQL | `1073741824` | 快照 writer 共享的进程级 DataFusion 内存池；`0` 表示不限制 |
| `server_id` | MySQL | 必填 | 唯一的 32 位复制客户端 id；不能等于源库 server id 或其他订阅 |
| `gtid_mode` | MySQL | `auto` | `auto`、`on` 或 `off` |
| `snapshot_locking` | MySQL | `none` | `none` 或 `flush`，见上面的 MySQL 订阅说明 |

`PUBLICATION` 是 PostgreSQL 专有子句。MySQL 订阅使用 `TABLES` 映射语法，并且必须指定 `server_id`。

### 快照行为

PostgreSQL 的初始快照按 CTID 把源表切成多个范围，每个范围一个 COPY reader，每个 reader 自己写文件。所有 reader 导入同一个 exported snapshot，因此并行拷贝仍然只有一个一致点。writer 共享 `snapshot_memory_bytes`，而不是各自占用一份预算。目标表在所有 reader 完成、一次 commit 发布完整快照之前保持为空。

两种源库的 managed 快照都要求目标表为空。`snapshot = none` 允许使用已初始化的目标表，从源当前位点开始，只应用后续变更。

## 修改订阅

```sql
ALTER SUBSCRIPTION users_from_app DISABLE;
ALTER SUBSCRIPTION users_from_app ENABLE;
```

- `DISABLE` 停止订阅进程，但保留 PostgreSQL replication slot。长时间暂停会继续在源库保留 WAL。
- `ENABLE` 从持久化 watermark 继续运行。
- SQL 创建且处于启用状态的订阅会在本地端点或外部订阅 runner 重启后自动拉起。
- 子进程异常退出会记录为 `error`，不会无限重试；执行 `ENABLE` 或重启端点会再次启动。

使用外部 runner 时，`ALTER ... ENABLE` 写入期望状态后返回；`ALTER ... DISABLE` 最多等待 30 秒，直到 runner 把状态置为 `disabled`。超时返回 SQLSTATE `55006`，行保留在 `disabling`，runner 恢复后可重试。

## 删除订阅

```sql
DROP SUBSCRIPTION users_from_app;
DROP SUBSCRIPTION IF EXISTS users_from_app;
```

`DROP` 停止订阅进程、删除 PostgreSQL 源库 replication slot，并删除订阅元数据。它不会删除自动创建的目标表。MySQL 没有 replication slot，删除时会清理元数据和 binlog 位点。

使用外部 runner 时，`DROP SUBSCRIPTION` 最多等待 30 秒让 runner 删除行。超时返回 SQLSTATE `55006`，行保留在 `dropping`，runner 恢复后可重试。

## 查询订阅状态与复制延迟

在 PostgreSQL 端点查询订阅状态：

```sql
SELECT subscription_id, state, source_url,
       snapshot_state, snapshot_complete, snapshot_percent,
       snapshot_rows_done, snapshot_rows_estimated,
       snapshot_tables_done, snapshot_tables_total,
       processed_position, source_position,
       lag_bytes, lag_seconds,
       metrics_updated_at, last_error
FROM lakesoul_subscriptions();

SELECT subscription_id, source_schema, source_table,
       target_namespace, target_table,
       snapshot_state, snapshot_percent,
       snapshot_rows_done, snapshot_rows_estimated,
       data_position, lag_bytes, last_error
FROM lakesoul_subscription_tables()
WHERE subscription_id = 'users_from_app';
```

初始快照仍在拷贝时的示例结果（`snapshot_percent` 是估算值，此时目标表仍为空）：

| subscription_id | state | source_url | snapshot_state | snapshot_complete | snapshot_percent | snapshot_rows_done | snapshot_rows_estimated | snapshot_tables_done | snapshot_tables_total | processed_position | source_position | lag_bytes | lag_seconds | metrics_updated_at | last_error |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| users_from_app | snapshotting | postgresql://source.internal:5432/app | copying | false | 62.5 | 625000 | 1000000 | 0 | 1 | 0/0 | NULL | NULL | NULL | NULL | NULL |

快照完成并进入增量复制后的示例结果（数值仅为示例；`lag_bytes` 为
`0/16B8C50 - 0/16B6C50 = 8192`）：

| subscription_id | state | source_url | snapshot_state | snapshot_complete | snapshot_percent | snapshot_rows_done | snapshot_rows_estimated | snapshot_tables_done | snapshot_tables_total | processed_position | source_position | lag_bytes | lag_seconds | metrics_updated_at | last_error |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| users_from_app | streaming | postgresql://source.internal:5432/app | done | true | 100 | 1000000 | 1000000 | 1 | 1 | 0/16B6C50 | 0/16B8C50 | 8192 | 0.42 | 2026-01-15 10:30:05.000 | NULL |

MySQL 增量订阅的示例结果使用 binlog file:position：

| subscription_id | state | source_url | snapshot_state | snapshot_complete | snapshot_percent | snapshot_rows_done | snapshot_rows_estimated | snapshot_tables_done | snapshot_tables_total | processed_position | source_position | lag_bytes | lag_seconds | metrics_updated_at | last_error |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| mysql_users | streaming | mysql://mysql.internal:3306/app | done | true | 100 | 25000 | 25000 | 1 | 1 | mysql-bin.000123:45678 | mysql-bin.000123:46024 | 346 | 0.18 | 2026-01-15 10:30:05.000 | NULL |

多表订阅可以通过 `lakesoul_subscription_tables()` 查看每张表的进度，以及
PostgreSQL 下每张表自己的 `lag_bytes`：

| subscription_id | source_schema | source_table | target_namespace | target_table | snapshot_state | snapshot_percent | snapshot_rows_done | snapshot_rows_estimated | data_position | lag_bytes | last_error |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| app_all | public | users | default | users | done | 100 | 1000000 | 1000000 | 0/16B6C50 | 4096 | NULL |
| app_all | public | orders | analytics | orders | done | 100 | 250000 | 250000 | 0/16B6C00 | 8192 | NULL |

`state` 会经历 `starting`、`snapshotting`、`streaming`、`stopped`、`disabled` 和 `error`。`snapshot_state` 为 `pending`、`copying`、`done` 或 `failed`；所有映射表完成初始快照后（或 `snapshot = none` 时）`snapshot_complete` 为 true。`source_url` 保留 host、port、database 和非敏感参数，user/password 凭据会被脱敏。

`snapshot_percent` 是估算值。复制过程中优先使用源 catalog 行数估算（PostgreSQL `pg_class.reltuples`，MySQL `information_schema.TABLES`），行数估算不可用时回退到关系/binlog 数据量估算；在原子快照提交完成前上限为 `99.9`。`snapshot_state = done` 时返回 `100`。缺少估算且快照未完成时返回 `NULL`，不会伪造百分比。目标表在快照完成前一直为空。

进入 `streaming` 后：

- `lag_bytes` 是最近采样的源位置（PostgreSQL 使用 `pg_current_wal_flush_lsn()`，MySQL 使用 binlog file position）与已应用位置之间的字节距离。它是近似积压指标，可能包含订阅之外的 WAL/binlog 流量。
- `lag_seconds` 是最近一条已应用事务的端到端应用延迟：本地完成时间减去源事务提交时间戳。源库空闲时保持稳定，前提是源端和订阅端时钟大致同步。
- 只有 `state = 'streaming'` 时这两个延迟字段才有值；否则返回 `NULL`。`metrics_updated_at` 表示最近一次源位置采样的更新时间。
- 多表 PostgreSQL 订阅中，`lakesoul_subscription_tables()` 还会返回每张表相对于其 `data_lsn` 的 `lag_bytes`。

也可以直接在元数据 PostgreSQL 中查看：

```sql
-- 在元数据库执行，不要连 PostgreSQL 端点。
SELECT subscription_id, state, last_error
FROM subscription.subscriptions;

SELECT subscription_id, snapshot_state, snapshot_lsn, data_lsn, state
FROM subscription.tables;
```

订阅进程会写每个订阅自己的日志。启动端点时用 `--subscription-log-dir` 配置日志目录；未设置时使用 `LAKESOUL_LOG_DIR`，再没有就使用系统临时目录下的目录。

## 独立订阅 runner

默认端点自己拉起订阅子进程（`local` 执行器）。在 Kubernetes 中，或者希望把快照的 CPU/内存从 coordinator Pod 中隔离出来时，可以使用外部执行器并单独运行 runner：

```bash
# Coordinator：只写期望状态，需要时等待 runner。
lakesoul pg_endpoint --subscription-executor external ...

# 一个 runner 管理订阅子进程和租约。
lakesoul subscription_runner \
  --runner-id "$HOSTNAME" \
  --subscription-log-dir /var/log/lakesoul/subscriptions
```

runner 按轮询间隔 reconcile `subscription.subscriptions`。子进程运行期间它持有
`subscription.progress.owner` / `lease_expires_at`，为 `starting` 启动子进程，为 `disabled` 停止子进程，并完成 `dropping`。runner 只应运行一个副本：租约可以防止两个 runner 同时管理同一个订阅，但还不是完整的 HA 协议；MySQL 源也没有 replication slot 来阻止重复订阅进程。

CLI 创建的订阅不会被 runner 自动管理，仍然需要手动启动。

## CLI 模式

需要手动运行时，也可以直接启动订阅进程：

```bash
lakesoul subscribe \
  --source-url 'postgresql://user:pass@source:5432/app' \
  --publication app_pub \
  --slot users_from_app \
  --source-table public.users \
  --target-table users \
  --target-namespace default \
  --primary-key id \
  --snapshot managed \
  --auto-create \
  --schema-evolution auto \
  --warehouse-prefix file:///data/lakesoul \
  --snapshot-parallelism 4 \
  --snapshot-memory-bytes 1073741824
```

`--snapshot` 支持 `auto`、`managed` 和 `none`。`--schema-evolution` 支持 `auto` 和 `none`；`--auto-create` 在目标缺失时需要 `--warehouse-prefix`。`--snapshot-parallelism` 设置快照 reader 数，`--snapshot-memory-bytes` 限制 writer 共享的 DataFusion 内存池（`0` 表示不限制）。`--dry-run` 只校验源库、目标表和类型，不创建 slot，也不写订阅元数据。CLI 创建的订阅会记录在元数据库中，但不会由端点自动拉起。

## 工作方式

1. `CREATE SUBSCRIPTION` 校验源库 publication/binlog 配置、源表、主键和列类型，再校验目标 CDC 表。
2. 把定义和零进度写入 `subscription.subscriptions`、`subscription.tables` 和 `subscription.progress`。
3. 端点（本地模式）或独立 runner（外部模式）启动子进程：

   ```text
   lakesoul subscribe --subscription-id <name>
   ```

4. 对于 `auto` 和 `managed`，子进程执行初始快照。PostgreSQL 按 CTID 把表切成多个范围，每个范围一个 COPY reader；所有 reader 导入同一个 exported snapshot，并共享一个有界内存池。全部完成后，在一致点用一次原子 LakeSoul commit 发布所有快照文件。读请求因此只会看到空表或完整快照。MySQL 使用配置的快照锁策略和主键范围/表 reader。
5. 切换完成后，变更按源事务累积；一个批次用一次 LakeSoul commit 写入和发布。commit id 记录源 LSN/binlog 位点，从更早的源位点重放时会跳过已应用的数据。
6. 元数据进度还会记录没有触及订阅表的事务。

## 安全说明

SQL 创建的订阅会把源连接串（包含凭据）写入元数据 PostgreSQL，以便 supervisor 重启子进程。请保护元数据库及其备份，并为源库使用最小权限的复制用户。状态查询输出的 `source_url` 会隐藏 user/password 凭据。

## 下一步

- [快速开始：PostgreSQL 端点](../../get-started/quickstart-postgres.md)
- [DDL](ddl.md)
- [写入与 Upsert](insert-and-upsert.md)
- [运维](operations.md)
- [元数据存储](../../operations/metadata-postgres.md)
