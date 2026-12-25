---
slug: /engine/postgres/federation
sidebar_position: 1
sidebar_label: 概览
---

# PostgreSQL 外部表

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul 的 PostgreSQL 端点可以把 LakeSoul catalog 之外的表注册为当前 namespace
下的**外部表**。查询可以单独读取外部表，也可以把它与本地 LakeSoul 表放在同一个
DataFusion 计划中 join；部分 wrapper 也支持写入。端点把 server、user mapping 和
foreign table 保存在元数据 PostgreSQL 的 `federation` schema。

## 外部数据 wrapper

| Wrapper | 扩展 | 访问方式 | 页面 |
| --- | --- | --- | --- |
| ADBC | `adbc_fdw`（`postgres_fdw` 为兼容别名） | 读和 `INSERT`（append 或按键 upsert） | [ADBC 外部表](adbc.md) |
| S3 外部文件 | `external_file_wrapper` | 读和 append-only `INSERT` | [S3 外部文件](external-files.md) |
| Apache Iceberg | `iceberg_fdw` | 只读（`fs` warehouse 或 REST catalog） | [只读 Iceberg 表](iceberg.md) |

- **ADBC** 通过 [ADBC](https://arrow.apache.org/adbc/) driver 访问其他数据库。
  查询计划只携带 server key，凭据保留在元数据中，由 coordinator 或 worker 解析。
- **外部文件** 通过 DataFusion `ListingTable` 暴露 S3 前缀（`parquet`、`csv` 或
  `json`）。scan 和写 plan 会携带 S3 连接配置（包括凭据）。
- **Iceberg** 暴露 FS/Hadoop 目录布局的 warehouse 或 Iceberg REST catalog，严格
  只读；scan 通过 Iceberg 文件任务分布式执行，并携带解析后的 `FileIO` 属性
  （包括凭据）。

## 共享 DDL 和对象生命周期

外部表创建在 `public` schema 下。支持的 DDL 为 `CREATE/DROP EXTENSION`、
`CREATE/DROP SERVER ... FOREIGN DATA WRAPPER ...`、`CREATE/DROP USER MAPPING` 和
`CREATE/DROP FOREIGN TABLE`。`IMPORT FOREIGN SCHEMA`、`ALTER SERVER`、
`ALTER FOREIGN TABLE`、`GRANT` 和 FDW catalog view 尚未实现。

```sql
DROP FOREIGN TABLE public.remote_users;
DROP USER MAPPING FOR CURRENT_USER SERVER app_source;
DROP SERVER app_source CASCADE;
```

有 foreign table 依赖时，`DROP SERVER` 不带 `CASCADE` 会被拒绝。`DROP FOREIGN
TABLE` 只删除本地元数据，不会删除远端表或数据文件。

各 wrapper 的 server 选项决定凭据放在 user mapping 还是 server 上。ADBC 支持
user mapping 并透传 driver 选项；`external_file_wrapper` 和 `iceberg_fdw` 使用
server 级凭据，并拒绝带 options 的 `CREATE USER MAPPING`，其 plan 会把凭据带到
worker（信任边界说明见各 wrapper 页面）。所有 wrapper 都以 foreign table 声明的
列列表作为 schema contract；如果源类型无法用端点的类型表示，需要显式 cast 或声明
兼容列。

## 增量视图

外部表可以作为增量视图的维表：

```sql
INSERT INTO enriched_orders
SELECT o.id, o.amount, c.segment
FROM orders o
LEFT JOIN remote_customers c ON o.customer_id = c.id;
```

支持的形态、processing-time lookup 语义、目标表键和凭据规则见
[外部表作为维表](../../incremental-sql/external-tables.md)；各 wrapper
页面介绍对应的 DDL 和行为。
