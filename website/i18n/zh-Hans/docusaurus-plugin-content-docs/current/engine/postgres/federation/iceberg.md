---
sidebar_position: 4
sidebar_label: Iceberg（只读）
---

# 只读 Iceberg 表（`iceberg_fdw`）

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`iceberg_fdw` 通过 FS/Hadoop 目录布局或 Iceberg REST catalog 把 Apache Iceberg
表暴露为只读外表。server 配置 catalog 和存储，foreign table 指定 namespace 和
表名。共享 DDL 和对象生命周期见[外部表总览](index.md)；本页介绍 FS/REST
catalog、分布式读取和限制。

```sql
CREATE EXTENSION iceberg_fdw;

CREATE SERVER iceberg_warehouse
FOREIGN DATA WRAPPER iceberg_fdw
OPTIONS (
  catalog_type 'fs',
  warehouse    's3://lakehouse/iceberg-warehouse',
  endpoint     'http://rustfs:9000',
  access_key_id 'rustfsadmin',
  secret_access_key 'rustfsadmin',
  region       'us-east-1',
  virtual_host_style 'false'
);

CREATE FOREIGN TABLE public.orders (
  id          bigint,
  name        text,
  amount      numeric(20,4)
)
SERVER iceberg_warehouse
OPTIONS (
  namespace  'analytics',
  table_name 'orders'
);
```

`catalog_type` 默认 `fs`。

`catalog_type 'fs'` 时，表目录为 `<warehouse>/<namespace>/<table>`（多级
`namespace` 如 `analytics.prod` 对应 `analytics/prod`），metadata 位于表目录下的
`metadata/`。每次 scan 时，端点先读取 `metadata/version-hint.text`（如果存在），
否则列举 `metadata/` 并在 `vN.metadata.json`、`<version>-<uuid>.metadata.json`
及其 `.gz.metadata.json` 压缩形式中选择版本号最大的文件。因此其他引擎提交的新
snapshot 会在下一次查询生效。`warehouse` 接受绝对 `s3://`、`s3a://` 或
`file:///` URL。不支持 `metadata_location` 选项。

`catalog_type 'rest'` 时，server 指向 Iceberg REST catalog，端点在每次查找表时
从 catalog 加载 metadata：

```sql
CREATE SERVER iceberg_rest
FOREIGN DATA WRAPPER iceberg_fdw
OPTIONS (
  catalog_type 'rest',
  uri         'http://iceberg-rest:8181',
  warehouse   's3://lakehouse/iceberg-warehouse',
  token       '...',       -- 或者 credential 'client-id:client-secret'
  endpoint    'http://rustfs:9000',
  access_key_id 'rustfsadmin',
  secret_access_key 'rustfsadmin',
  region      'us-east-1',
  virtual_host_style 'false'
);
```

`uri` 必填，支持 `http://` 或 `https://`；`warehouse` 可选，会传给 catalog。
REST catalog 属性支持透传：`token`、`credential`、`rest.auth.type`、
`oauth2-server-uri`、`scope`、`audience`、`resource`、`prefix`、
`rest-page-size`、`rest-table-cache.max-entries`、
`rest-table-cache.expire-after-write-ms` 以及 `header.*`。配置了 `token` 时直接
作为 bearer token 发送；否则使用 `credential` 在 OAuth2 token endpoint 换取
token。REST catalog 的表位置由 catalog 决定，不是由 warehouse 路径拼接得到。

存储选项沿用 `external_file_wrapper` 的命名：`endpoint`、`access_key_id`（或
`ak`）、`secret_access_key`（或 `sk`）、`session_token`、`region`、
`virtual_host_style` 和 `allow_http`，并映射到 Iceberg `FileIO` 属性
（`s3.endpoint`、`s3.access-key-id`、`s3.secret-access-key`、
`s3.session-token`、`s3.region`、`s3.path-style-access`）。只支持 server 级
凭证，`iceberg_fdw` server 上带 options 的 `CREATE USER MAPPING` 会被拒绝。
`fs` catalog 要求 coordinator 能列举 metadata 目录（或能读取 `version-hint.text`
及其指向的 metadata 文件）；`rest` catalog 要求 coordinator 能访问 REST endpoint
和数据文件。

foreign table 声明的列列表是类型契约，列名、顺序和兼容的 Arrow 类型必须与
Iceberg 表当前 schema 一致（忽略 nullability 和 Arrow field metadata），不一致会
在构造 provider 时失败。Iceberg 表 schema 演进后需要删除并重建 foreign table。
`fs` catalog 只支持标准 `<table_dir>/metadata` 布局，不解析自定义
`write.metadata.path`。

## 分布式读取

Iceberg scan 走分布式执行计划。coordinator 从 FS warehouse 布局或 REST catalog
读取 metadata 和 manifest，然后把文件任务下发给 worker；scan plan 会携带 Iceberg
`FileIO` 存储属性（包括凭据），worker 直接读取数据文件，不访问 warehouse metadata
目录或 REST catalog，也不加载 federation 元数据。projection、filter 和 limit 会按
Iceberg reader 的能力下推到 scan。由于凭据会进入 plan payload，coordinator 与
worker 之间必须使用 TLS 或可信网络，并避免在会打印 payload 的日志级别打印执行
计划。所有 coordinator 和 worker 必须使用相同构建和分布式协议版本。

## 当前限制

- 只读：不支持 `INSERT`、`UPDATE`、`DELETE`、`MERGE` 和 Iceberg 表 DDL，provider
  会明确拒绝插入。
- 暂不支持 SQL/Hive/Glue catalog 和 `metadata_location` 固定快照表，支持 `fs`
  和 REST catalog。
- REST catalog 请求只由 coordinator 发起，worker 不访问 REST catalog；解析后的表
  的 `FileIO` 属性会按上文说明进入 scan plan。
- 每次 scan 只读取一个 metadata 版本（规划时发现的最新版本）；同一查询中的两张
  Iceberg 表不保证共享同一 snapshot。
- foreign table 声明 schema 必须与 Iceberg schema 完全匹配，暂不支持列裁剪或类型
  转换。
- `iceberg_fdw` 暂不支持 `IMPORT FOREIGN SCHEMA`。
