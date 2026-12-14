---
sidebar_position: 6.5
---

# dbt

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

`dbt-lakesoul` 是 PostgreSQL wire endpoint 的轻量 dbt adapter。它基于
`dbt-postgres`，但只生成 LakeSoul 能执行的 SQL，并对 LakeSoul 没有建模的
PostgreSQL 特性尽早报错。使用前需要服务端支持事务性 DDL
（`BEGIN`/`COMMIT` 能够暂存 `CREATE TABLE`、`DROP TABLE`、`ALTER TABLE`）。

Adapter 代码位于
[`integrations/dbt/dbt-lakesoul`](https://github.com/lakesoul-io/LakeSoul/tree/main/integrations/dbt/dbt-lakesoul)。

## 支持的工作流

- `dbt seed`、`dbt run`、`dbt test`、`dbt docs generate`
- `dbt test --store-failures`
- dbt unit tests（`CREATE TEMP TABLE AS`）
- `materialized='table'` 和 `materialized='view'`
- `dbt snapshot`，支持 `timestamp` 和 `check` 两种 strategy
- `incremental` 的 `append`、`merge`、`delete+insert`，以及带简单
  `unique_key` 的默认策略
- `on_schema_change`：`ignore`、`fail`、`append_new_columns`
- `persist_docs`，写入表和列描述
- model、seed 和 snapshot 的 `grants` 配置（需要带 `--rbac` 的端点；见[授权](#授权)）
- 自定义 PostgreSQL schema，包括建模前创建空 schema
- `--full-refresh`
- `dbt compile`、`dbt parse`、`dbt show`、`dbt debug`

暂不支持：

- materialized view
- contract
- index
- 表 rename（`ALTER TABLE <table> RENAME`）；视图 rename 已支持
- incremental `microbatch`、自定义策略和 predicates
- `unique_key` 中使用表达式
- source freshness

不支持的配置会抛出明确的编译错误或数据库错误，不会静默改变语义。

## 安装

```sh
cd integrations/dbt/dbt-lakesoul
python -m pip install -e .
```

请与 `dbt-core`/`dbt-postgres` 安装在同一个 Python 环境中。

## Profile

```yaml
your_project:
  target: dev
  outputs:
    dev:
      type: lakesoul
      host: 127.0.0.1
      port: 55432
      user: lakesoul_test
      password: lakesoul_test
      dbname: default      # 连接对应的 LakeSoul namespace
      schema: public
      threads: 4
```

`dbname`/`database` 是 LakeSoul namespace，不是 PostgreSQL 数据库。
`schema` 是目标 PostgreSQL schema。`public` 是 Spark/Flink 共享层；其他名称
是同一 namespace 内的 PostgreSQL-only schema。关系会渲染为 `<schema>.<name>`。

模型、seed 和列名必须是小写字母、数字和下划线。LakeSoul 会折叠未加引号的
标识符，并拒绝折叠后会改变名称的引号标识符。adapter 总是给列名加引号；如果
模型或 seed 名本身是 SQL 保留字，请在 profile 中启用标识符引号，或者改名。

## Schema

`public` 是对 Spark/Flink 可见的共享层。其他 schema 是 PostgreSQL-only：
它们的表使用 `table_info.pg_schema`，并且有意不写入 `table_name_id`，因此其他
引擎看不到这些表。

- `{{ config(schema='analytics') }}` 遵循 dbt 默认命名约定：
  `<target schema>_analytics`。如果只想使用自定义名称，在项目中覆盖
  `generate_schema_name`。
- `create_schema`、`list_schemas` 和 `check_schema_exists` 使用服务端的 schema
  registry，因此空 schema 对每个线程的连接都可见。
- `drop_schema` 使用 `DROP SCHEMA ... CASCADE`，因此残留模型、视图或旧 relation
  的 schema 可以直接清理。
- 未限定的模型和 source 名称会按会话 `search_path` 解析。若某个模型必须
  与连接 path 无关地访问另一个 schema，仍建议显式写 schema 限定名。
- ACL、GRANT 和行策略按 `(namespace, schema, table)` 解析，因此 `public.t` 与
  `marts.t` 拥有独立的访问规则。

### 授权

`grants` 配置（`dbt_project.yml` 中的 `+grants` 或单个 model 的配置）在模型事务
提交后按权限逐条执行 `GRANT`，因为端点拒绝事务块内的 `GRANT`。这一提交方式与
incremental upsert 相同：授权失败时模型本身已经落库。授权直接下发，不做 revoke
diff：模型会被 drop 并重建，旧授权不会带到新表（与 dbt-postgres 的
`copy_grants=False` 同一假设）。这要求端点带 `--rbac` 并使用 token 用户；没有
`--rbac` 时端点会拒绝 `GRANT`，本次运行失败。post-hook 中的 schema 级授权
（`GRANT USAGE ON SCHEMA ...`）使用端点的 schema ACL，见[目录与 schema](catalog.md#schema-ddl)。

## 模型如何构建

`materialized='table'` 不使用 `CREATE TABLE AS`。adapter 会：

1. 用 `select * from (<model>) ... limit 0` 推断查询的列和类型；
2. 如果目标表已存在，先 drop；
3. 用显式 PostgreSQL 类型创建目标表；
4. 执行 `insert into ... select ...`。

dbt 会把这几步放在同一个事务中，因此构建失败时会回滚 drop/create/insert，
保留旧表。table 模型不能引用自己的目标表（`{{ this }}`），因为目标表在 insert
之前已经被删除。

view 模型使用 `CREATE VIEW`；adapter 通过 `pg_class` 列出视图，因此 dbt 每次运行
都可以重建和重命名它们。

`dbt test --store-failures` 和 unit tests 使用 `CREATE TABLE AS`；unit tests 使用
`CREATE TEMP TABLE AS`。store-failures 表使用关系的目标 schema；unit-test
fixture 使用 `pg_temp`。临时表是会话级 Parquet 表，只支持 CTAS、SELECT 和
DROP，因此 dbt 的测试 fixture 可用，但对临时表的
`INSERT`/`UPDATE`/`DELETE` 不支持。

### snapshot

`dbt snapshot` 第一次运行时用
`create table ... with (primary_key = '<dbt_scd_id>') as ...` 创建带主键的
LakeSoul 目标表；主键列名遵循 `snapshot_table_column_names`。之后的运行把新数据
写入临时表，并通过 dbt 的 `UPDATE ... FROM` 加 `INSERT ... SELECT` 合并。endpoint
会把这种单源等值 update 重写为相关赋值加 `EXISTS`，因此 staging 表对每个
`dbt_scd_id` 最多只能有一行（dbt 正是这样生成的）。

当 dbt 需要加宽目标列时，adapter 使用 `ALTER TABLE ... ALTER COLUMN ... TYPE`，
而不是默认的删列/改名流程。在此功能之前创建的 snapshot 目标表没有主键，请先执行
一次 `dbt snapshot --full-refresh` 重建。

带简单 `unique_key` 的 `incremental` 会在建表时创建主键，并使用
`INSERT ... ON CONFLICT DO UPDATE`。LakeSoul 拒绝在显式事务中执行该语句，
因此 adapter 会先提交待处理的 schema 变更，再在事务外执行 upsert。upsert 失败
不会发布数据；同一次运行中已经提交的 schema 变更会保留。

`delete+insert` 按 upsert 实现，因此模型必须产出目标表的全部列；否则 adapter
会直接报错，而不是静默保留旧值。需要部分列更新时请使用 `merge`。

## 类型

adapter 会把 endpoint 返回的 PostgreSQL 类型映射为 LakeSoul DDL 类型。由于
endpoint 不会在查询结果中报告 typmod：

- 没有 typmod 的 `numeric` 会落成 `numeric(76,38)`；
- `varchar` 会落成不带长度的 `character varying`；
- `timestamp(p)`/`time(p)` 的精度不会保留；
- `char(n)` 会落成 `character varying`，因为 LakeSoul 不模拟 PostgreSQL 的
  空格填充；
- pgvector 列暂不推断，需要先在模型里 cast 成 text，或者单独创建向量列。

Seed 使用 dbt 的 agate 类型推断，映射为 `text`、`bigint`、
`double precision`、`boolean`、`date`、`timestamp` 和 `time`。

## Catalog

LakeSoul 的 `information_schema.columns` 描述的是 Arrow 物理类型
（`Int64`、`Utf8` 等）。adapter 改为读取 `pg_class`/`pg_attribute` 和
`pg_catalog.format_type`，因此 `dbt docs generate` 展示的是 PostgreSQL 类型，
schema change 检测也能看到稳定的类型名。

catalog 也通过 `pg_class` 列出视图；`pg_index`/`pg_indexes` 会列出
vector/text 索引，但 dbt 的 `show indexes` macro 仍为空（它使用 endpoint
不支持的数组算子）。表和列 comment 由 `persist_docs` 通过 `COMMENT ON`
写入，并可通过 `obj_description`/`col_description` 读取。

## 试用

集成项目可以直接对 LakeSoul endpoint 或普通 PostgreSQL 运行：

```sh
cd integrations/dbt/dbt-lakesoul/integration_tests
LAKESOUL_DBT_HOST=127.0.0.1 \
LAKESOUL_DBT_PORT=55432 \
LAKESOUL_DBT_DATABASE=default \
LAKESOUL_DBT_USER=lakesoul_test \
LAKESOUL_DBT_PASSWORD=lakesoul_test \
./run.sh
```

完整的行为说明和限制见
[adapter README](https://github.com/lakesoul-io/LakeSoul/tree/main/integrations/dbt/dbt-lakesoul)。

## 下一步

- [目录与 Schema](catalog.md)
- [事务](transactions-and-catalog.md)
- [DDL](ddl.md)
- [兼容性](compatibility.md)
