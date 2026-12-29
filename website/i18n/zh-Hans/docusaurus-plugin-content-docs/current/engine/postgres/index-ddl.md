---
sidebar_position: 2.5
sidebar_label: 向量与文本索引 DDL
---

# 向量与文本索引 DDL

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul 的向量索引和文本索引都声明在表上，作为派生对象维护。PostgreSQL
端点把这套声明暴露为普通 DDL，因此可以直接在 `psql` 或 PostgreSQL 驱动里
建表、建索引和查询。Python 和 Spark 使用同一组表属性；对应 API 见
[向量检索 API](../vector-search/api.md) 和[全文检索](../full-text-search/overview.md)。

索引是表所在 schema 中的 relation。`CREATE INDEX` 把索引建在表的 schema 中；
`DROP INDEX` 和 `REINDEX INDEX` 按会话 `search_path` 解析未限定的索引名。见
[目录与 Schema](catalog.md)。

## 建表

向量索引需要主键和向量列；文本索引需要主键和文本列。可以在
`CREATE TABLE` 时一起声明：

```sql
CREATE TABLE docs (
  id        bigint primary key,
  body      text,
  embedding vector(8)
) WITH (
  vector_index_columns = '[{"column":"embedding","dim":8}]',
  text_index_columns   = '[{"column":"body"}]'
);
```

`vector(n)` 存储为带 `pg.vector` 标记的 `FixedSizeList(Float32, n)`；
裸 `vector` 是变长 `List(Float32)`。向量索引需要维度，所以使用
`vector(n)`，或在声明/属性里提供 `dim`。`vector_index_columns` 和
`text_index_columns` 都是 JSON 数组，可以一次声明多列。

同一组属性也被其他 LakeSoul 引擎识别。Python 通过 `vector_index=` /
`text_index=` 和 `properties` 写入，DataFusion SQL 通过
`vector_index_columns` / `text_index_columns` 选项写入。

### 表选项

| 选项 | 取值 | 含义 |
| --- | --- | --- |
| `vector_index_columns` | JSON 数组 | 向量索引声明，例如 `'[{"column":"embedding","dim":8}]'` |
| `text_index_columns` | JSON 数组 | 文本索引声明，例如 `'[{"column":"body"}]'` |
| `index_maintenance` | `deferred`、`off` | `deferred` 只提交数据，索引交给后台 runner 构建（默认）；`off` 关闭自动维护 |

`index_maintenance` 默认是 `deferred`：写入只提交数据，文本与向量索引由统一后台
runner 补齐。`off` 是唯一的自动维护关闭开关。

### 写入向量

向量列的 `INSERT ... VALUES` 接受 pgvector 文本形式，裸写或 cast 都可以：

```sql
INSERT INTO docs VALUES
  (1, 'apple banana', '[1,0,0,0,0,0,0,0]'),
  (2, 'banana cherry', '[0,1,0,0,0,0,0,0]'::vector(8));
```

## 给已有表建索引

```sql
CREATE INDEX docs_embedding_idx ON docs USING hnsw (embedding)
  WITH (m = 16, ef_construction = 64);

CREATE INDEX docs_body_idx ON docs USING gin (body);
```

- LakeSoul 只有一种向量索引实现，`USING hnsw` 和 `USING ivfflat` 都会被接受
  并归一化到它；`WITH (lists = ..., m = ..., ef_construction = ...)` 为兼容
  而接受，但会被忽略。
- `USING gin` 声明文本索引；也接受 `USING bm25` / `USING text`。
- 算子类 `vector_l2_ops` / `vector_ip_ops` 选择 L2 / 内积；
  `vector_cosine_ops` 会被拒绝（索引只支持 L2 和 IP）。
- 每条语句只支持一列，不支持表达式、`INCLUDE` 或部分索引 `WHERE`。
- 索引名只为客户端兼容而接受，不会存储。LakeSoul 用 `(table, column)`
  标识索引，因此不支持 `DROP INDEX name` 和 `REINDEX INDEX name`；删除向量
  索引用 `lakesoul_drop_vector_index`。
- `index_maintenance = 'deferred'` 的表上，`CREATE INDEX` 只保存声明，由后台
  runner 构建；默认（未设置该属性）或 `off` 的表上，显式 `CREATE INDEX` 在返回前
  构建已有数据的索引。

不写 `USING` 时，`CREATE INDEX` 按列类型推断：浮点列表列声明向量索引，
`text` 列声明文本索引；其他类型会要求显式指定方法。

## 修改索引声明

```sql
ALTER TABLE docs SET (index_maintenance = 'deferred');
ALTER TABLE docs SET (vector_index_columns =
  '[{"column":"embedding","dim":8}]');
ALTER TABLE docs SET (text_index_columns = '[{"column":"body"}]');
ALTER TABLE docs RESET (index_maintenance);
```

`ALTER TABLE ... SET` 只声明或替换索引属性，不构建索引；构建请执行
`REINDEX TABLE`。`SET (vector_index_columns = '[]')` 和
`RESET (vector_index_columns)` 会被拒绝：通过 `ALTER TABLE` 删除声明会留下
索引文件。删除向量索引请使用 `lakesoul_drop_vector_index`。

## 构建与重建

```sql
REINDEX TABLE docs;
SELECT lakesoul_rebuild_index('docs', 'all');  -- all | vector | text
```

`REINDEX TABLE` 会从所有 active 数据文件重建表上的全部索引。
`lakesoul_rebuild_index` 是 SQL 函数形式，kind 参数为 `all`、`vector` 或
`text`。在 `--rbac` 下，`lakesoul_rebuild_index` 和
`lakesoul_drop_vector_index` 虽然以 `SELECT` 函数调用，也要求表 owner 或空间管理员。

## 后台索引维护

文本与向量索引都由统一进程自动维护：写入只提交数据文件，worker 发布源覆盖证明，完成
文本补建、有界同代合并、比例重训与自动 GC。`index_maintenance = 'off'` 是唯一的表级
自动维护关闭开关；默认与 `deferred` 都会把文本和向量补建交给 worker。显式
`REINDEX TABLE`、`lakesoul_rebuild_index`，以及非 deferred 表上的 `CREATE INDEX`
仍是同步的运维入口，不属于 upsert/compaction 写路径。

- `lakesoul pg_endpoint --index-maintenance-executor local` 会拉起并监督一个
  `lakesoul index_maintenance` 子进程；all-in-one 默认使用这个模式。
- `--index-maintenance-executor external` 交给独立 Deployment；Helm 的
  `indexMaintenance.mode=runner` 会运行 `lakesoul index_maintenance`，`coordinator`
  使用本地子进程，`off` 关闭后台索引维护。
- 向量任务通过持久化 `maintenance_queue` 协调；文本补建使用持久的按列队列表
  `public.text_maintenance_queue`（由 4.1 元数据迁移 `V4000001` 创建）。数据库尚未安装该表时，新二进制
  回退到旧版 deferred scan；表存在时，文本 runner 每轮仍持有共享的 `maintenance.lease`，
  因此多个 coordinator/runner 以及旧版本 runner 不会重复工作。

要自己运行统一维护进程，可以启动一个或多个 `lakesoul index_maintenance` 进程，并给它们
和端点相同的 metadata 与对象存储配置：

```bash
lakesoul index_maintenance --object-store-options /etc/lakesoul/object-store.json
```

新声明的向量索引初始不可用。worker（或显式构建）发布源覆盖证明前，planner 会保留精确
排序扫描，而不是请求证明门控的 index-only 路径；构建失败时声明保持不可用，精确扫描继续
返回正确结果（已有 coverage-only 索引时仍可走 candidate/exact 路径）。尚未构建的文本索引
仍保证查询正确：worker 构建完成前，查询回退到精确扫描或 pending-tail 混合路径。

租约表由 `script/meta_init.sql` 创建。

### 滚动升级

- 旧二进制不感知 `public.text_maintenance_queue`，继续使用旧版 deferred scan +
  `maintenance.lease`；新二进制在未安装新表的数据库上也回退到同一 scan，因此 worker 可以
  在元数据迁移之前或之后启动。
- 旧文本 worker 只选择显式设置 `index_maintenance = 'deferred'` 的表。混合版本期间如需由
  旧 worker 追平新写入，请显式设置该属性；未设置该属性（缺省）或带历史值的声明由新 worker
  追平。请随新 writer 一起部署新的 `lakesoul index_maintenance` runner。

## 被拒绝的形式

以下形式以 SQLSTATE `0A000` 拒绝：

- `CREATE INDEX ... USING btree/hash/gist/brin`
- 多列、表达式、`INCLUDE` 和部分索引（`WHERE`）
- `UNIQUE` 索引
- `CREATE INDEX ... USING hnsw` 搭配 cosine 算子类
- `DROP INDEX` 和 `REINDEX INDEX/SCHEMA/DATABASE`
- 通过 `ALTER TABLE ... SET ... '[]'` 或 `RESET` 删除向量声明

`DROP INDEX` 不是删除向量索引的入口。请使用：

```sql
SELECT lakesoul_drop_vector_index(
  'docs',      -- table
  'default',   -- namespace
  'embedding', -- column
  false,       -- keep_declaration
  true,        -- purge_files
  0.0,         -- grace seconds
  true,        -- wait_for_cleanup
  false        -- dry_run
);
```

## 另见

- [目录与 Schema](catalog.md) —— database、schema 和 `search_path` 解析。
- [PostgreSQL DDL](ddl.md) — 普通建表和列 DDL。
- [向量检索 API](../vector-search/api.md) — Python、SQL 和 pgwire 检索。
- [全文检索](../full-text-search/overview.md) — 文本索引和 BM25 API。
- [向量检索快速开始](../vector-search/quickstart.md)。
