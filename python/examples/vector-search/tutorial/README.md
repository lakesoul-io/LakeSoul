# LakeSoul 向量检索教程

本目录只保留可运行的 Notebook；概念、配置和 API 说明见
[官网快速开始](../../../website/docs/engine/vector-search/quickstart.md)。

## Notebooks

| Notebook | 内容 |
|---|---|
| [minio_end_to_end.ipynb](minio_end_to_end.ipynb) | MinIO/S3 端到端：建表、写数据、查询、缓存配置 |
| [existing_table_vector_index.ipynb](existing_table_vector_index.ipynb) | 已有表补建向量索引、确认 S3 路径、查询 |
| [drop_vector_index.ipynb](drop_vector_index.ipynb) | 删除向量索引、删除后查询回退 |
| [native_python_batch.ipynb](native_python_batch.ipynb) | Python原生批量：Session/Table入口、L2/IP、index/exact、返回结构、基线验证与清理 |
| [native_batch_sql.ipynb](native_batch_sql.ipynb) | 一次SQL原生批量检索、query表/JSON输入、结果验证、可选pgwire与清理 |
| [vector_upsert_compaction.ipynb](vector_upsert_compaction.ipynb) | 增量 upsert 与两层 compaction：写入后自动维护、deferred 延迟维护、`build_vector_index`/`rebuild_vector_index`，以及维护 worker 的 `--profile=online|maintenance` 自动 compaction |
| [vector_upsert_compaction_bench.ipynb](vector_upsert_compaction_bench.ipynb) | Upsert / compaction 性能测试：写延迟 P50/P95、内联 vs deferred 维护、搜索延迟、rebuild 与 worker 单轮合并耗时 |

## 前置条件

- PostgreSQL 元数据库；
- LakeSoul Python 扩展（需要 `ci-unify` feature）；
- MinIO 或本地路径；
- 可选：`psycopg` + `pgvector`（pgvector 兼容服务示例）。

环境变量与最小示例见 [快速开始](../../../website/docs/engine/vector-search/quickstart.md)。

## 环境初始化（元数据库）

Notebook 需要**按当前仓库初始化过**的元数据库。第一次使用或升级代码后，建议重建一个专用库：

```bash
# 连接信息走标准 PG 变量；容器里的 QA 库示例见下方说明
PGHOST=127.0.0.1 PGPORT=5432 PGUSER=lakesoul_test PGPASSWORD=... \
  ./setup_tutorial_db.sh lakesoul_tutorial
```

脚本会执行 `script/meta_init.sql` 与 `script/metadata-migrations/V400000*.sql`，最后打印需要 `source`/导出的 `LAKESOUL_PG_*` 变量。
设置之后重启 Jupyter kernel，再运行 notebook。

常见报错对照：

| 现象 | 原因 | 处理 |
|---|---|---|
| 第 1 个 code cell 的元数据自检报错 / `table not found` 但写入成功 | 连到了旧 schema 的库，或扩展/内核版本过旧 | 用脚本重建库；重启 kernel；确认扩展已按当前源码重建（`cd python && maturin develop`） |
| `column ... does not exist`（如 `covered_files`、`creator`） | 缺 `script/metadata-migrations/V400000*` | 对目标库执行脚本（可重复执行） |
| `AlreadyExistsError` | 上次运行残留演示表 | 新版 notebook 的 `ensure_demo()` 会自动清理；或手动 `catalog.drop_table(...)` |
