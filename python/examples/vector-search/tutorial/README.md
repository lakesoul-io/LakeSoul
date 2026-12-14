# LakeSoul 向量检索教程

本目录只保留可运行的 Notebook；概念、配置和 API 说明见
[官网快速开始](../../../website/docs/engine/vector-search/quickstart.md)。

## 当前语义（2026-12）

- 向量索引是表上的**可重建 sidecar**；写路径只提交数据；
- 索引由 maintenance worker 或显式 `table.rebuild_vector_index()` 发布；后者会写
  `index_source_snapshot`（source proof），单条 `rerank=index` 查询依赖它走索引快路径；
- upsert 在原生数据层按 merge-on-read 追加版本；worker 用同代合并（`maintenance` profile 为有界
  encoded-run 合并，旧路径为本地折叠）+ `shard_max_delta_ratio` 触发的 generation 重训维护索引；
- auto-GC 在长历史下可能一直 deferred（16 MiB history 预算 + same-generation 排除），
  生产需要在维护窗口周期执行 registry 分页回收：
  `lakesoul vector_maintenance --table-id <uuid> --gc-vector-index-pages --apply-vector-gc --gc-cursor-file ...`
  （旧的直接 GC API `table.gc_vector_index_objects()` 已禁用）；
- 教程为了单机可重复运行会显式调用 `rebuild_vector_index()` 发布 proof；生产环境
  应保持 `lakesoul vector_maintenance` worker 常驻；
- **多租户/RBAC 部署**中，worker、显式 `rebuild_vector_index()` 和显式分页 GC 需以
  元数据表 owner 或 `BYPASSRLS` 服务角色运行；租户角色可以读向量索引、可以维护
  自己的文本索引，但直接发布向量元数据会被拒绝。

不变量：教程只操作向量 sidecar、向量元数据和公开 API，不修改原生数据文件、
事务 CAS、MOR/CDC、快照、分区和 catalog 语义。

## Notebooks

| Notebook | 内容 |
|---|---|
| [minio_end_to_end.ipynb](minio_end_to_end.ipynb) | MinIO/S3 端到端：建表、写入、显式建索引（proof）、查询、缓存配置 |
| [existing_table_vector_index.ipynb](existing_table_vector_index.ipynb) | 已有表补建向量索引（`rebuild_vector_index` → source proof）、确认 S3 路径、查询 |
| [drop_vector_index.ipynb](drop_vector_index.ipynb) | 删除向量索引、删除后查询回退、重建与 GC |
| [native_python_batch.ipynb](native_python_batch.ipynb) | Python 原生批量：Session/Table 入口、L2/IP、index/exact、返回结构、基线验证与清理 |
| [native_batch_sql.ipynb](native_batch_sql.ipynb) | 一次 SQL 原生批量检索、query 表/JSON 输入、结果验证、可选 pgwire 与清理 |
| [vector_upsert_compaction.ipynb](vector_upsert_compaction.ipynb) | deferred upsert、显式 maintenance/rebuild、同代合并（局部折叠/有界 encoded-run）与 generation 重训说明、registry GC |
| [vector_upsert_compaction_bench.ipynb](vector_upsert_compaction_bench.ipynb) | Deferred 写延迟 P50/P95、rebuild/registry 分页 GC 成本、维护前后 index/exact 查询延迟 |

## 启动维护 worker

生产环境需要让 `lakesoul vector_maintenance` 常驻；它负责 catch-up、同代合并（`maintenance` profile 为有界 encoded-run 合并）、ratio 触发的 generation 重训，并发布 source proof。worker 使用与 Python 相同的 `LAKESOUL_PG_*` 环境变量和对象存储选项。RBAC 部署
中该账号必须是元数据表 owner 或 `BYPASSRLS` 服务角色。

```bash
# 对象存储选项文件；本地路径可省略 --object-store-options
cat > /tmp/lakesoul-object-store.json <<'JSON'
{"fs.s3a.bucket":"your-bucket","fs.s3a.endpoint":"http://127.0.0.1:9000",
 "fs.s3a.access.key":"minioadmin","fs.s3a.secret.key":"minioadmin",
 "fs.s3a.path.style.access":"true"}
JSON

export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_bench?stringtype=unspecified'
export LAKESOUL_PG_USERNAME=lakesoul_test LAKESOUL_PG_PASSWORD=lakesoul_test

# 常驻 worker：maintenance 模式（20ms poll、有界 consolidation）
lakesoul vector_maintenance --profile maintenance \
  --object-store-options /tmp/lakesoul-object-store.json

# 或只对一张表做一次 catch-up 后退出
lakesoul vector_maintenance --table-id <table-uuid> --once \
  --object-store-options /tmp/lakesoul-object-store.json

# 只读查看维护水位（不执行写操作）
lakesoul vector_maintenance --table-id <table-uuid> --stats \
  --object-store-options /tmp/lakesoul-object-store.json
```

说明：

- 写窗口希望最高 catch-up 优先级时用 `--profile online`（consolidation deferred）；维护窗口用 `--profile maintenance`；
- 需要强制一次 consolidation：`--trigger-consolidation`；
- worker 本身不保证 auto-GC 回收 same-generation 旧对象；长跑时仍需按维护窗口执行 registry 分页 GC：
  `lakesoul vector_maintenance --table-id <uuid> --gc-vector-index-pages --apply-vector-gc --gc-cursor-file <file>`
  （旧直接 API `gc_vector_index_objects` 已禁用）；
- 升级扩展/代码后重启 worker，并确认它使用同一份 PG/对象存储配置。

## 前置条件

- 已初始化的 PostgreSQL 元数据库。可使用本页的初始化脚本，新库由 `script/meta_init.sql` 初始化，已有库由 `script/metadata_migrate.py migrate` 升级。
  如启用多租户/RBAC，再执行 `script/meta_rbac_init.sql`（本教程默认用 owner 连接）。
- LakeSoul Python 扩展（需要 `ci-unify` feature）；
- MinIO / S3 或本地路径；
- 可选：`psycopg` + `pgvector`（pgwire 示例）。

环境变量与最小示例见[快速开始](../../../website/docs/engine/vector-search/quickstart.md)；
性能数字见[性能基准](../../../website/docs/engine/vector-search/benchmarks.md)。

## 环境初始化（元数据库）

Notebook 需要**按当前仓库初始化过**的元数据库。第一次使用或升级代码后，建议重建一个专用库：

```bash
PGHOST=127.0.0.1 PGPORT=5432 PGUSER=lakesoul_test PGPASSWORD=... \
  ./setup_tutorial_db.sh lakesoul_tutorial
```

脚本用 `metadata_migrate.py` 校验并应用迁移，并检查向量 GC 注册表、函数、触发器及向量元数据读策略。失败时会显示 PostgreSQL 错误并退出。成功后，在 shell 或 notebook 中设置脚本打印的 `LAKESOUL_PG_*` 变量，再重启 Jupyter kernel。

## 常见报错对照

| 现象 | 原因 | 处理 |
|---|---|---|
| 第 1 个 code cell 的元数据自检报错 / `table not found` 但写入成功 | 连到了旧 schema 的库，或扩展/内核版本过旧 | 用脚本重建库；重启 kernel；确认扩展已按当前源码重建（`cd python && maturin develop`） |
| `column ... does not exist`（如 `covered_files`、`creator`） | 缺 `script/metadata-migrations/V400000*` | 对目标库执行脚本（可重复执行） |
| `AlreadyExistsError` | 上次运行残留演示表 | notebook 的 `ensure_demo()`/清理 cell 会自动清理；或手动 `catalog.drop_table(...)` |
| 单条 `rerank=index` 很慢（退 exact） | 显式 build 没有发布 source proof | 改用 `rebuild_vector_index()`，或 build 后跑 `lakesoul vector_maintenance --once` |
| 查询结果能看到旧版本 | 复用了旧 session/快照 | 重新创建 session 后再验证；索引发布是异步的 |
