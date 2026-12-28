---
sidebar_position: 1
sidebar_label: 快速开始
---

# 向量检索快速开始

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul 的向量检索不是独立向量数据库，而是**表上的可重建 sidecar 索引**：IVF + RaBitQ 索引与数据放在同一对象存储（表目录下的 `_vector_index/`）。写路径只提交数据，索引由维护 worker 异步发布；查询走 LakeSoul 查询引擎，用兼容 pgvector 的 SQL 或 Python SDK。索引只负责召回主键，最终行内容仍由原生数据的 merge-on-read、CDC 删除墓碑和快照语义决定。

本文覆盖：**建表 → 写入/upsert → 建索引 → 查询 → compaction/GC**。完整 API 见 [API 参考](api.md)，参数见[配置](configuration.md)，性能数字见[性能基准](benchmarks.md)，原理见[架构与缓存](architecture.md)、[Upsert 与 Compaction](upsert-compaction.md)。

## 前置条件

- **PostgreSQL 元数据库**：PG 中保存 catalog；
- **对象存储**：本地路径或 S3/MinIO（见文末）；
- **Python SDK**：`pip install lakesoul`，或本地 `uv run maturin develop`；另需 `pyarrow`；
- **主键**：表必须有主键，索引 key 是主键列的 Arrow-Row 编码。

```bash
export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified'
export LAKESOUL_PG_USERNAME='lakesoul_test'
export LAKESOUL_PG_PASSWORD='lakesoul_test'
```

本机可用 `./script/meta_init_for_local_test.sh -j 1` 初始化测试库（用户/密码/库名均为 `lakesoul_test`）。

## 1. 建表并声明向量列

向量列必须是 `Float32` 定长列表，`dim` 与列长度一致。`vector_index=` 会写入表属性 `vector_index_columns`；声明向量索引后后台维护默认自动开启，写路径只提交湖仓原生数据，并把索引标为不可用直到发布源覆盖证明。`index_maintenance=off` 是唯一的表级关闭开关。

```python
import numpy as np
import pyarrow as pa
from lakesoul import LakeSoulCatalog

catalog = LakeSoulCatalog.from_env(namespace="default")

schema = pa.schema([
    pa.field("id", pa.int64(), nullable=False),
    pa.field("title", pa.string(), nullable=False),
    pa.field("embedding", pa.list_(pa.field("item", pa.float32()), 8), nullable=False),
])

table = catalog.create_table(
    "docs",
    path="file:///tmp/lakesoul_docs_quickstart",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=2,          # 小示例 2；大表常用 4–16
    vector_index=[{
        "column": "embedding",
        "dim": 8,
        "nlist": 2,             # 示例很小；生产按 rows 调大（如 256/1024）
        "sample_per_centroid": 64,  # 可选；默认 64，高维/召回优先可调 128/256
        "total_bits": 7,
        "metric": "L2",         # L2 或 IP
        "shard_max_delta_ratio": 0.1,  # shard 级比例重训阈值
    }],
)
```

索引按 `(分区, hash bucket)` 分片；每个 hash bucket 一个 shard，可并行构建和探测。参数与容量规划见[配置](configuration.md)。

## 2. 写入与 upsert

```python
rows = pa.table({
    "id": pa.array([1, 2, 3, 4], type=pa.int64()),
    "title": pa.array(["cat", "kitten", "airplane", "car"]),
    "embedding": pa.FixedSizeListArray.from_arrays(
        pa.array(np.array([
            [1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            [0.9, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            [0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            [0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0],
        ], dtype=np.float32).reshape(-1), type=pa.float32()),
        8,
    ),
})
table.write_arrow(rows)   # 只提交数据，通常几十毫秒返回
```

**deferred 语义**：

- 写入成功 = 数据已提交；此时索引可能还没覆盖新文件，查询会对未覆盖文件做 exact scan，结果正确但更慢；
- upsert（重复主键）在原生数据层按 merge-on-read 追加新版本、过滤旧副本；向量侧追加 delta segment 并记录 mutation；
- 对同一个主键重复写即可：

```python
upsert = pa.table({
    "id": pa.array([2, 5], type=pa.int64()),
    "title": pa.array(["kitten-2", "new-doc"]),
    "embedding": pa.FixedSizeListArray.from_arrays(
        pa.array(np.array([[0.8, 0.2, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
                           [0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0]],
                          dtype=np.float32).reshape(-1), type=pa.float32()), 8),
})
table.write_arrow(upsert)
```

> 不要为了“建索引”重复写同一批数据；写一次，然后用下面的维护入口发布索引。

## 3. 建索引

### 3.1 推荐：统一维护 worker（默认自动路径）

```bash
# 对象存储选项文件（本地路径可省略该参数）
cat > /tmp/lakesoul-object-store.json <<'JSON'
{"fs.s3a.bucket":"your-bucket","fs.s3a.endpoint":"http://127.0.0.1:9000",
 "fs.s3a.access.key":"minioadmin","fs.s3a.secret.key":"minioadmin",
 "fs.s3a.path.style.access":"true"}
JSON

# 常驻统一 worker（内置 maintenance 预设：补建、有界合并、重训、自动 GC、延迟文本补建）
lakesoul index_maintenance \
  --object-store-options /tmp/lakesoul-object-store.json

# 或对单表做一轮有界处理后退出（适合脚本/测试）
lakesoul index_maintenance --table-id <table-uuid> --once \
  --object-store-options /tmp/lakesoul-object-store.json
```

worker 会对新文件做 catch-up、有界 encoded-run 同代合并，并在 `变更行数/存活行数 > shard_max_delta_ratio` 时做整 shard 重训，同时自动回收退役向量对象；发布成功后写入 `index_source_snapshot`（source proof），单条查询才能安全走证明门控的 index-only 快路径。CDC 表同样自动维护，证明带 `cdc_visibility_complete`。

> **RBAC 部署**：worker 必须以元数据表 owner 或 `BYPASSRLS` 服务角色连接（例如持有 `base_super_admin_role` 的角色）；租户可以查询索引，但不能发布向量元数据。同一个统一 worker 也执行自动文本补建，而 `public.text_maintenance_queue` 仅限 owner，因此文本补建必须以元数据表 owner（或等价 owner 角色）运行；`BYPASSRLS` 服务角色不能消费该队列。见[工作空间与 RBAC](../../operations/workspace-and-rbac.md#索引元数据与向量维护)。

### 3.2 一次性显式构建/重建（测试/离线）

```python
# 已有数据补建/增量构建；同时刷新未变化 shard 的 proof
table.build_vector_index()

# 全量重建：重新训练质心、发布新 generation、写 source proof
table.rebuild_vector_index()

# 只重建指定向量列
table.rebuild_vector_index(column="embedding")
```

SQL 用户也可以用 `CREATE INDEX ... USING hnsw (embedding)` 构建、`REINDEX TABLE ...` 重建；详见 [API 参考](api.md)。

**说明**：`table.build_vector_index()`、`table.rebuild_vector_index()` 以及指定分区的 rebuild 都会发布源覆盖证明；增量构建会为分区快照已推进但文件未变的 shard 刷新证明。全表 rebuild 会重训并推进 epoch，增量/分区构建复用当前 epoch。只有不携带元数据的底层 shard builder 直接调用仍是 coverage-only。显式构建用于立即生效或一次性运维，worker 会在后台维护同一批表。

> `rebuild_vector_index()` 遵循同样的权限规则：RBAC 部署中需以元数据表 owner 或 `BYPASSRLS` 服务角色执行，或交给 worker 发布。

### 3.3 确认索引已生效

```python
print(table.properties.get("vector_index_available"))  # 应为 "true"
ql = table.search([1.0,0,0,0,0,0,0,0], top_k=3)
print(ql)
```

SQL 侧可用 `EXPLAIN` 确认下推：

```python
sql = """
SELECT id FROM "lakesoul"."default"."docs"
ORDER BY array_distance(embedding, ARRAY[1,0,0,0,0,0,0,0])
LIMIT 3
"""
print(session.explain(sql))
```

出现 `LakeSoulVectorSearchExec` 表示 top-k 已下推。若只有 `TableScan + Sort`，检查 source proof、索引可用性、metric 是否匹配。

## 4. 查询

`catalog.session(...)` 复用同一个 DataFusion 会话，元数据、索引和 block 缓存跨查询保持温热。

- `rerank="index"`（默认）：按量化距离排序，不读向量列，更快；
- `rerank="exact"`：索引召回候选后回表精确重排，recall 更高、成本更大。

```python
session = catalog.session(vector_search={"nprobe": 2, "exact_overfetch": 2})
q = [1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]

approx = table.search(q, top_k=3, session=session)                # index-only
exact = table.search(q, top_k=3, rerank="exact", session=session)  # 精确重排
print(exact.to_pydict())

# native batch：多个 query 共享一次 snapshot/索引解析
batch = table.search_batch([q, [0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]],
                           top_k=3, session=session)
print(batch.ids)
print(batch.to_arrow())  # (query_id, rank, id[, distance])
```

补充：

- 单条 `table.search` 在“只查 `id` 列、无 filter/无 pinned snapshot”时会自动走 native N=1 快路径；带 filter、payload 列、snapshot/tag/as_of 时自动回退 SQL 路径，语义不变；
- `nprobe` 是 recall/延迟主旋钮；GloVe/Deep 这类 nlist 大的数据集不要直接照搬小数据集的 nprobe（见[性能基准](benchmarks.md)）；
- 结果顺序：L2 距离升序、内积降序；`top_k` 是跨 bucket 合并后的全局 top-k；
- `with_distance=True` 会返回 `__lakesoul_vector_distance` 列。

## 5. SQL 与 pgwire 形式

`table.search` 等价于 `ORDER BY array_distance(...) LIMIT k`；可直接写 SQL 或走 PostgreSQL 兼容服务：

```python
session.sql("SET lakesoul_vector_search.nprobe = 2")
session.sql("SET lakesoul_vector_search.rerank = 'exact'")

sql = """
SELECT id, title,
       array_distance(embedding, ARRAY[1,0,0,0,0,0,0,0]) AS distance
FROM "lakesoul"."default"."docs"
ORDER BY array_distance(embedding, ARRAY[1,0,0,0,0,0,0,0])
LIMIT 3
"""
print(session.sql(sql).to_pydict())
```

pgwire（`postgres-lakesoul`，默认只读）支持 pgvector 语法：

```python
import psycopg
from pgvector.psycopg import register_vector

conn = psycopg.connect("host=127.0.0.1 port=6543 user=lakesoul_test dbname=default")
register_vector(conn)
conn.execute("SET ivfflat.probes = 2")
rows = conn.execute(
    "SELECT id FROM docs ORDER BY embedding <-> '[1,0,0,0,0,0,0,0]' LIMIT 3"
).fetchall()
```

写入仍由 Python/SQL/Spark/Flink 完成；pgwire 的完整语义见 [API 参考](api.md#3-pgwire-兼容)。

## 6. Upsert、Compaction 与 GC

### 6.1 同代合并

worker 收到 delta 后，在同一 generation 内合并“被触达的 cluster”。内置维护预设执行**有界 encoded-run 合并**：在每 claim 预算内把一个 cluster 的 delta run 替换成同 codebook 的一个段（详见[维护页](upsert-compaction.md) 4.5）——每批一次同 cut 原子发布、每 claim 最多 8 个 shard / 4 个 run / 20 s、恢复游标保存在 claim receipt 中、物理发布后把数据 catch-up 顺延到下一个 pass。把 cluster 的 base 与新向量折叠成新 v0 base segment 的局部折叠只在 `shard_max_delta_ratio=0` 关闭 shard 级策略时作为回退路径。未变化的 cluster 仍指向原 segment；成本与变更量相关，而不是整表重写。

占用水位只在超过目标时准入（`target_segments=8`、`target_bytes=8 MiB`、`target_mutation_records=16`）；内置维护预设为每个 cluster 保留 2 段并作为合并后的段数下限。由此把 segK 压回常数级（1000 轮长稳实测恒为 1）；`LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS`（默认 2，0 关闭）只约束 **Python 增量构建路径**的段数，不是查询侧限制。

### 6.2 generation 重训

局部折叠会清掉 delta 漂移信号，因此 worker 还用 durable mutation 链计算 `变更行数/存活行数`；超过 `shard_max_delta_ratio`（默认 0.1）时做整 shard 重训（新 generation、原子切换、清空 mutation 链）。1000 轮 SIFT 实测约每 21 轮一次、共 46 次。

合并由对账在新数据版本出现后自动入队，统一 worker 没有单独的“触发合并”命令。

### 6.3 GC

索引对象是 MVCC 风格不可变对象；旧 generation/旧 pack 由统一 worker 的自动 GC 在 registry 宽限期结束且没有 live 读/提交租约保护后回收。GC 只删除 registry 准入的退役向量段对象，不删除湖仓原生数据或 MOR/CDC 文件；drop 清理仍可用 `gc_dropped_vector_index_objects()`。详见[维护页](upsert-compaction.md) 7。

上述 1000 轮长跑当时使用的是旧的直接 GC，每 3 分钟一次，回收 26,334 objects / 30.7 GB，桶稳定在 240–880 MB（最终 rebuild + GC 后 568 MB / 135 packs）；现在由统一 worker 自动回收同样的旧 generation 对象。

## 7. 最小可用清单

1. 表必须有主键（`Int64`/`UInt64`），向量列是 `Float32` 定长列表且 `dim` 一致；
2. 写入只提交数据；索引由 worker/显式 rebuild 发布；
3. Python 显式向量构建会直接发布证明；需要重训时优先全表 `table.rebuild_vector_index()`，只有通过底层 writer-only 路径构建的索引才需要再跑 worker `--once`；
4. 需要长跑 upsert 时保持 maintenance worker 运行，并设置合适的 `shard_max_delta_ratio`；
5. 关注 segK、GC 回收与桶体积；自动 GC 在换代前无法回收同代替换对象，历史预算也会让长跑 defer，需保持统一 worker 常驻并定期重训/rebuild；
6. SQL 排序方向匹配 metric：L2 升序、IP 降序；需要更高召回用 `rerank="exact"`；
7. RBAC 部署中，显式向量 build 要以元数据表 owner 或 `BYPASSRLS` 服务角色运行；租户可查询但不能发布向量元数据。自动文本补建必须以元数据 owner 运行，因为文本队列仅限 owner。

## 8. 删除与重建

```python
table.rebuild_vector_index()                    # 质量修复：重训质心、新 generation
table.drop_vector_index(column="embedding")     # 删除索引，不删除数据
table.recreate_vector_index(column="embedding", dim=8, nlist=2)
```

索引是派生数据：删除索引不影响数据文件、分区、schema、commit 和快照，查询回退普通扫描（结果仍正确，只是变慢）。删除的 tombstone/租约/异步清理语义见 [API 参考](api.md#14-删除索引与-gc)。

## 9. 使用 S3 / MinIO

本地路径无需额外配置；S3/MinIO 传入对象存储选项，`path` 用 `s3://`：

```python
OPTIONS = {
    "fs.s3a.bucket": "your-bucket",
    "fs.s3a.endpoint": "http://127.0.0.1:9000",
    "fs.s3a.access.key": "minioadmin",
    "fs.s3a.secret.key": "minioadmin",
    "fs.s3a.path.style.access": "true",
}
catalog = LakeSoulCatalog.from_env(namespace="default", object_store_options=OPTIONS)
# catalog.create_table("docs", path="s3://your-bucket/docs", ...)
```

索引与数据写同一个桶、同一套凭据；reader/builder 必须能访问同一位置。

## 10. 下一步

- [API 参考](api.md)：Python/SQL/pgwire/Rust 完整接口、删除/GC/读租约语义；
- [配置](configuration.md)：nlist/bits/sample_per_centroid、L1/L2 缓存、worker 参数；
- [架构与缓存](architecture.md)、[缓存设计](cache-design.md)：索引如何工作、两级缓存如何调优；
- [Upsert 与 Compaction](upsert-compaction.md)：同代合并（局部折叠 / 有界 encoded-run 替换）、generation 重训、GC 细节；
- [性能基准](benchmarks.md)：四数据集 p50/p90/p99/QPS 与 nprobe 取舍。
