---
sidebar_position: 7
---

# 向量检索

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

LakeSoul Python SDK 在表上声明和维护 **IVF + RaBitQ** 向量索引：索引与表数据存放在同一对象存储上（`_vector_index/`），随写入增量维护，检索走 Lakesoul 的 DataFusion 查询引擎，并与分区裁剪、merge-on-read、CDC 删除墓碑共享同一份快照。

完整文档：

- [向量检索快速开始](../engine/vector-search/quickstart.md)：建表 → 写入 → Python / SQL / pgwire 查询；
- [API 参考](../engine/vector-search/api.md)：`table.search` / `search_batch`、构建、删除、GC 与读租约语义；
- [配置](../engine/vector-search/configuration.md)：索引参数与 L1/L2 缓存；
- [性能基准](../engine/vector-search/benchmarks.md)：index-only / exact、单查 / batch 实测。

## 示例：建表、写入、检索

```python
import pyarrow as pa
from lakesoul import LakeSoulCatalog

catalog = LakeSoulCatalog.from_env(namespace="default")

# 1. 建表时声明向量列（Float32 定长列表，dim 必须与列长度一致）
schema = pa.schema([
    pa.field("id", pa.int64(), nullable=False),
    pa.field("title", pa.string()),
    pa.field("embedding", pa.list_(pa.field("item", pa.float32()), 768), nullable=False),
])
table = catalog.create_table(
    "documents",
    path="s3://my-bucket/warehouse/documents",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=4,
    vector_index=[{
        "column": "embedding",
        "dim": 768,
        "nlist": 256,
        "sample_per_centroid": 64,  # 可选；默认 64，高维/召回优先可调 128/256
        "total_bits": 7,
        "metric": "L2",
    }],
)

# 2. 写入：只提交数据；索引由维护 worker 或显式 build 异步发布
table.write_arrow(batch)

# 3. 检索：默认 index-only（不读向量列，更快）；rerank="exact" 做精确重排
session = catalog.session(vector_search={"nprobe": 64})
approx = table.search(query, top_k=10, session=session)
exact = table.search(query, top_k=10, rerank="exact", session=session)

# 4. 批量检索
batch = table.search_batch([query1, query2], top_k=10, session=session)
print(batch.ids)
```

## 常用维护接口

```python
table.build_vector_index()                     # 历史数据补建 / 增量构建
table.rebuild_vector_index()                   # 全量重建（重训质心、新 generation）
table.drop_vector_index(column="embedding")    # 删除索引，不删除数据
table.recreate_vector_index(column="embedding", dim=768)  # 重新声明 + 重建
table.gc_dropped_vector_index_objects()        # 清理已 drop 索引的对象（幂等）
```

后台维护默认自动开启：写路径只提交湖仓原生数据，索引由 `lakesoul index_maintenance` worker 异步发布（source proof 就绪前查询回退 exact scan）。显式 `build_vector_index()` / `rebuild_vector_index()`（含指定分区）同样会发布 source proof，构建完成后即可走已验证的 index-only 路径；全表 rebuild 会重训并推进 epoch。RBAC 部署中，显式向量 rebuild 可用元数据表 owner 或 `BYPASSRLS` 服务角色连接；同一个统一 worker 也执行自动文本补建，而 `public.text_maintenance_queue` 仅限 owner，因此文本补建必须以元数据表 owner 运行。见[工作空间与 RBAC](../operations/workspace-and-rbac.md#索引元数据与向量维护)。

索引构建参数（`nlist` / `sample_per_centroid` / `total_bits` / `metric` / `rebuild_mode` / `max_delta_ratio` 等）的默认值、缓存与调优见[配置](../engine/vector-search/configuration.md)；其中 `sample_per_centroid` 默认 64，表示每个 IVF centroid 的训练向量数，高维或召回敏感 shard 可调到 128/256，shard 内全部向量仍会被索引；建表、写入、scan 等通用 API 见[核心 API](./core-api.md)。
