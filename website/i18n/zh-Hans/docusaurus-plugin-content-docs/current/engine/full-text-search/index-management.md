---
sidebar_position: 7
sidebar_label: 索引管理
---

# 文本索引管理

<!--
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
-->

文本索引通过 Python SDK 声明和构建。索引存放在表路径下，写入只提交数据，由统一维护 worker（或显式构建）异步维护。

## 声明索引

```python
catalog.create_table(
    name="documents",
    path="s3://my-bucket/warehouse/documents",
    schema=documents_schema,
    primary_keys=["id"],
    text_index=[{
        "column": "body",
        "tokenizer": "jieba",
        "with_positions": True,
    }],
)
```

| 键 | 默认值 | 含义 |
| --- | --- | --- |
| `column` | 必填 | `Utf8` / `Utf8View` 列 |
| `tokenizer` | `jieba` | `jieba`、`default`、`en_stem`、`whitespace`、`raw` |
| `with_positions` | `True` | 存储位置，用于短语查询 |
| `stored` | `False` | 在索引里存原文 |
| `rebuild_mode` | `auto` | `auto` 或 `none` |
| `max_delta_ratio` | `1.0` | 触发 compaction 的 delta/base 比例 |

表需要 `Int64` 或 `UInt64` 主键。配置存在表属性上；写入只提交数据，由统一的 `lakesoul index_maintenance` worker（或显式构建）在之后更新索引。

## 构建或重建

```python
from lakesoul.text_index import build_table_text_index

build_table_text_index(
    table_name="documents",
    namespace="default",
    text_column="body",
    tokenizer="jieba",
)
```

按分区：

```python
from lakesoul.text_index import build_partition_text_index

build_partition_text_index(
    table_name="documents",
    namespace="default",
    partition_desc="range=2026-01-01",
    text_column="body",
    tokenizer="jieba",
)
```

`rebuild=True` 会从活跃数据文件重建每个 shard。模块级入口的 `store_config` 接受对象存储凭证；省略时默认按本地存储处理，对象存储表请显式传入，或使用自动读取表的对象存储配置的 `table.build_text_index()`。

## Shard 与维护

- 索引按（分区，哈希 bucket）shard 构建。每个 split 是一个不可变的 `.split` bundle；新行作为 delta split 追加，已有 split 不会被原地修改。
- 查询读取当前 catalog commit 对应的全部 split，按主键合并候选，并用当前行文本做精确校验。`SplitCache` 会把 split 下载并解包到本地缓存；进程内缓存复用 prepared reader snapshot 和主键 fast-field 列，不按命中逐条重开列。
- CDC 表每次维护追平都会从全部活动文件重建受影响 shard：构建器在 merge-on-read 后过滤 delete 墓碑，并写出覆盖完整活动快照的单个 split（`cdc_visibility_complete = true` 并记录构建时的 `cdc_change_column`），作为 index-only 快路径的精确覆盖证明。自动维护只重建被写入触达的 `(partition, bucket)` shard，但每个被选 shard 仍会读取其全部活动文件；显式重建覆盖所有 shard。全删除/零文档的 CDC 重建会发布覆盖空 split，使 deferred 维护不再重复重建该 shard，并让快路径返回空结果。CDC 表不使用增量 delta split；旧 CDC 索引或用其他 change column 构建的 split 在重建前保持精确校验路径。
- CDC 维护按已配置文本列与受影响的 partition 隔离失败：会继续尝试剩余工作，最后抛出一次聚合错误。失败 shard 保留之前的 split，并回退精确校验。
- 新写入提交新的索引 commit 后，查询会切换到新 commit 的 split 集合；旧 commit 的在途查询继续持有自己的 snapshot。进程重启后的第一次打开需要支付下载/解包和准备 reader 的一次性成本。
- 构建器从 shard 的 merge-on-read 行流读取并流式写入 Tantivy。输入主键严格递增且唯一时跳过逐文档 `delete_term`；顺序不满足或出现重复主键时会回退到通用 upsert 路径，重复主键在该批输入中仍以最后一条为准。
- 同一主键的旧版本可能暂时留在旧 delta split 中；查询期的精确校验负责过滤这些陈旧候选。它们仍会占用候选预算，所以大量更新后应适时 compact。
- delta/base 比例超过 `max_delta_ratio` 时，`auto` 模式会从该 shard 的全部活跃数据文件重建。旧 generation 的 split 在 GC 宽限期（默认受 reader lease 保护）结束后才会被删除。设置 `rebuild_mode="none"` 可关闭自动 compaction，改由你手动运行。
- 索引 bundle 是自包含的 `LSTX v1` 对象，只依赖通用 `object_store` 接口；上传按文件流式计算 CRC 并分块写入，不需要在内存中保存完整 bundle。它不依赖底层表使用 Parquet 还是 Vortex，也不依赖某个特定对象存储实现。

## 下一步

- [快速开始](quickstart.md)
- [API 参考](api.md)
- [配置](configuration.md)
- [架构与缓存](architecture.md)
- [文本 SQL 参考](sql-reference.md)
- [Benchmark](benchmarks.md)
