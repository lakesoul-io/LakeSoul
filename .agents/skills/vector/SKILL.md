---
name: lakesoul-vector
description: LakeSoul 向量索引模块 —— IVF+RaBitQ 索引构建、增量插入、ANN 检索。涉及 lakesoul-vector, lakesoul-io, python 三层。当用户询问向量索引、相似度检索、IVF、RaBitQ 相关问题时使用。
trigger: /lakesoul-vector
---

# /lakesoul-vector

LakeSoul 向量索引模块，基于建索引和量化实现基于 rabitq-rs (https://github.com/lqhl/rabitq-rs) 的 IVF+RaBitQ 核心实现。LakeSoul 基于此进一步实现了低内存消耗的并发索引构建、增量插入、对象存储读写的支持。

## 代码架构

```
┌────────────────────────────────────────────────────────┐
│ lakesoul-vector (纯 rabitq 核心 + 配置)                 │
│   不依赖 lakesoul-io                                   │
│                                                        │
│   src/rabitq/           vendored IVF+RaBitQ 核心       │
│     mod.rs              Metric, RabitqError 枚举       │
│     ivf/mod.rs          IvfRabitqIndex (search, insert)│
│     ivf/builder.rs      IvfRabitqBuilder (双遍流式构建) │
│     ivf/cluster.rs      ClusterData (FastScan 布局)    │
│     ivf/lut.rs          FastScan LUT                   │
│     segment.rs          IndexStore (segment 文件读写)   │
│     quantizer.rs        RaBitQ 量化算法                │
│     rotation.rs         FHT 随机旋转                   │
│     simd.rs             AVX2 FastScan 批量距离计算     │
│     kmeans.rs           K-Means 聚类 (faer GEMM)      │
│   src/config.rs         VectorIndexConfig              │
└────────────────────────────────────────────────────────┘
                         ↑
┌────────────────────────────────────────────────────────┐
│ lakesoul-io (构建器 + 检索 + Reader 集成)              │
│   依赖 lakesoul-vector                                 │
│                                                        │
│   src/vector/builder.rs    VectorShardIndexBuilder     │
│                            按分片构建索引               │
│   src/vector/reader.rs     extract_vector_batch        │
│                            从 RecordBatch 提取向量      │
│   src/vector/search.rs     检索: 加载索引 → search     │
│   src/reader.rs            LakeSoulReader::start()     │
│                            → inject_index_search_filters│
│                            → 候选主键交给 PK locator   │
│   src/config/options.rs    向量检索配置项               │
└────────────────────────────────────────────────────────┘
                         ↑
┌────────────────────────────────────────────────────────┐
│ lakesoul-python (PyO3 绑定 + Python 编排)              │
│                                                        │
│   src/vector.rs           build_shard_vector_index()   │
│   src/reader.rs           _sync_reader(options=...)    │
│                                                       │
│   src/lakesoul/                                        │
│     vector_index.py       Python 编排层                │
│       build_partition_vector_index()                   │
│       build_table_vector_index()                       │
│                                                        │
│   tests/vector/                                        │
│     test_e2e_glove.py     E2E: 建索引+检索 测试        │
└────────────────────────────────────────────────────────┘
```

## 核心数据流

### 索引构建

```
数据写入 (不变)
  → parquet 文件写完后 commit 到 PG

Compaction 任务 (后台)
  → 按分片 (partition_desc + hash_bucket_id) 并行:
  → VectorShardIndexBuilder::build()
     ├─ Fresh: IvfRabitqBuilder::new() + 双遍流式
     │   Pass 1: 读 parquet → 水库抽样
     │   Pass 2: builder.build(make_stream) → K-Means + 量化
     │   → 返回 header + segments, 由调用方 commit 到 catalog
     └─ with_base(): IvfRabitqBuilder::load(istore, header, segments)
         → insert_batch → flush_with_mutations(istore) (delta segments)
```

### 检索

```
LakeSoulReader::start()
  ├─ get_filter_exprs() → 用户 filter
  ├─ inject_index_search_filters()
  │   ├─ 检查 options: vector_search_column, vector_search_query, ...
  │   ├─ 从 session RuntimeEnv 获取 ObjectStore
  │   ├─ search_request() 检索调用方已解析的索引 shard
  │   └─ 候选主键 → PK locator 直接定位行
  └─ build_physical_plan(filters, key_candidates) → 读数据

索引路径：
  有 catalog 元数据时用 canonical_index_prefix()
  → _vector_index/{column}/{partition_desc}/{bucket_id}/
  只有文件路径时用 derive_index_prefixes() 推导
```

## 对象存储持久化

```
{table_path}/_vector_index/{vec_col}/{partition_desc}/{bucket_id}/
├── cluster_{id}_{version}_{rand}.seg   # 不可变 segment (base 或 delta)
└── ...
```

- `IndexStore` (`src/rabitq/segment.rs`) 只读写 segment 文件；当前索引由哪些 segment 组成，记录在元数据 catalog (`lakesoul-metadata`) 中
- Delta segment 设计: 增量 flush 只写新向量，不读/改/删已有文件
- `src/vector_commit.rs` 在一个 catalog 事务中以 CAS 发布 segments 和 mutation head；基于过期快照的构建会被拒绝

## 依赖关系 (无循环)

```
lakesoul-vector (rabitq + config)
    ↑
lakesoul-io (builder + search + reader 集成)
    ↑
lakesoul-python (PyO3 绑定 + Python 编排)
```

- `lakesoul-vector` 不依赖 `lakesoul-io`；对 `lakesoul-metadata` 的依赖是可选的，仅用于 catalog 发布
- `lakesoul-io` 依赖 `lakesoul-vector`：单向
- `builder.rs` 在 `lakesoul-io` 中：需要 `LakeSoulReader` 读 parquet → 不能放 `lakesoul-vector`（否则循环依赖）

## 配置项

### 索引构建配置 (表属性 `vector_index_columns`, JSON)

```json
[{
  "column": "vec",
  "dim": 768,
  "nlist": 256,
  "total_bits": 7,
  "metric": "L2",
  "rotator_type": "FhtKac",
  "seed": 42,
  "use_faster_config": true
}]
```

`metric` 可选 `L2` / `IP`，`rotator_type` 可选 `FhtKac` / `Matrix`；`use_faster_config` 为快速量化，精度损失 <1%。

### 向量检索配置 (LakeSoulIOConfig options)

| Key | 说明 | 默认值 |
|-----|------|--------|
| `vector_search_column` | 向量列名 | 必填 |
| `vector_search_query` | 查询向量 (逗号分隔 f32) | 必填 |
| `vector_search_top_k` | 返回 Top-K | 10 |
| `vector_search_nprobe` | IVF 探测聚类数 | 64 |

## 测试

### 日常开发流程

| 变更类型 | 操作 | 说明 |
|----------|------|------|
| Rust 代码 | `cargo -q check -p <crate>` 验证编译 → `uv run --directory python maturin develop` → `uv run --directory python python tests/...` | `maturin develop` 重新编译并安装 Rust 扩展 |
| Python 代码 | 直接 `uv run --directory python python tests/...` | Python 源码即时生效，无需 build |
| 项目依赖变更 | `uv sync --directory python --python 3.11 --group dev` | 仅当 `pyproject.toml` 或 `uv.lock` 变化时需要 |

**关键**：不需要创建或重建 venv，不需要手动安装 wheel。

### 本地测试

```bash
# 准备测试数据（仅首次）
uv run --directory python python tests/vector/prepare_data.py

# 本地模式（无需 PG）
uv run --directory python python tests/vector/test_e2e_glove.py

# Catalog 模式（需要 PG）
# 前置: 用 `devenv up` 启动 PostgreSQL 和 RustFS
uv run --directory python python tests/vector/test_e2e_glove.py --use-catalog
```

### Rust 测试

```bash
# lakesoul-vector 单元测试
cargo -q test --profile test-fast -p lakesoul-vector

# lakesoul-io 集成测试
cargo -q test --profile test-fast -p lakesoul-io --test io_contracts vector_e2e_test -- --nocapture
```

### CI (GitHub Actions)

Python 与向量相关 CI 流程（PG 服务、Spark jar 构建、Python 依赖同步与 pytest）以 `.github/workflows/python-ci.yml` 为准。