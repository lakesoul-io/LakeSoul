---
sidebar_position: 9
sidebar_label: 缓存设计
---

# 缓存设计（L1 / L2 / L3）

本文详细说明 LakeSoul 向量检索的三级缓存：进程内存 L1、本地 SSD 索引段缓存 L2、对象存储 L3；包括容量控制、淘汰与映射策略、缓存键与失效、进程边界、诊断指标和容量规划。构建见 [IVF-RaBitQ 构建优化](ivf-rabitq-build.md)，查询见[查询优化](query-optimization.md)。

## 1. 分层总览

```text
L1  进程内存
    ├── cluster cache：已探测/加载的簇 core（含 ex 指针）
    ├── query snapshot cache：解析后的 shard/segment/可用性快照
    └── decoded blocks：精确重查时按块解码的向量
L2  本地 SSD
    └── index segment cache：不可变 segment 文件的整文件缓存（core + ex）
L3  对象存储
    └── 数据文件 + _vector_index/...（唯一事实源）
```

原则：**对象存储始终是权威**；L1/L2 只影响延迟，不影响正确性。任何缓存未命中都可以回源重建；任何缓存失效都不会造成错误结果。

## 2. L1：进程内存

### 2.1 cluster cache

- 按“簇”缓存查询需要的 core 数据（centroid、ids、binary codes、batch 参数等），ex 字节不常驻；
- 多 segment 簇（base + delta/局部重写段）在查询时合并；合并后的 resident 布局会缓存，但正确性不依赖缓存；
- 容量由 `LAKESOUL_VECTOR_MEMORY_BYTES`（进程级）约束；查询还会受单独的 query memory budget 限制，超出时给出可操作错误而不是静默换页/交换；
- 淘汰按字节/访问顺序进行；淘汰只影响后续命中率。

### 2.2 query snapshot cache

- 缓存“某个数据/索引版本下的 shard 解析结果 + 可用性/source proof 校验”；
- 以表 + head token 为键；head 变化（新数据 commit 或新 index commit）自动失效；
- 同一版本的连续/批量查询只准备一次 snapshot，显著降低元数据解析和租约获取开销；
- 批量入口 `search_batch` 在窗口内复用该 snapshot；跨表/跨版本不会混用。

### 2.3 decoded blocks

- exact rerank / 精确重查按需读取向量列，按块解码并缓存；
- 缓存键包含数据文件分配身份与块位置，避免不同 bucket/endpoint 的同路径对象互相污染；
- 未命中时回源对象存储；命中后减少重复随机读。

## 3. L2：索引段缓存（本地 SSD）

### 3.1 缓存什么

- **整文件粒度**：每个 immutable segment / mutation sidecar 是一个缓存文件，不做 4 MiB 数据页粒度缓存；
- 缓存目录默认 `<LAKESOUL_CACHE_PATH>/index-cache`，可用 `LAKESOUL_INDEX_SSD_DIR` 指定；
- 构建器会把新段写入该缓存并预热；查询命中时直接用本地文件，未命中回源对象存储并尝试填充。

### 3.2 容量与淘汰

- 字节预算 `LAKESOUL_INDEX_SSD_BYTES`：默认 **1 GiB**（向量缓存开启时）；`0` 关闭 L2；
- 淘汰按 2Q/LRU 策略（首次访问只读不填，第二次访问才入缓存）减少一次性扫描污染；
- 写入通过临时文件 + `fsync` + 原子 `rename`，避免读到半截文件；淘汰只 unlink 文件；
- 重启后目录被懒扫描接管，超出预算的旧文件按修改时间修剪；**跨进程不共享容量**，每个进程独立计算；
- 建议预算 ≥ 索引热集（例如 GIST 883 MB、Deep 1.5 GB 量级的数据集需要相应预算；预算不足会退化为 resident 解码，QPS 下降）。

### 3.3 从文件到查询：core 常驻 + ex 按需

v2 segment 把 core 与 ex 分区：

- 缓存命中时只把 **core** 解码进 L1，ex 字节通过段文件偏移**零拷贝切片**读取候选；
- 多段簇或缓存未命中时回退为 resident 解码，保证正确性；
- 校验候选 ex span 时若发现文件/偏移不匹配（例如缓存被替换），会自动回退重读，避免错误召回。

### 3.4 映射层：mmap 有界化 + 小段 heap-read（重要修复）

早期实现为每个 L2 段文件保留一个 `mmap`，且全局映射表**无上限、永不淘汰**：

- 1 GiB 字节缓存可容纳大量 ~15 KB 的小 IVF 段 → 数万个映射；
- 常见系统 `vm.max_map_count=65530`；映射耗尽后，任何需要新映射的分配（包括无关的 Rust/NumPy 大分配）都会 ENOMEM；
- 长跑/大索引会因此出现“内存充足但分配失败”的假 OOM。

现已修复为两层：

1. **小段读入内存**：`SegmentBytes::{Owned, Mapped}`。≤ `LAKESOUL_SEGMENT_HEAP_READ_MAX_BYTES`（默认 1 MiB，0 关闭）的段文件直接 `read` 进进程内存，不产生 mmap；只有大段走 mmap；
2. **映射有界 LRU**：保留的 mmap 数量由 `LAKESOUL_SEGMENT_MAPPING_LIMIT`（默认 4096，范围 64–16384）限制，淘汰只丢弃缓存快路径，不失效查询仍持有的 Arc。

实测：修复前同阶段 maps 可达 2.6 万–6.3 万；修复后 1000 轮长稳 maps 峰值 **1,349**。诊断可用 `segment_mapping_stats()`（cached/limit）及进程 `/proc/<pid>/maps`。

### 3.5 缓存键与一致性

- 缓存键包含对象存储**分配身份**（bucket/endpoint/allocation token）+ 相对路径，避免不同桶/端点同路径互相污染；
- 段文件不可变：文件名/内容变化即换键；外部删除缓存文件不会破坏读路径（缺文件自动回源）；
- 缓存不缓存“可变状态”：source proof/epoch/可用性在 snapshot 层校验，L2 只缓存不可变段数据。

## 4. L3：对象存储

- 数据文件与 `_vector_index/` 是唯一事实源；
- 查询回源是冷启动/缓存未命中时的正常路径；对象存储抖动会放大 p99；
- 向量侧不使用共享 DiskCache 的数据页缓存语义：L2 是独立的 index segment cache；exact 候选向量按块解码并进入 decoded blocks 缓存（属于 L1 层）。

## 5. 进程边界与并发

- 所有缓存都是**进程内**的；不同进程（查询进程、维护 worker、基准进程）各自独立预算，不共享；
- 本地 SSD 目录可以被多个进程使用，但容量/淘汰按进程计算，可能出现重复缓存；建议每进程独立目录或接受重复；
- 重启后 L1 清空、L2 懒接管已有文件；冷启动第一波查询会回源，预热可显著降低 p50；
- 同一进程内重建缓存实例可复用已有 L2 文件；跨进程不保证复用。

## 6. 容量规划建议

| 场景 | L1 | L2 | 说明 |
|---|---|---|---|
| 100k SIFT（~30 MB 编码） | 512 MiB–2 GiB | 1 GiB | 默认即可，命中率高 |
| 1M SIFT（~300 MB 量级） | 2–4 GiB | ≥ 1 GiB 或索引大小 | 取决于查询并发与热集 |
| GIST/Deep 大 dim | 4 GiB+ | ≥ 索引热集（数百 MB–1.5 GB） | 预算不足 QPS 明显下降 |
| 多进程混部 | 各自限制 | 各自目录/共享目录 | 注意总量不要超过物理内存/SSD |

经验：**L2 预算至少覆盖热 shard 的索引文件**；L1 要留出 query budget 与构建/维护 worker 的内存；内存紧张时优先保 L2，因为 core 常驻 + ex 零拷贝的收益最大。

## 7. 诊断指标与环境变量

| 环境变量 | 默认 | 作用 |
|---|---|---|
| `LAKESOUL_VECTOR_CACHE` | 开 | 向量缓存总开关（依据部署） |
| `LAKESOUL_VECTOR_MEMORY_BYTES` | 依部署 | L1 进程内存预算 |
| `LAKESOUL_INDEX_SSD_BYTES` | 1 GiB | L2 字节预算；0 关闭 |
| `LAKESOUL_INDEX_SSD_DIR` | `<LAKESOUL_CACHE_PATH>/index-cache` | L2 目录 |
| `LAKESOUL_SEGMENT_MAPPING_LIMIT` | 4096 | 保留的段 mmap 数量上限（64–16384） |
| `LAKESOUL_SEGMENT_HEAP_READ_MAX_BYTES` | 1 MiB | 小段 heap-read 阈值；0 关闭 |
| `LAKESOUL_VECTOR_*_TIMING`、`VECTOR_READ_PHASE` | 关 | 查询/读阶段耗时诊断 |
| `VECTOR_CONSOLIDATION_PREP/MERGE` | 关 | 维护阶段诊断 |

- L2 命中/未命中/淘汰计数通过既有 index cache 指标（`lakesoul_index_cache_*`）观测；
- 映射缓存可用 `segment_mapping_stats()` / `/proc/<pid>/maps` 观察；
- 排查 p50 升高：先看 L2 命中率与映射数是否异常，再看 snapshot 是否复用、是否有重复探测（见查询优化）。

## 8. 常见问题

- **“内存够却 OOM”**：检查 mmap 数是否接近 `vm.max_map_count`；升级到含 heap-read/有界 LRU 的版本，或临时调小 `LAKESOUL_INDEX_SSD_BYTES`；
- **重启后 p50 变差**：L2 目录未被复用/懒接管，属预期；预热或保留缓存目录；
- **多进程互相挤占**：缓存容量按进程计，不是全局配额；给每进程独立预算/目录；
- **L2 关了会怎样**：结果仍正确，但每次查询回源/ resident 解码，吞吐下降；
- **缓存会掩盖数据更新吗**：不会。缓存只保存不可变段数据；数据/索引版本由 snapshot/source proof 校验，head 变化即失效。
