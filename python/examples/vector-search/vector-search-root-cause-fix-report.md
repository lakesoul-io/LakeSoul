# LakeSoul 向量检索慢的根因修复与 NumPy 公平对比

> 范围：只针对向量检索路径。不新增用户参数，不改变湖仓数据格式、分区/commit、CDC/时间旅行。
> 机器：AMD Ryzen 7 5800H（AVX2-only）、6.8 GiB RAM + swap；MinIO 本地对象存储。

## 1. 修复的根因

| # | 根因 | 修复 |
|---|---|---|
| 1 | lazy open 每个 cluster 读一次 533B centroid（Deep 4×1024=4096 次 ranged GET） | 构建时写 `selector_v1.bin`（全部 centroid 一个对象），lazy open 一次 GET/shard；旧索引自动回退 |
| 2 | lazy probe 在 block-major scan loop 中逐 cluster 加载，256 次小 GET 串行化 | `prefetch_clusters` 在 scan 前并发加载选中 cluster；默认上限 512、并发 128；不改变 pruning/tie 结果 |
| 3 | eager 加载每个 cluster/segment 一次 `read_segment_full`，pack 内 segment 也逐段 GET | `read_segments_bulk`：每个 pack 只下载一次，按 `offset:len` 本地切片解码 |
| 4 | compaction 逐 segment 读取 | 同样使用 pack 批量读取 |
| 5 | 增量 upsert 的 `IvfRabitqBuilder::load` 每 cluster 读 centroid | 优先读 selector，缺失时回退 |
| 6 | 全量预热可能把重复查询刚用到的 cluster 挤出缓存 | 后台 warm 仅在 `raw_bytes*8 <= cluster_budget` 时调度；否则跳过 |

## 2. selector 直接验证（GloVe，强制 lazy，nprobe=64）

| 条件 | 冷查询 |
|---|---:|
| 有 selector | **1.67 s** |
| 删除 selector（旧路径） | **8.69 s** |

同一索引、同一查询、冷进程；selector 把 4096 次小 GET 变成 4 次 GET。

## 3. NumPy brute-force 对比

### GloVe-200（1,183,514 × 200）

NumPy：

- 冷读 946.8 MB：**1.77 s**
- 内存热查询 p50：**56.2 ms**（17.0 QPS）

ANN（selector + prefetch，nprobe=64，recall@10=0.925）：

| 场景 | 延迟 | QPS |
|---|---:|---:|
| 冷查询 | 1.06–1.22 s | — |
| 同一查询重复热 | **13.2 ms** | **68.7** |
| 随机新查询热（每次 probe 不同 cluster） | 255 ms | 3.6 |

结论：

- 同一查询热：ANN 比 NumPy 内存热查询快 **4.3×**；
- 冷查询：ANN 1.2 s vs NumPy 冷读 1.83 s，约 **1.5×**；
- 随机新查询：ANN 反而慢于 NumPy，因为每次 probe 64×4 个不同 cluster，需要从 MinIO 拉约 25 MB 小请求，L1 cluster 预算不足以容纳全部 1024×4 个 cluster。

### DeepImage-96（9,990,000 × 96）

NumPy：

- 冷读 3.84 GB：**8.84 s**
- 内存热查询 p50：**272 ms**（3.65 QPS）

ANN（selector + prefetch，nprobe=64，recall@10=0.965）：

| 场景 | 延迟 | QPS |
|---|---:|---:|
| 冷查询 | 3.0 s | — |
| 同一查询重复热 | **15.9 ms** | **61.0** |
| 随机新查询热 | 1155 ms | 0.94 |

结论：

- 同一查询热：ANN 比 NumPy 内存热查询快 **17×**；
- 冷查询：ANN 3.0 s vs NumPy 冷读 8.84 s，约 **2.9×**；
- 随机新查询仍慢：10M 索引 1.6 GB，512 MiB L1 无法容纳全部 cluster；每次新查询 probe 256 个 segment，对象存储小请求延迟占主导。

## 3.1 nprobe 与 exact 补充（GloVe，随机查询，系统状态偏慢的最后一轮）

| 配置 | 冷查询 | 热 p50 | 热 p90 | 热 QPS | recall@10 |
|---|---:|---:|---:|---:|---:|
| nprobe=64 | 2.11 s | 497.0 ms | 594.5 ms | 1.89 | 0.875 |
| nprobe=512 | 3.51 s | 732.9 ms | 1145.6 ms | 1.17 | 1.000 |
| exact rerank | — | 614.2 ms | 2045.4 ms | 0.90 | 1.000 |

说明：这一轮系统状态已明显变慢（同一 nprobe=64 随机查询此前约 255 ms），因此绝对值只用于同一轮内相对比较；nprobe 越大 recall 越高、延迟越高，exact 与 nprobe=512 的 recall 都是 1.000。读取字节没有独立 HTTP 计数：selector 约 4×1.05 MB=4.2 MB；nprobe=64 每次 probe 64×4 个 cluster，量级约 20–25 MB；这些是几何估算，不是实测网络字节。

## 4. 为什么没有 100–1000×

- GloVe 1M / Deep 10M 对 NumPy 内存矩阵乘来说仍然很小：56 ms / 272 ms；
- ANN 同查询热查询已到 **13–16 ms**，这是引擎调度/top-k/对象缓存下的实际水平；
- 100–1000×通常需要：
  - 更大规模（Cohere 10M×768 的 NumPy 全量约 30 GB 内存，无法在本机常驻）；
  - 或对比磁盘/对象存储全量扫描，而不是内存 NumPy；
  - 或完整工作集已预热到 RAM/SSD。
- 本机 6.8 GiB 内存无法把 GloVe/Deep 的全部解码 cluster + NumPy 数据同时常驻，这是随机查询差距的物理原因。

## 5. 测试结果

- `cargo test -p lakesoul-vector --lib`：**140 passed / 0 failed / 2 ignored**
- `cargo test -p lakesoul-io --lib index::`：**21 passed**
- 结果正确性：ANN top-10 id 在多配置下一致；GloVe recall 0.925、Deep 0.965（nprobe=64）。

## 6. 剩余限制

1. 随机新查询的 per-query probe 仍受对象存储小请求延迟限制；要提升需要更大 L1/L2 或全索引预热，而默认 512 MiB L1 装不下 1M/10M 索引。
2. 后台 warm 只在索引可常驻时启用；本机默认配置下会跳过，避免缓存抖动。
3. Cohere 10M×768 需要约 30 GB 内存做 NumPy 全量基线，本机无法完成；未伪造对比数据。
4. selector 只对新构建索引生效；旧索引需要 rebuild 才生成 selector。

## 6.1 复核但未单独修复的项

- **mutation chain**：`load_state_impl` 沿 delta/checkpoint 链逐记录读取一个对象；链长度受 4096 限制。短链影响小，长链 upsert 场景可能继续放大；本轮没有长链 benchmark，未改动语义。
- **metadata/planning**：同一查询热查询 13–16 ms 已包含 DataFusion planning/exec 固定开销的上界；未发现新的小请求风暴，但没有独立计时器把 planning 再拆开。
- **LAZY_SHARDS / store cache 容量**：诊断时观察到随机查询工作集超过 512 MiB L1 时 cluster cache 会持续回源；这是容量/工作集问题，不是本次请求数修复能消除的，报告保留为限制。

## 7. 产物

- 代码：`rust/lakesoul-vector/src/rabitq/segment.rs`、`ivf/{mod,lazy,batch,builder}.rs`、`compaction.rs`、`rust/lakesoul-io/src/vector/{builder,search}.rs`
- 数据：`/home/beidu/lakesoul-bench/runs/docbench/{selector_test,ann_bench2,deep_bench,numpy_baseline.json,numpy_deep.json}`
- 本报告：`python/examples/vector-search/vector-search-root-cause-fix-report.md`
