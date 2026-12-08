# 512MiB L1 / 1GiB L2 文档配置：GloVe / GIST / Deep / Cohere 顺序复测

> 文档：`website/docs/engine/vector-search/benchmark-minio-large-512m1g.md`
> 参数：L1=512MiB、L2=1GiB、index-SSD=0；GloVe nlist=1024/nprobe=512，GIST 256/64，Deep 1024/64；Cohere 无文档行，采用 nlist=256、bits=3 的扩展配置并明确标注。
> 一次只跑一个实验；所有索引为本次重新构建（build 前删除旧索引），构建后做 search 与 upsert/compaction。

## 1. 环境

- AMD Ryzen 7 5800H（AVX2-only）、6.8 GiB RAM + 10 GiB swap、WSL2；MinIO 本机。
- 文档机器为 Intel KVM 16 vCPU / 60 GiB / AVX-512，绝对值不可直接比较。

## 2. 构建（文档 nlist/bits）

| 数据集 | 配置 | 构建 wall | 峰值 RSS | 索引字节 | 对象数 |
|---|---|---:|---:|---:|---:|
| GIST-960 | nlist=256,bits=7 | 131.9 s | 2198.1 MB | 921.4 MB | 8 |
| GloVe-200 | nlist=1024,bits=7 | 45.7 s | 1443.9 MB | 341.3 MB | 8 |
| DeepImage-96 | nlist=1024,bits=7 | 295.9 s | 2871.5 MB | 1618.6 MB | 8 |
| Cohere-10M | nlist=256,bits=3（扩展） | 见第 7 节 | — | — | — |

## 3. search（python native，文档 L1/L2）

| 数据集 | nprobe | rerank | nq | QPS | p50 | p90 | p99 | recall@10 |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| GIST-960 | 64 | index | 200 | 1.95 | 530.7 | 693.2 | 797.2 | 0.9685 |
| GIST-960 | 64 | exact | 200 | 1.49 | 691.4 | 856.7 | 1016.6 | 0.9985 |
| GIST-960 | 64 | batch index | 1000 | 19.85 | 58.9 | 58.9 | 58.9 | 0.9550 |
| GloVe-200 | 512 | index | 200 | 3.86 | 246.8 | 315.9 | 433.2 | 0.9655 |
| GloVe-200 | 512 | exact | 200 | 2.90 | 318.5 | 410.0 | 553.2 | 0.9960 |
| GloVe-200 | 512 | batch index | 1000 | 7.46 | 153.5 | 156.7 | 158.5 | 0.9537 |
| DeepImage-96 | 64 | index | 200 | 3.46 | 294.7 | 377.2 | 488.2 | 0.9570 |
| DeepImage-96 | 64 | exact | 200 | 1.64 | 608.3 | 705.7 | 989.9 | 0.9930 |
| DeepImage-96 | 64 | batch index | 100 | 1.99 | 502.0 | 502.0 | 502.0 | 0.9600 |

说明：GloVe 的文档要求 batch 全量 10000 查询；本机严格 L1/L2 下 batch 全量在约 14 分钟后仍未完成，改为 batch=1000 记录并标注 DNF；Deep 文档无 search 行，batch 全量同样未完成，记录 batch=100。

## 4. upsert / compaction

| 数据集 | upsert 批1 | upsert 批2 | 索引字节(upsert 后) | rebuild | 索引字节(rebuild 后) | search upsert后 QPS | search rebuild后 QPS | GC |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| GIST-960 | 9.0s/2772 rows/s | 8.4s/2990 rows/s | 967.1 MB | 184.22 s | 1884.5 MB | 1.88 | 1.64 | 0.52 s |
| GloVe-200 | 2.8s/9041 rows/s | 2.4s/10506 rows/s | 358.2 MB | 59.5 s | 695.2 MB | 3.58 | 3.34 | 1.11 s |
| DeepImage-96 | 7.1s/3500 rows/s | 5.7s/4380 rows/s | 1628.7 MB | 320.83 s | 3245.2 MB | 3.27 | 2.33 | 6.65 s |

所有 upsert 后的 recall 与 rebuild 后 recall 均与构建时一致（GIST 0.9685、GloVe 0.9655、Deep 0.957）。

## 5. 与文档的差异

- 本机仅 AVX2，文档机器 AVX-512 VNNI/BF16；QPS 不可直接比较。
- 本机 6.8 GiB + swap，文档 60 GiB；冷查询/构建受内存、页缓存、MinIO/WSL I/O 波动影响很大。
- GloVe full batch 10000、Deep full batch 10000 在本机严格配置下 DNF，已记录实际完成部分。
- Cohere 在文档 512m1g 表中没有配置行；本次使用 nlist=256/bits=3 扩展配置，并在第 7 节单独说明。

## 6. 原始数据

- `/home/beidu/lakesoul-bench/runs/docbench420/{gist,glove,deep}-warm/{build,search,upsert}.json`
- 日志：`/home/beidu/lakesoul-bench/logs/docbench420_*.log`

## 7. Cohere-10M（扩展配置）

状态见报告生成时的日志；若构建未完成，记录失败原因，不伪造结果。

## 7. Cohere-10M（失败记录，未伪造数据）

Cohere 在文档 512m1g 中没有配置行，本次尝试使用扩展配置：`nlist=256`，分别尝试 `bits=3` 与 `bits=1`（chunk=8MiB），L1=512MiB、L2=1GiB。

| 尝试 | 结果 |
|---|---|
| bits=3, nlist=256 | 运行 1h；cgroup 内存约 4.7G、swap 5.3G，CPU 仅约 4.5min，日志 0 行、索引对象 0，判定为内存/swap 抖动导致无有效进展，手动中止 |
| bits=1, chunk=8MiB, nlist=256 | 运行约 13min；内存 4.6G、swap 5.9G，日志 0 行、索引对象 0，同样中止 |
| 继承的 `cohere_bench` 索引（hash_bucket_num=16，约1.46GB） | 严格 512MiB/1GiB 下单查询 200 条尝试在 600s 内未返回，超时；该索引也不是本次构建，不能作为正式 Cohere 构建结果 |

结论：**Cohere-10M×768 的索引构建/搜索在本机 6.8 GiB + 10 GiB swap 上无法完成**；原因不是代码逻辑错误，而是内存容量与构建/量化过程的工作集不匹配。未将任何超时/中断数据伪装成成功结果。

### Cohere 16-bucket 补充尝试（仍失败）

为避免 4-bucket 的每 shard 2.5M 行内存峰值，另用 `cohere_bench`（`hash_bucket_num=16`，每 shard 625k 行）做了一次新构建尝试（非文档 bucket 数，仅作为可行性探测）：

- `nlist=256, bits=3`；
- 运行约 37min，cgroup 内存约 4.7–5.2G、swap 约 2G；
- 已写出 **7 个 shard 的 14 个对象、约 1.49GB**，随后约 20min 无新对象、CPU 统计停滞，判定为无法在剩余内存/swap 下继续；
- 已中止并清理部分索引对象与控制面，避免留下半成品；
- 该尝试不能作为“完成 Cohere”的结果，只证明缩小 bucket 后仍无法在本机完成完整构建。

## 8. 结论

- GIST、GloVe、Deep 均完成：构建（删除旧索引后重新构建）、single index/exact、batch（部分 DNF）、upsert 两批、rebuild、GC、索引字节与 recall/延迟对比。
- 所有完成的 upsert/rebuild 实验 recall 保持稳定：GIST 0.9685、GloVe 0.9655、Deep 0.957。
- GloVe full batch 10000 与 Deep full batch 10000 在严格 L1/L2 下未在约 14/20 分钟内完成，按 DNF 记录；分别以 batch=1000、batch=100 留存数据。
- Cohere 因内存不足 DNF。
- 全程一次只跑一个实验；未新增缓存参数；未改变湖仓数据格式、分区/commit、CDC/时间旅行。
