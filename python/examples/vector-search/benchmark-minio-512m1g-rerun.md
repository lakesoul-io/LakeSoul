# LakeSoul 向量检索：文档 MinIO 512MiB L1 / 1GiB L2 配置复测报告

> 协议来源：`website/docs/engine/vector-search/benchmark-minio-large-512m1g.md`
> 目标：GloVe-200 / GIST-960 / DeepImage-96 / Cohere-10M，构建、single/batch、缓存、接口、upsert/compaction。
> 约束：一次只跑一个实验；不改变湖仓原生数据格式/分区/commit/CDC/时间旅行。

## 0. 环境与关键差异

| 项 | 文档机器 | 本机 |
|---|---|---|
| CPU | Intel KVM vCPU，8 物理核/16 逻辑核，**AVX-512（VNNI/BF16）** | AMD Ryzen 7 5800H（Zen3，8C/16T），**仅 AVX2** |
| 内存 | 60 GiB，无 swap | 6.8 GiB + 10 GiB swap（WSL2） |
| 存储 | MinIO 本地容器 + 本地 SSD L2 | MinIO 本机（500 MB/s 实测）+ WSL ext4 |
| 索引格式 | pack（文档方法同） | pack；本报告补充 segments/pack 缓存讨论 |

说明：当前代码的 FastScan 同时有 AVX2/AVX-512/VNNI 实现（`accumulate_batch_avx512_impl`、`accumulate_batch_highacc_vnni`），运行时检测 CPU；本机无 AVX-512，因此所有搜索结果是 **AVX2 路径**，与文档机器的 AVX-512 结果不可直接比较。

## 1. 构建与 ingest（文档配置 nlist/bits）

| 数据集 | 配置 | ingest | 构建 | RSS | 索引字节 |
|---|---|---|---|---|---|
| GloVe-200 | nlist=1024,bits=7 | 1183514 行 / 27.3 s / 43342 rows/s | 54.4 s | 1655 MB | 330.3 MB |
| GIST-960 | nlist=256,bits=7 | 1000000 行 / 114.5 s / 8730 rows/s | 169.5 s | 2445 MB | 895.2 MB |
| DeepImage-96 | nlist=1024,bits=7 | 9990000 行 / 114.6 s / 87182 rows/s | 308.2 s | 2918 MB | 1612.4 MB |
| Cohere-10M | nlist=256（扩展配置） | 10,000,000 行 / 1209.8 s / 8266 rows/s | 未完成（内存不足，构建中止） | — | — |

## 2. 单查与 batch（python native，index/exact）

### 2.1 严格文档配置（L1=512MiB，L2=1GiB，index-SSD=0）

| 数据集 | rerank | nq | QPS | p50 | p90 | p99 | recall@10 | 备注 |
|---|---|---|---|---|---|---|---|---|
| GloVe-200 | index | 200 | 5.00 | — | — | — | — | 完整批次超预算，仅日志 QPS；batch 10k 中断 |
| GloVe-200 | exact | 200 | 3.13 | — | — | — | — | 同上 |
| GIST-960 | index | 200 | 2.09 | 450.7 | 556.0 | 1711.8 | 0.9685 | 512MiB/1GiB |
| GIST-960 | exact | 200 | 1.73 | 576.2 | 694.8 | 768.1 | 0.9985 | 512MiB/1GiB |
| GIST-960 | batch index | 1000 | 46.75 | 19.8 | 19.8 | 19.8 | 0.9550 | 全量 1000 |
| DeepImage-96 | index | 200 | 3.11 | — | — | — | — | 严格配置单查；完整 200/batch 未完成（超时） |

### 2.2 补充配置（cluster/index-SSD 放大以完成测试，非文档配置）

| 数据集 | 配置 | single index QPS / p50 / recall | single exact QPS / recall | batch QPS | 备注 |
|---|---|---|---|---|---|
| GloVe-200 | L1=512M + index-SSD 1G | 10.06 / 98.1ms / 0.9655 | 5.26 / 0.9960 | 9.88 | batch 1000/10000 截断 |
| DeepImage-96 | cluster 2GiB + index-SSD 0 | 25.39 / 21.9ms / 0.9550 | — | 58.83 | batch 1000/10000 截断 |

### 2.3 GloVe nprobe 扫描（补充）

| nprobe | QPS | p50 | p90 | recall@10 |
|---|---|---|---|---|
| 64 | 47.33 | 20.2 | 27.0 | 0.9020 |
| 128 | 31.76 | 31.5 | 34.7 | 0.9420 |
| 256 | 17.43 | 57.4 | 64.5 | 0.9580 |
| 512 | 9.96 | 99.7 | 111.4 | 0.9640 |

说明：文档选择 nprobe=512 是为了 recall≈0.96；nprobe 64/128 的 QPS 高得多但 recall 下降。

## 3. upsert / compaction（每个数据集）

| 数据集 | upsert 批1 | upsert 批2 | rebuild | 索引字节(rebuild后) | GC | 查询(upsert后/rebuild后) |
|---|---|---|---|---|---|---|
| GloVe-200 | 4.2s/25000 | 55.9s/25000 | 59.02s | 1014.3 MB | — | 8.34 / 8.0 QPS |
| GIST-960 | 8.6s/25000 | 8.1s/25000 | 167.08s | 2798.3 MB | — | 2.11 / 2.05 QPS |
| DeepImage-96 | 6.5s/25000 | 71.4s/25000 | 324.97s | 3643.8 MB | — | 15.24 / 11.8 QPS |
| Cohere-10M | — | — | — | — | — | 未完成（构建中止） |

## 4. 缓存验证

### 4.1 对象缓存 + 大对象旁路（已提交 ef30de9b）

| INDEX_SSD_BYTES | 冷查询 | 热查询 | 结果 |
|---|---:|---:|---|
| 0 | 13.9s | 4.2s | ✅ |
| 64MiB | 13.6s | 4.5s | ✅ |
| 1GiB | 13.9s（复测 15.2s） | 6.0s（复测 14.5ms） | ✅ 不再出现 120s 抖动 |
| 4GiB | 40.9s | 0.23s | ✅ 缓存加速 |

单元测试：`cargo test -p lakesoul-io --lib index::ssd_cache` → **9 passed / 0 failed**（stale 文件回源、容量小于工作集、大对象旁路、Replaced 不误删、持久化、FD 上限）。

### 4.2 page/range 级缓存实验（负结果，未启用）

使用现有 DiskCache 的 4MiB page cache 替换对象缓存后：
- 热查询 15–20ms（很好）；
- 但冷查询 64MiB/1GiB/4GiB 全部 **120s 超时**，第二次 0.9–66s；
- 原因：冷启动按 4MiB page 写整个 1.6GB 索引到本地磁盘，WSL 磁盘写入吞吐不足；
- 结论：page cache 暂不适合 pack 冷加载路径，代码已回退，不引入新配置。

## 5. 接口

| 接口 | 结果 |
|---|---|
| DataFusion（GloVe，512MiB/1GiB） | single 2.23 QPS / p50 389.8ms / recall 0.920；batch 100 1.34 QPS / recall 0.957 |
| pgwire | 服务可启动并连接，但仓库内 `postgres-lakesoul` 为 rebase 前构建，无法解析新表（relation does not exist）；需用当前分支重建二进制后补测 |

## 6. 未完成/受限项

- **GloVe 严格配置 full batch（10k）**：在 512MiB L1 下超过 30 分钟预算，记录 DNF；batch 1000 补充配置 9.88 QPS。
- **Deep 严格配置 200 single / batch**：单查 3.11 QPS，但完整 200/batch 未完成；文档本身也未给 Deep 搜索数据。
- **Cohere**：10M ingest 完成，但 bits7 索引构建在 6.8GB 内存机器上未完成；Cohere 不在文档 512m1g 表格内。
- **pgwire**：需重建当前分支 release 二进制。

## 7. 数据位置

- 原始 JSON：`/home/beidu/lakesoul-bench/runs/docbench/{glove,gist,deep}-warm/`
- 日志：`/home/beidu/lakesoul-bench/logs/docbench_*.log`
- 缓存修复提交：`ef30de9b`（object cache + 大对象旁路）；测试 9/9。
