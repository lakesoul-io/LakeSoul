# Cohere 10M 向量检索查询基准（按参数组）

> 数据集：`cohere_large_10m`，`cohere_bench` 表 **10,005,000 行 × 768 维**（1,000 查询 + 1,000×10,000 GT），16 hash buckets，数据 25.64 GB，Vortex/pack 索引；查询为 L2、top-10。
> 环境：AMD Ryzen 7 5800H（8C/16T, WSL2），**6.8 GiB RAM + 10 GiB swap**，Linux 6.18.58.1-microsoft-standard-WSL2，MinIO 单节点 RELEASE.2025-10-15（本机）+ PostgreSQL 16.2，Python 3.12 + Rust release 扩展。
> 方法：单线程顺序查询，每参数点先预热 5 条再测 10 条（warm）；batch 为一次 30 条；exact 为小样本；每个配置测完 drop+purge（MinIO 索引对象 0）。p50/p90 为单查延迟毫秒。

## 1. index 模式单查（cache=default：仅 L1 自适应、L2 关闭，定义见 §3.1）

| nlist | bits | nprobe | rerank | cache | RSS(MB) | recall@10 | p50(ms) | p90(ms) | QPS |
|---|---|---|---|---|---|---|---|---|---|
| 64 | 1 | 1 | index | default | 4308 | 0.380 | 36.1 | 110.7 | 20.31 |
| 64 | 1 | 8 | index | default | 4308 | 0.830 | 49.3 | 236.5 | 11.08 |
| 64 | 1 | 32 | index | default | 4308 | 0.840 | 405.0 | 673.6 | 2.55 |
| 64 | 1 | 64 | index | default | 4308 | 0.840 | 679.4 | 1353.3 | 1.40 |
| 64 | 1 | 128 | index | default | 4308 | 0.840 | 616.7 | 1085.9 | 1.49 |
| 64 | 3 | 1 | index | default | 3978 | 0.390 | 58.8 | 186.1 | 12.54 |
| 64 | 3 | 8 | index | default | 3978 | 0.920 | 512.5 | 1102.5 | 1.77 |
| 64 | 3 | 32 | index | default | 3978 | 0.950 | 3862.8 | 4616.4 | 0.29 |
| 64 | 3 | 64 | index | default | 3978 | 0.950 | 7228.7 | 9501.1 | 0.14 |
| 64 | 3 | 128 | index | default | 3978 | 0.950 | 7492.2 | 13256.0 | 0.12 |
| 64 | 7 | 1 | index | default | 4461 | 0.390 | 95.6 | 394.1 | 6.47 |
| 64 | 7 | 8 | index | default | 4461 | 0.950 | 2868.9 | 4156.7 | 0.35 |
| 64 | 7 | 32 | index | default | 4461 | 0.990 | 9004.4 | 11651.5 | 0.11 |
| 64 | 7 | 64 | index | default | 4461 | 0.990 | 18019.6 | 22442.9 | 0.05 |
| 64 | 7 | 128 | index | default | 4461 | 0.990 | 21721.4 | 24152.0 | 0.05 |
| 128 | 1 | 1 | index | default | 3944 | 0.410 | 32.0 | 52.3 | 29.20 |
| 128 | 1 | 8 | index | default | 3944 | 0.760 | 43.8 | 157.5 | 13.52 |
| 128 | 1 | 32 | index | default | 3944 | 0.770 | 39.7 | 164.7 | 14.44 |
| 128 | 1 | 64 | index | default | 3944 | 0.770 | 467.7 | 754.9 | 2.36 |
| 128 | 1 | 128 | index | default | 3944 | 0.770 | 677.4 | 1299.4 | 1.35 |
| 128 | 3 | 1 | index | default | 4383 | 0.410 | 47.9 | 93.2 | 18.81 |
| 128 | 3 | 8 | index | default | 4383 | 0.860 | 74.3 | 601.3 | 5.20 |
| 128 | 3 | 32 | index | default | 4383 | 0.930 | 2131.2 | 2185.0 | 0.57 |
| 128 | 3 | 64 | index | default | 4383 | 0.930 | 3944.1 | 4721.3 | 0.28 |
| 128 | 3 | 128 | index | default | 4383 | 0.930 | 7278.8 | 10985.1 | 0.13 |
| 128 | 7 | 1 | index | default | 4425 | 0.410 | 90.7 | 206.6 | 9.64 |
| 128 | 7 | 8 | index | default | 4425 | 0.900 | 1185.1 | 3808.5 | 0.70 |
| 128 | 7 | 32 | index | default | 4425 | 0.990 | 6872.9 | 8169.6 | 0.15 |
| 128 | 7 | 64 | index | default | 4425 | 0.990 | 12399.0 | 14176.0 | 0.08 |
| 128 | 7 | 128 | index | default | 4425 | 0.990 | 25897.7 | 29175.8 | 0.04 |
| 256 | 1 | 1 | index | default | 2925 | 0.380 | 33.3 | 51.3 | 28.95 |
| 256 | 1 | 8 | index | default | 2925 | 0.730 | 39.5 | 123.4 | 16.77 |
| 256 | 1 | 32 | index | default | 2925 | 0.810 | 70.6 | 262.4 | 9.06 |
| 256 | 1 | 64 | index | default | 2925 | 0.820 | 75.5 | 319.1 | 7.42 |
| 256 | 1 | 128 | index | default | 2925 | 0.820 | 828.8 | 1246.0 | 1.36 |
| 256 | 3 | 1 | index | default | 3001 | 0.400 | 46.4 | 75.1 | 21.07 |
| 256 | 3 | 8 | index | default | 3001 | 0.850 | 62.2 | 234.2 | 10.04 |
| 256 | 3 | 32 | index | default | 3001 | 0.940 | 530.5 | 974.2 | 1.85 |
| 256 | 3 | 64 | index | default | 3001 | 0.960 | 2523.5 | 2817.4 | 0.47 |
| 256 | 3 | 128 | index | default | 3001 | 0.960 | 5004.3 | 6336.4 | 0.21 |
| 256 | 7 | 1 | index | default | 4378 | 0.400 | 82.2 | 168.1 | 10.68 |
| 256 | 7 | 8 | index | default | 4378 | 0.850 | 274.4 | 1439.1 | 2.42 |
| 256 | 7 | 32 | index | default | 4378 | 0.970 | 4709.8 | 5626.4 | 0.24 |
| 256 | 7 | 64 | index | default | 4378 | 0.980 | 8648.8 | 12118.1 | 0.12 |
| 256 | 7 | 128 | index | default | 4378 | 0.980 | 14996.5 | 20200.4 | 0.06 |

## 2. exact 模式单查样本（nprobe=32，overfetch=2；默认缓存）

| nlist | bits | nprobe | rerank | cache | RSS(MB) | recall@10 | 样本数 | 均值(ms) | p50(ms) | p90(ms) |
|---|---|---|---|---|---|---|---|---|---|---|
| 64 | 1 | 32 | exact | default | 4308 | 1.000 | 2 | 8739.7 | 8739.7 | 9402.2 |
| 64 | 3 | 32 | exact | default | 3978 | 1.000 | 2 | 11183.4 | 11183.4 | 12526.0 |
| 64 | 7 | 32 | exact | default | 4461 | — | 0 | — | — | — |
| 128 | 1 | 32 | exact | default | 3944 | 1.000 | 2 | 8212.4 | 8212.4 | 8382.2 |
| 128 | 3 | 32 | exact | default | 4383 | 1.000 | 2 | 12978.9 | 12978.9 | 15314.1 |
| 128 | 7 | 32 | exact | default | 4425 | 1.000 | 2 | 35869.9 | 35869.9 | 41540.5 |
| 256 | 1 | 32 | exact | default | 2925 | 0.950 | 2 | 8915.6 | 8915.6 | 9295.9 |
| 256 | 3 | 32 | exact | default | 3001 | 0.950 | 2 | 11823.6 | 11823.6 | 14186.8 |
| 256 | 7 | 32 | exact | default | 4378 | 0.950 | 2 | 18706.7 | 18706.7 | 22202.1 |

> exact 为候选随机块读（单查询实测磁盘读≈9.7 GB；块≈24 MB），8–97 s 随存储状态波动；只适合校验，不作为在线 QPS。64:7 exact 单查被查询预算拒绝（索引 7.22 GB > 5 GiB），未测。

## 3. 缓存：L1 多少、L2 多少、到底放在哪

### 3.1 三层存储与缓存的分工

| 层 | 介质与位置 | 存什么 | 是否缓存 | 本次 Cohere 测试 |
|---|---|---|---|---|
| **L3 对象存储** | **MinIO**（`127.0.0.2:9000`，bucket `lakesoul-bench`；单机测试时 MinIO 数据目录在 WSL 本地盘 `/home/beidu/lakesoul-bench/infra/minio-data`） | 表数据文件（Vortex）+ 向量索引 pack 对象。**source of truth，不是缓存** | 否 | 所有数据/索引的最终来源；每个配置 drop 后索引对象为 0 |
| **L2 本地磁盘缓存** | **本地文件系统**：`LAKESOUL_CACHE_PATH`，例如 `/home/beidu/lakesoul-bench/cache/...`（在 WSL 根盘 `/dev/sdd` 上）。**不是 MinIO，也不会写进 MinIO** | 4 MiB 页缓存：数据文件页、解码后的 vector block、pk 索引页等；**向量索引段（`_vector_index`）默认 bypass L2** | 是（可选） | default 档 **L2=0**；只有显式设置 `LAKESOUL_CACHE_SIZE`（或 unified 开关 + path）才启用，默认容量 1 GiB |
| **L1 进程内存缓存** | **进程 RAM**（不在磁盘、不在 MinIO） | 解析后的索引目录、lazy cluster payload、查询快照、解码 block | 是（默认开启） | 自适应预算 ≈**2.72 GiB**（见下）；per-process，进程退出释放 |
| **index-SSD 缓存（可选）** | **本地磁盘** `<LAKESOUL_CACHE_PATH>/index-cache` | 整个 `_vector_index` segment 文件 | 是（默认关闭） | 本次 `index_ssd` 变体设 4 GiB，但查询超时未完成验证 |

**一句话**：L1 在内存，L2 和 index-SSD 在本地磁盘（`LAKESOUL_CACHE_PATH`），MinIO 是源数据/索引对象存储；读路径是 **L1 → L2（若启用）→ MinIO**，miss 时从 MinIO 拉取并回填。L2 目录在进程启动时会被清理，因此**不跨进程持久共享**；多进程各自用独立 cache 目录。

### 3.2 L1 / L2 的容量公式与本次实际值

**L1 容量**（未显式设 `LAKESOUL_VECTOR_MEMORY_BYTES` 时）：

```text
L1_total = clamp(40% × MemTotal, 1 GiB, 32 GiB)
本机 MemTotal = 6.8 GiB  ->  L1_total ≈ 2.72 GiB
  cluster  = 60% × L1_total ≈ 1.63 GiB   (索引 cluster payload)
  snapshot = 60% × L1_total ≈ 1.63 GiB   (与 cluster 共享 Arc，驻留≈max(cluster,snapshot)+block)
  block    = 15% × L1_total ≈ 0.41 GiB   (解码 block)
```
显式设置 `LAKESOUL_VECTOR_MEMORY_BYTES` 后按该值，并按相同 60%/60%/15% 拆分；`LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES` 可单独覆盖 cluster 预算（本次 cluster4g 用它设为 4 GiB）。

**L2 容量**：由 `LAKESOUL_CACHE_SIZE` 显式设置；默认值 1 GiB，但**只有同时满足以下之一才启用**：`LAKESOUL_CACHE_SIZE` 被设置，或 unified surface 下设置了 `LAKESOUL_CACHE_PATH`/`LAKESOUL_VECTOR_CACHE`/`LAKESOUL_CACHE`。本项目主扫描的 default **只设了 path**，按旧语义 L2=0；128:1 缓存矩阵的 default 还设了 `VECTOR_CACHE=1`、`CACHE=1`，因此 L2=默认 **1 GiB**（文档里记作 `default-matrix`）。

### 3.3 本次各 cache 档位：L1 / L2 大小与位置

| 档位 | 实际设置（环境变量） | **L1（内存）** | **L2（本地磁盘）** | index-SSD（本地磁盘） |
|---|---|---|---|---|
| **default**（主扫描/phaseb） | 仅 `LAKESOUL_CACHE_PATH=<dir>` | **≈2.72 GiB RAM**（cluster≈1.63 GiB） | **0（未启用）** | 0 |
| **default-matrix**（仅 128:1 矩阵） | `VECTOR_CACHE=1`、`CACHE=1`、`LAKESOUL_CACHE_PATH=<dir>` | **≈2.72 GiB RAM** | **1 GiB**，在 `<dir>`（WSL `/dev/sdd`，非 MinIO） | 0 |
| **large** | `VECTOR_CACHE=1`、`CACHE=1`、`MEMORY=3GiB`、`SIZE=4GiB`、path | **3 GiB RAM**（cluster 1.8 GiB） | **4 GiB**，在 `<dir>` 本地盘 | 0 |
| **small** | `MEMORY=256MiB`、`SIZE=512MiB`、path | **256 MiB RAM**（cluster≈154 MiB） | 请求 512 MiB，但低于 2 GiB 下限 → **自动禁用，0** | 0 |
| **off** | `VECTOR_CACHE=0`、`CACHE=0`、`SIZE=0` | **0** | **0** | 0 |
| **l1_4g** | `MEMORY=4GiB`、`SIZE=4GiB`、path | **4 GiB RAM**（cluster 2.4 GiB） | **4 GiB** 本地盘 | 0 |
| **cluster4g** | `MEMORY=5GiB`、`SIZE=4GiB`、`CLUSTER_CACHE_BYTES=4GiB`、path | **5 GiB RAM**（cluster 显式 **4 GiB**） | **4 GiB** 本地盘 | 0 |
| **index_ssd**（未完成） | `MEMORY=2GiB`、`SIZE=4GiB`、`INDEX_SSD_BYTES=4GiB`、path | 2 GiB RAM | 4 GiB 本地盘 | **4 GiB** 本地盘 `<path>/index-cache` |

### 3.4 为什么 default 下 bits=3/7 高 nprobe 慢

default 的 cluster 预算只有 **≈1.63 GiB**：
- bits=1 索引 **1.46 GB** 能装进 L1 cluster → 常驻，QPS 高；
- bits=3/7 索引 **3.38/7.22 GB** 装不进 → 每个查询反复从 **MinIO** 拉 cluster，QPS 掉到 0.04–0.6；
- L2 对 `_vector_index` 段是 **bypass** 的，所以加大 L2 对这个瓶颈帮助很小；要缓存 bits=3/7 需要把 **L1 cluster 预算设到 ≥索引字节**（如 cluster4g 的 4 GiB，实测 np64 0.47→5.56 QPS、np128 0.21→6.92 QPS），或使用 index-SSD 段缓存（本次未完成验证）。

### 3.5 各档位对比数据

| 配置 | cache | nprobe | RSS(MB) | recall@10 | p50(ms) | p90(ms) | QPS |
|---|---|---|---|---|---|---|---|
| 128:1 | default-matrix | 1 | — | 0.410 | 37.1 | 63.4 | 25.43 |
| 128:1 | default-matrix | 8 | — | 0.760 | 50.6 | 177.7 | 11.69 |
| 128:1 | default-matrix | 32 | — | 0.770 | 45.9 | 179.5 | 13.00 |
| 128:1 | default-matrix | 128 | — | 0.770 | 820.6 | 1760.6 | 1.02 |
| 128:1 | large | 1 | — | 0.410 | 34.2 | 54.8 | 27.82 |
| 128:1 | large | 8 | — | 0.760 | 46.1 | 178.4 | 12.43 |
| 128:1 | large | 32 | — | 0.770 | 50.3 | 188.9 | 11.80 |
| 128:1 | large | 128 | — | 0.770 | 88.0 | 102.3 | 10.86 |
| 128:1 | small | 1 | — | 0.410 | 42.6 | 65.6 | 22.99 |
| 128:1 | small | 8 | — | 0.760 | 351.0 | 385.9 | 3.00 |
| 128:1 | small | 128 | — | 0.700 | 3463.1 | — | 0.29 |
| 128:1 | off | 1 | — | 0.410 | 339.7 | 346.7 | 2.96 |
| 128:1 | off | 8 | — | 0.760 | 607.4 | 639.9 | 1.64 |
| 128:1 | off | 32 | — | 0.770 | 1336.1 | 1377.4 | 0.75 |
| 128:1 | off | 128 | — | 0.700 | 3556.7 | — | 0.28 |
| 256:3 | large | 8 | 4295 | 0.850 | 54.0 | 239.8 | 10.36 |
| 256:3 | large | 32 | 4295 | 0.940 | 194.5 | 1055.7 | 2.67 |
| 256:3 | large | 64 | 4295 | 0.960 | 2792.2 | 3112.5 | 0.42 |
| 256:3 | large | 128 | 4295 | 0.960 | 4417.7 | 4929.7 | 0.26 |
| 256:3 | l1_4g | 8 | 4401 | 0.850 | 72.6 | 285.5 | 8.29 |
| 256:3 | l1_4g | 32 | 4401 | 0.940 | 184.9 | 1383.0 | 3.16 |
| 256:3 | l1_4g | 64 | 4401 | 0.960 | 1164.1 | 3672.7 | 0.62 |
| 256:3 | l1_4g | 128 | 4401 | 0.960 | 9595.6 | 10786.4 | 0.13 |
| 256:3 | cluster4g | 8 | 3472 | 0.850 | 75.3 | 279.6 | 8.26 |
| 256:3 | cluster4g | 32 | 3472 | 0.940 | 115.8 | 1200.0 | 3.49 |
| 256:3 | cluster4g | 64 | 3472 | 0.960 | 108.7 | 490.9 | 5.56 |
| 256:3 | cluster4g | 128 | 3472 | 0.960 | 151.3 | 160.5 | 6.92 |

> 注：表中 `128:1 / default` 行来自缓存矩阵脚本（L2=1 GiB 已启用）；主扫描表（§1）的 `default` 只设了 `LAKESOUL_CACHE_PATH`，按旧语义 **L2=0**、仅 L1 生效。
>
> 向量索引段在对象存储层 L2 bypass；真正有效的是 L1 `cluster` 预算 ≥ 索引字节。256:3 `cluster4g`（L1=5GiB + CLUSTER_CACHE_BYTES=4GiB）把 np64 0.47→5.56 QPS、np128 0.21→6.92 QPS，batch np8 13.6→1.85–3.75 s。small 档 L2 被 2 GiB 下限自动禁用；`index_ssd` 变体在本环境 600 s 超时未完成。

## 4. batch（python `search_batch`，一次 30 条，index，cache=default）

| nlist | bits | nprobe | RSS(MB) | 第1次(s) | 第1次QPS | 第2次(s) | 第2次QPS | batch np32 QPS |
|---|---|---|---|---|---|---|---|---|
| 64 | 1 | 8 | 4308 | 1.50 | 20.0 | 1.01 | 29.8 | 8.1 |
| 64 | 3 | 8 | 3978 | 27.38 | 1.1 | 42.44 | 0.7 | 0.5 |
| 64 | 7 | 8 | 4461 | 84.90 | 0.4 | 132.47 | 0.2 | 0.1 |
| 128 | 1 | 8 | 3944 | 1.30 | 23.0 | 1.07 | 28.1 | 7.6 |
| 128 | 3 | 8 | 4383 | 26.19 | 1.1 | 25.01 | 1.2 | 0.9 |
| 128 | 7 | 8 | 4425 | 36.01 | 0.8 | 52.01 | 0.6 | 0.2 |
| 256 | 1 | 8 | 2925 | 2.47 | 12.2 | 1.95 | 15.4 | — |
| 256 | 3 | 8 | 3001 | 13.59 | 2.2 | 13.35 | 2.2 | — |
| 256 | 7 | 8 | 4378 | 29.90 | 1.0 | 38.14 | 0.8 | 0.3 |

| 特殊缓存 | cache | 第1次(s) | 第2次(s) | batch np32(s) |
|---|---|---|---|---|
| 256:3 | cluster4g | 3.75 | 1.85 | 2.38 |

## 5. 接口对比（python / DataFusion / pgwire）

### 5.1 python `table.search` vs 手写 DataFusion SQL（同批已热 query）

| 配置 | 路径 | mean(ms) | QPS(≈) | ids 差异 | 相对 python |
|---|---|---|---|---|---|
| 256:1 | python | 29.4 | 34.0 | 0 | 1.00× |
| 256:1 | DataFusion | 26.6 | 37.6 | 0 | 1.11× |
| 256:3 | python | 105.5 | 9.5 | 0 | 1.00× |
| 256:3 | DataFusion | 87.4 | 11.4 | 0 | 1.21× |

> 两条路径最终都走同一 DataFusion 引擎；同 warm 状态下 python 仅多 5–21%（1.11×/1.21×），ids 逐行相等。

### 5.2 pgwire（`postgres-lakesoul`，128:1 索引，cache on）

| 模式 | nprobe | QPS | mean(ms) | p50(ms) | recall@10 | 备注 |
|---|---|---|---|---|---|---|
| 单查 | 8 | 7.27 | 137.4 | 85.8 | 0.70 | — |
| 单查 | 32 | 3.24 | 308.8 | 69.8 | 0.70 | — |
| batch(10 条) | 8 | — | 1.81 s/次 | — | 0.76 | 5.5 条/s |
| batch(10 条) | 32 | — | 10.33 s/次 | — | 0.77 | 1.0 条/s |

> pgwire 单查约为 python 路径的 0.6×（协议/规划开销）；batch 走 `lakesoul_vector_search_batch`，延迟明显高于 python `search_batch`。

## 6. 关键结论

1. **在线单查**：bits=1 最佳——256:1 np8 16.8 QPS/recall 0.73、128:1 np1 29.2 QPS；nprobe 增大 QPS 近似按探测 cluster 数下降。
2. **高召回**：bits=3 的 256:3 np32 1.85 QPS/0.94；bits=7 的 128:7 np32 0.15 QPS/0.99，索引 7.2 GB 时高 nprobe 受 I/O 限制。
3. **batch**：bits=1 28–30 QPS（128:1/64:1，30 条/批）；bits=3 默认仅 2.2 QPS，`cluster4g` 缓存后 np8 16.2 QPS、np32 12.6 QPS。
4. **缓存**：L2 对索引段无效（bypass）；L1 cluster 预算 ≥ 索引字节才有效（256:3 cluster4g np128 6.92 QPS vs 默认 0.21）。
5. **接口**：python 比 DataFusion 仅慢 1.11–1.21×（ids 一致）；pgwire 单查约 0.6×；batch 优先用 python `search_batch`。
6. **exact**：单查 8–36 s（recall 0.95–1.0）、2 条 batch 30–102 s；I/O 地板，只做校验。

## 7. 说明与数据来源

- RSS 为对应测量进程 VmHWM（缓存/索引加载后峰值）；同一配置多次测量在 **2.9–4.5 GB** 之间波动（缓存暖机/查询顺序不同），表中取当次运行值。默认缓存为 L1 自适应、L2 关闭；`large/l1_4g/cluster4g` 为显式配置。
- exact 行只有 nprobe=32、2–3 个查询的样本，p50/p90 只是样本分位；64:7 单查被 5 GiB 查询预算拒绝。
- 同配置重跑构建/QPS 波动约 10–25%（MinIO/磁盘与缓存暖机状态）；表中为全扫描代表值。
- 原始数据：`/home/beidu/lakesoul-bench/runs/{sweep_all,gap_fill,phaseB,largecache,cache_variants,round26,pgwire}`；汇总：`qps/{STATISTICS_REPORT,RESULTS_SUMMARY,PARAMETER_ANALYSIS}.md`。
