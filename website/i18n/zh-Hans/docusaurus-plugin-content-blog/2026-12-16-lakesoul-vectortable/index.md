# 把向量索引放回表里：LakeSoul 自研 VectorTable 的系统设计与工程实现

**LakeSoul 自研 VectorTable：向量索引是表的派生对象，不是第二套数据库。**

在 AI 应用里，向量检索常常被当作一项独立服务：原始数据留在湖仓，向量被复制到向量数据库，应用再同时访问两套系统。RAG、Agent 记忆、语义搜索和推荐都能这样跑起来，但生产问题很快会出现：新写入什么时候可见、upsert 和 delete 如何与检索保持一致、权限和版本是不是同一套、跨系统过滤如何执行。

LakeSoul 选择的路线不同：**不把向量搬进第二套系统，而是把向量索引做成表的派生对象**。我们把这一架构称为 **LakeSoul VectorTable（表内向量）**。向量列就是表的列，索引里没有完整行与 payload，只保存主键、质心、量化编码与少量元数据；查询先从索引召回候选主键，再用湖仓表的快照、过滤与 merge-on-read 语义取回行。索引可以异步构建、落后、重建甚至删除，但它不会改变数据语义。

<!-- truncate -->

## 1. 表内索引：向量检索为什么应该属于表

湖仓表已经有一套成熟的生命周期：数据文件不可变，提交绑定快照，更新通过 merge-on-read 合并，删除用墓碑和 CDC，权限挂在 catalog 上，查询可以按分区与 hash bucket 裁剪。向量如果复制到另一套系统，这些语义就会被拆成两套。

VectorTable 的选择是把向量检索放回这套生命周期里：数据文件（Parquet / Vortex）与向量索引段都在对象存储中的表目录下，提交、覆盖证明（CoverProof）、租约和回收状态放在 PostgreSQL。索引只负责召回候选主键，行内容、过滤、删除可见性与快照语义仍由湖仓表决定。

![LakeSoul VectorTable 架构：一个表、一条执行路径、控制面与对象存储](./img/lakesoul-vector-search-01-architecture.svg)

*图 1：LakeSoul VectorTable 的系统分层。查询从接入层进入 LakeSoul 查询引擎；DataFusion 规划器下推 top-k，向量检索执行器使用 lakesoul-vector 与 LakeSoulReader，VectorCache 承接读路径。PostgreSQL 保存控制面，对象存储保存表数据与 `_vector_index/`，`lakesoul-io` 工作进程异步构建和维护索引。*

### 主键身份：索引跨越数据文件

索引里存的不是行号，而是主键列的 Arrow-Row 编码，加上量化后的向量编码。这个选择有两个直接结果：

- 主键身份跨文件稳定。数据文件不可变，upsert 只需追加新版本；索引可以按主键找到“哪些行属于候选”，不依赖物理行号。
- 支持单列与复合主键。索引头记录主键布局指纹（`key_kind`）；如果表的主键布局变化、索引无法匹配当前 schema，查询会回退精确扫描，而不是猜测。

返回行时，reader 用主键定位数据文件中的行，再交给 merge-on-read 处理同一主键的多版本。因此，向量索引只解决“候选是谁”，不重新定义“行是什么”。

### 统一语义：多个入口共享一张表

Python 的 `search` / `search_batch`、DataFusion SQL 的 `array_distance` / `inner_product`、PostgreSQL 兼容入口的 `<->` / `<#>`，最终都落到 LakeSoul 的读路径：解析 shard、检查索引覆盖证明、生成候选、按主键去重、读行并合并。入口可以不同，当前表快照、WHERE 过滤、merge-on-read 和权限边界必须相同。

索引也是可删除、可重建的派生对象。写入路径不依赖索引：数据提交成功后，新开启的查询能读到新行；索引随后由维护进程补建。索引构建失败不回滚数据，也不会阻塞下一次写入。

## 2. 性能对比：LakeSoul、pgvector 与 FAISS IVFPQ

本节在四个数据集上对比 LakeSoul VectorTable、pgvector IVFFlat、pgvector HNSW 与 FAISS IVFPQ。四种方法均为 **4 路构建、16 路查询**，并按**相近 recall@100** 选点。

> **一句话结论**：在相近 recall（0.95 以上）下，LakeSoul 构建比最快基线快 **3.2–8.1 倍**、比 HNSW 快 **46.8–100.9 倍**；QPS 是 FAISS IVFPQ 的 **1.2–37.2 倍**、pgvector IVFFlat 的 **6.0–41.5 倍**、HNSW 的 **1.0–5.6 倍**；P99 在 3/4 数据集最低；Deep 上 FAISS 更低。索引与 FAISS 同量级，比 pgvector IVFFlat 小 **2.6–4.6 倍**。

### 实验设置与线程数

- **硬件与数据**：16 vCPU、约 60 GiB 内存、无 swap 的共享主机；逐数据集运行。数据集为 SIFT-128（1.0M × 128，L2）、GIST-960（1.0M × 960，L2）、GloVe-200（1.18M × 200，IP，归一化）、Deep-96（9.99M × 96，IP，归一化）。
- **构建**：四种方法均为 4 路并行——LakeSoul 用 4 个 hash bucket；pgvector IVFFlat/HNSW 用 4 个 parallel workers、`maintenance_work_mem=8GB`；FAISS 用 4 个 OpenMP 线程。
- **查询**：四种方法均为 16 路并发——LakeSoul 用 `batch_search(parallelism=16)`；pgvector/HNSW 用 16 个并发连接；FAISS 用单进程一次 batch 调用 `index.search(test_matrix, 100)`，内部 16 个 OpenMP 线程并行。FAISS 的 QPS 取完整 batch 墙钟；P50/P90/P99 在整批计时之后，用 100-query chunk 单独调用并按 `chunk 墙钟 / chunk query 数` 归一化，与 LakeSoul 的 batch P99 同口径。FAISS 采用高 m 配置（SIFT 128、GIST 960、GloVe 200、Deep 96，`nbits=8`），使 recall 与索引体量和 LakeSoul 可比。
- **统计**：同一批 query（SIFT/GloVe/Deep 10,000，GIST 1,000）、`top_k=100`、首条计入；按相近 recall@100 选点；报告构建时间、索引大小、QPS 与 P99 延迟。

### 构建时间与索引大小

![构建时间对比：四个数据集、四种方法；LakeSoul 在四个面板中都是最短的条](./img/lakesoul-bench-09-build-time-zh.svg)

*图 2：构建时间，各方法均为 4 路构建、逐数据集运行；对数坐标。LakeSoul 比最快基线（FAISS IVFPQ 或 pgvector IVFFlat）快 3.2–8.1 倍，比 pgvector HNSW 快 46.8–100.9 倍。*

![索引大小对比：四个数据集、四种方法；LakeSoul 与 FAISS 同量级](./img/lakesoul-bench-10-index-size-zh.svg)

*图 3：构建后的索引大小；对数坐标。LakeSoul 索引为 FAISS IVFPQ 的 0.93–1.52 倍（仅 GIST 上更小），比 pgvector IVFFlat 小 2.6–4.6 倍，比 HNSW 小 4.4–9.0 倍。*

构建时间在四个数据集上都是 LakeSoul 最短：**2.4–49.5 s**，比最快基线快 3.2–8.1 倍、比 HNSW 快 46.8–100.9 倍。索引体积 **151.7–1503.8 MiB**，与 FAISS 高 m 配置同量级，远小于 pgvector float32 索引；FAISS 在 SIFT/GloVe/Deep 上略小，是因为高 m 接近逐维标量量化，低 m 时 recall 会下降。

### 查询 QPS 与 P99 延迟

![查询 QPS 对比：四个数据集、四种方法；LakeSoul 在四个面板中都是最长条](./img/lakesoul-bench-11-query-qps-zh.svg)

*图 4：相近 recall 下的查询 QPS，各方法均为 16 路查询并发。LakeSoul QPS 为 FAISS IVFPQ 的 1.2–37.2 倍、pgvector IVFFlat 的 6.0–41.5 倍、HNSW 的 1.0–5.6 倍。HNSW 在 GIST/GloVe 上最佳 recall 为 0.919/0.903，低于其他匹配点。*

LakeSoul QPS 为 **2,290 / 1,358 / 998 / 873**。SIFT 上 pgvector HNSW 最接近（2,221），Deep 上 FAISS 最接近（730），GIST/GloVe 上所有基线明显落后。

![P99 延迟对比：四个数据集、四种方法；LakeSoul 在 3/4 面板中最低，Deep 上 FAISS 略低](./img/lakesoul-bench-12-p99-latency-zh.svg)

*图 5：16 路查询并发下的 P99 延迟；对数坐标。LakeSoul/FAISS 为 batch chunk-normalized，pgvector/HNSW 为逐条 P99；LakeSoul 在 3/4 数据集最低，Deep 上 FAISS 更低（1.60 vs 2.41 ms）。*

LakeSoul P99 为 **0.55–2.41 ms**，在 3/4 数据集最低；Deep 上 FAISS 的 chunk-normalized P99 为 **1.60 ms**，略低于 LakeSoul 的 2.41 ms。pgvector/HNSW 的逐条 P99 为 16.9–665.8 ms。LakeSoul 与 FAISS 是 batch chunk-normalized，pgvector/HNSW 是逐条 P99，二者不是同一种统计量，图注已标注。

### 结论

- **构建**：4 路构建下，LakeSoul 比最快基线快 3.2–8.1 倍，比 HNSW 快 46.8–100.9 倍；索引与 FAISS 同量级，比 pgvector IVFFlat 小 2.6–4.6 倍。
- **查询**：相近 recall 下，LakeSoul QPS 为 FAISS 的 1.2–37.2 倍、pgvector IVFFlat 的 6.0–41.5 倍、HNSW 的 1.0–5.6 倍；P99 为 0.55–2.41 ms，在 3/4 数据集最低；pgvector/HNSW 逐条 P99 为 16.9–665.8 ms，Deep 上 FAISS batch P99 为 1.60 ms。

## 3. 系统边界：LakeSoul VectorTable 与向量数据库

### 数据归属：两套系统，还是一张表

先把边界说清楚：**向量数据库是围绕向量检索构建的独立系统；LakeSoul VectorTable 是湖仓表上的一种索引能力。** 典型独立向量库有独立的存储、索引、事务、权限、API 和扩缩容边界，这使它可以专注于在线向量服务；代价是，当业务数据本来就在湖仓时，团队需要额外维护第二份数据，并在两套系统之间对齐更新、过滤与权限。

| 维度 | 典型独立向量库 | LakeSoul VectorTable |
| --- | --- | --- |
| 数据归属 | 向量与 payload 再存一份，通过 ETL、双写或同步任务与湖仓保持一致 | 行数据与原始向量留在数据文件；索引只保存主键、质心、量化编码与少量元数据，可随时重建 |
| 更新语义 | 向量库维护自己的 upsert / delete 与一致性模型 | 写入只提交数据；索引异步补建；查询对未覆盖文件精确补分 |
| 查询边界 | 向量 API 加标量过滤；跨表关联与湖仓数据通常在应用侧拼接 | 在 SQL / DataFusion 计划内组合过滤与向量 top-k |
| 版本与快照 | 独立的向量版本与快照 | 查询绑定表快照；索引提交与 CoverProof 绑定；固定快照走精确扫描 |
| 治理与运维 | 独立的账号、权限、监控、备份与扩容 | 共享 catalog、RBAC 与对象存储；索引发布和回收纳入表的元数据协议 |
| 适合的起点 | 以向量检索为中心的独立在线服务 | 数据已在湖仓，检索需要跟随更新、版本、权限与 SQL 语义 |

不同向量数据库的能力并不相同，很多产品也在支持标量过滤、混合检索和多租户。这里的比较不是某个产品的功能清单，而是系统边界：数据由谁拥有，事务和版本在哪里定义，查询语义在哪里闭合。换句话说，真正的差别不只在检索速度，而在于数据由谁维护、更新如何被看见、一致性由谁保证。

### 湖仓一体：五个结构性优势

把向量索引放回表，带来的不是“把向量库功能加进来”这么简单，而是几项结构性收益：

1. **一份数据，一个事实源。** 行、标量、原始向量都留在表中；索引是可重建的压缩表示。没有需要双写的第二份 payload，也没有一套独立运行、持续同步的完整数据副本。
2. **更新与检索不再打架。** 新数据提交后，新的表快照即可见；索引落后只影响读取路径与成本，不影响行的可见性与过滤语义，距离精度由 rerank 模式决定。upsert、delete、CDC 墓碑和 merge-on-read 仍由湖仓表处理，索引只在这些语义之上生成候选。
3. **查询可以真正使用表的语义。** 结构化过滤和向量召回可以在同一查询里表达，不需要把检索结果拉回应用后再补业务条件、再查一遍湖仓。
4. **治理随表走。** catalog、权限与工作空间边界不需要同步到另一套系统；索引元数据的发布仍受表级权限约束，租户可以查询，但不能随意发布索引。
5. **存算分离与弹性。** 数据与索引段都在对象存储，计算进程可以独立扩缩容；索引按 `(partition, hash bucket)` 分片，构建、探测和回收都可以围绕分片并行。同一张表仍可由 Spark、Flink、Presto 与 Python 作业读写；向量索引是附加的派生对象，不改变数据文件布局。

![独立向量库与 LakeSoul VectorTable 的架构对比](./img/lakesoul-vector-search-02-vectordb-vs-vectortable.svg)

*图 6：两条路线。（a）独立向量库把索引与行属性放在第二套系统，需要 ETL / 双写 / 同步；（b）VectorTable 把行与索引放在同一张表目录，查询落在同一个快照、过滤与权限边界。*

这并不否定独立向量库的价值。如果数据不在湖仓、只需要一个独立的在线向量检索服务、或者希望为向量负载单独划一套服务边界，专用向量数据库仍然是自然的选择。VectorTable 回答的是另一类问题：**当数据已经在湖仓里，检索能不能不离开这张表？**

## 4. 索引形态：为对象存储设计的近似检索

`lakesoul-vector` 的索引内核是 IVF + RaBitQ。LakeSoul 在仓库内维护这一链路，并在此基础上实现了湖仓场景所需的分片、流式构建、段格式、缓存、提交与维护协议。它不是对第三方向量数据库的封装：从索引内核、段格式到 PostgreSQL 控制面和查询下推，这套实现都在 LakeSoul 仓库内闭环。量化内核采用 IVF + RaBitQ；工程上真正决定这套索引能否在湖仓里长期运行的是下面这些结构。

### 分片对齐：索引与写入一起伸缩

一个向量列按 `(partition, hash bucket)` 切成 shard：

```text
表
├── partition=2024-01, bucket 0  → shard 0
├── partition=2024-01, bucket 1  → shard 1
├── partition=2024-02, bucket 0  → shard 2
└── partition=2024-02, bucket 1  → shard 3
```

每个 shard 有独立的 IVF 质心、索引头、提交版本、增量与重建策略。这样，索引分片与 LakeSoul 的写入分桶一致：写入按 bucket 产出文件，索引按 shard 并行构建，查询时一个 reader 只负责自己需要的 bucket，后续的增量、重建和 GC 也都有局部化的边界。

### 两阶段检索：先粗估，再精化

每个 shard 训练 `nlist` 个质心（默认 256），查询只探测最近的 `nprobe` 个簇（默认 64）。在每个簇内，向量先经过旋转（默认 FhtKac），再用 **1-bit 粗码 + ex 扩展码** 表示：

- 1-bit code 用于 FastScan 的快速批量粗估，并按 32 个向量一批打包，便于 SIMD 计算；
- ex-code 提供额外的 `total_bits − 1` 位/维（默认 `total_bits = 7`，支持 1–9），用于对剪枝后存活的候选做精化；
- 每个向量还保存校正因子，把量化码映射回更可靠的距离估计。

因此，索引距离是量化的：`index-only` 直接用量化距离排序，不读原始向量列；需要更高距离精度时，用 `exact` 回读候选的原始向量重新排序。索引只保存主键、质心、编码与少量元数据，原始向量永远在数据文件里。

### **CoreEx**：让读取跟着候选走

在 v2 segment 中，我们把 core / ex 的分段布局称为 **CoreEx**。core 区包含簇元数据、质心、主键、1-bit code 和量化因子；ex 区按固定 stride 存放扩展码，末尾是校验信息。

这个划分直接影响对象存储上的读取方式：

- 查询先只加载被探测到的 cluster，而不是整份索引；
- 如果簇是单 segment 且段文件命中本地 L2 缓存，FastScan 二进制码、主键、标量列和候选 ex 都由本地段的 mmap 视图按需提供，L1 不复制这些大块数据；
- 多 segment 簇或未命中缓存时，整簇 resident 解码，保证正确性不依赖缓存布局；
- FastScan 的 stage-1 先估计距离并用当前 top-k 下界剪枝，只有通过下界的候选才去读 ex-code。`exact` 模式再由候选主键回表读取原始向量。

![LakeSoul 向量索引物理结构：表、分片、IVF 簇与 core/ex 段](./img/lakesoul-vector-search-03-index-structure.svg)

*图 7：索引的物理形态。（a）表按分区/桶切成分片（shard）；每个分片内是 IVF 簇；CoreEx 把段分成 core 与 ex；L2 命中时由段的 mmap 视图提供零拷贝访问，ex 按偏移按需读取。（b）CoreEx 段的字段布局：core 含簇元数据、质心、主键、1-bit 编码与量化因子，ex 含扩展码与校验和。*

### **StreamBuild**：索引构建的内存边界

构建器按 shard 独立运行，fresh / rebuild 走两遍流式过程；我们把这套构建路径称为 **StreamBuild**。第一遍从数据文件流式读入并做 reservoir sampling，采样上限是 `nlist × sample_per_centroid`（默认每个 centroid 64 个样本）；第二遍继续流式读取，做旋转、按块 GEMM 分配到最近质心、量化并写出 segment。

分块 GEMM 避免物化 `n × nlist` 的距离矩阵；采样让 k-means 的训练规模与 shard 行数解耦；第二遍仍然对所有向量做量化，不会因为采样而漏掉数据。构建结果对固定种子可复现，shard 之间可以并行。

```python
# 建表时声明向量索引：参数随数据规模和召回目标调整
vector_index=[{
    "column": "embedding",
    "dim": 768,
    "nlist": 256,
    "sample_per_centroid": 64,
    "total_bits": 7,
    "metric": "L2",   # L2 或 IP；cosine 需要归一化后用 IP
}]
```

## 5. 读写解耦：先提交、后建索引

如果写入必须等待索引更新完成，写延迟会和索引构建、合并、重训争抢资源；如果索引更新失败，写入也会被牵连。VectorTable 采取另一种做法：**写路径只提交数据，索引由后台按覆盖证明补建**。

### **CoverProof**：索引落后，数据仍可见

索引发布时，PostgreSQL 中同时写入 `index_commit` 与对应的 `index_source_snapshot`。我们把这套覆盖证明及其校验协议称为 **CoverProof**（元数据中的 source proof）。CoverProof 记录这次索引覆盖的源快照、文件清单、分区版本、表 guard（schema / 属性 / 分区身份）和 codebook 等信息。查询是否可以使用索引，由三件事共同决定：

1. 表上声明了向量索引，并且 `vector_index_available` 为真；
2. CoverProof 与当前数据快照匹配；
3. 索引 epoch 与当前表状态一致；epoch 是 drop / rebuild 的版本栅栏，防止旧发布者写回已经失效的前缀。

### **CoverGate**：覆盖到哪里，用到哪里

如果没有满足这些条件，索引不参与，查询直接回退精确扫描。如果索引可用，但数据提交已经向前、索引尚未覆盖某些活动文件，查询走混合路径：

```text
covered = 索引提交覆盖的文件
pending = 当前活动文件 − covered

候选 = ANN(covered) ∪ 精确评分(pending)
结果 = 合并候选 → 按主键去重 → mutation 掩码 → 过滤 → top-k
```

这就是“索引落后时，行的可见性与过滤仍然正确”的来源，也是基于 CoverProof 的 **CoverGate** 查询路径。查询不是“相信索引里有最新数据”，而是先验证索引覆盖了什么，再对未覆盖的文件精确补分。代价是索引落后时要多读一些数据文件；收益是数据提交与索引维护彻底解耦。

![先提交、后建索引：查询在索引落后时如何保持数据可见性正确](./img/lakesoul-vector-search-04-write-index-decoupling.svg)

*图 8：数据先提交，索引随后补建。（a）W1–W3 为数据提交，I1/I2 为带 CoverProof 的索引提交；（b）Q1/Q2/Q3 分别处于无索引、部分覆盖和完整覆盖状态，给出活动文件、已覆盖文件、未覆盖文件与读路径。*

### **VCP**：索引切换不打断查询

这套发布与回收协议，我们称为 **Vector Commit Protocol（VCP）**。索引段是不可变对象，文件名带随机后缀；构建先写到 staging，再在同一个 PostgreSQL 事务里提交 `index_commit` 与 CoverProof。提交会校验 `(generation, version)` 的预期值，发生冲突就重新解析并重试；因此多个维护 worker 可以同时工作，不会互相覆盖产物，也不会发布半个布局。

读侧按 `commit_id` 固定索引版本并取读租约。此时即使有新的数据提交或新的索引提交，旧查询也能继续安全地读旧版本；GC 必须等待读租约释放并经过 grace，才能回收旧对象。drop / rebuild 则通过 epoch 与 tombstone 隔离旧的发布者，防止已删除的前缀被重新写回。

在这套协议里，**索引落后不是故障**。它是一个可观测、可被覆盖证明描述的正常状态。查询对每个版本都保持行语义正确：有索引时用 ANN 取候选，未覆盖的文件精确补分，索引不可用时整体回退精确扫描。索引覆盖情况只决定读取路径与成本；距离精度由 rerank 模式单独决定。

## 6. 持续更新：不重写历史的维护方式

### **VectorLSM**：更新和删除不重写历史

数据持续 upsert / delete，索引不能每次都全量重写。VectorTable 把索引维护组织成一套 append-only 的生命周期，我们称为 **VectorLSM**：**base 段 + delta 段 + mutation 链**。

- 新增或更新的向量进入对应 cluster 的新 delta 段；已发布的段不改写；
- delete 在索引侧记录 mutation（主键与 revision），不重写历史段；
- 查询时先按 `(key, birth_version)` 去重，保留每个主键的最新副本，再用 mutation 掩码过滤被删除或已被更新覆盖的旧版本。

![LakeSoul 向量索引的持续更新：追加、归并、同代合并与新代重训](./img/lakesoul-vector-search-05-update-lifecycle.svg)

*图 9：VectorLSM。base、delta 与 mutation chain 构成同一 generation 的布局；局部合并把多个 delta 段收敛成一个段并保留 mutation 链；只有变更/存活超过阈值（默认 0.1）时才重训并进入 generation g+1，mutation 链清空。*

### 局部合并：只处理变化的簇

当同一个 cluster 的 delta 段积累到一定程度，维护进程会受到预算约束地做**同代合并**：把 delta run 收敛成一个同 codebook 的段，只替换被触达 cluster 的段列表，其他 cluster 保持原布局。它不读取数据文件、不重新训练质心、不换 generation，发布仍然是原子的。

### 比例重训：让维护成本跟随变化

什么时候需要重训？只看“delta 段有多少”会失真，因为合并会把 delta 段收掉。真正稳定的是 **mutation 链**：它记录自上次重训以来变更过的主键，并且不会被同代合并清空。维护进程用“变更主键数 / 存活主键数”作为漂移信号；超过阈值（默认 0.1）时，才重读 active 文件、重新 k-means、发布新 generation、清空 mutation 链。

这个设计让维护成本跟随“变化的比例”，而不是“表的绝对大小”：追加可以很便宜，局部合并按需收敛，只有分布真的漂移时才付一次全局重训的成本。旧 generation 的对象不会影响正在读的查询；读租约和 grace 结束后，GC 才回收它们。

### **GenSwitch**：不可变存储上的原子换代

LakeSoul 的索引对象是不可变的：更新不会修改旧 segment，而是写入新的 delta 段；同一个 generation 内的局部合并只产生新段，不重训质心；当 mutation 链记录的变更比例超过阈值时，VectorLSM 重训并写出新的 generation。新旧 generation 通过一次原子提交完成切换：新查询解析到新的 `index_commit`，已经固定旧 commit 的查询继续用读租约读取旧代；GC 等租约释放并经过 grace 后才回收旧对象。

VCP 决定“怎么提交与回收”，GenSwitch 决定“何时换代、旧代如何安全退出”。在实现层面，这些状态落在 `index_commit`、`index_read_lease`、`index_drop` 与 `vector_gc_object_registry` 上：发布推进 head，读侧固定 `commit_id`，回收检查租约与 grace。它保证两件事：发布新代时，正在进行的查询不会被中断；回收旧代时，仍被读取的对象不会被删除。

![GenSwitch：不可变存储上的原子换代](./img/lakesoul-vector-search-06-gen-switch.svg)

*图 10：GenSwitch。C1/C2 为前后两个 `index_commit`；旧 generation 保持不可变，新查询解析到新的 head，旧查询用读租约固定旧 commit；GC 等租约释放并经过 grace 后才回收旧对象。*


## 7. 查询执行：一条路径，多个入口

### 查询融合：向量召回进入湖仓计划

在 SQL 里，一个向量查询通常长这样：

```sql
SET ivfflat.probes = 64;                    -- pgwire：每个 shard 探测的簇数
SET lakesoul_vector_search.rerank = 'exact';

SELECT id, title, embedding <-> $1 AS distance
FROM documents
WHERE tenant_id = 'acme' AND category = 'contract'
ORDER BY embedding <-> $1
LIMIT 10;
```

以上是 PostgreSQL 兼容入口的写法，`$1` 是预处理参数，`<->` 是 L2 距离。DataFusion SQL 使用 `array_distance` / `inner_product`；原生 Python 入口是 `search` / `search_batch`。入口不同，但规划器识别的都是 `ORDER BY distance LIMIT k` 形状，top-k 会被下推到 `LakeSoulVectorSearchExec` 或原生的 `VectorBatchSearchExec`。

需要区分的是：pgwire 还支持 `<#>`（负内积）和 `<=>`（cosine），但 LakeSoul 的向量索引只支持 L2 与 IP，`<=>` 仅在精确计算路径可用。要用索引做 cosine 检索，应在写入时先归一化向量，再用 `<#>` 查询。

![LakeSoul 向量查询执行路径](./img/lakesoul-vector-search-07-query-path.svg)

*图 11：LakeSoul 查询流水线。统一入口经 DataFusion 规划器下推 top-k；向量检索执行器使用 lakesoul-vector 召回候选主键，LakeSoulReader 按同一快照读表、执行过滤与 merge-on-read，并返回 top-k 行。*

### 候选与行：结果仍然来自表

1. **规划与下推。** 识别 ANN 查询形状，确定 `nprobe`、`rerank`、候选预算等参数。
2. **解析与保护。** 按 `(partition, bucket)` 找到 shard，解析当前 index commit 与 CoverProof，检查 epoch / guard，并对 `commit_id` 取读租约。
3. **加载与检索。** 只加载被探测的 cluster：L1 元数据缓存 → L2 统一磁盘缓存 → L3 对象存储。IVF 选出簇后，FastScan 用 1-bit code 粗估并做下界剪枝，存活候选再读 ex-code 精化。
4. **候选合并。** 未覆盖的活动文件由 reader 精确补分；候选按主键与 birth version 去重，应用 mutation 掩码；过滤与 CDC 墓碑交给原生 reader 校验。
5. **回表与排序。** 主键定位到数据文件，merge-on-read 取最新行；`index-only` 按量化距离排序，`exact` 回读原始向量重排；最后合并为全局 top-k。

### 过滤与重排：先召回，再校验

这里有几个正确的底线：

- **过滤不是“先取 top-k 再丢行”。** 带 WHERE 的向量查询会先扩大候选集，用 reader 做谓词与可见性校验，必要时继续扩大候选；过滤命中很少时可能回退到精确扫描。引擎不会用错误结果换速度。
- **index-only 是近似距离，exact 是精确距离。** 默认走 index-only；对距离精度敏感时显式使用 exact。exact 的候选倍数（`exact_overfetch`）是精度与回读成本之间的旋钮。无论哪种模式，行的可见性、过滤与版本都由表语义决定。
- **批量查询是有界窗口。** 一次调用处理多个 query，复用同一份 snapshot、索引和 FastScan block；窗口、并发 IO 和瞬时内存都有独立预算，不是逐条 SQL 循环。
- **固定快照不使用索引。** `snapshot` / `tag` / `as_of` 这类固定版本查询会走精确扫描，因为索引描述的是最新覆盖关系；这是对快照语义的让步，也是边界的一部分。

## 8. 缓存设计：统一缓存根上的三级读路径

向量距离计算本身很轻，但一次查询会读取大量索引字节；瓶颈往往在“读多少、读多快、是否重复读”，而不是算力。LakeSoul 的读路径没有把整个索引当成一个随时全量加载的对象，而是按容量、带宽和成本组织缓存。我们把这套设计称为 **VectorCache**。

### **VectorCache**：统一缓存根中的 L1 / L2 / L3

VectorCache 的分层职责不同：

- **L1 进程内存。** 缓存已探测簇的查询元数据（质心、FastScan 参数等），以及某个数据/索引版本下的 snapshot 解析与 proof 校验结果。snapshot 以表与 head token 为键，新数据提交或新索引提交改变 head 后自动失效；同一个版本的连续查询与批量查询只准备一次 snapshot。命中本地段的单段簇，二进制码、主键、标量列和候选 ex 由本地段的 mmap 视图按需提供，L1 不复制这些大块数据。L1 元数据容量由内部自适应预算约束（约机器/cgroup 内存的 40%，clamp 到 1–32 GiB）；查询工作集另有 `LAKESOUL_VECTOR_QUERY_BUDGET_BYTES` 准入预算。
- **L2 统一本地磁盘缓存。** 所有磁盘缓存都落在 `LAKESOUL_CACHE_PATH` 下，并按用途分成三个子目录：`index-cache/` 以整文件缓存不可变的向量段与 mutation sidecar，同时与 PK locator 的 mmap 索引共享 `LAKESOUL_INDEX_SSD_BYTES`（默认 1 GiB）和 2Q/LRU 预算；`blocks/` 是 exact 重排的块级解码缓存，默认占内部自适应预算的 10%（可用 `LAKESOUL_VECTOR_BLOCK_CACHE_BYTES` 覆盖）；`pages/` 是普通数据页缓存，由 `LAKESOUL_CACHE` 与 `LAKESOUL_CACHE_SIZE` 控制。索引/解码块缓存与数据页缓存预算分离；构建器写新段时会预热 `index-cache/`，miss 从 L3 回源并校验后经临时文件与原子 rename 填充。`LAKESOUL_CACHE` 是唯一全局磁盘开关：未设置时 pages 默认关闭、index-cache 与 blocks 按预算工作，置 `0` 会关闭所有磁盘层；旧版本独立的 `LAKESOUL_VECTOR_CACHE`、`LAKESOUL_VECTOR_MEMORY_BYTES` 已移除，内存侧使用内部自适应预算。
- **L3 对象存储。** `_vector_index/` 与数据文件是唯一事实源。L3 不依赖缓存提供正确性，它本身就是所有索引字节与数据文件的来源。

查询先命中 snapshot 与 L1 簇元数据；未命中时读取 `index-cache/` 中的不可变 segment；L2 未命中，再从 L3 回源并填充 L2。单段簇命中 L2 时，FastScan 二进制码、主键、标量列和候选 ex 通过本地文件的 mmap 视图按需访问，只有小批量 FastScan 参数进入 L1；多 segment 簇或缓存未命中时回退为 resident 解码。exact 重排的候选向量按块解码到 `blocks/`，不在 L1 中常驻。L2 容量按进程独立计算，不是跨进程共享配额。

![VectorCache 在统一缓存根上的三级读路径](./img/lakesoul-vector-search-08-cache.svg)

*图 12：VectorCache 在统一缓存根下的读路径。L1 缓存快照与簇元数据；L2 的 `index-cache/` 以整文件缓存不可变段与 PK locator 索引（`LAKESOUL_INDEX_SSD_BYTES`），`blocks/` 缓存 exact 重排的解码块，`pages/` 是独立的数据页缓存；L3 对象存储是事实源。*

VectorCache 还把“字节预算”和“同时映射多少”分开治理：小段直接读入内存（默认不超过 1 MiB，可用 `LAKESOUL_SEGMENT_HEAP_READ_MAX_BYTES` 调整），大段才建立 mmap，同时存在的段映射数量默认上限为 4096（`LAKESOUL_SEGMENT_MAPPING_LIMIT`）并按 LRU 淘汰。原因很实际：一个 1 GiB 的索引缓存里可能有数万个小段；如果每个小段都保留一个 mmap，很容易触碰 `vm.max_map_count`，一旦映射耗尽，与向量计算无关的内存分配也会失败。把容量和映射数量分开治理，才能让缓存既快又稳。

### 缓存不是事实源：miss、淘汰与重启都不改变结果

L1/L2 只缓存已经发布、不可变的索引数据、解析结果与解码块，不缓存可变状态。可见性始终由 PostgreSQL 中的 `index_commit`、`index_source_snapshot`、epoch/guard 以及 LakeSoul 数据快照决定。缓存命中之后仍要按当前表快照、主键 merge-on-read、CDC 删除墓碑和过滤条件返回结果；缓存不能绕过湖仓语义。

因此缓存 miss 是正常路径：冷启动、head 变化、淘汰、进程重启或对象存储换桶都会导致 miss。miss 只增加回源与解码成本，不改变结果。`_vector_index/` 的读取绕过普通数据页缓存，避免一次性索引段挤占数据页预算；索引段、PK locator 索引、解码块和普通数据页各有明确的预算边界。显式 `LAKESOUL_CACHE=0` 会关闭所有磁盘层，但只影响成本，不影响结果。

## 9. 应用场景：数据在哪里，检索就在哪里

### 场景特征：检索跟着数据走

VectorTable 最适合的场景，有一个共同特征：**数据的写、改、查已经在湖仓里发生，检索需要跟着这些语义走。**

| 场景 | 数据形态 | 为什么适合 VectorTable |
| --- | --- | --- |
| 企业知识库 / RAG | 文档、分块、embedding、租户与 ACL、文档版本 | 文档进入表后即可被查询；租户、分类、时间等过滤与向量 top-k 在同一 SQL 中；存量 pgwire 客户端可以继续用熟悉的写法 |
| Agent 长时记忆 / 多租户知识库 | 多租户向量、频繁增量写入、冷热不均 | 写入只提交数据；索引由后台按覆盖证明补建；查询始终基于当前表快照，索引落后不会漏掉新记忆 |
| 推荐与语义搜索 | 用户 / 物品 / 内容 embedding，加上行为与属性列 | embedding 的生产、特征计算和召回复用同一张表；批处理评估和线上查询共享语义，不需要把向量导出后再拼接特征 |
| 多模态 / 具身数据 | 图像、视频、机器人轨迹，附结构化元数据与文本 | 向量、文本、标量列共存于同一张表；批处理与在线查询共享同一份数据；快照与权限不需要再复制一套 |
| 数据平台语义检索 | 表、列、文档、日志等元数据的 embedding | 检索与 catalog、权限、版本同源；数据资产变化时，索引跟着表的更新走，不需要维护外部目录和第二套检索系统 |

### 选型边界：什么时候仍选独立向量库

反过来，如果需求是“一个与湖仓无关的独立向量检索服务”，或者希望向量负载拥有独立的服务边界、单独的资源池与 API，专业向量数据库可能更自然。VectorTable 不是要消灭向量库，它解决的是“向量检索与湖仓数据分离”带来的数据复制和语义分裂。

## 10. 结语：索引不是第二套系统

### 五个层次，六个不变量

回到开头的问题：向量检索是否必须成为一个独立的系统？LakeSoul VectorTable 给出的答案是不必。

它把向量检索拆成五个清晰的层次：主键空间里的索引、可验证的覆盖证明、可收敛的更新生命周期、回到湖仓表的行读取，以及支撑读路径的 VectorCache。由此得到几个不变量：

1. 数据只有一份；索引只保存主键、质心、量化编码与少量元数据，是可重建的派生对象。
2. 行的可见性、过滤与版本正确性不依赖索引新鲜度；CoverProof 决定哪些文件走索引，未覆盖部分精确补分，不匹配时回退；距离精度由 rerank 模式决定。
3. VectorLSM 用 append-only 段、mutation 链、同代合并和新 generation 重训维护索引；GenSwitch 保证新代原子发布、旧代按读租约安全回收。
4. SQL、pgwire、Python 和原生批处理共享同一套表语义；过滤与向量检索可以在同一张表上完成。
5. 索引的存储、提交、发布和治理都留在湖仓的 catalog 与对象存储边界内，不增加一套需要单独运维的数据库。
6. 缓存只改变读取成本；L1/L2 的命中、淘汰、重启或失效都不改变结果，事实由 L3 对象与 PostgreSQL 元数据决定。

### 创新落点：索引系统，而不是索引算法

这就是 **LakeSoul VectorTable** 的创新落点：**CoverProof** 把覆盖关系写成可验证的证明，**CoverGate** 让查询按覆盖范围使用索引，**VCP** 让索引发布与回收有可恢复的协议，**VectorLSM** 与 **GenSwitch** 让维护只处理变化并安全换代，**CoreEx** 与 **StreamBuild** 则让索引形态与对象存储相匹配，**VectorCache** 让读路径只加载需要的部分且不改变结果。量化内核采用 IVF + RaBitQ；LakeSoul 自研的是这套面向湖仓的索引系统，而不是对外部向量数据库的封装。

向量检索最终不应该要求团队再维护一套数据库；它应该成为表的一种能力。
