# LakeSoul 4.0 技术揭秘：向量检索

**把向量索引放回表里：用法、关键设计与性能实测。**

LakeSoul 4.0 是一个兼容 PostgreSQL 生态的新一代湖仓引擎，把数据接入、增量计算、向量与全文检索、SQL 执行和权限管理放在同一个引擎中。整体架构和定位可以看[《Agent 需要自己的湖仓，而不是一套更复杂的数据栈》](/zh-Hans/blog/2026/11/23/lakesoul-4.0-agent-lakehouse)；本文介绍其中的向量检索。

向量检索通过 PostgreSQL 协议提供，完全兼容 pgvector 客户端、`vector(n)` 类型、常用距离操作符和 SQL 语法。

AI 应用里的向量检索通常被当作独立服务：原始数据留在湖仓，向量被复制到向量数据库，应用再同时访问两套系统。生产环境很快会遇到数据增删改和索引如何保持一致性、权限和版本是否属于同一套、关联结构化数据需要跨系统联合计算、大规模向量成本高等问题。

LakeSoul 选择了另一条路线：不把向量搬进第二套系统，而是把向量索引做成表的派生对象，直接建在湖仓表上。向量列就是表的列，索引只保存主键、质心、量化编码和少量元数据；查询先从索引召回候选主键，再按湖仓表的快照、过滤和 merge-on-read 语义读取行。索引可以异步构建、落后、重建甚至删除，但它不会改变数据语义。

<!-- truncate -->

## 1. 用法：建表、写入与查询

LakeSoul 的向量检索通过 PostgreSQL 协议提供，建表、写入、建索引和查询都可以在 pgwire 中完成。先创建带向量列的表，并在 `vector_index_columns` 中声明索引参数：

```sql
CREATE TABLE documents (
  id        bigint primary key,
  title     text,
  tenant_id text,
  category  text,
  embedding vector(768)
);
```

`vector(n)` 会存为固定长度 `Float32` 列表；`vector_index_columns` 是 JSON 数组，可以一次声明多个向量列。`metric` 支持 `L2` 和 `IP`，cosine 需要先归一化向量再使用 `IP`。`nlist` 默认 256，`total_bits` 默认 7，支持 1–9。

写入数据：

```sql
INSERT INTO documents (id, title, tenant_id, category, embedding)
SELECT id, title, tenant_id, category, embedding
FROM staging_documents;
```

写入只提交数据，索引由后台进程自动增量维护；新写入的数据在索引补齐前也能被查询到。已有表也可以通过 SQL DDL 添加或重建索引：

```sql
CREATE INDEX documents_embedding_idx ON documents USING hnsw (embedding);

REINDEX TABLE documents;

SELECT lakesoul_rebuild_index('documents', 'vector');
SELECT lakesoul_drop_vector_index(
  'documents', 'default', 'embedding',
  false, true, 0.0, true, false
);
```

`USING hnsw` 和 `USING ivfflat` 都会归一化到 LakeSoul 同一套 IVF + RaBitQ 实现；`REINDEX TABLE` / `lakesoul_rebuild_index` 重新构建索引，`lakesoul_drop_vector_index` 只删除派生索引，数据文件和快照保留。

查询可以直接使用 pgvector 风格的 SQL：

```sql
SET ivfflat.probes = 64;
SET lakesoul_vector_search.rerank = 'exact';

SELECT id, title, embedding <-> $1 AS distance
FROM documents
WHERE tenant_id = 'acme' AND category = 'contract'
ORDER BY embedding <-> $1
LIMIT 10;
```

pgwire 入口中，`<->` 是 L2 距离，`<#>` 是负内积；向量索引只支持 L2 和 IP，`<=>` cosine 仅在精确计算路径可用，需要用索引做 cosine 检索时应在写入时归一化向量并使用 `<#>`。DataFusion SQL 使用 `array_distance` / `inner_product`；批量查询可以使用 `lakesoul_vector_search_batch` / `lakesoul_vector_search_batch_from_table` SQL 函数。不同入口最终都走同一条读路径：解析 shard、检查索引覆盖范围、召回候选主键、按主键去重、读取行并执行 merge-on-read，因此返回的是当前表快照、过滤条件和权限边界下的同一份结果。

`nprobe` 是查询时每个 shard 探测的簇数量，也是召回率和延迟之间的主要旋钮。默认 `rerank = 'index'` 走 index-only，直接使用量化距离排序；对距离精度要求高时使用 `rerank = 'exact'`，通过回读原始向量重排。

## 2. 关键技术：索引如何与表共存

### 2.1 表内索引：只保存候选主键

湖仓表有完整的数据生命周期：数据文件不可变，提交对应快照，更新由 merge-on-read 合并，删除通过 CDC 标记表达，权限挂在 catalog 上，查询可以按分区和 hash bucket 裁剪。LakeSoul 把向量索引放进同一套生命周期：数据文件（Parquet / Vortex）和 `_vector_index/` 下的索引文件放在对象存储的同一个表目录里，索引的提交、租约和回收状态放在 PostgreSQL。

索引里保存主键编码和量化后的向量编码，不保存行号。主键身份在文件之间保持稳定，因此支持单列和复合主键。索引会记录主键布局；如果表的主键结构变化、索引无法匹配当前 schema，查询会回退到精确扫描，不会返回错误结果。

索引只负责找出“哪些主键可能是候选”。读取行时，reader 按主键定位数据文件，再交给 merge-on-read 处理同一主键的多个版本；CDC 删除标记、分区过滤和权限仍然由湖仓表处理。Python、DataFusion SQL、pgwire 和原生批量接口共用同一张表和同一套语义。

向量索引按 `(partition, hash bucket)` 分片，和 LakeSoul 的写入分桶一致。每个分片有独立的 IVF 质心、索引版本和回收边界；写入按 bucket 产出文件，索引按分片并行构建，查询时每个 reader 只处理自己需要的分片。

### 2.2 索引结构：IVF + RaBitQ 与流式构建

每个分片训练 `nlist` 个 IVF 质心（默认 256），查询探测最近的 `nprobe` 个簇（默认 64）。簇内向量先做旋转（默认 FhtKac），再编码成三部分：

- 1-bit 粗码：用于 FastScan 批量估算距离，按 32 个向量一组打包，方便 SIMD 计算；
- 扩展码：每个维度再提供 `total_bits - 1` 位精度（默认 `total_bits = 7`，支持 1–9），只对通过初步筛选的候选读取；
- 每个向量的校正因子：把量化编码还原成更可靠的距离估计。

`index-only` 排序直接使用量化距离，不读取原始向量列；`exact` 模式按候选主键回读原始向量后重新排序。原始向量始终保存在数据文件里，索引只保存主键、质心、编码和少量元数据。

索引段采用分段布局：核心区保存簇元数据、质心、主键、1-bit 粗码和校正因子；扩展区按固定 stride 保存扩展码和校验信息。查询只加载被探测到的簇。如果单段簇命中本地磁盘缓存，FastScan 粗码、主键、标量列和候选扩展码直接从本地文件的 mmap 读取；多段簇或未命中缓存时再整簇解码，正确性不依赖缓存状态。

构建索引分两遍流式读取。第一遍流式读取数据并做蓄水池采样，采样上限是 `nlist × sample_per_centroid`（默认每个质心 64 个样本）；第二遍继续流式读取，旋转向量、用分块 GEMM 分配到最近的质心、量化并写出索引段。分块计算避免一次性生成 `n × nlist` 的距离矩阵，采样也让 k-means 的训练规模不随分片行数线性增长；第二遍仍然会量化全部向量。固定种子下构建结果可复现，不同分片可以并行构建。

### 2.3 先提交数据，再补建索引

如果写入必须等索引更新完成，写延迟会受索引构建、合并和重训影响，索引失败也可能牵连写入。LakeSoul 的写路径只提交数据，索引由后台进程补建。

索引发布时，会在 PostgreSQL 中同时记录它基于哪次数据快照、覆盖哪些文件、分区版本和表结构信息。查询使用索引前会检查：表是否声明了向量索引且索引可用、这份覆盖记录是否与当前数据快照匹配、索引版本是否与当前表状态一致。任一条件不满足，查询就回退到精确扫描。

索引可用但数据已经继续提交、索引还没有覆盖新文件时，查询会混合两条路径：

```text
已覆盖文件：从索引召回候选主键
未覆盖文件：对当前数据精确计算距离

合并候选 → 按主键去重 → 应用删除和更新标记 → 执行过滤条件 → 取全局 top-k
```

这样索引落后不会漏掉新写入的行，也不会破坏删除和过滤语义；代价是落后时需要多读一些数据文件。索引落后是一个正常状态，不是故障。

索引的发布和回收也遵循原子提交协议。索引段先写到临时目录，再在同一个 PostgreSQL 事务中提交索引版本和上面的覆盖记录，并校验版本号；冲突时重新解析并重试。查询按提交版本固定索引并获取读租约，新提交不会影响正在执行的查询；回收旧索引需要等待读租约释放并经过一段宽限期。重建或删除索引时会更新版本号并对旧发布者做隔离，避免旧进程把已经删除的索引重新写回。

### 2.4 增量维护：只追加变化，按比例重建

持续 upsert / delete 时，每次重写整份索引的成本不可控。LakeSoul 用追加的方式维护索引：已发布的索引段保持不变，新增和更新的向量写入新的增量段，删除只记录主键和版本号，不改写历史段。查询时先按主键和版本保留每个主键的最新副本，再根据删除记录过滤掉已删除或已被更新覆盖的旧版本。

同一个簇的增量段积累到一定程度后，后台进程会在预算内把它们合并成一个段。合并不重读数据文件、不重新训练质心、不产生新一代索引，只替换被合并簇的索引段，其他簇保持不变，发布仍然是原子的。

是否需要全局重建由变更比例决定。后台进程记录自上次重建以来变更过的主键，并且这个记录不会被局部合并清空；当“变更主键数 / 存活主键数”超过阈值（默认 0.1）时，才重读有效数据文件、重新训练质心、发布新一代索引，并清空变更记录。维护成本跟随变化的比例，而不是表的绝对大小。

新旧两代索引通过一次原子提交切换。新查询使用新的索引版本，已经固定旧版本的查询继续通过读租约读取旧索引；旧索引在已被替换超过宽限期、且最后一个读租约释放后，才会被回收。

### 2.5 读取缓存：内存、本地磁盘和对象存储三级

一次向量查询会读取较多索引数据，瓶颈通常在于读了多少、读得多快、是否重复读，而不是距离计算本身。LakeSoul 用三级缓存组织读取路径：

- **内存缓存**：保存已探测簇的查询元数据，以及当前数据/索引版本的解析结果。单段簇命中本地磁盘缓存时，索引粗码、主键、标量列和候选扩展码直接从本地文件的 mmap 按需读取，不复制进内存缓存。
- **本地磁盘缓存**：位于 `LAKESOUL_CACHE_PATH` 下，分为索引段缓存、`exact` 重排的解码块缓存和普通数据页缓存，各自有独立的容量预算。索引段是不可变文件，缓存未命中时从对象存储拉取并校验后写入本地。
- **对象存储**：`_vector_index/` 和数据文件是唯一事实源，不依赖缓存保证正确性。

缓存只保存已发布、不可变的数据和解析结果，不保存可变状态。行是否可见、是否被删除、是否通过过滤条件，始终由 PostgreSQL 中的提交元数据和表快照决定。缓存未命中、淘汰、进程重启或切换对象存储只会增加读取和解码成本，不改变查询结果。

## 3. 性能实测：与 pgvector、FAISS IVFPQ 对比

测试在四个数据集上进行：SIFT-128（1.0M × 128，L2）、GIST-960（1.0M × 960，L2）、GloVe-200（1.18M × 200，IP，归一化）和 Deep-96（9.99M × 96，IP，归一化）。环境为 16 vCPU、约 60 GiB 内存、无 swap 的共享主机；LakeSoul 向量索引、pgvector IVFFlat、pgvector HNSW 和 FAISS IVFPQ 四种方法均为 4 路构建、16 路并发查询，并按相近 recall@100 选点。

| 指标 | LakeSoul 向量索引 | 对比结果 |
| --- | --- | --- |
| 构建时间 | 2.4–49.5 s | 比最快基线（FAISS IVFPQ 或 pgvector IVFFlat）快 3.2–8.1 倍，比 pgvector HNSW 快 46.8–100.9 倍 |
| 索引大小 | 151.7–1503.8 MiB | 与 FAISS IVFPQ 同量级（0.93–1.52 倍），比 pgvector IVFFlat 小 2.6–4.6 倍，比 HNSW 小 4.4–9.0 倍 |
| 查询 QPS | SIFT 2,290 / GIST 1,358 / GloVe 998 / Deep 873 | 是 FAISS IVFPQ 的 1.2–37.2 倍、pgvector IVFFlat 的 6.0–41.5 倍、pgvector HNSW 的 1.0–5.6 倍 |
| P99 延迟 | 0.55–2.41 ms | 在 3/4 数据集最低；Deep 上 FAISS IVFPQ 为 1.60 ms 略低于 LakeSoul 的 2.41 ms |

![LakeSoul 向量索引构建时间对比](lakesoul-vector-build-time.png)

![LakeSoul 向量索引查询 QPS 对比](lakesoul-vector-qps.png)

这组结果的核心不只是 IVF + RaBitQ 量化算法本身。索引段、分片、流式构建、索引覆盖记录、原子提交和对象存储上的三级缓存共同决定了索引能否在湖仓里长期运行：写入不需要等待索引，查询可以按覆盖范围使用索引，索引落后或缺失时自动回退精确路径，重建期间旧查询可以继续读取旧代。

## 4. 适用场景与边界

表内向量索引适合数据已经在湖仓里，检索需要跟随表的更新、版本、权限和 SQL 语义的场景：

- **企业知识库 / RAG**：文档、分块、embedding、租户与 ACL、文档版本在同一张表上，租户、分类、时间过滤与向量 top-k 在同一条 SQL 中完成。
- **Agent 长时记忆 / 多租户知识库**：写入只提交数据，索引后台补建；查询始终基于当前表快照，索引落后不会漏掉新记忆。
- **推荐与语义搜索**：embedding 生产、特征计算和在线召回复用同一张表，批处理评估与线上查询共享语义。
- **多模态 / 具身数据**：图像、视频、轨迹的向量与结构化元数据、文本放在同一张表，批处理和在线查询共享快照与权限。
- **数据平台语义检索**：表、列、文档和日志的 embedding 与 catalog、权限、版本同源，数据资产变化后索引跟随表更新。

更多文档：

- [向量检索快速开始](https://lakesoul-io.github.io/zh-Hans/docs/engine/vector-search/quickstart)
- [API 参考](https://lakesoul-io.github.io/zh-Hans/docs/engine/vector-search/api)
- [架构与缓存](https://lakesoul-io.github.io/zh-Hans/docs/engine/vector-search/architecture)
- [性能基准](https://lakesoul-io.github.io/zh-Hans/docs/engine/vector-search/benchmarks)
- [Upsert 与 Compaction](https://lakesoul-io.github.io/zh-Hans/docs/engine/vector-search/upsert-compaction)
