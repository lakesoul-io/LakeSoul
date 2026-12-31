---
sidebar_position: 15
---

# Elasticsearch 兼容 API 网关

LakeSoul 提供 `lakesoul-es-gateway`：一个小型 HTTP 服务，对外暴露检索类客户端使用的 Elasticsearch REST 接口，底层是带 Tantivy 全文索引与 IVF+RaBitQ 向量索引的 LakeSoul 表。客户端继续使用其 Elasticsearch 驱动，只需把地址指向网关：

- 关键词检索走文本索引，返回 BM25 分数；
- 向量检索走向量索引，使用余弦相似度；
- 文档写入、delete-by-query 与部分更新映射为 LakeSoul 的 upsert（merge-on-read + CDC tombstone），索引同步维护——写请求返回时文档即可检索。

索引需要在 TOML 配置中**预先声明**；网关在启动时完成建表，未声明的 index 会被拒绝。

## 快速开始

```bash
cargo build --release -p lakesoul-es-gateway
```

`lakesoul-es-gateway.toml`：

```toml
[server]
listen = "0.0.0.0:9200"
version = "8.19.6"        # GET / 上报；7.x 会让客户端仅使用关键词能力

[lakesoul]
namespace = "default"
warehouse_prefix = "s3://bucket/lakesoul"
# 也可通过环境变量提供 S3 凭据
# endpoint = "http://minio:9000"
# s3_bucket = "bucket"
# s3_access_key = "..."
# s3_secret_key = "..."

[defaults]
hash_bucket_num = 4
tokenizer = "jieba"
nprobe = 64

[[indexes]]
name = "my_index"          # Elasticsearch index 名
table = "my_docs"          # LakeSoul 表名（默认与 index 同名）
dim = 1536                 # embedding 维度；省略则仅关键词
```

```bash
export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified'
export LAKESOUL_PG_USERNAME=lakesoul_test
export LAKESOUL_PG_PASSWORD=lakesoul_test
./target/release/lakesoul-es-gateway --config lakesoul-es-gateway.toml
```

## 文档模型

每个文档使用固定 schema 存储：`content`（全文列）、`source_id`、`source_type`、`chunk_id`、`knowledge_id`、`knowledge_base_id`、`tag_id`、`embedding`、`is_enabled`、`is_recommended`。内部主键由网关生成，并以字符串 `_id` 返回。embedding 写入时做 L2 归一化，索引使用内积度量，因此索引相似度即余弦。

## 支持的接口

| 接口 | 行为 |
|------|------|
| `GET /` | 版本与集群信息；`version.number` 决定客户端方言（7.x 仅关键词，否则 v8）。 |
| `HEAD /{index}`、`PUT /{index}` | 已声明 index 存在；`PUT` 校验声明并忽略 `number_of_shards`/`number_of_replicas`。 |
| `GET /{index}/_mapping` | 固定 mapping，过滤字段均为 `keyword`。 |
| `POST /{index}/_doc`、`PUT /{index}/_doc/{id}/_create`、`PUT/POST /{index}/_doc/{id}` | 单文档 upsert。 |
| `POST /{index}/_bulk` | NDJSON `index`/`create` 动作（兼容 v7 带 `_id` 与 v8 服务端生成两种形式）。 |
| `POST /{index}/_delete_by_query` | `terms`/`term`/`bool` 过滤；命中的行改写为 CDC tombstone。 |
| `POST /{index}/_update_by_query` | 固定脚本：启停、打标签、移动知识库。 |
| `POST/GET /{index}/_search` | 关键词、向量与 filter-only 查询。 |
| `POST /{index}/_refresh` | 空操作：写入立即可见。 |

所有响应都带 `X-Elastic-Product: Elasticsearch`，错误使用 `{"error":{"type","reason"},"status"}` 结构。

## 检索语义

关键词检索（对 content 列的 `match`）按 BM25 返回带数值 `_score` 的命中，并在当前行上做精确校验，因此被更新或删除的文档不会漏出。

普通（不含显式语法）关键词查询使用**全语料 BM25 统计量**打分：网关收集各 shard 的文档数、平均字段长度与查询词的文档频率，再按合并后的统计量对每个命中行计算统一分数——即分布式检索引擎的 `dfs_query_then_fetch` 语义。因此排序不再依赖 hash bucket 数量：在同一批 20K 文档上实测，1 bucket 与 4 bucket 的 nDCG@10 与 Recall@100 完全一致。带显式语法（短语、`AND`/`OR`）的查询保留 shard 本地 BM25 统计量（显式语法没有跨 bucket 全局统计）；在单个 hash-bucket shard 内，多 split shard 会在读取时合成为一个 shard 级 searcher。在 mutation-backed 或排除主键的 shard 上，普通查询与 provider-aware 显式节点（term/phrase/boolean/boost）使用 live/排除感知统计；`PhrasePrefixQuery` 仍是 Tantivy 0.26 的上游例外，从 shard 级 inclusive searcher 语料打分（命中仍按 mutation/exclusion 过滤）。跨多个 hash bucket 时显式语法按设计保留 shard-local 统计，可能与单一全局索引不同。普通查询仍使用全语料 live 统计进行候选召回与重打分，并由网关按合并后的统计量对每个命中行计算统一分数。

当精确校验导致结果少于请求的 `size`（陈旧候选占满每 shard 预算）时，检索会以 4 倍候选预算重试，避免返回不足。RRF 融合由客户端完成。

`match` 查询还可以携带查询期分词器覆盖：

```json
{"query":{"bool":{"must":[{"match":{"content":{"query":"机器 学习","analyzer":"whitespace"}}}]}}}
```

文档仍按索引期分词器分析；覆盖只作用于**查询文本**，用于候选检索、精确校验与 BM25 打分。因此 `whitespace` 可以用空格分词去匹配 jieba 索引的中文语料。可选名称即索引分词器（`jieba`、`default`、`en_stem`、`whitespace`、`raw`）；未知分词器或与查询语法组合使用会返回 400；与索引期分词器相同的覆盖会被忽略。

`match` 查询可以请求 ES 高亮，响应中每个命中会带 `highlight` 对象，包含围绕查询词项的片段：

```json
{"query":{"bool":{"must":[{"match":{"content":"apple"}}]}},
 "highlight":{"fields":{"content":{}},"pre_tags":["<em>"],"post_tags":["</em>"]},
 "size":10}
```

片段取自 merge-on-read 之后的当前行文本，因此无需 `stored=true` 即可高亮——精确校验本就会读取该文本。
向量检索支持客户端发送的 `script_score` 形式：

```json
{"query":{"script_score":{
   "query":{"bool":{"filter":[{"term":{"knowledge_base_id":"kb1"}}]}},
   "script":{"source":"Math.max(cosineSimilarity(params.query_vector, 'embedding'), 0.0)",
             "params":{"query_vector":[0.1, 0.2]}},
   "min_score":0.5}},
 "size":10,"_source":{"excludes":["embedding"]}}
```

候选来自向量索引，网关对当前行重新计算精确余弦并 clamp 到 `[0, 1]`（与脚本的 `Math.max` 一致），`min_score` 过滤 clamp 后的分数。filter-only 查询（无评分子句）作为普通扫描执行并返回完整 `_source`，对应索引复制路径。

## 性能调参

每个 hash bucket 是独立的数据文件与索引 shard，因此 `hash_bucket_num` 是写入并行度与单请求开销之间的主要取舍。用同一批 20,000 篇 MS MARCO 文档、每批 500 条写入实测：

| Buckets | 批量写入 | 检索 p50 | 检索 QPS | Recall@100 |
|--------:|---------:|---------:|---------:|-----------:|
| 4 | 约 1,200 docs/s | 约 237 ms | 约 5 | 85.7% |
| 1 | 约 2,900 docs/s | 约 76 ms | 约 15 | 85.7% |

建议**每个分区从 1 个 bucket 起步**，只有并发写入需要更高并行度时再增加。其他参数：

- **`nprobe`**（向量，默认 64）——每个 shard 探测的聚类数；降低可减延迟，提高可增召回。
- **写路径索引 GC**——默认 `gc_grace_seconds = 3600` 时新写入不可能产生可回收文件，因此 GC 已摊销：默认每 16 次写入执行一次，可用 `LAKESOUL_INDEX_GC_EVERY` 调整（设为 `1` 恢复旧的每次写入都执行；grace 为 `0` 时始终每次执行）。
- **`index_build`**——始终为 `deferred`：写入只提交数据，由统一的 `lakesoul index_maintenance` 进程追平待处理的文本与向量 shard。shard 尚未追平时，检索会精确扫描尚未索引的数据文件（pending-tail），因此每次写入都立即可检索，代价是读取积压数据。在上述 20K 文档语料（1 bucket、每批 500 文档）中，deferred 写入约 12,900 docs/s，recall@100 与索引路径基线一致；存在积压时检索 p50 约 160 ms，后台追平后约 46 ms。该模式是 provision 时设置的表属性，固定为 `deferred`。
- **`index_maintenance_executor`**——由谁运行统一维护进程：`local`（默认）由网关监督一个 `lakesoul index_maintenance` 子进程；`external` 期望由运维独立部署；`off` 关闭自动追平。`index_maintenance_bin`（或 `LAKESOUL_INDEX_MAINTENANCE_BIN`）用于定位 `lakesoul` 可执行文件；默认网关使用其可执行文件同级的 `lakesoul`，其次在 `PATH` 中查找。本地子进程继承网关的 `LAKESOUL_PG_*` 元数据环境，`[lakesoul]` 的 warehouse/endpoint/S3 配置以 `LAKESOUL_WAREHOUSE` / `AWS_*` 转发给它。RBAC 部署中，`local` 子进程或外部 runner 必须以元数据表 owner 连接，才能消费仅限 owner 的 `public.text_maintenance_queue` 完成自动文本补建；`BYPASSRLS` 服务角色可以发布向量元数据，但不能消费该队列。旧 `index_build_interval_secs` 键为兼容配置而被接受但已忽略；调度由统一 runner 负责。
- **分阶段计时**——启动网关时设置 `LAKESOUL_ES_GATEWAY_TIMING=1` 与 `RUST_LOG=lakesoul_es_gateway::timing=info`，即可按请求打印写（`parse`、`upsert`）与检索（`files`、`resolve`、`lease`、`shard_search`、`fetch`、`verify`）各阶段耗时。

## 排序与聚合

`_search` 支持 Elasticsearch 的 `sort`，可对文档字段、`_score` 与 `_id` 排序：

```json
{"query":{"match_all":{}},
 "sort":[{"source_type":"desc"},{"chunk_id":{"order":"asc"}}],
 "size":10}
```

字段名简写与 `{"field":"asc"}` 表示升序，`_score` 默认降序。排序键相同时回退到主键；`missing: "_first"` / `"_last"`（默认）决定缺失该字段的文档排在前面还是后面，其余排序选项会被拒绝，避免响应与请求矛盾。排序使用当前行值、与 `_source` 投影无关，显式排序的每个命中都会带上解析后的 `sort` 值数组。

filter-only 路径会扫描全部匹配行，排序精确。`match` 或 `script_score` 只检索其相关性/ANN 候选预算，因此任何需要完整匹配集的排序（`_id`、文档字段、`_score` 升序）都会返回 400，而不是静默丢掉真正的 top 结果；`_score` 降序（即默认顺序）仍然可用。

`aggs`（或 `aggregations`）支持 `terms` 桶，以及 `avg`、`sum`、`min`、`max`、`value_count`、`cardinality` 与 `stats` 指标，`terms` 桶内还可以嵌套子聚合：

```json
{"query":{"match_all":{}},"size":0,
 "aggs":{
   "by_kb":{"terms":{"field":"knowledge_base_id","size":10,
                     "order":{"_count":"desc"}},
            "aggs":{"avg_type":{"avg":{"field":"source_type"}}}},
   "chunks":{"value_count":{"field":"chunk_id"}}}}
```

`terms` 桶默认取 10 个、按 `_count` 降序（`_key` 升序作为并列时的次序），响应包含 `doc_count_error_upper_bound: 0` 与 `sum_other_doc_count`；布尔键使用 Elasticsearch 的 `1`/`0` 加 `key_as_string` 形式。`terms.size` 必须是 1..=10000 的整数、`min_doc_count` 必须是非负整数，否则请求被拒绝；`avg`、`sum`、`min`、`max`、`stats` 要求数值字段，其他字段会被拒绝；`value_count`、`cardinality` 与 `terms` 对任意字段可用。聚合在 merge-on-read 校验后的匹配集上、分页（`from`/`size`）之前执行，因此 `size: 0` 只返回聚合。关键词与向量路径的匹配集是 shard 检索返回的候选预算（与返回命中受同一约束），filter-only 路径则扫描全部匹配行。

## 限制

- delete/update 通过表扫描解析过滤条件；只有主键有快速路径。
- 建索引时忽略 `number_of_shards`/`number_of_replicas`；分桶数与 `nprobe` 来自网关配置。
- 未实现鉴权与 RBAC。
- `sort` 与聚合仅支持上述子集：filter-only 查询可按 `_score`、`_id` 与文档字段排序，`match`/`script_score` 查询只接受 `_score` 降序（即默认顺序）；聚合支持 `terms` 及列出的指标。未实现自定义 `missing` 值、`search_after`、`histogram`、`date_histogram`、`range`、`filters` 与 pipeline 聚合，`terms` 桶会跳过缺失该字段的文档。
- 高亮支持 `fields`（内容列或 `*`）、`pre_tags`、`post_tags`、`fragment_size` 与 `number_of_fragments`；其余 ES 高亮选项（`encoder`、`fragmenter`、`require_field_match`、自定义每字段片段数）会被忽略。片段边界来自索引分词器，原文不做转义。
- `_search` 支持的查询子集为 `match`、`terms`、`term`、`bool.filter/must/must_not` 以及带 `cosineSimilarity` 的 `script_score`。

## 对接 WeKnora

[WeKnora](https://github.com/Tencent/WeKnora) 通过其 Elasticsearch v7/v8 向量库驱动访问网关，因此 `RETRIEVE_DRIVER=elasticsearch_v8`（或 `elasticsearch_v7`）无需改动客户端即可对接 LakeSoul。

1. **网关**——按 WeKnora 使用的 embedding 维度声明索引：

   ```toml
   [server]
   listen = "0.0.0.0:9200"        # 容器经 host.docker.internal 访问
   version = "8.19.6"

   [lakesoul]
   namespace = "default"
   provision_on_start = true

   [defaults]
   hash_bucket_num = 4
   tokenizer = "jieba"

   [[indexes]]
   name = "WeKnora"               # ELASTICSEARCH_INDEX
   table = "weknora_docs"
   path = "file:///data/weknora_docs"
   dim = 1024                     # 必须与 embedding 模型维度一致
   ```

2. **WeKnora `.env`**——把驱动指向网关并配置 embedding 模型（任意 OpenAI 兼容端点，如百炼）：

   ```sh
   RETRIEVE_DRIVER=elasticsearch_v8
   ELASTICSEARCH_ADDR=http://host.docker.internal:9200
   ELASTICSEARCH_INDEX=WeKnora

   EMBEDDING_PROVIDER=openai
   EMBEDDING_MODEL_NAME=text-embedding-v4
   EMBEDDING_BASE_URL=https://dashscope.aliyuncs.com/compatible-mode/v1
   EMBEDDING_API_KEY=sk-...

   # 若 Docker daemon 会给容器注入 HTTP(S)_PROXY，必须把网关排除：
   # 否则驱动发往 host.docker.internal 的请求会被代理拦截并返回 502。
   NO_PROXY=localhost,127.0.0.1,host.docker.internal,.aliyuncs.com
   no_proxy=localhost,127.0.0.1,host.docker.internal,.aliyuncs.com
   ```

   宿主 80 端口被占用时需给 `FRONTEND_PORT` 指定空闲端口。

3. **API 流程**——创建与网关 `dim` 相同维度的 embedding 模型，用它创建知识库，上传文档后检索：

   ```sh
   curl -X POST "$WEKNORA/api/v1/models" -H "Authorization: Bearer $TOKEN"      -d '{"name":"text-embedding-v4","type":"Embedding","source":"remote",
          "parameters":{"base_url":"https://dashscope.aliyuncs.com/compatible-mode/v1",
                        "api_key":"sk-...","provider":"aliyun",
                        "embedding_parameters":{"dimension":1024}}}'
   curl -X POST "$WEKNORA/api/v1/knowledge-bases" -H "Authorization: Bearer $TOKEN"      -d '{"name":"docs","embedding_model_id":"<model id>"}'
   curl -X POST "$WEKNORA/api/v1/knowledge-search" -H "Authorization: Bearer $TOKEN"      -d '{"query":"全文检索","knowledge_base_id":"<kb id>"}'
   ```

   检索响应融合关键词（BM25）与向量（script_score）两路结果，二者都经网关访问同一张 LakeSoul 表。

### 驱动回放工具

`script/weknora-es-harness/` 用相同的 Go 客户端回放驱动的请求序列，无需部署 WeKnora：

```sh
go run ./script/weknora-es-harness --client v8 --addr http://127.0.0.1:9200     --index WeKnora --dim 1024
go run ./script/weknora-es-harness --client v7 --addr http://127.0.0.1:9200     --index WeKnora --dim 1024
```

覆盖版本握手、按 mapping 判定 `.keyword`、单条/批量写入、关键词与向量检索、四个固定 `update_by_query` 脚本、索引拷贝分页与 `delete_by_query`，并断言驱动会解引用的响应字段（`_score`、`total == updated`、无冲突与失败）。

### WeKnora v0.8.0 已知问题

- **未加限幅的 `script_score`**：v0.8.0 镜像发送的是 `cosineSimilarity(params.query_vector, 'embedding')`，没有当前 `main` 分支的 `Math.max(..., 0.0)` 包裹。网关两种写法都接受，并按 `[0,1]` 限幅。
- **`CopyIndices` 丢失 `is_enabled`**：v0.8.0 的拷贝路径构造文档时未带 `is_enabled`，因此 `reuse_vectors` 迁移与知识库克隆的数据会以**禁用**状态落库并被检索过滤掉——在真实 Elasticsearch 上同样如此。迁移请使用 `mode=reparse`；克隆库的 chunk 需要在上游修复前手动重新启用。
