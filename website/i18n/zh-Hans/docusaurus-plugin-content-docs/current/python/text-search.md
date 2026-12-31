---
sidebar_position: 8
---

# 全文检索

LakeSoul 提供基于 **Tantivy** 的全文检索能力。索引与表数据存放在同一对象存储上，由后台维护 worker 异步构建与维护，可通过 scan API、Daft 或 DataFusion SQL 引擎进行检索。

由于行在写入索引之后可能被更新，索引中可能残留该行的旧版本。因此默认会在 merge-on-read 之后对**当前行**再做一次精确校验，返回的结果始终是真实命中的行。对于单个 split 覆盖 bucket 全部活动文件、analyzer 配置一致的有序 PK/score 查询，会启用精确覆盖快路径，直接由索引返回候选与分数。CDC 表在 split 由 CDC 可见行构建（merge-on-read 后过滤 delete 墓碑）时同样满足条件；自动 CDC 维护在 base proof 有效时追加增量 `cdc_delta` split 与 mutation 链，显式 CDC 构建以及 repair/compaction 重建会读取完整活动快照。旧格式/增量多 split 索引、payload 投影与额外过滤仍走精确校验。

Python SDK 支持：

- 建表时声明文本列；
- 通过 `write_arrow`、`write_daft`、`write_ray` 提交数据；写入不构建也不压缩任何二级索引，由统一的 `lakesoul index_maintenance` worker 异步更新索引并压缩漂移 shard；
- 通过 `table.scan()` 配合 `reader_options` 做精确全文过滤；
- 通过 `lakesoul.daft.text_search` 进行文本检索；
- 使用 `build_text_index()` 显式构建/重建索引。

## 建表时声明文本列

在 `create_table` 中传入 `text_index=` 即可声明一个或多个文本列。配置以 JSON 形式存储在 `text_index_columns` 表属性中。

```python
import pyarrow as pa
from lakesoul import LakeSoulCatalog

catalog = LakeSoulCatalog.from_env()

schema = pa.schema(
    [
        pa.field("id", pa.uint64(), False),
        pa.field("body", pa.string(), False),
    ]
)

table = catalog.create_table(
    "documents",
    path="s3://bucket/path/documents",
    schema=schema,
    primary_keys=["id"],
    hash_bucket_num=16,
    text_index=[
        {
            "column": "body",
            "tokenizer": "jieba",
        }
    ],
)
```

每个配置项支持以下字段：

| 字段 | 说明 | 默认值 |
|------|------|--------|
| `column` | 文本列名（必填） | - |
| `tokenizer` | 分词器：`"jieba"`、`"default"`、`"en_stem"`、`"whitespace"` 或 `"raw"` | `"jieba"` |
| `with_positions` | 记录词位置，支持短语查询；关闭可减小索引体积但失去短语能力 | `true` |
| `stored` | 同时存储原始文本（用于摘要/高亮，检索本身不需要） | `false` |
| `rebuild_mode` | 压缩策略：`"auto"` 在 shard 的历史增量超过压缩后的 base 时整体重建；`"none"` 只追加 delta split | `"auto"` |
| `max_delta_ratio` | 压缩触发阈值（shard 的 `delta_documents / base_documents`） | `1.0` |

`jieba` 是中文分词后再转小写，因此中英文混合文本按大小写不敏感匹配。其余为 Tantivy 内置分词器（`default` 按词边界切分并转小写，`en_stem` 额外做英文词干化）。

传入配置列表即可支持多个文本列，每个列会构建独立的索引。

配置在创建表时（写入任何元数据之前）就会完成校验：

- 表必须定义主键，且类型为 `UInt64` 或 `Int64`（索引以主键值作为检索结果）；
- 每个文本列必须存在，且类型为 `Utf8`、`LargeUtf8` 或 `Utf8View`；
- 分词器必须是受支持的名称；
- `rebuild_mode` 必须为 `"auto"` 或 `"none"`，且 `max_delta_ratio` 必须为正数。

也可以通过原始属性传入同样的配置：

```python
import json

table = catalog.create_table(
    "documents",
    path="s3://bucket/path/documents",
    schema=schema,
    primary_keys=["id"],
    properties={
        "text_index_columns": json.dumps(
            [{"column": "body", "tokenizer": "jieba", "with_positions": True}]
        )
    },
)
```

### 压缩策略（合并 delta split）

每次写入都会为每个 shard 追加一个 split；被覆盖或删除的旧行会一直留在旧 split 中，直到该 shard 被重建。以下两个字段控制这一行为：

- `rebuild_mode`：`"auto"`（默认）或 `"none"`。在 `"auto"` 模式下，某次写入的 delta 构建完成后，如果 `(total_documents - base_documents) / base_documents > max_delta_ratio`，该 shard 会从**全部**活跃数据文件重建为单个新 split；其中 base 是上一次重建产出的 split。设为 `"none"` 则只追加 delta。
- `max_delta_ratio`：触发阈值（默认 `1.0`，即"增量文档量与 base 相当"）。压缩按 base 大小摊还自身成本：写入量与 base 相当才触发下一次重建。

```python
text_index=[
    {
        "column": "body",
        "rebuild_mode": "auto",   # "auto"（默认）或 "none"
        "max_delta_ratio": 1.0,   # delta/base 超过该值时压缩
    }
]
```

旧 split 不影响正确性——精确校验会丢弃其中的行——重建则会把它们彻底移除：split 使用 Tantivy 的 `delete_term` 写入，因此新 split 中每个主键只保留最新版本。

## 延迟索引维护

Python 的所有写路径（`write_arrow`、`write_daft`、`write_ray`）都只提交数据，不构建也不压缩文本或向量索引 shard。自动维护延迟到统一的 `lakesoul index_maintenance` 后台 worker：它从 `public.text_maintenance_queue` 认领目标（若可用），追加 **delta** 或 **`cdc_delta`** split，在 delta/base 或 stale-key 比例触发时压缩 shard，在 analyzer/proof/chain 失败时重建，并清理旧 generation。重复追平是增量的；CDC 表在 base proof 有效时使用增量 `cdc_delta` 维护，而显式 CDC 构建与 repair/compaction 重建会读取完整活动快照。shard 尚未追平时，SQL 执行器查询可以回退到精确扫描或 pending-tail 混合路径；Python SDK 与 Daft 扫描有意不实现该回退，在无法证明索引覆盖或 analyzer 完整性时会带着维护提示 fail fast，而不会返回 partial pending-tail 结果。

自动文本维护使用仅限 owner 的 `public.text_maintenance_queue`：该队列已从 `PUBLIC` 以及 `base_super_admin_role`、`base_admin_role`、`base_user_role` 回收权限，因此必须由元数据表 owner（或等价 owner 角色）运行统一 worker 来完成文本追赶。V4000001 迁移会把队列所有权转交给元数据表 owner。租户仍可写入 text 类 `index_shard` / `index_commit` 账本行，显式 `build_text_index()` 在调用者的租户 session 中执行并维护这些行；向量类行仍归服务端所有。向量维护要求元数据表 owner 或 `BYPASSRLS` 服务角色（例如 `base_super_admin_role`，它拥有 `BYPASSRLS` 但不能读写文本队列）。见[工作空间与 RBAC](../operations/workspace-and-rbac.md#索引元数据与向量维护)。

```python
table.write_arrow(batch1)  # 只提交数据
table.write_arrow(batch2)  # 只提交数据
# 启动维护 worker（或调用 build_text_index()）发布索引
```

`auto_build_index` / `auto_build_vector_index` 仅为源码兼容保留，已无效果：

```python
table.write_arrow(batch, auto_build_index=False)   # 可传入；写入始终 deferred
table.write_daft(rows, auto_build_vector_index=False)  # 可传入；无效果
```

需要显式分布式追平时，`lakesoul.daft.index_build.build_index_daft(table, result)` 仍会对新文件运行 Daft actor-pool UDF 并压缩漂移 shard；正常写入不会调用它。也可以直接调用 `build_text_index()` 构建或重建索引，参数默认取自表属性，也可以显式覆盖：

```python
table.build_text_index()                          # 所有已配置列，参数取自表属性
table.build_text_index(column="body")             # 单个文本列
table.build_text_index(column="body", tokenizer="en_stem")
table.build_text_index(partition_desc="range=2024-01-01")
table.build_text_index(column="body", partitions={"range": "2024-01-01"})
```

传入 `rebuild=True` 会从头重建每个 shard——读取该 shard 的全部活跃数据文件生成一个全新 split，而不是追加 delta——这也是按需压缩的方式：

```python
table.build_text_index(rebuild=True)
```

## 通过 scan API 进行文本检索

通过 `reader_options` 触发文本检索。需要与 DataFusion SQL 一致的全局 BM25 top-k 时，设置 `text_search_order_by="true"` 和 `text_search_limit="k"`：

```python
matches = (
    table.scan(columns=("id",))
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_order_by": "true",   # 等价于 ORDER BY text_score DESC
            "text_search_limit": "10",        # 等价于 LIMIT 10
        }
    )
    .to_arrow_table()
)
print(matches.column("id").to_pylist())
```

该模式使用与 SQL `LIMIT 10` 相同的每 bucket 候选预算 `max(10 × 10, 100)`，按 BM25 降序（同分按主键升序）排序并截断到 `text_search_limit`；未显式设置 `text_search_scores=true` 时不输出内部分数列。

低层候选模式仍然可用（不排序，适合自定义合并）：

```python
candidates = (
    table.scan()
    .options(
        reader_options={
            "text_search_query": "quick fox",
            "text_search_top_k": "10",
        }
    )
    .to_arrow_table()
)
```

支持的 `reader_options`：

| 键 | 说明 | 默认值 |
|----|------|--------|
| `text_search_query` | 查询字符串（必填） | - |
| `text_search_column` | 要检索的文本列 | 表中只有一个文本列时自动推断 |
| `text_search_order_by` | `"true"` 时做全局 BM25 排序（同分按主键升序）；需要同时设置 `text_search_limit` | `false` |
| `text_search_limit` | 全局返回行数，语义同 SQL `LIMIT`；启用 `max(10 × limit, 100)` 的每 bucket 候选预算 | - |
| `text_search_top_k` | 每个 shard（bucket）的候选数量（低层候选模式） | 10 |
| `text_search_scores` | 在保留列 `__lakesoul_text_score` 中返回每一行的 BM25 分数；请求分数会同时启用精确校验 | `false` |
| `text_search_verify` | 对当前行执行精确校验 | `true` |

每个 bucket 的 reader 在各自的索引上检索并保留 top-`top_k` 候选；随后原生 reader 会在 merge-on-read 之后对所有候选按当前行文本做精确校验，因此被更新或删除的行不会漏出。低层模式下返回结果是候选中真实命中的行，数量上限为 `top_k × shard 数`，不保证全局顺序；排序模式则返回全局 top-k，支持 `to_arrow_table()`、`to_batches()`、`to_reader()` 和 `to_daft()`。设置 `text_search_scores=true` 可以在保留列 `__lakesoul_text_score` 中读出每行的 BM25 分数（由所属 bucket 的索引计算），`lakesoul.daft.text_search` 正是用它做全局排序。

文本列取自表属性，因此只有一个文本列时只需提供查询字符串；表中有多个文本列时需显式设置 `text_search_column`。

## 通过 Daft 进行文本检索

`lakesoul.daft.text_search` 将同样的候选扫描封装为惰性 Daft pipeline：

```python
from lakesoul.daft import text_search

df = text_search(
    table,                  # LakeSoulTable 或 LakeSoulScan
    "quick fox",            # 查询字符串
    top_k=10,               # 全局返回行数，按分数从高到低
    # column="body",        # 仅在存在多个索引列时需要
    # with_score=True,      # 同时返回 BM25 分数列
    extra_columns=["ts"],   # 额外返回的列
)

result = df.collect().to_arrow()
print(result.column("id").to_pylist())  # 分数最高者在前
```

`text_search` 接受表或已配置的 scan。传入 scan 时会保留其分区裁剪与运行时配置——例如只检索某个 range 分区。主键与文本列总会被读取。它返回全局 top-`top_k` 的真实命中行，按 BM25 分数从高到低：每个 Daft task 先在所属 bucket 的索引上取候选集（按 `top_k` 加 over-fetch，避免校验剔除后结果不足），原生 reader 对候选按当前行做精确校验，随后在 Daft 中按分数全局排序并截断到 `top_k`。未指定 `with_score=True` 时分数列会被移除。

普通 Daft 查询在每个 bucket 只有一个文本 shard 时会合并查询范围的 live BM25 统计量（否则使用原生默认值），因此在 mutation-backed shard 上跨 bucket 普通查询排序与 SQL/Python 一致。每个 bucket 内的多 split 在读取时合成为 shard 级 searcher，不再产生 per-split 排序漂移。在 mutation-backed 或排除主键的 shard 上，显式 term/phrase/boolean/boost 节点使用 live/排除感知统计；短 phrase-prefix BM25 仍使用 shard 级 inclusive searcher 语料（命中仍过滤）。跨 bucket 时显式语法按设计保留 shard 本地统计（无跨 bucket 全局统计），可能与单一全局索引不同。

需要自行合并逻辑的调用方仍可使用带 `reader_options` 的 `scan.to_daft()`。

## 通过 SQL 进行文本检索（DataFusion）

LakeSoul 的 DataFusion session 注册了布尔 UDF `text_match(column, query)`，因此文本检索也可用 SQL 表达：

```sql
SELECT id, body
FROM documents
WHERE text_match(body, 'quick fox')
LIMIT 10;
```

带有有限 `LIMIT` 时，planner 会把检索下推到文本索引（`EXPLAIN` 中可见 `LakeSoulTextSearchExec`），并在 scan 之上精确求值 `text_match` 谓词，从而剔除陈旧候选。没有 `LIMIT` 时不会做候选下推：查询回退为全表扫描，对每一行精确求值 `text_match`。

`ORDER BY text_score(column, query) DESC` 会启用相关性排序；scan 随后按 BM25 分数返回全局 top-`LIMIT` 行：

```sql
SELECT id, body
FROM documents
WHERE text_match(body, 'quick fox')
ORDER BY text_score(body, 'quick fox') DESC
LIMIT 10;
```

`text_score` 也可以投影到结果中，与 `text_match` 过滤条件和有限的 `LIMIT` 一起使用（分数来自同一次候选扫描）：

```sql
SELECT id, text_score(body, 'quick fox') AS score
FROM documents
WHERE text_match(body, 'quick fox')
ORDER BY text_score(body, 'quick fox') DESC
LIMIT 10;
```

也可以直接 `ORDER BY score DESC`（引用投影别名）。普通查询使用跨 shard 的查询范围 live BM25 统计量，ES 兼容网关使用同一份全语料 live 统计量重新打分。单个 hash-bucket shard 内的全部 split 在读取时合成为一个 shard 级 searcher。在 mutation-backed 或排除主键的 shard 上，普通查询使用 live/排除感知统计，显式 term/phrase/boolean/boost 节点也使用调用方传入或内部计算的 shard 级 live/排除感知统计，消除这些节点在 compaction 前后的分数漂移。Tantivy 0.26 的 `PhrasePrefixQuery` 是上游例外：它忽略外部统计 provider，直接从 searcher 打分，因此短 phrase-prefix BM25 仍使用 shard 级 inclusive searcher 语料（命中仍过滤）。跨多个 bucket 时显式 Tantivy 语法按设计保留 shard 本地统计（无跨 bucket 全局统计），可能与单一全局索引不同。

`text_match` 也可以用于没有文本索引的表，同样是全表扫描的精确谓词。多个 `text_match` 通过 `AND` 组合时，只有第一个会被下推为索引检索；其余仍会被精确求值。

普通查询文本会按索引分词器切分为词项并做 OR 组合（每个词项参与 BM25 打分），因此中文整句会按词匹配共享词项的文档，而不会被解析为一个精确短语。查询中的连字符、加号、括号、冒号等标点默认按普通文本处理，例如 `COVID-19`、`0-dimensional`、`Ca2+`、`(SIDS)`、`c++`、`8*13`。只有显式语法形式才使用 Tantivy 查询解析器：带引号的短语（`"quick fox"`，需要 `with_positions=true`）、独立的 `AND`/`OR`/`NOT`/`TO`、词首一元 `+`/`-`（如 `+apple`、`-banana`）、字段前缀 `text:`、前缀/后缀通配符（`appl*`、`*.xaml`）、模糊（`apple~1`）与权重（`apple^2`）。

## 查询语法与分词器

- 自然语言查询会用索引分词器切分为词项并做 OR 组合，因此中文整句按词匹配而非按短语匹配；嵌入词内或普通文本中的 `-`、`+`、括号、冒号、中间 `*`（如 `8*13`、`16:9`）不会被当成查询语法。
- 显式语法才使用 Tantivy 查询解析器：引号短语、独立大写 `AND`/`OR`/`NOT`/`TO`、词首一元 `+`/`-`、`text:` 字段前缀、词缀通配符、`~` 模糊和 `^` 权重。
- 括号本身不再自动触发语法解析；`(apple OR pie)` 这类分组会因内部的 `OR` 走查询解析器，`(SIDS)` 这类普通括号按文本标点处理。
- 带引号的短语按连续位置匹配，需要 `with_positions=true`（默认）。关闭位置后短语语法无法命中。
- 分词器由建表时的 `tokenizer` 决定：`jieba` 对中文分词、丢弃纯标点/空白 token 后转小写；`default`/`en_stem` 为 Tantivy 的词边界分词器。SQL/Daft 接口查询期不支持切换分词器——查询串始终与文本入库时的切分方式一致（ES 兼容网关的 `match` 查询可以传 `analyzer`）。
- `jieba` 现在只保留包含字母/数字/CJK 的 token，并把位置重排为连续词序；这样标点不会进入 BM25 文档长度或匹配，中文引号短语也只匹配连续词序列。旧版本构建的 jieba 索引仍可查询；重建索引后可获得更准确的文档长度与短语行为。

## 实现原理

- 每张表为每个文本列维护一份索引，路径为 `{table_path}/_text_index/{column}/{partition}/{bucket}/`。
- shard 标识为 `(partition_desc, hash_bucket_id)`：不同 range 分区的文件不会合并到同一个 shard，因此分区表每个分区各有一份索引。
- 一个 split 就是一份不可变的 Tantivy 索引，打包为单个对象（`{split_id}.split`）：Tantivy 文件之后紧跟 JSON footer，记录每个文件的偏移与 CRC。Reader 通过 L1/L2 缓存中的只读 bundle 打开 split，不解包。
- 检索先在一个多 split shard 内将全部 split segment 于读取时合成为一个 shard 级 Tantivy searcher（单 split 路径不变），由该 shard 计算 shard 级 BM25 top-k；跨 shard 的候选按主键合并（保留最高分）。reader 将候选主键注入为 `pk IN (...)` 过滤条件；随后校验阶段会在 merge-on-read 解析行版本、丢弃 CDC 删除墓碑之后，对每个候选的当前文本重新校验，最后返回结果。
- 每个候选的 BM25 分数会随候选一起传递，并附加到通过校验的行上，因此 `text_search_scores` 与 Daft 排序使用的正是筛选候选时的同一份分数。
- 索引维护在数据提交后异步执行：不阻塞、也不会导致数据写入失败；worker 构建或压缩失败时旧索引仍然可用，正确性不受影响，worker 会按退避重试。
- 索引目录随数据生命周期：自动 GC 会删除被取代超过 `gc_grace_seconds` 的 generation，并保留 `gc_keep_generations` 个 generation。

## 限制

- 变更（mutation-backed）shard 上的普通（非显式 Tantivy 语法）查询使用 live BM25 统计量：SQL 与多 bucket Python/Daft 查询合并查询范围的 live 统计量，原生有序扫描默认使用 shard live 统计量，ES 网关在候选召回与全语料重新打分时都使用 live 统计量。单个 hash-bucket shard 内的全部 split 在读取时合成为一个 shard 级 searcher。在 mutation-backed 或排除主键的 shard 上，普通查询使用 live/排除感知统计，显式 term/phrase/boolean/boost 节点也使用调用方传入或内部计算的 shard 级 live/排除感知统计，消除这些节点在 compaction 前后的分数漂移。Tantivy 0.26 的 `PhrasePrefixQuery` 是上游例外：它忽略外部统计 provider，直接从 searcher 打分，因此短 phrase-prefix BM25 仍使用 shard 级 inclusive searcher 语料（命中仍过滤）；少量短前缀残余也来自 per-segment `max_expansions`/并列截断。跨多个 bucket 时显式语法按设计保留 shard 本地统计（无跨 bucket 全局统计），可能与单一全局索引不同。
- SQL 中的 `text_score` 需要与 `text_match` 过滤条件和有限的 `LIMIT` 搭配；其他情形请通过 `text_search_scores` 或 Daft 的 `with_score=True` 读取分数。
- 存在多个文本列时必须显式指定 `text_search_column`/`column`。
- 短语查询需要 `with_positions=true`（默认）；关闭位置后仅支持词项/布尔查询。
- 所有写路径都不会构建或更新二级索引；请使用维护 worker 或 `build_text_index()`。
- 自动 CDC 维护在 base proof 有效时使用增量 `cdc_delta` split 加 mutation 链；显式 CDC 构建、proof/chain 失败与压缩会从全部活动文件重建 shard。旧格式/重叠 CDC 索引、活动文件集合与当前覆盖不一致的时间旅行快照，以及 pending 前缀会回退到精确校验；SQL 有序查询可以对未覆盖文件使用 pending-tail 混合路径。
- pending-tail 回退与宽 top-k 物化是 SQL 执行器能力；Python SDK 与 Daft 扫描有意不实现 pending-tail 回退，在无法证明索引覆盖或 analyzer 完整性时会带着维护提示 fail fast，不会返回 partial pending-tail 结果。表存在未覆盖文件时，请等待维护追平（或使用 SQL 有序查询）。
- 目前索引可从 Python SDK/Daft 与 DataFusion SQL 引擎访问；Spark/Flink 集成尚未暴露。

## 参见

- [文本索引 benchmark](../engine/full-text-search/benchmarks.md)：MS MARCO 与 T2Retrieval 上的构建、检索与增量维护实测，以及由此得到的分词器/shard/候选数建议。
- [ES 兼容网关](../connectors/elasticsearch-gateway.md)：以 WeKnora 的 Elasticsearch HTTP 契约对外提供同一套文本检索。
