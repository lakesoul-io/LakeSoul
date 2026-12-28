---
sidebar_position: 8
---

# Text Index Benchmark

LakeSoul's full-text search is built on an **inverted index** (Tantivy) that
is maintained asynchronously by the unified maintenance worker. Writes commit
data only; maintenance appends immutable index *deltas* (or `cdc_delta` splits
with a mutation chain for CDC tables) and compaction merges them into fresh
splits while removing superseded rows. A search reads per-split BM25 candidates,
merges them by primary key, filters stale rows through coverage/mutation proofs
or exact verification, and returns current matches. This page documents the
benchmark suite used to quantify that behaviour on real IR corpora, the results
obtained, and what each experiment tells us.

The benchmark is a self-contained Rust scenario runner
(`rust/lakesoul-datafusion/benches/text_index_bench.rs`) orchestrated by
`script/benchmark/text/run.sh`, with dataset preparation in
`script/benchmark/text/download.py`, figures in
`script/benchmark/text/plot.py` and the gateway scenario in
`script/benchmark/text/gateway_bench.py`.

> **Version note:** T1–T7 were run earlier on a local NVMe machine using
> 100K/2M-document subsets (32 cores). In 2026-12 we optimized primary-key
> column handling, the build delete path, and bundle upload, and re-measured the
> real end-to-end Python scan / DataFusion SQL path on MinIO (one shard in the
> main table plus a 4-bucket sensitivity check); see
> [T8](#t8--2026-12-end-to-end-retest-python-scan--datafusion-sql-minio).
> Because machine, corpus size, and access path differ, T1–T7 absolute latencies
> should not be compared directly with T8.
>
> **Historical scope:** T1–T8 were measured before the incremental
> CDC/mutation-chain maintenance and live BM25 statistics work. Several T8
> statements (CDC full rebuilds on every catch-up, per-shard-only ranking, and
> the old test counts) describe that earlier revision. For T9 and the current
> maintenance, ranking and compaction semantics, see the zh-Hans benchmark page
> and the architecture/index-management pages.

## What the benchmark answers

| # | Experiment | Question it answers |
|---|------------|---------------------|
| **T1** | Rebuild policy × update pattern | Do appends, same-key rewrites, deletes and topic drift degrade retrieval, and when does rebuilding the shard pay off? |
| **T2** | Fresh build | How do analyzer (`jieba` / `default` / `en_stem`), positions and stored text affect build speed, index size and quality?  How does the build scale to millions of documents? |
| **T3** | Rebuild trigger | When does the production drift trigger fire, and does drift predict quality loss? |
| **T4** | Search by index state | How do latency and recall differ between a fresh index, one with accumulated deltas, and one that has just been rebuilt, as the candidate count per shard is swept? |
| **T5** | Shard count | What does fanning the index out over more shards cost in build time and query latency? |
| **T6** | End-to-end DataFusion SQL | What do insert throughput and `text_match` + `text_score` query latency look like through the SQL path? |
| **T7** | End-to-end ES gateway | What do bulk write and `_search` look like over the Elasticsearch-compatible HTTP API? |
| **T8** | End-to-end retest (Python scan / DataFusion SQL) | After writing through the Python SDK and building indexes, what are the real end-to-end latency, QPS, build/RSS and consistency of Python ordered scan and DataFusion SQL? Old engine-level numbers are kept as an appendix. |

## Test environment

| Item | Value |
|------|-------|
| Machine | Linux, 32 CPU cores, 62 GB RAM, local NVMe SSD |
| Build | `cargo bench` release profile, 16 worker threads |
| Storage | local filesystem; table data as Parquet, one file per hash bucket |
| Tokenizer | `jieba` unless the experiment varies it |
| Index config | `with_positions = true`, `stored = false` |
| Search | BM25, global top-k by score, exact verification on, 100 candidates per shard |
| Metric | nDCG@10, Recall@100, MRR@10 against the dataset qrels; Recall@10 against the exact single-index BM25 baseline |
| Seed | 42 (fixed; the workload is deterministic) |

### Datasets

| Dataset | Documents | Judged queries | Role |
|---------|----------:|---------------:|------|
| SciFact (BEIR) | 5,183 | 339 | smoke test (`run.sh quick`) |
| MS MARCO | 8.8M | 7,437 dev | main English benchmark; subsets of 100K/300K/1M/2M documents |
| T2Retrieval | 118,605 | 22,812 dev | Chinese benchmark (first 100K documents) |

The datasets are normalized into `corpus.jsonl` / `queries.jsonl` /
`qrels.tsv` by `download.py`, which streams the MTEB mirrors; the Rust
harness itself never touches the network.  The harness restricts the qrels
to documents inside the loaded subset and evaluates only queries that have
at least one judged document there, so the metrics stay meaningful on
subsets (in the MS MARCO 100K subset, 34 queries are judged).

## How the benchmark works

### Workload

The incremental experiments use **100,000 base documents** and **10 update
rounds of 10,000 documents**.  Each round writes its documents as a LakeSoul
data file and then calls the production `auto_build_text_index` policy with
the new file plus the table's active files, exactly as a write commit does.

### Update patterns

| Pattern | Description |
|---------|-------------|
| `append` | New primary keys — the corpus grows. |
| `rewrite` | Existing primary keys rewritten with new text — the corpus stays the same size, the index accumulates new versions. |
| `delete` | Previously written documents are deleted (CDC tombstones) — the corpus shrinks. |
| `topic-shift` | New documents sampled from a different part of the corpus — the vocabulary shifts away from the queries. |

### Rebuild policies

| Policy | Behaviour |
|--------|-----------|
| `none` | Incremental deltas only (`rebuild_mode: "none"`). |
| `auto@r` | Production policy: rebuild a shard when its `delta / base` documents ratio exceeds `max_delta_ratio = r`. |
| `periodic (3)` | Incremental, with a forced rebuild every 3 rounds. |
| `always` | Forced rebuild every round (upper bound on cost). |

`periodic` and `always` are expressed through the same
`auto_build_text_index` call with a tiny `max_delta_ratio`, so no separate
code path is measured.

### Metrics

- **nDCG@10 / MRR@10 / Recall@100** — retrieval quality against the dataset
  qrels of the current live rows.
- **Recall@10 vs exact BM25** — agreement between what the index retrieved
  and an exact single-index BM25 over the same live rows; a value below 100%
  isolates candidate loss, a value of 100% means the index order equals the
  exact BM25 order.
- **p50 / p95 / p99, QPS** — query latency through the production scan path.
- **build / update time** — wall time of a fresh build, of one incremental
  index update, and of a rebuild; **docs/s** normalizes it.
- **peak RSS** — process peak memory (`VmHWM`).
- **bytes/doc and index size** — bundle bytes under `_text_index/`.
- **drift signal** — `delta / base` document ratio of the shard catalog.
- **dropped stale** — candidates dropped by the exact verification pass.

## Results

### T1 — rebuild policy vs update pattern

**Goal.** Find out whether an incrementally maintained text index loses
quality as versions accumulate, and whether a cheaper policy can replace
rebuilding.

**Method.** 100K base + 10 × 10K updates, quality measured every round
against the qrels (`recall@10` vs exact BM25 and nDCG@10).

| Policy | Rebuilds | Index update (total) | Min recall@10 vs BM25 | Final nDCG@10 | Final recall@100 | Index size |
|--------|---------:|---------------------:|----------------------:|--------------:|-----------------:|-----------:|
| `none` | 0 | 1.3 s | 100.0% | 0.350 | 82.4% | 34 MB |
| `auto@1.0` | 0 | 1.2 s | 100.0% | 0.350 | 82.4% | 34 MB |
| `auto@2.0` | 0 | 1.3 s | 100.0% | 0.350 | 82.4% | 34 MB |
| `auto@0.5` | 1 | 3.6 s | 100.0% | 0.337 | 82.4% | 56 MB |
| `auto@0.25` | 2 | 7.7 s | 100.0% | 0.336 | 82.4% | 77 MB |
| `periodic (3)` | 3 | 9.2 s | 100.0% | 0.336 | 82.4% | 98 MB |
| `always` | 5 | 13.5 s | 100.0% | 0.336 | 82.4% | 141 MB |

Ten write rounds of 10K documents cost **~1.3 s** of incremental index
maintenance in total; a rebuild costs ~2.5 s and 33 MB.  Rebuilding does
**not** improve retrieval quality: the incremental index keeps the exact
BM25 order (100% recall@10 vs the exact baseline), because verification
re-checks every candidate against the current text.  The policy default
`auto@1.0` never fires in this workload and pays nothing; the aggressive
policies add 3–10× the maintenance cost and 2–4× the disk for a slightly
lower nDCG@10 — rebuilding the corpus loses the better document statistics
of the larger index.

**Update pattern (auto@1.0):**

| Pattern | Rebuilds | Index update (total) | Min recall@10 vs BM25 | Final nDCG@10 | Final recall@100 | Index size |
|---------|---------:|---------------------:|----------------------:|--------------:|-----------------:|-----------:|
| `append` | 0 | 1.2 s | 100.0% | 0.350 | 82.4% | 34 MB |
| `rewrite` | 0 | 1.2 s | 100.0% | 0.378 | 82.4% | 34 MB |
| `topic-shift` | 0 | 1.2 s | 100.0% | 0.350 | 82.4% | 34 MB |
| `delete` | 0 | 0.0 s | 90.6% | 0.644 | 82.4% | 33 MB |

Appends, same-key rewrites and topic drift never lose a candidate.
The delete pattern is the only one that dips (90.6% in the last round,
where 90% of the corpus had been deleted and ~89 of every query's 100
candidates were stale versions that verification dropped); a rebuild after
bulk deletes removes those entries and restores full candidate headroom.
Note that nDCG rises as the corpus shrinks — BM25 simply gets easier with
fewer distractors.

![T1 policy recall and cost](/img/text-benchmark/t1_msmarco_policy_recall_cost.png)

### T2 — fresh build

**Analyzer, positions and stored text (MS MARCO 100K):**

| Tokenizer | Positions | Stored | Build docs/s | Bytes/doc | Build time | nDCG@10 | Recall@100 | p50 |
|-----------|-----------|--------|-------------:|----------:|-----------:|--------:|-----------:|----:|
| `jieba` | yes | no | 39,921 | 343.2 | 2.5 s | 0.350 | 82.4% | 8.1 ms |
| `jieba` | no | no | 44,526 | 227.1 | 2.2 s | 0.350 | 82.4% | 9.2 ms |
| `jieba` | yes | yes | 34,496 | 535.1 | 2.9 s | 0.350 | 82.4% | 8.0 ms |
| `default` | yes | no | 93,087 | 269.7 | 1.1 s | 0.354 | 85.3% | 7.3 ms |
| `default` | no | no | 79,027 | 215.9 | 1.3 s | 0.354 | 85.3% | 7.5 ms |
| `en_stem` | yes | no | 44,747 | 261.3 | 2.2 s | **0.368** | 82.4% | 8.4 ms |
| `en_stem` | no | no | 48,904 | 208.5 | 2.0 s | **0.368** | 82.4% | 8.4 ms |

- `en_stem` gives the best English quality (nDCG 0.368 vs 0.354 for
  `default` and 0.350 for `jieba`), for 30–50% slower builds than `default`.
- **Positions** cost 15–30% of index size and support phrase queries; they
  can be disabled when only term matching is needed.
- **Stored** costs ~190 bytes/document and buys nothing for the search path
  (the reader takes the text from the data files for verification); keep it
  off unless a client reads the stored text from the index directly.
- `jieba` on English text pays segmentation cost without quality gain —
  choose the analyzer per language.

**Chinese (T2Retrieval, first 100K documents):**

| Tokenizer | Build time | Docs/s | Bytes/doc | nDCG@10 | Recall@100 | p50 | QPS |
|-----------|-----------:|-------:|----------:|--------:|-----------:|----:|----:|
| `jieba` | 20.1 s | 4,968 | 2,497 | **0.642** | **80.5%** | 29.9 ms | 30 |
| `default` | 42.4 s | 2,356 | 2,760 | 0.016 | 1.6% | 0.9 ms | 397 |

Chinese requires `jieba`: the `default` analyzer keeps a whole Chinese run
as a single token, so it matches almost nothing (and is faster only because
those huge tokens are cheap to index and search).

**Scaling (MS MARCO, `jieba` + positions):**

| Docs | Build time | Docs/s | Data write | Bytes/doc | Index size | Peak RSS | nDCG@10 | Recall@100 | p50 | QPS |
|-----:|-----------:|-------:|-----------:|----------:|-----------:|---------:|--------:|-----------:|----:|----:|
| 100,000 | 2.5 s | 39,921 | 0.3 s | 343.2 | 33 MB | 552 MB | 0.350 | 82.4% | 8.1 ms | 94 |
| 300,000 | 9.0 s | 33,262 | 0.8 s | 338.8 | 97 MB | 1.3 GB | 0.279 | 76.5% | 9.7 ms | 72 |
| 1,000,000 | 30.3 s | 32,953 | 1.9 s | 334.4 | 319 MB | 3.4 GB | 0.202 | 67.6% | 12.1 ms | 45 |
| 2,000,000 | 63.3 s | 31,605 | 3.6 s | 332.7 | 635 MB | 6.9 GB | 0.190 | 58.8% | 17.1 ms | 26 |

The index stays slightly above 300 bytes/document (a third of the raw
Parquet text); build time and memory grow linearly (2M documents build in
63 s with 6.9 GB peak RSS).  Search latency doubles from 100K to 2M
documents.  Quality decreases with corpus size because MS MARCO qrels are
sparse relative to the larger document pool — the index is not losing
candidates (recall@10 vs the exact BM25 baseline stays 100%).

![T2 parameter matrix](/img/text-benchmark/t2_params_matrix.png)

![T2 build scaling](/img/text-benchmark/t2_msmarco_scaling.png)

### T3 — rebuild trigger

**Goal.** When does the production drift signal fire, and does it predict
quality loss?

| Pattern | First round with `delta/base >= 1.0` | Rebuild round |
|---------|-------------------------------------:|--------------:|
| `append` | 10 | — |
| `rewrite` | 10 | — |
| `topic-shift` | 10 | — |

With 10% growth per round, the **write-volume** ratio reaches 1.0 only at
round 10 (the shard holds 100K base and 100K delta documents) and the run
ends before the next write pushes it above the default threshold.  The
ratio counts written documents, so `rewrite` and `delete` accumulate it the
same way even though the live corpus does not grow, and `topic-shift`
changes vocabulary but not the ratio at all.  For the text index this
signal is therefore a **cost heuristic** (it bounds delta build work), not
a quality alarm: the exact verification pass keeps retrieval quality
independent of how stale the index is.

![T3 drift and rebuild](/img/text-benchmark/t3_msmarco_trigger.png)

### T4 — search by index state

**Goal.** Measure the read path against a fresh index, an index with three
rounds of deltas, and a just-rebuilt index, sweeping the candidate count
per shard.

The three states hold 130,000 live documents: `fresh` (index built once),
`delta` (100K base + 30K appended, 7 splits), `rebuilt` (the same data
after a production rebuild, 1 split).

| State | Candidates/shard | Recall@10 vs exact BM25 | Recall@100 | p50 | QPS | Verify |
|-------|-----------------:|------------------------:|-----------:|----:|----:|-------:|
| fresh | 10 | 100.0% | 61.8% | 4.7 ms | 196 | 3.3 ms |
| fresh | 20 | 100.0% | 73.5% | 4.5 ms | 220 | 3.3 ms |
| fresh | 40 | 100.0% | 73.5% | 5.2 ms | 186 | 3.8 ms |
| fresh | **100** | 100.0% | 82.4% | 8.2 ms | 126 | 5.7 ms |
| fresh | 200 | 100.0% | 82.4% | 12.5 ms | 82 | 9.1 ms |
| delta | 10 | 100.0% | 61.8% | 4.5 ms | 196 | 3.0 ms |
| delta | 100 | 100.0% | 82.4% | 8.5 ms | 114 | 5.7 ms |
| delta | 200 | 100.0% | 82.4% | 13.0 ms | 74 | 8.3 ms |
| rebuilt | 10 | 100.0% | 58.8% | 5.0 ms | 188 | 3.3 ms |
| rebuilt | 100 | 100.0% | 82.4% | 8.5 ms | 117 | 6.0 ms |
| rebuilt | 200 | 100.0% | 82.4% | 16.7 ms | 64 | 11.3 ms |
| fresh, no verify | 100 | 100.0% | 82.4% | **2.6 ms** | 335 | — |

- The index order equals the exact BM25 order at **any** candidate count
  (recall@10 vs exact BM25 is 100% even at 10 candidates): BM25 ranking is
  local enough that a per-split top-k merge reproduces it.
- Recall@100 saturates at ~100 candidates, which is exactly the production
  default; 200 candidates buy nothing and cost ~50% more latency.
- Verification costs 3–6 ms per query (it rebuilds a tiny in-memory index
  over the scanned candidate rows) but keeps stale index entries invisible;
  without it the query is 3× faster.  Disable it only when stale hits are
  acceptable.
- Fully rebuilt is **not faster to search** than a fresh or delta index
  (slightly slower here): a rebuilt single split is not measurably faster to
  search than several delta splits — the reason to rebuild is compacting
  the index and dropping deleted entries, not query speed.

![T4 index states](/img/text-benchmark/t4_msmarco_search_states.png)

![T4 verification cost](/img/text-benchmark/t4_msmarco_verify_cost.png)

### T5 — shard count

**Goal.** Measure build and search when the same 100K documents are spread
over 1, 4, 16 and 64 shards (hash buckets), with 100 candidates per shard.

| Shards | Build time | Docs/s | Index size | Splits | nDCG@10 | Recall@100 | p50 | QPS |
|-------:|-----------:|-------:|-----------:|-------:|--------:|-----------:|----:|----:|
| 1 | 2.8 s | 36,163 | 33 MB | 1 | 0.350 | 82.4% | 9.6 ms | 100 |
| 4 | 2.9 s | 34,903 | 37 MB | 4 | 0.352 | 82.4% | 21.1 ms | 44 |
| 16 | 4.2 s | 24,049 | 41 MB | 16 | 0.314 | 82.4% | 67.9 ms | 14 |
| 64 | 22.9 s | 4,371 | 45 MB | 64 | 0.319 | 82.4% | 236.8 ms | 4 |

Query latency grows almost linearly with the number of shards — every shard
is searched and its candidates fetched and verified, and the candidate
budget multiplies (100 per shard).  Build throughput collapses at 64 shards
because each shard has its own writer and Tantivy indexing overhead is
per-split.  Per-split BM25 statistics also make the merged ranking slightly
approximate (nDCG 0.314–0.352 against 0.350 for a single shard).  Use as
few shards as the write parallelism requires; sharding is not a way to make
search faster.

![T5 shard count](/img/text-benchmark/t5_msmarco_shards.png)

### T6 — end-to-end DataFusion SQL

**Goal.** Run the production write and query path through Spark-style SQL:
`INSERT` base and incremental batches, then
`SELECT ... WHERE text_match(content, '...') ORDER BY text_score(content, '...') DESC LIMIT 10`
with the index declared through the `text_index_columns` table option.

| Measurement | Value |
|-------------|-------|
| Base insert (100K rows) | 3.4 s (29,101 rows/s) |
| Incremental insert (10K rows) | 0.16 s / 0.14 s |
| Query p50 / QPS | 117.7 ms / 8.4 |
| nDCG@10 / Recall@100 | 0.350 / 82.4% |
| Index used by the planner | yes (`EXPLAIN` checked) |

The SQL path delivers the same quality as the scan API, but ~14× the
latency (117 ms vs 8 ms) because each query goes through the full
DataFusion plan and batch pipeline rather than the direct candidate path of
the scan API.  Latency-sensitive clients should use the scan API for scoring
and the SQL path for filtering/joins.

![T6 SQL](/img/text-benchmark/t6_sql.png)

### T7 — ES-compatible gateway

**Goal.** Drive the Elasticsearch-compatible gateway over HTTP: bulk-write
20K MS MARCO documents, run `match` searches, then two rewrite rounds of
2,000 documents and re-measure.

| Measurement | Value |
|-------------|-------|
| Bulk write | 1,161 docs/s (20,000 in 17.2 s) |
| Search p50 / QPS | 347 ms / 3.3 |
| nDCG@10 / Recall@100 | 0.604 / 85.7% |
| Rewrite round 1 | 2,000 docs at 1,271 docs/s; quality unchanged |
| Rewrite round 2 | 2,000 docs at 1,240 docs/s; quality unchanged |

A later gateway optimization pass re-measured the same 20K/4-bucket
setup at 1.0-1.2K docs/s bulk and ~0.42 s search p50 (run-to-run
variance); the one-bucket configuration documented in the
[gateway performance tuning](/docs/connectors/elasticsearch-gateway#performance-tuning)
writes ~2.9K docs/s and answers at p50 ~76 ms; with the gateway's deferred index maintenance the same table writes ~12.9K docs/s and still answers at p50 ~46 ms once the background build catches up.  Quality matches the engine (the judged MS MARCO subset is small, so the
absolute nDCG is higher than on the full corpus).  Writes and searches both
pay the merge-on-read plus index-maintenance cost per HTTP request, and the
default 4-bucket layout multiplies search latency by the shard count; the
gateway is a compatibility layer for WeKnora-style clients, not a
latency-optimized endpoint.

![T7 gateway](/img/text-benchmark/t7_gateway.png)

### T8 — 2026-12 end-to-end retest: Python scan / DataFusion SQL (MinIO)

> **Scope:** the previous T8 called `lakesoul-text` `PreparedTextIndex` / `write_split` directly (crate-level harness), measuring only the index engine rather than production end-to-end latency. This version re-measures the real table path: the Python SDK streams data files to MinIO and calls `build_text_index()`; queries use Python ordered scan and DataFusion SQL over the same table and index. Query execution was then fixed and an exact-cover index-only fast path was enabled; engine-level numbers are kept in the appendix.

**Method:**

- Table data and `.split` objects are stored in real MinIO (bucket `lakesoul-text-bm25-bench`, prefix `rootcause-20261221/`).
- `hash_bucket_num=1`, matching the old single-index scope; SDK default is 4, covered by the 4-bucket check below.
- Build: Python `write_arrow` streams the corpus, then `build_text_index()` runs; write and index-build times are reported separately and peak RSS is `VmHWM`.
- Query: top-100; Python ordered scan uses `text_search_order_by=true`, `text_search_limit=100`, `columns=("id",)`; DataFusion SQL uses `SELECT id ... WHERE text_match(body, q) ORDER BY text_score(body, q) DESC LIMIT 100`. Both use candidate budget `max(10 × 100, 100) = 1000` per bucket; sequential single-thread queries; warmup 20; a fresh process per API; cgroup `CPUQuota=1600%` / `MemoryMax=48G` and jemalloc.
- Query sets: SciFact (300/300) and TREC-COVID (50/50) use all judged queries; T2Retrieval, MS MARCO and mMARCO use 100 evenly spaced queries (`stride:100/22812`, `stride:100/6980`, `stride:100/6980`), so their quality values describe the sample only.
- **At the time of T8**, the exact-cover index-only fast path applied when an ordered query projected only PK/score, one split covered every active file of the bucket, the index header matched the table analyzer configuration, there were no pending mutations and no extra filter; candidate PKs and BM25 scores were returned directly from the index. In SQL, projecting `text_score(...)` kept the text column in the scan projection and therefore used verification; the SQL timings above project only `id`, while the Python scan qualified with `columns=("id",)` or `columns=("id", "__lakesoul_text_score")`. For CDC tables the split also had to be built from CDC-visible rows (`cdc_visibility_complete=true`) with a matching `cdc_change_column`: CDC writes rebuilt the touched shard from the complete active snapshot, filtering delete tombstones after merge-on-read, and published a covered empty split when no rows remained. Legacy/delta/multi-split indexes, CDC splits built with another change column, lagging builds, payload projections and extra predicates used merge-on-read plus exact verification.

**Build (Python SDK, one shard, real MinIO):**

| Dataset | Docs | Data write (s) | Index build (s) | Total (s) | Peak build RSS (MiB) |
|---|---:|---:|---:|---:|---:|
| SciFact | 5,183 | 0.32 | 0.23 | 0.55 | 226.6 |
| TREC-COVID | 171,332 | 6.98 | 3.24 | 10.22 | 705.7 |
| T2Retrieval | 118,605 | 8.35 | 20.43 | 28.79 | 913.9 |
| MS MARCO | 8,841,823 | 92.18 | 94.14 | 186.32 | 6,204.5 |
| mMARCO | 8,841,823 | 96.77 | 239.99 | 336.76 | 5,536.4 |

**Query latency (top-100, one shard, fast path; after the query-syntax fix):**

| Dataset | Latency queries | Before scan p50 / QPS | Before SQL p50 / QPS | Final scan p50 / QPS | Final SQL p50 / QPS | Set/order match |
|---|---:|---|---|---|---|---:|
| SciFact | 300 all | 58.13 / 16.96 | 69.48 / 14.28 | **6.93 / 142.7** | **7.35 / 135.6** | 300/300 all |
| TREC-COVID | 50 all | 250.80 / 3.97 | 248.84 / 3.79 | **12.70 / 75.8** | **13.15 / 74.0** | 50/50 all |
| T2Retrieval | 100 sample | 536.08 / 1.84 | 531.11 / 1.86 | **7.94 / 120.4** | **8.10 / 120.7** | 100/100 all |
| MS MARCO | 100 sample | 1,761.83 / 0.57 | 1,598.55 / 0.62 | **19.69 / 42.3** | **20.30 / 41.5** | 100/100 all |
| mMARCO | 100 sample | 1,771.34 / 0.56 | 1,581.02 / 0.62 | **13.66 / 62.9** | **14.38 / 61.6** | 100/100 all |

T2Retrieval/MS MARCO/mMARCO latency uses the 100-query sample; the quality scores below use the full query sets.

**Quality (full query sets, after the query-syntax fix):**

| Dataset | Queries | nDCG@10 | MRR@10 | Recall@10 | Recall@100 | Best other method nDCG |
|---|---:|---:|---:|---:|---:|---|
| SciFact (1b) | 300 | **0.661084** | 0.627037 | 0.790944 | **0.889222** | bm25s 0.662213 (-0.0011); Recall@100 above all three baselines |
| SciFact (4b) | 300 | **0.660019** | 0.627249 | 0.785111 | 0.889222 | differs from 1b through per-shard BM25 statistics (T8 scope; current ordinary queries merge query-wide live statistics on mutation-backed shards) |
| TREC-COVID | 50 | **0.570176** | 0.810833 | 0.015966 | 0.097368 | Lucene 0.573483 (-0.0033); Tantivy 0.568486 (+0.0017) |
| T2Retrieval | 22,812 | **0.626140** | 0.777706 | 0.611616 | 0.790229 | bm25s 0.629801 (-0.0037); Tantivy 0.624300 (+0.0018) |
| MS MARCO | 6,980 | **0.220687** | 0.177003 | 0.368350 | 0.625251 | bm25s 0.222503 (-0.0018); Tantivy 0.221119 (-0.0004) |
| mMARCO | 6,980 | **0.146956** | 0.118067 | 0.246347 | 0.469210 | Lucene 0.153082 (-0.0061); Tantivy 0.142494 (+0.0045) |

**4-bucket check (SDK default):**

| Dataset | Before scan p50 | Before SQL p50 | Final scan p50 / QPS | Final SQL p50 / QPS | Set/order match |
|---|---:|---:|---|---|---:|
| SciFact 4b | 177.50 ms | 90.32 ms | **22.75 ms / 43.5** | **12.91 ms / 76.4** | 300/300 all |
| TREC-COVID 4b | 274.87 ms | 138.75 ms | not included in the fast-path retest | not included | - |

SciFact 4b quality is nDCG@10 0.660019 and Recall@100 0.889222.

**Intermediate check (after verification/SQL fixes, before index-only):** SciFact 1b was 27.79 / 31.23 ms, SciFact 4b 58.62 / 33.18 ms, TREC-COVID 295.06 / 286.13 ms and T2Retrieval 479.07 / 472.16 ms. Direct verification and SQL fixes removed part of the cost, but row reads still dominated; index-only reduced latency to the 8–20 ms range.

**Root causes and fixes:**

1. **Per-batch verification rebuilt a Tantivy index.** `matching_ids` called `matching_scores_with`, creating an in-memory writer, committing, and querying for each candidate batch. Natural-language queries are analyzer term ORs; plain queries now match tokens directly, while explicit Tantivy syntax keeps the parser path and reuses the analyzer. Ablation (1000 rows): SciFact 7.51 ms vs 30.49 ms, T2Retrieval 71.93 ms vs 192.72 ms, with identical IDs.
2. **Row reads and candidate budget dominated.** Before the fast path, a TREC-COVID stage profile showed `read_ms` around 270–295 ms, verification 0.8–29 ms and sorting < 0.5 ms. Faster verification alone cannot approach engine-level latency; row reads must be removed.
3. **SQL residual `text_match` used the wrong analyzer.** The residual `FilterExec` called 2-argument `text_match` with the default `jieba` tokenizer while the table used `default`. Nine SciFact queries containing `-`/`+` returned fewer rows (the same query matched 1046 rows with the 2-argument UDF and 1174 with the table analyzer). The logical pushdown rule now rewrites the residual predicate to the table analyzer and drops the duplicate `FilterExec` when it is the only exact `text_match`.
4. **SQL projection was ignored.** The text scan returned `id, body` for `SELECT id`; projection is now honoured and covered by a regression test.
5. **Python metadata pool and lease lifetime.** The process-wide catalog previously initialised its bb8 pool on each query's temporary Tokio runtime; after an empty result the runtime could be destroyed, timing out later queries. The catalog now uses `GLOBAL_RUNTIME`. `OneReader`/sync readers enter `GLOBAL_RUNTIME` before dropping leases on normal reads, construction failures, `start()` failures, and stream teardown; the SQL text executor also drops readers under `GLOBAL_RUNTIME` after reading. Regression tests query the `index_lease` table to assert lease rows are removed.
6. **Missing trusted coverage proof.** The fast path is gated by exact file coverage, matching analyzer configuration, no pending mutations, and a CDC-visible build proof whose recorded change column matches the table for CDC tables. CDC full rebuilds now carry that proof, including covered empty splits for all-delete shards; legacy/incremental CDC indexes, CDC splits built with another change column, payload projections and extra filters still use verified row reads.
7. **Natural-language queries misclassified as explicit syntax (quality root cause).** The old `has_query_syntax` sent any query containing `-`, `+`, parentheses, a colon, `*`, etc. to QueryParser; the fix routes only explicit syntax forms through the parser. Evidence and full-query scores are below.

**Quality fix (2026-12-21):**

The old trigger rates were SciFact 131/300, TREC-COVID 40/50, T2Retrieval 144/22,812, MS MARCO 74/6,980 and mMARCO 24/6,980. Natural-language punctuation such as `COVID-19`, `0-dimensional`, `G-CSF`, `Ca2+`, `(SIDS)` and `16:9` was interpreted by QueryParser as negation, phrases or grouping, while bm25s/Tantivy/Lucene all analyze queries as term ORs. Plain-query diagnostics on the same index:

| Dataset | raw nDCG@10 | plain nDCG@10 | raw Recall@100 | plain Recall@100 |
|---|---:|---:|---:|---:|
| SciFact | 0.626916 | 0.661084 | 0.849222 | 0.889222 |
| TREC-COVID | 0.439940 | 0.568882 | 0.078649 | 0.097368 |
| T2Retrieval | 0.620504 | 0.624595 | 0.784722 | 0.789645 |

After the fix, natural-language punctuation is ordinary text; only quoted phrases, standalone `AND`/`OR`/`NOT`/`TO`, leading unary `+`/`-`, the `text:` field prefix, prefix/suffix wildcards, `~` fuzzy and `^` boost terms use QueryParser. The `jieba` analyzer was then fixed as well: `tantivy-jieba` emitted punctuation (`；`, `：`) and whitespace as tokens that inflated document lengths, while bm25s/Lucene keep only word characters. It now drops pure punctuation/whitespace tokens and renumbers positions contiguously (quoted Chinese phrases still require contiguous words). After rebuilding indexes, T2Retrieval nDCG@10 rose from 0.624185 to **0.626140** (above Tantivy 0.624300) and mMARCO from 0.142536 to **0.146956** (above Tantivy 0.142494). The remaining ~0.003/0.006 gap to bm25s/Lucene on T2/mMARCO comes from jieba dictionary/segmentation differences (Python jieba, huaban jieba-analysis vs tantivy-jieba), not BM25 ranking. Explicit boolean syntax (`apple AND pie`, `(apple OR banana) AND pie`) keeps its QueryParser semantics and is covered by regression tests.

**Correctness and boundaries:**

- The query-syntax and `jieba` punctuation-filter fixes intentionally change rankings/document lengths for queries with natural-language punctuation, so SciFact/TREC/T2/mMARCO scores improve and per-query results differ from pre-fix; scan and SQL agree on sets and order 100% for all datasets (full queries for SciFact/TREC; samples for T2/MS/mMARCO; filtered T2/mMARCO 100/100).
- Fast-path performance was originally validated against pre-fast IDs query by query; fast and fallback paths now share the same index search and scoring, and fallback paths are covered by update, CDC, payload and mixed-bucket regressions.
- CDC fast path is covered by a multi-file insert/update/delete/reinsert regression: the rebuilt split spans every active file with `cdc_visibility_complete=true` and the recorded `cdc_change_column`, and both Python ordered scan and SQL (PK-only projection) report only visible rows while exercising the index-only fast path. SQL projections of `text_score(...)` stay on the verified path, and a parity regression checks their IDs and BM25 scores against the Python index-only results.
- CDC incremental maintenance is covered by a two-bucket regression: writing to one bucket rebuilds only the touched `(partition, bucket)` shard, from that shard's complete active file list, while untouched shards keep their split; a contract test verifies that per-config/partition failures are isolated and aggregated after every remaining pair is attempted. Another regression changes `lakesoul_cdc_change_column` on a CDC table: the old split no longer satisfies the fast-path identity, queries fall back to the exact scan until maintenance rebuilds the shard with the new column, and the recorded proof follows the new column.
- Partitioned CDC tables are covered by a two-partition regression: SQL materialises `dt` and honours `SELECT id, dt` projection, partition predicates prune to one partition, updates/deletes and a partition move (delete old + insert new) rebuild the visible per-partition splits, an all-deleted partition returns no stale rows and recovers after reinsert; Python ordered scans keep the per-partition fast path, while SQL partitioned scans use the verified path.
- `pytest tests/text -q`: 39 passed (covering ordered scans with arbitrary projections, explicit score projection, PK tie-break, explicit `text_search_order_by=false`, `to_arrow_dataset()`/`to_scan_config()` rejection, `index_lease` row cleanup, 1/2-bucket CDC insert/update/delete/reinsert, sparse CDC writes, all-delete empty-split fast path/recovery, touched-shard CDC rebuild, maintenance failure isolation, legacy-extension/old-spec compatibility, canonical CDC property parsing, Daft writes, ordered Daft scan, partitioned CDC tables, and Python fast-path BM25 score parity against SQL verified projections); Rust `text_search_tests`: 13 passed (including deferred CDC maintenance, covered empty split, CDC change-column proof invalidation and partitioned CDC SQL); `lakesoul-text`: 30 + 9 passed; `lakesoul-io`: lib 302 passed, 1 ignored, `io_contracts` 122 passed, 9 ignored (including the CDC builder base+incremental rejection).
- At the time of T8, CDC tables supported BM25 with an exact-cover fast path after the CDC-aware full rebuild. An all-delete CDC rebuild published a covered empty split and the fast path returned no rows; time-travel snapshots whose active files differed from the current index, legacy/other-change-column CDC splits, non-CDC shards with no split, SQL partitioned scans, payload projections and extra predicates used verified fallback. At that time extra predicates were evaluated after `LIMIT` and needed pushdown before top-k; the current SQL fast path evaluates residual predicates before `LIMIT` and supports incremental CDC `base + cdc_delta` maintenance. Large 4-bucket CDC runs were not benchmarked.
- With four buckets, SQL (12.91 ms) is faster than Python scan (22.75 ms) because SQL reads buckets in parallel while Python merges and sorts them after serial native reads.
- Quality scope: all query sets are full-query; latency scope: SciFact/TREC-COVID full-query, T2Retrieval/MS MARCO/mMARCO 100-query sample.

### T8 appendix — engine-level reference (old scope, not end-to-end)

Kept only to compare `lakesoul-text` engine-level optimizations; these numbers are **not** Python scan or DataFusion SQL end-to-end latency.

| Dataset | Old engine p50 (ms) | New engine p50 (ms) | Best p50 | Old QPS | New QPS | Best QPS | Old build (s) | New build (s) | New peak RSS (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| SciFact | 0.370 | 0.208 | 0.208 (bm25s) | 2,480 | 4,228 | 4,589 (bm25s) | 0.175 | 0.176 | 45.5 |
| TREC-COVID | 3.308 | 2.360 | 1.535 (bm25s) | 297 | 422 | 647 (bm25s) | 3.423 | 3.338 | 341.0 |
| T2Retrieval | 1.086 | 0.431 | 0.552 (Lucene) | 832 | 1,833 | 1,631 (Lucene) | 21.429 | 20.504 | 536.2 |
| MS MARCO | 55.024 | 5.122 | 5.149 (Lucene) | 17.1 | 117.0 | 137.6 (Lucene) | 130.016 | 98.097 | 5,317.7 |
| mMARCO | 43.903 | 3.847 | 3.669 (Lucene) | 21.6 | 163.1 | 197.3 (Lucene) | 292.685 | 244.726 | 5,203.7 |

The engine-level implementation and ablation (per-document `delete_term` made MS MARCO build 98.10 → 123.56 s and peak RSS 5,318 → 15,475 MiB; multi-segment was rejected, etc.) remain in `/home/zhibin/text_benchmarks/OPTIMIZED_RESULTS.md`; every latency and build number there is crate-level, not the end-to-end scope above.

## What the benchmark found

Two engine bugs surfaced while running the full matrix; both are fixed in
the same series as this page:

1. **Split build merge race.**  Building a 2M-document shard could fail
   with Tantivy's *"segments that were merged could not be found"*: the
   background merge policy retired segments between the id lookup and the
   forced merge.  Background merges are now disabled while a split is
   built, and the explicit merge sees a stable segment list.
2. **Chinese queries were parsed as phrases.**  Tantivy turns a
   whitespace-free literal into a phrase query when positions are indexed,
   so a Chinese sentence only matched documents containing that exact
   sentence.  T2Retrieval nDCG was 0.038 with almost no candidates;
   analyzing plain query text into OR-combined terms raised it to 0.642
   (recall@100 80.5%), matching an independent jieba BM25 baseline.
3. **Natural-language queries were misclassified as explicit syntax.** The old
   `has_query_syntax` sent any query containing `-`, `+`, parentheses, a colon
   or `*` to QueryParser, so `COVID-19`, `0-dimensional`, `G-CSF` and `(SIDS)`
   in SciFact/TREC-COVID were treated as negation/phrases/grouping and scored
   well below the other implementations. Since 2026-12-21 only explicit syntax
   forms use QueryParser and natural-language punctuation stays on the term-OR
   path; SciFact/TREC-COVID nDCG recovered from 0.6269/0.4399 to
   0.6611/0.5702 (see T8).

## Conclusions

- **Let the index accumulate deltas.** Text search quality does not decay
  with stale index entries because verification is exact; the production
  `auto@1.0` default rebuilds only under write volumes far beyond the
  measured workload and costs nothing when it does not fire.
- **Rebuild for disk, not for quality.** Rebuilds compact many small splits
  and remove deleted documents' entries (the delete pattern is the only one
  whose candidate headroom drops).  They do not make queries faster and
  slightly change nDCG through fresh statistics.
- **Pick the analyzer by language.** `en_stem` for English, `jieba` for
  Chinese (mandatory), and disable positions and stored text unless phrases
  or direct stored-text access are needed.
- **Keep shards few.** Latency grows ~linearly with shard count and
  per-split BM25 statistics make the global ranking approximate; start at
  1 shard per partition and shard only as write parallelism requires.
- **Candidate count 100 is the sweet spot.** Recall@100 saturates there;
  more candidates cost latency and buy nothing on these corpora.
- **Choose the end-to-end entry point from measurements.** The old claim that
  scan is always faster / SQL adds ~100 ms does not hold: with one shard,
  Python ordered scan and DataFusion SQL are in the same range; with four
  buckets SQL is faster (see T8). The HTTP gateway is a compatibility layer,
  not the lowest-latency path.
- **Query syntax determines small-set quality.** Natural-language punctuation
  (`-`, `+`, parentheses, colons, mid-token `*`) must stay on the term-OR path;
  only quoted phrases, standalone `AND`/`OR`/`NOT`/`TO`, leading unary `+`/`-`,
  the `text:` field prefix, prefix/suffix wildcards and `~`/`^` should use the
  parser. After the fix, SciFact/TREC-COVID nDCG@10 recovered from
  0.6269/0.4399 to **0.6611/0.5702**, matching bm25s/Tantivy/Lucene; the
  remaining ~0.005/0.011 gap to bm25s/Lucene on T2Retrieval/mMARCO comes from
  jieba implementation differences.

## Reproducing

```sh
# 1. Datasets (streamed from the Hugging Face MTEB mirrors once)
uv run --with datasets python script/benchmark/text/download.py scifact \
    --out ~/data/lakesoul-text-bench/scifact
uv run --with datasets python script/benchmark/text/download.py msmarco \
    --out ~/data/lakesoul-text-bench/msmarco-100000 --limit 100000

# 2. Scenario runner (needs PostgreSQL metadata)
LAKESOUL_PG_URL=... script/benchmark/text/run.sh quick   # SciFact smoke (T1-T6)
LAKESOUL_PG_URL=... script/benchmark/text/run.sh all     # full matrix (T1-T7)

# 3. Figures
uv run --with matplotlib python script/benchmark/text/plot.py \
    --results benchmark-results/text-<timestamp>
```

Useful scenario switches: `--scenario build|search|stream|trigger|sql`,
`--limit`, `--query-limit`, `--tokenizer`, `--no-positions`, `--stored`,
`--shards`, `--candidates`, `--candidate-sweep`, `--policy`,
`--max-delta-ratio`, `--drift`, `--rounds`, `--per-round`, `--work-dir`
(reuse a built table with `search`) and `--out` (JSON results).

## See also

- [Quickstart](quickstart.md), [API reference](api.md),
  [Configuration](configuration.md), and [Architecture and cache](architecture.md)
  for the interfaces and implementation behind T8.
- [Text search in Python/Daft](/docs/python/text-search) for
  the API, the SQL surface and the ranking functions.
- [ES-compatible gateway](/docs/connectors/elasticsearch-gateway) for the HTTP
  contract used by T7.
- [Vector index benchmark](/docs/engine/vector-search/benchmarks) for the analogous
  study of the ANN index (where stale candidates *do* cost recall).
