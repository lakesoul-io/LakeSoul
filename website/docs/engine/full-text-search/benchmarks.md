---
sidebar_position: 8
---

# Text Index Benchmark

LakeSoul's full-text search is built on an **inverted index** (Tantivy) that
is maintained asynchronously by the unified maintenance worker. Writes commit
data only; maintenance appends immutable index *deltas* (or `cdc_delta` splits
with a mutation chain for CDC tables) and compaction merges them into fresh
splits while removing superseded rows. A search composes a multi-split shard's
segments into one shard-wide Tantivy `Index`/`Searcher` at read time (the
single-split path is unchanged), scores a shard-wide top-k, merges candidates
by primary key across shards, filters stale rows through coverage/mutation
proofs or exact verification, and returns current matches. This page documents the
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
> and the architecture/index-management pages. T8 also predates the shared
> L1/L2 text cache work: the cache layer, 2Q fill and read-only `SplitBundle`
> are described in [Architecture and cache](architecture.md#5-caching), and the
> T8 QPS/latency numbers are a pre-cache baseline. The 2026-12-29
> [T10 cache-phase measurement](#t10--2026-12-cache-phase-qps-and-hit-rates-minio-four-entries)
> covers the real MinIO four-entry path with L1=500MiB/L2=2GiB and records
> L1/L2 hit rates; its five-dataset matrix and the 2026-12-30 SciFact-only
> recheck (T10-3) are kept as **historical cache-build results**. On 2026-12-30
> the final code was re-measured on **all five datasets** with a cache-size sweep;
> see [T10-6](#t10-6--2026-12-30-final-code-five-dataset-cache-size-measurement).
> T10-6 supersedes T10-3 and the old-build T10 tables for current behavior.
> T4, T5, T8 and T9 also predate read-time shard composition (2026-12-31);
> statements about per-split top-k merging, per-split BM25 statistics or
> multi-split candidate ordering differences describe that earlier
> implementation and are kept as historical evidence.
>
> **Phase 1 granular cache (2026-12-30):** T10-6 below is the pre-Phase-1
> single-split cache baseline. Phase 1 multi-split writing, per-split L1/L2
> caching and P/S/U placement were measured on the T10 datasets (SciFact 1
> split, TREC-COVID/T2Retrieval 2, MS MARCO 12, mMARCO-zh 13); the results and
> caveats are summarized in
> [Cache design §9.3](cache-design.md#93-cache-granularity-and-future-directions).
> Those measurements cover the native, SQL and `pg_endpoint` entries on the
> non-CDC shared tables. ES/CDC multi-split optimization is deferred; the ES
> benchmark table uses CDC and therefore remains single-split. Within the
> T10-6 sections below, "final code" means the final single-split cache code
> before Phase 1.

> **Read-time shard composition (2026-12-31).** Multi-split shards now always
> compose one shard-wide Tantivy `Index`/`Searcher` at read time; there is no
> environment switch or new user parameter, and the single-split path is
> unchanged. BM25 statistics and top-k are shard-wide for every query syntax,
> and the old per-split ranking/score drift is gone. On mutation-backed or
> exclusion-filtered shards, plain queries use live/exclusion-aware statistics,
> and explicit term/phrase/boolean/boost nodes also use caller-supplied or
> internally computed shard-wide live/exclusion-aware statistics, removing
> pre-/post-compaction score drift for those nodes. One upstream exception
> remains in Tantivy 0.26: `PhrasePrefixQuery` ignores the external
> `Bm25StatisticsProvider` and scores from the searcher, so short phrase-prefix
> BM25 still uses the shard-wide inclusive searcher corpus (hits are still
> mutation/exclusion filtered); rare short-prefix residuals also come from
> per-segment `max_expansions` and tie handling, not per-split BM25 statistics.
> Plain queries on SQL/Python/ES still use cross-shard global/live statistics,
> and the direct multi-shard benchmark uses merged cross-shard live statistics;
> explicit syntax intentionally keeps shard-local statistics across multiple
> hash buckets (no cross-bucket global stats for explicit), so it can still
> differ from a single global index by design. The harness now
> reports `recall_at_10`, `dcg_at_10`, `ndcg_at_10` (IDCG@10), `recall_at_100`
> and `mrr_at_10`. Measured with reduced split targets to exercise multi-split
> composition, SciFact (39 splits at a 128KiB target) exact top-k recall is
> 0.9982, and plain qrels are Recall@10 0.7909 / DCG@10 0.6978 / nDCG@10
> 0.6611, matching the single-index exact baseline. Warm-cache QPS (8MiB targets
> for TREC-COVID/T2Retrieval, 16MiB for MS MARCO 1M) is ~942 on TREC-COVID (171k
> docs, 9 splits; single-split baseline 481; plain nDCG@10 0.5710), ~551 on
> T2Retrieval (118k, 21 splits) and ~667 on MS MARCO 1M (9 splits). Cache-off
> and Partial placement remain slower for tiny splits because each query must
> open all segment readers.
>
> **Composed-reader admission and benchmark guard.** A Full placement retains
> the composed reader only when the planner's conservative L1 admission check
> fits: view base + loaded mutation chain's estimated heap + composed-reader
> estimate + all split-entry fixed estimates + the charged payloads of L1
> splits and small (≤1 MiB) L2 splits counted twice (view + split entry).
> Otherwise the placement stays Full with cached split entries, but each query
> builds a transient composed reader and drops it. For a mutation-backed shard,
> on a shard-view L1 miss, the mutation chain is loaded first under the same
> lazy read lease so the planner reserves its actual `estimated_heap_bytes()`; a
> warm view L1 hit skips both the planner and the mutation-sidecar read (with
> warm split entries, no lease is acquired). For a retained reader, concurrent
> cold composed builds are serialized per view snapshot: one query builds while
> others wait and share it.
> `--scenario search` now fails fast when live data files exist but the catalog
> has zero splits, so another test cleaning the shared metadata database cannot
> silently produce zero-hit benchmark results.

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
| **T10** | Cache phase (MinIO, four entries) | With L1=500MiB and L2=2GiB both enabled, what are the cache-off/cold-L2/warm-L2 QPS, p50 and L1/L2 hit rates across Python native / DataFusion SQL / `pg_endpoint` / ES gateway on five real MinIO datasets? Historical matrix: see T10-6 for final code. |
| **T10-6** | Final cache-size sweep (MinIO, four entries) | On the final code, how do L1 budgets of 1MiB–2GiB and L2 budgets of 0–2GiB affect QPS, the cacheable boundary and per-query parity across all five T10 datasets? |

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

- **qrels quality** — `recall_at_10`, `dcg_at_10` (mean raw DCG@10),
  `ndcg_at_10` (IDCG@10), `recall_at_100` and `mrr_at_10` against the dataset
  qrels of the current live rows. Without `--qrels` the aggregate keys report
  `0.0`, and per-variant groups without judged relevance report `null`.
- **Recall@10 vs exact BM25 / exact top-k fidelity** — agreement between what
  the index retrieved and an exact single-index BM25 over the same live rows;
  a value below 100% isolates candidate loss, a value of 100% means the index
  order equals the exact BM25 order. `--query-mode plain|explicit|both` selects
  plain queries, deterministic explicit-syntax variants, or both.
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

- In this historical T4 run (before read-time shard composition, when splits
  were searched separately), the index order equalled the exact BM25 order at
  **any** candidate count (recall@10 vs exact BM25 is 100% even at 10
  candidates): per-split top-k merging reproduced it closely enough. Under the
  current composed model, a multi-split shard is scored shard-wide, so ranking
  no longer depends on per-split merge order; see the read-time composition
  note above.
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
per-split.  This T5 run predates global live BM25 statistics and read-time
shard composition: its nDCG spread (0.314–0.352 against 0.350 for a single
shard) reflects the old per-shard/per-split statistics.  Under the current
model, splits inside each shard are composed shard-wide; plain queries merge
cross-shard global/live statistics, while explicit syntax intentionally keeps
shard-local statistics across hash buckets.  Use as few shards as the write
parallelism requires; sharding is not a way to make search faster.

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

### T10 — 2026-12 cache phase: QPS and hit rates (MinIO, four entries)

> **Scope (historical):** T10 measured the shared L1/L2 cache on an **initial
> single-split** text index using the five real BEIR datasets; table data and
> `.split` objects lived in real MinIO. Each dataset was loaded fully and an
> explicit single-split `build_text_index()` was built (no CDC/compaction/wide
> score projection). Four entries (Python native ordered scan, DataFusion SQL,
> `pg_endpoint`, ES gateway `_search`) ran cache off / cold L2 / warm L2 (two
> restarts) and recorded QPS, p50 and L1/L2 hit rates. Absolute QPS is not
> comparable to T8/T9 because the build path, cache state, query sampling and ES
> data-file count differ. The zh-Hans T10 section has the complete per-entry p50,
> hit/parity and cleanup tables.
>
> **Historical status:** the old-build T10 tables below and the T10-3 SciFact
> recheck were measured before the final cache-admission and protection changes
> (strict 2Q, per-split half-budget, L1 single-entry hard limit, uncached-loader
> bypass, PK-locator predicate sparsity fallback). They are retained for
> traceability and must not be read as current-code behavior. On 2026-12-30 the
> final code was re-run on all five datasets with a cache-size sweep; see
> **T10-6** below for current results.

**Configuration:** L1 = 500MiB (`LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES`, shared Moka
pool), L2 = 2GiB (`LAKESOUL_INDEX_SSD_BYTES`, shared `IndexDiskCache`), both
enabled; `off` = `LAKESOUL_CACHE=0`; `cold` = fresh L2 directory; `warm1`/`warm2`
= fresh process on the same L2 directory. In the historical T10 build, cold runs
deferred L2 fill to a later access and an over-L1 shard started the fill on its
first search miss; the current code uses strict 2Q (second logical search
access), a per-split half-budget, an L1 single-entry hard limit and the
uncached-loader bypass (see T10-6 and the cache-design page). Warmup is 20 queries for
native/SQL/PG and 5 for ES; native/SQL/PG time an ID-only top-100 pass, while ES `_search`
includes HTTP, candidate fetch/verify and `_source.source_id` and is not the same
workload. ES uses 20 sampled queries on T2Retrieval and the 8.8M datasets. After
each dataset both tables are dropped, the MinIO dataset prefix is deleted and
the local L2 directory is removed (verified zero objects remaining).

| Dataset | Entry | Off QPS | Cold-L2 QPS | Warm-L2 QPS | L1 hit rate | Warm L2 hits/misses |
|---|---|---:|---:|---:|---:|---:|
| SciFact | native | 114.33 | 159.23 | 155.54 | 99.69% | 2/0 |
| SciFact | SQL | 72.33 | 130.61 | 134.03 | 99.84% | 2/0 |
| SciFact | PG | 74.90 | 120.47 | 119.04 | 99.84% | 2/0 |
| SciFact | ES | 13.76 | 15.44 | 15.48 | 99.84% | 2/0 |
| TREC-COVID | native | 21.00 | 64.92 | 64.80 | 98.57% | 2/0 |
| TREC-COVID | SQL | 11.95 | 60.97 | 61.08 | 99.29% | 2/0 |
| TREC-COVID | PG | 11.70 | 57.68 | 58.48 | 99.29% | 2/0 |
| TREC-COVID | ES | 4.53 | 3.31 | 3.30 | 99.09% | 2/0 |
| T2Retrieval | native | 13.80 | 134.65 | 134.77 | 99.17% | 2/0 |
| T2Retrieval | SQL | 6.94 | 111.49 | 116.37 | 99.58% | 2/0 |
| T2Retrieval | PG | 6.83 | 106.52 | 108.31 | 99.58% | 2/0 |
| T2Retrieval | ES | 1.41 | 1.26 | 1.26 | 98.00% | 2/0 |
| MS MARCO | native | 1.32 | 28.64 | 28.28 | 97.62% | 2/0 |
| MS MARCO | SQL | 0.67 | 27.54 | 27.84 | 98.81% | 2/0 |
| MS MARCO | PG | 0.64 | 26.69 | 27.06 | 98.81% | 2/0 |
| MS MARCO | ES | 0.46 | 0.90 | 0.90 | 97.33% | 2/0 |
| mMARCO-zh | native | 1.21 | 40.17 | 40.89 | 97.62% | 2/0 |
| mMARCO-zh | SQL | 0.61 | 38.55 | 39.50 | 98.81% | 2/0 |
| mMARCO-zh | PG | 0.59 | 36.99 | 38.17 | 98.81% | 2/0 |
| mMARCO-zh | ES | 0.43 | 0.84 | 0.86 | 97.33% | 2/0 |

Across all five datasets and cache-on runs, the totals are L1 12,286 hits / 74 misses (99.40%) and L2 48 hits / 26 misses (64.86%; a mix of cold first-access misses and warm-restart hits; warm restarts alone are 100%).

Key observations:

- **Warm-restart L2 hit rate is 100% (historical T10 build)** for every
  entry/dataset (2/0 across two fresh processes); cold L2 misses on the first
  access by design and L2 fill was deferred to the 2Q path (the old build also
  started the fill on the first search miss for an over-L1 shard). Aggregate L2
  hit rate across cold+warm runs is therefore a mix (about 63–67%), not a single
  efficiency number. Current-code behavior and results are in T10-6.
- **L1 hit rate is high in this workload and must be read with its scope
  (historical T10 build)**: each worker process loads one 1-bucket shard once
  and then runs 50–300 queries; L1 therefore reaches ~97–99.8%, and each
  process makes only 1–3 L2 accesses. It does not represent many-shard,
  high-churn or many-restart production traffic.
- **For native/SQL/PG, cache-on is a large gain (historical T10 build)**: 8.8M
  QPS goes from 1.32/0.67/0.64 (off) to 28.6/27.8/27.1 (warm), about 21–42×
  (mMARCO-zh: 1.21/0.61/0.59 to 40.9/39.5/38.2, about 34–65×);
  SciFact/TREC-COVID/T2Retrieval gain 1.4–16.8×. `off` disables every disk tier
  and each query re-reads the `.split` from MinIO, so these numbers are a true
  no-cache baseline and are not comparable to the old T9 split-materialization
  baseline.
- **ES is not helped proportionally**: its `_search` cost is dominated by
  candidate fetch/verification; text L1/L2 only covers the retrieval/lease
  segment. T10 ran before the lazy lease provider, so lease acquisition was
  still on every query path then; in the current code the SQL executor, ES
  gateway and Python/Daft text paths acquire a text read lease only on an L1
  miss (L1 hits acquire none; vector commits keep pinned checked read leases).
  TREC-COVID/T2Retrieval ES were slightly slower with cache on because
  `LAKESOUL_CACHE=0` also disables other disk tiers; SciFact/MS MARCO/mMARCO-zh ES
  improved (13.76→15.48, 0.46→0.90 and 0.43→0.86 QPS). ES QPS is not comparable to the
  ID-only entries.
- **Native 2Q fill bug found and fixed**: the first SciFact run showed native
  warm L2 misses (leftover `.tmp`) while SQL warm hit L2. Python native scans
  use a per-query tokio runtime, which cancelled the `tokio::spawn` fill task;
  the fill now runs on `lakesoul_io::session::GLOBAL_RUNTIME`, after which native
  warm L2 hit rate is 100%. T10 was rerun after the fix.
- **L1=500MiB is smaller than an 8.8M single split (historical T10 build)**:
  MS MARCO's split is ~656.7 MiB (~688.6 MB) and mMARCO-zh's is ~721.3 MiB
  (~756.4 MB); old T10 cold start saw 3 L1 misses (and L2 1 hit/2 misses) before
  settling, while warm start hit with a ~5 KB mmap-backed entry. At T10 time
  Moka was not a hard per-entry cap and could briefly retain an over-budget
  entry; that old code also started 2Q fill on the first search miss. The
  current code never inserts an entry above the L1 budget, uses strict 2Q, and
  reopens a small mmap-backed entry after a successful fill. T10-6 re-ran both
  8.8M datasets on the final code, including a cacheable default configuration
  and an uncacheable `L1=500MiB/L2=0` configuration; see T10-6 for current
  numbers.
- **Parity and cleanup**: native/SQL/PG were 100% order-identical across cache
  modes and with each other; ES cache modes were 100% identical to each other
  (ES vs native ordering differs because of the gateway's BM25 formula/IDF and
  candidate set, as noted in T9). Every dataset cleanup verified zero MinIO
  objects and dropped both tables; the old T8/r38/pytest MinIO leftovers
  (12.4 GiB) were cleared before T10. The final-code SciFact re-check repeated
  the parity and cleanup checks (see T10-3). T10-6 checked per-query parity for
  every cache configuration against each entry's off baseline; see T10-6.

#### T10-3 — 2026-12-30 final-code SciFact re-check (historical; superseded by T10-6)

This intermediate SciFact-only recheck (second-round cache changes: per-kind L1
and text L2/fill metrics, Python/Daft lazy text leases, cross-process fill lock,
and one-per-process full CRC verification of mapped L2 files on first open) was
run before the strict-2Q admission, per-split half-budget limit, L1 single-entry
hard limit, uncached-loader bypass and PK-locator sparse fallback. It is
retained for traceability and superseded by T10-6 for current behavior. Scope
matched T10: one initial single split, L1=500MiB / L2=2GiB, 300 queries, 20
warmup (5 for ES), off / cold / warm1 / warm2. At that stage `trec-covid`,
`t2retrieval`, `msmarco-passage` and `mmarco-zh` were **not** re-run.

| Entry | Off QPS / p50 | Cold-L2 QPS / p50 | Warm1 QPS / p50 | Warm2 QPS / p50 |
|---|---:|---:|---:|---:|
| native | 115.38 / 8.55 ms | 204.68 / 4.76 ms | 200.61 / 4.86 ms | 203.16 / 4.82 ms |
| SQL | 68.36 / 14.53 ms | 133.67 / 7.37 ms | 132.61 / 7.41 ms | 129.81 / 7.42 ms |
| PG | 63.62 / 15.55 ms | 119.29 / 8.24 ms | 120.30 / 8.20 ms | 119.54 / 8.28 ms |
| ES | 13.32 / 75.01 ms | 14.79 / 67.38 ms | 15.35 / 64.98 ms | 15.54 / 64.32 ms |

- **Hit rates (cache-on, four entries combined):** L1 6,614 hits / 16 misses
  (6,614/6,630 = 99.76%); L2 12 hits / 4 misses (75%). Cold runs show one L2
  miss per entry followed by a fill and one L2 hit after the heap-backed L1
  entry is invalidated; warm1 and warm2 each hit L2 4/4 (100%).
- **Consistency:** for each entry, off/cold/warm1/warm2 are 300/300
  exact-order and 300/300 set-equal. native/SQL/PG agree 300/300 exact-order
  and set-equal; ES vs native remains 49/300 set-equal (0/300 exact-order), the
  known gateway BM25/IDF and candidate-set difference noted in T9 and unchanged
  from the old SciFact result.
- **Run and cleanup:** total elapsed 132.9 s; both tables were dropped, the
  MinIO table prefixes were removed (S3 objects 4→0), and the local L2 cache
  directory was deleted.
- **Scope (historical):** only SciFact was measured at this intermediate stage;
  the five-dataset table and the 8.8M L1-over-budget observations above remain
  old-build results. T10-6 later re-ran all five datasets on the final code.

#### T10-6 — 2026-12-30 final-code five-dataset cache-size measurement

On 2026-12-30 the final code was measured on all five T10 datasets
(`scifact`, `trec-covid`, `t2retrieval`, `msmarco-passage`, `mmarco-zh`) across
an L1/L2 cache-size sweep. Runs were strictly serial: one dataset, one
configuration and one entry/worker process at a time, with no benchmark running
in parallel. Each dataset had one initial single-split index built with
`build_text_index()` (and one ES table); the sweep changed only the L1/L2
budgets. L1 is set with `LAKESOUL_VECTOR_CLUSTER_CACHE_BYTES` (the shared Moka
cluster/L1 pool) and L2 with `LAKESOUL_INDEX_SSD_BYTES` (the shared
`IndexDiskCache`); the default configuration is L1=500MiB / L2=2GiB.

The query workload and entry definitions follow T10: real MinIO, four entries
(Python native ordered scan, DataFusion SQL, `pg_endpoint`, ES gateway
`_search`), query counts SciFact 300, TREC-COVID 50, T2Retrieval 100,
MS MARCO 50 and mMARCO-zh 50. ES uses 20 sampled queries on T2Retrieval,
MS MARCO and mMARCO-zh. Warmup is 20 queries for native/SQL/PG and 5 for ES.
`off` is `LAKESOUL_CACHE=0` (all disk tiers disabled; every query re-reads the
`.split` from MinIO); `cold` starts from an empty L2 directory; `warm1` is a
fresh worker process on the same L2 directory. Cold runs wait for the
asynchronous 2Q fill to settle after warmup before timing. `off` was repeated 3
times on SciFact/TREC-COVID/T2Retrieval and once on MS MARCO/mMARCO-zh (median
of repeats); every other configuration runs once per mode.

**Configuration coverage**

| Datasets | Configurations | Modes |
|---|---|---|
| SciFact, TREC-COVID, T2Retrieval | 11: `off`; L1/L2 = 1MiB/2GiB, 16MiB/2GiB, 500MiB/2GiB, 2GiB/2GiB, 500MiB/0, 500MiB/1MiB, 500MiB/8MiB, 500MiB/256MiB, 2GiB/0, 1MiB/1MiB | `off` ×3; L2>0 configurations `cold`+`warm1`; L2=0 configurations `cold` only |
| MS MARCO, mMARCO-zh | 6: `off`; L1/L2 = 1MiB/2GiB, 500MiB/2GiB, 2GiB/2GiB, 2GiB/0, 500MiB/0 | `off` ×1; L2=2GiB configurations `cold`+`warm1`; L2=0 configurations `cold` only |

The matrix covers L1 sizes 1MiB/16MiB/500MiB/2GiB and L2 sizes
0/1MiB/8MiB/256MiB/2GiB. The 8.8M datasets were **not** run across all 11
configurations: their single splits are 656.7MiB and 721.3MiB, so L2 sizes whose
half-budget cannot hold a split are covered by the three smaller datasets. On
the 8.8M datasets the sweep runs representative cacheable configurations plus
one uncacheable configuration (`L1=500MiB/L2=0`) to verify no regression.

Initial split sizes in this sweep:

| Dataset | Documents | Initial split |
|---|---:|---:|
| SciFact | 5,183 | 1.4MiB |
| TREC-COVID | 171,332 | 27.7MiB |
| T2Retrieval | 118,605 | 57.0MiB |
| MS MARCO | 8,841,823 | 656.7MiB |
| mMARCO-zh | 8,841,823 | 721.3MiB |

**Default configuration (L1=500MiB / L2=2GiB)**

| Dataset | Entry | Off QPS / p50 | Cold-L2 QPS / p50 (× off) | Warm1 QPS / p50 (× off) |
|---|---|---:|---:|---:|
| SciFact | native | 120.72 / 8.14 ms | 200.86 / 4.85 ms (1.66×) | 199.80 / 4.81 ms (1.66×) |
| SciFact | SQL | 71.18 / 13.92 ms | 134.46 / 7.35 ms (1.89×) | 131.32 / 7.37 ms (1.84×) |
| SciFact | PG | 66.30 / 14.83 ms | 120.40 / 8.20 ms (1.82×) | 118.63 / 8.28 ms (1.79×) |
| SciFact | ES | 13.53 / 73.92 ms | 14.91 / 66.95 ms (1.10×) | 14.79 / 67.58 ms (1.09×) |
| TREC-COVID | native | 30.85 / 31.57 ms | 71.63 / 13.01 ms (2.32×) | 72.15 / 12.99 ms (2.34×) |
| TREC-COVID | SQL | 18.49 / 53.19 ms | 58.84 / 15.56 ms (3.18×) | 61.17 / 15.42 ms (3.31×) |
| TREC-COVID | PG | 11.56 / 85.73 ms | 57.63 / 16.46 ms (4.99×) | 58.20 / 16.27 ms (5.04×) |
| TREC-COVID | ES | 4.44 / 225.59 ms | 6.69 / 149.11 ms (1.51×) | 6.58 / 150.34 ms (1.48×) |
| T2Retrieval | native | 13.33 / 74.77 ms | 167.03 / 5.82 ms (12.54×) | 167.70 / 5.83 ms (12.59×) |
| T2Retrieval | SQL | 6.63 / 150.57 ms | 117.30 / 8.36 ms (17.69×) | 112.93 / 8.70 ms (17.03×) |
| T2Retrieval | PG | 6.69 / 149.10 ms | 105.67 / 9.33 ms (15.80×) | 108.16 / 9.05 ms (16.17×) |
| T2Retrieval | ES | 1.40 / 668.05 ms | 1.76 / 505.17 ms (1.26×) | 1.76 / 504.05 ms (1.26×) |
| MS MARCO | native | 1.27 / 777.06 ms | 29.73 / 28.67 ms (23.43×) | 29.77 / 28.63 ms (23.46×) |
| MS MARCO | SQL | 0.65 / 1527.14 ms | 27.69 / 31.17 ms (42.85×) | 27.85 / 30.98 ms (43.10×) |
| MS MARCO | PG | 0.64 / 1541.54 ms | 26.85 / 32.44 ms (41.72×) | 26.34 / 32.16 ms (40.93×) |
| MS MARCO | ES | 0.45 / 2230.30 ms | 1.44 / 683.84 ms (3.22×) | 1.45 / 699.25 ms (3.24×) |
| mMARCO-zh | native | 1.20 / 824.57 ms | 43.68 / 18.71 ms (36.43×) | 43.91 / 18.66 ms (36.62×) |
| mMARCO-zh | SQL | 0.61 / 1638.32 ms | 39.10 / 21.40 ms (64.40×) | 39.77 / 21.10 ms (65.50×) |
| mMARCO-zh | PG | 0.61 / 1634.08 ms | 37.57 / 22.30 ms (62.00×) | 38.05 / 22.53 ms (62.79×) |
| mMARCO-zh | ES | 0.42 / 2372.76 ms | 1.36 / 727.81 ms (3.25×) | 1.37 / 731.23 ms (3.28×) |

**Cacheable-configuration range** (min–max across cacheable configurations):

| Dataset | Configs | Native | SQL | PG | ES | ES at default |
|---|---:|---:|---:|---:|---:|---:|
| SciFact | 11 | 1.64–1.70× | 1.82–1.90× | 1.76–1.82× | 1.08–1.10× | 1.10× |
| TREC-COVID | 11 | 2.27–2.35× | 3.18–3.34× | 4.78–5.04× | 1.46–1.51× | 1.51× |
| T2Retrieval | 11 | 12.20–12.64× | 16.30–17.81× | 15.45–16.17× | 1.24–1.27× | 1.26× |
| MS MARCO | 6 | 22.94–23.53× | 40.72–43.10× | 40.93–41.78× | 3.20–3.33× | 3.22× |
| mMARCO-zh | 6 | 35.81–36.69× | 55.06–65.50× | 62.00–63.12× | 3.19–3.29× | 3.25× |

All cacheable configurations improved every entry. Best ID-only (native/SQL/PG)
accelerations are SciFact 1.70–1.90×, TREC-COVID 2.35–5.04×, T2Retrieval
12.64–17.81×, MS MARCO 23.53–43.10× and mMARCO-zh 36.69–65.50×.

**Uncacheable boundary.** Configurations where neither tier can retain a split
(L1 below `sum(split.file_size)` and no split within the L2 half-budget) were at
off speed within run/query noise:

| Dataset | Uncacheable configuration | Ratio vs off |
|---|---|---:|
| SciFact | `L1=1MiB/L2=1MiB` | 0.95–1.00× |
| TREC-COVID | `L1=1MiB/L2=1MiB` | 0.98–1.01× |
| T2Retrieval | `L1=1MiB/L2=1MiB` | 0.99–1.02× |
| MS MARCO | `L1=500MiB/L2=0` | 1.04× |
| mMARCO-zh | `L1=500MiB/L2=0` | 1.02–1.03× |

Overall these runs were 0.95–1.04× of off. No acceleration is claimed for
them, and they are not a rollback guard. The cache only helps when L1 can hold
the shard's heap form, or when L2 can hold at least one split and the filled
entry becomes small enough for L1. At the default budget the 8.8M splits are
cacheable through L2: their heap form exceeds L1=500MiB, but 656.7/721.3MiB fits
the 1GiB half-budget, and after the fill the reopened mmap-backed entry fits L1.

**ES regression root cause fixed.** In the 2026-12-29 T10 matrix, ES regressed
with L2 enabled on TREC-COVID (4.53→3.30 QPS, 0.73×) and T2Retrieval
(1.41→1.26, 0.89×). This was not caused by the text cache itself:
`LAKESOUL_INDEX_SSD_BYTES > 0` also enables the PK locator, and the ES gateway's
candidate row fetch (`pk IN (...)` predicate executed by DataFusion) used the
locator's random row-id take on medium/large tables, touching many row chunks
and running slower than a sequential scan. The final predicate sparsity rule
keeps point lookups (`key_count < 16`) on the indexed path, uses the indexed
take for `key_count >= 16` only when `query_rows >= key_count * 100_000`, and
keeps the secondary-index path at `4,096 rows/key`. This is a generic rows/keys
rule, not ES-specific, and is independent of the data-file format (Vortex and
Parquet follow the same rule). With the fallback, every cacheable T10-6 ES run
improves over off; at the default budget ES reaches 1.10× (SciFact), 1.51×
(TREC-COVID), 1.26× (T2Retrieval), 3.22× (MS MARCO) and 3.25× (mMARCO-zh). ES
still pays HTTP, DataFusion candidate fetch and verification, so its gains
remain smaller than the ID-only entries.

**Parity.** For every entry, every cache configuration and mode matched that
entry's `off` results query-by-query: 100% exact-order and 100% set-equal —
SciFact 300/300, TREC-COVID 50/50, T2Retrieval 100/100 (ES 20/20), MS MARCO
50/50 (ES 20/20), mMARCO-zh 50/50 (ES 20/20). ES-vs-native ordering still
differs (gateway BM25/IDF and candidate set, as noted in T9); T10-6 checks each
entry against its own off baseline.

**Fixed query overhead caps small/medium datasets.** Even with a perfect cache,
fixed per-query work limits small/medium speedups: TREC-COVID native cached p50
is ~13.0ms vs off 31.6ms (an upper bound of about 2.4×), and SciFact native off
8.14ms vs cached 4.81ms (~1.7×). 10×+ gains appear where off pays a repeated
whole-split read/open (T2Retrieval, MS MARCO, mMARCO-zh); ES has additional
fixed HTTP/candidate-verification cost. Default-config hit behavior: warm1 had
one L1 miss per entry served by L2 (4/4 L2 hits per dataset, no L2 misses), and
cold runs had the expected L2 misses before the 2Q fill (plus, on 8.8M, extra
L1 misses until the fill makes the mmap-backed entry fit L1).

**Scope and limits.** T10-6 is the final-code five-dataset measurement; T10-3
and the old-build T10 tables are historical cache-build results. The workload is
one bucket, one process and sequential queries per entry: there are no
concurrent writes/maintenance, no multi-process shared L2 and no high-churn or
many-shard runs. 8.8M coverage is partial as described above (6 configurations,
one off repeat, small L2 sizes covered on smaller datasets). L1 hit rates are
high by construction and absolute QPS is not comparable across entries (ES
includes HTTP and candidate fetch/verification) or to T8/T9.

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
- **Keep shards few.** Latency grows ~linearly with shard count because every
  shard is searched and verified; within a shard, multi-split reads are
  composed shard-wide (the old per-split ranking drift is gone), while across
  hash buckets explicit syntax intentionally keeps shard-local statistics and
  plain queries merge cross-shard global/live statistics. Start at 1 shard per
  partition and shard only as write parallelism requires.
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
- **Shared text cache (T10-6, final code).** With L1=500MiB and L2=2GiB both
  enabled, native/SQL/PG QPS rises greatly on real MinIO data: default-budget
  speedups are 1.66–1.89× on SciFact, 2.32–5.04× on TREC-COVID, 12.54–17.69× on
  T2Retrieval, 23.43–43.10× on MS MARCO and 36.43–65.50× on mMARCO-zh; best
  cacheable configurations reach 1.70–1.90×, 2.35–5.04×, 12.64–17.81×,
  23.53–43.10× and 36.69–65.50×. ES improves on every cacheable configuration
  (default 1.10×/1.51×/1.26×/3.22×/3.25×), with the old L2-on regression fixed
  by the PK-locator predicate sparsity fallback; ES still pays candidate
  fetch/verification and remains smaller than ID-only gains. When neither L1
  nor the L2 half-budget can hold a split, cache-on matches off speed
  (0.95–1.04×); cache gains require a tier that can retain the shard. T10-6
  re-ran all five datasets on the final code; old T10/T10-3 numbers are
  historical cache-build results.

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
