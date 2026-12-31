// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Text index benchmark scenario runner.
//!
//! Mirrors `vector_rebuild_bench.rs`: it writes real corpus documents as
//! LakeSoul data files, maintains the Tantivy text index through the
//! production build/compaction paths, searches with the production reader
//! helpers and evaluates against an exact single-index BM25 baseline and the
//! dataset's qrels.
//!
//! Results and methodology: website/docs/03-Usage Docs/19-text-index-benchmark.md.
//!
//! Scenarios:
//!   * `build`   — fresh build scaling + first quality/latency measurement
//!   * `search`  — reuse an existing work dir; sweep per-shard candidate counts
//!   * `stream`  — incremental update rounds under a rebuild policy
//!   * `trigger` — incremental rounds with no rebuild, recording drift signals
//!   * `sql`     — end-to-end DataFusion SQL (write + index-backed search)
//!
//! Explicit-syntax fidelity benchmark (`--query-mode` / `--raw-queries`):
//!
//! These options were introduced for the Phase 0 read-time composition
//! investigation.  Multi-split read-time composition is now the default
//! production read path, so multi-split runs measure the composed path rather
//! than the former per-split path.
//!
//! `--query-mode <plain|explicit|both>` (default `plain`) leaves the existing
//! natural-language benchmark unchanged.  `explicit` replaces the loaded
//! queries with deterministic Tantivy-syntax variants derived from every
//! sanitized source query; `both` keeps the plain query and appends its
//! variants.  `--query-limit` caps the source plain queries *before*
//! expansion (after qrels filtering), so a run stays bounded: `explicit`
//! emits up to 6 variants per source query and `both` up to 7 queries.
//! Each variant uses the source query's unique whitespace-separated tokens
//! in first-occurrence order, prefers tokens containing an ASCII letter (to
//! avoid numeric parser edge cases) and skips boolean keywords.  Because the
//! derivation starts from whitespace-separated sanitized tokens, unspaced
//! CJK queries (for example mmarco-zh under `jieba`) produce one token and
//! therefore no explicit variants; use `--query-mode both` if their plain
//! queries should still be measured.  Variants need eligible tokens:
//!
//!   * `phrase`          `"t1 t2"`
//!   * `and`             `t1 AND t2`
//!   * `or`              `t1 OR t2`
//!   * `boost`           `t1^2 t2`
//!   * `phrase_prefix_2` `"t1 t2"*`     (>= 2 tokens)
//!   * `phrase_prefix_3` `"t1 t2 t3"*`  (>= 3 tokens)
//!
//! The `*` of a phrase-prefix query must follow the closing quote:
//! `"t1 t2"*` is a `PhrasePrefixQuery`, while `"t1 t2*"` is parsed as an
//! ordinary phrase and the analyzer drops the `*`.  A bare `t1*` wildcard
//! is not emitted: Tantivy 0.26's `QueryParser` turns it into a plain
//! `TermQuery` (`t1*` -> term `t1`) after analysis, so it would exercise
//! neither prefix expansion nor constant-score matching.  Phrase variants
//! are skipped when positions are disabled (`--no-positions`) or the
//! tokenizer is `raw`.  Variant IDs are `{source_qid}#{variant}`.  With
//! `--qrels`, source queries without judged documents are still filtered
//! before expansion (existing behavior), every derived variant inherits its
//! source query's qrels, and derived variants are never dropped by a
//! post-expansion qrels lookup.  Qrels-based metrics for a variant
//! (`recall_at_10`, `dcg_at_10`, `ndcg_at_10`, `recall_at_100`, `mrr_at_10`)
//! describe the original query intent while the variant may only use the first
//! 2-3 eligible tokens, so treat the exact-baseline fidelity metrics as
//! primary for explicit syntax.
//!
//! Every query variant (and every plain query) is compared with `GtIndex`,
//! the exact single Tantivy index over all live documents, evaluated with
//! the same query text.  Existing metric keys are unchanged; the added
//! fidelity keys are:
//!
//!   * `top_k_exact_order_match_rate` — returned top-k ID sequence equals the
//!     exact top-k sequence;
//!   * `top_k_set_equal_rate` — returned top-k ID set equals the exact top-k
//!     set (order ignored);
//!   * `exact_top_k_recall` — relative top-k recall
//!     `|returned top-k ∩ exact top-k| / |exact top-k|`; `1.0` when both are
//!     empty and `0.0` when exact is empty but returned is not.  Unlike
//!     `exact_top_k_overlap` (which divides by `k`), queries with fewer than
//!     `k` exact matches still reach `1.0` when composition is perfect;
//!   * `non_empty_queries` — number of queries whose exact top-k list is
//!     non-empty, so ranking drift can be separated from empty-result queries;
//!   * `top_k_overlap_at_100` — alias of the existing top-k vs exact-top-100
//!     overlap;
//!   * `recall_at_100_vs_exact_bm25` — exact top-100 IDs recovered in the
//!     returned top-100 list;
//!   * `top_k_score_sequence_match_rate` — tie-aware comparison of the exact
//!     BM25 score sequence (equal-score IDs may swap order; null where scores
//!     are unavailable, e.g. the SQL scenario).
//!
//! Qrels quality metrics are aggregate means over the measured queries:
//! `recall_at_10` (relevant docs retrieved in top-10 / total relevant docs),
//! `dcg_at_10` (mean raw DCG@10), `ndcg_at_10` (normalized DCG@10),
//! `recall_at_100` (relevant docs retrieved in top-100 / total relevant docs)
//! and `mrr_at_10`.  Without `--qrels` the aggregate keys report `0.0`
//! (existing behaviour), while per-variant groups without judged relevance
//! report `null` for every qrels-based field.
//!
//! BM25 scores tie routinely: exact order (and sometimes set) match can be
//! lower purely because a tie straddles the top-k boundary, so inspect the
//! overlap/recall metrics and score sequence before reading an order mismatch
//! as recall loss.  Build runs add top-level `quality_by_variant` /
//! `search_by_variant` groups, and each `search`-scenario sweep entry adds the
//! same breakdowns, whenever variants are present.  In `both` mode the
//! aggregate `quality` / `search` values average over plain and variant
//! queries together, so use the per-variant groups for mode-specific
//! comparisons.  The exact baseline inserts live documents in primary-key
//! order, keeping its tie order deterministic across runs.
//!
//! Targeted query files (`--raw-queries`): query `text` is loaded verbatim
//! without `sanitize_query`, and the file is used as the final query set —
//! explicit-variant derivation is skipped even when `--query-mode`
//! explicit/both is passed, and the run records `query_mode: "raw"`.  Query
//! IDs come from the file; an optional JSON `"variant"` string (or an ID
//! ending in `#{known_variant}`, e.g. `q1#phrase_prefix_3`) supplies the
//! per-variant group label (otherwise `plain`), so a targeted file such as
//! `{"id":"q1","text":"\"alpha beta\"*","variant":"phrase_prefix_2"}` can
//! guarantee non-empty phrase-prefix matches and still report per-variant
//! fidelity.
//!
//! Phrase-prefix scoring and composition: in Tantivy 0.26 a two-term phrase
//! prefix (`"t1 t2"*`) is scored with the constant `1.0` of its single-prefix
//! scorer, while a three-or-more-term phrase prefix (`"t1 t2 t3"*`) uses BM25
//! statistics read from the `Searcher`.  Multi-split shards now always
//! compose one shard-wide searcher over all of the shard's splits, so
//! explicit-syntax queries and phrase-prefix nodes use shard-local/searcher
//! statistics instead of per-split statistics (the former per-split drift is
//! gone).  Plain queries keep the production cross-shard path: a single-shard
//! plain query uses its shard's local/searcher statistics, while a multi-shard
//! plain query merges every shard's live corpus statistics (matching
//! SQL/Python) so plain `--shards > 1` quality is comparable with the exact
//! single-index baseline.  Explicit queries intentionally keep shard-local
//! searcher statistics by product design.
//!
//! Forced-multi-split benchmark example (local work dir, explicit syntax):
//!
//! ```text
//! LAKESOUL_TEXT_SPLIT_TARGET_BYTES=131072 \
//! PROTOC=$HOME/.local/protoc-23.4/bin/protoc \
//! cargo bench -p lakesoul-datafusion --bench text_index_bench -- \
//!     --scenario build \
//!     --corpus ~/data/lakesoul-text-bench/scifact/corpus.jsonl \
//!     --queries ~/data/lakesoul-text-bench/scifact/queries.jsonl \
//!     --qrels ~/data/lakesoul-text-bench/scifact/qrels.tsv \
//!     --limit 5183 --query-limit 100 --query-mode explicit \
//!     --tokenizer default --top-k 10 --candidates 100 \
//!     --work-dir /tmp/lakesoul_text_multisplit_scifact
//! ```
//!
//! `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` is the existing build-time split-size
//! setting (not a user/query parameter); a small value forces multiple splits
//! so the composed read path is exercised.
//!
//! Use `--query-mode both` to measure plain and explicit queries in the same
//! run, and `--scenario search --reuse` to sweep candidate counts against the
//! built work dir.  Multi-split read-time composition (one shard-wide searcher
//! over all of a shard's splits) is the default production read path, so
//! multi-split runs exercise the composed path without any environment switch.
//! Dataset files must be the normalized `{"id","text"}` corpus/queries and
//! `qid\t0\tdocid\tgrade` qrels written by
//! `script/benchmark/text/download.py`; raw BEIR `_id` files and header qrels
//! are not accepted by this harness.
//!
//! Usage:
//!   cargo bench -p lakesoul-datafusion --bench text_index_bench -- \
//!       --scenario build --corpus docs.jsonl --queries queries.jsonl \
//!       --qrels qrels.tsv --limit 100000 --work-dir /tmp/text-bench/msmarco
//!
//! Pure metric/qrels unit tests run through the bench's own test target:
//!   cargo test -p lakesoul-datafusion --bench text_index_bench

#![recursion_limit = "256"]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, RecordBatch, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use lakesoul_common::IndexKind;
use lakesoul_common::misc::SecretMap;
use lakesoul_datafusion::index::IndexManagementConfig;
use lakesoul_datafusion::text_index::{
    TextIndexParams, TextIndexTableConfig, auto_build_text_index,
};
use lakesoul_io::config::LakeSoulIOConfigBuilder;
use lakesoul_io::file_format::PhysicalFormat;
use lakesoul_io::index::Candidate;
use lakesoul_io::index::commit::ResolvedIndex;
use lakesoul_io::index::prefix::shard_index_prefix;
use lakesoul_io::text::search::{
    search_resolved_shard_filtered, shard_live_stats_leased,
};
use lakesoul_io::writer::create_writer_with_io_config;
use lakesoul_metadata::index_catalog::{IndexCatalog, IndexCommitView};
use lakesoul_text::tantivy::schema::TantivyDocument;
use lakesoul_text::tantivy::{Index, IndexWriter};
use lakesoul_text::{
    CorpusStats, TextHit, TextIndexConfig, TextSchema, TextSplitEntry, is_plain_query,
    matching_ids, query_terms, register_tokenizers, search_index,
};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use serde_json::{Value, json};

const PK_COLUMN: &str = "id";
const DOC_COLUMN: &str = "content";
/// Synthetic extra payload column used only by the bench-only
/// `--sql-payload` SQL scenario to exercise top-k materialisation projection
/// pruning.  Deterministic pseudo-random lower-case text keeps the column
/// poorly compressible, so reading it is real work rather than a no-op.
const PAYLOAD_COLUMN: &str = "payload";
const PAYLOAD_BYTES: usize = 512;
const WRITE_BATCH_SIZE: usize = 8192;
/// A ratio small enough that any non-empty delta triggers a rebuild.
const FORCE_REBUILD_RATIO: f32 = 1e-9;
/// Quality metrics are computed from the top 100 results.
const QUALITY_K: usize = 100;
/// Result of one overlapping benchmark catch-up: shards built and elapsed ms.
type CatchUpResult = Result<(usize, f64), String>;
/// A catch-up running while the next round's write commits.
struct PendingCatchUp {
    round: usize,
    handle: tokio::task::JoinHandle<CatchUpResult>,
}

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Build,
    Search,
    Stream,
    Trigger,
    Sql,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Policy {
    None,
    Auto,
    Periodic,
    Always,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueryMode {
    /// Loaded natural-language queries only (default; preserves old output).
    Plain,
    /// Deterministic explicit-syntax variants derived from the loaded queries.
    Explicit,
    /// Both the plain queries and their explicit-syntax variants.
    Both,
}

impl QueryMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Plain => "plain",
            Self::Explicit => "explicit",
            Self::Both => "both",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Drift {
    /// Append unseen pool documents (uniform growth).
    Append,
    /// Rewrite live documents with pool texts (stale index entries).
    Rewrite,
    /// Delete live documents (tombstone semantics).
    Delete,
    /// Append pool documents from a disjoint id range (distribution shift).
    TopicShift,
}

struct Args {
    scenario: Scenario,
    corpus: PathBuf,
    queries: PathBuf,
    qrels: Option<PathBuf>,
    query_mode: QueryMode,
    /// Load query text verbatim without `sanitize_query`.  Intended for
    /// targeted query files that already contain explicit syntax; the loaded
    /// queries become the final query set (variant derivation is skipped).
    raw_queries: bool,
    limit: usize,
    query_limit: usize,
    work_dir: PathBuf,
    out: Option<PathBuf>,
    tokenizer: String,
    with_positions: bool,
    stored: bool,
    shards: usize,
    top_k: usize,
    candidates: usize,
    candidate_sweep: Vec<usize>,
    verify: bool,
    clear_split_cache: bool,
    reuse: bool,
    rounds: usize,
    per_round: usize,
    checkpoint_every: usize,
    policy: Policy,
    max_delta_ratio: f32,
    period: usize,
    drift: Drift,
    table: String,
    sql_hash_buckets: usize,
    sql_format: String,
    sql_deferred: bool,
    sql_defer_tail: bool,
    sql_defer_tail_multisplit: bool,
    sql_defer_tail_overlap: bool,
    sql_defer_tail_updates: bool,
    sql_cdc_tail: bool,
    sql_cdc_auto: bool,
    sql_cdc_overlap: bool,
    sql_upsert_existing: bool,
    sql_data_compact_every: usize,
    gc_grace_seconds: u64,
    sql_residual: bool,
    sql_filter_only: bool,
    /// Filter-only without relevance ordering (`WHERE text_match(...) LIMIT k`):
    /// exercises the per-bucket candidate/verify path for healthy buckets and
    /// the exact scan fallback for pending buckets.
    sql_filter_unordered: bool,
    /// After the normal query measurement, run the same queries while a
    /// background thread performs write + catch-up maintenance rounds on the
    /// table.  Records `search_concurrent_maintenance` (latency/path/errors
    /// only; the physical row set is moving, so quality is not comparable).
    sql_concurrent_maintenance: bool,
    sql_concurrent_rounds: usize,
    /// Clear the local split cache after building/maintaining the table and
    /// right before the measured queries, so the first queries pay cold split
    /// download/unpack/open costs (new-generation cold start).
    cold_query_start: bool,
    /// Run the first N queries once untimed before measuring, to remove
    /// in-process reader/stats cache warm-up from the reported latency.
    warmup_queries: usize,
    sql_select_body: bool,
    sql_payload: bool,
    sql_select_payload: bool,
    sql_s3_location: Option<String>,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            scenario: Scenario::Build,
            corpus: PathBuf::new(),
            queries: PathBuf::new(),
            qrels: None,
            query_mode: QueryMode::Plain,
            raw_queries: false,
            limit: 100_000,
            query_limit: 200,
            work_dir: PathBuf::from("/tmp/lakesoul_test/text_bench"),
            out: None,
            tokenizer: "jieba".to_string(),
            with_positions: true,
            stored: false,
            shards: 1,
            top_k: 10,
            candidates: 100,
            candidate_sweep: vec![10, 20, 40, 100, 200],
            verify: true,
            clear_split_cache: false,
            reuse: false,
            rounds: 10,
            per_round: 10_000,
            checkpoint_every: 1,
            policy: Policy::Auto,
            max_delta_ratio: 1.0,
            period: 3,
            drift: Drift::Append,
            table: "text_bench_sql".to_string(),
            sql_hash_buckets: 1,
            sql_format: "parquet".to_string(),
            sql_deferred: false,
            sql_defer_tail: false,
            sql_defer_tail_multisplit: false,
            sql_defer_tail_overlap: false,
            sql_defer_tail_updates: false,
            sql_cdc_tail: false,
            sql_cdc_auto: false,
            sql_cdc_overlap: false,
            sql_upsert_existing: false,
            sql_data_compact_every: 0,
            gc_grace_seconds: 3600,
            sql_residual: false,
            sql_filter_only: false,
            sql_filter_unordered: false,
            sql_concurrent_maintenance: false,
            sql_concurrent_rounds: 3,
            cold_query_start: false,
            warmup_queries: 0,
            sql_select_body: false,
            sql_payload: false,
            sql_select_payload: false,
            sql_s3_location: None,
        }
    }
}

fn usage() -> String {
    r#"text_index_bench — text index benchmark scenario runner

  --scenario <build|search|stream|trigger|sql>  Scenario to run (default: build)
  --corpus <path>                           Corpus JSONL ({"id","text"})
  --queries <path>                          Queries JSONL ({"id","text"})
  --qrels <path>                            Qrels TSV (qid, 0, docid, grade)
  --limit <n>                               Documents to load as the base corpus
  --query-limit <n>                         Maximum queries to use
  --query-mode <plain|explicit|both>        Query set: loaded plain queries (default), deterministic explicit-syntax variants, or both
  --raw-queries                             Load query text verbatim (skip sanitize_query); the file is the final query set and explicit-variant derivation is skipped. Optional per-line "variant" string (or id suffix #variant) groups per-variant metrics
  --work-dir <dir>                          Table/work directory
  --out <path>                              Write the JSON summary here
  --tokenizer <name>                        jieba|default|en_stem|whitespace|raw
  --no-positions                            Disable term positions
  --stored                                  Store the original text in the index
  --shards <n>                              Hash bucket (index shard) count
  --top-k <k>                               Result size for latency measurements
  --candidates <n>                          Candidates fetched per shard
  --candidate-sweep <a,b,c>                 Candidate counts for the search scenario
  --no-verify                               Skip the exact verification pass
  --clear-split-cache                       Remove the local split cache first
  --reuse                                   Reuse an existing work dir (search)
  --rounds <n>                              Update rounds (stream/trigger/sql)
  --per-round <n>                           Documents per update round
  --checkpoint-every <n>                    Measure quality every n rounds
  --policy <none|auto|periodic|always>      Rebuild policy
  --max-delta-ratio <f>                     Auto rebuild trigger (default 1.0)
  --period <n>                              Periodic rebuild interval
  --drift <append|rewrite|delete|topic-shift> Update mode
  --table <name>                            SQL scenario table name
  --sql-hash-buckets <n>                    SQL scenario hash buckets
  --sql-format <parquet|vortex>             SQL scenario file format
  --sql-deferred                            SQL scenario writes with automatic maintenance disabled for the run (all queries exact fallback; no worker catch-up)
  --sql-defer-tail                          SQL scenario builds the base index explicitly, then leaves later rounds deferred (pending-tail fallback path)
  --sql-defer-tail-multisplit               Like --sql-defer-tail, but catches up the first round into a delta prefix split before leaving later rounds deferred (multi-split prefix+tail hybrid)
  --sql-defer-tail-overlap                  With --sql-defer-tail-multisplit --sql-defer-tail-updates, catches up round 1's overlapping updates as a non-clean delta before leaving later update rounds deferred (non-clean multi-split prefix + touched tail)
  --sql-defer-tail-updates                  With --sql-defer-tail[-multisplit], later rounds update existing prefix keys instead of appending new keys (tail touched-set hybrid); --sql-defer-tail-multisplit round 0 still appends to build a clean delta prefix
  --sql-cdc-tail                            SQL scenario creates a CDC table, builds the base index, then leaves rounds with CDC update/delete/insert operations deferred (CDC prefix + raw-touched tail hybrid; compare with --sql-residual for the exact fallback)
  --sql-cdc-auto                            SQL scenario creates a CDC table with automatic deferred maintenance: each round writes data, then a worker catch-up maintenance pass incrementally appends a CDC delta split (or consolidates when drift requires) and publishes its mutation chain; write and maintenance latency are reported separately (baseline for --sql-cdc-tail)
  --sql-cdc-overlap                         With --sql-cdc-auto, overlap each round's write with the previous round's worker catch-up (pipelined): the first write runs alone, later writes run while the prior catch-up is building; rounds_wall_ms shows the overlapped wall time
  --sql-upsert-existing                     Non-CDC SQL scenario updates a rotating window of existing keys each round instead of appending new keys (plain upsert path; exercises non-CDC overlap/compaction and its query fallback)
  --sql-data-compact-every <n>              With --sql-upsert-existing, compact each bucket's active data files into one file before every n-th round (the write then runs and the round's worker catch-up rebuilds the text index for the replacement files); 0 disables data compaction. Local work dirs only.
  --gc-grace-seconds <n>                    Text index GC grace period recorded in the table's management config (default 3600; 0 lets GC reclaim superseded files during a long run)
  --sql-residual                            SQL scenario adds a residual predicate (exact-row fallback path)
  --sql-filter-only                         SQL scenario uses a filter-only query (no relevance ordering; exact-id order LIMIT) instead of ORDER BY text_score
  --sql-filter-unordered                    With --sql-filter-only, drop the ORDER BY id too: the planner rewrites to the text scan, healthy buckets use index candidates + exact verification and pending buckets scan exactly (implies --sql-filter-only)
  --sql-concurrent-maintenance              After the normal query measurement, run the queries while a background thread writes rounds and catches up the text index (latency/path/error statistics in search_concurrent_maintenance; quality is not comparable while rows move)
  --sql-concurrent-rounds <n>               Background write + catch-up rounds for --sql-concurrent-maintenance (default 3)
  --cold-query-start                        Clear the local split cache right before the measured queries (cold/new-generation split open)
  --warmup-queries <n>                      Run the first n queries once untimed before measuring (in-process reader/stats cache warm-up; 0 disables)
  --sql-select-body                         SQL scenario projects id and body (wide projection) instead of id only
  --sql-payload                             SQL scenario adds a deterministic 512-byte payload string column (bench-only; exercises top-k materialisation projection pruning)
  --sql-select-payload                      SQL scenario projects id and payload instead of id only (implies --sql-payload)
  --sql-s3-location <s3://bucket/prefix>    SQL scenario stores the table under this S3 location while the GT index stays under --work-dir; AWS_ENDPOINT/AWS_BUCKET/AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY configure the object store

Explicit-syntax fidelity benchmark:
  --query-mode explicit derives variants from each sanitized source query:
    phrase          "t1 t2"
    and             t1 AND t2
    or              t1 OR t2
    boost           t1^2 t2
    phrase_prefix_2 "t1 t2"*     (>= 2 eligible tokens)
    phrase_prefix_3 "t1 t2 t3"*  (>= 3 eligible tokens)
  The phrase-prefix `*` must follow the closing quote: `"t1 t2"*` is a
  PhrasePrefixQuery, while `"t1 t2*"` is a plain phrase and the analyzer drops
  the `*`.  A bare `t1*` wildcard is not generated: Tantivy 0.26 parses it as a
  plain term (`t1*` -> term `t1`), not a prefix or constant-score query.
  Eligible tokens are the sanitized query's unique whitespace-separated tokens
  in first-occurrence order, preferring tokens with an ASCII letter (so numeric
  terms such as `0^2` are skipped) and excluding boolean keywords.  Phrase
  variants are skipped with --no-positions or --tokenizer raw.  Variant IDs are
  `{source_qid}#{variant}`; --query-limit caps source plain queries BEFORE
  expansion (explicit: up to 6 variants per source, both: plain + up to 6).  A
  source query with fewer than 2 eligible tokens yields no explicit variants.
  Unspaced CJK queries (e.g. mmarco-zh under jieba) sanitize to a single
  whitespace-separated token, so they yield no explicit variants; use
  --query-mode both to keep measuring their plain form.
  --raw-queries loads query text verbatim (no sanitize_query) and uses the
  file as the final query set: explicit-variant derivation is skipped even if
  --query-mode explicit/both is passed, and output records query_mode=raw.
  Query IDs come from the file; an optional JSON "variant" string supplies the
  per-variant group label (a trailing `#{known_variant}`, e.g.
  `q1#phrase_prefix_3`, is also recognized; otherwise plain).  This is intended
  for small targeted files that already contain explicit syntax and guaranteed
  matches, e.g.
  {"id":"q1","text":"\"alpha beta\"*","variant":"phrase_prefix_2"}.
  Phrase queries still require term positions (default on).
  With --qrels, source queries without judged documents are dropped before
  expansion (existing behavior) and each variant inherits its source query's
  qrels; derived variants are never filtered out by a post-expansion qrels
  lookup.  For variants, qrels-based recall@10/DCG@10/NDCG@10/recall@100/MRR@10
  describe the original query intent even though the variant may only keep the
  first 2-3 eligible tokens, so prefer the exact-baseline fidelity metrics for
  explicit syntax.

  Fidelity metrics (all modes; existing keys unchanged):
    top_k_exact_order_match_rate   returned top-k ID sequence == exact GtIndex top-k sequence
    top_k_set_equal_rate           returned top-k ID set == exact GtIndex top-k set (order ignored)
    exact_top_k_recall             mean |returned top-k ∩ exact top-k| / |exact top-k|;
                                   1.0 when both are empty, 0.0 when exact is empty and returned
                                   is non-empty; unlike exact_top_k_overlap it does not divide by k
    non_empty_queries              number of queries whose exact baseline top-k list is non-empty
    top_k_overlap_at_100           mean fraction of returned top-k IDs present in exact top-100
                                   (same value as recall_at_k_vs_exact_bm25, explicit alias)
    recall_at_100_vs_exact_bm25    mean fraction of exact top-100 IDs recovered in returned top-100
    top_k_score_sequence_match_rate returned top-k BM25 scores == exact top-k scores within
                                    1e-4 relative tolerance (floor 1e-4); tie-aware (equal-score
                                    IDs may swap order); null in the SQL scenario, which does
                                    not project scores
  Qrels quality metrics (all modes; existing keys unchanged):
    recall_at_10                   relevant docs retrieved in top-10 / total relevant docs
    dcg_at_10                      mean raw DCG@10 over graded qrels
    ndcg_at_10                     mean normalized DCG@10
    recall_at_100                  relevant docs retrieved in top-100 / total relevant docs
    mrr_at_10                      mean reciprocal rank of first relevant result in top-10
  Aggregate qrels metrics are 0.0 when --qrels is not supplied (existing
  behaviour); per-variant groups without qrels report these fields as null.
  exact_top_k_overlap divides by k, so queries with fewer than k exact matches
  understate composition fidelity; pair exact_top_k_recall with
  non_empty_queries to separate ranking drift from empty-result queries.
  Exact order (and sometimes set) match can legitimately drop when BM25 scores
  tie across the top-k boundary; use overlap/recall and score sequence before
  reading an order mismatch as recall loss.  When variants are present, build
  runs add top-level `quality_by_variant` and `search_by_variant`, and each
  search-scenario sweep entry adds both breakdowns; qrels-derived per-variant
  fields are null when --qrels is not supplied.  In --query-mode both,
  aggregate quality/search values average over plain and variant queries
  together; compare the per-variant groups for mode-specific numbers.
  In the SQL filter-only scenarios the reference list is the exact id-sorted
  filter result rather than a BM25 ranking, matching the existing
  recall_at_k_vs_exact_bm25/filter_exact_match behaviour.

  Phrase-prefix scoring and composition: in Tantivy 0.26 a two-term phrase
  prefix (`"t1 t2"*`) scores a constant 1.0 (single-prefix scorer), while a
  3+ term phrase prefix (`"t1 t2 t3"*`) uses BM25 statistics from the
  Searcher.  Multi-split shards always compose one shard-wide searcher over
  all of the shard's splits, so explicit-syntax queries and phrase-prefix
  nodes use the shard's searcher statistics instead of per-split statistics
  (the former per-split drift is gone).  Plain queries keep the production
  cross-shard path: a single-shard plain query uses its local/searcher
  statistics, while a multi-shard plain query merges every shard's live
  corpus statistics so plain --shards > 1 quality is comparable with the
  exact single-index baseline.  Explicit queries keep shard-local searcher
  statistics (no cross-shard stats are supplied), matching production
  SQL/Python semantics.

  Forced-multi-split benchmark example (local work dir + explicit mode):
    LAKESOUL_TEXT_SPLIT_TARGET_BYTES=131072 \
    PROTOC=$HOME/.local/protoc-23.4/bin/protoc \
    cargo bench -p lakesoul-datafusion --bench text_index_bench -- \
      --scenario build \
      --corpus ~/data/lakesoul-text-bench/scifact/corpus.jsonl \
      --queries ~/data/lakesoul-text-bench/scifact/queries.jsonl \
      --qrels ~/data/lakesoul-text-bench/scifact/qrels.tsv \
      --limit 5183 --query-limit 100 --query-mode explicit \
      --tokenizer default --top-k 10 --candidates 100 \
      --work-dir /tmp/lakesoul_text_multisplit_scifact
  LAKESOUL_TEXT_SPLIT_TARGET_BYTES is the existing build-time split-size
  setting (not a user/query parameter); a small value forces multiple splits
  so the composed read path is exercised.
  Use --query-mode both to measure plain and explicit queries together, and
  --scenario search --reuse to sweep candidate counts.  Multi-split read-time
  composition (one shard-wide searcher over all of a shard's splits) is the
  default production read path; no environment switch is needed.
  For targeted raw explicit queries (guaranteed phrase-prefix matches), put
  the final query strings in the queries file and pass --raw-queries (with or
  without --query-mode; expansion is skipped and labels come from the file).
  Dataset files must be the normalized {"id","text"} corpus/queries and
  qid<TAB>0<TAB>docid<TAB>grade qrels written by
  script/benchmark/text/download.py (raw BEIR _id files and header qrels are
  not accepted by this harness).
"#
    .to_string()
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args::default();
    let mut iter = std::env::args().skip(1);
    while let Some(flag) = iter.next() {
        let mut value = || -> Result<String, String> {
            iter.next()
                .ok_or_else(|| format!("missing value for {flag}"))
        };
        match flag.as_str() {
            "--scenario" => {
                args.scenario = match value()?.as_str() {
                    "build" => Scenario::Build,
                    "search" => Scenario::Search,
                    "stream" => Scenario::Stream,
                    "trigger" => Scenario::Trigger,
                    "sql" => Scenario::Sql,
                    other => return Err(format!("unknown scenario: {other}")),
                }
            }
            "--corpus" => args.corpus = value()?.into(),
            "--queries" => args.queries = value()?.into(),
            "--qrels" => args.qrels = Some(value()?.into()),
            "--query-mode" => {
                args.query_mode = match value()?.as_str() {
                    "plain" => QueryMode::Plain,
                    "explicit" => QueryMode::Explicit,
                    "both" => QueryMode::Both,
                    other => return Err(format!("unknown query mode: {other}")),
                }
            }
            "--raw-queries" => args.raw_queries = true,
            "--limit" => args.limit = parse_num(&value()?)?,
            "--query-limit" => args.query_limit = parse_num(&value()?)?,
            "--work-dir" => args.work_dir = value()?.into(),
            "--out" => args.out = Some(value()?.into()),
            "--tokenizer" => args.tokenizer = value()?,
            "--no-positions" => args.with_positions = false,
            "--stored" => args.stored = true,
            "--shards" => args.shards = parse_num(&value()?)?,
            "--top-k" => args.top_k = parse_num(&value()?)?,
            "--candidates" => args.candidates = parse_num(&value()?)?,
            "--candidate-sweep" => {
                args.candidate_sweep = value()?
                    .split(',')
                    .map(|part| parse_num(part.trim()))
                    .collect::<Result<_, _>>()?
            }
            "--no-verify" => args.verify = false,
            "--clear-split-cache" => args.clear_split_cache = true,
            "--reuse" => args.reuse = true,
            "--rounds" => args.rounds = parse_num(&value()?)?,
            "--per-round" => args.per_round = parse_num(&value()?)?,
            "--checkpoint-every" => args.checkpoint_every = parse_num(&value()?)?.max(1),
            "--policy" => {
                args.policy = match value()?.as_str() {
                    "none" => Policy::None,
                    "auto" => Policy::Auto,
                    "periodic" => Policy::Periodic,
                    "always" => Policy::Always,
                    other => return Err(format!("unknown policy: {other}")),
                }
            }
            "--max-delta-ratio" => {
                args.max_delta_ratio = value()?
                    .parse()
                    .map_err(|e| format!("invalid max-delta-ratio: {e}"))?
            }
            "--period" => args.period = parse_num(&value()?)?.max(1),
            "--drift" => {
                args.drift = match value()?.as_str() {
                    "append" | "uniform" => Drift::Append,
                    "rewrite" => Drift::Rewrite,
                    "delete" => Drift::Delete,
                    "topic-shift" | "shift" => Drift::TopicShift,
                    other => return Err(format!("unknown drift: {other}")),
                }
            }
            "--table" => args.table = value()?,
            "--sql-hash-buckets" => args.sql_hash_buckets = parse_num(&value()?)?,
            "--sql-format" => args.sql_format = value()?,
            "--sql-deferred" => args.sql_deferred = true,
            "--sql-defer-tail" => args.sql_defer_tail = true,
            "--sql-defer-tail-multisplit" => args.sql_defer_tail_multisplit = true,
            "--sql-defer-tail-overlap" => args.sql_defer_tail_overlap = true,
            "--sql-defer-tail-updates" => args.sql_defer_tail_updates = true,
            "--sql-cdc-tail" => args.sql_cdc_tail = true,
            "--sql-cdc-auto" => args.sql_cdc_auto = true,
            "--sql-cdc-overlap" => args.sql_cdc_overlap = true,
            "--sql-upsert-existing" => args.sql_upsert_existing = true,
            "--sql-data-compact-every" => {
                args.sql_data_compact_every = parse_num(&value()?)?;
            }
            "--gc-grace-seconds" => {
                args.gc_grace_seconds = value()?
                    .parse()
                    .map_err(|e| format!("invalid gc-grace-seconds: {e}"))?
            }
            "--sql-residual" => args.sql_residual = true,
            "--sql-filter-only" => args.sql_filter_only = true,
            "--sql-filter-unordered" => args.sql_filter_unordered = true,
            "--sql-concurrent-maintenance" => {
                args.sql_concurrent_maintenance = true;
            }
            "--sql-concurrent-rounds" => {
                args.sql_concurrent_rounds = parse_num(&value()?)?.max(1);
            }
            "--cold-query-start" => args.cold_query_start = true,
            "--warmup-queries" => args.warmup_queries = parse_num(&value()?)?,
            "--sql-select-body" => args.sql_select_body = true,
            "--sql-payload" => args.sql_payload = true,
            "--sql-select-payload" => {
                args.sql_payload = true;
                args.sql_select_payload = true;
            }
            "--sql-s3-location" => args.sql_s3_location = Some(value()?),
            "-h" | "--help" => {
                println!("{}", usage());
                std::process::exit(0);
            }
            // Passed by `cargo bench` to harness=false binaries.
            "--bench" | "--test" => {}
            other => return Err(format!("unknown argument: {other}\n\n{}", usage())),
        }
    }
    if args.sql_select_payload && args.sql_select_body {
        return Err(
            "--sql-select-payload and --sql-select-body are mutually exclusive"
                .to_string(),
        );
    }
    if args.sql_filter_unordered {
        // Unordered filter-only shares every reference/explain rule with the
        // ordered filter-only scenario; only the SQL ORDER BY clause differs.
        args.sql_filter_only = true;
    }
    if args.sql_concurrent_maintenance
        && (args.sql_cdc_tail || args.sql_cdc_auto || args.sql_deferred)
    {
        return Err(
            "--sql-concurrent-maintenance supports non-CDC indexed SQL scenarios; it is not available with --sql-deferred or --sql-cdc-tail/--sql-cdc-auto"
                .to_string(),
        );
    }
    if args.corpus.as_os_str().is_empty() {
        return Err("--corpus is required".to_string());
    }
    if args.sql_defer_tail_multisplit && args.rounds < 2 {
        return Err(
            "--sql-defer-tail-multisplit requires --rounds >= 2: the first round is caught up into the prefix and the remaining rounds form the tail"
                .to_string(),
        );
    }
    if args.sql_defer_tail_overlap
        && !(args.sql_defer_tail_multisplit && args.sql_defer_tail_updates)
    {
        return Err(
            "--sql-defer-tail-overlap requires --sql-defer-tail-multisplit and --sql-defer-tail-updates"
                .to_string(),
        );
    }
    if args.sql_defer_tail_overlap && args.rounds < 3 {
        return Err(
            "--sql-defer-tail-overlap requires --rounds >= 3: round 0 builds a clean delta prefix, round 1 catches up overlapping updates into a non-clean prefix, later rounds form the tail"
                .to_string(),
        );
    }
    if args.sql_defer_tail_updates
        && !(args.sql_defer_tail || args.sql_defer_tail_multisplit)
    {
        return Err(
            "--sql-defer-tail-updates requires --sql-defer-tail or --sql-defer-tail-multisplit"
                .to_string(),
        );
    }
    if args.sql_cdc_tail && args.sql_cdc_auto {
        return Err(
            "--sql-cdc-tail and --sql-cdc-auto are mutually exclusive: one leaves CDC maintenance pending, the other catches it up after every round"
                .to_string(),
        );
    }
    if args.sql_cdc_overlap && !args.sql_cdc_auto {
        return Err(
            "--sql-cdc-overlap requires --sql-cdc-auto: it overlaps writes with the automatic worker catch-up"
                .to_string(),
        );
    }
    if args.sql_cdc_overlap && args.rounds < 2 {
        return Err(
            "--sql-cdc-overlap requires --rounds >= 2: the first write cannot overlap a previous catch-up"
                .to_string(),
        );
    }
    if (args.sql_cdc_tail || args.sql_cdc_auto)
        && (args.sql_defer_tail
            || args.sql_defer_tail_multisplit
            || args.sql_defer_tail_overlap
            || args.sql_defer_tail_updates
            || args.sql_deferred
            || args.sql_filter_only
            || args.sql_payload
            || args.sql_select_payload)
    {
        return Err(
            "--sql-cdc-tail/--sql-cdc-auto are self-contained CDC scenarios: do not combine them with --sql-defer-*/--sql-deferred/--sql-filter-only/--sql-payload".to_string(),
        );
    }
    if (args.sql_cdc_tail || args.sql_cdc_auto) && args.rounds == 0 {
        return Err(
            "--sql-cdc-tail/--sql-cdc-auto require --rounds >= 1: rounds apply CDC update/delete/insert operations"
                .to_string(),
        );
    }
    if args.sql_upsert_existing
        && (args.sql_cdc_tail
            || args.sql_cdc_auto
            || args.sql_defer_tail
            || args.sql_defer_tail_multisplit
            || args.sql_defer_tail_overlap
            || args.sql_defer_tail_updates
            || args.sql_filter_only)
    {
        return Err(
            "--sql-upsert-existing is the non-CDC plain-upsert scenario: do not combine it with CDC/tail/filter-only modes"
                .to_string(),
        );
    }
    if args.sql_upsert_existing && args.per_round > args.limit.max(1) {
        return Err(
            "--sql-upsert-existing requires --per-round <= --limit so one round updates distinct existing keys"
                .to_string(),
        );
    }
    if args.sql_data_compact_every > 0
        && (!args.sql_upsert_existing
            || args.sql_deferred
            || args.sql_filter_only
            || args.sql_defer_tail
            || args.sql_defer_tail_multisplit
            || args.sql_defer_tail_overlap
            || args.sql_defer_tail_updates
            || args.sql_cdc_tail
            || args.sql_cdc_auto
            || args.sql_s3_location.is_some())
    {
        return Err(
            "--sql-data-compact-every requires the plain non-CDC local --sql-upsert-existing scenario with per-round worker catch-up"
                .to_string(),
        );
    }
    if args.queries.as_os_str().is_empty() {
        return Err("--queries is required".to_string());
    }
    if !matches!(args.sql_format.as_str(), "parquet" | "vortex") {
        return Err(format!("unknown sql format: {}", args.sql_format));
    }
    Ok(args)
}

fn parse_num(value: &str) -> Result<usize, String> {
    value
        .parse()
        .map_err(|e| format!("invalid number '{value}': {e}"))
}

/// Natural-language queries may contain characters Tantivy's query parser
/// treats as syntax (`+`, `-`, `(`, `:` ...).  A serving layer must escape
/// them; the benchmark normalizes each query to words before it reaches the
/// parser, so every query is comparable across configurations.
fn sanitize_query(query: &str) -> String {
    let cleaned: String = query
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c.is_whitespace() {
                c
            } else {
                ' '
            }
        })
        .collect();
    cleaned.split_whitespace().collect::<Vec<_>>().join(" ")
}

// ---------------------------------------------------------------------------
// Dataset
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Doc {
    key: u64,
    text: String,
}

/// Explicit-syntax query variant derived from a sanitized natural-language
/// query.  Plain queries carry `None` and are reported under the `plain`
/// group in per-variant breakdowns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum QueryVariant {
    /// `"t1 t2"`
    Phrase,
    /// `t1 AND t2`
    And,
    /// `t1 OR t2`
    Or,
    /// `t1^2 t2`
    Boost,
    /// `"t1 t2"*` — Tantivy phrase prefix; `*` follows the closing quote.
    PhrasePrefix2,
    /// `"t1 t2 t3"*` — 3+ term phrase prefix; uses Searcher BM25 statistics.
    PhrasePrefix3,
}

impl QueryVariant {
    /// Generation order.  Deterministic so query IDs, grouping and JSON keys
    /// are stable across runs.
    const ALL: [QueryVariant; 6] = [
        Self::Phrase,
        Self::And,
        Self::Or,
        Self::Boost,
        Self::PhrasePrefix2,
        Self::PhrasePrefix3,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::Phrase => "phrase",
            Self::And => "and",
            Self::Or => "or",
            Self::Boost => "boost",
            Self::PhrasePrefix2 => "phrase_prefix_2",
            Self::PhrasePrefix3 => "phrase_prefix_3",
        }
    }

    /// Whether the query requires term positions in the index.
    fn requires_positions(self) -> bool {
        matches!(
            self,
            Self::Phrase | Self::PhrasePrefix2 | Self::PhrasePrefix3
        )
    }
}

/// Group label for per-variant metrics; plain queries use `None`.
fn variant_label(variant: Option<QueryVariant>) -> &'static str {
    variant.map(QueryVariant::as_str).unwrap_or("plain")
}

/// Sanitized tokens eligible for explicit-syntax variants.
///
/// `sanitize_query` has already reduced the source query to whitespace-
/// separated alphanumeric tokens.  Unique tokens keep first-occurrence order.
/// When any token contains an ASCII letter, only those tokens are used
/// (numeric-only terms such as `0` are skipped to avoid parser edge cases);
/// queries with no ASCII-letter token (for example CJK queries) fall back to
/// any alphabetic token.  Tantivy boolean keywords are excluded so generated
/// forms stay valid syntax.
fn explicit_tokens(sanitized: &str) -> Vec<&str> {
    let mut seen = HashSet::new();
    let tokens: Vec<&str> = sanitized
        .split_whitespace()
        .filter(|token| !matches!(*token, "AND" | "OR" | "NOT" | "IN" | "TO"))
        .filter(|token| token.chars().all(char::is_alphanumeric))
        .filter(|token| seen.insert(*token))
        .collect();
    let ascii: Vec<&str> = tokens
        .iter()
        .copied()
        .filter(|token| token.chars().any(|c| c.is_ascii_alphabetic()))
        .collect();
    if ascii.is_empty() {
        tokens
            .into_iter()
            .filter(|token| token.chars().any(char::is_alphabetic))
            .collect()
    } else {
        ascii
    }
}

/// Build one variant query string, or `None` when there are too few tokens.
///
/// Tantivy's phrase-prefix operator is written after the closing quote
/// (`"t1 t2"*`); the `*` is not inside the phrase.  A bare `t1*` term is not
/// generated because Tantivy 0.26 parses it as a plain `TermQuery` after
/// analysis, not as a prefix or constant-score query.
fn explicit_variant_text(variant: QueryVariant, tokens: &[&str]) -> Option<String> {
    let text = match variant {
        QueryVariant::Phrase if tokens.len() >= 2 => {
            format!("\"{} {}\"", tokens[0], tokens[1])
        }
        QueryVariant::And if tokens.len() >= 2 => {
            format!("{} AND {}", tokens[0], tokens[1])
        }
        QueryVariant::Or if tokens.len() >= 2 => {
            format!("{} OR {}", tokens[0], tokens[1])
        }
        QueryVariant::Boost if tokens.len() >= 2 => {
            format!("{}^2 {}", tokens[0], tokens[1])
        }
        QueryVariant::PhrasePrefix2 if tokens.len() >= 2 => {
            format!("\"{} {}\"*", tokens[0], tokens[1])
        }
        QueryVariant::PhrasePrefix3 if tokens.len() >= 3 => {
            format!("\"{} {} {}\"*", tokens[0], tokens[1], tokens[2])
        }
        _ => return None,
    };
    Some(text)
}

/// Deterministic explicit-syntax variants of one source query.
///
/// Phrase variants are skipped when the index has no positions or uses the
/// `raw` tokenizer (which analyzes a whole phrase into one token).  All other
/// variants only use alphanumeric tokens with a reserved-keyword filter, so
/// they are valid `QueryParser` forms; no variant is emitted when there are
/// not enough eligible tokens.
fn explicit_variants(source: &Query, phrase_supported: bool) -> Vec<Query> {
    let tokens = explicit_tokens(&source.text);
    QueryVariant::ALL
        .iter()
        .filter_map(|&variant| {
            if variant.requires_positions() && !phrase_supported {
                return None;
            }
            let text = explicit_variant_text(variant, &tokens)?;
            Some(Query {
                id: format!("{}#{}", source.id, variant.as_str()),
                text,
                variant: Some(variant),
                file_variant: None,
            })
        })
        .collect()
}

struct Query {
    id: String,
    text: String,
    /// `None` for a loaded query; otherwise the explicit-syntax variant
    /// derived from its source query.
    variant: Option<QueryVariant>,
    /// Group label supplied by a `--raw-queries` file (optional JSON
    /// `"variant"` string).  When set, per-variant breakdowns use this label
    /// instead of the derived variant name or `plain`.
    file_variant: Option<String>,
}

/// Group label for per-variant metrics: a raw query file's optional
/// `"variant"` field wins, then derived variant names, then `plain`.
fn query_group_label(query: &Query) -> String {
    if let Some(label) = &query.file_variant {
        return label.clone();
    }
    variant_label(query.variant).to_string()
}

/// Query ID -> judged document key -> grade.
type Qrels = HashMap<String, HashMap<u64, u32>>;

/// Expand loaded source queries for `--query-mode` and map each derived
/// variant to its source query's qrels.
///
/// Kept pure so qrels inheritance and `both`-mode grouping can be unit-tested
/// without building an index.  Source qrels entries are retained: they serve
/// the plain queries in `both` mode and preserve the judged-document set for
/// stream/trigger drift rounds.  Every expanded query looks up exactly one
/// judged map by its own ID, so `both` mode counts plain and variant queries
/// separately without folding two sources' qrels into one query.
fn expand_queries(
    queries: Vec<Query>,
    qrels: Qrels,
    query_mode: QueryMode,
    phrase_supported: bool,
) -> Result<(Vec<Query>, Qrels), String> {
    let source_query_count = queries.len();
    match query_mode {
        QueryMode::Plain => Ok((queries, qrels)),
        QueryMode::Explicit | QueryMode::Both => {
            let mut expanded: Vec<Query> = Vec::new();
            let mut expanded_qrels: Qrels = qrels.clone();
            for source in &queries {
                let judged = qrels.get(&source.id);
                if query_mode == QueryMode::Both {
                    expanded.push(Query {
                        id: source.id.clone(),
                        text: source.text.clone(),
                        variant: None,
                        file_variant: None,
                    });
                }
                // Derived variants inherit the source query's qrels.  They are
                // never filtered by a post-expansion qrels lookup, so
                // explicit-only runs keep every generated variant.
                for variant in explicit_variants(source, phrase_supported) {
                    if let Some(judged) = judged {
                        expanded_qrels.insert(variant.id.clone(), judged.clone());
                    }
                    expanded.push(variant);
                }
            }
            let mut seen_ids = HashSet::new();
            for query in &expanded {
                if !seen_ids.insert(query.id.as_str()) {
                    return Err(format!(
                        "duplicate query id after explicit expansion: {}",
                        query.id
                    ));
                }
            }
            if expanded.is_empty() {
                return Err(format!(
                    "no explicit query variants could be derived from {source_query_count} \
                     source queries (each variant needs at least two eligible tokens; phrase \
                     variants also need term positions and a tokenizer other than raw; \
                     unspaced CJK queries sanitize to a single token and yield no variants — \
                     use --query-mode both to keep their plain form)"
                ));
            }
            Ok((expanded, expanded_qrels))
        }
    }
}

struct Dataset {
    docs: Vec<Doc>,
    queries: Vec<Query>,
    /// Loaded source queries before optional explicit-variant expansion
    /// (equal to `queries.len()` in plain/raw modes).
    source_query_count: usize,
    /// qid -> doc key -> grade, restricted to the loaded corpus.
    qrels: HashMap<String, HashMap<u64, u32>>,
}

impl Dataset {
    fn load(args: &Args) -> Result<Self, String> {
        let mut docs = Vec::new();
        let mut key_by_id: HashMap<String, u64> = HashMap::new();
        for line in reader(&args.corpus)?.lines() {
            let line = line.map_err(|e| format!("read line: {e}"))?;
            if line.trim().is_empty() {
                continue;
            }
            if docs.len() >= args.limit {
                break;
            }
            let value: Value =
                serde_json::from_str(&line).map_err(|e| format!("corpus line: {e}"))?;
            let id = value
                .get("id")
                .and_then(Value::as_str)
                .ok_or_else(|| "corpus entry without an id".to_string())?
                .to_string();
            let text = value
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let key = docs.len() as u64;
            key_by_id.insert(id, key);
            docs.push(Doc { key, text });
        }

        let mut queries: Vec<Query> = Vec::new();
        for line in reader(&args.queries)?.lines() {
            let line = line.map_err(|e| format!("read line: {e}"))?;
            if line.trim().is_empty() {
                continue;
            }
            let value: Value =
                serde_json::from_str(&line).map_err(|e| format!("query line: {e}"))?;
            let id = value
                .get("id")
                .and_then(Value::as_str)
                .ok_or_else(|| "query entry without an id".to_string())?
                .to_string();
            let text = value
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let file_variant = if args.raw_queries {
                if let Some(label) = value.get("variant").and_then(Value::as_str) {
                    Some(label.to_string())
                } else {
                    // Also accept the derived `{source_qid}#{variant}` ID
                    // convention for file-supplied grouping labels.
                    id.rsplit_once('#')
                        .map(|(_, suffix)| suffix)
                        .filter(|suffix| {
                            QueryVariant::ALL
                                .iter()
                                .any(|variant| variant.as_str() == *suffix)
                        })
                        .map(str::to_string)
                }
            } else {
                None
            };
            queries.push(Query {
                id,
                // `--raw-queries` is for targeted query files that already
                // carry explicit syntax; pass their text through unchanged and
                // let the file own IDs (and optional variant labels).
                text: if args.raw_queries {
                    text
                } else {
                    sanitize_query(&text)
                },
                variant: None,
                file_variant,
            });
        }

        let mut qrels: HashMap<String, HashMap<u64, u32>> = HashMap::new();
        if let Some(path) = &args.qrels {
            for line in reader(path)?.lines() {
                let line = line.map_err(|e| format!("read line: {e}"))?;
                if line.trim().is_empty() {
                    continue;
                }
                let fields: Vec<&str> = line.split('\t').collect();
                if fields.len() < 4 {
                    continue;
                }
                let (qid, docid, grade) = (fields[0], fields[2], fields[3]);
                let Some(key) = key_by_id.get(docid) else {
                    continue;
                };
                let grade: u32 = grade.trim().parse().unwrap_or(1);
                qrels
                    .entry(qid.to_string())
                    .or_default()
                    .insert(*key, grade);
            }
            // Keep only queries that have at least one judged document in the
            // loaded corpus, and drop judged documents outside it.
            queries.retain(|query| {
                qrels
                    .get(&query.id)
                    .is_some_and(|judged| !judged.is_empty())
            });
        } else {
            // Without qrels, quality is only measured against the exact BM25
            // baseline.
            qrels.clear();
        }
        if queries.len() > args.query_limit {
            queries.truncate(args.query_limit);
        }
        if args.qrels.is_some() && queries.is_empty() {
            return Err("no query has a judged document in the loaded corpus".to_string());
        }
        let source_query_count = queries.len();
        // `--query-limit` caps the source plain queries above; expansion below
        // may multiply them (up to 7 queries per source in `both` mode), which
        // keeps the run bounded while preserving enough data per variant.
        let phrase_supported = args.with_positions && args.tokenizer != "raw";
        let (queries, qrels) = if args.raw_queries {
            // A raw query file is the final query set: IDs and optional
            // `"variant"` group labels come from the file, so neither
            // sanitization nor derived-variant expansion is applied even when
            // `--query-mode` is explicit/both.
            (queries, qrels)
        } else {
            expand_queries(queries, qrels, args.query_mode, phrase_supported)?
        };
        Ok(Self {
            docs,
            queries,
            source_query_count,
            qrels,
        })
    }

    /// Documents used as the update pool: everything after the base limit.
    /// Held-out documents from the tail of the corpus (a disjoint id range
    /// from the base prefix), so appends simulate a distribution shift.
    fn load_pool(args: &Args) -> Result<DocPool, String> {
        let mut docs: Vec<Doc> = Vec::new();
        let mut seen = 0usize;
        for line in reader(&args.corpus)?.lines() {
            let line = line.map_err(|e| format!("read line: {e}"))?;
            if line.trim().is_empty() {
                continue;
            }
            let key = seen;
            seen += 1;
            if key < args.limit {
                continue;
            }
            let value: Value =
                serde_json::from_str(&line).map_err(|e| format!("corpus line: {e}"))?;
            let text = value
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            docs.push(Doc {
                key: key as u64,
                text,
            });
        }
        Ok(DocPool::new(docs))
    }
}

/// A reusable pool of corpus documents for update/insert workloads.
///
/// The corpus tail is finite (3,183 documents for the SciFact benchmark with
/// the default 2,000-document base).  A long-running benchmark needs many
/// more updates than that: once the tail was drained, the old owner of this
/// code fell back to one constant generated string, which made every query
/// stop matching after ~18 rounds and silently turned later quality numbers
/// into zeros.  Cycle the held-out documents instead, adding a unique suffix
/// on every replay so that replayed keys are still distinct documents and
/// query terms keep matching real corpus text.  The suffix tokens are not
/// query terms, so BM25 ranking over the query terms stays meaningful.
struct DocPool {
    docs: Vec<Doc>,
    next: usize,
    generation: u64,
    emitted: u64,
}

impl DocPool {
    fn new(docs: Vec<Doc>) -> Self {
        Self {
            docs,
            next: 0,
            generation: 0,
            emitted: 0,
        }
    }

    fn pop(&mut self) -> Option<Doc> {
        if self.docs.is_empty() {
            return None;
        }
        let index = self.next;
        self.next += 1;
        if self.next >= self.docs.len() {
            self.next = 0;
            self.generation += 1;
        }
        let mut doc = self.docs[index].clone();
        if self.generation > 0 {
            self.emitted += 1;
            doc.text
                .push_str(&format!(" lakesoulcycle{}", self.emitted));
        }
        Some(doc)
    }
}

fn reader(path: &Path) -> Result<Box<dyn BufRead>, String> {
    let file =
        fs::File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    Ok(Box::new(BufReader::new(file)))
}

// ---------------------------------------------------------------------------
// Work dir / IO helpers
// ---------------------------------------------------------------------------

fn prepare_work_dir(path: &Path) -> Result<PathBuf, String> {
    fs::create_dir_all(path).map_err(|e| format!("create work dir: {e}"))?;
    Ok(path.to_path_buf())
}

fn clean_work_dir(path: &Path) -> Result<(), String> {
    let index_dir = path.join("_text_index");
    if index_dir.exists() {
        fs::remove_dir_all(&index_dir).map_err(|e| format!("clean index: {e}"))?;
    }
    for file in find_data_files(path) {
        let _ = fs::remove_file(file);
    }
    let gt = path.join("_gt_index");
    if gt.exists() {
        let _ = fs::remove_dir_all(gt);
    }
    Ok(())
}

fn find_data_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name == "_text_index")
                    || path.file_name().is_some_and(|name| name == "_gt_index")
                {
                    continue;
                }
                stack.push(path);
            } else if path
                .extension()
                .is_some_and(|ext| ext == "parquet" || ext == "vortex")
            {
                out.push(path);
            }
        }
    }
    out.sort();
    out
}

fn index_size_bytes(root: &Path) -> u64 {
    let mut total = 0u64;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if let Ok(meta) = path.metadata() {
                total += meta.len();
            }
        }
    }
    total
}

/// Uploaded text index splits under the benchmark table directory.
fn index_split_count(root: &Path) -> usize {
    let mut total = 0usize;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|ext| ext == "split") {
                total += 1;
            }
        }
    }
    total
}

fn rss_mb() -> f64 {
    status_kb("VmRSS").unwrap_or(0) as f64 / 1024.0
}

fn peak_rss_mb() -> f64 {
    status_kb("VmHWM").unwrap_or(0) as f64 / 1024.0
}

fn status_kb(key: &str) -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix(key) {
            let value = rest.trim_start_matches(':').trim();
            return value
                .split_whitespace()
                .next()
                .and_then(|value| value.parse().ok());
        }
    }
    None
}

fn print_summary(value: &Value) {
    println!("{}", serde_json::to_string_pretty(value).unwrap());
}

fn write_summary(args: &Args, value: &Value) -> Result<(), String> {
    if let Some(path) = &args.out {
        fs::write(path, serde_json::to_vec_pretty(value).unwrap())
            .map_err(|e| format!("write {}: {e}", path.display()))?;
    }
    Ok(())
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(PK_COLUMN, DataType::UInt64, false),
        Field::new(DOC_COLUMN, DataType::Utf8, true),
    ]))
}

fn sql_payload(key: u64) -> String {
    let mut state = key
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    let mut payload = String::with_capacity(PAYLOAD_BYTES);
    for _ in 0..PAYLOAD_BYTES {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        payload.push((b'a' + ((state >> 33) % 26) as u8) as char);
    }
    payload
}

fn doc_batch_sql(
    docs: &[(u64, String)],
    payload: bool,
    cdc_ops: Option<&[&str]>,
) -> Result<RecordBatch, String> {
    // The SQL table declares `id BIGINT`, so the batch uses Int64 ids.
    let mut fields = vec![
        Field::new(PK_COLUMN, DataType::Int64, false),
        Field::new(DOC_COLUMN, DataType::Utf8, true),
    ];
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(arrow::array::Int64Array::from(
            docs.iter().map(|(key, _)| *key as i64).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            docs.iter()
                .map(|(_, text)| text.clone())
                .collect::<Vec<_>>(),
        )),
    ];
    if payload {
        fields.push(Field::new(PAYLOAD_COLUMN, DataType::Utf8, true));
        columns.push(Arc::new(StringArray::from(
            docs.iter()
                .map(|(key, _)| sql_payload(*key))
                .collect::<Vec<_>>(),
        )));
    }
    if let Some(ops) = cdc_ops {
        if ops.len() != docs.len() {
            return Err("CDC op count does not match document count".to_string());
        }
        fields.push(Field::new("op", DataType::Utf8, true));
        columns.push(Arc::new(StringArray::from(ops.to_vec())));
    }
    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(schema, columns).map_err(|e| format!("document batch: {e}"))
}

fn doc_batch(docs: &[(u64, String)]) -> Result<RecordBatch, String> {
    let ids: Vec<u64> = docs.iter().map(|(key, _)| *key).collect();
    let texts: Vec<String> = docs.iter().map(|(_, text)| text.clone()).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(UInt64Array::from(ids)) as ArrayRef,
            Arc::new(StringArray::from(texts)) as ArrayRef,
        ],
    )
    .map_err(|e| format!("document batch: {e}"))
}

/// Write documents as LakeSoul data files under `work_dir`, hash-distributed
/// over `shards` buckets (the production write path supplies the bucket ids
/// in the file names).
async fn write_docs(
    work_dir: &Path,
    shards: usize,
    format: PhysicalFormat,
    docs: &[(u64, String)],
) -> Result<Vec<String>, String> {
    // The io writer runs with `target_partitions = 1`, so a caller owns one
    // bucket (production distributed writers do the same).  Distribute the
    // rows by `key % shards` and name each file with its bucket id.
    let mut files = Vec::new();
    if shards <= 1 {
        files.extend(write_group(work_dir, format, docs).await?);
        return Ok(files);
    }
    let mut groups: Vec<Vec<(u64, String)>> = vec![Vec::new(); shards];
    for (key, text) in docs {
        groups[*key as usize % shards].push((*key, text.clone()));
    }
    for (bucket, group) in groups.iter().enumerate() {
        if group.is_empty() {
            continue;
        }
        for file in write_group(work_dir, format, group).await? {
            files.push(rename_bucket(&file, bucket)?);
        }
    }
    Ok(files)
}

/// Write one group of documents with a single-bucket writer.
async fn write_group(
    work_dir: &Path,
    format: PhysicalFormat,
    docs: &[(u64, String)],
) -> Result<Vec<String>, String> {
    let config = LakeSoulIOConfigBuilder::new()
        .with_prefix(work_dir.to_string_lossy().to_string())
        .with_schema(schema())
        .with_primary_keys(vec![PK_COLUMN.to_string()])
        .with_hash_bucket_num("1")
        .with_physical_format(format)
        .with_batch_size(WRITE_BATCH_SIZE)
        .build();
    let mut writer = create_writer_with_io_config(config)
        .await
        .map_err(|e| format!("create writer: {e}"))?;
    for chunk in docs.chunks(WRITE_BATCH_SIZE) {
        let batch = doc_batch(chunk)?;
        writer
            .write_record_batch(batch)
            .await
            .map_err(|e| format!("write batch: {e}"))?;
    }
    let outputs = writer
        .flush_and_close()
        .await
        .map_err(|e| format!("flush: {e}"))?;
    Ok(outputs.into_iter().map(|output| output.file_path).collect())
}

/// Rename a written file's `_0000` suffix to the actual bucket id.
fn rename_bucket(file: &str, bucket: usize) -> Result<String, String> {
    let (prefix, local) = match file.strip_prefix("file://") {
        Some(rest) => ("file://", rest),
        None => ("", file),
    };
    let path = Path::new(local);
    let stem = path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .ok_or_else(|| format!("unexpected data file name: {file}"))?;
    let base = stem
        .rsplit_once('_')
        .map(|(base, _)| base)
        .ok_or_else(|| format!("unexpected data file name: {file}"))?;
    let extension = path
        .extension()
        .and_then(|extension| extension.to_str())
        .unwrap_or("parquet");
    let renamed = path.with_file_name(format!("{base}_{bucket:04}.{extension}"));
    fs::rename(path, &renamed).map_err(|e| format!("rename {file}: {e}"))?;
    Ok(format!("{prefix}{}", renamed.display()))
}

// ---------------------------------------------------------------------------
// Text index configuration
// ---------------------------------------------------------------------------

fn text_config(args: &Args) -> TextIndexConfig {
    let _ = &args.tokenizer;
    TextIndexConfig {
        column_name: DOC_COLUMN.to_string(),
        tokenizer: args.tokenizer.clone(),
        with_positions: args.with_positions,
        stored: args.stored,
    }
}

fn table_config(args: &Args, rebuild_mode: &str, ratio: f32) -> TextIndexTableConfig {
    TextIndexTableConfig {
        column: DOC_COLUMN.to_string(),
        name: None,
        params: TextIndexParams {
            tokenizer: args.tokenizer.clone(),
            with_positions: args.with_positions,
            stored: args.stored,
        },
        management: IndexManagementConfig {
            rebuild_mode: rebuild_mode.to_string(),
            max_delta_ratio: ratio,
            shard_max_delta_ratio: 0.1,
            // Production defaults: superseded generations are collected
            // after the grace period, so index size includes files still
            // protected for in-flight readers.  A long-run benchmark can pass
            // `--gc-grace-seconds 0` to model the post-grace steady state.
            gc_enabled: true,
            gc_grace_seconds: args.gc_grace_seconds,
            gc_keep_generations: 1,
        },
    }
}

fn bench_store() -> Arc<dyn ObjectStore> {
    Arc::new(LocalFileSystem::new())
}

async fn bench_catalog() -> Result<IndexCatalog<TextSplitEntry>, String> {
    lakesoul_metadata::MetaDataClient::from_env()
        .await
        .map(|client| client.index_catalog(IndexKind::Text))
        .map_err(|e| format!("metadata client: {e}"))
}

fn prefixes_of(files: &[String], column: &str) -> Vec<String> {
    let mut prefixes = Vec::new();
    let mut seen = HashSet::new();
    for file in files {
        let prefix =
            shard_index_prefix(std::slice::from_ref(file), IndexKind::Text, column);
        if seen.insert(prefix.clone()) {
            prefixes.push(prefix);
        }
    }
    prefixes
}

fn resolved_of(prefix: &str, view: &IndexCommitView<TextSplitEntry>) -> ResolvedIndex {
    ResolvedIndex {
        kind: IndexKind::Text,
        index_prefix: prefix.to_string(),
        commit_id: view.commit_id,
        generation: view.generation,
        version: view.version,
        header: view.header.clone(),
        segments: serde_json::to_value(&view.segments).unwrap_or(Value::Array(vec![])),
        mutation_head: None,
        mutation_records: 0,
    }
}

// ---------------------------------------------------------------------------
// Search
// ---------------------------------------------------------------------------

struct SearchOutcome {
    /// Merged candidate ids, best score first.
    ids: Vec<u64>,
    /// BM25 score aligned with `ids`.  Empty for paths that do not project a
    /// score (the SQL scenario).
    scores: Vec<f32>,
    candidates: usize,
    dropped_stale: usize,
    verify_ms: f64,
}

/// Which BM25 statistics boundary a direct-search query uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlainStatsScope {
    /// Single shard or explicit syntax: shard-local/searcher statistics.
    Local,
    /// Multi-shard plain query: merge all shards' live corpus statistics.
    Global,
}

/// Production-parity decision for direct-search BM25 statistics.
///
/// Plain queries score against one corpus-wide statistics set across shards
/// (matching SQL/Python), while a single shard's local statistics already
/// cover its whole corpus and stay on the fast path.  Explicit-syntax queries
/// intentionally keep shard-local searcher statistics.
fn plain_stats_scope(prefix_count: usize, query: &str) -> PlainStatsScope {
    if prefix_count > 1 && is_plain_query(query) {
        PlainStatsScope::Global
    } else {
        PlainStatsScope::Local
    }
}

/// Merge per-shard live statistics; `None` when no shard has live documents
/// (matching the production fallback to local/default scoring).
fn merge_shard_stats(
    stats: impl IntoIterator<Item = CorpusStats>,
) -> Option<CorpusStats> {
    let mut merged = CorpusStats::default();
    for shard in stats {
        merged.merge(shard);
    }
    (merged.num_docs > 0).then_some(merged)
}

/// Search every shard and merge the per-shard candidates like the SQL exec:
/// per-shard top-`per_shard_k`, then a global score-ordered truncation.
///
/// Multi-shard plain queries first merge every shard's live corpus statistics
/// (production cross-shard BM25 semantics); explicit queries keep shard-local
/// searcher statistics, and single-shard plain queries keep the local fast
/// path.
async fn search_shards(
    store: &Arc<dyn ObjectStore>,
    catalog: &IndexCatalog<TextSplitEntry>,
    prefixes: &[String],
    config: &TextIndexConfig,
    query: String,
    per_shard_k: usize,
    global_k: usize,
    verify: bool,
    live: &HashMap<u64, String>,
) -> Result<SearchOutcome, String> {
    let mut resolved_shards: Vec<(&str, ResolvedIndex)> =
        Vec::with_capacity(prefixes.len());
    for prefix in prefixes {
        let Some(view) = catalog
            .resolve_cached(prefix)
            .await
            .map_err(|e| format!("resolve {prefix}: {e}"))?
        else {
            continue;
        };
        resolved_shards.push((prefix.as_str(), resolved_of(prefix, &view)));
    }

    // Plain multi-shard queries need one corpus-wide live statistics set so
    // scores do not depend on which shard a document landed in.  Explicit
    // queries keep shard-local searcher stats, and a single shard's local
    // stats already describe its whole corpus.
    let global_stats =
        if plain_stats_scope(prefixes.len(), &query) == PlainStatsScope::Global {
            let terms = query_terms(config, &query)
                .map_err(|e| format!("query terms for stats: {e}"))?;
            let mut shard_stats = Vec::with_capacity(resolved_shards.len());
            for (prefix, resolved) in &resolved_shards {
                shard_stats.push(
                    shard_live_stats_leased(store, resolved, &terms, None)
                        .await
                        .map_err(|e| format!("stats {prefix}: {e}"))?,
                );
            }
            merge_shard_stats(shard_stats)
        } else {
            None
        };

    let mut best: HashMap<u64, f32> = HashMap::new();
    for (prefix, resolved) in &resolved_shards {
        let hits = search_resolved_shard_filtered(
            store,
            resolved,
            &query,
            per_shard_k,
            None,
            global_stats.as_ref(),
            None,
            None,
        )
        .await
        .map_err(|e| format!("search {prefix}: {e}"))?;
        for candidate in hits {
            if let Some(score) = candidate.score {
                let entry = best.entry(candidate.id).or_insert(f32::NEG_INFINITY);
                if score > *entry {
                    *entry = score;
                }
            }
        }
    }
    let mut merged: Vec<Candidate> = best
        .into_iter()
        .map(|(id, score)| Candidate::scored(id, score))
        .collect();
    merged.sort_by(|left, right| {
        right
            .score
            .unwrap_or(f32::NEG_INFINITY)
            .total_cmp(&left.score.unwrap_or(f32::NEG_INFINITY))
            .then_with(|| left.id.cmp(&right.id))
    });
    let candidates = merged.len();

    let mut dropped_stale = 0usize;
    let verify_start = Instant::now();
    let filtered: Vec<(u64, f32)> = if verify {
        let rows: Vec<(u64, Option<String>)> = merged
            .iter()
            .filter_map(|hit| live.get(&hit.id).map(|text| (hit.id, Some(text.clone()))))
            .collect();
        let matched =
            matching_ids(config, &rows, &query).map_err(|e| format!("verify: {e}"))?;
        dropped_stale = merged.len() - matched.len();
        merged
            .into_iter()
            .filter(|hit| matched.contains(&hit.id))
            .take(global_k)
            .map(|hit| (hit.id, hit.score.unwrap_or(f32::NEG_INFINITY)))
            .collect()
    } else {
        merged
            .into_iter()
            .take(global_k)
            .map(|hit| (hit.id, hit.score.unwrap_or(f32::NEG_INFINITY)))
            .collect()
    };
    let ids: Vec<u64> = filtered.iter().map(|(id, _)| *id).collect();
    let scores: Vec<f32> = filtered.iter().map(|(_, score)| *score).collect();
    let verify_ms = verify_start.elapsed().as_secs_f64() * 1000.0;
    Ok(SearchOutcome {
        ids,
        scores,
        candidates,
        dropped_stale,
        verify_ms,
    })
}

// ---------------------------------------------------------------------------
// Exact BM25 baseline (single Tantivy index over the live documents)
// ---------------------------------------------------------------------------

struct GtIndex {
    index: Index,
    dir: PathBuf,
}

impl GtIndex {
    fn build(
        work_dir: &Path,
        config: &TextIndexConfig,
        live: &HashMap<u64, String>,
    ) -> Result<Self, String> {
        let dir = work_dir.join("_gt_index");
        if dir.exists() {
            fs::remove_dir_all(&dir).map_err(|e| format!("clean gt: {e}"))?;
        }
        fs::create_dir_all(&dir).map_err(|e| format!("create gt: {e}"))?;
        let schema = TextSchema::build(config);
        let index = Index::create_in_dir(&dir, schema.schema.clone())
            .map_err(|e| e.to_string())?;
        register_tokenizers(&index);
        let mut writer: IndexWriter = index
            .writer_with_num_threads(1, 128 * 1024 * 1024)
            .map_err(|e| e.to_string())?;
        // Insert in primary-key order so the exact baseline's segment layout
        // (and therefore tie order at the top-k boundary) is deterministic
        // across runs.  `live` is a HashMap with randomized iteration order;
        // without sorting, order/set match rates would flicker on BM25 ties.
        let mut entries: Vec<(&u64, &String)> = live.iter().collect();
        entries.sort_unstable_by_key(|(key, _)| **key);
        for (key, text) in entries {
            let mut document = TantivyDocument::new();
            document.add_u64(schema.pk_field, *key);
            document.add_text(schema.text_field, text.as_str());
            writer.add_document(document).map_err(|e| e.to_string())?;
        }
        writer.commit().map_err(|e| e.to_string())?;
        Ok(Self { index, dir })
    }

    /// Exact top-k hits: primary keys and BM25 scores in ranking order.
    fn top_k_hits(&self, query: &str, k: usize) -> Result<Vec<TextHit>, String> {
        // The production search helper parses the query and reads the primary
        // keys exactly like the index path does.
        search_index(&self.index, query, k).map_err(|e| e.to_string())
    }

    fn top_k(&self, query: &str, k: usize) -> Result<Vec<u64>, String> {
        Ok(self
            .top_k_hits(query, k)?
            .into_iter()
            .map(|hit| hit.id)
            .collect())
    }

    /// Exact BM25 score of every matching live document for one query.
    fn all_scores(&self, query: &str, limit: usize) -> Result<HashMap<u64, f32>, String> {
        Ok(search_index(&self.index, query, limit)
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(|hit| (hit.id, hit.score))
            .collect())
    }
}

impl Drop for GtIndex {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

struct Timing {
    mean_ms: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    qps: f64,
}

/// Read a `kB` value from `/proc/self/status` (Linux only).
fn proc_status_kb(field: &str) -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    status.lines().find_map(|line| {
        let rest = line.strip_prefix(field)?;
        rest.trim()
            .trim_end_matches(" kB")
            .trim()
            .parse::<u64>()
            .ok()
    })
}

/// Current resident set size in MiB, when the OS exposes it.
fn current_rss_mb() -> Option<f64> {
    proc_status_kb("VmRSS:").map(|kb| kb as f64 / 1024.0)
}

/// Peak resident set size in MiB, when the OS exposes it.
fn proc_peak_rss_mb() -> Option<f64> {
    proc_status_kb("VmHWM:").map(|kb| kb as f64 / 1024.0)
}

/// Outcomes of one measured query phase, with latencies kept aligned to
/// `queries` so per-variant latency/QPS breakdowns stay possible.
struct Measurements {
    outcomes: Vec<SearchOutcome>,
    latencies_ms: Vec<f64>,
    timing: Timing,
}

async fn measure<F, Fut>(queries: &[Query], mut run: F) -> Result<Measurements, String>
where
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = Result<SearchOutcome, String>>,
{
    let mut latencies = Vec::with_capacity(queries.len());
    let mut outcomes = Vec::with_capacity(queries.len());
    let started = Instant::now();
    for query in queries {
        let t = Instant::now();
        let outcome = run(query.text.clone()).await?;
        latencies.push(t.elapsed().as_secs_f64() * 1000.0);
        outcomes.push(outcome);
    }
    let total = started.elapsed().as_secs_f64();
    let timing = timing_from_latencies(latencies.clone(), total, queries.len());
    Ok(Measurements {
        outcomes,
        latencies_ms: latencies,
        timing,
    })
}

/// Summarise already-collected query latencies (ms) and the phase wall time.
fn timing_from_latencies(
    mut latencies: Vec<f64>,
    total_secs: f64,
    count: usize,
) -> Timing {
    latencies.sort_by(f64::total_cmp);
    let mean = latencies.iter().sum::<f64>() / latencies.len().max(1) as f64;
    let pct = |p: f64| -> f64 {
        if latencies.is_empty() {
            return 0.0;
        }
        let idx = ((latencies.len() - 1) as f64 * p).round() as usize;
        latencies[idx]
    };
    Timing {
        mean_ms: mean,
        p50_ms: pct(0.50),
        p95_ms: pct(0.95),
        p99_ms: pct(0.99),
        qps: count as f64 / total_secs.max(1e-9),
    }
}

/// Print a phase marker with a wall-clock timestamp so external proxies can
/// attribute object-store requests to the measured query window.
fn phase_marker(phase: &str) {
    let ts_unix_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    eprintln!("bench_phase={phase} ts_unix_ms={ts_unix_ms}");
}

fn dcg(grades: &[u32]) -> f64 {
    grades
        .iter()
        .enumerate()
        .map(|(index, grade)| {
            (2f64.powi(*grade as i32) - 1.0) / (index as f64 + 2.0).log2()
        })
        .sum()
}

/// Per-query quality metrics: fidelity vs the exact baseline plus qrels-based
/// recall, DCG, NDCG and MRR.
struct QueryQuality {
    /// Fraction of returned top-k IDs present in the exact baseline top-100.
    recall_vs_exact_top_k: f64,
    /// Relevant documents retrieved in the top-10 divided by all relevant
    /// judged documents.
    recall_at_10: f64,
    /// Raw DCG@10 over graded judgments (not normalized by IDCG).
    dcg_at_10: f64,
    /// Normalized DCG@10.
    ndcg_at_10: f64,
    /// Relevant documents retrieved in the top-100 divided by all relevant
    /// judged documents.
    recall_at_100: f64,
    /// Reciprocal rank of the first relevant result in the top-10.
    mrr_at_10: f64,
}

fn eval_quality(
    result_ids: &[u64],
    gt_ids: &[u64],
    judged: Option<&HashMap<u64, u32>>,
    k: usize,
) -> QueryQuality {
    let overlap = result_ids
        .iter()
        .take(k)
        .filter(|id| gt_ids.contains(id))
        .count();
    let recall_at_k = overlap as f64 / k.max(1) as f64;

    let Some(judged) = judged else {
        return QueryQuality {
            recall_vs_exact_top_k: recall_at_k,
            recall_at_10: 0.0,
            dcg_at_10: 0.0,
            ndcg_at_10: 0.0,
            recall_at_100: 0.0,
            mrr_at_10: 0.0,
        };
    };
    let relevant: Vec<u64> = judged
        .iter()
        .filter(|(_, grade)| **grade > 0)
        .map(|(id, _)| *id)
        .collect();
    let grades: Vec<u32> = result_ids
        .iter()
        .take(10)
        .map(|id| judged.get(id).copied().unwrap_or(0))
        .collect();
    // Raw DCG@10 is reported as-is; NDCG divides it by the ideal DCG.
    let raw_dcg = dcg(&grades);
    let ndcg = {
        let mut ideal: Vec<u32> = judged.values().copied().collect();
        ideal.sort_unstable_by(|left, right| right.cmp(left));
        // NDCG@10 uses the ideal top-10 gains, not every judged document.
        ideal.truncate(10);
        let idcg = dcg(&ideal);
        if idcg == 0.0 { 0.0 } else { raw_dcg / idcg }
    };
    let recall_at = |limit: usize| -> f64 {
        if relevant.is_empty() {
            0.0
        } else {
            result_ids
                .iter()
                .take(limit)
                .filter(|id| relevant.contains(id))
                .count() as f64
                / relevant.len() as f64
        }
    };
    let mrr = result_ids
        .iter()
        .take(10)
        .position(|id| judged.get(id).is_some_and(|grade| *grade > 0))
        .map(|position| 1.0 / (position as f64 + 1.0))
        .unwrap_or(0.0);
    QueryQuality {
        recall_vs_exact_top_k: recall_at_k,
        recall_at_10: recall_at(10),
        dcg_at_10: raw_dcg,
        ndcg_at_10: ndcg,
        recall_at_100: recall_at(100),
        mrr_at_10: mrr,
    }
}

struct QualitySummary {
    recall_at_k: f64,
    /// Fraction of the returned top-k ids that also belong to the exact BM25
    /// top-k list (stricter than `recall_at_k`, which only asks whether a
    /// returned id is anywhere in the exact top-100).  Ranking drift from
    /// inclusive BM25 statistics shows up here even when top-100 recall is 1.0.
    exact_top_k_overlap: f64,
    /// Mean relevant documents retrieved in the top-10 divided by all relevant
    /// judged documents (qrels-based; `0.0` when qrels are absent).
    recall_at_10: f64,
    /// Mean raw DCG@10 over graded qrels (`0.0` when qrels are absent).
    dcg_at_10: f64,
    ndcg_at_10: f64,
    recall_at_100: f64,
    mrr_at_10: f64,
    /// Fraction of queries whose returned top-k ID sequence exactly equals the
    /// exact BM25 baseline top-k sequence.
    top_k_exact_order_match_rate: f64,
    /// Fraction of queries whose returned top-k ID set (order ignored) equals
    /// the exact BM25 baseline top-k set.
    top_k_set_equal_rate: f64,
    /// Relative top-k recall: mean `|returned top-k ∩ exact top-k| /
    /// |exact top-k|`.  `1.0` when both are empty and `0.0` when exact is
    /// empty but returned is not.  Unlike `exact_top_k_overlap` (which divides
    /// by `k`), queries with fewer than `k` exact matches still score `1.0`
    /// when composition is perfect.
    exact_top_k_recall: f64,
    /// Number of queries whose exact baseline top-k list is non-empty; lets
    /// readers distinguish ranking drift from queries where the exact index
    /// returns nothing.
    non_empty_queries: usize,
    /// Mean fraction of returned top-k IDs that are in the exact top-100 list.
    /// Same value as `recall_at_k`, exposed as an explicit fidelity alias.
    top_k_overlap_at_100: f64,
    /// Mean fraction of exact top-100 IDs recovered in the returned top-100
    /// list, independent of qrels.
    recall_at_100_vs_exact_bm25: f64,
    /// Tie-aware ranking fidelity: fraction of queries whose returned top-k
    /// BM25 score sequence matches the exact baseline score sequence within
    /// tolerance.  Equal-score IDs may swap order without changing this.
    /// `None` when exact top-k scores or returned scores are unavailable
    /// (e.g. the SQL scenario does not project scores).
    top_k_score_sequence_match_rate: Option<f64>,
}

impl QualitySummary {
    /// Quality metrics shared by aggregate and per-variant JSON objects.
    /// Existing keys keep their names; only fidelity keys are appended.
    fn metrics_json(&self) -> Value {
        json!({
            "recall_at_k_vs_exact_bm25": self.recall_at_k,
            "exact_top_k_overlap": self.exact_top_k_overlap,
            "recall_at_10": self.recall_at_10,
            "dcg_at_10": self.dcg_at_10,
            "ndcg_at_10": self.ndcg_at_10,
            "recall_at_100": self.recall_at_100,
            "mrr_at_10": self.mrr_at_10,
            "top_k_exact_order_match_rate": self.top_k_exact_order_match_rate,
            "top_k_set_equal_rate": self.top_k_set_equal_rate,
            "exact_top_k_recall": self.exact_top_k_recall,
            "non_empty_queries": self.non_empty_queries,
            "top_k_overlap_at_100": self.top_k_overlap_at_100,
            "recall_at_100_vs_exact_bm25": self.recall_at_100_vs_exact_bm25,
            "top_k_score_sequence_match_rate": self.top_k_score_sequence_match_rate,
        })
    }
}

/// Compare two BM25 score sequences within a small relative tolerance.
///
/// When scores tie, any ID order is valid BM25 output; the score sequence
/// stays identical, so this is the tie-aware companion to exact order match.
fn score_sequences_match(returned: &[f32], exact: &[f32]) -> bool {
    returned.len() == exact.len()
        && returned.iter().zip(exact).all(|(left, right)| {
            let scale = 1.0f32.max(left.abs()).max(right.abs());
            (left - right).abs() <= 1e-4 * scale
        })
}

/// Summarise quality over a subset of aligned query/outcome/GT indices.
fn summarize_quality_indices(
    indices: &[usize],
    outcomes: &[SearchOutcome],
    gt: &[Vec<u64>],
    gt_top_k_scores: Option<&[Vec<f32>]>,
    queries: &[Query],
    qrels: &HashMap<String, HashMap<u64, u32>>,
    k: usize,
) -> QualitySummary {
    let count = indices.len().max(1) as f64;
    let mut recall_at_k = 0.0;
    let mut exact_top_k_overlap = 0.0;
    let mut recall10 = 0.0;
    let mut dcg10 = 0.0;
    let mut ndcg = 0.0;
    let mut recall100 = 0.0;
    let mut mrr = 0.0;
    let mut order_match = 0.0;
    let mut set_match = 0.0;
    let mut exact_top_k_recall = 0.0;
    let mut non_empty_queries = 0usize;
    let mut recall100_vs_exact = 0.0;
    let mut score_match = 0.0;
    let mut score_queries = 0usize;
    for &index in indices {
        let Some(outcome) = outcomes.get(index) else {
            continue;
        };
        let Some(exact) = gt.get(index) else {
            continue;
        };
        let judged = queries.get(index).and_then(|query| qrels.get(&query.id));
        let metrics = eval_quality(&outcome.ids, exact, judged, k);
        recall_at_k += metrics.recall_vs_exact_top_k;
        recall10 += metrics.recall_at_10;
        dcg10 += metrics.dcg_at_10;
        ndcg += metrics.ndcg_at_10;
        recall100 += metrics.recall_at_100;
        mrr += metrics.mrr_at_10;
        if k > 0 {
            let exact_top: HashSet<u64> = exact.iter().take(k).copied().collect();
            let overlap = outcome
                .ids
                .iter()
                .take(k)
                .filter(|id| exact_top.contains(id))
                .count();
            exact_top_k_overlap += overlap as f64 / k as f64;
        }
        // Order-sensitive and order-insensitive top-k match against the exact
        // baseline.  Sorting compares multisets without assuming unique IDs.
        let expected_k: Vec<u64> = exact.iter().take(k).copied().collect();
        let returned_k: Vec<u64> = outcome.ids.iter().take(k).copied().collect();
        let expected_set: HashSet<u64> = expected_k.iter().copied().collect();
        let returned_set: HashSet<u64> = returned_k.iter().copied().collect();
        if !expected_set.is_empty() {
            non_empty_queries += 1;
        }
        exact_top_k_recall += if expected_set.is_empty() {
            if returned_set.is_empty() { 1.0 } else { 0.0 }
        } else {
            expected_set.intersection(&returned_set).count() as f64
                / expected_set.len() as f64
        };
        if returned_k == expected_k {
            order_match += 1.0;
        }
        let mut expected_sorted = expected_k;
        let mut returned_sorted = returned_k;
        expected_sorted.sort_unstable();
        returned_sorted.sort_unstable();
        if returned_sorted == expected_sorted {
            set_match += 1.0;
        }
        // Top-100 recall against the exact baseline, independent of qrels.
        let expected_100: HashSet<u64> = exact.iter().take(QUALITY_K).copied().collect();
        let returned_100: HashSet<u64> =
            outcome.ids.iter().take(QUALITY_K).copied().collect();
        recall100_vs_exact += if expected_100.is_empty() {
            if returned_100.is_empty() { 1.0 } else { 0.0 }
        } else {
            expected_100.intersection(&returned_100).count() as f64
                / expected_100.len() as f64
        };
        // Score-sequence fidelity is tie-aware: swapped equal-score IDs keep
        // the same score sequence.
        if let Some(exact_scores_by_query) = gt_top_k_scores
            && let Some(exact_scores) = exact_scores_by_query.get(index)
        {
            score_queries += 1;
            let expected_scores = &exact_scores[..exact_scores.len().min(k)];
            let returned_scores = &outcome.scores[..outcome.scores.len().min(k)];
            if score_sequences_match(returned_scores, expected_scores) {
                score_match += 1.0;
            }
        }
    }
    QualitySummary {
        recall_at_k: recall_at_k / count,
        exact_top_k_overlap: exact_top_k_overlap / count,
        recall_at_10: recall10 / count,
        dcg_at_10: dcg10 / count,
        ndcg_at_10: ndcg / count,
        recall_at_100: recall100 / count,
        mrr_at_10: mrr / count,
        top_k_exact_order_match_rate: order_match / count,
        top_k_set_equal_rate: set_match / count,
        exact_top_k_recall: exact_top_k_recall / count,
        non_empty_queries,
        // `recall_at_k` already is the fraction of returned top-k IDs that
        // belong to the exact top-100 list; expose it under a fidelity name.
        top_k_overlap_at_100: recall_at_k / count,
        recall_at_100_vs_exact_bm25: recall100_vs_exact / count,
        top_k_score_sequence_match_rate: (score_queries > 0)
            .then(|| score_match / score_queries as f64),
    }
}

fn summarize_quality(
    outcomes: &[SearchOutcome],
    gt: &[Vec<u64>],
    gt_top_k_scores: Option<&[Vec<f32>]>,
    queries: &[Query],
    qrels: &HashMap<String, HashMap<u64, u32>>,
    k: usize,
) -> QualitySummary {
    let indices: Vec<usize> = (0..outcomes.len())
        .filter(|index| *index < gt.len() && *index < queries.len())
        .collect();
    summarize_quality_indices(&indices, outcomes, gt, gt_top_k_scores, queries, qrels, k)
}

/// Per-variant quality breakdown; `None` when the run has no variants.
///
/// Groups are keyed by variant name (`phrase`, `and`, ...), with plain
/// queries under `plain`.  Qrels-derived metrics are `null` for groups
/// without judged relevance (for example when `--qrels` is not supplied).
fn quality_by_variant_json(
    queries: &[Query],
    outcomes: &[SearchOutcome],
    gt: &[Vec<u64>],
    gt_top_k_scores: Option<&[Vec<f32>]>,
    qrels: &HashMap<String, HashMap<u64, u32>>,
    k: usize,
) -> Option<Value> {
    if !queries
        .iter()
        .any(|query| query.variant.is_some() || query.file_variant.is_some())
    {
        return None;
    }
    let mut groups: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for (index, query) in queries.iter().enumerate() {
        groups
            .entry(query_group_label(query))
            .or_default()
            .push(index);
    }
    let mut map = serde_json::Map::new();
    for (label, indices) in groups {
        let quality = summarize_quality_indices(
            &indices,
            outcomes,
            gt,
            gt_top_k_scores,
            queries,
            qrels,
            k,
        );
        let has_qrels = indices.iter().any(|index| {
            qrels
                .get(&queries[*index].id)
                .is_some_and(|judged| !judged.is_empty())
        });
        let mut value = quality.metrics_json();
        let object = value.as_object_mut().expect("variant quality object");
        if !has_qrels {
            for key in [
                "recall_at_10",
                "dcg_at_10",
                "ndcg_at_10",
                "recall_at_100",
                "mrr_at_10",
            ] {
                object.insert(key.to_string(), Value::Null);
            }
        }
        object.insert("count".to_string(), json!(indices.len()));
        object.insert("has_qrels".to_string(), json!(has_qrels));
        map.insert(label, value);
    }
    Some(Value::Object(map))
}

/// Per-variant latency/QPS and candidate statistics; `None` when the run has
/// no variants.  QPS is computed within the group (group query count divided
/// by the group's accumulated query time), so explicit-query overhead can be
/// compared directly with the plain group.
fn search_by_variant_json(
    queries: &[Query],
    outcomes: &[SearchOutcome],
    latencies_ms: &[f64],
) -> Option<Value> {
    if !queries
        .iter()
        .any(|query| query.variant.is_some() || query.file_variant.is_some())
    {
        return None;
    }
    let mut groups: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for (index, query) in queries.iter().enumerate() {
        groups
            .entry(query_group_label(query))
            .or_default()
            .push(index);
    }
    let mut map = serde_json::Map::new();
    for (label, indices) in groups {
        let latencies: Vec<f64> = indices
            .iter()
            .map(|index| latencies_ms.get(*index).copied().unwrap_or(0.0))
            .collect();
        let total_secs = latencies.iter().sum::<f64>() / 1000.0;
        let timing = timing_from_latencies(latencies, total_secs, indices.len());
        let count = indices.len().max(1);
        let candidates = indices
            .iter()
            .filter_map(|index| outcomes.get(*index))
            .map(|outcome| outcome.candidates)
            .sum::<usize>()
            / count;
        let dropped = indices
            .iter()
            .filter_map(|index| outcomes.get(*index))
            .map(|outcome| outcome.dropped_stale)
            .sum::<usize>()
            / count;
        let verify_ms = indices
            .iter()
            .filter_map(|index| outcomes.get(*index))
            .map(|outcome| outcome.verify_ms)
            .sum::<f64>()
            / count as f64;
        map.insert(
            label,
            json!({
                "count": indices.len(),
                "mean_ms": timing.mean_ms,
                "p50_ms": timing.p50_ms,
                "p95_ms": timing.p95_ms,
                "p99_ms": timing.p99_ms,
                "qps": timing.qps,
                "candidates_avg": candidates,
                "dropped_stale_avg": dropped,
                "verify_ms_avg": verify_ms,
            }),
        );
    }
    Some(Value::Object(map))
}

fn quality_json(
    quality: &QualitySummary,
    timing: &Timing,
    outcomes: &[SearchOutcome],
) -> Value {
    let candidates =
        outcomes.iter().map(|o| o.candidates).sum::<usize>() / outcomes.len().max(1);
    let dropped =
        outcomes.iter().map(|o| o.dropped_stale).sum::<usize>() / outcomes.len().max(1);
    let verify_ms =
        outcomes.iter().map(|o| o.verify_ms).sum::<f64>() / outcomes.len().max(1) as f64;
    let mut value = quality.metrics_json();
    let map = value.as_object_mut().expect("quality metrics object");
    map.insert("mean_ms".to_string(), json!(timing.mean_ms));
    map.insert("p50_ms".to_string(), json!(timing.p50_ms));
    map.insert("p95_ms".to_string(), json!(timing.p95_ms));
    map.insert("p99_ms".to_string(), json!(timing.p99_ms));
    map.insert("qps".to_string(), json!(timing.qps));
    map.insert("candidates_avg".to_string(), json!(candidates));
    map.insert("dropped_stale_avg".to_string(), json!(dropped));
    map.insert("verify_ms_avg".to_string(), json!(verify_ms));
    value
}

// ---------------------------------------------------------------------------
// Index statistics
// ---------------------------------------------------------------------------

struct SplitStats {
    generation: u64,
    splits: usize,
    indexed_docs: u64,
    index_bytes: u64,
    mutation_records: u32,
    max_delta_ratio: f32,
}

async fn collect_stats(
    catalog: &IndexCatalog<TextSplitEntry>,
    prefixes: &[String],
) -> Result<SplitStats, String> {
    let mut generation = 0u64;
    let mut splits = 0usize;
    let mut indexed_docs = 0u64;
    let mut index_bytes = 0u64;
    let mut mutation_records = 0u32;
    let mut max_ratio = 0f32;
    for prefix in prefixes {
        let Some(view) = catalog
            .resolve_cached(prefix)
            .await
            .map_err(|e| format!("resolve {prefix}: {e}"))?
        else {
            continue;
        };
        generation = generation.max(view.generation);
        splits += view.segments.len();
        index_bytes += view
            .segments
            .iter()
            .map(|split| split.file_size)
            .sum::<u64>();
        mutation_records += view.mutation_records;
        let total: u64 = view.segments.iter().map(|split| split.num_docs).sum();
        indexed_docs += total;
        let base = view
            .segments
            .first()
            .map(|split| split.num_docs)
            .unwrap_or(0)
            .max(1);
        let delta = total.saturating_sub(base);
        max_ratio = max_ratio.max(delta as f32 / base as f32);
    }
    Ok(SplitStats {
        generation,
        splits,
        indexed_docs,
        index_bytes,
        mutation_records,
        max_delta_ratio: max_ratio,
    })
}

// ---------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------

fn table_config_for(args: &Args, rebuild_mode: &str, ratio: f32) -> TextIndexTableConfig {
    table_config(args, rebuild_mode, ratio)
}

fn policies_for(args: &Args, round: usize) -> (&'static str, f32) {
    match args.policy {
        Policy::None => ("none", args.max_delta_ratio),
        Policy::Auto => ("auto", args.max_delta_ratio),
        Policy::Always => ("auto", FORCE_REBUILD_RATIO),
        Policy::Periodic => {
            if round.is_multiple_of(args.period) {
                ("auto", FORCE_REBUILD_RATIO)
            } else {
                ("none", args.max_delta_ratio)
            }
        }
    }
}

async fn update_index(
    catalog: &IndexCatalog<TextSplitEntry>,
    args: &Args,
    round: usize,
    new_files: &[String],
    all_files: &[String],
    trigger_only: bool,
) -> Result<(), String> {
    let (mode, ratio) = if trigger_only {
        ("none", args.max_delta_ratio)
    } else {
        policies_for(args, round)
    };
    let mut partition_files: HashMap<String, (Vec<String>, u64)> = HashMap::new();
    partition_files.insert(
        "-5".to_string(),
        (new_files.to_vec(), new_files.len() as u64),
    );
    auto_build_text_index(
        &[table_config_for(args, mode, ratio)],
        &[PK_COLUMN.to_string()],
        &HashMap::new(),
        &partition_files,
        Some(all_files),
        None,
        catalog,
    )
    .await
    .map(|_| ())
    .map_err(|e| format!("index update failed: {e}"))
}

fn clear_split_cache() {
    let root = std::env::var("LAKESOUL_CACHE_PATH")
        .unwrap_or_else(|_| "lakesoul_cache_dir".to_string());
    // Remove the files but keep the `text` namespace directory itself: the
    // process-wide IndexDiskCache caches namespace directory paths, so a
    // deleted directory would make subsequent cache writes fail.
    let dir = std::path::Path::new(&root).join("index-cache").join("text");
    if let Ok(entries) = fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                let _ = fs::remove_dir_all(path);
            } else {
                let _ = fs::remove_file(path);
            }
        }
    }
}

/// Exact single-index baseline for every measured query.
struct GtBaseline {
    /// Kept alive until measurement finishes; its temporary directory is
    /// removed on drop.
    _index: GtIndex,
    /// Exact top-100 ID list per query.
    ids: Vec<Vec<u64>>,
    /// Exact top-100 BM25 scores per query, aligned with `ids`.
    top_k_scores: Vec<Vec<f32>>,
}

/// Build the exact single-index baseline and evaluate every query with the
/// same query text the measured path receives (plain or explicit syntax).
fn build_gt_baseline(
    work_dir: &Path,
    config: &TextIndexConfig,
    live: &HashMap<u64, String>,
    queries: &[Query],
) -> Result<Option<GtBaseline>, String> {
    if queries.is_empty() {
        return Ok(None);
    }
    let index = GtIndex::build(work_dir, config, live)?;
    let mut ids = Vec::with_capacity(queries.len());
    let mut top_k_scores = Vec::with_capacity(queries.len());
    for query in queries {
        let hits = index.top_k_hits(&query.text, QUALITY_K)?;
        ids.push(hits.iter().map(|hit| hit.id).collect());
        top_k_scores.push(hits.iter().map(|hit| hit.score).collect());
    }
    Ok(Some(GtBaseline {
        _index: index,
        ids,
        top_k_scores,
    }))
}

/// One measured search pass with its exact baseline.
struct SearchMeasurement {
    outcomes: Vec<SearchOutcome>,
    latencies_ms: Vec<f64>,
    timing: Timing,
    gt: Option<GtBaseline>,
}

async fn measure_search(
    args: &Args,
    store: &Arc<dyn ObjectStore>,
    catalog: &IndexCatalog<TextSplitEntry>,
    prefixes: &[String],
    dataset: &Dataset,
    live: &HashMap<u64, String>,
    per_shard_k: usize,
) -> Result<SearchMeasurement, String> {
    let config = text_config(args);
    let gt = build_gt_baseline(&args.work_dir, &config, live, &dataset.queries)?;
    let measured = measure(&dataset.queries, |query| {
        search_shards(
            store,
            catalog,
            prefixes,
            &config,
            query,
            per_shard_k,
            QUALITY_K,
            args.verify,
            live,
        )
    })
    .await?;
    Ok(SearchMeasurement {
        outcomes: measured.outcomes,
        latencies_ms: measured.latencies_ms,
        timing: measured.timing,
        gt,
    })
}

/// Record expanded-query metadata only for explicit/both runs; plain runs
/// keep their previous JSON shape.
fn add_query_metadata(summary: &mut Value, args: &Args, dataset: &Dataset) {
    if args.raw_queries {
        summary["query_mode"] = json!("raw");
        summary["raw_queries"] = json!(true);
        summary["n_source_queries"] = json!(dataset.source_query_count);
    } else if args.query_mode != QueryMode::Plain {
        summary["query_mode"] = json!(args.query_mode.as_str());
        summary["n_source_queries"] = json!(dataset.source_query_count);
    }
}

async fn run_build(args: &Args, dataset: &Dataset) -> Result<Value, String> {
    if args.clear_split_cache {
        clear_split_cache();
    }
    let work_dir = prepare_work_dir(&args.work_dir)?;
    if !args.reuse {
        clean_work_dir(&work_dir)?;
    }

    let rows: Vec<(u64, String)> = dataset
        .docs
        .iter()
        .map(|doc| (doc.key, doc.text.clone()))
        .collect();
    let rss_before = rss_mb();
    let t = Instant::now();
    let files =
        write_docs(&work_dir, args.shards, PhysicalFormat::Parquet, &rows).await?;
    let data_write_ms = t.elapsed().as_secs_f64() * 1000.0;

    let catalog = bench_catalog().await?;
    let mut partition_files: HashMap<String, (Vec<String>, u64)> = HashMap::new();
    partition_files.insert("-5".to_string(), (files.clone(), rows.len() as u64));
    let t = Instant::now();
    auto_build_text_index(
        &[table_config_for(args, "auto", FORCE_REBUILD_RATIO)],
        &[PK_COLUMN.to_string()],
        &HashMap::new(),
        &partition_files,
        Some(files.as_slice()),
        None,
        &catalog,
    )
    .await
    .map_err(|e| format!("index build failed: {e}"))?;
    let build_ms = t.elapsed().as_secs_f64() * 1000.0;
    let rss_after = rss_mb();

    let prefixes = prefixes_of(&files, DOC_COLUMN);
    let stats = collect_stats(&catalog, &prefixes).await?;
    let live: HashMap<u64, String> = rows.iter().cloned().collect();
    let store = bench_store();

    let mut quality = Value::Null;
    let mut search = Value::Null;
    let mut quality_by_variant = None;
    let mut search_by_variant = None;
    if !dataset.queries.is_empty() {
        let measurement = measure_search(
            args,
            &store,
            &catalog,
            &prefixes,
            dataset,
            &live,
            args.candidates,
        )
        .await?;
        let gt_ids: &[Vec<u64>] = measurement
            .gt
            .as_ref()
            .map(|gt| gt.ids.as_slice())
            .unwrap_or(&[]);
        let gt_scores = measurement.gt.as_ref().map(|gt| gt.top_k_scores.as_slice());
        let quality_summary = summarize_quality(
            &measurement.outcomes,
            gt_ids,
            gt_scores,
            &dataset.queries,
            &dataset.qrels,
            args.top_k,
        );
        quality_by_variant = quality_by_variant_json(
            &dataset.queries,
            &measurement.outcomes,
            gt_ids,
            gt_scores,
            &dataset.qrels,
            args.top_k,
        );
        search_by_variant = search_by_variant_json(
            &dataset.queries,
            &measurement.outcomes,
            &measurement.latencies_ms,
        );
        quality = quality_summary.metrics_json();
        search =
            quality_json(&quality_summary, &measurement.timing, &measurement.outcomes);
    }

    let mut summary = json!({
        "scenario": "build",
        "tokenizer": args.tokenizer,
        "with_positions": args.with_positions,
        "stored": args.stored,
        "shards": args.shards,
        "n_docs": rows.len(),
        "n_queries": dataset.queries.len(),
        "data_write_ms": data_write_ms,
        "build_ms": build_ms,
        "docs_per_sec": rows.len() as f64 / (build_ms / 1000.0).max(1e-9),
        "rss_before_mb": rss_before,
        "rss_after_mb": rss_after,
        "peak_rss_mb": peak_rss_mb(),
        "index_size_bytes": index_size_bytes(&work_dir),
        "splits": stats.splits,
        "generation": stats.generation,
        "indexed_docs": stats.indexed_docs,
        "quality": quality,
        "search": search,
        "data_files": files,
    });
    add_query_metadata(&mut summary, args, dataset);
    if let Some(value) = quality_by_variant {
        summary["quality_by_variant"] = value;
    }
    if let Some(value) = search_by_variant {
        summary["search_by_variant"] = value;
    }
    write_summary(args, &summary)?;
    Ok(summary)
}

async fn run_search(args: &Args, dataset: &Dataset) -> Result<Value, String> {
    if args.clear_split_cache {
        clear_split_cache();
    }
    let work_dir = prepare_work_dir(&args.work_dir)?;
    let files: Vec<String> = find_data_files(&work_dir)
        .iter()
        .map(|path| path.to_string_lossy().to_string())
        .collect();
    if files.is_empty() {
        return Err(format!(
            "no data files under {} — run --scenario build first",
            work_dir.display()
        ));
    }
    let catalog = bench_catalog().await?;
    let prefixes = prefixes_of(&files, DOC_COLUMN);
    let store = bench_store();

    // Live documents come from the work dir files (the merged current rows
    // are exactly what was written; the benchmark write path never keeps a
    // stale version).
    let live = read_live_docs(&work_dir).await?;
    let stats = collect_stats(&catalog, &prefixes).await?;
    ensure_search_catalog_ready(live.len(), stats.splits, &work_dir)?;
    let config = text_config(args);
    let gt = build_gt_baseline(&work_dir, &config, &live, &dataset.queries)?;
    let gt_ids: &[Vec<u64>] = gt.as_ref().map(|gt| gt.ids.as_slice()).unwrap_or(&[]);
    let gt_scores = gt.as_ref().map(|gt| gt.top_k_scores.as_slice());
    let mut sweep = Vec::new();
    for &candidates in &args.candidate_sweep {
        let measured = measure(&dataset.queries, |query| {
            search_shards(
                &store,
                &catalog,
                &prefixes,
                &config,
                query,
                candidates,
                QUALITY_K,
                args.verify,
                &live,
            )
        })
        .await?;
        let outcomes = &measured.outcomes;
        let timing = &measured.timing;
        let quality = summarize_quality(
            outcomes,
            gt_ids,
            gt_scores,
            &dataset.queries,
            &dataset.qrels,
            args.top_k,
        );
        let quality_by_variant = quality_by_variant_json(
            &dataset.queries,
            outcomes,
            gt_ids,
            gt_scores,
            &dataset.qrels,
            args.top_k,
        );
        let search_by_variant =
            search_by_variant_json(&dataset.queries, outcomes, &measured.latencies_ms);
        println!(
            "candidates={:<5} recall@{}={:.4} ndcg@10={:.4} p50={:.3}ms p99={:.3}ms qps={:.1}",
            candidates,
            args.top_k,
            quality.recall_at_k,
            quality.ndcg_at_10,
            timing.p50_ms,
            timing.p99_ms,
            timing.qps
        );
        let mut entry = quality.metrics_json();
        {
            let object = entry.as_object_mut().expect("search sweep entry");
            object.insert("candidates_per_shard".to_string(), json!(candidates));
            object.insert("mean_ms".to_string(), json!(timing.mean_ms));
            object.insert("p50_ms".to_string(), json!(timing.p50_ms));
            object.insert("p95_ms".to_string(), json!(timing.p95_ms));
            object.insert("p99_ms".to_string(), json!(timing.p99_ms));
            object.insert("qps".to_string(), json!(timing.qps));
            object.insert(
                "candidates_avg".to_string(),
                json!(
                    outcomes.iter().map(|o| o.candidates).sum::<usize>()
                        / outcomes.len().max(1)
                ),
            );
            object.insert(
                "dropped_stale_avg".to_string(),
                json!(
                    outcomes.iter().map(|o| o.dropped_stale).sum::<usize>()
                        / outcomes.len().max(1)
                ),
            );
            object.insert(
                "verify_ms_avg".to_string(),
                json!(
                    outcomes.iter().map(|o| o.verify_ms).sum::<f64>()
                        / outcomes.len().max(1) as f64
                ),
            );
        }
        if let Some(value) = quality_by_variant {
            entry["quality_by_variant"] = value;
        }
        if let Some(value) = search_by_variant {
            entry["search_by_variant"] = value;
        }
        sweep.push(entry);
    }

    let mut summary = json!({
        "scenario": "search",
        "tokenizer": args.tokenizer,
        "with_positions": args.with_positions,
        "stored": args.stored,
        "shards": args.shards,
        "n_docs": live.len(),
        "n_queries": dataset.queries.len(),
        "index_size_bytes": index_size_bytes(&work_dir),
        "splits": stats.splits,
        "generation": stats.generation,
        "indexed_docs": stats.indexed_docs,
        "sweep": sweep,
    });
    add_query_metadata(&mut summary, args, dataset);
    write_summary(args, &summary)?;
    Ok(summary)
}

/// Refuse to run a search benchmark against an empty catalog.
///
/// The direct-search scenarios use the shared test metadata database; another
/// test run can delete all `index_shard` rows, after which every query returns
/// zero hits and the run looks like a catastrophic quality regression.  Fail
/// loudly instead of reporting an empty index as a result.
fn ensure_search_catalog_ready(
    live_docs: usize,
    splits: usize,
    work_dir: &Path,
) -> Result<(), String> {
    if live_docs > 0 && splits == 0 {
        return Err(format!(
            "text index catalog has no splits for {} — rebuild with --scenario build \
             (the shared test database may have been cleaned by another test run)",
            work_dir.display()
        ));
    }
    Ok(())
}

/// Read the current documents back from the work dir data files (id, text).
async fn read_live_docs(work_dir: &Path) -> Result<HashMap<u64, String>, String> {
    let files: Vec<String> = find_data_files(work_dir)
        .iter()
        .map(|path| path.to_string_lossy().to_string())
        .collect();
    if files.is_empty() {
        return Ok(HashMap::new());
    }
    let config = LakeSoulIOConfigBuilder::new()
        .with_prefix(work_dir.to_string_lossy().to_string())
        .with_files(files)
        .with_schema(schema())
        .build();
    let mut reader =
        lakesoul_io::reader::LakeSoulReader::new(config).map_err(|e| e.to_string())?;
    reader.start().await.map_err(|e| e.to_string())?;
    let mut live = HashMap::new();
    while let Some(batch) = reader.next_rb().await {
        let batch = batch.map_err(|e| e.to_string())?;
        let ids = batch
            .column_by_name(PK_COLUMN)
            .and_then(|array| array.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| "primary key column missing".to_string())?;
        let texts = batch
            .column_by_name(DOC_COLUMN)
            .and_then(|array| array.as_any().downcast_ref::<StringArray>())
            .ok_or_else(|| "content column missing".to_string())?;
        for row in 0..batch.num_rows() {
            live.insert(ids.value(row), texts.value(row).to_string());
        }
    }
    Ok(live)
}

async fn run_stream_inner(
    args: &Args,
    dataset: &Dataset,
    trigger_only: bool,
) -> Result<Value, String> {
    if args.reuse {
        return Err("--reuse is not supported for stream/trigger".to_string());
    }
    if args.clear_split_cache {
        clear_split_cache();
    }
    let work_dir = prepare_work_dir(&args.work_dir)?;
    clean_work_dir(&work_dir)?;

    // Base documents + fresh index through the production policy path.
    let rows: Vec<(u64, String)> = dataset
        .docs
        .iter()
        .map(|doc| (doc.key, doc.text.clone()))
        .collect();
    let mut live: HashMap<u64, String> = rows.iter().cloned().collect();
    let t = Instant::now();
    let mut all_files =
        write_docs(&work_dir, args.shards, PhysicalFormat::Parquet, &rows).await?;
    let base_write_ms = t.elapsed().as_secs_f64() * 1000.0;
    let catalog = bench_catalog().await?;
    let t = Instant::now();
    update_index(&catalog, args, 0, &all_files, &all_files, false).await?;
    let base_build_ms = t.elapsed().as_secs_f64() * 1000.0;
    let prefixes = prefixes_of(&all_files, DOC_COLUMN);
    let store = bench_store();

    // Update pool: documents beyond the base limit.
    let mut pool = Dataset::load_pool(args)?;
    // For deletes/rewrites prefer documents that are not judged relevant, so
    // the qrels stay meaningful.
    let judged: HashSet<u64> = dataset
        .qrels
        .values()
        .flat_map(|map| map.keys().copied())
        .collect();

    let mut rounds_json: Vec<Value> = Vec::new();
    let mut series: Vec<(usize, f32, Option<f64>)> = Vec::new();
    let mut rebuilds = 0usize;
    let mut total_data_ms = 0.0;
    let mut total_index_ms = 0.0;
    let mut min_quality = f64::INFINITY;
    let mut last_quality = Value::Null;
    let mut next_round_key = args.limit as u64;

    for round in 1..=args.rounds {
        // Build this round's update rows.
        let mut updates: Vec<(u64, String)> = Vec::new();
        match args.drift {
            Drift::Append | Drift::TopicShift => {
                for _ in 0..args.per_round {
                    let doc = if args.drift == Drift::TopicShift {
                        pool.pop().unwrap_or_else(|| Doc {
                            key: next_round_key,
                            text: "lakesoul benchmark generated document".to_string(),
                        })
                    } else {
                        pool.pop().unwrap_or_else(|| Doc {
                            key: next_round_key,
                            text: "lakesoul benchmark generated document".to_string(),
                        })
                    };
                    let key = next_round_key;
                    next_round_key += 1;
                    live.insert(key, doc.text.clone());
                    updates.push((key, doc.text));
                }
            }
            Drift::Rewrite => {
                let mut targets: Vec<u64> = live
                    .keys()
                    .copied()
                    .filter(|key| !judged.contains(key))
                    .collect();
                targets.sort_unstable();
                for index in 0..args.per_round.min(targets.len()) {
                    let key = targets[index * 7 % targets.len()];
                    let text = pool.pop().map(|doc| doc.text).unwrap_or_else(|| {
                        "lakesoul benchmark rewritten document".to_string()
                    });
                    live.insert(key, text.clone());
                    updates.push((key, text));
                }
                // Add fresh keys when there are not enough rewrite targets.
                while updates.len() < args.per_round {
                    let key = next_round_key;
                    next_round_key += 1;
                    let text = pool.pop().map(|doc| doc.text).unwrap_or_else(|| {
                        "lakesoul benchmark generated document".to_string()
                    });
                    live.insert(key, text.clone());
                    updates.push((key, text));
                }
            }
            Drift::Delete => {
                let mut targets: Vec<u64> = live
                    .keys()
                    .copied()
                    .filter(|key| !judged.contains(key))
                    .collect();
                targets.sort_unstable();
                for index in 0..args.per_round.min(targets.len()) {
                    let key = targets[index * 13 % targets.len()];
                    live.remove(&key);
                    // Write an empty tombstone-like row so a rebuild does not
                    // resurrect the document.
                    updates.push((key, String::new()));
                }
            }
        }

        let t = Instant::now();
        let new_files =
            write_docs(&work_dir, args.shards, PhysicalFormat::Parquet, &updates).await?;
        let data_write_ms = t.elapsed().as_secs_f64() * 1000.0;
        all_files.extend(new_files.iter().cloned());

        let generation_before = collect_stats(&catalog, &prefixes).await?.generation;
        let t = Instant::now();
        update_index(&catalog, args, round, &new_files, &all_files, trigger_only).await?;
        let index_update_ms = t.elapsed().as_secs_f64() * 1000.0;
        total_data_ms += data_write_ms;
        total_index_ms += index_update_ms;

        let stats = collect_stats(&catalog, &prefixes).await?;
        let rebuilt = stats.generation > generation_before;
        if rebuilt {
            rebuilds += 1;
        }

        let mut search = Value::Null;
        let mut recall_here = None;
        if dataset.queries.is_empty() {
            // no quality measurement without queries
        } else if round % args.checkpoint_every == 0 || round == args.rounds {
            let measurement = measure_search(
                args,
                &store,
                &catalog,
                &prefixes,
                dataset,
                &live,
                args.candidates,
            )
            .await?;
            let gt_ids: &[Vec<u64>] = measurement
                .gt
                .as_ref()
                .map(|gt| gt.ids.as_slice())
                .unwrap_or(&[]);
            let gt_scores = measurement.gt.as_ref().map(|gt| gt.top_k_scores.as_slice());
            let quality = summarize_quality(
                &measurement.outcomes,
                gt_ids,
                gt_scores,
                &dataset.queries,
                &dataset.qrels,
                args.top_k,
            );
            recall_here = Some(quality.recall_at_k);
            min_quality = min_quality.min(quality.recall_at_k);
            last_quality =
                quality_json(&quality, &measurement.timing, &measurement.outcomes);
            search = last_quality.clone();
        }
        series.push((round, stats.max_delta_ratio, recall_here));

        println!(
            "round {round:>2} live={:<7} indexed={:<7} splits={:<3} index={:<7.1}ms rebuild={rebuilt} delta/base={:.3} recall={}",
            live.len(),
            stats.indexed_docs,
            stats.splits,
            index_update_ms,
            stats.max_delta_ratio,
            recall_here
                .map(|value| format!("{value:.4}"))
                .unwrap_or_else(|| "-".to_string()),
        );
        rounds_json.push(json!({
            "round": round,
            "updates": updates.len(),
            "live_docs": live.len(),
            "data_write_ms": data_write_ms,
            "index_update_ms": index_update_ms,
            "rebuilt": rebuilt,
            "splits": stats.splits,
            "indexed_docs": stats.indexed_docs,
            "max_delta_ratio": stats.max_delta_ratio,
            "index_size_bytes": index_size_bytes(&work_dir),
            "search": search,
        }));
    }

    let total_docs = live.len() as f64 + args.rounds as f64 * args.per_round as f64;
    let amortized = total_docs / ((total_data_ms + total_index_ms) / 1000.0).max(1e-9);
    let mut summary = json!({
        "scenario": if trigger_only { "trigger" } else { "stream" },
        "policy": if trigger_only { "none".to_string() } else { format!("{:?}", args.policy).to_lowercase() },
        "drift": format!("{:?}", args.drift).to_lowercase(),
        "max_delta_ratio": args.max_delta_ratio,
        "tokenizer": args.tokenizer,
        "with_positions": args.with_positions,
        "stored": args.stored,
        "shards": args.shards,
        "rounds": args.rounds,
        "per_round": args.per_round,
        "n_base": dataset.docs.len(),
        "n_queries": dataset.queries.len(),
        "base_write_ms": base_write_ms,
        "base_build_ms": base_build_ms,
        "rounds_data": rounds_json,
        "summary": {
            "rebuilds": rebuilds,
            "total_data_write_ms": total_data_ms,
            "total_index_update_ms": total_index_ms,
            "amortized_docs_per_sec": amortized,
            "min_recall_at_k": if min_quality.is_finite() { json!(min_quality) } else { Value::Null },
            "final_quality": last_quality,
            "final_index_size_bytes": index_size_bytes(&work_dir),
            "peak_rss_mb": peak_rss_mb(),
        },
    });

    if trigger_only {
        let mut analysis = Vec::new();
        for threshold in [0.25f32, 0.5, 1.0, 2.0] {
            let firing = series
                .iter()
                .find(|(_, ratio, _)| *ratio > threshold)
                .map(|(round, ratio, recall)| {
                    json!({"round": round, "ratio": ratio, "recall_at_k": recall})
                });
            analysis.push(json!({"threshold": threshold, "first_firing": firing}));
        }
        summary["trigger_analysis"] = json!(analysis);
    }
    add_query_metadata(&mut summary, args, dataset);
    write_summary(args, &summary)?;
    Ok(summary)
}

// ---------------------------------------------------------------------------
// SQL scenario
// ---------------------------------------------------------------------------

/// Build pending text shards for one partition, the way the asynchronous
/// maintenance worker does after a write commits.
async fn catch_up_text_partition(
    client: &lakesoul_datafusion::MetaDataClientRef,
    table: &str,
    partition_desc: &str,
    object_store_options: SecretMap,
) -> Result<usize, String> {
    let table_info = client
        .get_table_info_by_table_name(table, "default")
        .await
        .map_err(|e| format!("table info: {e}"))?
        .ok_or_else(|| "table info missing for text index catch-up".to_string())?;
    lakesoul_datafusion::index_maintenance::build_pending_text_indices_for_table_target_with_options(
        client.clone(),
        table_info,
        object_store_options,
        DOC_COLUMN.to_string(),
        partition_desc.to_string(),
    )
    .await
    .map_err(|e| format!("text index catch-up: {e}"))
}

/// Measure queries while a background thread writes update/append rounds and
/// catches up the text index.  The physical row set is moving during this
/// phase, so only latency, errors, phase path counts and background write /
/// catch-up timings are reported; quality is measured by the idle phase.
#[allow(clippy::too_many_arguments)]
async fn run_concurrent_maintenance<F, Fut>(
    args: &Args,
    table: &str,
    location: &str,
    partition_desc: &str,
    object_store_options: SecretMap,
    pool: &mut DocPool,
    next_key: &mut u64,
    live: &HashMap<u64, String>,
    queries: &[Query],
    mut run_query: F,
) -> Result<Value, String>
where
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = Result<SearchOutcome, String>>,
{
    let rounds = args.sql_concurrent_rounds.max(1);
    let per_round = args.per_round.max(1);
    let upsert_existing = args.sql_upsert_existing;
    let payload = args.sql_payload;
    let mut plan: Vec<Vec<(u64, String)>> = Vec::with_capacity(rounds);
    if upsert_existing {
        let mut keys: Vec<u64> = live.keys().copied().collect();
        keys.sort_unstable();
        if keys.is_empty() {
            return Err("concurrent maintenance found no existing keys".to_string());
        }
        for round in 0..rounds {
            let mut batch = Vec::with_capacity(per_round);
            for slot in 0..per_round {
                let key = keys[(round * per_round + slot) % keys.len()];
                let text = pool.pop().map(|doc| doc.text).unwrap_or_else(|| {
                    "lakesoul benchmark generated document".to_string()
                });
                batch.push((key, text));
            }
            plan.push(batch);
        }
    } else {
        for _ in 0..rounds {
            let mut batch = Vec::with_capacity(per_round);
            for _ in 0..per_round {
                let key = *next_key;
                *next_key += 1;
                let text = pool.pop().map(|doc| doc.text).unwrap_or_else(|| {
                    "lakesoul benchmark generated document".to_string()
                });
                batch.push((key, text));
            }
            plan.push(batch);
        }
    }
    let total_writes: usize = plan.iter().map(Vec::len).sum();
    let table = table.to_string();
    let partition_desc = partition_desc.to_string();
    let location = location.to_string();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<Result<Value, String>>();
    let background_thread = std::thread::Builder::new()
        .name("bench-concurrent-maint".to_string())
        .spawn(move || {
            let result = (|| -> Result<Value, String> {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| format!("concurrent maintenance runtime: {e}"))?;
                runtime.block_on(async move {
                    let client: lakesoul_datafusion::MetaDataClientRef = Arc::new(
                        lakesoul_metadata::MetaDataClient::from_env()
                            .await
                            .map_err(|e| {
                                format!("concurrent maintenance metadata client: {e}")
                            })?,
                    );
                    let handle =
                        lakesoul_datafusion::lakesoul_table::LakeSoulTable::for_name(
                            &table,
                        )
                        .await
                        .map_err(|e| format!("concurrent maintenance open table: {e}"))?;
                    started_tx.send(()).ok();
                    let wall = Instant::now();
                    let mut write_ms = 0.0;
                    let mut catch_up_ms = 0.0;
                    let mut built_total = 0usize;
                    for batch in plan {
                        let t = Instant::now();
                        handle
                            .execute_upsert(doc_batch_sql(&batch, payload, None)?)
                            .await
                            .map_err(|e| format!("concurrent maintenance write: {e}"))?;
                        write_ms += t.elapsed().as_secs_f64() * 1000.0;
                        let t = Instant::now();
                        let built = catch_up_text_partition(
                            &client,
                            &table,
                            &partition_desc,
                            object_store_options.clone(),
                        )
                        .await?;
                        catch_up_ms += t.elapsed().as_secs_f64() * 1000.0;
                        built_total += built;
                    }
                    Ok(json!({
                        "rounds": rounds,
                        "per_round": per_round,
                        "upsert_existing": upsert_existing,
                        "writes": total_writes,
                        "write_ms": write_ms,
                        "catch_up_ms": catch_up_ms,
                        "built_total": built_total,
                        "wall_ms": wall.elapsed().as_secs_f64() * 1000.0,
                        "location": location,
                    }))
                })
            })();
            done_tx.send(result).ok();
        })
        .map_err(|e| format!("spawn concurrent maintenance thread: {e}"))?;
    started_rx
        .await
        .map_err(|e| format!("concurrent maintenance did not start: {e}"))?;
    phase_marker("concurrent_measure_start");
    let started = Instant::now();
    let mut latencies = Vec::with_capacity(queries.len());
    let mut errors = 0usize;
    let mut error_samples: Vec<String> = Vec::new();
    for query in queries {
        let escaped = query.text.replace('\'', "''");
        let t = Instant::now();
        let result = run_query(escaped).await;
        latencies.push(t.elapsed().as_secs_f64() * 1000.0);
        if let Err(error) = result {
            errors += 1;
            if error_samples.len() < 5 {
                error_samples.push(error);
            }
        }
    }
    let total_secs = started.elapsed().as_secs_f64();
    phase_marker("concurrent_measure_end");
    let background = done_rx
        .await
        .map_err(|e| format!("concurrent maintenance did not finish: {e}"))??;
    background_thread
        .join()
        .map_err(|_| "concurrent maintenance thread panicked".to_string())?;
    let timing = timing_from_latencies(latencies, total_secs, queries.len());
    Ok(json!({
        "queries": queries.len(),
        "errors": errors,
        "error_samples": error_samples,
        "mean_ms": timing.mean_ms,
        "p50_ms": timing.p50_ms,
        "p95_ms": timing.p95_ms,
        "p99_ms": timing.p99_ms,
        "qps": timing.qps,
        "phase_wall_ms": total_secs * 1000.0,
        "background": background,
    }))
}

/// Compact each hash bucket's active data files into one file and publish the
/// replacement as a normal LakeSoul `CompactionCommit`.
///
/// This uses the existing per-bucket data-compaction path and snapshot CAS; it
/// does not touch the text index.  The caller runs the normal per-round worker
/// catch-up afterwards, which sees that the active file set changed and
/// rebuilds each text shard from the compacted files.
async fn compact_data_partition(
    client: &lakesoul_datafusion::MetaDataClientRef,
    table: &str,
    location: &str,
    partition_desc: &str,
) -> Result<(usize, usize, u64), String> {
    let table_info = client
        .get_table_info_by_table_name(table, "default")
        .await
        .map_err(|e| format!("data compaction table info: {e}"))?
        .ok_or_else(|| "data compaction found no table".to_string())?;
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .map_err(|e| format!("data compaction partitions: {e}"))?;
    let partition = partitions
        .into_iter()
        .find(|partition| partition.partition_desc == partition_desc)
        .ok_or_else(|| format!("data compaction found no partition {partition_desc}"))?;
    let infos = client
        .get_data_file_infos_of_single_partition(&partition)
        .await
        .map_err(|e| format!("data compaction files: {e}"))?;
    let input_files = infos.len();
    let mut by_bucket: std::collections::BTreeMap<
        isize,
        Vec<lakesoul_metadata::transfusion::DataFileInfo>,
    > = std::collections::BTreeMap::new();
    for info in infos {
        // `active_added_files` leaves `bucket_id` unset; recover it from the
        // file name exactly as the metadata catalog does on read.
        let bucket = if info.bucket_id() >= 0 {
            info.bucket_id()
        } else {
            lakesoul_metadata::transfusion::DataFileInfo::parse_bucket_id(&info.path)
                .filter(|bucket| *bucket >= 0)
                .unwrap_or(0)
        };
        by_bucket.entry(bucket).or_default().push(info);
    }
    let root = location.trim_end_matches('/');
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| format!("data compaction clock: {e}"))?
        .as_millis();
    let mut new_files = Vec::new();
    let mut output_bytes = 0u64;
    for (bucket, files) in by_bucket {
        if files.len() <= 1 {
            continue;
        }
        // `active_added_files` preserves add order (oldest first), which is
        // what the merge reader expects.
        let paths = files
            .iter()
            .map(|file| {
                file.path
                    .strip_prefix("file://")
                    .unwrap_or(&file.path)
                    .to_string()
            })
            .collect::<Vec<_>>();
        let output = format!(
            "{root}/part-compact{stamp:x}{}_{bucket:04}.parquet",
            new_files.len()
        );
        let options = lakesoul_io::compaction::CompactToOneOptions::new(vec![
            PK_COLUMN.to_string(),
        ]);
        let result =
            lakesoul_io::compaction::compact_to_one_file(&paths, &output, &options)
                .await
                .map_err(|e| format!("data compaction merge bucket {bucket}: {e}"))?;
        output_bytes += result.output_bytes;
        new_files.push(lakesoul_metadata::transfusion::DataFileInfo {
            partition_desc: partition.partition_desc.clone(),
            path: format!("file://{output}"),
            file_op: "add".to_string(),
            size: result.output_bytes as i64,
            bucket_id: Some(bucket),
            modification_time: stamp as i64,
            file_exist_cols: result.file_exist_cols.join(","),
        });
    }
    if new_files.is_empty() {
        return Ok((input_files, 0, 0));
    }
    let output_files = new_files.len();
    client
        .commit_compaction(table, "default", new_files, vec![partition])
        .await
        .map_err(|e| format!("data compaction commit: {e}"))?;
    Ok((input_files, output_files, output_bytes))
}

/// Number and compressed size of the current snapshot's data files.
async fn active_data_file_stats(
    client: &lakesoul_datafusion::MetaDataClientRef,
    table: &str,
    partition_desc: &str,
) -> Result<(usize, u64), String> {
    let table_info = client
        .get_table_info_by_table_name(table, "default")
        .await
        .map_err(|e| format!("active data stats table info: {e}"))?
        .ok_or_else(|| "active data stats found no table".to_string())?;
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .map_err(|e| format!("active data stats partitions: {e}"))?;
    let partition = partitions
        .into_iter()
        .find(|partition| partition.partition_desc == partition_desc)
        .ok_or_else(|| {
            format!("active data stats found no partition {partition_desc}")
        })?;
    let infos = client
        .get_data_file_infos_of_single_partition(&partition)
        .await
        .map_err(|e| format!("active data stats files: {e}"))?;
    let bytes = infos.iter().map(|file| file.size.max(0) as u64).sum();
    Ok((infos.len(), bytes))
}

async fn run_sql(args: &Args, dataset: &Dataset) -> Result<Value, String> {
    use datafusion::prelude::SessionContext;
    use lakesoul_datafusion::cli::CoreArgs;

    let client: lakesoul_datafusion::MetaDataClientRef = Arc::new(
        lakesoul_metadata::MetaDataClient::from_env()
            .await
            .map_err(|e| format!("metadata client: {e}"))?,
    );
    // Read the object-store settings from the same AWS_*/LAKESOUL_* variables
    // the production session uses, so an S3 run can point the table at a real
    // bucket while the ground-truth index stays local under --work-dir.
    let core_args = CoreArgs::from_env();
    let object_store_options = SecretMap::from_map(core_args.s3_options());
    let ctx: Arc<SessionContext> =
        lakesoul_datafusion::create_lakesoul_session_ctx(client.clone(), &core_args)
            .map_err(|e| format!("session: {e}"))?;

    let table = args.table.clone();
    let cdc_scenario = args.sql_cdc_tail || args.sql_cdc_auto;
    let _ = client.drop_table(&table, "default").await;
    let work_dir = prepare_work_dir(&args.work_dir)?;
    clean_work_dir(&work_dir)?;
    if args.clear_split_cache {
        clear_split_cache();
    }

    // The SQL table must carry the same management knobs as the native
    // scenarios: `--gc-grace-seconds`, ratios and GC toggles are only
    // effective on the server when they are part of the table property.
    // Earlier revisions wrote only the tokenizer fields here, so a
    // `--gc-grace-seconds 10` run silently used the 3600s default and never
    // collected a superseded generation.
    let text_option =
        serde_json::to_string(&[table_config(args, "auto", args.max_delta_ratio)])
            .map_err(|e| format!("serialize text index config: {e}"))?
            .replace('\'', "''");
    let location = args
        .sql_s3_location
        .clone()
        .unwrap_or_else(|| work_dir.display().to_string());
    // Automatic maintenance is deferred-only: every scenario stores the
    // explicit deferred property so a mixed-version worker (old binary) can
    // also pick the table up; the write path never builds or compacts shards.
    let deferred_option = ", 'index_maintenance' 'deferred'";
    let payload_column = if args.sql_payload {
        format!(",\n            {PAYLOAD_COLUMN} STRING")
    } else {
        String::new()
    };
    let cdc_column = if cdc_scenario {
        ",\n            op STRING".to_string()
    } else {
        String::new()
    };
    let cdc_options = if cdc_scenario {
        // DataFusion's CREATE EXTERNAL TABLE option keys are `format.`-prefixed
        // (the same form the text index option arrives in); the SQL CDC path
        // resolves the change column from `format.cdc_column` and adds it to
        // the logical schema automatically.
        ", 'format.use_cdc' 'true', 'format.cdc_column' 'op'"
    } else {
        ""
    };
    let create_sql = format!(
        "CREATE EXTERNAL TABLE \"lakesoul\".default.{table} (
            id BIGINT NOT NULL PRIMARY KEY,
            {DOC_COLUMN} STRING{payload_column}{cdc_column}
         ) STORED AS LAKESOUL \
         LOCATION '{location}' \
         OPTIONS ('text_index_columns' '{text_option}', 'hashBucketNum' '{}', 'file_format' '{}'{cdc_options}{deferred_option})",
        args.sql_hash_buckets, args.sql_format
    );
    ctx.sql(&create_sql)
        .await
        .map_err(|e| format!("create table: {e}"))?
        .collect()
        .await
        .map_err(|e| format!("create table: {e}"))?;

    let table_handle =
        lakesoul_datafusion::lakesoul_table::LakeSoulTable::for_name(&table)
            .await
            .map_err(|e| format!("open table: {e}"))?;

    // Base writes + incremental rounds through the production upsert path.
    let rows: Vec<(u64, String)> = dataset
        .docs
        .iter()
        .map(|doc| (doc.key, doc.text.clone()))
        .collect();
    let mut live: HashMap<u64, String> = rows.iter().cloned().collect();
    let base_ops: Vec<&str> = if cdc_scenario {
        vec!["insert"; rows.len()]
    } else {
        Vec::new()
    };
    let t = Instant::now();
    table_handle
        .execute_upsert(doc_batch_sql(
            &rows,
            args.sql_payload,
            (!base_ops.is_empty()).then_some(base_ops.as_slice()),
        )?)
        .await
        .map_err(|e| format!("base insert: {e}"))?;
    let base_insert_ms = t.elapsed().as_secs_f64() * 1000.0;

    // Worker catch-up for the base write.  Tail scenarios build only the base
    // and leave later rounds pending; healthy/auto scenarios catch up after
    // every round.  `--sql-deferred` and ordered `--sql-filter-only` skip
    // maintenance entirely because their queries are exact scans.  Unordered
    // `--sql-filter-unordered` is the indexed filter-only shape: the planner
    // rewrites it to the text scan, so the base index and round catch-up are
    // built normally and healthy buckets use candidate + exact verification.
    let filter_unordered = args.sql_filter_unordered;
    let auto_maintenance = !args.sql_deferred
        && (!args.sql_filter_only || filter_unordered)
        && !(args.sql_defer_tail
            || args.sql_defer_tail_multisplit
            || args.sql_defer_tail_overlap
            || args.sql_cdc_tail);
    let mut base_index_ms = 0.0;
    let mut prefix_partition_desc: Option<String> = None;
    if auto_maintenance
        || args.sql_defer_tail
        || args.sql_defer_tail_multisplit
        || args.sql_defer_tail_overlap
        || args.sql_cdc_tail
    {
        let t = Instant::now();
        let table_info = client
            .get_table_info_by_table_name(&table, "default")
            .await
            .map_err(|e| format!("table info: {e}"))?
            .ok_or_else(|| "table info missing after create".to_string())?;
        let partitions = client
            .get_all_partition_info(&table_info.table_id)
            .await
            .map_err(|e| format!("partitions: {e}"))?;
        let partition_desc = partitions
            .first()
            .map(|partition| partition.partition_desc.clone())
            .ok_or_else(|| "base build found no partition".to_string())?;
        prefix_partition_desc = Some(partition_desc.clone());
        let built =
            lakesoul_datafusion::index_maintenance::build_pending_text_indices_for_table_target_with_options(
                client.clone(),
                table_info,
                object_store_options.clone(),
                DOC_COLUMN.to_string(),
                partition_desc,
            )
            .await
            .map_err(|e| format!("base text index build: {e}"))?;
        if built == 0 {
            return Err("base text index build produced no split".to_string());
        }
        base_index_ms = t.elapsed().as_secs_f64() * 1000.0;
    }

    let overlap_maintenance = args.sql_cdc_auto && args.sql_cdc_overlap;
    let mut pool = Dataset::load_pool(args)?;
    let mut round_ms = Vec::new();
    let mut round_maintenance_ms = if overlap_maintenance {
        vec![0.0; args.rounds]
    } else {
        Vec::new()
    };
    let rounds_started = Instant::now();
    let mut pending_maintenance: Option<PendingCatchUp> = None;
    let mut next_key = args.limit as u64;
    let mut delta_keys: Vec<u64> = Vec::new();
    let mut cdc_updated = 0usize;
    let mut cdc_deleted = 0usize;
    let mut data_compaction_ms = 0.0;
    let mut data_compaction_runs = 0usize;
    let mut data_files_peak = 0usize;
    for round in 0..args.rounds {
        if args.sql_data_compact_every > 0
            && round > 0
            && round % args.sql_data_compact_every == 0
            && auto_maintenance
            && !overlap_maintenance
            && !cdc_scenario
        {
            let partition_desc = prefix_partition_desc
                .as_deref()
                .ok_or_else(|| "data compaction found no partition desc".to_string())?;
            let t = Instant::now();
            let (before, after, bytes) =
                compact_data_partition(&client, &table, &location, partition_desc)
                    .await?;
            let elapsed = t.elapsed().as_secs_f64() * 1000.0;
            data_compaction_ms += elapsed;
            data_compaction_runs += 1;
            data_files_peak = data_files_peak.max(before);
            if std::env::var_os("LAKESOUL_QUERY_TRACE").is_some() {
                eprintln!(
                    "data_compact round={round} before={before} after={after} out_bytes={bytes} ms={elapsed:.3}"
                );
            }
        }
        let mut updates: Vec<(u64, String)> = Vec::new();
        let mut cdc_ops: Vec<&str> = Vec::new();
        if cdc_scenario {
            // CDC tail: each round updates half of the live keys, deletes a
            // tenth, and inserts the rest as new keys.  Tombstones keep the
            // old body (as CDC delete rows usually do) so only the raw PK
            // identifies the overwritten prefix row.  The live map mirrors
            // the CDC-visible current rows for the exact-BM25 baseline.
            let mut live_keys: Vec<u64> = live.keys().copied().collect();
            live_keys.sort_unstable();
            let update_count = (args.per_round / 2).min(live_keys.len());
            let delete_count = (args.per_round / 10)
                .max(1)
                .min(live_keys.len().saturating_sub(update_count));
            for key in live_keys.iter().copied().take(update_count) {
                let text = pool.pop().map(|doc| doc.text).unwrap_or_else(|| {
                    "lakesoul benchmark generated document".to_string()
                });
                live.insert(key, text.clone());
                updates.push((key, text));
                cdc_ops.push("update");
                cdc_updated += 1;
            }
            for key in live_keys
                .iter()
                .copied()
                .skip(update_count)
                .take(delete_count)
            {
                let text = live.remove(&key).unwrap_or_default();
                updates.push((key, text));
                cdc_ops.push("delete");
                cdc_deleted += 1;
            }
            let insert_count = args.per_round.saturating_sub(updates.len());
            for _ in 0..insert_count {
                let text = pool.pop().map(|doc| doc.text).unwrap_or_else(|| {
                    "lakesoul benchmark generated document".to_string()
                });
                let key = next_key;
                next_key += 1;
                live.insert(key, text.clone());
                updates.push((key, text));
                cdc_ops.push("insert");
            }
        } else if args.sql_upsert_existing {
            // Non-CDC plain upsert: each round rewrites a rotating window of
            // existing keys.  The write path is the same `execute_upsert` as
            // append-only rounds; only the key set differs, so maintenance
            // sees an overlapping delta and the clean-chain proof is lost.
            let mut live_keys: Vec<u64> = live.keys().copied().collect();
            live_keys.sort_unstable();
            for slot in 0..args.per_round {
                let key = live_keys[(round * args.per_round + slot) % live_keys.len()];
                let text = pool.pop().map(|doc| doc.text).unwrap_or_else(|| {
                    "lakesoul benchmark generated document".to_string()
                });
                live.insert(key, text.clone());
                updates.push((key, text));
            }
        } else {
            // `--sql-defer-tail-updates` turns later rounds into updates of
            // already-indexed keys (the tail touched-set case).  A multi-split
            // prefix still needs its first round to append new keys so the
            // delta split has a clean append-only proof; later rounds update
            // half of those delta keys and half base keys.  A single-split
            // base prefix updates base keys directly.
            let update_round = args.sql_defer_tail_updates
                && !(args.sql_defer_tail_multisplit && round == 0);
            for slot in 0..args.per_round {
                let text = pool.pop().map(|doc| doc.text).unwrap_or_else(|| {
                    "lakesoul benchmark generated document".to_string()
                });
                let key = if update_round {
                    if args.sql_defer_tail_multisplit {
                        if slot % 2 == 0 {
                            delta_keys[slot / 2]
                        } else {
                            ((slot / 2) % args.limit) as u64
                        }
                    } else {
                        ((round * args.per_round + slot) % args.limit) as u64
                    }
                } else {
                    let key = next_key;
                    next_key += 1;
                    if round == 0 && args.sql_defer_tail_multisplit {
                        delta_keys.push(key);
                    }
                    key
                };
                live.insert(key, text.clone());
                updates.push((key, text));
            }
        }
        let t = Instant::now();
        table_handle
            .execute_upsert(doc_batch_sql(
                &updates,
                args.sql_payload,
                cdc_scenario.then_some(cdc_ops.as_slice()),
            )?)
            .await
            .map_err(|e| format!("round insert: {e}"))?;
        round_ms.push(t.elapsed().as_secs_f64() * 1000.0);
        if overlap_maintenance {
            // Pipelined mode: this round's write has just run while the
            // previous round's catch-up was in flight.  Wait for that catch-up
            // now, then start this round's catch-up so the next write overlaps
            // it.  A zero-build catch-up is valid here: an earlier overlapping
            // build may already have covered the files.
            if let Some(PendingCatchUp {
                round: previous_round,
                handle,
            }) = pending_maintenance.take()
            {
                let (built, elapsed_ms) = handle
                    .await
                    .map_err(|e| format!("round text index task: {e}"))??;
                let _ = built;
                round_maintenance_ms[previous_round] = elapsed_ms;
            }
            let partition_desc = prefix_partition_desc
                .clone()
                .ok_or_else(|| "round text index build found no partition".to_string())?;
            let client_clone = client.clone();
            let table_clone = table.clone();
            let options_clone = object_store_options.clone();
            pending_maintenance = Some(PendingCatchUp {
                round,
                handle: tokio::task::spawn_blocking(move || {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|e| format!("round text index runtime: {e}"))?;
                    let t = Instant::now();
                    let built = runtime.block_on(catch_up_text_partition(
                        &client_clone,
                        &table_clone,
                        &partition_desc,
                        options_clone,
                    ))?;
                    Ok((built, t.elapsed().as_secs_f64() * 1000.0))
                }),
            });
        } else {
            let tail_catch_up_round = args.sql_defer_tail_multisplit
                && (round == 0 || (args.sql_defer_tail_overlap && round == 1));
            let catch_up_round = auto_maintenance || tail_catch_up_round;
            if catch_up_round {
                // Healthy/auto scenarios model the asynchronous worker catching up
                // one shard after each committed round; (multi-split) tail
                // scenarios catch up only the rounds needed to form their prefix.
                let t = Instant::now();
                let partition_desc = prefix_partition_desc.clone().ok_or_else(|| {
                    "round text index build found no partition".to_string()
                })?;
                let built = catch_up_text_partition(
                    &client,
                    &table,
                    &partition_desc,
                    object_store_options.clone(),
                )
                .await
                .map_err(|e| format!("round text index build: {e}"))?;
                if built == 0 {
                    return Err("round text index build produced no split".to_string());
                }
                round_maintenance_ms.push(t.elapsed().as_secs_f64() * 1000.0);
            } else {
                round_maintenance_ms.push(0.0);
            }
        }
    }
    if overlap_maintenance
        && let Some(PendingCatchUp { round, handle }) = pending_maintenance.take()
    {
        let (built, elapsed_ms) = handle
            .await
            .map_err(|e| format!("round text index task: {e}"))??;
        let _ = built;
        round_maintenance_ms[round] = elapsed_ms;
    }
    let rounds_wall_ms = rounds_started.elapsed().as_secs_f64() * 1000.0;
    let (active_data_files, active_data_bytes) = match prefix_partition_desc.as_deref() {
        Some(partition_desc) => {
            active_data_file_stats(&client, &table, partition_desc).await?
        }
        None => (0, 0),
    };
    data_files_peak = data_files_peak.max(active_data_files);

    // Search through SQL: candidate scan + residual exact predicate.
    let filter_only = args.sql_filter_only;
    // Filter-only (`WHERE text_match(...) ORDER BY id LIMIT 100`) is the
    // second user query shape: no relevance ordering or score projection.
    // Its reference is every matching live row ordered by id, not a BM25
    // ranking, so the filter exact-match metric below compares id sets.
    // The unordered variant drops `ORDER BY id`, which lets the planner
    // rewrite the scan: the reference is the full matching id set (to verify
    // every returned row and, when there are at most LIMIT matches, that no
    // match is missing).
    let filter_all_ids: Option<Vec<Vec<u64>>> = if filter_only {
        let live_rows: Vec<(u64, Option<String>)> = live
            .iter()
            .map(|(id, text)| (*id, Some(text.clone())))
            .collect();
        let config = text_config(args);
        Some(
            dataset
                .queries
                .iter()
                .map(|query| {
                    let mut ids = matching_ids(&config, &live_rows, &query.text)
                        .map_err(|e| format!("filter reference: {e}"))?
                        .into_iter()
                        .collect::<Vec<_>>();
                    ids.sort_unstable();
                    Ok(ids)
                })
                .collect::<Result<_, String>>()?,
        )
    } else {
        None
    };
    let filter_gt_ids: Option<Vec<Vec<u64>>> = filter_all_ids.as_ref().map(|all| {
        all.iter()
            .map(|ids| {
                let mut ids = ids.clone();
                ids.truncate(QUALITY_K);
                ids
            })
            .collect()
    });
    let gt = GtIndex::build(&work_dir, &text_config(args), &live)?;
    let gt_ids: Vec<Vec<u64>> = match &filter_gt_ids {
        Some(ids) => ids.clone(),
        None => dataset
            .queries
            .iter()
            .map(|query| gt.top_k(&query.text, QUALITY_K))
            .collect::<Result<_, _>>()?,
    };
    // Every matching live document's exact BM25 score, used for a tie-aware
    // top-k check: when many live documents share a score at the cutoff, any
    // order among them is valid BM25 output and strict id overlap would report
    // artificial ranking drift.
    let gt_scores: Option<Vec<HashMap<u64, f32>>> = if filter_only {
        None
    } else {
        Some(
            dataset
                .queries
                .iter()
                .map(|query| gt.all_scores(&query.text, live.len().max(1)))
                .collect::<Result<_, _>>()?,
        )
    };

    let residual = if args.sql_residual { " AND id > 0" } else { "" };
    let projection = if args.sql_select_payload {
        format!("id, {PAYLOAD_COLUMN}")
    } else if args.sql_select_body {
        format!("id, {DOC_COLUMN}")
    } else {
        "id".to_string()
    };
    let explain_sql = if filter_unordered {
        format!(
            "EXPLAIN VERBOSE SELECT {projection} FROM \"lakesoul\".default.{table} \
             WHERE text_match({DOC_COLUMN}, 'benchmark'){residual} LIMIT 10"
        )
    } else if filter_only {
        format!(
            "EXPLAIN VERBOSE SELECT {projection} FROM \"lakesoul\".default.{table} \
             WHERE text_match({DOC_COLUMN}, 'benchmark'){residual} \
             ORDER BY id LIMIT 10"
        )
    } else {
        format!(
            "EXPLAIN VERBOSE SELECT {projection} FROM \"lakesoul\".default.{table} \
             WHERE text_match({DOC_COLUMN}, 'benchmark'){residual} \
             ORDER BY text_score({DOC_COLUMN}, 'benchmark') DESC LIMIT 10"
        )
    };
    let explain = ctx
        .sql(&explain_sql)
        .await
        .map_err(|e| format!("explain: {e}"))?
        .collect()
        .await
        .map_err(|e| format!("explain: {e}"))?;
    let explain_text = format!("{explain:?}");
    let pushdown = explain_text.contains("LakeSoulTextSearchExec");
    // `--sql-defer-tail` builds a base index over the base files and then
    // appends only new keys, so ordered queries use the prefix+tail hybrid
    // (covered prefix index + exact tail + inclusive global statistics); it
    // is still an indexed path, unlike the fully deferred/fallback scenarios.
    // `--sql-defer-tail-multisplit` additionally catches up the first round as
    // a delta split, so the prefix consists of two splits before the tail.
    let prefix_tail_hybrid =
        (args.sql_defer_tail || args.sql_defer_tail_multisplit || args.sql_cdc_tail)
            && args.rounds > 0;
    let uses_index = pushdown && !(args.sql_deferred || args.sql_residual);

    let filter_order = if filter_unordered { "" } else { " ORDER BY id" };
    let query_sql = |escaped: &str| -> String {
        if filter_only {
            format!(
                "SELECT {projection} FROM \"lakesoul\".default.{table} \
                 WHERE text_match({DOC_COLUMN}, '{escaped}'){residual}{filter_order} LIMIT {QUALITY_K}"
            )
        } else {
            format!(
                "SELECT {projection} FROM \"lakesoul\".default.{table} \
                 WHERE text_match({DOC_COLUMN}, '{escaped}'){residual} \
                 ORDER BY text_score({DOC_COLUMN}, '{escaped}') DESC LIMIT {QUALITY_K}"
            )
        }
    };
    let trace_query = std::env::var_os("LAKESOUL_BENCH_QUERY_TRACE").is_some();
    let mut run_query = |escaped: String| {
        let ctx = Arc::clone(&ctx);
        let sql = query_sql(&escaped);
        async move {
            let t_plan = Instant::now();
            let dataframe = ctx.sql(&sql).await.map_err(|e| format!("sql: {e}"))?;
            let plan_ms = t_plan.elapsed().as_secs_f64() * 1000.0;
            let t_collect = Instant::now();
            let batches = dataframe
                .collect()
                .await
                .map_err(|e| format!("collect: {e}"))?;
            if trace_query {
                eprintln!(
                    "bench_query plan_ms={:.3} collect_ms={:.3}",
                    plan_ms,
                    t_collect.elapsed().as_secs_f64() * 1000.0
                );
            }
            let mut ids = Vec::new();
            for batch in batches {
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .ok_or_else(|| "id column is not Int64".to_string())?;
                for row in 0..batch.num_rows() {
                    ids.push(values.value(row) as u64);
                }
            }
            Ok(SearchOutcome {
                ids,
                // The SQL projection only returns ids; score-sequence fidelity
                // is reported as null for this scenario.
                scores: Vec::new(),
                candidates: 0,
                dropped_stale: 0,
                verify_ms: 0.0,
            })
        }
    };
    let rss_before_queries_mb = current_rss_mb();
    if args.cold_query_start {
        clear_split_cache();
        phase_marker("cold_query_start");
    }
    let mut warmup_ms = 0.0;
    if args.warmup_queries > 0 {
        phase_marker("warmup");
        let t_warmup = Instant::now();
        for query in dataset
            .queries
            .iter()
            .take(args.warmup_queries.min(dataset.queries.len()))
        {
            let escaped = query.text.replace('\'', "''");
            run_query(escaped).await?;
        }
        warmup_ms = t_warmup.elapsed().as_secs_f64() * 1000.0;
        eprintln!("bench_warmup_ms={warmup_ms:.3}");
    }
    phase_marker("measure_start");
    eprintln!("bench_measure_queries={}", dataset.queries.len());
    let measured = measure(&dataset.queries, |query| {
        run_query(query.replace('\'', "''"))
    })
    .await?;
    let outcomes = measured.outcomes;
    let timing = measured.timing;
    phase_marker("measure_end");
    let rss_after_queries_mb = current_rss_mb();
    let rss_peak_mb = proc_peak_rss_mb();
    let quality = summarize_quality(
        &outcomes,
        &gt_ids,
        // SQL queries project ids only, so returned scores are unavailable;
        // score-sequence fidelity is reported as null.
        None,
        &dataset.queries,
        &dataset.qrels,
        args.top_k,
    );
    let filter_exact_match = (filter_only && !filter_unordered).then(|| {
        outcomes
            .iter()
            .zip(&gt_ids)
            .filter(|(outcome, expected)| outcome.ids == **expected)
            .count() as f64
            / outcomes.len().max(1) as f64
    });
    let filter_unordered_valid_fraction = filter_unordered.then(|| {
        let all = filter_all_ids.as_ref().expect("filter reference");
        outcomes
            .iter()
            .zip(all)
            .filter(|(outcome, expected)| {
                let mut seen = std::collections::HashSet::new();
                outcome
                    .ids
                    .iter()
                    .all(|id| expected.contains(id) && seen.insert(*id))
            })
            .count() as f64
            / outcomes.len().max(1) as f64
    });
    // A complete unordered answer must return min(LIMIT, matching rows) valid
    // current rows; when fewer than LIMIT rows match it must return them all.
    // Candidate-budget misses or pending-tail rows omitted from the scan would
    // show up here.
    let filter_unordered_complete_fraction = filter_unordered.then(|| {
        let all = filter_all_ids.as_ref().expect("filter reference");
        outcomes
            .iter()
            .zip(all)
            .filter(|(outcome, expected)| {
                let mut seen = std::collections::HashSet::new();
                outcome.ids.len() == expected.len().min(QUALITY_K)
                    && outcome
                        .ids
                        .iter()
                        .all(|id| expected.contains(id) && seen.insert(*id))
            })
            .count() as f64
            / outcomes.len().max(1) as f64
    });
    // Tie-aware recall@k: a returned id counts when its exact BM25 score is at
    // least the exact k-th score.  With distinct scores this equals strict
    // top-k overlap; with ties it measures ranking drift without penalising a
    // different valid tie order.
    let tie_aware_top_k_recall = gt_scores.as_ref().map(|scores_by_query| {
        let mut total = 0.0;
        for (outcome, scores) in outcomes.iter().zip(scores_by_query) {
            let mut ordered: Vec<f32> = scores.values().copied().collect();
            ordered.sort_by(|left, right| right.total_cmp(left));
            let cutoff = ordered
                .get(args.top_k.saturating_sub(1))
                .copied()
                .unwrap_or(f32::NEG_INFINITY);
            let hits = outcome
                .ids
                .iter()
                .take(args.top_k)
                .filter(|id| scores.get(id).is_some_and(|score| *score >= cutoff - 1e-4))
                .count();
            total += hits as f64 / args.top_k.max(1) as f64;
        }
        total / outcomes.len().max(1) as f64
    });

    // Storage/amplification accounting: active catalog segments vs the files
    // physically retained under the table directory (superseded splits and
    // mutation sidecars stay until GC's grace period expires).
    let catalog = bench_catalog().await?;
    let index_prefixes: Vec<String> = (0..args.sql_hash_buckets)
        .map(|bucket| {
            format!(
                "{}/_text_index/{DOC_COLUMN}/-5/{bucket}",
                location.trim_end_matches('/')
            )
        })
        .collect();
    let active_stats = collect_stats(&catalog, &index_prefixes).await?;
    let local_storage = (!location.starts_with("s3://")).then(|| {
        let root = PathBuf::from(&location);
        let text_index_dir = root.join("_text_index");
        let data_files: Vec<String> = find_data_files(&root)
            .into_iter()
            .map(|path| path.display().to_string())
            .collect();
        let data_bytes: u64 = data_files
            .iter()
            .filter_map(|file| fs::metadata(file).ok())
            .map(|meta| meta.len())
            .sum();
        (
            index_size_bytes(&text_index_dir),
            index_split_count(&text_index_dir),
            data_files.len(),
            data_bytes,
        )
    });
    let (
        text_index_retained_bytes,
        text_index_retained_splits,
        data_files_on_disk,
        data_bytes_on_disk,
    ) = match local_storage {
        Some((bytes, splits, files, data_bytes)) => {
            (Some(bytes), Some(splits), Some(files), Some(data_bytes))
        }
        None => (None, None, None, None),
    };
    let concurrent_maintenance = if args.sql_concurrent_maintenance {
        let partition_desc = prefix_partition_desc
            .clone()
            .ok_or_else(|| "concurrent maintenance found no partition".to_string())?;
        let rss_before_concurrent_mb = current_rss_mb();
        let mut value = run_concurrent_maintenance(
            args,
            &table,
            &location,
            &partition_desc,
            object_store_options.clone(),
            &mut pool,
            &mut next_key,
            &live,
            &dataset.queries,
            &mut run_query,
        )
        .await?;
        value["rss_before_mb"] = json!(rss_before_concurrent_mb);
        value["rss_after_mb"] = json!(current_rss_mb());
        Some(value)
    } else {
        None
    };
    let mut quality_object = quality.metrics_json();
    {
        let object = quality_object.as_object_mut().expect("sql quality object");
        object.insert(
            "tie_aware_top_k_recall".to_string(),
            json!(tie_aware_top_k_recall),
        );
        object.insert("filter_exact_match".to_string(), json!(filter_exact_match));
    }
    let mut summary = json!({
        "scenario": "sql",
        "table": table,
        "tokenizer": args.tokenizer,
        "with_positions": args.with_positions,
        "shards": args.sql_hash_buckets,
        "format": args.sql_format,
        "deferred": args.sql_deferred,
        "deferred_tail": args.sql_defer_tail,
        "deferred_tail_multisplit": args.sql_defer_tail_multisplit,
        "deferred_tail_overlap": args.sql_defer_tail_overlap,
        "deferred_tail_updates": args.sql_defer_tail_updates,
        "cdc_tail": args.sql_cdc_tail,
        "cdc_auto": args.sql_cdc_auto,
        "cdc_overlap": args.sql_cdc_overlap,
        "upsert_existing": args.sql_upsert_existing,
        "maintenance_mode": "deferred",
        "n_cdc_updated": cdc_updated,
        "n_cdc_deleted": cdc_deleted,
        "prefix_tail_hybrid": prefix_tail_hybrid,
        "filter_only": args.sql_filter_only,
        "filter_unordered": filter_unordered,
        "filter_hybrid": prefix_tail_hybrid && args.sql_filter_only,
        "filter_unordered_valid_fraction": filter_unordered_valid_fraction,
        "filter_unordered_complete_fraction": filter_unordered_complete_fraction,
        "warmup_queries": args.warmup_queries,
        "warmup_ms": warmup_ms,
        "cold_query_start": args.cold_query_start,
        "search_concurrent_maintenance": concurrent_maintenance,
        "select_body": args.sql_select_body,
        "payload_column": args.sql_payload,
        "select_payload": args.sql_select_payload,
        "residual_filter": args.sql_residual,
        "n_base": rows.len(),
        "n_rounds": args.rounds,
        "n_written": rows.len() + args.rounds * args.per_round,
        "base_insert_ms": base_insert_ms,
        "base_index_ms": base_index_ms,
        "round_insert_ms": round_ms,
        "round_maintenance_ms": round_maintenance_ms,
        "rounds_wall_ms": rounds_wall_ms,
        "total_write_ms": base_insert_ms + round_ms.iter().sum::<f64>(),
        "total_maintenance_ms": base_index_ms
            + round_maintenance_ms.iter().sum::<f64>(),
        "uses_index": uses_index,
        "quality": quality_object,
        "search": quality_json(&quality, &timing, &outcomes),
        "index_size_bytes": index_size_bytes(&work_dir),
        "index_splits": index_split_count(&work_dir),
        "active_index_splits": active_stats.splits,
        "active_index_bytes": active_stats.index_bytes,
        "active_indexed_docs": active_stats.indexed_docs,
        "active_mutation_records": active_stats.mutation_records,
        "active_max_delta_ratio": active_stats.max_delta_ratio,
        "text_index_retained_bytes": text_index_retained_bytes,
        "text_index_retained_splits": text_index_retained_splits,
        "data_files_on_disk": data_files_on_disk,
        "data_bytes_on_disk": data_bytes_on_disk,
        "data_compaction_every": args.sql_data_compact_every,
        "data_compaction_runs": data_compaction_runs,
        "data_compaction_ms": data_compaction_ms,
        "active_data_files": active_data_files,
        "active_data_bytes": active_data_bytes,
        "active_data_files_peak": data_files_peak,
        "rss_before_queries_mb": rss_before_queries_mb,
        "rss_after_queries_mb": rss_after_queries_mb,
        "rss_peak_mb": rss_peak_mb,
    });
    add_query_metadata(&mut summary, args, dataset);

    if std::env::var_os("LAKESOUL_BENCH_KEEP_TABLE").is_none() {
        let _ = client.drop_table(&table, "default").await;
    }
    write_summary(args, &summary)?;
    Ok(summary)
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

fn main() -> Result<(), String> {
    #[cfg(test)]
    {
        // Cargo compiles this `harness = false` bench with `cfg(test)` for
        // both `cargo bench` and `cargo test --bench`.  `cargo bench` appends
        // `--bench` to the binary arguments, while `cargo test --bench` does
        // not, so use that marker to run the pure unit tests only for cargo
        // test; every benchmark/report run still uses `run_benchmark`.
        if !std::env::args().any(|arg| arg == "--bench") {
            return tests::run_all();
        }
    }
    run_benchmark()
}

fn run_benchmark() -> Result<(), String> {
    let args = parse_args()?;
    if args.raw_queries && args.query_mode != QueryMode::Plain {
        eprintln!(
            "note: --raw-queries uses the query file verbatim; --query-mode {} expansion is skipped",
            args.query_mode.as_str()
        );
    }
    let dataset = Dataset::load(&args)?;
    let judged_queries = dataset
        .queries
        .iter()
        .filter(|query| dataset.qrels.contains_key(&query.id))
        .count();
    if args.raw_queries {
        println!(
            "dataset: {} docs, {} raw queries ({} with qrels, query-mode=raw)",
            dataset.docs.len(),
            dataset.queries.len(),
            judged_queries,
        );
    } else if args.query_mode == QueryMode::Plain {
        println!(
            "dataset: {} docs, {} queries ({} with qrels)",
            dataset.docs.len(),
            dataset.queries.len(),
            judged_queries,
        );
    } else {
        println!(
            "dataset: {} docs, {} queries from {} source plain queries ({} with qrels, query-mode={})",
            dataset.docs.len(),
            dataset.queries.len(),
            dataset.source_query_count,
            judged_queries,
            args.query_mode.as_str(),
        );
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("tokio runtime: {e}"))?;
    let summary = runtime.block_on(async {
        match args.scenario {
            Scenario::Build => run_build(&args, &dataset).await,
            Scenario::Search => run_search(&args, &dataset).await,
            Scenario::Stream => run_stream_inner(&args, &dataset, false).await,
            Scenario::Trigger => run_stream_inner(&args, &dataset, true).await,
            Scenario::Sql => run_sql(&args, &dataset).await,
        }
    })?;
    print_summary(&summary);
    Ok(())
}

#[cfg(test)]
mod tests {
    // These are plain functions called by `run_all` because the bench target
    // has `harness = false` and therefore does not collect libtest `#[test]`
    // functions.  `cargo test --bench text_index_bench` (no `--bench` marker)
    // runs them through the `cfg(test)` branch of `main`; `cargo bench` passes
    // `--bench` and runs `run_benchmark` instead.
    use super::*;

    fn assert_close(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() <= 1e-12,
            "expected {expected}, got {actual}"
        );
    }

    fn judged_map(pairs: &[(u64, u32)]) -> HashMap<u64, u32> {
        pairs.iter().copied().collect()
    }

    fn outcome(ids: Vec<u64>) -> SearchOutcome {
        SearchOutcome {
            ids,
            scores: Vec::new(),
            candidates: 0,
            dropped_stale: 0,
            verify_ms: 0.0,
        }
    }

    fn plain_query(id: &str, text: &str) -> Query {
        Query {
            id: id.to_string(),
            text: text.to_string(),
            variant: None,
            file_variant: None,
        }
    }

    fn qrels_of(pairs: &[(&str, &[(u64, u32)])]) -> Qrels {
        pairs
            .iter()
            .map(|(id, judged)| ((*id).to_string(), judged_map(judged)))
            .collect()
    }

    fn dcg_uses_graded_gains_and_rank() {
        // Gain is (2^grade - 1) / log2(rank + 2) for 0-based rank.
        let expected = 7.0 + 3.0 / 3f64.log2() + 1.0 / 4f64.log2();
        assert_close(dcg(&[3, 2, 1]), expected);
        assert_close(dcg(&[0, 0, 0]), 0.0);
        assert_close(dcg(&[]), 0.0);
        // Higher grades rank higher when placed earlier.
        assert!(dcg(&[2, 1]) > dcg(&[1, 2]));
    }

    fn eval_quality_graded_qrels_recall_and_dcg() {
        let judged = judged_map(&[(10, 2), (20, 0), (30, 1), (110, 1)]);
        let result = [10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110];
        let gt = [10, 20, 99];
        let quality = eval_quality(&result, &gt, Some(&judged), 3);
        // Exact-baseline overlap at k=3: [10, 20, 30] vs [10, 20, 99].
        assert_close(quality.recall_vs_exact_top_k, 2.0 / 3.0);
        // Relevant docs (grade > 0): {10, 30, 110}.  Top-10 retrieves {10, 30}.
        assert_close(quality.recall_at_10, 2.0 / 3.0);
        // Top-100 also retrieves 110 (rank 11).
        assert_close(quality.recall_at_100, 1.0);
        // Top-10 grades: [2, 0, 1, 0, ...] -> 3 + 0 + 1/log2(4).
        let raw_dcg = 3.0 + 1.0 / 4f64.log2();
        assert_close(quality.dcg_at_10, raw_dcg);
        // Ideal grades: [2, 1, 1, 0] -> 3 + 1/log2(3) + 1/log2(4).
        let ideal_dcg = 3.0 + 1.0 / 3f64.log2() + 1.0 / 4f64.log2();
        assert_close(quality.ndcg_at_10, raw_dcg / ideal_dcg);
        assert_close(quality.mrr_at_10, 1.0);
    }

    fn eval_quality_empty_judgments_and_grade_zero() {
        let result = [10, 20];
        let gt = [10, 99];
        let unjudged = eval_quality(&result, &gt, None, 2);
        assert_close(unjudged.recall_vs_exact_top_k, 0.5);
        for value in [
            unjudged.recall_at_10,
            unjudged.dcg_at_10,
            unjudged.ndcg_at_10,
            unjudged.recall_at_100,
            unjudged.mrr_at_10,
        ] {
            assert_close(value, 0.0);
        }

        let empty = HashMap::new();
        let no_judgments = eval_quality(&result, &gt, Some(&empty), 2);
        assert_close(no_judgments.recall_at_10, 0.0);
        assert_close(no_judgments.dcg_at_10, 0.0);
        assert_close(no_judgments.ndcg_at_10, 0.0);
        assert_close(no_judgments.mrr_at_10, 0.0);

        // Grade 0 is not relevant: it does not count as a hit and does not
        // enter the recall denominator.
        let grade_zero = judged_map(&[(10, 0), (20, 0)]);
        let zero = eval_quality(&result, &gt, Some(&grade_zero), 2);
        assert_close(zero.recall_at_10, 0.0);
        assert_close(zero.recall_at_100, 0.0);
        assert_close(zero.dcg_at_10, 0.0);
        assert_close(zero.ndcg_at_10, 0.0);
        assert_close(zero.mrr_at_10, 0.0);

        // One relevant doc (grade 1) plus one grade-0 doc: denominator is 1.
        let mixed = judged_map(&[(10, 1), (20, 0)]);
        let mixed_quality = eval_quality(&result, &gt, Some(&mixed), 2);
        assert_close(mixed_quality.recall_at_10, 1.0);
        assert_close(mixed_quality.recall_at_100, 1.0);
        assert_close(mixed_quality.dcg_at_10, 1.0);
        assert_close(mixed_quality.ndcg_at_10, 1.0);
        assert_close(mixed_quality.mrr_at_10, 1.0);
    }

    fn eval_quality_ndcg_uses_top_ten_ideal_grades() {
        // Twelve relevant documents exist, but NDCG@10's ideal list is only the
        // best ten.  Retrieving ten grade-1 documents in the ideal order must
        // therefore score 1.0, and recall@10 must still use all twelve.
        let judged = judged_map(&(1u64..=12).map(|id| (id, 1u32)).collect::<Vec<_>>());
        let result: Vec<u64> = (1u64..=10).collect();
        let quality = eval_quality(&result, &result, Some(&judged), 10);
        assert_close(quality.recall_at_10, 10.0 / 12.0);
        assert_close(quality.dcg_at_10, dcg(&[1; 10]));
        assert_close(quality.ndcg_at_10, 1.0);
    }

    fn quality_summary_metrics_json_emits_qrels_metrics() {
        let queries = vec![plain_query("q1", ""), plain_query("q2", "")];
        let outcomes = vec![
            outcome(vec![10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110]),
            outcome(vec![5]),
        ];
        let gt = vec![vec![10, 20, 99], vec![5]];
        let qrels = qrels_of(&[
            ("q1", &[(10, 2), (20, 0), (30, 1), (110, 1)]),
            ("q2", &[(5, 1)]),
        ]);
        let indices: Vec<usize> = (0..queries.len()).collect();
        let summary = summarize_quality_indices(
            &indices, &outcomes, &gt, None, &queries, &qrels, 3,
        );
        let value = summary.metrics_json();
        let object = value.as_object().expect("metrics object");
        for key in [
            "recall_at_10",
            "dcg_at_10",
            "ndcg_at_10",
            "recall_at_100",
            "mrr_at_10",
            "recall_at_k_vs_exact_bm25",
        ] {
            assert!(object.contains_key(key), "missing {key}");
        }
        let raw_dcg = 3.0 + 1.0 / 4f64.log2();
        let ideal_dcg = 3.0 + 1.0 / 3f64.log2() + 1.0 / 4f64.log2();
        assert_close(
            object["recall_at_10"].as_f64().expect("recall_at_10"),
            (2.0 / 3.0 + 1.0) / 2.0,
        );
        assert_close(
            object["dcg_at_10"].as_f64().expect("dcg_at_10"),
            (raw_dcg + 1.0) / 2.0,
        );
        assert_close(
            object["ndcg_at_10"].as_f64().expect("ndcg_at_10"),
            (raw_dcg / ideal_dcg + 1.0) / 2.0,
        );
        assert_close(
            object["recall_at_100"].as_f64().expect("recall_at_100"),
            1.0,
        );
        assert_close(object["mrr_at_10"].as_f64().expect("mrr_at_10"), 1.0);
    }

    fn quality_summary_metrics_json_empty_judgments_are_zero() {
        let queries = vec![plain_query("q", "")];
        let outcomes = vec![outcome(vec![1])];
        let gt = vec![vec![1]];
        let summary = summarize_quality_indices(
            &[0],
            &outcomes,
            &gt,
            None,
            &queries,
            &HashMap::new(),
            10,
        );
        let value = summary.metrics_json();
        for key in [
            "recall_at_10",
            "dcg_at_10",
            "ndcg_at_10",
            "recall_at_100",
            "mrr_at_10",
        ] {
            assert_close(value[key].as_f64().expect(key), 0.0);
        }
        assert_eq!(value["non_empty_queries"].as_u64(), Some(1));
    }

    fn quality_by_variant_nulls_qrels_fields_without_judgments() {
        let mut derived = plain_query("q#phrase", "\"alpha beta\"");
        derived.variant = Some(QueryVariant::Phrase);
        let queries = vec![derived];
        let outcomes = vec![outcome(vec![1])];
        let gt = vec![vec![1]];
        let value =
            quality_by_variant_json(&queries, &outcomes, &gt, None, &HashMap::new(), 10)
                .expect("variant groups");
        let group = &value["phrase"];
        assert_eq!(group["has_qrels"].as_bool(), Some(false));
        assert_eq!(group["count"].as_u64(), Some(1));
        for key in [
            "recall_at_10",
            "dcg_at_10",
            "ndcg_at_10",
            "recall_at_100",
            "mrr_at_10",
        ] {
            assert!(group[key].is_null(), "{key} should be null");
        }
        assert_close(group["top_k_exact_order_match_rate"].as_f64().unwrap(), 1.0);
    }

    fn source_queries() -> (Vec<Query>, Qrels) {
        let queries = vec![
            plain_query("q1", "alpha beta gamma"),
            plain_query("q2", "delta epsilon"),
        ];
        let qrels = qrels_of(&[("q1", &[(1, 1), (2, 0)]), ("q2", &[(3, 2)])]);
        (queries, qrels)
    }

    fn outcomes_and_gt(queries: &[Query]) -> (Vec<SearchOutcome>, Vec<Vec<u64>>) {
        let outcomes: Vec<SearchOutcome> = queries
            .iter()
            .map(|query| {
                let is_q1 = query.id == "q1" || query.id.starts_with("q1#");
                outcome(if is_q1 { vec![1, 2] } else { vec![3] })
            })
            .collect();
        let gt = outcomes.iter().map(|o| o.ids.clone()).collect();
        (outcomes, gt)
    }

    fn explicit_expansion_inherits_qrels_and_variants() {
        let (sources, qrels) = source_queries();
        let (expanded, mapped_qrels) =
            expand_queries(sources, qrels.clone(), QueryMode::Explicit, true)
                .expect("explicit expansion");
        // 3-token source: 6 variants; 2-token source: 5 variants.
        assert_eq!(expanded.len(), 11);
        assert!(expanded.iter().all(|query| query.variant.is_some()));
        // Source qrels are retained for stream/trigger judged-set tracking;
        // every variant has its own inherited qrels entry.
        assert_eq!(mapped_qrels.len(), 2 + 11);
        for query in &expanded {
            let source_id = if query.id.starts_with("q1#") {
                "q1"
            } else {
                "q2"
            };
            assert_eq!(
                mapped_qrels.get(&query.id),
                qrels.get(source_id),
                "qrels for {}",
                query.id
            );
        }
        // Derived variants are never filtered out by a post-expansion qrels
        // lookup.
        for id in [
            "q1#phrase",
            "q1#and",
            "q1#or",
            "q1#boost",
            "q1#phrase_prefix_2",
            "q1#phrase_prefix_3",
            "q2#phrase",
            "q2#and",
            "q2#or",
            "q2#boost",
            "q2#phrase_prefix_2",
        ] {
            assert!(expanded.iter().any(|query| query.id == id), "missing {id}");
        }
        assert!(
            !expanded
                .iter()
                .any(|query| query.id == "q1" || query.id == "q2")
        );

        let (outcomes, gt) = outcomes_and_gt(&expanded);
        let value =
            quality_by_variant_json(&expanded, &outcomes, &gt, None, &mapped_qrels, 10)
                .expect("variant groups");
        let groups = value.as_object().expect("variant groups");
        assert_eq!(groups["phrase"]["count"].as_u64(), Some(2));
        assert_eq!(groups["phrase"]["has_qrels"].as_bool(), Some(true));
        assert_close(groups["phrase"]["recall_at_10"].as_f64().unwrap(), 1.0);
        // q1 (grade 1) DCG=1; q2 (grade 2) DCG=3 -> group mean 2.0.
        assert_close(groups["phrase"]["dcg_at_10"].as_f64().unwrap(), 2.0);
        assert_eq!(groups["phrase_prefix_3"]["count"].as_u64(), Some(1));
        assert_close(
            groups["phrase_prefix_3"]["recall_at_10"].as_f64().unwrap(),
            1.0,
        );
        assert_close(
            groups["phrase_prefix_3"]["dcg_at_10"].as_f64().unwrap(),
            1.0,
        );
    }

    fn both_expansion_does_not_double_count_qrels() {
        let (sources, qrels) = source_queries();
        let (expanded, mapped_qrels) =
            expand_queries(sources, qrels.clone(), QueryMode::Both, true)
                .expect("both expansion");
        // 2 plain queries + 11 derived variants.
        assert_eq!(expanded.len(), 13);
        // Exactly one qrels entry per expanded query: no duplicate keys and no
        // source judgment folded into another query.
        assert_eq!(mapped_qrels.len(), expanded.len());
        for query in &expanded {
            let source_id = if query.id == "q1" || query.id.starts_with("q1#") {
                "q1"
            } else {
                "q2"
            };
            assert_eq!(
                mapped_qrels.get(&query.id),
                qrels.get(source_id),
                "qrels for {}",
                query.id
            );
        }
        assert_eq!(
            expanded
                .iter()
                .filter(|query| query.id == "q1" || query.id == "q2")
                .count(),
            2
        );
        assert_ne!(mapped_qrels.get("q1#and"), mapped_qrels.get("q2#and"));

        let (outcomes, gt) = outcomes_and_gt(&expanded);
        let value =
            quality_by_variant_json(&expanded, &outcomes, &gt, None, &mapped_qrels, 10)
                .expect("variant groups");
        let groups = value.as_object().expect("variant groups");
        let grouped: u64 = groups
            .values()
            .map(|group| group["count"].as_u64().unwrap())
            .sum();
        assert_eq!(grouped, expanded.len() as u64);
        assert_eq!(groups["plain"]["count"].as_u64(), Some(2));
        assert_eq!(groups["and"]["count"].as_u64(), Some(2));
        assert_close(groups["plain"]["recall_at_10"].as_f64().unwrap(), 1.0);
        assert_close(groups["plain"]["dcg_at_10"].as_f64().unwrap(), 2.0);
        for group in groups.values() {
            assert_eq!(group["has_qrels"].as_bool(), Some(true));
        }
    }

    fn plain_stats_scope_matches_production_boundaries() {
        // Single-shard plain queries keep the local/searcher fast path.
        assert_eq!(plain_stats_scope(1, "alpha beta"), PlainStatsScope::Local);
        assert_eq!(plain_stats_scope(0, "alpha beta"), PlainStatsScope::Local);
        // Multi-shard plain queries merge cross-shard live statistics.
        assert_eq!(plain_stats_scope(2, "alpha beta"), PlainStatsScope::Global);
        // Explicit syntax keeps shard-local searcher statistics.
        for query in [
            "\"alpha beta\"",
            "\"alpha beta\"*",
            "alpha AND beta",
            "alpha OR beta",
            "alpha^2 beta",
        ] {
            assert_eq!(
                plain_stats_scope(2, query),
                PlainStatsScope::Local,
                "explicit query {query}"
            );
        }
    }

    fn merge_shard_stats_merges_live_corpora() {
        let doc_freq = |pairs: &[(&str, u64)]| -> HashMap<String, u64> {
            pairs
                .iter()
                .map(|(term, count)| ((*term).to_string(), *count))
                .collect()
        };
        let shard_one = CorpusStats {
            num_docs: 2,
            total_tokens: 10,
            doc_freq: doc_freq(&[("alpha", 2), ("beta", 1)]),
        };
        let shard_two = CorpusStats {
            num_docs: 3,
            total_tokens: 20,
            doc_freq: doc_freq(&[("beta", 3), ("gamma", 1)]),
        };
        let merged = merge_shard_stats(vec![shard_one, shard_two]).expect("merged stats");
        assert_eq!(merged.num_docs, 5);
        assert_eq!(merged.total_tokens, 30);
        assert_eq!(merged.doc_freq.get("alpha"), Some(&2));
        assert_eq!(merged.doc_freq.get("beta"), Some(&4));
        assert_eq!(merged.doc_freq.get("gamma"), Some(&1));

        assert!(merge_shard_stats(Vec::<CorpusStats>::new()).is_none());
        let empty_shard = CorpusStats {
            num_docs: 0,
            total_tokens: 0,
            doc_freq: HashMap::new(),
        };
        assert!(merge_shard_stats(vec![empty_shard]).is_none());
    }

    fn search_catalog_guard_rejects_empty_index() {
        let work_dir = Path::new("/tmp/text-bench-work");
        assert!(ensure_search_catalog_ready(0, 0, work_dir).is_ok());
        assert!(ensure_search_catalog_ready(10, 2, work_dir).is_ok());
        let error = ensure_search_catalog_ready(10, 0, work_dir).unwrap_err();
        assert!(
            error.contains("no splits"),
            "unexpected guard error: {error}"
        );
    }

    /// Runs the pure unit tests because `harness = false` benches do not get
    /// libtest's runner.  Invoked by `cargo test --bench text_index_bench`.
    pub(crate) fn run_all() -> Result<(), String> {
        let tests: &[(&str, fn())] = &[
            (
                "dcg_uses_graded_gains_and_rank",
                dcg_uses_graded_gains_and_rank,
            ),
            (
                "eval_quality_graded_qrels_recall_and_dcg",
                eval_quality_graded_qrels_recall_and_dcg,
            ),
            (
                "eval_quality_empty_judgments_and_grade_zero",
                eval_quality_empty_judgments_and_grade_zero,
            ),
            (
                "eval_quality_ndcg_uses_top_ten_ideal_grades",
                eval_quality_ndcg_uses_top_ten_ideal_grades,
            ),
            (
                "quality_summary_metrics_json_emits_qrels_metrics",
                quality_summary_metrics_json_emits_qrels_metrics,
            ),
            (
                "quality_summary_metrics_json_empty_judgments_are_zero",
                quality_summary_metrics_json_empty_judgments_are_zero,
            ),
            (
                "quality_by_variant_nulls_qrels_fields_without_judgments",
                quality_by_variant_nulls_qrels_fields_without_judgments,
            ),
            (
                "explicit_expansion_inherits_qrels_and_variants",
                explicit_expansion_inherits_qrels_and_variants,
            ),
            (
                "both_expansion_does_not_double_count_qrels",
                both_expansion_does_not_double_count_qrels,
            ),
            (
                "plain_stats_scope_matches_production_boundaries",
                plain_stats_scope_matches_production_boundaries,
            ),
            (
                "merge_shard_stats_merges_live_corpora",
                merge_shard_stats_merges_live_corpora,
            ),
            (
                "search_catalog_guard_rejects_empty_index",
                search_catalog_guard_rejects_empty_index,
            ),
        ];
        for (name, test) in tests {
            test();
            println!("test {name} ... ok");
        }
        println!("test result: ok. {} passed", tests.len());
        Ok(())
    }
}
