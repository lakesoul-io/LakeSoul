// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Vector index benchmark: build / search / stream / trigger.
//!
//! Dataset files are read directly from fvecs/ivecs (no download); the
//! LakeSoul table data files are written in **vortex** format
//! (`PhysicalFormat::Vortex`).
//!
//! Skeleton scope (this file):
//!   * fvecs/ivecs readers
//!   * brute-force ground truth + recall / QPS measurement
//!   * metrics collection (wall time, RSS, index size, cluster stats)
//!   * `build` and `search` scenarios
//!   * `stream` / `trigger` scenarios are stubs (policy wiring comes next)
//!
//! Usage:
//!   cargo bench -p lakesoul-datafusion --bench vector_rebuild_bench -- \
//!       --scenario build \
//!       --base ~/program/opensource/rabitq-rs/data/gist/gist_base.fvecs \
//!       --query ~/program/opensource/rabitq-rs/data/gist/gist_query.fvecs \
//!       --gt ~/program/opensource/rabitq-rs/data/gist/gist_groundtruth.ivecs \
//!       --limit 100000 --nlist 256 --work-dir /tmp/lakesoul_test/vector_bench/gist
//!
//!   cargo bench -p lakesoul-datafusion --bench vector_rebuild_bench -- \
//!       --scenario search --reuse --work-dir /tmp/lakesoul_test/vector_bench/gist \
//!       --base ... --query ... --gt ...

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{
    ArrayRef, FixedSizeListBuilder, Float16Builder, Float32Builder, Int64Array,
    ListBuilder, RecordBatch, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{
    CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider,
};
use datafusion::datasource::memory::MemTable;
use lakesoul_common::IndexKind;
use lakesoul_common::misc::SecretMap;
use lakesoul_datafusion::cli::CoreArgs;
use lakesoul_datafusion::index::IndexManagementConfig;
use lakesoul_datafusion::udf::vector_search_marker::LakeSoulVectorSearchConfig;
use lakesoul_datafusion::vector_index::{
    VectorIndexParams, VectorIndexTableConfig, auto_build_vector_index,
    vector_index_columns_to_json,
};
use lakesoul_io::config::LakeSoulIOConfigBuilder;
use lakesoul_io::file_format::PhysicalFormat;
use lakesoul_io::index::prefix::shard_index_prefix;
use lakesoul_io::vector::builder::VectorShardIndexBuilder;
use lakesoul_io::writer::create_writer_with_io_config;
use lakesoul_metadata::index_catalog::{CommitMode, VectorCatalog};
use lakesoul_vector::{
    IndexHeader, IndexStore, IvfRabitqIndex, Metric, RotatorType, SearchDiagnostics,
    SearchParams, SegmentEntry, VectorIndexConfig,
};
use object_store::local::LocalFileSystem;
use rand::SeedableRng;
use rand::rngs::StdRng;
use serde_json::{Value, json};

const PK_COLUMN: &str = "id";
const VEC_COLUMN: &str = "vec";
const DEFAULT_WORK_DIR: &str = "/tmp/lakesoul_test/vector_bench";
const WRITE_BATCH_SIZE: usize = 8192;
/// `max_delta_ratio` used to force a rebuild through the real auto policy
/// (`always` and the periodic rounds): any non-zero delta exceeds it.
const FORCE_REBUILD_RATIO: f32 = 1e-9;

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Build,
    Search,
    Stream,
    Trigger,
    /// End-to-end DataFusion SQL: write through INSERT, search through
    /// `ORDER BY array_distance(...) LIMIT k` (index candidates + exact
    /// re-rank).  Requires PostgreSQL metadata.
    Sql,
    /// Hand-written Rust reference for the snapshot batch path: load the
    /// table's vector shards straight from the catalog and run the same
    /// "one thread per shard, rayon over queries, merge per query" pipeline
    /// without DataFusion, to measure how close the SQL path gets.
    RustShardBatch,
    /// Planning-only probe: splits `ctx.sql` (parse+analysis), the logical
    /// optimizer and the physical planner for the index-only vector statement
    /// and for a trivial statement on the same table, so the per-statement
    /// overheads can be attributed.
    PlanProbe,
}

/// Rebuild policy exercised by the `stream`/`trigger` scenarios.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Policy {
    /// `rebuild_mode: "none"` — incremental delta segments only.
    None,
    /// `rebuild_mode: "auto"` with `--max-delta-ratio`.
    Auto,
    /// Incremental, with a forced rebuild every `--period` rounds.
    Periodic,
    /// Rebuild on every round (forced through the auto policy).
    Always,
}

/// How the per-round update vectors are generated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Drift {
    /// Uniformly sampled from the update pool (learn set or base).
    Uniform,
    /// Sampled from a small region around a random anchor (skewed growth).
    Skew,
    /// Uniform samples translated by a fixed offset (distribution shift).
    Shift,
}

/// Storage element types compared by the SQL scenario's `--vector-type`.
///
/// The benchmark writes the same in-memory `f32` source vectors in either
/// full or half precision; the ground truth stays the original `f32` data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VectorType {
    F32,
    F16,
}

impl VectorType {
    fn name(self) -> &'static str {
        match self {
            Self::F32 => "f32",
            Self::F16 => "f16",
        }
    }

    fn element_type(self) -> DataType {
        match self {
            Self::F32 => DataType::Float32,
            Self::F16 => DataType::Float16,
        }
    }
}

#[derive(Debug, Clone)]
struct Args {
    scenario: Scenario,
    base: PathBuf,
    query: PathBuf,
    gt: Option<PathBuf>,
    learn: Option<PathBuf>,
    /// Cap on base vectors (scaling curves). `None` = all.
    limit: Option<usize>,
    /// Cap on query vectors.
    n_queries: usize,
    nlist: usize,
    total_bits: usize,
    metric: Metric,
    top_k: usize,
    /// nprobe values swept by `search`.
    nprobe_sweep: Vec<usize>,
    /// nprobe used by non-sweep measurements.
    nprobe: usize,
    threads: usize,
    seed: u64,
    work_dir: PathBuf,
    out: Option<PathBuf>,
    /// Reuse an existing index in `work_dir` instead of rebuilding it.
    reuse: bool,
    /// Print the per-stage search counters at `--nprobe` (search scenario).
    search_stats: bool,
    /// Cluster-probe parallelism for the search scenario (1 = sequential).
    search_parallelism: usize,
    /// SQL scenario: queries kept in flight at the same time (default 1).
    concurrency: usize,
    /// Repetitions of the planning-only probe (`--scenario plan-probe`).
    probe_rounds: usize,
    /// SQL scenario: queries per snapshot-batch search (0 = use per-query SQL).
    batch_size: usize,
    /// SQL scenario: only create the table, write the data and build the
    /// index, then stop (search runs use `--reuse`).
    build_only: bool,
    // ---- stream / trigger ----
    policy: Policy,
    max_delta_ratio: f32,
    /// Periodic policy: force a rebuild every N rounds.
    period: usize,
    rounds: usize,
    per_round: usize,
    drift: Drift,
    /// `shift` drift: offset magnitude as a fraction of the mean vector norm.
    drift_strength: f32,
    /// Measure recall/QPS every N rounds (brute-force GT is recomputed).
    checkpoint_every: usize,
    /// Checkpoint queries follow the drift distribution (default).  With
    /// `--static-queries` the dataset's fixed queries are used instead.
    query_drift: bool,
    /// Table name for the SQL scenario.
    table: String,
    /// Physical format for the SQL scenario's table ("parquet" or "vortex").
    sql_format: String,
    /// Number of hash buckets for the SQL scenario's table.
    sql_hash_buckets: usize,
    /// Vector column element type for the SQL scenario (`f32` or `f16`).
    vector_type: VectorType,
    /// Candidate ordering for the SQL scenario: `exact` re-ranks against the
    /// stored vector column, `index` orders by the index distance only.
    rerank: String,
    /// Table location for the SQL scenario; defaults to `--work-dir`.  Set to
    /// an `s3://bucket/prefix` URL to run the table (data + index) on object
    /// storage, configured through the `AWS_*` environment variables.
    table_root: Option<String>,
    /// Print full usage.
    help: bool,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            scenario: Scenario::Build,
            base: PathBuf::new(),
            query: PathBuf::new(),
            gt: None,
            learn: None,
            limit: None,
            n_queries: 100,
            nlist: 256,
            total_bits: 7,
            metric: Metric::L2,
            top_k: 10,
            nprobe_sweep: vec![1, 4, 16, 64, 128, 256],
            nprobe: 64,
            threads: 16,
            seed: 42,
            work_dir: PathBuf::from(DEFAULT_WORK_DIR),
            out: None,
            reuse: false,
            search_stats: false,
            search_parallelism: 1,
            concurrency: 1,
            probe_rounds: 30,
            batch_size: 0,
            build_only: false,
            policy: Policy::Auto,
            max_delta_ratio: 1.0,
            period: 3,
            rounds: 10,
            per_round: 10_000,
            drift: Drift::Uniform,
            drift_strength: 0.5,
            checkpoint_every: 1,
            query_drift: true,
            table: "vec_bench_sql".to_string(),
            sql_format: "vortex".to_string(),
            sql_hash_buckets: 1,
            vector_type: VectorType::F32,
            rerank: "exact".to_string(),
            table_root: None,
            help: false,
        }
    }
}

fn usage() -> String {
    format!(
        r#"vector_rebuild_bench — LakeSoul IVF+RaBitQ index benchmark

USAGE:
  cargo bench -p lakesoul-datafusion --bench vector_rebuild_bench -- [OPTIONS]

OPTIONS:
  --scenario <build|search|stream|trigger|sql|rust-shard-batch|plan-probe>
                                            Scenario to run (default: build)
  --base <path.fvecs>                       Base vectors (required)
  --query <path.fvecs>                      Query vectors (required)
  --gt <path.ivecs>                         Ground truth (optional; brute-forced if absent)
  --learn <path.fvecs>                      Update pool for stream (default: base vectors)
  --limit <N>                               Cap base vectors (default: all)
  --n-queries <N>                           Cap queries used (default: 100)
  --nlist <N>                               IVF clusters (default: 256)
  --total-bits <N>                          RaBitQ total bits, 1-16 (default: 7)
  --metric <l2|ip>                          Distance metric (default: l2)
  --top-k <N>                               Recall@k / search top-k (default: 10)
  --nprobe <N>                              nprobe for non-sweep measurements (default: 64)
  --nprobe-sweep <a,b,c>                    nprobe sweep for `search` (default: 1,4,16,64,128,256)
  --threads <N>                             Worker threads / RAYON_NUM_THREADS (default: 16)
  --seed <N>                                Random seed (default: 42)
  --work-dir <path>                         Data + index directory (default: {DEFAULT_WORK_DIR})
  --out <path.json>                         Write the result summary as JSON
  --reuse                                   Reuse an existing index in --work-dir
  --search-stats                            Print the per-stage search counters at --nprobe
                                            (search scenario)
  --search-parallelism <n>                  Probe n clusters concurrently in the search scenario
                                            (default: 1 = sequential)
  --concurrency <n>                         SQL scenario: queries kept in flight at the same time
  --probe-rounds <n>                        plan-probe scenario: measured repetitions (default: 30)
                                            (default: 1 = one query at a time)
  --batch-size <n|auto>                     SQL scenario: run the queries through the snapshot-batch
                                            vector search in groups of n, or `auto` for the default
                                            (default: 0 = per-query SQL)
  --build-only                              SQL scenario: build the table + index and stop, so the
                                            search can run in its own process (with --reuse)

STREAM / TRIGGER:
  --policy <none|auto|periodic|always>      Rebuild policy (default: auto)
  --max-delta-ratio <F>                     Auto policy threshold (default: 1.0)
  --period <N>                              Periodic policy: rebuild every N rounds (default: 3)
  --rounds <N>                              Update rounds (default: 10)
  --per-round <N>                           Vectors written per round (default: 10000)
  --drift <uniform|skew|shift>              Update distribution (default: uniform)
  --drift-strength <F>                      Shift offset / mean-norm fraction (default: 0.5)
  --checkpoint-every <N>                    Recall/QPS checkpoint every N rounds (default: 1)
  --static-queries                          Measure recall on the dataset's fixed queries
                                            (default: checkpoint queries follow the drift)
  --table <name>                            Table name for the SQL scenario (default: vec_bench_sql)
  --sql-format <parquet|vortex>              Data file format for the SQL scenario (default: vortex)
  --sql-hash-buckets <n>                     Hash buckets for the SQL scenario (default: 1)
  --vector-type <f32|f16>                    Vector column element type for the SQL scenario
                                             (default: f32; f16 stores half precision)
  --rerank <exact|index>                     SQL scenario candidate ordering (default: exact);
                                             index orders by the index distance only
  --table-root <url>                         SQL scenario table location (default: --work-dir);
                                             use s3://bucket/prefix for object storage
                                             (endpoint and keys from AWS_* env vars)

  --help                                    Show this help
"#
    )
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args::default();
    let argv: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < argv.len() {
        let flag = argv[i].as_str();
        let mut value = |name: &str| -> Result<String, String> {
            i += 1;
            argv.get(i)
                .cloned()
                .ok_or_else(|| format!("missing value for {name}"))
        };
        match flag {
            "--scenario" => {
                args.scenario = match value(flag)?.as_str() {
                    "build" => Scenario::Build,
                    "search" => Scenario::Search,
                    "stream" => Scenario::Stream,
                    "trigger" => Scenario::Trigger,
                    "sql" => Scenario::Sql,
                    "rust-shard-batch" => Scenario::RustShardBatch,
                    "plan-probe" => Scenario::PlanProbe,
                    other => return Err(format!("unknown scenario: {other}")),
                };
            }
            "--base" => args.base = PathBuf::from(value(flag)?),
            "--query" => args.query = PathBuf::from(value(flag)?),
            "--gt" => args.gt = Some(PathBuf::from(value(flag)?)),
            "--learn" => args.learn = Some(PathBuf::from(value(flag)?)),
            "--limit" => {
                args.limit = Some(
                    value(flag)?
                        .parse()
                        .map_err(|e| format!("bad --limit: {e}"))?,
                )
            }
            "--n-queries" => {
                args.n_queries = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --n-queries: {e}"))?
            }
            "--nlist" => {
                args.nlist = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --nlist: {e}"))?
            }
            "--total-bits" => {
                args.total_bits = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --total-bits: {e}"))?
            }
            "--metric" => {
                args.metric = match value(flag)?.to_lowercase().as_str() {
                    "l2" => Metric::L2,
                    "ip" | "innerproduct" => Metric::InnerProduct,
                    other => return Err(format!("unknown metric: {other}")),
                }
            }
            "--top-k" => {
                args.top_k = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --top-k: {e}"))?
            }
            "--nprobe" => {
                args.nprobe = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --nprobe: {e}"))?
            }
            "--nprobe-sweep" => {
                args.nprobe_sweep = value(flag)?
                    .split(',')
                    .map(|s| {
                        s.trim()
                            .parse::<usize>()
                            .map_err(|e| format!("bad --nprobe-sweep: {e}"))
                    })
                    .collect::<Result<Vec<_>, _>>()?
            }
            "--threads" => {
                args.threads = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --threads: {e}"))?
            }
            "--seed" => {
                args.seed = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --seed: {e}"))?
            }
            "--work-dir" => args.work_dir = PathBuf::from(value(flag)?),
            "--out" => args.out = Some(PathBuf::from(value(flag)?)),
            "--reuse" => args.reuse = true,
            "--search-stats" => args.search_stats = true,
            "--search-parallelism" => {
                args.search_parallelism = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --search-parallelism: {e}"))?
            }
            "--probe-rounds" => {
                args.probe_rounds = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --probe-rounds: {e}"))?;
            }
            "--concurrency" => {
                args.concurrency = value(flag)?
                    .parse::<usize>()
                    .map_err(|e| format!("bad --concurrency: {e}"))?
                    .max(1)
            }
            "--batch-size" => {
                let raw = value(flag)?;
                args.batch_size = if raw.eq_ignore_ascii_case("auto") {
                    usize::MAX
                } else {
                    raw.parse::<usize>()
                        .map_err(|e| format!("bad --batch-size: {e}"))?
                }
            }
            "--build-only" => args.build_only = true,
            "--table" => args.table = value(flag)?,
            "--sql-format" => args.sql_format = value(flag)?,
            "--sql-hash-buckets" => {
                args.sql_hash_buckets = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --sql-hash-buckets: {e}"))?
            }
            "--vector-type" => {
                args.vector_type = match value(flag)?.to_lowercase().as_str() {
                    "f32" | "float32" => VectorType::F32,
                    "f16" | "float16" | "half" => VectorType::F16,
                    other => return Err(format!("unknown vector type: {other}")),
                }
            }
            "--rerank" => {
                args.rerank = match value(flag)?.to_lowercase().as_str() {
                    "exact" => "exact".to_string(),
                    "index" => "index".to_string(),
                    other => return Err(format!("unknown rerank mode: {other}")),
                }
            }
            "--table-root" => args.table_root = Some(value(flag)?.to_string()),
            "--policy" => {
                args.policy = match value(flag)?.to_lowercase().as_str() {
                    "none" => Policy::None,
                    "auto" => Policy::Auto,
                    "periodic" => Policy::Periodic,
                    "always" => Policy::Always,
                    other => return Err(format!("unknown policy: {other}")),
                }
            }
            "--max-delta-ratio" => {
                args.max_delta_ratio = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --max-delta-ratio: {e}"))?
            }
            "--period" => {
                args.period = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --period: {e}"))?
            }
            "--rounds" => {
                args.rounds = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --rounds: {e}"))?
            }
            "--per-round" => {
                args.per_round = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --per-round: {e}"))?
            }
            "--drift" => {
                args.drift = match value(flag)?.to_lowercase().as_str() {
                    "uniform" => Drift::Uniform,
                    "skew" => Drift::Skew,
                    "shift" => Drift::Shift,
                    other => return Err(format!("unknown drift: {other}")),
                }
            }
            "--drift-strength" => {
                args.drift_strength = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --drift-strength: {e}"))?
            }
            "--checkpoint-every" => {
                args.checkpoint_every = value(flag)?
                    .parse()
                    .map_err(|e| format!("bad --checkpoint-every: {e}"))?
            }
            "--static-queries" => args.query_drift = false,
            // `cargo bench` appends `--bench` (and `cargo test` `--test`) to
            // harness = false targets; ignore them.
            "--bench" | "--test" => {}
            "--help" | "-h" => args.help = true,
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    if !args.help
        && (args.base.as_os_str().is_empty() || args.query.as_os_str().is_empty())
    {
        return Err("--base and --query are required (see --help)".to_string());
    }
    if matches!(args.scenario, Scenario::Stream | Scenario::Trigger) {
        if args.per_round == 0 {
            return Err("--per-round must be > 0".to_string());
        }
        if args.rounds == 0 {
            return Err("--rounds must be > 0".to_string());
        }
        if args.period == 0 {
            return Err("--period must be > 0".to_string());
        }
        if args.checkpoint_every == 0 {
            return Err("--checkpoint-every must be > 0".to_string());
        }
    }
    if args.vector_type != VectorType::F32 && args.scenario != Scenario::Sql {
        return Err("--vector-type is only supported by --scenario sql".to_string());
    }
    if args.rerank != "exact"
        && !matches!(args.scenario, Scenario::Sql | Scenario::PlanProbe)
    {
        return Err(
            "--rerank is only supported by --scenario sql / plan-probe".to_string()
        );
    }
    if args.table_root.is_some() && args.scenario != Scenario::Sql {
        return Err("--table-root is only supported by --scenario sql".to_string());
    }
    Ok(args)
}

// ---------------------------------------------------------------------------
// fvecs / ivecs readers
// ---------------------------------------------------------------------------

/// Row-major fvecs contents: `n` vectors of `dim` f32 values.
#[derive(Debug, Clone)]
struct Fvecs {
    dim: usize,
    n: usize,
    data: Vec<f32>,
}

impl Fvecs {
    fn query(&self, i: usize) -> &[f32] {
        &self.data[i * self.dim..(i + 1) * self.dim]
    }
}

/// Row-major ivecs contents: `n` rows of `k` i32 values.
#[derive(Debug, Clone)]
struct Ivecs {
    k: usize,
    n: usize,
    data: Vec<i32>,
}

impl Ivecs {
    fn row(&self, i: usize) -> &[i32] {
        &self.data[i * self.k..(i + 1) * self.k]
    }
}

fn read_fvecs(path: &Path, limit: Option<usize>) -> Result<Fvecs, String> {
    let file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let mut dim_buf = [0u8; 4];
    let mut data: Vec<f32> = Vec::new();
    let mut dim: Option<usize> = None;
    loop {
        if let (Some(d), Some(limit)) = (dim, limit)
            && data.len() / d >= limit
        {
            break;
        }
        // Each record starts with its own dim header.
        match reader.read_exact(&mut dim_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(format!("read {}: {e}", path.display())),
        }
        let record_dim = i32::from_le_bytes(dim_buf);
        if record_dim <= 0 || record_dim > 100_000 {
            return Err(format!(
                "invalid fvecs dim {record_dim} in {}",
                path.display()
            ));
        }
        let record_dim = record_dim as usize;
        let d = *dim.get_or_insert(record_dim);
        if record_dim != d {
            return Err(format!(
                "inconsistent fvecs dim {record_dim} (expected {d}) in {}",
                path.display()
            ));
        }
        let mut record = vec![0u8; d * 4];
        reader
            .read_exact(&mut record)
            .map_err(|e| format!("read record of {}: {e}", path.display()))?;
        data.extend(
            record
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| f32::from_le_bytes(*c)),
        );
    }
    let dim = dim.ok_or_else(|| format!("empty fvecs file {}", path.display()))?;
    Ok(Fvecs {
        dim,
        n: data.len() / dim,
        data,
    })
}

fn read_ivecs(path: &Path, limit: Option<usize>) -> Result<Ivecs, String> {
    let file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let mut k_buf = [0u8; 4];
    let mut data: Vec<i32> = Vec::new();
    let mut k: Option<usize> = None;
    loop {
        if let (Some(kk), Some(limit)) = (k, limit)
            && data.len() / kk >= limit
        {
            break;
        }
        match reader.read_exact(&mut k_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(format!("read {}: {e}", path.display())),
        }
        let record_k = i32::from_le_bytes(k_buf);
        if record_k <= 0 || record_k > 100_000 {
            return Err(format!("invalid ivecs k {record_k} in {}", path.display()));
        }
        let record_k = record_k as usize;
        let kk = *k.get_or_insert(record_k);
        if record_k != kk {
            return Err(format!(
                "inconsistent ivecs k {record_k} (expected {kk}) in {}",
                path.display()
            ));
        }
        let mut record = vec![0u8; kk * 4];
        reader
            .read_exact(&mut record)
            .map_err(|e| format!("read record of {}: {e}", path.display()))?;
        data.extend(
            record
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| i32::from_le_bytes(*c)),
        );
    }
    let k = k.ok_or_else(|| format!("empty ivecs file {}", path.display()))?;
    Ok(Ivecs {
        k,
        n: data.len() / k,
        data,
    })
}

// ---------------------------------------------------------------------------
// Dataset
// ---------------------------------------------------------------------------

struct Dataset {
    base: Fvecs,
    queries: Fvecs,
    /// Provided or brute-forced ground truth, aligned with `queries`.
    gt: Ivecs,
    /// Extra vectors usable as the stream update pool (optional).
    #[allow(dead_code)]
    learn: Option<Fvecs>,
    gt_source: &'static str,
}

impl Dataset {
    fn dim(&self) -> usize {
        self.base.dim
    }
}

fn load_dataset(args: &Args) -> Result<Dataset, String> {
    println!(
        "loading base {} (limit {:?}) ...",
        args.base.display(),
        args.limit
    );
    let base = read_fvecs(&args.base, args.limit)?;
    println!(
        "loading query {} (limit {}) ...",
        args.query.display(),
        args.n_queries
    );
    let queries = read_fvecs(&args.query, Some(args.n_queries))?;
    if queries.dim != base.dim {
        return Err(format!(
            "dim mismatch: base {} vs query {}",
            base.dim, queries.dim
        ));
    }
    let learn = match &args.learn {
        Some(path) => {
            println!("loading learn {} ...", path.display());
            let learn = read_fvecs(path, None)?;
            if learn.dim != base.dim {
                return Err(format!(
                    "dim mismatch: base {} vs learn {}",
                    base.dim, learn.dim
                ));
            }
            Some(learn)
        }
        None => None,
    };

    let (gt, gt_source) = match &args.gt {
        Some(path) => {
            println!("loading ground truth {} ...", path.display());
            let gt = read_ivecs(path, Some(queries.n))?;
            if gt.n < queries.n {
                return Err(format!(
                    "ground truth has {} rows, need {}",
                    gt.n, queries.n
                ));
            }
            (gt, "provided")
        }
        // The search scenario computes the GT over the vectors actually
        // stored in the index (base + deltas), so defer it.
        None if args.scenario == Scenario::Search => (
            Ivecs {
                k: args.top_k,
                n: 0,
                data: Vec::new(),
            },
            "indexed_files",
        ),
        None => {
            println!(
                "computing brute-force ground truth ({} queries, k={}) ...",
                queries.n, args.top_k
            );
            let t = Instant::now();
            let gt =
                brute_force_gt(&base.data, base.dim, &queries, args.top_k, args.threads);
            println!("brute force done in {:.2}s", t.elapsed().as_secs_f64());
            (gt, "brute_force")
        }
    };

    println!(
        "dataset: {} base x {}d, {} queries, gt k={} ({}), learn={}",
        base.n,
        base.dim,
        queries.n,
        gt.k,
        gt_source,
        learn.as_ref().map(|l| l.n).unwrap_or(0)
    );
    Ok(Dataset {
        base,
        queries,
        gt,
        learn,
        gt_source,
    })
}

// ---------------------------------------------------------------------------
// Brute-force ground truth
// ---------------------------------------------------------------------------

/// Exact L2 top-k for every query, computed in parallel over `threads`.
///
/// `base` is the flat row-major current vector set (`base.len() / dim`
/// vectors); the returned ids are row indices.
fn brute_force_gt(
    base: &[f32],
    dim: usize,
    queries: &Fvecs,
    k: usize,
    threads: usize,
) -> Ivecs {
    let base_n = base.len() / dim;
    let nq = queries.n;
    let k = k.min(base_n).max(1);
    let mut out = vec![0i32; nq * k];
    let nthreads = threads.min(nq).max(1);
    let queries_per_thread = nq.div_ceil(nthreads);

    std::thread::scope(|scope| {
        for (t, out_chunk) in out.chunks_mut(queries_per_thread * k).enumerate() {
            let q0 = t * queries_per_thread;
            let qn = out_chunk.len() / k;
            let query_data = &queries.data;
            scope.spawn(move || {
                let mut dists: Vec<(f32, u32)> = Vec::with_capacity(base_n);
                for qi in 0..qn {
                    let q = &query_data[(q0 + qi) * dim..(q0 + qi + 1) * dim];
                    dists.clear();
                    for vi in 0..base_n {
                        let v = &base[vi * dim..(vi + 1) * dim];
                        let mut d = 0f32;
                        for j in 0..dim {
                            let x = q[j] - v[j];
                            d += x * x;
                        }
                        dists.push((d, vi as u32));
                    }
                    dists.select_nth_unstable_by(k - 1, |a, b| a.0.total_cmp(&b.0));
                    dists[..k].sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
                    for (j, (_, id)) in dists[..k].iter().enumerate() {
                        out_chunk[qi * k + j] = *id as i32;
                    }
                }
            });
        }
    });

    Ivecs {
        k,
        n: nq,
        data: out,
    }
}

// ---------------------------------------------------------------------------
// Recall / search metrics
// ---------------------------------------------------------------------------

fn recall_at_k(predicted: &[u64], truth: &[i32], k: usize) -> f64 {
    let gt: std::collections::HashSet<u64> =
        truth.iter().take(k).map(|&x| x as u64).collect();
    if k == 0 {
        return 0.0;
    }
    let hits = predicted
        .iter()
        .take(k)
        .filter(|id| gt.contains(id))
        .count();
    hits as f64 / k as f64
}

/// Decode the bench's `UInt64` arrow-Row index keys back to plain ids.
fn decode_u64_keys(keys: &[lakesoul_vector::IndexKey]) -> Vec<u64> {
    use arrow::datatypes::DataType;
    use lakesoul_io::index::key::{KeyCodec, KeyLayout};
    if keys.is_empty() {
        return Vec::new();
    }
    let codec = KeyCodec::new(KeyLayout::new(
        vec![PK_COLUMN.to_string()],
        vec![DataType::UInt64],
    ))
    .unwrap();
    let arrays = codec.decode(keys).unwrap();
    let values = arrays[0]
        .as_any()
        .downcast_ref::<arrow::array::UInt64Array>()
        .unwrap();
    (0..values.len()).map(|i| values.value(i)).collect()
}

#[derive(Debug, Clone, Default)]
struct SearchMetrics {
    nprobe: usize,
    recall_at_k: f64,
    qps: f64,
    batch_ms: f64,
    p50_ms: f64,
    p99_ms: f64,
    mean_ms: f64,
}

fn measure_index(
    index: &IvfRabitqIndex,
    queries: &Fvecs,
    gt: &Ivecs,
    top_k: usize,
    nprobe: usize,
    parallelism: usize,
) -> SearchMetrics {
    let params = SearchParams::new(top_k, nprobe).with_parallelism(parallelism);
    let query_refs: Vec<&[f32]> = (0..queries.n).map(|i| queries.query(i)).collect();

    // Multi-threaded throughput (batch_search uses the rayon pool).
    let t = Instant::now();
    let batch = index.batch_search(&query_refs, params);
    let batch_ms = t.elapsed().as_secs_f64() * 1000.0;
    let qps = if batch_ms > 0.0 {
        queries.n as f64 / (batch_ms / 1000.0)
    } else {
        f64::INFINITY
    };

    // Recall over the batch results.
    let mut recall_sum = 0.0;
    let mut n_ok = 0usize;
    for (i, result) in batch.iter().enumerate() {
        if let Ok(results) = result {
            let keys: Vec<_> = results.iter().map(|r| r.id.clone()).collect();
            let predicted: Vec<u64> = decode_u64_keys(&keys);
            recall_sum += recall_at_k(&predicted, gt.row(i), top_k);
            n_ok += 1;
        }
    }
    let recall_at_k = if n_ok > 0 {
        recall_sum / n_ok as f64
    } else {
        0.0
    };

    // Single-threaded latency.
    let mut latencies = Vec::with_capacity(queries.n);
    for q in &query_refs {
        let t = Instant::now();
        let _ = index.search(q, params);
        latencies.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    latencies.sort_by(|a, b| a.total_cmp(b));
    let percentile = |p: f64| -> f64 {
        if latencies.is_empty() {
            return 0.0;
        }
        let idx = ((latencies.len() as f64 - 1.0) * p).round() as usize;
        latencies[idx]
    };
    let mean_ms = latencies.iter().sum::<f64>() / latencies.len().max(1) as f64;

    SearchMetrics {
        nprobe,
        recall_at_k,
        qps,
        batch_ms,
        p50_ms: percentile(0.50),
        p99_ms: percentile(0.99),
        mean_ms,
    }
}

// ---------------------------------------------------------------------------
// Metrics: RSS / disk
// ---------------------------------------------------------------------------

fn status_kb(field: &str) -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status.lines().find_map(|line| {
        let (key, rest) = line.split_once(':')?;
        if key == field {
            rest.trim().trim_end_matches(" kB").trim().parse().ok()
        } else {
            None
        }
    })
}

fn rss_mb() -> f64 {
    status_kb("VmRSS").unwrap_or(0) as f64 / 1024.0
}

fn peak_rss_mb() -> f64 {
    status_kb("VmHWM").unwrap_or(0) as f64 / 1024.0
}

fn dir_size_bytes(path: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            total += dir_size_bytes(&p);
        } else if let Ok(meta) = entry.metadata() {
            total += meta.len();
        }
    }
    total
}

fn index_size_bytes(work_dir: &Path) -> u64 {
    dir_size_bytes(&work_dir.join("_vector_index"))
}

// ---------------------------------------------------------------------------
// LakeSoul (vortex) data files
// ---------------------------------------------------------------------------

fn vector_schema(dim: usize) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(PK_COLUMN, DataType::UInt64, false),
        Field::new(
            VEC_COLUMN,
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                dim as i32,
            ),
            false,
        ),
    ]))
}

fn vector_batch(
    schema: &SchemaRef,
    ids: &[u64],
    vectors: &[f32],
    dim: usize,
) -> Result<RecordBatch, String> {
    debug_assert_eq!(ids.len() * dim, vectors.len());
    let id_array = UInt64Array::from(ids.to_vec());
    let mut builder = FixedSizeListBuilder::new(Float32Builder::new(), dim as i32);
    for vector in vectors.chunks_exact(dim) {
        for value in vector {
            builder.values().append_value(*value);
        }
        builder.append(true);
    }
    let vec_array = builder.finish();
    RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(id_array), Arc::new(vec_array)],
    )
    .map_err(|e| format!("build record batch: {e}"))
}

/// Write `ids`/`vectors` as a LakeSoul table data file in **vortex** format.
///
/// Returns the produced file paths (one per flush).
async fn write_vortex_data(
    work_dir: &Path,
    dim: usize,
    ids: &[u64],
    vectors: &[f32],
) -> Result<Vec<String>, String> {
    let schema = vector_schema(dim);
    let config = LakeSoulIOConfigBuilder::new()
        .with_prefix(work_dir.to_string_lossy().to_string())
        .with_schema(schema.clone())
        .with_physical_format(PhysicalFormat::Vortex)
        .with_hash_bucket_num("1")
        .with_batch_size(WRITE_BATCH_SIZE)
        .build();
    let mut writer = create_writer_with_io_config(config)
        .await
        .map_err(|e| format!("create vortex writer: {e}"))?;

    for chunk_start in (0..ids.len()).step_by(WRITE_BATCH_SIZE) {
        let chunk_end = (chunk_start + WRITE_BATCH_SIZE).min(ids.len());
        let batch = vector_batch(
            &schema,
            &ids[chunk_start..chunk_end],
            &vectors[chunk_start * dim..chunk_end * dim],
            dim,
        )?;
        writer
            .write_record_batch(batch)
            .await
            .map_err(|e| format!("write batch: {e}"))?;
    }
    let outputs = writer
        .flush_and_close()
        .await
        .map_err(|e| format!("flush vortex writer: {e}"))?;
    Ok(outputs.into_iter().map(|o| o.file_path).collect())
}

/// List the LakeSoul data files directly under `work_dir` (vortex from the
/// index-level scenarios, parquet from the SQL scenario), sorted for
/// deterministic shard prefix derivation.
fn find_data_files(work_dir: &Path) -> Vec<String> {
    let mut files: Vec<String> = std::fs::read_dir(work_dir)
        .map(|entries| {
            entries
                .flatten()
                .map(|e| e.path())
                .filter(|p| {
                    p.extension()
                        .map(|e| e == "vortex" || e == "parquet")
                        .unwrap_or(false)
                })
                .map(|p| p.to_string_lossy().to_string())
                .collect()
        })
        .unwrap_or_default();
    files.sort();
    files
}

fn vector_index_config(args: &Args, dim: usize) -> VectorIndexConfig {
    VectorIndexConfig {
        column_name: VEC_COLUMN.to_string(),
        dim,
        nlist: args.nlist,
        sample_per_centroid: 64,

        total_bits: args.total_bits,
        metric: args.metric,
        rotator_type: RotatorType::FhtKacRotator,
        seed: args.seed,
        use_faster_config: true,
        rebuild_mode: "auto".to_string(),
        max_delta_ratio: 1.0,
    }
}

async fn bench_catalog() -> Result<VectorCatalog, String> {
    lakesoul_metadata::MetaDataClient::from_env()
        .await
        .map(|client| client.vector_index_catalog())
        .map_err(|e| format!("metadata client: {e}"))
}

fn catalog_segments(
    segments: &[lakesoul_metadata::index_catalog::VectorSegmentEntry],
) -> Vec<SegmentEntry> {
    segments
        .iter()
        .map(|segment| SegmentEntry {
            cluster_id: segment.cluster_id,
            segment_version: segment.segment_version,
            segment_filename: segment.filename.clone(),
            num_vectors: segment.num_vectors,
            file_size: segment.file_size,
            data_files: segment.data_files.clone(),
            birth_version: segment.birth_version,
        })
        .collect()
}

fn vector_segments(
    segments: &[SegmentEntry],
) -> Vec<lakesoul_metadata::index_catalog::VectorSegmentEntry> {
    segments
        .iter()
        .map(
            |segment| lakesoul_metadata::index_catalog::VectorSegmentEntry {
                cluster_id: segment.cluster_id,
                segment_version: segment.segment_version,
                filename: segment.segment_filename.clone(),
                num_vectors: segment.num_vectors,
                file_size: segment.file_size,
                data_files: Vec::new(),
                birth_version: segment.birth_version,
            },
        )
        .collect()
}

async fn commit_outcome(
    catalog: &VectorCatalog,
    outcome: &lakesoul_io::vector::builder::ShardBuildOutcome,
    mode: CommitMode,
) -> Result<(), String> {
    if outcome.new_segments.is_empty() {
        return Ok(());
    }
    catalog
        .commit(
            &outcome.index_prefix,
            &outcome.header,
            &vector_segments(&outcome.new_segments),
            mode,
        )
        .await
        .map(|_| ())
        .map_err(|e| format!("index commit: {e}"))
}

async fn load_index(
    catalog: &VectorCatalog,
    prefix: &str,
) -> Result<IvfRabitqIndex, String> {
    let view = catalog
        .resolve(prefix)
        .await
        .map_err(|e| format!("resolve index: {e}"))?
        .ok_or_else(|| format!("no index at {prefix}"))?;
    let header = IndexHeader::deserialize(&view.header)
        .map_err(|e| format!("index header: {e}"))?;
    let segments = catalog_segments(&view.segments);
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(LocalFileSystem::new());
    let istore = IndexStore::new(store, prefix.to_string());
    IvfRabitqIndex::load_from_segments(&istore, &header, &segments)
        .await
        .map_err(|e| format!("load index: {e}"))
}

/// Every vector-index shard prefix for `files` (indices are stored per
/// `(partition_desc, hash bucket)`).
fn all_shard_prefixes(files: &[String], column: &str) -> Vec<String> {
    let base = files
        .first()
        .and_then(|u| {
            let u = u
                .trim_start_matches("file://")
                .trim_start_matches("s3://")
                .trim_start_matches("s3a://");
            std::path::Path::new(u.trim_end_matches('/'))
                .parent()?
                .to_str()
                .map(|s| s.to_string())
        })
        .unwrap_or_default();
    lakesoul_io::index::prefix::derive_index_prefixes(
        files,
        &base,
        IndexKind::Vector,
        column,
    )
    .into_iter()
    .map(|(prefix, _)| prefix)
    .collect()
}

/// Aggregate [`RoundStats`] over every shard of the table's index.
async fn collect_all_shard_stats(files: &[String]) -> Result<Value, String> {
    let mut shards = 0usize;
    let mut generation = 0u64;
    let mut base_vectors = 0usize;
    let mut delta_vectors = 0usize;
    let mut max_cluster_delta_ratio = 0.0f32;
    let mut violating_clusters = 0usize;
    let catalog = bench_catalog().await?;
    for prefix in all_shard_prefixes(files, VEC_COLUMN) {
        let stats = collect_round_stats(&catalog, &prefix).await?;
        shards += 1;
        generation = generation.max(stats.generation);
        base_vectors += stats.base_vectors;
        delta_vectors += stats.delta_vectors;
        max_cluster_delta_ratio =
            max_cluster_delta_ratio.max(stats.max_cluster_delta_ratio);
        violating_clusters += stats.violating_clusters;
    }
    Ok(json!({
        "shards": shards,
        "generation": generation,
        "base_vectors": base_vectors,
        "delta_vectors": delta_vectors,
        "max_cluster_delta_ratio": max_cluster_delta_ratio,
        "violating_clusters": violating_clusters,
    }))
}

/// Read every vector stored in the LakeSoul data files under `work_dir`
/// back through the native reader, ordered by id (ids are dense 0..n).
async fn read_indexed_vectors(
    files: &[String],
    work_dir: &Path,
    dim: usize,
) -> Result<Fvecs, String> {
    let urls: Vec<String> = files
        .iter()
        .map(|f| {
            if f.starts_with("file://") {
                f.clone()
            } else {
                format!("file://{f}")
            }
        })
        .collect();
    let config = LakeSoulIOConfigBuilder::new()
        .with_files(urls)
        .with_prefix(work_dir.to_string_lossy().to_string())
        .with_schema(vector_schema(dim))
        .with_primary_keys(vec![PK_COLUMN.to_string()])
        .build();
    let mut reader = lakesoul_io::reader::LakeSoulReader::new(config)
        .map_err(|e| format!("create reader: {e}"))?;
    reader
        .start()
        .await
        .map_err(|e| format!("reader start: {e}"))?;

    let mut rows: Vec<(u64, Vec<f32>)> = Vec::new();
    while let Some(batch) = reader.next_rb().await {
        let batch = batch.map_err(|e| format!("read batch: {e}"))?;
        if batch.num_rows() == 0 {
            continue;
        }
        let id_col = batch
            .column_by_name(PK_COLUMN)
            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| format!("missing u64 column '{PK_COLUMN}'"))?;
        let vec_col = batch
            .column_by_name(VEC_COLUMN)
            .and_then(|c| {
                c.as_any()
                    .downcast_ref::<arrow::array::FixedSizeListArray>()
            })
            .ok_or_else(|| format!("missing FixedSizeList column '{VEC_COLUMN}'"))?;
        for i in 0..batch.num_rows() {
            let values = vec_col.value(i);
            let floats = values
                .as_any()
                .downcast_ref::<arrow::array::Float32Array>()
                .ok_or_else(|| "vector values must be Float32".to_string())?;
            rows.push((id_col.value(i), floats.values().to_vec()));
        }
    }

    let max_id = rows.iter().map(|(id, _)| *id).max().unwrap_or(0) as usize;
    let mut data = vec![0f32; (max_id + 1) * dim];
    let mut seen = vec![false; max_id + 1];
    for (id, vector) in &rows {
        let start = *id as usize * dim;
        data[start..start + dim].copy_from_slice(vector);
        seen[*id as usize] = true;
    }
    if seen.iter().any(|s| !s) {
        return Err(format!(
            "non-contiguous vector ids in {} ({} rows read)",
            work_dir.display(),
            rows.len()
        ));
    }
    Ok(Fvecs {
        dim,
        n: max_id + 1,
        data,
    })
}

// ---------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------

async fn run_build(args: &Args, dataset: &Dataset) -> Result<Value, String> {
    let dim = dataset.dim();
    let work_dir = prepare_work_dir(&args.work_dir)?;

    // Deterministic re-runs: drop any stale index and data files unless the
    // caller explicitly wants to reuse them.
    if !args.reuse {
        let index_dir = work_dir.join("_vector_index");
        if index_dir.exists() {
            std::fs::remove_dir_all(&index_dir).map_err(|e| format!("clean: {e}"))?;
        }
        for file in find_data_files(&work_dir) {
            let _ = std::fs::remove_file(file);
        }
    }

    // 1. Write the base dataset as LakeSoul vortex files.
    let ids: Vec<u64> = (0..dataset.base.n as u64).collect();
    let t = Instant::now();
    let files = write_vortex_data(&work_dir, dim, &ids, &dataset.base.data).await?;
    let data_write_ms = t.elapsed().as_secs_f64() * 1000.0;
    println!(
        "wrote {} vortex file(s) in {:.1}ms: {:?}",
        files.len(),
        data_write_ms,
        files
    );

    // 2. Build the vector index (fresh).
    let rss_before = rss_mb();
    let store = Arc::new(LocalFileSystem::new());
    let builder = VectorShardIndexBuilder::new(
        store,
        vector_index_config(args, dim),
        files.clone(),
        vec![PK_COLUMN.to_string()],
        SecretMap::new(),
        Some(format!("file://{}", work_dir.display())),
    );
    let t = Instant::now();
    let outcome = builder
        .build()
        .await
        .map_err(|e| format!("index build failed: {e:?}"))?;
    let catalog = bench_catalog().await?;
    commit_outcome(&catalog, &outcome, CommitMode::Rebuild).await?;
    let build_ms = t.elapsed().as_secs_f64() * 1000.0;
    let rss_after = rss_mb();

    // 3. Collect index stats.
    let build_prefix = shard_index_prefix(&files, IndexKind::Vector, VEC_COLUMN);
    let view = catalog
        .resolve(&build_prefix)
        .await
        .map_err(|e| format!("resolve index: {e}"))?;
    let clusters = catalog
        .cluster_stats(&build_prefix)
        .await
        .map_err(|e| format!("cluster_stats: {e}"))?
        .unwrap_or_default();
    let max_cluster_ratio = clusters
        .iter()
        .map(|c| c.delta_ratio())
        .fold(0.0f32, f32::max);

    let index_bytes = index_size_bytes(&work_dir);
    let summary = json!({
        "scenario": "build",
        "format": "vortex",
        "dim": dim,
        "n_base": dataset.base.n,
        "n_queries": dataset.queries.n,
        "gt_source": dataset.gt_source,
        "config": {
            "nlist": args.nlist,
            "total_bits": args.total_bits,
            "metric": format!("{:?}", args.metric),
            "threads": args.threads,
        },
        "data_write_ms": data_write_ms,
        "build_ms": build_ms,
        "rss_before_mb": rss_before,
        "rss_after_mb": rss_after,
        "peak_rss_mb": peak_rss_mb(),
        "index_size_bytes": index_bytes,
        "index_stats": view.map(|view| json!({
            "base_segments": view.segments.iter().filter(|s| s.segment_version == 0).count(),
            "delta_segments": view.segments.iter().filter(|s| s.segment_version > 0).count(),
            "base_vectors": clusters.iter().map(|c| c.base_vectors).sum::<usize>(),
            "delta_vectors": clusters.iter().map(|c| c.delta_vectors).sum::<usize>(),
        })),
        "clusters": clusters.len(),
        "max_cluster_delta_ratio": max_cluster_ratio,
        "data_files": files,
    });
    print_summary(&summary);
    Ok(summary)
}

async fn run_search(args: &Args, dataset: &Dataset) -> Result<Value, String> {
    let dim = dataset.dim();
    let work_dir = prepare_work_dir(&args.work_dir)?;

    let files = find_data_files(&work_dir);
    if files.is_empty() {
        return Err(format!(
            "no vortex data files under {} — run --scenario build first",
            work_dir.display()
        ));
    }

    let catalog = bench_catalog().await?;
    let search_prefix = shard_index_prefix(&files, IndexKind::Vector, VEC_COLUMN);
    let has_index = catalog
        .resolve(&search_prefix)
        .await
        .map_err(|e| format!("resolve index: {e}"))?
        .is_some();
    if !has_index {
        if args.reuse {
            return Err(format!(
                "no index under {} (and --reuse was given)",
                work_dir.display()
            ));
        }
        println!("no index found; building fresh ...");
        let outcome = VectorShardIndexBuilder::new(
            Arc::new(LocalFileSystem::new()),
            vector_index_config(args, dim),
            files.clone(),
            vec![PK_COLUMN.to_string()],
            SecretMap::new(),
            Some(format!("file://{}", work_dir.display())),
        )
        .build()
        .await
        .map_err(|e| format!("index build failed: {e:?}"))?;
        commit_outcome(&catalog, &outcome, CommitMode::Rebuild).await?;
    }

    // Load the index and measure load time.
    let t = Instant::now();
    let index = load_index(&catalog, &search_prefix).await?;
    let load_ms = t.elapsed().as_secs_f64() * 1000.0;
    println!(
        "loaded index ({} vectors, {} clusters) in {:.1}ms",
        index.len(),
        index.cluster_count(),
        load_ms
    );

    // Ground truth for the indexed dataset (base + deltas): when no
    // `--gt` is given, read every vector back from the vortex files and
    // brute-force the top-k over them.
    let gt = if dataset.gt.n == dataset.queries.n {
        dataset.gt.clone()
    } else {
        let all = read_indexed_vectors(&files, &work_dir, dim).await?;
        println!(
            "computing brute-force GT over {} indexed vectors ...",
            all.n
        );
        brute_force_gt(&all.data, dim, &dataset.queries, args.top_k, args.threads)
    };

    let mut sweep = Vec::new();
    for &nprobe in &args.nprobe_sweep {
        let m = measure_index(
            &index,
            &dataset.queries,
            &gt,
            args.top_k,
            nprobe,
            args.search_parallelism,
        );
        println!(
            "nprobe={:<4} recall@{}={:.4} qps={:>10.1} p50={:.3}ms p99={:.3}ms",
            m.nprobe, args.top_k, m.recall_at_k, m.qps, m.p50_ms, m.p99_ms
        );
        sweep.push(json!({
            "nprobe": m.nprobe,
            "recall_at_k": m.recall_at_k,
            "qps": m.qps,
            "batch_ms": m.batch_ms,
            "p50_ms": m.p50_ms,
            "p99_ms": m.p99_ms,
            "mean_ms": m.mean_ms,
        }));
    }

    // Optional per-stage counters at the single `--nprobe` value.  The
    // per-operation cost of each stage is in `lakesoul-vector`'s
    // `fastscan_kernel` criterion bench, so counters x kernel cost attribute
    // the search time between accumulation, post-processing and refinement.
    let diagnostics = if args.search_stats {
        let params = SearchParams::new(args.top_k, args.nprobe);
        let mut total = SearchDiagnostics::default();
        let mut total_ms = 0.0f64;
        let mut n_ok = 0usize;
        for qi in 0..dataset.queries.n {
            let query = dataset.queries.query(qi);
            let t = Instant::now();
            let Ok((_results, diag)) = index.search_with_diagnostics(query, params)
            else {
                continue;
            };
            total_ms += t.elapsed().as_secs_f64() * 1000.0;
            n_ok += 1;
            total.clusters_probed += diag.clusters_probed;
            total.batches_scanned += diag.batches_scanned;
            total.vectors_scanned += diag.vectors_scanned;
            total.estimated += diag.estimated;
            total.skipped_by_lower_bound += diag.skipped_by_lower_bound;
            total.extended_evaluations += diag.extended_evaluations;
            total.fastscan_ns += diag.fastscan_ns;
            total.scalar_ns += diag.scalar_ns;
        }
        let n = n_ok.max(1) as f64;
        let value = json!({
            "nprobe": args.nprobe,
            "queries": n_ok,
            "mean_ms": total_ms / n,
            "clusters_probed": total.clusters_probed as f64 / n,
            "batches_scanned": total.batches_scanned as f64 / n,
            "vectors_scanned": total.vectors_scanned as f64 / n,
            "heap_pushes": total.estimated as f64 / n,
            "skipped_by_lower_bound": total.skipped_by_lower_bound as f64 / n,
            "refined": total.extended_evaluations as f64 / n,
            "fastscan_ms": total.fastscan_ns as f64 / n / 1e6,
            "scalar_loop_ms": total.scalar_ns as f64 / n / 1e6,
        });
        println!(
            "stats nprobe={}: mean={:.3}ms fastscan={:.3}ms scalar={:.3}ms vectors={:.0} pruned={:.0} refined={:.0} pushed={:.0} batches={:.0}",
            args.nprobe,
            value["mean_ms"].as_f64().unwrap_or(0.0),
            value["fastscan_ms"].as_f64().unwrap_or(0.0),
            value["scalar_loop_ms"].as_f64().unwrap_or(0.0),
            value["vectors_scanned"].as_f64().unwrap_or(0.0),
            value["skipped_by_lower_bound"].as_f64().unwrap_or(0.0),
            value["refined"].as_f64().unwrap_or(0.0),
            value["heap_pushes"].as_f64().unwrap_or(0.0),
            value["batches_scanned"].as_f64().unwrap_or(0.0),
        );
        Some(value)
    } else {
        None
    };

    let summary = json!({
        "scenario": "search",
        "format": "vortex",
        "dim": dim,
        "n_base": dataset.base.n,
        "n_queries": dataset.queries.n,
        "top_k": args.top_k,
        "gt_source": dataset.gt_source,
        "search_parallelism": args.search_parallelism,
        "load_ms": load_ms,
        "index_size_bytes": index_size_bytes(&work_dir),
        "sweep": sweep,
        "diagnostics": diagnostics,
    });
    print_summary(&summary);
    Ok(summary)
}

/// Planning-only probe for the single-query path.
///
/// The single-query statement pays three per-statement costs that are not the
/// index search itself: parsing and analysing the SQL (which resolves the table
/// through the catalog), the logical optimizer, and the physical planner.  This
/// scenario times those three stages for the index-only vector statement and
/// for a trivial statement on the same table, so a change can be attributed to
/// the stage it actually affects.
async fn run_plan_probe(args: &Args, dataset: &Dataset) -> Result<Value, String> {
    let client = Arc::new(
        lakesoul_datafusion::MetaDataClient::from_env()
            .await
            .map_err(|e| format!("plan-probe requires PostgreSQL metadata: {e}"))?,
    );
    let table_name = args.table.clone();
    let core = core_args();
    let mut session_config = lakesoul_datafusion::create_lakesoul_session_config()
        .map_err(|e| format!("session config: {e}"))?;
    let mut vector_options = LakeSoulVectorSearchConfig::default();
    vector_options.nprobe = args.nprobe;
    vector_options.rerank = args.rerank.clone();
    vector_options.parallelism = args.search_parallelism;
    session_config
        .options_mut()
        .extensions
        .insert(vector_options);
    let ctx = lakesoul_datafusion::create_lakesoul_session_ctx_with_config(
        client.clone(),
        &core,
        session_config,
    )
    .map_err(|e| format!("probe session: {e}"))?;
    let state = ctx.state();
    if std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok() {
        let names = state
            .optimizer()
            .rules
            .iter()
            .map(|rule| rule.name())
            .collect::<Vec<_>>();
        println!("optimizer rules: {names:?}");
    }
    let vector_sql = format!(
        "select id from \"lakesoul\".default.{table_name} \
         {}limit {}",
        metric_order_by(args.metric, &query_literal(dataset, 0)),
        args.top_k
    );
    let trivial_sql = format!(
        "select id from \"lakesoul\".default.{table_name} limit {}",
        args.top_k
    );
    // The same statement with a two-element query vector: planning does not
    // check dimensions, so this isolates how much of the planning cost comes
    // from the per-dimension literal instead of the query shape.
    let short_vector_sql = format!(
        "select id from \"lakesoul\".default.{table_name} \
         {}limit {}",
        metric_order_by(args.metric, "0.1,0.2"),
        args.top_k
    );

    let rounds = args.probe_rounds.max(1);
    for _ in 0..3 {
        let _ = ctx.sql(&vector_sql).await.map_err(|e| format!("{e}"))?;
        let _ = ctx.sql(&trivial_sql).await.map_err(|e| format!("{e}"))?;
        let _ = ctx
            .sql(&short_vector_sql)
            .await
            .map_err(|e| format!("{e}"))?;
    }
    let probe_logs = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
    let mut stages: Vec<(&str, Vec<f64>, Vec<f64>, Vec<f64>, Vec<f64>, Vec<f64>)> = vec![
        (
            "vector_index_only",
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ),
        (
            "vector_two_element",
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ),
        (
            "trivial_limit",
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ),
    ];
    for _ in 0..rounds {
        for (name, sql) in [
            ("vector_index_only", &vector_sql),
            ("vector_two_element", &short_vector_sql),
            ("trivial_limit", &trivial_sql),
        ] {
            let t = Instant::now();
            let _ = datafusion::sql::parser::DFParser::parse_sql(sql)
                .map_err(|e| format!("parse: {e}"))?;
            let parse_ms = t.elapsed().as_secs_f64() * 1000.0;
            let t = Instant::now();
            let dataframe = ctx.sql(sql).await.map_err(|e| format!("{e}"))?;
            let plan_ms = t.elapsed().as_secs_f64() * 1000.0;
            let logical = dataframe.logical_plan().clone();
            let t = Instant::now();
            let optimized = state
                .optimize(&logical)
                .map_err(|e| format!("optimize: {e}"))?;
            let optimize_ms = t.elapsed().as_secs_f64() * 1000.0;
            // Second optimization of the already-optimized plan: separates the
            // per-call setup/checks from the first pass over the raw plan.
            let t = Instant::now();
            let _again = state
                .optimize(&optimized)
                .map_err(|e| format!("optimize: {e}"))?;
            let optimize_again_ms = t.elapsed().as_secs_f64() * 1000.0;
            if name == "vector_index_only" && probe_logs {
                println!("optimized plan:\n{}", optimized.display_indent());
            }
            let t = Instant::now();
            let physical = state
                .create_physical_plan(&optimized)
                .await
                .map_err(|e| format!("physical plan: {e}"))?;
            let physical_ms = t.elapsed().as_secs_f64() * 1000.0;
            let stages_entry = stages
                .iter_mut()
                .find(|(entry, _, _, _, _, _)| *entry == name)
                .expect("stage entry");
            stages_entry.1.push(parse_ms);
            stages_entry.2.push(plan_ms);
            stages_entry.3.push(optimize_ms);
            stages_entry.4.push(optimize_again_ms);
            stages_entry.5.push(physical_ms);
            std::hint::black_box(&physical);
        }
    }

    fn summary(values: &[f64]) -> Value {
        let mut sorted = values.to_vec();
        sorted.sort_by(|left, right| left.total_cmp(right));
        let mean = sorted.iter().sum::<f64>() / sorted.len().max(1) as f64;
        let p50 = sorted[sorted.len() / 2];
        json!({"mean_ms": mean, "p50_ms": p50, "min_ms": sorted.first().copied().unwrap_or(0.0)})
    }
    let mut result = serde_json::Map::new();
    for (name, parse, plan, optimize, optimize_again, physical) in &stages {
        result.insert(
            name.to_string(),
            json!({
                "parse_only": summary(parse),
                "parse_analyze": summary(plan),
                "analyze_only": summary(
                    &plan.iter()
                        .zip(parse.iter())
                        .map(|(a, b)| a - b)
                        .collect::<Vec<_>>()
                ),
                "logical_optimizer": summary(optimize),
                "logical_optimizer_again": summary(optimize_again),
                "physical_planner": summary(physical),
                "total_ms": summary(
                    &plan.iter()
                        .zip(optimize.iter())
                        .zip(physical.iter())
                        .map(|((a, b), c)| a + b + c)
                        .collect::<Vec<_>>()
                ),
            }),
        );
    }
    let out = json!({
        "scenario": "plan-probe",
        "table": table_name,
        "rounds": rounds,
        "top_k": args.top_k,
        "nprobe": args.nprobe,
        "stages": result,
    });
    print_summary(&out);
    Ok(out)
}

/// Hand-written Rust reference for the snapshot batch path.
///
/// Loads every vector shard of the table's data directory straight from the
/// catalog and runs the same pipeline the batch entry uses — one thread per
/// shard calling `IvfRabitqIndex::batch_search` (rayon over the queries
/// inside), then a per-query merge across the shards — without DataFusion, the
/// native reader or the SQL planner.  The reported QPS is the ceiling the SQL
/// batch entry is compared against.
async fn run_rust_shard_batch(args: &Args, dataset: &Dataset) -> Result<Value, String> {
    use lakesoul_io::index::key::{KeyCodec, KeyLayout};

    let work_dir = prepare_work_dir(&args.work_dir)?;
    let files = find_data_files(&work_dir);
    if files.is_empty() {
        return Err(format!(
            "no vortex data files under {} — run the sql scenario first",
            work_dir.display()
        ));
    }
    let catalog = bench_catalog().await?;
    let prefixes = all_shard_prefixes(&files, VEC_COLUMN);
    if prefixes.is_empty() {
        return Err("no vector index shards for the data files".to_string());
    }
    let t_load = Instant::now();
    let mut indexes = Vec::with_capacity(prefixes.len());
    for prefix in &prefixes {
        indexes.push(load_index(&catalog, prefix).await?);
    }
    let load_ms = t_load.elapsed().as_secs_f64() * 1000.0;
    // The table's primary key is an Int64 column; decode it the way the scan
    // does, one bulk call per shard.
    let codec = KeyCodec::new(KeyLayout::new(
        vec![PK_COLUMN.to_string()],
        vec![DataType::Int64],
    ))
    .map_err(|e| format!("key codec: {e}"))?;

    let nq = dataset.queries.n;
    let top_k = args.top_k;
    let params =
        SearchParams::new(top_k, args.nprobe).with_parallelism(args.search_parallelism);
    let query_refs: Vec<&[f32]> = (0..nq).map(|i| dataset.queries.query(i)).collect();

    // Batched throughput: one thread per shard, rayon over the queries inside —
    // exactly the structure of the snapshot batch entry.
    let t = Instant::now();
    let mut per_shard = Vec::with_capacity(indexes.len());
    std::thread::scope(|scope| {
        let handles: Vec<_> = indexes
            .iter()
            .map(|index| {
                let query_refs = &query_refs;
                scope.spawn(move || index.batch_search(query_refs, params))
            })
            .collect();
        for handle in handles {
            per_shard.push(handle.join().expect("rust shard batch thread"));
        }
    });
    let batch_ms = t.elapsed().as_secs_f64() * 1000.0;

    // Decode the ids of every shard in one call, then merge per query.
    let merge_start = Instant::now();
    let mut ids_per_shard: Vec<Vec<Vec<i64>>> = Vec::with_capacity(per_shard.len());
    for results in &per_shard {
        let keys: Vec<lakesoul_vector::IndexKey> = results
            .iter()
            .flat_map(|per_query| match per_query {
                Ok(hits) => hits.iter().map(|hit| hit.id.clone()).collect::<Vec<_>>(),
                Err(_) => Vec::new(),
            })
            .collect();
        let decoded = codec
            .decode(&keys)
            .map_err(|e| format!("key decode: {e}"))?;
        let values = decoded[0]
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .ok_or("key decode did not produce an Int64Array")?;
        let mut ids = values.iter().map(|value| value.unwrap_or_default());
        let mut per_query = Vec::with_capacity(results.len());
        for result in results {
            let count = result.as_ref().map(|hits| hits.len()).unwrap_or(0);
            per_query.push(ids.by_ref().take(count).collect::<Vec<i64>>());
        }
        ids_per_shard.push(per_query);
    }
    let gt = if dataset.gt.n == nq {
        Some(dataset.gt.clone())
    } else {
        None
    };
    let mut recall_sum = 0.0f64;
    let mut counted = 0usize;
    for query_index in 0..nq {
        let mut ranked: Vec<(f32, i64)> = Vec::with_capacity(indexes.len() * top_k);
        for (shard_index, results) in per_shard.iter().enumerate() {
            let Ok(hits) = &results[query_index] else {
                continue;
            };
            let ids = &ids_per_shard[shard_index][query_index];
            ranked.extend(hits.iter().zip(ids).map(|(hit, id)| (hit.score, *id)));
        }
        ranked.sort_by(|left, right| {
            left.0
                .total_cmp(&right.0)
                .then_with(|| left.1.cmp(&right.1))
        });
        ranked.truncate(top_k);
        if let Some(gt) = &gt {
            let predicted: Vec<u64> = ranked.iter().map(|(_, id)| *id as u64).collect();
            recall_sum += recall_at_k(&predicted, gt.row(query_index), top_k);
            counted += 1;
        }
    }
    let merge_ms = merge_start.elapsed().as_secs_f64() * 1000.0;
    let recall_at_k = if counted > 0 {
        recall_sum / counted as f64
    } else {
        f64::NAN
    };
    let pipeline_ms = load_ms + batch_ms + merge_ms;

    // Single-threaded latency of one query across every shard.
    let mut latencies = Vec::with_capacity(nq);
    for query in &query_refs {
        let t = Instant::now();
        for index in &indexes {
            let _ = index.search(query, params);
        }
        latencies.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    latencies.sort_by(|a, b| a.total_cmp(b));
    let percentile = |p: f64| -> f64 {
        if latencies.is_empty() {
            return 0.0;
        }
        latencies[((latencies.len() as f64 - 1.0) * p).round() as usize]
    };
    let mean_ms = latencies.iter().sum::<f64>() / latencies.len().max(1) as f64;

    let summary = json!({
        "scenario": "rust-shard-batch",
        "shards": prefixes.len(),
        "shard_sizes": indexes.iter().map(|index| index.len()).collect::<Vec<_>>(),
        "dim": dataset.dim(),
        "n_queries": nq,
        "top_k": top_k,
        "nprobe": args.nprobe,
        "search_parallelism": args.search_parallelism,
        "load_ms": load_ms,
        "batch_ms": batch_ms,
        "qps": nq as f64 / (batch_ms / 1000.0),
        "merge_ms": merge_ms,
        "pipeline_ms": pipeline_ms,
        "pipeline_qps": nq as f64 / (pipeline_ms / 1000.0),
        "single_thread_p50_ms": percentile(0.50),
        "single_thread_p99_ms": percentile(0.99),
        "single_thread_mean_ms": mean_ms,
        "recall_at_k": recall_at_k,
        "peak_rss_mb": peak_rss_mb(),
    });
    print_summary(&summary);
    Ok(summary)
}

// ---------------------------------------------------------------------------
// Stream / trigger helpers
// ---------------------------------------------------------------------------

fn metric_str(metric: Metric) -> &'static str {
    match metric {
        Metric::L2 => "L2",
        Metric::InnerProduct => "IP",
    }
}

fn policy_name(policy: Policy) -> &'static str {
    match policy {
        Policy::None => "none",
        Policy::Auto => "auto",
        Policy::Periodic => "periodic",
        Policy::Always => "always",
    }
}

fn drift_name(drift: Drift) -> &'static str {
    match drift {
        Drift::Uniform => "uniform",
        Drift::Skew => "skew",
        Drift::Shift => "shift",
    }
}

/// The table-property entry consumed by the real `auto_build_vector_index`
/// policy path.
fn table_config(
    args: &Args,
    dim: usize,
    rebuild_mode: &str,
    max_delta_ratio: f32,
) -> VectorIndexTableConfig {
    VectorIndexTableConfig {
        column: VEC_COLUMN.to_string(),
        name: None,
        params: VectorIndexParams {
            dim,
            nlist: args.nlist,
            sample_per_centroid: 64,

            total_bits: args.total_bits,
            metric: metric_str(args.metric).to_string(),
            rotator_type: "FhtKac".to_string(),
            seed: args.seed,
            use_faster_config: true,
        },
        management: IndexManagementConfig {
            rebuild_mode: rebuild_mode.to_string(),
            max_delta_ratio,
            shard_max_delta_ratio: 0.1,
            gc_enabled: true,
            gc_grace_seconds: 3600,
            gc_keep_generations: 1,
        },
    }
}

/// Per-round index state collected from the manifest.
#[derive(Debug, Clone)]
struct RoundStats {
    generation: u64,
    clusters: usize,
    base_vectors: usize,
    delta_vectors: usize,
    delta_segments: usize,
    shard_delta_ratio: f32,
    max_cluster_delta_ratio: f32,
    violating_clusters: usize,
}

impl RoundStats {
    fn to_json(&self) -> Value {
        json!({
            "generation": self.generation,
            "clusters": self.clusters,
            "base_vectors": self.base_vectors,
            "delta_vectors": self.delta_vectors,
            "delta_segments": self.delta_segments,
            "shard_delta_ratio": self.shard_delta_ratio,
            "max_cluster_delta_ratio": self.max_cluster_delta_ratio,
            "violating_clusters": self.violating_clusters,
        })
    }
}

async fn collect_round_stats(
    catalog: &VectorCatalog,
    prefix: &str,
) -> Result<RoundStats, String> {
    let clusters = catalog
        .cluster_stats(prefix)
        .await
        .map_err(|e| format!("cluster_stats: {e}"))?
        .unwrap_or_default();
    let base_vectors = clusters.iter().map(|c| c.base_vectors).sum();
    let delta_vectors = clusters.iter().map(|c| c.delta_vectors).sum();
    let max_cluster_delta_ratio = clusters
        .iter()
        .map(|c| c.delta_ratio())
        .fold(0.0f32, f32::max);
    let violating_clusters = clusters.iter().filter(|c| c.delta_ratio() > 1.0).count();
    let view = catalog
        .resolve(prefix)
        .await
        .map_err(|e| format!("resolve index: {e}"))?;
    let generation = view.as_ref().map(|v| v.generation).unwrap_or(0);
    let delta_segments = view
        .as_ref()
        .map(|v| {
            v.segments
                .iter()
                .filter(|segment| segment.segment_version > 0)
                .count()
        })
        .unwrap_or(0);
    let shard_delta_ratio = if base_vectors == 0 {
        if delta_vectors == 0 {
            0.0
        } else {
            f32::INFINITY
        }
    } else {
        delta_vectors as f32 / base_vectors as f32
    };
    Ok(RoundStats {
        generation,
        clusters: clusters.len(),
        base_vectors,
        delta_vectors,
        delta_segments,
        shard_delta_ratio,
        max_cluster_delta_ratio,
        violating_clusters,
    })
}

/// Update sampler holding the pool plus the pre-computed skew candidates and
/// the fixed shift offset.
struct UpdateSampler {
    pool: Arc<Vec<f32>>,
    pool_n: usize,
    dim: usize,
    skew_rows: Vec<u32>,
    shift_offset: Vec<f32>,
    rng: StdRng,
}

impl UpdateSampler {
    /// Build a sampler over `pool` with a shared skew region and shift
    /// direction, so update and query samplers target the same distribution.
    fn new(
        dataset: &Dataset,
        pool: Arc<Vec<f32>>,
        pool_n: usize,
        rng_seed: u64,
        skew_rows: Vec<u32>,
        shift_offset: Vec<f32>,
    ) -> Self {
        Self {
            pool,
            pool_n,
            dim: dataset.dim(),
            skew_rows,
            shift_offset,
            rng: StdRng::seed_from_u64(rng_seed),
        }
    }

    /// Sample `count` vectors according to the configured drift.
    fn sample(&mut self, count: usize) -> Vec<f32> {
        use rand::Rng;
        let dim = self.dim;
        let mut out = Vec::with_capacity(count * dim);
        for _ in 0..count {
            let row = if self.skew_rows.is_empty() {
                self.rng.random_range(0..self.pool_n)
            } else {
                let idx = self.rng.random_range(0..self.skew_rows.len());
                self.skew_rows[idx] as usize
            };
            let src = &self.pool[row * dim..(row + 1) * dim];
            if self.shift_offset.is_empty() {
                out.extend_from_slice(src);
            } else {
                out.extend(src.iter().zip(&self.shift_offset).map(|(a, b)| a + b));
            }
        }
        out
    }
}

/// Build the update and query samplers over the shared drift definition
/// (same skew region / shift direction, different random streams).
fn make_samplers(args: &Args, dataset: &Dataset) -> (UpdateSampler, UpdateSampler) {
    let dim = dataset.dim();
    let (pool, pool_n) = match &dataset.learn {
        Some(learn) => (learn.data.clone(), learn.n),
        None => (dataset.base.data.clone(), dataset.base.n),
    };
    let pool = Arc::new(pool);
    let skew_rows = if args.drift == Drift::Skew {
        make_skew_rows(
            &pool,
            pool_n,
            dim,
            &mut StdRng::seed_from_u64(args.seed ^ 0xA1),
        )
    } else {
        Vec::new()
    };
    let shift_offset = if args.drift == Drift::Shift {
        make_shift_offset(
            &pool,
            pool_n,
            dim,
            args.drift_strength,
            &mut StdRng::seed_from_u64(args.seed ^ 0xB2),
        )
    } else {
        Vec::new()
    };
    (
        UpdateSampler::new(
            dataset,
            pool.clone(),
            pool_n,
            args.seed ^ 0x9e37_79b9_7f4a_7c15,
            skew_rows.clone(),
            shift_offset.clone(),
        ),
        UpdateSampler::new(
            dataset,
            pool,
            pool_n,
            args.seed ^ 0xdead_beef,
            skew_rows,
            shift_offset,
        ),
    )
}

/// Candidate rows for skewed growth: the closest `pool_n / 20` vectors to a
/// random anchor, i.e. a small concentrated region of the space.
fn make_skew_rows(pool: &[f32], pool_n: usize, dim: usize, rng: &mut StdRng) -> Vec<u32> {
    use rand::Rng;
    let anchor = rng.random_range(0..pool_n);
    let anchor_vec = &pool[anchor * dim..(anchor + 1) * dim];
    let mut dists: Vec<(f32, u32)> = (0..pool_n)
        .map(|i| {
            let v = &pool[i * dim..(i + 1) * dim];
            let d: f32 = v
                .iter()
                .zip(anchor_vec)
                .map(|(a, b)| {
                    let x = a - b;
                    x * x
                })
                .sum();
            (d, i as u32)
        })
        .collect();
    let keep = (pool_n / 20).max(1);
    dists.select_nth_unstable_by(keep - 1, |a, b| a.0.total_cmp(&b.0));
    dists.truncate(keep);
    dists.iter().map(|(_, i)| *i).collect()
}

/// Fixed translation for shift drift: a random unit direction scaled by
/// `strength * mean_vector_norm`.
fn make_shift_offset(
    pool: &[f32],
    pool_n: usize,
    dim: usize,
    strength: f32,
    rng: &mut StdRng,
) -> Vec<f32> {
    use rand::Rng;
    let mut dir: Vec<f32> = (0..dim).map(|_| rng.random::<f32>() * 2.0 - 1.0).collect();
    let norm = dir.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-9);
    for x in &mut dir {
        *x /= norm;
    }
    let sample = pool_n.clamp(1, 1024);
    let mean_norm = (0..sample)
        .map(|i| {
            let v = &pool[i * dim..(i + 1) * dim];
            v.iter().map(|x| x * x).sum::<f32>().sqrt()
        })
        .sum::<f32>()
        / sample as f32;
    let scale = strength * mean_norm;
    dir.iter().map(|x| x * scale).collect()
}

/// Create `work_dir` and return its absolute path (the local object store
/// resolves prefixes against the filesystem root, so relative paths must be
/// canonicalized before use).
fn prepare_work_dir(work_dir: &Path) -> Result<PathBuf, String> {
    std::fs::create_dir_all(work_dir)
        .map_err(|e| format!("mkdir {}: {e}", work_dir.display()))?;
    std::fs::canonicalize(work_dir)
        .map_err(|e| format!("canonicalize {}: {e}", work_dir.display()))
}

/// Remove any stale index and vortex data files from `work_dir`.
fn clean_work_dir(work_dir: &Path) -> Result<(), String> {
    let index_dir = work_dir.join("_vector_index");
    if index_dir.exists() {
        std::fs::remove_dir_all(&index_dir).map_err(|e| format!("clean: {e}"))?;
    }
    for file in find_data_files(work_dir) {
        let _ = std::fs::remove_file(file);
    }
    Ok(())
}

/// Recall recorded at `round`, or the most recent checkpoint before it.
fn recall_at_round(
    series: &[(usize, f32, f32, Option<f64>)],
    round: Option<usize>,
) -> Value {
    let Some(round) = round else {
        return Value::Null;
    };
    series
        .iter()
        .take_while(|(r, _, _, _)| *r <= round)
        .filter_map(|(_, _, _, recall)| *recall)
        .last()
        .map(|r| json!(r))
        .unwrap_or(Value::Null)
}

async fn run_stream_inner(
    args: &Args,
    dataset: &Dataset,
    trigger_only: bool,
) -> Result<Value, String> {
    let dim = dataset.dim();
    if args.reuse {
        return Err("--reuse is not supported for stream/trigger".to_string());
    }
    let work_dir = prepare_work_dir(&args.work_dir)?;
    clean_work_dir(&work_dir)?;

    // 1. Base data + fresh index through the real auto policy path.
    let ids: Vec<u64> = (0..dataset.base.n as u64).collect();
    let t = Instant::now();
    let mut all_files =
        write_vortex_data(&work_dir, dim, &ids, &dataset.base.data).await?;
    let base_write_ms = t.elapsed().as_secs_f64() * 1000.0;

    let mut base_files: HashMap<String, (Vec<String>, u64)> = HashMap::new();
    base_files.insert("-5".to_string(), (all_files.clone(), dataset.base.n as u64));
    let t = Instant::now();
    auto_build_vector_index(
        &[table_config(args, dim, "auto", args.max_delta_ratio)],
        &[PK_COLUMN.to_string()],
        &HashMap::new(),
        &base_files,
        Some(all_files.as_slice()),
        &bench_catalog().await?,
    )
    .await
    .map_err(|e| format!("base index build failed: {e}"))?;
    let base_build_ms = t.elapsed().as_secs_f64() * 1000.0;

    // 2. Update/query samplers over the shared drift definition.
    let (mut sampler, mut query_sampler) = make_samplers(args, dataset);

    let catalog = bench_catalog().await?;
    let stream_prefix = shard_index_prefix(&all_files, IndexKind::Vector, VEC_COLUMN);
    let mut vectors = dataset.base.data.clone();
    let mut next_id = dataset.base.n as u64;

    let mut rounds_json: Vec<Value> = Vec::new();
    // (round, max cluster ratio, shard ratio, recall at that round)
    let mut series: Vec<(usize, f32, f32, Option<f64>)> = Vec::new();
    let mut rebuilds = 0usize;
    let mut total_data_ms = 0.0f64;
    let mut total_index_ms = 0.0f64;
    let mut min_recall = f64::INFINITY;
    let mut last_recall: Option<f64> = None;

    for round in 1..=args.rounds {
        // 2a. Write this round's update vectors as a new vortex file.
        let updates = sampler.sample(args.per_round);
        let update_ids: Vec<u64> = (next_id..next_id + args.per_round as u64).collect();
        next_id += args.per_round as u64;
        let t = Instant::now();
        let new_files = write_vortex_data(&work_dir, dim, &update_ids, &updates).await?;
        let data_write_ms = t.elapsed().as_secs_f64() * 1000.0;
        all_files.extend(new_files.iter().cloned());
        vectors.extend_from_slice(&updates);

        // 2b. Map the policy onto the real auto-build configuration and call
        //     `auto_build_vector_index` (the production decision path).
        let (rebuild_mode, ratio) = if trigger_only {
            ("none", args.max_delta_ratio)
        } else {
            match args.policy {
                Policy::None => ("none", args.max_delta_ratio),
                Policy::Auto => ("auto", args.max_delta_ratio),
                Policy::Always => ("auto", FORCE_REBUILD_RATIO),
                Policy::Periodic => {
                    if round % args.period == 0 {
                        ("auto", FORCE_REBUILD_RATIO)
                    } else {
                        ("none", args.max_delta_ratio)
                    }
                }
            }
        };
        let gen_before = collect_round_stats(&catalog, &stream_prefix)
            .await?
            .generation;
        let mut round_files: HashMap<String, (Vec<String>, u64)> = HashMap::new();
        round_files.insert("-5".to_string(), (new_files, args.per_round as u64));
        let t = Instant::now();
        auto_build_vector_index(
            &[table_config(args, dim, rebuild_mode, ratio)],
            &[PK_COLUMN.to_string()],
            &HashMap::new(),
            &round_files,
            Some(all_files.as_slice()),
            &catalog,
        )
        .await
        .map_err(|e| format!("round {round} index update failed: {e}"))?;
        let index_update_ms = t.elapsed().as_secs_f64() * 1000.0;
        total_data_ms += data_write_ms;
        total_index_ms += index_update_ms;

        let stats = collect_round_stats(&catalog, &stream_prefix).await?;
        let rebuilt = stats.generation > gen_before;
        if rebuilt {
            rebuilds += 1;
        }

        // 2c. Recall/QPS checkpoint (brute-force GT over the current data).
        let mut search = Value::Null;
        let mut recall_here: Option<f64> = None;
        if round % args.checkpoint_every == 0 || round == args.rounds {
            // By default the checkpoint queries follow the drift (new data is
            // what gets queried); `--static-queries` keeps the dataset queries.
            let queries = if args.query_drift {
                Fvecs {
                    dim,
                    n: dataset.queries.n,
                    data: query_sampler.sample(dataset.queries.n),
                }
            } else {
                dataset.queries.clone()
            };
            let gt = brute_force_gt(&vectors, dim, &queries, args.top_k, args.threads);
            let t = Instant::now();
            let index = load_index(&catalog, &stream_prefix).await?;
            let load_ms = t.elapsed().as_secs_f64() * 1000.0;
            let m = measure_index(
                &index,
                &queries,
                &gt,
                args.top_k,
                args.nprobe,
                args.search_parallelism,
            );
            min_recall = min_recall.min(m.recall_at_k);
            last_recall = Some(m.recall_at_k);
            recall_here = Some(m.recall_at_k);
            search = json!({
                "recall_at_k": m.recall_at_k,
                "qps": m.qps,
                "p50_ms": m.p50_ms,
                "p99_ms": m.p99_ms,
                "load_ms": load_ms,
            });
        }
        series.push((
            round,
            stats.max_cluster_delta_ratio,
            stats.shard_delta_ratio,
            recall_here,
        ));

        println!(
            "round {round:>2}: n_total={:<8} gen={} rebuilt={:<5} \
             idx={:>8.1}ms data={:>7.1}ms cluster_ratio={:.3} shard_ratio={:.3}{}",
            vectors.len() / dim,
            stats.generation,
            rebuilt,
            index_update_ms,
            data_write_ms,
            stats.max_cluster_delta_ratio,
            stats.shard_delta_ratio,
            recall_here
                .map(|r| format!(" recall@{}={r:.4}", args.top_k))
                .unwrap_or_default(),
        );

        rounds_json.push(json!({
            "round": round,
            "n_total": vectors.len() / dim,
            "data_write_ms": data_write_ms,
            "index_update_ms": index_update_ms,
            "rebuilt": rebuilt,
            "stats": stats.to_json(),
            "search": search,
        }));
    }

    let total_vectors = (dataset.base.n + args.rounds * args.per_round) as f64;
    let amortized_vps = total_vectors / ((total_data_ms + total_index_ms) / 1000.0);
    let mut summary = json!({
        "scenario": if trigger_only { "trigger" } else { "stream" },
        "policy": if trigger_only { "none" } else { policy_name(args.policy) },
        "drift": drift_name(args.drift),
        "max_delta_ratio": args.max_delta_ratio,
        "period": args.period,
        "rounds": args.rounds,
        "per_round": args.per_round,
        "dim": dim,
        "n_base": dataset.base.n,
        "n_queries": dataset.queries.n,
        "top_k": args.top_k,
        "nprobe": args.nprobe,
        "base_write_ms": base_write_ms,
        "base_build_ms": base_build_ms,
        "rounds_data": rounds_json,
        "summary": {
            "rebuilds": rebuilds,
            "total_data_write_ms": total_data_ms,
            "total_index_update_ms": total_index_ms,
            "amortized_vectors_per_sec": amortized_vps,
            "min_recall": if min_recall.is_finite() { json!(min_recall) } else { Value::Null },
            "final_recall": last_recall,
            "final_index_size_bytes": index_size_bytes(&work_dir),
            "peak_rss_mb": peak_rss_mb(),
        },
    });

    if trigger_only {
        // Compare when the per-cluster rule and the old shard-level rule
        // would first fire, and the recall at each trigger point.
        let mut analysis = Vec::new();
        for threshold in [0.25f32, 0.5, 1.0, 2.0] {
            let cluster_first = series
                .iter()
                .find(|(_, cluster, _, _)| *cluster > threshold)
                .map(|(round, _, _, _)| *round);
            let shard_first = series
                .iter()
                .find(|(_, _, shard, _)| *shard > threshold)
                .map(|(round, _, _, _)| *round);
            analysis.push(json!({
                "threshold": threshold,
                "cluster_first_round": cluster_first,
                "cluster_recall_at_trigger": recall_at_round(&series, cluster_first),
                "shard_first_round": shard_first,
                "shard_recall_at_trigger": recall_at_round(&series, shard_first),
            }));
        }
        summary["trigger_analysis"] = json!(analysis);
    }

    print_summary(&summary);
    Ok(summary)
}

async fn run_stream(args: &Args, dataset: &Dataset) -> Result<Value, String> {
    run_stream_inner(args, dataset, false).await
}

// ---------------------------------------------------------------------------
// SQL scenario (end-to-end DataFusion: write + index-backed search)
// ---------------------------------------------------------------------------

fn core_args() -> CoreArgs {
    // Object-storage runs (`--table-root s3://...`) configure the endpoint and
    // credentials through the `AWS_*` variables, matching `CoreArgs::from_env`.
    CoreArgs {
        // `LAKESOUL_WAREHOUSE=s3://<bucket>/` registers the object store on
        // the session runtime; DataFusion requires a registration before any
        // `s3://` path can be read or written.
        warehouse_prefix: std::env::var("LAKESOUL_WAREHOUSE").ok(),
        endpoint: std::env::var("AWS_ENDPOINT").ok(),
        s3_bucket: std::env::var("AWS_BUCKET").ok(),
        s3_access_key: std::env::var("AWS_ACCESS_KEY_ID").ok(),
        s3_secret_key: std::env::var("AWS_SECRET_ACCESS_KEY").ok(),
        s3_virtual_host_style: std::env::var("AWS_S3_VIRTUAL_HOST_STYLE")
            .ok()
            .and_then(|value| value.parse::<bool>().ok())
            .unwrap_or(false),
        worker_threads: 2,
    }
}

/// Record batch matching the SQL table schema (`id BIGINT`, `vec List<T>`).
///
/// `vectors` is always the original `f32` source data; `vector_type` selects
/// the stored element type (`f32` verbatim, `f16` rounded on insert), so both
/// runs of the benchmark write exactly the same source vectors.
fn sql_vector_batch(
    ids: &[i64],
    vectors: &[f32],
    dim: usize,
    vector_type: VectorType,
) -> Result<RecordBatch, String> {
    let id_array = Int64Array::from(ids.to_vec());
    let element = vector_type.element_type();
    let list: ArrayRef = match vector_type {
        VectorType::F32 => {
            let mut builder = ListBuilder::new(Float32Builder::new());
            for vector in vectors.chunks_exact(dim) {
                for value in vector {
                    builder.values().append_value(*value);
                }
                builder.append(true);
            }
            Arc::new(builder.finish())
        }
        VectorType::F16 => {
            let mut builder = ListBuilder::new(Float16Builder::new());
            for vector in vectors.chunks_exact(dim) {
                for value in vector {
                    builder.values().append_value(half::f16::from_f32(*value));
                }
                builder.append(true);
            }
            Arc::new(builder.finish())
        }
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new(PK_COLUMN, DataType::Int64, false),
        Field::new(
            VEC_COLUMN,
            DataType::List(Arc::new(Field::new("item", element, true))),
            false,
        ),
    ]));
    RecordBatch::try_new(schema, vec![Arc::new(id_array), list])
        .map_err(|e| format!("build sql batch: {e}"))
}

/// Create the SQL scenario's LakeSoul table through the metadata client.
///
/// SQL DDL cannot express `Float16` (DataFusion's parser has no such type
/// name), so the benchmark creates the table from an explicit Arrow schema
/// plus the `vector_index_columns` / `hashBucketNum` / `file_format`
/// properties — the same metadata the equivalent `CREATE EXTERNAL TABLE`
/// produces.  Both vector types take this path so the comparison is paired.
async fn create_sql_table(
    client: &lakesoul_datafusion::MetaDataClientRef,
    table_name: &str,
    table_root: &str,
    vector_type: VectorType,
    hash_buckets: usize,
    file_format: &str,
    vector_index_columns: Option<String>,
) -> Result<(), String> {
    use lakesoul_common::ser::arrow_java::schema_to_metadata_parts;
    use lakesoul_datafusion::catalog::LakeSoulTableProperty;
    use lakesoul_metadata::utils::qualify_path;
    use lakesoul_metadata_proto::entity::TableInfo;

    let schema = Arc::new(Schema::new(vec![
        Field::new(PK_COLUMN, DataType::Int64, false),
        Field::new(
            VEC_COLUMN,
            DataType::List(Arc::new(Field::new(
                "item",
                vector_type.element_type(),
                true,
            ))),
            false,
        ),
    ]));
    let (table_schema, table_schema_arrow_ipc, table_schema_arrow_ipc_json_hash) =
        schema_to_metadata_parts(schema.as_ref());
    let table_path =
        qualify_path(table_root).map_err(|e| format!("qualify table path: {e}"))?;
    let properties = serde_json::to_string(&LakeSoulTableProperty {
        hash_bucket_num: Some(hash_buckets.to_string()),
        vector_index_columns,
        file_format: Some(file_format.to_string()),
        ..Default::default()
    })
    .map_err(|e| format!("serialize table properties: {e}"))?;
    client
        .create_table(TableInfo {
            table_id: format!("table_{}", uuid::Uuid::new_v4()),
            table_name: table_name.to_string(),
            table_path,
            table_schema,
            table_schema_arrow_ipc,
            table_schema_arrow_ipc_json_hash,
            table_namespace: "default".to_string(),
            properties,
            partitions: format!(";{}", PK_COLUMN),
            domain: "public".to_string(),
            creator: String::new(),
            pg_schema: "public".to_string(),
        })
        .await
        .map_err(|e| format!("create table: {e}"))
}

/// `ORDER BY <distance expression>` for the benchmark's metric.
///
/// The expression has to match the index metric: a table indexed with IP only
/// pushes down an `inner_product(..) DESC` sort, and an L2 `array_distance`
/// over an IP index falls back to a full scan (which would make EXPLAIN
/// ANALYZE read the whole vector column and dominate the run).
fn metric_order_by(metric: Metric, query_literal: &str) -> String {
    match metric {
        Metric::L2 => format!("order by array_distance(vec, ARRAY[{query_literal}]) "),
        Metric::InnerProduct => {
            format!("order by inner_product(vec, ARRAY[{query_literal}]) desc ")
        }
    }
}

fn query_literal(dataset: &Dataset, i: usize) -> String {
    dataset
        .queries
        .query(i)
        .iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

async fn explain_text(
    ctx: &datafusion::prelude::SessionContext,
    sql: &str,
) -> Result<String, String> {
    let batches = ctx
        .sql(sql)
        .await
        .map_err(|e| format!("explain: {e}"))?
        .collect()
        .await
        .map_err(|e| format!("explain: {e}"))?;
    datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .map(|t| t.to_string())
        .map_err(|e| format!("format explain: {e}"))
}

/// End-to-end DataFusion SQL benchmark: create a LakeSoul table with the
/// vector index property, write vectors through `INSERT ... SELECT`, then
/// query with `ORDER BY array_distance(...) LIMIT k`.  The query is served by
/// the index (candidate ids) plus an exact re-rank over the candidate rows in
/// DataFusion; this scenario therefore measures the full write + search path.
///
/// The table is created through the metadata client from an explicit Arrow
/// schema, so `--vector-type f16` can store `List<Float16>` (SQL DDL cannot
/// spell half precision).  The ground truth is always computed from the
/// original in-memory `f32` vectors.
///
/// Requires a running PostgreSQL metadata service (same default as the
/// integration tests).
async fn run_sql(args: &Args, dataset: &Dataset) -> Result<Value, String> {
    let dim = dataset.dim();
    let work_dir = prepare_work_dir(&args.work_dir)?;
    let reuse = args.reuse;
    // `--reuse` searches a table that a previous `--build-only` run created.
    if !reuse {
        clean_work_dir(&work_dir)?;
    }
    let table_name = args.table.clone();
    // The table (data + index) lives in `--table-root` when given — e.g. an
    // `s3://bucket/prefix` URL — and falls back to the local work directory.
    let table_root = args
        .table_root
        .clone()
        .unwrap_or_else(|| work_dir.to_string_lossy().to_string());

    let client = Arc::new(
        lakesoul_datafusion::MetaDataClient::from_env()
            .await
            .map_err(|e| format!("sql scenario requires PostgreSQL metadata: {e}"))?,
    );
    if reuse {
        if args.rounds > 0 {
            return Err("--reuse does not support --rounds".to_string());
        }
        if dataset.gt.n != dataset.queries.n {
            return Err(
                "--reuse needs a ground-truth file matching --n-queries".to_string()
            );
        }
        println!("reusing existing table {table_name}");
        return run_sql_search(
            args,
            dataset,
            &client,
            &table_name,
            &table_root,
            &work_dir,
            &dataset.gt,
            0.0,
            Vec::new(),
        )
        .await;
    }
    let _ = client.drop_table(&table_name, "default").await;

    // 1. Create the table (Arrow schema + vector index property) through the
    //    metadata client before opening the session, so the catalog resolves
    //    it for the INSERT below.  SQL DDL can only spell `FLOAT[]`, so the
    //    explicit Arrow schema is what lets the same scenario store `Float16`.
    let config = VectorIndexTableConfig {
        column: VEC_COLUMN.to_string(),
        name: None,
        params: VectorIndexParams {
            dim,
            nlist: args.nlist,
            sample_per_centroid: 64,

            total_bits: args.total_bits,
            metric: metric_str(args.metric).to_string(),
            rotator_type: "FhtKac".to_string(),
            seed: args.seed,
            use_faster_config: true,
        },
        management: IndexManagementConfig {
            rebuild_mode: "auto".to_string(),
            max_delta_ratio: args.max_delta_ratio,
            shard_max_delta_ratio: 0.1,
            gc_enabled: true,
            gc_grace_seconds: 3600,
            gc_keep_generations: 1,
        },
    };
    let property = vector_index_columns_to_json(std::slice::from_ref(&config));
    create_sql_table(
        &client,
        &table_name,
        &table_root,
        args.vector_type,
        args.sql_hash_buckets,
        &args.sql_format,
        Some(property),
    )
    .await?;

    let core = core_args();
    let ctx = lakesoul_datafusion::create_lakesoul_session_ctx(client.clone(), &core)
        .map_err(|e| format!("create session: {e}"))?;
    // The LakeSoul catalog only accepts LakeSoul tables, so the INSERT source
    // data lives in a separate in-memory catalog (`src.public.*`).
    let src_catalog = Arc::new(MemoryCatalogProvider::new());
    let src_schema = Arc::new(MemorySchemaProvider::new());
    src_catalog
        .register_schema("public", src_schema.clone())
        .map_err(|e| format!("register schema: {e}"))?;
    ctx.register_catalog("src", src_catalog as Arc<dyn CatalogProvider>);

    // 2. Write the base data through `INSERT ... SELECT` from an in-memory
    //    table: this goes through the DataFusion planner, the LakeSoul sink,
    //    and the post-commit auto index build.
    let base_ids: Vec<i64> = (0..dataset.base.n as i64).collect();
    let base_batch =
        sql_vector_batch(&base_ids, &dataset.base.data, dim, args.vector_type)?;
    let src = Arc::new(
        MemTable::try_new(base_batch.schema(), vec![vec![base_batch.clone()]])
            .map_err(|e| format!("memtable: {e}"))?,
    );
    src_schema
        .register_table("bench_src".to_string(), src)
        .map_err(|e| format!("register table: {e}"))?;
    let t = Instant::now();
    ctx.sql(&format!(
        "INSERT OR REPLACE INTO \"lakesoul\".default.{table_name} \
         SELECT id, vec FROM src.public.bench_src"
    ))
    .await
    .map_err(|e| format!("base insert plan: {e}"))?
    .collect()
    .await
    .map_err(|e| format!("base insert: {e}"))?;
    let base_insert_ms = t.elapsed().as_secs_f64() * 1000.0;
    println!("base insert (SQL): {base_insert_ms:.0}ms");

    // 3. Optional extra rounds of SQL inserts (with the configured drift).
    let mut vectors = dataset.base.data.clone();
    let mut round_insert_ms: Vec<f64> = Vec::new();
    if args.rounds > 0 {
        let (mut sampler, _) = make_samplers(args, dataset);
        let mut next_id = dataset.base.n as i64;
        for round in 1..=args.rounds {
            let updates = sampler.sample(args.per_round);
            let ids: Vec<i64> = (next_id..next_id + args.per_round as i64).collect();
            next_id += args.per_round as i64;
            let batch = sql_vector_batch(&ids, &updates, dim, args.vector_type)?;
            let name = format!("bench_src_r{round}");
            let src = Arc::new(
                MemTable::try_new(batch.schema(), vec![vec![batch.clone()]])
                    .map_err(|e| format!("memtable: {e}"))?,
            );
            src_schema
                .register_table(name.clone(), src)
                .map_err(|e| format!("register table: {e}"))?;
            let t = Instant::now();
            ctx.sql(&format!(
                "INSERT OR REPLACE INTO \"lakesoul\".default.{table_name} \
                 SELECT id, vec FROM src.public.{name}"
            ))
            .await
            .map_err(|e| format!("round {round} insert plan: {e}"))?
            .collect()
            .await
            .map_err(|e| format!("round {round} insert: {e}"))?;
            let ms = t.elapsed().as_secs_f64() * 1000.0;
            println!("round {round} insert (SQL): {ms:.0}ms");
            round_insert_ms.push(ms);
            vectors.extend_from_slice(&updates);
        }
    }

    // The write path is deferred-only: committing data files does not build
    // the vector index. Build it explicitly through the production rebuild
    // path before either the build-only summary or the query phase.
    let table_info = client
        .get_table_info_by_table_name(&table_name, "default")
        .await
        .map_err(|e| format!("table info: {e}"))?
        .ok_or_else(|| format!("table {table_name} not found after write"))?;
    let t = Instant::now();
    let rebuilt = lakesoul_datafusion::vector_index::rebuild_vector_index_for_table(
        client.as_ref(),
        &table_info,
        &[PK_COLUMN.to_string()],
        SecretMap::new(),
    )
    .await
    .map_err(|e| format!("vector index rebuild: {e}"))?;
    let index_build_ms = t.elapsed().as_secs_f64() * 1000.0;
    println!("vector index build: {rebuilt} shard(s) in {index_build_ms:.0}ms");

    if args.build_only {
        let index_state = collect_all_shard_stats(&find_data_files(&work_dir))
            .await
            .unwrap_or(Value::Null);
        let index_bytes = index_size_bytes(&work_dir);
        let data_bytes = dir_size_bytes(&work_dir).saturating_sub(index_bytes);
        let summary = json!({
            "scenario": "sql-build",
            "table": table_name,
            "table_root": table_root,
            "dim": dim,
            "n_base": dataset.base.n,
            "n_rounds": args.rounds,
            "base_insert_ms": base_insert_ms,
            "round_insert_ms": round_insert_ms,
            "index_build_ms": index_build_ms,
            "data_size_bytes": data_bytes,
            "index_size_bytes": index_bytes,
            "index_state": index_state,
            "peak_rss_mb": peak_rss_mb(),
        });
        print_summary(&summary);
        return Ok(summary);
    }

    // 4. Ground truth over the current dataset.
    let gt = brute_force_gt(&vectors, dim, &dataset.queries, args.top_k, args.threads);
    // Drop the build/ground-truth copies so the query phase is measured on the
    // memory a query actually keeps alive.
    drop(vectors);
    drop(base_batch);
    let _ = src_schema.deregister_table("bench_src");

    run_sql_search(
        args,
        dataset,
        &client,
        &table_name,
        &table_root,
        &work_dir,
        &gt,
        base_insert_ms,
        round_insert_ms,
    )
    .await
}

/// Search phase of the SQL scenario: open a session with the vector-search
/// options, run the queries (per-query SQL or snapshot-batch) and summarize.
///
/// Kept separate from the build phase so a search-only process (with
/// `--reuse`) measures the query path without the memory and CPU of the
/// insert and index build.
#[allow(clippy::too_many_arguments)]
async fn run_sql_search(
    args: &Args,
    dataset: &Dataset,
    client: &Arc<lakesoul_datafusion::MetaDataClient>,
    table_name: &str,
    table_root: &str,
    work_dir: &Path,
    gt: &Ivecs,
    base_insert_ms: f64,
    round_insert_ms: Vec<f64>,
) -> Result<Value, String> {
    let dim = dataset.dim();
    let core = core_args();
    // 5. Search session with the vector-search options.
    let mut session_config = lakesoul_datafusion::create_lakesoul_session_config()
        .map_err(|e| format!("session config: {e}"))?;
    let mut vector_options = LakeSoulVectorSearchConfig::default();
    vector_options.nprobe = args.nprobe;
    vector_options.rerank = args.rerank.clone();
    vector_options.parallelism = args.search_parallelism;
    session_config
        .options_mut()
        .extensions
        .insert(vector_options);
    let search_ctx = lakesoul_datafusion::create_lakesoul_session_ctx_with_config(
        client.clone(),
        &core,
        session_config,
    )
    .map_err(|e| format!("search session: {e}"))?;

    // 6. EXPLAIN must show the index-candidate + exact-rerank exec node.
    let explain_sql = format!(
        "EXPLAIN VERBOSE select id from \"lakesoul\".default.{table_name} \
         {}limit {}",
        metric_order_by(args.metric, &query_literal(dataset, 0)),
        args.top_k
    );
    let explain = explain_text(&search_ctx, &explain_sql).await?;
    let uses_vector_index_exec = explain.contains("LakeSoulVectorSearchExec");
    // Per-operator timings for the same query (diagnostic).
    let analyze_sql = format!(
        "EXPLAIN ANALYZE select id from \"lakesoul\".default.{table_name} \
         {}limit {}",
        metric_order_by(args.metric, &query_literal(dataset, 0)),
        args.top_k
    );
    let explain_analyze = explain_text(&search_ctx, &analyze_sql).await?;

    if args.batch_size > 0 {
        let mut summary =
            run_batch_probe(args, dataset, &search_ctx, &gt, &table_name).await?;
        if let Some(object) = summary.as_object_mut() {
            object.insert("explain".to_string(), json!(explain));
            object.insert("explain_analyze".to_string(), json!(explain_analyze));
        }
        print_summary(&summary);
        return Ok(summary);
    }

    // 7. End-to-end SQL latency and recall, one query at a time (or
    // `--concurrency` queries in flight), split into logical planning,
    // physical planning (table metadata + file listing) and execution (index
    // probe + candidate scan + exact re-rank).
    let nq = dataset.queries.n;
    let mut latencies = Vec::with_capacity(nq);
    let mut plan_ms = Vec::with_capacity(nq);
    let mut phys_ms = Vec::with_capacity(nq);
    let mut exec_ms = Vec::with_capacity(nq);
    let mut recall_sum = 0.0;
    let cpu_before = process_cpu_ms();
    let mut plan_cpu_ms = 0.0f64;
    let mut phys_cpu_ms = 0.0f64;
    let mut exec_cpu_ms = 0.0f64;
    let t_loop = Instant::now();
    if args.concurrency <= 1 {
        for qi in 0..nq {
            let sql = format!(
                "select id from \"lakesoul\".default.{table_name} \
                 {}limit {}",
                metric_order_by(args.metric, &query_literal(dataset, qi)),
                args.top_k
            );
            let cpu0 = process_cpu_ms();
            let t = Instant::now();
            let df = search_ctx
                .sql(&sql)
                .await
                .map_err(|e| format!("query: {e}"))?;
            let t_plan = t.elapsed();
            let cpu1 = process_cpu_ms();
            let t = Instant::now();
            let plan = df
                .create_physical_plan()
                .await
                .map_err(|e| format!("query: {e}"))?;
            let t_phys = t.elapsed();
            let cpu2 = process_cpu_ms();
            let t = Instant::now();
            let batches = datafusion::physical_plan::collect(plan, search_ctx.task_ctx())
                .await
                .map_err(|e| format!("query: {e}"))?;
            let t_exec = t.elapsed();
            let cpu3 = process_cpu_ms();
            if let (Some(a), Some(b), Some(c), Some(d)) = (cpu0, cpu1, cpu2, cpu3) {
                plan_cpu_ms += b - a;
                phys_cpu_ms += c - b;
                exec_cpu_ms += d - c;
            }
            plan_ms.push(t_plan.as_secs_f64() * 1000.0);
            phys_ms.push(t_phys.as_secs_f64() * 1000.0);
            exec_ms.push(t_exec.as_secs_f64() * 1000.0);
            latencies.push((t_plan + t_phys + t_exec).as_secs_f64() * 1000.0);
            let mut predicted = Vec::new();
            for batch in &batches {
                if let Some(arr) = batch.column(0).as_any().downcast_ref::<Int64Array>() {
                    predicted.extend(arr.values().iter().map(|&v| v as u64));
                }
            }
            recall_sum += recall_at_k(&predicted, gt.row(qi), args.top_k);
        }
    } else {
        // Keep `--concurrency` queries in flight on the same session: this is
        // what a serving deployment does, and it shows how much of the
        // per-query setup cost overlaps instead of adding up.
        let mut next = 0usize;
        while next < nq {
            let end = (next + args.concurrency).min(nq);
            let mut tasks = tokio::task::JoinSet::new();
            for qi in next..end {
                let ctx = search_ctx.clone();
                let sql = format!(
                    "select id from \"lakesoul\".default.{table_name} \
                     {}limit {}",
                    metric_order_by(args.metric, &query_literal(dataset, qi)),
                    args.top_k
                );
                tasks.spawn(async move {
                    let t = Instant::now();
                    let df = ctx.sql(&sql).await?;
                    let t_plan = t.elapsed();
                    let t = Instant::now();
                    let plan = df.create_physical_plan().await?;
                    let t_phys = t.elapsed();
                    let t = Instant::now();
                    let batches =
                        datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
                    let t_exec = t.elapsed();
                    Ok::<_, datafusion::error::DataFusionError>((
                        qi, t_plan, t_phys, t_exec, batches,
                    ))
                });
            }
            while let Some(joined) = tasks.join_next().await {
                let (qi, t_plan, t_phys, t_exec, batches) = joined
                    .map_err(|e| format!("query task failed: {e}"))?
                    .map_err(|e| format!("query: {e}"))?;
                plan_ms.push(t_plan.as_secs_f64() * 1000.0);
                phys_ms.push(t_phys.as_secs_f64() * 1000.0);
                exec_ms.push(t_exec.as_secs_f64() * 1000.0);
                latencies.push((t_plan + t_phys + t_exec).as_secs_f64() * 1000.0);
                let mut predicted = Vec::new();
                for batch in &batches {
                    if let Some(arr) =
                        batch.column(0).as_any().downcast_ref::<Int64Array>()
                    {
                        predicted.extend(arr.values().iter().map(|&v| v as u64));
                    }
                }
                recall_sum += recall_at_k(&predicted, gt.row(qi), args.top_k);
            }
            next = end;
        }
    }
    let query_wall_s = t_loop.elapsed().as_secs_f64();
    let query_cpu_ms = match (cpu_before, process_cpu_ms()) {
        (Some(before), Some(after)) => (after - before).max(0.0),
        _ => 0.0,
    };

    let mean = |v: &[f64]| -> f64 {
        if v.is_empty() {
            0.0
        } else {
            v.iter().sum::<f64>() / v.len() as f64
        }
    };
    let (plan_mean_ms, phys_mean_ms, exec_mean_ms) =
        (mean(&plan_ms), mean(&phys_ms), mean(&exec_ms));
    latencies.sort_by(|a, b| a.total_cmp(b));
    let percentile = |p: f64| -> f64 {
        if latencies.is_empty() {
            return 0.0;
        }
        latencies[((latencies.len() as f64 - 1.0) * p).round() as usize]
    };
    let total_ms: f64 = latencies.iter().sum();
    // Wall-clock throughput: identical to `nq / sum(latency)` for a serial
    // run and the meaningful number when several queries are in flight.
    let qps = if query_wall_s > 0.0 {
        nq as f64 / query_wall_s
    } else {
        f64::INFINITY
    };

    let index_state = collect_all_shard_stats(&find_data_files(&work_dir))
        .await
        .unwrap_or(Value::Null);
    let index_bytes = index_size_bytes(&work_dir);
    let data_bytes = dir_size_bytes(&work_dir).saturating_sub(index_bytes);

    let summary = json!({
        "scenario": "sql",
        "table": table_name,
        "table_root": table_root,
        "vector_type": args.vector_type.name(),
        "rerank": args.rerank,
        "gt_source": "original-f32",
        "dim": dim,
        "n_base": dataset.base.n,
        "n_rounds": args.rounds,
        "n_queries": nq,
        "top_k": args.top_k,
        "nprobe": args.nprobe,
        "search_parallelism": args.search_parallelism,
        "concurrency": args.concurrency,
        "query_wall_ms": query_wall_s * 1000.0,
        "query_cpu_ms": query_cpu_ms,
        "query_cpu_ms_per_query": query_cpu_ms / nq.max(1) as f64,
        "plan_cpu_ms_per_query": plan_cpu_ms / nq.max(1) as f64,
        "physical_plan_cpu_ms_per_query": phys_cpu_ms / nq.max(1) as f64,
        "exec_cpu_ms_per_query": exec_cpu_ms / nq.max(1) as f64,
        "base_insert_ms": base_insert_ms,
        "round_insert_ms": round_insert_ms,
        "recall_at_k": recall_sum / nq.max(1) as f64,
        "qps": qps,
        "mean_ms": total_ms / nq.max(1) as f64,
        "p50_ms": percentile(0.50),
        "p99_ms": percentile(0.99),
        "plan_mean_ms": plan_mean_ms,
        "physical_plan_mean_ms": phys_mean_ms,
        "exec_mean_ms": exec_mean_ms,
        "uses_vector_index_exec": uses_vector_index_exec,
        "data_size_bytes": data_bytes,
        "index_size_bytes": index_bytes,
        "index_state": index_state,
        "peak_rss_mb": peak_rss_mb(),
        "explain": explain,
        "explain_analyze": explain_analyze,
    });
    print_summary(&summary);
    Ok(summary)
}

/// Run the queries through the snapshot-batch vector search.
///
/// Every group of `--batch-size` queries shares one snapshot: the shard
/// commits are resolved once, the index probe runs once per shard for the
/// whole group and the candidate rows are verified with one native-reader
/// pass per bucket.
async fn run_batch_probe(
    args: &Args,
    dataset: &Dataset,
    search_ctx: &datafusion::prelude::SessionContext,
    gt: &Ivecs,
    table_name: &str,
) -> Result<Value, String> {
    // The provider pins the snapshot the batch runs on: it lists the files of
    // the current snapshot and hands them to the batch search together with
    // the index shard commits.
    let state = search_ctx.state();
    let catalog = search_ctx
        .catalog("lakesoul")
        .ok_or_else(|| "lakesoul catalog is not registered".to_string())?;
    let schema_provider = catalog
        .schema("default")
        .ok_or_else(|| "default schema is missing".to_string())?;
    let table = schema_provider
        .table(table_name)
        .await
        .map_err(|error| format!("table {table_name}: {error}"))?
        .ok_or_else(|| format!("table {table_name} is not registered"))?;
    let provider = table
        .downcast_ref::<lakesoul_datafusion::datasource::table_provider::LakeSoulTableProvider>()
        .ok_or_else(|| format!("table {table_name} is not a LakeSoul table"))?;
    let table_prefix = args
        .table_root
        .clone()
        .unwrap_or_else(|| args.work_dir.to_string_lossy().to_string());
    let nq = dataset.queries.n;
    let queries: Vec<Vec<f32>> = (0..nq)
        .map(|query| dataset.queries.query(query).to_vec())
        .collect();
    // Warm the batch entry's shared caches (index shards, payload views) with
    // a small batch.  The SQL warm-up above only exercises the SQL path, whose
    // pushdown depends on the metric (a table whose index uses IP falls back
    // to a full scan there), so without this the measured batch would pay the
    // first-load cost that the L2 table already paid during its warm-up.
    {
        let metric = match args.metric {
            Metric::L2 => "L2".to_string(),
            Metric::InnerProduct => "IP".to_string(),
        };
        let warm = lakesoul_datafusion::vector_batch::VectorBatchRequest {
            column: VEC_COLUMN.to_string(),
            queries: queries.iter().take(64).cloned().collect(),
            top_k: args.top_k,
            nprobe: args.nprobe,
            parallelism: args.search_parallelism,
            batch_size: 0,
            exact: args.rerank == "exact",
            exact_overfetch: std::env::var("LAKESOUL_VECTOR_EXACT_OVERFETCH")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(1),
            metric,
        };
        let _ = provider
            .vector_batch_search(&state, &warm)
            .await
            .map_err(|error| format!("batch warmup: {error}"))?;
    }
    let cpu_before = process_cpu_ms();
    let rss_before = process_rss_mb();
    let mut query_rss_peak_mb = rss_before.unwrap_or(0.0);
    let t_all = Instant::now();
    let mut latencies: Vec<f64> = Vec::with_capacity(nq);
    let mut batch_ms: Vec<f64> = Vec::new();
    let mut recall_sum = 0.0;
    let request = lakesoul_datafusion::vector_batch::VectorBatchRequest {
        column: VEC_COLUMN.to_string(),
        queries,
        top_k: args.top_k,
        nprobe: args.nprobe,
        parallelism: args.search_parallelism,
        // `auto` selects the API default batch size.
        batch_size: if args.batch_size == usize::MAX {
            0
        } else {
            args.batch_size
        },
        // `--rerank exact` also applies to the snapshot batch entry.
        exact: args.rerank == "exact",
        exact_overfetch: std::env::var("LAKESOUL_VECTOR_EXACT_OVERFETCH")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(1),
        metric: match args.metric {
            Metric::L2 => "L2".to_string(),
            Metric::InnerProduct => "IP".to_string(),
        },
    };
    let batch_size = request.batch_size();
    let t = Instant::now();
    let results = provider
        .vector_batch_search(&state, &request)
        .await
        .map_err(|error| format!("batch vector search: {error}"))?;
    let elapsed_ms = t.elapsed().as_secs_f64() * 1000.0;
    if let Some(rss) = process_rss_mb() {
        query_rss_peak_mb = query_rss_peak_mb.max(rss);
    }
    batch_ms.push(elapsed_ms);
    let per_query_ms = elapsed_ms / results.len().max(1) as f64;
    for (query, ids) in results.iter().enumerate() {
        let predicted: Vec<u64> = ids.iter().map(|&id| id as u64).collect();
        recall_sum += recall_at_k(&predicted, gt.row(query), args.top_k);
        latencies.push(per_query_ms);
    }
    let wall_ms = t_all.elapsed().as_secs_f64() * 1000.0;
    let cpu_ms = match (cpu_before, process_cpu_ms()) {
        (Some(before), Some(after)) => (after - before).max(0.0),
        _ => 0.0,
    };
    batch_ms.sort_by(|left, right| left.total_cmp(right));
    latencies.sort_by(|left, right| left.total_cmp(right));
    let percentile = |values: &[f64], p: f64| -> f64 {
        if values.is_empty() {
            return 0.0;
        }
        values[((values.len() as f64 - 1.0) * p).round() as usize]
    };
    let qps = if wall_ms > 0.0 {
        nq as f64 / (wall_ms / 1000.0)
    } else {
        f64::INFINITY
    };
    Ok(json!({
        "scenario": "sql-batch",
        "table": table_name,
        "table_root": table_prefix,
        "vector_type": args.vector_type.name(),
        "rerank": "index",
        "gt_source": "original-f32",
        "dim": dataset.dim(),
        "n_base": dataset.base.n,
        "n_rounds": args.rounds,
        "n_queries": nq,
        "top_k": args.top_k,
        "nprobe": args.nprobe,
        "search_parallelism": args.search_parallelism,
        "batch_size": batch_size,
        "concurrency": 1,
        "query_wall_ms": wall_ms,
        "query_cpu_ms": cpu_ms,
        "query_cpu_ms_per_query": cpu_ms / nq.max(1) as f64,
        "recall_at_k": recall_sum / nq.max(1) as f64,
        "qps": qps,
        "mean_ms": wall_ms / nq.max(1) as f64,
        "p50_ms": percentile(&latencies, 0.50),
        "p99_ms": percentile(&latencies, 0.99),
        "batch_ms_p50": percentile(&batch_ms, 0.50),
        "batch_ms_p99": percentile(&batch_ms, 0.99),
        "plan_mean_ms": 0.0,
        "physical_plan_mean_ms": 0.0,
        "exec_mean_ms": wall_ms / nq.max(1) as f64,
        "uses_vector_index_exec": true,
        "query_rss_before_mb": rss_before.unwrap_or(0.0),
        "query_rss_after_mb": process_rss_mb().unwrap_or(0.0),
        "query_rss_peak_mb": query_rss_peak_mb,
        "peak_rss_mb": peak_rss_mb(),
    }))
}

async fn run_trigger(args: &Args, dataset: &Dataset) -> Result<Value, String> {
    run_stream_inner(args, dataset, true).await
}

// ---------------------------------------------------------------------------
// Output
// ---------------------------------------------------------------------------

/// Resident set size of this process in MiB.
///
/// The query-phase RSS is the number that matters for a serving deployment:
/// `peak_rss_mb` also covers the build/insert phases, which hold the source
/// vectors in the benchmark process.
fn process_rss_mb() -> Option<f64> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    let page_size = 4096.0;
    Some(pages as f64 * page_size / (1024.0 * 1024.0))
}

/// CPU time this process has used so far (user + system), in milliseconds.
///
/// Reading `/proc/self/stat` keeps this std-only and lets the SQL scenario
/// report how much CPU one query actually costs — a serial latency number
/// hides the parallel reader/index work behind it.
fn process_cpu_ms() -> Option<f64> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let close = stat.rfind(')')?;
    let rest: Vec<&str> = stat[close + 1..].split_whitespace().collect();
    // Fields after the comm: state(3) ppid(4) ... utime(14) stime(15).
    let utime: f64 = rest.get(11)?.parse().ok()?;
    let stime: f64 = rest.get(12)?.parse().ok()?;
    // USER_HZ is 100 on Linux.
    Some((utime + stime) / 100.0 * 1000.0)
}

fn print_summary(summary: &Value) {
    println!("\n── summary ──");
    println!(
        "{}",
        serde_json::to_string_pretty(summary).unwrap_or_default()
    );
}

fn write_out(path: &Path, summary: &Value) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("mkdir: {e}"))?;
    }
    std::fs::write(path, serde_json::to_string_pretty(summary).unwrap())
        .map_err(|e| format!("write {}: {e}", path.display()))
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

fn main() {
    let args = match parse_args() {
        Ok(args) => args,
        Err(e) => {
            eprintln!("error: {e}\n");
            eprintln!("{}", usage());
            std::process::exit(2);
        }
    };
    if args.help {
        println!("{}", usage());
        return;
    }
    if std::env::var("RAYON_NUM_THREADS").is_err() {
        // SAFETY: single-threaded at this point, before any rayon pool exists.
        unsafe { std::env::set_var("RAYON_NUM_THREADS", args.threads.to_string()) };
    }
    // Opt-in tracing so a profiling run can read the per-bucket
    // create/start/scan lines (`LAKESOUL_VECTOR_SEARCH_PROFILE=1`) and the
    // native reader's own spans.  Default runs install no subscriber, so the
    // timings are unaffected.
    if std::env::var_os("RUST_LOG").is_some() {
        let filter = tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(false)
            .try_init();
    }

    // One worker per requested thread: a service runtime is sized to its cores,
    // and capping it at eight hid how the single-query path scales past eight
    // concurrent statements (each statement plans on one worker).
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(args.threads)
        .build()
        .expect("tokio runtime");

    let result: Result<Value, String> = runtime.block_on(async {
        let dataset = load_dataset(&args)?;
        match args.scenario {
            Scenario::Build => run_build(&args, &dataset).await,
            Scenario::Search => run_search(&args, &dataset).await,
            Scenario::Stream => run_stream(&args, &dataset).await,
            Scenario::Trigger => run_trigger(&args, &dataset).await,
            Scenario::Sql => run_sql(&args, &dataset).await,
            Scenario::RustShardBatch => run_rust_shard_batch(&args, &dataset).await,
            Scenario::PlanProbe => run_plan_probe(&args, &dataset).await,
        }
    });

    match result {
        Ok(summary) => {
            if let Some(out) = &args.out
                && let Err(e) = write_out(out, &summary)
            {
                eprintln!("error: {e}");
                std::process::exit(1);
            }
        }
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(1);
        }
    }
}
