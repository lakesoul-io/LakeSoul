// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! A refresh benchmark: incremental maintenance against a full recompute of
//! the same statement.
//!
//! Every measured round appends the same change batch to the sources, then
//! times two independent views:
//!
//! * the **incremental** view (`INSERT INTO <mv> SELECT ...`), whose action
//!   must be `incremental`;
//! * the **full** view (`INSERT OVERWRITE <mv> SELECT ...`), the same
//!   statement recomputed from the current source state (action `overwrite`).
//!
//! The script writes one CSV row per view and round and prints p50/p95
//! summaries plus the refresh-scoped IO counters (files read, rows scanned,
//! rows written, bytes written), so the speedup and its scaling can be
//! compared across table sizes, change ratios and shapes.  See `BENCH.md` for
//! the methodology.
//!
//! Shapes: `row`, `sum_count`, `lookup` (a left join to a keyed dimension),
//! `multi_join` (a three-way inner chain) and `top_k` (a partitioned
//! `row_number`).  `both` runs the first two and `all` runs every shape,
//! each with its own tables.
//!
//! # Storage
//!
//! `--storage s3` (the default) expects a reachable S3 endpoint (for the local
//! dev setup, RustFS at `127.0.0.1:9000`) configured through the environment
//! the IO layer reads:
//!
//! ```text
//! export AWS_ENDPOINT=http://127.0.0.1:9000
//! export AWS_ACCESS_KEY_ID=rustfsadmin
//! export AWS_SECRET_ACCESS_KEY=rustfsadmin
//! export AWS_REGION=us-east-1
//! export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified'
//! export LAKESOUL_PG_USERNAME=lakesoul_test
//! export LAKESOUL_PG_PASSWORD=lakesoul_test
//! cargo run --release -p lakesoul-ivm --example ivm_bench -- \
//!     --shape both --rows 100000 --change-ratio 0.01 --rounds 15
//! ```
//!
//! The bucket must exist; the one-time creation for RustFS is documented in
//! `BENCH.md`.  `--storage local` uses a temporary directory instead.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::prelude::{SessionConfig, SessionContext};
use lakesoul_io::file_format::PhysicalFormat;
use lakesoul_ivm::{
    IVM_COUNT_COLUMN, IVM_EPOCH_COLUMN, IVM_FANOUT_POS_COLUMN, IVM_NONNULL_COUNT_COLUMN,
    IVM_ROW_KINDS_COLUMN, IVM_SUM_COLUMN, IvmRuntime, IvmRuntimeConfig, IvmSqlExecutor,
    IvmTable, IvmTableOptions, JoinKeyExprs, MultiJoinColumn, Result,
    fanout_mv_schema_for, full_join_view_schema_for, keyed_join_output_primary_keys,
    left_join_view_schema_for, lookup_join_view_schema_for, multi_join_mv_schema_for,
    multi_join_primary_keys, row_mv_schema_for, sum_count_mv_schema_for,
    top_k_mv_schema_for,
};
use metrics::{
    Counter, Gauge, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
};

const CHANGE_COLUMN: &str = "op";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Shape {
    Row,
    SumCount,
    Lookup,
    MultiJoin,
    TopK,
    Chain,
    Partitioned,
    Skew,
    PairLeft,
    PairFull,
    /// The compaction discovery chain over synthetic mirror tables
    /// (custom setup/rounds; see run_compaction_shape).
    Compaction,
}

impl Shape {
    fn name(self) -> &'static str {
        match self {
            Shape::Row => "row",
            Shape::SumCount => "sum_count",
            Shape::Lookup => "lookup",
            Shape::MultiJoin => "multi_join",
            Shape::TopK => "top_k",
            Shape::Chain => "chain",
            Shape::Partitioned => "partitioned",
            Shape::Skew => "skew",
            Shape::PairLeft => "pair_left",
            Shape::PairFull => "pair_full",
            Shape::Compaction => "compaction",
        }
    }

    fn parse(value: &str) -> Option<Vec<Shape>> {
        match value {
            "row" => Some(vec![Shape::Row]),
            "sum_count" => Some(vec![Shape::SumCount]),
            "lookup" => Some(vec![Shape::Lookup]),
            "multi_join" => Some(vec![Shape::MultiJoin]),
            "top_k" => Some(vec![Shape::TopK]),
            "chain" => Some(vec![Shape::Chain]),
            "partitioned" => Some(vec![Shape::Partitioned]),
            "skew" => Some(vec![Shape::Skew]),
            "pair_left" => Some(vec![Shape::PairLeft]),
            "pair_full" => Some(vec![Shape::PairFull]),
            "compaction" => Some(vec![Shape::Compaction]),
            "both" => Some(vec![Shape::Row, Shape::SumCount]),
            "all" => Some(vec![
                Shape::Row,
                Shape::SumCount,
                Shape::Lookup,
                Shape::MultiJoin,
                Shape::TopK,
                Shape::Chain,
                Shape::Partitioned,
                Shape::Skew,
                Shape::PairLeft,
                Shape::PairFull,
            ]),
            _ => None,
        }
    }

    /// The source tables the shape reads, in chain order.
    fn source_count(self) -> usize {
        match self {
            Shape::Row
            | Shape::SumCount
            | Shape::TopK
            | Shape::Partitioned
            | Shape::Skew => 1,
            Shape::Lookup | Shape::Chain | Shape::PairLeft | Shape::PairFull => 2,
            Shape::MultiJoin => 3,
            // The compaction shape has its own setup path.
            Shape::Compaction => 3,
        }
    }

    /// The materialized-view steps: the chain refreshes a lookup view and then
    /// a row view over it; every other shape is one view.
    fn steps(self) -> usize {
        match self {
            Shape::Chain => 2,
            _ => 1,
        }
    }

    /// The range partition columns of the view (and of the source).
    fn range_partitions(self) -> &'static [&'static str] {
        match self {
            Shape::Partitioned => &["g"],
            _ => &[],
        }
    }

    /// The MV layout of one step.  `previous` is the schema of the step the
    /// chain view reads.
    fn mv_schema(
        self,
        schemas: &[SchemaRef],
        step: usize,
        previous: Option<&SchemaRef>,
    ) -> Result<SchemaRef> {
        if step == 1 {
            let previous =
                previous.expect("a chain step needs the previous step's schema");
            return row_mv_schema_for(
                previous,
                &[
                    "k".to_string(),
                    "left_value".to_string(),
                    "right_value".to_string(),
                ],
            );
        }
        let schema = &schemas[0];
        match self {
            Shape::Row => row_mv_schema_for(
                schema,
                &["k".to_string(), "g".to_string(), "v".to_string()],
            ),
            Shape::SumCount | Shape::Partitioned | Shape::Skew => {
                sum_count_mv_schema_for(schema, &["g".to_string()], Some("v"))
            }
            Shape::Lookup | Shape::Chain => lookup_join_view_schema_for(
                schema,
                &schemas[1],
                &["k".to_string()],
                &["k".to_string()],
                &["k".to_string()],
                &JoinKeyExprs::default(),
                "v",
                "v",
            ),
            Shape::PairLeft => left_join_view_schema_for(
                schema,
                &schemas[1],
                &["k".to_string()],
                &["k".to_string()],
                &["g".to_string()],
                "v",
                "v",
            ),
            Shape::PairFull => full_join_view_schema_for(
                schema,
                &schemas[1],
                &["k".to_string()],
                &["k".to_string()],
                &["g".to_string()],
                "v",
                "v",
            ),
            Shape::MultiJoin => multi_join_mv_schema_for(
                schemas,
                &vec![vec!["k".to_string()]; 3],
                &Shape::multi_join_columns(),
            ),
            Shape::TopK => top_k_mv_schema_for(
                schema,
                &["k".to_string()],
                &["k".to_string(), "g".to_string(), "v".to_string()],
            ),
            Shape::Compaction => unreachable!("compaction has its own setup"),
        }
    }

    fn mv_primary_keys(self, step: usize) -> Vec<String> {
        if step == 1 {
            return vec!["k".to_string()];
        }
        match self {
            Shape::Row | Shape::Lookup | Shape::Chain | Shape::TopK => {
                vec!["k".to_string()]
            }
            Shape::SumCount | Shape::Partitioned | Shape::Skew => {
                vec!["g".to_string()]
            }
            Shape::MultiJoin => multi_join_primary_keys(&vec![vec!["k".to_string()]; 3]),
            Shape::PairLeft | Shape::PairFull => {
                keyed_join_output_primary_keys(&["k".to_string()], &["k".to_string()])
            }
            Shape::Compaction => unreachable!("compaction has its own setup"),
        }
    }

    fn multi_join_columns() -> Vec<MultiJoinColumn> {
        vec![
            MultiJoinColumn {
                source: 0,
                column: "k".to_string(),
                name: "k".to_string(),
            },
            MultiJoinColumn {
                source: 0,
                column: "g".to_string(),
                name: "ag".to_string(),
            },
            MultiJoinColumn {
                source: 1,
                column: "v".to_string(),
                name: "bv".to_string(),
            },
            MultiJoinColumn {
                source: 2,
                column: "v".to_string(),
                name: "cv".to_string(),
            },
        ]
    }

    /// The SELECT producing one step, over the source table names (step 0) or
    /// the previous step's view (step 1).
    fn select(self, step: usize, names: &[String]) -> String {
        if step == 1 {
            return format!("SELECT k, left_value, right_value FROM {}", names[0]);
        }
        match self {
            Shape::Row => format!("SELECT k, g, v FROM {} WHERE v > 5", names[0]),
            Shape::SumCount | Shape::Partitioned | Shape::Skew => {
                format!("SELECT g, SUM(v), COUNT(v) FROM {} GROUP BY g", names[0])
            }
            Shape::Lookup | Shape::Chain => format!(
                "SELECT a.k, a.v, b.v FROM {} a LEFT JOIN {} b ON b.k = a.k",
                names[0], names[1]
            ),
            Shape::MultiJoin => format!(
                "SELECT a.k, a.g AS ag, b.v AS bv, c.v AS cv FROM {} a \
                 JOIN {} b ON a.k = b.k JOIN {} c ON b.k = c.k",
                names[0], names[1], names[2]
            ),
            Shape::PairLeft => format!(
                "SELECT a.g, a.v, b.v AS bv FROM {} a LEFT JOIN {} b ON b.g = a.g",
                names[0], names[1]
            ),
            Shape::PairFull => format!(
                "SELECT a.g, a.v, b.v AS bv FROM {} a FULL JOIN {} b ON b.g = a.g",
                names[0], names[1]
            ),
            Shape::TopK => format!(
                "SELECT k, g, v FROM (SELECT k, g, v, \
                 row_number() OVER (PARTITION BY g ORDER BY v DESC) AS rn \
                 FROM {}) t WHERE rn <= 5",
                names[0]
            ),
            Shape::Compaction => unreachable!("compaction has its own setup"),
        }
    }

    /// The visible MV output columns of the final step.
    fn output_columns(self) -> &'static str {
        match self {
            Shape::Row | Shape::TopK => "k, g, v",
            Shape::SumCount | Shape::Partitioned | Shape::Skew => "g, sum_v, count_v",
            Shape::Lookup | Shape::Chain => "k, left_value, right_value",
            Shape::MultiJoin => "k, ag, bv, cv, \"__pk0_k\", \"__pk1_k\", \"__pk2_k\"",
            Shape::PairLeft | Shape::PairFull => {
                "g, left_value, right_value, \"__left_pk_k\", \"__right_pk_k\""
            }
            Shape::Compaction => "",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Storage {
    Local,
    S3,
}

#[derive(Clone, Copy)]
struct Mix {
    insert: usize,
    update: usize,
    delete: usize,
}

impl Default for Mix {
    fn default() -> Self {
        Self {
            insert: 1,
            update: 1,
            delete: 1,
        }
    }
}

impl Mix {
    fn parse(value: &str) -> Self {
        let parts = value
            .split(',')
            .map(|part| {
                part.trim().parse::<usize>().unwrap_or_else(|_| {
                    panic!("--mix wants insert,update,delete: {value}")
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(parts.len(), 3, "--mix wants insert,update,delete");
        assert!(
            parts.iter().any(|weight| *weight > 0),
            "--mix needs a positive weight"
        );
        Self {
            insert: parts[0],
            update: parts[1],
            delete: parts[2],
        }
    }

    fn pick(&self, roll: usize) -> Operation {
        let total = self.insert + self.update + self.delete;
        let slot = roll % total;
        if slot < self.insert {
            Operation::Insert
        } else if slot < self.insert + self.update {
            Operation::Update
        } else {
            Operation::Delete
        }
    }
}

#[derive(Clone, Copy)]
enum Operation {
    Insert,
    Update,
    Delete,
}

struct Args {
    shapes: Vec<Shape>,
    rows: usize,
    change_ratio: Option<f64>,
    change_rows: Option<usize>,
    rounds: usize,
    warmup: usize,
    seed: u64,
    batch: usize,
    groups: usize,
    dim_rows: Option<usize>,
    mix: Mix,
    /// The fraction of mutations aimed at the non-fact side(s).
    secondary_change: f64,
    partitions: usize,
    commits_per_partition: usize,
    ops_per_commit: usize,
    scenario: String,
    hot_partition: usize,
    skew: f64,
    storage: Storage,
    format: PhysicalFormat,
    bucket: String,
    prefix: String,
    out: Option<String>,
    verify_every: usize,
    keep: bool,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            shapes: vec![Shape::Row, Shape::SumCount],
            rows: 100_000,
            change_ratio: Some(0.01),
            change_rows: None,
            rounds: 15,
            warmup: 2,
            seed: 42,
            batch: 8192,
            groups: 1_000,
            dim_rows: None,
            mix: Mix::default(),
            secondary_change: 0.2,
            partitions: 10,
            commits_per_partition: 20,
            ops_per_commit: 5,
            scenario: "append".to_string(),
            hot_partition: 0,
            skew: 0.8,
            storage: Storage::S3,
            format: PhysicalFormat::Parquet,
            bucket: "lakesoul-test-bucket".to_string(),
            prefix: "ivm-bench".to_string(),
            out: None,
            verify_every: 0,
            keep: false,
        }
    }
}

impl Args {
    fn parse() -> Self {
        let mut args = Args::default();
        let mut iter = std::env::args().skip(1);
        while let Some(flag) = iter.next() {
            let mut value = || {
                iter.next().unwrap_or_else(|| {
                    panic!("{flag} needs a value");
                })
            };
            match flag.as_str() {
                "--help" | "-h" => {
                    print_help();
                    std::process::exit(0);
                }
                "--shape" => {
                    let parsed = Shape::parse(&value()).unwrap_or_else(|| {
                        panic!("--shape must be row, sum_count, lookup, multi_join, top_k, both or all")
                    });
                    args.shapes = parsed;
                }
                "--rows" => args.rows = parse_num(&value()),
                "--change-ratio" => {
                    args.change_ratio = Some(parse_float(&value()));
                    args.change_rows = None;
                }
                "--change-rows" => {
                    args.change_rows = Some(parse_num(&value()));
                    args.change_ratio = None;
                }
                "--rounds" => args.rounds = parse_num(&value()),
                "--warmup" => args.warmup = parse_num(&value()),
                "--seed" => args.seed = parse_num(&value()) as u64,
                "--batch" => args.batch = parse_num(&value()),
                "--groups" => args.groups = parse_num(&value()),
                "--dim-rows" => args.dim_rows = Some(parse_num(&value())),
                "--mix" => args.mix = Mix::parse(&value()),
                "--secondary-change" => {
                    args.secondary_change = parse_float(&value()).clamp(0.0, 1.0)
                }
                "--partitions" => {
                    args.partitions = parse_num(&value()).max(1);
                }
                "--commits-per-partition" => {
                    args.commits_per_partition = parse_num(&value()).max(1);
                }
                "--ops-per-commit" => {
                    args.ops_per_commit = parse_num(&value()).max(1);
                }
                "--scenario" => {
                    args.scenario = value();
                    assert!(
                        matches!(
                            args.scenario.as_str(),
                            "noop" | "append" | "flip" | "deletepath" | "newpartition"
                        ),
                        "--scenario must be noop, append, flip, deletepath or newpartition"
                    );
                }
                "--hot-partition" => args.hot_partition = parse_num(&value()),
                "--skew" => args.skew = parse_float(&value()).clamp(0.0, 1.0),
                "--storage" => {
                    args.storage = match value().as_str() {
                        "local" => Storage::Local,
                        "s3" => Storage::S3,
                        other => panic!("--storage must be local or s3, got {other}"),
                    }
                }
                "--format" => {
                    args.format = match value().as_str() {
                        "parquet" => PhysicalFormat::Parquet,
                        "vortex" => PhysicalFormat::Vortex,
                        "vortex-compact" => PhysicalFormat::VortexCompact,
                        other => panic!(
                            "--format must be parquet, vortex or vortex-compact, got {other}"
                        ),
                    }
                }
                "--bucket" => args.bucket = value(),
                "--prefix" => args.prefix = value(),
                "--out" => args.out = Some(value()),
                "--verify-every" => args.verify_every = parse_num(&value()),
                "--keep" => args.keep = true,
                other => panic!("unknown argument {other} (use --help)"),
            }
        }
        assert!(args.rows > 0, "--rows must be positive");
        assert!(args.rounds > 0, "--rounds must be positive");
        assert!(args.batch > 0, "--batch must be positive");
        assert!(args.groups > 0, "--groups must be positive");
        args
    }

    fn change_rows(&self) -> usize {
        if let Some(rows) = self.change_rows {
            return rows.max(1);
        }
        let ratio = self.change_ratio.unwrap_or(0.01);
        ((self.rows as f64) * ratio).round().max(1.0) as usize
    }

    fn dim_rows(&self) -> usize {
        self.dim_rows.unwrap_or_else(|| (self.rows / 2).max(1))
    }
}

fn parse_num(value: &str) -> usize {
    value
        .parse::<usize>()
        .unwrap_or_else(|_| panic!("{value} is not a number"))
}

fn parse_float(value: &str) -> f64 {
    value
        .parse::<f64>()
        .unwrap_or_else(|_| panic!("{value} is not a number"))
}

fn print_help() {
    println!(
        "\
ivm_bench: incremental refresh vs a full recompute of the same statement

Usage: ivm_bench [OPTIONS]

  --shape <SHAPE>               row | sum_count | lookup | multi_join | top_k |
                                chain | partitioned | skew | pair_left | pair_full |
                                both (row+sum_count) | all (default both)
  --rows <N>                    fact rows to seed (default 100000)
  --change-ratio <F>            changed fraction per round (default 0.01)
  --change-rows <N>             absolute changed rows (overrides the ratio)
  --rounds <N>                  measured rounds (default 15)
  --warmup <N>                  warmup rounds, not measured (default 2)
  --seed <N>                    deterministic workload seed (default 42)
  --batch <N>                   source write batch size (default 8192)
  --groups <N>                  distinct groups in the fact (default 1000)
  --dim-rows <N>                dimension rows for lookup (default rows/2)
  --mix <I,U,D>                 insert,update,delete weights (default 1,1,1)
  --secondary-change <F>        mutations aimed at the non-fact side (default 0.2)
  --partitions <N>              range partitions for the partitioned shape (default 10);
                                partition count for the compaction shape
  --commits-per-partition <N>   snapshot commits per partition, compaction shape (default 20)
  --ops-per-commit <N>          file ops per commit, compaction shape (default 5)
  --scenario <S>                compaction delta per round: noop | append | flip |
                                deletepath | newpartition (default append)
  BENCH_BUCKETS=<N>             hash buckets for the compaction-shape view tables
                                (environment variable, default 4)
  --hot-partition <N>           the partition all partitioned changes hit (default 0)
  --skew <F>                    hot-group share for the skew shape (default 0.8)
  --storage <local|s3>          table storage (default s3)
  --format <parquet|vortex|vortex-compact>
                                data file format (default parquet)
  --bucket <NAME>               S3 bucket (default lakesoul-test-bucket)
  --prefix <PREFIX>             S3 key prefix (default ivm-bench)
  --out <FILE>                  write the CSV there instead of stdout
  --verify-every <N>            compare the two views every N rounds (0: end)
  --keep                        keep the tables when the run finishes
  -h, --help

Environment: LAKESOUL_PG_URL, LAKESOUL_PG_USERNAME, LAKESOUL_PG_PASSWORD and,
for S3, AWS_ENDPOINT, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION.
"
    );
}

/// One measured round of one shape.
struct RoundResult {
    shape: &'static str,
    round: usize,
    change_rows: usize,
    source_write_ms: f64,
    incr_ms: f64,
    full_ms: f64,
    incr_action: &'static str,
    full_action: &'static str,
    incr: IoDelta,
    full: IoDelta,
}

/// The IO counters a refresh moved, read from the installed recorder.
#[derive(Clone, Copy, Default)]
struct IoDelta {
    files_read: u64,
    rows_scanned: u64,
    rows_written: u64,
    mv_bytes_written: u64,
    object_store_bytes: u64,
}

/// A row of a source table (`k`, `g`, `v`).
#[derive(Clone)]
struct LiveRow {
    k: i64,
    g: String,
    v: i64,
}

/// One per-round mutation of one source.
struct Mutation {
    source: usize,
    row: (i64, String, i64, &'static str),
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    warn_missing_env(&args);
    // Capture the IO counters the refresh engine and the object store emit, so
    // every round reports what it actually read and wrote.
    let recorder = Arc::new(BenchMetrics::default());
    let _ = metrics::set_global_recorder(BenchRecorder {
        state: recorder.clone(),
    });

    let local_dir = match args.storage {
        Storage::Local => Some(tempfile::tempdir().map_err(|error| {
            rootcause::report!("creating the local temp dir: {error}")
        })?),
        Storage::S3 => None,
    };

    let mut results = Vec::new();
    for shape in &args.shapes {
        let mut shape_results =
            run_shape(*shape, &args, &recorder, local_dir.as_ref()).await?;
        results.append(&mut shape_results);
    }

    write_csv(&args, &results)?;
    summarize(&args, &results);
    Ok(())
}

fn warn_missing_env(args: &Args) {
    if matches!(args.storage, Storage::S3) {
        for key in ["AWS_ENDPOINT", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"] {
            if std::env::var(key).is_err() {
                eprintln!(
                    "warning: {key} is not set; S3 storage needs the endpoint and \
                     credentials the IO layer reads (see BENCH.md)"
                );
            }
        }
    }
}

/// Run one shape end to end and return its measured rounds.
async fn run_shape(
    shape: Shape,
    args: &Args,
    recorder: &Arc<BenchMetrics>,
    local_dir: Option<&tempfile::TempDir>,
) -> Result<Vec<RoundResult>> {
    if matches!(shape, Shape::Compaction) {
        return run_compaction_shape(args, recorder, local_dir).await;
    }
    let runtime = IvmRuntime::from_env().await?;
    runtime.init_schema().await?;
    let suffix = format!(
        "{}_{}",
        uuid::Uuid::new_v4().simple(),
        shape.name().replace('_', "")
    );
    let root = match (&args.storage, local_dir) {
        (Storage::Local, Some(dir)) => {
            format!("file://{}/{}", dir.path().display(), suffix)
        }
        (Storage::S3, _) => format!("s3://{}/{}/{}", args.bucket, args.prefix, suffix),
        (Storage::Local, None) => unreachable!("local storage needs a temp dir"),
    };

    let source_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let source_count = shape.source_count();
    let range_partitions = shape
        .range_partitions()
        .iter()
        .map(|column| column.to_string())
        .collect::<Vec<_>>();
    let mut schemas = Vec::with_capacity(source_count);
    let mut tables = Vec::with_capacity(source_count);
    let mut lives: Vec<Vec<LiveRow>> = vec![Vec::new(); source_count];
    let mut next_keys = vec![1i64; source_count];
    let mut rng = Lcg::new(args.seed ^ shape.name().len() as u64);
    let load_start = Instant::now();
    for source in 0..source_count {
        let name = format!("ivm_bench_{suffix}_s{source}");
        let mut options = IvmTableOptions::new(
            name,
            format!("{root}/s{source}"),
            source_schema.clone(),
        )
        .with_primary_keys(vec!["k".to_string()])
        .with_cdc_column(CHANGE_COLUMN)
        .with_file_format(args.format);
        if !range_partitions.is_empty() {
            options = options.with_range_partition_columns(range_partitions.clone());
        }
        let table = runtime.create_table(options).await?;
        let rows = seed_rows(shape, source, args);
        let mut batch_rows = Vec::with_capacity(rows.min(args.batch));
        let mut written = 0;
        let mut key = 1i64;
        while written < rows {
            let count = args.batch.min(rows - written);
            for _ in 0..count {
                let group = initial_group(shape, key, args, &mut rng);
                let value = rng.value();
                batch_rows.push((key, group.clone(), value, "insert"));
                lives[source].push(LiveRow {
                    k: key,
                    g: group,
                    v: value,
                });
                key += 1;
            }
            table
                .append_batch(runtime.client(), batch(&source_schema, &batch_rows))
                .await?;
            batch_rows.clear();
            written += count;
        }
        next_keys[source] = key;
        schemas.push(source_schema.clone());
        tables.push(table);
    }
    println!(
        "shape={} storage={} rows={} groups={} change_rows={} rounds={} warmup={} \
         loaded_in={:.1}ms",
        shape.name(),
        match args.storage {
            Storage::Local => "local",
            Storage::S3 => "s3",
        },
        args.rows,
        args.groups,
        args.change_rows(),
        args.rounds,
        args.warmup,
        ms(load_start.elapsed()),
    );

    // One MV layout per step: step 0 reads the sources, a chain's step 1 reads
    // step 0's view.
    let mut step_schemas: Vec<SchemaRef> = Vec::new();
    for step in 0..shape.steps() {
        let schema = shape.mv_schema(&schemas, step, step_schemas.last())?;
        step_schemas.push(schema);
    }
    let mut incremental_views: Vec<IvmTable> = Vec::new();
    let mut full_views: Vec<IvmTable> = Vec::new();
    for (step, schema) in step_schemas.iter().enumerate() {
        let tag = if shape.steps() == 1 {
            String::new()
        } else {
            format!("_s{step}")
        };
        for (side, suffix_name) in [("mv", "inc"), ("full", "full")] {
            let mut options = IvmTableOptions::new(
                format!("ivm_bench_{suffix}_{suffix_name}{tag}"),
                format!("{root}/{suffix_name}{tag}"),
                schema.clone(),
            )
            .with_primary_keys(shape.mv_primary_keys(step))
            .with_file_format(args.format);
            if !range_partitions.is_empty() {
                options = options.with_range_partition_columns(range_partitions.clone());
            }
            let table = runtime.create_table(options).await?;
            match side {
                "mv" => incremental_views.push(table),
                _ => full_views.push(table),
            }
        }
    }

    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let source_names = tables
        .iter()
        .map(|table| table.table_name.clone())
        .collect::<Vec<_>>();
    let mut incremental_selects = Vec::with_capacity(shape.steps());
    let mut full_selects = Vec::with_capacity(shape.steps());
    for step in 0..shape.steps() {
        let incremental_names = if step == 0 {
            source_names.clone()
        } else {
            vec![incremental_views[step - 1].table_name.clone()]
        };
        let full_names = if step == 0 {
            source_names.clone()
        } else {
            vec![full_views[step - 1].table_name.clone()]
        };
        incremental_selects.push(shape.select(step, &incremental_names));
        full_selects.push(shape.select(step, &full_names));
    }

    // Bootstrap both chains step by step.
    for step in 0..shape.steps() {
        let incremental = executor
            .execute(&format!(
                "INSERT INTO {} {}",
                incremental_views[step].table_name, incremental_selects[step]
            ))
            .await?;
        assert_eq!(incremental.action.label(), "bootstrap");
        let full = executor
            .execute(&format!(
                "INSERT INTO {} {}",
                full_views[step].table_name, full_selects[step]
            ))
            .await?;
        assert_eq!(full.action.label(), "bootstrap");
    }
    println!("bootstrapped {} ({} step(s))", shape.name(), shape.steps());

    let change_rows = args.change_rows();
    let mut results: Vec<RoundResult> = Vec::new();
    let total_rounds = args.warmup + args.rounds;
    for round in 0..total_rounds {
        let mutations = plan_mutations(
            shape,
            &mut lives,
            &mut next_keys,
            change_rows,
            args,
            &mut rng,
        );
        let write_start = Instant::now();
        let mut per_source: Vec<Vec<(i64, String, i64, &'static str)>> =
            vec![Vec::new(); source_count];
        let mut applied = 0usize;
        for mutation in mutations {
            per_source[mutation.source].push(mutation.row);
        }
        for (source, rows) in per_source.iter_mut().enumerate() {
            if rows.is_empty() {
                continue;
            }
            tables[source]
                .append_batch(runtime.client(), batch(&source_schema, rows))
                .await?;
            applied += rows.len();
        }
        let source_write_ms = ms(write_start.elapsed());

        let before = recorder.snapshot();
        let incr_start = Instant::now();
        for step in 0..shape.steps() {
            let execution = executor
                .execute(&format!(
                    "INSERT INTO {} {}",
                    incremental_views[step].table_name, incremental_selects[step]
                ))
                .await?;
            assert_eq!(
                execution.action.label(),
                "incremental",
                "round {round} {} step {step} did not refresh incrementally",
                shape.name()
            );
        }
        let incr_ms = ms(incr_start.elapsed());
        let incr_io = io_delta(&before, &recorder.snapshot());
        let before = recorder.snapshot();
        let full_start = Instant::now();
        for step in 0..shape.steps() {
            let execution = executor
                .execute(&format!(
                    "INSERT OVERWRITE {} {}",
                    full_views[step].table_name, full_selects[step]
                ))
                .await?;
            assert_eq!(
                execution.action.label(),
                "overwrite",
                "round {round} {} step {step} did not recompute in full",
                shape.name()
            );
        }
        let full_ms = ms(full_start.elapsed());
        let full_io = io_delta(&before, &recorder.snapshot());
        if round >= args.warmup {
            results.push(RoundResult {
                shape: shape.name(),
                round,
                change_rows: applied,
                source_write_ms,
                incr_ms,
                full_ms,
                incr_action: "incremental",
                full_action: "overwrite",
                incr: incr_io,
                full: full_io,
            });
        }

        let verify = args.verify_every > 0 && (round + 1) % args.verify_every == 0
            || (args.verify_every == 0 && round + 1 == total_rounds);
        if verify {
            let last = shape.steps() - 1;
            verify_views(runtime, shape, &incremental_views[last], &full_views[last])
                .await?;
        }
        if round >= args.warmup
            && let Some(result) = results.iter().find(|result| result.round == round)
        {
            println!(
                "round {} shape={} change_rows={} incr={} full={} speedup={:.1}x \
                 incr_rows={} incr_written={}",
                round,
                shape.name(),
                result.change_rows,
                format_ms(result.incr_ms),
                format_ms(result.full_ms),
                speedup(result.incr_ms, result.full_ms),
                result.incr.rows_scanned,
                result.incr.rows_written,
            );
        }
    }

    if !args.keep {
        for table in &tables {
            drop_table(runtime, table).await;
        }
        for table in incremental_views.iter().chain(full_views.iter()) {
            drop_table(runtime, table).await;
        }
    } else {
        println!("kept the tables under {root}");
    }
    Ok(results)
}

/// The initial group of a seeded row.
fn initial_group(shape: Shape, key: i64, args: &Args, rng: &mut Lcg) -> String {
    match shape {
        Shape::Partitioned => format!("g{}", key % args.partitions as i64),
        Shape::Skew => {
            if rng.fraction() < args.skew {
                "g_hot".to_string()
            } else {
                format!("g{}", rng.index(args.groups))
            }
        }
        _ => format!("g{}", key % args.groups as i64),
    }
}

/// The group a newly inserted row takes.
fn insert_group(shape: Shape, key: i64, args: &Args, rng: &mut Lcg) -> String {
    match shape {
        Shape::Partitioned => {
            format!("g{}", args.hot_partition % args.partitions)
        }
        Shape::Skew => {
            if rng.fraction() < args.skew {
                "g_hot".to_string()
            } else {
                format!("g{}", rng.index(args.groups))
            }
        }
        _ => format!("g{}", key % args.groups as i64),
    }
}

/// The live row an update/delete targets.  The partitioned shape keeps every
/// change in the hot partition.
fn pick_live(shape: Shape, live: &[LiveRow], args: &Args, rng: &mut Lcg) -> usize {
    if shape == Shape::Partitioned {
        let hot = format!("g{}", args.hot_partition % args.partitions);
        for _ in 0..32 {
            let position = rng.index(live.len());
            if live[position].g == hot {
                return position;
            }
        }
    }
    rng.index(live.len())
}

async fn drop_table(runtime: &IvmRuntime, table: &IvmTable) {
    runtime
        .client()
        .drop_table(&table.table_name, &table.namespace)
        .await
        .ok();
}

/// The number of rows seeded into one source of a shape.
fn seed_rows(shape: Shape, source: usize, args: &Args) -> usize {
    if matches!(shape, Shape::Lookup | Shape::PairLeft | Shape::PairFull) && source == 1 {
        args.dim_rows()
    } else {
        args.rows
    }
}

fn batch(schema: &SchemaRef, rows: &[(i64, String, i64, &str)]) -> RecordBatch {
    let key = Int64Array::from(rows.iter().map(|row| row.0).collect::<Vec<_>>());
    let group =
        StringArray::from(rows.iter().map(|row| row.1.clone()).collect::<Vec<_>>());
    let value = Int64Array::from(rows.iter().map(|row| row.2).collect::<Vec<_>>());
    let change = StringArray::from(rows.iter().map(|row| row.3).collect::<Vec<_>>());
    RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(key),
            Arc::new(group),
            Arc::new(value),
            Arc::new(change),
        ],
    )
    .expect("source batch")
}

/// Plan one round of mutations over the sources.
///
/// Inserts into a multi-join replicate to every source (a new key only joins
/// when all sides have it); the other shapes insert into one source.
fn plan_mutations(
    shape: Shape,
    lives: &mut [Vec<LiveRow>],
    next_keys: &mut [i64],
    change_rows: usize,
    args: &Args,
    rng: &mut Lcg,
) -> Vec<Mutation> {
    let mut mutations = Vec::with_capacity(change_rows);
    for index in 0..change_rows {
        let target = if lives.len() == 1 {
            0
        } else if rng.fraction() < args.secondary_change {
            let secondary = lives.len() - 1;
            1 + rng.index(secondary)
        } else {
            0
        };
        let operation = args.mix.pick(rng.index(1000) + index);
        let operation = match (shape, target, operation) {
            // A dimension row with a new key never matches the fact side.
            (Shape::Lookup, 1, Operation::Insert) => Operation::Update,
            (_, _, Operation::Insert) if shape == Shape::MultiJoin => {
                // Replicate the new key to every source.
                let key = next_keys[0];
                for source in 0..lives.len() {
                    next_keys[source] += 1;
                    let value = rng.value();
                    let group = insert_group(shape, key, args, rng);
                    lives[source].push(LiveRow {
                        k: key,
                        g: group.clone(),
                        v: value,
                    });
                    mutations.push(Mutation {
                        source,
                        row: (key, group, value, "insert"),
                    });
                }
                continue;
            }
            (_, _, Operation::Insert) => Operation::Insert,
            (_, _, Operation::Update) if lives[target].is_empty() => Operation::Insert,
            (_, _, Operation::Delete) if lives[target].is_empty() => Operation::Insert,
            (_, _, operation) => operation,
        };
        match operation {
            Operation::Insert => {
                let key = next_keys[target];
                next_keys[target] += 1;
                let group = insert_group(shape, key, args, rng);
                let value = rng.value();
                lives[target].push(LiveRow {
                    k: key,
                    g: group.clone(),
                    v: value,
                });
                mutations.push(Mutation {
                    source: target,
                    row: (key, group, value, "insert"),
                });
            }
            Operation::Update => {
                let position = pick_live(shape, &lives[target], args, rng);
                let value = rng.value();
                lives[target][position].v = value;
                let live = &lives[target][position];
                mutations.push(Mutation {
                    source: target,
                    row: (live.k, live.g.clone(), value, "insert"),
                });
            }
            Operation::Delete => {
                let position = pick_live(shape, &lives[target], args, rng);
                let live = lives[target].swap_remove(position);
                mutations.push(Mutation {
                    source: target,
                    row: (live.k, live.g, live.v, "delete"),
                });
            }
        }
    }
    mutations
}

async fn verify_views(
    runtime: &IvmRuntime,
    shape: Shape,
    incremental: &IvmTable,
    full: &IvmTable,
) -> Result<()> {
    let context = SessionContext::new();
    let incremental_rows = read_visible(runtime, &context, incremental, shape).await?;
    let full_rows = read_visible(runtime, &context, full, shape).await?;
    if incremental_rows != full_rows {
        let missing = full_rows.iter().find(|row| !incremental_rows.contains(row));
        let extra = incremental_rows.iter().find(|row| !full_rows.contains(row));
        panic!(
            "{}: the incremental and full views differ (incr={} full={} missing={missing:?} extra={extra:?})",
            shape.name(),
            incremental_rows.len(),
            full_rows.len()
        );
    }
    Ok(())
}

async fn read_visible(
    runtime: &IvmRuntime,
    context: &SessionContext,
    table: &IvmTable,
    shape: Shape,
) -> Result<Vec<Vec<String>>> {
    let provider = runtime.table_provider(table);
    context
        .register_table(table.table_name.as_str(), Arc::new(provider))
        .map_err(|error| {
            rootcause::report!("registering {}: {error}", table.table_name)
        })?;
    let frame = context
        .sql(&format!(
            "SELECT {} FROM {}",
            shape.output_columns(),
            table.table_name
        ))
        .await
        .map_err(|error| rootcause::report!("reading {}: {error}", table.table_name))?;
    let batches = frame
        .collect()
        .await
        .map_err(|error| rootcause::report!("reading {}: {error}", table.table_name))?;
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let mut values = Vec::with_capacity(batch.num_columns());
            for column in batch.columns() {
                values.push(
                    arrow::util::display::array_value_to_string(column, row).map_err(
                        |error| rootcause::report!("displaying a row: {error}"),
                    )?,
                );
            }
            rows.push(values);
        }
    }
    rows.sort();
    Ok(rows)
}

fn write_csv(args: &Args, results: &[RoundResult]) -> Result<()> {
    let mut csv = String::from(
        "shape,round,change_rows,source_write_ms,incr_ms,full_ms,speedup,\
         incr_files,incr_rows_scanned,incr_rows_written,incr_mv_bytes,\
         incr_io_bytes,full_files,full_rows_scanned,full_rows_written,\
         full_mv_bytes,full_io_bytes,incr_action,full_action\n",
    );
    for result in results {
        csv.push_str(&format!(
            "{},{},{},{:.3},{:.3},{:.3},{:.2},{},{},{},{},{},{},{},{},{},{},\
             {},{}\n",
            result.shape,
            result.round,
            result.change_rows,
            result.source_write_ms,
            result.incr_ms,
            result.full_ms,
            speedup(result.incr_ms, result.full_ms),
            result.incr.files_read,
            result.incr.rows_scanned,
            result.incr.rows_written,
            result.incr.mv_bytes_written,
            result.incr.object_store_bytes,
            result.full.files_read,
            result.full.rows_scanned,
            result.full.rows_written,
            result.full.mv_bytes_written,
            result.full.object_store_bytes,
            result.incr_action,
            result.full_action,
        ));
    }
    match &args.out {
        Some(path) => {
            std::fs::write(path, csv)
                .map_err(|error| rootcause::report!("writing {path}: {error}"))?;
            println!("csv written to {path}");
        }
        None => print!("{csv}"),
    }
    Ok(())
}

fn summarize(args: &Args, results: &[RoundResult]) {
    println!();
    println!(
        "shape      rows      groups    change    incr_p50   full_p50   speedup  \
         incr_p95   full_p95   incr_rows  incr_written full_rows  full_written"
    );
    for shape in &args.shapes {
        let pick = |shape: &Shape| {
            results
                .iter()
                .filter(|result| result.shape == shape.name())
                .collect::<Vec<_>>()
        };
        let values = pick(shape);
        if values.is_empty() {
            continue;
        }
        let collect = |field: fn(&RoundResult) -> f64| {
            values
                .iter()
                .map(|result| field(result))
                .collect::<Vec<_>>()
        };
        let incr = percentile(&collect(|result| result.incr_ms), 0.50);
        let full = percentile(&collect(|result| result.full_ms), 0.50);
        let incr_p95 = percentile(&collect(|result| result.incr_ms), 0.95);
        let full_p95 = percentile(&collect(|result| result.full_ms), 0.95);
        let mean = |pick: fn(&RoundResult) -> u64| {
            values.iter().map(|result| pick(result)).sum::<u64>() / values.len() as u64
        };
        println!(
            "{:<10} {:<9} {:<9} {:<9} {:<10} {:<10} {:<8} {:<10} {:<10} \
             {:<10} {:<12} {:<10} {:<12}",
            shape.name(),
            args.rows,
            args.groups,
            args.change_rows(),
            format_ms(incr),
            format_ms(full),
            format!("{:.1}x", speedup(incr, full)),
            format_ms(incr_p95),
            format_ms(full_p95),
            mean(|result| result.incr.rows_scanned),
            mean(|result| result.incr.rows_written),
            mean(|result| result.full.rows_scanned),
            mean(|result| result.full.rows_written),
        );
    }
}

fn percentile(values: &[f64], percentile: f64) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let index = ((sorted.len() as f64) * percentile).ceil() as usize;
    sorted[index.saturating_sub(1).min(sorted.len() - 1)]
}

fn speedup(incr_ms: f64, full_ms: f64) -> f64 {
    if incr_ms <= 0.0 {
        f64::INFINITY
    } else {
        full_ms / incr_ms
    }
}

fn format_ms(value: f64) -> String {
    format!("{value:.1}ms")
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}

/// A small deterministic generator, so runs are reproducible.
struct Lcg(u64);

impl Lcg {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(6364136223846793005).wrapping_add(1))
    }

    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 16
    }

    fn value(&mut self) -> i64 {
        (self.next() % 1_000) as i64
    }

    fn index(&mut self, len: usize) -> usize {
        (self.next() % len.max(1) as u64) as usize
    }

    /// A uniform value in `[0, 1)`.
    fn fraction(&mut self) -> f64 {
        (self.next() % 1_000) as f64 / 1_000.0
    }
}

/// The counters the global recorder collected, keyed by `name{label=value}`.
#[derive(Default)]
struct BenchMetrics {
    counters: Mutex<BTreeMap<String, u64>>,
}

impl BenchMetrics {
    fn snapshot(&self) -> BTreeMap<String, u64> {
        self.counters.lock().unwrap().clone()
    }
}

fn metric_key(key: &Key) -> String {
    let mut labels = key
        .labels()
        .map(|label| format!("{}={}", label.key(), label.value()))
        .collect::<Vec<_>>();
    labels.sort();
    format!("{}{{{}}}", key.name(), labels.join(","))
}

struct BenchCounter {
    state: Arc<BenchMetrics>,
    key: String,
}

impl metrics::CounterFn for BenchCounter {
    fn increment(&self, value: u64) {
        *self
            .state
            .counters
            .lock()
            .unwrap()
            .entry(self.key.clone())
            .or_default() += value;
    }

    fn absolute(&self, value: u64) {
        self.state
            .counters
            .lock()
            .unwrap()
            .insert(self.key.clone(), value);
    }
}

struct BenchRecorder {
    state: Arc<BenchMetrics>,
}

impl Recorder for BenchRecorder {
    fn describe_counter(
        &self,
        _key: KeyName,
        _unit: Option<Unit>,
        _description: SharedString,
    ) {
    }
    fn describe_gauge(
        &self,
        _key: KeyName,
        _unit: Option<Unit>,
        _description: SharedString,
    ) {
    }
    fn describe_histogram(
        &self,
        _key: KeyName,
        _unit: Option<Unit>,
        _description: SharedString,
    ) {
    }

    fn register_counter(&self, key: &Key, _metadata: &Metadata<'_>) -> Counter {
        Counter::from_arc(Arc::new(BenchCounter {
            state: self.state.clone(),
            key: metric_key(key),
        }))
    }

    fn register_gauge(&self, _key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        Gauge::noop()
    }

    fn register_histogram(&self, _key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        Histogram::noop()
    }
}

/// The IO counters one `execute` moved.
fn io_delta(before: &BTreeMap<String, u64>, after: &BTreeMap<String, u64>) -> IoDelta {
    IoDelta {
        files_read: counter_delta(before, after, "lakesoul_ivm_refresh_files_read"),
        rows_scanned: counter_delta(before, after, "lakesoul_ivm_refresh_rows_scanned"),
        rows_written: counter_delta(before, after, "lakesoul_ivm_mv_rows_written"),
        mv_bytes_written: counter_delta(before, after, "lakesoul_ivm_mv_bytes_written"),
        object_store_bytes: counter_delta(
            before,
            after,
            "lakesoul_object_store_bytes_total",
        ),
    }
}

fn counter_delta(
    before: &BTreeMap<String, u64>,
    after: &BTreeMap<String, u64>,
    name: &str,
) -> u64 {
    let prefix = format!("{name}{{");
    after
        .iter()
        .filter(|(key, _)| key.starts_with(&prefix))
        .map(|(key, value)| value.saturating_sub(*before.get(key).unwrap_or(&0)))
        .sum()
}

// ---------------------------------------------------------------------------
// Compaction discovery chain shape
//
// Synthetic mirror tables (partition_info / data_commit_info / table_info)
// feed the coordinator's nine discovery views. Seeding is P partitions x H
// commits x K ops; each round applies one scenario delta to one partition
// and times a refresh of the active statement (upstream chain included).
// The full baseline is the phase-1 plain-SQL replay over the mirror.
// ---------------------------------------------------------------------------

#[derive(Clone, Deserialize)]
struct BenchFileOp {
    path: String,
    file_op: String,
    size: Option<i64>,
    file_exist_cols: Option<String>,
}

use serde::Deserialize;

/// Register bench-local copies of the coordinator's mirror UDFs.
fn register_bench_mirror_udfs(ctx: &SessionContext) {
    use arrow::array::{Array, StringArray};
    use datafusion::common::{ScalarValue, scalar::ScalarStructBuilder};
    use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
    // mirror_snapshot_refs: JSON uuid array -> List<Struct<commit_pos, commit_id>>
    {
        let fields = vec![
            Field::new("commit_pos", DataType::Int64, true),
            Field::new("commit_id", DataType::Utf8, true),
        ];
        let item = DataType::Struct(fields.clone().into());
        let ty = DataType::new_list(item.clone(), true);
        ctx.register_udf(create_udf(
            "mirror_snapshot_refs",
            vec![DataType::Utf8],
            ty.clone(),
            Volatility::Immutable,
            Arc::new(move |args| {
                let input = args[0].clone().into_array_of_size(match &args[0] {
                    ColumnarValue::Array(a) => a.len(),
                    ColumnarValue::Scalar(_) => 1,
                })?;
                let strings =
                    input
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or_else(|| {
                            datafusion::common::DataFusionError::Execution(
                                "expected text".into(),
                            )
                        })?;
                let mut lists = Vec::with_capacity(strings.len());
                for json in strings.iter() {
                    let ids: Vec<String> =
                        serde_json::from_str(json.ok_or_else(|| {
                            datafusion::common::DataFusionError::Execution("NULL".into())
                        })?)
                        .map_err(|e| {
                            datafusion::common::DataFusionError::Execution(e.to_string())
                        })?;
                    let structs = ids
                        .into_iter()
                        .enumerate()
                        .map(|(pos, id)| {
                            ScalarStructBuilder::new()
                                .with_scalar(
                                    fields[0].clone(),
                                    ScalarValue::Int64(Some(pos as i64)),
                                )
                                .with_scalar(
                                    fields[1].clone(),
                                    ScalarValue::Utf8(Some(id)),
                                )
                                .build()
                        })
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    lists.push(ScalarValue::List(ScalarValue::new_list_nullable(
                        &structs, &item,
                    )));
                }
                match &args[0] {
                    ColumnarValue::Scalar(_) => {
                        Ok(ColumnarValue::Scalar(lists.remove(0)))
                    }
                    _ if lists.is_empty() => {
                        Ok(ColumnarValue::Array(arrow::array::new_empty_array(&ty)))
                    }
                    _ => Ok(ColumnarValue::Array(ScalarValue::iter_to_array(lists)?)),
                }
            }),
        ));
    }
    // mirror_file_ops: JSON op array -> List<Struct<op_pos,path,file_op,size,file_exist_cols>>
    {
        let fields = vec![
            Field::new("op_pos", DataType::Int64, true),
            Field::new("path", DataType::Utf8, true),
            Field::new("file_op", DataType::Utf8, true),
            Field::new("size", DataType::Int64, true),
            Field::new("file_exist_cols", DataType::Utf8, true),
        ];
        let item = DataType::Struct(fields.clone().into());
        let ty = DataType::new_list(item.clone(), true);
        ctx.register_udf(create_udf(
            "mirror_file_ops",
            vec![DataType::Utf8],
            ty.clone(),
            Volatility::Immutable,
            Arc::new(move |args| {
                let input = args[0].clone().into_array_of_size(match &args[0] {
                    ColumnarValue::Array(a) => a.len(),
                    ColumnarValue::Scalar(_) => 1,
                })?;
                let strings =
                    input
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or_else(|| {
                            datafusion::common::DataFusionError::Execution(
                                "expected text".into(),
                            )
                        })?;
                let mut lists = Vec::with_capacity(strings.len());
                for json in strings.iter() {
                    let ops: Vec<BenchFileOp> =
                        serde_json::from_str(json.ok_or_else(|| {
                            datafusion::common::DataFusionError::Execution("NULL".into())
                        })?)
                        .map_err(|e| {
                            datafusion::common::DataFusionError::Execution(e.to_string())
                        })?;
                    let structs = ops
                        .into_iter()
                        .enumerate()
                        .map(|(pos, op)| {
                            ScalarStructBuilder::new()
                                .with_scalar(
                                    fields[0].clone(),
                                    ScalarValue::Int64(Some(pos as i64)),
                                )
                                .with_scalar(
                                    fields[1].clone(),
                                    ScalarValue::Utf8(Some(op.path)),
                                )
                                .with_scalar(
                                    fields[2].clone(),
                                    ScalarValue::Utf8(Some(op.file_op)),
                                )
                                .with_scalar(
                                    fields[3].clone(),
                                    ScalarValue::Int64(op.size),
                                )
                                .with_scalar(
                                    fields[4].clone(),
                                    ScalarValue::Utf8(op.file_exist_cols),
                                )
                                .build()
                        })
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    lists.push(ScalarValue::List(ScalarValue::new_list_nullable(
                        &structs, &item,
                    )));
                }
                match &args[0] {
                    ColumnarValue::Scalar(_) => {
                        Ok(ColumnarValue::Scalar(lists.remove(0)))
                    }
                    _ if lists.is_empty() => {
                        Ok(ColumnarValue::Array(arrow::array::new_empty_array(&ty)))
                    }
                    _ => Ok(ColumnarValue::Array(ScalarValue::iter_to_array(lists)?)),
                }
            }),
        ));
    }
}

struct BenchDiscoveryFactory {
    config: SessionConfig,
    registrations: Arc<Mutex<Vec<(String, Arc<dyn datafusion::catalog::TableProvider>)>>>,
}

impl lakesoul_ivm::config::IvmSessionFactory for BenchDiscoveryFactory {
    fn create(&self) -> Result<SessionContext> {
        let context = SessionContext::new_with_config(self.config.clone());
        register_bench_mirror_udfs(&context);
        for (name, provider) in self.registrations.lock().unwrap().iter() {
            context
                .register_table(name.as_str(), provider.clone())
                .map_err(|error| rootcause::report!("register {name}: {error}"))?;
        }
        Ok(lakesoul_ivm::install_keyed_lookup_planner(context))
    }
}

fn bench_commit_id(seed: u64, partition: usize, seq: u64) -> String {
    uuid::Uuid::from_u128(
        ((seed as u128) << 96) | ((partition as u128) << 40) | (seq as u128),
    )
    .to_string()
}

fn bench_file_path(partition: usize, seq: u64, j: usize) -> String {
    format!("data/p{partition}/f{seq}_{j}_000{}.parquet", j % 4)
}

fn bench_ops_json(ops: &[(String, &str, i64)]) -> String {
    serde_json::to_string(
        &ops.iter()
            .map(|(path, op, size)| {
                serde_json::json!({
                    "path": path, "file_op": op, "size": size, "file_exist_cols": "id"
                })
            })
            .collect::<Vec<_>>(),
    )
    .unwrap()
}

async fn epoch_durations(
    runtime: &IvmRuntime,
    since_ms: i64,
    labels: &BTreeMap<String, String>,
) -> Vec<(String, i64)> {
    let pool = runtime.client().pooled_client().lock().await.clone();
    let conn = match pool.get(lakesoul_metadata::QueryType::RO).await {
        Ok(conn) => conn,
        Err(_) => return Vec::new(),
    };
    let rows = match conn
        .query(
            "SELECT view_id, committed_at - created_at FROM ivm.epochs \
             WHERE created_at >= $1 AND committed_at IS NOT NULL ORDER BY created_at",
            &[&since_ms],
        )
        .await
    {
        Ok(rows) => rows,
        Err(_) => return Vec::new(),
    };
    rows.iter()
        .map(|row| {
            let view_id: String = row.get(0);
            let label = labels
                .get(&view_id)
                .cloned()
                .unwrap_or_else(|| "derived".to_string());
            (label, row.get::<_, i64>(1))
        })
        .collect()
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

async fn run_compaction_shape(
    args: &Args,
    recorder: &Arc<BenchMetrics>,
    local_dir: Option<&tempfile::TempDir>,
) -> Result<Vec<RoundResult>> {
    use arrow::array::{BooleanArray, Int64Array, StringArray};

    let suffix = format!(
        "{}_{}",
        uuid::Uuid::new_v4().simple(),
        Shape::Compaction.name()
    );
    let root = match (&args.storage, local_dir) {
        (Storage::Local, Some(dir)) => {
            format!("file://{}/{}", dir.path().display(), suffix)
        }
        (Storage::S3, _) => format!("s3://{}/{}/{}", args.bucket, args.prefix, suffix),
        (Storage::Local, None) => unreachable!("local storage needs a temp dir"),
    };

    let mut session_config = SessionConfig::new();
    session_config
        .options_mut()
        .sql_parser
        .enable_ident_normalization = false;
    let session = SessionContext::new_with_config(session_config);
    register_bench_mirror_udfs(&session);
    let registrations: Arc<
        Mutex<Vec<(String, Arc<dyn datafusion::catalog::TableProvider>)>>,
    > = Arc::new(Mutex::new(Vec::new()));
    let config = IvmRuntimeConfig::from_session(&session).with_session_factory(Arc::new(
        BenchDiscoveryFactory {
            config: session.copied_config(),
            registrations: registrations.clone(),
        },
    ));
    let runtime = Arc::new(IvmRuntime::from_env_with_config(config).await?);
    runtime.init_schema().await?;

    let nn = |name: &str, ty: DataType| Field::new(name, ty, false);
    let opt = |name: &str, ty: DataType| Field::new(name, ty, true);
    let partition_schema = Arc::new(Schema::new(vec![
        nn("table_id", DataType::Utf8),
        nn("partition_desc", DataType::Utf8),
        nn("version", DataType::Int32),
        opt("commit_op", DataType::Utf8),
        opt("timestamp", DataType::Int64),
        opt("snapshot", DataType::Utf8),
        opt("expression", DataType::Utf8),
        opt("domain", DataType::Utf8),
        nn("pinned", DataType::Boolean),
        opt(IVM_ROW_KINDS_COLUMN, DataType::Utf8),
    ]));
    let commits_schema = Arc::new(Schema::new(vec![
        nn("table_id", DataType::Utf8),
        nn("partition_desc", DataType::Utf8),
        nn("commit_id", DataType::Utf8),
        opt("file_ops", DataType::Utf8),
        opt("commit_op", DataType::Utf8),
        opt("committed", DataType::Boolean),
        opt("timestamp", DataType::Int64),
        opt("domain", DataType::Utf8),
        nn("pinned", DataType::Boolean),
        opt(IVM_ROW_KINDS_COLUMN, DataType::Utf8),
    ]));
    let table_info_schema = Arc::new(Schema::new(vec![
        nn("table_id", DataType::Utf8),
        opt("table_namespace", DataType::Utf8),
        opt("table_name", DataType::Utf8),
        opt("table_path", DataType::Utf8),
        opt("table_schema", DataType::Utf8),
        opt("properties", DataType::Utf8),
        opt("partitions", DataType::Utf8),
        opt("domain", DataType::Utf8),
        opt("table_schema_arrow_ipc", DataType::Binary),
        opt("table_schema_arrow_ipc_json_hash", DataType::Utf8),
        opt("creator", DataType::Utf8),
        opt(IVM_ROW_KINDS_COLUMN, DataType::Utf8),
    ]));

    let name = |short: &str| format!("ivm_bench_{suffix}_{short}");
    let mut sources: Vec<IvmTable> = Vec::new();
    for (short, schema, pk) in [
        (
            "partition_info",
            partition_schema.clone(),
            vec!["table_id", "partition_desc", "version"],
        ),
        (
            "data_commit_info",
            commits_schema.clone(),
            vec!["table_id", "partition_desc", "commit_id"],
        ),
        ("table_info", table_info_schema.clone(), vec!["table_id"]),
    ] {
        sources.push(
            runtime
                .create_table(
                    IvmTableOptions::new(name(short), format!("{root}/{short}"), schema)
                        .with_primary_keys(pk.iter().map(|s| s.to_string()).collect())
                        .with_cdc_column(IVM_ROW_KINDS_COLUMN)
                        .with_file_format(args.format),
                )
                .await?,
        );
    }
    let (partition_info_t, commits_t, table_info_t) =
        (&sources[0], &sources[1], &sources[2]);
    let [pname, cname, _tname] = [
        partition_info_t.table_name.clone(),
        commits_t.table_name.clone(),
        table_info_t.table_name.clone(),
    ];

    let with_bookkeeping = |schema: &Schema| {
        let mut fields: Vec<_> = schema.fields().iter().cloned().collect();
        if !fields.iter().any(|f| f.name() == IVM_ROW_KINDS_COLUMN) {
            fields.push(Arc::new(Field::new(
                IVM_ROW_KINDS_COLUMN,
                DataType::Utf8,
                false,
            )));
        }
        if !fields.iter().any(|f| f.name() == IVM_EPOCH_COLUMN) {
            fields.push(Arc::new(Field::new(
                IVM_EPOCH_COLUMN,
                DataType::Int64,
                false,
            )));
        }
        Arc::new(Schema::new(fields))
    };
    let heads_schema = {
        let projected = Schema::new(
            [
                "table_id",
                "partition_desc",
                "version",
                "commit_op",
                "timestamp",
                "snapshot",
                "expression",
                "domain",
                "pinned",
            ]
            .iter()
            .map(|n| {
                partition_schema
                    .field_with_name(n)
                    .map(|f| Arc::new(f.clone()))
                    .unwrap_or_else(|_| Arc::new(Field::new(*n, DataType::Utf8, true)))
            })
            .collect::<Vec<_>>(),
        );
        with_bookkeeping(&projected)
    };
    let refs_schema = fanout_mv_schema_for(
        &heads_schema,
        &["table_id".to_string(), "partition_desc".to_string()],
        &[],
        &[
            ("commit_pos".to_string(), DataType::Int64),
            ("commit_id".to_string(), DataType::Utf8),
        ],
    )?;
    let ops_raw_schema = fanout_mv_schema_for(
        &commits_schema,
        &[
            "table_id".to_string(),
            "partition_desc".to_string(),
            "commit_id".to_string(),
        ],
        &["timestamp".to_string()],
        &[
            ("op_pos".to_string(), DataType::Int64),
            ("path".to_string(), DataType::Utf8),
            ("file_op".to_string(), DataType::Utf8),
            ("size".to_string(), DataType::Int64),
            ("file_exist_cols".to_string(), DataType::Utf8),
        ],
    )?;
    let ops_schema = {
        let mut fields: Vec<_> = ops_raw_schema
            .fields()
            .iter()
            .filter(|f| {
                f.name() != IVM_ROW_KINDS_COLUMN
                    && f.name() != IVM_EPOCH_COLUMN
                    && f.name() != IVM_FANOUT_POS_COLUMN
            })
            .cloned()
            .collect();
        fields.push(Arc::new(Field::new("is_del", DataType::Int64, false)));
        fields.push(Arc::new(Field::new(
            IVM_FANOUT_POS_COLUMN,
            DataType::Int64,
            false,
        )));
        fields.push(Arc::new(Field::new(
            IVM_ROW_KINDS_COLUMN,
            DataType::Utf8,
            false,
        )));
        fields.push(Arc::new(Field::new(
            IVM_EPOCH_COLUMN,
            DataType::Int64,
            false,
        )));
        Arc::new(Schema::new(fields))
    };
    let sum_count_schema = |schema: &Schema| {
        let mut fields: Vec<_> = ["table_id", "partition_desc"]
            .iter()
            .map(|n| {
                schema
                    .field_with_name(n)
                    .map(|f| Arc::new(f.clone()))
                    .unwrap_or_else(|_| Arc::new(Field::new(*n, DataType::Utf8, true)))
            })
            .collect();
        fields.push(Arc::new(Field::new(IVM_SUM_COLUMN, DataType::Int64, true)));
        fields.push(Arc::new(Field::new(
            IVM_COUNT_COLUMN,
            DataType::Int64,
            false,
        )));
        fields.push(Arc::new(Field::new(
            IVM_NONNULL_COUNT_COLUMN,
            DataType::Int64,
            false,
        )));
        fields.push(Arc::new(Field::new(
            IVM_ROW_KINDS_COLUMN,
            DataType::Utf8,
            false,
        )));
        fields.push(Arc::new(Field::new(
            IVM_EPOCH_COLUMN,
            DataType::Int64,
            false,
        )));
        Arc::new(Schema::new(fields))
    };
    let keys_schema = |schema: &Schema| {
        let mut fields: Vec<_> = ["table_id", "partition_desc"]
            .iter()
            .map(|n| {
                schema
                    .field_with_name(n)
                    .map(|f| Arc::new(f.clone()))
                    .unwrap_or_else(|_| Arc::new(Field::new(*n, DataType::Utf8, true)))
            })
            .collect();
        fields.push(Arc::new(Field::new(
            IVM_ROW_KINDS_COLUMN,
            DataType::Utf8,
            false,
        )));
        fields.push(Arc::new(Field::new(
            IVM_EPOCH_COLUMN,
            DataType::Int64,
            false,
        )));
        Arc::new(Schema::new(fields))
    };
    let bad_refs_schema = Arc::new(Schema::new(vec![
        Field::new("table_id", DataType::Utf8, false),
        Field::new("partition_desc", DataType::Utf8, false),
        Field::new("commit_id", DataType::Utf8, true),
        Field::new(IVM_FANOUT_POS_COLUMN, DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let ready_schema = keys_schema(&partition_schema);
    let joined_columns: Vec<lakesoul_ivm::MultiJoinColumn> = [
        (0, "table_id", "table_id"),
        (0, "partition_desc", "partition_desc"),
        (0, "commit_id", "commit_id"),
        (0, "commit_pos", "commit_pos"),
        (1, "op_pos", "op_pos"),
        (1, "path", "path"),
        (1, "size", "size"),
        (1, "file_exist_cols", "file_exist_cols"),
        (1, "timestamp", "commit_ts"),
        (1, "is_del", "is_del"),
        (1, "file_op", "file_op"),
    ]
    .iter()
    .map(|(source, column, name)| lakesoul_ivm::MultiJoinColumn {
        source: *source,
        column: column.to_string(),
        name: name.to_string(),
    })
    .collect();
    let joined_source_pks: Vec<Vec<String>> = vec![
        vec![
            "table_id".into(),
            "partition_desc".into(),
            IVM_FANOUT_POS_COLUMN.into(),
        ],
        vec![
            "table_id".into(),
            "partition_desc".into(),
            "commit_id".into(),
            IVM_FANOUT_POS_COLUMN.into(),
        ],
        vec!["table_id".into(), "partition_desc".into()],
    ];
    let joined_schema = multi_join_mv_schema_for(
        &[
            refs_schema.clone(),
            ops_schema.clone(),
            ready_schema.clone(),
        ],
        &joined_source_pks,
        &joined_columns,
    )?;
    let joined_pk = multi_join_primary_keys(&joined_source_pks);
    let del_max_schema = lakesoul_ivm::min_max_groups_mv_schema_for(
        &joined_schema,
        &[
            "table_id".to_string(),
            "partition_desc".to_string(),
            "path".to_string(),
        ],
        &[],
        None,
        Some("commit_pos * 4294967296 + op_pos"),
        lakesoul_ivm::MinMaxKind::Max,
    )?;
    let del_max_value_column = del_max_schema
        .fields()
        .iter()
        .find(|f| {
            ![
                "table_id",
                "partition_desc",
                "path",
                IVM_ROW_KINDS_COLUMN,
                IVM_EPOCH_COLUMN,
            ]
            .contains(&f.name().as_str())
        })
        .map(|f| f.name().clone())
        .unwrap_or_else(|| "value".to_string());
    let lookup_output_columns: Vec<lakesoul_ivm::JoinOutputColumn> = [
        (lakesoul_ivm::JoinSide::Left, "commit_id", "commit_id"),
        (lakesoul_ivm::JoinSide::Left, "commit_pos", "commit_pos"),
        (lakesoul_ivm::JoinSide::Left, "op_pos", "op_pos"),
        (lakesoul_ivm::JoinSide::Left, "size", "size"),
        (
            lakesoul_ivm::JoinSide::Left,
            "file_exist_cols",
            "file_exist_cols",
        ),
        (lakesoul_ivm::JoinSide::Left, "commit_ts", "commit_ts"),
        (lakesoul_ivm::JoinSide::Left, "is_del", "is_del"),
        (lakesoul_ivm::JoinSide::Left, "file_op", "file_op"),
        (
            lakesoul_ivm::JoinSide::Right,
            del_max_value_column.as_str(),
            "max_del",
        ),
    ]
    .iter()
    .map(|(side, column, name)| lakesoul_ivm::JoinOutputColumn {
        side: *side,
        column: column.to_string(),
        name: name.to_string(),
    })
    .collect();
    let lookup_schema = lakesoul_ivm::wide_lookup_join_view_schema_for(
        &joined_schema,
        &del_max_schema,
        &joined_pk,
        &[
            "partition_desc".to_string(),
            "path".to_string(),
            "table_id".to_string(),
        ],
        &JoinKeyExprs::default(),
        &lookup_output_columns,
    )?;
    let active_schema = {
        // Row over the lookup view: selected columns, then the source
        // primary keys the projection omits (analyzer appends them), then
        // the bookkeeping columns.
        let selected = [
            "table_id",
            "partition_desc",
            "commit_id",
            "commit_pos",
            "op_pos",
            "path",
            "size",
            "file_exist_cols",
            "commit_ts",
        ];
        let mut fields: Vec<Arc<Field>> = selected
            .iter()
            .map(|name| {
                lookup_schema
                    .field_with_name(name)
                    .map(|f| Arc::new(f.clone()))
                    .unwrap_or_else(|_| Arc::new(Field::new(*name, DataType::Utf8, true)))
            })
            .collect();
        for key in &joined_pk {
            if !selected.contains(&key.as_str()) {
                fields.push(Arc::new(
                    lookup_schema
                        .field_with_name(key)
                        .cloned()
                        .unwrap_or_else(|_| {
                            Field::new(key.clone(), DataType::Utf8, true)
                        }),
                ));
            }
        }
        fields.push(Arc::new(Field::new(
            IVM_ROW_KINDS_COLUMN,
            DataType::Utf8,
            false,
        )));
        fields.push(Arc::new(Field::new(
            IVM_EPOCH_COLUMN,
            DataType::Int64,
            false,
        )));
        Arc::new(Schema::new(fields))
    };

    let view_defs: Vec<(&str, SchemaRef, Vec<&str>, Vec<&str>)> = vec![
        (
            "compaction_heads",
            heads_schema,
            vec!["table_id", "partition_desc"],
            vec!["table_id", "partition_desc"],
        ),
        (
            "compaction_refs",
            refs_schema,
            vec!["table_id", "partition_desc", IVM_FANOUT_POS_COLUMN],
            vec!["table_id", "partition_desc"],
        ),
        (
            "compaction_ops_raw",
            ops_raw_schema,
            vec![
                "table_id",
                "partition_desc",
                "commit_id",
                IVM_FANOUT_POS_COLUMN,
            ],
            vec!["table_id", "partition_desc", "commit_id"],
        ),
        (
            "compaction_ops",
            ops_schema.clone(),
            vec![
                "table_id",
                "partition_desc",
                "commit_id",
                IVM_FANOUT_POS_COLUMN,
            ],
            vec!["table_id", "partition_desc", "commit_id"],
        ),
        (
            "compaction_bad_refs",
            bad_refs_schema,
            vec!["table_id", "partition_desc", IVM_FANOUT_POS_COLUMN],
            vec!["table_id", "partition_desc"],
        ),
        (
            "compaction_refs_keys",
            sum_count_schema(&partition_schema),
            vec!["table_id", "partition_desc"],
            vec!["table_id", "partition_desc"],
        ),
        (
            "compaction_bad_keys",
            sum_count_schema(&partition_schema),
            vec!["table_id", "partition_desc"],
            vec!["table_id", "partition_desc"],
        ),
        (
            "compaction_ready",
            keys_schema(&partition_schema),
            vec!["table_id", "partition_desc"],
            vec!["table_id", "partition_desc"],
        ),
    ];
    let mut views: Vec<IvmTable> = Vec::new();
    let bench_buckets = std::env::var("BENCH_BUCKETS").ok();
    for (short, schema, pk, buckets) in &view_defs {
        let mut options =
            IvmTableOptions::new(name(short), format!("{root}/{short}"), schema.clone())
                .with_primary_keys(pk.iter().map(|s| s.to_string()).collect())
                .with_bucket_columns(buckets.iter().map(|s| s.to_string()).collect())
                .with_cdc_column(IVM_ROW_KINDS_COLUMN)
                .with_file_format(args.format);
        if let Some(buckets) = &bench_buckets {
            options.hash_bucket_num = buckets.clone();
        }
        views.push(runtime.create_table(options).await?);
    }
    for (short, schema, pk, buckets) in [
        (
            "compaction_joined",
            joined_schema.clone(),
            joined_pk.clone(),
            vec![
                "__pk0_table_id".to_string(),
                "__pk0_partition_desc".to_string(),
            ],
        ),
        (
            "compaction_del_max",
            del_max_schema.clone(),
            vec!["table_id".into(), "partition_desc".into(), "path".into()],
            vec!["table_id".into(), "partition_desc".into(), "path".into()],
        ),
        (
            "compaction_lookup",
            lookup_schema.clone(),
            joined_pk.clone(),
            vec![
                "__pk0_table_id".to_string(),
                "__pk0_partition_desc".to_string(),
            ],
        ),
        (
            "compaction_active",
            active_schema.clone(),
            joined_pk.clone(),
            vec![
                "__pk0_table_id".to_string(),
                "__pk0_partition_desc".to_string(),
            ],
        ),
    ] {
        let mut options =
            IvmTableOptions::new(name(short), format!("{root}/{short}"), schema)
                .with_primary_keys(pk)
                .with_bucket_columns(buckets)
                .with_cdc_column(IVM_ROW_KINDS_COLUMN)
                .with_file_format(args.format);
        if let Some(buckets) = &bench_buckets {
            options.hash_bucket_num = buckets.clone();
        }
        views.push(runtime.create_table(options).await?);
    }
    let vn = |idx: usize| views[idx].table_name.clone();
    // heads, refs, ops_raw, ops, bad_refs, refs_keys, bad_keys, ready, joined, del_max, lookup, active
    let statements: Vec<String> = vec![
        format!(
            "INSERT INTO {} SELECT table_id, partition_desc, version, commit_op, \
                    timestamp, snapshot, expression, domain, pinned \
             FROM (SELECT *, row_number() OVER (PARTITION BY table_id, partition_desc \
                                                 ORDER BY version DESC) AS rn \
                   FROM {pname}) t WHERE rn <= 1",
            vn(0)
        ),
        format!(
            "INSERT INTO {} SELECT table_id, partition_desc, u.commit_pos, u.commit_id \
             FROM (SELECT *, unnest(mirror_snapshot_refs(snapshot)) AS u FROM {}) t",
            vn(1),
            vn(0)
        ),
        format!(
            "INSERT INTO {} SELECT table_id, partition_desc, commit_id, timestamp, \
                    u.op_pos, u.path, u.file_op, u.size, u.file_exist_cols \
             FROM (SELECT *, unnest(mirror_file_ops(file_ops)) AS u \
                   FROM {cname} WHERE committed) t",
            vn(2)
        ),
        format!(
            "INSERT INTO {} SELECT table_id, partition_desc, commit_id, timestamp, \
                    op_pos, path, file_op, size, file_exist_cols, \
                    CASE WHEN file_op = 'del' THEN 1 ELSE 0 END AS is_del \
             FROM {}",
            vn(3),
            vn(2)
        ),
        format!(
            "INSERT INTO {} SELECT r.table_id, r.partition_desc, r.commit_id, r.__ivm_pos \
             FROM {} r WHERE NOT EXISTS (SELECT 1 FROM {cname} c \
               WHERE c.table_id = r.table_id AND c.partition_desc = r.partition_desc \
                 AND c.commit_id = r.commit_id AND c.committed)",
            vn(4),
            vn(1)
        ),
        format!(
            "INSERT INTO {} SELECT DISTINCT table_id, partition_desc FROM {}",
            vn(5),
            vn(1)
        ),
        format!(
            "INSERT INTO {} SELECT DISTINCT table_id, partition_desc FROM {}",
            vn(6),
            vn(4)
        ),
        format!(
            "INSERT INTO {} SELECT k.table_id, k.partition_desc FROM {} k \
             WHERE NOT EXISTS (SELECT 1 FROM {} b \
               WHERE b.table_id = k.table_id AND b.partition_desc = k.partition_desc)",
            vn(7),
            vn(5),
            vn(6)
        ),
        format!(
            "INSERT INTO {} SELECT r.table_id AS table_id, r.partition_desc AS partition_desc, \
                    r.commit_id AS commit_id, r.commit_pos AS commit_pos, \
                    o.op_pos AS op_pos, o.path AS path, o.size AS size, \
                    o.file_exist_cols AS file_exist_cols, o.timestamp AS commit_ts, \
                    o.is_del AS is_del, o.file_op AS file_op \
             FROM {} r \
             JOIN {} o ON o.table_id = r.table_id AND o.partition_desc = r.partition_desc \
              AND o.commit_id = r.commit_id \
             JOIN {} d ON d.table_id = r.table_id AND d.partition_desc = r.partition_desc",
            vn(8),
            vn(1),
            vn(3),
            vn(7)
        ),
        format!(
            "INSERT INTO {} SELECT table_id, partition_desc, path, \
                    MAX(commit_pos * 4294967296 + op_pos) AS max_del \
             FROM {} WHERE is_del = 1 \
             GROUP BY table_id, partition_desc, path",
            vn(9),
            vn(8)
        ),
        format!(
            "INSERT INTO {} SELECT j.table_id, j.partition_desc, j.commit_id, \
                    j.commit_pos, j.op_pos, j.size, j.file_exist_cols, \
                    j.commit_ts, j.is_del, j.file_op, m.{del_max_value_column} AS max_del \
             FROM {} j \
             LEFT JOIN {} m ON m.table_id = j.table_id AND m.partition_desc = j.partition_desc \
              AND m.path = j.path",
            vn(10),
            vn(8),
            vn(9),
            del_max_value_column = del_max_value_column
        ),
        format!(
            "INSERT INTO {} SELECT table_id, partition_desc, commit_id, commit_pos, \
                    op_pos, path, size, file_exist_cols, commit_ts \
             FROM {} \
             WHERE is_del = 0 \
               AND (max_del IS NULL OR commit_pos * 4294967296 + op_pos > max_del)",
            vn(11),
            vn(10)
        ),
    ];
    let replay_sql = format!(
        "WITH heads AS (SELECT h.*, row_number() OVER (PARTITION BY table_id, partition_desc \
                          ORDER BY version DESC) AS r FROM {pname} h), \
         head AS (SELECT * FROM heads WHERE r = 1), \
         refs_raw AS (SELECT h.table_id, h.partition_desc, \
                             unnest(mirror_snapshot_refs(h.snapshot)) AS sref FROM head h), \
         refs AS (SELECT *, sref.commit_pos AS commit_pos, sref.commit_id AS commit_id FROM refs_raw), \
         joined AS (SELECT r.table_id, r.partition_desc, r.commit_pos, r.commit_id, \
                           c.file_ops, c.committed, c.commit_id AS matched \
                    FROM refs r LEFT JOIN {cname} c \
                      ON c.table_id = r.table_id AND c.partition_desc = r.partition_desc \
                     AND c.commit_id = r.commit_id), \
         readiness AS (SELECT table_id, partition_desc, count(*) AS ref_rows, \
                              count(DISTINCT commit_id) AS drefs, \
                              count(DISTINCT commit_pos) AS dpos, \
                              sum(CASE WHEN matched IS NULL THEN 1 ELSE 0 END) AS missing, \
                              sum(CASE WHEN matched IS NOT NULL AND NOT coalesce(committed, false) \
                                       THEN 1 ELSE 0 END) AS uncommitted \
                       FROM joined GROUP BY table_id, partition_desc), \
         ready AS (SELECT j.* FROM joined j JOIN readiness d \
                     ON d.table_id = j.table_id AND d.partition_desc = j.partition_desc \
                   WHERE d.missing = 0 AND d.uncommitted = 0 \
                     AND d.ref_rows = d.drefs AND d.ref_rows = d.dpos), \
         expanded AS (SELECT *, unnest(mirror_file_ops(file_ops)) AS op FROM ready), \
         ops AS (SELECT *, op.op_pos AS op_pos, op.path AS path, op.file_op AS file_op FROM expanded), \
         replayed AS (SELECT *, sum(CASE WHEN file_op = 'del' THEN 1 ELSE 0 END) \
                        OVER (PARTITION BY table_id, partition_desc, path \
                              ORDER BY commit_pos, op_pos \
                              ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS later_deletes \
                      FROM ops) \
         SELECT path FROM replayed WHERE file_op = 'add' AND later_deletes = 0"
    );

    // Register every source/view table with the executor session and the
    // refresh-session factory.
    for table in sources.iter().chain(views.iter()) {
        let provider: Arc<dyn datafusion::catalog::TableProvider> =
            Arc::new(runtime.table_provider(table));
        session
            .register_table(table.table_name.as_str(), provider.clone())
            .map_err(|e| rootcause::report!("register {}: {e}", table.table_name))?;
        registrations
            .lock()
            .unwrap()
            .push((table.table_name.clone(), provider));
    }
    let executor = IvmSqlExecutor::with_shared_runtime(runtime.clone())
        .with_session(session.clone())
        .with_refresh_upstream(true);

    // --- Seed ---------------------------------------------------------------
    let load_start = Instant::now();
    let partitions = args.partitions;
    let commits = args.commits_per_partition;
    let ops_per = args.ops_per_commit;
    let table_id = "bench-table".to_string();
    let text1 = |v: &str| Arc::new(StringArray::from(vec![v.to_string()]));
    {
        let b = RecordBatch::try_new(
            table_info_t.schema.clone(),
            vec![
                text1(&table_id),
                text1("default"),
                text1("bench"),
                text1("data"),
                text1("{}"),
                text1("{\"hashBucketNum\":\"4\"}"),
                text1(";id"),
                text1("public"),
                Arc::new(arrow::array::BinaryArray::from(vec![&[][..]])),
                text1(""),
                text1("bench"),
                text1("insert"),
            ],
        )?;
        table_info_t.append_batch(runtime.client(), b).await?;
    }
    struct MirrorState {
        snapshots: Vec<Vec<String>>,
        versions: Vec<i64>,
        next_seq: Vec<u64>,
    }
    let mut state = MirrorState {
        snapshots: Vec::new(),
        versions: Vec::new(),
        next_seq: Vec::new(),
    };
    let mut partition_rows: Vec<(
        String,
        String,
        i32,
        String,
        i64,
        String,
        String,
        String,
        bool,
        String,
    )> = Vec::new();
    let mut commit_rows: Vec<(
        String,
        String,
        String,
        String,
        String,
        bool,
        i64,
        String,
        bool,
        String,
    )> = Vec::new();
    let mut flip_commit: Option<(String, String)> = None;
    for p in 0..partitions {
        let pdesc = format!("p{p}");
        let mut ids = Vec::new();
        for c in 0..commits {
            let seq = c as u64;
            let cid = bench_commit_id(args.seed, p, seq);
            let ops: Vec<(String, &str, i64)> = (0..ops_per)
                .map(|j| (bench_file_path(p, seq, j), "add", 100 + j as i64))
                .collect();
            commit_rows.push((
                table_id.clone(),
                pdesc.clone(),
                cid.clone(),
                bench_ops_json(&ops),
                "AppendCommit".to_string(),
                true,
                seq as i64 * 1000,
                "public".to_string(),
                false,
                "insert".to_string(),
            ));
            ids.push(cid);
            partition_rows.push((
                table_id.clone(),
                pdesc.clone(),
                (c + 1) as i32,
                "AppendCommit".to_string(),
                seq as i64 * 1000,
                serde_json::to_string(&ids).unwrap(),
                String::new(),
                "public".to_string(),
                false,
                "insert".to_string(),
            ));
        }
        if args.scenario == "flip" && p == 0 {
            // Distinct sequence space so the flipped commit never collides
            // with the appends that take seq >= commits.
            let seq = 500_000u64;
            let cid = bench_commit_id(args.seed, p, seq);
            let ops: Vec<(String, &str, i64)> = (0..2)
                .map(|j| (bench_file_path(p, seq, j), "add", 100))
                .collect();
            commit_rows.push((
                table_id.clone(),
                pdesc.clone(),
                cid.clone(),
                bench_ops_json(&ops),
                "AppendCommit".to_string(),
                false,
                seq as i64 * 1000,
                "public".to_string(),
                false,
                "insert".to_string(),
            ));
            flip_commit = Some((cid, pdesc.clone()));
        }
        state.snapshots.push(ids);
        state.versions.push(commits as i64);
        state.next_seq.push(commits as u64);
    }
    let flush_batches = |rows: usize, batch: usize| -> Vec<usize> {
        let mut bounds = Vec::new();
        let mut at = 0;
        while at < rows {
            let n = batch.min(rows - at);
            bounds.push(n);
            at += n;
        }
        bounds
    };
    for chunk in flush_batches(partition_rows.len(), args.batch) {
        let rows: Vec<_> = partition_rows
            .drain(..chunk.min(partition_rows.len()))
            .collect();
        let b = RecordBatch::try_new(
            partition_info_t.schema.clone(),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(arrow::array::Int32Array::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.3.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.4).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.5.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.6.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.7.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(BooleanArray::from(
                    rows.iter().map(|r| r.8).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.9.clone()).collect::<Vec<_>>(),
                )),
            ],
        )?;
        partition_info_t.append_batch(runtime.client(), b).await?;
    }
    for chunk in flush_batches(commit_rows.len(), args.batch) {
        let rows: Vec<_> = commit_rows.drain(..chunk.min(commit_rows.len())).collect();
        let b = RecordBatch::try_new(
            commits_t.schema.clone(),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.2.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.3.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.4.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(BooleanArray::from(
                    rows.iter().map(|r| r.5).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.6).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.7.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(BooleanArray::from(
                    rows.iter().map(|r| r.8).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.9.clone()).collect::<Vec<_>>(),
                )),
            ],
        )?;
        commits_t.append_batch(runtime.client(), b).await?;
    }
    println!(
        "shape=compaction scenario={} partitions={} commits/part={} ops/commit={} storage={} loaded_in={:.1}ms",
        args.scenario,
        partitions,
        commits,
        ops_per,
        match args.storage {
            Storage::Local => "local",
            Storage::S3 => "s3",
        },
        ms(load_start.elapsed()),
    );

    for statement in &statements {
        executor.execute(statement).await?;
    }
    println!(
        "bootstrapped compaction chain ({} statements)",
        statements.len()
    );

    let labels: BTreeMap<String, String> = views
        .iter()
        .chain(sources.iter())
        .map(|t| (t.table_id.clone(), t.table_name.clone()))
        .collect();
    let mut results: Vec<RoundResult> = Vec::new();
    let total_rounds = args.warmup + args.rounds;
    let mut flipped = false;
    for round in 0..total_rounds {
        // --- apply the scenario delta ---
        let write_start = Instant::now();
        let mut change_rows = 0usize;
        let text_col = |v: &[String]| Arc::new(StringArray::from(v.to_vec()));
        match args.scenario.as_str() {
            "noop" => {}
            "append" | "deletepath" | "flip" => {
                let p = round % state.snapshots.len();
                let pdesc = format!("p{p}");
                let seq = state.next_seq[p];
                let cid = bench_commit_id(args.seed, p, seq);
                let ops: Vec<(String, &str, i64)> = if args.scenario == "deletepath" {
                    let mut v: Vec<(String, &str, i64)> = vec![
                        (bench_file_path(p, 0, 0), "del", 0),
                        (bench_file_path(p, 0, 1), "del", 0),
                    ];
                    v.extend(
                        (0..ops_per)
                            .map(|j| (bench_file_path(p, seq, j), "add", 100 + j as i64)),
                    );
                    v
                } else {
                    (0..ops_per)
                        .map(|j| (bench_file_path(p, seq, j), "add", 100 + j as i64))
                        .collect()
                };
                let b = RecordBatch::try_new(
                    commits_t.schema.clone(),
                    vec![
                        text_col(&[table_id.clone()]),
                        text_col(&[pdesc.clone()]),
                        text_col(&[cid.clone()]),
                        text_col(&[bench_ops_json(&ops)]),
                        text_col(&["AppendCommit".to_string()]),
                        Arc::new(BooleanArray::from(vec![true])),
                        Arc::new(Int64Array::from(vec![seq as i64 * 1000])),
                        text_col(&["public".to_string()]),
                        Arc::new(BooleanArray::from(vec![false])),
                        text_col(&["insert".to_string()]),
                    ],
                )?;
                commits_t.append_batch(runtime.client(), b).await?;
                change_rows += 1;
                state.snapshots[p].push(cid);
                state.next_seq[p] += 1;
                state.versions[p] += 1;
                let snapshot_json = serde_json::to_string(&state.snapshots[p]).unwrap();
                let b = RecordBatch::try_new(
                    partition_info_t.schema.clone(),
                    vec![
                        text_col(&[table_id.clone()]),
                        text_col(&[pdesc.clone()]),
                        Arc::new(arrow::array::Int32Array::from(vec![
                            state.versions[p] as i32,
                        ])),
                        text_col(&["AppendCommit".to_string()]),
                        Arc::new(Int64Array::from(vec![seq as i64 * 1000])),
                        text_col(&[snapshot_json]),
                        text_col(&[String::new()]),
                        text_col(&["public".to_string()]),
                        Arc::new(BooleanArray::from(vec![false])),
                        text_col(&["insert".to_string()]),
                    ],
                )?;
                partition_info_t.append_batch(runtime.client(), b).await?;
                change_rows += 1;
                if args.scenario == "flip" && !flipped {
                    // The first flip round also commits the seeded
                    // uncommitted commit of partition 0 into its snapshot.
                    if let Some((flip_id, flip_pdesc)) = &flip_commit {
                        let b = RecordBatch::try_new(
                            commits_t.schema.clone(),
                            vec![
                                text_col(&[table_id.clone()]),
                                text_col(&[flip_pdesc.clone()]),
                                text_col(&[flip_id.clone()]),
                                text_col(&[bench_ops_json(&[
                                    (bench_file_path(0, 500_000, 0), "add", 100),
                                    (bench_file_path(0, 500_000, 1), "add", 100),
                                ])]),
                                text_col(&["AppendCommit".to_string()]),
                                Arc::new(BooleanArray::from(vec![true])),
                                Arc::new(Int64Array::from(vec![commits as i64 * 1000])),
                                text_col(&["public".to_string()]),
                                Arc::new(BooleanArray::from(vec![false])),
                                text_col(&["insert".to_string()]),
                            ],
                        )?;
                        commits_t.append_batch(runtime.client(), b).await?;
                        state.snapshots[0].push(flip_id.clone());
                        state.versions[0] += 1;
                        let snapshot_json =
                            serde_json::to_string(&state.snapshots[0]).unwrap();
                        let b = RecordBatch::try_new(
                            partition_info_t.schema.clone(),
                            vec![
                                text_col(&[table_id.clone()]),
                                text_col(&[flip_pdesc.clone()]),
                                Arc::new(arrow::array::Int32Array::from(vec![
                                    state.versions[0] as i32,
                                ])),
                                text_col(&["AppendCommit".to_string()]),
                                Arc::new(Int64Array::from(vec![commits as i64 * 1000])),
                                text_col(&[snapshot_json]),
                                text_col(&[String::new()]),
                                text_col(&["public".to_string()]),
                                Arc::new(BooleanArray::from(vec![false])),
                                text_col(&["insert".to_string()]),
                            ],
                        )?;
                        partition_info_t.append_batch(runtime.client(), b).await?;
                        change_rows += 2;
                    }
                    flipped = true;
                }
            }
            "newpartition" => {
                let p = state.snapshots.len();
                let pdesc = format!("p{p}");
                let cid = bench_commit_id(args.seed, p, 0);
                let ops: Vec<(String, &str, i64)> = (0..ops_per)
                    .map(|j| (bench_file_path(p, 0, j), "add", 100 + j as i64))
                    .collect();
                let b = RecordBatch::try_new(
                    commits_t.schema.clone(),
                    vec![
                        text_col(&[table_id.clone()]),
                        text_col(&[pdesc.clone()]),
                        text_col(&[cid.clone()]),
                        text_col(&[bench_ops_json(&ops)]),
                        text_col(&["AppendCommit".to_string()]),
                        Arc::new(BooleanArray::from(vec![true])),
                        Arc::new(Int64Array::from(vec![0])),
                        text_col(&["public".to_string()]),
                        Arc::new(BooleanArray::from(vec![false])),
                        text_col(&["insert".to_string()]),
                    ],
                )?;
                commits_t.append_batch(runtime.client(), b).await?;
                let b = RecordBatch::try_new(
                    partition_info_t.schema.clone(),
                    vec![
                        text_col(&[table_id.clone()]),
                        text_col(&[pdesc.clone()]),
                        Arc::new(arrow::array::Int32Array::from(vec![1])),
                        text_col(&["AppendCommit".to_string()]),
                        Arc::new(Int64Array::from(vec![0])),
                        text_col(&[serde_json::to_string(&vec![cid.clone()]).unwrap()]),
                        text_col(&[String::new()]),
                        text_col(&["public".to_string()]),
                        Arc::new(BooleanArray::from(vec![false])),
                        text_col(&["insert".to_string()]),
                    ],
                )?;
                partition_info_t.append_batch(runtime.client(), b).await?;
                change_rows += 2;
                state.snapshots.push(vec![cid]);
                state.versions.push(1);
                state.next_seq.push(1);
            }
            other => unreachable!("scenario {other} validated in Args::parse"),
        }
        let source_write_ms = ms(write_start.elapsed());

        let since_ms = now_ms();
        let before = recorder.snapshot();
        let incr_start = Instant::now();
        let execution = executor.execute(statements.last().unwrap()).await?;
        let incr_ms = ms(incr_start.elapsed());
        let incr_io = io_delta(&before, &recorder.snapshot());
        let action = execution.action.label();
        {
            let breakdown = epoch_durations(&runtime, since_ms, &labels).await;
            let breakdown = breakdown
                .iter()
                .map(|(label, dur)| {
                    format!("{}={}ms", label.rsplit('_').next().unwrap_or(label), dur)
                })
                .collect::<Vec<_>>()
                .join(" ");
            println!(
                "round {round} shape=compaction scenario={} change_rows={} incr={} action={} files={} scanned={} written={} epochs[{breakdown}]",
                args.scenario,
                change_rows,
                format_ms(incr_ms),
                action,
                incr_io.files_read,
                incr_io.rows_scanned,
                incr_io.rows_written,
            );
        }

        let before = recorder.snapshot();
        let full_start = Instant::now();
        let replay_rows = session
            .sql(&replay_sql)
            .await?
            .collect()
            .await?
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>();
        let full_ms = ms(full_start.elapsed());
        let mut full_io = io_delta(&before, &recorder.snapshot());
        full_io.rows_scanned = replay_rows as u64;
        let scan_start = Instant::now();
        let active_count: usize = session
            .sql(&format!("SELECT * FROM {}", vn(11)))
            .await?
            .collect()
            .await?
            .iter()
            .map(|b| b.num_rows())
            .sum();
        let active_scan_ms = ms(scan_start.elapsed());
        eprintln!(
            "round {round}: active scan={} rows={active_count}",
            format_ms(active_scan_ms)
        );
        assert_eq!(
            active_count, replay_rows,
            "round {round}: active view disagrees with the SQL replay"
        );

        if round >= args.warmup {
            results.push(RoundResult {
                shape: "compaction",
                round,
                change_rows,
                source_write_ms,
                incr_ms,
                full_ms,
                incr_action: action,
                full_action: "sql_replay",
                incr: incr_io,
                full: full_io,
            });
        }
    }

    if !args.keep {
        for table in sources.iter().chain(views.iter()) {
            drop_table(&runtime, table).await;
        }
    } else {
        println!("kept the tables under {root}");
    }
    Ok(results)
}
