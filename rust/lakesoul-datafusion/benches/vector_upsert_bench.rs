// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Real LakeSoul repeated-PK writes, explicit index refresh and query checkpoints.
//! See vector_upsert_bench.md for timing boundaries and coordinated build/run commands.
//! Default: primitive writer+metadata plus explicit index refresh.
//! --write-entry execute-upsert instead times the whole real table API call.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow::array::{
    Array, Float32Array, Float32Builder, Int32Array, Int64Array, ListArray, ListBuilder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use lakesoul_common::IndexKind;
use lakesoul_common::misc::SecretMap;
use lakesoul_common::ser::arrow_java::schema_to_metadata_parts;
use lakesoul_datafusion::catalog::LakeSoulTableProperty;
use lakesoul_datafusion::cli::CoreArgs;
use lakesoul_datafusion::datasource::table_provider::LakeSoulTableProvider;
use lakesoul_datafusion::index::IndexManagementConfig;
use lakesoul_datafusion::lakesoul_table::LakeSoulTable;
use lakesoul_datafusion::udf::vector_search_marker::LakeSoulVectorSearchConfig;
use lakesoul_datafusion::vector_batch::VectorBatchRequest;
use lakesoul_datafusion::vector_index::{
    VectorIndexParams, VectorIndexTableConfig, auto_build_vector_index,
    vector_index_columns_to_json,
};
use lakesoul_io::file_format::PhysicalFormat;
use lakesoul_io::index::prefix::derive_index_prefixes;
use lakesoul_io::object_store_metrics::{
    VectorIoSnapshot, vector_io_accounting_enabled, vector_io_paths_begin,
    vector_io_paths_enabled, vector_io_paths_end, vector_io_snapshot,
};
use lakesoul_io::writer::async_writer::FlushOutput;
use lakesoul_metadata::index_catalog::VectorCatalog;
use lakesoul_metadata::utils::qualify_path;
use lakesoul_metadata::{MetaDataClient, MetaDataClientRef};
use lakesoul_metadata_proto::entity::TableInfo;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[path = "vector_upsert_bench/changed_replay.rs"]
mod changed_replay;
#[path = "vector_upsert_bench/maintenance_drain.rs"]
mod maintenance_drain;
#[path = "vector_upsert_bench/partition_replay.rs"]
mod partition_replay;

type BenchResult<T> = Result<T, String>;
const PK: &str = "id";
const VECTOR: &str = "vec";
const RANGE_COL: &str = "part";

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Case {
    Repeat,
    Append,
    Mixed,
}

impl Case {
    fn name(self) -> &'static str {
        match self {
            Self::Repeat => "repeat",
            Self::Append => "append",
            Self::Mixed => "mixed",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum WriteEntry {
    Primitive,
    ExecuteUpsert,
}

impl WriteEntry {
    fn maintenance_mode(self) -> &'static str {
        match self {
            Self::Primitive => "deferred",
            Self::ExecuteUpsert => "inline",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum PilotAction {
    Prepare,
    Seal,
    Advance,
    Catchup,
    Query,
    LiveQuery,
    TouchLoop,
    ChangedReplay,
    PartitionReplay,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
struct Args {
    pilot_action: Option<PilotAction>,
    reuse_manifest: Option<PathBuf>,
    compaction_receipt: Option<PathBuf>,
    pilot_partitions: usize,
    pilot_steps: usize,
    pilot_target: String,
    pilot_rerank: String,
    live_seconds: u64,
    live_updates: usize,
    live_from_round: usize,
    live_interval_ms: u64,
    live_calls: usize,
    live_warmup: usize,
    write_entry: WriteEntry,
    maintenance_policy: String,
    n: usize,
    dim: usize,
    batch: usize,
    rounds: usize,
    buckets: usize,
    nlist: usize,
    bits: usize,
    nprobe: usize,
    topk: usize,
    seed: u64,
    threads: usize,
    /// Concurrent `execute_upsert` clients per round (1 = today's sequential path).
    writers: usize,
    /// Opt-in benchmark-only: await current proof+idle queue before final queries.
    /// Deadline starts at the last API acknowledgment, not bench process exit.
    drain_final_ms: Option<u64>,
    /// Attach to an existing table instead of creating one (cross-process writer
    /// experiments). The value is the metadata table name.
    reuse_table: Option<String>,
    /// Skip the bootstrap round when attaching to an existing table.
    skip_bootstrap: bool,
    write_batch_size: usize,
    queries: usize,
    steady: usize,
    query_batch_size: usize,
    search_parallelism: usize,
    exact_overfetch: usize,
    overwrite_ratio: f64,
    rebuild_mode: String,
    max_delta_ratio: f32,
    checkpoints: BTreeSet<usize>,
    cases: Vec<Case>,
    work_dir: PathBuf,
    table_root: Option<String>,
    out: Option<PathBuf>,
    compaction_state: String,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            pilot_action: None,
            reuse_manifest: None,
            compaction_receipt: None,
            pilot_partitions: 1,
            pilot_steps: 1,
            pilot_target: "history".into(),
            pilot_rerank: "index".into(),
            live_seconds: 60,
            live_updates: 120,
            live_from_round: 0,
            live_interval_ms: 1000,
            live_calls: 100_000,
            live_warmup: 16,
            write_entry: WriteEntry::Primitive,
            maintenance_policy: "legacy".into(),
            n: 10_000,
            dim: 64,
            batch: 1_000,
            rounds: 33,
            buckets: 1,
            nlist: 16,
            bits: 7,
            nprobe: 16,
            topk: 10,
            seed: 42,
            threads: 4,
            writers: 1,
            drain_final_ms: None,
            reuse_table: None,
            skip_bootstrap: false,
            write_batch_size: 8192,
            queries: 16,
            steady: 16,
            query_batch_size: 16,
            search_parallelism: 1,
            exact_overfetch: 4,
            overwrite_ratio: 0.5,
            rebuild_mode: "none".into(),
            max_delta_ratio: 1.0,
            checkpoints: [0, 1, 2, 4, 8, 16, 32, 33].into_iter().collect(),
            cases: vec![Case::Repeat, Case::Append, Case::Mixed],
            work_dir: "/tmp/lakesoul_test/vector_upsert_bench".into(),
            table_root: None,
            out: None,
            compaction_state: "not-run-by-harness".into(),
        }
    }
}

fn parse_args() -> BenchResult<Option<Args>> {
    let mut a = Args::default();
    let mut input = std::env::args().skip(1);
    while let Some(key) = input.next() {
        if key == "--help" || key == "-h" {
            println!(
                "vector_upsert_bench (harness=false, PostgreSQL required, Vortex only)\n\
                 --case repeat|append|mixed|all (all)\n\
                 --write-entry primitive|execute-upsert (primitive)\n\
                 --maintenance-policy legacy|balanced (legacy; ordinary balanced runs need execute-upsert)\n\
                 --n 10000 --dim 64 --batch 1000 --rounds 33 --buckets 1\n\
                 --nlist 16 --bits 7 (1|3|7) --nprobe 16 --topk 10 --seed 42 --threads 4\n\
                 --overwrite-ratio 0.5 (mixed case only) --write-batch-size 8192\n\
                 --queries 16 --steady 16 --query-batch-size 16\n\
                 --search-parallelism 1 --exact-overfetch 4\n\
                 --rebuild-mode none|auto --max-delta-ratio 1.0\n\
                 --checkpoints 0,1,2,4,8,16,32,33 (final round always included)\n\
                 --drain-final-ms N (balanced execute-upsert: last ACK to current proofs/idle before final queries)\n\
                 --work-dir /tmp/lakesoul_test/vector_upsert_bench\n\
                 --table-root <local-parent|s3://bucket/prefix> --out <new.jsonl>\n\
                 --compaction-state <operator-supplied-label>\n\
                 --pilot-action prepare|seal|advance|catchup|query|live-query|touch-loop|changed-replay|partition-replay\n\
                 --pilot-partitions 1|3 (freeze at prepare; 3 only supports partition-replay)\n\
                 --reuse-manifest <pilot.json> --pilot-steps 1\n\
                 --compaction-receipt <parent-confirmed.json> (seal only)\n\
                 --pilot-target history|clean --pilot-rerank index|exact|both\n\
                 --live-seconds 60 --live-calls 100000 --live-warmup 16\n\
                 --live-updates 120 --live-interval-ms 1000\n\
                 --live-from-round 0 (changed-replay only, use a certified caught-up prefix)\n\
                 Pilot requires one case, balanced policy; see vector_upsert_pilot.md.\n\
                 Every run creates unique tables/subdirectories; nothing is deleted.\n\
                 Primitive: Tdata=writer+metadata, Tindex=one explicit index refresh.\n\
                 Execute-upsert: whole API latency; primitive split is null.\n\
                 API failures are not retried; data may already have committed."
            );
            return Ok(None);
        }
        if key == "--bench" {
            continue;
        }
        let value = input
            .next()
            .ok_or_else(|| format!("missing value for {key}"))?;
        macro_rules! number {
            ($field:ident) => {
                a.$field = value.parse().map_err(|e| format!("{key}: {e}"))?
            };
        }
        match key.as_str() {
            "--pilot-action" => {
                a.pilot_action = Some(match value.as_str() {
                    "prepare" => PilotAction::Prepare,
                    "seal" => PilotAction::Seal,
                    "advance" => PilotAction::Advance,
                    "catchup" => PilotAction::Catchup,
                    "query" => PilotAction::Query,
                    "live-query" => PilotAction::LiveQuery,
                    "touch-loop" => PilotAction::TouchLoop,
                    "changed-replay" => PilotAction::ChangedReplay,
                    "partition-replay" => PilotAction::PartitionReplay,
                    _ => return Err("unknown --pilot-action".into()),
                });
            }
            "--reuse-manifest" => a.reuse_manifest = Some(value.into()),
            "--compaction-receipt" => a.compaction_receipt = Some(value.into()),
            "--pilot-partitions" => number!(pilot_partitions),
            "--pilot-steps" => number!(pilot_steps),
            "--pilot-target" => a.pilot_target = value,
            "--pilot-rerank" => a.pilot_rerank = value,
            "--live-seconds" => number!(live_seconds),
            "--live-updates" | "--live_updates" => number!(live_updates),
            "--live-interval-ms" => number!(live_interval_ms),
            "--live-calls" => number!(live_calls),
            "--live-from-round" => number!(live_from_round),
            "--live-warmup" => number!(live_warmup),
            "--write-entry" => {
                a.write_entry = match value.as_str() {
                    "primitive" => WriteEntry::Primitive,
                    "execute-upsert" => WriteEntry::ExecuteUpsert,
                    _ => {
                        return Err(
                            "--write-entry must be primitive or execute-upsert".into()
                        );
                    }
                };
            }
            "--n" => number!(n),
            "--dim" => number!(dim),
            "--batch" => number!(batch),
            "--rounds" => number!(rounds),
            "--buckets" => number!(buckets),
            "--nlist" => number!(nlist),
            "--bits" => number!(bits),
            "--nprobe" => number!(nprobe),
            "--topk" => number!(topk),
            "--seed" => number!(seed),
            "--threads" => number!(threads),
            "--writers" => number!(writers),
            "--drain-final-ms" => {
                let limit: u64 = value.parse().map_err(|e| format!("{key}: {e}"))?;
                if limit == 0 {
                    return Err("--drain-final-ms must be positive".into());
                }
                a.drain_final_ms = Some(limit);
            }
            "--reuse-table" => a.reuse_table = Some(value.to_owned()),
            "--write-batch-size" => number!(write_batch_size),
            "--queries" => number!(queries),
            "--steady" => number!(steady),
            "--query-batch-size" => number!(query_batch_size),
            "--search-parallelism" => number!(search_parallelism),
            "--exact-overfetch" => number!(exact_overfetch),
            "--overwrite-ratio" => number!(overwrite_ratio),
            "--max-delta-ratio" => number!(max_delta_ratio),
            "--rebuild-mode" => a.rebuild_mode = value,
            "--maintenance-policy" => a.maintenance_policy = value,
            "--compaction-state" => a.compaction_state = value,
            "--work-dir" => a.work_dir = value.into(),
            "--table-root" => a.table_root = Some(value),
            "--out" => a.out = Some(value.into()),
            "--checkpoints" => {
                a.checkpoints = value
                    .split(',')
                    .map(|n| n.parse().map_err(|e| format!("--checkpoints: {e}")))
                    .collect::<BenchResult<_>>()?;
            }
            "--case" => {
                a.cases = match value.as_str() {
                    "repeat" => vec![Case::Repeat],
                    "append" => vec![Case::Append],
                    "mixed" => vec![Case::Mixed],
                    "all" => vec![Case::Repeat, Case::Append, Case::Mixed],
                    _ => return Err(format!("unknown case {value}")),
                };
            }
            _ => return Err(format!("unknown option {key}; use --help")),
        }
    }
    a = resolve_pilot_args(a)?;
    if [
        a.n,
        a.dim,
        a.batch,
        a.buckets,
        a.nlist,
        a.nprobe,
        a.topk,
        a.threads,
        a.write_batch_size,
        a.queries,
        a.steady,
        a.search_parallelism,
        a.exact_overfetch,
    ]
    .contains(&0)
    {
        return Err(
            "size/count arguments must be positive (rounds/query-batch-size may be 0)"
                .into(),
        );
    }
    if a.batch > a.n || a.topk > a.n || a.nlist > a.n / a.buckets {
        return Err("require batch <= n, topk <= n, nlist <= n / buckets".into());
    }
    if !matches!(a.bits, 1 | 3 | 7) || a.nprobe > a.nlist {
        return Err("require bits in {1,3,7} and nprobe <= nlist".into());
    }
    if !a.overwrite_ratio.is_finite()
        || !(0.0..=1.0).contains(&a.overwrite_ratio)
        || !a.max_delta_ratio.is_finite()
        || a.max_delta_ratio <= 0.0
    {
        return Err(
            "require finite overwrite-ratio in [0,1] and max-delta-ratio > 0".into(),
        );
    }
    if !matches!(a.maintenance_policy.as_str(), "legacy" | "balanced") {
        return Err("--maintenance-policy must be legacy or balanced".into());
    }
    if a.maintenance_policy == "balanced"
        && a.write_entry != WriteEntry::ExecuteUpsert
        && a.pilot_action.is_none()
    {
        return Err("balanced maintenance requires --write-entry execute-upsert".into());
    }
    if a.drain_final_ms.is_some()
        && (a.write_entry != WriteEntry::ExecuteUpsert
            || a.pilot_action.is_some()
            || a.maintenance_policy != "balanced"
            || a.writers != 1)
    {
        return Err("--drain-final-ms requires a single-writer balanced execute-upsert run (not pilot)".into());
    }
    if a.rebuild_mode != "none" && a.rebuild_mode != "auto" {
        return Err("--rebuild-mode must be none or auto".into());
    }
    let max_rows = a
        .batch
        .checked_mul(a.rounds)
        .and_then(|x| a.n.checked_add(x))
        .ok_or("row count overflow")?;
    if max_rows > i64::MAX as usize || max_rows.checked_mul(a.dim).is_none() {
        return Err("dataset exceeds key/address space".into());
    }
    if a.pilot_action.is_some() {
        if a.n < 2 || a.cases.len() != 1 || a.maintenance_policy != "balanced" {
            return Err(
                "pilot requires exactly one --case and --maintenance-policy balanced"
                    .into(),
            );
        }
        if a.pilot_steps == 0
            || a.pilot_steps > 1000
            || a.rounds > 1000
            || a.queries > 256
            || a.steady > 100_000
            || max_rows * a.dim > 256_000_000
        {
            return Err("pilot bounds: steps 1..=1000, rounds <=1000, queries <=256, steady <=100000, maximum rows*dim <=256000000".into());
        }
        if !matches!(a.pilot_target.as_str(), "history" | "clean")
            || !matches!(a.pilot_rerank.as_str(), "index" | "exact" | "both")
        {
            return Err("invalid --pilot-target or --pilot-rerank".into());
        }
        if matches!(
            a.pilot_action,
            Some(PilotAction::LiveQuery | PilotAction::TouchLoop)
        ) {
            if !(1..=180).contains(&a.live_seconds)
                || !(1..=100_000).contains(&a.live_calls)
                || a.live_warmup > 1024
                || a.pilot_rerank == "both"
                || (a.pilot_action == Some(PilotAction::TouchLoop)
                    && (!(1..=512).contains(&a.live_updates)
                        || !(500..=2000).contains(&a.live_interval_ms)
                        || a.batch > 10_000
                        || a.buckets > 64
                        || a.live_updates.saturating_mul(a.buckets.min(a.batch)) > 4096))
            {
                return Err("live bounds: seconds 1..=180, updates 1..=512, interval 500..=2000ms, calls 1..=100000, warmup <=1024, one rerank, batch<=10000, buckets<=64, updates*min(buckets,batch)<=4096 files".into());
            }
            if std::env::var("LAKESOUL_VECTOR_PREPARED_EXCLUSIONS")
                .is_ok_and(|value| !matches!(value.as_str(), "0" | "1"))
            {
                return Err(
                    "LAKESOUL_VECTOR_PREPARED_EXCLUSIONS must be unset, 0 or 1".into()
                );
            }
        }
    }
    if a.pilot_partitions != 1
        && (a.pilot_partitions != 3
            || !matches!(a.cases.as_slice(), [Case::Repeat])
            || a.write_entry != WriteEntry::Primitive
            || !matches!(
                a.pilot_action,
                Some(
                    PilotAction::Prepare
                        | PilotAction::Seal
                        | PilotAction::PartitionReplay
                )
            )
            || !a.n.is_multiple_of(3)
            || a.batch > a.n / 3
            || a.topk > a.n / 3
            || a.n / a.buckets / 3 < a.nlist
            || a.dim != 64
            || !(3..=128).contains(&a.rounds)
            || a.n > 24576
            || a.batch > 1024
            || a.buckets > 8
            || !a
                .table_root
                .as_deref()
                .is_some_and(|root| root.starts_with('/')))
    {
        return Err("range pilot requires three local, evenly sized partitions, real repeat upserts, and bounded shape".into());
    }
    if a.pilot_action == Some(PilotAction::PartitionReplay) {
        changed_replay::validate(&a)?;
        if a.pilot_partitions != 3
            || a.live_updates != a.rounds
            || a.live_calls > 4
            || a.pilot_rerank != "exact"
        {
            return Err("partition replay requires a sealed three-partition repeat trace, exact re-ranking, and matching live/prepare rounds".into());
        }
    }
    if a.live_from_round > 0 && a.pilot_action != Some(PilotAction::ChangedReplay) {
        return Err("--live-from-round requires changed-replay".into());
    }
    if a.pilot_action == Some(PilotAction::ChangedReplay) {
        changed_replay::validate(&a)?;
    }
    a.checkpoints.retain(|r| *r <= a.rounds);
    a.checkpoints.insert(0);
    a.checkpoints.insert(a.rounds);
    a.skip_bootstrap = a.reuse_table.is_some();
    Ok(Some(a))
}

struct Reporter {
    file: File,
    run_id: String,
    write_entry: WriteEntry,
    pilot_action: Option<PilotAction>,
}

impl Reporter {
    fn emit(&mut self, mut event: Value) -> BenchResult<()> {
        event["run_id"] = json!(self.run_id);
        event["write_entry"] = json!(self.write_entry);
        event["pilot_action"] = json!(self.pilot_action);
        event["schema_version"] = json!(1);
        let line = serde_json::to_string(&event).map_err(|e| e.to_string())?;
        writeln!(self.file, "{line}")
            .and_then(|_| self.file.flush())
            .map_err(|e| format!("write JSONL: {e}"))?;
        println!("{line}");
        // Parent orchestration consumes readiness/warmup/stopped JSON through a
        // pipe; these events must be visible before it starts sibling processes.
        std::io::stdout()
            .flush()
            .map_err(|e| format!("flush stdout: {e}"))?;
        Ok(())
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(PK, DataType::Int64, false),
        Field::new(
            VECTOR,
            DataType::List(Arc::new(Field::new("item", DataType::Float32, true))),
            false,
        ),
    ]))
}

// Stateless SplitMix64: data is reproducible across Rust/rand versions and cases.
fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

fn synthetic_vector(seed: u64, key: usize, revision: usize, dim: usize) -> Vec<f32> {
    let revision = (revision as u64).wrapping_mul(0xd1342543de82ef95);
    let base = mix(seed ^ mix(key as u64) ^ mix(revision ^ 0xa0761d6478bd642f));
    (0..dim)
        .map(|d| {
            let bits = (mix(base ^ d as u64) >> 40) as u32;
            bits as f32 / 8_388_608.0 - 1.0
        })
        .collect()
}

struct Change {
    ids: Vec<i64>,
    vectors: Vec<f32>,
    overwrites: usize,
}

// Only the benchmark trace generator uses this deterministic skew.
fn target_range(round: usize) -> usize {
    if round % 24 == 1 {
        2
    } else if round % 8 == 2 {
        1
    } else {
        0
    }
}

fn make_change(a: &Args, case: Case, round: usize, logical_rows: usize) -> Change {
    let count = if round == 0 { a.n } else { a.batch };
    let overwrites = if round == 0 {
        0
    } else {
        match case {
            Case::Repeat => count,
            Case::Append => 0,
            Case::Mixed => (count as f64 * a.overwrite_ratio).round() as usize,
        }
    };
    let offset = (mix(a.seed ^ round as u64) % logical_rows.max(1) as u64) as usize;
    let mut ids = Vec::with_capacity(count);
    let mut vectors = Vec::with_capacity(count * a.dim);
    for i in 0..count {
        let id = if round == 0 {
            i
        } else if a.pilot_partitions == 3 {
            let per_range = logical_rows / 3;
            let row_in_range = (offset + i) % per_range;
            row_in_range * 3 + target_range(round)
        } else if i < overwrites {
            (offset + i) % logical_rows
        } else {
            logical_rows + i - overwrites
        };
        ids.push(id as i64);
        vectors.extend(synthetic_vector(a.seed, id, round, a.dim));
    }
    Change {
        ids,
        vectors,
        overwrites,
    }
}

fn record_batch(change: &Change, dim: usize) -> BenchResult<RecordBatch> {
    let mut vectors = ListBuilder::new(Float32Builder::new());
    for vector in change.vectors.chunks_exact(dim) {
        for &value in vector {
            vectors.values().append_value(value);
        }
        vectors.append(true);
    }
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(change.ids.clone())),
            Arc::new(vectors.finish()),
        ],
    )
    .map_err(|e| format!("record batch: {e}"))
}

fn schema_for(a: &Args) -> SchemaRef {
    let base = schema();
    if a.pilot_partitions == 1 {
        return base;
    }
    let mut fields = base.fields().to_vec();
    fields.push(Arc::new(Field::new(RANGE_COL, DataType::Int32, false)));
    Arc::new(Schema::new(fields))
}

fn record_batch_for(a: &Args, change: &Change) -> BenchResult<RecordBatch> {
    let base = record_batch(change, a.dim)?;
    if a.pilot_partitions == 1 {
        return Ok(base);
    }
    let mut columns = base.columns().to_vec();
    let ranges = change
        .ids
        .iter()
        .map(|id| (id % 3) as i32)
        .collect::<Vec<_>>();
    columns.push(Arc::new(Int32Array::from(ranges)));
    RecordBatch::try_new(schema_for(a), columns).map_err(|e| e.to_string())
}

// Dense logical PK -> latest vector. An overwrite replaces a slice, never appends truth.
fn apply_change(latest: &mut Vec<f32>, change: &Change, dim: usize) -> BenchResult<()> {
    for (&id, vector) in change.ids.iter().zip(change.vectors.chunks_exact(dim)) {
        let start = id as usize * dim;
        if start == latest.len() {
            latest.extend_from_slice(vector);
        } else if start + dim <= latest.len() {
            latest[start..start + dim].copy_from_slice(vector);
        } else {
            return Err(format!("non-dense logical key {id}"));
        }
    }
    Ok(())
}

fn index_config(a: &Args) -> VectorIndexTableConfig {
    VectorIndexTableConfig {
        column: VECTOR.into(),
        name: None,
        params: VectorIndexParams {
            dim: a.dim,
            nlist: a.nlist,
            sample_per_centroid: 64,

            total_bits: a.bits,
            metric: "L2".into(),
            rotator_type: "FhtKac".into(),
            seed: a.seed,
            use_faster_config: true,
        },
        management: IndexManagementConfig {
            rebuild_mode: a.rebuild_mode.clone(),
            max_delta_ratio: a.max_delta_ratio,
            shard_max_delta_ratio: 0.1,
            // No benchmark GC or cleanup: retain diagnostic objects on failure.
            gc_enabled: false,
            gc_grace_seconds: 3600,
            gc_keep_generations: 1,
        },
    }
}

async fn resolve_table(
    client: MetaDataClientRef,
    table_name: &str,
    root: &str,
    a: &Args,
    config: &VectorIndexTableConfig,
) -> BenchResult<(LakeSoulTable, bool)> {
    if let Some(name) = a.reuse_table.as_deref() {
        let info = client
            .get_table_info_by_table_name(name, "default")
            .await
            .map_err(|e| format!("load reused table {name}: {e}"))?
            .ok_or_else(|| format!("reused table {name} not found"))?;
        let table = LakeSoulTable::try_new_with_client_and_table_info(client, info)
            .await
            .map_err(|e| format!("open reused table {name}: {e}"))?;
        return Ok((table, true));
    }
    let table = create_table(client, table_name, root, a, config).await?;
    Ok((table, false))
}

async fn create_table(
    client: MetaDataClientRef,
    name: &str,
    root: &str,
    a: &Args,
    config: &VectorIndexTableConfig,
) -> BenchResult<LakeSoulTable> {
    let (table_schema, table_schema_arrow_ipc, table_schema_arrow_ipc_json_hash) =
        schema_to_metadata_parts(schema_for(a).as_ref());
    let properties = serde_json::to_string(&LakeSoulTableProperty {
        hash_bucket_num: Some(a.buckets.to_string()),
        vector_index_columns: Some(vector_index_columns_to_json(std::slice::from_ref(
            config,
        ))),
        index_maintenance: a
            .pilot_action
            .is_none()
            .then(|| a.write_entry.maintenance_mode().into()),
        vector_index_maintenance: a.pilot_action.is_some().then(|| "deferred".into()),
        file_format: Some(PhysicalFormat::Vortex.to_string()),
        ..Default::default()
    })
    .map_err(|e| format!("table properties: {e}"))?;
    let mut properties: Value = serde_json::from_str(&properties)
        .map_err(|e| format!("table properties JSON: {e}"))?;
    if a.maintenance_policy == "balanced" {
        properties["vector_maintenance_mode"] = json!("balanced");
    }
    let properties = properties.to_string();
    let info = TableInfo {
        table_id: format!("table_{}", uuid::Uuid::new_v4()),
        table_name: name.into(),
        table_path: qualify_path(root).map_err(|e| format!("qualify root: {e}"))?,
        table_schema,
        table_schema_arrow_ipc,
        table_schema_arrow_ipc_json_hash,
        table_namespace: "default".into(),
        properties,
        partitions: if a.pilot_partitions == 3 {
            format!("{RANGE_COL};{PK}")
        } else {
            format!(";{PK}")
        },
        domain: "public".into(),
        ..Default::default()
    };
    client
        .create_table(info.clone())
        .await
        .map_err(|e| format!("create table: {e}"))?;
    LakeSoulTable::try_new_with_client_and_table_info(client, info)
        .await
        .map_err(|e| format!("open table: {e}"))
}

async fn write_data(
    table: &LakeSoulTable,
    batch: RecordBatch,
    a: &Args,
    options: &HashMap<String, String>,
) -> BenchResult<Vec<FlushOutput>> {
    // Deliberately bypass the SQL sink/execute_upsert: these primitives do not
    // auto-maintain vector indexes. Tindex below invokes maintenance exactly once.
    let mut writer = table
        .get_writer(SecretMap::from(options.clone()))
        .await
        .map_err(|e| format!("create writer: {e}"))?;
    for start in (0..batch.num_rows()).step_by(a.write_batch_size) {
        writer
            .write_record_batch(
                batch.slice(start, (batch.num_rows() - start).min(a.write_batch_size)),
            )
            .await
            .map_err(|e| format!("write data: {e}"))?;
    }
    let outputs = writer
        .flush_and_close()
        .await
        .map_err(|e| format!("flush data: {e}"))?;
    table
        .commit_flush_result(outputs.clone())
        .await
        .map_err(|e| format!("commit data: {e}"))?;
    Ok(outputs)
}

async fn index_state(
    catalog: &VectorCatalog,
    files: &[String],
    root: &str,
) -> BenchResult<Value> {
    let mut prefixes = derive_index_prefixes(files, root, IndexKind::Vector, VECTOR);
    prefixes.sort();
    let mut shards = Vec::new();
    for (prefix, bucket) in prefixes {
        let view = catalog
            .resolve(&prefix)
            .await
            .map_err(|e| format!("resolve index: {e}"))?;
        match view {
            None => {
                shards.push(json!({"prefix": prefix, "bucket": bucket, "present": false}))
            }
            Some(v) => {
                let base_vectors: u64 = v
                    .segments
                    .iter()
                    .filter(|s| s.segment_version == 0)
                    .map(|s| s.num_vectors as u64)
                    .sum();
                let stored_vectors: u64 =
                    v.segments.iter().map(|s| s.num_vectors as u64).sum();
                shards.push(json!({
                    "prefix": prefix, "bucket": bucket, "present": true,
                    "commit_id": v.commit_id, "generation": v.generation, "version": v.version,
                    "mutation_records": v.mutation_records, "has_mutation_head": v.mutation_head.is_some(),
                    "segments": v.segments.len(),
                    "delta_segments": v.segments.iter().filter(|s| s.segment_version > 0).count(),
                    "stored_vectors_including_superseded": stored_vectors,
                    "base_vectors": base_vectors, "delta_vectors": stored_vectors - base_vectors,
                    "segment_bytes": v.segments.iter().map(|s| s.file_size).sum::<u64>(),
                    "covered_data_files": v.segments.iter().flat_map(|s| &s.data_files).collect::<HashSet<_>>().len(),
                }));
            }
        }
    }
    Ok(json!(shards))
}

fn search_context(
    client: MetaDataClientRef,
    core: &CoreArgs,
    a: &Args,
    rerank: &str,
) -> BenchResult<Arc<SessionContext>> {
    let mut config = lakesoul_datafusion::create_lakesoul_session_config()
        .map_err(|e| format!("session config: {e}"))?;
    let mut options = LakeSoulVectorSearchConfig::default();
    options.nprobe = a.nprobe;
    options.rerank = rerank.into();
    options.parallelism = a.search_parallelism;
    options.exact_overfetch = a.exact_overfetch;
    config.options_mut().extensions.insert(options);
    lakesoul_datafusion::create_lakesoul_session_ctx_with_config(client, core, config)
        .map_err(|e| format!("search session: {e}"))
}

fn checkpoint_queries(
    a: &Args,
    latest: &[f32],
    overwritten_ids: &[i64],
) -> (Vec<Vec<f32>>, usize) {
    let rows = latest.len() / a.dim;
    let overwrite_queries = if overwritten_ids.is_empty() {
        0
    } else {
        a.queries.div_ceil(2)
    };
    let queries = (0..a.queries)
        .map(|i| {
            let sample = mix(a.seed ^ i as u64);
            let key = if i < overwrite_queries {
                overwritten_ids[(sample % overwritten_ids.len() as u64) as usize] as usize
            } else {
                (sample % rows as u64) as usize
            };
            let noise = synthetic_vector(a.seed ^ 0x1000, i, 0, a.dim);
            latest[key * a.dim..(key + 1) * a.dim]
                .iter()
                .zip(noise)
                .map(|(&v, n)| v + n * 0.01)
                .collect()
        })
        .collect();
    (queries, overwrite_queries)
}

fn ground_truth(a: &Args, latest: &[f32], queries: &[Vec<f32>]) -> Vec<Vec<i64>> {
    queries
        .iter()
        .map(|query| {
            let mut distances: Vec<(i64, f64)> = latest
                .chunks_exact(a.dim)
                .enumerate()
                .map(|(id, v)| {
                    let d = v
                        .iter()
                        .zip(query)
                        .map(|(&l, &r)| {
                            let delta = l as f64 - r as f64;
                            delta * delta
                        })
                        .sum();
                    (id as i64, d)
                })
                .collect();
            let order =
                |l: &(i64, f64), r: &(i64, f64)| l.1.total_cmp(&r.1).then(l.0.cmp(&r.0));
            if a.topk < distances.len() {
                distances.select_nth_unstable_by(a.topk, order);
                distances.truncate(a.topk);
            }
            distances.sort_unstable_by(order);
            distances.into_iter().map(|(id, _)| id).collect()
        })
        .collect()
}

fn result_ids(batches: &[RecordBatch]) -> BenchResult<Vec<i64>> {
    let mut ids = Vec::new();
    for batch in batches {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("query id must be Int64")?;
        if array.null_count() != 0 {
            return Err("null query PK".into());
        }
        ids.extend(array.values().iter().copied());
    }
    Ok(ids)
}

fn recall_report(
    actual: &[Vec<i64>],
    expected: &[Vec<i64>],
    logical_rows: usize,
) -> Value {
    let mut hits = 0usize;
    let denominator = expected.iter().map(Vec::len).sum::<usize>();
    let mut duplicates = 0usize;
    let mut invalid_keys = 0usize;
    let mut returned_rows = 0usize;
    for (i, ids) in actual.iter().enumerate() {
        let unique: HashSet<i64> = ids.iter().copied().collect();
        duplicates += ids.len() - unique.len();
        returned_rows += ids.len();
        invalid_keys += ids
            .iter()
            .filter(|&&id| id < 0 || id as usize >= logical_rows)
            .count();
        if let Some(want) = expected.get(i) {
            hits += unique.iter().filter(|id| want.contains(id)).count();
        }
    }
    json!({
        "recall_at_k": hits as f64 / denominator.max(1) as f64,
        "returned_queries": actual.len(), "expected_queries": expected.len(),
        "returned_rows": returned_rows, "duplicate_keys": duplicates, "invalid_keys": invalid_keys,
    })
}

fn sql_queries(name: &str, a: &Args, queries: &[Vec<f32>]) -> Vec<String> {
    queries.iter().map(|q| {
        let literal = q.iter().map(ToString::to_string).collect::<Vec<_>>().join(",");
        format!("SELECT id FROM \"lakesoul\".default.{name} ORDER BY array_distance(vec, ARRAY[{literal}]) LIMIT {}", a.topk)
    }).collect()
}

async fn execute_sql(ctx: &SessionContext, sql: &str) -> BenchResult<Vec<RecordBatch>> {
    ctx.sql(sql)
        .await
        .map_err(|e| format!("SQL plan: {e}"))?
        .collect()
        .await
        .map_err(|e| format!("SQL collect: {e}"))
}

fn distribution(latencies: &[f64], queries: usize) -> Value {
    let mut sorted = latencies.to_vec();
    sorted.sort_by(f64::total_cmp);
    let p = |fraction: f64| {
        sorted
            .get(((sorted.len().saturating_sub(1)) as f64 * fraction).round() as usize)
            .copied()
    };
    let total_ms = sorted.iter().sum::<f64>();
    json!({
        "calls": sorted.len(), "queries": queries, "total_ms": total_ms,
        "p50_ms": p(0.5), "p95_ms": p(0.95), "p99_ms": p(0.99),
        "samples_ms": latencies,
        "qps": if total_ms > 0.0 { Some(queries as f64 * 1000.0 / total_ms) } else { None },
    })
}

const VECTOR_COUNTERS: [&str; 9] = [
    "verified_source_index_only",
    "verified_source_index_with_tail",
    "verified_source_mor_fallback",
    "pending_tail_rows",
    "pending_tail_input_bytes",
    "pending_tail_rejected",
    "pending_tail_prepared_shards",
    "pending_tail_prepared_reserved_bytes",
    "pending_tail_snapshot_cache_hit",
];
const VECTOR_DIAGNOSTIC_PREFIX: &str = "vector_diag_";

fn vector_diagnostics_enabled() -> bool {
    std::env::var("LAKESOUL_VECTOR_DIAGNOSTICS").is_ok_and(|value| value == "1")
}

fn executed_counters(
    plan: &dyn ExecutionPlan,
) -> (BTreeMap<String, usize>, BTreeMap<String, u64>) {
    fn visit(
        plan: &dyn ExecutionPlan,
        path: &mut BTreeMap<String, usize>,
        diagnostics: &mut BTreeMap<String, u64>,
    ) {
        if let Some(metrics) = plan.metrics() {
            for metric in metrics.iter() {
                let name = metric.value().name();
                let value = metric.value().as_usize();
                if VECTOR_COUNTERS.contains(&name) {
                    *path.entry(name.to_string()).or_default() += value;
                } else if vector_diagnostics_enabled()
                    && name.starts_with(VECTOR_DIAGNOSTIC_PREFIX)
                {
                    // Diagnostics intentionally use integer counter values. A
                    // `_ns` suffix means nanoseconds; other suffixes are counts.
                    *diagnostics.entry(name.to_string()).or_default() += value as u64;
                }
            }
        }
        for child in plan.children() {
            visit(child.as_ref(), path, diagnostics);
        }
    }
    let mut path: BTreeMap<_, _> = VECTOR_COUNTERS
        .into_iter()
        .map(|name| (name.into(), 0))
        .collect();
    let mut diagnostics = BTreeMap::new();
    visit(plan, &mut path, &mut diagnostics);
    (path, diagnostics)
}

fn diagnostic_summary(counters: &BTreeMap<String, u64>) -> Value {
    let mut stage_ns = BTreeMap::<String, u64>::new();
    let mut units = BTreeMap::<String, &'static str>::new();
    let mut non_time = BTreeMap::<String, u64>::new();
    for (name, &value) in counters {
        if let Some(stage) = name
            .strip_prefix(VECTOR_DIAGNOSTIC_PREFIX)
            .and_then(|name| name.strip_suffix("_ns"))
        {
            *stage_ns.entry(stage.to_string()).or_default() += value;
            units.insert(name.clone(), "nanoseconds");
        } else {
            non_time.insert(name.clone(), value);
            units.insert(name.clone(), "count");
        }
    }
    let stage_ms: BTreeMap<_, _> = stage_ns
        .iter()
        .map(|(stage, ns)| (stage, *ns as f64 / 1_000_000.0))
        .collect();
    json!({
        "raw_metrics": counters,
        "metric_units": units,
        "stage_sums_ns": stage_ns,
        "stage_sums_ms": stage_ms,
        "non_time_counts": non_time,
        "stage_sums_are_attribution_not_slo": true,
    })
}

fn path_class(counters: &BTreeMap<String, usize>) -> &'static str {
    if counters
        .get("verified_source_mor_fallback")
        .copied()
        .unwrap_or(0)
        > 0
    {
        "mor"
    } else if counters
        .get("verified_source_index_with_tail")
        .copied()
        .unwrap_or(0)
        > 0
    {
        "tail"
    } else if counters
        .get("verified_source_index_only")
        .copied()
        .unwrap_or(0)
        > 0
    {
        "index-only"
    } else {
        "unknown"
    }
}

async fn timed_sql(
    ctx: &SessionContext,
    statement: &str,
) -> (
    BenchResult<Vec<RecordBatch>>,
    f64,
    BTreeMap<String, usize>,
    BTreeMap<String, u64>,
) {
    let t = Instant::now();
    let plan = async {
        ctx.sql(statement)
            .await
            .map_err(|e| format!("SQL plan: {e}"))?
            .create_physical_plan()
            .await
            .map_err(|e| format!("physical plan: {e}"))
    }
    .await;
    let plan = match plan {
        Ok(plan) => plan,
        Err(error) => {
            return (
                Err(error),
                t.elapsed().as_secs_f64() * 1000.0,
                BTreeMap::new(),
                BTreeMap::new(),
            );
        }
    };
    let result = collect(plan.clone(), ctx.task_ctx())
        .await
        .map_err(|e| format!("SQL collect: {e}"));
    let elapsed = t.elapsed().as_secs_f64() * 1000.0;
    // Inspection is after the timing boundary, on the plan that actually ran.
    let (counters, diagnostics) = executed_counters(plan.as_ref());
    (result, elapsed, counters, diagnostics)
}

fn cache_snapshot() -> Value {
    let (index_hits, index_misses) = lakesoul_io::index::cache::stats();
    let (pk_hits, pk_misses) = lakesoul_io::pk_locator::cache_stats();
    let disk = lakesoul_io::cache::lakesoul_cache_stats().map(|s| {
        json!({
            "reads": s.total_reads, "misses": s.total_misses, "hit_bytes": s.hit_bytes,
            "miss_bytes": s.miss_bytes, "insert_bytes": s.insert_bytes,
            "usage_bytes": s.usage_bytes, "capacity_bytes": s.capacity_bytes,
        })
    });
    json!({"index_hits": index_hits, "index_misses": index_misses,
        "pk_hits": pk_hits, "pk_misses": pk_misses, "disk": disk})
}

// Planning and collection only are timed. Counters/resources/recall run afterwards.
async fn measure_sql(
    ctx: &SessionContext,
    statements: &[String],
    expected: &[Vec<i64>],
    logical_rows: usize,
    calls: usize,
    targeted_queries: usize,
) -> Value {
    let before = process_memory();
    let cache_before = cache_snapshot();
    let wall = Instant::now();
    let mut timings = Vec::new();
    let mut results = Vec::new();
    let mut wanted = Vec::new();
    let mut raw_counters = BTreeMap::<String, usize>::new();
    let mut classes: BTreeMap<String, usize> = ["index-only", "tail", "mor", "unknown"]
        .into_iter()
        .map(|name| (name.into(), 0))
        .collect();
    let mut query_classes: BTreeMap<String, usize> =
        ["any-tail", "any-mor", "exact-only", "unclassified"]
            .into_iter()
            .map(|name| (name.into(), 0))
            .collect();
    let diagnostics_enabled = vector_diagnostics_enabled();
    let mut diagnostic_counters = BTreeMap::<String, u64>::new();
    let mut samples = Vec::new();
    let mut fd_peak = before["open_fds"].as_u64();
    let mut rss_peak = before["rss_kib"].as_u64();
    let mut error = None;
    let mut failed_call_ms = None;
    let io_accounting = vector_io_accounting_enabled();
    let mut io_totals = VectorIoSnapshot::default();
    let mut accumulate_io = |io: &VectorIoSnapshot| {
        io_totals.gets += io.gets;
        io_totals.heads += io.heads;
        io_totals.ranges += io.ranges;
        io_totals.lists += io.lists;
        io_totals.puts += io.puts;
        io_totals.deletes += io.deletes;
        io_totals.segment_gets += io.segment_gets;
        io_totals.other_gets += io.other_gets;
        io_totals.data_gets += io.data_gets;
        io_totals.data_bytes += io.data_bytes;
        io_totals.segment_bytes += io.segment_bytes;
        io_totals.other_bytes += io.other_bytes;
        io_totals.get_bytes += io.get_bytes;
        io_totals.put_bytes += io.put_bytes;
    };
    for i in 0..calls {
        let qi = i % statements.len();
        let io_before = if io_accounting {
            Some(vector_io_snapshot())
        } else {
            None
        };
        vector_io_paths_begin();
        let (result, elapsed, counters, diagnostics) =
            timed_sql(ctx, &statements[qi]).await;
        let query_paths: Vec<_> = if vector_io_paths_enabled() {
            vector_io_paths_end()
                .into_iter()
                .map(|(path, bytes)| json!({"path": path, "bytes": bytes}))
                .collect()
        } else {
            Vec::new()
        };
        let io =
            io_before.map(|before| VectorIoSnapshot::delta(vector_io_snapshot(), before));
        if let Some(io) = &io {
            accumulate_io(io);
        }
        for (name, value) in &diagnostics {
            *diagnostic_counters.entry(name.clone()).or_default() += value;
        }
        let class = path_class(&counters);
        for (name, value) in &counters {
            *raw_counters.entry(name.clone()).or_default() += value;
        }
        let resources = process_memory();
        fd_peak = fd_peak.max(resources["open_fds"].as_u64());
        rss_peak = rss_peak.max(resources["rss_kib"].as_u64());
        samples.push(json!({"query_index": qi, "latency_ms": elapsed,
            "workload_class": if qi < targeted_queries { "recent-overwrite" } else { "broad" },
            "path_class": class, "status": if result.is_ok() { "ok" } else { "error" },
            "counters": counters, "vector_diagnostics": diagnostics,
            "io": io.map(|io| json!({"gets": io.gets, "heads": io.heads,
                "ranges": io.ranges, "lists": io.lists, "puts": io.puts,
                "deletes": io.deletes, "get_bytes": io.get_bytes,
                "put_bytes": io.put_bytes, "segment_gets": io.segment_gets,
                "other_gets": io.other_gets, "segment_bytes": io.segment_bytes,
                "other_bytes": io.other_bytes, "data_gets": io.data_gets,
                "data_bytes": io.data_bytes})),
            "io_paths": if query_paths.is_empty() { Value::Null } else { json!(query_paths) }}));
        match result {
            Ok(batches) => {
                timings.push(elapsed);
                *classes.entry(class.into()).or_default() += 1;
                if counters
                    .get("verified_source_index_with_tail")
                    .copied()
                    .unwrap_or(0)
                    > 0
                {
                    *query_classes.entry("any-tail".into()).or_default() += 1;
                }
                if counters
                    .get("verified_source_mor_fallback")
                    .copied()
                    .unwrap_or(0)
                    > 0
                {
                    *query_classes.entry("any-mor".into()).or_default() += 1;
                }
                if class == "index-only" {
                    *query_classes.entry("exact-only".into()).or_default() += 1;
                }
                if class == "unknown" {
                    *query_classes.entry("unclassified".into()).or_default() += 1;
                }
                match result_ids(&batches) {
                    Ok(ids) => results.push(ids),
                    Err(e) => {
                        error = Some(e);
                        break;
                    }
                }
                wanted.push(expected[qi].clone());
            }
            Err(e) => {
                error = Some(e);
                failed_call_ms = Some(elapsed);
                break;
            }
        }
    }
    let measured_calls = timings.len();
    let io_report = if io_accounting {
        let q = measured_calls.max(1) as f64;
        let report = json!({
            "queries": measured_calls,
            "requests": io_totals.total_requests(),
            "read_requests": io_totals.read_requests(),
            "gets": io_totals.gets, "heads": io_totals.heads,
            "ranges": io_totals.ranges, "lists": io_totals.lists,
            "puts": io_totals.puts, "deletes": io_totals.deletes,
            "get_bytes": io_totals.get_bytes, "put_bytes": io_totals.put_bytes,
            "segment_gets": io_totals.segment_gets,
            "other_gets": io_totals.other_gets,
            "data_gets": io_totals.data_gets,
            "data_bytes": io_totals.data_bytes,
            "segment_bytes": io_totals.segment_bytes,
            "other_bytes": io_totals.other_bytes,
            "segment_gets_per_query": io_totals.segment_gets as f64 / q,
            "segment_bytes_per_query": io_totals.segment_bytes as f64 / q,
            "gets_per_query": io_totals.gets as f64 / q,
            "read_requests_per_query": io_totals.read_requests() as f64 / q,
            "get_bytes_per_query": io_totals.get_bytes as f64 / q,
        });
        println!("VECTOR_IO_ACCOUNT {report}");
        report
    } else {
        Value::Null
    };
    json!({"status": if error.is_some() { "error" } else { "ok" }, "error": error,
        "failed_call_ms": failed_call_ms, "successful_calls": measured_calls,
        "latency": distribution(&timings, measured_calls),
        "quality": recall_report(&results, &wanted, logical_rows),
        "vector_diagnostics_enabled": diagnostics_enabled,
        "vector_diagnostics": if diagnostics_enabled { diagnostic_summary(&diagnostic_counters) } else { Value::Null },
        "executed_vector_counters": raw_counters, "path_counts": classes,
        "query_class_counts": query_classes,
        "mor_fallback_fraction": if measured_calls == 0 { None } else {
            Some(classes.get("mor").copied().unwrap_or(0) as f64 / measured_calls as f64)
        },
        "mor_fallback_fraction_is_observed_lower_bound": classes.get("unknown").copied().unwrap_or(0) > 0,
        "unclassified_fraction": if measured_calls == 0 { None } else {
            Some(classes.get("unknown").copied().unwrap_or(0) as f64 / measured_calls as f64)
        },
        "io_accounting": io_report,
        "path_samples": samples, "counter_scope": "executed-physical-plan; MOR precedence over tail over index-only; absent counters remain unknown",
        "tail_input_bytes_are_physical_io": false,
        "resources_before": before, "resources_after": process_memory(),
        "sampled_peak_open_fds": fd_peak, "sampled_peak_rss_kib": rss_peak,
        "cache_before": cache_before, "cache_after": cache_snapshot(),
        "wall_ms_including_benchmark_diagnostics": wall.elapsed().as_secs_f64() * 1000.0})
}

async fn measure_batch(
    ctx: &SessionContext,
    name: &str,
    a: &Args,
    queries: &[Vec<f32>],
    expected: &[Vec<i64>],
    logical_rows: usize,
    exact: bool,
) -> Value {
    // Resolve the actual table provider, as in vector_rebuild_bench. Its public
    // API does not expose whether native or legacy verification served a call.
    let lookup = async {
        let catalog = ctx.catalog("lakesoul").ok_or("missing lakesoul catalog")?;
        let schema = catalog.schema("default").ok_or("missing default schema")?;
        schema
            .table(name)
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "missing table".to_string())
    }
    .await;
    let table = match lookup {
        Ok(table) => table,
        Err(e) => {
            return json!({"status": "error", "error": e, "stage": "provider_lookup"});
        }
    };
    let Some(provider) = table.downcast_ref::<LakeSoulTableProvider>() else {
        return json!({"status": "error", "error": "not a LakeSoul provider"});
    };
    let request = VectorBatchRequest {
        column: VECTOR.into(),
        queries: queries.to_vec(),
        top_k: a.topk,
        nprobe: a.nprobe,
        parallelism: a.search_parallelism,
        batch_size: a.query_batch_size,
        exact,
        exact_overfetch: a.exact_overfetch,
        metric: "L2".into(),
    };
    let state = ctx.state();
    let t = Instant::now();
    let result = provider.vector_batch_search(&state, &request).await;
    let elapsed = t.elapsed().as_secs_f64() * 1000.0;
    match result {
        Ok(ids) => json!({
            "status": "ok", "entry": "LakeSoulTableProvider::vector_batch_search",
            "internal_dispatch": "not-exposed-by-provider", "exact": exact,
            "wall_ms": elapsed, "qps": queries.len() as f64 * 1000.0 / elapsed,
            "requested_batch_size": a.query_batch_size,
            "quality": recall_report(&ids, expected, logical_rows),
        }),
        Err(e) => json!({"status": "error", "error": e.to_string(), "wall_ms": elapsed,
            "entry": "LakeSoulTableProvider::vector_batch_search", "exact": exact}),
    }
}

async fn verify_latest(
    table: &LakeSoulTable,
    ctx: &SessionContext,
    latest: &[f32],
    dim: usize,
) -> BenchResult<usize> {
    let batches = table
        .to_dataframe(ctx)
        .await
        .map_err(|e| e.to_string())?
        .collect()
        .await
        .map_err(|e| e.to_string())?;
    let mut seen = vec![false; latest.len() / dim];
    let mut count = 0;
    for batch in &batches {
        let ids = batch
            .column_by_name(PK)
            .and_then(|a| a.as_any().downcast_ref::<Int64Array>())
            .ok_or("verification id must be Int64")?;
        let vectors = batch
            .column_by_name(VECTOR)
            .and_then(|a| a.as_any().downcast_ref::<ListArray>())
            .ok_or("verification vec must be List<Float32>")?;
        for i in 0..batch.num_rows() {
            let id = ids.value(i);
            if ids.is_null(i) || id < 0 || id as usize >= seen.len() || seen[id as usize]
            {
                return Err(format!("unexpected/null/duplicate logical key {id}"));
            }
            if vectors.is_null(i) {
                return Err(format!("null vector for {id}"));
            }
            let values = vectors.value(i);
            let values = values
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or("vector must be Float32")?;
            let start = id as usize * dim;
            if values.null_count() != 0
                || values.values().as_ref() != &latest[start..start + dim]
            {
                return Err(format!("stale or wrong vector for logical key {id}"));
            }
            seen[id as usize] = true;
            count += 1;
        }
    }
    if seen.iter().any(|v| !v) {
        return Err(format!("missing logical rows: {count}/{}", seen.len()));
    }
    Ok(count)
}

async fn checkpoint(
    a: &Args,
    client: MetaDataClientRef,
    core: &CoreArgs,
    table: &LakeSoulTable,
    case: Case,
    round: usize,
    latest: &[f32],
    overwritten_ids: &[i64],
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let oracle_started = Instant::now();
    let (queries, overwrite_queries) = checkpoint_queries(a, latest, overwritten_ids);
    let expected = ground_truth(a, latest, &queries);
    let oracle_ms = oracle_started.elapsed().as_secs_f64() * 1000.0;
    let statements = sql_queries(table.table_name(), a, &queries);
    let rows = latest.len() / a.dim;
    for rerank in ["index", "exact"] {
        let ctx = search_context(client.clone(), core, a, rerank)?;
        // No query warmup before first. This means first at this checkpoint,
        // not a process-cold read: previous checkpoints/builders share caches.
        let first =
            measure_sql(&ctx, &statements, &expected, rows, 1, overwrite_queries).await;
        let steady = measure_sql(
            &ctx,
            &statements,
            &expected,
            rows,
            a.steady,
            overwrite_queries,
        )
        .await;
        let batch = measure_batch(
            &ctx,
            table.table_name(),
            a,
            &queries,
            &expected,
            rows,
            rerank == "exact",
        )
        .await;
        let fallback = if batch["status"] == "error" {
            Some(
                json!({"path": "explicit-serial-sql-loop", "reason": batch["error"],
                "result": measure_sql(&ctx, &statements, &expected, rows, queries.len(), overwrite_queries).await}),
            )
        } else {
            None
        };
        let explain =
            execute_sql(&ctx, &format!("EXPLAIN VERBOSE {}", statements[0])).await;
        let explain = match explain {
            Ok(b) => arrow::util::pretty::pretty_format_batches(&b)
                .map(|v| v.to_string())
                .map_err(|e| e.to_string()),
            Err(e) => Err(e),
        };
        let plan = match explain {
            Ok(text) => {
                json!({"vector_exec_observed": text.contains("LakeSoulVectorSearchExec"), "text": text})
            }
            Err(error) => json!({"error": error}),
        };
        reporter.emit(json!({
            "event": "query_checkpoint", "case": case, "round": round,
            "table": table.table_name(), "logical_rows": rows, "rerank": rerank,
            "first_at_checkpoint": first, "steady_single": steady,
            "provider_batch": batch, "benchmark_fallback": fallback, "explain_after_queries": plan,
            "oracle_ms_excluded": oracle_ms, "oracle": "latest-logical-PK-vectors",
            "query_source": "overwritten-and-broad-latest-vectors-plus-0.01-noise",
            "query_split": {"overwritten_latest_vectors": overwrite_queries,
                "broad_latest_vectors": queries.len() - overwrite_queries,
                "available_overwritten_keys": overwritten_ids.len()},
            "first_is_process_cold": false,
        }))?;
    }
    // Full correctness scan is after all query timings so it cannot warm their
    // payload reads. It checks every vector, not just returned neighbor IDs.
    let ctx = search_context(client, core, a, "exact")?;
    let t = Instant::now();
    let verification = verify_latest(table, &ctx, latest, a.dim).await;
    let elapsed = t.elapsed().as_secs_f64() * 1000.0;
    reporter.emit(
        json!({"event": "latest_table_verification", "case": case, "round": round,
        "status": if verification.is_ok() { "ok" } else { "error" },
        "rows": verification.as_ref().ok(), "error": verification.as_ref().err(),
        "verification_ms_excluded": elapsed}),
    )?;
    verification.map(|_| ())
}

fn process_memory() -> Value {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let kb = |name: &str| {
        status
            .lines()
            .find(|line| line.starts_with(name))
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|v| v.parse::<u64>().ok())
    };
    json!({"rss_kib": kb("VmRSS:"), "peak_rss_kib": kb("VmHWM:"),
        "open_fds": std::fs::read_dir("/proc/self/fd").ok().map(|entries| entries.count())})
}

async fn run_case(
    a: &Args,
    client: MetaDataClientRef,
    core: &CoreArgs,
    case: Case,
    run_dir: &std::path::Path,
    run_id: &str,
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let table_name = format!("vec_upsert_{}_{}", case.name(), run_id);
    let local_root = run_dir.join(case.name());
    let root = a
        .table_root
        .as_ref()
        .map(|p| format!("{}/{}/{}", p.trim_end_matches('/'), run_id, case.name()))
        .unwrap_or_else(|| local_root.to_string_lossy().into_owned());
    let config = index_config(a);
    let base = make_change(a, case, 0, 0);
    let base_batch = record_batch(&base, a.dim)?;
    let bootstrap_started = Instant::now();
    let metadata_started = Instant::now();
    let (table, reused) =
        resolve_table(client.clone(), &table_name, &root, a, &config).await?;
    let create_ms = metadata_started.elapsed().as_secs_f64() * 1000.0;
    let table_name = if reused {
        a.reuse_table.clone().expect("reused table name")
    } else {
        table_name
    };
    reporter.emit(json!({"event": "table_created", "case": case, "table": table_name,
        "table_root": table.table_info().table_path, "metadata_create_ms": create_ms,
        "reused": reused,
        "format": "vortex", "index_maintenance": "explicit-primitive-only", "gc_enabled": false}))?;
    let options = core.s3_options();
    let catalog = client.vector_index_catalog();
    let primary_keys = vec![PK.to_string()];
    let mut latest = Vec::with_capacity(a.n * a.dim);
    let mut last_index_state = json!([]);
    let mut total_data_ms = 0.0;
    let mut total_index_ms = 0.0;
    let mut base_input = (!a.skip_bootstrap).then_some((base, base_batch));
    for round in usize::from(a.skip_bootstrap)..=a.rounds {
        let (change, batch) = match base_input.take() {
            Some(input) => input,
            None => {
                let c = make_change(a, case, round, latest.len() / a.dim);
                let b = record_batch(&c, a.dim)?;
                (c, b)
            }
        };
        let t = Instant::now();
        let data_result = write_data(&table, batch, a, &options).await;
        let data_ms = t.elapsed().as_secs_f64() * 1000.0;
        let outputs = match data_result {
            Ok(outputs) => outputs,
            Err(error) => {
                reporter
                    .emit(json!({"event": "data_write", "case": case, "round": round,
                    "status": "error", "error": error, "tdata_ms": data_ms}))?;
                return Err(format!("{table_name} round {round}: {error}"));
            }
        };
        reporter.emit(json!({"event": "data_write", "case": case, "round": round,
            "status": "ok", "tdata_ms": data_ms, "input_rows": change.ids.len(),
            "overwrites": change.overwrites, "appends": change.ids.len() - change.overwrites,
            "data_files": outputs.len(), "data_bytes": outputs.iter().map(|o| o.object_meta.size).sum::<u64>(),
            "boundary": "get_writer + write_record_batch + flush_and_close + commit_flush_result"}))?;
        let mut partition_files: HashMap<String, (Vec<String>, u64)> = HashMap::new();
        for output in &outputs {
            if !output.file_path.ends_with(".vortex") {
                return Err(format!("non-Vortex data file: {}", output.file_path));
            }
            let entry = partition_files
                .entry(output.partition_desc.clone())
                .or_default();
            entry.0.push(output.file_path.clone());
            entry.1 += output.row_count as u64;
        }
        apply_change(&mut latest, &change, a.dim)?;
        let t = Instant::now();
        let active = client
            .get_data_files_by_table_name(&table_name, "default")
            .await
            .map_err(|e| format!("list active data: {e}"))?;
        let active_metadata_ms = t.elapsed().as_secs_f64() * 1000.0;
        if active.iter().any(|p| !p.ends_with(".vortex")) {
            return Err("active table snapshot contains non-Vortex files".into());
        }
        // Inspect only old present shards, so newly populated buckets do not
        // masquerade as an inline maintenance change.
        let before_refresh =
            index_state(&catalog, &active, &table.table_info().table_path).await?;
        let present_before: Vec<_> = before_refresh
            .as_array()
            .into_iter()
            .flatten()
            .filter(|s| s["present"] == true)
            .cloned()
            .collect();
        let present_last: Vec<_> = last_index_state
            .as_array()
            .into_iter()
            .flatten()
            .filter(|s| s["present"] == true)
            .cloned()
            .collect();
        if present_before != present_last {
            return Err("index changed during primitive data write; external/inline maintenance contaminates Tdata".into());
        }
        let t = Instant::now();
        let index_result = auto_build_vector_index(
            std::slice::from_ref(&config),
            &primary_keys,
            &options,
            &partition_files,
            Some(&active),
            &catalog,
        )
        .await;
        let index_ms = t.elapsed().as_secs_f64() * 1000.0;
        let (built, error) = match index_result {
            Ok(n) => (Some(n), None),
            Err(e) => (None, Some(e.to_string())),
        };
        let state = index_state(&catalog, &active, &table.table_info().table_path).await;
        reporter.emit(json!({"event": "index_refresh", "case": case, "round": round,
            "status": if error.is_some() { "error" } else { "ok" }, "error": error,
            "tindex_ms": index_ms, "primitive_tdata_plus_tindex_ms": data_ms + index_ms,
            "execute_upsert_end_to_end_ms": null, "shards_built": built,
            "active_metadata_ms_excluded": active_metadata_ms, "active_data_files": active.len(),
            "logical_rows": latest.len() / a.dim,
            "index_before": before_refresh, "index_after": state.as_ref().ok(),
            "index_metadata_error": state.as_ref().err(), "memory": process_memory(),
        }))?;
        if let Some(error) = error {
            return Err(format!("{table_name} round {round} index refresh: {error}"));
        }
        last_index_state = state?;
        total_data_ms += data_ms;
        total_index_ms += index_ms;
        if round == 0 {
            reporter.emit(json!({"event": "bootstrap", "case": case, "table": table_name,
                "metadata_create_ms": create_ms, "tdata_ms": data_ms, "tindex_ms": index_ms,
                "wall_ms_including_metadata_diagnostics": bootstrap_started.elapsed().as_secs_f64() * 1000.0,
                "execute_upsert_end_to_end_ms": null}))?;
        }
        if a.checkpoints.contains(&round) {
            checkpoint(
                a,
                client.clone(),
                core,
                &table,
                case,
                round,
                &latest,
                &change.ids[..change.overwrites],
                reporter,
            )
            .await?;
        }
    }
    reporter.emit(json!({"event": "case_complete", "case": case, "table": table_name,
        "table_root": table.table_info().table_path, "logical_rows": latest.len() / a.dim,
        "total_tdata_ms_including_bootstrap": total_data_ms,
        "total_tindex_ms_including_bootstrap": total_index_ms,
        "index_state": last_index_state, "memory": process_memory(), "data_preserved": true}))
}

// Separate from run_case: measure only the public deferred data-write API.
// Index publication belongs to a separately scheduled maintenance worker.
async fn run_execute_case(
    a: &Args,
    client: MetaDataClientRef,
    core: &CoreArgs,
    case: Case,
    run_dir: &std::path::Path,
    run_id: &str,
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let table_name = format!("vec_upsert_api_{}_{}", case.name(), run_id);
    let root = a
        .table_root
        .as_ref()
        .map(|p| format!("{}/{}/{}", p.trim_end_matches('/'), run_id, case.name()))
        .unwrap_or_else(|| run_dir.join(case.name()).to_string_lossy().into_owned());
    let config = index_config(a);
    let base = make_change(a, case, 0, 0);
    let base_batch = record_batch(&base, a.dim)?;
    let bootstrap_started = Instant::now();
    let t = Instant::now();
    let table = create_table(client.clone(), &table_name, &root, a, &config).await?;
    let create_ms = t.elapsed().as_secs_f64() * 1000.0;
    reporter.emit(
        json!({"event": "table_created", "case": case, "table": table_name,
        "table_root": table.table_info().table_path, "metadata_create_ms": create_ms,
        "format": "vortex", "index_maintenance": "deferred", "gc_enabled": false}),
    )?;
    let catalog = client.vector_index_catalog();
    let mut latest = Vec::with_capacity(a.n * a.dim);
    let mut last_index_state = json!([]);
    let mut total_api_ms = 0.0;
    let mut base_input = Some((base, base_batch));
    let mut final_ack: Option<(Instant, u64)> = None;
    let mut final_overwritten_ids = Vec::new();
    for round in 0..=a.rounds {
        let (change, batch) = match base_input.take() {
            Some(input) => input,
            None => {
                let change = make_change(a, case, round, latest.len() / a.dim);
                let batch = record_batch(&change, a.dim)?;
                (change, batch)
            }
        };
        // Exactly the public API call is timed. On failure it may already have
        // committed data; do not retry or perform a second index refresh.
        // Metric snapshots bracket the call but are taken outside its timer.
        let metrics_before = bench_metric_snapshot();
        let io_before = vector_io_accounting_enabled().then(vector_io_snapshot);
        vector_io_paths_begin();
        let t = Instant::now();
        let api_error = if a.writers <= 1 {
            table
                .execute_upsert(batch)
                .await
                .err()
                .map(|error| error.to_string())
        } else {
            // Several clients submit disjoint row ranges concurrently on the
            // same table, exercising the admission and queue CAS paths.
            let mut batches = Vec::with_capacity(a.writers);
            for writer in 0..a.writers {
                let start = writer * change.ids.len() / a.writers;
                let end = (writer + 1) * change.ids.len() / a.writers;
                let part = Change {
                    ids: change.ids[start..end].to_vec(),
                    vectors: change.vectors[start * a.dim..end * a.dim].to_vec(),
                    overwrites: change.overwrites * (end - start)
                        / change.ids.len().max(1),
                };
                batches.push(record_batch(&part, a.dim)?);
            }
            let mut outcomes = futures::future::join_all(
                batches.iter().map(|b| table.execute_upsert(b.clone())),
            )
            .await;
            let _ = &batch;
            outcomes
                .iter_mut()
                .find_map(|outcome| outcome.as_ref().err().map(|error| error.to_string()))
        };
        let api_ms = t.elapsed().as_secs_f64() * 1000.0;
        let io_write =
            io_before.map(|before| VectorIoSnapshot::delta(vector_io_snapshot(), before));
        let read_paths_json = if vector_io_paths_enabled() {
            let paths: Vec<_> = vector_io_paths_end()
                .into_iter()
                .map(|(path, bytes)| json!({"path": path, "bytes": bytes}))
                .collect();
            json!(paths)
        } else {
            Value::Null
        };
        let io_write_json = io_write.map(|io| {
            let rows = change.ids.len().max(1) as f64;
            json!({
                "gets": io.gets, "heads": io.heads, "ranges": io.ranges,
                "lists": io.lists, "puts": io.puts, "deletes": io.deletes,
                "get_bytes": io.get_bytes, "put_bytes": io.put_bytes,
                "segment_gets": io.segment_gets, "segment_bytes": io.segment_bytes,
                "other_gets": io.other_gets, "other_bytes": io.other_bytes,
                "data_gets": io.data_gets, "data_bytes": io.data_bytes,
                "put_bytes_per_input_row": io.put_bytes as f64 / rows,
            })
        });
        // This is the public API return boundary, deliberately not advertised
        // as the Native commit timestamp. Diagnostics/verification come later.
        let ack_started = Instant::now();
        let ack_unix_ms = unix_ms();
        if a.drain_final_ms.is_some() && round == a.rounds {
            final_ack = Some((ack_started, ack_unix_ms));
            final_overwritten_ids = change.ids[..change.overwrites].to_vec();
        }
        if round == a.rounds {
            reporter.emit(json!({"event":"writes_stopped","case":case,"table":table_name,
                "table_id":table.table_info().table_id,"round":round,"ack_unix_ms":ack_unix_ms,
                "writes_stopped_unix_ms":unix_ms(),
                "source_version_recorded_after_stop":a.drain_final_ms.is_some()}))?;
        }
        let metrics_after = bench_metric_snapshot();
        let vector_index_build_ms = (metrics_after.0 - metrics_before.0) * 1000.0;
        let vector_index_builds = metrics_after.1.saturating_sub(metrics_before.1);
        let metadata_commit_ms = (metrics_after.2 - metrics_before.2) * 1000.0;
        let metadata_commits = metrics_after.3.saturating_sub(metrics_before.3);
        let (active, active_metadata_ms, state) = if a.drain_final_ms.is_some() {
            // The explicit drain experiment avoids four per-round catalog
            // resolves/list calls: those diagnostics can create write gaps and
            // let the worker catch up between API calls. Final state is read
            // only after the measured drain.
            (Ok(Vec::new()), 0.0, Ok(last_index_state.clone()))
        } else {
            let t = Instant::now();
            let active = client
                .get_data_files_by_table_name(&table_name, "default")
                .await
                .map_err(|e| format!("list active data: {e}"));
            let active_metadata_ms = t.elapsed().as_secs_f64() * 1000.0;
            let state = match &active {
                Ok(files) => {
                    index_state(&catalog, files, &table.table_info().table_path).await
                }
                Err(error) => Err(format!("index diagnostics unavailable: {error}")),
            };
            (active, active_metadata_ms, state)
        };
        reporter.emit(json!({"event": "execute_upsert", "case": case, "round": round,
            "table": table_name, "status": if api_error.is_some() { "error" } else { "ok" },
            "error": api_error, "execute_upsert_end_to_end_ms": api_ms,
            "vector_index_build_ms": vector_index_build_ms,
            "vector_index_builds": vector_index_builds,
            "metadata_commit_ms": metadata_commit_ms,
            "metadata_commits": metadata_commits,
            "metric_delta_note": "deltas of cumulative process histograms across this call; snapshot taken outside the timed window",
            "timestamp_unix_ms": unix_ms(),
            "api_ack_unix_ms": ack_unix_ms,
            "tdata_ms": null, "tindex_ms": null, "primitive_tdata_plus_tindex_ms": null,
            "boundary": "LakeSoulTable::execute_upsert(batch) only; deferred vector maintenance",
            "input_rows": change.ids.len(), "overwrites": change.overwrites,
            "appends": change.ids.len() - change.overwrites,
            "logical_rows_after_success": if api_error.is_none() {
                Some(latest.len() / a.dim + change.ids.len() - change.overwrites)
            } else { None },
            "data_may_already_be_committed_on_error": api_error.is_some(), "retried": false,
            "active_metadata_ms_excluded": active_metadata_ms,
            "active_data_files": if a.drain_final_ms.is_some() { None } else { active.as_ref().ok().map(Vec::len) },
            "active_metadata_error": active.as_ref().err(),
            "io_write": io_write_json, "io_read_paths": read_paths_json,
            "index_before": last_index_state, "index_after": state.as_ref().ok(),
            "index_metadata_error": state.as_ref().err(), "memory": process_memory(),
        }))?;
        if let Some(error) = api_error {
            return Err(format!(
                "{table_name} round {round} execute_upsert: {error}; data may already be committed; not retried"
            ));
        }
        if a.drain_final_ms.is_none() {
            let active = active?;
            if active.iter().any(|path| !path.ends_with(".vortex")) {
                return Err("active API table snapshot contains non-Vortex files".into());
            }
            last_index_state = state?;
        }
        apply_change(&mut latest, &change, a.dim)?;
        total_api_ms += api_ms;
        if round == 0 {
            reporter.emit(json!({"event": "bootstrap", "case": case, "table": table_name,
                "metadata_create_ms": create_ms, "execute_upsert_end_to_end_ms": api_ms,
                "tdata_ms": null, "tindex_ms": null, "primitive_tdata_plus_tindex_ms": null,
                "wall_ms_including_metadata_diagnostics": bootstrap_started.elapsed().as_secs_f64() * 1000.0}))?;
        }
        if a.checkpoints.contains(&round)
            && !(a.drain_final_ms.is_some() && round == a.rounds)
        {
            checkpoint(
                a,
                client.clone(),
                core,
                &table,
                case,
                round,
                &latest,
                &change.ids[..change.overwrites],
                reporter,
            )
            .await?;
        }
    }
    if let Some(timeout_ms) = a.drain_final_ms {
        let (ack_started, ack_unix_ms) =
            final_ack.ok_or_else(|| "drain ACK boundary was not captured".to_string())?;
        let snapshot = client
            .vector_batch_metadata(&table.table_info().table_id)
            .await
            .map_err(|error| format!("final source snapshot: {error}"))?
            .ok_or_else(|| "table disappeared after writes stopped".to_string())?;
        let [partition] = snapshot.partitions.as_slice() else {
            return Err("final drain supports exactly one partition".into());
        };
        if partition.partition_desc != "-5" {
            return Err(format!(
                "unsupported drain partition {}",
                partition.partition_desc
            ));
        }
        let files = snapshot
            .data_files
            .iter()
            .filter(|file| file.partition_desc == partition.partition_desc)
            .map(|file| file.path.clone())
            .collect::<Vec<_>>();
        if files.iter().any(|path| !path.ends_with(".vortex")) {
            return Err("final active source snapshot contains non-Vortex files".into());
        }
        reporter.emit(json!({"event":"drain_target","case":case,"table":table_name,
            "ack_unix_ms":ack_unix_ms,"source_partition_version":partition.version,
            "active_source_files":files.len(),"source_snapshot_read_in_drain_window":true}))?;
        last_index_state = maintenance_drain::wait_for_current(
            client.as_ref(),
            &table.table_info(),
            &files,
            a.buckets,
            partition.version,
            ack_started,
            ack_unix_ms,
            timeout_ms,
            reporter,
        )
        .await?;
        checkpoint(
            a,
            client.clone(),
            core,
            &table,
            case,
            a.rounds,
            &latest,
            &final_overwritten_ids,
            reporter,
        )
        .await?;
    }
    reporter.emit(json!({"event": "case_complete", "case": case, "table": table_name,
        "table_root": table.table_info().table_path, "logical_rows": latest.len() / a.dim,
        "timestamp_unix_ms": unix_ms(), "index_state_after_true_drain": a.drain_final_ms.is_some(),
        "total_execute_upsert_end_to_end_ms_including_bootstrap": total_api_ms,
        "total_tdata_ms_including_bootstrap": null, "total_tindex_ms_including_bootstrap": null,
        "index_state": last_index_state, "memory": process_memory(), "data_preserved": true}))
}

// Opt-in pilot state. These files contain generator inputs and metadata fences,
// not a second persisted vector dataset. Query mode rebuilds its oracle in RAM.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct PilotTable {
    role: String,
    table_id: String,
    table_name: String,
    table_path: String,
    round: usize,
    logical_fingerprint: String,
    stamp: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PilotManifest {
    version: u32,
    database: String,
    fixture_id: String,
    phase: String,
    args: Args,
    history: PilotTable,
    clean: PilotTable,
    compaction_receipt: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct CompactionReceipt {
    database: String,
    source_revision: String,
    native_profile: String,
    native_io_sha256: String,
    native_metadata_sha256: String,
    listener_stopped: bool,
    partitions: Vec<CompactedPartition>,
}

#[derive(Debug, Deserialize)]
struct CompactedPartition {
    table_id: String,
    partition_desc: String,
    version: i32,
    compaction_commit_ids: Vec<String>,
}

fn read_manifest(path: &std::path::Path) -> BenchResult<PilotManifest> {
    let source = std::fs::read_to_string(path)
        .map_err(|e| format!("manifest {}: {e}", path.display()))?;
    let manifest: PilotManifest =
        serde_json::from_str(&source).map_err(|e| format!("manifest JSON: {e}"))?;
    if manifest.version != 1 || manifest.args.pilot_action.is_none() {
        return Err("unsupported pilot manifest".into());
    }
    Ok(manifest)
}

fn resolve_pilot_args(a: Args) -> BenchResult<Args> {
    if let Some(path) = &a.reuse_manifest {
        let manifest = read_manifest(path)?;
        let action = a.pilot_action.unwrap_or(PilotAction::Query);
        if action == PilotAction::Prepare {
            return Err("prepare cannot reuse a manifest".into());
        }
        let mut frozen = manifest.args;
        // Generator/ANN/query counts and thread count come from the manifest.
        // Only orchestration and output controls may differ between processes.
        frozen.pilot_action = Some(action);
        frozen.reuse_manifest = Some(path.clone());
        frozen.compaction_receipt = a.compaction_receipt;
        frozen.pilot_steps = a.pilot_steps;
        frozen.pilot_target = a.pilot_target;
        frozen.pilot_rerank = a.pilot_rerank;
        frozen.live_seconds = a.live_seconds;
        frozen.live_updates = a.live_updates;
        frozen.live_from_round = a.live_from_round;
        frozen.live_interval_ms = a.live_interval_ms;
        frozen.live_calls = a.live_calls;
        frozen.live_warmup = a.live_warmup;
        frozen.work_dir = a.work_dir;
        frozen.out = a.out;
        if a.compaction_state != Args::default().compaction_state {
            frozen.compaction_state = a.compaction_state;
        }
        Ok(frozen)
    } else {
        if a.pilot_action
            .is_some_and(|action| action != PilotAction::Prepare)
        {
            return Err("this pilot action requires --reuse-manifest".into());
        }
        Ok(a)
    }
}

fn latest_at(a: &Args, case: Case, round: usize) -> BenchResult<(Vec<f32>, Vec<i64>)> {
    let mut latest = Vec::with_capacity(a.n * a.dim);
    let mut overwritten = Vec::new();
    for revision in 0..=round {
        let change = make_change(a, case, revision, latest.len() / a.dim);
        apply_change(&mut latest, &change, a.dim)?;
        overwritten = change.ids[..change.overwrites].to_vec();
    }
    Ok((latest, overwritten))
}

fn fingerprint(values: &[f32]) -> String {
    let mut hash = 0xcbf29ce484222325u64;
    for value in values {
        for byte in value.to_bits().to_le_bytes() {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3);
        }
    }
    format!("fnv1a-f32le:{hash:016x}")
}

async fn pilot_database(client: &MetaDataClient) -> BenchResult<String> {
    let pool = client.pooled_client().lock().await.clone();
    let row = pool
        .query_opt(
            "select current_database()",
            lakesoul_metadata::QueryType::RW,
            &[],
        )
        .await
        .map_err(|e| e.to_string())?
        .ok_or("database name unavailable")?;
    let name: String = row.get(0);
    if name == "ls_upsert_perf_e727fc88ab"
        || name == "lakesoul_test"
        || name.contains("_qa_")
        || !name.starts_with("ls_vector_pilot_")
    {
        return Err("pilot requires its own ls_vector_pilot_<unique> database; old benchmark/QA databases are forbidden".into());
    }
    Ok(name)
}

fn pilot_storage(root: &str) -> Value {
    let path = if let Some(path) = root.strip_prefix("file://") {
        path
    } else if root.starts_with('/') {
        root
    } else {
        return json!({"physical_listing_supported": false});
    };
    let mut stack = vec![PathBuf::from(path)];
    let mut files = 0u64;
    let mut bytes = 0u64;
    let mut index_files = 0u64;
    let mut index_bytes = 0u64;
    let mut vortex_files = 0u64;
    let mut parquet_files = 0u64;
    let mut errors = 0u64;
    while let Some(directory) = stack.pop() {
        let entries = match std::fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(_) => {
                errors += 1;
                continue;
            }
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(_) => {
                    errors += 1;
                    continue;
                }
            };
            let metadata = match entry.metadata() {
                Ok(m) => m,
                Err(_) => {
                    errors += 1;
                    continue;
                }
            };
            if entry.file_type().map(|t| t.is_symlink()).unwrap_or(true) {
                continue;
            }
            if metadata.is_dir() {
                stack.push(entry.path());
            } else if metadata.is_file() {
                files += 1;
                bytes += metadata.len();
                if entry.path().extension().is_some_and(|ext| ext == "vortex") {
                    vortex_files += 1;
                }
                if entry.path().extension().is_some_and(|ext| ext == "parquet") {
                    parquet_files += 1;
                }
                if entry
                    .path()
                    .components()
                    .any(|part| part.as_os_str() == "_vector_index")
                {
                    index_files += 1;
                    index_bytes += metadata.len();
                }
            }
        }
    }
    json!({"physical_listing_supported": true, "files": files, "bytes": bytes,
        "index_files_including_retained_and_staging": index_files,
        "index_bytes_including_retained_and_staging": index_bytes,
        "vortex_files": vortex_files, "parquet_files": parquet_files, "listing_errors": errors})
}

async fn observe_pilot_table(
    client: &MetaDataClient,
    table: &PilotTable,
) -> BenchResult<(TableInfo, Value, Value)> {
    let snapshot = client
        .vector_batch_metadata(&table.table_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("pilot table no longer exists")?;
    let info = snapshot.table_info;
    if info.table_name != table.table_name || info.table_path != table.table_path {
        return Err("pilot table identity changed".into());
    }
    let properties: Value =
        serde_json::from_str(&info.properties).map_err(|e| e.to_string())?;
    if (properties["vector_index_maintenance"] != "deferred"
        && properties["index_maintenance"] != "deferred")
        || !lakesoul_datafusion::vector_maintenance::balanced_policy_enabled(
            &info.properties,
        )
        || properties["file_format"] != "vortex"
        || snapshot
            .data_files
            .iter()
            .any(|f| !f.path.ends_with(".vortex"))
    {
        return Err("pilot table lost its deferred/balanced/Vortex contract".into());
    }
    let mut partitions = Vec::new();
    for part in snapshot.partitions {
        let commits: Vec<String> = part
            .snapshot
            .iter()
            .map(|id| uuid::Uuid::from_u64_pair(id.high, id.low).to_string())
            .collect();
        partitions.push(
            json!({"partition": part.partition_desc, "version": part.version,
            "commit_op": part.commit_op, "snapshot": commits}),
        );
    }
    partitions.sort_by_key(|p| p["partition"].as_str().unwrap_or_default().to_string());
    let mut heads = BTreeMap::new();
    let mut states = BTreeMap::new();
    for (prefix, view) in snapshot.index_views {
        heads.insert(
            prefix.clone(),
            json!([view.commit_id, view.generation, view.version]),
        );
        states.insert(prefix, json!({"commit_id": view.commit_id, "generation": view.generation,
            "version": view.version, "mutation_records": view.mutation_records,
            "segments": view.segments.len(),
            "stored_vectors_including_superseded": view.segments.iter().map(|s| u64::from(s.num_vectors)).sum::<u64>(),
            "segment_bytes": view.segments.iter().map(|s| s.file_size).sum::<u64>()}));
    }
    let files: Vec<Value> = snapshot.data_files.iter().map(|file| json!({"path": file.path,
        "partition": file.partition_desc, "size": file.size, "columns": file.file_exist_cols})).collect();
    let stamp = json!({"table_id": table.table_id, "schema": info.table_schema,
        "schema_ipc": info.table_schema_arrow_ipc, "schema_hash": info.table_schema_arrow_ipc_json_hash,
        "properties": properties, "partitions": partitions, "files_in_logical_order": files,
        "index_heads": heads});
    let storage = pilot_storage(&table.table_path);
    if storage["parquet_files"].as_u64().unwrap_or(0) != 0 {
        return Err("pilot root contains physical Parquet data".into());
    }
    let diagnostics = json!({"active_data_files": snapshot.data_files.len(),
        "active_files_with_unknown_size": snapshot.data_files.iter().filter(|f| f.size <= 0).count(),
        "active_data_bytes_from_metadata": snapshot.data_files.iter().map(|f| f.size.max(0) as u64).sum::<u64>(),
        "index_state": states, "storage": storage, "memory": process_memory()});
    Ok((info, stamp, diagnostics))
}

async fn require_pilot_stamp(
    client: &MetaDataClient,
    table: &PilotTable,
) -> BenchResult<TableInfo> {
    let (info, stamp, _) = observe_pilot_table(client, table).await?;
    if stamp != table.stamp {
        return Err(format!(
            "{} source/index snapshot drifted; create a new manifest after the authorized phase",
            table.role
        ));
    }
    Ok(info)
}

fn save_pilot_manifest(
    manifest: &PilotManifest,
    directory: &std::path::Path,
    tag: &str,
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let path = directory.join(format!("pilot-{tag}.json"));
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(|e| e.to_string())?;
    serde_json::to_writer_pretty(file, manifest).map_err(|e| e.to_string())?;
    reporter.emit(
        json!({"event": "pilot_manifest", "path": path, "phase": manifest.phase,
        "history_round": manifest.history.round, "clean_round": manifest.clean.round,
        "same_latest_logical_data": manifest.history.round == manifest.clean.round
            && manifest.history.logical_fingerprint == manifest.clean.logical_fingerprint,
        "database": manifest.database}),
    )
}

async fn pilot_require_complete_proof(
    client: &MetaDataClient,
    table: &PilotTable,
) -> BenchResult<()> {
    let snapshot = client
        .vector_batch_metadata(&table.table_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("pilot table disappeared after catchup")?;
    if snapshot.index_views.is_empty() {
        return Err("catchup published no index views".into());
    }
    let store = client.vector_index_catalog().source_store().await;
    let mut covered = BTreeSet::new();
    for (prefix, view) in &snapshot.index_views {
        let proof = store
            .lookup(view.commit_id)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("catchup did not publish a verified source proof")?;
        let token = store
            .head_token(prefix)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("index head disappeared after catchup")?;
        if !proof.visibility_complete
            || proof.table_id != table.table_id
            || proof.column != VECTOR
            || !token.table_guard_current
            || token.commit_id != view.commit_id
            || token.current_partition_version != Some(proof.source_partition_version)
        {
            return Err("catchup source proof is incomplete or stale".into());
        }
        proof.validate().map_err(|e| e.to_string())?;
        covered.extend(proof.source_files.iter().map(|file| file.path.clone()));
    }
    let active = snapshot
        .data_files
        .iter()
        .map(|file| lakesoul_metadata::index_source::canonical_source_path(&file.path))
        .collect::<lakesoul_metadata::Result<BTreeSet<_>>>()
        .map_err(|e| e.to_string())?;
    if active != covered {
        return Err("verified proofs do not cover the complete active source".into());
    }
    Ok(())
}

async fn pilot_catchup(
    a: &Args,
    client: &MetaDataClient,
    core: &CoreArgs,
    table: &PilotTable,
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let t = Instant::now();
    let report =
        lakesoul_datafusion::vector_maintenance::maintain_verified_vector_indexes(
            client,
            &table.table_id,
            &[PK.into()],
            &core.s3_options(),
        )
        .await;
    let elapsed = t.elapsed().as_secs_f64() * 1000.0;
    match report {
        Ok(report) => {
            pilot_require_complete_proof(client, table).await?;
            reporter.emit(json!({"event": "pilot_index_catchup", "table": table.table_name,
                "role": table.role, "tindex_ms": elapsed, "published": report.published,
                "rebuilt": report.rebuilt, "delta": report.delta, "noop": report.noop,
                "source_proof_complete": true,
                "execute_upsert_end_to_end_ms": null, "maintenance_policy": a.maintenance_policy}))
        }
        Err(error) => {
            reporter.emit(json!({"event": "pilot_index_catchup", "status": "error", "error": error.to_string(), "tindex_ms": elapsed}))?;
            Err(format!("pilot catchup: {error}"))
        }
    }
}

async fn confirm_compaction(
    client: &MetaDataClient,
    manifest: &PilotManifest,
    raw_receipt: &Value,
) -> BenchResult<()> {
    confirm_compaction_with_appends(client, manifest, raw_receipt, 0).await
}

async fn confirm_compaction_with_appends(
    client: &MetaDataClient,
    manifest: &PilotManifest,
    raw_receipt: &Value,
    history_appends: usize,
) -> BenchResult<()> {
    use lakesoul_metadata_proto::entity::{CommitOp, FileOp};
    let receipt: CompactionReceipt = serde_json::from_value(raw_receipt.clone())
        .map_err(|e| format!("compaction receipt: {e}"))?;
    let sha = |s: &str| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit());
    if receipt.database != manifest.database
        || !receipt.listener_stopped
        || receipt.native_profile != "profiling"
        || receipt.source_revision.is_empty()
        || !sha(&receipt.native_io_sha256)
        || !sha(&receipt.native_metadata_sha256)
    {
        return Err("seal requires the parent-confirmed current profiling native compaction receipt and stopped listener".into());
    }
    for (table, appends) in [(&manifest.history, history_appends), (&manifest.clean, 0)] {
        let snapshot = client
            .vector_batch_metadata(&table.table_id)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("table disappeared during compaction validation")?;
        if appends > 0 && snapshot.partitions.len() != 1 {
            return Err("the replay append witness requires one partition".into());
        }
        for part in snapshot.partitions {
            let expected = receipt
                .partitions
                .iter()
                .find(|p| {
                    p.table_id == table.table_id
                        && p.partition_desc == part.partition_desc
                })
                .ok_or("parent receipt is missing a fixture partition")?;
            let ids: Vec<String> = part
                .snapshot
                .iter()
                .map(|id| uuid::Uuid::from_u64_pair(id.high, id.low).to_string())
                .collect();
            let current_op = if appends == 0 {
                CommitOp::CompactionCommit
            } else {
                CommitOp::AppendCommit
            };
            if expected
                .version
                .checked_add(i32::try_from(appends).map_err(|e| e.to_string())?)
                != Some(part.version)
                || part.commit_op != current_op as i32
                || expected.compaction_commit_ids.is_empty()
                || ids.len() != expected.compaction_commit_ids.len() + appends
                || !ids.starts_with(&expected.compaction_commit_ids)
            {
                return Err("parent-confirmed compaction snapshot no longer matches current partition".into());
            }
            for (ordinal, id) in ids.iter().enumerate() {
                let commit = client
                    .get_single_data_commit_info(
                        &table.table_id,
                        &part.partition_desc,
                        id,
                    )
                    .await
                    .map_err(|e| e.to_string())?
                    .ok_or("compaction commit disappeared")?;
                let after_compaction = ordinal >= expected.compaction_commit_ids.len();
                let expected_op = if after_compaction {
                    CommitOp::AppendCommit
                } else {
                    CommitOp::CompactionCommit
                };
                if !commit.committed
                    || commit.commit_op != expected_op as i32
                    || (after_compaction
                        && (commit.file_ops.is_empty()
                            || commit
                                .file_ops
                                .iter()
                                .any(|file| file.file_op() != FileOp::Add)))
                {
                    return Err("replay requires committed compaction records followed by its add-only append suffix".into());
                }
            }
        }
    }
    Ok(())
}

async fn pilot_query_window(
    a: &Args,
    client: MetaDataClientRef,
    core: &CoreArgs,
    table: &PilotTable,
    process_first: bool,
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let info = require_pilot_stamp(&client, table).await?;
    let (latest, overwritten) = latest_at(a, a.cases[0], table.round)?;
    if fingerprint(&latest) != table.logical_fingerprint {
        return Err("oracle fingerprint differs from manifest".into());
    }
    let oracle_started = Instant::now();
    let (queries, targeted) = checkpoint_queries(a, &latest, &overwritten);
    let expected = ground_truth(a, &latest, &queries);
    let oracle_ms = oracle_started.elapsed().as_secs_f64() * 1000.0;
    let statements = sql_queries(&table.table_name, a, &queries);
    let reranks: Vec<&str> = if a.pilot_rerank == "both" {
        vec!["index", "exact"]
    } else {
        vec![&a.pilot_rerank]
    };
    let mut good = true;
    for (mode_index, rerank) in reranks.into_iter().enumerate() {
        let ctx = search_context(client.clone(), core, a, rerank)?;
        let first = measure_sql(
            &ctx,
            &statements,
            &expected,
            latest.len() / a.dim,
            1,
            targeted,
        )
        .await;
        let steady = measure_sql(
            &ctx,
            &statements,
            &expected,
            latest.len() / a.dim,
            a.steady,
            targeted,
        )
        .await;
        for sample in [&first, &steady] {
            good &= sample["status"] == "ok"
                && sample["quality"]["duplicate_keys"] == 0
                && sample["quality"]["invalid_keys"] == 0
                && sample["quality"]["returned_rows"].as_u64()
                    == sample["quality"]["expected_queries"]
                        .as_u64()
                        .map(|n| n * a.topk as u64);
        }
        reporter.emit(json!({"event": "pilot_query_window", "role": table.role, "table": table.table_name,
            "round": table.round, "rerank": rerank, "logical_fingerprint": table.logical_fingerprint,
            "logical_rows": latest.len() / a.dim, "first": first, "steady": steady,
            "first_is_process_first_vector_query": process_first && mode_index == 0,
            "os_page_cache_flushed": false, "metadata_preflight_before_first": true,
            "query_split": {"recent_overwrite": targeted, "broad": queries.len() - targeted},
            "oracle_ms_excluded": oracle_ms, "snapshot_valid_after_queries": require_pilot_stamp(&client, table).await.is_ok(),
            "descriptor_bytes_are_physical_io": false}))?;
    }
    // Compare all visible vectors after timing. A changed snapshot invalidates
    // the complete window even if individual queries returned plausible IDs.
    require_pilot_stamp(&client, table).await?;
    let opened = LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info)
        .await
        .map_err(|e| e.to_string())?;
    let ctx = search_context(client.clone(), core, a, "exact")?;
    let t = Instant::now();
    let verified = verify_latest(&opened, &ctx, &latest, a.dim).await;
    reporter.emit(json!({"event": "pilot_latest_verification", "role": table.role, "round": table.round,
        "status": if verified.is_ok() { "ok" } else { "error" }, "rows": verified.as_ref().ok(),
        "error": verified.as_ref().err(), "verification_ms_excluded": t.elapsed().as_secs_f64() * 1000.0}))?;
    verified?;
    require_pilot_stamp(&client, table).await?;
    if !good {
        return Err(
            "pilot query error or invalid/duplicate/missing result rows; inspect JSONL"
                .into(),
        );
    }
    Ok(())
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

// Only live actions permit changing DATA/index frontiers. Table lifetime,
// definition, ANN configuration and logical values remain fixed.
async fn live_observation(
    a: &Args,
    client: &MetaDataClient,
    table: &PilotTable,
) -> BenchResult<(TableInfo, Value, Value)> {
    let (info, stamp, stats) = observe_pilot_table(client, table).await?;
    for key in [
        "table_id",
        "schema",
        "schema_ipc",
        "schema_hash",
        "properties",
    ] {
        if table.stamp.get(key).is_none() || stamp.get(key) != table.stamp.get(key) {
            return Err(format!("live {} definition changed: {key}", table.role));
        }
    }
    let expected_partition_spec = if a.pilot_partitions == 3 {
        format!("{RANGE_COL};{PK}")
    } else {
        format!(";{PK}")
    };
    if info.table_namespace != "default" || info.partitions != expected_partition_spec {
        return Err("live fixture changed its frozen partition definition".into());
    }
    let declared = &stamp["properties"]["vector_index_columns"];
    let declared: Value = if let Some(raw) = declared.as_str() {
        serde_json::from_str(raw).map_err(|e| format!("vector config: {e}"))?
    } else {
        declared.clone()
    };
    let expected: Value =
        serde_json::from_str(&vector_index_columns_to_json(&[index_config(a)]))
            .map_err(|e| e.to_string())?;
    if declared != expected {
        return Err(
            "live ANN configuration differs from frozen generator/index inputs".into(),
        );
    }
    let previous_parts = table.stamp["partitions"]
        .as_array()
        .ok_or("missing manifest partition versions")?;
    let current_parts = stamp["partitions"]
        .as_array()
        .ok_or("missing current partition versions")?;
    if previous_parts.len() != current_parts.len() {
        return Err("live partition lifetime changed".into());
    }
    for old in previous_parts {
        let current = current_parts
            .iter()
            .find(|p| p["partition"] == old["partition"])
            .ok_or("live partition disappeared")?;
        let version = current["version"]
            .as_i64()
            .ok_or("invalid current source version")?;
        let previous_version = old["version"]
            .as_i64()
            .ok_or("invalid frozen source version")?;
        if version < previous_version || (version == previous_version && current != old) {
            return Err("live DATA snapshot rewound".into());
        }
    }
    for (prefix, old) in table.stamp["index_heads"]
        .as_object()
        .ok_or("missing frozen index heads")?
    {
        let current = stamp["index_heads"]
            .get(prefix)
            .ok_or("live index head disappeared")?;
        let revision = |head: &Value| -> BenchResult<(u64, u64)> {
            Ok((
                head[1].as_u64().ok_or("invalid index generation")?,
                head[2].as_u64().ok_or("invalid index version")?,
            ))
        };
        if revision(current)? < revision(old)?
            || (revision(current)? == revision(old)? && current[0] != old[0])
        {
            return Err(
                "live index generation/version rewound or changed identity".into()
            );
        }
    }
    Ok((info, stamp, stats))
}

async fn live_native_check(
    a: &Args,
    client: MetaDataClientRef,
    core: &CoreArgs,
    table: &PilotTable,
    expected: &[f32],
    stage: &str,
    reporter: &mut Reporter,
) -> BenchResult<Value> {
    let t = Instant::now();
    let (info, before, _) = live_observation(a, &client, table).await?;
    let opened = LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info)
        .await
        .map_err(|e| e.to_string())?;
    let ctx = search_context(client.clone(), core, a, "exact")?;
    // A plain to_dataframe scan has no vector marker: this checks the actual
    // native merge-on-read result, never the ANN index or a manifest-only hash.
    let batches = opened
        .to_dataframe(&ctx)
        .await
        .map_err(|e| e.to_string())?
        .collect()
        .await
        .map_err(|e| e.to_string())?;
    let rows = expected.len() / a.dim;
    let mut actual = vec![0.0f32; expected.len()];
    let mut seen = vec![false; rows];
    for batch in batches {
        let ids = batch
            .column_by_name(PK)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("live native id type changed")?;
        let vectors = batch
            .column_by_name(VECTOR)
            .and_then(|c| c.as_any().downcast_ref::<ListArray>())
            .ok_or("live native vector type changed")?;
        let ranges = if a.pilot_partitions == 3 {
            Some(
                batch
                    .column_by_name(RANGE_COL)
                    .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
                    .ok_or("live native range type changed")?,
            )
        } else {
            None
        };
        for row in 0..batch.num_rows() {
            let id = ids.value(row);
            if ids.is_null(row)
                || id < 0
                || id as usize >= rows
                || seen[id as usize]
                || vectors.is_null(row)
                || ranges.is_some_and(|part| {
                    part.is_null(row) || part.value(row) != (id % 3) as i32
                })
            {
                return Err(format!(
                    "live native scan returned an invalid/null/duplicate PK, vector or range: {id}"
                ));
            }
            let values = vectors.value(row);
            let values = values
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or("live vector elements must be f32")?;
            if values.len() != a.dim || values.null_count() != 0 {
                return Err("live native vector dimensions/nulls changed".into());
            }
            let start = id as usize * a.dim;
            for dim in 0..a.dim {
                let value = values.value(dim);
                if value.to_bits() != expected[start + dim].to_bits() {
                    return Err(format!(
                        "live logical value changed for PK {id}, dimension {dim}"
                    ));
                }
                actual[start + dim] = value;
            }
            seen[id as usize] = true;
        }
    }
    if seen.iter().any(|&v| !v) {
        return Err("live native scan lost logical PKs".into());
    }
    let actual_fnv = fingerprint(&actual);
    if actual_fnv != table.logical_fingerprint {
        return Err("actual native logical FNV differs from the fixed oracle".into());
    }
    let scan_frontier = PilotTable {
        stamp: before.clone(),
        ..table.clone()
    };
    let (_, after, stats) = live_observation(a, &client, &scan_frontier).await?;
    reporter.emit(json!({"event": "live_native_verification", "stage": stage, "role": table.role,
        "table": table.table_name, "rows": rows, "actual_native_fnv": actual_fnv,
        "all_f32_bits_equal": true, "constant_noop_oracle": !matches!(a.pilot_action, Some(PilotAction::ChangedReplay | PilotAction::PartitionReplay)),
        "metadata_reads_primary_only": true, "native_scan_bound_to_observed_snapshot": false,
        "source_head_before": before, "source_head_after": after, "stats": stats,
        "verification_ms_excluded": t.elapsed().as_secs_f64() * 1000.0, "timestamp_unix_ms": unix_ms()}))?;
    Ok(after)
}

fn cache_delta(before: &Value, after: &Value) -> Value {
    let delta = |old: &Value, new: &Value| {
        old.as_u64()
            .zip(new.as_u64())
            .and_then(|(a, b)| b.checked_sub(a))
    };
    let mut result = serde_json::Map::new();
    for name in ["index_hits", "index_misses", "pk_hits", "pk_misses"] {
        result.insert(name.into(), json!(delta(&before[name], &after[name])));
    }
    let disk: BTreeMap<_, _> =
        ["reads", "misses", "hit_bytes", "miss_bytes", "insert_bytes"]
            .into_iter()
            .map(|name| (name, delta(&before["disk"][name], &after["disk"][name])))
            .collect();
    result.insert("disk".into(), json!(disk));
    Value::Object(result)
}

fn live_sample_good(sample: &Value, calls: usize, topk: usize) -> bool {
    sample["status"] == "ok"
        && sample["successful_calls"].as_u64() == Some(calls as u64)
        && sample["quality"]["duplicate_keys"] == 0
        && sample["quality"]["invalid_keys"] == 0
        && sample["quality"]["returned_queries"].as_u64() == Some(calls as u64)
        && sample["quality"]["returned_rows"].as_u64() == Some((calls * topk) as u64)
}

async fn live_query_loop(
    a: &Args,
    client: MetaDataClientRef,
    core: &CoreArgs,
    table: &PilotTable,
    latest: &[f32],
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let (_, overwritten) = latest_at(a, a.cases[0], table.round)?;
    let (queries, targeted) = checkpoint_queries(a, latest, &overwritten);
    let expected = ground_truth(a, latest, &queries);
    let statements = sql_queries(&table.table_name, a, &queries);
    let ctx = search_context(client, core, a, &a.pilot_rerank)?;
    let first = measure_sql(
        &ctx,
        &statements,
        &expected,
        latest.len() / a.dim,
        1,
        targeted,
    )
    .await;
    reporter.emit(json!({"event": "live_query_first", "role": table.role, "rerank": a.pilot_rerank,
        "result": first, "timestamp_unix_ms": unix_ms(),
        "first_vector_query_after_native_fnv_preflight": true, "native_source_preflight_warmed_data": true,
        "os_page_cache_flushed": false, "constant_noop_oracle": true}))?;
    if !live_sample_good(&first, 1, a.topk) {
        return Err("live first query failed quality/API checks".into());
    }
    let warm = measure_sql(
        &ctx,
        &statements,
        &expected,
        latest.len() / a.dim,
        a.live_warmup,
        targeted,
    )
    .await;
    reporter.emit(
        json!({"event": "live_query_warmup", "role": table.role, "rerank": a.pilot_rerank,
        "result": warm, "timestamp_unix_ms": unix_ms(), "excluded_from_steady": true}),
    )?;
    if !live_sample_good(&warm, a.live_warmup, a.topk) {
        return Err("live warmup failed quality/API checks".into());
    }
    reporter.emit(json!({"event": "live_query_ready", "role": table.role, "rerank": a.pilot_rerank,
        "pid": std::process::id(), "timestamp_unix_ms": unix_ms(),
        "start_writer_and_external_worker_after_this_event": true, "constant_noop_oracle": true,
        "duration_limit_seconds": a.live_seconds, "call_limit": a.live_calls}))?;
    let started = Instant::now();
    let cache_before = cache_snapshot();
    let mut latencies = Vec::new();
    let mut recall_sum = 0.0;
    let mut counters = BTreeMap::<String, u64>::new();
    let mut diagnostic_counters = BTreeMap::<String, u64>::new();
    let mut classes = BTreeMap::<String, u64>::new();
    let mut fd_peak = None::<u64>;
    let mut rss_peak = None::<u64>;
    let mut failure = None;
    while latencies.len() < a.live_calls
        && started.elapsed() < Duration::from_secs(a.live_seconds)
    {
        let call = latencies.len();
        let qi = call % statements.len();
        let began = unix_ms();
        let sample = measure_sql(
            &ctx,
            std::slice::from_ref(&statements[qi]),
            std::slice::from_ref(&expected[qi]),
            latest.len() / a.dim,
            1,
            usize::from(qi < targeted),
        )
        .await;
        let good = live_sample_good(&sample, 1, a.topk);
        if good {
            let elapsed = sample["latency"]["samples_ms"][0]
                .as_f64()
                .ok_or("missing live latency")?;
            latencies.push(elapsed);
            recall_sum += sample["quality"]["recall_at_k"]
                .as_f64()
                .ok_or("missing live recall")?;
            for (key, value) in sample["executed_vector_counters"]
                .as_object()
                .ok_or("missing executed counters")?
            {
                *counters.entry(key.clone()).or_default() += value.as_u64().unwrap_or(0);
            }
            if let Some(raw) = sample["vector_diagnostics"]["raw_metrics"].as_object() {
                for (key, value) in raw {
                    *diagnostic_counters.entry(key.clone()).or_default() +=
                        value.as_u64().unwrap_or(0);
                }
            }
            for (key, value) in sample["query_class_counts"]
                .as_object()
                .ok_or("missing query classes")?
            {
                *classes.entry(key.clone()).or_default() += value.as_u64().unwrap_or(0);
            }
            fd_peak = fd_peak.max(sample["sampled_peak_open_fds"].as_u64());
            rss_peak = rss_peak.max(sample["sampled_peak_rss_kib"].as_u64());
        }
        reporter.emit(
            json!({"event": "live_query_call", "call": call + 1, "query_index": qi,
            "role": table.role, "rerank": a.pilot_rerank, "result": sample,
            "workload_class": if qi < targeted { "recent-overwrite" } else { "broad" },
            "started_unix_ms": began, "finished_unix_ms": unix_ms(),
            "phase_elapsed_ms": started.elapsed().as_secs_f64() * 1000.0,
            "cache_delta": cache_delta(&sample["cache_before"], &sample["cache_after"]),
            "constant_noop_oracle": true}),
        )?;
        if !good {
            failure =
                Some("live query API/invalid/duplicate/missing-row failure".to_string());
            break;
        }
    }
    let wall_seconds = started.elapsed().as_secs_f64();
    reporter.emit(json!({"event": "live_query_measurement_stopped", "role": table.role,
        "rerank": a.pilot_rerank, "timestamp_unix_ms": unix_ms(), "actual_duration_seconds": wall_seconds,
        "calls": latencies.len(), "latency": distribution(&latencies, latencies.len()),
        "wall_qps_including_benchmark_overhead": if wall_seconds > 0.0 { Some(latencies.len() as f64 / wall_seconds) } else { None },
        "recall_at_k": if latencies.is_empty() { None } else { Some(recall_sum / latencies.len() as f64) },
        "executed_vector_counters": counters, "query_class_counts": classes,
        "vector_diagnostics_enabled": vector_diagnostics_enabled(),
        "vector_diagnostics": if vector_diagnostics_enabled() { diagnostic_summary(&diagnostic_counters) } else { Value::Null },
        "observed_any_mor_fraction": if latencies.is_empty() { None } else { Some(classes.get("any-mor").copied().unwrap_or(0) as f64 / latencies.len() as f64) },
        "unclassified_queries": classes.get("unclassified").copied().unwrap_or(0),
        "observed_any_mor_fraction_is_lower_bound": classes.get("unclassified").copied().unwrap_or(0) > 0,
        "observed_any_tail_fraction": if latencies.is_empty() { None } else { Some(classes.get("any-tail").copied().unwrap_or(0) as f64 / latencies.len() as f64) },
        "cache_before": cache_before, "cache_after": cache_snapshot(),
        "cache_delta": cache_delta(&cache_before, &cache_snapshot()),
        "sampled_peak_open_fds": fd_peak, "sampled_peak_rss_kib": rss_peak,
        "status": if failure.is_none() { "ok" } else { "error" }, "error": failure,
        "constant_noop_oracle": true, "tail_descriptor_bytes_are_physical_io": false}))?;
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(())
}

async fn touch_loop(
    a: &Args,
    client: MetaDataClientRef,
    core: &CoreArgs,
    table: &PilotTable,
    latest: &[f32],
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let rows = latest.len() / a.dim;
    let origin = (mix(a.seed ^ 0x746f756368) % rows as u64) as usize;
    let mut touched = vec![false; rows];
    let mut updates = 0usize;
    let mut files = 0usize;
    let mut observed = table.clone();
    reporter.emit(json!({"event": "touch_loop_ready", "role": table.role,
        "timestamp_unix_ms": unix_ms(), "pid": std::process::id(), "primitive_deferred": true,
        "index_refresh_owned_by_external_worker": true, "constant_noop_oracle": true,
        "max_updates": a.live_updates, "max_new_data_files": 4096, "interval_ms": a.live_interval_ms}))?;
    let started = Instant::now();
    while updates < a.live_updates
        && (updates == 0 || started.elapsed() < Duration::from_secs(a.live_seconds))
    {
        let (info, before, _) = live_observation(a, &client, &observed).await?;
        let opened =
            LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info)
                .await
                .map_err(|e| e.to_string())?;
        let ids: Vec<usize> = (0..a.batch)
            .map(|offset| (origin + updates * a.batch + offset) % rows)
            .collect();
        let mut vectors = Vec::with_capacity(ids.len() * a.dim);
        for &id in &ids {
            vectors.extend_from_slice(&latest[id * a.dim..(id + 1) * a.dim]);
            touched[id] = true;
        }
        let change = Change {
            ids: ids.iter().map(|&id| id as i64).collect(),
            vectors,
            overwrites: ids.len(),
        };
        let batch = record_batch(&change, a.dim)?;
        let began = unix_ms();
        let t = Instant::now();
        let result = write_data(&opened, batch, a, &core.s3_options()).await;
        let elapsed = t.elapsed().as_secs_f64() * 1000.0;
        let outputs = match result {
            Ok(outputs) => outputs,
            Err(error) => {
                reporter.emit(json!({"event": "touch_loop_write", "status": "error", "error": error,
                    "update": updates + 1, "tdata_ms": elapsed, "data_may_already_be_committed": true,
                    "retried": false, "constant_noop_oracle": true, "timestamp_unix_ms": unix_ms()}))?;
                return Err(error);
            }
        };
        files += outputs.len();
        updates += 1;
        if outputs.is_empty() || outputs.iter().any(|o| !o.file_path.ends_with(".vortex"))
        {
            return Err("touch-loop must commit nonempty Vortex output".into());
        }
        observed.stamp = before.clone();
        let (_, after, stats) = live_observation(a, &client, &observed).await?;
        if before["partitions"] == after["partitions"] {
            return Err("touch-loop did not advance the native DATA snapshot".into());
        }
        observed.stamp = after.clone();
        reporter.emit(json!({"event": "touch_loop_write", "status": "ok", "role": table.role,
            "update": updates, "input_rows": change.ids.len(), "tdata_ms": elapsed,
            "tindex_ms": null, "execute_upsert_end_to_end_ms": null,
            "started_unix_ms": began, "finished_unix_ms": unix_ms(),
            "native_data_snapshot_advanced": before["partitions"] != after["partitions"],
            "index_heads_advanced_concurrently": before["index_heads"] != after["index_heads"],
            "source_head_before": before, "source_head_after": after, "stats": stats,
            "new_data_files": outputs.len(), "total_new_data_files": files,
            "unique_keys_touched": touched.iter().filter(|&&seen| seen).count(),
            "logical_fingerprint": table.logical_fingerprint, "constant_noop_oracle": true,
            "copied_current_f32_bits_exactly": true, "index_refresh_called": false}))?;
        if files > 4096 {
            return Err(
                "touch-loop exceeded its source-file bound; committed data is preserved"
                    .into(),
            );
        }
        if updates < a.live_updates {
            let remaining =
                Duration::from_secs(a.live_seconds).saturating_sub(started.elapsed());
            if remaining.is_zero() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(a.live_interval_ms).min(remaining))
                .await;
        }
    }
    reporter.emit(json!({"event": "touch_loop_measurement_stopped", "role": table.role,
        "timestamp_unix_ms": unix_ms(), "actual_duration_seconds": started.elapsed().as_secs_f64(),
        "updates": updates, "total_new_data_files": files,
        "unique_keys_touched": touched.iter().filter(|&&seen| seen).count(),
        "constant_noop_oracle": true, "index_refresh_called": false}))
}

async fn run_live_pilot(
    a: &Args,
    client: MetaDataClientRef,
    core: &CoreArgs,
    mut manifest: PilotManifest,
    run_dir: &std::path::Path,
    reporter: &mut Reporter,
) -> BenchResult<()> {
    // All live metadata and plain native MOR reads use the existing primary
    // pool. A lagging replica could otherwise validate an older identical-value
    // revision while primary observations report a later source frontier.
    let client = Arc::new(client.primary_only().await);
    if manifest.history.round != manifest.clean.round
        || manifest.history.logical_fingerprint != manifest.clean.logical_fingerprint
    {
        return Err("live actions require history and clean at the same logical round and fingerprint".into());
    }
    let (latest, _) = latest_at(a, a.cases[0], manifest.history.round)?;
    if fingerprint(&latest) != manifest.history.logical_fingerprint {
        return Err("live constant oracle does not match frozen manifest inputs".into());
    }
    for table in [&manifest.history, &manifest.clean] {
        live_native_check(a, client.clone(), core, table, &latest, "before", reporter)
            .await?;
    }
    let table = if a.pilot_target == "history" {
        manifest.history.clone()
    } else {
        manifest.clean.clone()
    };
    let action = a.pilot_action.ok_or("missing live action")?;
    let result = match action {
        PilotAction::LiveQuery => {
            live_query_loop(a, client.clone(), core, &table, &latest, reporter).await
        }
        PilotAction::TouchLoop => {
            touch_loop(a, client.clone(), core, &table, &latest, reporter).await
        }
        _ => Err("not a live pilot action".into()),
    };
    // Even an API error can follow a data commit. Always attempt both final
    // native scans; never retry a failed write or fabricate a stopped manifest.
    let mut post_error = None;
    let mut verified_frontiers = BTreeMap::<String, Value>::new();
    for entry in [&mut manifest.history, &mut manifest.clean] {
        match live_native_check(
            a,
            client.clone(),
            core,
            entry,
            &latest,
            "after",
            reporter,
        )
        .await
        {
            Ok(stamp) => {
                verified_frontiers.insert(entry.table_id.clone(), stamp.clone());
                entry.stamp = stamp;
            }
            Err(error) => {
                if post_error.is_none() {
                    post_error = Some(error);
                }
            }
        }
    }
    let good = result.is_ok() && post_error.is_none();
    let manifest_result = if good && action == PilotAction::TouchLoop {
        manifest.phase = "touched-noop-source".into();
        save_pilot_manifest(&manifest, run_dir, "touched-noop", reporter)
    } else {
        Ok(())
    };
    reporter.emit(json!({"event": if action == PilotAction::TouchLoop { "touch_loop_stopped" } else { "live_query_stopped" },
        "status": if good && manifest_result.is_ok() { "ok" } else { "error" },
        "manifest_write_error": manifest_result.as_ref().err(), "operation_error": result.as_ref().err(),
        "post_native_verification_error": post_error, "timestamp_unix_ms": unix_ms(),
        "constant_noop_oracle": true, "manifest_same_latest_logical_data": true,
        "native_constant_oracle_verified_before_and_after": good,
        "history_observed_source_head": verified_frontiers.get(&manifest.history.table_id),
        "clean_observed_source_head": verified_frontiers.get(&manifest.clean.table_id),
        "frontier_capture_is_atomic_across_tables": false,
        "external_worker_must_be_stopped_before_static_manifest_reuse": true,
        "data_preserved": true, "memory": process_memory()}))?;
    result?;
    if let Some(error) = post_error {
        return Err(error);
    }
    manifest_result?;
    Ok(())
}

async fn run_pilot(
    a: &Args,
    client: MetaDataClientRef,
    core: &CoreArgs,
    run_dir: &std::path::Path,
    run_id: &str,
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let database = pilot_database(&client).await?;
    let action = a.pilot_action.ok_or("missing pilot action")?;
    if action == PilotAction::Prepare {
        let case = a.cases[0];
        let mut tables = Vec::new();
        for (role, round) in [("history", 0), ("clean", a.rounds)] {
            let (latest, _) = latest_at(a, case, round)?;
            let name = format!("vec_pilot_{role}_{run_id}");
            let root = a
                .table_root
                .as_ref()
                .map(|p| format!("{}/{run_id}/{role}", p.trim_end_matches('/')))
                .unwrap_or_else(|| run_dir.join(role).to_string_lossy().into_owned());
            let table =
                create_table(client.clone(), &name, &root, a, &index_config(a)).await?;
            let rows = latest.len() / a.dim;
            // Two source commits give the external native compactor real input
            // to merge. No performance claim is made for fixture preparation.
            let split = rows.div_ceil(2);
            for start in (0..rows).step_by(split) {
                let end = (start + split).min(rows);
                let change = Change {
                    ids: (start..end).map(|id| id as i64).collect(),
                    vectors: latest[start * a.dim..end * a.dim].to_vec(),
                    overwrites: 0,
                };
                write_data(&table, record_batch_for(a, &change)?, a, &core.s3_options())
                    .await?;
            }
            let mut entry = PilotTable {
                role: role.into(),
                table_id: table.table_info().table_id.clone(),
                table_name: name,
                table_path: table.table_info().table_path.clone(),
                round,
                logical_fingerprint: fingerprint(&latest),
                stamp: Value::Null,
            };
            let (_, stamp, stats) = observe_pilot_table(&client, &entry).await?;
            entry.stamp = stamp;
            reporter.emit(json!({"event": "pilot_fixture_prepared", "role": role, "table": entry.table_name,
                "table_id": entry.table_id, "root": entry.table_path, "round": round, "stats": stats,
                "compaction_required_before_seal": true}))?;
            tables.push(entry);
        }
        let manifest = PilotManifest {
            version: 1,
            database,
            fixture_id: run_id.into(),
            phase: "prepared-needs-native-compaction".into(),
            args: a.clone(),
            history: tables.remove(0),
            clean: tables.remove(0),
            compaction_receipt: None,
        };
        return save_pilot_manifest(&manifest, run_dir, "prepared", reporter);
    }
    let mut manifest =
        read_manifest(a.reuse_manifest.as_ref().ok_or("missing reuse manifest")?)?;
    if manifest.database != database {
        return Err("pilot manifest belongs to another database".into());
    }
    reporter.emit(json!({"event": "pilot_context", "fixture_id": manifest.fixture_id,
        "phase": manifest.phase, "history_round": manifest.history.round, "clean_round": manifest.clean.round,
        "same_latest_logical_data": manifest.history.round == manifest.clean.round
            && manifest.history.logical_fingerprint == manifest.clean.logical_fingerprint,
        "history_fingerprint": manifest.history.logical_fingerprint,
        "clean_fingerprint": manifest.clean.logical_fingerprint,
        "manifest": a.reuse_manifest}))?;
    if action == PilotAction::Seal {
        let receipt_path = a
            .compaction_receipt
            .as_ref()
            .ok_or("seal needs --compaction-receipt from the parent")?;
        let receipt: Value = serde_json::from_str(
            &std::fs::read_to_string(receipt_path).map_err(|e| e.to_string())?,
        )
        .map_err(|e| e.to_string())?;
        confirm_compaction(&client, &manifest, &receipt).await?;
        for entry in [&mut manifest.history, &mut manifest.clean] {
            let (info, _, _) = observe_pilot_table(&client, entry).await?;
            let opened =
                LakeSoulTable::try_new_with_client_and_table_info(client.clone(), info)
                    .await
                    .map_err(|e| e.to_string())?;
            let (latest, _) = latest_at(a, a.cases[0], entry.round)?;
            let ctx = search_context(client.clone(), core, a, "exact")?;
            verify_latest(&opened, &ctx, &latest, a.dim).await?;
            pilot_catchup(a, &client, core, entry, reporter).await?;
            let (_, stamp, stats) = observe_pilot_table(&client, entry).await?;
            entry.stamp = stamp;
            reporter.emit(json!({"event": "pilot_sealed_table", "role": entry.role, "stats": stats}))?;
        }
        confirm_compaction(&client, &manifest, &receipt).await?;
        manifest.compaction_receipt = Some(receipt);
        manifest.phase = "sealed-compacted-base".into();
        return save_pilot_manifest(&manifest, run_dir, "sealed", reporter);
    }
    if manifest.compaction_receipt.is_none() {
        return Err("seal parent-compacted fixture before measurement".into());
    }
    if matches!(action, PilotAction::LiveQuery | PilotAction::TouchLoop) {
        return run_live_pilot(a, client, core, manifest, run_dir, reporter).await;
    }
    if action == PilotAction::PartitionReplay {
        return partition_replay::run(a, client, core, manifest, reporter).await;
    }
    if action == PilotAction::ChangedReplay {
        return changed_replay::run(a, client, core, manifest, reporter).await;
    }
    require_pilot_stamp(&client, &manifest.history).await?;
    require_pilot_stamp(&client, &manifest.clean).await?;
    match action {
        PilotAction::Query => {
            let entry = if a.pilot_target == "history" {
                &manifest.history
            } else {
                &manifest.clean
            };
            pilot_query_window(a, client, core, entry, true, reporter).await
        }
        PilotAction::Catchup => {
            pilot_catchup(a, &client, core, &manifest.history, reporter).await?;
            let (_, stamp, stats) =
                observe_pilot_table(&client, &manifest.history).await?;
            manifest.history.stamp = stamp;
            manifest.phase = "caught-up".into();
            reporter.emit(json!({"event": "pilot_caught_up", "round": manifest.history.round, "stats": stats}))?;
            save_pilot_manifest(&manifest, run_dir, "caught-up", reporter)
        }
        PilotAction::Advance => {
            if manifest.history.round.saturating_add(a.pilot_steps) > a.rounds {
                return Err("pilot steps exceed the frozen target round".into());
            }
            let (mut latest, _) = latest_at(a, a.cases[0], manifest.history.round)?;
            for _ in 0..a.pilot_steps {
                let round = manifest.history.round + 1;
                let info = require_pilot_stamp(&client, &manifest.history).await?;
                let table = LakeSoulTable::try_new_with_client_and_table_info(
                    client.clone(),
                    info,
                )
                .await
                .map_err(|e| e.to_string())?;
                let change = make_change(a, a.cases[0], round, latest.len() / a.dim);
                let batch = record_batch(&change, a.dim)?;
                let old_heads = manifest.history.stamp["index_heads"].clone();
                let t = Instant::now();
                let outputs = write_data(&table, batch, a, &core.s3_options()).await?;
                let elapsed = t.elapsed().as_secs_f64() * 1000.0;
                if outputs.iter().any(|o| !o.file_path.ends_with(".vortex")) {
                    return Err("non-Vortex pilot write".into());
                }
                apply_change(&mut latest, &change, a.dim)?;
                let (_, stamp, stats) =
                    observe_pilot_table(&client, &manifest.history).await?;
                if stamp["index_heads"] != old_heads {
                    return Err("index advanced during deferred-only window".into());
                }
                manifest.history.round = round;
                manifest.history.logical_fingerprint = fingerprint(&latest);
                manifest.history.stamp = stamp;
                manifest.phase = "deferred-before-catchup".into();
                reporter.emit(json!({"event": "pilot_deferred_data_write", "round": round, "tdata_ms": elapsed,
                    "tindex_ms": null, "execute_upsert_end_to_end_ms": null,
                    "input_rows": change.ids.len(), "overwrites": change.overwrites, "stats": stats,
                    "base_compacted_pending_source_updates": true}))?;
                save_pilot_manifest(
                    &manifest,
                    run_dir,
                    &format!("pending-r{round}"),
                    reporter,
                )?;
                pilot_query_window(
                    a,
                    client.clone(),
                    core,
                    &manifest.history,
                    false,
                    reporter,
                )
                .await?;
            }
            Ok(())
        }
        _ => Err("unsupported pilot transition".into()),
    }
}

async fn run(a: &Args, profile_subscriber_initialized: bool) -> BenchResult<()> {
    std::fs::create_dir_all(&a.work_dir).map_err(|e| format!("work-dir: {e}"))?;
    let parent = a
        .work_dir
        .canonicalize()
        .map_err(|e| format!("work-dir canonicalize: {e}"))?;
    let run_id = uuid::Uuid::new_v4().simple().to_string();
    let run_dir = parent.join(&run_id);
    std::fs::create_dir(&run_dir).map_err(|e| format!("create unique run dir: {e}"))?;
    let out = a
        .out
        .clone()
        .unwrap_or_else(|| run_dir.join("results.jsonl"));
    let file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&out)
        .map_err(|e| format!("create new JSONL {}: {e}", out.display()))?;
    let mut reporter = Reporter {
        file,
        run_id: run_id.clone(),
        write_entry: a.write_entry,
        pilot_action: a.pilot_action,
    };
    eprintln!(
        "run directory: {}\nJSONL: {}",
        run_dir.display(),
        out.display()
    );
    reporter.emit(json!({"event": "run_start", "args": a, "work_dir": run_dir, "jsonl": out,
        "timestamp_unix_ms": SystemTime::now().duration_since(UNIX_EPOCH).map_err(|e| e.to_string())?.as_millis(),
        "measurement": if a.pilot_action.is_some() { "staged-vector-only-pilot" }
        else if a.write_entry == WriteEntry::Primitive {
            "primitive-writer-metadata-plus-explicit-index-refresh"
        } else { "whole-execute-upsert-with-deferred-vector-maintenance" },
        "execute_upsert_measured": a.pilot_action.is_none() && a.write_entry == WriteEntry::ExecuteUpsert,
        "vector_diagnostics_enabled": vector_diagnostics_enabled(),
        "vector_diagnostic_tracing_subscriber_initialized": profile_subscriber_initialized,
        "data_format": "vortex", "cleanup": "none",
        "oracle_and_verification_timed": false,
        "compaction_state_operator_label": a.compaction_state,
        "external_compaction_must_be_stopped": true,
        "malloc_conf": std::env::var("MALLOC_CONF").ok(),
        "ld_preload": std::env::var("LD_PRELOAD").ok(),
        "rayon_num_threads": std::env::var("RAYON_NUM_THREADS").ok(),
        "cache": {"enabled": std::env::var("LAKESOUL_CACHE").ok(),
            "vector_memory_bytes": std::env::var("LAKESOUL_VECTOR_MEMORY_BYTES").ok(),
            "size": std::env::var("LAKESOUL_CACHE_SIZE").ok(), "path": std::env::var("LAKESOUL_CACHE_PATH").ok()},
        "cgroup_membership": std::fs::read_to_string("/proc/self/cgroup").ok(),
        "vector_runtime": (["LAKESOUL_VECTOR_PREPARED_EXCLUSIONS", "LAKESOUL_VECTOR_LAZY_INDEX", "LAKESOUL_VECTOR_PENDING_TAIL",
            "LAKESOUL_VECTOR_INDEX_ONLY", "LAKESOUL_VECTOR_TAIL_MAX_FILES",
            "LAKESOUL_VECTOR_TAIL_MAX_BYTES", "LAKESOUL_VECTOR_TAIL_MAX_ROWS",
            "LAKESOUL_VECTOR_TAIL_MAX_DECODED_BYTES"].into_iter()
            .map(|key| (key, std::env::var(key).ok())).collect::<BTreeMap<_, _>>()),
    }))?;
    let result = async {
        let client = Arc::new(
            MetaDataClient::from_env()
                .await
                .map_err(|e| format!("PostgreSQL metadata: {e}"))?,
        );
        let mut core = CoreArgs::from_env();
        core.worker_threads = a.threads;
        if let Some(root) = &a.table_root
            && root.starts_with("s3://")
            && core.warehouse_prefix.is_none()
        {
            let bucket = root
                .trim_start_matches("s3://")
                .split('/')
                .next()
                .unwrap_or_default();
            core.warehouse_prefix = Some(format!("s3://{bucket}/"));
            if core.s3_bucket.is_none() {
                core.s3_bucket = Some(bucket.into());
            }
        }
        if a.pilot_action.is_some() {
            return run_pilot(a, client, &core, &run_dir, &run_id, &mut reporter).await;
        }
        for &case in &a.cases {
            match a.write_entry {
                WriteEntry::Primitive => {
                    run_case(
                        a,
                        client.clone(),
                        &core,
                        case,
                        &run_dir,
                        &run_id,
                        &mut reporter,
                    )
                    .await?
                }
                WriteEntry::ExecuteUpsert => {
                    run_execute_case(
                        a,
                        client.clone(),
                        &core,
                        case,
                        &run_dir,
                        &run_id,
                        &mut reporter,
                    )
                    .await?
                }
            }
        }
        Ok::<(), String>(())
    }
    .await;
    reporter.emit(json!({"event": "run_complete", "status": if result.is_ok() { "ok" } else { "error" },
        "error": result.as_ref().err(), "data_preserved": true, "memory": process_memory()}))?;
    result
}

fn maybe_init_profile_subscriber() -> bool {
    if !std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok_and(|value| value == "1") {
        return false;
    }
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init()
        .is_ok()
}

/// Installs an in-process Prometheus recorder so the benchmark can read the
/// write-path histograms the runtime already records. Benchmark-only: product
/// behavior and metric definitions are unchanged.
static BENCH_METRICS: std::sync::OnceLock<metrics_exporter_prometheus::PrometheusHandle> =
    std::sync::OnceLock::new();

fn install_bench_metrics_recorder()
-> Option<metrics_exporter_prometheus::PrometheusHandle> {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::set_global_recorder(recorder).ok()?;
    let _ = BENCH_METRICS.set(handle.clone());
    Some(handle)
}

fn sum_prometheus_values(text: &str, prefix: &str, required: &[&str]) -> f64 {
    text.lines()
        .filter(|line| line.starts_with(prefix))
        .filter(|line| required.iter().all(|needle| line.contains(needle)))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<f64>().ok())
        .sum()
}

/// Cumulative `(vector build seconds, vector build count, commit seconds,
/// commit count)` for successful operations. The caller differences two
/// consecutive snapshots to attribute one upsert round.
fn bench_metric_snapshot() -> (f64, u64, f64, u64) {
    let Some(handle) = BENCH_METRICS.get() else {
        return (0.0, 0, 0.0, 0);
    };
    let text = handle.render();
    let vector = ["index_type=\"vector\"", "outcome=\"success\""];
    let commit = ["outcome=\"success\""];
    (
        sum_prometheus_values(
            &text,
            "lakesoul_index_build_duration_seconds_sum{",
            &vector,
        ),
        sum_prometheus_values(
            &text,
            "lakesoul_index_build_duration_seconds_count{",
            &vector,
        ) as u64,
        sum_prometheus_values(&text, "lakesoul_commit_duration_seconds_sum{", &commit),
        sum_prometheus_values(&text, "lakesoul_commit_duration_seconds_count{", &commit)
            as u64,
    )
}

/// Emits the runtime histograms this benchmark needs to attribute upsert time.
/// Consumption happens after the timed rounds, so scraping adds no latency to
/// the measured window.
fn dump_bench_metrics(handle: &metrics_exporter_prometheus::PrometheusHandle) {
    let rendered = handle.render();
    let prefixes = [
        "lakesoul_index_build_duration_seconds",
        "lakesoul_index_built_shards_total",
        "lakesoul_commit_duration_seconds",
        "lakesoul_commit_partitions_total",
    ];
    let lines: Vec<&str> = rendered
        .lines()
        .filter(|line| prefixes.iter().any(|prefix| line.starts_with(prefix)))
        .collect();
    println!(
        "M0_METRICS {}",
        serde_json::json!({"event": "m0_metrics", "lines": lines})
    );
}

fn main() {
    let metrics_handle = install_bench_metrics_recorder();
    let result = (|| {
        let Some(args) = parse_args()? else {
            return Ok(());
        };
        let profile_subscriber_initialized = maybe_init_profile_subscriber();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(args.threads)
            .enable_all()
            .build()
            .map_err(|e| format!("runtime: {e}"))?;
        runtime.block_on(run(&args, profile_subscriber_initialized))
    })();
    if let Some(handle) = &metrics_handle {
        dump_bench_metrics(handle);
    }
    if let Err(error) = result {
        eprintln!("vector_upsert_bench failed (data preserved): {error}");
        std::process::exit(1);
    }
}
