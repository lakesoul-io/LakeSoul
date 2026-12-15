// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Bench-only memory cost isolation for the *incremental* vector build path.
//!
//! Two phases over one real Vortex fixture (no PostgreSQL, no Native commit):
//!
//! 1. `--action prepare` writes 4096 base vectors, a deterministic 200k-row
//!    source suffix (one Vortex file per 8192 rows), builds the base index with
//!    the fresh streaming builder and stores a JSON manifest with the config,
//!    header bytes, base segments, file list and expected keys.
//! 2. `--action run --streaming true|false` re-reads that manifest, loads the
//!    same base index and runs the incremental builder with the flag under test.
//!    Only the `build()` API is timed. Verification then reads the base + new
//!    result segments directly with `read_segment_full` (it does not assemble an
//!    `IvfRabitq` search index) and checks the manifest key set, source coverage,
//!    unchanged header, and a logical payload signature that excludes random
//!    segment filenames.
//!
//! JSON events (`phase_start`, `build_complete`, `final_done`) are emitted on
//! stdout and, when given, appended to `--out`. The `build_complete` event is
//! emitted immediately after `build()` with `/proc` snapshots; all verification
//! work happens afterwards and is excluded from `build_ms`.
//!
//! This bench deliberately does not create a test workflow, does not set any
//! environment variable, and does not touch the metadata/Native commit path.
//! Root owns cgroup/time/resource collection.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeSet, HashSet};
use std::fs::{self, File, OpenOptions};
use std::hash::{Hash, Hasher};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, RecordBatch, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use lakesoul_common::IndexKind;
use lakesoul_common::misc::SecretMap;
use lakesoul_io::config::LakeSoulIOConfigBuilder;
use lakesoul_io::file_format::PhysicalFormat;
use lakesoul_io::index::commit::ResolvedIndex;
use lakesoul_io::index::key::{KeyCodec, KeyLayout};
use lakesoul_io::vector::builder::{ShardBuildOutcome, VectorShardIndexBuilder};
use lakesoul_io::writer::create_writer_with_io_config;
use lakesoul_vector::rabitq::segment::{
    ClusterSegmentData, IndexStore, SegmentEntry, read_segment_full,
};
use lakesoul_vector::{IndexKey, VectorIndexConfig};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const BASE_ROWS: usize = 4096;
const SUFFIX_CHUNK_ROWS: usize = 8192;
const SEED: u64 = 42;
const DEFAULT_ROWS: usize = 200_000;
const DEFAULT_DIM: usize = 128;
const DEFAULT_NLIST: usize = 64;
const VECTOR_COLUMN: &str = "vec";
const KEY_COLUMN: &str = "id";
const MANIFEST_NAME: &str = "manifest.json";

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Prepare,
    Run,
}

#[derive(Debug)]
struct Args {
    action: Action,
    fixture_dir: PathBuf,
    rows: usize,
    dim: usize,
    nlist: usize,
    streaming: bool,
    out: Option<PathBuf>,
}

impl Args {
    fn parse() -> Result<Self, String> {
        let mut action = None;
        let mut fixture_dir = None;
        let mut rows = DEFAULT_ROWS;
        let mut dim = DEFAULT_DIM;
        let mut nlist = DEFAULT_NLIST;
        let mut streaming = false;
        let mut out = None;
        let mut values = std::env::args().skip(1);
        while let Some(key) = values.next() {
            if let Some(rest) = key.strip_prefix("--rows")
                && !rest.is_empty()
                && rest.chars().all(|digit| digit.is_ascii_digit())
            {
                rows = parse_usize("--rows", rest)?;
                continue;
            }
            if let Some(rest) = key.strip_prefix("--dim")
                && !rest.is_empty()
                && rest.chars().all(|digit| digit.is_ascii_digit())
            {
                dim = parse_usize("--dim", rest)?;
                continue;
            }
            if let Some(rest) = key.strip_prefix("--nlist")
                && !rest.is_empty()
                && rest.chars().all(|digit| digit.is_ascii_digit())
            {
                nlist = parse_usize("--nlist", rest)?;
                continue;
            }
            let mut value = || {
                values
                    .next()
                    .ok_or_else(|| format!("missing value for {key}"))
            };
            match key.as_str() {
                "--action" => {
                    action = Some(match value()?.as_str() {
                        "prepare" => Action::Prepare,
                        "run" => Action::Run,
                        other => {
                            return Err(format!(
                                "unknown --action '{other}' (prepare|run)"
                            ));
                        }
                    });
                }
                "--fixture-dir" => fixture_dir = Some(PathBuf::from(value()?)),
                "--rows" => rows = parse_usize("--rows", &value()?)?,
                "--dim" => dim = parse_usize("--dim", &value()?)?,
                "--nlist" => nlist = parse_usize("--nlist", &value()?)?,
                "--streaming" => {
                    streaming = match value()?.as_str() {
                        "true" | "1" => true,
                        "false" | "0" => false,
                        other => {
                            return Err(format!(
                                "invalid --streaming '{other}' (true|false)"
                            ));
                        }
                    };
                }
                "--out" => out = Some(PathBuf::from(value()?)),
                "--help" | "-h" => {
                    println!(
                        "vector_incremental_stream_bench --action prepare|run \
                         --fixture-dir PATH [--rows {DEFAULT_ROWS}] [--dim {DEFAULT_DIM}] \
                         [--nlist {DEFAULT_NLIST}] [--streaming true|false] [--out new.jsonl]"
                    );
                    std::process::exit(0);
                }
                other => return Err(format!("unknown argument '{other}'")),
            }
        }
        if dim == 0 || nlist == 0 || rows == 0 {
            return Err("--rows/--dim/--nlist must be positive".to_string());
        }
        Ok(Self {
            action: action.ok_or("missing --action prepare|run")?,
            fixture_dir: fixture_dir.ok_or("missing --fixture-dir")?,
            rows,
            dim,
            nlist,
            streaming,
            out,
        })
    }
}

fn parse_usize(name: &str, value: &str) -> Result<usize, String> {
    value
        .parse()
        .map_err(|error| format!("invalid {name} '{value}': {error}"))
}

// ---------------------------------------------------------------------------
// JSONL emitter and process snapshots
// ---------------------------------------------------------------------------

struct Emitter {
    file: Option<File>,
}

impl Emitter {
    fn new(out: Option<&Path>) -> Result<Self, String> {
        let file = match out {
            Some(path) => {
                if let Some(parent) = path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    fs::create_dir_all(parent).map_err(|error| {
                        format!("create output dir {}: {error}", parent.display())
                    })?;
                }
                Some(
                    OpenOptions::new()
                        .create(true)
                        .write(true)
                        .truncate(true)
                        .open(path)
                        .map_err(|error| {
                            format!("open output {}: {error}", path.display())
                        })?,
                )
            }
            None => None,
        };
        Ok(Self { file })
    }

    fn emit(&mut self, event: Value) -> Result<(), String> {
        let line = serde_json::to_string(&event)
            .map_err(|error| format!("serialize event: {error}"))?;
        println!("{line}");
        if let Some(file) = self.file.as_mut() {
            writeln!(file, "{line}")
                .and_then(|_| file.flush())
                .map_err(|error| format!("write output: {error}"))?;
        }
        std::io::stdout()
            .flush()
            .map_err(|error| format!("flush stdout: {error}"))
    }
}

/// Immediate `/proc/self` snapshot: RSS/HWM, process IO counters and raw CPU
/// ticks. Root converts ticks with the host `CLK_TCK`; no extra dependency.
fn process_snapshot() -> Value {
    json!({
        "pid": std::process::id(),
        "vm_rss_kib": proc_status_kib("VmRSS:"),
        "vm_hwm_kib": proc_status_kib("VmHWM:"),
        "proc_io": proc_io(),
        "cpu": proc_cpu(),
    })
}

fn proc_status_kib(name: &str) -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        let Some(rest) = line.strip_prefix(name) else {
            continue;
        };
        return rest.split_whitespace().next()?.parse().ok();
    }
    None
}

fn proc_io() -> Value {
    let mut value = json!({});
    let Ok(io) = fs::read_to_string("/proc/self/io") else {
        return json!({
            "available": false,
            "note": "/proc/self/io unavailable",
        });
    };
    for (key, field) in [
        ("read_bytes", "read_bytes"),
        ("write_bytes", "write_bytes"),
        ("syscr", "syscr"),
        ("syscw", "syscw"),
        ("rchar", "rchar"),
        ("wchar", "wchar"),
    ] {
        if let Some(parsed) = io.lines().find_map(|line| {
            let (name, rest) = line.split_once(':')?;
            (name.trim() == key).then(|| rest.trim().parse::<u64>().ok())?
        }) {
            value[field] = json!(parsed);
        }
    }
    value
}

fn proc_cpu() -> Value {
    let Ok(stat) = fs::read_to_string("/proc/self/stat") else {
        return json!({
            "available": false,
            "note": "/proc/self/stat unavailable",
        });
    };
    let Some(position) = stat.rfind(')') else {
        return json!({
            "available": false,
            "note": "/proc/self/stat has no comm terminator",
        });
    };
    let fields: Vec<&str> = stat[position + 1..].split_whitespace().collect();
    let field = |index: usize| -> Option<u64> {
        fields.get(index).and_then(|value| value.parse().ok())
    };
    json!({
        "available": true,
        "utime_ticks": field(11),
        "stime_ticks": field(12),
        "cutime_ticks": field(13),
        "cstime_ticks": field(14),
        "note": "raw /proc/self/stat clock ticks; root converts with CLK_TCK",
    })
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Deterministic vectors and Vortex fixture
// ---------------------------------------------------------------------------

fn mix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9E37_79B9_7F4A_7C15);
    value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    value ^ (value >> 31)
}

fn synthetic_vector(seed: u64, id: u64, dim: usize) -> Vec<f32> {
    let base = mix64(seed ^ id.wrapping_mul(0xD134_2543_DE82_EF95));
    (0..dim)
        .map(|dimension| {
            let bits = (mix64(base ^ dimension as u64) >> 40) as u32;
            bits as f32 / 8_388_608.0 - 1.0
        })
        .collect()
}

fn bench_schema(dim: usize) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(KEY_COLUMN, DataType::UInt64, false),
        Field::new(
            VECTOR_COLUMN,
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                dim as i32,
            ),
            false,
        ),
    ]))
}

fn key_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        KEY_COLUMN,
        DataType::UInt64,
        false,
    )]))
}

fn vector_config(dim: usize, nlist: usize) -> VectorIndexConfig {
    VectorIndexConfig {
        column_name: VECTOR_COLUMN.to_string(),
        dim,
        nlist,
        sample_per_centroid: 64,
        sample_per_centroid: 64,

        seed: SEED,
        ..Default::default()
    }
}

fn id_batch(ids: &[u64]) -> Result<RecordBatch, String> {
    RecordBatch::try_new(
        key_schema(),
        vec![Arc::new(UInt64Array::from(ids.to_vec())) as ArrayRef],
    )
    .map_err(|error| format!("build id batch: {error}"))
}

/// Write one VortexCompact file for the given contiguous ids and return its
/// absolute object path. Each part has its own writer prefix so the multi-file
/// suffix is a real multi-object source, not one file.
async fn write_part(
    fixture_dir: &Path,
    part_index: usize,
    ids: &[u64],
    dim: usize,
) -> Result<Vec<String>, String> {
    let schema = bench_schema(dim);
    let mut vectors = Vec::with_capacity(ids.len().saturating_mul(dim));
    for id in ids {
        vectors.extend(synthetic_vector(SEED, *id, dim));
    }
    let vector_array = FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Float32, true)),
        dim as i32,
        Arc::new(Float32Array::from(vectors)),
        None,
    );
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(UInt64Array::from(ids.to_vec())) as ArrayRef,
            Arc::new(vector_array) as ArrayRef,
        ],
    )
    .map_err(|error| format!("build part {part_index}: {error}"))?;

    let prefix = fixture_dir
        .join("parts")
        .join(format!("part-{part_index:05}"));
    fs::create_dir_all(&prefix)
        .map_err(|error| format!("create {}: {error}", prefix.display()))?;
    let writer_config = LakeSoulIOConfigBuilder::new()
        .with_prefix(prefix.to_string_lossy().into_owned())
        .with_schema(schema)
        .with_physical_format(PhysicalFormat::VortexCompact)
        .build();
    let mut writer = create_writer_with_io_config(writer_config)
        .await
        .map_err(|error| format!("create Vortex writer: {error}"))?;
    writer
        .write_record_batch(batch)
        .await
        .map_err(|error| format!("write Vortex part: {error}"))?;
    let outputs = writer
        .flush_and_close()
        .await
        .map_err(|error| format!("flush Vortex part: {error}"))?;
    Ok(outputs.into_iter().map(|output| output.file_path).collect())
}

fn local_store() -> Arc<dyn ObjectStore> {
    Arc::new(LocalFileSystem::new())
}

// ---------------------------------------------------------------------------
// Manifest
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Manifest {
    /// 1: initial fixture format. Root may add fields but must bump this.
    schema_version: u32,
    rows: usize,
    dim: usize,
    nlist: usize,
    base_rows: usize,
    seed: u64,
    /// Absolute fixture root.
    fixture_dir: String,
    /// Canonical index prefix used for both the base and the incremental build.
    index_prefix: String,
    /// Serialized `IndexHeader` of the base index.
    header: Vec<u8>,
    /// Base `SegmentEntry` list (JSON as stored by the catalog).
    segments: Vec<SegmentEntry>,
    /// Vortex files that form the base shard.
    base_files: Vec<String>,
    /// Vortex files that form the incremental suffix visited by `run`.
    suffix_files: Vec<String>,
    /// Every logical primary key the final index must contain (base + suffix).
    expected_ids: Vec<u64>,
}

fn manifest_path(fixture_dir: &Path) -> PathBuf {
    fixture_dir.join(MANIFEST_NAME)
}

// ---------------------------------------------------------------------------
// prepare
// ---------------------------------------------------------------------------

async fn prepare(args: &Args, emitter: &mut Emitter) -> Result<(), String> {
    let fixture_dir = &args.fixture_dir;
    fs::create_dir_all(fixture_dir)
        .map_err(|error| format!("create fixture {}: {error}", fixture_dir.display()))?;
    let fixture_dir = fs::canonicalize(fixture_dir).map_err(|error| {
        format!("canonicalize fixture {}: {error}", fixture_dir.display())
    })?;
    let fixture_dir = &fixture_dir;
    let manifest_path = manifest_path(fixture_dir);
    if manifest_path.exists() {
        return Err(format!(
            "fixture '{}' already prepared; use a fresh --fixture-dir",
            fixture_dir.display()
        ));
    }

    emitter.emit(json!({
        "event": "phase_start",
        "phase": "prepare",
        "action": "prepare",
        "fixture_dir": fixture_dir.to_string_lossy(),
        "rows": args.rows,
        "dim": args.dim,
        "nlist": args.nlist,
        "base_rows": BASE_ROWS,
        "seed": SEED,
        "fresh_streaming": "builder-default (LAKESOUL_VECTOR_STREAMING_BUILD is not set by this bench)",
        "out_unix_ms": unix_ms(),
        "process": process_snapshot(),
    }))?;

    // Base shard: ids 0..BASE_ROWS, one Vortex file.
    let base_id_end = u64::try_from(BASE_ROWS).map_err(|_| "BASE_ROWS overflow")?;
    let base_ids: Vec<u64> = (0..base_id_end).collect();
    let base_files = write_part(fixture_dir, 0, &base_ids, args.dim).await?;
    if base_files.is_empty() {
        return Err("base Vortex part produced no file".to_string());
    }

    // Incremental suffix: unique ids BASE_ROWS..BASE_ROWS+rows, 8192 rows/part.
    let mut suffix_files = Vec::new();
    let mut part = 1usize;
    let mut offset = 0usize;
    while offset < args.rows {
        let count = SUFFIX_CHUNK_ROWS.min(args.rows - offset);
        let ids: Vec<u64> = (0..count as u64)
            .map(|index| BASE_ROWS as u64 + (offset as u64) + index)
            .collect();
        let files = write_part(fixture_dir, part, &ids, args.dim).await?;
        if files.is_empty() {
            return Err(format!("suffix part {part} produced no file"));
        }
        suffix_files.extend(files);
        offset += count;
        part += 1;
    }

    let index_prefix = fixture_dir
        .join("_index")
        .join("vec")
        .join("-5")
        .join("0")
        .to_string_lossy()
        .into_owned();
    let store = local_store();
    let builder = VectorShardIndexBuilder::new(
        store.clone(),
        vector_config(args.dim, args.nlist),
        base_files.clone(),
        vec![KEY_COLUMN.to_string()],
        SecretMap::default(),
        None,
    )
    .with_index_prefix(index_prefix.clone());
    let build_started = Instant::now();
    let outcome = builder
        .build()
        .await
        .map_err(|error| format!("fresh base build: {error}"))?;
    let build_ms = elapsed_ms(build_started);
    if outcome.new_segments.is_empty() {
        return Err("fresh base build produced no segments".to_string());
    }
    emitter.emit(json!({
        "event": "build_complete",
        "phase": "prepare",
        "action": "prepare",
        "builder": "fresh",
        "build_ms": build_ms,
        "index_prefix": outcome.index_prefix.clone(),
        "header_bytes": outcome.header.len(),
        "segments": outcome.new_segments.len(),
        "base_files": base_files.len(),
        "suffix_files": suffix_files.len(),
        "process": process_snapshot(),
        "observed_unix_ms": unix_ms(),
    }))?;

    let expected_count = BASE_ROWS.checked_add(args.rows).ok_or("rows overflow")?;
    let expected_ids: Vec<u64> =
        (0..u64::try_from(expected_count).map_err(|_| "rows overflow")?).collect();
    let manifest = Manifest {
        schema_version: 1,
        rows: args.rows,
        dim: args.dim,
        nlist: args.nlist,
        base_rows: BASE_ROWS,
        seed: SEED,
        fixture_dir: fixture_dir.to_string_lossy().into_owned(),
        index_prefix: outcome.index_prefix.clone(),
        header: outcome.header.clone(),
        segments: outcome.new_segments.clone(),
        base_files,
        suffix_files,
        expected_ids,
    };
    let json = serde_json::to_vec_pretty(&manifest)
        .map_err(|error| format!("serialize manifest: {error}"))?;
    fs::write(&manifest_path, json).map_err(|error| {
        format!("write manifest {}: {error}", manifest_path.display())
    })?;

    emitter.emit(json!({
        "event": "final_done",
        "phase": "prepare",
        "action": "prepare",
        "status": "ok",
        "manifest": manifest_path.to_string_lossy(),
        "manifest_bytes": fs::metadata(&manifest_path).map(|meta| meta.len()).unwrap_or(0),
        "rows": manifest.rows,
        "base_rows": manifest.base_rows,
        "expected_keys": manifest.expected_ids.len(),
        "base_segments": manifest.segments.len(),
        "base_files": manifest.base_files.len(),
        "suffix_files": manifest.suffix_files.len(),
        "build_ms": build_ms,
        "process": process_snapshot(),
        "observed_unix_ms": unix_ms(),
    }))?;
    Ok(())
}

// ---------------------------------------------------------------------------
// run
// ---------------------------------------------------------------------------

async fn run(args: &Args, emitter: &mut Emitter) -> Result<(), String> {
    let manifest_path = manifest_path(&args.fixture_dir);
    let manifest_bytes = fs::read(&manifest_path)
        .map_err(|error| format!("read manifest {}: {error}", manifest_path.display()))?;
    let manifest: Manifest =
        serde_json::from_slice(&manifest_bytes).map_err(|error| {
            format!("parse manifest {}: {error}", manifest_path.display())
        })?;
    if manifest.schema_version != 1 {
        return Err(format!(
            "unsupported manifest schema_version {}",
            manifest.schema_version
        ));
    }
    if manifest.rows != args.rows
        || manifest.dim != args.dim
        || manifest.nlist != args.nlist
    {
        return Err(format!(
            "fixture configuration mismatch: fixture rows={} dim={} nlist={}, requested rows={} dim={} nlist={}",
            manifest.rows, manifest.dim, manifest.nlist, args.rows, args.dim, args.nlist
        ));
    }

    emitter.emit(json!({
        "event": "phase_start",
        "phase": "run",
        "action": "run",
        "fixture_dir": manifest.fixture_dir.clone(),
        "manifest": manifest_path.to_string_lossy(),
        "seed": manifest.seed,
        "rows": manifest.rows,
        "dim": manifest.dim,
        "nlist": manifest.nlist,
        "base_rows": manifest.base_rows,
        "streaming_incremental": args.streaming,
        "source_files": manifest.suffix_files.len(),
        "base_segments": manifest.segments.len(),
        "header_bytes": manifest.header.len(),
        "out_unix_ms": unix_ms(),
        "process": process_snapshot(),
    }))?;

    let base = ResolvedIndex {
        kind: IndexKind::Vector,
        index_prefix: manifest.index_prefix.clone(),
        commit_id: 1,
        generation: 1,
        version: 1,
        header: manifest.header.clone(),
        segments: serde_json::to_value(&manifest.segments)
            .map_err(|error| format!("serialize base segments: {error}"))?,
        mutation_head: None,
        mutation_records: 0,
    };
    let output_subprefix = format!(
        "runs/stream-{}-{}-{}",
        if args.streaming { "on" } else { "off" },
        std::process::id(),
        unix_ms()
    );
    let store = local_store();
    let builder = VectorShardIndexBuilder::new(
        store.clone(),
        vector_config(manifest.dim, manifest.nlist),
        manifest.suffix_files.clone(),
        vec![KEY_COLUMN.to_string()],
        SecretMap::default(),
        None,
    )
    .with_base(base)
    .with_index_prefix(manifest.index_prefix.clone())
    .with_output_subprefix(output_subprefix.clone())
    .map_err(|error| format!("output subprefix: {error}"))?
    .with_streaming_incremental(args.streaming);

    // Only this API window is the measured cost. Everything before is fixture
    // loading and everything after is verification.
    let build_started = Instant::now();
    let outcome = builder
        .build()
        .await
        .map_err(|error| format!("incremental build: {error}"))?;
    let build_ms = elapsed_ms(build_started);

    // Immediate snapshot before any verification IO or decoding.
    emitter.emit(json!({
        "event": "build_complete",
        "phase": "run",
        "action": "run",
        "builder": "incremental",
        "streaming_incremental": args.streaming,
        "output_subprefix": output_subprefix,
        "build_ms": build_ms,
        "index_prefix": outcome.index_prefix.clone(),
        "header_bytes": outcome.header.len(),
        "new_segments": outcome.new_segments.len(),
        "upserted_keys": outcome.upserted_keys.len(),
        "source_files": manifest.suffix_files.len(),
        "process": process_snapshot(),
        "observed_unix_ms": unix_ms(),
    }))?;

    let verify_started = Instant::now();
    let verification = match verify(&manifest, &outcome, store).await {
        Ok(verification) => verification,
        Err(error) => {
            emitter.emit(json!({
                "event": "final_done",
                "phase": "run",
                "action": "run",
                "status": "error",
                "streaming_incremental": args.streaming,
                "build_ms": build_ms,
                "error": error,
                "process": process_snapshot(),
                "observed_unix_ms": unix_ms(),
            }))?;
            return Err(error);
        }
    };
    let verification_ms = elapsed_ms(verify_started);
    let all_ok = verification["keyset_complete"].as_bool() == Some(true)
        && verification["header_unchanged"].as_bool() == Some(true)
        && verification["prefix_unchanged"].as_bool() == Some(true)
        && verification["base_coverage_unchanged"].as_bool() == Some(true)
        && verification["suffix_coverage_matches"].as_bool() == Some(true)
        && verification["segment_metadata_consistent"].as_bool() == Some(true)
        && verification["source_keys_match"].as_bool() == Some(true);

    emitter.emit(json!({
        "event": "final_done",
        "phase": "run",
        "action": "run",
        "status": if all_ok { "ok" } else { "error" },
        "streaming_incremental": args.streaming,
        "index_prefix": outcome.index_prefix.clone(),
        "output_subprefix": output_subprefix,
        "build_ms": build_ms,
        "verification_ms": verification_ms,
        "verification": verification,
        "process": process_snapshot(),
        "observed_unix_ms": unix_ms(),
    }))?;

    if all_ok {
        Ok(())
    } else {
        Err(format!(
            "incremental streaming verification failed (streaming={})",
            args.streaming
        ))
    }
}

// ---------------------------------------------------------------------------
// Verification and logical signatures
// ---------------------------------------------------------------------------

async fn verify(
    manifest: &Manifest,
    outcome: &ShardBuildOutcome,
    store: Arc<dyn ObjectStore>,
) -> Result<Value, String> {
    let index_store = IndexStore::new(store, manifest.index_prefix.clone());
    let mut segments: Vec<SegmentEntry> = manifest.segments.clone();
    segments.extend(outcome.new_segments.iter().cloned());
    segments.sort_by_key(|segment| (segment.cluster_id, segment.segment_version));

    let mut segment_hasher = DefaultHasher::new();
    segments.len().hash(&mut segment_hasher);
    let mut decoded_ids: Vec<u64> = Vec::new();
    let mut segment_metadata_consistent = true;
    for segment in &segments {
        let data = read_segment_full(&index_store, &segment.segment_filename)
            .await
            .map_err(|error| {
                format!("read result segment {}: {error}", segment.segment_filename)
            })?;
        segment_metadata_consistent &= data.cluster_id == segment.cluster_id
            && data.version == segment.segment_version
            && data.ids.len() == segment.num_vectors as usize;
        decoded_ids.extend(decode_ids(&data)?);
        hash_segment_payload(&data, &mut segment_hasher);
    }
    decoded_ids.sort_unstable();

    let mut expected_ids = manifest.expected_ids.clone();
    expected_ids.sort_unstable();
    let keyset_complete = decoded_ids == expected_ids;
    let unique_decoded = {
        let unique: HashSet<u64> = decoded_ids.iter().copied().collect();
        unique.len()
    };

    let codec = key_codec()?;
    let suffix_ids: Vec<u64> = manifest
        .expected_ids
        .iter()
        .copied()
        .filter(|id| *id >= manifest.base_rows as u64)
        .collect();
    let expected_keys = codec
        .encode_batch(&id_batch(&suffix_ids)?)
        .map_err(|error| format!("encode expected keys: {error}"))?;
    let expected_keys_signature = keys_signature(&expected_keys);
    let source_keys_signature = keys_signature(&outcome.upserted_keys);

    let base_files: BTreeSet<&str> =
        manifest.base_files.iter().map(String::as_str).collect();
    let suffix_files: BTreeSet<&str> =
        manifest.suffix_files.iter().map(String::as_str).collect();
    let base_coverage: BTreeSet<&str> = manifest
        .segments
        .iter()
        .flat_map(|segment| segment.data_files.iter().map(String::as_str))
        .collect();
    let suffix_coverage: BTreeSet<&str> = outcome
        .new_segments
        .iter()
        .flat_map(|segment| segment.data_files.iter().map(String::as_str))
        .collect();
    let base_coverage_unchanged = base_coverage == base_files;
    let suffix_coverage_matches = suffix_coverage == suffix_files
        && outcome
            .new_segments
            .iter()
            .all(|segment| !segment.data_files.is_empty());

    Ok(json!({
        "keyset_complete": keyset_complete,
        "decoded_ids": decoded_ids.len(),
        "unique_decoded_ids": unique_decoded,
        "expected_ids": expected_ids.len(),
        "base_rows": manifest.base_rows,
        "result_segments": segments.len(),
        "base_segments": manifest.segments.len(),
        "new_segments": outcome.new_segments.len(),
        "header_unchanged": outcome.header == manifest.header,
        "prefix_unchanged": outcome.index_prefix == manifest.index_prefix,
        "base_coverage_unchanged": base_coverage_unchanged,
        "suffix_coverage_matches": suffix_coverage_matches,
        "segment_metadata_consistent": segment_metadata_consistent,
        "source_keys_match": source_keys_signature == expected_keys_signature,
        "source_keys": outcome.upserted_keys.len(),
        "expected_source_keys": expected_keys.len(),
        "encoded_signature": format!("{:016x}", segment_hasher.finish()),
        "source_keys_signature": format!("{source_keys_signature:016x}"),
        "expected_keys_signature": format!("{expected_keys_signature:016x}"),
        "signature_scope": "segments sorted by (cluster_id, segment_version); hashes cluster/version/dims/ids/batch/ex-codes/float bit patterns; random segment filenames excluded",
    }))
}

fn key_codec() -> Result<KeyCodec, String> {
    KeyCodec::new(KeyLayout::new(
        vec![KEY_COLUMN.to_string()],
        vec![DataType::UInt64],
    ))
    .map_err(|error| format!("key codec: {error}"))
}

fn decode_ids(data: &ClusterSegmentData) -> Result<Vec<u64>, String> {
    let arrays = key_codec()?
        .decode(&data.ids)
        .map_err(|error| format!("decode segment ids: {error}"))?;
    let mut ids = Vec::with_capacity(data.ids.len());
    for array in arrays {
        let values = array
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or("decoded segment key is not UInt64")?;
        ids.extend(values.values().iter().copied());
    }
    Ok(ids)
}

fn hash_segment_payload(data: &ClusterSegmentData, hasher: &mut DefaultHasher) {
    data.cluster_id.hash(hasher);
    data.version.hash(hasher);
    data.padded_dim.hash(hasher);
    data.ex_bits.hash(hasher);
    data.ids.len().hash(hasher);
    for id in &data.ids {
        id.as_bytes().hash(hasher);
    }
    data.batch_data.hash(hasher);
    data.ex_codes_packed.hash(hasher);
    for value in &data.centroid {
        value.to_bits().hash(hasher);
    }
    for value in &data.f_add_ex {
        value.to_bits().hash(hasher);
    }
    for value in &data.f_rescale_ex {
        value.to_bits().hash(hasher);
    }
    for value in &data.delta {
        value.to_bits().hash(hasher);
    }
    for value in &data.vl {
        value.to_bits().hash(hasher);
    }
}

fn keys_signature(keys: &[IndexKey]) -> u64 {
    let mut hasher = DefaultHasher::new();
    keys.len().hash(&mut hasher);
    for key in keys {
        key.as_bytes().hash(&mut hasher);
    }
    hasher.finish()
}

fn elapsed_ms(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() {
    let result = run_main().await;
    if let Err(error) = result {
        eprintln!("vector_incremental_stream_bench: {error}");
        std::process::exit(1);
    }
}

async fn run_main() -> Result<(), String> {
    let args = Args::parse()?;
    let mut emitter = Emitter::new(args.out.as_deref())?;
    match args.action {
        Action::Prepare => prepare(&args, &mut emitter).await,
        Action::Run => run(&args, &mut emitter).await,
    }
}
