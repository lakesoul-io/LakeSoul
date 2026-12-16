// SPDX-FileCopyrightText: 2025 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PyO3 bindings for lakesoul-vector crate.
//!
//! Exposes vector-index configuration parsing and `build_shard_vector_index()`
//! to Python — builds an IVF+RaBitQ vector index for a single shard
//! (partition + hash bucket) and persists it to object storage.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_pyarrow::PyArrowType;
use arrow_schema::Schema;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use lakesoul_common::IndexKind;
use lakesoul_common::misc::SecretMap;
#[cfg(feature = "ci-unify")]
use lakesoul_datafusion::vector_index::{
    DropGcReport, DropVectorIndexOptions, DropVectorIndexReport, VectorIndexTableConfig,
    declare_vector_index as declare_vector_index_impl, drop_vector_index_with_store,
    gc_dropped_vector_index_objects as gc_dropped_objects_impl,
    mark_vector_index_available as mark_vector_index_available_impl,
    mark_vector_index_available_for_table,
};
use lakesoul_io::index::commit::ResolvedIndex;
use lakesoul_io::index::key::{KeyCodec, KeyLayout};
use lakesoul_io::index::prefix::{canonical_index_prefix, shard_index_prefix};
use lakesoul_io::object_store_metrics::{
    MonitoredObjectStore, VectorIoSnapshot, vector_io_accounting_enabled, vector_io_snapshot,
};
use lakesoul_io::vector::builder::VectorShardIndexBuilder;
#[cfg(feature = "ci-unify")]
use lakesoul_metadata::MetaDataClient;
use lakesoul_metadata::VectorBatchMetadata;
use lakesoul_metadata::index_catalog::{
    CommitMode, IndexCommitView, IndexSourcePublication, VectorSegmentEntry,
};
use lakesoul_metadata::index_source::{
    IndexSourceCapture, IndexSourceSnapshot, canonical_source_path, source_file_bucket,
    table_cdc_column, table_index_epoch, table_schema_identity, validate_visibility_properties,
};
use lakesoul_vector::rabitq::segment::IndexHeader;
use lakesoul_vector::{IndexKey, Metric, RotatorType, SegmentEntry, VectorIndexConfig};
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use pyo3::prelude::*;
use pyo3::types::PyAny;
use tokio::runtime::Runtime;
use uuid::Uuid;

/// Parse a table's ``vector_index_columns`` property into a list of config dicts.
///
/// The Rust side is the single source of truth for parsing
/// (``VectorIndexConfig::parse_json``). Each returned dict has keys:
/// ``column``, ``dim``, ``nlist``, ``sample_per_centroid``, ``total_bits``,
/// ``metric``, ``rotator_type``, ``seed``, ``use_faster_config``,
/// ``rebuild_mode``, ``max_delta_ratio``.
///
/// Args:
///     value: JSON (single object or array) from the ``vector_index_columns``
///         table property.
///
/// Returns:
///     List of config dicts. Empty list for empty input.
#[pyfunction]
fn parse_vector_index_configs(py: Python<'_>, value: String) -> PyResult<Vec<Py<PyAny>>> {
    use pyo3::types::PyDict;

    let configs = VectorIndexConfig::parse_json(&value).map_err(|e| {
        PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
            "invalid vector_index_columns property: {}",
            e
        ))
    })?;

    let mut result = Vec::with_capacity(configs.len());
    for c in configs {
        let d = PyDict::new(py);
        d.set_item("column", c.column_name)?;
        d.set_item("dim", c.dim)?;
        d.set_item("nlist", c.nlist)?;
        d.set_item("sample_per_centroid", c.sample_per_centroid)?;
        d.set_item("total_bits", c.total_bits)?;
        d.set_item("metric", metric_str(c.metric))?;
        d.set_item("rotator_type", rotator_type_str(c.rotator_type))?;
        d.set_item("seed", c.seed)?;
        d.set_item("use_faster_config", c.use_faster_config)?;
        d.set_item("rebuild_mode", c.rebuild_mode)?;
        d.set_item("max_delta_ratio", c.max_delta_ratio)?;
        result.push(d.into_any().unbind());
    }
    Ok(result)
}

fn metric_str(metric: Metric) -> &'static str {
    match metric {
        Metric::L2 => "L2",
        Metric::InnerProduct => "IP",
    }
}

fn rotator_type_str(rotator: RotatorType) -> &'static str {
    match rotator {
        RotatorType::FhtKacRotator => "FhtKac",
        RotatorType::MatrixRotator => "Matrix",
    }
}

/// Build a vector index for a single shard (one partition + one hash bucket).
///
/// Reads parquet files, extracts PK + vector columns, builds an IVF+RaBitQ
/// index using two-pass streaming, and persists to object storage under
/// ``index_prefix``.
///
/// When ``table_id`` is supplied, the builder captures the coherent source
/// metadata snapshot, resolves the canonical shard prefix and complete file
/// order, and publishes an ``index_source_snapshot`` proof atomically with the
/// index commit (CDC tables get tombstone-aware builds). ``file_paths`` then
/// identify which shard is being built; direct writer-only calls without a
/// table id keep the file-derived prefix and coverage-only commit.
///
/// Args:
///     store_config: dict with S3 credentials. Keys:
///         ``type`` ("s3" or "local"),
///         ``bucket``, ``region`` (default "us-east-1"),
///         ``access_key_id``, ``secret_access_key``,
///         ``endpoint`` (optional)
///     file_paths: list of parquet file paths for this shard
///     pk_columns: names of the primary key columns (in key order)
///     vector_column: name of the vector column (FixedSizeList<Float32>)
///     dim: vector dimension
///     nlist: number of IVF clusters (default 256)
///     sample_per_centroid: k-means training vectors per centroid (default 64);
///         the reservoir keeps at most nlist * sample_per_centroid vectors
///     total_bits: RaBitQ total bits (default 7)
///     metric: distance metric, "L2" or "IP" (InnerProduct)
///     rotator_type: rotation type, "FhtKac" or "Matrix" (default "FhtKac")
///     seed: random seed (default 42)
///     use_faster_config: fast-quantization mode (default True)
///
/// Returns:
///     "ok" on success, raises RuntimeError on failure
#[pyfunction]
#[pyo3(signature = (
    store_config,
    file_paths,
    pk_columns,
    vector_column,
    dim,
    nlist = 256,
    total_bits = 7,
    metric = String::from("L2"),
    rotator_type = String::from("FhtKac"),
    seed = 42,
    use_faster_config = true,
    sample_per_centroid = 64,
    rebuild_mode = String::from("auto"),
    max_delta_ratio = 1.0,
    shard_max_delta_ratio = 0.1,
    table_id = None,
))]
#[allow(clippy::too_many_arguments)]
fn build_shard_vector_index(
    store_config: HashMap<String, String>,
    file_paths: Vec<String>,
    pk_columns: Vec<String>,
    vector_column: String,
    dim: usize,
    nlist: usize,
    total_bits: usize,
    metric: String,
    rotator_type: String,
    seed: u64,
    use_faster_config: bool,
    sample_per_centroid: usize,
    rebuild_mode: String,
    max_delta_ratio: f64,
    shard_max_delta_ratio: f64,
    table_id: Option<String>,
) -> PyResult<String> {
    run_shard_vector_index(
        store_config,
        file_paths,
        pk_columns,
        vector_column,
        dim,
        nlist,
        total_bits,
        metric,
        rotator_type,
        seed,
        use_faster_config,
        sample_per_centroid,
        false,
        rebuild_mode,
        max_delta_ratio,
        shard_max_delta_ratio,
        table_id,
    )
}

/// Rebuild a vector index shard from scratch (fresh IVF k-means over all of
/// the shard's data files, published as a new index generation).
///
/// With ``table_id`` the rebuild reads the complete active file list from the
/// coherent metadata snapshot, publishes a fresh verified proof, and uses the
/// canonical shard prefix. *file_paths* must identify the shard (all active
/// files in the normal caller); direct writer-only calls without a table id
/// rebuild only the supplied files and remain coverage-only.
///
/// Returns:
///     "ok" on success, raises RuntimeError on failure
#[pyfunction]
#[pyo3(signature = (
    store_config,
    file_paths,
    pk_columns,
    vector_column,
    dim,
    nlist = 256,
    total_bits = 7,
    metric = String::from("L2"),
    rotator_type = String::from("FhtKac"),
    seed = 42,
    use_faster_config = true,
    sample_per_centroid = 64,
    rebuild_mode = String::from("auto"),
    max_delta_ratio = 1.0,
    shard_max_delta_ratio = 0.1,
    table_id = None,
))]
#[allow(clippy::too_many_arguments)]
fn rebuild_shard_vector_index(
    store_config: HashMap<String, String>,
    file_paths: Vec<String>,
    pk_columns: Vec<String>,
    vector_column: String,
    dim: usize,
    nlist: usize,
    total_bits: usize,
    metric: String,
    rotator_type: String,
    seed: u64,
    use_faster_config: bool,
    sample_per_centroid: usize,
    rebuild_mode: String,
    max_delta_ratio: f64,
    shard_max_delta_ratio: f64,
    table_id: Option<String>,
) -> PyResult<String> {
    run_shard_vector_index(
        store_config,
        file_paths,
        pk_columns,
        vector_column,
        dim,
        nlist,
        total_bits,
        metric,
        rotator_type,
        seed,
        use_faster_config,
        sample_per_centroid,
        true,
        rebuild_mode,
        max_delta_ratio,
        shard_max_delta_ratio,
        table_id,
    )
}

/// Rebuild a table's vector index through the proof-publishing Rust path.
///
/// The per-shard builders publish verified source proofs when given a metadata
/// table id; this entry remains the full-table atomic rebuild used by the
/// worker and `REINDEX`: it captures proofs for every shard, publishes the new
/// generation, and bumps the index epoch before capture so availability and
/// proof epochs stay aligned.
///
/// Returns:
///     A short status string; raises RuntimeError on failure.
#[cfg(feature = "ci-unify")]
#[pyfunction]
#[pyo3(signature = (store_config, table_id, pk_columns, columns = None))]
fn rebuild_table_vector_index(
    store_config: HashMap<String, String>,
    table_id: String,
    pk_columns: Vec<String>,
    columns: Option<Vec<String>>,
) -> PyResult<String> {
    let runtime = Runtime::new().map_err(|error| {
        PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
            "failed to create tokio runtime: {error}"
        ))
    })?;
    runtime.block_on(async move {
        let client = lakesoul_metadata::MetaDataClient::from_env()
            .await
            .map_err(|error| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                    "vector rebuild requires metadata access: {error}"
                ))
            })?;
        let table_info = client
            .get_table_info_by_table_id(&table_id)
            .await
            .map_err(|error| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                    "vector rebuild requires table metadata: {error}"
                ))
            })?
            .ok_or_else(|| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                    "table {table_id} not found"
                ))
            })?;
        let rebuilt = lakesoul_datafusion::vector_index::rebuild_vector_index_columns_for_table(
            &client,
            &table_info,
            &pk_columns,
            columns.map(|columns| columns.into_iter().collect()),
            SecretMap::from(store_config),
        )
        .await
        .map_err(|error| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                "vector rebuild failed: {error}"
            ))
        })?;
        Ok(format!("rebuilt {rebuilt} shard(s)"))
    })
}

/// Every data file the current index commit certifies it covers.
///
/// Commit-level coverage wins; legacy commits carry the file list on their
/// segments instead.
fn indexed_coverage(view: &IndexCommitView<VectorSegmentEntry>) -> Vec<String> {
    match view.covered_files.as_deref() {
        Some(coverage) => coverage.iter().map(|file| file.path.clone()).collect(),
        None => view
            .segments
            .iter()
            .flat_map(|segment| segment.data_files.iter().cloned())
            .collect(),
    }
}

fn runtime_error(message: impl std::fmt::Display) -> PyErr {
    PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(message.to_string())
}

/// Whether a captured base index header matches the configuration a Python
/// build is about to use. A mismatch must retrain from the complete source
/// snapshot instead of appending a delta with an incompatible codebook.
fn header_matches_config(
    view: &IndexCommitView<VectorSegmentEntry>,
    config: &VectorIndexConfig,
) -> bool {
    IndexHeader::deserialize(&view.header).is_ok_and(|header| {
        header.dim == config.dim
            && header.metric == config.metric
            && header.total_bits == config.total_bits
            && header.rotator_type == config.rotator_type
    })
}

/// The Python explicit-build drift policy: rebuild when a cluster accumulates
/// too many runs, a cluster delta/base ratio passes `max_delta_ratio`, or the
/// shard ratio passes `shard_max_delta_ratio`.
fn drift_rebuild_needed(
    view: &IndexCommitView<VectorSegmentEntry>,
    config: &VectorIndexConfig,
    shard_max_delta_ratio: f64,
) -> bool {
    if !config.rebuild_mode.eq_ignore_ascii_case("auto") {
        return false;
    }
    let stats = view.cluster_stats();
    let base_rows: u64 = stats.iter().map(|c| c.base_vectors as u64).sum();
    let delta_rows: u64 = stats.iter().map(|c| c.delta_vectors as u64).sum();
    let shard_ratio = if base_rows == 0 {
        0.0
    } else {
        delta_rows as f32 / base_rows as f32
    };
    // Python writes append one delta run per shard per write and have no
    // background worker to fold them. Keep the run count bounded by rebuilding
    // the shard from its complete active file set, mirroring the maintenance
    // worker's K target. `None` means the documented `0` (disabled).
    let segment_bound: Option<usize> = match std::env::var("LAKESOUL_VECTOR_MAX_CLUSTER_SEGMENTS")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
    {
        Some(0) => None,
        Some(limit) => Some(limit),
        None => Some(2),
    };
    let max_segments_per_cluster = {
        let mut counts: HashMap<u32, usize> = HashMap::new();
        for segment in &view.segments {
            *counts.entry(segment.cluster_id).or_insert(0) += 1;
        }
        counts.values().copied().max().unwrap_or(0)
    };
    let runs_out_of_bound = segment_bound.is_some_and(|limit| max_segments_per_cluster >= limit);
    runs_out_of_bound
        || stats
            .iter()
            .any(|cluster| cluster.delta_ratio() > config.max_delta_ratio)
        || (shard_max_delta_ratio > 0.0 && shard_ratio > shard_max_delta_ratio as f32)
}

/// Canonical shard identity and complete active file list from one metadata
/// snapshot. Source proofs are only truthful against this exact file order.
struct SnapshotShardContext {
    partition_desc: String,
    bucket_id: u32,
    complete_files: Vec<String>,
    file_exist_cols: HashMap<String, String>,
}

fn snapshot_shard_context(
    snapshot: &VectorBatchMetadata,
    provided_raw: &[String],
) -> PyResult<SnapshotShardContext> {
    let provided: Vec<String> = provided_raw
        .iter()
        .map(|path| canonical_source_path(path))
        .collect::<std::result::Result<_, _>>()
        .map_err(|error| {
            runtime_error(format!(
                "vector index build files cannot be proven as source identities: {error}"
            ))
        })?;
    let mut anchor: Option<(String, String)> = None;
    'anchor: for path in &provided {
        for file in &snapshot.data_files {
            if canonical_source_path(&file.path).ok().as_deref() == Some(path.as_str()) {
                anchor = Some((path.clone(), file.partition_desc.clone()));
                break 'anchor;
            }
        }
    }
    let (anchor_path, partition_desc) = anchor.ok_or_else(|| {
        runtime_error("vector index build files are not active in the current source snapshot")
    })?;
    let bucket_id = source_file_bucket(&anchor_path).map_err(|error| {
        runtime_error(format!(
            "vector index build files have an unprovable source bucket: {error}"
        ))
    })?;
    let mut complete_files: Vec<String> = Vec::new();
    let mut file_exist_cols: HashMap<String, String> = HashMap::new();
    for file in &snapshot.data_files {
        if file.partition_desc != partition_desc {
            continue;
        }
        let canonical = canonical_source_path(&file.path).map_err(|error| {
            runtime_error(format!(
                "vector source snapshot contains an invalid file identity: {error}"
            ))
        })?;
        if source_file_bucket(&canonical).map_err(|error| {
            runtime_error(format!(
                "vector source snapshot contains an invalid bucket: {error}"
            ))
        })? == bucket_id
        {
            file_exist_cols.insert(canonical.clone(), file.file_exist_cols.clone());
            complete_files.push(canonical);
        }
    }
    if complete_files.is_empty() {
        return Err(runtime_error(
            "vector source snapshot has no active files for the requested shard",
        ));
    }
    for path in &provided {
        if let Some(file) = snapshot
            .data_files
            .iter()
            .find(|file| canonical_source_path(&file.path).ok().as_deref() == Some(path.as_str()))
            && (file.partition_desc != partition_desc
                || source_file_bucket(path).ok() != Some(bucket_id))
        {
            return Err(runtime_error(
                "vector index build received files from multiple shards",
            ));
        }
    }
    Ok(SnapshotShardContext {
        partition_desc,
        bucket_id,
        complete_files,
        file_exist_cols,
    })
}

/// Build choice for one Python shard publication.
struct ShardBuildPlan {
    mode: CommitMode,
    /// Files the native builder reads (delta: pending suffix; rebuild: full
    /// active shard in metadata order).
    files: Vec<String>,
    /// Files recorded as newly covered by this commit.
    coverage_files: Vec<String>,
    /// Exact catalog view captured before building; used for CAS and to pin a
    /// delta base.
    base: Option<IndexCommitView<VectorSegmentEntry>>,
    /// Source proof to publish atomically, when the shard could be tied to a
    /// coherent metadata snapshot.
    proof: Option<IndexSourceSnapshot>,
    /// CDC change column for builder tombstone handling, if the table uses CDC.
    cdc_column: Option<String>,
    /// No new source files and no drift: nothing to publish.
    noop: bool,
    /// The index content is current, but the captured source snapshot moved
    /// (partition version or metadata snapshot); publish a proof-only delta
    /// so index-only queries remain on the verified path.
    proof_only: bool,
}

#[allow(clippy::too_many_arguments)]
fn run_shard_vector_index(
    store_config: HashMap<String, String>,
    file_paths: Vec<String>,
    pk_columns: Vec<String>,
    vector_column: String,
    dim: usize,
    nlist: usize,
    total_bits: usize,
    metric: String,
    rotator_type: String,
    seed: u64,
    use_faster_config: bool,
    sample_per_centroid: usize,
    force_rebuild: bool,
    rebuild_mode: String,
    max_delta_ratio: f64,
    shard_max_delta_ratio: f64,
    table_id: Option<String>,
) -> PyResult<String> {
    let store = create_object_store(&store_config)?;

    let metric = match metric.to_lowercase().as_str() {
        "l2" => Metric::L2,
        "ip" | "innerproduct" => Metric::InnerProduct,
        other => {
            return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
                "unknown metric '{}', expected 'L2' or 'IP'",
                other
            )));
        }
    };
    let rotator_type = match rotator_type.to_lowercase().as_str() {
        "fhtkac" | "fht" => RotatorType::FhtKacRotator,
        "matrix" => RotatorType::MatrixRotator,
        other => {
            return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
                "unknown rotator_type '{}', expected 'FhtKac' or 'Matrix'",
                other
            )));
        }
    };

    if !(1..=lakesoul_vector::config::MAX_SAMPLE_PER_CENTROID).contains(&sample_per_centroid) {
        return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
            "sample_per_centroid must be in 1..={} (got {sample_per_centroid})",
            lakesoul_vector::config::MAX_SAMPLE_PER_CENTROID
        )));
    }

    let config = VectorIndexConfig {
        column_name: vector_column,
        dim,
        nlist,
        sample_per_centroid,
        total_bits,
        metric,
        rotator_type,
        seed,
        use_faster_config,
        rebuild_mode: rebuild_mode.clone(),
        max_delta_ratio: max_delta_ratio as f32,
    };

    // Build object_store_options for LakeSoulReader (converted from store_config)
    let object_store_options = store_config.clone();
    let default_fs = store_config
        .get("default_fs")
        .cloned()
        .or_else(|| store_config.get("bucket").map(|b| format!("s3://{}", b)));

    let file_prefix = shard_index_prefix(&file_paths, IndexKind::Vector, &config.column_name);
    let new_files = file_paths.clone();
    let builder_store_options = SecretMap::from(object_store_options);

    let runtime = Runtime::new().map_err(|e| {
        PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
            "failed to create tokio runtime: {}",
            e
        ))
    })?;

    let io_before = vector_io_accounting_enabled().then(vector_io_snapshot);
    let actual_prefix = Arc::new(std::sync::Mutex::new(file_prefix.clone()));
    let actual_prefix_writer = Arc::clone(&actual_prefix);
    let published_mode = Arc::new(std::sync::Mutex::new(String::from("none")));
    let published_mode_writer = Arc::clone(&published_mode);
    let result = runtime.block_on(async move {
        let client = lakesoul_metadata::MetaDataClient::from_env()
            .await
            .map_err(|error| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                    "vector index build requires metadata access: {error}"
                ))
            })?;
        // Source proofs bind the table's current vector index epoch. Python
        // builds must settle the availability/epoch transition before capture,
        // exactly like the Rust worker and full-table rebuild: the first build
        // flips `vector_index_available` from false to true and bumps the
        // epoch, which would otherwise stale every proof published below.
        #[cfg(feature = "ci-unify")]
        if let Some(id) = &table_id {
            let info = client
                .get_table_info_by_table_id(id)
                .await
                .map_err(|error| {
                    runtime_error(format!(
                        "vector index build could not read table metadata for '{id}': {error}"
                    ))
                })?
                .ok_or_else(|| {
                    runtime_error(format!(
                        "vector index build source table '{id}' disappeared"
                    ))
                })?;
            mark_vector_index_available_for_table(&client, &info, true)
                .await
                .map_err(|error| {
                    runtime_error(format!(
                        "vector index build could not publish availability/epoch for '{id}': {error}"
                    ))
                })?;
        }
        let catalog = client.vector_index_catalog();
        let snapshot = match &table_id {
            Some(id) => Some(
                client
                    .vector_batch_metadata(id)
                    .await
                    .map_err(|error| {
                        runtime_error(format!(
                            "vector index build could not capture source snapshot for '{id}': {error}"
                        ))
                    })?
                    .ok_or_else(|| {
                        runtime_error(format!(
                            "vector index build source table '{id}' disappeared"
                        ))
                    })?,
            ),
            None => None,
        };
        let shard_context = match &snapshot {
            Some(snapshot) => Some(snapshot_shard_context(snapshot, &new_files)?),
            None => None,
        };
        // Proof publications must use the canonical metadata shard prefix
        // (`root/_vector_index/column/logical-partition/bucket`), not the
        // file-derived compatibility prefix, because the proof identity uses
        // the logical partition descriptor. Writer-only low-level builds
        // without a table id keep the file-derived prefix.
        let index_prefix = match (&snapshot, &shard_context) {
            (Some(snapshot), Some(context)) => canonical_index_prefix(
                &snapshot.table_info.table_path,
                &context.partition_desc,
                context.bucket_id,
                IndexKind::Vector,
                &config.column_name,
            )
            .map_err(|error| {
                runtime_error(format!(
                    "could not derive canonical vector index prefix: {error}"
                ))
            })?,
            _ => file_prefix.clone(),
        };
        if let Ok(mut prefix) = actual_prefix_writer.lock() {
            *prefix = index_prefix.clone();
        }
        // An explicit build may recover a dropped index whose declaration was
        // kept (`drop_vector_index(keep_declaration=true)`). Clear its drop
        // tombstone before building, then publish a fresh generation. A
        // concurrent drop still wins through the commit's tombstone check.
        let dropped = if snapshot.is_some() {
            catalog.is_dropped(&index_prefix).await.map_err(|error| {
                runtime_error(format!(
                    "vector index build could not inspect drop state at '{index_prefix}': {error}"
                ))
            })?
        } else {
            false
        };
        if dropped {
            catalog.clear_dropped(&index_prefix).await.map_err(|error| {
                runtime_error(format!(
                    "vector index build could not clear drop tombstone at '{index_prefix}': {error}"
                ))
            })?;
        }
        let force_rebuild = force_rebuild || dropped;
        // When a coherent source snapshot is available, use its captured index
        // view as the build expectation; the commit's source proof must match
        // the same snapshot. Writer-only low-level calls without `table_id`
        // keep resolving the head directly and remain coverage-only.
        let resolved = match &snapshot {
            Some(snapshot) => snapshot.index_views.get(&index_prefix).cloned(),
            None => catalog.resolve(&index_prefix).await.map_err(|error| {
                runtime_error(format!(
                    "failed to resolve vector index at '{index_prefix}': {error}"
                ))
            })?,
        };

        let make_builder = |files: Vec<String>, config: VectorIndexConfig| {
            VectorShardIndexBuilder::new(
                store.clone(),
                config,
                files,
                pk_columns.clone(),
                builder_store_options.clone(),
                default_fs.clone(),
            )
            .with_index_prefix(index_prefix.clone())
        };

        let plan: ShardBuildPlan = if let Some(snapshot) = &snapshot {
            let table = &snapshot.table_info;
            let properties: serde_json::Value = serde_json::from_str(&table.properties)
                .map_err(|error| {
                    runtime_error(format!(
                        "vector source snapshot has invalid table properties: {error}"
                    ))
                })?;
            validate_visibility_properties(&properties).map_err(|error| {
                runtime_error(format!(
                    "vector index build refuses source proof for malformed visibility properties: {error}"
                ))
            })?;
            let index_epoch = table_index_epoch(&properties).map_err(|error| {
                runtime_error(format!("invalid vector index epoch in table properties: {error}"))
            })?;
            let schema_identity = table_schema_identity(table).map_err(|error| {
                runtime_error(format!("could not derive source schema identity: {error}"))
            })?;
            let cdc_column = table_cdc_column(&properties);

            let context = shard_context.as_ref().ok_or_else(|| {
                runtime_error("vector source snapshot context disappeared")
            })?;
            let partition_desc = context.partition_desc.clone();
            let bucket_id = context.bucket_id;
            let complete = context.complete_files.clone();

            let base_proof = match &resolved {
                Some(view) => catalog
                    .source_store()
                    .await
                    .lookup(view.commit_id)
                    .await
                    .map_err(|error| {
                        runtime_error(format!(
                            "vector index build could not load source proof at '{index_prefix}': {error}"
                        ))
                    })?,
                None => None,
            };
            // A delta publication is only truthful when the base commit is
            // already proof-backed, covers exactly its proof's source files, and
            // uses the same codebook/header configuration.
            let base_compatible = match (&resolved, &base_proof) {
                (Some(view), Some(proof)) => {
                    let coverage_matches = match view.covered_files.as_deref() {
                        Some(coverage) => {
                            let actual: HashSet<String> = coverage
                                .iter()
                                .map(|file| canonical_source_path(&file.path))
                                .collect::<std::result::Result<_, _>>()
                                .map_err(|error| {
                                    runtime_error(format!(
                                        "base index coverage has an invalid source path: {error}"
                                    ))
                                })?;
                            let expected: HashSet<&str> = proof
                                .source_files
                                .iter()
                                .map(|file| file.path.as_str())
                                .collect();
                            actual.len() == coverage.len()
                                && actual.len() == expected.len()
                                && actual.iter().all(|path| expected.contains(path.as_str()))
                        }
                        None => false,
                    };
                    coverage_matches && header_matches_config(view, &config)
                }
                _ => false,
            };
            let drift = !force_rebuild
                && resolved
                    .as_ref()
                    .is_some_and(|view| drift_rebuild_needed(view, &config, shard_max_delta_ratio));
            let delta_candidate = if !force_rebuild && resolved.is_some() && base_compatible {
                let base = base_proof.as_ref().ok_or_else(|| {
                    runtime_error("base compatibility was recorded without a source proof")
                })?;
                let candidate = IndexSourceSnapshot::capture(
                    snapshot,
                    &complete,
                    IndexSourceCapture {
                        partition_desc: partition_desc.clone(),
                        column: config.column_name.clone(),
                        bucket_id,
                        index_epoch,
                        schema_identity: schema_identity.clone(),
                        codebook_id: base.codebook_id.clone(),
                        visibility_complete: true,
                    },
                )
                .map_err(|error| {
                    runtime_error(format!(
                        "could not capture vector source proof for '{index_prefix}': {error}"
                    ))
                })?;
                candidate.allows_delta_from(base).then_some(candidate)
            } else {
                None
            };
            let missing = delta_candidate.as_ref().and_then(|_| {
                base_proof.as_ref().and_then(|base| {
                    complete
                        .get(base.source_files.len()..)
                        .map(|files| files.to_vec())
                })
            });
            // Files that omit the vector column mean "vector unchanged"; a
            // delta read of only those files would turn them into null/masked
            // values. Rebuild from the complete MOR snapshot in that case, as
            // the worker does for sparse suffixes.
            let sparse_suffix = missing.as_ref().is_some_and(|files| {
                files.iter().any(|path| {
                    let Some(columns) = context.file_exist_cols.get(path) else {
                        return true;
                    };
                    let fields: HashSet<&str> = columns
                        .split(',')
                        .map(str::trim)
                        .filter(|field| !field.is_empty())
                        .collect();
                    !fields.contains(config.column_name.as_str())
                        || !pk_columns
                            .iter()
                            .all(|key| fields.contains(key.as_str()))
                })
            });
            let can_delta = delta_candidate.is_some() && !sparse_suffix;
            let source_snapshot_advanced =
                delta_candidate.as_ref().is_some_and(|candidate| {
                    base_proof.as_ref().is_some_and(|base| {
                        candidate.source_partition_version
                            != base.source_partition_version
                            || candidate.metadata_snapshot != base.metadata_snapshot
                    })
                });
            let (mode, files, coverage_files, noop, proof_only) =
                if can_delta
                    && missing.as_ref().is_some_and(|files| !files.is_empty())
                    && !drift
                {
                    let missing = missing.unwrap_or_default();
                    (CommitMode::Delta, missing.clone(), missing, false, false)
                } else if can_delta
                    && missing.as_ref().is_some_and(|files| files.is_empty())
                    && !drift
                {
                    if source_snapshot_advanced {
                        (CommitMode::Delta, Vec::new(), Vec::new(), false, true)
                    } else {
                        (CommitMode::Delta, Vec::new(), Vec::new(), true, false)
                    }
                } else {
                    (
                        CommitMode::Rebuild,
                        complete.clone(),
                        complete.clone(),
                        false,
                        false,
                    )
                };
            let proof = if noop {
                None
            } else if mode == CommitMode::Delta {
                delta_candidate
            } else {
                Some(
                    IndexSourceSnapshot::capture(
                        snapshot,
                        &complete,
                        IndexSourceCapture {
                            partition_desc,
                            column: config.column_name.clone(),
                            bucket_id,
                            index_epoch,
                            schema_identity,
                            codebook_id: Uuid::new_v4().to_string(),
                            visibility_complete: true,
                        },
                    )
                    .map_err(|error| {
                        runtime_error(format!(
                            "could not capture vector source proof for '{index_prefix}': {error}"
                        ))
                    })?,
                )
            };
            if drift && !noop {
                log::info!(
                    "vector shard '{index_prefix}' drifted past its rebuild thresholds; retraining from {} files",
                    complete.len()
                );
            }
            ShardBuildPlan {
                mode,
                files,
                coverage_files,
                base: resolved,
                proof,
                cdc_column,
                noop,
                proof_only,
            }
        } else {
            // Writer-only low-level builds have no metadata table id, so they
            // cannot prove a source snapshot; preserve the historical
            // coverage-only behavior for those direct callers.
            match &resolved {
                Some(view) if !force_rebuild => {
                    if drift_rebuild_needed(view, &config, shard_max_delta_ratio) {
                        let mut all_files = indexed_coverage(view);
                        all_files.extend(new_files.iter().cloned());
                        let mut seen = HashSet::new();
                        all_files.retain(|file| seen.insert(file.clone()));
                        log::info!(
                            "vector shard '{index_prefix}' drifted past max_delta_ratio={}; rebuilding from {} files",
                            config.max_delta_ratio,
                            all_files.len()
                        );
                        ShardBuildPlan {
                            mode: CommitMode::Rebuild,
                            files: all_files.clone(),
                            coverage_files: all_files,
                            base: resolved,
                            proof: None,
                            cdc_column: None,
                            noop: false,
                            proof_only: false,
                        }
                    } else {
                        ShardBuildPlan {
                            mode: CommitMode::Delta,
                            files: new_files.clone(),
                            coverage_files: new_files.clone(),
                            base: resolved,
                            proof: None,
                            cdc_column: None,
                            noop: false,
                            proof_only: false,
                        }
                    }
                }
                _ => ShardBuildPlan {
                    mode: CommitMode::Rebuild,
                    files: new_files.clone(),
                    coverage_files: new_files.clone(),
                    base: resolved,
                    proof: None,
                    cdc_column: None,
                    noop: false,
                    proof_only: false,
                },
            }
        };

        if plan.noop {
            return Ok("ok".to_string());
        }
        if plan.proof_only {
            let base = plan.base.as_ref().ok_or_else(|| {
                runtime_error(format!(
                    "vector proof refresh at '{index_prefix}' has no captured base"
                ))
            })?;
            let proof = plan.proof.as_ref().ok_or_else(|| {
                runtime_error(format!(
                    "vector proof refresh at '{index_prefix}' has no captured proof"
                ))
            })?;
            let coverage = base.covered_files.clone().ok_or_else(|| {
                runtime_error(format!(
                    "vector proof refresh at '{index_prefix}' has no base coverage"
                ))
            })?;
            let publication = IndexSourcePublication {
                mode: CommitMode::Delta,
                expected: (base.generation, base.version),
                mutation_head: base.mutation_head.clone(),
                mutation_records: base.mutation_records,
                source: proof,
            };
            catalog
                .commit_with_source_coverage(
                    &index_prefix,
                    &base.header,
                    &[],
                    publication,
                    &coverage,
                )
                .await
                .map_err(|error| {
                    runtime_error(format!(
                        "vector source proof refresh at '{index_prefix}' failed: {error}"
                    ))
                })?;
            if let Ok(mut label) = published_mode_writer.lock() {
                *label = "delta".to_string();
            }
            return Ok("ok".to_string());
        }
        if let Ok(mut label) = published_mode_writer.lock() {
            *label = match plan.mode {
                CommitMode::Rebuild => "rebuild".to_string(),
                CommitMode::Delta => "delta".to_string(),
            };
        }
        let base_pin = if plan.mode == CommitMode::Delta {
            let base = plan.base.as_ref().ok_or_else(|| {
                runtime_error(format!(
                    "vector delta build at '{index_prefix}' has no captured base"
                ))
            })?;
            let pins = [(index_prefix.clone(), base.commit_id)];
            Some(
                catalog
                    .acquire_pinned_read_views(&pins, "python-vector-build")
                    .await
                    .map_err(|error| {
                        runtime_error(format!(
                            "vector index build could not pin captured base at '{index_prefix}': {error}"
                        ))
                    })?,
            )
        } else {
            None
        };
        let mut builder = make_builder(plan.files.clone(), config.clone());
        if let Some(cdc_column) = &plan.cdc_column {
            // Rebuilds read the MOR/CDC-visible rows and drop tombstones;
            // deltas read raw event rows and turn deletes into mutation keys.
            builder = builder.with_cdc_column(
                cdc_column.clone(),
                plan.mode == CommitMode::Rebuild,
            );
        }
        if plan.mode == CommitMode::Delta {
            let base = plan.base.as_ref().ok_or_else(|| {
                runtime_error(format!(
                    "vector delta build at '{index_prefix}' has no captured base view"
                ))
            })?;
            let resolved_shard = to_resolved_shard(&index_prefix, base).map_err(|error| {
                runtime_error(format!(
                    "failed to serialize vector index segments: {error}"
                ))
            })?;
            builder = builder.with_base(resolved_shard);
        }
        let check_base_pin = || -> PyResult<()> {
            if let Some(pin) = &base_pin {
                pin.ensure_valid().map_err(|error| {
                    PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                        "vector index build lost its captured base pin at '{index_prefix}': {error}"
                    ))
                })?;
            }
            Ok(())
        };
        let result = async {
            check_base_pin()?;
            // Let the build drain its object-store work before checking the pin again.
            let build_result = if plan.mode == CommitMode::Rebuild {
                builder.rebuild().await
            } else {
                builder.build().await
            };
            if let Err(error) = check_base_pin() {
                if let Ok(outcome) = &build_result {
                    discard_unpublished_vector_segments(&store, outcome).await;
                }
                return Err(error);
            }
            let outcome = build_result.map_err(|e| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                    "vector index build failed: {e:?}"
                ))
            })?;

            if !outcome.new_segments.is_empty() || !outcome.upserted_keys.is_empty() {
                let segments =
                    to_catalog_segments(&outcome.new_segments, &plan.coverage_files);
                if let Err(error) = check_base_pin() {
                    discard_unpublished_vector_segments(&store, &outcome).await;
                    return Err(error);
                }
                let committed = if let Some(proof) = &plan.proof {
                    lakesoul_vector::vector_commit::commit_vector_build_with_source(
                        &store,
                        &catalog,
                        &outcome.index_prefix,
                        &outcome.header,
                        segments,
                        outcome.upserted_keys,
                        plan.mode,
                        plan.base.as_ref(),
                        proof,
                    )
                    .await
                } else {
                    lakesoul_vector::vector_commit::commit_vector_build(
                        &store,
                        &catalog,
                        &outcome.index_prefix,
                        &outcome.header,
                        segments,
                        outcome.upserted_keys,
                        plan.mode,
                        plan.base.as_ref(),
                    )
                    .await
                };
                let committed = committed.map_err(|e| {
                    runtime_error(format!("vector index commit failed: {e}"))
                })?;
                if committed.is_none()
                    && catalog
                        .is_dropped(&outcome.index_prefix)
                        .await
                        .map_err(|error| {
                            runtime_error(format!(
                                "vector index build could not verify drop state: {error}"
                            ))
                        })?
                {
                    return Err(runtime_error(format!(
                        "vector index shard '{}' was dropped during the build",
                        outcome.index_prefix
                    )));
                }
            }
            Ok("ok".to_string())
        }
        .await;
        // This per-call runtime can shut down before an async Drop release runs.
        // A release failure must never override the observed publication result.
        if let Some(pin) = base_pin
            && let Err(error) = pin.release().await
        {
            log::warn!("could not release vector base pin at '{index_prefix}': {error}");
        }
        result
    });
    if let Some(before) = io_before {
        let delta = VectorIoSnapshot::delta(vector_io_snapshot(), before);
        let mode_label = published_mode
            .lock()
            .map(|label| label.clone())
            .unwrap_or_else(|_| "unknown".to_string());
        let prefix_label = actual_prefix
            .lock()
            .map(|prefix| prefix.clone())
            .unwrap_or_else(|_| "<unknown>".to_string());
        println!(
            "VECTOR_PUBLISH_IO mode={mode_label} force_rebuild={force_rebuild} puts={} put_bytes={} prefix={prefix_label}",
            delta.puts, delta.put_bytes,
        );
    }
    result
}

async fn discard_unpublished_vector_segments(
    store: &Arc<dyn ObjectStore>,
    outcome: &lakesoul_io::vector::builder::ShardBuildOutcome,
) {
    use object_store::ObjectStoreExt;
    let istore = lakesoul_vector::IndexStore::new(store.clone(), outcome.index_prefix.clone());
    for segment in &outcome.new_segments {
        let object = istore.full_path(&segment.segment_filename);
        if let Err(error) = store.delete(&object).await {
            log::warn!("could not remove unpublished vector segment '{object}': {error}");
        }
    }
}

fn to_resolved_shard(
    prefix: &str,
    view: &IndexCommitView<VectorSegmentEntry>,
) -> Result<ResolvedIndex, serde_json::Error> {
    let segments: Vec<SegmentEntry> = view
        .segments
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
        .collect();
    Ok(ResolvedIndex {
        kind: IndexKind::Vector,
        index_prefix: prefix.to_string(),
        commit_id: view.commit_id,
        generation: view.generation,
        version: view.version,
        header: view.header.clone(),
        segments: serde_json::to_value(&segments)?,
        mutation_head: view.mutation_head.clone(),
        mutation_records: view.mutation_records,
    })
}

fn to_catalog_segments(
    segments: &[SegmentEntry],
    data_files: &[String],
) -> Vec<VectorSegmentEntry> {
    segments
        .iter()
        .map(|segment| VectorSegmentEntry {
            cluster_id: segment.cluster_id,
            segment_version: segment.segment_version,
            filename: segment.segment_filename.clone(),
            num_vectors: segment.num_vectors,
            file_size: segment.file_size,
            data_files: data_files.to_vec(),
            birth_version: segment.birth_version,
        })
        .collect()
}

/// Create an ObjectStore from a Python configuration dict.
pub(crate) fn create_object_store(
    config: &HashMap<String, String>,
) -> PyResult<Arc<dyn ObjectStore>> {
    let store_type = config.get("type").map(|s| s.as_str()).unwrap_or("s3");

    match store_type {
        "s3" => {
            let store = create_s3_store(config)?;
            Ok(Arc::new(MonitoredObjectStore::new(store, "s3")))
        }
        "local" | "file" => {
            let prefix = config.get("prefix").map(|s| s.as_str()).unwrap_or("/");
            let store: object_store::local::LocalFileSystem =
                object_store::local::LocalFileSystem::new_with_prefix(prefix).map_err(|e| {
                    PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                        "failed to create local file store: {}",
                        e
                    ))
                })?;
            Ok(Arc::new(MonitoredObjectStore::new(
                Arc::new(store),
                "local",
            )))
        }
        other => Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
            "unknown store type '{}', expected 's3' or 'local'",
            other
        ))),
    }
}

/// Create an S3 ObjectStore from config dict and environment variables.
/// Env vars (AWS_ACCESS_KEY_ID, …) take priority over config keys.
/// Config keys use the Hadoop fs.s3a.* naming convention.
fn create_s3_store(config: &HashMap<String, String>) -> PyResult<Arc<dyn ObjectStore>> {
    // Env vars first, config keys second (matches object_store.rs).
    let key = std::env::var("AWS_ACCESS_KEY_ID")
        .ok()
        .or_else(|| config.get("fs.s3a.access.key").cloned());
    let secret = std::env::var("AWS_SECRET_ACCESS_KEY")
        .ok()
        .or_else(|| config.get("fs.s3a.secret.key").cloned());
    let region = std::env::var("AWS_REGION").ok().or_else(|| {
        std::env::var("AWS_DEFAULT_REGION")
            .ok()
            .or_else(|| config.get("fs.s3a.endpoint.region").cloned())
    });
    let endpoint = std::env::var("AWS_ENDPOINT")
        .ok()
        .or_else(|| config.get("fs.s3a.endpoint").cloned());
    let bucket = config
        .get("fs.s3a.bucket")
        .cloned()
        .or_else(|| std::env::var("LAKESOUL_S3_BUCKET").ok())
        .ok_or_else(|| {
            PyErr::new::<pyo3::exceptions::PyValueError, _>(
                "missing 'fs.s3a.bucket' in store_config",
            )
        })?;
    let virtual_hosted = config
        .get("fs.s3a.path.style.access")
        .map(|s| s != "true")
        .unwrap_or(true);

    let mut builder = AmazonS3Builder::new()
        .with_region(region.unwrap_or_else(|| "us-east-1".to_owned()))
        .with_bucket_name(bucket)
        .with_allow_http(true)
        .with_virtual_hosted_style_request(virtual_hosted);

    if let Some(k) = key {
        builder = builder.with_access_key_id(k);
    }
    if let Some(s) = secret {
        builder = builder.with_secret_access_key(s);
    }
    if let Some(ep) = endpoint {
        builder = builder.with_endpoint(ep);
    }

    let store = builder.build().map_err(|e| {
        PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
            "failed to create S3 object store: {}",
            e,
        ))
    })?;

    Ok(Arc::new(store))
}

/// Register the vector submodule.
/// Durable vector-index delete of arrow-row-encoded keys.
///
/// Deletes are tombstone commits: no segment file is rewritten and the
/// deleted keys disappear from the next search.  The rows must be deleted
/// from the table data as well, otherwise a later rebuild re-indexes them.
///
/// Args:
///     store_config: object-store credentials (as for the build binding)
///     file_paths: data files of the shard
///     vector_column: indexed vector column (selects the index prefix)
///     keys_b64: base64-encoded arrow-row primary-key bytes
///
/// Returns:
///     Number of keys published (all of them), raises on failure
#[pyfunction]
fn delete_vector_index_keys_base64(
    store_config: HashMap<String, String>,
    file_paths: Vec<String>,
    vector_column: String,
    keys_b64: Vec<String>,
) -> PyResult<usize> {
    if keys_b64.is_empty() {
        return Ok(0);
    }
    let keys: Vec<IndexKey> = keys_b64
        .iter()
        .map(|key| {
            BASE64.decode(key).map(IndexKey::new).map_err(|error| {
                PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
                    "invalid base64 index key: {error}"
                ))
            })
        })
        .collect::<PyResult<_>>()?;
    let store = create_object_store(&store_config)?;
    let index_prefix = shard_index_prefix(&file_paths, IndexKind::Vector, &vector_column);
    let runtime = Runtime::new().map_err(|error| {
        PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
            "failed to create tokio runtime: {error}"
        ))
    })?;
    let count = keys.len();
    runtime.block_on(async move {
        let client = lakesoul_metadata::MetaDataClient::from_env()
            .await
            .map_err(|error| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                    "vector index delete requires metadata access: {error}"
                ))
            })?;
        let catalog = client.vector_index_catalog();
        lakesoul_vector::vector_commit::delete_vector_keys(&store, &catalog, &index_prefix, &keys)
            .await
            .map_err(|error| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                    "vector index delete failed: {error}"
                ))
            })?;
        Ok::<usize, PyErr>(count)
    })
}

/// Encode primary-key rows as base64 arrow-row index keys.
///
/// The batch must contain every primary-key column; its Arrow schema must
/// match the table's schema for the encoded bytes to match the index keys.
#[pyfunction]
fn encode_index_keys_base64(
    schema: PyArrowType<Schema>,
    pk_columns: Vec<String>,
    batch: PyArrowType<RecordBatch>,
) -> PyResult<Vec<String>> {
    let layout = KeyLayout::from_schema(&schema.0, &pk_columns)
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
    let codec = KeyCodec::new(layout)
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
    let keys = codec
        .encode_batch(&batch.0)
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
    Ok(keys
        .iter()
        .map(|key| BASE64.encode(key.as_bytes()))
        .collect())
}

/// Drop a vector index for an existing table.
///
/// This is the Python binding of the Rust `drop_vector_index` implementation.
/// It removes the `vector_index_columns` declaration (unless
/// `keep_declaration=True`), deletes the index control-plane rows, optionally
/// deletes the `_vector_index/...` objects, and invalidates the process-local
/// caches.
///
/// Args:
///     store_config: object-store configuration (same as
///         `build_shard_vector_index`; `type` + `fs.s3a.*` keys).
///     table_name: LakeSoul table name.
///     namespace: LakeSoul namespace.
///     columns: columns to drop; `None` means all declared vector columns.
///     partition_desc: drop one partition's index (keeps the declaration).
///     keep_declaration: keep the `vector_index_columns` entry.
///     purge_files: delete `_vector_index/...` objects.
///     dry_run: only report what would be deleted.
///     if_exists: do not fail when the index is absent.
///
/// Returns:
///     Dict with `table_name`, `namespace`, `columns`, `partitions`,
///     `shards_dropped`, `objects_deleted`, `bytes_deleted`,
///     `declaration_removed`, `dry_run`.
#[cfg(feature = "ci-unify")]
#[pyfunction]
#[pyo3(signature = (
    store_config,
    table_name,
    namespace,
    columns = None,
    partition_desc = None,
    keep_declaration = false,
    purge_files = true,
    dry_run = false,
    if_exists = true,
    grace_seconds = 0.0,
    wait_for_cleanup = true,
))]
#[allow(clippy::too_many_arguments)]
fn drop_vector_index(
    py: Python<'_>,
    store_config: HashMap<String, String>,
    table_name: String,
    namespace: String,
    columns: Option<Vec<String>>,
    partition_desc: Option<String>,
    keep_declaration: bool,
    purge_files: bool,
    dry_run: bool,
    if_exists: bool,
    grace_seconds: f64,
    wait_for_cleanup: bool,
) -> PyResult<Py<PyAny>> {
    use pyo3::types::PyDict;

    if !grace_seconds.is_finite() || grace_seconds < 0.0 {
        return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
            "grace_seconds must be a finite non-negative number",
        ));
    }

    let store = create_object_store(&store_config)?;
    let runtime = Runtime::new().map_err(|error| {
        PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
            "failed to create tokio runtime: {error}"
        ))
    })?;
    let report = runtime.block_on(async {
        let client = MetaDataClient::from_env().await.map_err(|error| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                "vector index drop requires metadata access: {error}"
            ))
        })?;
        let options = DropVectorIndexOptions {
            columns,
            partition_desc,
            keep_declaration,
            purge_files,
            dry_run,
            if_exists,
            grace: std::time::Duration::from_secs_f64(grace_seconds),
            wait_for_cleanup,
        };
        drop_vector_index_with_store(&client, store, &table_name, &namespace, options)
            .await
            .map_err(|error| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                    "vector index drop failed: {error}"
                ))
            })
    })?;
    let dict = PyDict::new(py);
    fill_drop_report(py, &dict, &report)?;
    Ok(dict.into_any().unbind())
}

#[cfg(feature = "ci-unify")]
#[pyfunction]
#[pyo3(signature = (table_name, namespace, configs))]
fn declare_vector_index(table_name: String, namespace: String, configs: String) -> PyResult<()> {
    let configs: Vec<VectorIndexTableConfig> = serde_json::from_str(&configs).map_err(|error| {
        PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
            "invalid vector index config JSON: {error}"
        ))
    })?;
    let runtime = Runtime::new().map_err(|error| {
        PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
            "failed to create tokio runtime: {error}"
        ))
    })?;
    runtime.block_on(async {
        let client = MetaDataClient::from_env().await.map_err(|error| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                "vector index declaration requires metadata access: {error}"
            ))
        })?;
        declare_vector_index_impl(&client, &table_name, &namespace, configs)
            .await
            .map_err(|error| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                    "vector index declaration failed: {error}"
                ))
            })
    })
}

#[cfg(feature = "ci-unify")]
#[pyfunction]
#[pyo3(signature = (store_config, table_name, namespace))]
fn gc_dropped_vector_index_objects(
    py: Python<'_>,
    store_config: HashMap<String, String>,
    table_name: String,
    namespace: String,
) -> PyResult<Py<PyAny>> {
    use pyo3::types::PyDict;

    let runtime = Runtime::new().map_err(|error| {
        PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
            "failed to create tokio runtime: {error}"
        ))
    })?;
    let report = runtime.block_on(async {
        let client = MetaDataClient::from_env().await.map_err(|error| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                "vector index GC requires metadata access: {error}"
            ))
        })?;
        let report = gc_dropped_objects_impl(&client, &table_name, &namespace, &store_config)
            .await
            .map_err(|error| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                    "vector index GC failed: {error}"
                ))
            })?;
        Ok::<_, PyErr>((report, client))
    })?;
    let dict = PyDict::new(py);
    fill_drop_gc_report(py, &dict, &report.0)?;
    Ok(dict.into_any().unbind())
}

/// Reclaim superseded generations of one vector-index shard.
///
/// A rebuild publishes a complete new generation and leaves the previous one
/// in the object store (plus the generations left behind by earlier automatic
/// rebuilds). This call drops the generations that are no longer referenced by
/// the current commit, deletes the objects they owned, and keeps at least
/// *keep_generations* generations plus current pins/leases. *grace_seconds*
/// protects readers that resolved an older commit but have not pinned it yet.
///
/// Args:
///     store_config: object-store configuration (same as
///         `build_shard_vector_index`; `type` + `fs.s3a.*` keys).
///     file_paths: active data files of one (partition, bucket) shard; the
///         index prefix is derived from them.
///     vector_column: name of the vector column.
///     grace_seconds: protection period for readers (default 0; a maintenance
///         job should pass at least a few minutes).
///     keep_generations: number of recent generations to retain (default 1).
///
/// Returns:
///     Dict with `index_prefix`, `commits_deleted`, `objects_deleted`,
///     `bytes_deleted` and `orphan_shards_deleted`.
#[cfg(feature = "ci-unify")]
#[pyfunction]
#[pyo3(signature = (
    store_config,
    file_paths,
    vector_column,
    grace_seconds = 0.0,
    keep_generations = 1,
))]
fn gc_shard_vector_index(
    py: Python<'_>,
    store_config: HashMap<String, String>,
    file_paths: Vec<String>,
    vector_column: String,
    grace_seconds: f64,
    keep_generations: usize,
) -> PyResult<Py<PyAny>> {
    if file_paths.is_empty() {
        return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
            "gc_shard_vector_index requires at least one active data file",
        ));
    }
    if !grace_seconds.is_finite() || grace_seconds < 0.0 {
        return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
            "grace_seconds must be a finite non-negative number",
        ));
    }
    let _ = (&py, &store_config, &vector_column, keep_generations);
    Err(PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(
        "direct vector index GC is disabled; `lakesoul index_maintenance` reclaims retired vector objects automatically through the provisioned GC registry",
    ))
}

#[cfg(feature = "ci-unify")]
fn fill_drop_gc_report(
    py: Python<'_>,
    dict: &Bound<pyo3::types::PyDict>,
    report: &DropGcReport,
) -> PyResult<()> {
    dict.set_item("table_name", &report.table_name)?;
    dict.set_item("namespace", &report.namespace)?;
    dict.set_item("tombstones", report.tombstones)?;
    dict.set_item("objects_deleted", report.objects_deleted)?;
    dict.set_item("bytes_deleted", report.bytes_deleted)?;
    let _ = py;
    Ok(())
}

#[cfg(feature = "ci-unify")]
fn fill_drop_report(
    py: Python<'_>,
    dict: &Bound<pyo3::types::PyDict>,
    report: &DropVectorIndexReport,
) -> PyResult<()> {
    use pyo3::types::PyList;
    dict.set_item("table_name", &report.table_name)?;
    dict.set_item("namespace", &report.namespace)?;
    dict.set_item("columns", PyList::new(py, &report.columns)?)?;
    dict.set_item("partitions", PyList::new(py, &report.partitions)?)?;
    dict.set_item("shards_dropped", report.shards_dropped)?;
    dict.set_item("objects_deleted", report.objects_deleted)?;
    dict.set_item("bytes_deleted", report.bytes_deleted)?;
    dict.set_item("declaration_removed", report.declaration_removed)?;
    dict.set_item("dry_run", report.dry_run)?;
    dict.set_item("epoch", report.epoch)?;
    dict.set_item("drop_id", report.drop_id.as_deref())?;
    dict.set_item("cleanup", &report.cleanup)?;
    Ok(())
}

/// Publish whether a declared vector index is usable for query planning.
///
/// The table property ``vector_index_available`` gates the planner's
/// vector-search pushdown: while it is false, ``ORDER BY <distance> LIMIT k``
/// is planned as a plain scan + sort.  Table creation with a deferred index and
/// the explicit Python build paths (``build_partition_index`` /
/// ``build_table_index`` / incremental post-write builds) publish the index
/// commits directly, so they must publish this flag too; otherwise a freshly
/// built index is never used.
///
/// Args:
///     table_name: LakeSoul table name.
///     available: value to publish (``True`` after a successful build).
///     namespace: LakeSoul namespace (defaults to ``"default"``).
#[cfg(feature = "ci-unify")]
#[pyfunction]
#[pyo3(signature = (table_name, available = true, namespace = None))]
fn mark_vector_index_available(
    table_name: String,
    available: bool,
    namespace: Option<String>,
) -> PyResult<()> {
    let namespace = namespace.unwrap_or_else(|| "default".to_string());
    let runtime = Runtime::new().map_err(|error| {
        PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
            "failed to create tokio runtime: {error}"
        ))
    })?;
    runtime.block_on(async move {
        let client = MetaDataClient::from_env().await.map_err(|error| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                "vector index availability update requires metadata access: {error}"
            ))
        })?;
        mark_vector_index_available_impl(&client, &table_name, &namespace, available)
            .await
            .map_err(|error| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                    "failed to mark vector index availability for '{namespace}.{table_name}': {error}"
                ))
            })
    })
}

/// Estimate the serialized byte size of a vector index before building it.
///
/// Args:
///     shard_vector_counts: number of vectors in each (partition, hash bucket) shard.
///     dim: vector dimension.
///     total_bits: RaBitQ code width (1, 3 or 7).
///     nlist: IVF cluster count.
///     key_bytes: arrow-row encoded primary-key width; see
///         ``estimate_vector_key_bytes()``.
///     delta_ratio: extra fraction reserved for uncompacted delta segments
///         (default 0.1).
///
/// Returns:
///     dict with ``total_bytes``, ``per_shard`` (list[int]),
///     ``per_vector_bytes`` and the ``delta_ratio`` used.
#[pyfunction]
#[pyo3(signature = (shard_vector_counts, dim, total_bits, nlist, key_bytes, delta_ratio = 0.1))]
fn estimate_vector_index_bytes(
    py: Python<'_>,
    shard_vector_counts: Vec<u64>,
    dim: usize,
    total_bits: u8,
    nlist: usize,
    key_bytes: usize,
    delta_ratio: f64,
) -> PyResult<Py<PyAny>> {
    use pyo3::types::{PyDict, PyList};

    let per_shard: Vec<u64> = shard_vector_counts
        .iter()
        .map(|vectors| {
            lakesoul_vector::estimate::shard_index_bytes(
                *vectors, dim, total_bits, nlist, key_bytes,
            )
        })
        .collect();
    let total = lakesoul_vector::estimate::index_bytes(&per_shard, delta_ratio);
    let dict = PyDict::new(py);
    dict.set_item("total_bytes", total)?;
    dict.set_item("per_shard", PyList::new(py, &per_shard)?)?;
    dict.set_item(
        "per_vector_bytes",
        lakesoul_vector::estimate::per_vector_bytes(dim, total_bits, key_bytes),
    )?;
    dict.set_item("delta_ratio", delta_ratio)?;
    Ok(dict.into())
}

/// Arrow-row encoded width of the primary key, used by the size estimator.
///
/// Returns ``None`` when the key has variable-width columns (strings/binary),
/// in which case a size heuristic should be used instead.
#[pyfunction]
fn estimate_vector_key_bytes(
    schema: PyArrowType<Schema>,
    pk_columns: Vec<String>,
) -> PyResult<Option<usize>> {
    let layout = KeyLayout::from_schema(&schema.0, &pk_columns)
        .map_err(|error| PyErr::new::<pyo3::exceptions::PyValueError, _>(error.to_string()))?;
    Ok(layout.fixed_row_width())
}

/// Snapshot of the process-local object-store accounting counters.
///
/// Counters only advance while ``LAKESOUL_VECTOR_IO_ACCOUNT`` is set; the
/// snapshot is still returned (mostly zeros) when accounting is off, so a
/// caller can always take a delta around one publication.  ``put_bytes`` is
/// the strict writer-side index publication cost used for write-amplification
/// measurements.
#[pyfunction]
fn vector_io_counters(py: Python<'_>) -> PyResult<Py<PyAny>> {
    use pyo3::types::PyDict;

    let snapshot: VectorIoSnapshot = vector_io_snapshot();
    let d = PyDict::new(py);
    d.set_item("gets", snapshot.gets)?;
    d.set_item("heads", snapshot.heads)?;
    d.set_item("ranges", snapshot.ranges)?;
    d.set_item("lists", snapshot.lists)?;
    d.set_item("puts", snapshot.puts)?;
    d.set_item("deletes", snapshot.deletes)?;
    d.set_item("get_bytes", snapshot.get_bytes)?;
    d.set_item("put_bytes", snapshot.put_bytes)?;
    d.set_item("segment_gets", snapshot.segment_gets)?;
    d.set_item("segment_bytes", snapshot.segment_bytes)?;
    d.set_item("data_gets", snapshot.data_gets)?;
    d.set_item("data_bytes", snapshot.data_bytes)?;
    d.set_item("other_gets", snapshot.other_gets)?;
    d.set_item("other_bytes", snapshot.other_bytes)?;
    d.set_item("accounting_enabled", vector_io_accounting_enabled())?;
    Ok(d.into_any().unbind())
}

/// Reset the process-local object-store accounting counters.
#[pyfunction]
fn vector_io_counters_reset() {
    lakesoul_io::object_store_metrics::vector_io_reset();
}

/// Snapshot of the process-local vector caches.
///
/// Returns a dict with L1 (decoded cluster) and L2 (segment byte) counters:
/// hits, misses, fills, resident bytes and capacity.
#[pyfunction]
fn vector_cache_stats(py: Python<'_>) -> PyResult<Py<PyAny>> {
    use pyo3::types::PyDict;

    let (l1_hits, l1_misses, l1_loads, l1_resident, l1_capacity) =
        lakesoul_vector::cluster_cache_stats();
    let l2 = lakesoul_vector::rabitq::segment::segment_cache_stats();
    let d = PyDict::new(py);
    d.set_item("l1_hits", l1_hits)?;
    d.set_item("l1_misses", l1_misses)?;
    d.set_item("l1_loads", l1_loads)?;
    d.set_item("l1_resident_bytes", l1_resident)?;
    d.set_item("l1_capacity_bytes", l1_capacity)?;
    d.set_item("l2_hits", l2.hits)?;
    d.set_item("l2_misses", l2.misses)?;
    d.set_item("l2_fills", l2.fills)?;
    d.set_item("l2_hit_bytes", l2.hit_bytes)?;
    d.set_item("l2_fill_bytes", l2.fill_bytes)?;
    d.set_item("l2_used_bytes", l2.used_bytes)?;
    Ok(d.into_any().unbind())
}

pub fn init(_py: Python, m: &Bound<PyModule>) -> PyResult<()> {
    let submodule = PyModule::new(m.py(), "vector")?;
    submodule.add_function(wrap_pyfunction!(build_shard_vector_index, &submodule)?)?;
    submodule.add_function(wrap_pyfunction!(rebuild_shard_vector_index, &submodule)?)?;
    #[cfg(feature = "ci-unify")]
    submodule.add_function(wrap_pyfunction!(rebuild_table_vector_index, &submodule)?)?;
    submodule.add_function(wrap_pyfunction!(parse_vector_index_configs, &submodule)?)?;
    submodule.add_function(wrap_pyfunction!(estimate_vector_index_bytes, &submodule)?)?;
    submodule.add_function(wrap_pyfunction!(estimate_vector_key_bytes, &submodule)?)?;
    submodule.add_function(wrap_pyfunction!(
        delete_vector_index_keys_base64,
        &submodule
    )?)?;
    submodule.add_function(wrap_pyfunction!(encode_index_keys_base64, &submodule)?)?;
    #[cfg(feature = "ci-unify")]
    submodule.add_function(wrap_pyfunction!(drop_vector_index, &submodule)?)?;
    submodule.add_function(wrap_pyfunction!(vector_cache_stats, &submodule)?)?;
    submodule.add_function(wrap_pyfunction!(vector_io_counters, &submodule)?)?;
    submodule.add_function(wrap_pyfunction!(vector_io_counters_reset, &submodule)?)?;
    #[cfg(feature = "ci-unify")]
    submodule.add_function(wrap_pyfunction!(declare_vector_index, &submodule)?)?;
    #[cfg(feature = "ci-unify")]
    submodule.add_function(wrap_pyfunction!(
        gc_dropped_vector_index_objects,
        &submodule
    )?)?;
    #[cfg(feature = "ci-unify")]
    submodule.add_function(wrap_pyfunction!(gc_shard_vector_index, &submodule)?)?;
    #[cfg(feature = "ci-unify")]
    submodule.add_function(wrap_pyfunction!(mark_vector_index_available, &submodule)?)?;
    m.add_submodule(&submodule)?;
    let full_name = format!("{}.vector", m.name()?);
    crate::install_module(&full_name, &submodule)?;
    Ok(())
}
