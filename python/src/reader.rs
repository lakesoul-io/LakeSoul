// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2025 LakeSoul contributors
// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_pyarrow::PyArrowType;
use arrow_schema::{ArrowError, Schema, SchemaRef};
use datafusion_common::DataFusionError;
use datafusion_execution::SendableRecordBatchStream;
use futures::{StreamExt, stream::SelectAll};
use lakesoul_common::IndexKind;
use lakesoul_common::misc::SecretMap;
use lakesoul_io::{
    config::{LakeSoulIOConfigBuilder, OPTION_KEY_TEXT_SEARCH_GLOBAL_STATS},
    index::IndexLease,
    index::commit::ResolvedIndex,
    object_store_metrics::MonitoredObjectStore,
    reader::{LakeSoulReader, SyncSendableMutableLakeSoulReader},
};
use lakesoul_metadata::index_catalog::{IndexCatalog, VectorCatalog};
use lakesoul_text::{CorpusStats, TextIndexConfig, TextSplitEntry, is_plain_query, query_terms};
use lakesoul_vector::SegmentEntry;
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use pyo3::{exceptions::PyRuntimeError, prelude::*};

use crate::Result;
use crate::install_module;

pub(crate) fn init(py: Python, parent: &Bound<PyModule>) -> PyResult<()> {
    let m = PyModule::new(py, "_reader")?;
    parent.add_submodule(&m)?;
    install_module("lakesoul._lib._reader", &m)?;
    m.add_function(wrap_pyfunction!(_sync_reader, &m)?)?;
    m.add_function(wrap_pyfunction!(_one_reader, &m)?)?;
    m.add_function(wrap_pyfunction!(_text_global_stats, &m)?)?;
    Ok(())
}

/// Process-wide index catalogs (PostgreSQL); `None` when the metadata
/// database is not reachable, in which case index search falls back to the
/// reader's normal "no index" behavior.
#[derive(Clone)]
struct IndexCatalogs {
    vector: VectorCatalog,
    text: IndexCatalog<TextSplitEntry>,
}

static CATALOG: tokio::sync::OnceCell<Option<IndexCatalogs>> = tokio::sync::OnceCell::const_new();

async fn index_catalogs() -> Option<IndexCatalogs> {
    CATALOG
        .get_or_init(|| async {
            match lakesoul_metadata::MetaDataClient::from_env().await {
                Ok(client) => Some(IndexCatalogs {
                    vector: client.vector_index_catalog(),
                    text: client.index_catalog(IndexKind::Text),
                }),
                Err(error) => {
                    log::warn!("index catalog unavailable: {error}");
                    None
                }
            }
        })
        .await
        .clone()
}

/// Resolve the index commits of the shards behind `file_urls` and hold
/// reader leases for them, so the native reader can search without any
/// catalog access of its own.
async fn resolve_vector_shards(
    file_urls: &[String],
    vector_columns: &[String],
    options: &Option<Vec<(String, String)>>,
) -> Result<(Vec<ResolvedIndex>, Vec<Arc<IndexLease>>)> {
    if vector_columns.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let Some(catalogs) = index_catalogs().await else {
        return Ok((Vec::new(), Vec::new()));
    };
    let identity = options
        .as_ref()
        .and_then(|options| {
            options.iter().find(|(key, _)| {
                key == lakesoul_io::vector::search::OPTION_KEY_VECTOR_SHARD_IDENTITY
            })
        })
        .and_then(|(_, value)| {
            serde_json::from_str::<lakesoul_io::vector::search::VectorShardIdentity>(value).ok()
        });
    crate::index::resolve_pinned_vector_shards(
        &catalogs.vector,
        file_urls,
        vector_columns,
        identity.as_ref(),
        |view| {
            let mut segments: Vec<SegmentEntry> = view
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
            // ResolvedIndex has no commit-level coverage field. For modern
            // commits, carry that list once on a transient descriptor for the
            // native reader's uncovered-file fallback. Legacy commits retain
            // their per-segment coverage.
            if let Some(coverage) = view.covered_files.as_deref()
                && !coverage.is_empty()
                && let Some(segment) = segments.first_mut()
            {
                segment.data_files = coverage.iter().map(|file| file.path.clone()).collect();
            }
            serde_json::to_value(&segments).ok()
        },
    )
    .await
}

/// Resolve and lease the text index commits of the shards behind `file_urls`.
async fn resolve_text_shards(
    file_urls: &[String],
    options: &Option<Vec<(String, String)>>,
) -> (Vec<ResolvedIndex>, Vec<Arc<IndexLease>>) {
    let Some(catalogs) = index_catalogs().await else {
        return (Vec::new(), Vec::new());
    };
    crate::index::resolve_index_shards(
        IndexKind::Text,
        &catalogs.text,
        file_urls,
        options,
        |view| serde_json::to_value(&view.segments).ok(),
    )
    .await
}

/// Resolve both kinds for a reader with actual vector requests.
async fn resolve_all_shards(
    file_urls: &[String],
    options: &Option<Vec<(String, String)>>,
    vector_columns: &[String],
) -> Result<(Vec<ResolvedIndex>, Vec<Arc<IndexLease>>)> {
    let (mut shards, mut leases) =
        resolve_vector_shards(file_urls, vector_columns, options).await?;
    let (text_shards, text_leases) = resolve_text_shards(file_urls, options).await;
    shards.extend(text_shards);
    leases.extend(text_leases);
    Ok((shards, leases))
}

fn resolve_reader_shards(
    file_urls: &[String],
    options: &Option<Vec<(String, String)>>,
    vector_columns: &[String],
) -> Result<(Vec<ResolvedIndex>, Vec<Arc<IndexLease>>)> {
    // Process-wide catalogs own bb8 pools and connection drivers. Both kinds
    // must initialize and use those drivers on the process-wide runtime,
    // including text scans whose per-call runtime ends with an empty result.
    lakesoul_io::session::GLOBAL_RUNTIME.block_on(resolve_all_shards(
        file_urls,
        options,
        vector_columns,
    ))
}

/// One hash bucket of a native reader scan: its files, partition values, and
/// the resolved index shards/leases the bucket's readers use.
struct ResolvedBucket {
    files: Vec<String>,
    primary_keys: Vec<String>,
    partition_info: Vec<(String, String)>,
    shards: Vec<ResolvedIndex>,
    leases: Vec<Arc<IndexLease>>,
}

/// Object store used to collect cross-bucket text statistics.
///
/// Mirrors the SQL executor's `store_for_files`: index shards live beside the
/// table's data files, so the first data file selects S3 versus local storage.
fn text_stats_store(
    first_file: &str,
    object_store_options: &[(String, String)],
) -> Result<Arc<dyn ObjectStore>> {
    if first_file.starts_with("s3://") || first_file.starts_with("s3a://") {
        let options: HashMap<String, String> = object_store_options.iter().cloned().collect();
        let store =
            lakesoul_io::object_store::create_s3_store_from_options(&options).map_err(|error| {
                rootcause::report!("failed to create object store for text statistics: {error}")
            })?;
        Ok(Arc::new(MonitoredObjectStore::new(Arc::new(store), "s3")))
    } else {
        Ok(Arc::new(MonitoredObjectStore::new(
            Arc::new(LocalFileSystem::new()),
            "local",
        )))
    }
}

/// Cross-bucket BM25 statistics for an ordered native text scan.
///
/// SQL scores every bucket of one query against the merged statistics of all
/// its shards (the single query contract: global BM25 top-k).  Native readers
/// are created per bucket, so without this option each bucket would score
/// against its own corpus and the Python/Daft ordered scan would order rows
/// differently from SQL as soon as a table has more than one bucket.
///
/// Returns `None` when the query does not need cross-bucket statistics, when
/// the caller already supplied them, or when a bucket cannot supply one
/// analyzer-compatible text shard (the existing per-bucket behavior then
/// applies).  A single bucket is left untouched: its shard-local statistics
/// already equal the query-wide statistics, and SQL keeps that path free of
/// any extra statistics pass.  Statistics read errors propagate instead of
/// silently scoring with local statistics.
fn ordered_text_global_stats(
    buckets: &[ResolvedBucket],
    options: &Option<Vec<(String, String)>>,
    object_store_options: &[(String, String)],
) -> Result<Option<String>> {
    use crate::index::option_value;

    if option_value(options, OPTION_KEY_TEXT_SEARCH_GLOBAL_STATS).is_some() {
        return Ok(None);
    }
    let Some(query) = option_value(options, "text_search_query") else {
        return Ok(None);
    };
    let ordered = option_value(options, "text_search_order_by")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        || option_value(options, "text_search_scores")
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    if !ordered || !is_plain_query(query) || buckets.len() <= 1 {
        return Ok(None);
    }
    let Some(column) = option_value(options, "text_search_column") else {
        return Ok(None);
    };
    let expected_tokenizer = option_value(options, "text_search_expected_tokenizer");
    let expected_positions = option_value(options, "text_search_expected_positions");
    let expected_stored = option_value(options, "text_search_expected_stored");

    let mut config: Option<TextIndexConfig> = None;
    for bucket in buckets {
        if bucket.files.is_empty() || bucket.shards.len() != 1 {
            return Ok(None);
        }
        let shard = &bucket.shards[0];
        if !shard.is_kind(IndexKind::Text) {
            return Ok(None);
        }
        let Ok(bucket_config) = serde_json::from_slice::<TextIndexConfig>(&shard.header) else {
            return Ok(None);
        };
        if bucket_config.column_name != column
            || expected_tokenizer.is_some_and(|value| value != bucket_config.tokenizer)
            || expected_positions.is_some_and(|value| {
                value.parse::<bool>().ok() != Some(bucket_config.with_positions)
            })
            || expected_stored
                .is_some_and(|value| value.parse::<bool>().ok() != Some(bucket_config.stored))
        {
            return Ok(None);
        }
        match &config {
            Some(first) if *first != bucket_config => return Ok(None),
            Some(_) => {}
            None => config = Some(bucket_config),
        }
    }
    let Some(config) = config else {
        return Ok(None);
    };
    let Ok(terms) = query_terms(&config, query) else {
        return Ok(None);
    };
    if terms.is_empty() {
        return Ok(None);
    }
    let Some(first_file) = buckets.iter().flat_map(|bucket| bucket.files.iter()).next() else {
        return Ok(None);
    };
    let store = text_stats_store(first_file, object_store_options)?;
    let mut store_options: HashMap<String, String> = object_store_options.iter().cloned().collect();
    store_options
        .entry("fs.s3a.path.style.access".to_string())
        .or_insert_with(|| "true".to_string());
    let identity = lakesoul_io::index::cache::store_identity(
        &store,
        Some(&SecretMap::from_map(store_options)),
    );
    let stats = lakesoul_io::session::GLOBAL_RUNTIME.block_on(async {
        let lookups = buckets.iter().map(|bucket| {
            lakesoul_io::text::search::shard_live_stats_with_identity(
                &identity,
                &store,
                &bucket.shards[0],
                &terms,
            )
        });
        let mut stats = CorpusStats::default();
        for shard in futures::future::join_all(lookups).await {
            stats.merge(shard?);
        }
        Ok::<_, rootcause::Report>(stats)
    })?;
    if stats.num_docs == 0 {
        return Ok(None);
    }
    serde_json::to_string(&stats).map(Some).map_err(|error| {
        rootcause::report!("failed to encode cross-bucket text statistics: {error}")
    })
}

/// Compute cross-bucket BM25 statistics for a set of scan buckets.
///
/// Daft runs one native reader per bucket; scoring each bucket with local
/// statistics would order and score rows differently from SQL.  The Daft data
/// source computes the query-wide statistics once with this helper and passes
/// them to every task through `text_search_global_stats`, so each task keeps
/// the shared global BM25 contract without materializing rows through Python.
#[pyfunction]
#[pyo3(signature = (file_urls,primary_keys,partition_info,oss_conf,options=None))]
fn _text_global_stats(
    file_urls: Vec<Vec<String>>,
    primary_keys: Vec<Vec<String>>,
    partition_info: Vec<Vec<(String, String)>>,
    oss_conf: Vec<(String, String)>,
    options: Option<Vec<(String, String)>>,
) -> PyResult<Option<String>> {
    if file_urls.len() != primary_keys.len() || file_urls.len() != partition_info.len() {
        return Err(PyRuntimeError::new_err(format!(
            "file_urls, primary_keys and partition_info must have the same length, got {}, {} and {}",
            file_urls.len(),
            primary_keys.len(),
            partition_info.len()
        )));
    }
    let _cleanup_context = lakesoul_io::session::GLOBAL_RUNTIME.enter();
    let buckets = file_urls
        .into_iter()
        .zip(primary_keys)
        .zip(partition_info)
        .map(|((files, pks), part_info)| {
            let (shards, leases) =
                resolve_reader_shards(&files, &options, &[]).map_err(|error| {
                    PyRuntimeError::new_err(format!("text statistics lease failed: {error}"))
                })?;
            Ok(ResolvedBucket {
                files,
                primary_keys: pks,
                partition_info: part_info,
                shards,
                leases,
            })
        })
        .collect::<PyResult<Vec<_>>>()?;
    let stats = ordered_text_global_stats(&buckets, &options, &oss_conf)
        .map_err(|error| PyRuntimeError::new_err(format!("text statistics failed: {error}")))?;
    drop(buckets);
    Ok(stats)
}

#[pyfunction]
#[pyo3(signature = (batch_size,thread_num,schema,file_urls,primary_keys,partition_info,oss_conf,partition_schema=None,filter=None,options=None))]
fn _sync_reader(
    batch_size: usize,
    thread_num: usize,
    schema: PyArrowType<Schema>,
    file_urls: Vec<String>,
    primary_keys: Vec<String>,
    partition_info: Vec<(String, String)>,
    oss_conf: Vec<(String, String)>,
    partition_schema: Option<PyArrowType<Schema>>,
    filter: Option<Vec<u8>>,
    options: Option<Vec<(String, String)>>,
) -> PyResult<PyArrowType<Box<dyn RecordBatchReader + Send>>> {
    let schema = Arc::new(schema.0);
    let partition_schema = partition_schema.map(|s| Arc::new(s.0));
    let builder = build_io_config_builder(
        batch_size,
        thread_num,
        schema,
        partition_schema,
        file_urls.clone(),
        primary_keys,
        &partition_info,
        &oss_conf,
        filter,
        options.clone(),
    );

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(thread_num)
        .build()?;

    let vector_columns = crate::index::vector_search_columns(&options);
    // Keep the process-wide runtime entered while leases are resolved, the
    // reader starts, and error paths drop partially constructed readers.
    let _cleanup_context = lakesoul_io::session::GLOBAL_RUNTIME.enter();
    let (shards, leases) = resolve_reader_shards(&file_urls, &options, &vector_columns)
        .map_err(|error| PyRuntimeError::new_err(format!("vector snapshot pin failed: {error}")))?;

    let checked_vector = leases.iter().any(|lease| lease.is_checked());
    let config = builder
        .with_resolved_index_shards(shards)
        .with_index_leases(leases)
        .build();

    let reader = LakeSoulReader::new(config).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    let mut reader = if checked_vector {
        SyncSendableMutableLakeSoulReader::new_with_global_runtime(reader)
    } else {
        SyncSendableMutableLakeSoulReader::new(reader, runtime)
    };
    reader
        .start_blocked()
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    // The returned reader can outlive this call; drop it (and its index
    // leases) while GLOBAL_RUNTIME is entered, regardless of lease kind.
    let reader: Box<dyn RecordBatchReader + Send> = Box::new(GlobalRuntimeSyncReader {
        reader: Some(reader),
    });
    Ok(PyArrowType(reader))
}

#[pyfunction]
#[pyo3(signature = (batch_size,thread_num,schema,file_urls,primary_keys,partition_info,oss_conf,partition_schema=None,filter=None,options=None))]
fn _one_reader(
    batch_size: usize,
    thread_num: usize,
    schema: PyArrowType<Schema>,
    file_urls: Vec<Vec<String>>,
    primary_keys: Vec<Vec<String>>,
    partition_info: Vec<Vec<(String, String)>>,
    oss_conf: Vec<(String, String)>,
    partition_schema: Option<PyArrowType<Schema>>,
    filter: Option<Vec<u8>>,
    options: Option<Vec<(String, String)>>,
) -> PyResult<PyArrowType<Box<dyn RecordBatchReader + Send>>> {
    let schema = Arc::new(schema.0);
    log::debug!("schema: {:?}", schema);
    let partition_schema = partition_schema.map(|s| Arc::new(s.0));
    if file_urls.len() != primary_keys.len() || file_urls.len() != partition_info.len() {
        return Err(PyRuntimeError::new_err(format!(
            "file_urls, primary_keys and partition_info must have the same length, got {}, {} and {}",
            file_urls.len(),
            primary_keys.len(),
            partition_info.len()
        )));
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(thread_num)
        .build()?;

    let vector_columns = crate::index::vector_search_columns(&options);
    // Enter the process-wide runtime for the whole multi-reader construction:
    // if a later reader fails, earlier readers (which may hold text or vector
    // index leases) drop in this error path and must be able to release them.
    let _cleanup_context = lakesoul_io::session::GLOBAL_RUNTIME.enter();
    let buckets = file_urls
        .into_iter()
        .zip(primary_keys)
        .zip(partition_info)
        .map(|((files, pks), part_info)| {
            let (shards, leases) = resolve_reader_shards(&files, &options, &vector_columns)
                .map_err(|error| {
                    PyRuntimeError::new_err(format!("vector snapshot pin failed: {error}"))
                })?;
            Ok(ResolvedBucket {
                files,
                primary_keys: pks,
                partition_info: part_info,
                shards,
                leases,
            })
        })
        .collect::<PyResult<Vec<_>>>()?;
    // An ordered text scan over several buckets must score every bucket with
    // the same cross-bucket BM25 statistics, exactly like the SQL executor;
    // otherwise native/Python/Daft ordering drifts from SQL as soon as a
    // table has more than one hash bucket.
    let global_text_stats = ordered_text_global_stats(&buckets, &options, &oss_conf)
        .map_err(|error| PyRuntimeError::new_err(format!("text statistics failed: {error}")))?;
    let reader_options = match &global_text_stats {
        Some(raw) => {
            let mut opts = options.clone().unwrap_or_default();
            opts.retain(|(key, _)| key != OPTION_KEY_TEXT_SEARCH_GLOBAL_STATS);
            opts.push((OPTION_KEY_TEXT_SEARCH_GLOBAL_STATS.to_string(), raw.clone()));
            Some(opts)
        }
        None => options.clone(),
    };
    let mut readers = Vec::with_capacity(buckets.len());
    for bucket in buckets {
        let builder = build_io_config_builder(
            batch_size,
            thread_num,
            schema.clone(),
            partition_schema.clone(),
            bucket.files,
            bucket.primary_keys,
            &bucket.partition_info,
            &oss_conf,
            filter.clone(),
            reader_options.clone(),
        );
        let config = builder
            .with_resolved_index_shards(bucket.shards)
            .with_index_leases(bucket.leases)
            .build();
        readers
            .push(LakeSoulReader::new(config).map_err(|e| PyRuntimeError::new_err(e.to_string()))?);
    }

    let one = OneReader::try_new(schema, readers, runtime)
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

    Ok(PyArrowType(Box::new(one)))
}

#[allow(clippy::too_many_arguments)]
fn build_io_config_builder(
    batch_size: usize,
    thread_num: usize,
    schema: SchemaRef,
    partition_schema: Option<SchemaRef>,
    file_urls: Vec<String>,
    primary_keys: Vec<String>,
    partition_info: &[(String, String)],
    oss_conf: &[(String, String)],
    filter: Option<Vec<u8>>,
    options: Option<Vec<(String, String)>>,
) -> LakeSoulIOConfigBuilder {
    // Derive prefix from the first file's parent directory.
    // Preserve URL scheme + authority for S3 paths; std::path::Path
    // would strip the authority (e.g. s3://bucket → s3:/bucket).
    let prefix = file_urls
        .first()
        .map(|u| crate::index::derive_prefix_from_url(u))
        .unwrap_or_default();

    let mut builder = LakeSoulIOConfigBuilder::default()
        .with_batch_size(batch_size)
        .with_thread_num(thread_num)
        .with_files(file_urls)
        .with_primary_keys(primary_keys)
        .with_schema(Arc::clone(&schema))
        .with_prefix(prefix);

    for (k, v) in partition_info {
        builder = builder.with_default_column_value(k.clone(), v.clone());
    }

    if let Some(p_schema) = partition_schema {
        builder = builder.with_partition_schema(Arc::clone(&p_schema));
    }

    let mut has_path_style_config = false;

    for (k, v) in oss_conf {
        if k == "fs.s3a.path.style.access" {
            has_path_style_config = true;
        }
        builder = builder.with_object_store_option(k, v);
    }
    if !has_path_style_config {
        // if this config is not specified by user, we always set it to true
        builder = builder.with_object_store_option("fs.s3a.path.style.access", "true");
    }

    if let Some(buf) = filter {
        builder = builder.with_filter_buf(buf);
    }

    if let Some(opts) = options {
        for (k, v) in opts {
            builder = builder.with_option(k, v);
        }
    }

    builder
}

/// Wraps a synchronous native reader and drops it with the process-wide
/// runtime entered, so any index leases held by the reader can schedule their
/// PostgreSQL release even when Arrow/Python drops the reader outside Tokio.
struct GlobalRuntimeSyncReader {
    reader: Option<SyncSendableMutableLakeSoulReader>,
}

impl Iterator for GlobalRuntimeSyncReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.reader.as_mut()?.next()
    }
}

impl RecordBatchReader for GlobalRuntimeSyncReader {
    fn schema(&self) -> SchemaRef {
        self.reader
            .as_ref()
            .expect("live synchronous reader")
            .schema()
    }
}

impl Drop for GlobalRuntimeSyncReader {
    fn drop(&mut self) {
        let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
        drop(self.reader.take());
    }
}

struct OneReader {
    schema: SchemaRef,
    runtime: Arc<tokio::runtime::Runtime>,
    lease_runtime: Arc<tokio::runtime::Runtime>,
    leases: Vec<Arc<IndexLease>>,
    stream: SelectAll<SendableRecordBatchStream>,
}

impl OneReader {
    fn try_new(
        schema: SchemaRef,
        mut readers: Vec<LakeSoulReader>,
        runtime: tokio::runtime::Runtime,
    ) -> Result<Self> {
        // Starting readers and dropping them on a `start()` error can release
        // text or vector index leases; keep the process-wide runtime entered
        // for the whole function, including error returns.
        let _cleanup_context = lakesoul_io::session::GLOBAL_RUNTIME.enter();
        let checked_vector = readers.iter().any(|reader| {
            reader
                .io_config()
                .index_leases()
                .iter()
                .any(|lease| lease.is_checked())
        });
        let runtime = if checked_vector {
            Arc::clone(&lakesoul_io::session::GLOBAL_RUNTIME)
        } else {
            Arc::new(runtime)
        };
        let mut ss = vec![];
        let mut leases = Vec::new();
        for reader in readers.iter_mut() {
            leases.extend(reader.io_config().index_leases().iter().cloned());
            runtime.block_on(reader.start())?;
            if let Some(s) = reader.stream() {
                ss.push(s);
            }
        }
        let s = futures::stream::select_all(ss);
        Ok(Self {
            schema,
            runtime,
            lease_runtime: Arc::clone(&lakesoul_io::session::GLOBAL_RUNTIME),
            leases,
            stream: s,
        })
    }
}

impl Drop for OneReader {
    fn drop(&mut self) {
        // Drop the merged stream and all lease copies while the process-wide
        // runtime is entered: streams may own reader configs with leases, and
        // LeaseHandle::drop otherwise relies on TTL expiry outside Tokio.
        let _entered = self.lease_runtime.enter();
        drop(std::mem::replace(&mut self.stream, SelectAll::new()));
        self.leases.clear();
    }
}

impl Iterator for OneReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.runtime.block_on(self.stream.next()).map(|res| {
            res.map_err(|e| match e {
                DataFusionError::ArrowError(arrow_error, _) => *arrow_error,
                _ => ArrowError::ExternalError(Box::new(e)),
            })
        })
    }
}

impl RecordBatchReader for OneReader {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.schema.clone()
    }
}
