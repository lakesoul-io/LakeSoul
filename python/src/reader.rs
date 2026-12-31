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
use lakesoul_io::{
    config::{LakeSoulIOConfigBuilder, OPTION_KEY_TEXT_SEARCH_GLOBAL_STATS},
    index::commit::ResolvedIndex,
    index::{IndexLease, IndexLeaseProvider},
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

/// Physical top-level columns per active data file, keyed by file URL.
type FileExistColumns = HashMap<String, Vec<String>>;

/// Resolved text shards plus the lazy lease provider for their cache loader
/// (present only when at least one text shard was resolved).
type ResolvedTextShards = (Vec<ResolvedIndex>, Option<Arc<dyn IndexLeaseProvider>>);

/// Resolved shards for one reader/bucket: every resolved shard, the pinned
/// vector read leases, and the lazy text lease provider.
type ResolvedReaderShards = (
    Vec<ResolvedIndex>,
    Vec<Arc<IndexLease>>,
    Option<Arc<dyn IndexLeaseProvider>>,
);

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

/// Resolve the vector index commits behind `file_urls` and pin them with
/// checked reader leases, so the native reader can search without any
/// catalog access of its own.
///
/// Text commits are resolved by `resolve_text_shards` and leased lazily by
/// the text cache loader on an L1 miss instead of being pinned here.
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

/// Text columns selected by the reader options.  Mirrors
/// `crate::index::vector_search_columns` so the text resolver runs only when
/// a text query is actually requested.
fn text_search_columns(options: &Option<Vec<(String, String)>>) -> Vec<String> {
    let config = options
        .iter()
        .flatten()
        .filter(|(key, _)| key.starts_with("text_search_"))
        .fold(LakeSoulIOConfigBuilder::new(), |builder, (key, value)| {
            builder.with_option(key, value)
        })
        .build();
    lakesoul_io::index::options::requests_for_kind(&config, IndexKind::Text)
        .into_iter()
        .map(|request| request.column)
        .collect()
}

/// Whether a file may carry the requested text column.
///
/// A sparse write records that the column is absent from the physical file, so
/// that file contributes no text rows and needs no text-index coverage. Missing
/// or legacy `file_exist_cols` metadata is unknown, not empty, and remains
/// conservative so an uncovered file is still rejected.
fn file_may_contain_text_column(
    file: &str,
    column: &str,
    file_exist_cols: Option<&FileExistColumns>,
) -> bool {
    match file_exist_cols.and_then(|columns| columns.get(file)) {
        Some(columns) => columns.iter().any(|candidate| candidate == column),
        None => true,
    }
}

/// Whether every requested text search column has at least one file that may
/// contain it.
///
/// Text search candidate sets are intersected, so a bucket without any
/// text-bearing file for one requested column cannot contribute a row.  Such
/// a bucket may have no text shard at all (for example after a sparse write);
/// the native reader must be skipped rather than asked to search a shard that
/// the bucket cannot have.
fn text_columns_possible_in_files(
    files: &[String],
    columns: &[String],
    file_exist_cols: Option<&FileExistColumns>,
) -> bool {
    columns.iter().all(|column| {
        files
            .iter()
            .any(|file| file_may_contain_text_column(file, column, file_exist_cols))
    })
}

/// Validate that every active file/analyzer identity a Python or Daft text
/// scan will search is actually covered by its resolved text shards.
///
/// Unlike the SQL executor, the native reader has no prefix+tail hybrid and
/// will not scan uncovered files.  Silently resolving only the covered shards
/// would return partial results, so fail with an explicit maintenance hint
/// instead. Files whose authoritative metadata proves the text column is
/// physically absent cannot contribute rows and are exempt from coverage.
fn validate_resolved_text_shards(
    file_urls: &[String],
    options: &Option<Vec<(String, String)>>,
    shards: &[ResolvedIndex],
    file_exist_cols: Option<&FileExistColumns>,
) -> Result<()> {
    use crate::index::option_value;

    let columns = text_search_columns(options);
    if columns.is_empty() || file_urls.is_empty() {
        return Ok(());
    }
    let table_prefix = crate::index::derive_prefix_from_url(&file_urls[0]);
    let expected_tokenizer = option_value(options, "text_search_expected_tokenizer");
    let expected_positions = option_value(options, "text_search_expected_positions");
    let expected_stored = option_value(options, "text_search_expected_stored");

    for column in columns {
        let mut files_by_prefix: HashMap<String, Vec<String>> = HashMap::new();
        for file in file_urls {
            // A file whose authoritative schema omits the text column cannot
            // contribute rows to this column.  Drop it before deriving shard
            // prefixes: a sparse write may land in a hash bucket that has no
            // text shard at all, which must not fail the whole column's
            // coverage check.
            if !file_may_contain_text_column(file, &column, file_exist_cols) {
                continue;
            }
            let prefixes = lakesoul_io::index::prefix::derive_index_prefixes(
                std::slice::from_ref(file),
                &table_prefix,
                IndexKind::Text,
                &column,
            );
            if prefixes.is_empty() {
                return Err(rootcause::report!(
                    "text index prefix cannot be derived for file '{file}'"
                ));
            }
            for (prefix, _) in prefixes {
                files_by_prefix
                    .entry(prefix)
                    .or_default()
                    .push(file.clone());
            }
        }
        if files_by_prefix.is_empty() {
            // Every file for this column proves the column is physically
            // absent, so there is no coverage to validate.
            continue;
        }
        for (prefix, files) in files_by_prefix {
            let Some(shard) = shards
                .iter()
                .find(|shard| shard.kind == IndexKind::Text && shard.index_prefix == prefix)
            else {
                return Err(rootcause::report!(
                    "text index for column '{column}' at '{prefix}' is missing or failed to \
                     resolve; Python/Daft text scans have no pending-tail exact fallback. \
                     Run text index maintenance (lakesoul index_maintenance) and retry"
                ));
            };
            if expected_tokenizer.is_some()
                || expected_positions.is_some()
                || expected_stored.is_some()
            {
                let config: TextIndexConfig =
                    serde_json::from_slice(&shard.header).map_err(|error| {
                        rootcause::report!(
                            "text index for column '{column}' at '{prefix}' has an unreadable \
                             analyzer header: {error}"
                        )
                    })?;
                if expected_tokenizer.is_some_and(|value| value != config.tokenizer)
                    || expected_positions.is_some_and(|value| {
                        value.parse::<bool>().ok() != Some(config.with_positions)
                    })
                    || expected_stored
                        .is_some_and(|value| value.parse::<bool>().ok() != Some(config.stored))
                {
                    return Err(rootcause::report!(
                        "text index for column '{column}' at '{prefix}' was built with a \
                         different analyzer than the table configuration; run text index \
                         maintenance to rebuild it before scanning"
                    ));
                }
            }
            let segments: Vec<TextSplitEntry> = serde_json::from_value(shard.segments.clone())
                .map_err(|error| {
                    rootcause::report!(
                        "text index for column '{column}' at '{prefix}' has unreadable \
                         segments: {error}"
                    )
                })?;
            if segments.is_empty() || segments.iter().any(|split| split.data_files.is_empty()) {
                return Err(rootcause::report!(
                    "text index for column '{column}' at '{prefix}' does not record exact \
                     file coverage; Python/Daft text scans cannot prove completeness. \
                     Run text index maintenance to rebuild it"
                ));
            }
            if !lakesoul_text::text_split_groups_valid(&segments) {
                return Err(rootcause::report!(
                    "text index for column '{column}' at '{prefix}' has incomplete or \
                     malformed build groups; Python/Daft text scans cannot prove \
                     completeness. Run text index maintenance to rebuild it"
                ));
            }
            let pending = lakesoul_common::index::pending_shard_files(&files, &segments);
            if !pending.is_empty() {
                return Err(rootcause::report!(
                    "text index for column '{column}' at '{prefix}' does not cover {} active \
                     file(s) (for example '{}'); Python/Daft text scans have no pending-tail \
                     exact fallback. Run text index maintenance and retry",
                    pending.len(),
                    pending.first().map(String::as_str).unwrap_or_default(),
                ));
            }
        }
    }
    Ok(())
}

/// Resolve the text index commits of the shards behind `file_urls`.
///
/// Returns the resolved shards and, when there is at least one text shard, the
/// lazy lease provider the text cache loader uses on an L1 miss.  No text read
/// lease is acquired here; a missing catalog or an empty shard set yields no
/// provider, and coverage validation below decides whether the scan can run.
async fn resolve_text_shards(
    file_urls: &[String],
    options: &Option<Vec<(String, String)>>,
    file_exist_cols: Option<&FileExistColumns>,
) -> Result<ResolvedTextShards> {
    let (shards, lease_provider) = match index_catalogs().await {
        Some(catalogs) => {
            let shards = crate::index::resolve_text_index_shards(
                &catalogs.text,
                file_urls,
                options,
                |view| serde_json::to_value(&view.segments).ok(),
            )
            .await;
            let lease_provider: Option<Arc<dyn IndexLeaseProvider>> = if shards.is_empty() {
                None
            } else {
                Some(Arc::new(crate::index::CatalogTextLeaseProvider::new(
                    catalogs.text.clone(),
                )))
            };
            (shards, lease_provider)
        }
        None => (Vec::new(), None),
    };
    validate_resolved_text_shards(file_urls, options, &shards, file_exist_cols)?;
    Ok((shards, lease_provider))
}

/// Resolve both kinds for a reader with actual vector requests.
///
/// Vector shards keep their pinned checked read leases; text shards return
/// only a lazy lease provider (an L1 miss leases inside the cache loader).
async fn resolve_all_shards(
    file_urls: &[String],
    options: &Option<Vec<(String, String)>>,
    vector_columns: &[String],
    file_exist_cols: Option<&FileExistColumns>,
) -> Result<ResolvedReaderShards> {
    let (mut shards, leases) = resolve_vector_shards(file_urls, vector_columns, options).await?;
    let mut lease_provider = None;
    if !text_search_columns(options).is_empty() {
        let (text_shards, text_lease_provider) =
            resolve_text_shards(file_urls, options, file_exist_cols).await?;
        shards.extend(text_shards);
        lease_provider = text_lease_provider;
    }
    Ok((shards, leases, lease_provider))
}

fn resolve_reader_shards(
    file_urls: &[String],
    options: &Option<Vec<(String, String)>>,
    vector_columns: &[String],
    file_exist_cols: Option<&FileExistColumns>,
) -> Result<ResolvedReaderShards> {
    // Process-wide catalogs own bb8 pools and connection drivers. Both kinds
    // must resolve their metadata on the process-wide runtime, including text
    // scans whose per-call runtime ends with an empty result; text cache
    // misses lease later through the lazy provider.
    lakesoul_io::session::GLOBAL_RUNTIME.block_on(resolve_all_shards(
        file_urls,
        options,
        vector_columns,
        file_exist_cols,
    ))
}

/// One hash bucket of a native reader scan: its files, partition values, the
/// resolved index shards, pinned vector leases, and the lazy text lease
/// provider the bucket's readers use.
struct ResolvedBucket {
    files: Vec<String>,
    primary_keys: Vec<String>,
    partition_info: Vec<(String, String)>,
    shards: Vec<ResolvedIndex>,
    leases: Vec<Arc<IndexLease>>,
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
}

/// Object store used to collect cross-bucket text statistics.
///
/// Mirrors the SQL executor's `store_for_files`: index shards live beside the
/// table's data files, so the first data file selects S3 versus local storage.
fn text_stats_store(
    first_file: &str,
    object_store_options: &[(String, String)],
) -> Result<(Arc<dyn ObjectStore>, HashMap<String, String>)> {
    let mut options: HashMap<String, String> = object_store_options.iter().cloned().collect();
    if first_file.starts_with("s3://") || first_file.starts_with("s3a://") {
        // The reader option list is not guaranteed to carry the bucket: the
        // bucket is part of the table URI.  Derive it from the first file so
        // ordered Python/Daft scans can compute global BM25 statistics without
        // requiring callers to duplicate `fs.s3a.bucket`.
        if !options.contains_key("fs.s3a.bucket") {
            let rest = first_file
                .strip_prefix("s3://")
                .or_else(|| first_file.strip_prefix("s3a://"))
                .unwrap_or_default();
            if let Some(bucket) = rest.split('/').next()
                && !bucket.is_empty()
            {
                options.insert("fs.s3a.bucket".to_string(), bucket.to_string());
            }
        }
        let store =
            lakesoul_io::object_store::create_s3_store_from_options(&options).map_err(|error| {
                rootcause::report!("failed to create object store for text statistics: {error}")
            })?;
        Ok((
            Arc::new(MonitoredObjectStore::new(Arc::new(store), "s3")),
            options,
        ))
    } else {
        Ok((
            Arc::new(MonitoredObjectStore::new(
                Arc::new(LocalFileSystem::new()),
                "local",
            )),
            options,
        ))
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
///
/// Shard cache misses lease their exact resolved commit through the bucket's
/// lazy lease provider; shards already resident in L1 acquire no lease.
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
    let (store, _) = text_stats_store(first_file, object_store_options)?;
    let stats = lakesoul_io::session::GLOBAL_RUNTIME.block_on(async {
        let lookups = buckets.iter().map(|bucket| {
            lakesoul_io::text::search::shard_live_stats_leased(
                &store,
                &bucket.shards[0],
                &terms,
                bucket.lease_provider.clone(),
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
/// Shard resolution returns a lazy text lease provider; no text read lease is
/// pre-acquired here.
#[pyfunction]
#[pyo3(signature = (file_urls,primary_keys,partition_info,oss_conf,options=None,file_exist_cols=None))]
fn _text_global_stats(
    file_urls: Vec<Vec<String>>,
    primary_keys: Vec<Vec<String>>,
    partition_info: Vec<Vec<(String, String)>>,
    oss_conf: Vec<(String, String)>,
    options: Option<Vec<(String, String)>>,
    file_exist_cols: Option<FileExistColumns>,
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
            let (shards, leases, lease_provider) =
                resolve_reader_shards(&files, &options, &[], file_exist_cols.as_ref()).map_err(
                    |error| {
                        PyRuntimeError::new_err(format!("text shard resolution failed: {error}"))
                    },
                )?;
            Ok(ResolvedBucket {
                files,
                primary_keys: pks,
                partition_info: part_info,
                shards,
                leases,
                lease_provider,
            })
        })
        .collect::<PyResult<Vec<_>>>()?;
    let stats = ordered_text_global_stats(&buckets, &options, &oss_conf)
        .map_err(|error| PyRuntimeError::new_err(format!("text statistics failed: {error}")))?;
    drop(buckets);
    Ok(stats)
}

#[pyfunction]
#[pyo3(signature = (batch_size,thread_num,schema,file_urls,primary_keys,partition_info,oss_conf,partition_schema=None,filter=None,options=None,file_exist_cols=None))]
#[allow(clippy::too_many_arguments)]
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
    file_exist_cols: Option<FileExistColumns>,
) -> PyResult<PyArrowType<Box<dyn RecordBatchReader + Send>>> {
    let schema = Arc::new(schema.0);
    let partition_schema = partition_schema.map(|s| Arc::new(s.0));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(thread_num)
        .build()?;
    let text_columns = text_search_columns(&options);
    if !text_columns_possible_in_files(&file_urls, &text_columns, file_exist_cols.as_ref()) {
        // No row in these files can satisfy a requested text search.  Return an
        // empty reader instead of starting one with unresolved text options:
        // the bucket may have no text shard at all and the native reader
        // requires a resolved shard whenever a text request is active.
        let empty = OneReader::try_new(schema, Vec::new(), runtime)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        return Ok(PyArrowType(Box::new(empty)));
    }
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

    let vector_columns = crate::index::vector_search_columns(&options);
    // Keep the process-wide runtime entered while index shards are resolved,
    // the reader starts, and error paths drop partially constructed readers.
    let _cleanup_context = lakesoul_io::session::GLOBAL_RUNTIME.enter();
    let (shards, leases, text_lease_provider) = resolve_reader_shards(
        &file_urls,
        &options,
        &vector_columns,
        file_exist_cols.as_ref(),
    )
    .map_err(|error| PyRuntimeError::new_err(format!("index shard resolution failed: {error}")))?;

    // `leases` carries only pinned vector read leases; text shards are leased
    // lazily by the cache loader through the provider below.
    let checked_vector = leases.iter().any(|lease| lease.is_checked());
    let mut builder = builder
        .with_resolved_index_shards(shards)
        .with_index_leases(leases);
    if let Some(provider) = &text_lease_provider {
        builder = builder.with_index_lease_provider(provider.clone());
    }
    let config = builder.build();

    let reader = LakeSoulReader::new(config).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    let mut reader = if checked_vector {
        SyncSendableMutableLakeSoulReader::new_with_global_runtime(reader)
    } else {
        SyncSendableMutableLakeSoulReader::new(reader, runtime)
    };
    reader
        .start_blocked()
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    // The returned reader can outlive this call; drop it (and its pinned
    // index leases) while GLOBAL_RUNTIME is entered, regardless of lease kind.
    let reader: Box<dyn RecordBatchReader + Send> = Box::new(GlobalRuntimeSyncReader {
        reader: Some(reader),
    });
    Ok(PyArrowType(reader))
}

#[pyfunction]
#[pyo3(signature = (batch_size,thread_num,schema,file_urls,primary_keys,partition_info,oss_conf,partition_schema=None,filter=None,options=None,file_exist_cols=None))]
#[allow(clippy::too_many_arguments)]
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
    file_exist_cols: Option<FileExistColumns>,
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
    let text_columns = text_search_columns(&options);
    // Enter the process-wide runtime for the whole multi-reader construction:
    // if a later reader fails, earlier readers (which may hold pinned vector
    // index leases) drop in this error path and must be able to release them.
    let _cleanup_context = lakesoul_io::session::GLOBAL_RUNTIME.enter();
    let mut buckets = Vec::with_capacity(file_urls.len());
    for ((files, pks), part_info) in file_urls.into_iter().zip(primary_keys).zip(partition_info) {
        // A bucket with no file that may contain one requested text column
        // cannot contribute a row to the intersected text result.  It may have
        // no text shard at all; skip it instead of failing shard resolution.
        if !text_columns_possible_in_files(&files, &text_columns, file_exist_cols.as_ref()) {
            continue;
        }
        let (shards, leases, lease_provider) =
            resolve_reader_shards(&files, &options, &vector_columns, file_exist_cols.as_ref())
                .map_err(|error| {
                    PyRuntimeError::new_err(format!("index shard resolution failed: {error}"))
                })?;
        buckets.push(ResolvedBucket {
            files,
            primary_keys: pks,
            partition_info: part_info,
            shards,
            leases,
            lease_provider,
        });
    }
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
        let ResolvedBucket {
            files,
            primary_keys,
            partition_info,
            shards,
            leases,
            lease_provider,
        } = bucket;
        let builder = build_io_config_builder(
            batch_size,
            thread_num,
            schema.clone(),
            partition_schema.clone(),
            files,
            primary_keys,
            &partition_info,
            &oss_conf,
            filter.clone(),
            reader_options.clone(),
        );
        // Vector shards keep their pinned checked leases; the text lazy lease
        // provider lets the cache loader lease an L1 miss at its exact commit.
        let mut builder = builder
            .with_resolved_index_shards(shards)
            .with_index_leases(leases);
        if let Some(provider) = &lease_provider {
            builder = builder.with_index_lease_provider(provider.clone());
        }
        let config = builder.build();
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
/// runtime entered, so any pinned vector index leases held by the reader can
/// schedule their PostgreSQL release even when Arrow/Python drops the reader
/// outside Tokio.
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
        // pinned vector index leases; keep the process-wide runtime entered
        // for the whole function, including error returns.  Text cache misses
        // lease inside the loader and release before the load returns.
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
        // runtime is entered: streams may own reader configs with pinned
        // vector leases, and LeaseHandle::drop otherwise relies on TTL expiry
        // outside Tokio.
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

#[cfg(test)]
mod tests {
    use super::*;

    fn text_part(
        build_id: &str,
        part_index: u32,
        part_count: u32,
        files: &[&str],
        key: Option<(u64, u64)>,
    ) -> TextSplitEntry {
        TextSplitEntry {
            split_id: format!("{build_id}-{part_index}"),
            filename: format!("{build_id}-{part_index}.split"),
            data_files: files.iter().map(|file| (*file).to_string()).collect(),
            num_docs: 1,
            file_size: 10,
            build_id: build_id.to_string(),
            part_index,
            part_count,
            key_min: key.map(|(min, _)| min),
            key_max: key.map(|(_, max)| max),
            ..Default::default()
        }
    }

    fn shard_for(file_urls: &[String], entries: &[TextSplitEntry]) -> Vec<ResolvedIndex> {
        let table_prefix = crate::index::derive_prefix_from_url(&file_urls[0]);
        let prefixes = lakesoul_io::index::prefix::derive_index_prefixes(
            std::slice::from_ref(&file_urls[0]),
            &table_prefix,
            IndexKind::Text,
            "body",
        );
        let (prefix, _) = prefixes.into_iter().next().expect("text shard prefix");
        vec![ResolvedIndex {
            kind: IndexKind::Text,
            index_prefix: prefix,
            commit_id: 1,
            generation: 1,
            version: 1,
            header: Vec::new(),
            segments: serde_json::to_value(entries).unwrap(),
            mutation_head: None,
            mutation_records: 0,
        }]
    }

    fn text_options() -> Option<Vec<(String, String)>> {
        Some(vec![
            ("text_search_column".to_string(), "body".to_string()),
            ("text_search_query".to_string(), "apple".to_string()),
        ])
    }

    #[test]
    fn resolved_text_shards_reject_truncated_build_groups() {
        let file_urls = vec!["file:///tmp/lakesoul-text-test/part-abcdef_0001.parquet".to_string()];
        let part0 = text_part("build-1", 0, 2, &[&file_urls[0]], Some((1, 10)));
        let part1 = text_part("build-1", 1, 2, &[&file_urls[0]], Some((11, 20)));

        validate_resolved_text_shards(
            &file_urls,
            &text_options(),
            &shard_for(&file_urls, &[part0.clone(), part1.clone()]),
            None,
        )
        .expect("a complete group with full coverage is accepted");

        let error = validate_resolved_text_shards(
            &file_urls,
            &text_options(),
            &shard_for(&file_urls, std::slice::from_ref(&part0)),
            None,
        )
        .expect_err("a truncated multi-part group must not be trusted");
        let message = format!("{error}");
        assert!(
            message.contains("incomplete or malformed build groups"),
            "unexpected validation error: {message}"
        );

        let mut mismatched = part1;
        mismatched.data_files = vec!["file:///tmp/other.parquet".to_string()];
        let error = validate_resolved_text_shards(
            &file_urls,
            &text_options(),
            &shard_for(&file_urls, &[part0, mismatched]),
            None,
        )
        .expect_err("parts disagreeing on coverage must not be trusted");
        assert!(
            format!("{error}").contains("incomplete or malformed build groups"),
            "unexpected validation error: {error}"
        );
    }
}
