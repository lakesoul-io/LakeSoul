// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! LakeSoul Reader Module
//!
//! This module provides functionality for reading data from LakeSoul tables.
//! It supports reading from various file formats (currently Parquet) and includes
//! features like filtering, partitioning, and optimized reading with primary keys.
//!
//! # Examples
//! ```no_run
//! # fn main() -> lakesoul_io::Result<()> {
//! # tokio_test::block_on(async {
//! use lakesoul_io::config::LakeSoulIOConfig;
//! use lakesoul_io::reader::LakeSoulReader;
//!
//! let config = LakeSoulIOConfig::builder()
//!     .with_file("path/to/file.parquet")
//!     .with_thread_num(1)
//!     .with_batch_size(256)
//!     .build();
//!
//! let mut reader = LakeSoulReader::new(config)?;
//! reader.start().await?;
//!
//! while let Some(batch) = reader.next_rb().await {
//!     let record_batch = batch?;
//!     let _row_count = record_batch.num_rows();
//! }
//! # Ok::<(), rootcause::Report>(())
//! # })?;
//! # Ok(())
//! # }
//! ```

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryArray, Float32Array, Int64Array, LargeBinaryArray,
    RecordBatch, RecordBatchReader, UInt64Array,
};
use arrow_schema::{ArrowError, DataType, SchemaRef};
use datafusion_common::DataFusionError;
use datafusion_datasource::ListingTableUrl;
use datafusion_execution::SendableRecordBatchStream;
use datafusion_physical_plan::{execute_stream, stream::RecordBatchStreamAdapter};
use datafusion_session::Session;
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStoreExt;
use rootcause::{bail, compat::boxed_error::IntoBoxedError, report};
use tokio::{runtime::Runtime, sync::Mutex, task::JoinHandle};
use tokio_stream::wrappers::ReceiverStream;
use tracing::Instrument;

use crate::blob::{self, TaggedValue};

use crate::session::GLOBAL_RUNTIME;
use crate::{
    Result,
    config::LakeSoulIOConfig,
    helpers::{
        collect_or_conjunctive_filter_expressions, compute_scalar_hash,
        extract_hash_bucket_id, extract_scalar_value_from_expr,
    },
    index::options::{SearchRequest, parse_search_requests},
    session::LakeSoulIOSession,
    text::verify::{TEXT_SCORE_FIELD, TextVerifyRequest},
};

/// A reader for LakeSoul tables that supports efficient reading of data with various optimizations.
///
/// This reader provides functionality to:
/// - Read data from Parquet files
/// - Apply filters during reading
/// - Support partitioned tables
/// - Optimize reads using primary keys
/// - Handle both local and S3 storage
///
/// # Thread Safety
///
/// The reader is designed to be used in both synchronous and asynchronous contexts.
/// For synchronous usage, consider using `SyncSendableMutableLakeSoulReader`.
///
/// # Examples
///
/// ```no_run
/// # fn main() -> lakesoul_io::Result<()> {
/// # tokio_test::block_on(async {
/// use lakesoul_io::config::LakeSoulIOConfig;
/// use lakesoul_io::reader::LakeSoulReader;
///
/// let config = LakeSoulIOConfig::builder()
///     .with_file("path/to/file.parquet")
///     .with_thread_num(1)
///     .with_batch_size(256)
///     .build();
///
/// let mut reader = LakeSoulReader::new(config)?;
/// reader.start().await?;
///
/// while let Some(batch) = reader.next_rb().await {
///     let record_batch = batch?;
///     let _row_count = record_batch.num_rows();
/// }
/// # Ok::<(), rootcause::Report>(())
/// # })?;
/// # Ok(())
/// # }
/// ```
pub struct LakeSoulReader {
    // not use `Arc` here
    io_session: LakeSoulIOSession,
    stream: Option<SendableRecordBatchStream>,
    pub(crate) schema: Option<SchemaRef>,
}

/// Materializes tagged blob columns by reading their pack files.
#[derive(Clone)]
struct BlobMaterializer {
    columns: Vec<String>,
    runtime_env: Arc<datafusion_execution::runtime_env::RuntimeEnv>,
    cache: moka::future::Cache<String, Arc<Vec<u8>>>,
}

impl BlobMaterializer {
    fn try_new(io_session: &LakeSoulIOSession) -> crate::Result<Option<Self>> {
        let options = io_session.io_config().options();
        if blob::blob_materialize_disabled(options) {
            return Ok(None);
        }
        let policies = blob::parse_blob_policies(options)?;
        if policies.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self {
            columns: policies.into_keys().collect(),
            runtime_env: io_session.task_ctx().runtime_env(),
            cache: moka::future::Cache::builder().max_capacity(2048).build(),
        }))
    }

    fn materialize_stream(
        &self,
        stream: SendableRecordBatchStream,
    ) -> SendableRecordBatchStream {
        let schema = stream.schema();
        let decoder = self.clone();
        let mapped = stream.and_then(move |batch| {
            let decoder = decoder.clone();
            async move {
                decoder.decode_batch(batch).await.map_err(|error| {
                    DataFusionError::Execution(format!(
                        "blob materialization failed: {error}"
                    ))
                })
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(schema, mapped))
    }

    async fn decode_batch(&self, batch: RecordBatch) -> crate::Result<RecordBatch> {
        let mut columns: Option<Vec<ArrayRef>> = None;
        for name in &self.columns {
            let Ok(index) = batch.schema().index_of(name) else {
                continue;
            };
            let decoded = self.decode_array(batch.column(index).as_ref()).await?;
            if columns.is_none() {
                columns = Some(batch.columns().to_vec());
            }
            if let Some(columns) = columns.as_mut() {
                columns[index] = decoded;
            }
        }
        match columns {
            Some(columns) => {
                RecordBatch::try_new(batch.schema(), columns).map_err(|error| {
                    report!("failed to rebuild materialized batch: {error}")
                })
            }
            None => Ok(batch),
        }
    }

    async fn decode_array(&self, array: &dyn Array) -> crate::Result<ArrayRef> {
        match array.data_type() {
            DataType::Binary => {
                let values = array.as_binary::<i32>();
                let mut out: Vec<Option<Vec<u8>>> = Vec::with_capacity(values.len());
                for index in 0..values.len() {
                    if values.is_null(index) {
                        out.push(None);
                        continue;
                    }
                    out.push(Some(self.decode_value(values.value(index)).await?));
                }
                Ok(Arc::new(BinaryArray::from_iter(out)))
            }
            DataType::LargeBinary => {
                let values = array.as_binary::<i64>();
                let mut out: Vec<Option<Vec<u8>>> = Vec::with_capacity(values.len());
                for index in 0..values.len() {
                    if values.is_null(index) {
                        out.push(None);
                        continue;
                    }
                    out.push(Some(self.decode_value(values.value(index)).await?));
                }
                Ok(Arc::new(LargeBinaryArray::from_iter(out)))
            }
            other => Err(report!(
                "blob column must be Binary or LargeBinary, got {other}"
            )),
        }
    }

    async fn decode_value(&self, value: &[u8]) -> crate::Result<Vec<u8>> {
        match blob::parse_tagged(value)? {
            TaggedValue::Inline(raw) => Ok(raw.to_vec()),
            TaggedValue::External {
                crc,
                length,
                offset,
                pack_path,
            } => {
                let key = format!("{pack_path}:{offset}:{length}");
                if let Some(bytes) = self.cache.get(&key).await {
                    blob::verify_external(bytes.as_slice(), length, crc)?;
                    return Ok(bytes.as_ref().clone());
                }
                let table_url = ListingTableUrl::parse(pack_path)?;
                let store = self.runtime_env.object_store(table_url.object_store())?;
                let bytes = store
                    .get_range(table_url.prefix(), offset..offset + u64::from(length))
                    .instrument(info_span!("object_store_blob_read", offset, length,))
                    .await
                    .map_err(|error| {
                        report!("failed to read blob pack {pack_path}: {error}")
                    })?;
                blob::verify_external(bytes.as_ref(), length, crc)?;
                let bytes = Arc::new(bytes.to_vec());
                self.cache.insert(key, Arc::clone(&bytes)).await;
                Ok(bytes.as_ref().clone())
            }
        }
    }
}

/// Pull up to `prefetch_size` batches ahead of the consumer so decoding of the
/// next batch overlaps with processing of the current one. Values below 2
/// return the stream unchanged.
fn maybe_prefetch(
    stream: SendableRecordBatchStream,
    prefetch_size: usize,
) -> SendableRecordBatchStream {
    if prefetch_size <= 1 {
        return stream;
    }
    let schema = stream.schema();
    let (tx, rx) = tokio::sync::mpsc::channel(prefetch_size);
    let mut source = stream;
    tokio::spawn(
        async move {
            while let Some(item) = source.next().await {
                if tx.send(item).await.is_err() {
                    break;
                }
            }
        }
        .in_current_span(),
    );
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        ReceiverStream::new(rx),
    ))
}

impl LakeSoulReader {
    /// Creates a new LakeSoulReader with the given configuration.
    ///
    /// # Arguments
    ///
    /// * `config` - The configuration for the reader, including file paths, thread count, and batch size
    ///
    /// # Returns
    ///
    /// A Result containing the new LakeSoulReader instance
    #[instrument(skip(io_config))]
    pub fn new(io_config: LakeSoulIOConfig) -> Result<Self> {
        if io_config.files.is_empty() {
            bail!("LakeSoulReader has the wrong number of files");
        }
        let io_session = LakeSoulIOSession::try_new(io_config)?;
        Self::new_with_io_session(io_session)
    }

    pub fn new_with_io_session(io_session: LakeSoulIOSession) -> Result<Self> {
        Ok(LakeSoulReader {
            io_session,
            stream: None,
            schema: None,
        })
    }

    pub fn io_config(&self) -> &LakeSoulIOConfig {
        self.io_session.io_config()
    }

    /// Initializes the reader and prepares it for reading data.
    ///
    /// This method:
    /// - Sets up the file format and table provider
    /// - Applies any configured filters
    /// - Optimizes the read operation if primary keys are configured
    ///
    /// # Returns
    ///
    /// A Result indicating success or failure of the initialization
    #[instrument(level = "debug", skip(self))]
    pub async fn start(&mut self) -> Result<()> {
        let profile = std::env::var_os("LAKESOUL_VECTOR_SEARCH_PROFILE").is_some()
            || std::env::var_os("LAKESOUL_TEXT_SEARCH_PROFILE").is_some();
        let t_total = std::time::Instant::now();
        let options = self.io_session.config().options().clone();
        self.io_session
            .execution_props_mut()
            .mark_start_execution(options);
        // Text index-only fast path: an ordered, unfiltered PK/score query over
        // a single exact-cover text shard needs neither the table schema nor
        // any data-file object metadata.  Resolve the query and its candidates
        // first; if the index proof does not hold, fall through to the full
        // reader setup below and verify rows as before.  This avoids HEADing
        // every active data file twice (planner listing plus reader schema
        // resolution) on a path that reads no data rows.
        {
            let io_config = self.io_session.io_config();
            let requests = parse_search_requests(io_config);
            let text_only_request = requests.len() == 1
                && matches!(requests[0].kind, lakesoul_common::IndexKind::Text);
            let original_schema = io_config.target_schema.0.clone();
            let explicit_keys_present = !io_config.explicit_pk_keys_slice().is_empty();
            let user_filters_present = io_config.has_filter_exprs();
            if let Some(request) = crate::text::verify::text_verify_request(io_config)
                && text_index_only_pk_type(
                    io_config,
                    &original_schema,
                    &request,
                    user_filters_present,
                    text_only_request,
                    explicit_keys_present,
                    false,
                    false,
                    false,
                )
                .is_some()
                && {
                    let shards = io_config.resolved_index_shards_slice();
                    shards.len() == 1 && text_index_only_covered(io_config, &shards[0])
                }
            {
                let t_fast = profile.then(std::time::Instant::now);
                let candidate_scores = self.text_candidate_scores(&requests[0]).await?;
                if let Some(stream) = text_index_only_stream(
                    io_config,
                    &original_schema,
                    &request,
                    &candidate_scores,
                    user_filters_present,
                    text_only_request,
                    explicit_keys_present,
                    false,
                    false,
                    false,
                )? {
                    if profile {
                        eprintln!(
                            "text_index_only candidates={} schema_ms=0.000 filters_ms=0.000 index_ms={:.3} start_ms={:.3}",
                            candidate_scores.len(),
                            t_fast.map_or(0.0, |started| {
                                started.elapsed().as_secs_f64() * 1000.0
                            }),
                            t_total.elapsed().as_secs_f64() * 1000.0
                        );
                    }
                    self.schema = Some(original_schema);
                    self.stream = Some(stream);
                    return Ok(());
                }
            }
        }
        let t_phase = std::time::Instant::now();
        let table_schema = self.io_session.get_table_schema().await?;
        let schema_ms = t_phase.elapsed().as_secs_f64() * 1000.0;
        let t_phase = std::time::Instant::now();
        let filters = {
            let io_config = self.io_session.io_config_mut();
            io_config
                .get_filter_exprs(table_schema.table_schema().as_ref())
                .await?
        };
        let filters_ms = t_phase.elapsed().as_secs_f64() * 1000.0;
        let user_filters_present = !filters.is_empty();
        let t_phase = std::time::Instant::now();
        let io_config = self.io_session.io_config();
        let requests = parse_search_requests(io_config);
        let text_only_request = requests.len() == 1
            && matches!(requests[0].kind, lakesoul_common::IndexKind::Text);
        let vector_pins = checked_vector_pins(io_config, &requests);
        let (filters, text_candidate_scores, key_candidates, vector_distances) = self
            .inject_index_search_filters(filters, &table_schema, requests, &vector_pins)
            .await?;
        let index_ms = t_phase.elapsed().as_secs_f64() * 1000.0;
        // An IVM keyed lookup already holds the exact contribution tuples.
        // Use those encoded keys directly instead of asking the locator to
        // reconstruct them from per-column IN filters (which is a cross
        // product for a composite key).
        let explicit_keys = self
            .io_session
            .io_config()
            .explicit_pk_keys_slice()
            .to_vec();
        let explicit_keys_present = !explicit_keys.is_empty();
        let key_candidates = if explicit_keys.is_empty() {
            key_candidates
        } else {
            Some(explicit_keys)
        };
        let io_config = self.io_session.io_config_mut();

        // Text search is only exact after a post-merge verification pass:
        // the verify stream re-checks candidates against the current text,
        // so the text column must be read even when the caller did not
        // project it (the stream drops it from the output again).
        let verify_request = crate::text::verify::text_verify_request(io_config);
        // The caller-visible schema: may already declare the reserved score
        // field so a lazy engine can plan against it.
        let original_schema = io_config.target_schema.0.clone();
        // Exact-cover index-only path: a single immutable split built from
        // this bucket's only active file with the same analyzer can answer a
        // PK/score ordered query without reading or re-verifying rows.
        if let Some(request) = verify_request.as_ref()
            && let Some(stream) = text_index_only_stream(
                io_config,
                &original_schema,
                request,
                &text_candidate_scores,
                user_filters_present,
                text_only_request,
                explicit_keys_present,
                key_candidates.is_some(),
                !vector_pins.is_empty(),
                vector_distances.is_some(),
            )?
        {
            if profile {
                eprintln!(
                    "text_index_only candidates={} schema_ms={:.3} filters_ms={:.3} index_ms={:.3} start_ms={:.3}",
                    text_candidate_scores.len(),
                    schema_ms,
                    filters_ms,
                    index_ms,
                    t_total.elapsed().as_secs_f64() * 1000.0
                );
            }
            self.schema = Some(original_schema);
            self.stream = Some(stream);
            return Ok(());
        }
        // Physical plan schema: the score field is computed by the
        // verification stream, not read from the files.
        let mut plan_schema = if verify_request
            .as_ref()
            .is_some_and(|request| request.with_scores)
        {
            crate::text::verify::without_text_score_field(&original_schema)
        } else {
            original_schema.clone()
        };
        // The index distance is computed by the distance stream below, not
        // read from the files: drop the reserved field from the scan plan and
        // add it back on the output stream.
        let vector_distances_requested = vector_distances.is_some();
        if vector_distances_requested {
            plan_schema =
                crate::vector::score::without_vector_distance_field(&plan_schema);
        }
        if let Some(request) = &verify_request
            && plan_schema.field_with_name(&request.column).is_err()
        {
            let field = table_schema
                .table_schema()
                .field_with_name(&request.column)
                .map_err(|error| {
                    rootcause::report!(
                        "text search column '{}' not found: {}",
                        request.column,
                        error
                    )
                })?
                .clone();
            let mut fields: Vec<arrow_schema::Field> = plan_schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect();
            fields.push(field);
            plan_schema = Arc::new(arrow_schema::Schema::new(fields));
        }
        io_config.target_schema.0 = plan_schema;

        // Check if filters are or-conjunction of bucket columns.
        //
        // Pruning hashes individual scalar values with a single-column hash, so
        // it is only sound when exactly one bucket column exists and the
        // filters pin that column. With more bucket columns all of them have to
        // be pinned and hashed together, which is not supported here yet.
        let bucket_columns = io_config.hash_partitioning_columns_slice();
        let skip_reader = if io_config.skip_merge_on_read()
            && bucket_columns.len() == 1
            && !filters.is_empty()
        {
            // Refactored approach for OR-conjunction optimization
            let or_conjunctive_filter =
                collect_or_conjunctive_filter_expressions(&filters, bucket_columns);

            if !or_conjunctive_filter.is_empty() {
                debug!(
                    "Found {} optimizable expressions with primary keys",
                    or_conjunctive_filter.len()
                );

                let hash_bucket_num = io_config.get_hash_bucket_num()? as u32;
                // Collect all scalar values from optimizable expressions that match the hash bucket
                let mut matching_scalar_values = std::collections::HashSet::new();

                for expr in &or_conjunctive_filter {
                    if let Some(scalar_value) = extract_scalar_value_from_expr(expr) {
                        // Calculate the hash bucket for this scalar value
                        let hash_value =
                            compute_scalar_hash(scalar_value) % hash_bucket_num;

                        // Add the scalar value to our set
                        matching_scalar_values.insert(hash_value);

                        debug!(
                            "Found scalar value with hash {} (mod {}) = {}",
                            scalar_value, hash_bucket_num, hash_value
                        );
                    }
                }

                if !matching_scalar_values.is_empty() {
                    debug!(
                        "Collected {} scalar values for hash bucket optimization",
                        matching_scalar_values.len()
                    );
                }
                if let Some(hash_bucket_id) = extract_hash_bucket_id(&io_config.files[0])
                {
                    debug!(
                        "matching_scalar_values: {:?}, hash_bucket_id: {}",
                        &matching_scalar_values, hash_bucket_id
                    );
                    !matching_scalar_values.contains(&hash_bucket_id)
                } else {
                    debug!(
                        "Found optimizable expressions with primary keys, but couldn't extract hash_bucket_id"
                    );
                    false
                }
            } else {
                debug!("No optimizable expressions found with primary keys");
                false
            }
        } else {
            false
        };

        let target_schema = io_config.target_schema.0.clone();
        let mut plan_ms = 0.0_f64;
        let mut exec_ms = 0.0_f64;
        let stream = if skip_reader {
            // Create an empty stream with the target schema
            debug!("Skipping reader due to hash bucket optimization");
            let empty_batch = RecordBatch::new_empty(target_schema.clone());
            // Use the same stream type as prune_filter_and_execute returns
            Box::pin(RecordBatchStreamAdapter::new(
                target_schema.clone(),
                futures::stream::once(async move { Ok(empty_batch) }).boxed(),
            )) as SendableRecordBatchStream
        } else {
            let t_phase = std::time::Instant::now();
            let plan = self
                .io_session
                .build_physical_plan(filters, key_candidates.as_deref())
                .await?;
            plan_ms = t_phase.elapsed().as_secs_f64() * 1000.0;
            if std::env::var("LAKESOUL_READER_PLAN").is_ok() {
                eprintln!(
                    "reader plan:\n{}",
                    datafusion::physical_plan::displayable(plan.as_ref()).indent(true)
                );
            }
            let t_phase = std::time::Instant::now();
            let stream = execute_stream(plan, self.io_session.task_ctx())?;
            let stream: SendableRecordBatchStream =
                match BlobMaterializer::try_new(&self.io_session)? {
                    Some(materializer) => materializer.materialize_stream(stream),
                    None => stream,
                };
            let prefetch_size = self.io_session.io_config().prefetch_size();
            let stream = if vector_pins.is_empty() {
                maybe_prefetch(stream, prefetch_size)
            } else {
                stream
            };
            exec_ms = t_phase.elapsed().as_secs_f64() * 1000.0;
            stream
        };
        let verify_requested = verify_request.is_some();
        let verify_scores = verify_request
            .as_ref()
            .is_some_and(|request| request.with_scores);
        let indexed_candidates = text_candidate_scores.len();
        let stream: SendableRecordBatchStream = match verify_request {
            Some(request) => {
                let pk_column = self
                    .io_session
                    .io_config()
                    .primary_keys
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "id".to_string());
                let output_schema = crate::text::verify::text_verify_output_schema(
                    &request,
                    &original_schema,
                );
                let verify_stream = crate::text::verify::TextVerifyStream::try_new(
                    stream,
                    request,
                    pk_column,
                    Arc::clone(&output_schema),
                    text_candidate_scores,
                )?;
                Box::pin(RecordBatchStreamAdapter::new(output_schema, verify_stream))
            }
            None => stream,
        };
        // Index-only ordering: append the index distance of every candidate
        // row; the SQL executor orders by it and drops the column again.
        let stream: SendableRecordBatchStream = match vector_distances {
            Some(distances) => crate::vector::score::append_vector_distances(
                stream,
                distances,
                &original_schema,
            ),
            None => stream,
        };
        // Only vector requests with explicit checked pins gain a wrapper. It
        // owns the pins even when `stream()` detaches the output from this reader.
        let stream = if vector_pins.is_empty() {
            stream
        } else {
            checked_vector_stream(
                stream,
                vector_pins,
                self.io_session.io_config().prefetch_size(),
            )
        };
        let schema = stream.schema();
        debug!("reader schema: {}", schema);
        self.schema = Some(schema);
        self.stream = Some(stream);

        if profile {
            debug!(
                schema_ms,
                filters_ms,
                index_ms,
                plan_ms,
                exec_ms,
                resolved_shards = self
                    .io_session
                    .io_config()
                    .resolved_index_shards_slice()
                    .len(),
                leases = self.io_session.io_config().index_leases().len(),
                indexed_candidates,
                verify_requested,
                verify_scores,
                total_ms = t_total.elapsed().as_secs_f64() * 1000.0,
                "reader start profile"
            );
        }
        Ok(())
    }

    /// Run the configured index searches and turn their candidates into a
    /// scan narrowing.
    ///
    /// Vector index results are returned as the keys stored in the index
    /// (arrow-Row encoded primary keys) for the primary-key locator to look
    /// up directly — no `pk IN (...)` round trip.  Text results are still
    /// injected as a `pk IN (...)` filter.  Every index kind selected by the
    /// reader options contributes one candidate set and the sets are ANDed.
    async fn inject_index_search_filters(
        &self,
        filters: Vec<datafusion_expr::Expr>,
        table_schema: &datafusion_datasource::TableSchema,
        requests: Vec<SearchRequest>,
        vector_pins: &[Arc<crate::index::IndexLease>],
    ) -> Result<(
        Vec<datafusion_expr::Expr>,
        std::collections::HashMap<u64, f32>,
        Option<Vec<lakesoul_vector::IndexKey>>,
        Option<crate::vector::score::VectorDistances>,
    )> {
        use lakesoul_common::IndexKind;

        use crate::index::key::{KeyCodec, KeyLayout};

        if requests.is_empty() {
            return Ok((filters, std::collections::HashMap::new(), None, None));
        }

        let io_config = self.io_session.io_config();
        let raw_prefix = io_config.prefix().trim_end_matches('/');
        let table_path = raw_prefix
            .trim_start_matches("file://")
            .trim_start_matches("s3://")
            .trim_start_matches("s3a://");
        let table_url = datafusion_datasource::ListingTableUrl::parse(raw_prefix)
            .map_err(|e| rootcause::report!("invalid table path: {}", e))?;
        let store = self
            .io_session
            .runtime_env()
            .object_store(table_url.object_store())
            .map_err(|e| rootcause::report!("failed to get object store: {}", e))?;
        let pk_column = io_config
            .primary_keys
            .first()
            .cloned()
            .unwrap_or_else(|| "id".to_string());
        // The text index stores ids as u64; build the pk filter literal with
        // the pk column's own type so Int64 primary keys (e.g. SQL BIGINT)
        // compare correctly instead of failing Int64 == UInt64.
        let pk_data_type = table_schema
            .table_schema()
            .field_with_name(&pk_column)
            .map(|field| field.data_type().clone())
            .unwrap_or(arrow_schema::DataType::UInt64);
        // Vector keys carry the primary-key columns' arrow-Row encoding; the
        // layout fingerprint stored in the index must match the table's, or
        // the bytes cannot be looked up.  The codec also decodes the keys
        // into a `pk IN (...)` narrowing filter for consumers that read the
        // candidate rows directly (the Daft search path).
        let key_codec = KeyCodec::new(KeyLayout::from_schema(
            table_schema.table_schema().as_ref(),
            io_config.primary_keys_slice(),
        )?)?;
        let expected_key_kind = key_codec.kind_hash();
        tracing::debug!(
            resolved = io_config.resolved_index_shards_slice().len(),
            leases = io_config.index_leases().len(),
            "index search using caller-resolved index shards"
        );

        // Index-only ordering: the index distance of every candidate becomes
        // the ordering value, so the vector column is never read.
        let order_by = io_config
            .option(crate::config::OPTION_KEY_VECTOR_SEARCH_ORDER_BY)
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
        let mut filters = filters;
        // BM25 score of every text candidate, keyed by primary key; carried
        // to the verification stream so verified rows can expose it.
        let mut text_candidate_scores = std::collections::HashMap::new();
        let mut vector_keys: Option<Vec<lakesoul_vector::IndexKey>> = None;
        let mut vector_distances: Option<crate::vector::score::VectorDistances> = None;
        // Per-request converted scores (sqrt-ed L2, IP as reported) with their
        // fusion weights; combined into the reserved distance column after the
        // loop.
        let mut vector_scores: Vec<(
            f32,
            std::collections::HashMap<lakesoul_vector::IndexKey, f32>,
        )> = Vec::new();
        for request in requests {
            match request.kind {
                IndexKind::Vector => {
                    let result = with_checked_vector_pins(
                        vector_pins,
                        crate::vector::search::search_request(
                            self.io_session.io_config(),
                            &store,
                            &request,
                            table_path,
                            expected_key_kind,
                        ),
                    )
                    .await?;
                    let Some((hits, index_metric)) = result else {
                        tracing::warn!(
                            "vector index on '{}' cannot be used for this table; \
                             scanning without index narrowing",
                            request.column
                        );
                        continue;
                    };
                    tracing::info!(
                        "Vector index search on '{}' returned {} candidates",
                        request.column,
                        hits.len()
                    );
                    // The newest entry of a key wins: a delta segment may
                    // hold a newer vector under the same key, and the score
                    // that ranks a row must be its latest version's.  The
                    // catalog revision is global, unlike the per-cluster
                    // segment version, so it orders copies across clusters.
                    let mut ordered: std::collections::HashMap<
                        lakesoul_vector::IndexKey,
                        (u64, f32),
                    > = std::collections::HashMap::with_capacity(hits.len());
                    for hit in hits {
                        match ordered.entry(hit.key) {
                            std::collections::hash_map::Entry::Occupied(mut entry) => {
                                if hit.birth_version >= entry.get().0 {
                                    entry.insert((hit.birth_version, hit.score));
                                }
                            }
                            std::collections::hash_map::Entry::Vacant(entry) => {
                                entry.insert((hit.birth_version, hit.score));
                            }
                        }
                    }
                    let keys: Vec<lakesoul_vector::IndexKey> =
                        ordered.keys().cloned().collect();
                    // Fusion (several searched columns) needs every column's
                    // candidates: the weighted order can only be computed on
                    // the union, and intersecting would leave only the (often
                    // tiny) set of rows ranked highly by every column.  The
                    // narrowing filter is injected once after the loop for
                    // exactly that reason.
                    vector_keys = Some(match vector_keys {
                        None => keys,
                        Some(previous) => union_keys(previous, keys),
                    });
                    // Convert every per-request score into a caller-facing
                    // distance ("smaller is better"), so the weighted fusion
                    // below and the index-only ordering work for both metrics:
                    // L2 reports a squared distance (take its sqrt) and IP
                    // reports the dot product (negate it), as vector_batch
                    // consumers expect the raw index score.  The metric comes
                    // from the resolved index header, never from an option
                    // guess (an `IP` table may not carry the option at all).
                    let is_l2 = matches!(index_metric, lakesoul_vector::Metric::L2);
                    vector_scores.push((
                        request.weight,
                        ordered
                            .into_iter()
                            .map(|(key, (_version, score))| {
                                (key, if is_l2 { score.max(0.0).sqrt() } else { -score })
                            })
                            .collect(),
                    ));
                }
                IndexKind::Text => {
                    let candidates = crate::text::search::search_request(
                        self.io_session.io_config(),
                        &store,
                        &request,
                        table_path,
                    )
                    .await?;
                    tracing::info!(
                        "Text index search on '{}' returned {} candidates",
                        request.column,
                        candidates.len()
                    );
                    text_candidate_scores.extend(candidates.iter().filter_map(
                        |candidate| candidate.score.map(|score| (candidate.id, score)),
                    ));
                    filters = crate::index::candidate::inject_candidates(
                        filters,
                        &pk_column,
                        &pk_data_type,
                        &candidates,
                    );
                }
            }
        }
        // Vector requests narrow the scan to the union of their candidates:
        // for one column this is its candidate set, for several columns it is
        // the input the fused ordering must rank.  Text candidates were
        // injected above, so a mixed text+vector scan still intersects both
        // kinds while fusing only within the vector part.
        if let Some(keys) = vector_keys.as_ref() {
            filters = crate::index::candidate::inject_key_candidates(
                filters,
                io_config.primary_keys_slice(),
                &key_codec,
                keys,
            )?;
        }
        // Index-only ordering: the reserved column carries the per-request
        // distance (one request) or the weighted fusion over the candidate
        // intersection (several requests), so no vector column is read.
        if order_by && !vector_scores.is_empty() {
            let codec = KeyCodec::new(key_codec.layout().clone())?;
            let scores = if vector_scores.len() == 1 {
                vector_scores.pop().expect("one request").1
            } else {
                let mut fused = std::collections::HashMap::new();
                for key in vector_scores[0].1.keys() {
                    let mut total = 0.0f32;
                    let mut present = true;
                    for (weight, scores) in &vector_scores {
                        match scores.get(key) {
                            Some(score) => total += weight * score,
                            None => {
                                present = false;
                                break;
                            }
                        }
                    }
                    if present {
                        fused.insert(key.clone(), total);
                    }
                }
                fused
            };
            vector_distances = Some(crate::vector::score::VectorDistances {
                codec,
                scores,
                // Every per-request score is already the caller-facing
                // distance (sqrt for L2, negated dot for IP), so the fusion
                // needs no conversion.
                sqrt: false,
            });
        }

        Ok((
            filters,
            text_candidate_scores,
            vector_keys,
            vector_distances,
        ))
    }

    /// Score the text query's candidates directly through the resolved index
    /// shard, without resolving the table schema or listing data files.
    async fn text_candidate_scores(
        &self,
        request: &SearchRequest,
    ) -> Result<std::collections::HashMap<u64, f32>> {
        let io_config = self.io_session.io_config();
        let raw_prefix = io_config.prefix().trim_end_matches('/');
        let table_path = raw_prefix
            .trim_start_matches("file://")
            .trim_start_matches("s3://")
            .trim_start_matches("s3a://");
        let table_url = ListingTableUrl::parse(raw_prefix)
            .map_err(|e| rootcause::report!("invalid table path: {}", e))?;
        let store = self
            .io_session
            .runtime_env()
            .object_store(table_url.object_store())
            .map_err(|e| rootcause::report!("failed to get object store: {}", e))?;
        let candidates =
            crate::text::search::search_request(io_config, &store, request, table_path)
                .await?;
        Ok(candidates
            .into_iter()
            .filter_map(|candidate| candidate.score.map(|score| (candidate.id, score)))
            .collect())
    }

    /// Retrieves the next record batch from the reader.
    ///
    /// # Returns
    ///
    /// An Option containing a Result with the next RecordBatch, or None if there are no more batches
    pub async fn next_rb(&mut self) -> Option<Result<RecordBatch>> {
        if let Some(stream) = &mut self.stream {
            stream.next().await.map(|res| res.map_err(|e| e.into()))
        } else {
            None
        }
    }

    pub fn stream(&mut self) -> Option<SendableRecordBatchStream> {
        self.stream.take()
    }
}

fn checked_vector_pins(
    config: &LakeSoulIOConfig,
    requests: &[SearchRequest],
) -> Vec<Arc<crate::index::IndexLease>> {
    let leases = config.index_leases();
    if !leases.iter().any(|pin| pin.is_checked())
        || !requests
            .iter()
            .any(|request| request.kind == lakesoul_common::IndexKind::Vector)
    {
        return Vec::new();
    }
    leases
        .iter()
        .filter(|pin| pin.is_checked())
        .cloned()
        .collect()
}

fn validate_vector_pins(pins: &[Arc<crate::index::IndexLease>]) -> Result<()> {
    pins.iter().try_for_each(|pin| pin.ensure_valid())
}

async fn vector_pin_cancelled(pins: &[Arc<crate::index::IndexLease>]) {
    if pins.is_empty() {
        std::future::pending::<()>().await;
    }
    futures::future::select_all(pins.iter().map(|pin| Box::pin(pin.cancelled()))).await;
}

async fn with_checked_vector_pins<T>(
    pins: &[Arc<crate::index::IndexLease>],
    future: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    if pins.is_empty() {
        return future.await;
    }
    validate_vector_pins(pins)?;
    let result = tokio::select! {
        result = future => result,
        _ = vector_pin_cancelled(pins) => {
            validate_vector_pins(pins)?;
            bail!("vector index read lease was lost");
        }
    };
    validate_vector_pins(pins)?;
    result
}

fn checked_vector_stream(
    mut stream: SendableRecordBatchStream,
    pins: Vec<Arc<crate::index::IndexLease>>,
    prefetch_size: usize,
) -> SendableRecordBatchStream {
    let schema = stream.schema();
    let (tx, receiver) = tokio::sync::mpsc::channel(prefetch_size.max(1));
    let source_pins = pins.clone();
    let producer = GLOBAL_RUNTIME.spawn(
        async move {
            loop {
                // Receiver close must interrupt a pending source pull, not wait
                // for the source to produce another batch before noticing close.
                let next = tokio::select! {
                    biased;
                    _ = tx.closed() => break,
                    next = with_checked_vector_pins(&source_pins, async {
                        stream.next().await.transpose().map_err(Into::into)
                    }) => next,
                };
                let item = match next {
                    Ok(Some(batch)) => Ok(batch),
                    Ok(None) => break,
                    Err(error) => {
                        Err(DataFusionError::External(error.into_boxed_error()))
                    }
                };
                let failed = item.is_err();
                if tx.send(item).await.is_err() || failed {
                    break;
                }
            }
            // Drop the source under a live runtime: its owned producers can cancel
            // their work and release any config-held checked pins here as well.
            drop(stream);
            drop(source_pins);
        }
        .in_current_span(),
    );
    Box::pin(CheckedVectorStream {
        schema,
        receiver,
        producer: Some(producer),
        pins: Some(pins),
    })
}

struct CheckedVectorStream {
    schema: SchemaRef,
    receiver: tokio::sync::mpsc::Receiver<datafusion_common::Result<RecordBatch>>,
    producer: Option<JoinHandle<()>>,
    // Keep the consumer pin until EOF is observed, even when all result rows
    // fit in the first batch and the producer has already reached EOF.
    pins: Option<Vec<Arc<crate::index::IndexLease>>>,
}

impl CheckedVectorStream {
    fn finish(&mut self) {
        self.receiver.close();
        if let Some(pins) = self.pins.take() {
            let producer = self.producer.take();
            // Arrow's C stream release can run outside Tokio. Join admitted
            // work and drop the final pins on a persistent runtime, where the
            // existing metadata guard destructor can schedule row deletion.
            GLOBAL_RUNTIME.spawn(async move {
                if let Some(producer) = producer {
                    let _ = producer.await;
                }
                drop(pins);
            });
        }
    }
}

impl futures::Stream for CheckedVectorStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(pins) = this.pins.as_ref() else {
            return std::task::Poll::Ready(None);
        };
        if let Err(error) = validate_vector_pins(pins) {
            this.finish();
            return std::task::Poll::Ready(Some(Err(DataFusionError::External(
                error.into_boxed_error(),
            ))));
        }
        match this.receiver.poll_recv(cx) {
            std::task::Poll::Ready(None) => {
                let outcome = match this.producer.as_mut() {
                    Some(producer) => {
                        match std::future::Future::poll(std::pin::Pin::new(producer), cx)
                        {
                            std::task::Poll::Pending => return std::task::Poll::Pending,
                            std::task::Poll::Ready(outcome) => outcome,
                        }
                    }
                    None => Ok(()),
                };
                this.producer.take();
                this.finish();
                std::task::Poll::Ready(outcome.err().map(|error| {
                    Err(DataFusionError::Execution(format!(
                        "checked vector source task failed: {error}"
                    )))
                }))
            }
            std::task::Poll::Ready(Some(Err(error))) => {
                this.finish();
                std::task::Poll::Ready(Some(Err(error)))
            }
            other => other,
        }
    }
}

impl datafusion_physical_plan::RecordBatchStream for CheckedVectorStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl Drop for CheckedVectorStream {
    fn drop(&mut self) {
        self.finish();
    }
}

/// Keep only the keys shared by two candidate sets (multi-index AND).
fn union_keys(
    previous: Vec<lakesoul_vector::IndexKey>,
    incoming: Vec<lakesoul_vector::IndexKey>,
) -> Vec<lakesoul_vector::IndexKey> {
    let mut set: std::collections::HashSet<lakesoul_vector::IndexKey> =
        previous.into_iter().collect();
    let mut result: Vec<lakesoul_vector::IndexKey> = set.iter().cloned().collect();
    for key in incoming {
        if set.insert(key.clone()) {
            result.push(key);
        }
    }
    result
}

/// A thread-safe wrapper for LakeSoulReader that can be used in synchronous contexts.
///
/// This wrapper provides methods to:
/// - Start the reader in a blocking fashion
/// - Read record batches using callbacks
/// - Access the reader's schema
///
/// # Thread Safety
///
/// This wrapper ensures thread-safe access to the underlying reader using Arc and Mutex.
///
/// # Examples
///
/// ```ignore
/// use lakesoul_io::config::LakeSoulIOConfig;
/// use lakesoul_io::reader::{LakeSoulReader, SyncSendableMutableLakeSoulReader};
/// use tokio::runtime::Runtime;
///
/// let runtime = Runtime::new().unwrap();
/// let config = LakeSoulIOConfig::builder()
///     .with_file("path/to/file.parquet")
///     .build();
/// let lake_soul_reader = LakeSoulReader::new(config).unwrap();
/// let mut reader =
///     SyncSendableMutableLakeSoulReader::new(lake_soul_reader, runtime);
/// reader.start_blocked().unwrap();
///
/// let (tx, rx) = std::sync::mpsc::channel();
/// reader.next_rb_callback(Box::new(move |batch| {
///     tx.send(batch).unwrap();
/// }));
/// ```
pub struct SyncSendableMutableLakeSoulReader {
    inner: Arc<Mutex<LakeSoulReader>>,
    runtime: Arc<Runtime>,
    schema: Option<SchemaRef>,
}

impl SyncSendableMutableLakeSoulReader {
    /// Creates a new SyncSendableMutableLakeSoulReader with the given reader and runtime.
    ///
    /// # Arguments
    ///
    /// * `reader` - The LakeSoulReader instance to wrap
    /// * `runtime` - The Tokio runtime to use for async operations
    pub fn new(reader: LakeSoulReader, runtime: Runtime) -> Self {
        SyncSendableMutableLakeSoulReader {
            inner: Arc::new(Mutex::new(reader)),
            runtime: Arc::new(runtime),
            schema: None,
        }
    }

    /// Creates a new SyncSendableMutableLakeSoulReader with the given reader and use global runtime.
    ///
    /// # Arguments
    ///
    /// * `reader` - The LakeSoulReader instance to wrap
    pub fn new_with_global_runtime(reader: LakeSoulReader) -> Self {
        SyncSendableMutableLakeSoulReader {
            inner: Arc::new(Mutex::new(reader)),
            runtime: GLOBAL_RUNTIME.clone(),
            schema: None,
        }
    }

    /// Starts the reader in a blocking fashion.
    ///
    /// # Returns
    ///
    /// A Result indicating success or failure of the initialization
    pub fn start_blocked(&mut self) -> Result<()> {
        let inner_reader = self.inner.clone();
        let runtime = self.get_runtime();
        runtime.block_on(async {
            let mut reader = inner_reader.lock().await;
            reader.start().await?;
            self.schema = reader.schema.clone();
            Ok(())
        })
    }

    /// Registers a callback to be called with the next record batch.
    ///
    /// # Arguments
    ///
    /// * `f` - The callback function to be called with the next batch
    ///
    /// # Returns
    ///
    /// A JoinHandle that can be used to wait for the callback to complete
    pub fn next_rb_callback(
        &self,
        f: Box<dyn FnOnce(Option<Result<RecordBatch>>) + Send + Sync>,
    ) -> JoinHandle<()> {
        let inner_reader = self.get_inner_reader();
        let runtime = self.get_runtime();
        runtime.spawn(async move {
            let mut reader = inner_reader.lock().await;
            let rb = reader.next_rb().await;
            f(rb);
        })
    }

    /// Retrieves the next record batch in a blocking fashion.
    ///
    /// # Returns
    ///
    /// An Option containing a Result with the next RecordBatch, or None if there are no more batches
    pub fn next_rb_blocked(&self) -> Option<Result<RecordBatch>> {
        let inner_reader = self.get_inner_reader();
        let runtime = self.get_runtime();

        runtime.block_on(async move {
            let mut reader = inner_reader.lock().await;
            reader.next_rb().await
        })
    }

    /// Gets the schema of the reader.
    ///
    /// # Returns
    ///
    /// An Option containing the SchemaRef, or None if the schema is not yet available
    pub fn get_schema(&self) -> Option<SchemaRef> {
        self.schema.clone()
    }

    fn get_runtime(&self) -> Arc<Runtime> {
        self.runtime.clone()
    }

    fn get_inner_reader(&self) -> Arc<Mutex<LakeSoulReader>> {
        self.inner.clone()
    }
}

impl RecordBatchReader for SyncSendableMutableLakeSoulReader {
    fn schema(&self) -> SchemaRef {
        self.get_schema().expect("reader has no schema")
    }
}

impl Iterator for SyncSendableMutableLakeSoulReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_rb_blocked()
            .map(|res| res.map_err(|e| ArrowError::ExternalError(e.into_boxed_error())))
    }
}

/// Static eligibility of the text index-only fast path: reader option, query
/// shape, analyzer identity, single text shard and the PK/score-only schema.
///
/// It does not inspect index coverage or candidate scores, so the reader can
/// decide whether to run the candidate search *before* resolving the table
/// schema or listing object metadata.  [`text_index_only_stream`] reuses the
/// same check and then proves coverage before answering.
#[allow(clippy::too_many_arguments)]
fn text_index_only_pk_type(
    io_config: &LakeSoulIOConfig,
    original_schema: &SchemaRef,
    request: &TextVerifyRequest,
    user_filters_present: bool,
    text_only_request: bool,
    explicit_keys_present: bool,
    key_candidates_present: bool,
    vector_pins_present: bool,
    vector_distances_present: bool,
) -> Option<DataType> {
    let enabled = io_config
        .option(crate::config::OPTION_KEY_TEXT_SEARCH_INDEX_ONLY)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    if !enabled
        || user_filters_present
        || !text_only_request
        || explicit_keys_present
        || key_candidates_present
        || vector_pins_present
        || vector_distances_present
        || !request.with_scores
    {
        return None;
    }
    let primary_keys = io_config.primary_keys_slice();
    if primary_keys.len() != 1 {
        return None;
    }
    let pk_name = &primary_keys[0];
    let (Some(expected_tokenizer), Some(expected_positions), Some(expected_stored)) = (
        io_config.option(crate::config::OPTION_KEY_TEXT_SEARCH_EXPECTED_TOKENIZER),
        io_config
            .option(crate::config::OPTION_KEY_TEXT_SEARCH_EXPECTED_POSITIONS)
            .and_then(|value| value.parse::<bool>().ok()),
        io_config
            .option(crate::config::OPTION_KEY_TEXT_SEARCH_EXPECTED_STORED)
            .and_then(|value| value.parse::<bool>().ok()),
    ) else {
        return None;
    };
    if expected_tokenizer != request.config.tokenizer
        || expected_positions != request.config.with_positions
        || expected_stored != request.config.stored
    {
        return None;
    }
    let shards = io_config.resolved_index_shards_slice();
    if shards.len() != 1 || !shards[0].is_kind(lakesoul_common::IndexKind::Text) {
        return None;
    }
    let mut pk_type = None;
    for field in original_schema.fields() {
        if field.name() == pk_name {
            pk_type = Some(field.data_type().clone());
        } else if field.name() == TEXT_SCORE_FIELD {
            if field.data_type() != &DataType::Float32 {
                return None;
            }
        } else {
            return None;
        }
    }
    let pk_type = pk_type?;
    matches!(pk_type, DataType::UInt64 | DataType::Int64).then_some(pk_type)
}

/// Whether a single resolved text shard proves it covers exactly the reader's
/// active files (or carries a valid mutation chain over them).
///
/// Exact cover: a single split must have been built from every active file of
/// this bucket with the reader's CDC visibility identity; a multi-split commit
/// is trusted only when every split carries the non-CDC append-only clean-chain
/// proof and the splits exactly cover the active files.  A commit may instead
/// append mutation-backed delta splits (CDC, or overlapping plain upserts on a
/// non-CDC table): the collector applies the mutation chain before top-k, so
/// the candidate rows are exactly the visible rows at this snapshot.  Only then
/// does the index row set equal the reader's visible snapshot.
fn text_index_only_covered(
    io_config: &LakeSoulIOConfig,
    shard: &crate::index::commit::ResolvedIndex,
) -> bool {
    let Ok(splits) = shard.segments_as::<lakesoul_text::TextSplitEntry>() else {
        return false;
    };
    let cdc_column = io_config.cdc_column();
    let cdc_column = (!cdc_column.is_empty()).then_some(cdc_column.as_str());
    let mutation_cover = shard.mutation_head.is_some()
        && shard.mutation_records > 0
        && lakesoul_text::text_mutation_incremental_ready(
            &splits,
            io_config.files_slice(),
            cdc_column,
            shard.mutation_head.as_deref(),
            shard.mutation_records,
            shard.version,
        );
    mutation_cover
        || lakesoul_text::text_index_only_cover(
            &splits,
            io_config.files_slice(),
            cdc_column,
        )
}

/// Return PK/score candidates directly from the index when a bucket's splits
/// cover every active data file under the clean-chain proof, or for CDC tables
/// under the CDC snapshot / mutation-backed incremental proof, the index header
/// matches the caller's analyzer, and the query is an ordered, unfiltered
/// PK/score projection.  Mutation-backed candidates are filtered through the
/// commit's mutation chain before top-k.  Any deviation falls back to verified
/// row reading.
#[allow(clippy::too_many_arguments)]
fn text_index_only_stream(
    io_config: &LakeSoulIOConfig,
    original_schema: &SchemaRef,
    request: &TextVerifyRequest,
    candidate_scores: &std::collections::HashMap<u64, f32>,
    user_filters_present: bool,
    text_only_request: bool,
    explicit_keys_present: bool,
    key_candidates_present: bool,
    vector_pins_present: bool,
    vector_distances_present: bool,
) -> Result<Option<SendableRecordBatchStream>> {
    let Some(pk_type) = text_index_only_pk_type(
        io_config,
        original_schema,
        request,
        user_filters_present,
        text_only_request,
        explicit_keys_present,
        key_candidates_present,
        vector_pins_present,
        vector_distances_present,
    ) else {
        return Ok(None);
    };
    let pk_name = &io_config.primary_keys_slice()[0];
    let shards = io_config.resolved_index_shards_slice();
    if !text_index_only_covered(io_config, &shards[0]) {
        return Ok(None);
    }
    if pk_type == DataType::Int64
        && candidate_scores.keys().any(|id| *id > i64::MAX as u64)
    {
        return Ok(None);
    }
    let mut ids: Vec<u64> = candidate_scores.keys().copied().collect();
    ids.sort_unstable();
    let pk_array: ArrayRef = match pk_type {
        DataType::UInt64 => Arc::new(UInt64Array::from(ids.clone())),
        DataType::Int64 => Arc::new(Int64Array::from(
            ids.iter().map(|id| *id as i64).collect::<Vec<_>>(),
        )),
        _ => unreachable!(),
    };
    let score_array: ArrayRef = Arc::new(Float32Array::from(
        ids.iter()
            .map(|id| candidate_scores.get(id).copied().unwrap_or(0.0))
            .collect::<Vec<_>>(),
    ));
    let mut columns = Vec::with_capacity(original_schema.fields().len());
    for field in original_schema.fields() {
        if field.name() == pk_name {
            columns.push(Arc::clone(&pk_array));
        } else {
            columns.push(Arc::clone(&score_array));
        }
    }
    let batch = RecordBatch::try_new(Arc::clone(original_schema), columns)
        .map_err(|error| report!("failed to build index-only text batch: {error}"))?;
    let schema = Arc::clone(original_schema);
    let stream = RecordBatchStreamAdapter::new(
        schema,
        futures::stream::once(async move { Ok(batch) }),
    );
    Ok(Some(Box::pin(stream) as SendableRecordBatchStream))
}

#[cfg(test)]
mod tests {
    use crate::config::LakeSoulIOConfigBuilder;
    use crate::writer::SyncSendableMutableLakeSoulWriter;

    use super::*;
    use arrow::array::as_primitive_array;
    use arrow_array::{ArrayRef, Int64Array, StringArray};

    use rand::distr::SampleString;

    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::Relaxed;
    use std::sync::mpsc::sync_channel;
    use std::thread;
    use std::time::{Duration, Instant};
    use tokio::runtime::Builder;

    use arrow::datatypes::{DataType, Field, Schema, TimestampSecondType};
    use arrow::util::pretty::print_batches;

    use rand::Rng;

    #[test]
    fn fused_search_keeps_the_union_of_every_columns_candidates() {
        let first = vec![
            lakesoul_vector::IndexKey::new([1u8]),
            lakesoul_vector::IndexKey::new([2u8]),
            lakesoul_vector::IndexKey::new([3u8]),
        ];
        let second = vec![
            lakesoul_vector::IndexKey::new([3u8]),
            lakesoul_vector::IndexKey::new([4u8]),
        ];
        let union = union_keys(first.clone(), second.clone());
        assert_eq!(union.len(), 4);
        assert!(union.contains(&lakesoul_vector::IndexKey::new([1u8])));
        assert!(union.contains(&lakesoul_vector::IndexKey::new([4u8])));
        // Repeating an existing key must not duplicate the candidate row.
        assert_eq!(union_keys(first.clone(), first).len(), 3);
        // The first call (no previous candidates) is the normal append path.
        assert_eq!(union_keys(Vec::new(), second).len(), 2);
    }

    #[test]
    fn test_reader_local_blocked() -> Result<()> {
        let project_dir = std::env::current_dir()?;
        let reader_io_config = LakeSoulIOConfigBuilder::new()
            .with_files(vec![
                project_dir.join("../../integrations/native-io/lakesoul-io-java/src/test/resources/sample-data-files/part-00000-a9e77425-5fb4-456f-ba52-f821123bd193-c000.snappy.parquet").into_os_string().into_string().unwrap(),
                project_dir.join("../../integrations/native-io/lakesoul-io-java/src/test/resources/sample-data-files/part-00000-a9e77425-5fb4-456f-ba52-f821123bd193-c000.snappy.vortex").into_os_string().into_string().unwrap()
            ])
            .with_thread_num(2)
            .with_batch_size(11)
            .with_primary_keys(vec!["id".to_string()])
            .with_schema(Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
            ])))
            .build();
        let runtime = Builder::new_multi_thread()
            .worker_threads(reader_io_config.thread_num)
            .build()
            .unwrap();
        let reader = LakeSoulReader::new(reader_io_config)?;
        let mut reader = SyncSendableMutableLakeSoulReader::new(reader, runtime);
        reader.start_blocked()?;
        let mut rng = rand::rng();
        loop {
            let (tx, rx) = sync_channel(1);
            let start = Instant::now();
            let f = move |rb: Option<Result<RecordBatch>>| match rb {
                None => tx.send(true).unwrap(),
                Some(rb) => {
                    thread::sleep(Duration::from_millis(200));
                    let _ = print_batches(&[rb.as_ref().unwrap().clone()]);

                    println!("time cost: {:?} ms", start.elapsed().as_millis()); // ms
                    tx.send(false).unwrap();
                }
            };
            thread::sleep(Duration::from_millis(rng.random_range(600..1200)));

            reader.next_rb_callback(Box::new(f));
            let done = rx.recv().unwrap();
            if done {
                break;
            }
        }
        Ok(())
    }

    #[test]
    fn test_reader_partition() -> Result<()> {
        let project_dir = std::env::current_dir()?;
        let reader_io_config = LakeSoulIOConfigBuilder::new()
            .with_files(vec![
                project_dir.join("../../integrations/native-io/lakesoul-io-java/src/test/resources/sample-data-files/part-00000-a9e77425-5fb4-456f-ba52-f821123bd193-c000.snappy.parquet").into_os_string().into_string().unwrap(),
                    project_dir.join("../../integrations/native-io/lakesoul-io-java/src/test/resources/sample-data-files/part-00000-a9e77425-5fb4-456f-ba52-f821123bd193-c000.snappy.vortex").into_os_string().into_string().unwrap()
            ])
            .with_thread_num(1)
            .with_batch_size(8192)
            .build();
        let runtime = Builder::new_multi_thread()
            .worker_threads(reader_io_config.thread_num)
            .build()
            .unwrap();
        let reader = LakeSoulReader::new(reader_io_config)?;
        let mut reader = SyncSendableMutableLakeSoulReader::new(reader, runtime);
        reader.start_blocked()?;
        let row_cnt = Arc::new(AtomicUsize::new(0));
        loop {
            let (tx, rx) = sync_channel(1);
            let cnt = Arc::clone(&row_cnt);
            let f = move |rb: Option<Result<RecordBatch>>| match rb {
                None => tx.send(true).unwrap(),
                Some(rb) => {
                    let rb = rb.unwrap();
                    let num_rows = rb.num_rows();
                    cnt.fetch_add(num_rows, Relaxed);
                    tx.send(false).unwrap();
                }
            };
            reader.next_rb_callback(Box::new(f));
            let done = rx.recv().unwrap();
            if done {
                break;
            }
        }
        assert_eq!(row_cnt.load(Relaxed), 2000);
        Ok(())
    }

    #[tokio::test]
    async fn test_as_primitive_array_timestamp_second_type() -> Result<()> {
        use arrow_array::{Array, TimestampSecondArray};
        use std::sync::Arc;

        // 创建一个 TimestampSecondArray
        let data = vec![Some(1627846260), Some(1627846261), None, Some(1627846263)];
        let array = Arc::new(TimestampSecondArray::from(data)) as ArrayRef;

        // 调用 as_primitive_array::<TimestampSecondType>(&array)
        let primitive_array = as_primitive_array::<TimestampSecondType>(&array);

        // 验证结果
        assert_eq!(primitive_array.value(0), 1627846260);
        assert_eq!(primitive_array.value(1), 1627846261);
        assert!(primitive_array.is_null(2));
        assert_eq!(primitive_array.value(3), 1627846263);
        Ok(())
    }

    #[test]
    fn test_primary_key_generator() -> Result<()> {
        let mut generator = LinearPKGenerator::new(2, 3);
        assert_eq!(generator.next_pk(), 3); // x=0: 2*0 + 3
        assert_eq!(generator.next_pk(), 5); // x=1: 2*1 + 3
        assert_eq!(generator.next_pk(), 7); // x=2: 2*2 + 3
        Ok(())
    }

    struct LinearPKGenerator {
        a: i64,
        b: i64,
        current: i64,
    }

    impl LinearPKGenerator {
        fn new(a: i64, b: i64) -> Self {
            LinearPKGenerator { a, b, current: 0 }
        }

        fn next_pk(&mut self) -> i64 {
            let pk = self.a * self.current + self.b;
            self.current += 1;
            pk
        }
    }

    fn create_batch(
        num_columns: usize,
        num_rows: usize,
        str_len: usize,
        pk_generator: &mut Option<LinearPKGenerator>,
    ) -> RecordBatch {
        let mut rng = rand::rng();
        let mut len_rng = rand::rng();
        let mut iter = vec![];
        if let Some(generator) = pk_generator {
            let pk_iter = (0..num_rows).map(|_| generator.next_pk());
            iter.push((
                "pk".to_string(),
                Arc::new(Int64Array::from_iter_values(pk_iter)) as ArrayRef,
                true,
            ));
        }
        for i in 0..num_columns {
            iter.push((
                format!("col_{}", i),
                Arc::new(StringArray::from(
                    (0..num_rows)
                        .map(|_| {
                            rand::distr::Alphanumeric.sample_string(
                                &mut rng,
                                len_rng.random_range(str_len..str_len * 3),
                            )
                        })
                        .collect::<Vec<_>>(),
                )) as ArrayRef,
                true,
            ));
        }
        RecordBatch::try_from_iter_with_nullable(iter).unwrap()
    }

    fn create_schema(num_columns: usize, with_pk: bool) -> Schema {
        let mut fields = vec![];
        if with_pk {
            fields.push(Field::new("pk", DataType::Int64, true));
        }
        for i in 0..num_columns {
            fields.push(Field::new(format!("col_{}", i), DataType::Utf8, true));
        }
        Schema::new(fields)
    }

    #[test]
    #[ignore]
    fn profiling_2ways_merge_on_read() -> Result<()> {
        let num_batch = 10;
        let num_rows = 1000;
        let num_columns = 100;
        let str_len = 4;
        let _temp_dir = tempfile::tempdir()?.keep();
        let temp_dir = std::env::current_dir()?.join("temp_dir");
        let with_pk = true;
        let to_write_schema = create_schema(num_columns, with_pk);

        for i in 0..2 {
            let mut generator = if with_pk {
                Some(LinearPKGenerator::new(i + 2, 0))
            } else {
                None
            };
            let to_write = create_batch(num_columns, num_rows, str_len, &mut generator);
            let path = temp_dir
                .clone()
                .join(format!("test{}.parquet", i))
                .into_os_string()
                .into_string()
                .unwrap();
            let writer_conf = LakeSoulIOConfigBuilder::new()
                .with_files(vec![path.clone()])
                // .with_prefix(tempfile::tempdir()?.into_path().into_os_string().into_string().unwrap())
                .with_thread_num(2)
                .with_batch_size(num_rows)
                // .with_max_row_group_size(2000)
                // .with_max_row_group_num_values(4_00_000)
                .with_schema(to_write.schema())
                .with_primary_keys(vec!["pk".to_string()])
                // .with_aux_sort_column("col2".to_string())
                // .with_option(OPTION_KEY_MEM_LIMIT, format!("{}", 1024 * 1024 * 48))
                // .set_dynamic_partition(true)
                .with_hash_bucket_num("4".to_string())
                // .with_max_file_size(1024 * 1024 * 32)
                .build();
            let io_session = Arc::new(LakeSoulIOSession::try_new(writer_conf)?);

            let mut writer = SyncSendableMutableLakeSoulWriter::try_new(
                io_session.clone(),
                Builder::new_multi_thread().enable_all().build().unwrap(),
            )?;

            let _start = Instant::now();
            for _ in 0..num_batch {
                let once_start = Instant::now();
                writer.write_batch(create_batch(
                    num_columns,
                    num_rows,
                    str_len,
                    &mut generator,
                ))?;
                println!(
                    "write batch once cost: {}",
                    once_start.elapsed().as_millis()
                );
            }
            let _flush_start = Instant::now();
            writer.flush_and_close()?;
        }

        let reader_conf = LakeSoulIOConfigBuilder::new()
            .with_files(
                (0..2)
                    .map(|i| {
                        temp_dir
                            .join(format!("test{}.parquet", i))
                            .into_os_string()
                            .into_string()
                            .unwrap()
                    })
                    .collect::<Vec<_>>(),
            )
            .with_thread_num(2)
            .with_batch_size(num_rows)
            .with_schema(Arc::new(to_write_schema))
            .with_primary_keys(vec!["pk".to_string()])
            .build();

        let runtime = Builder::new_multi_thread().enable_all().build().unwrap();
        let lakesoul_reader = LakeSoulReader::new(reader_conf)?;
        let mut reader = SyncSendableMutableLakeSoulReader::new(lakesoul_reader, runtime);
        let _ = reader.start_blocked();
        let start = Instant::now();
        while let Some(rb) = reader.next_rb_blocked() {
            dbg!(&rb.unwrap().num_rows());
        }
        println!("time cost: {:?}ms", start.elapsed().as_millis()); // ms
        Ok(())
    }
}

#[cfg(test)]
mod prefetch_tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion_common::DataFusionError;
    use datafusion_execution::SendableRecordBatchStream;
    use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
    use futures::StreamExt;
    use futures::stream;

    use super::maybe_prefetch;

    fn batch(values: &[i32]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            false,
        )]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(values.to_vec())) as ArrayRef],
        )
        .unwrap()
    }

    fn stream_of(
        items: Vec<Result<RecordBatch, DataFusionError>>,
    ) -> SendableRecordBatchStream {
        let schema = batch(&[]).schema();
        Box::pin(RecordBatchStreamAdapter::new(
            schema,
            stream::iter(items).boxed(),
        ))
    }

    #[tokio::test]
    async fn prefetch_preserves_order_and_errors() {
        let error = DataFusionError::Execution("boom".to_string());
        let mut stream = maybe_prefetch(
            stream_of(vec![Ok(batch(&[1])), Err(error), Ok(batch(&[2, 3]))]),
            2,
        );

        let mut seen = Vec::new();
        while let Some(item) = stream.next().await {
            seen.push(item);
        }

        assert_eq!(seen.len(), 3);
        assert_eq!(seen[0].as_ref().unwrap().num_rows(), 1);
        assert!(seen[1].is_err());
        assert_eq!(seen[2].as_ref().unwrap().num_rows(), 2);
    }

    #[tokio::test]
    async fn prefetch_size_one_passes_through() {
        let mut stream = maybe_prefetch(stream_of(vec![Ok(batch(&[7]))]), 1);

        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(first.num_rows(), 1);
        assert!(stream.next().await.is_none());
    }
}

#[cfg(test)]
mod checked_vector_pin_tests {
    use super::*;
    use crate::config::LakeSoulIOConfigBuilder;
    use crate::index::IndexLease;
    use arrow_schema::Schema;

    fn pin() -> (
        Arc<IndexLease>,
        tokio::sync::watch::Sender<bool>,
        std::sync::Weak<()>,
    ) {
        let owner = Arc::new(());
        let weak = Arc::downgrade(&owner);
        let (failed, rx) = tokio::sync::watch::channel(false);
        let validate = rx.clone();
        let lease = IndexLease::new_checked(
            owner,
            move || {
                if *validate.borrow() {
                    bail!("test vector pin was lost")
                }
                Ok(())
            },
            move || {
                let mut rx = rx.clone();
                async move {
                    loop {
                        if *rx.borrow() {
                            break;
                        }
                        if rx.changed().await.is_err() {
                            break;
                        }
                    }
                }
            },
        );
        (Arc::new(lease), failed, weak)
    }

    #[test]
    fn unchecked_and_text_only_readers_have_no_vector_hook() {
        let legacy = Arc::new(IndexLease::new(()));
        assert!(!legacy.is_checked());
        assert!(legacy.ensure_valid().is_ok());
        let (checked, _, _) = pin();
        let config = LakeSoulIOConfigBuilder::new()
            .with_index_leases(vec![legacy, checked])
            .with_option("text_search_column", "text")
            .with_option("text_search_query", "hello")
            .build();
        let requests = parse_search_requests(&config);
        assert!(checked_vector_pins(&config, &requests).is_empty());
    }

    #[test]
    fn checked_pins_follow_native_vector_request_selection() {
        let (pin, _, _) = pin();
        for (raw, has_vector) in [
            ("invalid json", false),
            (r#"[{"column":"vec"}]"#, false),
            ("[]", false),
            (r#"[{"column":"vec","query":"1,2"}]"#, true),
        ] {
            let builder = LakeSoulIOConfigBuilder::new()
                .with_option("vector_search_requests", raw)
                .with_option("text_search_column", "body")
                .with_option("text_search_query", "fox");
            let unchecked = builder
                .clone()
                .with_index_leases(vec![Arc::new(IndexLease::new(()))])
                .build();
            let requests = parse_search_requests(&unchecked);
            assert!(checked_vector_pins(&unchecked, &requests).is_empty());

            let checked = builder.with_index_leases(vec![Arc::clone(&pin)]).build();
            let pins = checked_vector_pins(&checked, &requests);
            assert_eq!(pins.len(), usize::from(has_vector), "{raw}");
            if has_vector {
                assert!(Arc::ptr_eq(&pins[0], &pin));
            }
        }
    }

    #[tokio::test]
    async fn pending_vector_search_observes_pin_cancellation() {
        let (pin, failed, _) = pin();
        let (started, ready) = tokio::sync::oneshot::channel();
        let search = tokio::spawn(async move {
            let _ = started.send(());
            with_checked_vector_pins(&[pin], std::future::pending::<Result<()>>()).await
        });
        ready.await.unwrap();
        tokio::task::yield_now().await;
        failed.send_replace(true);
        let error = tokio::time::timeout(std::time::Duration::from_secs(2), search)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("test vector pin was lost"));
    }

    #[tokio::test]
    async fn detached_vector_stream_holds_pin_and_rejects_cancelled_results() {
        let (pin, failed, weak) = pin();
        let schema = Arc::new(Schema::empty());
        let input =
            futures::stream::iter(vec![Ok(RecordBatch::new_empty(Arc::clone(&schema)))])
                .chain(futures::stream::pending());
        let input = Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), input));
        let output = checked_vector_stream(input, vec![Arc::clone(&pin)], 1);
        let session =
            LakeSoulIOSession::try_new(LakeSoulIOConfigBuilder::new().build()).unwrap();
        let mut reader = LakeSoulReader {
            io_session: session,
            stream: Some(output),
            schema: Some(schema),
        };
        let mut detached = reader.stream().unwrap();
        drop(reader);
        drop(pin);
        assert!(
            weak.upgrade().is_some(),
            "detaching must not release the pin"
        );
        assert!(detached.next().await.unwrap().is_ok());
        failed.send_replace(true);
        let error = detached.next().await.unwrap().unwrap_err();
        assert!(error.to_string().contains("test vector pin was lost"));
        assert!(detached.next().await.is_none());
        drop(detached);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while weak.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn early_close_wakes_pending_source_and_releases_pin_on_live_runtime() {
        use std::sync::atomic::{AtomicBool, Ordering};
        struct SourceDropped(Arc<AtomicBool>);
        impl Drop for SourceDropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        struct PinDropped {
            source_done: Arc<AtomicBool>,
            released: Option<tokio::sync::oneshot::Sender<(bool, bool)>>,
        }
        impl Drop for PinDropped {
            fn drop(&mut self) {
                if let Some(released) = self.released.take() {
                    let _ = released.send((
                        tokio::runtime::Handle::try_current().is_ok(),
                        self.source_done.load(Ordering::Acquire),
                    ));
                }
            }
        }
        for capacity in [0, 1, 3] {
            let source_done = Arc::new(AtomicBool::new(false));
            let (released, observed) = tokio::sync::oneshot::channel();
            let pin = Arc::new(IndexLease::new_checked(
                PinDropped {
                    source_done: Arc::clone(&source_done),
                    released: Some(released),
                },
                || Ok(()),
                std::future::pending::<()>,
            ));
            let (pull_started, pulling) = tokio::sync::oneshot::channel();
            let schema = Arc::new(Schema::empty());
            let source = async_stream::stream! {
                let _drop = SourceDropped(source_done);
                yield Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
                let _ = pull_started.send(());
                std::future::pending::<()>().await;
            };
            let input = Box::pin(RecordBatchStreamAdapter::new(schema, source));
            let mut output =
                checked_vector_stream(input, vec![Arc::clone(&pin)], capacity);
            drop(pin);
            assert!(output.next().await.unwrap().is_ok());
            pulling.await.unwrap();
            // Arrow's release callback runs on a foreign thread with no Tokio
            // handle; source work must still cancel and drain without a new row.
            std::thread::spawn(move || {
                assert!(tokio::runtime::Handle::try_current().is_err());
                drop(output);
            })
            .join()
            .unwrap();
            let (live_runtime, source_drained) =
                tokio::time::timeout(std::time::Duration::from_secs(2), observed)
                    .await
                    .unwrap()
                    .unwrap();
            assert!(
                source_drained,
                "pins must survive until owned source teardown"
            );
            assert!(
                live_runtime,
                "pin release must be able to schedule metadata cleanup"
            );
        }
    }
}

#[cfg(test)]
mod blob_materializer_tests {
    use std::sync::Arc;

    use arrow_array::BinaryArray;
    use arrow_schema::{DataType, Field, Schema};
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;

    use super::*;
    use crate::blob::{PackBuffer, tagged_external, tagged_inline};

    fn materializer(columns: &[&str]) -> BlobMaterializer {
        BlobMaterializer {
            columns: columns.iter().map(|column| column.to_string()).collect(),
            runtime_env: RuntimeEnvBuilder::new().build_arc().unwrap(),
            cache: moka::future::Cache::builder().max_capacity(16).build(),
        }
    }

    fn frame_batch(values: Vec<Option<Vec<u8>>>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "frame",
            DataType::Binary,
            true,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(BinaryArray::from_iter(values))])
            .unwrap()
    }

    fn pack_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "lakesoul-blob-{}-{}",
            name,
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn decodes_inline_external_and_nulls() {
        let dir = pack_dir("ok");
        let pack = dir.join("data.parquet.frame.blob");
        let mut buffer = PackBuffer::default();
        let (offset, length, crc) = buffer.append(b"external-payload").unwrap();
        std::fs::write(&pack, buffer.data()).unwrap();
        let pack_url = format!("file://{}", pack.display());

        let decoded = materializer(&["frame"])
            .decode_batch(frame_batch(vec![
                Some(tagged_inline(b"raw")),
                Some(tagged_external(&pack_url, offset, length, crc)),
                None,
            ]))
            .await
            .unwrap();
        let values = decoded.column(0).as_binary::<i32>();
        assert_eq!(values.value(0), b"raw");
        assert_eq!(values.value(1), b"external-payload");
        assert!(values.is_null(2));
    }

    #[tokio::test]
    async fn rejects_missing_or_corrupt_packs() {
        let dir = pack_dir("bad");
        let missing = dir.join("missing.parquet.frame.blob");
        let missing_url = format!("file://{}", missing.display());
        let external = tagged_external(&missing_url, 0, 3, 0);
        assert!(
            materializer(&["frame"])
                .decode_batch(frame_batch(vec![Some(external)]))
                .await
                .is_err()
        );

        let pack = dir.join("corrupt.parquet.frame.blob");
        let mut buffer = PackBuffer::default();
        let (offset, length, crc) = buffer.append(b"expected").unwrap();
        std::fs::write(&pack, b"tampered").unwrap();
        let corrupt_url = format!("file://{}", pack.display());
        let external = tagged_external(&corrupt_url, offset, length, crc);
        assert!(
            materializer(&["frame"])
                .decode_batch(frame_batch(vec![Some(external)]))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn ignores_unconfigured_columns() {
        let decoded = materializer(&["absent"])
            .decode_batch(frame_batch(vec![Some(b"untouched".to_vec())]))
            .await
            .unwrap();
        assert_eq!(decoded.column(0).as_binary::<i32>().value(0), b"untouched");
    }
}
