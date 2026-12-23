// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Physical execution plan that reads text-index candidates for a table.
//!
//! Produced by [`LakeSoulTableProvider::scan`] when the logical plan carries
//! the text-search marker (see
//! [`TextSearchPushdownRule`](crate::planner::text_search_rule::TextSearchPushdownRule)).
//! Each partition/bucket is read through the native [`LakeSoulReader`]
//! configured with the `text_search_*` options, so the reader searches that
//! bucket's Tantivy splits and returns candidate rows.  The exact
//! `text_match` predicate above the scan removes stale candidates, and the
//! `Limit` trims the result.

use lakesoul_common::misc::SecretMap;
use std::fmt::Formatter;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::LexOrdering;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
    metrics::{ExecutionPlanMetricsSet, MetricsSet},
    stream::RecordBatchStreamAdapter,
};
use rootcause::compat::boxed_error::IntoBoxedError;

use lakesoul_common::IndexKind;
use lakesoul_io::config::{
    LakeSoulIOConfig, LakeSoulIOConfigBuilder, OPTION_KEY_FILE_FILTER_PUSHDOWN,
    OPTION_KEY_TEXT_SEARCH_COLUMN, OPTION_KEY_TEXT_SEARCH_EXPECTED_POSITIONS,
    OPTION_KEY_TEXT_SEARCH_EXPECTED_STORED, OPTION_KEY_TEXT_SEARCH_EXPECTED_TOKENIZER,
    OPTION_KEY_TEXT_SEARCH_INDEX_ONLY, OPTION_KEY_TEXT_SEARCH_QUERY,
    OPTION_KEY_TEXT_SEARCH_SCORES, OPTION_KEY_TEXT_SEARCH_TOP_K,
    OPTION_KEY_TEXT_SEARCH_VERIFY,
};
use lakesoul_io::execution_trace::instrument_record_batch_stream;
use lakesoul_io::index::IndexLease;
use lakesoul_io::index::commit::ResolvedIndex;
use lakesoul_io::reader::{LakeSoulReader, SyncSendableMutableLakeSoulReader};
use lakesoul_io::text::verify::TEXT_SCORE_FIELD;
use lakesoul_metadata::index_catalog::IndexCatalog;
use lakesoul_text::{TextIndexConfig, TextSplitEntry};

use super::vector_search_exec::{
    derive_prefix, file_uri, lease_owner, lease_ttl, scalar_to_string,
};
use crate::udf::text_search_marker::TextSearchRequest;

/// Execution plan for the text-index candidate scan.
#[derive(Debug)]
pub struct LakeSoulTextSearchExec {
    /// Output schema: the scan projection (may include materialised partition
    /// columns).
    schema: SchemaRef,
    /// File columns (partition columns excluded).
    file_schema: SchemaRef,
    /// (name, type) of the range partition columns.
    partition_cols: Vec<(String, DataType)>,
    /// One group of files (one partition/bucket) per partition of the scan.
    file_groups: Vec<Vec<PartitionedFile>>,
    /// Values of the partition columns for each file group.
    partition_values: Vec<Vec<ScalarValue>>,
    /// Object store URL used to reconstruct reader file URIs.
    object_store_url: ObjectStoreUrl,
    /// Primary key columns (the text index returns primary key ids).
    primary_keys: Vec<String>,
    /// Object store configuration options (e.g. S3 credentials).
    object_store_options: SecretMap,
    /// CDC change column; when set, delete tombstones are dropped after the
    /// merge-on-read merge.
    cdc_column: String,
    /// Analyzer configuration recovered from the table property.
    config: TextIndexConfig,
    /// Text search parameters.
    text_search: TextSearchRequest,
    /// Catalog used to resolve index commits and hold reader leases.
    catalog: IndexCatalog<TextSplitEntry>,
    /// Runtime metrics.
    metrics: ExecutionPlanMetricsSet,
    /// Plan properties.
    properties: Arc<PlanProperties>,
}

impl LakeSoulTextSearchExec {
    /// Create a new text-search scan plan.
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        schema: SchemaRef,
        file_schema: SchemaRef,
        partition_cols: Vec<(String, DataType)>,
        file_groups: Vec<Vec<PartitionedFile>>,
        partition_values: Vec<Vec<ScalarValue>>,
        object_store_url: ObjectStoreUrl,
        primary_keys: Vec<String>,
        object_store_options: SecretMap,
        cdc_column: String,
        config: TextIndexConfig,
        text_search: TextSearchRequest,
        catalog: IndexCatalog<TextSplitEntry>,
    ) -> DFResult<Self> {
        Ok(Self {
            schema: Arc::clone(&schema),
            file_schema,
            partition_cols,
            file_groups,
            partition_values,
            object_store_url,
            primary_keys,
            object_store_options,
            cdc_column,
            config,
            text_search,
            catalog,
            metrics: ExecutionPlanMetricsSet::new(),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        })
    }

    /// Build the native reader configuration for one file group.
    async fn reader_config(
        &self,
        files: &[PartitionedFile],
        partition_values: &[ScalarValue],
    ) -> DFResult<LakeSoulIOConfig> {
        let file_uris = files
            .iter()
            .map(|f| file_uri(&self.object_store_url, &f.object_meta.location))
            .collect::<Vec<_>>();
        let first = file_uris.first().cloned().ok_or_else(|| {
            DataFusionError::Internal("empty text-search file group".into())
        })?;

        let table_prefix = derive_prefix(&first);
        let index_prefixes = lakesoul_io::index::prefix::derive_index_prefixes(
            &file_uris,
            &table_prefix,
            IndexKind::Text,
            &self.config.column_name,
        );
        let mut resolved_shards = Vec::with_capacity(index_prefixes.len());
        let mut leases = Vec::with_capacity(index_prefixes.len());
        // When the query asks only for the primary key and/or the internal
        // score, use the same narrowed reader schema for every bucket so
        // index-only and verified buckets produce concat-compatible batches.
        // The fast path only ever projects PK/score columns; partitioned scans
        // may project partition columns that the reader materialises, so they
        // stay on the verified path for now.
        let ordered_reader_schema = if self.partition_cols.is_empty()
            && (self.text_search.order_by || self.text_search.expose_score)
        {
            index_only_reader_schema(&self.schema, &self.primary_keys)
        } else {
            None
        };
        // Narrow, exact-cover fast path: only PK/score projections, one split
        // covering every active file of this bucket, no pending mutations, and
        // a CDC-visible build when the table has a CDC column. Then the index
        // rows are exactly the visible rows at this file snapshot and the
        // reader can skip row reads and verification.
        let mut index_only_eligible = self.partition_cols.is_empty()
            && self.text_search.order_by
            && self.primary_keys.len() == 1
            && ordered_reader_schema.is_some();
        for (index_prefix, _bucket) in index_prefixes {
            let view =
                self.catalog
                    .resolve_cached(&index_prefix)
                    .await
                    .map_err(|error| {
                        DataFusionError::External(
                            rootcause::report!(
                                "failed to resolve text index at '{}': {}",
                                index_prefix,
                                error
                            )
                            .into_boxed_error(),
                        )
                    })?;
            let Some(view) = view else {
                index_only_eligible = false;
                continue;
            };
            if index_only_eligible {
                let same_config = serde_json::from_slice::<TextIndexConfig>(&view.header)
                    .ok()
                    .is_some_and(|header| header == self.config);
                let cdc_column =
                    (!self.cdc_column.is_empty()).then_some(self.cdc_column.as_str());
                let exact_cover = view.segments.len() == 1
                    && view.segments[0].covers_exactly_for(&file_uris, cdc_column);
                // Text commits are split-based today, but keep the fast path
                // conservative: mutation semantics require verification.
                let no_mutations =
                    view.mutation_head.is_none() && view.mutation_records == 0;
                index_only_eligible = same_config && exact_cover && no_mutations;
            }
            if !lakesoul_io::index::cache::is_loaded(
                IndexKind::Text,
                index_prefix.trim_end_matches('/'),
                view.commit_id,
            )
            .await
            {
                let lease = self
                    .catalog
                    .acquire_lease(&index_prefix, lease_ttl(), &lease_owner())
                    .await
                    .map_err(|error| {
                        DataFusionError::External(
                            rootcause::report!(
                                "failed to lease text index at '{}': {}",
                                index_prefix,
                                error
                            )
                            .into_boxed_error(),
                        )
                    })?;
                if let Some(handle) = lease {
                    leases.push(Arc::new(IndexLease::new(handle)));
                }
            }
            let segments = serde_json::to_value(&view.segments).map_err(|error| {
                DataFusionError::External(
                    rootcause::report!(
                        "failed to serialize text index splits: {}",
                        error
                    )
                    .into_boxed_error(),
                )
            })?;
            resolved_shards.push(ResolvedIndex {
                kind: IndexKind::Text,
                index_prefix,
                commit_id: view.commit_id,
                generation: view.generation,
                version: view.version,
                header: view.header,
                segments,
                mutation_head: view.mutation_head,
                mutation_records: view.mutation_records,
            });
        }

        index_only_eligible &= resolved_shards.len() == 1;
        let mut reader_schema =
            ordered_reader_schema.unwrap_or_else(|| Arc::clone(&self.file_schema));
        if !self.partition_cols.is_empty() {
            // Partition columns are not stored in the data files. The native
            // reader materialises them from `range_partitions` and
            // `default_column_value`, so they must be part of the target
            // schema it is handed. Without this, partitioned text queries
            // failed above the scan with "Unable to get field named <column>".
            let mut fields: Vec<Field> = reader_schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect();
            for (name, data_type) in &self.partition_cols {
                if reader_schema.field_with_name(name).is_err() {
                    fields.push(Field::new(name, data_type.clone(), true));
                }
            }
            reader_schema = Arc::new(Schema::new_with_metadata(
                fields,
                reader_schema.metadata().clone(),
            ));
        }
        let mut builder = LakeSoulIOConfigBuilder::default()
            .with_files(file_uris)
            .with_primary_keys(self.primary_keys.clone())
            .with_schema(reader_schema)
            .with_prefix(derive_prefix(&first))
            .with_option(OPTION_KEY_FILE_FILTER_PUSHDOWN, "true");
        if index_only_eligible {
            builder = builder
                .with_option(OPTION_KEY_TEXT_SEARCH_INDEX_ONLY, "true")
                .with_option(
                    OPTION_KEY_TEXT_SEARCH_EXPECTED_TOKENIZER,
                    self.config.tokenizer.clone(),
                )
                .with_option(
                    OPTION_KEY_TEXT_SEARCH_EXPECTED_POSITIONS,
                    self.config.with_positions.to_string(),
                )
                .with_option(
                    OPTION_KEY_TEXT_SEARCH_EXPECTED_STORED,
                    self.config.stored.to_string(),
                );
        }
        if !self.cdc_column.is_empty() {
            builder = builder.with_option(
                lakesoul_io::config::OPTION_KEY_CDC_COLUMN,
                self.cdc_column.clone(),
            );
        }

        if !self.partition_cols.is_empty() {
            let partition_schema = Arc::new(Schema::new(
                self.partition_cols
                    .iter()
                    .map(|(name, ty)| {
                        arrow::datatypes::Field::new(name, ty.clone(), true)
                    })
                    .collect::<Vec<_>>(),
            ));
            // The native reader derives its partition schema from the
            // range-partition list and then fills the values from
            // `default_column_value`. Registering only the partition schema
            // left that list empty, so the reader stripped the partition
            // columns and partitioned text scans failed the projection with
            // `Unable to get field named <partition>`.
            builder = builder
                .with_range_partitions(
                    self.partition_cols
                        .iter()
                        .map(|(name, _)| name.clone())
                        .collect(),
                )
                .with_partition_schema(partition_schema);
            for ((name, _), value) in self.partition_cols.iter().zip(partition_values) {
                builder = builder
                    .with_default_column_value(name.clone(), scalar_to_string(value));
            }
        }

        let mut has_path_style_config = false;
        for (k, v) in &self.object_store_options {
            if k == "fs.s3a.path.style.access" {
                has_path_style_config = true;
            }
            builder = builder.with_object_store_option(k.clone(), v.clone());
        }
        if !has_path_style_config {
            builder = builder.with_object_store_option(
                "fs.s3a.path.style.access".to_string(),
                "true".to_string(),
            );
        }

        builder = builder
            .with_resolved_index_shards(resolved_shards)
            .with_index_leases(leases)
            .with_option(
                OPTION_KEY_TEXT_SEARCH_COLUMN,
                self.text_search.column.clone(),
            )
            .with_option(OPTION_KEY_TEXT_SEARCH_QUERY, self.text_search.query.clone())
            // Fetch extra candidates so the exact predicate above and the
            // final LIMIT have margin against stale index entries.
            .with_option(
                OPTION_KEY_TEXT_SEARCH_TOP_K,
                self.text_search
                    .top_k
                    .saturating_mul(10)
                    .max(100)
                    .to_string(),
            );
        if self.text_search.order_by || self.text_search.expose_score {
            // Relevance ordering and score projection need the BM25 score of
            // every verified row; requesting scores also enables the
            // verification pass.
            builder = builder.with_option(OPTION_KEY_TEXT_SEARCH_SCORES, "true");
        } else {
            // The exact `text_match` predicate above the scan verifies, so
            // the reader's own pass is redundant here.
            builder = builder.with_option(OPTION_KEY_TEXT_SEARCH_VERIFY, "false");
        }
        Ok(builder.build())
    }
}

impl ExecutionPlanProperties for LakeSoulTextSearchExec {
    fn output_partitioning(&self) -> &Partitioning {
        &Partitioning::UnknownPartitioning(1)
    }

    fn output_ordering(&self) -> Option<&LexOrdering> {
        None
    }

    fn boundedness(&self) -> Boundedness {
        Boundedness::Bounded
    }

    fn pipeline_behavior(&self) -> EmissionType {
        EmissionType::Incremental
    }

    fn equivalence_properties(&self) -> &EquivalenceProperties {
        self.properties.equivalence_properties()
    }
}

impl LakeSoulTextSearchExec {
    /// The search parameters carried by this scan.
    pub fn text_search(&self) -> &TextSearchRequest {
        &self.text_search
    }

    /// A copy of this scan whose output schema appends the internal BM25
    /// score column.  The physical score-projection rule calls this to serve
    /// `SELECT text_score(column, query)`; the copy requests scores from the
    /// reader, which also enables the exact verification pass.
    pub fn with_exposed_score(&self) -> DFResult<Arc<dyn ExecutionPlan>> {
        let mut fields: Vec<Arc<Field>> = self.schema.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new(
            TEXT_SCORE_FIELD,
            DataType::Float32,
            true,
        )));
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            self.schema.metadata().clone(),
        ));
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let mut text_search = self.text_search.clone();
        text_search.expose_score = true;
        Ok(Arc::new(Self {
            schema,
            file_schema: Arc::clone(&self.file_schema),
            partition_cols: self.partition_cols.clone(),
            file_groups: self.file_groups.clone(),
            partition_values: self.partition_values.clone(),
            object_store_url: self.object_store_url.clone(),
            primary_keys: self.primary_keys.clone(),
            object_store_options: self.object_store_options.clone(),
            cdc_column: self.cdc_column.clone(),
            config: self.config.clone(),
            text_search,
            catalog: self.catalog.clone(),
            metrics: ExecutionPlanMetricsSet::new(),
            properties,
        }))
    }
}

impl ExecutionPlan for LakeSoulTextSearchExec {
    fn name(&self) -> &str {
        "LakeSoulTextSearchExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal(
                "LakeSoulTextSearchExec has no children".to_string(),
            ))
        }
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "LakeSoulTextSearchExec only supports 1 partition, got {partition}"
            )));
        }
        let span = info_span!(
            "text_search_execute",
            partition,
            column = %self.text_search.column,
            top_k = self.text_search.top_k,
            order_by = self.text_search.order_by,
            expose_score = self.text_search.expose_score,
            bucket_group_count = self.file_groups.len(),
            outcome = tracing::field::Empty,
            output_batches = tracing::field::Empty,
            output_rows = tracing::field::Empty,
            error = tracing::field::Empty,
        );
        let entered = span.enter();
        let profile = std::env::var_os("LAKESOUL_TEXT_SEARCH_PROFILE").is_some();

        let resolve_started = std::time::Instant::now();
        let mut configs = Vec::with_capacity(self.file_groups.len());
        for (group, values) in self.file_groups.iter().zip(&self.partition_values) {
            let config = match tokio::task::block_in_place(|| {
                lakesoul_io::session::GLOBAL_RUNTIME
                    .block_on(self.reader_config(group, values))
            }) {
                Ok(config) => config,
                Err(error) => {
                    // Earlier bucket configs may hold index leases; drop them
                    // with the process-wide runtime entered so release tasks
                    // survive this DataFusion session.
                    let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                    drop(configs);
                    return Err(error);
                }
            };
            configs.push(config);
        }
        let resolve_ms = resolve_started.elapsed().as_secs_f64() * 1000.0;
        let schema = Arc::clone(&self.schema);

        fn read_bucket(
            config: LakeSoulIOConfig,
        ) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
            let reader = LakeSoulReader::new(config)
                .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
            let mut sync_reader =
                SyncSendableMutableLakeSoulReader::new_with_global_runtime(reader);
            let result: DFResult<Vec<arrow::record_batch::RecordBatch>> = (|| {
                sync_reader
                    .start_blocked()
                    .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
                let mut batches = Vec::new();
                while let Some(batch) = sync_reader.next_rb_blocked() {
                    let batch = batch
                        .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
                    batches.push(batch);
                }
                Ok(batches)
            })(
            );
            // Drop the reader (and its text index leases) with the process-wide
            // runtime entered. The DataFusion session runtime may shut down
            // before fire-and-forget lease releases run, leaving lease rows
            // behind until TTL expiry.
            let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
            drop(sync_reader);
            result
        }

        let read_started = std::time::Instant::now();
        let batches = tokio::task::block_in_place(|| {
            if configs.len() == 1 {
                let config = configs.pop().expect("one config");
                return read_bucket(config);
            }
            std::thread::scope(|scope| {
                let handles: Vec<_> = configs
                    .into_iter()
                    .map(|config| {
                        let span = span.clone();
                        scope.spawn(move || {
                            let _entered = span.enter();
                            read_bucket(config)
                        })
                    })
                    .collect();
                let mut batches: Vec<arrow::record_batch::RecordBatch> = Vec::new();
                for handle in handles {
                    let mut bucket_batches = handle.join().map_err(|_| {
                        DataFusionError::Execution(
                            "text search bucket reader panicked".to_string(),
                        )
                    })??;
                    batches.append(&mut bucket_batches);
                }
                Ok::<_, DataFusionError>(batches)
            })
        })?;
        let read_ms = read_started.elapsed().as_secs_f64() * 1000.0;
        let input_batches = batches.len();
        let input_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        let sort_started = std::time::Instant::now();
        let batches = if self.text_search.order_by {
            order_by_score(batches, self.text_search.top_k, &schema, &self.primary_keys)?
        } else {
            project_batches(batches, &schema)?
        };
        let sort_ms = sort_started.elapsed().as_secs_f64() * 1000.0;
        let output_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        if profile {
            eprintln!(
                "text_search_exec buckets={} resolve_ms={:.3} read_ms={:.3} sort_ms={:.3} input_batches={} input_rows={} output_rows={}",
                self.file_groups.len(),
                resolve_ms,
                read_ms,
                sort_ms,
                input_batches,
                input_rows,
                output_rows
            );
        }
        let stream = futures::stream::iter(batches.into_iter().map(Ok));
        let stream = Box::pin(RecordBatchStreamAdapter::new(schema, stream))
            as SendableRecordBatchStream;
        drop(entered);
        Ok(instrument_record_batch_stream(stream, span, "text_search"))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

impl DisplayAs for LakeSoulTextSearchExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "LakeSoulTextSearchExec(column={}, query={:?}, top_k={}, order_by={})",
            self.text_search.column,
            self.text_search.query,
            self.text_search.top_k,
            self.text_search.order_by
        )
    }
}

/// Project non-ordered reader batches to the executor's visible schema.
fn project_batches(
    batches: Vec<arrow::record_batch::RecordBatch>,
    schema: &SchemaRef,
) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
    let mut projected = Vec::with_capacity(batches.len());
    for batch in batches {
        if batch.schema() == *schema {
            if batch.num_rows() > 0 {
                projected.push(batch);
            }
            continue;
        }
        let mut columns = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let index = batch.schema().index_of(field.name())?;
            columns.push(Arc::clone(batch.column(index)));
        }
        let batch =
            arrow::record_batch::RecordBatch::try_new(Arc::clone(schema), columns)?;
        if batch.num_rows() > 0 {
            projected.push(batch);
        }
    }
    Ok(projected)
}

/// The reader output schema for the index-only text fast path: the projected
/// PK column plus the internal score column used for ordering. Any other
/// requested column requires the normal row read.
fn index_only_reader_schema(
    exec_schema: &SchemaRef,
    primary_keys: &[String],
) -> Option<SchemaRef> {
    if primary_keys.len() != 1 {
        return None;
    }
    let pk = &primary_keys[0];
    let mut pk_seen = false;
    let mut score_seen = false;
    let mut fields: Vec<Field> = Vec::with_capacity(exec_schema.fields().len() + 1);
    for field in exec_schema.fields() {
        if field.name() == pk {
            if !matches!(field.data_type(), DataType::UInt64 | DataType::Int64) {
                return None;
            }
            pk_seen = true;
            fields.push(field.as_ref().clone());
        } else if field.name() == TEXT_SCORE_FIELD {
            if field.data_type() != &DataType::Float32 {
                return None;
            }
            score_seen = true;
            fields.push(field.as_ref().clone());
        } else {
            return None;
        }
    }
    if !pk_seen {
        return None;
    }
    if !score_seen {
        fields.push(Field::new(TEXT_SCORE_FIELD, DataType::Float32, true));
    }
    Some(Arc::new(Schema::new_with_metadata(
        fields,
        exec_schema.metadata().clone(),
    )))
}

/// Merge the per-bucket batches into one batch ordered by BM25 score and
/// truncated to the global `top_k`, then project to `output_schema` (which
/// drops the internal score column).
///
/// Ties are broken by the primary-key columns ascending (all of them, in
/// order) so the global top-k is deterministic and matches the Python ordered
/// scan's ranking.
fn order_by_score(
    batches: Vec<arrow::record_batch::RecordBatch>,
    top_k: usize,
    output_schema: &SchemaRef,
    primary_keys: &[String],
) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
    let batches: Vec<_> = batches
        .into_iter()
        .filter(|batch| batch.num_rows() > 0)
        .collect();
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let score_index =
        batches[0]
            .schema()
            .index_of(TEXT_SCORE_FIELD)
            .map_err(|error| {
                DataFusionError::Execution(format!(
                    "text search score column missing from the scan output: {error}"
                ))
            })?;
    let combined = arrow::compute::concat_batches(&batches[0].schema(), &batches)?;
    let mut sort_columns = vec![arrow::compute::SortColumn {
        values: Arc::clone(combined.column(score_index)),
        options: Some(arrow::compute::SortOptions {
            descending: true,
            nulls_first: false,
        }),
    }];
    for primary_key in primary_keys {
        if let Ok(pk_index) = combined.schema().index_of(primary_key) {
            sort_columns.push(arrow::compute::SortColumn {
                values: Arc::clone(combined.column(pk_index)),
                options: Some(arrow::compute::SortOptions {
                    descending: false,
                    nulls_first: false,
                }),
            });
        }
    }
    let indices = arrow::compute::lexsort_to_indices(&sort_columns, None)?;
    let limit = top_k.min(indices.len());
    let sorted = arrow::compute::take_record_batch(&combined, &indices.slice(0, limit))?;
    let mut columns = Vec::with_capacity(output_schema.fields().len());
    for field in output_schema.fields() {
        let index = sorted.schema().index_of(field.name())?;
        columns.push(Arc::clone(sorted.column(index)));
    }
    Ok(vec![arrow::record_batch::RecordBatch::try_new(
        Arc::clone(output_schema),
        columns,
    )?])
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float32Array, Int64Array, StringArray};
    use arrow::record_batch::RecordBatch;

    #[test]
    fn order_by_score_breaks_ties_by_all_primary_keys() {
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
            Field::new(TEXT_SCORE_FIELD, DataType::Float32, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&input_schema),
            vec![
                Arc::new(StringArray::from(vec!["b", "a", "a", "b"])),
                Arc::new(Int64Array::from(vec![2, 2, 1, 1])),
                Arc::new(Float32Array::from(vec![1.0, 1.0, 1.0, 1.0])),
            ],
        )
        .unwrap();
        let output_schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let sorted = order_by_score(
            vec![batch],
            4,
            &output_schema,
            &["tenant".to_string(), "id".to_string()],
        )
        .unwrap();
        let tenants = sorted[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let ids = sorted[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let rows: Vec<(&str, i64)> = (0..sorted[0].num_rows())
            .map(|index| (tenants.value(index), ids.value(index)))
            .collect();
        assert_eq!(rows, vec![("a", 1), ("a", 2), ("b", 1), ("b", 2)]);
    }
}
