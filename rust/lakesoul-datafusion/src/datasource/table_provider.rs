// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The [`datafusion::datasource::TableProvider`] implementation for LakeSoul table.

use std::collections::HashMap;
use std::env;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::datatypes::{DataType, Field, Schema, SchemaBuilder, SchemaRef};
use arrow::error::ArrowError;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::stats::Precision;
use datafusion::common::{Constraint, DFSchema, Statistics, ToDFSchema, project_schema};
use datafusion::datasource::TableProvider;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::{ListingOptions, ListingTableUrl, PartitionedFile};
use datafusion::datasource::physical_plan::{FileGroup, FileSinkConfig};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{
    CreateExternalTable, TableProviderFilterPushDown, TableType,
};
use datafusion::physical_expr::{PhysicalExpr, create_physical_expr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::prelude::{ident, lit};
use datafusion::scalar::ScalarValue;
use datafusion::{execution::context::SessionState, logical_expr::Expr};
use datafusion_datasource::file_sink_config::FileOutputMode;
use futures::StreamExt;
use futures::TryStreamExt;

use lakesoul_io::config::{
    DEFAULT_VECTOR_DATA_BLOCK_TARGET_BYTES, DEFAULT_VECTOR_ROW_BLOCK_SIZE,
    LakeSoulIOConfig,
};
use lakesoul_io::file_format::{LakeSoulFormatRegistry, compute_project_column_indices};
use lakesoul_io::physical_plan::{
    LakeSoulScanConfig, LakeSoulScanExec, MergeSource, ScanFile, ScanWorkUnit,
};
use lakesoul_io::vector::search::VectorShardIdentity;
use lakesoul_metadata::MetaDataClientRef;
use lakesoul_metadata::error::LakeSoulMetaDataError;
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_metadata::utils::qualify_path;
use lakesoul_metadata_proto::entity::{
    CommitOp, DataCommitInfo, FileOp, PartitionInfo, TableInfo,
};
use rootcause::compat::boxed_error::IntoBoxedError;
use rootcause::prelude::ResultExt;
use rootcause::report;

use crate::Result;
use crate::catalog::{
    LakeSoulProviderOptions, LakeSoulTableProperty, format_table_info_partitions,
    parse_table_info_partitions,
};
use crate::lakesoul_table::helpers::{
    case_fold_column_name, case_fold_table_name,
    create_io_config_builder_from_table_info, listing_partition_file_infos,
    listing_partition_info, parse_partitions_for_partition_desc, prune_partitions,
};
use lakesoul_common::ser::arrow_java::{
    schema_from_table_info_metadata, schema_to_metadata_parts,
};

use super::file_format::LakeSoulMetaDataFormat;
use crate::write_mode::UpdateUnsupported;

/// `CreateExternalTable` option naming the RBAC domain the new table is
/// created in; `public` when absent. A front end that enforces domains sets
/// it from the caller's identity. It is consumed here and never reaches the
/// table's IO options.
pub const DOMAIN_OPTION: &str = "lakesoul.domain";

/// `CreateExternalTable` option naming the logical owner of a new table. The
/// PostgreSQL front end sets it to the connecting user; when absent the
/// metadata insert falls back to `current_user`.
pub const CREATOR_OPTION: &str = "lakesoul.creator";

const SCAN_STRATEGY_TOTAL: &str = "lakesoul_table_scan_strategy_total";
const INDEX_PLANNING_TOTAL: &str = "lakesoul_index_planning_total";
const INDEX_FALLBACKS_TOTAL: &str = "lakesoul_index_fallbacks_total";

static DESCRIBE_METRICS: std::sync::Once = std::sync::Once::new();

fn describe_metrics() {
    DESCRIBE_METRICS.call_once(|| {
        metrics::describe_counter!(
            SCAN_STRATEGY_TOTAL,
            "Table scans grouped by the physical strategy chosen at planning time"
        );
        metrics::describe_counter!(
            INDEX_PLANNING_TOTAL,
            "Index pushdown planning outcomes grouped by index type"
        );
        metrics::describe_counter!(
            INDEX_FALLBACKS_TOTAL,
            "Index pushdown fallbacks grouped by index type and reason"
        );
    });
}

fn record_scan_strategy(strategy: &'static str) {
    describe_metrics();
    metrics::counter!(SCAN_STRATEGY_TOTAL, "strategy" => strategy).increment(1);
}

fn record_index_selected(index_type: &'static str) {
    describe_metrics();
    metrics::counter!(
        INDEX_PLANNING_TOTAL,
        "index_type" => index_type,
        "outcome" => "selected",
    )
    .increment(1);
}

fn record_index_fallback(index_type: &'static str, reason: &'static str) {
    describe_metrics();
    metrics::counter!(
        INDEX_FALLBACKS_TOTAL,
        "index_type" => index_type,
        "reason" => reason,
    )
    .increment(1);
}

/// Reads data from LakeSoul
///
/// # Features
///
/// 1. Merge schemas if the files have compatible but not identical schemas
///
/// 2. Hive-style partitioning support, where a path such as
///    `/files/date=1/1/2022/data.parquet` is injected as a `date` column.
///
/// 3. Projection pushdown for formats that support
///
/// Files of one immutable partition version, used by the vector scan path.
///
/// Files are immutable, but partition versions may be reused after recreation.
/// The vector cache key includes table lifetime/root and ordered snapshot UUIDs
/// as well as the version; a new logical source therefore misses. Only vector
/// scan paths read this cache: a
/// regular scan keeps listing exactly as before, so no other reader's
/// behaviour or freshness guarantee changes.
type PartitionVersionKey = String;

/// Files retain the logical partition and table location through vector planning.
struct VectorScanPartitionFiles {
    table_root: String,
    partition_desc: String,
    partition: PartitionInfo,
    files: Vec<PartitionedFile>,
}

/// Bounded cache of the listed files of one partition version.
struct VectorListingCache {
    entries: HashMap<PartitionVersionKey, Arc<Vec<PartitionedFile>>>,
    order: std::collections::VecDeque<PartitionVersionKey>,
}

const VECTOR_LISTING_CACHE_ENTRIES: usize = 512;

static VECTOR_LISTING_CACHE: std::sync::LazyLock<std::sync::Mutex<VectorListingCache>> =
    std::sync::LazyLock::new(|| {
        std::sync::Mutex::new(VectorListingCache {
            entries: HashMap::new(),
            order: std::collections::VecDeque::new(),
        })
    });

fn cached_partition_listing(
    key: &PartitionVersionKey,
) -> Option<Arc<Vec<PartitionedFile>>> {
    let cache = VECTOR_LISTING_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    cache.entries.get(key).cloned()
}

fn store_partition_listing(key: PartitionVersionKey, files: Arc<Vec<PartitionedFile>>) {
    let mut cache = VECTOR_LISTING_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if cache.entries.contains_key(&key) {
        return;
    }
    while cache.order.len() >= VECTOR_LISTING_CACHE_ENTRIES {
        let Some(evicted) = cache.order.pop_front() else {
            break;
        };
        cache.entries.remove(&evicted);
    }
    cache.order.push_back(key.clone());
    cache.entries.insert(key, files);
}

/// A pinned read view of a LakeSoul table.
///
/// A plain provider always reads the latest committed partition versions.  A
/// provider built with a `TableReadSnapshot` resolves the partition versions
/// from that snapshot (or tag, or wall-clock timestamp) instead, so scans see
/// the table as it was at that point.  Pinned reads intentionally skip the
/// vector/text index pushdowns: those indexes describe the latest files, not
/// the pinned ones, so the scan falls back to the regular merge-on-read path.
#[derive(Clone, Debug)]
pub enum TableReadSnapshot {
    /// A snapshot id created by `table_snapshot` / `create_snapshot`.
    SnapshotId(i64),
    /// A tag that pins a snapshot id.
    Tag(String),
    /// The latest partition versions committed at or before this Unix
    /// millisecond timestamp.
    AsOfMs(i64),
}

/// Lifetime of the process-local table size hint cache.  The value is only an
/// optimizer estimate; a short TTL avoids re-reading metadata for every new
/// session's provider build while bounding staleness after writes.
const TABLE_SIZE_HINT_TTL: Duration = Duration::from_secs(30);

struct TableSizeHintEntry {
    at: Instant,
    bytes: Option<usize>,
}

static TABLE_SIZE_HINTS: std::sync::LazyLock<
    std::sync::Mutex<HashMap<String, TableSizeHintEntry>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

#[cfg(test)]
pub(crate) fn clear_table_size_hint(table_id: &str) {
    TABLE_SIZE_HINTS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(table_id);
}

/// Approximate total compressed size of a table's active files.
///
/// Used only for optimizer cardinality estimates (join ordering); unknown or
/// unavailable metadata simply yields `None`.
pub(crate) async fn load_table_size_hint(
    client: &MetaDataClientRef,
    table_id: &str,
) -> Option<usize> {
    if table_id.is_empty() {
        return None;
    }
    {
        let cache = TABLE_SIZE_HINTS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(entry) = cache.get(table_id)
            && entry.at.elapsed() < TABLE_SIZE_HINT_TTL
        {
            return entry.bytes;
        }
    }
    let bytes = client
        .active_file_size_hint(table_id)
        .await
        .ok()
        .and_then(|total| (total > 0).then(|| usize::try_from(total).ok()).flatten());
    // Do not cache an empty/unknown hint: writes often happen right after a
    // table is created, and the next planning pass should observe the files.
    if let Some(bytes) = bytes {
        let mut cache = TABLE_SIZE_HINTS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if cache.len() > 4096 {
            cache.retain(|_, entry| entry.at.elapsed() < TABLE_SIZE_HINT_TTL);
        }
        cache.insert(
            table_id.to_string(),
            TableSizeHintEntry {
                at: Instant::now(),
                bytes: Some(bytes),
            },
        );
    }
    bytes
}

#[derive(Debug)]
pub struct LakeSoulTableProvider {
    pub(crate) listing_options: ListingOptions,
    pub(crate) listing_table_paths: Vec<ListingTableUrl>,
    pub(crate) client: MetaDataClientRef,
    pub(crate) table_info: Arc<TableInfo>,
    // logical schema keeps metadata / SQL column order
    pub(crate) logical_schema: SchemaRef,
    // scan schema keeps file columns followed by partition columns
    pub(crate) scan_schema: SchemaRef,
    pub(crate) file_schema: SchemaRef,
    pub(crate) primary_keys: Vec<String>,
    pub(crate) range_partitions: Vec<String>,
    /// Whether row-level predicates may be forwarded to the `FileSource`s
    /// (e.g. Parquet page/row-group pruning). Range-partition metadata
    /// pruning is independent of this flag.
    pub(crate) pushdown_filters: bool,
    pub(crate) io_config: LakeSoulIOConfig,
    /// Vector index configurations declared by the table's
    /// `vector_index_columns` property (empty when the table has none).
    pub(crate) vector_index_configs: Vec<crate::vector_index::VectorIndexTableConfig>,
    /// Text index configurations declared by the table's
    /// `text_index_columns` property (empty when the table has none).
    pub(crate) text_index_configs: Vec<crate::text_index::TextIndexTableConfig>,
    pub(crate) format_registry: Arc<LakeSoulFormatRegistry>,
    /// `Some` for a pinned read view (snapshot / tag / as-of timestamp).
    pub(crate) read_snapshot: Option<TableReadSnapshot>,
    /// Whether `read_snapshot` is an explicit per-query pin (the
    /// `lakesoul_table_scan` table function) rather than the session-wide
    /// `lakesoul.read.time_travel` default. An explicit pin wins over a
    /// read-modify-write target snapshot: `INSERT INTO t SELECT … FROM
    /// lakesoul_table_scan('t', …)` must still read the pinned rows.
    pub(crate) read_snapshot_explicit: bool,
    /// Error instead of returning zero rows when a session-wide pinned view
    /// resolves no partition at all. Explicit per-query pins keep their
    /// existing empty-result behaviour.
    pub(crate) read_snapshot_strict: bool,
    /// The connection's deferred-commit handle, when the front end installs
    /// one: a block's staged rows are invisible to the index shards and to any
    /// rewrite that replays the published snapshot.
    pub(crate) deferred_commit: Option<Arc<crate::write_mode::LakeSoulDeferredCommit>>,
    /// Whether this provider carries a transaction block's unpublished
    /// definition. The planner must use it as-is instead of re-reading the
    /// published metadata row.
    pub(crate) pending_definition: bool,
    /// Approximate total compressed bytes of the table's active files, used
    /// as an input-size estimate by logical join ordering.
    pub(crate) estimated_bytes: Option<usize>,
}

// SAFETY: every field is `Send + Sync`, enforced by the test below. Hand-written
// impls stop rustc from re-proving `ListingOptions`' expression-tree type graph
// in every async `TableProvider` method that captures this provider.
unsafe impl Send for LakeSoulTableProvider {}
unsafe impl Sync for LakeSoulTableProvider {}

#[cfg(test)]
mod send_sync_tests {
    use super::*;

    #[test]
    fn lake_soul_table_provider_fields_are_send_sync() {
        fn assert_send_sync<T: Send + Sync + ?Sized>() {}
        assert_send_sync::<ListingOptions>();
        assert_send_sync::<Vec<ListingTableUrl>>();
        assert_send_sync::<MetaDataClientRef>();
        assert_send_sync::<Arc<TableInfo>>();
        assert_send_sync::<SchemaRef>();
        assert_send_sync::<Vec<String>>();
        assert_send_sync::<bool>();
        assert_send_sync::<lakesoul_io::config::LakeSoulIOConfig>();
        assert_send_sync::<Vec<crate::vector_index::VectorIndexTableConfig>>();
        assert_send_sync::<Vec<crate::text_index::TextIndexTableConfig>>();
        assert_send_sync::<Arc<LakeSoulFormatRegistry>>();
        assert_send_sync::<Option<TableReadSnapshot>>();
        assert_send_sync::<Option<Arc<crate::write_mode::LakeSoulDeferredCommit>>>();
    }
}

impl LakeSoulTableProvider {
    /// Whether `column` is a single-column primary key that is globally unique.
    ///
    /// LakeSoul primary keys are unique only within a range partition, so a
    /// partition-local key is globally unique only when the column also covers
    /// every range-partition column.
    pub(crate) fn is_globally_unique_on(&self, column: &str) -> bool {
        self.primary_keys.len() == 1
            && self.primary_keys[0] == column
            && self
                .range_partitions
                .iter()
                .all(|partition| partition == column)
    }

    /// Build a copy of this provider that reads a pinned snapshot.
    ///
    /// The copy shares the table metadata, options and index configuration;
    /// only the partition-version resolution changes.  Use it for time travel:
    /// returning a copy keeps the provider in the catalog (latest) untouched.
    pub fn snapshot_view(&self, snapshot: TableReadSnapshot) -> Self {
        Self {
            listing_options: self.listing_options.clone(),
            listing_table_paths: self.listing_table_paths.clone(),
            client: Arc::clone(&self.client),
            table_info: Arc::clone(&self.table_info),
            logical_schema: Arc::clone(&self.logical_schema),
            scan_schema: Arc::clone(&self.scan_schema),
            file_schema: Arc::clone(&self.file_schema),
            primary_keys: self.primary_keys.clone(),
            range_partitions: self.range_partitions.clone(),
            pushdown_filters: self.pushdown_filters,
            io_config: self.io_config.clone(),
            vector_index_configs: self.vector_index_configs.clone(),
            text_index_configs: self.text_index_configs.clone(),
            format_registry: Arc::clone(&self.format_registry),
            deferred_commit: self.deferred_commit.clone(),
            pending_definition: self.pending_definition,
            estimated_bytes: self.estimated_bytes,
            read_snapshot: Some(snapshot),
            read_snapshot_explicit: true,
            read_snapshot_strict: false,
        }
    }

    /// Build a copy of this provider that reads a session-wide pinned view.
    ///
    /// Unlike [`Self::snapshot_view`], this view yields to a read-modify-write
    /// target snapshot (so UPDATE/DELETE still plan against current rows) and
    /// fails a scan when the pinned view resolves no partition at all. Only
    /// `lakesoul.read.time_travel` uses it.
    pub fn snapshot_view_requiring_data(&self, snapshot: TableReadSnapshot) -> Self {
        Self {
            listing_options: self.listing_options.clone(),
            listing_table_paths: self.listing_table_paths.clone(),
            client: Arc::clone(&self.client),
            table_info: Arc::clone(&self.table_info),
            logical_schema: Arc::clone(&self.logical_schema),
            scan_schema: Arc::clone(&self.scan_schema),
            file_schema: Arc::clone(&self.file_schema),
            primary_keys: self.primary_keys.clone(),
            range_partitions: self.range_partitions.clone(),
            pushdown_filters: self.pushdown_filters,
            io_config: self.io_config.clone(),
            vector_index_configs: self.vector_index_configs.clone(),
            text_index_configs: self.text_index_configs.clone(),
            format_registry: Arc::clone(&self.format_registry),
            deferred_commit: self.deferred_commit.clone(),
            pending_definition: self.pending_definition,
            estimated_bytes: self.estimated_bytes,
            read_snapshot: Some(snapshot),
            read_snapshot_explicit: false,
            read_snapshot_strict: true,
        }
    }

    /// Partition versions this provider reads: pinned snapshot or latest.
    async fn read_partition_info(
        &self,
    ) -> std::result::Result<
        Arc<Vec<PartitionInfo>>,
        lakesoul_metadata::LakeSoulMetaDataError,
    > {
        let Some(snapshot) = &self.read_snapshot else {
            return crate::catalog::metadata_cache::partition_info(
                crate::catalog::metadata_cache::partition_key(
                    &self.client,
                    self.table_id(),
                ),
                self.client.get_all_partition_info(self.table_id()),
            )
            .await;
        };
        let infos = match snapshot {
            TableReadSnapshot::AsOfMs(as_of_ms) => {
                let as_of_ms = *as_of_ms;
                self.client
                    .get_all_partition_info_as_of(self.table_id(), as_of_ms)
                    .await?
            }
            TableReadSnapshot::SnapshotId(snapshot_id) => {
                let snapshot_id = *snapshot_id;
                self.client
                    .get_partition_infos_at_snapshot(self.table_id(), snapshot_id)
                    .await?
            }
            TableReadSnapshot::Tag(tag) => {
                let tag = tag.clone();
                self.client
                    .get_partition_infos_by_tag(self.table_id(), &tag)
                    .await?
            }
        };
        Ok(Arc::new(infos))
    }

    pub(crate) async fn lock_transaction_table(&self) -> DFResult<()> {
        if let Some(sink) = self
            .deferred_commit
            .as_ref()
            .and_then(|handle| handle.get())
        {
            sink.lock_table(&self.client, &self.table_info).await?;
        }
        Ok(())
    }

    fn needs_output_projection(
        target_schema: &SchemaRef,
        merged_schema: &SchemaRef,
    ) -> bool {
        if target_schema.fields().len() != merged_schema.fields().len() {
            return true;
        }

        target_schema
            .fields()
            .iter()
            .zip(merged_schema.fields().iter())
            .any(|(target, merged)| target.name() != merged.name())
    }

    /// Read schemas describe rows from all selected file versions, including
    /// schema evolution. Without file inspection, an ordinary value column
    /// may be missing even if its current metadata declaration is NOT NULL.
    /// Keys and injected range constants retain their declared nullability.
    fn read_schema(
        schema: SchemaRef,
        primary_keys: &[String],
        range_partitions: &[String],
    ) -> SchemaRef {
        let mut fields = None;
        for (index, field) in schema.fields().iter().enumerate() {
            if !field.is_nullable()
                && !primary_keys.contains(field.name())
                && !range_partitions.contains(field.name())
            {
                fields.get_or_insert_with(|| schema.fields().to_vec())[index] =
                    Arc::new(field.as_ref().clone().with_nullable(true));
            }
        }
        match fields {
            Some(fields) => {
                Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
            }
            None => schema,
        }
    }

    fn split_schemas(
        logical_schema: SchemaRef,
        range_partitions: &[String],
    ) -> Result<(SchemaRef, SchemaRef)> {
        let mut projection = Vec::with_capacity(logical_schema.fields().len());
        for (idx, field) in logical_schema.fields().iter().enumerate() {
            if !range_partitions.contains(field.name()) {
                projection.push(idx);
            }
        }
        let file_schema = Arc::new(logical_schema.project(&projection)?);
        // File scans append injected partition constants in metadata order,
        // which need not match their order in the logical table schema.
        for partition in range_partitions {
            projection.push(logical_schema.index_of(partition)?);
        }
        let scan_schema = Arc::new(logical_schema.project(&projection)?);
        Ok((file_schema, scan_schema))
    }

    fn logical_projection_to_scan_indices(
        projection: Option<&[usize]>,
        logical_schema: &SchemaRef,
        scan_schema: &SchemaRef,
        project_full_schema: bool,
    ) -> DFResult<Option<Vec<usize>>> {
        if projection.is_none() && !project_full_schema {
            return Ok(None);
        }

        let requested_projection = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..logical_schema.fields().len()).collect());
        let projection_indices = requested_projection
            .into_iter()
            .map(|logical_idx| {
                let field = logical_schema.field(logical_idx);
                scan_schema
                    .index_of(field.name())
                    .map_err(|err| DataFusionError::ArrowError(Box::new(err), None))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(projection_indices))
    }

    fn scan_projection(
        &self,
        projection: Option<&[usize]>,
    ) -> DFResult<Option<Vec<usize>>> {
        Self::logical_projection_to_scan_indices(
            projection,
            &self.logical_schema,
            &self.scan_schema,
            !self.range_partitions.is_empty(),
        )
    }

    /// Lists the selected partitions' file descriptors from metadata only.
    ///
    /// The exact `PartitionInfo::snapshot` chosen before pruning is replayed;
    /// this function never asks the metadata client for a newer version and
    /// never opens the object store. Results stay in partition order so file
    /// version order and mixed-format order are deterministic.
    ///
    /// The connection's open transaction block is laid over the result: its
    /// staged adds and deletes are applied in statement order, so a statement
    /// that scans a table it (or an earlier statement of the block) rewrote
    /// reads the rows the rewrite left visible.
    pub(crate) async fn list_partition_file_infos_for_scan(
        &self,
        ctx: &SessionState,
        partition_filters: &[Expr],
        snapshot: Option<Arc<Vec<PartitionInfo>>>,
    ) -> Result<Vec<(PartitionInfo, Vec<DataFileInfo>)>> {
        // Precedence: every pinned read wins over the read-modify-write
        // snapshot, so the session-wide as-of applies uniformly to *all*
        // local table reads — including the old-row scan of UPDATE/DELETE
        // targets. An explicit per-query pin (`lakesoul_table_scan`) and the
        // session default differ only in strictness and in which one is
        // returned when both exist: the explicit one is more specific.
        //
        // The fixed snapshot is still used by the writer as the commit's CAS
        // condition (`CommitSnapshot::Update`); choosing different rows for
        // the scan does not weaken that check.
        let fixed_snapshot = snapshot;
        let uses_session_pin =
            !self.read_snapshot_explicit && self.read_snapshot.is_some();
        let snapshot = if self.read_snapshot.is_some() {
            // A pinned read view resolves its partition versions from the
            // primary metadata too; the read-only replica may lag.
            Some(
                self.read_partition_info()
                    .await
                    .map_err(|error| report!(error))?,
            )
        } else {
            fixed_snapshot
        };
        // A fixed snapshot came from the primary. Its commit descriptors must
        // come from the same authority: a lagging replica could silently omit
        // those commits and turn a real update into UPDATE 0.
        let client = if snapshot.is_some() {
            Arc::new(self.client.primary_only().await)
        } else {
            self.client()
        };
        let all_partition_info = match snapshot {
            // A read-modify-write statement replays the versions it captured
            // before planning this scan; it must never refresh to a newer view.
            Some(partitions) => (*partitions).clone(),
            None => self
                .client
                .get_all_partition_info(self.table_id())
                .await
                .map_err(|e| report!(e).attach(self.table_info().table_name.clone()))?,
        };
        // The session-wide as-of must fail rather than silently return zero
        // rows when the timestamp excludes every version of the table. The
        // check is before partition pruning: a query filter matching nothing
        // is an ordinary empty result.
        if self.read_snapshot_strict
            && uses_session_pin
            && all_partition_info.is_empty()
            && let Some(TableReadSnapshot::AsOfMs(as_of_ms)) = &self.read_snapshot
        {
            let at = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(*as_of_ms)
                .map(|value| value.to_rfc3339())
                .unwrap_or_else(|| as_of_ms.to_string());
            return Err(report!(
                "table \"{}\" has no version committed at or before {}; \
                 lakesoul.read.time_travel excludes every version",
                self.table_info().table_name,
                at
            ));
        }
        let prune_partition_info = prune_partitions(
            all_partition_info,
            partition_filters,
            self.table_partition_cols(),
        )
        .await
        .map_err(|report| report.attach(self.table_info().table_name.clone()))?;
        let concurrency: usize =
            ctx.config_options().execution.meta_fetch_concurrency.into();
        let concurrency = concurrency.max(1);
        let mut listed = futures::stream::iter(prune_partition_info)
            .map(|partition| {
                let client = client.clone();
                async move { listing_partition_file_infos(partition, client).await }
            })
            .buffered(concurrency)
            .try_collect::<Vec<_>>()
            .await?;
        listed.sort_by(|left, right| {
            left.0
                .partition_desc
                .cmp(&right.0.partition_desc)
                .then_with(|| left.0.version.cmp(&right.0.version))
        });
        // Read-your-writes: the block's own staged files are not published, so
        // its later statements would otherwise read (and validate keys
        // against) the state from before its own writes. Adds belong at the
        // end of their partition's file list (merge-on-read treats later
        // versions as the live rows), and a rewrite's dels retire the paths it
        // replaced before its adds are read.
        if let Some(sink) = crate::write_mode::LakeSoulDeferredCommit::from_session(ctx) {
            let staged = sink.staged_commits(self.table_id());
            if !staged.is_empty() {
                overlay_staged_files(&mut listed, staged);
                listed.sort_by(|left, right| {
                    left.0
                        .partition_desc
                        .cmp(&right.0.partition_desc)
                        .then_with(|| left.0.version.cmp(&right.0.version))
                });
            }
        }
        Ok(listed)
    }

    /// Whether the connection's open transaction block has staged writes.
    ///
    /// Those files are not published, so anything that replays the published
    /// snapshot - the index shards above all - cannot see them.
    /// True when this provider reads a pinned (time-travel) snapshot instead
    /// of the latest table state.
    pub(crate) fn is_pinned_read(&self) -> bool {
        self.read_snapshot.is_some()
    }

    pub fn block_has_staged_writes(&self) -> bool {
        self.deferred_commit
            .as_ref()
            .is_some_and(|handle| handle.has_staged_writes())
    }

    fn scan_file_from_info(
        &self,
        precedence: usize,
        info: &DataFileInfo,
    ) -> DFResult<ScanFile> {
        let physical_format =
            self.format_registry
                .physical_format_for_path(&info.path)
                .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
        Ok(ScanFile {
            source: MergeSource::from_file_path(
                precedence,
                &info.path,
                self.io_config.is_compacted(),
            ),
            path: info.path.clone(),
            // `<= 0` is the writer's unknown-size sentinel. It must stay
            // `None`; execution may HEAD the file after its first poll.
            size: (info.size > 0).then_some(info.size as u64),
            physical_format,
            range: None,
        })
    }

    fn partition_default_values(
        partition: &PartitionInfo,
        table_partition_cols: &[(String, DataType)],
    ) -> DFResult<HashMap<String, String>> {
        if table_partition_cols.is_empty() {
            return Ok(HashMap::new());
        }
        let parsed = parse_partitions_for_partition_desc(
            &partition.partition_desc,
            table_partition_cols.iter().map(|(name, _)| name.as_str()),
        )
        .ok_or_else(|| {
            DataFusionError::Internal(format!(
                "partition `{}` does not match the table's partition columns",
                partition.partition_desc
            ))
        })?;
        let mut defaults = HashMap::with_capacity(parsed.len());
        for ((name, data_type), value) in table_partition_cols.iter().zip(parsed) {
            // Validate with the escape-aware parser; the native reader applies
            // the same decoding when it materializes the default column.
            lakesoul_io::helpers::into_scalar_value(value, data_type).map_err(
                |error| {
                    DataFusionError::Execution(format!(
                        "partition value {value:?}: {error}"
                    ))
                },
            )?;
            defaults.insert(name.clone(), value.to_string());
        }
        Ok(defaults)
    }

    /// Builds this partition's atomic descriptor units.
    ///
    /// A merge table groups its files by `(range partition, bucket)` while
    /// keeping the snapshot's version order inside each bucket. A single
    /// untrusted or out-of-range bucket id makes the whole range one unit, so
    /// a key's versions can never be split across lanes. An append-only table
    /// keeps one unit per range partition with the original mixed-format
    /// order intact.
    fn lazy_work_units_for_partition(
        &self,
        partition: &PartitionInfo,
        files: &[DataFileInfo],
    ) -> DFResult<Vec<ScanWorkUnit>> {
        if files.is_empty() {
            return Ok(Vec::new());
        }
        let defaults =
            Self::partition_default_values(partition, self.table_partition_cols())?;
        let scan_files = files
            .iter()
            .enumerate()
            .map(|(i, info)| self.scan_file_from_info(i, info))
            .collect::<DFResult<Vec<_>>>()?;
        if self.primary_keys.is_empty() {
            // One unit per contiguous same-format run. Files stay in snapshot
            // order, so a mixed-format range keeps its original sequence.
            let mut units: Vec<ScanWorkUnit> = Vec::new();
            let mut current_format = None;
            let mut current_files = Vec::new();
            for file in scan_files {
                if current_format.is_some_and(|format| format != file.physical_format) {
                    units.push(ScanWorkUnit {
                        files: std::mem::take(&mut current_files),
                        default_column_value: defaults.clone(),
                        lane: 0,
                    });
                }
                current_format = Some(file.physical_format);
                current_files.push(file);
            }
            if !current_files.is_empty() {
                units.push(ScanWorkUnit {
                    files: current_files,
                    default_column_value: defaults,
                    lane: 0,
                });
            }
            return Ok(units);
        }

        let bucket_count = self.io_config.hash_bucket_num();
        let buckets = files
            .iter()
            .map(|info| {
                lakesoul_io::helpers::extract_hash_bucket_id(&info.path)
                    .filter(|bucket| (*bucket as usize) < bucket_count)
            })
            .collect::<Option<Vec<_>>>();
        let Some(buckets) = buckets else {
            // Untrusted file names make the whole range partition atomic.
            return Ok(vec![ScanWorkUnit {
                files: scan_files,
                default_column_value: defaults,
                lane: 0,
            }]);
        };

        let mut order = Vec::new();
        let mut groups: HashMap<u32, Vec<ScanFile>> = HashMap::new();
        for (file, bucket) in scan_files.into_iter().zip(buckets) {
            if !groups.contains_key(&bucket) {
                order.push(bucket);
            }
            groups.entry(bucket).or_default().push(file);
        }
        Ok(order
            .into_iter()
            .map(|bucket| ScanWorkUnit {
                files: groups.remove(&bucket).unwrap_or_default(),
                default_column_value: defaults.clone(),
                lane: 0,
            })
            .collect())
    }

    /// Packs work units into at most `task_budget` nodes.
    ///
    /// A unit — one (range partition, hash bucket) work unit — is never
    /// divided, and units move to nodes round-robin in scan order, so a node
    /// may serve units of several range partitions while every unit still sees
    /// all its own version files. The node count is bounded by the unit count,
    /// not by the number of range partitions: a month-partitioned table must
    /// spread its (month, bucket) units over the tasks the stage may get
    /// instead of stopping at the month count. An empty budget still yields one
    /// node.
    fn pack_lazy_units(
        partition_units: Vec<Vec<ScanWorkUnit>>,
        task_budget: usize,
    ) -> Vec<Vec<ScanWorkUnit>> {
        let unit_count: usize = partition_units.iter().map(Vec::len).sum();
        if unit_count == 0 {
            return Vec::new();
        }
        let node_count = task_budget.max(1).min(unit_count);
        let mut packed = (0..node_count)
            .map(|_| Vec::new())
            .collect::<Vec<Vec<ScanWorkUnit>>>();
        let mut unit_index = 0;
        for units in partition_units {
            for unit in units {
                packed[unit_index % node_count].push(unit);
                unit_index += 1;
            }
        }
        packed
    }

    fn lazy_scan_config(
        &self,
        table_schema: &SchemaRef,
        output_schema: &SchemaRef,
        partition_schema: SchemaRef,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        key_constraint: Option<lakesoul_io::pk_locator::KeyConstraint>,
        parquet_force_view_types: bool,
        read_options: &HashMap<String, String>,
        limit: Option<usize>,
        min_index_rows: u64,
    ) -> LakeSoulScanConfig {
        let mut io_config = self.io_config.clone();
        // Files belong to the descriptor units, not to a shared config.
        io_config.set_files(Vec::new());
        LakeSoulScanConfig {
            table_schema: table_schema.clone(),
            output_schema: output_schema.clone(),
            partition_schema,
            io_config,
            predicate,
            key_constraint,
            parquet_force_view_types,
            read_options: read_options.clone(),
            limit,
            min_index_rows,
        }
    }

    /// Build a source provider using the current session for object-store
    /// access and file-schema inference.
    pub async fn try_new(
        session: &dyn Session,
        client: MetaDataClientRef,
        lakesoul_io_config: LakeSoulIOConfig,
        table_info: Arc<TableInfo>,
    ) -> Result<Self> {
        // The table schema comes from metadata; no object-store access is
        // needed to construct the provider. The session only supplies read
        // semantics that `scan` captures when it builds a lazy descriptor.
        Self::try_new_inner(
            LakeSoulProviderOptions::from_session(session),
            client,
            lakesoul_io_config,
            table_info,
            true,
        )
        .await
    }

    /// Rebuild this provider from a changed `TableInfo`.
    ///
    /// Used by the PostgreSQL front end after `ALTER TABLE` inside a
    /// transaction: the pending definition must be visible to later
    /// statements without publishing metadata. The io config is rebuilt from
    /// the new definition so writer-tuning properties also apply.
    pub async fn with_table_info(
        &self,
        provider_options: LakeSoulProviderOptions,
        table_info: Arc<TableInfo>,
    ) -> Result<Self> {
        let io_config =
            crate::lakesoul_table::helpers::create_io_config_builder_from_table_info(
                table_info.clone(),
                lakesoul_common::misc::SecretMap::new(),
                provider_options.object_store_options.clone(),
            )?
            .build();
        Self::try_new_inner(
            provider_options,
            self.client.clone(),
            io_config,
            table_info,
            true,
        )
        .await
    }

    /// Rebuild this provider from a pending `ALTER TABLE` definition.
    ///
    /// The flag makes the physical planner use this definition instead of the
    /// published metadata row for the lifetime of the transaction block.
    pub async fn with_pending_table_info(
        &self,
        provider_options: LakeSoulProviderOptions,
        table_info: Arc<TableInfo>,
    ) -> Result<Self> {
        let mut provider = self.with_table_info(provider_options, table_info).await?;
        provider.pending_definition = true;
        Ok(provider)
    }

    /// Mark a provider built for a staged `CREATE TABLE` as unpublished.
    pub fn mark_pending_definition(mut self) -> Self {
        self.pending_definition = true;
        self
    }

    /// Whether this provider carries a transaction block's pending definition.
    pub fn is_pending_definition(&self) -> bool {
        self.pending_definition
    }

    /// The metadata client behind this provider.
    pub fn metadata_client(&self) -> MetaDataClientRef {
        Arc::clone(&self.client)
    }

    /// Build a table provider without requiring a session. Object-store access
    /// is deferred until DataFusion supplies a session to `scan` or `insert_into`.
    pub async fn try_new_without_session(
        provider_options: LakeSoulProviderOptions,
        client: MetaDataClientRef,
        lakesoul_io_config: LakeSoulIOConfig,
        table_info: Arc<TableInfo>,
    ) -> Result<Self> {
        Self::try_new_inner(
            provider_options,
            client,
            lakesoul_io_config,
            table_info,
            true,
        )
        .await
    }

    /// Build a provider for an internal key scan that does not feed the join
    /// optimizer; skip the table size hint metadata query.
    pub(crate) async fn try_new_without_session_without_size_hint(
        provider_options: LakeSoulProviderOptions,
        client: MetaDataClientRef,
        lakesoul_io_config: LakeSoulIOConfig,
        table_info: Arc<TableInfo>,
    ) -> Result<Self> {
        Self::try_new_inner(
            provider_options,
            client,
            lakesoul_io_config,
            table_info,
            false,
        )
        .await
    }

    #[instrument(
        name = "table_provider_init",
        level = "info",
        skip_all,
        fields(
            table_id = %table_info.table_id.as_str(),
            table_name = %table_info.table_name.as_str(),
        ),
        err
    )]
    async fn try_new_inner(
        provider_options: LakeSoulProviderOptions,
        client: MetaDataClientRef,
        lakesoul_io_config: LakeSoulIOConfig,
        table_info: Arc<TableInfo>,
        load_size_hint: bool,
    ) -> Result<Self> {
        let logical_schema = Arc::new(schema_from_table_info_metadata(
            &table_info.table_schema,
            &table_info.table_schema_arrow_ipc,
            &table_info.table_schema_arrow_ipc_json_hash,
        )?);
        let vector_index_configs =
            crate::vector_index::parse_vector_index_from_table_properties(
                &table_info.properties,
            )
            .unwrap_or_default();
        crate::vector_index::observe_vector_index_available(
            &table_info.table_id,
            &table_info.properties,
        );
        // A frontend may ask for its own marker on the vector columns (the
        // PostgreSQL wire server reports them as its `vector` type); the
        // scan, file and execution schemas are all derived from this one, so
        // tagging it here keeps the plan and the data consistent.
        let logical_schema = mark_vector_columns(
            logical_schema,
            &vector_index_configs,
            &provider_options.vector_field_metadata,
        );
        let (range_partitions, hash_partitions) =
            parse_table_info_partitions(&table_info.partitions)?;
        let logical_schema =
            Self::read_schema(logical_schema, &hash_partitions, &range_partitions);
        let (file_schema, scan_schema) =
            Self::split_schemas(logical_schema.clone(), &range_partitions)?;

        let parquet_force_view_types = provider_options.parquet_force_view_types;
        let format_registry = Arc::new(LakeSoulFormatRegistry::new(
            lakesoul_io_config.clone(),
            parquet_force_view_types,
        )?);
        let file_format: Arc<dyn FileFormat> = Arc::new(LakeSoulMetaDataFormat::new(
            client.clone(),
            table_info.clone(),
            lakesoul_io_config.clone(),
            format_registry.clone(),
        )?);

        // The provider already has the authoritative logical schema from
        // metadata. Building a `ListingTable` here used to HEAD every file
        // (and infer a schema from them) before the scan even began, which
        // made provider construction part of the eager object-store plan
        // path. Only the listing options and the table prefix are needed:
        // the ordinary scan reads its file descriptors from metadata, while
        // the sink writes under the table prefix.
        let table_partition_cols = range_partitions
            .iter()
            .map(|name| {
                logical_schema
                    .field_with_name(name)
                    .map(|field| (name.clone(), field.data_type().clone()))
            })
            .collect::<Result<Vec<_>, ArrowError>>()?;
        let listing_options = ListingOptions::new(file_format)
            .with_table_partition_cols(table_partition_cols);
        let listing_table_paths = if lakesoul_io_config.prefix().is_empty() {
            vec![]
        } else {
            vec![
                ListingTableUrl::parse(lakesoul_io_config.prefix())
                    .map_err(|error| report!(error))?,
            ]
        };
        let text_index_configs =
            crate::text_index::parse_text_index_from_table_properties(
                &table_info.properties,
            )
            .unwrap_or_default();
        let estimated_bytes = if load_size_hint {
            load_table_size_hint(&client, &table_info.table_id).await
        } else {
            None
        };
        Ok(Self {
            listing_options,
            listing_table_paths,
            client,
            table_info,
            logical_schema,
            scan_schema,
            file_schema,
            primary_keys: hash_partitions,
            range_partitions,
            pushdown_filters: provider_options.pushdown_filters,
            io_config: lakesoul_io_config,
            vector_index_configs,
            text_index_configs,
            format_registry,
            deferred_commit: provider_options.deferred_commit,
            pending_definition: false,
            estimated_bytes,
            read_snapshot: None,
            read_snapshot_explicit: false,
            read_snapshot_strict: false,
        })
    }

    #[instrument(
        name = "create_external_table_provider",
        level = "info",
        skip_all,
        fields(
            table_name = %cmd.name.table(),
            namespace = %cmd.name.schema().unwrap_or("default"),
            location_count = cmd.locations.len(),
            option_count = cmd.options.len(),
        ),
        err
    )]
    pub async fn new_from_create_external_table(
        session_state: &dyn Session,
        client: MetaDataClientRef,
        cmd: &CreateExternalTable,
    ) -> Result<Self> {
        let primary_keys = cmd
            .constraints
            .iter()
            .flat_map(|constraint| match constraint {
                Constraint::PrimaryKey(pk) => pk
                    .iter()
                    .map(|col| cmd.schema.as_ref().field(*col).name().to_string())
                    .collect::<Vec<_>>(),
                _ => vec![],
            })
            .collect::<Vec<_>>();

        let range_partitions = cmd.table_partition_cols.clone();

        debug!(
            schema_field_count = cmd.schema.fields().len(),
            primary_key_count = primary_keys.len(),
            range_partition_count = range_partitions.len(),
            "building external table provider"
        );

        let mut schema_builder = SchemaBuilder::new();
        for field in cmd.schema.as_ref().fields() {
            let metadata = field.metadata().clone();
            let field = Field::new(
                case_fold_column_name(field.name()),
                field.data_type().clone(),
                field.is_nullable() && !primary_keys.contains(field.name()),
            )
            // `CREATE EXTERNAL TABLE` is also how the PostgreSQL front end
            // publishes a schema, and its field metadata carries logical types
            // such as the canonical `arrow.json` extension and `pg.json`.
            // Keep it: rebuilding the field with `Field::new` used to drop it.
            .with_metadata(metadata);
            schema_builder.push(field);
        }

        let (cdc_column, use_cdc) = if cmd.options.contains_key("format.use_cdc") {
            let cdc_column = cmd
                .options
                .get("format.cdc_column")
                .unwrap_or(&"rowKinds".to_string())
                .to_string();
            let use_cdc = cmd
                .options
                .get("format.use_cdc")
                .unwrap_or(&"false".to_string())
                .to_string();
            let cdc_field =
                Arc::new(Field::new(cdc_column.clone(), DataType::Utf8, true));
            schema_builder.try_merge(&cdc_field)?;
            (Some(cdc_column), Some(use_cdc))
        } else {
            (None, None)
        };

        // The PostgreSQL front end passes plain option keys; the management
        // `CREATE EXTERNAL TABLE` path uses `format.`-prefixed ones. Fill the
        // property from whichever form is present. The PG front end has
        // already resolved the change column against the declared schema.
        let use_cdc = cmd.options.get("use_cdc").cloned().or(use_cdc);
        let cdc_column = cmd
            .options
            .get("lakesoul_cdc_change_column")
            .cloned()
            .or(cdc_column);

        let logical_schema = Arc::new(schema_builder.finish());

        // The `vector_index_columns` option declares vector indexes at
        // creation time (JSON array, as in the Python SDK); it is validated
        // against the schema and stored as a table property; the vector
        // index is published by the deferred maintenance worker or an
        // explicit build, not by the data write.
        // Table-factory options arrive with a `format.` prefix (like
        // `format.use_cdc`); accept both forms.
        let vector_index_columns = cmd
            .options
            .get("format.vector_index_columns")
            .or_else(|| cmd.options.get("vector_index_columns"))
            .cloned();
        if let Some(raw) = &vector_index_columns {
            let configs = crate::vector_index::parse_vector_index_columns(Some(raw))
                .map_err(|report| {
                    report!("invalid vector_index_columns option: {report}")
                })?;
            crate::vector_index::validate_vector_index_configs(
                &configs,
                logical_schema.as_ref(),
                &primary_keys,
            )
            .map_err(|report| report!("invalid vector_index_columns option: {report}"))?;
        }

        // The `text_index_columns` option declares text indexes at creation
        // time (JSON array, as in the Python SDK); it is validated against
        // the schema and stored as a table property so writes auto-build the
        // indexes.  Accept both the bare and the `format.`-prefixed key,
        // like the vector option above.
        let text_index_columns = cmd
            .options
            .get("format.text_index_columns")
            .or_else(|| cmd.options.get("text_index_columns"))
            .cloned();
        if let Some(raw) = &text_index_columns {
            let configs = crate::text_index::parse_text_index_columns(Some(raw))
                .map_err(|report| {
                    report!("invalid text_index_columns option: {report}")
                })?;
            crate::text_index::validate_text_index_configs(
                &configs,
                logical_schema.as_ref(),
                &primary_keys,
            )
            .map_err(|report| report!("invalid text_index_columns option: {report}"))?;
        }

        // Optional file format ("parquet", "vortex" or "vortex-compact"),
        // named `file_format` like the Spark/Flink connectors and stored as
        // a table property for the sink.
        let file_format = cmd
            .options
            .get("format.file_format")
            .or_else(|| cmd.options.get("file_format"))
            .cloned();
        if let Some(raw) = &file_format {
            raw.parse::<lakesoul_io::file_format::PhysicalFormat>()
                .map_err(|report| {
                    report!("invalid file_format option '{raw}': {report}")
                })?;
        }

        // Optional Vortex layout for the columns declared in
        // `vector_index_columns`. The values are stored as table properties and
        // applied to those columns only; a vector table without them gets the
        // small random-access layout that keeps candidate reads cheap.
        let has_vector_index = vector_index_columns.is_some();
        let vortex_row_block_size = cmd
            .options
            .get("format.vortex_row_block_size")
            .or_else(|| cmd.options.get("vortex_row_block_size"))
            .cloned()
            .or_else(|| {
                has_vector_index.then(|| DEFAULT_VECTOR_ROW_BLOCK_SIZE.to_string())
            });
        if let Some(value) = &vortex_row_block_size {
            value
                .parse::<usize>()
                .ok()
                .filter(|value| *value > 0)
                .ok_or_else(|| {
                    report!(
                        "invalid vortex_row_block_size option '{value}': \
                         expects a positive integer"
                    )
                })?;
        }
        let vortex_data_block_target_bytes = cmd
            .options
            .get("format.vortex_data_block_target_bytes")
            .or_else(|| cmd.options.get("vortex_data_block_target_bytes"))
            .cloned()
            .or_else(|| {
                has_vector_index
                    .then(|| DEFAULT_VECTOR_DATA_BLOCK_TARGET_BYTES.to_string())
            });
        if let Some(value) = &vortex_data_block_target_bytes {
            value
                .parse::<u64>()
                .ok()
                .filter(|value| *value > 0)
                .ok_or_else(|| {
                    report!(
                        "invalid vortex_data_block_target_bytes option '{value}': \
                         expects a positive integer"
                    )
                })?;
        }

        // `appendOnly` (the Spark/Flink table property). Persisted as-is so
        // an engine that enforces append-only semantics reads the same value;
        // the PG layer only stores it.
        let append_only = cmd
            .options
            .get("format.append_only")
            .or_else(|| cmd.options.get("append_only"))
            .cloned();

        // Secondary index maintenance is deferred-only: writes commit data
        // and the background runner builds pending text/vector shards.
        // `off` opts a table out; the default is deferred.
        let index_maintenance = cmd
            .options
            .get("format.index_maintenance")
            .or_else(|| cmd.options.get("index_maintenance"))
            .map(|value| value.to_ascii_lowercase());
        if let Some(value) = &index_maintenance
            && !matches!(value.as_str(), "deferred" | "off")
        {
            return Err(report!(
                "invalid index_maintenance option '{value}': expects deferred or off"
            ));
        }
        // Vector background maintenance is the default whenever a vector index
        // is declared; only `index_maintenance=off` opts out. The old
        // vector-specific policy properties were removed and are rejected
        // rather than silently interpreted.
        if cmd.options.contains_key("format.vector_maintenance")
            || cmd.options.contains_key("vector_maintenance")
            || cmd.options.contains_key("format.vector_index_maintenance")
            || cmd.options.contains_key("vector_index_maintenance")
            || cmd.options.contains_key("format.vector_maintenance_mode")
            || cmd.options.contains_key("vector_maintenance_mode")
        {
            return Err(report!(
                "vector maintenance policy properties were removed; vector indexes are maintained automatically unless index_maintenance=off"
            ));
        }
        let (vector_index_maintenance, vector_maintenance) = (None, None);
        let (table_schema, table_schema_arrow_ipc, table_schema_arrow_ipc_json_hash) =
            schema_to_metadata_parts(logical_schema.as_ref());

        let table_info = Arc::new(TableInfo {
            table_id: format!("table_{}", uuid::Uuid::new_v4()),
            table_namespace: cmd
                .options
                .get("lakesoul_namespace")
                .cloned()
                .or_else(|| cmd.name.schema().map(str::to_string))
                .unwrap_or_else(|| "default".to_string()),
            table_name: case_fold_table_name(cmd.name.table()),
            table_schema,
            table_schema_arrow_ipc,
            table_schema_arrow_ipc_json_hash,
            properties: serde_json::to_string(&LakeSoulTableProperty {
                hash_bucket_num: if primary_keys.is_empty() {
                    None
                } else {
                    // `hashBucketNum`, matching the Spark/Flink connectors.
                    // DataFusion lower-cases option keys and prefixes
                    // namespace-less keys with `format.` (so the SQL spelling
                    // `'hashBucketNum'` arrives as `format.hashbucketnum`).
                    Some(
                        cmd.options
                            .get("format.hashbucketnum")
                            .or_else(|| cmd.options.get("hashbucketnum"))
                            .or_else(|| cmd.options.get("format.hash_bucket_num"))
                            .or_else(|| cmd.options.get("hash_bucket_num"))
                            .cloned()
                            .unwrap_or(String::from("4")),
                    )
                },
                cdc_change_column: cdc_column,
                use_cdc,
                append_only,
                index_maintenance: index_maintenance
                    .clone()
                    .map(|value| value.to_ascii_lowercase()),
                // Deferred declarations always start unavailable; the worker
                // or an explicit build publishes the availability flag.
                vector_index_available: vector_index_columns.is_some().then_some(false),
                vector_index_columns,
                text_index_columns,
                vector_index_maintenance,
                vector_maintenance,
                file_format,
                vortex_row_block_size,
                vortex_data_block_target_bytes,
                comment: cmd
                    .options
                    .get("comment")
                    .or_else(|| cmd.options.get("format.comment"))
                    .cloned(),
                ..Default::default()
            })
            .unwrap(),
            partitions: format_table_info_partitions(&range_partitions, &primary_keys),
            table_path: if cmd.locations.is_empty() {
                format!(
                    "file://{}/{}/{}",
                    env::current_dir().unwrap().to_str().unwrap(),
                    cmd.name.schema().unwrap_or("default"),
                    cmd.name.table()
                )
            } else {
                // hdfs is not checked
                qualify_path(cmd.locations.first().ok_or_else(|| {
                    DataFusionError::Internal("missing location".to_string())
                })?)?
            },
            domain: cmd
                .options
                .get(DOMAIN_OPTION)
                .cloned()
                .unwrap_or_else(|| "public".to_string()),
            creator: cmd.options.get(CREATOR_OPTION).cloned().unwrap_or_default(),
            pg_schema: cmd.options.get("pg_schema").cloned().unwrap_or_default(),
        });
        // The object-store options captured on the session (`fs.s3a.*`, …)
        // must reach the table's io config: stores built outside the session
        // runtime — the vector search scan's native reader and deferred
        // vector-index maintenance worker — construct them from this map.
        let object_store_options =
            LakeSoulProviderOptions::from_session(session_state).object_store_options;
        let io_config = create_io_config_builder_from_table_info(
            table_info.clone(),
            cmd.options
                .iter()
                .filter(|(key, _)| {
                    key.as_str() != DOMAIN_OPTION && key.as_str() != CREATOR_OPTION
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<HashMap<_, _>>()
                .into(),
            object_store_options,
        )?
        .build();
        let parquet_force_view_types = session_state
            .config_options()
            .execution
            .parquet
            .schema_force_view_types;
        let format_registry = Arc::new(LakeSoulFormatRegistry::new(
            io_config.clone(),
            parquet_force_view_types,
        )?);
        let vector_index_configs =
            crate::vector_index::parse_vector_index_from_table_properties(
                &table_info.properties,
            )
            .unwrap_or_default();
        crate::vector_index::observe_vector_index_available(
            &table_info.table_id,
            &table_info.properties,
        );
        let text_index_configs =
            crate::text_index::parse_text_index_from_table_properties(
                &table_info.properties,
            )
            .unwrap_or_default();
        let logical_schema =
            Self::read_schema(logical_schema, &primary_keys, &range_partitions);
        let (file_schema, scan_schema) =
            Self::split_schemas(logical_schema.clone(), &range_partitions)?;
        Ok(Self {
            listing_options: ListingOptions::new(Arc::new(LakeSoulMetaDataFormat::new(
                client.clone(),
                table_info.clone(),
                io_config.clone(),
                format_registry.clone(),
            )?)),
            listing_table_paths: vec![],
            client,
            table_info,
            logical_schema,
            scan_schema,
            file_schema,
            primary_keys,
            range_partitions,
            pushdown_filters: session_state
                .config_options()
                .execution
                .parquet
                .pushdown_filters, // TODO after more format
            io_config,
            vector_index_configs,
            text_index_configs,
            format_registry,
            // Built from an existing provider: the handle is not the one the
            // connection installed, so no block can be tracked through it.
            deferred_commit: None,
            pending_definition: false,
            estimated_bytes: None,
            read_snapshot: None,
            read_snapshot_explicit: false,
            read_snapshot_strict: false,
        })
    }

    fn client(&self) -> MetaDataClientRef {
        self.client.clone()
    }

    /// The partition versions of this table as read from the primary metadata
    /// store. A read-modify-write statement captures these once and binds both
    /// its old-row scan and its commit validation to them.
    pub async fn primary_snapshot(&self) -> Result<Arc<Vec<PartitionInfo>>> {
        let client = self.client.primary_only().await;
        let partitions = client
            .get_all_partition_info(self.table_id())
            .await
            .map_err(|error| report!(error))?;
        Ok(Arc::new(partitions))
    }

    /// The table's durable definition, read from the primary metadata store.
    ///
    /// Catalog providers may be built from a replica or a cached view; a
    /// read-modify-write statement re-reads the definition it is about to use
    /// so CDC/append-only/schema checks reflect the committed configuration
    /// even for `WHERE false` and empty tables.
    pub async fn primary_table_info(
        &self,
    ) -> std::result::Result<TableInfo, LakeSoulMetaDataError> {
        let client = self.client.primary_only().await;
        client
            .get_table_info_by_table_id(self.table_id())
            .await?
            .ok_or_else(|| {
                LakeSoulMetaDataError::NotFound(format!(
                    "table {} not found",
                    self.table_id()
                ))
            })
    }

    /// Why `UPDATE` cannot run, judged from a table definition.
    pub fn update_unsupported_for(
        table_info: &TableInfo,
        custom_merge_operators: bool,
    ) -> Option<UpdateUnsupported> {
        let (_, primary_keys) =
            parse_table_info_partitions(&table_info.partitions).ok()?;
        if primary_keys.iter().all(|column| column.trim().is_empty()) {
            return Some(UpdateUnsupported::NoPrimaryKey);
        }
        if custom_merge_operators {
            return Some(UpdateUnsupported::CustomMergeOperator);
        }
        let properties =
            serde_json::from_str::<LakeSoulTableProperty>(&table_info.properties).ok();
        let use_cdc = properties
            .as_ref()
            .and_then(|properties| properties.use_cdc.as_deref())
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
        let change_column = properties
            .as_ref()
            .and_then(|properties| properties.cdc_change_column.as_deref())
            .is_some_and(|value| !value.trim().is_empty());
        if use_cdc || change_column {
            return Some(UpdateUnsupported::Cdc);
        }
        let append_only = properties
            .as_ref()
            .and_then(|properties| properties.append_only.as_deref())
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
        if append_only {
            return Some(UpdateUnsupported::AppendOnly);
        }
        None
    }

    /// The primary-key columns of this table.
    pub fn primary_key_columns(&self) -> &[String] {
        &self.primary_keys
    }

    /// The range-partition columns of this table.
    pub fn range_partition_columns(&self) -> &[String] {
        &self.range_partitions
    }

    /// The hash bucket count this provider writes with.
    pub fn hash_bucket_num(&self) -> usize {
        self.io_config.hash_bucket_num()
    }

    /// Whether this table has a non-overwrite merge operator configured.
    ///
    /// `UseLast` (the default, also when configured explicitly) replaces a
    /// row's value with the newest version, which is exactly SQL `SET`;
    /// everything else (`UseLastNotNull`, `SumAll`, `SumLast`, joined
    /// variants) changes what the new value would mean.
    pub fn has_custom_merge_operators(&self) -> bool {
        self.io_config
            .merge_operators()
            .values()
            .any(|operator| operator != "UseLast")
    }

    /// Why a SQL `UPDATE` cannot run against this table, if it cannot.
    ///
    /// The verdict uses the effective configuration the scan/write path reads
    /// (table properties plus io config), not column names.
    pub fn update_unsupported(&self) -> Option<UpdateUnsupported> {
        if self.primary_keys.is_empty() {
            return Some(UpdateUnsupported::NoPrimaryKey);
        }
        if self.has_custom_merge_operators() {
            return Some(UpdateUnsupported::CustomMergeOperator);
        }
        let properties =
            serde_json::from_str::<LakeSoulTableProperty>(&self.table_info.properties)
                .ok();
        let use_cdc = properties
            .as_ref()
            .and_then(|properties| properties.use_cdc.as_deref())
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
        if use_cdc || !self.io_config.cdc_column().trim().is_empty() {
            return Some(UpdateUnsupported::Cdc);
        }
        let append_only = properties
            .as_ref()
            .and_then(|properties| properties.append_only.as_deref())
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
        if append_only {
            return Some(UpdateUnsupported::AppendOnly);
        }
        None
    }

    /// The snapshot a scan of this provider must replay, if one is fixed.
    ///
    /// The per-statement handle applies to scans of the same table. A scan
    /// of the same name bound to a different `table_id` is a recreated table
    /// and is refused rather than read from the stale snapshot.
    fn scan_snapshot(
        &self,
        session_state: &SessionState,
    ) -> DFResult<Option<Arc<Vec<PartitionInfo>>>> {
        let Some(fixed) =
            crate::write_mode::LakeSoulFixedSnapshot::from_session(session_state)
        else {
            return Ok(None);
        };
        if fixed.table_id == self.table_info.table_id {
            if !crate::write_mode::same_table_definition(
                &fixed.table_info,
                &self.table_info,
            ) {
                return Err(DataFusionError::External(Box::new(
                    crate::write_mode::WriteConflict {
                        detail: format!(
                            "table {} changed while the statement was running; \
                             retry the statement",
                            self.table_info.table_id
                        ),
                    },
                )));
            }
            return Ok(Some(Arc::clone(&fixed.partitions)));
        }
        if fixed
            .table_name
            .eq_ignore_ascii_case(&self.table_info.table_name)
            && fixed.table_namespace == self.table_info.table_namespace
        {
            return Err(DataFusionError::External(Box::new(
                crate::write_mode::WriteConflict {
                    detail: format!(
                        "table {}.{} was dropped and recreated while the statement \
                         was running; retry the statement",
                        self.table_info.table_namespace, self.table_info.table_name
                    ),
                },
            )));
        }
        Ok(None)
    }

    fn _primary_keys(&self) -> &[String] {
        &self.primary_keys
    }

    pub fn table_info(&self) -> Arc<TableInfo> {
        self.table_info.clone()
    }

    fn _table_name(&self) -> &str {
        &self.table_info.table_name
    }

    fn _table_namespace(&self) -> &str {
        &self.table_info.table_namespace
    }

    fn table_id(&self) -> &str {
        &self.table_info.table_id
    }

    pub fn options(&self) -> &ListingOptions {
        &self.listing_options
    }

    pub fn table_paths(&self) -> &Vec<ListingTableUrl> {
        &self.listing_table_paths
    }

    pub fn file_schema(&self) -> SchemaRef {
        self.file_schema.clone()
    }

    pub fn scan_schema(&self) -> SchemaRef {
        self.scan_schema.clone()
    }

    pub fn table_partition_cols(&self) -> &[(String, DataType)] {
        &self.options().table_partition_cols
    }

    /// Object metas for one partition's data files from the metadata client.
    ///
    /// The vector scan only needs `(location, size)`; the generic listing path
    /// issues one HEAD per data file (`listing_partition_info`) to learn the
    /// same size.  A 10M table ingested in 50k-row commits has ~3200 data
    /// files: 3200 HEADs (8-way concurrency) took **151 s** inside query plan
    /// setup, which dominated every cold vector query.  The catalog already
    /// records the size/modification time, so build the metas locally and fall
    /// back to HEAD only when a legacy row has no recorded size.
    async fn vector_scan_file_metas(
        &self,
        partition: &PartitionInfo,
    ) -> Result<Option<Vec<object_store::ObjectMeta>>> {
        let infos = self
            .client()
            .get_data_file_infos_of_single_partition(partition)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        if infos.iter().any(|info| info.size <= 0) {
            return Ok(None);
        }
        let mut metas = Vec::with_capacity(infos.len());
        for info in infos {
            let url = url::Url::parse(&info.path).map_err(|error| {
                DataFusionError::Execution(format!(
                    "data file path {:?}: {error}",
                    info.path
                ))
            })?;
            let location =
                object_store::path::Path::from_url_path(url.path()).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "data file path {:?}: {error}",
                        info.path
                    ))
                })?;
            let last_modified =
                chrono::DateTime::from_timestamp_millis(info.modification_time)
                    .unwrap_or_else(|| {
                        chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0)
                            .expect("unix epoch is a valid timestamp")
                    });
            metas.push(object_store::ObjectMeta {
                location,
                last_modified,
                size: info.size as u64,
                e_tag: None,
                version: None,
            });
        }
        Ok(Some(metas))
    }

    /// List the current snapshot's data files for a text-index query without
    /// issuing one object-store `HEAD` per file.
    ///
    /// The generic listing path learns each file's size with a `HEAD`; an
    /// index-backed text query only needs file
    /// identities to prove index coverage and, for an unindexed tail, to read
    /// those tail rows.  The catalog already records each file's size and
    /// modification time, so build the descriptors from metadata and fall
    /// back to `HEAD` only for legacy rows with no recorded size.  This keeps
    /// text query setup proportional to metadata volume instead of object
    /// store round trips, with no cross-query file-list cache.
    async fn list_files_for_text_scan<'a>(
        &'a self,
        ctx: &'a SessionState,
        partition_filters: &'a [Expr],
    ) -> Result<Vec<Vec<PartitionedFile>>> {
        let Some(url) = self.table_paths().first() else {
            debug!("table has no listing path; returning an empty file set");
            return Ok(Vec::new());
        };
        let store = ctx
            .runtime_env()
            .object_store(url)
            .attach(format!("{:?}", ctx.runtime_env().object_store_registry))?;

        let snapshot = match &self.read_snapshot {
            Some(_) => Some(self.read_partition_info().await.map_err(|error| {
                report!(error).attach(self.table_info().table_name.clone())
            })?),
            None => self.scan_snapshot(ctx).map_err(|error| {
                report!(error).attach(self.table_info().table_name.clone())
            })?,
        };
        let client = if snapshot.is_some() {
            Arc::new(self.client.primary_only().await)
        } else {
            self.client()
        };
        // A pinned/fixed view resolves its file list from a snapshot, not the
        // latest catalog: keep the original HEAD-backed listing there so the
        // pinned file set is identical to the generic scanner's.  Latest
        // reads use catalog-recorded sizes and never HEAD data files.
        let metadata_listing = snapshot.is_none();
        let all_partition_info = match snapshot {
            Some(partitions) => (*partitions).clone(),
            None => self
                .client
                .get_all_partition_info(self.table_id())
                .await
                .map_err(|e| report!(e).attach(self.table_info().table_name.clone()))?,
        };
        let prune_partition_info = prune_partitions(
            all_partition_info,
            partition_filters,
            self.table_partition_cols(),
        )
        .await
        .map_err(|report| report.attach(self.table_info().table_name.clone()))?;

        // List partitions concurrently, as the generic scanner does, so a
        // partitioned text table does not pay one metadata round trip per
        // partition in series.  `join_all` keeps the partition order stable.
        let listings = prune_partition_info.into_iter().map(|partition| {
            let store = store.clone();
            let client = client.clone();
            async move {
                let object_metas = match if metadata_listing {
                    self.vector_scan_file_metas(&partition).await?
                } else {
                    None
                } {
                    Some(object_metas) => object_metas,
                    None => {
                        let (returned, object_metas) = listing_partition_info(
                            partition.clone(),
                            store.as_ref(),
                            client,
                        )
                        .await
                        .map_err(|report| {
                            report.attach(self.table_info().table_name.clone())
                        })?;
                        debug_assert_eq!(
                            returned.partition_desc,
                            partition.partition_desc
                        );
                        object_metas
                    }
                };
                Ok::<_, rootcause::Report>((partition, object_metas))
            }
        });
        let listed = futures::future::join_all(listings).await;
        let mut file_groups = Vec::with_capacity(listed.len());
        for result in listed {
            let (partition, object_metas) = result?;
            let cols = self.table_partition_cols().iter().map(|x| x.0.as_str());
            let parsed =
                parse_partitions_for_partition_desc(&partition.partition_desc, cols);
            let partition_values = parsed
                .into_iter()
                .flatten()
                .zip(self.table_partition_cols())
                .map(|(parsed, (_, datatype))| {
                    lakesoul_io::helpers::into_scalar_value(parsed, datatype).map_err(
                        |error| {
                            DataFusionError::Execution(format!(
                                "partition value {parsed:?}: {error}"
                            ))
                        },
                    )
                })
                .collect::<Result<Vec<_>, DataFusionError>>()?;
            let files: Vec<PartitionedFile> = object_metas
                .into_iter()
                .map(|object_meta| {
                    PartitionedFile::new_from_meta(object_meta)
                        .with_partition_values(partition_values.clone())
                })
                .collect();
            file_groups.push(files);
        }
        Ok(file_groups)
    }

    /// List the current snapshot's files for the vector scan path.
    ///
    /// Same result as the regular scan's file listing, but the file list of
    /// each partition version is cached: the version is immutable once
    /// published, so a warm vector query only pays the (cheap) partition-info
    /// query instead of re-issuing the data-file query and one HEAD per file.
    async fn list_files_for_vector_scan<'a>(
        &'a self,
        ctx: &'a SessionState,
        partition_filters: &'a [Expr],
    ) -> Result<Vec<VectorScanPartitionFiles>> {
        let Some(url) = self.table_paths().first() else {
            return Ok(Vec::new());
        };
        let store = ctx
            .runtime_env()
            .object_store(url)
            .attach(format!("{:?}", ctx.runtime_env().object_store_registry))?;
        let all_partition_info = self
            .read_partition_info()
            .await
            .map_err(|e| report!(e).attach(self.table_info().table_name.clone()))?;
        let all_partition_info = (*all_partition_info).clone();
        let prune_partition_info = prune_partitions(
            all_partition_info,
            partition_filters,
            self.table_partition_cols(),
        )
        .await
        .map_err(|report| report.attach(self.table_info().table_name.clone()))?;
        let mut file_groups = Vec::with_capacity(prune_partition_info.len());
        for partition in prune_partition_info {
            let key = crate::vector_query_source::VectorQuerySource::listing_key(
                &self.table_info,
                &partition,
            );
            if let Some(files) = cached_partition_listing(&key) {
                file_groups.push(VectorScanPartitionFiles {
                    table_root: self.table_info.table_path.clone(),
                    partition_desc: partition.partition_desc.clone(),
                    partition: partition.clone(),
                    files: (*files).clone(),
                });
                continue;
            }
            let (partition, object_metas) = match self
                .vector_scan_file_metas(&partition)
                .await?
            {
                Some(object_metas) => (partition, object_metas),
                None => listing_partition_info(partition, store.as_ref(), self.client())
                    .await
                    .map_err(|report| {
                        report.attach(self.table_info().table_name.clone())
                    })?,
            };
            let cols = self.table_partition_cols().iter().map(|x| x.0.as_str());
            let parsed =
                parse_partitions_for_partition_desc(&partition.partition_desc, cols);
            let partition_values = parsed
                .into_iter()
                .flatten()
                .zip(self.table_partition_cols())
                .map(|(parsed, (_, datatype))| {
                    lakesoul_io::helpers::into_scalar_value(parsed, datatype).map_err(
                        |error| {
                            DataFusionError::Execution(format!(
                                "partition value {parsed:?}: {error}"
                            ))
                        },
                    )
                })
                .collect::<Result<Vec<_>, DataFusionError>>()?;
            let files: Vec<PartitionedFile> = object_metas
                .into_iter()
                .map(|object_meta| {
                    PartitionedFile::new_from_meta(object_meta)
                        .with_partition_values(partition_values.clone())
                })
                .collect();
            let files = Arc::new(files);
            store_partition_listing(key, Arc::clone(&files));
            file_groups.push(VectorScanPartitionFiles {
                table_root: self.table_info.table_path.clone(),
                partition_desc: partition.partition_desc.clone(),
                partition: partition.clone(),
                files: (*files).clone(),
            });
        }
        Ok(file_groups)
    }

    /// Search several query vectors against the table's current snapshot.
    ///
    /// All queries share the snapshot resolved at call time: its files are
    /// listed once, every bucket's index is probed once for the whole group,
    /// and the candidate rows are verified with one native-reader pass per
    /// bucket — or skipped when the index provably covers the snapshot and
    /// the table cannot hold delete tombstones.  Returns the primary keys of
    /// the top-k neighbours per query, ranked by the index distance
    /// (index-only ordering), exactly like the single-query path.
    pub async fn vector_batch_search(
        &self,
        state: &SessionState,
        request: &crate::vector_batch::VectorBatchRequest,
    ) -> DFResult<Vec<Vec<i64>>> {
        if self.has_custom_merge_operators() {
            return Err(DataFusionError::NotImplemented("vector batch acceleration requires overwrite merge semantics; use the ordinary LakeSoul scan for custom merge operators".into()));
        }
        // SQL and the Python native entry share the same snapshot-bound engine
        // for eligible tables. Preserve the older verification path only for
        // table capabilities this new SQL contract explicitly cannot serve.
        match crate::vector_batch::native::NativeBatchSnapshot::prepare(
            self,
            state,
            &request.column,
            &request.metric,
        )
        .await
        {
            Ok(snapshot) => {
                let options = crate::vector_batch::native::NativeBatchOptions {
                    top_k: request.top_k,
                    nprobe: request.nprobe,
                    exact: request.exact,
                    exact_overfetch: request.exact_overfetch,
                    parallelism: if request.parallelism <= 1 {
                        0
                    } else {
                        request.parallelism
                    },
                    ..Default::default()
                };
                options.validate()?;
                let local_default = if options.exact {
                    crate::vector_batch::native::MAX_EXACT_RERANK_QUERIES
                } else {
                    256
                };
                let mut chunk_size = if request.batch_size == 0 {
                    local_default
                } else {
                    request.batch_size.min(local_default)
                }
                .max(1)
                .min(request.queries.len().max(1));
                while chunk_size > 1
                    && snapshot.estimated_work_bytes(chunk_size, &options)?
                        > options.memory_bytes
                {
                    chunk_size /= 2;
                }
                let mut results = Vec::with_capacity(request.queries.len());
                let cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
                for queries in request.queries.chunks(chunk_size.max(1)) {
                    let hits = snapshot
                        .search(queries, &options, Arc::clone(&cancel))
                        .await?;
                    results.extend(
                        hits.into_iter()
                            .map(|query| query.into_iter().map(|hit| hit.id).collect()),
                    );
                }
                return Ok(results);
            }
            Err(DataFusionError::NotImplemented(reason)) => {
                if std::env::var("LAKESOUL_VECTOR_QUERY_TRACE").is_ok() {
                    eprintln!("VECTOR_QUERY_FALLBACK reason={reason}");
                }
            }
            Err(error) => {
                if std::env::var("LAKESOUL_VECTOR_QUERY_TRACE").is_ok() {
                    eprintln!("VECTOR_QUERY_FALLBACK error={error}");
                }
                return Err(error);
            }
        }
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        let t_batch = std::time::Instant::now();
        let file_groups = self
            .list_files_for_vector_scan(state, &[])
            .await
            .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
        let list_ms = t_batch.elapsed().as_secs_f64() * 1000.0;
        let Some(table_path) = self.table_paths().first() else {
            return Err(DataFusionError::Execution(
                "table has no path for a vector batch search".to_string(),
            ));
        };
        let object_store_url = table_path.object_store();
        let store = state
            .runtime_env()
            .object_store(object_store_url.clone())
            .map_err(|error| {
                DataFusionError::External(
                    rootcause::report!("failed to get object store: {}", error)
                        .into_boxed_error(),
                )
            })?;
        let files: Vec<String> = file_groups
            .iter()
            .flat_map(|partition| &partition.files)
            .map(|file| {
                crate::datasource::file_format::vector_search_exec::file_uri(
                    &object_store_url,
                    &file.object_meta.location,
                )
            })
            .collect();
        // The exact batch re-rank reads the stored vectors straight from the
        // data files, so the object-store location of every file is passed
        // along with its URI.
        let locations: Vec<object_store::path::Path> = file_groups
            .iter()
            .flat_map(|partition| &partition.files)
            .map(|file| file.object_meta.location.clone())
            .collect();
        let identities = file_groups
            .iter()
            .flat_map(|partition| {
                partition.files.iter().map(|file| {
                    let bucket_id = lakesoul_io::helpers::extract_hash_bucket_id(
                        file.object_meta.location.as_ref(),
                    )
                    .ok_or_else(|| {
                        DataFusionError::NotImplemented(
                            "batch files need hash bucket identities".into(),
                        )
                    })?;
                    Ok(VectorShardIdentity {
                        table_root: partition.table_root.clone(),
                        partition_desc: partition.partition_desc.clone(),
                        bucket_id,
                    })
                })
            })
            .collect::<DFResult<Vec<_>>>()?;
        let table_prefix = &self.table_info.table_path;
        // The batch ranking follows the metric the request declares; it has
        // to agree with the index the table actually built, or the candidates
        // and the exact scores would disagree.
        let index_metric = self
            .vector_index_configs
            .iter()
            .find(|config| config.column == request.column)
            .map(|config| config.params.metric.to_uppercase());
        let request_metric = request.metric.to_uppercase();
        if index_metric.as_deref() != Some(request_metric.as_str()) {
            return Err(DataFusionError::NotImplemented(format!(
                "batch vector search metric {:?} does not match the index of \
                 column '{}': {:?}",
                request.metric, request.column, index_metric
            )));
        }
        let results = crate::vector_batch::search_vector_batch_with_shard_identities(
            &self.client.vector_index_catalog(),
            &store,
            table_prefix,
            &files,
            &locations,
            &identities,
            &self.file_schema(),
            &self.primary_keys,
            &self.io_config.cdc_column(),
            request,
        )
        .await?;
        if profile {
            debug!(
                list_ms,
                search_ms = t_batch.elapsed().as_secs_f64() * 1000.0 - list_ms,
                total_ms = t_batch.elapsed().as_secs_f64() * 1000.0,
                files = files.len(),
                queries = request.queries.len(),
                "profiled vector batch entry"
            );
        }
        Ok(results)
    }

    #[instrument(
        name = "vector_index_plan",
        level = "info",
        skip_all,
        fields(
            table_id = %self.table_id(),
            columns = %request
                .columns
                .iter()
                .map(|column| column.column.as_str())
                .collect::<Vec<_>>()
                .join("+"),
            metric = %request
                .columns
                .first()
                .map(|column| column.metric.as_str())
                .unwrap_or("L2"),
            top_k = request.top_k,
            partition_filter_count = partition_filters.len(),
            outcome = tracing::field::Empty,
            fallback_reason = tracing::field::Empty,
            bucket_group_count = tracing::field::Empty,
        ),
        err
    )]

    async fn try_build_vector_search_exec(
        &self,
        session_state: &SessionState,
        request: crate::udf::vector_search_marker::VectorSearchRequest,
        partition_filters: &[Expr],
        limit: Option<usize>,
        projection: Option<&[usize]>,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let record_fallback = |reason: &'static str| {
            let span = tracing::Span::current();
            span.record("outcome", "fallback");
            span.record("fallback_reason", reason);
            record_index_fallback("vector", reason);
            debug!(reason, "vector index unavailable; using regular scan");
        };
        if self.has_custom_merge_operators() {
            record_fallback("custom_merge_semantics");
            return Ok(None);
        }
        if crate::vector_maintenance::balanced_policy_enabled(&self.table_info.properties)
            && !crate::vector_maintenance::balanced_visibility_supported(
                &self.table_info.properties,
            )
        {
            record_fallback("unsupported_visibility");
            return Ok(None);
        }

        // The index shards describe published files only: a staged write of
        // the open block is invisible to them. The exact scan below sees it,
        // so the indexed plan is refused while the block has staged writes.
        if self.block_has_staged_writes() {
            record_fallback("staged_writes");
            return Ok(None);
        }
        if self.primary_keys.is_empty() {
            record_fallback("missing_primary_key");
            return Ok(None);
        }
        // Every searched column must be declared in the table's
        // `vector_index_columns` property (with a compatible metric), exist
        // in the file schema and be of a vector type.
        for column in &request.columns {
            let metric = column.metric.to_uppercase();
            if !matches!(metric.as_str(), "L2" | "IP") {
                record_fallback("unsupported_metric");
                return Ok(None);
            }
            if request.order_by && request.columns.len() > 1 {
                // Fusing several columns' index distances into one ordering
                // needs comparable distances: every column must use the same
                // metric (the rule already enforces this; a hand-built marker
                // may not).  Both L2 and IP work: the reader converts each
                // per-column score into a distance (sqrt for L2, negated dot
                // for IP) before the weighted sum.
                let first = request.columns[0].metric.to_uppercase();
                if request
                    .columns
                    .iter()
                    .any(|candidate| candidate.metric.to_uppercase() != first)
                {
                    record_fallback("unsupported_metric");
                    return Ok(None);
                }
            }
            let Some(declared) = self
                .vector_index_configs
                .iter()
                .find(|c| c.column == column.column)
            else {
                record_fallback("index_not_declared");
                return Ok(None);
            };
            if declared.params.metric.to_uppercase() != metric {
                record_fallback("metric_mismatch");
                return Ok(None);
            }
            let vec_field = match self.file_schema.field_with_name(&column.column) {
                Ok(field) => field,
                Err(_) => {
                    record_fallback("column_not_found");
                    return Ok(None);
                }
            };
            if !is_vector_type(vec_field.data_type()) {
                record_fallback("invalid_column_type");
                return Ok(None);
            }
        }
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        let t_scan = std::time::Instant::now();
        let partitioned_file_lists = self
            .list_files_for_vector_scan(session_state, partition_filters)
            .await
            .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
        let list_ms = t_scan.elapsed().as_secs_f64() * 1000.0;
        if partitioned_file_lists.is_empty() {
            record_fallback("no_files");
            return Ok(None);
        }

        let mut groups = Vec::with_capacity(partitioned_file_lists.len());
        let mut partition_values = Vec::with_capacity(partitioned_file_lists.len());
        let mut shard_identities = Vec::with_capacity(partitioned_file_lists.len());
        for partition in &partitioned_file_lists {
            let files = &partition.files;
            // The native reader searches the index shard of *one* hash
            // bucket per reader, so split each partition's files by bucket.
            let mut by_bucket: std::collections::BTreeMap<u32, Vec<PartitionedFile>> =
                std::collections::BTreeMap::new();
            for file in files {
                let Some(bucket) = lakesoul_io::helpers::extract_hash_bucket_id(
                    file.object_meta.location.as_ref(),
                ) else {
                    record_fallback("missing_bucket_identity");
                    return Ok(None);
                };
                by_bucket.entry(bucket).or_default().push(file.clone());
            }
            for (bucket_id, bucket_files) in by_bucket {
                let values = bucket_files
                    .first()
                    .map(|f| f.partition_values.clone())
                    .unwrap_or_default();
                groups.push(bucket_files);
                partition_values.push(values);
                shard_identities.push(VectorShardIdentity {
                    table_root: partition.table_root.clone(),
                    partition_desc: partition.partition_desc.clone(),
                    bucket_id,
                });
            }
        }

        // A table can keep its `vector_index_columns` declaration while the
        // index has been dropped (keep_declaration=true).  Publishing a
        // vector-search exec with no control-plane shard would fail later in
        // the distance-ordering path; fall back to the regular scan instead.
        let shards = self
            .client
            .vector_index_catalog()
            .list_shards_under(&self.table_info.table_path)
            .await
            .map_err(|error| {
                DataFusionError::External(
                    rootcause::report!("failed to list vector index shards: {error}")
                        .into_boxed_error(),
                )
            })?;
        if shards.is_empty() {
            record_fallback("index_missing");
            return Ok(None);
        }
        // The declaration can also outlive a single partition's index (a
        // partition-scoped `drop_vector_index`).  An index-only ordering over
        // a partition whose shards are gone has no distance to sort by, so
        // that scan falls back to the regular merge-on-read path.
        for identity in &shard_identities {
            for column in &request.columns {
                let expected =
                    identity
                        .prefix_for_column(&column.column)
                        .map_err(|error| {
                            DataFusionError::External(error.into_boxed_error())
                        })?;
                let legacy = identity.legacy_prefix_for_column(&column.column).ok();
                let present = shards.iter().any(|shard| {
                    let shard = shard.trim_end_matches('/');
                    shard == expected.trim_end_matches('/')
                        || legacy
                            .as_deref()
                            .is_some_and(|legacy| shard == legacy.trim_end_matches('/'))
                });
                if !present {
                    // Physical/legacy entries are not aliases for this logical
                    // shard. Keep the conservative full-scan fallback.
                    record_fallback("index_missing");
                    return Ok(None);
                }
            }
        }

        let bucket_group_count = groups.len();
        let span = tracing::Span::current();
        span.record("outcome", "selected");
        span.record("bucket_group_count", bucket_group_count as u64);
        record_index_selected("vector");

        // Honour the scan projection: the reader must not read columns the
        // plan above does not need — with index-only ordering the stored
        // vector column is not referenced at all.  Primary keys and the CDC
        // column stay in the read schema because merge-on-read needs them;
        // the result is projected back to the requested columns below.
        let projection_indices = self.scan_projection(projection)?;
        let scan_schema = project_schema(&self.scan_schema, projection_indices.as_ref())?;
        let mut merged_projection = compute_project_column_indices(
            self.scan_schema.clone(),
            scan_schema.clone(),
            &self.primary_keys,
            &self.io_config.cdc_column(),
        )
        .unwrap_or_else(|| (0..self.scan_schema.fields().len()).collect());
        // Weighted fusion over several columns is ranked from the stored
        // vectors (one column's index distance cannot order the sum and the
        // optimizer removed the distance sort), so the scan must carry every
        // searched vector column even when the projection does not reference
        // them.  Single-column index-only ordering keeps the projection-led
        // read: there the index distances are the whole ordering.
        if request.order_by && !request.is_single() {
            for column in &request.columns {
                if let Ok(index) = self.scan_schema.index_of(&column.column)
                    && !merged_projection.contains(&index)
                {
                    merged_projection.push(index);
                }
            }
            merged_projection.sort_unstable();
            merged_projection.dedup();
        }
        let merged_schema = project_schema(&self.scan_schema, Some(&merged_projection))?;
        let partition_names: std::collections::HashSet<&str> = self
            .table_partition_cols()
            .iter()
            .map(|(name, _)| name.as_str())
            .collect();
        let projected_file_schema = Arc::new(Schema::new_with_metadata(
            merged_schema
                .fields()
                .iter()
                .filter(|field| !partition_names.contains(field.name().as_str()))
                .cloned()
                .collect::<Vec<_>>(),
            self.file_schema.metadata().clone(),
        ));

        // The pushdown rule matched a `Filter` between this scan and the
        // distance sort; compile its predicate here so the scan can evaluate
        // it on its candidates and widen the probe until enough rows match.
        // A predicate that cannot be compiled over the data columns (for
        // example one touching a partition column) leaves the reader path in
        // charge.
        let filter = match request.filter.as_ref() {
            Some(predicate) => DFSchema::try_from(Arc::clone(&merged_schema))
                .ok()
                .and_then(|schema| {
                    create_physical_expr(
                        predicate,
                        &schema,
                        session_state.execution_props(),
                        &PhysicalPlanningContext::default(),
                    )
                    .ok()
                }),
            None => None,
        };
        // On a CDC table a candidate key can be a delete tombstone: give the
        // scan the `cdc_column != 'delete'` predicate so the candidate path
        // drops it before ranking, exactly like the merge-on-read filter above.
        let cdc_filter = {
            let cdc_column = self.io_config.cdc_column();
            if cdc_column.is_empty() {
                None
            } else {
                let predicate = Expr::Column(
                    datafusion::common::Column::new_unqualified(cdc_column.to_string()),
                )
                .not_eq(Expr::Literal(
                    ScalarValue::Utf8(Some("delete".to_string())),
                    None,
                ));
                DFSchema::try_from(Arc::clone(&merged_schema))
                    .ok()
                    .and_then(|schema| {
                        create_physical_expr(
                            &predicate,
                            &schema,
                            session_state.execution_props(),
                            &PhysicalPlanningContext::default(),
                        )
                        .ok()
                    })
            }
        };
        // The CDC change column is an internal merge/filter input. It is part
        // of the candidate schema only; when the query did not project it, the
        // scan's output schema must not expose it, otherwise a CDC table could
        // never take the primary-key-only index-only path.
        let cdc_column = self.io_config.cdc_column();
        let cdc_requested =
            !cdc_column.is_empty() && scan_schema.field_with_name(&cdc_column).is_ok();
        let output_schema = if cdc_requested {
            Arc::clone(&merged_schema)
        } else {
            Arc::new(Schema::new_with_metadata(
                merged_schema
                    .fields()
                    .iter()
                    .filter(|field| field.name() != cdc_column.as_str())
                    .cloned()
                    .collect::<Vec<_>>(),
                merged_schema.metadata().clone(),
            ))
        };
        let exec = crate::datasource::file_format::LakeSoulVectorSearchExec::try_new(
            output_schema,
            merged_schema.clone(),
            projected_file_schema,
            self.table_partition_cols().to_vec(),
            groups,
            partition_values,
            self.table_paths()[0].object_store(),
            self.primary_keys.clone(),
            self.io_config.object_store_options().clone(),
            self.io_config.cdc_column(),
            request,
            filter,
            cdc_filter,
            limit,
            self.client.vector_index_catalog(),
            crate::vector_index::vector_index_epoch(&self.table_info.properties),
        )?
        .with_shard_identities(shard_identities)?
        .with_source_client(Arc::clone(&self.client))
        .with_query_source(crate::vector_query_source::VectorQuerySource::new(
            Arc::clone(&self.table_info),
            partitioned_file_lists
                .iter()
                .map(|part| part.partition.clone())
                .collect(),
        ))
        .with_verified_source_mode(true)
        .with_verified_fallback_schema(Arc::clone(&self.file_schema));
        let exec: Arc<dyn ExecutionPlan> = Arc::new(exec);
        if profile {
            debug!(
                list_ms,
                build_ms = t_scan.elapsed().as_secs_f64() * 1000.0 - list_ms,
                "built vector search exec"
            );
        }
        if Self::needs_output_projection(&scan_schema, &merged_schema) {
            let mut projection_expr = vec![];
            for field in scan_schema.fields() {
                projection_expr.push((
                    datafusion::physical_expr::expressions::col(
                        field.name(),
                        exec.schema().as_ref(),
                    )?,
                    field.name().clone(),
                ));
            }
            return Ok(Some(Arc::new(ProjectionExec::try_new(
                projection_expr,
                exec,
            )?)));
        }
        Ok(Some(exec))
    }

    /// Build the text-index candidate scan for a marker request.
    ///
    /// Returns `Ok(None)` when the request cannot be served — no primary
    /// key, no `text_index_columns` entry for the column, a non-text column,
    /// or an empty scan — in which case the caller runs the regular full
    /// scan and the exact `text_match` predicate filters it.
    #[instrument(
        name = "text_index_plan",
        level = "info",
        skip_all,
        fields(
            table_id = %self.table_id(),
            column = %request.column.as_str(),
            top_k = request.top_k,
            order_by = request.order_by,
            expose_score = request.expose_score,
            partition_filter_count = partition_filters.len(),
            outcome = tracing::field::Empty,
            fallback_reason = tracing::field::Empty,
            bucket_group_count = tracing::field::Empty,
        ),
        err
    )]
    async fn try_build_text_search_exec(
        &self,
        session_state: &SessionState,
        request: crate::udf::text_search_marker::TextSearchRequest,
        partition_filters: &[Expr],
        _limit: Option<usize>,
        projection: Option<&[usize]>,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let record_fallback = |reason: &'static str| {
            let span = tracing::Span::current();
            span.record("outcome", "fallback");
            span.record("fallback_reason", reason);
            record_index_fallback("text", reason);
            debug!(reason, "text index unavailable; using regular scan");
        };

        // See the vector path: index shards hold published files only.
        if self.block_has_staged_writes() {
            record_fallback("staged_writes");
            return Ok(None);
        }
        if self.primary_keys.is_empty() {
            record_fallback("missing_primary_key");
            return Ok(None);
        }
        let Some(declared) = self
            .text_index_configs
            .iter()
            .find(|c| c.column == request.column)
        else {
            record_fallback("index_not_declared");
            return Ok(None);
        };
        let Ok(field) = self.file_schema.field_with_name(&request.column) else {
            record_fallback("column_not_found");
            return Ok(None);
        };
        if !matches!(
            field.data_type(),
            arrow::datatypes::DataType::Utf8
                | arrow::datatypes::DataType::LargeUtf8
                | arrow::datatypes::DataType::Utf8View
        ) {
            record_fallback("invalid_column_type");
            return Ok(None);
        }
        let partitioned_file_lists = self
            .list_files_for_text_scan(session_state, partition_filters)
            .await
            .map_err(|report| DataFusionError::External(report.into_boxed_error()))?;
        let mut groups = Vec::with_capacity(partitioned_file_lists.len());
        let mut partition_values = Vec::with_capacity(partitioned_file_lists.len());
        for files in &partitioned_file_lists {
            let mut by_bucket: std::collections::BTreeMap<u32, Vec<PartitionedFile>> =
                std::collections::BTreeMap::new();
            for file in files {
                let bucket = lakesoul_io::helpers::extract_hash_bucket_id(
                    file.object_meta.location.as_ref(),
                )
                .unwrap_or(0);
                by_bucket.entry(bucket).or_default().push(file.clone());
            }
            for bucket_files in by_bucket.into_values() {
                let values = bucket_files
                    .first()
                    .map(|f| f.partition_values.clone())
                    .unwrap_or_default();
                groups.push(bucket_files);
                partition_values.push(values);
            }
        }
        if groups.is_empty() {
            record_fallback("no_files");
            // No active file can match.  Returning an explicit empty plan
            // keeps an ordered text query valid for an empty table or an
            // empty partition; falling back would hit the ordered-scan guard
            // after the planner removed its Sort.  Grouping can be empty even
            // when the listing returned an empty file set for a partition.
            let projection_indices = self.scan_projection(projection)?;
            let projected_schema =
                project_schema(&self.scan_schema, projection_indices.as_ref())?;
            return Ok(Some(Arc::new(EmptyExec::new(projected_schema))));
        }

        let bucket_group_count = groups.len();
        let span = tracing::Span::current();
        span.record("outcome", "selected");
        span.record("bucket_group_count", bucket_group_count as u64);
        record_index_selected("text");

        let catalog = self.client.index_catalog::<lakesoul_text::TextSplitEntry>(
            lakesoul_common::IndexKind::Text,
        );
        // Honour the scan projection for partitioned and non-partitioned
        // tables alike. The reader still receives the full file schema (plus
        // partition columns, which it materialises) so verification can read
        // the text column; the executor projects its output to this schema.
        let projection_indices = self.scan_projection(projection)?;
        let projected_schema =
            project_schema(&self.scan_schema, projection_indices.as_ref())?;
        let exec = crate::datasource::file_format::LakeSoulTextSearchExec::try_new(
            projected_schema,
            self.file_schema.clone(),
            self.table_partition_cols().to_vec(),
            groups,
            partition_values,
            self.table_paths()[0].object_store(),
            self.primary_keys.clone(),
            self.io_config.object_store_options().clone(),
            self.io_config.cdc_column(),
            declared.to_text_index_config(),
            request,
            catalog,
        )?;
        Ok(Some(Arc::new(exec)))
    }

    fn build_partitioned_exec(
        partitioned_execs: Vec<Arc<dyn ExecutionPlan>>,
        empty_schema: SchemaRef,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        match partitioned_execs.len() {
            0 => Ok(Arc::new(EmptyExec::new(empty_schema))),
            1 => Ok(partitioned_execs[0].clone()),
            _ => UnionExec::try_new(partitioned_execs),
        }
    }
}

/// What one predicate may be used for when scanning a LakeSoul table.
///
/// The roles are independent by design. A predicate can be safe for metadata
/// pruning while being unsafe to evaluate per file, and a predicate can be
/// safe to push below the merge while being useless for pruning:
///
/// - `partition_pruning`: every referenced column is a range-partition
///   column, so the predicate can be evaluated exactly on the partition
///   values and whole work units whose values cannot match can be dropped
///   before any file is opened. This does *not* imply the predicate may be
///   evaluated below the merge, and it does not depend on the table having
///   primary keys or on row-level pushdown being enabled.
/// - `pre_merge_pushdown`: the predicate is row-invariant across every
///   version of a merge key (primary-key columns) or the table has no merge
///   at all, *and* row-level/`FileSource` pushdown is enabled. Only such
///   predicates may be forwarded to `FileSource::try_pushdown_filters`.
///   `pushdown_filters` gates this role; it never gates `partition_pruning`.
/// - `pk_candidates`: the predicate references only primary-key columns and
///   may feed the primary-key candidate / row-locator path. Like pruning,
///   this is independent of row-level pushdown.
///
/// A predicate with none of the roles stays above the scan; for a
/// merge-on-read table it is evaluated by the `FilterExec` DataFusion keeps
/// because `supports_filters_pushdown` never returns `Exact`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct FilterRole {
    partition_pruning: bool,
    pre_merge_pushdown: bool,
    pk_candidates: bool,
}

/// Whether every column referenced by `expr` is one of `columns`.
///
/// A predicate without columns (a constant) is not classified: it cannot
/// prune partitions and carries no version semantics, so DataFusion's own
/// `FilterExec` handles it.
fn columns_within(expr: &Expr, columns: &[String]) -> bool {
    let refs = expr.column_refs();
    !refs.is_empty() && refs.iter().all(|col| columns.contains(&col.name))
}

/// Classifies one predicate against the table's key layout and the
/// row-level pushdown option.
///
/// Callers pass the *conjuncts* of their filter list: DataFusion splits
/// top-level `AND` predicates before asking `supports_filters_pushdown`, and
/// `LakeSoulTableProvider::scan` splits them again so that a direct caller of
/// the trait method gets the same independent treatment (`part = 0 AND v > 3`
/// must prune by `part` while leaving `v > 3` above the merge).
fn classify_filter(
    pushdown_filters: bool,
    primary_keys: &[String],
    range_partitions: &[String],
    expr: &Expr,
) -> FilterRole {
    let range_only = columns_within(expr, range_partitions);
    let pk_only = columns_within(expr, primary_keys);
    FilterRole {
        // Metadata pruning is independent of the primary keys and of the
        // row-level pushdown option.
        partition_pruning: range_only,
        // Safety: without a merge the per-file scans are concatenated, so
        // every predicate is safe below the scan; with a merge only
        // primary-key predicates are row-invariant across versions. Policy:
        // row-level/FileSource pushdown must also be enabled. A range
        // predicate may drop whole work units, but it is deliberately *not*
        // pushed into the per-file scans — "safe to prune" and "safe to
        // evaluate on one version of a row" are different questions.
        pre_merge_pushdown: pushdown_filters && (primary_keys.is_empty() || pk_only),
        // The row locator is a separate optimization from FileSource
        // pushdown, so it is not gated by `pushdown_filters`.
        pk_candidates: pk_only,
    }
}

/// A filter list split into its independent uses for one scan.
///
/// The predicates not selected for any role remain for DataFusion's own
/// `FilterExec` above the scan; `LakeSoulTableProvider::scan` never forwards
/// the complete filter list to a `FileSource`.
#[derive(Debug, Default)]
struct ClassifiedFilters {
    /// Predicates that may be evaluated on range-partition values to drop
    /// whole work units before any file is opened.
    partition_pruning: Vec<Expr>,
    /// Predicates that may be forwarded to `FileSource::try_pushdown_filters`
    /// (already gated by `pushdown_filters`): row-invariant predicates below
    /// `MergeParquetExec`, or every predicate when there is no merge.
    pre_merge_pushdown: Vec<Expr>,
    /// Predicates that may feed the primary-key candidate / row locator.
    pk_candidates: Vec<Expr>,
}

impl ClassifiedFilters {
    /// Splits `filters` into conjuncts and classifies each one on its own, so
    /// a conjunction never forces one predicate's safety onto another.
    fn classify(
        pushdown_filters: bool,
        filters: &[Expr],
        primary_keys: &[String],
        range_partitions: &[String],
    ) -> Self {
        let mut classified = Self::default();
        for expr in filters.iter().flat_map(|filter| split_conjunction(filter)) {
            let role =
                classify_filter(pushdown_filters, primary_keys, range_partitions, expr);
            if role.partition_pruning {
                classified.partition_pruning.push(expr.clone());
            }
            if role.pre_merge_pushdown {
                classified.pre_merge_pushdown.push(expr.clone());
            }
            if role.pk_candidates {
                classified.pk_candidates.push(expr.clone());
            }
        }
        classified
    }
}

/// The DataFusion verdict for one predicate.
///
/// `Inexact` predicates are added to `TableScan.filters` (so `scan` can use
/// them for pruning, the row locator, or an enabled row-level pushdown) while
/// DataFusion keeps its own `FilterExec` for correctness. `Unsupported`
/// predicates never reach `scan`; DataFusion evaluates them above the scan.
/// Nothing is ever `Exact`: the file-level filters are best-effort, so
/// DataFusion must always re-check.
fn filter_pushdown_verdict(
    pushdown_filters: bool,
    primary_keys: &[String],
    range_partitions: &[String],
    expr: &Expr,
) -> TableProviderFilterPushDown {
    let role = classify_filter(pushdown_filters, primary_keys, range_partitions, expr);
    // Anything `scan` can use must reach it, including range predicates used
    // only for metadata pruning and primary-key predicates used only by the
    // row locator. DataFusion does not pass `Unsupported` predicates to
    // `TableProvider::scan`.
    if role.partition_pruning || role.pre_merge_pushdown || role.pk_candidates {
        TableProviderFilterPushDown::Inexact
    } else {
        TableProviderFilterPushDown::Unsupported
    }
}

#[async_trait]
impl TableProvider for LakeSoulTableProvider {
    fn schema(&self) -> SchemaRef {
        self.logical_schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn statistics(&self) -> Option<Statistics> {
        let bytes = self.estimated_bytes?;
        let mut statistics = Statistics::new_unknown(&self.logical_schema);
        statistics.total_byte_size = Precision::Inexact(bytes);
        Some(statistics)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        let verdicts = filters
            .iter()
            .map(|filter| {
                filter_pushdown_verdict(
                    self.pushdown_filters,
                    &self.primary_keys,
                    &self.range_partitions,
                    filter,
                )
            })
            .collect::<Vec<_>>();
        trace!(
            filter_count = filters.len(),
            ?filters,
            ?verdicts,
            "evaluated filter pushdown"
        );
        Ok(verdicts)
    }

    #[instrument(
        name = "table_insert_plan",
        level = "info",
        skip_all,
        fields(
            table_id = %self.table_id(),
            table_name = %self._table_name(),
            insert_op = ?insert_op,
        ),
        err
    )]
    // The async wrapper is needed to coerce the inner future to 'async_trait.
    #[allow(clippy::redundant_async_block)]
    fn insert_into<'life0, 'life1, 'async_trait>(
        &'life0 self,
        state: &'life1 dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> futures::future::BoxFuture<'async_trait, DFResult<Arc<dyn ExecutionPlan>>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        let state = state.as_any().downcast_ref::<SessionState>().unwrap();
        // Sink related option, apart from format
        let config = FileSinkConfig {
            original_url: "".to_string(),
            object_store_url: self.table_paths()[0].object_store(),
            table_paths: self.table_paths().clone(),
            file_group: FileGroup::new(vec![]),
            output_schema: self.schema(),
            table_partition_cols: self.options().table_partition_cols.clone(),
            insert_op,
            keep_partition_by_columns: false,
            // The table's own format decides the sink's file extension; the
            // LakeSoul sink writes one file per input partition itself.
            // Actually, we don't need to set `file_extension` here, as the
            // LakeSoul sink will set it to the table's format extension.
            file_extension: self.options().format.get_ext(),
            file_output_mode: FileOutputMode::Automatic,
        };

        let _unsorted: Vec<Vec<Expr>> = vec![];
        // todo: fix this
        let order_requirements = None;

        let future = self.options().format.create_writer_physical_plan(
            input,
            state,
            config,
            order_requirements,
        );
        Box::pin(async move { future.await })
    }

    #[instrument(
        name = "table_scan",
        level = "info",
        skip_all,
        fields(
            table_id = %self.table_id(),
            table_name = %self._table_name(),
            filter_count = filters.len(),
            projection = ?projection,
            limit = ?limit,
        ),
        err
    )]
    async fn scan(
        &self,
        session_state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr], // TODO
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.scan_inner(session_state, projection, filters, limit, None)
            .await
    }
}

impl LakeSoulTableProvider {
    /// Scan exactly the files already listed for this partition, including
    /// transaction-local changes. Do not re-list or prune them by SQL values.
    pub(crate) async fn scan_fixed_partition(
        &self,
        session: &dyn Session,
        projection: Option<&[usize]>,
        partition: &(PartitionInfo, Vec<DataFileInfo>),
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.scan_inner(session, projection, &[], None, Some(partition))
            .await
    }

    async fn scan_inner(
        &self,
        session_state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
        fixed_partition: Option<&(PartitionInfo, Vec<DataFileInfo>)>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let scan_started = Instant::now();
        if fixed_partition.is_none() {
            self.lock_transaction_table().await?;
        }
        let session_state = session_state
            .as_any()
            .downcast_ref::<SessionState>()
            .unwrap();

        // Both index pushdowns are optimizations: they only need the
        // partition-pruning half of the filters to enumerate candidate work
        // units, so they receive `classified.partition_pruning` below.
        let classify_started = Instant::now();
        // The vector/text indexes describe the latest files; a pinned read
        // view must not use them, or it could return rows that only exist in
        // a newer version.  The scan then falls back to merge-on-read.
        let index_pushdown_allowed = fixed_partition.is_none()
            && self.read_snapshot.is_none()
            && crate::write_mode::LakeSoulFixedSnapshot::from_session(session_state)
                .is_none();
        let vector_search = if index_pushdown_allowed {
            crate::udf::vector_search_marker::parse_vector_search_request(filters)
        } else {
            None
        };
        let filters: Vec<Expr> = filters
            .iter()
            .filter(|f| !crate::udf::vector_search_marker::is_marker_expr(f))
            .cloned()
            .collect();
        // Pinned snapshots and fixed-snapshot sessions cannot use the latest
        // index, but ordered text searches still need exact BM25 top-k.  Keep
        // the text marker for them and force the executor's exact fallback;
        // it reads the pinned files and never resolves index shards.
        let pinned_or_fixed = self.read_snapshot.is_some()
            || crate::write_mode::LakeSoulFixedSnapshot::from_session(session_state)
                .is_some();
        let text_search = if index_pushdown_allowed || pinned_or_fixed {
            crate::udf::text_search_marker::parse_text_search_request(&filters).map(
                |mut request| {
                    if !index_pushdown_allowed {
                        request.force_exact = true;
                    }
                    request
                },
            )
        } else {
            None
        };
        let filters: Vec<Expr> = filters
            .iter()
            .filter(|f| !crate::udf::text_search_marker::is_marker_expr(f))
            .cloned()
            .collect();

        // Split the filters into their independent uses before touching the
        // metadata: range predicates prune whole work units, primary-key
        // predicates are safety-pushable below the merge (and feed the row
        // locator), and everything else stays for DataFusion's `FilterExec`
        // above the scan. See `FilterRole`.
        let classified = ClassifiedFilters::classify(
            self.pushdown_filters,
            &filters,
            &self.primary_keys,
            &self.range_partitions,
        );
        debug!(
            partition_pruning_filter_count = classified.partition_pruning.len(),
            pre_merge_filter_count = classified.pre_merge_pushdown.len(),
            pk_candidate_filter_count = classified.pk_candidates.len(),
            vector_search = vector_search.is_some(),
            text_search = text_search.is_some(),
            "classified scan filters"
        );
        let classify_ms = classify_started.elapsed().as_secs_f64() * 1000.0;

        // Remember whether the plan asked for index-only ordering before the
        // request value is moved into the exec builder below: if no exec can
        // be built, the removed `Sort` cannot be restored here.
        let index_only_column = vector_search.as_ref().and_then(|request| {
            request.order_by.then(|| {
                request
                    .columns
                    .first()
                    .map(|column| column.column.clone())
                    .unwrap_or_default()
            })
        });
        let text_order_only_column = text_search
            .as_ref()
            .and_then(|request| request.order_by.then(|| request.column.clone()));
        // Vector search pushdown: when the optimizer annotated the scan
        // with the vector-search marker, read only the index candidates
        // through the native reader.  The `Sort` + `Limit` above the scan
        // then compute the exact global top-k.
        if let Some(request) = vector_search
            && let Some(exec) = self
                .try_build_vector_search_exec(
                    session_state,
                    request,
                    &classified.partition_pruning,
                    limit,
                    projection,
                )
                .await?
        {
            record_scan_strategy("vector_index");
            debug!(strategy = "vector_index", "selected scan strategy");
            return Ok(exec);
        }

        // Index-only ordering was requested but no vector exec could be
        // built (no index yet, a dropped partition, an unsupported merge
        // semantics, ...). The optimizer removed the distance sort for that
        // ordering, so returning the regular scan here would emit unordered
        // rows; fail loudly instead of silently answering with garbage.
        if let Some(column) = &index_only_column {
            return Err(DataFusionError::Execution(format!(
                "vector index is unavailable for column '{column}' on this table; \
                 run vector index maintenance (rebuild_vector_index) first or \
                 use rerank='exact'"
            )));
        }

        // Text search pushdown: the marker switches the scan to the text
        // index candidates; the rewritten `text_match` predicate above the
        // scan verifies them exactly.
        if let Some(request) = text_search
            && let Some(exec) = self
                .try_build_text_search_exec(
                    session_state,
                    request,
                    &classified.partition_pruning,
                    limit,
                    projection,
                )
                .await?
        {
            record_scan_strategy("text_index");
            debug!(strategy = "text_index", "selected scan strategy");
            return Ok(exec);
        }
        // The optimizer removed the relevance Sort when it annotated this
        // scan.  Falling back to a regular scan here would emit rows in file
        // order with no relevance sort, so fail instead of silently returning
        // an unordered answer.
        if let Some(column) = &text_order_only_column {
            return Err(DataFusionError::Execution(format!(
                "text index is unavailable for column '{column}' on this table; \
                 run text index maintenance first or use an exact query without \
                 index ordering"
            )));
        }

        let key_constraint_started = Instant::now();
        // Finite primary-key predicates (or a finite prefix of a composite
        // key) let the scan fetch only the matching rows (vortex only); the
        // optimizer keeps re-applying the filter above the scan, so a
        // superset candidate set is safe.
        let key_constraint = if classified.pk_candidates.is_empty() {
            None
        } else {
            let fields = self
                .primary_keys
                .iter()
                .filter_map(|pk| {
                    self.file_schema
                        .field_with_name(pk)
                        .ok()
                        .map(|field| (pk.clone(), field.data_type().clone()))
                })
                .collect::<Vec<_>>();
            if fields.len() == self.primary_keys.len() {
                lakesoul_io::pk_locator::extract_key_constraints(
                    &classified.pk_candidates,
                    &fields,
                )
            } else {
                None
            }
        };
        if let Some(constraint) = &key_constraint {
            debug!(
                candidate_count = constraint.values.len(),
                "extracted primary-key candidates"
            );
        }
        let key_constraint_ms = key_constraint_started.elapsed().as_secs_f64() * 1000.0;

        // Metadata-only listing: the selected `PartitionInfo::snapshot` is
        // replayed through the metadata client. No object-store HEAD, GET,
        // range or list request is issued, and the provider builds descriptors
        // rather than per-file scan plans.
        let list_started = Instant::now();
        let listed;
        let partition_file_infos = if let Some(partition) = fixed_partition {
            std::slice::from_ref(partition)
        } else {
            let fixed_snapshot = self.scan_snapshot(session_state)?;
            listed = self
                .list_partition_file_infos_for_scan(
                    session_state,
                    &classified.partition_pruning,
                    fixed_snapshot,
                )
                .await
                .map_err(|report| match report.downcast_report::<DataFusionError>() {
                    Ok(report) => report.into_current_context(),
                    Err(report) => DataFusionError::External(report.into_boxed_error()),
                })?;
            listed.as_slice()
        };
        let list_ms = list_started.elapsed().as_secs_f64() * 1000.0;

        if partition_file_infos
            .iter()
            .all(|(_, files)| files.is_empty())
        {
            record_scan_strategy("empty");
            debug!(strategy = "empty", "selected scan strategy");
            let schema = self.schema();
            let projected_schema = project_schema(&schema, projection)?;
            return Ok(Arc::new(EmptyExec::new(projected_schema)));
        }

        // The full logical read schema, including range-partition columns;
        // predicates are bound to this schema exactly as before. The lazy
        // node receives this fixed contract, not a per-file derived schema.
        let work_units_started = Instant::now();
        let full_table_schema = self.scan_schema();
        let table_partition_cols = self
            .table_partition_cols()
            .iter()
            .map(|(name, _)| {
                Ok(Arc::new(full_table_schema.field_with_name(name)?.clone()))
            })
            .collect::<Result<Vec<_>, ArrowError>>()?;
        let partition_schema = Arc::new(Schema::new(table_partition_cols));

        let projection_indices = self.scan_projection(projection)?;
        let scan_schema =
            project_schema(&full_table_schema, projection_indices.as_ref())?;
        let merged_projection = compute_project_column_indices(
            full_table_schema.clone(),
            scan_schema.clone(),
            self.primary_keys.as_slice(),
            &self.io_config.cdc_column(),
        );
        let merged_schema =
            project_schema(&full_table_schema, merged_projection.as_ref())?;

        // Only the pre-merge subset is forwarded to the lazy scan, and only
        // when row-level pushdown is enabled (the classification already
        // applied the flag). A non-key predicate must never be evaluated on
        // a single version below the merge: filtering `v = 1` before the
        // merge can keep an old `(id=1, v=1)` file while the new
        // `(id=1, v=100)` version is dropped, resurrecting a superseded row.
        // DataFusion's upper `FilterExec` evaluates those predicates on the
        // merged rows.
        //
        // The conjuncts are combined into one physical predicate bound to the
        // full logical schema. The execution side offers that predicate to
        // each per-file source, which judges it before evaluating it.
        let predicate: Option<Arc<dyn PhysicalExpr>> =
            if classified.pre_merge_pushdown.is_empty() {
                None
            } else {
                // Filters are evaluated before projection and may reference
                // partition columns or columns omitted from the output
                // projection.
                let table_df_schema = full_table_schema.as_ref().clone().to_dfschema()?;
                let predicates = classified
                    .pre_merge_pushdown
                    .iter()
                    .map(|expr| {
                        create_physical_expr(
                            expr,
                            &table_df_schema,
                            session_state.execution_props(),
                            &PhysicalPlanningContext::default(),
                        )
                    })
                    .collect::<DFResult<Vec<_>>>()?;
                Some(datafusion::physical_expr::utils::conjunction(predicates))
            };

        // Descriptor-level units, kept grouped per range partition: files stay
        // in the order the selected snapshot produced them, and each unit keeps
        // every version of its own keys together.
        let mut partition_units = Vec::<Vec<ScanWorkUnit>>::new();
        for (partition, files) in partition_file_infos {
            let units = self.lazy_work_units_for_partition(partition, files)?;
            if !units.is_empty() {
                partition_units.push(units);
            }
        }
        let unit_count: usize = partition_units.iter().map(Vec::len).sum();
        debug_assert!(unit_count > 0);
        // The key lookup runs per work unit but the decision it makes is the
        // query's, so the planner splits `MIN_INDEX_ROWS` over the scan's
        // units here, where the whole query is still visible.
        let min_index_rows = lakesoul_io::pk_locator::min_index_rows_per_unit(unit_count);
        let target_lanes = session_state.config().target_partitions().max(1);
        let parquet_force_view_types = session_state
            .config_options()
            .execution
            .parquet
            .schema_force_view_types;
        let read_options =
            lakesoul_io::physical_plan::lakesoul_scan::capture_read_options(
                session_state.config_options(),
            );
        // A leaf may stop reading at the consumer's `LIMIT` only when the scan
        // itself drops no rows: a pre-merge predicate, the CDC tombstone filter
        // and the pk-locator candidate set each remove rows above the leaf's
        // output, so a leaf that stopped early could not be topped up and the
        // query would return too few rows.
        let pushdown_limit = if predicate.is_none()
            && self.io_config.cdc_column().is_empty()
            && key_constraint.is_none()
        {
            limit
        } else {
            None
        };
        let work_units_ms = work_units_started.elapsed().as_secs_f64() * 1000.0;
        let scan_execs_started = Instant::now();
        let mut partitioned_execs = Vec::<Arc<dyn ExecutionPlan>>::new();
        if self.primary_keys.is_empty() {
            // Append-only: one lazy node for the whole scan. Its units are
            // contiguous same-format runs; the distributed planner's task
            // variants split unit file lists, never a single unit across
            // tasks with overlapping files.
            let mut scan_units = partition_units.concat();
            let lanes = target_lanes.min(scan_units.len()).max(1);
            for (index, unit) in scan_units.iter_mut().enumerate() {
                unit.lane = index % lanes;
            }
            let config = self.lazy_scan_config(
                &full_table_schema,
                &merged_schema,
                partition_schema.clone(),
                predicate.clone(),
                key_constraint.clone(),
                parquet_force_view_types,
                &read_options,
                pushdown_limit,
                min_index_rows,
            );
            partitioned_execs.push(Arc::new(LakeSoulScanExec::try_new(
                config, scan_units, lanes,
            )?));
        } else {
            // Merge-on-read: pack whole work units into at most one node per
            // distributed task the scan's stage may get. A node is pinned to
            // one task, and a lane runs its units one after another, so a task
            // holds at most `target_partitions` open units at a time. Units of
            // one range partition may land on different nodes; each unit still
            // holds every version of its own keys.
            let task_budget =
                crate::distributed::planner::scan_task_budget(session_state.config());
            // With cache locality on, each node holds the units one worker
            // prefers, so its task can be routed to the cache that already
            // holds them; otherwise units are packed round-robin.
            let units: Vec<ScanWorkUnit> =
                partition_units.into_iter().flatten().collect();
            let packed = match crate::distributed::locality::pack_merge_units_by_locality(
                &units,
                task_budget,
                self.io_config.prefix().as_bytes(),
                session_state.config(),
            ) {
                Some(nodes) => {
                    let mut slots: Vec<Option<ScanWorkUnit>> =
                        units.into_iter().map(Some).collect();
                    nodes
                        .into_iter()
                        .map(|node| {
                            node.into_iter()
                                .map(|index| {
                                    slots[index].take().expect("a unit is placed once")
                                })
                                .collect()
                        })
                        .collect()
                }
                None => Self::pack_lazy_units(vec![units], task_budget),
            };
            for mut units in packed {
                let lanes = target_lanes.min(units.len()).max(1);
                for (index, unit) in units.iter_mut().enumerate() {
                    unit.lane = index % lanes;
                }
                let config = self.lazy_scan_config(
                    &full_table_schema,
                    &merged_schema,
                    partition_schema.clone(),
                    predicate.clone(),
                    key_constraint.clone(),
                    parquet_force_view_types,
                    &read_options,
                    // A merge has to see every version of a key, so its inputs
                    // can never stop early.
                    None,
                    min_index_rows,
                );
                partitioned_execs
                    .push(Arc::new(LakeSoulScanExec::try_new(config, units, lanes)?));
            }
        }
        let scan_node_count = partitioned_execs.len();
        let exec =
            Self::build_partitioned_exec(partitioned_execs, merged_schema.clone())?;
        let scan_execs_ms = scan_execs_started.elapsed().as_secs_f64() * 1000.0;
        let finish_started = Instant::now();

        let cdc_column = self.io_config.cdc_column();
        let cdc_filter_enabled = !cdc_column.is_empty();
        let exec = if cdc_filter_enabled {
            let dfschema = DFSchema::try_from(exec.schema().as_ref().clone())?;
            let cdc_filter = ident(cdc_column).not_eq(lit("delete"));
            let expr = create_physical_expr(
                &cdc_filter,
                &dfschema,
                session_state.execution_props(),
                &PhysicalPlanningContext::default(),
            )?;

            Arc::new(FilterExec::try_new(expr, exec)?) as Arc<dyn ExecutionPlan>
        } else {
            exec
        };

        let scan_strategy = if key_constraint.is_some() {
            "pk_locator"
        } else if self.primary_keys.is_empty() {
            "append_only"
        } else {
            "merge_on_read"
        };
        record_scan_strategy(scan_strategy);

        let needs_output_projection =
            Self::needs_output_projection(&scan_schema, &merged_schema);
        debug!(
            strategy = scan_strategy,
            scan_node_count,
            unit_count,
            cdc_filter = cdc_filter_enabled,
            needs_output_projection,
            "built table scan physical plan"
        );

        let result: DFResult<Arc<dyn ExecutionPlan>> = if needs_output_projection {
            let mut projection_expr = vec![];
            for field in scan_schema.fields() {
                projection_expr.push((
                    datafusion::physical_expr::expressions::col(
                        field.name(),
                        exec.schema().as_ref(),
                    )?,
                    field.name().clone(),
                ));
            }
            Ok(Arc::new(ProjectionExec::try_new(projection_expr, exec)?))
        } else {
            Ok(exec)
        };
        info!(
            table_name = %self._table_name(),
            wall_ms = scan_started.elapsed().as_secs_f64() * 1000.0,
            classify_ms,
            key_constraint_ms,
            list_ms,
            work_units_ms,
            scan_execs_ms,
            finish_ms = finish_started.elapsed().as_secs_f64() * 1000.0,
            unit_count,
            scan_node_count,
            "scan planning table summary"
        );
        result
    }
}

/// True for list-of-numbers types accepted by the vector index.
/// Merge the configured metadata into the fields of the table's declared
/// vector columns; every other field is returned untouched.
fn mark_vector_columns(
    schema: SchemaRef,
    vector_index_configs: &[crate::vector_index::VectorIndexTableConfig],
    metadata: &[(String, String)],
) -> SchemaRef {
    if metadata.is_empty() {
        return schema;
    }
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| {
            let declared = vector_index_configs
                .iter()
                .any(|config| config.column == *field.name());
            if !declared || !is_float_vector(field.data_type()) {
                return field.as_ref().clone();
            }
            let mut merged = field.metadata().clone();
            for (key, value) in metadata {
                merged.insert(key.clone(), value.clone());
            }
            field.as_ref().clone().with_metadata(merged)
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// True for the list-of-Float32 types a vector column is stored as (`FLOAT[]`
/// from SQL, a fixed-size list from the writer APIs).
fn is_float_vector(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) => {
            field.data_type() == &DataType::Float32
        }
        DataType::FixedSizeList(field, _) => field.data_type() == &DataType::Float32,
        _ => false,
    }
}

fn is_vector_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) => matches!(
            field.data_type(),
            DataType::Float16 | DataType::Float32 | DataType::Float64
        ),
        DataType::FixedSizeList(field, _) => matches!(
            field.data_type(),
            DataType::Float16 | DataType::Float32 | DataType::Float64
        ),
        _ => false,
    }
}

/// Applies a transaction block's staged files to the partitions a scan will
/// read.
///
/// The staged commits are not published, so a scan that lists the published
/// snapshot misses them. A commit's file operations are applied in order, and
/// the commits themselves in statement order:
///
/// * an `add` goes after the files its partition already has: merge-on-read
///   reads later versions as the live rows, so the block's own write wins over
///   the rows it replaces;
/// * a `del` removes that path from the partition. It names a file an earlier
///   statement of the block (or the published snapshot) listed, never one a
///   later statement added, so a rewrite hides exactly what it replaced.
fn overlay_staged_files(
    listed: &mut Vec<(PartitionInfo, Vec<DataFileInfo>)>,
    staged: Vec<DataCommitInfo>,
) {
    for commit in staged {
        if commit.file_ops.is_empty() {
            continue;
        }
        let index = match listed
            .iter()
            .position(|(info, _)| info.partition_desc == commit.partition_desc)
        {
            Some(index) => index,
            None => {
                // A partition the block created: no published version
                // describes it yet, so the staged files are all the scan
                // reads. A commit that only deletes names files of a
                // partition the scan did not ask for.
                if !commit
                    .file_ops
                    .iter()
                    .any(|file| file.file_op() == FileOp::Add)
                {
                    continue;
                }
                listed.push((
                    PartitionInfo {
                        table_id: commit.table_id.clone(),
                        partition_desc: commit.partition_desc.clone(),
                        commit_op: CommitOp::AppendCommit as i32,
                        timestamp: commit.timestamp,
                        domain: commit.domain.clone(),
                        snapshot: commit.commit_id.into_iter().collect(),
                        ..Default::default()
                    },
                    Vec::new(),
                ));
                listed.len() - 1
            }
        };
        let files = &mut listed[index].1;
        let removed: HashMap<&str, usize> = commit
            .file_ops
            .iter()
            .enumerate()
            .filter(|(_, file)| file.file_op() == FileOp::Del)
            .map(|(index, file)| (file.path.as_str(), index))
            .collect();
        if !removed.is_empty() {
            files.retain(|active| !removed.contains_key(active.path.as_str()));
        }
        for (index, file) in commit.file_ops.iter().enumerate() {
            match file.file_op() {
                FileOp::Del => {}
                FileOp::Add
                    if removed
                        .get(file.path.as_str())
                        .is_some_and(|&del| del > index) => {}
                FileOp::Add => files.push(DataFileInfo {
                    partition_desc: commit.partition_desc.clone(),
                    path: file.path.clone(),
                    file_op: "add".to_string(),
                    size: file.size,
                    modification_time: commit.timestamp,
                    file_exist_cols: file.file_exist_cols.clone(),
                    ..Default::default()
                }),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[allow(unused_imports)]
    use super::*;

    #[test]
    fn logical_projection_maps_to_scan_schema_order() {
        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, true),
            Field::new("c2", DataType::Int32, true),
            Field::new("c3", DataType::Int32, true),
        ]));
        let scan_schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, true),
            Field::new("c3", DataType::Int32, true),
            Field::new("c2", DataType::Int32, true),
        ]));

        let projection = vec![0, 1, 2];
        let mapped = LakeSoulTableProvider::logical_projection_to_scan_indices(
            Some(&projection),
            &logical_schema,
            &scan_schema,
            true,
        )
        .unwrap();

        assert_eq!(mapped, Some(vec![0, 2, 1]));
    }

    #[test]
    fn output_projection_is_needed_when_schema_order_differs() {
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int32, true),
            Field::new("c2", DataType::Int32, true),
        ]));
        let merged_schema = Arc::new(Schema::new(vec![
            Field::new("c2", DataType::Int32, true),
            Field::new("c1", DataType::Int32, true),
        ]));

        assert!(LakeSoulTableProvider::needs_output_projection(
            &target_schema,
            &merged_schema
        ));
    }

    /// The filter roles are independent: a range predicate prunes partitions
    /// regardless of the primary keys and of the row-level pushdown flag; a
    /// primary-key predicate may feed the row locator and, when pushdown is
    /// enabled, reach the file source; a value predicate does neither on a
    /// merge-on-read table.
    #[test]
    fn filter_roles_separate_pruning_from_pre_merge_pushdown() {
        use datafusion::prelude::col;

        let primary_keys = vec![String::from("id")];
        let range_partitions = vec![String::from("part")];
        let pk_filter = col("id").eq(lit(1i32));
        let range_filter = col("part").eq(lit(0i32));
        let value_filter = col("v").gt(lit(3i32));

        // Merge-on-read table, row-level pushdown enabled.
        assert_eq!(
            classify_filter(true, &primary_keys, &range_partitions, &pk_filter),
            FilterRole {
                partition_pruning: false,
                pre_merge_pushdown: true,
                pk_candidates: true,
            }
        );
        assert_eq!(
            classify_filter(true, &primary_keys, &range_partitions, &range_filter),
            FilterRole {
                partition_pruning: true,
                pre_merge_pushdown: false,
                pk_candidates: false,
            }
        );
        assert_eq!(
            classify_filter(true, &primary_keys, &range_partitions, &value_filter),
            FilterRole::default(),
        );

        // Metadata pruning is independent of the row-level flag; the pk
        // locator is too, but pk row-level pushdown is not.
        assert_eq!(
            classify_filter(false, &primary_keys, &range_partitions, &range_filter),
            FilterRole {
                partition_pruning: true,
                pre_merge_pushdown: false,
                pk_candidates: false,
            }
        );
        assert_eq!(
            classify_filter(false, &primary_keys, &range_partitions, &pk_filter),
            FilterRole {
                partition_pruning: false,
                pre_merge_pushdown: false,
                pk_candidates: true,
            }
        );

        // Append-only table: every predicate is safe below the scan, but
        // only row-level pushdown enabled sends it there; pruning still
        // works with the flag off.
        let no_primary_keys: Vec<String> = vec![];
        assert_eq!(
            classify_filter(true, &no_primary_keys, &range_partitions, &value_filter),
            FilterRole {
                partition_pruning: false,
                pre_merge_pushdown: true,
                pk_candidates: false,
            }
        );
        assert_eq!(
            classify_filter(false, &no_primary_keys, &range_partitions, &value_filter),
            FilterRole::default(),
        );
        assert_eq!(
            classify_filter(false, &no_primary_keys, &range_partitions, &range_filter),
            FilterRole {
                partition_pruning: true,
                pre_merge_pushdown: false,
                pk_candidates: false,
            }
        );

        // A conjunction must not bind the safe predicate to the unsafe one:
        // `part = 0` keeps pruning while `v > 3` stays out of the file source
        // even with row-level pushdown disabled.
        let classified = ClassifiedFilters::classify(
            false,
            &[range_filter.and(value_filter)],
            &primary_keys,
            &range_partitions,
        );
        assert_eq!(
            classified.partition_pruning,
            vec![col("part").eq(lit(0i32))]
        );
        assert!(classified.pre_merge_pushdown.is_empty());
        assert!(classified.pk_candidates.is_empty());
    }

    /// The DataFusion verdict lets every predicate `scan` can use reach it —
    /// pruning, the pk locator, or an enabled row-level pushdown — and keeps
    /// the rest above, independently of the table shape. It never returns
    /// `Exact`: file-level filters are best-effort, so DataFusion must always
    /// keep its own `FilterExec`.
    #[test]
    fn filter_pushdown_verdict_never_returns_exact() {
        use datafusion::prelude::col;

        let primary_keys = vec![String::from("id")];
        let range_partitions = vec![String::from("part")];
        let pk_filter = col("id").eq(lit(1i32));
        let range_filter = col("part").eq(lit(0i32));
        let value_filter = col("v").gt(lit(3i32));

        // Merge-on-read table: the value predicate stays above in both
        // modes; pk and range predicates reach `scan` in both modes.
        for pushdown_filters in [true, false] {
            let verdict = |expr: &Expr| {
                filter_pushdown_verdict(
                    pushdown_filters,
                    &primary_keys,
                    &range_partitions,
                    expr,
                )
            };
            assert_eq!(verdict(&pk_filter), TableProviderFilterPushDown::Inexact);
            assert_eq!(verdict(&range_filter), TableProviderFilterPushDown::Inexact);
            assert_eq!(
                verdict(&value_filter),
                TableProviderFilterPushDown::Unsupported
            );
        }

        // Append-only table: range predicates reach `scan` for metadata
        // pruning in both modes; ordinary predicates only when row-level
        // pushdown is enabled.
        let no_primary_keys: Vec<String> = vec![];
        assert_eq!(
            filter_pushdown_verdict(
                true,
                &no_primary_keys,
                &range_partitions,
                &range_filter
            ),
            TableProviderFilterPushDown::Inexact
        );
        assert_eq!(
            filter_pushdown_verdict(
                false,
                &no_primary_keys,
                &range_partitions,
                &range_filter
            ),
            TableProviderFilterPushDown::Inexact
        );
        assert_eq!(
            filter_pushdown_verdict(
                true,
                &no_primary_keys,
                &range_partitions,
                &value_filter
            ),
            TableProviderFilterPushDown::Inexact
        );
        assert_eq!(
            filter_pushdown_verdict(
                false,
                &no_primary_keys,
                &range_partitions,
                &value_filter
            ),
            TableProviderFilterPushDown::Unsupported
        );
    }

    fn lazy_unit(partition: &str, bucket: u32) -> ScanWorkUnit {
        ScanWorkUnit {
            files: vec![ScanFile {
                source: MergeSource::from_file_path(0, "", false),
                path: format!("{partition}_{bucket:04}.parquet"),
                physical_format: lakesoul_io::file_format::PhysicalFormat::Parquet,
                size: None,
                range: None,
            }],
            default_column_value: HashMap::from([(
                String::from("part"),
                String::from(partition),
            )]),
            lane: 0,
        }
    }

    /// Units — not whole range partitions — are packed: unit `i` joins node
    /// `i % n`, so a range partition's units can be served by different tasks,
    /// and the node count follows the unit count, not the partition count.
    #[test]
    fn pack_lazy_units_distributes_units_and_bounds_nodes() {
        let ranges = || -> Vec<Vec<ScanWorkUnit>> {
            (0..3)
                .map(|range| {
                    (0..2)
                        .map(|bucket| lazy_unit(&format!("r{range}"), bucket))
                        .collect()
                })
                .collect()
        };
        let paths = |packed: &[Vec<ScanWorkUnit>]| -> Vec<Vec<String>> {
            packed
                .iter()
                .map(|units| {
                    units
                        .iter()
                        .map(|unit| unit.files[0].path.clone())
                        .collect()
                })
                .collect()
        };

        // Two tasks, six units: the buckets of one range partition land on
        // different nodes instead of capping the spread at the range count.
        let packed = LakeSoulTableProvider::pack_lazy_units(ranges(), 2);
        assert_eq!(packed.len(), 2);
        assert_eq!(
            paths(&packed),
            vec![
                vec![
                    "r0_0000.parquet".to_string(),
                    "r1_0000.parquet".to_string(),
                    "r2_0000.parquet".to_string(),
                ],
                vec![
                    "r0_0001.parquet".to_string(),
                    "r1_0001.parquet".to_string(),
                    "r2_0001.parquet".to_string(),
                ],
            ]
        );

        // More task slots than units: one node per unit, in scan order.
        let packed = LakeSoulTableProvider::pack_lazy_units(ranges(), 8);
        assert_eq!(packed.len(), 6);
        assert!(packed.iter().all(|units| units.len() == 1));

        // No budget still yields one node holding every unit.
        let packed = LakeSoulTableProvider::pack_lazy_units(ranges(), 0);
        assert_eq!(packed.len(), 1);
        assert_eq!(packed[0].len(), 6);

        // No units at all: no node, so the caller falls back to an empty exec.
        assert!(LakeSoulTableProvider::pack_lazy_units(Vec::new(), 4).is_empty());
    }
}
