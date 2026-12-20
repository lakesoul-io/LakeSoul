// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! A DataFusion [`TableProvider`] over the internal LakeSoul tables.
//!
//! Consumers can register an IVM table (or a pinned epoch, or an as-of
//! snapshot) in their own `SessionContext` and query it with SQL.  A scan is a
//! streaming [`IvmStreamExec`]: the reader runs on its own blocking task and
//! hands batches to the plan as they arrive, so the table is never materialized
//! in the driver.
//!
//! The query projection is pushed into the LakeSoul reader (which also keeps
//! the merge key and the change column) and CDC tombstones (`delete`) are
//! dropped after merge-on-read, so a scan returns the logical state by default;
//! [`IvmReadMode::Raw`] exposes the physical merge-on-read rows instead.
//! Filters are pushed into the reader only when every referenced column is a
//! primary key: a key predicate selects whole keys (all their versions), while
//! a payload predicate applied before the merge could drop the latest version
//! of a key and resurrect an older one, so those stay with DataFusion's own
//! `FilterExec`.

use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use arrow_schema::{Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Statistics;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType, lit};
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, PhysicalExpr};
use datafusion::physical_plan::coalesce_batches::CoalesceBatchesExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
};
use futures::Stream;
use lakesoul_io::constant::DEFAULT_PARTITION_DESC;
use lakesoul_metadata::MetaDataClient;

use crate::error::Result;
use crate::metadata::PartitionVersion;
use crate::observability::{self, RefreshIo};
use crate::table::{IvmTable, PartitionFiles, file_bucket};

/// How an [`IvmTableProvider`] reads its table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IvmReadMode {
    /// The current logical state: merge-on-read with the CDC tombstones
    /// (`delete`) dropped.
    Current,
    /// The state as of a timestamp in milliseconds (inclusive).
    AsOf(i64),
    /// The state pinned to the partition versions of an epoch.
    AtVersions(Vec<PartitionVersion>),
    /// The raw merge-on-read state, including the CDC tombstone rows.  Used
    /// by tools that inspect the changelog protocol; logical queries should
    /// keep the default [`IvmReadMode::Current`].
    Raw,
}

/// A DataFusion table provider over one internal LakeSoul table.
#[derive(Debug, Clone)]
pub struct IvmTableProvider {
    table: IvmTable,
    client: MetaDataClient,
    mode: IvmReadMode,
    /// Explicit file groups, used by refresh paths that already resolved the
    /// window/baseline metadata.  When set, `mode` only contributes the
    /// tombstone policy.
    groups: Option<Vec<PartitionFiles>>,
    /// Whether the reader merges duplicate primary keys.  Unmerged scans
    /// expose the physical delete+insert changelog of a delta.
    merge: bool,
    /// Optional per-hash-bucket key filters.  The refresh uses this for
    /// state lookups: the full key list is much larger than one bucket's
    /// slice, and handing every bucket partition the complete list makes the
    /// locator carry redundant candidates.
    bucket_filters: Option<HashMap<u32, Vec<Expr>>>,
}

// SAFETY: every field is `Send + Sync`, enforced by the test below. Hand-written
// impls stop rustc from re-proving `bucket_filters`' `Expr` type graph in every
// async `TableProvider` method that captures this provider.
unsafe impl Send for IvmTableProvider {}
unsafe impl Sync for IvmTableProvider {}

#[cfg(test)]
mod send_sync_tests {
    use super::*;

    #[test]
    fn ivm_table_provider_fields_are_send_sync() {
        fn assert_send_sync<T: Send + Sync + ?Sized>() {}
        assert_send_sync::<IvmTable>();
        assert_send_sync::<MetaDataClient>();
        assert_send_sync::<IvmReadMode>();
        assert_send_sync::<Option<Vec<PartitionFiles>>>();
        assert_send_sync::<bool>();
        assert_send_sync::<Option<HashMap<u32, Vec<Expr>>>>();
    }
}

/// Borrows DataFusion expressions into a `Send` coroutine without re-proving
/// the whole `Expr` type graph at every `TableProvider::scan` await point.
/// DataFusion already requires `Expr: Sync` for its own async APIs; the test
/// below keeps that assumption honest.
struct SendExprSlice<'a>(&'a [Expr]);

impl<'a> SendExprSlice<'a> {
    /// A method (rather than `.0`) forces the async block to capture the whole
    /// wrapper under Rust's disjoint field capture rules.
    fn as_slice(&self) -> &'a [Expr] {
        self.0
    }
}

// SAFETY: `SendExprSlice` is only ever built from `&[Expr]`, and `Expr: Sync`
// is asserted by the `send_expr_slice_needs_sync_expr` test below.
unsafe impl Send for SendExprSlice<'_> {}
unsafe impl Sync for SendExprSlice<'_> {}

#[cfg(test)]
mod send_expr_slice_tests {
    use super::*;

    #[test]
    fn send_expr_slice_needs_sync_expr() {
        fn assert_sync<T: Sync + ?Sized>() {}
        assert_sync::<[Expr]>();
    }
}

impl IvmTableProvider {
    /// A provider for `table` in the given read mode.
    pub fn new(table: IvmTable, client: MetaDataClient, mode: IvmReadMode) -> Self {
        Self {
            table,
            client,
            mode,
            groups: None,
            merge: true,
            bucket_filters: None,
        }
    }

    /// A provider over explicit file groups, without another metadata read.
    pub(crate) fn groups(
        table: IvmTable,
        client: MetaDataClient,
        groups: Vec<PartitionFiles>,
    ) -> Self {
        Self {
            table,
            client,
            // Explicit groups are used for delta/baseline reads: keep the
            // CDC tombstones, exactly like `IvmTable::read_partition_files`.
            mode: IvmReadMode::Raw,
            groups: Some(groups),
            merge: true,
            bucket_filters: None,
        }
    }

    /// A provider over explicit delta groups **without** merge-on-read.
    pub(crate) fn unmerged_groups(
        table: IvmTable,
        client: MetaDataClient,
        groups: Vec<PartitionFiles>,
    ) -> Self {
        Self {
            table,
            client,
            mode: IvmReadMode::Raw,
            groups: Some(groups),
            merge: false,
            bucket_filters: None,
        }
    }

    /// The current state of the table.
    pub fn current(table: IvmTable, client: MetaDataClient) -> Self {
        Self::new(table, client, IvmReadMode::Current)
    }

    /// The raw current state, including the CDC tombstone rows.
    pub fn raw(table: IvmTable, client: MetaDataClient) -> Self {
        Self::new(table, client, IvmReadMode::Raw)
    }

    /// The state as of `as_of_ms` (inclusive).
    pub fn as_of(table: IvmTable, client: MetaDataClient, as_of_ms: i64) -> Self {
        Self::new(table, client, IvmReadMode::AsOf(as_of_ms))
    }

    /// The state pinned to the given partition versions.
    pub fn at_versions(
        table: IvmTable,
        client: MetaDataClient,
        versions: Vec<PartitionVersion>,
    ) -> Self {
        Self::new(table, client, IvmReadMode::AtVersions(versions))
    }

    /// Attach per-hash-bucket reader filters.
    ///
    /// The provider still applies the DataFusion filter for correctness; these
    /// filters only narrow each bucket's reader and PK locator candidate set.
    pub(crate) fn with_bucket_filters(
        mut self,
        filters: HashMap<u32, Vec<Expr>>,
    ) -> Self {
        self.bucket_filters = Some(filters);
        self
    }

    /// The read mode.
    pub fn mode(&self) -> &IvmReadMode {
        &self.mode
    }

    fn change_column(&self) -> Option<&str> {
        if let Some(column) = self.table.cdc_column.as_deref()
            && self.table.schema.field_with_name(column).is_ok()
        {
            return Some(column);
        }
        self.table
            .schema
            .field_with_name(crate::table::IVM_ROW_KINDS_COLUMN)
            .ok()
            .map(|_| crate::table::IVM_ROW_KINDS_COLUMN)
    }

    /// The reader projection and the schema the scan returns.
    ///
    /// The reader projection is the requested one plus the merge key and the
    /// change column, which merge-on-read and tombstone filtering need; the
    /// scan result is then projected back to the requested columns.
    fn reader_projection(
        &self,
        projection: Option<&[usize]>,
    ) -> Result<(Option<SchemaRef>, SchemaRef)> {
        let schema = &self.table.schema;
        let Some(indices) = projection else {
            return Ok((None, schema.clone()));
        };
        let mut needed = indices.to_vec();
        let mut extras = Vec::new();
        for key in &self.table.primary_keys {
            if let Ok(index) = schema.index_of(key) {
                extras.push(index);
            }
        }
        if let Some(column) = self.change_column()
            && let Ok(index) = schema.index_of(column)
        {
            extras.push(index);
        }
        for index in extras {
            if !needed.contains(&index) {
                needed.push(index);
            }
        }
        let needed_fields = needed
            .iter()
            .map(|index| Arc::new(schema.field(*index).clone()))
            .collect::<Vec<Arc<Field>>>();
        Ok((
            Some(Arc::new(Schema::new(needed_fields))),
            project_schema(schema, indices),
        ))
    }
}

impl IvmTableProvider {
    pub(crate) async fn groups_for_mode(&self) -> DataFusionResult<Vec<PartitionFiles>> {
        if let Some(groups) = &self.groups {
            return Ok(groups.clone());
        }
        let groups = match &self.mode {
            IvmReadMode::Current | IvmReadMode::Raw => {
                self.table.current_groups(&self.client).await
            }
            IvmReadMode::AsOf(as_of_ms) => {
                self.table.as_of_groups(&self.client, *as_of_ms).await
            }
            IvmReadMode::AtVersions(versions) => {
                self.table.version_groups(&self.client, versions).await
            }
        };
        groups.map_err(|error| DataFusionError::Execution(error.to_string()))
    }

    /// Split one range partition's files by their hash bucket.
    ///
    /// A LakeSoul metadata partition holds every bucket of that range
    /// partition.  Reading it as one group makes the provider one DataFusion
    /// partition and one reader task, even when the table has 16 buckets.
    /// Bucket files contain disjoint merge keys, so splitting them preserves
    /// merge-on-read semantics while exposing one stream per bucket.
    fn split_bucket_groups(&self, groups: Vec<PartitionFiles>) -> Vec<PartitionFiles> {
        if self.table.effective_bucket_columns().is_empty() {
            return groups;
        }
        let bucket_count = self
            .table
            .hash_bucket_num
            .parse::<u32>()
            .ok()
            .filter(|count| *count > 1);
        let mut split = Vec::with_capacity(groups.len());
        for group in groups {
            let total_bytes = group.total_bytes;
            if group.files.len() <= 1 {
                split.push(group);
                continue;
            }
            let mut buckets: BTreeMap<Option<u32>, Vec<String>> = BTreeMap::new();
            for file in group.files {
                let bucket = file_bucket(&file)
                    .filter(|bucket| bucket_count.is_none_or(|count| *bucket < count));
                buckets.entry(bucket).or_default().push(file);
            }
            if buckets.len() <= 1 {
                split.push(PartitionFiles {
                    partition_desc: group.partition_desc,
                    files: buckets.into_values().flatten().collect(),
                    total_bytes,
                });
            } else {
                // File sizes are tracked per metadata partition, not per
                // bucket file; keep the group's total on its first bucket so
                // the plan's summed estimate stays the table total.
                for (index, files) in buckets.into_values().enumerate() {
                    split.push(PartitionFiles {
                        partition_desc: group.partition_desc.clone(),
                        files,
                        total_bytes: if index == 0 { total_bytes } else { 0 },
                    });
                }
            }
        }
        split
    }

    /// Split an append-only scan's files into independent groups so the
    /// distributed planner can spread them over tasks.  A merge-on-read table
    /// must keep all versions of a bucket together and never takes this path.
    fn split_append_only_files(groups: Vec<PartitionFiles>) -> Vec<PartitionFiles> {
        let mut split = Vec::with_capacity(groups.len());
        for group in groups {
            if group.files.len() <= 1 {
                split.push(group);
                continue;
            }
            let total_bytes = group.total_bytes;
            for (index, file) in group.files.into_iter().enumerate() {
                split.push(PartitionFiles {
                    partition_desc: group.partition_desc.clone(),
                    files: vec![file],
                    total_bytes: if index == 0 { total_bytes } else { 0 },
                });
            }
        }
        split
    }

    fn distributed_scan_split() -> bool {
        #[cfg(feature = "distributed")]
        {
            return crate::config::session_factory().is_some();
        }
        #[cfg(not(feature = "distributed"))]
        {
            false
        }
    }

    pub(crate) fn stream_plan_groups(
        &self,
        groups: Vec<PartitionFiles>,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let groups = if !self.merge
            && self.table.primary_keys.is_empty()
            && Self::distributed_scan_split()
        {
            Self::split_append_only_files(groups)
        } else {
            self.split_bucket_groups(groups)
        };
        let (reader_projection, out_schema) = self
            .reader_projection(projection)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        let pushed = self.key_filters(filters);
        let filters_per_group = if let Some(routing) = &self.bucket_filters {
            groups
                .iter()
                .map(|group| {
                    let bucket = group.files.first().and_then(|file| file_bucket(file));
                    match bucket.and_then(|bucket| routing.get(&bucket)) {
                        Some(filters) if !filters.is_empty() => filters.clone(),
                        // Keep the partition but read no rows: its bucket has
                        // no keys in this refresh.
                        Some(_) => vec![lit(false)],
                        None => pushed.clone(),
                    }
                })
                .collect()
        } else {
            vec![pushed.clone(); groups.len()]
        };
        // The raw mode keeps the CDC tombstones; every logical mode hides
        // them after merge-on-read.  An unmerged delta scan exposes the
        // physical changelog.
        let change_filter = if self.merge {
            match self.mode {
                IvmReadMode::Raw => None,
                _ => self.change_column().map(str::to_string),
            }
        } else {
            None
        };
        self.stream_plan(
            groups,
            reader_projection,
            out_schema,
            filters_per_group,
            change_filter,
            self.merge,
        )
    }
}

#[async_trait::async_trait]
impl TableProvider for IvmTableProvider {
    fn schema(&self) -> SchemaRef {
        self.table.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// Only primary-key conjuncts are handed to the reader.
    ///
    /// The reader applies a filter before merge-on-read.  A key predicate
    /// selects whole keys (all of their versions), so the merge result is
    /// unchanged; a payload predicate pushed down could drop the latest
    /// version of a key and resurrect an older one, so those stay with
    /// DataFusion's own `FilterExec`.  The response is `Inexact` for the key
    /// conjuncts: the reader narrows the scan and DataFusion keeps the exact
    /// filter on top.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|filter| {
                if self.is_key_filter(filter) {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    fn scan<'life0, 'life1, 'life2, 'life3, 'async_trait>(
        &'life0 self,
        _state: &'life1 dyn Session,
        projection: Option<&'life2 [usize]>,
        filters: &'life3 [Expr],
        _limit: Option<usize>,
    ) -> futures::future::BoxFuture<'async_trait, DataFusionResult<Arc<dyn ExecutionPlan>>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        'life3: 'async_trait,
        Self: 'async_trait,
    {
        let filters = SendExprSlice(filters);
        Box::pin(async move {
            let groups = self.groups_for_mode().await?;
            self.stream_plan_groups(groups, projection, filters.as_slice())
        })
    }
}

impl IvmTableProvider {
    /// Whether every column a conjunct references is a primary key.
    fn is_key_filter(&self, filter: &Expr) -> bool {
        let columns = filter.column_refs();
        !columns.is_empty()
            && columns.iter().all(|column| {
                self.table
                    .primary_keys
                    .iter()
                    .any(|key| key == &column.name)
            })
    }

    /// The conjuncts that only constrain primary-key columns and can be
    /// pushed into the reader as a scan narrowing.
    fn key_filters(&self, filters: &[Expr]) -> Vec<Expr> {
        let mut pushed = Vec::new();
        for filter in filters {
            for conjunct in split_conjunction(filter) {
                if self.is_key_filter(conjunct) {
                    pushed.push(conjunct.clone());
                }
            }
        }
        pushed
    }

    /// A streaming, re-executable plan for the provider's read mode.
    ///
    /// The reader runs on a private current-thread runtime inside the blocking
    /// pool (it is not `Send`), and hands batches to the plan as they arrive,
    /// so a scan never materializes the table in the driver.
    fn stream_plan(
        &self,
        groups: Vec<PartitionFiles>,
        reader_projection: Option<SchemaRef>,
        out_schema: SchemaRef,
        filters_per_group: Vec<Vec<Expr>>,
        change_filter: Option<String>,
        merge: bool,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let partitions = groups.len().max(1);
        let file_counts = Arc::new(
            groups
                .iter()
                .map(|group| group.files.len())
                .collect::<Vec<_>>(),
        );
        let refresh_io = observability::current_refresh_io();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(IvmStreamExec::new(
            self.table.clone(),
            Arc::new(groups),
            Arc::new(filters_per_group),
            reader_projection,
            out_schema,
            change_filter,
            merge,
            partitions,
            refresh_io,
            file_counts,
        ));
        // State/MV files can produce tiny batches after merge.  Coalescing at
        // the scan boundary is cheap and keeps every downstream operator from
        // looping over one-row batches.
        Ok(Arc::new(CoalesceBatchesExec::new(plan, 8192)))
    }
}

/// The schema of `indices`, in that order.
fn project_schema(schema: &SchemaRef, indices: &[usize]) -> SchemaRef {
    Arc::new(Schema::new(
        indices
            .iter()
            .map(|index| schema.field(*index).clone())
            .collect::<Vec<_>>(),
    ))
}

/// A one-partition, re-executable streaming scan.
///
/// The plan owns only plain values and table/file references.  It deliberately
/// does not capture a closure: the execution configuration must remain
/// serializable for a future distributed scheduler.
pub(crate) struct IvmStreamExec {
    table: IvmTable,
    groups: Arc<Vec<PartitionFiles>>,
    filters_per_group: Arc<Vec<Vec<Expr>>>,
    reader_projection: Option<SchemaRef>,
    out_schema: SchemaRef,
    change_filter: Option<String>,
    merge: bool,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    refresh_io: Option<Arc<Mutex<RefreshIo>>>,
    file_counts: Arc<Vec<usize>>,
    /// Summed recorded file sizes of the scanned groups, or `0` when unknown.
    estimated_bytes: u64,
    gate: Arc<tokio::sync::Semaphore>,
    metrics: ExecutionPlanMetricsSet,
}

#[allow(dead_code)]
impl IvmStreamExec {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        table: IvmTable,
        groups: Arc<Vec<PartitionFiles>>,
        filters_per_group: Arc<Vec<Vec<Expr>>>,
        reader_projection: Option<SchemaRef>,
        out_schema: SchemaRef,
        change_filter: Option<String>,
        merge: bool,
        partitions: usize,
        refresh_io: Option<Arc<Mutex<RefreshIo>>>,
        file_counts: Arc<Vec<usize>>,
    ) -> Self {
        let estimated_bytes = groups.iter().map(|group| group.total_bytes).sum();
        Self {
            table,
            groups,
            filters_per_group,
            reader_projection,
            schema: out_schema.clone(),
            out_schema: out_schema.clone(),
            change_filter,
            merge,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(out_schema),
                Partitioning::UnknownPartitioning(partitions.max(1)),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            refresh_io,
            file_counts,
            estimated_bytes,
            gate: Arc::new(tokio::sync::Semaphore::new(
                crate::runtime::keyed_plan::max_active_tasks(),
            )),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

#[allow(dead_code)]
impl IvmStreamExec {
    /// Number of bucket groups this scan reads.
    pub(crate) fn group_count(&self) -> usize {
        self.groups.len()
    }

    pub(crate) fn table(&self) -> &IvmTable {
        &self.table
    }

    pub(crate) fn groups(&self) -> &[PartitionFiles] {
        &self.groups
    }

    pub(crate) fn filters_per_group(&self) -> &[Vec<Expr>] {
        &self.filters_per_group
    }

    pub(crate) fn reader_projection(&self) -> Option<&SchemaRef> {
        self.reader_projection.as_ref()
    }

    pub(crate) fn out_schema(&self) -> &SchemaRef {
        &self.out_schema
    }

    pub(crate) fn change_filter(&self) -> Option<&str> {
        self.change_filter.as_deref()
    }

    pub(crate) fn merge(&self) -> bool {
        self.merge
    }

    /// The plan for one distributed task, reading the same settings but a
    /// disjoint slice of the bucket groups.
    fn with_groups(
        &self,
        groups: Vec<PartitionFiles>,
        filters_per_group: Vec<Vec<Expr>>,
        file_counts: Vec<usize>,
    ) -> Self {
        let partitions = groups.len().max(1);
        let estimated_bytes = groups.iter().map(|group| group.total_bytes).sum();
        Self {
            table: self.table.clone(),
            groups: Arc::new(groups),
            filters_per_group: Arc::new(filters_per_group),
            reader_projection: self.reader_projection.clone(),
            out_schema: self.out_schema.clone(),
            change_filter: self.change_filter.clone(),
            merge: self.merge,
            schema: self.schema.clone(),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(self.schema.clone()),
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            refresh_io: self.refresh_io.clone(),
            file_counts: Arc::new(file_counts),
            estimated_bytes,
            gate: Arc::new(tokio::sync::Semaphore::new(
                crate::runtime::keyed_plan::max_active_tasks(),
            )),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    /// Split the scan into `task_count` variants with disjoint, exhaustive
    /// bucket groups.  Every variant exposes the same partition count so
    /// `DistributedLeafExec` accepts them.
    pub(crate) fn split_for_tasks(
        &self,
        task_count: usize,
    ) -> DataFusionResult<Vec<Arc<dyn ExecutionPlan>>> {
        let task_count = task_count.max(1).min(self.groups.len().max(1));
        let per_task = self.groups.len().div_ceil(task_count).max(1);
        let mut variants = Vec::with_capacity(task_count);
        for task in 0..task_count {
            // `ceil(groups / task_count)` chunks can leave the last tasks
            // without a group (8 groups over 6 tasks, for example).  Clamp the
            // start instead of slicing past the end; the padding loop below
            // still gives every variant its `per_task` entries.
            let start = (task * per_task).min(self.groups.len());
            let end = (start + per_task).min(self.groups.len());
            let mut groups = self.groups[start..end].to_vec();
            let mut filters = (start..end)
                .map(|index| {
                    self.filters_per_group
                        .get(index)
                        .cloned()
                        .unwrap_or_default()
                })
                .collect::<Vec<_>>();
            let mut file_counts = (start..end)
                .map(|index| self.file_counts.get(index).copied().unwrap_or(0))
                .collect::<Vec<_>>();
            while groups.len() < per_task {
                groups.push(PartitionFiles {
                    partition_desc: DEFAULT_PARTITION_DESC.to_string(),
                    files: Vec::new(),
                    total_bytes: 0,
                });
                filters.push(Vec::new());
                file_counts.push(0);
            }
            variants.push(Arc::new(self.with_groups(groups, filters, file_counts))
                as Arc<dyn ExecutionPlan>);
        }
        Ok(variants)
    }
}

impl std::fmt::Debug for IvmStreamExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "IvmStreamExec")
    }
}

impl DisplayAs for IvmStreamExec {
    fn fmt_as(
        &self,
        _format: DisplayFormatType,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        write!(f, "IvmStreamExec")
    }
}

impl ExecutionPlanProperties for IvmStreamExec {
    fn output_partitioning(&self) -> &Partitioning {
        &self.properties.partitioning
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
        &self.properties.eq_properties
    }
}

impl ExecutionPlan for IvmStreamExec {
    fn name(&self) -> &str {
        "IvmStreamExec"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DataFusionResult<Arc<Statistics>> {
        let mut statistics = Statistics::new_unknown(&self.schema);
        if self.estimated_bytes > 0 {
            // Recorded file sizes are compressed bytes, not the Arrow data the
            // scan emits; DataFusion uses the relative sizes to decide which
            // side of a hash join to build.
            statistics.total_byte_size =
                Precision::Inexact(self.estimated_bytes as usize);
        }
        Ok(Arc::new(statistics))
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<datafusion::execution::TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let mut builder = RecordBatchReceiverStreamBuilder::new(self.schema.clone(), 2);
        let tx = builder.tx();
        let group =
            self.groups
                .get(partition)
                .cloned()
                .unwrap_or_else(|| PartitionFiles {
                    partition_desc: DEFAULT_PARTITION_DESC.to_string(),
                    files: Vec::new(),
                    total_bytes: 0,
                });
        if group.files.is_empty() {
            drop(tx);
            return Ok(builder.build());
        }

        let table = self.table.clone();
        let filters = self
            .filters_per_group
            .get(partition)
            .cloned()
            .unwrap_or_default();
        let reader_projection = self.reader_projection.clone();
        let out_schema = self.out_schema.clone();
        let change_filter = self.change_filter.clone();
        let merge = self.merge;
        let gate = self.gate.clone();
        builder.spawn_blocking(move || {
            // LakeSoulIO owns the process-wide reader/writer runtime.  Drive
            // every scan stream on that runtime instead of creating a new
            // current-thread runtime per DataFusion partition.  This plan's
            // gate keeps at most four reader/state tasks active even when the
            // table has more buckets than the task budget.
            let _permit = lakesoul_io::session::GLOBAL_RUNTIME.block_on(async {
                gate.acquire_owned().await.map_err(|error| {
                    DataFusionError::Execution(format!("scan task gate closed: {error}"))
                })
            })?;
            lakesoul_io::session::GLOBAL_RUNTIME.block_on(async move {
                table
                    .stream_files_with_group(
                        group,
                        filters,
                        reader_projection.as_ref(),
                        Some(&out_schema),
                        change_filter.as_deref(),
                        merge,
                        None,
                        tx,
                    )
                    .await
                    .map_err(|error| DataFusionError::Execution(error.to_string()))
            })
        });
        let input = builder.build();
        let input: SendableRecordBatchStream = match &self.refresh_io {
            None => input,
            Some(refresh_io) => {
                let files = self.file_counts.get(partition).copied().unwrap_or(0) as u64;
                observability::add_files_read_shared(refresh_io, files);
                let schema = input.schema();
                Box::pin(RefreshCountingStream {
                    input,
                    schema,
                    refresh_io: refresh_io.clone(),
                })
            }
        };
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        Ok(Box::pin(MetricStream { input, baseline }))
    }
}

/// Counts rows consumed from a provider scan into the refresh's IO sink.
struct RefreshCountingStream {
    input: SendableRecordBatchStream,
    schema: SchemaRef,
    refresh_io: Arc<Mutex<RefreshIo>>,
}

impl Stream for RefreshCountingStream {
    type Item = DataFusionResult<arrow_array::RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        match self.input.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                observability::add_rows_scanned_shared(
                    &self.refresh_io,
                    batch.num_rows() as u64,
                );
                Poll::Ready(Some(Ok(batch)))
            }
            other => other,
        }
    }
}

impl datafusion::physical_plan::RecordBatchStream for RefreshCountingStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// Records poll time and output rows for one provider scan.
struct MetricStream {
    input: SendableRecordBatchStream,
    baseline: BaselineMetrics,
}

impl Stream for MetricStream {
    type Item = DataFusionResult<arrow_array::RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let timer = this.baseline.elapsed_compute().timer();
        let poll = this.input.as_mut().poll_next(cx);
        timer.done();
        this.baseline.record_poll(poll)
    }
}

impl datafusion::physical_plan::RecordBatchStream for MetricStream {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use tempfile::tempdir;

    use crate::{IvmRuntime, IvmTableOptions};

    fn table(schema: SchemaRef) -> IvmTable {
        IvmTable {
            table_id: "table-id".to_string(),
            table_name: "table".to_string(),
            namespace: "default".to_string(),
            domain: "public".to_string(),
            creator: String::new(),
            table_path: "file:///tmp/table".to_string(),
            schema,
            primary_keys: vec!["k".to_string()],
            range_partition_columns: Vec::new(),
            internal_columns: Vec::new(),
            bucket_columns: vec!["k".to_string()],
            hash_bucket_num: "4".to_string(),
            cdc_column: None,
            file_format: lakesoul_io::file_format::PhysicalFormat::Vortex,
            allow_fallback: true,
        }
    }

    #[test]
    fn append_only_files_become_independent_groups() {
        let groups = vec![PartitionFiles {
            partition_desc: "-5".to_string(),
            files: vec!["a.parquet".to_string(), "b.parquet".to_string()],
            total_bytes: 0,
        }];
        let split = IvmTableProvider::split_append_only_files(groups);
        assert_eq!(split.len(), 2);
        assert_eq!(split[0].files, vec!["a.parquet"]);
        assert_eq!(split[1].files, vec!["b.parquet"]);
    }

    /// A merge-on-read scan splits one metadata partition's files into one
    /// group per hash bucket. This is the generic path every read uses,
    /// including an aggregate rebuild's baseline scan, so the scan exposes one
    /// DataFusion partition per bucket without any operator-specific code.
    #[tokio::test]
    async fn merge_on_read_scan_splits_files_by_hash_bucket() {
        let runtime = IvmRuntime::from_env().await.unwrap();
        runtime.init_schema().await.unwrap();
        let dir = tempdir().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let name = format!("ivm_bucket_split_{}", uuid::Uuid::new_v4().simple());
        let table = runtime
            .create_table(
                IvmTableOptions::new(
                    name,
                    format!("file://{}", dir.path().join("table").display()),
                    schema,
                )
                .with_primary_keys(vec!["k".to_string()]),
            )
            .await
            .unwrap();
        // Four buckets, one file each, inside one metadata partition.
        let files = vec![
            "part-0_0.vortex".to_string(),
            "part-0_1.vortex".to_string(),
            "part-0_2.vortex".to_string(),
            "part-0_3.vortex".to_string(),
        ];
        let groups = vec![PartitionFiles {
            partition_desc: "-5".to_string(),
            files: files.clone(),
            total_bytes: 1024,
        }];
        let provider = runtime.table_provider_groups(&table, groups.clone());

        let split = provider.split_bucket_groups(groups.clone());
        assert_eq!(split.len(), 4, "one group per hash bucket");
        assert_eq!(
            split.iter().map(|group| group.total_bytes).sum::<u64>(),
            1024,
            "splitting buckets keeps the plan's summed byte estimate"
        );
        assert!(
            split.iter().all(|group| group.files.len() == 1),
            "each bucket keeps its own files: {split:?}"
        );
        let mut seen = split
            .iter()
            .flat_map(|group| group.files.iter().cloned())
            .collect::<Vec<_>>();
        seen.sort();
        assert_eq!(seen, files, "splitting is exhaustive and disjoint");

        // The resulting plan exposes one DataFusion partition per bucket, so
        // both local parallel execution and the distributed planner's scan
        // splitting can spread the work across buckets.
        let plan = provider.stream_plan_groups(groups, None, &[]).unwrap();
        assert!(
            plan.output_partitioning().partition_count() > 1,
            "the merge-on-read scan must expose parallel bucket partitions"
        );
    }

    #[test]
    fn scan_statistics_sum_the_groups_byte_estimates() {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let groups = vec![
            PartitionFiles {
                partition_desc: "-5".to_string(),
                files: vec!["a.vortex".to_string()],
                total_bytes: 123,
            },
            PartitionFiles {
                partition_desc: "-5".to_string(),
                files: vec!["b.vortex".to_string()],
                total_bytes: 456,
            },
        ];
        let filters = vec![Vec::new(); groups.len()];
        let file_counts = vec![1; groups.len()];
        let exec = IvmStreamExec::new(
            table(schema.clone()),
            Arc::new(groups),
            Arc::new(filters),
            None,
            schema,
            None,
            true,
            2,
            None,
            Arc::new(file_counts),
        );
        let statistics = exec
            .statistics_from_inputs(&[], &StatisticsArgs::new())
            .unwrap();
        assert_eq!(statistics.total_byte_size, Precision::Inexact(579));
    }

    #[test]
    fn split_for_tasks_covers_every_group_once() {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let groups = (0..5)
            .map(|index| PartitionFiles {
                partition_desc: "-5".to_string(),
                files: vec![format!("file-{index}.vortex")],
                total_bytes: 0,
            })
            .collect::<Vec<_>>();
        let filters = vec![Vec::new(); groups.len()];
        let file_counts = vec![1; groups.len()];
        let exec = IvmStreamExec::new(
            table(schema.clone()),
            Arc::new(groups),
            Arc::new(filters),
            None,
            schema,
            None,
            true,
            5,
            None,
            Arc::new(file_counts),
        );
        let variants = exec.split_for_tasks(2).unwrap();
        assert_eq!(variants.len(), 2);
        let mut seen = Vec::new();
        for variant in variants {
            let variant = variant.downcast_ref::<IvmStreamExec>().unwrap();
            assert_eq!(variant.groups().len(), 3);
            for group in variant.groups() {
                if let Some(file) = group.files.first() {
                    seen.push(file.clone());
                }
            }
        }
        seen.sort();
        assert_eq!(
            seen,
            (0..5)
                .map(|index| format!("file-{index}.vortex"))
                .collect::<Vec<_>>()
        );
    }
}
