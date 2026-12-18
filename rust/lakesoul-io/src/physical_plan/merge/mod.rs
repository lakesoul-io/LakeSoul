// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Implementation of the merge on read execution plan.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef, SortOptions};
use async_stream::try_stream;
use datafusion::catalog::memory::DataSourceExec;
use datafusion::dataframe::DataFrame;
use datafusion::datasource::physical_plan::FileScanConfigBuilder;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlanProperties, Partitioning, PlanProperties};
use datafusion::prelude::SessionContext;
use datafusion::{
    datasource::physical_plan::FileScanConfig,
    execution::TaskContext,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, SendableRecordBatchStream,
    },
};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{DFSchemaRef, DataFusionError, Result as DFResult};
use datafusion_substrait::substrait::proto::Plan;
use futures::StreamExt;

use self::sorted::merge_operator::MergeOperator;
use self::sorted::sorted_stream_merger::{SortedStream, build_sorted_stream_merger};
use crate::Result;
use crate::config::LakeSoulIOConfig;
use crate::execution_trace::instrument_record_batch_stream;
use crate::file_format::PhysicalFormat;
use crate::filter::parser::{FilterContainer, Parser as FilterParser};
use crate::stream::default_column::DefaultColumnStream;
use crate::stream::empty_schema::EmptySchemaStream;

pub mod sorted;

/// Builds the scan feeding one file into a [`MergeParquetExec`].
///
/// The k-way merge consumes each input as one stream sorted by the primary
/// keys: it only merges rows with equal keys when they surface adjacently
/// across streams, and `execute` rejects an input with more than one
/// partition. The scan therefore declares
///
/// - the primary key ordering, so file sources keep file order — the vortex
///   reader otherwise scans splits concurrently and yields batches out of
///   order, silently breaking merge-on-read deduplication;
/// - its file groups as its output partitioning, which makes
///   `FileScanConfig::repartitioned` refuse to byte-split the file:
///   `EnforceDistribution` splits every file scan of at least
///   `repartition_file_min_size` bytes into `target_partitions` ranges,
///   whatever its parent consumes.
pub fn merge_input_scan(
    config: FileScanConfig,
    primary_keys: &[String],
) -> Arc<dyn ExecutionPlan> {
    let partitions = config.file_groups.len();
    let ordering = primary_key_ordering(&config, primary_keys);
    let mut builder = FileScanConfigBuilder::from(config)
        .with_output_partitioning(Some(Partitioning::UnknownPartitioning(partitions)));
    if let Some(ordering) = ordering {
        builder = builder.with_output_ordering(vec![ordering]);
    }
    DataSourceExec::from_data_source(builder.build())
}

fn primary_key_ordering(
    config: &FileScanConfig,
    primary_keys: &[String],
) -> Option<LexOrdering> {
    let table_schema = config.file_source.table_schema().table_schema();
    LexOrdering::new(
        primary_keys
            .iter()
            .filter_map(|pk| {
                Column::new_with_schema(pk, table_schema).ok().map(|col| {
                    PhysicalSortExpr::new(Arc::new(col), SortOptions::default())
                })
            })
            .collect::<Vec<_>>(),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupPolicy {
    Required,
    ProvenUnique,
}

impl DedupPolicy {
    /// Compaction guarantees unique keys in `/compactdir` outputs. Writers must
    /// reserve that path marker for compacted files. Other paths require dedup.
    pub fn from_file_path(path: &str) -> Self {
        if path.contains("/compactdir") || path.starts_with("compactdir") {
            Self::ProvenUnique
        } else {
            Self::Required
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MergeSource {
    /// Higher versions win within one atomic merge. Gaps are allowed.
    pub precedence: usize,
    pub dedup: DedupPolicy,
    /// Explicit planning contract independent of per-stream uniqueness.
    pub single_input_bypass: bool,
}

impl MergeSource {
    pub fn from_file_path(
        precedence: usize,
        path: &str,
        single_input_bypass: bool,
    ) -> Self {
        Self {
            precedence,
            dedup: DedupPolicy::from_file_path(path),
            single_input_bypass,
        }
    }
}

#[derive(Debug, Clone)]
pub struct MergeInput {
    pub plan: Arc<dyn ExecutionPlan>,
    pub source: MergeSource,
}

#[derive(Debug, Clone)]
pub struct MergeScanInput {
    pub config: FileScanConfig,
    pub source: MergeSource,
}

impl MergeScanInput {
    pub fn into_input(self, primary_keys: &[String]) -> MergeInput {
        MergeInput {
            plan: merge_input_scan(self.config, primary_keys),
            source: self.source,
        }
    }
}

struct MergeStreamInput {
    stream: SendableRecordBatchStream,
    source: MergeSource,
}

/// One atomic MOR merge. Child order is file/version order within this unit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeWorkUnit {
    pub input_range: Range<usize>,
    pub default_column_value: Arc<HashMap<String, String>>,
    pub lane: usize,
}

/// [`ExecutionPlan`] implementation for the merge on read operation.
#[derive(Debug)]
pub struct MergeParquetExec {
    /// The schema of the merge on read operation.
    merged_schema: SchemaRef,
    /// The primary keys of the merge on read operation, which is the sorted columns.
    primary_keys: Arc<Vec<String>>,
    /// The merge operators of the merge on read operation.
    merge_operators: Arc<HashMap<String, String>>,
    /// The input execution plans of the merge on read operation.
    inputs: Vec<MergeInput>,
    /// The io config of the merge on read operation.
    io_config: LakeSoulIOConfig, // try use arc
    /// Atomic bucket merges, assigned to bounded, sequential execution lanes.
    work_units: Vec<MergeWorkUnit>,
    /// The properties of the merge on read operation.
    properties: Arc<PlanProperties>,
}

impl MergeParquetExec {
    /// Align the advertised merged schema with the values this plan can emit.
    ///
    /// A value field absent from an input may have no contribution for some
    /// keys and therefore produce NULL. Nullable input fields can likewise
    /// contribute NULL. Neither rule applies to declared primary keys or
    /// injected partition constants: retain their contract and let Arrow
    /// reject actual NULLs under a non-null declaration.
    fn merged_schema_with_input_nullability(
        merged_schema: SchemaRef,
        inputs: &[MergeInput],
        partition_columns: &[String],
        primary_keys: &[String],
    ) -> SchemaRef {
        let mut fields = None;
        for (index, field) in merged_schema.fields().iter().enumerate() {
            if !field.is_nullable()
                && !partition_columns.contains(field.name())
                && !primary_keys.contains(field.name())
                && inputs.iter().any(|input| {
                    input
                        .plan
                        .schema()
                        .column_with_name(field.name())
                        .is_none_or(|(_, input_field)| input_field.is_nullable())
                })
            {
                fields.get_or_insert_with(|| merged_schema.fields().to_vec())[index] =
                    Arc::new(field.as_ref().clone().with_nullable(true));
            }
        }
        match fields {
            Some(fields) => Arc::new(Schema::new_with_metadata(
                fields,
                merged_schema.metadata().clone(),
            )),
            None => merged_schema,
        }
    }

    pub fn new_with_inputs(
        schema: SchemaRef,
        inputs: Vec<MergeInput>,
        io_config: LakeSoulIOConfig,
        default_column_value: Arc<HashMap<String, String>>,
    ) -> Result<Self> {
        let work_units = vec![MergeWorkUnit {
            input_range: 0..inputs.len(),
            default_column_value,
            lane: 0,
        }];
        Self::new_with_work_units(schema, inputs, io_config, work_units, 1)
    }

    /// Build bucket-local merges sharing one schema and a bounded set of lanes.
    pub fn new_with_work_units(
        schema: SchemaRef,
        inputs: Vec<MergeInput>,
        io_config: LakeSoulIOConfig,
        work_units: Vec<MergeWorkUnit>,
        partition_count: usize,
    ) -> Result<Self> {
        let partition_columns: Vec<String> = work_units
            .iter()
            .flat_map(|unit| unit.default_column_value.keys().cloned())
            .collect();
        let schema = Self::merged_schema_with_input_nullability(
            schema,
            &inputs,
            &partition_columns,
            io_config.primary_keys_slice(),
        );
        Ok(Self::from_parts(
            schema,
            Arc::new(io_config.primary_keys.clone()),
            Arc::new(io_config.merge_operators.clone()),
            inputs,
            io_config,
            work_units,
            partition_count,
        )?)
    }
    /// Build a merge using the output schema frozen during planning.
    ///
    /// Unlike [`Self::new_with_inputs`], the provided `merged_schema` is used
    /// as-is: input-driven nullability refinement must be identical to what the
    /// original (coordinator-side) instance computed, so the schema of every
    /// per-task variant stays consistent for plan serialization.
    pub fn from_parts(
        merged_schema: SchemaRef,
        primary_keys: Arc<Vec<String>>,
        merge_operators: Arc<HashMap<String, String>>,
        mut inputs: Vec<MergeInput>,
        io_config: LakeSoulIOConfig,
        work_units: Vec<MergeWorkUnit>,
        partition_count: usize,
    ) -> DFResult<Self> {
        if partition_count == 0 || work_units.is_empty() {
            return Err(DataFusionError::Internal(
                "MergeParquetExec requires at least one lane and work unit".into(),
            ));
        }
        let mut end = 0;
        for unit in &work_units {
            if unit.input_range.start != end
                || unit.input_range.end < end
                || unit.input_range.end > inputs.len()
                || unit.lane >= partition_count
            {
                return Err(DataFusionError::Internal(
                    "MergeParquetExec has invalid work-unit spans or lane assignment"
                        .into(),
                ));
            }
            // Stream index breaks ties in the hot path, so canonicalize once here.
            let versions = &mut inputs[unit.input_range.clone()];
            if !versions.is_sorted_by(|a, b| a.source.precedence < b.source.precedence) {
                versions.sort_by_key(|input| input.source.precedence);
                if versions
                    .windows(2)
                    .any(|pair| pair[0].source.precedence == pair[1].source.precedence)
                {
                    return Err(DataFusionError::Internal(
                        "duplicate merge precedence within work unit".into(),
                    ));
                }
            }
            end = unit.input_range.end;
        }
        if end != inputs.len() {
            return Err(DataFusionError::Internal(
                "MergeParquetExec work units do not cover all children".into(),
            ));
        }
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&merged_schema)),
            Partitioning::UnknownPartitioning(partition_count),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            merged_schema,
            primary_keys,
            merge_operators,
            inputs,
            io_config,
            work_units,
            properties,
        })
    }

    /// The IO configuration backing this merge (files, options, merge flags).
    pub fn io_config(&self) -> &LakeSoulIOConfig {
        &self.io_config
    }

    /// The schema of the merge on read operation.
    pub fn merged_schema(&self) -> SchemaRef {
        Arc::clone(&self.merged_schema)
    }

    pub fn primary_keys(&self) -> Arc<Vec<String>> {
        self.primary_keys.clone()
    }

    pub fn work_units(&self) -> &[MergeWorkUnit] {
        &self.work_units
    }

    pub fn merge_operators(&self) -> Arc<HashMap<String, String>> {
        self.merge_operators.clone()
    }
}

impl DisplayAs for MergeParquetExec {
    fn fmt_as(
        &self,
        _t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(
            f,
            "MergeParquetExec: lanes={}, units={}",
            self.output_partitioning().partition_count(),
            self.work_units.len()
        )
    }
}

impl ExecutionPlanProperties for MergeParquetExec {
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

impl ExecutionPlan for MergeParquetExec {
    fn name(&self) -> &str {
        "MergeParquetExec"
    }

    fn schema(&self) -> SchemaRef {
        self.merged_schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.inputs.iter().map(|input| &input.plan).collect()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if inputs.len() != self.inputs.len() {
            return Err(DataFusionError::Internal(
                "MergeParquetExec child replacement must preserve work-unit spans".into(),
            ));
        }
        Ok(Arc::new(Self {
            merged_schema: self.schema(),
            inputs: inputs
                .into_iter()
                .zip(&self.inputs)
                .map(|(plan, input)| MergeInput {
                    plan,
                    source: input.source,
                })
                .collect(),
            primary_keys: self.primary_keys(),
            merge_operators: self.merge_operators(),
            io_config: self.io_config.clone(),
            work_units: self.work_units.clone(),
            properties: self.properties.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let partition_count = self.output_partitioning().partition_count();
        if partition >= partition_count {
            return Err(DataFusionError::Internal(format!(
                "Invalid merge lane {partition}; expected fewer than {partition_count}"
            )));
        }
        let schema = self.schema();
        let inputs = self.inputs.clone();
        let units: Vec<_> = self
            .work_units
            .iter()
            .filter(|unit| unit.lane == partition)
            .cloned()
            .collect();
        let primary_keys = self.primary_keys();
        let merge_operators = self.merge_operators();
        let skip_merge = self.io_config.skip_merge_on_read();
        let merged_schema = schema.clone();
        let stream = try_stream! {
            for unit in units {
                // No child of a later unit is executed until this merged stream
                // has been exhausted and dropped, including its retained buffers.
                let mut streams = Vec::with_capacity(unit.input_range.len());
                for paired in &inputs[unit.input_range.clone()] {
                    let input = &paired.plan;
                    let input_partition_count = input.output_partitioning().partition_count();
                    if input_partition_count != 1 {
                        Err(DataFusionError::Internal(format!(
                            "Merge input requires one partition, got {input_partition_count}"
                        )))?;
                    }
                    let stream = input.execute(0, context.clone())?;
                    let stream = match input_files(input) {
                        Some(files) => instrument_record_batch_stream(
                            stream,
                            info_span!(
                                "file_scan",
                                file = files.first,
                                file_format = files.format.name(),
                                file_count = files.count,
                                outcome = tracing::field::Empty,
                                output_batches = tracing::field::Empty,
                                output_rows = tracing::field::Empty,
                                error = tracing::field::Empty,
                            ),
                            "file_scan",
                        ),
                        None => stream,
                    };
                    streams.push(MergeStreamInput { stream, source: paired.source });
                }
                let reservation = MemoryConsumer::new(format!("LakeSoulMerge[{partition}]"))
                    .with_can_spill(false)
                    .register(&context.runtime_env().memory_pool);
                let mut merged = merge_stream(
                    streams,
                    merged_schema.clone(),
                    primary_keys.clone(),
                    unit.default_column_value,
                    merge_operators.clone(),
                    context.session_config().batch_size(),
                    skip_merge,
                    reservation,
                ).map_err(crate::stream::merge_memory::merge_error)?;
                while let Some(batch) = merged.next().await {
                    yield batch?;
                }
                drop(merged);
            }
        };
        Ok(instrument_record_batch_stream(
            Box::pin(RecordBatchStreamAdapter::new(schema, stream)),
            info_span!(
                "merge_parquet_execute",
                partition,
                input_count = self.inputs.len(),
                unit_count = self.work_units.len(),
                primary_key_count = self.primary_keys.len(),
                outcome = tracing::field::Empty,
                output_batches = tracing::field::Empty,
                output_rows = tracing::field::Empty,
                error = tracing::field::Empty,
            ),
            "merge_parquet",
        ))
    }
}

/// The files one merge input reads.
struct InputFiles<'a> {
    /// Store-relative path of the input's first file.
    first: &'a str,
    /// How many files the input reads.
    count: usize,
    /// Physical format the input's files are stored in.
    format: PhysicalFormat,
}

/// Describes `input` when it is a plain DataFusion file scan.
///
/// Merge inputs are not always scans — a primary-key locator or an
/// already-distributed stage feeds the merge too — so `None` only means the
/// files are unknown, never that the input is broken.
fn input_files(input: &Arc<dyn ExecutionPlan>) -> Option<InputFiles<'_>> {
    let config = input
        .downcast_ref::<DataSourceExec>()?
        .data_source()
        .downcast_ref::<FileScanConfig>()?;
    let mut files = config.file_groups.iter().flat_map(|group| group.files());
    let first = files.next()?.path().as_ref();
    Some(InputFiles {
        first,
        count: 1 + files.count(),
        format: PhysicalFormat::from_extension(first).ok()?,
    })
}

/// Merge the streams into a single stream.
fn merge_stream(
    streams: Vec<MergeStreamInput>,
    merged_schema: SchemaRef,
    primary_keys: Arc<Vec<String>>,
    default_column_value: Arc<HashMap<String, String>>,
    merge_operators: Arc<HashMap<String, String>>,
    batch_size: usize,
    skip_merge: bool,
    reservation: MemoryReservation,
) -> Result<SendableRecordBatchStream> {
    let merge_on_read = if skip_merge || primary_keys.is_empty() {
        info!("skip merge on read");
        false
    } else {
        !matches!(streams.as_slice(), [input]
            if merge_operators.is_empty() && input.source.single_input_bypass)
    };
    let merge_stream = if !merge_on_read {
        info!("not merge on read use DefaultColumnStream");
        Box::pin(DefaultColumnStream::new_from_streams_with_default(
            streams.into_iter().map(|input| input.stream).collect(),
            merged_schema,
            default_column_value,
        ))
    } else {
        info!("use sorted merger");
        let physical_schema = Arc::new(Schema::new(
            merged_schema
                .fields
                .iter()
                .filter_map(|field| {
                    if default_column_value.get(field.name()).is_none() {
                        // phycial reserve
                        Some(field.clone())
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>(),
        ));

        // A primary key may contain a constant a data file does not store (a
        // partition column injected on read): the merge key then only resolves
        // when the merge runs on the merged schema, with the constants part of
        // the batches.  The constant is fixed per stream (one partition per
        // read), so it cannot change the merged order.  When the primary keys
        // are all physically stored, the previous physical-schema merge is
        // kept.
        let keys_need_defaults = primary_keys
            .iter()
            .any(|key| default_column_value.contains_key(key));
        let merge_schema = if keys_need_defaults {
            merged_schema.clone()
        } else {
            physical_schema.clone()
        };

        let merge_ops = merge_schema
            .fields()
            .iter()
            .map(|field| {
                MergeOperator::from_name(
                    merge_operators
                        .get(field.name())
                        .unwrap_or(&String::from("UseLast")),
                )
            })
            .collect::<Vec<_>>();

        let streams = streams
            .into_iter()
            .map(|MergeStreamInput { stream: s, source }| {
                let stream: SendableRecordBatchStream = if keys_need_defaults {
                    Box::pin(DefaultColumnStream::new_from_streams_with_default(
                        vec![s],
                        merged_schema.clone(),
                        default_column_value.clone(),
                    ))
                } else {
                    Box::pin(DefaultColumnStream::new_from_stream(
                        s,
                        physical_schema.clone(),
                    ))
                };
                SortedStream::new(stream, source.dedup)
            })
            .collect();
        build_sorted_stream_merger(
            streams,
            primary_keys,
            merge_schema,
            merged_schema.clone(),
            batch_size,
            default_column_value.clone(),
            merge_ops,
            reservation,
        )?
    };
    Ok(merge_stream)
}

/// Compute the intersection of the dataframe schema and the request schema.
fn schema_intersection(df_schema: DFSchemaRef, request_schema: SchemaRef) -> Vec<Expr> {
    let mut exprs = Vec::new();
    for field in request_schema.fields() {
        if df_schema.field_with_unqualified_name(field.name()).is_ok() {
            exprs.push(Expr::Column(datafusion::common::Column::new_unqualified(
                field.name(),
            )));
        }
    }
    exprs
}

/// Convert the filter string from Java or [`datafusion_substrait::substrait::proto::Plan`] to the [`datafusion::logical_expr::Expr`].
pub async fn convert_filter(
    ctx: &SessionContext,
    df: &DataFrame,
    filter_str: Vec<String>,
    filter_protos: Vec<Plan>,
    filter_bufs: Vec<Vec<u8>>,
) -> Result<Vec<Expr>> {
    let iter = filter_str
        .into_iter()
        .map(FilterContainer::String)
        .chain(filter_protos.into_iter().map(FilterContainer::Plan))
        .chain(filter_bufs.into_iter().map(FilterContainer::RawBuf));

    let mut exprs: Vec<Expr> = Vec::new();

    for container in iter {
        exprs.extend(
            FilterParser::parse_filter_container(ctx, df.schema(), container).await?,
        );
    }
    Ok(exprs)
}

/// Execute the dataframe by colum pruning and row filtering.
pub async fn prune_filter_and_execute(
    df: DataFrame,
    request_schema: SchemaRef,
    filters: Vec<Expr>,
    batch_size: usize,
) -> Result<SendableRecordBatchStream> {
    debug!("filters: {:?}", filters);
    let df_schema = df.schema().clone();
    // find columns requested and prune otherPlans
    let cols = schema_intersection(Arc::new(df_schema.clone()), request_schema.clone());
    debug!("cols: {:?}", cols);
    if cols.is_empty() {
        let stream: SendableRecordBatchStream =
            Box::pin(EmptySchemaStream::new(batch_size, df.count().await?));
        return Ok(stream);
    }
    // row filtering should go first since filter column may not in the selected cols
    let df = filters.into_iter().try_fold(df, |df, f| df.filter(f))?;
    // column pruning
    let df = df.select(cols)?;
    // return a stream
    Ok(df.execute_stream().await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::fmt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::memory_pool::{
        MemoryLimit, MemoryPool, UnboundedMemoryPool,
    };
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_plan::empty::EmptyExec;

    use crate::config::LakeSoulIOConfigBuilder;

    /// Counts live `LakeSoulMerge` consumers: one per merge that has opened
    /// and not yet been dropped.
    #[derive(Debug, Default)]
    struct MergeTrackingPool {
        inner: UnboundedMemoryPool,
        active: AtomicUsize,
        peak: AtomicUsize,
    }

    impl MergeTrackingPool {
        fn is_merge(consumer: &MemoryConsumer) -> bool {
            consumer.name().starts_with("LakeSoulMerge")
        }
    }

    impl fmt::Display for MergeTrackingPool {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "merge_tracking")
        }
    }

    impl MemoryPool for MergeTrackingPool {
        fn name(&self) -> &str {
            "merge_tracking"
        }

        fn register(&self, consumer: &MemoryConsumer) {
            if Self::is_merge(consumer) {
                let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak.fetch_max(active, Ordering::SeqCst);
            }
            self.inner.register(consumer);
        }

        fn unregister(&self, consumer: &MemoryConsumer) {
            if Self::is_merge(consumer) {
                self.active.fetch_sub(1, Ordering::SeqCst);
            }
            self.inner.unregister(consumer);
        }

        fn grow(&self, reservation: &MemoryReservation, additional: usize) {
            self.inner.grow(reservation, additional);
        }

        fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
            self.inner.shrink(reservation, shrink);
        }

        fn try_grow(
            &self,
            reservation: &MemoryReservation,
            additional: usize,
        ) -> DFResult<()> {
            self.inner.try_grow(reservation, additional)
        }

        fn reserved(&self) -> usize {
            self.inner.reserved()
        }

        fn memory_limit(&self) -> MemoryLimit {
            self.inner.memory_limit()
        }
    }

    /// Waits, bounded, until no merge consumer is registered: the v2 merger
    /// runs on a spawned task that is aborted with its stream, so its consumer
    /// disappears at the runtime's next scheduling point.
    async fn await_released(pool: &Arc<MergeTrackingPool>) {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while pool.active.load(Ordering::SeqCst) != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the merge's consumer must be released");
    }

    fn task_context(pool: &Arc<MergeTrackingPool>) -> Arc<TaskContext> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(pool) as Arc<dyn MemoryPool>)
            .build_arc()
            .unwrap();
        Arc::new(TaskContext::default().with_runtime(runtime))
    }

    fn kv_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("v", DataType::Int32, false),
        ]))
    }

    /// One sorted, single-partition version file of `(id, v)` rows.
    fn version(ids: &[i32], v: i32) -> Arc<dyn ExecutionPlan> {
        let batch = RecordBatch::try_new(
            kv_schema(),
            vec![
                Arc::new(Int32Array::from(ids.to_vec())) as ArrayRef,
                Arc::new(Int32Array::from(vec![v; ids.len()])) as ArrayRef,
            ],
        )
        .unwrap();
        MemorySourceConfig::try_new_exec(&[vec![batch]], kv_schema(), None).unwrap()
    }

    /// A merge input that fails when polled.
    #[derive(Debug)]
    struct FailingExec {
        properties: Arc<PlanProperties>,
    }

    impl FailingExec {
        fn plan() -> Arc<dyn ExecutionPlan> {
            Arc::new(Self {
                properties: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(kv_schema()),
                    Partitioning::UnknownPartitioning(1),
                    EmissionType::Incremental,
                    Boundedness::Bounded,
                )),
            })
        }
    }

    impl DisplayAs for FailingExec {
        fn fmt_as(
            &self,
            _t: DisplayFormatType,
            f: &mut std::fmt::Formatter,
        ) -> std::fmt::Result {
            write!(f, "FailingExec")
        }
    }

    impl ExecutionPlan for FailingExec {
        fn name(&self) -> &str {
            "FailingExec"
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
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> DFResult<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> DFResult<SendableRecordBatchStream> {
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                kv_schema(),
                futures::stream::once(async {
                    Err(DataFusionError::Execution("injected input failure".into()))
                }),
            )))
        }
    }

    /// Builds a merge over `units`, each a list of version inputs in commit
    /// order, assigned round-robin to `lanes`.
    fn merge_over(
        units: Vec<Vec<Arc<dyn ExecutionPlan>>>,
        lanes: usize,
    ) -> MergeParquetExec {
        let mut inputs = Vec::new();
        let mut work_units = Vec::new();
        for (index, versions) in units.into_iter().enumerate() {
            let start = inputs.len();
            inputs.extend(
                versions
                    .into_iter()
                    .enumerate()
                    .map(|(i, plan)| MergeInput {
                        plan,
                        source: MergeSource::from_file_path(i, "", false),
                    }),
            );
            work_units.push(MergeWorkUnit {
                input_range: start..inputs.len(),
                default_column_value: Arc::new(HashMap::new()),
                lane: index % lanes,
            });
        }
        MergeParquetExec::new_with_work_units(
            kv_schema(),
            inputs,
            LakeSoulIOConfigBuilder::new()
                .with_primary_keys(vec!["id".to_string()])
                .build(),
            work_units,
            lanes,
        )
        .unwrap()
    }

    /// `(id, v)` rows of `batches`.
    fn rows(batches: &[RecordBatch]) -> Vec<(i32, i32)> {
        let mut rows = Vec::new();
        for batch in batches {
            let column = |index: usize| {
                batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .clone()
            };
            let (ids, values) = (column(0), column(1));
            assert_eq!(ids.null_count() + values.null_count(), 0);
            rows.extend(
                (0..batch.num_rows()).map(|row| (ids.value(row), values.value(row))),
            );
        }
        rows.sort_unstable();
        rows
    }

    async fn collect_lane(
        exec: &MergeParquetExec,
        lane: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<Vec<RecordBatch>> {
        let mut stream = exec.execute(lane, context)?;
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch?);
        }
        Ok(batches)
    }

    fn paired_version(i: usize, ids: &[i32], path: &str) -> MergeInput {
        MergeInput {
            plan: version(ids, i as i32),
            source: MergeSource::from_file_path(i, path, false),
        }
    }

    fn paired_merge(inputs: Vec<MergeInput>) -> Result<MergeParquetExec> {
        MergeParquetExec::new_with_inputs(
            kv_schema(),
            inputs,
            LakeSoulIOConfigBuilder::new()
                .with_primary_key("id")
                .build(),
            Arc::new(HashMap::new()),
        )
    }

    #[tokio::test]
    async fn canonical_versions_survive_regrouping_and_child_replacement() {
        let pool = Arc::new(MergeTrackingPool::default());
        for order in [[0usize, 1, 2], [0, 2, 1]] {
            let versions = [
                paired_version(0, &[1], "/compactdir/base"),
                paired_version(1, &[1], "middle"),
                paired_version(2, &[1], "last"),
            ];
            let inputs = order.into_iter().map(|i| versions[i].clone()).collect();
            let exec = Arc::new(paired_merge(inputs).unwrap());
            for (child, input) in exec.children().into_iter().zip(&versions) {
                assert!(Arc::ptr_eq(child, &input.plan));
            }
            let batches = collect_lane(&exec, 0, task_context(&pool)).await.unwrap();
            assert_eq!(rows(&batches), [(1, 2)]);
            assert!(exec.clone().with_new_children(vec![]).is_err());
            let children = (3..6).map(|i| version(&[1], i)).collect();
            let replaced = exec.with_new_children(children).unwrap();
            let replaced = replaced.downcast_ref::<MergeParquetExec>().unwrap();
            for (input, original) in replaced.inputs.iter().zip(&versions) {
                assert_eq!(input.source, original.source);
            }
            let batches = collect_lane(replaced, 0, task_context(&pool))
                .await
                .unwrap();
            assert_eq!(rows(&batches), [(1, 5)]);
        }
        let duplicate = vec![paired_version(7, &[1], "a"), paired_version(7, &[2], "b")];
        assert!(paired_merge(duplicate).is_err());
    }

    #[tokio::test]
    async fn proven_unique_still_requires_merge_key_validation() {
        let input = paired_version(1, &[1], "/compactdir/c");
        assert_eq!(input.source.dedup, DedupPolicy::ProvenUnique);
        let config = LakeSoulIOConfigBuilder::new()
            .with_primary_key("missing")
            .build();
        let exec = MergeParquetExec::new_with_inputs(
            kv_schema(),
            vec![input],
            config,
            Arc::new(HashMap::new()),
        )
        .unwrap();
        let pool = Arc::new(MergeTrackingPool::default());
        assert!(collect_lane(&exec, 0, task_context(&pool)).await.is_err());
    }

    #[tokio::test]
    async fn gaps_do_not_transfer_dedup_or_enable_bypass() {
        let pool = Arc::new(MergeTrackingPool::default());
        for base in [0, 1] {
            let mut inputs = vec![
                paired_version(base, &[1], "/compactdir/c"),
                paired_version(2, &[1, 2, 2], "delta"),
            ];
            for input in &mut inputs {
                input.source.single_input_bypass = true;
            }
            let exec = paired_merge(inputs).unwrap();
            let batches = collect_lane(&exec, 0, task_context(&pool)).await.unwrap();
            assert_eq!(rows(&batches), [(1, 2), (2, 2)]);
        }
        let cases = [(true, false, 2), (false, false, 1), (true, true, 1)];
        for (bypass, operator, count) in cases {
            let mut input = paired_version(2, &[1, 1], "delta");
            input.source.single_input_bypass = bypass;
            let mut config = LakeSoulIOConfigBuilder::new()
                .with_files(vec!["dropped", "delta"])
                .with_primary_key("id");
            if operator {
                config = config.with_merge_op("v".into(), "UseLast".into());
            }
            let exec = MergeParquetExec::new_with_inputs(
                kv_schema(),
                vec![input],
                config.build(),
                Arc::new(HashMap::new()),
            )
            .unwrap();
            let batches = collect_lane(&exec, 0, task_context(&pool)).await.unwrap();
            assert_eq!(rows(&batches).len(), count);
        }
    }

    /// Six units over two lanes: each lane opens its units one after another,
    /// so both lanes together never hold more than two merges, and every
    /// unit's latest version is emitted exactly once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lanes_open_one_merge_at_a_time() {
        let units = (0..6)
            .map(|unit| {
                let ids = [10 * unit, 10 * unit + 1];
                vec![version(&ids, 1), version(&ids[..1], 2)]
            })
            .collect();
        let exec = merge_over(units, 2);
        let pool = Arc::new(MergeTrackingPool::default());
        let context = task_context(&pool);

        let (lane0, lane1) = futures::join!(
            collect_lane(&exec, 0, Arc::clone(&context)),
            collect_lane(&exec, 1, Arc::clone(&context)),
        );
        let mut batches = lane0.unwrap();
        batches.extend(lane1.unwrap());
        let expected: Vec<_> = (0..6)
            .flat_map(|unit| [(10 * unit, 2), (10 * unit + 1, 1)])
            .collect();
        assert_eq!(rows(&batches), expected);
        let peak = pool.peak.load(Ordering::SeqCst);
        assert!(
            (1..=2).contains(&peak),
            "{peak} merges open across two lanes"
        );
        assert_eq!(pool.active.load(Ordering::SeqCst), 0);
        assert_eq!(pool.reserved(), 0);

        let single = Arc::new(MergeTrackingPool::default());
        collect_lane(&exec, 0, task_context(&single)).await.unwrap();
        assert_eq!(single.peak.load(Ordering::SeqCst), 1, "one lane, one merge");
    }

    /// A failing input fails its lane and releases the merge it opened, both
    /// when it is the lane's first unit and after earlier units completed.
    #[tokio::test]
    async fn failing_unit_releases_its_merge() {
        for failing_first in [true, false] {
            let ok = vec![version(&[1, 2], 1), version(&[2], 2)];
            let failing = vec![version(&[3], 1), FailingExec::plan()];
            let units = if failing_first {
                vec![failing, ok]
            } else {
                vec![ok, failing]
            };
            let exec = merge_over(units, 1);
            let pool = Arc::new(MergeTrackingPool::default());
            let error = collect_lane(&exec, 0, task_context(&pool))
                .await
                .expect_err("the failing unit must fail the lane");
            assert!(
                error.to_string().contains("injected input failure"),
                "unexpected error: {error}"
            );
            assert_eq!(pool.peak.load(Ordering::SeqCst), 1);
            await_released(&pool).await;
            assert_eq!(pool.reserved(), 0);
        }
    }

    /// Dropping a lane mid-unit releases the open merge and never opens the
    /// lane's later units.
    #[tokio::test]
    async fn dropping_a_lane_releases_its_merge() {
        let units = (0..3)
            .map(|unit| vec![version(&[unit], 1), version(&[unit], 2)])
            .collect();
        let exec = merge_over(units, 1);
        let pool = Arc::new(MergeTrackingPool::default());
        let mut stream = exec.execute(0, task_context(&pool)).unwrap();
        stream.next().await.unwrap().unwrap();
        drop(stream);
        // The v2 merger runs on a spawned task that is aborted with its stream,
        // so the task (and the merge's consumer) is dropped at the runtime's
        // next scheduling point rather than synchronously.
        await_released(&pool).await;
        // One unit was merged, and dropping the lane kept the later units from
        // opening: a consumer from a later unit would raise the peak. Do not
        // assert the consumer is still open before the drop: the v2 merger
        // reads a whole unit into its channel buffer, so a small unit can be
        // finished and released before its first batch is read.
        assert_eq!(pool.peak.load(Ordering::SeqCst), 1);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn new_with_inputs_marks_missing_requested_fields_nullable() {
        // Simulate schema evolution: the old file was written before `evolved`
        // existed, while the table/requested schema now includes it.
        let merged_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("evolved", DataType::Utf8, false),
        ]));
        let old_file_schema =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let new_file_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("evolved", DataType::Utf8, false),
        ]));
        let inputs = vec![
            Arc::new(EmptyExec::new(old_file_schema)) as Arc<dyn ExecutionPlan>,
            Arc::new(EmptyExec::new(new_file_schema)) as Arc<dyn ExecutionPlan>,
        ];

        let exec = MergeParquetExec::new_with_inputs(
            merged_schema,
            inputs
                .into_iter()
                .enumerate()
                .map(|(i, plan)| MergeInput {
                    plan,
                    source: MergeSource::from_file_path(i, "", false),
                })
                .collect(),
            LakeSoulIOConfigBuilder::new().build(),
            Arc::new(HashMap::new()),
        )
        .unwrap();

        assert!(
            exec.schema()
                .field_with_name("evolved")
                .unwrap()
                .is_nullable(),
            "fields missing from any input schema must be nullable because default-column projection synthesizes nulls"
        );
        assert!(
            !exec.schema().field_with_name("id").unwrap().is_nullable(),
            "fields present and non-nullable in every input should keep their nullability"
        );
    }
}
