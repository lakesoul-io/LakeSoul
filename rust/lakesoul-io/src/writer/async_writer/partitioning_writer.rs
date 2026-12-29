// SPDX-FileCopyrightText: 2023 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Implementation of the partitioning writer.
//!
//! The writer hashes rows into LakeSoul's persisted hash buckets *before*
//! sorting, then sorts each bucket independently and writes one file per
//! bucket per rolling window.  Sorting after repartitioning matches the
//! default write plan's parallelism: a large append no longer funnels every
//! row through one global `SortExec` before the bucket split.  Each bucket
//! task owns a bounded sort window, so a 600M-row bootstrap cannot turn into
//! one unbounded sort spill while still writing sorted bucket files for
//! merge-on-read.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use arrow::array::{Array, ArrayRef, RecordBatch, UInt64Array};
use arrow::datatypes::{DataType, Field, SchemaRef};
use arrow::row::{RowConverter, SortField};
use arrow_schema::SortOptions;
use datafusion_common::DataFusionError;
use datafusion_execution::{
    SendableRecordBatchStream, TaskContext,
    memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation},
};
use datafusion_physical_expr::{
    EquivalenceProperties, LexOrdering, PhysicalSortExpr, expressions::Column,
};
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties,
    execution_plan::{Boundedness, EmissionType},
    metrics::{Metric, MetricsSet},
    sorts::sort::SortExec,
    stream::RecordBatchStreamAdapter,
};
use datafusion_session::Session;
use futures::StreamExt;
use rootcause::{Report, bail, report};
use tokio::{
    sync::{
        Notify, Semaphore,
        mpsc::{Receiver, Sender, channel},
        watch,
    },
    task::JoinHandle,
};

use crate::{
    Result,
    config::{IOSchema, LakeSoulIOConfig, LakeSoulIOConfigBuilder},
    file_format::PhysicalFormat,
    helpers::{
        columnar_values_to_partition_desc, columnar_values_to_sub_path,
        get_batch_memory_size, get_columnar_values, transform::uniform_schema,
    },
    session::LakeSoulIOSession,
    utils::{hash::create_hashes, random_str},
    writer::{SendableWriter, create_leaf_writer},
};

use super::{AsyncBatchWriter, FlushOutput, rolling_settings};

const INCREMENTAL_INDEX_COLUMN: &str = "__self_incremental_index__";
/// Minimum memory budget we ask the shared sort pool for per concurrent
/// bucket sort.  Small pools therefore run fewer bucket flushes at once
/// instead of slicing the pool into slices too small for a spilling merge.
const MIN_SORT_CONCURRENCY_BYTES: usize = 32 * 1024 * 1024;

/// A spawned task that aborts when dropped, like `SpawnedTask`, with an
/// explicit abort-and-join path for the worker error cleanup.
struct AbortOnDrop<T> {
    handle: Option<JoinHandle<T>>,
}

impl<T: Send + 'static> AbortOnDrop<T> {
    fn spawn<F>(future: F) -> Self
    where
        F: std::future::Future<Output = T> + Send + 'static,
    {
        Self {
            handle: Some(tokio::spawn(future)),
        }
    }

    fn abort(&self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }

    async fn join(mut self) -> std::result::Result<T, tokio::task::JoinError> {
        // Await through the guard without taking the handle out first: if the
        // caller's future is dropped (timeout/select), Drop still aborts the
        // task instead of detaching it.
        let result = match self.handle.as_mut() {
            Some(handle) => handle.await,
            None => panic!("task already joined"),
        };
        self.handle = None;
        result
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

/// Cancellation state shared by the writer handle and its worker tree.
///
/// [`Cancellation::cancel`] publishes the flag before waking the router so a
/// router observing a closed input channel also observes cancellation.
struct Cancellation {
    cancelled: AtomicBool,
    notify: Notify,
}

impl Cancellation {
    fn new() -> Self {
        Self {
            cancelled: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        self.notify.notify_one();
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    async fn wait(&self) {
        self.notify.notified().await;
    }
}

/// The schema and sort/write settings shared by every bucket task.
struct BucketWriterParams {
    /// Input schema after the optional stable-sort index column was appended.
    sort_schema: SchemaRef,
    /// Physical schema stored in the bucket files (aux sort columns removed).
    writer_schema: SchemaRef,
    writer_io_config: LakeSoulIOConfig,
    io_config_builder: LakeSoulIOConfigBuilder,
    range_partitions: Arc<Vec<String>>,
    /// Indices in `sort_schema` producing `writer_schema` in file order.
    output_indices: Vec<usize>,
    /// Indices in `writer_schema` excluding range partition columns.
    data_projection: Vec<usize>,
    /// Ordering inside one bucket: range, primary keys, aux sort columns.
    sort_columns: Vec<(String, SortOptions)>,
    rolling_rows: usize,
    /// Effective byte limit for one bucket window: the smaller of the
    /// configured rolling threshold and the bucket's share of the pool.
    byte_limit: Option<u64>,
    /// Total pool limit, if finite, used to reject single chunks that can
    /// never fit.
    pool_limit: Option<usize>,
    physical_format: PhysicalFormat,
    bucket_count: usize,
    bucket_columns: Vec<String>,
    stable_sort: bool,
    /// Shared memory pool used by both pending bucket windows and sorts.
    memory_pool: Arc<dyn MemoryPool>,
    /// Limits concurrent bucket sorts and writes so small shared memory pools
    /// can still hold one spilling sort's merge workspace.
    sort_gate: Arc<Semaphore>,
    /// Requests every bucket worker to flush its pending window when another
    /// bucket cannot reserve memory from the shared pool.
    flush_requests: watch::Sender<u64>,
    /// Advances whenever a bucket finishes a flush, waking memory waiters.
    flush_completions: watch::Sender<u64>,
    /// Published before the input channel closes so a dropped or aborted
    /// writer discards queued batches instead of flushing them on EOF.
    cancel: Arc<Cancellation>,
}

struct WriterOutcome {
    outputs: Vec<FlushOutput>,
    metrics: Vec<Arc<Metric>>,
}

/// Write rows into dynamically partitioned / bucketed files.
///
/// Rows are split by LakeSoul's persisted hash, then each bucket is sorted
/// and written by its own task.  `file_rolling_rows`/`file_rolling_bytes`
/// bound one bucket's sort window; when reached, that bucket flushes a sorted
/// file and starts the next window, so the writer never needs to hold or sort
/// the full append in one operator.
pub struct PartitioningAsyncWriter {
    schema: SchemaRef,
    sender: Option<Sender<std::result::Result<RecordBatch, DataFusionError>>>,
    task: Option<AbortOnDrop<Result<WriterOutcome>>>,
    err: Option<Report>,
    buffered_size: u64,
    io_session: Arc<LakeSoulIOSession>,
    metrics: MetricsSet,
    cancel: Arc<Cancellation>,
}

impl PartitioningAsyncWriter {
    pub fn try_new(io_session: Arc<LakeSoulIOSession>) -> Result<Self> {
        let io_config = io_session.io_config().clone();
        let schema = io_config.target_schema.0.clone();
        let cancel = Arc::new(Cancellation::new());
        let params = Arc::new(build_params(
            io_config.clone(),
            &io_session,
            Arc::clone(&cancel),
        )?);
        let capacity = io_config.receiver_capacity.max(1);
        let (sender, receiver) =
            channel::<std::result::Result<RecordBatch, DataFusionError>>(capacity);
        let task = AbortOnDrop::spawn(run_worker(receiver, params, io_session.clone()));
        Ok(Self {
            schema,
            sender: Some(sender),
            task: Some(task),
            err: None,
            buffered_size: 0,
            io_session,
            metrics: MetricsSet::new(),
            cancel,
        })
    }
}

fn pool_memory_limit(io_session: &LakeSoulIOSession) -> Option<usize> {
    let pool_limit = match io_session
        .task_ctx()
        .runtime_env()
        .memory_pool
        .memory_limit()
    {
        MemoryLimit::Finite(bytes) => Some(bytes),
        MemoryLimit::Infinite | MemoryLimit::Unknown => None,
    };
    match (pool_limit, io_session.io_config().pool_size()) {
        (Some(pool), Some(configured)) => Some(pool.min(configured)),
        (pool, configured) => pool.or(configured),
    }
}

fn sort_concurrency(io_session: &LakeSoulIOSession, bucket_count: usize) -> usize {
    let bucket_count = bucket_count.max(1);
    match pool_memory_limit(io_session) {
        Some(bytes) if bytes > 0 => (bytes / MIN_SORT_CONCURRENCY_BYTES)
            .max(1)
            .min(bucket_count),
        _ => bucket_count,
    }
}

fn build_params(
    io_config: LakeSoulIOConfig,
    io_session: &LakeSoulIOSession,
    cancel: Arc<Cancellation>,
) -> Result<BucketWriterParams> {
    let target_schema = io_config.target_schema.0.clone();
    let stable_sort = io_config.stable_sort();
    let mut sort_columns = Vec::new();
    for column in io_config
        .range_partitions_slice()
        .iter()
        .chain(io_config.primary_keys_slice())
        .chain(io_config.aux_sort_cols_slice())
    {
        if !sort_columns.iter().any(|(existing, _)| existing == column) {
            sort_columns.push((column.clone(), SortOptions::default()));
        }
    }
    let sort_schema = if stable_sort {
        let mut fields = target_schema.fields().iter().cloned().collect::<Vec<_>>();
        fields.push(Arc::new(Field::new(
            INCREMENTAL_INDEX_COLUMN,
            DataType::UInt64,
            false,
        )));
        sort_columns.push((INCREMENTAL_INDEX_COLUMN.to_string(), SortOptions::default()));
        Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            target_schema.metadata().clone(),
        ))
    } else {
        target_schema.clone()
    };
    for (column, _) in &sort_columns {
        if sort_schema.field_with_name(column).is_err() {
            bail!(
                "sort column {column:?} is not part of the input schema for {}",
                io_config.primary_keys_slice().join(",")
            );
        }
    }

    let aux_sort_cols = io_config.aux_sort_cols_slice();
    let writer_schema = if aux_sort_cols.is_empty() {
        target_schema.clone()
    } else {
        let fields = target_schema
            .fields()
            .iter()
            .filter(|field| !aux_sort_cols.contains(field.name()))
            .cloned()
            .collect::<Vec<_>>();
        Arc::new(arrow_schema::Schema::new(fields))
    };
    let output_indices = writer_schema
        .fields()
        .iter()
        .map(|field| {
            sort_schema.index_of(field.name()).map_err(|error| {
                report!(
                    "writer field {} missing from sort schema: {error}",
                    field.name()
                )
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let range_partitions = io_config.range_partitions_slice().to_vec();
    let data_projection = writer_schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| !range_partitions.contains(field.name()))
        .map(|(index, _)| index)
        .collect::<Vec<_>>();

    let primary_keys = io_config.primary_keys_slice();
    let bucket_count = if primary_keys.is_empty() && range_partitions.is_empty() {
        1
    } else {
        io_config.get_hash_bucket_num()?.max(1)
    };
    let bucket_columns = io_config.hash_partitioning_columns_slice().to_vec();
    if !primary_keys.starts_with(&bucket_columns) {
        bail!(
            "hash partitioning columns {:?} must be a prefix of primary keys {:?}",
            bucket_columns,
            primary_keys
        );
    }
    let physical_format = io_config.physical_format()?;
    let mut writer_io_config = io_config.clone();
    writer_io_config.target_schema = IOSchema(uniform_schema(writer_schema.clone()));
    let io_config_builder = LakeSoulIOConfigBuilder::from(writer_io_config.clone());
    let (rolling_rows, rolling_bytes) = rolling_settings(&io_config);
    let memory_pool = io_session.task_ctx().memory_pool().clone();
    let pool_limit = pool_memory_limit(io_session);
    let sort_reserve = io_session
        .config()
        .options()
        .execution
        .sort_spill_reservation_bytes;
    // Leave the sorter's merge reserve and a quarter of the remaining pool
    // for sort input/merge, so pending windows cannot starve a bucket sort.
    let pending_budget = pool_limit.map(|limit| {
        let available = limit.saturating_sub(sort_reserve) as u128;
        ((available * 3 / 4) / bucket_count.max(1) as u128).max(1) as u64
    });
    let byte_limit = match (rolling_bytes > 0, pending_budget) {
        (true, Some(budget)) => Some(rolling_bytes.min(budget)),
        (true, None) => Some(rolling_bytes),
        (false, Some(budget)) => Some(budget),
        (false, None) => None,
    };
    let sort_gate = Arc::new(Semaphore::new(sort_concurrency(io_session, bucket_count)));
    let (flush_requests, _) = watch::channel(0u64);
    let (flush_completions, _) = watch::channel(0u64);
    Ok(BucketWriterParams {
        sort_schema,
        writer_schema,
        writer_io_config,
        io_config_builder,
        range_partitions: Arc::new(range_partitions),
        output_indices,
        data_projection,
        sort_columns,
        rolling_rows,
        byte_limit,
        pool_limit,
        physical_format,
        bucket_count,
        bucket_columns,
        stable_sort,
        memory_pool,
        sort_gate,
        flush_requests,
        flush_completions,
        cancel,
    })
}

enum RouteError {
    Other(Report),
    Bucket { bucket: usize, error: Report },
}

impl From<Report> for RouteError {
    fn from(error: Report) -> Self {
        Self::Other(error)
    }
}

async fn abort_bucket_tasks(handles: &mut [Option<AbortOnDrop<Result<WriterOutcome>>>]) {
    for slot in handles.iter_mut() {
        if let Some(task) = slot.take() {
            task.abort();
            let _ = task.join().await;
        }
    }
}

async fn run_worker(
    mut input: Receiver<std::result::Result<RecordBatch, DataFusionError>>,
    params: Arc<BucketWriterParams>,
    io_session: Arc<LakeSoulIOSession>,
) -> Result<WriterOutcome> {
    let capacity = 2;
    let mut senders = Vec::with_capacity(params.bucket_count.max(1));
    let mut handles: Vec<Option<AbortOnDrop<Result<WriterOutcome>>>> =
        Vec::with_capacity(params.bucket_count.max(1));
    let task_count = params.bucket_count.max(1);
    for bucket in 0..task_count {
        let (tx, rx) =
            channel::<std::result::Result<RecordBatch, DataFusionError>>(capacity);
        senders.push(tx);
        let params = Arc::clone(&params);
        let io_session = Arc::clone(&io_session);
        handles.push(Some(AbortOnDrop::spawn(async move {
            bucket_worker(bucket, rx, params, io_session).await
        })));
    }

    let mut index = 0u64;
    let mut failure: Option<Report> = None;
    loop {
        if params.cancel.is_cancelled() {
            break;
        }
        let item = tokio::select! {
            biased;
            _ = params.cancel.wait() => None,
            item = input.recv() => item,
        };
        let Some(item) = item else {
            break;
        };
        let batch = match item {
            Ok(batch) => batch,
            Err(error) => {
                failure = Some(report!("partitioning writer input: {error}"));
                break;
            }
        };
        if batch.num_rows() == 0 {
            continue;
        }
        let batch = if params.stable_sort {
            let rows = batch.num_rows();
            let index_array =
                Arc::new(UInt64Array::from_iter_values(index..index + rows as u64))
                    as ArrayRef;
            index += rows as u64;
            let mut columns = batch.columns().to_vec();
            columns.push(index_array);
            match RecordBatch::try_new(params.sort_schema.clone(), columns) {
                Ok(batch) => batch,
                Err(error) => {
                    failure = Some(report!("append stable sort index: {error}"));
                    break;
                }
            }
        } else {
            batch
        };
        let routed = tokio::select! {
            biased;
            _ = params.cancel.wait() => None,
            routed = route_batch(&batch, &params, &senders) => Some(routed),
        };
        let Some(routed) = routed else {
            break;
        };
        if let Err(error) = routed {
            failure = Some(match error {
                RouteError::Bucket { bucket, error } => {
                    let bucket_failure = match handles[bucket].take() {
                        Some(task) => match task.join().await {
                            Ok(Err(error)) => Some(error),
                            Ok(Ok(_)) => None,
                            Err(error) => Some(report!(
                                "bucket {bucket} writer task failed: {error}"
                            )),
                        },
                        None => None,
                    };
                    abort_bucket_tasks(&mut handles).await;
                    bucket_failure.unwrap_or(error)
                }
                RouteError::Other(error) => {
                    abort_bucket_tasks(&mut handles).await;
                    error
                }
            });
            break;
        }
    }

    let cancelled = params.cancel.is_cancelled();
    if failure.is_some() || cancelled {
        abort_bucket_tasks(&mut handles).await;
        drop(senders);
        if cancelled {
            return Ok(WriterOutcome {
                outputs: Vec::new(),
                metrics: Vec::new(),
            });
        }
        return Err(failure.unwrap_or_else(|| report!("partitioning writer aborted")));
    }

    drop(senders);
    let mut outcomes = Vec::with_capacity(handles.len());
    for index in 0..handles.len() {
        let Some(task) = handles[index].take() else {
            continue;
        };
        match task.join().await {
            Ok(Ok(outcome)) => outcomes.push(outcome),
            Ok(Err(error)) => {
                abort_bucket_tasks(&mut handles).await;
                return Err(error);
            }
            Err(error) => {
                abort_bucket_tasks(&mut handles).await;
                return Err(report!("bucket writer task failed: {error}"));
            }
        }
    }
    let mut outputs = Vec::new();
    let mut metrics = Vec::new();
    for outcome in outcomes {
        outputs.extend(outcome.outputs);
        metrics.extend(outcome.metrics);
    }
    Ok(WriterOutcome { outputs, metrics })
}

async fn route_batch(
    batch: &RecordBatch,
    params: &BucketWriterParams,
    senders: &[Sender<std::result::Result<RecordBatch, DataFusionError>>],
) -> std::result::Result<(), RouteError> {
    if params.bucket_count <= 1 || params.bucket_columns.is_empty() || senders.len() <= 1
    {
        senders[0]
            .send(Ok(batch.clone()))
            .await
            .map_err(|error| RouteError::Bucket {
                bucket: 0,
                error: report!("send bucket batch: {error}"),
            })?;
        return Ok(());
    }
    let arrays = params
        .bucket_columns
        .iter()
        .map(|column| {
            batch.column_by_name(column).cloned().ok_or_else(|| {
                RouteError::Other(report!(
                    "bucket column {column:?} missing from writer batch"
                ))
            })
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let mut hashes = vec![0u32; batch.num_rows()];
    create_hashes(&arrays, &mut hashes)?;
    let bucket_count = params.bucket_count as u32;
    let mut buckets: Vec<Vec<u32>> =
        (0..params.bucket_count).map(|_| Vec::new()).collect();
    for (row, hash) in hashes.into_iter().enumerate() {
        buckets[(hash % bucket_count) as usize].push(row as u32);
    }
    for (bucket, rows) in buckets.into_iter().enumerate() {
        if rows.is_empty() {
            continue;
        }
        let indices = arrow::array::UInt32Array::from(rows);
        let columns = batch
            .columns()
            .iter()
            .map(|column| {
                arrow::compute::take(column.as_ref(), &indices, None)
                    .map_err(|error| report!("split batch into bucket {bucket}: {error}"))
            })
            .collect::<std::result::Result<Vec<_>, Report>>()?;
        let split = RecordBatch::try_new(batch.schema(), columns)
            .map_err(|error| report!("build bucket {bucket} batch: {error}"))?;
        senders[bucket]
            .send(Ok(split))
            .await
            .map_err(|error| RouteError::Bucket {
                bucket,
                error: report!("send bucket {bucket} batch: {error}"),
            })?;
    }
    Ok(())
}

struct BucketWindow {
    batches: Vec<RecordBatch>,
    rows: usize,
    bytes: u64,
    /// Cumulative uncharged bytes retained by disproportionate slices.
    retained_excess: usize,
    reservation: MemoryReservation,
}

impl BucketWindow {
    fn new(pool: &Arc<dyn MemoryPool>, bucket: usize) -> Self {
        let reservation =
            MemoryConsumer::new(format!("PartitioningWriterPending[{bucket}]"))
                .register(pool);
        Self {
            batches: Vec::new(),
            rows: 0,
            bytes: 0,
            retained_excess: 0,
            reservation,
        }
    }

    fn is_empty(&self) -> bool {
        self.batches.is_empty()
    }

    fn try_reserve(&self, bytes: u64) -> std::result::Result<(), DataFusionError> {
        let bytes = usize::try_from(bytes).map_err(|_| {
            DataFusionError::ResourcesExhausted(format!(
                "partitioning writer chunk of {bytes} bytes exceeds addressable memory"
            ))
        })?;
        self.reservation.try_grow(bytes)
    }

    fn push(
        &mut self,
        batch: RecordBatch,
        rows: usize,
        bytes: u64,
        retained_excess: usize,
    ) {
        self.batches.push(batch);
        self.rows += rows;
        self.bytes += bytes;
        self.retained_excess += retained_excess;
    }

    fn take(&mut self) -> Vec<RecordBatch> {
        self.reservation.free();
        self.rows = 0;
        self.bytes = 0;
        self.retained_excess = 0;
        std::mem::take(&mut self.batches)
    }
}

/// Maximum cumulative backing-buffer excess one pending window may retain
/// without compacting the incoming batch.
const MAX_PENDING_RETAINED_EXCESS: usize = 32 * 1024;
/// Maximum wait without progress for a pool whose capacity is unknown.
const UNKNOWN_LIMIT_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

fn batch_buffer_memory_size(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|array| array.get_buffer_memory_size())
        .sum()
}

/// A zero-copy Arrow slice keeps the whole source buffer alive. Compact slices
/// whose backing buffers would pin substantially more memory than the pending
/// window reserves for them, bounding the cumulative uncharged excess.
fn compact_batch_if_needed(
    batch: RecordBatch,
    accumulated_excess: usize,
) -> Result<(RecordBatch, usize)> {
    let rows = batch.num_rows();
    if rows == 0 {
        return Ok((batch, 0));
    }
    let logical = get_batch_memory_size(&batch)?;
    let retained = batch_buffer_memory_size(&batch);
    if retained <= logical.saturating_mul(2) {
        return Ok((batch, 0));
    }
    let excess = retained - logical;
    let remaining = MAX_PENDING_RETAINED_EXCESS.saturating_sub(accumulated_excess);
    if excess <= remaining {
        return Ok((batch, excess));
    }
    let Ok(rows) = u32::try_from(rows) else {
        return Ok((batch, excess));
    };
    let indices = arrow::array::UInt32Array::from_iter_values(0..rows);
    let columns = batch
        .columns()
        .iter()
        .map(|column| {
            arrow::compute::take(column.as_ref(), &indices, None)
                .map_err(|error| report!("compact partitioning writer slice: {error}"))
        })
        .collect::<std::result::Result<Vec<_>, Report>>()?;
    let compacted = RecordBatch::try_new(batch.schema(), columns)
        .map_err(|error| report!("compact partitioning writer slice: {error}"))?;
    let compacted_logical = get_batch_memory_size(&compacted)?;
    let compacted_retained = batch_buffer_memory_size(&compacted);
    let compacted_excess = if compacted_retained > compacted_logical.saturating_mul(2) {
        compacted_retained - compacted_logical
    } else {
        0
    };
    Ok((compacted, compacted_excess))
}

struct BucketState {
    bucket: usize,
    window: BucketWindow,
    outputs: Vec<FlushOutput>,
    metrics: Vec<Arc<Metric>>,
    range_splitter: RangeSplitter,
    flush_completions: watch::Receiver<u64>,
}

impl BucketState {
    fn try_new(bucket: usize, params: &BucketWriterParams) -> Result<Self> {
        let range_splitter = RangeSplitter::try_new(
            &params.writer_schema,
            params.range_partitions.as_slice(),
        )?;
        Ok(Self {
            bucket,
            window: BucketWindow::new(&params.memory_pool, bucket),
            outputs: Vec::new(),
            metrics: Vec::new(),
            range_splitter,
            flush_completions: params.flush_completions.subscribe(),
        })
    }

    async fn flush(
        &mut self,
        params: &BucketWriterParams,
        io_session: &Arc<LakeSoulIOSession>,
    ) -> Result<()> {
        if self.window.is_empty() {
            return Ok(());
        }
        let result = flush_window(
            self.bucket,
            &mut self.window,
            params,
            io_session,
            &mut self.range_splitter,
        )
        .await;
        params
            .flush_completions
            .send_modify(|generation| *generation = generation.wrapping_add(1));
        let (window_outputs, window_metrics) = result?;
        self.outputs.extend(window_outputs);
        self.metrics.extend(window_metrics);
        Ok(())
    }

    async fn reserve(
        &mut self,
        bytes: u64,
        params: &BucketWriterParams,
        io_session: &Arc<LakeSoulIOSession>,
    ) -> Result<()> {
        let mut unknown_wait_started = None;
        loop {
            match self.window.try_reserve(bytes) {
                Ok(()) => return Ok(()),
                Err(error) => {
                    if !self.window.is_empty() {
                        self.flush(params, io_session).await?;
                        unknown_wait_started = None;
                        continue;
                    }
                    if let Some(limit) = params.pool_limit
                        && usize::try_from(bytes).is_ok_and(|bytes| bytes > limit)
                    {
                        bail!(
                            "partitioning writer chunk of {bytes} bytes exceeds memory pool limit {limit}"
                        );
                    }
                    if params.memory_pool.reserved() == 0 {
                        // The pool may have become empty between our failed
                        // allocation and this check. Retry once before treating
                        // the rejection as permanent.
                        match self.window.try_reserve(bytes) {
                            Ok(()) => return Ok(()),
                            Err(retry_error) => {
                                if params.memory_pool.reserved() == 0 {
                                    return Err(report!(
                                        "partitioning writer failed to reserve {bytes} bytes of pending memory: {retry_error}"
                                    ));
                                }
                            }
                        }
                    }
                    if params.pool_limit.is_none() {
                        let started = *unknown_wait_started
                            .get_or_insert_with(std::time::Instant::now);
                        if started.elapsed() >= UNKNOWN_LIMIT_WAIT {
                            return Err(report!(
                                "partitioning writer could not reserve {bytes} bytes from a memory pool with an unknown limit within {UNKNOWN_LIMIT_WAIT:?}: {error}"
                            ));
                        }
                    }
                    // Nothing is pending in this bucket; ask other buckets to
                    // release their windows and wait for a flush or external
                    // memory to free up.
                    params.flush_requests.send_modify(|generation| {
                        *generation = generation.wrapping_add(1)
                    });
                    tokio::select! {
                        changed = self.flush_completions.changed() => {
                            if changed.is_err() {
                                bail!("partitioning writer flush notifications closed");
                            }
                        }
                        _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
                    }
                }
            }
        }
    }

    async fn push(
        &mut self,
        batch: RecordBatch,
        params: &BucketWriterParams,
        io_session: &Arc<LakeSoulIOSession>,
    ) -> Result<()> {
        let (batch, retained_excess) =
            compact_batch_if_needed(batch, self.window.retained_excess)?;
        let bytes = get_batch_memory_size(&batch)? as u64;
        let rows = batch.num_rows();
        if !self.window.is_empty()
            && window_full(params, self.window.rows, self.window.bytes, rows, bytes)
        {
            self.flush(params, io_session).await?;
        }
        self.reserve(bytes, params, io_session).await?;
        self.window.push(batch, rows, bytes, retained_excess);
        if window_full(params, self.window.rows, self.window.bytes, 0, 0) {
            self.flush(params, io_session).await?;
        }
        Ok(())
    }
}

async fn bucket_worker(
    bucket: usize,
    mut input: Receiver<std::result::Result<RecordBatch, DataFusionError>>,
    params: Arc<BucketWriterParams>,
    io_session: Arc<LakeSoulIOSession>,
) -> Result<WriterOutcome> {
    let mut state = BucketState::try_new(bucket, &params)?;
    let mut flush_requests = params.flush_requests.subscribe();
    loop {
        let item = tokio::select! {
            biased;
            changed = flush_requests.changed() => {
                if changed.is_err() {
                    break;
                }
                state.flush(&params, &io_session).await?;
                continue;
            }
            item = input.recv() => item,
        };
        let Some(item) = item else {
            break;
        };
        let batch = match item {
            Ok(batch) => batch,
            Err(error) => return Err(report!("bucket {bucket} input: {error}")),
        };
        if batch.num_rows() == 0 {
            continue;
        }
        let bytes = get_batch_memory_size(&batch)? as u64;
        let chunk_rows = bucket_chunk_rows(&params, &batch, bytes);
        if chunk_rows >= batch.num_rows() {
            state.push(batch, &params, &io_session).await?;
            continue;
        }
        let mut offset = 0;
        while offset < batch.num_rows() {
            let length = chunk_rows.min(batch.num_rows() - offset);
            let slice = batch.slice(offset, length);
            state.push(slice, &params, &io_session).await?;
            offset += length;
        }
    }
    state.flush(&params, &io_session).await?;
    Ok(WriterOutcome {
        outputs: state.outputs,
        metrics: state.metrics,
    })
}

fn window_full(
    params: &BucketWriterParams,
    rows: usize,
    bytes: u64,
    add_rows: usize,
    add_bytes: u64,
) -> bool {
    (params.rolling_rows > 0 && rows.saturating_add(add_rows) >= params.rolling_rows)
        || params
            .byte_limit
            .is_some_and(|limit| bytes.saturating_add(add_bytes) >= limit)
}

fn bucket_chunk_rows(
    params: &BucketWriterParams,
    batch: &RecordBatch,
    bytes: u64,
) -> usize {
    let rows = batch.num_rows();
    let mut limit = rows;
    if params.rolling_rows > 0 {
        limit = limit.min(params.rolling_rows);
    }
    if let Some(byte_limit) = params.byte_limit
        && rows > 0
    {
        let rows_by_bytes = ((byte_limit as u128).saturating_mul(rows as u128)
            / bytes.max(1) as u128)
            .max(1) as usize;
        limit = limit.min(rows_by_bytes);
    }
    limit.max(1)
}

/// Split a sorted batch into contiguous range-partition groups.
struct RangeSplitter {
    columns: Vec<String>,
    converter: Option<RowConverter>,
}

impl RangeSplitter {
    fn try_new(schema: &SchemaRef, columns: &[String]) -> Result<Self> {
        let converter = if columns.is_empty() {
            None
        } else {
            let fields = columns
                .iter()
                .map(|column| {
                    let field = schema.field_with_name(column).map_err(|error| {
                        report!("range partition column {column:?} missing: {error}")
                    })?;
                    Ok(SortField::new(field.data_type().clone()))
                })
                .collect::<Result<Vec<_>>>()?;
            Some(RowConverter::new(fields).map_err(|error| {
                report!("build range partition row converter: {error}")
            })?)
        };
        Ok(Self {
            columns: columns.to_vec(),
            converter,
        })
    }

    fn split(&self, batch: &RecordBatch) -> Result<Vec<RecordBatch>> {
        if self.columns.is_empty() || batch.num_rows() <= 1 {
            return Ok(vec![batch.clone()]);
        }
        let arrays =
            self.columns
                .iter()
                .map(|column| {
                    batch.column_by_name(column).cloned().ok_or_else(|| {
                        report!("range column {column:?} missing from batch")
                    })
                })
                .collect::<Result<Vec<_>>>()?;
        let rows = self
            .converter
            .as_ref()
            .expect("converter is present when range columns are nonempty")
            .convert_columns(&arrays)
            .map_err(|error| report!("encode range partition values: {error}"))?;
        let mut slices = Vec::new();
        let mut start = 0;
        for row in 1..batch.num_rows() {
            if rows.row(row).as_ref() != rows.row(start).as_ref() {
                slices.push(batch.slice(start, row - start));
                start = row;
            }
        }
        slices.push(batch.slice(start, batch.num_rows() - start));
        Ok(slices)
    }
}

async fn flush_window(
    bucket: usize,
    window: &mut BucketWindow,
    params: &BucketWriterParams,
    io_session: &Arc<LakeSoulIOSession>,
    range_splitter: &mut RangeSplitter,
) -> Result<(Vec<FlushOutput>, Vec<Arc<Metric>>)> {
    if window.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let _sort_slot = params
        .sort_gate
        .acquire()
        .await
        .map_err(|error| report!("acquire bucket sort slot: {error}"))?;
    let batches = window.take();
    let mut writers: HashMap<String, SendableWriter> = HashMap::new();
    let mut metrics = Vec::new();
    let result: Result<()> = async {
        if params.sort_columns.is_empty() {
            for batch in batches {
                if batch.num_rows() == 0 {
                    continue;
                }
                let batch = project_batch(&batch, &params.output_indices)?;
                write_routed_batch(
                    bucket,
                    batch,
                    params,
                    io_session,
                    range_splitter,
                    &mut writers,
                )
                .await?;
            }
            return Ok(());
        }
        let sort_ctx = io_session.task_ctx();
        let (sort_exec, mut stream) = execute_sort(params, batches, &sort_ctx)?;
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|error| report!("bucket sort stream: {error}"))?;
            if batch.num_rows() == 0 {
                continue;
            }
            let batch = project_batch(&batch, &params.output_indices)?;
            write_routed_batch(
                bucket,
                batch,
                params,
                io_session,
                range_splitter,
                &mut writers,
            )
            .await?;
        }
        drop(stream);
        if let Some(ms) = sort_exec.metrics() {
            metrics.extend(ms.iter().cloned());
        }
        Ok::<(), Report>(())
    }
    .await;
    if let Err(error) = result {
        for (_, writer) in writers {
            let _ = writer.abort_and_close().await;
        }
        return Err(error);
    }

    let mut outputs = Vec::new();
    let mut flush_tasks = Vec::with_capacity(writers.len());
    for (partition_desc, writer) in writers {
        flush_tasks.push(async move {
            let mut written = writer.flush_and_close().await?;
            for output in &mut written {
                output.partition_desc = partition_desc.clone();
            }
            Ok::<Vec<FlushOutput>, Report>(written)
        });
    }
    for result in futures::future::join_all(flush_tasks).await {
        outputs.extend(result?);
    }
    Ok((outputs, metrics))
}

/// Streams a bucket window into `SortExec` one batch at a time.
///
/// Using a streaming source instead of `MemorySourceConfig` lets the sorter's
/// memory reservation copy and spill batches as they are consumed, and frees
/// the window's input buffers while the merge stream runs.
#[derive(Debug)]
struct BucketBatchesExec {
    schema: SchemaRef,
    batches: Mutex<Vec<RecordBatch>>,
    properties: Arc<PlanProperties>,
}

impl BucketBatchesExec {
    fn new(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
        Self {
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema.clone()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            schema,
            batches: Mutex::new(batches),
        }
    }
}

impl DisplayAs for BucketBatchesExec {
    fn fmt_as(
        &self,
        _t: DisplayFormatType,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        write!(f, "BucketBatchesExec")
    }
}

impl ExecutionPlanProperties for BucketBatchesExec {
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

impl ExecutionPlan for BucketBatchesExec {
    fn name(&self) -> &str {
        "BucketBatchesExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion_physical_expr::PhysicalExpr>,
        ) -> std::result::Result<
            datafusion_common::tree_node::TreeNodeRecursion,
            DataFusionError,
        >,
    ) -> std::result::Result<
        datafusion_common::tree_node::TreeNodeRecursion,
        DataFusionError,
    > {
        Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> std::result::Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> std::result::Result<SendableRecordBatchStream, DataFusionError> {
        let batches = std::mem::take(
            &mut *self
                .batches
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        let stream =
            futures::stream::iter(batches.into_iter().map(Ok::<_, DataFusionError>));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream,
        )))
    }
}

fn execute_sort(
    params: &BucketWriterParams,
    batches: Vec<RecordBatch>,
    task_ctx: &Arc<TaskContext>,
) -> Result<(
    Arc<SortExec>,
    datafusion::execution::SendableRecordBatchStream,
)> {
    let sort_exprs = params
        .sort_columns
        .iter()
        .map(|(name, options)| {
            let column = Column::new_with_schema(name, params.sort_schema.as_ref())
                .map_err(|error| report!("sort column {name:?}: {error}"))?;
            Ok(PhysicalSortExpr {
                expr: Arc::new(column),
                options: *options,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let ordering = LexOrdering::new(sort_exprs)
        .ok_or_else(|| report!("partitioning writer has empty sort expressions"))?;
    let input = Arc::new(BucketBatchesExec::new(params.sort_schema.clone(), batches));
    let sort_exec = Arc::new(SortExec::new(ordering, input));
    let stream = sort_exec
        .execute(0, Arc::clone(task_ctx))
        .map_err(|error| report!("execute bucket sort: {error}"))?;
    Ok((sort_exec, stream))
}

fn project_batch(batch: &RecordBatch, indices: &[usize]) -> Result<RecordBatch> {
    if indices.len() == batch.num_columns()
        && indices
            .iter()
            .enumerate()
            .all(|(index, selected)| index == *selected)
    {
        return Ok(batch.clone());
    }
    batch
        .project(indices)
        .map_err(|error| report!("project sorted batch: {error}"))
}

async fn write_routed_batch(
    bucket: usize,
    batch: RecordBatch,
    params: &BucketWriterParams,
    io_session: &Arc<LakeSoulIOSession>,
    range_splitter: &mut RangeSplitter,
    writers: &mut HashMap<String, SendableWriter>,
) -> Result<()> {
    let slices = range_splitter.split(&batch)?;
    for slice in slices {
        if slice.num_rows() == 0 {
            continue;
        }
        let columnar_values =
            get_columnar_values(&slice, Arc::clone(&params.range_partitions))?;
        let partition_desc = columnar_values_to_partition_desc(&columnar_values);
        let sub_path = columnar_values_to_sub_path(&columnar_values);
        if !writers.contains_key(&partition_desc) {
            let file_path = format!(
                "{}{}part-{}_{:0>4}.{}",
                params.writer_io_config.prefix(),
                sub_path,
                random_str(16),
                bucket,
                params.physical_format.extension()
            );
            let config = params
                .io_config_builder
                .clone()
                .with_files(vec![file_path])
                .build();
            let session = Arc::new(io_session.with_io_config(config));
            let writer = create_leaf_writer(session)?;
            writers.insert(partition_desc.clone(), writer);
        }
        let data_batch = if params.range_partitions.is_empty() {
            slice
        } else {
            slice
                .project(&params.data_projection)
                .map_err(|error| report!("project range partition columns: {error}"))?
        };
        writers
            .get_mut(&partition_desc)
            .expect("writer was inserted above")
            .write_record_batch(data_batch)
            .await?;
    }
    Ok(())
}

impl Drop for PartitioningAsyncWriter {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.as_ref() {
            task.abort();
        }
    }
}

#[async_trait::async_trait]
impl AsyncBatchWriter for PartitioningAsyncWriter {
    async fn write_record_batch(&mut self, batch: RecordBatch) -> Result<()> {
        if let Some(err) = &self.err {
            bail!("Already failed by {}", err)
        }
        let memory_size = get_batch_memory_size(&batch)? as u64;
        let sender = self
            .sender
            .as_ref()
            .ok_or_else(|| report!("partitioning writer sender is closed"))?;
        if let Err(send_err) = sender.send(Ok(batch)).await {
            if let Some(task) = self.task.take() {
                match task.join().await {
                    Ok(Err(error)) => self.err = Some(error),
                    Ok(Ok(_)) => {
                        self.err = Some(report!("partitioning writer exited early"))
                    }
                    Err(error) => {
                        self.err =
                            Some(report!("partitioning writer task failed: {error}"));
                    }
                }
            } else {
                self.err = Some(report!("partitioning writer send failed: {send_err}"));
            }
            return Err(self
                .err
                .as_ref()
                .map(|error| report!("{error}"))
                .unwrap_or_else(|| {
                    report!("partitioning writer send failed: {send_err}")
                }));
        }
        self.buffered_size += memory_size;
        Ok(())
    }

    async fn flush(&mut self) -> Result<Vec<FlushOutput>> {
        let Some(task) = self.task.take() else {
            bail!("writer already aborted or flushed")
        };
        self.sender.take();
        let span = tracing::info_span!("partitioning writer flush");
        let _guard = span.enter();
        let result = match task.join().await {
            Ok(Ok(outcome)) => {
                self.metrics = MetricsSet::new();
                for metric in outcome.metrics {
                    self.metrics.push(metric);
                }
                tracing::info!("flush completed");
                Ok(outcome.outputs)
            }
            Ok(Err(error)) => Err(error),
            Err(error) => Err(report!("partitioning writer task failed: {error}")),
        };
        self.buffered_size = 0;
        result
    }

    async fn abort(&mut self) -> Result<()> {
        let Some(task) = self.task.take() else {
            return Ok(());
        };
        // Publish cancellation before dropping the last sender: otherwise the
        // router can observe EOF and flush pending rows before the flag is set.
        self.cancel.cancel();
        self.sender.take();
        let result = match task.join().await {
            Ok(Ok(_)) | Ok(Err(_)) => Ok(()),
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(report!("partitioning writer task failed: {error}")),
        };
        self.buffered_size = 0;
        result
    }

    async fn close(self: Box<Self>) -> Result<()> {
        Ok(())
    }

    async fn flush_and_close(mut self: Box<Self>) -> Result<Vec<FlushOutput>> {
        let this = &mut *self;
        let output = this.flush().await?;
        self.close().await?;
        Ok(output)
    }

    async fn flush_and_close_with_metrics(
        mut self: Box<Self>,
    ) -> Result<(Vec<FlushOutput>, Option<MetricsSet>)> {
        let this = &mut *self;
        let output = this.flush().await?;
        let metrics = this.metrics();
        self.close().await?;
        Ok((output, metrics))
    }

    async fn abort_and_close(mut self: Box<Self>) -> Result<()> {
        let this = &mut *self;
        this.abort().await?;
        self.close().await
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn buffered_size(&self) -> u64 {
        self.buffered_size
    }

    fn io_session(&self) -> &Arc<LakeSoulIOSession> {
        &self.io_session
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone())
    }
}
