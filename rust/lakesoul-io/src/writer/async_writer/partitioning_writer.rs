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
        Arc, LazyLock, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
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
        Notify, OwnedSemaphorePermit, Semaphore,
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

/// State shared by every partitioning writer that uses the same memory pool.
///
/// Pending windows are charged against one pool-wide budget derived from the
/// pool's own finite capacity so parallel writers cannot collectively starve
/// a sort.  A writer's configured `pool_size` can tighten its own window
/// budget, but it never changes the shared capacity contract.  Flush requests
/// are delivered to individual pending windows so one waiter's backpressure
/// does not flush every bucket of every writer.
struct SharedPoolState {
    pending_used: AtomicUsize,
    pending_limit: AtomicUsize,
    finite_pool_limit: Option<usize>,
    sort_reserve: AtomicUsize,
    sort_concurrency: usize,
    sort_gate: Option<Arc<Semaphore>>,
    flush_completions: watch::Sender<u64>,
    active_flushes: AtomicUsize,
    windows: Mutex<HashMap<u64, Weak<PendingWindowHandle>>>,
    next_window_id: AtomicU64,
}

impl SharedPoolState {
    fn new(pool_limit: Option<usize>, sort_reserve: usize) -> Self {
        let (flush_completions, _) = watch::channel(0u64);
        // Pending windows keep 3/4 of the pool after sort reserves, so each
        // concurrent sort needs 4x its minimum workspace in pool capacity to
        // leave at least MIN_SORT_CONCURRENCY_BYTES of headroom per sort.
        let sort_gate = pool_limit.map(|limit| {
            Arc::new(Semaphore::new(
                (limit / (4 * MIN_SORT_CONCURRENCY_BYTES)).max(1),
            ))
        });
        let sort_concurrency = sort_gate
            .as_ref()
            .map(|gate| gate.available_permits())
            .unwrap_or(0);
        let state = Self {
            pending_used: AtomicUsize::new(0),
            pending_limit: AtomicUsize::new(usize::MAX),
            finite_pool_limit: pool_limit,
            sort_reserve: AtomicUsize::new(sort_reserve),
            sort_concurrency,
            sort_gate,
            flush_completions,
            active_flushes: AtomicUsize::new(0),
            windows: Mutex::new(HashMap::new()),
            next_window_id: AtomicU64::new(1),
        };
        state.recompute_pending_limit();
        state
    }

    fn update_budget(&self, sort_reserve: usize) {
        let previous = self.sort_reserve.fetch_max(sort_reserve, Ordering::SeqCst);
        if sort_reserve > previous {
            self.recompute_pending_limit();
        }
    }

    fn recompute_pending_limit(&self) {
        let pending_limit = match self.finite_pool_limit {
            None => usize::MAX,
            Some(pool_limit) => pending_limit_for(
                pool_limit,
                self.sort_reserve.load(Ordering::SeqCst),
                self.sort_concurrency,
            ),
        };
        self.pending_limit.store(pending_limit, Ordering::SeqCst);
    }

    fn finite_pool_limit(&self) -> Option<usize> {
        self.finite_pool_limit
    }

    fn sort_gate(&self) -> Option<Arc<Semaphore>> {
        self.sort_gate.clone()
    }

    fn pending_limit(&self) -> usize {
        self.pending_limit.load(Ordering::SeqCst)
    }

    fn pending_used(&self) -> usize {
        self.pending_used.load(Ordering::SeqCst)
    }

    fn try_charge(&self, bytes: usize) -> bool {
        let limit = self.pending_limit();
        if limit == usize::MAX {
            self.pending_used.fetch_add(bytes, Ordering::SeqCst);
            return true;
        }
        if bytes > limit {
            // An indivisible row can exceed the whole pending budget. Admit
            // it only when no other pending window is charged.
            return self
                .pending_used
                .compare_exchange(0, bytes, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok();
        }
        let mut current = self.pending_used.load(Ordering::SeqCst);
        loop {
            let Some(next) = current.checked_add(bytes) else {
                return false;
            };
            if next > limit {
                return false;
            }
            match self.pending_used.compare_exchange_weak(
                current,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }

    fn release(&self, bytes: usize) {
        if bytes > 0 {
            self.pending_used.fetch_sub(bytes, Ordering::SeqCst);
        }
    }

    fn notify_completion(&self) {
        self.flush_completions
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    fn subscribe_flush_completions(&self) -> watch::Receiver<u64> {
        self.flush_completions.subscribe()
    }

    fn active_flushes(&self) -> usize {
        self.active_flushes.load(Ordering::SeqCst)
    }

    fn begin_flush(self: &Arc<Self>) -> ActiveFlushGuard {
        self.active_flushes.fetch_add(1, Ordering::SeqCst);
        ActiveFlushGuard {
            shared: Arc::clone(self),
        }
    }

    fn register_window(self: &Arc<Self>) -> Arc<PendingWindowHandle> {
        let id = self.next_window_id.fetch_add(1, Ordering::SeqCst);
        let handle = Arc::new(PendingWindowHandle::new(id));
        let mut windows = self
            .windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        windows.retain(|_, window| window.strong_count() > 0);
        windows.insert(id, Arc::downgrade(&handle));
        handle
    }

    fn unregister_window(&self, id: u64) {
        let mut windows = self
            .windows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        windows.remove(&id);
    }

    /// Ask enough other pending windows to flush to cover `needed_bytes`.
    /// Returns true when some reclamation was requested or is already in
    /// flight for enough pending bytes, so the caller should wait and retry.
    fn request_reclamation(&self, requester_id: u64, needed_bytes: usize) -> bool {
        if needed_bytes == 0 {
            return false;
        }
        let handles = {
            let mut windows = self
                .windows
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            windows.retain(|_, window| window.strong_count() > 0);
            windows
                .values()
                .filter_map(Weak::upgrade)
                .filter(|handle| handle.id != requester_id)
                .collect::<Vec<_>>()
        };
        let mut candidates = handles
            .into_iter()
            .filter_map(|handle| {
                let bytes = handle.pending_bytes.load(Ordering::SeqCst);
                (bytes > 0).then_some((bytes, handle))
            })
            .collect::<Vec<_>>();
        let reclaimable: usize = candidates.iter().map(|(bytes, _)| *bytes).sum();
        if reclaimable < needed_bytes {
            return false;
        }
        candidates.sort_by_key(|(bytes, _)| std::cmp::Reverse(*bytes));
        let mut covered = 0usize;
        let mut waiting = false;
        for (bytes, handle) in candidates {
            if handle.flush_requested.load(Ordering::SeqCst) {
                covered = covered.saturating_add(bytes);
                waiting = true;
                continue;
            }
            if covered >= needed_bytes {
                break;
            }
            if handle.request_flush() {
                covered = covered.saturating_add(bytes);
                waiting = true;
            }
        }
        waiting
    }
}

fn pending_limit_for(
    pool_limit: usize,
    sort_reserve: usize,
    sort_concurrency: usize,
) -> usize {
    let concurrency = sort_concurrency.max(1);
    let reserved = sort_reserve.saturating_mul(concurrency);
    let available = if reserved >= pool_limit {
        pool_limit / 2
    } else {
        pool_limit - reserved
    };
    ((available as u128 * 3 / 4) as usize).max(1)
}

struct PendingWindowHandle {
    id: u64,
    pending_bytes: AtomicUsize,
    flush_requested: AtomicBool,
    flush_requests: watch::Sender<u64>,
}

impl PendingWindowHandle {
    fn new(id: u64) -> Self {
        let (flush_requests, _) = watch::channel(0u64);
        Self {
            id,
            pending_bytes: AtomicUsize::new(0),
            flush_requested: AtomicBool::new(false),
            flush_requests,
        }
    }

    fn subscribe(&self) -> watch::Receiver<u64> {
        self.flush_requests.subscribe()
    }

    fn set_pending(&self, bytes: usize) {
        self.pending_bytes.store(bytes, Ordering::SeqCst);
        if bytes == 0 {
            self.flush_requested.store(false, Ordering::SeqCst);
        }
    }

    fn clear(&self) {
        self.pending_bytes.store(0, Ordering::SeqCst);
        self.flush_requested.store(false, Ordering::SeqCst);
    }

    fn request_flush(&self) -> bool {
        if self.flush_requested.swap(true, Ordering::SeqCst) {
            return false;
        }
        self.flush_requests
            .send_modify(|generation| *generation = generation.wrapping_add(1));
        true
    }
}

struct ActiveFlushGuard {
    shared: Arc<SharedPoolState>,
}

impl Drop for ActiveFlushGuard {
    fn drop(&mut self) {
        self.shared.active_flushes.fetch_sub(1, Ordering::SeqCst);
        self.shared.notify_completion();
    }
}

static SHARED_POOL_STATES: LazyLock<Mutex<HashMap<usize, Weak<SharedPoolState>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn shared_pool_state(
    pool: &Arc<dyn MemoryPool>,
    pool_limit: Option<usize>,
    sort_reserve: usize,
) -> Arc<SharedPoolState> {
    let key = Arc::as_ptr(pool) as *const () as usize;
    let mut states = SHARED_POOL_STATES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    states.retain(|_, state| state.strong_count() > 0);
    if let Some(state) = states.get(&key).and_then(Weak::upgrade) {
        state.update_budget(sort_reserve);
        return state;
    }
    let state = Arc::new(SharedPoolState::new(pool_limit, sort_reserve));
    states.insert(key, Arc::downgrade(&state));
    state
}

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
    /// Actual finite capacity reported by the memory pool, when known. A
    /// configured `pool_size` does not make an opaque external pool known.
    actual_pool_limit: Option<usize>,
    /// Sorter merge workspace reserved by this session's sort configuration.
    sort_reserve: usize,
    physical_format: PhysicalFormat,
    bucket_count: usize,
    bucket_columns: Vec<String>,
    stable_sort: bool,
    /// Shared memory pool used by both pending bucket windows and sorts.
    memory_pool: Arc<dyn MemoryPool>,
    /// Pool-wide pending budget and flush coordination for all writers using
    /// `memory_pool`.
    shared: Arc<SharedPoolState>,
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

fn actual_pool_memory_limit(io_session: &LakeSoulIOSession) -> Option<usize> {
    match io_session
        .task_ctx()
        .runtime_env()
        .memory_pool
        .memory_limit()
    {
        MemoryLimit::Finite(bytes) => Some(bytes),
        MemoryLimit::Infinite | MemoryLimit::Unknown => None,
    }
}

fn writer_pool_memory_limit(io_session: &LakeSoulIOSession) -> Option<usize> {
    match (
        actual_pool_memory_limit(io_session),
        io_session.io_config().pool_size(),
    ) {
        (Some(pool), Some(configured)) => Some(pool.min(configured)),
        (pool, configured) => pool.or(configured),
    }
}

fn writer_sort_concurrency(pool_limit: Option<usize>, bucket_count: usize) -> usize {
    let bucket_count = bucket_count.max(1);
    match pool_limit {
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
    let actual_pool_limit = actual_pool_memory_limit(io_session);
    let writer_pool_limit = writer_pool_memory_limit(io_session);
    let sort_reserve = io_session
        .config()
        .options()
        .execution
        .sort_spill_reservation_bytes;
    // The shared budget follows the pool's own finite capacity. A writer's
    // configured pool_size can only tighten its own local budget; folding
    // unrelated writer configurations into shared min/max values would let
    // one small configuration collapse the budget for every writer.
    let shared = shared_pool_state(&memory_pool, actual_pool_limit, sort_reserve);
    let shared_pending_limit = shared.pending_limit();
    let local_concurrency = writer_sort_concurrency(writer_pool_limit, bucket_count);
    let local_pending_limit = match writer_pool_limit {
        Some(limit) => pending_limit_for(limit, sort_reserve, local_concurrency),
        None => usize::MAX,
    };
    let total_pending_limit = shared_pending_limit.min(local_pending_limit);
    let pending_budget = (total_pending_limit != usize::MAX)
        .then(|| (total_pending_limit / bucket_count.max(1)).max(1) as u64);
    let byte_limit = match (rolling_bytes > 0, pending_budget) {
        (true, Some(budget)) => Some(rolling_bytes.min(budget)),
        (true, None) => Some(rolling_bytes),
        (false, Some(budget)) => Some(budget),
        (false, None) => None,
    };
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
        actual_pool_limit,
        sort_reserve,
        physical_format,
        bucket_count,
        bucket_columns,
        stable_sort,
        memory_pool,
        shared,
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

enum PendingReserveError {
    Budget,
    Allocation(DataFusionError),
}

struct PendingBatch {
    batch: RecordBatch,
    bytes: usize,
}

struct FlushCharge {
    shared: Arc<SharedPoolState>,
    reservation: MemoryReservation,
    bytes: usize,
}

impl FlushCharge {
    fn release_bytes(&mut self, bytes: usize) {
        let bytes = bytes.min(self.bytes);
        if bytes == 0 {
            return;
        }
        self.reservation.shrink(bytes);
        self.shared.release(bytes);
        self.bytes -= bytes;
    }

    fn free(&mut self) {
        if self.bytes > 0 {
            self.reservation.free();
            self.shared.release(self.bytes);
            self.bytes = 0;
        } else {
            self.reservation.free();
        }
    }
}

impl Drop for FlushCharge {
    fn drop(&mut self) {
        self.free();
    }
}

struct BucketWindow {
    batches: Vec<PendingBatch>,
    rows: usize,
    bytes: u64,
    /// Cumulative uncharged bytes retained by disproportionate slices.
    retained_excess: usize,
    shared: Arc<SharedPoolState>,
    reservation: MemoryReservation,
    handle: Arc<PendingWindowHandle>,
}

impl BucketWindow {
    fn new(
        pool: &Arc<dyn MemoryPool>,
        shared: Arc<SharedPoolState>,
        bucket: usize,
        handle: Arc<PendingWindowHandle>,
    ) -> Self {
        let reservation =
            MemoryConsumer::new(format!("PartitioningWriterPending[{bucket}]"))
                .register(pool);
        Self {
            batches: Vec::new(),
            rows: 0,
            bytes: 0,
            retained_excess: 0,
            shared,
            reservation,
            handle,
        }
    }

    fn id(&self) -> u64 {
        self.handle.id
    }

    fn is_empty(&self) -> bool {
        self.batches.is_empty()
    }

    fn try_reserve(&self, bytes: u64) -> std::result::Result<(), PendingReserveError> {
        let bytes = usize::try_from(bytes).map_err(|_| {
            PendingReserveError::Allocation(DataFusionError::ResourcesExhausted(format!(
                "partitioning writer chunk of {bytes} bytes exceeds addressable memory"
            )))
        })?;
        if !self.shared.try_charge(bytes) {
            return Err(PendingReserveError::Budget);
        }
        match self.reservation.try_grow(bytes) {
            Ok(()) => Ok(()),
            Err(error) => {
                self.shared.release(bytes);
                Err(PendingReserveError::Allocation(error))
            }
        }
    }

    fn push(
        &mut self,
        batch: RecordBatch,
        rows: usize,
        bytes: u64,
        retained_excess: usize,
    ) {
        let bytes = usize::try_from(bytes).expect("reserved bytes fit in usize");
        self.batches.push(PendingBatch { batch, bytes });
        self.rows += rows;
        self.bytes += bytes as u64;
        self.retained_excess += retained_excess;
        self.handle
            .set_pending(usize::try_from(self.bytes).unwrap_or(usize::MAX));
    }

    fn take_for_flush(&mut self) -> Option<(Vec<PendingBatch>, FlushCharge)> {
        if self.batches.is_empty() {
            return None;
        }
        self.handle.clear();
        let batches = std::mem::take(&mut self.batches);
        let bytes = usize::try_from(self.bytes).expect("window bytes fit in usize");
        self.bytes = 0;
        self.rows = 0;
        self.retained_excess = 0;
        let reservation = self.reservation.split(bytes);
        Some((
            batches,
            FlushCharge {
                shared: Arc::clone(&self.shared),
                reservation,
                bytes,
            },
        ))
    }
}

impl Drop for BucketWindow {
    fn drop(&mut self) {
        let bytes = usize::try_from(self.bytes).unwrap_or(0);
        self.reservation.free();
        if bytes > 0 {
            self.shared.release(bytes);
            self.bytes = 0;
            self.shared.notify_completion();
        }
        self.handle.clear();
        self.shared.unregister_window(self.handle.id);
    }
}

/// Maximum cumulative backing-buffer excess one pending window may retain
/// without compacting the incoming batch.
const MAX_PENDING_RETAINED_EXCESS: usize = 32 * 1024;
/// Maximum wait without progress for a pool whose capacity is unknown.
const UNKNOWN_LIMIT_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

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
        let handle = params.shared.register_window();
        Ok(Self {
            bucket,
            window: BucketWindow::new(
                &params.memory_pool,
                Arc::clone(&params.shared),
                bucket,
                handle,
            ),
            outputs: Vec::new(),
            metrics: Vec::new(),
            range_splitter,
            flush_completions: params.shared.subscribe_flush_completions(),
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
        let (window_outputs, window_metrics) = flush_window(
            self.bucket,
            &mut self.window,
            params,
            io_session,
            &mut self.range_splitter,
        )
        .await?;
        self.outputs.extend(window_outputs);
        self.metrics.extend(window_metrics);
        Ok(())
    }

    async fn wait_for_flush(&mut self, params: &BucketWriterParams) -> Result<()> {
        if params.cancel.is_cancelled() {
            bail!("partitioning writer cancelled");
        }
        tokio::select! {
            biased;
            _ = params.cancel.wait() => bail!("partitioning writer cancelled"),
            changed = self.flush_completions.changed() => {
                if changed.is_err() {
                    bail!("partitioning writer flush notifications closed");
                }
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
        }
        Ok(())
    }

    async fn reserve(
        &mut self,
        bytes: u64,
        params: &BucketWriterParams,
        io_session: &Arc<LakeSoulIOSession>,
    ) -> Result<()> {
        let mut unknown_wait_started = None;
        let mut last_reserved = None;
        loop {
            if params.cancel.is_cancelled() {
                bail!("partitioning writer cancelled");
            }
            match self.window.try_reserve(bytes) {
                Ok(()) => return Ok(()),
                Err(PendingReserveError::Budget) => {
                    if !self.window.is_empty() {
                        self.flush(params, io_session).await?;
                        unknown_wait_started = None;
                        continue;
                    }
                    let bytes = usize::try_from(bytes).unwrap_or(usize::MAX);
                    let limit = params.shared.pending_limit();
                    let deficit = params
                        .shared
                        .pending_used()
                        .saturating_add(bytes)
                        .saturating_sub(limit);
                    if deficit > 0 {
                        let _ =
                            params.shared.request_reclamation(self.window.id(), deficit);
                    }
                    self.wait_for_flush(params).await?;
                    unknown_wait_started = None;
                }
                Err(PendingReserveError::Allocation(error)) => {
                    if !self.window.is_empty() {
                        self.flush(params, io_session).await?;
                        unknown_wait_started = None;
                        continue;
                    }
                    let bytes_usize = usize::try_from(bytes).ok();
                    if let (Some(limit), Some(bytes_usize)) =
                        (params.actual_pool_limit, bytes_usize)
                        && bytes_usize > limit
                    {
                        bail!(
                            "partitioning writer chunk of {bytes} bytes exceeds memory pool limit {limit}"
                        );
                    }
                    let reserved_now = params.memory_pool.reserved();
                    if let Some(bytes_usize) = bytes_usize {
                        if let Some(limit) = params.shared.finite_pool_limit() {
                            let required = reserved_now.saturating_add(bytes_usize);
                            if required > limit {
                                let _ = params.shared.request_reclamation(
                                    self.window.id(),
                                    required - limit,
                                );
                            }
                        } else if params.shared.pending_used() >= bytes_usize {
                            let _ = params
                                .shared
                                .request_reclamation(self.window.id(), bytes_usize);
                        }
                    }
                    if params.actual_pool_limit.is_none() {
                        let local_progress = params.shared.active_flushes() > 0
                            || params.shared.pending_used() > 0;
                        if local_progress
                            || last_reserved.is_some_and(|last| reserved_now < last)
                        {
                            unknown_wait_started = None;
                        } else {
                            let started = *unknown_wait_started
                                .get_or_insert_with(std::time::Instant::now);
                            if started.elapsed() >= UNKNOWN_LIMIT_WAIT {
                                return Err(report!(
                                    "partitioning writer could not reserve {bytes} bytes from a memory pool with an unknown limit within {UNKNOWN_LIMIT_WAIT:?}: {error}"
                                ));
                            }
                        }
                    }
                    last_reserved = Some(reserved_now);
                    self.wait_for_flush(params).await?;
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
    let mut flush_requests = state.window.handle.subscribe();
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

async fn wait_for_progress(
    shared: &SharedPoolState,
    cancel: &Cancellation,
) -> Result<()> {
    if cancel.is_cancelled() {
        bail!("partitioning writer cancelled");
    }
    let mut completions = shared.subscribe_flush_completions();
    tokio::select! {
        biased;
        _ = cancel.wait() => bail!("partitioning writer cancelled"),
        changed = completions.changed() => {
            if changed.is_err() {
                bail!("partitioning writer flush notifications closed");
            }
        }
        _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
    }
    Ok(())
}

/// Acquire a sort permit only after pending sibling windows have released
/// enough memory for this sort's merge reserve and next input batch.  The
/// permit is dropped before waiting for reclamation so sibling flushes can
/// make progress.
async fn acquire_sort_slot(
    params: &BucketWriterParams,
    max_batch: usize,
    window_id: u64,
) -> Result<Option<OwnedSemaphorePermit>> {
    let Some(gate) = params.shared.sort_gate() else {
        return Ok(None);
    };
    let finite_limit = params.shared.finite_pool_limit();
    loop {
        if params.cancel.is_cancelled() {
            bail!("partitioning writer cancelled");
        }
        if let Some(limit) = finite_limit {
            let required = params
                .memory_pool
                .reserved()
                .saturating_add(params.sort_reserve)
                .saturating_add(max_batch);
            if required > limit {
                let deficit = required - limit;
                if params.shared.request_reclamation(window_id, deficit) {
                    wait_for_progress(&params.shared, &params.cancel).await?;
                    continue;
                }
            }
        }
        let permit = Arc::clone(&gate)
            .acquire_owned()
            .await
            .map_err(|error| report!("acquire bucket sort slot: {error}"))?;
        if let Some(limit) = finite_limit {
            let required = params
                .memory_pool
                .reserved()
                .saturating_add(params.sort_reserve)
                .saturating_add(max_batch);
            if required > limit {
                let deficit = required - limit;
                if params.shared.request_reclamation(window_id, deficit) {
                    drop(permit);
                    wait_for_progress(&params.shared, &params.cancel).await?;
                    continue;
                }
            }
        }
        return Ok(Some(permit));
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
    if params.cancel.is_cancelled() {
        bail!("partitioning writer cancelled");
    }
    let window_id = window.id();
    let Some((batches, mut charge)) = window.take_for_flush() else {
        return Ok((Vec::new(), Vec::new()));
    };
    let _active_flush = params.shared.begin_flush();
    let mut writers: HashMap<String, SendableWriter> = HashMap::new();
    let mut metrics = Vec::new();
    let result: Result<()> = async {
        if params.sort_columns.is_empty() {
            for PendingBatch { batch, bytes } in batches {
                if params.cancel.is_cancelled() {
                    bail!("partitioning writer cancelled");
                }
                if batch.num_rows() == 0 {
                    charge.release_bytes(bytes);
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
                charge.release_bytes(bytes);
            }
            return Ok(());
        }
        let max_batch = batches.iter().map(|batch| batch.bytes).max().unwrap_or(0);
        let sort_slot = acquire_sort_slot(params, max_batch, window_id).await?;
        if params.cancel.is_cancelled() {
            bail!("partitioning writer cancelled");
        }
        let sort_ctx = io_session.task_ctx();
        let (sort_exec, mut stream) = execute_sort(params, batches, charge, &sort_ctx)?;
        while let Some(batch) = stream.next().await {
            if params.cancel.is_cancelled() {
                bail!("partitioning writer cancelled");
            }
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
        drop(sort_slot);
        if let Some(ms) = sort_exec.metrics() {
            metrics.extend(ms.iter().cloned());
        }
        Ok(())
    }
    .await;
    if let Err(error) = result {
        for (_, writer) in writers {
            let _ = writer.abort_and_close().await;
        }
        return Err(error);
    }
    if params.cancel.is_cancelled() {
        for (_, writer) in writers {
            let _ = writer.abort_and_close().await;
        }
        bail!("partitioning writer cancelled");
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
struct BucketBatchesExec {
    schema: SchemaRef,
    batches: Mutex<Option<(Vec<PendingBatch>, FlushCharge)>>,
    properties: Arc<PlanProperties>,
}

impl std::fmt::Debug for BucketBatchesExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BucketBatchesExec")
    }
}

impl BucketBatchesExec {
    fn new(schema: SchemaRef, batches: Vec<PendingBatch>, charge: FlushCharge) -> Self {
        Self {
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema.clone()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            schema,
            batches: Mutex::new(Some((batches, charge))),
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
        let state = self
            .batches
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        let Some((batches, charge)) = state else {
            let stream = futures::stream::empty::<
                std::result::Result<RecordBatch, DataFusionError>,
            >();
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                stream,
            )));
        };
        let stream = futures::stream::unfold(
            (batches.into_iter(), charge),
            |(mut batches, mut charge)| async move {
                let PendingBatch { batch, bytes } = batches.next()?;
                // The sorter immediately reserves memory for this batch and
                // its sorted copy; hand the pending charge over as it does.
                charge.release_bytes(bytes);
                Some((Ok::<RecordBatch, DataFusionError>(batch), (batches, charge)))
            },
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream,
        )))
    }
}

fn execute_sort(
    params: &BucketWriterParams,
    batches: Vec<PendingBatch>,
    charge: FlushCharge,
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
    let input = Arc::new(BucketBatchesExec::new(
        params.sort_schema.clone(),
        batches,
        charge,
    ));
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
