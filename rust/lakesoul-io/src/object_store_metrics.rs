// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Metrics and tracing instrumentation for object stores.
//!
//! Remote I/O enters LakeSoul through the stores registered in
//! [`crate::object_store`]; wrapping the innermost store there keeps accounting
//! in one place regardless of which DataFusion operator issued the request.
//!
//! Only low-cardinality labels are recorded on metrics: the operation, the
//! store kind and the outcome. Object paths are intentionally never metric
//! labels. Spans do carry the path — one span covers one request, is sampled
//! away when it is not interesting, and is what makes an I/O trace actionable.
//! A request span is only opened while a span is current: a request is never
//! a root operation, so an untraced one stays out of the trace backend
//! entirely (see `request_span`).
//!
//! The scan operations (`head`, `get`, `get_ranges`) open `debug` spans, since
//! one scan emits one per input file and per read range; the operations that
//! fire once per statement stay at `info`. Both levels carry the same fields;
//! see `request_span` for which operation is which and how to enable the debug
//! ones.

use std::fmt::{Debug, Formatter};
use std::ops::Range;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Once, OnceLock};
use std::task::{Context, Poll};
use std::time::Instant;

use crate::cache::stats::{SCHEMA_INFERENCE_TIMING, SchemaInferenceTiming};
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt};
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    RenameOptions, Result, UploadPart, path::Path,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tracing::{Instrument, Level, Span};

const REQUESTS_TOTAL: &str = "lakesoul_object_store_requests_total";
const REQUEST_DURATION_SECONDS: &str = "lakesoul_object_store_request_duration_seconds";
const BYTES_TOTAL: &str = "lakesoul_object_store_bytes_total";

static DESCRIBE_METRICS: Once = Once::new();

fn describe_metrics() {
    DESCRIBE_METRICS.call_once(|| {
        metrics::describe_counter!(
            REQUESTS_TOTAL,
            "Object store requests grouped by store, operation and outcome"
        );
        metrics::describe_histogram!(
            REQUEST_DURATION_SECONDS,
            metrics::Unit::Seconds,
            "Object store request latency grouped by store, operation and outcome"
        );
        metrics::describe_counter!(
            BYTES_TOTAL,
            "Bytes transferred to or from object stores grouped by store and operation"
        );
    });
}

/// Records one completed request as a counter increment.
fn count_request(store: &'static str, operation: &'static str, outcome: &'static str) {
    metrics::counter!(
        REQUESTS_TOTAL,
        "store" => store,
        "operation" => operation,
        "outcome" => outcome,
    )
    .increment(1);
}

/// Records the latency of one completed request.
fn record_latency(
    store: &'static str,
    operation: &'static str,
    outcome: &'static str,
    started: Instant,
) {
    metrics::histogram!(
        REQUEST_DURATION_SECONDS,
        "store" => store,
        "operation" => operation,
        "outcome" => outcome,
    )
    .record(started.elapsed().as_secs_f64());
}

/// Outcome label of a finished request.
fn request_outcome<T>(result: &Result<T>) -> &'static str {
    if result.is_ok() { "success" } else { "error" }
}

/// Records a request that returned `result`: counter plus latency.
fn record_request<T>(
    store: &'static str,
    operation: &'static str,
    started: Instant,
    result: &Result<T>,
) {
    let outcome = request_outcome(result);
    count_request(store, operation, outcome);
    record_latency(store, operation, outcome, started);
}

/// Records the bytes an operation transferred.
fn record_bytes(store: &'static str, operation: &'static str, bytes: u64) {
    metrics::counter!(
        BYTES_TOTAL,
        "store" => store,
        "operation" => operation,
    )
    .increment(bytes);
}

// ---------------------------------------------------------------------------
// Vector IO accounting
// ---------------------------------------------------------------------------
//
// Process-wide counters for the object-store requests the vector index issues.
// The vector IO probes need them to report read/write amplification directly
// (requests and bytes per query / per write) instead of inferring it from the
// Prometheus metrics they are not connected to. Accounting is opt-in through
// `LAKESOUL_VECTOR_IO_ACCOUNT`; when the variable is unset the increments are
// skipped entirely and only one `OnceLock` read is performed per request, so
// the fast path keeps its behaviour. The counters never influence request
// options, payloads or results: they only observe requests, which is why they
// are allowed in production builds at all.

static VECTOR_IO_ACCOUNT: OnceLock<bool> = OnceLock::new();

static VIO_GETS: AtomicU64 = AtomicU64::new(0);
static VIO_HEADS: AtomicU64 = AtomicU64::new(0);
static VIO_RANGES: AtomicU64 = AtomicU64::new(0);
static VIO_LISTS: AtomicU64 = AtomicU64::new(0);
static VIO_PUTS: AtomicU64 = AtomicU64::new(0);
static VIO_DELETES: AtomicU64 = AtomicU64::new(0);
static VIO_SEGMENT_GETS: AtomicU64 = AtomicU64::new(0);
static VIO_OTHER_GETS: AtomicU64 = AtomicU64::new(0);
static VIO_DATA_GETS: AtomicU64 = AtomicU64::new(0);
static VIO_DATA_BYTES: AtomicU64 = AtomicU64::new(0);
static VIO_SEGMENT_BYTES: AtomicU64 = AtomicU64::new(0);
static VIO_OTHER_BYTES: AtomicU64 = AtomicU64::new(0);
static VIO_GET_BYTES: AtomicU64 = AtomicU64::new(0);
static VIO_PUT_BYTES: AtomicU64 = AtomicU64::new(0);

/// Snapshot of the accounted object-store requests.
///
/// Counts are process-wide and cumulative; a probe takes one snapshot before
/// and one after a call and uses [`VectorIoSnapshot::delta`] to attribute the
/// requests to that call. Bytes are those the wrapper observed: returned
/// payload bytes for `get`/`get_ranges` and payload bytes for `put`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VectorIoSnapshot {
    /// `get` requests (excluding `head` and multi-range reads).
    pub gets: u64,
    /// `head` requests, which transfer no payload.
    pub heads: u64,
    /// Multi-range `get_ranges` requests.
    pub ranges: u64,
    /// `list` calls.
    pub lists: u64,
    /// `put` requests (including multipart parts).
    pub puts: u64,
    /// Individual object deletions.
    pub deletes: u64,
    /// `get`/`get_ranges` requests that address a cluster segment object
    /// (`*.seg`), i.e. the immutable per-cluster index payload.
    pub segment_gets: u64,
    /// `get`/`get_ranges` requests that address any other object.
    pub other_gets: u64,
    /// `get`/`get_ranges` requests that address table data objects (`*.vortex`).
    pub data_gets: u64,
    /// Bytes returned from table data objects (`*.vortex`).
    pub data_bytes: u64,
    /// Bytes returned by `get` and `get_ranges` from cluster segment objects.
    pub segment_bytes: u64,
    /// Bytes returned by `get` and `get_ranges` from any other object.
    pub other_bytes: u64,
    /// Bytes returned by `get` and `get_ranges` payloads.
    pub get_bytes: u64,
    /// Bytes uploaded by `put` and its multipart parts.
    pub put_bytes: u64,
}

impl VectorIoSnapshot {
    /// Element-wise difference between two snapshots.
    pub fn delta(after: Self, before: Self) -> Self {
        Self {
            gets: after.gets.saturating_sub(before.gets),
            heads: after.heads.saturating_sub(before.heads),
            ranges: after.ranges.saturating_sub(before.ranges),
            lists: after.lists.saturating_sub(before.lists),
            segment_gets: after.segment_gets.saturating_sub(before.segment_gets),
            other_gets: after.other_gets.saturating_sub(before.other_gets),
            data_gets: after.data_gets.saturating_sub(before.data_gets),
            data_bytes: after.data_bytes.saturating_sub(before.data_bytes),
            segment_bytes: after.segment_bytes.saturating_sub(before.segment_bytes),
            other_bytes: after.other_bytes.saturating_sub(before.other_bytes),
            puts: after.puts.saturating_sub(before.puts),
            deletes: after.deletes.saturating_sub(before.deletes),
            get_bytes: after.get_bytes.saturating_sub(before.get_bytes),
            put_bytes: after.put_bytes.saturating_sub(before.put_bytes),
        }
    }

    /// Requests that transfer or address data (`get` + `head` + `ranges`).
    pub fn read_requests(&self) -> u64 {
        self.gets + self.heads + self.ranges
    }

    /// All accounted requests.
    pub fn total_requests(&self) -> u64 {
        self.read_requests() + self.lists + self.puts + self.deletes
    }

    /// One-line representation used by the probe output.
    pub fn to_json(&self) -> String {
        format!(
            concat!(
                "{{\"gets\":{},\"heads\":{},\"ranges\":{},\"lists\":{},",
                "\"puts\":{},\"deletes\":{},\"get_bytes\":{},\"put_bytes\":{},",
                "\"segment_gets\":{},\"other_gets\":{},\"data_gets\":{},",
                "\"segment_bytes\":{},\"other_bytes\":{},\"data_bytes\":{}}}"
            ),
            self.gets,
            self.heads,
            self.ranges,
            self.lists,
            self.puts,
            self.deletes,
            self.get_bytes,
            self.put_bytes,
            self.segment_gets,
            self.other_gets,
            self.data_gets,
            self.segment_bytes,
            self.other_bytes,
            self.data_bytes,
        )
    }
}

/// Returns whether request accounting is enabled in this process.
pub fn vector_io_accounting_enabled() -> bool {
    *VECTOR_IO_ACCOUNT
        .get_or_init(|| std::env::var_os("LAKESOUL_VECTOR_IO_ACCOUNT").is_some())
}

/// Returns the current cumulative object-store request accounting.
pub fn vector_io_snapshot() -> VectorIoSnapshot {
    VectorIoSnapshot {
        gets: VIO_GETS.load(Ordering::Relaxed),
        heads: VIO_HEADS.load(Ordering::Relaxed),
        ranges: VIO_RANGES.load(Ordering::Relaxed),
        lists: VIO_LISTS.load(Ordering::Relaxed),
        puts: VIO_PUTS.load(Ordering::Relaxed),
        deletes: VIO_DELETES.load(Ordering::Relaxed),
        segment_gets: VIO_SEGMENT_GETS.load(Ordering::Relaxed),
        other_gets: VIO_OTHER_GETS.load(Ordering::Relaxed),
        data_gets: VIO_DATA_GETS.load(Ordering::Relaxed),
        data_bytes: VIO_DATA_BYTES.load(Ordering::Relaxed),
        segment_bytes: VIO_SEGMENT_BYTES.load(Ordering::Relaxed),
        other_bytes: VIO_OTHER_BYTES.load(Ordering::Relaxed),
        get_bytes: VIO_GET_BYTES.load(Ordering::Relaxed),
        put_bytes: VIO_PUT_BYTES.load(Ordering::Relaxed),
    }
}

/// Clears the accounting counters; used by probes between measurement rounds.
pub fn vector_io_reset() {
    VIO_GETS.store(0, Ordering::Relaxed);
    VIO_HEADS.store(0, Ordering::Relaxed);
    VIO_RANGES.store(0, Ordering::Relaxed);
    VIO_LISTS.store(0, Ordering::Relaxed);
    VIO_PUTS.store(0, Ordering::Relaxed);
    VIO_DELETES.store(0, Ordering::Relaxed);
    VIO_SEGMENT_GETS.store(0, Ordering::Relaxed);
    VIO_OTHER_GETS.store(0, Ordering::Relaxed);
    VIO_DATA_GETS.store(0, Ordering::Relaxed);
    VIO_DATA_BYTES.store(0, Ordering::Relaxed);
    VIO_SEGMENT_BYTES.store(0, Ordering::Relaxed);
    VIO_OTHER_BYTES.store(0, Ordering::Relaxed);
    VIO_GET_BYTES.store(0, Ordering::Relaxed);
    VIO_PUT_BYTES.store(0, Ordering::Relaxed);
}

/// Object class of an accounted read, by immutable object suffix.
///
/// `Seg` is the per-cluster index payload (`*.seg`), `Data` is a table data
/// file (`*.vortex`) and `Other` is metadata/anything else. The classes exist
/// because an upsert reads both kinds: index centroids from segments and the
/// committed data it is indexing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadClass {
    Seg,
    Data,
    Other,
}

fn read_class(path: &Path) -> ReadClass {
    let path = path.as_ref();
    if path.ends_with(".seg") {
        ReadClass::Seg
    } else if path.ends_with(".vortex") {
        ReadClass::Data
    } else {
        ReadClass::Other
    }
}

fn account_read_path(path: &Path) {
    match read_class(path) {
        ReadClass::Seg => {
            VIO_SEGMENT_GETS.fetch_add(1, Ordering::Relaxed);
        }
        ReadClass::Data => {
            VIO_DATA_GETS.fetch_add(1, Ordering::Relaxed);
        }
        ReadClass::Other => {
            VIO_OTHER_GETS.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn account_get(path: &Path) {
    if vector_io_accounting_enabled() {
        VIO_GETS.fetch_add(1, Ordering::Relaxed);
        account_read_path(path);
    }
}

/// Env gate for recording the object paths a measured window read.
///
/// Off by default: the ring buffer below is process-global mutable state and
/// only probes may ask for it. Enabled with `LAKESOUL_VECTOR_IO_PATHS`.
static VECTOR_IO_PATHS: OnceLock<bool> = OnceLock::new();
/// Bounded record of recently read paths, drained by [`vector_io_take_paths`].
static READ_PATHS: Mutex<Vec<(String, u64)>> = Mutex::new(Vec::new());
/// Only record paths while a probe has an open window, so background reads
/// (cache warmers, async flushes) cannot be attributed to a measured call.
static READ_WINDOW_OPEN: AtomicBool = AtomicBool::new(false);
/// Hard cap so a long measurement cannot grow the record without bound.
const READ_PATHS_CAP: usize = 1024;

/// Returns whether read-path recording is enabled in this process.
pub fn vector_io_paths_enabled() -> bool {
    *VECTOR_IO_PATHS
        .get_or_init(|| std::env::var_os("LAKESOUL_VECTOR_IO_PATHS").is_some())
}

/// Records one read path if recording is enabled and the buffer is not full.
fn record_read_path(path: &Path, bytes: u64) {
    if !vector_io_paths_enabled() || !READ_WINDOW_OPEN.load(Ordering::Relaxed) {
        return;
    }
    if let Ok(mut paths) = READ_PATHS.lock() {
        if paths.len() < READ_PATHS_CAP {
            paths.push((path.as_ref().to_string(), bytes));
        }
    }
}

/// Opens a read-path recording window, clearing anything recorded before it.
pub fn vector_io_paths_begin() {
    if !vector_io_paths_enabled() {
        return;
    }
    if let Ok(mut paths) = READ_PATHS.lock() {
        paths.clear();
    }
    READ_WINDOW_OPEN.store(true, Ordering::Relaxed);
}

/// Closes the window and returns the paths recorded inside it.
pub fn vector_io_paths_end() -> Vec<(String, u64)> {
    READ_WINDOW_OPEN.store(false, Ordering::Relaxed);
    vector_io_take_paths()
}

/// Drains the recorded read paths, returning `(path, bytes)` pairs.
pub fn vector_io_take_paths() -> Vec<(String, u64)> {
    READ_PATHS
        .lock()
        .map(|mut paths| std::mem::take(&mut *paths))
        .unwrap_or_default()
}

fn account_head() {
    if vector_io_accounting_enabled() {
        VIO_HEADS.fetch_add(1, Ordering::Relaxed);
    }
}

fn account_ranges(path: &Path) {
    if vector_io_accounting_enabled() {
        VIO_RANGES.fetch_add(1, Ordering::Relaxed);
        account_read_path(path);
    }
}

fn account_list() {
    if vector_io_accounting_enabled() {
        VIO_LISTS.fetch_add(1, Ordering::Relaxed);
    }
}

fn account_put(bytes: u64) {
    if vector_io_accounting_enabled() {
        VIO_PUTS.fetch_add(1, Ordering::Relaxed);
        VIO_PUT_BYTES.fetch_add(bytes, Ordering::Relaxed);
    }
}

fn account_delete() {
    if vector_io_accounting_enabled() {
        VIO_DELETES.fetch_add(1, Ordering::Relaxed);
    }
}

fn account_get_bytes(path: &Path, bytes: u64) {
    if vector_io_accounting_enabled() {
        VIO_GET_BYTES.fetch_add(bytes, Ordering::Relaxed);
        match read_class(path) {
            ReadClass::Seg => {
                VIO_SEGMENT_BYTES.fetch_add(bytes, Ordering::Relaxed);
            }
            ReadClass::Data => {
                VIO_DATA_BYTES.fetch_add(bytes, Ordering::Relaxed);
            }
            ReadClass::Other => {
                VIO_OTHER_BYTES.fetch_add(bytes, Ordering::Relaxed);
            }
        }
    }
}

fn account_get_bytes_kind(class: ReadClass, bytes: u64) {
    if vector_io_accounting_enabled() {
        VIO_GET_BYTES.fetch_add(bytes, Ordering::Relaxed);
        match class {
            ReadClass::Seg => {
                VIO_SEGMENT_BYTES.fetch_add(bytes, Ordering::Relaxed);
            }
            ReadClass::Data => {
                VIO_DATA_BYTES.fetch_add(bytes, Ordering::Relaxed);
            }
            ReadClass::Other => {
                VIO_OTHER_BYTES.fetch_add(bytes, Ordering::Relaxed);
            }
        }
    }
}

/// Opens the span covering one object store request at `level`.
///
/// The name is the metric operation (`object_store_get`, ...), so Tempo's span
/// metrics split requests the same way `lakesoul_object_store_requests_total`
/// does; the trailing arguments are span fields, on top of the `bytes`,
/// `outcome` and `error` fields every request span carries. A span covers the
/// request itself: the body of a streamed `get` payload is consumed after the
/// span has ended.
///
/// The level separates the operations by how many spans one statement emits.
/// A scan emits one request per input file and per read range — a 1024-file
/// parquet scan emitted 6144 of them — so `get`, `get_ranges` and `head` open
/// `debug` spans: the default `info` filter drops them, and
/// `RUST_LOG=…,lakesoul_io::object_store_metrics=debug` asks for them, which
/// also keeps a wide scan from filling, or outgrowing, the trace. The rest
/// (`put`, `put_multipart`, `put_part`, `complete`, `abort`, `list`, `delete`,
/// `copy`, `rename`) fire once per statement or per commit, so they stay at
/// `info`: the default trace is where a failing upload should show up. The
/// request metrics cover every operation at every level.
///
/// The level is an argument rather than a choice of macro so that the gate and
/// the shared fields below stay in one body; the callsite's interest is still
/// resolved and cached by the subscriber.
///
/// A request is never a root operation, so a request without a current span
/// gets no span at all: it would be exported as a one-span trace of its own,
/// with nothing in it to say which operation issued the request. That case is
/// not hypothetical — vortex' IO runtime polls its reads on tasks spawned with
/// a `trace`-level span (`vortex_io::spawn_io`), so at the default `info` level
/// the reads below it have no current span; `RUST_LOG=…,vortex_io::spawn_io=trace`
/// reactivates them as traced spans. Metrics are unaffected either way.
fn trace_spans_disabled() -> bool {
    static DISABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *DISABLED
        .get_or_init(|| std::env::var_os("LAKESOUL_IO_DISABLE_TRACE_SPANS").is_some())
}

macro_rules! request_span {
    ($level:expr, $name:literal, $($field:tt)*) => {{
        if trace_spans_disabled() || tracing::Span::current().is_none() {
            tracing::Span::none()
        } else {
            tracing::span!(
                $level,
                $name,
                bytes = tracing::field::Empty,
                outcome = tracing::field::Empty,
                error = tracing::field::Empty,
                $($field)*
            )
        }
    }};
}

/// Records a finished request on its span: the outcome, and the error when the
/// request failed.
fn record_span_request<T>(span: &Span, result: &Result<T>) {
    span.record("outcome", request_outcome(result));
    if let Err(error) = result {
        span.record("error", tracing::field::display(error));
    }
}

/// Records the bytes a request returned on its span.
fn record_span_bytes(span: &Span, bytes: u64) {
    span.record("bytes", bytes);
}

/// Records transferred bytes on the byte counter and on the span.
///
/// Requests whose payload is counted as it is consumed (a streamed `get`) must
/// use [`record_span_bytes`] instead, or their bytes are counted twice.
fn record_counted_span_bytes(
    span: &Span,
    store: &'static str,
    operation: &'static str,
    bytes: u64,
) {
    record_bytes(store, operation, bytes);
    record_span_bytes(span, bytes);
}

/// Wraps an [`ObjectStore`] to record request, latency and byte metrics.
///
/// The wrapper records operations when they are issued; `get` payload bytes
/// are counted as the returned stream is consumed, and the uploader returned
/// by `put_multipart_opts` is wrapped so the part uploads, completion and
/// aborts that follow are accounted too.
pub struct MonitoredObjectStore {
    inner: Arc<dyn ObjectStore>,
    kind: &'static str,
}

impl MonitoredObjectStore {
    /// Wraps `inner`, labelling metrics with `kind` (`s3`, `hdfs`, `local`).
    pub fn new(inner: Arc<dyn ObjectStore>, kind: &'static str) -> Self {
        describe_metrics();
        Self { inner, kind }
    }
}

impl Debug for MonitoredObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MonitoredObjectStore")
            .field("kind", &self.kind)
            .field("inner", &self.inner)
            .finish()
    }
}

impl std::fmt::Display for MonitoredObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "MonitoredObjectStore({}, {})", self.kind, self.inner)
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for MonitoredObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        let started = Instant::now();
        let bytes = payload.content_length() as u64;
        let span = request_span!(Level::INFO, "object_store_put", store = self.kind, path = %location);
        let result = self
            .inner
            .put_opts(location, payload, options)
            .instrument(span.clone())
            .await;
        record_request(self.kind, "put", started, &result);
        record_span_request(&span, &result);
        if result.is_ok() {
            record_counted_span_bytes(&span, self.kind, "put", bytes);
            account_put(bytes);
        }
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let started = Instant::now();
        let span = request_span!(Level::INFO, "object_store_put_multipart", store = self.kind, path = %location);
        let result = self
            .inner
            .put_multipart_opts(location, options)
            .instrument(span.clone())
            .await;
        record_request(self.kind, "put_multipart", started, &result);
        record_span_request(&span, &result);
        // The parts, the completion and the abort all happen after this call
        // returns, so hand back an instrumented uploader.
        result.map(|upload| {
            Box::new(InstrumentedMultipartUpload {
                inner: upload,
                store: self.kind,
                path: location.clone(),
            }) as Box<dyn MultipartUpload>
        })
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        // `head` and ranged reads are expressed through `GetOptions`, so keep
        // them visible as their own operations instead of lumping them into
        // `get`.
        let head = options.head;
        let operation = if head { "head" } else { "get" };
        let started = Instant::now();
        let span = if head {
            request_span!(Level::DEBUG, "object_store_head", store = self.kind, path = %location)
        } else {
            request_span!(Level::DEBUG, "object_store_get", store = self.kind, path = %location)
        };
        let result = self
            .inner
            .get_opts(location, options)
            .instrument(span.clone())
            .await;
        record_request(self.kind, operation, started, &result);
        record_span_request(&span, &result);
        result.map(|mut result| {
            if head {
                account_head();
            } else {
                account_get(location);
                record_read_path(location, result.range.end - result.range.start);
            }
            let file_payload = matches!(&result.payload, GetResultPayload::File(..));
            if !head {
                // `range` is the object range the request returned, which is
                // the size of the read even when the payload is streamed past
                // the end of the span. Note `head` also returns a whole-object
                // `File` payload while transferring nothing.
                let bytes = result.range.end - result.range.start;
                if file_payload {
                    // A `File` payload hands the caller a file handle, so it
                    // cannot be swapped for a counting stream without giving
                    // that handle and the store's own read path away: account
                    // the range up front.
                    record_counted_span_bytes(&span, self.kind, "get", bytes);
                    account_get_bytes(location, bytes);
                } else {
                    // The wrapper counts the bytes that actually arrive as the
                    // caller consumes them, so the span only reports what the
                    // request returned.
                    record_span_bytes(&span, bytes);
                }
            }
            if !file_payload {
                result.payload =
                    instrument_payload(result.payload, self.kind, read_class(location));
            }
            result
        })
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>> {
        // Parquet issues multi-range reads. Leaving this to the trait default
        // would re-coalesce the ranges and re-enter `get_opts` once per group,
        // losing the inner store's optimized path -- one file handle for local
        // and HDFS, one request for S3 -- and transferring the bytes between
        // coalesced ranges.
        let started = Instant::now();
        let span = request_span!(Level::DEBUG, "object_store_get_ranges", store = self.kind, path = %location);
        let result = self
            .inner
            .get_ranges(location, ranges)
            .instrument(span.clone())
            .await;
        record_request(self.kind, "get_ranges", started, &result);
        record_span_request(&span, &result);
        if let Ok(chunks) = &result {
            account_ranges(location);
            account_read_path(location);
            let bytes: u64 = chunks.iter().map(|chunk| chunk.len() as u64).sum();
            record_read_path(location, bytes);
            record_counted_span_bytes(&span, self.kind, "get_ranges", bytes);
            account_get_bytes(location, bytes);
        }
        result
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let store = self.kind;
        // The objects are named by the stream's items, not by the stream, so
        // the span carries no path; the close of the span times the deletion.
        let span = request_span!(Level::INFO, "object_store_delete", store = store);
        self.inner
            .delete_stream(locations)
            .map(move |item| {
                count_request(store, "delete", request_outcome(&item));
                if item.is_ok() {
                    account_delete();
                }
                record_span_request(&span, &item);
                item
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let span = request_span!(Level::INFO, "object_store_list",
            store = self.kind,
            path = ?prefix,
            objects = tracing::field::Empty,
        );
        account_list();
        Box::pin(InstrumentedListStream {
            inner: self.inner.list(prefix),
            store: self.kind,
            started: Instant::now(),
            span,
            objects: 0,
            finished: false,
        })
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        // Same reason as `get_ranges`: the trait default would call `list` and
        // filter here, dropping the offset pushdown S3 and GCS implement.
        let span = request_span!(Level::INFO, "object_store_list",
            store = self.kind,
            path = ?prefix,
            offset = %offset,
            objects = tracing::field::Empty,
        );
        account_list();
        Box::pin(InstrumentedListStream {
            inner: self.inner.list_with_offset(prefix, offset),
            store: self.kind,
            started: Instant::now(),
            span,
            objects: 0,
            finished: false,
        })
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let started = Instant::now();
        let span = request_span!(Level::INFO, "object_store_list",
            store = self.kind,
            path = ?prefix,
            objects = tracing::field::Empty,
        );
        let result = self
            .inner
            .list_with_delimiter(prefix)
            .instrument(span.clone())
            .await;
        record_request(self.kind, "list", started, &result);
        record_span_request(&span, &result);
        if result.is_ok() {
            account_list();
        }
        if let Ok(result) = &result {
            span.record("objects", result.objects.len());
        }
        result
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> Result<()> {
        let started = Instant::now();
        let span = request_span!(Level::INFO, "object_store_copy",
            store = self.kind,
            path = %from,
            to = %to,
        );
        let result = self
            .inner
            .copy_opts(from, to, options)
            .instrument(span.clone())
            .await;
        record_request(self.kind, "copy", started, &result);
        record_span_request(&span, &result);
        result
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> Result<()> {
        let started = Instant::now();
        let span = request_span!(Level::INFO, "object_store_rename",
            store = self.kind,
            path = %from,
            to = %to,
        );
        let result = self
            .inner
            .rename_opts(from, to, options)
            .instrument(span.clone())
            .await;
        record_request(self.kind, "rename", started, &result);
        record_span_request(&span, &result);
        result
    }
}

/// Schema-only wrapper: carry counters across Vortex's task/runtime boundaries
/// without changing the registered store, request options or cache behavior.
///
/// One instance wraps one input file (see `file_format`), so `read_seen` makes
/// `files_with_reads` count files rather than reads. Streamed payloads are
/// counted when the stream ends, so a stream that is dropped before it ends
/// contributes no `store_read_ns`.
#[derive(Debug)]
pub(crate) struct SchemaInferenceStore {
    inner: Arc<dyn ObjectStore>,
    timing: Arc<SchemaInferenceTiming>,
    read_seen: AtomicBool,
}

impl SchemaInferenceStore {
    pub(crate) fn new(
        inner: Arc<dyn ObjectStore>,
        timing: Arc<SchemaInferenceTiming>,
    ) -> Self {
        Self {
            inner,
            timing,
            read_seen: AtomicBool::new(false),
        }
    }

    fn mark_read(&self) {
        if !self.read_seen.swap(true, Ordering::Relaxed) {
            self.timing.files_with_reads.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl std::fmt::Display for SchemaInferenceStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "SchemaInferenceStore({})", self.inner)
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for SchemaInferenceStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let head = options.head;
        if !head {
            self.mark_read();
        }
        let started = Instant::now();
        let mut result = SCHEMA_INFERENCE_TIMING
            .scope(self.timing.clone(), self.inner.get_opts(location, options))
            .await?;
        result.payload = match result.payload {
            GetResultPayload::Stream(mut stream) if !head => {
                let timing = self.timing.clone();
                let mut finished = false;
                GetResultPayload::Stream(
                    futures::stream::poll_fn(move |cx| {
                        let next = SCHEMA_INFERENCE_TIMING
                            .sync_scope(timing.clone(), || stream.as_mut().poll_next(cx));
                        if matches!(next, Poll::Ready(None)) && !finished {
                            timing.store_read_ns.fetch_add(
                                started.elapsed().as_nanos() as u64,
                                Ordering::Relaxed,
                            );
                            finished = true;
                        }
                        next
                    })
                    .boxed(),
                )
            }
            payload => {
                if !head {
                    self.timing.store_read_ns.fetch_add(
                        started.elapsed().as_nanos() as u64,
                        Ordering::Relaxed,
                    );
                }
                payload
            }
        };
        Ok(result)
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>> {
        self.mark_read();
        let started = Instant::now();
        let result = SCHEMA_INFERENCE_TIMING
            .scope(self.timing.clone(), self.inner.get_ranges(location, ranges))
            .await;
        self.timing
            .store_read_ns
            .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        result
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// Counts bytes of a `get` payload as its stream is consumed.
fn instrument_payload(
    payload: GetResultPayload,
    store: &'static str,
    class: ReadClass,
) -> GetResultPayload {
    match payload {
        GetResultPayload::Stream(stream) => {
            let stream = stream
                .map(move |chunk| {
                    if let Ok(bytes) = &chunk {
                        record_bytes(store, "get", bytes.len() as u64);
                        account_get_bytes_kind(class, bytes.len() as u64);
                    }
                    chunk
                })
                .boxed();
            GetResultPayload::Stream(stream)
        }
        other => other,
    }
}

/// Wraps the uploader returned by `put_multipart_opts`.
///
/// Initializing a multipart upload transfers nothing: the bytes move on
/// `put_part`, and `complete`/`abort` decide whether the object appears. The
/// wrapper accounts all three, so a Parquet write through
/// `object_store::buffered::BufWriter` (DataFusion's Parquet sink, which streams
/// via `WriteMultipart`) records its payload and its failures.
struct InstrumentedMultipartUpload {
    inner: Box<dyn MultipartUpload>,
    store: &'static str,
    path: Path,
}

impl Debug for InstrumentedMultipartUpload {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InstrumentedMultipartUpload")
            .field("store", &self.store)
            .field("path", &self.path)
            .field("inner", &self.inner)
            .finish()
    }
}

#[async_trait]
impl MultipartUpload for InstrumentedMultipartUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let store = self.store;
        let bytes = data.content_length() as u64;
        let span = request_span!(Level::INFO, "object_store_put_part", store = store, path = %self.path);
        // The underlying part must be submitted now: implementations expect
        // several `put_part` futures to be obtained before any is awaited.
        let part = self.inner.put_part(data);
        Box::pin(async move {
            let started = Instant::now();
            let result = part.await;
            record_request(store, "put_part", started, &result);
            record_span_request(&span, &result);
            if result.is_ok() {
                record_counted_span_bytes(&span, store, "put_part", bytes);
            }
            result
        })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let started = Instant::now();
        let span = request_span!(Level::INFO, "object_store_complete", store = self.store, path = %self.path);
        let result = self.inner.complete().instrument(span.clone()).await;
        record_request(self.store, "complete", started, &result);
        record_span_request(&span, &result);
        result
    }

    async fn abort(&mut self) -> Result<()> {
        let started = Instant::now();
        let span = request_span!(Level::INFO, "object_store_abort", store = self.store, path = %self.path);
        let result = self.inner.abort().instrument(span.clone()).await;
        record_request(self.store, "abort", started, &result);
        record_span_request(&span, &result);
        result
    }
}

/// Measures the lifetime and the length of an object `list` stream.
struct InstrumentedListStream<S> {
    inner: S,
    store: &'static str,
    started: Instant,
    span: Span,
    objects: u64,
    finished: bool,
}

impl<S> InstrumentedListStream<S> {
    fn finish(&mut self, outcome: &'static str) {
        if self.finished {
            return;
        }
        self.finished = true;
        count_request(self.store, "list", outcome);
        record_latency(self.store, "list", outcome, self.started);
        self.span.record("objects", self.objects);
        self.span.record("outcome", outcome);
    }
}

impl<S> Stream for InstrumentedListStream<S>
where
    S: Stream<Item = Result<ObjectMeta>> + Unpin,
{
    type Item = Result<ObjectMeta>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        match self.inner.poll_next_unpin(cx) {
            Poll::Ready(Some(Ok(meta))) => {
                self.objects += 1;
                Poll::Ready(Some(Ok(meta)))
            }
            Poll::Ready(Some(Err(error))) => {
                self.finish("error");
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                self.finish("success");
                Poll::Ready(None)
            }
            poll => poll,
        }
    }
}

impl<S> Drop for InstrumentedListStream<S> {
    fn drop(&mut self) {
        self.finish("dropped");
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use futures::TryStreamExt;
    use metrics_exporter_prometheus::PrometheusBuilder;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use parking_lot::Mutex;
    use tracing_subscriber::EnvFilter;
    use tracing_subscriber::layer::SubscriberExt;

    use super::*;

    #[tokio::test]
    async fn records_requests_and_bytes() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let monitored = MonitoredObjectStore::new(store, "memory");
        let path = Path::from("metrics-test/object");

        monitored
            .put(&path, Bytes::from_static(b"hello").into())
            .await
            .unwrap();
        let get = monitored.get(&path).await.unwrap();
        assert_eq!(get.bytes().await.unwrap(), Bytes::from_static(b"hello"));

        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            futures::executor::block_on(async {
                monitored
                    .put(&path, Bytes::from_static(b"world").into())
                    .await
                    .unwrap();
                let get = monitored.get(&path).await.unwrap();
                let bytes = get.bytes().await.unwrap();
                assert_eq!(bytes, Bytes::from_static(b"world"));
                let _ = monitored.head(&path).await.unwrap();
            });
        });

        let rendered = handle.render();
        assert!(
            rendered.contains(
                "lakesoul_object_store_requests_total{store=\"memory\",operation=\"put\",outcome=\"success\"} 1"
            ),
            "put metric missing in:\n{rendered}"
        );
        assert!(
            rendered.contains(
                "lakesoul_object_store_requests_total{store=\"memory\",operation=\"get\",outcome=\"success\"} 1"
            ),
            "get metric missing in:\n{rendered}"
        );
        assert!(
            rendered.contains(
                "lakesoul_object_store_requests_total{store=\"memory\",operation=\"head\",outcome=\"success\"} 1"
            ),
            "head metric missing in:\n{rendered}"
        );
        assert!(
            rendered.contains(
                "lakesoul_object_store_bytes_total{store=\"memory\",operation=\"put\"} 5"
            ),
            "put bytes metric missing in:\n{rendered}"
        );
        assert!(
            rendered.contains(
                "lakesoul_object_store_bytes_total{store=\"memory\",operation=\"get\"} 5"
            ),
            "get bytes metric missing in:\n{rendered}"
        );
    }

    #[tokio::test]
    async fn get_ranges_delegates_to_the_inner_store() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let monitored = MonitoredObjectStore::new(store.clone(), "memory");
        let path = Path::from("metrics-test/ranges");
        store
            .put(&path, Bytes::from_static(b"0123456789").into())
            .await
            .unwrap();

        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            futures::executor::block_on(async {
                let chunks = monitored.get_ranges(&path, &[0..3, 5..10]).await.unwrap();
                assert_eq!(
                    chunks,
                    vec![Bytes::from_static(b"012"), Bytes::from_static(b"56789")]
                );
            });
        });

        let rendered = handle.render();
        assert!(
            rendered.contains(
                "lakesoul_object_store_requests_total{store=\"memory\",operation=\"get_ranges\",outcome=\"success\"} 1"
            ),
            "get_ranges request metric missing in:\n{rendered}"
        );
        assert!(
            rendered.contains(
                "lakesoul_object_store_bytes_total{store=\"memory\",operation=\"get_ranges\"} 8"
            ),
            "get_ranges bytes metric missing in:\n{rendered}"
        );
        // Without the delegation the trait default re-coalesces and re-enters
        // `get_opts` once per group, so multi-range reads would be accounted
        // as plain `get` requests.
        assert!(
            !rendered.contains("operation=\"get\""),
            "multi-range read fell back to the default `get` path:\n{rendered}"
        );
    }

    /// Uploader whose operations fail, to check the failure labels.
    #[derive(Debug)]
    struct FailingUpload;

    #[async_trait]
    impl MultipartUpload for FailingUpload {
        fn put_part(&mut self, _data: PutPayload) -> UploadPart {
            Box::pin(futures::future::ready(Err(object_store::Error::Generic {
                store: "mock",
                source: "put_part failed".into(),
            })))
        }

        async fn complete(&mut self) -> Result<PutResult> {
            Err(object_store::Error::Generic {
                store: "mock",
                source: "complete failed".into(),
            })
        }

        async fn abort(&mut self) -> Result<()> {
            Err(object_store::Error::Generic {
                store: "mock",
                source: "abort failed".into(),
            })
        }
    }

    #[tokio::test]
    async fn multipart_upload_records_parts_and_completion() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let monitored = MonitoredObjectStore::new(store, "memory");
        let path = Path::from("metrics-test/multipart");

        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            futures::executor::block_on(async {
                let mut upload = monitored.put_multipart(&path).await.unwrap();
                upload
                    .put_part(Bytes::from_static(b"hello").into())
                    .await
                    .unwrap();
                upload
                    .put_part(Bytes::from_static(b"world!").into())
                    .await
                    .unwrap();
                upload.complete().await.unwrap();

                // The wrapper must stay transparent: the parts really land.
                let read = monitored.get(&path).await.unwrap().bytes().await.unwrap();
                assert_eq!(read, Bytes::from_static(b"helloworld!"));
            });
        });

        let rendered = handle.render();
        for expected in [
            "lakesoul_object_store_requests_total{store=\"memory\",operation=\"put_multipart\",outcome=\"success\"} 1",
            "lakesoul_object_store_requests_total{store=\"memory\",operation=\"put_part\",outcome=\"success\"} 2",
            "lakesoul_object_store_requests_total{store=\"memory\",operation=\"complete\",outcome=\"success\"} 1",
            "lakesoul_object_store_bytes_total{store=\"memory\",operation=\"put_part\"} 11",
        ] {
            assert!(
                rendered.contains(expected),
                "missing `{expected}` in:\n{rendered}"
            );
        }
    }

    #[tokio::test]
    async fn multipart_upload_records_failures() {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            futures::executor::block_on(async {
                let mut upload = InstrumentedMultipartUpload {
                    inner: Box::new(FailingUpload),
                    store: "mock",
                    path: Path::from("mock/object"),
                };
                assert!(
                    upload
                        .put_part(Bytes::from_static(b"hello").into())
                        .await
                        .is_err()
                );
                assert!(upload.complete().await.is_err());
                assert!(upload.abort().await.is_err());
            });
        });

        let rendered = handle.render();
        for operation in ["put_part", "complete", "abort"] {
            let expected = format!(
                "lakesoul_object_store_requests_total{{store=\"mock\",operation=\"{operation}\",outcome=\"error\"}} 1"
            );
            assert!(
                rendered.contains(&expected),
                "missing `{expected}` in:\n{rendered}"
            );
        }
        // A part that failed transferred nothing.
        assert!(
            !rendered.contains("lakesoul_object_store_bytes_total{store=\"mock\""),
            "failed part counted bytes:\n{rendered}"
        );
    }

    #[tokio::test]
    async fn local_file_payload_records_bytes() {
        use object_store::local::LocalFileSystem;

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("five"), b"hello").unwrap();
        let store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let monitored = MonitoredObjectStore::new(store, "local");
        let path = Path::from("five");

        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            futures::executor::block_on(async {
                let get = monitored.get(&path).await.unwrap();
                // The file handle must stay with the caller.
                assert!(matches!(&get.payload, GetResultPayload::File(..)));
                assert_eq!(get.bytes().await.unwrap(), Bytes::from_static(b"hello"));
                // `head` returns the same whole-object payload but transfers
                // nothing, so it must not be counted as bytes.
                monitored.head(&path).await.unwrap();
            });
        });

        let rendered = handle.render();
        assert!(
            rendered.contains(
                "lakesoul_object_store_requests_total{store=\"local\",operation=\"get\",outcome=\"success\"} 1"
            ),
            "get request metric missing in:\n{rendered}"
        );
        assert!(
            rendered.contains(
                "lakesoul_object_store_bytes_total{store=\"local\",operation=\"get\"} 5"
            ),
            "local read bytes missing in:\n{rendered}"
        );
        assert!(
            !rendered.contains(
                "lakesoul_object_store_bytes_total{store=\"local\",operation=\"head\"}"
            ),
            "head counted bytes in:\n{rendered}"
        );
    }

    #[tokio::test]
    async fn list_stream_records_finished_request() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(&Path::from("list-test/a"), Bytes::new().into())
            .await
            .unwrap();
        let monitored = MonitoredObjectStore::new(store, "memory");

        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            futures::executor::block_on(async {
                let objects: Vec<ObjectMeta> = monitored
                    .list(Some(&Path::from("list-test")))
                    .try_collect()
                    .await
                    .unwrap();
                assert_eq!(objects.len(), 1);
            });
        });

        let rendered = handle.render();
        assert!(
            rendered.contains(
                "lakesoul_object_store_requests_total{store=\"memory\",operation=\"list\",outcome=\"success\"} 1"
            ),
            "list metric missing in:\n{rendered}"
        );
    }

    /// Vortex polls its reads on a separate runtime, so the wrapper exists to
    /// re-establish the schema-inference task local around each request and
    /// stream poll. Without it every cache and read-through counter would stay
    /// at zero during schema inference.
    #[tokio::test]
    async fn schema_wrapper_propagates_timing_across_tasks() {
        use crate::cache::disk_cache::DiskCache;
        use crate::cache::read_through::ReadThroughCache;
        use object_store::local::LocalFileSystem;

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("data.bin"), b"hello world").unwrap();
        let inner: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let cache = Arc::new(DiskCache::with_path(
            64 * 1024 * 1024,
            16 * 1024,
            dir.path().join("cache"),
        ));
        let read_through: Arc<dyn ObjectStore> =
            Arc::new(ReadThroughCache::new(inner, cache));
        let timing = Arc::new(SchemaInferenceTiming::default());
        let store = SchemaInferenceStore::new(read_through, timing.clone());
        let path = Path::from("data.bin");

        let get = store.get_opts(&path, GetOptions::default()).await.unwrap();
        let GetResultPayload::Stream(stream) = get.payload else {
            panic!("read-through reads are streamed");
        };
        // A fresh task has none of this task's locals; only the wrapper's scope
        // around the poll can make the read-through counters visible.
        let chunks =
            tokio::spawn(async move { stream.try_collect::<Vec<Bytes>>().await })
                .await
                .unwrap()
                .unwrap();
        assert_eq!(chunks, vec![Bytes::from_static(b"hello world")]);

        assert_eq!(timing.files_with_reads.load(Ordering::Relaxed), 1);
        assert_eq!(timing.range_calls.load(Ordering::Relaxed), 1);
        assert_eq!(timing.page_misses.load(Ordering::Relaxed), 1);
        assert_eq!(timing.page_hits.load(Ordering::Relaxed), 0);
        assert!(timing.store_read_ns.load(Ordering::Relaxed) > 0);

        // A head request transfers nothing and must not count as a read.
        let read_ns = timing.store_read_ns.load(Ordering::Relaxed);
        assert_eq!(store.head(&path).await.unwrap().size, 11);
        assert_eq!(timing.files_with_reads.load(Ordering::Relaxed), 1);
        assert_eq!(timing.store_read_ns.load(Ordering::Relaxed), read_ns);
    }

    /// A layer that only remembers the name of every span it is told about.
    struct SpanNameLayer {
        names: Arc<Mutex<Vec<String>>>,
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for SpanNameLayer {
        fn on_new_span(
            &self,
            attrs: &tracing::span::Attributes<'_>,
            _id: &tracing::span::Id,
            _context: tracing_subscriber::layer::Context<'_, S>,
        ) {
            self.names.lock().push(attrs.metadata().name().to_string());
        }
    }

    /// A request without a current span must not be traced: it would be
    /// exported as a one-span trace of its own, naming an operation with no
    /// parent to explain why it ran. Vortex' IO runtime polls its reads with no
    /// current span at the default level, so this is the common case, not an
    /// edge case.
    #[test]
    fn request_spans_need_a_current_span() {
        let names = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry().with(SpanNameLayer {
            names: names.clone(),
        });
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let monitored = MonitoredObjectStore::new(store, "memory");
        let path = Path::from("span-test/object");

        tracing::subscriber::with_default(subscriber, || {
            futures::executor::block_on(async {
                monitored
                    .put(&path, Bytes::from_static(b"hello").into())
                    .await
                    .unwrap();
                let traced = names.lock().clone();
                assert!(
                    traced.is_empty(),
                    "traced without a current span: {traced:?}"
                );

                let outer = tracing::info_span!("outer");
                let entered = outer.enter();
                monitored.get(&path).await.unwrap();
                drop(entered);

                let traced = names.lock().clone();
                assert!(
                    traced.iter().any(|name| name == "object_store_get"),
                    "get not traced below a current span: {traced:?}"
                );
            });
        });
    }

    /// A scan emits one `head`, `get` and `get_ranges` per input file and read
    /// range, so those are `debug` spans and need the module's target enabled;
    /// the operations that fire once per statement are `info` and part of the
    /// default trace.
    #[test]
    fn scan_request_spans_are_debug() {
        let names = Arc::new(Mutex::new(Vec::new()));
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let monitored = MonitoredObjectStore::new(store, "memory");
        let path = Path::from("span-level-test/object");
        futures::executor::block_on(
            monitored.put(&path, Bytes::from_static(b"hello").into()),
        )
        .unwrap();

        for (filter, scan_traced) in [
            ("info", false),
            ("info,lakesoul_io::object_store_metrics=debug", true),
        ] {
            names.lock().clear();
            let subscriber = tracing_subscriber::registry()
                .with(EnvFilter::new(filter))
                .with(SpanNameLayer {
                    names: names.clone(),
                });
            tracing::subscriber::with_default(subscriber, || {
                futures::executor::block_on(async {
                    let outer = tracing::info_span!("outer");
                    let entered = outer.enter();
                    monitored
                        .put(&path, Bytes::from_static(b"world").into())
                        .await
                        .unwrap();
                    monitored.head(&path).await.unwrap();
                    let get = monitored.get(&path).await.unwrap();
                    assert_eq!(get.bytes().await.unwrap(), Bytes::from_static(b"world"));
                    monitored.get_ranges(&path, &[0..3, 3..5]).await.unwrap();
                    let listed: Vec<ObjectMeta> = monitored
                        .list(Some(&Path::from("span-level-test")))
                        .try_collect()
                        .await
                        .unwrap();
                    assert_eq!(listed.len(), 1);
                    drop(entered);
                });
            });

            let traced = names.lock().clone();
            for operation in ["object_store_put", "object_store_list"] {
                assert!(
                    traced.iter().any(|name| name == operation),
                    "{operation} is not an info span with filter {filter}: {traced:?}"
                );
            }
            let scan_exists = [
                "object_store_head",
                "object_store_get",
                "object_store_get_ranges",
            ]
            .iter()
            .all(|operation| traced.iter().any(|name| name == operation));
            assert_eq!(
                scan_exists, scan_traced,
                "scan spans with filter {filter}: {traced:?}"
            );
        }
    }
}

#[cfg(test)]
mod vector_io_accounting_tests {
    use super::VectorIoSnapshot;

    #[test]
    fn delta_attributes_requests_between_snapshots() {
        let before = VectorIoSnapshot {
            gets: 2,
            heads: 1,
            ranges: 30,
            lists: 1,
            puts: 4,
            deletes: 0,
            segment_gets: 1,
            other_gets: 1,
            data_gets: 2,
            segment_bytes: 900,
            other_bytes: 100,
            data_bytes: 1_024,
            get_bytes: 1_000,
            put_bytes: 2_000,
        };
        let after = VectorIoSnapshot {
            gets: 5,
            heads: 3,
            ranges: 40,
            lists: 2,
            puts: 6,
            deletes: 7,
            segment_gets: 4,
            other_gets: 1,
            data_gets: 3,
            segment_bytes: 4_400,
            other_bytes: 100,
            data_bytes: 2_048,
            get_bytes: 4_500,
            put_bytes: 5_000,
        };
        let delta = VectorIoSnapshot::delta(after, before);
        assert_eq!(delta.gets, 3);
        assert_eq!(delta.heads, 2);
        assert_eq!(delta.ranges, 10);
        assert_eq!(delta.lists, 1);
        assert_eq!(delta.puts, 2);
        assert_eq!(delta.deletes, 7);
        assert_eq!(delta.segment_gets, 3);
        assert_eq!(delta.other_gets, 0);
        assert_eq!(delta.data_gets, 1);
        assert_eq!(delta.data_bytes, 1_024);
        assert_eq!(delta.segment_bytes, 3_500);
        assert_eq!(delta.other_bytes, 0);
        assert_eq!(delta.get_bytes, 3_500);
        assert_eq!(delta.put_bytes, 3_000);
        assert_eq!(delta.read_requests(), 15);
        assert_eq!(delta.total_requests(), 25);
    }

    #[test]
    fn delta_saturates_when_the_counters_were_reset() {
        let before = VectorIoSnapshot {
            gets: 9,
            ..Default::default()
        };
        let delta = VectorIoSnapshot::delta(VectorIoSnapshot::default(), before);
        assert_eq!(delta.gets, 0);
    }

    #[test]
    fn read_class_splits_segments_data_and_other() {
        use super::{ReadClass, read_class};
        assert_eq!(
            read_class(&object_store::path::Path::from("a.cluster_0001_0002_x.seg")),
            ReadClass::Seg
        );
        assert_eq!(
            read_class(&object_store::path::Path::from("a/part-000.vortex")),
            ReadClass::Data
        );
        assert_eq!(
            read_class(&object_store::path::Path::from("a/commit.json")),
            ReadClass::Other
        );
    }

    #[test]
    fn json_render_has_every_field() {
        let snapshot = VectorIoSnapshot {
            gets: 1,
            heads: 2,
            ranges: 3,
            lists: 4,
            puts: 5,
            deletes: 6,
            segment_gets: 9,
            other_gets: 10,
            data_gets: 13,
            segment_bytes: 11,
            other_bytes: 12,
            data_bytes: 14,
            get_bytes: 7,
            put_bytes: 8,
        };
        let rendered = snapshot.to_json();
        for key in [
            "\"gets\":1",
            "\"heads\":2",
            "\"ranges\":3",
            "\"lists\":4",
            "\"puts\":5",
            "\"deletes\":6",
            "\"get_bytes\":7",
            "\"segment_gets\":9",
            "\"other_gets\":10",
            "\"segment_bytes\":11",
            "\"other_bytes\":12",
            "\"data_bytes\":14",
            "\"data_gets\":13",
            "\"put_bytes\":8",
        ] {
            assert!(rendered.contains(key), "missing {key} in {rendered}");
        }
    }
}
