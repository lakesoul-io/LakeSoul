// SPDX-FileCopyrightText: 2025 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Row-level primary-key locator.
//!
//! `pk = value` and `pk IN (...)` predicates are answered by locating the
//! matching rows through a per-file sorted index instead of scanning every
//! file.  A finite candidate set can also be built for a *prefix* of a
//! composite key (`g = 'x'` on a `(g, value)` key), which covers the group
//! filters of incremental aggregation.  Keys may repeat (a non-unique
//! column), and a prefix lookup returns every row whose key starts with it.
//!
//! Keys are encoded with `arrow-row` (the same order-preserving encoding the
//! writer uses to sort files) and stored as a sorted array in a local file
//! that is `mmap`ed: the index lives in the page cache instead of the heap,
//! is reclaimable under memory pressure and is shared between the queries of
//! a process.  One entry is stored per data row, so row ids are the entry
//! positions and a lookup returns a contiguous range.
//!
//! The index is built lazily from the file's key columns and stored in the
//! process-wide index disk cache (`lakesoul_vector::index_disk`): it shares
//! `<LAKESOUL_CACHE_PATH>/index-cache` and the `LAKESOUL_INDEX_SSD_BYTES`
//! budget with vector index segments, and its LRU is independent of the
//! data-page cache (`LAKESOUL_CACHE` / `LAKESOUL_CACHE_SIZE`).  Data files are
//! immutable, so an entry never goes stale (a rewritten or compacted file gets
//! a new location and therefore a new entry); files left on disk by an earlier
//! process are adopted after header validation.
//!
//! Vortex and parquet data files are supported; anything else (or unsupported
//! column types) falls back to the regular scan path.  Both formats are read
//! by row index: a vortex scan takes the rows directly, and parquet is read
//! with a row selection, which skips the pages the offset index shows to be
//! out of range.  The candidate set is always a superset of the rows matching
//! the full predicate: only key prefixes are used, because dropping a
//! payload-matching row could drop the latest version of a key during
//! merge-on-read.
//!
//! The index assumes what LakeSoul's sorted writer guarantees: rows of a data
//! file are stored in primary-key order, which is re-checked while building.
//! Rows are fetched by row index in ascending order, which therefore yields
//! batches sorted by primary key as the merge-on-read path requires.
//!
//! The builders return `Ok(None)` when the optimization does not apply and
//! `Err` when it does but a data file cannot be read or the candidate rows do
//! not fit the task memory pool.  The actual lookup is a streaming execution
//! leaf: planning returns descriptors only, and the first poll opens the index,
//! resolves the row ids and fetches the rows.  Candidate row ids are reserved
//! while they are produced, and fetched batches are charged through their
//! Arrow buffers: a retained batch keeps its bytes reserved even after the
//! plan and stream are dropped.

use std::collections::{HashMap, HashSet};
use std::io::{BufWriter, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, LazyLock, Mutex, Weak};

use crate::physical_plan::merge::{MergeInput, MergeScanInput, merge_input_scan};
use crate::stream::merge_memory::MergeMemory;
use arrow::array::{Array, ArrayRef, AsArray};
use arrow::compute::{SortColumn, cast, lexsort_to_indices, take};
use arrow::datatypes::{
    DataType, FieldRef, Float32Type, Float64Type, Schema, SchemaRef, TimeUnit,
};
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, SortField};
use async_stream::try_stream;
use datafusion::catalog::Session;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryPool, MemoryReservation, UnboundedMemoryPool,
};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use datafusion_common::{
    DataFusionError, Result as DFResult, ScalarValue, stats::Precision,
};
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_expr::{Expr, Operator};
use futures::StreamExt;
use lakesoul_vector::IndexKey;
use lakesoul_vector::cache_config::config as vector_cache_config;
use lakesoul_vector::index_disk;
use memmap2::Mmap;
use moka::future::Cache;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path as StorePath;
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, RowSelection, RowSelector,
};
use parquet::arrow::async_reader::ParquetObjectReader;
use parquet::file::metadata::PageIndexPolicy;
use smallvec::SmallVec;
use tracing::{debug, warn};
use vortex::array::VortexSessionExecute;
use vortex::array::memory::MemorySessionExt;
use vortex::arrow::ExecuteArrowExt;
use vortex::buffer::Buffer;
use vortex::dtype::FieldNames;
use vortex::expr::{root, select};
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::io::object_store::ObjectStoreReadAt;
use vortex::io::session::RuntimeSessionExt;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::session::VortexSession;

use crate::cache::decoded_block::{DecodedBlock, DecodedBlockCache};
use crate::cache::store_namespace::{
    StoreCacheNamespace, store_cache_namespace, store_cache_namespace_identified,
};
use crate::config::LakeSoulIOConfig;
use crate::file_format::{
    PhysicalFormat, acquire_metadata_fetch_permit, vortex_scan_session,
};
use crate::helpers::transform::make_default_array;
use crate::session::GLOBAL_RUNTIME;

/// Format-free helpers for the exact re-rank decoded-block cache.  Candidate
/// rows are served from on-demand blocks; no whole-column payload file exists.
mod block;

/// Above this many candidate keys the locator is not worth it: the caller
/// is better off scanning.
pub const MAX_PK_CANDIDATES: usize = 10_000;

pub enum PrefixMatch {
    /// The key is not present in this file.
    Missing,
    /// The key occurs exactly once; value is the data-file row id.
    Unique(u32),
    /// The key occurs more than once; the visible row cannot be chosen here.
    Multiple,
}

/// The candidate count above which the sorted index merge replaces the
/// per-key binary search.  Below it the binary search is cheaper (the merge
/// sorts the candidates first); above it the merge's `rows + keys` pass wins
/// over `keys * log(rows)`.
const BULK_LOOKUP_MIN_KEYS: usize = 64;

/// When the candidate files of a query hold fewer rows than this in total, a
/// plain scan is cheaper than building local indexes.  The decision is the
/// query's, not one work unit's: a table of many small files (IVM writes
/// several files per append, one per writer partition) is still indexed, while
/// a handful of tiny upsert files is scanned.
///
/// A scan that executes unit by unit cannot compare against this constant
/// directly — it only ever sees the files of the unit it is reading.  See
/// [`min_index_rows_per_unit`], which keeps the decision query-wide.
pub const MIN_INDEX_ROWS: u64 = 4_096;

/// Dense key lists fall back to the regular scan.
///
/// The indexed path pays a random row-index take per touched file segment;
/// once the candidate keys reach into most of the file's row chunks, that
/// take costs more than a sequential scan of the same bytes.  For small key
/// sets (point lookups) the indexed path still wins, and for very large
/// tables a dense key set remains sparse relative to the file.  Only
/// candidates with at least [`LOOKUP_DENSITY_MIN_KEYS`] keys use this
/// heuristic; smaller sets keep the point-lookup fast path.
const LOOKUP_DENSITY_MIN_KEYS: usize = 16;
/// Minimum visible rows per candidate key before the indexed path is used for
/// a dense lookup.  This is independent of the data-file format: both Vortex
/// and Parquet pay a similar random-take premium, while a sequential scan is
/// linear in the file size.
///
/// Predicate lookups (`pk IN (...)`, which is also how the ES gateway fetches
/// its verification candidates) have a much lower break-even point: the
/// candidates are spread across the file and the take path touches most row
/// chunks even for a few dozen keys.  Secondary-index candidate sets keep the
/// older, lower threshold because they arrive as already-ranked row keys.
const MIN_PREDICATE_LOOKUP_ROWS_PER_KEY: u64 = 100_000;
const MIN_INDEX_LOOKUP_ROWS_PER_KEY: u64 = 4_096;

/// Whether a candidate set is sparse enough that the indexed row take should
/// beat a regular scan of the same files.
fn lookup_density_permits(
    query_rows: u64,
    key_count: usize,
    min_rows_per_key: u64,
) -> bool {
    key_count < LOOKUP_DENSITY_MIN_KEYS
        || query_rows >= (key_count as u64).saturating_mul(min_rows_per_key)
}

/// The row threshold a single work unit applies to keep the decision
/// query-wide.
///
/// The locator runs at execution time, once per work unit, so it sees one
/// unit's files rather than every file of the query.  Comparing a unit against
/// [`MIN_INDEX_ROWS`] directly would turn a query-wide threshold into a
/// per-bucket one: a bucketed table whose buckets are each smaller than 4096
/// rows would scan every bucket whole, although the query's files together
/// cross the threshold and point lookups are exactly what the locator is for.
/// Dividing by the scan's unit count keeps the comparison equivalent for
/// evenly filled units — `rows_unit * unit_count` is the query's row count —
/// and stays conservative for skewed ones, where only the filled units take
/// the indexed path.
pub fn min_index_rows_per_unit(unit_count: usize) -> u64 {
    let units = u64::try_from(unit_count).unwrap_or(u64::MAX).max(1);
    MIN_INDEX_ROWS.div_ceil(units)
}

/// A single index may take at most `1 / MAX_INDEX_CACHE_RATIO` of the shared
/// local cache capacity, so one huge file cannot evict everything else.
const MAX_INDEX_CACHE_RATIO: u64 = 8;

/// Bytes one retained candidate row id occupies (the row ids are `u64` so the
/// same vector can be reused for every format's take path).
const CANDIDATE_ROW_BYTES: usize = std::mem::size_of::<u64>();

/// Minimum number of row ids added when the candidate vector has to grow.
/// The whole resulting capacity is reserved before the allocation, so an
/// unexpectedly large match set fails on the memory pool instead of growing
/// unaccounted.
const ROW_ID_RESERVE_CHUNK: usize = 4_096;

static HITS: AtomicU64 = AtomicU64::new(0);
static MISSES: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
static TEST_INDEX_BUILDS: LazyLock<Mutex<HashMap<String, u64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(test)]
fn record_test_index_build(location: &StorePath) {
    let mut builds = TEST_INDEX_BUILDS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *builds.entry(location.to_string()).or_default() += 1;
}

#[cfg(test)]
fn test_index_builds(location: &StorePath) -> u64 {
    TEST_INDEX_BUILDS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(location.as_ref())
        .copied()
        .unwrap_or(0)
}

/// `(hits, misses)` of the local pk index cache since process start.
///
/// A hit means an index was reused from the local disk cache; a miss means it
/// was rebuilt from the file's key columns and inserted.
pub fn cache_stats() -> (u64, u64) {
    (
        HITS.load(AtomicOrdering::Relaxed),
        MISSES.load(AtomicOrdering::Relaxed),
    )
}

/// An opened vortex file together with the store identity it was opened from.
///
/// The namespace retains the `ObjectStore` while the handle is cached, so a
/// new store allocated at the same address can never inherit the old one's
/// entry, and the entry itself keeps the store alive.
struct CachedVortexFile {
    file: Arc<VortexFile>,
    _namespace: Arc<StoreCacheNamespace>,
}

/// Opened vortex files, keyed by store identity and location: opening reads the
/// footer and layout over the object store, so it is worth amortizing across
/// queries.  The index itself lives in the shared disk cache; this only keeps
/// handles.  The store namespace is part of the key because two object stores
/// (different endpoints, or two in-memory stores) commonly serve the same
/// relative path.
static VORTEX_FILES: LazyLock<Cache<String, Arc<CachedVortexFile>>> =
    LazyLock::new(|| Cache::builder().max_capacity(1024).build());

/// Single-flight locks for building a file's key index.  Several lookup
/// operators can open the same immutable state file at once (for example one
/// bucket read by parallel join branches); without a per-key lock every task
/// scans the file and writes its own copy of the same index before the cache
/// entry becomes visible.
static INDEX_BUILD_LOCKS: LazyLock<Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn index_build_lock(key: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut locks = INDEX_BUILD_LOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(lock) = locks.get(key).and_then(Weak::upgrade) {
        return lock;
    }
    if locks.len() >= 4096 {
        locks.retain(|_, weak| weak.strong_count() > 0);
    }
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    locks.insert(key.to_string(), Arc::downgrade(&lock));
    lock
}

/// Files whose index was rejected (unsorted, oversized, ...).  Remembering the
/// rejection avoids re-reading the key columns on every query; the TTL keeps a
/// transient build failure from disabling the file forever.
static REJECTED: LazyLock<Cache<String, ()>> = LazyLock::new(|| {
    Cache::builder()
        .max_capacity(10_000)
        .time_to_live(std::time::Duration::from_secs(300))
        .build()
});

/// Whether the shared index/derived disk cache (PK mmap indexes) is enabled.
fn pk_index_cache_enabled() -> bool {
    index_disk::enabled()
}

fn pk_index_key(disk_location: &StorePath, kind: &str) -> String {
    format!("{}#{kind}", disk_location.as_ref())
}

fn open_pk_index(
    path: &std::path::Path,
    kind_hash: u64,
    source_hash: u64,
) -> Option<(Arc<std::fs::File>, u64, MmapIndex)> {
    let file = Arc::new(std::fs::File::open(path).ok()?);
    let size = file.metadata().ok()?.len();
    if size == 0 {
        return None;
    }
    let index = MmapIndex::open(Arc::clone(&file), size, kind_hash, source_hash)?;
    Some((file, size, index))
}

/// Look up a cached PK index file, adopting one left on disk by an earlier
/// process into the shared LRU.  Invalid or unreadable files are invalidated
/// so the caller can rebuild.
fn lookup_pk_index(
    path: &std::path::Path,
    kind_hash: u64,
    source_hash: u64,
) -> Option<(Arc<std::fs::File>, u64, MmapIndex)> {
    let store = index_disk::global();
    if store.lookup(path).is_none() && store.adopt(path).is_none() {
        return None;
    }
    match open_pk_index(path, kind_hash, source_hash) {
        Some(opened) => Some(opened),
        None => {
            store.invalidate(path);
            None
        }
    }
}

/// A scalar value of a per-file key.
///
/// The derived ordering is only used within one column family (and to keep
/// equal prefixes adjacent), never across families.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum KeyValue {
    /// A boolean.
    Bool(bool),
    /// A signed integer (any width).
    Int(i64),
    /// An unsigned integer (any width).
    UInt(u64),
    /// A float, stored as canonicalised bits so `0.0`/`-0.0` compare equal.
    Float(u64),
    /// A UTF-8 string.
    Utf8(Box<str>),
    /// A binary value.
    Binary(Box<[u8]>),
    /// A 128-bit decimal.
    Decimal(i128),
}

impl KeyValue {
    /// The value as `i64` when it is an integer.
    fn single_int(&self) -> Option<i64> {
        match self {
            KeyValue::Int(value) => Some(*value),
            KeyValue::UInt(value) => i64::try_from(*value).ok(),
            _ => None,
        }
    }
}

/// A composite key over the pinned prefix of the primary keys.
pub type Key = SmallVec<[KeyValue; 2]>;

/// Format of the on-disk index.  Bump [`INDEX_VERSION`] when the layout
/// changes; old entries are then rebuilt.
const INDEX_MAGIC: &[u8; 8] = b"LSMKEY01";
const INDEX_VERSION: u32 = 2;
const INDEX_FLAG_ROW_IDS: u32 = 1;
const INDEX_HEADER_LEN: usize = 48;

/// A mmapped, sorted array of arrow-Row encoded keys, one entry per data row.
///
/// Layout (little-endian):
///
/// ```text
/// header:  magic 8B | version u32 | flags u32 | rows u64 | blob_len u64 | kind hash u64 | source hash u64
/// blob:    row 0 bytes | row 1 bytes | ...
/// offsets: start of each row inside the blob, u32 x (rows + 1)
/// ```
///
/// Sorted files store data rows in primary-key order, so entry `i` belongs
/// to row `i` and row ids are implicit.  A file with several sorted runs
/// stores its original row ids explicitly; lookups still return entries in
/// key order, and the caller restores key order after fetching those rows.
/// A composite key is the concatenation of its arrow-Row encodings, which
/// makes every key prefix a byte prefix of the full key.
pub struct MmapIndex {
    mmap: Mmap,
    rows: usize,
    blob_at: usize,
    offsets_at: usize,
    row_ids_at: Option<usize>,
}

impl MmapIndex {
    fn open(
        file: Arc<std::fs::File>,
        size: u64,
        kind_hash: u64,
        source_hash: u64,
    ) -> Option<Self> {
        if size < INDEX_HEADER_LEN as u64 {
            return None;
        }
        let mmap = unsafe { Mmap::map(&file) }.ok()?;
        if &mmap[0..8] != INDEX_MAGIC {
            return None;
        }
        let version = u32::from_le_bytes(mmap[8..12].try_into().ok()?);
        let flags = u32::from_le_bytes(mmap[12..16].try_into().ok()?);
        let rows = u64::from_le_bytes(mmap[16..24].try_into().ok()?) as usize;
        let blob_len = u64::from_le_bytes(mmap[24..32].try_into().ok()?);
        let stored_hash = u64::from_le_bytes(mmap[32..40].try_into().ok()?);
        let stored_source = u64::from_le_bytes(mmap[40..48].try_into().ok()?);
        if version != INDEX_VERSION
            || stored_hash != kind_hash
            || stored_source != source_hash
        {
            return None;
        }
        let row_ids_bytes = if flags & INDEX_FLAG_ROW_IDS != 0 {
            4 * rows as u64
        } else {
            0
        };
        if INDEX_HEADER_LEN as u64 + blob_len + 4 * (rows as u64 + 1) + row_ids_bytes
            != size
        {
            return None;
        }
        let offsets_at = INDEX_HEADER_LEN + blob_len as usize;
        let row_ids_at =
            (flags & INDEX_FLAG_ROW_IDS != 0).then_some(offsets_at + 4 * (rows + 1));
        let last = u32::from_le_bytes(
            mmap[offsets_at + 4 * rows..offsets_at + 4 * rows + 4]
                .try_into()
                .ok()?,
        );
        if u64::from(last) != blob_len {
            return None;
        }
        Some(Self {
            mmap,
            rows,
            blob_at: INDEX_HEADER_LEN,
            offsets_at,
            row_ids_at,
        })
    }

    fn offset(&self, index: usize) -> usize {
        let at = self.offsets_at + 4 * index;
        u32::from_le_bytes(self.mmap[at..at + 4].try_into().unwrap()) as usize
    }

    fn row(&self, index: usize) -> &[u8] {
        let start = self.blob_at + self.offset(index);
        let end = self.blob_at + self.offset(index + 1);
        &self.mmap[start..end]
    }

    /// Data-file row id of an index entry.  Sorted files store it
    /// implicitly as the entry position; a file with unsorted runs stores the
    /// original row id explicitly.
    fn row_id(&self, index: usize) -> u32 {
        match self.row_ids_at {
            Some(at) => {
                let at = at + 4 * index;
                u32::from_le_bytes(self.mmap[at..at + 4].try_into().unwrap())
            }
            None => index as u32,
        }
    }

    fn has_row_ids(&self) -> bool {
        self.row_ids_at.is_some()
    }

    /// Index of the first row whose key is not less than `key`.
    fn lower_bound(&self, key: &[u8]) -> usize {
        let (mut low, mut high) = (0usize, self.rows);
        while low < high {
            let mid = low + (high - low) / 2;
            if self.row(mid) < key {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        low
    }

    /// The index entries whose keys start with `prefix`, in key order.
    fn entries_with_prefix(&self, prefix: &[u8]) -> std::ops::Range<usize> {
        let start = self.lower_bound(prefix);
        let (mut low, mut high) = (start, self.rows);
        while low < high {
            let mid = low + (high - low) / 2;
            if self.row(mid).starts_with(prefix) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        start..low
    }

    #[cfg(test)]
    fn rows_with_prefix(&self, prefix: &[u8]) -> Vec<u32> {
        self.entries_with_prefix(prefix)
            .map(|entry| self.row_id(entry))
            .collect()
    }

    /// The rows whose key starts with any of `prefixes`, in row order.
    ///
    /// The prefixes must be sorted and have the same key layout: the index
    /// rows use the same order-preserving encoding, so one merge pass answers
    /// them all.  Each prefix ranges over disjoint, increasing rows (equal
    /// length encodings are never prefixes of one another unless equal), so
    /// the cursor only moves forward.
    ///
    /// `rows_with_prefix` per key costs `log(rows)` per key; for the candidate
    /// sets of an incremental refresh (many keys over many files) that is
    /// `keys * files * log(rows)`.  This pass is `rows + keys` per file.
    #[cfg(test)]
    fn rows_with_prefixes(&self, prefixes: &[&[u8]]) -> Vec<u32> {
        let mut rows = Vec::new();
        let mut cursor = 0usize;
        for prefix in prefixes {
            while cursor < self.rows && self.row(cursor) < *prefix {
                cursor += 1;
            }
            while cursor < self.rows && self.row(cursor).starts_with(prefix) {
                rows.push(self.row_id(cursor));
                cursor += 1;
            }
        }
        rows
    }

    /// Like [`Self::rows_with_prefixes`], but keeps the scan position across
    /// calls.
    ///
    /// A keyed refresh feeds sorted key batches.  Re-running the merge from
    /// row zero for every batch would make the total scan `rows * batches`;
    /// keeping the cursor makes the whole bucket `rows + keys`.  A duplicate
    /// key that straddles two batches is rescanned from the start of its
    /// range, so all of its rows are still returned.
    fn rows_with_prefixes_from(
        &self,
        prefixes: &[&[u8]],
        cursor: &mut IndexCursor,
        reservation: &MemoryReservation,
    ) -> DFResult<Vec<u64>> {
        if prefixes.is_empty() {
            return Ok(Vec::new());
        }
        let mut position = if !cursor.initialized {
            self.lower_bound(prefixes[0])
        } else if cursor.last_key.as_deref() == Some(prefixes[0]) {
            // The first key of this batch is the last key of the previous
            // one: re-emit its full range for the new contribution rows.
            cursor.last_start
        } else if cursor
            .last_key
            .as_deref()
            .is_some_and(|last| prefixes[0] < last)
        {
            // The caller violated the sorted contract (or a fallback path
            // reused the cursor); restart rather than silently drop rows.
            self.lower_bound(prefixes[0])
        } else {
            cursor.row
        };
        cursor.initialized = true;
        let mut rows = Vec::new();
        let mut index = 0usize;
        while index < prefixes.len() {
            let prefix = prefixes[index];
            // Duplicate prefixes only need one scan; every contribution row
            // with that key is matched against the same state rows later.
            while index + 1 < prefixes.len() && prefixes[index + 1] == prefix {
                index += 1;
            }
            while position < self.rows && self.row(position) < prefix {
                position += 1;
            }
            let start = position;
            while position < self.rows && self.row(position).starts_with(prefix) {
                push_row(&mut rows, self.row_id(position) as u64, reservation)?;
                position += 1;
            }
            cursor.last_key = Some(prefix.to_vec());
            cursor.last_start = start;
            cursor.row = position;
            index += 1;
        }
        Ok(rows)
    }

    fn one_row_per_prefix(&self, prefixes: &[&[u8]]) -> Option<Vec<u32>> {
        self.rows_per_prefix_lenient(prefixes).into_iter().collect()
    }

    /// Like [`Self::one_row_per_prefix`], but a prefix that matches zero or
    /// several rows yields `None` for that prefix instead of failing the whole
    /// batch.
    ///
    /// The multi-file resolver asks every file of a hash bucket the same
    /// candidate keys and needs to know which keys are unique to which file;
    /// a key repeated inside one file (several versions in one commit) is
    /// reported as ambiguous, exactly like a missing one.
    fn rows_per_prefix_lenient(&self, prefixes: &[&[u8]]) -> Vec<Option<u32>> {
        self.prefix_matches(prefixes)
            .into_iter()
            .map(|matched| match matched {
                PrefixMatch::Unique(row) => Some(row),
                PrefixMatch::Missing | PrefixMatch::Multiple => None,
            })
            .collect()
    }

    /// Like [`Self::rows_per_prefix_lenient`], but keeps the distinction
    /// between a missing key and a key repeated inside this file.
    fn prefix_matches(&self, prefixes: &[&[u8]]) -> Vec<PrefixMatch> {
        let mut rows = Vec::with_capacity(prefixes.len());
        let mut cursor = 0usize;
        for prefix in prefixes {
            let mut low = cursor;
            let mut high = self.rows;
            let mut step = 1usize;
            loop {
                let probe = low.saturating_add(step);
                if probe >= self.rows {
                    break;
                }
                if self.row(probe) >= *prefix {
                    high = probe;
                    break;
                }
                low = probe;
                step = step.saturating_mul(2).min(self.rows);
            }
            while low < high {
                let mid = low + (high - low) / 2;
                if self.row(mid) < *prefix {
                    low = mid + 1;
                } else {
                    high = mid;
                }
            }
            let start = low;
            let matched = if start >= self.rows || !self.row(start).starts_with(prefix) {
                PrefixMatch::Missing
            } else if start + 1 < self.rows && self.row(start + 1).starts_with(prefix) {
                PrefixMatch::Multiple
            } else {
                PrefixMatch::Unique(self.row_id(start))
            };
            rows.push(matched);
            cursor = start;
        }
        rows
    }
}

/// Scan position of a sorted index lookup across key batches.
#[derive(Debug, Clone, Default)]
struct IndexCursor {
    initialized: bool,
    row: usize,
    last_key: Option<Vec<u8>>,
    last_start: usize,
}

/// Streaming writer of a [`MmapIndex`] file.  Sorted files use implicit row
/// ids; a file with multiple sorted runs uses [`Self::create_with_row_ids`]
/// and [`Self::push_with_row`].
struct IndexWriter {
    file: BufWriter<std::fs::File>,
    kind_hash: u64,
    source_hash: u64,
    offsets: Vec<u32>,
    blob_len: u64,
    rows: u64,
    previous: Option<Vec<u8>>,
    row_ids: Option<Vec<u32>>,
    max_bytes: u64,
}

impl IndexWriter {
    fn create(
        path: &std::path::Path,
        kind_hash: u64,
        source_hash: u64,
        max_bytes: u64,
    ) -> crate::Result<Self> {
        let mut file = std::fs::File::create(path)
            .map_err(|error| rootcause::report!("failed to create pk index: {error}"))?;
        file.write_all(&[0u8; INDEX_HEADER_LEN])
            .map_err(|error| rootcause::report!("failed to write pk index: {error}"))?;
        Ok(Self {
            file: BufWriter::with_capacity(1024 * 1024, file),
            kind_hash,
            source_hash,
            offsets: vec![0],
            blob_len: 0,
            rows: 0,
            previous: None,
            row_ids: None,
            max_bytes,
        })
    }

    fn create_with_row_ids(
        path: &std::path::Path,
        kind_hash: u64,
        source_hash: u64,
        max_bytes: u64,
    ) -> crate::Result<Self> {
        let mut writer = Self::create(path, kind_hash, source_hash, max_bytes)?;
        writer.row_ids = Some(Vec::new());
        Ok(writer)
    }

    fn push(&mut self, key: &[u8]) -> crate::Result<()> {
        self.push_key(key, None)
    }

    fn push_with_row(&mut self, key: &[u8], row_id: u32) -> crate::Result<()> {
        self.push_key(key, Some(row_id))
    }

    fn push_key(&mut self, key: &[u8], row_id: Option<u32>) -> crate::Result<()> {
        if let Some(previous) = &self.previous
            && key < previous.as_slice()
        {
            return Err(rootcause::report!("file keys are not sorted"));
        }
        if self.rows >= u32::MAX as u64
            || self.blob_len + key.len() as u64 > u32::MAX as u64
        {
            return Err(rootcause::report!("file is too large for a pk index"));
        }
        let row_id_bytes = if self.row_ids.is_some() {
            4 * (self.rows + 1)
        } else {
            0
        };
        let size = INDEX_HEADER_LEN as u64
            + self.blob_len
            + key.len() as u64
            + 4 * (self.rows + 2)
            + row_id_bytes;
        if size > self.max_bytes {
            return Err(rootcause::report!(
                "pk index needs {size} bytes, over the local cache budget of {}",
                self.max_bytes
            ));
        }
        self.file
            .write_all(key)
            .map_err(|error| rootcause::report!("failed to write pk index: {error}"))?;
        self.blob_len += key.len() as u64;
        self.offsets.push(self.blob_len as u32);
        if let Some(row_ids) = &mut self.row_ids {
            row_ids.push(row_id.expect("row id required for row-id index"));
        }
        self.rows += 1;
        match &mut self.previous {
            Some(previous) => {
                previous.clear();
                previous.extend_from_slice(key);
            }
            None => self.previous = Some(key.to_vec()),
        }
        Ok(())
    }

    fn finish(mut self) -> crate::Result<u64> {
        let rows = self.rows;
        let blob_len = self.blob_len;
        for offset in &self.offsets {
            self.file
                .write_all(&offset.to_le_bytes())
                .map_err(|error| {
                    rootcause::report!("failed to write pk index: {error}")
                })?;
        }
        if let Some(row_ids) = &self.row_ids {
            for row_id in row_ids {
                self.file
                    .write_all(&row_id.to_le_bytes())
                    .map_err(|error| {
                        rootcause::report!("failed to write pk index: {error}")
                    })?;
            }
        }
        let mut header = [0u8; INDEX_HEADER_LEN];
        header[0..8].copy_from_slice(INDEX_MAGIC);
        header[8..12].copy_from_slice(&INDEX_VERSION.to_le_bytes());
        if self.row_ids.is_some() {
            header[12..16].copy_from_slice(&INDEX_FLAG_ROW_IDS.to_le_bytes());
        }
        header[16..24].copy_from_slice(&rows.to_le_bytes());
        header[24..32].copy_from_slice(&blob_len.to_le_bytes());
        header[32..40].copy_from_slice(&self.kind_hash.to_le_bytes());
        header[40..48].copy_from_slice(&self.source_hash.to_le_bytes());
        let mut file = self
            .file
            .into_inner()
            .map_err(|error| rootcause::report!("failed to finish pk index: {error}"))?;
        file.seek(SeekFrom::Start(0))
            .and_then(|_| file.write_all(&header))
            .and_then(|_| file.flush())
            .map_err(|error| rootcause::report!("failed to finish pk index: {error}"))?;
        file.metadata()
            .map(|metadata| metadata.len())
            .map_err(|error| rootcause::report!("failed to stat pk index: {error}"))
    }
}

/// Cached per-file state: the mmapped index plus the opened vortex handle.
///
/// The entry keeps the store namespace alive, both to pin the `ObjectStore`
/// while the index is usable and to derive store-scoped identities for the
/// decoded-block cache (see [`BlockSource`]).
struct CachedFile {
    index: Arc<MmapIndex>,
    source: FileSource,
    namespace: Arc<StoreCacheNamespace>,
    /// Shared index-cache file backing `index`, when the mapping is backed by
    /// a cache entry that can be evicted and unlinked.
    index_path: Option<PathBuf>,
}

/// The handle a take path needs, per physical format.
enum FileSource {
    /// The vortex file is opened once; rows are taken by index from it.
    Vortex {
        file: Arc<VortexFile>,
        session: VortexSession,
    },
    /// Parquet rows are read with a row selection, so the take needs the
    /// object store and the file's size (for the reader's metadata fetch).
    Parquet {
        store: Arc<dyn ObjectStore>,
        location: StorePath,
        size: u64,
    },
}

/// Candidate rows read from one file of a [`LookupSource`].
#[derive(Debug)]
pub struct LookupFileBatch {
    /// Position of the file in the source's file list.
    pub file_index: usize,
    /// Projected schema of the file scan.
    pub schema: SchemaRef,
    /// Rows in file order (primary-key order).
    pub batches: Vec<RecordBatch>,
}

/// A bucket-local lookup source that opens every state file and PK index once.
///
/// A keyed refresh reads one bucket over many contribution batches.  The
/// ordinary reader path builds a new scan and merge plan for every batch, and
/// the locator re-opens each file's mmap index.  This source keeps the opened
/// Vortex/Parquet handle and the mmapped index alive for the whole bucket, so
/// a key batch only performs the index lookup and the row fetch.
///
/// Keys must arrive sorted by the lookup key.  The per-file index cursor then
/// walks each file's sorted index once instead of running a binary search per
/// key.  Each file's fetched rows are emitted in table primary-key order, which
/// is the order the downstream merge consumes regardless of which columns are
/// used for the lookup.
pub struct LookupSource {
    files: Vec<LookupFile>,
    /// Table primary-key columns; fetched batches are restored to this order
    /// when the lookup key differs from the file's physical row order.
    sort_columns: Vec<String>,
    memory_pool: Arc<dyn MemoryPool>,
}

struct LookupFile {
    entry: Arc<CachedFile>,
    location: StorePath,
    projected_schema: SchemaRef,
    projection_names: Vec<String>,
    cursor: IndexCursor,
}

impl LookupSource {
    /// Open all files of one partition group and build/load their PK indexes.
    ///
    /// `Ok(None)` means the locator is unavailable (no local cache, an
    /// unsupported format or column type, or a file whose index cannot be
    /// built) and the caller falls back to the regular reader path.  `Err`
    /// means a data file could not be read; that is a real query error and
    /// must not be disguised as a fallback.
    pub async fn open(
        state: &dyn Session,
        configs: &[FileScanConfig],
        columns: &[String],
        types: &[DataType],
        table_schema: &SchemaRef,
        primary_keys: &[String],
        defaults: &HashMap<String, String>,
    ) -> crate::Result<Option<Self>> {
        let memory_pool = state.runtime_env().memory_pool.clone();
        if !pk_index_cache_enabled() {
            return Ok(None);
        }
        if configs.is_empty() {
            return Ok(Some(Self {
                files: Vec::new(),
                sort_columns: primary_keys.to_vec(),
                memory_pool,
            }));
        }
        let mut session: Option<VortexSession> = None;
        let mut files = Vec::with_capacity(configs.len());
        for config in configs {
            let Some((location, format)) = single_data_file(config) else {
                return Ok(None);
            };
            let Some((file_schema, projection_names)) = projected_file_schema(config)
            else {
                return Ok(None);
            };
            let projected_schema = lookup_projected_schema(&file_schema, table_schema);
            let Ok(store) = state.runtime_env().object_store(&config.object_store_url)
            else {
                return Ok(None);
            };
            let Some(entry) = get_or_load_file(
                store,
                None,
                location.clone(),
                format,
                columns,
                types,
                defaults,
                &mut session,
            )
            .await?
            else {
                return Ok(None);
            };
            files.push(LookupFile {
                entry,
                location,
                projected_schema,
                projection_names,
                cursor: IndexCursor::default(),
            });
        }
        debug!(files = files.len(), "opened persistent pk lookup source");
        Ok(Some(Self {
            files,
            sort_columns: primary_keys.to_vec(),
            memory_pool,
        }))
    }

    /// Number of files held by this source (one per state data file).
    pub fn file_count(&self) -> usize {
        self.files.len()
    }

    /// Resolve one sorted key batch in every open file.
    ///
    /// `keys` must be sorted and use the same key layout the indexes were
    /// built for.  Every file gets one result entry, in file order, even when
    /// it has no matching rows, so merge inputs stay aligned with
    /// [`LakeSoulIOConfig::files_slice`](crate::config::LakeSoulIOConfig::files_slice).
    ///
    /// `Err` means a state file could not be read or the fetched rows did not
    /// fit the task memory pool.  That is a query error, not a reason to fall
    /// back to the reader path.
    pub async fn lookup_batch(
        &mut self,
        keys: &[IndexKey],
    ) -> DFResult<Vec<LookupFileBatch>> {
        // Consecutive duplicate contribution keys produce the same state
        // rows; the exact join still matches every contribution row.
        let mut encoded: Vec<&[u8]> = Vec::with_capacity(keys.len());
        for key in keys {
            let bytes = key.as_bytes();
            if encoded.last().is_none_or(|last| *last != bytes) {
                encoded.push(bytes);
            }
        }
        let sort_columns = self.sort_columns.clone();
        let mut output = Vec::with_capacity(self.files.len());
        for (file_index, file) in self.files.iter_mut().enumerate() {
            let row_scratch =
                MemoryConsumer::new(format!("LakeSoulPkLookupRows[{}]", file.location))
                    .with_can_spill(false)
                    .register(&self.memory_pool);
            let mut indices = file.entry.index.rows_with_prefixes_from(
                &encoded,
                &mut file.cursor,
                &row_scratch,
            )?;
            if indices.is_empty() {
                output.push(LookupFileBatch {
                    file_index,
                    schema: Arc::clone(&file.projected_schema),
                    batches: Vec::new(),
                });
                continue;
            }
            // A row-id index returns data rows in key order, which is not
            // ascending across sorted runs.  Both take paths require strictly
            // increasing row ids; key order is restored after the fetch.
            indices.sort_unstable();
            indices.dedup();
            // The fetched batches are charged through their Arrow buffers, so
            // a batch retained by the caller keeps its bytes reserved.  The
            // row-copy scratch is released when the take returns.
            let batch_reservation = MemoryConsumer::new(format!(
                "LakeSoulPkLookupBatches[{}]",
                file.location
            ))
            .with_can_spill(false)
            .register(&self.memory_pool);
            let ledger = MergeMemory::new(batch_reservation);
            let batches = match &file.entry.source {
                FileSource::Vortex {
                    file: vortex,
                    session,
                } => {
                    take_rows(
                        vortex,
                        &file.location,
                        session,
                        &indices,
                        &file.projected_schema,
                        &file.projection_names,
                        &ledger,
                        &row_scratch,
                    )
                    .await
                }
                FileSource::Parquet {
                    store,
                    location,
                    size,
                } => {
                    take_rows_parquet(
                        store,
                        &file.entry.namespace.token(),
                        location,
                        *size,
                        &indices,
                        &file.projected_schema,
                        &file.projection_names,
                        &ledger,
                        &row_scratch,
                    )
                    .await
                }
            }
            .map_err(locator_error)?;
            let batches = if file.entry.index.has_row_ids() {
                // Row id order is physical file order; restore the table
                // primary-key order the merge expects, not the lookup-key order
                // (a non-PK join key is not sorted the same way in the file).
                sort_batches_by_key(
                    batches,
                    &sort_columns,
                    &file.projected_schema,
                    &ledger,
                    &row_scratch,
                )
                .map_err(locator_error)?
            } else {
                batches
            };
            output.push(LookupFileBatch {
                file_index,
                schema: Arc::clone(&file.projected_schema),
                batches,
            });
        }
        Ok(output)
    }

    /// Turn this opened source into a reusable template.
    ///
    /// The template keeps the opened file/index handles but no cursors, so
    /// each execution stream can instantiate its own `LookupSource` without
    /// re-opening files or rebuilding the per-file index metadata.
    pub fn into_template(self) -> LookupSourceTemplate {
        LookupSourceTemplate {
            files: self.files,
            sort_columns: self.sort_columns,
        }
    }
}

/// Reusable opened handles for one bucket's lookup files.
pub struct LookupSourceTemplate {
    files: Vec<LookupFile>,
    sort_columns: Vec<String>,
}

impl LookupSourceTemplate {
    /// Shared index-cache files whose mmap handles this template retains.
    ///
    /// Evicting an entry from the index disk cache unlinks its file, but the
    /// mapping keeps the storage alive until every template holding it is
    /// dropped.  Callers caching templates should invalidate them when one of
    /// these paths is evicted.
    pub fn cached_index_paths(&self) -> Vec<PathBuf> {
        self.files
            .iter()
            .filter_map(|file| file.entry.index_path.clone())
            .collect()
    }

    /// Instantiate a fresh lookup source with empty per-file cursors.
    pub fn instantiate(&self, memory_pool: Arc<dyn MemoryPool>) -> LookupSource {
        let files = self
            .files
            .iter()
            .map(|file| LookupFile {
                entry: Arc::clone(&file.entry),
                location: file.location.clone(),
                projected_schema: Arc::clone(&file.projected_schema),
                projection_names: file.projection_names.clone(),
                cursor: IndexCursor::default(),
            })
            .collect();
        LookupSource {
            files,
            sort_columns: self.sort_columns.clone(),
            memory_pool,
        }
    }
}

/// Restore primary-key order for a file whose index stores explicit row ids.
///
/// `take_rows` fetches in ascending file row order; a file with several
/// sorted runs therefore returns rows in physical order, not in table
/// primary-key order.  The per-file stream must stay sorted by primary key
/// for the LakeSoul merge, which may differ from the lookup key.
fn sort_batches_by_key(
    batches: Vec<RecordBatch>,
    key_columns: &[String],
    schema: &SchemaRef,
    ledger: &MergeMemory,
    scratch: &MemoryReservation,
) -> crate::Result<Vec<RecordBatch>> {
    if batches.is_empty() {
        return Ok(batches);
    }
    // Concatenation and lexsort allocate temporary buffers before the retained
    // result is charged through its Arrow owners.
    let sort_scratch = scratch.new_empty();
    let input_bytes = batches
        .iter()
        .map(RecordBatch::get_array_memory_size)
        .sum::<usize>();
    let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    sort_scratch
        .try_grow(
            input_bytes
                .saturating_add(rows.saturating_mul(2 * std::mem::size_of::<usize>())),
        )
        .map_err(|error| rootcause::report!(error))?;
    let batch = arrow::compute::concat_batches(schema, &batches)
        .map_err(|error| rootcause::report!("concat lookup rows: {error}"))?;
    let keys = key_columns
        .iter()
        .map(|column| {
            let index = batch.schema().index_of(column).map_err(|_| {
                rootcause::report!("key column {column} is missing from lookup output")
            })?;
            Ok(SortColumn {
                values: Arc::clone(batch.column(index)),
                options: None,
            })
        })
        .collect::<crate::Result<Vec<_>>>()?;
    let indices = lexsort_to_indices(&keys, None)
        .map_err(|error| rootcause::report!("sort lookup rows by key: {error}"))?;
    let columns = batch
        .columns()
        .iter()
        .map(|column| -> crate::Result<_> {
            let sorted = take(column.as_ref(), &indices, None).map_err(|error| {
                rootcause::report!("take sorted lookup rows: {error}")
            })?;
            Ok(ledger
                .track_array(&sorted)
                .map_err(|error| rootcause::report!(error))?)
        })
        .collect::<crate::Result<Vec<_>>>()?;
    Ok(vec![
        RecordBatch::try_new(schema.clone(), columns)
            .map_err(|error| rootcause::report!("rebuild sorted lookup rows: {error}"))?,
    ])
}

/// Use the table schema's field (type and nullability) when it matches the
/// file field, so merge inputs keep the declared contract across schema
/// evolution.  A genuine type drift keeps the file type and is left to the
/// regular merge coercion.
fn lookup_projected_schema(
    file_schema: &SchemaRef,
    table_schema: &SchemaRef,
) -> SchemaRef {
    let fields = file_schema
        .fields()
        .iter()
        .map(|field| match table_schema.field_with_name(field.name()) {
            Ok(table) if table.data_type() == field.data_type() => {
                Arc::new(table.clone())
            }
            _ => Arc::clone(field),
        })
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

/// A finite candidate set on a prefix of a table's primary keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyConstraint {
    /// The pinned prefix of the primary keys, in key order.
    pub columns: Vec<String>,
    /// The candidate composite values of that prefix.
    pub values: Vec<Key>,
}

impl KeyConstraint {
    /// The candidates of a single integer column, for statistics pruning.
    fn single_column_ints(&self) -> Option<Vec<i64>> {
        if self.columns.len() != 1 {
            return None;
        }
        self.values
            .iter()
            .map(|value| value.first()?.single_int())
            .collect()
    }
}

/// Extract a finite candidate set from logical filters.
///
/// The candidate set is always a superset of the rows matching the full
/// filter, which is what row-level pruning needs (the caller keeps applying
/// the real filter above the scan).  Only prefixes of the primary keys are
/// considered: payload predicates cannot be pushed into a merge-on-read scan,
/// because dropping a row could drop the latest version of a wanted key.
///
/// `pk = literal`, `pk IN (literals)` and `pk = a OR pk = b` are recognised
/// per column (all `OR` branches must constrain the same column), conjuncts
/// are intersected and the longest prefix with a finite set on every column is
/// used (the cross product is capped at [`MAX_PK_CANDIDATES`]).  Returns
/// `None` when no prefix can be constrained.
pub fn extract_key_constraints(
    filters: &[Expr],
    primary_keys: &[(String, DataType)],
) -> Option<KeyConstraint> {
    extract_key_constraints_with_cap(filters, primary_keys, MAX_PK_CANDIDATES)
}

/// [`extract_key_constraints`] with an explicit candidate cap.
///
/// The cap bounds the cross product of the prefix columns; a refresh with a
/// large change ratio passes a bigger one (its candidate set is the change
/// ratio times the view size, not a point lookup).
pub fn extract_key_constraints_with_cap(
    filters: &[Expr],
    primary_keys: &[(String, DataType)],
    max_candidates: usize,
) -> Option<KeyConstraint> {
    if primary_keys.is_empty() {
        return None;
    }
    let mut sets = Vec::with_capacity(primary_keys.len());
    for (column, data_type) in primary_keys {
        sets.push(finite_key_set(filters, column, data_type));
    }
    let mut prefix_len = 0;
    for set in &sets {
        if set.is_none() {
            break;
        }
        prefix_len += 1;
    }
    if prefix_len == 0 {
        return None;
    }
    let mut values: Vec<Key> = vec![SmallVec::new()];
    for set in &sets[..prefix_len] {
        let set = set.as_ref().expect("prefix sets are finite");
        // Check the cross product *before* materializing it.  Building the
        // product first made a composite-key IN list with 10k values per
        // column allocate 10^12 candidates before the cap rejected it.
        let product = values.len().saturating_mul(set.len());
        if product > max_candidates {
            return None;
        }
        let mut next = Vec::with_capacity(product);
        for prefix in &values {
            for value in set {
                let mut candidate = prefix.clone();
                candidate.push(value.clone());
                next.push(candidate);
            }
        }
        values = next;
    }
    if values.is_empty() {
        return None;
    }
    Some(KeyConstraint {
        columns: primary_keys[..prefix_len]
            .iter()
            .map(|(column, _)| column.clone())
            .collect(),
        values,
    })
}

/// A finite value set of one column carried by the filters, or `None` when no
/// conjunct constrains the column to a finite set of its own type.
fn finite_key_set(
    filters: &[Expr],
    column: &str,
    data_type: &DataType,
) -> Option<HashSet<KeyValue>> {
    let mut acc: Option<HashSet<KeyValue>> = None;
    for filter in filters {
        let Some(set) = finite_column_set(filter, column, data_type) else {
            continue;
        };
        acc = Some(match acc {
            None => set,
            Some(previous) => previous.intersection(&set).cloned().collect(),
        });
        if acc.as_ref().is_some_and(|set| set.is_empty()) {
            return None;
        }
    }
    acc
}

/// A finite value set carried by a single expression, or `None` when the
/// expression is not a finite constraint on `column` with matching types.
fn finite_column_set(
    expr: &Expr,
    column: &str,
    data_type: &DataType,
) -> Option<HashSet<KeyValue>> {
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            let value = match (binary.left.as_ref(), binary.right.as_ref()) {
                (Expr::Column(col), literal) if col.name == column => {
                    literal_to_key(literal, data_type)
                }
                (literal, Expr::Column(col)) if col.name == column => {
                    literal_to_key(literal, data_type)
                }
                _ => None,
            }?;
            Some(HashSet::from([value]))
        }
        Expr::InList(in_list) if !in_list.negated => {
            let Expr::Column(col) = in_list.expr.as_ref() else {
                return None;
            };
            if col.name != column {
                return None;
            }
            in_list
                .list
                .iter()
                .map(|literal| literal_to_key(literal, data_type))
                .collect::<Option<HashSet<_>>>()
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Or => {
            let left = finite_column_set(&binary.left, column, data_type)?;
            let right = finite_column_set(&binary.right, column, data_type)?;
            Some(left.union(&right).cloned().collect())
        }
        _ => None,
    }
}

fn literal_to_key(expr: &Expr, data_type: &DataType) -> Option<KeyValue> {
    match expr {
        Expr::Literal(scalar, _) => scalar_to_key(scalar, data_type),
        _ => None,
    }
}

/// The scalar as a key of a column with `data_type`, or `None` when the
/// families do not match (a mismatch is ignored so the candidate set stays a
/// superset).
fn scalar_to_key(scalar: &ScalarValue, data_type: &DataType) -> Option<KeyValue> {
    let signed = match scalar {
        ScalarValue::Int8(Some(value)) => Some(i64::from(*value)),
        ScalarValue::Int16(Some(value)) => Some(i64::from(*value)),
        ScalarValue::Int32(Some(value)) => Some(i64::from(*value)),
        ScalarValue::Int64(Some(value)) => Some(*value),
        _ => None,
    };
    if let Some(value) = signed {
        return matches!(
            data_type,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        )
        .then_some(KeyValue::Int(value));
    }
    let unsigned = match scalar {
        ScalarValue::UInt8(Some(value)) => Some(u64::from(*value)),
        ScalarValue::UInt16(Some(value)) => Some(u64::from(*value)),
        ScalarValue::UInt32(Some(value)) => Some(u64::from(*value)),
        ScalarValue::UInt64(Some(value)) => Some(*value),
        _ => None,
    };
    if let Some(value) = unsigned {
        return matches!(
            data_type,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        )
        .then_some(KeyValue::UInt(value));
    }
    let text = match scalar {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => Some(value.as_str()),
        _ => None,
    };
    if let Some(value) = text {
        return matches!(
            data_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
        .then(|| KeyValue::Utf8(value.into()));
    }
    let blob = match scalar {
        ScalarValue::Binary(Some(value))
        | ScalarValue::LargeBinary(Some(value))
        | ScalarValue::BinaryView(Some(value)) => Some(value.as_slice()),
        _ => None,
    };
    if let Some(value) = blob {
        return matches!(
            data_type,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
        .then(|| KeyValue::Binary(value.into()));
    }
    match (scalar, data_type) {
        (ScalarValue::Boolean(Some(value)), DataType::Boolean) => {
            Some(KeyValue::Bool(*value))
        }
        (ScalarValue::Float32(Some(value)), DataType::Float32) => {
            Some(KeyValue::Float(normalize_f64(f64::from(*value))))
        }
        (ScalarValue::Float64(Some(value)), DataType::Float64) => {
            Some(KeyValue::Float(normalize_f64(*value)))
        }
        (ScalarValue::FixedSizeBinary(_, Some(value)), DataType::FixedSizeBinary(_)) => {
            Some(KeyValue::Binary(value.as_slice().into()))
        }
        (ScalarValue::Date32(Some(value)), DataType::Date32) => {
            Some(KeyValue::Int(i64::from(*value)))
        }
        (ScalarValue::Date64(Some(value)), DataType::Date64) => {
            Some(KeyValue::Int(*value))
        }
        (ScalarValue::Time32Second(Some(value)), DataType::Time32(TimeUnit::Second)) => {
            Some(KeyValue::Int(i64::from(*value)))
        }
        (
            ScalarValue::Time32Millisecond(Some(value)),
            DataType::Time32(TimeUnit::Millisecond),
        ) => Some(KeyValue::Int(i64::from(*value))),
        (
            ScalarValue::Time64Microsecond(Some(value)),
            DataType::Time64(TimeUnit::Microsecond),
        ) => Some(KeyValue::Int(*value)),
        (
            ScalarValue::Time64Nanosecond(Some(value)),
            DataType::Time64(TimeUnit::Nanosecond),
        ) => Some(KeyValue::Int(*value)),
        (
            ScalarValue::TimestampSecond(Some(value), _),
            DataType::Timestamp(TimeUnit::Second, _),
        ) => Some(KeyValue::Int(*value)),
        (
            ScalarValue::TimestampMillisecond(Some(value), _),
            DataType::Timestamp(TimeUnit::Millisecond, _),
        ) => Some(KeyValue::Int(*value)),
        (
            ScalarValue::TimestampMicrosecond(Some(value), _),
            DataType::Timestamp(TimeUnit::Microsecond, _),
        ) => Some(KeyValue::Int(*value)),
        (
            ScalarValue::TimestampNanosecond(Some(value), _),
            DataType::Timestamp(TimeUnit::Nanosecond, _),
        ) => Some(KeyValue::Int(*value)),
        (
            ScalarValue::DurationSecond(Some(value)),
            DataType::Duration(TimeUnit::Second),
        ) => Some(KeyValue::Int(*value)),
        (
            ScalarValue::DurationMillisecond(Some(value)),
            DataType::Duration(TimeUnit::Millisecond),
        ) => Some(KeyValue::Int(*value)),
        (
            ScalarValue::DurationMicrosecond(Some(value)),
            DataType::Duration(TimeUnit::Microsecond),
        ) => Some(KeyValue::Int(*value)),
        (
            ScalarValue::DurationNanosecond(Some(value)),
            DataType::Duration(TimeUnit::Nanosecond),
        ) => Some(KeyValue::Int(*value)),
        (
            ScalarValue::Decimal128(Some(value), _, scalar_scale),
            DataType::Decimal128(_, column_scale),
        ) if scalar_scale == column_scale => Some(KeyValue::Decimal(*value)),
        _ => None,
    }
}

/// Canonicalise a float so `0.0 == -0.0` and every NaN maps to one bit pattern.
fn normalize_f64(value: f64) -> u64 {
    if value == 0.0 {
        0.0f64.to_bits()
    } else if value.is_nan() {
        f64::NAN.to_bits()
    } else {
        value.to_bits()
    }
}

/// Whether the key column type can be encoded with `arrow-row` and addressed
/// by the typeless candidate extraction.
fn key_type_supported(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Duration(_)
            | DataType::Decimal128(_, _)
    )
}

/// A candidate key value as a `ScalarValue` of the column's type, so all
/// candidates of one query can be encoded in a single row-converter batch.
fn key_to_scalar(value: &KeyValue, data_type: &DataType) -> Option<ScalarValue> {
    let scalar = match (value, data_type) {
        (KeyValue::Bool(value), DataType::Boolean) => ScalarValue::Boolean(Some(*value)),
        (KeyValue::Int(value), DataType::Int8) => ScalarValue::Int8(Some(*value as i8)),
        (KeyValue::Int(value), DataType::Int16) => {
            ScalarValue::Int16(Some(*value as i16))
        }
        (KeyValue::Int(value), DataType::Int32) => {
            ScalarValue::Int32(Some(*value as i32))
        }
        (KeyValue::Int(value), DataType::Int64) => ScalarValue::Int64(Some(*value)),
        (KeyValue::UInt(value), DataType::UInt8) => {
            ScalarValue::UInt8(Some(*value as u8))
        }
        (KeyValue::UInt(value), DataType::UInt16) => {
            ScalarValue::UInt16(Some(*value as u16))
        }
        (KeyValue::UInt(value), DataType::UInt32) => {
            ScalarValue::UInt32(Some(*value as u32))
        }
        (KeyValue::UInt(value), DataType::UInt64) => ScalarValue::UInt64(Some(*value)),
        (KeyValue::Float(bits), DataType::Float32) => {
            ScalarValue::Float32(Some(f64::from_bits(*bits) as f32))
        }
        (KeyValue::Float(bits), DataType::Float64) => {
            ScalarValue::Float64(Some(f64::from_bits(*bits)))
        }
        (KeyValue::Utf8(value), DataType::Utf8) => {
            ScalarValue::Utf8(Some(value.to_string()))
        }
        (KeyValue::Utf8(value), DataType::LargeUtf8) => {
            ScalarValue::LargeUtf8(Some(value.to_string()))
        }
        (KeyValue::Utf8(value), DataType::Utf8View) => {
            ScalarValue::Utf8View(Some(value.to_string()))
        }
        (KeyValue::Binary(value), DataType::Binary) => {
            ScalarValue::Binary(Some(value.to_vec()))
        }
        (KeyValue::Binary(value), DataType::LargeBinary) => {
            ScalarValue::LargeBinary(Some(value.to_vec()))
        }
        (KeyValue::Binary(value), DataType::BinaryView) => {
            ScalarValue::BinaryView(Some(value.to_vec()))
        }
        (KeyValue::Binary(value), DataType::FixedSizeBinary(size)) => {
            ScalarValue::FixedSizeBinary(*size, Some(value.to_vec()))
        }
        (KeyValue::Int(value), DataType::Date32) => {
            ScalarValue::Date32(Some(*value as i32))
        }
        (KeyValue::Int(value), DataType::Date64) => ScalarValue::Date64(Some(*value)),
        (KeyValue::Int(value), DataType::Time32(TimeUnit::Second)) => {
            ScalarValue::Time32Second(Some(*value as i32))
        }
        (KeyValue::Int(value), DataType::Time32(TimeUnit::Millisecond)) => {
            ScalarValue::Time32Millisecond(Some(*value as i32))
        }
        (KeyValue::Int(value), DataType::Time64(TimeUnit::Microsecond)) => {
            ScalarValue::Time64Microsecond(Some(*value))
        }
        (KeyValue::Int(value), DataType::Time64(TimeUnit::Nanosecond)) => {
            ScalarValue::Time64Nanosecond(Some(*value))
        }
        (KeyValue::Int(value), DataType::Timestamp(TimeUnit::Second, timezone)) => {
            ScalarValue::TimestampSecond(Some(*value), timezone.clone())
        }
        (KeyValue::Int(value), DataType::Timestamp(TimeUnit::Millisecond, timezone)) => {
            ScalarValue::TimestampMillisecond(Some(*value), timezone.clone())
        }
        (KeyValue::Int(value), DataType::Timestamp(TimeUnit::Microsecond, timezone)) => {
            ScalarValue::TimestampMicrosecond(Some(*value), timezone.clone())
        }
        (KeyValue::Int(value), DataType::Timestamp(TimeUnit::Nanosecond, timezone)) => {
            ScalarValue::TimestampNanosecond(Some(*value), timezone.clone())
        }
        (KeyValue::Int(value), DataType::Duration(TimeUnit::Second)) => {
            ScalarValue::DurationSecond(Some(*value))
        }
        (KeyValue::Int(value), DataType::Duration(TimeUnit::Millisecond)) => {
            ScalarValue::DurationMillisecond(Some(*value))
        }
        (KeyValue::Int(value), DataType::Duration(TimeUnit::Microsecond)) => {
            ScalarValue::DurationMicrosecond(Some(*value))
        }
        (KeyValue::Int(value), DataType::Duration(TimeUnit::Nanosecond)) => {
            ScalarValue::DurationNanosecond(Some(*value))
        }
        (KeyValue::Decimal(value), DataType::Decimal128(precision, scale)) => {
            ScalarValue::Decimal128(Some(*value), *precision, *scale)
        }
        _ => return None,
    };
    Some(scalar)
}

/// Encode candidate composite keys into Arrow arrays matching `types`.
fn key_values_to_arrays(values: &[Key], types: &[DataType]) -> Option<Vec<ArrayRef>> {
    let mut arrays = Vec::with_capacity(types.len());
    for (index, data_type) in types.iter().enumerate() {
        let scalars = values
            .iter()
            .map(|key| key_to_scalar(key.get(index)?, data_type))
            .collect::<Option<Vec<_>>>()?;
        arrays.push(ScalarValue::iter_to_array(scalars).ok()?);
    }
    Some(arrays)
}

/// The single-integer candidates of a primary-key filter (compatibility
/// wrapper around [`extract_key_constraints`]).
pub fn extract_pk_candidates(
    filters: &[Expr],
    pk_column: &str,
    pk_type: &DataType,
) -> Option<Vec<i64>> {
    let constraint =
        extract_key_constraints(filters, &[(pk_column.to_string(), pk_type.clone())])?;
    constraint
        .values
        .iter()
        .map(|value| value.first()?.single_int())
        .collect()
}

/// The exact/inexact value of a statistics precision, when it is an integer.
fn precision_to_i64(precision: &Precision<ScalarValue>) -> Option<i64> {
    match precision {
        Precision::Exact(value) | Precision::Inexact(value) => match value {
            ScalarValue::Int8(Some(value)) => Some(i64::from(*value)),
            ScalarValue::Int16(Some(value)) => Some(i64::from(*value)),
            ScalarValue::Int32(Some(value)) => Some(i64::from(*value)),
            ScalarValue::Int64(Some(value)) => Some(*value),
            ScalarValue::UInt8(Some(value)) => Some(i64::from(*value)),
            ScalarValue::UInt16(Some(value)) => Some(i64::from(*value)),
            ScalarValue::UInt32(Some(value)) => Some(i64::from(*value)),
            ScalarValue::UInt64(Some(value)) => i64::try_from(*value).ok(),
            _ => None,
        },
        Precision::Absent => None,
    }
}

/// pk min/max of one flattened file config, when statistics are available.
fn pk_min_max(config: &FileScanConfig, pk_column: &str) -> Option<(i64, i64)> {
    let table_schema = config.file_source.table_schema().table_schema();
    let index = table_schema.index_of(pk_column).ok()?;
    let statistics = config.file_groups.first()?.file_statistics(None)?;
    let column = statistics.column_statistics.get(index)?;
    let min = precision_to_i64(&column.min_value)?;
    let max = precision_to_i64(&column.max_value)?;
    Some((min, max))
}

/// The vortex handle of one file, opened once per process.
///
/// An open error is a real data-file read failure: the caller propagates it
/// instead of treating the locator as not applicable, so a missing or corrupt
/// file never silently turns into a full scan.
async fn get_vortex_file(
    store: Arc<dyn ObjectStore>,
    location: &StorePath,
    session: &VortexSession,
) -> crate::Result<Arc<VortexFile>> {
    let namespace = store_cache_namespace(&store);
    let path = location.clone();
    let key = format!("{}:{}", namespace.token(), path.as_ref());
    let session = session.clone();
    VORTEX_FILES
        .try_get_with(key, async move {
            let _permit = acquire_metadata_fetch_permit()
                .await
                .map_err(|error| error.to_string())?;
            let read_at = Arc::new(ObjectStoreReadAt::new_with_allocator(
                namespace.store(),
                path.clone(),
                session.handle(),
                session.allocator(),
            ));
            session
                .open_options()
                .open_read(read_at)
                .await
                .map(|file| {
                    Arc::new(CachedVortexFile {
                        file: Arc::new(file),
                        _namespace: namespace,
                    })
                })
                .map_err(|error| error.to_string())
        })
        .await
        .map(|cached| Arc::clone(&cached.file))
        .map_err(|error| {
            rootcause::report!("failed to open vortex data file {location}: {error}")
        })
}

/// Identifier of one key layout: the pinned columns, their types and the row
/// encoding version.  Used as the disk-cache `kind` and stored in the index
/// header, so a name-hash collision is detected instead of misread.
///
/// Delegates to [`crate::index::key::key_layout_kind`], which is also what
/// the secondary indexes store in their headers: keys produced by an index
/// build can only be looked up here when both sides agree on the layout.
fn index_kind(columns: &[String], types: &[DataType]) -> String {
    crate::index::key::key_layout_kind(columns, types)
}

/// Cache kind of a lookup index that includes range-partition constants.
///
/// Range partition columns are not stored in the data file, so a key that
/// contains one is indexed by injecting the group's constant.  Different
/// partition values therefore need different index entries even though the
/// key layout is identical.
fn lookup_index_kind(
    columns: &[String],
    types: &[DataType],
    defaults: &HashMap<String, String>,
) -> String {
    let base = index_kind(columns, types);
    if !columns.iter().any(|column| defaults.contains_key(column)) {
        return base;
    }
    let suffix = columns
        .iter()
        .filter_map(|column| {
            defaults
                .get(column)
                .map(|value| format!("{column}={value}"))
        })
        .collect::<Vec<_>>()
        .join(",");
    format!("{base}#defaults:{suffix}")
}

fn index_kind_hash(kind: &str) -> u64 {
    use std::hash::{Hash, Hasher};

    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    kind.hash(&mut hasher);
    hasher.finish()
}

/// Fingerprint of the data file the index belongs to, stored in the header so
/// a name-hash collision can never serve one file's index for another.
///
/// Only unit tests that build an index by hand still use the plain variant;
/// the production paths include the object store's namespace (see
/// [`namespaced_index_source_hash`]) in the fingerprint.
#[cfg(test)]
fn index_source_hash(location: &StorePath) -> u64 {
    use std::hash::{Hash, Hasher};

    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    location.as_ref().hash(&mut hasher);
    hasher.finish()
}

/// Fingerprint of the data file the index belongs to, plus the object store
/// that holds it, stored in the index header.
///
/// Two object stores commonly serve the same relative path (different buckets
/// or endpoints, or two in-memory stores); a fingerprint that only hashed the
/// path would let one store's mmapped key index or decoded-block cache answer
/// a read for the other.  The store namespace is allocated from the store's
/// `Arc` identity and dies with it, so the fingerprint cannot go stale while
/// the entry is alive.
fn namespaced_index_source_hash(
    namespace: &StoreCacheNamespace,
    location: &StorePath,
) -> u64 {
    use std::hash::{Hash, Hasher};

    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    namespace.token().hash(&mut hasher);
    location.as_ref().hash(&mut hasher);
    hasher.finish()
}

/// A failure while building one file's key index.
///
/// The locator is an optimization, so a file that cannot be indexed still has
/// to fall back to the regular scan.  A file that cannot be *read* is a real
/// query error, however, and must not be disguised as such a fallback.
#[derive(Debug)]
enum BuildError {
    /// The data file was read, but its keys/layout cannot be indexed.
    NotApplicable(rootcause::Report),
    /// Reading the data file failed: missing, corrupt or I/O error.
    Read(rootcause::Report),
}

type BuildResult<T> = std::result::Result<T, BuildError>;

/// Open the format-specific handle needed by the take path.
async fn open_file_source(
    io_store: Arc<dyn ObjectStore>,
    location: &StorePath,
    format: PhysicalFormat,
    session: &mut Option<VortexSession>,
) -> crate::Result<Option<FileSource>> {
    match format {
        PhysicalFormat::Vortex => {
            let session = vortex_session(session);
            let file = get_vortex_file(io_store, location, &session).await?;
            Ok(Some(FileSource::Vortex { file, session }))
        }
        PhysicalFormat::Parquet => {
            let _permit = acquire_metadata_fetch_permit()
                .await
                .map_err(|error| rootcause::report!(error))?;
            let size = io_store
                .head(location)
                .await
                .map_err(|error| {
                    rootcause::report!(
                        "failed to read metadata of parquet data file {location}: {error}"
                    )
                })?
                .size;
            Ok(Some(FileSource::Parquet {
                store: io_store,
                location: location.clone(),
                size,
            }))
        }
        _ => Ok(None),
    }
}

/// Load (or build once) the mmapped key index and vortex handle of one file.
///
/// `Ok(None)` means the file cannot be indexed (unsorted keys, unsupported
/// types, over the cache budget, ...) and the caller scans it normally.  `Err`
/// means the data file itself could not be read.
/// `store` owns the cache identity of the entry.  `io_store`, when given, is
/// the handle used for the data-file reads themselves (the raw inner store of a
/// read-through cache); the key index build, the opened file handle and every
/// later block read go through it, while the namespace, index fingerprint and
/// on-disk cache keys stay derived from `store`.
async fn get_or_load_file(
    store: Arc<dyn ObjectStore>,
    io_store: Option<Arc<dyn ObjectStore>>,
    location: StorePath,
    format: PhysicalFormat,
    columns: &[String],
    types: &[DataType],
    defaults: &HashMap<String, String>,
    session: &mut Option<VortexSession>,
) -> crate::Result<Option<Arc<CachedFile>>> {
    let index_cache = index_disk::global();
    if !index_cache.enabled() {
        return Ok(None);
    }
    let io_store = io_store.unwrap_or_else(|| Arc::clone(&store));
    let namespace = store_cache_namespace_identified(&store);
    let base_kind = lookup_index_kind(columns, types, defaults);
    // The store namespace is part of the cache kind, the index fingerprint and
    // the on-disk location: two stores serving the same relative path must not
    // read each other's key index or decoded blocks.
    let kind = format!("{base_kind}#store:{}", namespace.token());
    let kind_hash = index_kind_hash(&kind);
    let source_hash = namespaced_index_source_hash(&namespace, &location);
    let disk_location = namespace.path(&location);
    let index_started = std::time::Instant::now();
    let rejected_key = format!("{disk_location}#{kind}");
    if REJECTED.get(&rejected_key).await.is_some() {
        return Ok(None);
    }

    let index_key = pk_index_key(&disk_location, &kind);
    let Some(index_path) =
        index_cache.path_for(index_disk::PK_NAMESPACE, &index_key, "idx")
    else {
        return Ok(None);
    };
    if let Some((_, _, index)) = lookup_pk_index(&index_path, kind_hash, source_hash) {
        let Some(source) =
            open_file_source(Arc::clone(&io_store), &location, format, session).await?
        else {
            return Ok(None);
        };
        HITS.fetch_add(1, AtomicOrdering::Relaxed);
        tracing::debug!(
            location = %location,
            elapsed_ms = index_started.elapsed().as_millis() as u64,
            "pk index cache hit"
        );
        return Ok(Some(Arc::new(CachedFile {
            index: Arc::new(index),
            source,
            namespace: Arc::clone(&namespace),
            index_path: Some(index_path),
        })));
    }

    // All callers that miss the cache for this file/key build it one at a
    // time; later callers observe the inserted entry instead of repeating the
    // scan and write.
    let build_lock = index_build_lock(&rejected_key);
    let _build_guard = build_lock.lock().await;
    if REJECTED.get(&rejected_key).await.is_some() {
        return Ok(None);
    }
    if let Some((_, _, index)) = lookup_pk_index(&index_path, kind_hash, source_hash) {
        let Some(source) =
            open_file_source(Arc::clone(&io_store), &location, format, session).await?
        else {
            return Ok(None);
        };
        HITS.fetch_add(1, AtomicOrdering::Relaxed);
        tracing::debug!(
            location = %location,
            built = false,
            elapsed_ms = index_started.elapsed().as_millis() as u64,
            "pk index loaded"
        );
        return Ok(Some(Arc::new(CachedFile {
            index: Arc::new(index),
            source,
            namespace: Arc::clone(&namespace),
            index_path: Some(index_path),
        })));
    }

    let Some(source) =
        open_file_source(Arc::clone(&io_store), &location, format, session).await?
    else {
        return Ok(None);
    };
    let max_bytes = (index_cache.capacity() / MAX_INDEX_CACHE_RATIO).max(1);
    let Some(temp) = index_cache.temporary_path(index_disk::PK_NAMESPACE) else {
        return Ok(None);
    };
    #[cfg(test)]
    record_test_index_build(&location);
    let built = match &source {
        FileSource::Vortex { file, session } => {
            build_index_file(
                file,
                &location,
                columns,
                types,
                defaults,
                session,
                &temp,
                kind_hash,
                source_hash,
                max_bytes,
            )
            .await
        }
        FileSource::Parquet {
            store,
            location: parquet_location,
            ..
        } => {
            build_parquet_index_file(
                store,
                parquet_location,
                columns,
                types,
                defaults,
                &temp,
                kind_hash,
                source_hash,
                max_bytes,
            )
            .await
        }
    };
    let _built_size = match built {
        Ok(size) => size,
        Err(BuildError::NotApplicable(error)) => {
            let _ = std::fs::remove_file(&temp);
            warn!("cannot index {location}: {error}");
            REJECTED.insert(rejected_key, ()).await;
            return Ok(None);
        }
        Err(BuildError::Read(error)) => {
            let _ = std::fs::remove_file(&temp);
            return Err(error);
        }
    };
    // Another caller may have populated the deterministic path while this
    // one was building; prefer the completed file and drop the duplicate.
    if let Some((_, _, index)) = lookup_pk_index(&index_path, kind_hash, source_hash) {
        let _ = std::fs::remove_file(&temp);
        HITS.fetch_add(1, AtomicOrdering::Relaxed);
        return Ok(Some(Arc::new(CachedFile {
            index: Arc::new(index),
            source,
            namespace,
            index_path: Some(index_path),
        })));
    }
    if let Err(error) = std::fs::rename(&temp, &index_path) {
        let _ = std::fs::remove_file(&temp);
        warn!("failed to store pk index for {location}: {error}");
        return Ok(None);
    }
    let (_, actual_size, index) = match open_pk_index(&index_path, kind_hash, source_hash)
    {
        Some(opened) => opened,
        None => {
            index_cache.invalidate(&index_path);
            warn!("stored pk index for {location} is unreadable");
            REJECTED.insert(rejected_key, ()).await;
            return Ok(None);
        }
    };
    if !index_cache.insert(index_path.clone(), actual_size) {
        warn!("pk index for {location} exceeds the index cache budget");
        return Ok(None);
    }
    tracing::debug!(
        location = %location,
        built_size = actual_size,
        elapsed_ms = index_started.elapsed().as_millis() as u64,
        "pk index loaded"
    );
    MISSES.fetch_add(1, AtomicOrdering::Relaxed);
    Ok(Some(Arc::new(CachedFile {
        index: Arc::new(index),
        source,
        namespace,
        index_path: Some(index_path),
    })))
}

/// The shared vortex session, created on first use (opening one costs far
/// more than the row-count check that decides whether to index at all).
fn vortex_session(session: &mut Option<VortexSession>) -> VortexSession {
    session.get_or_insert_with(vortex_scan_session).clone()
}

/// Row count of one parquet file, from its footer.
///
/// A footer that cannot be read is a real data-file error, not a reason to
/// treat the locator as not applicable.
async fn parquet_row_count(
    store: &Arc<dyn ObjectStore>,
    location: &StorePath,
) -> crate::Result<u64> {
    let builder = {
        let _permit = acquire_metadata_fetch_permit()
            .await
            .map_err(|error| rootcause::report!(error))?;
        let size = store
            .head(location)
            .await
            .map_err(|error| {
                rootcause::report!(
                    "failed to read metadata of parquet data file {location}: {error}"
                )
            })?
            .size;
        let reader = ParquetObjectReader::new(Arc::clone(store), location.clone())
            .with_file_size(size);
        ParquetRecordBatchStreamBuilder::new(reader)
            .await
            .map_err(|error| {
                rootcause::report!(
                    "failed to read parquet footer of data file {location}: {error}"
                )
            })?
    };
    Ok(builder.metadata().file_metadata().num_rows() as u64)
}

/// Read the key columns of one parquet file and write them, arrow-Row
/// encoded, into `temp`.
async fn build_parquet_index_file(
    store: &Arc<dyn ObjectStore>,
    location: &StorePath,
    columns: &[String],
    types: &[DataType],
    defaults: &HashMap<String, String>,
    temp: &std::path::Path,
    kind_hash: u64,
    source_hash: u64,
    max_bytes: u64,
) -> BuildResult<u64> {
    let converter = RowConverter::new(
        types
            .iter()
            .cloned()
            .map(SortField::new)
            .collect::<Vec<_>>(),
    )
    .map_err(|error| BuildError::NotApplicable(open_error(location, error)))?;
    let builder = {
        let _permit = acquire_metadata_fetch_permit().await.map_err(|error| {
            BuildError::Read(rootcause::report!(
                "failed to acquire metadata permit for {location}: {error}"
            ))
        })?;
        let size = store
            .head(location)
            .await
            .map_err(|error| BuildError::Read(open_error(location, error)))?
            .size;
        let reader = ParquetObjectReader::new(Arc::clone(store), location.clone())
            .with_file_size(size);
        ParquetRecordBatchStreamBuilder::new(reader)
            .await
            .map_err(|error| BuildError::Read(open_error(location, error)))?
    };

    // Range-partition columns are not stored in the file.  When every key
    // column is a partition constant, the index is a run of identical rows
    // and the footer row count is all the input needed.
    let physical = physical_key_columns(columns, defaults);
    if physical.is_empty() {
        let rows = builder.metadata().file_metadata().num_rows().max(0) as usize;
        let mut writer = IndexWriter::create(temp, kind_hash, source_hash, max_bytes)
            .map_err(BuildError::NotApplicable)?;
        index_constant_rows(
            &mut writer,
            &converter,
            columns,
            types,
            defaults,
            rows,
            location,
        )?;
        let size = writer.finish().map_err(BuildError::NotApplicable)?;
        debug!("built pk index for {location} on {columns:?}: {size} bytes");
        return Ok(size);
    }

    let mask = ProjectionMask::columns(builder.parquet_schema(), physical);
    let mut stream = builder
        .with_projection(mask)
        .build()
        .map_err(|error| BuildError::NotApplicable(open_error(location, error)))?;
    let mut entries = Vec::new();
    let mut row_start = 0u32;
    while let Some(batch) = stream.next().await {
        let batch =
            batch.map_err(|error| BuildError::Read(open_error(location, error)))?;
        if batch.num_rows() == 0 {
            continue;
        }
        entries.extend(encode_index_entries(
            &converter, &batch, columns, types, defaults, location, row_start,
        )?);
        row_start = row_start
            .checked_add(batch.num_rows() as u32)
            .ok_or_else(|| {
                BuildError::NotApplicable(rootcause::report!(
                    "file is too large for a pk index"
                ))
            })?;
    }
    let size = write_index_entries(temp, kind_hash, source_hash, max_bytes, entries)?;
    debug!("built pk index for {location} on {columns:?}: {size} bytes");
    Ok(size)
}

/// Key columns physically stored in the data file.
fn physical_key_columns<'a>(
    columns: &'a [String],
    defaults: &HashMap<String, String>,
) -> Vec<&'a str> {
    columns
        .iter()
        .filter(|column| !defaults.contains_key(*column))
        .map(String::as_str)
        .collect()
}

/// Encode one batch's key columns and pair each encoded key with its
/// data-file row id.
///
/// Every failure here means the file cannot be indexed (missing/incompatible
/// key column, unsorted or oversized keys, local index write failure), not
/// that reading it failed: the caller falls back to the regular scan.
fn encode_index_entries(
    converter: &RowConverter,
    batch: &RecordBatch,
    columns: &[String],
    types: &[DataType],
    defaults: &HashMap<String, String>,
    location: &StorePath,
    row_start: u32,
) -> BuildResult<Vec<(Vec<u8>, u32)>> {
    let mut arrays = Vec::with_capacity(columns.len());
    for (column, data_type) in columns.iter().zip(types) {
        if let Some(value) = defaults.get(column) {
            let array = make_default_array(data_type, value, batch.num_rows()).map_err(
                |error| BuildError::NotApplicable(open_error(location, error)),
            )?;
            if array.data_type() != data_type {
                return Err(BuildError::NotApplicable(rootcause::report!(
                    "partition column {column} of {location} cannot be encoded as {data_type}"
                )));
            }
            arrays.push(array);
            continue;
        }
        let index = batch.schema().index_of(column).map_err(|_| {
            BuildError::NotApplicable(rootcause::report!(
                "column {column} missing from file {location}"
            ))
        })?;
        let mut array = Arc::clone(batch.column(index));
        let found = array.data_type();
        if found != data_type {
            // Vortex may hand back `Utf8View` for a table column declared as
            // `Utf8` (and schema evolution may widen an integer).  The row
            // encoding must use the table's type, so cast when Arrow can; a
            // genuinely incompatible type still falls back to the reader.
            array = cast(array.as_ref(), data_type).map_err(|error| {
                BuildError::NotApplicable(rootcause::report!(
                    "column {column} of {location} has type {found}, expected {data_type}: {error}"
                ))
            })?;
        }
        arrays.push(array);
    }
    let encoded = converter
        .convert_columns(&arrays)
        .map_err(|error| BuildError::NotApplicable(open_error(location, error)))?;
    Ok((0..encoded.num_rows())
        .map(|row| (encoded.row(row).data().to_vec(), row_start + row as u32))
        .collect())
}

/// Test helper: encode one already sorted batch into an implicit-row-id
/// writer.
#[cfg(test)]
fn index_batch(
    writer: &mut IndexWriter,
    converter: &RowConverter,
    batch: &RecordBatch,
    columns: &[String],
    types: &[DataType],
    defaults: &HashMap<String, String>,
    location: &StorePath,
) -> BuildResult<()> {
    let entries =
        encode_index_entries(converter, batch, columns, types, defaults, location, 0)?;
    for (key, _) in entries {
        writer.push(&key).map_err(BuildError::NotApplicable)?;
    }
    Ok(())
}

/// Write encoded key entries to an index file.  Sorted files keep the
/// implicit row-id layout; a file with several sorted runs stores the
/// original row ids explicitly.
fn write_index_entries(
    temp: &std::path::Path,
    kind_hash: u64,
    source_hash: u64,
    max_bytes: u64,
    mut entries: Vec<(Vec<u8>, u32)>,
) -> BuildResult<u64> {
    let sorted = entries.windows(2).all(|pair| pair[0].0 <= pair[1].0);
    if sorted {
        let mut writer = IndexWriter::create(temp, kind_hash, source_hash, max_bytes)
            .map_err(BuildError::NotApplicable)?;
        for (key, _) in entries {
            writer.push(&key).map_err(BuildError::NotApplicable)?;
        }
        return writer.finish().map_err(BuildError::NotApplicable);
    }
    // Stable sorting keeps the original row order for duplicate keys.
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    let mut writer =
        IndexWriter::create_with_row_ids(temp, kind_hash, source_hash, max_bytes)
            .map_err(BuildError::NotApplicable)?;
    for (key, row_id) in entries {
        writer
            .push_with_row(&key, row_id)
            .map_err(BuildError::NotApplicable)?;
    }
    writer.finish().map_err(BuildError::NotApplicable)
}

/// Encode a constant key run (all key columns are range-partition values).
fn index_constant_rows(
    writer: &mut IndexWriter,
    converter: &RowConverter,
    columns: &[String],
    types: &[DataType],
    defaults: &HashMap<String, String>,
    rows: usize,
    location: &StorePath,
) -> BuildResult<()> {
    let mut remaining = rows;
    while remaining > 0 {
        let chunk = remaining.min(8192);
        let mut arrays = Vec::with_capacity(columns.len());
        for (column, data_type) in columns.iter().zip(types) {
            let value = defaults.get(column).ok_or_else(|| {
                BuildError::NotApplicable(rootcause::report!(
                    "key column {column} has no constant value"
                ))
            })?;
            let array = make_default_array(data_type, value, chunk).map_err(|error| {
                BuildError::NotApplicable(open_error(location, error))
            })?;
            if array.data_type() != data_type {
                return Err(BuildError::NotApplicable(rootcause::report!(
                    "partition column {column} of {location} cannot be encoded as {data_type}"
                )));
            }
            arrays.push(array);
        }
        let encoded = converter
            .convert_columns(&arrays)
            .map_err(|error| BuildError::NotApplicable(open_error(location, error)))?;
        for row in 0..encoded.num_rows() {
            writer
                .push(encoded.row(row).data())
                .map_err(BuildError::NotApplicable)?;
        }
        remaining -= chunk;
    }
    Ok(())
}

/// A row selection covering `indices` (sorted and deduplicated) in a file of
/// `rows` rows.
///
/// The temporary run ranges and the retained selectors are charged to
/// `reservation`: the ranges are released once the selection owns its
/// selectors, whose conservative bound stays reserved for the caller.
fn row_selection(
    indices: &[u64],
    rows: usize,
    reservation: &MemoryReservation,
) -> DFResult<RowSelection> {
    // One `select` selector per run of consecutive kept rows, one `skip`
    // selector per gap before a run, and a closing `skip` when the last run
    // ends before the file's end: at most `2 * runs + 1` selectors.
    let mut runs = 0usize;
    let mut last: Option<u64> = None;
    for &raw in indices {
        if raw >= rows as u64 {
            continue;
        }
        if last.is_none_or(|previous| raw != previous + 1) {
            runs += 1;
        }
        last = Some(raw);
    }
    let selector_count = 2usize.saturating_mul(runs).saturating_add(1);
    let selector_bytes =
        selector_count.saturating_mul(std::mem::size_of::<RowSelector>());
    reservation.try_grow(selector_bytes)?;

    // Exact capacity: the builder never reallocates, so every selector byte
    // is accounted before it is written and no scratch range vector exists.
    let mut selectors: Vec<RowSelector> = Vec::with_capacity(selector_count);
    let mut last_end = 0usize;
    let mut run_start: Option<usize> = None;
    for &raw in indices {
        if raw >= rows as u64 {
            continue;
        }
        let index = raw as usize;
        match run_start {
            None => {
                if index > last_end {
                    selectors.push(RowSelector::skip(index - last_end));
                }
                run_start = Some(index);
                last_end = index + 1;
            }
            Some(_) if index == last_end => {
                last_end = index + 1;
            }
            Some(start) => {
                selectors.push(RowSelector::select(last_end - start));
                selectors.push(RowSelector::skip(index - last_end));
                run_start = Some(index);
                last_end = index + 1;
            }
        }
    }
    if let Some(start) = run_start {
        selectors.push(RowSelector::select(last_end - start));
        if last_end < rows {
            selectors.push(RowSelector::skip(rows - last_end));
        }
    } else if rows > 0 {
        // No candidate falls inside this file. An empty `RowSelection` selects
        // every row, so the file has to be skipped explicitly.
        selectors.push(RowSelector::skip(rows));
    }
    Ok(RowSelection::from(selectors))
}

/// Fetch exactly `indices` from one parquet file.
///
/// The reader is given the offset index and a row selection, so pages whose
/// rows are all outside the candidate set are never fetched; the projected
/// columns limit the read to what the scan needs.
/// Cached Parquet footers/page indexes for point lookups.
///
/// Data files are immutable, and the same state/source file is fetched by
/// many keyed lookup operators during a refresh.  Reading its footer and
/// offset index on every take made warm refreshes pay an O(metadata-size)
/// cost per lookup; cache the parsed metadata by location and size.
const PARQUET_LOOKUP_METADATA_CAPACITY: usize = 256;

type ParquetLookupKey = (String, String, u64);
type ParquetLookupCache = Mutex<HashMap<ParquetLookupKey, ArrowReaderMetadata>>;

static PARQUET_LOOKUP_METADATA: LazyLock<ParquetLookupCache> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

async fn parquet_lookup_metadata(
    store: &Arc<dyn ObjectStore>,
    namespace: &str,
    location: &StorePath,
    size: u64,
) -> crate::Result<ArrowReaderMetadata> {
    let key = (namespace.to_string(), location.to_string(), size);
    if let Some(metadata) = PARQUET_LOOKUP_METADATA
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&key)
        .cloned()
    {
        return Ok(metadata);
    }
    let mut reader = ParquetObjectReader::new(Arc::clone(store), location.clone())
        .with_file_size(size);
    let metadata = {
        let _permit = acquire_metadata_fetch_permit()
            .await
            .map_err(|error| rootcause::report!(error))?;
        ArrowReaderMetadata::load_async(
            &mut reader,
            ArrowReaderOptions::new()
                .with_offset_index_policy(PageIndexPolicy::Optional)
                .with_column_index_policy(PageIndexPolicy::Skip),
        )
        .await
        .map_err(|error| open_error(location, error))?
    };
    {
        let mut cache = PARQUET_LOOKUP_METADATA
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if cache.len() >= PARQUET_LOOKUP_METADATA_CAPACITY
            && let Some(victim) = cache.keys().next().cloned()
        {
            // Arbitrary victim: metadata entries are immutable and cheap to
            // re-read, so eviction order is not tracked here.
            cache.remove(&victim);
        }
        cache.insert(key, metadata.clone());
    }
    Ok(metadata)
}

async fn take_rows_parquet(
    store: &Arc<dyn ObjectStore>,
    namespace: &str,
    location: &StorePath,
    size: u64,
    indices: &[u64],
    projected_schema: &SchemaRef,
    projection_names: &[String],
    ledger: &MergeMemory,
    scratch: &MemoryReservation,
) -> crate::Result<Vec<RecordBatch>> {
    let reader = ParquetObjectReader::new(Arc::clone(store), location.clone())
        .with_file_size(size);
    // The row selection only needs the offset index to skip pages; the column
    // index (page statistics) would add bytes to every candidate read and is
    // never consulted here.
    let metadata = parquet_lookup_metadata(store, namespace, location, size).await?;
    let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, metadata);
    let rows = builder.metadata().file_metadata().num_rows() as usize;
    let mask = ProjectionMask::columns(
        builder.parquet_schema(),
        projection_names.iter().map(String::as_str),
    );
    let selection_reservation = scratch.new_empty();
    let selection = row_selection(indices, rows, &selection_reservation)
        .map_err(|e| rootcause::report!(e))?;
    let mut stream = builder
        .with_projection(mask)
        .with_row_selection(selection)
        .build()
        .map_err(|error| open_error(location, error))?;
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(|error| open_error(location, error))?;
        if batch.num_rows() == 0 {
            continue;
        }
        let mut columns = Vec::with_capacity(projection_names.len());
        for name in projection_names {
            let index = batch.schema().index_of(name).map_err(|_| {
                rootcause::report!("column {name} missing from file {location}")
            })?;
            columns.push(Arc::clone(batch.column(index)));
        }
        let projected = RecordBatch::try_new(Arc::clone(projected_schema), columns)
            .map_err(|e| rootcause::report!("project candidate rows: {e}"))?;
        batches.push(
            ledger
                .track_batch(projected)
                .map_err(|e| rootcause::report!(e))?,
        );
    }
    Ok(batches)
}

/// Read the key columns of one file and write them, arrow-Row encoded and
/// sorted, to `temp`.  `BuildError::NotApplicable` (unsorted keys, unsupported
/// types, over the cache budget, ...) falls back to a regular scan;
/// `BuildError::Read` propagates because the data file could not be read.
async fn build_index_file(
    file: &VortexFile,
    location: &StorePath,
    columns: &[String],
    types: &[DataType],
    defaults: &HashMap<String, String>,
    session: &VortexSession,
    temp: &std::path::Path,
    kind_hash: u64,
    source_hash: u64,
    max_bytes: u64,
) -> BuildResult<u64> {
    let converter = RowConverter::new(
        types
            .iter()
            .cloned()
            .map(SortField::new)
            .collect::<Vec<_>>(),
    )
    .map_err(|error| BuildError::NotApplicable(open_error(location, error)))?;
    let physical = physical_key_columns(columns, defaults);
    if physical.is_empty() {
        let rows = file.row_count() as usize;
        let mut writer = IndexWriter::create(temp, kind_hash, source_hash, max_bytes)
            .map_err(BuildError::NotApplicable)?;
        index_constant_rows(
            &mut writer,
            &converter,
            columns,
            types,
            defaults,
            rows,
            location,
        )?;
        let size = writer.finish().map_err(BuildError::NotApplicable)?;
        debug!("built pk index for {location} on {columns:?}: {size} bytes");
        return Ok(size);
    }

    let projection = select(FieldNames::from_iter(physical.iter().copied()), root())
        .bind(file.dtype())
        .map_err(|error| BuildError::NotApplicable(open_error(location, error)))?;
    let mut stream = file
        .scan()
        .map_err(|error| BuildError::Read(open_error(location, error)))?
        .with_projection(projection)
        .into_array_stream()
        .map_err(|error| BuildError::Read(open_error(location, error)))?;
    let mut ctx = session.create_execution_ctx();
    let mut entries = Vec::new();
    let mut row_start = 0u32;
    while let Some(chunk) = stream.next().await {
        let chunk =
            chunk.map_err(|error| BuildError::Read(open_error(location, error)))?;
        let arrow = chunk
            .execute_arrow(None, &mut ctx)
            .map_err(|error| BuildError::Read(open_error(location, error)))?;
        let batch = RecordBatch::from(arrow.as_struct().clone());
        if batch.num_rows() == 0 {
            continue;
        }
        entries.extend(encode_index_entries(
            &converter, &batch, columns, types, defaults, location, row_start,
        )?);
        row_start = row_start
            .checked_add(batch.num_rows() as u32)
            .ok_or_else(|| {
                BuildError::NotApplicable(rootcause::report!(
                    "file is too large for a pk index"
                ))
            })?;
    }
    let size = write_index_entries(temp, kind_hash, source_hash, max_bytes, entries)?;
    debug!("built pk index for {location} on {columns:?}: {size} bytes");
    Ok(size)
}

fn open_error(location: &StorePath, error: impl std::fmt::Display) -> rootcause::Report {
    rootcause::report!("failed to read key columns of {location}: {error}")
}

/// The location and format of the single supported data file of one flattened
/// config, or `None` when the config is not a single vortex/parquet file.
fn single_data_file(config: &FileScanConfig) -> Option<(StorePath, PhysicalFormat)> {
    // The flatten step creates one single-file config per file.
    let file_group = config.file_groups.first()?;
    if config.file_groups.len() != 1 || file_group.len() != 1 {
        return None;
    }
    let file = file_group.files().first()?;
    let location = file.object_meta.location.clone();
    let format = PhysicalFormat::from_extension(location.as_ref()).ok()?;
    matches!(format, PhysicalFormat::Vortex | PhysicalFormat::Parquet)
        .then_some((location, format))
}

/// Build row-level inputs for a key-prefix filter, one input per flattened
/// file config.
///
/// `Ok(None)` means the locator is not applicable (disabled, too many
/// candidates, unsupported file/column/layout) and the caller must scan
/// normally.  `Err` means the optimization was applicable but failed: a data
/// file could not be read or is corrupt, or the candidate rows could not be
/// materialized within the task memory pool.  Those errors must not be turned
/// into an ordinary scan.  A file whose statistics prove the candidate set
/// absent is returned as an empty input, so the resulting plan reads nothing
/// for it.
///
/// The returned inputs are descriptor-only `PkLookupExec` leaves.  Planning
/// never opens the index or fetches a row; `execute` resolves the candidate
/// row ids and streams the matching rows, charging both the row ids and the
/// fetched batches to the task memory pool.  A file whose index cannot be
/// used at execution time falls back to its regular single-file scan; a
/// data-file read failure still propagates as an error.
///
/// `min_index_rows` is the row count `configs` must reach before the indexed
/// path is taken.  A caller that sees every file of the query passes
/// [`MIN_INDEX_ROWS`]; a caller that sees one work unit of a lazy scan passes
/// [`min_index_rows_per_unit`], so the decision stays the query's.
pub async fn try_build_key_inputs(
    state: &dyn Session,
    io_config: &LakeSoulIOConfig,
    configs: &[MergeScanInput],
    constraint: &KeyConstraint,
    min_index_rows: u64,
) -> DFResult<Option<Vec<MergeInput>>> {
    if !pk_index_cache_enabled() {
        return Ok(None);
    }
    if constraint.values.is_empty()
        || constraint.values.len() > io_config.max_pk_candidates()
    {
        return Ok(None);
    }
    if configs.is_empty() {
        return Ok(None);
    }
    let primary_keys = io_config.primary_keys_slice();
    if primary_keys.len() < constraint.columns.len()
        || primary_keys[..constraint.columns.len()] != constraint.columns[..]
    {
        return Ok(None);
    }
    // All configs come from one table, so the key layout is taken from the
    // first one and the candidates are encoded once for every file.
    let file_schema = configs[0].config.file_schema();
    let mut types = Vec::with_capacity(constraint.columns.len());
    for column in &constraint.columns {
        let Ok(field) = file_schema.field_with_name(column) else {
            return Ok(None);
        };
        if !key_type_supported(field.data_type()) {
            return Ok(None);
        }
        types.push(field.data_type().clone());
    }
    let Some(arrays) = key_values_to_arrays(&constraint.values, &types) else {
        return Ok(None);
    };
    let Ok(converter) = RowConverter::new(
        types
            .iter()
            .cloned()
            .map(SortField::new)
            .collect::<Vec<_>>(),
    ) else {
        return Ok(None);
    };
    let Ok(rows) = converter.convert_columns(&arrays) else {
        return Ok(None);
    };
    let encoded = (0..rows.num_rows())
        .map(|row| rows.row(row).data().to_vec())
        .collect::<Vec<_>>();
    let int_candidates = constraint.single_column_ints();
    let encoded_refs: Vec<&[u8]> = encoded.iter().map(Vec::as_slice).collect();
    build_key_inputs(
        state,
        configs,
        &constraint.columns,
        &types,
        &encoded_refs,
        int_candidates.as_deref(),
        encoded.len(),
        io_config.bulk_pk_lookup(),
        min_index_rows,
        MIN_PREDICATE_LOOKUP_ROWS_PER_KEY,
        primary_keys,
    )
    .await
}

/// Row inputs from **already encoded** index keys.
///
/// This is the secondary-index candidate path: a vector/text index stores
/// the same `arrow-row` keys the locator uses, so its search results can be
/// looked up here directly, without decoding them into values or building a
/// `pk IN (...)` predicate.
///
/// `expected_kind` is the key-layout fingerprint stored in the index header
/// (see [`crate::index::key::KeyLayout::kind_hash`]); when it does not match
/// the data files' layout the encoded keys cannot be looked up and `Ok(None)`
/// is returned, so the caller scans normally instead of returning no rows.
/// Real data-file read failures are returned as `Err`.
pub async fn try_build_key_inputs_encoded(
    state: &dyn Session,
    io_config: &LakeSoulIOConfig,
    configs: &[MergeScanInput],
    columns: &[String],
    expected_kind: u64,
    keys: &[IndexKey],
) -> DFResult<Option<Vec<MergeInput>>> {
    if !pk_index_cache_enabled()
        || keys.is_empty()
        || keys.len() > io_config.max_pk_candidates()
        || configs.is_empty()
    {
        return Ok(None);
    }
    let primary_keys = io_config.primary_keys_slice();
    if primary_keys.len() < columns.len() || primary_keys[..columns.len()] != columns[..]
    {
        return Ok(None);
    }
    let file_schema = configs[0].config.file_schema();
    let mut types = Vec::with_capacity(columns.len());
    for column in columns {
        let Ok(field) = file_schema.field_with_name(column) else {
            return Ok(None);
        };
        if !key_type_supported(field.data_type()) {
            return Ok(None);
        }
        types.push(field.data_type().clone());
    }
    let kind_hash = crate::index::key::key_layout_kind_hash(columns, &types);
    if kind_hash != expected_kind {
        warn!(
            "index key layout changed (index kind {expected_kind:#x}, data kind \
             {kind_hash:#x}); scanning without the key lookup"
        );
        return Ok(None);
    }
    let encoded_refs: Vec<&[u8]> = keys.iter().map(|key| key.as_bytes()).collect();
    build_key_inputs(
        state,
        configs,
        columns,
        &types,
        &encoded_refs,
        None,
        keys.len(),
        io_config.bulk_pk_lookup(),
        // The index path flattens every file of the query before it looks
        // anything up, so its threshold stays query-wide.
        MIN_INDEX_ROWS,
        MIN_INDEX_LOOKUP_ROWS_PER_KEY,
        primary_keys,
    )
    .await
}

/// Shared tail of both key-input builders.
///
/// The builders return **descriptor-only** leaves.  Opening the file's
/// mmapped key index, resolving the candidate row ids and fetching the
/// matching rows all happen in `PkLookupExec::execute`, so planning never
/// reads data rows and a consumer's limit/cancellation can stop the scan
/// early.  A file whose index cannot be used at execution time falls back to
/// its regular single-file scan.
///
/// `Ok(None)` still means the locator is not applicable to this query at all
/// (disabled, too many keys, unsupported format/key type, or below the row
/// threshold) and the caller must use the regular scan path.
#[allow(clippy::too_many_arguments)]
async fn build_key_inputs(
    state: &dyn Session,
    configs: &[MergeScanInput],
    columns: &[String],
    types: &[DataType],
    encoded: &[&[u8]],
    int_candidates: Option<&[i64]>,
    key_count: usize,
    bulk: bool,
    min_index_rows: u64,
    min_rows_per_key: u64,
    primary_keys: &[String],
) -> DFResult<Option<Vec<MergeInput>>> {
    let profile = std::env::var("LAKESOUL_PK_PROFILE").is_ok();
    let t_total = std::time::Instant::now();
    let mut n_files = 0usize;
    let mut n_pruned = 0usize;
    // One binary search per key costs `keys * log(rows)` per file.  Above the
    // threshold the candidates are sorted once and merged with each file's
    // sorted index instead (`rows + keys` per file), which is what keeps the
    // large candidate sets of an incremental refresh affordable.
    let bulk = bulk && encoded.len() >= BULK_LOOKUP_MIN_KEYS;
    let encoded = Arc::new(encoded.iter().map(|key| key.to_vec()).collect::<Vec<_>>());
    let int_candidates = int_candidates.map(|values| Arc::new(values.to_vec()));

    // Indexing costs one key-column read plus a small local file per data
    // file; when the candidate set as a whole is tiny, a plain scan is
    // cheaper.  `min_index_rows` carries the query-wide decision here: a
    // caller whose `configs` cover only one work unit passes the share that
    // unit has to hold, so neither a single small upsert file nor the many
    // small files IVM writes per append disable the index.
    let density_guard = key_count >= LOOKUP_DENSITY_MIN_KEYS;
    let mut total_rows: u64 = 0;
    let mut session: Option<VortexSession> = None;
    for MergeScanInput { config, .. } in configs {
        let Some((location, format)) = single_data_file(config) else {
            return Ok(None);
        };
        let Ok(store) = state.runtime_env().object_store(&config.object_store_url) else {
            // An unregistered store is not a data-file failure: the regular
            // scan path reports the configuration error with its own context.
            return Ok(None);
        };
        let rows = match format {
            PhysicalFormat::Vortex => {
                let session = vortex_session(&mut session);
                get_vortex_file(store, &location, &session)
                    .await
                    .map_err(locator_error)?
                    .row_count()
            }
            PhysicalFormat::Parquet => parquet_row_count(&store, &location)
                .await
                .map_err(locator_error)?,
            _ => return Ok(None),
        };
        total_rows = total_rows.saturating_add(rows);
        // A dense lookup needs the whole query's row count for its density
        // decision; a small point lookup can stop as soon as the row
        // threshold is met.
        if !density_guard && total_rows >= min_index_rows {
            break;
        }
    }
    if total_rows < min_index_rows {
        return Ok(None);
    }
    if density_guard {
        // `configs` may be one lazy work unit of a larger scan.  Recover the
        // query-wide row estimate from the per-unit row threshold so the
        // density decision does not depend on how the scan was partitioned.
        let unit_count = if min_index_rows == 0 {
            1
        } else {
            MIN_INDEX_ROWS.div_ceil(min_index_rows).max(1)
        };
        let query_rows = total_rows.saturating_mul(unit_count);
        if !lookup_density_permits(query_rows, key_count, min_rows_per_key) {
            if profile {
                eprintln!(
                    "pk_locator: scan preferred keys={} rows={} units={}",
                    key_count, query_rows, unit_count
                );
            }
            return Ok(None);
        }
    }
    let memory_pool = state.runtime_env().memory_pool.clone();

    let mut inputs = Vec::with_capacity(configs.len());
    // This path has no partition constants: a key column that is not stored
    // in the file is left to the regular reader (and its partition defaults).
    let no_defaults = Arc::new(HashMap::new());
    for MergeScanInput { config, source } in configs {
        if single_data_file(config).is_none() {
            return Ok(None);
        }
        let Some((projected_schema, projection_names)) = projected_file_schema(config)
        else {
            return Ok(None);
        };

        if let Some(ints) = &int_candidates
            && let Some(column) = columns.first()
            && let Some((min, max)) = pk_min_max(config, column)
            && !ints.iter().any(|value| *value >= min && *value <= max)
        {
            n_pruned += 1;
            inputs.push(MergeInput {
                plan: empty_input(&projected_schema)?,
                source: *source,
            });
            continue;
        }
        let Ok(store) = state.runtime_env().object_store(&config.object_store_url) else {
            return Ok(None);
        };
        n_files += 1;
        let plan = Arc::new(PkLookupExec::new(
            config.clone(),
            primary_keys.to_vec(),
            columns.to_vec(),
            types.to_vec(),
            Arc::clone(&encoded),
            int_candidates.clone(),
            bulk,
            projected_schema,
            projection_names,
            store,
            Arc::clone(&no_defaults),
            Arc::clone(&memory_pool),
            profile,
        )?);
        inputs.push(MergeInput {
            plan,
            source: *source,
        });
    }
    if profile {
        eprintln!(
            "pk_locator: keys={} files={} pruned={} planned={:?}",
            key_count,
            n_files,
            n_pruned,
            t_total.elapsed()
        );
    }
    Ok(Some(inputs))
}

/// A streaming leaf for one file's primary-key candidates.
///
/// The plan holds only the file descriptor, the encoded keys and the memory
/// pool.  `execute` loads/opens the file's index, resolves the candidate row
/// ids, and streams the matching rows in primary-key order.  Planning itself
/// never reads data rows or holds candidate batches.
///
/// If the index cannot be used at execution time (no local cache, an
/// unsupported layout), the leaf executes a regular single-file scan instead.
/// A file with several sorted runs is still read by its row-id index; its
/// batches are restored to key order at execution time.  A data-file read
/// failure is still an error; it is never silently replaced by a scan.
struct PkLookupExec {
    config: FileScanConfig,
    primary_keys: Vec<String>,
    columns: Vec<String>,
    types: Vec<DataType>,
    encoded: Arc<Vec<Vec<u8>>>,
    int_candidates: Option<Arc<Vec<i64>>>,
    bulk: bool,
    projected_schema: SchemaRef,
    projection_names: Vec<String>,
    store: Arc<dyn ObjectStore>,
    defaults: Arc<HashMap<String, String>>,
    memory_pool: Arc<dyn MemoryPool>,
    profile: bool,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl PkLookupExec {
    #[allow(clippy::too_many_arguments)]
    fn new(
        config: FileScanConfig,
        primary_keys: Vec<String>,
        columns: Vec<String>,
        types: Vec<DataType>,
        encoded: Arc<Vec<Vec<u8>>>,
        int_candidates: Option<Arc<Vec<i64>>>,
        bulk: bool,
        projected_schema: SchemaRef,
        projection_names: Vec<String>,
        store: Arc<dyn ObjectStore>,
        defaults: Arc<HashMap<String, String>>,
        memory_pool: Arc<dyn MemoryPool>,
        profile: bool,
    ) -> DFResult<Self> {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&projected_schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            config,
            primary_keys,
            columns,
            types,
            encoded,
            int_candidates,
            bulk,
            schema: Arc::clone(&projected_schema),
            projected_schema,
            projection_names,
            store,
            defaults,
            memory_pool,
            profile,
            properties,
        })
    }
}

impl std::fmt::Debug for PkLookupExec {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PkLookupExec")
            .field("keys", &self.encoded.len())
            .finish_non_exhaustive()
    }
}

impl DisplayAs for PkLookupExec {
    fn fmt_as(
        &self,
        _format: DisplayFormatType,
        formatter: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        write!(
            formatter,
            "PkLookupExec: keys={} projection={}",
            self.encoded.len(),
            self.projected_schema.fields().len()
        )
    }
}

impl ExecutionPlan for PkLookupExec {
    fn name(&self) -> &str {
        "PkLookupExec"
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
        _callback: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> DFResult<
            datafusion_common::tree_node::TreeNodeRecursion,
        >,
    ) -> DFResult<datafusion_common::tree_node::TreeNodeRecursion> {
        Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal(
                "PkLookupExec does not accept children".to_string(),
            ))
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "PkLookupExec has one partition, got {partition}"
            )));
        }
        let config = self.config.clone();
        let primary_keys = self.primary_keys.clone();
        let columns = self.columns.clone();
        let types = self.types.clone();
        let encoded = Arc::clone(&self.encoded);
        let int_candidates = self.int_candidates.clone();
        let bulk = self.bulk;
        let projected_schema = Arc::clone(&self.projected_schema);
        let projection_names = self.projection_names.clone();
        let store = Arc::clone(&self.store);
        let defaults = Arc::clone(&self.defaults);
        let memory_pool = Arc::clone(&self.memory_pool);
        let profile = self.profile;
        let schema = Arc::clone(&self.schema);

        let stream = try_stream! {
            let Some((location, format)) = single_data_file(&config) else {
                return;
            };
            // A file whose statistics prove the candidate set absent reads
            // nothing, not even its index.
            if let Some(ints) = &int_candidates
                && let Some(column) = columns.first()
                && let Some((min, max)) = pk_min_max(&config, column)
                && !ints.iter().any(|value| *value >= min && *value <= max)
            {
                return;
            }
            let t_total = std::time::Instant::now();
            let mut vortex_session = None;
            let entry = get_or_load_file(
                Arc::clone(&store),
                Some(crate::object_store::raw_store_alias(&store)),
                location.clone(),
                format,
                &columns,
                &types,
                &defaults,
                &mut vortex_session,
            )
            .await
            .map_err(locator_error)?;
            let load_ms = t_total.elapsed().as_secs_f64() * 1000.0;
            let Some(entry) = entry else {
                // The locator cannot run for this file: execute its regular
                // scan instead of silently returning no rows.
                let fallback = merge_input_scan(config.clone(), &primary_keys);
                let mut fallback_stream = fallback.execute(0, Arc::clone(&context))?;
                while let Some(batch) = fallback_stream.next().await {
                    yield batch?;
                }
                return;
            };

            let encoded_refs: Vec<&[u8]> =
                encoded.iter().map(Vec::as_slice).collect();
            let sorted: Vec<&[u8]> = if bulk {
                let mut sorted = encoded_refs.clone();
                sorted.sort_unstable();
                sorted
            } else {
                Vec::new()
            };
            let row_reservation = MemoryConsumer::new(format!(
                "LakeSoulPkLookupRows[{}]",
                config.object_store_url
            ))
            .with_can_spill(false)
            .register(&memory_pool);
            let mut indices = collect_candidate_rows(
                &entry.index,
                &encoded_refs,
                &sorted,
                bulk,
                &row_reservation,
            )?;
            let lookup_ms = t_total.elapsed().as_secs_f64() * 1000.0;
            if indices.is_empty() {
                return;
            }
            indices.sort_unstable();
            indices.dedup();
            row_reservation.try_resize(indices.capacity() * CANDIDATE_ROW_BYTES)?;
            let row_count = indices.len();

            let batch_reservation = MemoryConsumer::new(format!(
                "LakeSoulPkLookupBatches[{}]",
                config.object_store_url
            ))
            .with_can_spill(false)
            .register(&memory_pool);
            let ledger = MergeMemory::new(batch_reservation);

            if entry.index.has_row_ids() {
                // A file with several sorted runs stores explicit row ids;
                // restore key order after the take.  This path is rare and
                // still executes at query time, not at planning time.
                let batches = match &entry.source {
                    FileSource::Vortex { file, session } => {
                        take_rows(
                            file,
                            &location,
                            session,
                            &indices,
                            &projected_schema,
                            &projection_names,
                            &ledger,
                            &row_reservation,
                        )
                        .await
                    }
                    FileSource::Parquet {
                        store,
                        location,
                        size,
                    } => {
                        take_rows_parquet(
                            store,
                            &entry.namespace.token(),
                            location,
                            *size,
                            &indices,
                            &projected_schema,
                            &projection_names,
                            &ledger,
                            &row_reservation,
                        )
                        .await
                    }
                }
                .map_err(locator_error)?;
                let batches = sort_batches_by_key(
                    batches,
                    &columns,
                    &projected_schema,
                    &ledger,
                    &row_reservation,
                )
                .map_err(locator_error)?;
                for batch in batches {
                    yield batch;
                }
            } else {
                match &entry.source {
                    FileSource::Vortex { file, session } => {
                        let projection = root()
                            .bind(file.dtype())
                            .map_err(|error| open_error(&location, error)).map_err(locator_error)?;
                        // `StrictSortedBuffer` needs its own `Buffer`; reserve
                        // the copy for as long as the scan holds it.
                        let row_copy_reservation = row_reservation.new_empty();
                        row_copy_reservation
                            .try_grow(indices.len().saturating_mul(CANDIDATE_ROW_BYTES))?;
                        let row_indices = StrictSortedBuffer::try_new(Buffer::from_iter(
                            indices.iter().copied(),
                        ))
                        .map_err(|error| open_error(&location, error)).map_err(locator_error)?;
                        let mut reader = file
                            .scan()
                            .map_err(|error| open_error(&location, error)).map_err(locator_error)?
                            .with_projection(projection)
                            .with_row_indices(row_indices)
                            .into_array_stream()
                            .map_err(|error| open_error(&location, error)).map_err(locator_error)?;
                        let mut ctx = session.create_execution_ctx();
                        while let Some(chunk) = reader.next().await {
                            let chunk =
                                chunk.map_err(|error| open_error(&location, error)).map_err(locator_error)?;
                            let arrow = chunk
                                .execute_arrow(None, &mut ctx)
                                .map_err(|error| open_error(&location, error)).map_err(locator_error)?;
                            let batch = RecordBatch::from(arrow.as_struct().clone());
                            let projected = project_taken_batch(
                                &batch,
                                &projection_names,
                                &projected_schema,
                                &location,
                            )?;
                            yield ledger.track_batch(projected)?;
                        }
                        drop(row_copy_reservation);
                    }
                    FileSource::Parquet {
                        store,
                        location,
                        size,
                    } => {
                        let reader = ParquetObjectReader::new(
                            Arc::clone(store),
                            location.clone(),
                        )
                        .with_file_size(*size);
                        let metadata = parquet_lookup_metadata(
                            store,
                            &entry.namespace.token(),
                            location,
                            *size,
                        )
                        .await
                        .map_err(locator_error)?;
                        let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(
                            reader, metadata,
                        );
                        let rows = builder.metadata().file_metadata().num_rows() as usize;
                        let mask = ProjectionMask::columns(
                            builder.parquet_schema(),
                            projection_names.iter().map(String::as_str),
                        );
                        let selection_reservation = row_reservation.new_empty();
                        let selection =
                            row_selection(&indices, rows, &selection_reservation)?;
                        let mut reader = builder
                            .with_projection(mask)
                            .with_row_selection(selection)
                            .build()
                            .map_err(|error| open_error(location, error)).map_err(locator_error)?;
                        while let Some(batch) = reader.next().await {
                            let batch =
                                batch.map_err(|error| open_error(location, error)).map_err(locator_error)?;
                            if batch.num_rows() == 0 {
                                continue;
                            }
                            let projected = project_taken_batch(
                                &batch,
                                &projection_names,
                                &projected_schema,
                                location,
                            )?;
                            yield ledger.track_batch(projected)?;
                        }
                        drop(selection_reservation);
                    }
                }
            }
            drop(row_reservation);
            if profile {
                let total = t_total.elapsed();
                eprintln!(
                    "pk_locator: file={} rows={} total={:?} load_ms={:.1} lookup_ms={:.1} take_ms={:.1}",
                    location,
                    row_count,
                    total,
                    load_ms,
                    lookup_ms - load_ms,
                    total.as_secs_f64() * 1000.0 - lookup_ms
                );
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// Project a batch fetched from a file onto the scan's projected schema.
fn project_taken_batch(
    batch: &RecordBatch,
    projection_names: &[String],
    projected_schema: &SchemaRef,
    location: &StorePath,
) -> DFResult<RecordBatch> {
    let mut columns = Vec::with_capacity(projection_names.len());
    for name in projection_names {
        let index = batch.schema().index_of(name).map_err(|_| {
            DataFusionError::Internal(format!(
                "column {name} missing from file {location}"
            ))
        })?;
        columns.push(Arc::clone(batch.column(index)));
    }
    RecordBatch::try_new(Arc::clone(projected_schema), columns).map_err(|error| {
        DataFusionError::Internal(format!(
            "project candidate rows from {location}: {error}"
        ))
    })
}

/// Wrap a root-cause error for the DataFusion-facing locator entrypoints.
///
/// A memory-pool rejection keeps its `ResourcesExhausted` variant so callers
/// (and tests) can distinguish it from an ordinary data-file failure.
fn locator_error(error: rootcause::Report) -> DataFusionError {
    crate::stream::merge_memory::merge_error(error)
}

/// Candidate row ids for one file, reserving memory as they are produced.
///
/// `bulk` uses the sorted-prefix merge (rows come out in key order; a
/// row-id index returns the stored data row ids); otherwise every encoded key
/// is looked up with a binary search.  Either way the reservation grows in
/// chunks before the vector does, so an unexpectedly large match set fails
/// with a memory-limit error instead of allocating unaccounted memory.
fn collect_candidate_rows(
    index: &MmapIndex,
    encoded: &[&[u8]],
    sorted: &[&[u8]],
    bulk: bool,
    reservation: &MemoryReservation,
) -> DFResult<Vec<u64>> {
    let mut rows: Vec<u64> = Vec::new();
    if bulk {
        let mut cursor = 0usize;
        for prefix in sorted {
            while cursor < index.rows && index.row(cursor) < *prefix {
                cursor += 1;
            }
            while cursor < index.rows && index.row(cursor).starts_with(prefix) {
                push_row(&mut rows, index.row_id(cursor) as u64, reservation)?;
                cursor += 1;
            }
        }
    } else {
        for key in encoded {
            for entry in index.entries_with_prefix(key) {
                push_row(&mut rows, index.row_id(entry) as u64, reservation)?;
            }
        }
    }
    reservation.try_resize(rows.capacity() * CANDIDATE_ROW_BYTES)?;
    Ok(rows)
}

/// Push one row id, reserving the new vector capacity before the allocation
/// that grows it.  The capacity is charged as a whole, so geometric growth
/// (`len` 2049 in a 4096-element vector) is never under-accounted.
fn push_row(
    rows: &mut Vec<u64>,
    row: u64,
    reservation: &MemoryReservation,
) -> DFResult<()> {
    if rows.len() == rows.capacity() {
        let additional = rows.capacity().max(ROW_ID_RESERVE_CHUNK);
        reservation.try_grow(additional * CANDIDATE_ROW_BYTES)?;
        rows.try_reserve_exact(additional).map_err(|error| {
            DataFusionError::ResourcesExhausted(format!(
                "cannot grow candidate row ids: {error}"
            ))
        })?;
        // `reserve_exact` may round up; keep the whole capacity charged.
        reservation.try_resize(rows.capacity() * CANDIDATE_ROW_BYTES)?;
    }
    rows.push(row);
    Ok(())
}

fn empty_input(schema: &SchemaRef) -> DFResult<Arc<dyn ExecutionPlan>> {
    Ok(Arc::new(EmptyExec::new(Arc::clone(schema))))
}

/// Projected schema of one file config plus the field names to select.
fn projected_file_schema(config: &FileScanConfig) -> Option<(SchemaRef, Vec<String>)> {
    let file_schema = config.file_schema();
    let indices = config.file_column_projection_indices();
    let (fields, names): (Vec<_>, Vec<_>) = match indices {
        Some(indices) => indices
            .iter()
            .filter_map(|index| file_schema.fields().get(*index))
            .map(|field| (Arc::clone(field), field.name().clone()))
            .unzip(),
        None => file_schema
            .fields()
            .iter()
            .map(|field| (Arc::clone(field), field.name().clone()))
            .unzip(),
    };
    if names.is_empty() {
        return None;
    }
    Some((Arc::new(Schema::new(fields)), names))
}

async fn take_rows(
    file: &VortexFile,
    location: &StorePath,
    session: &VortexSession,
    indices: &[u64],
    projected_schema: &SchemaRef,
    projection_names: &[String],
    ledger: &MergeMemory,
    scratch: &MemoryReservation,
) -> crate::Result<Vec<RecordBatch>> {
    let projection = root()
        .bind(file.dtype())
        .map_err(|e| open_error(location, e))?;
    // `StrictSortedBuffer` needs its own `Buffer`; reserve the copy before
    // copying the candidate row ids.
    let row_copy_reservation = scratch.new_empty();
    row_copy_reservation
        .try_grow(indices.len().saturating_mul(CANDIDATE_ROW_BYTES))
        .map_err(|e| rootcause::report!(e))?;
    let row_indices =
        StrictSortedBuffer::try_new(Buffer::from_iter(indices.iter().copied()))
            .map_err(|e| open_error(location, e))?;
    let mut stream = file
        .scan()
        .map_err(|e| open_error(location, e))?
        .with_projection(projection)
        .with_row_indices(row_indices)
        .into_array_stream()
        .map_err(|e| open_error(location, e))?;
    let mut ctx = session.create_execution_ctx();
    let mut batches = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| open_error(location, e))?;
        let arrow = chunk
            .execute_arrow(None, &mut ctx)
            .map_err(|e| open_error(location, e))?;
        let batch = RecordBatch::from(arrow.as_struct().clone());
        let mut columns = Vec::with_capacity(projection_names.len());
        for name in projection_names {
            let index = batch.schema().index_of(name).map_err(|_| {
                rootcause::report!("column {name} missing from file {location}")
            })?;
            columns.push(Arc::clone(batch.column(index)));
        }
        let projected = RecordBatch::try_new(Arc::clone(projected_schema), columns)
            .map_err(|e| rootcause::report!("project candidate rows: {e}"))?;
        batches.push(
            ledger
                .track_batch(projected)
                .map_err(|e| rootcause::report!(e))?,
        );
    }
    Ok(batches)
}

/// Load a data file's key index without the shared index cache.
///
/// The exact re-rank block source must also work when the index disk cache is
/// disabled (`LAKESOUL_INDEX_SSD_BYTES=0`): the index only has to map
/// candidate keys to rows, and the decoded blocks are then read straight from
/// the data file.  The index is built into a one-shot temporary file and
/// removed once the mmap is established.
///
/// `store` defines the cache identity (namespace and the store-scoped index
/// fingerprints); `io_store` is the handle that actually reads the data file.
/// They are the same store unless `store` is a read-through cache, in which
/// case `io_store` is the raw inner store (see [`crate::object_store::raw_store_alias`]).
async fn open_block_file_without_cache(
    store: Arc<dyn ObjectStore>,
    io_store: Arc<dyn ObjectStore>,
    location: StorePath,
    format: PhysicalFormat,
    key_columns: &[String],
    key_types: &[DataType],
) -> Option<Arc<CachedFile>> {
    let namespace = store_cache_namespace(&store);
    let mut session: Option<VortexSession> = None;
    let source = match format {
        PhysicalFormat::Vortex => {
            let session = vortex_session(&mut session);
            let file = get_vortex_file(Arc::clone(&io_store), &location, &session)
                .await
                .ok()?;
            FileSource::Vortex { file, session }
        }
        PhysicalFormat::Parquet => {
            let _permit = acquire_metadata_fetch_permit().await.ok()?;
            let size = io_store.head(&location).await.ok()?.size;
            FileSource::Parquet {
                store: Arc::clone(&io_store),
                location: location.clone(),
                size,
            }
        }
        _ => return None,
    };
    let defaults: HashMap<String, String> = HashMap::new();
    // Same store-scoped identity as the disk-cache path, so block identities
    // derived from this entry match the cached one and cannot collide across
    // object stores.
    let base_kind = lookup_index_kind(key_columns, key_types, &defaults);
    let kind = format!("{base_kind}#store:{}", namespace.token());
    let kind_hash = index_kind_hash(&kind);
    let source_hash = namespaced_index_source_hash(&namespace, &location);
    static UNCACHED_SEQ: AtomicU64 = AtomicU64::new(0);
    let temp = std::env::temp_dir().join(format!(
        "lakesoul-vector-block-index-{}-{}.idx",
        std::process::id(),
        UNCACHED_SEQ.fetch_add(1, AtomicOrdering::Relaxed)
    ));
    let max_bytes = 512 * 1024 * 1024;
    let built = match &source {
        FileSource::Vortex { file, session } => {
            build_index_file(
                file,
                &location,
                key_columns,
                key_types,
                &defaults,
                session,
                &temp,
                kind_hash,
                source_hash,
                max_bytes,
            )
            .await
        }
        FileSource::Parquet {
            store,
            location: parquet_location,
            ..
        } => {
            build_parquet_index_file(
                store,
                parquet_location,
                key_columns,
                key_types,
                &defaults,
                &temp,
                kind_hash,
                source_hash,
                max_bytes,
            )
            .await
        }
    };
    let size = match built {
        Ok(size) => size,
        Err(error) => {
            let _ = std::fs::remove_file(&temp);
            debug!("failed to build uncached block index for {location}: {error:?}");
            return None;
        }
    };
    let file = match std::fs::File::open(&temp) {
        Ok(file) => Arc::new(file),
        Err(error) => {
            let _ = std::fs::remove_file(&temp);
            debug!("failed to open uncached block index for {location}: {error}");
            return None;
        }
    };
    let index = MmapIndex::open(file, size, kind_hash, source_hash);
    let _ = std::fs::remove_file(&temp);
    Some(Arc::new(CachedFile {
        index: Arc::new(index?),
        source,
        namespace,
        index_path: None,
    }))
}

async fn take_rows_block(
    file: &VortexFile,
    location: &StorePath,
    session: &VortexSession,
    indices: &[u64],
    projected_schema: &SchemaRef,
    projection_names: &[String],
) -> crate::Result<Vec<RecordBatch>> {
    // Project only the columns the caller asked for.  A dense projection of
    // the whole file (`root()`) decodes every column of every chunk the row
    // indices touch, so a candidate fetch of a few hundred rows would pay for
    // the whole projected set — including a 200-dimensional vector column — instead
    // of the handful of projected columns it actually returns.
    let projection = select(
        FieldNames::from_iter(projection_names.iter().map(|name| name.as_str())),
        root(),
    )
    .bind(file.dtype())
    .map_err(|e| open_error(location, e))?;
    let row_indices =
        StrictSortedBuffer::try_new(Buffer::from_iter(indices.iter().copied()))
            .map_err(|e| open_error(location, e))?;
    let mut stream = file
        .scan()
        .map_err(|e| open_error(location, e))?
        .with_projection(projection)
        .with_row_indices(row_indices)
        .into_array_stream()
        .map_err(|e| open_error(location, e))?;
    let mut ctx = session.create_execution_ctx();
    let mut batches = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| open_error(location, e))?;
        let arrow = chunk
            .execute_arrow(None, &mut ctx)
            .map_err(|e| open_error(location, e))?;
        let batch = RecordBatch::from(arrow.as_struct().clone());
        let mut columns = Vec::with_capacity(projection_names.len());
        for name in projection_names {
            let index = batch.schema().index_of(name).map_err(|_| {
                rootcause::report!("column {name} missing from file {location}")
            })?;
            let mut array = Arc::clone(batch.column(index));
            let expected = projected_schema.field_with_name(name).map_err(|error| {
                rootcause::report!("candidate column schema: {error}")
            })?;
            if array.data_type() != expected.data_type() {
                array = cast(array.as_ref(), expected.data_type()).map_err(|error| {
                    rootcause::report!("cast candidate column {name}: {error}")
                })?;
            }
            columns.push(array);
        }
        batches.push(
            RecordBatch::try_new(Arc::clone(projected_schema), columns)
                .map_err(|e| rootcause::report!("project candidate rows: {e}"))?,
        );
    }
    Ok(batches)
}

async fn take_rows_parquet_block(
    store: &Arc<dyn ObjectStore>,
    location: &StorePath,
    size: u64,
    indices: &[u64],
    projected_schema: &SchemaRef,
    projection_names: &[String],
) -> crate::Result<Vec<RecordBatch>> {
    let reader = ParquetObjectReader::new(Arc::clone(store), location.clone())
        .with_file_size(size);
    // The row selection only needs the offset index to skip pages; the column
    // index (page statistics) would add bytes to every candidate read and is
    // never consulted here.
    let builder = ParquetRecordBatchStreamBuilder::new_with_options(
        reader,
        ArrowReaderOptions::new()
            .with_offset_index_policy(PageIndexPolicy::Optional)
            .with_column_index_policy(PageIndexPolicy::Skip),
    )
    .await
    .map_err(|error| open_error(location, error))?;
    let rows = builder.metadata().file_metadata().num_rows() as usize;
    let mask = ProjectionMask::columns(
        builder.parquet_schema(),
        projection_names.iter().map(String::as_str),
    );
    // The row-selection builder only needs a reservation for its internal
    // bookkeeping; decoded blocks are not retained here, so the scratch pool is
    // unbounded and released when the take returns.
    let scratch_pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let scratch = MemoryConsumer::new("LakeSoulVectorBlockRowSelection")
        .with_can_spill(false)
        .register(&scratch_pool);
    let mut stream = builder
        .with_projection(mask)
        .with_row_selection(
            row_selection(indices, rows, &scratch)
                .map_err(|error| rootcause::report!("row selection: {error}"))?,
        )
        .build()
        .map_err(|error| open_error(location, error))?;
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(|error| open_error(location, error))?;
        if batch.num_rows() == 0 {
            continue;
        }
        let mut columns = Vec::with_capacity(projection_names.len());
        for name in projection_names {
            let index = batch.schema().index_of(name).map_err(|_| {
                rootcause::report!("column {name} missing from file {location}")
            })?;
            let mut array = Arc::clone(batch.column(index));
            let expected = projected_schema.field_with_name(name).map_err(|error| {
                rootcause::report!("candidate column schema: {error}")
            })?;
            if array.data_type() != expected.data_type() {
                array = cast(array.as_ref(), expected.data_type()).map_err(|error| {
                    rootcause::report!("cast candidate column {name}: {error}")
                })?;
            }
            columns.push(array);
        }
        batches.push(
            RecordBatch::try_new(Arc::clone(projected_schema), columns)
                .map_err(|e| rootcause::report!("project candidate rows: {e}"))?,
        );
    }
    Ok(batches)
}

/// Whether exact re-rank can read stored vectors from the block cache.
pub fn vector_exact_block_cache_enabled() -> bool {
    block_source_enabled()
}

/// One data file's on-demand decoded blocks, opened once for a candidate batch.
///
/// This is the direct exact-re-rank entry: [`Self::open`] resolves the key
/// index and the block cache of one data file, and [`Self::take`] serves the
/// stored vectors of encoded keys without decoding any primary-key value and
/// without touching the merge path.  Both steps refuse what they cannot
/// reproduce exactly (no `LAKESOUL_CACHE` block cache, a file with explicit row
/// ids, or a key that does not resolve to exactly one row), so callers can
/// fall back to the reader path on `None`.
/// On-demand decoded vector blocks for exact re-ranking.
///
/// This path builds only the row blocks an exact query actually touches and
/// stores them in the generic disk-backed decoded-block cache under
/// `<LAKESOUL_CACHE_PATH>/blocks`; a hit mmaps the block through the kernel
/// page cache, so there is no anonymous per-block LRU.  It never materializes
/// a full vector column.
const DECODED_BLOCK_NAMESPACE: &str = "vector";
/// Bump when the encoded block payload layout or key derivation changes.
const DECODED_BLOCK_LAYOUT_VERSION: u32 = 1;
/// Upper bound on one coalesced cache-miss read.  Adjacent logical blocks are
/// decoded in one format scan (avoiding repeated Vortex chunk / Parquet page
/// work at block boundaries); shared by every supported file format.
const BLOCK_FILL_BYTES: usize = 4 * 1024 * 1024;

fn decoded_block_cache() -> &'static DecodedBlockCache {
    static CACHE: LazyLock<DecodedBlockCache> = LazyLock::new(|| {
        let config = vector_cache_config();
        DecodedBlockCache::new(
            config.block_bytes() as u64,
            std::path::PathBuf::from(config.blocks_path()),
        )
    });
    &CACHE
}

fn block_rows_for(row_bytes: usize) -> usize {
    vector_cache_config().block_rows(row_bytes)
}

fn block_source_enabled() -> bool {
    // The decoded-block source has a direct object-store fallback: when the
    // disk/memory cache is disabled, `BlockSource::get_block` decodes the
    // requested block straight from the data file instead of promoting it
    // through the L2 cache.  Keeping the source available in uncached mode is
    // what lets exact batch re-rank fall back to the normal reader path
    // instead of failing with "could not open data file".
    vector_cache_config().block_source_cache()
}

/// Decode a contiguous row range of one vector column into raw little-endian
/// row-major bytes.
async fn read_vector_block(
    entry: &CachedFile,
    location: &StorePath,
    field: &FieldRef,
    dim: usize,
    elem: block::VectorElem,
    indices: &[u64],
) -> Option<Vec<u8>> {
    let schema: SchemaRef = Arc::new(Schema::new(vec![field.as_ref().clone()]));
    let names = vec![field.name().clone()];
    let batches = match &entry.source {
        FileSource::Vortex { file, session } => {
            take_rows_block(file, location, session, indices, &schema, &names)
                .await
                .ok()?
        }
        FileSource::Parquet {
            store,
            location,
            size,
        } => take_rows_parquet_block(store, location, *size, indices, &schema, &names)
            .await
            .ok()?,
    };
    let row_bytes = dim * elem.size();
    let mut out = Vec::with_capacity(indices.len() * row_bytes);
    for batch in batches {
        let rows = batch.num_rows();
        if rows == 0 {
            continue;
        }
        let array = batch.column(0);
        let flat = block::chunk_values(array, rows, dim)?;
        match elem {
            block::VectorElem::F32 => {
                for value in flat.as_primitive::<Float32Type>().values() {
                    out.extend_from_slice(&value.to_le_bytes());
                }
            }
            block::VectorElem::F64 => {
                for value in flat.as_primitive::<Float64Type>().values() {
                    out.extend_from_slice(&value.to_le_bytes());
                }
            }
        }
        if out.len() > indices.len() * row_bytes {
            return None;
        }
    }
    (out.len() == indices.len() * row_bytes).then_some(out)
}

struct BlockSource {
    entry: Arc<CachedFile>,
    location: StorePath,
    field: FieldRef,
    elem: block::VectorElem,
    dim: usize,
    row_bytes: usize,
    rows: usize,
    block_rows: usize,
    /// Identity of this file/column/layout in the generic decoded-block cache.
    cache_key_prefix: String,
}

impl BlockSource {
    fn new(
        entry: Arc<CachedFile>,
        location: StorePath,
        field: &FieldRef,
    ) -> Option<Self> {
        let elem = block::vector_elem(field.data_type())?;
        let dim = match field.data_type() {
            DataType::FixedSizeList(_, dim) if *dim > 0 => *dim as usize,
            _ => return None,
        };
        let source_hash = namespaced_index_source_hash(&entry.namespace, &location);
        let field_hash = {
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            field.name().hash(&mut hasher);
            field.data_type().hash(&mut hasher);
            hasher.finish()
        };
        // Include the store namespace in `source_hash`, and include the
        // block layout in the key: changing `block_rows` changes block
        // boundaries, so blocks built under another layout must not be reused.
        let rows = entry.index.rows;
        let row_bytes = dim * elem.size();
        let block_rows = block_rows_for(row_bytes);
        let cache_key_prefix = format!(
            "{source_hash:016x}/{field_hash:016x}/v{DECODED_BLOCK_LAYOUT_VERSION}/b{block_rows}/r{row_bytes}/n{rows}"
        );
        Some(Self {
            entry,
            location,
            field: Arc::clone(field),
            elem,
            dim,
            row_bytes,
            rows,
            block_rows,
            cache_key_prefix,
        })
    }

    fn block_id(&self, row: u64) -> Option<u32> {
        let id = row / self.block_rows as u64;
        (id <= u32::MAX as u64).then_some(id as u32)
    }

    fn cache_key(&self, block: u32) -> String {
        format!("{}/{block}", self.cache_key_prefix)
    }

    fn rows_in_block(&self, block: u32) -> Option<usize> {
        let start = block as usize * self.block_rows;
        if start >= self.rows {
            return None;
        }
        Some((start + self.block_rows).min(self.rows) - start)
    }

    fn block_byte_len(&self, block: u32) -> Option<usize> {
        self.rows_in_block(block)?.checked_mul(self.row_bytes)
    }

    fn has_cached_block(&self, block: u32) -> bool {
        decoded_block_cache().contains(DECODED_BLOCK_NAMESPACE, &self.cache_key(block))
    }

    fn cached_block(&self, block: u32) -> Option<DecodedBlock> {
        let expected_len = self.block_byte_len(block)?;
        let block_bytes =
            decoded_block_cache().get(DECODED_BLOCK_NAMESPACE, &self.cache_key(block))?;
        (block_bytes.len() == expected_len).then_some(block_bytes)
    }

    fn cache_block(&self, block: u32, bytes: &[u8]) -> Option<()> {
        if !decoded_block_cache().enabled()
            || bytes.len() != self.block_byte_len(block)?
        {
            return None;
        }
        let cached = decoded_block_cache().put_slice(
            DECODED_BLOCK_NAMESPACE,
            &self.cache_key(block),
            bytes,
        );
        cached.then_some(())
    }

    /// Read a contiguous physical row range in one format-level scan.
    ///
    /// This is the format-independent read primitive behind exact candidate
    /// scoring: `CachedFile` dispatches to the Vortex or Parquet reader and the
    /// caller receives row-major little-endian vector bytes.
    fn read_row_range(&self, start: usize, end: usize) -> Option<Vec<u8>> {
        if start >= end || end > self.rows {
            return None;
        }
        let rows: Vec<u64> = (start..end).map(|row| row as u64).collect();
        let bytes = GLOBAL_RUNTIME.block_on(read_vector_block(
            &self.entry,
            &self.location,
            &self.field,
            self.dim,
            self.elem,
            &rows,
        ))?;
        (bytes.len() == (end - start) * self.row_bytes).then_some(bytes)
    }

    /// Read many scattered rows with one `take` per row window.
    ///
    /// A candidate set (exact re-rank) is spread over the whole file, so
    /// reading each row through its decoded block costs one file-level
    /// `take` per 32-256 row block.  Grouping the rows into windows lets the
    /// file format resolve all rows of a window in one scan instead.
    fn take_batch(&self, indices: &[u64]) -> Option<Vec<Arc<[u8]>>> {
        const WINDOW_ROWS: u64 = u64::MAX / 2;
        if indices.is_empty() {
            return Some(Vec::new());
        }
        let mut order: Vec<(u64, usize)> = indices
            .iter()
            .copied()
            .enumerate()
            .map(|(position, row)| (row, position))
            .collect();
        order.sort_unstable_by_key(|(row, _)| *row);
        let mut out: Vec<Option<Arc<[u8]>>> = vec![None; indices.len()];
        let mut start = 0usize;
        while start < order.len() {
            let window = order[start].0 / WINDOW_ROWS;
            let mut end = start + 1;
            while end < order.len() && order[end].0 / WINDOW_ROWS == window {
                end += 1;
            }
            let rows: Vec<u64> = order[start..end].iter().map(|(row, _)| *row).collect();
            let bytes = GLOBAL_RUNTIME.block_on(read_vector_block(
                &self.entry,
                &self.location,
                &self.field,
                self.dim,
                self.elem,
                &rows,
            ))?;
            if bytes.len() != rows.len() * self.row_bytes {
                return None;
            }
            for (slot, (_, position)) in order[start..end].iter().enumerate() {
                let begin = slot * self.row_bytes;
                let chunk = &bytes[begin..begin + self.row_bytes];
                out[*position] = Some(Arc::from(chunk));
            }
            start = end;
        }
        out.into_iter().collect()
    }

    fn take(&self, indices: &[u64], field: &FieldRef) -> Option<ArrayRef> {
        if field.data_type() != self.field.data_type() {
            return None;
        }
        let rows = self.take_batch(indices)?;
        block::take_rows_from_bytes(field, self.dim, self.elem, &rows)
    }

    /// Score selected rows without materialising per-row `Arc`s, Arrow arrays
    /// or intermediate `Vec<f32>` values.  Rows are resolved by one physical
    /// row-selection scan through the format-independent reader.
    ///
    /// Single-query reads deliberately do not expand sparse candidates into
    /// full logical blocks: on a high-dimensional column that would decode
    /// several times more vector bytes than a row-selection scan.
    fn score_rows(
        &self,
        indices: &[u64],
        query: &[f32],
        ascending: bool,
    ) -> Option<Vec<f32>> {
        if indices.is_empty() {
            return Some(Vec::new());
        }
        let mut order: Vec<usize> = (0..indices.len()).collect();
        order.sort_unstable_by_key(|&position| indices[position]);
        let sorted: Vec<u64> = order.iter().map(|&position| indices[position]).collect();
        let bytes = GLOBAL_RUNTIME.block_on(read_vector_block(
            &self.entry,
            &self.location,
            &self.field,
            self.dim,
            self.elem,
            &sorted,
        ))?;
        if bytes.len() != sorted.len() * self.row_bytes {
            return None;
        }
        let mut scores = vec![0.0f32; indices.len()];
        for (slot, &position) in order.iter().enumerate() {
            let start = slot * self.row_bytes;
            let row = &bytes[start..start + self.row_bytes];
            scores[position] =
                block::score_row_bytes(self.dim, self.elem, row, query, ascending)?;
        }
        Some(scores)
    }

    /// Score the requests of one logical block from its decoded bytes.
    fn score_block(
        &self,
        scores: &mut [f32],
        block_bytes: &[u8],
        requests: &[(usize, usize, u32)],
        queries: &[Vec<f32>],
        ascending: bool,
        order: &[usize],
        range: std::ops::Range<usize>,
    ) -> Option<()> {
        for &position in order.get(range)? {
            let request = requests[position];
            let query = queries.get(request.0)?;
            let local_row = (request.2 as usize) % self.block_rows;
            let offset = local_row.checked_mul(self.row_bytes)?;
            let row = block_bytes.get(offset..offset.checked_add(self.row_bytes)?)?;
            scores[position] =
                block::score_row_bytes(self.dim, self.elem, row, query, ascending)?;
        }
        Some(())
    }
}

#[derive(Clone)]
pub struct VectorBlockSource {
    entry: Arc<CachedFile>,
    blocks: Arc<BlockSource>,
    vector_field: FieldRef,
}

/// Opened decoded-block sources, by data file and column layout.
///
/// Every query of a table opens the same few sources (one per hash bucket);
/// the entry and block cache themselves are already cached, so this only
/// saves the per-query cache lookups (~0.08 ms for four buckets).  Data files
/// are immutable and the key includes the location, the key columns/types and
/// the vector field, so a compaction (new file names) simply misses.
/// `LAKESOUL_VECTOR_BLOCK_SOURCE_CACHE=0` disables it.
/// Cached [`VectorBlockSource`]s plus their insertion order.  The cap keeps
/// the pinned key-index mappings of very wide tables bounded: a source is
/// only useful while its table is being queried, so evicting the oldest entry
/// costs one re-open.
static BLOCK_SOURCES: LazyLock<std::sync::Mutex<SourceCache>> =
    LazyLock::new(|| std::sync::Mutex::new(SourceCache::default()));

/// Maximum number of cached sources (one per data file and column layout).
const BLOCK_SOURCE_CACHE_ENTRIES: usize = 16;

#[derive(Default)]
struct SourceCache {
    entries: std::collections::HashMap<String, Arc<VectorBlockSource>>,
    order: std::collections::VecDeque<String>,
}

impl SourceCache {
    fn get(&self, key: &str) -> Option<Arc<VectorBlockSource>> {
        self.entries.get(key).cloned()
    }

    fn insert(&mut self, key: String, source: Arc<VectorBlockSource>) {
        while self.entries.len() >= BLOCK_SOURCE_CACHE_ENTRIES {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        if self.entries.insert(key.clone(), source).is_none() {
            self.order.push_back(key);
        }
    }
}

fn block_source_cache_enabled() -> bool {
    !std::env::var("LAKESOUL_VECTOR_BLOCK_SOURCE_CACHE").is_ok_and(|value| value == "0")
}

impl VectorBlockSource {
    /// Cached variant of [`Self::open`]: the same data file and column layout
    /// resolves to the same source for the life of the process.
    pub async fn open_cached(
        store: Arc<dyn ObjectStore>,
        location: &StorePath,
        format: PhysicalFormat,
        key_columns: &[String],
        key_types: &[DataType],
        vector_field: &FieldRef,
    ) -> Option<Arc<Self>> {
        if !block_source_cache_enabled() {
            return Self::open(
                store,
                location,
                format,
                key_columns,
                key_types,
                vector_field,
            )
            .await
            .map(Arc::new);
        }
        let namespace = store_cache_namespace(&store);
        let key = {
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            // Two object stores commonly serve the same relative path, so the
            // cache key has to include the store identity: without it the
            // second store would be answered with the first store's source,
            // including its mmapped key index and decoded blocks.
            namespace.token().hash(&mut hasher);
            location.as_ref().hash(&mut hasher);
            key_columns.hash(&mut hasher);
            for data_type in key_types {
                data_type.hash(&mut hasher);
            }
            vector_field.name().hash(&mut hasher);
            vector_field.data_type().hash(&mut hasher);
            format!("{:016x}", hasher.finish())
        };
        if let Ok(cache) = BLOCK_SOURCES.lock()
            && let Some(source) = cache.get(&key)
        {
            return Some(source);
        }
        let source = Arc::new(
            Self::open(
                store,
                location,
                format,
                key_columns,
                key_types,
                vector_field,
            )
            .await?,
        );
        if let Ok(mut cache) = BLOCK_SOURCES.lock() {
            cache.insert(key, Arc::clone(&source));
        }
        Some(source)
    }

    /// Open the key index and the decoded-block cache of one data file.
    pub async fn open(
        store: Arc<dyn ObjectStore>,
        location: &StorePath,
        format: PhysicalFormat,
        key_columns: &[String],
        key_types: &[DataType],
        vector_field: &FieldRef,
    ) -> Option<Self> {
        if !block_source_enabled() {
            return None;
        }
        // Exact re-ranking reads candidate blocks, the key index and the data
        // file footer through thousands of small one-shot requests.  The page
        // cache's per-request bookkeeping costs more than those reads, and the
        // pages it keeps would evict the decoded blocks from the same budget.
        // The cache identity (namespace, index fingerprint, decoded-block
        // locations) stays on `store`; the IO handle is the raw store behind it.
        let io_store = crate::object_store::raw_store_alias(&store);
        let mut session: Option<VortexSession> = None;
        let entry = match get_or_load_file(
            Arc::clone(&store),
            Some(Arc::clone(&io_store)),
            location.clone(),
            format,
            key_columns,
            key_types,
            &HashMap::new(),
            &mut session,
        )
        .await
        {
            Ok(Some(entry)) => entry,
            Ok(None) => {
                open_block_file_without_cache(
                    store,
                    io_store,
                    location.clone(),
                    format,
                    key_columns,
                    key_types,
                )
                .await?
            }
            Err(_) => return None,
        };
        if entry.index.has_row_ids() {
            return None;
        }
        let blocks = Arc::new(BlockSource::new(
            Arc::clone(&entry),
            location.clone(),
            vector_field,
        )?);
        Some(Self {
            entry,
            blocks,
            vector_field: Arc::clone(vector_field),
        })
    }

    /// The stored vector of every key, in input order.
    ///
    /// `None` when any key does not resolve to exactly one row of the file:
    /// more than one row means several versions the merge path has to decide,
    /// none means the index and the data file disagree.
    pub fn take(&self, keys: &[IndexKey]) -> Option<arrow::array::ArrayRef> {
        if keys.is_empty() {
            return None;
        }
        // The candidate keys are not sorted (they arrive in index-distance
        // order); the locator's monotonic search needs them sorted, and the
        // block read has to answer in the original order.
        let mut order: Vec<u32> = (0..keys.len() as u32).collect();
        order.sort_unstable_by(|left, right| {
            keys[*left as usize]
                .as_bytes()
                .cmp(keys[*right as usize].as_bytes())
        });
        let sorted: Vec<&[u8]> = order
            .iter()
            .map(|position| keys[*position as usize].as_bytes())
            .collect();
        let rows = self.entry.index.one_row_per_prefix(&sorted)?;
        let mut indices = vec![0u64; keys.len()];
        for (slot, position) in order.iter().enumerate() {
            indices[*position as usize] = u64::from(rows[slot]);
        }
        self.blocks.take(&indices, &self.vector_field)
    }

    /// Which of the given candidate keys resolve to exactly one row of this
    /// file.
    ///
    /// `sorted_keys` must be sorted ascending (the locator walks the index
    /// monotonically).  `None` per key means zero rows or several rows: the
    /// merge-on-read path has to decide those.
    pub fn lookup_rows(&self, sorted_keys: &[&[u8]]) -> Vec<Option<u32>> {
        self.entry.index.rows_per_prefix_lenient(sorted_keys)
    }

    /// Like [`Self::lookup_rows`], but reports whether a key is missing from
    /// this file or occurs several times in it.
    pub fn lookup_matches(&self, sorted_keys: &[&[u8]]) -> Vec<PrefixMatch> {
        self.entry.index.prefix_matches(sorted_keys)
    }

    /// The stored vector of every given row, in input order.
    pub fn take_rows(&self, rows: &[u32]) -> Option<arrow::array::ArrayRef> {
        if rows.is_empty() {
            return None;
        }
        let indices: Vec<u64> = rows.iter().map(|row| u64::from(*row)).collect();
        self.blocks.take(&indices, &self.vector_field)
    }

    /// Exact L2/IP scores of the given keys' stored vectors.
    ///
    /// Same lookup as [`Self::take`] but without building an Arrow array per
    /// query: the batch re-rank only needs the scores, so the rows are read and
    /// reduced in place.  `None` when a key does not resolve to exactly one row
    /// (the merge path has to decide versions) or the block cache cannot serve it.
    pub fn score_keys(
        &self,
        keys: &[IndexKey],
        query: &[f32],
        ascending: bool,
    ) -> Option<Vec<f32>> {
        if keys.is_empty() {
            return Some(Vec::new());
        }
        let mut order: Vec<u32> = (0..keys.len() as u32).collect();
        order.sort_unstable_by(|left, right| {
            keys[*left as usize]
                .as_bytes()
                .cmp(keys[*right as usize].as_bytes())
        });
        let sorted: Vec<&[u8]> = order
            .iter()
            .map(|position| keys[*position as usize].as_bytes())
            .collect();
        let rows = self.entry.index.one_row_per_prefix(&sorted)?;
        let mut indices = vec![0u64; keys.len()];
        for (slot, position) in order.iter().enumerate() {
            indices[*position as usize] = u64::from(rows[slot]);
        }
        self.blocks.score_rows(&indices, query, ascending)
    }
    /// Score many queries' candidates, grouped by physical block and row.
    ///
    /// Cache hits are read directly from the local decoded-block cache.
    /// Consecutive cache misses are coalesced into one format-level row scan
    /// (up to [`BLOCK_FILL_BYTES`]) so adjacent logical blocks do not decode
    /// the same underlying Vortex chunk or Parquet page twice, then the scanned
    /// bytes are stored back per block.  This is format-independent: the
    /// dispatch lives behind [`read_vector_block`].
    /// Returned scores retain `requests` order; query/candidate slots are
    /// caller-owned identifiers. This method must run on a blocking worker.
    pub fn score_batch_rows(
        &self,
        requests: &[(usize, usize, u32)],
        queries: &[Vec<f32>],
        ascending: bool,
        cancel: &std::sync::atomic::AtomicBool,
    ) -> Option<(Vec<f32>, u64)> {
        if requests.is_empty() {
            return Some((Vec::new(), 0));
        }
        let mut order: Vec<usize> = (0..requests.len()).collect();
        order.sort_unstable_by_key(|&i| requests[i].2);
        let mut scores = vec![0.0f32; requests.len()];
        let mut blocks_processed = 0u64;

        // Sorted requests form contiguous physical-block runs.
        let mut block_plans: Vec<(u32, usize, usize)> = Vec::new();
        let mut cursor = 0usize;
        while cursor < order.len() {
            if cancel.load(AtomicOrdering::Acquire) {
                return None;
            }
            let row = requests[order[cursor]].2 as u64;
            if row as usize >= self.blocks.rows {
                return None;
            }
            let block_id = self.blocks.block_id(row)?;
            let start = cursor;
            cursor += 1;
            while cursor < order.len() {
                let next_row = requests[order[cursor]].2 as u64;
                if next_row as usize >= self.blocks.rows {
                    return None;
                }
                if self.blocks.block_id(next_row)? != block_id {
                    break;
                }
                cursor += 1;
            }
            block_plans.push((block_id, start, cursor));
        }

        let mut index = 0usize;
        while index < block_plans.len() {
            if cancel.load(AtomicOrdering::Acquire) {
                return None;
            }
            let (block_id, start, end) = block_plans[index];
            if let Some(decoded) = self.blocks.cached_block(block_id) {
                self.blocks.score_block(
                    &mut scores,
                    decoded.as_ref(),
                    requests,
                    queries,
                    ascending,
                    &order,
                    start..end,
                )?;
                blocks_processed += 1;
                index += 1;
                continue;
            }

            // Coalesce a run of uncached, physically adjacent blocks into one
            // reader scan, bounded by bytes so temporary memory stays small.
            let first_block = block_id;
            let mut last_block = block_id;
            let mut group_bytes = self.blocks.block_byte_len(block_id)?;
            let mut next = index + 1;
            while next < block_plans.len() {
                let next_block = block_plans[next].0;
                if next_block != last_block.checked_add(1)? {
                    break;
                }
                if self.blocks.has_cached_block(next_block) {
                    break;
                }
                let next_bytes = self.blocks.block_byte_len(next_block)?;
                let Some(total) = group_bytes.checked_add(next_bytes) else {
                    break;
                };
                if total > BLOCK_FILL_BYTES {
                    break;
                }
                group_bytes = total;
                last_block = next_block;
                next += 1;
            }

            let first_row = first_block as usize * self.blocks.block_rows;
            let end_row = (last_block as usize + 1)
                .checked_mul(self.blocks.block_rows)?
                .min(self.blocks.rows);
            let bytes = self.blocks.read_row_range(first_row, end_row)?;
            for plan in &block_plans[index..next] {
                let (block, start, end) = *plan;
                let block_start = block as usize * self.blocks.block_rows;
                let offset = block_start
                    .checked_sub(first_row)?
                    .checked_mul(self.blocks.row_bytes)?;
                let length = self.blocks.block_byte_len(block)?;
                let block_bytes = bytes.get(offset..offset.checked_add(length)?)?;
                self.blocks.score_block(
                    &mut scores,
                    block_bytes,
                    requests,
                    queries,
                    ascending,
                    &order,
                    start..end,
                )?;
                // Fill the cache after scoring; a failed/disabled cache write
                // never affects correctness or the current scan.
                let _ = self.blocks.cache_block(block, block_bytes);
                blocks_processed += 1;
            }
            index = next;
        }
        Some((scores, blocks_processed))
    }

    /// Exact L2/IP scores of already-resolved rows of this file.
    ///
    /// The multi-file exact batch resolves a key to `(file, row)` once and
    /// then scores both single- and multi-file buckets through the same block
    /// cache path.
    pub fn score_rows(
        &self,
        rows: &[u32],
        query: &[f32],
        ascending: bool,
    ) -> Option<Vec<f32>> {
        let indices: Vec<u64> = rows.iter().map(|row| u64::from(*row)).collect();
        self.blocks.score_rows(&indices, query, ascending)
    }
}

/// Read the stored vectors of candidate keys that live in exactly one file of
/// their bucket.
///
/// `sources` are the bucket's data files.  A candidate key that resolves in
/// none of them, or in more than one — the key has several versions and the
/// merge-on-read path has to pick the visible one — makes the whole call return
/// `None`, so the caller falls back to the reader path.  Buckets that hold
/// several append-only files therefore use the direct block read instead of
/// requiring compaction down to one file per bucket.
///
/// A key unique to one file is read from that file's decoded blocks; the
/// caller's key order is preserved so the distances stay aligned with the
/// candidate order.
pub fn take_multi_file(
    sources: &[std::sync::Arc<VectorBlockSource>],
    keys: &[IndexKey],
) -> Option<arrow::array::ArrayRef> {
    take_multi_file_ranked(sources, &[], keys)
}

/// Like [`take_multi_file`], but a key that several files hold is read from
/// the file with the strictly greatest rank.
///
/// `ranks` (one per source, e.g. the catalog revision of the newest index
/// segment covering that file) order the bucket's files by commit age: the
/// newest version of a key shadows the older ones in the merge-on-read view,
/// so reading the greatest rank reproduces the visible row without touching
/// the reader path.  A tie for the greatest rank means the age order is
/// unknown and the call returns `None` (the caller falls back).  An empty
/// `ranks` keeps the conservative behaviour: only keys unique to one file
/// resolve.
pub fn take_multi_file_ranked(
    sources: &[std::sync::Arc<VectorBlockSource>],
    ranks: &[u64],
    keys: &[IndexKey],
) -> Option<arrow::array::ArrayRef> {
    if keys.is_empty() || sources.is_empty() {
        return None;
    }
    if !ranks.is_empty() && ranks.len() != sources.len() {
        return None;
    }
    if sources.len() == 1 {
        return sources[0].take(keys);
    }
    // The locator wants sorted keys; the answer must come back in the caller's
    // order (the candidates arrive in index-distance order).
    let mut order: Vec<u32> = (0..keys.len() as u32).collect();
    order.sort_unstable_by(|left, right| {
        keys[*left as usize]
            .as_bytes()
            .cmp(keys[*right as usize].as_bytes())
    });
    let sorted: Vec<&[u8]> = order
        .iter()
        .map(|position| keys[*position as usize].as_bytes())
        .collect();
    // Which file owns each candidate.  Several owners mean several versions:
    // without ranks only the merge path may resolve them; with ranks the
    // strictly newest one wins and a tie falls back.
    let mut owner: Vec<Option<(usize, u32)>> = vec![None; keys.len()];
    let mut owner_rank: Vec<u64> = vec![0; keys.len()];
    let mut tied: Vec<bool> = vec![false; keys.len()];
    for (source_index, source) in sources.iter().enumerate() {
        let rank = ranks.get(source_index).copied().unwrap_or(0);
        for (slot, row) in source.lookup_rows(&sorted).into_iter().enumerate() {
            let Some(row) = row else { continue };
            let position = order[slot] as usize;
            match owner[position] {
                None => {
                    owner[position] = Some((source_index, row));
                    owner_rank[position] = rank;
                }
                Some(_) if !ranks.is_empty() => {
                    if rank > owner_rank[position] {
                        owner[position] = Some((source_index, row));
                        owner_rank[position] = rank;
                        tied[position] = false;
                    } else if rank == owner_rank[position] {
                        tied[position] = true;
                    }
                }
                Some(_) => return None,
            }
        }
    }
    if tied.iter().any(|is_tied| *is_tied) {
        return None;
    }
    // One block read per file, in the caller's key order.
    let mut per_source: Vec<Vec<u32>> = vec![Vec::new(); sources.len()];
    for resolved in &owner {
        let (source_index, row) = (*resolved)?;
        per_source[source_index].push(row);
    }
    let mut arrays: Vec<arrow::array::ArrayRef> = Vec::new();
    let mut array_of_source = vec![usize::MAX; sources.len()];
    for (source_index, rows) in per_source.iter().enumerate() {
        if rows.is_empty() {
            continue;
        }
        array_of_source[source_index] = arrays.len();
        arrays.push(sources[source_index].take_rows(rows)?);
    }
    let mut cursors = vec![0usize; sources.len()];
    let mut interleave_indices: Vec<(usize, usize)> = Vec::with_capacity(keys.len());
    for resolved in &owner {
        let (source_index, _row) = (*resolved)?;
        let local = cursors[source_index];
        cursors[source_index] += 1;
        interleave_indices.push((array_of_source[source_index], local));
    }
    let refs: Vec<&dyn arrow::array::Array> =
        arrays.iter().map(|array| array.as_ref()).collect();
    arrow::compute::interleave(&refs, &interleave_indices).ok()
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::prelude::{col, lit};
    use datafusion_expr::Expr;
    use smallvec::smallvec;
    use std::collections::HashMap;

    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::record_batch::RecordBatch;
    use arrow::row::{RowConverter, SortField};
    use datafusion::datasource::file_format::FileFormat;
    use datafusion::datasource::file_format::parquet::ParquetFormat;
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
    use datafusion::datasource::table_schema::TableSchema;
    use datafusion::execution::SessionState;
    use datafusion::execution::memory_pool::{
        GreedyMemoryPool, MemoryConsumer, MemoryPool,
    };
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use futures::StreamExt;
    use object_store::ObjectMeta;
    use object_store::local::LocalFileSystem;
    use object_store::path::Path as ObjectPath;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::RowSelector;
    use std::sync::Arc;
    use url::Url;

    use super::{
        IndexCursor, IndexWriter, Key, KeyConstraint, KeyValue, LakeSoulIOConfig,
        MmapIndex, PhysicalFormat, VectorBlockSource, collect_candidate_rows,
        extract_key_constraints, extract_key_constraints_with_cap, extract_pk_candidates,
        key_values_to_arrays, row_selection,
    };

    /// Two object stores commonly serve identical relative paths; a key index
    /// or decoded-block source resolved from one of them must never be reused
    /// for the other, or a query would read the wrong store's vectors.
    #[tokio::test]
    async fn vector_block_source_cache_is_scoped_to_object_store() {
        use arrow::array::{FixedSizeListBuilder, Float32Builder};
        use bytes::Bytes;
        use lakesoul_vector::IndexKey;
        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use object_store::{ObjectStoreExt, path::Path};

        async fn put_vector_file(store: &InMemory, vector: [f32; 2]) {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new(
                    "vec",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        2,
                    ),
                    false,
                ),
            ]));
            let mut vectors = FixedSizeListBuilder::new(Float32Builder::new(), 2);
            vectors.values().append_slice(&vector);
            vectors.append(true);
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                    Arc::new(vectors.finish()) as ArrayRef,
                ],
            )
            .unwrap();
            let mut bytes = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            store
                .put(&Path::from("same/path.parquet"), Bytes::from(bytes).into())
                .await
                .unwrap();
        }

        let first = Arc::new(InMemory::new());
        let second = Arc::new(InMemory::new());
        put_vector_file(&first, [1.0, 0.0]).await;
        put_vector_file(&second, [0.0, 1.0]).await;
        let first_store: Arc<dyn ObjectStore> = first;
        let second_store: Arc<dyn ObjectStore> = second;
        let field = Arc::new(Field::new(
            "vec",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                2,
            ),
            false,
        ));
        let location = Path::from("same/path.parquet");
        let types = vec![DataType::Int64];
        let columns = vec!["id".to_string()];
        let first_source = VectorBlockSource::open_cached(
            Arc::clone(&first_store),
            &location,
            PhysicalFormat::Parquet,
            &columns,
            &types,
            &field,
        )
        .await
        .expect("first store PK and decoded-block source");
        let second_source = VectorBlockSource::open_cached(
            Arc::clone(&second_store),
            &location,
            PhysicalFormat::Parquet,
            &columns,
            &types,
            &field,
        )
        .await
        .expect("second store PK and decoded-block source");
        assert!(
            !Arc::ptr_eq(&first_source, &second_source),
            "the block-source cache must not reuse one object store's source for another"
        );
        let row_converter =
            RowConverter::new(vec![SortField::new(DataType::Int64)]).unwrap();
        let id_array: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let encoded = row_converter.convert_columns(&[id_array]).unwrap();
        let key_bytes = encoded.row(0).data().to_vec();
        let keys = vec![IndexKey::new(&key_bytes)];
        let first_keys = keys.clone();
        let first_score = tokio::task::spawn_blocking(move || {
            first_source
                .score_keys(&first_keys, &[1.0, 0.0], true)
                .unwrap()[0]
        })
        .await
        .unwrap();
        let second_score = tokio::task::spawn_blocking(move || {
            second_source.score_keys(&keys, &[1.0, 0.0], true).unwrap()[0]
        })
        .await
        .unwrap();
        assert_eq!(first_score, 0.0);
        assert_eq!(second_score, 2.0);
    }

    /// The decoded-block reader reads the data file on the raw store behind a
    /// read-through cache, not through the cache.  Two stores serve the same
    /// path with different vectors: the key index is resolved on the "cached"
    /// store, so a block fetched through it would return `[1, 0]` (score 0);
    /// the raw store's `[9, 0]` (score 64) proves which handle served the read.
    #[tokio::test]
    async fn vector_block_reads_use_the_raw_store_behind_a_cache() {
        use arrow::array::{FixedSizeListBuilder, Float32Builder};
        use bytes::Bytes;
        use lakesoul_vector::IndexKey;
        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use object_store::{ObjectStoreExt, path::Path};

        async fn put_vector_file(store: &InMemory, vector: [f32; 2]) {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new(
                    "vec",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, true)),
                        2,
                    ),
                    false,
                ),
            ]));
            let mut vectors = FixedSizeListBuilder::new(Float32Builder::new(), 2);
            vectors.values().append_slice(&vector);
            vectors.append(true);
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                    Arc::new(vectors.finish()) as ArrayRef,
                ],
            )
            .unwrap();
            let mut bytes = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            store
                .put(&Path::from("same/path.parquet"), Bytes::from(bytes).into())
                .await
                .unwrap();
        }

        let cached_store = Arc::new(InMemory::new());
        let raw_store = Arc::new(InMemory::new());
        put_vector_file(&cached_store, [1.0, 0.0]).await;
        put_vector_file(&raw_store, [9.0, 0.0]).await;
        let cached: Arc<dyn ObjectStore> = cached_store;
        let raw: Arc<dyn ObjectStore> = raw_store;
        crate::object_store::register_raw_store_alias(&cached, &raw);

        let field = Arc::new(Field::new(
            "vec",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                2,
            ),
            false,
        ));
        let location = Path::from("same/path.parquet");
        let types = vec![DataType::Int64];
        let columns = vec!["id".to_string()];
        let source = VectorBlockSource::open_cached(
            cached,
            &location,
            PhysicalFormat::Parquet,
            &columns,
            &types,
            &field,
        )
        .await
        .expect("block source over a cached store");

        let row_converter =
            RowConverter::new(vec![SortField::new(DataType::Int64)]).unwrap();
        let id_array: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let encoded = row_converter.convert_columns(&[id_array]).unwrap();
        let key_bytes = encoded.row(0).data().to_vec();
        let keys = vec![IndexKey::new(&key_bytes)];
        let score = tokio::task::spawn_blocking(move || {
            source.score_keys(&keys, &[1.0, 0.0], true).unwrap()[0]
        })
        .await
        .unwrap();
        assert_eq!(score, 64.0);
    }

    #[tokio::test]
    async fn vector_block_scores_are_format_independent_and_coalesce_blocks() {
        use arrow::array::{FixedSizeListBuilder, Float32Builder};
        use bytes::Bytes;
        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use object_store::{ObjectStoreExt, path::Path};

        let rows = 1_024usize;
        let dim = 4usize;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "vec",
                DataType::FixedSizeList(
                    Arc::new(Field::new("item", DataType::Float32, true)),
                    dim as i32,
                ),
                false,
            ),
        ]));
        let mut vectors = FixedSizeListBuilder::new(Float32Builder::new(), dim as i32);
        for row in 0..rows {
            vectors.values().append_slice(&[row as f32, 1.0, -1.0, 2.0]);
            vectors.append(true);
        }
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows as i64)) as ArrayRef,
                Arc::new(vectors.finish()) as ArrayRef,
            ],
        )
        .unwrap();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let store = Arc::new(InMemory::new());
        store
            .put(
                &Path::from("vector-scores.parquet"),
                Bytes::from(bytes).into(),
            )
            .await
            .unwrap();
        let store: Arc<dyn ObjectStore> = store;
        let field = Arc::new(Field::new(
            "vec",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                dim as i32,
            ),
            false,
        ));
        let source = VectorBlockSource::open_cached(
            Arc::clone(&store),
            &Path::from("vector-scores.parquet"),
            PhysicalFormat::Parquet,
            &["id".to_string()],
            &[DataType::Int64],
            &field,
        )
        .await
        .expect("vector block source");

        // A direct single-query read returns scores in caller row order.
        let query = [0.5f32, 1.0, -1.0, 2.0];
        let direct = tokio::task::spawn_blocking({
            let source = Arc::clone(&source);
            let query = query.to_vec();
            move || source.score_rows(&[900, 3, 300], &query, true)
        })
        .await
        .unwrap()
        .expect("direct row scores");
        let expected = |row: usize| {
            let stored = [row as f32, 1.0, -1.0, 2.0];
            stored
                .iter()
                .zip(query)
                .map(|(stored, query)| (stored - query).powi(2))
                .sum::<f32>()
        };
        for (score, row) in direct.iter().zip([900usize, 3, 300]) {
            assert!((score - expected(row)).abs() < 1e-5);
        }

        // Inner-product scoring uses the negated dot product in the reader
        // convention; verify the raw-byte path preserves that sign.
        let ip_query = [1.0f32, -2.0, 3.0, 0.5];
        let direct_ip = tokio::task::spawn_blocking({
            let source = Arc::clone(&source);
            let query = ip_query.to_vec();
            move || source.score_rows(&[900, 3, 300], &query, false)
        })
        .await
        .unwrap()
        .expect("direct inner-product scores");
        for (score, row) in direct_ip.iter().zip([900usize, 3, 300]) {
            let stored = [row as f32, 1.0, -1.0, 2.0];
            let expected: f32 = -stored
                .iter()
                .zip(ip_query)
                .map(|(stored, query)| stored * query)
                .sum::<f32>();
            assert!((score - expected).abs() < 1e-5);
        }

        // Batch scoring spans several logical blocks, including repeated rows
        // referenced by multiple queries, and is repeatable on cache hits.
        let queries = vec![query.to_vec(), [9.0f32, 0.0, 0.0, 0.0].to_vec()];
        let requests = vec![
            (0usize, 0usize, 3u32),
            (1, 0, 3),
            (0, 1, 260),
            (1, 1, 511),
            (0, 2, 700),
            (1, 2, 1_020),
            (0, 3, 1_023),
        ];
        for _ in 0..2 {
            let (scores, blocks) = tokio::task::spawn_blocking({
                let source = Arc::clone(&source);
                let requests = requests.clone();
                let queries = queries.clone();
                move || {
                    source.score_batch_rows(
                        &requests,
                        &queries,
                        true,
                        &std::sync::atomic::AtomicBool::new(false),
                    )
                }
            })
            .await
            .unwrap()
            .expect("batch row scores");
            assert!(blocks > 1, "candidate rows span multiple physical blocks");
            for (score, &(query_index, _candidate, row)) in scores.iter().zip(&requests) {
                let stored = [row as f32, 1.0, -1.0, 2.0];
                let expected: f32 = stored
                    .iter()
                    .zip(&queries[query_index])
                    .map(|(stored, query)| (stored - query).powi(2))
                    .sum();
                assert!((score - expected).abs() < 1e-5);
            }
        }
    }

    #[test]
    fn row_selection_covers_exactly_the_indices() {
        let pool = Arc::new(GreedyMemoryPool::new(1 << 20)) as Arc<dyn MemoryPool>;
        let reservation = MemoryConsumer::new("row_selection_test").register(&pool);
        // Rows 1, 2 and 5 of a 7-row file: skip 1, take 2, skip 2, take 1,
        // skip the trailing row.
        let selection = row_selection(&[1, 2, 5], 7, &reservation).unwrap();
        let selectors: Vec<RowSelector> = selection.clone().into();
        assert_eq!(
            selectors,
            vec![
                RowSelector::skip(1),
                RowSelector::select(2),
                RowSelector::skip(2),
                RowSelector::select(1),
                RowSelector::skip(1),
            ],
            "{selection:?}"
        );

        // An empty candidate set selects nothing, and an index past the end
        // is ignored (it cannot come from this file).
        assert_eq!(
            Vec::<RowSelector>::from(row_selection(&[], 7, &reservation).unwrap()),
            vec![RowSelector::skip(7)]
        );
        assert_eq!(
            Vec::<RowSelector>::from(row_selection(&[0, 9], 7, &reservation).unwrap()),
            vec![RowSelector::select(1), RowSelector::skip(6)]
        );
    }

    fn candidates(filters: &[Expr]) -> Option<Vec<i64>> {
        extract_pk_candidates(filters, "id", &DataType::Int64)
    }

    fn string_key(value: &str) -> KeyValue {
        KeyValue::Utf8(value.into())
    }

    fn composite(filters: &[Expr]) -> Option<KeyConstraint> {
        extract_key_constraints(
            filters,
            &[
                ("g".to_string(), DataType::Utf8),
                ("v".to_string(), DataType::Int64),
            ],
        )
    }

    #[test]
    fn extracts_equality() {
        assert_eq!(candidates(&[col("id").eq(lit(7i64))]), Some(vec![7]));
        assert_eq!(candidates(&[lit(9i64).eq(col("id"))]), Some(vec![9]));
    }

    #[test]
    fn extracts_in_list() {
        let filters =
            vec![col("id").in_list(vec![lit(1i64), lit(2i64), lit(3i64)], false)];
        let mut got = candidates(&filters).unwrap();
        got.sort_unstable();
        assert_eq!(got, vec![1, 2, 3]);
    }

    #[test]
    fn extracts_or_of_equalities() {
        let filters = vec![col("id").eq(lit(1i64)).or(col("id").eq(lit(2i64)))];
        let mut got = candidates(&filters).unwrap();
        got.sort_unstable();
        assert_eq!(got, vec![1, 2]);
    }

    #[test]
    fn ignores_non_pk_conjuncts() {
        let filters = vec![col("id").eq(lit(5i64)), col("value").gt(lit(3i64))];
        assert_eq!(candidates(&filters), Some(vec![5]));
    }

    #[test]
    fn bails_on_or_with_non_pk_branch() {
        let filters = vec![col("id").eq(lit(5i64)).or(col("value").gt(lit(3i64)))];
        assert_eq!(candidates(&filters), None);
    }

    #[test]
    fn intersects_and_conjuncts() {
        let filters = vec![
            col("id").in_list(vec![lit(1i64), lit(2i64)], false),
            col("id").eq(lit(2i64)),
        ];
        assert_eq!(candidates(&filters), Some(vec![2]));
    }

    #[test]
    fn ignores_negated_and_unsupported_pk_conditions() {
        assert_eq!(candidates(&[col("id").not_eq(lit(5i64))]), None);
        assert_eq!(candidates(&[col("id").gt(lit(5i64))]), None);
    }

    #[test]
    fn extracts_string_keys() {
        let filters = vec![col("id").eq(lit("abc"))];
        assert_eq!(
            extract_pk_candidates(&filters, "id", &DataType::Utf8),
            None,
            "the wrapper only serves integer keys"
        );
        let constraint =
            extract_key_constraints(&filters, &[("id".to_string(), DataType::Utf8)])
                .unwrap();
        assert_eq!(constraint.columns, vec!["id".to_string()]);
        let expected: Vec<Key> = vec![smallvec![string_key("abc")]];
        assert_eq!(constraint.values, expected);

        let filters = vec![col("id").in_list(vec![lit("a"), lit("b")], false)];
        let constraint =
            extract_key_constraints(&filters, &[("id".to_string(), DataType::Utf8)])
                .unwrap();
        let expected: Vec<Key> =
            vec![smallvec![string_key("a")], smallvec![string_key("b")]];
        let mut got = constraint.values;
        got.sort_unstable();
        assert_eq!(got, expected);
    }

    #[test]
    fn composite_cross_product_cap_is_checked_before_allocation() {
        // Two 2,000-value IN lists have a 4,000,000-row cross product.  The
        // locator must reject it without materializing the product.
        let left = (0..2000).map(lit).collect::<Vec<_>>();
        let right = (0..2000).map(lit).collect::<Vec<_>>();
        let filters = vec![
            col("a").in_list(left, false),
            col("b").in_list(right, false),
        ];
        let keys = [
            ("a".to_string(), DataType::Int64),
            ("b".to_string(), DataType::Int64),
        ];
        assert!(extract_key_constraints_with_cap(&filters, &keys, 1_000_000).is_none());
    }

    #[test]
    fn ignores_mismatched_literal_types() {
        // An integer column constrained by a string literal is not a finite
        // integer set; the locator must fall back instead of pruning wrongly.
        let filters = vec![col("id").eq(lit("abc"))];
        assert_eq!(candidates(&filters), None);
        let constraint =
            extract_key_constraints(&filters, &[("id".to_string(), DataType::Int64)]);
        assert_eq!(constraint, None);
    }

    #[test]
    fn extracts_composite_full_key() {
        let filters = vec![
            col("g").eq(lit("a")),
            col("v").in_list(vec![lit(1i64), lit(2i64)], false),
        ];
        let constraint = composite(&filters).unwrap();
        assert_eq!(constraint.columns, vec!["g".to_string(), "v".to_string()]);
        let expected: Vec<Key> = vec![
            smallvec![string_key("a"), KeyValue::Int(1)],
            smallvec![string_key("a"), KeyValue::Int(2)],
        ];
        let mut got = constraint.values;
        got.sort_unstable();
        assert_eq!(got, expected);
    }

    #[test]
    fn extracts_composite_key_prefix() {
        // Only the first key column is constrained: the candidate set is its
        // values on the prefix, which still lets the index skip file ranges.
        let filters = vec![col("g").eq(lit("a"))];
        let constraint = composite(&filters).unwrap();
        assert_eq!(constraint.columns, vec!["g".to_string()]);
        let expected: Vec<Key> = vec![smallvec![string_key("a")]];
        assert_eq!(constraint.values, expected);
    }

    #[test]
    fn bails_without_key_prefix() {
        // A predicate on a later key column alone says nothing about the
        // prefix, so no candidate set can be built.
        let filters = vec![col("v").eq(lit(1i64))];
        assert_eq!(composite(&filters), None);
    }

    #[test]
    fn bails_on_contradictory_key_conjuncts() {
        let filters = vec![col("g").eq(lit("a")), col("g").eq(lit("b"))];
        assert_eq!(composite(&filters), None);
    }

    #[test]
    fn caps_composite_candidate_count() {
        let first = (0..=super::MAX_PK_CANDIDATES / 100)
            .map(|v| lit(format!("g{v}")))
            .collect::<Vec<_>>();
        let second = (0..100).map(|v| lit(v as i64)).collect::<Vec<_>>();
        let filters = vec![
            col("g").in_list(first, false),
            col("v").in_list(second, false),
        ];
        assert_eq!(composite(&filters), None);
    }

    #[test]
    fn caps_candidate_count() {
        let list = (0..=super::MAX_PK_CANDIDATES)
            .map(|v| lit(v as i64))
            .collect::<Vec<_>>();
        let filters = vec![col("id").in_list(list, false)];
        assert_eq!(candidates(&filters), None);
    }

    fn encode_utf8(value: &str) -> Vec<u8> {
        let converter = RowConverter::new(vec![SortField::new(DataType::Utf8)]).unwrap();
        let array = Arc::new(StringArray::from_iter_values([value])) as ArrayRef;
        let rows = converter.convert_columns(&[array]).unwrap();
        rows.row(0).data().to_vec()
    }

    /// Build an index file the same way the locator does and open it.
    fn build_test_index(keys: &[&str]) -> (tempfile::TempDir, MmapIndex) {
        let converter = RowConverter::new(vec![SortField::new(DataType::Utf8)]).unwrap();
        let array =
            Arc::new(StringArray::from_iter_values(keys.iter().copied())) as ArrayRef;
        let rows = converter.convert_columns(&[array]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.idx");
        let kind_hash = super::index_kind_hash("test");
        let source_hash =
            super::index_source_hash(&object_store::path::Path::from("test"));
        let mut writer =
            IndexWriter::create(&path, kind_hash, source_hash, u64::MAX).unwrap();
        for row in 0..rows.num_rows() {
            writer.push(rows.row(row).data()).unwrap();
        }
        let size = writer.finish().unwrap();
        let file = Arc::new(std::fs::File::open(&path).unwrap());
        let index = MmapIndex::open(file, size, kind_hash, source_hash).unwrap();
        (dir, index)
    }

    #[test]
    fn index_lookup_by_full_key_and_prefix() {
        let (_dir, index) = build_test_index(&["a", "a", "b", "b", "c"]);
        // Prefix ranges are contiguous and include duplicate keys.
        assert_eq!(index.rows_with_prefix(&encode_utf8("a")), vec![0, 1]);
        assert_eq!(index.rows_with_prefix(&encode_utf8("b")), vec![2, 3]);
        assert_eq!(index.rows_with_prefix(&encode_utf8("c")), vec![4]);
        // Missing keys yield an empty range; "ab" must not match "a".
        assert_eq!(index.rows_with_prefix(&encode_utf8("z")), Vec::<u32>::new());
        assert_eq!(
            index.rows_with_prefix(&encode_utf8("ab")),
            Vec::<u32>::new()
        );
    }

    #[test]
    fn bulk_merge_answers_many_sorted_prefixes() {
        let (_dir, index) = build_test_index(&["a", "a", "ab", "b", "b", "c", "e"]);
        // Sorted prefixes, duplicates and a miss: rows come out in row order.
        let prefixes = ["a", "b", "c", "e", "z"].map(encode_utf8);
        let refs: Vec<&[u8]> = prefixes.iter().map(Vec::as_slice).collect();
        assert_eq!(index.rows_with_prefixes(&refs), vec![0, 1, 3, 4, 5, 6]);
        // The merge keeps the per-key prefix semantics: "a" excludes "ab".
        assert_eq!(index.rows_with_prefix(&encode_utf8("a")), vec![0, 1]);
    }

    #[test]
    fn bulk_merge_matches_binary_search_on_many_keys() {
        // A sorted key space and a large candidate set, as an incremental
        // refresh reads it: every 7th key is a candidate.
        let keys: Vec<String> = (0..5_000).map(|i| format!("k{i:05}")).collect();
        let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
        let (_dir, index) = build_test_index(&refs);

        let mut probes: Vec<String> = keys.iter().step_by(7).cloned().collect();
        probes.push("zzz".to_string());
        probes.sort();
        let encoded: Vec<Vec<u8>> = probes.iter().map(|key| encode_utf8(key)).collect();
        let sorted: Vec<&[u8]> = encoded.iter().map(Vec::as_slice).collect();

        let bulk = index.rows_with_prefixes(&sorted);
        let mut expected = Vec::new();
        for prefix in &sorted {
            expected.extend(index.rows_with_prefix(prefix));
        }
        assert_eq!(bulk, expected);
        assert!(!bulk.is_empty());
    }

    #[test]
    fn cursor_merge_answers_sorted_keys_across_batches() {
        let (_dir, index) = build_test_index(&["a", "a", "ab", "b", "c", "c", "d"]);
        let mut cursor = IndexCursor::default();
        let pool = Arc::new(GreedyMemoryPool::new(1 << 20)) as Arc<dyn MemoryPool>;
        let reservation = MemoryConsumer::new("cursor_rows").register(&pool);

        let first = ["a", "b", "c"].map(encode_utf8);
        let refs: Vec<&[u8]> = first.iter().map(Vec::as_slice).collect();
        assert_eq!(
            index
                .rows_with_prefixes_from(&refs, &mut cursor, &reservation)
                .unwrap(),
            vec![0, 1, 3, 4, 5]
        );

        // Duplicate prefixes inside one batch are scanned once.
        let second = ["c", "c", "d"].map(encode_utf8);
        let refs: Vec<&[u8]> = second.iter().map(Vec::as_slice).collect();
        assert_eq!(
            index
                .rows_with_prefixes_from(&refs, &mut cursor, &reservation)
                .unwrap(),
            vec![4, 5, 6]
        );

        // A key repeated across batches re-emits its whole range.
        let third = ["d"].map(encode_utf8);
        let refs: Vec<&[u8]> = third.iter().map(Vec::as_slice).collect();
        assert_eq!(
            index
                .rows_with_prefixes_from(&refs, &mut cursor, &reservation)
                .unwrap(),
            vec![6]
        );

        // A miss advances the cursor without losing later keys.
        let fourth = ["e", "z"].map(encode_utf8);
        let refs: Vec<&[u8]> = fourth.iter().map(Vec::as_slice).collect();
        assert_eq!(
            index
                .rows_with_prefixes_from(&refs, &mut cursor, &reservation)
                .unwrap(),
            Vec::<u64>::new()
        );
    }

    #[test]
    fn index_injects_partition_constants() {
        let columns = vec!["g".to_string(), "day".to_string()];
        let types = vec![DataType::Utf8, DataType::Utf8];
        let defaults = HashMap::from([("day".to_string(), "2026-01-01".to_string())]);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("g", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["a", "a", "b"])) as ArrayRef],
        )
        .unwrap();
        let converter = RowConverter::new(vec![
            SortField::new(DataType::Utf8),
            SortField::new(DataType::Utf8),
        ])
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("constant.idx");
        let kind = super::lookup_index_kind(&columns, &types, &defaults);
        let kind_hash = super::index_kind_hash(&kind);
        let source_hash =
            super::index_source_hash(&object_store::path::Path::from("test"));
        let mut writer =
            IndexWriter::create(&path, kind_hash, source_hash, u64::MAX).unwrap();
        super::index_batch(
            &mut writer,
            &converter,
            &batch,
            &columns,
            &types,
            &defaults,
            &object_store::path::Path::from("test"),
        )
        .unwrap();
        let size = writer.finish().unwrap();
        let file = Arc::new(std::fs::File::open(&path).unwrap());
        let index = MmapIndex::open(file, size, kind_hash, source_hash).unwrap();

        let key_converter = RowConverter::new(vec![
            SortField::new(DataType::Utf8),
            SortField::new(DataType::Utf8),
        ])
        .unwrap();
        let key_array =
            Arc::new(StringArray::from_iter_values(["a", "2026-01-01"])) as ArrayRef;
        let day_array =
            Arc::new(StringArray::from_iter_values(["2026-01-01", "2026-01-01"]))
                as ArrayRef;
        let rows = key_converter
            .convert_columns(&[key_array, day_array])
            .unwrap();
        assert_eq!(index.rows_with_prefix(rows.row(0).data()), vec![0, 1]);
    }

    #[test]
    fn row_id_index_returns_data_rows_in_key_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runs.idx");
        let kind_hash = super::index_kind_hash("test");
        let source_hash =
            super::index_source_hash(&object_store::path::Path::from("test"));
        let entries = vec![
            (encode_utf8("b"), 5u32),
            (encode_utf8("a"), 2u32),
            (encode_utf8("a"), 1u32),
        ];
        let size =
            super::write_index_entries(&path, kind_hash, source_hash, u64::MAX, entries)
                .unwrap();
        let file = Arc::new(std::fs::File::open(&path).unwrap());
        let index = MmapIndex::open(file, size, kind_hash, source_hash).unwrap();
        assert!(index.has_row_ids());
        assert_eq!(index.rows_with_prefix(&encode_utf8("a")), vec![2, 1]);
        assert_eq!(index.rows_with_prefix(&encode_utf8("b")), vec![5]);
    }

    #[test]
    fn sorted_lookup_rows_keep_their_memory_charge_until_last_owner_drops() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let input = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![3, 1, 2])),
                Arc::new(Int64Array::from(vec![30, 10, 20])),
            ],
        )
        .unwrap();
        let pool = Arc::new(GreedyMemoryPool::new(1 << 20)) as Arc<dyn MemoryPool>;
        let ledger = super::MergeMemory::new(
            MemoryConsumer::new("sorted_lookup_batches").register(&pool),
        );
        let scratch = MemoryConsumer::new("sorted_lookup_scratch").register(&pool);
        let charged = ledger.track_batch(input.clone()).unwrap();
        let sorted = super::sort_batches_by_key(
            vec![charged],
            &["id".to_string()],
            &schema,
            &ledger,
            &scratch,
        )
        .unwrap();
        let values = sorted[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.values().as_ref(), &[10, 20, 30]);
        let retained_bytes = pool.reserved();
        assert!(
            retained_bytes >= 6 * std::mem::size_of::<i64>(),
            "the sorted primitive buffers must remain charged"
        );
        let retained = sorted[0].clone();
        drop(sorted);
        assert_eq!(pool.reserved(), retained_bytes);
        drop(retained);
        assert_eq!(pool.reserved(), 0);

        let small_pool = Arc::new(GreedyMemoryPool::new(1)) as Arc<dyn MemoryPool>;
        let ledger = super::MergeMemory::new(
            MemoryConsumer::new("limited_sorted_lookup").register(&small_pool),
        );
        let scratch = MemoryConsumer::new("limited_sort_scratch").register(&small_pool);
        let error = super::sort_batches_by_key(
            vec![input],
            &["id".to_string()],
            &schema,
            &ledger,
            &scratch,
        )
        .unwrap_err();
        assert!(matches!(
            super::locator_error(error),
            datafusion_common::DataFusionError::ResourcesExhausted(_)
        ));
        assert_eq!(small_pool.reserved(), 0);
    }

    #[test]
    fn index_rejects_unsorted_keys() {
        let converter = RowConverter::new(vec![SortField::new(DataType::Utf8)]).unwrap();
        let array = Arc::new(StringArray::from_iter_values(["b", "a"])) as ArrayRef;
        let rows = converter.convert_columns(&[array]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut writer =
            IndexWriter::create(&dir.path().join("unsorted.idx"), 1, 2, u64::MAX)
                .unwrap();
        writer.push(rows.row(0).data()).unwrap();
        assert!(writer.push(rows.row(1).data()).is_err());
    }

    #[test]
    fn index_rejects_corrupt_or_mismatched_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.idx");
        let mut writer = IndexWriter::create(&path, 1, 2, u64::MAX).unwrap();
        writer.push(b"x").unwrap();
        let size = writer.finish().unwrap();

        // Wrong kind/source hash, truncated size and corrupt magic are rejected.
        let file = Arc::new(std::fs::File::open(&path).unwrap());
        assert!(MmapIndex::open(Arc::clone(&file), size, 9, 2).is_none());
        assert!(MmapIndex::open(Arc::clone(&file), size, 1, 9).is_none());
        assert!(MmapIndex::open(Arc::clone(&file), size - 1, 1, 2).is_none());
        drop(file);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[0] = b'X';
        std::fs::write(&path, &bytes).unwrap();
        let file = Arc::new(std::fs::File::open(&path).unwrap());
        assert!(MmapIndex::open(file, size, 1, 2).is_none());
    }

    #[test]
    fn candidate_keys_encode_like_index_rows() {
        let values: Vec<Key> = vec![
            smallvec![string_key("a"), KeyValue::Int(1)],
            smallvec![string_key("a"), KeyValue::Int(2)],
        ];
        let types = [DataType::Utf8, DataType::Int64];
        let arrays = key_values_to_arrays(&values, &types).unwrap();
        let converter =
            RowConverter::new(types.iter().cloned().map(SortField::new).collect())
                .unwrap();
        let rows = converter.convert_columns(&arrays).unwrap();

        // The prefix encoding is a byte prefix of both full-key encodings, so
        // a prefix lookup finds full keys.
        let prefix = encode_utf8("a");
        assert!(rows.row(0).data().starts_with(&prefix));
        assert!(rows.row(1).data().starts_with(&prefix));
        assert_ne!(rows.row(0).data(), rows.row(1).data());
    }

    // ------------------------------------------------------------------
    // Locator consumption contract: errors vs non-applicability, candidate
    // memory accounting and release.  These go through the public entrypoint
    // with a real parquet file, cache and session.
    // ------------------------------------------------------------------

    /// The pk index lives in the shared index disk cache; the data-page cache
    /// is switched on with `LAKESOUL_CACHE`.  Set both once before any locator
    /// lookup; the cache directory is private to this test process.
    fn enable_locator_cache() {
        static ENABLE: std::sync::Once = std::sync::Once::new();
        ENABLE.call_once(|| {
            let cache_dir = std::env::temp_dir().join(format!(
                "lakesoul-pk-locator-test-cache-{}",
                std::process::id()
            ));
            // SAFETY: the test process sets these before any locator use.
            unsafe {
                std::env::set_var("LAKESOUL_CACHE", "1");
                std::env::set_var("LAKESOUL_CACHE_PATH", &cache_dir);
            }
        });
    }

    fn locator_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]))
    }

    fn write_ids_parquet(dir: &std::path::Path, name: &str, ids: &[i64]) -> ObjectMeta {
        write_locator_rows(dir, name, ids, ids, false)
    }

    fn write_locator_rows(
        dir: &std::path::Path,
        name: &str,
        ids: &[i64],
        values: &[i64],
        split_rows: bool,
    ) -> ObjectMeta {
        let schema = locator_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef,
                Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
            ],
        )
        .unwrap();
        let path = dir.join(name);
        let file = std::fs::File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        if split_rows {
            for i in 0..ids.len() {
                writer.write(&batch.slice(i, 1)).unwrap();
                writer.flush().unwrap();
            }
        } else {
            writer.write(&batch).unwrap();
        }
        writer.close().unwrap();
        ObjectMeta {
            location: ObjectPath::from(name),
            last_modified: chrono::DateTime::<chrono::Utc>::from(
                std::time::SystemTime::UNIX_EPOCH,
            ),
            size: std::fs::metadata(&path).unwrap().len(),
            e_tag: None,
            version: None,
        }
    }

    fn locator_session(
        dir: &std::path::Path,
        pool: Arc<dyn MemoryPool>,
    ) -> (SessionState, ObjectStoreUrl) {
        let runtime = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(pool)
                .build()
                .unwrap(),
        );
        runtime.register_object_store(
            &Url::parse("file://").unwrap(),
            Arc::new(LocalFileSystem::new_with_prefix(dir).unwrap()),
        );
        let state =
            SessionContext::new_with_config_rt(SessionConfig::new(), runtime).state();
        (state, ObjectStoreUrl::local_filesystem())
    }

    fn locator_config(
        store_url: ObjectStoreUrl,
        schema: Arc<Schema>,
        meta: ObjectMeta,
    ) -> super::MergeScanInput {
        let source = crate::physical_plan::MergeSource::from_file_path(
            0,
            meta.location.as_ref(),
            false,
        );
        let config = FileScanConfigBuilder::new(
            store_url,
            ParquetFormat::default().file_source(TableSchema::new(schema, Vec::new())),
        )
        .with_file_groups(vec![FileGroup::new(vec![PartitionedFile::new_from_meta(
            meta,
        )])])
        .build();
        super::MergeScanInput { config, source }
    }

    fn id_constraint(ids: impl IntoIterator<Item = i64>) -> KeyConstraint {
        KeyConstraint {
            columns: vec!["id".to_string()],
            values: ids
                .into_iter()
                .map(|id| smallvec![KeyValue::Int(id)])
                .collect(),
        }
    }

    #[test]
    fn accounted_candidate_rows_keep_file_order_and_free_row_ids() {
        let (_dir, index) = build_test_index(&["a", "a", "ab", "b", "c"]);
        let prefixes = ["a", "b", "c"].map(encode_utf8);
        let refs: Vec<&[u8]> = prefixes.iter().map(Vec::as_slice).collect();
        let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024)) as Arc<dyn MemoryPool>;
        let reservation = MemoryConsumer::new("rows").register(&pool);

        let rows =
            collect_candidate_rows(&index, &refs, &refs, true, &reservation).unwrap();
        assert_eq!(rows, vec![0, 1, 3, 4], "ascending file row ids");
        assert!(pool.reserved() >= rows.capacity() * super::CANDIDATE_ROW_BYTES);
        drop(reservation);
        assert_eq!(pool.reserved(), 0, "temporary row ids are released");
    }

    #[test]
    fn candidate_row_growth_reserves_geometric_capacity() {
        let keys = vec!["a"; super::ROW_ID_RESERVE_CHUNK + 1];
        let (_dir, index) = build_test_index(&keys);
        let prefix = encode_utf8("a");
        let refs = [prefix.as_slice()];
        let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024)) as Arc<dyn MemoryPool>;
        let reservation = MemoryConsumer::new("rows").register(&pool);

        let rows =
            collect_candidate_rows(&index, &refs, &refs, true, &reservation).unwrap();
        assert_eq!(rows.len(), keys.len());
        assert!(rows.capacity() > super::ROW_ID_RESERVE_CHUNK);
        assert!(
            pool.reserved() >= rows.capacity() * super::CANDIDATE_ROW_BYTES,
            "the whole geometric capacity is reserved, not only the served rows"
        );
        drop(rows);
        drop(reservation);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn candidate_row_growth_exhaustion_releases_reservations() {
        let keys = vec!["a"; super::ROW_ID_RESERVE_CHUNK + 1];
        let (_dir, index) = build_test_index(&keys);
        let prefix = encode_utf8("a");
        let refs = [prefix.as_slice()];
        // Enough for the first 4096-row allocation, not for the doubling.
        let pool = Arc::new(GreedyMemoryPool::new(40_000)) as Arc<dyn MemoryPool>;
        let reservation = MemoryConsumer::new("rows").register(&pool);

        assert!(
            collect_candidate_rows(&index, &refs, &refs, true, &reservation).is_err()
        );
        drop(reservation);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn row_selection_scratch_is_accounted_and_released() {
        let pool = Arc::new(GreedyMemoryPool::new(1 << 20)) as Arc<dyn MemoryPool>;
        let reservation = MemoryConsumer::new("selection").register(&pool);
        let indices = (0..2049u64).collect::<Vec<_>>();

        let selection = row_selection(&indices, 4096, &reservation).unwrap();
        assert!(
            pool.reserved() > 0,
            "run ranges and retained selectors are charged"
        );
        drop(selection);
        drop(reservation);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn row_selection_scratch_exhaustion_is_an_error() {
        let pool = Arc::new(GreedyMemoryPool::new(1024)) as Arc<dyn MemoryPool>;
        let reservation = MemoryConsumer::new("selection").register(&pool);
        // Every even row is an isolated run, so the selector stream needs one
        // skip and one select per gap, far more than the pool can hold.
        let indices = (0..2048u64).map(|index| index * 2).collect::<Vec<_>>();

        assert!(row_selection(&indices, 4096, &reservation).is_err());
        drop(reservation);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn unreadable_parquet_data_file_is_an_error_not_a_fallback() {
        enable_locator_cache();
        let dir = tempfile::tempdir().unwrap();
        let bad = dir.path().join("corrupt.parquet");
        std::fs::write(&bad, b"not a parquet file").unwrap();
        let meta = ObjectMeta {
            location: ObjectPath::from("corrupt.parquet"),
            last_modified: chrono::DateTime::<chrono::Utc>::from(
                std::time::SystemTime::UNIX_EPOCH,
            ),
            size: std::fs::metadata(&bad).unwrap().len(),
            e_tag: None,
            version: None,
        };
        let pool =
            Arc::new(GreedyMemoryPool::new(16 * 1024 * 1024)) as Arc<dyn MemoryPool>;
        let (state, store_url) = locator_session(dir.path(), Arc::clone(&pool));
        let schema = locator_schema();
        let config = locator_config(store_url, Arc::clone(&schema), meta);
        let io = LakeSoulIOConfig::builder()
            .with_primary_keys(vec!["id".to_string()])
            .build();

        let result = super::try_build_key_inputs(
            &state,
            &io,
            &[config],
            &id_constraint([1]),
            super::MIN_INDEX_ROWS,
        )
        .await;
        assert!(
            result.is_err(),
            "a corrupt data file must propagate, not fall back: {result:?}"
        );
        assert_eq!(pool.reserved(), 0, "failed initialization releases memory");
    }

    #[tokio::test]
    async fn locator_non_applicability_is_not_an_error() {
        enable_locator_cache();
        let dir = tempfile::tempdir().unwrap();
        let meta = write_ids_parquet(dir.path(), "tiny.parquet", &[1, 2, 3]);
        let pool =
            Arc::new(GreedyMemoryPool::new(16 * 1024 * 1024)) as Arc<dyn MemoryPool>;
        let (state, store_url) = locator_session(dir.path(), Arc::clone(&pool));
        let schema = locator_schema();
        let io = LakeSoulIOConfig::builder()
            .with_primary_keys(vec!["id".to_string()])
            .build();

        // Below MIN_INDEX_ROWS the locator declines the optimization.
        let tiny = locator_config(store_url.clone(), Arc::clone(&schema), meta);
        assert!(
            super::try_build_key_inputs(
                &state,
                &io,
                &[tiny],
                &id_constraint([1]),
                super::MIN_INDEX_ROWS,
            )
            .await
            .unwrap()
            .is_none()
        );

        // An unsupported format is declined before any file read.
        let csv = ObjectMeta {
            location: ObjectPath::from("data.csv"),
            last_modified: chrono::DateTime::<chrono::Utc>::from(
                std::time::SystemTime::UNIX_EPOCH,
            ),
            size: 0,
            e_tag: None,
            version: None,
        };
        let csv = locator_config(store_url.clone(), Arc::clone(&schema), csv);
        assert!(
            super::try_build_key_inputs(
                &state,
                &io,
                &[csv],
                &id_constraint([1]),
                super::MIN_INDEX_ROWS,
            )
            .await
            .unwrap()
            .is_none()
        );

        // No candidates or no files means no lookup at all.
        let empty_file = locator_config(
            store_url,
            Arc::clone(&schema),
            ObjectMeta {
                location: ObjectPath::from("empty.parquet"),
                last_modified: chrono::DateTime::<chrono::Utc>::from(
                    std::time::SystemTime::UNIX_EPOCH,
                ),
                size: 0,
                e_tag: None,
                version: None,
            },
        );
        assert!(
            super::try_build_key_inputs(
                &state,
                &io,
                &[empty_file],
                &id_constraint([]),
                super::MIN_INDEX_ROWS,
            )
            .await
            .unwrap()
            .is_none()
        );
        assert!(
            super::try_build_key_inputs(
                &state,
                &io,
                &[],
                &id_constraint([1]),
                super::MIN_INDEX_ROWS,
            )
            .await
            .unwrap()
            .is_none()
        );
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn candidate_replacements_keep_sources_including_pruned_files() {
        use crate::physical_plan::{DedupPolicy, MergeParquetExec};
        use datafusion::common::{ScalarValue, Statistics, stats::Precision};

        enable_locator_cache();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("compactdir")).unwrap();
        let pool = Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024));
        let (state, store) = locator_session(dir.path(), pool);
        let schema = locator_schema();
        let scan = |i, name: &str, ids: &[i64], values: &[i64]| {
            let meta = write_locator_rows(dir.path(), name, ids, values, true);
            let mut scan = locator_config(store.clone(), schema.clone(), meta);
            scan.source.precedence = i;
            scan.source.single_input_bypass = i == 1;
            let mut stats = Statistics::new_unknown(&schema);
            let key = &mut stats.column_statistics[0];
            key.min_value = Precision::Exact(ScalarValue::Int64(ids.first().copied()));
            key.max_value = Precision::Exact(ScalarValue::Int64(ids.last().copied()));
            let group = scan.config.file_groups.remove(0);
            scan.config
                .file_groups
                .push(group.with_statistics(Arc::new(stats)));
            scan
        };
        let scans = vec![
            scan(4, "delta.parquet", &[1, 2, 2], &[11, 20, 21]),
            scan(1, "outside.parquet", &[99], &[99]),
            scan(0, "compactdir/c.parquet", &[1, 3], &[10, 30]),
        ];
        assert_eq!(scans[0].source.dedup, DedupPolicy::Required);
        assert_eq!(scans[2].source.dedup, DedupPolicy::ProvenUnique);
        let io = LakeSoulIOConfig::builder()
            .with_primary_key("id")
            .with_batch_size(1)
            .build();
        let inputs = super::try_build_key_inputs(
            &state,
            &io,
            &scans,
            &id_constraint([1, 2, 3]),
            1,
        )
        .await
        .unwrap()
        .expect("locator applies");
        assert_eq!(inputs.len(), scans.len());
        for (input, scan) in inputs.iter().zip(&scans) {
            assert_eq!(input.source, scan.source);
        }
        assert_eq!(inputs[1].plan.name(), "EmptyExec");
        let merge = MergeParquetExec::new_with_inputs(
            schema,
            inputs,
            io,
            Arc::new(HashMap::new()),
        )
        .unwrap();
        let ctx = SessionContext::new_with_config_rt(
            SessionConfig::new().with_batch_size(1),
            state.runtime_env().clone(),
        );
        let batches = datafusion::physical_plan::collect(Arc::new(merge), ctx.task_ctx())
            .await
            .unwrap();
        let values: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
            })
            .collect();
        assert_eq!(values, [Some(11), Some(21), Some(30)]);
    }

    #[tokio::test]
    async fn candidate_buffer_reservation_follows_retained_batches() {
        enable_locator_cache();
        let dir = tempfile::tempdir().unwrap();
        let ids: Vec<i64> = (0..5_000).collect();
        let meta = write_ids_parquet(dir.path(), "rows.parquet", &ids);
        let pool =
            Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024)) as Arc<dyn MemoryPool>;
        let (state, store_url) = locator_session(dir.path(), Arc::clone(&pool));
        let schema = locator_schema();
        let config = locator_config(store_url, Arc::clone(&schema), meta);
        let io = LakeSoulIOConfig::builder()
            .with_primary_keys(vec!["id".to_string()])
            .build();

        let inputs = super::try_build_key_inputs(
            &state,
            &io,
            &[config],
            &id_constraint([1, 2, 3]),
            super::MIN_INDEX_ROWS,
        )
        .await
        .unwrap()
        .expect("locator applies");
        assert_eq!(inputs.len(), 1);
        assert_eq!(
            pool.reserved(),
            0,
            "planning must not fetch or reserve candidate batches"
        );

        let mut stream = inputs[0].plan.execute(0, state.task_ctx()).unwrap();
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert!(
            pool.reserved() > 0,
            "the streamed batch is charged to the memory pool"
        );
        let column = Arc::clone(batch.column(0));
        drop(stream);
        assert!(
            pool.reserved() > 0,
            "dropping the stream must not release a retained batch"
        );
        drop(inputs);
        assert!(
            pool.reserved() > 0,
            "dropping the plan must not release a retained batch"
        );
        drop(batch);
        assert!(
            pool.reserved() > 0,
            "a retained column slice keeps the shared buffer charged"
        );
        drop(column);
        assert_eq!(
            pool.reserved(),
            0,
            "the last buffer reference releases the reservation"
        );
    }

    #[tokio::test]
    async fn a_large_prefix_match_streams_without_materializing_all_rows() {
        enable_locator_cache();
        let dir = tempfile::tempdir().unwrap();
        let ids = vec![7; 500_000];
        let meta = write_ids_parquet(dir.path(), "duplicates.parquet", &ids);
        // The row ids alone fit; every fetched batch is charged as it is
        // produced, and materializing all 500k rows would exceed the pool.
        let pool =
            Arc::new(GreedyMemoryPool::new(6 * 1024 * 1024)) as Arc<dyn MemoryPool>;
        let (state, store_url) = locator_session(dir.path(), Arc::clone(&pool));
        let schema = locator_schema();
        let config = locator_config(store_url, Arc::clone(&schema), meta);
        let io = LakeSoulIOConfig::builder()
            .with_primary_keys(vec!["id".to_string()])
            .build();

        let inputs = super::try_build_key_inputs(
            &state,
            &io,
            &[config],
            &id_constraint([7]),
            super::MIN_INDEX_ROWS,
        )
        .await
        .unwrap()
        .expect("the locator applies");
        let mut stream = inputs[0].plan.execute(0, state.task_ctx()).unwrap();
        let first = stream.next().await.unwrap().unwrap();
        let mut rows = first.num_rows();
        assert!(rows > 0);
        drop(first);
        assert!(
            pool.reserved() < 5 * 1024 * 1024,
            "only the current batch is retained, not the whole match set"
        );
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
        }
        assert_eq!(rows, 500_000);
        drop(stream);
        drop(inputs);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn an_unsorted_file_uses_its_row_id_index() {
        enable_locator_cache();
        let dir = tempfile::tempdir().unwrap();
        // A file whose writer did not preserve primary-key order stores
        // explicit row ids; the leaf still returns only the candidate row.
        let ids: Vec<i64> = (0..5_000).map(|index| (index * 7919) % 5_000).collect();
        let meta = write_ids_parquet(dir.path(), "unsorted.parquet", &ids);
        let pool =
            Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024)) as Arc<dyn MemoryPool>;
        let (state, store_url) = locator_session(dir.path(), Arc::clone(&pool));
        let schema = locator_schema();
        let config = locator_config(store_url, Arc::clone(&schema), meta);
        let io = LakeSoulIOConfig::builder()
            .with_primary_keys(vec!["id".to_string()])
            .build();

        let inputs = super::try_build_key_inputs(
            &state,
            &io,
            &[config],
            &id_constraint([1]),
            super::MIN_INDEX_ROWS,
        )
        .await
        .unwrap()
        .expect("the leaf is planned before the index is known");
        let mut stream = inputs[0].plan.execute(0, state.task_ctx()).unwrap();
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
        }
        assert_eq!(rows, 1, "the row-id index returns only the candidate");
    }

    #[test]
    fn a_query_wide_threshold_is_split_over_its_units() {
        // The lookup runs per work unit, so the query's row budget is handed
        // to it as a share: sixteen units of a 4,096-row query are worth
        // looking up at 256 rows each.
        assert_eq!(super::min_index_rows_per_unit(1), super::MIN_INDEX_ROWS);
        assert_eq!(super::min_index_rows_per_unit(16), 256);
        assert_eq!(super::min_index_rows_per_unit(4_096), 1);
        assert_eq!(
            super::min_index_rows_per_unit(0),
            super::MIN_INDEX_ROWS,
            "a scan always has at least one unit"
        );
    }

    #[test]
    fn dense_key_lists_fall_back_to_scan_and_sparse_ones_stay_indexed() {
        let predicate = super::MIN_PREDICATE_LOOKUP_ROWS_PER_KEY;
        let index = super::MIN_INDEX_LOOKUP_ROWS_PER_KEY;
        // A 1,000-key predicate list is dense enough to scan even on the 8.8M
        // datasets; the indexed take touches most row chunks there too.
        assert!(!super::lookup_density_permits(171_332, 1_000, predicate));
        assert!(!super::lookup_density_permits(118_605, 1_000, predicate));
        assert!(!super::lookup_density_permits(5_183, 1_000, predicate));
        assert!(!super::lookup_density_permits(171_332, 100, predicate));
        assert!(!super::lookup_density_permits(8_841_823, 1_000, predicate));
        // A small predicate list on the 8.8M dataset remains sparse.
        assert!(super::lookup_density_permits(8_841_823, 16, predicate));
        // Point lookups keep the indexed path regardless of table size.
        assert!(super::lookup_density_permits(5_183, 1, predicate));
        assert!(super::lookup_density_permits(171_332, 1, predicate));
        // Tiny key sets below the guard threshold stay indexed.
        assert!(super::lookup_density_permits(100, 15, predicate));
        // Secondary-index candidate sets keep the lower break-even threshold.
        assert!(super::lookup_density_permits(8_841_823, 1_000, index));
        assert!(!super::lookup_density_permits(171_332, 1_000, index));
    }

    #[tokio::test]
    async fn dense_predicate_lookup_falls_back_to_scan() {
        enable_locator_cache();
        let dir = tempfile::tempdir().unwrap();
        let ids: Vec<i64> = (0..10_000).collect();
        let meta = write_ids_parquet(dir.path(), "rows.parquet", &ids);
        let pool =
            Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024)) as Arc<dyn MemoryPool>;
        let (state, store_url) = locator_session(dir.path(), Arc::clone(&pool));
        let schema = locator_schema();
        let io = LakeSoulIOConfig::builder()
            .with_primary_keys(vec!["id".to_string()])
            .build();

        // 16 keys over 10,000 rows is denser than the scan/index break-even,
        // so the locator declines and the caller uses the regular scan.
        let dense = super::try_build_key_inputs(
            &state,
            &io,
            &[locator_config(
                store_url.clone(),
                Arc::clone(&schema),
                meta.clone(),
            )],
            &id_constraint(ids[..16].iter().copied()),
            super::MIN_INDEX_ROWS,
        )
        .await
        .unwrap();
        assert!(dense.is_none(), "a dense key list must fall back to scan");

        // A point lookup on the same file still takes the indexed path.
        let point = super::try_build_key_inputs(
            &state,
            &io,
            &[locator_config(store_url, schema, meta)],
            &id_constraint([1]),
            super::MIN_INDEX_ROWS,
        )
        .await
        .unwrap();
        assert!(point.is_some(), "a point lookup stays indexed");
    }

    #[tokio::test]
    async fn a_unit_smaller_than_the_query_threshold_still_takes_the_lookup() {
        enable_locator_cache();
        let dir = tempfile::tempdir().unwrap();
        // One unit of a sixteen-unit query: too small for the query-wide
        // threshold, large enough for its own share of it.
        let ids: Vec<i64> = (0..300).collect();
        let meta = write_ids_parquet(dir.path(), "unit.parquet", &ids);
        let pool =
            Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024)) as Arc<dyn MemoryPool>;
        let (state, store_url) = locator_session(dir.path(), Arc::clone(&pool));
        let schema = locator_schema();
        let io = LakeSoulIOConfig::builder()
            .with_primary_keys(vec!["id".to_string()])
            .build();

        let query_wide = super::try_build_key_inputs(
            &state,
            &io,
            &[locator_config(
                store_url.clone(),
                Arc::clone(&schema),
                meta.clone(),
            )],
            &id_constraint([7]),
            super::MIN_INDEX_ROWS,
        )
        .await
        .unwrap();
        assert!(
            query_wide.is_none(),
            "300 rows are below the query-wide threshold"
        );

        let inputs = super::try_build_key_inputs(
            &state,
            &io,
            &[locator_config(store_url, schema, meta)],
            &id_constraint([7]),
            super::min_index_rows_per_unit(16),
        )
        .await
        .unwrap()
        .expect("300 rows are worth indexing as one unit of sixteen");
        assert_eq!(inputs.len(), 1);
        let mut stream = inputs[0].plan.execute(0, state.task_ctx()).unwrap();
        let rows = stream.next().await.unwrap().unwrap().num_rows();
        assert_eq!(rows, 1, "the lookup returns the candidate row");
    }

    #[tokio::test]
    async fn exhausted_candidate_memory_is_an_error_and_releases_reservations() {
        enable_locator_cache();
        let dir = tempfile::tempdir().unwrap();
        let ids: Vec<i64> = (0..5_000).collect();
        let meta = write_ids_parquet(dir.path(), "rows.parquet", &ids);
        // One chunk of row ids alone exceeds this pool.
        let pool = Arc::new(GreedyMemoryPool::new(1024)) as Arc<dyn MemoryPool>;
        let (state, store_url) = locator_session(dir.path(), Arc::clone(&pool));
        let schema = locator_schema();
        let config = locator_config(store_url, Arc::clone(&schema), meta);
        let io = LakeSoulIOConfig::builder()
            .with_primary_keys(vec!["id".to_string()])
            .build();

        let inputs = super::try_build_key_inputs(
            &state,
            &io,
            &[config],
            &id_constraint([1]),
            super::MIN_INDEX_ROWS,
        )
        .await
        .expect("planning only builds the streaming leaf")
        .expect("the locator applies");
        let mut stream = inputs[0].plan.execute(0, state.task_ctx()).unwrap();
        assert!(
            stream.next().await.unwrap().is_err(),
            "memory exhaustion must propagate at execution time, not fall back"
        );
        drop(stream);
        drop(inputs);
        assert_eq!(
            pool.reserved(),
            0,
            "failed candidate materialization releases every reservation"
        );
    }
    async fn execute_lookup_rows(
        state: &SessionState,
        config: super::MergeScanInput,
        io: &LakeSoulIOConfig,
        id: i64,
    ) -> Vec<i64> {
        let inputs = super::try_build_key_inputs(
            state,
            io,
            &[config],
            &id_constraint([id]),
            super::MIN_INDEX_ROWS,
        )
        .await
        .unwrap()
        .expect("locator applies");
        assert_eq!(inputs.len(), 1);
        let mut stream = inputs[0].plan.execute(0, state.task_ctx()).unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            rows.extend(ids.values().iter().copied());
        }
        rows
    }

    fn locator_io() -> LakeSoulIOConfig {
        LakeSoulIOConfig::builder()
            .with_primary_keys(vec!["id".to_string()])
            .build()
    }

    #[tokio::test]
    async fn different_local_roots_with_same_url_do_not_alias_indexes() {
        enable_locator_cache();
        let parent = tempfile::tempdir().unwrap();
        let dir_a = parent.path().join("data)a");
        let dir_b = parent.path().join("data)b");
        std::fs::create_dir_all(&dir_a).unwrap();
        std::fs::create_dir_all(&dir_b).unwrap();
        let meta_a =
            write_ids_parquet(&dir_a, "real.parquet", &(0..5_000).collect::<Vec<_>>());
        let meta_b = write_ids_parquet(
            &dir_b,
            "real.parquet",
            &(10_000..15_000).collect::<Vec<_>>(),
        );
        let schema = locator_schema();
        let io = locator_io();
        let pool =
            Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024)) as Arc<dyn MemoryPool>;
        let (state_a, url_a) = locator_session(&dir_a, Arc::clone(&pool));
        let (state_b, url_b) = locator_session(&dir_b, Arc::clone(&pool));

        let rows_a = execute_lookup_rows(
            &state_a,
            locator_config(url_a, Arc::clone(&schema), meta_a),
            &io,
            7,
        )
        .await;
        assert_eq!(rows_a, vec![7]);

        let rows_b = execute_lookup_rows(
            &state_b,
            locator_config(url_b, schema, meta_b),
            &io,
            10_007,
        )
        .await;
        assert_eq!(
            rows_b,
            vec![10_007],
            "a different local root under the same URL must not reuse the index"
        );
    }

    #[tokio::test]
    async fn same_backend_reuses_index_across_sessions() {
        enable_locator_cache();
        let dir = tempfile::tempdir().unwrap();
        let file_name = format!("reuse-{}.parquet", uuid::Uuid::new_v4().simple());
        let meta =
            write_ids_parquet(dir.path(), &file_name, &(0..5_000).collect::<Vec<_>>());
        let schema = locator_schema();
        let io = locator_io();

        let pool =
            Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024)) as Arc<dyn MemoryPool>;
        let (state, url) = locator_session(dir.path(), pool);
        assert_eq!(
            execute_lookup_rows(
                &state,
                locator_config(url, Arc::clone(&schema), meta.clone()),
                &io,
                7,
            )
            .await,
            vec![7]
        );

        let pool =
            Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024)) as Arc<dyn MemoryPool>;
        let (state, url) = locator_session(dir.path(), pool);
        assert_eq!(
            execute_lookup_rows(&state, locator_config(url, schema, meta), &io, 4_999,)
                .await,
            vec![4_999]
        );
        assert_eq!(
            super::test_index_builds(&ObjectPath::from(file_name.as_str())),
            1,
            "sessions pointing at the same backend must share the built index"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_cold_open_builds_index_once() {
        enable_locator_cache();
        let dir = tempfile::tempdir().unwrap();
        let file_name = format!("cold-{}.parquet", uuid::Uuid::new_v4().simple());
        let meta =
            write_ids_parquet(dir.path(), &file_name, &(0..5_000).collect::<Vec<_>>());
        let dir_path = dir.path().to_path_buf();
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut tasks = Vec::new();
        for worker in 0..8 {
            let dir_path = dir_path.clone();
            let file_name = file_name.clone();
            let meta = meta.clone();
            let barrier = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                let schema = locator_schema();
                let io = locator_io();
                let pool = Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024))
                    as Arc<dyn MemoryPool>;
                let (state, store_url) = locator_session(&dir_path, pool);
                let config = locator_config(store_url, schema, meta);
                barrier.wait().await;
                let rows =
                    execute_lookup_rows(&state, config, &io, 1_000 + worker as i64).await;
                (file_name, rows, worker)
            }));
        }
        for task in tasks {
            let (file_name, rows, worker) = task.await.unwrap();
            assert_eq!(rows, vec![1_000 + worker as i64]);
            assert_eq!(
                super::test_index_builds(&ObjectPath::from(file_name.as_str())),
                1,
                "eight concurrent cold opens must build the index once"
            );
        }
    }

    #[tokio::test]
    async fn sorted_parquet_lookup_caches_metadata() {
        enable_locator_cache();
        let dir = tempfile::tempdir().unwrap();
        let file_name = format!("sorted-{}.parquet", uuid::Uuid::new_v4().simple());
        let meta =
            write_ids_parquet(dir.path(), &file_name, &(0..5_000).collect::<Vec<_>>());
        super::PARQUET_LOOKUP_METADATA
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .retain(|(_, location, _), _| location != &file_name);
        let schema = locator_schema();
        let io = locator_io();
        let pool =
            Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024)) as Arc<dyn MemoryPool>;
        let (state, url) = locator_session(dir.path(), pool);

        assert_eq!(
            execute_lookup_rows(
                &state,
                locator_config(url.clone(), Arc::clone(&schema), meta.clone()),
                &io,
                7,
            )
            .await,
            vec![7]
        );
        assert_eq!(
            super::PARQUET_LOOKUP_METADATA
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .keys()
                .filter(|(_, location, _)| location == &file_name)
                .count(),
            1,
            "the sorted parquet path must cache its footer metadata"
        );
        assert_eq!(
            execute_lookup_rows(&state, locator_config(url, schema, meta), &io, 4_999,)
                .await,
            vec![4_999]
        );
    }
}
