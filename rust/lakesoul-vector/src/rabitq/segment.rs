//! Index segment persistence on `object_store`.
//!
//! The vector index data plane is a set of immutable, uniquely named
//! segment files (`cluster_{id}_{version}_{rand}.seg`) under a store
//! prefix, plus a small serialized header (dimensions, metric, rotator,
//! RaBitQ configuration).  Commit bookkeeping — which segments form the
//! current index — lives in the metadata catalog (`lakesoul-metadata`);
//! this module only reads and writes the files themselves.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{Cursor, Read, Write};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use crc32fast::Hasher;
use object_store::buffered::BufWriter;
use object_store::path::Path as StorePath;
use object_store::{MultipartUpload, ObjectStore, ObjectStoreExt};

use crate::rabitq::ivf::cluster::ExCodeStore;
use crate::rabitq::key::IndexKey;
use crate::rabitq::{Metric, RabitqError, RotatorType};

// ---- little-endian read/write with optional hasher ----

macro_rules! rle {
    ($r:expr, u8) => {{
        let mut b = [0u8; 1];
        $r.read_exact(&mut b)?;
        b[0]
    }};
    ($r:expr, u32) => {{
        let mut b = [0u8; 4];
        $r.read_exact(&mut b)?;
        u32::from_le_bytes(b)
    }};
    ($r:expr, u64) => {{
        let mut b = [0u8; 8];
        $r.read_exact(&mut b)?;
        u64::from_le_bytes(b)
    }};
    ($r:expr, f32) => {{
        let mut b = [0u8; 4];
        $r.read_exact(&mut b)?;
        f32::from_le_bytes(b)
    }};
}

macro_rules! wle {
    ($w:expr, $v:expr, u8) => {
        $w.write_all(&[$v as u8]).unwrap();
    };
    ($w:expr, $v:expr, u32) => {
        $w.write_all(&($v as u32).to_le_bytes()).unwrap();
    };
    ($w:expr, $v:expr, u64) => {
        $w.write_all(&($v as u64).to_le_bytes()).unwrap();
    };
    ($w:expr, $v:expr, f32) => {
        $w.write_all(&($v).to_le_bytes()).unwrap();
    };
}

pub const HEADER_MAGIC: [u8; 4] = *b"RBQH";
pub const HEADER_VERSION: u32 = 3;
/// Optional v2 layout: core section first, then fixed-stride ex payloads,
/// per-vector CRCs, and a fixed trailer. Cold readers fetch only the ranges
/// they need instead of the whole segment.
pub const SEGMENT_V2_MAGIC: [u8; 4] = *b"LSV2";
const V2_TRAILER_MAGIC: [u8; 8] = *b"LSV2TRLR";
const V2_TRAILER_LEN: usize = 48;

/// Bytes of one packed ex-code entry for a vector of `padded_dim` dimensions.
pub fn ex_payload_len(padded_dim: usize, ex_bits: usize) -> usize {
    if ex_bits == 0 {
        return 0;
    }
    if padded_dim.is_multiple_of(16) && ex_bits == 2 {
        return padded_dim / 16 * 4;
    }
    if padded_dim.is_multiple_of(16) && ex_bits == 6 {
        return padded_dim / 16 * 12;
    }
    (padded_dim * ex_bits).div_ceil(8)
}

// Only the v2 segment layout is written and read by production code.

/// Bundles an [`ObjectStore`] with a path prefix so that all header and
/// segment files live under a single sub-directory.
pub struct IndexStore {
    pub store: Arc<dyn ObjectStore>,
    /// Normalised prefix: empty `""` or trailing-slash `"subdir/"`.
    prefix: String,
}

/// Query-driven byte cache for immutable index segments.
///
/// This is the turbopuffer-style cache layer: it sits directly on the segment
/// read path, so a cold read is one ranged GET of exactly the segment bytes.
/// The first access only records the segment (2Q); the second access schedules
/// an asynchronous disk fill.  A query never waits for a fill, and a cache hit
/// reads the exact segment file from local SSD instead of object storage.
///
/// Capacity comes from `LAKESOUL_INDEX_SSD_BYTES` (shared with PK locator
/// indexes under the same `<LAKESOUL_CACHE_PATH>/index-cache` root); `0`
/// disables the cache, and explicit `LAKESOUL_CACHE=0` disables all disk
/// tiers.  Entries are byte weighted, evicted by the shared LRU, and a
/// segment larger than a quarter of the budget is never cached.
#[derive(Clone)]
struct CachedSegment {
    path: PathBuf,
    size: u64,
}

struct SegmentByteCache {
    /// Shared index/derived disk store (also used by PK locator indexes).
    store: Arc<crate::index_disk::IndexDiskCache>,
    /// Vector segment caching stop flag derived from the disk cache budget.
    enabled: bool,
    /// Segments observed once.  The first access reads directly and does not
    /// fill; the second access admits it to the cache (2Q).
    seen: HashSet<String>,
    /// Keys currently being written/enqueued, to avoid duplicate fills.
    inflight: HashSet<String>,
    hits: u64,
    misses: u64,
    fills: u64,
    hit_bytes: u64,
    fill_bytes: u64,
}

impl SegmentByteCache {
    #[cfg(test)]
    fn new(capacity: u64, root: PathBuf) -> Self {
        let store = Arc::new(crate::index_disk::IndexDiskCache::new(capacity, root));
        let enabled = capacity > 0 && store.enabled();
        Self::with_store(store, enabled)
    }

    fn with_store(store: Arc<crate::index_disk::IndexDiskCache>, enabled: bool) -> Self {
        Self {
            enabled: enabled && store.enabled(),
            store,
            seen: HashSet::new(),
            inflight: HashSet::new(),
            hits: 0,
            misses: 0,
            fills: 0,
            hit_bytes: 0,
            fill_bytes: 0,
        }
    }

    fn capacity(&self) -> u64 {
        if self.enabled {
            self.store.capacity()
        } else {
            0
        }
    }

    fn lookup(&mut self, key: &str) -> Option<CachedSegment> {
        let path = self.file_for(key)?;
        let size = self.store.lookup(&path)?;
        Some(CachedSegment { path, size })
    }

    fn adopt(&mut self, key: &str) -> Option<CachedSegment> {
        let capacity = self.capacity();
        if capacity == 0 {
            return None;
        }
        let path = self.file_for(key)?;
        let size = self.store.adopt(&path)?;
        if size > capacity / 4 {
            self.store.invalidate(&path);
            return None;
        }
        Some(CachedSegment { path, size })
    }

    fn invalidate(&mut self, key: &str) {
        if let Some(path) = self.file_for(key) {
            self.store.invalidate(&path);
        }
    }

    /// Returns true when this key was seen before and may now be filled.
    fn admit(&mut self, key: &str) -> bool {
        if !self.enabled || self.capacity() == 0 {
            return false;
        }
        if self.seen.contains(key) {
            true
        } else {
            // Bound the first-seen set so one-off scans cannot grow memory
            // without limit; dropping the whole set only loses admission
            // history, never cached data.
            if self.seen.len() >= 1_000_000 {
                self.seen.clear();
            }
            self.seen.insert(key.to_string());
            false
        }
    }

    fn insert(&mut self, key: String, path: PathBuf, size: u64) {
        let capacity = self.capacity();
        if capacity == 0 {
            return;
        }
        if size == 0 || size > capacity / 4 {
            let _ = std::fs::remove_file(&path);
            return;
        }
        self.store.insert(path, size);
        let _ = key;
    }

    fn file_for(&self, key: &str) -> Option<PathBuf> {
        if !self.enabled {
            return None;
        }
        self.store
            .path_for(crate::index_disk::SEGMENTS_NAMESPACE, key, "seg")
    }
}

fn segment_byte_cache() -> &'static Arc<Mutex<SegmentByteCache>> {
    static CACHE: OnceLock<Arc<Mutex<SegmentByteCache>>> = OnceLock::new();
    CACHE.get_or_init(|| {
        let config = crate::cache_config::config();
        let enabled = config.index_ssd_bytes() > 0;
        Arc::new(Mutex::new(SegmentByteCache::with_store(
            Arc::clone(crate::index_disk::global()),
            enabled,
        )))
    })
}

/// Stats for diagnostics/tests.
#[derive(Debug, Clone, Copy, Default)]
pub struct SegmentCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub fills: u64,
    pub hit_bytes: u64,
    pub fill_bytes: u64,
    pub used_bytes: u64,
    pub seen: u64,
}

/// Backing storage for one cached L2 segment file.
///
/// Small IVF segments (typically a few KB) are read into process memory instead
/// of being `mmap`-ed: one mapping per segment would otherwise let a long-lived
/// query process exhaust `vm.max_map_count` even with a bounded byte cache.
/// Large segments keep the zero-copy mapping path; both variants dereference to
/// `[u8]`, so the decode/ex-slice code is unchanged.
pub enum SegmentBytes {
    Owned(Box<[u8]>),
    Mapped(memmap2::Mmap),
}

impl std::ops::Deref for SegmentBytes {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        match self {
            SegmentBytes::Owned(bytes) => bytes,
            SegmentBytes::Mapped(mapping) => mapping,
        }
    }
}

impl std::fmt::Debug for SegmentBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SegmentBytes::Owned(bytes) => f
                .debug_struct("SegmentBytes::Owned")
                .field("len", &bytes.len())
                .finish(),
            SegmentBytes::Mapped(mapping) => f
                .debug_struct("SegmentBytes::Mapped")
                .field("len", &mapping.len())
                .finish(),
        }
    }
}

/// One cached L2 segment file. An owned buffer or a mapping keeps the data
/// alive independently of an external `rm` of the cache directory.
pub type SegmentMapping = Arc<SegmentBytes>;

/// Segment files up to this size are read into memory instead of being mapped
/// (override with `LAKESOUL_SEGMENT_HEAP_READ_MAX_BYTES`, 0 disables the read
/// path and maps everything).
fn heap_read_max_bytes() -> u64 {
    std::env::var("LAKESOUL_SEGMENT_HEAP_READ_MAX_BYTES")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(1024 * 1024)
}

/// Default cap on simultaneously retained segment mappings.
///
/// Every cached segment file used to keep one `mmap` for the whole process
/// lifetime.  Small IVF segments are only a few KB, so a 1 GiB byte cache could
/// hold tens of thousands of mappings and exhaust the usual
/// `vm.max_map_count = 65530`; once the map count is exhausted, *any* later
/// allocation that needs a fresh mapping (including unrelated Rust or NumPy
/// buffers) fails with an out-of-memory error.  The mapping cache is therefore
/// bounded by count as well as the byte cache that feeds it; evicted entries
/// are simply re-mapped on the next demand read.
const DEFAULT_MAX_SEGMENT_MAPPINGS: usize = 4096;

/// Override the retained-mapping cap with `LAKESOUL_SEGMENT_MAPPING_LIMIT`
/// (`64..=16384`); other values fall back to the default.
fn max_segment_mappings() -> usize {
    std::env::var("LAKESOUL_SEGMENT_MAPPING_LIMIT")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| (64..=16384).contains(value))
        .unwrap_or(DEFAULT_MAX_SEGMENT_MAPPINGS)
}

/// Bounded LRU of live segment mappings.  The mapping is only a fast path:
/// dropping the cache entry does not invalidate clones still held by a query.
struct SegmentMappingCache {
    maps: HashMap<String, (SegmentMapping, u64)>,
    tick: u64,
    limit: usize,
}

impl SegmentMappingCache {
    fn new() -> Self {
        Self {
            maps: HashMap::new(),
            tick: 0,
            limit: max_segment_mappings(),
        }
    }

    fn get(&mut self, cache_key: &str) -> Option<SegmentMapping> {
        self.tick = self.tick.wrapping_add(1);
        let tick = self.tick;
        let (mapping, used) = self.maps.get_mut(cache_key)?;
        *used = tick;
        Some(Arc::clone(mapping))
    }

    fn insert(&mut self, cache_key: String, mapping: SegmentMapping) {
        self.tick = self.tick.wrapping_add(1);
        self.maps.insert(cache_key, (mapping, self.tick));
        while self.maps.len() > self.limit {
            let Some(oldest) = self
                .maps
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(key, _)| key.clone())
            else {
                break;
            };
            self.maps.remove(&oldest);
        }
    }

    #[cfg(test)]
    fn stats(&self) -> SegmentMappingStats {
        SegmentMappingStats {
            cached: self.maps.len(),
            limit: self.limit,
        }
    }
}

fn segment_mappings() -> &'static Mutex<SegmentMappingCache> {
    static MAPS: OnceLock<Mutex<SegmentMappingCache>> = OnceLock::new();
    MAPS.get_or_init(|| Mutex::new(SegmentMappingCache::new()))
}

/// Diagnostics for the retained-mapping cache.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SegmentMappingStats {
    pub cached: usize,
    pub limit: usize,
}

/// Memory-map a cached segment and validate the embedded key. Map failures
/// (missing/short/mismatched file) simply disable demand reads for that file.
/// The retained mappings are bounded by `LAKESOUL_SEGMENT_MAPPING_LIMIT`
/// (default 4096), so a long-running process cannot exhaust the OS map limit.
pub fn map_cached_segment(cache_key: &str) -> Option<SegmentMapping> {
    if let Ok(mut maps) = segment_mappings().lock()
        && let Some(mapping) = maps.get(cache_key)
    {
        return Some(mapping);
    }
    let path = cached_segment_path(cache_key)?;
    let mut file = std::fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let bytes = if len > 0 && len <= heap_read_max_bytes() {
        let mut buffer = Vec::with_capacity(len as usize);
        file.read_to_end(&mut buffer).ok()?;
        SegmentBytes::Owned(buffer.into_boxed_slice())
    } else {
        SegmentBytes::Mapped(unsafe { memmap2::Mmap::map(&file).ok()? })
    };
    let header = 4usize.checked_add(cache_key.len())?;
    if bytes.len() < header {
        return None;
    }
    let stored_len = u32::from_le_bytes(bytes[..4].try_into().ok()?) as usize;
    if stored_len != cache_key.len() || &bytes[4..header] != cache_key.as_bytes() {
        return None;
    }
    if bytes.len() < header + 4 || bytes[header..header + 4] != SEGMENT_V2_MAGIC {
        return None;
    }
    let mapping = Arc::new(bytes);
    if let Ok(mut maps) = segment_mappings().lock() {
        maps.insert(cache_key.to_string(), Arc::clone(&mapping));
    }
    Some(mapping)
}

/// Validate that a mapped segment covers one vector's packed ex bytes.
pub fn validate_cached_ex(
    mapping: &SegmentMapping,
    body_start: u64,
    len_prefix: bool,
    ex_base: u64,
    stride: u64,
    payload: u32,
) -> bool {
    let prefix = if len_prefix { 8 } else { 0 };
    (stride == 0 || stride >= 8)
        && body_start
            .saturating_add(ex_base)
            .saturating_add(prefix + u64::from(payload))
            <= mapping.len() as u64
}

pub fn segment_cache_stats() -> SegmentCacheStats {
    match segment_byte_cache().lock() {
        Ok(cache) => SegmentCacheStats {
            hits: cache.hits,
            misses: cache.misses,
            fills: cache.fills,
            hit_bytes: cache.hit_bytes,
            fill_bytes: cache.fill_bytes,
            used_bytes: cache
                .store
                .used_bytes_in(crate::index_disk::SEGMENTS_NAMESPACE),
            seen: cache.seen.len() as u64,
        },
        Err(_) => SegmentCacheStats::default(),
    }
}

fn segment_file_header(key: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + key.len());
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(key.as_bytes());
    out
}

fn parse_segment_file(bytes: &[u8]) -> Option<(&str, &[u8])> {
    if bytes.len() < 4 {
        return None;
    }
    let key_len = u32::from_le_bytes(bytes[..4].try_into().ok()?) as usize;
    let header = 4usize.checked_add(key_len)?;
    if bytes.len() < header {
        return None;
    }
    let key = std::str::from_utf8(&bytes[4..header]).ok()?;
    Some((key, &bytes[header..]))
}

/// Write one segment into the local L2 cache synchronously.
///
/// The builder calls this after writing a pack: the first query on the same
/// node then reads the exact bytes from SSD instead of paying object-store
/// latency for every cluster.
pub fn warm_segment_bytes(cache_key: &str, bytes: &[u8]) {
    let Ok(mut cache) = segment_byte_cache().lock() else {
        return;
    };
    let capacity = cache.capacity();
    if capacity == 0 || bytes.len() as u64 > capacity / 4 {
        return;
    }
    let Some(path) = cache.file_for(cache_key) else {
        return;
    };
    let mut body = segment_file_header(cache_key);
    body.extend_from_slice(bytes);
    let temp = path.with_extension("tmp");
    if std::fs::write(&temp, &body).is_err() {
        return;
    }
    if std::fs::rename(&temp, &path).is_err() {
        let _ = std::fs::remove_file(&temp);
        return;
    }
    cache.insert(cache_key.to_string(), path, body.len() as u64);
}

/// Schedule an asynchronous disk fill; never awaited by the query path.
fn schedule_segment_fill(key: String, data: Vec<u8>) {
    let Ok(cache) = segment_byte_cache().lock().map(|mut cache| {
        if !cache.inflight.insert(key.clone()) {
            return None;
        }
        cache.file_for(&key)
    }) else {
        return;
    };
    let Some(path) = cache else {
        return;
    };
    tokio::spawn(async move {
        let temp = path.with_extension("tmp");
        let mut file_body = segment_file_header(&key);
        file_body.extend_from_slice(&data);
        let result = tokio::fs::write(&temp, &file_body)
            .await
            .and_then(|_| std::fs::rename(&temp, &path).map_err(std::io::Error::other));
        let size = file_body.len() as u64;
        if let Ok(mut cache) = segment_byte_cache().lock() {
            cache.inflight.remove(&key);
            if result.is_ok() {
                cache.fills += 1;
                cache.fill_bytes += size;
                cache.insert(key, path, size);
            } else {
                let _ = std::fs::remove_file(&temp);
            }
        }
    });
}

/// Read a cached segment body and validate that the file still belongs to
/// this key (defends against hash collisions or a stale/partial file).
async fn read_cached_segment(key: &str, entry: &CachedSegment) -> Option<Vec<u8>> {
    let bytes = match tokio::fs::read(&entry.path).await {
        Ok(bytes) => bytes,
        Err(_) => {
            if let Ok(mut cache) = segment_byte_cache().lock() {
                cache.invalidate(key);
            }
            return None;
        }
    };
    let (stored_key, body) = parse_segment_file(&bytes)?;
    if stored_key != key {
        if let Ok(mut cache) = segment_byte_cache().lock() {
            cache.invalidate(key);
        }
        return None;
    }
    Some(body.to_vec())
}

fn segment_cache_lookup(key: &str) -> Option<CachedSegment> {
    let mut cache = segment_byte_cache().lock().ok()?;
    if let Some(entry) = cache.lookup(key) {
        return Some(entry);
    }
    // A previous process (or the builder) may have warmed this segment on
    // disk; adopt it into the shared LRU instead of re-reading object storage.
    cache.adopt(key)
}

fn segment_cache_hit(entry: &CachedSegment) {
    if let Ok(mut cache) = segment_byte_cache().lock() {
        cache.hits += 1;
        cache.hit_bytes += entry.size;
    }
}

fn segment_cache_miss() {
    if let Ok(mut cache) = segment_byte_cache().lock() {
        cache.misses += 1;
    }
}

/// Process-wide bound on concurrent index-object requests.
/// Process-wide bound on concurrent index-object requests.
///
/// Lazy shard opening issues up to `shards × 64` centroid range reads at once
/// (16 shards => 1024 concurrent GETs against MinIO).  On a local single-node
/// MinIO that burst produced sporadic `502 Bad Gateway` responses under exact
/// re-rank load; bounding the whole process to a small window keeps latency
/// per request low and removes the connection storm.  Overridable with
/// `LAKESOUL_VECTOR_INDEX_IO_CONCURRENCY`.
fn index_io_semaphore() -> &'static tokio::sync::Semaphore {
    static SEMAPHORE: std::sync::LazyLock<tokio::sync::Semaphore> =
        std::sync::LazyLock::new(|| {
            let permits = std::env::var("LAKESOUL_VECTOR_INDEX_IO_CONCURRENCY")
                .ok()
                .and_then(|value| value.trim().parse::<usize>().ok())
                .filter(|value| *value > 0)
                .unwrap_or(32);
            tokio::sync::Semaphore::new(permits)
        });
    &SEMAPHORE
}

impl IndexStore {
    /// Create a new `IndexStore`.
    ///
    /// `prefix` may be empty (`""`) for root-level indices, or a
    /// sub-directory like `"my_index/"`.  If non-empty, it is normalised
    /// to end with exactly one `'/'`.
    pub fn new(store: Arc<dyn ObjectStore>, prefix: String) -> Self {
        let prefix = if prefix.is_empty() {
            String::new()
        } else {
            prefix.trim_end_matches('/').to_string() + "/"
        };
        Self { store, prefix }
    }

    /// The normalized prefix (with trailing slash unless empty).
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Read one segment's bytes, transparently resolving a packed ref
    /// (`<pack>#<offset>:<len>`) with a ranged GET.
    /// Stable identity of one segment for the local byte cache.
    pub fn segment_cache_key(&self, key: &str) -> String {
        if let Some((pack, offset, len)) = parse_pack_segment_ref(key) {
            format!("{}#{offset}:{len}", self.full_path(pack))
        } else {
            self.full_path(key).to_string()
        }
    }

    pub async fn segment_bytes(&self, key: &str) -> Result<Vec<u8>, RabitqError> {
        // Cache identity is the exact immutable segment, including the pack
        // object and byte range for packed layouts.
        let cache_key = if let Some((pack, offset, len)) = parse_pack_segment_ref(key) {
            format!("{}#{offset}:{len}", self.full_path(pack))
        } else {
            self.full_path(key).to_string()
        };
        if let Some(entry) = segment_cache_lookup(&cache_key) {
            if let Some(bytes) = read_cached_segment(&cache_key, &entry).await {
                // Ignore stale cache entries from the legacy layout: only v2
                // payloads are accepted, otherwise fall through to the store.
                if bytes.len() >= 4 && bytes[..4] == SEGMENT_V2_MAGIC {
                    segment_cache_hit(&entry);
                    return Ok(bytes);
                }
            }
        }
        segment_cache_miss();
        let _permit = index_io_semaphore()
            .acquire()
            .await
            .map_err(|_| RabitqError::Io("index IO semaphore closed".into()))?;
        let bytes = if let Some((pack, offset, len)) = parse_pack_segment_ref(key) {
            let path = self.full_path(pack);
            self.store
                .get_range(&path, offset..offset.saturating_add(len))
                .await
                .map_err(os_err)?
                .to_vec()
        } else {
            self.store
                .get(&self.full_path(key))
                .await
                .map_err(os_err)?
                .bytes()
                .await
                .map_err(os_err)?
                .to_vec()
        };
        // 2Q admission: only the second access schedules a fill.  The fill is
        // asynchronous and never on the query's critical path.
        let should_cache = segment_byte_cache()
            .lock()
            .map(|mut cache| cache.admit(&cache_key))
            .unwrap_or(false);
        if should_cache {
            schedule_segment_fill(cache_key, bytes.clone());
        }
        Ok(bytes)
    }

    /// Read a byte range inside one segment (absolute offsets are translated
    /// for packed refs).
    pub async fn segment_range(
        &self,
        key: &str,
        range: Range<u64>,
    ) -> Result<Vec<u8>, RabitqError> {
        let _permit = index_io_semaphore()
            .acquire()
            .await
            .map_err(|_| RabitqError::Io("index IO semaphore closed".into()))?;
        if let Some((pack, offset, _len)) = parse_pack_segment_ref(key) {
            let path = self.full_path(pack);
            let start = offset.saturating_add(range.start);
            let end = offset.saturating_add(range.end);
            return Ok(self
                .store
                .get_range(&path, start..end)
                .await
                .map_err(os_err)?
                .to_vec());
        }
        Ok(self
            .store
            .get_range(&self.full_path(key), range)
            .await
            .map_err(os_err)?
            .to_vec())
    }

    /// Total serialized length of one segment (packed ref length or object size).
    pub async fn segment_len(&self, key: &str) -> Result<u64, RabitqError> {
        if let Some((_pack, _offset, len)) = parse_pack_segment_ref(key) {
            return Ok(len);
        }
        Ok(self
            .store
            .head(&self.full_path(key))
            .await
            .map_err(os_err)?
            .size as u64)
    }

    /// Return a `StorePath` by prepending the prefix to `relative`.
    #[inline]
    pub fn full_path(&self, relative: &str) -> StorePath {
        if self.prefix.is_empty() {
            StorePath::from(relative)
        } else {
            StorePath::from(format!("{}{}", self.prefix, relative))
        }
    }
}

/// Serialized index header: everything a reader needs before touching the
/// segments.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexHeader {
    pub dim: usize,
    pub padded_dim: usize,
    pub metric: Metric,
    pub rotator_type: RotatorType,
    pub rotator_data: Vec<u8>,
    pub ex_bits: usize,
    pub total_bits: usize,
    /// Fingerprint of the key layout the index was built with (the
    /// `arrow-row` encoding of the primary-key columns).  Callers compare it
    /// against the current table schema before reusing the index.
    pub key_kind: u64,
    /// Versioned selector artifact path (relative to the index prefix).
    /// `None` for legacy indexes that use the fixed `selector_v1.bin`.
    pub selector_path: Option<String>,
}

impl IndexHeader {
    /// Serialize to the opaque bytes stored by the metadata catalog.
    pub fn serialize(&self) -> Vec<u8> {
        let mut b = Vec::new();
        b.write_all(&HEADER_MAGIC).unwrap();
        wle!(b, HEADER_VERSION, u32);
        let mut h = Hasher::new();
        wle!(b, self.dim, u32);
        h.update(&(self.dim as u32).to_le_bytes());
        wle!(b, self.padded_dim, u32);
        h.update(&(self.padded_dim as u32).to_le_bytes());
        wle!(b, mt(self.metric), u8);
        h.update(&[mt(self.metric)]);
        wle!(b, self.rotator_type as u8, u8);
        h.update(&[self.rotator_type as u8]);
        wle!(b, self.ex_bits, u8);
        h.update(&[self.ex_bits as u8]);
        wle!(b, self.total_bits, u8);
        h.update(&[self.total_bits as u8]);
        wle!(b, self.key_kind, u64);
        h.update(&self.key_kind.to_le_bytes());
        wle!(b, self.rotator_data.len(), u64);
        h.update(&(self.rotator_data.len() as u64).to_le_bytes());
        b.write_all(&self.rotator_data).unwrap();
        h.update(&self.rotator_data);
        match &self.selector_path {
            Some(path) => {
                wle!(b, 1u8, u8);
                h.update(&[1u8]);
                wle!(b, path.len(), u32);
                h.update(&(path.len() as u32).to_le_bytes());
                b.write_all(path.as_bytes()).unwrap();
                h.update(path.as_bytes());
            }
            None => {
                wle!(b, 0u8, u8);
                h.update(&[0u8]);
            }
        }
        wle!(b, h.finalize(), u32);
        b
    }

    /// Parse header bytes produced by [`IndexHeader::serialize`].
    pub fn deserialize(bytes: &[u8]) -> Result<Self, RabitqError> {
        let mut r = Cursor::new(bytes);
        let mut magic = [0u8; 4];
        r.read_exact(&mut magic)?;
        if magic != HEADER_MAGIC {
            return Err(RabitqError::InvalidPersistence("not an index header"));
        }
        let version = rle!(r, u32);
        if version != 2 && version != HEADER_VERSION {
            return Err(RabitqError::InvalidPersistence(
                "unsupported index header version",
            ));
        }
        let mut h = Hasher::new();
        let dim = rle!(r, u32) as usize;
        h.update(&(dim as u32).to_le_bytes());
        let padded_dim = rle!(r, u32) as usize;
        h.update(&(padded_dim as u32).to_le_bytes());
        let mtag = rle!(r, u8);
        h.update(&[mtag]);
        let rtag = rle!(r, u8);
        h.update(&[rtag]);
        let ex_bits = rle!(r, u8) as usize;
        h.update(&[ex_bits as u8]);
        let total_bits = rle!(r, u8) as usize;
        h.update(&[total_bits as u8]);
        let key_kind = rle!(r, u64);
        h.update(&key_kind.to_le_bytes());
        let rdl = u64_to_usize(rle!(r, u64))?;
        h.update(&(rdl as u64).to_le_bytes());
        let mut rotator_data = vec![0u8; rdl];
        r.read_exact(&mut rotator_data)?;
        h.update(&rotator_data);
        let selector_path = if version >= 3 {
            let present = rle!(r, u8);
            h.update(&[present]);
            if present == 0 {
                None
            } else if present == 1 {
                let len = u64_to_usize(rle!(r, u32) as u64)?;
                h.update(&(len as u32).to_le_bytes());
                let mut bytes = vec![0u8; len];
                r.read_exact(&mut bytes)?;
                h.update(&bytes);
                Some(String::from_utf8(bytes).map_err(|_| {
                    RabitqError::InvalidPersistence("selector path is not UTF-8")
                })?)
            } else {
                return Err(RabitqError::InvalidPersistence(
                    "invalid selector path marker",
                ));
            }
        } else {
            None
        };
        let computed = h.finalize();
        let stored = rle!(r, u32);
        if computed != stored {
            return Err(RabitqError::InvalidPersistence(
                "index header checksum mismatch",
            ));
        }
        let metric = tm(mtag).ok_or(RabitqError::InvalidPersistence("unknown metric"))?;
        let rotator_type = RotatorType::from_u8(rtag)
            .ok_or(RabitqError::InvalidPersistence("unknown rotator type"))?;
        Ok(Self {
            dim,
            padded_dim,
            metric,
            rotator_type,
            rotator_data,
            ex_bits,
            total_bits,
            key_kind,
            selector_path,
        })
    }
}

/// One immutable segment file belonging to a cluster.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SegmentEntry {
    pub cluster_id: u32,
    /// 0 = base segment, 1+ = delta segments.
    pub segment_version: u32,
    pub segment_filename: String,
    pub num_vectors: u32,
    pub file_size: u64,
    /// Data files whose vectors this segment indexed.  Empty for segments
    /// written before coverage tracking, which callers must read as "unknown"
    /// rather than "covers nothing".
    #[serde(default)]
    pub data_files: Vec<String>,
    /// Catalog revision this segment was published at (0 = legacy/unknown).
    #[serde(default)]
    pub birth_version: u64,
}

impl SegmentEntry {}

impl ClusterSegmentData {
    /// Contiguous FastScan batch bytes (owned, or mapped from the L2 file).
    pub fn batch_bytes(&self) -> &[u8] {
        match &self.mapped_batch {
            Some(mapped) => mapped.to_bytes(),
            None => &self.batch_data,
        }
    }

    pub(crate) fn key_count(&self) -> usize {
        match &self.mapped_ids {
            Some(keys) => keys.len(),
            None => self.ids.len(),
        }
    }

    pub(crate) fn key_bytes(&self, index: usize) -> &[u8] {
        match &self.mapped_ids {
            Some(keys) => keys.key_bytes(index),
            None => self.ids[index].as_bytes(),
        }
    }
}

/// Cursor contents of one segment file.
#[derive(Debug, Clone)]
pub struct ClusterSegmentData {
    pub cluster_id: u32,
    /// Delta version this segment was written as (0 = base segment).
    pub version: u32,
    /// Catalog revision this segment was published at (not stored in `.seg`).
    pub birth_version: u64,
    pub centroid: Vec<f32>,
    pub padded_dim: usize,
    pub ex_bits: usize,
    pub ids: Vec<IndexKey>,
    /// When decoded from the local L2 mapping, vector keys are viewed through
    /// the mapping instead of `ids`.
    pub(crate) mapped_ids: Option<crate::rabitq::ivf::cluster::ClusterKeys>,
    /// When decoded from the local L2 mapping, the four f32 columns are viewed
    /// through the mapping instead of the owned vectors.
    pub(crate) mapped_scalars: Option<[crate::rabitq::ivf::cluster::F32Column; 4]>,
    pub batch_data: Vec<u8>,
    /// When decoded from the local L2 mapping, FastScan batch bytes are viewed
    /// through the mapping instead of `batch_data`.
    pub(crate) mapped_batch: Option<crate::rabitq::ivf::cluster::MappedBatch>,
    pub ex_codes_packed: ExCodeStore,
    /// Demand-read metadata for the ex-code array (packed layout + L2 cache).
    pub ex_base: u64,
    pub ex_stride: u64,
    pub ex_payload: u32,
    pub ex_split_key: Option<String>,
    /// v2 ex payloads carry no per-entry length prefix (fixed stride).
    pub ex_len_prefix: bool,
    pub f_add_ex: Vec<f32>,
    pub f_rescale_ex: Vec<f32>,
    pub delta: Vec<f32>,
    pub vl: Vec<f32>,
}

fn u64_to_usize(v: u64) -> Result<usize, RabitqError> {
    usize::try_from(v).map_err(|_| RabitqError::InvalidPersistence("value exceeds usize"))
}

fn mt(m: Metric) -> u8 {
    match m {
        Metric::L2 => 0,
        Metric::InnerProduct => 1,
    }
}

fn tm(tag: u8) -> Option<Metric> {
    match tag {
        0 => Some(Metric::L2),
        1 => Some(Metric::InnerProduct),
        _ => None,
    }
}

fn os_err(e: object_store::Error) -> RabitqError {
    RabitqError::Io(e.to_string())
}

// ---- segment read (full) ----

/// Load one segment in the resident layout.
pub async fn read_segment_full(
    istore: &IndexStore,
    key: &str,
) -> Result<ClusterSegmentData, RabitqError> {
    let bytes = istore.segment_bytes(key).await?;
    decode_segment_v2_full(&bytes, true)
}

/// Path of one cached segment file inside the local L2 directory.
pub fn cached_segment_path(cache_key: &str) -> Option<PathBuf> {
    if crate::cache_config::config().index_ssd_bytes() == 0 {
        return None;
    }
    crate::index_disk::global().path_for(
        crate::index_disk::SEGMENTS_NAMESPACE,
        cache_key,
        "seg",
    )
}

pub fn decode_segment_bytes(bytes: &[u8]) -> Result<ClusterSegmentData, RabitqError> {
    decode_segment_v2_full(bytes, true)
}

/// Serialize one segment in the single production layout (v2).
pub fn serialize_segment_auto(seg: &ClusterSegmentData, version: u32) -> Vec<u8> {
    serialize_segment_v2(seg, version)
}

/// v2 layout: header + centroid + ids + batch_data + scalar arrays, then the
/// fixed-stride ex payloads, a per-vector CRC table and a fixed trailer.
pub fn serialize_segment_v2(seg: &ClusterSegmentData, version: u32) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(&SEGMENT_V2_MAGIC);
    b.extend_from_slice(&seg.cluster_id.to_le_bytes());
    b.extend_from_slice(&version.to_le_bytes());
    b.extend_from_slice(&(seg.padded_dim as u32).to_le_bytes());
    b.push(seg.ex_bits as u8);
    b.extend_from_slice(&(seg.key_count() as u32).to_le_bytes());
    for value in &seg.centroid {
        b.extend_from_slice(&value.to_le_bytes());
    }
    for index in 0..seg.key_count() {
        let key = seg.key_bytes(index);
        b.extend_from_slice(&(key.len() as u32).to_le_bytes());
        b.extend_from_slice(key);
    }
    let batch_bytes = seg.batch_bytes();
    b.extend_from_slice(&(batch_bytes.len() as u64).to_le_bytes());
    b.extend_from_slice(batch_bytes);
    for values in [&seg.f_add_ex, &seg.f_rescale_ex, &seg.delta, &seg.vl] {
        for value in values.iter() {
            b.extend_from_slice(&value.to_le_bytes());
        }
    }
    let core_len = b.len();
    let core_crc = crc32fast::hash(&b);
    let stride = ex_payload_len(seg.padded_dim, seg.ex_bits);
    let mut crcs = Vec::with_capacity(seg.key_count());
    for ex in seg.ex_codes_packed.iter() {
        let payload = if seg.ex_bits == 0 { &[][..] } else { ex };
        if seg.ex_bits > 0 {
            debug_assert_eq!(payload.len(), stride);
        }
        crcs.push(crc32fast::hash(payload));
        b.extend_from_slice(payload);
    }
    let crc_off = b.len();
    for crc in crcs {
        b.extend_from_slice(&crc.to_le_bytes());
    }
    b.extend_from_slice(&V2_TRAILER_MAGIC);
    b.extend_from_slice(&(core_len as u64).to_le_bytes());
    b.extend_from_slice(&(core_len as u64).to_le_bytes()); // ex_base
    b.extend_from_slice(&(stride as u32).to_le_bytes());
    b.extend_from_slice(&(seg.key_count() as u32).to_le_bytes());
    b.extend_from_slice(&core_crc.to_le_bytes());
    b.extend_from_slice(&(crc_off as u64).to_le_bytes());
    b.extend_from_slice(&0u32.to_le_bytes());
    b
}

fn parse_v2_trailer(bytes: &[u8]) -> Result<(u64, u64, u32, u32, u32, u64), RabitqError> {
    if bytes.len() < V2_TRAILER_LEN {
        return Err(RabitqError::InvalidPersistence("segment v2 too short"));
    }
    let t = &bytes[bytes.len() - V2_TRAILER_LEN..];
    if t[..8] != V2_TRAILER_MAGIC {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 trailer missing",
        ));
    }
    let u64_at = |o: usize| u64::from_le_bytes(t[o..o + 8].try_into().unwrap());
    let u32_at = |o: usize| u32::from_le_bytes(t[o..o + 4].try_into().unwrap());
    Ok((
        u64_at(8),
        u64_at(16),
        u32_at(24),
        u32_at(28),
        u32_at(32),
        u64_at(36),
    ))
}

fn decode_segment_v2_header(
    r: &mut Cursor<&[u8]>,
) -> Result<(u32, u32, usize, usize, usize), RabitqError> {
    r.set_position(4);
    let cluster_id = rle!(r, u32);
    let version = rle!(r, u32);
    let padded_dim = rle!(r, u32) as usize;
    let mut eb = [0u8; 1];
    r.read_exact(&mut eb)?;
    let ex_bits = eb[0] as usize;
    let num_vectors = rle!(r, u32) as usize;
    Ok((cluster_id, version, padded_dim, ex_bits, num_vectors))
}

fn read_core_fields(
    r: &mut Cursor<&[u8]>,
    padded_dim: usize,
    num_vectors: usize,
) -> Result<
    (
        Vec<f32>,
        Vec<IndexKey>,
        Vec<u8>,
        Vec<f32>,
        Vec<f32>,
        Vec<f32>,
        Vec<f32>,
    ),
    RabitqError,
> {
    let mut centroid = vec![0f32; padded_dim];
    for value in &mut centroid {
        let mut b = [0u8; 4];
        r.read_exact(&mut b)?;
        *value = f32::from_le_bytes(b);
    }
    let mut ids = Vec::with_capacity(num_vectors);
    for _ in 0..num_vectors {
        let len = rle!(r, u32) as usize;
        let mut key = vec![0u8; len];
        r.read_exact(&mut key)?;
        ids.push(IndexKey::from(key));
    }
    let bdl = u64_to_usize(rle!(r, u64))?;
    let mut batch_data = vec![0u8; bdl];
    r.read_exact(&mut batch_data)?;
    let mut read_f32 = |count: usize| -> Result<Vec<f32>, RabitqError> {
        let mut values = vec![0f32; count];
        for value in &mut values {
            let mut b = [0u8; 4];
            r.read_exact(&mut b)?;
            *value = f32::from_le_bytes(b);
        }
        Ok(values)
    };
    let f_add_ex = read_f32(num_vectors)?;
    let f_rescale_ex = read_f32(num_vectors)?;
    let delta = read_f32(num_vectors)?;
    let vl = read_f32(num_vectors)?;
    Ok((centroid, ids, batch_data, f_add_ex, f_rescale_ex, delta, vl))
}

/// Decode only the core section of a v2 segment (ex codes stay remote).
pub fn decode_segment_v2_core(core: &[u8]) -> Result<ClusterSegmentData, RabitqError> {
    let mut r = Cursor::new(core);
    let (cluster_id, version, padded_dim, ex_bits, num_vectors) =
        decode_segment_v2_header(&mut r)?;
    let (centroid, ids, batch_data, f_add_ex, f_rescale_ex, delta, vl) =
        read_core_fields(&mut r, padded_dim, num_vectors)?;
    if r.position() as usize != core.len() {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 core length mismatch",
        ));
    }
    Ok(ClusterSegmentData {
        cluster_id,
        version,
        birth_version: 0,
        centroid,
        padded_dim,
        ex_bits,
        ids,
        mapped_ids: None,
        mapped_scalars: None,
        batch_data,
        mapped_batch: None,
        ex_codes_packed: ExCodeStore::default(),
        ex_base: core.len() as u64,
        ex_stride: ex_payload_len(padded_dim, ex_bits) as u64,
        ex_payload: ex_payload_len(padded_dim, ex_bits) as u32,
        ex_split_key: None,
        ex_len_prefix: false,
        f_add_ex,
        f_rescale_ex,
        delta,
        vl,
    })
}

/// Full decode of a v2 segment, verifying the trailer, core CRC and every
/// per-vector ex CRC.
pub fn decode_segment_v2_full(
    bytes: &[u8],
    keep_ex_codes: bool,
) -> Result<ClusterSegmentData, RabitqError> {
    let (core_len, ex_base, stride, nv, core_crc, crc_off) = parse_v2_trailer(bytes)?;
    let core_len = u64_to_usize(core_len)?;
    let ex_base = u64_to_usize(ex_base)?;
    let crc_off = u64_to_usize(crc_off)?;
    if core_len > bytes.len() || ex_base != core_len {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 core offset mismatch",
        ));
    }
    if crc32fast::hash(&bytes[..core_len]) != core_crc {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 core checksum mismatch",
        ));
    }
    let mut data = decode_segment_v2_core(&bytes[..core_len])?;
    let stride = stride as usize;
    let nv = nv as usize;
    if nv != data.ids.len() || stride != data.ex_stride as usize {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 ex layout mismatch",
        ));
    }
    if crc_off != ex_base + nv * stride {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 ex crc offset mismatch",
        ));
    }
    let mut ex_codes = ExCodeStore::with_capacity(if keep_ex_codes { nv } else { 0 });
    for index in 0..nv {
        let start = ex_base + index * stride;
        let payload = &bytes[start..start + stride];
        let expected = u32::from_le_bytes(
            bytes[crc_off + index * 4..crc_off + index * 4 + 4]
                .try_into()
                .unwrap(),
        );
        if crc32fast::hash(payload) != expected {
            return Err(RabitqError::InvalidPersistence(
                "segment v2 ex checksum mismatch",
            ));
        }
        if keep_ex_codes {
            ex_codes.push(payload);
        }
    }
    data.ex_codes_packed = ex_codes;
    Ok(data)
}

/// Decode a cached full v2 segment while keeping only its core section: the
/// trailer is validated and the core CRC checked, ex bytes stay in the file.
pub fn decode_segment_v2_cached(bytes: &[u8]) -> Result<ClusterSegmentData, RabitqError> {
    let (core_len, ex_base, stride, nv, core_crc, _crc_off) = parse_v2_trailer(bytes)?;
    let core_len = u64_to_usize(core_len)?;
    let ex_base = u64_to_usize(ex_base)?;
    if core_len > bytes.len() || ex_base != core_len {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 core offset mismatch",
        ));
    }
    if crc32fast::hash(&bytes[..core_len]) != core_crc {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 core checksum mismatch",
        ));
    }
    let mut data = decode_segment_v2_core(&bytes[..core_len])?;
    if data.ids.len() != nv as usize || data.ex_stride != stride as u64 {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 layout mismatch",
        ));
    }
    data.ex_base = ex_base as u64;
    Ok(data)
}

/// Decode a cached full v2 segment while keeping FastScan batch bytes mapped.
///
/// `mapping` must contain the full cached file; `payload_offset` is the
/// `LSV2` payload start (the cache file stores a key header before it).  The
/// core CRC/trailer are validated as in [`decode_segment_v2_cached`], but the
/// interleaved `batch_data` region stays zero-copy in the mapping; only the
/// small per-batch f32 parameters are copied into an aligned Vec.
pub fn decode_segment_v2_cached_mapped(
    mapping: SegmentMapping,
    payload_offset: usize,
) -> Result<ClusterSegmentData, RabitqError> {
    if payload_offset >= mapping.len() {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 payload offset out of range",
        ));
    }
    let bytes = &mapping[payload_offset..];
    let (core_len, ex_base, stride, nv, core_crc, _crc_off) = parse_v2_trailer(bytes)?;
    let core_len = u64_to_usize(core_len)?;
    let ex_base = u64_to_usize(ex_base)?;
    if core_len > bytes.len() || ex_base != core_len {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 core offset mismatch",
        ));
    }
    if crc32fast::hash(&bytes[..core_len]) != core_crc {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 core checksum mismatch",
        ));
    }
    let mut r = Cursor::new(&bytes[..core_len]);
    let (cluster_id, version, padded_dim, ex_bits, num_vectors) =
        decode_segment_v2_header(&mut r)?;
    let mut centroid = vec![0f32; padded_dim];
    for value in &mut centroid {
        let mut b = [0u8; 4];
        r.read_exact(&mut b)?;
        *value = f32::from_le_bytes(b);
    }
    let mut starts = Vec::with_capacity(num_vectors);
    let mut key_bytes = 0usize;
    for _ in 0..num_vectors {
        let len = rle!(r, u32) as usize;
        let key_start = r.position() as usize;
        let key_end =
            key_start
                .checked_add(len)
                .ok_or(RabitqError::InvalidPersistence(
                    "segment v2 key offset overflow",
                ))?;
        if key_end > core_len {
            return Err(RabitqError::InvalidPersistence(
                "segment v2 key exceeds core",
            ));
        }
        let absolute = payload_offset.checked_add(key_start).ok_or(
            RabitqError::InvalidPersistence("segment v2 key offset overflow"),
        )?;
        starts.push(u32::try_from(absolute).map_err(|_| {
            RabitqError::InvalidPersistence("segment v2 key offset exceeds u32")
        })?);
        key_bytes = key_bytes.saturating_add(len);
        r.set_position(key_end as u64);
    }
    let bdl = u64_to_usize(rle!(r, u64))?;
    let batch_rel = r.position() as usize;
    let batch_end = batch_rel
        .checked_add(bdl)
        .ok_or(RabitqError::InvalidPersistence(
            "segment v2 batch_data offset overflow",
        ))?;
    if batch_end > core_len {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 batch_data exceeds core",
        ));
    }
    let batch_abs =
        payload_offset
            .checked_add(batch_rel)
            .ok_or(RabitqError::InvalidPersistence(
                "segment v2 batch_data offset overflow",
            ))?;
    r.set_position(batch_end as u64);
    let values_bytes =
        num_vectors
            .checked_mul(4)
            .ok_or(RabitqError::InvalidPersistence(
                "segment v2 scalar column size overflow",
            ))?;
    let mut scalar_offsets = [0usize; 4];
    let mut position = batch_end;
    for offset in &mut scalar_offsets {
        *offset = payload_offset.checked_add(position).ok_or(
            RabitqError::InvalidPersistence("segment v2 scalar offset overflow"),
        )?;
        position =
            position
                .checked_add(values_bytes)
                .ok_or(RabitqError::InvalidPersistence(
                    "segment v2 scalar offset overflow",
                ))?;
        if position > core_len {
            return Err(RabitqError::InvalidPersistence(
                "segment v2 scalar columns exceed core",
            ));
        }
    }
    if position != core_len {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 core length mismatch",
        ));
    }
    let expected_stride = ex_payload_len(padded_dim, ex_bits);
    if starts.len() != nv as usize || expected_stride != stride as usize {
        return Err(RabitqError::InvalidPersistence(
            "segment v2 layout mismatch",
        ));
    }
    let mapped_scalars = scalar_offsets.map(|offset| {
        crate::rabitq::ivf::cluster::F32Column::mapped(
            mapping.clone(),
            offset,
            num_vectors,
        )
    });
    let keys = crate::rabitq::ivf::cluster::ClusterKeys::mapped(
        mapping.clone(),
        starts,
        key_bytes,
    );
    let mapped = crate::rabitq::ivf::cluster::MappedBatch::new(
        mapping, batch_abs, bdl, padded_dim,
    )?;
    Ok(ClusterSegmentData {
        cluster_id,
        version,
        birth_version: 0,
        centroid,
        padded_dim,
        ex_bits,
        ids: Vec::new(),
        mapped_ids: Some(keys),
        mapped_scalars: Some(mapped_scalars),
        batch_data: Vec::new(),
        mapped_batch: Some(mapped),
        ex_codes_packed: ExCodeStore::default(),
        ex_base: ex_base as u64,
        ex_stride: expected_stride as u64,
        ex_payload: expected_stride as u32,
        ex_split_key: None,
        ex_len_prefix: false,
        f_add_ex: Vec::new(),
        f_rescale_ex: Vec::new(),
        delta: Vec::new(),
        vl: Vec::new(),
    })
}

/// Read many segments while downloading each pack object only once.
///
/// Eager loading used to issue one ranged GET per cluster segment even when
/// they all lived in one pack object. This helper groups the requested
/// filenames by pack, downloads each pack once, and decodes the requested
/// slices locally. Non-pack segment filenames fall back to individual reads.
pub async fn read_segments_bulk(
    istore: &IndexStore,
    filenames: &[String],
) -> Result<Vec<ClusterSegmentData>, RabitqError> {
    use std::collections::HashMap;

    let mut results: Vec<Option<ClusterSegmentData>> =
        (0..filenames.len()).map(|_| None).collect();
    let mut packs: HashMap<String, Vec<usize>> = HashMap::new();
    let mut singles: Vec<usize> = Vec::new();
    for (index, filename) in filenames.iter().enumerate() {
        if let Some((pack, _, _)) = parse_pack_segment_ref(filename) {
            packs.entry(pack.to_string()).or_default().push(index);
        } else {
            singles.push(index);
        }
    }
    for index in singles {
        results[index] = Some(read_segment_full(istore, &filenames[index]).await?);
    }
    for (pack, indices) in packs {
        let bytes = istore
            .store
            .get(&istore.full_path(&pack))
            .await
            .map_err(os_err)?
            .bytes()
            .await
            .map_err(os_err)?;
        for index in indices {
            let (_, offset, len) = parse_pack_segment_ref(&filenames[index])
                .ok_or(RabitqError::InvalidPersistence("pack ref disappeared"))?;
            let start = usize::try_from(offset)
                .map_err(|_| RabitqError::InvalidPersistence("pack offset overflow"))?;
            let length = usize::try_from(len)
                .map_err(|_| RabitqError::InvalidPersistence("pack length overflow"))?;
            let end = start
                .checked_add(length)
                .ok_or(RabitqError::InvalidPersistence("pack range overflow"))?;
            let segment = bytes.get(start..end).ok_or_else(|| {
                RabitqError::InvalidPersistence("pack segment range out of bounds")
            })?;
            results[index] = Some(decode_segment_bytes(segment)?);
        }
    }
    results
        .into_iter()
        .map(|value| {
            value.ok_or(RabitqError::InvalidPersistence(
                "segment was not materialized",
            ))
        })
        .collect()
}

// ---- segment read (centroid only, range request) ----

/// Read only the centroid from a segment file using a byte-range request.
///
/// Segment layout prefix:
///   [0..4)   magic
///   [4..8)   cluster_id u32
///   [8..12)  segment_version u32
///   [12..16) padded_dim u32
///   [16]     ex_bits u8
///   [17..21) num_vectors u32
///   [21..21+pd*4) centroid
pub async fn read_segment_centroid(
    istore: &IndexStore,
    key: &str,
    padded_dim: usize,
) -> Result<(u32, Vec<f32>), RabitqError> {
    let centroid_end = (21 + padded_dim * 4) as u64;
    let result = istore.segment_range(key, 0..centroid_end).await?;
    let b: &[u8] = result.as_slice();
    if b.len() < centroid_end as usize {
        return Err(RabitqError::InvalidPersistence(
            "segment too short for centroid range",
        ));
    }
    let cluster_id = u32::from_le_bytes([b[4], b[5], b[6], b[7]]);
    let mut centroid = vec![0.0f32; padded_dim];
    for (i, c) in centroid.iter_mut().enumerate() {
        let off = 21 + i * 4;
        *c = f32::from_le_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]]);
    }
    Ok((cluster_id, centroid))
}

// ---- selector directory (centroid-only) ----

/// Optional selector artifact: all centroids of one shard in one object.
///
/// Lazy opening used to read one small centroid range per cluster (nlist
/// requests per shard). With pack layouts that meant thousands of tiny ranged
/// GETs on a cold query, latency-bound rather than bandwidth-bound. The
/// selector object keeps the same data in one contiguous object so a cold
/// open is one GET instead of thousands.
pub const SELECTOR_FILENAME: &str = "selector_v1.bin";
const SELECTOR_MAGIC: [u8; 4] = *b"RBQS";
const SELECTOR_VERSION: u32 = 1;

/// Serialize `(cluster_id, centroid)` entries for the selector artifact.
pub fn serialize_selector(entries: &[(u32, Vec<f32>)], padded_dim: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + entries.len() * (4 + padded_dim * 4));
    out.extend_from_slice(&SELECTOR_MAGIC);
    out.extend_from_slice(&SELECTOR_VERSION.to_le_bytes());
    out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    out.extend_from_slice(&(padded_dim as u32).to_le_bytes());
    for (cluster_id, centroid) in entries {
        out.extend_from_slice(&cluster_id.to_le_bytes());
        for value in centroid.iter().take(padded_dim) {
            out.extend_from_slice(&value.to_le_bytes());
        }
        // Defensive: malformed centroid shorter than padded_dim is padded
        // with zeros rather than producing a truncated selector.
        for _ in centroid.len().min(padded_dim)..padded_dim {
            out.extend_from_slice(&0.0f32.to_le_bytes());
        }
    }
    out
}

/// Parse a selector artifact. Returns entries in the serialized order.
pub fn parse_selector(bytes: &[u8]) -> Result<Vec<(u32, Vec<f32>)>, RabitqError> {
    if bytes.len() < 16 || bytes[..4] != SELECTOR_MAGIC {
        return Err(RabitqError::InvalidPersistence("not a selector artifact"));
    }
    let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    if version != SELECTOR_VERSION {
        return Err(RabitqError::InvalidPersistence(
            "unsupported selector version",
        ));
    }
    let count = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    let padded_dim = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
    let entry_bytes = 4usize.checked_add(padded_dim.saturating_mul(4)).ok_or(
        RabitqError::InvalidPersistence("selector entry size overflow"),
    )?;
    let expected = 16usize
        .checked_add(count.saturating_mul(entry_bytes))
        .ok_or(RabitqError::InvalidPersistence("selector size overflow"))?;
    if bytes.len() < expected {
        return Err(RabitqError::InvalidPersistence(
            "truncated selector artifact",
        ));
    }
    let mut entries = Vec::with_capacity(count);
    let mut offset = 16;
    for _ in 0..count {
        let cluster_id =
            u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap());
        offset += 4;
        let mut centroid = Vec::with_capacity(padded_dim);
        for _ in 0..padded_dim {
            centroid.push(f32::from_le_bytes(
                bytes[offset..offset + 4].try_into().unwrap(),
            ));
            offset += 4;
        }
        entries.push((cluster_id, centroid));
    }
    Ok(entries)
}

/// Write the selector artifact for this shard (best effort caller decides).
pub async fn write_selector(
    istore: &IndexStore,
    entries: &[(u32, Vec<f32>)],
    padded_dim: usize,
) -> Result<(), RabitqError> {
    if entries.is_empty() {
        return Ok(());
    }
    let bytes = serialize_selector(entries, padded_dim);
    if crate::cache_config::config().index_ssd_bytes() > 0 {
        warm_segment_bytes(&istore.full_path(SELECTOR_FILENAME).to_string(), &bytes);
    }
    istore
        .store
        .put(&istore.full_path(SELECTOR_FILENAME), bytes.into())
        .await
        .map_err(os_err)?;
    Ok(())
}

/// Write a content-addressed selector artifact and return its path relative
/// to the index prefix. The path is stable for the same centroids, so repeated
/// rewrites do not create new objects.
pub async fn write_selector_versioned(
    istore: &IndexStore,
    entries: &[(u32, Vec<f32>)],
    padded_dim: usize,
) -> Result<String, RabitqError> {
    use sha2::{Digest, Sha256};
    if entries.is_empty() {
        return Err(RabitqError::InvalidPersistence(
            "cannot write an empty selector",
        ));
    }
    let bytes = serialize_selector(entries, padded_dim);
    let mut hasher = Sha256::new();
    hasher.update(&bytes);
    let digest = hasher.finalize();
    let mut name = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut name, "{byte:02x}");
    }
    let relative = format!("_selectors/{name}.bin");
    let path = istore.full_path(&relative);
    if crate::cache_config::config().index_ssd_bytes() > 0 {
        warm_segment_bytes(&path.to_string(), &bytes);
    }
    istore
        .store
        .put(&path, bytes.into())
        .await
        .map_err(os_err)?;
    Ok(relative)
}

/// Read the selector referenced by a header, falling back to the legacy fixed
/// path when the header predates selector versioning.
pub async fn read_selector_for_header(
    istore: &IndexStore,
    header: &IndexHeader,
) -> Result<Option<Vec<(u32, Vec<f32>)>>, RabitqError> {
    if let Some(relative) = &header.selector_path {
        let path = istore.full_path(relative);
        let key = path.to_string();
        if let Some(entry) = segment_cache_lookup(&key) {
            if let Some(bytes) = read_cached_segment(&key, &entry).await {
                return Ok(Some(parse_selector(&bytes)?));
            }
        }
        match istore.store.get(&path).await {
            Ok(result) => {
                let bytes = result.bytes().await.map_err(os_err)?;
                return Ok(Some(parse_selector(&bytes)?));
            }
            Err(object_store::Error::NotFound { .. }) => {
                // Fall through to the legacy artifact below.
            }
            Err(error) => return Err(os_err(error)),
        }
    }
    read_selector(istore).await
}

/// Read the optional selector artifact; `None` for old indexes.
pub async fn read_selector(
    istore: &IndexStore,
) -> Result<Option<Vec<(u32, Vec<f32>)>>, RabitqError> {
    let path = istore.full_path(SELECTOR_FILENAME);
    let key = path.to_string();
    if let Some(entry) = segment_cache_lookup(&key) {
        if let Some(bytes) = read_cached_segment(&key, &entry).await {
            return Ok(Some(parse_selector(&bytes)?));
        }
    }
    match istore.store.get(&path).await {
        Ok(result) => {
            let bytes = result.bytes().await.map_err(os_err)?;
            Ok(Some(parse_selector(&bytes)?))
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(os_err(error)),
    }
}

// ---- segment write ----

/// Write one cluster segment as an immutable object (v2 layout).
pub async fn write_segment(
    istore: &IndexStore,
    key: &str,
    seg: &ClusterSegmentData,
    version: u32,
) -> Result<u64, RabitqError> {
    let b = serialize_segment_auto(seg, version);
    let file_size = b.len() as u64;
    const BUFFER_BYTES: usize = 8 * 1024 * 1024;
    let path = istore.full_path(key);
    if !cfg!(test) && crate::cache_config::config().index_ssd_bytes() > 0 {
        // Non-packed layouts write one object per cluster; warm it so the
        // first query on this node does not fall back to object storage.
        // Unit tests delete objects and expect reads to fail, so keep the
        // cache out of their path.
        warm_segment_bytes(&path.to_string(), &b);
    }
    if b.len() < BUFFER_BYTES {
        let mut writer =
            BufWriter::with_capacity(Arc::clone(&istore.store), path, BUFFER_BYTES)
                .with_max_concurrency(1);
        writer.put(b.into()).await.map_err(os_err)?;
        // flush() alone does not publish BufWriter's small-object buffer.
        tokio::io::AsyncWriteExt::shutdown(&mut writer).await?;
        return Ok(file_size);
    }

    let mut upload = istore.store.put_multipart(&path).await.map_err(os_err)?;
    for mut bytes in object_store::PutPayload::from(b) {
        while !bytes.is_empty() {
            let part = bytes.split_to(bytes.len().min(BUFFER_BYTES));
            if let Err(error) = upload.put_part(part.into()).await {
                let _ = upload.abort().await;
                return Err(os_err(error));
            }
        }
    }
    match upload.complete().await {
        Ok(_) => Ok(file_size),
        Err(error) => {
            let _ = upload.abort().await;
            Err(os_err(error))
        }
    }
}

/// Marker separating the pack object name from its byte range in a
/// `SegmentEntry::segment_filename`.
const PACK_REF_MARKER: char = '#';

/// Encode a segment stored inside a pack object: `<pack name>#<offset>:<len>`.
///
/// Keeping the range in the catalog filename means readers can do a ranged GET
/// of exactly one cluster segment, while the catalog contract (`SegmentEntry`
/// fields, `index_commit`/`index_shard` schema) stays unchanged.
pub fn pack_segment_ref(pack_name: &str, offset: u64, len: u64) -> String {
    format!("{pack_name}{PACK_REF_MARKER}{offset}:{len}")
}

/// Split a `SegmentEntry::segment_filename` into `(pack_name, offset, len)`.
pub fn parse_pack_segment_ref(filename: &str) -> Option<(&str, u64, u64)> {
    let (pack, range) = filename.rsplit_once(PACK_REF_MARKER)?;
    if pack.is_empty() {
        return None;
    }
    let (offset, len) = range.split_once(':')?;
    Some((pack, offset.parse().ok()?, len.parse().ok()?))
}

/// Unique immutable pack object filename for one fresh shard build.
pub fn pack_filename() -> String {
    format!("pack_{}.seg", unique_suffix())
}

/// Unique, immutable segment filename.
pub fn segment_filename(cluster_id: u32, version: u32) -> String {
    format!(
        "cluster_{cluster_id:04}_{version:04}_{}.seg",
        unique_suffix()
    )
}

/// 16-hex-char random suffix for immutable object names.
fn unique_suffix() -> String {
    format!("{:016x}", rand::random::<u64>())
}

/// Convenience re-export used by the segment-writing paths.
pub type SegmentMap = BTreeMap<u32, Vec<SegmentEntry>>;

/// Group a flat list of segment entries by cluster id.
pub fn group_by_cluster(segments: &[SegmentEntry]) -> SegmentMap {
    let mut map: SegmentMap = BTreeMap::new();
    for segment in segments {
        map.entry(segment.cluster_id)
            .or_default()
            .push(segment.clone());
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn injected_error() -> object_store::Error {
        object_store::Error::Generic {
            store: "segment upload test",
            source: std::io::Error::other("injected upload failure").into(),
        }
    }

    #[derive(Debug, Default)]
    struct WriteProbe {
        inner: InMemory,
        failure: &'static str,
        puts: AtomicUsize,
        uploads: AtomicUsize,
        active_parts: Arc<AtomicUsize>,
        peak_parts: Arc<AtomicUsize>,
        aborts: Arc<AtomicUsize>,
    }

    impl std::fmt::Display for WriteProbe {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("segment write probe")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for WriteProbe {
        async fn put_opts(
            &self,
            path: &StorePath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.puts.fetch_add(1, Ordering::SeqCst);
            if self.failure == "put" {
                return Err(injected_error());
            }
            self.inner.put_opts(path, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            path: &StorePath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.uploads.fetch_add(1, Ordering::SeqCst);
            if self.failure == "start" {
                return Err(injected_error());
            }
            Ok(Box::new(UploadProbe {
                inner: self.inner.put_multipart_opts(path, opts).await?,
                failure: self.failure,
                active: Arc::clone(&self.active_parts),
                peak: Arc::clone(&self.peak_parts),
                aborts: Arc::clone(&self.aborts),
            }))
        }

        async fn get_opts(
            &self,
            path: &StorePath,
            opts: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.inner.get_opts(path, opts).await
        }

        fn delete_stream(
            &self,
            paths: BoxStream<'static, object_store::Result<StorePath>>,
        ) -> BoxStream<'static, object_store::Result<StorePath>> {
            self.inner.delete_stream(paths)
        }

        fn list(
            &self,
            prefix: Option<&StorePath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&StorePath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &StorePath,
            to: &StorePath,
            opts: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, opts).await
        }
    }

    #[derive(Debug)]
    struct UploadProbe {
        inner: Box<dyn MultipartUpload>,
        failure: &'static str,
        active: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
        aborts: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl MultipartUpload for UploadProbe {
        fn put_part(&mut self, payload: PutPayload) -> UploadPart {
            let future = self.inner.put_part(payload);
            let active = Arc::clone(&self.active);
            let peak = Arc::clone(&self.peak);
            let fail = self.failure == "part";
            Box::pin(async move {
                let count = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(count, Ordering::SeqCst);
                tokio::task::yield_now().await;
                let result = if fail {
                    Err(injected_error())
                } else {
                    future.await
                };
                active.fetch_sub(1, Ordering::SeqCst);
                result
            })
        }

        async fn complete(&mut self) -> object_store::Result<PutResult> {
            if self.failure == "complete" {
                return Err(injected_error());
            }
            self.inner.complete().await
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.aborts.fetch_add(1, Ordering::SeqCst);
            self.inner.abort().await
        }
    }

    fn segment(batch_bytes: usize) -> ClusterSegmentData {
        ClusterSegmentData::from_cluster_data(
            3,
            11,
            vec![0.25; 32],
            32,
            0,
            vec![IndexKey::new([0, 1, 255])],
            vec![0; batch_bytes],
            ExCodeStore::from(vec![Vec::new()]),
            vec![0.0],
            vec![0.0],
            vec![1.25],
            vec![-0.625],
        )
    }

    fn v2_fixture() -> ClusterSegmentData {
        let ids = vec![IndexKey::new([1, 2]), IndexKey::new([3, 4])];
        let ex_a: Vec<u8> = (0..12).map(|i| 0x10 + i as u8).collect();
        let ex_b: Vec<u8> = (0..12).map(|i| 0x80 + i as u8).collect();
        ClusterSegmentData::from_cluster_data(
            7,
            22,
            vec![0.5; 32],
            32,
            3,
            ids,
            vec![9; 64],
            ExCodeStore::from(vec![ex_a, ex_b]),
            vec![1.0, 2.0],
            vec![3.0, 4.0],
            vec![5.0, 6.0],
            vec![7.0, 8.0],
        )
    }

    #[test]
    fn v2_layout_supports_every_ex_bit_width() {
        for ex_bits in 0usize..=8 {
            let stride = ex_payload_len(32, ex_bits);
            let payload = |salt: u8| -> Vec<u8> {
                (0..stride).map(|i| salt.wrapping_add(i as u8)).collect()
            };
            let seg = ClusterSegmentData::from_cluster_data(
                9,
                23,
                vec![0.5; 32],
                32,
                ex_bits,
                vec![IndexKey::new([1]), IndexKey::new([2])],
                vec![7; 64],
                ExCodeStore::from(vec![payload(1), payload(2)]),
                vec![0.0; 2],
                vec![1.0; 2],
                vec![0.0; 2],
                vec![0.0; 2],
            );
            let bytes = serialize_segment_v2(&seg, 23);
            let decoded = decode_segment_v2_full(&bytes, true).unwrap();
            assert_eq!(decoded.ex_payload as usize, stride, "ex_bits={ex_bits}");
            assert_eq!(decoded.ex_stride as usize, stride, "ex_bits={ex_bits}");
            if ex_bits > 0 {
                assert_eq!(decoded.ex_codes_packed.get(0), &payload(1)[..]);
                assert_eq!(decoded.ex_codes_packed.get(1), &payload(2)[..]);
            }
            let (core_len, _, _, _, _, _) = parse_v2_trailer(&bytes).unwrap();
            let core = decode_segment_v2_core(&bytes[..core_len as usize]).unwrap();
            assert_eq!(core.ex_stride as usize, stride, "core ex_bits={ex_bits}");
        }
    }

    #[test]
    fn v2_roundtrip_preserves_core_and_ex_codes() {
        let seg = v2_fixture();
        let bytes = serialize_segment_v2(&seg, 22);
        assert_eq!(&bytes[..4], &SEGMENT_V2_MAGIC);
        let decoded = decode_segment_v2_full(&bytes, true).unwrap();
        assert_eq!(decoded.ids.len(), 2);
        assert_eq!(decoded.padded_dim, 32);
        assert_eq!(decoded.ex_bits, 3);
        assert_eq!(decoded.batch_data, vec![9; 64]);
        assert_eq!(decoded.f_add_ex, vec![1.0, 2.0]);
        assert_eq!(decoded.ex_codes_packed.len(), 2);
        assert_eq!(
            decoded.ex_codes_packed.get(0),
            &(0..12).map(|i| 0x10 + i as u8).collect::<Vec<_>>()[..]
        );
        assert_eq!(
            decoded.ex_codes_packed.get(1),
            &(0..12).map(|i| 0x80 + i as u8).collect::<Vec<_>>()[..]
        );
    }

    #[test]
    fn v2_core_section_decodes_without_ex_codes() {
        let seg = v2_fixture();
        let bytes = serialize_segment_v2(&seg, 22);
        let (core_len, _ex_base, stride, nv, _crc, _off) =
            parse_v2_trailer(&bytes).unwrap();
        assert_eq!(nv, 2);
        assert_eq!(stride, 12); // 32 dims * 3 bits / 8 = 12
        let core = decode_segment_v2_core(&bytes[..core_len as usize]).unwrap();
        assert!(core.ex_codes_packed.is_empty());
        assert_eq!(core.ex_stride, 12);
        assert_eq!(core.ids.len(), 2);
        assert_eq!(core.padded_dim, 32);
    }

    #[test]
    fn v2_cached_mapped_views_batch_codes_and_copies_params() {
        use crate::rabitq::ivf::cluster::ClusterData;
        let padded_dim = 32usize;
        let stride = ClusterData::batch_stride(padded_dim);
        let binary_bytes = padded_dim * crate::rabitq::simd::FASTSCAN_BATCH_SIZE / 8;
        let mut batch = vec![0u8; stride];
        for (index, byte) in batch[..binary_bytes].iter_mut().enumerate() {
            *byte = index as u8;
        }
        for (slot, value) in [1.5f32, 2.5, 3.5].iter().enumerate() {
            let start = binary_bytes + slot * 32 * 4;
            for lane in 0..32 {
                batch[start + lane * 4..start + lane * 4 + 4]
                    .copy_from_slice(&(*value + lane as f32).to_le_bytes());
            }
        }
        let ids = vec![IndexKey::new([1, 2])];
        let seg = ClusterSegmentData::from_cluster_data(
            7,
            0,
            vec![0.5; padded_dim],
            padded_dim,
            0,
            ids,
            batch.clone(),
            ExCodeStore::from(vec![Vec::new()]),
            vec![1.0],
            vec![2.0],
            vec![3.0],
            vec![4.0],
        );
        let bytes = serialize_segment_v2(&seg, 0);
        let mapping: SegmentMapping =
            Arc::new(SegmentBytes::Owned(bytes.into_boxed_slice()));
        let decoded = decode_segment_v2_cached_mapped(mapping, 0).unwrap();
        assert!(decoded.batch_data.is_empty());
        assert_eq!(decoded.batch_bytes(), batch.as_slice());
        let cluster = ClusterData::from_segment(decoded);
        assert_eq!(cluster.ids.len(), 1);
        assert_eq!(cluster.ids.key_bytes(0), &[1, 2]);
        assert_eq!(cluster.ids.key(0), IndexKey::new([1, 2]));
        assert_eq!(cluster.ids_version.len(), 1);
        assert_eq!(cluster.ids_version[0], 0);
        assert_eq!(cluster.ids_birth.len(), 1);
        assert_eq!(cluster.ids_birth[0], 0);
        assert_eq!(cluster.f_add_ex, vec![1.0]);
        assert_eq!(cluster.f_rescale_ex, vec![2.0]);
        assert_eq!(cluster.delta, vec![3.0]);
        assert_eq!(cluster.vl, vec![4.0]);
        assert_eq!(cluster.batch_bin_codes(0), &batch[..binary_bytes]);
        assert_eq!(cluster.batch_f_add(0)[0], 1.5);
        assert_eq!(cluster.batch_f_rescale(0)[31], 2.5 + 31.0);
        assert_eq!(cluster.batch_f_error(0)[7], 3.5 + 7.0);
    }

    #[test]
    fn v2_detects_corruption() {
        let seg = v2_fixture();
        let mut bytes = serialize_segment_v2(&seg, 22);
        let (core_len, _ex_base, _stride, _nv, _crc, _off) =
            parse_v2_trailer(&bytes).unwrap();
        bytes[core_len as usize] ^= 0xff; // first ex payload byte
        assert!(decode_segment_v2_full(&bytes, true).is_err());
    }

    #[tokio::test]
    async fn legacy_v1_object_is_rejected() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let istore = IndexStore::new(Arc::clone(&store), "legacy".into());
        // A legacy SEG2 header followed by arbitrary bytes: the production
        // reader must fail loudly instead of decoding a different layout.
        let mut bytes = b"SEG2".to_vec();
        bytes.extend_from_slice(&[0u8; 64]);
        store
            .put(&istore.full_path("old.seg"), bytes.into())
            .await
            .unwrap();
        let error = read_segment_full(&istore, "old.seg")
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("segment v2"), "{error}");
    }

    #[tokio::test]
    async fn small_segment_single_put_preserves_written_bytes() {
        let store = Arc::new(WriteProbe::default());
        let istore = IndexStore::new(store.clone(), "idx".into());
        let data = segment(512);
        let size = write_segment(&istore, "small.seg", &data, 11)
            .await
            .unwrap();
        assert_eq!(store.puts.load(Ordering::SeqCst), 1);
        assert_eq!(store.uploads.load(Ordering::SeqCst), 0);
        let body = store
            .get(&istore.full_path("small.seg"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        // The writer must store exactly the serialized bytes for the configured
        // layout (v2 by default, v1 when explicitly disabled).
        let expected = serialize_segment_auto(&data, 11);
        assert_eq!(body.as_ref(), expected.as_slice());
        assert_eq!(size, expected.len() as u64);
        let decoded = read_segment_full(&istore, "small.seg").await.unwrap();
        assert_eq!(decoded.ids, data.ids);
        assert_eq!(decoded.batch_data.len(), 512);
    }

    #[tokio::test]
    async fn multipart_segment_has_one_inflight_part_and_roundtrips() {
        let store = Arc::new(WriteProbe::default());
        let istore = IndexStore::new(store.clone(), "idx".into());
        let seg = segment(16 * 1024 * 1024 + 17);
        let size = write_segment(&istore, "large.seg", &seg, 11).await.unwrap();
        assert_eq!(store.puts.load(Ordering::SeqCst), 0);
        assert_eq!(store.uploads.load(Ordering::SeqCst), 1);
        assert_eq!(store.peak_parts.load(Ordering::SeqCst), 1);
        assert_eq!(
            store
                .head(&istore.full_path("large.seg"))
                .await
                .unwrap()
                .size,
            size
        );
        let decoded = read_segment_full(&istore, "large.seg").await.unwrap();
        assert_eq!(decoded.batch_data, seg.batch_data);
    }

    #[tokio::test]
    async fn segment_upload_failures_are_returned() {
        for failure in ["put", "start", "part", "complete"] {
            let store = Arc::new(WriteProbe {
                failure,
                ..Default::default()
            });
            let istore = IndexStore::new(store.clone(), "idx".into());
            let count = if failure == "put" {
                512
            } else {
                8 * 1024 * 1024 + 17
            };
            let error = write_segment(&istore, "failed.seg", &segment(count), 11)
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("injected upload failure"),
                "{failure}: {error}"
            );
            let expected_aborts = usize::from(matches!(failure, "part" | "complete"));
            assert_eq!(
                store.aborts.load(Ordering::SeqCst),
                expected_aborts,
                "{failure}"
            );
            assert!(
                istore
                    .store
                    .head(&istore.full_path("failed.seg"))
                    .await
                    .is_err()
            );
        }
    }

    #[test]
    fn pack_ref_round_trips_and_rejects_plain_names() {
        let name = pack_filename();
        let reference = pack_segment_ref(&name, 1234, 567);
        assert_eq!(
            parse_pack_segment_ref(&reference),
            Some((name.as_str(), 1234, 567))
        );
        assert!(parse_pack_segment_ref("plain.seg").is_none());
        assert!(parse_pack_segment_ref("#1:2").is_none());
        assert!(parse_pack_segment_ref("pack.lspk#x:2").is_none());
    }

    /// A pack is just concatenated segment bytes, and the catalog filename
    /// embeds the byte range: readers must ranged-GET one segment without
    /// listing or downloading the whole pack.
    #[tokio::test]
    async fn packed_segments_read_through_catalog_ranges() {
        let store = Arc::new(InMemory::new());
        let istore = IndexStore::new(store.clone(), "idx".into());
        let first = segment(257);
        let second = segment(311);
        let first_bytes = serialize_segment_v2(&first, 1);
        let second_bytes = serialize_segment_v2(&second, 2);
        let mut pack = first_bytes.clone();
        let second_offset = pack.len() as u64;
        pack.extend_from_slice(&second_bytes);
        let name = "pack_test.lspk";
        store
            .put(&istore.full_path(name), pack.into())
            .await
            .unwrap();
        let first_ref = pack_segment_ref(name, 0, first_bytes.len() as u64);
        let second_ref = pack_segment_ref(name, second_offset, second_bytes.len() as u64);

        let decoded = read_segment_full(&istore, &first_ref).await.unwrap();
        assert_eq!(decoded.cluster_id, first.cluster_id);
        assert_eq!(decoded.ids.len(), first.ids.len());
        assert_eq!(decoded.batch_data, first.batch_data);

        let decoded_second = read_segment_full(&istore, &second_ref).await.unwrap();
        assert_eq!(decoded_second.batch_data, second.batch_data);
        let (cluster_id, centroid) = read_segment_centroid(&istore, &second_ref, 32)
            .await
            .unwrap();
        assert_eq!(cluster_id, second.cluster_id);
        assert_eq!(centroid, second.centroid);
    }
    #[test]
    fn segment_cache_2q_only_admits_on_second_access() {
        let root = std::env::temp_dir()
            .join(format!("lakesoul-segcache-2q-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let mut cache = SegmentByteCache::new(1024 * 1024, root.clone());
        assert!(!cache.admit("idx/pack.seg#0:10"));
        assert!(
            cache.store.is_empty(),
            "first access must not fill the cache"
        );
        assert!(cache.admit("idx/pack.seg#0:10"));
        assert!(
            cache.store.is_empty(),
            "admission alone does not insert bytes"
        );
        let path = cache.file_for("idx/pack.seg#0:10").unwrap();
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"0123456789").unwrap();
        cache.insert("idx/pack.seg#0:10".into(), path, 10);
        assert_eq!(cache.store.used_bytes(), 10);
        assert!(cache.lookup("idx/pack.seg#0:10").is_some());
    }

    #[test]
    fn segment_cache_evicts_lru() {
        let root = std::env::temp_dir()
            .join(format!("lakesoul-segcache-lru-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        // capacity 40, entries of 10 bytes, all below capacity/4.
        let mut cache = SegmentByteCache::new(40, root.clone());
        for index in 0..5 {
            let key = format!("k{index}");
            let _ = cache.admit(&key);
            let _ = cache.admit(&key);
            let path = cache.file_for(&key).unwrap();
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, [index as u8; 10]).unwrap();
            cache.insert(key, path, 10);
        }
        assert!(
            cache.store.used_bytes() <= 40,
            "LRU must respect the byte budget"
        );
        assert!(cache.store.len() <= 4);
    }

    #[test]
    fn segment_cache_skips_oversized_segments() {
        let root = std::env::temp_dir()
            .join(format!("lakesoul-segcache-big-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let mut cache = SegmentByteCache::new(100, root.clone());
        let _ = cache.admit("big");
        let _ = cache.admit("big");
        let path = cache.file_for("big").unwrap();
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, [0u8; 50]).unwrap();
        cache.insert("big".into(), path, 50); // > capacity/4
        assert!(cache.store.is_empty());
        assert_eq!(cache.store.used_bytes(), 0);
    }

    #[test]
    fn segment_mapping_cache_is_bounded_lru() {
        use super::{
            SegmentBytes, SegmentMapping, SegmentMappingCache, SegmentMappingStats,
        };

        let mapping: SegmentMapping = std::sync::Arc::new(SegmentBytes::Owned(
            b"segment-mapping-cache-test".to_vec().into_boxed_slice(),
        ));
        let mut cache = SegmentMappingCache {
            maps: Default::default(),
            tick: 0,
            limit: 2,
        };
        cache.insert("a".into(), mapping.clone());
        cache.insert("b".into(), mapping.clone());
        // Touch `a` so `b` becomes the least recently used entry.
        assert!(cache.get("a").is_some());
        cache.insert("c".into(), mapping);
        assert_eq!(cache.maps.len(), 2);
        assert!(cache.get("a").is_some());
        assert!(cache.get("c").is_some());
        assert!(cache.get("b").is_none());
        assert_eq!(
            cache.stats(),
            SegmentMappingStats {
                cached: 2,
                limit: 2
            }
        );
    }
}
