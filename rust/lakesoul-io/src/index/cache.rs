// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Process-wide cache for loaded index shards.
//!
//! Every query used to re-read and re-merge the whole index shard from the
//! object store (tens to hundreds of milliseconds for large shards). The
//! cache keeps the loaded, in-memory index per `(kind, store identity,
//! prefix)` — or per `(kind, store identity, prefix, subkey)` for a shard that
//! splits one prefix into several keyed entries, such as a view plus its
//! per-split payloads — and reuses it while the caller resolves the same
//! commit id; a new commit (delta flush or rebuild) replaces the entry on the
//! next load.
//! Commit admission is ordered: only a commit at least as new as the cached
//! one may replace it, older-commit readers bypass the cache, and a loader
//! that was running when [`invalidate`] was called cannot resurrect its entry.
//!
//! The store identity is derived from the store's configuration (display form
//! and storage options), not from the handle the caller happens to hold: the
//! DataFusion side reaches the store through a metrics wrapper while the
//! native reader holds the plain store, and both must resolve the same entry
//! (see [`store_identity`]).  Two different stores can serve the same relative
//! path, so their identities must not collide either.
//!
//! Capacity is a byte budget derived from the internal adaptive vector
//! metadata budget (no public env knob; explicit `LAKESOUL_CACHE=0` disables
//! the cache); entries are evicted by weighted LRU.  Entries are type-erased
//! because one process may search several index kinds, which keeps the cache
//! and its byte accounting shared.

use std::any::Any;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

pub use crate::cache::store_namespace::StoreCacheNamespace;
use lakesoul_common::IndexKind;
use lakesoul_common::misc::SecretMap;
use moka::future::Cache;
use object_store::ObjectStore;
use tokio::sync::{Mutex as AsyncMutex, RwLock};
use tracing::{debug, info, warn};

/// A loaded index entry managed by [`get_or_load`], [`get_or_load_scoped`]
/// or [`get_or_load_keyed`].
pub trait IndexCacheEntry: Send + Sync + 'static {
    /// Catalog commit id the entry was loaded from.
    fn commit_id(&self) -> i64;

    /// In-memory footprint used for the LRU byte budget.
    fn memory_bytes(&self) -> usize;

    /// Whether this entry may be inserted into the shared L1 cache.
    ///
    /// Defaults to `true`.  A loader may return an entry that must be served
    /// to the current query but must not occupy L1 (for example text's
    /// heap-backed fallback for a split whose placement policy only allows
    /// the mmap-backed entry into L1, so it cannot evict pinned splits).  Such
    /// an entry is still returned to the caller, still records the usual
    /// miss metrics and keeps the caller's 2Q/fill bookkeeping, but is not
    /// inserted; the next access loads it again.
    fn cacheable_in_l1(&self) -> bool {
        true
    }
}

/// A cached entry plus the bookkeeping the type-erased cache needs.
#[derive(Clone)]
struct ErasedEntry {
    data: Arc<dyn Any + Send + Sync>,
    commit_id: i64,
    bytes: usize,
    _namespace: Option<Arc<crate::cache::store_namespace::StoreCacheNamespace>>,
}

static CACHE: LazyLock<Option<Cache<String, ErasedEntry>>> = LazyLock::new(|| {
    let capacity = lakesoul_vector::cache_config::config().cluster_bytes() as u64;
    if capacity == 0 {
        info!("index cache disabled by LAKESOUL_CACHE=0");
        return None;
    }
    info!(
        capacity_bytes = capacity,
        "index cache initialized (internal adaptive budget)"
    );
    metrics::describe_counter!(
        "lakesoul_index_cache_evictions_total",
        "Loaded index shards evicted from the in-memory index cache"
    );
    metrics::describe_counter!(
        "lakesoul_index_cache_evictions_by_kind_total",
        "Loaded index shards evicted from the in-memory index cache, by index kind"
    );
    metrics::describe_counter!(
        "lakesoul_index_cache_hits_total",
        "Loaded index shards served from the in-memory index cache"
    );
    metrics::describe_counter!(
        "lakesoul_index_cache_hits_by_kind_total",
        "Loaded index shards served from the in-memory index cache, by index kind"
    );
    metrics::describe_counter!(
        "lakesoul_index_cache_misses_total",
        "Loaded index shards that missed the in-memory index cache"
    );
    metrics::describe_counter!(
        "lakesoul_index_cache_misses_by_kind_total",
        "Loaded index shards that missed the in-memory index cache, by index kind"
    );
    Some(
        Cache::builder()
            .max_capacity(capacity)
            .weigher(|_key: &String, entry: &ErasedEntry| {
                entry.bytes.min(u32::MAX as usize) as u32
            })
            .eviction_listener(|key: Arc<String>, _entry: ErasedEntry, cause| {
                if matches!(
                    cause,
                    moka::notification::RemovalCause::Size
                        | moka::notification::RemovalCause::Replaced
                ) {
                    record_cache_eviction(key.as_str());
                }
            })
            .build(),
    )
});

pub(crate) fn profile_cache() -> bool {
    std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok()
}

static HITS: AtomicU64 = AtomicU64::new(0);
static MISSES: AtomicU64 = AtomicU64::new(0);

/// Configured in-memory budget, or `None` when caching is disabled.
pub fn capacity_bytes() -> Option<u64> {
    CACHE
        .as_ref()
        .and_then(|cache| cache.policy().max_capacity())
}

/// `(hits, misses)` since process start; for diagnostics and tests.
pub fn stats() -> (u64, u64) {
    (HITS.load(Ordering::Relaxed), MISSES.load(Ordering::Relaxed))
}

/// Index kind label of a cache key.
///
/// Cache keys have the shape `"{kind}\u{0}{identity}\u{0}{prefix}"` (see
/// [`cache_key`]) or `"{kind}\u{0}{identity}\u{0}{prefix}\u{0}{subkey}"` (see
/// [`keyed_cache_key`]), with the kind as the first segment. Keys without a
/// known kind segment are attributed to `"unknown"`, so the per-kind counters
/// always account for every recorded event.
fn cache_key_kind(key: &str) -> &'static str {
    let Some((kind, _identity_and_prefix)) = key.split_once('\u{0}') else {
        return "unknown";
    };
    match kind {
        "text" => IndexKind::Text.as_str(),
        "vector" => IndexKind::Vector.as_str(),
        _ => "unknown",
    }
}

fn record_cache_hit(key: &str, prefix: &str, entry: &ErasedEntry) {
    HITS.fetch_add(1, Ordering::Relaxed);
    metrics::counter!("lakesoul_index_cache_hits_total").increment(1);
    metrics::counter!(
        "lakesoul_index_cache_hits_by_kind_total",
        "kind" => cache_key_kind(key),
    )
    .increment(1);
    if profile_cache() {
        eprintln!(
            "[cache] hit key={} entry_bytes={} capacity={:?}",
            key,
            entry.bytes,
            capacity_bytes()
        );
    }
    debug!(prefix, "index cache hit");
}

fn record_cache_miss(key: &str) {
    MISSES.fetch_add(1, Ordering::Relaxed);
    metrics::counter!("lakesoul_index_cache_misses_total").increment(1);
    metrics::counter!(
        "lakesoul_index_cache_misses_by_kind_total",
        "kind" => cache_key_kind(key),
    )
    .increment(1);
    if profile_cache() {
        eprintln!("[cache] miss key={} capacity={:?}", key, capacity_bytes());
    }
}

/// Records one entry evicted from the cache on the global eviction counter and
/// the per-kind eviction counter.
///
/// Extracted from the eviction listener so the counters can be tested without
/// constructing the process-wide [`CACHE`].
fn record_cache_eviction(key: &str) {
    metrics::counter!("lakesoul_index_cache_evictions_total").increment(1);
    metrics::counter!(
        "lakesoul_index_cache_evictions_by_kind_total",
        "kind" => cache_key_kind(key),
    )
    .increment(1);
}

fn warn_if_oversized(prefix: &str, bytes: usize) {
    if let Some(capacity) = capacity_bytes()
        && bytes as u64 > capacity
    {
        warn!(
            prefix,
            bytes, capacity, "index shard exceeds cache budget; reloading on every query"
        );
    }
}

/// Whether one loaded entry is too large to occupy the shared L1 budget.
///
/// Like vector's per-shard cluster cache, an entry larger than the whole L1
/// budget is served to the current query but never inserted: admitting it
/// would evict every resident shard and turn the configured byte budget into
/// a soft bound.  Once the entry becomes mmap-backed (for example after text
/// L2 fill) its reported private heap bytes drop and a later load can fit.
fn exceeds_l1_budget(bytes: usize) -> bool {
    capacity_bytes().is_some_and(|capacity| bytes as u64 > capacity)
}

/// Run a loader for a query whose result must not be written into the cache
/// (caching disabled, or a newer commit is already cached).
pub(crate) async fn load_uncached<T, E, F, Fut>(loader: F) -> Result<Arc<T>, Arc<E>>
where
    E: Send + Sync + 'static,
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    loader().await.map(Arc::new).map_err(Arc::new)
}

/// Process-local namespace for one object store, shared by the index caches.
///
/// Uses the registered/canonical backend identity where possible and falls
/// back to the allocation identity for opaque stores.
pub fn store_namespace(store: &Arc<dyn ObjectStore>) -> Arc<StoreCacheNamespace> {
    crate::cache::store_namespace::store_cache_namespace_identified(store)
}

/// Number of shards of the per-key loader serialization locks.
///
/// The cache key is commit-agnostic while concurrent queries may resolve
/// different commits of the same shard.  Moka's `try_get_with` would make a
/// newer-commit query join an older-commit loader (and inherit its error), so
/// loaders are serialized per key with these async locks instead: the same
/// commit loads once, while a different commit waits, re-checks the cache, and
/// runs its own loader.  Loaders for different keys only collide when their
/// hashes share a shard.
const LOAD_LOCK_SHARDS: usize = 64;

static LOAD_LOCKS: LazyLock<Vec<AsyncMutex<()>>> =
    LazyLock::new(|| (0..LOAD_LOCK_SHARDS).map(|_| AsyncMutex::new(())).collect());

fn load_lock_for(key: &str) -> &'static AsyncMutex<()> {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut hasher);
    &LOAD_LOCKS[hasher.finish() as usize % LOAD_LOCK_SHARDS]
}

/// Gate serializing in-flight loader inserts against invalidations.
///
/// `get_or_load*` holds a read guard for the whole slow path (so a loader that
/// is already running can finish and insert); [`invalidate`],
/// [`invalidate_scoped_commit`] and [`invalidate_scoped_keyed`] take the write
/// guard before removing entries.  An invalidate that starts while a load is
/// in flight therefore waits for the insert and then removes the freshly
/// inserted entry instead of letting the load resurrect it afterwards.
///
/// The gate does not re-enter: a loader must not call [`invalidate`] (or any
/// other write-side cache API), or it would deadlock on its own read guard.
static INVALIDATION: LazyLock<RwLock<()>> = LazyLock::new(|| RwLock::new(()));

/// Normalize a shard prefix for cache keys and invalidation.
///
/// Callers and loaders disagree on whether a shard prefix carries a trailing
/// slash; both spellings must address the same entry.
fn normalize_prefix(prefix: &str) -> &str {
    prefix.trim_end_matches('/')
}

/// Cache key of a loaded index shard: `(kind, store identity, index_prefix)`.
///
/// `(kind, index_prefix)` is the shard identity of the metadata catalog —
/// `index_shard` has `unique (kind, index_prefix)` — but the same prefix can
/// be served by different object stores in one process (different endpoints,
/// buckets or local runtime roots), so the key also carries a stable store
/// identity.  See [`store_identity`]: two handles of the same store resolve
/// the same identity, two different stores do not.
///
/// A shard that caches several independent entries under one prefix (for
/// example a text view and its per-split payloads) appends a subkey; see
/// [`keyed_cache_key`].
fn cache_key(kind: IndexKind, identity: &str, prefix: &str) -> String {
    format!("{kind}\u{0}{identity}\u{0}{}", normalize_prefix(prefix))
}

/// Cache key of one keyed entry of an index shard:
/// `(kind, store identity, index_prefix, subkey)`.
///
/// The key extends [`cache_key`] with a final NUL-separated subkey, so the
/// 3-segment shard key and the keyed 4-segment keys never collide.  `subkey`
/// is caller-defined and must not contain NUL; key parsing relies on the
/// segment count, so an embedded NUL would make the key unparseable.
fn keyed_cache_key(
    kind: IndexKind,
    identity: &str,
    prefix: &str,
    subkey: &str,
) -> String {
    debug_assert!(
        !subkey.contains('\u{0}'),
        "index cache subkey must not contain NUL: {subkey:?}"
    );
    format!(
        "{kind}\u{0}{identity}\u{0}{}\u{0}{subkey}",
        normalize_prefix(prefix)
    )
}

fn scoped_cache_key(
    kind: IndexKind,
    prefix: &str,
    namespace: &crate::cache::store_namespace::StoreCacheNamespace,
) -> String {
    cache_key(kind, &namespace.token(), normalize_prefix(prefix))
}

fn scoped_keyed_cache_key(
    kind: IndexKind,
    prefix: &str,
    namespace: &crate::cache::store_namespace::StoreCacheNamespace,
    subkey: &str,
) -> String {
    keyed_cache_key(kind, &namespace.token(), normalize_prefix(prefix), subkey)
}

/// Stable identity of the object store an index shard is loaded from.
///
/// The identity is derived from the store's configuration, not from the
/// handle the caller holds: the DataFusion side reaches the same store through
/// a `MonitoredObjectStore` metrics wrapper while the native reader holds the
/// plain store, so a handle-based identity would give one shard two cache keys
/// and `is_loaded` could never report a hit.  The wrapper layer is stripped
/// before hashing.
///
/// The storage options are hashed in raw form (only a digest is kept, and
/// cache keys never leave the process): the display form of most stores omits
/// the endpoint — `AmazonS3(bucket)` is the same for two endpoints — so two
/// sessions that share an index prefix but read different object stores would
/// otherwise share one entry.  Different credentials to the same store produce
/// different identities; that only costs a duplicate entry, never a wrong one.
pub fn store_identity(
    store: &Arc<dyn ObjectStore>,
    options: Option<&SecretMap>,
) -> String {
    let display = canonical_store_display(store);
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    display.hash(&mut hasher);
    if let Some(options) = options {
        let mut entries: Vec<(&String, &String)> = options.iter().collect();
        // HashMap iteration order is not stable across instances; sort so two
        // handles configured identically hash identically.
        entries.sort();
        for (key, value) in entries {
            key.hash(&mut hasher);
            value.hash(&mut hasher);
        }
    }
    format!("{:016x}", hasher.finish())
}

/// Display form of the store itself, with the metrics decorators that
/// LakeSoul adds removed.
fn canonical_store_display(store: &Arc<dyn ObjectStore>) -> String {
    let mut display = store.to_string();
    // `MonitoredObjectStore(<kind>, <inner>)`: strip one wrapper per loop so
    // nested wrappers of an older runtime still canonicalize to the inner
    // store.
    while let Some(rest) = display.strip_prefix("MonitoredObjectStore(") {
        let Some((_kind, inner)) = rest.rsplit_once(", ") else {
            break;
        };
        let Some(inner) = inner.strip_suffix(')') else {
            break;
        };
        display = inner.to_string();
    }
    display
}

/// Shard prefix encoded in `key`, when `key` belongs to `kind`.
///
/// Three layouts address a shard prefix:
///
/// * legacy unscoped: `"{kind}\u{0}{prefix}"`;
/// * scoped: `"{kind}\u{0}{identity}\u{0}{prefix}"` (see [`cache_key`]);
/// * keyed: `"{kind}\u{0}{identity}\u{0}{prefix}\u{0}{subkey}"` (see
///   [`keyed_cache_key`]).
///
/// Prefixes, store identities and subkeys never contain NUL, so the segment
/// count identifies the layout.  A keyed 4-segment key must never be misread
/// as a 3-segment key whose prefix is its subkey: the parser therefore matches
/// the exact segment count instead of taking the last segment.
fn key_shard_prefix(key: &str, kind: IndexKind) -> Option<&str> {
    let mut segments = key.split('\u{0}');
    if segments.next()? != kind.as_str() {
        return None;
    }
    let rest: Vec<&str> = segments.collect();
    match rest.as_slice() {
        [prefix] => Some(prefix),
        [_identity, prefix] => Some(prefix),
        [_identity, prefix, _subkey] => Some(prefix),
        _ => None,
    }
}

/// Whether `key` is a cache entry of the shard `(kind, prefix)` under any
/// store identity (or under no identity, for entries of an older build).
///
/// Legacy shard-level keys and the keyed entries of the shard all match, so
/// [`invalidate`] removes the view/split entries together with the shard-level
/// entry when a shard is dropped and rebuilt.  The trailing slash is ignored
/// on both sides: loaders trim it before building the key, while some callers
/// of [`invalidate`] / [`is_loaded`] still hold the catalog's spelling.
fn key_belongs_to_shard(key: &str, kind: IndexKind, prefix: &str) -> bool {
    key_shard_prefix(key, kind).is_some_and(|shard_prefix| {
        shard_prefix.trim_end_matches('/') == normalize_prefix(prefix)
    })
}

fn keys_for_shard(
    cache: &Cache<String, ErasedEntry>,
    kind: IndexKind,
    prefix: &str,
) -> Vec<String> {
    cache
        .iter()
        .filter_map(|(key, _)| {
            key_belongs_to_shard(key.as_str(), kind, prefix)
                .then(|| key.as_str().to_string())
        })
        .collect()
}

/// Drop the cached entries of one shard, whichever store identity loaded
/// them.
///
/// The shard-level entry and any keyed entries of the shard (for example a
/// text view and its per-split payloads) are removed together, so a dropped
/// and rebuilt shard cannot keep serving entries from the old generation.
///
/// Used by `drop_vector_index` after the catalog rows and object files are
/// removed so this process cannot keep serving the old parsed index.
pub async fn invalidate(kind: IndexKind, prefix: &str) {
    let Some(cache) = CACHE.as_ref() else {
        return;
    };
    let prefix = normalize_prefix(prefix);
    // Wait for in-flight loaders before removing entries: a loader that was
    // started before this invalidation must not re-insert its entry afterwards.
    let _invalidate_guard = INVALIDATION.write().await;
    for key in keys_for_shard(cache, kind, prefix) {
        cache.invalidate(&key).await;
    }
}

/// Drop the cached entry of `(kind, store namespace, prefix)` only when it is
/// still at `commit_id`, returning whether an entry was removed.
///
/// Used after a deferred L2 fill to replace a heap-backed shard entry with the
/// mmap-backed one on the next access.  An older commit must never evict a
/// newer entry that replaced it while the fill was in flight.
///
/// This addresses the shard-level (3-segment) entry loaded by
/// [`get_or_load_scoped`]; keyed entries are invalidated one subkey at a time
/// with [`invalidate_scoped_keyed`].
pub async fn invalidate_scoped_commit(
    kind: IndexKind,
    prefix: &str,
    namespace: &StoreCacheNamespace,
    commit_id: i64,
) -> bool {
    let Some(cache) = CACHE.as_ref() else {
        return false;
    };
    let key = scoped_cache_key(kind, prefix, namespace);
    invalidate_if_commit_matches(cache, &key, commit_id).await
}

/// Drop the keyed entry of `(kind, store namespace, prefix, subkey)` only when
/// it is still at `commit_id`, returning whether an entry was removed.
///
/// The keyed counterpart of [`invalidate_scoped_commit`]: an older commit (for
/// example a deferred fill of one split) must never evict a newer commit that
/// replaced the entry, and it must not disturb the view or the other splits of
/// the shard.  Waits for an in-flight loader of the entry, like every
/// invalidation.
pub async fn invalidate_scoped_keyed(
    kind: IndexKind,
    prefix: &str,
    namespace: &StoreCacheNamespace,
    subkey: &str,
    commit_id: i64,
) -> bool {
    let Some(cache) = CACHE.as_ref() else {
        return false;
    };
    let key = scoped_keyed_cache_key(kind, prefix, namespace, subkey);
    invalidate_if_commit_matches(cache, &key, commit_id).await
}

/// Remove `key` when its entry is still at `commit_id`.
///
/// Takes the invalidation write guard so an in-flight loader of the entry
/// finishes and inserts before the entry is removed; the removal then sees
/// (and drops) the freshly inserted entry instead of letting the load
/// resurrect it afterwards.
async fn invalidate_if_commit_matches(
    cache: &Cache<String, ErasedEntry>,
    key: &str,
    commit_id: i64,
) -> bool {
    let _invalidate_guard = INVALIDATION.write().await;
    let matches = cache
        .get(key)
        .await
        .is_some_and(|entry| entry.commit_id == commit_id);
    if !matches {
        return false;
    }
    cache.invalidate(key).await;
    true
}

/// Whether the shard at `commit_id` is already loaded, so a query would not
/// touch any file (and therefore needs no reader lease).
///
/// A probe without a store handle cannot prove *which* store loaded an entry:
/// two stores can serve the same `(kind, prefix, commit_id)`, and accepting
/// the other store's entry as a hit would skip the lease that protects this
/// store's index files while they are read.  The probe therefore only matches
/// an identity-less key (the key layout of the older build); current loaders
/// always record a store identity, so an unscoped probe conservatively reports
/// a miss and the caller takes the lease.  Callers that hold the store
/// namespace use [`is_loaded_scoped`], which matches its own key.
pub async fn is_loaded(kind: IndexKind, prefix: &str, commit_id: i64) -> bool {
    let Some(cache) = CACHE.as_ref() else {
        return false;
    };
    cache
        .get(&format!("{kind}\u{0}{}", normalize_prefix(prefix)))
        .await
        .is_some_and(|entry| entry.commit_id == commit_id)
}

/// Whether the shard-level entry loaded by [`get_or_load_scoped`] is already
/// present at `commit_id` for this store namespace.
///
/// Keyed entries (`get_or_load_keyed`) live under their own 4-segment keys and
/// are not matched here.
pub async fn is_loaded_scoped(
    kind: IndexKind,
    prefix: &str,
    namespace: &crate::cache::store_namespace::StoreCacheNamespace,
    commit_id: i64,
) -> bool {
    let Some(cache) = CACHE.as_ref() else {
        return false;
    };
    cache
        .get(&scoped_cache_key(kind, prefix, namespace))
        .await
        .is_some_and(|entry| entry.commit_id == commit_id)
}

/// Return the cached entry for `(kind, store identity, prefix)` at
/// `commit_id`, if present.
///
/// Used by callers that can rebuild the loader inputs only on a miss (the
/// typed shard segment list is not free to clone).
pub async fn get_loaded<T: IndexCacheEntry>(
    identity: &str,
    kind: IndexKind,
    prefix: &str,
    commit_id: i64,
) -> Option<Arc<T>> {
    let cache = CACHE.as_ref()?;
    let entry = cache.get(&cache_key(kind, identity, prefix)).await?;
    if entry.commit_id != commit_id {
        return None;
    }
    entry.data.clone().downcast::<T>().ok()
}

/// Store-aware cache lookup for vector shards. Legacy callers without a store
/// identity must use `get_loaded`; native batch uses this scoped variant.
pub async fn get_loaded_scoped<T: IndexCacheEntry>(
    kind: IndexKind,
    prefix: &str,
    namespace: &crate::cache::store_namespace::StoreCacheNamespace,
    commit_id: i64,
) -> Option<Arc<T>> {
    let cache = CACHE.as_ref()?;
    let entry = cache
        .get(&scoped_cache_key(kind, prefix, namespace))
        .await?;
    if entry.commit_id != commit_id {
        return None;
    }
    entry.data.clone().downcast::<T>().ok()
}

/// Store-aware keyed lookup: return the cached entry for `(kind, store
/// namespace, prefix, subkey)` at `commit_id` without invoking a loader or
/// recording hit/miss metrics.
///
/// Intended for read-only probes (for example checking whether a view or split
/// entry is still resident in L1) and for callers that can rebuild loader
/// inputs only on a miss.  A different commit or entry type returns `None`.
pub async fn get_loaded_keyed<T: IndexCacheEntry>(
    kind: IndexKind,
    prefix: &str,
    namespace: &StoreCacheNamespace,
    subkey: &str,
    commit_id: i64,
) -> Option<Arc<T>> {
    let cache = CACHE.as_ref()?;
    let entry = cache
        .get(&scoped_keyed_cache_key(kind, prefix, namespace, subkey))
        .await?;
    if entry.commit_id != commit_id {
        return None;
    }
    entry.data.clone().downcast::<T>().ok()
}

/// Return the loaded index for `(kind, store identity, prefix)` at the
/// resolved commit, loading and caching it when needed.
///
/// The caller resolves the catalog commit before calling; a stale entry is
/// replaced when the commit id moved forward, so rebuilds and incremental
/// commits are picked up on the next query.  `loader` is only called on a
/// cache miss (or when the entry lost a race against a newer commit).
/// `identity` comes from [`store_identity`]; two stores serving the same
/// prefix load and cache separately.
///
/// Concurrency: loaders of the same key are serialized by a sharded async lock
/// and are never shared across commits; the load and insertion run under the
/// global invalidation read guard, so an [`invalidate`] cannot be overtaken by
/// an in-flight loader.  An older commit never evicts or replaces a newer
/// cached entry: it serves its own load without touching the cache.
pub async fn get_or_load<T, E, F, Fut>(
    identity: &str,
    kind: IndexKind,
    prefix: &str,
    commit_id: i64,
    loader: F,
) -> Result<Arc<T>, Arc<E>>
where
    T: IndexCacheEntry,
    E: Send + Sync + 'static,
    F: Fn() -> Fut + Clone,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    let Some(cache) = CACHE.as_ref() else {
        return load_uncached(loader).await;
    };
    let prefix = normalize_prefix(prefix);
    let key = cache_key(kind, identity, prefix);
    get_or_load_inner(cache, key, prefix, commit_id, None, loader).await
}

/// Store-aware loader for vector shards. This keeps the namespace guard alive
/// for exactly as long as the cached parsed index.
pub async fn get_or_load_scoped<T, E, F, Fut>(
    kind: IndexKind,
    prefix: &str,
    namespace: Arc<crate::cache::store_namespace::StoreCacheNamespace>,
    commit_id: i64,
    loader: F,
) -> Result<Arc<T>, Arc<E>>
where
    T: IndexCacheEntry,
    E: Send + Sync + 'static,
    F: Fn() -> Fut + Clone,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    let Some(cache) = CACHE.as_ref() else {
        return load_uncached(loader).await;
    };
    let prefix = normalize_prefix(prefix);
    let key = scoped_cache_key(kind, prefix, &namespace);
    get_or_load_inner(cache, key, prefix, commit_id, Some(namespace), loader).await
}

/// Store-aware keyed loader: return the cached entry for `(kind, store
/// namespace, prefix, subkey)` at `commit_id`, loading and caching it when
/// needed.
///
/// A shard prefix may cache several independent entries under distinct
/// `subkey`s (for example a text shard's view and its per-split payloads);
/// each subkey has its own cache key and commit admission, and loaders are
/// serialized per key, so one entry's load or invalidation never disturbs the
/// others.  `subkey` is
/// caller-defined and must not contain NUL (the caller guarantees this; key
/// parsing relies on the segment count).
///
/// Semantics match [`get_or_load_scoped`]: a hit must match both `commit_id`
/// and the entry type; an older commit never evicts a newer cached entry; an
/// entry larger than the L1 budget is returned to the caller but not inserted
/// (the caller can still finish its admission/fill work, and the next access
/// reloads it); an entry may also decline L1 admission through
/// [`IndexCacheEntry::cacheable_in_l1`] and is then returned without being
/// inserted; loader errors stay isolated to their own commit; and the load
/// runs under the invalidation read guard.
pub async fn get_or_load_keyed<T, E, F, Fut>(
    kind: IndexKind,
    prefix: &str,
    namespace: Arc<StoreCacheNamespace>,
    subkey: &str,
    commit_id: i64,
    loader: F,
) -> Result<Arc<T>, Arc<E>>
where
    T: IndexCacheEntry,
    E: Send + Sync + 'static,
    F: Fn() -> Fut + Clone,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    let Some(cache) = CACHE.as_ref() else {
        return load_uncached(loader).await;
    };
    let prefix = normalize_prefix(prefix);
    let key = scoped_keyed_cache_key(kind, prefix, &namespace, subkey);
    get_or_load_inner(cache, key, prefix, commit_id, Some(namespace), loader).await
}

/// Shared cache admission path of [`get_or_load`], [`get_or_load_scoped`] and
/// [`get_or_load_keyed`].
///
/// `key` already encodes the shard (and, for keyed entries, the subkey), while
/// `namespace` retains the store for as long as the cached entry lives.
async fn get_or_load_inner<T, E, F, Fut>(
    cache: &Cache<String, ErasedEntry>,
    key: String,
    prefix: &str,
    commit_id: i64,
    namespace: Option<Arc<StoreCacheNamespace>>,
    loader: F,
) -> Result<Arc<T>, Arc<E>>
where
    T: IndexCacheEntry,
    E: Send + Sync + 'static,
    F: Fn() -> Fut + Clone,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    // Fast path: a matching entry is served without taking any lock.
    let cached = cache.get(&key).await;
    if let Some(entry) = &cached
        && entry.commit_id == commit_id
        && let Ok(value) = entry.data.clone().downcast::<T>()
    {
        record_cache_hit(&key, prefix, entry);
        return Ok(value);
    }
    if cached
        .as_ref()
        .is_some_and(|entry| entry.commit_id > commit_id)
    {
        // A query that resolved an older commit must never evict the newer
        // commit this process already loaded (time travel or concurrent catalog
        // resolves).  Serve it directly without touching the cache.
        record_cache_miss(&key);
        return load_uncached(loader).await;
    }

    // Slow path: hold the invalidation read guard first, then serialize on the
    // per-key loader lock.  Guards are always acquired in this order.
    let t0 = std::time::Instant::now();
    let invalidation_guard = INVALIDATION.read().await;
    let load_lock = load_lock_for(&key);
    let load_guard = load_lock.lock().await;

    // Re-check after waiting: another loader for this key may have finished,
    // or a newer commit may be cached now.
    let cached = cache.get(&key).await;
    if let Some(entry) = &cached
        && entry.commit_id == commit_id
        && let Ok(value) = entry.data.clone().downcast::<T>()
    {
        record_cache_hit(&key, prefix, entry);
        return Ok(value);
    }
    if cached
        .as_ref()
        .is_some_and(|entry| entry.commit_id > commit_id)
    {
        drop(load_guard);
        drop(invalidation_guard);
        record_cache_miss(&key);
        return load_uncached(loader).await;
    }

    record_cache_miss(&key);
    let value = loader().await.map_err(Arc::new)?;
    let bytes = value.memory_bytes();
    let value = Arc::new(value);
    if !value.cacheable_in_l1() {
        debug!(
            prefix,
            commit_id,
            bytes,
            "index entry declined L1 admission; serving it without caching"
        );
        return Ok(value);
    }
    warn_if_oversized(prefix, bytes);
    if exceeds_l1_budget(bytes) {
        debug!(
            prefix,
            commit_id,
            bytes,
            "index shard exceeds the L1 budget; serving it without caching"
        );
        return Ok(value);
    }
    let data = value.clone() as Arc<dyn Any + Send + Sync>;
    cache
        .insert(
            key,
            ErasedEntry {
                commit_id,
                bytes,
                data,
                _namespace: namespace,
            },
        )
        .await;
    debug!(
        prefix,
        commit_id,
        bytes,
        elapsed = ?t0.elapsed(),
        "index cache miss, loaded"
    );
    Ok(value)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use metrics_exporter_prometheus::PrometheusBuilder;
    use object_store::local::LocalFileSystem;
    use object_store::memory::InMemory;
    use tokio::sync::Notify;
    use tokio::time::{sleep, timeout};

    use crate::cache::store_namespace::store_cache_namespace;
    use crate::object_store_metrics::MonitoredObjectStore;

    use super::*;

    #[derive(Clone, Debug)]
    struct TestEntry {
        commit_id: i64,
        bytes: usize,
        payload: u64,
    }

    impl IndexCacheEntry for TestEntry {
        fn commit_id(&self) -> i64 {
            self.commit_id
        }

        fn memory_bytes(&self) -> usize {
            self.bytes
        }
    }

    async fn load(
        commit_id: i64,
        bytes: usize,
    ) -> Result<TestEntry, std::convert::Infallible> {
        Ok(TestEntry {
            commit_id,
            bytes,
            payload: 0,
        })
    }

    async fn load_payload(
        commit_id: i64,
        payload: u64,
    ) -> Result<TestEntry, std::convert::Infallible> {
        Ok(TestEntry {
            commit_id,
            bytes: 8,
            payload,
        })
    }

    /// A fresh in-memory store namespace for one test.
    fn memory_namespace() -> Arc<StoreCacheNamespace> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store_cache_namespace(&store)
    }

    /// A small cache entry with the given commit and payload.
    fn test_entry(commit_id: i64, payload: u64) -> TestEntry {
        TestEntry {
            commit_id,
            bytes: 8,
            payload,
        }
    }

    /// A loader that counts its calls and returns a copy of `entry`.
    fn counting_loader(
        loads: &Arc<AtomicUsize>,
        entry: TestEntry,
    ) -> impl Fn() -> std::future::Ready<Result<TestEntry, std::convert::Infallible>> + Clone
    {
        let loads = Arc::clone(loads);
        move || {
            loads.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(entry.clone()))
        }
    }

    /// Commit of the cached keyed entry, or `None` when it is not cached.
    async fn cached_keyed_commit(
        kind: IndexKind,
        prefix: &str,
        namespace: &StoreCacheNamespace,
        subkey: &str,
    ) -> Option<i64> {
        let cache = CACHE.as_ref()?;
        cache
            .get(&scoped_keyed_cache_key(kind, prefix, namespace, subkey))
            .await
            .map(|entry| entry.commit_id)
    }

    /// A second entry type used to check that a type change reloads safely.
    #[derive(Clone)]
    struct OtherTestEntry {
        commit_id: i64,
    }

    impl IndexCacheEntry for OtherTestEntry {
        fn commit_id(&self) -> i64 {
            self.commit_id
        }

        fn memory_bytes(&self) -> usize {
            8
        }
    }

    /// Entry type that can decline L1 admission through `cacheable_in_l1`.
    #[derive(Clone)]
    struct L1PolicyEntry {
        commit_id: i64,
        cacheable: bool,
    }

    impl IndexCacheEntry for L1PolicyEntry {
        fn commit_id(&self) -> i64 {
            self.commit_id
        }

        fn memory_bytes(&self) -> usize {
            8
        }

        fn cacheable_in_l1(&self) -> bool {
            self.cacheable
        }
    }

    fn unique_prefix(tag: &str) -> String {
        format!("index_cache_{tag}_{}", uuid::Uuid::new_v4().simple())
    }

    async fn join_with_timeout<T>(task: tokio::task::JoinHandle<T>) -> T {
        timeout(Duration::from_secs(10), task)
            .await
            .expect("cache test task timed out")
            .expect("cache test task panicked")
    }

    fn local_store(root: &std::path::Path) -> Arc<dyn ObjectStore> {
        Arc::new(LocalFileSystem::new_with_prefix(root).unwrap())
    }

    #[tokio::test]
    async fn cache_reuses_loaded_entry_until_commit_changes() {
        let identity = "test-store";
        let prefix = "index_cache_reuse_test";
        let loads = AtomicUsize::new(0);

        let first = get_or_load(identity, IndexKind::Vector, prefix, 1, || {
            loads.fetch_add(1, Ordering::Relaxed);
            load(1, 16)
        })
        .await
        .unwrap();
        let second = get_or_load(identity, IndexKind::Vector, prefix, 1, || {
            loads.fetch_add(1, Ordering::Relaxed);
            load(1, 16)
        })
        .await
        .unwrap();
        assert!(
            Arc::ptr_eq(&first, &second),
            "same commit must reuse the cached entry"
        );

        let after = get_or_load(identity, IndexKind::Vector, prefix, 2, || load(2, 32))
            .await
            .unwrap();
        assert!(
            !Arc::ptr_eq(&first, &after),
            "new commit must reload the entry"
        );
        assert_eq!(after.commit_id(), 2);
        assert_eq!(loads.load(Ordering::Relaxed), 1, "cache hit must not load");
    }

    #[tokio::test]
    async fn cache_is_scoped_by_kind() {
        let identity = "test-store";
        let prefix = "index_cache_kind_scope_test";
        let vector = get_or_load(identity, IndexKind::Vector, prefix, 1, || load(1, 8))
            .await
            .unwrap();
        let text = get_or_load(identity, IndexKind::Text, prefix, 1, || load(1, 8))
            .await
            .unwrap();
        assert!(
            !Arc::ptr_eq(&vector, &text),
            "different kinds must not share a cache entry"
        );
    }

    #[tokio::test]
    async fn loaded_entries_match_the_commit() {
        let identity = "test-store";
        let prefix = "index_cache_is_loaded_test";
        assert!(
            get_loaded::<TestEntry>(identity, IndexKind::Vector, prefix, 1)
                .await
                .is_none()
        );
        let _ = get_or_load(identity, IndexKind::Vector, prefix, 1, || load(1, 8))
            .await
            .unwrap();
        let entry = get_loaded::<TestEntry>(identity, IndexKind::Vector, prefix, 1)
            .await
            .expect("loaded entry must be retrievable by its store identity");
        assert_eq!(entry.commit_id(), 1);
        assert!(
            get_loaded::<TestEntry>(identity, IndexKind::Vector, prefix, 2)
                .await
                .is_none(),
            "another commit must not match"
        );
        // An unscoped probe cannot prove which store loaded the entry; it must
        // miss a store-identified entry instead of skipping the reader lease.
        assert!(!is_loaded(IndexKind::Vector, prefix, 1).await);
    }

    #[tokio::test]
    async fn stale_commit_reader_does_not_evict_newer_entry() {
        let identity = "test-store";
        let prefix = "index_cache_stale_commit_test";
        let newest = get_or_load(identity, IndexKind::Text, prefix, 2, || {
            load_payload(2, 0x22)
        })
        .await
        .unwrap();
        let older = get_or_load(identity, IndexKind::Text, prefix, 1, || {
            load_payload(1, 0x11)
        })
        .await
        .unwrap();
        assert_eq!(older.commit_id(), 1);
        let cached = get_loaded::<TestEntry>(identity, IndexKind::Text, prefix, 2)
            .await
            .expect("newer entry must stay cached");
        assert_eq!(cached.commit_id(), 2);
        assert_eq!(cached.payload, 0x22);
        assert!(Arc::ptr_eq(&newest, &cached));
    }

    #[tokio::test]
    async fn is_loaded_scoped_matches_its_own_namespace() {
        let prefix = "index_cache_is_loaded_scoped_test";
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let namespace = crate::cache::store_namespace::store_cache_namespace(&store);
        assert!(!is_loaded_scoped(IndexKind::Vector, prefix, &namespace, 3).await);
        let _ = get_or_load_scoped(
            IndexKind::Vector,
            prefix,
            Arc::clone(&namespace),
            3,
            || load(3, 8),
        )
        .await
        .unwrap();
        assert!(is_loaded_scoped(IndexKind::Vector, prefix, &namespace, 3).await);
        assert!(!is_loaded_scoped(IndexKind::Vector, prefix, &namespace, 4).await);

        // A different store namespace does not see this entry.
        let other: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let other_namespace =
            crate::cache::store_namespace::store_cache_namespace(&other);
        assert!(!is_loaded_scoped(IndexKind::Vector, prefix, &other_namespace, 3).await);
    }

    /// Two object stores can serve the same relative index prefix; the cache
    /// must not answer one store's query with the other store's parsed index.
    #[tokio::test]
    async fn entries_are_scoped_by_store_identity() {
        let prefix = "index_cache_store_scope_test";
        let first = get_or_load("store-a", IndexKind::Text, prefix, 1, || {
            load_payload(1, 0xAA)
        })
        .await
        .unwrap();
        let second = get_or_load("store-b", IndexKind::Text, prefix, 1, || {
            load_payload(1, 0xBB)
        })
        .await
        .unwrap();
        assert!(
            !Arc::ptr_eq(&first, &second),
            "different stores must not share a cache entry"
        );
        assert_eq!(first.payload, 0xAA);
        assert_eq!(second.payload, 0xBB);

        // Each identity keeps hitting its own entry.
        let again = get_or_load("store-a", IndexKind::Text, prefix, 1, || {
            load_payload(1, 0xCC)
        })
        .await
        .unwrap();
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!(again.payload, 0xAA);
    }

    /// The DataFusion side reaches one store through the metrics wrapper while
    /// the native reader holds the plain store; both handles must resolve the
    /// same identity, or the shard gets two entries and `is_loaded` never hits
    /// (the double-key regression this cache key used to have).
    #[tokio::test]
    async fn store_identity_is_stable_across_handles_of_one_store() {
        let dir = tempfile::tempdir().unwrap();
        let plain = local_store(dir.path());
        let wrapped: Arc<dyn ObjectStore> =
            Arc::new(MonitoredObjectStore::new(Arc::clone(&plain), "local"));
        let plain_identity = store_identity(&plain, None);
        let wrapped_identity = store_identity(&wrapped, None);
        assert_eq!(
            plain_identity, wrapped_identity,
            "the metrics wrapper must not change the store identity"
        );

        let prefix = "index_cache_handle_identity_test";
        let loads = AtomicUsize::new(0);
        let first = get_or_load(&plain_identity, IndexKind::Text, prefix, 1, || {
            loads.fetch_add(1, Ordering::Relaxed);
            load(1, 8)
        })
        .await
        .unwrap();
        let second = get_or_load(&wrapped_identity, IndexKind::Text, prefix, 1, || {
            loads.fetch_add(1, Ordering::Relaxed);
            load(1, 8)
        })
        .await
        .unwrap();
        assert!(
            Arc::ptr_eq(&first, &second),
            "two handles of one store must share the entry"
        );
        assert_eq!(loads.load(Ordering::Relaxed), 1);
    }

    /// The display form of `AmazonS3` is the bucket only, so the storage
    /// options (endpoint, ...) have to be part of the identity as well.
    #[tokio::test]
    async fn store_identity_includes_storage_options() {
        let dir = tempfile::tempdir().unwrap();
        let store = local_store(dir.path());
        let first = SecretMap::from_map(HashMap::from([(
            "fs.s3a.endpoint".to_string(),
            "http://127.0.0.1:9000".to_string(),
        )]));
        let second = SecretMap::from_map(HashMap::from([(
            "fs.s3a.endpoint".to_string(),
            "http://127.0.0.2:9000".to_string(),
        )]));
        assert_ne!(
            store_identity(&store, None),
            store_identity(&store, Some(&first)),
            "configured stores must not share the unconfigured identity"
        );
        assert_ne!(
            store_identity(&store, Some(&first)),
            store_identity(&store, Some(&second)),
            "two endpoints must not share an identity"
        );
        // The same configuration built as a different map instance (HashMap
        // iteration order is not stable) must hash identically.
        let copy = SecretMap::from_map(first.clone().into_inner());
        assert_eq!(
            store_identity(&store, Some(&first)),
            store_identity(&store, Some(&copy))
        );
    }

    /// `invalidate` is used after a drop and has no store handle: it must drop
    /// the shard's entries of every store identity, and nothing else.
    #[tokio::test]
    async fn invalidate_drops_entries_of_all_store_identities() {
        let prefix = "index_cache_invalidate_all_test";
        let loads = AtomicUsize::new(0);
        for identity in ["store-a", "store-b"] {
            let _ = get_or_load(identity, IndexKind::Text, prefix, 1, || {
                loads.fetch_add(1, Ordering::Relaxed);
                load(1, 8)
            })
            .await
            .unwrap();
        }
        for identity in ["store-a", "store-b"] {
            assert!(
                get_loaded::<TestEntry>(identity, IndexKind::Text, prefix, 1)
                    .await
                    .is_some(),
                "both store identities must be cached before the drop"
            );
        }
        invalidate(IndexKind::Text, prefix).await;
        for identity in ["store-a", "store-b"] {
            assert!(
                get_loaded::<TestEntry>(identity, IndexKind::Text, prefix, 1)
                    .await
                    .is_none(),
                "invalidate must drop the entry of {identity}"
            );
        }

        // Another shard of the same kind is not touched.
        let other = "index_cache_invalidate_all_other_test";
        let _ = get_or_load("store-a", IndexKind::Text, other, 1, || load(1, 8))
            .await
            .unwrap();
        invalidate(IndexKind::Text, prefix).await;
        assert!(
            get_loaded::<TestEntry>("store-a", IndexKind::Text, other, 1)
                .await
                .is_some(),
            "invalidating one shard must not drop another"
        );

        let _ = get_or_load("store-a", IndexKind::Text, prefix, 1, || {
            loads.fetch_add(1, Ordering::Relaxed);
            load(1, 8)
        })
        .await
        .unwrap();
        assert_eq!(
            loads.load(Ordering::Relaxed),
            3,
            "both invalidated identities must load again"
        );
    }

    /// Same-commit concurrent misses load once: the per-key lock serializes
    /// the loaders and the waiters re-check the cache instead of running their
    /// own loader.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_same_commit_loads_once() {
        let prefix = unique_prefix("same_commit");
        let loads = Arc::new(AtomicUsize::new(0));
        let loader = {
            let loads = Arc::clone(&loads);
            move || {
                let loads = Arc::clone(&loads);
                async move {
                    loads.fetch_add(1, Ordering::SeqCst);
                    sleep(Duration::from_millis(80)).await;
                    Ok::<TestEntry, std::convert::Infallible>(TestEntry {
                        commit_id: 7,
                        bytes: 16,
                        payload: 0x77,
                    })
                }
            }
        };
        let mut tasks = Vec::new();
        for _ in 0..6 {
            let loader = loader.clone();
            let prefix = prefix.clone();
            tasks.push(tokio::spawn(async move {
                get_or_load("test-store", IndexKind::Text, &prefix, 7, loader)
                    .await
                    .unwrap()
            }));
        }
        let mut results = Vec::new();
        for task in tasks {
            results.push(join_with_timeout(task).await);
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1, "one loader per key");
        let first = &results[0];
        for value in &results {
            assert!(Arc::ptr_eq(first, value), "all queries share one entry");
        }
        assert_eq!(first.commit_id(), 7);
        let cached = get_loaded::<TestEntry>("test-store", IndexKind::Text, &prefix, 7)
            .await
            .expect("loaded entry must be cached");
        assert!(Arc::ptr_eq(first, &cached));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_same_commit_scoped_loads_once() {
        let prefix = unique_prefix("scoped_same_commit");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let namespace = store_cache_namespace(&store);
        let loads = Arc::new(AtomicUsize::new(0));
        let loader = {
            let loads = Arc::clone(&loads);
            move || {
                let loads = Arc::clone(&loads);
                async move {
                    loads.fetch_add(1, Ordering::SeqCst);
                    sleep(Duration::from_millis(80)).await;
                    Ok::<TestEntry, std::convert::Infallible>(TestEntry {
                        commit_id: 4,
                        bytes: 8,
                        payload: 0x44,
                    })
                }
            }
        };
        let mut tasks = Vec::new();
        for _ in 0..6 {
            let loader = loader.clone();
            let prefix = prefix.clone();
            let namespace = Arc::clone(&namespace);
            tasks.push(tokio::spawn(async move {
                get_or_load_scoped(IndexKind::Text, &prefix, namespace, 4, loader)
                    .await
                    .unwrap()
            }));
        }
        let mut results = Vec::new();
        for task in tasks {
            results.push(join_with_timeout(task).await);
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1, "one loader per key");
        let first = &results[0];
        for value in &results {
            assert!(Arc::ptr_eq(first, value), "all queries share one entry");
        }
        assert!(is_loaded_scoped(IndexKind::Text, &prefix, &namespace, 4).await);
    }

    /// A newer-commit query must not join an older-commit loader: it waits,
    /// loads its own commit, and its entry replaces the older one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn newer_commit_does_not_join_older_loader() {
        let prefix = unique_prefix("newer_commit");
        let old_started = Arc::new(Notify::new());
        let old_loads = Arc::new(AtomicUsize::new(0));
        let old_loader = {
            let old_started = Arc::clone(&old_started);
            let old_loads = Arc::clone(&old_loads);
            move || {
                let old_started = Arc::clone(&old_started);
                let old_loads = Arc::clone(&old_loads);
                async move {
                    old_loads.fetch_add(1, Ordering::SeqCst);
                    old_started.notify_one();
                    sleep(Duration::from_millis(120)).await;
                    Ok::<TestEntry, String>(TestEntry {
                        commit_id: 1,
                        bytes: 8,
                        payload: 0x11,
                    })
                }
            }
        };
        let old_prefix = prefix.clone();
        let old_task = tokio::spawn(async move {
            get_or_load("test-store", IndexKind::Text, &old_prefix, 1, old_loader).await
        });
        old_started.notified().await;

        let new_loads = Arc::new(AtomicUsize::new(0));
        let new_loader = {
            let new_loads = Arc::clone(&new_loads);
            move || {
                let new_loads = Arc::clone(&new_loads);
                async move {
                    new_loads.fetch_add(1, Ordering::SeqCst);
                    Ok::<TestEntry, String>(TestEntry {
                        commit_id: 2,
                        bytes: 8,
                        payload: 0x22,
                    })
                }
            }
        };
        let new_prefix = prefix.clone();
        let new_task = tokio::spawn(async move {
            get_or_load("test-store", IndexKind::Text, &new_prefix, 2, new_loader).await
        });

        let old = join_with_timeout(old_task).await.unwrap();
        let new = join_with_timeout(new_task).await.unwrap();
        assert_eq!(old.commit_id(), 1);
        assert_eq!(new.commit_id(), 2);
        assert_eq!(old_loads.load(Ordering::SeqCst), 1);
        assert_eq!(new_loads.load(Ordering::SeqCst), 1);
        let cached = get_loaded::<TestEntry>("test-store", IndexKind::Text, &prefix, 2)
            .await
            .expect("newer commit must be cached");
        assert_eq!(cached.commit_id(), 2);
        assert!(Arc::ptr_eq(&new, &cached));
        assert!(
            get_loaded::<TestEntry>("test-store", IndexKind::Text, &prefix, 1)
                .await
                .is_none(),
            "the older commit must not stay cached"
        );
    }

    /// An older-commit query must never evict a newer cached entry: it serves
    /// its own load without writing to the cache.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn older_commit_does_not_evict_newer_entry() {
        let prefix = unique_prefix("older_commit");
        let new_started = Arc::new(Notify::new());
        let new_loads = Arc::new(AtomicUsize::new(0));
        let new_loader = {
            let new_started = Arc::clone(&new_started);
            let new_loads = Arc::clone(&new_loads);
            move || {
                let new_started = Arc::clone(&new_started);
                let new_loads = Arc::clone(&new_loads);
                async move {
                    new_loads.fetch_add(1, Ordering::SeqCst);
                    new_started.notify_one();
                    sleep(Duration::from_millis(120)).await;
                    Ok::<TestEntry, String>(TestEntry {
                        commit_id: 2,
                        bytes: 8,
                        payload: 0x22,
                    })
                }
            }
        };
        let new_prefix = prefix.clone();
        let new_task = tokio::spawn(async move {
            get_or_load("test-store", IndexKind::Text, &new_prefix, 2, new_loader).await
        });
        new_started.notified().await;

        let old_loads = Arc::new(AtomicUsize::new(0));
        let old_loader = {
            let old_loads = Arc::clone(&old_loads);
            move || {
                let old_loads = Arc::clone(&old_loads);
                async move {
                    old_loads.fetch_add(1, Ordering::SeqCst);
                    sleep(Duration::from_millis(10)).await;
                    Ok::<TestEntry, String>(TestEntry {
                        commit_id: 1,
                        bytes: 8,
                        payload: 0x11,
                    })
                }
            }
        };
        let old_prefix = prefix.clone();
        let old_task = tokio::spawn(async move {
            get_or_load("test-store", IndexKind::Text, &old_prefix, 1, old_loader).await
        });

        let new = join_with_timeout(new_task).await.unwrap();
        let old = join_with_timeout(old_task).await.unwrap();
        assert_eq!(new.commit_id(), 2);
        assert_eq!(old.commit_id(), 1);
        assert_eq!(new_loads.load(Ordering::SeqCst), 1);
        assert_eq!(old_loads.load(Ordering::SeqCst), 1);
        let cached = get_loaded::<TestEntry>("test-store", IndexKind::Text, &prefix, 2)
            .await
            .expect("newer entry must stay cached");
        assert_eq!(cached.commit_id(), 2);
        assert!(Arc::ptr_eq(&new, &cached));
        assert!(
            get_loaded::<TestEntry>("test-store", IndexKind::Text, &prefix, 1)
                .await
                .is_none(),
            "the older commit must not be cached"
        );
    }

    /// A loader error belongs to its own commit: a concurrent query for a
    /// newer commit must not inherit it, and a failing older commit must not
    /// remove a newer cached entry.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commit_load_error_does_not_propagate() {
        let prefix = unique_prefix("error_isolation");
        let old_started = Arc::new(Notify::new());
        let old_loader = {
            let old_started = Arc::clone(&old_started);
            move || {
                let old_started = Arc::clone(&old_started);
                async move {
                    old_started.notify_one();
                    sleep(Duration::from_millis(120)).await;
                    Err::<TestEntry, String>("old commit load failed".to_string())
                }
            }
        };
        let old_prefix = prefix.clone();
        let old_task = tokio::spawn(async move {
            get_or_load("test-store", IndexKind::Text, &old_prefix, 1, old_loader).await
        });
        old_started.notified().await;

        let new_loads = Arc::new(AtomicUsize::new(0));
        let new_loader = {
            let new_loads = Arc::clone(&new_loads);
            move || {
                let new_loads = Arc::clone(&new_loads);
                async move {
                    new_loads.fetch_add(1, Ordering::SeqCst);
                    Ok::<TestEntry, String>(TestEntry {
                        commit_id: 2,
                        bytes: 8,
                        payload: 0x22,
                    })
                }
            }
        };
        let new_prefix = prefix.clone();
        let new_task = tokio::spawn(async move {
            get_or_load("test-store", IndexKind::Text, &new_prefix, 2, new_loader).await
        });

        let old = join_with_timeout(old_task).await;
        let new = join_with_timeout(new_task).await;
        assert!(old.is_err(), "the older commit loader must fail");
        let new = new.expect("the newer commit must not inherit the old error");
        assert_eq!(new.commit_id(), 2);
        assert_eq!(new_loads.load(Ordering::SeqCst), 1);
        let cached = get_loaded::<TestEntry>("test-store", IndexKind::Text, &prefix, 2)
            .await
            .expect("newer commit must be cached");
        assert_eq!(cached.commit_id(), 2);

        let error = get_or_load("test-store", IndexKind::Text, &prefix, 1, || async {
            Err::<TestEntry, String>("cached newer commit must win".to_string())
        })
        .await
        .expect_err("the older commit loader must fail");
        assert!(error.contains("cached newer commit must win"));
        let cached = get_loaded::<TestEntry>("test-store", IndexKind::Text, &prefix, 2)
            .await
            .expect("newer commit must stay cached");
        assert_eq!(cached.commit_id(), 2);
    }

    /// `invalidate` waits for an in-flight loader and removes its entry: the
    /// loader must not resurrect the shard after the invalidation.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invalidate_waits_for_in_flight_load() {
        let prefix = unique_prefix("invalidate_inflight");
        let started = Arc::new(Notify::new());
        let loader = {
            let started = Arc::clone(&started);
            move || {
                let started = Arc::clone(&started);
                async move {
                    started.notify_one();
                    sleep(Duration::from_millis(150)).await;
                    Ok::<TestEntry, std::convert::Infallible>(TestEntry {
                        commit_id: 5,
                        bytes: 8,
                        payload: 0x55,
                    })
                }
            }
        };
        let load_prefix = prefix.clone();
        let load_task = tokio::spawn(async move {
            get_or_load("test-store", IndexKind::Text, &load_prefix, 5, loader).await
        });
        started.notified().await;
        let inv_prefix = prefix.clone();
        let invalidate_task = tokio::spawn(async move {
            invalidate(IndexKind::Text, &inv_prefix).await;
        });
        sleep(Duration::from_millis(20)).await;
        assert!(
            !invalidate_task.is_finished(),
            "invalidate must wait for the in-flight loader"
        );
        let loaded = join_with_timeout(load_task).await.unwrap();
        assert_eq!(loaded.commit_id(), 5);
        join_with_timeout(invalidate_task).await;
        assert!(
            get_loaded::<TestEntry>("test-store", IndexKind::Text, &prefix, 5)
                .await
                .is_none(),
            "an in-flight load must not resurrect an invalidated entry"
        );
    }

    /// `invalidate_scoped_commit` removes only the exact commit and normalizes
    /// the prefix spelling.
    #[tokio::test]
    async fn invalidate_scoped_commit_checks_commit_and_normalizes_prefix() {
        let prefix = unique_prefix("scoped_invalidate");
        let with_slash = format!("{prefix}/");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let namespace = store_cache_namespace(&store);
        let _ = get_or_load_scoped(
            IndexKind::Text,
            &with_slash,
            Arc::clone(&namespace),
            11,
            || load(11, 8),
        )
        .await
        .unwrap();
        assert!(is_loaded_scoped(IndexKind::Text, &prefix, &namespace, 11).await);
        assert!(
            !invalidate_scoped_commit(IndexKind::Text, &prefix, &namespace, 10).await,
            "a different commit must not be removed"
        );
        assert!(is_loaded_scoped(IndexKind::Text, &prefix, &namespace, 11).await);
        assert!(
            invalidate_scoped_commit(IndexKind::Text, &with_slash, &namespace, 11).await,
            "the matching commit must be removed"
        );
        assert!(!is_loaded_scoped(IndexKind::Text, &prefix, &namespace, 11).await);
        assert!(
            !invalidate_scoped_commit(IndexKind::Text, &prefix, &namespace, 11).await,
            "a second invalidation has nothing left to remove"
        );
    }

    /// The 2Q commit-scoped invalidation likewise waits for an in-flight
    /// loader, so the deferred fill hand-off cannot leave a resurrected
    /// heap-backed entry behind.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invalidate_scoped_commit_waits_for_in_flight_load() {
        let prefix = unique_prefix("scoped_invalidate_inflight");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let namespace = store_cache_namespace(&store);
        let started = Arc::new(Notify::new());
        let loader = {
            let started = Arc::clone(&started);
            move || {
                let started = Arc::clone(&started);
                async move {
                    started.notify_one();
                    sleep(Duration::from_millis(150)).await;
                    Ok::<TestEntry, std::convert::Infallible>(TestEntry {
                        commit_id: 5,
                        bytes: 8,
                        payload: 0x55,
                    })
                }
            }
        };
        let load_namespace = Arc::clone(&namespace);
        let load_prefix = prefix.clone();
        let load_task = tokio::spawn(async move {
            get_or_load_scoped(IndexKind::Text, &load_prefix, load_namespace, 5, loader)
                .await
        });
        started.notified().await;
        let inv_namespace = Arc::clone(&namespace);
        let inv_prefix = prefix.clone();
        let invalidate_task = tokio::spawn(async move {
            invalidate_scoped_commit(IndexKind::Text, &inv_prefix, &inv_namespace, 5)
                .await
        });
        sleep(Duration::from_millis(20)).await;
        assert!(
            !invalidate_task.is_finished(),
            "scoped commit invalidation must wait for the in-flight loader"
        );
        let loaded = join_with_timeout(load_task).await.unwrap();
        assert_eq!(loaded.commit_id(), 5);
        let removed = join_with_timeout(invalidate_task).await;
        assert!(removed, "the in-flight commit entry must be removed");
        assert!(!is_loaded_scoped(IndexKind::Text, &prefix, &namespace, 5).await);
    }

    /// Both prefix spellings address the same entry for loads, probes and
    /// invalidation, on both the unscoped and scoped key layouts.
    #[tokio::test]
    async fn trailing_slash_prefix_matches_normalized_entry() {
        let prefix = unique_prefix("slash");
        let with_slash = format!("{prefix}/");
        let loads = Arc::new(AtomicUsize::new(0));
        let loader = {
            let loads = Arc::clone(&loads);
            move || {
                let loads = Arc::clone(&loads);
                async move {
                    loads.fetch_add(1, Ordering::SeqCst);
                    load(3, 8).await
                }
            }
        };
        let first = get_or_load(
            "test-store",
            IndexKind::Text,
            &with_slash,
            3,
            loader.clone(),
        )
        .await
        .unwrap();
        assert!(
            get_loaded::<TestEntry>("test-store", IndexKind::Text, &prefix, 3)
                .await
                .is_some()
        );
        assert!(
            get_loaded::<TestEntry>("test-store", IndexKind::Text, &with_slash, 3)
                .await
                .is_some()
        );
        let second = get_or_load("test-store", IndexKind::Text, &prefix, 3, loader)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(loads.load(Ordering::SeqCst), 1);
        invalidate(IndexKind::Text, &with_slash).await;
        assert!(
            get_loaded::<TestEntry>("test-store", IndexKind::Text, &prefix, 3)
                .await
                .is_none()
        );

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let namespace = store_cache_namespace(&store);
        let scoped_prefix = unique_prefix("slash_scoped");
        let scoped_with_slash = format!("{scoped_prefix}/");
        let _ = get_or_load_scoped(
            IndexKind::Text,
            &scoped_with_slash,
            Arc::clone(&namespace),
            4,
            || load(4, 8),
        )
        .await
        .unwrap();
        assert!(is_loaded_scoped(IndexKind::Text, &scoped_prefix, &namespace, 4).await);
        assert!(
            get_loaded_scoped::<TestEntry>(
                IndexKind::Text,
                &scoped_prefix,
                &namespace,
                4
            )
            .await
            .is_some()
        );
        assert!(
            invalidate_scoped_commit(IndexKind::Text, &scoped_prefix, &namespace, 4)
                .await
        );
        assert!(!is_loaded_scoped(IndexKind::Text, &scoped_prefix, &namespace, 4).await);
    }

    /// The scoped path counts a real load as a miss and a reuse as a hit; an
    /// entry larger than the L1 budget is still served to the query but is
    /// never inserted, so the next access loads it again.
    #[tokio::test]
    async fn scoped_path_counts_misses_and_skips_oversized_entries() {
        let Some(capacity) = capacity_bytes() else {
            return;
        };
        let (_, misses_before) = stats();
        let prefix = unique_prefix("scoped_metrics");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let namespace = store_cache_namespace(&store);
        let loads = Arc::new(AtomicUsize::new(0));
        let loader = {
            let loads = Arc::clone(&loads);
            move || {
                let loads = Arc::clone(&loads);
                async move {
                    loads.fetch_add(1, Ordering::SeqCst);
                    load(5, 8).await
                }
            }
        };
        let first = get_or_load_scoped(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            5,
            loader.clone(),
        )
        .await
        .unwrap();
        let (_, misses_after_load) = stats();
        assert!(
            misses_after_load > misses_before,
            "a scoped cache miss must count as a miss"
        );
        let (hits_before, _) = stats();
        let second = get_or_load_scoped(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            5,
            loader,
        )
        .await
        .unwrap();
        let (hits_after, _) = stats();
        assert!(
            hits_after > hits_before,
            "a scoped cache hit must count as a hit"
        );
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        // An entry larger than the budget still loads and returns its value,
        // but it must not enter L1 (it would evict every resident shard).
        let huge = usize::try_from(capacity.saturating_add(1)).unwrap_or(usize::MAX);
        let huge_prefix = unique_prefix("scoped_oversized");
        let huge_loads = Arc::new(AtomicUsize::new(0));
        let huge_loader = {
            let huge_loads = Arc::clone(&huge_loads);
            move || {
                let huge_loads = Arc::clone(&huge_loads);
                async move {
                    huge_loads.fetch_add(1, Ordering::SeqCst);
                    Ok::<TestEntry, std::convert::Infallible>(TestEntry {
                        commit_id: 6,
                        bytes: huge,
                        payload: 0x66,
                    })
                }
            }
        };
        let oversized = get_or_load_scoped(
            IndexKind::Text,
            &huge_prefix,
            Arc::clone(&namespace),
            6,
            huge_loader.clone(),
        )
        .await
        .unwrap();
        assert_eq!(oversized.commit_id(), 6);
        assert_eq!(oversized.memory_bytes(), huge);
        let oversized_again = get_or_load_scoped(
            IndexKind::Text,
            &huge_prefix,
            Arc::clone(&namespace),
            6,
            huge_loader,
        )
        .await
        .unwrap();
        assert_eq!(oversized_again.commit_id(), 6);
        assert_eq!(
            huge_loads.load(Ordering::SeqCst),
            2,
            "an oversized entry must not be retained in L1"
        );
    }

    /// A cached entry of another type is reloaded instead of panicking on the
    /// downcast; the failed type check is treated as a miss.
    #[tokio::test]
    async fn type_change_reloads_without_panicking() {
        let prefix = unique_prefix("type_change");
        let first = get_or_load("test-store", IndexKind::Text, &prefix, 1, || load(1, 8))
            .await
            .unwrap();
        assert_eq!(first.commit_id(), 1);
        let second: Arc<OtherTestEntry> =
            get_or_load("test-store", IndexKind::Text, &prefix, 1, || async {
                Ok::<OtherTestEntry, std::convert::Infallible>(OtherTestEntry {
                    commit_id: 1,
                })
            })
            .await
            .unwrap();
        assert_eq!(second.commit_id(), 1);
        let third: Arc<TestEntry> =
            get_or_load("test-store", IndexKind::Text, &prefix, 1, || load(1, 16))
                .await
                .unwrap();
        assert_eq!(third.memory_bytes(), 16);
    }

    /// Render the metrics recorded while `record` runs on the current thread
    /// with a fresh local Prometheus recorder.
    fn rendered_metrics(record: impl FnOnce()) -> String {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, record);
        handle.render()
    }

    fn cached_test_entry() -> ErasedEntry {
        ErasedEntry {
            data: Arc::new(()),
            commit_id: 1,
            bytes: 8,
            _namespace: None,
        }
    }

    #[test]
    fn cache_key_kind_parses_known_kinds_and_falls_back_to_unknown() {
        for kind in IndexKind::ALL {
            let scoped = cache_key(kind, "store-identity", "index_prefix");
            assert_eq!(
                cache_key_kind(&scoped),
                kind.as_str(),
                "scoped key must carry its kind: {scoped:?}"
            );
            // Legacy unscoped keys (`"{kind}\0{prefix}"`) start with the same
            // kind segment.
            let legacy = format!("{kind}\u{0}index_prefix");
            assert_eq!(cache_key_kind(&legacy), kind.as_str());
            let keyed = keyed_cache_key(kind, "store-identity", "index_prefix", "v:1");
            assert_eq!(
                cache_key_kind(&keyed),
                kind.as_str(),
                "keyed key must carry its kind: {keyed:?}"
            );
        }
        for key in [
            "",
            "text",
            "vector",
            "garbage\0store-identity\0index_prefix",
            "Text\0store-identity\0index_prefix",
            "\0store-identity\0index_prefix",
        ] {
            assert_eq!(
                cache_key_kind(key),
                "unknown",
                "key must be attributed to unknown: {key:?}"
            );
        }
    }

    #[test]
    fn hit_and_miss_metrics_are_split_by_kind() {
        let text_key = cache_key(IndexKind::Text, "store", "metrics_text");
        let vector_key = cache_key(IndexKind::Vector, "store", "metrics_vector");
        let unknown_key = "other\0store\0metrics_unknown";
        let entry = cached_test_entry();

        let rendered = rendered_metrics(|| {
            record_cache_hit(&text_key, "metrics_text", &entry);
            record_cache_hit(&vector_key, "metrics_vector", &entry);
            record_cache_hit(&vector_key, "metrics_vector", &entry);
            record_cache_hit(unknown_key, "metrics_unknown", &entry);
            record_cache_miss(&text_key);
            record_cache_miss(&vector_key);
            record_cache_miss(unknown_key);
        });

        for expected in [
            "lakesoul_index_cache_hits_total 4",
            "lakesoul_index_cache_hits_by_kind_total{kind=\"text\"} 1",
            "lakesoul_index_cache_hits_by_kind_total{kind=\"vector\"} 2",
            "lakesoul_index_cache_hits_by_kind_total{kind=\"unknown\"} 1",
            "lakesoul_index_cache_misses_total 3",
            "lakesoul_index_cache_misses_by_kind_total{kind=\"text\"} 1",
            "lakesoul_index_cache_misses_by_kind_total{kind=\"vector\"} 1",
            "lakesoul_index_cache_misses_by_kind_total{kind=\"unknown\"} 1",
        ] {
            assert!(
                rendered.contains(expected),
                "missing `{expected}` in:\n{rendered}"
            );
        }
    }

    #[test]
    fn eviction_metrics_are_split_by_kind() {
        let text_key = cache_key(IndexKind::Text, "store", "metrics_evict_text");
        let vector_key = cache_key(IndexKind::Vector, "store", "metrics_evict_vector");
        let unknown_key = "other\0store\0metrics_evict_unknown";

        let rendered = rendered_metrics(|| {
            record_cache_eviction(&text_key);
            record_cache_eviction(&vector_key);
            record_cache_eviction(&vector_key);
            record_cache_eviction(unknown_key);
        });

        for expected in [
            "lakesoul_index_cache_evictions_total 4",
            "lakesoul_index_cache_evictions_by_kind_total{kind=\"text\"} 1",
            "lakesoul_index_cache_evictions_by_kind_total{kind=\"vector\"} 2",
            "lakesoul_index_cache_evictions_by_kind_total{kind=\"unknown\"} 1",
        ] {
            assert!(
                rendered.contains(expected),
                "missing `{expected}` in:\n{rendered}"
            );
        }
    }

    /// Keyed entries follow the same commit matching and reuse rules as the
    /// shard-level scoped entries, and stay invisible to the legacy key.
    #[tokio::test]
    async fn keyed_cache_reuses_entry_until_commit_changes() {
        let prefix = unique_prefix("keyed_reuse");
        let namespace = memory_namespace();
        let loads = Arc::new(AtomicUsize::new(0));

        let first = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "v:1",
            1,
            counting_loader(&loads, test_entry(1, 0x11)),
        )
        .await
        .unwrap();
        assert_eq!(first.commit_id(), 1);
        assert_eq!(loads.load(Ordering::SeqCst), 1);
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "v:1").await,
            Some(1)
        );
        assert!(
            !is_loaded_scoped(IndexKind::Text, &prefix, &namespace, 1).await,
            "a keyed entry must not satisfy the legacy shard-level probe"
        );
        assert!(
            get_loaded_scoped::<TestEntry>(IndexKind::Text, &prefix, &namespace, 1)
                .await
                .is_none(),
            "a keyed entry must not satisfy the legacy shard-level lookup"
        );
        let loaded =
            get_loaded_keyed::<TestEntry>(IndexKind::Text, &prefix, &namespace, "v:1", 1)
                .await
                .expect("keyed entry must be readable by its subkey");
        assert!(Arc::ptr_eq(&first, &loaded));
        assert!(
            get_loaded_keyed::<TestEntry>(IndexKind::Text, &prefix, &namespace, "v:1", 2)
                .await
                .is_none(),
            "another commit must not match"
        );
        assert!(
            get_loaded_keyed::<TestEntry>(
                IndexKind::Text,
                &prefix,
                &namespace,
                "v:other",
                1
            )
            .await
            .is_none(),
            "another subkey must not match"
        );
        assert!(
            get_loaded_keyed::<OtherTestEntry>(
                IndexKind::Text,
                &prefix,
                &namespace,
                "v:1",
                1
            )
            .await
            .is_none(),
            "a different entry type must not be downcast"
        );

        let second = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "v:1",
            1,
            counting_loader(&loads, test_entry(1, 0x22)),
        )
        .await
        .unwrap();
        assert!(
            Arc::ptr_eq(&first, &second),
            "same commit must reuse the cached keyed entry"
        );
        assert_eq!(second.payload, 0x11);
        assert_eq!(loads.load(Ordering::SeqCst), 1, "cache hit must not load");

        let newer = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "v:1",
            2,
            counting_loader(&loads, test_entry(2, 0x22)),
        )
        .await
        .unwrap();
        assert!(
            !Arc::ptr_eq(&first, &newer),
            "new commit must reload the keyed entry"
        );
        assert_eq!(newer.commit_id(), 2);
        assert_eq!(loads.load(Ordering::SeqCst), 2);
        let newer_again = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "v:1",
            2,
            counting_loader(&loads, test_entry(2, 0x33)),
        )
        .await
        .unwrap();
        assert!(Arc::ptr_eq(&newer, &newer_again));
        assert_eq!(newer_again.payload, 0x22);
        assert_eq!(loads.load(Ordering::SeqCst), 2);
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "v:1").await,
            Some(2)
        );
        let loaded =
            get_loaded_keyed::<TestEntry>(IndexKind::Text, &prefix, &namespace, "v:1", 2)
                .await
                .expect("newer keyed entry must be readable by its subkey");
        assert_eq!(loaded.payload, 0x22);
    }

    /// An entry whose `cacheable_in_l1` returns `false` is still returned to
    /// the caller, but not inserted into L1; the next access reloads it.  The
    /// shared helper enforces the same opt-out for scoped and unscoped loads.
    #[tokio::test]
    async fn entry_declining_l1_admission_is_served_but_not_cached() {
        let prefix = unique_prefix("keyed_decline_l1");
        let namespace = memory_namespace();
        let loads = Arc::new(AtomicUsize::new(0));
        let loader = {
            let loads = Arc::clone(&loads);
            move || {
                let loads = Arc::clone(&loads);
                async move {
                    loads.fetch_add(1, Ordering::SeqCst);
                    Ok::<L1PolicyEntry, std::convert::Infallible>(L1PolicyEntry {
                        commit_id: 9,
                        cacheable: false,
                    })
                }
            }
        };

        let first = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "s:9:split",
            9,
            loader.clone(),
        )
        .await
        .unwrap();
        assert_eq!(first.commit_id(), 9);
        assert!(!first.cacheable_in_l1());
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "s:9:split").await,
            None,
            "an entry declining L1 admission must not be inserted"
        );
        let second = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "s:9:split",
            9,
            loader,
        )
        .await
        .unwrap();
        assert_eq!(second.commit_id(), 9);
        assert_eq!(
            loads.load(Ordering::SeqCst),
            2,
            "the declined entry must be reloaded on every access"
        );

        let scoped_prefix = unique_prefix("scoped_decline_l1");
        let scoped_loads = Arc::new(AtomicUsize::new(0));
        let scoped_loader = {
            let scoped_loads = Arc::clone(&scoped_loads);
            move || {
                let scoped_loads = Arc::clone(&scoped_loads);
                async move {
                    scoped_loads.fetch_add(1, Ordering::SeqCst);
                    Ok::<L1PolicyEntry, std::convert::Infallible>(L1PolicyEntry {
                        commit_id: 10,
                        cacheable: false,
                    })
                }
            }
        };
        for _ in 0..2 {
            let loaded = get_or_load_scoped(
                IndexKind::Text,
                &scoped_prefix,
                Arc::clone(&namespace),
                10,
                scoped_loader.clone(),
            )
            .await
            .unwrap();
            assert_eq!(loaded.commit_id(), 10);
        }
        assert_eq!(
            scoped_loads.load(Ordering::SeqCst),
            2,
            "the declined scoped entry must be reloaded on every access"
        );
        assert!(!is_loaded_scoped(IndexKind::Text, &scoped_prefix, &namespace, 10).await);
    }

    /// Different subkeys of one prefix are independent entries: loading one
    /// does not replace or reload another, and the same subkey under another
    /// prefix or kind is a different entry.
    #[tokio::test]
    async fn keyed_entries_coexist_for_different_subkeys() {
        let prefix = unique_prefix("keyed_coexist");
        let other_prefix = unique_prefix("keyed_coexist_other");
        let namespace = memory_namespace();
        let loads = Arc::new(AtomicUsize::new(0));

        let mut entries = HashMap::new();
        for (subkey, payload) in [
            ("v:1", 0x01u64),
            ("s:1:split-a", 0x0A),
            ("s:1:split-b", 0x0B),
        ] {
            let entry = get_or_load_keyed(
                IndexKind::Text,
                &prefix,
                Arc::clone(&namespace),
                subkey,
                1,
                counting_loader(&loads, test_entry(1, payload)),
            )
            .await
            .unwrap();
            assert_eq!(entry.commit_id(), 1);
            assert_eq!(entry.payload, payload);
            entries.insert(subkey, entry);
        }
        assert_eq!(loads.load(Ordering::SeqCst), 3);
        let view = &entries["v:1"];
        let split_a = &entries["s:1:split-a"];
        let split_b = &entries["s:1:split-b"];
        assert!(!Arc::ptr_eq(view, split_a));
        assert!(!Arc::ptr_eq(split_a, split_b));
        assert!(!Arc::ptr_eq(view, split_b));

        // Reading one existing subkey hits only its own entry.
        let split_a_again = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "s:1:split-a",
            1,
            counting_loader(&loads, test_entry(1, 0xFA)),
        )
        .await
        .unwrap();
        assert!(Arc::ptr_eq(split_a, &split_a_again));
        assert_eq!(split_a_again.payload, 0x0A);
        assert_eq!(loads.load(Ordering::SeqCst), 3);
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "v:1").await,
            Some(1)
        );
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "s:1:split-b")
                .await,
            Some(1)
        );

        // The same subkey under another prefix or kind is a separate entry.
        let other_prefix_entry = get_or_load_keyed(
            IndexKind::Text,
            &other_prefix,
            Arc::clone(&namespace),
            "s:1:split-a",
            1,
            counting_loader(&loads, test_entry(1, 0xCA)),
        )
        .await
        .unwrap();
        assert_eq!(other_prefix_entry.payload, 0xCA);
        assert!(!Arc::ptr_eq(split_a, &other_prefix_entry));
        let vector_entry = get_or_load_keyed(
            IndexKind::Vector,
            &prefix,
            Arc::clone(&namespace),
            "s:1:split-a",
            1,
            counting_loader(&loads, test_entry(1, 0xCC)),
        )
        .await
        .unwrap();
        assert_eq!(vector_entry.payload, 0xCC);
        assert!(!Arc::ptr_eq(split_a, &vector_entry));
        assert_eq!(loads.load(Ordering::SeqCst), 5);
    }

    /// An older-commit keyed reader must not evict or overwrite the newer
    /// cached keyed entry; it is served its own load without touching the cache.
    #[tokio::test]
    async fn keyed_older_commit_does_not_evict_newer_entry() {
        let prefix = unique_prefix("keyed_older_commit");
        let namespace = memory_namespace();
        let loads = Arc::new(AtomicUsize::new(0));
        let subkey = "s:2:split";

        let newest = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            subkey,
            2,
            counting_loader(&loads, test_entry(2, 0x22)),
        )
        .await
        .unwrap();
        let older = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            subkey,
            1,
            counting_loader(&loads, test_entry(1, 0x11)),
        )
        .await
        .unwrap();
        assert_eq!(older.commit_id(), 1);
        assert_eq!(older.payload, 0x11);
        assert_eq!(loads.load(Ordering::SeqCst), 2);
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, subkey).await,
            Some(2),
            "the newer keyed commit must stay cached"
        );
        let newer_again = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            subkey,
            2,
            counting_loader(&loads, test_entry(2, 0xEE)),
        )
        .await
        .unwrap();
        assert!(Arc::ptr_eq(&newest, &newer_again));
        assert_eq!(newer_again.payload, 0x22);
        assert_eq!(loads.load(Ordering::SeqCst), 2);
    }

    /// A keyed entry larger than the L1 budget is still returned to the
    /// caller, but not inserted: the next access reloads it.
    #[tokio::test]
    async fn keyed_oversized_entry_is_served_without_caching() {
        let Some(capacity) = capacity_bytes() else {
            return;
        };
        let huge = usize::try_from(capacity.saturating_add(1)).unwrap_or(usize::MAX);
        let prefix = unique_prefix("keyed_oversized");
        let namespace = memory_namespace();
        let loads = Arc::new(AtomicUsize::new(0));
        let loader = counting_loader(
            &loads,
            TestEntry {
                commit_id: 6,
                bytes: huge,
                payload: 0x66,
            },
        );

        let first = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "s:6:split",
            6,
            loader.clone(),
        )
        .await
        .unwrap();
        assert_eq!(first.commit_id(), 6);
        assert_eq!(first.memory_bytes(), huge);
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "s:6:split").await,
            None,
            "an oversized keyed entry must not enter L1"
        );
        let second = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "s:6:split",
            6,
            loader,
        )
        .await
        .unwrap();
        assert_eq!(second.commit_id(), 6);
        assert_eq!(second.memory_bytes(), huge);
        assert_eq!(
            loads.load(Ordering::SeqCst),
            2,
            "an oversized keyed entry must be reloaded on every access"
        );
    }

    /// Keyed entries share the per-key loader lock: concurrent misses for the
    /// same key and commit load once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_keyed_same_commit_loads_once() {
        let prefix = unique_prefix("keyed_same_commit");
        let namespace = memory_namespace();
        let loads = Arc::new(AtomicUsize::new(0));
        let loader = {
            let loads = Arc::clone(&loads);
            move || {
                let loads = Arc::clone(&loads);
                async move {
                    loads.fetch_add(1, Ordering::SeqCst);
                    sleep(Duration::from_millis(80)).await;
                    Ok::<TestEntry, std::convert::Infallible>(test_entry(4, 0x44))
                }
            }
        };
        let mut tasks = Vec::new();
        for _ in 0..6 {
            let loader = loader.clone();
            let prefix = prefix.clone();
            let namespace = Arc::clone(&namespace);
            tasks.push(tokio::spawn(async move {
                get_or_load_keyed(
                    IndexKind::Text,
                    &prefix,
                    namespace,
                    "s:4:split",
                    4,
                    loader,
                )
                .await
                .unwrap()
            }));
        }
        let mut results = Vec::new();
        for task in tasks {
            results.push(join_with_timeout(task).await);
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1, "one loader per key");
        let first = &results[0];
        for value in &results {
            assert!(Arc::ptr_eq(first, value), "all queries share one entry");
        }
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "s:4:split").await,
            Some(4)
        );
    }

    /// The keyed path records the same global hit/miss counters as the scoped
    /// path.
    #[tokio::test]
    async fn keyed_path_counts_misses_and_hits() {
        if capacity_bytes().is_none() {
            return;
        }
        let prefix = unique_prefix("keyed_metrics");
        let namespace = memory_namespace();
        let loads = Arc::new(AtomicUsize::new(0));
        let loader = counting_loader(&loads, test_entry(1, 0x01));

        let (_, misses_before) = stats();
        let first = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "v:1",
            1,
            loader.clone(),
        )
        .await
        .unwrap();
        let (_, misses_after) = stats();
        assert!(
            misses_after > misses_before,
            "a keyed cache miss must count as a miss"
        );

        let (hits_before, _) = stats();
        let second = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "v:1",
            1,
            loader,
        )
        .await
        .unwrap();
        let (hits_after, _) = stats();
        assert!(
            hits_after > hits_before,
            "a keyed cache hit must count as a hit"
        );
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(loads.load(Ordering::SeqCst), 1);
    }

    /// `invalidate_scoped_keyed` removes only the matching subkey and commit
    /// (normalizing the prefix spelling), leaving the other keyed entries and
    /// the legacy shard-level entry untouched.
    #[tokio::test]
    async fn invalidate_scoped_keyed_matches_subkey_and_commit() {
        let prefix = unique_prefix("keyed_invalidate");
        let with_slash = format!("{prefix}/");
        let namespace = memory_namespace();
        let loads = Arc::new(AtomicUsize::new(0));

        let _ = get_or_load_scoped(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            11,
            counting_loader(&loads, test_entry(11, 0x00)),
        )
        .await
        .unwrap();
        for (subkey, payload) in [
            ("v:11", 0x01u64),
            ("s:11:split-a", 0x0A),
            ("s:11:split-b", 0x0B),
        ] {
            let _ = get_or_load_keyed(
                IndexKind::Text,
                &prefix,
                Arc::clone(&namespace),
                subkey,
                11,
                counting_loader(&loads, test_entry(11, payload)),
            )
            .await
            .unwrap();
        }
        assert_eq!(loads.load(Ordering::SeqCst), 4);

        // Wrong commit, subkey or kind must not remove anything.
        assert!(
            !invalidate_scoped_keyed(
                IndexKind::Text,
                &prefix,
                &namespace,
                "s:11:split-a",
                10
            )
            .await,
            "a different commit must not be removed"
        );
        assert!(
            !invalidate_scoped_keyed(
                IndexKind::Text,
                &prefix,
                &namespace,
                "s:11:split-other",
                11
            )
            .await,
            "a different subkey must not be removed"
        );
        assert!(
            !invalidate_scoped_keyed(
                IndexKind::Vector,
                &prefix,
                &namespace,
                "s:11:split-a",
                11
            )
            .await,
            "a different kind must not be removed"
        );
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "s:11:split-a")
                .await,
            Some(11)
        );

        // The matching subkey and commit are removed; the trailing slash on
        // the prefix is normalized.
        assert!(
            invalidate_scoped_keyed(
                IndexKind::Text,
                &with_slash,
                &namespace,
                "s:11:split-a",
                11
            )
            .await,
            "the matching keyed commit must be removed"
        );
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "s:11:split-a")
                .await,
            None
        );
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "s:11:split-b")
                .await,
            Some(11)
        );
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "v:11").await,
            Some(11)
        );
        assert!(
            is_loaded_scoped(IndexKind::Text, &prefix, &namespace, 11).await,
            "keyed invalidation must not touch the legacy shard-level entry"
        );
        assert!(
            !invalidate_scoped_keyed(
                IndexKind::Text,
                &prefix,
                &namespace,
                "s:11:split-a",
                11
            )
            .await,
            "a second invalidation has nothing left to remove"
        );

        // Legacy commit invalidation only removes the legacy key.
        assert!(invalidate_scoped_commit(IndexKind::Text, &prefix, &namespace, 11).await);
        assert!(!is_loaded_scoped(IndexKind::Text, &prefix, &namespace, 11).await);
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "v:11").await,
            Some(11)
        );
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "s:11:split-b")
                .await,
            Some(11)
        );
        assert_eq!(loads.load(Ordering::SeqCst), 4);
    }

    /// Keyed invalidation likewise waits for an in-flight loader, so the
    /// deferred fill hand-off cannot leave a resurrected keyed entry behind.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invalidate_scoped_keyed_waits_for_in_flight_load() {
        let prefix = unique_prefix("keyed_invalidate_inflight");
        let namespace = memory_namespace();
        let started = Arc::new(Notify::new());
        let loader = {
            let started = Arc::clone(&started);
            move || {
                let started = Arc::clone(&started);
                async move {
                    started.notify_one();
                    sleep(Duration::from_millis(150)).await;
                    Ok::<TestEntry, std::convert::Infallible>(test_entry(5, 0x55))
                }
            }
        };
        let load_namespace = Arc::clone(&namespace);
        let load_prefix = prefix.clone();
        let load_task = tokio::spawn(async move {
            get_or_load_keyed(
                IndexKind::Text,
                &load_prefix,
                load_namespace,
                "s:5:split",
                5,
                loader,
            )
            .await
        });
        started.notified().await;
        let inv_namespace = Arc::clone(&namespace);
        let inv_prefix = prefix.clone();
        let invalidate_task = tokio::spawn(async move {
            invalidate_scoped_keyed(
                IndexKind::Text,
                &inv_prefix,
                &inv_namespace,
                "s:5:split",
                5,
            )
            .await
        });
        sleep(Duration::from_millis(20)).await;
        assert!(
            !invalidate_task.is_finished(),
            "keyed invalidation must wait for the in-flight loader"
        );
        let loaded = join_with_timeout(load_task).await.unwrap();
        assert_eq!(loaded.commit_id(), 5);
        let removed = join_with_timeout(invalidate_task).await;
        assert!(removed, "the in-flight keyed commit entry must be removed");
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "s:5:split").await,
            None
        );
    }

    /// `invalidate(kind, prefix)` drops the legacy entry and all keyed entries
    /// of the shard under every store identity, leaving other shards untouched.
    #[tokio::test]
    async fn invalidate_clears_keyed_entries_of_shard() {
        let prefix = unique_prefix("keyed_invalidate_shard");
        let with_slash = format!("{prefix}/");
        let other_prefix = unique_prefix("keyed_invalidate_other");
        let namespace = memory_namespace();
        let other_namespace = memory_namespace();
        let loads = Arc::new(AtomicUsize::new(0));

        let _ = get_or_load_scoped(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            3,
            counting_loader(&loads, test_entry(3, 0x00)),
        )
        .await
        .unwrap();
        let _ = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "v:3",
            3,
            counting_loader(&loads, test_entry(3, 0x01)),
        )
        .await
        .unwrap();
        let _ = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "s:3:split-a",
            3,
            counting_loader(&loads, test_entry(3, 0x0A)),
        )
        .await
        .unwrap();
        let _ = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&other_namespace),
            "s:3:split-b",
            3,
            counting_loader(&loads, test_entry(3, 0x0B)),
        )
        .await
        .unwrap();
        let _ = get_or_load_keyed(
            IndexKind::Text,
            &other_prefix,
            Arc::clone(&namespace),
            "s:3:split-a",
            3,
            counting_loader(&loads, test_entry(3, 0xCC)),
        )
        .await
        .unwrap();
        assert_eq!(loads.load(Ordering::SeqCst), 5);

        invalidate(IndexKind::Text, &with_slash).await;

        assert!(!is_loaded_scoped(IndexKind::Text, &prefix, &namespace, 3).await);
        for (ns, subkey) in [
            (&namespace, "v:3"),
            (&namespace, "s:3:split-a"),
            (&other_namespace, "s:3:split-b"),
        ] {
            assert_eq!(
                cached_keyed_commit(IndexKind::Text, &prefix, ns, subkey).await,
                None,
                "invalidate must drop keyed entry {subkey}"
            );
        }
        assert_eq!(
            cached_keyed_commit(
                IndexKind::Text,
                &other_prefix,
                &namespace,
                "s:3:split-a"
            )
            .await,
            Some(3),
            "another shard's keyed entry must stay cached"
        );

        // A dropped keyed entry reloads on the next access.
        let reloaded = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "s:3:split-a",
            3,
            counting_loader(&loads, test_entry(3, 0xDD)),
        )
        .await
        .unwrap();
        assert_eq!(reloaded.payload, 0xDD);
        assert_eq!(loads.load(Ordering::SeqCst), 6);
    }

    /// Legacy scoped entries and keyed entries of one shard are independent:
    /// neither lookup nor invalidation of one key shape affects the other.
    #[tokio::test]
    async fn legacy_scoped_and_keyed_entries_are_independent() {
        let prefix = unique_prefix("keyed_scoped_mix");
        let namespace = memory_namespace();
        let loads = Arc::new(AtomicUsize::new(0));

        let legacy = get_or_load_scoped(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            7,
            counting_loader(&loads, test_entry(7, 0x70)),
        )
        .await
        .unwrap();
        let keyed = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "v:7",
            7,
            counting_loader(&loads, test_entry(7, 0x71)),
        )
        .await
        .unwrap();
        assert!(!Arc::ptr_eq(&legacy, &keyed));
        assert_eq!(legacy.payload, 0x70);
        assert_eq!(keyed.payload, 0x71);
        assert_eq!(loads.load(Ordering::SeqCst), 2);
        assert!(is_loaded_scoped(IndexKind::Text, &prefix, &namespace, 7).await);
        assert_eq!(
            get_loaded_scoped::<TestEntry>(IndexKind::Text, &prefix, &namespace, 7)
                .await
                .unwrap()
                .payload,
            0x70
        );
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "v:7").await,
            Some(7)
        );

        // Each API reuses its own entry.
        let legacy_again = get_or_load_scoped(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            7,
            counting_loader(&loads, test_entry(7, 0xE0)),
        )
        .await
        .unwrap();
        let keyed_again = get_or_load_keyed(
            IndexKind::Text,
            &prefix,
            Arc::clone(&namespace),
            "v:7",
            7,
            counting_loader(&loads, test_entry(7, 0xE1)),
        )
        .await
        .unwrap();
        assert!(Arc::ptr_eq(&legacy, &legacy_again));
        assert!(Arc::ptr_eq(&keyed, &keyed_again));
        assert_eq!(loads.load(Ordering::SeqCst), 2);

        // Each invalidation removes only its own key shape.
        assert!(
            invalidate_scoped_keyed(IndexKind::Text, &prefix, &namespace, "v:7", 7).await
        );
        assert_eq!(
            cached_keyed_commit(IndexKind::Text, &prefix, &namespace, "v:7").await,
            None
        );
        assert!(is_loaded_scoped(IndexKind::Text, &prefix, &namespace, 7).await);
        assert!(invalidate_scoped_commit(IndexKind::Text, &prefix, &namespace, 7).await);
        assert!(!is_loaded_scoped(IndexKind::Text, &prefix, &namespace, 7).await);
    }

    /// The key parser handles the legacy 2-segment, scoped 3-segment and keyed
    /// 4-segment layouts, and never mistakes a keyed subkey for a shard prefix.
    #[test]
    fn keyed_and_legacy_key_layouts_parse_to_their_shard_prefix() {
        let kind = IndexKind::Text;
        let prefix = "shard_prefix";
        let with_slash = format!("{prefix}/");
        let legacy = format!("{kind}\u{0}{prefix}");
        let legacy_slash = format!("{kind}\u{0}{with_slash}");
        let scoped = cache_key(kind, "store-identity", prefix);
        let scoped_slash = cache_key(kind, "store-identity", &with_slash);
        let keyed = keyed_cache_key(kind, "store-identity", prefix, "s:1:split");
        let keyed_slash = keyed_cache_key(kind, "store-identity", &with_slash, "v:1");

        assert_eq!(
            keyed,
            format!("{kind}\u{0}store-identity\u{0}{prefix}\u{0}s:1:split")
        );
        assert_eq!(
            cache_key(kind, "store-identity", &with_slash),
            format!("{kind}\u{0}store-identity\u{0}{prefix}")
        );
        for key in [legacy.as_str(), scoped.as_str(), keyed.as_str()] {
            assert_eq!(key_shard_prefix(key, kind), Some(prefix), "key: {key:?}");
            assert!(
                key_belongs_to_shard(key, kind, prefix),
                "key must match its shard: {key:?}"
            );
            assert!(
                key_belongs_to_shard(key, kind, &with_slash),
                "the trailing slash must be normalized: {key:?}"
            );
        }
        for key in [
            legacy_slash.as_str(),
            scoped_slash.as_str(),
            keyed_slash.as_str(),
        ] {
            assert!(key_belongs_to_shard(key, kind, prefix), "key: {key:?}");
            assert!(key_belongs_to_shard(key, kind, &with_slash), "key: {key:?}");
        }

        // A keyed key's subkey is not a shard prefix, and the 4-segment key
        // must not match the shard named by the identity segment either.
        assert!(
            !key_belongs_to_shard(&keyed, kind, "s:1:split"),
            "a keyed subkey must not be parsed as the shard prefix"
        );
        assert!(!key_belongs_to_shard(&keyed, kind, "store-identity"));
        assert!(!key_belongs_to_shard(
            &keyed,
            kind,
            &format!("{prefix}/child")
        ));
        assert!(!key_belongs_to_shard(&keyed, kind, &format!("{prefix}2")));
        assert!(!key_belongs_to_shard(&keyed, IndexKind::Vector, prefix));
        assert_eq!(key_shard_prefix(&keyed, IndexKind::Vector), None);
        for malformed in [
            String::new(),
            "text".to_string(),
            format!("{kind}\u{0}store\u{0}{prefix}\u{0}sub\u{0}extra"),
        ] {
            assert!(
                !key_belongs_to_shard(&malformed, kind, prefix),
                "malformed key matched: {malformed:?}"
            );
        }
    }

    /// Keyed keys carry their kind in the first segment, so the per-kind
    /// counters attribute them to the right kind.
    #[test]
    fn keyed_keys_count_towards_their_kind_metrics() {
        let text_key =
            keyed_cache_key(IndexKind::Text, "store", "metrics_keyed_text", "v:1");
        let vector_key = keyed_cache_key(
            IndexKind::Vector,
            "store",
            "metrics_keyed_vector",
            "s:1:split",
        );
        let entry = cached_test_entry();

        let rendered = rendered_metrics(|| {
            record_cache_hit(&text_key, "metrics_keyed_text", &entry);
            record_cache_miss(&vector_key);
        });

        for expected in [
            "lakesoul_index_cache_hits_total 1",
            "lakesoul_index_cache_hits_by_kind_total{kind=\"text\"} 1",
            "lakesoul_index_cache_misses_total 1",
            "lakesoul_index_cache_misses_by_kind_total{kind=\"vector\"} 1",
        ] {
            assert!(
                rendered.contains(expected),
                "missing `{expected}` in:\n{rendered}"
            );
        }
    }
}
