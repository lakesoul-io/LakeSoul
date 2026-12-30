// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Text index search: load a shard's splits and merge their BM25 top-k.

use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::io::ErrorKind;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, Once};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::{StreamExt, TryStreamExt};
use lakesoul_common::IndexKind;
use lakesoul_text::{
    CorpusStats, PreparedTextIndex, SplitBundle, TextError, TextHit, TextSplitEntry,
    is_plain_query, merge_hits,
};
use lakesoul_vector::index_disk;
use lakesoul_vector::rabitq::mutation::{
    MutationState, load_state as load_mutation_state,
};
use lakesoul_vector::rabitq::segment::IndexStore;
use moka::sync::Cache as MokaCache;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;
use tokio::sync::{OnceCell, Semaphore};

use crate::Result as IoResult;
use crate::config::{
    LakeSoulIOConfig, OPTION_KEY_TEXT_SEARCH_EXCLUDED_PKS,
    OPTION_KEY_TEXT_SEARCH_GLOBAL_STATS,
};
use crate::index::cache::{self, IndexCacheEntry};
use crate::index::commit::ResolvedIndex;
use crate::index::lease::IndexLeaseProvider;
use crate::index::mutation::text_mutation_key;
use crate::index::options::SearchRequest;
use crate::index::prefix::derive_index_prefixes;
use crate::index::{Candidate, IndexLease};
use crate::text::cache_plan::{
    SHARD_VIEW_BASE_ESTIMATE_BYTES, TextShardPlacement, TextShardPlacementBudget,
    plan_text_shard_placement,
};

/// Metadata, split descriptors and cache placement of one text shard commit.
///
/// The view is cached as its own keyed L1 entry and is loaded before any
/// split payload.  The mutation chain and the bounded corpus statistics
/// caches live here, not on each split, so the statistics reservation is
/// charged to the shard commit exactly once.
pub struct CachedTextShardView {
    pub commit_id: i64,
    /// Split descriptors of the resolved commit, in commit order.
    pub splits: Vec<TextSplitEntry>,
    /// Deterministic P/S/U placement of the splits, computed when the shard
    /// is opened and reused by every query of this commit.
    pub placement: TextShardPlacement,
    /// Inclusive corpus statistics keyed by the sorted query terms. Queries
    /// repeat common terms, and a shard's statistics are immutable for one
    /// commit, so repeated multi-split and `shard_stats` calls do not rescan
    /// term dictionaries.
    stats_cache: MokaCache<Vec<String>, Arc<CorpusStats>>,
    /// Live (mutation-visible) corpus statistics keyed by the sorted query
    /// terms.  A mutation-backed shard keeps its stale physical documents out
    /// of BM25 counts so index ranking matches live-corpus scoring.
    live_stats_cache: MokaCache<Vec<String>, Arc<CorpusStats>>,
    /// Live document count and exact token total.  Recovering exact token
    /// counts scans every posting once per shard snapshot; the live set is
    /// fixed for that snapshot, so the result is cached separately from the
    /// per-query-term document frequencies.
    live_base: MokaCache<(), (u64, u64)>,
    /// Live document frequency per query term, cached independently so
    /// queries sharing a term reuse its filtered postings scan.
    live_df_cache: MokaCache<String, u64>,
    /// Mutation chain of the commit, empty for mutation-free commits.  The
    /// cache entry is keyed by commit id, so the chain is immutable for this
    /// shard snapshot.
    mutation: Arc<MutationState>,
    /// Birth revision of each split, in the same order as `splits`.  A
    /// document is visible only when its split was born at or after the key's
    /// latest mutation revision.
    birth_versions: Vec<u64>,
    /// Estimated private heap of the view: split descriptors, the bounded
    /// statistics reservation and the mutation chain.
    heap_bytes: usize,
}

impl IndexCacheEntry for CachedTextShardView {
    fn commit_id(&self) -> i64 {
        self.commit_id
    }

    fn memory_bytes(&self) -> usize {
        self.heap_bytes
    }
}

/// One split's reusable reader snapshot, cached as its own keyed L1 entry.
///
/// A split entry is keyed by commit and split id.  Deferred 2Q L2 fills are
/// tracked on the split entry: the first L3 load keeps the bundle as a pending
/// fill and the second logical search access writes it to L2 and invalidates
/// only this split's L1 entry.
pub struct CachedTextSplit {
    pub commit_id: i64,
    pub split_id: String,
    pub prepared: Arc<PreparedTextIndex>,
    heap_bytes: usize,
    /// Whether the shared L1 cache may retain this entry.  A heap-backed L2
    /// candidate must never displace a split pinned in L1, so only entries
    /// reopened from a valid L2 file (or entries of the L2-full placement,
    /// where no split is pinned) are cacheable in L1.
    l1_cacheable: bool,
    /// Split bundle kept for a deferred 2Q L2 fill.
    pending_fill: Mutex<Option<PendingFill>>,
}

impl IndexCacheEntry for CachedTextSplit {
    fn commit_id(&self) -> i64 {
        self.commit_id
    }

    fn memory_bytes(&self) -> usize {
        self.heap_bytes
    }

    fn cacheable_in_l1(&self) -> bool {
        self.l1_cacheable
    }
}

/// Query snapshot of one text shard commit.
///
/// The snapshot borrows the cached [`CachedTextShardView`] and holds the
/// prepared reader of every split in commit order.  It is not itself a cache
/// entry: the view and each split are cached as separate keyed L1 entries.
pub struct CachedTextShard {
    view: Arc<CachedTextShardView>,
    /// Splits with reusable reader snapshots and fast-field columns. Corpus
    /// statistics are collected from these same snapshots, so no split is
    /// opened twice.
    pub prepared: Vec<Arc<PreparedTextIndex>>,
}

impl Deref for CachedTextShard {
    type Target = CachedTextShardView;

    fn deref(&self) -> &Self::Target {
        &self.view
    }
}

/// One lazy read lease shared by every loader of a single query.
///
/// An all-L1-hit query never calls [`LeaseOnce::acquire`] and therefore never
/// acquires a lease.  The first loader that has to touch L2 or the object
/// store acquires the lease once for the exact resolved commit; the other
/// loaders of the same query reuse it until the query finishes.
struct LeaseOnce {
    provider: Option<Arc<dyn IndexLeaseProvider>>,
    prefix: String,
    commit_id: i64,
    generation: u64,
    version: u64,
    cell: OnceCell<Option<Arc<IndexLease>>>,
}

impl LeaseOnce {
    fn new(
        provider: Option<Arc<dyn IndexLeaseProvider>>,
        prefix: String,
        commit_id: i64,
        generation: u64,
        version: u64,
    ) -> Self {
        Self {
            provider,
            prefix,
            commit_id,
            generation,
            version,
            cell: OnceCell::new(),
        }
    }

    async fn acquire(&self) -> Result<Option<Arc<IndexLease>>, TextError> {
        let Some(provider) = &self.provider else {
            return Ok(None);
        };
        let lease = self
            .cell
            .get_or_try_init(|| async {
                provider
                    .acquire(&self.prefix, self.commit_id, self.generation, self.version)
                    .await
                    .map_err(|error| {
                        TextError::Invalid(format!(
                            "failed to acquire text index read lease at '{}': {error}",
                            self.prefix
                        ))
                    })
            })
            .await?;
        Ok(lease.clone())
    }
}

/// One L2 fill deferred until the split is accessed a second time.
struct PendingFill {
    bundle: SplitBundle,
    cache_path: PathBuf,
    /// Exact cache-container key written into the L2 file header.
    key: String,
}

/// Bound the per-shard statistics cache; a long-lived shard is still
/// replaced on the next commit.
const STATS_CACHE_ENTRIES: usize = 64;
const LIVE_DF_CACHE_ENTRIES: usize = 256;
/// Queries with more terms than this are scored without retaining their
/// statistics: the cache key is a `Vec<String>` and an unbounded term list
/// would make the entry-count-bounded caches effectively byte-unbounded.
const MAX_CACHED_QUERY_TERMS: usize = 32;
/// Fixed cost of a prepared reader beyond its per-segment metadata; the
/// remaining T10 measurement (`~5 KB` for a warm single-split entry) supports
/// this order of magnitude.
const PREPARED_READER_BASE_BYTES: usize = 4096;
const PREPARED_SEGMENT_READER_BYTES: usize = 1024;

/// Concurrency caps for text CPU/IO work.  These are internal resource
/// limits (not cache capacity knobs) so cold text traffic cannot monopolise
/// the shared Tokio workers or object-store connection pool used by vector
/// queries.
const TEXT_BLOCKING_CONCURRENCY: usize = 8;
const TEXT_FETCH_CONCURRENCY: usize = 8;
const TEXT_FILL_CONCURRENCY: usize = 2;
/// Bound on concurrent split opens for one shard query.
const TEXT_SPLIT_OPEN_CONCURRENCY: usize = 8;
/// A single split cache file may occupy at most this fraction of the shared
/// L2 budget.  A text split is one immutable file, so unlike vector segments
/// (one quarter per segment) half the budget keeps one large hot split
/// cacheable while leaving room for another split, shard or vector entry.
/// Splits above the limit are never looked up, filled or adopted.
const MAX_SPLIT_CACHE_SHARE_DIVISOR: u64 = 2;
/// Bound on the process-local 2Q admission table (one counter per store
/// namespace, prefix, commit and split).  Dropping the table only forgets
/// admission history; cached data remains valid.
const FILL_ADMISSION_ENTRIES: usize = 4096;

static TEXT_BLOCKING: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(TEXT_BLOCKING_CONCURRENCY)));
static TEXT_FETCH: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(TEXT_FETCH_CONCURRENCY)));
static TEXT_FILL: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(TEXT_FILL_CONCURRENCY)));
static FILL_ADMISSION: LazyLock<Mutex<HashMap<String, u32>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static FILL_INFLIGHT: LazyLock<Mutex<HashSet<PathBuf>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));
/// Large (mapped) L2 cache files whose full CRC has already been verified in
/// this process.  Keyed by path + length + mtime so a rewritten file is
/// verified again; bounded so a long-lived process cannot grow the set
/// without limit.
static L2_VERIFIED_FILES: LazyLock<MokaCache<String, ()>> = LazyLock::new(|| {
    MokaCache::builder()
        .max_capacity(L2_VERIFIED_FILE_ENTRIES)
        .build()
});
const L2_VERIFIED_FILE_ENTRIES: u64 = 4096;

/// A cross-process L2 fill lock older than this is treated as abandoned (the
/// filler crashed) and may be taken over once.  A live fill only fsyncs one
/// local temp file and renames it, which is far faster than this bound.
const FILL_LOCK_STALE_AFTER: Duration = Duration::from_secs(10 * 60);

const TEXT_SPLIT_CACHE_HITS_TOTAL: &str = "lakesoul_text_split_cache_hits_total";
const TEXT_SPLIT_CACHE_MISSES_TOTAL: &str = "lakesoul_text_split_cache_misses_total";
const TEXT_CACHE_FILL_TOTAL: &str = "lakesoul_text_cache_fill_total";
const TEXT_CACHE_FILL_BYTES_TOTAL: &str = "lakesoul_text_cache_fill_bytes_total";

const FILL_OUTCOME_WRITTEN: &str = "written";
const FILL_OUTCOME_EXISTING: &str = "existing";
const FILL_OUTCOME_RETRY: &str = "retry";
const FILL_OUTCOME_BUSY: &str = "busy";
const FILL_OUTCOME_FATAL: &str = "fatal";
const FILL_OUTCOME_REJECTED: &str = "rejected";
const FILL_OUTCOME_DEDUP: &str = "dedup";

static DESCRIBE_TEXT_CACHE_METRICS: Once = Once::new();

/// Describe text split L2/fill metrics once per process.
fn describe_text_cache_metrics() {
    DESCRIBE_TEXT_CACHE_METRICS.call_once(|| {
        metrics::describe_counter!(
            TEXT_SPLIT_CACHE_HITS_TOTAL,
            "Text split disk-cache lookups served by a valid cache file"
        );
        metrics::describe_counter!(
            TEXT_SPLIT_CACHE_MISSES_TOTAL,
            "Text split disk-cache lookups that fell back to the object store"
        );
        metrics::describe_counter!(
            TEXT_CACHE_FILL_TOTAL,
            "Text split cache fill attempts grouped by outcome"
        );
        metrics::describe_counter!(
            TEXT_CACHE_FILL_BYTES_TOTAL,
            "Bytes written to text split cache files by successful fills"
        );
    });
}

/// Record one L2 lookup of a text split.  Only called when the disk cache is
/// enabled and a cache path exists, so a disabled cache emits no hit/miss.
fn record_split_cache_lookup(hit: bool) {
    describe_text_cache_metrics();
    if hit {
        metrics::counter!(TEXT_SPLIT_CACHE_HITS_TOTAL).increment(1);
    } else {
        metrics::counter!(TEXT_SPLIT_CACHE_MISSES_TOTAL).increment(1);
    }
}

/// Record the outcome of one fill attempt.
///
/// Always called from the async fill task, never from a `spawn_blocking`
/// worker: a thread-local Prometheus recorder (tests, per-thread scopes) is
/// not inherited by blocking-pool threads.
fn record_fill_outcome(outcome: &'static str) {
    describe_text_cache_metrics();
    metrics::counter!(TEXT_CACHE_FILL_TOTAL, "outcome" => outcome).increment(1);
}

/// Record bytes actually written into a text split cache file.
fn record_fill_bytes(bytes: u64) {
    describe_text_cache_metrics();
    metrics::counter!(TEXT_CACHE_FILL_BYTES_TOTAL).increment(bytes);
}

fn stats_cache() -> MokaCache<Vec<String>, Arc<CorpusStats>> {
    MokaCache::builder()
        .max_capacity(STATS_CACHE_ENTRIES as u64)
        .build()
}

fn live_df_cache() -> MokaCache<String, u64> {
    MokaCache::builder()
        .max_capacity(LIVE_DF_CACHE_ENTRIES as u64)
        .build()
}

fn live_base_cache() -> MokaCache<(), (u64, u64)> {
    MokaCache::builder().max_capacity(1).build()
}

/// Run one synchronous text operation on a bounded blocking pool.
///
/// The inner error is passed through untouched; semaphore / join failures
/// become [`TextError::Invalid`] because they indicate a cancelled or
/// panicked helper task.
async fn run_blocking<T, E, F>(
    f: F,
) -> std::result::Result<std::result::Result<T, E>, TextError>
where
    F: FnOnce() -> std::result::Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
{
    let permit = TEXT_BLOCKING
        .clone()
        .acquire_owned()
        .await
        .map_err(|error| {
            TextError::Invalid(format!("text blocking pool closed: {error}"))
        })?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        f()
    })
    .await
    .map_err(|error| TextError::Invalid(format!("text blocking task failed: {error}")))
}

impl CachedTextShard {
    /// Snapshot byte accounting: the shard view plus the reader metadata of
    /// every prepared split.  Full per-split L1 accounting (including a heap
    /// payload or pending fill bundle) lives on [`CachedTextSplit`].
    pub fn memory_bytes(&self) -> usize {
        self.view.memory_bytes().saturating_add(
            self.prepared.iter().fold(0usize, |total, prepared| {
                total.saturating_add(text_prepared_heap_bytes(prepared))
            }),
        )
    }

    fn compute_stats(&self, key: &[String]) -> lakesoul_text::Result<CorpusStats> {
        let mut stats = CorpusStats::default();
        for prepared in &self.prepared {
            stats.merge(prepared.collect_stats(key)?);
        }
        Ok(stats)
    }

    fn stats_for_terms(
        &self,
        terms: &[String],
    ) -> std::result::Result<Arc<CorpusStats>, Arc<TextError>> {
        let mut key = terms.to_vec();
        key.sort();
        key.dedup();
        if key.len() > MAX_CACHED_QUERY_TERMS {
            return self.compute_stats(&key).map(Arc::new).map_err(Arc::new);
        }
        let key_for_loader = key.clone();
        self.stats_cache.try_get_with(key, move || {
            self.compute_stats(&key_for_loader).map(Arc::new)
        })
    }

    /// Live corpus statistics for `terms`.
    ///
    /// Mutation-free commits have no stale documents, so their inclusive
    /// statistics already describe the live corpus.  A CDC commit excludes
    /// documents the mutation chain hides before counting documents, tokens,
    /// and term frequencies.
    fn live_stats_for_terms(
        &self,
        terms: &[String],
    ) -> std::result::Result<Arc<CorpusStats>, Arc<TextError>> {
        if self.mutation.is_empty() {
            return self.stats_for_terms(terms);
        }
        let mut key = terms.to_vec();
        key.sort();
        key.dedup();
        if key.len() > MAX_CACHED_QUERY_TERMS {
            return self.compute_live_stats(&key);
        }
        let key_for_loader = key.clone();
        self.live_stats_cache
            .try_get_with(key, move || self.compute_live_stats(&key_for_loader))
            .map_err(|error| error.as_ref().clone())
    }

    fn compute_live_stats(
        &self,
        key: &[String],
    ) -> std::result::Result<Arc<CorpusStats>, Arc<TextError>> {
        let live_base = self.live_base.try_get_with(
            (),
            || -> lakesoul_text::Result<(u64, u64)> {
                let mut base = (0u64, 0u64);
                for (split_index, prepared) in self.prepared.iter().enumerate() {
                    let birth_version =
                        self.birth_versions.get(split_index).copied().unwrap_or(0);
                    let mutation = Arc::clone(&self.mutation);
                    let (docs, tokens) = prepared.live_token_base(&|pk| {
                        mutation.is_valid(&text_mutation_key(pk), birth_version)
                    })?;
                    base.0 += docs;
                    base.1 += tokens;
                }
                Ok(base)
            },
        )?;
        let mut doc_freq = HashMap::new();
        for term in key {
            let frequency = self.live_df_cache.try_get_with(
                term.clone(),
                || -> lakesoul_text::Result<u64> {
                    let mut frequency = 0u64;
                    for (split_index, prepared) in self.prepared.iter().enumerate() {
                        let birth_version =
                            self.birth_versions.get(split_index).copied().unwrap_or(0);
                        let mutation = Arc::clone(&self.mutation);
                        let split_df = prepared.live_doc_freqs(
                            std::slice::from_ref(term),
                            &|pk| {
                                mutation.is_valid(&text_mutation_key(pk), birth_version)
                            },
                        )?;
                        frequency += split_df.get(term).copied().unwrap_or(0);
                    }
                    Ok(frequency)
                },
            )?;
            doc_freq.insert(term.clone(), frequency);
        }
        Ok(Arc::new(CorpusStats {
            num_docs: live_base.0,
            total_tokens: live_base.1,
            doc_freq,
        }))
    }

    /// Live corpus statistics with additional `excluded` primary keys removed.
    ///
    /// The prefix+tail hybrid adds tail rows separately, so a tail key that
    /// still has a live document in the prefix must not contribute to both
    /// sides of the global statistics.  Excluded sets are query-specific and
    /// intentionally not cached.
    fn live_stats_for_terms_excluding(
        &self,
        terms: &[String],
        excluded: &HashSet<u64>,
    ) -> std::result::Result<Arc<CorpusStats>, Arc<TextError>> {
        if excluded.is_empty() {
            return self.live_stats_for_terms(terms);
        }
        let mut key = terms.to_vec();
        key.sort();
        key.dedup();
        let mut base = (0u64, 0u64);
        for (split_index, prepared) in self.prepared.iter().enumerate() {
            let birth_version =
                self.birth_versions.get(split_index).copied().unwrap_or(0);
            let mutation = Arc::clone(&self.mutation);
            let has_mutation = !mutation.is_empty();
            let filter = move |pk: u64| {
                !excluded.contains(&pk)
                    && (!has_mutation
                        || mutation.is_valid(&text_mutation_key(pk), birth_version))
            };
            let (docs, tokens) = prepared.live_token_base(&filter).map_err(Arc::new)?;
            base.0 += docs;
            base.1 += tokens;
        }
        let mut doc_freq = HashMap::new();
        for term in &key {
            let mut frequency = 0u64;
            for (split_index, prepared) in self.prepared.iter().enumerate() {
                let birth_version =
                    self.birth_versions.get(split_index).copied().unwrap_or(0);
                let mutation = Arc::clone(&self.mutation);
                let has_mutation = !mutation.is_empty();
                let filter = move |pk: u64| {
                    !excluded.contains(&pk)
                        && (!has_mutation
                            || mutation.is_valid(&text_mutation_key(pk), birth_version))
                };
                let split_df = prepared
                    .live_doc_freqs(std::slice::from_ref(term), &filter)
                    .map_err(Arc::new)?;
                frequency += split_df.get(term).copied().unwrap_or(0);
            }
            doc_freq.insert(term.clone(), frequency);
        }
        Ok(Arc::new(CorpusStats {
            num_docs: base.0,
            total_tokens: base.1,
            doc_freq,
        }))
    }
}

/// Search one resolved text index shard (all splits of its current commit).
pub async fn search_resolved_shard(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    query: &str,
    top_k: usize,
) -> IoResult<Vec<Candidate>> {
    search_resolved_shard_with(store, resolved, query, top_k, None).await
}

/// Like [`search_resolved_shard`], with an optional query-time analyzer
/// override for the query text.
pub async fn search_resolved_shard_with(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    query: &str,
    top_k: usize,
    analyzer: Option<&str>,
) -> IoResult<Vec<Candidate>> {
    search_resolved_shard_inner(store, resolved, query, top_k, analyzer, None, None, None)
        .await
}

/// Like [`search_resolved_shard_with`], excluding `excluded` primary keys
/// before each split truncates its top-k.  The ES gateway uses this for tail
/// keys that supersede or delete a prefix document.
pub async fn search_resolved_shard_with_excluded(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    query: &str,
    top_k: usize,
    analyzer: Option<&str>,
    excluded: Option<&HashSet<u64>>,
) -> IoResult<Vec<Candidate>> {
    search_resolved_shard_filtered(
        store, resolved, query, top_k, analyzer, None, excluded, None,
    )
    .await
}

/// Like [`search_resolved_shard_with_excluded`], with an optional lazy lease
/// provider for cache misses.
pub async fn search_resolved_shard_with_excluded_leased(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    query: &str,
    top_k: usize,
    analyzer: Option<&str>,
    excluded: Option<&HashSet<u64>>,
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
) -> IoResult<Vec<Candidate>> {
    search_resolved_shard_filtered(
        store,
        resolved,
        query,
        top_k,
        analyzer,
        None,
        excluded,
        lease_provider,
    )
    .await
}

/// Search with optional pre-computed BM25 statistics, an optional pre-collector
/// primary-key exclusion filter, and an optional lazy lease provider.
///
/// The ES gateway computes one shard's live statistics and passes them here so
/// the same postings are not scanned a second time inside the search.
#[allow(clippy::too_many_arguments)]
pub async fn search_resolved_shard_filtered(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    query: &str,
    top_k: usize,
    analyzer: Option<&str>,
    supplied_stats: Option<&CorpusStats>,
    excluded: Option<&HashSet<u64>>,
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
) -> IoResult<Vec<Candidate>> {
    let excluded = excluded.cloned().map(Arc::new);
    search_resolved_shard_inner(
        store,
        resolved,
        query,
        top_k,
        analyzer,
        supplied_stats,
        excluded.as_ref(),
        lease_provider,
    )
    .await
}

/// Search with caller-supplied cross-shard BM25 statistics.  The shard cache
/// namespace is derived from the store handle, so two handles of the same store
/// share the same entry.
#[cfg(test)]
pub(crate) async fn search_resolved_shard_with_stats(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    query: &str,
    top_k: usize,
    analyzer: Option<&str>,
    stats: &CorpusStats,
) -> IoResult<Vec<Candidate>> {
    search_resolved_shard_inner(
        store,
        resolved,
        query,
        top_k,
        analyzer,
        Some(stats),
        None,
        None,
    )
    .await
}

/// Search with optional cross-shard statistics and an optional pre-collector
/// primary-key exclusion filter.
#[allow(clippy::too_many_arguments)]
async fn search_resolved_shard_inner(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    query: &str,
    top_k: usize,
    analyzer: Option<&str>,
    supplied_stats: Option<&CorpusStats>,
    excluded: Option<&Arc<HashSet<u64>>>,
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
) -> IoResult<Vec<Candidate>> {
    if !resolved.is_kind(IndexKind::Text) {
        return Err(rootcause::report!(
            "resolved index '{}' is not a text index",
            resolved.index_prefix
        ));
    }
    let entry = open_cached_shard_search(store, resolved, lease_provider).await?;
    search_opened_shard(
        resolved,
        entry,
        query,
        top_k,
        analyzer,
        supplied_stats,
        excluded,
    )
    .await
}

/// Search one split of an opened shard snapshot on the bounded text worker
/// pool, applying the mutation chain and excluded primary keys inside the
/// collector when needed.
#[allow(clippy::too_many_arguments)]
async fn search_one_split(
    entry: Arc<CachedTextShard>,
    split_index: usize,
    query: String,
    top_k: usize,
    analyzer: Option<String>,
    stats: Option<Arc<CorpusStats>>,
    excluded: Option<Arc<HashSet<u64>>>,
) -> std::result::Result<Vec<TextHit>, TextError> {
    run_blocking(move || {
        let prepared = entry.prepared.get(split_index).ok_or_else(|| {
            TextError::Invalid(format!(
                "text index split {split_index} is missing from the opened shard"
            ))
        })?;
        let birth_version = entry.birth_versions.get(split_index).copied().unwrap_or(0);
        let mutation = Arc::clone(&entry.mutation);
        let has_mutation = !mutation.is_empty();
        if has_mutation || excluded.is_some() {
            let filter = move |pk: u64| {
                if let Some(excluded) = &excluded
                    && excluded.contains(&pk)
                {
                    return false;
                }
                !has_mutation || mutation.is_valid(&text_mutation_key(pk), birth_version)
            };
            match &stats {
                Some(stats) => prepared.search_with_stats_filtered(
                    &query,
                    top_k,
                    analyzer.as_deref(),
                    stats.as_ref(),
                    filter,
                ),
                None => prepared.search_with_filter(
                    &query,
                    top_k,
                    analyzer.as_deref(),
                    filter,
                ),
            }
        } else {
            match &stats {
                Some(stats) => prepared.search_with_stats(
                    &query,
                    top_k,
                    analyzer.as_deref(),
                    stats.as_ref(),
                ),
                None => prepared.search_with(&query, top_k, analyzer.as_deref()),
            }
        }
    })
    .await
    .and_then(|result| result)
}

/// Search one already opened text shard snapshot and merge its splits' top-k.
///
/// The snapshot may come from the shared cache or from an explicit placement;
/// every prepared split is scored (concurrently when there is more than one)
/// and the per-split top-k lists are merged by descending score and primary key.
#[allow(clippy::too_many_arguments)]
async fn search_opened_shard(
    resolved: &ResolvedIndex,
    entry: Arc<CachedTextShard>,
    query: &str,
    top_k: usize,
    analyzer: Option<&str>,
    supplied_stats: Option<&CorpusStats>,
    excluded: Option<&Arc<HashSet<u64>>>,
) -> IoResult<Vec<Candidate>> {
    // Multi-split plain queries need one BM25 statistics set for every split;
    // otherwise scores depend on which split a document happened to land in.
    // A mutation-backed shard must use its live statistics even when no
    // caller supplied them: inclusive statistics count base documents the
    // mutation chain hides, so the default native/gateway path would score
    // CDC commits differently from the SQL executor's live-statistics path.
    // When the caller excludes tail-superseded primary keys, the statistics
    // must omit those prefix rows before candidate truncation too; otherwise
    // the gateway's shard-local scoring diverges from its exclusion-aware
    // rescore (the SQL executor already supplies exclusion-aware statistics).
    // A single mutation-free split already is its own corpus, so keep that
    // path untouched unless the caller supplied cross-shard statistics or
    // excluded primary keys.
    let global_stats = if !is_plain_query(query) {
        None
    } else if let Some(stats) = supplied_stats {
        Some(Arc::new(stats.clone()))
    } else if !entry.prepared.is_empty()
        && (entry.prepared.len() > 1 || !entry.mutation.is_empty() || excluded.is_some())
    {
        let terms_entry = Arc::clone(&entry);
        let query_owned = query.to_string();
        let analyzer_owned = analyzer.map(str::to_string);
        let terms = run_blocking(move || {
            terms_entry.prepared[0].query_terms(&query_owned, analyzer_owned.as_deref())
        })
        .await
        .map_err(|error| text_search_error(resolved, error))?
        .map_err(|error| text_search_error(resolved, error))?;
        if terms.is_empty() {
            None
        } else {
            let stats_entry = Arc::clone(&entry);
            let terms_lookup = terms.clone();
            let stats = if let Some(excluded) = excluded {
                let excluded = Arc::clone(excluded);
                run_blocking(move || {
                    stats_entry
                        .live_stats_for_terms_excluding(&terms_lookup, excluded.as_ref())
                })
                .await
                .map_err(|error| text_search_error(resolved, error))?
                .map_err(|error| text_search_error(resolved, error.as_ref()))?
            } else if entry.mutation.is_empty() {
                run_blocking(move || stats_entry.stats_for_terms(&terms_lookup))
                    .await
                    .map_err(|error| text_search_error(resolved, error))?
                    .map_err(|error| text_search_error(resolved, error.as_ref()))?
            } else {
                run_blocking(move || stats_entry.live_stats_for_terms(&terms_lookup))
                    .await
                    .map_err(|error| text_search_error(resolved, error))?
                    .map_err(|error| text_search_error(resolved, error.as_ref()))?
            };
            Some(stats)
        }
    } else {
        None
    };

    let query_owned = query.to_string();
    let analyzer_owned = analyzer.map(str::to_string);
    let excluded_owned = excluded.cloned();
    let stats_owned = global_stats.clone();
    let split_count = entry.prepared.len();
    let hits: Vec<TextHit> = if split_count == 0 {
        Vec::new()
    } else if split_count == 1 {
        search_one_split(
            Arc::clone(&entry),
            0,
            query_owned,
            top_k,
            analyzer_owned,
            stats_owned,
            excluded_owned,
        )
        .await
        .map_err(|error| text_search_error(resolved, error))?
    } else {
        // Exhaustive text queries touch every split.  Splits are independent
        // prepared readers, so search them concurrently: per-split top-k and
        // the shared `TEXT_BLOCKING` cap keep total text CPU bounded while the
        // wall time of a query does not grow linearly with the split count.
        let concurrency = split_count.min(TEXT_BLOCKING_CONCURRENCY);
        futures::stream::iter(0..split_count)
            .map(|split_index| {
                let entry = Arc::clone(&entry);
                let query_owned = query_owned.clone();
                let analyzer_owned = analyzer_owned.clone();
                let stats_owned = stats_owned.clone();
                let excluded_owned = excluded_owned.clone();
                search_one_split(
                    entry,
                    split_index,
                    query_owned,
                    top_k,
                    analyzer_owned,
                    stats_owned,
                    excluded_owned,
                )
            })
            .buffer_unordered(concurrency)
            .try_collect::<Vec<Vec<TextHit>>>()
            .await
            .map_err(|error| text_search_error(resolved, error))?
            .into_iter()
            .flatten()
            .collect()
    };
    let merged = merge_hits(hits, top_k);
    tracing::info!(
        prefix = %resolved.index_prefix,
        splits = entry.prepared.len(),
        results = merged.len(),
        "text index search"
    );
    Ok(merged
        .into_iter()
        .map(|hit| Candidate::scored(hit.id, hit.score))
        .collect())
}

fn text_search_error(
    resolved: &ResolvedIndex,
    error: impl std::fmt::Display,
) -> rootcause::Report {
    rootcause::report!(
        "text search failed at '{}': {}",
        resolved.index_prefix,
        error
    )
}

/// Global BM25 statistics of one text index shard (all of its splits).
///
/// The statistics are merged across shards by the caller and used to score
/// candidates against one corpus-wide ranking (consistent cross-shard
/// relevance, like Elasticsearch's `dfs_query_then_fetch`).
pub async fn shard_stats(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    terms: &[String],
) -> IoResult<lakesoul_text::CorpusStats> {
    shard_stats_leased(store, resolved, terms, None).await
}

/// Like [`shard_stats`], with an optional lazy lease provider for cache misses.
pub async fn shard_stats_leased(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    terms: &[String],
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
) -> IoResult<lakesoul_text::CorpusStats> {
    let entry = open_cached_shard_leased(store, resolved, lease_provider).await?;
    let shard = Arc::clone(&entry);
    let terms = terms.to_vec();
    let stats = run_blocking(move || shard.stats_for_terms(&terms))
        .await
        .map_err(|error| text_search_error(resolved, error))?
        .map_err(|error| text_search_error(resolved, error.as_ref()))?;
    Ok((*stats).clone())
}

/// Like [`shard_stats`], but returns live (mutation-visible) statistics for
/// a mutation-backed commit.  The ES gateway uses this for its corpus-wide
/// rescoring so a CDC delta commit does not score against base documents the
/// mutation chain already hides.  Mutation-free commits return their
/// inclusive statistics, which already equal the live corpus.
pub async fn shard_live_stats(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    terms: &[String],
) -> IoResult<lakesoul_text::CorpusStats> {
    shard_live_stats_leased(store, resolved, terms, None).await
}

/// Like [`shard_live_stats`], with an optional lazy lease provider.
pub async fn shard_live_stats_leased(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    terms: &[String],
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
) -> IoResult<lakesoul_text::CorpusStats> {
    let entry = open_cached_shard_leased(store, resolved, lease_provider).await?;
    let shard = Arc::clone(&entry);
    let terms = terms.to_vec();
    let stats = run_blocking(move || shard.live_stats_for_terms(&terms))
        .await
        .map_err(|error| text_search_error(resolved, error))?
        .map_err(|error| text_search_error(resolved, error.as_ref()))?;
    Ok((*stats).clone())
}

/// Like [`shard_live_stats`], additionally removing the given primary keys
/// from the live corpus.  Used when a tail row replaces a prefix document.
pub async fn shard_live_stats_excluding(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    terms: &[String],
    excluded: &HashSet<u64>,
) -> IoResult<lakesoul_text::CorpusStats> {
    shard_live_stats_excluding_leased(store, resolved, terms, excluded, None).await
}

/// Like [`shard_live_stats_excluding`], with an optional lazy lease provider.
pub async fn shard_live_stats_excluding_leased(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    terms: &[String],
    excluded: &HashSet<u64>,
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
) -> IoResult<lakesoul_text::CorpusStats> {
    let entry = open_cached_shard_leased(store, resolved, lease_provider).await?;
    let shard = Arc::clone(&entry);
    let terms = terms.to_vec();
    let excluded = excluded.clone();
    let stats =
        run_blocking(move || shard.live_stats_for_terms_excluding(&terms, &excluded))
            .await
            .map_err(|error| text_search_error(resolved, error))?
            .map_err(|error| text_search_error(resolved, error.as_ref()))?;
    Ok((*stats).clone())
}

/// Whether the resolved shard commit carries a mutation chain.
///
/// The SQL executor uses this to decide whether a single-bucket ordered query
/// needs live statistics; a mutation-free shard keeps its existing local-stats
/// path without an extra statistics pass.
pub async fn shard_has_mutation(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
) -> IoResult<bool> {
    shard_has_mutation_leased(store, resolved, None).await
}

/// Like [`shard_has_mutation`], with an optional lazy lease provider.
pub async fn shard_has_mutation_leased(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
) -> IoResult<bool> {
    if !resolved.is_kind(IndexKind::Text) {
        return Err(rootcause::report!(
            "resolved index '{}' is not a text index",
            resolved.index_prefix
        ));
    }
    let entry = open_cached_shard_leased(store, resolved, lease_provider).await?;
    Ok(!entry.mutation.is_empty())
}

/// Whether any of `ids` occurs in a text index shard (all of its splits).
///
/// The SQL prefix+tail hybrid calls this before merging indexed prefix
/// candidates with an unindexed tail.  Any overlap means the tail may have
/// updated or deleted a document the shard still contains; the hybrid then
/// falls back to the exact scan so stale prefix rows or stale statistics can
/// never decide the global top-k.
pub async fn shard_contains_any_ids(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    ids: &[u64],
) -> IoResult<bool> {
    shard_contains_any_ids_leased(store, resolved, ids, None).await
}

/// Like [`shard_contains_any_ids`], with an optional lazy lease provider.
pub async fn shard_contains_any_ids_leased(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    ids: &[u64],
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
) -> IoResult<bool> {
    if !resolved.is_kind(IndexKind::Text) {
        return Err(rootcause::report!(
            "resolved index '{}' is not a text index",
            resolved.index_prefix
        ));
    }
    if ids.is_empty() {
        return Ok(false);
    }
    let entry = open_cached_shard_leased(store, resolved, lease_provider).await?;
    let shard = Arc::clone(&entry);
    let ids = ids.to_vec();
    let found = run_blocking(move || {
        for prepared in &shard.prepared {
            if prepared.contains_any_ids(&ids)? {
                return Ok::<bool, TextError>(true);
            }
        }
        Ok(false)
    })
    .await
    .map_err(|error| text_search_error(resolved, error))?
    .map_err(|error| text_search_error(resolved, error))?;
    Ok(found)
}

/// Namespace of the text split bundles in the shared index disk cache.
const TEXT_SPLIT_NAMESPACE: &str = "text";

/// Warn once when an operator still configures the removed per-text cache dir.
fn warn_legacy_split_cache_env() {
    static WARNED: std::sync::Once = std::sync::Once::new();
    WARNED.call_once(|| {
        if let Ok(value) = std::env::var("LAKESOUL_TEXT_SPLIT_CACHE_DIR")
            && !value.trim().is_empty()
        {
            tracing::warn!(
                value = %value,
                "LAKESOUL_TEXT_SPLIT_CACHE_DIR is no longer used; text splits share \
                 LAKESOUL_CACHE_PATH/index-cache with segment and PK caches"
            );
        }
    });
}

fn text_prepared_heap_bytes(prepared: &PreparedTextIndex) -> usize {
    // The split bytes of a cache-file-backed split are mmap/page cache and are
    // deliberately not charged to the process heap budget.  Charge only the
    // per-split reader metadata; memory-backed loads add their payload length.
    std::mem::size_of::<PreparedTextIndex>()
        .saturating_add(
            prepared
                .num_segments()
                .saturating_mul(PREPARED_SEGMENT_READER_BYTES),
        )
        .saturating_add(PREPARED_READER_BASE_BYTES)
}

fn heap_payload_as_usize(bytes: u64) -> usize {
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

fn text_split_cache_key(
    disk_identity: &str,
    prefix: &str,
    entry: &TextSplitEntry,
) -> String {
    format!(
        "{}\0{}/{}",
        disk_identity,
        prefix.trim_end_matches('/'),
        entry.filename
    )
}

/// Stable identity of one cache file instance: path, length and mtime.
///
/// A rewritten cache file (different length or mtime) gets a new fingerprint
/// and is CRC-verified again; an unchanged file verified earlier in this
/// process can be trusted on subsequent L2 loads without rescanning it.
fn l2_cache_fingerprint(path: &Path) -> Option<String> {
    let metadata = std::fs::metadata(path).ok()?;
    let modified = metadata
        .modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_nanos();
    Some(format!(
        "{}\0{}\0{}",
        path.display(),
        metadata.len(),
        modified
    ))
}

/// Open one split through the shared index disk cache.
///
/// The cache file is a small keyed container (`magic + version + key +
/// payload_len + key + LSTX payload`).  A hit is validated against the exact
/// cache key and catalog payload size before the bundle is opened; a key
/// mismatch is treated as a miss without deleting the other key's file, while
/// a structurally corrupt file at our key is invalidated.  The L3 fallback
/// downloads once, validates size and per-file CRCs, and defers the L2 write
/// to the 2Q admission path.
async fn open_split_cached(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    disk_identity: &str,
    split: &TextSplitEntry,
) -> lakesoul_text::Result<(PreparedTextIndex, usize, Option<PendingFill>)> {
    warn_legacy_split_cache_env();
    let cache = index_disk::global();
    let key = text_split_cache_key(disk_identity, prefix, split);
    let profile = cache::profile_cache();
    // A split that cannot occupy half the shared L2 budget is never looked up
    // (and never filled).  Skipping the L2 path here keeps an undersized cache
    // from adding lookup/accounting overhead to a split it cannot retain; an
    // older file over the current limit is ignored instead of being served.
    let l2_path = if split_cache_eligible(cache, &key, split.file_size) {
        cache.path_for(TEXT_SPLIT_NAMESPACE, &key, "split")
    } else {
        None
    };
    if let Some(path) = l2_path {
        describe_text_cache_metrics();
        let path_for_open = path.clone();
        let key_for_open = key.clone();
        let expected_payload = split.file_size;
        let expected_num_docs = split.num_docs;
        let opened = run_blocking(move || {
            let bundle = SplitBundle::from_cache_file(
                &path_for_open,
                &key_for_open,
                expected_payload,
            )?;
            if bundle.num_docs() != expected_num_docs {
                return Err(TextError::Invalid(format!(
                    "text index cache split '{}' has {} docs, catalog expects {}",
                    path_for_open.display(),
                    bundle.num_docs(),
                    expected_num_docs
                )));
            }
            let payload_heap = bundle.heap_payload_bytes();
            // A mapped payload skips the eager scan inside `from_cache_file`.
            // Verify it once per process (keyed by path/length/mtime) before
            // Tantivy opens it; later loads of the unchanged file reuse that
            // verification without rescanning the whole payload, and any
            // corruption found here is handled by the caller's invalidate + L3
            // fallback path.
            if payload_heap == 0 {
                let fingerprint = l2_cache_fingerprint(&path_for_open);
                if fingerprint.as_ref().is_some_and(|fingerprint| {
                    L2_VERIFIED_FILES.contains_key(fingerprint)
                }) {
                    bundle.mark_checksums_verified();
                } else {
                    bundle.verify_checksums()?;
                    if let Some(fingerprint) = fingerprint {
                        L2_VERIFIED_FILES.insert(fingerprint, ());
                    }
                }
            }
            let index = bundle.open_index()?;
            Ok::<(PreparedTextIndex, u64), TextError>((
                PreparedTextIndex::open(&index)?,
                payload_heap,
            ))
        })
        .await?;
        match opened {
            Ok((prepared, payload_heap)) => {
                record_split_cache_lookup(true);
                // Adopt only after the file has been validated and opened, so
                // a corrupt or foreign file cannot evict live cache entries.
                let _ = cache.adopt(&path);
                // Small cache payloads (and large ones that had to fall back
                // to a heap read) stay owned by the prepared reader's bundle,
                // so their payload bytes are private heap and must be charged.
                let heap = text_prepared_heap_bytes(&prepared)
                    .saturating_add(heap_payload_as_usize(payload_heap));
                if profile {
                    eprintln!("[cache] l2 hit key={} capacity={}", key, cache.capacity());
                }
                return Ok((prepared, heap, None));
            }
            Err(TextError::CacheKeyMismatch) => {
                record_split_cache_lookup(false);
                // Path hash collision or a leftover file from another key:
                // leave it in place (it is not ours) and fall back to L3.
                tracing::debug!(
                    split = %split.filename,
                    "text split cache key mismatch; falling back to object store"
                );
            }
            Err(TextError::Io(ref error)) if error.kind() == ErrorKind::NotFound => {
                record_split_cache_lookup(false);
            }
            Err(error) => {
                record_split_cache_lookup(false);
                let corrupt = matches!(
                    error,
                    TextError::Invalid(_) | TextError::Json(_) | TextError::Tantivy(_)
                );
                if corrupt {
                    tracing::warn!(
                        split = %split.filename,
                        error = %error,
                        "invalid cached text split; refetching"
                    );
                    cache.invalidate(&path);
                } else {
                    tracing::debug!(
                        split = %split.filename,
                        error = %error,
                        "cannot open cached text split; refetching"
                    );
                }
            }
        }
        if profile {
            eprintln!("[cache] l2 miss key={} capacity={}", key, cache.capacity());
        }
    }

    let (bundle, prepared, heap) = fetch_split_from_l3(store, prefix, split).await?;

    // Do not write L2 on the first access: keep the bundle in the split entry
    // and let a later search access trigger the asynchronous fill.
    let pending = if split_cache_eligible(cache, &key, split.file_size)
        && let Some(cache_path) = cache.path_for(TEXT_SPLIT_NAMESPACE, &key, "split")
    {
        Some(PendingFill {
            bundle,
            cache_path,
            key,
        })
    } else {
        None
    };
    Ok((prepared, heap, pending))
}

/// Download one split bundle from object storage, validate its size and
/// per-file checksums, and open its reusable reader.
///
/// Heap accounting covers both the prepared reader metadata and the bundle
/// payload, which the prepared reader keeps alive for its lifetime.
async fn fetch_split_from_l3(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    split: &TextSplitEntry,
) -> lakesoul_text::Result<(SplitBundle, PreparedTextIndex, usize)> {
    let object_path = ObjectPath::from(format!(
        "{}/{}",
        prefix.trim_end_matches('/'),
        split.filename
    ));
    let fetch_permit = TEXT_FETCH.clone().acquire_owned().await.map_err(|error| {
        TextError::Invalid(format!("text fetch semaphore closed: {error}"))
    })?;
    let bytes = store.get(&object_path).await?.bytes().await?;
    drop(fetch_permit);
    if bytes.len() as u64 != split.file_size {
        return Err(TextError::Invalid(format!(
            "text index split '{}' size mismatch: expected {}, got {}",
            split.filename,
            split.file_size,
            bytes.len()
        )));
    }
    let expected_num_docs = split.num_docs;
    let (bundle, prepared) = run_blocking(move || {
        // Move the object-store buffer into the blocking worker and copy it
        // there, so the async worker only awaits the download.
        let bytes = bytes.to_vec();
        let bundle = SplitBundle::from_bytes(bytes)?;
        if bundle.num_docs() != expected_num_docs {
            return Err(TextError::Invalid(format!(
                "text index split has {} docs, catalog expects {}",
                bundle.num_docs(),
                expected_num_docs
            )));
        }
        bundle.verify_checksums()?;
        let index = bundle.open_index()?;
        let prepared = PreparedTextIndex::open(&index)?;
        Ok::<(SplitBundle, PreparedTextIndex), TextError>((bundle, prepared))
    })
    .await??;
    let heap = text_prepared_heap_bytes(&prepared)
        .saturating_add(heap_payload_as_usize(bundle.heap_payload_bytes()));
    Ok((bundle, prepared, heap))
}

/// Keyed L1 subkey of the shard view entry.
fn view_l1_subkey(commit_id: i64) -> String {
    format!("v:{commit_id}")
}

/// Keyed L1 subkey of one split entry (`split_id` is a catalog id without NUL
/// bytes).
fn split_l1_subkey(commit_id: i64, split_id: &str) -> String {
    format!("s:{commit_id}:{split_id}")
}

/// Keyed get-or-load of one text cache entry (view or split).
async fn get_or_load_text_keyed<T, F, Fut>(
    prefix: &str,
    namespace: &Arc<cache::StoreCacheNamespace>,
    subkey: &str,
    commit_id: i64,
    loader: F,
) -> std::result::Result<Arc<T>, Arc<TextError>>
where
    T: IndexCacheEntry,
    F: Fn() -> Fut + Clone,
    Fut: std::future::Future<Output = std::result::Result<T, TextError>>,
{
    cache::get_or_load_keyed(
        IndexKind::Text,
        prefix,
        Arc::clone(namespace),
        subkey,
        commit_id,
        loader,
    )
    .await
}

/// Remove exactly one split's keyed L1 entry (never the shard view or another
/// split).  Used after a successful L2 fill so the next query reopens this
/// split from the L2 cache file.
async fn invalidate_split_l1_entry(
    prefix: &str,
    namespace: &Arc<cache::StoreCacheNamespace>,
    commit_id: i64,
    split_id: &str,
) -> bool {
    let subkey = split_l1_subkey(commit_id, split_id);
    cache::invalidate_scoped_keyed(
        IndexKind::Text,
        prefix,
        namespace.as_ref(),
        &subkey,
        commit_id,
    )
    .await
}

/// Whether an L2 cache file path for `split` already exists.
///
/// Only existence is checked; the file is validated when it is opened.  A
/// missing or corrupt file makes the split fall back to L3, and that fallback
/// is never allowed to enter L1 while other splits are pinned.
fn l2_split_file_present(
    disk_identity: &str,
    prefix: &str,
    split: &TextSplitEntry,
) -> bool {
    let cache = index_disk::global();
    let key = text_split_cache_key(disk_identity, prefix, split);
    cache
        .path_for(TEXT_SPLIT_NAMESPACE, &key, "split")
        .is_some_and(|path| std::fs::metadata(path).is_ok())
}

/// Estimated private heap of a shard view entry.
fn view_heap_bytes(splits: usize, mutation: &MutationState) -> usize {
    let estimated = SHARD_VIEW_BASE_ESTIMATE_BYTES
        .saturating_add((splits as u64).saturating_mul(256));
    heap_payload_as_usize(estimated).saturating_add(mutation.estimated_heap_bytes())
}

/// Load the shard view: split descriptors, placement, mutation chain and the
/// statistics caches.
///
/// The view touches object storage only when the commit has a mutation
/// sidecar; the shared per-query read lease is acquired lazily and only in
/// that case.  A view L1 hit therefore never acquires a lease.
#[allow(clippy::too_many_arguments)]
async fn load_text_shard_view(
    store: Arc<dyn ObjectStore>,
    prefix: String,
    splits: Vec<TextSplitEntry>,
    placement: TextShardPlacement,
    commit_id: i64,
    version: u64,
    mutation_head: Option<String>,
    mutation_records: u32,
    lease: Arc<LeaseOnce>,
) -> std::result::Result<CachedTextShardView, TextError> {
    if mutation_head.is_some() != (mutation_records > 0) {
        return Err(TextError::Invalid(format!(
            "inconsistent text mutation chain at '{prefix}': head present={}, records={mutation_records}",
            mutation_head.is_some()
        )));
    }
    let mutation = if mutation_head.is_some() {
        let _lease = lease.acquire().await?;
        let istore = IndexStore::new(store, prefix.clone());
        load_mutation_state(&istore, mutation_head.as_deref(), mutation_records, version)
            .await
            .map_err(|error| {
                TextError::Invalid(format!(
                    "invalid text mutation chain at '{prefix}': {error}"
                ))
            })?
    } else {
        MutationState::new(version, 0, Vec::new())
    };
    let birth_versions = splits.iter().map(|split| split.birth_version).collect();
    let heap_bytes = view_heap_bytes(splits.len(), &mutation);
    Ok(CachedTextShardView {
        commit_id,
        splits,
        placement,
        stats_cache: stats_cache(),
        live_stats_cache: stats_cache(),
        live_base: live_base_cache(),
        live_df_cache: live_df_cache(),
        mutation: Arc::new(mutation),
        birth_versions,
        heap_bytes,
    })
}

/// Load one L1-pinned split straight from L3 as a heap-backed entry.
///
/// Pinned splits never look up or fill L2.
async fn load_pinned_split(
    store: Arc<dyn ObjectStore>,
    prefix: String,
    split: TextSplitEntry,
    commit_id: i64,
    lease: Arc<LeaseOnce>,
) -> std::result::Result<CachedTextSplit, TextError> {
    let _lease = lease.acquire().await?;
    let (_bundle, prepared, heap) = fetch_split_from_l3(&store, &prefix, &split).await?;
    Ok(CachedTextSplit {
        commit_id,
        split_id: split.split_id,
        prepared: Arc::new(prepared),
        heap_bytes: heap,
        l1_cacheable: true,
        pending_fill: Mutex::new(None),
    })
}

/// Load one L2-placed split through the shared L2 cache (L2 hit, or L3 with a
/// deferred 2Q fill), wrapped as a split entry.
///
/// `allow_heap_in_l1` is true for the L2-full path, where no split is pinned
/// in L1 and a heap entry cannot displace one.  When other splits are pinned,
/// only an entry reopened from a valid L2 file (`pending_fill` is `None`) may
/// enter L1; an L3 fallback keeps its pending fill and stays transient.
#[allow(clippy::too_many_arguments)]
async fn load_keyed_split(
    store: Arc<dyn ObjectStore>,
    prefix: String,
    disk_identity: String,
    split: TextSplitEntry,
    commit_id: i64,
    allow_heap_in_l1: bool,
    lease: Arc<LeaseOnce>,
) -> std::result::Result<CachedTextSplit, TextError> {
    let _lease = lease.acquire().await?;
    let (prepared, heap, pending) =
        open_split_cached(&store, &prefix, &disk_identity, &split).await?;
    let l1_cacheable = allow_heap_in_l1 || pending.is_none();
    Ok(CachedTextSplit {
        commit_id,
        split_id: split.split_id,
        prepared: Arc::new(prepared),
        heap_bytes: heap,
        l1_cacheable,
        pending_fill: Mutex::new(pending),
    })
}

/// Load one L2-placed split whose L2 file is absent for the current query
/// only.
///
/// The heap-backed entry is not inserted into L1, so it cannot displace
/// splits pinned there.  Its pending fill is handed to 2Q admission; if the
/// transient entry is dropped before the fill runs (for example on the first
/// access), the process-local admission counter is kept and the next load
/// triggers the fill with its fresh bundle.
async fn load_transient_l2_split(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    disk_identity: &str,
    split: &TextSplitEntry,
    commit_id: i64,
    lease: &Arc<LeaseOnce>,
) -> std::result::Result<CachedTextSplit, TextError> {
    let _lease = lease.acquire().await?;
    let (prepared, heap, pending) =
        open_split_cached(store, prefix, disk_identity, split).await?;
    Ok(CachedTextSplit {
        commit_id,
        split_id: split.split_id.clone(),
        prepared: Arc::new(prepared),
        heap_bytes: heap,
        l1_cacheable: false,
        pending_fill: Mutex::new(pending),
    })
}

/// Load one uncached (U) split for the current query only.
///
/// U splits are never looked up in, inserted into, or filled into any cache
/// tier and never advance 2Q admission.
async fn load_uncached_split(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    split: &TextSplitEntry,
    commit_id: i64,
    lease: &Arc<LeaseOnce>,
) -> std::result::Result<CachedTextSplit, TextError> {
    let _lease = lease.acquire().await?;
    let (_bundle, prepared, heap) = fetch_split_from_l3(store, prefix, split).await?;
    Ok(CachedTextSplit {
        commit_id,
        split_id: split.split_id.clone(),
        prepared: Arc::new(prepared),
        heap_bytes: heap,
        l1_cacheable: false,
        pending_fill: Mutex::new(None),
    })
}

/// Compute the deterministic P/S/U placement of `splits`.
///
/// Only split metadata and the cache budgets are inspected; no L2 file or
/// split payload is read.  L2 eligibility keeps the existing half-budget rule
/// for one split cache file.
fn plan_shard_placement(
    splits: &[TextSplitEntry],
    prefix: &str,
    disk_identity: &str,
    l1_capacity: Option<u64>,
    l2_capacity: u64,
) -> TextShardPlacement {
    let cache = index_disk::global();
    let mut budget =
        TextShardPlacementBudget::new(l1_capacity, l2_capacity, splits.len());
    for (index, split) in splits.iter().enumerate() {
        let key = text_split_cache_key(disk_identity, prefix, split);
        budget.l2_eligible[index] = split_cache_eligible(cache, &key, split.file_size);
        budget.l2_file_bytes[index] = SplitBundle::cache_file_len(&key, split.file_size);
    }
    plan_text_shard_placement(splits, &budget)
}

/// Map a shard load failure to the error surfaced by the cache openers.
fn shard_load_error(
    index_prefix: &str,
    error: impl std::fmt::Debug,
) -> rootcause::Report {
    rootcause::report!(
        "failed to load text index at '{}': {:?}",
        index_prefix,
        error
    )
}

fn fill_admission_key(
    namespace: &cache::StoreCacheNamespace,
    prefix: &str,
    commit_id: i64,
    split_id: &str,
) -> String {
    format!(
        "{}\0{}\0{}\0{}",
        namespace.token(),
        prefix.trim_end_matches('/'),
        commit_id,
        split_id
    )
}

/// Record one logical search access to one L2-placed split and return its
/// bounded 2Q admission counter.  Internal metadata probes and statistics
/// helpers call the uncounted shard openers and never reach this function.
fn note_search_admission(key: &str) -> u32 {
    let mut admission = FILL_ADMISSION
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if admission.len() >= FILL_ADMISSION_ENTRIES && !admission.contains_key(key) {
        // Forgetting admission history only loses the 2Q hint for old shards;
        // their pending fills are still owned by their L1 entries.
        admission.clear();
    }
    let count = admission.entry(key.to_string()).or_insert(0);
    *count = count.saturating_add(1);
    *count
}

/// Whether a cache file of `payload_len` bytes fits the per-split share of a
/// cache budget.
fn split_cache_file_fits(capacity: u64, key: &str, payload_len: u64) -> bool {
    let limit = capacity / MAX_SPLIT_CACHE_SHARE_DIVISOR;
    limit > 0 && SplitBundle::cache_file_len(key, payload_len) <= limit
}

/// Whether a split is eligible for the shared L2 cache: the cache must be
/// enabled and the whole cache file must fit the per-split share limit.
fn split_cache_eligible(
    cache: &index_disk::IndexDiskCache,
    key: &str,
    payload_len: u64,
) -> bool {
    cache.enabled() && split_cache_file_fits(cache.capacity(), key, payload_len)
}

fn mark_fill_inflight(path: &Path) -> bool {
    FILL_INFLIGHT
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(path.to_path_buf())
}

fn unmark_fill_inflight(path: &Path) {
    FILL_INFLIGHT
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(path);
}

/// Path of the cross-process lock that guards one L2 fill.
///
/// Derived from the cache file path so both stay in the same namespace
/// directory: `<hash>.split` becomes `<hash>.lock.tmp`.
fn fill_lock_path(cache_path: &Path) -> PathBuf {
    cache_path.with_extension("lock.tmp")
}

/// Cross-process fill lock; dropped (and unlinked) when the fill attempt ends.
struct FillLock {
    path: PathBuf,
}

impl Drop for FillLock {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Why a fill lock could not be acquired.
#[derive(Debug)]
enum FillLockError {
    /// Another process currently holds the lock.
    Busy(String),
    /// The filesystem failed while creating or inspecting the lock.
    Io(String),
}

fn create_fill_lock(lock_path: &Path) -> std::io::Result<FillLock> {
    // `create_new` uses O_CREAT|O_EXCL, so exactly one process can create the
    // lock file.
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(lock_path)?;
    Ok(FillLock {
        path: lock_path.to_path_buf(),
    })
}

/// Acquire the cross-process L2 fill lock for `cache_path`.
///
/// A lock older than [`FILL_LOCK_STALE_AFTER`] is assumed abandoned (the
/// filler crashed) and is removed and recreated exactly once.  When the lock
/// is still held after that, another process is filling the same split and the
/// caller keeps its pending bundle for a later search access.
fn acquire_fill_lock(cache_path: &Path) -> Result<FillLock, FillLockError> {
    let lock_path = fill_lock_path(cache_path);
    match create_fill_lock(&lock_path) {
        Ok(lock) => return Ok(lock),
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(FillLockError::Io(format!(
                "create text split fill lock '{}': {error}",
                lock_path.display()
            )));
        }
    }
    match std::fs::metadata(&lock_path) {
        Ok(metadata) => {
            let stale = metadata
                .modified()
                .ok()
                .and_then(|modified| SystemTime::now().duration_since(modified).ok())
                .is_some_and(|age| age >= FILL_LOCK_STALE_AFTER);
            if !stale {
                return Err(FillLockError::Busy(format!(
                    "text split fill lock '{}' is held by another process",
                    lock_path.display()
                )));
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            // The holder released the lock between our create attempt and stat.
        }
        Err(error) => {
            return Err(FillLockError::Io(format!(
                "stat text split fill lock '{}': {error}",
                lock_path.display()
            )));
        }
    }
    match std::fs::remove_file(&lock_path) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => {
            return Err(FillLockError::Io(format!(
                "remove stale text split fill lock '{}': {error}",
                lock_path.display()
            )));
        }
    }
    match create_fill_lock(&lock_path) {
        Ok(lock) => Ok(lock),
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            Err(FillLockError::Busy(format!(
                "text split fill lock '{}' was taken by another process",
                lock_path.display()
            )))
        }
        Err(error) => Err(FillLockError::Io(format!(
            "create text split fill lock '{}': {error}",
            lock_path.display()
        ))),
    }
}

enum FillFailure {
    /// Keep the pending bundle and retry on a later search access.
    Retry(PendingFill, String),
    /// Another process is filling this split, or a valid cache file at this
    /// path belongs to a different key.  Keep the pending bundle for a later
    /// search access; this is coordination, not a failure.
    Busy(PendingFill, String),
    /// The task could not return the pending bundle (panic/join failure).
    Fatal(String),
}

/// Which path yielded a valid cache file for one fill attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FillDisposition {
    /// This attempt wrote the cache file and renamed it into place.
    Written,
    /// A valid cache file for this key already existed and was left untouched.
    Existing,
}

/// A fill attempt that left a valid cache file.
struct FilledSplit {
    path: PathBuf,
    /// Full cache-file length (header + key + payload) to register in the L2 LRU.
    total_bytes: u64,
    disposition: FillDisposition,
}

/// Write one pending split to the L2 cache container on a bounded blocking
/// worker, fsync it, and atomically rename it into place.
///
/// A cross-process lock file next to the cache file serializes fills of the
/// same split.  Under the lock an existing valid cache file for this key is
/// reused without rewriting; a corrupt file at our key is atomically replaced;
/// a valid file that belongs to another key (64-bit path collision) is left
/// untouched and reported as busy.
async fn write_pending_fill(fill: PendingFill) -> Result<FilledSplit, FillFailure> {
    let cache = index_disk::global();
    let Some(temp) = cache.temporary_path(TEXT_SPLIT_NAMESPACE) else {
        return Err(FillFailure::Retry(
            fill,
            "index disk cache is disabled".to_string(),
        ));
    };
    let key = fill.key.clone();
    let permit = match TEXT_FILL.clone().acquire_owned().await {
        Ok(permit) => permit,
        Err(error) => {
            return Err(FillFailure::Retry(
                fill,
                format!("text fill semaphore closed: {error}"),
            ));
        }
    };
    let joined = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        // Lock acquisition and cache validation touch the filesystem, so they
        // run on this bounded blocking worker and never on an async worker.
        let _lock = match acquire_fill_lock(&fill.cache_path) {
            Ok(lock) => lock,
            Err(FillLockError::Busy(reason)) => {
                return Err(FillFailure::Busy(fill, reason));
            }
            Err(FillLockError::Io(message)) => {
                return Err(FillFailure::Retry(fill, message));
            }
        };
        let payload_len = fill.bundle.as_bytes().len() as u64;
        let existing_total = match SplitBundle::from_cache_file(
            &fill.cache_path,
            &fill.key,
            payload_len,
        ) {
            Ok(bundle) => {
                // A mapping-backed file is only structure-checked on open; run
                // the full CRC check before reusing a pre-existing file so a
                // silently corrupted cache entry is replaced, not adopted.
                match bundle.verify_checksums() {
                    Ok(()) => match std::fs::metadata(&fill.cache_path) {
                        Ok(metadata) => {
                            if let Some(fingerprint) =
                                l2_cache_fingerprint(&fill.cache_path)
                            {
                                L2_VERIFIED_FILES.insert(fingerprint, ());
                            }
                            Some(metadata.len())
                        }
                        Err(error) => {
                            let message = format!(
                                "stat cached split '{}': {error}",
                                fill.cache_path.display()
                            );
                            return Err(FillFailure::Retry(fill, message));
                        }
                    },
                    Err(error) => {
                        tracing::debug!(
                            path = %fill.cache_path.display(),
                            error = %error,
                            "replacing invalid text split L2 cache entry"
                        );
                        None
                    }
                }
            }
            Err(TextError::CacheKeyMismatch) => {
                // Another key owns this hashed path; preserve its file.
                let message = format!(
                    "cached split '{}' belongs to another cache key",
                    fill.cache_path.display()
                );
                return Err(FillFailure::Busy(fill, message));
            }
            Err(TextError::Io(ref error)) if error.kind() == ErrorKind::NotFound => None,
            Err(error) => {
                // A truncated or corrupt entry at our own key is replaced
                // through the atomic temp+rename path below.
                tracing::debug!(
                    path = %fill.cache_path.display(),
                    error = %error,
                    "replacing invalid text split L2 cache entry"
                );
                None
            }
        };
        if let Some(total_bytes) = existing_total {
            // A valid file for this exact key is already in place (written by
            // another process or an earlier run): reuse it untouched.
            tracing::debug!(
                path = %fill.cache_path.display(),
                bytes = total_bytes,
                "text split L2 cache file already valid; skipping fill"
            );
            return Ok(FilledSplit {
                path: fill.cache_path.clone(),
                total_bytes,
                disposition: FillDisposition::Existing,
            });
        }
        match fill.bundle.write_cache_file(&temp, &key) {
            Ok(total) => match std::fs::rename(&temp, &fill.cache_path) {
                Ok(()) => Ok(FilledSplit {
                    path: fill.cache_path.clone(),
                    total_bytes: total,
                    disposition: FillDisposition::Written,
                }),
                Err(error) => {
                    let _ = std::fs::remove_file(&temp);
                    let message = format!(
                        "rename cached split '{}': {error}",
                        fill.cache_path.display()
                    );
                    Err(FillFailure::Retry(fill, message))
                }
            },
            Err(error) => {
                let _ = std::fs::remove_file(&temp);
                let message = format!(
                    "write cached split '{}': {error}",
                    fill.cache_path.display()
                );
                Err(FillFailure::Retry(fill, message))
            }
        }
    })
    .await;
    match joined {
        Ok(result) => result,
        Err(error) => Err(FillFailure::Fatal(format!(
            "text cache fill task failed: {error}"
        ))),
    }
}

/// Put a deferred fill back on its split entry so a later search access can
/// retry it.
fn store_pending_fill(entry: &CachedTextSplit, fill: PendingFill) {
    *entry
        .pending_fill
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(fill);
}

/// Attempt one deferred L2 fill for one split entry.
///
/// On success the split is written to L2 (or its existing valid file is
/// reused) and only that split's keyed L1 entry is invalidated, so the next
/// query reopens it from L2 while the shard view and pinned splits stay
/// resident.  Busy, deduplicated, retryable and budget-rejected attempts keep
/// the pending bundle on the split entry for a later retry; a fatal task
/// failure drops it, matching the previous fill semantics.
async fn fill_split_pending(
    entry: Arc<CachedTextSplit>,
    namespace: Arc<cache::StoreCacheNamespace>,
    prefix: String,
    fill: PendingFill,
) {
    describe_text_cache_metrics();
    let cache = index_disk::global();
    let commit_id = entry.commit_id;
    let split_id = entry.split_id.clone();
    // Keep a second handle on the in-memory bundle so a budget rejection can
    // restore the pending fill without reading L3 again.
    let retry_pending = PendingFill {
        bundle: fill.bundle.clone(),
        cache_path: fill.cache_path.clone(),
        key: fill.key.clone(),
    };
    let path = fill.cache_path.clone();
    if !mark_fill_inflight(&path) {
        // Another entry/query is already writing this exact split; keep the
        // pending bundle for a later retry instead of duplicating IO.
        record_fill_outcome(FILL_OUTCOME_DEDUP);
        store_pending_fill(&entry, retry_pending);
        return;
    }
    let result = write_pending_fill(fill).await;
    unmark_fill_inflight(&path);
    match result {
        Ok(filled) => {
            if cache.insert(filled.path.clone(), filled.total_bytes) {
                match filled.disposition {
                    FillDisposition::Written => {
                        record_fill_outcome(FILL_OUTCOME_WRITTEN);
                        record_fill_bytes(filled.total_bytes);
                        tracing::debug!(
                            path = %filled.path.display(),
                            bytes = filled.total_bytes,
                            "filled text split L2 cache"
                        );
                    }
                    FillDisposition::Existing => {
                        record_fill_outcome(FILL_OUTCOME_EXISTING);
                        tracing::debug!(
                            path = %filled.path.display(),
                            bytes = filled.total_bytes,
                            "text split L2 cache file already valid"
                        );
                    }
                }
                // Drop only this split's heap-backed L1 entry: pinned splits
                // and the shard view must survive the fill.
                let _ =
                    invalidate_split_l1_entry(&prefix, &namespace, commit_id, &split_id)
                        .await;
            } else {
                record_fill_outcome(FILL_OUTCOME_REJECTED);
                tracing::warn!(
                    path = %filled.path.display(),
                    bytes = filled.total_bytes,
                    "text split fill was not admitted to the shared L2 cache"
                );
                store_pending_fill(&entry, retry_pending);
            }
        }
        Err(FillFailure::Retry(fill, error)) => {
            record_fill_outcome(FILL_OUTCOME_RETRY);
            tracing::warn!(%error, "text split L2 fill failed; will retry");
            store_pending_fill(&entry, fill);
        }
        Err(FillFailure::Busy(fill, reason)) => {
            record_fill_outcome(FILL_OUTCOME_BUSY);
            tracing::debug!(
                %reason,
                path = %fill.cache_path.display(),
                "text split L2 fill deferred and kept pending"
            );
            store_pending_fill(&entry, fill);
        }
        Err(FillFailure::Fatal(error)) => {
            record_fill_outcome(FILL_OUTCOME_FATAL);
            tracing::warn!(%error, "text split L2 fill task failed");
        }
    }
}

/// Count one logical search access to one L2-placed split and trigger its
/// asynchronous 2Q fill once the split has been searched a second time.
///
/// Only splits in the placement's L2 set reach this function; internal
/// metadata/statistics probes and pinned or uncached splits never do.
fn note_search_access(
    entry: &Arc<CachedTextSplit>,
    namespace: &Arc<cache::StoreCacheNamespace>,
    prefix: &str,
) {
    let key = fill_admission_key(namespace, prefix, entry.commit_id, &entry.split_id);
    let count = note_search_admission(&key);
    if count < 2 {
        return;
    }
    let fill = {
        let mut pending = entry
            .pending_fill
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        pending.take()
    };
    let Some(fill) = fill else {
        return;
    };
    let entry = Arc::clone(entry);
    let namespace = Arc::clone(namespace);
    let prefix = prefix.to_string();
    // The fill must outlive the runtime that served the query: the Python
    // native scan owns a per-reader runtime that is dropped as soon as the
    // Arrow table is collected.  Use the process-wide runtime.
    crate::session::GLOBAL_RUNTIME.spawn(async move {
        fill_split_pending(entry, namespace, prefix, fill).await;
    });
}

async fn open_cached_shard_with(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
    count_search_access: bool,
) -> IoResult<Arc<CachedTextShard>> {
    warn_legacy_split_cache_env();
    let splits: Vec<TextSplitEntry> = resolved.segments_as()?;
    let prefix = resolved.index_prefix.trim_end_matches('/').to_string();
    let namespace = cache::store_namespace(store);
    let disk_identity = namespace.disk_identity();
    let l1_capacity = cache::capacity_bytes();
    let l2_capacity = {
        let cache = index_disk::global();
        if cache.enabled() { cache.capacity() } else { 0 }
    };
    let placement =
        plan_shard_placement(&splits, &prefix, &disk_identity, l1_capacity, l2_capacity);
    tracing::debug!(
        prefix = %prefix,
        commit_id = resolved.commit_id,
        mode = ?placement.mode,
        l1_splits = placement.l1.len(),
        l2_splits = placement.l2.len(),
        covered_bytes = placement.covered_bytes,
        total_bytes = placement.total_bytes,
        "text shard cache placement"
    );
    open_cached_shard_placed(
        store,
        resolved,
        lease_provider,
        count_search_access,
        splits,
        placement,
    )
    .await
}

/// Load every split as an uncached (U) split for one query (bypass mode).
///
/// Mirrors the cache-off loader: exactly one read lease per query when a
/// provider is configured, and no L1/L2 lookup, insert or 2Q accounting.
async fn load_text_shard_direct(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    splits: Vec<TextSplitEntry>,
    placement: TextShardPlacement,
    lease: Arc<LeaseOnce>,
) -> std::result::Result<CachedTextShard, TextError> {
    // Cache-off semantics: a configured provider is leased once per query
    // because this path always reads the split objects from storage.
    let _lease = lease.acquire().await?;
    let prefix = resolved.index_prefix.trim_end_matches('/').to_string();
    let view = load_text_shard_view(
        Arc::clone(store),
        prefix.clone(),
        splits,
        placement,
        resolved.commit_id,
        resolved.version,
        resolved.mutation_head.clone(),
        resolved.mutation_records,
        Arc::clone(&lease),
    )
    .await?;
    let opens = futures::stream::iter(view.splits.iter().cloned().enumerate())
        .map(|(index, split)| {
            let store = Arc::clone(store);
            let prefix = prefix.clone();
            async move {
                let (_bundle, prepared, _heap) =
                    fetch_split_from_l3(&store, &prefix, &split).await?;
                Ok::<(usize, Arc<PreparedTextIndex>), TextError>((
                    index,
                    Arc::new(prepared),
                ))
            }
        })
        .buffered(TEXT_SPLIT_OPEN_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
    let mut slots: Vec<Option<Arc<PreparedTextIndex>>> =
        (0..view.splits.len()).map(|_| None).collect();
    for (index, prepared) in opens {
        slots[index] = Some(prepared);
    }
    let mut prepared = Vec::with_capacity(slots.len());
    for (index, slot) in slots.into_iter().enumerate() {
        let Some(split_prepared) = slot else {
            return Err(TextError::Invalid(format!(
                "text index split {index} was not loaded"
            )));
        };
        prepared.push(split_prepared);
    }
    Ok(CachedTextShard {
        view: Arc::new(view),
        prepared,
    })
}

/// Open (or reuse from the shared cache) a text shard under an explicit
/// placement.
///
/// Production code computes the placement from the cache budgets; tests use
/// this entry point to exercise P/S/U placement deterministically regardless
/// of the process-wide cache capacity.  A bypass placement skips every cache
/// lookup, insert and 2Q transition.
async fn open_cached_shard_placed(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
    count_search_access: bool,
    splits: Vec<TextSplitEntry>,
    placement: TextShardPlacement,
) -> IoResult<Arc<CachedTextShard>> {
    let index_prefix = resolved.index_prefix.clone();
    let prefix = index_prefix.trim_end_matches('/').to_string();
    let commit_id = resolved.commit_id;
    let version = resolved.version;
    let namespace = cache::store_namespace(store);
    let disk_identity = namespace.disk_identity();
    let lease = Arc::new(LeaseOnce::new(
        lease_provider,
        prefix.clone(),
        commit_id,
        resolved.generation,
        version,
    ));

    if placement.is_bypass() {
        let shard = load_text_shard_direct(
            store,
            resolved,
            splits,
            placement,
            Arc::clone(&lease),
        )
        .await
        .map_err(|error| shard_load_error(&index_prefix, error))?;
        return Ok(Arc::new(shard));
    }

    // 1) Shard view through its keyed L1 entry.  A view hit touches neither
    //    storage nor a lease.
    let view_subkey = view_l1_subkey(commit_id);
    let view_loader = {
        let store = Arc::clone(store);
        let prefix = prefix.clone();
        let splits = splits.clone();
        let placement = placement.clone();
        let mutation_head = resolved.mutation_head.clone();
        let mutation_records = resolved.mutation_records;
        let lease = Arc::clone(&lease);
        move || {
            let store = Arc::clone(&store);
            let prefix = prefix.clone();
            let splits = splits.clone();
            let placement = placement.clone();
            let mutation_head = mutation_head.clone();
            let lease = Arc::clone(&lease);
            async move {
                load_text_shard_view(
                    store,
                    prefix,
                    splits,
                    placement,
                    commit_id,
                    version,
                    mutation_head,
                    mutation_records,
                    lease,
                )
                .await
            }
        }
    };
    let view =
        get_or_load_text_keyed(&prefix, &namespace, &view_subkey, commit_id, view_loader)
            .await
            .map_err(|error| shard_load_error(&index_prefix, error))?;

    // 2) Load every split according to the placement stored in the view.
    //    `buffered` keeps the results in split order; any split failure fails
    //    the query instead of returning a partial shard.
    let split_count = view.splits.len();
    let loaded: Vec<(usize, Arc<CachedTextSplit>)> =
        futures::stream::iter(0..split_count)
            .map(|index| {
                let store = Arc::clone(store);
                let prefix = prefix.clone();
                let disk_identity = disk_identity.clone();
                let namespace = Arc::clone(&namespace);
                let lease = Arc::clone(&lease);
                let index_prefix = index_prefix.clone();
                let view = Arc::clone(&view);
                let split = view.splits[index].clone();
                let in_l1 = view.placement.in_l1(index);
                let in_l2 = view.placement.in_l2(index);
                // Only the L2-full placement (no pinned split, every split in
                // L2) keeps a cold heap entry in L1 so the second query can
                // trigger the fill without re-reading L3.  A partial placement
                // with no pinned split still has uncached splits: caching heap
                // entries there could evict the view or thrash L1 before the
                // L2 files exist, so those S entries stay transient until a
                // valid L2 file can be reopened (small mmap entry).
                let allow_heap_in_l1 =
                    view.placement.is_full() && view.placement.l1.is_empty();
                async move {
                    let entry: Arc<CachedTextSplit> = if in_l1 {
                        // P: pinned in L1, loaded from L3 only, never L2.
                        let loader = {
                            let store = Arc::clone(&store);
                            let prefix = prefix.clone();
                            let split = split.clone();
                            let lease = Arc::clone(&lease);
                            move || {
                                let store = Arc::clone(&store);
                                let prefix = prefix.clone();
                                let split = split.clone();
                                let lease = Arc::clone(&lease);
                                async move {
                                    load_pinned_split(
                                        store, prefix, split, commit_id, lease,
                                    )
                                    .await
                                }
                            }
                        };
                        let subkey = split_l1_subkey(commit_id, &split.split_id);
                        get_or_load_text_keyed(
                            &prefix, &namespace, &subkey, commit_id, loader,
                        )
                        .await
                        .map_err(|error| shard_load_error(&index_prefix, error))?
                    } else if in_l2 {
                        if allow_heap_in_l1
                            || l2_split_file_present(&disk_identity, &prefix, &split)
                        {
                            // S with an L2 file (or the L2-full path, where no
                            // split is pinned): cache the reopened entry in L1.
                            let loader = {
                                let store = Arc::clone(&store);
                                let prefix = prefix.clone();
                                let disk_identity = disk_identity.clone();
                                let split = split.clone();
                                let lease = Arc::clone(&lease);
                                move || {
                                    let store = Arc::clone(&store);
                                    let prefix = prefix.clone();
                                    let disk_identity = disk_identity.clone();
                                    let split = split.clone();
                                    let lease = Arc::clone(&lease);
                                    async move {
                                        load_keyed_split(
                                            store,
                                            prefix,
                                            disk_identity,
                                            split,
                                            commit_id,
                                            allow_heap_in_l1,
                                            lease,
                                        )
                                        .await
                                    }
                                }
                            };
                            let subkey = split_l1_subkey(commit_id, &split.split_id);
                            get_or_load_text_keyed(
                                &prefix, &namespace, &subkey, commit_id, loader,
                            )
                            .await
                            .map_err(|error| shard_load_error(&index_prefix, error))?
                        } else {
                            // Hybrid placement: never insert an L3 heap entry
                            // into L1 while P splits are pinned there.
                            let entry = load_transient_l2_split(
                                &store,
                                &prefix,
                                &disk_identity,
                                &split,
                                commit_id,
                                &lease,
                            )
                            .await
                            .map_err(|error| shard_load_error(&index_prefix, error))?;
                            Arc::new(entry)
                        }
                    } else {
                        // U: deliberately uncached, read from L3 every query.
                        let entry = load_uncached_split(
                            &store, &prefix, &split, commit_id, &lease,
                        )
                        .await
                        .map_err(|error| shard_load_error(&index_prefix, error))?;
                        Arc::new(entry)
                    };
                    Ok::<(usize, Arc<CachedTextSplit>), rootcause::Report>((index, entry))
                }
            })
            .buffered(TEXT_SPLIT_OPEN_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;

    let mut entries: Vec<Option<Arc<CachedTextSplit>>> =
        (0..split_count).map(|_| None).collect();
    for (index, entry) in loaded {
        entries[index] = Some(entry);
    }

    // 3) 2Q admission: only L2-placed splits participate.
    if count_search_access {
        for index in &view.placement.l2 {
            if let Some(entry) = entries.get(*index).and_then(Option::as_ref) {
                note_search_access(entry, &namespace, &prefix);
            }
        }
    }

    let mut prepared = Vec::with_capacity(split_count);
    for (index, entry) in entries.iter().enumerate() {
        let Some(entry) = entry else {
            return Err(rootcause::report!(
                "failed to load text index at '{}': split {index} was not loaded",
                index_prefix
            ));
        };
        prepared.push(Arc::clone(&entry.prepared));
    }
    Ok(Arc::new(CachedTextShard { view, prepared }))
}

/// Open (or reuse from the shared cache) every split of a text shard without
/// counting the open as a logical search access (metadata/statistics probes).
pub(crate) async fn open_cached_shard(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
) -> IoResult<Arc<CachedTextShard>> {
    open_cached_shard_with(store, resolved, None, false).await
}

async fn open_cached_shard_leased(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
) -> IoResult<Arc<CachedTextShard>> {
    open_cached_shard_with(store, resolved, lease_provider, false).await
}

async fn open_cached_shard_search(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
) -> IoResult<Arc<CachedTextShard>> {
    open_cached_shard_with(store, resolved, lease_provider, true).await
}

/// Search the text index matching a single bucket's files.
pub async fn search_matching_shards(
    store: &Arc<dyn ObjectStore>,
    file_paths: &[String],
    text_column: &str,
    table_prefix: &str,
    query: &str,
    top_k: usize,
    resolved_shards: &[ResolvedIndex],
) -> IoResult<Vec<Candidate>> {
    search_matching_shards_internal(
        store,
        file_paths,
        text_column,
        table_prefix,
        query,
        top_k,
        resolved_shards,
        None,
        None,
        None,
    )
    .await
}

/// Like [`search_matching_shards`], with optional cross-shard BM25
/// statistics and optional excluded primary keys applied before top-k
/// truncation.
#[allow(clippy::too_many_arguments)]
async fn search_matching_shards_internal(
    store: &Arc<dyn ObjectStore>,
    file_paths: &[String],
    text_column: &str,
    table_prefix: &str,
    query: &str,
    top_k: usize,
    resolved_shards: &[ResolvedIndex],
    global_stats: Option<&CorpusStats>,
    excluded: Option<&Arc<HashSet<u64>>>,
    lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
) -> IoResult<Vec<Candidate>> {
    let prefixes =
        derive_index_prefixes(file_paths, table_prefix, IndexKind::Text, text_column);
    let Some((index_prefix, _bucket_id)) = prefixes.first() else {
        return Ok(Vec::new());
    };
    let normalized = index_prefix.trim_end_matches('/');
    let Some(resolved) = resolved_shards.iter().find(|shard| {
        shard.is_kind(IndexKind::Text)
            && shard.index_prefix.trim_end_matches('/') == normalized
    }) else {
        return Err(rootcause::report!(
            "text index at '{}' was not resolved by the caller; rebuild the index \
             if it was created by an unsupported (legacy) writer",
            normalized
        ));
    };
    search_resolved_shard_inner(
        store,
        resolved,
        query,
        top_k,
        None,
        global_stats,
        excluded,
        lease_provider,
    )
    .await
}

/// Run the text search selected by a parsed [`SearchRequest`].
pub async fn search_request(
    io_config: &LakeSoulIOConfig,
    store: &Arc<dyn ObjectStore>,
    request: &SearchRequest,
    table_prefix: &str,
) -> IoResult<Vec<Candidate>> {
    // The shard cache namespace is derived from the store handle inside the
    // cache opener; two different stores serving the same relative prefix
    // therefore use different entries.  A lazy lease provider, when the
    // caller supplied one, is invoked by the cache loader only on a miss so
    // an L1-hit query does not acquire a PostgreSQL read lease.
    // Cross-shard statistics are an internal reader option written by the SQL
    // executor; an unreadable value must not silently change scoring, so it
    // drops back to the shard-local path instead of failing the query.
    let global_stats = io_config
        .option(OPTION_KEY_TEXT_SEARCH_GLOBAL_STATS)
        .and_then(|raw| match serde_json::from_str::<CorpusStats>(&raw) {
            Ok(stats) => Some(stats),
            Err(error) => {
                tracing::warn!(%error, "ignoring invalid text global statistics");
                None
            }
        });
    // The SQL prefix+tail touched-set fast path passes tail-touched primary
    // keys so the prefix collector can exclude stale documents before top-k.
    // The option is internal (never a user query parameter); an unreadable
    // value fails the search so the caller can fall back to exact scanning
    // instead of silently returning unfiltered candidates.
    let excluded = parse_excluded_primary_keys(io_config)?;
    let lease_provider = io_config.index_lease_provider().cloned();
    search_matching_shards_internal(
        store,
        io_config.files_slice(),
        &request.column,
        table_prefix,
        &request.query,
        request.top_k,
        io_config.resolved_index_shards_slice(),
        global_stats.as_ref(),
        excluded.as_ref(),
        lease_provider,
    )
    .await
}

/// Parse the internal tail-touched primary-key exclusion option.
///
/// An empty or absent value means no exclusion.  Malformed values are errors:
/// returning unfiltered candidates could expose stale prefix versions, while
/// the hybrid caller turns this error into an exact fallback.
fn parse_excluded_primary_keys(
    io_config: &LakeSoulIOConfig,
) -> IoResult<Option<Arc<HashSet<u64>>>> {
    let Some(raw) = io_config.option(OPTION_KEY_TEXT_SEARCH_EXCLUDED_PKS) else {
        return Ok(None);
    };
    if raw.trim().is_empty() {
        return Ok(None);
    }
    let mut excluded = HashSet::new();
    for value in raw.split(',') {
        let value = value.trim();
        let id = value.parse::<u64>().map_err(|error| {
            rootcause::report!(
                "invalid text search excluded primary key '{}': {}",
                value,
                error
            )
        })?;
        excluded.insert(id);
    }
    Ok(Some(Arc::new(excluded)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::BoxFuture;

    use crate::config::LakeSoulIOConfigBuilder;
    use crate::index::IndexLease;
    use crate::index::IndexLeaseProvider;
    use crate::text::cache_plan::{
        SPLIT_ENTRY_FIXED_ESTIMATE_BYTES, TextShardPlacementMode,
    };

    struct CountingLeaseProvider {
        calls: Arc<AtomicUsize>,
    }

    impl IndexLeaseProvider for CountingLeaseProvider {
        fn acquire<'a>(
            &'a self,
            _index_prefix: &'a str,
            _commit_id: i64,
            _generation: u64,
            _version: u64,
        ) -> BoxFuture<'a, IoResult<Option<Arc<IndexLease>>>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(Some(Arc::new(IndexLease::new(())))) })
        }
    }

    fn config_with_excluded(raw: &str) -> LakeSoulIOConfig {
        LakeSoulIOConfigBuilder::new()
            .with_option(
                OPTION_KEY_TEXT_SEARCH_EXCLUDED_PKS.to_string(),
                raw.to_string(),
            )
            .build()
    }

    #[test]
    fn parses_tail_touched_excluded_primary_keys() {
        assert!(
            parse_excluded_primary_keys(&LakeSoulIOConfigBuilder::new().build())
                .unwrap()
                .is_none()
        );
        assert!(
            parse_excluded_primary_keys(&config_with_excluded("  "))
                .unwrap()
                .is_none()
        );
        let parsed = parse_excluded_primary_keys(&config_with_excluded("3, 1,3, 2"))
            .unwrap()
            .unwrap();
        let mut ids: Vec<u64> = parsed.iter().copied().collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2, 3]);
    }

    #[test]
    fn malformed_excluded_primary_keys_fail_instead_of_returning_unfiltered() {
        let error = parse_excluded_primary_keys(&config_with_excluded("1,not-a-key"))
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("invalid text search excluded primary key"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn a_single_split_may_use_at_most_half_of_the_l2_budget() {
        let key = "split-key";
        // A budget of 2000 allows cache files up to 1000 bytes.
        assert!(split_cache_file_fits(2_000, key, 100));
        // 20-byte header + 9-byte key + 971-byte payload = 1000 bytes.
        assert!(split_cache_file_fits(2_000, key, 971));
        assert!(!split_cache_file_fits(2_000, key, 972));
        // A zero/tiny budget never admits a split.
        assert!(!split_cache_file_fits(0, key, 0));
        assert!(!split_cache_file_fits(1, key, 0));
    }

    /// Multi-split cold open runs one task per split; the opened shard must
    /// still carry every split exactly once in commit order, with the
    /// matching birth versions and byte accounting, and each prepared index
    /// must own only its own documents.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn parallel_multi_split_open_preserves_split_order_and_contents() {
        use lakesoul_text::{
            DEFAULT_WRITER_MEMORY_BUDGET, TextIndexConfig, TextSplitMode, TextSplitWriter,
        };
        use object_store::memory::InMemory;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let config = TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: "default".to_string(),
            with_positions: true,
            stored: false,
        };
        let prefix = format!(
            "text_index/parallel-open/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let split_docs: [Vec<(u64, &str)>; 3] = [
            vec![(10, "apple delta ten"), (11, "banana delta eleven")],
            vec![(1, "apple base one"), (2, "banana base two")],
            vec![(20, "apple tail twenty")],
        ];
        let mut entries = Vec::new();
        for (index, docs) in split_docs.iter().enumerate() {
            let mut writer = TextSplitWriter::new(
                &config,
                DEFAULT_WRITER_MEMORY_BUDGET,
                TextSplitMode::Upsert,
            )
            .unwrap();
            for (id, text) in docs {
                writer.add_document(*id, text).unwrap();
            }
            let mut entry = writer.finish(&store, &prefix).await.unwrap();
            entry.birth_version = index as u64 + 7;
            entries.push(entry);
        }
        let resolved = ResolvedIndex {
            kind: IndexKind::Text,
            index_prefix: prefix,
            commit_id: 42,
            generation: 1,
            version: 1,
            header: Vec::new(),
            segments: serde_json::to_value(&entries).unwrap(),
            mutation_head: None,
            mutation_records: 0,
        };
        let shard = open_cached_shard(&store, &resolved).await.unwrap();
        assert_eq!(
            shard.prepared.len(),
            entries.len(),
            "every split must be opened exactly once"
        );
        assert_eq!(
            shard.birth_versions,
            entries
                .iter()
                .map(|entry| entry.birth_version)
                .collect::<Vec<_>>(),
            "birth versions must stay in commit split order"
        );
        assert!(
            shard.memory_bytes()
                >= shard
                    .prepared
                    .len()
                    .saturating_mul(PREPARED_READER_BASE_BYTES),
            "L1 accounting must cover every prepared reader"
        );
        for (index, prepared) in shard.prepared.iter().enumerate() {
            let own: Vec<u64> = split_docs[index].iter().map(|(id, _)| *id).collect();
            assert!(
                prepared.contains_any_ids(&own).unwrap(),
                "prepared split {index} must own its documents"
            );
            for (other, docs) in split_docs.iter().enumerate() {
                if other == index {
                    continue;
                }
                let foreign: Vec<u64> = docs.iter().map(|(id, _)| *id).collect();
                assert!(
                    !prepared.contains_any_ids(&foreign).unwrap(),
                    "prepared split {index} must not own split {other}'s documents"
                );
            }
        }
    }
    /// A mutation-backed multi-split shard must score with live BM25
    /// statistics even when the caller (native reader / ES gateway) does not
    /// supply cross-shard statistics.  Otherwise base documents hidden by the
    /// CDC mutation chain still count in the corpus and delta commits rank
    /// differently from the SQL executor's live-statistics path.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mutation_backed_multi_split_uses_live_statistics_by_default() {
        use crate::index::mutation::text_mutation_key;
        use lakesoul_text::{
            DEFAULT_WRITER_MEMORY_BUDGET, TextIndexConfig, TextSplitMode, TextSplitWriter,
        };
        use lakesoul_vector::rabitq::mutation::{
            MutationBatch, delta_filename, write_delta,
        };
        use lakesoul_vector::rabitq::segment::IndexStore;
        use object_store::memory::InMemory;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let config = TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: "default".to_string(),
            with_positions: true,
            stored: false,
        };
        let prefix = format!(
            "text_index/mutation-live/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        // Revision 2 updates id 1 and deletes id 2; ids 3 and 4 stay in the
        // base split and id 5 is new in the delta split.
        let split_docs: [Vec<(u64, &str)>; 2] = [
            vec![
                (1, "apple pie"),
                (2, "banana bread"),
                (3, "apple apple"),
                (4, "cherry tart"),
            ],
            vec![(1, "apple tart"), (5, "apple crisp")],
        ];
        let mut entries = Vec::new();
        for (index, docs) in split_docs.iter().enumerate() {
            let mut writer = TextSplitWriter::new(
                &config,
                DEFAULT_WRITER_MEMORY_BUDGET,
                TextSplitMode::Upsert,
            )
            .unwrap();
            for (id, text) in docs {
                writer.add_document(*id, text).unwrap();
            }
            let mut entry = writer.finish(&store, &prefix).await.unwrap();
            entry.birth_version = if index == 0 { 0 } else { 2 };
            entry.cdc_delta = index > 0;
            entries.push(entry);
        }
        let mutation_key = delta_filename(1, "mutation-live");
        let keys = vec![text_mutation_key(1), text_mutation_key(2)];
        write_delta(
            &IndexStore::new(store.clone(), prefix.clone()),
            &mutation_key,
            &MutationBatch::new(2, None, keys),
        )
        .await
        .unwrap();
        let resolved = ResolvedIndex {
            kind: IndexKind::Text,
            index_prefix: prefix,
            commit_id: 2,
            generation: 1,
            version: 2,
            header: Vec::new(),
            segments: serde_json::to_value(&entries).unwrap(),
            mutation_head: Some(mutation_key),
            mutation_records: 1,
        };
        let query = "apple";
        let shard = open_cached_shard(&store, &resolved).await.unwrap();
        let terms = shard.prepared[0].query_terms(query, None).unwrap();
        let live = shard.live_stats_for_terms(&terms).unwrap();
        let inclusive = shard.stats_for_terms(&terms).unwrap();
        assert_eq!(live.num_docs, 4, "live corpus hides ids 1 and 2");
        assert_eq!(inclusive.num_docs, 6, "physical corpus has all six rows");
        // The gateway's corpus-wide rescoring path must choose live stats.
        let gateway_stats = shard_live_stats(&store, &resolved, &terms).await.unwrap();
        assert_eq!(gateway_stats.num_docs, 4);

        let default_hits = search_resolved_shard_with(&store, &resolved, query, 10, None)
            .await
            .unwrap();
        let live_hits = search_resolved_shard_with_stats(
            &store,
            &resolved,
            query,
            10,
            None,
            live.as_ref(),
        )
        .await
        .unwrap();
        let by_id = |hits: &[Candidate]| {
            hits.iter()
                .map(|hit| (hit.id, hit.score.unwrap()))
                .collect::<HashMap<_, _>>()
        };
        let default_scores = by_id(&default_hits);
        let live_scores = by_id(&live_hits);
        assert_eq!(
            default_scores
                .keys()
                .copied()
                .collect::<std::collections::BTreeSet<_>>(),
            [1, 3, 5]
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>(),
            "stale ids 2 and old id 1 must be hidden"
        );
        assert_eq!(default_scores.len(), live_scores.len());
        for (id, score) in &live_scores {
            let default = default_scores.get(id).copied().unwrap_or(f32::NAN);
            assert!(
                (default - score).abs() < 1e-6,
                "id {id}: default score {default} != live BM25 score {score}"
            );
        }
    }

    /// Excluded primary keys must also be removed from the default statistics
    /// of a single mutation-free split.  The gateway's prefix+tail search
    /// passes excluded tail keys without caller-supplied cross-shard stats;
    /// scoring with inclusive statistics would diverge from its
    /// exclusion-aware rescore.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn excluded_primary_keys_use_exclusion_aware_default_statistics() {
        use lakesoul_text::{
            DEFAULT_WRITER_MEMORY_BUDGET, TextIndexConfig, TextSplitMode, TextSplitWriter,
        };
        use object_store::memory::InMemory;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let config = TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: "default".to_string(),
            with_positions: true,
            stored: false,
        };
        let prefix = format!(
            "text_index/excluded-stats/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let mut writer = TextSplitWriter::new(
            &config,
            DEFAULT_WRITER_MEMORY_BUDGET,
            TextSplitMode::Upsert,
        )
        .unwrap();
        for (id, text) in [
            (1, "apple apple"),
            (2, "apple banana"),
            (3, "banana bread"),
            (4, "cherry cake"),
        ] {
            writer.add_document(id, text).unwrap();
        }
        let mut entry = writer.finish(&store, &prefix).await.unwrap();
        entry.birth_version = 0;
        entry.cdc_delta = false;
        let resolved = ResolvedIndex {
            kind: IndexKind::Text,
            index_prefix: prefix,
            commit_id: 1,
            generation: 1,
            version: 1,
            header: Vec::new(),
            segments: serde_json::to_value(vec![&entry]).unwrap(),
            mutation_head: None,
            mutation_records: 0,
        };
        let query = "apple";
        let shard = open_cached_shard(&store, &resolved).await.unwrap();
        let terms = shard.prepared[0].query_terms(query, None).unwrap();
        let excluded = Arc::new(HashSet::from([1u64]));
        let live_excluding = shard
            .live_stats_for_terms_excluding(&terms, excluded.as_ref())
            .unwrap();
        let inclusive = shard.stats_for_terms(&terms).unwrap();

        let default_hits = search_resolved_shard_inner(
            &store,
            &resolved,
            query,
            10,
            None,
            None,
            Some(&excluded),
            None,
        )
        .await
        .unwrap();
        let live_hits = search_resolved_shard_inner(
            &store,
            &resolved,
            query,
            10,
            None,
            Some(live_excluding.as_ref()),
            Some(&excluded),
            None,
        )
        .await
        .unwrap();
        let inclusive_hits = search_resolved_shard_inner(
            &store,
            &resolved,
            query,
            10,
            None,
            Some(inclusive.as_ref()),
            Some(&excluded),
            None,
        )
        .await
        .unwrap();

        let by_id = |hits: &[Candidate]| {
            hits.iter()
                .map(|hit| (hit.id, hit.score.unwrap()))
                .collect::<HashMap<_, _>>()
        };
        let default_scores = by_id(&default_hits);
        let live_scores = by_id(&live_hits);
        let inclusive_scores = by_id(&inclusive_hits);
        assert_eq!(
            default_scores.keys().copied().collect::<Vec<_>>(),
            vec![2],
            "only the live apple document may remain"
        );
        assert_eq!(default_scores.len(), live_scores.len());
        for (id, score) in &live_scores {
            let default = default_scores.get(id).copied().unwrap_or(f32::NAN);
            assert!(
                (default - score).abs() < 1e-6,
                "id {id}: default score {default} != excluded live BM25 score {score}"
            );
        }
        let live_score = live_scores.get(&2).copied().unwrap();
        let inclusive_score = inclusive_scores.get(&2).copied().unwrap();
        assert!(
            (live_score - inclusive_score).abs() > 1e-6,
            "exclusion-aware and inclusive statistics must score differently: \
             {live_score} vs {inclusive_score}"
        );
    }

    /// First cold search miss must lease the exact commit and keep the bundle
    /// heap-backed without writing L2.  An L1 hit (and metadata/statistics
    /// opens, which are not logical search accesses) must not acquire another
    /// lease or advance 2Q; only the second logical search access triggers the
    /// asynchronous L2 fill, after which the entry is replaced by an
    /// mmap-backed one on the next query.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn first_search_does_not_fill_l2_and_l1_hit_skips_lease() {
        use lakesoul_text::{
            DEFAULT_WRITER_MEMORY_BUDGET, TextIndexConfig, TextSplitMode, TextSplitWriter,
        };
        use object_store::memory::InMemory;

        let cache = index_disk::global();
        if !cache.enabled() {
            return;
        }
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let config = TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: "default".to_string(),
            with_positions: true,
            stored: false,
        };
        let prefix = format!(
            "text_index/cache-admission/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let mut writer = TextSplitWriter::new(
            &config,
            DEFAULT_WRITER_MEMORY_BUDGET,
            TextSplitMode::Upsert,
        )
        .unwrap();
        for (id, text) in [(1u64, "apple apple"), (2, "banana")] {
            writer.add_document(id, text).unwrap();
        }
        let entry = writer.finish(&store, &prefix).await.unwrap();
        if !split_cache_file_fits(cache.capacity(), "probe", entry.file_size) {
            return;
        }
        let resolved = ResolvedIndex {
            kind: IndexKind::Text,
            index_prefix: prefix.clone(),
            commit_id: 1,
            generation: 1,
            version: 1,
            header: Vec::new(),
            segments: serde_json::to_value(vec![&entry]).unwrap(),
            mutation_head: None,
            mutation_records: 0,
        };
        let disk_identity = cache::store_namespace(&store).disk_identity();
        let cache_key = text_split_cache_key(&disk_identity, &prefix, &entry);
        let cache_path = cache
            .path_for(TEXT_SPLIT_NAMESPACE, &cache_key, "split")
            .unwrap();
        let _ = std::fs::remove_file(&cache_path);

        let calls = Arc::new(AtomicUsize::new(0));
        let provider: Arc<dyn IndexLeaseProvider> = Arc::new(CountingLeaseProvider {
            calls: Arc::clone(&calls),
        });

        let first =
            open_cached_shard_search(&store, &resolved, Some(Arc::clone(&provider)))
                .await
                .unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "a cold L1 miss must acquire one read lease for the resolved commit"
        );
        assert!(
            !cache_path.exists(),
            "the first logical search access must not write L2"
        );

        let _l1_hit =
            open_cached_shard_leased(&store, &resolved, Some(Arc::clone(&provider)))
                .await
                .unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "an L1 hit must not acquire a read lease"
        );
        assert!(
            !cache_path.exists(),
            "metadata/statistics opens must not advance the 2Q fill counter"
        );

        let _second =
            open_cached_shard_search(&store, &resolved, Some(Arc::clone(&provider)))
                .await
                .unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the second search access is an L1 hit and must not re-lease"
        );
        let mut filled = false;
        for _ in 0..300 {
            if cache_path.exists() {
                filled = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            filled,
            "the second logical search access must asynchronously fill L2"
        );
        drop(first);
    }

    /// A valid L2 container written for another key at the same hashed path is
    /// a miss, not corruption: the foreign file must be preserved.  A corrupt
    /// file at our own key is invalidated and the split is refetched from the
    /// object store instead of being opened as if it were valid.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn l2_key_mismatch_is_preserved_and_corrupt_entry_is_invalidated() {
        use lakesoul_text::{
            DEFAULT_WRITER_MEMORY_BUDGET, TextIndexConfig, TextSplitMode, TextSplitWriter,
        };
        use object_store::memory::InMemory;

        let cache = index_disk::global();
        if !cache.enabled() {
            return;
        }
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let config = TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: "default".to_string(),
            with_positions: true,
            stored: false,
        };
        let prefix = format!(
            "text_index/l2-validation/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let mut writer = TextSplitWriter::new(
            &config,
            DEFAULT_WRITER_MEMORY_BUDGET,
            TextSplitMode::Upsert,
        )
        .unwrap();
        writer.add_document(1u64, "apple pie").unwrap();
        let entry = writer.finish(&store, &prefix).await.unwrap();
        let resolved = ResolvedIndex {
            kind: IndexKind::Text,
            index_prefix: prefix.clone(),
            commit_id: 1,
            generation: 1,
            version: 1,
            header: Vec::new(),
            segments: serde_json::to_value(vec![&entry]).unwrap(),
            mutation_head: None,
            mutation_records: 0,
        };
        let disk_identity = cache::store_namespace(&store).disk_identity();
        let key = text_split_cache_key(&disk_identity, &prefix, &entry);
        let cache_path = cache.path_for(TEXT_SPLIT_NAMESPACE, &key, "split").unwrap();
        let _ = std::fs::remove_file(&cache_path);

        // Write a structurally valid cache file for a different key at this
        // path, simulating a 64-bit path-hash collision or a foreign leftover.
        let object_path = ObjectPath::from(format!("{prefix}/{}", entry.filename));
        let raw = store
            .get(&object_path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let foreign_key = format!("{key}#foreign");
        SplitBundle::from_bytes(raw.to_vec())
            .unwrap()
            .write_cache_file(&cache_path, &foreign_key)
            .unwrap();
        let foreign_bytes = std::fs::read(&cache_path).unwrap();

        let shard = open_cached_shard(&store, &resolved).await.unwrap();
        assert_eq!(shard.prepared.len(), 1);
        assert_eq!(
            std::fs::read(&cache_path).unwrap(),
            foreign_bytes,
            "another key's cache file must not be deleted or rewritten"
        );

        // Drop the L1 entry so the next open validates L2 again, then corrupt
        // our own entry: it must be invalidated and refetched from L3.
        cache::invalidate(IndexKind::Text, &prefix).await;
        std::fs::write(&cache_path, b"corrupt cache file").unwrap();
        let shard = open_cached_shard(&store, &resolved).await.unwrap();
        assert_eq!(shard.prepared.len(), 1);
        assert!(
            !cache_path.exists(),
            "a corrupt L2 entry at our key must be invalidated"
        );
        let _ = std::fs::remove_file(&cache_path);
    }

    fn set_old_mtime(path: &Path, age: Duration) {
        let modified = SystemTime::now() - age;
        std::fs::File::open(path)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(modified))
            .unwrap();
    }

    fn fill_failure_message(failure: &FillFailure) -> String {
        match failure {
            FillFailure::Busy(_, reason) => format!("busy: {reason}"),
            FillFailure::Retry(_, reason) => format!("retry: {reason}"),
            FillFailure::Fatal(reason) => format!("fatal: {reason}"),
        }
    }

    async fn write_test_split(
        store: &Arc<dyn ObjectStore>,
        prefix: &str,
    ) -> TextSplitEntry {
        use lakesoul_text::{
            DEFAULT_WRITER_MEMORY_BUDGET, TextIndexConfig, TextSplitMode, TextSplitWriter,
        };

        let config = TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: "default".to_string(),
            with_positions: true,
            stored: false,
        };
        let mut writer = TextSplitWriter::new(
            &config,
            DEFAULT_WRITER_MEMORY_BUDGET,
            TextSplitMode::Upsert,
        )
        .unwrap();
        for (id, text) in [(1u64, "apple apple"), (2u64, "banana bread")] {
            writer.add_document(id, text).unwrap();
        }
        writer.finish(store, prefix).await.unwrap()
    }

    async fn load_test_bundle(
        store: &Arc<dyn ObjectStore>,
        prefix: &str,
        entry: &TextSplitEntry,
    ) -> SplitBundle {
        let object_path = ObjectPath::from(format!("{prefix}/{}", entry.filename));
        let raw = store
            .get(&object_path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        SplitBundle::from_bytes(raw.to_vec()).unwrap()
    }

    /// Build one pending L2 fill in the global disk cache namespace and return
    /// it with the split's raw payload length.
    async fn test_pending_fill(
        store: &Arc<dyn ObjectStore>,
        prefix: &str,
    ) -> (PendingFill, u64) {
        let entry = write_test_split(store, prefix).await;
        let bundle = load_test_bundle(store, prefix, &entry).await;
        let payload_len = bundle.as_bytes().len() as u64;
        let disk_identity = cache::store_namespace(store).disk_identity();
        let key = text_split_cache_key(&disk_identity, prefix, &entry);
        let cache = index_disk::global();
        let cache_path = cache
            .path_for(TEXT_SPLIT_NAMESPACE, &key, "split")
            .expect("cache path");
        let _ = std::fs::remove_file(&cache_path);
        let _ = std::fs::remove_file(fill_lock_path(&cache_path));
        (
            PendingFill {
                bundle,
                cache_path,
                key,
            },
            payload_len,
        )
    }

    /// A fresh lock excludes other fillers; dropping the guard unlinks it, and
    /// a stale lock is taken over exactly once.
    #[test]
    fn fill_lock_is_exclusive_takes_over_stale_and_cleans_up_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let cache_path = dir.path().join("pending.filltest");
        let lock_path = fill_lock_path(&cache_path);
        assert_eq!(lock_path, dir.path().join("pending.lock.tmp"));

        let lock = acquire_fill_lock(&cache_path).expect("fresh lock must be acquirable");
        assert!(lock_path.exists(), "the acquired lock must exist on disk");
        assert!(
            matches!(acquire_fill_lock(&cache_path), Err(FillLockError::Busy(_))),
            "a fresh lock must exclude another filler"
        );
        assert!(lock_path.exists());
        drop(lock);
        assert!(!lock_path.exists(), "Drop must unlink the lock file");

        // Once released, the lock can be acquired again.
        let reacquired =
            acquire_fill_lock(&cache_path).expect("a released lock must be acquirable");
        drop(reacquired);
        assert!(!lock_path.exists());

        // A fresh lock held by another process must not be stolen.
        std::fs::write(&lock_path, b"other-process").unwrap();
        assert!(matches!(
            acquire_fill_lock(&cache_path),
            Err(FillLockError::Busy(_))
        ));
        assert!(lock_path.exists());

        // An abandoned lock (older than the stale bound) is taken over once.
        set_old_mtime(&lock_path, FILL_LOCK_STALE_AFTER + Duration::from_secs(1));
        let taken =
            acquire_fill_lock(&cache_path).expect("stale lock must be taken over");
        assert!(lock_path.exists());
        drop(taken);
        assert!(!lock_path.exists(), "a taken-over lock must be cleaned up");
    }

    /// An existing valid L2 file for this key is reused as-is: content and mtime
    /// stay untouched and the fill lock is cleaned up.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn existing_valid_cache_is_skipped_without_rewriting() {
        use object_store::memory::InMemory;

        let cache = index_disk::global();
        if !cache.enabled() {
            return;
        }
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = format!(
            "text_index/fill-existing/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let (fill, payload_len) = test_pending_fill(&store, &prefix).await;
        let key = fill.key.clone();
        let cache_path = fill.cache_path.clone();
        let lock_path = fill_lock_path(&cache_path);

        let expected_len = fill.bundle.write_cache_file(&cache_path, &key).unwrap();
        assert_eq!(expected_len, SplitBundle::cache_file_len(&key, payload_len));
        set_old_mtime(&cache_path, Duration::from_secs(3600));
        let before_content = std::fs::read(&cache_path).unwrap();
        let before_mtime = std::fs::metadata(&cache_path).unwrap().modified().unwrap();

        let filled = write_pending_fill(fill)
            .await
            .map_err(|failure| fill_failure_message(&failure))
            .expect("a valid existing cache file must be reused");
        assert_eq!(filled.path, cache_path);
        assert_eq!(filled.disposition, FillDisposition::Existing);
        assert_eq!(filled.total_bytes, expected_len);
        assert_eq!(
            std::fs::metadata(&cache_path).unwrap().modified().unwrap(),
            before_mtime,
            "an existing valid cache file must not be rewritten"
        );
        assert_eq!(
            std::fs::read(&cache_path).unwrap(),
            before_content,
            "existing cache content must be unchanged"
        );
        assert!(!lock_path.exists(), "the fill lock must be released");
        assert!(
            SplitBundle::from_cache_file(&cache_path, &key, payload_len).is_ok(),
            "the existing file must remain a valid cache entry"
        );

        let _ = std::fs::remove_file(&cache_path);
    }

    /// A corrupt file at our key is replaced atomically, leaving a valid cache
    /// container for this key and no stale lock behind.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn corrupt_cache_file_is_replaced_atomically() {
        use object_store::memory::InMemory;

        let cache = index_disk::global();
        if !cache.enabled() {
            return;
        }
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = format!(
            "text_index/fill-corrupt/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let (fill, payload_len) = test_pending_fill(&store, &prefix).await;
        let key = fill.key.clone();
        let cache_path = fill.cache_path.clone();
        let lock_path = fill_lock_path(&cache_path);
        std::fs::write(&cache_path, b"corrupt cache file").unwrap();

        let filled = write_pending_fill(fill)
            .await
            .map_err(|failure| fill_failure_message(&failure))
            .expect("a corrupt cache file must be replaced");
        let expected_len = SplitBundle::cache_file_len(&key, payload_len);
        assert_eq!(filled.disposition, FillDisposition::Written);
        assert_eq!(filled.path, cache_path);
        assert_eq!(filled.total_bytes, expected_len);
        assert!(!lock_path.exists(), "the fill lock must be released");
        assert_eq!(
            std::fs::metadata(&cache_path).unwrap().len(),
            expected_len,
            "the replaced cache file must have the exact container length"
        );
        let reopened = SplitBundle::from_cache_file(&cache_path, &key, payload_len)
            .expect("the replaced cache file must be valid");
        assert_eq!(reopened.num_docs(), 2);

        let _ = std::fs::remove_file(&cache_path);
    }

    /// A fresh fill lock held by another process makes the fill report Busy,
    /// return the pending bundle for a later retry, and leave both the peer
    /// lock and the cache path untouched.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn busy_fill_lock_keeps_pending_without_writing_cache() {
        use object_store::memory::InMemory;

        let cache = index_disk::global();
        if !cache.enabled() {
            return;
        }
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = format!(
            "text_index/fill-busy/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let (fill, _payload_len) = test_pending_fill(&store, &prefix).await;
        let cache_path = fill.cache_path.clone();
        let lock_path = fill_lock_path(&cache_path);
        std::fs::write(&lock_path, b"other-process").unwrap();

        let fill = match write_pending_fill(fill).await {
            Err(FillFailure::Busy(fill, reason)) => {
                assert!(
                    reason.contains("held by another process"),
                    "unexpected busy reason: {reason}"
                );
                fill
            }
            Err(FillFailure::Retry(_, reason)) => {
                panic!("a held fill lock must report Busy, got retry: {reason}")
            }
            Err(FillFailure::Fatal(reason)) => {
                panic!("a held fill lock must report Busy, got fatal: {reason}")
            }
            Ok(_) => panic!("a held fill lock must defer the fill"),
        };
        assert_eq!(fill.cache_path, cache_path);
        assert!(
            !cache_path.exists(),
            "a busy fill must not write the cache file"
        );
        assert!(
            lock_path.exists(),
            "a busy fill must not remove another process's lock"
        );

        // Releasing the peer lock lets the preserved pending bundle fill.
        std::fs::remove_file(&lock_path).unwrap();
        let filled = write_pending_fill(fill)
            .await
            .map_err(|failure| fill_failure_message(&failure))
            .expect("the preserved pending bundle must fill after the lock is free");
        assert_eq!(filled.disposition, FillDisposition::Written);
        assert!(cache_path.exists());
        assert!(
            !lock_path.exists(),
            "the acquired lock must be released after the fill"
        );

        let _ = std::fs::remove_file(&cache_path);
    }

    /// A valid cache file for a different key at the same hashed path is not
    /// corruption: the fill must report Busy and preserve the foreign file.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn foreign_key_cache_file_is_preserved_by_fill() {
        use object_store::memory::InMemory;

        let cache = index_disk::global();
        if !cache.enabled() {
            return;
        }
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = format!(
            "text_index/fill-foreign/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let (fill, payload_len) = test_pending_fill(&store, &prefix).await;
        let key = fill.key.clone();
        let cache_path = fill.cache_path.clone();
        let foreign_key = format!("{key}#foreign");
        let foreign_len = fill
            .bundle
            .write_cache_file(&cache_path, &foreign_key)
            .unwrap();
        let foreign_content = std::fs::read(&cache_path).unwrap();
        assert_eq!(foreign_content.len() as u64, foreign_len);

        let fill = match write_pending_fill(fill).await {
            Err(FillFailure::Busy(fill, reason)) => {
                assert!(
                    reason.contains("another cache key"),
                    "unexpected busy reason: {reason}"
                );
                fill
            }
            Err(FillFailure::Retry(_, reason)) => {
                panic!("a foreign key file must report Busy, got retry: {reason}")
            }
            Err(FillFailure::Fatal(reason)) => {
                panic!("a foreign key file must report Busy, got fatal: {reason}")
            }
            Ok(_) => panic!("a foreign key's file must not be reused or overwritten"),
        };
        assert_eq!(fill.cache_path, cache_path);
        assert_eq!(fill.key, key);
        assert_eq!(fill.bundle.as_bytes().len() as u64, payload_len);
        assert_eq!(
            std::fs::read(&cache_path).unwrap(),
            foreign_content,
            "another key's cache file must not be modified"
        );
        assert!(
            !fill_lock_path(&cache_path).exists(),
            "the fill lock must be released after the busy result"
        );

        let _ = std::fs::remove_file(&cache_path);
    }

    /// A busy fill keeps the pending bundle on the split entry so a later
    /// search access can retry, records the busy outcome, and the retry fills
    /// L2, records the written outcome and bytes, and invalidates only that
    /// split's keyed L1 entry.
    #[test]
    fn busy_fill_returns_pending_to_shard_and_records_fill_metrics() {
        use object_store::memory::InMemory;

        let cache = index_disk::global();
        if !cache.enabled() {
            return;
        }
        let recorder =
            metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let mut expected_bytes = 0u64;
        // The in-L1 assertions below are skipped when the L1 budget cannot hold
        // the view and the split; the recorder assertions must be skipped too.
        let active = std::cell::Cell::new(false);
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let prefix = format!(
                    "text_index/fill-busy-entry/body/b1/{}",
                    uuid::Uuid::new_v4().simple()
                );
                let entry = write_test_split(&store, &prefix).await;
                // The split entry only carries a pending fill while it is
                // resident in L1.  Skip the in-L1 assertions in an environment
                // whose L1 budget cannot hold the view and the split.
                let Some(l1_capacity) = cache::capacity_bytes() else {
                    return;
                };
                if l1_capacity
                    < SHARD_VIEW_BASE_ESTIMATE_BYTES
                        .saturating_add(entry.file_size)
                        .saturating_add(2 * SPLIT_ENTRY_FIXED_ESTIMATE_BYTES)
                {
                    return;
                }
                active.set(true);
                let disk_identity = cache::store_namespace(&store).disk_identity();
                let key = text_split_cache_key(&disk_identity, &prefix, &entry);
                let cache_path =
                    cache.path_for(TEXT_SPLIT_NAMESPACE, &key, "split").unwrap();
                expected_bytes = SplitBundle::cache_file_len(&key, entry.file_size);
                let lock_path = fill_lock_path(&cache_path);
                let _ = std::fs::remove_file(&cache_path);
                let _ = std::fs::remove_file(&lock_path);
                let resolved = ResolvedIndex {
                    kind: IndexKind::Text,
                    index_prefix: prefix.clone(),
                    commit_id: 77,
                    generation: 1,
                    version: 1,
                    header: Vec::new(),
                    segments: serde_json::to_value(vec![&entry]).unwrap(),
                    mutation_head: None,
                    mutation_records: 0,
                };
                let shard = open_cached_shard(&store, &resolved).await.unwrap();
                let namespace = cache::store_namespace(&store);
                let split_id = shard.splits[0].split_id.clone();
                let split_subkey = split_l1_subkey(resolved.commit_id, &split_id);
                let split_entry = cache::get_loaded_keyed::<CachedTextSplit>(
                    IndexKind::Text,
                    &prefix,
                    namespace.as_ref(),
                    &split_subkey,
                    resolved.commit_id,
                )
                .await
                .expect("the cold miss must cache the split entry in L1");
                let pending = split_entry
                    .pending_fill
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .take();
                let pending = pending.expect("the cold miss must defer one fill");

                // Another process wins the fill lock for this split.
                std::fs::write(&lock_path, b"peer").unwrap();
                fill_split_pending(
                    Arc::clone(&split_entry),
                    Arc::clone(&namespace),
                    prefix.clone(),
                    pending,
                )
                .await;
                assert!(
                    split_entry
                        .pending_fill
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .is_some(),
                    "a busy fill must keep the pending bundle for a later access"
                );
                assert!(!cache_path.exists(), "a busy fill must not write L2");
                assert!(lock_path.exists(), "the peer lock must survive");

                // Release the peer lock and retry the preserved pending fill.
                std::fs::remove_file(&lock_path).unwrap();
                let retry = split_entry
                    .pending_fill
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .take();
                let retry = retry.expect("the busy fill must keep the pending bundle");
                fill_split_pending(
                    Arc::clone(&split_entry),
                    Arc::clone(&namespace),
                    prefix.clone(),
                    retry,
                )
                .await;
                assert!(
                    cache_path.exists(),
                    "the retried fill must produce the L2 cache file"
                );
                assert!(
                    split_entry
                        .pending_fill
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .is_none(),
                    "a successful fill must clear the pending bundle"
                );
                assert!(
                    cache::get_loaded_keyed::<CachedTextSplit>(
                        IndexKind::Text,
                        &prefix,
                        namespace.as_ref(),
                        &split_subkey,
                        resolved.commit_id,
                    )
                    .await
                    .is_none(),
                    "a successful fill must invalidate the filled split's L1 entry"
                );
                assert!(
                    cache::get_loaded_keyed::<CachedTextShardView>(
                        IndexKind::Text,
                        &prefix,
                        namespace.as_ref(),
                        &view_l1_subkey(resolved.commit_id),
                        resolved.commit_id,
                    )
                    .await
                    .is_some(),
                    "a split fill must not invalidate the shard view entry"
                );

                cache.invalidate(&cache_path);
                cache::invalidate(IndexKind::Text, &prefix).await;
                let _ = std::fs::remove_file(&cache_path);
            });
        });
        if !active.get() {
            return;
        }
        let rendered = handle.render();
        assert!(
            rendered.contains("lakesoul_text_cache_fill_total{outcome=\"busy\"} 1"),
            "busy fill outcome missing in:\n{rendered}"
        );
        assert!(
            rendered.contains("lakesoul_text_cache_fill_total{outcome=\"written\"} 1"),
            "written fill outcome missing in:\n{rendered}"
        );
        assert!(
            rendered.contains(&format!(
                "lakesoul_text_cache_fill_bytes_total {expected_bytes}"
            )),
            "fill bytes metric missing for {expected_bytes} bytes in:\n{rendered}"
        );
    }

    /// L2 validation counts one miss when the cache file is absent and one hit
    /// once a valid file exists; both run on the same thread so a thread-local
    /// Prometheus recorder observes them.
    #[test]
    fn text_split_l2_cache_metrics_count_hits_and_misses() {
        use object_store::memory::InMemory;

        let cache = index_disk::global();
        if !cache.enabled() {
            return;
        }
        let recorder =
            metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let prefix = format!(
                    "text_index/l2-metrics/body/b1/{}",
                    uuid::Uuid::new_v4().simple()
                );
                let entry = write_test_split(&store, &prefix).await;
                let disk_identity = cache::store_namespace(&store).disk_identity();
                let key = text_split_cache_key(&disk_identity, &prefix, &entry);
                let cache_path =
                    cache.path_for(TEXT_SPLIT_NAMESPACE, &key, "split").unwrap();
                let _ = std::fs::remove_file(&cache_path);
                let _ = std::fs::remove_file(fill_lock_path(&cache_path));

                // Cold lookup: no cache file yet, so the split comes from L3
                // and defers its L2 fill.
                let (prepared, _heap, pending) =
                    open_split_cached(&store, &prefix, &disk_identity, &entry)
                        .await
                        .unwrap();
                assert!(prepared.contains_any_ids(&[1, 2]).unwrap());
                let pending = pending.expect("a cacheable split must defer its L2 fill");
                pending
                    .bundle
                    .write_cache_file(&pending.cache_path, &pending.key)
                    .unwrap();

                // Warm lookup: the valid cache file serves the split directly.
                let (prepared, _heap, pending) =
                    open_split_cached(&store, &prefix, &disk_identity, &entry)
                        .await
                        .unwrap();
                assert!(prepared.contains_any_ids(&[1, 2]).unwrap());
                assert!(pending.is_none(), "a valid L2 hit must not defer a fill");

                cache.invalidate(&cache_path);
                let _ = std::fs::remove_file(&cache_path);
            });
        });
        let rendered = handle.render();
        assert!(
            rendered.contains("lakesoul_text_split_cache_hits_total 1"),
            "exactly one L2 hit expected in:\n{rendered}"
        );
        assert!(
            rendered.contains("lakesoul_text_split_cache_misses_total 1"),
            "exactly one L2 miss expected in:\n{rendered}"
        );
    }

    /// A mapped (>1 MiB) L2 cache file is CRC-verified once per process before
    /// Tantivy opens it.  Corruption found there invalidates the cache file and
    /// refetches the split from object storage instead of leaving a broken L1
    /// entry behind.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn corrupt_mapped_l2_file_is_invalidated_and_refetched() {
        use lakesoul_text::{
            DEFAULT_WRITER_MEMORY_BUDGET, TextIndexConfig, TextSplitMode, TextSplitWriter,
        };
        use object_store::memory::InMemory;

        let cache = index_disk::global();
        if !cache.enabled() {
            return;
        }
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let config = TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: "default".to_string(),
            with_positions: true,
            stored: false,
        };
        let prefix = format!(
            "text_index/l2-mapped-corrupt/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let mut writer = TextSplitWriter::new(
            &config,
            DEFAULT_WRITER_MEMORY_BUDGET,
            TextSplitMode::Upsert,
        )
        .unwrap();
        for id in 0u64..12000 {
            let text = format!(
                "apple unique{id} alpha{id} beta{id} gamma{id} delta{id} epsilon{id} \
                 zeta{id} eta{id} theta{id} iota{id} kappa{id} lambda{id}"
            );
            writer.add_document(id, &text).unwrap();
        }
        let entry = writer.finish(&store, &prefix).await.unwrap();
        assert!(
            entry.file_size > 1024 * 1024,
            "test split must exceed the mapped-payload threshold, got {}",
            entry.file_size
        );
        let resolved = ResolvedIndex {
            kind: IndexKind::Text,
            index_prefix: prefix.clone(),
            commit_id: 1,
            generation: 1,
            version: 1,
            header: Vec::new(),
            segments: serde_json::to_value(vec![&entry]).unwrap(),
            mutation_head: None,
            mutation_records: 0,
        };
        let disk_identity = cache::store_namespace(&store).disk_identity();
        let key = text_split_cache_key(&disk_identity, &prefix, &entry);
        let cache_path = cache.path_for(TEXT_SPLIT_NAMESPACE, &key, "split").unwrap();
        let _ = std::fs::remove_file(&cache_path);
        let _ = std::fs::remove_file(fill_lock_path(&cache_path));

        let object_path = ObjectPath::from(format!("{prefix}/{}", entry.filename));
        let raw = store
            .get(&object_path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        SplitBundle::from_bytes(raw.to_vec())
            .unwrap()
            .write_cache_file(&cache_path, &key)
            .unwrap();
        let mut bytes = std::fs::read(&cache_path).unwrap();
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0xff;
        std::fs::write(&cache_path, &bytes).unwrap();

        let shard = open_cached_shard(&store, &resolved).await.unwrap();
        assert_eq!(shard.prepared.len(), 1);
        assert!(
            !cache_path.exists(),
            "a corrupt mapped L2 file must be invalidated before falling back to L3"
        );

        cache::invalidate(IndexKind::Text, &prefix).await;
        let _ = std::fs::remove_file(&cache_path);
    }

    /// Build one small split from `(primary key, text)` pairs.
    async fn write_split_docs(
        store: &Arc<dyn ObjectStore>,
        prefix: &str,
        docs: &[(u64, &str)],
    ) -> TextSplitEntry {
        use lakesoul_text::{
            DEFAULT_WRITER_MEMORY_BUDGET, TextIndexConfig, TextSplitMode, TextSplitWriter,
        };

        let config = TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: "default".to_string(),
            with_positions: true,
            stored: false,
        };
        let mut writer = TextSplitWriter::new(
            &config,
            DEFAULT_WRITER_MEMORY_BUDGET,
            TextSplitMode::Upsert,
        )
        .unwrap();
        for (id, text) in docs {
            writer.add_document(*id, text).unwrap();
        }
        writer.finish(store, prefix).await.unwrap()
    }

    /// Build several small immutable splits of one shard.
    async fn write_shard_splits(
        store: &Arc<dyn ObjectStore>,
        prefix: &str,
        split_docs: &[Vec<(u64, &str)>],
    ) -> Vec<TextSplitEntry> {
        let mut entries = Vec::with_capacity(split_docs.len());
        for docs in split_docs {
            entries.push(write_split_docs(store, prefix, docs).await);
        }
        entries
    }

    fn resolved_for(
        prefix: &str,
        commit_id: i64,
        entries: &[TextSplitEntry],
    ) -> ResolvedIndex {
        ResolvedIndex {
            kind: IndexKind::Text,
            index_prefix: prefix.to_string(),
            commit_id,
            generation: 1,
            version: 1,
            header: Vec::new(),
            segments: serde_json::to_value(entries).unwrap(),
            mutation_head: None,
            mutation_records: 0,
        }
    }

    fn test_placement(
        entries: &[TextSplitEntry],
        l1: &[usize],
        l2: &[usize],
    ) -> TextShardPlacement {
        let total_bytes: u64 = entries.iter().map(|entry| entry.file_size).sum();
        let covered_bytes: u64 = entries
            .iter()
            .enumerate()
            .filter(|(index, _)| l1.contains(index) || l2.contains(index))
            .map(|(_, entry)| entry.file_size)
            .sum();
        let covered_count = l1.len() + l2.len();
        let mode = if covered_count == 0 {
            TextShardPlacementMode::Bypass
        } else if covered_count == entries.len() {
            TextShardPlacementMode::Full
        } else {
            TextShardPlacementMode::Partial
        };
        let mut l1 = l1.to_vec();
        let mut l2 = l2.to_vec();
        l1.sort_unstable();
        l2.sort_unstable();
        TextShardPlacement {
            l1,
            l2,
            mode,
            covered_bytes,
            total_bytes,
        }
    }

    fn l2_cache_path_for(
        store: &Arc<dyn ObjectStore>,
        prefix: &str,
        entry: &TextSplitEntry,
    ) -> Option<PathBuf> {
        let cache = index_disk::global();
        let disk_identity = cache::store_namespace(store).disk_identity();
        let key = text_split_cache_key(&disk_identity, prefix, entry);
        cache.path_for(TEXT_SPLIT_NAMESPACE, &key, "split")
    }

    fn clear_l2_split_path(path: &Path) {
        index_disk::global().invalidate(path);
        let _ = std::fs::remove_file(fill_lock_path(path));
    }

    async fn l1_split_entry(
        store: &Arc<dyn ObjectStore>,
        prefix: &str,
        commit_id: i64,
        split_id: &str,
    ) -> Option<Arc<CachedTextSplit>> {
        let namespace = cache::store_namespace(store);
        let subkey = split_l1_subkey(commit_id, split_id);
        cache::get_loaded_keyed::<CachedTextSplit>(
            IndexKind::Text,
            prefix,
            namespace.as_ref(),
            &subkey,
            commit_id,
        )
        .await
    }

    async fn l1_view_entry(
        store: &Arc<dyn ObjectStore>,
        prefix: &str,
        commit_id: i64,
    ) -> Option<Arc<CachedTextShardView>> {
        let namespace = cache::store_namespace(store);
        let subkey = view_l1_subkey(commit_id);
        cache::get_loaded_keyed::<CachedTextShardView>(
            IndexKind::Text,
            prefix,
            namespace.as_ref(),
            &subkey,
            commit_id,
        )
        .await
    }

    /// Wait until a filled L2 cache file exists and is registered in the
    /// process-wide L2 LRU.
    async fn wait_for_l2_entry(path: &Path, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if path.exists() && index_disk::global().lookup(path).is_some() {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn wait_until_l1_split_absent(
        store: &Arc<dyn ObjectStore>,
        prefix: &str,
        commit_id: i64,
        split_id: &str,
        timeout: Duration,
    ) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if l1_split_entry(store, prefix, commit_id, split_id)
                .await
                .is_none()
            {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Open a shard under an explicit placement, count it as a logical search
    /// access, and run the given query.
    async fn search_placed(
        store: &Arc<dyn ObjectStore>,
        resolved: &ResolvedIndex,
        splits: Vec<TextSplitEntry>,
        placement: TextShardPlacement,
        query: &str,
        top_k: usize,
        lease_provider: Option<Arc<dyn IndexLeaseProvider>>,
    ) -> IoResult<Vec<Candidate>> {
        let entry = open_cached_shard_placed(
            store,
            resolved,
            lease_provider,
            true,
            splits,
            placement,
        )
        .await?;
        search_opened_shard(resolved, entry, query, top_k, None, None, None).await
    }

    fn assert_same_hits(expected: &[Candidate], actual: &[Candidate]) {
        assert_eq!(expected.len(), actual.len(), "hit count differs");
        for (expected, actual) in expected.iter().zip(actual) {
            assert_eq!(expected.id, actual.id, "hit order differs");
            let expected_score = expected.score.expect("expected score");
            let actual_score = actual.score.expect("actual score");
            assert!(
                (expected_score - actual_score).abs() < 1e-6,
                "score differs for id {}: {expected_score} vs {actual_score}",
                expected.id
            );
        }
    }

    fn l1_capacity_holds(entries: &[TextSplitEntry]) -> bool {
        let Some(capacity) = cache::capacity_bytes() else {
            return false;
        };
        let needed = entries.iter().fold(
            SHARD_VIEW_BASE_ESTIMATE_BYTES
                .saturating_add(8 * SPLIT_ENTRY_FIXED_ESTIMATE_BYTES),
            |total, entry| total.saturating_add(entry.file_size),
        );
        capacity >= needed
    }

    /// A pinned placement (`P` = split 0, `U` = splits 1 and 2, no L2 split):
    /// the pinned split is served from L1 on repeated queries, uncached splits
    /// are read from L3 every time without entering L1, and no 2Q fill or L2
    /// write is triggered.
    #[test]
    fn pinned_splits_hit_l1_while_uncached_splits_read_l3_every_query() {
        use object_store::memory::InMemory;

        let recorder =
            metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let prefix = format!(
                    "text_index/placement-pinned/body/b1/{}",
                    uuid::Uuid::new_v4().simple()
                );
                let split_docs = vec![
                    vec![(1u64, "apple one"), (2, "banana two")],
                    vec![(3u64, "apple three"), (4, "cherry four")],
                    vec![(5u64, "apple five"), (6, "date six")],
                ];
                let entries = write_shard_splits(&store, &prefix, &split_docs).await;
                if !l1_capacity_holds(&entries) {
                    return;
                }
                let resolved = resolved_for(&prefix, 11, &entries);
                let placement = test_placement(&entries, &[0], &[]);
                assert_eq!(placement.mode, TextShardPlacementMode::Partial);
                let calls = Arc::new(AtomicUsize::new(0));
                let provider: Arc<dyn IndexLeaseProvider> = Arc::new(
                    CountingLeaseProvider {
                        calls: Arc::clone(&calls),
                    },
                );

                let first = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert_eq!(first.len(), 3);

                let second = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 2);
                assert_same_hits(&first, &second);

                let third = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 3);
                assert_same_hits(&first, &third);

                let view = l1_view_entry(&store, &prefix, 11)
                    .await
                    .expect("the shard view must be cached in L1");
                assert!(
                    view.memory_bytes() >= SHARD_VIEW_BASE_ESTIMATE_BYTES as usize,
                    "view accounting must include the base estimate"
                );
                let pinned = l1_split_entry(&store, &prefix, 11, &entries[0].split_id)
                    .await
                    .expect("the pinned split must stay in L1");
                assert!(
                    pinned.memory_bytes() >= entries[0].file_size as usize,
                    "heap split accounting must charge the payload"
                );
                assert!(pinned.l1_cacheable);
                for entry in &entries[1..] {
                    assert!(
                        l1_split_entry(&store, &prefix, 11, &entry.split_id)
                            .await
                            .is_none(),
                        "uncached split {} must not enter L1",
                        entry.split_id
                    );
                }
                for entry in &entries {
                    if let Some(path) = l2_cache_path_for(&store, &prefix, entry) {
                        assert!(
                            !path.exists(),
                            "P/U splits must not be written to L2"
                        );
                    }
                }
                let rendered = handle.render();
                assert!(
                    rendered.contains(
                        "lakesoul_index_cache_misses_by_kind_total{kind=\"text\"} 2"
                    ),
                    "expected one view and one pinned split miss in:\n{rendered}"
                );
                assert!(
                    rendered.contains(
                        "lakesoul_index_cache_hits_by_kind_total{kind=\"text\"} 4"
                    ),
                    "expected repeated queries to hit the view and pinned split in:\n{rendered}"
                );
                cache::invalidate(IndexKind::Text, &prefix).await;
            });
        });
    }

    /// A hybrid placement (`P` = split 0, `S` = split 1, `U` = split 2):
    /// the S split is read from L3 until its 2Q fill completes, after which it
    /// is reopened from L2 and enters L1; the pinned split and the shard view
    /// stay resident across the fill.
    #[test]
    fn hybrid_placement_fills_l2_splits_without_displacing_pinned_splits() {
        use object_store::memory::InMemory;

        if !index_disk::global().enabled() {
            return;
        }
        let recorder =
            metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let prefix = format!(
                    "text_index/placement-hybrid/body/b1/{}",
                    uuid::Uuid::new_v4().simple()
                );
                let split_docs = vec![
                    vec![(1u64, "apple one"), (2, "banana two")],
                    vec![(3u64, "apple three"), (4, "cherry four")],
                    vec![(5u64, "apple five"), (6, "date six")],
                ];
                let entries = write_shard_splits(&store, &prefix, &split_docs).await;
                if !l1_capacity_holds(&entries) {
                    return;
                }
                let resolved = resolved_for(&prefix, 21, &entries);
                let placement = test_placement(&entries, &[0], &[1]);
                assert_eq!(placement.mode, TextShardPlacementMode::Partial);
                let paths: Vec<PathBuf> = entries
                    .iter()
                    .map(|entry| {
                        l2_cache_path_for(&store, &prefix, entry)
                            .expect("L2 cache path")
                    })
                    .collect();
                for path in &paths {
                    clear_l2_split_path(path);
                }
                let calls = Arc::new(AtomicUsize::new(0));
                let provider: Arc<dyn IndexLeaseProvider> = Arc::new(
                    CountingLeaseProvider {
                        calls: Arc::clone(&calls),
                    },
                );

                let first = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert_eq!(first.len(), 3);
                assert!(l1_split_entry(&store, &prefix, 21, &entries[0].split_id)
                    .await
                    .is_some());
                assert!(l1_split_entry(&store, &prefix, 21, &entries[1].split_id)
                    .await
                    .is_none());
                assert!(l1_split_entry(&store, &prefix, 21, &entries[2].split_id)
                    .await
                    .is_none());
                for path in &paths {
                    assert!(!path.exists(), "first access must not fill L2");
                }

                let second = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 2);
                assert_same_hits(&first, &second);
                assert!(
                    wait_for_l2_entry(&paths[1], Duration::from_secs(10)).await,
                    "the second access must asynchronously fill the S split"
                );
                // The U split never gets an L2 file.
                assert!(!paths[2].exists());

                let third = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 3);
                assert_same_hits(&first, &third);

                let reopened = l1_split_entry(&store, &prefix, 21, &entries[1].split_id)
                    .await
                    .expect("the S split must be reopened from L2 into L1");
                assert!(reopened.l1_cacheable);
                assert!(
                    reopened
                        .pending_fill
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .is_none(),
                    "an L2-backed split entry has no pending fill"
                );
                assert!(
                    l1_split_entry(&store, &prefix, 21, &entries[0].split_id)
                        .await
                        .is_some(),
                    "the pinned split must not be evicted by the S split"
                );
                assert!(
                    l1_split_entry(&store, &prefix, 21, &entries[2].split_id)
                        .await
                        .is_none(),
                    "the U split must never enter L1"
                );

                let fourth = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 4);
                assert_same_hits(&first, &fourth);

                let rendered = handle.render();
                assert!(
                    rendered.contains(
                        "lakesoul_index_cache_hits_by_kind_total{kind=\"text\"} 7"
                    ),
                    "expected view + pinned + S hits across queries in:\n{rendered}"
                );
                assert!(
                    rendered.contains(
                        "lakesoul_index_cache_misses_by_kind_total{kind=\"text\"} 3"
                    ),
                    "expected view, pinned and S reload misses in:\n{rendered}"
                );
                assert!(
                    rendered.contains("lakesoul_text_split_cache_hits_total 1"),
                    "expected exactly one L2 hit when the S split is reopened in:\n{rendered}"
                );
                assert!(
                    rendered.contains("lakesoul_text_split_cache_misses_total 2"),
                    "expected two L2 misses before the S split is filled in:\n{rendered}"
                );
                cache::invalidate(IndexKind::Text, &prefix).await;
                for path in &paths {
                    clear_l2_split_path(path);
                }
            });
        });
    }

    /// A full L2 placement (`S` = both splits, no pinned split): the first
    /// access stores heap entries in L1, the second access triggers one fill per
    /// split, each fill invalidates only its own split's keyed L1 entry, and
    /// the next query reopens the split from L2.
    #[test]
    fn l2_full_placement_invalidates_each_split_and_reopens_from_l2() {
        use object_store::memory::InMemory;

        if !index_disk::global().enabled() {
            return;
        }
        let recorder =
            metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let prefix = format!(
                    "text_index/placement-l2-full/body/b1/{}",
                    uuid::Uuid::new_v4().simple()
                );
                let split_docs = vec![
                    vec![(1u64, "apple one"), (2, "banana two")],
                    vec![(3u64, "apple three"), (4, "cherry four")],
                ];
                let entries = write_shard_splits(&store, &prefix, &split_docs).await;
                if !l1_capacity_holds(&entries) {
                    return;
                }
                let resolved = resolved_for(&prefix, 31, &entries);
                let placement = test_placement(&entries, &[], &[0, 1]);
                assert_eq!(placement.mode, TextShardPlacementMode::Full);
                let paths: Vec<PathBuf> = entries
                    .iter()
                    .map(|entry| {
                        l2_cache_path_for(&store, &prefix, entry)
                            .expect("L2 cache path")
                    })
                    .collect();
                for path in &paths {
                    clear_l2_split_path(path);
                }
                let calls = Arc::new(AtomicUsize::new(0));
                let provider: Arc<dyn IndexLeaseProvider> = Arc::new(
                    CountingLeaseProvider {
                        calls: Arc::clone(&calls),
                    },
                );

                let first = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert_eq!(first.len(), 2);
                for entry in &entries {
                    let split = l1_split_entry(&store, &prefix, 31, &entry.split_id)
                        .await
                        .expect("the cold miss must cache the heap split in L1");
                    assert!(
                        split
                            .pending_fill
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .is_some(),
                        "the cold miss must defer a fill"
                    );
                }

                let second = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(
                    calls.load(Ordering::SeqCst),
                    1,
                    "the second access is an all-L1 hit and must not lease"
                );
                assert_same_hits(&first, &second);

                for path in &paths {
                    assert!(
                        wait_for_l2_entry(path, Duration::from_secs(10)).await,
                        "the second access must fill every S split"
                    );
                }
                for entry in &entries {
                    assert!(
                        wait_until_l1_split_absent(
                            &store,
                            &prefix,
                            31,
                            &entry.split_id,
                            Duration::from_secs(10),
                        )
                        .await,
                        "a successful fill must invalidate this split's L1 entry"
                    );
                }
                assert!(
                    l1_view_entry(&store, &prefix, 31).await.is_some(),
                    "a split fill must not invalidate the shard view"
                );

                let third = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(
                    calls.load(Ordering::SeqCst),
                    2,
                    "reopening split L2 files takes one shared read lease"
                );
                assert_same_hits(&first, &third);
                for entry in &entries {
                    let reopened = l1_split_entry(&store, &prefix, 31, &entry.split_id)
                        .await
                        .expect("the split must be reopened from L2 into L1");
                    assert!(reopened.l1_cacheable);
                    assert!(
                        reopened
                            .pending_fill
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .is_none()
                    );
                }

                let fourth = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 2);
                assert_same_hits(&first, &fourth);

                let rendered = handle.render();
                assert!(
                    rendered.contains(
                        "lakesoul_index_cache_hits_by_kind_total{kind=\"text\"} 7"
                    ),
                    "expected view + split L1 hits across queries in:\n{rendered}"
                );
                assert!(
                    rendered.contains(
                        "lakesoul_index_cache_misses_by_kind_total{kind=\"text\"} 5"
                    ),
                    "expected cold view/split misses plus two post-fill split reloads in:\n{rendered}"
                );
                assert!(
                    rendered.contains("lakesoul_text_split_cache_hits_total 2"),
                    "expected both splits to reopen from L2 in:\n{rendered}"
                );
                assert!(
                    rendered.contains("lakesoul_text_split_cache_misses_total 2"),
                    "expected one cold L2 miss per split in:\n{rendered}"
                );
                cache::invalidate(IndexKind::Text, &prefix).await;
                for path in &paths {
                    clear_l2_split_path(path);
                }
            });
        });
    }

    /// A bypass placement (`P` = `S` = empty): no L1/L2 lookup, insert or fill
    /// happens, but the cache-off lease contract (one lease per query) is kept.
    #[test]
    fn bypass_placement_skips_all_cache_tiers_and_keeps_lease() {
        use object_store::memory::InMemory;

        let recorder =
            metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let prefix = format!(
                    "text_index/placement-bypass/body/b1/{}",
                    uuid::Uuid::new_v4().simple()
                );
                let split_docs = vec![
                    vec![(1u64, "apple one"), (2, "banana two")],
                    vec![(3u64, "apple three"), (4, "cherry four")],
                ];
                let entries = write_shard_splits(&store, &prefix, &split_docs).await;
                let resolved = resolved_for(&prefix, 41, &entries);
                let placement = test_placement(&entries, &[], &[]);
                assert_eq!(placement.mode, TextShardPlacementMode::Bypass);
                let calls = Arc::new(AtomicUsize::new(0));
                let provider: Arc<dyn IndexLeaseProvider> =
                    Arc::new(CountingLeaseProvider {
                        calls: Arc::clone(&calls),
                    });

                let first = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert_eq!(first.len(), 2);

                let second = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 2);
                assert_same_hits(&first, &second);

                assert!(l1_view_entry(&store, &prefix, 41).await.is_none());
                for entry in &entries {
                    assert!(
                        l1_split_entry(&store, &prefix, 41, &entry.split_id)
                            .await
                            .is_none(),
                        "bypass must not insert split entries into L1"
                    );
                    if let Some(path) = l2_cache_path_for(&store, &prefix, entry) {
                        assert!(!path.exists(), "bypass must not write L2 files");
                    }
                }
            });
        });
        let rendered = handle.render();
        for metric in [
            "lakesoul_index_cache_hits_total",
            "lakesoul_index_cache_misses_total",
            "lakesoul_index_cache_hits_by_kind_total",
            "lakesoul_index_cache_misses_by_kind_total",
            "lakesoul_text_cache_fill_total",
            "lakesoul_text_split_cache_hits_total",
            "lakesoul_text_split_cache_misses_total",
        ] {
            assert!(
                !rendered.contains(metric),
                "bypass must not record {metric} in:\n{rendered}"
            );
        }
    }

    /// A hybrid placement (`P` = split 0, `S` = split 1) whose S L2 file is
    /// corrupt: the L2 fallback loads from L3 with a pending fill and must not
    /// insert that heap entry into L1 while split 0 is pinned.  The corrupt
    /// file is replaced, the second access fills L2, and the next query reopens
    /// the split from L2.
    #[test]
    fn hybrid_corrupt_l2_fallback_never_enters_l1() {
        use object_store::memory::InMemory;

        if !index_disk::global().enabled() {
            return;
        }
        let recorder =
            metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let prefix = format!(
                    "text_index/placement-hybrid-corrupt/body/b1/{}",
                    uuid::Uuid::new_v4().simple()
                );
                let split_docs = vec![
                    vec![(1u64, "apple one"), (2, "banana two")],
                    vec![(3u64, "apple three"), (4, "cherry four")],
                ];
                let entries = write_shard_splits(&store, &prefix, &split_docs).await;
                if !l1_capacity_holds(&entries) {
                    return;
                }
                let resolved = resolved_for(&prefix, 51, &entries);
                let placement = test_placement(&entries, &[0], &[1]);
                assert_eq!(placement.mode, TextShardPlacementMode::Full);
                let paths: Vec<PathBuf> = entries
                    .iter()
                    .map(|entry| {
                        l2_cache_path_for(&store, &prefix, entry)
                            .expect("L2 cache path")
                    })
                    .collect();
                for path in &paths {
                    clear_l2_split_path(path);
                }
                std::fs::write(&paths[1], b"corrupt cache file").unwrap();
                let calls = Arc::new(AtomicUsize::new(0));
                let provider: Arc<dyn IndexLeaseProvider> = Arc::new(
                    CountingLeaseProvider {
                        calls: Arc::clone(&calls),
                    },
                );

                let first = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert_eq!(first.len(), 2);
                assert!(
                    !paths[1].exists(),
                    "the corrupt L2 file must be invalidated before the L3 fallback"
                );
                assert!(
                    l1_split_entry(&store, &prefix, 51, &entries[1].split_id)
                        .await
                        .is_none(),
                    "an L3 fallback of an S split must not enter L1 while P is pinned"
                );
                assert!(
                    l1_split_entry(&store, &prefix, 51, &entries[0].split_id)
                        .await
                        .is_some(),
                    "the pinned split must stay in L1"
                );

                let second = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 2);
                assert_same_hits(&first, &second);
                assert!(
                    wait_for_l2_entry(&paths[1], Duration::from_secs(10)).await,
                    "the second access must refill the S split after the corrupt fallback"
                );

                let third = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 3);
                assert_same_hits(&first, &third);
                let reopened = l1_split_entry(&store, &prefix, 51, &entries[1].split_id)
                    .await
                    .expect("the repaired L2 split must reopen into L1");
                assert!(reopened.l1_cacheable);
                assert!(
                    reopened
                        .pending_fill
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .is_none()
                );
                assert!(
                    l1_split_entry(&store, &prefix, 51, &entries[0].split_id)
                        .await
                        .is_some(),
                    "the pinned split must survive the S fill and reopen"
                );

                let fourth = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    Some(Arc::clone(&provider)),
                )
                .await
                .unwrap();
                assert_eq!(
                    calls.load(Ordering::SeqCst),
                    3,
                    "an all-L1-hit query must not acquire another lease"
                );
                assert_same_hits(&first, &fourth);

                let rendered = handle.render();
                assert!(
                    rendered.contains(
                        "lakesoul_index_cache_hits_by_kind_total{kind=\"text\"} 7"
                    ),
                    "expected view + pinned + repaired S hits in:\n{rendered}"
                );
                assert!(
                    rendered.contains(
                        "lakesoul_index_cache_misses_by_kind_total{kind=\"text\"} 4"
                    ),
                    "expected view, pinned, corrupt S fallback and S reopen misses in:\n{rendered}"
                );
                assert!(
                    rendered.contains("lakesoul_text_split_cache_hits_total 1"),
                    "expected one L2 hit after the repaired file is reopened in:\n{rendered}"
                );
                assert!(
                    rendered.contains("lakesoul_text_split_cache_misses_total 2"),
                    "expected the corrupt lookup and the missing-file lookup to count as misses in:\n{rendered}"
                );
                cache::invalidate(IndexKind::Text, &prefix).await;
                for path in &paths {
                    clear_l2_split_path(path);
                }
            });
        });
    }

    /// U/P/S mixed placements must return exactly the same hits and scores as
    /// reading every split directly from L3.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mixed_placement_search_matches_direct_search() {
        use object_store::memory::InMemory;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let baseline = search_variant(&store, "bypass", &[], &[]).await;
        assert!(!baseline.is_empty());
        let pinned = search_variant(&store, "pinned", &[0], &[]).await;
        assert_same_hits(&baseline, &pinned);
        let hybrid = search_variant(&store, "hybrid", &[0], &[1]).await;
        assert_same_hits(&baseline, &hybrid);

        // The production placement path must agree with the explicit ones.
        let prefix = format!(
            "text_index/placement-parity-production/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let split_docs = parity_split_docs();
        let entries = write_shard_splits(&store, &prefix, &split_docs).await;
        let resolved = resolved_for(&prefix, 61, &entries);
        let production = search_resolved_shard_with(&store, &resolved, "apple", 10, None)
            .await
            .unwrap();
        assert_same_hits(&baseline, &production);
        cache::invalidate(IndexKind::Text, &prefix).await;
        for entry in &entries {
            if let Some(path) = l2_cache_path_for(&store, &prefix, entry) {
                clear_l2_split_path(&path);
            }
        }
    }

    fn parity_split_docs() -> Vec<Vec<(u64, &'static str)>> {
        vec![
            vec![(1u64, "apple one"), (2, "banana two")],
            vec![(3u64, "apple three"), (4, "cherry four")],
            vec![(5u64, "apple five"), (6, "date six")],
        ]
    }

    async fn search_variant(
        store: &Arc<dyn ObjectStore>,
        tag: &str,
        l1: &[usize],
        l2: &[usize],
    ) -> Vec<Candidate> {
        let prefix = format!(
            "text_index/placement-parity-{tag}/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let entries = write_shard_splits(store, &prefix, &parity_split_docs()).await;
        let resolved = resolved_for(&prefix, 61, &entries);
        let placement = test_placement(&entries, l1, l2);
        let hits = search_placed(
            store,
            &resolved,
            entries.clone(),
            placement,
            "apple",
            10,
            None,
        )
        .await
        .unwrap();
        cache::invalidate(IndexKind::Text, &prefix).await;
        for entry in &entries {
            if let Some(path) = l2_cache_path_for(store, &prefix, entry) {
                clear_l2_split_path(&path);
            }
        }
        hits
    }

    /// After a fill of a >1 MiB split, the next query reopens it from the L2
    /// file as a mapped entry whose L1 footprint drops below the split size.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn l2_fill_reopens_mapped_split_on_next_query() {
        use lakesoul_text::{
            DEFAULT_WRITER_MEMORY_BUDGET, TextIndexConfig, TextSplitMode, TextSplitWriter,
        };
        use object_store::memory::InMemory;

        if !index_disk::global().enabled() {
            return;
        }
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let config = TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: "default".to_string(),
            with_positions: true,
            stored: false,
        };
        let prefix = format!(
            "text_index/placement-mmap/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let mut writer = TextSplitWriter::new(
            &config,
            DEFAULT_WRITER_MEMORY_BUDGET,
            TextSplitMode::Upsert,
        )
        .unwrap();
        for id in 0u64..12000 {
            let text = format!(
                "apple unique{id} alpha{id} beta{id} gamma{id} delta{id} epsilon{id} \
                 zeta{id} eta{id} theta{id} iota{id} kappa{id} lambda{id}"
            );
            writer.add_document(id, &text).unwrap();
        }
        let entry = writer.finish(&store, &prefix).await.unwrap();
        assert!(
            entry.file_size > 1024 * 1024,
            "test split must exceed the mapped-payload threshold, got {}",
            entry.file_size
        );
        if !l1_capacity_holds(std::slice::from_ref(&entry)) {
            return;
        }
        let resolved = resolved_for(&prefix, 71, std::slice::from_ref(&entry));
        let path = l2_cache_path_for(&store, &prefix, &entry).expect("L2 cache path");
        clear_l2_split_path(&path);

        // First search: cold L3 load, heap entry cached in L1 with a pending
        // fill; no L2 file yet.
        let first_shard = open_cached_shard_search(&store, &resolved, None)
            .await
            .unwrap();
        let first_hits =
            search_opened_shard(&resolved, first_shard, "apple", 10, None, None, None)
                .await
                .unwrap();
        let heap_entry = l1_split_entry(&store, &prefix, 71, &entry.split_id)
            .await
            .expect("the cold split must be cached in L1");
        assert!(
            heap_entry.memory_bytes() >= entry.file_size as usize,
            "heap-backed split accounting must include the payload"
        );
        assert!(
            heap_entry
                .pending_fill
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_some(),
            "the cold split must defer its L2 fill"
        );
        assert!(!path.exists(), "the first search must not write L2");

        // Second search: L1 hit and 2Q fill, after which the split entry is
        // invalidated so the next query reopens it from L2.
        let second_shard = open_cached_shard_search(&store, &resolved, None)
            .await
            .unwrap();
        assert_eq!(second_shard.prepared.len(), 1);
        assert!(
            wait_for_l2_entry(&path, Duration::from_secs(10)).await,
            "the second search must fill the L2 cache file"
        );
        assert!(
            wait_until_l1_split_absent(
                &store,
                &prefix,
                71,
                &entry.split_id,
                Duration::from_secs(10),
            )
            .await,
            "the filled split's heap entry must be invalidated"
        );

        // Third search: reopened from L2 as a mapped entry with a much smaller
        // L1 footprint, and identical hits.
        let third_shard = open_cached_shard_search(&store, &resolved, None)
            .await
            .unwrap();
        let third_hits =
            search_opened_shard(&resolved, third_shard, "apple", 10, None, None, None)
                .await
                .unwrap();
        assert_same_hits(&first_hits, &third_hits);
        let reopened = l1_split_entry(&store, &prefix, 71, &entry.split_id)
            .await
            .expect("the split must be reopened from L2 into L1");
        assert!(
            reopened.memory_bytes() < entry.file_size as usize,
            "mapped L2 entry accounting ({}) must not charge the payload ({})",
            reopened.memory_bytes(),
            entry.file_size
        );
        assert!(reopened.l1_cacheable);
        assert!(
            reopened
                .pending_fill
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_none()
        );

        cache::invalidate(IndexKind::Text, &prefix).await;
        clear_l2_split_path(&path);
    }

    /// A failed split load must fail the query instead of returning the hits of
    /// the splits that did load.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn corrupt_split_fails_whole_query_instead_of_partial_results() {
        use object_store::memory::InMemory;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = format!(
            "text_index/placement-failure/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let split_docs = vec![
            vec![(1u64, "apple one"), (2, "banana two")],
            vec![(3u64, "apple three"), (4, "cherry four")],
        ];
        let entries = write_shard_splits(&store, &prefix, &split_docs).await;
        let mut broken_entries = entries.clone();
        broken_entries[1].filename =
            format!("missing-{}.split", uuid::Uuid::new_v4().simple());

        // Production placement (the failed split is a normal L2-candidate S
        // split on a cold open).
        let resolved = resolved_for(&prefix, 81, &broken_entries);
        let result =
            search_resolved_shard_with(&store, &resolved, "apple", 10, None).await;
        assert!(
            result.is_err(),
            "a missing split must fail the query, got {result:?}"
        );

        // Explicit P/U placement: the pinned split might have loaded, but the
        // failed U split must still fail the whole query.
        let resolved = resolved_for(&prefix, 82, &broken_entries);
        let placement = test_placement(&broken_entries, &[0], &[]);
        let result = search_placed(
            &store,
            &resolved,
            broken_entries.clone(),
            placement,
            "apple",
            10,
            None,
        )
        .await;
        assert!(
            result.is_err(),
            "a failed split must not yield partial results, got {result:?}"
        );

        cache::invalidate(IndexKind::Text, &prefix).await;
        for entry in &entries {
            if let Some(path) = l2_cache_path_for(&store, &prefix, entry) {
                clear_l2_split_path(&path);
            }
        }
    }

    fn synthetic_split(index: usize, bytes: u64) -> TextSplitEntry {
        TextSplitEntry {
            split_id: format!("split-{index:02}"),
            filename: format!("split-{index:02}.split"),
            num_docs: 1,
            file_size: bytes,
            format_version: 1,
            ..TextSplitEntry::default()
        }
    }

    /// The deterministic placement plan respects the L1/L2 budgets: zero
    /// budgets bypass, L1-only pins the largest fitting subset, L2 is filled
    /// before L1, and a partial placement below the coverage threshold bypasses.
    #[test]
    fn placement_plan_is_deterministic_across_l1_and_l2_budgets() {
        let prefix = "text_index/placement-plan/body/b1/plan";
        let identity = "v1|placement-plan-test";

        let three: Vec<TextSplitEntry> = [1000u64, 2000, 3000]
            .into_iter()
            .enumerate()
            .map(|(index, bytes)| synthetic_split(index, bytes))
            .collect();
        let total: u64 = three.iter().map(|entry| entry.file_size).sum();
        let view_estimate = SHARD_VIEW_BASE_ESTIMATE_BYTES + (three.len() as u64) * 256;

        // No budget can hold the shard: bypass with no placement.
        for (l1, l2) in [(None, 0u64), (Some(0), 0), (Some(100), 0)] {
            let plan = plan_shard_placement(&three, prefix, identity, l1, l2);
            assert_eq!(plan.mode, TextShardPlacementMode::Bypass);
            assert!(plan.l1.is_empty() && plan.l2.is_empty());
            assert_eq!(plan.total_bytes, total);
            assert_eq!(plan.covered_bytes, 0);
        }

        // L1-only: only the largest split fits, so P pins it and the rest are U.
        let four: Vec<TextSplitEntry> = [1000u64, 2000, 3000, 4000]
            .into_iter()
            .enumerate()
            .map(|(index, bytes)| synthetic_split(index, bytes))
            .collect();
        let four_view = SHARD_VIEW_BASE_ESTIMATE_BYTES + (four.len() as u64) * 256;
        let l1_capacity = four_view + SPLIT_ENTRY_FIXED_ESTIMATE_BYTES + 4000;
        let plan = plan_shard_placement(&four, prefix, identity, Some(l1_capacity), 0);
        assert_eq!(plan.mode, TextShardPlacementMode::Partial);
        assert_eq!(plan.l1, vec![3]);
        assert!(plan.l2.is_empty());
        assert_eq!(plan.uncached(four.len()), vec![0, 1, 2]);
        assert_eq!(plan.covered_bytes, 4000);
        let again = plan_shard_placement(&four, prefix, identity, Some(l1_capacity), 0);
        assert_eq!(plan, again, "placement must be deterministic");

        // One covered split out of ten is below the minimum coverage: bypass.
        let ten: Vec<TextSplitEntry> =
            (0..10).map(|index| synthetic_split(index, 1000)).collect();
        let ten_view = SHARD_VIEW_BASE_ESTIMATE_BYTES + (ten.len() as u64) * 256;
        let tiny_l1 = ten_view + SPLIT_ENTRY_FIXED_ESTIMATE_BYTES + 1000;
        let plan = plan_shard_placement(&ten, prefix, identity, Some(tiny_l1), 0);
        assert_eq!(plan.mode, TextShardPlacementMode::Bypass);
        assert!(plan.l1.is_empty() && plan.l2.is_empty());

        // The remaining cases require the process-wide L2 cache to be enabled
        // so that split cache files are L2-eligible.
        if !index_disk::global().enabled() {
            return;
        }

        // L2 can cover every split: full L2 placement, nothing pinned.
        let l2_total: u64 = three
            .iter()
            .map(|entry| {
                let key = text_split_cache_key(identity, prefix, entry);
                SplitBundle::cache_file_len(&key, entry.file_size)
            })
            .sum();
        let plan = plan_shard_placement(&three, prefix, identity, None, l2_total);
        assert_eq!(plan.mode, TextShardPlacementMode::Full);
        assert_eq!(plan.l2, vec![0, 1, 2]);
        assert!(plan.l1.is_empty());
        assert_eq!(plan.covered_bytes, total);

        // Hybrid: L2 takes the largest split; L1 pins the remaining splits.
        let largest_key = text_split_cache_key(identity, prefix, &three[2]);
        let l2_largest = SplitBundle::cache_file_len(&largest_key, three[2].file_size);
        let l1_hybrid = view_estimate
            + SPLIT_ENTRY_FIXED_ESTIMATE_BYTES
            + (three[1].file_size + SPLIT_ENTRY_FIXED_ESTIMATE_BYTES)
            + (three[0].file_size + SPLIT_ENTRY_FIXED_ESTIMATE_BYTES);
        let plan =
            plan_shard_placement(&three, prefix, identity, Some(l1_hybrid), l2_largest);
        assert_eq!(plan.mode, TextShardPlacementMode::Full);
        assert_eq!(plan.l2, vec![2]);
        assert_eq!(plan.l1, vec![0, 1]);
        assert!(
            plan.l1.iter().all(|index| !plan.l2.contains(index)),
            "P and S must be disjoint"
        );
        let again =
            plan_shard_placement(&three, prefix, identity, Some(l1_hybrid), l2_largest);
        assert_eq!(plan, again, "hybrid placement must be deterministic");
    }

    /// Every deterministic assignment of splits to pinned (L1), L2-cached and
    /// uncached must return exactly the same hits and scores as reading every
    /// split directly from L3, before and after 2Q fills.
    ///
    /// Three splits are assigned independently to U, P and S (27 placements),
    /// covering bypass, L1-full, L2-full, hybrid and partial combinations.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn every_l1_l2_uncached_placement_matches_direct_search() {
        use object_store::memory::InMemory;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let baseline =
            search_variant(&store, "placement-matrix-baseline", &[], &[]).await;
        let l2_enabled = index_disk::global().enabled();
        let docs = parity_split_docs();
        assert_eq!(docs.len(), 3);

        for code in 0..27u32 {
            let mut value = code;
            let mut l1 = Vec::new();
            let mut l2 = Vec::new();
            for index in 0..3 {
                match value % 3 {
                    0 => {}
                    1 => l1.push(index),
                    _ => l2.push(index),
                }
                value /= 3;
            }
            let prefix = format!(
                "text_index/placement-matrix-{code}/body/b1/{}",
                uuid::Uuid::new_v4().simple()
            );
            let entries = write_shard_splits(&store, &prefix, &docs).await;
            let resolved = resolved_for(&prefix, 200 + i64::from(code), &entries);
            let placement = test_placement(&entries, &l1, &l2);
            let holds = l1_capacity_holds(&entries);

            let first = search_placed(
                &store,
                &resolved,
                entries.clone(),
                placement.clone(),
                "apple",
                10,
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("placement {l1:?}/{l2:?} failed: {error}"));
            assert_same_hits(&baseline, &first);
            if holds {
                for (index, entry) in entries.iter().enumerate() {
                    let cached = l1_split_entry(
                        &store,
                        &prefix,
                        resolved.commit_id,
                        &entry.split_id,
                    )
                    .await
                    .is_some();
                    if l1.contains(&index) {
                        assert!(
                            cached,
                            "pinned split {index} must be resident in L1: l1={l1:?} l2={l2:?}"
                        );
                    }
                    if !l1.contains(&index) && !l2.contains(&index) {
                        assert!(
                            !cached,
                            "uncached split {index} must never enter L1: l1={l1:?} l2={l2:?}"
                        );
                    }
                    if placement.is_partial() && l2.contains(&index) {
                        assert!(
                            !cached,
                            "a partial placement's cold S split {index} must not enter L1: \
                             l1={l1:?} l2={l2:?}"
                        );
                    }
                }
            }

            // Second query: a full-L2 placement hits its cached heap entry and
            // triggers fills; hybrid S entries reload from L3 and trigger
            // their own fills on this access.
            let second = search_placed(
                &store,
                &resolved,
                entries.clone(),
                placement.clone(),
                "apple",
                10,
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("placement {l1:?}/{l2:?} failed: {error}"));
            assert_same_hits(&baseline, &second);

            if l2_enabled && !l2.is_empty() {
                for &index in &l2 {
                    let path = l2_cache_path_for(&store, &prefix, &entries[index])
                        .expect("L2 cache path");
                    assert!(
                        wait_for_l2_entry(&path, Duration::from_secs(10)).await,
                        "placement {l1:?}/{l2:?} did not fill L2 for split {index}"
                    );
                }
                let third = search_placed(
                    &store,
                    &resolved,
                    entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    None,
                )
                .await
                .unwrap_or_else(|error| {
                    panic!("placement {l1:?}/{l2:?} failed: {error}")
                });
                assert_same_hits(&baseline, &third);
                if holds {
                    for (index, entry) in entries.iter().enumerate() {
                        let cached = l1_split_entry(
                            &store,
                            &prefix,
                            resolved.commit_id,
                            &entry.split_id,
                        )
                        .await
                        .is_some();
                        if l1.contains(&index) {
                            assert!(
                                cached,
                                "pinned split {index} must survive fills: l1={l1:?} l2={l2:?}"
                            );
                        }
                        if l2.contains(&index) {
                            assert!(
                                cached,
                                "reopened split {index} must be resident in L1 after fill: \
                                 l1={l1:?} l2={l2:?}"
                            );
                        }
                        if !l1.contains(&index) && !l2.contains(&index) {
                            assert!(
                                !cached,
                                "uncached split {index} entered L1 after fill: l1={l1:?} l2={l2:?}"
                            );
                        }
                    }
                }
            }
            cache::invalidate(IndexKind::Text, &prefix).await;
            for entry in &entries {
                if let Some(path) = l2_cache_path_for(&store, &prefix, entry) {
                    clear_l2_split_path(&path);
                }
            }
        }
    }

    /// A mutation-backed shard split across P/S/U tiers must filter stale base
    /// documents and score live documents identically under every placement.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mutation_backed_placements_match_direct_live_scoring() {
        use lakesoul_text::{
            DEFAULT_WRITER_MEMORY_BUDGET, TextIndexConfig, TextSplitMode, TextSplitWriter,
        };
        use lakesoul_vector::rabitq::mutation::{
            MutationBatch, delta_filename, write_delta,
        };
        use lakesoul_vector::rabitq::segment::IndexStore;
        use object_store::memory::InMemory;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = format!(
            "text_index/mutation-placement/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let config = TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: "default".to_string(),
            with_positions: true,
            stored: false,
        };
        // Split 0 is the base snapshot (birth 0) with two soon-stale keys.
        // Split 1 is a revision-2 CDC delta updating key 1 and adding key 4.
        // Split 2 is a revision-3 CDC delta updating key 2 and adding key 9.
        let split_docs: [Vec<(u64, &str)>; 3] = [
            vec![
                (1u64, "apple apple"),
                (2, "apple banana"),
                (8, "apple apple"),
            ],
            vec![(1u64, "apple tart"), (4, "apple crisp")],
            vec![(2u64, "apple pie"), (9, "apple banana")],
        ];
        let mut entries = Vec::new();
        for (index, docs) in split_docs.iter().enumerate() {
            let mut writer = TextSplitWriter::new(
                &config,
                DEFAULT_WRITER_MEMORY_BUDGET,
                TextSplitMode::Upsert,
            )
            .unwrap();
            for (id, text) in docs {
                writer.add_document(*id, text).unwrap();
            }
            let mut entry = writer.finish(&store, &prefix).await.unwrap();
            entry.birth_version = match index {
                0 => 0,
                1 => 2,
                _ => 3,
            };
            entry.cdc_visibility_complete = index == 0;
            entry.cdc_delta = index > 0;
            entry.cdc_change_column = Some("op".to_string());
            entries.push(entry);
        }
        let istore = IndexStore::new(store.clone(), prefix.clone());
        let first_mutation = delta_filename(1, "mutation-placement-2");
        write_delta(
            &istore,
            &first_mutation,
            &MutationBatch::new(2, None, vec![text_mutation_key(1)]),
        )
        .await
        .unwrap();
        let second_mutation = delta_filename(1, "mutation-placement-3");
        write_delta(
            &istore,
            &second_mutation,
            &MutationBatch::new(3, Some(first_mutation), vec![text_mutation_key(2)]),
        )
        .await
        .unwrap();
        let resolved = ResolvedIndex {
            kind: IndexKind::Text,
            index_prefix: prefix.clone(),
            commit_id: 99,
            generation: 1,
            version: 3,
            header: Vec::new(),
            segments: serde_json::to_value(&entries).unwrap(),
            mutation_head: Some(second_mutation),
            mutation_records: 2,
        };

        let baseline = search_placed(
            &store,
            &resolved,
            entries.clone(),
            test_placement(&entries, &[], &[]),
            "apple",
            10,
            None,
        )
        .await
        .unwrap();
        let mut baseline_ids: Vec<u64> = baseline.iter().map(|hit| hit.id).collect();
        baseline_ids.sort_unstable();
        assert_eq!(
            baseline_ids,
            vec![1, 2, 4, 8, 9],
            "live apple rows must replace the stale base copies"
        );

        let placements: [(&[usize], &[usize]); 8] = [
            (&[0], &[1]),
            (&[1], &[0]),
            (&[], &[0, 1]),
            (&[], &[2]),
            (&[0, 2], &[]),
            (&[0, 1, 2], &[]),
            (&[], &[0, 1, 2]),
            (&[1], &[2]),
        ];
        let l2_enabled = index_disk::global().enabled();
        for (variant, &(l1, l2)) in placements.iter().enumerate() {
            // Reuse the shard store with a fresh commit id and prefix so each
            // placement starts from a cold L1/L2 state.
            let variant_prefix = format!(
                "text_index/mutation-placement-{variant}/body/b1/{}",
                uuid::Uuid::new_v4().simple()
            );
            let istore = IndexStore::new(store.clone(), variant_prefix.clone());
            let first = delta_filename(1, "mutation-placement-2");
            write_delta(
                &istore,
                &first,
                &MutationBatch::new(2, None, vec![text_mutation_key(1)]),
            )
            .await
            .unwrap();
            let second = delta_filename(1, "mutation-placement-3");
            write_delta(
                &istore,
                &second,
                &MutationBatch::new(3, Some(first), vec![text_mutation_key(2)]),
            )
            .await
            .unwrap();
            let mut variant_entries = Vec::new();
            for (index, docs) in split_docs.iter().enumerate() {
                let mut writer = TextSplitWriter::new(
                    &config,
                    DEFAULT_WRITER_MEMORY_BUDGET,
                    TextSplitMode::Upsert,
                )
                .unwrap();
                for (id, text) in docs {
                    writer.add_document(*id, text).unwrap();
                }
                let mut entry = writer.finish(&store, &variant_prefix).await.unwrap();
                entry.birth_version = match index {
                    0 => 0,
                    1 => 2,
                    _ => 3,
                };
                entry.cdc_visibility_complete = index == 0;
                entry.cdc_delta = index > 0;
                entry.cdc_change_column = Some("op".to_string());
                variant_entries.push(entry);
            }
            let variant_resolved = ResolvedIndex {
                kind: IndexKind::Text,
                index_prefix: variant_prefix.clone(),
                commit_id: 99,
                generation: 1,
                version: 3,
                header: Vec::new(),
                segments: serde_json::to_value(&variant_entries).unwrap(),
                mutation_head: Some(second),
                mutation_records: 2,
            };
            let placement = test_placement(&variant_entries, l1, l2);
            let holds = l1_capacity_holds(&variant_entries);
            let first_hits = search_placed(
                &store,
                &variant_resolved,
                variant_entries.clone(),
                placement.clone(),
                "apple",
                10,
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("mutation placement {l1:?}/{l2:?}: {error}"));
            assert_same_hits(&baseline, &first_hits);
            let second_hits = search_placed(
                &store,
                &variant_resolved,
                variant_entries.clone(),
                placement.clone(),
                "apple",
                10,
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("mutation placement {l1:?}/{l2:?}: {error}"));
            assert_same_hits(&baseline, &second_hits);
            if holds && l2_enabled && !l2.is_empty() {
                for &index in l2 {
                    let path = l2_cache_path_for(
                        &store,
                        &variant_prefix,
                        &variant_entries[index],
                    )
                    .expect("L2 cache path");
                    assert!(
                        wait_for_l2_entry(&path, Duration::from_secs(10)).await,
                        "mutation placement {l1:?}/{l2:?} did not fill split {index}"
                    );
                }
                let third_hits = search_placed(
                    &store,
                    &variant_resolved,
                    variant_entries.clone(),
                    placement.clone(),
                    "apple",
                    10,
                    None,
                )
                .await
                .unwrap_or_else(|error| {
                    panic!("mutation placement {l1:?}/{l2:?}: {error}")
                });
                assert_same_hits(&baseline, &third_hits);
            }
            // The stale base copy of key 2 contains "banana", while the live
            // revision-3 copy ("apple pie") does not: only the untouched key 9
            // may match, so a leaked base document would show up here.
            let banana = search_placed(
                &store,
                &variant_resolved,
                variant_entries.clone(),
                placement.clone(),
                "banana",
                10,
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("mutation placement {l1:?}/{l2:?}: {error}"));
            let mut banana_ids: Vec<u64> = banana.iter().map(|hit| hit.id).collect();
            banana_ids.sort_unstable();
            assert_eq!(
                banana_ids,
                vec![9],
                "the stale base banana row must be hidden: {banana:?}"
            );
            cache::invalidate(IndexKind::Text, &variant_prefix).await;
            for entry in &variant_entries {
                if let Some(path) = l2_cache_path_for(&store, &variant_prefix, entry) {
                    clear_l2_split_path(&path);
                }
            }
        }
        cache::invalidate(IndexKind::Text, &prefix).await;
        for entry in &entries {
            if let Some(path) = l2_cache_path_for(&store, &prefix, entry) {
                clear_l2_split_path(&path);
            }
        }
    }

    /// Concurrent multi-split queries share the bounded split-search budget
    /// without deadlocking or mixing results; the same holds after their 2Q
    /// fills complete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_multi_split_queries_match_direct_results() {
        use futures::future::try_join_all;
        use object_store::memory::InMemory;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let docs: Vec<Vec<(u64, &str)>> = vec![
            vec![(1u64, "apple one"), (2, "banana two")],
            vec![(3u64, "apple three"), (4, "cherry four")],
            vec![(5u64, "apple five"), (6, "banana six")],
            vec![(7u64, "apple seven"), (8, "cherry eight")],
        ];

        let baseline_prefix = format!(
            "text_index/concurrent-baseline/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let baseline_entries = write_shard_splits(&store, &baseline_prefix, &docs).await;
        let baseline_resolved = resolved_for(&baseline_prefix, 301, &baseline_entries);
        let baseline_apple = search_placed(
            &store,
            &baseline_resolved,
            baseline_entries.clone(),
            test_placement(&baseline_entries, &[], &[]),
            "apple",
            10,
            None,
        )
        .await
        .unwrap();
        let baseline_banana = search_placed(
            &store,
            &baseline_resolved,
            baseline_entries.clone(),
            test_placement(&baseline_entries, &[], &[]),
            "banana",
            10,
            None,
        )
        .await
        .unwrap();
        assert!(!baseline_apple.is_empty() && !baseline_banana.is_empty());

        let prefix = format!(
            "text_index/concurrent-shared/body/b1/{}",
            uuid::Uuid::new_v4().simple()
        );
        let entries = write_shard_splits(&store, &prefix, &docs).await;
        let resolved = resolved_for(&prefix, 302, &entries);
        // P = split 0, S = splits 1 and 2, U = split 3.
        let placement = test_placement(&entries, &[0], &[1, 2]);
        let wave = || {
            (0..8usize).map(|index| {
                let query = if index % 2 == 0 { "apple" } else { "banana" };
                let store = Arc::clone(&store);
                let entries = entries.clone();
                let placement = placement.clone();
                let resolved = resolved.clone();
                async move {
                    search_placed(&store, &resolved, entries, placement, query, 10, None)
                        .await
                }
            })
        };
        let first_wave =
            tokio::time::timeout(Duration::from_secs(30), try_join_all(wave()))
                .await
                .expect("concurrent split searches must not deadlock")
                .unwrap();
        for (index, hits) in first_wave.iter().enumerate() {
            let expected = if index % 2 == 0 {
                &baseline_apple
            } else {
                &baseline_banana
            };
            assert_same_hits(expected, hits);
        }

        if index_disk::global().enabled() {
            for &split_index in &[1usize, 2] {
                let path = l2_cache_path_for(&store, &prefix, &entries[split_index])
                    .expect("L2 cache path");
                assert!(
                    wait_for_l2_entry(&path, Duration::from_secs(10)).await,
                    "concurrent S split {split_index} did not fill"
                );
            }
            let second_wave =
                tokio::time::timeout(Duration::from_secs(30), try_join_all(wave()))
                    .await
                    .expect("post-fill concurrent searches must not deadlock")
                    .unwrap();
            for (index, hits) in second_wave.iter().enumerate() {
                let expected = if index % 2 == 0 {
                    &baseline_apple
                } else {
                    &baseline_banana
                };
                assert_same_hits(expected, hits);
            }
        }

        cache::invalidate(IndexKind::Text, &prefix).await;
        for entry in &entries {
            if let Some(path) = l2_cache_path_for(&store, &prefix, entry) {
                clear_l2_split_path(&path);
            }
        }
        cache::invalidate(IndexKind::Text, &baseline_prefix).await;
        for entry in &baseline_entries {
            if let Some(path) = l2_cache_path_for(&store, &baseline_prefix, entry) {
                clear_l2_split_path(&path);
            }
        }
    }
}
