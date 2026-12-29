// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Text index search: load a shard's splits and merge their BM25 top-k.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use futures::{StreamExt, TryStreamExt};
use lakesoul_common::IndexKind;
use lakesoul_text::{
    CorpusStats, PreparedTextIndex, SplitCache, TextError, TextHit, TextSplitEntry,
    is_plain_query, merge_hits,
};
use lakesoul_vector::rabitq::mutation::{
    MutationState, load_state as load_mutation_state,
};
use lakesoul_vector::rabitq::segment::IndexStore;
use object_store::ObjectStore;

use crate::Result as IoResult;
use crate::config::{
    LakeSoulIOConfig, OPTION_KEY_TEXT_SEARCH_EXCLUDED_PKS,
    OPTION_KEY_TEXT_SEARCH_GLOBAL_STATS,
};
use crate::index::Candidate;
use crate::index::cache::{self, IndexCacheEntry};
use crate::index::commit::ResolvedIndex;
use crate::index::mutation::text_mutation_key;
use crate::index::options::SearchRequest;
use crate::index::prefix::derive_index_prefixes;

/// Opened splits of one index shard commit, kept by the shared index cache.
pub struct CachedTextShard {
    pub commit_id: i64,
    /// Splits with reusable reader snapshots and fast-field columns. Corpus
    /// statistics are collected from these same snapshots, so no split is
    /// opened twice.
    pub prepared: Vec<PreparedTextIndex>,
    pub bytes: usize,
    /// Inclusive corpus statistics keyed by the sorted query terms. Queries
    /// repeat common terms, and a shard's statistics are immutable for one
    /// commit, so repeated multi-split and `shard_stats` calls do not rescan
    /// term dictionaries.
    stats_cache: Mutex<HashMap<Vec<String>, Arc<CorpusStats>>>,
    /// Live (mutation-visible) corpus statistics keyed by the sorted query
    /// terms.  A mutation-backed shard keeps its stale physical documents out
    /// of BM25 counts so index ranking matches live-corpus scoring.
    live_stats_cache: Mutex<HashMap<Vec<String>, Arc<CorpusStats>>>,
    /// Live document count and exact token total.  Recovering exact token
    /// counts scans every posting once per shard snapshot; the live set is
    /// fixed for that snapshot, so the result is cached separately from the
    /// per-query-term document frequencies.
    live_base: OnceLock<(u64, u64)>,
    /// Live document frequency per query term, cached independently so
    /// queries sharing a term reuse its filtered postings scan.
    live_df_cache: Mutex<HashMap<String, u64>>,
    /// Mutation chain of the commit, empty for mutation-free commits.  The
    /// cache entry is keyed by commit id, so the chain is immutable for this
    /// shard snapshot.
    mutation: Arc<MutationState>,
    /// Birth revision of each prepared split, in the same order.  A document
    /// is visible only when its split was born at or after the key's latest
    /// mutation revision.
    birth_versions: Vec<u64>,
}

/// Bound the per-shard statistics cache; a long-lived shard is still
/// replaced on the next commit.
const STATS_CACHE_ENTRIES: usize = 64;

impl CachedTextShard {
    fn stats_for_terms(
        &self,
        terms: &[String],
    ) -> lakesoul_text::Result<Arc<CorpusStats>> {
        let mut key = terms.to_vec();
        key.sort();
        key.dedup();
        if let Some(stats) = self
            .stats_cache
            .lock()
            .expect("text stats cache poisoned")
            .get(&key)
        {
            return Ok(stats.clone());
        }

        let mut stats = CorpusStats::default();
        for prepared in &self.prepared {
            stats.merge(prepared.collect_stats(&key)?);
        }
        let stats = Arc::new(stats);
        let mut cache = self.stats_cache.lock().expect("text stats cache poisoned");
        if cache.len() >= STATS_CACHE_ENTRIES {
            cache.clear();
        }
        cache.insert(key, stats.clone());
        Ok(stats)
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
    ) -> lakesoul_text::Result<Arc<CorpusStats>> {
        if self.mutation.is_empty() {
            return self.stats_for_terms(terms);
        }
        let mut key = terms.to_vec();
        key.sort();
        key.dedup();
        if let Some(stats) = self
            .live_stats_cache
            .lock()
            .expect("text live stats cache poisoned")
            .get(&key)
        {
            return Ok(stats.clone());
        }
        let live_base = match self.live_base.get() {
            Some(base) => *base,
            None => {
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
                let _ = self.live_base.set(base);
                base
            }
        };
        let mut doc_freq = HashMap::new();
        for term in &key {
            let cached = self
                .live_df_cache
                .lock()
                .expect("text live df cache poisoned")
                .get(term)
                .copied();
            let frequency = match cached {
                Some(frequency) => frequency,
                None => {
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
                    let mut cache = self
                        .live_df_cache
                        .lock()
                        .expect("text live df cache poisoned");
                    if cache.len() >= STATS_CACHE_ENTRIES * 4 {
                        cache.clear();
                    }
                    cache.insert(term.clone(), frequency);
                    frequency
                }
            };
            doc_freq.insert(term.clone(), frequency);
        }
        let stats = Arc::new(CorpusStats {
            num_docs: live_base.0,
            total_tokens: live_base.1,
            doc_freq,
        });
        let mut cache = self
            .live_stats_cache
            .lock()
            .expect("text live stats cache poisoned");
        if cache.len() >= STATS_CACHE_ENTRIES {
            cache.clear();
        }
        cache.insert(key, stats.clone());
        Ok(stats)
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
    ) -> lakesoul_text::Result<Arc<CorpusStats>> {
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
            let (docs, tokens) = prepared.live_token_base(&filter)?;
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
                let split_df =
                    prepared.live_doc_freqs(std::slice::from_ref(term), &filter)?;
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

impl IndexCacheEntry for CachedTextShard {
    fn commit_id(&self) -> i64 {
        self.commit_id
    }

    fn memory_bytes(&self) -> usize {
        self.bytes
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
    let identity = fallback_store_identity(store);
    search_resolved_shard_with_identity(
        &identity, store, resolved, query, top_k, analyzer,
    )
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
    let identity = fallback_store_identity(store);
    let excluded = excluded.cloned().map(Arc::new);
    search_resolved_shard_with_identity_stats_filtered(
        &identity,
        store,
        resolved,
        query,
        top_k,
        analyzer,
        None,
        excluded.as_ref(),
    )
    .await
}

/// Like [`search_resolved_shard_with`], with an explicit store identity.
///
/// Reader-driven queries pass the identity derived from the table's
/// object-store options ([`cache::store_identity`]) so two stores serving the
/// same index prefix cannot share one cache entry.
pub(crate) async fn search_resolved_shard_with_identity(
    identity: &str,
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    query: &str,
    top_k: usize,
    analyzer: Option<&str>,
) -> IoResult<Vec<Candidate>> {
    search_resolved_shard_with_identity_and_stats(
        identity, store, resolved, query, top_k, analyzer, None,
    )
    .await
}

/// Like [`search_resolved_shard_with_identity`], optionally scoring every
/// split with caller-supplied cross-shard BM25 statistics.  The SQL executor
/// passes one corpus-wide statistics set when a query spans several buckets;
/// otherwise multi-split plain queries compute the shard's own statistics and
/// single-split queries keep Tantivy's local statistics untouched.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn search_resolved_shard_with_identity_and_stats(
    identity: &str,
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    query: &str,
    top_k: usize,
    analyzer: Option<&str>,
    supplied_stats: Option<&CorpusStats>,
) -> IoResult<Vec<Candidate>> {
    search_resolved_shard_with_identity_stats_filtered(
        identity,
        store,
        resolved,
        query,
        top_k,
        analyzer,
        supplied_stats,
        None,
    )
    .await
}

/// Like [`search_resolved_shard_with_identity_and_stats`], additionally
/// excluding primary keys before each split truncates its top-k.
///
/// The prefix+tail touched-set fast path passes the tail's touched primary
/// keys here so stale prefix documents never occupy a top-k slot.  The filter
/// is applied inside the Tantivy collector, before truncation, for both plain
/// and explicit-syntax queries (see
/// [`lakesoul_text::PreparedTextIndex::search_with_stats_filtered`]).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn search_resolved_shard_with_identity_stats_filtered(
    identity: &str,
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    query: &str,
    top_k: usize,
    analyzer: Option<&str>,
    supplied_stats: Option<&CorpusStats>,
    excluded: Option<&Arc<HashSet<u64>>>,
) -> IoResult<Vec<Candidate>> {
    if !resolved.is_kind(IndexKind::Text) {
        return Err(rootcause::report!(
            "resolved index '{}' is not a text index",
            resolved.index_prefix
        ));
    }
    let entry = open_cached_shard(identity, store, resolved).await?;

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
        let terms = entry.prepared[0]
            .query_terms(query, analyzer)
            .map_err(|error| text_search_error(resolved, error))?;
        if terms.is_empty() {
            None
        } else {
            let stats = if let Some(excluded) = excluded {
                entry.live_stats_for_terms_excluding(&terms, excluded.as_ref())
            } else if entry.mutation.is_empty() {
                entry.stats_for_terms(&terms)
            } else {
                entry.live_stats_for_terms(&terms)
            }
            .map_err(|error| text_search_error(resolved, error))?;
            Some(stats)
        }
    } else {
        None
    };

    let mut hits: Vec<TextHit> = Vec::new();
    for (split_index, prepared) in entry.prepared.iter().enumerate() {
        let birth_version = entry.birth_versions.get(split_index).copied().unwrap_or(0);
        let mutation = Arc::clone(&entry.mutation);
        let has_mutation = !mutation.is_empty();
        let split_hits = if has_mutation || excluded.is_some() {
            let excluded = excluded.cloned();
            let filter = move |pk: u64| {
                if let Some(excluded) = &excluded
                    && excluded.contains(&pk)
                {
                    return false;
                }
                !has_mutation || mutation.is_valid(&text_mutation_key(pk), birth_version)
            };
            match &global_stats {
                Some(stats) => prepared.search_with_stats_filtered(
                    query,
                    top_k,
                    analyzer,
                    stats.as_ref(),
                    filter,
                ),
                None => prepared.search_with_filter(query, top_k, analyzer, filter),
            }
        } else {
            match &global_stats {
                Some(stats) => {
                    prepared.search_with_stats(query, top_k, analyzer, stats.as_ref())
                }
                None => prepared.search_with(query, top_k, analyzer),
            }
        }
        .map_err(|error| text_search_error(resolved, error))?;
        hits.extend(split_hits);
    }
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
    error: lakesoul_text::TextError,
) -> rootcause::Report {
    rootcause::report!(
        "text search failed at '{}': {}",
        resolved.index_prefix,
        error
    )
}

/// Store identity of callers that only hold the store handle (the public
/// single-shard entry points used by the ES gateway and benchmarks).  The
/// reader path uses the table's object-store options instead, which
/// distinguishes stores whose display form is identical.
fn fallback_store_identity(store: &Arc<dyn ObjectStore>) -> String {
    cache::store_identity(store, None)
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
    let identity = fallback_store_identity(store);
    shard_stats_with_identity(&identity, store, resolved, terms).await
}

/// Like [`shard_stats`], with the explicit store identity of the reader
/// path.  The SQL executor uses this so cross-shard statistics reuse the same
/// cached shard snapshots the readers are about to search.
pub async fn shard_stats_with_identity(
    identity: &str,
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    terms: &[String],
) -> IoResult<lakesoul_text::CorpusStats> {
    if !resolved.is_kind(IndexKind::Text) {
        return Err(rootcause::report!(
            "resolved index '{}' is not a text index",
            resolved.index_prefix
        ));
    }
    let entry = open_cached_shard(identity, store, resolved).await?;
    let stats = entry.stats_for_terms(terms).map_err(|error| {
        rootcause::report!(
            "failed to collect text index statistics at '{}': {}",
            resolved.index_prefix,
            error
        )
    })?;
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
    let identity = fallback_store_identity(store);
    shard_live_stats_with_identity(&identity, store, resolved, terms).await
}

/// Like [`shard_live_stats`], additionally removing the given primary keys
/// from the live corpus.  Used when a tail row replaces a prefix document.
pub async fn shard_live_stats_excluding(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    terms: &[String],
    excluded: &HashSet<u64>,
) -> IoResult<lakesoul_text::CorpusStats> {
    let identity = fallback_store_identity(store);
    shard_live_stats_excluding_with_identity(&identity, store, resolved, terms, excluded)
        .await
}

/// Like [`shard_stats_with_identity`], but returns live (mutation-visible)
/// statistics for a mutation-backed commit.  Mutation-free commits use their
/// inclusive statistics, which already equal the live corpus.
pub async fn shard_live_stats_with_identity(
    identity: &str,
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    terms: &[String],
) -> IoResult<lakesoul_text::CorpusStats> {
    if !resolved.is_kind(IndexKind::Text) {
        return Err(rootcause::report!(
            "resolved index '{}' is not a text index",
            resolved.index_prefix
        ));
    }
    let entry = open_cached_shard(identity, store, resolved).await?;
    let stats = entry.live_stats_for_terms(terms).map_err(|error| {
        rootcause::report!(
            "failed to collect live text index statistics at '{}': {}",
            resolved.index_prefix,
            error
        )
    })?;
    Ok((*stats).clone())
}

/// Like [`shard_live_stats_with_identity`], additionally removing the given
/// primary keys from the live corpus.  The prefix+tail hybrid uses this so a
/// tail row that replaces a prefix row is counted exactly once.
pub async fn shard_live_stats_excluding_with_identity(
    identity: &str,
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    terms: &[String],
    excluded: &HashSet<u64>,
) -> IoResult<lakesoul_text::CorpusStats> {
    if !resolved.is_kind(IndexKind::Text) {
        return Err(rootcause::report!(
            "resolved index '{}' is not a text index",
            resolved.index_prefix
        ));
    }
    let entry = open_cached_shard(identity, store, resolved).await?;
    let stats = entry
        .live_stats_for_terms_excluding(terms, excluded)
        .map_err(|error| {
            rootcause::report!(
                "failed to collect live text index statistics at '{}': {}",
                resolved.index_prefix,
                error
            )
        })?;
    Ok((*stats).clone())
}

/// Whether the resolved shard commit carries a mutation chain.
///
/// The SQL executor uses this to decide whether a single-bucket ordered query
/// needs live statistics; a mutation-free shard keeps its existing local-stats
/// path without an extra statistics pass.
pub async fn shard_has_mutation(
    identity: &str,
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
) -> IoResult<bool> {
    if !resolved.is_kind(IndexKind::Text) {
        return Err(rootcause::report!(
            "resolved index '{}' is not a text index",
            resolved.index_prefix
        ));
    }
    let entry = open_cached_shard(identity, store, resolved).await?;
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
    identity: &str,
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    ids: &[u64],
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
    let entry = open_cached_shard(identity, store, resolved).await?;
    for prepared in &entry.prepared {
        let found = prepared.contains_any_ids(ids).map_err(|error| {
            rootcause::report!(
                "failed to check text index membership at '{}': {}",
                resolved.index_prefix,
                error
            )
        })?;
        if found {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Open (or reuse from the shared cache) every split of a text shard.
pub(crate) async fn open_cached_shard(
    identity: &str,
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
) -> IoResult<Arc<CachedTextShard>> {
    let splits: Vec<TextSplitEntry> = resolved.segments_as()?;
    let prefix = resolved.index_prefix.trim_end_matches('/').to_string();
    let cache_prefix = prefix.clone();
    let commit_id = resolved.commit_id;
    let mutation_head = resolved.mutation_head.clone();
    let mutation_records = resolved.mutation_records;
    let commit_version = resolved.version;
    cache::get_or_load(identity, IndexKind::Text, &prefix, commit_id, move || {
        let store = store.clone();
        let prefix = cache_prefix.clone();
        let splits = splits.clone();
        let mutation_head = mutation_head.clone();
        async move {
            if mutation_head.is_some() != (mutation_records > 0) {
                return Err(TextError::Invalid(format!(
                    "inconsistent text mutation chain at '{prefix}': head present={}, records={mutation_records}",
                    mutation_head.is_some()
                )));
            }
            let birth_versions: Vec<u64> =
                splits.iter().map(|split| split.birth_version).collect();
            let mutation = |store: Arc<dyn ObjectStore>, prefix: String| async move {
                if mutation_head.is_some() {
                    let istore = IndexStore::new(store, prefix.clone());
                    load_mutation_state(
                        &istore,
                        mutation_head.as_deref(),
                        mutation_records,
                        commit_version,
                    )
                    .await
                    .map_err(|error| {
                        TextError::Invalid(format!(
                            "invalid text mutation chain at '{prefix}': {error}"
                        ))
                    })
                } else {
                    Ok(MutationState::new(commit_version, 0, Vec::new()))
                }
            };
            // Single split is the healthy hot path; keep it inline so no task
            // scheduling is added there.  Multi-split shards open every split
            // concurrently (download, unpack and Tantivy open in parallel) and
            // load the mutation chain alongside them.  Both paths collect
            // results in commit split order and open every split once.
            if splits.len() <= 1 {
                let mutation = mutation(store.clone(), prefix.clone()).await?;
                let split_cache = SplitCache::from_env();
                let mut prepared = Vec::with_capacity(splits.len());
                let mut bytes = 0usize;
                for split in &splits {
                    let index = split_cache.open(&store, &prefix, split).await?;
                    prepared.push(PreparedTextIndex::open(&index)?);
                    bytes += split.file_size as usize;
                }
                return Ok(CachedTextShard {
                    commit_id,
                    prepared,
                    bytes,
                    stats_cache: Mutex::new(HashMap::new()),
                    live_stats_cache: Mutex::new(HashMap::new()),
                    live_base: OnceLock::new(),
                    live_df_cache: Mutex::new(HashMap::new()),
                    mutation: Arc::new(mutation),
                    birth_versions,
                });
            }
            // Bounded concurrency instead of one detached `tokio::spawn` per
            // split: cancelling this future drops the in-flight opens, and a
            // failed open stops the stream instead of leaving tasks running.
            let opens = futures::stream::iter(
                splits
                    .iter()
                    .cloned()
                    .map(|split| (store.clone(), prefix.clone(), split)),
            )
            .map(|(store, prefix, split)| async move {
                let split_cache = SplitCache::from_env();
                let index = split_cache.open(&store, &prefix, &split).await?;
                let prepared = PreparedTextIndex::open(&index)?;
                Ok::<_, TextError>((prepared, split.file_size as usize))
            })
            .buffered(8)
            .try_collect::<Vec<_>>();
            let (mutation, opened) =
                tokio::try_join!(mutation(store.clone(), prefix.clone()), opens)?;
            let mut prepared = Vec::with_capacity(splits.len());
            let mut bytes = 0usize;
            for (split_prepared, split_bytes) in opened {
                prepared.push(split_prepared);
                bytes += split_bytes;
            }
            Ok::<CachedTextShard, TextError>(CachedTextShard {
                commit_id,
                prepared,
                bytes,
                stats_cache: Mutex::new(HashMap::new()),
                live_stats_cache: Mutex::new(HashMap::new()),
                live_base: OnceLock::new(),
                live_df_cache: Mutex::new(HashMap::new()),
                mutation: Arc::new(mutation),
                birth_versions,
            })
        }
    })
    .await
    .map_err(|error| {
        rootcause::report!(
            "failed to load text index at '{}': {:?}",
            resolved.index_prefix,
            error
        )
    })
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
    let identity = fallback_store_identity(store);
    search_matching_shards_with_identity(
        &identity,
        store,
        file_paths,
        text_column,
        table_prefix,
        query,
        top_k,
        resolved_shards,
        None,
        None,
    )
    .await
}

/// Like [`search_matching_shards`], with an explicit store identity,
/// optional cross-shard BM25 statistics, and optional excluded primary keys
/// applied before top-k truncation.
#[allow(clippy::too_many_arguments)]
async fn search_matching_shards_with_identity(
    identity: &str,
    store: &Arc<dyn ObjectStore>,
    file_paths: &[String],
    text_column: &str,
    table_prefix: &str,
    query: &str,
    top_k: usize,
    resolved_shards: &[ResolvedIndex],
    global_stats: Option<&CorpusStats>,
    excluded: Option<&Arc<HashSet<u64>>>,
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
    search_resolved_shard_with_identity_stats_filtered(
        identity,
        store,
        resolved,
        query,
        top_k,
        None,
        global_stats,
        excluded,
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
    // Reader-driven queries know the table's storage options; they are part of
    // the cache identity so two stores that serve the same index prefix do not
    // share a loaded shard.
    let identity = cache::store_identity(store, Some(io_config.object_store_options()));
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
    search_matching_shards_with_identity(
        &identity,
        store,
        io_config.files_slice(),
        &request.column,
        table_prefix,
        &request.query,
        request.top_k,
        io_config.resolved_index_shards_slice(),
        global_stats.as_ref(),
        excluded.as_ref(),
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
    use crate::config::LakeSoulIOConfigBuilder;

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
        let identity = format!("parallel-open-{}", uuid::Uuid::new_v4().simple());
        let shard = open_cached_shard(&identity, &store, &resolved)
            .await
            .unwrap();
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
        assert_eq!(
            shard.bytes,
            entries
                .iter()
                .map(|entry| entry.file_size as usize)
                .sum::<usize>(),
            "byte accounting must cover every split"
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
        let identity = format!("mutation-live-{}", uuid::Uuid::new_v4().simple());
        let query = "apple";
        let shard = open_cached_shard(&identity, &store, &resolved)
            .await
            .unwrap();
        let terms = shard.prepared[0].query_terms(query, None).unwrap();
        let live = shard.live_stats_for_terms(&terms).unwrap();
        let inclusive = shard.stats_for_terms(&terms).unwrap();
        assert_eq!(live.num_docs, 4, "live corpus hides ids 1 and 2");
        assert_eq!(inclusive.num_docs, 6, "physical corpus has all six rows");
        // The gateway's corpus-wide rescoring path must choose live stats.
        let gateway_stats = shard_live_stats(&store, &resolved, &terms).await.unwrap();
        assert_eq!(gateway_stats.num_docs, 4);

        let default_hits = search_resolved_shard_with_identity(
            &identity, &store, &resolved, query, 10, None,
        )
        .await
        .unwrap();
        let live_hits = search_resolved_shard_with_identity_and_stats(
            &identity,
            &store,
            &resolved,
            query,
            10,
            None,
            Some(live.as_ref()),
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
        let identity = format!("excluded-stats-{}", uuid::Uuid::new_v4().simple());
        let query = "apple";
        let shard = open_cached_shard(&identity, &store, &resolved)
            .await
            .unwrap();
        let terms = shard.prepared[0].query_terms(query, None).unwrap();
        let excluded = Arc::new(HashSet::from([1u64]));
        let live_excluding = shard
            .live_stats_for_terms_excluding(&terms, excluded.as_ref())
            .unwrap();
        let inclusive = shard.stats_for_terms(&terms).unwrap();

        let default_hits = search_resolved_shard_with_identity_stats_filtered(
            &identity,
            &store,
            &resolved,
            query,
            10,
            None,
            None,
            Some(&excluded),
        )
        .await
        .unwrap();
        let live_hits = search_resolved_shard_with_identity_stats_filtered(
            &identity,
            &store,
            &resolved,
            query,
            10,
            None,
            Some(live_excluding.as_ref()),
            Some(&excluded),
        )
        .await
        .unwrap();
        let inclusive_hits = search_resolved_shard_with_identity_stats_filtered(
            &identity,
            &store,
            &resolved,
            query,
            10,
            None,
            Some(inclusive.as_ref()),
            Some(&excluded),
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
}
