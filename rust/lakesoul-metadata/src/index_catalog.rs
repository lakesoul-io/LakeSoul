// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL-backed control plane for secondary indexes.
//!
//! The index data (segment or split files) lives in object storage next to
//! the table data; this module tracks, per index shard (identified by the
//! pair of [`IndexKind`] and normalized `index_prefix`):
//!
//! * the *commits* — an immutable `(generation, version)` pair plus the
//!   serialized index header and the segment files the commit references;
//!   a full rebuild publishes a new generation and marks older generations
//!   as superseded, incremental flushes publish `version + 1` within the
//!   current generation (segment lists of a generation are cumulative),
//! * the *leases* — rows held by readers while they load a generation, so
//!   that garbage collection never deletes files a reader is reading.
//!
//! Commits are published with an optimistic unique constraint: concurrent
//! writers race on `(shard_id, generation, version)` and retry against the
//! refreshed view, so no locks are held while building.
//!
//! The catalog is generic over the segment payload
//! ([`CatalogSegment`]): the vector index stores IVF segment entries, the
//! text index stores split entries, and both share the same tables
//! (`index_shard` / `index_commit` / `index_lease`), scoped by the `kind`
//! column.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use lakesoul_common::IndexKind;
use postgres_types::Json;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::MetaDataClient;
use crate::error::{LakeSoulMetaDataError, Result};
use crate::pooled_client::{PooledClient, QueryType};

#[path = "index_read_lease.rs"]
mod read_lease;
pub use read_lease::{
    INDEX_READ_LEASE_RENEW_INTERVAL, INDEX_READ_LEASE_TTL, IndexReadLeaseGuard,
};

/// Maximum number of publish attempts per commit.
pub const COMMIT_RETRIES: usize = 3;

/// DDL for the index control-plane tables.
///
/// Canonical copy lives in `script/meta_init.sql`; this constant lets tests
/// and tools bootstrap a database without applying the full metadata schema.
pub const CREATE_TABLES_SQL: &str = r#"
create table if not exists index_shard
(
    shard_id     bigserial primary key,
    kind         text not null,
    index_prefix text not null,
    unique (kind, index_prefix)
);

create table if not exists index_commit
(
    commit_id     bigserial primary key,
    shard_id      bigint      not null references index_shard (shard_id) on delete cascade,
    generation    bigint      not null,
    version       bigint      not null,
    header        bytea       not null,
    segments      jsonb       not null default '[]'::jsonb,
    mutation_head text,
    mutation_records integer   not null default 0,
    created_at    timestamptz not null default now(),
    superseded_at timestamptz,
    unique (shard_id, generation, version)
);

alter table index_commit add column if not exists mutation_head text;
alter table index_commit add column if not exists mutation_records integer not null default 0;

-- A vector commit records its shard-level file coverage once here instead of
-- repeating the list inside every segment descriptor. NULL keeps the legacy
-- per-segment behaviour for commits (and index kinds) that never populate it.
alter table index_commit add column if not exists covered_files jsonb;


create index if not exists index_commit_shard_key_index
    on index_commit (shard_id, generation desc, version desc);

create table if not exists index_lease
(
    lease_id    uuid primary key,
    shard_id    bigint      not null references index_shard (shard_id) on delete cascade,
    generation  bigint      not null,
    version     bigint      not null,
    owner       text        not null,
    acquired_at timestamptz not null default now(),
    expires_at  timestamptz not null
);

create index if not exists index_lease_expiry_index
    on index_lease (shard_id, expires_at);

-- Request read leases deliberately have no foreign key to index_shard or
-- index_commit: logical drop may remove both while an active request still
-- needs their immutable objects.
create table if not exists index_read_lease
(
    lease_id     uuid        not null,
    kind         text        not null,
    index_prefix text        not null,
    shard_id     bigint      not null,
    commit_id    bigint      not null,
    generation   bigint      not null,
    version      bigint      not null,
    owner        text        not null,
    data_files   text[]      not null default '{}',
    acquired_at  timestamptz not null default clock_timestamp(),
    expires_at   timestamptz not null,
    primary key (lease_id, kind, index_prefix)
);
alter table index_read_lease add column if not exists data_files text[] not null default '{}';
create index if not exists index_read_lease_expiry_index
    on index_read_lease (kind, index_prefix, expires_at);

-- Tombstones written by drop-index.  A stale writer that still carries the
-- old table property must not recreate a shard while the drop is running;
-- the row is removed once the physical cleanup has finished.
create table if not exists index_drop
(
    kind         text not null,
    index_prefix text not null,
    dropped_at   timestamptz not null default now(),
    reason       text,
    primary key (kind, index_prefix)
);

alter table index_drop add column if not exists drop_id uuid;
alter table index_drop add column if not exists state text not null default 'tombstoned';
alter table index_drop add column if not exists updated_at timestamptz not null default now();
"#;

/// One artifact referenced by an index commit.
///
/// Defined in `lakesoul-common` so index kind crates can implement it
/// without depending on the metadata layer; re-exported here because the
/// catalog API is generic over it.
pub use lakesoul_common::CatalogSegment;

/// One IVF segment file referenced by a vector index commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct VectorSegmentEntry {
    pub cluster_id: u32,
    pub segment_version: u32,
    pub filename: String,
    pub num_vectors: u32,
    pub file_size: u64,
    /// Data files whose vectors this segment indexed.  Empty for segments
    /// written before coverage tracking.
    #[serde(default)]
    pub data_files: Vec<String>,
    /// Catalog revision this segment was published at (0 = legacy/unknown).
    #[serde(default)]
    pub birth_version: u64,
}

impl CatalogSegment for VectorSegmentEntry {
    fn filename(&self) -> &str {
        &self.filename
    }

    fn data_files(&self) -> &[String] {
        &self.data_files
    }

    fn sort_key(&self) -> (u64, u64) {
        (self.cluster_id as u64, self.segment_version as u64)
    }
}

/// Catalog of the vector index kind.
pub type VectorCatalog = IndexCatalog<VectorSegmentEntry>;

/// One indexed data file and the newest catalog revision whose artifacts
/// indexed it.
///
/// Coverage is recorded once per commit instead of being repeated inside every
/// segment descriptor: one incremental pass writes a segment per dirty cluster,
/// and each of them used to repeat the complete input file list, which grew a
/// hot shard's commit metadata into tens of megabytes and blocked the worker's
/// bounded consolidation budget.
///
/// `birth_version` preserves the row-ranking rule: when two artifacts carry the
/// same key, the row whose file was indexed at the newer revision wins, and the
/// rank of a file is the maximum birth version of the artifacts covering it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoveredDataFile {
    pub path: String,
    #[serde(default)]
    pub birth_version: u64,
}

/// Covered file names of one commit, in the spelling the build recorded.
pub fn coverage_names(coverage: &[CoveredDataFile]) -> Vec<&str> {
    coverage.iter().map(|file| file.path.as_str()).collect()
}

/// File name to newest indexing revision, preserving row-ranking semantics.
pub fn coverage_ranks(
    coverage: &[CoveredDataFile],
) -> std::collections::BTreeMap<&str, u64> {
    let mut ranks = std::collections::BTreeMap::new();
    for file in coverage {
        let rank = ranks.entry(file.path.as_str()).or_insert(0u64);
        *rank = (*rank).max(file.birth_version);
    }
    ranks
}

/// Whether a background catch-up may publish a proof that lags the live DATA
/// frontier.
///
/// Measured tradeoff (real Vortex, 100k x 128, 4 buckets): allowing it cut the
/// last-ACK drain from 1249 ms to a 1005 ms median (0 deferrals, 8 publications
/// per shard instead of 2) but raised the write P95 from 9.7 ms to 15.3 ms and
/// P99 to 24.6 ms because the extra publication transactions compete with the
/// writer. It therefore stays an explicit opt-in until the publication cadence
/// is throttled and re-measured; the default keeps the strict frontier.
fn lagging_publication_enabled() -> bool {
    std::env::var("LAKESOUL_VECTOR_LAGGING_PUBLICATION")
        .map(|value| value != "0")
        .unwrap_or(false)
}

fn background_source_frontier() -> crate::index_source::SourceFrontier {
    if lagging_publication_enabled() {
        crate::index_source::SourceFrontier::AllowLag
    } else {
        crate::index_source::SourceFrontier::Exact
    }
}

/// A resolved commit of an index shard.
#[derive(Debug, Clone)]
pub struct IndexCommitView<S> {
    pub shard_id: i64,
    pub commit_id: i64,
    pub generation: u64,
    pub version: u64,
    /// Serialized index header (dim/padded_dim/metric/rotator/…).
    pub header: Vec<u8>,
    /// Every segment of the current generation up to `version`.
    pub segments: Vec<S>,
    /// Shard-level data-file coverage recorded by the writer. `None` means the
    /// coverage must be reconstructed from the segment descriptors (legacy
    /// commits) or is unknown.
    pub covered_files: Option<Vec<CoveredDataFile>>,
    /// Head object key of the durable mutation chain, if any.
    pub mutation_head: Option<String>,
    /// Number of mutation objects in the chain.
    pub mutation_records: u32,
}

/// How a commit advances the index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitMode {
    /// Append delta segments within the current generation.
    Delta,
    /// Publish a complete replacement as a new generation.
    Rebuild,
}

/// Publication options for a vector commit with exact source evidence.
/// Source validation and index insertion commit or roll back together.
pub struct IndexSourcePublication<'a> {
    pub mode: CommitMode,
    pub expected: (u64, u64),
    pub mutation_head: Option<String>,
    pub mutation_records: u32,
    pub source: &'a crate::index_source::IndexSourceSnapshot,
}

/// A staged, physical-only delta-run replacement. The caller must keep the
/// exact cut read lease alive through publication. Native DATA and its source
/// frontier are never published by this operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VectorReplacementMode {
    Runs,
    Clusters,
    Layout,
    Repack,
}

/// Cluster-layout replacement: split one cluster into two new ids, or merge
/// several clusters into one, with a new header/selector reference.
pub struct VectorClusterRepack<'a> {
    pub cut: &'a IndexCommitView<VectorSegmentEntry>,
    pub cut_lease_id: Uuid,
    pub selected: &'a [VectorSegmentEntry],
    pub replacements: &'a [VectorSegmentEntry],
    pub staging_prefix: &'a str,
}

pub struct VectorClusterLayoutReplacement<'a> {
    pub cut: &'a IndexCommitView<VectorSegmentEntry>,
    pub cut_lease_id: Uuid,
    /// New header bytes (must carry the selector path for the new layout).
    pub header: &'a [u8],
    pub selected: &'a [VectorSegmentEntry],
    pub replacements: &'a [VectorSegmentEntry],
    pub staging_prefix: &'a str,
}

pub struct VectorRunReplacement<'a> {
    pub cut: &'a IndexCommitView<VectorSegmentEntry>,
    pub cut_lease_id: Uuid,
    pub selected: &'a [VectorSegmentEntry],
    pub replacements: &'a [VectorSegmentEntry],
    pub staging_prefix: &'a str,
}

/// Per-cluster drift statistics of a vector index's current view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterIndexStat {
    pub cluster_id: u32,
    pub base_vectors: usize,
    pub delta_vectors: usize,
}

impl ClusterIndexStat {
    /// `delta_vectors / base_vectors`; `∞` when only deltas exist.
    pub fn delta_ratio(&self) -> f32 {
        if self.base_vectors == 0 {
            if self.delta_vectors == 0 {
                0.0
            } else {
                f32::INFINITY
            }
        } else {
            self.delta_vectors as f32 / self.base_vectors as f32
        }
    }
}

impl IndexCommitView<VectorSegmentEntry> {
    /// Per-cluster drift statistics of this already resolved commit.
    ///
    /// Reusing the pinned view avoids a second catalog read and keeps the
    /// rebuild decision tied to the same generation and version as the build.
    pub fn cluster_stats(&self) -> Vec<ClusterIndexStat> {
        let mut stats = std::collections::BTreeMap::new();
        for segment in &self.segments {
            let entry = stats.entry(segment.cluster_id).or_insert(ClusterIndexStat {
                cluster_id: segment.cluster_id,
                base_vectors: 0,
                delta_vectors: 0,
            });
            if segment.segment_version == 0 {
                entry.base_vectors += segment.num_vectors as usize;
            } else {
                entry.delta_vectors += segment.num_vectors as usize;
            }
        }
        stats.into_values().collect()
    }
}

/// What a garbage collection pass did (and which files must survive).
#[derive(Debug, Clone, Default)]
pub struct GcShardPlan {
    pub current_generation: Option<u64>,
    pub deleted_commit_rows: u64,
    pub deleted_lease_rows: u64,
    /// Segment filenames still referenced by retained commits.
    pub retained_filenames: Vec<String>,
    /// Generations still referenced by current or leased commit rows.
    pub retained_generations: Vec<u64>,
    /// Segment filenames that became unreferenced in this pass.
    pub removed_filenames: Vec<String>,
    /// Relative object prefixes protected by active maintenance staging leases.
    pub protected_object_prefixes: Vec<String>,
    /// Generations whose rows were dropped in this pass.  Mutation sidecars
    /// under `_mutations/g{generation}/` may be deleted with their
    /// generation.
    pub removed_generations: Vec<u64>,
}

/// Metadata identity checked before admitting an explicitly coordinated vector GC page.
#[derive(Debug, Clone, Copy)]
pub struct VectorGcAdmission<'a> {
    pub table_id: &'a str,
    pub table_path: &'a str,
    pub table_properties: &'a serde_json::Value,
    pub column: &'a str,
    pub index_epoch: u64,
}

/// Shared connection state of a catalog; non-generic so [`LeaseHandle`] can
/// release itself without knowing the segment payload type.
struct CatalogCore {
    // Clone the pool while briefly holding this configuration mutex; never
    // retain it across PostgreSQL lock waits, GC IO, or publication.
    client: Arc<Mutex<PooledClient>>,
    max_retry: usize,
    kind: IndexKind,
}

/// Process-wide guard so the control-plane tables are created at most once
/// per process even when `script/meta_init.sql` was not re-applied.
static TABLES_INIT: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();

impl CatalogCore {
    /// Verify that the control-plane tables exist (once per process).
    async fn ensure_tables(&self) -> Result<()> {
        TABLES_INIT
            .get_or_try_init(|| self.init_tables())
            .await
            .map(|_| ())
    }

    async fn init_tables(&self) -> Result<()> {
        let installed: Option<bool> = {
            let guard = self.client.lock().await.clone();
            guard
                .query_opt(
                    "select to_regclass('index_shard') is not null",
                    QueryType::RW,
                    &[],
                )
                .await?
                .map(|row| row.get(0))
        };
        if installed != Some(true) {
            return Err(LakeSoulMetaDataError::Other(
                std::io::Error::other(
                    "the index metadata tables are missing; initialize the metadata \
                     database with script/meta_init.sql and run \
                     script/metadata_migrate.py migrate",
                )
                .into(),
            ));
        }
        Ok(())
    }

    async fn release_lease(&self, lease_id: Uuid) -> Result<()> {
        let guard = self.client.lock().await.clone();
        guard
            .execute(
                "delete from index_lease where lease_id = $1",
                QueryType::RW,
                &[&lease_id],
            )
            .await?;
        Ok(())
    }
}

/// A reader lease.  Dropping it releases the row on a best-effort basis;
/// the TTL is the hard bound.
pub struct LeaseHandle {
    core: Arc<CatalogCore>,
    pub lease_id: Uuid,
    pub generation: u64,
    pub version: u64,
    released: bool,
}

impl std::fmt::Debug for LeaseHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseHandle")
            .field("lease_id", &self.lease_id)
            .field("generation", &self.generation)
            .field("version", &self.version)
            .finish()
    }
}

impl LeaseHandle {
    /// Release the lease explicitly.
    pub async fn release(mut self) -> Result<()> {
        self.released = true;
        self.core.release_lease(self.lease_id).await
    }

    /// Whether the lease row is still held by this handle.
    pub fn is_held(&self) -> bool {
        !self.released
    }
}

impl Drop for LeaseHandle {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        // Drop cannot await; fire and forget on the current runtime when
        // there is one, otherwise rely on the lease TTL.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let core = self.core.clone();
            let lease_id = self.lease_id;
            let kind = self.core.kind;
            handle.spawn(async move {
                if let Err(error) = core.release_lease(lease_id).await {
                    tracing::warn!("failed to release {kind} index lease: {error}");
                }
            });
        }
    }
}

/// Process-wide cache of resolved views, so warm queries only pay for a
/// cheap commit-id check instead of fetching the (potentially large)
/// segment list.  Entries are type-erased because one process may hold
/// catalogs of several kinds.
type CachedView = Arc<dyn Any + Send + Sync>;

static VIEW_CACHE: LazyLock<Mutex<HashMap<(IndexKind, String), CachedView>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// PostgreSQL-backed index catalog for one [`IndexKind`].
pub struct IndexCatalog<S: CatalogSegment> {
    core: Arc<CatalogCore>,
    _marker: PhantomData<fn() -> S>,
}

impl<S: CatalogSegment> Clone for IndexCatalog<S> {
    fn clone(&self) -> Self {
        Self {
            core: self.core.clone(),
            _marker: PhantomData,
        }
    }
}

impl<S: CatalogSegment> std::fmt::Debug for IndexCatalog<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexCatalog")
            .field("kind", &self.core.kind)
            .finish()
    }
}

impl<S: CatalogSegment> IndexCatalog<S> {
    fn from_pooled(
        client: Arc<Mutex<PooledClient>>,
        max_retry: usize,
        kind: IndexKind,
    ) -> Self {
        Self {
            core: Arc::new(CatalogCore {
                client,
                max_retry,
                kind,
            }),
            _marker: PhantomData,
        }
    }

    /// The index kind this catalog is scoped to.
    pub fn kind(&self) -> IndexKind {
        self.core.kind
    }

    /// Verify that the control-plane tables exist.
    pub async fn init_tables(&self) -> Result<()> {
        self.core.init_tables().await
    }

    pub(crate) async fn ensure_tables(&self) -> Result<()> {
        self.core.ensure_tables().await
    }

    /// Resolve the current commit of a shard, if any.
    pub async fn resolve(
        &self,
        index_prefix: &str,
    ) -> Result<Option<IndexCommitView<S>>> {
        self.core.ensure_tables().await?;
        let guard = self.core.client.lock().await.clone();
        resolve_with(&guard, self.core.kind, index_prefix).await
    }

    /// Resolve for the query hot path: check the commit id cheaply and only
    /// fetch header/segments when the process has not seen this commit yet.
    pub async fn resolve_cached(
        &self,
        index_prefix: &str,
    ) -> Result<Option<IndexCommitView<S>>> {
        self.core.ensure_tables().await?;
        let kind = self.core.kind;
        let guard = self.core.client.lock().await.clone();
        let current: Option<i64> = guard
            .query_opt(
                "select commit_id from index_commit c \
                 join index_shard sh using (shard_id) \
                 where sh.kind = $1 and sh.index_prefix = $2 \
                 order by generation desc, version desc limit 1",
                QueryType::RO,
                &[&kind.as_str(), &index_prefix],
            )
            .await?
            .map(|row| row.get(0));
        let Some(commit_id) = current else {
            return Ok(None);
        };
        let cache_key = (kind, index_prefix.to_string());
        {
            let cache = VIEW_CACHE.lock().await;
            if let Some(entry) = cache.get(&cache_key)
                && let Some(view) = entry.downcast_ref::<IndexCommitView<S>>()
                && view.commit_id == commit_id
            {
                return Ok(Some(view.clone()));
            }
        }
        let view = resolve_with(&guard, kind, index_prefix).await?;
        if let Some(view) = &view {
            let mut cache = VIEW_CACHE.lock().await;
            // Keep the map bounded by the number of live shards.
            if cache.len() > 4096 {
                cache.clear();
            }
            cache.insert(cache_key, Arc::new(view.clone()));
        }
        Ok(view)
    }

    /// Resolve the current commits of several shards with one catalog round
    /// trip.
    ///
    /// Same freshness contract as [`resolve_cached`](Self::resolve_cached):
    /// every call reads the current commit id of every shard, and only the
    /// header/segments of a commit this process has not seen yet are fetched.
    /// The vector search scan resolves one shard per bucket, so batching the
    /// lookup turns N round trips per query into one.
    pub async fn resolve_cached_many(
        &self,
        index_prefixes: &[String],
    ) -> Result<HashMap<String, Option<Arc<IndexCommitView<S>>>>> {
        self.core.ensure_tables().await?;
        let kind = self.core.kind;
        let mut result: HashMap<String, Option<Arc<IndexCommitView<S>>>> =
            HashMap::with_capacity(index_prefixes.len());
        if index_prefixes.is_empty() {
            return Ok(result);
        }
        let prefixes: Vec<String> = index_prefixes.to_vec();
        let guard = self.core.client.lock().await.clone();
        // A left join keeps one row per requested prefix, so a shard without
        // a commit resolves to `None` exactly like the single-shard call.
        let rows = guard
            .query(
                "select p.prefix, c.commit_id \
                 from unnest($2::text[]) as p(prefix) \
                 left join index_shard sh \
                   on sh.kind = $1 and sh.index_prefix = p.prefix \
                 left join lateral (select commit_id from index_commit \
                                    where shard_id = sh.shard_id \
                                    order by generation desc, version desc \
                                    limit 1) c on true",
                QueryType::RO,
                &[&kind.as_str(), &prefixes],
            )
            .await?;
        let mut current: HashMap<String, i64> = HashMap::with_capacity(rows.len());
        for row in &rows {
            if let Some(commit_id) = row.get::<usize, Option<i64>>(1) {
                current.insert(row.get(0), commit_id);
            }
        }
        for prefix in index_prefixes {
            let Some(&commit_id) = current.get(prefix) else {
                result.insert(prefix.clone(), None);
                continue;
            };
            // Reuse the cached view only when it is exactly the commit the
            // catalog just reported; a moved commit resolves in full below.
            // The view is shared by `Arc` so a warm query does not clone the
            // (potentially thousand-entry) segment list per shard.
            let cache_key = (kind, prefix.clone());
            let cached = {
                let cache = VIEW_CACHE.lock().await;
                cache.get(&cache_key).and_then(|entry| {
                    let view = entry.downcast_ref::<IndexCommitView<S>>()?;
                    if view.commit_id != commit_id {
                        return None;
                    }
                    entry.clone().downcast::<IndexCommitView<S>>().ok()
                })
            };
            let view = match cached {
                Some(view) => Some(view),
                None => {
                    let resolved = resolve_with(&guard, kind, prefix).await?;
                    match resolved {
                        Some(view) => {
                            let view = Arc::new(view);
                            let mut cache = VIEW_CACHE.lock().await;
                            // Keep the map bounded by the number of live
                            // shards.
                            if cache.len() > 4096 {
                                cache.clear();
                            }
                            cache.insert(cache_key, view.clone() as CachedView);
                            Some(view)
                        }
                        None => None,
                    }
                }
            };
            result.insert(prefix.clone(), view);
        }
        Ok(result)
    }

    /// Publish a commit and return the refreshed view.
    ///
    /// Retries against the concurrent view on a unique violation.
    pub async fn commit(
        &self,
        index_prefix: &str,
        header: &[u8],
        segments: &[S],
        mode: CommitMode,
    ) -> Result<IndexCommitView<S>> {
        self.core.ensure_tables().await?;
        let kind = self.core.kind;
        let mut last_error: Option<LakeSoulMetaDataError> = None;
        for _ in 0..self.core.max_retry.max(1) {
            let guard = self.core.client.lock().await.clone();
            let shard_id = ensure_shard(&guard, kind, index_prefix).await?;
            match try_commit::<S>(
                &guard,
                kind,
                index_prefix,
                shard_id,
                header,
                segments,
                mode,
                None,
                None,
                0,
                None,
                None,
                None,
                crate::index_source::SourceFrontier::Exact,
            )
            .await
            {
                Ok(view) => return Ok(view),
                Err(error) if is_unique_violation(&error) => {
                    last_error = Some(error);
                    continue;
                }
                Err(error) => return Err(error),
            }
        }
        Err(last_error.unwrap_or_else(|| {
            LakeSoulMetaDataError::Internal(format!(
                "{kind} index commit exceeded its retry budget"
            ))
        }))
    }

    /// Publish a commit together with its mutation-chain head.
    ///
    /// `expected` guards against publishing a mutation object that was
    /// computed from a stale view.  Unlike [`commit`], this is not retried
    /// internally: a stale view yields
    /// [`LakeSoulMetaDataError::IndexVersionConflict`] so the caller can
    /// rewrite its sidecar object at the new revision and try again.
    ///
    /// Empty `segments` are allowed so a delete-only mutation can be
    /// published.  [`CommitMode::Rebuild`] always clears the mutation chain.
    pub async fn commit_with_mutations(
        &self,
        index_prefix: &str,
        header: &[u8],
        segments: &[S],
        mode: CommitMode,
        expected: (u64, u64),
        mutation_head: Option<String>,
        mutation_records: u32,
    ) -> Result<IndexCommitView<S>> {
        self.core.ensure_tables().await?;
        let kind = self.core.kind;
        let guard = self.core.client.lock().await.clone();
        let shard_id = ensure_shard(&guard, kind, index_prefix).await?;
        match try_commit::<S>(
            &guard,
            kind,
            index_prefix,
            shard_id,
            header,
            segments,
            mode,
            Some(expected),
            mutation_head,
            mutation_records,
            None,
            None,
            None,
            crate::index_source::SourceFrontier::Exact,
        )
        .await
        {
            Ok(view) => Ok(view),
            Err(error) if is_unique_violation(&error) => {
                // Another writer landed between validation and insert.
                let actual = resolve_with(&guard, kind, index_prefix)
                    .await
                    .ok()
                    .flatten()
                    .map(|view: IndexCommitView<S>| (view.generation, view.version))
                    .unwrap_or((0, 0));
                Err(LakeSoulMetaDataError::IndexVersionConflict {
                    expected_generation: expected.0,
                    expected_version: expected.1,
                    actual_generation: actual.0,
                    actual_version: actual.1,
                })
            }
            Err(error) => Err(error),
        }
    }

    /// Publish a vector commit and its exact source proof in one transaction.
    /// This transaction publishes derived index metadata only. Native data
    /// publication stays independent; readers must recheck the exact proof.
    /// Index objects must already have been prepared outside the transaction.
    pub async fn commit_with_source(
        &self,
        index_prefix: &str,
        header: &[u8],
        segments: &[S],
        publication: IndexSourcePublication<'_>,
    ) -> Result<IndexCommitView<S>> {
        self.commit_source_inner(
            index_prefix,
            header,
            segments,
            publication,
            None,
            None,
            crate::index_source::SourceFrontier::Exact,
        )
        .await
    }

    /// Source-fenced publication by a durable maintenance owner. A lost claim
    /// rolls back the complete index/proof transaction, including after waits.
    pub async fn commit_claimed_source(
        &self,
        index_prefix: &str,
        header: &[u8],
        segments: &[S],
        publication: IndexSourcePublication<'_>,
        claim: &crate::maintenance::MaintenanceClaim,
    ) -> Result<IndexCommitView<S>> {
        self.commit_source_inner(
            index_prefix,
            header,
            segments,
            publication,
            Some(claim),
            None,
            crate::index_source::SourceFrontier::Exact,
        )
        .await
    }

    /// Source-fenced publication by a durable maintenance owner that records
    /// shard-level coverage once per commit.
    pub async fn commit_claimed_source_coverage(
        &self,
        index_prefix: &str,
        header: &[u8],
        segments: &[S],
        publication: IndexSourcePublication<'_>,
        claim: &crate::maintenance::MaintenanceClaim,
        covered_files: &[CoveredDataFile],
    ) -> Result<IndexCommitView<S>> {
        self.commit_source_inner(
            index_prefix,
            header,
            segments,
            publication,
            Some(claim),
            Some(covered_files),
            background_source_frontier(),
        )
        .await
    }

    async fn commit_source_inner(
        &self,
        index_prefix: &str,
        header: &[u8],
        segments: &[S],
        publication: IndexSourcePublication<'_>,
        claim: Option<&crate::maintenance::MaintenanceClaim>,
        covered_files: Option<&[CoveredDataFile]>,
        frontier: crate::index_source::SourceFrontier,
    ) -> Result<IndexCommitView<S>> {
        if let Some(claim) = claim {
            if claim.table_id != publication.source.table_id
                || claim.partition_desc != publication.source.partition_desc
                || claim.source_version > publication.source.source_partition_version
                || claim.index_epoch > publication.source.index_epoch
            {
                return Err(LakeSoulMetaDataError::CommitConflict(
                    "maintenance claim does not cover the prepared source shard".into(),
                ));
            }
        }
        self.core.ensure_tables().await?;
        let kind = self.core.kind;
        if kind != IndexKind::Vector {
            return Err(LakeSoulMetaDataError::Internal(
                "verified source publication currently supports vector indexes only"
                    .into(),
            ));
        }
        let guard = self.core.client.lock().await.clone();
        let shard_id = ensure_shard(&guard, kind, index_prefix).await?;
        try_commit::<S>(
            &guard,
            kind,
            index_prefix,
            shard_id,
            header,
            segments,
            publication.mode,
            Some(publication.expected),
            publication.mutation_head,
            publication.mutation_records,
            Some(publication.source),
            covered_files,
            claim,
            frontier,
        )
        .await
    }

    /// Same as [`commit_with_source`], recording shard-level coverage once per
    /// commit instead of repeating the input file list in every descriptor.
    pub async fn commit_with_source_coverage(
        &self,
        index_prefix: &str,
        header: &[u8],
        segments: &[S],
        publication: IndexSourcePublication<'_>,
        covered_files: &[CoveredDataFile],
    ) -> Result<IndexCommitView<S>> {
        self.commit_source_inner(
            index_prefix,
            header,
            segments,
            publication,
            None,
            Some(covered_files),
            background_source_frontier(),
        )
        .await
    }

    /// Age in milliseconds of the shard's current commit, used by the
    /// background catch-up to keep its publication cadence bounded.
    ///
    /// Restart-safe on purpose: the timestamp comes from the catalog row, so a
    /// worker restart cannot bypass the throttle and publish a burst.
    pub async fn head_commit_age_millis(
        &self,
        index_prefix: &str,
    ) -> Result<Option<i64>> {
        let guard = self.core.client.lock().await.clone();
        let row = guard
            .query_opt(
                "select pg_catalog.floor(extract(epoch from \
                    (pg_catalog.clock_timestamp() - c.created_at)) * 1000)::pg_catalog.int8 \
                 from index_shard s \
                 join lateral (select created_at from index_commit where shard_id = s.shard_id \
                               order by generation desc, version desc limit 1) c on true \
                 where s.kind = $1 and s.index_prefix = $2",
                QueryType::RO,
                &[&self.core.kind.as_str(), &index_prefix],
            )
            .await?;
        Ok(row.map(|row| row.try_get(0)).transpose()?)
    }

    /// Primary-only source proof access for verified snapshot consumers.
    pub async fn source_store(&self) -> crate::index_source::IndexSourceStore {
        crate::index_source::IndexSourceStore::new(self.core.client.lock().await.clone())
    }

    /// Acquire a reader lease for the shard's current commit.
    ///
    /// Returns `Ok(None)` when the shard has no commit yet.
    pub async fn acquire_lease(
        &self,
        index_prefix: &str,
        ttl: Duration,
        owner: &str,
    ) -> Result<Option<LeaseHandle>> {
        self.core.ensure_tables().await?;
        let kind = self.core.kind;
        let guard = self.core.client.lock().await.clone();
        let mut conn = guard.get(QueryType::RW).await?;
        let tx = conn.transaction().await?;
        if kind == IndexKind::Vector {
            // Serialize vector legacy-lease acquisition with retirement before
            // resolving its generation. Native/text lease semantics are unchanged.
            read_lease::lock_index_prefix(&tx, kind, index_prefix).await?;
        }

        let Some((shard_id, commit)) = current_commit(&tx, kind, index_prefix).await?
        else {
            tx.commit().await?;
            return Ok(None);
        };
        // Opportunistically drop expired leases while holding the shard.
        tx.execute(
            "delete from index_lease where shard_id = $1 and expires_at <= now()",
            &[&shard_id],
        )
        .await?;

        let lease_id = Uuid::new_v4();
        tx.execute(
            "insert into index_lease \
             (lease_id, shard_id, generation, version, owner, expires_at) \
             values ($1, $2, $3, $4, $5, now() + make_interval(secs => $6))",
            &[
                &lease_id,
                &shard_id,
                &to_i64(commit.generation),
                &to_i64(commit.version),
                &owner,
                &ttl.as_secs_f64(),
            ],
        )
        .await?;
        tx.commit().await?;

        Ok(Some(LeaseHandle {
            core: self.core.clone(),
            lease_id,
            generation: commit.generation,
            version: commit.version,
            released: false,
        }))
    }

    /// Extend a lease; returns `false` when the row no longer exists.
    pub async fn renew_lease(&self, lease: &LeaseHandle, ttl: Duration) -> Result<bool> {
        let guard = self.core.client.lock().await.clone();
        let updated = guard
            .execute(
                "update index_lease set expires_at = now() + make_interval(secs => $2) \
                 where lease_id = $1",
                QueryType::RW,
                &[&lease.lease_id, &ttl.as_secs_f64()],
            )
            .await?;
        Ok(updated > 0)
    }

    /// Delete expired leases, drop generations superseded longer than
    /// `grace` ago (keeping the newest `keep_generations`), and report the
    /// segment files that must survive.
    ///
    /// Object deletion itself is left to the caller: it lists the segment
    /// files under the shard prefix and removes every object that is not in
    /// [`GcShardPlan::retained_filenames`] and older than `grace`.
    pub async fn gc_shard(
        &self,
        index_prefix: &str,
        grace: Duration,
        keep_generations: usize,
    ) -> Result<GcShardPlan> {
        self.with_gc_cleanup(index_prefix, grace, keep_generations, |plan| async {
            Ok(plan)
        })
        .await
    }

    /// Run a physical sweep under the same lock as publication and lease
    /// acquisition. A GC plan alone is insufficient: a writer could publish
    /// a new generation between planning and an unreferenced-object sweep.
    pub async fn with_gc_cleanup<T, F, Fut>(
        &self,
        index_prefix: &str,
        grace: Duration,
        keep_generations: usize,
        cleanup: F,
    ) -> Result<T>
    where
        F: FnOnce(GcShardPlan) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.core.ensure_tables().await?;
        let kind = self.core.kind;
        let client = self.core.client.lock().await.primary_only();
        let mut conn = client.get(QueryType::RW).await?;
        let tx = conn
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
            .start()
            .await?;
        read_lease::lock_index_prefix(&tx, kind, index_prefix).await?;
        let protected_object_prefixes = if kind == IndexKind::Vector {
            crate::maintenance::active_staging_prefixes_in_transaction(&tx, index_prefix)
                .await?
        } else {
            Vec::new()
        };

        let shard_id: Option<i64> = tx
            .query_opt(
                "select shard_id from index_shard \
                 where kind = $1 and index_prefix = $2",
                &[&kind.as_str(), &index_prefix],
            )
            .await?
            .map(|row| row.get(0));
        let Some(shard_id) = shard_id else {
            // Exact pins can survive a logical drop. Do not let the vector
            // sweep use an empty retention plan while such a pin remains.
            if kind == IndexKind::Vector {
                check_vector_pins_without_commits(&tx, index_prefix).await?;
            }
            let result = cleanup(GcShardPlan {
                protected_object_prefixes,
                ..Default::default()
            })
            .await?;
            tx.commit().await?;
            return Ok(result);
        };

        let mut deleted_lease_rows = tx
            .execute(
                "delete from index_lease where shard_id = $1 and expires_at <= clock_timestamp()",
                &[&shard_id],
            )
            .await?;
        deleted_lease_rows += tx
            .execute(
                "delete from index_read_lease where kind = $1 and index_prefix = $2 \
             and expires_at <= clock_timestamp()",
                &[&kind.as_str(), &index_prefix],
            )
            .await?;

        let current_generation: Option<i64> = tx
            .query_opt(
                "select generation from index_commit where shard_id = $1 \
                 order by generation desc, version desc limit 1",
                &[&shard_id],
            )
            .await?
            .map(|row| row.get(0));
        let Some(current_generation) = current_generation else {
            if kind == IndexKind::Vector {
                check_vector_pins_without_commits(&tx, index_prefix).await?;
            }
            let result = cleanup(GcShardPlan {
                deleted_lease_rows,
                protected_object_prefixes,
                ..Default::default()
            })
            .await?;
            tx.commit().await?;
            return Ok(result);
        };
        let keep = keep_generations.max(1) as i64;
        let cutoff = current_generation - keep + 1;

        // Keep leases that survived expiry pruning for the whole vector GC
        // pass. Rechecking expiry can miss a concurrent renewal still
        // committing when the old expiry is reached.
        let removable: Vec<i64> = tx
            .query(
                "select distinct generation from index_commit \
                 where shard_id = $1 and generation < $2 \
                   and superseded_at is not null and superseded_at <= clock_timestamp() - make_interval(secs => $3) \
                   and generation not in \
                       (select generation from index_lease \
                        where shard_id = $1 and ($4 = 'vector' or expires_at > clock_timestamp()) \
                        union select generation from index_read_lease \
                        where kind = $4 and index_prefix = $5 \
                          and ($4 = 'vector' or expires_at > clock_timestamp()))",
                &[&shard_id, &cutoff, &grace.as_secs_f64(), &kind.as_str(), &index_prefix],
            )
            .await?
            .into_iter()
            .map(|row| row.get(0))
            .collect();

        // An empty generation filter means all retained rows to the helper;
        // it must not make a no-op GC report current objects as removed.
        let removed = if kind == IndexKind::Vector && removable.is_empty() {
            Vec::new()
        } else {
            collect_filenames::<S>(&tx, shard_id, &removable).await?
        };

        let deleted_commit_rows = if removable.is_empty() {
            0
        } else {
            let mut deleted = 0;
            for generation in &removable {
                deleted += tx
                    .execute(
                        "delete from index_commit where shard_id = $1 and generation = $2",
                        &[&shard_id, generation],
                    )
                    .await?;
            }
            deleted
        };

        let retained = if kind == IndexKind::Vector {
            collect_vector_retained_filenames::<S>(&tx, shard_id, index_prefix).await?
        } else {
            collect_filenames::<S>(&tx, shard_id, &[]).await?
        };
        let retained_generations = if kind == IndexKind::Vector {
            tx.query("select distinct generation from index_commit where shard_id=$1 order by generation", &[&shard_id]).await?
                .into_iter().map(|row| row.get::<_, i64>(0) as u64).collect()
        } else {
            Vec::new()
        };
        let result = cleanup(GcShardPlan {
            current_generation: Some(current_generation as u64),
            deleted_commit_rows,
            deleted_lease_rows,
            retained_filenames: retained,
            retained_generations,
            removed_filenames: removed,
            protected_object_prefixes,
            removed_generations: removable
                .iter()
                .map(|generation| *generation as u64)
                .collect(),
        })
        .await?;
        tx.commit().await?;
        Ok(result)
    }

    /// Delete every shard of this kind whose `index_prefix` lives under
    /// `directory` (used when a table or partition is dropped).
    ///
    /// `directory` is normalized with [`normalize_index_prefix`] and matched
    /// with a trailing slash so sibling paths with a shared prefix are not
    /// affected.
    pub async fn delete_under_prefix(&self, directory: &str) -> Result<u64> {
        self.core.ensure_tables().await?;
        let normalized = normalize_index_prefix(directory);
        if normalized.is_empty() {
            return Ok(0);
        }
        let kind = self.core.kind;
        let pattern = format!("{}/", normalized.trim_end_matches('/'));
        let guard = self.core.client.lock().await.clone();
        let deleted = guard
            .execute(
                "delete from index_shard \
                 where kind = $1 and left(index_prefix, length($2)) = $2",
                QueryType::RW,
                &[&kind.as_str(), &pattern],
            )
            .await?;
        Ok(deleted)
    }

    /// List every shard prefix of this kind under `directory`.
    pub async fn list_shards_under(&self, directory: &str) -> Result<Vec<String>> {
        self.core.ensure_tables().await?;
        let normalized = normalize_index_prefix(directory);
        let normalized = normalized.trim_end_matches('/');
        if normalized.is_empty() {
            return Ok(Vec::new());
        }
        let kind = self.core.kind;
        let pattern = format!("{normalized}/");
        let guard = self.core.client.lock().await.clone();
        let rows = guard
            .query(
                "select index_prefix from index_shard \
                 where kind = $1 and left(index_prefix, length($2)) = $2 \
                 order by index_prefix",
                QueryType::RO,
                &[&kind.as_str(), &pattern],
            )
            .await?;
        Ok(rows.into_iter().map(|row| row.get(0)).collect())
    }

    /// Delete all commits, leases and the shard row of a single prefix.
    pub async fn delete_shard(&self, index_prefix: &str) -> Result<u64> {
        self.core.ensure_tables().await?;
        let kind = self.core.kind;
        let client = self.core.client.lock().await.primary_only();
        let mut conn = client.get(QueryType::RW).await?;
        let tx = conn
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
            .start()
            .await?;
        read_lease::lock_index_prefix(&tx, kind, index_prefix).await?;
        let deleted = tx
            .execute(
                "delete from index_shard where kind = $1 and index_prefix = $2",
                &[&kind.as_str(), &index_prefix],
            )
            .await?;
        tx.commit().await?;
        Ok(deleted)
    }

    /// Mark a shard as dropping.
    ///
    /// While the tombstone exists a concurrent build that still carries the
    /// old table property fails with [`LakeSoulMetaDataError::IndexDropped`]
    /// instead of recreating the shard.  The tombstone is removed by
    /// [`Self::clear_dropped`] once the drop's physical cleanup has run.
    pub async fn mark_dropped(&self, index_prefix: &str, reason: &str) -> Result<()> {
        self.core.ensure_tables().await?;
        let kind = self.core.kind;
        let client = self.core.client.lock().await.primary_only();
        let mut conn = client.get(QueryType::RW).await?;
        let tx = conn
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
            .start()
            .await?;
        read_lease::lock_index_prefix(&tx, kind, index_prefix).await?;
        tx.execute(
            "insert into index_drop (kind, index_prefix, reason) \
             values ($1, $2, $3) \
             on conflict (kind, index_prefix) do update \
                set dropped_at = now(), reason = excluded.reason",
            &[&kind.as_str(), &index_prefix, &reason],
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Mark a shard as dropping as part of a specific drop job.
    pub async fn mark_dropped_for_job(
        &self,
        index_prefix: &str,
        reason: &str,
        drop_id: Uuid,
        state: &str,
    ) -> Result<()> {
        self.core.ensure_tables().await?;
        let kind = self.core.kind;
        let client = self.core.client.lock().await.primary_only();
        let mut conn = client.get(QueryType::RW).await?;
        let tx = conn
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
            .start()
            .await?;
        read_lease::lock_index_prefix(&tx, kind, index_prefix).await?;
        tx.execute(
            "insert into index_drop \
             (kind, index_prefix, reason, drop_id, state, updated_at) \
             values ($1, $2, $3, $4, $5, now()) \
             on conflict (kind, index_prefix) do update \
                set dropped_at = now(), reason = excluded.reason, \
                    drop_id = excluded.drop_id, state = excluded.state, \
                    updated_at = now()",
            &[&kind.as_str(), &index_prefix, &reason, &drop_id, &state],
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Advance one tombstone's drop state.
    pub async fn set_drop_state(&self, index_prefix: &str, state: &str) -> Result<u64> {
        self.core.ensure_tables().await?;
        let kind = self.core.kind;
        let guard = self.core.client.lock().await.clone();
        let updated = guard
            .execute(
                "update index_drop set state = $1, updated_at = now() \
                 where kind = $2 and index_prefix = $3",
                QueryType::RW,
                &[&state, &kind.as_str(), &index_prefix],
            )
            .await?;
        Ok(updated)
    }

    /// List tombstones in a non-terminal state under `directory`.
    pub async fn list_pending_drops_under(
        &self,
        directory: &str,
    ) -> Result<Vec<(String, Uuid)>> {
        self.core.ensure_tables().await?;
        let normalized = normalize_index_prefix(directory);
        let normalized = normalized.trim_end_matches('/');
        if normalized.is_empty() {
            return Ok(Vec::new());
        }
        let kind = self.core.kind;
        let pattern = format!("{normalized}/");
        let guard = self.core.client.lock().await.clone();
        let rows = guard
            .query(
                "select index_prefix, drop_id from index_drop \
                 where kind = $1 and left(index_prefix, length($2)) = $2 \
                   and drop_id is not null \
                   and state not in ('completed', 'tombstone_retained') \
                 order by index_prefix",
                QueryType::RO,
                &[&kind.as_str(), &pattern],
            )
            .await?;
        Ok(rows
            .into_iter()
            .map(|row| (row.get(0), row.get::<_, Uuid>(1)))
            .collect())
    }

    /// Remove the drop tombstone of one shard (after cleanup, or when an
    /// explicit rebuild claims the prefix).
    pub async fn clear_dropped(&self, index_prefix: &str) -> Result<u64> {
        self.core.ensure_tables().await?;
        let kind = self.core.kind;
        let client = self.core.client.lock().await.primary_only();
        let mut conn = client.get(QueryType::RW).await?;
        let tx = conn
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
            .start()
            .await?;
        read_lease::lock_index_prefix(&tx, kind, index_prefix).await?;
        let deleted = tx
            .execute(
                "delete from index_drop where kind = $1 and index_prefix = $2",
                &[&kind.as_str(), &index_prefix],
            )
            .await?;
        tx.commit().await?;
        Ok(deleted)
    }

    /// List every tombstoned prefix under `directory`.
    ///
    /// Tombstones are retained after a drop when the column declaration was
    /// removed, so a stale writer carrying the old property cannot recreate
    /// the index.  The object files can still be swept by a maintenance task.
    pub async fn list_dropped_under(&self, directory: &str) -> Result<Vec<String>> {
        self.core.ensure_tables().await?;
        let normalized = normalize_index_prefix(directory);
        let normalized = normalized.trim_end_matches('/');
        if normalized.is_empty() {
            return Ok(Vec::new());
        }
        let kind = self.core.kind;
        let pattern = format!("{normalized}/");
        let guard = self.core.client.lock().await.clone();
        let rows = guard
            .query(
                "select index_prefix from index_drop \
                 where kind = $1 and left(index_prefix, length($2)) = $2 \
                 order by index_prefix",
                QueryType::RO,
                &[&kind.as_str(), &pattern],
            )
            .await?;
        Ok(rows.into_iter().map(|row| row.get(0)).collect())
    }

    /// Whether a shard is currently marked as dropping.
    pub async fn is_dropped(&self, index_prefix: &str) -> Result<bool> {
        self.core.ensure_tables().await?;
        let kind = self.core.kind;
        let guard = self.core.client.lock().await.clone();
        let row = guard
            .query_opt(
                "select 1 from index_drop where kind = $1 and index_prefix = $2",
                QueryType::RO,
                &[&kind.as_str(), &index_prefix],
            )
            .await?;
        Ok(row.is_some())
    }
}

#[path = "vector_object_gc.rs"]
mod object_gc;
pub use object_gc::{RetiredVectorObject, VectorObjectRetirementBatch};

/// Vector-specific analysis on top of the generic catalog.
impl IndexCatalog<VectorSegmentEntry> {
    /// Low-level vector cleanup for explicitly coordinated use. Holds the
    /// vector-prefix lock across the cleanup callback and validates ownership,
    /// source proof, and history before admitting it. A callback doing slow I/O
    /// can delay callers that wait for the prefix while holding native locks.
    /// The periodic worker reports deferral at its metadata preflight.
    pub async fn with_vector_gc_cleanup<T, F, Fut>(
        &self,
        index_prefix: &str,
        grace: Duration,
        keep_generations: usize,
        expected: &VectorGcAdmission<'_>,
        cleanup: F,
    ) -> Result<Option<T>>
    where
        F: FnOnce(GcShardPlan) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        if self.core.kind != IndexKind::Vector {
            return Err(vector_replacement_conflict(
                "periodic GC requires a vector catalog",
            ));
        }
        self.core.ensure_tables().await?;
        let pool = self.core.client.lock().await.primary_only();
        let mut connection = pool.get(QueryType::RW).await?;
        let tx = connection
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
            .start()
            .await?;
        read_lease::lock_index_prefix(&tx, IndexKind::Vector, index_prefix).await?;
        let Some((shard_id, generation)) =
            vector_gc_current_owner(&tx, index_prefix, expected).await?
        else {
            tx.rollback().await?;
            return Ok(None);
        };
        if !vector_gc_history_fits(&tx, shard_id).await? {
            tx.rollback().await?;
            return Ok(None);
        }
        let protected_object_prefixes =
            crate::maintenance::active_staging_prefixes_in_transaction(&tx, index_prefix)
                .await?;

        // Treat every remaining lease row as protective, including expired
        // rows. Filtering by time could miss a concurrent renewal. Deleting
        // lease rows here could block the native clean-up expiry pass during I/O.
        let keep = i64::try_from(keep_generations.max(1)).unwrap_or(i64::MAX);
        let cutoff = generation.saturating_sub(keep - 1);
        let removable: Vec<i64> = tx
            .query(
                "select distinct c.generation from index_commit c where c.shard_id=$1 \
               and c.generation < $2 and c.superseded_at is not null \
               and c.superseded_at <= clock_timestamp() - make_interval(secs => $3) \
               and not exists (select 1 from index_commit newer where newer.shard_id=$1 \
                 and newer.generation=c.generation and newer.version>c.version) \
               and not exists (select 1 from index_lease l \
                 where l.shard_id=$1 and l.generation=c.generation) \
               and not exists (select 1 from index_read_lease l where l.kind='vector' \
                 and l.index_prefix=$4 and l.generation=c.generation)",
                &[&shard_id, &cutoff, &grace.as_secs_f64(), &index_prefix],
            )
            .await?
            .into_iter()
            .map(|row| row.get(0))
            .collect();

        let retained_filenames = collect_vector_retained_filenames_excluding::<
            VectorSegmentEntry,
        >(&tx, shard_id, index_prefix, &removable)
        .await?;
        let removed_filenames: Vec<String> = tx
            .query(
                "select distinct entry->>'filename' from index_commit c \
             join public.index_source_snapshot p on p.commit_id=c.commit_id \
             cross join lateral jsonb_array_elements(c.segments) entry \
             where c.shard_id=$1 and c.generation=any($2) \
               and c.superseded_at <= clock_timestamp() - make_interval(secs => $3) \
               and p.table_id=$4 and p.column_name=$5 and p.proof->>'table_path'=$6 \
               and p.protocol_version=$7 and p.visibility_complete \
               and jsonb_typeof(entry->'filename')='string'",
                &[
                    &shard_id,
                    &removable,
                    &grace.as_secs_f64(),
                    &expected.table_id,
                    &expected.column,
                    &crate::index_source::canonical_source_path(expected.table_path)?
                        .trim_end_matches('/'),
                    &crate::index_source::INDEX_SOURCE_PROTOCOL_VERSION,
                ],
            )
            .await?
            .into_iter()
            .map(|row| row.get::<_, String>(0))
            .filter(|name| safe_vector_staging_reference(name))
            .collect();
        // Keep retirement evidence for the next bounded page. Mutation
        // generations alone do not establish ownership of an exact object.
        let result = cleanup(GcShardPlan {
            current_generation: Some(generation as u64),
            retained_filenames,
            removed_filenames,
            protected_object_prefixes,
            ..Default::default()
        })
        .await?;
        tx.commit().await?;
        Ok(Some(result))
    }

    /// Uncached primary resolution for a vector exact-pin retry. This avoids
    /// repeatedly selecting a replica-stale CID before the primary pin fence.
    pub async fn resolve_vector_primary(
        &self,
        index_prefix: &str,
    ) -> Result<Option<IndexCommitView<VectorSegmentEntry>>> {
        if self.core.kind != IndexKind::Vector {
            return Err(vector_replacement_conflict(
                "primary vector resolution requires vector kind",
            ));
        }
        self.core.ensure_tables().await?;
        let primary = self.core.client.lock().await.primary_only();
        resolve_with(
            &primary,
            IndexKind::Vector,
            &normalize_index_prefix(index_prefix),
        )
        .await
    }

    /// Resolve one vector cut on the primary without transferring oversized
    /// descriptors to the worker. A later exact-CID pin still fences races.
    pub async fn resolve_vector_primary_bounded(
        &self,
        index_prefix: &str,
        max_segments: usize,
        max_metadata_bytes: u64,
    ) -> Result<Option<IndexCommitView<VectorSegmentEntry>>> {
        if self.core.kind != IndexKind::Vector
            || max_segments == 0
            || max_metadata_bytes == 0
        {
            return Err(vector_replacement_conflict(
                "invalid bounded vector resolution budget",
            ));
        }
        self.core.ensure_tables().await?;
        let primary = self.core.client.lock().await.primary_only();
        let max_segments = i64::try_from(max_segments)
            .map_err(|_| vector_replacement_conflict("vector segment budget overflow"))?;
        let max_bytes = i64::try_from(max_metadata_bytes).map_err(|_| {
            vector_replacement_conflict("vector metadata budget overflow")
        })?;
        let prefix = normalize_index_prefix(index_prefix);
        let row = primary.query_opt(
            "select s.shard_id,c.commit_id,c.generation,c.version, \
             case when jsonb_array_length(c.segments)::bigint<=$2 and octet_length(c.segments::text)::bigint+octet_length(c.header)::bigint<=$3 then c.header else null end as header, \
             case when jsonb_array_length(c.segments)::bigint<=$2 and octet_length(c.segments::text)::bigint+octet_length(c.header)::bigint<=$3 then c.segments else null end as segments, \
             c.mutation_head,c.mutation_records,jsonb_array_length(c.segments)::bigint as segment_count,octet_length(c.segments::text)::bigint+octet_length(c.header)::bigint as metadata_bytes, \
             c.covered_files \
             from index_shard s join lateral(select * from index_commit where shard_id=s.shard_id order by generation desc,version desc limit 1)c on true \
             where s.kind='vector' and s.index_prefix=$1 and not exists(select 1 from index_drop d where d.kind=s.kind and d.index_prefix=s.index_prefix)",
            QueryType::RO, &[&prefix,&max_segments,&max_bytes],
        ).await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let observed_segments: i64 = row.try_get(8)?;
        let observed_bytes: i64 = row.try_get(9)?;
        if observed_segments > max_segments || observed_bytes > max_bytes {
            return Err(LakeSoulMetaDataError::CommitConflict(format!(
                "bounded vector metadata exceeds the worker budget \
                 (segments {observed_segments} vs {max_segments}, bytes {observed_bytes} vs {max_bytes})"
            )));
        }
        let generation: i64 = row.try_get(2)?;
        let version: i64 = row.try_get(3)?;
        let records: i32 = row.try_get(7)?;
        if generation <= 0 || version <= 0 || records < 0 {
            return Err(vector_replacement_conflict("invalid bounded vector head"));
        }
        let mut segments = parse_segments::<VectorSegmentEntry>(
            row.try_get::<_, Option<serde_json::Value>>(5)?
                .ok_or_else(|| {
                    vector_replacement_conflict("bounded vector descriptors missing")
                })?,
        )?;
        segments.sort_by_key(CatalogSegment::sort_key);
        Ok(Some(IndexCommitView {
            shard_id: row.try_get(0)?,
            commit_id: row.try_get(1)?,
            generation: generation as u64,
            version: version as u64,
            header: row.try_get::<_, Option<Vec<u8>>>(4)?.ok_or_else(|| {
                vector_replacement_conflict("bounded vector header missing")
            })?,
            segments,
            covered_files: parse_coverage(row.try_get(10)?)?,
            mutation_head: row.try_get(6)?,
            mutation_records: records as u32,
        }))
    }

    /// Replace staged encoded delta runs while preserving every newer tail
    /// entry and the newest mutation chain. This is not native DATA publication.
    /// Runtime orchestration must not enable same-generation removal until all
    /// vector readers use exact-CID pins; generation-only cold leases are unsafe.
    /// Replace whole clusters (their v0 anchor plus every delta) with new v0
    /// segment(s), preserving the shard codebook, mutation chain and every
    /// unaffected cluster. Used by cluster-local rewrites that change neither
    /// centroid nor codebook.
    pub async fn commit_vector_cluster_replacement(
        &self,
        index_prefix: &str,
        replacement: VectorRunReplacement<'_>,
        claim: &crate::maintenance::MaintenanceClaim,
    ) -> Result<IndexCommitView<VectorSegmentEntry>> {
        self.commit_vector_replacement_inner(
            index_prefix,
            replacement,
            claim,
            VectorReplacementMode::Clusters,
            None,
        )
        .await
    }

    /// Replace whole cluster layouts (split/merge) with a new header and new
    /// cluster ids, preserving the mutation chain and unaffected clusters.
    pub async fn commit_vector_cluster_layout_replacement(
        &self,
        index_prefix: &str,
        replacement: VectorClusterLayoutReplacement<'_>,
        claim: &crate::maintenance::MaintenanceClaim,
    ) -> Result<IndexCommitView<VectorSegmentEntry>> {
        self.commit_vector_replacement_inner(
            index_prefix,
            VectorRunReplacement {
                cut: replacement.cut,
                cut_lease_id: replacement.cut_lease_id,
                selected: replacement.selected,
                replacements: replacement.replacements,
                staging_prefix: replacement.staging_prefix,
            },
            claim,
            VectorReplacementMode::Layout,
            Some(replacement.header),
        )
        .await
    }

    /// Replace all segments of a shard with a repacked set of the same cluster
    /// ids (same codebook/layout), so split-created objects collapse into one
    /// pack without retraining.
    pub async fn commit_vector_cluster_repack(
        &self,
        index_prefix: &str,
        replacement: VectorClusterRepack<'_>,
        claim: &crate::maintenance::MaintenanceClaim,
    ) -> Result<IndexCommitView<VectorSegmentEntry>> {
        self.commit_vector_replacement_inner(
            index_prefix,
            VectorRunReplacement {
                cut: replacement.cut,
                cut_lease_id: replacement.cut_lease_id,
                selected: replacement.selected,
                replacements: replacement.replacements,
                staging_prefix: replacement.staging_prefix,
            },
            claim,
            VectorReplacementMode::Repack,
            None,
        )
        .await
    }

    /// Replace encoded delta runs, preserving newer tails and unaffected clusters.
    pub async fn commit_vector_run_replacement(
        &self,
        index_prefix: &str,
        replacement: VectorRunReplacement<'_>,
        claim: &crate::maintenance::MaintenanceClaim,
    ) -> Result<IndexCommitView<VectorSegmentEntry>> {
        self.commit_vector_replacement_inner(
            index_prefix,
            replacement,
            claim,
            VectorReplacementMode::Runs,
            None,
        )
        .await
    }

    async fn commit_vector_replacement_inner(
        &self,
        index_prefix: &str,
        replacement: VectorRunReplacement<'_>,
        claim: &crate::maintenance::MaintenanceClaim,
        mode: VectorReplacementMode,
        header_override: Option<&[u8]>,
    ) -> Result<IndexCommitView<VectorSegmentEntry>> {
        use crate::maintenance::MaintenanceActions;
        if self.core.kind != IndexKind::Vector
            || !claim.actions.contains(MaintenanceActions::CONSOLIDATE)
        {
            return Err(vector_replacement_conflict(
                "encoded replacement requires a vector consolidation claim",
            ));
        }
        if !safe_vector_staging_key(replacement.staging_prefix)
            || !replacement.staging_prefix.starts_with("_builds/")
        {
            return Err(vector_replacement_conflict(
                "encoded output requires a canonical staged namespace",
            ));
        }
        self.core.ensure_tables().await?;
        let prefix = normalize_index_prefix(index_prefix);
        let pool = self.core.client.lock().await.primary_only();
        let mut connection = pool.get(QueryType::RW).await?;
        let tx = connection
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
            .start()
            .await?;
        crate::index_source::lock_vector_publication(&tx, &claim.table_id).await?;
        if tx
            .query_opt(
                "select 1 from table_info where table_id=$1 for share",
                &[&claim.table_id],
            )
            .await?
            .is_none()
        {
            return Err(vector_replacement_conflict(
                "encoded replacement source table disappeared",
            ));
        }
        read_lease::lock_index_prefix(&tx, IndexKind::Vector, &prefix).await?;
        if !crate::maintenance::validate_claim_in_transaction(&tx, claim).await? {
            return Err(vector_replacement_conflict(
                "encoded replacement claim expired or was replaced",
            ));
        }
        if tx
            .query_opt(
                "select 1 from index_drop where kind='vector' and index_prefix=$1",
                &[&prefix],
            )
            .await?
            .is_some()
        {
            return Err(LakeSoulMetaDataError::IndexDropped {
                kind: "vector".into(),
                index_prefix: prefix,
            });
        }
        let row=tx.query_opt("select shard_id from index_shard where kind='vector' and index_prefix=$1",&[&prefix]).await?.ok_or_else(||vector_replacement_conflict("encoded replacement shard disappeared"))?;
        let shard_id: i64 = row.try_get(0)?;
        check_vector_replacement_metadata_budget(
            &tx,
            shard_id,
            Some(replacement.cut.commit_id),
        )
        .await?;
        let cut=tx.query_opt("select generation,version,header,segments,mutation_head,mutation_records,covered_files from index_commit where commit_id=$1 and shard_id=$2",&[&replacement.cut.commit_id,&shard_id]).await?.ok_or_else(||vector_replacement_conflict("encoded cut commit disappeared"))?;
        let cut_generation: i64 = cut.try_get(0)?;
        let cut_version: i64 = cut.try_get(1)?;
        let cut_header: Vec<u8> = cut.try_get(2)?;
        if shard_id != replacement.cut.shard_id
            || cut_generation <= 0
            || cut_version <= 0
            || u64::try_from(cut_generation).ok() != Some(replacement.cut.generation)
            || u64::try_from(cut_version).ok() != Some(replacement.cut.version)
            || cut_header != replacement.cut.header
            || cut.try_get::<_, Option<String>>(4)? != replacement.cut.mutation_head
            || u32::try_from(cut.try_get::<_, i32>(5)?).ok()
                != Some(replacement.cut.mutation_records)
        {
            return Err(vector_replacement_conflict("encoded cut identity changed"));
        }
        let pinned = vector_cut_pin_live(
            &tx,
            &prefix,
            shard_id,
            replacement.cut.commit_id,
            cut_generation,
            cut_version,
            replacement.cut_lease_id,
        )
        .await?;
        if !pinned {
            return Err(vector_replacement_conflict(
                "encoded cut exact read pin is not live",
            ));
        }
        let target_key = claim.target_key();
        let receipt_bytes:i64=tx.query_one("select octet_length(progress::text)::bigint from maintenance_queue where table_id=$1 and partition_desc=$2",&[&claim.table_id,&claim.partition_desc]).await?.try_get(0)?;
        if receipt_bytes > 16 * 1024 * 1024 {
            return Err(vector_replacement_conflict(
                "vector maintenance receipt exceeds publication metadata budget",
            ));
        }
        let progress:serde_json::Value=tx.query_one("select progress from maintenance_queue where table_id=$1 and partition_desc=$2",&[&claim.table_id,&claim.partition_desc]).await?.try_get(0)?;
        let registered = progress
            .get("targets")
            .and_then(|v| v.get(&target_key))
            .and_then(|v| v.get("staging"))
            .and_then(serde_json::Value::as_array)
            .is_some_and(|items| {
                items.iter().any(|item| {
                    item.get("index_prefix").and_then(serde_json::Value::as_str)
                        == Some(prefix.as_str())
                        && item
                            .get("relative_prefix")
                            .and_then(serde_json::Value::as_str)
                            == Some(replacement.staging_prefix)
                        && item.get("lease_token").and_then(serde_json::Value::as_str)
                            == Some(claim.lease_token.to_string().as_str())
                })
            });
        if !registered {
            return Err(vector_replacement_conflict(
                "encoded output staging is not registered to this claim",
            ));
        }
        check_vector_replacement_metadata_budget(&tx, shard_id, None).await?;
        let current=tx.query_one("select commit_id,generation,version,header,segments,mutation_head,mutation_records from index_commit where shard_id=$1 order by generation desc,version desc limit 1",&[&shard_id]).await?;
        let predecessor: i64 = current.try_get(0)?;
        let generation: i64 = current.try_get(1)?;
        let old_version: i64 = current.try_get(2)?;
        let header: Vec<u8> = current.try_get(3)?;
        if generation != cut_generation
            || old_version < cut_version
            || header != cut_header
        {
            return Err(vector_replacement_conflict(
                "encoded replacement crossed generation/header",
            ));
        }
        let header = match header_override {
            Some(header) => header.to_vec(),
            None => header,
        };
        let version = old_version.checked_add(1).ok_or_else(|| {
            vector_replacement_conflict("encoded catalog revision overflow")
        })?;
        let cut_segments = parse_segments::<VectorSegmentEntry>(cut.try_get(3)?)?;
        let current_segments = parse_segments::<VectorSegmentEntry>(current.try_get(4)?)?;
        let mut segments = match mode {
            VectorReplacementMode::Runs => replace_vector_runs(
                &cut_segments,
                &current_segments,
                replacement.selected,
                replacement.replacements,
                cut_version as u64,
                replacement.staging_prefix,
            )?,
            VectorReplacementMode::Clusters => replace_vector_clusters(
                &cut_segments,
                &current_segments,
                replacement.selected,
                replacement.replacements,
                cut_version as u64,
                replacement.staging_prefix,
            )?,
            VectorReplacementMode::Repack => replace_vector_repack(
                &cut_segments,
                &current_segments,
                replacement.selected,
                replacement.replacements,
                cut_version as u64,
                replacement.staging_prefix,
            )?,
            VectorReplacementMode::Layout => replace_vector_layout(
                &cut_segments,
                &current_segments,
                replacement.selected,
                replacement.replacements,
                cut_version as u64,
                replacement.staging_prefix,
            )?,
        };
        let mutation_head: Option<String> = current.try_get(5)?;
        let mutation_records: i32 = current.try_get(6)?;
        if mutation_records < 0 || mutation_head.is_some() != (mutation_records > 0) {
            return Err(vector_replacement_conflict(
                "invalid predecessor mutation chain",
            ));
        }
        // A run replacement rewrites artifacts of the same data snapshot, so the
        // commit-level coverage is exactly the cut's. Inheriting it keeps the
        // publication metadata small: the descriptors then need no per-segment
        // copy of the file list (the provenance was already validated above).
        let cut_coverage = parse_coverage(cut.try_get(6)?)?;
        if cut_coverage.is_some() {
            for segment in &mut segments {
                segment.data_files.clear();
            }
        }
        let json = serde_json::to_value(&segments)?;
        let coverage_json = match &cut_coverage {
            Some(coverage) => Some(Json(coverage)),
            None => None,
        };
        let commit_id:i64=tx.query_one("insert into index_commit(shard_id,generation,version,header,segments,mutation_head,mutation_records,covered_files) values($1,$2,$3,$4,$5,$6,$7,$8) returning commit_id",&[&shard_id,&generation,&version,&header,&Json(&json),&mutation_head,&mutation_records,&coverage_json]).await?.try_get(0)?;
        crate::index_source::record_derived_source_from_current(
            &tx,
            commit_id,
            predecessor,
            replacement.cut.commit_id,
            &claim.table_id,
            &claim.partition_desc,
            &prefix,
            claim.index_epoch,
            mode == VectorReplacementMode::Layout,
        )
        .await?;
        if !crate::maintenance::validate_claim_in_transaction(&tx, claim).await?
            || !vector_cut_pin_live(
                &tx,
                &prefix,
                shard_id,
                replacement.cut.commit_id,
                cut_generation,
                cut_version,
                replacement.cut_lease_id,
            )
            .await?
        {
            return Err(vector_replacement_conflict(
                "encoded publication lost its claim or exact cut pin",
            ));
        }
        tx.commit().await?;
        Ok(IndexCommitView {
            shard_id,
            commit_id,
            generation: generation as u64,
            version: version as u64,
            header,
            segments,
            covered_files: cut_coverage,
            mutation_head,
            mutation_records: mutation_records as u32,
        })
    }

    /// Per-cluster drift statistics of the current view.
    pub async fn cluster_stats(
        &self,
        index_prefix: &str,
    ) -> Result<Option<Vec<ClusterIndexStat>>> {
        let Some(view) = self.resolve(index_prefix).await? else {
            return Ok(None);
        };
        Ok(Some(view.cluster_stats()))
    }
}

impl MetaDataClient {
    /// Catalog of the given index kind, backed by this client's pool.
    pub fn index_catalog<S: CatalogSegment>(&self, kind: IndexKind) -> IndexCatalog<S> {
        IndexCatalog::from_pooled(self.pooled_client(), self.max_retry(), kind)
    }

    /// Catalog for vector index control-plane operations.
    pub fn vector_index_catalog(&self) -> IndexCatalog<VectorSegmentEntry> {
        self.index_catalog(IndexKind::Vector)
    }
}

fn to_i64(value: u64) -> i64 {
    value as i64
}

async fn resolve_with<S: CatalogSegment>(
    client: &PooledClient,
    kind: IndexKind,
    index_prefix: &str,
) -> Result<Option<IndexCommitView<S>>> {
    // One row: the current commit carries the cumulative segment list of
    // its generation.
    let row = client
        .query_opt(
            "select sh.shard_id, c.commit_id, c.generation, c.version, c.header, c.segments, \
                    c.mutation_head, c.mutation_records, c.covered_files \
             from index_shard sh \
             join lateral (select commit_id, shard_id, generation, version, header, segments, \
                                  mutation_head, mutation_records, covered_files \
                           from index_commit where shard_id = sh.shard_id \
                           order by generation desc, version desc limit 1) c on true \
             where sh.kind = $1 and sh.index_prefix = $2",
            QueryType::RO,
            &[&kind.as_str(), &index_prefix],
        )
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let shard_id: i64 = row.get(0);
    let commit_id: i64 = row.get(1);
    let generation = row.get::<_, i64>(2) as u64;
    let version = row.get::<_, i64>(3) as u64;
    let header: Vec<u8> = row.get(4);
    let segments_json: serde_json::Value = row.get(5);
    let mutation_head: Option<String> = row.get(6);
    let mutation_records: i32 = row.get(7);
    let covered_files: Option<serde_json::Value> = row.get(8);

    let mut segments = parse_segments::<S>(segments_json)?;
    // Deterministic base-then-deltas order.
    segments.sort_by_key(|segment| segment.sort_key());

    Ok(Some(IndexCommitView {
        shard_id,
        commit_id,
        generation,
        version,
        header,
        segments,
        covered_files: parse_coverage(covered_files)?,
        mutation_head,
        mutation_records: mutation_records.max(0) as u32,
    }))
}

/// Resolve all non-dropped views under a table in the caller's PostgreSQL
/// snapshot. This deliberately bypasses process caches and read replicas.
pub(crate) async fn table_views_in_snapshot<S: CatalogSegment>(
    tx: &tokio_postgres::Transaction<'_>,
    table_path: &str,
) -> Result<HashMap<String, IndexCommitView<S>>> {
    let root = normalize_index_prefix(table_path);
    if root.is_empty() {
        return Ok(HashMap::new());
    }
    let pattern = format!("{root}/");
    let rows = tx.query(
        "select sh.index_prefix, sh.shard_id, c.commit_id, c.generation, c.version, \
                c.header, c.segments, c.mutation_head, c.mutation_records, c.covered_files \
         from index_shard sh \
         join lateral (select commit_id, generation, version, header, segments, \
                              mutation_head, mutation_records, covered_files from index_commit \
                       where shard_id = sh.shard_id order by generation desc, version desc limit 1) c on true \
         where sh.kind = $1 and left(sh.index_prefix, length($2)) = $2 \
           and not exists (select 1 from index_drop d \
                           where d.kind = sh.kind and d.index_prefix = sh.index_prefix) \
         order by sh.index_prefix",
        &[&IndexKind::Vector.as_str(), &pattern],
    ).await?;
    let mut views = HashMap::with_capacity(rows.len());
    for row in rows {
        let mut segments = parse_segments::<S>(row.get(6))?;
        segments.sort_by_key(CatalogSegment::sort_key);
        views.insert(
            row.get(0),
            IndexCommitView {
                shard_id: row.get(1),
                commit_id: row.get(2),
                generation: row.get::<_, i64>(3) as u64,
                version: row.get::<_, i64>(4) as u64,
                header: row.get(5),
                segments,
                covered_files: parse_coverage(
                    row.get::<_, Option<serde_json::Value>>(9),
                )?,
                mutation_head: row.get(7),
                mutation_records: row.get::<_, i32>(8).max(0) as u32,
            },
        );
    }
    Ok(views)
}

struct CurrentCommit {
    generation: u64,
    version: u64,
}

async fn current_commit(
    tx: &tokio_postgres::Transaction<'_>,
    kind: IndexKind,
    index_prefix: &str,
) -> Result<Option<(i64, CurrentCommit)>> {
    let Some(row) = tx
        .query_opt(
            "select shard_id from index_shard \
             where kind = $1 and index_prefix = $2",
            &[&kind.as_str(), &index_prefix],
        )
        .await?
    else {
        return Ok(None);
    };
    let shard_id: i64 = row.get(0);
    let Some(row) = tx
        .query_opt(
            "select generation, version from index_commit \
             where shard_id = $1 order by generation desc, version desc limit 1",
            &[&shard_id],
        )
        .await?
    else {
        return Ok(None);
    };
    Ok(Some((
        shard_id,
        CurrentCommit {
            generation: row.get::<_, i64>(0) as u64,
            version: row.get::<_, i64>(1) as u64,
        },
    )))
}

async fn ensure_shard(
    client: &PooledClient,
    kind: IndexKind,
    index_prefix: &str,
) -> Result<i64> {
    let dropped = client
        .query_opt(
            "select 1 from index_drop where kind = $1 and index_prefix = $2",
            QueryType::RO,
            &[&kind.as_str(), &index_prefix],
        )
        .await?;
    if dropped.is_some() {
        return Err(LakeSoulMetaDataError::IndexDropped {
            kind: kind.as_str().to_string(),
            index_prefix: index_prefix.to_string(),
        });
    }
    client
        .execute(
            "insert into index_shard (kind, index_prefix) values ($1, $2) \
             on conflict (kind, index_prefix) do nothing",
            QueryType::RW,
            &[&kind.as_str(), &index_prefix],
        )
        .await?;
    let row = client
        .query_opt(
            "select shard_id from index_shard \
             where kind = $1 and index_prefix = $2",
            QueryType::RW,
            &[&kind.as_str(), &index_prefix],
        )
        .await?
        .ok_or_else(|| {
            LakeSoulMetaDataError::Internal(format!(
                "{kind} index shard disappeared after insert"
            ))
        })?;
    Ok(row.get(0))
}

// These final transaction limits also cover a concurrent T that grew after
// the worker staged output. Caller budgets may be lower; these are hard caps.
async fn check_vector_replacement_metadata_budget(
    tx: &tokio_postgres::Transaction<'_>,
    shard_id: i64,
    cid: Option<i64>,
) -> Result<()> {
    let row=tx.query_opt("select jsonb_array_length(segments)::bigint,octet_length(segments::text)::bigint+octet_length(header)::bigint+coalesce(octet_length(mutation_head),0)::bigint from index_commit where shard_id=$1 and($2::bigint is null or commit_id=$2) order by generation desc,version desc limit 1",&[&shard_id,&cid]).await?.ok_or_else(||vector_replacement_conflict("bounded replacement commit disappeared"))?;
    if row.try_get::<_, i64>(0)? > 65536 || row.try_get::<_, i64>(1)? > 16 * 1024 * 1024 {
        return Err(vector_replacement_conflict(
            "vector replacement predecessor exceeds publication metadata budget",
        ));
    }
    Ok(())
}

/// Decode a persisted commit-level coverage list. `NULL` means "legacy commit,
/// reconstruct from segment descriptors".
fn parse_coverage(
    value: Option<serde_json::Value>,
) -> Result<Option<Vec<CoveredDataFile>>> {
    match value {
        Some(serde_json::Value::Null) | None => Ok(None),
        Some(value) => Ok(Some(serde_json::from_value(value)?)),
    }
}

fn vector_replacement_conflict(message: &str) -> LakeSoulMetaDataError {
    LakeSoulMetaDataError::CommitConflict(message.to_owned())
}

fn safe_vector_staging_reference(key: &str) -> bool {
    // Packed segment references append `#<offset>:<len>` to the object name.
    !key.is_empty()
        && key
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
        && key.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(b, b'_' | b'-' | b'.' | b'/' | b'#' | b':')
        })
}

fn safe_vector_staging_key(key: &str) -> bool {
    !key.is_empty()
        && key
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/'))
}

async fn vector_cut_pin_live(
    tx: &tokio_postgres::Transaction<'_>,
    prefix: &str,
    shard_id: i64,
    cid: i64,
    generation: i64,
    version: i64,
    lease: Uuid,
) -> Result<bool> {
    Ok(tx.query_one("select exists(select 1 from index_read_lease where lease_id=$1 and kind='vector' and index_prefix=$2 and shard_id=$3 and commit_id=$4 and generation=$5 and version=$6 and expires_at>clock_timestamp())",&[&lease,&prefix,&shard_id,&cid,&generation,&version]).await?.try_get(0)?)
}

fn replace_vector_runs(
    cut: &[VectorSegmentEntry],
    current: &[VectorSegmentEntry],
    selected: &[VectorSegmentEntry],
    outputs: &[VectorSegmentEntry],
    cut_version: u64,
    staging: &str,
) -> Result<Vec<VectorSegmentEntry>> {
    let bad = || {
        vector_replacement_conflict("invalid or concurrently replaced encoded delta run")
    };
    if selected.len() < 2 || outputs.is_empty() || cut_version == 0 {
        return Err(bad());
    }
    let mut names = HashSet::new();
    let mut versions = HashSet::new();
    for entry in current {
        if !names.insert(entry.filename.as_str())
            || !versions.insert((entry.cluster_id, entry.segment_version))
        {
            return Err(bad());
        }
    }
    let mut selected_names = HashSet::new();
    let mut groups = std::collections::BTreeMap::<u32, Vec<&VectorSegmentEntry>>::new();
    for entry in selected {
        if entry.segment_version == 0
            || entry.birth_version == 0
            || entry.birth_version > cut_version
            || !selected_names.insert(entry.filename.as_str())
            || !cut.contains(entry)
            || !current.contains(entry)
        {
            return Err(bad());
        }
        groups.entry(entry.cluster_id).or_default().push(entry);
    }
    if groups.len() != outputs.len() {
        return Err(bad());
    }
    let mut out_names = HashSet::new();
    let mut clusters = HashSet::new();
    for output in outputs {
        let entries = groups.get_mut(&output.cluster_id).ok_or_else(bad)?;
        entries.sort_by_key(|entry| entry.segment_version);
        if entries.len() < 2
            || !clusters.insert(output.cluster_id)
            || output.segment_version != entries.last().expect("nonempty").segment_version
            || output.birth_version != cut_version
            || output.file_size == 0
            || !safe_vector_staging_key(&output.filename)
            || !output.filename.starts_with(&format!("{staging}/"))
            || names.contains(output.filename.as_str())
            || !out_names.insert(output.filename.as_str())
        {
            return Err(bad());
        }
        let mut prior = cut
            .iter()
            .filter(|entry| {
                entry.cluster_id == output.cluster_id && entry.segment_version > 0
            })
            .collect::<Vec<_>>();
        prior.sort_by_key(|entry| entry.segment_version);
        if prior.len() < entries.len() || prior[..entries.len()] != entries[..] {
            return Err(bad());
        }
        if current
            .iter()
            .filter(|entry| {
                entry.cluster_id == output.cluster_id && entry.segment_version == 0
            })
            .count()
            != 1
        {
            return Err(bad());
        }
        let rows = entries
            .iter()
            .try_fold(0u64, |n, entry| n.checked_add(u64::from(entry.num_vectors)))
            .ok_or_else(bad)?;
        if u64::from(output.num_vectors) > rows {
            return Err(bad());
        }
        let coverage = if entries.iter().any(|entry| entry.data_files.is_empty()) {
            Vec::new()
        } else {
            entries
                .iter()
                .flat_map(|entry| entry.data_files.iter().cloned())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>()
        };
        if output.data_files != coverage {
            return Err(bad());
        }
    }
    let mut merged = current
        .iter()
        .filter(|entry| !selected_names.contains(entry.filename.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    merged.extend_from_slice(outputs);
    merged.sort_by_key(CatalogSegment::sort_key);
    Ok(merged)
}

fn replace_vector_clusters(
    cut: &[VectorSegmentEntry],
    current: &[VectorSegmentEntry],
    selected: &[VectorSegmentEntry],
    outputs: &[VectorSegmentEntry],
    cut_version: u64,
    staging: &str,
) -> Result<Vec<VectorSegmentEntry>> {
    let bad = || {
        vector_replacement_conflict("invalid or concurrently replaced encoded cluster")
    };
    if selected.len() < 2 || outputs.is_empty() || cut_version == 0 {
        return Err(bad());
    }
    let mut names = HashSet::new();
    let mut versions = HashSet::new();
    for entry in current {
        if !names.insert(entry.filename.as_str())
            || !versions.insert((entry.cluster_id, entry.segment_version))
        {
            return Err(bad());
        }
    }
    let mut selected_names = HashSet::new();
    let mut groups = std::collections::BTreeMap::<u32, Vec<&VectorSegmentEntry>>::new();
    for entry in selected {
        if entry.birth_version == 0
            || entry.birth_version > cut_version
            || !selected_names.insert(entry.filename.as_str())
            || !cut.contains(entry)
            || !current.contains(entry)
        {
            return Err(bad());
        }
        groups.entry(entry.cluster_id).or_default().push(entry);
    }
    if groups.len() != outputs.len() {
        return Err(bad());
    }
    let mut out_names = HashSet::new();
    let mut clusters = HashSet::new();
    for output in outputs {
        let entries = groups.get_mut(&output.cluster_id).ok_or_else(bad)?;
        entries.sort_by_key(|entry| entry.segment_version);
        // The selection must be the complete cluster at the cut: exactly one
        // v0 anchor and every delta up to the cut.
        if entries.first().map(|entry| entry.segment_version) != Some(0)
            || entries
                .iter()
                .filter(|entry| entry.segment_version == 0)
                .count()
                != 1
        {
            return Err(bad());
        }
        if !clusters.insert(output.cluster_id)
            || output.segment_version != 0
            || output.birth_version != cut_version
            || output.num_vectors > entries.iter().map(|entry| entry.num_vectors).sum()
            || output.file_size == 0
            // Packed references (`<pack>#<offset>:<len>`) are accepted here:
            // one local-rewrite publication folds several clusters into a
            // single pack object, exactly like a repack publication does.
            || !safe_vector_staging_reference(&output.filename)
            || !output.filename.starts_with(&format!("{staging}/"))
            || names.contains(output.filename.as_str())
            || !out_names.insert(output.filename.as_str())
        {
            return Err(bad());
        }
        // No concurrent tail may have been appended to a cluster whose
        // centroid/codebook we rewrite.
        let cut_cluster: Vec<&VectorSegmentEntry> = cut
            .iter()
            .filter(|entry| entry.cluster_id == output.cluster_id)
            .collect();
        let current_cluster: Vec<&VectorSegmentEntry> = current
            .iter()
            .filter(|entry| entry.cluster_id == output.cluster_id)
            .collect();
        if cut_cluster.len() != current_cluster.len()
            || cut_cluster
                .iter()
                .zip(current_cluster.iter())
                .any(|(a, b)| a != b)
            || entries.len() != cut_cluster.len()
        {
            return Err(bad());
        }
        let coverage = if entries.iter().any(|entry| entry.data_files.is_empty()) {
            Vec::new()
        } else {
            entries
                .iter()
                .flat_map(|entry| entry.data_files.iter().cloned())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>()
        };
        if output.data_files != coverage {
            return Err(bad());
        }
    }
    let mut merged = current
        .iter()
        .filter(|entry| !selected_names.contains(entry.filename.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    merged.extend_from_slice(outputs);
    merged.sort_by_key(CatalogSegment::sort_key);
    Ok(merged)
}

fn replace_vector_repack(
    cut: &[VectorSegmentEntry],
    current: &[VectorSegmentEntry],
    selected: &[VectorSegmentEntry],
    outputs: &[VectorSegmentEntry],
    cut_version: u64,
    staging: &str,
) -> Result<Vec<VectorSegmentEntry>> {
    let bad =
        || vector_replacement_conflict("invalid or concurrently replaced vector repack");
    if selected.is_empty() || outputs.is_empty() || cut_version == 0 {
        return Err(bad());
    }
    let mut selected_names = HashSet::new();
    for entry in selected {
        if entry.birth_version == 0
            || entry.birth_version > cut_version
            || !selected_names.insert(entry.filename.as_str())
            || !cut.contains(entry)
            || !current.contains(entry)
        {
            return Err(bad());
        }
    }
    if selected.len() != current.len()
        || current
            .iter()
            .any(|entry| !selected_names.contains(entry.filename.as_str()))
    {
        return Err(bad());
    }
    let selected_clusters: HashSet<u32> =
        selected.iter().map(|entry| entry.cluster_id).collect();
    let mut out_names = HashSet::new();
    let mut out_clusters = HashSet::new();
    for output in outputs {
        if output.segment_version != 0
            || output.birth_version != cut_version
            || output.file_size == 0
            || !safe_vector_staging_reference(&output.filename)
            || !output.filename.starts_with(&format!("{staging}/"))
            || !out_names.insert(output.filename.as_str())
            || !out_clusters.insert(output.cluster_id)
            || !selected_clusters.contains(&output.cluster_id)
        {
            return Err(bad());
        }
    }
    if out_clusters != selected_clusters {
        return Err(bad());
    }
    let mut merged = outputs.to_vec();
    merged.sort_by_key(CatalogSegment::sort_key);
    Ok(merged)
}

fn replace_vector_layout(
    cut: &[VectorSegmentEntry],
    current: &[VectorSegmentEntry],
    selected: &[VectorSegmentEntry],
    outputs: &[VectorSegmentEntry],
    cut_version: u64,
    staging: &str,
) -> Result<Vec<VectorSegmentEntry>> {
    let bad =
        || vector_replacement_conflict("invalid or concurrently replaced vector layout");
    if selected.is_empty() || outputs.is_empty() || cut_version == 0 {
        return Err(bad());
    }
    let mut names = HashSet::new();
    let mut versions = HashSet::new();
    for entry in current {
        if !names.insert(entry.filename.as_str())
            || !versions.insert((entry.cluster_id, entry.segment_version))
        {
            return Err(bad());
        }
    }
    let mut selected_names = HashSet::new();
    let mut selected_clusters = HashSet::new();
    for entry in selected {
        if entry.birth_version == 0
            || entry.birth_version > cut_version
            || !selected_names.insert(entry.filename.as_str())
            || !cut.contains(entry)
            || !current.contains(entry)
        {
            return Err(bad());
        }
        selected_clusters.insert(entry.cluster_id);
    }
    // Every selected cluster must be complete at the cut and have no concurrent
    // tail: rewriting a centroid invalidates any segment encoded with the old one.
    for cluster in &selected_clusters {
        let cut_cluster: Vec<&VectorSegmentEntry> = cut
            .iter()
            .filter(|entry| entry.cluster_id == *cluster)
            .collect();
        let current_cluster: Vec<&VectorSegmentEntry> = current
            .iter()
            .filter(|entry| entry.cluster_id == *cluster)
            .collect();
        if cut_cluster.len() != current_cluster.len()
            || cut_cluster
                .iter()
                .zip(current_cluster.iter())
                .any(|(a, b)| a != b)
            || !selected.iter().any(|entry| entry.cluster_id == *cluster)
                && !cut_cluster.is_empty()
        {
            return Err(bad());
        }
        let selected_in_cluster = selected
            .iter()
            .filter(|entry| entry.cluster_id == *cluster)
            .count();
        if selected_in_cluster != cut_cluster.len() {
            return Err(bad());
        }
    }
    let remaining_clusters: HashSet<u32> = current
        .iter()
        .filter(|entry| !selected_names.contains(entry.filename.as_str()))
        .map(|entry| entry.cluster_id)
        .collect();
    let mut out_names = HashSet::new();
    let mut out_clusters = HashSet::new();
    let coverage: Vec<String> =
        if selected.iter().any(|entry| entry.data_files.is_empty()) {
            Vec::new()
        } else {
            selected
                .iter()
                .flat_map(|entry| entry.data_files.iter().cloned())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect()
        };
    for output in outputs {
        if output.segment_version != 0
            || output.birth_version != cut_version
            || output.file_size == 0
            || !safe_vector_staging_key(&output.filename)
            || !output.filename.starts_with(&format!("{staging}/"))
            || names.contains(output.filename.as_str())
            || !out_names.insert(output.filename.as_str())
            || !out_clusters.insert(output.cluster_id)
            || selected_clusters.contains(&output.cluster_id)
            || remaining_clusters.contains(&output.cluster_id)
            || output.data_files != coverage
        {
            return Err(bad());
        }
    }
    let mut merged = current
        .iter()
        .filter(|entry| !selected_names.contains(entry.filename.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    merged.extend_from_slice(outputs);
    merged.sort_by_key(CatalogSegment::sort_key);
    Ok(merged)
}

async fn try_commit<S: CatalogSegment>(
    client: &PooledClient,
    kind: IndexKind,
    index_prefix: &str,
    shard_id: i64,
    header: &[u8],
    segments: &[S],
    mode: CommitMode,
    expected: Option<(u64, u64)>,
    mutation_head: Option<String>,
    mutation_records: u32,
    source: Option<&crate::index_source::IndexSourceSnapshot>,
    covered_files: Option<&[CoveredDataFile]>,
    claim: Option<&crate::maintenance::MaintenanceClaim>,
    frontier: crate::index_source::SourceFrontier,
) -> Result<IndexCommitView<S>> {
    let mut conn = client.get(QueryType::RW).await?;
    let tx = conn
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
        .start()
        .await?;
    if let Some(source) = source {
        crate::index_source::lock_vector_publication(&tx, &source.table_id).await?;
        // Stabilize the existing table identity before index-prefix/queue locks.
        // Native data publication is not modified by this derived-index path.
        if tx
            .query_opt(
                "select 1 from table_info where table_id=$1 for share",
                &[&source.table_id],
            )
            .await?
            .is_none()
        {
            return Err(LakeSoulMetaDataError::CommitConflict(
                "source table no longer exists".into(),
            ));
        }
        // Hold the captured source row identity before taking vector queue locks;
        // a native append can still create a newer version independently.
        if tx.query_opt("select 1 from partition_info where table_id=$1 and partition_desc=$2 order by version desc limit 1 for share", &[&source.table_id,&source.partition_desc]).await?.is_none() {
            return Err(LakeSoulMetaDataError::CommitConflict("source partition no longer exists".into()));
        }
    }
    read_lease::lock_index_prefix(&tx, kind, index_prefix).await?;
    if let Some(claim) = claim {
        if !crate::maintenance::validate_claim_in_transaction(&tx, claim).await? {
            return Err(LakeSoulMetaDataError::CommitConflict(
                "maintenance publication claim expired or was replaced".into(),
            ));
        }
    }
    // ensure_shard() preceded this transaction and may have raced a drop.
    // Recheck under the same lock as drop/acquire/physical GC.
    if tx
        .query_opt(
            "select 1 from index_drop where kind = $1 and index_prefix = $2",
            &[&kind.as_str(), &index_prefix],
        )
        .await?
        .is_some()
    {
        return Err(LakeSoulMetaDataError::IndexDropped {
            kind: kind.as_str().to_string(),
            index_prefix: index_prefix.to_string(),
        });
    }

    let current: Option<(i64, i64, serde_json::Value, Option<String>, i32)> = tx
        .query_opt(
            "select generation, version, segments, mutation_head, mutation_records \
             from index_commit where shard_id = $1 \
             order by generation desc, version desc limit 1",
            &[&shard_id],
        )
        .await?
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4)));

    if let Some((expected_generation, expected_version)) = expected {
        let actual = current
            .as_ref()
            .map(|(generation, version, ..)| (*generation as u64, *version as u64))
            .unwrap_or((0, 0));
        if actual != (expected_generation, expected_version) {
            return Err(LakeSoulMetaDataError::IndexVersionConflict {
                expected_generation,
                expected_version,
                actual_generation: actual.0,
                actual_version: actual.1,
            });
        }
    }

    let current_key = current
        .as_ref()
        .map(|(generation, version, ..)| (*generation, *version));
    let (generation, version) = match (mode, current_key) {
        (CommitMode::Delta, Some((generation, version))) => {
            (generation.max(1), version + 1)
        }
        (CommitMode::Delta, None) => (1, 1),
        (CommitMode::Rebuild, Some((generation, _))) => (generation.max(1) + 1, 1),
        (CommitMode::Rebuild, None) => (1, 1),
    };

    if mode == CommitMode::Rebuild {
        tx.execute(
            "update index_commit set superseded_at = now() \
             where shard_id = $1 and (generation, version) < ($2, $3) \
               and superseded_at is null",
            &[&shard_id, &generation, &version],
        )
        .await?;
    }

    // Every commit row carries the cumulative segment list of its
    // generation, so resolve() reads a single row instead of aggregating
    // the arrays of all versions.
    // A rebuild starts a fresh generation and drops the mutation chain.
    // Delta commits that do not publish a new mutation object inherit the
    // current head so legacy callers cannot silently forget tombstones.
    let (mutation_head, mutation_records) = match mode {
        CommitMode::Rebuild => (None, 0),
        CommitMode::Delta => match (mutation_head, &current) {
            (Some(head), _) => (Some(head), mutation_records),
            (None, Some((_, _, _, Some(head), records))) => {
                (Some(head.clone()), (*records).max(0) as u32)
            }
            _ => (None, 0),
        },
    };

    let mut cumulative: Vec<S> = match (mode, &current) {
        (CommitMode::Delta, Some((_, _, value, ..))) => {
            parse_segments::<S>(value.clone())?
        }
        _ => Vec::new(),
    };
    let mut seen: HashSet<String> = cumulative
        .iter()
        .map(|segment| segment.filename().to_string())
        .collect();
    for segment in segments {
        if seen.insert(segment.filename().to_string()) {
            cumulative.push(segment.clone());
        }
    }
    cumulative.sort_by_key(|segment| segment.sort_key());
    let segments_json = serde_json::to_value(&cumulative)?;
    // A commit without an explicit coverage list keeps the legacy per-segment
    // behaviour, including the empty-delta case that inherits the head.
    let coverage_json = covered_files.map(Json);
    let row = tx
        .query_one(
            "insert into index_commit \
             (shard_id, generation, version, header, segments, mutation_head, mutation_records, covered_files) \
             values ($1, $2, $3, $4, $5, $6, $7, $8) \
             returning commit_id",
            &[
                &shard_id,
                &generation,
                &version,
                &header,
                &Json(&segments_json),
                &mutation_head,
                &(mutation_records as i32),
                &coverage_json,
            ],
        )
        .await?;
    let commit_id: i64 = row.get(0);
    if let Some(source) = source {
        crate::index_source::record_source_in_transaction(
            &tx, commit_id, source, frontier,
        )
        .await?;
    }
    if let Some(claim) = claim {
        if !crate::maintenance::validate_claim_in_transaction(&tx, claim).await? {
            return Err(LakeSoulMetaDataError::CommitConflict(
                "maintenance publication lost its lease before commit".into(),
            ));
        }
    }
    tx.commit().await?;

    Ok(IndexCommitView {
        shard_id,
        commit_id,
        generation: generation as u64,
        version: version as u64,
        header: header.to_vec(),
        segments: cumulative,
        covered_files: covered_files.map(<[CoveredDataFile]>::to_vec),
        mutation_head,
        mutation_records,
    })
}

async fn vector_gc_history_fits(
    tx: &tokio_postgres::Transaction<'_>,
    shard_id: i64,
) -> Result<bool> {
    const MAX_COMMITS: i64 = 1024;
    const MAX_SEGMENTS: i64 = 65_536;
    const MAX_BYTES: i64 = 16 * 1024 * 1024;
    let sample_limit = MAX_COMMITS + 1;
    let sizes = tx
        .query_one(
            "select count(*), coalesce(sum(pg_column_size(segments)),0) from ( \
               select segments from index_commit where shard_id=$1 limit $2 \
             ) history",
            &[&shard_id, &sample_limit],
        )
        .await?;
    if sizes.try_get::<_, i64>(0)? > MAX_COMMITS
        || sizes.try_get::<_, i64>(1)? > MAX_BYTES
    {
        return Ok(false);
    }
    // Compressed storage size is insufficient to bound wire-format JSON.
    // Check the unfolded size and entry count in PostgreSQL before transfer.
    let sizes = tx
        .query_one(
            "select coalesce(sum(octet_length(segments::text)),0), \
                 coalesce(sum(case when jsonb_typeof(segments)='array' \
                    then jsonb_array_length(segments)::bigint else $3 end),0)::bigint \
             from (select segments from index_commit where shard_id=$1 limit $2) history",
            &[&shard_id, &sample_limit, &(MAX_SEGMENTS + 1)],
        )
        .await?;
    Ok(sizes.try_get::<_, i64>(0)? <= MAX_BYTES
        && sizes.try_get::<_, i64>(1)? <= MAX_SEGMENTS)
}

fn gc_path_contains(parent: &str, child: &str) -> bool {
    parent == child
        || child
            .strip_prefix(parent)
            .is_some_and(|rest| rest.starts_with('/'))
}

async fn vector_gc_current_owner(
    tx: &tokio_postgres::Transaction<'_>,
    index_prefix: &str,
    expected: &VectorGcAdmission<'_>,
) -> Result<Option<(i64, i64)>> {
    use crate::index_source::{
        INDEX_SOURCE_PROTOCOL_VERSION, canonical_source_path, decode_proof,
        vector_gc_metadata_secured_in_transaction,
    };

    let Ok(table_path) = canonical_source_path(expected.table_path) else {
        return Ok(None);
    };
    let table_path = table_path.trim_end_matches('/');
    if table_path.is_empty() || table_path.starts_with("file://") {
        return Ok(None);
    }
    let root = normalize_index_prefix(table_path);
    let namespace = format!("{root}/_vector_index");
    let namespace = namespace.trim_start_matches('/');
    let shard_path = index_prefix.trim_start_matches('/');
    if !gc_path_contains(namespace, shard_path)
        || !vector_gc_metadata_secured_in_transaction(tx).await?
    {
        return Ok(None);
    }
    // The catalog key omits S3 authority. Even distinct buckets cannot
    // share a catalog namespace. Also reject nested registered roots inside
    // this vector namespace and aliases of the same local path.
    for row in tx
        .query("select table_id, table_path from public.table_info", &[])
        .await?
    {
        let (id, path) = (row.try_get::<_, String>(0)?, row.try_get::<_, String>(1)?);
        if id == expected.table_id {
            continue;
        }
        let normalized = normalize_index_prefix(&path);
        let other_root = normalized.trim_matches('/');
        if other_root == root.trim_matches('/') || gc_path_contains(namespace, other_root)
        {
            return Ok(None);
        }
    }
    let Ok(epoch) = i64::try_from(expected.index_epoch) else {
        return Ok(None);
    };
    // Check the current head itself. An older proven row cannot authorize an
    // unproven head or a shard recreated after target discovery.
    let row = tx.query_opt(
        "select s.shard_id,c.generation,p.proof,p.table_id,p.partition_desc,p.column_name, \
                p.bucket_id,p.source_partition_version,p.index_epoch,p.schema_identity, \
                p.codebook_id,p.protocol_version,p.visibility_complete \
         from public.table_info t join index_shard s on s.kind='vector' and s.index_prefix=$1 \
         join lateral (select commit_id,generation,superseded_at from index_commit \
           where shard_id=s.shard_id order by generation desc,version desc limit 1) c on true \
         join public.index_source_snapshot p on p.commit_id=c.commit_id and p.table_id=t.table_id \
         where t.table_id=$2 and t.table_path=$3 and t.properties::jsonb=$4 \
           and p.column_name=$5 and p.index_epoch=$6 and p.protocol_version=$7 \
           and p.visibility_complete and c.superseded_at is null \
           and octet_length(p.proof::text)<=8388608 \
           and p.table_guard=sha256(convert_to(jsonb_build_object( \
             'path',t.table_path,'schema',t.table_schema,'partitions',t.partitions, \
             'ipc',encode(coalesce(t.table_schema_arrow_ipc,''::bytea),'hex'), \
             'hash',coalesce(t.table_schema_arrow_ipc_json_hash,''), \
             'properties',t.properties::jsonb)::text,'UTF8')) \
           and not exists (select 1 from index_drop d where d.kind='vector' and d.index_prefix=$1)",
        &[&index_prefix, &expected.table_id, &expected.table_path, expected.table_properties,
          &expected.column, &epoch, &INDEX_SOURCE_PROTOCOL_VERSION],
    ).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let Ok(proof) = decode_proof(&row) else {
        return Ok(None);
    };
    if !proof.visibility_complete
        || proof.table_id != expected.table_id
        || proof.table_path != table_path
        || &proof.table_properties != expected.table_properties
        || proof.column != expected.column
        || proof.index_epoch != epoch
        || !proof
            .index_prefix()
            .is_ok_and(|prefix| prefix == index_prefix)
    {
        return Ok(None);
    }
    Ok(Some((row.try_get(0)?, row.try_get(1)?)))
}

async fn check_vector_pins_without_commits(
    tx: &tokio_postgres::Transaction<'_>,
    index_prefix: &str,
) -> Result<()> {
    // The no-shard path does not prune leases. Defer on any pin row: drop
    // cleanup is responsible for expiring orphaned leases.
    if let Some(row) = tx
        .query_opt(
            "select commit_id from index_read_lease \
             where kind = 'vector' and index_prefix = $1 limit 1",
            &[&index_prefix],
        )
        .await?
    {
        return Err(missing_vector_pin(index_prefix, row.try_get(0)?));
    }
    Ok(())
}

fn missing_vector_pin(index_prefix: &str, commit_id: i64) -> LakeSoulMetaDataError {
    LakeSoulMetaDataError::CommitConflict(format!(
        "vector GC for '{index_prefix}' cannot resolve pinned commit {commit_id}"
    ))
}

async fn collect_vector_retained_filenames<S: CatalogSegment>(
    tx: &tokio_postgres::Transaction<'_>,
    shard_id: i64,
    index_prefix: &str,
) -> Result<Vec<String>> {
    collect_vector_retained_filenames_excluding::<S>(tx, shard_id, index_prefix, &[])
        .await
}

async fn collect_vector_retained_filenames_excluding<S: CatalogSegment>(
    tx: &tokio_postgres::Transaction<'_>,
    shard_id: i64,
    index_prefix: &str,
    retired_generations: &[i64],
) -> Result<Vec<String>> {
    // Same-generation replacements make generation heads non-cumulative.
    // Union IDs before fetching payloads, and keep unresolved exact pins as
    // explicit error rows. Leases surviving expiry pruning protect this pass.
    let rows = tx
        .query(
            "with heads as (\
                 select distinct on (generation) commit_id from index_commit \
                 where shard_id = $1 and not (generation = any($3::bigint[])) \
                 order by generation, version desc\
             ), exact_pins as (\
                 select distinct l.commit_id as pinned_id, c.commit_id \
                 from index_read_lease l left join index_commit c \
                   on c.commit_id = l.commit_id and c.shard_id = $1 \
                  and c.shard_id = l.shard_id and c.generation = l.generation \
                  and c.version = l.version \
                 where l.kind = 'vector' and l.index_prefix = $2\
             ), retained as (\
                 select commit_id from heads \
                 union select commit_id from exact_pins where commit_id is not null \
                 union select c.commit_id from index_commit c where c.shard_id = $1 \
                   and exists (select 1 from index_lease l \
                               where l.shard_id = c.shard_id and l.generation = c.generation)\
             ) select c.commit_id, c.segments from retained r join index_commit c using (commit_id) \
             union all select pinned_id, null::jsonb from exact_pins where commit_id is null \
             order by 1",
            &[&shard_id, &index_prefix, &retired_generations],
        )
        .await?;
    let mut filenames = Vec::new();
    let mut seen = HashSet::new();
    for row in rows {
        let commit_id: i64 = row.try_get(0)?;
        let segments: Option<serde_json::Value> = row.try_get(1)?;
        let segments =
            segments.ok_or_else(|| missing_vector_pin(index_prefix, commit_id))?;
        for segment in parse_segments::<S>(segments)? {
            if seen.insert(segment.filename().to_string()) {
                filenames.push(segment.filename().to_string());
            }
        }
    }
    Ok(filenames)
}

async fn collect_filenames<S: CatalogSegment>(
    tx: &tokio_postgres::Transaction<'_>,
    shard_id: i64,
    generations: &[i64],
) -> Result<Vec<String>> {
    // The latest commit of each generation carries that generation's full
    // cumulative segment list.
    let rows = if generations.is_empty() {
        tx.query(
            "select distinct on (generation) generation, segments from index_commit \
             where shard_id = $1 order by generation, version desc",
            &[&shard_id],
        )
        .await?
    } else {
        tx.query(
            "select distinct on (generation) generation, segments from index_commit \
             where shard_id = $1 and generation = any($2) \
             order by generation, version desc",
            &[&shard_id, &generations],
        )
        .await?
    };
    let mut filenames = Vec::new();
    let mut seen = HashSet::new();
    for row in rows {
        for segment in parse_segments::<S>(row.get::<_, serde_json::Value>(1))? {
            if seen.insert(segment.filename().to_string()) {
                filenames.push(segment.filename().to_string());
            }
        }
    }
    Ok(filenames)
}

fn parse_segments<S: CatalogSegment>(value: serde_json::Value) -> Result<Vec<S>> {
    serde_json::from_value(value).map_err(LakeSoulMetaDataError::from)
}

fn is_unique_violation(error: &LakeSoulMetaDataError) -> bool {
    match error {
        LakeSoulMetaDataError::PostgresError(error) => {
            error.code() == Some(&tokio_postgres::error::SqlState::UNIQUE_VIOLATION)
        }
        _ => false,
    }
}

/// Serialize staging registration with the vector catalog's physical sweep.
/// Acquire this before locking the maintenance claim row; publishers composing
/// those locks must follow the same order.
pub(crate) async fn lock_vector_staging_prefix(
    tx: &tokio_postgres::Transaction<'_>,
    index_prefix: &str,
) -> Result<()> {
    read_lease::lock_index_prefix(tx, IndexKind::Vector, index_prefix).await
}

/// Normalize a table/partition path to the store-relative form used by
/// index prefixes: strips the URL scheme, the S3 bucket (the object store
/// already knows it) and any trailing slash.
///
/// Mirrors the prefix derivation in `lakesoul-io`.
pub fn normalize_index_prefix(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    if let Some(rest) = trimmed
        .strip_prefix("s3://")
        .or_else(|| trimmed.strip_prefix("s3a://"))
    {
        return rest
            .split_once('/')
            .map(|(_, relative)| relative)
            .unwrap_or("")
            .trim_end_matches('/')
            .to_string();
    }
    trimmed
        .strip_prefix("file://")
        .unwrap_or(trimmed)
        .trim_end_matches('/')
        .to_string()
}

async fn delete_kind_under_pattern<C: tokio_postgres::GenericClient + Sync>(
    client: &C,
    kind: IndexKind,
    pattern: &str,
) -> Result<()> {
    client
        .execute(
            "delete from index_shard \
             where kind = $1 and left(index_prefix, length($2)) = $2",
            &[&kind.as_str(), &pattern],
        )
        .await?;
    Ok(())
}

/// Best-effort cleanup for a table path when `table_info` is already gone.
pub(crate) async fn clean_for_table_path<C: tokio_postgres::GenericClient + Sync>(
    client: &C,
    table_path: &str,
) -> Result<()> {
    let normalized = normalize_index_prefix(table_path);
    let normalized = normalized.trim_end_matches('/');
    if normalized.is_empty() {
        return Ok(());
    }
    let pattern = format!("{normalized}/");
    for kind in IndexKind::ALL {
        delete_kind_under_pattern(client, kind, &pattern).await?;
    }
    Ok(())
}

/// Best-effort table-level cleanup for the drop path.
pub(crate) async fn clean_for_table_id(
    client: &crate::pooled_client::PgConnection<'_>,
    table_id: &str,
) -> Result<()> {
    let Some(row) = client
        .query_opt(
            "select table_path from table_info where table_id = $1",
            &[&table_id],
        )
        .await?
    else {
        return Ok(());
    };
    let table_path: String = row.get(0);
    clean_for_table_path::<tokio_postgres::Client>(client, &table_path).await
}

/// Best-effort partition-level cleanup for the drop path.
pub(crate) async fn clean_for_partition(
    client: &crate::pooled_client::PgConnection<'_>,
    table_id: &str,
    partition_desc: &str,
) -> Result<()> {
    let Some(row) = client
        .query_opt(
            "select table_path from table_info where table_id = $1",
            &[&table_id],
        )
        .await?
    else {
        return Ok(());
    };
    let table_path: String = row.get(0);
    let base = normalize_index_prefix(&table_path);
    let base = base.trim_end_matches('/');
    if base.is_empty() {
        return Ok(());
    }
    let partition = partition_desc.trim_matches('/');
    let pattern = if partition.is_empty() {
        format!("{base}/")
    } else {
        format!("{base}/{partition}/")
    };
    for kind in IndexKind::ALL {
        delete_kind_under_pattern::<tokio_postgres::Client>(client, kind, &pattern)
            .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_matches_derived_prefixes() {
        assert_eq!(normalize_index_prefix("file:///tmp/tbl"), "/tmp/tbl");
        assert_eq!(normalize_index_prefix("s3://bucket/tbl/"), "tbl");
        assert_eq!(normalize_index_prefix("s3a://bucket/a/b"), "a/b");
        assert_eq!(normalize_index_prefix("/local/tbl/"), "/local/tbl");
    }

    #[test]
    fn cluster_stat_ratio() {
        let stat = ClusterIndexStat {
            cluster_id: 0,
            base_vectors: 100,
            delta_vectors: 50,
        };
        assert_eq!(stat.delta_ratio(), 0.5);
        let only_delta = ClusterIndexStat {
            cluster_id: 1,
            base_vectors: 0,
            delta_vectors: 5,
        };
        assert!(only_delta.delta_ratio().is_infinite());
        let empty = ClusterIndexStat {
            cluster_id: 2,
            base_vectors: 0,
            delta_vectors: 0,
        };
        assert_eq!(empty.delta_ratio(), 0.0);
    }

    #[test]
    fn resolved_vector_view_stats_are_ordered_and_reusable() {
        let segment = |cluster_id, segment_version, num_vectors| VectorSegmentEntry {
            cluster_id,
            segment_version,
            filename: format!("{cluster_id}-{segment_version}-{num_vectors}.seg"),
            num_vectors,
            file_size: 1,
            data_files: vec!["source.vortex".to_string()],
            birth_version: 7,
        };
        let view = IndexCommitView {
            shard_id: 1,
            commit_id: 12,
            generation: 3,
            version: 7,
            header: Vec::new(),
            segments: vec![
                segment(3, 0, 0),
                segment(0, 1, 20),
                segment(1, 4, 5),
                segment(0, 0, 40),
                segment(0, 2, 30),
                segment(0, 0, 60),
            ],
            covered_files: None,
            mutation_head: Some("current.delta".to_string()),
            mutation_records: 6,
        };
        let stats = view.cluster_stats();
        assert_eq!(
            stats,
            vec![
                ClusterIndexStat {
                    cluster_id: 0,
                    base_vectors: 100,
                    delta_vectors: 50
                },
                ClusterIndexStat {
                    cluster_id: 1,
                    base_vectors: 0,
                    delta_vectors: 5
                },
                ClusterIndexStat {
                    cluster_id: 3,
                    base_vectors: 0,
                    delta_vectors: 0
                },
            ]
        );
        assert_eq!(view.cluster_stats(), stats);
        assert_eq!(view.segments.len(), 6);
        assert_eq!((view.generation, view.version), (3, 7));
        assert_eq!(stats[0].delta_ratio(), 0.5);
        assert!(stats[0].delta_ratio() > 0.49);
        assert!(stats[0].delta_ratio() <= 0.5);
        assert!(stats[1].delta_ratio().is_infinite());
        assert_eq!(stats[2].delta_ratio(), 0.0);
    }

    #[test]
    fn empty_resolved_vector_view_has_no_drift_stats() {
        let view: IndexCommitView<VectorSegmentEntry> = IndexCommitView {
            shard_id: 1,
            commit_id: 1,
            generation: 1,
            version: 1,
            header: Vec::new(),
            segments: Vec::new(),
            covered_files: None,
            mutation_head: None,
            mutation_records: 0,
        };
        assert!(view.cluster_stats().is_empty());
    }

    #[test]
    fn vector_segment_sort_key_is_base_then_deltas() {
        let base = VectorSegmentEntry {
            cluster_id: 2,
            segment_version: 0,
            filename: "b".to_string(),
            num_vectors: 1,
            file_size: 1,
            data_files: Vec::new(),
            birth_version: 0,
        };
        let delta = VectorSegmentEntry {
            cluster_id: 1,
            segment_version: 3,
            filename: "d".to_string(),
            num_vectors: 1,
            file_size: 1,
            data_files: Vec::new(),
            birth_version: 0,
        };
        assert!(base.sort_key() > delta.sort_key());
    }
}

#[cfg(test)]
mod vector_layout_replacement_tests {
    use super::*;

    fn entry(
        cluster_id: u32,
        segment_version: u32,
        filename: &str,
        birth_version: u64,
    ) -> VectorSegmentEntry {
        VectorSegmentEntry {
            cluster_id,
            segment_version,
            filename: filename.into(),
            num_vectors: 10,
            file_size: 100,
            data_files: vec!["bucket/file.parquet".into()],
            birth_version,
        }
    }

    #[test]
    fn split_replaces_one_cluster_with_two_new_ids() {
        let cut = vec![entry(0, 0, "base-0.seg", 1), entry(1, 0, "base-1.seg", 1)];
        let current = cut.clone();
        let selected = vec![cut[0].clone()];
        let outputs = vec![
            entry(10, 0, "stage/split-10.seg", 4),
            entry(11, 0, "stage/split-11.seg", 4),
        ];
        let merged =
            replace_vector_layout(&cut, &current, &selected, &outputs, 4, "stage")
                .unwrap();
        assert_eq!(merged.len(), 3);
        assert!(merged.iter().any(|entry| entry.cluster_id == 1));
        assert!(merged.iter().any(|entry| entry.cluster_id == 10));
        assert!(merged.iter().any(|entry| entry.cluster_id == 11));
        assert!(!merged.iter().any(|entry| entry.cluster_id == 0));
    }

    #[test]
    fn merge_replaces_two_clusters_with_one_new_id() {
        let cut = vec![
            entry(0, 0, "base-0.seg", 1),
            entry(1, 0, "base-1.seg", 1),
            entry(2, 0, "base-2.seg", 1),
        ];
        let current = cut.clone();
        let selected = vec![cut[0].clone(), cut[1].clone()];
        let outputs = vec![entry(20, 0, "stage/merge-20.seg", 4)];
        let merged =
            replace_vector_layout(&cut, &current, &selected, &outputs, 4, "stage")
                .unwrap();
        assert_eq!(merged.len(), 2);
        assert!(merged.iter().any(|entry| entry.cluster_id == 2));
        assert!(merged.iter().any(|entry| entry.cluster_id == 20));
    }

    #[test]
    fn repack_accepts_same_ids_as_pack_ranges() {
        let cut = vec![entry(0, 0, "base-0.seg", 1), entry(1, 0, "base-1.seg", 1)];
        let current = cut.clone();
        let outputs = vec![
            entry(0, 0, "stage/pack.segpack#0:100", 4),
            entry(1, 0, "stage/pack.segpack#100:100", 4),
        ];
        let merged =
            replace_vector_repack(&cut, &current, &cut, &outputs, 4, "stage").unwrap();
        assert_eq!(merged, outputs);
    }

    #[test]
    fn repack_rejects_partial_selection() {
        let cut = vec![entry(0, 0, "base-0.seg", 1), entry(1, 0, "base-1.seg", 1)];
        let current = cut.clone();
        let outputs = vec![entry(0, 0, "stage/pack.segpack#0:100", 4)];
        assert!(
            replace_vector_repack(&cut, &current, &cut[..1], &outputs, 4, "stage")
                .is_err()
        );
    }

    #[test]
    fn layout_rejects_reused_remaining_cluster_id() {
        let cut = vec![entry(0, 0, "base-0.seg", 1), entry(1, 0, "base-1.seg", 1)];
        let current = cut.clone();
        let selected = vec![cut[0].clone()];
        // New id 1 collides with the untouched cluster.
        let outputs = vec![entry(1, 0, "stage/split-1.seg", 4)];
        assert!(
            replace_vector_layout(&cut, &current, &selected, &outputs, 4, "stage")
                .is_err()
        );
    }

    #[test]
    fn layout_rejects_concurrent_tail() {
        let cut = vec![entry(0, 0, "base-0.seg", 1)];
        let mut current = cut.clone();
        current.push(entry(0, 2, "delta-0.seg", 3));
        let selected = vec![cut[0].clone()];
        let outputs = vec![entry(10, 0, "stage/split-10.seg", 4)];
        assert!(
            replace_vector_layout(&cut, &current, &selected, &outputs, 4, "stage")
                .is_err()
        );
    }
}
