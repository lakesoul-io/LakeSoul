// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Durable catalog publication for vector index updates.
//!
//! A vector commit may carry a mutation sidecar: the keys inserted by a
//! delta build (upsert) or deleted by a delete-only commit.  Logical
//! validity is decided by the catalog revision of a segment
//! (`birth_version`) against the newest mutation revision of its key, so
//! this module owns the revision protocol shared by the DataFusion write
//! path and the Python bindings:
//!
//! 1. resolve the shard's current commit;
//! 2. stamp every new segment's `birth_version` with the revision it will
//!    be published at;
//! 3. write the immutable mutation object (delta, or a merged checkpoint
//!    once the chain grows too long);
//! 4. CAS-publish segments and mutation head in one catalog transaction.
//!
//! Publication is anchored to the exact index view captured before building.
//! A stale build is rejected; callers must plan fresh work instead of moving
//! encoded artifacts across generations or overwriting a newer snapshot.

use std::sync::Arc;

use lakesoul_metadata::error::LakeSoulMetaDataError;
use lakesoul_metadata::index_catalog::CoveredDataFile;
use lakesoul_metadata::index_catalog::{
    CommitMode, IndexCommitView, VectorCatalog, VectorSegmentEntry,
};
use object_store::ObjectStore;
use rootcause::{Report, report};
use tracing::{info, warn};
use uuid::Uuid;

use crate::IndexKey;
use crate::rabitq::mutation::{
    MutationBatch, MutationCheckpoint, checkpoint_filename, delta_filename, load_state,
    write_checkpoint, write_delta,
};
use crate::rabitq::segment::IndexStore;

/// Mutation deltas are merged into a checkpoint once the chain reaches
/// this many records.  A checkpoint bounds loading cost without shrinking
/// the key set, so a long-lived index still needs a rebuild eventually.
pub const MAX_MUTATION_RECORDS: u32 = 32;

/// How often a publication is retried after losing a CAS race.  A retry
/// only rewrites the mutation sidecar, never a segment file.
const COMMIT_ATTEMPTS: usize = 3;

type Result<T> = std::result::Result<T, Report>;

#[derive(Clone, Copy)]
struct SourceCommit<'a> {
    proof: &'a lakesoul_metadata::index_source::IndexSourceSnapshot,
    claim: Option<&'a lakesoul_metadata::maintenance::MaintenanceClaim>,
}

/// The catalog commit a publication produced.
#[derive(Debug, Clone)]
pub struct VectorCommitOutcome {
    pub commit_id: i64,
    pub generation: u64,
    pub version: u64,
    pub mutation_head: Option<String>,
    pub mutation_records: u32,
}

impl From<IndexCommitView<VectorSegmentEntry>> for VectorCommitOutcome {
    fn from(view: IndexCommitView<VectorSegmentEntry>) -> Self {
        Self {
            commit_id: view.commit_id,
            generation: view.generation,
            version: view.version,
            mutation_head: view.mutation_head,
            mutation_records: view.mutation_records,
        }
    }
}

/// Publish a built shard.
///
/// `segments` are the files a build just wrote (`birth_version` is a
/// placeholder).  `upserted_keys` are the keys a delta build inserted: they
/// are recorded in the mutation sidecar so older copies of the same key are
/// masked on the next load.  Rebuilds start a new generation and drop the
/// mutation chain, so their key list is ignored.
///
/// `base` must be the exact view captured before building, or `None` only
/// when the shard did not exist then. A stale expectation requires a fresh
/// source/index snapshot; this function never rebases encoded build artifacts.
///
/// Returns `Ok(None)` when there is nothing to publish (no segments).
#[allow(clippy::too_many_arguments)]
pub async fn commit_vector_build(
    store: &Arc<dyn ObjectStore>,
    catalog: &VectorCatalog,
    index_prefix: &str,
    header: &[u8],
    segments: Vec<VectorSegmentEntry>,
    upserted_keys: Vec<IndexKey>,
    mode: CommitMode,
    base: Option<&IndexCommitView<VectorSegmentEntry>>,
) -> Result<Option<VectorCommitOutcome>> {
    commit_vector_build_inner(
        store,
        catalog,
        index_prefix,
        header,
        segments,
        upserted_keys,
        mode,
        base,
        None,
    )
    .await
}

/// Publish build artifacts with row-visibility and source-order evidence.
/// A source advance invalidates the entire publication, including mutations.
#[allow(clippy::too_many_arguments)]
pub async fn commit_vector_build_with_source(
    store: &Arc<dyn ObjectStore>,
    catalog: &VectorCatalog,
    index_prefix: &str,
    header: &[u8],
    segments: Vec<VectorSegmentEntry>,
    upserted_keys: Vec<IndexKey>,
    mode: CommitMode,
    base: Option<&IndexCommitView<VectorSegmentEntry>>,
    source: &lakesoul_metadata::index_source::IndexSourceSnapshot,
) -> Result<Option<VectorCommitOutcome>> {
    commit_vector_build_inner(
        store,
        catalog,
        index_prefix,
        header,
        segments,
        upserted_keys,
        mode,
        base,
        Some(SourceCommit {
            proof: source,
            claim: None,
        }),
    )
    .await
}

/// Publish protected worker outputs only while its exact durable claim survives.
#[allow(clippy::too_many_arguments)]
pub async fn commit_claimed_vector_build(
    store: &Arc<dyn ObjectStore>,
    catalog: &VectorCatalog,
    index_prefix: &str,
    header: &[u8],
    segments: Vec<VectorSegmentEntry>,
    upserted_keys: Vec<IndexKey>,
    mode: CommitMode,
    base: Option<&IndexCommitView<VectorSegmentEntry>>,
    source: &lakesoul_metadata::index_source::IndexSourceSnapshot,
    claim: &lakesoul_metadata::maintenance::MaintenanceClaim,
) -> Result<Option<VectorCommitOutcome>> {
    commit_vector_build_inner(
        store,
        catalog,
        index_prefix,
        header,
        segments,
        upserted_keys,
        mode,
        base,
        Some(SourceCommit {
            proof: source,
            claim: Some(claim),
        }),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn commit_vector_build_inner(
    store: &Arc<dyn ObjectStore>,
    catalog: &VectorCatalog,
    index_prefix: &str,
    header: &[u8],
    mut segments: Vec<VectorSegmentEntry>,
    upserted_keys: Vec<IndexKey>,
    mode: CommitMode,
    base: Option<&IndexCommitView<VectorSegmentEntry>>,
    source: Option<SourceCommit<'_>>,
) -> Result<Option<VectorCommitOutcome>> {
    if segments.is_empty() && (mode != CommitMode::Delta || upserted_keys.is_empty()) {
        return Ok(None);
    }
    if catalog.is_dropped(index_prefix).await? {
        warn!(
            prefix = index_prefix,
            "vector index shard was dropped while a build was running; \
             discarding the build result instead of recreating it"
        );
        return Ok(None);
    }
    match mode {
        CommitMode::Rebuild => {
            commit_rebuild(catalog, index_prefix, header, segments, base, source).await
        }
        CommitMode::Delta => {
            let current = base.ok_or_else(|| {
                report!("vector delta build at '{index_prefix}' has no captured base; rebuild from a complete source snapshot")
            })?;
            if current.header != header {
                return Err(report!(
                    "vector delta header at '{index_prefix}' differs from its captured base; a complete rebuild is required"
                ));
            }
            let revision = current
                .version
                .checked_add(1)
                .ok_or_else(|| report!("vector revision overflow at '{index_prefix}'"))?;
            for segment in &mut segments {
                segment.birth_version = revision;
            }
            // Record coverage once per commit as well as on every new segment.
            //
            // The commit-level list is what the batch and DataFusion paths read
            // from the catalog view.  The per-segment lists are what the
            // `lakesoul-io` reader unions to decide whether a data file is
            // covered by the index; clearing them (the previous optimisation)
            // made every delta commit's files look uncovered there, so every
            // search re-scored those files exactly and merged the result with
            // the index hits.  A delta segment carries only the files of its own
            // commit, so keeping the list costs a few paths per segment.
            let covered_files =
                inherited_coverage(current, &segments, revision, source.as_ref());
            let phase = std::time::Instant::now();
            let (head, records) = if upserted_keys.is_empty() {
                (current.mutation_head.clone(), current.mutation_records)
            } else {
                write_mutation(store, index_prefix, current, revision, &upserted_keys)
                    .await?
            };
            let mutation_ms = phase.elapsed().as_millis();
            let commit_phase = std::time::Instant::now();
            let published = match commit_catalog(
                catalog,
                index_prefix,
                header,
                &segments,
                CommitMode::Delta,
                (current.generation, current.version),
                head,
                records,
                source,
                covered_files.as_deref(),
            )
            .await
            {
                Ok(view) => Ok(Some(view.into())),
                Err(error) if is_dropped(&error) => Ok(None),
                Err(error) if is_conflict(&error) => Err(report!(
                    "vector delta build at '{index_prefix}' is stale; capture a fresh source/index snapshot and build again: {error}"
                )),
                Err(error) => Err(report!(
                    "failed to commit vector index at '{index_prefix}': {error}"
                )),
            };
            if std::env::var_os("LAKESOUL_VECTOR_BUCKET_TIMING").is_some() {
                println!(
                    "VECTOR_PUBLISH_PHASE mutation_ms={mutation_ms} commit_ms={} keys={} segments={}",
                    commit_phase.elapsed().as_millis(),
                    upserted_keys.len(),
                    segments.len(),
                );
            }
            published
        }
    }
}

/// Publish a rebuilt shard against the view captured before reading its input.
/// A conflict must invalidate the build, not refresh its expected revision.
async fn commit_rebuild(
    catalog: &VectorCatalog,
    index_prefix: &str,
    header: &[u8],
    mut segments: Vec<VectorSegmentEntry>,
    base: Option<&IndexCommitView<VectorSegmentEntry>>,
    source: Option<SourceCommit<'_>>,
) -> Result<Option<VectorCommitOutcome>> {
    for segment in &mut segments {
        segment.birth_version = 1;
    }
    // A rebuild indexes the complete captured snapshot, so its coverage is the
    // proof's file list at rank 1 and the descriptors need no per-segment copy.
    let covered_files = source
        .as_ref()
        .map(|source| {
            source
                .proof
                .source_files
                .iter()
                .map(|file| CoveredDataFile {
                    path: file.path.clone(),
                    birth_version: 1,
                })
                .collect::<Vec<_>>()
        })
        .filter(|coverage| !coverage.is_empty());
    if covered_files.is_some() {
        for segment in &mut segments {
            segment.data_files.clear();
        }
    }
    let expected = base
        .map(|view| (view.generation, view.version))
        .unwrap_or((0, 0));
    match commit_catalog(
        catalog,
        index_prefix,
        header,
        &segments,
        CommitMode::Rebuild,
        expected,
        None,
        0,
        source,
        covered_files.as_deref(),
    )
    .await
    {
        Ok(view) => Ok(Some(view.into())),
        Err(error) if is_dropped(&error) => Ok(None),
        Err(error) if is_conflict(&error) => Err(report!(
            "vector rebuild at '{index_prefix}' is stale; capture a fresh source/index snapshot and rebuild: {error}"
        )),
        Err(error) => Err(report!(
            "failed to commit vector index rebuild at '{index_prefix}': {error}"
        )),
    }
}

#[allow(clippy::too_many_arguments)]

/// Coverage of the commit that is about to be published, or `None` when the
/// inherited coverage is unknown.
///
/// The previous commit is authoritative when it recorded coverage. Legacy
/// commits carry the lists inside their own descriptors, so their union (with
/// the per-artifact birth revision) is reconstructed from the *previous*
/// descriptors; the new segments' own lists are not used, because the caller
/// clears them once coverage is known.
fn inherited_coverage(
    current: &IndexCommitView<VectorSegmentEntry>,
    new_segments: &[VectorSegmentEntry],
    revision: u64,
    source: Option<&SourceCommit<'_>>,
) -> Option<Vec<CoveredDataFile>> {
    let mut merged: std::collections::BTreeMap<String, u64> =
        std::collections::BTreeMap::new();
    match current.covered_files.as_deref() {
        Some(coverage) => {
            for file in coverage {
                let rank = merged.entry(file.path.clone()).or_insert(0);
                *rank = (*rank).max(file.birth_version);
            }
        }
        None => {
            // Legacy commit: every existing artifact must carry its list, and a
            // single unknown artifact makes the whole coverage unknown.
            if current.segments.is_empty()
                || current
                    .segments
                    .iter()
                    .any(|segment| segment.data_files.is_empty())
            {
                return None;
            }
            for segment in &current.segments {
                for file in &segment.data_files {
                    let rank = merged.entry(file.clone()).or_insert(0);
                    *rank = (*rank).max(segment.birth_version);
                }
            }
        }
    }
    for segment in new_segments {
        for file in &segment.data_files {
            let rank = merged.entry(file.clone()).or_insert(0);
            *rank = (*rank).max(revision);
        }
    }
    // A CDC delta can contain only tombstones: there is no new vector segment,
    // so the delete file would otherwise be absent from `covered_files` even
    // though the source proof covers the complete snapshot.  Cover every file
    // the verified proof attests; existing ranks are preserved and files that
    // only arrived in this revision are stamped with it.
    if let Some(source) = source {
        for file in &source.proof.source_files {
            merged.entry(file.path.clone()).or_insert(revision);
        }
    }
    Some(
        merged
            .into_iter()
            .map(|(path, birth_version)| CoveredDataFile {
                path,
                birth_version,
            })
            .collect(),
    )
}

async fn commit_catalog(
    catalog: &VectorCatalog,
    prefix: &str,
    header: &[u8],
    segments: &[VectorSegmentEntry],
    mode: CommitMode,
    expected: (u64, u64),
    mutation_head: Option<String>,
    mutation_records: u32,
    source: Option<SourceCommit<'_>>,
    covered_files: Option<&[CoveredDataFile]>,
) -> lakesoul_metadata::error::Result<IndexCommitView<VectorSegmentEntry>> {
    if let Some(source) = source {
        let publication = lakesoul_metadata::index_catalog::IndexSourcePublication {
            mode,
            expected,
            mutation_head,
            mutation_records,
            source: source.proof,
        };
        match (source.claim, covered_files) {
            (Some(claim), Some(coverage)) => {
                catalog
                    .commit_claimed_source_coverage(
                        prefix,
                        header,
                        segments,
                        publication,
                        claim,
                        coverage,
                    )
                    .await
            }
            (Some(claim), None) => {
                catalog
                    .commit_claimed_source(prefix, header, segments, publication, claim)
                    .await
            }
            (None, Some(coverage)) => {
                catalog
                    .commit_with_source_coverage(
                        prefix,
                        header,
                        segments,
                        publication,
                        coverage,
                    )
                    .await
            }
            (None, None) => {
                catalog
                    .commit_with_source(prefix, header, segments, publication)
                    .await
            }
        }
    } else {
        catalog
            .commit_with_mutations(
                prefix,
                header,
                segments,
                mode,
                expected,
                mutation_head,
                mutation_records,
            )
            .await
    }
}

/// Durably delete `keys` from a shard without rewriting any segment.
///
/// The delete is a catalog commit with an empty segment list: the next
/// search masks every physical copy of the keys.  Deleting a key that is
/// not present is not an error.  Returns `Ok(None)` when the shard has no
/// commit, or when `keys` is empty.
pub async fn delete_vector_keys(
    store: &Arc<dyn ObjectStore>,
    catalog: &VectorCatalog,
    index_prefix: &str,
    keys: &[IndexKey],
) -> Result<Option<VectorCommitOutcome>> {
    if keys.is_empty() {
        return Ok(None);
    }
    let no_segments: Vec<VectorSegmentEntry> = Vec::new();
    for _ in 0..COMMIT_ATTEMPTS {
        let Some(current) = resolve(catalog, index_prefix).await? else {
            warn!(
                prefix = index_prefix,
                "delete requested for a shard without an index; no-op"
            );
            return Ok(None);
        };
        let revision = current.version + 1;
        let (head, records) =
            write_mutation(store, index_prefix, &current, revision, keys).await?;
        match catalog
            .commit_with_mutations(
                index_prefix,
                &current.header,
                &no_segments,
                CommitMode::Delta,
                (current.generation, current.version),
                head,
                records,
            )
            .await
        {
            Ok(view) => return Ok(Some(view.into())),
            Err(error) if is_conflict(&error) => {
                warn!(
                    prefix = index_prefix,
                    "vector delete commit lost a race; rewriting the mutation \
                     sidecar and retrying"
                );
            }
            Err(error) => {
                return Err(report!(
                    "failed to commit vector index delete at \
                     '{index_prefix}': {error}"
                ));
            }
        }
    }
    Err(report!(
        "vector index delete at '{index_prefix}' kept conflicting with \
         concurrent commits"
    ))
}

async fn resolve(
    catalog: &VectorCatalog,
    index_prefix: &str,
) -> Result<Option<IndexCommitView<VectorSegmentEntry>>> {
    catalog.resolve(index_prefix).await.map_err(|error| {
        report!("failed to resolve vector index at '{index_prefix}': {error}")
    })
}

fn is_conflict(error: &LakeSoulMetaDataError) -> bool {
    matches!(error, LakeSoulMetaDataError::IndexVersionConflict { .. })
}

/// A concurrent `drop_vector_index` won the race.  Index maintenance is
/// best-effort and must never fail the data commit that triggered it.
fn is_dropped(error: &LakeSoulMetaDataError) -> bool {
    matches!(error, LakeSoulMetaDataError::IndexDropped { .. })
}

/// Write the object that records `keys` at `revision`.
///
/// Returns the new mutation head and the chain length it represents.
async fn write_mutation(
    store: &Arc<dyn ObjectStore>,
    index_prefix: &str,
    current: &IndexCommitView<VectorSegmentEntry>,
    revision: u64,
    keys: &[IndexKey],
) -> Result<(Option<String>, u32)> {
    let istore = IndexStore::new(
        store.clone(),
        index_prefix.trim_end_matches('/').to_string(),
    );
    let txid = Uuid::new_v4().simple().to_string();
    let merge_into_checkpoint = current.mutation_head.is_some()
        && current.mutation_records >= MAX_MUTATION_RECORDS;
    if merge_into_checkpoint {
        let head = current.mutation_head.as_deref().unwrap_or_default();
        let mut state = load_state(
            &istore,
            Some(head),
            current.mutation_records,
            current.version,
        )
        .await
        .map_err(|error| {
            report!(
                "failed to load the vector mutation chain at \
                         '{index_prefix}': {error}"
            )
        })?;
        state.apply_delta(revision, keys);
        let checkpoint = MutationCheckpoint::new(revision, state.entries().to_vec());
        let key = checkpoint_filename(current.generation, &txid);
        write_checkpoint(&istore, &key, &checkpoint)
            .await
            .map_err(|error| {
                report!(
                    "failed to write the vector mutation checkpoint at \
                     '{index_prefix}': {error}"
                )
            })?;
        info!(
            prefix = index_prefix,
            revision,
            entries = checkpoint.entries.len(),
            "wrote a merged vector mutation checkpoint"
        );
        Ok((Some(key), 1))
    } else {
        let batch =
            MutationBatch::new(revision, current.mutation_head.clone(), keys.to_vec());
        let key = delta_filename(current.generation, &txid);
        write_delta(&istore, &key, &batch).await.map_err(|error| {
            report!(
                "failed to write the vector mutation delta at \
                     '{index_prefix}': {error}"
            )
        })?;
        Ok((Some(key), current.mutation_records.saturating_add(1)))
    }
}
