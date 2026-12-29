// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Text index splits: local build, bundle upload, cached open.
//!
//! A split is one self-contained Tantivy index built from a batch of rows.
//! It is stored as a single immutable object
//! `{index_prefix}/{split_id}.split` whose payload bundles every Tantivy
//! file plus a JSON footer with offsets and CRCs.  A single object per
//! split keeps the shared catalog/GC contract (one unique file name per
//! segment) and makes opening a split a single download.
//!
//! Object layout:
//!
//! ```text
//! {table dir}/_text_index/{column}/{partition_desc}/{bucket_id}/{split_id}.split
//! ```

use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use lakesoul_common::CatalogSegment;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::WriteMultipart;
use object_store::path::Path as ObjectPath;
use serde::{Deserialize, Serialize};
use tantivy::merge_policy::NoMergePolicy;
use tantivy::schema::TantivyDocument;
use tantivy::{Index, IndexWriter, Term};
use tracing::{debug, info};

use crate::TextError;
use crate::config::TextIndexConfig;
use crate::error::Result;
use crate::schema::TextSchema;
use crate::tokenizer::register_tokenizers;

/// Format version of the split bundle.
pub const SPLIT_FORMAT_VERSION: u32 = 1;

/// Bundle file magic.
const BUNDLE_MAGIC: &[u8; 4] = b"LSTX";
/// Header length: magic (4) + format version (4).
const BUNDLE_HEADER_LEN: usize = 8;
/// Trailer holding the footer JSON length.
const BUNDLE_FOOTER_LEN_BYTES: usize = 4;

/// Default writer memory budget while building a split.
pub const DEFAULT_WRITER_MEMORY_BUDGET: usize = 128 * 1024 * 1024;

/// Chunk size of the streaming split upload.
///
/// The bundle is produced from local Tantivy files and written to the object
/// store in bounded chunks; it never needs to exist as one in-memory buffer.
/// One chunk is buffered and at most one upload is in flight, which keeps
/// multipart behaviour correct for sequential backends as well as S3-like
/// ones.
const BUNDLE_UPLOAD_CHUNK_BYTES: usize = 16 * 1024 * 1024;
/// Size of one local read while streaming a Tantivy file into the bundle.
const BUNDLE_READ_CHUNK_BYTES: usize = 1024 * 1024;

/// Environment variable overriding the local split cache directory.
pub const ENV_SPLIT_CACHE_DIR: &str = "LAKESOUL_TEXT_SPLIT_CACHE_DIR";

/// One text index split referenced by a catalog commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextSplitEntry {
    /// Unique id of the split.
    pub split_id: String,
    /// Object name of the split bundle, relative to the shard prefix.
    pub filename: String,
    /// Number of documents in the split.
    pub num_docs: u64,
    /// Size of the split bundle in bytes.
    pub file_size: u64,
    /// Bundle format version.
    pub format_version: u32,
    /// Data files whose rows this split indexed.  Empty for splits written
    /// before coverage tracking.
    #[serde(default)]
    pub data_files: Vec<String>,
    /// True when this split was built from CDC-visible rows (delete
    /// tombstones filtered after merge-on-read).  Only a full rebuild over
    /// all active files may set this; CDC readers require it before trusting
    /// the split as an exact-cover snapshot.
    #[serde(default)]
    pub cdc_visibility_complete: bool,
    /// True when this split was built from one raw CDC delta (delete rows
    /// filtered) on top of an earlier commit.  Old versions of the keys in this
    /// delta may still live in earlier splits and are hidden by the commit's
    /// mutation chain.  A base snapshot (`cdc_visibility_complete`) and a delta
    /// are mutually exclusive.
    #[serde(default)]
    pub cdc_delta: bool,
    /// Commit revision at which the split's documents became visible.  A
    /// physical document is live only while its split birth revision is at or
    /// after the key's latest mutation revision.  Legacy splits default to 0,
    /// which is older than every mutation revision and therefore still subject
    /// to filtering.
    #[serde(default)]
    pub birth_version: u64,
    /// Exact CDC change column used for the build of a snapshot
    /// (`cdc_visibility_complete`) or delta (`cdc_delta`) split.  `None` for
    /// non-CDC builds and for legacy CDC splits written before this field
    /// existed.  Neither kind must be trusted for a CDC fast path unless the
    /// table/query CDC identity matches: [`Self::matches_cdc_column`] (and
    /// [`Self::covers_exactly_for`] for snapshots) rejects a mismatched
    /// identity, so a property change forces a rebuild instead of reusing a
    /// stale CDC proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cdc_change_column: Option<String>,
    /// True when this split was produced while the commit's append-only proof
    /// held: a full non-CDC rebuild read the current rows in strictly
    /// increasing primary-key order, or a delta build proved that the previous
    /// commit was clean and every new primary key was absent from the earlier
    /// splits.  A commit is dead-document-free for the multi-split PK/score
    /// index-only fast path only when *every* split carries this flag.  Legacy
    /// splits, CDC splits and any commit containing an overlapping or
    /// unordered delta leave it false; exact rescoring remains their fallback.
    #[serde(default)]
    pub clean_chain: bool,
}

impl TextSplitEntry {
    /// Whether this split's recorded data-file coverage is exactly
    /// `active_files` and, for CDC tables, it was built from visible rows.
    ///
    /// Ordering is ignored, duplicates and partial coverage are rejected.
    pub fn covers_exactly(&self, active_files: &[String], cdc_required: bool) -> bool {
        if self.data_files.is_empty() || self.data_files.len() != active_files.len() {
            return false;
        }
        if cdc_required && !self.cdc_visibility_complete {
            return false;
        }
        let mut covered = std::collections::HashSet::with_capacity(self.data_files.len());
        if !self
            .data_files
            .iter()
            .all(|file| covered.insert(file.as_str()))
        {
            return false;
        }
        let mut active = std::collections::HashSet::with_capacity(active_files.len());
        if !active_files.iter().all(|file| active.insert(file.as_str())) {
            return false;
        }
        covered == active
    }

    /// Whether this split's CDC proof identity matches the current view.
    ///
    /// A non-CDC split must not satisfy a CDC query (it may contain delete
    /// tombstones as documents), while a CDC split must record the exact
    /// change column it was built with.  Legacy CDC splits without the column
    /// identity intentionally fail this check and are rebuilt instead of
    /// being trusted.
    pub fn matches_cdc_column(&self, cdc_column: Option<&str>) -> bool {
        match cdc_column {
            Some(column) => {
                (self.cdc_visibility_complete || self.cdc_delta)
                    && self.cdc_change_column.as_deref() == Some(column)
            }
            None => {
                !self.cdc_visibility_complete
                    && !self.cdc_delta
                    && self.cdc_change_column.is_none()
            }
        }
    }

    /// Exact-cover proof for a specific build/query view: the split must cover
    /// every active file and its CDC identity must match `cdc_column`.
    ///
    /// Callers that know the table/query CDC mode should use this instead of
    /// [`Self::covers_exactly`] alone.
    pub fn covers_exactly_for(
        &self,
        active_files: &[String],
        cdc_column: Option<&str>,
    ) -> bool {
        self.covers_exactly(active_files, cdc_column.is_some())
            && self.matches_cdc_column(cdc_column)
    }
}

/// Whether a shard's splits exactly partition `active_files`, with every
/// split matching the expected CDC identity.
///
/// Unlike [`TextSplitEntry::covers_exactly_for`], which proves one split over
/// the whole file set, this accepts a sequence of non-empty, disjoint splits
/// whose union is exactly `active_files`.  Prefix+tail hybrid uses it to prove
/// that multiple incremental prefix splits cover every covered prefix file;
/// stale rows inside those prefix splits are handled by exact rescoring, while
/// CDC tables may pass their change column to require the CDC identity; a
/// mutation-backed CDC multi-split commit is admitted only through
/// [`text_cdc_incremental_ready`], never through this predicate alone.
/// Ordering is ignored; duplicate files, empty splits, partial coverage, and
/// CDC identity mismatches are rejected.
pub fn splits_cover_exactly_for(
    splits: &[TextSplitEntry],
    active_files: &[String],
    cdc_column: Option<&str>,
) -> bool {
    if splits.is_empty() || active_files.is_empty() {
        return false;
    }
    let mut active = std::collections::HashSet::with_capacity(active_files.len());
    if !active_files.iter().all(|file| active.insert(file.as_str())) {
        return false;
    }
    let mut covered = std::collections::HashSet::with_capacity(active_files.len());
    for split in splits {
        if split.data_files.is_empty() || !split.matches_cdc_column(cdc_column) {
            return false;
        }
        for file in &split.data_files {
            if !active.contains(file.as_str()) || !covered.insert(file.as_str()) {
                return false;
            }
        }
    }
    covered == active
}

/// Whether `splits` prove that a CDC commit covers `active_files` exactly,
/// either as one full snapshot or as a base snapshot plus mutation-backed
/// delta splits.
///
/// A full rebuild publishes one `cdc_visibility_complete` split with no
/// mutation chain.  An incremental commit appends `cdc_delta` splits whose
/// documents are visible as of `commit_version`; stale copies in the earlier
/// splits are hidden by the commit's mutation chain, which must be present
/// whenever a delta contributed documents.  The base split is always the first
/// one in commit order, every split records the query's change column, and the
/// splits' data files must partition `active_files` without overlap.
///
/// The caller still has to load and apply the mutation chain for document
/// validity; this proof only establishes that the sidecar is structurally
/// required and that no file, and therefore no row version, can be missing
/// from the commit.
pub fn text_cdc_incremental_ready(
    splits: &[TextSplitEntry],
    active_files: &[String],
    cdc_column: Option<&str>,
    mutation_head: Option<&str>,
    mutation_records: u32,
    commit_version: u64,
) -> bool {
    let Some(column) = cdc_column else {
        return false;
    };
    if splits.is_empty() || active_files.is_empty() {
        return false;
    }
    if mutation_head.is_some() != (mutation_records > 0) {
        return false;
    }
    if !splits
        .iter()
        .all(|split| split.matches_cdc_column(Some(column)))
    {
        return false;
    }
    let base = &splits[0];
    if !base.cdc_visibility_complete
        || base.cdc_delta
        || base.cdc_change_column.as_deref() != Some(column)
    {
        return false;
    }
    if splits.len() == 1 {
        return mutation_head.is_none()
            && mutation_records == 0
            && base.covers_exactly_for(active_files, Some(column));
    }
    let mut active = std::collections::HashSet::with_capacity(active_files.len());
    if !active_files.iter().all(|file| active.insert(file.as_str())) {
        return false;
    }
    let mut covered = std::collections::HashSet::with_capacity(active_files.len());
    let mut previous_birth = None;
    for (index, split) in splits.iter().enumerate() {
        if split.data_files.is_empty() {
            return false;
        }
        // Mutation visibility compares each split's birth revision with the
        // key's latest mutation revision.  Commit order must therefore be a
        // strictly increasing revision order; equal or decreasing revisions
        // could make an older physical document look live.
        if previous_birth.is_some_and(|previous| split.birth_version <= previous) {
            return false;
        }
        previous_birth = Some(split.birth_version);
        if index == 0 {
            if split.birth_version > commit_version {
                return false;
            }
        } else {
            // A delta split's documents are visible from its commit revision
            // onward, so its birth revision must be known and not in the
            // future of the resolved commit.
            if !split.cdc_delta
                || split.cdc_visibility_complete
                || split.birth_version == 0
                || split.birth_version > commit_version
            {
                return false;
            }
        }
        for file in &split.data_files {
            if !active.contains(file.as_str()) || !covered.insert(file.as_str()) {
                return false;
            }
        }
    }
    if covered != active {
        return false;
    }
    // Every delta split covers data files whose upserts, deletes, or empty
    // text rows can supersede base documents.  Even when a delta indexed no
    // documents (tombstone-only or empty-text rows), its mutation keys are
    // what hide the corresponding base copies; a multi-split commit without a
    // mutation chain cannot prove that visibility, so it must be rebuilt.
    if mutation_head.is_none() {
        return false;
    }
    true
}

/// Whether `splits` prove that an incremental commit covers `active_files`
/// exactly, either as a clean/trusted base chain or as mutation-backed delta
/// splits appended to one.
///
/// CDC commits are delegated to [`text_cdc_incremental_ready`] unchanged.
/// A non-CDC commit has no change column, so an overlapping plain upsert can
/// only be trusted when the commit carries a mutation chain: the chain hides
/// every stale copy of a rewritten key before top-k, exactly like the CDC
/// path.  The chain's splits are the contiguous non-clean suffix; a single
/// leading non-clean split may serve as a trusted exact-cover base snapshot.
/// The prefix before that suffix must be dead-document-free by the existing
/// append-only rules: every split carries [`TextSplitEntry::clean_chain`], or
/// the prefix is a single exact-cover split (the legacy trust already used by
/// [`text_index_only_cover`]).  Every mutation-backed delta must be non-clean,
/// carry a birth revision between one and the resolved commit, and the union
/// of all splits must partition `active_files` without overlap.  The builder
/// only starts a mutation chain on top of a clean/trusted base or an
/// already-proven mutation chain, so a legacy overlapping chain without a
/// sidecar cannot be misclassified as mutation-backed.
///
/// The caller still has to load and apply the mutation chain for document
/// validity; this proof only establishes that the sidecar is structurally
/// required and that no active file is missing from the commit.
pub fn text_mutation_incremental_ready(
    splits: &[TextSplitEntry],
    active_files: &[String],
    cdc_column: Option<&str>,
    mutation_head: Option<&str>,
    mutation_records: u32,
    commit_version: u64,
) -> bool {
    if let Some(column) = cdc_column {
        return text_cdc_incremental_ready(
            splits,
            active_files,
            Some(column),
            mutation_head,
            mutation_records,
            commit_version,
        );
    }
    if splits.is_empty() || active_files.is_empty() {
        return false;
    }
    if mutation_head.is_none() || mutation_records == 0 {
        return false;
    }
    if !splits.iter().all(|split| split.matches_cdc_column(None)) {
        return false;
    }
    let Some(first_dirty) = splits.iter().position(|split| !split.clean_chain) else {
        return false;
    };
    // The base prefix is every split before the first mutation-backed delta.
    // A single leading dirty split is also accepted as a trusted snapshot: a
    // full non-CDC rebuild with unordered input does not set `clean_chain`, yet
    // `text_index_only_cover` already trusts it as an exact-cover snapshot.
    // The builder only starts a mutation chain on top of a clean/trusted base
    // or an already-proven mutation chain, so an old overlapping chain without
    // a sidecar is never admitted here.
    let mutation_start = first_dirty.max(1);
    if mutation_start >= splits.len() {
        return false;
    }
    let base = &splits[..mutation_start];
    if base.len() > 1 && !splits_form_clean_chain(base) {
        return false;
    }
    if base
        .iter()
        .any(|split| split.data_files.is_empty() || split.birth_version > commit_version)
    {
        return false;
    }
    if splits[mutation_start..].iter().any(|split| {
        split.clean_chain
            || split.data_files.is_empty()
            || split.birth_version == 0
            || split.birth_version > commit_version
    }) {
        return false;
    }
    let mut active = std::collections::HashSet::with_capacity(active_files.len());
    if !active_files.iter().all(|file| active.insert(file.as_str())) {
        return false;
    }
    let mut covered = std::collections::HashSet::with_capacity(active_files.len());
    let mut previous_birth = None;
    for split in splits {
        if previous_birth.is_some_and(|previous| split.birth_version <= previous) {
            return false;
        }
        previous_birth = Some(split.birth_version);
        for file in &split.data_files {
            if !active.contains(file.as_str()) || !covered.insert(file.as_str()) {
                return false;
            }
        }
    }
    covered == active
}

/// Whether every split in a commit carries the append-only clean-chain proof.
///
/// The flag is recorded per split in commit order (base first, deltas after).
/// A legacy or overlapping commit has at least one split without the proof, so
/// it must keep the full-row exact-rescoring path.
pub fn splits_form_clean_chain(splits: &[TextSplitEntry]) -> bool {
    !splits.is_empty() && splits.iter().all(|split| split.clean_chain)
}

/// Whether `splits` prove exact, dead-document-free coverage of
/// `active_files` for the PK/score index-only fast path.
///
/// Single-split commits keep the existing exact-cover trust (including legacy
/// splits without [`TextSplitEntry::clean_chain`]).  Multi-split commits need a
/// complete non-CDC clean chain in addition to exact file coverage; CDC
/// mutation-backed deltas are proved by [`text_cdc_incremental_ready`] instead
/// (their stale documents are filtered through the mutation chain before
/// top-k, not ruled out by the clean-chain guarantee).
pub fn text_index_only_cover(
    splits: &[TextSplitEntry],
    active_files: &[String],
    cdc_column: Option<&str>,
) -> bool {
    if splits.len() == 1 {
        return splits[0].covers_exactly_for(active_files, cdc_column);
    }
    cdc_column.is_none()
        && splits_form_clean_chain(splits)
        && splits_cover_exactly_for(splits, active_files, None)
}

impl CatalogSegment for TextSplitEntry {
    fn filename(&self) -> &str {
        &self.filename
    }

    fn data_files(&self) -> &[String] {
        &self.data_files
    }

    fn sort_key(&self) -> (u64, u64) {
        // Splits have no natural numeric order; the stable sort keeps the
        // commit insertion order.
        (0, 0)
    }
}

/// Whether a shard's delta history outweighs its compacted base.
///
/// A rebuild publishes a single split (the generation's base); every delta
/// build appends one split.  Superseded and deleted rows stay in the base
/// and earlier delta splits until the next rebuild, so the accumulated delta
/// documents are the (upper-bounded) stale part.  Comparing them to the base
/// amortises the rebuild cost: writing about as many documents as the base
/// holds triggers the next compaction.
///
/// `splits` must be in commit order (as stored by the catalog), so the first
/// entry is the base of the current generation.
pub fn drift_exceeds_threshold(splits: &[TextSplitEntry], max_delta_ratio: f32) -> bool {
    let Some(base) = splits.first().map(|split| split.num_docs) else {
        return false;
    };
    let total: u64 = splits.iter().map(|split| split.num_docs).sum();
    let delta = total.saturating_sub(base);
    base > 0 && delta as f32 / base as f32 > max_delta_ratio
}

/// One file inside a split bundle.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct BundleFile {
    name: String,
    offset: u64,
    len: u64,
    crc32: u32,
}

/// Footer of a split bundle.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct BundleFooter {
    format_version: u32,
    num_docs: u64,
    files: Vec<BundleFile>,
}

/// How a streaming split writer treats primary keys it receives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextSplitMode {
    /// Arbitrary order and repeated keys: the last occurrence of a key wins.
    Upsert,
    /// Keys must be strictly increasing (and therefore unique). A violation
    /// is rejected before the split is published.
    StrictlyIncreasing,
}

/// A split being built incrementally from `(primary key, text)` rows.
///
/// Unlike [`write_split`], this writer never needs the whole input in memory.
/// The Tantivy index is built in a local temporary directory; [`finish`]
/// commits, force-merges it into one segment, and streams the bundle to the
/// object store. Dropping the writer before `finish` discards the temporary
/// index without publishing anything.
pub struct TextSplitWriter {
    // Drop order matters: stop the writer (and release its lock) before the
    // index directory, and remove the directory last.
    writer: IndexWriter,
    index: Index,
    temp_dir: tempfile::TempDir,
    text_schema: TextSchema,
    mode: TextSplitMode,
    force_single_segment: bool,
    last_id: Option<u64>,
    added_docs: u64,
    split_id: String,
    filename: String,
}

impl TextSplitWriter {
    /// Create a local staging index for a new split.
    ///
    /// By default the finished split has one segment: background merging is
    /// disabled and `finish` merges explicitly. Use
    /// [`TextSplitWriter::with_force_single_segment`] to keep Tantivy's normal
    /// merge policy and allow multiple segments instead.
    pub fn new(
        config: &TextIndexConfig,
        memory_budget: usize,
        mode: TextSplitMode,
    ) -> Result<Self> {
        Self::with_force_single_segment(config, memory_budget, mode, true)
    }

    /// Create a writer and choose whether the split must end in one segment.
    ///
    /// Multi-segment splits remain one bundle object and can still be opened
    /// and searched normally; an opened split only needs its immutable
    /// segments. Building without the final rewrite of every posting list can
    /// be cheaper, at the cost of segment-level query overhead.
    pub fn with_force_single_segment(
        config: &TextIndexConfig,
        memory_budget: usize,
        mode: TextSplitMode,
        force_single_segment: bool,
    ) -> Result<Self> {
        let split_id = uuid::Uuid::new_v4().simple().to_string();
        let filename = format!("{split_id}.split");
        let temp_dir = tempfile::tempdir()?;
        let text_schema = TextSchema::build(config);
        let index = Index::create_in_dir(temp_dir.path(), text_schema.schema.clone())?;
        register_tokenizers(&index);
        let budget = memory_budget.max(15_000_000);
        // A single indexing thread produces a single segment per commit for
        // batches that fit the memory budget.
        let writer: IndexWriter = index.writer_with_num_threads(1, budget)?;
        if force_single_segment {
            // Large batches flush several segments while indexing; merging is
            // done explicitly in `finish`. Background merges are disabled so
            // they cannot retire segments between the id lookup and the
            // forced merge.
            writer.set_merge_policy(Box::new(NoMergePolicy));
        }
        Ok(Self {
            writer,
            index,
            temp_dir,
            text_schema,
            mode,
            force_single_segment,
            last_id: None,
            added_docs: 0,
            split_id,
            filename,
        })
    }

    /// Number of documents added so far.
    pub fn num_documents(&self) -> u64 {
        self.added_docs
    }

    /// Add one document.
    ///
    /// In [`TextSplitMode::Upsert`] this deletes the primary key before adding
    /// the document, so the last occurrence wins. In
    /// [`TextSplitMode::StrictlyIncreasing`] the key must be greater than the
    /// previous one; an error leaves the caller free to discard the writer.
    pub fn add_document(&mut self, id: u64, text: &str) -> Result<()> {
        if self.mode == TextSplitMode::StrictlyIncreasing {
            if let Some(last) = self.last_id
                && id <= last
            {
                return Err(TextError::NonIncreasingKey {
                    current: id,
                    previous: last,
                });
            }
        } else {
            // Upsert semantics: the last document of a primary key wins. A
            // rebuilt shard reads every active data file, so an updated row
            // appears once per version; without this the split would index all
            // of them and only the exact verification pass would drop the
            // stale copies.
            self.writer
                .delete_term(Term::from_field_u64(self.text_schema.pk_field, id));
        }
        let mut document = TantivyDocument::new();
        document.add_u64(self.text_schema.pk_field, id);
        document.add_text(self.text_schema.text_field, text);
        self.writer.add_document(document)?;
        self.last_id = Some(id);
        self.added_docs += 1;
        Ok(())
    }

    /// Commit the staged index, merge it to one segment, and upload the
    /// bundle. Returns the catalog entry of the new split.
    pub async fn finish(
        self,
        store: &Arc<dyn ObjectStore>,
        index_prefix: &str,
    ) -> Result<TextSplitEntry> {
        let TextSplitWriter {
            mut writer,
            index,
            temp_dir,
            split_id,
            filename,
            added_docs,
            mode,
            force_single_segment,
            ..
        } = self;
        info!(
            index_prefix,
            split_id,
            docs = added_docs,
            mode = ?mode,
            "building text index split"
        );
        // Opt-in stage timing for benchmark/field diagnostics; silent unless
        // LAKESOUL_TEXT_PROFILE is set, so it does not affect normal builds.
        let profile = std::env::var_os("LAKESOUL_TEXT_PROFILE").is_some();
        let t0 = Instant::now();
        writer.commit()?;
        let commit_s = t0.elapsed().as_secs_f64();
        let t1 = Instant::now();
        if force_single_segment {
            // Large batches may flush more than one segment; merge them into
            // one so an opened split has a single segment and no per-segment
            // query overhead.
            let segment_ids = index.searchable_segment_ids()?;
            if segment_ids.len() > 1 {
                writer.merge(&segment_ids).wait()?;
                writer.commit()?;
            }
        }
        writer.wait_merging_threads()?;
        let merge_s = t1.elapsed().as_secs_f64();
        // Live documents only: `delete_term` tombstones the superseded copies.
        let num_docs = index.reader()?.searcher().num_docs();
        drop(index);

        let object_path = ObjectPath::from(format!(
            "{}/{}",
            index_prefix.trim_end_matches('/'),
            filename
        ));
        let t2 = Instant::now();
        let (file_size, file_count) =
            upload_bundle_streaming(store, &object_path, temp_dir.path(), num_docs)
                .await?;
        let upload_s = t2.elapsed().as_secs_f64();
        if profile {
            eprintln!(
                "lakesoul-text split profile: docs={added_docs} commit_s={commit_s:.3} \
                 merge_s={merge_s:.3} upload_s={upload_s:.3} \
                 force_single_segment={force_single_segment}"
            );
        }
        debug!(
            index_prefix,
            filename,
            bytes = file_size,
            files = file_count,
            "uploaded text index split"
        );
        Ok(TextSplitEntry {
            split_id,
            filename,
            num_docs,
            file_size,
            format_version: SPLIT_FORMAT_VERSION,
            // The caller records which data files the split covers; a bare
            // writer call has no input file list.
            data_files: Vec::new(),
            cdc_visibility_complete: false,
            cdc_delta: false,
            birth_version: 0,
            cdc_change_column: None,
            clean_chain: false,
        })
    }
}

/// Build one split from `(primary key, text)` rows and upload its bundle.
///
/// The Tantivy index is built in a local temporary directory, force-merged
/// into a single segment (so opening a split only touches one segment), then
/// bundled and uploaded. Returns the catalog entry of the new split.
pub async fn write_split(
    store: &Arc<dyn ObjectStore>,
    index_prefix: &str,
    config: &TextIndexConfig,
    docs: &[(u64, String)],
    memory_budget: usize,
) -> Result<TextSplitEntry> {
    // A strictly increasing input already has unique primary keys, so no
    // earlier document in this fresh index can be superseded. This check is
    // about the actual input, not the caller's storage format or provenance.
    let mode = if docs.windows(2).all(|pair| pair[0].0 < pair[1].0) {
        TextSplitMode::StrictlyIncreasing
    } else {
        TextSplitMode::Upsert
    };
    let mut writer = TextSplitWriter::new(config, memory_budget, mode)?;
    for (id, text) in docs {
        writer.add_document(*id, text)?;
    }
    writer.finish(store, index_prefix).await
}

/// One local Tantivy file to stream into a bundle.
struct BundleSource {
    name: String,
    path: PathBuf,
}

/// List the files a split bundle must contain, without reading them.
///
/// Lock/managed files and non-files are skipped, and names are sorted for
/// deterministic bundles.
fn collect_bundle_sources(dir: &Path) -> Result<Vec<BundleSource>> {
    let mut sources = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with('.') || name.ends_with(".lock") {
            continue;
        }
        sources.push(BundleSource {
            name,
            path: entry.path(),
        });
    }
    sources.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(sources)
}

/// Stream the Tantivy files into one `LSTX` bundle and upload it in fixed-size
/// chunks.
///
/// The local index files remain the source of truth; the bundle is written
/// sequentially with per-file CRCs, then finished with the same footer layout
/// as [`build_bundle`]. Only one read chunk and one upload chunk are held in
/// memory at a time. If reading or uploading fails before completion, the
/// multipart upload is aborted best-effort.
async fn upload_bundle_streaming(
    store: &Arc<dyn ObjectStore>,
    object_path: &ObjectPath,
    dir: &Path,
    num_docs: u64,
) -> Result<(u64, usize)> {
    let sources = collect_bundle_sources(dir)?;
    if sources.is_empty() {
        return Err(TextError::Invalid(
            "text index split produced no files".to_string(),
        ));
    }
    let upload = store.put_multipart(object_path).await?;
    let mut writer =
        WriteMultipart::new_with_chunk_size(upload, BUNDLE_UPLOAD_CHUNK_BYTES);
    let result = write_bundle_to_upload(&mut writer, &sources, num_docs).await;
    match result {
        Ok(file_size) => {
            writer.finish().await?;
            Ok((file_size, sources.len()))
        }
        Err(error) => {
            // Best effort: keep the original read/encode error and leave no
            // unreferenced multipart upload when the backend allows abort.
            let _ = writer.abort().await;
            Err(error)
        }
    }
}

async fn write_bundle_to_upload(
    writer: &mut WriteMultipart,
    sources: &[BundleSource],
    num_docs: u64,
) -> Result<u64> {
    let mut written = 0u64;
    writer.write(BUNDLE_MAGIC);
    writer.write(&SPLIT_FORMAT_VERSION.to_le_bytes());
    written += BUNDLE_HEADER_LEN as u64;

    let mut files = Vec::with_capacity(sources.len());
    let mut buffer = vec![0u8; BUNDLE_READ_CHUNK_BYTES];
    for source in sources {
        let offset = written;
        let mut file = File::open(&source.path)?;
        let mut hasher = crc32fast::Hasher::new();
        let mut len = 0u64;
        loop {
            let read = file.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            let chunk = &buffer[..read];
            hasher.update(chunk);
            writer.write(chunk);
            written += read as u64;
            len += read as u64;
            // Serial backpressure is the portable choice: sequential-only
            // object-store backends cannot reorder parts, while S3-like
            // backends still stream instead of requiring the whole bundle.
            writer.wait_for_capacity(1).await?;
        }
        files.push(BundleFile {
            name: source.name.clone(),
            offset,
            len,
            crc32: hasher.finalize(),
        });
    }

    let footer = BundleFooter {
        format_version: SPLIT_FORMAT_VERSION,
        num_docs,
        files,
    };
    let footer_bytes = serde_json::to_vec(&footer)?;
    writer.write(&footer_bytes);
    writer.write(&(footer_bytes.len() as u32).to_le_bytes());
    written += footer_bytes.len() as u64 + BUNDLE_FOOTER_LEN_BYTES as u64;
    Ok(written)
}

/// Bundle Tantivy files into one payload with a JSON footer.
///
/// Kept as the in-memory reference implementation for the bundle format;
/// production writes go through [`upload_bundle_streaming`].
#[cfg(test)]
fn build_bundle(files: &[(String, Vec<u8>)], num_docs: u64) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.extend_from_slice(BUNDLE_MAGIC);
    out.extend_from_slice(&SPLIT_FORMAT_VERSION.to_le_bytes());

    let mut footer_files = Vec::with_capacity(files.len());
    for (name, bytes) in files {
        let offset = out.len() as u64;
        out.extend_from_slice(bytes);
        footer_files.push(BundleFile {
            name: name.clone(),
            offset,
            len: bytes.len() as u64,
            crc32: crc32fast::hash(bytes),
        });
    }
    let footer = BundleFooter {
        format_version: SPLIT_FORMAT_VERSION,
        num_docs,
        files: footer_files,
    };
    let footer_bytes = serde_json::to_vec(&footer)?;
    out.extend_from_slice(&footer_bytes);
    out.extend_from_slice(&(footer_bytes.len() as u32).to_le_bytes());
    Ok(out)
}

/// Unpack a split bundle into `dest`, verifying magic and CRCs.
fn unpack_bundle(bytes: &[u8], dest: &Path) -> Result<BundleFooter> {
    if bytes.len() < BUNDLE_HEADER_LEN + BUNDLE_FOOTER_LEN_BYTES {
        return Err(TextError::Invalid("text index split too small".to_string()));
    }
    if &bytes[..4] != BUNDLE_MAGIC {
        return Err(TextError::Invalid(
            "not a LakeSoul text index split (bad magic)".to_string(),
        ));
    }
    let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    if version != SPLIT_FORMAT_VERSION {
        return Err(TextError::Invalid(format!(
            "unsupported text index split format version {version}"
        )));
    }

    let footer_len_offset = bytes.len() - BUNDLE_FOOTER_LEN_BYTES;
    let footer_len =
        u32::from_le_bytes(bytes[footer_len_offset..].try_into().unwrap()) as usize;
    if footer_len == 0 || footer_len > footer_len_offset {
        return Err(TextError::Invalid(
            "corrupted text index split footer".to_string(),
        ));
    }
    let footer_start = footer_len_offset - footer_len;
    let footer: BundleFooter =
        serde_json::from_slice(&bytes[footer_start..footer_len_offset])?;
    if footer.format_version != SPLIT_FORMAT_VERSION {
        return Err(TextError::Invalid(format!(
            "unsupported split footer version {}",
            footer.format_version
        )));
    }

    std::fs::create_dir_all(dest)?;
    for file in &footer.files {
        let start = file.offset as usize;
        let end = start + file.len as usize;
        if end > footer_start {
            return Err(TextError::Invalid(format!(
                "corrupted text index split entry '{}'",
                file.name
            )));
        }
        let data = &bytes[start..end];
        if crc32fast::hash(data) != file.crc32 {
            return Err(TextError::Invalid(format!(
                "text index split checksum mismatch for '{}'",
                file.name
            )));
        }
        std::fs::write(dest.join(&file.name), data)?;
    }
    Ok(footer)
}

/// Local disk cache that materializes splits and opens them read-only.
///
/// Splits are immutable, so a materialized directory is reused until the
/// process removes it; the cache root defaults to
/// `$LAKESOUL_TEXT_SPLIT_CACHE_DIR` or the system temp directory.
pub struct SplitCache {
    root: PathBuf,
}

impl SplitCache {
    /// Create a cache rooted at `root`.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// Create a cache rooted at the configured/default directory.
    pub fn from_env() -> Self {
        let root = std::env::var(ENV_SPLIT_CACHE_DIR)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join("lakesoul_text_split_cache"));
        Self::new(root)
    }

    /// The cache root.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Local directory a split materializes into.
    pub fn split_dir(&self, index_prefix: &str, entry: &TextSplitEntry) -> PathBuf {
        let mut name = String::with_capacity(index_prefix.len() + 3);
        for byte in index_prefix.bytes() {
            if byte.is_ascii_alphanumeric() {
                name.push(byte as char);
            } else {
                name.push('_');
            }
        }
        self.root.join(name).join(&entry.split_id)
    }

    /// Download (if needed) and open a split.
    ///
    /// The returned [`Index`] holds memory maps into the cache directory, so
    /// the directory must not be removed while the index is in use.
    pub async fn open(
        &self,
        store: &Arc<dyn ObjectStore>,
        index_prefix: &str,
        entry: &TextSplitEntry,
    ) -> Result<Index> {
        let dir = self.split_dir(index_prefix, entry);
        if !dir.join("meta.json").exists() {
            self.materialize(store, index_prefix, entry, &dir).await?;
        }
        let index = Index::open_in_dir(&dir)?;
        register_tokenizers(&index);
        Ok(index)
    }

    async fn materialize(
        &self,
        store: &Arc<dyn ObjectStore>,
        index_prefix: &str,
        entry: &TextSplitEntry,
        dir: &Path,
    ) -> Result<()> {
        let object_path = ObjectPath::from(format!(
            "{}/{}",
            index_prefix.trim_end_matches('/'),
            entry.filename
        ));
        let bytes = store.get(&object_path).await?.bytes().await?;
        if bytes.len() as u64 != entry.file_size {
            return Err(TextError::Invalid(format!(
                "text index split '{}' size mismatch: expected {}, got {}",
                entry.filename,
                entry.file_size,
                bytes.len()
            )));
        }

        std::fs::create_dir_all(&self.root)?;
        let staging = tempfile::Builder::new()
            .prefix("split-")
            .tempdir_in(&self.root)?;
        unpack_bundle(&bytes, staging.path())?;

        if let Some(parent) = dir.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if dir.exists() {
            std::fs::remove_dir_all(dir)?;
        }
        let staged = staging.into_path();
        if let Err(error) = std::fs::rename(&staged, dir) {
            // Cross-device fallback (cache root changed between calls).
            copy_dir_all(&staged, dir)?;
            let _ = std::fs::remove_dir_all(&staged);
            debug!(?error, "split cache rename fell back to copy");
        }
        Ok(())
    }
}

fn copy_dir_all(from: &Path, to: &Path) -> Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir_all(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files() -> Vec<(String, Vec<u8>)> {
        vec![
            ("meta.json".to_string(), b"{\"segments\":[]}".to_vec()),
            ("seg.term".to_string(), vec![1, 2, 3, 4, 5]),
        ]
    }

    #[test]
    fn bundle_roundtrips_files() {
        let bundle = build_bundle(&files(), 7).unwrap();
        let dest = tempfile::tempdir().unwrap();
        let footer = unpack_bundle(&bundle, dest.path()).unwrap();
        assert_eq!(footer.num_docs, 7);
        assert_eq!(footer.files.len(), 2);
        assert_eq!(
            std::fs::read(dest.path().join("meta.json")).unwrap(),
            files()[0].1
        );
        assert_eq!(
            std::fs::read(dest.path().join("seg.term")).unwrap(),
            files()[1].1
        );
    }

    #[tokio::test]
    async fn empty_split_bundle_opens_and_searches_empty() {
        use crate::search::PreparedTextIndex;

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let config = TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: "default".to_string(),
            with_positions: true,
            stored: false,
        };
        let writer = TextSplitWriter::new(
            &config,
            DEFAULT_WRITER_MEMORY_BUDGET,
            TextSplitMode::StrictlyIncreasing,
        )
        .unwrap();
        let entry = writer.finish(&store, "idx/body").await.unwrap();
        assert_eq!(entry.num_docs, 0);
        assert!(entry.file_size > 0, "empty split must still carry an index");

        let cache_root = tempfile::tempdir().unwrap();
        let cache = SplitCache::new(cache_root.path());
        let index = cache.open(&store, "idx/body", &entry).await.unwrap();
        let prepared = PreparedTextIndex::open(&index).unwrap();
        assert!(prepared.search("apple", 10).unwrap().is_empty());
    }

    #[test]
    fn split_coverage_requires_exact_files_and_cdc_proof() {
        let entry = TextSplitEntry {
            split_id: "abc".to_string(),
            filename: "abc.split".to_string(),
            num_docs: 1,
            file_size: 2,
            format_version: SPLIT_FORMAT_VERSION,
            data_files: vec!["a".to_string(), "b".to_string()],
            cdc_visibility_complete: false,
            cdc_delta: false,
            birth_version: 0,
            cdc_change_column: None,
            clean_chain: false,
        };
        let active = vec!["b".to_string(), "a".to_string()];
        assert!(entry.covers_exactly(&active, false));
        assert!(!entry.covers_exactly(&active, true));
        assert!(!entry.covers_exactly(&["a".to_string()], false));
        assert!(!entry.covers_exactly(&["a".to_string(), "c".to_string()], false));
        let cdc_entry = TextSplitEntry {
            cdc_visibility_complete: true,
            cdc_change_column: Some("op".to_string()),
            ..entry
        };
        assert!(cdc_entry.covers_exactly(&active, true));
    }

    #[test]
    fn exact_cover_also_requires_matching_cdc_identity() {
        let active = vec!["b".to_string(), "a".to_string()];
        let cdc_entry = TextSplitEntry {
            split_id: "abc".to_string(),
            filename: "abc.split".to_string(),
            num_docs: 1,
            file_size: 2,
            format_version: SPLIT_FORMAT_VERSION,
            data_files: active.clone(),
            cdc_visibility_complete: true,
            cdc_delta: false,
            birth_version: 0,
            cdc_change_column: Some("op".to_string()),
            clean_chain: false,
        };
        assert!(cdc_entry.covers_exactly_for(&active, Some("op")));
        assert!(!cdc_entry.covers_exactly_for(&active, Some("rowKinds")));
        assert!(!cdc_entry.covers_exactly_for(&active, None));

        // A legacy CDC split has the bool but no column identity; it must be
        // rebuilt rather than trusted by a CDC query.
        let legacy = TextSplitEntry {
            cdc_change_column: None,
            ..cdc_entry.clone()
        };
        assert!(!legacy.covers_exactly_for(&active, Some("op")));

        let non_cdc = TextSplitEntry {
            data_files: active.clone(),
            cdc_visibility_complete: false,
            cdc_change_column: None,
            ..cdc_entry
        };
        assert!(non_cdc.covers_exactly_for(&active, None));
        assert!(!non_cdc.covers_exactly_for(&active, Some("op")));
    }

    #[test]
    fn cdc_incremental_cover_requires_base_and_mutation_backed_deltas() {
        let active = vec![
            "a.parquet".to_string(),
            "b.parquet".to_string(),
            "c.parquet".to_string(),
        ];
        let base = TextSplitEntry {
            split_id: "base".to_string(),
            filename: "base.split".to_string(),
            num_docs: 2,
            file_size: 2,
            format_version: SPLIT_FORMAT_VERSION,
            data_files: vec!["a.parquet".to_string(), "b.parquet".to_string()],
            cdc_visibility_complete: true,
            cdc_delta: false,
            birth_version: 1,
            cdc_change_column: Some("op".to_string()),
            clean_chain: false,
        };
        let delta = TextSplitEntry {
            split_id: "delta".to_string(),
            filename: "delta.split".to_string(),
            num_docs: 1,
            file_size: 2,
            format_version: SPLIT_FORMAT_VERSION,
            data_files: vec!["c.parquet".to_string()],
            cdc_visibility_complete: false,
            cdc_delta: true,
            birth_version: 2,
            cdc_change_column: Some("op".to_string()),
            clean_chain: false,
        };
        let ready = |segments: &[TextSplitEntry],
                     files: &[String],
                     column: Option<&str>,
                     head: Option<&str>,
                     records: u32,
                     version: u64| {
            text_cdc_incremental_ready(segments, files, column, head, records, version)
        };
        assert!(ready(
            std::slice::from_ref(&base),
            &active[..2],
            Some("op"),
            None,
            0,
            1
        ));
        assert!(ready(
            &[base.clone(), delta.clone()],
            &active,
            Some("op"),
            Some("mutation"),
            1,
            2
        ));
        assert!(
            !ready(
                &[base.clone(), delta.clone()],
                &active,
                Some("op"),
                None,
                0,
                2
            ),
            "a delta with documents must carry the mutation mask"
        );
        assert!(
            !ready(
                &[base.clone(), delta.clone()],
                &active,
                Some("op"),
                Some("mutation"),
                0,
                2
            ),
            "a head without a record count is inconsistent"
        );
        assert!(
            !ready(
                &[base.clone(), delta.clone()],
                &active,
                Some("op2"),
                Some("mutation"),
                1,
                2
            ),
            "a changed change column invalidates the whole proof"
        );
        assert!(
            !ready(
                &[base.clone(), delta.clone()],
                &[active[0].clone(), active[1].clone()],
                Some("op"),
                Some("mutation"),
                1,
                2
            ),
            "a delta file outside the active set is not covered"
        );
        assert!(
            !ready(
                &[base.clone(), delta.clone()],
                &active,
                Some("op"),
                Some("mutation"),
                1,
                1
            ),
            "the delta birth revision cannot be in the future of the commit"
        );
        let same_birth_delta = TextSplitEntry {
            birth_version: base.birth_version,
            ..delta.clone()
        };
        assert!(
            !ready(
                &[base.clone(), same_birth_delta],
                &active,
                Some("op"),
                Some("mutation"),
                1,
                2
            ),
            "CDC mutation proofs require strictly increasing split birth versions"
        );
        assert!(
            ready(
                &[base.clone(), delta.clone()],
                &active,
                Some("op"),
                Some("mutation"),
                1,
                5
            ),
            "a delta born before a later commit version remains valid"
        );
        let future_delta = TextSplitEntry {
            birth_version: 3,
            ..delta.clone()
        };
        assert!(
            !ready(
                &[base.clone(), future_delta],
                &active,
                Some("op"),
                Some("mutation"),
                1,
                2
            ),
            "the delta birth revision cannot exceed the commit version"
        );
        let zero_birth_delta = TextSplitEntry {
            birth_version: 0,
            ..delta.clone()
        };
        assert!(
            !ready(
                &[base.clone(), zero_birth_delta],
                &active,
                Some("op"),
                Some("mutation"),
                1,
                2
            ),
            "a delta must record a positive birth revision"
        );
        let tombstone_delta = TextSplitEntry {
            num_docs: 0,
            data_files: vec!["c.parquet".to_string(), "d.parquet".to_string()],
            ..delta.clone()
        };
        let mut tombstone_active = active.clone();
        tombstone_active.push("d.parquet".to_string());
        assert!(
            !ready(
                &[base.clone(), tombstone_delta.clone()],
                &tombstone_active,
                Some("op"),
                None,
                0,
                2
            ),
            "a tombstone-only delta must publish the mutation mask even without documents"
        );
        assert!(
            ready(
                &[base.clone(), tombstone_delta],
                &tombstone_active,
                Some("op"),
                Some("mutation"),
                1,
                2
            ),
            "a mutation-backed tombstone-only delta is valid"
        );
        let overlap = TextSplitEntry {
            data_files: vec!["b.parquet".to_string(), "c.parquet".to_string()],
            ..delta.clone()
        };
        assert!(
            !ready(
                &[base.clone(), overlap],
                &active,
                Some("op"),
                Some("mutation"),
                1,
                2
            ),
            "splits must partition the active files without overlap"
        );
        let snapshot_delta = TextSplitEntry {
            cdc_visibility_complete: true,
            ..delta.clone()
        };
        assert!(
            !ready(
                &[base.clone(), snapshot_delta],
                &active,
                Some("op"),
                Some("mutation"),
                1,
                2
            ),
            "a second full snapshot is not an incremental delta"
        );
        let empty_delta = TextSplitEntry {
            num_docs: 0,
            ..delta.clone()
        };
        assert!(
            !ready(
                &[base.clone(), empty_delta],
                &active,
                Some("op"),
                None,
                0,
                2
            ),
            "an empty-text or tombstone-only delta must carry the mutation mask"
        );
        let base_not_complete = TextSplitEntry {
            cdc_visibility_complete: false,
            ..base.clone()
        };
        assert!(!ready(
            &[base_not_complete, delta.clone()],
            &active,
            Some("op"),
            Some("mutation"),
            1,
            2
        ));
        assert!(
            !ready(
                std::slice::from_ref(&delta),
                &[active[2].clone()],
                Some("op"),
                Some("mutation"),
                1,
                2
            ),
            "a delta cannot stand alone without its full-snapshot base"
        );
        assert!(!ready(&[], &active, Some("op"), None, 0, 2));
        assert!(!ready(
            &[base.clone(), delta],
            &active,
            None,
            Some("mutation"),
            1,
            2
        ));
    }

    #[test]
    fn multi_split_exact_cover_requires_disjoint_full_coverage() {
        let active = vec!["c".to_string(), "a".to_string(), "b".to_string()];
        let entry = |files: &[&str]| TextSplitEntry {
            split_id: "s".to_string(),
            filename: "s.split".to_string(),
            num_docs: 1,
            file_size: 2,
            format_version: SPLIT_FORMAT_VERSION,
            data_files: files.iter().map(|file| file.to_string()).collect(),
            cdc_visibility_complete: false,
            cdc_delta: false,
            birth_version: 0,
            cdc_change_column: None,
            clean_chain: false,
        };
        let base = entry(&["a", "b"]);
        let delta = entry(&["c"]);
        assert!(splits_cover_exactly_for(
            &[base.clone(), delta.clone()],
            &active,
            None
        ));
        // Ordering is ignored.
        assert!(splits_cover_exactly_for(
            &[delta.clone(), base.clone()],
            &active,
            None
        ));
        // A missing file, duplicate file, empty split, or partially covered
        // union is not an exact prefix proof.
        assert!(!splits_cover_exactly_for(
            std::slice::from_ref(&base),
            &active,
            None
        ));
        let duplicate = entry(&["a", "c"]);
        assert!(!splits_cover_exactly_for(
            &[entry(&["a", "b"]), duplicate],
            &active,
            None
        ));
        assert!(!splits_cover_exactly_for(
            &[base.clone(), entry(&[]), delta.clone()],
            &active,
            None
        ));
        assert!(!splits_cover_exactly_for(
            &[base.clone(), entry(&["d"])],
            &active,
            None
        ));
        assert!(!splits_cover_exactly_for(&[], &active, None));
        assert!(!splits_cover_exactly_for(
            &[base.clone(), delta.clone()],
            &[
                "a".to_string(),
                "a".to_string(),
                "b".to_string(),
                "c".to_string()
            ],
            None
        ));
        // Non-CDC splits cannot satisfy a CDC identity and legacy CDC splits
        // cannot satisfy a non-CDC identity.
        let cdc = TextSplitEntry {
            cdc_visibility_complete: true,
            cdc_change_column: Some("op".to_string()),
            ..delta.clone()
        };
        assert!(!splits_cover_exactly_for(
            &[base.clone(), cdc.clone()],
            &active,
            Some("op")
        ));
        assert!(!splits_cover_exactly_for(
            &[base.clone(), cdc.clone()],
            &active,
            None
        ));
        // The helper itself can prove a matching CDC identity; CDC query
        // paths still require a single full-cover split and never call it for
        // multi-split CDC commits.
        let cdc_base = TextSplitEntry {
            cdc_visibility_complete: true,
            cdc_change_column: Some("op".to_string()),
            ..base
        };
        assert!(splits_cover_exactly_for(
            &[cdc_base.clone(), cdc.clone()],
            &active,
            Some("op")
        ));
        assert!(!splits_cover_exactly_for(
            &[cdc_base, cdc],
            &active,
            Some("rowKinds")
        ));
    }

    #[test]
    fn corrupted_bundle_is_rejected() {
        let mut bundle = build_bundle(&files(), 1).unwrap();
        // Flip a byte inside the first file payload (after the header).
        bundle[BUNDLE_HEADER_LEN] ^= 0xff;
        let dest = tempfile::tempdir().unwrap();
        let error = unpack_bundle(&bundle, dest.path()).unwrap_err();
        assert!(error.to_string().contains("checksum"), "{error}");
    }

    #[test]
    fn bad_magic_is_rejected() {
        let mut bundle = build_bundle(&files(), 1).unwrap();
        bundle[0] = b'X';
        let dest = tempfile::tempdir().unwrap();
        let error = unpack_bundle(&bundle, dest.path()).unwrap_err();
        assert!(error.to_string().contains("magic"), "{error}");
    }

    #[test]
    fn split_entry_uses_the_bundle_name() {
        let entry = TextSplitEntry {
            data_files: Vec::new(),
            cdc_visibility_complete: false,
            cdc_delta: false,
            birth_version: 0,
            cdc_change_column: None,
            clean_chain: false,
            split_id: "abc".to_string(),
            filename: "abc.split".to_string(),
            num_docs: 1,
            file_size: 2,
            format_version: SPLIT_FORMAT_VERSION,
        };
        assert_eq!(entry.filename(), "abc.split");
        assert_eq!(entry.sort_key(), (0, 0));
    }

    #[test]
    fn clean_multi_split_cover_requires_every_split_proven() {
        let active = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let entry = |files: &[&str], clean: bool| TextSplitEntry {
            split_id: "s".to_string(),
            filename: "s.split".to_string(),
            num_docs: 1,
            file_size: 2,
            format_version: SPLIT_FORMAT_VERSION,
            data_files: files.iter().map(|file| file.to_string()).collect(),
            cdc_visibility_complete: false,
            cdc_delta: false,
            birth_version: 0,
            cdc_change_column: None,
            clean_chain: clean,
        };
        let legacy_single = entry(&["a", "b", "c"], false);
        assert!(
            text_index_only_cover(&[legacy_single], &active, None),
            "single-split legacy commits keep the existing exact-cover trust"
        );

        let base = entry(&["a", "b"], true);
        let delta = entry(&["c"], true);
        assert!(splits_form_clean_chain(&[base.clone(), delta.clone()]));
        assert!(text_index_only_cover(
            &[base.clone(), delta.clone()],
            &active,
            None
        ));

        // Any unproven split (overlapping/legacy delta) disables the
        // multi-split fast path even when file coverage is exact.
        let mut dirty_delta = delta.clone();
        dirty_delta.clean_chain = false;
        assert!(!splits_form_clean_chain(&[
            base.clone(),
            dirty_delta.clone()
        ]));
        assert!(!text_index_only_cover(
            &[base.clone(), dirty_delta],
            &active,
            None
        ));

        // CDC commits never use the multi-split clean-chain path.
        let mut cdc_base = base.clone();
        cdc_base.cdc_visibility_complete = true;
        cdc_base.cdc_change_column = Some("op".to_string());
        let mut cdc_delta = delta.clone();
        cdc_delta.cdc_visibility_complete = true;
        cdc_delta.cdc_change_column = Some("op".to_string());
        assert!(!text_index_only_cover(
            &[cdc_base, cdc_delta],
            &active,
            Some("op")
        ));

        // Exact file coverage is still required.
        assert!(!text_index_only_cover(
            &[base.clone(), entry(&["b"], true)],
            &active,
            None
        ));
        assert!(!splits_form_clean_chain(&[]));
    }

    #[test]
    fn non_cdc_mutation_cover_requires_a_trusted_base_and_a_dirty_suffix() {
        let active = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let entry = |files: &[&str], clean: bool, birth: u64| TextSplitEntry {
            split_id: "s".to_string(),
            filename: "s.split".to_string(),
            num_docs: 1,
            file_size: 2,
            format_version: SPLIT_FORMAT_VERSION,
            data_files: files.iter().map(|file| file.to_string()).collect(),
            cdc_visibility_complete: false,
            cdc_delta: false,
            birth_version: birth,
            cdc_change_column: None,
            clean_chain: clean,
        };
        let base = entry(&["a", "b"], true, 1);
        let delta = entry(&["c"], false, 2);
        let ready = |splits: &[TextSplitEntry],
                     active: &[String],
                     head: Option<&str>,
                     records: u32,
                     commit: u64| {
            text_mutation_incremental_ready(splits, active, None, head, records, commit)
        };
        assert!(
            ready(&[base.clone(), delta.clone()], &active, Some("m"), 1, 2),
            "clean base plus a mutation-backed delta is exact"
        );
        assert!(
            !ready(
                &[base.clone(), entry(&["c"], false, 1)],
                &active,
                Some("m"),
                1,
                2
            ),
            "mutation proofs require strictly increasing split birth versions"
        );
        assert!(!ready(&[base.clone(), delta.clone()], &active, None, 0, 2));
        assert!(!ready(
            &[base.clone(), delta.clone()],
            &active,
            Some("m"),
            0,
            2
        ));
        assert!(!ready(
            &[base.clone(), delta.clone()],
            &active,
            Some("m"),
            1,
            1
        ));
        // A clean append-only delta after a clean base is not a mutation
        // suffix; the clean-chain proof owns that shape instead.
        assert!(!ready(
            &[base.clone(), entry(&["c"], true, 2)],
            &active,
            Some("m"),
            1,
            2
        ));
        // A mutation delta whose birth is zero or in the future is rejected.
        assert!(!ready(
            &[base.clone(), entry(&["c"], false, 0)],
            &active,
            Some("m"),
            1,
            2
        ));
        assert!(!ready(
            &[base.clone(), entry(&["c"], false, 3)],
            &active,
            Some("m"),
            1,
            2
        ));
        // File coverage must be exact and disjoint.
        assert!(!ready(
            &[base.clone(), delta.clone()],
            &["a".to_string(), "b".to_string()],
            Some("m"),
            1,
            2
        ));
        assert!(!ready(
            &[
                base.clone(),
                entry(&["b"], false, 2),
                entry(&["c"], false, 3),
            ],
            &active,
            Some("m"),
            2,
            3
        ));
        // Multiple clean appends may precede the mutation suffix.
        let appended = entry(&["c"], true, 2);
        let mutation = entry(&["d"], false, 3);
        let active_four = vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "d".to_string(),
        ];
        assert!(ready(
            &[base.clone(), appended, mutation.clone()],
            &active_four,
            Some("m"),
            1,
            3
        ));
        // A single trusted snapshot base may be followed by mutation deltas
        // even though its `clean_chain` flag is false (unordered full rebuild).
        let dirty_base = entry(&["a", "b"], false, 1);
        assert!(ready(
            &[dirty_base.clone(), delta.clone()],
            &active,
            Some("m"),
            1,
            2
        ));
        // A lone dirty base or a mutation head with no dirty suffix is not
        // an incremental mutation proof.
        assert!(!ready(
            &[dirty_base.clone(), entry(&["c"], true, 2)],
            &active,
            Some("m"),
            1,
            2
        ));
        assert!(!ready(
            std::slice::from_ref(&base),
            &["a".to_string(), "b".to_string()],
            Some("m"),
            1,
            2
        ));
        // CDC commits delegate to the CDC proof and reject non-CDC splits.
        assert!(!text_mutation_incremental_ready(
            &[base.clone(), delta.clone()],
            &active,
            Some("op"),
            Some("m"),
            1,
            2
        ));
    }

    #[test]
    fn legacy_split_json_defaults_clean_chain_to_false() {
        let legacy: TextSplitEntry = serde_json::from_str(
            r#"{"split_id":"s","filename":"s.split","num_docs":1,"file_size":2,"format_version":1,"data_files":["a"],"cdc_visibility_complete":false}"#,
        )
        .unwrap();
        assert!(!legacy.clean_chain);
        assert!(!splits_form_clean_chain(std::slice::from_ref(&legacy)));
    }
}
