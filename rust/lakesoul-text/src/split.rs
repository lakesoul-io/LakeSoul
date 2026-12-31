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

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::ops::{Deref, Range};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

use lakesoul_common::CatalogSegment;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::WriteMultipart;
use object_store::path::Path as ObjectPath;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, DirectoryLock, FileHandle, Lock, META_LOCK, OwnedBytes, WatchCallback,
    WatchHandle,
};
use tantivy::index::SegmentId;
use tantivy::merge_policy::NoMergePolicy;
use tantivy::schema::{Schema, TantivyDocument};
use tantivy::{HasLen, Index, IndexSettings, IndexWriter, Term};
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

/// Magic of the local cache container that wraps one LSTX bundle payload.
const CACHE_FILE_MAGIC: &[u8; 4] = b"LSXC";
/// Format version of the local cache container.
const CACHE_FILE_VERSION: u32 = 1;
/// Fixed cache header: magic (4) + version (4) + key_len (4) + payload_len (8).
const CACHE_HEADER_FIXED_LEN: usize = 20;
/// Cache payloads at or below this size are read into the heap and fully
/// verified instead of being mapped.
const CACHE_HEAP_READ_MAX_BYTES: u64 = 1024 * 1024;
/// Process-wide cap on simultaneously live split-bundle mappings.
///
/// One mapping per cached L2 split can exhaust the usual Linux
/// `vm.max_map_count = 65530`; when the cap is reached (or mapping fails), a
/// large payload falls back to a heap read.
const CACHE_MAPPING_LIMIT: usize = 4096;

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
    /// Identifier of the build that produced this split.
    ///
    /// Every part of one ordered multi-split build shares a build id and
    /// differs only in [`Self::part_index`].  Legacy splits, and splits built
    /// before multi-split builds, carry an empty build id and form a singleton
    /// group.  Coverage proofs validate every build group before trusting it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub build_id: String,
    /// Zero-based position of this split inside its build group.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub part_index: u32,
    /// Number of splits in the build group.
    ///
    /// Legacy catalog entries do not carry this field; deserializing them
    /// defaults to one part.  An empty build publishes one part.
    #[serde(default = "default_part_count", skip_serializing_if = "is_one_u32")]
    pub part_count: u32,
    /// Smallest primary key of an indexed document in this split.
    ///
    /// Only strictly ordered builds record key bounds.  Unordered fallback
    /// builds and single-split CDC deltas may leave both bounds `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_min: Option<u64>,
    /// Largest primary key of an indexed document in this split.
    ///
    /// Multi-part builds require both bounds and strictly increasing,
    /// non-overlapping ranges in `part_index` order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_max: Option<u64>,
}

/// Default part count for legacy entries and [`TextSplitEntry::default`].
fn default_part_count() -> u32 {
    1
}

fn is_zero_u32(value: &u32) -> bool {
    *value == 0
}

fn is_one_u32(value: &u32) -> bool {
    *value == 1
}

impl Default for TextSplitEntry {
    fn default() -> Self {
        Self {
            split_id: String::new(),
            filename: String::new(),
            num_docs: 0,
            file_size: 0,
            format_version: SPLIT_FORMAT_VERSION,
            data_files: Vec::new(),
            cdc_visibility_complete: false,
            cdc_delta: false,
            birth_version: 0,
            cdc_change_column: None,
            clean_chain: false,
            build_id: String::new(),
            part_index: 0,
            part_count: default_part_count(),
            key_min: None,
            key_max: None,
        }
    }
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

/// One complete build group extracted from a commit's split list.
///
/// A build group is either one legacy split (`build_id` empty) or the
/// contiguous parts of one multi-split build.  Every part of a group shares
/// the same data files, birth revision, clean-chain flag and CDC identity, so
/// proofs can treat the group as one coverage unit while still verifying that
/// its parts partition the primary-key space in order.
struct BuildGroup<'a> {
    /// `part_index == 0` part, used for group-level metadata.
    split: &'a TextSplitEntry,
    /// All parts of the group, ordered by `part_index`.
    parts: Vec<&'a TextSplitEntry>,
    /// Data files covered by the build (identical on every part).
    data_files: BTreeSet<&'a str>,
    /// Commit revision shared by every part.
    birth_version: u64,
    /// Append-only clean-chain flag shared by every part.
    clean: bool,
    /// Whether the group is a complete CDC snapshot.
    cdc_snapshot: bool,
    /// Whether the group is a mutation-backed CDC delta.
    cdc_delta: bool,
}

/// Partition `splits` (in commit order) into validated build groups.
///
/// A legacy split (`build_id` empty) is its own singleton group and must carry
/// `part_index = 0` and `part_count = 1`.  Parts of a non-legacy build must be
/// contiguous in the commit list, must not repeat a `build_id`, and must cover
/// `part_index = 0..part_count` exactly.  All parts of a group must agree on
/// `data_files` (a set without duplicate entries), `birth_version`,
/// `clean_chain`, and the CDC identity fields (`cdc_visibility_complete`,
/// `cdc_delta`, `cdc_change_column`).
///
/// A multi-part group must not contain an empty part and must record
/// `key_min`/`key_max` on every part with `prev.key_max < next.key_min` in
/// `part_index` order.  A single-part group may omit both bounds (unordered
/// fallback, empty build, or single-split CDC delta), but a half-present or
/// inverted range is rejected.
///
/// Groups are returned in commit order.  `None` means the split list is not a
/// valid group sequence; every coverage proof must then fail closed.
fn build_groups<'a>(splits: &'a [TextSplitEntry]) -> Option<Vec<BuildGroup<'a>>> {
    let mut groups = Vec::new();
    let mut seen_build_ids: HashSet<&str> = HashSet::new();
    let mut index = 0;
    while index < splits.len() {
        let split = &splits[index];
        if split.build_id.is_empty() {
            // Legacy splits carry no build identity; adjacent legacy splits
            // are separate singleton groups, not parts of one build.
            groups.push(build_group(std::slice::from_ref(split))?);
            index += 1;
            continue;
        }
        let build_id = split.build_id.as_str();
        if !seen_build_ids.insert(build_id) {
            return None;
        }
        let start = index;
        while index < splits.len() && splits[index].build_id == build_id {
            index += 1;
        }
        groups.push(build_group(&splits[start..index])?);
    }
    Some(groups)
}

/// Validate one contiguous run of parts sharing a build id (or one legacy
/// split) and build its group descriptor.
fn build_group<'a>(parts: &'a [TextSplitEntry]) -> Option<BuildGroup<'a>> {
    let first = parts.first()?;
    let part_count = usize::try_from(first.part_count).ok()?;
    if part_count == 0 || parts.len() != part_count {
        return None;
    }
    let mut ordered = Vec::with_capacity(parts.len());
    let mut seen_indices = vec![false; parts.len()];
    for part in parts {
        if part.part_count != first.part_count {
            return None;
        }
        let part_index = usize::try_from(part.part_index).ok()?;
        if part_index >= part_count || seen_indices[part_index] {
            return None;
        }
        seen_indices[part_index] = true;
        ordered.push(part);
    }
    // Every part has a unique index in `0..part_count` and
    // `parts.len() == part_count`, so the parts cover the full range.
    ordered.sort_by_key(|part| part.part_index);
    let representative = ordered[0];

    // All parts record the same data-file set.  Duplicate names inside a part
    // would let a malformed entry hide an overlap from the coverage proofs.
    let mut data_files: Option<BTreeSet<&str>> = None;
    for part in &ordered {
        let unique: HashSet<&str> = part.data_files.iter().map(String::as_str).collect();
        if unique.len() != part.data_files.len() {
            return None;
        }
        let files: BTreeSet<&str> = part.data_files.iter().map(String::as_str).collect();
        match &data_files {
            Some(expected) if *expected != files => return None,
            None => data_files = Some(files),
            _ => {}
        }
    }
    let data_files = data_files?;

    // Group-wide attributes must be identical on every part; otherwise a
    // proof could combine a clean part with a dirty one, misread a snapshot as
    // a delta, or mix birth revisions within one primary-key range.
    for part in &ordered[1..] {
        if part.birth_version != representative.birth_version
            || part.clean_chain != representative.clean_chain
            || part.cdc_visibility_complete != representative.cdc_visibility_complete
            || part.cdc_delta != representative.cdc_delta
            || part.cdc_change_column != representative.cdc_change_column
        {
            return None;
        }
    }

    // An empty build publishes exactly one part.  A multi-part build indexed
    // documents in every part and recorded strictly increasing, non-overlapping
    // primary-key bounds in `part_index` order.
    if ordered.len() > 1 {
        let mut previous_max: Option<u64> = None;
        for part in &ordered {
            if part.num_docs == 0 {
                return None;
            }
            let (Some(key_min), Some(key_max)) = (part.key_min, part.key_max) else {
                return None;
            };
            if key_min > key_max {
                return None;
            }
            if previous_max.is_some_and(|previous| previous >= key_min) {
                return None;
            }
            previous_max = Some(key_max);
        }
    } else {
        match (representative.key_min, representative.key_max) {
            (Some(min), Some(max)) if min <= max => {}
            (None, None) => {}
            _ => return None,
        }
    }

    Some(BuildGroup {
        split: representative,
        parts: ordered,
        data_files,
        birth_version: representative.birth_version,
        clean: representative.clean_chain,
        cdc_snapshot: representative.cdc_visibility_complete,
        cdc_delta: representative.cdc_delta,
    })
}

/// Build the active-file set, rejecting duplicate entries.
fn active_file_set(active_files: &[String]) -> Option<HashSet<&str>> {
    let mut active = HashSet::with_capacity(active_files.len());
    if !active_files.iter().all(|file| active.insert(file.as_str())) {
        return None;
    }
    Some(active)
}

/// Whether the groups' data-file sets partition `active_files` exactly and
/// every group matches the expected CDC identity.
fn groups_cover_exactly_for(
    groups: &[BuildGroup<'_>],
    active_files: &[String],
    cdc_column: Option<&str>,
) -> bool {
    if groups.is_empty() || active_files.is_empty() {
        return false;
    }
    let Some(active) = active_file_set(active_files) else {
        return false;
    };
    let mut covered = HashSet::with_capacity(active.len());
    for group in groups {
        if group.data_files.is_empty() || !group.split.matches_cdc_column(cdc_column) {
            return false;
        }
        for file in &group.data_files {
            if !active.contains(*file) || !covered.insert(*file) {
                return false;
            }
        }
    }
    covered == active
}

/// Whether `splits` form a sequence of complete, well-formed build groups.
///
/// This checks the structural invariants shared by the coverage proofs without
/// checking a particular active-file set: multi-part groups must cover
/// `part_index = 0..part_count` contiguously, agree on data files, birth/clean
/// and CDC identity, record strictly ordered primary-key bounds, and (for
/// multi-part groups) record non-empty data-file coverage.  A legacy singleton
/// split (`build_id` empty, written before coverage tracking) keeps its
/// unknown-coverage semantics; every current build records the files it
/// indexed, even when it publishes an empty split, so a non-legacy part with
/// empty coverage is rejected.  An empty slice is not a valid shard layout.
///
/// Readiness/tail detection uses this to reject a truncated or inconsistent
/// multi-part group before trusting the union of its parts' `data_files`.
pub fn text_split_groups_valid(splits: &[TextSplitEntry]) -> bool {
    if splits.is_empty() {
        return false;
    }
    let Some(groups) = build_groups(splits) else {
        return false;
    };
    groups.iter().all(|group| {
        !group.data_files.is_empty()
            || (group.parts.len() == 1 && group.split.build_id.is_empty())
    })
}

/// Whether a shard's build groups exactly partition `active_files`, with every
/// group matching the expected CDC identity.
///
/// Unlike [`TextSplitEntry::covers_exactly_for`], which proves one split over
/// the whole file set, this accepts a sequence of non-empty, disjoint build
/// groups whose union is exactly `active_files`.  Parts of one multi-split
/// build share the same `data_files` set and are validated as one group (see
/// [`TextSplitEntry::build_id`]); legacy splits are singleton
/// groups, so legacy multi-split inputs keep their per-split partition rules.
/// Prefix+tail hybrid uses it to prove that multiple incremental prefix groups
/// cover every covered prefix file; stale rows inside those prefix groups are
/// handled by exact rescoring, while CDC tables may pass their change column
/// to require the CDC identity; a mutation-backed CDC commit is admitted only
/// through [`text_cdc_incremental_ready`], never through this predicate alone.
///
/// Group ordering is ignored; incomplete groups, duplicate files or build ids,
/// empty groups, partial coverage, and CDC identity mismatches are rejected.
pub fn splits_cover_exactly_for(
    splits: &[TextSplitEntry],
    active_files: &[String],
    cdc_column: Option<&str>,
) -> bool {
    if splits.is_empty() || active_files.is_empty() {
        return false;
    }
    let Some(groups) = build_groups(splits) else {
        return false;
    };
    !groups.is_empty() && groups_cover_exactly_for(&groups, active_files, cdc_column)
}

/// Whether `splits` prove that a CDC commit covers `active_files` exactly,
/// either as one full snapshot build group or as a base snapshot group plus
/// mutation-backed delta groups.
///
/// A full rebuild publishes a complete `cdc_visibility_complete` build group
/// with no mutation chain; a multi-part rebuild is one group whose parts share
/// the full active-file set.  An incremental commit appends complete
/// `cdc_delta` build groups whose documents are visible as of their group's
/// birth revision; stale copies in earlier groups are hidden by the commit's
/// mutation chain, which must be present whenever any delta group was
/// appended.  The base group is always the first one in commit order, every
/// group records the query's change column, group birth revisions are strictly
/// increasing across groups, and the groups' shared data-file sets must
/// partition `active_files` without overlap.
///
/// All parts of a group share the group's CDC flags, change column, birth
/// revision and data files; a malformed or incomplete group fails the proof
/// closed.  A single base group with no delta keeps the exact-cover semantics
/// of [`TextSplitEntry::covers_exactly_for`]: it must cover all active files
/// and carry no mutation chain.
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
    let Some(groups) = build_groups(splits) else {
        return false;
    };
    if groups.is_empty()
        || groups
            .iter()
            .flat_map(|group| group.parts.iter())
            .any(|split| !split.matches_cdc_column(Some(column)))
    {
        return false;
    }
    let base = &groups[0];
    if !base.cdc_snapshot
        || base.cdc_delta
        || base.split.cdc_change_column.as_deref() != Some(column)
        || base.birth_version > commit_version
    {
        return false;
    }
    let Some(active) = active_file_set(active_files) else {
        return false;
    };
    let mut covered = HashSet::with_capacity(active.len());
    for group in &groups {
        if group.data_files.is_empty() {
            return false;
        }
        for file in &group.data_files {
            if !active.contains(*file) || !covered.insert(*file) {
                return false;
            }
        }
    }
    if covered != active {
        return false;
    }
    if groups.len() == 1 {
        // A single complete base group is a full snapshot: it must cover the
        // active files exactly and must not carry a mutation chain, matching
        // the legacy single-split exact-cover trust.
        return mutation_head.is_none() && mutation_records == 0;
    }
    // Mutation visibility compares each group's birth revision with the key's
    // latest mutation revision.  Group order must therefore be a strictly
    // increasing revision order; equal or decreasing revisions could make an
    // older physical document look live.  Parts of one group share the same
    // birth revision, so the comparison is between groups.
    let mut previous_birth = base.birth_version;
    for group in &groups[1..] {
        // A delta group's documents are visible from its commit revision
        // onward, so its birth revision must be known, after the previous
        // group's, and not in the future of the resolved commit.
        if !group.cdc_delta
            || group.cdc_snapshot
            || group.birth_version == 0
            || group.birth_version > commit_version
            || group.birth_version <= previous_birth
        {
            return false;
        }
        previous_birth = group.birth_version;
    }
    // Every delta group covers data files whose upserts, deletes, or empty
    // text rows can supersede base documents.  Even when a delta indexed no
    // documents (tombstone-only or empty-text rows), its mutation keys are
    // what hide the corresponding base copies; a multi-group commit without a
    // mutation chain cannot prove that visibility, so it must be rebuilt.
    if mutation_head.is_none() {
        return false;
    }
    true
}

/// Whether `splits` prove that an incremental commit covers `active_files`
/// exactly, either as a clean/trusted base group chain or as mutation-backed
/// delta groups appended to one.
///
/// CDC commits are delegated to [`text_cdc_incremental_ready`] unchanged.
/// A non-CDC commit has no change column, so an overlapping plain upsert can
/// only be trusted when the commit carries a mutation chain: the chain hides
/// every stale copy of a rewritten key before top-k, exactly like the CDC
/// path.  The chain's groups are the contiguous non-clean suffix; a single
/// leading non-clean group may serve as a trusted exact-cover base snapshot
/// only when that group is one split, matching the legacy single leading dirty
/// split rule.  The prefix before that suffix must be dead-document-free by
/// the existing append-only rules: every group carries
/// [`TextSplitEntry::clean_chain`], or the prefix is a single exact-cover group
/// (the legacy trust already used by [`text_index_only_cover`]).  Every
/// mutation-backed delta group must be non-clean, have a birth revision
/// between one and the resolved commit, and the groups' shared data-file sets
/// must partition `active_files` without overlap.  Birth revisions are strictly
/// increasing across groups; parts of one multi-part group share their base or
/// delta birth revision, and visibility is decided per group.  The builder only
/// starts a mutation chain on top of a clean/trusted base or an already-proven
/// mutation chain, so a legacy overlapping chain without a sidecar cannot be
/// misclassified as mutation-backed.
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
    let Some(groups) = build_groups(splits) else {
        return false;
    };
    if groups.is_empty()
        || groups
            .iter()
            .flat_map(|group| group.parts.iter())
            .any(|split| !split.matches_cdc_column(None))
    {
        return false;
    }
    let Some(first_dirty) = groups.iter().position(|group| !group.clean) else {
        return false;
    };
    // The base prefix is every group before the first mutation-backed delta.
    // A single leading dirty group is also accepted as a trusted snapshot: a
    // full non-CDC rebuild with unordered input does not set `clean_chain`, yet
    // `text_index_only_cover` already trusts it as an exact-cover snapshot.
    // That trusted snapshot must be one split; a multi-part group can only be
    // a strictly increasing build, which must prove the clean chain instead.
    // The builder only starts a mutation chain on top of a clean/trusted base
    // or an already-proven mutation chain, so an old overlapping chain without
    // a sidecar is never admitted here.
    let mutation_start = first_dirty.max(1);
    if mutation_start >= groups.len() {
        return false;
    }
    let base = &groups[..mutation_start];
    if base.len() == 1 && !base[0].clean && base[0].parts.len() != 1 {
        return false;
    }
    if base.len() > 1 && !base.iter().all(|group| group.clean) {
        return false;
    }
    if base
        .iter()
        .any(|group| group.data_files.is_empty() || group.birth_version > commit_version)
    {
        return false;
    }
    if groups[mutation_start..].iter().any(|group| {
        group.clean
            || group.data_files.is_empty()
            || group.birth_version == 0
            || group.birth_version > commit_version
    }) {
        return false;
    }
    let Some(active) = active_file_set(active_files) else {
        return false;
    };
    let mut covered = HashSet::with_capacity(active.len());
    let mut previous_birth = None;
    for group in &groups {
        // Mutation visibility compares each group's birth revision with the
        // key's latest mutation revision, so groups must be strictly ordered
        // by birth revision.  Parts of one group share a birth revision.
        if previous_birth.is_some_and(|previous| group.birth_version <= previous) {
            return false;
        }
        previous_birth = Some(group.birth_version);
        for file in &group.data_files {
            if !active.contains(*file) || !covered.insert(*file) {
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
/// A commit containing one split (meaning one complete single-part build
/// group) keeps the existing exact-cover trust, including legacy splits
/// without [`TextSplitEntry::clean_chain`].  Multi-split commits need every
/// build group to be complete and clean, in addition to exact file coverage:
/// parts of one group are proved non-overlapping by their primary-key bounds,
/// and groups partition the active files without overlap.  CDC commits are not
/// admitted through the multi-split clean-chain path; their mutation-backed
/// deltas are proved by [`text_cdc_incremental_ready`] instead (their stale
/// documents are filtered through the mutation chain before top-k, not ruled
/// out by the clean-chain guarantee).
pub fn text_index_only_cover(
    splits: &[TextSplitEntry],
    active_files: &[String],
    cdc_column: Option<&str>,
) -> bool {
    let Some(groups) = build_groups(splits) else {
        return false;
    };
    match groups.as_slice() {
        [] => false,
        [group] if group.parts.len() == 1 => {
            group.split.covers_exactly_for(active_files, cdc_column)
        }
        _ => {
            cdc_column.is_none()
                && groups.iter().all(|group| group.clean)
                && groups_cover_exactly_for(&groups, active_files, None)
        }
    }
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
/// A rebuild publishes the generation's base build group (one split for legacy
/// entries, one multi-part group after multi-split builds); every delta build
/// appends another group.  Superseded and deleted rows stay in the base and
/// earlier delta groups until the next rebuild, so the accumulated delta
/// documents are the (upper-bounded) stale part.  Comparing them to the base
/// amortises the rebuild cost: writing about as many documents as the base
/// holds triggers the next compaction.
///
/// `splits` must be in commit order (as stored by the catalog), so the first
/// build group is the base of the current generation.  The base document count
/// is the sum over all parts of that group; malformed groups fail closed
/// (`false`).
pub fn drift_exceeds_threshold(splits: &[TextSplitEntry], max_delta_ratio: f32) -> bool {
    let Some(groups) = build_groups(splits) else {
        return false;
    };
    let Some(base_group) = groups.first() else {
        return false;
    };
    let base: u64 = base_group.parts.iter().map(|split| split.num_docs).sum();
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
            // Multi-split build metadata is stamped by the builder; a bare
            // writer call produces one legacy-style part.
            build_id: String::new(),
            part_index: 0,
            part_count: 1,
            key_min: None,
            key_max: None,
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
#[cfg(test)]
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

#[derive(Debug)]
struct BundleRegion {
    start: usize,
    end: usize,
    crc32: u32,
    /// Whether this file's CRC has been verified since the bundle was opened.
    ///
    /// Heap-backed bundles are verified eagerly by their loaders, while a
    /// large mmap-backed L2 hit verifies each file lazily on first access so a
    /// corrupted payload is rejected instead of being served silently.
    verified: AtomicBool,
}

/// A parsed `.split` bundle opened as a read-only Tantivy directory.
///
/// The bundle stays in its original byte representation (heap or mmap); the
/// directory exposes zero-copy slices for each bundled file.  Opening an index
/// therefore never extracts the bundle to a directory.
#[derive(Clone)]
pub struct SplitBundle {
    inner: Arc<BundleInner>,
}

struct BundleInner {
    bytes: OwnedBytes,
    files: HashMap<String, BundleRegion>,
    num_docs: u64,
    /// Payload bytes that currently live in process heap memory (rather than
    /// in an OS-managed mapping).  L1 accounting charges these bytes because
    /// Tantivy keeps the bundle alive through the opened index/readers.
    heap_payload_bytes: u64,
}

impl fmt::Debug for SplitBundle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SplitBundle")
            .field("num_docs", &self.inner.num_docs)
            .field("files", &self.inner.files.len())
            .finish()
    }
}

struct MmapBytes {
    map: memmap2::Mmap,
    /// Holds one slot of the process-wide mapping budget while the mapping is
    /// alive.
    _permit: MappingPermit,
}

impl Deref for MmapBytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.map
    }
}

// The mapping owns its memory and is not moved while the mapping is alive.
unsafe impl stable_deref_trait::StableDeref for MmapBytes {}

/// Number of currently live split-cache mappings in this process.
static LIVE_CACHE_MAPPINGS: AtomicUsize = AtomicUsize::new(0);

/// Number of split-bundle file mappings currently held by this process.
///
/// Exposed so cache accounting and observability can see when old commits or
/// retained views are pinning L2 files through their mappings.
pub fn live_cache_mappings() -> usize {
    LIVE_CACHE_MAPPINGS.load(Ordering::Acquire)
}

/// Process-wide cap on live split-bundle mappings.
pub fn cache_mapping_limit() -> usize {
    CACHE_MAPPING_LIMIT
}

/// One live mapping slot.  Dropping it releases the slot for a future mapping.
struct MappingPermit;

impl Drop for MappingPermit {
    fn drop(&mut self) {
        LIVE_CACHE_MAPPINGS.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Reserve a mapping slot when the process-wide limit has room.
fn try_acquire_mapping_permit() -> Option<MappingPermit> {
    LIVE_CACHE_MAPPINGS
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |live| {
            (live < CACHE_MAPPING_LIMIT).then_some(live + 1)
        })
        .ok()
        .map(|_| MappingPermit)
}

impl SplitBundle {
    /// Parse a bundle from bytes already in memory.
    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self> {
        Self::from_owned_bytes(OwnedBytes::new(bytes), true)
    }

    /// Memory-map a bundle file and parse it without copying its contents.
    ///
    /// When the process-wide mapping limit is exhausted (or `mmap` fails), the
    /// file is read into the heap instead so a single split cannot fail because
    /// of unrelated cached mappings.  This preserves the previous behavior of
    /// [`SplitBundle::from_file`] for the common case.
    pub fn from_file(path: &Path) -> Result<Self> {
        let mut file = File::open(path)?;
        if let Some(permit) = try_acquire_mapping_permit()
            && let Ok(map) = unsafe { memmap2::Mmap::map(&file) }
        {
            // SAFETY: the cache file is immutable and not modified while mapped.
            return Self::from_owned_bytes(
                OwnedBytes::new(MmapBytes {
                    map,
                    _permit: permit,
                }),
                false,
            );
        }
        file.seek(SeekFrom::Start(0))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        Self::from_owned_bytes(OwnedBytes::new(bytes), true)
    }

    fn from_owned_bytes(bytes: OwnedBytes, heap_backed: bool) -> Result<Self> {
        let payload_bytes = bytes.len() as u64;
        let slice = bytes.as_slice();
        if slice.len() < BUNDLE_HEADER_LEN + BUNDLE_FOOTER_LEN_BYTES {
            return Err(TextError::Invalid("text index split too small".to_string()));
        }
        if &slice[..4] != BUNDLE_MAGIC {
            return Err(TextError::Invalid(
                "not a LakeSoul text index split (bad magic)".to_string(),
            ));
        }
        let version = u32::from_le_bytes(slice[4..8].try_into().unwrap());
        if version != SPLIT_FORMAT_VERSION {
            return Err(TextError::Invalid(format!(
                "unsupported text index split format version {version}"
            )));
        }
        let footer_len_offset = slice.len() - BUNDLE_FOOTER_LEN_BYTES;
        let footer_len =
            u32::from_le_bytes(slice[footer_len_offset..].try_into().unwrap()) as usize;
        if footer_len == 0 || footer_len > footer_len_offset {
            return Err(TextError::Invalid(
                "corrupted text index split footer".to_string(),
            ));
        }
        let footer_start = footer_len_offset - footer_len;
        if footer_start < BUNDLE_HEADER_LEN {
            return Err(TextError::Invalid(
                "corrupted text index split footer".to_string(),
            ));
        }
        let footer: BundleFooter =
            serde_json::from_slice(&slice[footer_start..footer_len_offset])?;
        if footer.format_version != SPLIT_FORMAT_VERSION {
            return Err(TextError::Invalid(format!(
                "unsupported split footer version {}",
                footer.format_version
            )));
        }
        let mut files = HashMap::with_capacity(footer.files.len());
        // File regions must be ordered and non-overlapping.  The writer emits
        // files sequentially in name order, so any overlap or backwards offset
        // indicates a corrupted or hand-crafted footer.
        let mut next_offset = BUNDLE_HEADER_LEN;
        for file in &footer.files {
            validate_bundle_file_name(&file.name)?;
            let start = file.offset as usize;
            let end = start.checked_add(file.len as usize).ok_or_else(|| {
                TextError::Invalid("split file range overflow".to_string())
            })?;
            if start < next_offset || end > footer_start || start > end {
                return Err(TextError::Invalid(format!(
                    "corrupted text index split entry '{}'",
                    file.name
                )));
            }
            next_offset = end;
            if files
                .insert(
                    file.name.clone(),
                    BundleRegion {
                        start,
                        end,
                        crc32: file.crc32,
                        verified: AtomicBool::new(false),
                    },
                )
                .is_some()
            {
                return Err(TextError::Invalid(format!(
                    "duplicate text index split entry '{}'",
                    file.name
                )));
            }
        }
        if !files.contains_key("meta.json") {
            return Err(TextError::Invalid(
                "text index split bundle is missing meta.json".to_string(),
            ));
        }
        Ok(Self {
            inner: Arc::new(BundleInner {
                bytes,
                files,
                num_docs: footer.num_docs,
                heap_payload_bytes: if heap_backed { payload_bytes } else { 0 },
            }),
        })
    }

    /// Number of live documents recorded in the bundle footer.
    pub fn num_docs(&self) -> u64 {
        self.inner.num_docs
    }

    /// Payload bytes kept in process heap memory by this bundle.
    ///
    /// This is the raw `.split` payload length for heap-backed bundles
    /// (`from_bytes`, small cache payloads, or mapping-limit/`mmap` fallbacks)
    /// and `0` when the payload is served from an OS mapping (`from_file`, or
    /// a large cache file that was mapped successfully).
    pub fn heap_payload_bytes(&self) -> u64 {
        self.inner.heap_payload_bytes
    }

    /// Raw LSTX bundle payload (without any local cache container header).
    pub fn as_bytes(&self) -> &[u8] {
        self.inner.bytes.as_slice()
    }

    /// Copy the raw bundle bytes (used to asynchronously fill the local cache).
    pub fn to_vec(&self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }

    /// Exact total size of a cache file that stores `payload_len` payload bytes
    /// under `key` (the fixed header, the key and the payload).
    pub fn cache_file_len(key: &str, payload_len: u64) -> u64 {
        cache_file_len(key, payload_len)
    }

    /// Write one local cache file: `LSXC` header + LSTX payload.
    ///
    /// The caller passes a temporary path and is responsible for renaming it
    /// into place atomically after this returns; this method only creates,
    /// writes and `sync_all`s the file.  The payload is written directly from
    /// the bundle bytes (no whole-bundle copy is made).  Returns the total
    /// number of bytes written, i.e. header + payload.
    pub fn write_cache_file(&self, path: &Path, key: &str) -> Result<u64> {
        let key_len = u32::try_from(key.len()).map_err(|_| {
            TextError::Invalid("text split cache key is too long".to_string())
        })?;
        let payload = self.as_bytes();
        let payload_len = u64::try_from(payload.len()).map_err(|_| {
            TextError::Invalid("text split payload is too large".to_string())
        })?;
        let header_len =
            CACHE_HEADER_FIXED_LEN
                .checked_add(key.len())
                .ok_or_else(|| {
                    TextError::Invalid("text split cache header is too long".to_string())
                })?;
        let total_len = u64::try_from(header_len)
            .ok()
            .and_then(|len| len.checked_add(payload_len))
            .ok_or_else(|| {
                TextError::Invalid("text split cache file is too large".to_string())
            })?;
        let mut header = Vec::with_capacity(header_len);
        header.extend_from_slice(CACHE_FILE_MAGIC);
        header.extend_from_slice(&CACHE_FILE_VERSION.to_le_bytes());
        header.extend_from_slice(&key_len.to_le_bytes());
        header.extend_from_slice(&payload_len.to_le_bytes());
        header.extend_from_slice(key.as_bytes());

        let mut file = File::create(path)?;
        file.write_all(&header)?;
        file.write_all(payload)?;
        file.sync_all()?;
        Ok(total_len)
    }

    /// Open and validate one local cache file.
    ///
    /// The header binds the cached payload to `expected_key` and
    /// `expected_payload_len` so a stale, colliding or foreign cache file can
    /// never be opened as this split.  A key mismatch is reported as
    /// [`TextError::CacheKeyMismatch`] and must not be treated as corruption
    /// of this entry.  Truncated/corrupted headers and length mismatches are
    /// [`TextError::Invalid`]; file-open and I/O failures are [`TextError::Io`].
    ///
    /// Small payloads (at most `CACHE_HEAP_READ_MAX_BYTES`) are read into the
    /// heap and their per-file CRC32 checksums are verified.  Larger payloads
    /// are memory-mapped, subject to the process-wide mapping budget; when the
    /// budget is exhausted or `mmap` fails, they too fall back to a verified
    /// heap read.  A mapped payload is not scanned at open time: the read-only
    /// directory verifies each file's CRC lazily on its first access, so a
    /// corrupted file is rejected before Tantivy consumes it without rescanning
    /// the whole bundle on every cache hit.
    pub fn from_cache_file(
        path: &Path,
        expected_key: &str,
        expected_payload_len: u64,
    ) -> Result<Self> {
        let mut file = File::open(path)?;
        let file_len = file.metadata()?.len();
        if file_len < CACHE_HEADER_FIXED_LEN as u64 {
            return Err(TextError::Invalid(
                "truncated text index cache header".to_string(),
            ));
        }
        let mut fixed = [0u8; CACHE_HEADER_FIXED_LEN];
        read_exact_or_invalid(
            &mut file,
            &mut fixed,
            "truncated text index cache header",
        )?;
        if &fixed[..4] != CACHE_FILE_MAGIC {
            return Err(TextError::Invalid(
                "not a LakeSoul text index cache file (bad magic)".to_string(),
            ));
        }
        let version = u32::from_le_bytes(fixed[4..8].try_into().unwrap());
        if version != CACHE_FILE_VERSION {
            return Err(TextError::Invalid(format!(
                "unsupported text index cache format version {version}"
            )));
        }
        let key_len = u32::from_le_bytes(fixed[8..12].try_into().unwrap()) as usize;
        let payload_len = u64::from_le_bytes(fixed[12..20].try_into().unwrap());
        let header_len =
            CACHE_HEADER_FIXED_LEN.checked_add(key_len).ok_or_else(|| {
                TextError::Invalid("corrupted text index cache header".to_string())
            })?;
        let header_len_u64 = u64::try_from(header_len).map_err(|_| {
            TextError::Invalid("corrupted text index cache header".to_string())
        })?;
        let total_len = header_len_u64.checked_add(payload_len).ok_or_else(|| {
            TextError::Invalid("corrupted text index cache header".to_string())
        })?;
        if header_len_u64 > file_len || total_len != file_len {
            return Err(TextError::Invalid(format!(
                "text index cache file length {} does not match header (header {header_len_u64} + payload {payload_len})",
                file_len
            )));
        }
        // A structurally valid file that was written for another key is not
        // corruption of this entry: report it separately so callers do not
        // unlink a possibly live file of a colliding key, even when its
        // payload length also differs from this split's expected size.
        if key_len != expected_key.len() {
            return Err(TextError::CacheKeyMismatch);
        }
        let mut key = vec![0u8; key_len];
        read_exact_or_invalid(
            &mut file,
            &mut key,
            "truncated text index cache header key",
        )?;
        if key != expected_key.as_bytes() {
            return Err(TextError::CacheKeyMismatch);
        }
        if payload_len != expected_payload_len {
            return Err(TextError::Invalid(format!(
                "text index cache payload length mismatch: expected {expected_payload_len}, found {payload_len}"
            )));
        }

        let payload_start = header_len;
        let payload_len_usize = usize::try_from(payload_len).map_err(|_| {
            TextError::Invalid("text index cache payload is too large".to_string())
        })?;
        let payload_end =
            payload_start
                .checked_add(payload_len_usize)
                .ok_or_else(|| {
                    TextError::Invalid(
                        "text index cache payload is too large".to_string(),
                    )
                })?;
        if u64::try_from(payload_end).ok() != Some(file_len) {
            return Err(TextError::Invalid(
                "text index cache payload does not fit the file".to_string(),
            ));
        }

        if payload_len <= CACHE_HEAP_READ_MAX_BYTES {
            let bundle = Self::from_owned_bytes(
                read_payload_to_heap(&mut file, payload_start, payload_len_usize)?,
                true,
            )?;
            bundle.verify_checksums()?;
            return Ok(bundle);
        }

        if let Some(permit) = try_acquire_mapping_permit()
            && let Ok(map) = unsafe { memmap2::Mmap::map(&file) }
            && map.len() as u64 == file_len
        {
            let mapping = OwnedBytes::new(MmapBytes {
                map,
                _permit: permit,
            });
            return Self::from_owned_bytes(
                mapping.slice(payload_start..payload_end),
                false,
            );
        }

        // Mapping is unavailable (budget exhausted, mmap failed, or the file
        // length changed after the header check): retry through the verified
        // heap path, which re-validates the payload length.
        let bundle = Self::from_owned_bytes(
            read_payload_to_heap(&mut file, payload_start, payload_len_usize)?,
            true,
        )?;
        bundle.verify_checksums()?;
        Ok(bundle)
    }

    /// Verify every bundled file against its recorded CRC32.
    pub fn verify_checksums(&self) -> Result<()> {
        for (name, region) in &self.inner.files {
            let data = &self.inner.bytes.as_slice()[region.start..region.end];
            if crc32fast::hash(data) != region.crc32 {
                return Err(TextError::Invalid(format!(
                    "text index split checksum mismatch for '{name}'"
                )));
            }
            region.verified.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// Mark every bundled file as CRC-verified without rescanning.
    ///
    /// Only for callers that have already verified these exact file contents
    /// in this process (for example, a process-wide verified cache-file stamp);
    /// it suppresses the per-file first-access check in [`BundleDirectory`].
    pub fn mark_checksums_verified(&self) {
        for region in self.inner.files.values() {
            region.verified.store(true, Ordering::Release);
        }
    }

    /// Whether both handles reference the same immutable bundle allocation.
    ///
    /// Clones of one cached bundle share the same `Arc` and payload.  A bundle
    /// reopened after an L2 fill or L1 eviction reads the same immutable split
    /// bytes into a new allocation, so pointer identity changes even though the
    /// split content is unchanged.
    pub fn shares_payload_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// Verify one bundled file at most once per opened bundle.
    ///
    /// `from_bytes`/`from_cache_file` heap paths and the first L3 download call
    /// [`verify_checksums`](Self::verify_checksums), which marks every region
    /// verified. A large mmap-backed L2 hit skips that eager scan; the first
    /// read of each file then verifies that file's CRC before Tantivy sees it.
    fn ensure_region_verified(&self, name: &str, region: &BundleRegion) -> Result<()> {
        if region.verified.load(Ordering::Acquire) {
            return Ok(());
        }
        let data = &self.inner.bytes.as_slice()[region.start..region.end];
        if crc32fast::hash(data) != region.crc32 {
            return Err(TextError::Invalid(format!(
                "text index split checksum mismatch for '{name}'"
            )));
        }
        region.verified.store(true, Ordering::Release);
        Ok(())
    }

    /// CRC-verified raw bytes of this bundle's `meta.json`.
    ///
    /// Read-time composition parses metadata directly from the bundle bytes
    /// instead of opening a per-bundle [`Index`] only to read its metadata.
    /// The access keeps the same lazy per-file CRC verification as
    /// [`BundleDirectory`].
    fn meta_json_bytes(&self) -> Result<&[u8]> {
        let region = self.inner.files.get("meta.json").ok_or_else(|| {
            TextError::Invalid("split bundle is missing meta.json".to_string())
        })?;
        self.ensure_region_verified("meta.json", region)?;
        Ok(&self.inner.bytes.as_slice()[region.start..region.end])
    }

    /// Open the bundled Tantivy index without extracting it.
    pub fn open_index(&self) -> Result<Index> {
        let index = Index::open(BundleDirectory {
            bundle: self.clone(),
        })?;
        register_tokenizers(&index);
        Ok(index)
    }
}

/// Exact total size of a local text-split cache file.
///
/// Layout: fixed header (`CACHE_HEADER_FIXED_LEN`) + key bytes + payload.
/// This matches the byte count returned by
/// [`SplitBundle::write_cache_file`].
pub fn cache_file_len(key: &str, payload_len: u64) -> u64 {
    (CACHE_HEADER_FIXED_LEN as u64)
        .saturating_add(key.len() as u64)
        .saturating_add(payload_len)
}

/// Read exactly `buf.len()` bytes, classifying a short file as invalid cache
/// data rather than an I/O failure.
fn read_exact_or_invalid(
    reader: &mut impl Read,
    buf: &mut [u8],
    context: &str,
) -> Result<()> {
    match reader.read_exact(buf) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
            Err(TextError::Invalid(context.to_string()))
        }
        Err(error) => Err(TextError::Io(error)),
    }
}

/// Read the payload slice of a large cache file into the heap (mapping-limit
/// or `mmap`-failure fallback).
fn read_payload_to_heap(
    file: &mut File,
    payload_start: usize,
    payload_len: usize,
) -> Result<OwnedBytes> {
    file.seek(SeekFrom::Start(payload_start as u64))?;
    let mut payload = vec![0u8; payload_len];
    read_exact_or_invalid(file, &mut payload, "truncated text index cache payload")?;
    Ok(OwnedBytes::new(payload))
}

fn validate_bundle_file_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\\')
        || Path::new(name).is_absolute()
    {
        return Err(TextError::Invalid(format!(
            "invalid text index split file name '{name}'"
        )));
    }
    Ok(())
}

#[derive(Clone)]
struct BundleDirectory {
    bundle: SplitBundle,
}

impl fmt::Debug for BundleDirectory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BundleDirectory")
            .field("bundle", &self.bundle)
            .finish()
    }
}

struct BundleFileHandle {
    data: OwnedBytes,
}

impl fmt::Debug for BundleFileHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BundleFileHandle")
            .field("len", &self.data.len())
            .finish()
    }
}

impl HasLen for BundleFileHandle {
    fn len(&self) -> usize {
        self.data.len()
    }
}

impl FileHandle for BundleFileHandle {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        if range.start > range.end || range.end > self.data.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "text split bundle read is out of bounds",
            ));
        }
        Ok(self.data.slice(range))
    }
}

impl Directory for BundleDirectory {
    fn get_file_handle(
        &self,
        path: &Path,
    ) -> std::result::Result<Arc<dyn FileHandle>, OpenReadError> {
        let name = path.to_string_lossy();
        let Some(region) = self.bundle.inner.files.get(name.as_ref()) else {
            return Err(OpenReadError::FileDoesNotExist(path.to_path_buf()));
        };
        self.bundle
            .ensure_region_verified(name.as_ref(), region)
            .map_err(|error| {
                OpenReadError::wrap_io_error(
                    io::Error::new(io::ErrorKind::InvalidData, error.to_string()),
                    path.to_path_buf(),
                )
            })?;
        let data = self.bundle.inner.bytes.slice(region.start..region.end);
        Ok(Arc::new(BundleFileHandle { data }))
    }

    fn delete(&self, path: &Path) -> std::result::Result<(), DeleteError> {
        if !self
            .bundle
            .inner
            .files
            .contains_key(path.to_string_lossy().as_ref())
        {
            return Err(DeleteError::FileDoesNotExist(path.to_path_buf()));
        }
        Err(DeleteError::IoError {
            io_error: Arc::new(read_only_io_error()),
            filepath: path.to_path_buf(),
        })
    }

    fn exists(&self, path: &Path) -> std::result::Result<bool, OpenReadError> {
        Ok(self
            .bundle
            .inner
            .files
            .contains_key(path.to_string_lossy().as_ref()))
    }

    fn open_write(
        &self,
        path: &Path,
    ) -> std::result::Result<tantivy::directory::WritePtr, OpenWriteError> {
        Err(OpenWriteError::IoError {
            io_error: Arc::new(read_only_io_error()),
            filepath: path.to_path_buf(),
        })
    }

    fn atomic_read(&self, path: &Path) -> std::result::Result<Vec<u8>, OpenReadError> {
        let name = path.to_string_lossy();
        let Some(region) = self.bundle.inner.files.get(name.as_ref()) else {
            return Err(OpenReadError::FileDoesNotExist(path.to_path_buf()));
        };
        self.bundle
            .ensure_region_verified(name.as_ref(), region)
            .map_err(|error| {
                OpenReadError::wrap_io_error(
                    io::Error::new(io::ErrorKind::InvalidData, error.to_string()),
                    path.to_path_buf(),
                )
            })?;
        Ok(self.bundle.inner.bytes.as_slice()[region.start..region.end].to_vec())
    }

    fn atomic_write(&self, _path: &Path, _data: &[u8]) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "text split bundles are read-only",
        ))
    }

    fn sync_directory(&self) -> io::Result<()> {
        Ok(())
    }

    fn acquire_lock(&self, lock: &Lock) -> std::result::Result<DirectoryLock, LockError> {
        // A split bundle is immutable and has no writer or GC.  `Index::open`
        // alone takes no lock, but `IndexReader` creation (used by
        // `PreparedTextIndex::open`) acquires the blocking `META_LOCK` while it
        // opens segment readers, so that read-side lock must succeed.  Never
        // pretend to grant the writer lock (or any custom lock).
        if lock.filepath == META_LOCK.filepath {
            Ok(DirectoryLock::from(Box::new(())))
        } else {
            Err(LockError::IoError(Arc::new(read_only_io_error())))
        }
    }

    fn watch(&self, _watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        Ok(WatchHandle::empty())
    }
}

fn read_only_io_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "text split bundles are read-only",
    )
}

/// One composed read-only Tantivy index plus the segment layout that built it.
///
/// `segments_per_bundle[i]` is the number of segments contributed by
/// `bundles[i]`.  Combined segment ordinals follow the same concatenation, so
/// segment ordinal `k` belongs to the bundle whose cumulative segment range
/// contains `k`.  Mutation visibility and exclusion filters can therefore map a
/// segment ordinal back to the owning split without re-reading bundle metadata.
#[derive(Clone, Debug)]
pub struct ComposedSplitIndex {
    /// The composed read-only Tantivy index over all bundled segments.
    pub index: Index,
    /// Number of segments contributed by each input bundle, in input order.
    pub segments_per_bundle: Vec<usize>,
}

/// Compose one or more immutable split bundles into one read-only Tantivy index
/// over all their segments and report the segment layout.
///
/// The returned index is a single logical [`Index`] whose searcher spans every
/// bundled segment, so BM25 document frequencies, average field norm and top-k
/// selection are shard-wide for every query type.  This includes query types
/// whose Tantivy implementation reads statistics directly from the searcher
/// rather than from an external statistics provider (for example
/// phrase-prefix queries).
///
/// Metadata is read directly from each bundle's CRC-verified `meta.json` bytes;
/// no per-bundle [`Index`] is opened.  Segment readers are opened lazily by
/// Tantivy when the caller creates a reader.  Every bundle must be a complete
/// read-only Tantivy index and all bundles must agree on the schema and index
/// settings.  Segment ids and non-`meta.json` file names must be unique across
/// bundles; collisions are rejected with [`TextError::Invalid`].  No payload
/// bytes are copied: the returned index keeps the `Arc`-backed [`SplitBundle`]s
/// alive and serves each file as a zero-copy slice, with per-file CRC
/// verification performed lazily on first access exactly like
/// [`SplitBundle::open_index`].
///
/// Segment ordinals follow the order of `bundles`: a bundle's segments are
/// appended in `meta.json` order, so for single-segment bundles segment `i`
/// belongs to `bundles[i]`.
pub fn compose_split_index_with_layout(
    bundles: &[SplitBundle],
) -> Result<ComposedSplitIndex> {
    let directory = ComposedDirectory::new(bundles)?;
    let segments_per_bundle = directory.segments_per_bundle().to_vec();
    let index = Index::open(directory)?;
    register_tokenizers(&index);
    Ok(ComposedSplitIndex {
        index,
        segments_per_bundle,
    })
}

/// Compose one or more immutable split bundles into one read-only Tantivy index
/// over all their segments.
///
/// This is a convenience wrapper around [`compose_split_index_with_layout`]
/// for callers that only need the composed [`Index`].
pub fn compose_split_index(bundles: &[SplitBundle]) -> Result<Index> {
    Ok(compose_split_index_with_layout(bundles)?.index)
}

/// Metadata of one bundle parsed directly from its `meta.json` bytes.
struct ParsedBundleMeta {
    /// Top-level metadata fields except `segments`, cloned as the template for
    /// the combined `meta.json` of the first bundle.
    meta: Map<String, Value>,
    schema: Schema,
    index_settings: IndexSettings,
    /// Segment objects in `meta.json` order.
    segments: Vec<Value>,
    opstamp: u64,
}

/// Parse one bundle's `meta.json` without opening an [`Index`] for the bundle.
fn parse_bundle_meta(
    bundle: &SplitBundle,
    bundle_index: usize,
) -> Result<ParsedBundleMeta> {
    let bytes = bundle.meta_json_bytes().map_err(|error| {
        TextError::Invalid(format!(
            "split bundle {bundle_index} meta.json cannot be read: {error}"
        ))
    })?;
    let mut meta = match serde_json::from_slice::<Value>(bytes).map_err(|error| {
        TextError::Invalid(format!(
            "split bundle {bundle_index} has malformed meta.json: {error}"
        ))
    })? {
        Value::Object(meta) => meta,
        _ => {
            return Err(TextError::Invalid(format!(
                "split bundle {bundle_index} meta.json must be a JSON object"
            )));
        }
    };
    let schema = meta
        .get("schema")
        .ok_or_else(|| {
            TextError::Invalid(format!(
                "split bundle {bundle_index} meta.json is missing schema"
            ))
        })
        .and_then(|schema| {
            serde_json::from_value::<Schema>(schema.clone()).map_err(|error| {
                TextError::Invalid(format!(
                    "split bundle {bundle_index} meta.json has an invalid schema: {error}"
                ))
            })
        })?;
    let index_settings = match meta.get("index_settings") {
        Some(settings) => serde_json::from_value::<IndexSettings>(settings.clone())
            .map_err(|error| {
                TextError::Invalid(format!(
                    "split bundle {bundle_index} meta.json has invalid index settings: \
                     {error}"
                ))
            })?,
        // Tantivy defaults a missing index_settings block on deserialization.
        None => IndexSettings::default(),
    };
    let opstamp = meta.get("opstamp").and_then(Value::as_u64).ok_or_else(|| {
        TextError::Invalid(format!(
            "split bundle {bundle_index} meta.json is missing a valid opstamp"
        ))
    })?;
    let segments = match meta.remove("segments") {
        Some(Value::Array(segments)) => segments,
        Some(_) => {
            return Err(TextError::Invalid(format!(
                "split bundle {bundle_index} meta.json segments must be an array"
            )));
        }
        None => {
            return Err(TextError::Invalid(format!(
                "split bundle {bundle_index} meta.json is missing segments"
            )));
        }
    };
    Ok(ParsedBundleMeta {
        meta,
        schema,
        index_settings,
        segments,
        opstamp,
    })
}

/// Validate segment ids from parsed `meta.json` segment objects and append the
/// segment objects to `combined_segments`.
fn collect_bundle_segments(
    segments: &[Value],
    bundle_index: usize,
    seen: &mut HashSet<SegmentId>,
    combined_segments: &mut Vec<Value>,
) -> Result<()> {
    for (segment_index, segment) in segments.iter().enumerate() {
        let raw_id = segment
            .get("segment_id")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                TextError::Invalid(format!(
                    "split bundle {bundle_index} meta.json segment {segment_index} \
                     is missing a string segment_id"
                ))
            })?;
        let segment_id = SegmentId::from_uuid_string(raw_id).map_err(|error| {
            TextError::Invalid(format!(
                "split bundle {bundle_index} meta.json segment {segment_index} has \
                 invalid segment_id '{raw_id}': {error}"
            ))
        })?;
        if !seen.insert(segment_id) {
            return Err(TextError::Invalid(format!(
                "cannot compose split bundles with duplicate segment id '{raw_id}' \
                 (bundle {bundle_index})"
            )));
        }
        combined_segments.push(segment.clone());
    }
    Ok(())
}

/// Record non-`meta.json` files of one bundle, rejecting cross-bundle collisions.
fn register_bundle_files(
    bundle: &SplitBundle,
    bundle_index: usize,
    files: &mut HashMap<String, usize>,
) -> Result<()> {
    for name in bundle.inner.files.keys() {
        if name == "meta.json" {
            continue;
        }
        if let Some(existing) = files.insert(name.clone(), bundle_index) {
            return Err(TextError::Invalid(format!(
                "cannot compose split bundles: file '{name}' exists in both bundle \
                 {existing} and bundle {bundle_index}"
            )));
        }
    }
    Ok(())
}

/// Read-only directory over several bundles plus a synthesized combined
/// `meta.json`.
///
/// The directory state is shared through an `Arc` so Tantivy's internal
/// directory clones are constant-time; cloning the file map and bundle vector
/// per clone would otherwise add avoidable work while a reader is opened.
#[derive(Clone)]
struct ComposedDirectory {
    inner: Arc<ComposedDirectoryInner>,
}

struct ComposedDirectoryInner {
    bundles: Vec<SplitBundle>,
    /// Non-`meta.json` file name -> owning bundle index in `bundles`.
    files: HashMap<String, usize>,
    /// Combined `meta.json` bytes covering every segment of every bundle.
    meta_json: OwnedBytes,
    /// Number of segments contributed by each input bundle, in input order.
    segments_per_bundle: Vec<usize>,
}

impl fmt::Debug for ComposedDirectory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = &self.inner;
        formatter
            .debug_struct("ComposedDirectory")
            .field("bundles", &inner.bundles.len())
            .field("files", &inner.files)
            .field("segments_per_bundle", &inner.segments_per_bundle)
            .finish()
    }
}

impl ComposedDirectory {
    fn new(bundles: &[SplitBundle]) -> Result<Self> {
        if bundles.is_empty() {
            return Err(TextError::Invalid(
                "cannot compose a text index from zero split bundles".to_string(),
            ));
        }

        // Parse each bundle's meta.json directly from its verified bytes.  This
        // avoids opening a per-bundle Index (which read and parsed the same
        // meta.json twice) while keeping the same metadata validation.
        let mut parsed_metas = Vec::with_capacity(bundles.len());
        for (bundle_index, bundle) in bundles.iter().enumerate() {
            parsed_metas.push(parse_bundle_meta(bundle, bundle_index)?);
        }

        let first_meta = &parsed_metas[0];
        let mut combined_segments = Vec::new();
        let mut segments_per_bundle = Vec::with_capacity(bundles.len());
        let mut opstamp = 0u64;
        let mut segment_ids: HashSet<SegmentId> = HashSet::new();
        let mut files: HashMap<String, usize> = HashMap::new();
        for (bundle_index, (bundle, parsed)) in
            bundles.iter().zip(&parsed_metas).enumerate()
        {
            if parsed.schema != first_meta.schema {
                return Err(TextError::Invalid(format!(
                    "cannot compose split bundles with different schemas: bundle 0 \
                     and bundle {bundle_index} differ"
                )));
            }
            if parsed.index_settings != first_meta.index_settings {
                return Err(TextError::Invalid(format!(
                    "cannot compose split bundles with different index settings: \
                     bundle 0 and bundle {bundle_index} differ"
                )));
            }
            collect_bundle_segments(
                &parsed.segments,
                bundle_index,
                &mut segment_ids,
                &mut combined_segments,
            )?;
            segments_per_bundle.push(parsed.segments.len());
            opstamp = opstamp.max(parsed.opstamp);
            register_bundle_files(bundle, bundle_index, &mut files)?;
        }

        // Reuse the first bundle's metadata object and replace only the fields
        // that are shard-wide; the optional commit payload is dropped.
        let mut combined_meta = first_meta.meta.clone();
        combined_meta.insert("segments".to_string(), Value::Array(combined_segments));
        combined_meta.insert("opstamp".to_string(), Value::from(opstamp));
        combined_meta.remove("payload");
        let meta_json = OwnedBytes::new(serde_json::to_vec(&combined_meta)?);
        Ok(Self {
            inner: Arc::new(ComposedDirectoryInner {
                bundles: bundles.to_vec(),
                files,
                meta_json,
                segments_per_bundle,
            }),
        })
    }

    fn segments_per_bundle(&self) -> &[usize] {
        &self.inner.segments_per_bundle
    }

    fn resolve_file(&self, name: &str) -> Option<(&SplitBundle, &BundleRegion)> {
        let bundle_index = *self.inner.files.get(name)?;
        let bundle = &self.inner.bundles[bundle_index];
        let region = bundle.inner.files.get(name)?;
        Some((bundle, region))
    }

    /// Resolve and CRC-verify one non-`meta.json` file on first access.
    fn verified_file(
        &self,
        path: &Path,
    ) -> std::result::Result<(&SplitBundle, &BundleRegion), OpenReadError> {
        let name = path.to_string_lossy();
        let Some((bundle, region)) = self.resolve_file(name.as_ref()) else {
            return Err(OpenReadError::FileDoesNotExist(path.to_path_buf()));
        };
        bundle
            .ensure_region_verified(name.as_ref(), region)
            .map_err(|error| {
                OpenReadError::wrap_io_error(
                    io::Error::new(io::ErrorKind::InvalidData, error.to_string()),
                    path.to_path_buf(),
                )
            })?;
        Ok((bundle, region))
    }
}

impl Directory for ComposedDirectory {
    fn get_file_handle(
        &self,
        path: &Path,
    ) -> std::result::Result<Arc<dyn FileHandle>, OpenReadError> {
        if path.to_string_lossy() == "meta.json" {
            return Ok(Arc::new(BundleFileHandle {
                data: self.inner.meta_json.clone(),
            }));
        }
        let (bundle, region) = self.verified_file(path)?;
        let data = bundle.inner.bytes.slice(region.start..region.end);
        Ok(Arc::new(BundleFileHandle { data }))
    }

    fn delete(&self, path: &Path) -> std::result::Result<(), DeleteError> {
        let name = path.to_string_lossy();
        if name == "meta.json" || self.inner.files.contains_key(name.as_ref()) {
            return Err(DeleteError::IoError {
                io_error: Arc::new(read_only_io_error()),
                filepath: path.to_path_buf(),
            });
        }
        Err(DeleteError::FileDoesNotExist(path.to_path_buf()))
    }

    fn exists(&self, path: &Path) -> std::result::Result<bool, OpenReadError> {
        let name = path.to_string_lossy();
        Ok(name == "meta.json" || self.inner.files.contains_key(name.as_ref()))
    }

    fn open_write(
        &self,
        path: &Path,
    ) -> std::result::Result<tantivy::directory::WritePtr, OpenWriteError> {
        Err(OpenWriteError::IoError {
            io_error: Arc::new(read_only_io_error()),
            filepath: path.to_path_buf(),
        })
    }

    fn atomic_read(&self, path: &Path) -> std::result::Result<Vec<u8>, OpenReadError> {
        if path.to_string_lossy() == "meta.json" {
            return Ok(self.inner.meta_json.as_slice().to_vec());
        }
        let (bundle, region) = self.verified_file(path)?;
        Ok(bundle.inner.bytes.as_slice()[region.start..region.end].to_vec())
    }

    fn atomic_write(&self, _path: &Path, _data: &[u8]) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "composed text split indexes are read-only",
        ))
    }

    fn sync_directory(&self) -> io::Result<()> {
        Ok(())
    }

    fn acquire_lock(&self, lock: &Lock) -> std::result::Result<DirectoryLock, LockError> {
        // Composed indexes are immutable and have no writer or GC.  Only the
        // read-side `META_LOCK` acquired while opening segment readers is
        // granted; writer and custom locks are refused.
        if lock.filepath == META_LOCK.filepath {
            Ok(DirectoryLock::from(Box::new(())))
        } else {
            Err(LockError::IoError(Arc::new(read_only_io_error())))
        }
    }

    fn watch(&self, _watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        Ok(WatchHandle::empty())
    }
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
    async fn split_bundle_opens_index_without_extracting_files() {
        use crate::search::PreparedTextIndex;

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let config = TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: "default".to_string(),
            with_positions: true,
            stored: false,
        };
        let mut writer = TextSplitWriter::new(
            &config,
            DEFAULT_WRITER_MEMORY_BUDGET,
            TextSplitMode::StrictlyIncreasing,
        )
        .unwrap();
        for (id, text) in [(1, "apple banana"), (2, "apple apple"), (3, "banana")] {
            writer.add_document(id, text).unwrap();
        }
        let entry = writer.finish(&store, "idx/body").await.unwrap();
        let bytes = store
            .get(&ObjectPath::from(format!("idx/body/{}", entry.filename)))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec();
        let bundle = SplitBundle::from_bytes(bytes).unwrap();
        assert_eq!(bundle.num_docs(), 3);
        bundle.verify_checksums().unwrap();
        let index = bundle.open_index().unwrap();
        assert!(
            index.writer::<TantivyDocument>(15_000_000).is_err(),
            "read-only bundle directory must reject an index writer"
        );
        let prepared = PreparedTextIndex::open(&index).unwrap();
        let hits = prepared.search("apple", 10).unwrap();
        assert_eq!(hits.len(), 2);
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

        let object = ObjectPath::from(format!("idx/body/{}", entry.filename));
        let bytes = store
            .get(&object)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec();
        let index = SplitBundle::from_bytes(bytes)
            .unwrap()
            .open_index()
            .unwrap();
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
            ..Default::default()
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
            ..Default::default()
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
            ..Default::default()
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
            ..Default::default()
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
            ..Default::default()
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
            ..Default::default()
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
            ..Default::default()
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
            ..Default::default()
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

    fn cache_roundtrip_bundle() -> SplitBundle {
        let bundle = build_bundle(&files(), 7).unwrap();
        SplitBundle::from_bytes(bundle).unwrap()
    }

    fn cache_key() -> &'static str {
        "0123456789abcdef\0table/_text_index/body/-5/0/abc.split"
    }

    fn write_cache(bundle: &SplitBundle, path: &Path) -> u64 {
        bundle.write_cache_file(path, cache_key()).unwrap()
    }

    #[test]
    fn cache_file_roundtrips_and_binds_key_and_length() {
        let bundle = cache_roundtrip_bundle();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("entry.cache");
        let payload_len = bundle.as_bytes().len() as u64;
        assert_eq!(bundle.heap_payload_bytes(), payload_len);
        let total = write_cache(&bundle, &path);
        assert_eq!(total, SplitBundle::cache_file_len(cache_key(), payload_len));
        assert_eq!(total, cache_file_len(cache_key(), payload_len));
        assert_eq!(std::fs::metadata(&path).unwrap().len(), total);

        let opened =
            SplitBundle::from_cache_file(&path, cache_key(), payload_len).unwrap();
        assert_eq!(opened.as_bytes(), bundle.as_bytes());
        assert_eq!(opened.num_docs(), 7);
        assert_eq!(opened.heap_payload_bytes(), payload_len);
        opened.verify_checksums().unwrap();

        let error = SplitBundle::from_cache_file(&path, "different-key", payload_len)
            .unwrap_err();
        assert!(
            matches!(&error, TextError::CacheKeyMismatch),
            "unexpected error: {error}"
        );
        let error = SplitBundle::from_cache_file(
            &path,
            &cache_key()[..cache_key().len() - 1],
            payload_len,
        )
        .unwrap_err();
        assert!(
            matches!(&error, TextError::CacheKeyMismatch),
            "a different key length is a key mismatch, not corruption: {error}"
        );
        let error = SplitBundle::from_cache_file(&path, cache_key(), payload_len + 1)
            .unwrap_err();
        assert!(
            matches!(&error, TextError::Invalid(_)),
            "unexpected error: {error}"
        );
        let error = SplitBundle::from_cache_file(
            &dir.path().join("missing.cache"),
            cache_key(),
            payload_len,
        )
        .unwrap_err();
        assert!(
            matches!(&error, TextError::Io(_)),
            "missing cache file must be an Io error: {error}"
        );
    }

    #[test]
    fn cache_file_rejects_corrupt_header_and_truncation() {
        let bundle = cache_roundtrip_bundle();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("entry.cache");
        let payload_len = bundle.as_bytes().len() as u64;
        let total = write_cache(&bundle, &path);
        let original = std::fs::read(&path).unwrap();
        assert_eq!(original.len() as u64, total);

        let mut bad_magic = original.clone();
        bad_magic[0] ^= 0xff;
        std::fs::write(&path, &bad_magic).unwrap();
        assert!(matches!(
            SplitBundle::from_cache_file(&path, cache_key(), payload_len),
            Err(TextError::Invalid(_))
        ));

        let mut bad_version = original.clone();
        bad_version[4] ^= 0x01;
        std::fs::write(&path, &bad_version).unwrap();
        assert!(matches!(
            SplitBundle::from_cache_file(&path, cache_key(), payload_len),
            Err(TextError::Invalid(_))
        ));

        let mut bad_payload_len = original.clone();
        bad_payload_len[12] ^= 0x01;
        std::fs::write(&path, &bad_payload_len).unwrap();
        assert!(matches!(
            SplitBundle::from_cache_file(&path, cache_key(), payload_len),
            Err(TextError::Invalid(_))
        ));

        let mut bad_key = original.clone();
        bad_key[CACHE_HEADER_FIXED_LEN] ^= 0xff;
        std::fs::write(&path, &bad_key).unwrap();
        assert!(matches!(
            SplitBundle::from_cache_file(&path, cache_key(), payload_len),
            Err(TextError::CacheKeyMismatch)
        ));

        std::fs::write(&path, &original[..CACHE_HEADER_FIXED_LEN - 1]).unwrap();
        assert!(matches!(
            SplitBundle::from_cache_file(&path, cache_key(), payload_len),
            Err(TextError::Invalid(_))
        ));

        std::fs::write(&path, &original[..original.len() - 1]).unwrap();
        assert!(matches!(
            SplitBundle::from_cache_file(&path, cache_key(), payload_len),
            Err(TextError::Invalid(_))
        ));

        let mut trailing = original.clone();
        trailing.push(0);
        std::fs::write(&path, &trailing).unwrap();
        assert!(matches!(
            SplitBundle::from_cache_file(&path, cache_key(), payload_len),
            Err(TextError::Invalid(_))
        ));
    }

    #[test]
    fn cache_file_small_payload_verifies_checksums() {
        let bundle = cache_roundtrip_bundle();
        let payload_len = bundle.as_bytes().len() as u64;
        assert!(payload_len <= CACHE_HEAP_READ_MAX_BYTES);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("entry.cache");
        write_cache(&bundle, &path);
        let payload_offset = CACHE_HEADER_FIXED_LEN + cache_key().len();
        // Flip one byte inside the first bundled file so the bundle stays
        // structurally parseable but its per-file CRC no longer matches.
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[payload_offset + BUNDLE_HEADER_LEN] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();
        let error =
            SplitBundle::from_cache_file(&path, cache_key(), payload_len).unwrap_err();
        assert!(
            error.to_string().contains("checksum"),
            "small heap read must verify CRCs: {error}"
        );
    }

    #[test]
    fn cache_file_large_payload_roundtrips() {
        let big = vec![0x5Au8; CACHE_HEAP_READ_MAX_BYTES as usize + 1];
        let files = vec![
            ("meta.json".to_string(), b"{\"segments\":[]}".to_vec()),
            ("big.bin".to_string(), big),
        ];
        let bundle = SplitBundle::from_bytes(build_bundle(&files, 1).unwrap()).unwrap();
        let payload_len = bundle.as_bytes().len() as u64;
        assert!(payload_len > CACHE_HEAP_READ_MAX_BYTES);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large.cache");
        write_cache(&bundle, &path);
        let opened =
            SplitBundle::from_cache_file(&path, cache_key(), payload_len).unwrap();
        assert_eq!(opened.as_bytes(), bundle.as_bytes());
        assert_eq!(
            opened.heap_payload_bytes(),
            0,
            "a successfully mapped large payload is not charged as heap"
        );
        opened.verify_checksums().unwrap();
    }

    #[test]
    fn from_file_reports_mapping_backed_payload() {
        let bundle = cache_roundtrip_bundle();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raw.split");
        std::fs::write(&path, bundle.as_bytes()).unwrap();
        let opened = SplitBundle::from_file(&path).unwrap();
        assert_eq!(opened.as_bytes(), bundle.as_bytes());
        assert_eq!(opened.heap_payload_bytes(), 0);
    }

    #[test]
    fn large_mmap_cache_hit_verifies_files_lazily_on_first_access() {
        let big = vec![0x5Au8; CACHE_HEAP_READ_MAX_BYTES as usize + 1];
        let files = vec![
            ("meta.json".to_string(), b"{\"segments\":[]}".to_vec()),
            ("big.bin".to_string(), big),
        ];
        let bundle = SplitBundle::from_bytes(build_bundle(&files, 1).unwrap()).unwrap();
        let payload_len = bundle.as_bytes().len() as u64;
        assert!(payload_len > CACHE_HEAP_READ_MAX_BYTES);
        let big_region = bundle.inner.files.get("big.bin").unwrap();
        let payload_offset = CACHE_HEADER_FIXED_LEN + cache_key().len();
        let corrupt_at = payload_offset + big_region.start + 17;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large.cache");
        write_cache(&bundle, &path);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[corrupt_at] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();

        // A large payload takes the mmap path, so opening validates the LSTX
        // structure without scanning every file's CRC.
        let opened =
            SplitBundle::from_cache_file(&path, cache_key(), payload_len).unwrap();
        assert_eq!(
            opened.heap_payload_bytes(),
            0,
            "large cache file must be mapping-backed"
        );
        let directory = BundleDirectory { bundle: opened };
        assert!(directory.get_file_handle(Path::new("meta.json")).is_ok());
        let error = directory
            .get_file_handle(Path::new("big.bin"))
            .expect_err("first access to a mapped file with a bad CRC must fail");
        assert!(
            error.to_string().contains("checksum"),
            "lazy verification must reject corrupted payload data: {error}"
        );
        assert!(matches!(
            directory.atomic_read(Path::new("big.bin")),
            Err(OpenReadError::IoError { .. })
        ));
    }

    fn raw_bundle_with_footer(
        entries: Vec<BundleFile>,
        data: &[u8],
        num_docs: u64,
    ) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(BUNDLE_MAGIC);
        out.extend_from_slice(&SPLIT_FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(data);
        let footer = BundleFooter {
            format_version: SPLIT_FORMAT_VERSION,
            num_docs,
            files: entries,
        };
        let footer_bytes = serde_json::to_vec(&footer).unwrap();
        out.extend_from_slice(&footer_bytes);
        out.extend_from_slice(&(footer_bytes.len() as u32).to_le_bytes());
        out
    }

    #[test]
    fn footer_rejects_overlapping_entries_and_missing_meta() {
        let overlapping = raw_bundle_with_footer(
            vec![
                BundleFile {
                    name: "meta.json".to_string(),
                    offset: BUNDLE_HEADER_LEN as u64,
                    len: 5,
                    crc32: 0,
                },
                BundleFile {
                    name: "seg.term".to_string(),
                    offset: (BUNDLE_HEADER_LEN + 2) as u64,
                    len: 5,
                    crc32: 0,
                },
            ],
            b"0123456789",
            1,
        );
        let error = SplitBundle::from_bytes(overlapping).unwrap_err();
        assert!(matches!(&error, TextError::Invalid(_)), "{error}");

        let missing_meta = raw_bundle_with_footer(
            vec![BundleFile {
                name: "seg.term".to_string(),
                offset: BUNDLE_HEADER_LEN as u64,
                len: 5,
                crc32: 0,
            }],
            b"0123456789",
            1,
        );
        let error = SplitBundle::from_bytes(missing_meta).unwrap_err();
        assert!(
            error.to_string().contains("meta.json"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn bundle_directory_is_read_only_and_only_allows_meta_lock() {
        use tantivy::directory::INDEX_WRITER_LOCK;

        let bundle = cache_roundtrip_bundle();
        let directory = BundleDirectory { bundle };
        assert!(matches!(
            directory.delete(Path::new("missing")),
            Err(DeleteError::FileDoesNotExist(_))
        ));
        assert!(matches!(
            directory.delete(Path::new("meta.json")),
            Err(DeleteError::IoError { .. })
        ));
        assert!(matches!(
            directory.open_write(Path::new("new")),
            Err(OpenWriteError::IoError { .. })
        ));
        assert!(directory.acquire_lock(&META_LOCK).is_ok());
        assert!(matches!(
            directory.acquire_lock(&INDEX_WRITER_LOCK),
            Err(LockError::IoError(_))
        ));
    }

    fn strings(files: &[&str]) -> Vec<String> {
        files.iter().map(|file| (*file).to_string()).collect()
    }

    fn legacy_split(files: &[&str], clean: bool, birth: u64) -> TextSplitEntry {
        TextSplitEntry {
            split_id: "legacy".to_string(),
            filename: "legacy.split".to_string(),
            num_docs: 1,
            file_size: 2,
            data_files: strings(files),
            birth_version: birth,
            clean_chain: clean,
            ..Default::default()
        }
    }

    fn group_part(
        build_id: &str,
        part_index: u32,
        part_count: u32,
        files: &[&str],
        key: Option<(u64, u64)>,
    ) -> TextSplitEntry {
        TextSplitEntry {
            split_id: format!("{build_id}-{part_index}"),
            filename: format!("{build_id}-{part_index}.split"),
            num_docs: 1,
            file_size: 2,
            data_files: strings(files),
            birth_version: 1,
            clean_chain: true,
            build_id: build_id.to_string(),
            part_index,
            part_count,
            key_min: key.map(|(min, _)| min),
            key_max: key.map(|(_, max)| max),
            ..Default::default()
        }
    }

    fn at_birth(mut entry: TextSplitEntry, birth: u64) -> TextSplitEntry {
        entry.birth_version = birth;
        entry
    }

    fn dirty(mut entry: TextSplitEntry) -> TextSplitEntry {
        entry.clean_chain = false;
        entry
    }

    fn cdc_snapshot(mut entry: TextSplitEntry, column: &str) -> TextSplitEntry {
        entry.cdc_visibility_complete = true;
        entry.cdc_delta = false;
        entry.cdc_change_column = Some(column.to_string());
        entry.clean_chain = false;
        entry
    }

    fn cdc_delta(mut entry: TextSplitEntry, column: &str) -> TextSplitEntry {
        entry.cdc_visibility_complete = false;
        entry.cdc_delta = true;
        entry.cdc_change_column = Some(column.to_string());
        entry.clean_chain = false;
        entry
    }

    #[test]
    fn multi_part_clean_groups_are_exact_cover_units() {
        let base0 = at_birth(group_part("build-1", 0, 2, &["a", "b"], Some((1, 10))), 1);
        let base1 = at_birth(group_part("build-1", 1, 2, &["a", "b"], Some((11, 20))), 1);
        let active = strings(&["a", "b"]);

        assert!(splits_cover_exactly_for(
            &[base0.clone(), base1.clone()],
            &active,
            None
        ));
        assert!(text_index_only_cover(
            &[base0.clone(), base1.clone()],
            &active,
            None
        ));
        assert!(splits_form_clean_chain(&[base0.clone(), base1.clone()]));
        // Part order inside a group is validated through `part_index`, not
        // through the position in the commit list.
        assert!(splits_cover_exactly_for(
            &[base1.clone(), base0.clone()],
            &active,
            None
        ));
        assert!(text_index_only_cover(
            &[base1.clone(), base0.clone()],
            &active,
            None
        ));

        // Clean delta groups, single-split or multi-part, may extend the base.
        let single_delta =
            at_birth(group_part("build-2", 0, 1, &["c"], Some((21, 30))), 2);
        let active_three = strings(&["a", "b", "c"]);
        assert!(text_index_only_cover(
            &[base0.clone(), base1.clone(), single_delta],
            &active_three,
            None
        ));

        let delta0 =
            at_birth(group_part("build-3", 0, 2, &["c", "d"], Some((31, 40))), 2);
        let delta1 =
            at_birth(group_part("build-3", 1, 2, &["c", "d"], Some((41, 50))), 2);
        let active_four = strings(&["a", "b", "c", "d"]);
        assert!(text_index_only_cover(
            &[base0, base1, delta0, delta1],
            &active_four,
            None
        ));

        // A new single-split build (with or without key bounds) and a legacy
        // base group are admitted alongside clean groups.
        let legacy_base = legacy_split(&["a"], true, 1);
        let mixed_delta0 =
            at_birth(group_part("build-mixed", 0, 2, &["b"], Some((21, 30))), 2);
        let mixed_delta1 =
            at_birth(group_part("build-mixed", 1, 2, &["b"], Some((31, 40))), 2);
        assert!(text_index_only_cover(
            &[legacy_base, mixed_delta0, mixed_delta1],
            &strings(&["a", "b"]),
            None
        ));

        let unordered = dirty(group_part("build-4", 0, 1, &["a", "b"], None));
        assert!(splits_cover_exactly_for(
            std::slice::from_ref(&unordered),
            &active,
            None
        ));
        assert!(
            text_index_only_cover(std::slice::from_ref(&unordered), &active, None),
            "single-split builds keep the exact-cover snapshot trust"
        );
    }

    #[test]
    fn build_groups_reject_incomplete_or_malformed_parts() {
        let active = strings(&["a", "b"]);
        let part0 = group_part("build-1", 0, 2, &["a", "b"], Some((1, 10)));
        let part1 = group_part("build-1", 1, 2, &["a", "b"], Some((11, 20)));

        // A missing part or an incomplete range of part indices is rejected.
        assert!(!text_index_only_cover(
            std::slice::from_ref(&part0),
            &active,
            None
        ));
        assert!(!splits_cover_exactly_for(
            std::slice::from_ref(&part0),
            &active,
            None
        ));
        let wrong_count = group_part("build-1", 1, 3, &["a", "b"], Some((11, 20)));
        assert!(!text_index_only_cover(
            &[part0.clone(), wrong_count],
            &active,
            None
        ));
        let duplicate_index = group_part("build-1", 0, 2, &["a", "b"], Some((11, 20)));
        assert!(!text_index_only_cover(
            &[part0.clone(), duplicate_index],
            &active,
            None
        ));
        let out_of_range = group_part("build-1", 2, 2, &["a", "b"], Some((11, 20)));
        assert!(!text_index_only_cover(
            &[part0.clone(), out_of_range],
            &active,
            None
        ));
        let extra_part = group_part("build-1", 2, 2, &["a", "b"], Some((21, 30)));
        assert!(!text_index_only_cover(
            &[part0.clone(), part1.clone(), extra_part],
            &active,
            None
        ));

        // Primary-key bounds must be present and strictly increasing by
        // `part_index`, without overlap or inversion.
        let touching = group_part("build-1", 1, 2, &["a", "b"], Some((10, 20)));
        assert!(!text_index_only_cover(
            &[part0.clone(), touching],
            &active,
            None
        ));
        let overlapping = group_part("build-1", 1, 2, &["a", "b"], Some((5, 20)));
        assert!(!text_index_only_cover(
            &[part0.clone(), overlapping],
            &active,
            None
        ));
        let reversed = group_part("build-1", 1, 2, &["a", "b"], Some((1, 5)));
        assert!(!text_index_only_cover(
            &[part0.clone(), reversed],
            &active,
            None
        ));
        let inverted = group_part("build-1", 0, 2, &["a", "b"], Some((20, 10)));
        assert!(!text_index_only_cover(
            &[inverted, part1.clone()],
            &active,
            None
        ));
        let missing_keys = group_part("build-1", 1, 2, &["a", "b"], None);
        assert!(!text_index_only_cover(
            &[part0.clone(), missing_keys],
            &active,
            None
        ));
        let mut half_keys = group_part("build-1", 1, 2, &["a", "b"], Some((11, 20)));
        half_keys.key_max = None;
        assert!(!text_index_only_cover(
            &[part0.clone(), half_keys],
            &active,
            None
        ));
        let swapped_first = group_part("build-1", 0, 2, &["a", "b"], Some((11, 20)));
        let swapped_second = group_part("build-1", 1, 2, &["a", "b"], Some((1, 10)));
        assert!(!text_index_only_cover(
            &[swapped_first, swapped_second],
            &active,
            None
        ));

        // All parts of one build share the same data files, without duplicate
        // names inside a single part.
        let different_files = group_part("build-1", 1, 2, &["a"], Some((11, 20)));
        assert!(!splits_cover_exactly_for(
            &[part0.clone(), different_files],
            &active,
            None
        ));
        let mut duplicate_file = group_part("build-single", 0, 1, &["a", "b"], None);
        duplicate_file.data_files.push("a".to_string());
        assert!(!splits_cover_exactly_for(&[duplicate_file], &active, None));

        // Group-wide metadata is identical across parts.
        let dirty_part = dirty(part1.clone());
        assert!(!text_index_only_cover(
            &[part0.clone(), dirty_part],
            &active,
            None
        ));
        let other_birth = at_birth(part1.clone(), 2);
        assert!(!splits_cover_exactly_for(
            &[part0.clone(), other_birth],
            &active,
            None
        ));
        let cdc_part = cdc_snapshot(part1.clone(), "op");
        assert!(!splits_cover_exactly_for(
            &[part0.clone(), cdc_part],
            &active,
            None
        ));
        let mut column_part = part1.clone();
        column_part.cdc_change_column = Some("op".to_string());
        assert!(!splits_cover_exactly_for(
            &[part0.clone(), column_part],
            &active,
            None
        ));

        // Every part of a multi-part build must contain indexed documents.
        let mut empty_first = part0.clone();
        empty_first.num_docs = 0;
        let mut empty_second = part1.clone();
        empty_second.num_docs = 0;
        assert!(!text_index_only_cover(
            &[empty_first, empty_second],
            &active,
            None
        ));

        // Legacy splits are singleton groups: they cannot fill a v2 part slot
        // and cannot claim multi-part metadata themselves.
        let legacy = legacy_split(&["a", "b"], true, 1);
        assert!(!text_index_only_cover(
            &[part0.clone(), legacy.clone()],
            &active,
            None
        ));
        assert!(!text_index_only_cover(
            &[part0.clone(), legacy.clone(), part1.clone()],
            &active,
            None
        ));
        assert!(!text_index_only_cover(
            &[part1.clone(), legacy.clone(), part0.clone()],
            &active,
            None
        ));
        let mut wrong_part_count = legacy;
        wrong_part_count.part_count = 2;
        assert!(!splits_cover_exactly_for(
            &[wrong_part_count],
            &active,
            None
        ));
        let mut wrong_part_index = legacy_split(&["a", "b"], true, 1);
        wrong_part_index.part_index = 1;
        assert!(!splits_cover_exactly_for(
            &[wrong_part_index],
            &active,
            None
        ));

        // A build id identifies one contiguous group and cannot be reused.
        let other = group_part("build-2", 0, 1, &["c"], Some((21, 30)));
        let active_three = strings(&["a", "b", "c"]);
        assert!(!text_index_only_cover(
            &[part0.clone(), other.clone(), part1.clone()],
            &active_three,
            None
        ));
        let repeated_0 = group_part("build-1", 0, 1, &["a", "b"], Some((1, 20)));
        let repeated_1 = group_part("build-1", 0, 1, &["c"], Some((21, 30)));
        assert!(!text_index_only_cover(
            &[repeated_0, other, repeated_1],
            &active_three,
            None
        ));
        let adjacent_0 = group_part("build-1", 0, 1, &["a", "b"], Some((1, 20)));
        let adjacent_1 = group_part("build-1", 0, 1, &["c"], Some((21, 30)));
        assert!(!text_index_only_cover(
            &[adjacent_0, adjacent_1],
            &active_three,
            None
        ));
    }

    #[test]
    fn split_group_validity_accepts_complete_and_legacy_groups_only() {
        assert!(
            !text_split_groups_valid(&[]),
            "an empty shard layout is not a valid group sequence"
        );
        assert!(text_split_groups_valid(&[legacy_split(&["a"], true, 1)]));
        assert!(
            text_split_groups_valid(&[legacy_split(&[], true, 1)]),
            "a legacy singleton keeps its unknown-coverage semantics"
        );
        let mut non_legacy_empty = legacy_split(&[], true, 1);
        non_legacy_empty.build_id = "single-build".to_string();
        assert!(
            !text_split_groups_valid(&[non_legacy_empty]),
            "a current single-part build must record the files it indexed"
        );

        let part0 = group_part("build-1", 0, 2, &["a", "b"], Some((1, 10)));
        let part1 = group_part("build-1", 1, 2, &["a", "b"], Some((11, 20)));
        assert!(text_split_groups_valid(&[part0.clone(), part1.clone()]));
        assert!(
            !text_split_groups_valid(std::slice::from_ref(&part0)),
            "a truncated multi-part build is not a valid layout"
        );
        let mut mismatched = part1;
        mismatched.data_files = strings(&["a"]);
        assert!(!text_split_groups_valid(&[part0.clone(), mismatched]));

        let mut wrong_count = legacy_split(&["a"], true, 1);
        wrong_count.part_count = 2;
        assert!(!text_split_groups_valid(&[wrong_count]));

        let empty_part0 = group_part("build-empty", 0, 2, &[], Some((1, 10)));
        let empty_part1 = group_part("build-empty", 1, 2, &[], Some((11, 20)));
        assert!(
            !text_split_groups_valid(&[empty_part0, empty_part1]),
            "multi-part groups must record non-empty data-file coverage"
        );
    }

    #[test]
    fn multi_part_group_cover_requires_disjoint_clean_groups() {
        let base0 = at_birth(group_part("base", 0, 2, &["a", "b"], Some((1, 10))), 1);
        let base1 = at_birth(group_part("base", 1, 2, &["a", "b"], Some((11, 20))), 1);
        let active = strings(&["a", "b", "c"]);

        // Groups must not overlap on data files.
        let overlap0 =
            at_birth(group_part("delta", 0, 2, &["b", "c"], Some((21, 30))), 2);
        let overlap1 =
            at_birth(group_part("delta", 1, 2, &["b", "c"], Some((31, 40))), 2);
        assert!(!text_index_only_cover(
            &[base0.clone(), base1.clone(), overlap0, overlap1],
            &active,
            None
        ));

        // The union must cover every active file.
        let partial = at_birth(group_part("delta", 0, 1, &["c"], Some((21, 30))), 2);
        assert!(!text_index_only_cover(
            &[base0.clone(), base1.clone(), partial],
            &strings(&["a", "b", "c", "d"]),
            None
        ));

        // Every group must carry the clean-chain proof.
        let dirty_delta = dirty(at_birth(
            group_part("delta", 0, 1, &["c"], Some((21, 30))),
            2,
        ));
        assert!(!text_index_only_cover(
            &[base0.clone(), base1.clone(), dirty_delta.clone()],
            &active,
            None
        ));
        assert!(
            splits_cover_exactly_for(
                &[base0.clone(), base1.clone(), dirty_delta],
                &active,
                None
            ),
            "exact file coverage alone does not inspect clean_chain"
        );
        let clean_delta = at_birth(group_part("delta", 0, 1, &["c"], Some((21, 30))), 2);

        // Duplicate active files are still rejected.
        let mut duplicate_active = active.clone();
        duplicate_active.push("a".to_string());
        assert!(!splits_cover_exactly_for(
            &[base0.clone(), base1.clone(), clean_delta],
            &duplicate_active,
            None
        ));

        // CDC groups never use the multi-split clean-chain path.
        let cdc_base0 = cdc_snapshot(base0, "op");
        let cdc_base1 = cdc_snapshot(base1, "op");
        let cdc_active = strings(&["a", "b"]);
        assert!(!text_index_only_cover(
            &[cdc_base0.clone(), cdc_base1.clone()],
            &cdc_active,
            None
        ));
        assert!(!text_index_only_cover(
            &[cdc_base0, cdc_base1],
            &cdc_active,
            Some("op")
        ));
    }

    #[test]
    fn multi_part_cdc_base_and_delta_groups_require_complete_proofs() {
        let base0 = at_birth(
            cdc_snapshot(group_part("base", 0, 2, &["a", "b"], Some((1, 10))), "op"),
            1,
        );
        let base1 = at_birth(
            cdc_snapshot(group_part("base", 1, 2, &["a", "b"], Some((11, 20))), "op"),
            1,
        );
        let delta0 = at_birth(
            cdc_delta(
                group_part("delta-1", 0, 2, &["c", "d"], Some((21, 30))),
                "op",
            ),
            2,
        );
        let delta1 = at_birth(
            cdc_delta(
                group_part("delta-1", 1, 2, &["c", "d"], Some((31, 40))),
                "op",
            ),
            2,
        );
        let active = strings(&["a", "b", "c", "d"]);

        // A multi-part CDC base snapshot is a complete exact cover with no
        // mutation chain.
        assert!(text_cdc_incremental_ready(
            &[base0.clone(), base1.clone()],
            &strings(&["a", "b"]),
            Some("op"),
            None,
            0,
            1
        ));
        assert!(text_mutation_incremental_ready(
            &[base0.clone(), base1.clone()],
            &strings(&["a", "b"]),
            Some("op"),
            None,
            0,
            1
        ));
        assert!(splits_cover_exactly_for(
            &[base0.clone(), base1.clone()],
            &strings(&["a", "b"]),
            Some("op")
        ));
        // A multi-part base plus a multi-part delta requires the mutation
        // chain and partitions the active files.
        assert!(text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), delta0.clone(), delta1.clone()],
            &active,
            Some("op"),
            Some("mutation"),
            2,
            2
        ));
        assert!(text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), delta0.clone(), delta1.clone()],
            &active,
            Some("op"),
            Some("mutation"),
            2,
            5
        ));
        assert!(splits_cover_exactly_for(
            &[base0.clone(), base1.clone(), delta0.clone(), delta1.clone()],
            &active,
            Some("op")
        ));
        // Further delta groups must have strictly increasing birth revisions.
        let delta2 = at_birth(
            cdc_delta(group_part("delta-2", 0, 1, &["e"], Some((41, 50))), "op"),
            3,
        );
        assert!(text_cdc_incremental_ready(
            &[
                base0.clone(),
                base1.clone(),
                delta0.clone(),
                delta1.clone(),
                delta2
            ],
            &strings(&["a", "b", "c", "d", "e"]),
            Some("op"),
            Some("mutation"),
            3,
            3
        ));

        // A delta needs a consistent mutation chain and must not stand alone.
        assert!(!text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), delta0.clone(), delta1.clone()],
            &active,
            Some("op"),
            None,
            0,
            2
        ));
        assert!(!text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), delta0.clone(), delta1.clone()],
            &active,
            Some("op"),
            Some("mutation"),
            0,
            2
        ));
        assert!(!text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), delta0.clone(), delta1.clone()],
            &active,
            Some("op"),
            None,
            2,
            2
        ));
        assert!(
            !text_cdc_incremental_ready(
                &[base0.clone(), base1.clone()],
                &strings(&["a", "b"]),
                Some("op"),
                Some("mutation"),
                1,
                1
            ),
            "a single base group must not carry a mutation chain"
        );
        assert!(!text_cdc_incremental_ready(
            std::slice::from_ref(&delta0),
            &strings(&["c", "d"]),
            Some("op"),
            Some("mutation"),
            1,
            2
        ));

        // Every group must be complete and match the current change column.
        assert!(
            !text_cdc_incremental_ready(
                &[base0.clone(), base1.clone(), delta0.clone()],
                &active,
                Some("op"),
                Some("mutation"),
                1,
                2
            ),
            "a missing delta part must be rejected"
        );
        assert!(!text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), delta0.clone(), delta1.clone()],
            &active,
            Some("rowKinds"),
            Some("mutation"),
            1,
            2
        ));
        let mut wrong_delta_column0 = delta0.clone();
        wrong_delta_column0.cdc_change_column = Some("rowKinds".to_string());
        let mut wrong_delta_column1 = delta1.clone();
        wrong_delta_column1.cdc_change_column = Some("rowKinds".to_string());
        assert!(!text_cdc_incremental_ready(
            &[
                base0.clone(),
                base1.clone(),
                wrong_delta_column0,
                wrong_delta_column1
            ],
            &active,
            Some("op"),
            Some("mutation"),
            1,
            2
        ));
        let mut wrong_base_column0 = base0.clone();
        wrong_base_column0.cdc_change_column = Some("rowKinds".to_string());
        let mut wrong_base_column1 = base1.clone();
        wrong_base_column1.cdc_change_column = Some("rowKinds".to_string());
        assert!(!text_cdc_incremental_ready(
            &[
                wrong_base_column0,
                wrong_base_column1,
                delta0.clone(),
                delta1.clone()
            ],
            &active,
            Some("op"),
            Some("mutation"),
            1,
            2
        ));

        // The base group must be a snapshot; each later group must be a
        // delta, never a snapshot or both.
        let snapshot_delta = at_birth(
            cdc_snapshot(
                group_part("bad-delta", 0, 1, &["c", "d"], Some((21, 40))),
                "op",
            ),
            2,
        );
        assert!(!text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), snapshot_delta],
            &active,
            Some("op"),
            Some("mutation"),
            1,
            2
        ));
        let mut both_snapshot_and_delta = delta0.clone();
        both_snapshot_and_delta.cdc_visibility_complete = true;
        assert!(!text_cdc_incremental_ready(
            &[
                base0.clone(),
                base1.clone(),
                both_snapshot_and_delta,
                delta1.clone()
            ],
            &active,
            Some("op"),
            Some("mutation"),
            1,
            2
        ));
        let non_snapshot_base0 = at_birth(
            cdc_delta(group_part("base", 0, 2, &["a", "b"], Some((1, 10))), "op"),
            1,
        );
        let non_snapshot_base1 = at_birth(
            cdc_delta(group_part("base", 1, 2, &["a", "b"], Some((11, 20))), "op"),
            1,
        );
        assert!(!text_cdc_incremental_ready(
            &[
                non_snapshot_base0,
                non_snapshot_base1,
                delta0.clone(),
                delta1.clone()
            ],
            &active,
            Some("op"),
            Some("mutation"),
            1,
            2
        ));

        // Birth revisions are validated per group: no zero, no future, and
        // strictly increasing across groups.
        let equal_birth0 = at_birth(delta0.clone(), 1);
        let equal_birth1 = at_birth(delta1.clone(), 1);
        assert!(!text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), equal_birth0, equal_birth1],
            &active,
            Some("op"),
            Some("mutation"),
            1,
            2
        ));
        let zero_birth0 = at_birth(delta0.clone(), 0);
        let zero_birth1 = at_birth(delta1.clone(), 0);
        assert!(!text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), zero_birth0, zero_birth1],
            &active,
            Some("op"),
            Some("mutation"),
            1,
            2
        ));
        let future_birth0 = at_birth(delta0.clone(), 3);
        let future_birth1 = at_birth(delta1.clone(), 3);
        assert!(!text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), future_birth0, future_birth1],
            &active,
            Some("op"),
            Some("mutation"),
            1,
            2
        ));
        let future_base0 = at_birth(
            cdc_snapshot(
                group_part("future-base", 0, 2, &["a", "b"], Some((1, 10))),
                "op",
            ),
            3,
        );
        let future_base1 = at_birth(
            cdc_snapshot(
                group_part("future-base", 1, 2, &["a", "b"], Some((11, 20))),
                "op",
            ),
            3,
        );
        assert!(!text_cdc_incremental_ready(
            &[future_base0, future_base1],
            &strings(&["a", "b"]),
            Some("op"),
            None,
            0,
            2
        ));

        // File sets must partition the active files without overlap.
        let overlap0 = at_birth(
            cdc_delta(
                group_part("overlap", 0, 2, &["b", "c"], Some((21, 30))),
                "op",
            ),
            2,
        );
        let overlap1 = at_birth(
            cdc_delta(
                group_part("overlap", 1, 2, &["b", "c"], Some((31, 40))),
                "op",
            ),
            2,
        );
        assert!(!text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), overlap0, overlap1],
            &strings(&["a", "b", "c"]),
            Some("op"),
            Some("mutation"),
            1,
            2
        ));
        assert!(!text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), delta0.clone(), delta1.clone()],
            &strings(&["a", "b", "c", "d", "e"]),
            Some("op"),
            Some("mutation"),
            1,
            2
        ));
        assert!(!text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), delta0.clone(), delta1.clone()],
            &strings(&["a", "b", "c", "d", "a"]),
            Some("op"),
            Some("mutation"),
            1,
            2
        ));

        // Malformed key bounds inside a delta group fail the proof.
        let bad_keys0 = at_birth(
            cdc_delta(
                group_part("bad-keys", 0, 2, &["c", "d"], Some((1, 10))),
                "op",
            ),
            2,
        );
        let bad_keys1 = at_birth(
            cdc_delta(
                group_part("bad-keys", 1, 2, &["c", "d"], Some((5, 20))),
                "op",
            ),
            2,
        );
        assert!(!text_cdc_incremental_ready(
            &[base0.clone(), base1.clone(), bad_keys0, bad_keys1],
            &active,
            Some("op"),
            Some("mutation"),
            1,
            2
        ));

        // A CDC column is mandatory.
        assert!(!text_cdc_incremental_ready(
            &[base0.clone(), base1.clone()],
            &strings(&["a", "b"]),
            None,
            None,
            0,
            1
        ));

        // Mixed legacy and v2 groups are supported in both directions.
        let legacy_base = at_birth(cdc_snapshot(legacy_split(&["a"], false, 1), "op"), 1);
        let mixed_delta0 = at_birth(
            cdc_delta(
                group_part("mixed-delta", 0, 2, &["b", "c"], Some((1, 10))),
                "op",
            ),
            2,
        );
        let mixed_delta1 = at_birth(
            cdc_delta(
                group_part("mixed-delta", 1, 2, &["b", "c"], Some((11, 20))),
                "op",
            ),
            2,
        );
        assert!(text_cdc_incremental_ready(
            &[legacy_base, mixed_delta0, mixed_delta1],
            &strings(&["a", "b", "c"]),
            Some("op"),
            Some("mutation"),
            1,
            2
        ));
        let legacy_delta = at_birth(cdc_delta(legacy_split(&["c"], false, 2), "op"), 2);
        assert!(text_cdc_incremental_ready(
            &[base0, base1, legacy_delta],
            &strings(&["a", "b", "c"]),
            Some("op"),
            Some("mutation"),
            1,
            2
        ));
    }

    #[test]
    fn multi_part_non_cdc_clean_and_mutation_groups() {
        let active = strings(&["a", "b", "c", "d"]);
        let base0 = at_birth(group_part("base", 0, 2, &["a", "b"], Some((1, 10))), 1);
        let base1 = at_birth(group_part("base", 1, 2, &["a", "b"], Some((11, 20))), 1);
        let clean_delta0 =
            at_birth(group_part("clean", 0, 2, &["c", "d"], Some((21, 30))), 2);
        let clean_delta1 =
            at_birth(group_part("clean", 1, 2, &["c", "d"], Some((31, 40))), 2);
        let clean_groups = vec![
            base0.clone(),
            base1.clone(),
            clean_delta0.clone(),
            clean_delta1.clone(),
        ];
        assert!(text_index_only_cover(&clean_groups, &active, None));
        assert!(splits_cover_exactly_for(&clean_groups, &active, None));
        assert!(
            !text_mutation_incremental_ready(
                &clean_groups,
                &active,
                None,
                Some("mutation"),
                2,
                2
            ),
            "a clean multi-part delta belongs to the clean-chain proof"
        );
        assert!(!text_mutation_incremental_ready(
            &clean_groups,
            &active,
            None,
            None,
            0,
            2
        ));
        assert!(!text_cdc_incremental_ready(
            &clean_groups,
            &active,
            None,
            Some("mutation"),
            2,
            2
        ));

        let delta0 = dirty(clean_delta0.clone());
        let delta1 = dirty(clean_delta1.clone());
        let mutation_groups =
            vec![base0.clone(), base1.clone(), delta0.clone(), delta1.clone()];
        assert!(text_mutation_incremental_ready(
            &mutation_groups,
            &active,
            None,
            Some("mutation"),
            3,
            2
        ));
        assert!(text_mutation_incremental_ready(
            &mutation_groups,
            &active,
            None,
            Some("mutation"),
            3,
            5
        ));
        assert!(!text_index_only_cover(&mutation_groups, &active, None));

        // The mutation chain must be valid and consistent.
        assert!(!text_mutation_incremental_ready(
            &mutation_groups,
            &active,
            None,
            None,
            0,
            2
        ));
        assert!(!text_mutation_incremental_ready(
            &mutation_groups,
            &active,
            None,
            Some("mutation"),
            0,
            2
        ));
        assert!(!text_mutation_incremental_ready(
            &mutation_groups,
            &active,
            None,
            None,
            3,
            2
        ));

        // Delta birth revisions must be positive, not in the future of the
        // commit, and strictly increasing across groups.
        let equal_birth0 = at_birth(delta0.clone(), 1);
        let equal_birth1 = at_birth(delta1.clone(), 1);
        assert!(!text_mutation_incremental_ready(
            &[base0.clone(), base1.clone(), equal_birth0, equal_birth1],
            &active,
            None,
            Some("mutation"),
            1,
            2
        ));
        let zero_birth0 = at_birth(delta0.clone(), 0);
        let zero_birth1 = at_birth(delta1.clone(), 0);
        assert!(!text_mutation_incremental_ready(
            &[base0.clone(), base1.clone(), zero_birth0, zero_birth1],
            &active,
            None,
            Some("mutation"),
            1,
            2
        ));
        let future_birth0 = at_birth(delta0.clone(), 3);
        let future_birth1 = at_birth(delta1.clone(), 3);
        assert!(!text_mutation_incremental_ready(
            &[base0.clone(), base1.clone(), future_birth0, future_birth1],
            &active,
            None,
            Some("mutation"),
            1,
            2
        ));

        // A delta group that mixes clean and dirty parts is malformed.
        let mut mixed_clean_part = delta0.clone();
        mixed_clean_part.clean_chain = true;
        assert!(!text_mutation_incremental_ready(
            &[
                base0.clone(),
                base1.clone(),
                mixed_clean_part,
                delta1.clone()
            ],
            &active,
            None,
            Some("mutation"),
            1,
            2
        ));

        // A leading dirty group may serve as a trusted snapshot only when it
        // is a single split; otherwise it must carry the clean-chain proof.
        let dirty_base0 = dirty(base0.clone());
        let dirty_base1 = dirty(base1.clone());
        assert!(!text_mutation_incremental_ready(
            &[dirty_base0, dirty_base1, delta0.clone(), delta1.clone()],
            &active,
            None,
            Some("mutation"),
            1,
            2
        ));
        let dirty_single_base = dirty(at_birth(
            group_part("dirty-base", 0, 1, &["a", "b"], Some((1, 20))),
            1,
        ));
        assert!(text_mutation_incremental_ready(
            &[dirty_single_base.clone(), delta0.clone(), delta1.clone()],
            &active,
            None,
            Some("mutation"),
            1,
            2
        ));
        let clean_append =
            at_birth(group_part("append", 0, 1, &["c"], Some((21, 30))), 2);
        assert!(!text_mutation_incremental_ready(
            &[
                dirty_single_base,
                clean_append,
                dirty(at_birth(group_part("mut", 0, 1, &["d"], Some((31, 40))), 3))
            ],
            &active,
            None,
            Some("mutation"),
            1,
            3
        ));
        // Clean append groups may precede a mutation-backed delta group.
        let clean_append =
            at_birth(group_part("append", 0, 1, &["c"], Some((21, 30))), 2);
        let mutation_delta =
            dirty(at_birth(group_part("mut", 0, 1, &["d"], Some((31, 40))), 3));
        assert!(text_mutation_incremental_ready(
            &[base0.clone(), base1.clone(), clean_append, mutation_delta],
            &active,
            None,
            Some("mutation"),
            1,
            3
        ));

        // File sets must partition the active files without overlap.
        assert!(!text_mutation_incremental_ready(
            &mutation_groups,
            &strings(&["a", "b", "c", "d", "e"]),
            None,
            Some("mutation"),
            1,
            2
        ));
        let partial_delta = dirty(at_birth(
            group_part("partial", 0, 1, &["c"], Some((21, 30))),
            2,
        ));
        assert!(!text_mutation_incremental_ready(
            &[base0.clone(), base1.clone(), partial_delta],
            &active,
            None,
            Some("mutation"),
            1,
            2
        ));
        let overlap0 = dirty(at_birth(
            group_part("overlap", 0, 2, &["b", "c"], Some((21, 30))),
            2,
        ));
        let overlap1 = dirty(at_birth(
            group_part("overlap", 1, 2, &["b", "c"], Some((31, 40))),
            2,
        ));
        assert!(!text_mutation_incremental_ready(
            &[base0.clone(), base1.clone(), overlap0, overlap1],
            &strings(&["a", "b", "c"]),
            None,
            Some("mutation"),
            1,
            2
        ));

        // Mixed legacy and v2 groups work in both directions.
        let legacy_base = at_birth(legacy_split(&["a", "b"], true, 1), 1);
        assert!(text_mutation_incremental_ready(
            &[legacy_base, delta0.clone(), delta1.clone()],
            &active,
            None,
            Some("mutation"),
            1,
            2
        ));
        let legacy_delta = dirty(at_birth(legacy_split(&["c", "d"], false, 2), 2));
        assert!(text_mutation_incremental_ready(
            &[base0, base1, legacy_delta],
            &active,
            None,
            Some("mutation"),
            1,
            2
        ));
    }

    #[test]
    fn drift_threshold_sums_the_first_build_group() {
        // Legacy splits remain separate singleton groups, so the first split
        // is the base just as before.
        let mut legacy = vec![
            legacy_split(&["a"], true, 1),
            legacy_split(&["b"], true, 2),
            legacy_split(&["c"], true, 3),
        ];
        legacy[0].num_docs = 10;
        legacy[1].num_docs = 6;
        legacy[2].num_docs = 5;
        assert!(
            drift_exceeds_threshold(&legacy, 1.0),
            "delta 11 / base 10 = 1.1"
        );
        assert!(!drift_exceeds_threshold(&legacy, 1.2));

        // A multi-part base uses the sum over its parts, not only part 0.
        let mut base0 = at_birth(group_part("base", 0, 2, &["a"], Some((1, 10))), 1);
        base0.num_docs = 4;
        let mut base1 = at_birth(group_part("base", 1, 2, &["a"], Some((11, 20))), 1);
        base1.num_docs = 6;
        let mut delta = at_birth(group_part("delta", 0, 1, &["b"], Some((21, 30))), 2);
        delta.num_docs = 5;
        let grouped = vec![base0.clone(), base1.clone(), delta];
        assert!(
            drift_exceeds_threshold(&grouped, 0.4),
            "delta 5 / base (4 + 6) = 0.5"
        );
        assert!(
            !drift_exceeds_threshold(&grouped, 0.6),
            "using only part 0 would give 11 / 4 = 2.75 and exceed the threshold"
        );

        // A multi-part delta group contributes its total documents too.
        let mut delta0 = at_birth(group_part("delta", 0, 2, &["b"], Some((21, 25))), 2);
        delta0.num_docs = 3;
        let mut delta1 = at_birth(group_part("delta", 1, 2, &["b"], Some((26, 30))), 2);
        delta1.num_docs = 2;
        let grouped_multi_delta = vec![base0.clone(), base1.clone(), delta0, delta1];
        assert!(drift_exceeds_threshold(&grouped_multi_delta, 0.4));
        assert!(!drift_exceeds_threshold(&grouped_multi_delta, 0.6));

        // Mixed legacy base plus a v2 delta group.
        let mut legacy_base = legacy_split(&["a"], true, 1);
        legacy_base.num_docs = 10;
        let mut mixed_delta =
            at_birth(group_part("delta", 0, 1, &["b"], Some((1, 10))), 2);
        mixed_delta.num_docs = 8;
        let mixed = vec![legacy_base, mixed_delta];
        assert!(drift_exceeds_threshold(&mixed, 0.5));
        assert!(!drift_exceeds_threshold(&mixed, 0.9));

        // An empty base never triggers a rebuild.
        let mut empty_legacy = legacy_split(&["a"], false, 0);
        empty_legacy.num_docs = 0;
        assert!(!drift_exceeds_threshold(&[empty_legacy], 0.0));
        let empty_build = TextSplitEntry {
            build_id: "empty".to_string(),
            data_files: strings(&["a"]),
            ..Default::default()
        };
        assert!(!drift_exceeds_threshold(&[empty_build], 0.0));
        assert!(!drift_exceeds_threshold(&[], 0.0));

        // Malformed group metadata fails closed even when the document counts
        // alone would cross the threshold.
        let mut duplicate_part = base1.clone();
        duplicate_part.part_index = 0;
        duplicate_part.num_docs = 10;
        assert!(!drift_exceeds_threshold(&[base0, duplicate_part], 0.5));
    }

    #[test]
    fn legacy_split_json_defaults_build_group_fields() {
        let legacy: TextSplitEntry = serde_json::from_str(
            r#"{"split_id":"s","filename":"s.split","num_docs":1,"file_size":2,"format_version":1,"data_files":["a"],"cdc_visibility_complete":false}"#,
        )
        .unwrap();
        assert_eq!(legacy.build_id, "");
        assert_eq!(legacy.part_index, 0);
        assert_eq!(legacy.part_count, 1);
        assert_eq!(legacy.key_min, None);
        assert_eq!(legacy.key_max, None);
        assert!(text_index_only_cover(
            std::slice::from_ref(&legacy),
            &strings(&["a"]),
            None
        ));

        let default = TextSplitEntry::default();
        assert_eq!(default.part_count, 1);
        assert_eq!(default.part_index, 0);
        assert!(default.build_id.is_empty());
        assert!(default.key_min.is_none());
        assert!(default.key_max.is_none());

        // Legacy-shaped entries keep the old JSON shape: new fields are omitted
        // when they hold their defaults.
        let legacy_json = serde_json::to_value(&legacy).unwrap();
        assert!(legacy_json.get("build_id").is_none());
        assert!(legacy_json.get("part_index").is_none());
        assert!(legacy_json.get("part_count").is_none());
        assert!(legacy_json.get("key_min").is_none());
        assert!(legacy_json.get("key_max").is_none());

        // Non-default build-group fields round-trip through the catalog JSON.
        let grouped = at_birth(group_part("build", 1, 2, &["a", "b"], Some((11, 20))), 2);
        let grouped_json = serde_json::to_string(&grouped).unwrap();
        let parsed: TextSplitEntry = serde_json::from_str(&grouped_json).unwrap();
        assert_eq!(parsed, grouped);
        let grouped_value = serde_json::to_value(&grouped).unwrap();
        assert_eq!(grouped_value["build_id"], "build");
        assert_eq!(grouped_value["part_index"], 1);
        assert_eq!(grouped_value["part_count"], 2);
        assert_eq!(grouped_value["key_min"], 11);
        assert_eq!(grouped_value["key_max"], 20);
    }
}

#[cfg(test)]
mod compose_tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use object_store::ObjectStore;
    use object_store::ObjectStoreExt;
    use object_store::path::Path as ObjectPath;
    use tantivy::directory::OwnedBytes;
    use tantivy::merge_policy::NoMergePolicy;
    use tantivy::schema::TantivyDocument;
    use tantivy::{Index, Term};

    use super::*;
    use crate::config::TextIndexConfig;
    use crate::schema::TextSchema;
    use crate::search::{PreparedTextIndex, TextHit};

    fn text_config(tokenizer: &str, with_positions: bool) -> TextIndexConfig {
        TextIndexConfig {
            column_name: "body".to_string(),
            tokenizer: tokenizer.to_string(),
            with_positions,
            stored: false,
        }
    }

    fn default_config() -> TextIndexConfig {
        text_config("default", true)
    }

    /// Build one production-shaped split bundle through `TextSplitWriter`.
    async fn split_bundle(config: &TextIndexConfig, docs: &[(u64, &str)]) -> SplitBundle {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut writer = TextSplitWriter::new(
            config,
            DEFAULT_WRITER_MEMORY_BUDGET,
            TextSplitMode::StrictlyIncreasing,
        )
        .unwrap();
        for &(id, text) in docs {
            writer.add_document(id, text).unwrap();
        }
        let entry = writer.finish(&store, "idx/body").await.unwrap();
        let bytes = store
            .get(&ObjectPath::from(format!("idx/body/{}", entry.filename)))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec();
        SplitBundle::from_bytes(bytes).unwrap()
    }

    /// Build a bundle from a locally staged index with explicit commits and
    /// deletes.  `NoMergePolicy` keeps every commit in its own segment so
    /// multi-segment metadata and delete tombstones are exercised.
    fn staged_bundle(
        config: &TextIndexConfig,
        batches: &[&[(u64, &str)]],
        deletes: &[u64],
    ) -> SplitBundle {
        let dir = tempfile::tempdir().unwrap();
        let text_schema = TextSchema::build(config);
        let index = Index::create_in_dir(dir.path(), text_schema.schema.clone()).unwrap();
        register_tokenizers(&index);
        let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));
        for batch in batches {
            for &(id, text) in batch.iter() {
                let mut document = TantivyDocument::new();
                document.add_u64(text_schema.pk_field, id);
                document.add_text(text_schema.text_field, text);
                writer.add_document(document).unwrap();
            }
            writer.commit().unwrap();
        }
        for id in deletes {
            writer.delete_term(Term::from_field_u64(text_schema.pk_field, *id));
        }
        if !deletes.is_empty() {
            writer.commit().unwrap();
        }
        writer.wait_merging_threads().unwrap();
        let staged_meta = index.load_metas().unwrap();
        let num_docs = index.reader().unwrap().searcher().num_docs();
        drop(index);
        let files = collect_bundle_sources(dir.path())
            .unwrap()
            .into_iter()
            .map(|source| {
                let bytes = std::fs::read(&source.path).unwrap();
                (source.name, bytes)
            })
            .collect::<Vec<_>>();
        let bundle =
            SplitBundle::from_bytes(build_bundle(&files, num_docs).unwrap()).unwrap();
        assert_eq!(
            bundle
                .open_index()
                .unwrap()
                .load_metas()
                .unwrap()
                .segments
                .len(),
            staged_meta.segments.len()
        );
        bundle
    }

    fn bundle_files(bundle: &SplitBundle) -> Vec<(String, Vec<u8>)> {
        let mut files = bundle
            .inner
            .files
            .iter()
            .map(|(name, region)| {
                (
                    name.clone(),
                    bundle.inner.bytes.as_slice()[region.start..region.end].to_vec(),
                )
            })
            .collect::<Vec<_>>();
        files.sort_by(|left, right| left.0.cmp(&right.0));
        files
    }

    fn rebuild_bundle(files: Vec<(String, Vec<u8>)>, num_docs: u64) -> SplitBundle {
        SplitBundle::from_bytes(build_bundle(&files, num_docs).unwrap()).unwrap()
    }

    fn rewrite_meta(
        bundle: &SplitBundle,
        mutate: impl FnOnce(&mut serde_json::Value),
    ) -> SplitBundle {
        let mut mutate = Some(mutate);
        let files = bundle_files(bundle)
            .into_iter()
            .map(|(name, bytes)| {
                if name == "meta.json" {
                    let mut meta: serde_json::Value =
                        serde_json::from_slice(&bytes).unwrap();
                    if let Some(mutate) = mutate.take() {
                        mutate(&mut meta);
                    }
                    (name, serde_json::to_vec(&meta).unwrap())
                } else {
                    (name, bytes)
                }
            })
            .collect::<Vec<_>>();
        rebuild_bundle(files, bundle.num_docs())
    }

    fn assert_meta_rejected(
        base: &SplitBundle,
        label: &str,
        expected: &str,
        mutate: impl FnOnce(&mut serde_json::Value),
    ) {
        let malformed = rewrite_meta(base, mutate);
        let error = compose_split_index(&[malformed]).unwrap_err();
        assert!(
            matches!(&error, TextError::Invalid(_)),
            "{label}: expected TextError::Invalid, got {error}"
        );
        assert!(
            error.to_string().contains(expected),
            "{label}: expected {expected:?} in error: {error}"
        );
    }

    fn add_extra_file(bundle: &SplitBundle, name: &str, bytes: &[u8]) -> SplitBundle {
        let mut files = bundle_files(bundle);
        files.push((name.to_string(), bytes.to_vec()));
        files.sort_by(|left, right| left.0.cmp(&right.0));
        rebuild_bundle(files, bundle.num_docs())
    }

    fn rewrite_meta_bytes(bundle: &SplitBundle, bytes: &[u8]) -> SplitBundle {
        let files = bundle_files(bundle)
            .into_iter()
            .map(|(name, file_bytes)| {
                if name == "meta.json" {
                    (name, bytes.to_vec())
                } else {
                    (name, file_bytes)
                }
            })
            .collect::<Vec<_>>();
        rebuild_bundle(files, bundle.num_docs())
    }

    fn corrupt_bundle_file(bundle: &SplitBundle, name: &str) -> SplitBundle {
        let region = bundle
            .inner
            .files
            .get(name)
            .unwrap_or_else(|| panic!("bundle has no file {name}"));
        let mut bytes = bundle.as_bytes().to_vec();
        bytes[region.start] ^= 0xff;
        SplitBundle::from_bytes(bytes).unwrap()
    }

    /// A structurally impossible `SplitBundle` with no `meta.json`, used to
    /// exercise the defensive missing-metadata branch directly.
    fn bundle_without_meta() -> SplitBundle {
        SplitBundle {
            inner: Arc::new(BundleInner {
                bytes: OwnedBytes::new(Vec::new()),
                files: HashMap::new(),
                num_docs: 0,
                heap_payload_bytes: 0,
            }),
        }
    }

    /// Corpus with skewed per-split term frequencies and lengths.  Splits are
    /// built from consecutive chunks of four documents.
    fn parity_corpus() -> Vec<(u64, &'static str)> {
        vec![
            (1, "alpha"),
            (2, "alpha alpha"),
            (3, "alpha beta"),
            (4, "alpha beta gamma"),
            (5, "beta beta beta"),
            (6, "delta epsilon zeta eta theta iota kappa lambda mu"),
            (7, "gamma delta epsilon zeta eta theta"),
            (8, "alpha beta games"),
            (9, "alpha beta gamma delta"),
            (10, "alpha beta gamut"),
            (11, "beta gamma alpha"),
            (12, "alpha gamma beta beta"),
        ]
    }

    async fn parity_bundles(config: &TextIndexConfig) -> (Vec<SplitBundle>, SplitBundle) {
        let docs = parity_corpus();
        let mut bundles = Vec::new();
        for chunk in docs.chunks(4) {
            bundles.push(split_bundle(config, chunk).await);
        }
        let single = split_bundle(config, &docs).await;
        (bundles, single)
    }

    fn close(left: f32, right: f32) -> bool {
        (left - right).abs() <= 1e-5 * (1.0 + left.abs().max(right.abs()))
    }

    fn sorted_by_score(hits: &[TextHit]) -> Vec<TextHit> {
        let mut sorted = hits.to_vec();
        sorted.sort_by(|left, right| {
            right
                .score
                .partial_cmp(&left.score)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| left.id.cmp(&right.id))
        });
        sorted
    }

    /// Compare a composed ranking with the single-index baseline.
    ///
    /// Scores of equal documents may tie: Tantivy breaks score ties by doc
    /// address, which differs between one segment and several segments.  The
    /// comparison therefore canonicalizes ties by primary key and requires
    /// every id and its score to match; the raw output must still be ordered
    /// by descending score in both indexes.
    fn assert_same_ranking(label: &str, composed: &[TextHit], single: &[TextHit]) {
        for (name, hits) in [("composed", composed), ("single", single)] {
            assert!(
                hits.windows(2).all(|pair| pair[0].score >= pair[1].score),
                "{label}: {name} hits are not ordered by descending score: {hits:?}"
            );
        }
        let composed_ranked = sorted_by_score(composed);
        let single_ranked = sorted_by_score(single);
        assert_eq!(
            composed_ranked.len(),
            single_ranked.len(),
            "{label}: hit count differs: composed={composed:?} single={single:?}"
        );
        for (composed_hit, single_hit) in composed_ranked.iter().zip(&single_ranked) {
            assert_eq!(
                composed_hit.id, single_hit.id,
                "{label}: ranking differs: composed={composed:?} single={single:?}"
            );
            assert!(
                close(composed_hit.score, single_hit.score),
                "{label}: score for id {} differs: composed={} single={}",
                composed_hit.id,
                composed_hit.score,
                single_hit.score
            );
        }
    }

    #[tokio::test]
    async fn composed_index_matches_single_index_for_every_query_type() {
        let config = default_config();
        let (bundles, single_bundle) = parity_bundles(&config).await;
        let composed = compose_split_index_with_layout(&bundles).unwrap();
        assert_eq!(
            composed.segments_per_bundle,
            vec![1; bundles.len()],
            "each single-segment bundle must contribute exactly one segment"
        );
        let composed = PreparedTextIndex::open(&composed.index).unwrap();
        let single_index = single_bundle.open_index().unwrap();
        let single = PreparedTextIndex::open(&single_index).unwrap();

        assert_eq!(composed.num_segments(), bundles.len());
        assert_eq!(single.num_segments(), 1);

        let top_k = 32;
        for query in [
            "alpha beta",
            "alpha AND beta",
            "alpha OR gamma",
            "alpha^2 OR beta",
            "\"alpha beta\"",
            "\"alpha beta gam\"*",
        ] {
            let composed_hits = composed.search(query, top_k).unwrap();
            let single_hits = single.search(query, top_k).unwrap();
            assert!(!single_hits.is_empty(), "query {query:?} matched nothing");
            assert_same_ranking(query, &composed_hits, &single_hits);
        }

        // Tantivy's phrase-prefix syntax places `*` outside the closing quote;
        // it expands the final term, so `gamma`, `games` and `gamut` all
        // match.  A plain phrase for `gam` would match none of this corpus.
        let prefix_query = "\"alpha beta gam\"*";
        let prefix_hits = composed.search(prefix_query, top_k).unwrap();
        let mut prefix_ids = prefix_hits.iter().map(|hit| hit.id).collect::<Vec<_>>();
        prefix_ids.sort_unstable();
        assert_eq!(prefix_ids, vec![4, 8, 9, 10]);
        assert_same_ranking(
            prefix_query,
            &prefix_hits,
            &single.search(prefix_query, top_k).unwrap(),
        );
    }

    #[tokio::test]
    async fn composed_top_k_uses_shard_wide_ranking() {
        let config = default_config();
        let (bundles, single_bundle) = parity_bundles(&config).await;
        let composed_index = compose_split_index(&bundles).unwrap();
        let composed = PreparedTextIndex::open(&composed_index).unwrap();
        let single =
            PreparedTextIndex::open(&single_bundle.open_index().unwrap()).unwrap();

        let query = "beta";
        let full_single = single.search(query, 32).unwrap();
        assert!(full_single.len() > 3);
        assert!(
            full_single[2].score > full_single[3].score + 1e-4,
            "the corpus must have an unambiguous top-3 boundary: {full_single:?}"
        );
        let composed_top = composed.search(query, 3).unwrap();
        let single_top = single.search(query, 3).unwrap();
        assert_eq!(composed_top.len(), 3);
        assert_eq!(single_top.len(), 3);
        for (composed_hit, single_hit) in composed_top.iter().zip(&single_top) {
            assert_eq!(composed_hit.id, single_hit.id);
            assert!(close(composed_hit.score, single_hit.score));
        }
        // The shard-wide top-3 draws documents from all three splits.
        let chosen = composed_top.iter().map(|hit| hit.id).collect::<Vec<_>>();
        assert_eq!(chosen, vec![5, 12, 3], "unexpected shard-wide top-3");
    }

    #[tokio::test]
    async fn composed_statistics_are_shard_wide_not_per_split() {
        let config = default_config();
        let (bundles, single_bundle) = parity_bundles(&config).await;
        let composed_index = compose_split_index(&bundles).unwrap();
        let composed = PreparedTextIndex::open(&composed_index).unwrap();
        let single =
            PreparedTextIndex::open(&single_bundle.open_index().unwrap()).unwrap();

        let terms = vec!["alpha".to_string(), "beta".to_string(), "gamma".to_string()];
        let composed_stats = composed.collect_stats(&terms).unwrap();
        let single_stats = single.collect_stats(&terms).unwrap();
        assert_eq!(
            composed_stats, single_stats,
            "composed inclusive corpus statistics must equal the single index"
        );
        assert_eq!(composed_stats.num_docs, 12);
        assert_eq!(composed_stats.total_tokens, 43);
        assert_eq!(composed_stats.doc_freq.get("alpha"), Some(&9));
        assert_eq!(composed_stats.doc_freq.get("beta"), Some(&8));
        assert_eq!(composed_stats.doc_freq.get("gamma"), Some(&5));

        // Every split's local corpus differs from the shard-wide corpus
        // (different document counts, average field norm and term frequencies).
        for (bundle_index, bundle) in bundles.iter().enumerate() {
            let local_index = bundle.open_index().unwrap();
            let local = PreparedTextIndex::open(&local_index).unwrap();
            let local_stats = local.collect_stats(&terms).unwrap();
            assert_ne!(
                local_stats, composed_stats,
                "split {bundle_index} local statistics unexpectedly matched the shard"
            );
        }

        // BM25 scores use those shard-wide statistics.  Search each split
        // locally and verify that its local scores differ from the composed
        // shard scores, for both a plain term and a phrase-prefix query (whose
        // Tantivy weight reads the searcher and ignores an external provider).
        for query in ["beta", "\"alpha beta gam\"*"] {
            let expected = composed
                .search(query, 32)
                .unwrap()
                .into_iter()
                .map(|hit| (hit.id, hit.score))
                .collect::<HashMap<_, _>>();
            for (bundle_index, bundle) in bundles.iter().enumerate() {
                let local =
                    PreparedTextIndex::open(&bundle.open_index().unwrap()).unwrap();
                let local_hits = local.search(query, 32).unwrap();
                assert!(
                    !local_hits.is_empty(),
                    "query {query:?}: split {bundle_index} unexpectedly matched nothing"
                );
                assert!(
                    local_hits.iter().all(|hit| expected.contains_key(&hit.id)),
                    "query {query:?}: split {bundle_index} returned an id absent from the shard"
                );
                assert!(
                    local_hits
                        .iter()
                        .any(|hit| !close(hit.score, expected[&hit.id])),
                    "query {query:?}: split {bundle_index} local scores matched shard scores"
                );
            }
        }
    }

    #[tokio::test]
    async fn compose_rejects_incompatible_bundles_and_collisions() {
        let config = default_config();
        let base = split_bundle(&config, &[(1, "alpha beta")]).await;

        let error = compose_split_index(&[]).unwrap_err();
        assert!(matches!(error, TextError::Invalid(_)), "{error}");

        // Positions disabled changes the Tantivy schema.
        let no_positions_config = text_config("default", false);
        let no_positions = split_bundle(&no_positions_config, &[(2, "alpha beta")]).await;
        let error = compose_split_index(&[base.clone(), no_positions]).unwrap_err();
        assert!(matches!(&error, TextError::Invalid(_)), "{error}");
        assert!(error.to_string().contains("schema"), "{error}");

        // Same schema, different IndexSettings.
        let changed_settings = rewrite_meta(&base, |meta| {
            meta["index_settings"]["docstore_blocksize"] = serde_json::json!(32_768);
        });
        let error = compose_split_index(&[base.clone(), changed_settings]).unwrap_err();
        assert!(matches!(&error, TextError::Invalid(_)), "{error}");
        assert!(error.to_string().contains("index settings"), "{error}");

        // The same segment cannot be composed twice.
        let error = compose_split_index(&[base.clone(), base.clone()]).unwrap_err();
        assert!(matches!(&error, TextError::Invalid(_)), "{error}");
        assert!(error.to_string().contains("segment"), "{error}");

        // Distinct segments but a colliding non-meta file name (including
        // optional files that are not part of any segment) are rejected.
        let other = split_bundle(&config, &[(2, "alpha beta")]).await;
        let first_with_extra = add_extra_file(&base, "shared.extra", b"from-first");
        let second_with_extra = add_extra_file(&other, "shared.extra", b"from-second");
        let error =
            compose_split_index(&[first_with_extra, second_with_extra]).unwrap_err();
        assert!(matches!(&error, TextError::Invalid(_)), "{error}");
        let message = error.to_string();
        assert!(message.contains("shared.extra"), "{message}");
        assert!(message.contains("both"), "{message}");
    }

    #[tokio::test]
    async fn compose_preserves_multiple_segments_and_deletes() {
        let config = default_config();
        let multi = staged_bundle(
            &config,
            &[
                &[(1, "alpha beta"), (2, "alpha gamma")],
                &[(3, "alpha beta gamma")],
            ],
            &[1],
        );
        let clean = split_bundle(&config, &[(4, "alpha beta"), (5, "alpha delta")]).await;

        let multi_meta = multi.open_index().unwrap().load_metas().unwrap();
        let clean_meta = clean.open_index().unwrap().load_metas().unwrap();
        assert!(
            multi_meta.segments.len() >= 2,
            "the staged bundle must contain several segments"
        );
        assert!(
            multi_meta
                .segments
                .iter()
                .any(|segment| segment.has_deletes())
        );

        let composed =
            compose_split_index_with_layout(&[multi.clone(), clean.clone()]).unwrap();
        assert_eq!(
            composed.segments_per_bundle,
            vec![multi_meta.segments.len(), clean_meta.segments.len()],
            "layout must report each bundle's segment count in input order"
        );
        let composed_index = composed.index;
        assert!(
            composed_index
                .writer::<TantivyDocument>(15_000_000)
                .is_err(),
            "the composed index must be read-only"
        );
        let composed_meta = composed_index.load_metas().unwrap();
        let expected_segment_ids = multi_meta
            .segments
            .iter()
            .chain(clean_meta.segments.iter())
            .map(|segment| segment.id())
            .collect::<Vec<_>>();
        let actual_segment_ids = composed_meta
            .segments
            .iter()
            .map(|segment| segment.id())
            .collect::<Vec<_>>();
        assert_eq!(actual_segment_ids, expected_segment_ids);
        assert!(
            composed_meta
                .segments
                .iter()
                .any(|segment| segment.has_deletes())
        );
        assert_eq!(
            composed_meta.opstamp,
            multi_meta.opstamp.max(clean_meta.opstamp)
        );
        assert_eq!(composed_meta.payload, None);
        assert_eq!(composed_meta.schema, multi_meta.schema);
        assert_eq!(composed_meta.index_settings, multi_meta.index_settings);

        let prepared = PreparedTextIndex::open(&composed_index).unwrap();
        assert_eq!(prepared.num_segments(), expected_segment_ids.len());
        let mut ids = prepared
            .search("alpha", 32)
            .unwrap()
            .into_iter()
            .map(|hit| hit.id)
            .collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, vec![2, 3, 4, 5], "deleted id 1 must stay hidden");
        let mut phrase_ids = prepared
            .search("\"alpha beta\"", 32)
            .unwrap()
            .into_iter()
            .map(|hit| hit.id)
            .collect::<Vec<_>>();
        phrase_ids.sort_unstable();
        assert_eq!(phrase_ids, vec![3, 4]);

        let terms = vec![
            "alpha".to_string(),
            "beta".to_string(),
            "gamma".to_string(),
            "delta".to_string(),
        ];
        // Deleted doc 1 (in the multi-segment bundle's first segment) must be
        // excluded by the alive bitset before the predicate runs.
        let (live_docs, live_tokens) =
            prepared.live_token_base_with_segment(&|_, _| true).unwrap();
        assert_eq!((live_docs, live_tokens), (4, 9));
        let live_doc_freq = prepared
            .live_doc_freqs_with_segment(&terms, &|_, _| true)
            .unwrap();
        assert_eq!(live_doc_freq.get("alpha"), Some(&4));
        assert_eq!(live_doc_freq.get("beta"), Some(&2));
        assert_eq!(live_doc_freq.get("gamma"), Some(&2));
        assert_eq!(live_doc_freq.get("delta"), Some(&1));
        // Segment ordinal 0 is the first segment of `multi`: doc 1 was deleted
        // and doc 2 ("alpha gamma") is the only live document in it.
        assert_eq!(
            prepared
                .live_token_base_with_segment(&|segment, _| segment == 0)
                .unwrap(),
            (1, 2)
        );
        assert_eq!(
            prepared
                .live_doc_freqs_with_segment(&terms, &|segment, _| segment == 0)
                .unwrap(),
            HashMap::from([("alpha".to_string(), 1), ("gamma".to_string(), 1)])
        );
    }

    #[tokio::test]
    async fn composed_directory_verifies_bundled_files_lazily() {
        let config = default_config();
        let bundle = split_bundle(&config, &[(1, "alpha beta gamma")]).await;
        let term_start = bundle
            .inner
            .files
            .iter()
            .find_map(|(name, region)| name.ends_with(".term").then_some(region.start))
            .expect("a split bundle contains a term dictionary");
        let mut corrupted = bundle.as_bytes().to_vec();
        // Flip a byte in the term dictionary payload without updating the
        // bundle footer CRC: only the composed directory's lazy per-file
        // verification can catch it.
        corrupted[term_start] ^= 0xff;
        let corrupted = SplitBundle::from_bytes(corrupted).unwrap();

        // Metadata-only composition and index open succeed; file verification
        // happens on first read.
        let composed = compose_split_index(std::slice::from_ref(&corrupted)).unwrap();
        let error = PreparedTextIndex::open(&composed)
            .err()
            .expect("a corrupted term dictionary must fail on first open");
        assert!(
            error.to_string().contains("checksum"),
            "the composed directory must reject a corrupted bundled file: {error}"
        );
    }

    #[tokio::test]
    async fn compose_accepts_empty_and_single_bundles() {
        let config = default_config();
        let empty = split_bundle(&config, &[]).await;
        let one = split_bundle(&config, &[(1, "alpha beta")]).await;
        let empty_meta = empty.open_index().unwrap().load_metas().unwrap();
        let empty_only =
            compose_split_index_with_layout(std::slice::from_ref(&empty)).unwrap();
        assert_eq!(
            empty_only.segments_per_bundle,
            vec![empty_meta.segments.len()]
        );
        let prepared_empty = PreparedTextIndex::open(&empty_only.index).unwrap();
        assert!(prepared_empty.search("alpha", 10).unwrap().is_empty());

        let composed = compose_split_index_with_layout(&[empty, one]).unwrap();
        assert_eq!(
            composed.segments_per_bundle,
            vec![empty_meta.segments.len(), 1],
            "layout must report the empty bundle's segment count and the single segment"
        );
        assert_eq!(
            composed.segments_per_bundle.iter().sum::<usize>(),
            composed.index.load_metas().unwrap().segments.len()
        );
        let prepared = PreparedTextIndex::open(&composed.index).unwrap();
        let hits = prepared.search("alpha", 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id, 1);

        let single = split_bundle(&config, &[(2, "beta gamma")]).await;
        let single_meta = single.open_index().unwrap().load_metas().unwrap();
        let composed =
            compose_split_index_with_layout(std::slice::from_ref(&single)).unwrap();
        assert_eq!(
            composed.segments_per_bundle,
            vec![single_meta.segments.len()]
        );
        let prepared = PreparedTextIndex::open(&composed.index).unwrap();
        assert_eq!(prepared.num_segments(), 1);
        assert_eq!(prepared.search("gamma", 10).unwrap()[0].id, 2);
    }

    #[tokio::test]
    async fn compose_synthesizes_combined_meta_with_max_opstamp_and_no_payload() {
        let config = default_config();
        let first = split_bundle(&config, &[(1, "alpha")]).await;
        let second = split_bundle(&config, &[(2, "beta")]).await;
        // The first meta carries a payload and a lower opstamp; the second has
        // the highest opstamp.  The combined meta must keep the first bundle's
        // template, use max(opstamp) and drop the payload.
        let first = rewrite_meta(&first, |meta| {
            meta["opstamp"] = serde_json::json!(3u64);
            meta["payload"] = serde_json::json!("first commit payload");
        });
        let second = rewrite_meta(&second, |meta| {
            meta["opstamp"] = serde_json::json!(9u64);
        });
        let composed = compose_split_index_with_layout(&[first, second]).unwrap();
        assert_eq!(composed.segments_per_bundle, vec![1, 1]);
        let meta = composed.index.load_metas().unwrap();
        assert_eq!(meta.opstamp, 9);
        assert_eq!(meta.payload, None);
        assert_eq!(meta.segments.len(), 2);

        let prepared = PreparedTextIndex::open(&composed.index).unwrap();
        let mut ids = prepared
            .search("alpha OR beta", 10)
            .unwrap()
            .into_iter()
            .map(|hit| hit.id)
            .collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2]);
    }

    #[tokio::test]
    async fn compose_rejects_missing_or_malformed_meta_and_duplicate_segments() {
        let config = default_config();
        let base = split_bundle(&config, &[(1, "alpha beta")]).await;

        // A bundle without meta.json is rejected by the direct metadata reader.
        let error = compose_split_index(&[bundle_without_meta()]).unwrap_err();
        assert!(matches!(&error, TextError::Invalid(_)), "{error}");
        assert!(error.to_string().contains("missing meta.json"), "{error}");

        // Invalid JSON and non-object metadata are rejected.
        for (label, expected, bytes) in [
            (
                "invalid json",
                "malformed meta.json",
                b"not meta json".as_slice(),
            ),
            ("non-object", "JSON object", b"[]".as_slice()),
        ] {
            let bad = rewrite_meta_bytes(&base, bytes);
            let error = compose_split_index(&[bad]).unwrap_err();
            assert!(
                matches!(&error, TextError::Invalid(_)),
                "{label}: expected TextError::Invalid, got {error}"
            );
            assert!(
                error.to_string().contains(expected),
                "{label}: expected {expected:?} in error: {error}"
            );
        }

        // A meta.json whose CRC does not match is rejected before parsing.
        let corrupt_meta = corrupt_bundle_file(&base, "meta.json");
        let error = compose_split_index(&[corrupt_meta]).unwrap_err();
        assert!(matches!(&error, TextError::Invalid(_)), "{error}");
        assert!(error.to_string().contains("checksum"), "{error}");

        // Required metadata fields and segment entries are validated.
        assert_meta_rejected(&base, "missing schema", "missing schema", |meta| {
            meta.as_object_mut().unwrap().remove("schema");
        });
        assert_meta_rejected(&base, "missing segments", "missing segments", |meta| {
            meta.as_object_mut().unwrap().remove("segments");
        });
        assert_meta_rejected(&base, "missing opstamp", "opstamp", |meta| {
            meta.as_object_mut().unwrap().remove("opstamp");
        });
        assert_meta_rejected(&base, "non-array segments", "segments", |meta| {
            meta["segments"] = serde_json::json!({});
        });
        assert_meta_rejected(&base, "invalid segment id", "segment_id", |meta| {
            meta["segments"][0]["segment_id"] = serde_json::json!("not-a-uuid");
        });
        assert_meta_rejected(&base, "missing segment id", "segment_id", |meta| {
            meta["segments"][0] = serde_json::json!({"max_doc": 1});
        });
        assert_meta_rejected(&base, "invalid schema", "invalid schema", |meta| {
            meta["schema"] = serde_json::json!("not a schema");
        });
        assert_meta_rejected(&base, "invalid index settings", "index settings", |meta| {
            meta["index_settings"] = serde_json::json!("not settings");
        });

        // Duplicate segment ids across distinct bundles are rejected.
        let base_meta: serde_json::Value =
            serde_json::from_slice(base.meta_json_bytes().unwrap()).unwrap();
        let base_segment_id = base_meta["segments"][0]["segment_id"]
            .as_str()
            .unwrap()
            .to_string();
        let other = split_bundle(&config, &[(2, "alpha beta")]).await;
        let duplicate_segment = rewrite_meta(&other, |meta| {
            meta["segments"][0]["segment_id"] =
                serde_json::Value::String(base_segment_id.clone());
        });
        let error = compose_split_index(&[base, duplicate_segment]).unwrap_err();
        assert!(matches!(&error, TextError::Invalid(_)), "{error}");
        assert!(
            error.to_string().contains("duplicate segment id"),
            "{error}"
        );
    }
}
