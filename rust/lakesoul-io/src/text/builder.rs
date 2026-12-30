// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Shard text index builder.
//!
//! Reads a shard's data files through the shared framework reader and writes
//! one or more immutable Tantivy splits per build.  Ordered streaming builds
//! rotate parts by a target bundle size and publish them as one build group;
//! unordered fallback and CDC delta builds stay single-split.  Splits are
//! immutable and additive: a rebuild from the shard's full file list produces
//! the replacement generation, an incremental build appends a split for the
//! newly written files.

use futures::StreamExt;
use futures::future::LocalBoxFuture;
use lakesoul_common::misc::SecretMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use lakesoul_common::IndexKind;
use lakesoul_text::{
    DEFAULT_WRITER_MEMORY_BUDGET, TextError, TextIndexConfig, TextSplitEntry,
    TextSplitMode, TextSplitWriter, splits_form_clean_chain,
    text_mutation_incremental_ready, write_split,
};
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;
use rootcause::report;
use tracing::{info, warn};

use crate::Result;
use crate::index::commit::ResolvedIndex;
use crate::index::prefix::shard_index_prefix;
use crate::index::reader::{read_shard_batches_with_cdc, stream_shard_batches_with_cdc};
use crate::text::reader::{collect_pk_ids, collect_text_documents};
use crate::text::search::{CachedTextShard, open_cached_shard};
use crate::vector::reader::filter_cdc_delete_rows;

/// Splits produced by a build, for the caller to commit.
#[derive(Debug, Clone)]
pub struct TextBuildOutcome {
    pub index_prefix: String,
    /// Serialized [`TextIndexConfig`], stored as the catalog header.
    pub header: Vec<u8>,
    /// New splits only: the ordered parts of a build group, the delta split of
    /// an incremental build, or the replacement splits of a rebuild.
    pub new_splits: Vec<TextSplitEntry>,
    /// Primary keys whose older indexed copies must be invalidated by the
    /// commit mutation chain.  For a CDC delta this includes delete tombstones
    /// and rows whose text is empty; for a non-CDC overlapping delta it is
    /// every primary key in the delta (a superset of the keys that actually
    /// exist in earlier splits).  Empty for full rebuilds and append-only
    /// clean-chain deltas.
    pub mutation_keys: Vec<u64>,
}

impl TextBuildOutcome {
    /// Serialize the new splits into the catalog segment payload.
    pub fn segments_json(&self) -> Result<serde_json::Value> {
        serde_json::to_value(&self.new_splits)
            .map_err(|error| report!("failed to serialize text index splits: {}", error))
    }
}

/// Default target bundle size of one immutable text split.
const DEFAULT_SPLIT_TARGET_BYTES: u64 = 64 * 1024 * 1024;
/// Environment variable overriding the target size of one immutable split.
const ENV_TEXT_SPLIT_TARGET_BYTES: &str = "LAKESOUL_TEXT_SPLIT_TARGET_BYTES";
/// The initial raw-text budget is this percentage of the target.  Raw text is
/// normally larger than the finished bundle, and every finished split
/// recalibrates the next budget from the observed ratio.
const INITIAL_RAW_BUDGET_PERCENT: u64 = 150;
/// Upper bound of a recalibrated raw budget, as a multiple of the target.
const MAX_RAW_BUDGET_MULTIPLIER: u64 = 4;
/// A finished split larger than this multiple of the target is logged; the
/// next split's budget is lowered by the normal recalibration.
const LARGE_SPLIT_MULTIPLIER: u64 = 2;

/// Parse a byte size such as `67108864`, `64MiB` or `64m`.
fn parse_byte_size(raw: &str) -> Option<u64> {
    let text = raw.trim();
    if text.is_empty() {
        return None;
    }
    let digits_len = text
        .find(|character: char| !character.is_ascii_digit())
        .unwrap_or(text.len());
    if digits_len == 0 {
        return None;
    }
    let amount: u64 = text[..digits_len].parse().ok()?;
    let unit = text[digits_len..].trim().to_ascii_lowercase();
    let multiplier: u64 = match unit.as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        "g" | "gb" | "gib" => 1024 * 1024 * 1024,
        _ => return None,
    };
    amount.checked_mul(multiplier)
}

/// Create the strictly increasing split writer shared by every build path.
fn new_strict_split_writer(config: &TextIndexConfig) -> Result<TextSplitWriter> {
    TextSplitWriter::new(
        config,
        DEFAULT_WRITER_MEMORY_BUDGET,
        TextSplitMode::StrictlyIncreasing,
    )
    .map_err(|error| report!("failed to create text split writer: {error}"))
}

/// Best-effort removal of split bundles uploaded earlier in an aborted build.
///
/// A failed ordered attempt falls back to a fresh single-split build; leaving
/// the already uploaded parts behind would keep orphan `.split` objects until
/// the GC grace window expires.
async fn delete_uploaded_splits(
    store: &Arc<dyn ObjectStore>,
    index_prefix: &str,
    splits: &[TextSplitEntry],
) {
    for split in splits {
        let object_path = ObjectPath::from(format!(
            "{}/{}",
            index_prefix.trim_end_matches('/'),
            split.filename
        ));
        if let Err(error) = store.delete(&object_path).await {
            warn!(
                index_prefix,
                split_id = %split.split_id,
                filename = %split.filename,
                "failed to delete uploaded text split after an aborted build: {error}"
            );
        }
    }
}

/// Write the build-group fields shared by every split of one build.
///
/// `keep_key_bounds` is false for unordered fallback builds, CDC deltas and
/// empty splits: those do not have ordered indexed key bounds.
fn stamp_build_group(
    splits: &mut [TextSplitEntry],
    build_id: &str,
    keep_key_bounds: bool,
) {
    let part_count = splits.len() as u32;
    for (part_index, split) in splits.iter_mut().enumerate() {
        split.build_id = build_id.to_string();
        split.part_index = part_index as u32;
        split.part_count = part_count;
        if !keep_key_bounds {
            split.key_min = None;
            split.key_max = None;
        }
    }
}

/// Result of one attempt at the streaming, ordered build path.
enum StreamingAttempt {
    /// One or more splits were built and uploaded.
    Built(Vec<TextSplitEntry>),
    /// The input contained no indexable document.
    Empty,
    /// A primary key was not strictly greater than the previous one; the
    /// caller must rebuild through the general upsert path.
    NotSorted,
}

/// Ordered documents and all raw primary keys, read in a single pass.
type ReadDocuments = (Vec<(u64, String)>, Vec<u64>);

/// Builds text index splits from a shard's data files.
pub struct TextShardIndexBuilder {
    store: Arc<dyn ObjectStore>,
    config: TextIndexConfig,
    file_paths: Vec<String>,
    pk_column: String,
    object_store_options: SecretMap,
    default_fs: Option<String>,
    base: Option<ResolvedIndex>,
    /// CDC change column.  For a full rebuild rows are read through the
    /// CDC-aware merge-on-read path with delete tombstones filtered, and the
    /// produced split records `cdc_visibility_complete = true`.  For a delta
    /// build the raw events are read with tombstones preserved as mutation
    /// keys and the split records `cdc_delta = true`.
    cdc_column: Option<String>,
    /// Set by a maintenance heartbeat when its claim is lost; the build checks
    /// it between batches so a superseded worker stops instead of publishing.
    cancelled: Option<Arc<AtomicBool>>,
    /// Target size of one immutable split for ordered streaming builds.  `None`
    /// reads `LAKESOUL_TEXT_SPLIT_TARGET_BYTES`, defaulting to 64 MiB; `0`
    /// disables multi-split rotation.
    split_target_bytes: Option<u64>,
}

impl TextShardIndexBuilder {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        config: TextIndexConfig,
        file_paths: Vec<String>,
        pk_column: String,
        object_store_options: SecretMap,
        default_fs: Option<String>,
    ) -> Self {
        Self {
            store,
            config,
            file_paths,
            pk_column,
            object_store_options,
            default_fs,
            base: None,
            cdc_column: None,
            cancelled: None,
            split_target_bytes: None,
        }
    }

    /// Stop the build promptly when `cancelled` becomes true.
    pub fn with_cancellation(mut self, cancelled: Arc<AtomicBool>) -> Self {
        self.cancelled = Some(cancelled);
        self
    }

    /// Override the target bundle size of one split for ordered builds.
    ///
    /// `0` disables multi-split rotation.  Without this override the build
    /// reads `LAKESOUL_TEXT_SPLIT_TARGET_BYTES` (plain bytes or a
    /// `KiB`/`MiB`/`GiB` suffix), defaulting to 64 MiB.
    pub fn with_split_target_bytes(mut self, bytes: u64) -> Self {
        self.split_target_bytes = Some(bytes);
        self
    }

    /// Effective split target for this build.
    fn resolve_split_target_bytes(&self) -> u64 {
        if let Some(bytes) = self.split_target_bytes {
            return bytes;
        }
        match std::env::var(ENV_TEXT_SPLIT_TARGET_BYTES) {
            Ok(raw) => match parse_byte_size(&raw) {
                Some(bytes) => bytes,
                None => {
                    warn!(
                        value = %raw,
                        "invalid LAKESOUL_TEXT_SPLIT_TARGET_BYTES; using the default 64MiB"
                    );
                    DEFAULT_SPLIT_TARGET_BYTES
                }
            },
            Err(_) => DEFAULT_SPLIT_TARGET_BYTES,
        }
    }

    fn ensure_not_cancelled(&self) -> Result<()> {
        if self
            .cancelled
            .as_ref()
            .is_some_and(|cancelled| cancelled.load(Ordering::SeqCst))
        {
            return Err(report!(
                "text index build cancelled: the maintenance claim lease was lost"
            ));
        }
        Ok(())
    }

    /// Run an incremental build on top of the resolved base commit.
    pub fn with_base(mut self, base: ResolvedIndex) -> Self {
        self.base = Some(base);
        self
    }

    /// Enable CDC semantics.  Without [`Self::with_base`] this builds a full
    /// CDC-visible snapshot over the complete active file set and marks the
    /// split `cdc_visibility_complete`.  With [`Self::with_base`] this reads
    /// raw CDC delta events, returns every touched primary key as a mutation
    /// key and marks the new split `cdc_delta`; stale copies in earlier splits
    /// are hidden by the commit mutation chain.
    pub fn with_cdc_column(mut self, cdc_column: impl Into<String>) -> Self {
        let column = cdc_column.into();
        let column = column.trim();
        self.cdc_column = (!column.is_empty()).then(|| column.to_string());
        self
    }

    /// Index prefix of this shard.
    pub fn index_prefix(&self) -> String {
        self.base
            .as_ref()
            .map(|base| base.index_prefix.clone())
            .unwrap_or_else(|| {
                shard_index_prefix(
                    &self.file_paths,
                    IndexKind::Text,
                    &self.config.column_name,
                )
            })
    }

    /// Read the shard files and build one or more splits from the current rows.
    ///
    /// The caller decides the file set: all active files for a fresh build
    /// or a rebuild, only the newly written files for an incremental build.
    pub fn build(self) -> LocalBoxFuture<'static, Result<TextBuildOutcome>> {
        let future: LocalBoxFuture<'static, Result<TextBuildOutcome>> =
            Box::pin(Self::build_impl(self));
        future
    }

    async fn build_impl(self) -> Result<TextBuildOutcome> {
        self.ensure_not_cancelled()?;
        let build_id = uuid::Uuid::new_v4().simple().to_string();
        if self.base.is_some() && self.cdc_column.is_some() {
            return self.build_cdc_delta(&build_id).await;
        }
        let index_prefix = self.index_prefix();
        let header = serde_json::to_vec(&self.config).map_err(|error| {
            report!("failed to serialize text index config: {}", error)
        })?;

        info!(
            index_prefix,
            column = %self.config.column_name,
            files = self.file_paths.len(),
            "building text index split"
        );
        // The index-only fast path trusts a multi-split commit only when every
        // split carries the append-only proof.  A rebuild can establish it by
        // itself (strictly increasing, unique current rows from merge-on-read).
        // A delta can only extend it when the previous chain is clean and the
        // new files do not touch any key already in the earlier splits.  CDC
        // full rebuilds never qualify (deletes and old versions are not
        // retractable by appending a split), and CDC deltas take
        // `build_cdc_delta`, which relies on the mutation chain instead.
        let cdc_mode = self.cdc_column.is_some();
        let mut clean_chain = !cdc_mode
            && match &self.base {
                None => true,
                Some(base) => base
                    .segments_as::<TextSplitEntry>()
                    .is_ok_and(|splits| splits_form_clean_chain(&splits)),
            };
        // A non-CDC overlapping delta may start or extend a mutation chain
        // only when the base commit is dead-document-free (a clean chain or a
        // single trusted snapshot) or already carries a valid mutation chain.
        // Appending mutation keys to a legacy overlapping chain without a
        // sidecar would let the new proof trust those older stale documents.
        let base_allows_mutation = match &self.base {
            Some(base) => match base.segments_as::<TextSplitEntry>() {
                Ok(splits) if base.mutation_head.is_some() => {
                    // Every part of a multi-split build group records the same
                    // complete data-file set; pass the deduplicated union as
                    // active files so the group-aware proof does not reject
                    // the repeated file names.
                    let mut seen = std::collections::HashSet::new();
                    let covered: Vec<String> = splits
                        .iter()
                        .flat_map(|split| split.data_files.iter())
                        .filter(|file| seen.insert(file.as_str()))
                        .cloned()
                        .collect();
                    text_mutation_incremental_ready(
                        &splits,
                        &covered,
                        None,
                        base.mutation_head.as_deref(),
                        base.mutation_records,
                        base.version,
                    )
                }
                Ok(splits) => splits_form_clean_chain(&splits) || splits.len() == 1,
                Err(_) => false,
            },
            _ => false,
        };
        let mut base_membership: Option<Arc<CachedTextShard>> = None;
        if clean_chain && let Some(base) = &self.base {
            match open_cached_shard(&self.store, base).await {
                Ok(shard) => base_membership = Some(shard),
                Err(error) => {
                    warn!(
                        index_prefix = %base.index_prefix,
                        "cannot open base text shard to verify an append-only delta; \
                         keeping the clean-chain proof off: {error}"
                    );
                    clean_chain = false;
                }
            }
        }
        let mut delta_keys: Vec<u64> = Vec::new();
        let (mut splits, ordered_build) = match self
            .build_sorted_streaming(
                &index_prefix,
                base_membership.as_deref(),
                &mut clean_chain,
                &mut delta_keys,
            )
            .await?
        {
            StreamingAttempt::Built(splits) => (splits, true),
            StreamingAttempt::Empty => {
                match self.build_empty_split(&index_prefix).await? {
                    Some(split) => (vec![split], false),
                    None => {
                        return Ok(TextBuildOutcome {
                            index_prefix,
                            header,
                            new_splits: Vec::new(),
                            mutation_keys: Vec::new(),
                        });
                    }
                }
            }
            StreamingAttempt::NotSorted => {
                // The general upsert build does not prove that earlier splits
                // hold no overlapping keys.
                self.ensure_not_cancelled()?;
                clean_chain = false;
                warn!(
                    index_prefix,
                    "text index input is not strictly ordered by primary key; \
                     falling back to the upsert build path"
                );
                let (documents, documents_keys) = self.read_documents().await?;
                self.ensure_not_cancelled()?;
                delta_keys = documents_keys;
                let split = if documents.is_empty() {
                    match self.build_empty_split(&index_prefix).await? {
                        Some(split) => split,
                        None => {
                            return Ok(TextBuildOutcome {
                                index_prefix,
                                header,
                                new_splits: Vec::new(),
                                mutation_keys: Vec::new(),
                            });
                        }
                    }
                } else {
                    write_split(
                        &self.store,
                        &index_prefix,
                        &self.config,
                        &documents,
                        DEFAULT_WRITER_MEMORY_BUDGET,
                    )
                    .await
                    .map_err(|error| {
                        report!(
                            "failed to write text index split at '{index_prefix}': {error}"
                        )
                    })?
                };
                (vec![split], false)
            }
        };
        // A non-CDC delta that failed the clean-chain proof (an existing key
        // was touched, the input was unordered, or the previous chain was
        // already mutation-backed) publishes mutation keys for every primary
        // key in the delta, including rows whose text became empty and
        // therefore produced no document.  The commit records those keys in
        // the mutation chain, and the query collector hides older copies
        // before top-k, mirroring the CDC path for plain upsert tables.
        // Every primary key of a non-CDC delta was collected during the
        // single streaming read above (including rows whose text is empty),
        // so no second reader pass is needed to build the mutation chain.
        let mutation_keys =
            if !cdc_mode && self.base.is_some() && !clean_chain && base_allows_mutation {
                delta_keys
            } else {
                Vec::new()
            };
        // A cancellation that arrived while a split was being uploaded must
        // not leave its objects behind.  An aborted streaming attempt already
        // cleaned up the parts it finished before returning.
        if let Err(error) = self.ensure_not_cancelled() {
            delete_uploaded_splits(&self.store, &index_prefix, &splits).await;
            return Err(error);
        }
        // Coverage bookkeeping: every part of the build indexes exactly these
        // data files, and all parts share one build group.
        stamp_build_group(&mut splits, &build_id, ordered_build);
        let mut total_docs = 0u64;
        let mut total_bytes = 0u64;
        for split in &mut splits {
            split.data_files = self.file_paths.clone();
            split.cdc_visibility_complete = self.cdc_column.is_some();
            split.cdc_delta = false;
            split.cdc_change_column = self.cdc_column.clone();
            split.clean_chain = clean_chain;
            total_docs += split.num_docs;
            total_bytes += split.file_size;
        }
        info!(
            index_prefix,
            splits = splits.len(),
            docs = total_docs,
            bytes = total_bytes,
            mutation_keys = mutation_keys.len(),
            "text index splits built"
        );
        Ok(TextBuildOutcome {
            index_prefix,
            header,
            new_splits: splits,
            mutation_keys,
        })
    }

    /// Build a CDC delta split from raw events and collect every touched key.
    ///
    /// Raw events (including delete tombstones) are read with merge-on-read
    /// applied.  Every non-null primary key becomes a mutation key, so old
    /// copies of deleted, updated, or emptied rows are masked across all
    /// earlier splits.  Documents are built only from rows that survive CDC
    /// delete filtering.  Delete-only or empty-text deltas still publish an
    /// empty split so the commit's file coverage stays exact.
    async fn build_cdc_delta(self, build_id: &str) -> Result<TextBuildOutcome> {
        self.ensure_not_cancelled()?;
        let index_prefix = self.index_prefix();
        let header = serde_json::to_vec(&self.config).map_err(|error| {
            report!("failed to serialize text index config: {}", error)
        })?;
        let cdc_column = self
            .cdc_column
            .clone()
            .ok_or_else(|| report!("CDC text delta build requires a change column"))?;
        info!(
            index_prefix,
            column = %self.config.column_name,
            files = self.file_paths.len(),
            "building CDC delta text index split"
        );
        // Stream CDC batches instead of materialising the entire delta.  The
        // mutation key set and documents still accumulate for the split, but
        // the reader's merge-on-read batches no longer do.
        let mut stream = Box::pin(stream_shard_batches_with_cdc(
            self.file_paths.clone(),
            vec![self.pk_column.clone()],
            vec![self.config.column_name.clone()],
            self.object_store_options.clone().into(),
            self.default_fs.clone(),
            Some(cdc_column.clone()),
            false,
        ));
        let mut mutation_keys = std::collections::BTreeSet::new();
        let mut documents: Vec<(u64, String)> = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            self.ensure_not_cancelled()?;
            // Source keys come from every source row (delete tombstones
            // included) so they mask older indexed copies.
            mutation_keys.extend(collect_pk_ids(&batch, &self.pk_column).map_err(
                |error| report!("failed to extract CDC delta primary keys: {error}"),
            )?);
            let visible = filter_cdc_delete_rows(&batch, &cdc_column)?;
            documents.extend(collect_text_documents(
                &visible,
                &self.pk_column,
                &self.config.column_name,
            )?);
        }
        let split = if documents.is_empty() {
            match self.build_empty_split(&index_prefix).await? {
                Some(split) => split,
                None => {
                    return Ok(TextBuildOutcome {
                        index_prefix,
                        header,
                        new_splits: Vec::new(),
                        mutation_keys: mutation_keys.into_iter().collect(),
                    });
                }
            }
        } else {
            write_split(
                &self.store,
                &index_prefix,
                &self.config,
                &documents,
                DEFAULT_WRITER_MEMORY_BUDGET,
            )
            .await
            .map_err(|error| {
                report!(
                    "failed to write CDC delta text index split at '{index_prefix}': {error}"
                )
            })?
        };
        // A CDC delta is always a singleton build group: its rows may be out
        // of order and include delete tombstones, so it has no ordered indexed
        // key bounds.
        let mut splits = vec![split];
        stamp_build_group(&mut splits, build_id, false);
        let part_count = splits.len();
        let split = &mut splits[0];
        split.data_files = self.file_paths.clone();
        split.cdc_visibility_complete = false;
        split.cdc_delta = true;
        split.cdc_change_column = Some(cdc_column);
        split.clean_chain = false;
        if let Err(error) = self.ensure_not_cancelled() {
            delete_uploaded_splits(&self.store, &index_prefix, &splits).await;
            return Err(error);
        }
        info!(
            index_prefix,
            splits = part_count,
            docs = split.num_docs,
            bytes = split.file_size,
            mutation_keys = mutation_keys.len(),
            "CDC delta text index split built"
        );
        Ok(TextBuildOutcome {
            index_prefix,
            header,
            new_splits: splits,
            mutation_keys: mutation_keys.into_iter().collect(),
        })
    }

    /// Publish an empty split for a build whose visible rows have no
    /// indexable text.
    ///
    /// The split still records the complete active file set, so exact-cover
    /// checks stop treating the shard as pending and the fast path can answer
    /// with an empty result.  This applies to CDC snapshots/deltas and to
    /// non-CDC append-only deltas or full rebuilds: without a split, an
    /// all-empty-text write would leave the target permanently pending even
    /// though no documents can ever be indexed.  A CDC delta's raw keys are
    /// recorded in the mutation chain separately, so its empty split only has
    /// to keep file coverage exact.
    async fn build_empty_split(
        &self,
        index_prefix: &str,
    ) -> Result<Option<TextSplitEntry>> {
        self.ensure_not_cancelled()?;
        if self.file_paths.is_empty() {
            return Ok(None);
        }
        let writer = new_strict_split_writer(&self.config)?;
        let split = writer
            .finish(&self.store, index_prefix)
            .await
            .map_err(|error| {
                report!(
                    "failed to finish empty text index split at '{index_prefix}': {error}"
                )
            })?;
        Ok(Some(split))
    }

    /// Stream the shard's merge-on-read output into one or more splits.
    ///
    /// The common path for a shard is a primary-key-ordered merge, which lets
    /// the writer skip per-document deletes and never materialise the whole
    /// shard's strings. The first non-increasing key aborts this attempt and
    /// asks the caller to use the general upsert path, so arbitrary row order
    /// and duplicate keys keep their original semantics. Splits uploaded before
    /// the abort are removed best-effort so the fallback build does not leave
    /// orphan objects behind. The source is read through LakeSoul's reader, not
    /// by depending on a storage format in the text-index crate.
    async fn build_sorted_streaming(
        &self,
        index_prefix: &str,
        base_membership: Option<&CachedTextShard>,
        clean_chain: &mut bool,
        mutation_keys: &mut Vec<u64>,
    ) -> Result<StreamingAttempt> {
        self.ensure_not_cancelled()?;
        let mut finished = Vec::new();
        let result = self
            .stream_sorted_splits(
                index_prefix,
                base_membership,
                clean_chain,
                mutation_keys,
                &mut finished,
            )
            .await;
        match result {
            Ok(attempt @ StreamingAttempt::Built(_)) => Ok(attempt),
            Ok(StreamingAttempt::Empty) => {
                delete_uploaded_splits(&self.store, index_prefix, &finished).await;
                Ok(StreamingAttempt::Empty)
            }
            Ok(StreamingAttempt::NotSorted) => {
                delete_uploaded_splits(&self.store, index_prefix, &finished).await;
                Ok(StreamingAttempt::NotSorted)
            }
            Err(error) => {
                delete_uploaded_splits(&self.store, index_prefix, &finished).await;
                Err(error)
            }
        }
    }

    /// Ordered streaming implementation backing [`Self::build_sorted_streaming`].
    ///
    /// Splits finished before an abort are collected in `finished` so the
    /// caller can delete the uploaded objects when the attempt fails or falls
    /// back to the unordered path.
    async fn stream_sorted_splits(
        &self,
        index_prefix: &str,
        base_membership: Option<&CachedTextShard>,
        clean_chain: &mut bool,
        mutation_keys: &mut Vec<u64>,
        finished: &mut Vec<TextSplitEntry>,
    ) -> Result<StreamingAttempt> {
        let trace_build = std::env::var_os("LAKESOUL_TEXT_BUILD_TRACE").is_some();
        // Phase 1 limits multi-split rotation to non-CDC ordered builds: CDC
        // snapshots and deltas keep a single split so the CDC proofs only see
        // the singleton shape.
        let split_target = if self.cdc_column.is_none() {
            self.resolve_split_target_bytes()
        } else {
            0
        };
        let rotate = split_target > 0;
        let max_raw_budget = split_target
            .saturating_mul(MAX_RAW_BUDGET_MULTIPLIER)
            .max(1);
        let mut raw_budget = if rotate {
            ((split_target as u128 * INITIAL_RAW_BUDGET_PERCENT as u128) / 100)
                .min(u64::MAX as u128) as u64
        } else {
            u64::MAX
        }
        .max(1);
        let t_writer = std::time::Instant::now();
        let mut writer = new_strict_split_writer(&self.config)?;
        let mut writer_new_ms = t_writer.elapsed().as_secs_f64() * 1000.0;
        let cdc_column = self.cdc_column.clone();
        let filter_deletes = cdc_column.is_some();
        let mut stream = Box::pin(stream_shard_batches_with_cdc(
            self.file_paths.clone(),
            vec![self.pk_column.clone()],
            vec![self.config.column_name.clone()],
            self.object_store_options.clone().into(),
            self.default_fs.clone(),
            cdc_column,
            filter_deletes,
        ));
        let mut last_clean_id: Option<u64> = None;
        // The last primary key actually added to the index, across every split
        // of this build group.  A writer only enforces strict order inside its
        // own split, so a new split must not accept a key at or below the
        // previous split's maximum.
        let mut last_added_id: Option<u64> = None;
        let mut raw_bytes = 0u64;
        let mut current_key_min: Option<u64> = None;
        let mut current_key_max: Option<u64> = None;
        let mut finish_ms = 0.0;
        let t_loop = std::time::Instant::now();
        let mut first_batch_ms = 0.0;
        let mut first_batch = true;
        let mut add_ms = 0.0;
        let mut batches = 0usize;
        // A non-CDC delta on top of an existing commit may start or extend a
        // mutation chain; collect every source primary key (empty text
        // included) in the same pass so the builder never reads the delta
        // twice.  Rebuilds have no base and need no mutation keys.
        let collect_mutation_keys = self.cdc_column.is_none() && self.base.is_some();
        while let Some(batch) = stream.next().await {
            self.ensure_not_cancelled()?;
            let batch = batch?;
            if first_batch {
                first_batch_ms = t_loop.elapsed().as_secs_f64() * 1000.0;
                first_batch = false;
            }
            batches += 1;
            let t_add = std::time::Instant::now();
            if *clean_chain || collect_mutation_keys {
                // Check every PK, including rows whose text is empty/skipped:
                // such a row can still make an older split's document stale.
                let row_ids =
                    collect_pk_ids(&batch, &self.pk_column).map_err(|error| {
                        report!("failed to extract text primary keys: {error}")
                    })?;
                if collect_mutation_keys {
                    mutation_keys.extend(row_ids.iter().copied());
                }
                for id in &row_ids {
                    if let Some(previous) = last_clean_id
                        && *id <= previous
                    {
                        *clean_chain = false;
                        break;
                    }
                    last_clean_id = Some(*id);
                }
                if *clean_chain && let Some(base) = base_membership {
                    for prepared in &base.prepared {
                        match prepared.contains_any_ids(&row_ids) {
                            Ok(true) => {
                                *clean_chain = false;
                                break;
                            }
                            Ok(false) => {}
                            Err(error) => {
                                warn!(
                                    index_prefix,
                                    "cannot verify append-only delta membership; \
                                     keeping the clean-chain proof off: {error}"
                                );
                                *clean_chain = false;
                                break;
                            }
                        }
                    }
                }
            }
            let documents =
                collect_text_documents(&batch, &self.pk_column, &self.config.column_name)
                    .map_err(|error| {
                        report!("failed to extract text documents: {error}")
                    })?;
            for (id, text) in documents {
                if let Some(previous) = last_added_id
                    && id <= previous
                {
                    // The key would break strict order across the split
                    // boundary; abort before the new writer accepts it.  The
                    // outer layer removes the already uploaded parts.
                    return Ok(StreamingAttempt::NotSorted);
                }
                if let Err(error) = writer.add_document(id, &text) {
                    match error {
                        TextError::NonIncreasingKey { .. } => {
                            return Ok(StreamingAttempt::NotSorted);
                        }
                        error => {
                            return Err(report!(
                                "failed to add document to text split at '{index_prefix}': {error}"
                            ));
                        }
                    }
                }
                last_added_id = Some(id);
                if current_key_min.is_none() {
                    current_key_min = Some(id);
                }
                current_key_max = Some(id);
                raw_bytes = raw_bytes.saturating_add(text.len() as u64);
                if rotate && raw_bytes >= raw_budget {
                    // Rotate on a document boundary so one batch can never
                    // grow a split past its target.
                    let t_finish = std::time::Instant::now();
                    let mut split = writer
                        .finish(&self.store, index_prefix)
                        .await
                        .map_err(|error| {
                            report!(
                                "failed to finish text index split at '{index_prefix}': {error}"
                            )
                        })?;
                    finish_ms += t_finish.elapsed().as_secs_f64() * 1000.0;
                    split.key_min = current_key_min.take();
                    split.key_max = current_key_max.take();
                    let split_bytes = split.file_size;
                    if split_target > 0
                        && split_bytes
                            > split_target.saturating_mul(LARGE_SPLIT_MULTIPLIER)
                    {
                        warn!(
                            index_prefix,
                            part_index = finished.len(),
                            docs = split.num_docs,
                            bytes = split_bytes,
                            target_bytes = split_target,
                            "text split exceeded the target size; lowering the raw budget for the next split"
                        );
                    }
                    finished.push(split);
                    // Recalibrate the raw-text budget from the actual bundle
                    // size: well-compressed splits get a larger raw budget and
                    // oversized splits a smaller one.
                    raw_budget = if split_bytes > 0 {
                        let calibrated = ((split_target as u128 * raw_bytes as u128)
                            / split_bytes as u128)
                            .min(u64::MAX as u128)
                            as u64;
                        calibrated.clamp(1, max_raw_budget)
                    } else {
                        max_raw_budget
                    };
                    raw_bytes = 0;
                    let t_writer = std::time::Instant::now();
                    writer = new_strict_split_writer(&self.config)?;
                    writer_new_ms += t_writer.elapsed().as_secs_f64() * 1000.0;
                }
            }
            add_ms += t_add.elapsed().as_secs_f64() * 1000.0;
        }
        let loop_ms = t_loop.elapsed().as_secs_f64() * 1000.0;
        // Finish the last partial split.  A rotation creates a fresh empty
        // writer, so an empty writer here means the last boundary coincided
        // with the end of the stream and must not publish an empty trailing
        // split.
        if writer.num_documents() > 0 {
            self.ensure_not_cancelled()?;
            let t_finish = std::time::Instant::now();
            let mut split = writer.finish(&self.store, index_prefix).await.map_err(
                |error| {
                    report!(
                        "failed to finish text index split at '{index_prefix}': {error}"
                    )
                },
            )?;
            finish_ms += t_finish.elapsed().as_secs_f64() * 1000.0;
            split.key_min = current_key_min.take();
            split.key_max = current_key_max.take();
            if split_target > 0
                && split.file_size > split_target.saturating_mul(LARGE_SPLIT_MULTIPLIER)
            {
                warn!(
                    index_prefix,
                    part_index = finished.len(),
                    docs = split.num_docs,
                    bytes = split.file_size,
                    target_bytes = split_target,
                    "text split exceeded the target size"
                );
            }
            finished.push(split);
        }
        if finished.is_empty() {
            if trace_build {
                eprintln!(
                    "builder_stream prefix={} files={} batches={} writer_new_ms={:.3} first_batch_ms={:.3} loop_ms={:.3} add_ms={:.3} docs=0",
                    index_prefix,
                    self.file_paths.len(),
                    batches,
                    writer_new_ms,
                    first_batch_ms,
                    loop_ms,
                    add_ms
                );
            }
            return Ok(StreamingAttempt::Empty);
        }
        if trace_build {
            let docs: u64 = finished.iter().map(|split| split.num_docs).sum();
            let bytes: u64 = finished.iter().map(|split| split.file_size).sum();
            eprintln!(
                "builder_stream prefix={} files={} batches={} writer_new_ms={:.3} first_batch_ms={:.3} loop_ms={:.3} add_ms={:.3} finish_ms={:.3} splits={} docs={} bytes={}",
                index_prefix,
                self.file_paths.len(),
                batches,
                writer_new_ms,
                first_batch_ms,
                loop_ms,
                add_ms,
                finish_ms,
                finished.len(),
                docs,
                bytes
            );
        }
        Ok(StreamingAttempt::Built(std::mem::take(finished)))
    }

    /// Read every document and every raw primary key in one pass.
    ///
    /// Only the unordered fallback path uses this.  The streamed ordered path
    /// collects the same keys while building documents, so an overlapping
    /// non-CDC delta never reads its data files twice.  Keys include rows
    /// whose text is empty or skipped: such a row can still make an older
    /// split's document stale.
    fn read_documents<'a>(&'a self) -> LocalBoxFuture<'a, Result<ReadDocuments>> {
        let future: LocalBoxFuture<'a, Result<ReadDocuments>> =
            Box::pin(Self::read_documents_impl(self));
        future
    }

    async fn read_documents_impl(&self) -> Result<ReadDocuments> {
        let cdc_column = self.cdc_column.clone();
        let filter_deletes = cdc_column.is_some();
        let batches = read_shard_batches_with_cdc(
            &self.file_paths,
            std::slice::from_ref(&self.pk_column),
            std::slice::from_ref(&self.config.column_name),
            &self.object_store_options,
            self.default_fs.as_deref(),
            cdc_column,
            filter_deletes,
        )
        .await?;

        let mut documents = Vec::new();
        let mut keys = Vec::new();
        for batch in &batches {
            keys.extend(collect_pk_ids(batch, &self.pk_column)?);
            documents.extend(collect_text_documents(
                batch,
                &self.pk_column,
                &self.config.column_name,
            )?);
        }
        Ok((documents, keys))
    }
}

#[cfg(test)]
mod tests {
    use super::parse_byte_size;

    #[test]
    fn parses_byte_size_with_optional_unit_suffix() {
        assert_eq!(parse_byte_size("67108864"), Some(67108864));
        assert_eq!(parse_byte_size("64MiB"), Some(64 * 1024 * 1024));
        assert_eq!(parse_byte_size(" 8 mib "), Some(8 * 1024 * 1024));
        assert_eq!(parse_byte_size("1GiB"), Some(1024 * 1024 * 1024));
        assert_eq!(parse_byte_size("0"), Some(0));
        assert_eq!(parse_byte_size(""), None);
        assert_eq!(parse_byte_size("MiB"), None);
        assert_eq!(parse_byte_size("64XB"), None);
    }
}
