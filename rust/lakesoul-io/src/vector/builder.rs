// SPDX-FileCopyrightText: 2025 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Shard index builder.
//!
//! Reads a shard's data files through [`LakeSoulReader`] and writes the
//! resulting segment files; commit bookkeeping (which segments form the
//! current index) belongs to the caller, which has metadata access.  The
//! caller resolves the shard's current commit and passes it via
//! [`VectorShardIndexBuilder::with_base`]: without a base the builder
//! trains a fresh index, with one it appends a delta.  The returned
//! [`ShardBuildOutcome`] carries the segment entries to publish.

use arrow_array::RecordBatch;
use futures::StreamExt;
use futures::future::LocalBoxFuture;
use lakesoul_common::misc::SecretMap;
use std::sync::{Arc, Mutex};

use lakesoul_common::IndexKind;
use lakesoul_vector::rabitq::segment::{IndexHeader, IndexStore, SegmentEntry};
use lakesoul_vector::{IdAndVecBatch, IvfRabitqBuilder, RabitqError, VectorIndexConfig};
use object_store::ObjectStore;
use tracing::{info, warn};

use crate::index::commit::ResolvedIndex;
use crate::index::key::{KeyCodec, KeyLayout};
use crate::index::reader::{read_shard_batches_with_cdc, stream_shard_batches_with_cdc};
use crate::vector::reader::{extract_vector_batch, filter_cdc_delete_rows};

/// Env-gated diagnostic for the suffix read/decode phase of a build.
///
/// Enabled by any value of `LAKESOUL_VECTOR_READ_TIMING` and disabled by
/// default.  It only adds timers: one `VECTOR_READ_PHASE` line is printed per
/// builder call that reaches its read phase, so a later bounded parallel
/// prefetch can be sized from the real read cost.  `read_us` covers the reader
/// awaits plus vector extraction/decoding, never insert or quantisation.
#[derive(Clone)]
struct ReadPhaseTiming {
    shared: Option<Arc<Mutex<ReadPhaseState>>>,
    /// Number of source files this builder was asked to read.
    files: usize,
}

#[derive(Default)]
struct ReadPhaseState {
    /// Set when the first read span starts; all reported durations are
    /// relative to it.
    started: Option<std::time::Instant>,
    /// Read/decode span currently in flight, if any.
    active: Option<std::time::Instant>,
    /// Sum of the completed read/decode spans.
    read: std::time::Duration,
    /// Time from `started` until the first decoded batch was available.
    first: Option<std::time::Duration>,
    /// Read/decode operations awaited one after another.
    calls: usize,
}

impl ReadPhaseTiming {
    fn new(files: usize) -> Self {
        Self {
            shared: std::env::var_os("LAKESOUL_VECTOR_READ_TIMING")
                .map(|_| Arc::new(Mutex::new(ReadPhaseState::default()))),
            files,
        }
    }

    /// Start one reader await or decode span; paired with [`Self::end_read`].
    fn begin_read(&self) {
        let Some(shared) = &self.shared else {
            return;
        };
        let mut state = shared.lock().expect("read timing lock");
        state.started.get_or_insert_with(std::time::Instant::now);
        state.active = Some(std::time::Instant::now());
    }

    /// End the span started by [`Self::begin_read`] and accumulate its wall
    /// time into `read_us`.
    fn end_read(&self) {
        let Some(shared) = &self.shared else {
            return;
        };
        let mut state = shared.lock().expect("read timing lock");
        if let Some(active) = state.active.take() {
            state.read += active.elapsed();
        }
    }

    /// Time one synchronous decode step (vector extraction), when enabled.
    fn decode<T>(&self, decode: impl FnOnce() -> T) -> T {
        if self.shared.is_none() {
            return decode();
        }
        self.begin_read();
        let decoded = decode();
        self.end_read();
        decoded
    }

    /// Record one decoded batch yielded by a streaming read.
    fn batch(&self) {
        let Some(shared) = &self.shared else {
            return;
        };
        let mut state = shared.lock().expect("read timing lock");
        state.calls += 1;
        if state.first.is_none()
            && let Some(started) = state.started
        {
            state.first = Some(started.elapsed());
        }
    }

    /// Record the batches a materialising helper returned.  That helper only
    /// hands the first batch back after every source file has been read, so
    /// the time to first batch is the time it took to return at all.
    fn materialized_batches(&self, batches: usize) {
        let Some(shared) = &self.shared else {
            return;
        };
        let mut state = shared.lock().expect("read timing lock");
        state.calls += batches;
        if batches > 0
            && state.first.is_none()
            && let Some(started) = state.started
        {
            state.first = Some(started.elapsed());
        }
    }

    /// Print the single diagnostic line when a read phase ran.
    ///
    /// Every current build path awaits its read/decode operations one at a
    /// time, so `concurrency` is always 1.
    fn finish(&self) {
        let Some(shared) = &self.shared else {
            return;
        };
        let state = shared.lock().expect("read timing lock");
        if state.started.is_none() {
            return;
        }
        println!(
            "VECTOR_READ_PHASE files={} read_us={} first_us={} calls={} concurrency=1",
            self.files,
            state.read.as_micros(),
            state.first.unwrap_or_default().as_micros(),
            state.calls,
        );
        drop(state);
        use std::io::Write as _;
        let _ = std::io::stdout().flush();
    }
}

/// Header and segment files produced by a build, for the caller to commit.
#[derive(Debug, Clone)]
pub struct ShardBuildOutcome {
    pub index_prefix: String,
    /// Serialized [`IndexHeader`].
    pub header: Vec<u8>,
    /// New segments only: the delta segments of an incremental build, or
    /// every base segment of a fresh build / rebuild.
    pub new_segments: Vec<SegmentEntry>,
    /// Keys an incremental build inserted.  They must be recorded in the
    /// mutation delta so older copies of the same key are masked.  Empty for
    /// fresh builds and rebuilds, which start from a clean generation.
    pub upserted_keys: Vec<lakesoul_vector::IndexKey>,
}

pub struct VectorShardIndexBuilder {
    store: Arc<dyn ObjectStore>,
    config: VectorIndexConfig,
    file_paths: Vec<String>,
    pk_columns: Vec<String>,
    object_store_options: SecretMap,
    default_fs: Option<String>,
    base: Option<ResolvedIndex>,
    target_prefix: Option<String>,
    output_subprefix: Option<String>,
    streaming_incremental: bool,
    /// CDC change column included in the reader projection, when configured.
    cdc_column: Option<String>,
    /// Whether the native reader drops CDC `delete` tombstones after the
    /// merge.  Fresh/rebuild builds set this; delta builds keep tombstones so
    /// their primary keys can still be recorded as mutations.
    cdc_filter_deletes: bool,
    /// Timer for the env-gated `VECTOR_READ_PHASE` diagnostic.
    read_timing: ReadPhaseTiming,
}

/// Whether fresh/rebuild builds use the two-pass streaming reader.
///
/// Set `LAKESOUL_VECTOR_STREAMING_BUILD=0` to force the legacy materialising
/// path for A/B or debugging.
fn streaming_build_enabled() -> bool {
    std::env::var("LAKESOUL_VECTOR_STREAMING_BUILD")
        .map(|value| value != "0")
        .unwrap_or(true)
}

/// Drop CDC `delete` tombstones from a batch before vector extraction.
///
/// Fresh/rebuild reads configure the native reader to drop tombstones after
/// the merge, while delta reads keep them so their primary keys still mask
/// older indexed copies.  Applying the mask on every path keeps both modes
/// consistent, including the two streaming passes of a fresh build.
fn visible_vector_batch(
    batch: &RecordBatch,
    cdc_column: Option<&str>,
) -> crate::Result<RecordBatch> {
    match cdc_column {
        Some(column) => filter_cdc_delete_rows(batch, column),
        None => Ok(batch.clone()),
    }
}

impl VectorShardIndexBuilder {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        config: VectorIndexConfig,
        file_paths: Vec<String>,
        pk_columns: Vec<String>,
        object_store_options: SecretMap,
        default_fs: Option<String>,
    ) -> Self {
        let read_timing = ReadPhaseTiming::new(file_paths.len());
        Self {
            store,
            config,
            file_paths,
            pk_columns,
            object_store_options,
            default_fs,
            base: None,
            target_prefix: None,
            output_subprefix: None,
            // Trial only: retain the current incremental path unless requested.
            // The fresh/rebuild chunk streaming switch remains independent.
            streaming_incremental: std::env::var(
                "LAKESOUL_TRIAL_VECTOR_STREAMING_INCREMENTAL",
            )
            .is_ok_and(|value| value == "1"),
            cdc_column: None,
            cdc_filter_deletes: false,
            read_timing,
        }
    }

    /// Make this builder CDC-aware.
    ///
    /// `column` is appended to the reader projection after the primary-key and
    /// vector columns so the builder can inspect CDC change rows.  With
    /// `filter_deletes` set, the native reader is configured with
    /// `OPTION_KEY_CDC_COLUMN` so merge-on-read drops `delete` tombstones
    /// after the merge; fresh and rebuild builds use this.  Incremental delta
    /// builds pass `false`: all source primary keys are still recorded as
    /// mutations, while rows whose CDC value is exactly `"delete"` are
    /// excluded from vector extraction.
    pub fn with_cdc_column(
        mut self,
        column: impl Into<String>,
        filter_deletes: bool,
    ) -> Self {
        let column = column.into();
        self.cdc_column = (!column.is_empty()).then_some(column);
        self.cdc_filter_deletes = filter_deletes;
        self
    }

    /// Consume incremental source batches as the reader yields them instead
    /// of retaining the full Arrow and extracted-vector suffix. Encoded delta
    /// buffers and mutation keys are still retained until the final flush.
    /// This does not change fresh/rebuild chunk streaming or publication.
    pub fn with_streaming_incremental(mut self, enabled: bool) -> Self {
        self.streaming_incremental = enabled;
        self
    }

    /// Set the canonical metadata-derived destination for every build mode.
    /// Physical input directories must not determine the catalog identity.
    pub fn with_index_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.target_prefix = Some(prefix.into());
        self
    }

    /// Write unpublished objects beneath a caller-protected build namespace.
    /// The caller must register/renew artifact protection before building and
    /// keep it until source-fenced publication; this setter alone is not a lease.
    pub fn with_output_subprefix(
        mut self,
        prefix: impl Into<String>,
    ) -> Result<Self, lakesoul_vector::RabitqError> {
        let prefix = prefix.into();
        let clean = prefix.trim_end_matches('/');
        if clean.is_empty()
            || clean.starts_with('/')
            || clean.contains(':')
            || clean.contains('\\')
            || clean.chars().any(char::is_control)
            || clean
                .split('/')
                .any(|part| part.is_empty() || part == "." || part == "..")
        {
            return Err(lakesoul_vector::RabitqError::InvalidConfig(
                "invalid vector build output subprefix",
            ));
        }
        self.output_subprefix = Some(clean.to_owned());
        Ok(self)
    }

    fn output_store(&self, index_prefix: &str) -> IndexStore {
        let prefix = self
            .output_subprefix
            .as_ref()
            .map(|sub| format!("{}/{sub}", index_prefix.trim_end_matches('/')))
            .unwrap_or_else(|| index_prefix.to_owned());
        IndexStore::new(self.store.clone(), prefix)
    }

    fn rebase_output_segments(&self, segments: &mut [SegmentEntry]) {
        if let Some(sub) = &self.output_subprefix {
            for segment in segments {
                segment.segment_filename = format!("{sub}/{}", segment.segment_filename);
            }
        }
    }

    fn validate_target_prefix(&self) -> Result<(), lakesoul_vector::RabitqError> {
        if let Some(target) = &self.target_prefix {
            if target.trim_end_matches('/').is_empty() {
                return Err(lakesoul_vector::RabitqError::InvalidConfig(
                    "vector index target prefix must not be empty",
                ));
            }
            if let Some(base) = &self.base
                && target.trim_end_matches('/') != base.index_prefix.trim_end_matches('/')
            {
                return Err(lakesoul_vector::RabitqError::InvalidConfig(
                    "vector index base and canonical target prefixes differ",
                ));
            }
        }
        Ok(())
    }

    /// Run an incremental build on top of the resolved base commit.
    pub fn with_base(mut self, base: ResolvedIndex) -> Self {
        self.base = Some(base);
        self
    }

    pub fn index_prefix(&self) -> String {
        if let Some(prefix) = &self.target_prefix {
            return prefix.trim_end_matches('/').to_string();
        }
        self.base
            .as_ref()
            .map(|base| base.index_prefix.clone())
            .unwrap_or_else(|| {
                crate::index::prefix::shard_index_prefix(
                    &self.file_paths,
                    IndexKind::Vector,
                    &self.config.column_name,
                )
            })
    }

    /// Build the shard: fresh when no base was supplied, incremental otherwise.
    ///
    /// A base index is only updated incrementally while its stored key layout
    /// matches the current primary-key columns; after a schema change the
    /// shard is rebuilt from scratch so the index keys stay comparable with
    /// the data files' key layout. A key-layout change requires the caller to
    /// provide complete shard inputs to `rebuild`; the delta suffix alone must
    /// never be published as a replacement.
    pub fn build(
        self,
    ) -> LocalBoxFuture<'static, Result<ShardBuildOutcome, lakesoul_vector::RabitqError>>
    {
        let future: LocalBoxFuture<
            'static,
            Result<ShardBuildOutcome, lakesoul_vector::RabitqError>,
        > = Box::pin(Self::build_impl(self));
        future
    }

    async fn build_impl(self) -> Result<ShardBuildOutcome, lakesoul_vector::RabitqError> {
        self.validate_target_prefix()?;
        let index_prefix = self.index_prefix();
        // Cloned before any consuming call so exactly one diagnostic line is
        // emitted per builder call even when a fallback reads a second time.
        let read_timing = self.read_timing.clone();
        if self.streaming_incremental
            && let Some(base) = self.base.clone()
        {
            // A delta build only needs files the base index does not cover.
            // Reading the full active shard list re-indexed every row and made
            // the delta segment rewrite all cluster data (~2x write
            // amplification); the base segments carry their coverage.
            let delta_files = self.delta_input_files();
            let stream = stream_shard_batches_with_cdc(
                delta_files,
                self.pk_columns.clone(),
                vec![self.config.column_name.clone()],
                self.object_store_options
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
                self.default_fs.clone(),
                self.cdc_column.clone(),
                self.cdc_filter_deletes,
            );
            let outcome = self
                .build_incremental_from_stream(base, index_prefix, stream)
                .await;
            read_timing.finish();
            return outcome;
        }
        if self.base.is_none() && streaming_build_enabled() {
            match self.build_fresh_streaming(index_prefix.clone()).await {
                Ok(Some(outcome)) => {
                    read_timing.finish();
                    return Ok(outcome);
                }
                Ok(None) => {}
                Err(error) => {
                    read_timing.finish();
                    return Err(error);
                }
            }
        }
        let read_started = std::time::Instant::now();
        read_timing.begin_read();
        let delta_files = self.delta_input_files();
        let read = self.read_batches_for(&delta_files).await;
        read_timing.end_read();
        if let Ok((_, all_batches, _)) = &read {
            read_timing.materialized_batches(all_batches.len());
        }
        read_timing.finish();
        let (codec, all_batches, source_keys) =
            read.map_err(|e| RabitqError::Io(format!("Failed to read: {}", e)))?;
        if std::env::var("LAKESOUL_VECTOR_BUCKET_TIMING").is_ok_and(|value| value == "1")
        {
            eprintln!(
                "VECTOR_BUCKET_READ batches={} vectors={} ms={}",
                all_batches.len(),
                all_batches
                    .iter()
                    .map(|batch| batch.ids.len())
                    .sum::<usize>(),
                read_started.elapsed().as_millis(),
            );
        }
        let key_kind = codec.as_ref().map(KeyCodec::kind_hash).unwrap_or(0);

        if all_batches.is_empty() {
            return match &self.base {
                Some(base) => Ok(ShardBuildOutcome {
                    index_prefix,
                    header: base.header.clone(),
                    new_segments: Vec::new(),
                    upserted_keys: source_keys,
                }),
                None => Err(RabitqError::InvalidPersistence(
                    "no vectors found in data files",
                )),
            };
        }

        let Some(base) = self.base.clone() else {
            return self.build_fresh(index_prefix, key_kind, all_batches).await;
        };
        let header = IndexHeader::deserialize(&base.header)?;
        if header.key_kind != key_kind {
            return Err(RabitqError::InvalidPersistence(
                "vector key layout changed; a rebuild from the complete shard snapshot is required",
            ));
        }
        let mut outcome = self
            .build_incremental(base, index_prefix, header, all_batches)
            .await?;
        // Null vectors produce no new encoded row but must still invalidate a
        // previously indexed value for the same key.
        outcome.upserted_keys = source_keys;
        Ok(outcome)
    }

    /// Force a full rebuild of the shard index from scratch.
    ///
    /// Unlike [`build`](Self::build) — which appends the new batch into the
    /// existing clusters as a delta segment — a rebuild re-reads **all**
    /// data files of the shard, re-trains the IVF centroids on the full
    /// dataset, and returns a complete new generation.  Callers must pass
    /// the complete shard file list (base + previous deltas + the new
    /// batch), e.g. when the accumulated delta/base ratio has drifted past
    /// the configured threshold or on an explicit user request.
    pub fn rebuild(
        self,
    ) -> LocalBoxFuture<'static, Result<ShardBuildOutcome, lakesoul_vector::RabitqError>>
    {
        let future: LocalBoxFuture<
            'static,
            Result<ShardBuildOutcome, lakesoul_vector::RabitqError>,
        > = Box::pin(Self::rebuild_impl(self));
        future
    }

    async fn rebuild_impl(
        self,
    ) -> Result<ShardBuildOutcome, lakesoul_vector::RabitqError> {
        self.validate_target_prefix()?;
        let index_prefix = self.index_prefix();
        // Cloned before any consuming call so exactly one diagnostic line is
        // emitted per builder call even when a fallback reads a second time.
        let read_timing = self.read_timing.clone();
        if streaming_build_enabled() {
            match self.build_fresh_streaming(index_prefix.clone()).await {
                Ok(Some(outcome)) => {
                    read_timing.finish();
                    return Ok(outcome);
                }
                Ok(None) => {}
                Err(error) => {
                    read_timing.finish();
                    return Err(error);
                }
            }
        }
        read_timing.begin_read();
        let read = self.read_batches().await;
        read_timing.end_read();
        if let Ok((_, all_batches, _)) = &read {
            read_timing.materialized_batches(all_batches.len());
        }
        read_timing.finish();
        let (codec, all_batches, _source_keys) =
            read.map_err(|e| RabitqError::Io(format!("Failed to read: {}", e)))?;
        if all_batches.is_empty() {
            return Err(RabitqError::InvalidPersistence(
                "no vectors found in data files",
            ));
        }
        let key_kind = codec.as_ref().map(KeyCodec::kind_hash).unwrap_or(0);
        self.build_fresh(index_prefix, key_kind, all_batches).await
    }

    /// Two-pass bounded-memory build: pass 1 streams the shard into the
    /// builder's reservoir, pass 2 streams it again for quantisation.  Raw
    /// vectors are never materialised as one `Vec`.
    ///
    /// Returns `Ok(None)` when the shard is too small to train `nlist`
    /// clusters; the caller then falls back to the legacy in-memory path.
    fn build_fresh_streaming<'a>(
        &'a self,
        index_prefix: String,
    ) -> LocalBoxFuture<'a, Result<Option<ShardBuildOutcome>, lakesoul_vector::RabitqError>>
    {
        let future: LocalBoxFuture<
            'a,
            Result<Option<ShardBuildOutcome>, lakesoul_vector::RabitqError>,
        > = Box::pin(Self::build_fresh_streaming_impl(self, index_prefix));
        future
    }

    async fn build_fresh_streaming_impl(
        &self,
        index_prefix: String,
    ) -> Result<Option<ShardBuildOutcome>, lakesoul_vector::RabitqError> {
        let dim = self.config.dim;
        let column = self.config.column_name.clone();
        let nlist = self.config.nlist;
        let cdc_column = self.cdc_column.clone();
        let cdc_filter_deletes = self.cdc_filter_deletes;
        let mut builder: Option<IvfRabitqBuilder> = None;
        let mut codec: Option<KeyCodec> = None;
        let mut total = 0usize;
        let mut pass1 = Box::pin(stream_shard_batches_with_cdc(
            self.file_paths.clone(),
            self.pk_columns.clone(),
            vec![column.clone()],
            self.object_store_options
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            self.default_fs.clone(),
            cdc_column.clone(),
            cdc_filter_deletes,
        ));
        while let Some(batch) = {
            self.read_timing.begin_read();
            let next = pass1.next().await;
            self.read_timing.end_read();
            next
        } {
            let batch =
                batch.map_err(|e| RabitqError::Io(format!("stream read: {e}")))?;
            if batch.num_rows() == 0 {
                continue;
            }
            self.read_timing.batch();
            if builder.is_none() {
                let layout =
                    KeyLayout::from_schema(batch.schema().as_ref(), &self.pk_columns)
                        .map_err(|e| RabitqError::Io(format!("key layout: {e}")))?;
                let key_codec = KeyCodec::new(layout)
                    .map_err(|e| RabitqError::Io(format!("key codec: {e}")))?;
                builder = Some(
                    IvfRabitqBuilder::new(
                        dim,
                        nlist,
                        self.config.total_bits,
                        self.config.metric,
                        self.config.rotator_type,
                        self.config.seed,
                        self.config.use_faster_config,
                        key_codec.kind_hash(),
                    )
                    .with_sample_per_centroid(self.config.sample_per_centroid),
                );
                codec = Some(key_codec);
            }
            let extracted = self
                .read_timing
                .decode(|| -> crate::Result<IdAndVecBatch> {
                    let visible = visible_vector_batch(&batch, cdc_column.as_deref())?;
                    extract_vector_batch(
                        &visible,
                        codec.as_ref().expect("codec initialized with builder"),
                        &column,
                        dim,
                    )
                })
                .map_err(|e| RabitqError::Io(format!("extract vectors: {e}")))?;
            total += extracted.ids.len();
            builder
                .as_mut()
                .expect("builder initialized")
                .insert_batch(extracted)?;
        }
        let Some(builder) = builder else {
            return Err(RabitqError::InvalidPersistence(
                "no vectors found in data files",
            ));
        };
        let Some(codec) = codec else {
            return Err(RabitqError::InvalidPersistence(
                "no vectors found in data files",
            ));
        };
        if total == 0 {
            return Err(RabitqError::InvalidPersistence(
                "no vectors found in data files",
            ));
        }
        if total < nlist {
            info!(
                "streaming build skipped: {} vectors < nlist={}; falling back",
                total, nlist
            );
            return Ok(None);
        }
        let files = self.file_paths.clone();
        let pks = self.pk_columns.clone();
        let options = self
            .object_store_options
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<std::collections::HashMap<_, _>>();
        let default_fs = self.default_fs.clone();
        let col2 = column.clone();
        let raw = stream_shard_batches_with_cdc(
            files,
            pks,
            vec![column],
            options,
            default_fs,
            cdc_column.clone(),
            cdc_filter_deletes,
        );
        let pass2_error: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let error_slot = Arc::clone(&pass2_error);
        let pass2_timing = self.read_timing.clone();
        let pass2 = Box::pin(async_stream::stream! {
            let mut raw = Box::pin(raw);
            while let Some(batch) = {
                pass2_timing.begin_read();
                let next = raw.next().await;
                pass2_timing.end_read();
                next
            } {
                match batch {
                    Ok(batch) => {
                        if batch.num_rows() == 0 { continue; }
                        pass2_timing.batch();
                        match pass2_timing.decode(|| -> crate::Result<IdAndVecBatch> {
                            let visible =
                                visible_vector_batch(&batch, cdc_column.as_deref())?;
                            extract_vector_batch(&visible, &codec, &col2, dim)
                        }) {
                            Ok(extracted) if !extracted.ids.is_empty() => yield extracted,
                            Ok(_) => {}
                            Err(error) => {
                                *error_slot.lock().expect("pass2 error lock") =
                                    Some(format!("extract vectors: {error}"));
                                break;
                            }
                        }
                    }
                    Err(error) => {
                        *error_slot.lock().expect("pass2 error lock") =
                            Some(format!("stream read: {error}"));
                        break;
                    }
                }
            }
        });
        let mut pass2_slot = Some(pass2);
        let make_stream =
            move || pass2_slot.take().expect("pass 2 stream is consumed once");
        let istore = self.output_store(&index_prefix);
        let chunk_bytes = std::env::var("LAKESOUL_VECTOR_BUILD_CHUNK_BYTES")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(64 * 1024 * 1024);
        let (index, mut new_segments) = builder
            .build_with_chunk_flush(make_stream, istore, chunk_bytes)
            .await?;
        if let Some(error) = pass2_error.lock().expect("pass2 error lock").take() {
            return Err(RabitqError::Io(error));
        }
        // Optional one-object selector directory at the canonical prefix, so
        // lazy shard opening reads all centroids with one GET instead of one
        // tiny range per cluster. Staged segment objects keep their own
        // subprefix; the selector lives at the canonical root.
        let selector_store = IndexStore::new(self.store.clone(), index_prefix.clone());
        index.write_selector(&selector_store).await?;
        let selector_path = index.write_selector_versioned(&selector_store).await?;
        let mut header = index.index_header();
        header.selector_path = Some(selector_path);
        for segment in &mut new_segments {
            segment.data_files = self.file_paths.clone();
        }
        self.rebase_output_segments(&mut new_segments);
        info!(
            "Fresh index built successfully (streaming input, {} segments, chunk={} MiB)",
            new_segments.len(),
            chunk_bytes / 1024 / 1024
        );
        Ok(Some(ShardBuildOutcome {
            index_prefix,
            header: header.serialize(),
            new_segments,
            upserted_keys: Vec::new(),
        }))
    }

    async fn build_fresh(
        self,
        index_prefix: String,
        key_kind: u64,
        all_batches: Vec<IdAndVecBatch>,
    ) -> Result<ShardBuildOutcome, lakesoul_vector::RabitqError> {
        info!(
            "Building fresh vector index for column '{}' at '{}' ({} files)",
            self.config.column_name,
            index_prefix,
            self.file_paths.len()
        );

        let total: usize = all_batches.iter().map(|b| b.ids.len()).sum();
        info!("Read {} vectors from {} batches", total, all_batches.len());

        if total == 0 {
            return Err(RabitqError::InvalidPersistence(
                "no vectors found in data files",
            ));
        }

        // Clamp nlist so we never create more clusters than there are vectors;
        // rabitq panics on empty clusters / nlist > vector count.
        let nlist = self.config.nlist.clamp(1, total);
        info!(
            "Building with nlist={} (requested {}) for {} vectors",
            nlist, self.config.nlist, total
        );

        let mut builder = IvfRabitqBuilder::new(
            self.config.dim,
            nlist,
            self.config.total_bits,
            self.config.metric,
            self.config.rotator_type,
            self.config.seed,
            self.config.use_faster_config,
            key_kind,
        )
        .with_sample_per_centroid(self.config.sample_per_centroid);
        for batch in &all_batches {
            builder.insert_batch(batch.clone())?;
        }

        // Pass 2: feed the same data again for K-Means + quantize
        info!("Pass 2: K-Means + streaming quantization");
        let batches = all_batches;
        let make_stream = move || {
            let iter = batches.clone().into_iter();
            Box::pin(futures::stream::iter(iter))
        };
        let index = builder.build(make_stream).await?;

        info!("Writing index segments...");
        let istore = self.output_store(&index_prefix);
        let (_header, mut new_segments) =
            index.write_base_segments(&istore).await.map_err(|e| {
                warn!("Failed to write index segments: {:?}", e);
                e
            })?;
        let selector_store = IndexStore::new(self.store.clone(), index_prefix.clone());
        index.write_selector(&selector_store).await?;
        let selector_path = index.write_selector_versioned(&selector_store).await?;
        let mut header = index.index_header();
        header.selector_path = Some(selector_path);
        // Record the data files this build read, so a later search can tell
        // which active files the commit covers (and exact-scan the rest).
        for segment in &mut new_segments {
            segment.data_files = self.file_paths.clone();
        }
        self.rebase_output_segments(&mut new_segments);
        info!("Fresh index built successfully");
        Ok(ShardBuildOutcome {
            index_prefix,
            header: header.serialize(),
            new_segments,
            upserted_keys: Vec::new(),
        })
    }

    async fn build_incremental(
        self,
        base: ResolvedIndex,
        index_prefix: String,
        header: IndexHeader,
        all_batches: Vec<IdAndVecBatch>,
    ) -> Result<ShardBuildOutcome, lakesoul_vector::RabitqError> {
        let base_segments: Vec<SegmentEntry> = base
            .segments_as()
            .map_err(|e| RabitqError::Io(format!("invalid base segments: {}", e)))?;
        let istore = IndexStore::new(self.store.clone(), index_prefix.clone());

        info!(
            "Incrementally updating vector index for column '{}' at '{}' ({} files)",
            self.config.column_name,
            index_prefix,
            self.file_paths.len()
        );

        let base_selector_path = header.selector_path.clone();
        let timing = std::env::var("LAKESOUL_VECTOR_BUCKET_TIMING")
            .is_ok_and(|value| value == "1");
        let load_started = std::time::Instant::now();
        let mut builder =
            IvfRabitqBuilder::load(&istore, &header, &base_segments).await?;
        let load_ms = load_started.elapsed().as_millis();

        let batch_count = all_batches.len();
        let mut total = 0usize;
        let insert_started = std::time::Instant::now();
        for batch in all_batches {
            total += batch.ids.len();
            builder.insert_batch(batch)?;
        }
        let insert_ms = insert_started.elapsed().as_millis();
        info!("Inserted {} vectors", total);
        if std::env::var("LAKESOUL_VECTOR_BUCKET_TIMING").is_ok_and(|value| value == "1")
        {
            eprintln!(
                "VECTOR_INCREMENTAL_INPUT mode=materialized batches={batch_count} vectors={total}"
            );
        }

        let output = self.output_store(&index_prefix);
        let flush_started = std::time::Instant::now();
        let (mut header, mut new_segments, upserted_keys) =
            builder.flush_with_mutations(&output).await?;
        // Delta builds keep the base selector reference; the loaded index
        // carries no selector path, but the published header must stay
        // byte-identical to the captured base or the next delta is rejected.
        header.selector_path = base_selector_path;
        if timing {
            eprintln!(
                "VECTOR_INCREMENTAL_PHASE load_ms={load_ms} insert_ms={insert_ms} flush_ms={} base_segments={} new_segments={}",
                flush_started.elapsed().as_millis(),
                base_segments.len(),
                new_segments.len(),
            );
        }
        // The delta covers exactly the files this build read; the base
        // segments keep the coverage they were committed with.
        for segment in &mut new_segments {
            segment.data_files = self.file_paths.clone();
        }
        self.rebase_output_segments(&mut new_segments);
        info!(
            keys = upserted_keys.len(),
            "Incremental index update complete"
        );
        Ok(ShardBuildOutcome {
            index_prefix,
            header: header.serialize(),
            new_segments,
            upserted_keys,
        })
    }

    /// Use the same MOR stream and batch boundaries as read_batches, retaining
    /// only the current Arrow/extracted batch. No output object is written until
    /// the entire source stream has succeeded, including extraction/key checks.
    async fn build_incremental_from_stream<S>(
        self,
        base: ResolvedIndex,
        index_prefix: String,
        stream: S,
    ) -> Result<ShardBuildOutcome, lakesoul_vector::RabitqError>
    where
        S: futures::Stream<Item = crate::Result<arrow_array::RecordBatch>>,
    {
        let mut stream = Box::pin(stream);
        let mut codec: Option<KeyCodec> = None;
        let mut builder: Option<IvfRabitqBuilder> = None;
        let mut source_keys = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let cdc_column = self.cdc_column.clone();
        // The loaded index carries no selector path; remember the base's so the
        // published header stays byte-identical to the base capture, matching
        // the materialized incremental path.
        let mut base_selector_path: Option<String> = None;
        let mut batch_count = 0usize;
        let mut total_vectors = 0usize;
        while let Some(batch) = {
            self.read_timing.begin_read();
            let next = stream.next().await;
            self.read_timing.end_read();
            next
        } {
            let batch = batch.map_err(|error| {
                RabitqError::Io(format!("Failed to read incremental stream: {error}"))
            })?;
            if batch.num_rows() == 0 {
                continue;
            }
            self.read_timing.batch();
            if codec.is_none() {
                let layout =
                    KeyLayout::from_schema(batch.schema().as_ref(), &self.pk_columns)
                        .map_err(|error| {
                            RabitqError::Io(format!("key layout: {error}"))
                        })?;
                let keys = KeyCodec::new(layout)
                    .map_err(|error| RabitqError::Io(format!("key codec: {error}")))?;
                let header = IndexHeader::deserialize(&base.header)?;
                if header.key_kind != keys.kind_hash() {
                    return Err(RabitqError::InvalidPersistence(
                        "vector key layout changed; a rebuild from the complete shard snapshot is required",
                    ));
                }
                base_selector_path = header.selector_path.clone();
                let segments = base.segments_as::<SegmentEntry>().map_err(|error| {
                    RabitqError::Io(format!("invalid base segments: {error}"))
                })?;
                let input = IndexStore::new(self.store.clone(), index_prefix.clone());
                builder = Some(IvfRabitqBuilder::load(&input, &header, &segments).await?);
                codec = Some(keys);
            }
            let codec = codec.as_ref().expect("non-empty stream initialized codec");
            // The extractor intentionally omits NULL vectors. All source keys
            // must still mask old indexed copies, just as read_batches does.
            for key in self
                .read_timing
                .decode(|| codec.encode_batch(&batch))
                .map_err(|error| RabitqError::Io(format!("source keys: {error}")))?
            {
                if seen.insert(key.clone()) {
                    source_keys.push(key);
                }
            }
            let vectors = self
                .read_timing
                .decode(|| -> crate::Result<IdAndVecBatch> {
                    let visible = visible_vector_batch(&batch, cdc_column.as_deref())?;
                    extract_vector_batch(
                        &visible,
                        codec,
                        &self.config.column_name,
                        self.config.dim,
                    )
                })
                .map_err(|error| RabitqError::Io(format!("extract vectors: {error}")))?;
            batch_count += 1;
            total_vectors += vectors.ids.len();
            builder
                .as_mut()
                .expect("non-empty stream initialized builder")
                .insert_batch(vectors)?;
        }
        let Some(builder) = builder else {
            // An empty visible source preserves the base header and writes no
            // segment, matching the original no-batch path.
            return Ok(ShardBuildOutcome {
                index_prefix,
                header: base.header,
                new_segments: Vec::new(),
                upserted_keys: source_keys,
            });
        };
        if std::env::var("LAKESOUL_VECTOR_BUCKET_TIMING").is_ok_and(|value| value == "1")
        {
            eprintln!(
                "VECTOR_INCREMENTAL_INPUT mode=streaming batches={batch_count} vectors={total_vectors}"
            );
        }
        // source_keys already retains the public mutation result. Release the
        // duplicate membership set before segment serialization/IO peaks.
        drop(seen);
        let output = self.output_store(&index_prefix);
        let (mut header, mut new_segments, _inserted_keys) =
            builder.flush_with_mutations(&output).await?;
        header.selector_path = base_selector_path;
        for segment in &mut new_segments {
            segment.data_files = self.file_paths.clone();
        }
        self.rebase_output_segments(&mut new_segments);
        Ok(ShardBuildOutcome {
            index_prefix,
            header: header.serialize(),
            new_segments,
            upserted_keys: source_keys,
        })
    }

    /// Files of this shard that the current base commit does not cover.
    ///
    /// Falls back to every file when there is no base, when the base segment
    /// list is unreadable, or when legacy segments carry no coverage info -
    /// correctness first, optimization only when provable.
    fn delta_input_files(&self) -> Vec<String> {
        let Some(base) = &self.base else {
            return self.file_paths.clone();
        };
        let Ok(segments) = base.segments_as::<lakesoul_vector::SegmentEntry>() else {
            return self.file_paths.clone();
        };
        let mut covered: std::collections::HashSet<&str> =
            std::collections::HashSet::new();
        for segment in &segments {
            for file in &segment.data_files {
                covered.insert(file.as_str());
            }
        }
        if covered.is_empty() {
            return self.file_paths.clone();
        }
        self.file_paths
            .iter()
            .filter(|file| !covered.contains(file.as_str()))
            .cloned()
            .collect()
    }

    #[allow(clippy::type_complexity)]
    fn read_batches_for<'a>(
        &'a self,
        files: &'a [String],
    ) -> LocalBoxFuture<
        'a,
        crate::Result<(
            Option<KeyCodec>,
            Vec<IdAndVecBatch>,
            Vec<lakesoul_vector::IndexKey>,
        )>,
    > {
        Box::pin(Self::read_batches_impl(self, files))
    }

    /// Read the shard's rows and build the key codec from the data schema.
    ///
    /// Return every visible source key too: vector-null updates must mask old
    /// encoded copies even though the extractor emits no replacement vector.
    /// Returns `(None, [], [])` when the shard's data files hold no rows.
    #[allow(clippy::type_complexity)]
    fn read_batches<'a>(
        &'a self,
    ) -> LocalBoxFuture<
        'a,
        crate::Result<(
            Option<KeyCodec>,
            Vec<IdAndVecBatch>,
            Vec<lakesoul_vector::IndexKey>,
        )>,
    > {
        let future: LocalBoxFuture<
            'a,
            crate::Result<(
                Option<KeyCodec>,
                Vec<IdAndVecBatch>,
                Vec<lakesoul_vector::IndexKey>,
            )>,
        > = Box::pin(Self::read_batches_impl(self, &self.file_paths));
        future
    }

    async fn read_batches_impl(
        &self,
        files: &[String],
    ) -> crate::Result<(
        Option<KeyCodec>,
        Vec<IdAndVecBatch>,
        Vec<lakesoul_vector::IndexKey>,
    )> {
        let vec_col = self.config.column_name.clone();
        let dim = self.config.dim;

        let batches = read_shard_batches_with_cdc(
            files,
            &self.pk_columns,
            std::slice::from_ref(&vec_col),
            &self.object_store_options,
            self.default_fs.as_deref(),
            self.cdc_column.clone(),
            self.cdc_filter_deletes,
        )
        .await?;

        let Some(schema) = batches.first().map(|batch| batch.schema()) else {
            return Ok((None, Vec::new(), Vec::new()));
        };
        let codec =
            KeyCodec::new(KeyLayout::from_schema(schema.as_ref(), &self.pk_columns)?)?;
        let mut source_keys = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for batch in &batches {
            for key in codec.encode_batch(batch)? {
                if seen.insert(key.clone()) {
                    source_keys.push(key);
                }
            }
        }
        // Source keys come from every source row (CDC delete tombstones
        // included) so they mask older indexed copies, while vector extraction
        // only sees rows that are not CDC deletes.
        let cdc_column = self.cdc_column.as_deref();
        let batches = batches
            .iter()
            .map(|batch| {
                let visible = visible_vector_batch(batch, cdc_column)?;
                extract_vector_batch(&visible, &codec, &vec_col, dim)
            })
            .collect::<crate::Result<Vec<_>>>()?;
        Ok((Some(codec), batches, source_keys))
    }

    /// Read all rows via LakeSoulReader (handles merge-on-read, CDC, etc.)
    pub async fn read_all_batches(&self) -> crate::Result<Vec<IdAndVecBatch>> {
        Ok(self.read_batches().await?.1)
    }
}

#[cfg(test)]
#[path = "incremental_stream_tests.rs"]
mod incremental_stream_tests;

#[cfg(test)]
mod tests {

    use arrow_array::{FixedSizeListArray, Float32Array, RecordBatch, UInt64Array};
    use arrow_schema::{DataType, Field, Schema};
    use lakesoul_vector::{Metric, RotatorType};
    use object_store::local::LocalFileSystem;

    use super::*;
    use crate::config::LakeSoulIOConfigBuilder;
    use crate::file_format::PhysicalFormat;
    use crate::writer::create_writer_with_io_config;

    #[test]
    fn explicit_destination_is_independent_of_compaction_directories() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let canonical = crate::index::prefix::canonical_index_prefix(
            "/table",
            "p=1",
            0,
            IndexKind::Vector,
            "vec",
        )
        .unwrap();
        let builder = VectorShardIndexBuilder::new(
            store,
            VectorIndexConfig {
                column_name: "vec".into(),
                dim: 2,
                nlist: 1,
                sample_per_centroid: 64,

                ..Default::default()
            },
            vec!["/table/compactdir2/p=1/part-new_0.vortex".into()],
            vec!["id".into()],
            SecretMap::default(),
            None,
        )
        .with_index_prefix(canonical.clone());
        assert_eq!(builder.index_prefix(), canonical);
        assert!(builder.validate_target_prefix().is_ok());
        let builder = builder.with_output_subprefix("_builds/protected").unwrap();
        assert_eq!(builder.index_prefix(), canonical);
        assert_eq!(
            builder.output_store(&canonical).prefix(),
            format!("{canonical}/_builds/protected/")
        );
        let wrong = ResolvedIndex {
            kind: IndexKind::Vector,
            index_prefix: "/table/compactdir2/_vector_index/vec/-5/0".into(),
            commit_id: 1,
            generation: 1,
            version: 1,
            header: Vec::new(),
            segments: serde_json::json!([]),
            mutation_head: None,
            mutation_records: 0,
        };
        assert!(builder.with_base(wrong).validate_target_prefix().is_err());
    }

    #[tokio::test]
    async fn source_keys_include_rows_whose_vectors_are_null() -> crate::Result<()> {
        let temp = tempfile::tempdir()?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new(
                "vec",
                DataType::FixedSizeList(
                    Arc::new(Field::new("item", DataType::Float32, true)),
                    2,
                ),
                true,
            ),
        ]));
        let vectors = FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            2,
            Arc::new(Float32Array::from(vec![1.0, 2.0, 0.0, 0.0])),
            Some(arrow_buffer::NullBuffer::from(vec![true, false])),
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(UInt64Array::from(vec![1, 2])), Arc::new(vectors)],
        )?;
        let mut writer = create_writer_with_io_config(
            LakeSoulIOConfigBuilder::new()
                .with_prefix(temp.path().to_string_lossy().into_owned())
                .with_schema(schema)
                .with_physical_format(PhysicalFormat::VortexCompact)
                .build(),
        )
        .await?;
        writer.write_record_batch(batch).await?;
        let outputs = writer.flush_and_close().await?;
        let builder = VectorShardIndexBuilder::new(
            Arc::new(LocalFileSystem::new()),
            VectorIndexConfig {
                column_name: "vec".into(),
                dim: 2,
                nlist: 1,
                sample_per_centroid: 64,

                ..Default::default()
            },
            outputs.into_iter().map(|out| out.file_path).collect(),
            vec!["id".into()],
            SecretMap::new(),
            None,
        );
        let (codec, vectors, source_keys) = builder.read_batches().await?;
        assert!(codec.is_some());
        assert_eq!(
            source_keys.len(),
            2,
            "null update must invalidate its old key"
        );
        assert_eq!(
            vectors.iter().map(|batch| batch.ids.len()).sum::<usize>(),
            1
        );
        Ok(())
    }

    #[tokio::test]
    async fn read_vector_batches_from_vortex_compact() -> crate::Result<()> {
        let temp_dir = tempfile::tempdir()?;
        let prefix = temp_dir.path().to_string_lossy().into_owned();
        let dim = 2;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new(
                "vec",
                DataType::FixedSizeList(
                    Arc::new(Field::new("item", DataType::Float32, true)),
                    dim,
                ),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![1, 2, 3, 4])),
                Arc::new(FixedSizeListArray::new(
                    Arc::new(Field::new("item", DataType::Float32, true)),
                    dim,
                    Arc::new(Float32Array::from(vec![
                        1.0, 1.5, 2.0, 2.5, 3.0, 3.5, 4.0, 4.5,
                    ])),
                    None,
                )),
            ],
        )?;

        let writer_config = LakeSoulIOConfigBuilder::new()
            .with_prefix(prefix)
            .with_schema(schema)
            .with_physical_format(PhysicalFormat::VortexCompact)
            .build();
        let mut writer = create_writer_with_io_config(writer_config).await?;
        writer.write_record_batch(batch).await?;
        let outputs = writer.flush_and_close().await?;

        let builder = VectorShardIndexBuilder::new(
            Arc::new(LocalFileSystem::new()),
            VectorIndexConfig {
                column_name: "vec".to_string(),
                dim: dim as usize,
                nlist: 2,
                sample_per_centroid: 64,

                total_bits: 7,
                metric: Metric::L2,
                rotator_type: RotatorType::FhtKacRotator,
                seed: 42,
                use_faster_config: true,
                rebuild_mode: "auto".to_string(),
                max_delta_ratio: 1.0,
            },
            outputs.into_iter().map(|output| output.file_path).collect(),
            vec!["id".to_string()],
            SecretMap::new(),
            None,
        );

        let batches = builder.read_all_batches().await?;
        assert_eq!(
            batches.iter().map(|batch| batch.ids.len()).sum::<usize>(),
            4
        );
        assert!(
            batches
                .iter()
                .all(|batch| batch.vectors.len() == batch.ids.len() * dim as usize)
        );
        let canonical = temp_dir
            .path()
            .join("_vector_index/vec/-5/0")
            .to_string_lossy()
            .into_owned();
        let outcome = builder
            .with_index_prefix(canonical.clone())
            .with_output_subprefix("_builds/test-build")
            .unwrap()
            .build()
            .await
            .expect("staged fresh build");
        assert_eq!(outcome.index_prefix, canonical);
        assert!(!outcome.new_segments.is_empty());
        for segment in &outcome.new_segments {
            assert!(segment.segment_filename.starts_with("_builds/test-build/"));
            // A staged publication may pack several segments into one object
            // and reference it as `<pack>#<offset>:<len>`; the file that must
            // exist is the pack object in both cases.
            let object = segment
                .segment_filename
                .split_once('#')
                .map(|(pack, _)| pack)
                .unwrap_or(&segment.segment_filename);
            assert!(
                std::path::Path::new(&canonical).join(object).is_file(),
                "staged object '{object}' must exist under {canonical}",
            );
        }
        let header = IndexHeader::deserialize(&outcome.header).unwrap();
        let source_store = IndexStore::new(Arc::new(LocalFileSystem::new()), canonical);
        IvfRabitqBuilder::load(&source_store, &header, &outcome.new_segments)
            .await
            .expect("canonical catalog paths reopen staged objects");
        Ok(())
    }
}
