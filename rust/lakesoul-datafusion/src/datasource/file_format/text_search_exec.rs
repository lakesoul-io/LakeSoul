// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Physical execution plan that reads text-index candidates for a table.
//!
//! Produced by [`LakeSoulTableProvider::scan`] when the logical plan carries
//! the text-search marker (see
//! [`TextSearchPushdownRule`](crate::planner::text_search_rule::TextSearchPushdownRule)).
//! Each partition/bucket is read through the native [`LakeSoulReader`]
//! configured with the `text_search_*` options, so the reader searches that
//! bucket's Tantivy splits and returns candidate rows.  The exact
//! `text_match` predicate above the scan removes stale candidates, and the
//! `Limit` trims the result.  Queries with residual predicates beyond the
//! search match cannot apply them before top-k, so the planner sets
//! `force_exact`; every bucket then reads exact visible rows and the plan's
//! `FilterExec` filters them before LIMIT (P0-8 correctness fallback).

use lakesoul_common::index::pending_shard_files;
use lakesoul_common::misc::SecretMap;
use std::collections::HashMap;
use std::fmt::Formatter;
use std::sync::Arc;

use arrow::array::{Array, Float32Array, Int64Array, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::Column;
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::LexOrdering;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
    metrics::{ExecutionPlanMetricsSet, MetricsSet},
    stream::RecordBatchStreamAdapter,
};
use rootcause::compat::boxed_error::IntoBoxedError;

use lakesoul_common::IndexKind;
use lakesoul_io::config::{
    LakeSoulIOConfig, LakeSoulIOConfigBuilder, OPTION_KEY_FILE_FILTER_PUSHDOWN,
    OPTION_KEY_TEXT_SEARCH_COLUMN, OPTION_KEY_TEXT_SEARCH_EXCLUDED_PKS,
    OPTION_KEY_TEXT_SEARCH_EXPECTED_POSITIONS, OPTION_KEY_TEXT_SEARCH_EXPECTED_STORED,
    OPTION_KEY_TEXT_SEARCH_EXPECTED_TOKENIZER, OPTION_KEY_TEXT_SEARCH_GLOBAL_STATS,
    OPTION_KEY_TEXT_SEARCH_INDEX_ONLY, OPTION_KEY_TEXT_SEARCH_QUERY,
    OPTION_KEY_TEXT_SEARCH_SCORES, OPTION_KEY_TEXT_SEARCH_TOP_K,
    OPTION_KEY_TEXT_SEARCH_VERIFY,
};
use lakesoul_io::execution_trace::instrument_record_batch_stream;
use lakesoul_io::index::commit::ResolvedIndex;
use lakesoul_io::index::{IndexLease, IndexLeaseProvider};
use lakesoul_io::reader::{LakeSoulReader, SyncSendableMutableLakeSoulReader};
use lakesoul_io::text::verify::TEXT_SCORE_FIELD;
use lakesoul_metadata::index_catalog::IndexCatalog;
use lakesoul_text::{
    TextIndexConfig, TextSplitEntry, splits_cover_exactly_for,
    text_cdc_incremental_ready, text_index_only_cover, text_mutation_incremental_ready,
};

use super::vector_search_exec::{
    derive_prefix, file_uri, lease_owner, lease_ttl, scalar_to_string,
};
use crate::udf::text_search_marker::TextSearchRequest;

/// Lazily leases the exact resolved text commit before a cache loader reads
/// object storage.  The lease is held only for that load; cache hits never
/// call this provider.
struct CatalogTextLeaseProvider {
    catalog: IndexCatalog<TextSplitEntry>,
    ttl: std::time::Duration,
    owner: String,
}

impl IndexLeaseProvider for CatalogTextLeaseProvider {
    fn acquire<'a>(
        &'a self,
        index_prefix: &'a str,
        commit_id: i64,
        _generation: u64,
        _version: u64,
    ) -> futures::future::BoxFuture<'a, lakesoul_io::Result<Option<Arc<IndexLease>>>>
    {
        Box::pin(async move {
            let handle = self
                .catalog
                .acquire_lease_at(index_prefix, commit_id, self.ttl, &self.owner)
                .await
                .map_err(|error| {
                    rootcause::report!(
                        "failed to lease text index at '{}': {error}",
                        index_prefix
                    )
                })?;
            Ok(handle.map(|handle| Arc::new(IndexLease::new(handle))))
        })
    }
}

/// Per-bucket reader configuration plus whether the bucket's index is usable.
///
/// `index_usable = false` means the bucket must be read by a regular
/// merge-on-read scan: the index commit is missing, its analyzer header does
/// not match, the commit does not cover every active file yet (pending tail),
/// or the caller forced an exact scan.  For score-ordered queries one unusable
/// bucket sends the whole query through the exact BM25 fallback so corpus
/// statistics and ranking stay global.
/// Resolved view of one text index shard, optionally pre-resolved in a batch.
type ResolvedTextView =
    Option<Arc<lakesoul_metadata::index_catalog::IndexCommitView<TextSplitEntry>>>;

struct ReaderConfig {
    config: LakeSoulIOConfig,
    index_usable: bool,
    /// Present when the shard's prefix splits cover only a non-empty prefix
    /// of the active files and the remaining files are an unindexed tail that
    /// can be scanned exactly and merged with the prefix candidates
    /// (append-only hybrid path).  A healthy bucket joining a mixed
    /// healthy+pending hybrid carries an empty tail.
    prefix_tail: Option<PrefixTail>,
    /// The bucket is fully covered by a mutation-free index or by a
    /// mutation-backed incremental commit (CDC or non-CDC overlapping plain
    /// upserts) and can join a mixed healthy+pending hybrid as an empty-tail
    /// participant.
    hybrid_healthy: bool,
    /// A healthy bucket proves dead-document-free coverage after mutation
    /// filtering for the PK/score index-only fast path: either
    /// `text_index_only_cover` (a single exact split, or a clean append-only
    /// non-CDC multi-split chain), or a commit whose mutation chain
    /// (`text_mutation_incremental_ready`) hides stale base documents before
    /// top-k.  A wide projection may only reuse the index-only ranking for
    /// healthy participants when this holds; a legacy/overlapping non-CDC
    /// multi-split bucket without either proof still needs full-row
    /// rescoring even though its files are exactly partitioned.
    healthy_index_only: bool,
    /// The reader configuration is the PK/score index-only fast path.  A
    /// healthy single-split participant can keep it in a mixed hybrid instead
    /// of being rebuilt for full-row rescoring.
    index_only: bool,
    /// A pending prefix+tail bucket whose covered prefix is a single split
    /// with exact, mutation-free coverage.  The prefix shard can answer with
    /// PK/score index-only candidates (scored against the shared hybrid
    /// statistics); only the unindexed tail is read as full rows.
    prefix_index_only: bool,
}

/// An unindexed tail merged with a covered prefix shard.
struct PrefixTail {
    /// Active files not covered by the resolved prefix shard.  Empty when a
    /// healthy bucket participates in a mixed healthy+pending hybrid.
    tail_files: Vec<PartitionedFile>,
    /// Resolved prefix shard; its coverage and proof stay untouched.
    shard: ResolvedIndex,
    /// Whether the covered prefix has the dead-document-free clean proof:
    /// one exact-cover split, or a complete non-CDC append-only multi-split
    /// chain that exactly covers the prefix files.  Pending full-row (wide
    /// projection) prefixes narrow their reader to the covered files only
    /// under this proof; non-clean multi-split prefixes read all active files
    /// instead.  Both accept touched-set exclusions for tail-touched PKs;
    /// untouched dead documents in a non-clean prefix keep the candidate-budget
    /// boundary.
    clean_prefix: bool,
}

/// Batches read by the append-only prefix+tail hybrid, ready for exact global
/// BM25 scoring against `stats`.
struct HybridBatches {
    /// Full rows from full-row prefix participants plus deduplicated tail
    /// rows.  The reader score column is not included; scores are recomputed
    /// exactly.  Index-only prefix/healthy participants are *not* in these
    /// rows.
    batches: Vec<arrow::record_batch::RecordBatch>,
    /// Global live statistics: prefix shard statistics plus live tail rows,
    /// merged across all buckets.  Mutation-free clean prefixes contribute
    /// inclusive statistics (which equal live); mutation-backed CDC prefixes
    /// exclude documents hidden by their mutation chain.
    stats: lakesoul_text::CorpusStats,
    /// `(primary key, score)` candidates already scored by index-only
    /// participants (healthy buckets, including mutation-backed CDC commits,
    /// and pending buckets whose covered prefix has an index-only proof,
    /// including a mutation-backed CDC prefix) using the global statistics.
    /// Empty when every bucket contributes full rows for rescoring.
    scored: Vec<(u64, f32)>,
    /// Number of participants that stayed on the index-only path.
    index_only_buckets: usize,
    /// Number of buckets whose tail overlapped the prefix and therefore had
    /// its touched primary keys excluded inside the prefix collector.
    touched_buckets: usize,
    /// Total tail-touched primary keys excluded before top-k truncation.
    touched_keys: usize,
}

/// Outcome of the wide-projection materialised hybrid: every participant was
/// scored as PK/score index-only candidates, and only the ranked top-k
/// current rows were fetched for the requested wide columns.
struct WideHybridOutcome {
    batches: Vec<arrow::record_batch::RecordBatch>,
    hybrid_index_only: usize,
    touched_buckets: usize,
    touched_keys: usize,
    resolve_ms: f64,
    sort_ms: f64,
}

/// Upper bound on tail-touched primary keys passed to the collector filter.
/// A larger touched set keeps the conservative exact fallback; this is an
/// internal guard, not a user parameter.  Full-row (wide-projection) hybrid
/// participants are eligible only when every pending prefix has the clean
/// exact-cover proof below, so the same collector filter can hide stale
/// prefix rows before the full-row read as well.
const MAX_TOUCHED_KEYS: usize = 10_000;

/// Execution plan for the text-index candidate scan.
#[derive(Debug)]
pub struct LakeSoulTextSearchExec {
    /// Output schema: the scan projection (may include materialised partition
    /// columns).
    schema: SchemaRef,
    /// File columns (partition columns excluded).
    file_schema: SchemaRef,
    /// (name, type) of the range partition columns.
    partition_cols: Vec<(String, DataType)>,
    /// One group of files (one partition/bucket) per partition of the scan.
    file_groups: Vec<Vec<PartitionedFile>>,
    /// Values of the partition columns for each file group.
    partition_values: Vec<Vec<ScalarValue>>,
    /// Object store URL used to reconstruct reader file URIs.
    object_store_url: ObjectStoreUrl,
    /// Primary key columns (the text index returns primary key ids).
    primary_keys: Vec<String>,
    /// Object store configuration options (e.g. S3 credentials).
    object_store_options: SecretMap,
    /// CDC change column; when set, delete tombstones are dropped after the
    /// merge-on-read merge.
    cdc_column: String,
    /// Analyzer configuration recovered from the table property.
    config: TextIndexConfig,
    /// Text search parameters.
    text_search: TextSearchRequest,
    /// Catalog used to resolve index commits and lazily lease cache misses.
    catalog: IndexCatalog<TextSplitEntry>,
    /// Runtime metrics.
    metrics: ExecutionPlanMetricsSet,
    /// Plan properties.
    properties: Arc<PlanProperties>,
}

impl LakeSoulTextSearchExec {
    /// Create a new text-search scan plan.
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        schema: SchemaRef,
        file_schema: SchemaRef,
        partition_cols: Vec<(String, DataType)>,
        file_groups: Vec<Vec<PartitionedFile>>,
        partition_values: Vec<Vec<ScalarValue>>,
        object_store_url: ObjectStoreUrl,
        primary_keys: Vec<String>,
        object_store_options: SecretMap,
        cdc_column: String,
        config: TextIndexConfig,
        text_search: TextSearchRequest,
        catalog: IndexCatalog<TextSplitEntry>,
    ) -> DFResult<Self> {
        Ok(Self {
            schema: Arc::clone(&schema),
            file_schema,
            partition_cols,
            file_groups,
            partition_values,
            object_store_url,
            primary_keys,
            object_store_options,
            cdc_column,
            config,
            text_search,
            catalog,
            metrics: ExecutionPlanMetricsSet::new(),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        })
    }

    /// Lazily leases the exact commit a text cache loader is about to read.
    fn lease_provider(&self) -> Arc<dyn IndexLeaseProvider> {
        Arc::new(CatalogTextLeaseProvider {
            catalog: self.catalog.clone(),
            ttl: lease_ttl(),
            owner: lease_owner(),
        })
    }

    /// Corpus-wide BM25 statistics for a plain query spanning several hash
    /// buckets, serialized for the per-bucket readers.
    ///
    /// One bucket's shard statistics would rank documents against only that
    /// bucket; scoring every bucket with the same merged statistics keeps the
    /// final `ORDER BY text_score DESC LIMIT k` comparable across buckets.
    /// Only score-ordered or score-projecting queries need them: a plain
    /// `text_match` filter has no user-visible scores and keeps the existing
    /// shard-local path.  Single-bucket queries never enter here either, so
    /// their scope and cost stay identical to the shard-local path.
    async fn global_text_stats(
        &self,
        configs: &[LakeSoulIOConfig],
    ) -> DFResult<Option<String>> {
        if configs.is_empty()
            || !(self.text_search.order_by || self.text_search.expose_score)
            || !lakesoul_text::is_plain_query(&self.text_search.query)
        {
            return Ok(None);
        }
        let terms = lakesoul_text::query_terms(&self.config, &self.text_search.query)
            .map_err(|error| {
                DataFusionError::Execution(format!(
                    "failed to analyze the text query with the index configuration: {error}"
                ))
            })?;
        if terms.is_empty() {
            return Ok(None);
        }
        // Defensive: exact fallback handles unusable buckets before this call,
        // so a missing shard here should not happen; leave the statistics unset
        // rather than failing a filter-only query.
        if configs.iter().any(|config| {
            config.resolved_index_shards_slice().is_empty()
                || config.files_slice().is_empty()
        }) {
            return Ok(None);
        }
        let first_file = configs
            .iter()
            .find_map(|config| config.files_slice().first().cloned())
            .expect("every config has a file");
        let options = configs[0].object_store_options().clone().into_inner();
        let store = crate::index::store_for_files(&first_file, &options)
            .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        // A single mutation-backed bucket needs live statistics too: its
        // inclusive split statistics still count stale CDC documents and
        // would rank differently from exact live BM25.  Mutation-free
        // single-bucket queries keep their existing local-stats fast path.
        if configs.len() == 1 {
            let resolved = &configs[0].resolved_index_shards_slice()[0];
            let has_mutation = lakesoul_io::text::search::shard_has_mutation_leased(
                &store,
                resolved,
                Some(self.lease_provider()),
            )
            .await
            .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
            if !has_mutation {
                return Ok(None);
            }
        }
        // Collect live shard statistics concurrently; the shared per-commit
        // shard cache means these opens are also reused by the bucket
        // readers.  Clean shards return inclusive statistics, which equal the
        // live corpus because their proof excludes stale documents; CDC
        // mutation-backed shards exclude stale documents through the chain.
        let lease_provider = self.lease_provider();
        let lookups = configs.iter().flat_map(|config| {
            config.resolved_index_shards_slice().iter().map(|resolved| {
                lakesoul_io::text::search::shard_live_stats_leased(
                    &store,
                    resolved,
                    &terms,
                    Some(Arc::clone(&lease_provider)),
                )
            })
        });
        let mut stats = lakesoul_text::CorpusStats::default();
        for shard in futures::future::join_all(lookups).await {
            stats.merge(
                shard.map_err(|error| {
                    DataFusionError::External(error.into_boxed_error())
                })?,
            );
        }
        if stats.num_docs == 0 {
            return Ok(None);
        }
        serde_json::to_string(&stats).map(Some).map_err(|error| {
            DataFusionError::Execution(format!(
                "failed to encode cross-shard text statistics: {error}"
            ))
        })
    }

    fn index_prefixes_for_files(
        &self,
        files: &[PartitionedFile],
        force_scan: bool,
    ) -> Vec<(String, u32)> {
        if force_scan {
            return Vec::new();
        }
        let file_uris: Vec<String> = files
            .iter()
            .map(|f| file_uri(&self.object_store_url, &f.object_meta.location))
            .collect();
        let Some(first) = file_uris.first() else {
            return Vec::new();
        };
        let table_prefix = derive_prefix(first);
        lakesoul_io::index::prefix::derive_index_prefixes(
            &file_uris,
            &table_prefix,
            IndexKind::Text,
            &self.config.column_name,
        )
    }

    /// Build the reader configuration for every bucket.
    fn build_reader_configs(
        &self,
        force_scan: bool,
        allow_prefix_tail: bool,
        hybrid_participant: bool,
    ) -> DFResult<Vec<ReaderConfig>> {
        let mut prefixes = Vec::new();
        for group in &self.file_groups {
            for (prefix, _) in self.index_prefixes_for_files(group, force_scan) {
                if !prefixes.contains(&prefix) {
                    prefixes.push(prefix);
                }
            }
        }
        // Resolve all bucket index commits in one catalog round trip, then
        // build reader configs concurrently.  Text read leases are acquired
        // lazily by the cache loader only on a miss.
        let results = tokio::task::block_in_place(|| {
            lakesoul_io::session::GLOBAL_RUNTIME.block_on(async {
                let resolved_views =
                    self.catalog.resolve_cached_many(&prefixes).await.map_err(
                        |error| {
                            DataFusionError::External(
                                rootcause::report!(
                                    "failed to resolve text index commits: {error}"
                                )
                                .into_boxed_error(),
                            )
                        },
                    )?;
                let lookups = self.file_groups.iter().zip(&self.partition_values).map(
                    |(group, values)| {
                        self.reader_config(
                            group,
                            values,
                            force_scan,
                            allow_prefix_tail,
                            hybrid_participant,
                            None,
                            None,
                            Some(&resolved_views),
                        )
                    },
                );
                Ok::<_, DataFusionError>(futures::future::join_all(lookups).await)
            })
        })?;
        let mut configs = Vec::with_capacity(results.len());
        let mut first_error = None;
        for result in results {
            match result {
                Ok(config) => configs.push(config),
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        if let Some(error) = first_error {
            drop(configs);
            return Err(error);
        }
        Ok(configs)
    }

    /// Store used to validate prefix membership and to load prefix
    /// statistics for the append-only hybrid.  The shard cache derives its
    /// namespace from the store itself, so no separate identity is threaded
    /// through the query path.
    fn hybrid_store(
        &self,
        config: &LakeSoulIOConfig,
    ) -> DFResult<Arc<dyn object_store::ObjectStore>> {
        let first_file = config.files_slice().first().cloned().ok_or_else(|| {
            DataFusionError::Internal("empty text-search file group".into())
        })?;
        let options = config.object_store_options().clone().into_inner();
        crate::index::store_for_files(&first_file, &options)
            .map_err(|error| DataFusionError::External(error.into_boxed_error()))
    }

    /// Read an append-only prefix+tail query: prefix candidates from each
    /// bucket's covered prefix splits plus the exact unindexed tail, scored
    /// later against global live statistics.
    ///
    /// With `keep_healthy_index_only`, healthy buckets whose reader already
    /// uses the PK/score index-only fast path (including CDC commits whose
    /// mutation chain filters stale base documents) join as pre-scored
    /// candidates (scored against the same global statistics) instead of being
    /// rebuilt for full-row rescoring.  Pending buckets whose covered prefix
    /// is a single exact-cover, mutation-free split join the same pre-scored
    /// path, including a pending mutation-backed CDC prefix whose stale
    /// documents the collector hides through the mutation chain; only their
    /// unindexed tail is read as full rows.  A prefix that cannot prove its
    /// covered files (or whose mutation chain is unusable) falls back to the
    /// exact path for that bucket.
    ///
    /// Returns `None` when a tail key overlaps the prefix (the tail may have
    /// updated/deleted an indexed row, which an append-only proof cannot
    /// reconcile), when the plain query has no terms, or when a bucket cannot
    /// participate in the requested mode.  The caller then runs the existing
    /// exact fallback.
    async fn prefix_tail_hybrid(
        &self,
        configs: Vec<ReaderConfig>,
        keep_healthy_index_only: bool,
    ) -> DFResult<Option<HybridBatches>> {
        let terms = lakesoul_text::query_terms(&self.config, &self.text_search.query)
            .map_err(|error| {
                DataFusionError::Execution(format!(
                    "failed to analyze the text query with the index configuration: {error}"
                ))
            })?;
        if terms.is_empty() {
            let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
            drop(configs);
            return Ok(None);
        }
        let bucket_count = configs.len();
        let mut pending_configs: Vec<(usize, LakeSoulIOConfig)> =
            Vec::with_capacity(bucket_count);
        // Every pending prefix can use the touched-set exclusions: a clean
        // prefix reads only its covered files, while a non-clean multi-split
        // prefix reads all active files and the exclusions hide its stale
        // versions of every tail-touched key.  Non-CDC delete/rewrite changes
        // the active file set and fails the exact-cover gate below.
        // Pre-scored PK/score candidates: healthy index-only buckets and
        // pending buckets whose covered prefix has an index-only proof
        // (single exact-cover split or mutation-backed CDC prefix).
        // Keep each bucket's position so tail-touched exclusions can be
        // attached to the right reader configuration.
        let mut scored_configs: Vec<(usize, LakeSoulIOConfig)> =
            Vec::with_capacity(bucket_count);
        let mut tail_configs: Vec<Option<LakeSoulIOConfig>> =
            Vec::with_capacity(bucket_count);
        let mut shards = Vec::with_capacity(bucket_count);
        let mut index_only_buckets = 0usize;
        for (index, config) in configs.into_iter().enumerate() {
            match config {
                ReaderConfig {
                    config: prefix_config,
                    prefix_tail: Some(prefix_tail),
                    prefix_index_only: true,
                    ..
                } => {
                    // Pending single-split prefix: the prefix shard answers
                    // with global-stats PK/score candidates; only the
                    // unindexed tail is read as full rows below.
                    shards.push(prefix_tail.shard);
                    scored_configs.push((index, prefix_config));
                    index_only_buckets += 1;
                    if prefix_tail.tail_files.is_empty() {
                        tail_configs.push(None);
                        continue;
                    }
                    let values = self
                        .partition_values
                        .get(index)
                        .map(Vec::as_slice)
                        .unwrap_or(&[]);
                    let tail_config = self
                        .reader_config(
                            &prefix_tail.tail_files,
                            values,
                            true,
                            false,
                            false,
                            None,
                            None,
                            None,
                        )
                        .await?;
                    tail_configs.push(Some(tail_config.config));
                }
                ReaderConfig {
                    config: prefix_config,
                    prefix_tail: Some(prefix_tail),
                    prefix_index_only: false,
                    ..
                } => {
                    shards.push(prefix_tail.shard);
                    pending_configs.push((index, prefix_config));
                    if prefix_tail.tail_files.is_empty() {
                        // A healthy bucket in a full-row mixed hybrid has no
                        // exact tail; its whole coverage is in the prefix
                        // shard.  It still joins membership/statistics and
                        // full-row rescoring.
                        tail_configs.push(None);
                        continue;
                    }
                    let values = self
                        .partition_values
                        .get(index)
                        .map(Vec::as_slice)
                        .unwrap_or(&[]);
                    let tail_config = self
                        .reader_config(
                            &prefix_tail.tail_files,
                            values,
                            true,
                            false,
                            false,
                            None,
                            None,
                            None,
                        )
                        .await?;
                    tail_configs.push(Some(tail_config.config));
                }
                ReaderConfig {
                    config: healthy_config,
                    prefix_tail: None,
                    hybrid_healthy: true,
                    index_only: true,
                    ..
                } if keep_healthy_index_only => {
                    let shard = healthy_config
                        .resolved_index_shards_slice()
                        .first()
                        .cloned()
                        .ok_or_else(|| {
                            DataFusionError::Internal(
                                "healthy hybrid participant has no resolved index shard"
                                    .to_string(),
                            )
                        })?;
                    shards.push(shard);
                    scored_configs.push((index, healthy_config));
                    index_only_buckets += 1;
                    tail_configs.push(None);
                }
                config => {
                    let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                    drop(pending_configs);
                    drop(scored_configs);
                    drop(config);
                    return Ok(None);
                }
            }
        }

        // CDC tail raw PKs: a visible-row scan drops delete tombstones, so a
        // tail delete would otherwise leave the indexed prefix row visible.
        // Read the tail files again without the CDC predicate (MOR still
        // merges by PK) to recover every key written or deleted by the tail.
        // Non-CDC layouts keep using visible tail rows: deletes there rewrite
        // files and fail the exact-cover gate below.
        let cdc_tail = !self.cdc_column.is_empty();
        let raw_tail_configs: Vec<Option<LakeSoulIOConfig>> = if cdc_tail {
            tail_configs
                .iter()
                .map(|config| {
                    config.as_ref().map(|config| {
                        LakeSoulIOConfigBuilder::from(config.clone())
                            .with_option(lakesoul_io::config::OPTION_KEY_CDC_COLUMN, "")
                            .build()
                    })
                })
                .collect()
        } else {
            vec![None; bucket_count]
        };

        // Read the unindexed tail exactly (tail files only; prefix files stay
        // with their index reader).  Deduplicate each bucket by primary key so
        // membership checks and statistics see the same visible rows as the
        // exact fallback.  Healthy buckets have no tail and keep empty rows.
        let mut tail_indices = Vec::new();
        let mut tail_inputs = Vec::new();
        for (index, config) in tail_configs.into_iter().enumerate() {
            if let Some(config) = config {
                tail_indices.push(index);
                tail_inputs.push(config);
            }
        }
        let tail_batches = if tail_inputs.is_empty() {
            Vec::new()
        } else {
            read_buckets(tail_inputs)?
        };
        let mut tail_rows: Vec<Vec<(u64, Option<String>)>> =
            vec![Vec::new(); bucket_count];
        let mut tail_output = Vec::new();
        for (index, batches) in tail_indices.into_iter().zip(tail_batches) {
            let batches = project_batches(batches, &self.file_schema)?;
            let rows = if batches.is_empty() {
                Vec::new()
            } else {
                let combined =
                    arrow::compute::concat_batches(&self.file_schema, &batches)?;
                let pk_column = self.primary_keys.first().ok_or_else(|| {
                    DataFusionError::Internal(
                        "text search hybrid requires a primary key".to_string(),
                    )
                })?;
                let (rows, row_indices) = collect_visible_text_rows(
                    &combined,
                    pk_column,
                    &self.text_search.column,
                )?;
                if !rows.is_empty() {
                    let indices: UInt64Array =
                        row_indices.iter().map(|row| *row as u64).collect();
                    let deduped = arrow::compute::take_record_batch(&combined, &indices)?;
                    tail_output.push(deduped);
                }
                rows
            };
            tail_rows[index] = rows;
        }

        // Recover every raw primary key of the CDC tail, including delete
        // tombstones and superseded versions that the visible scan removed.
        // Unioning with the visible tail rows keeps inserts and updates too;
        // this set drives both prefix-overlap detection and touched-set
        // exclusions.  Any raw-scan failure falls back to the exact path.
        let mut raw_tail_ids: Vec<Vec<u64>> = vec![Vec::new(); bucket_count];
        if cdc_tail {
            let mut raw_indices = Vec::new();
            let mut raw_inputs = Vec::new();
            for (index, config) in raw_tail_configs.into_iter().enumerate() {
                if let Some(config) = config {
                    raw_indices.push(index);
                    raw_inputs.push(config);
                }
            }
            if !raw_inputs.is_empty() {
                let raw_batches = match read_buckets(raw_inputs) {
                    Ok(batches) => batches,
                    Err(error) => {
                        tracing::debug!(
                            "CDC tail raw PK scan failed; falling back to exact: {error}"
                        );
                        let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                        drop(pending_configs);
                        drop(scored_configs);
                        return Ok(None);
                    }
                };
                let Some(pk_name) = self.primary_keys.first() else {
                    let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                    drop(pending_configs);
                    drop(scored_configs);
                    return Ok(None);
                };
                for (index, batches) in raw_indices.into_iter().zip(raw_batches) {
                    let mut seen = std::collections::BTreeSet::new();
                    for batch in &batches {
                        let Some(pk) = batch.column_by_name(pk_name) else {
                            tracing::debug!(
                                "CDC tail raw scan is missing primary key '{pk_name}'"
                            );
                            let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                            drop(pending_configs);
                            drop(scored_configs);
                            return Ok(None);
                        };
                        if let Some(values) = pk.as_any().downcast_ref::<UInt64Array>() {
                            for row in 0..batch.num_rows() {
                                if !values.is_null(row) {
                                    seen.insert(values.value(row));
                                }
                            }
                        } else if let Some(values) =
                            pk.as_any().downcast_ref::<Int64Array>()
                        {
                            for row in 0..batch.num_rows() {
                                if !values.is_null(row) {
                                    seen.insert(values.value(row) as u64);
                                }
                            }
                        } else {
                            tracing::debug!(
                                "CDC tail raw PK column has an unsupported type"
                            );
                            let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                            drop(pending_configs);
                            drop(scored_configs);
                            return Ok(None);
                        }
                    }
                    raw_tail_ids[index] = seen.into_iter().collect();
                }
            }
        }

        // Append-only proof: no tail primary key may occur in any prefix
        // shard.  Any overlap means a tail row could supersede/delete an
        // indexed document or invalidate its statistics, so fall back exact.
        let store_config = pending_configs
            .first()
            .map(|(_, config)| config)
            .or_else(|| scored_configs.first().map(|(_, config)| config))
            .ok_or_else(|| {
                DataFusionError::Internal(
                    "prefix-tail hybrid has no reader configuration".to_string(),
                )
            })?;
        let store = self.hybrid_store(store_config)?;
        // Tail touched-set: a tail upsert may update a prefix row, so its
        // primary key must be excluded inside the prefix collector before
        // top-k truncation; the exact tail scan supplies the current version.
        // This works for index-only participants and full-row prefixes alike:
        // for non-CDC tails the touched set comes from all visible tail rows
        // (including empty-text rows); for CDC tails it additionally includes
        // every raw tail PK, because a delete tombstone is absent from the
        // visible scan yet must hide the indexed prefix row.  A clean prefix
        // reads only its covered files while a non-clean multi-split prefix
        // reads the active files with the touched PKs excluded.  Oversized
        // touched sets, or non-CDC delete layouts whose active-file coverage
        // no longer matches the prefix shards, keep the conservative
        // overlap/exact fallback.  Non-clean prefixes may still contain
        // physical dead documents of untouched keys, so the existing
        // candidate-budget boundary is unchanged.
        let mut touched_exclusions: Vec<Option<Vec<u64>>> = vec![None; bucket_count];
        let mut touched_buckets = 0usize;
        let mut touched_keys = 0usize;
        let lease_provider = self.lease_provider();
        for (index, (shard, rows)) in shards.iter().zip(&tail_rows).enumerate() {
            let ids: Vec<u64> = if cdc_tail {
                let mut seen = std::collections::BTreeSet::new();
                seen.extend(raw_tail_ids[index].iter().copied());
                seen.extend(rows.iter().map(|(id, _)| *id));
                seen.into_iter().collect()
            } else {
                rows.iter().map(|(id, _)| *id).collect()
            };
            if ids.is_empty() {
                continue;
            }
            let found = match lakesoul_io::text::search::shard_contains_any_ids_leased(
                &store,
                shard,
                &ids,
                Some(Arc::clone(&lease_provider)),
            )
            .await
            {
                Ok(found) => found,
                Err(error) => {
                    // An unreadable/unsupported prefix index must not turn a
                    // query that previously ran an exact fallback into an
                    // error; let the caller rebuild normal configs and scan.
                    tracing::debug!(
                        "prefix-tail membership check failed; falling back to exact: {error}"
                    );
                    let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                    drop(pending_configs);
                    drop(scored_configs);
                    return Ok(None);
                }
            };
            if !found {
                continue;
            }
            if touched_keys.saturating_add(ids.len()) > MAX_TOUCHED_KEYS {
                let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                drop(pending_configs);
                drop(scored_configs);
                return Ok(None);
            }
            touched_buckets += 1;
            touched_keys += ids.len();
            touched_exclusions[index] = Some(ids);
        }

        // Global live statistics: every prefix shard's live documents plus
        // live tail rows.  A mutation-free clean prefix contributes inclusive
        // statistics, which equal live.  A mutation-backed CDC prefix hides
        // its superseded base documents through the mutation chain, so the
        // pending-tail delta-unmerged contract (§5.3/§5.7.2) no longer lets
        // replaced prefix rows pollute avgdl/token counts.  Tail rows are all
        // live, including rows that replace prefix keys; the collector filter
        // still hides stale prefix candidates before top-k.
        let mut stats = lakesoul_text::CorpusStats::default();
        for (index, shard) in shards.iter().enumerate() {
            let lookup = match touched_exclusions[index].as_ref() {
                Some(ids) => {
                    let excluded: std::collections::HashSet<u64> =
                        ids.iter().copied().collect();
                    lakesoul_io::text::search::shard_live_stats_excluding_leased(
                        &store,
                        shard,
                        &terms,
                        &excluded,
                        Some(Arc::clone(&lease_provider)),
                    )
                    .await
                }
                None => {
                    lakesoul_io::text::search::shard_live_stats_leased(
                        &store,
                        shard,
                        &terms,
                        Some(Arc::clone(&lease_provider)),
                    )
                    .await
                }
            };
            let shard_stats = match lookup {
                Ok(shard_stats) => shard_stats,
                Err(error) => {
                    tracing::debug!(
                        "prefix-tail global statistics failed; falling back to exact: {error}"
                    );
                    let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                    drop(pending_configs);
                    drop(scored_configs);
                    return Ok(None);
                }
            };
            stats.merge(shard_stats);
        }
        for rows in &tail_rows {
            let tail_stats =
                lakesoul_text::stats_for_rows(&self.config, rows).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "failed to compute hybrid text corpus statistics: {error}"
                    ))
                })?;
            stats.merge(tail_stats);
        }
        let raw_stats = serde_json::to_string(&stats).map_err(|error| {
            DataFusionError::Execution(format!(
                "failed to encode hybrid text statistics: {error}"
            ))
        })?;
        // Pending prefix readers only need the candidate PK set and current
        // full rows.  Exact rescoring below recomputes BM25 from the text
        // column and the merged statistics, so skip the reader's own scoring
        // and verification pass: stale candidates are dropped by the rescore,
        // and the exact outer `text_match` predicate still applies above.
        let pending_configs = pending_configs
            .into_iter()
            .map(|(index, config)| {
                let config = config
                    .with_runtime_option(OPTION_KEY_TEXT_SEARCH_GLOBAL_STATS, &raw_stats)
                    .with_runtime_option(OPTION_KEY_TEXT_SEARCH_SCORES, "false")
                    .with_runtime_option(OPTION_KEY_TEXT_SEARCH_VERIFY, "false");
                match touched_exclusions[index].as_ref() {
                    Some(ids) => {
                        let raw =
                            ids.iter().map(u64::to_string).collect::<Vec<_>>().join(",");
                        config.with_runtime_option(
                            OPTION_KEY_TEXT_SEARCH_EXCLUDED_PKS,
                            &raw,
                        )
                    }
                    None => config,
                }
            })
            .collect::<Vec<_>>();
        // Pre-scored index-only participants (healthy buckets and single-split
        // pending prefixes) need the same global statistics for their BM25
        // scores; keep the index-only option and PK/score schema so their rows
        // never enter the full-row read/rescore path.
        let scored_configs = scored_configs
            .into_iter()
            .map(|(index, config)| {
                let config = config
                    .with_runtime_option(OPTION_KEY_TEXT_SEARCH_GLOBAL_STATS, &raw_stats);
                match touched_exclusions[index].as_ref() {
                    Some(ids) => {
                        let raw =
                            ids.iter().map(u64::to_string).collect::<Vec<_>>().join(",");
                        config.with_runtime_option(
                            OPTION_KEY_TEXT_SEARCH_EXCLUDED_PKS,
                            &raw,
                        )
                    }
                    None => config,
                }
            })
            .collect::<Vec<_>>();

        // Keep the normal candidate overfetch budget: the prefix may contain
        // physical dead documents from earlier updates, and those stale
        // candidates can occupy top-B slots before verification drops them.
        // The append-only proof only rules out overlaps with *this* tail; it
        // does not make the prefix stats or candidates dead-document free.
        // Tail rows are all scanned, and scores are recomputed below from the
        // prefix candidates plus the complete tail.
        let pending_batches = if pending_configs.is_empty() {
            Vec::new()
        } else {
            match read_buckets(pending_configs) {
                Ok(batches) => batches,
                Err(error) => {
                    tracing::debug!(
                        "prefix-tail candidate read failed; falling back to exact: {error}"
                    );
                    return Ok(None);
                }
            }
        };
        let scored_batches = if scored_configs.is_empty() {
            Vec::new()
        } else {
            match read_buckets(scored_configs) {
                Ok(batches) => batches,
                Err(error) => {
                    tracing::debug!(
                        "index-only hybrid read failed; falling back to exact: {error}"
                    );
                    return Ok(None);
                }
            }
        };
        let scored_batches: Vec<_> = scored_batches.into_iter().flatten().collect();
        let scored = if scored_batches.is_empty() {
            Vec::new()
        } else {
            match extract_index_only_candidates(scored_batches, &self.primary_keys) {
                Ok(scored) => scored,
                Err(error) => {
                    tracing::debug!(
                        "index-only hybrid output was unexpected; falling back to exact: {error}"
                    );
                    return Ok(None);
                }
            }
        };
        let mut combined = Vec::new();
        for batches in pending_batches {
            combined.extend(project_batches(batches, &self.file_schema)?);
        }
        combined.extend(tail_output);
        Ok(Some(HybridBatches {
            batches: combined,
            stats,
            scored,
            index_only_buckets,
            touched_buckets,
            touched_keys,
        }))
    }

    /// Wide-projection hybrid with index-only scoring and ranked-row
    /// materialisation.
    ///
    /// When every participant has the clean prefix/healthy proof, the
    /// PK/score index-only path can rank all candidates against the shared
    /// live statistics without reading or re-tokenising full rows.  A
    /// mutation-backed CDC commit participates because its mutation chain
    /// filters stale base documents before top-k.  Only the global top-k
    /// current rows then need to be fetched for the wide projection (for
    /// example `id, body`).  If any participant is full-row only (non-clean
    /// multi-split prefix or legacy bucket), this returns `None` and the caller
    /// keeps the existing full-row rescore path.
    fn try_wide_materialized_hybrid(
        &self,
        configs: &[ReaderConfig],
        signed_primary_key: bool,
    ) -> DFResult<Option<WideHybridOutcome>> {
        let Some(narrow_schema) =
            wide_scoring_schema(&self.file_schema, &self.primary_keys)
        else {
            return Ok(None);
        };
        // Extend the PK/score index-only scoring path to wide projections in
        // two shapes: a pending tail whose every prefix/healthy participant is
        // clean (including a mutation-backed CDC prefix whose stale documents
        // the mutation chain filters before top-k), or an all-healthy set
        // whose clean proof (or mutation chain) rules out stale documents
        // before top-k.  A non-clean prefix or an unproven chain keeps the
        // existing full-row touched-set/fallback behaviour.
        let has_pending_tail = configs.iter().any(|config| {
            config
                .prefix_tail
                .as_ref()
                .is_some_and(|tail| !tail.tail_files.is_empty())
        });
        let all_healthy_clean = !configs.is_empty()
            && configs.iter().all(|config| {
                config.hybrid_healthy
                    && config.healthy_index_only
                    && config.prefix_tail.is_none()
            });
        if !has_pending_tail && !all_healthy_clean {
            return Ok(None);
        }
        let mut narrow_configs = Vec::with_capacity(configs.len());
        for config in configs {
            if !config.index_usable
                || config.config.resolved_index_shards_slice().len() != 1
            {
                return Ok(None);
            }
            // Reuse the already-resolved shard, files and text
            // options from the wide config: only the reader schema and the
            // index-only switches differ.  This avoids resolving the index
            // and leasing it a second time for the same query.
            let scoring_config = LakeSoulIOConfigBuilder::from(config.config.clone())
                .with_schema(Arc::clone(&narrow_schema))
                .with_option(OPTION_KEY_TEXT_SEARCH_INDEX_ONLY, "true")
                .with_option(
                    OPTION_KEY_TEXT_SEARCH_EXPECTED_TOKENIZER,
                    self.config.tokenizer.clone(),
                )
                .with_option(
                    OPTION_KEY_TEXT_SEARCH_EXPECTED_POSITIONS,
                    self.config.with_positions.to_string(),
                )
                .with_option(
                    OPTION_KEY_TEXT_SEARCH_EXPECTED_STORED,
                    self.config.stored.to_string(),
                )
                .build();
            let narrow = match &config.prefix_tail {
                Some(prefix_tail)
                    if prefix_tail.clean_prefix && !prefix_tail.tail_files.is_empty() =>
                {
                    ReaderConfig {
                        config: scoring_config,
                        index_usable: true,
                        prefix_tail: Some(PrefixTail {
                            tail_files: prefix_tail.tail_files.clone(),
                            shard: prefix_tail.shard.clone(),
                            clean_prefix: true,
                        }),
                        hybrid_healthy: false,
                        healthy_index_only: false,
                        index_only: false,
                        prefix_index_only: true,
                    }
                }
                // A non-clean pending prefix has no index-only proof for the
                // collector; keep the full-row path.
                Some(_) => return Ok(None),
                // Only a clean healthy participant can be ranked index-only.
                // A disjoint but overlapping multi-split healthy bucket has
                // `healthy_index_only = false` and must keep full-row rescoring.
                None if config.hybrid_healthy && config.healthy_index_only => {
                    ReaderConfig {
                        config: scoring_config,
                        index_usable: true,
                        prefix_tail: None,
                        hybrid_healthy: true,
                        healthy_index_only: true,
                        index_only: true,
                        prefix_index_only: false,
                    }
                }
                None => return Ok(None),
            };
            narrow_configs.push(narrow);
        }
        if !narrow_configs.iter().all(is_narrow_hybrid_participant) {
            return Ok(None);
        }
        let hybrid_started = std::time::Instant::now();
        let hybrid = tokio::task::block_in_place(|| {
            lakesoul_io::session::GLOBAL_RUNTIME
                .block_on(self.prefix_tail_hybrid(narrow_configs, true))
        })?;
        let resolve_ms = hybrid_started.elapsed().as_secs_f64() * 1000.0;
        let Some(hybrid) = hybrid else {
            return Ok(None);
        };
        if hybrid.index_only_buckets != self.file_groups.len() {
            // The scoring configs should have made every bucket index-only;
            // if not, let the caller use the full-row hybrid path.
            return Ok(None);
        }
        let hybrid_index_only = hybrid.index_only_buckets;
        let touched_buckets = hybrid.touched_buckets;
        let touched_keys = hybrid.touched_keys;
        let sort_started = std::time::Instant::now();
        let ranked_batches = hybrid_score_batches(
            hybrid,
            &self.config,
            &self.text_search,
            &self.primary_keys,
            &narrow_schema,
            signed_primary_key,
        )?;
        let ranked = extract_index_only_candidates(ranked_batches, &self.primary_keys)?;
        let Some(batches) = self.materialize_ranked_rows(&ranked)? else {
            tracing::debug!(
                "wide materialised hybrid could not fetch the ranked rows; falling back to full-row rescore"
            );
            return Ok(None);
        };
        let sort_ms = sort_started.elapsed().as_secs_f64() * 1000.0;
        Ok(Some(WideHybridOutcome {
            batches,
            hybrid_index_only,
            touched_buckets,
            touched_keys,
            resolve_ms,
            sort_ms,
        }))
    }

    /// Reader schema for the top-k current-row materialisation pass.
    ///
    /// Only the requested table columns plus the primary key (needed for the
    /// ranked-row mapping and the pushed-down `pk IN (...)` filter) are read.
    /// `text_score` is synthesised from the ranking pass rather than read from
    /// disk, so a wide table with extra payload columns does not pay to decode
    /// them just to project a subset.  Returns `None` when the output cannot be
    /// mapped directly onto the file schema (for example an output column
    /// absent from the files, or a type mismatch); the caller then keeps the
    /// full schema, preserving the previous behaviour.
    fn materialization_reader_schema(
        file_schema: &SchemaRef,
        output_schema: &SchemaRef,
        primary_keys: &[String],
    ) -> Option<SchemaRef> {
        let mut fields =
            Vec::with_capacity(output_schema.fields().len() + primary_keys.len());
        let mut seen = std::collections::HashSet::new();
        for field in output_schema.fields() {
            if field.name() == TEXT_SCORE_FIELD {
                continue;
            }
            let file_field = file_schema.field_with_name(field.name()).ok()?;
            if file_field.data_type() != field.data_type() {
                return None;
            }
            if seen.insert(field.name().to_string()) {
                fields.push(file_field.clone());
            }
        }
        for pk in primary_keys {
            if seen.insert(pk.clone()) {
                let file_field = file_schema.field_with_name(pk).ok()?;
                fields.push(file_field.clone());
            }
        }
        if fields.is_empty() {
            return None;
        }
        Some(Arc::new(Schema::new_with_metadata(
            fields,
            file_schema.metadata().clone(),
        )))
    }

    /// Fetch the current visible rows for the ranked primary keys and project
    /// them onto the executor's wide output schema.
    ///
    /// The scan is a normal merge-on-read pass restricted by a pushed-down
    /// `pk IN (...)` filter, so updates/deletes are resolved by the same
    /// visibility rules as any exact scan.  `None` means at least one ranked
    /// row could not be found (for example the snapshot changed between
    /// scoring and materialisation); the caller then falls back to the
    /// existing full-row hybrid path.
    fn materialize_ranked_rows(
        &self,
        ranked: &[(u64, f32)],
    ) -> DFResult<Option<Vec<arrow::record_batch::RecordBatch>>> {
        if ranked.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let Some(pk_name) = self.primary_keys.first() else {
            return Ok(None);
        };
        let Some(pk_field) = self.file_schema.field_with_name(pk_name).ok() else {
            return Ok(None);
        };
        let pk_type = pk_field.data_type();
        if !matches!(pk_type, DataType::UInt64 | DataType::Int64) {
            return Ok(None);
        }
        let literals: Vec<Expr> = ranked
            .iter()
            .map(|(id, _)| {
                let value = match pk_type {
                    DataType::UInt64 => ScalarValue::UInt64(Some(*id)),
                    DataType::Int64 => ScalarValue::Int64(Some(*id as i64)),
                    _ => unreachable!("primary key type checked above"),
                };
                Expr::Literal(value, None)
            })
            .collect();
        let pk_filter = Expr::Column(Column::new_unqualified(pk_name.clone()))
            .in_list(literals, false);
        let materialization_schema = Self::materialization_reader_schema(
            &self.file_schema,
            &self.schema,
            &self.primary_keys,
        );
        let mut configs = Vec::with_capacity(self.file_groups.len());
        for (group, values) in self.file_groups.iter().zip(&self.partition_values) {
            let config = match tokio::task::block_in_place(|| {
                lakesoul_io::session::GLOBAL_RUNTIME.block_on(self.reader_config(
                    group,
                    values,
                    true,
                    false,
                    false,
                    Some(vec![pk_filter.clone()]),
                    materialization_schema.as_ref(),
                    None,
                ))
            }) {
                Ok(config) => config.config,
                Err(error) => {
                    let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                    drop(configs);
                    return Err(error);
                }
            };
            configs.push(config);
        }
        let batches = tokio::task::block_in_place(|| read_buckets(configs))?;
        let flat: Vec<_> = batches
            .into_iter()
            .flatten()
            .filter(|batch| batch.num_rows() > 0)
            .collect();
        if flat.is_empty() {
            return Ok(None);
        }
        let combined = arrow::compute::concat_batches(&flat[0].schema(), &flat)?;
        let pk_array = combined.column_by_name(pk_name).ok_or_else(|| {
            DataFusionError::Execution(format!(
                "materialised text rows are missing primary key '{pk_name}'"
            ))
        })?;
        let mut positions: HashMap<u64, usize> = HashMap::new();
        if let Some(values) = pk_array.as_any().downcast_ref::<UInt64Array>() {
            for row in 0..combined.num_rows() {
                if !values.is_null(row) {
                    positions.insert(values.value(row), row);
                }
            }
        } else if let Some(values) = pk_array.as_any().downcast_ref::<Int64Array>() {
            for row in 0..combined.num_rows() {
                if !values.is_null(row) {
                    positions.insert(values.value(row) as u64, row);
                }
            }
        } else {
            return Ok(None);
        }
        let mut matched = Vec::with_capacity(ranked.len());
        for (id, score) in ranked {
            let Some(row) = positions.get(id).copied() else {
                tracing::debug!(
                    primary_key = %id,
                    "ranked row missing from the materialised text scan"
                );
                return Ok(None);
            };
            matched.push((*id, *score, row));
        }
        let projected = project_scored_rows(&combined, &matched, &self.schema)?;
        Ok(Some(projected))
    }

    /// Build the native reader configuration for one file group.
    ///
    /// With `force_scan` the index is not resolved at all: the reader performs
    /// a regular merge-on-read scan and the query executor scores/filters the
    /// visible rows itself.  That is the exact fallback used when a shard has
    /// no usable index.
    #[allow(clippy::too_many_arguments)]
    async fn reader_config(
        &self,
        files: &[PartitionedFile],
        partition_values: &[ScalarValue],
        force_scan: bool,
        allow_prefix_tail: bool,
        hybrid_participant: bool,
        extra_filters: Option<Vec<Expr>>,
        materialization_schema: Option<&SchemaRef>,
        resolved_views: Option<&HashMap<String, ResolvedTextView>>,
    ) -> DFResult<ReaderConfig> {
        let file_uris = files
            .iter()
            .map(|f| file_uri(&self.object_store_url, &f.object_meta.location))
            .collect::<Vec<_>>();
        let first = file_uris.first().cloned().ok_or_else(|| {
            DataFusionError::Internal("empty text-search file group".into())
        })?;

        let index_prefixes = self.index_prefixes_for_files(files, force_scan);
        let mut resolved_shards = Vec::with_capacity(index_prefixes.len());
        // When the query asks only for the primary key and/or the internal
        // score, use the same narrowed reader schema for every bucket so
        // index-only and verified buckets produce concat-compatible batches.
        // The fast path only ever projects PK/score columns; partitioned scans
        // may project partition columns that the reader materialises, so they
        // stay on the verified path for now.
        let ordered_reader_schema = if !force_scan
            && self.partition_cols.is_empty()
            && (self.text_search.order_by || self.text_search.expose_score)
        {
            index_only_reader_schema(&self.schema, &self.primary_keys)
        } else {
            None
        };
        let mut prefix_tail: Option<PrefixTail> = None;
        let mut prefix_index_only = false;
        let mut hybrid_healthy = false;
        let mut healthy_index_only = false;
        // Narrow, exact-cover fast path: only PK/score projections, one split
        // covering every active file of this bucket, no pending mutations, and
        // a CDC-visible build when the table has a CDC column. Then the index
        // rows are exactly the visible rows at this file snapshot and the
        // reader can skip row reads and verification.
        let mut index_only_eligible = !force_scan
            && self.partition_cols.is_empty()
            && self.text_search.order_by
            && self.primary_keys.len() == 1
            && ordered_reader_schema.is_some();
        let needs_scores = self.text_search.order_by || self.text_search.expose_score;
        let expected_shards = index_prefixes.len();
        // An index-only pending prefix reader must see exactly the files its
        // prefix splits cover: passing the pending tail files would make the
        // reader's exact-cover proof fail and silently send the prefix through
        // verified full-row reads.  The tail is read by a separate scan config
        // below, so narrowing here changes no rows.
        let mut prefix_reader_files: Option<Vec<String>> = None;
        for (index_prefix, _bucket) in index_prefixes {
            let view = match resolved_views.and_then(|views| views.get(&index_prefix)) {
                Some(view) => view.clone(),
                None => self
                    .catalog
                    .resolve_cached(&index_prefix)
                    .await
                    .map_err(|error| {
                        DataFusionError::External(
                            rootcause::report!(
                                "failed to resolve text index at '{}': {}",
                                index_prefix,
                                error
                            )
                            .into_boxed_error(),
                        )
                    })?
                    .map(Arc::new),
            };
            let Some(view) = view else {
                index_only_eligible = false;
                // A shard without a commit is not usable as an index.  Score
                // queries fail below; filter-only queries fall back to an
                // exact scan for this bucket instead of injecting zero
                // candidates and silently dropping every matching row.
                continue;
            };
            // Never search an index built with a different analyzer: exact
            // verification removes stale candidates but cannot recover rows
            // the old tokenizer failed to match.  Maintenance rebuilds the
            // shard from active files.  Until then this bucket is unusable:
            // filter-only queries scan it exactly, and score queries send the
            // whole query through the exact BM25 fallback.
            let config_matches = serde_json::from_slice::<TextIndexConfig>(&view.header)
                .is_ok_and(|header| header == self.config);
            if !config_matches {
                index_only_eligible = false;
                continue;
            }
            // Readiness: an index commit that does not cover every active file
            // of this bucket misses rows appended/updated after it was built.
            // Verification cannot recover rows the index never saw.  Ordered
            // plain queries may use the prefix+tail hybrid: one or more
            // non-empty, disjoint prefix splits that together prove exact
            // coverage of a non-empty prefix of the active files keep their
            // index path, while the uncovered tail is scanned exactly and
            // merged with exact global BM25 statistics.  Multi-split prefixes
            // are the normal result of incremental catch-up builds.  CDC
            // tables use the same hybrid for a single CDC-visible snapshot
            // prefix or a mutation-backed incremental prefix (base plus
            // deltas whose mutation chain hides stale documents before top-k);
            // the tail's raw PKs (including delete tombstones) are excluded
            // from the prefix before top-k and supplied by the exact tail.
            // A stale or unusable CDC prefix proof, or an overlap the touched
            // set cannot safely exclude, keeps the whole-query exact fallback.
            let full_ready =
                text_index_ready_for_active_files(&file_uris, &view.segments);
            let cdc_column =
                (!self.cdc_column.is_empty()).then_some(self.cdc_column.as_str());
            let mut prefix_tail_files: Option<(Vec<PartitionedFile>, bool)> = None;
            let mut cdc_prefix_ready = false;
            if !full_ready {
                if allow_prefix_tail
                    && expected_shards == 1
                    && self.partition_cols.is_empty()
                    && !view.segments.is_empty()
                {
                    let pending = pending_shard_files(&file_uris, &view.segments);
                    let covered = file_uris
                        .iter()
                        .filter(|file| !pending.contains(file))
                        .cloned()
                        .collect::<Vec<_>>();
                    // A CDC prefix must prove its covered files under the
                    // current change column: either one CDC-visible snapshot
                    // split, or a base plus mutation-backed deltas whose
                    // mutation chain filters stale base documents before top-k
                    // (`text_cdc_incremental_ready`).  A non-CDC mutation-backed
                    // prefix has the same stale-document problem on overlapping
                    // plain upserts and uses the shared mutation proof; an
                    // append-only or legacy prefix keeps the exact-cover rules.
                    let mutation_prefix = !covered.is_empty()
                        && cdc_column.is_none()
                        && view.mutation_head.is_some()
                        && view.mutation_records > 0
                        && text_mutation_incremental_ready(
                            &view.segments,
                            &covered,
                            None,
                            view.mutation_head.as_deref(),
                            view.mutation_records,
                            view.version,
                        );
                    let prefix_proof = if cdc_column.is_some() {
                        !covered.is_empty()
                            && text_cdc_incremental_ready(
                                &view.segments,
                                &covered,
                                cdc_column,
                                view.mutation_head.as_deref(),
                                view.mutation_records,
                                view.version,
                            )
                    } else if mutation_prefix {
                        true
                    } else {
                        splits_cover_exactly_for(&view.segments, &covered, None)
                    };
                    if !pending.is_empty() && !covered.is_empty() && prefix_proof {
                        let tail = files
                            .iter()
                            .filter(|file| {
                                let uri = file_uri(
                                    &self.object_store_url,
                                    &file.object_meta.location,
                                );
                                pending.contains(&uri)
                            })
                            .cloned()
                            .collect::<Vec<_>>();
                        if tail.len() == pending.len() {
                            // A mutation-free single exact-cover split has no
                            // dead documents; a mutation-backed prefix (CDC or
                            // non-CDC overlapping plain upsert) has stale base
                            // documents but the collector filters them through
                            // the mutation chain before top-k.  Either way the
                            // prefix can keep the PK/score index-only reader
                            // schema and be scored against the shared hybrid
                            // statistics.  A non-CDC append-only prefix
                            // qualifies only when every split carries the
                            // clean-chain proof; a legacy overlapping prefix
                            // without a mutation chain still reads full rows
                            // because its older splits may hold dead documents.
                            // A mixed full-row rebuild (hybrid_participant) opts
                            // out for exact full-row rescoring.
                            let prefix_clean = cdc_column.is_some()
                                || mutation_prefix
                                || text_index_only_cover(&view.segments, &covered, None);
                            prefix_index_only = !hybrid_participant
                                && ordered_reader_schema.is_some()
                                && prefix_clean;
                            // A clean pending prefix can be read against its
                            // covered files only, even when the query needs
                            // full rows (wide projection).  The tail is a
                            // separate exact scan and touched-set exclusions
                            // hide any prefix row superseded by the tail.
                            // Non-clean multi-split prefixes keep reading all
                            // active files; touched-set exclusions still hide
                            // tail-touched PKs, while their untouched dead
                            // documents remain within the candidate budget.
                            if prefix_index_only
                                || (allow_prefix_tail && prefix_clean && !tail.is_empty())
                            {
                                prefix_reader_files = Some(covered.clone());
                            }
                            prefix_tail_files = Some((tail, prefix_clean));
                            cdc_prefix_ready = cdc_column.is_some();
                        }
                    }
                }
                if prefix_tail_files.is_none() {
                    index_only_eligible = false;
                    tracing::debug!(
                        index_prefix = %index_prefix,
                        active_files = file_uris.len(),
                        "text index is not query-ready for the active file set"
                    );
                    continue;
                }
                index_only_eligible = false;
            } else {
                // A mutation-free exact-cover commit, or a mutation-backed
                // commit (CDC or non-CDC overlapping plain upsert) whose
                // mutation chain lets the collector hide stale base documents
                // before top-k.  Both can rank index-only for narrow queries
                // and materialise only the global top-k rows for wide ones.
                let mutation_cover = view.mutation_head.is_some()
                    && view.mutation_records > 0
                    && text_mutation_incremental_ready(
                        &view.segments,
                        &file_uris,
                        cdc_column,
                        view.mutation_head.as_deref(),
                        view.mutation_records,
                        view.version,
                    );
                let exact_clean_cover = view.mutation_head.is_none()
                    && view.mutation_records == 0
                    && splits_cover_exactly_for(&view.segments, &file_uris, cdc_column)
                    && (cdc_column.is_none()
                        || (view.segments.len() == 1
                            && view.segments[0]
                                .covers_exactly_for(&file_uris, cdc_column)));
                if allow_prefix_tail
                    && expected_shards == 1
                    && self.partition_cols.is_empty()
                    && (exact_clean_cover || mutation_cover)
                {
                    // This bucket can participate in a mixed healthy+pending
                    // hybrid when another bucket has a pending tail, and an
                    // all-healthy wide query may rank it index-only.  A legacy
                    // overlapping non-CDC multi-split chain without a mutation
                    // chain keeps `healthy_index_only = false` and stays on the
                    // full-row path; mutation-bearing commits (CDC or non-CDC)
                    // are covered because the index-only collector applies
                    // their mutation chain before top-k.
                    hybrid_healthy = true;
                    healthy_index_only =
                        text_index_only_cover(&view.segments, &file_uris, cdc_column)
                            || mutation_cover;
                }
            }
            // CDC identity: candidate verification removes stale rows but
            // cannot recover rows the index filtered out under another change
            // column.  A full-coverage CDC bucket needs a base snapshot under
            // the table's current CDC column, plus mutation-backed delta
            // splits whose coverage partitions the active files.  The query
            // path applies that mutation chain before top-k; a pending CDC
            // bucket instead relies on the single CDC-visible prefix proof
            // plus raw tail touched IDs.  A stale or legacy proof falls back
            // to the exact scan until maintenance rebuilds it.
            let cdc_ready = if prefix_tail_files.is_some() {
                cdc_prefix_ready || cdc_column.is_none()
            } else {
                text_index_cdc_proof_ready(
                    &file_uris,
                    &view.segments,
                    cdc_column,
                    view.mutation_head.as_deref(),
                    view.mutation_records,
                    view.version,
                )
            };
            if !cdc_ready {
                index_only_eligible = false;
                tracing::debug!(
                    index_prefix = %index_prefix,
                    cdc_column = cdc_column.unwrap_or_default(),
                    "text index CDC proof is stale or incomplete; falling back to exact scan"
                );
                continue;
            }
            if index_only_eligible {
                // Single-split exact cover keeps the legacy trust; multi-split
                // commits additionally need the complete non-CDC clean chain.
                let exact_cover =
                    text_index_only_cover(&view.segments, &file_uris, cdc_column);
                let no_mutations =
                    view.mutation_head.is_none() && view.mutation_records == 0;
                // A commit with mutation-backed delta splits (CDC or
                // non-CDC overlapping plain upserts) is exact too: every
                // active file is covered and the collector filters the
                // mutation chain before top-k, so PK/score rows need no
                // full-row verification.
                let mutation_cover = view.mutation_head.is_some()
                    && view.mutation_records > 0
                    && text_mutation_incremental_ready(
                        &view.segments,
                        &file_uris,
                        cdc_column,
                        view.mutation_head.as_deref(),
                        view.mutation_records,
                        view.version,
                    );
                index_only_eligible = (exact_cover && no_mutations) || mutation_cover;
            }
            let segments = serde_json::to_value(&view.segments).map_err(|error| {
                DataFusionError::External(
                    rootcause::report!(
                        "failed to serialize text index splits: {}",
                        error
                    )
                    .into_boxed_error(),
                )
            })?;
            let shard = ResolvedIndex {
                kind: IndexKind::Text,
                index_prefix,
                commit_id: view.commit_id,
                generation: view.generation,
                version: view.version,
                header: view.header.clone(),
                segments,
                mutation_head: view.mutation_head.clone(),
                mutation_records: view.mutation_records,
            };
            if let Some((tail_files, clean_prefix)) = prefix_tail_files {
                prefix_tail = Some(PrefixTail {
                    tail_files,
                    shard: shard.clone(),
                    clean_prefix,
                });
            } else if hybrid_participant && hybrid_healthy {
                prefix_tail = Some(PrefixTail {
                    tail_files: Vec::new(),
                    shard: shard.clone(),
                    clean_prefix: true,
                });
            }
            resolved_shards.push(shard);
        }

        // Only a bucket whose every expected shard resolved with a matching
        // analyzer header may search the index.  `execute` turns an unusable
        // bucket into an exact scan for filter-only queries, or into the
        // whole-query exact BM25 fallback for score/ordered queries.
        let use_index = !force_scan
            && expected_shards > 0
            && resolved_shards.len() == expected_shards;
        index_only_eligible &= use_index && resolved_shards.len() == 1;
        if hybrid_participant {
            // Hybrid participants read full rows for exact rescoring.
            index_only_eligible = false;
        }
        let prefix_index_only = prefix_index_only && use_index;
        let hybrid_healthy = hybrid_healthy && use_index;
        let healthy_index_only = healthy_index_only && use_index;
        // A full-row prefix+tail bucket needs the full schema for exact
        // rescoring; an index-only pending prefix uses the same PK/score
        // projection as the healthy fast path and scores against the shared
        // hybrid statistics.
        let mut reader_schema = if let Some(schema) = materialization_schema {
            Arc::clone(schema)
        } else if prefix_tail.is_some() && !prefix_index_only {
            Arc::clone(&self.file_schema)
        } else {
            Arc::clone(ordered_reader_schema.as_ref().unwrap_or(&self.file_schema))
        };
        if !self.partition_cols.is_empty() {
            // Partition columns are not stored in the data files. The native
            // reader materialises them from `range_partitions` and
            // `default_column_value`, so they must be part of the target
            // schema it is handed. Without this, partitioned text queries
            // failed above the scan with "Unable to get field named <column>".
            let mut fields: Vec<Field> = reader_schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect();
            for (name, data_type) in &self.partition_cols {
                if reader_schema.field_with_name(name).is_err() {
                    fields.push(Field::new(name, data_type.clone(), true));
                }
            }
            reader_schema = Arc::new(Schema::new_with_metadata(
                fields,
                reader_schema.metadata().clone(),
            ));
        }
        // A pending index-only prefix is read against its covered prefix
        // files only; its tail is a separate exact scan in the hybrid.  All
        // other configs read every active file of the bucket.
        let reader_files = prefix_reader_files.unwrap_or(file_uris);
        let mut builder = LakeSoulIOConfigBuilder::default()
            .with_files(reader_files)
            .with_primary_keys(self.primary_keys.clone())
            .with_schema(reader_schema)
            .with_prefix(derive_prefix(&first))
            .with_option(OPTION_KEY_FILE_FILTER_PUSHDOWN, "true");
        if (index_only_eligible || prefix_index_only) && use_index {
            builder = builder
                .with_option(OPTION_KEY_TEXT_SEARCH_INDEX_ONLY, "true")
                .with_option(
                    OPTION_KEY_TEXT_SEARCH_EXPECTED_TOKENIZER,
                    self.config.tokenizer.clone(),
                )
                .with_option(
                    OPTION_KEY_TEXT_SEARCH_EXPECTED_POSITIONS,
                    self.config.with_positions.to_string(),
                )
                .with_option(
                    OPTION_KEY_TEXT_SEARCH_EXPECTED_STORED,
                    self.config.stored.to_string(),
                );
        }
        if !self.cdc_column.is_empty() {
            builder = builder.with_option(
                lakesoul_io::config::OPTION_KEY_CDC_COLUMN,
                self.cdc_column.clone(),
            );
        }

        if !self.partition_cols.is_empty() {
            let partition_schema = Arc::new(Schema::new(
                self.partition_cols
                    .iter()
                    .map(|(name, ty)| {
                        arrow::datatypes::Field::new(name, ty.clone(), true)
                    })
                    .collect::<Vec<_>>(),
            ));
            // The native reader derives its partition schema from the
            // range-partition list and then fills the values from
            // `default_column_value`. Registering only the partition schema
            // left that list empty, so the reader stripped the partition
            // columns and partitioned text scans failed the projection with
            // `Unable to get field named <partition>`.
            builder = builder
                .with_range_partitions(
                    self.partition_cols
                        .iter()
                        .map(|(name, _)| name.clone())
                        .collect(),
                )
                .with_partition_schema(partition_schema);
            for ((name, _), value) in self.partition_cols.iter().zip(partition_values) {
                builder = builder
                    .with_default_column_value(name.clone(), scalar_to_string(value));
            }
        }

        let mut has_path_style_config = false;
        for (k, v) in &self.object_store_options {
            if k == "fs.s3a.path.style.access" {
                has_path_style_config = true;
            }
            builder = builder.with_object_store_option(k.clone(), v.clone());
        }
        if !has_path_style_config {
            builder = builder.with_object_store_option(
                "fs.s3a.path.style.access".to_string(),
                "true".to_string(),
            );
        }

        if let Some(filters) = extra_filters {
            // Deprecated in favour of string/proto filters, but structured
            // PK `IN` filters are the same mechanism the vector payload read
            // already uses for its ranked-row pass.
            #[allow(deprecated)]
            {
                builder = builder.with_filters(filters);
            }
        }
        builder = builder
            .with_resolved_index_shards(resolved_shards)
            .with_index_lease_provider(self.lease_provider());
        if use_index {
            builder = builder
                .with_option(
                    OPTION_KEY_TEXT_SEARCH_COLUMN,
                    self.text_search.column.clone(),
                )
                .with_option(OPTION_KEY_TEXT_SEARCH_QUERY, self.text_search.query.clone())
                // Fetch extra candidates so the exact predicate above and the
                // final LIMIT have margin against stale index entries.
                .with_option(
                    OPTION_KEY_TEXT_SEARCH_TOP_K,
                    self.text_search
                        .top_k
                        .saturating_mul(10)
                        .max(100)
                        .to_string(),
                );
            if needs_scores {
                // Relevance ordering and score projection need the BM25 score
                // of every verified row; requesting scores also enables the
                // verification pass.
                builder = builder.with_option(OPTION_KEY_TEXT_SEARCH_SCORES, "true");
            } else {
                // The exact `text_match` predicate above the scan verifies, so
                // the reader's own pass is redundant here.
                builder = builder.with_option(OPTION_KEY_TEXT_SEARCH_VERIFY, "false");
            }
        }
        // Without index options the reader performs the regular merge-on-read
        // scan (including CDC visibility and partition materialisation).
        Ok(ReaderConfig {
            config: builder.build(),
            index_usable: use_index,
            prefix_tail,
            hybrid_healthy,
            healthy_index_only,
            index_only: index_only_eligible && use_index,
            prefix_index_only,
        })
    }
}

impl ExecutionPlanProperties for LakeSoulTextSearchExec {
    fn output_partitioning(&self) -> &Partitioning {
        &Partitioning::UnknownPartitioning(1)
    }

    fn output_ordering(&self) -> Option<&LexOrdering> {
        None
    }

    fn boundedness(&self) -> Boundedness {
        Boundedness::Bounded
    }

    fn pipeline_behavior(&self) -> EmissionType {
        EmissionType::Incremental
    }

    fn equivalence_properties(&self) -> &EquivalenceProperties {
        self.properties.equivalence_properties()
    }
}

impl LakeSoulTextSearchExec {
    /// The search parameters carried by this scan.
    pub fn text_search(&self) -> &TextSearchRequest {
        &self.text_search
    }

    /// A copy of this scan whose output schema appends the internal BM25
    /// score column.  The physical score-projection rule calls this to serve
    /// `SELECT text_score(column, query)`; the copy requests scores from the
    /// reader, which also enables the exact verification pass.
    pub fn with_exposed_score(&self) -> DFResult<Arc<dyn ExecutionPlan>> {
        let mut fields: Vec<Arc<Field>> = self.schema.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new(
            TEXT_SCORE_FIELD,
            DataType::Float32,
            true,
        )));
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            self.schema.metadata().clone(),
        ));
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let mut text_search = self.text_search.clone();
        text_search.expose_score = true;
        Ok(Arc::new(Self {
            schema,
            file_schema: Arc::clone(&self.file_schema),
            partition_cols: self.partition_cols.clone(),
            file_groups: self.file_groups.clone(),
            partition_values: self.partition_values.clone(),
            object_store_url: self.object_store_url.clone(),
            primary_keys: self.primary_keys.clone(),
            object_store_options: self.object_store_options.clone(),
            cdc_column: self.cdc_column.clone(),
            config: self.config.clone(),
            text_search,
            catalog: self.catalog.clone(),
            metrics: ExecutionPlanMetricsSet::new(),
            properties,
        }))
    }
}

impl ExecutionPlan for LakeSoulTextSearchExec {
    fn name(&self) -> &str {
        "LakeSoulTextSearchExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal(
                "LakeSoulTextSearchExec has no children".to_string(),
            ))
        }
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "LakeSoulTextSearchExec only supports 1 partition, got {partition}"
            )));
        }
        let span = info_span!(
            "text_search_execute",
            partition,
            column = %self.text_search.column,
            top_k = self.text_search.top_k,
            order_by = self.text_search.order_by,
            expose_score = self.text_search.expose_score,
            force_exact = self.text_search.force_exact,
            bucket_group_count = self.file_groups.len(),
            exact_fallback = tracing::field::Empty,
            outcome = tracing::field::Empty,
            output_batches = tracing::field::Empty,
            output_rows = tracing::field::Empty,
            error = tracing::field::Empty,
        );
        let entered = span.enter();
        let profile = std::env::var_os("LAKESOUL_TEXT_SEARCH_PROFILE").is_some();
        let signed_primary_key = self
            .primary_keys
            .first()
            .and_then(|pk| self.file_schema.field_with_name(pk).ok())
            .is_some_and(|field| matches!(field.data_type(), DataType::Int64));

        let resolve_started = std::time::Instant::now();
        // Residual predicates are applied by the plan above the scan, so the
        // candidate path cannot bound them before top-k.  Read exact visible
        // rows instead; P0-8 forbids returning a filtered top-k that may miss
        // matches beyond the candidate budget.
        let force_exact = self.text_search.force_exact;
        // Prefix+tail hybrid: ordered plain queries on unpartitioned,
        // single-PK tables.  Non-CDC tails rely on exact-cover/clean proofs;
        // CDC tables participate when the covered prefix is one CDC-visible
        // snapshot split or a mutation-backed incremental prefix, and the
        // tail's raw PKs (including tombstones) are used as the touched set.
        // Stale or unprovable CDC prefixes keep the exact fallback.
        let allow_prefix_tail = !force_exact
            && self.partition_cols.is_empty()
            && self.primary_keys.len() == 1
            && self.text_search.order_by
            && lakesoul_text::is_plain_query(&self.text_search.query);
        let t_configs = std::time::Instant::now();
        let mut configs =
            self.build_reader_configs(force_exact, allow_prefix_tail, false)?;
        let mut configs_ms = t_configs.elapsed().as_secs_f64() * 1000.0;
        let any_prefix_tail = configs.iter().any(|config| config.prefix_tail.is_some());
        let any_hybrid_healthy = configs.iter().any(|config| config.hybrid_healthy);
        let mut hybrid_discovery = allow_prefix_tail
            && any_prefix_tail
            && !configs.is_empty()
            && configs.iter().all(|config| {
                config.index_usable
                    && (config.prefix_tail.is_some() || config.hybrid_healthy)
            });
        let wide_projection =
            index_only_reader_schema(&self.schema, &self.primary_keys).is_none();
        // All-healthy wide queries can use the same index-only ranking when
        // every bucket carries the clean proof; non-clean healthy buckets
        // (legacy/overlapping multi-split chains) keep the existing full-row
        // path below.
        let all_healthy_wide = allow_prefix_tail
            && !any_prefix_tail
            && wide_projection
            && !configs.is_empty()
            && configs
                .iter()
                .all(|config| config.index_usable && config.hybrid_healthy);
        // Wide projections can keep the index-only scoring path too: rank
        // the PK/score candidates with the shared hybrid statistics, then
        // materialise only the global top-k current rows for the requested
        // columns.  This is only attempted when every participant has the
        // clean proof; other shapes keep the full-row hybrid below.
        if (hybrid_discovery || all_healthy_wide)
            && wide_projection
            && let Some(outcome) =
                self.try_wide_materialized_hybrid(&configs, signed_primary_key)?
        {
            {
                let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                drop(configs);
            }
            let output_rows: usize =
                outcome.batches.iter().map(|batch| batch.num_rows()).sum();
            if profile {
                eprintln!(
                    "text_search_exec buckets={} force_exact=false exact_fallback=false hybrid=true hybrid_index_only={} wide_materialized=true touched_buckets={} touched_keys={} resolve_ms={:.3} read_ms=0.000 sort_ms={:.3} input_batches=0 input_rows=0 output_rows={}",
                    self.file_groups.len(),
                    outcome.hybrid_index_only,
                    outcome.touched_buckets,
                    outcome.touched_keys,
                    outcome.resolve_ms,
                    outcome.sort_ms,
                    output_rows
                );
            }
            let stream = futures::stream::iter(outcome.batches.into_iter().map(Ok));
            let stream = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                stream,
            )) as SendableRecordBatchStream;
            drop(entered);
            return Ok(instrument_record_batch_stream(stream, span, "text_search"));
        }
        // Healthy single-split participants that already qualify for the
        // PK/score index-only fast path stay on it: their candidates are
        // scored with the shared global statistics and merged with the
        // rescored pending prefix/tail, avoiding full-row reads for the
        // healthy buckets.  Other mixed shapes rebuild all healthy buckets as
        // full-row participants for exact rescoring.
        let keep_healthy_index_only = any_hybrid_healthy
            && self.text_search.order_by
            && configs
                .iter()
                .filter(|config| config.hybrid_healthy)
                .all(|config| config.index_only);
        if allow_prefix_tail && any_prefix_tail {
            if hybrid_discovery && any_hybrid_healthy {
                if !keep_healthy_index_only {
                    // Mixed healthy+pending query: healthy buckets join the
                    // hybrid with an empty tail so every bucket supplies full
                    // rows and live statistics for one global rescore.
                    // Rebuild once with hybrid participants (healthy buckets
                    // otherwise keep their narrow index-only/score schema).
                    {
                        let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                        drop(configs);
                    }
                    configs = self.build_reader_configs(force_exact, true, true)?;
                    if !configs
                        .iter()
                        .all(|config| config.index_usable && config.prefix_tail.is_some())
                    {
                        // The shard changed between the two resolves (for
                        // example maintenance replaced a commit); keep the
                        // previous whole-query exact fallback semantics.
                        {
                            let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                            drop(configs);
                        }
                        configs = self.build_reader_configs(force_exact, false, false)?;
                        hybrid_discovery = false;
                    }
                }
            } else if !hybrid_discovery {
                // Some bucket has no proven prefix+tail coverage and is not a
                // healthy exact-cover participant (legacy, mutation-bearing,
                // missing or mismatched index).  Rebuild normal configs and
                // keep the existing fallback semantics.
                {
                    let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                    drop(configs);
                }
                let t = std::time::Instant::now();
                configs = self.build_reader_configs(force_exact, false, false)?;
                configs_ms = t.elapsed().as_secs_f64() * 1000.0;
            }
        }
        if hybrid_discovery {
            let hybrid_started = std::time::Instant::now();
            let outcome = tokio::task::block_in_place(|| {
                lakesoul_io::session::GLOBAL_RUNTIME
                    .block_on(self.prefix_tail_hybrid(configs, keep_healthy_index_only))
            })?;
            let resolve_ms = hybrid_started.elapsed().as_secs_f64() * 1000.0;
            if let Some(hybrid) = outcome {
                let hybrid_index_only = hybrid.index_only_buckets;
                let touched_buckets = hybrid.touched_buckets;
                let touched_keys = hybrid.touched_keys;
                let sort_started = std::time::Instant::now();
                let batches = hybrid_score_batches(
                    hybrid,
                    &self.config,
                    &self.text_search,
                    &self.primary_keys,
                    &self.schema,
                    signed_primary_key,
                )?;
                let sort_ms = sort_started.elapsed().as_secs_f64() * 1000.0;
                let output_rows: usize =
                    batches.iter().map(|batch| batch.num_rows()).sum();
                if profile {
                    eprintln!(
                        "text_search_exec buckets={} force_exact=false exact_fallback=false hybrid=true hybrid_index_only={} touched_buckets={} touched_keys={} resolve_ms={:.3} read_ms=0.000 sort_ms={:.3} input_batches=0 input_rows=0 output_rows={}",
                        self.file_groups.len(),
                        hybrid_index_only,
                        touched_buckets,
                        touched_keys,
                        resolve_ms,
                        sort_ms,
                        output_rows
                    );
                }
                let stream = futures::stream::iter(batches.into_iter().map(Ok));
                let stream = Box::pin(RecordBatchStreamAdapter::new(
                    Arc::clone(&self.schema),
                    stream,
                )) as SendableRecordBatchStream;
                drop(entered);
                return Ok(instrument_record_batch_stream(stream, span, "text_search"));
            }
            // Preflight rejected the hybrid (tail overlaps the prefix or the
            // query has no plain terms).  Rebuild normal configs so the
            // existing exact BM25 fallback runs.
            let t = std::time::Instant::now();
            configs = self.build_reader_configs(force_exact, false, false)?;
            configs_ms = t.elapsed().as_secs_f64() * 1000.0;
        }
        // A score/ordered query cannot mix buckets with and without an index:
        // its corpus statistics and top-k must be global.  If any bucket is
        // unusable, discard the partial index configuration and read every
        // bucket exactly, then score the complete visible row set in memory.
        // Filter-only queries keep per-bucket fallback: indexed buckets still
        // search, unusable buckets scan rows for the exact predicate above.
        let needs_scores = self.text_search.order_by || self.text_search.expose_score;
        let exact_score_fallback =
            needs_scores && configs.iter().any(|config| !config.index_usable);
        let configs: Vec<LakeSoulIOConfig> = if exact_score_fallback {
            {
                // Drop the partial index configuration with the process-wide
                // runtime entered.
                let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                drop(configs);
            }
            let mut scan_configs = Vec::with_capacity(self.file_groups.len());
            for (group, values) in self.file_groups.iter().zip(&self.partition_values) {
                let config = match tokio::task::block_in_place(|| {
                    lakesoul_io::session::GLOBAL_RUNTIME.block_on(self.reader_config(
                        group, values, true, false, false, None, None, None,
                    ))
                }) {
                    Ok(config) => config.config,
                    Err(error) => {
                        let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                        drop(scan_configs);
                        return Err(error);
                    }
                };
                scan_configs.push(config);
            }
            scan_configs
        } else {
            configs.into_iter().map(|config| config.config).collect()
        };
        span.record("exact_fallback", exact_score_fallback);
        // Multi-bucket SQL queries score every bucket against one statistics
        // set; per-bucket readers inherit it through an internal option.  The
        // statistics load uses the same cached shard snapshots the readers
        // will search, so split files are read once.
        let t_stats = std::time::Instant::now();
        let global_stats = if !exact_score_fallback {
            match tokio::task::block_in_place(|| {
                lakesoul_io::session::GLOBAL_RUNTIME
                    .block_on(self.global_text_stats(&configs))
            }) {
                Ok(stats) => stats,
                Err(error) => {
                    let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
                    drop(configs);
                    return Err(error);
                }
            }
        } else {
            None
        };
        let mut configs = match global_stats {
            Some(raw) => configs
                .into_iter()
                .map(|config| {
                    config.with_runtime_option(OPTION_KEY_TEXT_SEARCH_GLOBAL_STATS, &raw)
                })
                .collect(),
            None => configs,
        };
        let stats_ms = t_stats.elapsed().as_secs_f64() * 1000.0;
        let resolve_ms = resolve_started.elapsed().as_secs_f64() * 1000.0;
        let schema = Arc::clone(&self.schema);

        let read_started = std::time::Instant::now();
        let batches = tokio::task::block_in_place(|| {
            if configs.len() == 1 {
                let config = configs.pop().expect("one config");
                return read_bucket(config);
            }
            std::thread::scope(|scope| {
                let handles: Vec<_> = configs
                    .into_iter()
                    .map(|config| {
                        let span = span.clone();
                        scope.spawn(move || {
                            let _entered = span.enter();
                            read_bucket(config)
                        })
                    })
                    .collect();
                let mut batches: Vec<arrow::record_batch::RecordBatch> = Vec::new();
                for handle in handles {
                    let mut bucket_batches = handle.join().map_err(|_| {
                        DataFusionError::Execution(
                            "text search bucket reader panicked".to_string(),
                        )
                    })??;
                    batches.append(&mut bucket_batches);
                }
                Ok::<_, DataFusionError>(batches)
            })
        })?;
        let read_ms = read_started.elapsed().as_secs_f64() * 1000.0;
        let input_batches = batches.len();
        let input_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        let sort_started = std::time::Instant::now();
        let batches = if exact_score_fallback {
            // Exact BM25 fallback returns every match in score order and
            // leaves residual filters + the final LIMIT to the plan above the
            // scan, so strict predicates are evaluated before LIMIT.
            exact_score_batches(
                batches,
                &self.config,
                &self.text_search,
                &self.primary_keys,
                &schema,
                signed_primary_key,
            )?
        } else if self.text_search.order_by {
            order_by_score(batches, self.text_search.top_k, &schema, &self.primary_keys)?
        } else {
            project_batches(batches, &schema)?
        };
        let sort_ms = sort_started.elapsed().as_secs_f64() * 1000.0;
        let output_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        if profile {
            eprintln!(
                "text_search_exec buckets={} force_exact={} exact_fallback={} resolve_ms={:.3} configs_ms={:.3} stats_ms={:.3} read_ms={:.3} sort_ms={:.3} input_batches={} input_rows={} output_rows={}",
                self.file_groups.len(),
                force_exact,
                exact_score_fallback,
                resolve_ms,
                configs_ms,
                stats_ms,
                read_ms,
                sort_ms,
                input_batches,
                input_rows,
                output_rows
            );
        }
        let stream = futures::stream::iter(batches.into_iter().map(Ok));
        let stream = Box::pin(RecordBatchStreamAdapter::new(schema, stream))
            as SendableRecordBatchStream;
        drop(entered);
        Ok(instrument_record_batch_stream(stream, span, "text_search"))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

impl DisplayAs for LakeSoulTextSearchExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "LakeSoulTextSearchExec(column={}, query={:?}, top_k={}, order_by={}, force_exact={})",
            self.text_search.column,
            self.text_search.query,
            self.text_search.top_k,
            self.text_search.order_by,
            self.text_search.force_exact
        )
    }
}

/// Read several buckets (each through the native reader), preserving order.
fn read_buckets(
    configs: Vec<LakeSoulIOConfig>,
) -> DFResult<Vec<Vec<arrow::record_batch::RecordBatch>>> {
    // Always read on fresh threads: the hybrid helper runs inside
    // `GLOBAL_RUNTIME.block_on`, and `SyncSendableMutableLakeSoulReader`
    // starts its reader with `Runtime::block_on`; calling it on a thread that
    // already drives that runtime would panic.  A scoped thread has no
    // inherited runtime context, exactly like the existing bucket reader
    // threads.
    std::thread::scope(|scope| {
        let handles: Vec<_> = configs
            .into_iter()
            .map(|config| scope.spawn(move || read_bucket(config)))
            .collect();
        let mut results = Vec::with_capacity(handles.len());
        for handle in handles {
            results.push(handle.join().map_err(|_| {
                DataFusionError::Execution(
                    "text search bucket reader panicked".to_string(),
                )
            })??);
        }
        Ok(results)
    })
}

/// Read every visible row of one bucket through the native reader.
///
/// Dropping the reader (and any lazily acquired text index lease release) happens with the
/// process-wide runtime entered: the DataFusion session runtime may shut down
/// before fire-and-forget lease releases run, leaving lease rows behind until
/// TTL expiry.
fn read_bucket(
    config: LakeSoulIOConfig,
) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
    let reader = LakeSoulReader::new(config)
        .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
    let mut sync_reader =
        SyncSendableMutableLakeSoulReader::new_with_global_runtime(reader);
    let result: DFResult<Vec<arrow::record_batch::RecordBatch>> = (|| {
        sync_reader
            .start_blocked()
            .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
        let mut batches = Vec::new();
        while let Some(batch) = sync_reader.next_rb_blocked() {
            let batch =
                batch.map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
            batches.push(batch);
        }
        Ok(batches)
    })();
    let _entered = lakesoul_io::session::GLOBAL_RUNTIME.enter();
    drop(sync_reader);
    result
}

/// Project non-ordered reader batches to the executor's visible schema.
fn project_batches(
    batches: Vec<arrow::record_batch::RecordBatch>,
    schema: &SchemaRef,
) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
    let mut projected = Vec::with_capacity(batches.len());
    for batch in batches {
        if batch.schema() == *schema {
            if batch.num_rows() > 0 {
                projected.push(batch);
            }
            continue;
        }
        let mut columns = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let index = batch.schema().index_of(field.name())?;
            columns.push(Arc::clone(batch.column(index)));
        }
        let batch =
            arrow::record_batch::RecordBatch::try_new(Arc::clone(schema), columns)?;
        if batch.num_rows() > 0 {
            projected.push(batch);
        }
    }
    Ok(projected)
}

/// The reader output schema for the index-only text fast path: the projected
/// PK column plus the internal score column used for ordering. Any other
/// requested column requires the normal row read.
fn index_only_reader_schema(
    exec_schema: &SchemaRef,
    primary_keys: &[String],
) -> Option<SchemaRef> {
    if primary_keys.len() != 1 {
        return None;
    }
    let pk = &primary_keys[0];
    let mut pk_seen = false;
    let mut score_seen = false;
    let mut fields: Vec<Field> = Vec::with_capacity(exec_schema.fields().len() + 1);
    for field in exec_schema.fields() {
        if field.name() == pk {
            if !matches!(field.data_type(), DataType::UInt64 | DataType::Int64) {
                return None;
            }
            pk_seen = true;
            fields.push(field.as_ref().clone());
        } else if field.name() == TEXT_SCORE_FIELD {
            if field.data_type() != &DataType::Float32 {
                return None;
            }
            score_seen = true;
            fields.push(field.as_ref().clone());
        } else {
            return None;
        }
    }
    if !pk_seen {
        return None;
    }
    if !score_seen {
        fields.push(Field::new(TEXT_SCORE_FIELD, DataType::Float32, true));
    }
    Some(Arc::new(Schema::new_with_metadata(
        fields,
        exec_schema.metadata().clone(),
    )))
}

/// Narrow PK/score schema used to score a wide-projection hybrid through the
/// index-only candidate path.  The executor keeps its wide output schema for
/// the later top-k row materialisation.
fn wide_scoring_schema(
    file_schema: &SchemaRef,
    primary_keys: &[String],
) -> Option<SchemaRef> {
    let pk_name = primary_keys.first()?;
    let pk_field = file_schema.field_with_name(pk_name).ok()?.clone();
    if !matches!(pk_field.data_type(), DataType::UInt64 | DataType::Int64) {
        return None;
    }
    Some(Arc::new(Schema::new_with_metadata(
        vec![
            pk_field,
            Field::new(TEXT_SCORE_FIELD, DataType::Float32, true),
        ],
        file_schema.metadata().clone(),
    )))
}

/// A reader config that can participate in the PK/score index-only hybrid:
/// a clean pending prefix (index-only prefix + exact tail) or a fully covered
/// healthy bucket that stayed on the index-only fast path.
fn is_narrow_hybrid_participant(config: &ReaderConfig) -> bool {
    config.index_usable
        && match config.prefix_tail {
            Some(_) => config.prefix_index_only,
            None => config.hybrid_healthy && config.index_only,
        }
}

/// Merge the per-bucket batches into one batch ordered by BM25 score and
/// truncated to the global `top_k`, then project to `output_schema` (which
/// drops the internal score column).
///
/// Ties are broken by the primary-key columns ascending (all of them, in
/// order) so the global top-k is deterministic and matches the Python ordered
/// scan's ranking.
fn order_by_score(
    batches: Vec<arrow::record_batch::RecordBatch>,
    top_k: usize,
    output_schema: &SchemaRef,
    primary_keys: &[String],
) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
    let batches: Vec<_> = batches
        .into_iter()
        .filter(|batch| batch.num_rows() > 0)
        .collect();
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let score_index =
        batches[0]
            .schema()
            .index_of(TEXT_SCORE_FIELD)
            .map_err(|error| {
                DataFusionError::Execution(format!(
                    "text search score column missing from the scan output: {error}"
                ))
            })?;
    let combined = arrow::compute::concat_batches(&batches[0].schema(), &batches)?;
    let mut sort_columns = vec![arrow::compute::SortColumn {
        values: Arc::clone(combined.column(score_index)),
        options: Some(arrow::compute::SortOptions {
            descending: true,
            nulls_first: false,
        }),
    }];
    for primary_key in primary_keys {
        if let Ok(pk_index) = combined.schema().index_of(primary_key) {
            sort_columns.push(arrow::compute::SortColumn {
                values: Arc::clone(combined.column(pk_index)),
                options: Some(arrow::compute::SortOptions {
                    descending: false,
                    nulls_first: false,
                }),
            });
        }
    }
    let indices = arrow::compute::lexsort_to_indices(&sort_columns, None)?;
    let limit = top_k.min(indices.len());
    let sorted = arrow::compute::take_record_batch(&combined, &indices.slice(0, limit))?;
    let mut columns = Vec::with_capacity(output_schema.fields().len());
    for field in output_schema.fields() {
        let index = sorted.schema().index_of(field.name())?;
        columns.push(Arc::clone(sorted.column(index)));
    }
    Ok(vec![arrow::record_batch::RecordBatch::try_new(
        Arc::clone(output_schema),
        columns,
    )?])
}

/// Deduplicated `(primary key, text)` rows plus each row's batch position.
type VisibleTextRows = (Vec<(u64, Option<String>)>, Vec<usize>);

/// Whether a committed text shard can answer queries for a bucket's active
/// files.
///
/// An index commit that does not cover every active file (a pending tail
/// from deferred/lagging maintenance) cannot see rows appended or updated
/// after it was built; verification only removes stale candidates, so such a
/// shard must be treated as unusable and the query falls back to the exact
/// path.  Commits written before coverage tracking carry no file lists
/// (`data_files` empty): they keep the previous behavior and stay usable.  An
/// empty commit with active files is never ready.  The split sequence must
/// also form complete, well-formed build groups: a truncated multi-part build
/// still lists every `data_files` entry on its remaining parts, so a union of
/// the recorded coverage would otherwise treat it as ready and silently omit
/// the documents stored in the missing parts.
fn text_index_ready_for_active_files(
    active_files: &[String],
    segments: &[TextSplitEntry],
) -> bool {
    if segments.is_empty() {
        return active_files.is_empty();
    }
    if !lakesoul_text::text_split_groups_valid(segments) {
        return false;
    }
    if !segments
        .iter()
        .any(|segment| !segment.data_files.is_empty())
    {
        return true;
    }
    pending_shard_files(active_files, segments).is_empty()
}

/// Whether a CDC table's committed text shard was proven against the current
/// CDC visibility identity.
///
/// A candidate search can discard stale rows, but it cannot recover rows the
/// build omitted.  If the table's `lakesoul_cdc_change_column` changed after
/// the split was built (or the split predates CDC proofs), the index may have
/// filtered rows that are now visible, or indexed rows that are now hidden.
/// Trust only one full-cover split that attests CDC visibility for the current
/// change column and has no pending mutation chain.  Non-CDC tables keep the
/// existing behavior; legacy non-CDC coverage semantics stay unchanged.
fn text_index_cdc_proof_ready(
    active_files: &[String],
    segments: &[TextSplitEntry],
    cdc_column: Option<&str>,
    mutation_head: Option<&str>,
    mutation_records: u32,
    commit_version: u64,
) -> bool {
    let Some(column) = cdc_column else {
        return true;
    };
    lakesoul_text::text_cdc_incremental_ready(
        segments,
        active_files,
        Some(column),
        mutation_head,
        mutation_records,
        commit_version,
    )
}

/// Extract the visible rows of a merge-on-read scan for exact text scoring.
///
/// Returns the deduplicated `(primary key, text)` rows in first-seen order and
/// the row position of each row in `batch`.  A primary key that appears more
/// than once (for example a moved partition during CDC) keeps its last
/// occurrence, which is the same "last version wins" rule the merge uses.
fn collect_visible_text_rows(
    batch: &arrow::record_batch::RecordBatch,
    pk_column: &str,
    text_column: &str,
) -> DFResult<VisibleTextRows> {
    let pk_index = batch.schema().index_of(pk_column).map_err(|error| {
        DataFusionError::Execution(format!(
            "text search exact fallback cannot find primary key '{pk_column}': {error}"
        ))
    })?;
    let text_index = batch.schema().index_of(text_column).map_err(|error| {
        DataFusionError::Execution(format!(
            "text search exact fallback cannot find text column '{text_column}': {error}"
        ))
    })?;
    let pk_values = batch.column(pk_index);
    let pk_values: Vec<Option<u64>> =
        if let Some(array) = pk_values.as_any().downcast_ref::<UInt64Array>() {
            (0..batch.num_rows())
                .map(|row| (!array.is_null(row)).then(|| array.value(row)))
                .collect()
        } else if let Some(array) = pk_values.as_any().downcast_ref::<Int64Array>() {
            (0..batch.num_rows())
                .map(|row| (!array.is_null(row)).then(|| array.value(row) as u64))
                .collect()
        } else {
            return Err(DataFusionError::Execution(format!(
                "text search exact fallback requires an Int64 or UInt64 primary key; \
             '{pk_column}' has type {:?}",
                pk_values.data_type()
            )));
        };
    let text_values = arrow::compute::cast(batch.column(text_index), &DataType::Utf8)?;
    let text_values = text_values.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
        DataFusionError::Execution(format!(
            "text search exact fallback requires a string column; '{text_column}' has type {:?}",
            batch.column(text_index).data_type()
        ))
    })?;

    let mut rows: Vec<(u64, Option<String>)> = Vec::new();
    let mut row_indices: Vec<usize> = Vec::new();
    let mut positions: HashMap<u64, usize> = HashMap::new();
    for (row, pk) in pk_values.iter().enumerate() {
        let Some(pk) = *pk else {
            continue;
        };
        let text = if text_values.is_null(row) {
            None
        } else {
            Some(text_values.value(row).to_string())
        };
        if let Some(position) = positions.get(&pk) {
            rows[*position].1 = text;
            row_indices[*position] = row;
        } else {
            positions.insert(pk, rows.len());
            rows.push((pk, text));
            row_indices.push(row);
        }
    }
    Ok((rows, row_indices))
}

/// Exact whole-query BM25 fallback: score all visible rows and return every
/// match sorted by `(score desc, pk asc)`.
///
/// The planner removes the relevance sort but leaves any residual filter and
/// the final `LIMIT` above the scan.  Returning all matches in score order
/// lets that residual `FilterExec` run before `LIMIT`, so strict predicates
/// cannot lose rows that the candidate budget of an index path would have
/// truncated.  Plain queries use the shared statistics/scorer directly;
/// explicit syntax uses the in-memory Tantivy verifier over the same complete
/// row set, which gives it global statistics as well.
fn exact_score_batches(
    batches: Vec<arrow::record_batch::RecordBatch>,
    config: &TextIndexConfig,
    text_search: &TextSearchRequest,
    primary_keys: &[String],
    output_schema: &SchemaRef,
    signed_primary_key: bool,
) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
    let batches: Vec<_> = batches
        .into_iter()
        .filter(|batch| batch.num_rows() > 0)
        .collect();
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let schema = batches[0].schema();
    let combined = arrow::compute::concat_batches(&schema, &batches)?;
    let pk_column = primary_keys.first().ok_or_else(|| {
        DataFusionError::Internal(
            "text search exact fallback requires a primary key".to_string(),
        )
    })?;
    let (rows, row_indices) =
        collect_visible_text_rows(&combined, pk_column, &text_search.column)?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let scores = if lakesoul_text::is_plain_query(&text_search.query) {
        let stats = lakesoul_text::stats_for_rows(config, &rows).map_err(|error| {
            DataFusionError::Execution(format!(
                "failed to compute exact text corpus statistics: {error}"
            ))
        })?;
        lakesoul_text::bm25_scores(config, &rows, &text_search.query, &stats).map_err(
            |error| {
                DataFusionError::Execution(format!(
                    "failed to score exact text matches: {error}"
                ))
            },
        )?
    } else {
        lakesoul_text::matching_scores_with(config, &rows, &text_search.query, None)
            .map_err(|error| {
                DataFusionError::Execution(format!(
                    "failed to evaluate exact text matches: {error}"
                ))
            })?
    };
    if scores.is_empty() {
        return Ok(Vec::new());
    }
    let mut matched: Vec<(u64, f32, usize)> = rows
        .iter()
        .enumerate()
        .filter_map(|(index, (id, _))| {
            scores
                .get(id)
                .map(|score| (*id, *score, row_indices[index]))
        })
        .collect();
    matched.sort_by(|left, right| {
        right.1.total_cmp(&left.1).then_with(|| {
            hybrid_tie_order_key(left.0, signed_primary_key)
                .cmp(&hybrid_tie_order_key(right.0, signed_primary_key))
        })
    });
    project_scored_rows(&combined, &matched, output_schema)
}

/// Project rows selected by `(primary key, score, row index)`, in the given
/// order, attaching the internal BM25 score column when the output schema
/// requests it.
fn project_scored_rows(
    combined: &arrow::record_batch::RecordBatch,
    matched: &[(u64, f32, usize)],
    output_schema: &SchemaRef,
) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
    let indices: UInt64Array = matched.iter().map(|(_, _, row)| *row as u64).collect();
    let selected = arrow::compute::take_record_batch(combined, &indices)?;
    let score_values: Arc<dyn Array> = Arc::new(Float32Array::from(
        matched
            .iter()
            .map(|(_, score, _)| *score)
            .collect::<Vec<f32>>(),
    ));
    let mut columns: Vec<Arc<dyn Array>> =
        Vec::with_capacity(output_schema.fields().len());
    for field in output_schema.fields() {
        if field.name() == TEXT_SCORE_FIELD {
            columns.push(Arc::clone(&score_values));
        } else {
            let index = selected.schema().index_of(field.name()).map_err(|error| {
                DataFusionError::Execution(format!(
                    "text search cannot project column '{}': {error}",
                    field.name()
                ))
            })?;
            columns.push(Arc::clone(selected.column(index)));
        }
    }
    Ok(vec![arrow::record_batch::RecordBatch::try_new(
        Arc::clone(output_schema),
        columns,
    )?])
}

/// Extract `(primary key, score)` candidates produced by healthy single-split
/// index-only readers.  Anything other than the expected PK/score schema is
/// rejected so the caller can fall back to full-row verified reading.
fn extract_index_only_candidates(
    batches: Vec<arrow::record_batch::RecordBatch>,
    primary_keys: &[String],
) -> DFResult<Vec<(u64, f32)>> {
    let pk_column = primary_keys.first().ok_or_else(|| {
        DataFusionError::Internal("text search hybrid requires a primary key".to_string())
    })?;
    let mut candidates = Vec::new();
    for batch in batches {
        let pk = batch.column_by_name(pk_column).ok_or_else(|| {
            DataFusionError::Execution(format!(
                "index-only hybrid output is missing primary key '{pk_column}'"
            ))
        })?;
        let score = batch
            .column_by_name(TEXT_SCORE_FIELD)
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "index-only hybrid output is missing score column '{TEXT_SCORE_FIELD}'"
                ))
            })?
            .as_any()
            .downcast_ref::<Float32Array>()
            .ok_or_else(|| {
                DataFusionError::Execution(
                    "index-only hybrid score column is not Float32".to_string(),
                )
            })?;
        if let Some(pk) = pk.as_any().downcast_ref::<UInt64Array>() {
            for row in 0..batch.num_rows() {
                if !pk.is_null(row) && !score.is_null(row) {
                    candidates.push((pk.value(row), score.value(row)));
                }
            }
        } else if let Some(pk) = pk.as_any().downcast_ref::<Int64Array>() {
            for row in 0..batch.num_rows() {
                if !pk.is_null(row) && !score.is_null(row) {
                    candidates.push((pk.value(row) as u64, score.value(row)));
                }
            }
        } else {
            return Err(DataFusionError::Execution(format!(
                "index-only hybrid primary key '{pk_column}' has unsupported type {:?}",
                pk.data_type()
            )));
        }
    }
    Ok(candidates)
}

/// Build the final PK/score output for a hybrid query that includes pre-scored
/// index-only candidates.  Index-only participation is only allowed when the
/// scan output is the PK/score projection, so every field is built directly
/// from the merged `(id, score)` list.
fn scored_candidates_batch(
    matched: &[(u64, f32)],
    output_schema: &SchemaRef,
    primary_keys: &[String],
) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
    let pk_column = primary_keys.first().ok_or_else(|| {
        DataFusionError::Internal("text search hybrid requires a primary key".to_string())
    })?;
    let mut columns: Vec<Arc<dyn Array>> =
        Vec::with_capacity(output_schema.fields().len());
    for field in output_schema.fields() {
        if field.name() == TEXT_SCORE_FIELD {
            columns.push(Arc::new(Float32Array::from(
                matched
                    .iter()
                    .map(|(_, score)| *score)
                    .collect::<Vec<f32>>(),
            )));
        } else if field.name() == pk_column {
            match field.data_type() {
                DataType::UInt64 => columns.push(Arc::new(UInt64Array::from(
                    matched.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
                ))),
                DataType::Int64 => columns.push(Arc::new(Int64Array::from(
                    matched.iter().map(|(id, _)| *id as i64).collect::<Vec<_>>(),
                ))),
                other => {
                    return Err(DataFusionError::Execution(format!(
                        "index-only hybrid cannot project primary key '{pk_column}' with type {other:?}"
                    )));
                }
            }
        } else {
            return Err(DataFusionError::Execution(format!(
                "index-only hybrid cannot project column '{}'",
                field.name()
            )));
        }
    }
    Ok(vec![arrow::record_batch::RecordBatch::try_new(
        Arc::clone(output_schema),
        columns,
    )?])
}

/// Exact global top-k over rows merged from prefix candidates and the exact
/// tail, scored against the live prefix+tail statistics.  Healthy
/// single-split index-only participants contribute pre-scored candidates;
/// pending prefix rows and exact tail rows are rescored here with the same
/// global statistics and merged by `(score desc, primary key asc)`.
/// Tie-break order for hybrid rows.  Hybrid code carries primary keys as
/// `u64`; for an `Int64` primary key, flipping the sign bit maps signed order
/// onto unsigned order so negative keys sort exactly like the Arrow signed
/// lexsort used by the exact fallback and the healthy non-hybrid path.
fn hybrid_tie_order_key(id: u64, signed_primary_key: bool) -> u64 {
    if signed_primary_key {
        id ^ (1u64 << 63)
    } else {
        id
    }
}

fn hybrid_score_batches(
    hybrid: HybridBatches,
    config: &TextIndexConfig,
    text_search: &TextSearchRequest,
    primary_keys: &[String],
    output_schema: &SchemaRef,
    signed_primary_key: bool,
) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
    let HybridBatches {
        batches,
        stats,
        scored,
        ..
    } = hybrid;
    let batches: Vec<_> = batches
        .into_iter()
        .filter(|batch| batch.num_rows() > 0)
        .collect();
    if batches.is_empty() && scored.is_empty() {
        return Ok(Vec::new());
    }
    // Merging cache/index scores with rescored rows requires the same
    // arithmetic path; otherwise identical documents differ by a few f32
    // ULPs and tie-breaking stops matching the exact fallback.
    let use_index_compatible_scores = !scored.is_empty();
    let mut combined: Option<arrow::record_batch::RecordBatch> = None;
    let mut pending_matched: Vec<(u64, f32, usize)> = Vec::new();
    if !batches.is_empty() {
        let schema = batches[0].schema();
        let combined_batch = arrow::compute::concat_batches(&schema, &batches)?;
        let pk_column = primary_keys.first().ok_or_else(|| {
            DataFusionError::Internal(
                "text search hybrid requires a primary key".to_string(),
            )
        })?;
        let (rows, row_indices) =
            collect_visible_text_rows(&combined_batch, pk_column, &text_search.column)?;
        if !rows.is_empty() {
            let scores = if use_index_compatible_scores {
                lakesoul_text::bm25_scores_like_tantivy(
                    config,
                    &rows,
                    &text_search.query,
                    &stats,
                )
            } else {
                lakesoul_text::bm25_scores(config, &rows, &text_search.query, &stats)
            }
            .map_err(|error| {
                DataFusionError::Execution(format!(
                    "failed to score hybrid text matches: {error}"
                ))
            })?;
            pending_matched = rows
                .iter()
                .enumerate()
                .filter_map(|(index, (id, _))| {
                    scores
                        .get(id)
                        .map(|score| (*id, *score, row_indices[index]))
                })
                .collect();
        }
        combined = Some(combined_batch);
    }
    if scored.is_empty() {
        if pending_matched.is_empty() {
            return Ok(Vec::new());
        }
        pending_matched.sort_by(|left, right| {
            right.1.total_cmp(&left.1).then_with(|| {
                hybrid_tie_order_key(left.0, signed_primary_key)
                    .cmp(&hybrid_tie_order_key(right.0, signed_primary_key))
            })
        });
        pending_matched.truncate(text_search.top_k);
        let combined = combined.as_ref().ok_or_else(|| {
            DataFusionError::Internal(
                "text search hybrid has scored rows without a combined batch".to_string(),
            )
        })?;
        return project_scored_rows(combined, &pending_matched, output_schema);
    }
    // Index-only participants present: merge their already-global-stats
    // scores with the rescored pending prefix rows and complete tail.
    let mut best: HashMap<u64, f32> = HashMap::new();
    for (id, score) in scored {
        best.entry(id)
            .and_modify(|existing| {
                if score > *existing {
                    *existing = score;
                }
            })
            .or_insert(score);
    }
    for (id, score, _) in &pending_matched {
        best.entry(*id)
            .and_modify(|existing| {
                if *score > *existing {
                    *existing = *score;
                }
            })
            .or_insert(*score);
    }
    let mut matched: Vec<(u64, f32)> = best.into_iter().collect();
    matched.sort_by(|left, right| {
        right.1.total_cmp(&left.1).then_with(|| {
            hybrid_tie_order_key(left.0, signed_primary_key)
                .cmp(&hybrid_tie_order_key(right.0, signed_primary_key))
        })
    });
    matched.truncate(text_search.top_k);
    scored_candidates_batch(&matched, output_schema, primary_keys)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float32Array, Int64Array, StringArray, UInt64Array};
    use arrow::record_batch::RecordBatch;

    fn text_split_with_files(files: &[&str]) -> TextSplitEntry {
        TextSplitEntry {
            split_id: "split-1".to_string(),
            filename: "split-1.split".to_string(),
            num_docs: 1,
            file_size: 1,
            format_version: 1,
            data_files: files.iter().map(|file| (*file).to_string()).collect(),
            cdc_visibility_complete: false,
            cdc_delta: false,
            birth_version: 0,
            cdc_change_column: None,
            clean_chain: false,
            ..Default::default()
        }
    }

    fn cdc_text_split_with_files(files: &[&str], column: &str) -> TextSplitEntry {
        TextSplitEntry {
            cdc_visibility_complete: true,
            cdc_change_column: Some(column.to_string()),
            ..text_split_with_files(files)
        }
    }

    fn text_split_group_part(
        build_id: &str,
        part_index: u32,
        part_count: u32,
        files: &[&str],
        num_docs: u64,
        key: (u64, u64),
    ) -> TextSplitEntry {
        TextSplitEntry {
            split_id: format!("{build_id}-{part_index}"),
            filename: format!("{build_id}-{part_index}.split"),
            data_files: files.iter().map(|file| (*file).to_string()).collect(),
            num_docs,
            build_id: build_id.to_string(),
            part_index,
            part_count,
            key_min: Some(key.0),
            key_max: Some(key.1),
            ..Default::default()
        }
    }

    #[test]
    fn text_index_readiness_requires_full_coverage_but_keeps_legacy_commits() {
        let active = vec![
            "s3://bucket/a.parquet".to_string(),
            "s3://bucket/b.parquet".to_string(),
        ];
        assert!(text_index_ready_for_active_files(
            &active,
            &[text_split_with_files(&["a.parquet", "b.parquet"])],
        ));
        assert!(!text_index_ready_for_active_files(
            &active,
            &[text_split_with_files(&["a.parquet"])],
        ));
        assert!(!text_index_ready_for_active_files(&active, &[]));
        assert!(
            text_index_ready_for_active_files(&active, &[text_split_with_files(&[])],),
            "legacy commits without coverage metadata must stay usable"
        );
        assert!(text_index_ready_for_active_files(&[], &[]));
    }

    #[test]
    fn text_index_readiness_rejects_truncated_or_malformed_groups() {
        let active = vec![
            "s3://bucket/a.parquet".to_string(),
            "s3://bucket/b.parquet".to_string(),
        ];
        let part0 = text_split_group_part(
            "build-1",
            0,
            2,
            &["a.parquet", "b.parquet"],
            1,
            (1, 10),
        );
        let part1 = text_split_group_part(
            "build-1",
            1,
            2,
            &["a.parquet", "b.parquet"],
            1,
            (11, 20),
        );
        assert!(
            text_index_ready_for_active_files(&active, &[part0.clone(), part1.clone()]),
            "a complete build group covering every active file is ready"
        );
        assert!(
            !text_index_ready_for_active_files(&active, std::slice::from_ref(&part0)),
            "a truncated multi-part group must not look ready from its union coverage"
        );

        let mut inconsistent = part1.clone();
        inconsistent.data_files = vec!["a.parquet".to_string()];
        assert!(
            !text_index_ready_for_active_files(&active, &[part0.clone(), inconsistent]),
            "parts that disagree on data-file coverage must fail closed"
        );

        let mut missing_bounds = part1;
        missing_bounds.key_min = None;
        assert!(
            !text_index_ready_for_active_files(&active, &[part0, missing_bounds]),
            "a multi-part group without non-overlapping key bounds must fail closed"
        );
    }

    #[test]
    fn text_index_cdc_proof_requires_current_change_column_and_full_cover() {
        let active = vec![
            "s3://bucket/a.parquet".to_string(),
            "s3://bucket/b.parquet".to_string(),
        ];
        let proof = cdc_text_split_with_files(
            &["s3://bucket/a.parquet", "s3://bucket/b.parquet"],
            "op",
        );
        assert!(
            text_index_cdc_proof_ready(
                &active,
                std::slice::from_ref(&proof),
                Some("op"),
                None,
                0,
                5
            ),
            "a full-cover single split built for the current CDC column is trusted"
        );
        assert!(
            !text_index_cdc_proof_ready(
                &active,
                std::slice::from_ref(&proof),
                Some("op2"),
                None,
                0,
                5
            ),
            "changing the change column invalidates the old CDC proof"
        );
        assert!(!text_index_cdc_proof_ready(
            &active,
            std::slice::from_ref(&proof),
            Some("op"),
            Some("mutation"),
            0,
            5,
        ));
        assert!(!text_index_cdc_proof_ready(
            &active,
            std::slice::from_ref(&proof),
            Some("op"),
            None,
            1,
            5,
        ));
        assert!(
            !text_index_cdc_proof_ready(
                &active,
                &[cdc_text_split_with_files(&["s3://bucket/a.parquet"], "op")],
                Some("op"),
                None,
                0,
                5,
            ),
            "a partial cover must not be trusted"
        );
        assert!(
            !text_index_cdc_proof_ready(
                &active,
                &[
                    cdc_text_split_with_files(&["s3://bucket/a.parquet"], "op"),
                    cdc_text_split_with_files(&["s3://bucket/b.parquet"], "op"),
                ],
                Some("op"),
                None,
                0,
                5,
            ),
            "multi-split CDC commits require mutation-backed cdc_delta splits"
        );
        assert!(
            !text_index_cdc_proof_ready(
                &active,
                &[text_split_with_files(&[
                    "s3://bucket/a.parquet",
                    "s3://bucket/b.parquet"
                ])],
                Some("op"),
                None,
                0,
                5,
            ),
            "legacy or non-CDC splits lack the CDC visibility proof"
        );
        assert!(
            !text_index_cdc_proof_ready(
                &active,
                &[text_split_with_files(&[])],
                Some("op"),
                None,
                0,
                5,
            ),
            "legacy splits without coverage metadata are not CDC-proven"
        );
        assert!(
            text_index_cdc_proof_ready(
                &active,
                &[text_split_with_files(&[
                    "s3://bucket/a.parquet",
                    "s3://bucket/b.parquet"
                ])],
                None,
                None,
                0,
                5,
            ),
            "non-CDC tables keep the existing coverage/legacy behavior"
        );
    }

    #[test]
    fn order_by_score_breaks_ties_by_all_primary_keys() {
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
            Field::new(TEXT_SCORE_FIELD, DataType::Float32, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&input_schema),
            vec![
                Arc::new(StringArray::from(vec!["b", "a", "a", "b"])),
                Arc::new(Int64Array::from(vec![2, 2, 1, 1])),
                Arc::new(Float32Array::from(vec![1.0, 1.0, 1.0, 1.0])),
            ],
        )
        .unwrap();
        let output_schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let sorted = order_by_score(
            vec![batch],
            4,
            &output_schema,
            &["tenant".to_string(), "id".to_string()],
        )
        .unwrap();
        let tenants = sorted[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let ids = sorted[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let rows: Vec<(&str, i64)> = (0..sorted[0].num_rows())
            .map(|index| (tenants.value(index), ids.value(index)))
            .collect();
        assert_eq!(rows, vec![("a", 1), ("a", 2), ("b", 1), ("b", 2)]);
    }

    #[test]
    fn index_only_hybrid_helpers_build_and_extract_pk_score_rows() {
        // Merge output path: pre-scored healthy candidates can be emitted as
        // the PK/score projection for both UInt64 and Int64 primary keys.
        let matched = vec![(2u64, 1.5f32), (1, 2.5), (3, 0.5)];
        let uint_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt64, true),
            Field::new(TEXT_SCORE_FIELD, DataType::Float32, true),
        ]));
        let batch =
            scored_candidates_batch(&matched, &uint_schema, &["id".to_string()]).unwrap();
        assert_eq!(batch.len(), 1);
        let ids = batch[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let scores = batch[0]
            .column(1)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert_eq!(ids.values(), &[2, 1, 3]);
        assert_eq!(scores.values(), &[1.5, 2.5, 0.5]);

        let int_schema =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch =
            scored_candidates_batch(&matched, &int_schema, &["id".to_string()]).unwrap();
        let ids = batch[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[2, 1, 3]);

        // Reader output path: index-only batches yield PK/score candidates
        // and rows with a null PK or score are dropped.
        let batch = RecordBatch::try_new(
            Arc::clone(&uint_schema),
            vec![
                Arc::new(UInt64Array::from(vec![Some(7), None, Some(9)])),
                Arc::new(Float32Array::from(vec![Some(1.25), Some(2.0), None])),
            ],
        )
        .unwrap();
        let candidates =
            extract_index_only_candidates(vec![batch], &["id".to_string()]).unwrap();
        assert_eq!(candidates, vec![(7, 1.25)]);
    }

    #[test]
    fn materialization_reader_schema_prunes_unrequested_columns_and_keeps_pk() {
        let file_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("body", DataType::Utf8, true),
            Field::new("tag", DataType::Utf8, true),
        ]));
        let names = |schema: &SchemaRef| -> Vec<String> {
            schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect()
        };

        // A body-only wide projection still needs the primary key for the
        // ranked-row lookup and the pushed-down `pk IN (...)` filter, but not
        // the unrequested payload column.
        let body_and_score: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("body", DataType::Utf8, true),
            Field::new(TEXT_SCORE_FIELD, DataType::Float32, true),
        ]));
        let pruned = LakeSoulTextSearchExec::materialization_reader_schema(
            &file_schema,
            &body_and_score,
            &["id".to_string()],
        )
        .expect("body projection");
        assert_eq!(names(&pruned), vec!["body", "id"]);

        let id_and_tag: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("tag", DataType::Utf8, true),
        ]));
        let pruned = LakeSoulTextSearchExec::materialization_reader_schema(
            &file_schema,
            &id_and_tag,
            &["id".to_string()],
        )
        .expect("id+tag projection");
        assert_eq!(names(&pruned), vec!["id", "tag"]);

        // An unknown output column (for example an alias computed above the
        // scan) or a type mismatch keeps the full schema instead of risking a
        // partial materialisation.
        let unknown: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "missing",
            DataType::Utf8,
            true,
        )]));
        assert!(
            LakeSoulTextSearchExec::materialization_reader_schema(
                &file_schema,
                &unknown,
                &["id".to_string()],
            )
            .is_none()
        );
        let mismatched: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        assert!(
            LakeSoulTextSearchExec::materialization_reader_schema(
                &file_schema,
                &mismatched,
                &["id".to_string()],
            )
            .is_none()
        );
    }

    #[test]
    fn hybrid_tie_order_key_orders_signed_and_unsigned_keys() {
        let signed = [i64::MIN, -2, -1, 0, 1, i64::MAX];
        let mut keys: Vec<u64> = signed
            .iter()
            .map(|id| hybrid_tie_order_key(*id as u64, true))
            .collect();
        keys.sort_unstable();
        let ordered: Vec<i64> =
            keys.iter().map(|key| (key ^ (1u64 << 63)) as i64).collect();
        assert_eq!(ordered, signed);

        let mut unsigned = [u64::MAX, 2, 0, 1];
        unsigned.sort_by_key(|id| hybrid_tie_order_key(*id, false));
        assert_eq!(unsigned, [0, 1, 2, u64::MAX]);
    }
}
