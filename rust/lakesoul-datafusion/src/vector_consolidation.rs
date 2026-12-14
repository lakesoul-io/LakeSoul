// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Bounded consolidation of verified vector index segments under a queue claim.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::mem::size_of;
use std::time::Duration;

use lakesoul_common::IndexKind;
use lakesoul_io::index::prefix::canonical_index_prefix;
use lakesoul_metadata::index_catalog::{
    IndexCommitView, IndexReadLeaseGuard, VectorCatalog, VectorRunReplacement,
    VectorSegmentEntry,
};
use lakesoul_metadata::index_source::{
    INDEX_SOURCE_PROTOCOL_VERSION, IndexSourceStore, canonical_source_path,
};
use lakesoul_metadata::maintenance::{MaintenanceActions, MaintenanceClaim};
use lakesoul_metadata::{LakeSoulMetaDataError, MetaDataClient, PooledClient, QueryType};
use lakesoul_vector::compaction::{
    EncodedCompactionError, EncodedCompactionStats, EncodedRunBudget, compact_encoded_run,
};
use lakesoul_vector::rabitq::mutation::{MUTATIONS_PREFIX, MutationState, load_state};
use lakesoul_vector::rabitq::segment::parse_pack_segment_ref;
use lakesoul_vector::{
    IndexHeader, IndexKey, IndexStore, SegmentEntry, VectorIndexConfig,
};
use object_store::ObjectStoreExt;
use object_store::path::Path;
use rootcause::{bail, report};
use serde_json::Value;
use tokio::time::{Instant, timeout_at};

use crate::index::store_for_files;
use crate::vector_index::{
    VECTOR_INDEX_EPOCH_KEY, parse_vector_index_from_table_properties,
};
use crate::vector_maintenance::{balanced_policy_enabled, balanced_visibility_supported};

/// Admission limits for one claim. The per-run limits also apply to retries.
#[derive(Debug, Clone)]
pub struct VectorConsolidationBudget {
    pub max_shards: usize,
    /// Maximum admitted compactions, including unsuccessful attempts.
    pub max_runs: usize,
    /// Maximum encoded runs in one same-cut metadata publication (1..=4).
    pub max_runs_per_publication: usize,
    /// Share unused capacity across compatible runs in a replacement publication.
    pub aggregate_run_budget: bool,
    pub max_attempts_per_shard: usize,
    /// Maximum descriptors in one cut.
    pub max_segments: usize,
    /// Maximum serialized bytes for a cut's header and descriptors. The
    /// publish transaction applies its own fixed limits to a concurrent head.
    pub max_metadata_bytes: u64,
    /// Maximum serialized bytes for the cut's proof before staging.
    pub max_proof_bytes: u64,
    pub max_mutation_records: u32,
    /// Sum of serialized mutation object sizes in the cut's chain.
    pub max_mutation_object_bytes: u64,
    pub run: EncodedRunBudget,
    /// Deadline for admitting work. An admitted upload or publication drains.
    pub max_duration: Duration,
    /// Exclusive catalog-prefix cursor from the preceding claim's receipt.
    pub start_after: Option<String>,
    /// Whether a preceding page left work in this same pass.
    pub prior_page_debt: bool,
    /// Automatic consolidation driven by real shard occupancy watermarks.
    /// `None` keeps the legacy threshold-only behaviour.
    pub watermark: Option<ConsolidationWatermark>,
}

/// Occupancy watermarks for automatic consolidation. Signals are read from the
/// captured shard view, not from a previous page's debt flag: the per-cluster
/// segment count, the encoded delta bytes, and the durable mutation-chain
/// length (a stale-record proxy).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsolidationWatermark {
    /// Per-cluster segment count above which the shard needs merging.
    pub target_segments: usize,
    /// Encoded delta bytes above which the shard needs merging.
    pub target_bytes: u64,
    /// Mutation-chain length above which the shard needs merging.
    pub target_mutation_records: u32,
}

impl Default for ConsolidationWatermark {
    fn default() -> Self {
        Self {
            target_segments: 8,
            target_bytes: 8 * 1024 * 1024,
            target_mutation_records: 16,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatermarkAction {
    /// All measured signals are at or below their target.
    Skip,
    /// At least one signal exceeds its target: merge at the configured width.
    Base,
    /// At least one signal is twice its target: widen the merge for this shard.
    Boost,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShardPressure {
    pub max_cluster_segments: usize,
    pub encoded_bytes: u64,
    pub mutation_records: u32,
}

impl ConsolidationWatermark {
    /// Measure the captured shard view before any run is prepared.
    pub fn measure(view: &IndexCommitView<VectorSegmentEntry>) -> ShardPressure {
        let mut per_cluster = HashMap::<u32, usize>::new();
        let mut encoded_bytes = 0u64;
        for entry in &view.segments {
            *per_cluster.entry(entry.cluster_id).or_default() += 1;
            encoded_bytes = encoded_bytes.saturating_add(entry.file_size);
        }
        ShardPressure {
            max_cluster_segments: per_cluster.values().copied().max().unwrap_or(0),
            encoded_bytes,
            mutation_records: view.mutation_records,
        }
    }

    pub fn decide(&self, pressure: ShardPressure) -> WatermarkAction {
        let over_segments = pressure.max_cluster_segments > self.target_segments;
        let over_bytes = pressure.encoded_bytes > self.target_bytes;
        let over_mutations = pressure.mutation_records > self.target_mutation_records;
        if !(over_segments || over_bytes || over_mutations) {
            return WatermarkAction::Skip;
        }
        let boost = pressure.max_cluster_segments
            > self.target_segments.saturating_mul(2)
            || pressure.encoded_bytes > self.target_bytes.saturating_mul(2)
            || pressure.mutation_records > self.target_mutation_records.saturating_mul(2);
        if boost {
            WatermarkAction::Boost
        } else {
            WatermarkAction::Base
        }
    }
}

impl Default for VectorConsolidationBudget {
    fn default() -> Self {
        Self {
            max_shards: 8,
            max_runs: 4,
            max_runs_per_publication: 1,
            aggregate_run_budget: false,
            max_attempts_per_shard: 2,
            max_segments: 4096,
            max_metadata_bytes: 4 * 1024 * 1024,
            max_proof_bytes: 2 * 1024 * 1024,
            max_mutation_records: 64,
            max_mutation_object_bytes: 4 * 1024 * 1024,
            run: EncodedRunBudget {
                max_input_bytes: 32 * 1024 * 1024,
                max_output_bytes: 32 * 1024 * 1024,
                max_rows: 32_768,
                max_key_bytes: 4 * 1024 * 1024,
                max_mutation_bytes: 16 * 1024 * 1024,
            },
            max_duration: Duration::from_secs(20),
            start_after: None,
            prior_page_debt: false,
            watermark: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BoundedConsolidationReport {
    pub published_shards: usize,
    pub published_runs: usize,
    /// Runs charged to this claim's admission budget, including retries.
    pub admitted_runs: usize,
    /// Retryable conflicts returned by the replacement publication call.
    pub publication_conflicts: usize,
    /// Encoded segment work from batches with a confirmed publication.
    pub published_work: EncodedCompactionStats,
    /// Another pass may be needed for unvisited, deferred or still hot shards.
    pub remaining: bool,
    pub deferred_shards: usize,
    /// Shards whose selected runs exceed the per-run compaction budget. They
    /// are skipped without recording debt so the queue can go idle; the next
    /// catch-up publication re-enqueues consolidation for them.
    pub budget_skipped_shards: usize,
    /// Last visited prefix when another page remains. `None` starts a new pass.
    pub resume_after: Option<String>,
    /// Work left in visited pages, independent of unvisited shard count.
    pub pass_has_debt: bool,
}

pub(crate) fn add_encoded_work(
    total: &mut EncodedCompactionStats,
    work: &EncodedCompactionStats,
) {
    total.physical_before = total.physical_before.saturating_add(work.physical_before);
    total.live_after = total.live_after.saturating_add(work.live_after);
    total.bytes_before = total.bytes_before.saturating_add(work.bytes_before);
    total.bytes_after = total.bytes_after.saturating_add(work.bytes_after);
    total.segments_before = total.segments_before.saturating_add(work.segments_before);
    total.segments_after = total.segments_after.saturating_add(work.segments_after);
}

type VectorView = IndexCommitView<VectorSegmentEntry>;

struct TableDefinition {
    path: String,
    canonical_path: String,
    properties: Value,
    directories: BTreeMap<String, VectorIndexConfig>,
}

/// Compact a bounded page of vector shards owned by `claim`. Each shard gets
/// at most one successful run per call. Its cut is an exact pinned index commit
/// and its source proof may describe an earlier data snapshot. The catalog
/// publication fences the current table definition and carries the current
/// predecessor's proof, mutation state and unselected segments forward.
/// Whether a bounded consolidation pass must stay pending.
///
/// A pass that carried debt but published nothing made no progress and cannot
/// discharge that debt by retrying the same immutable inputs, so it must settle
/// instead of looping (livelock). A later catch-up publication re-enqueues
/// consolidation when it creates new, cuttable debt.
fn consolidation_remaining(
    more_shards: bool,
    pass_has_debt: bool,
    published_shards: usize,
) -> bool {
    more_shards || (pass_has_debt && published_shards > 0)
}

pub async fn consolidate_claimed_vector_runs(
    client: &MetaDataClient,
    claim: &MaintenanceClaim,
    options: &HashMap<String, String>,
    max_segments_per_cluster: usize,
    budget: &VectorConsolidationBudget,
) -> crate::Result<BoundedConsolidationReport> {
    if !claim.actions.contains(MaintenanceActions::CONSOLIDATE) {
        bail!("bounded vector consolidation requires a consolidation claim");
    }
    if max_segments_per_cluster == 0
        || !(1..=4).contains(&budget.max_runs_per_publication)
        || budget.max_attempts_per_shard == 0
        || budget.max_segments == 0
        || budget.max_metadata_bytes == 0
        || budget.max_proof_bytes == 0
        || budget.max_mutation_records > 4096
    {
        bail!("invalid bounded vector consolidation limits");
    }
    let mut report = BoundedConsolidationReport {
        resume_after: budget.start_after.clone(),
        pass_has_debt: budget.start_after.is_some() && budget.prior_page_debt,
        ..Default::default()
    };
    if budget.max_shards == 0 || budget.max_runs == 0 || budget.max_duration.is_zero() {
        report.remaining = true;
        return Ok(report);
    }
    let deadline = Instant::now()
        .checked_add(budget.max_duration)
        .ok_or_else(|| report!("vector consolidation deadline overflow"))?;
    let threshold = max_segments_per_cluster.max(2);
    let catalog = client.vector_index_catalog();
    let pool = client.pooled_client().lock().await.clone();
    let setup_started = Instant::now();
    let table = match timeout_at(
        deadline,
        table_definition(&pool, claim, budget.max_metadata_bytes),
    )
    .await
    {
        Ok(Ok(Definition::Ready(table))) => table,
        Ok(Ok(Definition::Inactive)) => return Ok(BoundedConsolidationReport::default()),
        Ok(Err(error)) => return Err(error),
        Ok(Ok(Definition::OverBudget)) | Err(_) => {
            report.remaining = true;
            return Ok(report);
        }
    };
    let table_definition_ms = setup_started.elapsed().as_millis();
    let page_started = Instant::now();
    let prefixes = match timeout_at(deadline, shard_page(&pool, &table, budget)).await {
        Ok(result) => result?,
        Err(_) => {
            report.remaining = true;
            return Ok(report);
        }
    };
    // A commit whose descriptors exceed the worker budget can never be
    // consolidated: retrying it every pass burns the whole pass and keeps the
    // queue awake, which is exactly the spin this bounded worker must avoid.
    // Skip such shards without recording debt; the next catch-up publication
    // (which now records coverage once per commit) shrinks them.
    // Reversible rollout switch: `0` restores the previous behaviour of visiting
    // every shard and discovering the budget overrun inside the visit.
    let skip_over_budget =
        std::env::var("LAKESOUL_VECTOR_CONSOLIDATION_SKIP_OVER_BUDGET")
            .map(|value| value != "0")
            .unwrap_or(true);
    let max_metadata_bytes = i64::try_from(budget.max_metadata_bytes).unwrap_or(i64::MAX);
    let max_segments = i64::try_from(budget.max_segments).unwrap_or(i64::MAX);
    let mut over_budget = 0usize;
    let prefixes: Vec<String> = prefixes
        .into_iter()
        .filter_map(|candidate| {
            if skip_over_budget
                && (candidate.descriptors > max_segments
                    || candidate.metadata_bytes > max_metadata_bytes)
            {
                over_budget += 1;
                None
            } else {
                Some(candidate.prefix)
            }
        })
        .collect();
    report.budget_skipped_shards =
        report.budget_skipped_shards.saturating_add(over_budget);
    if std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_some() {
        eprintln!(
            "VECTOR_CONSOLIDATION_SETUP table_definition_ms={table_definition_ms} shard_page_ms={} shards={} over_budget={over_budget}",
            page_started.elapsed().as_millis(),
            prefixes.len(),
        );
    }
    if prefixes.is_empty() {
        // A complete page scan found no shard above the merge threshold, so any
        // debt recorded by an earlier page is discharged: keeping it would make
        // the worker re-claim a consolidation it can never finish (livelock).
        // A later catch-up publication re-enqueues consolidation when it
        // actually creates new debt.
        report.remaining = false;
        report.pass_has_debt = false;
        report.resume_after = None;
        return Ok(report);
    }
    let source_proofs = catalog.source_store().await;
    let mut store_options = options.clone();
    if let Some(rest) = table.canonical_path.strip_prefix("s3://") {
        let bucket = rest.split('/').next().unwrap_or_default();
        if store_options
            .get("fs.s3a.bucket")
            .is_some_and(|value| value != bucket)
        {
            bail!("vector object store bucket differs from the verified table authority");
        }
        store_options
            .entry("fs.s3a.bucket".to_owned())
            .or_insert_with(|| bucket.to_owned());
    }
    let store = store_for_files(&table.path, &store_options)?;
    for prefix in prefixes.iter().take(budget.max_shards) {
        if Instant::now() >= deadline || report.admitted_runs >= budget.max_runs {
            report.remaining = true;
            return Ok(report);
        }
        let (directory, bucket) = prefix
            .rsplit_once('/')
            .ok_or_else(|| report!("invalid vector shard prefix '{prefix}'"))?;
        let directory = format!("{directory}/");
        let config = table.directories.get(&directory).ok_or_else(|| {
            report!("vector shard prefix '{prefix}' is outside the claimed partition")
        })?;
        let bucket = bucket.parse::<u32>()?;
        let source = IndexStore::new(store.clone(), prefix.clone());
        let mut finished = false;
        let mut budget_limited = false;
        for _ in 0..budget.max_attempts_per_shard {
            if Instant::now() >= deadline || report.admitted_runs >= budget.max_runs {
                break;
            }
            let run_width = budget
                .max_runs_per_publication
                .min(budget.max_runs - report.admitted_runs);
            let prepared = timeout_at(
                deadline,
                prepare_run(
                    &catalog,
                    &pool,
                    &source_proofs,
                    &table,
                    config,
                    claim,
                    prefix,
                    bucket,
                    &source,
                    threshold,
                    budget,
                    run_width,
                ),
            )
            .await;
            let prepared = match prepared {
                Ok(result) => match result? {
                    Preparation::Ready(ready) => ready,
                    Preparation::Retry => continue,
                    Preparation::Deferred => break,
                    Preparation::NoWork => {
                        finished = true;
                        break;
                    }
                },
                Err(_) => break,
            };
            if Instant::now() >= deadline || prepared.pin.ensure_valid().is_err() {
                break;
            }
            let staging = format!(
                "_builds/{}-{}",
                claim.lease_token,
                uuid::Uuid::new_v4().simple()
            );
            if !client
                .register_index_staging(claim, prefix, &staging)
                .await?
            {
                bail!("vector consolidation claim expired before staging registration");
            }
            if Instant::now() >= deadline || prepared.pin.ensure_valid().is_err() {
                break;
            }
            let selected = prepared
                .selected_runs
                .iter()
                .flatten()
                .cloned()
                .collect::<Vec<_>>();
            let selected_run_count = prepared.selected_runs.len();
            let output = IndexStore::new(
                store.clone(),
                format!("{}/{staging}", prefix.trim_end_matches('/')),
            );
            report.admitted_runs =
                report.admitted_runs.saturating_add(selected_run_count);
            let mut replacements = Vec::with_capacity(prepared.selected_runs.len());
            let mut staged_work = EncodedCompactionStats::default();
            let mut consumed_input = 0u64;
            let mut consumed_output = 0u64;
            let mut consumed_rows = 0usize;
            let mut consumed_keys = 0u64;
            let mut batch_failed_budget = false;
            for run in &prepared.selected_runs {
                if Instant::now() >= deadline || prepared.pin.ensure_valid().is_err() {
                    budget_limited = true;
                    batch_failed_budget = true;
                    break;
                }
                let run_entries = run.iter().map(segment_entry).collect::<Vec<_>>();
                let key_bytes = run
                    .iter()
                    .try_fold(0u64, |total, entry| {
                        let bytes = declared_key_bytes(&prepared.header, entry)?;
                        total.checked_add(bytes)
                    })
                    .ok_or_else(|| {
                        report!("selected vector run key-byte count overflow")
                    })?;
                let rows = run
                    .iter()
                    .try_fold(0usize, |total, entry| {
                        total.checked_add(entry.num_vectors as usize)
                    })
                    .ok_or_else(|| report!("selected vector run row count overflow"))?;
                let input_bytes = run
                    .iter()
                    .try_fold(0u64, |total, entry| total.checked_add(entry.file_size))
                    .ok_or_else(|| report!("selected vector run byte count overflow"))?;
                let run_budget = EncodedRunBudget {
                    max_input_bytes: budget
                        .run
                        .max_input_bytes
                        .saturating_sub(consumed_input),
                    max_output_bytes: budget
                        .run
                        .max_output_bytes
                        .saturating_sub(consumed_output),
                    max_rows: budget.run.max_rows.saturating_sub(consumed_rows),
                    max_key_bytes: budget
                        .run
                        .max_key_bytes
                        .saturating_sub(consumed_keys as usize),
                    max_mutation_bytes: budget.run.max_mutation_bytes,
                };
                let compact_started = Instant::now();
                let compacted = match compact_encoded_run(
                    &source,
                    &output,
                    &prepared.header,
                    &run_entries,
                    &prepared.mutation,
                    prepared.cut.version,
                    run_budget,
                )
                .await
                {
                    Ok(compacted) => compacted,
                    Err(EncodedCompactionError::BudgetExceeded { .. }) => {
                        budget_limited = true;
                        batch_failed_budget = true;
                        break;
                    }
                    Err(error) => return Err(error.into()),
                };
                if std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_some()
                    || std::env::var_os("LAKESOUL_VECTOR_BUCKET_TIMING").is_some()
                {
                    println!(
                        "VECTOR_CONSOLIDATION_MERGE prefix={} runs={} in_bytes={} out_bytes={} merge_ms={}",
                        prefix,
                        run_entries.len(),
                        compacted.stats.bytes_before,
                        compacted.stats.bytes_after,
                        compact_started.elapsed().as_millis(),
                    );
                }
                consumed_input = consumed_input
                    .checked_add(input_bytes)
                    .ok_or_else(|| report!("selected vector run byte sum overflow"))?;
                consumed_output = consumed_output
                    .checked_add(compacted.stats.bytes_after)
                    .ok_or_else(|| report!("compacted vector run byte sum overflow"))?;
                consumed_rows = consumed_rows
                    .checked_add(rows)
                    .ok_or_else(|| report!("selected vector row sum overflow"))?;
                consumed_keys = consumed_keys
                    .checked_add(key_bytes)
                    .ok_or_else(|| report!("selected vector key-byte sum overflow"))?;
                if consumed_input > budget.run.max_input_bytes
                    || consumed_output > budget.run.max_output_bytes
                    || consumed_rows > budget.run.max_rows
                    || consumed_keys > budget.run.max_key_bytes as u64
                {
                    budget_limited = true;
                    batch_failed_budget = true;
                    break;
                }
                if compacted.header.serialize() != prepared.cut.header {
                    bail!("bounded consolidation changed the vector codebook header");
                }
                add_encoded_work(&mut staged_work, &compacted.stats);
                replacements.extend(compacted.segments.into_iter().map(|entry| {
                    VectorSegmentEntry {
                        cluster_id: entry.cluster_id,
                        segment_version: entry.segment_version,
                        filename: format!("{staging}/{}", entry.segment_filename),
                        num_vectors: entry.num_vectors,
                        file_size: entry.file_size,
                        data_files: entry.data_files,
                        birth_version: entry.birth_version,
                    }
                }));
            }
            let length_mismatch = replacements.len() != prepared.selected_runs.len();
            let pin_invalid = prepared.pin.ensure_valid().is_err();
            if batch_failed_budget || length_mismatch || pin_invalid {
                if std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_some() {
                    eprintln!(
                        "VECTOR_CONSOLIDATION_DEFER prefix={prefix} budget={batch_failed_budget} length_mismatch={length_mismatch} replacements={} selected={} pin_invalid={pin_invalid}",
                        replacements.len(),
                        prepared.selected_runs.len(),
                    );
                }
                break;
            }
            // The outcome must be observed. A transport error may come after
            // commit, so cleanup and replay are left to later fenced work.
            match catalog
                .commit_vector_run_replacement(
                    prefix,
                    VectorRunReplacement {
                        cut: &prepared.cut,
                        cut_lease_id: prepared.pin.lease_id,
                        selected: &selected,
                        replacements: &replacements,
                        staging_prefix: &staging,
                    },
                    claim,
                )
                .await
            {
                Ok(committed) => {
                    report.published_shards += 1;
                    report.published_runs += selected_run_count;
                    add_encoded_work(&mut report.published_work, &staged_work);
                    report.pass_has_debt |= has_work(&committed.segments, threshold);
                    crate::datasource::file_format::vector_search_exec::invalidate_snapshot_prefix(prefix);
                    if let Err(error) = prepared.pin.release().await {
                        tracing::debug!(prefix, %error, "bounded vector cut pin will expire by TTL");
                    }
                    finished = true;
                    break;
                }
                Err(error) if is_retryable_conflict(&error) => {
                    report.publication_conflicts += 1;
                    continue;
                }
                Err(LakeSoulMetaDataError::IndexDropped { .. }) => {
                    finished = true;
                    break;
                }
                Err(error) => return Err(error.into()),
            }
        }
        if !finished {
            if budget_limited {
                // The selected run is larger than the configured per-run
                // compaction budget. Retrying the same shard cannot succeed, so
                // record it as skipped instead of debt: keeping the debt would
                // make the worker re-claim a consolidation it can never finish.
                report.budget_skipped_shards += 1;
            } else {
                report.deferred_shards += 1;
                report.pass_has_debt = true;
            }
        }
        report.resume_after = Some(prefix.clone());
    }
    let more_shards = prefixes.len() > budget.max_shards;
    // Only a not-yet-exhausted shard page keeps this action pending. Residual
    // segment debt below the threshold is deliberately NOT treated as pending
    // work: measured on real debt, a debt-driven retry loop published ~1000
    // commits in the drain window and pushed "last ACK -> all buckets current +
    // queue idle" from 1.2 s to 79 s, because the queue never went idle. The
    // next catch-up publication re-enqueues consolidation when it creates
    // cuttable debt, so consolidation stays incremental across write cycles
    // instead of monopolising the queue.
    report.remaining = consolidation_remaining(
        more_shards,
        report.pass_has_debt,
        report.published_shards,
    );
    if !more_shards {
        report.resume_after = None;
    }
    Ok(report)
}

enum Definition {
    Ready(TableDefinition),
    Inactive,
    OverBudget,
}

async fn table_definition(
    pool: &PooledClient,
    claim: &MaintenanceClaim,
    max_bytes: u64,
) -> crate::Result<Definition> {
    let limit = i64::try_from(max_bytes)?;
    let row = pool
        .query_opt(
            "select case when bytes <= $2 then table_path end, \
                case when bytes <= $2 then properties end \
         from (select table_path, properties, octet_length(table_path)::bigint \
              + octet_length(properties::text)::bigint as bytes \
              from table_info where table_id=$1) t",
            QueryType::RW,
            &[&claim.table_id, &limit],
        )
        .await?;
    let Some(row) = row else {
        return Ok(Definition::Inactive);
    };
    let (Some(path), Some(properties)) = (
        row.try_get::<_, Option<String>>(0)?,
        row.try_get::<_, Option<Value>>(1)?,
    ) else {
        return Ok(Definition::OverBudget);
    };
    let raw = properties.to_string();
    if !balanced_policy_enabled(&raw) || !balanced_visibility_supported(&raw) {
        return Ok(Definition::Inactive);
    }
    let epoch = match properties.get(VECTOR_INDEX_EPOCH_KEY) {
        None => Some(0),
        Some(Value::String(value)) => value.parse::<i64>().ok(),
        Some(value) => value.as_i64(),
    };
    if epoch != Some(claim.index_epoch) || claim.index_epoch < 0 {
        bail!("bounded vector consolidation claim has a stale or invalid index epoch");
    }
    let mut directories = BTreeMap::new();
    let mut directory_bytes = 0u64;
    for config in parse_vector_index_from_table_properties(&raw)? {
        let prefix = canonical_index_prefix(
            &path,
            &claim.partition_desc,
            0,
            IndexKind::Vector,
            &config.column,
        )?;
        let directory = prefix
            .strip_suffix("/0")
            .map(|path| format!("{path}/"))
            .ok_or_else(|| report!("invalid vector shard directory"))?;
        let Some(next_bytes) = directory_bytes.checked_add(directory.len() as u64) else {
            return Ok(Definition::OverBudget);
        };
        if next_bytes > max_bytes {
            return Ok(Definition::OverBudget);
        }
        directory_bytes = next_bytes;
        if directories
            .insert(directory, config.to_vector_index_config()?)
            .is_some()
        {
            bail!("duplicate configured vector shard directory");
        }
    }
    if directories.is_empty() {
        return Ok(Definition::Inactive);
    }
    let canonical_path = canonical_source_path(&path)?;
    let canonical_path = if canonical_path == "/" {
        canonical_path
    } else {
        canonical_path.trim_end_matches('/').to_owned()
    };
    Ok(Definition::Ready(TableDefinition {
        path,
        canonical_path,
        properties,
        directories,
    }))
}

/// One page of shard candidates, with the current commit's descriptor budget so
/// a shard that cannot fit in the worker budget is skipped without a visit.
struct ShardCandidate {
    prefix: String,
    descriptors: i64,
    metadata_bytes: i64,
}

async fn shard_page(
    pool: &PooledClient,
    table: &TableDefinition,
    budget: &VectorConsolidationBudget,
) -> crate::Result<Vec<ShardCandidate>> {
    let directories: Vec<_> = table.directories.keys().cloned().collect();
    let after = budget.start_after.as_deref().unwrap_or_default();
    let limit = i64::try_from(budget.max_shards)?
        .checked_add(1)
        .ok_or_else(|| report!("vector shard page size overflow"))?;
    // The byte count is evaluated server-side, so an oversized commit is never
    // transferred just to discover that it cannot be consolidated.
    // The size must be the serialised text size, not the stored size: a TOASTed
    // JSONB compresses far below the bytes the worker will actually parse, and a
    // stored-size proxy silently stops detecting oversized shards. Measured cost
    // of the exact form is ~106 ms for four ~36 MB commits; the commit-level
    // coverage change (see coverage-design.md) removes that bloat entirely and
    // makes this query cheap again.
    let rows = pool.query(
        "select s.index_prefix, \
                coalesce(c.descriptors,0)::bigint, \
                coalesce(c.metadata_bytes,0)::bigint \
           from index_shard s \
           left join lateral (select jsonb_array_length(k.segments) as descriptors, \
                      octet_length(k.segments::text)+octet_length(k.header) as metadata_bytes \
                 from index_commit k where k.shard_id=s.shard_id \
                order by k.generation desc,k.version desc limit 1) c on true \
          where s.kind='vector' \
          and s.index_prefix collate \"C\" > $2::text collate \"C\" \
          and exists (select 1 from unnest($1::text[]) as p(dir) \
            where starts_with(s.index_prefix,p.dir) \
              and substring(s.index_prefix from char_length(p.dir)+1) ~ '^(0|[1-9][0-9]{0,9})$') \
          and not exists(select 1 from index_drop d where d.kind=s.kind and d.index_prefix=s.index_prefix) \
         order by s.index_prefix collate \"C\" limit $3",
        QueryType::RW,
        &[&directories, &after, &limit],
    ).await?;
    rows.into_iter()
        .map(|row| {
            Ok(ShardCandidate {
                prefix: row.try_get(0)?,
                descriptors: row.try_get(1)?,
                metadata_bytes: row.try_get(2)?,
            })
        })
        .collect()
}

struct PreparedRun {
    cut: VectorView,
    pin: IndexReadLeaseGuard,
    selected_runs: Vec<Vec<VectorSegmentEntry>>,
    header: IndexHeader,
    mutation: MutationState,
}

#[allow(clippy::large_enum_variant)]
enum Preparation {
    NoWork,
    Deferred,
    Retry,
    Ready(PreparedRun),
}

/// Diagnostics only, enabled by the same worker trace switch. Reports where a
/// shard visit spent its time and why it produced no publication, so a
/// zero-work consolidation pass can be distinguished from a real conflict.
#[allow(clippy::too_many_arguments)]
fn trace_preparation(
    prefix: &str,
    reason: &str,
    cut_ms: u128,
    work_ms: u128,
    proof_ms: u128,
    definition_ms: u128,
    pin_ms: u128,
    mutation_ms: u128,
    mutation_state_ms: u128,
    mutation_size_ms: u128,
) {
    if std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_none() {
        return;
    }
    eprintln!(
        "VECTOR_CONSOLIDATION_PREP prefix={prefix} reason={reason} cut_ms={cut_ms} work_ms={work_ms} proof_ms={proof_ms} definition_ms={definition_ms} pin_ms={pin_ms} mutation_ms={mutation_ms} mutation_state_ms={mutation_state_ms} mutation_size_ms={mutation_size_ms}"
    );
}

#[allow(clippy::too_many_arguments)]
#[allow(unused_assignments)]
async fn prepare_run(
    catalog: &VectorCatalog,
    pool: &PooledClient,
    source_proofs: &IndexSourceStore,
    table: &TableDefinition,
    config: &VectorIndexConfig,
    claim: &MaintenanceClaim,
    prefix: &str,
    bucket: u32,
    source: &IndexStore,
    threshold: usize,
    budget: &VectorConsolidationBudget,
    run_width: usize,
) -> crate::Result<Preparation> {
    let trace = std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_some();
    let mut phase = std::time::Instant::now();
    let mut cut_ms = 0u128;
    let mut work_ms = 0u128;
    let mut proof_ms = 0u128;
    let mut definition_ms = 0u128;
    let mut pin_ms = 0u128;
    let mut mutation_ms = 0u128;
    // Diagnostics only: split the mutation phase between the chain/sidecar
    // load and the per-run immutable size probe. `mutation_ms` remains the
    // total so existing trace comparisons stay valid.
    let mut mutation_state_ms = 0u128;
    let mut mutation_size_ms = 0u128;
    macro_rules! mark {
        ($slot:ident) => {{
            $slot = phase.elapsed().as_millis();
            phase = std::time::Instant::now();
        }};
    }
    macro_rules! done {
        ($reason:literal, $value:expr) => {{
            if trace {
                trace_preparation(
                    prefix,
                    $reason,
                    cut_ms,
                    work_ms,
                    proof_ms,
                    definition_ms,
                    pin_ms,
                    mutation_ms,
                    mutation_state_ms,
                    mutation_size_ms,
                );
            }
            return Ok($value);
        }};
    }
    let cut = match catalog
        .resolve_vector_primary_bounded(
            prefix,
            budget.max_segments,
            budget.max_metadata_bytes,
        )
        .await
    {
        Ok(Some(cut)) => cut,
        Ok(None) => {
            mark!(cut_ms);
            done!("cut_none", Preparation::NoWork)
        }
        Err(error) if is_retryable_conflict(&error) => {
            tracing::debug!(prefix, %error, "bounded vector cut deferred");
            mark!(cut_ms);
            if std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_some() {
                eprintln!(
                    "VECTOR_CONSOLIDATION_CUT_CONFLICT prefix={prefix} error={error}"
                );
            }
            done!("cut_conflict", Preparation::Deferred)
        }
        Err(error) => return Err(error.into()),
    };
    mark!(cut_ms);
    let mut run_width = run_width;
    if let Some(watermark) = budget.watermark {
        let pressure = ConsolidationWatermark::measure(&cut);
        match watermark.decide(pressure) {
            WatermarkAction::Skip => {
                mark!(work_ms);
                done!("watermark_skip", Preparation::NoWork)
            }
            WatermarkAction::Base => {}
            WatermarkAction::Boost => run_width = (run_width + 1).min(4),
        }
    }
    if !has_work(&cut.segments, threshold) {
        mark!(work_ms);
        done!("no_work", Preparation::NoWork)
    }
    mark!(work_ms);
    let header = read_header(&cut.header)?;
    if header.dim != config.dim
        || header.total_bits != config.total_bits
        || header.metric != config.metric
        || header.rotator_type != config.rotator_type
        || !lakesoul_vector::rabitq::is_supported_total_bits(header.total_bits)
        || header.ex_bits.checked_add(1) != Some(header.total_bits)
        || !header.padded_dim.is_multiple_of(16)
    {
        done!("header_mismatch", Preparation::Deferred)
    }
    let Some(selected_runs) = choose_runs(
        &cut,
        &header,
        threshold,
        &budget.run,
        run_width,
        budget.aggregate_run_budget,
    ) else {
        done!("choose_runs_none", Preparation::Deferred)
    };
    let proof = match source_proofs
        .lookup_bounded(cut.commit_id, budget.max_proof_bytes)
        .await
    {
        Ok(Some(proof)) => {
            mark!(proof_ms);
            proof
        }
        Ok(None) => {
            mark!(proof_ms);
            done!("proof_missing", Preparation::Deferred)
        }
        Err(error) if is_retryable_conflict(&error) => {
            tracing::debug!(prefix, %error, "bounded vector source proof deferred");
            mark!(proof_ms);
            done!("proof_conflict", Preparation::Deferred)
        }
        Err(error) => return Err(error.into()),
    };
    if proof.protocol_version != INDEX_SOURCE_PROTOCOL_VERSION
        || !proof.visibility_complete
        || proof.table_id != claim.table_id
        || proof.partition_desc != claim.partition_desc
        || proof.table_path != table.canonical_path
        || proof.column != config.column_name
        || proof.bucket_id != bucket
        || proof.index_epoch != claim.index_epoch
        || lakesoul_metadata::index_source::stable_table_properties(
            &proof.table_properties,
        ) != lakesoul_metadata::index_source::stable_table_properties(
            &table.properties,
        )
        || proof.codebook_id.is_empty()
        || !cut_definition_is_current(pool, cut.commit_id, claim).await?
    {
        mark!(definition_ms);
        done!("proof_or_definition_invalid", Preparation::Deferred)
    }
    mark!(definition_ms);
    let pin = match catalog
        .acquire_pinned_read_views(&[(prefix.to_owned(), cut.commit_id)], &claim.owner)
        .await
    {
        Ok(pin) => {
            mark!(pin_ms);
            pin
        }
        Err(error) if is_retryable_conflict(&error) => {
            mark!(pin_ms);
            done!("pin_retry", Preparation::Retry)
        }
        Err(error) => return Err(error.into()),
    };
    let mutation = tokio::select! {
        result = async {
            // Sub-phase timings are returned from this branch and folded into
            // the accumulators after the select: `mark!` cannot be used here
            // because the sibling arm also claims `phase` and `mutation_ms`.
            let mut state_ms = 0u128;
            let mut size_ms = 0u128;
            let chain_started = std::time::Instant::now();
            let mutation_chain_fits = mutation_chain_fits(source, &cut, budget).await?;
            state_ms += chain_started.elapsed().as_millis();
            if !mutation_chain_fits {
                return Ok::<_, rootcause::Report>((None, state_ms, size_ms));
            }
            // Check actual immutable object sizes while the cut is pinned.
            let size_started = std::time::Instant::now();
            for entry in selected_runs.iter().flatten() {
                // A packed layout stores many cluster segments inside one pack
                // object; only standalone segment names are object keys.
                if parse_pack_segment_ref(&entry.filename).is_none() {
                    let path = Path::parse(&entry.filename)?;
                    if path.as_ref() != entry.filename {
                        bail!("invalid selected vector segment object key");
                    }
                }
                // `segment_len` returns the packed byte range length for a pack
                // reference and the object size otherwise, so the catalog size
                // check stays valid for both layouts.
                if source.segment_len(&entry.filename).await? != entry.file_size {
                    bail!("selected vector segment size differs from catalog metadata");
                }
            }
            size_ms += size_started.elapsed().as_millis();
            let load_started = std::time::Instant::now();
            let mutation = load_state(source, cut.mutation_head.as_deref(), cut.mutation_records, cut.version).await?;
            state_ms += load_started.elapsed().as_millis();
            Ok((Some(mutation), state_ms, size_ms))
        } => result?,
        _ = pin.cancelled() => {
            mark!(mutation_ms);
            done!("pin_cancelled", Preparation::Retry)
        }
    };
    mark!(mutation_ms);
    let (mutation, state_ms, size_ms) = mutation;
    mutation_state_ms = state_ms;
    mutation_size_ms = size_ms;
    let Some(mutation) = mutation else {
        done!("mutation_budget", Preparation::Deferred)
    };
    if pin.ensure_valid().is_err() {
        done!("pin_expired", Preparation::Retry)
    }
    done!(
        "ready",
        Preparation::Ready(PreparedRun {
            cut,
            pin,
            selected_runs,
            header,
            mutation,
        })
    )
}

fn is_retryable_conflict(error: &LakeSoulMetaDataError) -> bool {
    matches!(
        error,
        LakeSoulMetaDataError::CommitConflict(_)
            | LakeSoulMetaDataError::IndexVersionConflict { .. }
    )
}

async fn cut_definition_is_current(
    pool: &PooledClient,
    cid: i64,
    claim: &MaintenanceClaim,
) -> crate::Result<bool> {
    // Same guard as ordinary proof publication. Only table definition metadata
    // participates, so the native partition frontier can advance independently.
    let row = pool.query_opt(
        "select p.table_guard=sha256(convert_to(jsonb_build_object( \
          'path',t.table_path,'schema',t.table_schema,'partitions',t.partitions, \
          'ipc',encode(coalesce(t.table_schema_arrow_ipc,''::bytea),'hex'), \
          'hash',coalesce(t.table_schema_arrow_ipc_json_hash,''), \
          'properties',(t.properties::jsonb - 'vector_index_epoch' - 'vector_index_available'))::text,'UTF8')) \
         from index_source_snapshot p join table_info t on t.table_id=p.table_id \
         where p.commit_id=$1 and p.table_id=$2 and p.partition_desc=$3 and p.index_epoch=$4",
        QueryType::RW,
        &[&cid, &claim.table_id, &claim.partition_desc, &claim.index_epoch],
    ).await?;
    Ok(row
        .map(|row| row.try_get::<_, Option<bool>>(0))
        .transpose()?
        .flatten()
        == Some(true))
}

fn read_header(bytes: &[u8]) -> crate::Result<IndexHeader> {
    // RBQH v2 ends after the rotator plus CRC; v3 appends a selector flag and an
    // optional versioned-selector path. Bound the u64 rotator declaration at
    // byte 28 by the slice length before the decoder allocates, then let
    // `deserialize` validate the exact trailing layout and CRC. Comparing the
    // total length against the v2 size would reject every v3 header and make
    // consolidation retry forever once a cluster exceeds the segment budget.
    let Some(length) = bytes.get(28..36) else {
        bail!("truncated vector index header");
    };
    let rotator_bytes = u64::from_le_bytes(length.try_into().expect("eight bytes"));
    if rotator_bytes
        .checked_add(40)
        .is_none_or(|minimum| minimum > bytes.len() as u64)
    {
        bail!("invalid vector index rotation byte count");
    }
    Ok(IndexHeader::deserialize(bytes)?)
}

fn has_work(segments: &[VectorSegmentEntry], threshold: usize) -> bool {
    let mut counts = HashMap::<u32, usize>::new();
    segments.iter().any(|entry| {
        let count = counts.entry(entry.cluster_id).or_default();
        *count += 1;
        *count > threshold
    })
}

type RunCandidate = (u64, u32, Vec<VectorSegmentEntry>);

fn choose_runs(
    cut: &VectorView,
    header: &IndexHeader,
    threshold: usize,
    budget: &EncodedRunBudget,
    max_runs: usize,
    aggregate_run_budget: bool,
) -> Option<Vec<Vec<VectorSegmentEntry>>> {
    if max_runs == 0 {
        return None;
    }
    let mut groups = BTreeMap::<u32, Vec<&VectorSegmentEntry>>::new();
    for entry in &cut.segments {
        groups.entry(entry.cluster_id).or_default().push(entry);
    }
    let mut candidates = Vec::<RunCandidate>::new();
    for (cluster_id, segments) in &mut groups {
        if segments.len() <= threshold {
            continue;
        }
        segments.sort_unstable_by_key(|entry| entry.segment_version);
        let [anchor, deltas @ ..] = segments.as_slice() else {
            continue;
        };
        if anchor.segment_version != 0 || deltas.len() < 2 {
            continue;
        }
        let mut rows = 0usize;
        let mut input_bytes = 0u64;
        let mut key_bytes = 0u64;
        let mut previous_version = 0;
        let mut count = 0;
        for entry in deltas {
            let (Some(next_rows), Some(next_input), Some(next_keys)) = (
                rows.checked_add(entry.num_vectors as usize),
                input_bytes.checked_add(entry.file_size),
                declared_key_bytes(header, entry)
                    .and_then(|size| key_bytes.checked_add(size)),
            ) else {
                break;
            };
            if entry.segment_version <= previous_version
                || entry.birth_version == 0
                || entry.birth_version > cut.version
                || next_rows > budget.max_rows
                || next_input > budget.max_input_bytes.min(budget.max_output_bytes)
                || next_keys > budget.max_key_bytes as u64
            {
                break;
            }
            rows = next_rows;
            input_bytes = next_input;
            key_bytes = next_keys;
            previous_version = entry.segment_version;
            count += 1;
        }
        if count >= 2 {
            candidates.push((
                deltas[0].birth_version,
                *cluster_id,
                deltas[..count].iter().copied().cloned().collect(),
            ));
        }
    }
    // Width one retains the original oldest-birth, then ascending cluster rule.
    candidates.sort_by_key(|(birth, cluster_id, _)| (*birth, *cluster_id));
    let target_width = max_runs.min(candidates.len());
    let original = choose_equal_run_shares(&candidates, header, budget, target_width)?;
    if aggregate_run_budget && original.len() < target_width {
        let packed = pack_run_prefixes(&candidates, header, budget, target_width);
        let retired = |runs: &[Vec<VectorSegmentEntry>]| {
            runs.iter().map(|run| run.len() - 1).sum::<usize>()
        };
        if packed.len() > original.len() && retired(&packed) >= retired(&original) {
            return Some(packed);
        }
    }
    Some(original)
}

fn choose_equal_run_shares(
    candidates: &[RunCandidate],
    header: &IndexHeader,
    budget: &EncodedRunBudget,
    target_width: usize,
) -> Option<Vec<Vec<VectorSegmentEntry>>> {
    for width in (1..=target_width).rev() {
        let per_run_rows = budget.max_rows / width;
        let per_run_input = budget.max_input_bytes / width as u64;
        let per_run_output = budget.max_output_bytes / width as u64;
        let per_run_bytes = per_run_input.min(per_run_output);
        let per_run_keys = budget.max_key_bytes as u64 / width as u64;
        let mut chosen = Vec::with_capacity(width);
        for (candidate_index, candidate) in candidates.iter().enumerate() {
            if candidate.2.len() < 2 {
                continue;
            }
            let first_two = &candidate.2[..2];
            let minimum_rows = first_two.iter().try_fold(0usize, |total, entry| {
                total.checked_add(entry.num_vectors as usize)
            })?;
            let minimum_input = first_two
                .iter()
                .try_fold(0u64, |total, entry| total.checked_add(entry.file_size))?;
            let minimum_keys = first_two.iter().try_fold(0u64, |total, entry| {
                total.checked_add(declared_key_bytes(header, entry)?)
            })?;
            if minimum_rows <= per_run_rows
                && minimum_input <= per_run_bytes
                && minimum_keys <= per_run_keys
            {
                chosen.push(candidate);
                if chosen.len() == width {
                    break;
                }
            } else if candidate_index == 0 {
                // This run fits the complete admission budget but not this
                // width's share. Try a narrower batch instead of repeatedly
                // serving newer small clusters while this one stays hot.
                break;
            }
        }
        if chosen.len() != width {
            continue;
        }

        let mut selected = Vec::with_capacity(width);
        let (mut total_rows, mut total_input, mut total_keys) = (0usize, 0u64, 0u64);
        for candidate in chosen {
            let (mut rows, mut input_bytes, mut key_bytes) = (0usize, 0u64, 0u64);
            let mut prefix = Vec::new();
            for entry in &candidate.2 {
                let (Some(next_rows), Some(next_input), Some(next_keys)) = (
                    rows.checked_add(entry.num_vectors as usize),
                    input_bytes.checked_add(entry.file_size),
                    declared_key_bytes(header, entry)
                        .and_then(|bytes| key_bytes.checked_add(bytes)),
                ) else {
                    break;
                };
                if next_rows > per_run_rows
                    || next_input > per_run_bytes
                    || next_keys > per_run_keys
                {
                    break;
                }
                rows = next_rows;
                input_bytes = next_input;
                key_bytes = next_keys;
                prefix.push(entry.clone());
            }
            if prefix.len() < 2 {
                break;
            }
            total_rows = total_rows.checked_add(rows)?;
            total_input = total_input.checked_add(input_bytes)?;
            total_keys = total_keys.checked_add(key_bytes)?;
            selected.push(prefix);
        }
        if selected.len() == width
            && total_rows <= budget.max_rows
            && total_input <= budget.max_input_bytes
            && total_input <= budget.max_output_bytes
            && total_keys <= budget.max_key_bytes as u64
        {
            return Some(selected);
        }
    }
    None
}

#[derive(Clone, Copy, Default)]
struct RunCost {
    rows: usize,
    bytes: u64,
    key_bytes: u64,
}

impl RunCost {
    fn try_add(
        self,
        entry: &VectorSegmentEntry,
        header: &IndexHeader,
        budget: &EncodedRunBudget,
    ) -> Option<Self> {
        let next = Self {
            rows: self.rows.checked_add(entry.num_vectors as usize)?,
            bytes: self.bytes.checked_add(entry.file_size)?,
            key_bytes: self
                .key_bytes
                .checked_add(declared_key_bytes(header, entry)?)?,
        };
        (next.rows <= budget.max_rows
            && next.bytes <= budget.max_input_bytes.min(budget.max_output_bytes)
            && next.key_bytes <= budget.max_key_bytes as u64)
            .then_some(next)
    }
}

fn pack_run_prefixes(
    candidates: &[RunCandidate],
    header: &IndexHeader,
    budget: &EncodedRunBudget,
    width: usize,
) -> Vec<Vec<VectorSegmentEntry>> {
    let mut cost = RunCost::default();
    let mut selected = Vec::with_capacity(width);
    for (_, _, run) in candidates {
        // Candidate construction already checked each prefix and its birth order.
        // Reserve the oldest admissible pair before considering younger runs.
        let Some(next) = cost
            .try_add(&run[0], header, budget)
            .and_then(|next| next.try_add(&run[1], header, budget))
        else {
            continue;
        };
        cost = next;
        selected.push((run, 2));
        if selected.len() == width {
            break;
        }
    }
    loop {
        let mut progressed = false;
        for (run, length) in &mut selected {
            if let Some(next) = run
                .get(*length)
                .and_then(|entry| cost.try_add(entry, header, budget))
            {
                *length += 1;
                cost = next;
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }
    selected
        .into_iter()
        .map(|(run, length)| run[..length].to_vec())
        .collect()
}

fn declared_key_bytes(header: &IndexHeader, entry: &VectorSegmentEntry) -> Option<u64> {
    use lakesoul_vector::rabitq::fastscan_kernel::FASTSCAN_BATCH_SIZE;

    // SEG2 carries a 21-byte prefix, batch and extended-code lengths, and CRC.
    // Only the key payload length varies when dimension and row count are fixed.
    const FIXED_BYTES: u64 = 21 + 8 + 4 + 4;
    const ROW_FRAMING: u64 = 4 + 8 + 4 * size_of::<f32>() as u64;
    let dim = u64::try_from(header.padded_dim).ok()?;
    let batch_size = FASTSCAN_BATCH_SIZE as u64;
    let rows = u64::from(entry.num_vectors);
    let ex_bytes = dim.checked_mul(header.ex_bits as u64)? / 8;
    let row_bytes = rows.checked_mul(ROW_FRAMING.checked_add(ex_bytes)?)?;
    let batch_stride = batch_size.checked_mul(dim / 8 + 3 * size_of::<f32>() as u64)?;
    let batch_bytes = rows.div_ceil(batch_size).checked_mul(batch_stride)?;
    let overhead = FIXED_BYTES
        .checked_add(dim.checked_mul(size_of::<f32>() as u64)?)?
        .checked_add(row_bytes)?
        .checked_add(batch_bytes)?;
    entry.file_size.checked_sub(overhead)
}

fn segment_entry(entry: &VectorSegmentEntry) -> SegmentEntry {
    SegmentEntry {
        cluster_id: entry.cluster_id,
        segment_version: entry.segment_version,
        segment_filename: entry.filename.clone(),
        num_vectors: entry.num_vectors,
        file_size: entry.file_size,
        data_files: entry.data_files.clone(),
        birth_version: entry.birth_version,
    }
}

/// Inspect only object sizes and bounded mutation headers before loading state.
/// Serialized bytes and the maximum number of decoded entries bound admission.
async fn mutation_chain_fits(
    source: &IndexStore,
    cut: &VectorView,
    budget: &VectorConsolidationBudget,
) -> crate::Result<bool> {
    if cut.mutation_head.is_some() != (cut.mutation_records > 0) {
        bail!("vector cut has inconsistent mutation descriptors");
    }
    if cut.mutation_records > budget.max_mutation_records {
        return Ok(false);
    }
    let directory = format!("{MUTATIONS_PREFIX}/g{:08}/", cut.generation);
    let mut next = cut.mutation_head.clone();
    let mut seen = HashSet::new();
    let mut serialized = 0u64;
    let mut decoded = 0u64;
    let mut newer = None;
    while let Some(key) = next.take() {
        let leaf = key
            .strip_prefix(&directory)
            .ok_or_else(|| report!("mutation lies outside its vector generation"))?;
        if !leaf.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
        }) || !(leaf.ends_with(".delta") || leaf.ends_with(".checkpoint"))
            || seen.len() >= cut.mutation_records as usize
            || !seen.insert(key.clone())
        {
            bail!("invalid or cyclic vector mutation chain");
        }
        let path = source.full_path(&key);
        let length = source.store.head(&path).await?.size;
        let Some(total) = serialized.checked_add(length) else {
            return Ok(false);
        };
        serialized = total;
        if serialized > budget.max_mutation_object_bytes {
            return Ok(false);
        }
        if length < 28 {
            bail!("truncated vector mutation record");
        }
        let prefix = source.store.get_range(&path, 0..24).await?;
        let prefix: [u8; 24] = prefix
            .as_ref()
            .try_into()
            .map_err(|_| report!("truncated vector mutation header"))?;
        let version = u32::from_le_bytes(prefix[4..8].try_into().expect("version bytes"));
        let revision =
            u64::from_le_bytes(prefix[8..16].try_into().expect("revision bytes"));
        if version != 1
            || revision == 0
            || revision > cut.version
            || newer.is_some_and(|previous| revision >= previous)
        {
            bail!("invalid vector mutation revision or format");
        }
        newer = Some(revision);
        let (entries, payload_start, min_entry_bytes) = match &prefix[..4] {
            b"LSMC" if leaf.ends_with(".checkpoint") => (
                u64::from_le_bytes(
                    prefix[16..24].try_into().expect("checkpoint entry count"),
                ),
                24,
                5,
            ),
            b"LSMD" if leaf.ends_with(".delta") => {
                let parent_len = u64::from(u32::from_le_bytes(
                    prefix[16..20].try_into().expect("parent length"),
                ));
                let payload_start = 28 + parent_len;
                if parent_len > 1024 || payload_start > length - 4 {
                    bail!("invalid vector mutation parent length");
                }
                let suffix = source.store.get_range(&path, 20..payload_start).await?;
                if suffix.len() as u64 != parent_len + 8 {
                    bail!("truncated vector mutation parent or entry count");
                }
                let (parent, count) = suffix.split_at(parent_len as usize);
                if !parent.is_empty() {
                    next = Some(std::str::from_utf8(parent)?.to_owned());
                }
                (
                    u64::from_le_bytes(count.try_into().expect("delta entry count")),
                    payload_start,
                    4,
                )
            }
            _ => bail!("invalid vector mutation record type"),
        };
        if entries > (length - 4 - payload_start) / min_entry_bytes {
            bail!("vector mutation count exceeds encoded record size");
        }
        // Count entries before deduplication. Encoded bytes bound the key
        // buffers plus framing. The core checks the merged state again.
        let Some(total) = entries
            .checked_mul(size_of::<(IndexKey, u64)>() as u64)
            .and_then(|bytes| bytes.checked_add(length))
            .and_then(|bytes| decoded.checked_add(bytes))
        else {
            return Ok(false);
        };
        decoded = total;
        if decoded > budget.run.max_mutation_bytes as u64 {
            return Ok(false);
        }
    }
    if seen.len() != cut.mutation_records as usize {
        bail!("vector mutation chain length differs from catalog metadata");
    }
    Ok(true)
}

#[cfg(test)]
mod chooser_fairness_tests {
    use super::*;
    use lakesoul_vector::rabitq::rotation::DynamicRotator;
    use lakesoul_vector::{Metric, RotatorType};

    const OLDEST_CLUSTER: u32 = 4;

    fn header() -> IndexHeader {
        let rotator = DynamicRotator::new(64, RotatorType::FhtKacRotator, 42);
        IndexHeader {
            dim: rotator.dim(),
            padded_dim: rotator.padded_dim(),
            metric: Metric::L2,
            rotator_type: rotator.rotator_type(),
            rotator_data: rotator.serialize(),
            ex_bits: 0,
            total_bits: 1,
            key_kind: 1,
            selector_path: None,
        }
    }

    fn five_cluster_cut(
        header: &IndexHeader,
        oldest_delta_rows: u32,
        hot_birth: u64,
    ) -> VectorView {
        let mut segments = Vec::new();
        for cluster_id in 0..=OLDEST_CLUSTER {
            let (delta_rows, birth) = if cluster_id == OLDEST_CLUSTER {
                (oldest_delta_rows, 2)
            } else {
                (64, hot_birth)
            };
            for (segment_version, birth_version, num_vectors) in [
                (0, 1, 32),
                (1, birth, delta_rows),
                (2, birth + 1, delta_rows),
            ] {
                segments.push(VectorSegmentEntry {
                    cluster_id,
                    segment_version,
                    filename: format!(
                        "cluster_{cluster_id}_{segment_version}_{birth_version}.seg"
                    ),
                    num_vectors,
                    // Leave room for SEG2 framing and keys in the descriptor.
                    file_size: 4096 + 64 * u64::from(num_vectors),
                    data_files: Vec::new(),
                    birth_version,
                });
            }
        }
        VectorView {
            shard_id: 1,
            commit_id: hot_birth as i64,
            generation: 1,
            version: hot_birth + 1,
            header: header.serialize(),
            segments,
            covered_files: None,
            mutation_head: None,
            mutation_records: 0,
        }
    }

    fn selected_clusters(
        cut: &VectorView,
        header: &IndexHeader,
        budget: &EncodedRunBudget,
    ) -> Vec<u32> {
        choose_runs(cut, header, 2, budget, 4, false)
            .expect("these cuts have eligible delta pairs")
            .iter()
            .map(|run| {
                let [first, second] = run.as_slice() else {
                    panic!("the run must contain the two deltas: {run:?}");
                };
                assert_eq!((first.segment_version, second.segment_version), (1, 2));
                assert_eq!(first.cluster_id, second.cluster_id);
                first.cluster_id
            })
            .collect()
    }

    #[test]
    fn oldest_eligible_run_survives_repeated_hot_cluster_cuts() {
        let header = header();
        let budget = VectorConsolidationBudget::default().run;
        for hot_birth in [10, 20, 30] {
            // Four newer clusters remain eligible. The oldest pair has 20,000
            // rows, which fit only at width one under the 32,768-row budget.
            let cut = five_cluster_cut(&header, 10_000, hot_birth);
            assert_eq!(selected_clusters(&cut, &header, &budget), [OLDEST_CLUSTER]);
        }
    }

    #[test]
    fn aggregate_budget_reserves_the_oldest_pair_and_packs_small_runs() {
        let header = header();
        let budget = VectorConsolidationBudget::default().run;
        for hot_birth in [10, 20, 30] {
            let cut = five_cluster_cut(&header, 10_000, hot_birth);
            let selected = choose_runs(&cut, &header, 2, &budget, 4, true).unwrap();
            let clusters = selected
                .iter()
                .map(|run| run[0].cluster_id)
                .collect::<Vec<_>>();
            assert_eq!(clusters, [OLDEST_CLUSTER, 0, 1, 2]);
            let cost = selected
                .iter()
                .flatten()
                .try_fold(RunCost::default(), |cost, entry| {
                    cost.try_add(entry, &header, &budget)
                })
                .expect(
                    "aggregate row, key and byte budgets apply to the combined batch",
                );
            assert_eq!(cost.rows, 20_384);
        }
    }

    #[test]
    fn selects_the_widest_batch_that_includes_the_oldest_run() {
        let header = header();
        let budget = VectorConsolidationBudget::default().run;
        // Each limit puts the oldest pair between the shares for widths 4 and 3.
        for (resource, delta_rows, budget) in [
            ("rows", 5_000, budget),
            (
                "input bytes",
                128,
                EncodedRunBudget {
                    max_input_bytes: 80 * 1024,
                    ..budget
                },
            ),
            (
                "output bytes",
                128,
                EncodedRunBudget {
                    max_output_bytes: 80 * 1024,
                    ..budget
                },
            ),
            (
                "key bytes",
                128,
                EncodedRunBudget {
                    max_key_bytes: 44 * 1024,
                    ..budget
                },
            ),
        ] {
            let cut = five_cluster_cut(&header, delta_rows, 10);
            assert_eq!(
                selected_clusters(&cut, &header, &budget),
                [OLDEST_CLUSTER, 0, 1],
                "{resource}"
            );
        }
    }

    #[test]
    fn oldest_cluster_over_the_global_budget_does_not_block_younger_runs() {
        let header = header();
        let budget = VectorConsolidationBudget::default().run;
        let cut = five_cluster_cut(&header, 16_385, 10);
        assert_eq!(selected_clusters(&cut, &header, &budget), [0, 1, 2, 3]);
    }
}

#[cfg(test)]
mod header_layout_tests {
    use super::read_header;
    use lakesoul_vector::rabitq::rotation::DynamicRotator;
    use lakesoul_vector::rabitq::segment::IndexHeader;
    use lakesoul_vector::{Metric, RotatorType};

    fn header(selector_path: Option<&str>) -> IndexHeader {
        let rotator = DynamicRotator::new(64, RotatorType::FhtKacRotator, 42);
        IndexHeader {
            dim: rotator.dim(),
            padded_dim: rotator.padded_dim(),
            metric: Metric::L2,
            rotator_type: rotator.rotator_type(),
            rotator_data: rotator.serialize(),
            ex_bits: 0,
            total_bits: 1,
            key_kind: 1,
            selector_path: selector_path.map(str::to_owned),
        }
    }

    #[test]
    fn current_v3_headers_parse_with_and_without_selector_path() {
        // The catalog stores HEADER_VERSION (v3) bytes, which append a selector
        // flag after the rotator. Consolidation must accept them or every
        // cluster above the segment budget retries forever.
        let legacy = header(None).serialize();
        assert_eq!(read_header(&legacy).unwrap().serialize(), legacy);
        let versioned = header(Some("selector/selector_v2.bin")).serialize();
        let parsed = read_header(&versioned).unwrap();
        assert_eq!(
            parsed.selector_path.as_deref(),
            Some("selector/selector_v2.bin")
        );
        assert_eq!(parsed.serialize(), versioned);
    }

    #[test]
    fn a_truncated_or_lying_rotator_length_is_still_rejected() {
        let bytes = header(None).serialize();
        assert!(read_header(&bytes[..20]).is_err());
        // Claim a rotator larger than the slice instead of letting the decoder
        // allocate from an untrusted u64.
        let mut lying = bytes.clone();
        lying[28..36].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(read_header(&lying).is_err());
    }
}

#[cfg(test)]
mod watermark_tests {
    use super::{ConsolidationWatermark, ShardPressure, WatermarkAction};

    fn pressure(segments: usize, bytes: u64, mutations: u32) -> ShardPressure {
        ShardPressure {
            max_cluster_segments: segments,
            encoded_bytes: bytes,
            mutation_records: mutations,
        }
    }

    #[test]
    fn watermark_separates_idle_base_and_boost_pressure() {
        let watermark = ConsolidationWatermark {
            target_segments: 8,
            target_bytes: 1024,
            target_mutation_records: 4,
        };
        assert_eq!(
            watermark.decide(pressure(8, 1024, 4)),
            WatermarkAction::Skip
        );
        assert_eq!(watermark.decide(pressure(9, 0, 0)), WatermarkAction::Base);
        assert_eq!(
            watermark.decide(pressure(0, 2049, 0)),
            WatermarkAction::Boost
        );
        assert_eq!(watermark.decide(pressure(0, 0, 9)), WatermarkAction::Boost);
        assert_eq!(watermark.decide(pressure(17, 0, 0)), WatermarkAction::Boost);
    }

    #[test]
    fn boost_is_reachable_only_above_twice_the_target() {
        let watermark = ConsolidationWatermark::default();
        assert_eq!(watermark.decide(pressure(16, 0, 0)), WatermarkAction::Base);
        assert_eq!(watermark.decide(pressure(17, 0, 0)), WatermarkAction::Boost);
    }
}

#[cfg(test)]
mod debt_convergence_tests {
    use super::consolidation_remaining;

    #[test]
    fn a_pass_with_debt_but_no_publication_settles() {
        assert!(!consolidation_remaining(false, true, 0));
    }

    #[test]
    fn work_or_pagination_keeps_the_pass_pending() {
        assert!(consolidation_remaining(false, true, 1));
        // Progress without remaining debt settles the pass.
        assert!(!consolidation_remaining(false, false, 1));
        assert!(consolidation_remaining(true, false, 0));
        assert!(consolidation_remaining(true, true, 0));
        assert!(!consolidation_remaining(false, false, 0));
    }
}
