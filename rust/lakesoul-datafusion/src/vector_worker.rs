// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Bounded background execution for durable vector maintenance claims.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use lakesoul_metadata::maintenance::{
    MaintenanceActions, MaintenanceClaim, MaintenanceRequest, MaintenanceState,
    MaintenanceStatus, VectorMicrobatchPolicy,
};
use lakesoul_metadata::{MetaDataClientRef, QueryType};
use lakesoul_vector::compaction::EncodedCompactionStats;
use rootcause::{bail, report};
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{Instant, interval_at};

use crate::vector_index::{
    VECTOR_INDEX_EPOCH_KEY, parse_vector_index_from_table_properties,
};
use crate::vector_maintenance::{
    VerifiedMaintenanceReport, balanced_policy_enabled,
    consolidate_claimed_vector_indexes, maintain_claimed_vector_indexes,
};

const MAX_CLAIM_LIMIT: usize = 4;
const MAX_MICROBATCH_CANDIDATES: usize = 256;
const VECTOR_ACTION_BITS: i32 = 0b0110;
const MAX_CONSECUTIVE_READY_POLLS: usize = 3;

/// Fixed number of encoded runs combined in one bounded catalog publication.
///
/// This used to be the `--consolidation-runs-per-publication` flag. The flag is
/// gone from the CLI because the measurement picked the value for us: 2 -> 4 cut
/// the maintenance window from 78.7 s to 52.1 s (3x3 interleaved, 1008 -> 760
/// segments, publication count 996 -> 510, ANN 0.975 unchanged), while 8 and 16
/// changed the publication count by zero. The online profile defers
/// consolidation, so this value only takes effect in the maintenance window.
pub const CONSOLIDATION_RUNS_PER_PUBLICATION: usize = 4;

/// The two automatic-compaction profiles exposed by the maintenance binary.
///
/// A profile collapses the per-flag compaction surface into the two operating
/// windows the measurements support. Passing the advanced flag explicitly still
/// overrides the preset; omitting `--profile` applies no preset at all so the
/// previous flag-driven configuration stays available unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum AutoCompactionProfile {
    /// Online write window: 50 ms poll, highest catch-up priority, consolidation
    /// deferred and lagging publications throttled.
    Online,
    /// Maintenance window: 20 ms poll, bounded + watermark consolidation, and
    /// catch-up forced back on.
    Maintenance,
}

/// Settings one profile supplies before explicit advanced flags are applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AutoCompactionPreset {
    pub poll_interval_millis: u64,
    pub bounded_consolidation: bool,
    pub watermark_consolidation: bool,
    pub max_segments_per_cluster: usize,
    pub vector_gc_auto: bool,
}

impl AutoCompactionProfile {
    /// Expand the profile to the measured values for its window.
    pub const fn preset(self) -> AutoCompactionPreset {
        match self {
            // 20 ms polls made the online drain 11.4% worse (publication
            // contention), so the online window keeps 50 ms.
            Self::Online => AutoCompactionPreset {
                poll_interval_millis: 50,
                bounded_consolidation: false,
                watermark_consolidation: false,
                max_segments_per_cluster: 8,
                // Automatic expired-object reclamation stays opt-in.
                vector_gc_auto: false,
            },
            // 50 -> 20 ms cut the maintenance window by 28.6%-33.0%; target 2
            // creates the measured real debt (1008 segments) that converges to
            // 760. No consolidation budget is preset here: those limits stay the
            // `VectorConsolidationBudget::default()` constants.
            Self::Maintenance => AutoCompactionPreset {
                poll_interval_millis: 20,
                bounded_consolidation: true,
                watermark_consolidation: true,
                max_segments_per_cluster: 2,
                vector_gc_auto: false,
            },
        }
    }

    /// Catch-up switches the binary exports once at startup, before any worker
    /// thread exists.
    ///
    /// The catch-up, publication and consolidation readers look these up through
    /// `std::env` on worker threads, so a profile writes all four keys instead
    /// of relying on ambient values: the online window defers consolidation
    /// (merging in the shared lane pushed the drain to 55-79 s) and throttles the
    /// lagging publication path measured to regress the write tail, while the
    /// maintenance window forces catch-up back on. `SKIP_OVER_BUDGET` stays on in
    /// both windows (idle tail 764.7 -> 363.6 ms).
    pub const fn catchup_environment(self) -> [(&'static str, &'static str); 4] {
        match self {
            Self::Online => [
                ("LAKESOUL_VECTOR_DEFER_CONSOLIDATION", "1"),
                ("LAKESOUL_VECTOR_LAGGING_PUBLICATION", "1"),
                ("LAKESOUL_VECTOR_CATCHUP_MIN_INTERVAL_MS", "1000"),
                ("LAKESOUL_VECTOR_CONSOLIDATION_SKIP_OVER_BUDGET", "1"),
            ],
            Self::Maintenance => [
                ("LAKESOUL_VECTOR_DEFER_CONSOLIDATION", "0"),
                ("LAKESOUL_VECTOR_LAGGING_PUBLICATION", "0"),
                ("LAKESOUL_VECTOR_CATCHUP_MIN_INTERVAL_MS", "0"),
                ("LAKESOUL_VECTOR_CONSOLIDATION_SKIP_OVER_BUDGET", "1"),
            ],
        }
    }
}

/// Advanced settings that stay overridable under a profile.
///
/// `None` means the operator did not pass the flag, so the profile preset (or
/// the caller's base configuration) applies. Explicit values always win,
/// including `Some(false)` to turn a preset-on switch off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AutoCompactionOverrides {
    pub poll_interval_millis: Option<u64>,
    pub bounded_consolidation: Option<bool>,
    pub watermark_consolidation: Option<bool>,
    pub max_segments_per_cluster: Option<usize>,
    pub vector_gc_auto: Option<bool>,
}

/// Apply an optional profile preset, then every explicitly passed advanced
/// setting, and validate the result.
///
/// With no profile and no overrides the configuration equals `base`, so the
/// pre-profile defaults stay available. `base` carries the knobs no profile owns
/// (queue limits, microbatch policy, table scope) plus the two collapsed knobs,
/// which the binary fixes to their measured internal values.
pub fn resolve_auto_compaction_config(
    profile: Option<AutoCompactionProfile>,
    overrides: AutoCompactionOverrides,
    base: VectorWorkerConfig,
) -> crate::Result<VectorWorkerConfig> {
    let mut config = base;
    if let Some(profile) = profile {
        let preset = profile.preset();
        config.poll_interval_millis = Some(preset.poll_interval_millis);
        config.bounded_consolidation = preset.bounded_consolidation;
        config.watermark_consolidation = preset.watermark_consolidation;
        config.max_segments_per_cluster = preset.max_segments_per_cluster;
        config.vector_gc_auto = preset.vector_gc_auto;
    }
    if let Some(poll_interval_millis) = overrides.poll_interval_millis {
        config.poll_interval_millis = Some(poll_interval_millis);
    }
    if let Some(bounded_consolidation) = overrides.bounded_consolidation {
        config.bounded_consolidation = bounded_consolidation;
    }
    if let Some(watermark_consolidation) = overrides.watermark_consolidation {
        config.watermark_consolidation = watermark_consolidation;
    }
    if let Some(max_segments_per_cluster) = overrides.max_segments_per_cluster {
        config.max_segments_per_cluster = max_segments_per_cluster;
    }
    if let Some(vector_gc_auto) = overrides.vector_gc_auto {
        config.vector_gc_auto = vector_gc_auto;
    }
    config.validate()?;
    Ok(config)
}

fn vector_actions() -> MaintenanceActions {
    MaintenanceActions::INDEX_CATCHUP | MaintenanceActions::CONSOLIDATE
}

/// Resource and lease limits for one vector-worker loop.
#[derive(Clone, Debug)]
pub struct VectorWorkerConfig {
    /// Optional table scope for targeted workers and isolated integrations.
    pub table_id: Option<String>,
    /// Number of durable rows to claim per pass. Claims execute sequentially.
    pub claim_limit: usize,
    /// Lease duration, renewed at one third of this interval.
    pub lease_ttl: Duration,
    /// Delay between queue passes and reconciliation scans.
    pub poll_interval_seconds: u64,
    /// Optional sub-second poll interval that overrides
    /// `poll_interval_seconds`. Kept optional so the default cadence and all
    /// existing callers are unchanged.
    pub poll_interval_millis: Option<u64>,
    /// Maximum immutable segments retained per IVF cluster after consolidation.
    pub max_segments_per_cluster: usize,
    /// Explicit vector-only rollout switch. Every vector reader/builder must use
    /// exact-CID pins before same-generation segment retirement is enabled.
    pub bounded_consolidation: bool,
    /// Maximum encoded runs combined in one bounded catalog publication.
    /// The claim's existing run and byte budgets still apply.
    pub consolidation_runs_per_publication: usize,
    /// Allow compatible runs to share the aggregate claim resource budget.
    pub aggregate_run_budget: bool,
    /// Optional catchup admission thresholds. Waiting candidates hold no lease.
    pub microbatch: Option<VectorMicrobatchPolicy>,
    /// Try the bounded partition-local append estimate instead of a table snapshot.
    pub microbatch_bounded_suffix: bool,
    /// Automatic consolidation driven by real shard watermarks (segment count,
    /// encoded bytes, mutation-chain length) instead of the legacy
    /// threshold-only pages. Off by default.
    pub watermark_consolidation: bool,
    /// Optional shorter delay after productive consolidation with ready debt.
    pub ready_consolidation_poll: Option<Duration>,
    /// Drive the automatic expired-object reclamation actor from this worker.
    ///
    /// Off by default. The engine (retirement registry, no-resurrection fence,
    /// slow delete after the metadata lock is released) already exists and is
    /// covered by the vector_gc suite; this switch only decides whether the
    /// worker schedules it. Step 1 wires configuration only: the driver is
    /// added in a follow-up step, so enabling it currently changes nothing.
    pub vector_gc_auto: bool,
}

impl Default for VectorWorkerConfig {
    fn default() -> Self {
        Self {
            table_id: None,
            claim_limit: 1,
            lease_ttl: Duration::from_secs(120),
            poll_interval_seconds: 5,
            poll_interval_millis: None,
            max_segments_per_cluster: 8,
            bounded_consolidation: false,
            consolidation_runs_per_publication: 1,
            aggregate_run_budget: false,
            microbatch: None,
            microbatch_bounded_suffix: false,
            watermark_consolidation: false,
            ready_consolidation_poll: None,
            vector_gc_auto: false,
        }
    }
}

impl VectorWorkerConfig {
    /// Effective delay between queue passes.
    pub fn poll_interval(&self) -> Duration {
        self.poll_interval_millis
            .map(Duration::from_millis)
            .unwrap_or_else(|| Duration::from_secs(self.poll_interval_seconds))
    }

    fn validate(&self) -> crate::Result<()> {
        if self
            .table_id
            .as_ref()
            .is_some_and(|table| table.trim().is_empty())
        {
            bail!("vector worker table_id must not be empty")
        }
        if !(1..=MAX_CLAIM_LIMIT).contains(&self.claim_limit) {
            bail!("vector worker claim_limit must be in 1..={MAX_CLAIM_LIMIT}")
        }
        if self.lease_ttl.as_secs() < 3 {
            bail!("vector worker lease_ttl must be at least three seconds")
        }
        if self.poll_interval_seconds == 0 {
            bail!("vector worker poll_interval_seconds must be positive")
        }
        // A write burst can outrun a 100 ms poll by an order of magnitude: the
        // shard then has to catch up a whole backlog in one pass at the last
        // ACK. Allow a sub-100 ms cadence (still bounded against busy-spin) so
        // an operator can keep the worker inside one or two source revisions.
        if self
            .poll_interval_millis
            .is_some_and(|millis| !(20..=3_600_000).contains(&millis))
        {
            bail!("vector worker poll_interval_millis must be in 20..=3600000")
        }
        if self.max_segments_per_cluster == 0 {
            bail!("vector worker max_segments_per_cluster must be positive")
        }
        if !(1..=4).contains(&self.consolidation_runs_per_publication) {
            bail!("vector consolidation_runs_per_publication must be in 1..=4")
        }
        if self.bounded_consolidation && self.max_segments_per_cluster < 2 {
            bail!("bounded vector consolidation requires max_segments_per_cluster >= 2")
        }
        if self.watermark_consolidation && !self.bounded_consolidation {
            bail!("watermark vector consolidation requires bounded consolidation")
        }
        if self.aggregate_run_budget
            && (!self.bounded_consolidation
                || self.consolidation_runs_per_publication < 2)
        {
            bail!(
                "aggregate run budgets require bounded consolidation and at least two runs per publication"
            );
        }
        if self.microbatch_bounded_suffix && self.microbatch.is_none() {
            bail!("bounded suffix estimation requires vector microbatch admission");
        }
        if let Some(policy) = &self.microbatch {
            policy.validate()?;
            if !self.bounded_consolidation {
                bail!("vector microbatch requires bounded_consolidation")
            }
        }
        if self.vector_gc_auto && (self.table_id.is_none() || self.claim_limit != 1) {
            bail!("automatic vector gc requires a table scope and claim_limit=1");
        }
        if let Some(delay) = self.ready_consolidation_poll {
            if !self.bounded_consolidation
                || self.table_id.is_none()
                || self.claim_limit != 1
            {
                bail!(
                    "ready consolidation polling requires bounded consolidation, a table scope, and claim_limit=1"
                );
            }
            if !(Duration::from_millis(100)..=Duration::from_secs(1)).contains(&delay)
                || delay >= self.poll_interval()
            {
                bail!(
                    "ready consolidation poll delay must be 100..=1000 ms and shorter than the regular poll"
                );
            }
        }
        Ok(())
    }

    fn heartbeat_interval(&self) -> Duration {
        Duration::from_secs((self.lease_ttl.as_secs() / 3).max(1))
    }
}

/// Work completed by one bounded worker pass.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VectorWorkerReport {
    pub reconciled: usize,
    pub claimed: usize,
    pub completed: usize,
    pub failed: usize,
    pub catchup: VerifiedMaintenanceReport,
    pub consolidated_shards: usize,
    pub consolidated_runs: usize,
    /// Work from confirmed bounded replacement publications in reported claims.
    pub consolidation_published_work: EncodedCompactionStats,
    pub consolidation_admitted_runs: usize,
    pub consolidation_publication_conflicts: usize,
    pub consolidation_deferred_shard_visits: usize,
    /// Bounded consolidation and catchup service times within reported claims.
    pub consolidation_elapsed: Duration,
    pub catchup_elapsed: Duration,
    /// Captured claims released with remaining work; not completed catchup.
    pub yielded: usize,
    pub deferred_catchup: usize,
    /// Candidates whose estimator established a pending encoded byte count.
    pub microbatch_estimated: usize,
    /// Wall time spent in the optional estimator, excluding claims and builds.
    pub microbatch_estimate_elapsed: Duration,
    /// Waiting catchup candidates observed before claiming; no lease is held.
    pub microbatch_waiting: usize,
    /// Earliest remaining eligibility delay observed by this pass, not an SLO.
    pub microbatch_next_wake: Option<Duration>,
    /// Productive claims whose completed queue targets still have ready consolidation debt.
    pub ready_consolidation_claims: usize,
    /// Short delay intervals that elapsed before the worker polled again.
    pub accelerated_consolidation_polls: usize,
    pub garbage: crate::vector_gc::VectorGcReport,
    /// Automatic expired-object reclamation driven by this worker, if enabled.
    ///
    /// Kept separate from `garbage` so callers can tell the retention sweep from
    /// the retirement-registry driven reclamation, and so enabling it cannot be
    /// confused with the maintenance drain.
    pub automatic_gc: crate::vector_gc::automatic::AutomaticVectorGcReport,
}

impl VectorWorkerReport {
    fn add(&mut self, other: &Self) {
        self.reconciled = self.reconciled.saturating_add(other.reconciled);
        self.claimed = self.claimed.saturating_add(other.claimed);
        self.completed = self.completed.saturating_add(other.completed);
        self.failed = self.failed.saturating_add(other.failed);
        self.catchup.published = self
            .catchup
            .published
            .saturating_add(other.catchup.published);
        self.catchup.rebuilt = self.catchup.rebuilt.saturating_add(other.catchup.rebuilt);
        self.catchup.delta = self.catchup.delta.saturating_add(other.catchup.delta);
        self.catchup.noop = self.catchup.noop.saturating_add(other.catchup.noop);
        self.consolidated_shards = self
            .consolidated_shards
            .saturating_add(other.consolidated_shards);
        self.consolidated_runs = self
            .consolidated_runs
            .saturating_add(other.consolidated_runs);
        crate::vector_consolidation::add_encoded_work(
            &mut self.consolidation_published_work,
            &other.consolidation_published_work,
        );
        self.consolidation_admitted_runs = self
            .consolidation_admitted_runs
            .saturating_add(other.consolidation_admitted_runs);
        self.consolidation_publication_conflicts = self
            .consolidation_publication_conflicts
            .saturating_add(other.consolidation_publication_conflicts);
        self.consolidation_deferred_shard_visits = self
            .consolidation_deferred_shard_visits
            .saturating_add(other.consolidation_deferred_shard_visits);
        self.consolidation_elapsed = self
            .consolidation_elapsed
            .saturating_add(other.consolidation_elapsed);
        self.catchup_elapsed = self.catchup_elapsed.saturating_add(other.catchup_elapsed);
        self.yielded = self.yielded.saturating_add(other.yielded);
        self.deferred_catchup =
            self.deferred_catchup.saturating_add(other.deferred_catchup);
        self.microbatch_estimated = self
            .microbatch_estimated
            .saturating_add(other.microbatch_estimated);
        self.microbatch_estimate_elapsed = self
            .microbatch_estimate_elapsed
            .saturating_add(other.microbatch_estimate_elapsed);
        self.microbatch_waiting = self
            .microbatch_waiting
            .saturating_add(other.microbatch_waiting);
        self.microbatch_next_wake =
            match (self.microbatch_next_wake, other.microbatch_next_wake) {
                (Some(left), Some(right)) => Some(left.min(right)),
                (left, right) => left.or(right),
            };
        self.ready_consolidation_claims = self
            .ready_consolidation_claims
            .saturating_add(other.ready_consolidation_claims);
        self.accelerated_consolidation_polls = self
            .accelerated_consolidation_polls
            .saturating_add(other.accelerated_consolidation_polls);
        self.garbage.shards_scanned = self
            .garbage
            .shards_scanned
            .saturating_add(other.garbage.shards_scanned);
        self.garbage.shards_deferred = self
            .garbage
            .shards_deferred
            .saturating_add(other.garbage.shards_deferred);
        self.garbage.deferred_native_lock_protocol |=
            other.garbage.deferred_native_lock_protocol;
        self.garbage.objects_scanned = self
            .garbage
            .objects_scanned
            .saturating_add(other.garbage.objects_scanned);
        self.garbage.commits_deleted = self
            .garbage
            .commits_deleted
            .saturating_add(other.garbage.commits_deleted);
        self.automatic_gc.add(&other.automatic_gc);
        self.garbage.objects_deleted = self
            .garbage
            .objects_deleted
            .saturating_add(other.garbage.objects_deleted);
        self.garbage.bytes_deleted = self
            .garbage
            .bytes_deleted
            .saturating_add(other.garbage.bytes_deleted);
    }
}

async fn reconcile_tables(
    client: &MetaDataClientRef,
    table_id: Option<&str>,
    microbatch: bool,
) -> crate::Result<usize> {
    let pool = client.pooled_client().lock().await.clone();
    let table_rows = pool
        .query(
            "select table_id, properties from table_info \
             where ($1::text is null or table_id = $1) order by table_id",
            QueryType::RW,
            &[&table_id],
        )
        .await?;
    let mut enqueued = 0usize;
    let sources = lakesoul_metadata::index_source::IndexSourceStore::new(pool.clone());

    for table_row in table_rows {
        let table_id: String = table_row.get(0);
        let properties: Value = table_row.get(1);
        let properties_json = properties.to_string();
        if !balanced_policy_enabled(&properties_json) {
            continue;
        }

        // Invalid vector configuration still gets a queue row so execution
        // records a fenced failure and backoff instead of silently ignoring it.
        let epoch = parse_index_epoch(&properties);
        let desired_epoch = epoch.as_ref().copied().unwrap_or(0);
        let parsed_configs = parse_vector_index_from_table_properties(&properties_json);
        if parsed_configs
            .as_ref()
            .is_ok_and(|configs| configs.is_empty())
        {
            continue;
        }
        let config_invalid = epoch.is_err() || parsed_configs.is_err();
        // Unsupported visibility stays on the original reader path. Avoid
        // repeatedly enqueueing work this vector executor must cancel.
        if !config_invalid
            && !crate::vector_maintenance::balanced_visibility_supported(&properties_json)
        {
            continue;
        }
        let partition_rows = pool
            .query(
                "select distinct on (partition_desc) partition_desc, version \
                 from partition_info where table_id = $1 \
                 order by partition_desc, version desc",
                QueryType::RW,
                &[&table_id],
            )
            .await?;

        for partition_row in partition_rows {
            let partition_desc: String = partition_row.get(0);
            let source_version: i32 = partition_row.get(1);
            let status = client
                .maintenance_status(&table_id, &partition_desc)
                .await?;
            let needs_request = match status {
                None => true,
                Some(status) => {
                    let target_behind = status.desired_source_version < source_version
                        || status.desired_index_epoch < desired_epoch;
                    let completed_behind = status.completed_source_version
                        < source_version
                        || status.completed_index_epoch < desired_epoch;
                    let vector_actions_pending =
                        status.requested_actions.bits() & VECTOR_ACTION_BITS != 0;

                    target_behind
                        || (completed_behind
                            && status.state
                                == lakesoul_metadata::maintenance::MaintenanceState::Idle)
                        || (completed_behind && !vector_actions_pending)
                        || (config_invalid && !vector_actions_pending)
                        || (!vector_actions_pending
                            && !config_invalid
                            && crate::vector_maintenance::balanced_visibility_supported(
                                &properties_json,
                            )
                            && sources
                                .has_stale_partition_head(
                                    &table_id,
                                    &partition_desc,
                                    source_version,
                                    desired_epoch,
                                )
                                .await?)
                }
            };
            if !needs_request {
                continue;
            }

            let request = MaintenanceRequest::new(
                &table_id,
                &partition_desc,
                source_version,
                desired_epoch,
                vector_actions(),
                0,
            )?;
            if microbatch {
                client.enqueue_vector_microbatch(&request).await?;
            } else {
                client.enqueue_maintenance(&request).await?;
            }
            enqueued = enqueued.saturating_add(1);
        }
    }

    Ok(enqueued)
}

/// Reconcile current metadata and process at most the configured number of due
/// vector claims. A batch's leases are heartbeated concurrently, but native work
/// runs sequentially to bound builder memory and CPU use.
pub async fn run_vector_maintenance_once(
    client: MetaDataClientRef,
    owner: &str,
    options: HashMap<String, String>,
    config: &VectorWorkerConfig,
) -> crate::Result<VectorWorkerReport> {
    config.validate()?;
    if owner.trim().is_empty() {
        bail!("vector worker owner must not be empty")
    }

    let reconciled = reconcile_tables(
        &client,
        config.table_id.as_deref(),
        config.microbatch.is_some(),
    )
    .await?;
    let (
        claims,
        microbatch_estimated,
        microbatch_estimate_elapsed,
        microbatch_waiting,
        next_wake,
    ) = if let Some(policy) = &config.microbatch {
        let candidates = client
            .vector_microbatch_candidates(
                config.table_id.as_deref(),
                MAX_MICROBATCH_CANDIDATES,
            )
            .await?;
        let estimate_start = (!candidates.is_empty()
            && (policy.min_rows.is_some() || policy.min_bytes.is_some()))
        .then(Instant::now);
        let estimates = if config.microbatch_bounded_suffix {
            crate::vector_microbatch::estimate_candidates_with_bounded_suffix(
                &client,
                &options,
                &candidates,
                policy,
            )
            .await
        } else {
            crate::vector_microbatch::estimate_candidates(
                &client,
                &options,
                &candidates,
                policy,
            )
            .await
        };
        let estimate_elapsed =
            estimate_start.map_or(Duration::ZERO, |start| start.elapsed());
        let estimated = estimates
            .iter()
            .filter(|estimate| estimate.pending_bytes.is_some())
            .count();
        let batch = client
            .claim_vector_microbatch(
                owner,
                config.table_id.as_deref(),
                config.claim_limit,
                config.lease_ttl,
                policy,
                &estimates,
            )
            .await?;
        (
            batch.claims,
            estimated,
            estimate_elapsed,
            batch.waiting_count,
            batch.next_wake,
        )
    } else {
        let claims = if let Some(table_id) = config.table_id.as_deref() {
            client
                .claim_maintenance_actions_for_table(
                    owner,
                    table_id,
                    config.claim_limit,
                    config.lease_ttl,
                    vector_actions(),
                )
                .await?
        } else {
            client
                .claim_maintenance_actions(
                    owner,
                    config.claim_limit,
                    config.lease_ttl,
                    vector_actions(),
                )
                .await?
        };
        (claims, 0, Duration::ZERO, 0, None)
    };
    // Executing other eligible claims may consume the waiting interval. Return
    // only the remaining delay, without introducing clock reads when disabled.
    let wake_at = next_wake.and_then(|wait| Instant::now().checked_add(wait));
    let mut report = VectorWorkerReport {
        reconciled,
        claimed: claims.len(),
        microbatch_estimated,
        microbatch_estimate_elapsed,
        microbatch_waiting,
        ..Default::default()
    };
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let jobs = claims
        .into_iter()
        .map(|claim| {
            let table_id = claim.table_id.clone();
            let partition_desc = claim.partition_desc.clone();
            let task_client = Arc::clone(&client);
            let task_options = options.clone();
            let task_config = config.clone();
            let task_semaphore = Arc::clone(&semaphore);
            let job = tokio::spawn(async move {
                process_claim(
                    task_client,
                    claim,
                    task_options,
                    task_config,
                    task_semaphore,
                )
                .await
            });
            (table_id, partition_desc, job)
        })
        .collect::<Vec<_>>();

    for (table_id, partition_desc, job) in jobs {
        match job.await {
            Ok(Ok(stages)) => report.add(&stages),
            Ok(Err(error)) => {
                report.failed = report.failed.saturating_add(1);
                warn!(
                    table_id,
                    partition_desc, "vector maintenance claim failed: {error}"
                );
                // The daemon installs no tracing subscriber, so a dropped
                // warning leaves a retrying claim undiagnosable in production
                // logs. Mirror it to stderr on the trace switch.
                if std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_some() {
                    eprintln!(
                        "VECTOR_CLAIM_ERROR table_id={table_id} partition={partition_desc} error={error:#} debug={error:?}"
                    );
                }
            }
            Err(error) => {
                report.failed = report.failed.saturating_add(1);
                warn!(
                    table_id,
                    partition_desc, "vector maintenance coordinator failed: {error}"
                );
                if std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_some() {
                    eprintln!(
                        "VECTOR_CLAIM_COORDINATOR_ERROR table_id={table_id} partition={partition_desc} error={error:#} debug={error:?}"
                    );
                }
            }
        }
    }

    report.microbatch_next_wake =
        wake_at.map(|wake| wake.saturating_duration_since(Instant::now()));
    Ok(report)
}

/// Run reconciliation and bounded queue passes until the optional shutdown
/// watch is set to `true`. No service or background task is started implicitly.
pub async fn run_vector_maintenance_worker(
    client: MetaDataClientRef,
    owner: &str,
    options: HashMap<String, String>,
    config: VectorWorkerConfig,
    shutdown: Option<watch::Receiver<bool>>,
) -> crate::Result<VectorWorkerReport> {
    config.validate()?;
    if owner.trim().is_empty() {
        bail!("vector worker owner must not be empty")
    }
    let mut shutdown = shutdown;
    let mut total = VectorWorkerReport::default();
    let mut gc_cursor = crate::vector_gc::VectorGcCursor {
        table_id: config.table_id.clone(),
        ..Default::default()
    };
    // Automatic expired-object reclamation state. It is deliberately separate
    // from the maintenance queue: the pass runs at its own cadence and never
    // records queue progress, so it cannot influence the last-ACK drain.
    let mut automatic_gc_cursor = crate::vector_gc::VectorGcCursor {
        table_id: config.table_id.clone(),
        ..Default::default()
    };
    let automatic_gc_policy =
        crate::vector_gc::automatic::AutomaticVectorGcConfig::default();
    let mut last_automatic_gc: Option<Instant> = None;
    let mut consecutive_ready_polls = 0;
    loop {
        if shutdown.as_ref().is_some_and(|receiver| *receiver.borrow()) {
            return Ok(total);
        }

        let mut wake_at = None;
        let mut consolidation_ready = false;
        match run_vector_maintenance_once(
            Arc::clone(&client),
            owner,
            options.clone(),
            &config,
        )
        .await
        {
            Ok(pass) => {
                wake_at = pass
                    .microbatch_next_wake
                    .and_then(|wait| Instant::now().checked_add(wait));
                consolidation_ready = pass.ready_consolidation_claims == 1
                    && pass.claimed == 1
                    && pass.failed == 0
                    && pass.microbatch_waiting == 0;
                if std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_some() {
                    println!(
                        "VECTOR_WORKER_PASS claimed={} waiting={} failed={} ready_cons={} next_wake={:?}",
                        pass.claimed,
                        pass.microbatch_waiting,
                        pass.failed,
                        pass.ready_consolidation_claims,
                        pass.microbatch_next_wake,
                    );
                    use std::io::Write as _;
                    let _ = std::io::stdout().flush();
                }
                total.add(&pass);
            }
            Err(error) => warn!(
                "vector maintenance pass failed; retrying after poll interval: {error}"
            ),
        }

        if !shutdown.as_ref().is_some_and(|receiver| *receiver.borrow()) {
            match crate::vector_gc::sweep_vector_maintenance_garbage(
                Arc::clone(&client),
                &options,
                &mut gc_cursor,
                4,
                4096,
            )
            .await
            {
                Ok(garbage) => total.add(&VectorWorkerReport {
                    garbage,
                    ..Default::default()
                }),
                Err(error) => warn!(
                    "vector garbage sweep failed; preserving cursor for retry: {error}"
                ),
            }
        }
        if config.vector_gc_auto
            && !shutdown.as_ref().is_some_and(|receiver| *receiver.borrow())
            && last_automatic_gc
                .map(|last: Instant| last.elapsed() >= automatic_gc_policy.interval)
                .unwrap_or(true)
        {
            last_automatic_gc = Some(Instant::now());
            let table_id = config.table_id.clone().unwrap_or_default();
            match crate::vector_gc::automatic::automatic_vector_gc_once(
                Arc::clone(&client),
                &table_id,
                &options,
                &mut automatic_gc_cursor,
                &automatic_gc_policy,
            )
            .await
            {
                Ok(report) => {
                    if std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_some() {
                        println!(
                            "VECTOR_GC_AUTO passes={} shards={} deferred_shards={} objects_retired={} objects_deleted={} bytes_deleted={} failed={}",
                            report.passes,
                            report.shards_visited,
                            report.shards_deferred,
                            report.objects_retired,
                            report.objects_deleted,
                            report.bytes_deleted,
                            report.objects_failed,
                        );
                    }
                    total.add(&VectorWorkerReport {
                        automatic_gc: report,
                        ..Default::default()
                    });
                }
                Err(error) => warn!("automatic vector-object GC pass failed: {error}"),
            }
        }
        let next_wake =
            wake_at.map(|wake| wake.saturating_duration_since(Instant::now()));
        let regular_poll = config.poll_interval();
        let (delay, accelerated) = ready_consolidation_delay(
            worker_poll_delay(regular_poll, next_wake),
            config.ready_consolidation_poll,
            consolidation_ready,
            consecutive_ready_polls,
        );
        let timer = tokio::time::sleep(delay);
        tokio::pin!(timer);
        if let Some(receiver) = shutdown.as_mut() {
            tokio::select! {
                _ = &mut timer => {},
                changed = receiver.changed() => {
                    if changed.is_err() || *receiver.borrow() {
                        return Ok(total);
                    }
                    continue;
                }
            }
        } else {
            timer.await;
        }
        if accelerated {
            consecutive_ready_polls += 1;
            total.accelerated_consolidation_polls =
                total.accelerated_consolidation_polls.saturating_add(1);
        } else if delay == regular_poll {
            consecutive_ready_polls = 0;
        }
    }
}

fn worker_poll_delay(poll_interval: Duration, next_wake: Option<Duration>) -> Duration {
    next_wake.map_or(poll_interval, |wait| {
        poll_interval.min(wait.max(Duration::from_millis(1)))
    })
}

fn ready_consolidation_delay(
    normal: Duration,
    short: Option<Duration>,
    ready: bool,
    consecutive: usize,
) -> (Duration, bool) {
    match short {
        Some(short)
            if ready && consecutive < MAX_CONSECUTIVE_READY_POLLS && short < normal =>
        {
            (short, true)
        }
        _ => (normal, false),
    }
}

fn has_ready_consolidation(status: &MaintenanceStatus, claim: &MaintenanceClaim) -> bool {
    status.state == MaintenanceState::Pending
        && status.requested_actions == MaintenanceActions::CONSOLIDATE
        && status.lease_token == claim.lease_token
        && status.desired_source_version == claim.source_version
        && status.completed_source_version == claim.source_version
        && status.desired_index_epoch == claim.index_epoch
        && status.completed_index_epoch == claim.index_epoch
}

async fn process_claim(
    client: MetaDataClientRef,
    claim: MaintenanceClaim,
    options: HashMap<String, String>,
    config: VectorWorkerConfig,
    semaphore: Arc<tokio::sync::Semaphore>,
) -> crate::Result<VectorWorkerReport> {
    let mut heartbeat = start_heartbeat(Arc::clone(&client), claim.clone(), &config);
    let permit = match semaphore.acquire_owned().await {
        Ok(permit) => permit,
        Err(error) => {
            let _ = stop_heartbeat(heartbeat).await;
            backoff_claim(&client, &claim, &error.to_string()).await;
            return Err(report!("vector worker execution gate closed: {error}"));
        }
    };
    let health_error = heartbeat.health.borrow().clone();
    if let Some(message) = health_error {
        let _ = stop_heartbeat(heartbeat).await;
        backoff_claim(&client, &claim, &message).await;
        bail!("vector maintenance claim was fenced before execution: {message}")
    }

    let task_client = Arc::clone(&client);
    let task_claim = claim.clone();
    let max_segments = config.max_segments_per_cluster;
    let bounded = config.bounded_consolidation;
    let runs_per_publication = config.consolidation_runs_per_publication;
    let aggregate_run_budget = config.aggregate_run_budget;
    let watermark_consolidation = config.watermark_consolidation;
    let publication_fence = heartbeat.health.clone();
    let mut work = tokio::task::spawn_blocking(move || {
        lakesoul_io::session::GLOBAL_RUNTIME.block_on(async move {
            if publication_fence.borrow().is_some() {
                bail!("vector claim heartbeat failed before native execution")
            }
            // Do not drop a publication future on heartbeat loss: its commit
            // outcome must be observed. The outer monitor drains this task.
            execute_vector_claim(
                task_client,
                &task_claim,
                &options,
                max_segments,
                bounded,
                runs_per_publication,
                aggregate_run_budget,
                watermark_consolidation,
            )
            .await
        })
    });
    let work_result = tokio::select! {
        result = &mut work => match result {
            Ok(result) => result,
            Err(error) => Err(report!("vector worker task failed: {error}")),
        },
        changed = heartbeat.health.changed() => {
            let message = heartbeat.health.borrow().clone()
                .unwrap_or_else(|| format!("heartbeat monitor stopped: {changed:?}"));
            // A blocking builder cannot be cancelled safely; wait for tracked work to stop.
            let _ = work.await;
            Err(report!("vector maintenance claim was fenced: {message}"))
        }
    };
    let heartbeat_result = stop_heartbeat(heartbeat).await;
    drop(permit);

    if let Err(error) = heartbeat_result {
        let message = format!("vector lease heartbeat failed: {error}");
        backoff_claim(&client, &claim, &message).await;
        bail!("{message}")
    }
    let stages = match work_result {
        Ok(stages) => stages,
        Err(error) => {
            backoff_claim(&client, &claim, &error.to_string()).await;
            return Err(error);
        }
    };

    match client.heartbeat_maintenance(&claim, config.lease_ttl).await {
        Ok(true) => {}
        Ok(false) => bail!("vector maintenance claim was fenced before completion"),
        Err(error) => {
            backoff_claim(&client, &claim, &error.to_string()).await;
            return Err(report!("final vector lease heartbeat failed: {error}"));
        }
    }
    // Env-gated claim lifecycle diagnostic: a bounded consolidation pass can
    // publish real merges yet leave the maintenance action pending, which keeps
    // the queue busy during the drain window. Printing the completed set next to
    // the report's remaining flag pins down which side is responsible.
    if std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_some() {
        eprintln!(
            "VECTOR_CONSOLIDATION_CLAIM actions={:?} completed={:?} runs={}",
            claim.actions, stages.completed_actions, stages.report.consolidated_runs,
        );
    }
    let completion = if config.microbatch.is_some() {
        client
            .complete_vector_microbatch_actions(
                &claim,
                stages.completed_actions,
                stages.advance_source,
            )
            .await
    } else if bounded {
        client
            .complete_vector_actions(
                &claim,
                stages.completed_actions,
                stages.advance_source,
            )
            .await
    } else {
        client.complete_maintenance(&claim).await
    };
    match completion {
        Ok(true) => {
            if std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_some() {
                eprintln!(
                    "VECTOR_CONSOLIDATION_COMPLETE ok=true actions={:?} completed={:?}",
                    claim.actions, stages.completed_actions
                );
            }
            let mut report = stages.report;
            report.completed = usize::from(stages.completed_actions == claim.actions);
            if config.ready_consolidation_poll.is_some()
                && claim.actions == MaintenanceActions::CONSOLIDATE
                && !stages
                    .completed_actions
                    .contains(MaintenanceActions::CONSOLIDATE)
                && report.consolidated_runs > 0
            {
                // The next pass still reconciles and claims normally. Bound this
                // advisory status read independently of the publication outcome.
                let status = tokio::time::timeout(
                    Duration::from_millis(100),
                    client.maintenance_status(&claim.table_id, &claim.partition_desc),
                )
                .await
                .ok()
                .and_then(|result| result.ok())
                .flatten();
                report.ready_consolidation_claims = usize::from(
                    status.is_some_and(|status| has_ready_consolidation(&status, &claim)),
                );
            }
            Ok(report)
        }
        Ok(false) => Err(report!(
            "vector maintenance claim was fenced before completion"
        )),
        Err(error) => {
            backoff_claim(&client, &claim, &error.to_string()).await;
            Err(report!(
                "failed to complete vector maintenance claim: {error}"
            ))
        }
    }
}

async fn backoff_claim(
    client: &MetaDataClientRef,
    claim: &MaintenanceClaim,
    message: &str,
) {
    if let Err(error) = client.fail_maintenance(claim, message).await {
        warn!(table_id = %claim.table_id, partition_desc = %claim.partition_desc,
            "could not back off vector claim: {error}");
    }
}

struct ClaimExecution {
    report: VectorWorkerReport,
    completed_actions: MaintenanceActions,
    advance_source: bool,
}

/// Whether the worker must acknowledge `CONSOLIDATE` without merging.
///
/// The online profile exports `LAKESOUL_VECTOR_DEFER_CONSOLIDATION=1` at
/// process start; both the legacy local-fold path and the bounded encoded-run
/// path honour it so write-drain windows never compete with physical merges.
/// Unset/false keeps the historical behaviour of running consolidation.
fn defer_consolidation_enabled() -> bool {
    defer_consolidation_from(
        std::env::var("LAKESOUL_VECTOR_DEFER_CONSOLIDATION")
            .ok()
            .as_deref(),
    )
}

fn defer_consolidation_from(value: Option<&str>) -> bool {
    value.map(|value| value != "0").unwrap_or(false)
}

async fn execute_vector_claim(
    client: MetaDataClientRef,
    claim: &MaintenanceClaim,
    options: &HashMap<String, String>,
    max_segments_per_cluster: usize,
    bounded: bool,
    runs_per_publication: usize,
    aggregate_run_budget: bool,
    watermark_consolidation: bool,
) -> crate::Result<ClaimExecution> {
    if !bounded {
        return Ok(ClaimExecution {
            report: execute_legacy_vector_claim(
                client,
                claim,
                options,
                max_segments_per_cluster,
            )
            .await?,
            completed_actions: claim.actions,
            advance_source: true,
        });
    }
    if claim.actions.bits() == 0 || claim.actions.bits() & !VECTOR_ACTION_BITS != 0 {
        bail!("unsupported bounded vector action mask");
    }
    if !client.prune_vector_maintenance_progress(claim, 32).await? {
        bail!("bounded vector claim lost before progress pruning");
    }
    let info = client
        .get_table_info_by_table_id(&claim.table_id)
        .await?
        .ok_or_else(|| report!("bounded vector table disappeared"))?;
    let mut work = ClaimExecution {
        report: VectorWorkerReport::default(),
        completed_actions: MaintenanceActions::from_bits(0).expect("empty mask"),
        advance_source: false,
    };
    if !balanced_policy_enabled(&info.properties)
        || !crate::vector_maintenance::balanced_visibility_supported(&info.properties)
        || parse_vector_index_from_table_properties(&info.properties)?.is_empty()
    {
        work.completed_actions = claim.actions;
        work.report.catchup.noop = 1;
        return Ok(work);
    }
    let mut receipt = claim
        .target_progress()
        .cloned()
        .unwrap_or_else(|| json!({}));
    if !receipt.is_object() {
        bail!("bounded vector receipt must be an object");
    }
    receipt.as_object_mut().expect("object").remove("staging");
    let mut consolidation_worked = false;
    if claim.actions.contains(MaintenanceActions::CONSOLIDATE) {
        let started = Instant::now();
        // Deferred-consolidation mode: automatic compaction must not share the
        // write-path drain lane. On real debt every merge publication kept the
        // queue busy and pushed the last-ACK drain from ~1.2 s to 55-79 s, so in
        // this mode the CONSOLIDATE bit is completed without running merges and
        // the catch-up stage below still runs; compaction happens in its own
        // maintenance window (a worker started without this switch).
        let deferred_consolidation = defer_consolidation_enabled();
        if deferred_consolidation {
            work.report.consolidation_elapsed = started.elapsed();
            work.report.consolidation_admitted_runs = 0;
            if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                println!(
                    "VECTOR_CONSOLIDATION_DEFERRED claim_actions={:?}",
                    claim.actions
                );
            }
            work.completed_actions =
                work.completed_actions | MaintenanceActions::CONSOLIDATE;
            receipt["vector_consolidation"] = json!({"bounded":true,"deferred":true});
            if !client.record_maintenance_progress(claim, &receipt).await? {
                bail!("bounded claim lost after deferred consolidation");
            }
        } else {
            // Bounded encoded consolidation replaces whole runs under the
            // claim's run/byte budget. The previous page's cursor is durable in
            // the claim receipt, so a deferred page resumes on the next poll.
            let consolidation_budget =
                crate::vector_consolidation::VectorConsolidationBudget {
                    max_runs_per_publication: runs_per_publication.max(1).min(4),
                    aggregate_run_budget,
                    watermark: watermark_consolidation.then(
                        crate::vector_consolidation::ConsolidationWatermark::default,
                    ),
                    start_after: receipt["vector_consolidation"]["resume_after"]
                        .as_str()
                        .map(str::to_owned),
                    prior_page_debt: receipt["vector_consolidation"]["pass_has_debt"]
                        .as_bool()
                        .unwrap_or(false),
                    ..Default::default()
                };
            let result =
                match crate::vector_consolidation::consolidate_claimed_vector_runs(
                    client.as_ref(),
                    claim,
                    options,
                    max_segments_per_cluster,
                    &consolidation_budget,
                )
                .await
                {
                    Ok(result) => result,
                    Err(error) => {
                        if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                            eprintln!("BOUNDED_CONSOLIDATION_ERROR: {error:#?}");
                        }
                        return Err(error);
                    }
                };
            consolidation_worked = result.published_shards > 0;
            work.report.consolidation_elapsed = started.elapsed();
            work.report.consolidated_shards = result.published_shards;
            work.report.consolidated_runs = result.published_runs;
            work.report.consolidation_admitted_runs = result.admitted_runs;
            work.report.consolidation_publication_conflicts =
                result.publication_conflicts;
            work.report.consolidation_deferred_shard_visits = result.deferred_shards;
            work.report.consolidation_published_work = result.published_work;
            if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                println!(
                    "VECTOR_CONSOLIDATION_RESULT runs={} shards={} deferred={} remaining={} elapsed_ms={}",
                    result.published_runs,
                    result.published_shards,
                    result.deferred_shards,
                    result.remaining,
                    work.report.consolidation_elapsed.as_millis(),
                );
            }
            if !result.remaining {
                work.completed_actions =
                    work.completed_actions | MaintenanceActions::CONSOLIDATE;
            }
            receipt["vector_consolidation"] = json!({"bounded":true,"shards_consolidated":result.published_shards,"runs_consolidated":result.published_runs,"deferred_shards":result.deferred_shards,"remaining":result.remaining,"resume_after":result.resume_after,"pass_has_debt":result.pass_has_debt,"cursor_lease_token":claim.lease_token.to_string(),"index_epoch":claim.index_epoch});
            if !client.record_maintenance_progress(claim, &receipt).await? {
                bail!("bounded claim lost after consolidation");
            }
        }
    }
    // Physical progress and data catch-up are separate bounded stages. When
    // this claim actually published consolidation work, complete only the
    // CONSOLIDATE action and let the next reconciliation pass perform catch-up;
    // the claim receipt keeps the page cursor and pending evidence durable.
    if bounded
        && consolidation_worked
        && claim.actions.contains(MaintenanceActions::INDEX_CATCHUP)
    {
        receipt["vector_catchup"] = json!({
            "deferred": true,
            "reason": "consolidation_work"
        });
        if !client.record_maintenance_progress(claim, &receipt).await? {
            bail!("bounded claim lost while deferring catchup after consolidation");
        }
        work.report.deferred_catchup = 1;
        work.report.yielded = 1;
        return Ok(work);
    }
    let mut catchup_consolidation_pending = false;
    if claim.actions.contains(MaintenanceActions::INDEX_CATCHUP) {
        let keys = info
            .partitions
            .split_once(';')
            .ok_or_else(|| report!("unknown bounded vector PK metadata"))?
            .1
            .split(',')
            .filter(|key| !key.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        if keys.is_empty() {
            bail!("bounded vector maintenance requires primary keys");
        }
        let catchup_only = !claim.actions.contains(MaintenanceActions::CONSOLIDATE);
        let catchup = catchup_after_consolidation_intent(
            async {
                if catchup_only {
                    enqueue_consolidation_before_catchup(&client, claim).await?;
                }
                Ok(())
            },
            || maintain_claimed_vector_indexes(client.as_ref(), claim, &keys, options),
        )
        .await?;
        let started = Instant::now();
        let result = catchup.await;
        work.report.catchup_elapsed = started.elapsed();
        match result {
            Ok(result) => {
                receipt["vector_catchup"] = json!({"published":result.published,"rebuilt":result.rebuilt,"delta":result.delta,"noop":result.noop,"published_shards":result.shards});
                // Durable per-claim freshness evidence for offline analysis.
                println!(
                    "VECTOR_PUBLISHED_SHARDS {}",
                    json!({
                        "table_id": claim.table_id,
                        "partition": claim.partition_desc,
                        "shards": result.shards,
                    })
                );
                if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                    println!(
                        "VECTOR_CATCHUP_RESULT elapsed_ms={} published={} rebuilt={} delta={} noop={}",
                        work.report.catchup_elapsed.as_millis(),
                        result.published,
                        result.rebuilt,
                        result.delta,
                        result.noop,
                    );
                }
                {
                    use std::io::Write as _;
                    let _ = std::io::stdout().flush();
                }
                work.completed_actions =
                    work.completed_actions | MaintenanceActions::INDEX_CATCHUP;
                work.advance_source = true;
                let cursor = if claim.actions.contains(MaintenanceActions::CONSOLIDATE) {
                    receipt["vector_consolidation"]["resume_after"]
                        .as_str()
                        .map(str::to_owned)
                } else {
                    latest_consolidation_checkpoint(claim).0
                };
                catchup_consolidation_pending = retain_consolidation_after_catchup(
                    &mut receipt,
                    cursor,
                    claim.index_epoch,
                    claim.lease_token,
                    usize::from(result.published > 0),
                    &mut work.completed_actions,
                );
                work.report.catchup = result;
            }
            Err(error) => {
                // A multi-shard catchup can publish before a later shard
                // fails. Conservatively inspect that physical debt again.
                let cursor = if claim.actions.contains(MaintenanceActions::CONSOLIDATE) {
                    receipt["vector_consolidation"]["resume_after"]
                        .as_str()
                        .map(str::to_owned)
                } else {
                    latest_consolidation_checkpoint(claim).0
                };
                catchup_consolidation_pending = retain_consolidation_after_catchup(
                    &mut receipt,
                    cursor,
                    claim.index_epoch,
                    claim.lease_token,
                    1,
                    &mut work.completed_actions,
                );
                work.report.deferred_catchup = 1;
                if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                    eprintln!(
                        "VECTOR_CATCHUP_DEFERRED rendered=[{}] context=[{}] debug=[{:?}] reports={}",
                        error,
                        error.format_current_context(),
                        error,
                        error.iter_reports().count(),
                    );
                }
                receipt["vector_catchup"] =
                    json!({"deferred":true,"error":error.to_string()});
                if catchup_only {
                    if !client.record_maintenance_progress(claim, &receipt).await? {
                        bail!("bounded claim lost after failed catchup attempt");
                    }
                    return Err(error);
                }
            }
        }
        if !client.record_maintenance_progress(claim, &receipt).await? {
            bail!("bounded claim lost after catchup attempt");
        }
    }
    work.report.yielded = usize::from(
        catchup_consolidation_pending
            || work.completed_actions.bits() != claim.actions.bits(),
    );
    Ok(work)
}

// Do not construct the publication future until the independent queue intent
// commits. Enqueue errors therefore enter normal job backoff without uploads.
async fn catchup_after_consolidation_intent<I, F, P>(
    intent: I,
    publish: F,
) -> crate::Result<P>
where
    I: std::future::Future<Output = crate::Result<()>>,
    F: FnOnce() -> P,
{
    intent.await?;
    Ok(publish())
}

async fn enqueue_consolidation_before_catchup(
    client: &MetaDataClientRef,
    claim: &MaintenanceClaim,
) -> crate::Result<()> {
    // This is deliberately independent of target receipts: a crash after
    // publication cannot lose the consolidation action when receipts coalesce.
    client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &claim.table_id,
            &claim.partition_desc,
            claim.source_version,
            claim.index_epoch,
            MaintenanceActions::CONSOLIDATE,
            claim.priority,
        )?)
        .await?;
    Ok(())
}

// A catchup publication can create debt in a shard already visited by this
// pass. Finish visiting later shards before wrapping back to inspect it.
fn retain_consolidation_after_catchup(
    receipt: &mut Value,
    cursor: Option<String>,
    epoch: i64,
    token: i64,
    published: usize,
    completed_actions: &mut MaintenanceActions,
) -> bool {
    let checkpoint = &receipt["vector_consolidation"];
    let retry_debt = checkpoint["index_epoch"].as_i64() == Some(epoch)
        && checkpoint["catchup_requires_consolidation"].as_bool() == Some(true);
    if published == 0 && !retry_debt {
        return false;
    }
    if !receipt["vector_consolidation"].is_object() {
        receipt["vector_consolidation"] = json!({});
    }
    let checkpoint = &mut receipt["vector_consolidation"];
    checkpoint["bounded"] = json!(true);
    checkpoint["remaining"] = json!(true);
    checkpoint["resume_after"] = json!(cursor);
    checkpoint["pass_has_debt"] = json!(true);
    checkpoint["catchup_requires_consolidation"] = json!(true);
    checkpoint["cursor_lease_token"] = json!(token.to_string());
    checkpoint["index_epoch"] = json!(epoch);
    *completed_actions = MaintenanceActions::from_bits(
        completed_actions.bits() & !MaintenanceActions::CONSOLIDATE.bits(),
    )
    .expect("removing a vector action keeps a valid mask");
    true
}

// Receipts are bounded to32targets. Use the newest fencing token across them
// so a busy DATA source does not reset a table's physical-consolidation cursor.
fn latest_consolidation_checkpoint(claim: &MaintenanceClaim) -> (Option<String>, bool) {
    consolidation_checkpoint(&claim.progress, claim.index_epoch, claim.lease_token)
}

fn consolidation_checkpoint(
    progress: &Value,
    epoch: i64,
    current_token: i64,
) -> (Option<String>, bool) {
    let Some(targets) = progress.get("targets").and_then(Value::as_object) else {
        return (None, false);
    };
    targets
        .values()
        .filter_map(|target| {
            let progress = target.get("vector_consolidation")?;
            if progress.get("index_epoch")?.as_i64()? != epoch {
                return None;
            }
            let token = progress
                .get("cursor_lease_token")?
                .as_str()?
                .parse::<i64>()
                .ok()?;
            if token <= 0 || token > current_token {
                return None;
            }
            let cursor = progress
                .get("resume_after")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let debt = progress
                .get("pass_has_debt")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            Some((token, cursor, debt))
        })
        .max_by_key(|(token, _, _)| *token)
        .map(|(_, cursor, debt)| (cursor, debt))
        .unwrap_or((None, false))
}

async fn execute_legacy_vector_claim(
    client: MetaDataClientRef,
    claim: &MaintenanceClaim,
    options: &HashMap<String, String>,
    max_segments_per_cluster: usize,
) -> crate::Result<VectorWorkerReport> {
    if claim.actions.bits() & !VECTOR_ACTION_BITS != 0 || claim.actions.bits() == 0 {
        bail!("vector worker received an unsupported maintenance action mask")
    }
    if !client.prune_vector_maintenance_progress(claim, 32).await? {
        bail!("vector maintenance claim was lost before pruning diagnostic history");
    }
    let snapshot = client
        .vector_batch_metadata(&claim.table_id)
        .await?
        .ok_or_else(|| report!("maintenance table '{}' disappeared", claim.table_id))?;
    let properties: Value = serde_json::from_str(&snapshot.table_info.properties)?;
    if !balanced_policy_enabled(&snapshot.table_info.properties) {
        // A policy opt-out cancels this executor's queued bits; completion
        // preserves data/retrain work owned by other executors.
        return Ok(VectorWorkerReport {
            catchup: VerifiedMaintenanceReport {
                noop: 1,
                ..Default::default()
            },
            ..Default::default()
        });
    }
    if !crate::vector_maintenance::balanced_visibility_supported(
        &snapshot.table_info.properties,
    ) {
        debug!(table_id = %claim.table_id, "vector optimization unavailable for this visibility mode; preserving the base LakeSoul path");
        return Ok(VectorWorkerReport {
            catchup: VerifiedMaintenanceReport {
                noop: 1,
                ..Default::default()
            },
            ..Default::default()
        });
    }
    parse_index_epoch(&properties)?;
    let configs =
        parse_vector_index_from_table_properties(&snapshot.table_info.properties)?;
    if configs.is_empty() {
        return Ok(VectorWorkerReport {
            catchup: VerifiedMaintenanceReport {
                noop: 1,
                ..Default::default()
            },
            ..Default::default()
        });
    }
    let (_, raw_keys) =
        snapshot
            .table_info
            .partitions
            .split_once(';')
            .ok_or_else(|| {
                report!("unknown table primary-key metadata; refusing vector maintenance")
            })?;
    let primary_keys = raw_keys
        .split(',')
        .filter(|key| !key.is_empty())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if primary_keys.is_empty() {
        bail!("vector maintenance table has no primary keys")
    }
    let partition = snapshot
        .partitions
        .iter()
        .find(|partition| partition.partition_desc == claim.partition_desc)
        .ok_or_else(|| report!("claimed vector partition no longer exists"))?;
    if partition.version < claim.source_version {
        bail!("claimed vector source version is ahead of the current partition")
    }

    // Re-check the source proof before consolidation, even for consolidation-only
    // claims and claims carrying an old diagnostic receipt.
    let catchup =
        maintain_claimed_vector_indexes(client.as_ref(), claim, &primary_keys, options)
            .await?;
    let mut stages = VectorWorkerReport {
        catchup: catchup.clone(),
        ..Default::default()
    };
    let mut receipt = claim
        .target_progress()
        .cloned()
        .unwrap_or_else(|| json!({}));
    if !receipt.is_object() {
        bail!("stored vector maintenance progress is not a JSON object")
    }
    // The authoritative staging array is merged by the server-side helper;
    // do not reintroduce stale descriptors from the original claim receipt.
    receipt.as_object_mut().unwrap().remove("staging");
    receipt["vector_catchup"] = json!({
        "published": catchup.published,
        "rebuilt": catchup.rebuilt,
        "delta": catchup.delta,
        "noop": catchup.noop,
        "published_shards": catchup.shards,
    });
    // Durable one-line freshness evidence: the queue progress row is reused
    // across claims, so also emit the publication observations to the log.
    println!(
        "VECTOR_PUBLISHED_SHARDS {}",
        json!({
            "table_id": claim.table_id,
            "partition": claim.partition_desc,
            "shards": catchup.shards,
        })
    );
    {
        use std::io::Write as _;
        let _ = std::io::stdout().flush();
    }
    if !client.record_maintenance_progress(claim, &receipt).await? {
        bail!("vector maintenance claim was lost after catch-up")
    }

    if claim.actions.bits() & MaintenanceActions::CONSOLIDATE.bits() != 0 {
        // Write-drain windows (the online profile) export
        // `LAKESOUL_VECTOR_DEFER_CONSOLIDATION=1`: automatic compaction must
        // not share the write-path drain lane. The legacy path has no bounded
        // cursor, so the action is acknowledged without merging, exactly like
        // the bounded path. An unset switch (the legacy rollout default) keeps
        // the local fold.
        let deferred_consolidation = defer_consolidation_enabled();
        if deferred_consolidation {
            if std::env::var("LAKESOUL_VECTOR_WORKER_TRACE").is_ok() {
                println!(
                    "VECTOR_CONSOLIDATION_DEFERRED claim_actions={:?}",
                    claim.actions
                );
            }
            receipt["vector_consolidation"] = json!({
                "bounded": false,
                "deferred": true,
                "max_segments_per_cluster": max_segments_per_cluster,
            });
            if !client.record_maintenance_progress(claim, &receipt).await? {
                bail!("vector maintenance claim was lost after deferred consolidation")
            }
        } else {
            stages.consolidated_shards = consolidate_claimed_vector_indexes(
                client.as_ref(),
                claim,
                options,
                max_segments_per_cluster,
            )
            .await?;
            receipt["vector_consolidation"] = json!({
                "shards_consolidated": stages.consolidated_shards,
                "max_segments_per_cluster": max_segments_per_cluster,
            });
            if !client.record_maintenance_progress(claim, &receipt).await? {
                bail!("vector maintenance claim was lost after consolidation")
            }
        }
    }

    Ok(stages)
}

struct Heartbeat {
    stop: watch::Sender<bool>,
    health: watch::Receiver<Option<String>>,
    task: JoinHandle<crate::Result<()>>,
}

fn start_heartbeat(
    client: MetaDataClientRef,
    claim: MaintenanceClaim,
    config: &VectorWorkerConfig,
) -> Heartbeat {
    let (stop, mut stop_rx) = watch::channel(false);
    let (health_tx, health) = watch::channel(None::<String>);
    let heartbeat_period = config.heartbeat_interval();
    let lease_ttl = config.lease_ttl;
    let task = tokio::spawn(async move {
        let mut ticks = interval_at(Instant::now() + heartbeat_period, heartbeat_period);
        loop {
            tokio::select! {
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() {
                        return Ok(());
                    }
                }
                _ = ticks.tick() => {
                    match client.heartbeat_maintenance(&claim, lease_ttl).await {
                        Ok(true) => {}
                        Ok(false) => {
                            let message = "maintenance lease heartbeat was fenced".to_string();
                            let _ = health_tx.send(Some(message.clone()));
                            return Err(report!("{message}"));
                        }
                        Err(error) => {
                            let message = format!("maintenance heartbeat failed: {error}");
                            let _ = health_tx.send(Some(message.clone()));
                            let revoked = client.fail_maintenance(&claim, &message).await;
                            let message = match revoked {
                                Ok(true) => format!("{message}; claim moved to backoff"),
                                Ok(false) => format!("{message}; claim was already fenced"),
                                Err(revoke_error) => format!("{message}; revocation failed: {revoke_error}"),
                            };
                            let _ = health_tx.send(Some(message.clone()));
                            return Err(report!("{message}"));
                        }
                    }
                }
            }
        }
    });
    Heartbeat { stop, health, task }
}

async fn stop_heartbeat(heartbeat: Heartbeat) -> crate::Result<()> {
    let _ = heartbeat.stop.send(true);
    match heartbeat.task.await {
        Ok(result) => result,
        Err(error) => Err(report!("vector heartbeat task failed: {error}")),
    }
}

fn parse_index_epoch(properties: &Value) -> crate::Result<i64> {
    let epoch = match properties.get(VECTOR_INDEX_EPOCH_KEY) {
        None => 0,
        Some(Value::String(value)) => value
            .parse::<i64>()
            .map_err(|_| report!("invalid vector_index_epoch"))?,
        Some(value) => value
            .as_i64()
            .ok_or_else(|| report!("invalid vector_index_epoch"))?,
    };
    if epoch < 0 {
        bail!("negative vector_index_epoch")
    }
    Ok(epoch)
}

#[cfg(test)]
mod bounded_scheduler_tests {
    use super::*;

    #[test]
    fn poll_interval_prefers_the_millisecond_override() {
        let mut config = VectorWorkerConfig::default();
        assert_eq!(config.poll_interval(), Duration::from_secs(5));
        config.poll_interval_seconds = 2;
        assert_eq!(config.poll_interval(), Duration::from_secs(2));
        config.poll_interval_millis = Some(200);
        assert_eq!(config.poll_interval(), Duration::from_millis(200));
        config.poll_interval_millis = None;
        assert_eq!(config.poll_interval(), Duration::from_secs(2));
    }

    #[test]
    fn poll_millis_is_bounded_and_optional() {
        let mut config = VectorWorkerConfig::default();
        assert!(config.validate().is_ok());
        // The documented CLI contract for --poll-millis is 20..=3600000, so 19
        // (not 99) is the out-of-range case; the lower bound keeps sub-100 ms
        // cadence available for write bursts.
        for millis in [19u64, 3_600_001] {
            config.poll_interval_millis = Some(millis);
            assert!(
                config.validate().is_err(),
                "poll_interval_millis={millis} must be rejected"
            );
        }
        for millis in [20u64, 100, 200, 3_600_000] {
            config.poll_interval_millis = Some(millis);
            assert!(config.validate().is_ok());
        }
    }

    #[test]
    /// Automatic expired-object reclamation stays opt-in and needs a single
    /// table scope, so a daemon-wide worker cannot sweep every table.
    #[test]
    fn vector_gc_auto_is_opt_in_and_table_scoped() {
        let mut config = VectorWorkerConfig::default();
        assert!(!config.vector_gc_auto);
        config
            .validate()
            .expect("default configuration stays valid");

        config.vector_gc_auto = true;
        assert!(config.validate().is_err(), "auto gc without a table scope");

        config.table_id = Some("tbl".to_string());
        config.validate().expect("table-scoped auto gc is valid");

        config.claim_limit = 2;
        assert!(config.validate().is_err(), "auto gc needs claim_limit=1");
    }

    fn ready_consolidation_poll_is_opt_in_and_scope_limited() {
        let mut config = VectorWorkerConfig::default();
        assert_eq!(config.ready_consolidation_poll, None);
        config.ready_consolidation_poll = Some(Duration::from_millis(250));
        assert!(config.validate().is_err());
        config.bounded_consolidation = true;
        config.table_id = Some("table_test".into());
        assert!(config.validate().is_ok());
        config.claim_limit = 2;
        assert!(config.validate().is_err());
        config.claim_limit = 1;
        config.poll_interval_seconds = 1;
        config.ready_consolidation_poll = Some(Duration::from_secs(1));
        assert!(config.validate().is_err());
    }

    #[test]
    fn ready_consolidation_poll_caps_bursts_and_preserves_earlier_wakes() {
        let regular = Duration::from_secs(1);
        let short = Duration::from_millis(250);
        for count in 0..MAX_CONSECUTIVE_READY_POLLS {
            assert_eq!(
                ready_consolidation_delay(regular, Some(short), true, count),
                (short, true)
            );
        }
        assert_eq!(
            ready_consolidation_delay(
                regular,
                Some(short),
                true,
                MAX_CONSECUTIVE_READY_POLLS
            ),
            (regular, false)
        );
        assert_eq!(
            ready_consolidation_delay(regular, Some(short), false, 0),
            (regular, false)
        );
        assert_eq!(
            ready_consolidation_delay(regular, None, true, 0),
            (regular, false)
        );
        let earlier = worker_poll_delay(regular, Some(Duration::from_millis(50)));
        assert_eq!(
            ready_consolidation_delay(earlier, Some(short), true, 0),
            (earlier, false)
        );
    }

    #[tokio::test]
    async fn failed_consolidation_intent_never_constructs_catchup_publication() {
        let constructed = std::cell::Cell::new(false);
        let result = catchup_after_consolidation_intent(
            async { Err(report!("injected queue enqueue failure")) },
            || {
                constructed.set(true);
                std::future::ready(())
            },
        )
        .await;
        assert!(result.is_err());
        assert!(!constructed.get());
    }

    #[tokio::test]
    async fn durable_consolidation_intent_precedes_catchup_future() {
        let phase = std::cell::Cell::new(0);
        let publication = catchup_after_consolidation_intent(
            async {
                phase.set(1);
                Ok(())
            },
            || {
                assert_eq!(phase.get(), 1);
                phase.set(2);
                std::future::ready(())
            },
        )
        .await
        .unwrap();
        publication.await;
        assert_eq!(phase.get(), 2);
    }

    #[test]
    fn published_catchup_keeps_only_consolidation_pending_without_resetting_cursor() {
        let mut receipt = json!({"vector_consolidation":{
            "bounded":true,"resume_after":"bucket-1","pass_has_debt":false,
            "remaining":false,"runs_consolidated":1,"index_epoch":2,
            "cursor_lease_token":"8"
        }});
        let mut completed = vector_actions();
        assert!(retain_consolidation_after_catchup(
            &mut receipt,
            Some("bucket-1".into()),
            2,
            9,
            4,
            &mut completed,
        ));
        assert_eq!(completed, MaintenanceActions::INDEX_CATCHUP);
        let checkpoint = &receipt["vector_consolidation"];
        assert_eq!(checkpoint["resume_after"], "bucket-1");
        assert_eq!(checkpoint["runs_consolidated"], 1);
        assert_eq!(checkpoint["pass_has_debt"], true);
        assert_eq!(checkpoint["remaining"], true);
        assert_eq!(checkpoint["cursor_lease_token"], "9");
    }

    #[test]
    fn catchup_debt_marker_preserves_cursor_on_retry_and_clean_pass_converges() {
        let mut receipt = json!({});
        let mut completed = MaintenanceActions::INDEX_CATCHUP;
        assert!(retain_consolidation_after_catchup(
            &mut receipt,
            Some("bucket-2".into()),
            0,
            10,
            1,
            &mut completed,
        ));
        // The queue action is durable independently; the receipt preserves
        // the cursor when a retry sees no new catchup writes.
        assert!(retain_consolidation_after_catchup(
            &mut receipt,
            Some("bucket-2".into()),
            0,
            11,
            0,
            &mut completed,
        ));
        assert_eq!(completed, MaintenanceActions::INDEX_CATCHUP);
        assert_eq!(receipt["vector_consolidation"]["resume_after"], "bucket-2");
        assert_eq!(receipt["vector_consolidation"]["cursor_lease_token"], "11");

        let clean = json!({"vector_consolidation":{
            "resume_after":null,"remaining":false,"pass_has_debt":false,
            "index_epoch":0,"cursor_lease_token":"12"
        }});
        receipt = clean.clone();
        completed = vector_actions();
        assert!(!retain_consolidation_after_catchup(
            &mut receipt,
            None,
            0,
            12,
            0,
            &mut completed,
        ));
        assert_eq!(receipt, clean);
        assert_eq!(completed, vector_actions());
        // Debt from another index configuration cannot revive old work.
        assert!(!retain_consolidation_after_catchup(
            &mut json!({"vector_consolidation":{
                "index_epoch":1,"catchup_requires_consolidation":true
            }}),
            None,
            2,
            13,
            0,
            &mut completed,
        ));
    }

    #[test]
    fn catchup_debt_tracks_small_pages_across_new_source_targets() {
        let mut progress = json!({"targets":{}});
        for (token, cursor) in [(1, "bucket-0"), (2, "bucket-1"), (3, "bucket-2")] {
            let mut receipt = json!({"vector_consolidation":{
                "resume_after":cursor,"pass_has_debt":false,"remaining":true,
                "cursor_lease_token":token.to_string(),"index_epoch":0
            }});
            let mut completed = vector_actions();
            assert!(retain_consolidation_after_catchup(
                &mut receipt,
                Some(cursor.into()),
                0,
                token,
                1,
                &mut completed,
            ));
            progress["targets"][format!("v{token}:e0")] = receipt;
            assert_eq!(
                consolidation_checkpoint(&progress, 0, token),
                (Some(cursor.into()), true)
            );
        }
        // The last bucket finishes this pass; debt wraps once, then a clean
        // pass can finish without resurrecting an older page's cursor.
        let mut receipt = json!({});
        let mut completed = vector_actions();
        retain_consolidation_after_catchup(&mut receipt, None, 0, 4, 1, &mut completed);
        progress["targets"]["v4:e0"] = receipt;
        assert_eq!(consolidation_checkpoint(&progress, 0, 4), (None, true));
        progress["targets"]["v4:e0"] = json!({"vector_consolidation":{
            "resume_after":null,"pass_has_debt":false,"remaining":false,
            "cursor_lease_token":"5","index_epoch":0
        }});
        assert_eq!(consolidation_checkpoint(&progress, 0, 5), (None, false));
    }

    #[test]
    fn cursor_and_debt_follow_latest_fence_across_native_source_targets() {
        let progress = json!({"targets":{
            "old":{"vector_consolidation":{"index_epoch":2,"cursor_lease_token":"8","resume_after":"a","pass_has_debt":false}},
            "new":{"vector_consolidation":{"index_epoch":2,"cursor_lease_token":"9","resume_after":"b","pass_has_debt":true}},
            "future":{"vector_consolidation":{"index_epoch":2,"cursor_lease_token":"12","resume_after":"bad","pass_has_debt":false}},
            "other_epoch":{"vector_consolidation":{"index_epoch":3,"cursor_lease_token":"10","resume_after":"bad","pass_has_debt":false}}
        }});
        assert_eq!(
            consolidation_checkpoint(&progress, 2, 10),
            (Some("b".into()), true)
        );
    }
    #[test]
    fn completed_pass_resets_cursor_instead_of_reviving_an_older_page() {
        let progress = json!({"targets":{
            "old":{"vector_consolidation":{"index_epoch":0,"cursor_lease_token":"8","resume_after":"a","pass_has_debt":false}},
            "end":{"vector_consolidation":{"index_epoch":0,"cursor_lease_token":"9","resume_after":null,"pass_has_debt":true}}
        }});
        assert_eq!(consolidation_checkpoint(&progress, 0, 10), (None, true));
        assert_eq!(consolidation_checkpoint(&Value::Null, 0, 10), (None, false));
    }
    #[test]
    fn microbatch_requires_explicit_bounded_rollout_and_valid_policy() {
        let mut config = VectorWorkerConfig::default();
        assert!(config.microbatch.is_none());
        assert!(config.validate().is_ok());
        config.microbatch = Some(VectorMicrobatchPolicy {
            min_rows: None,
            min_bytes: None,
            max_wait: Duration::from_secs(1),
        });
        assert!(config.validate().is_err());
        config.bounded_consolidation = true;
        assert!(config.validate().is_ok());
        for wait in [Duration::ZERO, Duration::from_millis(60_001)] {
            config.microbatch.as_mut().unwrap().max_wait = wait;
            assert!(config.validate().is_err());
        }
        let policy = config.microbatch.as_mut().unwrap();
        policy.max_wait = Duration::from_millis(1);
        policy.min_rows = Some(0);
        assert!(config.validate().is_err());
        let policy = config.microbatch.as_mut().unwrap();
        policy.min_rows = None;
        policy.min_bytes = Some(0);
        assert!(config.validate().is_err());
    }

    #[test]
    fn microbatch_wait_uses_the_earliest_wakeup_without_zero_delay_spinning() {
        let poll = Duration::from_secs(5);
        assert_eq!(worker_poll_delay(poll, None), poll);
        assert_eq!(worker_poll_delay(poll, Some(Duration::from_secs(6))), poll);
        assert_eq!(
            worker_poll_delay(poll, Some(Duration::from_millis(40))),
            Duration::from_millis(40)
        );
        assert_eq!(
            worker_poll_delay(poll, Some(Duration::ZERO)),
            Duration::from_millis(1)
        );
        let mut report = VectorWorkerReport::default();
        report.add(&VectorWorkerReport {
            microbatch_waiting: 2,
            microbatch_next_wake: Some(Duration::from_millis(40)),
            ..Default::default()
        });
        report.add(&VectorWorkerReport {
            microbatch_waiting: 1,
            microbatch_next_wake: Some(Duration::from_millis(20)),
            ..Default::default()
        });
        assert_eq!(report.microbatch_waiting, 3);
        assert_eq!(report.microbatch_next_wake, Some(Duration::from_millis(20)));
        assert_eq!(report.claimed, 0);
    }

    #[test]
    fn defer_consolidation_switch_parses_profile_values() {
        assert!(!defer_consolidation_from(None));
        assert!(!defer_consolidation_from(Some("0")));
        assert!(defer_consolidation_from(Some("1")));
        assert!(defer_consolidation_from(Some("true")));
    }

    #[test]
    fn bounded_consolidation_is_an_explicit_rollout_and_needs_a_mergeable_threshold() {
        let mut config = VectorWorkerConfig::default();
        assert!(!config.bounded_consolidation);
        assert_eq!(config.consolidation_runs_per_publication, 1);
        for width in [0, 5] {
            config.consolidation_runs_per_publication = width;
            assert!(config.validate().is_err());
        }
        for width in 1..=4 {
            config.consolidation_runs_per_publication = width;
            assert!(config.validate().is_ok());
        }
        config.max_segments_per_cluster = 1;
        assert!(config.validate().is_ok());
        config.bounded_consolidation = true;
        assert!(config.validate().is_err());
        config.max_segments_per_cluster = 2;
        assert!(config.validate().is_ok());
    }
}

#[cfg(test)]
mod auto_compaction_profile_tests {
    use super::*;

    fn resolve(
        profile: Option<AutoCompactionProfile>,
        overrides: AutoCompactionOverrides,
    ) -> crate::Result<VectorWorkerConfig> {
        resolve_auto_compaction_config(profile, overrides, VectorWorkerConfig::default())
    }

    #[test]
    fn online_profile_expands_to_the_measured_online_window() {
        let config = resolve(
            Some(AutoCompactionProfile::Online),
            AutoCompactionOverrides::default(),
        )
        .unwrap();
        assert_eq!(config.poll_interval_millis, Some(50));
        assert_eq!(config.poll_interval(), Duration::from_millis(50));
        assert!(!config.bounded_consolidation);
        assert!(!config.watermark_consolidation);
        assert_eq!(config.max_segments_per_cluster, 8);
        assert!(!config.vector_gc_auto);
    }

    #[test]
    fn maintenance_profile_expands_to_the_measured_maintenance_window() {
        let config = resolve(
            Some(AutoCompactionProfile::Maintenance),
            AutoCompactionOverrides::default(),
        )
        .unwrap();
        assert_eq!(config.poll_interval_millis, Some(20));
        assert_eq!(config.poll_interval(), Duration::from_millis(20));
        assert!(config.bounded_consolidation);
        assert!(config.watermark_consolidation);
        assert_eq!(config.max_segments_per_cluster, 2);
        assert!(!config.vector_gc_auto);
    }

    #[test]
    fn explicit_advanced_flags_override_the_profile_preset() {
        let overrides = AutoCompactionOverrides {
            poll_interval_millis: Some(200),
            bounded_consolidation: Some(true),
            watermark_consolidation: Some(false),
            max_segments_per_cluster: Some(4),
            vector_gc_auto: None,
        };
        let online = resolve(Some(AutoCompactionProfile::Online), overrides).unwrap();
        assert_eq!(online.poll_interval_millis, Some(200));
        assert!(online.bounded_consolidation);
        assert!(!online.watermark_consolidation);
        assert_eq!(online.max_segments_per_cluster, 4);

        // A preset-on switch can be turned off explicitly, as long as the
        // remaining configuration stays valid.
        let maintenance = resolve(
            Some(AutoCompactionProfile::Maintenance),
            AutoCompactionOverrides {
                bounded_consolidation: Some(false),
                watermark_consolidation: Some(false),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(!maintenance.bounded_consolidation);
        assert!(!maintenance.watermark_consolidation);
        // Values the operator did not override keep the profile preset.
        assert_eq!(maintenance.poll_interval_millis, Some(20));
        assert_eq!(maintenance.max_segments_per_cluster, 2);
    }

    #[test]
    fn advanced_overrides_apply_without_a_profile() {
        let config = resolve(
            None,
            AutoCompactionOverrides {
                poll_interval_millis: Some(200),
                bounded_consolidation: Some(true),
                max_segments_per_cluster: Some(3),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(config.poll_interval_millis, Some(200));
        assert!(config.bounded_consolidation);
        assert_eq!(config.max_segments_per_cluster, 3);
        // Settings without a profile and without an override stay untouched.
        assert_eq!(config.poll_interval_seconds, 5);
        assert!(!config.watermark_consolidation);
    }

    #[test]
    fn omitted_profile_keeps_the_current_default_configuration() {
        let config = resolve(None, AutoCompactionOverrides::default()).unwrap();
        assert_eq!(config.table_id, None);
        assert_eq!(config.claim_limit, 1);
        assert_eq!(config.lease_ttl, Duration::from_secs(120));
        assert_eq!(config.poll_interval_seconds, 5);
        assert_eq!(config.poll_interval(), Duration::from_secs(5));
        assert_eq!(config.poll_interval_millis, None);
        assert_eq!(config.max_segments_per_cluster, 8);
        assert!(!config.bounded_consolidation);
        assert_eq!(config.consolidation_runs_per_publication, 1);
        assert!(!config.aggregate_run_budget);
        assert!(config.microbatch.is_none());
        assert!(!config.microbatch_bounded_suffix);
        assert!(!config.watermark_consolidation);
        assert_eq!(config.ready_consolidation_poll, None);
        assert!(!config.vector_gc_auto);
    }

    #[test]
    fn maintenance_profile_satisfies_advanced_switch_prerequisites() {
        let mut base = VectorWorkerConfig::default();
        base.microbatch = Some(VectorMicrobatchPolicy {
            min_rows: Some(256),
            min_bytes: None,
            max_wait: Duration::from_millis(1000),
        });
        assert!(
            resolve_auto_compaction_config(
                Some(AutoCompactionProfile::Online),
                AutoCompactionOverrides::default(),
                base.clone(),
            )
            .is_err(),
            "the online profile does not enable bounded consolidation"
        );
        let maintenance = resolve_auto_compaction_config(
            Some(AutoCompactionProfile::Maintenance),
            AutoCompactionOverrides::default(),
            base,
        )
        .unwrap();
        assert!(maintenance.bounded_consolidation);
        assert!(maintenance.microbatch.is_some());
    }

    #[test]
    fn profiles_export_the_catchup_switches_at_startup() {
        assert_eq!(
            AutoCompactionProfile::Online.catchup_environment(),
            [
                ("LAKESOUL_VECTOR_DEFER_CONSOLIDATION", "1"),
                ("LAKESOUL_VECTOR_LAGGING_PUBLICATION", "1"),
                ("LAKESOUL_VECTOR_CATCHUP_MIN_INTERVAL_MS", "1000"),
                ("LAKESOUL_VECTOR_CONSOLIDATION_SKIP_OVER_BUDGET", "1"),
            ]
        );
        assert_eq!(
            AutoCompactionProfile::Maintenance.catchup_environment(),
            [
                ("LAKESOUL_VECTOR_DEFER_CONSOLIDATION", "0"),
                ("LAKESOUL_VECTOR_LAGGING_PUBLICATION", "0"),
                ("LAKESOUL_VECTOR_CATCHUP_MIN_INTERVAL_MS", "0"),
                ("LAKESOUL_VECTOR_CONSOLIDATION_SKIP_OVER_BUDGET", "1"),
            ]
        );
    }
}
