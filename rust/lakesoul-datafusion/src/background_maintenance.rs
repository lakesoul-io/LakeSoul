// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! One long-running process that compacts and cleans a LakeSoul metadata
//! database.
//!
//! Compaction and cleanup share the metadata client, the object-store session
//! and one signal handler. `--shadow` previews cleanup decisions and skips
//! compaction so a dry run never publishes anything.

use std::{ffi::OsString, net::SocketAddr, num::NonZeroUsize, sync::Arc, time::Duration};

use clap::Parser;
use datafusion::common::{DataFusionError, Result};
use lakesoul_metadata::{
    MetaDataClientRef, QueryType,
    discard::{DiscardCursor, PathDecision},
};
use tokio::{sync::Mutex, time::Instant};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::{
    MetaDataClient,
    cli::{CoreArgs, DistributedArgs},
    create_lakesoul_session_config,
    discard::DiscardCleaner,
    distributed::compaction_coordinator::{
        CompactionCoordinator, ExecutionConfig, PolicyConfig,
    },
    distributed::compaction_discovery::{
        DEFAULT_IVM_VIEW_BUCKETS, DEFAULT_MIRROR_NAMESPACE, DiscoveryConfig,
    },
    partition_cleanup::{
        ApplyResult, CleanupCandidate, CleanupKind, PartitionCleaner, PlanResult,
    },
    session::LakeSoulSessionFactory,
};

const METRICS_SERVICE: &str = "lakesoul-background-maintenance";

#[derive(Parser)]
#[command(
    about = "Run compaction and cleanup together",
    long_about = "Run the compaction coordinator and the cleanup loop in one process."
)]
pub struct BackgroundMaintenanceArgs {
    /// Serve Prometheus metrics for both maintenance loops at this address.
    #[arg(long, env = "LAKESOUL_MAINTENANCE_METRICS_ADDR")]
    metrics_addr: Option<SocketAddr>,
    #[command(flatten)]
    core: CoreArgs,
    #[command(flatten)]
    distributed: DistributedArgs,
    /// Compaction scan and execute period.
    #[arg(
        long,
        env = "LAKESOUL_COMPACTION_PERIOD_SECONDS",
        default_value_t = 60,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    compaction_period_seconds: u64,
    /// Cleanup period.
    #[arg(
        long,
        env = "LAKESOUL_CLEAN_PERIOD_SECONDS",
        default_value_t = 60,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    clean_period_seconds: u64,
    /// Maximum seconds to dispatch and collect one compaction partition.
    #[arg(
        long,
        env = "LAKESOUL_COMPACTION_TIMEOUT_SECONDS",
        default_value_t = 3600,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    execution_timeout_seconds: u64,
    /// Age before historical partition versions may be retired.
    #[arg(
        long,
        env = "LAKESOUL_HISTORY_RETENTION_SECONDS",
        default_value_t = 86_400,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    history_retention_seconds: u64,
    /// Age before abandoned staged `data_commit_info` rows may be reclaimed.
    /// Keep this above the longest possible writer publication pause.
    #[arg(
        long,
        env = "LAKESOUL_STALE_STAGE_RETENTION_SECONDS",
        default_value_t = 86_400,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    stale_stage_retention_seconds: u64,
    /// Grace period for discard entries and retained-snapshot protection.
    #[arg(
        long,
        env = "LAKESOUL_DISCARD_RETENTION_SECONDS",
        default_value_t = 3_600,
        value_parser = clap::value_parser!(u64).range(1..=9_223_372_036_854_775)
    )]
    discard_retention_seconds: u64,
    #[arg(long, default_value = DEFAULT_MIRROR_NAMESPACE)]
    mirror_namespace: String,
    #[arg(long, value_delimiter = ',')]
    exclude_namespace: Vec<String>,
    #[arg(long, value_delimiter = ',', value_parser = qualified_table)]
    exclude_table: Vec<(String, String)>,
    /// Also compact and clean the mirror tables themselves.
    #[arg(
        long,
        default_value_t = true,
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    include_mirror_namespace: bool,
    /// L0 file count that triggers compaction.
    #[arg(
        long,
        default_value_t = 4,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    l0_file_num_limit: u32,
    /// Compaction discovery backend: `ivm` maintains the expanded mirror
    /// views incrementally (falling back to `sql`, then to per-partition
    /// discovery, on any failure); `sql` replays the mirror JSON in one
    /// full scan per tick.
    #[arg(
        long,
        env = "LAKESOUL_COMPACTION_DISCOVERY",
        default_value = "ivm",
        value_parser = ["ivm", "sql"]
    )]
    compaction_discovery: String,
    /// Partition-cleanup candidate discovery backend: `ivm` maintains
    /// per-partition cleanup stats as IVM views over the mirror
    /// (falling back to the mirror SQL scan, then to the legacy
    /// source-PG scan/plan, on any failure); `sql` scans the mirror
    /// in one pass per tick; `legacy` always uses source PG.
    #[arg(
        long,
        env = "LAKESOUL_CLEANUP_DISCOVERY",
        default_value = "ivm",
        value_parser = ["ivm", "sql", "legacy"]
    )]
    cleanup_discovery: String,
    /// Hash bucket count for newly created IVM discovery view tables.
    #[arg(
        long,
        env = "LAKESOUL_DISCOVERY_VIEW_BUCKETS",
        default_value_t = DEFAULT_IVM_VIEW_BUCKETS,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    discovery_view_buckets: u32,
    #[arg(long, default_value = "100")]
    discard_page_size: NonZeroUsize,
    #[arg(long, default_value = "100")]
    partitions_per_tick: NonZeroUsize,
    #[arg(long)]
    partition_ttl: bool,
    /// Preview cleanup decisions and skip compaction; no metadata or objects
    /// are changed.
    #[arg(long)]
    shadow: bool,
}

fn qualified_table(name: &str) -> std::result::Result<(String, String), String> {
    name.split_once('.')
        .filter(|(ns, t)| !ns.is_empty() && !t.is_empty() && !t.contains('.'))
        .map(|(ns, t)| (ns.to_owned(), t.to_owned()))
        .ok_or_else(|| format!("expected namespace.table, got {name}"))
}

/// Parse and run the maintenance role for the unified `lakesoul` binary.
pub fn run_with_args<I, T>(
    bin_name: &str,
    args: I,
) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let args = BackgroundMaintenanceArgs::parse_from(
        std::iter::once(OsString::from(bin_name)).chain(args.into_iter().map(Into::into)),
    );
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.core.worker_threads)
        .enable_all()
        .build()?;
    runtime.block_on(run(args)).map_err(|error| error.into())
}

async fn run(args: BackgroundMaintenanceArgs) -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .try_init();
    if let Some(addr) = args.metrics_addr {
        lakesoul_observability::install_prometheus_metrics(
            lakesoul_observability::PrometheusMetricsConfig::new(METRICS_SERVICE, addr),
        )
        .map_err(|error| DataFusionError::Execution(error.to_string()))?;
    }

    let source = Arc::new(
        MetaDataClient::from_env()
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?,
    );
    let factory = LakeSoulSessionFactory::new(source.clone(), &args.core)
        .map_err(|error| DataFusionError::Execution(error.to_string()))?;
    let clean_session = factory
        .create_local_session()
        .map_err(|error| DataFusionError::Execution(error.to_string()))?;
    let mut partitions = PartitionCleaner::new(
        source.clone(),
        Duration::from_secs(args.history_retention_seconds),
    )?;
    if args.partition_ttl {
        partitions = partitions.with_partition_ttl()?;
    }
    if args.include_mirror_namespace {
        partitions = partitions.with_include_mirror_namespace();
    }
    let mut clean_discovery = if args.cleanup_discovery == "legacy" {
        None
    } else {
        Some(
            crate::distributed::clean_discovery::MirrorCleanDiscovery::new(
                clean_session.clone(),
                source.clone(),
                args.mirror_namespace.clone(),
                args.include_mirror_namespace,
            )
            .with_ivm_view_buckets(args.discovery_view_buckets),
        )
    };
    if let Some(discovery) = clean_discovery.as_mut() {
        if args.cleanup_discovery == "ivm" {
            match discovery.ensure_ivm_views(&source).await {
                Ok(()) => info!("IVM cleanup discovery views are ready"),
                Err(error) => {
                    warn!(%error, "IVM cleanup discovery unavailable; using mirror SQL scan")
                }
            }
        } else {
            info!(
                cleanup_discovery = args.cleanup_discovery.as_str(),
                "mirror cleanup discovery enabled"
            );
        }
    }
    let clean_runner = CleanRunner {
        config: CleanConfig {
            period: Duration::from_secs(args.clean_period_seconds),
            discard_retention: Duration::from_secs(args.discard_retention_seconds),
            discard_page_size: args.discard_page_size,
            partitions_per_tick: args.partitions_per_tick,
            stale_stage_retention: Duration::from_secs(
                args.stale_stage_retention_seconds,
            ),
            shadow: args.shadow,
        },
        source: source.clone(),
        partitions,
        discard: DiscardCleaner::new(source.clone(), clean_session.runtime_env()),
        discovery: clean_discovery,
        cursor: Mutex::default(),
    };
    let shutdown = CancellationToken::new();

    if args.shadow {
        info!("background maintenance is running in shadow mode; compaction is disabled");
        let clean = clean_runner.run(shutdown.clone());
        tokio::pin!(clean);
        tokio::select! {
            _ = shutdown_signal() => { shutdown.cancel(); clean.await?; }
            result = &mut clean => { shutdown.cancel(); result?; }
        }
        return Ok(());
    }

    let distributed = args
        .distributed
        .resolve_distributed_options()
        .await
        .map_err(|error| DataFusionError::Execution(error.to_string()))?
        .ok_or_else(|| {
            DataFusionError::Configuration(
                "compaction requires at least one distributed worker".into(),
            )
        })?;
    let mirror = factory
        .create_local_session()
        .map_err(|error| DataFusionError::Execution(error.to_string()))?;
    let template = create_lakesoul_session_config()
        .map_err(|error| DataFusionError::Execution(error.to_string()))?;
    let execution = factory
        .with_session_template(template)
        .with_distributed(distributed)
        .create_session(&Default::default())
        .map_err(|error| DataFusionError::Execution(error.to_string()))?;
    let mut policy = PolicyConfig::default();
    policy.policy_defaults.level0_file_num_limit = args.l0_file_num_limit;
    let mut coordinator = CompactionCoordinator::new(
        mirror,
        DiscoveryConfig {
            mirror_namespace: args.mirror_namespace,
            excluded_namespaces: args.exclude_namespace.into_iter().collect(),
            excluded_tables: args.exclude_table.into_iter().collect(),
            include_mirror_namespace: args.include_mirror_namespace,
            ivm_enabled: args.compaction_discovery == "ivm",
            ivm_view_buckets: args.discovery_view_buckets,
        },
    )
    .with_execution(
        execution,
        ExecutionConfig {
            policy,
            reader_options: Default::default(),
            writer_options: Default::default(),
            execution_timeout: Duration::from_secs(args.execution_timeout_seconds),
        },
    );

    if args.compaction_discovery == "ivm" {
        match coordinator.ensure_ivm_views(&source).await {
            Ok(()) => info!("IVM compaction discovery views are ready"),
            Err(error) => {
                tracing::warn!(%error, "IVM compaction discovery unavailable; using the plain-SQL scan");
                coordinator.disable_ivm();
            }
        }
    }

    info!(
        compaction_period_seconds = args.compaction_period_seconds,
        clean_period_seconds = args.clean_period_seconds,
        include_mirror_namespace = args.include_mirror_namespace,
        compaction_discovery = args.compaction_discovery.as_str(),
        "background maintenance started"
    );
    let clean = clean_runner.run(shutdown.clone());
    let compaction = coordinator.run(
        &source,
        Duration::from_secs(args.compaction_period_seconds),
        shutdown.cancelled(),
    );
    tokio::pin!(clean, compaction);
    tokio::select! {
        _ = shutdown_signal() => {
            info!("shutdown requested");
            shutdown.cancel();
            clean.await?;
            compaction.await?;
        }
        result = &mut clean => {
            shutdown.cancel();
            result?;
            compaction.await?;
        }
        result = &mut compaction => {
            shutdown.cancel();
            result?;
            clean.await?;
        }
    }
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

struct CleanConfig {
    period: Duration,
    discard_retention: Duration,
    discard_page_size: NonZeroUsize,
    partitions_per_tick: NonZeroUsize,
    stale_stage_retention: Duration,
    shadow: bool,
}

#[derive(Default)]
struct Cursor {
    discard: Option<DiscardCursor>,
    partition: Option<(String, String)>,
    partitions_first: bool,
}

struct CleanRunner {
    config: CleanConfig,
    source: MetaDataClientRef,
    partitions: PartitionCleaner,
    discard: DiscardCleaner,
    /// Mirror-SQL discovery when enabled; every error falls back to
    /// the source-PG scan/plan below for that tick/candidate.
    discovery: Option<crate::distributed::clean_discovery::MirrorCleanDiscovery>,
    cursor: Mutex<Cursor>,
}

impl CleanRunner {
    async fn run(&self, shutdown: CancellationToken) -> Result<()> {
        loop {
            if shutdown.is_cancelled() {
                return Ok(());
            }
            let deadline = Instant::now()
                .checked_add(self.config.period)
                .ok_or_else(|| DataFusionError::Plan("invalid clean period".into()))?;
            let tick = self.tick(deadline, &shutdown);
            tokio::pin!(tick);
            let result = tokio::select! {
                biased;
                _ = shutdown.cancelled() => tick.await,
                result = &mut tick => result,
            };
            match result {
                Ok(()) => info!(shadow = self.config.shadow, "cleanup tick finished"),
                Err(error) => {
                    metrics::counter!("lakesoul_clean_tick_errors_total").increment(1);
                    error!(%error, "cleanup tick failed");
                }
            }
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }
    }

    /// Candidate scan: mirror SQL when discovery is enabled, source PG
    /// otherwise (and on any mirror failure, for the whole tick).
    async fn scan_candidates(&self, now_ms: i64) -> Result<Vec<CleanupCandidate>> {
        if let Some(discovery) = &self.discovery {
            match discovery
                .scan_candidates(
                    now_ms,
                    self.partitions.retention_ms(),
                    self.partitions.ttl_enabled(),
                )
                .await
            {
                Ok(candidates) => return Ok(candidates),
                Err(error) => {
                    warn!(%error, "mirror cleanup scan failed; using source PG");
                }
            }
        }
        self.partitions.scan_cleanup_candidates(now_ms).await
    }

    /// First-attempt plan for a candidate: mirror detail when enabled.
    async fn plan_candidate(
        &self,
        candidate: &CleanupCandidate,
        now_ms: i64,
    ) -> Result<PlanResult> {
        match &self.discovery {
            Some(discovery) => {
                discovery
                    .plan(candidate, now_ms, self.partitions.retention_ms())
                    .await
            }
            None => self.plan_source(candidate, now_ms).await,
        }
    }

    async fn sweep_stale_staged<F: Fn() -> bool>(
        &self,
        now_ms: i64,
        ready: F,
    ) -> Result<()> {
        let cutoff =
            now_ms.saturating_sub(self.config.stale_stage_retention.as_millis() as i64);
        loop {
            if !ready() {
                break;
            }
            let report = self
                .source
                .sweep_stale_staged_commits(
                    cutoff,
                    self.config.discard_page_size.get(),
                    self.config.shadow,
                )
                .await
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            if self.config.shadow {
                for batch in &report.batches {
                    info!(
                        table_id = %batch.table_id,
                        partition = %batch.partition_desc,
                        commit_id = %batch.commit_id,
                        paths = ?batch.paths,
                        "stale staged commit preview"
                    );
                }
                break;
            }
            if report.batches.is_empty() || report.deleted_commits == 0 {
                break;
            }
            info!(
                deleted = report.deleted_commits,
                queued_paths = report.queued_paths,
                "removed stale staged commits"
            );
        }
        Ok(())
    }

    async fn plan_source(
        &self,
        candidate: &CleanupCandidate,
        now_ms: i64,
    ) -> Result<PlanResult> {
        match candidate.kind {
            CleanupKind::History => self.partitions.plan_history(candidate, now_ms).await,
            CleanupKind::PartitionTtl => {
                self.partitions.plan_partition_ttl(candidate, now_ms).await
            }
        }
    }

    async fn tick(&self, deadline: Instant, shutdown: &CancellationToken) -> Result<()> {
        let mut cursor = self.cursor.lock().await;
        let ready = || !shutdown.is_cancelled() && Instant::now() < deadline;
        if !ready() {
            return Ok(());
        }
        let pool = self.source.pooled_client().lock().await.clone();
        let now_ms: i64 = {
            let db = pool
                .get(QueryType::RW)
                .await
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            db.query_one(
                "select floor(extract(epoch from clock_timestamp())*1000)::bigint",
                &[],
            )
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?
            .get(0)
        };
        let cutoff =
            now_ms.saturating_sub(self.config.discard_retention.as_millis() as i64);
        if let Err(error) = self.sweep_stale_staged(now_ms, &ready).await {
            error!(%error, "stale staged sweep failed");
        }
        // If one phase consumes the whole tick, give the other phase first
        // turn next time.
        let first = cursor.partitions_first;
        cursor.partitions_first = !first;
        for partition_phase in [first, !first] {
            if !ready() {
                break;
            }
            if !partition_phase {
                loop {
                    if !ready() {
                        break;
                    }
                    let page = if self.config.shadow {
                        self.discard
                            .preview_discard_batch(
                                cutoff,
                                cursor.discard.as_ref(),
                                self.config.discard_page_size.get(),
                            )
                            .await
                    } else {
                        self.discard
                            .clean_discard_batch(
                                cutoff,
                                cursor.discard.as_ref(),
                                self.config.discard_page_size.get(),
                            )
                            .await
                    };
                    let page = match page {
                        Ok(page) => page,
                        Err(error) => {
                            error!(%error, "discard page failed");
                            break;
                        }
                    };
                    for (path, decision) in page.results {
                        if self.config.shadow {
                            info!(%path, ?decision, "discard preview");
                        } else if let PathDecision::Failed(reason) = decision {
                            error!(%path, %reason, "discard delete failed");
                        }
                    }
                    cursor.discard = page.next;
                    if cursor.discard.is_none() {
                        break;
                    }
                }
                continue;
            }
            let candidates = match self.scan_candidates(now_ms).await {
                Ok(candidates) => candidates,
                Err(error) => {
                    error!(%error, "partition scan failed");
                    continue;
                }
            };
            let groups = ordered_partitions(candidates, cursor.partition.as_ref());
            for (key, candidates) in groups
                .into_iter()
                .take(self.config.partitions_per_tick.get())
            {
                if !ready() {
                    break;
                }
                // The entire partition is one batch. Finish its TTL/history
                // decision before advancing.
                'partition_kinds: for candidate in candidates {
                    let mut replans = 0;
                    loop {
                        let plan = if replans == 0 {
                            match self.plan_candidate(&candidate, now_ms).await {
                                Ok(plan) => Ok(plan),
                                Err(error) => {
                                    warn!(%error, ?candidate, "mirror cleanup plan failed; using source PG");
                                    self.plan_source(&candidate, now_ms).await
                                }
                            }
                        } else {
                            self.plan_source(&candidate, now_ms).await
                        };
                        let plan = match plan {
                            Ok(PlanResult::Ready(plan)) => plan,
                            Ok(PlanResult::Skip) => {
                                if self.config.shadow {
                                    info!(?candidate, "skip");
                                }
                                break;
                            }
                            Ok(PlanResult::Deferred(reason)) => {
                                info!(?candidate, reason, "partition deferred");
                                break;
                            }
                            Err(error) => {
                                error!(?candidate, %error, "partition plan failed");
                                break;
                            }
                        };
                        if self.config.shadow {
                            info!(
                                ?candidate,
                                versions = ?plan.versions(),
                                commits = ?plan.commits(),
                                paths = ?plan.paths(),
                                "partition cleanup preview"
                            );
                            if candidate.kind == CleanupKind::PartitionTtl {
                                break 'partition_kinds;
                            }
                            break;
                        }
                        match self.partitions.apply_partition_plan(&plan).await {
                            Ok(ApplyResult::Applied) => {
                                if candidate.kind == CleanupKind::PartitionTtl {
                                    break 'partition_kinds;
                                }
                                break;
                            }
                            Ok(ApplyResult::Replan) if replans == 0 && ready() => {
                                replans += 1;
                                continue;
                            }
                            Ok(ApplyResult::Replan) => break,
                            Ok(ApplyResult::Deferred(reason)) => {
                                info!(?candidate, reason, "apply deferred");
                                break;
                            }
                            Err(error) => {
                                error!(?candidate, %error, "partition cleanup failed");
                                break;
                            }
                        }
                    }
                }
                cursor.partition = Some(key);
            }
        }
        Ok(())
    }
}

type PartitionKey = (String, String);

fn ordered_partitions(
    candidates: Vec<CleanupCandidate>,
    after: Option<&PartitionKey>,
) -> Vec<(PartitionKey, Vec<CleanupCandidate>)> {
    let mut groups = std::collections::BTreeMap::<_, Vec<_>>::new();
    for candidate in candidates {
        groups
            .entry((candidate.table_id.clone(), candidate.partition_desc.clone()))
            .or_default()
            .push(candidate);
    }
    let mut groups: Vec<_> = groups.into_iter().collect();
    for (_, kinds) in &mut groups {
        kinds.sort_by_key(|candidate| candidate.kind == CleanupKind::History);
    }
    if let Some(after) = after {
        let start = groups.partition_point(|(key, _)| key <= after);
        groups.rotate_left(start);
    }
    groups
}

#[cfg(test)]
#[path = "background_maintenance_tests.rs"]
mod tests;
