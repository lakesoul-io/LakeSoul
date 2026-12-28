// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Background index maintenance: the unified maintenance command and the
//! deferred text-index catch-up loop it runs.
//!
//! The unified command owns the durable vector maintenance queue (catch-up,
//! bounded consolidation, retraining) and the deferred text-index runner in one
//! process.  Vector rows stay in the legacy `maintenance_queue`; each text
//! column is claimed independently from `text_maintenance_queue` (one row per
//! table partition and column).  Both old and new text runners coordinate
//! through the existing `maintenance.lease` while a rolling upgrade may still
//! have an older table-scan runner active.  On a database that predates the
//! text queue relation, this binary falls back to the original table scan and
//! lease so deployment order does not strand deferred text maintenance.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};
use futures::FutureExt;
use futures::future::BoxFuture;
use lakesoul_common::misc::SecretMap;
use lakesoul_datafusion::vector_maintenance::vector_maintenance_stats;
use lakesoul_datafusion::vector_worker::{
    AutoCompactionProfile, CONSOLIDATION_RUNS_PER_PUBLICATION, VectorWorkerConfig,
    run_vector_maintenance_once, run_vector_maintenance_worker,
};
use lakesoul_metadata::text_maintenance::{
    TEXT_CATCHUP, TEXT_INDEX_EPOCH, TextMaintenanceClaim, TextMaintenanceRequest,
    TextMaintenanceState, text_columns_from_properties, text_target, text_target_config,
};
use lakesoul_metadata::{MetaDataClient, MetaDataClientRef, QueryType};
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::process::{Child, Command};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::Result;

/// How the PG wire server obtains the deferred-index builder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum IndexMaintenanceExecutor {
    /// Start and supervise one child process (all-in-one and local runs).
    Local,
    /// Leave the process to an external Deployment (Helm).
    External,
    /// Do not build deferred indexes.
    Off,
}

/// The lease row name.  One row is enough: every namespace in one metadata
/// database is served by the same runner.  The text queue keeps this lease as
/// a rolling-upgrade gate so an older table-scan runner and a newer queue
/// runner never build the same shards concurrently.
const LEASE_NAME: &str = "index-maintenance";

/// Claims taken from `text_maintenance_queue` in one batch.
const TEXT_CLAIM_BATCH: usize = 16;
/// Upper bound on text claims executed in one bounded maintenance pass.
const TEXT_ONCE_MAX_CLAIMS: usize = 256;
/// Lease TTL for one claimed text target.  The claim heartbeat renews it while
/// the builder runs; an expired claim may be reclaimed and fenced out.
const TEXT_CLAIM_LEASE_TTL: Duration = Duration::from_secs(60);
/// How often the long-running runner sweeps stale text-index generations.
///
/// Write-triggered GC is amortized over shard builds and only cleans the shard
/// that triggered it; an idle or unevenly written table needs a periodic
/// table-wide sweep so superseded generations do not accumulate forever.
/// `--once` always performs one sweep regardless of this interval.
const TEXT_GC_SWEEP_INTERVAL: Duration = Duration::from_secs(300);

/// Run the standalone worker.  No PG wire server is started.
pub fn run(
    meta: MetaDataClientRef,
    object_store_options: SecretMap,
    owner: String,
    poll_interval: Duration,
    lease_ttl: Duration,
) -> BoxFuture<'static, Result<()>> {
    run_with_table_id(
        meta,
        object_store_options,
        owner,
        poll_interval,
        lease_ttl,
        None,
    )
}

/// Run the standalone worker restricted to one metadata table when requested.
///
/// The long-running unified command exposes `--table-id` for every index kind,
/// so text catch-up must honour the same scope as vector maintenance instead
/// of silently continuing to scan unrelated tables.
pub fn run_with_table_id(
    meta: MetaDataClientRef,
    object_store_options: SecretMap,
    owner: String,
    poll_interval: Duration,
    lease_ttl: Duration,
    table_id: Option<String>,
) -> BoxFuture<'static, Result<()>> {
    let future: BoxFuture<'static, Result<()>> = Box::pin(run_impl(
        meta,
        object_store_options,
        owner,
        poll_interval,
        lease_ttl,
        table_id,
    ));
    future
}

/// Unified background maintenance command arguments.
///
/// One command owns both automatic vector maintenance (catch-up, bounded
/// consolidation, retraining and the maintenance queue) and deferred text
/// catch-up. It takes no tuning flags: the maintenance profile is compiled in,
/// and table scope is the only operator knob.
#[derive(Debug, Parser)]
#[command(
    about = "Run automatic background maintenance for text, vector and CDC indexes"
)]
struct MaintenanceArgs {
    /// Run one bounded reconciliation/claim pass and exit.
    #[arg(long)]
    once: bool,
    /// Restrict work to one metadata table ID.
    #[arg(long)]
    table_id: Option<String>,
    /// Print read-only vector maintenance status and exit.
    #[arg(long)]
    stats: bool,
    /// JSON object of native object-store options (optional; secrets are never logged).
    #[arg(long, value_name = "FILE")]
    object_store_options: Option<PathBuf>,
}

fn install_maintenance_environment() {
    // The process is still single-threaded here; downstream vector readers
    // consult these switches when a catch-up/consolidation pass starts.
    let profile = AutoCompactionProfile::Maintenance;
    // SAFETY: no Tokio runtime or worker thread exists yet.
    unsafe {
        for (name, value) in profile.catchup_environment() {
            std::env::set_var(name, value);
        }
    }
}

/// Parse and run the unified maintenance command.
pub fn run_index_maintenance_with_args<I, T>(bin_name: &str, args: I) -> Result<()>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let args = MaintenanceArgs::parse_from(
        std::iter::once(std::ffi::OsString::from(bin_name))
            .chain(args.into_iter().map(Into::into)),
    );
    install_maintenance_environment();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|error| {
            rootcause::report!("failed to start the tokio runtime: {error}")
        })?;
    runtime.block_on(run_maintenance_async(args))
}

async fn run_maintenance_async(args: MaintenanceArgs) -> Result<()> {
    // The long-running unified maintenance role must emit its startup/tick/
    // warning logs so operators and e2e can observe it.  Keep those logs on
    // stderr so `--once`'s stdout JSON report remains machine-readable.
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .try_init();
    let owner = format!(
        "index-maintenance-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    );
    let options: std::collections::HashMap<String, String> =
        if let Some(path) = args.object_store_options {
            serde_json::from_slice(&tokio::fs::read(path).await?)?
        } else {
            // Match the endpoint/child environment (AWS_*, LAKESOUL_WAREHOUSE):
            // the pg endpoint's supervised child and Helm deployments carry
            // object-store credentials as environment variables.
            lakesoul_datafusion::cli::CoreArgs::from_env().s3_options()
        };
    let client = Arc::new(MetaDataClient::from_env().await?);
    if args.stats {
        let stats =
            vector_maintenance_stats(&client, args.table_id.as_deref(), 0).await?;
        println!("{}", serde_json::to_string_pretty(&stats)?);
        return Ok(());
    }
    let preset = AutoCompactionProfile::Maintenance.preset();
    let config = VectorWorkerConfig {
        table_id: args.table_id.clone(),
        poll_interval_millis: Some(preset.poll_interval_millis),
        max_segments_per_cluster: preset.max_segments_per_cluster,
        bounded_consolidation: preset.bounded_consolidation,
        watermark_consolidation: preset.watermark_consolidation,
        consolidation_runs_per_publication: CONSOLIDATION_RUNS_PER_PUBLICATION,
        // The unified command is the only long-running maintenance owner; it
        // reclaims retired vector objects automatically so removing the old
        // manual GC flags does not leak old generations.
        vector_gc_auto: true,
        ..VectorWorkerConfig::default()
    };
    if args.once {
        let vector = run_vector_maintenance_once(
            Arc::clone(&client),
            &owner,
            options.clone(),
            &config,
        )
        .await?;
        let text = run_once(
            Arc::clone(&client),
            SecretMap::from_map(options),
            owner,
            args.table_id,
        )
        .await?;
        println!("vector={vector:?} text_built={text}");
        return Ok(());
    }
    // Vector maintenance owns the durable maintenance queue. Deferred text
    // catch-up runs in the same process with its own table scan and lease;
    // failures are isolated so one index kind never stops the other.
    let vector_client = Arc::clone(&client);
    let vector_owner = owner.clone();
    let vector_options = options.clone();
    let vector_task = tokio::spawn(async move {
        if let Err(error) = run_vector_maintenance_worker(
            vector_client,
            &vector_owner,
            vector_options,
            config,
            None,
        )
        .await
        {
            warn!(%error, "vector maintenance loop stopped");
        }
    });
    let text = run_with_table_id(
        client,
        SecretMap::from_map(options),
        owner,
        Duration::from_secs(5),
        Duration::from_secs(60),
        args.table_id,
    )
    .await;
    vector_task.abort();
    text?;
    Ok(())
}

/// One bounded text-index catch-up sweep. Used by the unified maintenance
/// command's --once mode and tests; no long-lived process is started.
///
/// Databases with `text_maintenance_queue` claim per-column targets; older
/// databases without it use the original table scan and lease.
pub async fn run_once(
    meta: MetaDataClientRef,
    object_store_options: SecretMap,
    owner: String,
    table_id: Option<String>,
) -> Result<usize> {
    let filter = table_id.clone();
    let built = if text_queue_installed(&meta).await? {
        run_text_queue_pass(
            Arc::clone(&meta),
            object_store_options.clone(),
            owner,
            table_id,
            TEXT_ONCE_MAX_CLAIMS,
        )
        .await?
    } else {
        run_legacy_once(
            Arc::clone(&meta),
            object_store_options.clone(),
            owner,
            table_id,
        )
        .await?
    };
    // Always sweep once in `--once` mode so an idle table converges after
    // its write-amortized GC has fallen behind or stopped.
    if let Err(error) =
        sweep_text_gc(&meta, &object_store_options, filter.as_deref()).await
    {
        warn!(%error, "text index GC sweep failed");
    }
    Ok(built)
}

/// Automatic text-index sweep used on databases that do not yet have the
/// per-column text queue relation.  Text maintenance is deferred-only:
/// tables with no mode (the default) or `deferred` appear here; `off` is the
/// only opt-out.
async fn run_legacy_once(
    meta: MetaDataClientRef,
    object_store_options: SecretMap,
    owner: String,
    table_id: Option<String>,
) -> Result<usize> {
    ensure_lease_table(&meta).await?;
    if !acquire_lease(&meta, &owner, Duration::from_secs(60)).await? {
        return Ok(0);
    }
    let candidates = text_maintenance_tables(&meta).await?;
    let mut built = 0usize;
    for (candidate_id, namespace, table) in candidates {
        if table_id
            .as_deref()
            .is_some_and(|wanted| wanted != candidate_id)
        {
            continue;
        }
        match build_table(
            Arc::clone(&meta),
            candidate_id,
            table,
            namespace,
            object_store_options.clone(),
        )
        .await
        {
            Ok(count) => built += count,
            Err(error) => warn!(%error, "deferred text index build failed"),
        }
    }
    let _ = release_lease(&meta, &owner).await;
    Ok(built)
}

async fn run_impl(
    meta: MetaDataClientRef,
    object_store_options: SecretMap,
    owner: String,
    poll_interval: Duration,
    lease_ttl: Duration,
    table_id: Option<String>,
) -> Result<()> {
    // Preserve the original runner bootstrap: old databases and the legacy
    // fallback path need `maintenance.lease` to exist before the first tick.
    ensure_lease_table(&meta).await?;
    info!(
        runner = %owner,
        poll_ms = poll_interval.as_millis(),
        lease_ttl_ms = lease_ttl.as_millis(),
        "index maintenance runner started"
    );

    let mut ticker = tokio::time::interval(poll_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut heartbeat: Option<JoinHandle<()>> = None;
    let mut owns_lease = false;
    let mut last_text_gc: Option<Instant> = None;

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                match text_queue_installed(&meta).await {
                    Ok(true) => {
                        // The queue path owns its own per-pass lease gate.  Drop
                        // any legacy lease state before entering it so the two
                        // modes never hold overlapping ownership.
                        if let Some(task) = heartbeat.take() {
                            task.abort();
                        }
                        if owns_lease {
                            if let Err(error) = release_lease(&meta, &owner).await {
                                warn!(%error, "releasing the legacy text lease failed");
                            }
                            owns_lease = false;
                        }
                        match run_text_queue_pass(
                            Arc::clone(&meta),
                            object_store_options.clone(),
                            owner.clone(),
                            table_id.clone(),
                            TEXT_ONCE_MAX_CLAIMS,
                        )
                        .await
                        {
                            Ok(0) => {}
                            Ok(built) => info!(
                                built,
                                "built pending text index shards from the per-column queue"
                            ),
                            Err(error) => {
                                warn!(%error, "text maintenance queue pass failed");
                            }
                        }
                    }
                    Ok(false) => {
                        // Older schema: preserve the original deferred table
                        // scan and single-runner lease exactly.
                        if !owns_lease || heartbeat.as_ref().is_some_and(JoinHandle::is_finished) {
                            if let Some(task) = heartbeat.take() {
                                task.abort();
                            }
                            match acquire_lease(&meta, &owner, lease_ttl).await {
                                Ok(true) => {
                                    owns_lease = true;
                                    heartbeat = Some(spawn_heartbeat(
                                        Arc::clone(&meta),
                                        owner.clone(),
                                        lease_ttl,
                                    ));
                                }
                                Ok(false) => {
                                    owns_lease = false;
                                    tracing::debug!(runner = %owner, "another index runner owns the lease");
                                    continue;
                                }
                                Err(error) => {
                                    owns_lease = false;
                                    warn!(%error, "acquiring the index maintenance lease failed");
                                    continue;
                                }
                            }
                        }

                        let candidates = match text_maintenance_tables(&meta).await {
                            Ok(candidates) => candidates,
                            Err(error) => {
                                warn!(%error, "listing deferred-index tables failed");
                                continue;
                            }
                        };
                        for (candidate_id, namespace, table) in candidates {
                            if heartbeat.as_ref().is_some_and(JoinHandle::is_finished) {
                                owns_lease = false;
                                break;
                            }
                            if table_id
                                .as_deref()
                                .is_some_and(|wanted| wanted != candidate_id)
                            {
                                continue;
                            }
                            if let Err(error) = build_table(
                                Arc::clone(&meta),
                                candidate_id.clone(),
                                table.clone(),
                                namespace.clone(),
                                object_store_options.clone(),
                            )
                            .await
                            {
                                warn!(
                                    namespace = %namespace,
                                    table = %table,
                                    %error,
                                    "deferred index build failed"
                                );
                            }
                        }
                    }
                    Err(error) => {
                        warn!(%error, "checking for the text maintenance queue failed");
                    }
                }
                if last_text_gc
                    .is_none_or(|last| last.elapsed() >= TEXT_GC_SWEEP_INTERVAL)
                {
                    last_text_gc = Some(Instant::now());
                    if let Err(error) =
                        sweep_text_gc(&meta, &object_store_options, table_id.as_deref())
                            .await
                    {
                        warn!(%error, "text index GC sweep failed");
                    }
                }
            }
            _ = crate::shutdown_signal() => break,
        }
    }

    if let Some(task) = heartbeat.take() {
        task.abort();
    }
    if owns_lease && let Err(error) = release_lease(&meta, &owner).await {
        warn!(%error, "releasing the index maintenance lease failed");
    }
    info!(runner = %owner, "index maintenance runner stopped");
    Ok(())
}

/// A supervised local index-maintenance child.
pub struct LocalSupervisor {
    shutdown: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

impl LocalSupervisor {
    /// Stop the child and wait for the supervisor task.  The child gets
    /// SIGTERM first so it can release its lease; a stuck build is killed
    /// after a short grace period.
    pub async fn stop(self) {
        let _ = self.shutdown.send(true);
        let _ = self.handle.await;
    }
}

/// Start the local child supervisor.  The returned task runs for the life of
/// the coordinator; the child inherits stdout/stderr and the server's
/// metadata/object-store environment.
pub fn spawn_local_supervisor(
    program: PathBuf,
    program_args: Vec<std::ffi::OsString>,
) -> LocalSupervisor {
    let (shutdown, mut shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        let mut backoff = Duration::from_secs(1);
        loop {
            let mut command = Command::new(&program);
            command
                .args(&program_args)
                // The child is a worker, not another coordinator. The unified
                // command carries its own defaults; no maintenance flags are
                // required in deployment.
                .env_remove("LAKESOUL_PG_INDEX_MAINTENANCE_EXECUTOR")
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::inherit())
                .stderr(std::process::Stdio::inherit());
            install_parent_death_signal(&mut command);

            let started = std::time::Instant::now();
            let mut child = match command.spawn() {
                Ok(child) => child,
                Err(error) => {
                    warn!(
                        %error,
                        program = %program.display(),
                        "spawning the index maintenance child failed"
                    );
                    backoff = (backoff * 2).min(Duration::from_secs(60));
                    tokio::select! {
                        _ = tokio::time::sleep(backoff) => {}
                        _ = shutdown_rx.changed() => break,
                    }
                    continue;
                }
            };

            tokio::select! {
                status = child.wait() => {
                    match status {
                        Ok(status) => warn!(%status, "index maintenance child exited"),
                        Err(error) => {
                            warn!(%error, "waiting for index maintenance child failed")
                        }
                    }
                    if started.elapsed() >= Duration::from_secs(60) {
                        backoff = Duration::from_secs(1);
                    } else {
                        backoff = (backoff * 2).min(Duration::from_secs(60));
                    }
                }
                _ = shutdown_rx.changed() => {
                    terminate_child(&mut child).await;
                    break;
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = shutdown_rx.changed() => break,
            }
        }
    }.boxed());
    LocalSupervisor { shutdown, handle }
}

async fn terminate_child(child: &mut Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // SAFETY: `kill` is async-signal-safe and only sends a signal.
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGTERM);
        }
    }
    match tokio::time::timeout(Duration::from_secs(5), child.wait()).await {
        Ok(_) => {}
        Err(_) => {
            let _ = child.start_kill();
            let _ = child.wait().await;
        }
    }
}

#[cfg(target_os = "linux")]
fn install_parent_death_signal(command: &mut Command) {
    // SAFETY: the closure only calls `prctl`, which is async-signal-safe and
    // does not touch the allocator. It runs after fork and before exec.
    unsafe {
        command.pre_exec(|| {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

#[cfg(not(target_os = "linux"))]
fn install_parent_death_signal(_command: &mut Command) {}

// ---------------------------------------------------------------------------
// Lease
// ---------------------------------------------------------------------------

async fn ensure_lease_table(meta: &MetaDataClientRef) -> Result<()> {
    let pool = meta.pooled_client();
    let pool = pool.lock().await.clone();
    let installed: Option<bool> = pool
        .query_opt(
            "select to_regclass('maintenance.lease') is not null",
            QueryType::RW,
            &[],
        )
        .await
        .map_err(|error| rootcause::report!("check maintenance.lease: {error}"))?
        .map(|row| row.get(0));
    if installed != Some(true) {
        rootcause::bail!(
            "maintenance.lease is missing: apply script/meta_init.sql or run \
             script/metadata_migrate.py"
        );
    }
    Ok(())
}

/// Try to take or renew the single maintenance lease.  Timestamps come from
/// the metadata database clock, so pod clock skew cannot steal or extend a
/// lease.
async fn acquire_lease(
    meta: &MetaDataClientRef,
    owner: &str,
    ttl: Duration,
) -> Result<bool> {
    let ttl_ms = i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX);
    let pool = meta.pooled_client();
    let pool = pool.lock().await.clone();
    pool.execute(
        "insert into maintenance.lease (name, owner, lease_expires_at, updated_at) \
         values ($1, $2, \
                 (extract(epoch from clock_timestamp()) * 1000)::bigint + $3, \
                 (extract(epoch from clock_timestamp()) * 1000)::bigint) \
         on conflict (name) do nothing",
        QueryType::RW,
        &[&LEASE_NAME, &owner, &ttl_ms],
    )
    .await
    .map_err(|error| rootcause::report!("insert index maintenance lease: {error}"))?;
    let updated = pool
        .execute(
            "update maintenance.lease \
             set owner = $2, \
                 lease_expires_at = \
                     (extract(epoch from clock_timestamp()) * 1000)::bigint + $3, \
                 updated_at = (extract(epoch from clock_timestamp()) * 1000)::bigint \
             where name = $1 \
               and (owner is null or owner = $2 or lease_expires_at is null \
                    or lease_expires_at < \
                       (extract(epoch from clock_timestamp()) * 1000)::bigint)",
            QueryType::RW,
            &[&LEASE_NAME, &owner, &ttl_ms],
        )
        .await
        .map_err(|error| rootcause::report!("renew index maintenance lease: {error}"))?;
    Ok(updated > 0)
}

async fn release_lease(meta: &MetaDataClientRef, owner: &str) -> Result<()> {
    let pool = meta.pooled_client();
    let pool = pool.lock().await.clone();
    pool.execute(
        "update maintenance.lease \
         set owner = null, lease_expires_at = null, \
             updated_at = (extract(epoch from clock_timestamp()) * 1000)::bigint \
         where name = $1 and owner = $2",
        QueryType::RW,
        &[&LEASE_NAME, &owner],
    )
    .await
    .map_err(|error| rootcause::report!("release index maintenance lease: {error}"))?;
    Ok(())
}

fn spawn_heartbeat(
    meta: MetaDataClientRef,
    owner: String,
    ttl: Duration,
) -> JoinHandle<()> {
    tokio::spawn(
        async move {
            let interval = (ttl / 3).max(Duration::from_secs(1));
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                match acquire_lease(&meta, &owner, ttl).await {
                    Ok(true) => {}
                    Ok(false) => {
                        warn!("index maintenance lease was taken over");
                        return;
                    }
                    Err(error) => {
                        warn!(%error, "renewing the index maintenance lease failed");
                    }
                }
            }
        }
        .boxed(),
    )
}

// ---------------------------------------------------------------------------
// Sweep
// ---------------------------------------------------------------------------

async fn text_maintenance_tables(
    meta: &MetaDataClientRef,
) -> Result<Vec<(String, String, String)>> {
    let pool = meta.pooled_client();
    let pool = pool.lock().await.clone();
    let rows = pool
        .query(
            "select table_id, table_namespace, table_name \
             from table_info \
             where lower(coalesce(properties ->> 'index_maintenance', 'deferred')) <> 'off' \
               and properties ->> 'text_index_columns' is not null \
             order by table_namespace, pg_schema, table_name",
            QueryType::RO,
            &[],
        )
        .await
        .map_err(|error| rootcause::report!("list deferred-index tables: {error}"))?;
    Ok(rows
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect())
}

/// Sweep stale text-index generations for every auto-maintained text table
/// (or the single `table_filter`).  Best effort: per-table failures are logged
/// and never fail the maintenance pass.
async fn sweep_text_gc(
    meta: &MetaDataClientRef,
    object_store_options: &SecretMap,
    table_filter: Option<&str>,
) -> Result<usize> {
    let candidates = match text_maintenance_tables(meta).await {
        Ok(candidates) => candidates,
        Err(error) => {
            warn!(%error, "listing deferred-index tables for text GC sweep failed");
            return Ok(0);
        }
    };
    let mut scanned = 0usize;
    for (table_id, namespace, table) in candidates {
        if table_filter.is_some_and(|wanted| wanted != table_id) {
            continue;
        }
        let table_info = match meta.get_table_info_by_table_id(&table_id).await {
            Ok(Some(table_info)) => table_info,
            Ok(None) => continue,
            Err(error) => {
                warn!(namespace = %namespace, table = %table, %error, "reading table for text GC sweep failed");
                continue;
            }
        };
        match lakesoul_datafusion::index_maintenance::gc_text_index_table_with_options(
            Arc::clone(meta),
            table_info,
            object_store_options.clone(),
        )
        .await
        {
            Ok(table_scanned) => {
                if table_scanned > 0 {
                    debug!(
                        namespace = %namespace,
                        table = %table,
                        shards = table_scanned,
                        "swept stale text index generations"
                    );
                }
                scanned += table_scanned;
            }
            Err(error) => {
                warn!(namespace = %namespace, table = %table, %error, "text index GC sweep failed");
            }
        }
    }
    Ok(scanned)
}

async fn build_table(
    meta: MetaDataClientRef,
    table_id: String,
    table: String,
    namespace: String,
    object_store_options: SecretMap,
) -> Result<usize> {
    let started = std::time::Instant::now();
    let task_table_id = table_id.clone();
    let built = tokio::task::spawn_blocking(move || -> Result<usize> {
        // Keep every connection's driver on the process-wide IO runtime: a
        // per-build runtime would close pool connections it opened when the
        // build ends, poisoning the pool for the concurrent vector task.
        // See `execute_text_claim` for the full reasoning.
        let built = lakesoul_io::session::GLOBAL_RUNTIME
            .block_on(async move {
                let Some(table_info) = meta
                    .get_table_info_by_table_id(&task_table_id)
                    .await
                    .map_err(|error| {
                        datafusion::error::DataFusionError::External(Box::new(error))
                    })?
                else {
                    return Ok(0);
                };
                lakesoul_datafusion::index_maintenance::build_pending_text_indices_for_table_with_options(
                    meta,
                    table_info,
                    object_store_options,
                )
                .await
            })
            .map_err(|error| rootcause::report!("{error}"))?;
        Ok(built)
    })
    .await
    .map_err(|error| rootcause::report!("index build task failed: {error}"))??;
    if built > 0 {
        info!(
            namespace = %namespace,
            table = %table,
            built,
            elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            "built pending index shards"
        );
    }
    Ok(built)
}

// ---------------------------------------------------------------------------
// Per-column text queue
// ---------------------------------------------------------------------------

/// Whether the new text maintenance relation is installed.  A database that
/// predates the migration keeps using the legacy deferred scan and lease.
async fn text_queue_installed(meta: &MetaDataClientRef) -> Result<bool> {
    let pool = meta.pooled_client();
    let pool = pool.lock().await.clone();
    let row = pool
        .query_opt(
            "select pg_catalog.to_regclass('public.text_maintenance_queue') is not null",
            QueryType::RW,
            &[],
        )
        .await
        .map_err(|error| rootcause::report!("check text_maintenance_queue: {error}"))?;
    Ok(row.is_some_and(|row| row.get::<_, bool>(0)))
}

async fn lease_table_installed(meta: &MetaDataClientRef) -> Result<bool> {
    let pool = meta.pooled_client();
    let pool = pool.lock().await.clone();
    let row = pool
        .query_opt(
            "select pg_catalog.to_regclass('maintenance.lease') is not null",
            QueryType::RW,
            &[],
        )
        .await
        .map_err(|error| rootcause::report!("check maintenance.lease: {error}"))?;
    Ok(row.is_some_and(|row| row.get::<_, bool>(0)))
}

/// Reconcile text targets and drain a bounded batch of claims.
///
/// While rolling upgrades may still have an older table-scan runner active,
/// this pass takes the same `maintenance.lease` that the old runner uses.  The
/// old runner therefore skips its scan while this pass builds, and this pass
/// waits/skips while the old runner owns the lease.  After all runners are
/// upgraded the same lease still serializes text builds, while per-column queue
/// rows keep their own watermarks, retries, and progress.
async fn run_text_queue_pass(
    meta: MetaDataClientRef,
    object_store_options: SecretMap,
    owner: String,
    table_id: Option<String>,
    max_claims: usize,
) -> Result<usize> {
    let lease_installed = lease_table_installed(&meta).await?;
    if lease_installed && !acquire_lease(&meta, &owner, TEXT_CLAIM_LEASE_TTL).await? {
        debug!(runner = %owner, "another text maintenance runner owns the lease");
        return Ok(0);
    }
    let heartbeat = lease_installed
        .then(|| spawn_heartbeat(Arc::clone(&meta), owner.clone(), TEXT_CLAIM_LEASE_TTL));
    let result = async {
        let enqueued = reconcile_text_targets(&meta, table_id.as_deref()).await?;
        if enqueued > 0 {
            debug!(enqueued, "reconciled text maintenance targets");
        }
        drain_text_claims(
            &meta,
            &object_store_options,
            &owner,
            table_id.as_deref(),
            max_claims,
        )
        .await
    }
    .await;
    if let Some(task) = heartbeat {
        task.abort();
    }
    if lease_installed && let Err(error) = release_lease(&meta, &owner).await {
        warn!(%error, "releasing the text maintenance compatibility lease failed");
    }
    result
}

/// Ensure every configured text column of every automatically maintained text
/// table partition has its own pending target row when its source watermark
/// is behind.  The default (no `index_maintenance`) and `deferred` modes both
/// use deferred automatic maintenance; only `off` is excluded.
///
/// Reconcile uses `ensure_text_maintenance`, so an existing `backoff` row keeps
/// its attempts, `last_error`, and `next_run_at`.  Configuration identity is
/// recorded in progress but is not yet allowed to force a rebuild: a config
/// change is detected by the executor, which refuses to mix analyzer settings
/// into an existing index (see `prior_text_config`).
async fn reconcile_text_targets(
    meta: &MetaDataClientRef,
    table_filter: Option<&str>,
) -> Result<usize> {
    let candidates = text_maintenance_tables(meta).await?;
    let mut enqueued = 0usize;
    for (table_id, namespace, table) in candidates {
        if table_filter.is_some_and(|wanted| wanted != table_id) {
            continue;
        }
        let table_info = match meta.get_table_info_by_table_id(&table_id).await {
            Ok(Some(table_info)) => table_info,
            Ok(None) => continue,
            Err(error) => {
                warn!(namespace = %namespace, table = %table, %error, "reading deferred table for text reconcile failed");
                continue;
            }
        };
        let columns = match text_columns_from_properties(&table_info.properties) {
            Ok(columns) => columns,
            Err(error) => {
                warn!(namespace = %namespace, table = %table, %error, "invalid text_index_columns during reconcile");
                continue;
            }
        };
        if columns.is_empty() {
            continue;
        }
        let partitions = match meta.get_all_partition_info(&table_id).await {
            Ok(partitions) => partitions,
            Err(error) => {
                warn!(namespace = %namespace, table = %table, %error, "listing partitions for text reconcile failed");
                continue;
            }
        };
        for partition in partitions {
            if partition.version < -1 {
                continue;
            }
            for column in &columns {
                let target = match text_target(column) {
                    Ok(target) => target,
                    Err(error) => {
                        warn!(namespace = %namespace, table = %table, column = %column, %error, "invalid text target");
                        continue;
                    }
                };
                let current_config = match text_target_config(&table_info, column) {
                    Ok(Some(config)) => config,
                    Ok(None) => continue,
                    Err(error) => {
                        warn!(namespace = %namespace, table = %table, column = %column, %error, "invalid text configuration during reconcile");
                        continue;
                    }
                };
                let status = match meta
                    .text_maintenance_status(
                        &table_id,
                        &partition.partition_desc,
                        &target,
                    )
                    .await
                {
                    Ok(status) => status,
                    Err(error) => {
                        warn!(namespace = %namespace, table = %table, column = %column, %error, "reading text target status failed");
                        continue;
                    }
                };
                let desired_source = partition.version;
                let desired_epoch = TEXT_INDEX_EPOCH;
                let needs_work = match &status {
                    None => true,
                    Some(status) => {
                        let desired_behind = status.desired_source_version
                            < desired_source
                            || status.desired_index_epoch < desired_epoch;
                        let completed_behind = status.completed_source_version
                            < desired_source
                            || status.completed_index_epoch < desired_epoch;
                        let action_missing = status.state != TextMaintenanceState::Idle
                            && !status.requested_actions.contains(TEXT_CATCHUP);
                        // Analyzer/schema/CDC configuration changes do not
                        // advance the source version.  Surface them to the
                        // executor as requested work so it rebuilds the target
                        // from active files instead of mixing configurations.
                        let config_needs_rebuild = matches!(
                            prior_text_config(&status.progress, &current_config),
                            PriorTextConfig::Changed | PriorTextConfig::Unknown
                        );
                        desired_behind
                            || completed_behind
                            || action_missing
                            || config_needs_rebuild
                    }
                };
                if !needs_work {
                    continue;
                }
                let request = match TextMaintenanceRequest::new_for_target(
                    &table_id,
                    &partition.partition_desc,
                    &target,
                    desired_source,
                    desired_epoch,
                    TEXT_CATCHUP,
                    0,
                ) {
                    Ok(request) => request,
                    Err(error) => {
                        warn!(namespace = %namespace, table = %table, column = %column, %error, "invalid text maintenance request");
                        continue;
                    }
                };
                if let Err(error) = meta.ensure_text_maintenance(&request).await {
                    warn!(namespace = %namespace, table = %table, column = %column, %error, "enqueueing text target failed");
                    continue;
                }
                enqueued += 1;
            }
        }
    }
    Ok(enqueued)
}

async fn drain_text_claims(
    meta: &MetaDataClientRef,
    object_store_options: &SecretMap,
    owner: &str,
    table_filter: Option<&str>,
    max_claims: usize,
) -> Result<usize> {
    if max_claims == 0 {
        return Ok(0);
    }
    let mut claimed_total = 0usize;
    let mut built_total = 0usize;
    loop {
        let remaining = max_claims.saturating_sub(claimed_total);
        if remaining == 0 {
            break;
        }
        let batch = remaining.min(TEXT_CLAIM_BATCH);
        let claims = meta
            .claim_text_maintenance(owner, table_filter, batch, TEXT_CLAIM_LEASE_TTL)
            .await?;
        if claims.is_empty() {
            break;
        }
        let count = claims.len();
        claimed_total += count;
        for claim in claims {
            let context = format!(
                "table={} partition={} target={}",
                claim.table_id, claim.partition_desc, claim.target
            );
            match execute_text_claim(
                Arc::clone(meta),
                object_store_options.clone(),
                claim,
            )
            .await
            {
                Ok(built) => built_total += built,
                Err(error) => {
                    warn!(%error, claim = %context, "text maintenance claim failed");
                }
            }
        }
        if count < batch {
            break;
        }
    }
    Ok(built_total)
}

/// What the stored receipts say about the analyzer configuration that produced
/// the target's existing index artifacts.
#[derive(Debug, PartialEq, Eq)]
enum PriorTextConfig {
    /// No previous catch-up receipt: this is the first build and there is no
    /// older index configuration to conflict with.
    FirstBuild,
    /// Every recorded build used the current configuration.
    Matching,
    /// At least one recorded build used a different configuration.  A delta
    /// build against that index would mix analyzers, so it must wait for a
    /// full rebuild implementation.
    Changed,
    /// A catch-up receipt exists without configuration identity (for example
    /// from an incompatible worker version).  Refuse to guess.
    Unknown,
}

/// A progress marker is also an ordering receipt.  Every marker the worker
/// writes must carry the same timestamp field as a catch-up receipt so
/// [`prior_text_config`] can tell which one is newest.
fn text_progress_marker(phase: &str, column: &str, target: &str) -> Value {
    serde_json::json!({
        "phase": phase,
        "column": column,
        "target": target,
        "built_at_unix_ms": unix_epoch_millis(),
    })
}

fn unix_epoch_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or_default()
}

fn prior_text_config(progress: &Value, current: &Value) -> PriorTextConfig {
    let Some(targets) = progress.get("targets").and_then(Value::as_object) else {
        return PriorTextConfig::FirstBuild;
    };
    // A target's progress keeps up to eight historical receipts.  Only the
    // newest receipt describes the configuration of the currently published
    // index: older receipts are evidence of prior generations and must not
    // force a rebuild forever after a legitimate configuration change.
    let mut saw_config = false;
    let mut saw_catchup = false;
    let mut any_config_differs = false;
    let mut newest: Option<(i64, &str, &serde_json::Map<String, Value>)> = None;
    for (key, receipt) in targets {
        let Some(object) = receipt.as_object() else {
            continue;
        };
        if let Some(config) = object.get("text_config") {
            saw_config = true;
            if config != current {
                any_config_differs = true;
            }
        }
        if object.get("phase").and_then(Value::as_str) == Some("text_catchup") {
            saw_catchup = true;
        }
        if let Some(timestamp) = object.get("built_at_unix_ms").and_then(Value::as_i64) {
            let replace = newest.is_none_or(|(best_timestamp, best_key, _)| {
                timestamp > best_timestamp
                    || (timestamp == best_timestamp && key.as_str() > best_key)
            });
            if replace {
                newest = Some((timestamp, key.as_str(), object));
            }
        }
    }
    if let Some((_, _, newest)) = newest {
        if newest.get("phase").and_then(Value::as_str) == Some("text_catchup") {
            return match newest.get("text_config") {
                Some(config) if config == current => PriorTextConfig::Matching,
                Some(_) => PriorTextConfig::Changed,
                None => PriorTextConfig::Unknown,
            };
        }
        // The newest receipt is a removal marker, not a build receipt.  A
        // re-created target starts from active files rather than inheriting an
        // older generation's analyzer identity.
        return PriorTextConfig::FirstBuild;
    }
    // Legacy receipts have no timestamp.  They cannot be ordered reliably, so
    // compare all of them (the historical conservative behavior).  Once a
    // timestamped receipt exists, only that receipt is authoritative above.
    if saw_config {
        if any_config_differs {
            PriorTextConfig::Changed
        } else {
            PriorTextConfig::Matching
        }
    } else if saw_catchup {
        PriorTextConfig::Unknown
    } else {
        PriorTextConfig::FirstBuild
    }
}

fn spawn_text_claim_heartbeat(
    meta: MetaDataClientRef,
    claim: TextMaintenanceClaim,
    ttl: Duration,
    lost: Arc<AtomicBool>,
) -> JoinHandle<()> {
    tokio::spawn(
        async move {
            let interval = (ttl / 3).max(Duration::from_secs(1));
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                match meta.heartbeat_text_maintenance(&claim, ttl).await {
                    Ok(true) => {}
                    Ok(false) => {
                        lost.store(true, Ordering::SeqCst);
                        warn!(
                            table_id = %claim.table_id,
                            partition = %claim.partition_desc,
                            target = %claim.target,
                            "text maintenance claim lease was lost",
                        );
                        return;
                    }
                    Err(error) => {
                        warn!(
                            table_id = %claim.table_id,
                            %error,
                            "renewing the text maintenance claim lease failed",
                        );
                    }
                }
            }
        }
        .boxed(),
    )
}

/// Execute one claimed text target.  Every failure path routes through
/// `fail_text_maintenance`, including early errors before a build starts.
async fn execute_text_claim(
    meta: MetaDataClientRef,
    object_store_options: SecretMap,
    claim: TextMaintenanceClaim,
) -> Result<usize> {
    let result =
        execute_text_claim_inner(Arc::clone(&meta), object_store_options, claim.clone())
            .await;
    if let Err(error) = &result {
        let message = format!("{error}");
        let _ = meta.fail_text_maintenance(&claim, &message).await;
    }
    result
}

/// Execute one claimed text target.  Returns the number of shards built.
async fn execute_text_claim_inner(
    meta: MetaDataClientRef,
    object_store_options: SecretMap,
    claim: TextMaintenanceClaim,
) -> Result<usize> {
    let column = claim.column()?.to_string();
    let Some(table_info) = meta.get_table_info_by_table_id(&claim.table_id).await? else {
        let _ = meta
            .record_text_maintenance_progress(
                &claim,
                &text_progress_marker("table_removed", &column, &claim.target),
            )
            .await;
        let _ = meta.complete_text_maintenance(&claim).await;
        return Ok(0);
    };
    // `index_maintenance = off` is rechecked after the claim: a table can be
    // switched off while a target is already running.  Release the claim
    // without building or advancing the watermark, so re-enabling maintenance
    // starts from a fresh reconciliation instead of publishing stale work.
    if lakesoul_datafusion::index_maintenance::automatic_text_maintenance_disabled(
        &table_info,
    ) {
        info!(
            table_id = %claim.table_id,
            partition = %claim.partition_desc,
            target = %claim.target,
            "automatic text maintenance was switched off; releasing the claim",
        );
        let _ = meta
            .record_text_maintenance_progress(
                &claim,
                &text_progress_marker("maintenance_off", &column, &claim.target),
            )
            .await;
        if !meta.release_text_maintenance(&claim).await? {
            rootcause::bail!("text maintenance claim was lost before release");
        }
        return Ok(0);
    }
    let Some(config) = text_target_config(&table_info, &column)? else {
        let _ = meta
            .record_text_maintenance_progress(
                &claim,
                &text_progress_marker("target_removed", &column, &claim.target),
            )
            .await;
        let _ = meta.complete_text_maintenance(&claim).await;
        return Ok(0);
    };
    // Analyze the receipt before building: a changed (or unreadable) config
    // identity cannot receive a delta on top of the existing shards.  Take
    // the full-rebuild path from current active files so the published index
    // and receipt both carry the current configuration.
    let full_rebuild = match prior_text_config(&claim.progress, &config) {
        PriorTextConfig::Matching | PriorTextConfig::FirstBuild => false,
        PriorTextConfig::Changed | PriorTextConfig::Unknown => {
            info!(
                table_id = %claim.table_id,
                partition = %claim.partition_desc,
                target = %claim.target,
                "text target configuration identity changed; rebuilding from active files",
            );
            true
        }
    };

    let lost = Arc::new(AtomicBool::new(false));
    let heartbeat = spawn_text_claim_heartbeat(
        Arc::clone(&meta),
        claim.clone(),
        TEXT_CLAIM_LEASE_TTL,
        Arc::clone(&lost),
    );
    let started = std::time::Instant::now();
    let build_meta = Arc::clone(&meta);
    let build_table = table_info.clone();
    let health_options = object_store_options.clone();
    let build_options = object_store_options;
    let build_column = column.clone();
    let build_partition = claim.partition_desc.clone();
    let build_claim = claim.clone();
    let build_cancelled = Some(Arc::clone(&lost));
    let build = tokio::task::spawn_blocking(move || -> Result<usize> {
        // Connections opened from the shared bb8 pool while this build runs
        // are driven by whichever runtime is current here. A per-build
        // runtime is dropped as soon as the build returns, closing any such
        // connection while it is still present in the shared pool; the
        // concurrent vector task then borrows it and fails with
        // `postgres error: connection closed`. Reuse the process-wide IO
        // runtime (the same runtime that drives vector claims) so every
        // connection's driver outlives this bounded build.
        let built = lakesoul_io::session::GLOBAL_RUNTIME
            .block_on(async move {
                if full_rebuild {
                    lakesoul_datafusion::text_index::rebuild_text_index_target_for_table_with_claim(
                        build_meta.as_ref(),
                        &build_table,
                        &build_column,
                        &build_partition,
                        build_options,
                        build_claim.clone(),
                        build_cancelled.clone(),
                    )
                    .await
                } else {
                    lakesoul_datafusion::index_maintenance::build_pending_text_indices_for_table_target_with_claim(
                        build_meta,
                        build_table,
                        build_options,
                        build_column,
                        build_partition,
                        build_claim.clone(),
                        build_cancelled.clone(),
                    )
                    .await
                    .map_err(|error| rootcause::report!("{error}"))
                }
            })
            .map_err(|error| rootcause::report!("{error}"))?;
        Ok(built)
    })
    .await
    .map_err(|error| rootcause::report!("text index build task failed: {error}"));
    heartbeat.abort();
    let built = match build {
        Ok(Ok(built)) => built,
        Ok(Err(error)) | Err(error) => return Err(error),
    };

    if lost.load(Ordering::SeqCst) {
        rootcause::bail!("text maintenance claim lease expired during build");
    }

    let outcome: Result<usize> = async {
        match meta.get_table_info_by_table_id(&claim.table_id).await? {
            None => {
                let _ = meta.complete_text_maintenance(&claim).await;
                return Ok(0);
            }
            Some(after) => {
                let after_config = text_target_config(&after, &column)?;
                if after_config.as_ref() != Some(&config) {
                    rootcause::bail!(
                        "text target configuration changed during build; retry is required"
                    );
                }
                // Do not complete on "the build call returned" alone: verify
                // that every currently active shard is covered by a commit
                // with the current analyzer/CDC proof.  Files added during the
                // build or a shard that failed to publish keep the claim in
                // backoff instead of advancing the completed watermark.
                let health = lakesoul_datafusion::index_maintenance::text_target_health_with_options(
                    meta.as_ref(),
                    &after,
                    &column,
                    &claim.partition_desc,
                    &health_options,
                )
                .await
                .map_err(|error| rootcause::report!("{error}"))?;
                if !health.is_caught_up() {
                    rootcause::bail!(
                        "text target is not caught up after build: {} of {} active shard(s) still pending ({} file(s)); a retry is required",
                        health.pending_shards,
                        health.active_shards,
                        health.pending_files,
                    );
                }
            }
        }

        let receipt = serde_json::json!({
            "phase": "text_catchup",
            "column": column,
            "target": claim.target,
            "built_shards": built,
            "text_config": config,
            "built_at_unix_ms": unix_epoch_millis(),
        });
        if !meta
            .record_text_maintenance_progress(&claim, &receipt)
            .await?
        {
            rootcause::bail!("text maintenance claim was lost before recording progress");
        }
        if !meta.complete_text_maintenance(&claim).await? {
            rootcause::bail!("text maintenance claim was lost before completion");
        }
        if built > 0 {
            info!(
                table_id = %claim.table_id,
                partition = %claim.partition_desc,
                target = %claim.target,
                built,
                elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                full_rebuild,
                "built text index shards",
            );
        } else {
            debug!(
                table_id = %claim.table_id,
                partition = %claim.partition_desc,
                target = %claim.target,
                elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                "text target already covered; completed claim",
            );
        }
        Ok(built)
    }
    .await;
    match outcome {
        Ok(built) => Ok(built),
        Err(error) => {
            let _ = meta
                .fail_text_maintenance(&claim, &format!("{error}"))
                .await;
            Err(error)
        }
    }
}

#[cfg(test)]
mod prior_text_config_tests {
    use super::{PriorTextConfig, prior_text_config, text_progress_marker};
    use serde_json::json;

    #[test]
    fn a_newer_matching_receipt_hides_older_configurations() {
        let current = json!({"column": "body", "analyzers": [{"tokenizer": "jieba"}]});
        let progress = json!({
            "targets": {
                "v1:e-1": {
                    "phase": "text_catchup",
                    "text_config": {"column": "body", "analyzers": [{"tokenizer": "default"}]},
                    "built_at_unix_ms": 10
                },
                "v2:e-1": {
                    "phase": "text_catchup",
                    "text_config": current.clone(),
                    "built_at_unix_ms": 20
                }
            }
        });
        assert_eq!(
            prior_text_config(&progress, &current),
            PriorTextConfig::Matching,
            "older receipts must not force a rebuild after a config change"
        );

        let removed = json!({
            "targets": {
                "v2:e-1": {
                    "phase": "text_catchup",
                    "text_config": current.clone(),
                    "built_at_unix_ms": 20
                },
                "v3:e-1": text_progress_marker(
                    "target_removed", "body", "text:body"
                )
            }
        });
        assert_eq!(
            prior_text_config(&removed, &current),
            PriorTextConfig::FirstBuild,
            "a newer removal marker starts a fresh generation"
        );
    }

    #[test]
    fn production_progress_markers_are_timestamped() {
        for phase in ["table_removed", "maintenance_off", "target_removed"] {
            let marker = text_progress_marker(phase, "body", "text:body");
            assert_eq!(marker["phase"], phase);
            assert!(
                marker["built_at_unix_ms"]
                    .as_i64()
                    .is_some_and(|ms| ms > 20),
                "the production marker builder must stamp {phase}: {marker}"
            );
        }
    }

    #[test]
    fn a_newer_receipt_with_a_different_config_requires_a_rebuild() {
        let current = json!({"column": "body", "analyzers": [{"tokenizer": "jieba"}]});
        let progress = json!({
            "targets": {
                "v1:e-1": {
                    "phase": "text_catchup",
                    "text_config": {"column": "body", "analyzers": [{"tokenizer": "default"}]},
                    "built_at_unix_ms": 20
                }
            }
        });
        assert_eq!(
            prior_text_config(&progress, &current),
            PriorTextConfig::Changed
        );
    }
}
