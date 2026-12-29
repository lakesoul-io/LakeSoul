// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Helpers for driving the deferred text-index maintenance worker from the
//! PostgreSQL wire contracts.
//!
//! The worker takes one metadata lease (`maintenance.lease`) across every text
//! target and reports `0` built shards without doing any work when another
//! runner owns it. Contract suites run in one process with `--test-threads=4`,
//! so worker passes are serialized here in-process, and a required catch-up
//! retries while a concurrent process briefly owns the lease.
//!
//! A test that injects a maintenance failure must use [`Harness::run_text_index_worker`]
//! (no retry) and inspect the durable queue state, so lease contention is not
//! mistaken for the injected failure.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use lakesoul_metadata::MetaDataClientRef;

use super::Harness;

/// Serializes worker passes inside this contracts test binary.
static WORKER_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
/// Unique sequence for one worker pass owner inside this test binary.
static WORKER_CALLS: AtomicU64 = AtomicU64::new(0);
/// Deadline for retrying a required catch-up while the shared lease is held
/// by another runner.
const CATCH_UP_DEADLINE: Duration = Duration::from_secs(30);

fn worker_owner() -> String {
    format!(
        "pg-contract-text-worker-{}-{}",
        std::process::id(),
        WORKER_CALLS.fetch_add(1, Ordering::Relaxed)
    )
}

/// Resolve one table's metadata ID in `namespace`.
pub async fn table_id(
    meta: &MetaDataClientRef,
    namespace: &str,
    table: &str,
) -> Result<String> {
    let info = meta
        .get_table_info_by_table_name(table, namespace)
        .await
        .map_err(|error| anyhow!("{error:?}"))?
        .with_context(|| format!("text fixture table {namespace}.{table} is missing"))?;
    Ok(info.table_id)
}

/// Run one deferred text-index worker pass for `table`, serialized against
/// other worker passes in this test binary. Returns the built shard count.
///
/// A zero result may mean the lease was held by another runner, the target was
/// already caught up, or the build failed and was recorded on the queue; the
/// caller decides which outcome it asserts.
pub async fn run_worker_once(
    meta: &MetaDataClientRef,
    namespace: &str,
    table: &str,
) -> Result<usize> {
    let table_id = table_id(meta, namespace, table).await?;
    let _serial = WORKER_SERIAL.lock().await;
    postgres_lakesoul::run_text_index_maintenance_once(
        Arc::clone(meta),
        Default::default(),
        worker_owner(),
        Some(table_id),
    )
    .await
    .map_err(|error| {
        anyhow!("deferred text-index worker for {namespace}.{table} failed: {error}")
    })
}

/// Run the deferred text-index worker for `table` and wait until it builds at
/// least one shard. Retries while another runner owns the shared maintenance
/// lease; returns `Ok(0)` only if the deadline elapses without a build.
pub async fn catch_up(
    meta: &MetaDataClientRef,
    namespace: &str,
    table: &str,
) -> Result<usize> {
    let deadline = Instant::now() + CATCH_UP_DEADLINE;
    loop {
        let built = run_worker_once(meta, namespace, table).await?;
        if built > 0 || Instant::now() >= deadline {
            return Ok(built);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

impl Harness {
    /// Run one deferred text-index worker pass for one table without retrying.
    pub async fn run_text_index_worker(&self, table: &str) -> Result<usize> {
        run_worker_once(&self.state.meta, &self.lake_namespace, table).await
    }

    /// Catch the deferred text index up for one table, waiting out brief
    /// contention on the shared maintenance lease.
    pub async fn catch_up_text_index(&self, table: &str) -> Result<usize> {
        catch_up(&self.state.meta, &self.lake_namespace, table).await
    }
}
