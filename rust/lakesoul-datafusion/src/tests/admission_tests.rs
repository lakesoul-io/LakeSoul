// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Full distributed execution tests for worker task admission.
//!
//! The admission rules themselves are unit-tested in `datafusion-distributed`.
//! These tests run real LakeSoul tables and SQL through in-process LakeSoul
//! workers so CI proves the production wiring (`lakesoul_worker`,
//! `LakeSoulWorkerOptions`) reaches full query execution.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arrow::record_batch::RecordBatch;
use datafusion::physical_plan::collect;
use datafusion_distributed::DistributedExec;
use lakesoul_metadata::MetaDataClient;

use super::assert_batches_eq;
use crate::Result;
use crate::cli::CoreArgs;
use crate::distributed::{LakeSoulWorkerOptions, WorkerAdmissionConfig};
use crate::session::{
    ExecutionMemoryArgs, LakeSoulSessionFactory, LakeSoulSessionOptions,
};
use crate::tests::distributed_tests::{
    distributed_factory_sized, run_distributed_test, seed_tables,
    spawn_all_reads_gated_workers_with_admission, spawn_gated_workers_with_admission,
    spawn_workers_with_options, wait_until_all_reached,
};

fn admission_config(soft: usize, hard: usize) -> WorkerAdmissionConfig {
    WorkerAdmissionConfig {
        soft_max_active_tasks: soft,
        hard_max_active_tasks: hard,
        queue_size: 64,
        admission_wait_timeout: Duration::from_secs(10),
    }
}

async fn wait_for_idle(
    workers: &[datafusion_distributed::Worker],
) -> Vec<datafusion_distributed::AdmissionStats> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let stats = workers
            .iter()
            .map(|worker| {
                worker
                    .admission_stats()
                    .expect("worker must have an admission controller")
            })
            .collect::<Vec<_>>();
        if stats
            .iter()
            .all(|stats| stats.active_tasks == 0 && stats.queued_tasks == 0)
        {
            return stats;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "worker admission slots did not drain: {stats:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_admission(
    workers: &[datafusion_distributed::Worker],
    description: &str,
    condition: impl Fn(&[datafusion_distributed::AdmissionStats]) -> bool,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let stats = workers
            .iter()
            .map(|worker| worker.admission_stats().unwrap())
            .collect::<Vec<_>>();
        if condition(&stats) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{description}: {stats:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_reads(counter: &Arc<AtomicUsize>, expected: usize, description: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let arrived = counter.load(Ordering::SeqCst);
        if arrived >= expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{description}: only {arrived} gated read(s) arrived"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn assert_matches_single_node(
    client: Arc<MetaDataClient>,
    sql: &str,
    actual: &[RecordBatch],
) -> Result<()> {
    let single = LakeSoulSessionFactory::new(client, &CoreArgs::default())?;
    let ctx = single.create_session(&LakeSoulSessionOptions::default())?;
    let expected = ctx.sql(sql).await?.collect().await?;
    let expected_text = datafusion::arrow::util::pretty::pretty_format_batches(&expected)
        .unwrap()
        .to_string();
    let expected_lines = expected_text.trim().lines().collect::<Vec<_>>();
    assert_batches_eq(sql, &expected_lines, actual);
    Ok(())
}

/// A single oldest query may use the `(soft, hard]` headroom: with `soft=1`
/// and `hard=2`, two tasks on the same worker become active at the same time.
///
/// One worker and a single-stage scan produce exactly two scan tasks on that
/// worker. Every file read is gated, so both tasks must be admitted and parked
/// before the gate opens; with `soft=1` the second admission is only possible
/// because the oldest query is allowed to use the hard headroom.
#[test]
fn test_single_query_oldest_uses_soft_headroom() {
    run_distributed_test(test_single_query_oldest_uses_soft_headroom_inner());
}

async fn test_single_query_oldest_uses_soft_headroom_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (table, _) = seed_tables(Arc::clone(&client)).await?;
    let sql = format!("SELECT part, b FROM {table}");

    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let (worker_urls, arrived, workers, mut workers_task) =
        spawn_all_reads_gated_workers_with_admission(1, gate_rx, admission_config(1, 2))
            .await;
    let factory =
        distributed_factory_sized(Arc::clone(&client), worker_urls, 2, Some(1), false)?;
    let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    assert!(
        plan.is::<DistributedExec>(),
        "the soft-headroom test query must have distributed stages"
    );
    let task_ctx = ctx.task_ctx();
    let query = tokio::spawn(async move { collect(plan, task_ctx).await });

    // Both scan tasks must reach the store and park while admission is still
    // holding them active. With soft=1/hard=2, admitting the second task on
    // the same worker proves the oldest query crossed the soft threshold.
    wait_for_reads(&arrived[0], 2, "soft-headroom worker").await;
    wait_for_admission(
        &workers,
        "oldest query should hold two active tasks on the same worker",
        |stats| {
            stats.len() == 1
                && stats[0].active_tasks == 2
                && stats[0].peak_active_tasks == 2
                && stats[0].queued_tasks == 0
                && stats[0].rejected_total == 0
        },
    )
    .await;

    gate_tx.send(true).map_err(|_| {
        datafusion::error::DataFusionError::Execution(
            "the admission gate receiver was dropped".to_string(),
        )
    })?;

    let batches = tokio::time::timeout(Duration::from_secs(30), query)
        .await
        .expect("soft-headroom query did not finish after gate opened")
        .expect("soft-headroom query task panicked")?;
    assert_matches_single_node(Arc::clone(&client), &sql, &batches).await?;

    let stats = wait_for_idle(&workers).await;
    assert!(
        stats.iter().all(|stats| stats.rejected_total == 0),
        "oldest query must not be rejected below hard: {stats:?}"
    );
    assert!(
        stats.iter().all(|stats| stats.peak_active_tasks == 2),
        "oldest query must reach hard headroom beyond soft=1: {stats:?}"
    );

    workers_task.abort_all();
    Ok(())
}

/// With two queries and `soft=1`, a younger query waits at the soft limit even
/// though `hard=2` still has headroom on every worker.
#[test]
fn test_younger_query_waits_at_soft_while_hard_has_headroom() {
    run_distributed_test(
        test_younger_query_waits_at_soft_while_hard_has_headroom_inner(),
    );
}

async fn test_younger_query_waits_at_soft_while_hard_has_headroom_inner() -> Result<()> {
    const WORKERS: usize = 2;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (table, _) = seed_tables(Arc::clone(&client)).await?;
    let sql = format!("SELECT part, b FROM {table}");

    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let (worker_urls, arrived, workers, mut workers_task) =
        spawn_gated_workers_with_admission(WORKERS, gate_rx, admission_config(1, 2))
            .await;
    let factory = distributed_factory_sized(
        Arc::clone(&client),
        worker_urls,
        WORKERS,
        Some(1),
        false,
    )?;

    let older_ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
    let older_plan = older_ctx.sql(&sql).await?.create_physical_plan().await?;
    assert!(
        older_plan.is::<DistributedExec>(),
        "the soft-priority test query must have distributed stages"
    );
    let older_task_ctx = older_ctx.task_ctx();
    let older = tokio::spawn(async move { collect(older_plan, older_task_ctx).await });

    wait_until_all_reached(&arrived, "soft-priority worker").await;
    wait_for_admission(
        &workers,
        "older query should occupy exactly the soft slot on every worker",
        |stats| {
            stats
                .iter()
                .all(|stats| stats.active_tasks == 1 && stats.peak_active_tasks == 1)
        },
    )
    .await;

    let younger_ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
    let younger_plan = younger_ctx.sql(&sql).await?.create_physical_plan().await?;
    let younger_task_ctx = younger_ctx.task_ctx();
    let younger =
        tokio::spawn(async move { collect(younger_plan, younger_task_ctx).await });

    wait_for_admission(
        &workers,
        "younger query should queue at soft=1 while hard=2 still has headroom",
        |stats| stats.iter().any(|stats| stats.queued_tasks > 0),
    )
    .await;
    let while_waiting = workers
        .iter()
        .map(|worker| worker.admission_stats().unwrap())
        .collect::<Vec<_>>();
    assert!(
        while_waiting.iter().all(|stats| stats.active_tasks == 1
            && stats.peak_active_tasks == 1
            && stats.rejected_total == 0),
        "soft limit must queue the younger query without using hard headroom: {while_waiting:?}"
    );

    gate_tx.send(true).map_err(|_| {
        datafusion::error::DataFusionError::Execution(
            "the admission gate receiver was dropped".to_string(),
        )
    })?;

    let older_batches = tokio::time::timeout(Duration::from_secs(30), older)
        .await
        .expect("older query did not finish after gate opened")
        .expect("older query task panicked")?;
    let younger_batches = tokio::time::timeout(Duration::from_secs(30), younger)
        .await
        .expect("queued younger query did not finish after gate opened")
        .expect("younger query task panicked")?;
    assert_matches_single_node(Arc::clone(&client), &sql, &older_batches).await?;
    assert_matches_single_node(Arc::clone(&client), &sql, &younger_batches).await?;

    let stats = wait_for_idle(&workers).await;
    assert!(
        stats.iter().all(|stats| stats.rejected_total == 0),
        "multi-query soft test must not reject either query: {stats:?}"
    );

    workers_task.abort_all();
    Ok(())
}

/// A single oldest query fails fast when the hard limit is already full
/// instead of waiting in the admission queue.
#[test]
fn test_single_query_hard_limit_fails_fast() {
    run_distributed_test(test_single_query_hard_limit_fails_fast_inner());
}

async fn test_single_query_hard_limit_fails_fast_inner() -> Result<()> {
    const WORKERS: usize = 2;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (table, _) = seed_tables(Arc::clone(&client)).await?;
    let sql = format!(
        "SELECT part, count(*) AS cnt FROM {table} \
         GROUP BY part ORDER BY part"
    );

    let options = (0..WORKERS)
        .map(|_| LakeSoulWorkerOptions {
            core_args: CoreArgs::default(),
            memory_pool: ExecutionMemoryArgs::default().create_pool(),
            memory_monitor: None,
            admission: admission_config(1, 1),
            status_heartbeat_interval: Duration::from_secs(1),
        })
        .collect();
    let (worker_urls, workers, mut workers_task) =
        spawn_workers_with_options(options).await;
    let factory = distributed_factory_sized(
        Arc::clone(&client),
        worker_urls,
        WORKERS,
        Some(1),
        false,
    )?;
    let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    assert!(
        plan.is::<DistributedExec>(),
        "the hard-limit test query must have distributed stages"
    );

    let started = tokio::time::Instant::now();
    let error =
        tokio::time::timeout(Duration::from_secs(5), collect(plan, ctx.task_ctx()))
            .await
            .expect("hard limit must fail before the admission wait timeout")
            .expect_err("hard limit must reject the oldest query");
    assert!(
        error
            .to_string()
            .contains("worker admission hard limit exceeded"),
        "unexpected hard-limit error: {error}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "hard-limit failure took too long: {:?}",
        started.elapsed()
    );

    let stats = wait_for_idle(&workers).await;
    assert!(
        stats.iter().any(|stats| stats.rejected_total > 0),
        "expected a hard-limit rejection: {stats:?}"
    );
    assert!(
        stats.iter().all(|stats| stats.peak_active_tasks <= 1),
        "hard=1 must never admit more than one active task: {stats:?}"
    );

    workers_task.abort_all();
    Ok(())
}
