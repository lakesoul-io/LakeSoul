// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! SQL and worker protocol tests for task admission.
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

// Allow slow two-core CI runners time to schedule all workers. Admission
// waits must outlive the observations made while file reads are gated.
const STATE_TIMEOUT: Duration = Duration::from_secs(30);
const QUERY_TIMEOUT: Duration = Duration::from_secs(60);

fn admission_config(soft: usize, hard: usize) -> WorkerAdmissionConfig {
    WorkerAdmissionConfig {
        soft_max_active_tasks: soft,
        hard_max_active_tasks: hard,
        queue_size: 64,
        admission_wait_timeout: Duration::from_secs(90),
    }
}

fn worker_options(count: usize, soft: usize, hard: usize) -> Vec<LakeSoulWorkerOptions> {
    (0..count)
        .map(|_| LakeSoulWorkerOptions {
            core_args: CoreArgs::default(),
            memory_pool: ExecutionMemoryArgs::default().create_pool(),
            memory_monitor: None,
            admission: admission_config(soft, hard),
            status_heartbeat_interval: Duration::from_secs(1),
        })
        .collect()
}

async fn wait_for_idle(
    workers: &[datafusion_distributed::Worker],
) -> Vec<datafusion_distributed::AdmissionStats> {
    let deadline = tokio::time::Instant::now() + STATE_TIMEOUT;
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
    let deadline = tokio::time::Instant::now() + STATE_TIMEOUT;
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
    let deadline = tokio::time::Instant::now() + STATE_TIMEOUT;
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

// Single query: the oldest query never waits for a task-count slot.
// Two gated scan tasks let us observe both sides of the soft boundary.
#[test]
fn test_single_query_below_soft() {
    run_distributed_test(check_single_scan(3, 4));
}

#[test]
fn test_single_query_exactly_at_soft_and_hard() {
    run_distributed_test(check_single_scan(2, 2));
}

#[test]
fn test_single_query_oldest_uses_soft_headroom() {
    run_distributed_test(check_single_scan(1, 2));
}

async fn check_single_scan(soft: usize, hard: usize) -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (table, _) = seed_tables(Arc::clone(&client)).await?;
    let sql = format!("SELECT part, b FROM {table}");

    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let (worker_urls, arrived, workers, mut workers_task) =
        spawn_all_reads_gated_workers_with_admission(
            1,
            gate_rx,
            admission_config(soft, hard),
        )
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
    // holding them active. At soft=1 the second task uses the reserved capacity.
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

    let batches = tokio::time::timeout(QUERY_TIMEOUT, query)
        .await
        .expect("soft-headroom query did not finish after gate opened")
        .expect("soft-headroom query task panicked")?;
    assert_matches_single_node(Arc::clone(&client), &sql, &batches).await?;

    let stats = wait_for_idle(&workers).await;
    assert!(
        stats.iter().all(|stats| stats.rejected_total == 0),
        "oldest query must not be rejected at or below hard: {stats:?}"
    );
    assert!(
        stats.iter().all(|stats| stats.peak_active_tasks == 2),
        "expected both tasks to run together at soft={soft}, hard={hard}: {stats:?}"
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

    let older_batches = tokio::time::timeout(QUERY_TIMEOUT, older)
        .await
        .expect("older query did not finish after gate opened")
        .expect("older query task panicked")?;
    let younger_batches = tokio::time::timeout(QUERY_TIMEOUT, younger)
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

    let options = worker_options(WORKERS, 1, 1);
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
    let tasks_per_stage = super::distributed_tests::worker_stages(&plan)
        .into_iter()
        .map(|(tasks, _)| tasks)
        .collect::<Vec<_>>();
    assert!(
        tasks_per_stage.len() >= 2,
        "expected multiple worker stages, got tasks per stage {tasks_per_stage:?}"
    );
    // With hard=1 each worker has one slot across all stages.
    let total_tasks = tasks_per_stage.iter().sum::<usize>();
    assert!(
        total_tasks > WORKERS,
        "expected more than {WORKERS} tasks, got {total_tasks} across {tasks_per_stage:?}"
    );

    let error = tokio::time::timeout(STATE_TIMEOUT, collect(plan, ctx.task_ctx()))
        .await
        .expect("hard limit must fail before the admission wait timeout")
        .expect_err("hard limit must reject the oldest query");
    assert!(
        error
            .to_string()
            .contains("worker admission hard limit exceeded"),
        "unexpected hard-limit error: {error}"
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

#[tokio::test]
async fn test_worker_admission_configuration() {
    use crate::distributed::{MemoryMonitorConfig, MemoryStatusMonitor, lakesoul_worker};

    let mut options = LakeSoulWorkerOptions {
        core_args: CoreArgs::default(),
        memory_pool: ExecutionMemoryArgs::default().create_pool(),
        memory_monitor: None,
        admission: admission_config(0, 0),
        status_heartbeat_interval: Duration::from_secs(1),
    };
    assert!(
        lakesoul_worker(&options)
            .unwrap()
            .admission_stats()
            .is_none()
    );
    options.admission = admission_config(0, 1);
    assert!(
        lakesoul_worker(&options)
            .unwrap()
            .admission_stats()
            .is_some()
    );
    for hard in [0, 1] {
        options.admission = admission_config(2, hard);
        let Err(error) = lakesoul_worker(&options) else {
            panic!("accepted soft=2, hard={hard}");
        };
        assert!(error.to_string().contains("hard task limit"), "{error}");
    }
    options.admission = admission_config(0, 0);
    options.memory_monitor = Some(MemoryStatusMonitor::new(
        Arc::clone(&options.memory_pool),
        0,
        Duration::from_secs(1),
        MemoryMonitorConfig::default(),
    ));
    assert!(
        lakesoul_worker(&options)
            .unwrap()
            .admission_stats()
            .is_some()
    );
}

#[derive(Clone, Copy)]
enum QueueCase {
    Disabled,
    Full,
    Timeout,
    Cancel,
    HardOnly,
}

#[test]
fn test_zero_queue_rejects_without_waiting() {
    run_distributed_test(check_queue(QueueCase::Disabled));
}

#[test]
fn test_full_queue_preserves_first_waiter() {
    run_distributed_test(check_queue(QueueCase::Full));
}

#[test]
fn test_admission_timeout_releases_queue_capacity() {
    run_distributed_test(check_queue(QueueCase::Timeout));
}

#[test]
fn test_cancelled_waiter_releases_queue_capacity() {
    run_distributed_test(check_queue(QueueCase::Cancel));
}

#[test]
fn test_hard_only_allows_concurrency_then_queues_younger_query() {
    run_distributed_test(check_queue(QueueCase::HardOnly));
}

// Each scan runs one task per worker. Hold every read until the queue state
// is verified so that completion cannot accidentally free a slot.
async fn check_queue(case: QueueCase) -> Result<()> {
    const N: usize = 2;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (table, _) = seed_tables(Arc::clone(&client)).await?;
    let sql = format!("SELECT part, b FROM {table}");
    let hard_only = matches!(case, QueueCase::HardOnly);
    let mut config = admission_config(if hard_only { 0 } else { 1 }, 2);
    config.queue_size = usize::from(!matches!(case, QueueCase::Disabled));
    if matches!(case, QueueCase::Timeout) {
        config.admission_wait_timeout = Duration::from_secs(5);
    }
    let (gate, rx) = tokio::sync::watch::channel(false);
    let (urls, arrived, workers, mut servers) =
        spawn_all_reads_gated_workers_with_admission(N, rx, config).await;
    let factory =
        distributed_factory_sized(Arc::clone(&client), urls, N, Some(1), false)?;
    let start = async || -> Result<_> {
        let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        assert!(plan.is::<DistributedExec>());
        let task_ctx = ctx.task_ctx();
        Ok(tokio::spawn(async move { collect(plan, task_ctx).await }))
    };
    let mut successful = vec![start().await?];
    wait_until_all_reached(&arrived, "first scan").await;
    if hard_only {
        successful.push(start().await?);
        for counter in &arrived {
            wait_for_reads(counter, 2, "concurrent scan").await;
        }
    }
    let active = successful.len();
    let check_state = async |queued: usize| {
        wait_for_admission(&workers, "unexpected worker occupancy", |stats| {
            stats
                .iter()
                .all(|s| s.active_tasks == active && s.queued_tasks == queued)
        })
        .await;
    };
    check_state(0).await;
    let candidate = start().await?;
    if !matches!(case, QueueCase::Disabled) {
        check_state(1).await;
    }
    match case {
        QueueCase::Cancel => {
            candidate.abort();
            assert!(candidate.await.unwrap_err().is_cancelled());
        }
        QueueCase::HardOnly => successful.push(candidate),
        QueueCase::Disabled | QueueCase::Full | QueueCase::Timeout => {
            let rejected = if matches!(case, QueueCase::Full) {
                successful.push(candidate);
                start().await?
            } else {
                candidate
            };
            let error = tokio::time::timeout(STATE_TIMEOUT, rejected)
                .await
                .expect("admission did not reject in time")
                .unwrap()
                .unwrap_err();
            let expected = if matches!(case, QueueCase::Timeout) {
                "worker admission wait timed out"
            } else {
                "worker admission queue full"
            };
            assert!(error.to_string().contains(expected), "{error}");
            assert!(
                workers
                    .iter()
                    .any(|w| w.admission_stats().unwrap().rejected_total > 0)
            );
        }
    }
    if matches!(case, QueueCase::Cancel | QueueCase::Timeout) {
        check_state(0).await;
        successful.push(start().await?);
    }
    check_state(usize::from(!matches!(case, QueueCase::Disabled))).await;
    gate.send(true).unwrap();
    for query in successful {
        let batches = tokio::time::timeout(QUERY_TIMEOUT, query)
            .await
            .expect("scan did not resume")
            .unwrap()?;
        assert_matches_single_node(Arc::clone(&client), &sql, &batches).await?;
    }
    let stats = wait_for_idle(&workers).await;
    assert!(
        stats.iter().all(|s| s.peak_active_tasks == active),
        "{stats:?}"
    );
    if matches!(case, QueueCase::Cancel | QueueCase::HardOnly) {
        assert!(stats.iter().all(|s| s.rejected_total == 0), "{stats:?}");
    }
    servers.abort_all();
    Ok(())
}

#[test]
fn test_soft_headroom_passes_from_a_to_b_to_c() {
    run_distributed_test(check_soft_promotion(1, 2, false));
}

#[test]
fn test_soft_promotion_skips_cancelled_query_with_hard_capacity_free() {
    run_distributed_test(check_soft_promotion(1, 3, true));
}

#[test]
fn test_younger_query_can_fill_soft_but_cannot_cross_it() {
    run_distributed_test(check_soft_promotion(3, 4, false));
}

/// One worker, two tasks per query. Each query reads a different table so
/// aggregate occupancy alone cannot hide the wrong query being promoted.
async fn check_soft_promotion(soft: usize, hard: usize, cancel_b: bool) -> Result<()> {
    use crate::tests::distributed_tests::spawn_gated_workers_inner;

    let client = Arc::new(MetaDataClient::from_env().await?);
    let (a, b) = seed_tables(Arc::clone(&client)).await?;
    let (c, _) = seed_tables(Arc::clone(&client)).await?;
    let sql = [
        format!("SELECT part, b FROM {a}"),
        format!("SELECT part, c FROM {b}"),
        format!("SELECT part, b FROM {c}"),
    ];
    let gates = [a, b, c].map(|table| {
        let (tx, rx) = tokio::sync::watch::channel(false);
        (table, tx, rx, Arc::new(AtomicUsize::new(0)))
    });
    let table_gates = gates
        .iter()
        .map(|(name, _, rx, reads)| (name.clone(), (rx.clone(), Arc::clone(reads))))
        .collect();
    let (_, open) = tokio::sync::watch::channel(true);
    let (urls, _, workers, mut servers) = spawn_gated_workers_inner(
        1,
        open,
        admission_config(soft, hard),
        true,
        table_gates,
    )
    .await;
    let factory =
        distributed_factory_sized(Arc::clone(&client), urls, 2, Some(1), false)?;
    let start = async |i: usize| -> Result<_> {
        let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
        let plan = ctx.sql(&sql[i]).await?.create_physical_plan().await?;
        assert!(plan.is::<DistributedExec>());
        let task_ctx = ctx.task_ctx();
        Ok(tokio::spawn(async move { collect(plan, task_ctx).await }))
    };
    let expect = async |phase: &str, active: usize, queued: usize, reads: [usize; 3]| {
        wait_for_admission(&workers, phase, |stats| {
            let s = &stats[0];
            s.active_tasks == active && s.queued_tasks == queued && s.rejected_total == 0
        })
        .await;
        for (i, count) in reads.into_iter().enumerate() {
            if count > 0 {
                wait_for_reads(&gates[i].3, count, phase).await;
            } else {
                assert_eq!(
                    gates[i].3.load(Ordering::SeqCst),
                    0,
                    "{phase}: query {i} ran early"
                );
            }
        }
    };
    type Scan = tokio::task::JoinHandle<datafusion::error::Result<Vec<RecordBatch>>>;
    let finish = async |i: usize, query: Scan| -> Result<()> {
        gates[i].1.send(true).unwrap();
        let batches = tokio::time::timeout(QUERY_TIMEOUT, query)
            .await
            .expect("promoted scan stalled")
            .unwrap()?;
        assert_matches_single_node(Arc::clone(&client), &sql[i], &batches).await
    };

    let first = start(0).await?;
    expect("A running", 2, 0, [2, 0, 0]).await;
    // With soft=3 one B task can start alongside A. With soft=1 neither can.
    let extra = soft.saturating_sub(2);
    let second = start(1).await?;
    expect("B at soft boundary", 2 + extra, 2 - extra, [2, extra, 0]).await;
    let third = start(2).await?;
    expect("C behind B", 2 + extra, 4 - extra, [2, extra, 0]).await;

    if cancel_b {
        second.abort();
        assert!(second.await.unwrap_err().is_cancelled());
        expect("B removed while A still owns priority", 2, 2, [2, 0, 0]).await;
        finish(0, first).await?;
    } else {
        finish(0, first).await?;
        // With soft=1 both B tasks must start before C gets a single read.
        expect("B promoted", 2 + extra, 2 - extra, [2, 2, extra]).await;
        finish(1, second).await?;
    }
    expect("C promoted", 2, 0, [2, if cancel_b { 0 } else { 2 }, 2]).await;
    finish(2, third).await?;
    let stats = wait_for_idle(&workers).await;
    assert_eq!(stats[0].peak_active_tasks, 2 + extra);
    assert_eq!(stats[0].rejected_total, 0);
    servers.abort_all();
    Ok(())
}

#[derive(Clone, Copy)]
enum Overflow {
    Oldest,
    Promoted,
    QueueFull,
}

#[test]
fn test_single_query_crosses_soft_then_fails_on_third_task() {
    run_distributed_test(check_overflow(Overflow::Oldest));
}

#[test]
fn test_queued_query_hits_hard_only_after_promotion() {
    run_distributed_test(check_overflow(Overflow::Promoted));
}

#[test]
fn test_queue_full_cleans_up_other_waiters_of_rejected_query() {
    run_distributed_test(check_overflow(Overflow::QueueFull));
}

/// One worker, soft=1, hard=2. The same three-task scan must fail at a
/// different point depending on who holds priority and how many tasks fit
/// in the queue. A two-task scan afterwards proves the worker is reusable.
async fn check_overflow(case: Overflow) -> Result<()> {
    use crate::distributed::DistributedOptions;

    let client = Arc::new(MetaDataClient::from_env().await?);
    let (a, b) = seed_tables(Arc::clone(&client)).await?;
    let small = format!("SELECT part, b FROM {a}");
    let large = format!("SELECT part, c FROM {b}");
    let mut config = admission_config(1, 2);
    config.queue_size = match case {
        Overflow::Oldest => 0,
        Overflow::Promoted => 3,
        Overflow::QueueFull => 2,
    };
    let (gate, rx) = tokio::sync::watch::channel(false);
    let (release_a, a_rx) = tokio::sync::watch::channel(false);
    let (urls, arrived, workers, mut servers) =
        super::distributed_tests::spawn_gated_workers_inner(
            1,
            rx,
            config,
            true,
            [(a, (a_rx, Arc::new(AtomicUsize::new(0))))].into(),
        )
        .await;
    let start = async |sql: &str, tasks: usize| -> Result<_> {
        let factory =
            LakeSoulSessionFactory::new(Arc::clone(&client), &CoreArgs::default())?
                .with_distributed(DistributedOptions {
                    target_partitions: tasks,
                    bytes_per_partition: Some(1),
                    max_tasks_per_stage: tasks,
                    ..DistributedOptions::static_workers(urls.clone())
                });
        let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        assert!(plan.is::<DistributedExec>());
        let stages = super::distributed_tests::worker_stages(&plan);
        assert_eq!(stages.len(), 1, "expected one scan stage for {sql}");
        assert_eq!(stages[0].0, tasks, "unexpected task count for {sql}");
        let task_ctx = ctx.task_ctx();
        Ok(tokio::spawn(async move { collect(plan, task_ctx).await }))
    };
    let mut holder = None;
    if !matches!(case, Overflow::Oldest) {
        holder = Some(start(&small, 2).await?);
        wait_for_reads(&arrived[0], 2, "A must occupy both slots").await;
        wait_for_admission(&workers, "A at hard", |s| {
            s[0].active_tasks == 2 && s[0].queued_tasks == 0
        })
        .await;
    }

    let scan = start(&large, 3).await?;
    if matches!(case, Overflow::Promoted) {
        // B is younger. Even at hard, all three tasks must wait, not fail.
        wait_for_admission(&workers, "B waiting behind A", |s| {
            s[0].active_tasks == 2 && s[0].queued_tasks == 3 && s[0].rejected_total == 0
        })
        .await;
        // Only A can finish. B's three waiting tasks will be reconsidered
        // together when A releases its last slot.
        release_a.send(true).unwrap();
    }
    let error = tokio::time::timeout(STATE_TIMEOUT, scan)
        .await
        .expect("overflow must fail before admission timeout")
        .unwrap()
        .unwrap_err();
    let expected = match case {
        Overflow::QueueFull => "worker admission queue full",
        Overflow::Oldest | Overflow::Promoted => "worker admission hard limit exceeded",
    };
    assert!(
        error.to_string().contains(expected),
        "expected {expected}, got {error}"
    );

    if matches!(case, Overflow::QueueFull) {
        // B's first two waiters must disappear while A still owns both slots.
        wait_for_admission(&workers, "failed B left waiters behind", |s| {
            s[0].active_tasks == 2 && s[0].queued_tasks == 0
        })
        .await;
    }
    release_a.send(true).unwrap();
    gate.send(true).unwrap();
    if let Some(first) = holder {
        let batches = tokio::time::timeout(QUERY_TIMEOUT, first)
            .await
            .expect("A stalled after B failed")
            .unwrap()?;
        assert_matches_single_node(Arc::clone(&client), &small, &batches).await?;
    }
    let stats = wait_for_idle(&workers).await;
    assert_eq!(stats[0].peak_active_tasks, 2);
    assert_eq!(stats[0].rejected_total, 1);

    let retry = start(&small, 2).await?;
    let batches = tokio::time::timeout(QUERY_TIMEOUT, retry)
        .await
        .expect("worker did not recover")
        .unwrap()?;
    assert_matches_single_node(Arc::clone(&client), &small, &batches).await?;
    let stats = wait_for_idle(&workers).await;
    assert_eq!(stats[0].rejected_total, 1);
    servers.abort_all();
    Ok(())
}

mod stages;
mod worker_protocol;

#[test]
fn test_running_read_failure_releases_both_slots_and_promotes_waiter() {
    check_running_query_cleanup(RunningQueryEnd::ReadFailure);
}

#[test]
fn test_aborting_running_query_releases_slots_promotes_waiter_and_allows_reuse() {
    check_running_query_cleanup(RunningQueryEnd::Abort);
}

enum RunningQueryEnd {
    ReadFailure,
    Abort,
}

fn check_running_query_cleanup(end: RunningQueryEnd) {
    run_distributed_test(async move {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let (a, b) = seed_tables(Arc::clone(&client)).await?;
        let sql_a = format!("SELECT part, b FROM {a}");
        let sql_b = format!("SELECT part, c FROM {b}");

        // Independent gates let B prove it has both slots before either
        // of its tasks can finish.
        let (gate_a, rx_a) = tokio::sync::watch::channel(false);
        let (release_b, rx_b) = tokio::sync::watch::channel(false);
        let reads_a = Arc::new(AtomicUsize::new(0));
        let reads_b = Arc::new(AtomicUsize::new(0));
        let table_gates = [
            (a, (rx_a, Arc::clone(&reads_a))),
            (b, (rx_b, Arc::clone(&reads_b))),
        ]
        .into();
        let (_, open) = tokio::sync::watch::channel(true);
        let (urls, _, workers, mut servers) =
            super::distributed_tests::spawn_gated_workers_inner(
                1,
                open,
                admission_config(1, 2),
                true,
                table_gates,
            )
            .await;
        let factory =
            distributed_factory_sized(Arc::clone(&client), urls, 2, Some(1), false)?;
        let start = async |sql: &str| -> Result<_> {
            let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
            let plan = ctx.sql(sql).await?.create_physical_plan().await?;
            assert!(plan.is::<DistributedExec>());
            let stages = super::distributed_tests::worker_stages(&plan);
            assert_eq!(stages.len(), 1, "expected one scan stage for {sql}");
            assert_eq!(stages[0].0, 2, "expected two tasks for {sql}");
            let task_ctx = ctx.task_ctx();
            Ok(tokio::spawn(async move { collect(plan, task_ctx).await }))
        };

        let first = start(&sql_a).await?;
        wait_for_reads(&reads_a, 2, "A running at hard").await;
        wait_for_admission(&workers, "A must own both slots", |s| {
            s[0].active_tasks == 2 && s[0].queued_tasks == 0
        })
        .await;
        let second = start(&sql_b).await?;
        wait_for_admission(&workers, "B queued behind A", |s| {
            s[0].active_tasks == 2 && s[0].queued_tasks == 2 && s[0].rejected_total == 0
        })
        .await;
        assert_eq!(reads_b.load(Ordering::SeqCst), 0);

        let retry_gate = match end {
            RunningQueryEnd::ReadFailure => {
                drop(gate_a);
                let err = tokio::time::timeout(STATE_TIMEOUT, first)
                    .await
                    .expect("A stalled after its reads failed")
                    .unwrap()
                    .unwrap_err();
                assert!(
                    err.to_string()
                        .contains("the gate was dropped before it opened"),
                    "expected the injected read error, got {err}"
                );
                None
            }
            RunningQueryEnd::Abort => {
                // Keep A's gate closed and alive through B's execution. Only
                // dropping A's stream can release its slots in this case.
                first.abort();
                let cancelled = tokio::time::timeout(STATE_TIMEOUT, first)
                    .await
                    .expect("A did not stop after abort")
                    .unwrap_err();
                assert!(cancelled.is_cancelled(), "{cancelled}");
                Some(gate_a)
            }
        };
        wait_for_reads(&reads_b, 2, "B promoted after A stopped").await;
        wait_for_admission(&workers, "B must own both slots", |s| {
            s[0].active_tasks == 2 && s[0].queued_tasks == 0 && s[0].rejected_total == 0
        })
        .await;
        release_b.send(true).unwrap();
        let batches = tokio::time::timeout(QUERY_TIMEOUT, second)
            .await
            .expect("B stalled after promotion")
            .unwrap()?;
        assert_matches_single_node(Arc::clone(&client), &sql_b, &batches).await?;
        let stats = wait_for_idle(&workers).await;
        assert_eq!(stats[0].peak_active_tasks, 2);
        assert_eq!(stats[0].rejected_total, 0);

        if let Some(gate) = retry_gate {
            // Re-run the cancelled SQL on the same worker after B drains.
            gate.send(true).unwrap();
            let before = reads_a.load(Ordering::SeqCst);
            let retry = start(&sql_a).await?;
            let batches = tokio::time::timeout(QUERY_TIMEOUT, retry)
                .await
                .expect("worker stalled on retry after cancellation")
                .unwrap()?;
            assert!(reads_a.load(Ordering::SeqCst) > before);
            assert_matches_single_node(client, &sql_a, &batches).await?;
            let stats = wait_for_idle(&workers).await;
            assert_eq!(stats[0].rejected_total, 0);
        }
        servers.abort_all();
        Ok(())
    });
}

// Reserve accounting bytes only. Leave 64 MiB available for the small scan
// so the monitor reports pressure without causing an allocation failure.
fn overloaded_options() -> Result<(
    LakeSoulWorkerOptions,
    datafusion::execution::memory_pool::MemoryReservation,
)> {
    use crate::distributed::{
        MemoryMonitorConfig, MemoryPressureState, MemoryStatusMonitor,
    };
    use datafusion::execution::memory_pool::MemoryConsumer;

    const LIMIT: usize = 512 * 1024 * 1024;
    let pool = ExecutionMemoryArgs {
        memory_limit: LIMIT,
        ..Default::default()
    }
    .create_pool();
    let reservation = MemoryConsumer::new("admission test").register(&pool);
    reservation.try_grow(LIMIT * 7 / 8)?;
    let monitor = MemoryStatusMonitor::new(
        Arc::clone(&pool),
        LIMIT as u64,
        Duration::from_millis(50),
        MemoryMonitorConfig {
            threshold: 0.85,
            pod_memory_limit_bytes: Some(u64::MAX),
            ..Default::default()
        },
    );
    monitor.start()?;
    assert_eq!(
        monitor.latest().memory_state,
        MemoryPressureState::Overloaded
    );
    assert!(!monitor.check_admission_memory());
    Ok((
        LakeSoulWorkerOptions {
            core_args: CoreArgs::default(),
            memory_pool: pool,
            memory_monitor: Some(monitor),
            admission: admission_config(1, 2),
            status_heartbeat_interval: Duration::from_secs(1),
        },
        reservation,
    ))
}

#[test]
fn test_distributed_scan_executes_while_worker_reports_overloaded() {
    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let (table, _) = seed_tables(Arc::clone(&client)).await?;
        let sql = format!("SELECT part, b FROM {table}");
        let (options, pressure) = overloaded_options()?;
        let monitor = Arc::clone(options.memory_monitor.as_ref().unwrap());
        let (urls, workers, mut servers) =
            spawn_workers_with_options(vec![options]).await;
        let factory =
            distributed_factory_sized(Arc::clone(&client), urls, 2, Some(1), false)?;
        let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        assert!(plan.is::<DistributedExec>());
        let batches = tokio::time::timeout(STATE_TIMEOUT, collect(plan, ctx.task_ctx()))
            .await
            .expect("ExecuteTask waited for memory recovery")?;
        let stats = wait_for_idle(&workers).await;
        assert!(
            stats[0].peak_active_tasks > 0,
            "scan did not run on the worker"
        );
        assert_eq!(stats[0].rejected_total, 0);
        assert_eq!(
            monitor.latest().memory_state,
            crate::distributed::MemoryPressureState::Overloaded
        );
        drop(pressure);
        assert_matches_single_node(client, &sql, &batches).await?;
        servers.abort_all();
        Ok(())
    });
}
