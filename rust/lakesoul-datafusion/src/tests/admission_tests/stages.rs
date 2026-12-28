// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end stage admission on two workers sharing the test runtime.

use std::sync::Arc;

use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion_distributed::{
    DistributedExec, DistributedExt, Worker, display_plan_ascii,
};
use lakesoul_metadata::MetaDataClient;

use super::{
    QUERY_TIMEOUT, admission_config, assert_matches_single_node, wait_for_admission,
    wait_for_idle, worker_options,
};
use crate::Result;
use crate::cli::CoreArgs;
use crate::lakesoul_table::LakeSoulTable;
use crate::session::{LakeSoulSessionFactory, LakeSoulSessionOptions};
use crate::tests::distributed_tests::{
    count_merge_nodes, distributed_factory_sized, run_distributed_test, seed_tables,
    spawn_all_reads_gated_workers_with_admission, spawn_workers_with_options,
    worker_stages,
};
use crate::tests::distributed_write_tests::{
    create_append_table, create_pk_table, inserted_rows, piv_batch, remove_table_dir,
    write_plan_shape,
};

const WORKERS: usize = 2;

fn aggregate(table: &str) -> String {
    format!("SELECT part, count(*) AS cnt FROM {table} GROUP BY part ORDER BY part")
}

fn assert_shuffle(plan: &Arc<dyn ExecutionPlan>) {
    let explain = display_plan_ascii(plan.as_ref(), false);
    assert!(explain.contains("NetworkShuffleExec"), "{explain}");
    let stages = worker_stages(plan);
    assert!(
        stages.len() >= 2 && stages.iter().any(|(tasks, _)| *tasks > 1),
        "expected a multi-stage shuffle with parallel worker tasks: {explain}"
    );
}

async fn assert_drained(workers: &[Worker], min_peak: usize, hard: usize) {
    let stats = wait_for_idle(workers).await;
    assert!(
        stats.iter().all(|s| {
            (min_peak..=hard).contains(&s.peak_active_tasks) && s.rejected_total == 0
        }),
        "unexpected worker admission stats: {stats:?}"
    );
}

#[test]
fn static_shuffle_uses_soft_headroom_on_both_workers() {
    run_distributed_test(check_shuffle(false));
}

#[test]
fn dynamic_shuffle_uses_soft_headroom() {
    run_distributed_test(check_shuffle(true));
}

async fn check_shuffle(dynamic: bool) -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (table, _) = seed_tables(Arc::clone(&client)).await?;
    let sql = aggregate(&table);
    let (urls, workers, mut servers) =
        spawn_workers_with_options(worker_options(WORKERS, 1, 2)).await;
    let factory =
        distributed_factory_sized(Arc::clone(&client), urls, WORKERS, Some(1), false)?;
    let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
    if dynamic {
        let state = ctx.state_ref();
        let mut state = state.write();
        state
            .config_mut()
            .set_distributed_dynamic_task_count(true)?;
        state
            .config_mut()
            .set_distributed_dynamic_bytes_per_partition(1)?;
    }
    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    assert!(plan.is::<DistributedExec>());
    if dynamic {
        // The dynamic planner inserts boundaries only during execution.
        assert!(worker_stages(&plan).is_empty());
    } else {
        assert_shuffle(&plan);
    }
    let batches =
        tokio::time::timeout(QUERY_TIMEOUT, collect(Arc::clone(&plan), ctx.task_ctx()))
            .await
            .expect("shuffle stalled at the soft limit")?;
    if dynamic {
        let prepared = display_plan_ascii(plan.as_ref(), false);
        assert!(prepared.contains("NetworkShuffleExec"), "{prepared}");
        // Adaptive stages can overlap on just one worker. Require both to
        // participate and at least one to cross soft without exceeding hard.
        let stats = wait_for_idle(&workers).await;
        assert!(
            stats.iter().all(|s| {
                (1..=2).contains(&s.peak_active_tasks) && s.rejected_total == 0
            }) && stats.iter().any(|s| s.peak_active_tasks == 2),
            "dynamic shuffle did not use soft headroom: {stats:?}\n{prepared}"
        );
    } else {
        assert_drained(&workers, 2, 2).await;
    }
    assert_matches_single_node(client, &sql, &batches).await?;
    servers.abort_all();
    Ok(())
}

#[test]
fn four_multi_stage_queries_queue_and_finish_on_two_workers() {
    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let (table, _) = seed_tables(Arc::clone(&client)).await?;
        let sql = aggregate(&table);
        let (gate, rx) = tokio::sync::watch::channel(false);
        let (urls, _, workers, mut servers) =
            spawn_all_reads_gated_workers_with_admission(
                WORKERS,
                rx,
                admission_config(1, 2),
            )
            .await;
        let factory = distributed_factory_sized(
            Arc::clone(&client),
            urls,
            WORKERS,
            Some(1),
            false,
        )?;
        let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
        let mut queries = tokio::task::JoinSet::new();
        for i in 0..4 {
            let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
            assert_shuffle(&plan);
            queries.spawn(collect(plan, ctx.task_ctx()));
            if i == 0 {
                wait_for_admission(
                    &workers,
                    "first shuffle must occupy both slots",
                    |stats| {
                        stats
                            .iter()
                            .all(|s| s.active_tasks == 2 && s.queued_tasks == 0)
                    },
                )
                .await;
            }
        }
        // Count waiting tasks across the cluster. Placement need not be
        // symmetric, and a query can have more than one waiting task.
        wait_for_admission(
            &workers,
            "younger shuffle tasks waiting behind the oldest",
            |stats| {
                stats
                    .iter()
                    .all(|s| s.active_tasks == 2 && s.rejected_total == 0)
                    && stats.iter().map(|s| s.queued_tasks).sum::<usize>() >= 3
            },
        )
        .await;
        gate.send(true).unwrap();
        let results = tokio::time::timeout(QUERY_TIMEOUT, queries.join_all())
            .await
            .expect("concurrent shuffles failed to drain");
        assert_eq!(results.len(), 4);
        assert_drained(&workers, 2, 2).await;
        for result in results {
            let batches = result?;
            assert_matches_single_node(Arc::clone(&client), &sql, &batches).await?;
        }
        servers.abort_all();
        Ok(())
    });
}

#[test]
fn merge_on_read_releases_slots_after_merging_versions() {
    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let source = create_pk_table(&client, "admission_merge", true).await?;
        let table = LakeSoulTable::for_name(&source.name).await?;
        table
            .execute_upsert(piv_batch(&[(0, 1, 10), (1, 2, 20)]))
            .await?;
        table
            .execute_upsert(piv_batch(&[(0, 1, 11), (1, 2, 22)]))
            .await?;
        let sql = format!("SELECT part, id, v FROM {}", source.name);
        let (urls, workers, mut servers) =
            spawn_workers_with_options(worker_options(WORKERS, 1, 2)).await;
        let factory = distributed_factory_sized(
            Arc::clone(&client),
            urls,
            WORKERS,
            Some(1),
            false,
        )?;
        let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        assert!(
            worker_stages(&plan).iter().any(|(tasks, stage)| {
                *tasks == WORKERS && count_merge_nodes(stage) > 0
            }),
            "expected a distributed merge: {}",
            display_plan_ascii(plan.as_ref(), false)
        );
        let batches = tokio::time::timeout(QUERY_TIMEOUT, collect(plan, ctx.task_ctx()))
            .await
            .expect("merge stalled")?;
        assert_drained(&workers, 1, 2).await;
        assert_matches_single_node(client, &sql, &batches).await?;
        servers.abort_all();
        remove_table_dir(&source);
        Ok(())
    });
}

#[test]
fn distributed_insert_releases_slots_and_commits_all_rows() {
    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let (source, _) = seed_tables(Arc::clone(&client)).await?;
        let dest = create_append_table(&client, "admission_insert", true).await?;
        let select = format!("SELECT part, b FROM {source}");
        let sql = format!("INSERT INTO {} {select}", dest.name);
        let (urls, workers, mut servers) =
            spawn_workers_with_options(worker_options(WORKERS, 1, 2)).await;
        let factory = distributed_factory_sized(
            Arc::clone(&client),
            urls,
            WORKERS,
            Some(1),
            false,
        )?;
        let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let shape = write_plan_shape(&plan);
        assert!(
            shape.head_has_commit && !shape.head_has_write,
            "{}",
            shape.explain
        );
        assert_eq!(shape.write_stage_tasks, vec![WORKERS], "{}", shape.explain);
        let batches = tokio::time::timeout(QUERY_TIMEOUT, collect(plan, ctx.task_ctx()))
            .await
            .expect("distributed write stalled")?;
        assert_drained(&workers, 1, 2).await;
        let single =
            LakeSoulSessionFactory::new(Arc::clone(&client), &CoreArgs::default())?;
        let reader = single.create_session(&LakeSoulSessionOptions::default())?;
        let rows = reader
            .sql(&format!("SELECT part, b FROM {}", dest.name))
            .await?
            .collect()
            .await?;
        assert_eq!(
            inserted_rows(&batches),
            rows.iter().map(|b| b.num_rows() as u64).sum::<u64>()
        );
        assert_matches_single_node(client, &select, &rows).await?;
        servers.abort_all();
        remove_table_dir(&dest);
        Ok(())
    });
}
