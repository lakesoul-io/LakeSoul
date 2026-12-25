// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! A refresh whose output is written by the worker sink and committed by the
//! coordinator.

use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use lakesoul_ivm::config::IvmSessionFactory;
use lakesoul_ivm::{
    IvmRuntime, IvmRuntimeConfig, IvmSqlExecutor, IvmTableOptions, RowView,
    row_mv_schema_for,
};
use std::sync::OnceLock;
use tempfile::tempdir;

/// The crash test sets a process-wide abort switch; keep this binary's tests
/// from observing it while another refresh is running.
fn test_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

#[derive(Clone)]
struct SinkFactory {
    session: SessionConfig,
    runtime: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
}

impl IvmSessionFactory for SinkFactory {
    fn create(&self) -> lakesoul_ivm::Result<SessionContext> {
        let state = SessionStateBuilder::new()
            .with_config(self.session.clone())
            .with_runtime_env(Arc::clone(&self.runtime))
            .with_default_features()
            .with_physical_optimizer_rule(Arc::new(
                lakesoul_ivm::distributed::IvmSinkRule,
            ))
            .build();
        Ok(lakesoul_ivm::runtime::install_keyed_lookup_planner(
            SessionContext::new_with_state(state),
        ))
    }
}

#[test_log::test(tokio::test)]
async fn a_worker_sink_writes_files_and_the_coordinator_commits_them() {
    let _guard = test_lock().lock().await;
    let base = IvmRuntimeConfig::default();
    let factory = SinkFactory {
        session: base.session.clone(),
        runtime: Arc::clone(&base.runtime),
    };
    let runtime =
        IvmRuntime::from_env_with_config(base.with_session_factory(Arc::new(factory)))
            .await
            .unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, false),
    ]));
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_sink_src_{suffix}"),
                format!("file://{}", dir.path().join("src").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_sink_mv_{suffix}"),
                format!("file://{}", dir.path().join("mv").display()),
                row_mv_schema_for(&source.schema, &[]).unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    source
        .append_batch(
            runtime.client(),
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(vec![1, 2, 3])),
                    Arc::new(StringArray::from(vec!["a", "b", "c"])),
                    Arc::new(StringArray::from(vec!["insert", "insert", "insert"])),
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let view = RowView::new(format!("row_sink_{suffix}"), source, mv.clone());
    runtime.refresh_row(&view).await.unwrap();
    let rows = mv
        .read_current(runtime.client())
        .await
        .unwrap()
        .iter()
        .map(|batch| batch.num_rows())
        .sum::<usize>();
    assert_eq!(rows, 3);
}

/// A coordinator crash after the MV commit but before the epoch mark is the
/// pending-window path: the retry must complete the existing epoch without
/// writing the rows again.
#[test_log::test(tokio::test)]
async fn a_pending_epoch_is_completed_without_duplicate_rows() {
    use lakesoul_io::constant::DEFAULT_PARTITION_DESC;

    let _guard = test_lock().lock().await;
    let base = IvmRuntimeConfig::default();
    let factory = SinkFactory {
        session: base.session.clone(),
        runtime: Arc::clone(&base.runtime),
    };
    let runtime =
        IvmRuntime::from_env_with_config(base.with_session_factory(Arc::new(factory)))
            .await
            .unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, false),
    ]));
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_epoch_src_{suffix}"),
                format!("file://{}", dir.path().join("src").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_epoch_mv_{suffix}"),
                format!("file://{}", dir.path().join("mv").display()),
                row_mv_schema_for(&source.schema, &[]).unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    source
        .append_batch(
            runtime.client(),
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(vec![1, 2, 3])),
                    Arc::new(StringArray::from(vec!["a", "b", "c"])),
                    Arc::new(StringArray::from(vec!["insert", "insert", "insert"])),
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let view = RowView::new(format!("row_epoch_{suffix}"), source, mv.clone());
    let epoch = runtime.refresh_row(&view).await.unwrap().unwrap();
    let generation = runtime
        .metadata()
        .view_generation(&view.view_id)
        .await
        .unwrap();
    let record = runtime
        .metadata()
        .list_committed_epochs(&view.view_id, generation)
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.epoch == epoch)
        .unwrap();
    // Rewind the source cursor and flip the epoch back to pending, as a crash
    // between the MV commit and the epoch mark would leave it.
    runtime
        .metadata()
        .upsert_cursor(
            &view.view_id,
            &view.source.table_id,
            DEFAULT_PARTITION_DESC,
            -1,
            0,
        )
        .await
        .unwrap();
    runtime
        .metadata()
        .set_epoch_pending(&view.view_id, record.generation, record.epoch)
        .await
        .unwrap();
    let replayed = runtime.refresh_row(&view).await.unwrap();
    assert_eq!(replayed, Some(epoch));
    assert_eq!(
        mv.read_current(runtime.client())
            .await
            .unwrap()
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        3,
        "completing the pending epoch must not duplicate rows"
    );
    assert_eq!(
        runtime
            .metadata()
            .list_committed_epochs(&view.view_id, generation)
            .await
            .unwrap()
            .len(),
        1
    );
}

/// A coordinator crash after the staged-file plan is persisted but before the
/// target commit must resume that commit on the next attempt, without running
/// the refresh or duplicating rows.
#[test_log::test(tokio::test)]
async fn a_coordinator_crash_after_the_commit_plan_resumes_the_target_commit() {
    let _guard = test_lock().lock().await;
    let base = IvmRuntimeConfig::default();
    let factory = SinkFactory {
        session: base.session.clone(),
        runtime: Arc::clone(&base.runtime),
    };
    let runtime =
        IvmRuntime::from_env_with_config(base.with_session_factory(Arc::new(factory)))
            .await
            .unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, false),
    ]));
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_crash_src_{suffix}"),
                format!("file://{}", dir.path().join("src").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_crash_mv_{suffix}"),
                format!("file://{}", dir.path().join("mv").display()),
                row_mv_schema_for(&source.schema, &[]).unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    source
        .append_batch(
            runtime.client(),
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![1, 2, 3])),
                    Arc::new(StringArray::from(vec!["a", "b", "c"])),
                    Arc::new(StringArray::from(vec!["insert", "insert", "insert"])),
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let context = SessionContext::new();
    context
        .register_table(
            source.table_name.as_str(),
            Arc::new(runtime.table_provider(&source)),
        )
        .unwrap();
    context
        .register_table(
            mv.table_name.as_str(),
            Arc::new(runtime.table_provider(&mv)),
        )
        .unwrap();
    let sql = format!(
        "INSERT INTO {} SELECT * FROM {}",
        mv.table_name, source.table_name
    );
    let executor =
        IvmSqlExecutor::with_shared_runtime(Arc::new(runtime)).with_session(context);
    // Bootstrap the view first; the abort switch applies to the incremental
    // window, which is the one that stages a target write.
    executor.execute(&sql).await.unwrap();
    assert_eq!(
        mv.read_current(executor.runtime().client())
            .await
            .unwrap()
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        3
    );
    source
        .append_batch(
            executor.runtime().client(),
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(vec![4])),
                    Arc::new(StringArray::from(vec!["d"])),
                    Arc::new(StringArray::from(vec!["insert"])),
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    // SAFETY: the test lock serializes the process-wide switch.
    unsafe { std::env::set_var("LAKESOUL_IVM_TEST_ABORT_AFTER_COMMIT_PLAN", "1") };
    let error = executor.execute(&sql).await.unwrap_err();
    // SAFETY: see above; no other refresh is running while the lock is held.
    unsafe { std::env::remove_var("LAKESOUL_IVM_TEST_ABORT_AFTER_COMMIT_PLAN") };
    assert!(
        error.to_string().contains("after commit plan"),
        "unexpected error: {error}"
    );
    assert_eq!(
        mv.read_current(executor.runtime().client())
            .await
            .unwrap()
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        3,
        "the aborted coordinator must not publish the incremental row"
    );
    let replayed = executor.execute(&sql).await.unwrap();
    assert!(replayed.epoch.is_some());
    assert_eq!(
        mv.read_current(executor.runtime().client())
            .await
            .unwrap()
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        4,
        "the pending plan must commit exactly the staged target files"
    );
}

/// Kill the coordinator task (not just return an error) after it persisted the
/// commit plan.  The next attempt must resume the staged target commit.
#[test_log::test(tokio::test)]
async fn a_killed_coordinator_task_resumes_the_persisted_commit_plan() {
    let _guard = test_lock().lock().await;
    let base = IvmRuntimeConfig::default();
    let factory = SinkFactory {
        session: base.session.clone(),
        runtime: Arc::clone(&base.runtime),
    };
    let runtime =
        IvmRuntime::from_env_with_config(base.with_session_factory(Arc::new(factory)))
            .await
            .unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, false),
    ]));
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_kill_src_{suffix}"),
                format!("file://{}", dir.path().join("src").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_kill_mv_{suffix}"),
                format!("file://{}", dir.path().join("mv").display()),
                row_mv_schema_for(&source.schema, &[]).unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    source
        .append_batch(
            runtime.client(),
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![1, 2, 3])),
                    Arc::new(StringArray::from(vec!["a", "b", "c"])),
                    Arc::new(StringArray::from(vec!["insert", "insert", "insert"])),
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let context = SessionContext::new();
    context
        .register_table(
            source.table_name.as_str(),
            Arc::new(runtime.table_provider(&source)),
        )
        .unwrap();
    context
        .register_table(
            mv.table_name.as_str(),
            Arc::new(runtime.table_provider(&mv)),
        )
        .unwrap();
    let sql = format!(
        "INSERT INTO {} SELECT * FROM {}",
        mv.table_name, source.table_name
    );
    let executor =
        IvmSqlExecutor::with_shared_runtime(Arc::new(runtime)).with_session(context);
    executor.execute(&sql).await.unwrap();
    source
        .append_batch(
            executor.runtime().client(),
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(vec![4])),
                    Arc::new(StringArray::from(vec!["d"])),
                    Arc::new(StringArray::from(vec!["insert"])),
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();

    // SAFETY: the test lock serializes the process-wide switch.
    unsafe { std::env::set_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_COMMIT_PLAN", "1") };
    let executor = Arc::new(executor);
    let sql_for_task = sql.clone();
    let task_executor = Arc::clone(&executor);
    let handle = tokio::spawn(async move { task_executor.execute(&sql_for_task).await });
    let view_id = mv.table_id.clone();
    let generation = executor
        .runtime()
        .metadata()
        .view_generation(&view_id)
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let pending = executor
            .runtime()
            .metadata()
            .list_pending_epochs(&view_id, generation)
            .await
            .unwrap();
        if pending.iter().any(|record| !record.commit_plan.is_empty()) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the refresh never persisted a commit plan"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        mv.read_current(executor.runtime().client())
            .await
            .unwrap()
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        3,
        "the paused task must not have committed the incremental row"
    );
    handle.abort();
    let _ = handle.await;
    // SAFETY: the paused task is gone and the lock keeps other tests out.
    unsafe { std::env::remove_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_COMMIT_PLAN") };
    executor.execute(&sql).await.unwrap();
    assert_eq!(
        mv.read_current(executor.runtime().client())
            .await
            .unwrap()
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        4,
        "the persisted plan must commit the row after the task kill"
    );
}

/// A stateful view persists its auxiliary state before the target.  A crash
/// after the plan recorded the target commit (but before publishing it) must
/// resume the target commit, keeping the state the same attempt already
/// committed, instead of rebuilding the view.
#[test_log::test(tokio::test)]
async fn a_stateful_view_resumes_its_commit_plan_without_a_rebuild() {
    use lakesoul_ivm::{MinMaxKind, StateRole, min_max_mv_schema_for};

    let _guard = test_lock().lock().await;
    let base = IvmRuntimeConfig::default();
    let factory = SinkFactory {
        session: base.session.clone(),
        runtime: Arc::clone(&base.runtime),
    };
    let runtime =
        IvmRuntime::from_env_with_config(base.with_session_factory(Arc::new(factory)))
            .await
            .unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_mm_src_{suffix}"),
                format!("file://{}", dir.path().join("src").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_mm_mv_{suffix}"),
                format!("file://{}", dir.path().join("mv").display()),
                min_max_mv_schema_for(
                    &source.schema,
                    &["k".to_string()],
                    "v",
                    MinMaxKind::Min,
                )
                .unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    source
        .append_batch(
            runtime.client(),
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![1, 2])),
                    Arc::new(Int64Array::from(vec![10, 20])),
                    Arc::new(StringArray::from(vec!["insert", "insert"])),
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let context = SessionContext::new();
    context
        .register_table(
            source.table_name.as_str(),
            Arc::new(runtime.table_provider(&source)),
        )
        .unwrap();
    context
        .register_table(
            mv.table_name.as_str(),
            Arc::new(runtime.table_provider(&mv)),
        )
        .unwrap();
    let sql = format!(
        "INSERT INTO {} SELECT k, MIN(v) FROM {} GROUP BY k",
        mv.table_name, source.table_name
    );
    let executor =
        IvmSqlExecutor::with_shared_runtime(Arc::new(runtime)).with_session(context);
    // Bootstrap first: the abort switch only applies to the incremental
    // window, which writes state and target through the commit plan.
    let bootstrap = executor.execute(&sql).await.unwrap();
    assert_eq!(bootstrap.epoch, Some(1));
    source
        .append_batch(
            executor.runtime().client(),
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(vec![1])),
                    Arc::new(Int64Array::from(vec![5])),
                    Arc::new(StringArray::from(vec!["insert"])),
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    // SAFETY: the test lock serializes the process-wide switch.
    unsafe { std::env::set_var("LAKESOUL_IVM_TEST_ABORT_AFTER_COMMIT_PLAN", "1") };
    let error = executor.execute(&sql).await.unwrap_err();
    // SAFETY: no other refresh runs while the lock is held.
    unsafe { std::env::remove_var("LAKESOUL_IVM_TEST_ABORT_AFTER_COMMIT_PLAN") };
    assert!(
        error.to_string().contains("after commit plan"),
        "unexpected error: {error}"
    );
    let rows_after_abort = mv
        .read_current(executor.runtime().client())
        .await
        .unwrap()
        .iter()
        .map(|batch| batch.num_rows())
        .sum::<usize>();
    assert_eq!(
        rows_after_abort, 2,
        "the aborted target commit must not publish the incremental min update"
    );
    let view_id = mv.table_id.clone();
    let generation = executor
        .runtime()
        .metadata()
        .view_generation(&view_id)
        .await
        .unwrap();
    let pending = executor
        .runtime()
        .metadata()
        .list_pending_epochs(&view_id, generation)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert!(
        pending[0].commit_plan.complete,
        "the target plan entry must mark the plan complete"
    );
    assert_eq!(
        pending[0].commit_plan.entries.len(),
        2,
        "the state write and the target write must both be journaled"
    );
    let replayed = executor.execute(&sql).await.unwrap();
    assert_eq!(replayed.epoch, Some(pending[0].epoch));
    let mut mins = std::collections::HashMap::new();
    for batch in mv.read_current(executor.runtime().client()).await.unwrap() {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            mins.insert(keys.value(row), values.value(row));
        }
    }
    assert_eq!(
        mins,
        std::collections::HashMap::from([(1, 5), (2, 20)]),
        "the plan must publish exactly the staged target files"
    );
    let states = executor
        .runtime()
        .metadata()
        .list_states(&view_id)
        .await
        .unwrap();
    let state_info = states
        .iter()
        .find(|state| state.role == StateRole::State)
        .expect("the value-count state must be registered");
    let state = executor
        .runtime()
        .open_table_by_id(&state_info.table_id)
        .await
        .unwrap();
    let state_rows = state
        .read_current(executor.runtime().client())
        .await
        .unwrap()
        .iter()
        .map(|batch| batch.num_rows())
        .sum::<usize>();
    assert!(
        state_rows >= 2,
        "the state written by the first attempt must stay, got {state_rows}"
    );
    let replay = executor.execute(&sql).await.unwrap();
    assert_eq!(
        replay.epoch, None,
        "a replay without new source files must not open a window"
    );
}

/// A crash after an auxiliary state write but before the refresh finished
/// leaves an incomplete plan.  Recovery must publish the staged files, replay
/// the window, and produce the affected join rows exactly once.
#[test_log::test(tokio::test)]
async fn an_incomplete_state_plan_replays_without_duplicate_state() {
    use lakesoul_ivm::{
        JoinView, ViewSpec, keyed_join_output_primary_keys, keyed_join_view_schema_for,
    };

    let _guard = test_lock().lock().await;
    let base = IvmRuntimeConfig::default();
    let factory = SinkFactory {
        session: base.session.clone(),
        runtime: Arc::clone(&base.runtime),
    };
    let runtime = Arc::new(
        IvmRuntime::from_env_with_config(base.with_session_factory(Arc::new(factory)))
            .await
            .unwrap(),
    );
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let left = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_partial_left_{suffix}"),
                format!("file://{}", dir.path().join("left").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_bucket_columns(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let right = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_partial_right_{suffix}"),
                format!("file://{}", dir.path().join("right").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_bucket_columns(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let output = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_partial_out_{suffix}"),
                format!("file://{}", dir.path().join("out").display()),
                keyed_join_view_schema_for(
                    &left.schema,
                    &right.schema,
                    &["k".to_string()],
                    &["k".to_string()],
                    &["k".to_string()],
                    "v",
                    "v",
                )
                .unwrap(),
            )
            .with_primary_keys(keyed_join_output_primary_keys(
                &["k".to_string()],
                &["k".to_string()],
            )),
        )
        .await
        .unwrap();
    let view = JoinView::new(
        format!("ivm_partial_join_{suffix}"),
        left.clone(),
        right.clone(),
        output.clone(),
        "k",
        "v",
        "v",
    );
    runtime.register_join_view(&view).await.unwrap();
    let spec: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&view.view_id)
            .await
            .unwrap()
            .expect("the join view spec must be persisted"),
    )
    .unwrap();
    let batch = |rows: &[(i64, i64)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    left.append_batch(runtime.client(), batch(&[(1, 10), (2, 20)]))
        .await
        .unwrap();
    right
        .append_batch(runtime.client(), batch(&[(1, 100), (2, 200)]))
        .await
        .unwrap();
    runtime.refresh_spec(&spec).await.unwrap().unwrap();

    left.append_batch(runtime.client(), batch(&[(3, 30)]))
        .await
        .unwrap();
    right
        .append_batch(runtime.client(), batch(&[(3, 300)]))
        .await
        .unwrap();
    // SAFETY: the test lock serializes the process-wide switch.
    unsafe { std::env::set_var("LAKESOUL_IVM_TEST_ABORT_AFTER_STATE_COMMIT", "1") };
    let error = runtime.refresh_spec(&spec).await.unwrap_err();
    // SAFETY: no other refresh runs while the lock is held.
    unsafe { std::env::remove_var("LAKESOUL_IVM_TEST_ABORT_AFTER_STATE_COMMIT") };
    assert!(
        error.to_string().contains("after state commit"),
        "unexpected error: {error}"
    );
    let generation = runtime
        .metadata()
        .view_generation(&view.view_id)
        .await
        .unwrap();
    let pending = runtime
        .metadata()
        .list_pending_epochs(&view.view_id, generation)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert!(
        !pending[0].commit_plan.complete,
        "a crash before the target must leave the plan incomplete"
    );
    assert!(
        !pending[0].commit_plan.is_empty(),
        "the committed state write must be journaled"
    );
    assert!(
        pending[0]
            .commit_plan
            .entries
            .iter()
            .all(|entry| entry.table_id != output.table_id),
        "the target must not have been committed"
    );

    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    let mut rows = std::collections::BTreeMap::new();
    for batch in output.read_current(runtime.client()).await.unwrap().iter() {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let left_values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let right_values = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            assert!(
                rows.insert(
                    keys.value(row),
                    (left_values.value(row), right_values.value(row))
                )
                .is_none(),
                "key {} was emitted more than once",
                keys.value(row)
            );
        }
    }
    assert_eq!(
        rows,
        std::collections::BTreeMap::from([
            (1, (10, 100)),
            (2, (20, 200)),
            (3, (30, 300))
        ])
    );

    // A crash between the state plan checkpoint and the state commit must
    // publish the staged files on recovery, then replay the window.
    left.append_batch(runtime.client(), batch(&[(4, 40)]))
        .await
        .unwrap();
    right
        .append_batch(runtime.client(), batch(&[(4, 400)]))
        .await
        .unwrap();
    // SAFETY: the test lock serializes the process-wide switch.
    unsafe { std::env::set_var("LAKESOUL_IVM_TEST_ABORT_BEFORE_STATE_COMMIT", "1") };
    let error = runtime.refresh_spec(&spec).await.unwrap_err();
    // SAFETY: no other refresh runs while the lock is held.
    unsafe { std::env::remove_var("LAKESOUL_IVM_TEST_ABORT_BEFORE_STATE_COMMIT") };
    assert!(
        error.to_string().contains("before state commit"),
        "unexpected error: {error}"
    );
    let pending = runtime
        .metadata()
        .list_pending_epochs(&view.view_id, generation)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert!(
        !pending[0].commit_plan.complete,
        "a crash before the target must leave the plan incomplete"
    );
    assert!(
        pending[0]
            .commit_plan
            .entries
            .iter()
            .any(|entry| !entry.committed),
        "the staged state files must be journaled as uncommitted"
    );
    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    let mut rows = std::collections::BTreeMap::new();
    for batch in output.read_current(runtime.client()).await.unwrap().iter() {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let left_values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let right_values = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            assert!(
                rows.insert(
                    keys.value(row),
                    (left_values.value(row), right_values.value(row))
                )
                .is_none(),
                "key {} was emitted more than once",
                keys.value(row)
            );
        }
    }
    assert_eq!(
        rows,
        std::collections::BTreeMap::from([
            (1, (10, 100)),
            (2, (20, 200)),
            (3, (30, 300)),
            (4, (40, 400))
        ])
    );

    // A committed join MV with a missing state checkpoint must rebuild its
    // side/pair state by replaying the window with the target suppressed.
    left.append_batch(runtime.client(), batch(&[(5, 50)]))
        .await
        .unwrap();
    right
        .append_batch(runtime.client(), batch(&[(5, 500)]))
        .await
        .unwrap();
    let marker = dir.path().join("join-target-committed");
    // SAFETY: the test lock serializes the process-wide switches.
    unsafe {
        std::env::set_var("LAKESOUL_IVM_TEST_SKIP_STATE_CHECKPOINT", "1");
        std::env::set_var("LAKESOUL_IVM_TEST_SKIP_PLAN_COMPLETE", "1");
        std::env::set_var("LAKESOUL_IVM_TEST_TARGET_COMMIT_MARKER", &marker);
        std::env::set_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_TARGET_COMMIT", "1");
    }
    let handle = {
        let runtime = Arc::clone(&runtime);
        let spec = spec.clone();
        tokio::spawn(async move { runtime.refresh_spec(&spec).await })
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while !marker.exists() {
        assert!(
            !handle.is_finished(),
            "the join refresh finished before the target-commit hook"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "the join refresh never reached the target-commit hook"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    handle.abort();
    let _ = handle.await;
    // SAFETY: the paused task is gone and the lock keeps other tests out.
    unsafe {
        std::env::remove_var("LAKESOUL_IVM_TEST_SKIP_STATE_CHECKPOINT");
        std::env::remove_var("LAKESOUL_IVM_TEST_SKIP_PLAN_COMPLETE");
        std::env::remove_var("LAKESOUL_IVM_TEST_TARGET_COMMIT_MARKER");
        std::env::remove_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_TARGET_COMMIT");
    }
    let pending = runtime
        .metadata()
        .list_pending_epochs(&view.view_id, generation)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert!(
        pending[0].state_versions.is_empty(),
        "the join attempt must not have checkpointed the state versions"
    );
    assert!(
        !pending[0].commit_plan.complete,
        "the join attempt must leave the plan incomplete"
    );
    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    let mut rows = std::collections::BTreeMap::new();
    for batch in output.read_current(runtime.client()).await.unwrap().iter() {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let left_values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let right_values = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            assert!(
                rows.insert(
                    keys.value(row),
                    (left_values.value(row), right_values.value(row))
                )
                .is_none(),
                "join key {} was emitted more than once",
                keys.value(row)
            );
        }
    }
    assert_eq!(
        rows,
        std::collections::BTreeMap::from([
            (1, (10, 100)),
            (2, (20, 200)),
            (3, (30, 300)),
            (4, (40, 400)),
            (5, (50, 500))
        ])
    );
    assert!(
        runtime.refresh_spec(&spec).await.unwrap().is_none(),
        "a replay without new source files must not open a window"
    );
}

/// A pending epoch whose MV is committed but whose state checkpoint was lost
/// must rebuild the auxiliary state by replaying the window with the target
/// commit suppressed, not by rebuilding the whole view.
#[test_log::test(tokio::test)]
async fn a_committed_mv_with_a_missing_state_checkpoint_replays_state_only() {
    use lakesoul_ivm::{
        IVM_ROW_KINDS_COLUMN, IVM_VALUE_COLUMN, IVM_VALUE_COUNT_COLUMN, MinMaxKind,
        StateRole, ViewSpec, min_max_mv_schema_for,
    };

    let _guard = test_lock().lock().await;
    let base = IvmRuntimeConfig::default();
    let factory = SinkFactory {
        session: base.session.clone(),
        runtime: Arc::clone(&base.runtime),
    };
    let runtime = Arc::new(
        IvmRuntime::from_env_with_config(base.with_session_factory(Arc::new(factory)))
            .await
            .unwrap(),
    );
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_replay_src_{suffix}"),
                format!("file://{}", dir.path().join("src").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_replay_mv_{suffix}"),
                format!("file://{}", dir.path().join("mv").display()),
                min_max_mv_schema_for(
                    &source.schema,
                    &["k".to_string()],
                    "v",
                    MinMaxKind::Min,
                )
                .unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let batch = |rows: &[(i64, i64)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(vec!["insert"; rows.len()])),
            ],
        )
        .unwrap()
    };
    source
        .append_batch(runtime.client(), batch(&[(1, 10), (2, 20)]))
        .await
        .unwrap();
    let context = SessionContext::new();
    context
        .register_table(
            source.table_name.as_str(),
            Arc::new(runtime.table_provider(&source)),
        )
        .unwrap();
    context
        .register_table(
            mv.table_name.as_str(),
            Arc::new(runtime.table_provider(&mv)),
        )
        .unwrap();
    let sql = format!(
        "INSERT INTO {} SELECT k, MIN(v) FROM {} GROUP BY k",
        mv.table_name, source.table_name
    );
    let executor =
        IvmSqlExecutor::with_shared_runtime(Arc::clone(&runtime)).with_session(context);
    executor.execute(&sql).await.unwrap();
    let view_id = mv.table_id.clone();
    let spec: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&view_id)
            .await
            .unwrap()
            .expect("the min/max view spec must be persisted"),
    )
    .unwrap();

    source
        .append_batch(runtime.client(), batch(&[(1, 5)]))
        .await
        .unwrap();
    let marker = dir.path().join("replay-target-committed");
    // SAFETY: the test lock serializes the process-wide switches.
    unsafe {
        std::env::set_var("LAKESOUL_IVM_TEST_SKIP_STATE_CHECKPOINT", "1");
        std::env::set_var("LAKESOUL_IVM_TEST_SKIP_PLAN_COMPLETE", "1");
        std::env::set_var("LAKESOUL_IVM_TEST_TARGET_COMMIT_MARKER", &marker);
        std::env::set_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_TARGET_COMMIT", "1");
    }
    let handle = {
        let runtime = Arc::clone(&runtime);
        let spec = spec.clone();
        tokio::spawn(async move { runtime.refresh_spec(&spec).await })
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while !marker.exists() {
        if handle.is_finished() {
            let result = handle.await;
            panic!("the refresh finished before the target-commit hook: {result:?}");
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the refresh never reached the target-commit hook"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    handle.abort();
    let _ = handle.await;
    // SAFETY: the paused task is gone and the lock keeps other tests out.
    unsafe {
        std::env::remove_var("LAKESOUL_IVM_TEST_SKIP_STATE_CHECKPOINT");
        std::env::remove_var("LAKESOUL_IVM_TEST_SKIP_PLAN_COMPLETE");
        std::env::remove_var("LAKESOUL_IVM_TEST_TARGET_COMMIT_MARKER");
        std::env::remove_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_TARGET_COMMIT");
    }
    let generation = runtime.metadata().view_generation(&view_id).await.unwrap();
    let pending = runtime
        .metadata()
        .list_pending_epochs(&view_id, generation)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert!(
        pending[0].state_versions.is_empty(),
        "the first attempt must not have checkpointed the state versions"
    );
    assert!(
        !pending[0].commit_plan.complete,
        "the first attempt must leave the plan incomplete"
    );

    let epoch = runtime.refresh_spec(&spec).await.unwrap().unwrap();
    assert_eq!(epoch, pending[0].epoch);
    let mut mins = std::collections::BTreeMap::new();
    for batch in mv.read_current(runtime.client()).await.unwrap().iter() {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            assert!(
                mins.insert(keys.value(row), values.value(row)).is_none(),
                "the state-only replay must not duplicate MV rows"
            );
        }
    }
    assert_eq!(mins, std::collections::BTreeMap::from([(1, 5), (2, 20)]));
    let states = runtime.metadata().list_states(&view_id).await.unwrap();
    let state_info = states
        .iter()
        .find(|state| state.role == StateRole::State)
        .expect("the value-count state must be registered");
    let state = runtime
        .open_table_by_id(&state_info.table_id)
        .await
        .unwrap();
    let schema = state.schema.clone();
    let key_index = schema.index_of("k").unwrap();
    let value_index = schema.index_of(IVM_VALUE_COLUMN).unwrap();
    let count_index = schema.index_of(IVM_VALUE_COUNT_COLUMN).unwrap();
    let kind_index = schema.index_of(IVM_ROW_KINDS_COLUMN).unwrap();
    let mut active = std::collections::BTreeMap::new();
    for batch in state.read_current(runtime.client()).await.unwrap().iter() {
        let keys = batch
            .column(key_index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let values = batch
            .column(value_index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let counts = batch
            .column(count_index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let kinds = batch
            .column(kind_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            if kinds.value(row) == "insert" {
                active.insert((keys.value(row), values.value(row)), counts.value(row));
            }
        }
    }
    assert_eq!(
        active,
        std::collections::BTreeMap::from([((1, 5), 1), ((2, 20), 1)])
    );

    // The repaired state must still drive a later minimum update.
    source
        .append_batch(runtime.client(), batch(&[(2, 15)]))
        .await
        .unwrap();
    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    let mut mins = std::collections::BTreeMap::new();
    for batch in mv.read_current(runtime.client()).await.unwrap().iter() {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            mins.insert(keys.value(row), values.value(row));
        }
    }
    assert_eq!(mins, std::collections::BTreeMap::from([(1, 5), (2, 15)]));
}

/// A multi-aggregate SUM view keeps its measures in a value state that is
/// updated by `old_measure + delta`.  Replaying an already-applied window
/// would add the delta twice, so the recovery gate must fall back to a
/// rebuild until the measure merge is made epoch-aware.
#[test_log::test(tokio::test)]
async fn a_multi_agg_value_state_replay_does_not_double_its_measure() {
    use lakesoul_ivm::{
        IVM_GROUP_ROW_COLUMN, MultiAggView, ViewSpec, multi_agg_mv_schema_for,
        multi_agg_state_schema_for,
    };

    let _guard = test_lock().lock().await;
    let runtime = Arc::new(IvmRuntime::from_env().await.unwrap());
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("x", DataType::Int64, false),
    ]));
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_ma_src_{suffix}"),
                format!("file://{}", dir.path().join("src").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_bucket_columns(vec!["id".to_string()]),
        )
        .await
        .unwrap();
    let group_keys = vec!["k".to_string()];
    let aggregates = vec![
        ("SUM(v)".to_string(), "v_sum".to_string(), DataType::Int64),
        ("SUM(x)".to_string(), "w_sum".to_string(), DataType::Int64),
    ];
    let aggregate_columns = vec![
        ("v_sum".to_string(), DataType::Int64),
        ("w_sum".to_string(), DataType::Int64),
    ];
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_ma_mv_{suffix}"),
                format!("file://{}", dir.path().join("mv").display()),
                multi_agg_mv_schema_for(
                    &source.schema,
                    &group_keys,
                    &[],
                    &aggregate_columns,
                )
                .unwrap(),
            )
            .with_primary_keys(group_keys.clone())
            .with_bucket_columns(group_keys.clone()),
        )
        .await
        .unwrap();
    let state = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_ma_state_{suffix}"),
                format!("file://{}", dir.path().join("state").display()),
                multi_agg_state_schema_for(
                    &source.schema,
                    &group_keys,
                    &aggregate_columns,
                )
                .unwrap(),
            )
            .with_primary_keys(vec![IVM_GROUP_ROW_COLUMN.to_string()])
            .with_bucket_columns(vec![IVM_GROUP_ROW_COLUMN.to_string()]),
        )
        .await
        .unwrap();
    let view = MultiAggView::new(
        format!("ivm_ma_view_{suffix}"),
        source.clone(),
        mv.clone(),
        group_keys,
        aggregates,
    )
    .with_state(state);
    runtime.register_multi_agg_view(&view).await.unwrap();
    let spec: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&view.view_id)
            .await
            .unwrap()
            .expect("the multi-agg spec must be persisted"),
    )
    .unwrap();
    let batch = |rows: &[(i64, i64, i64, i64)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|(id, _, _, _)| *id).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|(_, k, _, _)| *k).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|(_, _, v, _)| *v).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|(_, _, _, x)| *x).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    source
        .append_batch(
            runtime.client(),
            batch(&[(1, 1, 10, 100), (2, 1, 20, 200), (3, 2, 30, 300)]),
        )
        .await
        .unwrap();
    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    assert_eq!(
        multi_agg_values(&runtime, &mv).await,
        std::collections::BTreeMap::from([(1, (30, 300)), (2, (30, 300))])
    );

    // Update id=1: k=1 changes from (10, 100) to (15, 150).
    source
        .append_batch(runtime.client(), batch(&[(1, 1, 15, 150)]))
        .await
        .unwrap();
    let marker = dir.path().join("multi-agg-target-committed");
    // SAFETY: the test lock serializes the process-wide switches.
    unsafe {
        std::env::set_var("LAKESOUL_IVM_TEST_SKIP_STATE_CHECKPOINT", "1");
        std::env::set_var("LAKESOUL_IVM_TEST_SKIP_PLAN_COMPLETE", "1");
        std::env::set_var("LAKESOUL_IVM_TEST_TARGET_COMMIT_MARKER", &marker);
        std::env::set_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_TARGET_COMMIT", "1");
    }
    let handle = {
        let runtime = Arc::clone(&runtime);
        let spec = spec.clone();
        tokio::spawn(async move { runtime.refresh_spec(&spec).await })
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while !marker.exists() {
        assert!(
            !handle.is_finished(),
            "the refresh finished before the target-commit hook"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "the refresh never reached the target-commit hook"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    handle.abort();
    let _ = handle.await;
    // SAFETY: the paused task is gone and the lock keeps other tests out.
    unsafe {
        std::env::remove_var("LAKESOUL_IVM_TEST_SKIP_STATE_CHECKPOINT");
        std::env::remove_var("LAKESOUL_IVM_TEST_SKIP_PLAN_COMPLETE");
        std::env::remove_var("LAKESOUL_IVM_TEST_TARGET_COMMIT_MARKER");
        std::env::remove_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_TARGET_COMMIT");
    }
    let generation = runtime
        .metadata()
        .view_generation(&view.view_id)
        .await
        .unwrap();
    let pending = runtime
        .metadata()
        .list_pending_epochs(&view.view_id, generation)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert!(
        pending[0].state_versions.is_empty(),
        "the first attempt must not have checkpointed the state versions"
    );
    let target_files = mv.current_files(runtime.client()).await.unwrap().len();

    // The value state is updated by old_measure + delta.  The epoch guard in
    // IvmStateMergeExec must keep the already-written state row, so the
    // replay resolves the epoch without adding the delta twice.
    let replayed = runtime
        .refresh_spec(&spec)
        .await
        .expect("the multi-agg value state must replay");
    assert!(
        replayed.is_some(),
        "the pending epoch must be resolved by the replay"
    );
    assert_eq!(
        mv.current_files(runtime.client()).await.unwrap().len(),
        target_files,
        "the state-only replay must not publish target files"
    );
    assert_eq!(
        multi_agg_values(&runtime, &mv).await,
        std::collections::BTreeMap::from([(1, (35, 350)), (2, (30, 300))]),
        "the measure delta must not be applied twice"
    );

    // The recovered state must still drive a later incremental window.
    source
        .append_batch(runtime.client(), batch(&[(2, 1, 25, 250)]))
        .await
        .unwrap();
    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    assert_eq!(
        multi_agg_values(&runtime, &mv).await,
        std::collections::BTreeMap::from([(1, (40, 400)), (2, (30, 300))])
    );
}

async fn multi_agg_values(
    runtime: &IvmRuntime,
    mv: &lakesoul_ivm::IvmTable,
) -> std::collections::BTreeMap<i64, (i64, i64)> {
    use lakesoul_ivm::IVM_ROW_KINDS_COLUMN;
    let mut values = std::collections::BTreeMap::new();
    for batch in mv.read_current(runtime.client()).await.unwrap().iter() {
        let schema = batch.schema();
        let key_index = schema.index_of("k").unwrap();
        let v_index = schema.index_of("v_sum").unwrap();
        let w_index = schema.index_of("w_sum").unwrap();
        let kind_index = schema.index_of(IVM_ROW_KINDS_COLUMN).unwrap();
        let keys = batch
            .column(key_index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vs = batch
            .column(v_index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let ws = batch
            .column(w_index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let kinds = batch
            .column(kind_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            if kinds.value(row) == "insert" {
                assert!(
                    values
                        .insert(keys.value(row), (vs.value(row), ws.value(row)))
                        .is_none(),
                    "key {} was emitted more than once",
                    keys.value(row)
                );
            }
        }
    }
    values
}

/// A pending epoch pins the source window.  Source commits that arrive while
/// the epoch is pending must be applied by a later window, not folded into
/// the recovery and applied twice.
#[test_log::test(tokio::test)]
async fn a_pending_window_does_not_absorb_later_source_commits() {
    use lakesoul_ivm::{RowView, ViewSpec, row_mv_schema_for};

    let _guard = test_lock().lock().await;
    let runtime = Arc::new(IvmRuntime::from_env().await.unwrap());
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
    ]));
    let source = runtime
        .create_table(IvmTableOptions::new(
            format!("ivm_barrier_src_{suffix}"),
            format!("file://{}", dir.path().join("src").display()),
            schema.clone(),
        ))
        .await
        .unwrap();
    let mv = runtime
        .create_table(IvmTableOptions::new(
            format!("ivm_barrier_mv_{suffix}"),
            format!("file://{}", dir.path().join("mv").display()),
            row_mv_schema_for(&source.schema, &[]).unwrap(),
        ))
        .await
        .unwrap();
    let view = RowView::new(
        format!("ivm_barrier_row_{suffix}"),
        source.clone(),
        mv.clone(),
    );
    runtime.register_row_view(&view).await.unwrap();
    let spec: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&view.view_id)
            .await
            .unwrap()
            .expect("the row view spec must be persisted"),
    )
    .unwrap();
    let batch = |rows: &[(i64, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    source
        .append_batch(runtime.client(), batch(&[(1, "a")]))
        .await
        .unwrap();
    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    assert_eq!(row_values(&runtime, &mv).await, vec!["a"]);

    source
        .append_batch(runtime.client(), batch(&[(2, "b")]))
        .await
        .unwrap();
    let marker = dir.path().join("barrier-target-committed");
    // SAFETY: the test lock serializes the process-wide switch.
    unsafe {
        std::env::set_var("LAKESOUL_IVM_TEST_TARGET_COMMIT_MARKER", &marker);
        std::env::set_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_TARGET_COMMIT", "1");
    }
    let handle = {
        let runtime = Arc::clone(&runtime);
        let spec = spec.clone();
        tokio::spawn(async move { runtime.refresh_spec(&spec).await })
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while !marker.exists() {
        assert!(
            !handle.is_finished(),
            "the refresh finished before the target-commit hook"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "the refresh never reached the target-commit hook"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    handle.abort();
    let _ = handle.await;
    // SAFETY: the paused task is gone and the lock keeps other tests out.
    unsafe {
        std::env::remove_var("LAKESOUL_IVM_TEST_TARGET_COMMIT_MARKER");
        std::env::remove_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_TARGET_COMMIT");
    }
    let generation = runtime
        .metadata()
        .view_generation(&view.view_id)
        .await
        .unwrap();
    let pending = runtime
        .metadata()
        .list_pending_epochs(&view.view_id, generation)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert!(
        pending[0].commit_plan.complete,
        "the target commit must have completed the plan"
    );

    // W2 arrives while W1 is pending.  The retry must reconstruct W1 only.
    source
        .append_batch(runtime.client(), batch(&[(3, "c")]))
        .await
        .unwrap();
    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    assert_eq!(
        row_values(&runtime, &mv).await,
        vec!["a", "b"],
        "the pending window must not absorb the later source commit"
    );
    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    assert_eq!(
        row_values(&runtime, &mv).await,
        vec!["a", "b", "c"],
        "the later source commit must be applied exactly once after recovery"
    );
}

async fn row_values(runtime: &IvmRuntime, mv: &lakesoul_ivm::IvmTable) -> Vec<String> {
    let mut values = Vec::new();
    for batch in mv.read_current(runtime.client()).await.unwrap().iter() {
        let v = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            values.push(v.value(row).to_string());
        }
    }
    values.sort();
    values
}

/// The pending-window barrier also protects a value-count state: a source
/// commit that arrived after the failed window must not change the minimum
/// until that later window is applied.
#[test_log::test(tokio::test)]
async fn a_pending_window_keeps_a_later_minimum_update_for_the_next_window() {
    use lakesoul_ivm::{
        MinMaxKind, MinMaxView, ViewSpec, min_max_mv_schema_for,
        value_count_state_schema_for,
    };

    let _guard = test_lock().lock().await;
    let runtime = Arc::new(IvmRuntime::from_env().await.unwrap());
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_barrier_mm_src_{suffix}"),
                format!("file://{}", dir.path().join("src").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_barrier_mm_mv_{suffix}"),
                format!("file://{}", dir.path().join("mv").display()),
                min_max_mv_schema_for(
                    &source.schema,
                    &["k".to_string()],
                    "v",
                    MinMaxKind::Min,
                )
                .unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let state = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_barrier_mm_state_{suffix}"),
                format!("file://{}", dir.path().join("state").display()),
                value_count_state_schema_for(&source.schema, &["k".to_string()], "v")
                    .unwrap(),
            )
            .with_primary_keys(vec!["k".to_string(), "value".to_string()])
            .with_bucket_columns(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let view = MinMaxView::new(
        format!("ivm_barrier_mm_view_{suffix}"),
        source.clone(),
        mv.clone(),
        state,
        "k",
        "v",
        MinMaxKind::Min,
    );
    runtime.register_min_max_view(&view).await.unwrap();
    let spec: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&view.view_id)
            .await
            .unwrap()
            .expect("the min/max view spec must be persisted"),
    )
    .unwrap();
    let batch = |rows: &[(i64, i64)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(vec!["insert"; rows.len()])),
            ],
        )
        .unwrap()
    };
    source
        .append_batch(runtime.client(), batch(&[(1, 10), (2, 20)]))
        .await
        .unwrap();
    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    assert_eq!(
        min_values(&runtime, &mv).await,
        std::collections::BTreeMap::from([(1, 10), (2, 20)])
    );

    // W1 lowers k=2 to 5, commits the MV, then is aborted before the mark.
    source
        .append_batch(runtime.client(), batch(&[(2, 5)]))
        .await
        .unwrap();
    let marker = dir.path().join("barrier-mm-target-committed");
    // SAFETY: the test lock serializes the process-wide switch.
    unsafe {
        std::env::set_var("LAKESOUL_IVM_TEST_TARGET_COMMIT_MARKER", &marker);
        std::env::set_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_TARGET_COMMIT", "1");
    }
    let handle = {
        let runtime = Arc::clone(&runtime);
        let spec = spec.clone();
        tokio::spawn(async move { runtime.refresh_spec(&spec).await })
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while !marker.exists() {
        assert!(
            !handle.is_finished(),
            "the refresh finished before the target-commit hook"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "the refresh never reached the target-commit hook"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    handle.abort();
    let _ = handle.await;
    // SAFETY: the paused task is gone and the lock keeps other tests out.
    unsafe {
        std::env::remove_var("LAKESOUL_IVM_TEST_TARGET_COMMIT_MARKER");
        std::env::remove_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_TARGET_COMMIT");
    }

    // W2 lowers k=2 further to 3 while W1 is still pending.
    source
        .append_batch(runtime.client(), batch(&[(2, 3)]))
        .await
        .unwrap();
    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    assert_eq!(
        min_values(&runtime, &mv).await,
        std::collections::BTreeMap::from([(1, 10), (2, 5)]),
        "the pending window must recover W1 without applying W2"
    );
    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    assert_eq!(
        min_values(&runtime, &mv).await,
        std::collections::BTreeMap::from([(1, 10), (2, 3)]),
        "W2 must be applied exactly once after W1 is marked"
    );
}

async fn min_values(
    runtime: &IvmRuntime,
    mv: &lakesoul_ivm::IvmTable,
) -> std::collections::BTreeMap<i64, i64> {
    use lakesoul_ivm::IVM_ROW_KINDS_COLUMN;
    let mut values = std::collections::BTreeMap::new();
    for batch in mv.read_current(runtime.client()).await.unwrap().iter() {
        let schema = batch.schema();
        let k = batch
            .column(schema.index_of("k").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let v = batch
            .column(schema.index_of("value").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let kinds = batch
            .column(schema.index_of(IVM_ROW_KINDS_COLUMN).unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            if kinds.value(row) == "insert" {
                assert!(
                    values.insert(k.value(row), v.value(row)).is_none(),
                    "key {} was emitted more than once",
                    k.value(row)
                );
            }
        }
    }
    values
}

/// A state table truncated between the target commit and the epoch mark must
/// force a rebuild: replaying one window cannot reconstruct the source-derived
/// history it lost.
#[test_log::test(tokio::test)]
async fn a_lost_source_state_table_forces_a_rebuild() {
    use lakesoul_ivm::{
        MinMaxKind, MinMaxView, ViewSpec, min_max_mv_schema_for,
        value_count_state_schema_for,
    };

    let _guard = test_lock().lock().await;
    let runtime = Arc::new(IvmRuntime::from_env().await.unwrap());
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_lost_src_{suffix}"),
                format!("file://{}", dir.path().join("src").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_lost_mv_{suffix}"),
                format!("file://{}", dir.path().join("mv").display()),
                min_max_mv_schema_for(
                    &source.schema,
                    &["k".to_string()],
                    "v",
                    MinMaxKind::Min,
                )
                .unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let state = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_lost_state_{suffix}"),
                format!("file://{}", dir.path().join("state").display()),
                value_count_state_schema_for(&source.schema, &["k".to_string()], "v")
                    .unwrap(),
            )
            .with_primary_keys(vec!["k".to_string(), "value".to_string()])
            .with_bucket_columns(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let view = MinMaxView::new(
        format!("ivm_lost_view_{suffix}"),
        source.clone(),
        mv.clone(),
        state.clone(),
        "k",
        "v",
        MinMaxKind::Min,
    );
    runtime.register_min_max_view(&view).await.unwrap();
    let spec: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&view.view_id)
            .await
            .unwrap()
            .expect("the min/max spec must be persisted"),
    )
    .unwrap();
    let batch = |rows: &[(i64, i64, i64, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|(id, _, _, _)| *id).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|(_, k, _, _)| *k).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|(_, _, v, _)| *v).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|(_, _, _, op)| *op).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    };
    source
        .append_batch(
            runtime.client(),
            batch(&[(1, 1, 10, "insert"), (2, 1, 20, "insert")]),
        )
        .await
        .unwrap();
    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    assert_eq!(
        min_values(&runtime, &mv).await,
        std::collections::BTreeMap::from([(1, 10)])
    );

    // W1 inserts id=3 with v=5 and commits the MV, then aborts before mark.
    source
        .append_batch(runtime.client(), batch(&[(3, 1, 5, "insert")]))
        .await
        .unwrap();
    let marker = dir.path().join("lost-target-committed");
    // SAFETY: the test lock serializes the process-wide switch.
    unsafe {
        std::env::set_var("LAKESOUL_IVM_TEST_TARGET_COMMIT_MARKER", &marker);
        std::env::set_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_TARGET_COMMIT", "1");
    }
    let handle = {
        let runtime = Arc::clone(&runtime);
        let spec = spec.clone();
        tokio::spawn(async move { runtime.refresh_spec(&spec).await })
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while !marker.exists() {
        assert!(
            !handle.is_finished(),
            "the refresh finished before the target-commit hook"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "the refresh never reached the target-commit hook"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    handle.abort();
    let _ = handle.await;
    // SAFETY: the paused task is gone and the lock keeps other tests out.
    unsafe {
        std::env::remove_var("LAKESOUL_IVM_TEST_TARGET_COMMIT_MARKER");
        std::env::remove_var("LAKESOUL_IVM_TEST_PAUSE_AFTER_TARGET_COMMIT");
    }
    let generation = runtime
        .metadata()
        .view_generation(&view.view_id)
        .await
        .unwrap();
    let pending = runtime
        .metadata()
        .list_pending_epochs(&view.view_id, generation)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert!(
        pending[0].commit_plan.complete,
        "the target commit must have completed the plan"
    );

    // Simulate an external truncate that removed the state history.
    state.truncate(runtime.client()).await.unwrap();
    let error = runtime.refresh_spec(&spec).await.unwrap_err();
    assert!(
        error.to_string().contains("lost an auxiliary state table"),
        "unexpected recovery error: {error}"
    );
    runtime.rebuild_min_max(&view).await.unwrap();

    // The rebuilt state must fall back to 10 after id=3 is deleted.
    source
        .append_batch(runtime.client(), batch(&[(3, 1, 5, "delete")]))
        .await
        .unwrap();
    runtime.refresh_spec(&spec).await.unwrap().unwrap();
    assert_eq!(
        min_values(&runtime, &mv).await,
        std::collections::BTreeMap::from([(1, 10)]),
        "the rebuilt state must retain values 10 and 20"
    );
}

/// A cascading update writes both the old row (delete) and the new row
/// (insert) of a key through the worker sink. The coordinator must commit them
/// in delete-before-insert order; otherwise merge-on-read keeps the tombstone
/// and the downstream view loses the live row.
#[test_log::test(tokio::test)]
async fn a_worker_sink_keeps_the_live_row_of_an_updated_key() {
    use lakesoul_ivm::sum_count_mv_schema_for;

    let _guard = test_lock().lock().await;
    let base = IvmRuntimeConfig::default();
    let factory = SinkFactory {
        session: base.session.clone(),
        runtime: Arc::clone(&base.runtime),
    };
    let runtime = Arc::new(
        IvmRuntime::from_env_with_config(base.with_session_factory(Arc::new(factory)))
            .await
            .unwrap(),
    );
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_tombstone_src_{suffix}"),
                format!("file://{}", dir.path().join("src").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv1 = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_tombstone_mv1_{suffix}"),
                format!("file://{}", dir.path().join("mv1").display()),
                sum_count_mv_schema_for(&source.schema, &["g".to_string()], Some("v"))
                    .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let mv2 = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_tombstone_mv2_{suffix}"),
                format!("file://{}", dir.path().join("mv2").display()),
                sum_count_mv_schema_for(&mv1.schema, &["g".to_string()], Some("sum_v"))
                    .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();

    let batch = |rows: &[(i64, &str, i64)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(StringArray::from_iter_values(
                    (0..rows.len()).map(|_| "insert"),
                )),
            ],
        )
        .unwrap()
    };
    source
        .append_batch(
            runtime.client(),
            batch(&[(1, "a", 10), (2, "a", 20), (3, "b", 5)]),
        )
        .await
        .unwrap();

    let context = SessionContext::new();
    context
        .register_table(
            source.table_name.as_str(),
            Arc::new(runtime.table_provider(&source)),
        )
        .unwrap();
    context
        .register_table(
            mv1.table_name.as_str(),
            Arc::new(runtime.table_provider(&mv1)),
        )
        .unwrap();
    context
        .register_table(
            mv2.table_name.as_str(),
            Arc::new(runtime.table_provider(&mv2)),
        )
        .unwrap();
    let executor =
        IvmSqlExecutor::with_shared_runtime(Arc::clone(&runtime)).with_session(context);
    executor
        .execute(&format!(
            "INSERT INTO {} SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v \
             FROM {} GROUP BY g",
            mv1.table_name, source.table_name
        ))
        .await
        .unwrap();
    executor
        .execute(&format!(
            "INSERT INTO {} SELECT g, SUM(sum_v) AS sum_v, COUNT(*) AS count_v \
             FROM {} GROUP BY g",
            mv2.table_name, mv1.table_name
        ))
        .await
        .unwrap();
    let expected = vec![("a".to_string(), 30), ("b".to_string(), 5)];
    assert_eq!(sum_values(&runtime, &mv1).await, expected);
    assert_eq!(sum_values(&runtime, &mv2).await, expected);

    // b: 5 -> 20. The delete of the old aggregate and the insert of the new
    // one share a key and an epoch; both travel through the worker sink.
    source
        .append_batch(executor.runtime().client(), batch(&[(4, "b", 15)]))
        .await
        .unwrap();
    executor
        .runtime()
        .refresh_view_chain(&mv2.table_id)
        .await
        .unwrap();
    let expected = vec![("a".to_string(), 30), ("b".to_string(), 20)];
    assert_eq!(sum_values(&runtime, &mv1).await, expected);
    assert_eq!(sum_values(&runtime, &mv2).await, expected);
}

async fn sum_values(
    runtime: &IvmRuntime,
    mv: &lakesoul_ivm::IvmTable,
) -> Vec<(String, i64)> {
    let mut values = Vec::new();
    for batch in mv.read_current(runtime.client()).await.unwrap().iter() {
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..groups.len() {
            values.push((groups.value(row).to_string(), sums.value(row)));
        }
    }
    values.sort();
    values
}

/// Crash after the target plan checkpoint for a row scalar filter: the state
/// writes precede the target, so recovery publishes a complete plan and the
/// next source-only insert sees the new AVG threshold.
#[test_log::test(tokio::test)]
async fn row_scalar_crash_after_target_plan_keeps_new_threshold() {
    let _guard = test_lock().lock().await;
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_crash_row_src_{suffix}"),
                format!("file://{}", dir.path().join("src").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let dim = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_crash_row_dim_{suffix}"),
                format!("file://{}", dir.path().join("dim").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_crash_row_mv_{suffix}"),
                format!("file://{}", dir.path().join("mv").display()),
                row_mv_schema_for(&source.schema, &["k".to_string(), "v".to_string()])
                    .unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let batch = |rows: &[(i64, i64, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .unwrap()
    };
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT k, v FROM {} WHERE v > (SELECT avg(v) FROM {})",
        mv.table_name, source.table_name, dim.table_name
    );
    dim.append_batch(runtime.client(), batch(&[(1, 10, "insert")]))
        .await
        .unwrap();
    source
        .append_batch(runtime.client(), batch(&[(1, 15, "insert")]))
        .await
        .unwrap();
    let bootstrap = executor.execute(&statement).await.unwrap();
    assert_eq!(bootstrap.action.label(), "bootstrap");

    // AVG moves from 10 to 20.  Abort right after the target plan checkpoint.
    dim.append_batch(runtime.client(), batch(&[(2, 30, "insert")]))
        .await
        .unwrap();
    // SAFETY: the test lock serializes the process-wide switch.
    unsafe { std::env::set_var("LAKESOUL_IVM_TEST_ABORT_AFTER_COMMIT_PLAN", "1") };
    let error = executor.execute(&statement).await.unwrap_err();
    // SAFETY: no other refresh runs while the lock is held.
    unsafe { std::env::remove_var("LAKESOUL_IVM_TEST_ABORT_AFTER_COMMIT_PLAN") };
    assert!(
        error.to_string().contains("after commit plan"),
        "unexpected error: {error}"
    );
    let replayed = executor.execute(&statement).await.unwrap();
    assert!(replayed.epoch.is_some());

    // A source-only insert of 17 must use AVG 20 and fail the filter.
    source
        .append_batch(runtime.client(), batch(&[(2, 17, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(&mv)))
        .unwrap();
    let batches = context
        .sql("select k, v from mv")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 0, "row 15 and the new 17 must both fail v > 20");

    // Abort after the additive scalar accumulator state commit, before the
    // target: the retry must not apply the AVG delta twice (which would make
    // the threshold 30 instead of 26.67).
    dim.append_batch(runtime.client(), batch(&[(3, 40, "insert")]))
        .await
        .unwrap();
    // SAFETY: the test lock serializes the process-wide switch.
    unsafe { std::env::set_var("LAKESOUL_IVM_TEST_ABORT_AFTER_STATE_COMMIT", "1") };
    let error = executor.execute(&statement).await.unwrap_err();
    // SAFETY: no other refresh runs while the lock is held.
    unsafe { std::env::remove_var("LAKESOUL_IVM_TEST_ABORT_AFTER_STATE_COMMIT") };
    assert!(
        error.to_string().contains("after state commit"),
        "unexpected error: {error}"
    );
    executor.execute(&statement).await.unwrap();
    source
        .append_batch(runtime.client(), batch(&[(3, 27, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(&mv)))
        .unwrap();
    let batches = context
        .sql("select k, v from mv order by k")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((keys.value(row), values.value(row)));
        }
    }
    assert_eq!(rows, vec![(3, 27)], "AVG must be 80/3, not double-applied");
}

/// Crash after the additive lookup accumulator state commit: the retry must
/// replay the window without adding the lookup delta a second time.
#[test_log::test(tokio::test)]
async fn having_lookup_state_commit_crash_does_not_double_apply_delta() {
    use lakesoul_ivm::{IVM_EPOCH_COLUMN, IVM_ROW_KINDS_COLUMN};

    let _guard = test_lock().lock().await;
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("grp", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let batch = |rows: &[(i64, i64, i64, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
            ],
        )
        .unwrap()
    };
    let items = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_crash_having_items_{suffix}"),
                format!("file://{}", dir.path().join("items").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["grp".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let lookup = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_crash_having_lookup_{suffix}"),
                format!("file://{}", dir.path().join("lookup").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_crash_having_mv_{suffix}"),
                format!("file://{}", dir.path().join("mv").display()),
                mv_schema,
            )
            .with_primary_keys(vec!["grp".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT grp, SUM(val) AS total FROM {} GROUP BY grp \
         HAVING SUM(val) > (SELECT SUM(val) FROM {})",
        mv.table_name, items.table_name, lookup.table_name
    );
    lookup
        .append_batch(runtime.client(), batch(&[(1, 0, 100, "insert")]))
        .await
        .unwrap();
    items
        .append_batch(runtime.client(), batch(&[(1, 1, 150, "insert")]))
        .await
        .unwrap();
    let bootstrap = executor.execute(&statement).await.unwrap();
    assert_eq!(bootstrap.action.label(), "bootstrap");

    // Lookup rises 100 -> 130; group 150 should still pass.  Abort after the
    // lookup accumulator state commit, before the target write.
    lookup
        .append_batch(runtime.client(), batch(&[(2, 0, 30, "insert")]))
        .await
        .unwrap();
    // SAFETY: the test lock serializes the process-wide switch.
    unsafe { std::env::set_var("LAKESOUL_IVM_TEST_ABORT_AFTER_STATE_COMMIT", "1") };
    let error = executor.execute(&statement).await.unwrap_err();
    // SAFETY: no other refresh runs while the lock is held.
    unsafe { std::env::remove_var("LAKESOUL_IVM_TEST_ABORT_AFTER_STATE_COMMIT") };
    assert!(
        error.to_string().contains("after state commit"),
        "unexpected error: {error}"
    );
    // The derived step replays its pending window; the sink may have no new
    // output, but the group must still be present.
    executor.execute(&statement).await.unwrap();
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(&mv)))
        .unwrap();
    let batches = context
        .sql("select grp, total from mv")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 1, "group 150 must survive threshold 130");
}

/// Pending-epoch replay may see a threshold already persisted by the aborted
/// attempt.  It must re-evaluate every row instead of pruning with that value.
#[test_log::test(tokio::test)]
async fn row_scalar_pending_replay_does_not_prune_with_persisted_threshold() {
    let _guard = test_lock().lock().await;
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let batch = |rows: &[(i64, i64, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .unwrap()
    };
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_pending_max_src_{suffix}"),
                format!("file://{}", dir.path().join("src").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let dim = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_pending_max_dim_{suffix}"),
                format!("file://{}", dir.path().join("dim").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_pending_max_mv_{suffix}"),
                format!("file://{}", dir.path().join("mv").display()),
                row_mv_schema_for(&source.schema, &["k".to_string(), "v".to_string()])
                    .unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT k, v FROM {} WHERE v > (SELECT MAX(v) FROM {})",
        mv.table_name, source.table_name, dim.table_name
    );
    dim.append_batch(runtime.client(), batch(&[(1, 5, "insert")]))
        .await
        .unwrap();
    source
        .append_batch(runtime.client(), batch(&[(1, 15, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");

    dim.append_batch(runtime.client(), batch(&[(1, 10, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");

    // MAX moves to 20; abort after the scalar state write so replay sees the
    // persisted threshold 20 as if it were the previous one.
    dim.append_batch(runtime.client(), batch(&[(1, 20, "insert")]))
        .await
        .unwrap();
    // SAFETY: the test lock serializes the process-wide switch.
    unsafe { std::env::set_var("LAKESOUL_IVM_TEST_ABORT_AFTER_STATE_COMMIT", "1") };
    let error = executor.execute(&statement).await.unwrap_err();
    // SAFETY: no other refresh runs while the lock is held.
    unsafe { std::env::remove_var("LAKESOUL_IVM_TEST_ABORT_AFTER_STATE_COMMIT") };
    assert!(
        error.to_string().contains("after state commit"),
        "unexpected error: {error}"
    );
    executor.execute(&statement).await.unwrap();
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(&mv)))
        .unwrap();
    let batches = context
        .sql("select k, v from mv")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 0, "row 15 must fail v > 20 after replay");
}

/// Lowering a global HAVING lookup threshold during a pending replay must
/// re-evaluate all groups instead of pruning with the persisted new value.
#[test_log::test(tokio::test)]
async fn having_lookup_pending_replay_readmits_after_threshold_drop() {
    use lakesoul_ivm::{IVM_EPOCH_COLUMN, IVM_ROW_KINDS_COLUMN};

    let _guard = test_lock().lock().await;
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("grp", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let batch = |rows: &[(i64, i64, i64, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
            ],
        )
        .unwrap()
    };
    let items = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_pending_having_items_{suffix}"),
                format!("file://{}", dir.path().join("items").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let lookup = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_pending_having_lookup_{suffix}"),
                format!("file://{}", dir.path().join("lookup").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_pending_having_mv_{suffix}"),
                format!("file://{}", dir.path().join("mv").display()),
                mv_schema,
            )
            .with_primary_keys(vec!["grp".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT grp, SUM(val) AS total FROM {} GROUP BY grp \
         HAVING SUM(val) > (SELECT SUM(val) FROM {})",
        mv.table_name, items.table_name, lookup.table_name
    );
    lookup
        .append_batch(runtime.client(), batch(&[(1, 0, 20, "insert")]))
        .await
        .unwrap();
    items
        .append_batch(runtime.client(), batch(&[(1, 1, 15, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");

    // Lower the lookup threshold from 20 to 10 and abort after state commit.
    lookup
        .append_batch(runtime.client(), batch(&[(1, 0, 10, "insert")]))
        .await
        .unwrap();
    // SAFETY: the test lock serializes the process-wide switch.
    unsafe { std::env::set_var("LAKESOUL_IVM_TEST_ABORT_AFTER_STATE_COMMIT", "1") };
    let error = executor.execute(&statement).await.unwrap_err();
    // SAFETY: no other refresh runs while the lock is held.
    unsafe { std::env::remove_var("LAKESOUL_IVM_TEST_ABORT_AFTER_STATE_COMMIT") };
    assert!(
        error.to_string().contains("after state commit"),
        "unexpected error: {error}"
    );
    executor.execute(&statement).await.unwrap();
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(&mv)))
        .unwrap();
    let batches = context
        .sql("select grp, total from mv")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 1, "group 15 must be readmitted under threshold 10");
}

/// Crash after the join mirror write but before the output write, for a
/// delete-only window and a cold mirror cache: recovery must resync the
/// mirror and output to the same state.
#[test_log::test(tokio::test)]
async fn join_mirror_ahead_after_delete_only_crash_recovers() {
    use lakesoul_ivm::{
        JoinView, StateRole, keyed_join_output_primary_keys, keyed_join_view_schema_for,
    };

    let _guard = test_lock().lock().await;
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let batch = |rows: &[(i64, i64, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .unwrap()
    };
    let left = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_mirror_left_{suffix}"),
                format!("file://{}", dir.path().join("left").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let right = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_mirror_right_{suffix}"),
                format!("file://{}", dir.path().join("right").display()),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let output_pks =
        keyed_join_output_primary_keys(&["k".to_string()], &["k".to_string()]);
    let output = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_mirror_out_{suffix}"),
                format!("file://{}", dir.path().join("out").display()),
                keyed_join_view_schema_for(
                    &left.schema,
                    &right.schema,
                    &["k".to_string()],
                    &["k".to_string()],
                    &["k".to_string()],
                    "v",
                    "v",
                )
                .unwrap(),
            )
            .with_primary_keys(output_pks.clone()),
        )
        .await
        .unwrap();
    let state = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_mirror_state_{suffix}"),
                format!("file://{}", dir.path().join("state").display()),
                output.schema.clone(),
            )
            .with_primary_keys(output_pks),
        )
        .await
        .unwrap();
    let view = JoinView::new(
        format!("join_mirror_{suffix}"),
        left.clone(),
        right.clone(),
        output.clone(),
        "k",
        "v",
        "v",
    )
    .with_state(state.clone());
    runtime.register_join_view(&view).await.unwrap();
    let spec: lakesoul_ivm::ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&view.view_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    left.append_batch(runtime.client(), batch(&[(1, 10, "insert")]))
        .await
        .unwrap();
    right
        .append_batch(runtime.client(), batch(&[(1, 100, "insert")]))
        .await
        .unwrap();
    runtime.refresh_spec(&spec).await.unwrap().unwrap();

    // Delete-only window: the right row is retracted.  Abort after the pair
    // index mirror commits but before the state/output commits.
    right
        .append_batch(runtime.client(), batch(&[(1, 100, "delete")]))
        .await
        .unwrap();
    // SAFETY: the test lock serializes the process-wide switch.
    unsafe { std::env::set_var("LAKESOUL_IVM_TEST_ABORT_AFTER_STATE_COMMIT", "1") };
    let error = runtime.refresh_spec(&spec).await.unwrap_err();
    // SAFETY: no other refresh runs while the lock is held.
    unsafe { std::env::remove_var("LAKESOUL_IVM_TEST_ABORT_AFTER_STATE_COMMIT") };
    assert!(
        error.to_string().contains("after state commit"),
        "unexpected error: {error}"
    );

    // A fresh runtime has a cold mirror-sync cache.
    let retry = IvmRuntime::from_env().await.unwrap();
    retry.init_schema().await.unwrap();
    retry.refresh_spec(&spec).await.unwrap().unwrap();

    let pair_index = retry
        .metadata()
        .get_state(&view.view_id, StateRole::JoinPairIndex)
        .await
        .unwrap()
        .expect("the keyed join must have a pair index");
    let pair_index = retry.open_table_by_id(&pair_index.table_id).await.unwrap();
    for table in [&output, &state, &pair_index] {
        let context = SessionContext::new();
        context
            .register_table("t", Arc::new(retry.table_provider(table)))
            .unwrap();
        let rows: usize = context
            .sql("select * from t")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
            .iter()
            .map(|batch| batch.num_rows())
            .sum();
        assert_eq!(
            rows, 0,
            "table {} must be empty after delete-only recovery",
            table.table_name
        );
    }
}
