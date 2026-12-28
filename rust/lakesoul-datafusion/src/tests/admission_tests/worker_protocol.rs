// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

// Drive the public worker protocol directly. SQL normally assigns query_seq
// just before dispatch, making arrival order hard to separate from priority.

use super::{admission_config, overloaded_options, wait_for_admission, wait_for_idle};
use crate::Result;
use crate::cli::CoreArgs;
use crate::distributed::{LakeSoulWorkerOptions, lakesoul_worker};
use crate::session::ExecutionMemoryArgs;
use arrow::datatypes::Schema;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion_distributed::WorkerToCoordinatorMsg;
use datafusion_distributed::{
    CoordinatorChannelResult, CoordinatorToWorkerMsg, ExecuteTaskRequest, MaybeEncoded,
    ProducerHead, SetPlanRequest, TaskKey, Worker,
};
use futures::TryStreamExt;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

const PROTOCOL_TIMEOUT: Duration = Duration::from_secs(10);

fn worker() -> Result<Worker> {
    worker_with_limits(1, 2)
}

fn worker_with_limits(soft: usize, hard: usize) -> Result<Worker> {
    lakesoul_worker(&LakeSoulWorkerOptions {
        core_args: CoreArgs::default(),
        memory_pool: ExecutionMemoryArgs::default().create_pool(),
        memory_monitor: None,
        admission: admission_config(soft, hard),
        status_heartbeat_interval: Duration::from_secs(1),
    })
}

// Keep both sides of the coordinator channel alive until the test ends.
struct Task {
    key: TaskKey,
    control: mpsc::Sender<datafusion::error::Result<CoordinatorToWorkerMsg>>,
    response: CoordinatorChannelResult,
}

impl Task {
    async fn register(worker: &Worker, seq: u64) -> Result<Self> {
        Self::with_plan(worker, seq, placeholder(1)).await
    }

    async fn with_plan(
        worker: &Worker,
        seq: u64,
        input: Arc<dyn ExecutionPlan>,
    ) -> Result<Self> {
        // Reverse UUID order so sorting by ID alone would favor Q3.
        let key = TaskKey {
            query_id: uuid::Uuid::from_u128(u128::from(4 - seq)),
            stage_id: 0,
            task_number: 0,
        };
        let plan = SetPlanRequest {
            task_key: key,
            task_count: 1,
            plan: MaybeEncoded::Decoded(input),
            dynamic_filter_remote_producer_ids: vec![],
            work_unit_feed_declarations: vec![],
            target_worker_url: url::Url::parse("http://worker.test")?,
            query_start_time_ns: 0,
            query_seq: seq,
        };
        let (control, incoming) = mpsc::channel(1);
        let response = worker
            .coordinator_channel(
                Default::default(),
                plan,
                Box::pin(ReceiverStream::new(incoming)),
            )
            .await?;
        Ok(Self {
            key,
            control,
            response,
        })
    }

    fn execute(&self) -> ExecuteTaskRequest {
        self.range(0, 1)
    }

    fn range(&self, start: usize, end: usize) -> ExecuteTaskRequest {
        ExecuteTaskRequest {
            task_key: self.key,
            target_partition_start: start,
            target_partition_end: end,
            producer_head: ProducerHead::None,
        }
    }
}

fn assert_slots(worker: &Worker, active: usize, queued: usize) {
    let stats = worker.admission_stats().unwrap();
    assert_eq!(
        (stats.active_tasks, stats.queued_tasks),
        (active, queued),
        "{stats:?}"
    );
    assert_eq!(stats.rejected_total, 0);
}

// Poll the request until the controller actually sees it. A pending
// future alone may still be looking up the task's plan.
async fn wait_queued(worker: &Worker, request: impl std::future::Future, count: usize) {
    tokio::select! {
        _ = request => panic!("request finished before queuing"),
        _ = wait_for_admission(std::slice::from_ref(worker), "expected waiter", |s| {
            s[0].queued_tasks == count
        }) => assert_slots(worker, 1, count),
    }
}

#[tokio::test]
async fn late_q1_bypasses_soft_while_q3_waits_behind_q2() -> Result<()> {
    let worker = worker()?;
    let q2 = Task::register(&worker, 2).await?;
    let (running, _) = worker.execute_task(q2.execute()).await?;
    let q3 = Task::register(&worker, 3).await?;
    let mut waiter = std::pin::pin!(worker.execute_task(q3.execute()));
    wait_queued(&worker, &mut waiter, 1).await;

    // Q1 arrives last, strictly older than both the active and queued queries.
    let q1 = Task::register(&worker, 1).await?;
    let (late, _) =
        tokio::time::timeout(PROTOCOL_TIMEOUT, worker.execute_task(q1.execute()))
            .await
            .expect("Q1 queued behind Q3")?;
    assert_slots(&worker, 2, 1);
    drop(late);
    assert!(futures::poll!(&mut waiter).is_pending());
    assert_slots(&worker, 1, 1);
    drop(running);
    let (last, _) = tokio::time::timeout(PROTOCOL_TIMEOUT, waiter)
        .await
        .expect("Q3 stalled after Q2 released its slot")?;
    assert_slots(&worker, 1, 0);
    drop(last);
    assert_slots(&worker, 0, 0);
    Ok(())
}

#[tokio::test]
async fn q2_queued_after_q3_runs_first_by_query_sequence() -> Result<()> {
    let worker = worker()?;
    let q1 = Task::register(&worker, 1).await?;
    let (first, _) = worker.execute_task(q1.execute()).await?;
    let q3 = Task::register(&worker, 3).await?;
    let mut younger = std::pin::pin!(worker.execute_task(q3.execute()));
    wait_queued(&worker, &mut younger, 1).await;
    let q2 = Task::register(&worker, 2).await?;
    let mut older = std::pin::pin!(worker.execute_task(q2.execute()));
    wait_queued(&worker, &mut older, 2).await;

    drop(first);
    assert!(
        futures::poll!(&mut younger).is_pending(),
        "Q3 jumped ahead of Q2"
    );
    let (second, _) = tokio::time::timeout(PROTOCOL_TIMEOUT, older)
        .await
        .expect("Q2 did not win priority over Q3")?;
    assert_slots(&worker, 1, 1);
    drop(second);
    let (third, _) = tokio::time::timeout(PROTOCOL_TIMEOUT, younger)
        .await
        .expect("Q3 stalled after Q2 released its slot")?;
    assert_slots(&worker, 1, 0);
    drop(third);
    assert_slots(&worker, 0, 0);
    Ok(())
}

fn placeholder(partitions: usize) -> Arc<dyn ExecutionPlan> {
    Arc::new(
        PlaceholderRowExec::new(Arc::new(Schema::empty())).with_partitions(partitions),
    )
}

#[tokio::test]
async fn partition_streams_hold_one_slot_until_the_last_stream_ends() -> Result<()> {
    let worker = worker()?;
    let task = Task::with_plan(&worker, 1, placeholder(2)).await?;
    let (mut streams, _) = worker.execute_task(task.range(0, 2)).await?;
    assert_eq!(streams.len(), 2);
    assert_slots(&worker, 1, 0);
    let batches = streams.pop().unwrap().try_collect::<Vec<_>>().await?;
    assert_eq!(batches[0].num_rows(), 1);
    assert_slots(&worker, 1, 0);
    drop(streams);
    assert_slots(&worker, 0, 0);
    assert_eq!(worker.admission_stats().unwrap().peak_active_tasks, 1);
    Ok(())
}

#[tokio::test]
async fn queued_partition_requests_share_one_waiter_and_one_slot() -> Result<()> {
    let worker = worker()?;
    let holder = Task::register(&worker, 1).await?;
    let (held, _) = worker.execute_task(holder.execute()).await?;
    let task = Task::with_plan(&worker, 2, placeholder(2)).await?;
    let mut first = std::pin::pin!(worker.execute_task(task.range(0, 1)));
    wait_queued(&worker, &mut first, 1).await;
    let mut second = std::pin::pin!(worker.execute_task(task.range(1, 2)));
    assert!(futures::poll!(&mut second).is_pending());
    assert_slots(&worker, 1, 1);
    drop(held);
    let ((left, _), (right, _)) =
        tokio::time::timeout(PROTOCOL_TIMEOUT, async { tokio::try_join!(first, second) })
            .await
            .expect("shared waiter did not wake both requests")?;
    assert_slots(&worker, 1, 0);
    drop(left);
    assert_slots(&worker, 1, 0);
    drop(right);
    assert_slots(&worker, 0, 0);
    Ok(())
}

#[tokio::test]
async fn cancelling_one_partition_keeps_the_shared_waiter_alive() -> Result<()> {
    let worker = worker()?;
    let holder = Task::register(&worker, 1).await?;
    let (held, _) = worker.execute_task(holder.execute()).await?;
    let task = Task::with_plan(&worker, 2, placeholder(2)).await?;

    // Own the first future so dropping it cancels the original request.
    let mut first = Box::pin(worker.execute_task(task.range(0, 1)));
    wait_queued(&worker, &mut first, 1).await;
    let mut second = std::pin::pin!(worker.execute_task(task.range(1, 2)));
    assert!(futures::poll!(&mut second).is_pending());
    assert_slots(&worker, 1, 1);

    drop(first);
    // Check before polling again so re-enqueuing cannot mask a lost waiter.
    assert_slots(&worker, 1, 1);
    assert!(futures::poll!(&mut second).is_pending());
    drop(held);

    let (mut streams, _) = tokio::time::timeout(PROTOCOL_TIMEOUT, second)
        .await
        .expect("surviving partition did not resume")?;
    assert_slots(&worker, 1, 0);
    assert_eq!(streams.len(), 1);
    let batches = streams.pop().unwrap().try_collect::<Vec<_>>().await?;
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);
    assert_slots(&worker, 0, 0);
    Ok(())
}

#[tokio::test]
async fn queued_request_observes_sibling_failure_before_resuming() -> Result<()> {
    use datafusion::error::DataFusionError;
    use datafusion::physical_plan::{test::exec::MockExec, union::UnionExec};

    let worker = worker()?;
    let holder = Task::register(&worker, 1).await?;
    let (held, _) = worker.execute_task(holder.execute()).await?;
    let failing = MockExec::new(
        vec![Err(DataFusionError::Execution(
            "partition zero failed".into(),
        ))],
        Arc::new(Schema::empty()),
    )
    .with_use_task(false)
    .with_unknown_statistics();
    let input = UnionExec::try_new(vec![Arc::new(failing), placeholder(1)])?;
    let task = Task::with_plan(&worker, 2, input).await?;
    let mut waiting = std::pin::pin!(worker.execute_task(task.range(1, 2)));
    wait_queued(&worker, &mut waiting, 1).await;

    // Release the blocker but do not poll the notified waiter yet. Execute
    // its sibling first, so the tracker records the error before wakeup.
    drop(held);
    let (mut streams, _) = worker.execute_task(task.range(0, 1)).await?;
    let original = streams[0].try_next().await.unwrap_err();
    assert!(
        original.to_string().contains("partition zero failed"),
        "{original}"
    );
    drop(streams);
    let Err(error) = tokio::time::timeout(PROTOCOL_TIMEOUT, waiting)
        .await
        .expect("waiter did not receive the failure")
    else {
        panic!("sibling request executed after its task failed");
    };
    assert_eq!(error.to_string(), original.to_string());
    assert_slots(&worker, 0, 0);
    Ok(())
}

// SamplerExec is private. Decode its wire representation through the public
// worker codec: DistributedExecProto field 7, length-delimited empty message.
fn sampler(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::execution::TaskContext;
    use datafusion_proto::physical_plan::{
        DefaultPhysicalProtoConverter, PhysicalExtensionCodec,
    };
    let plan = datafusion_distributed::DistributedCodec.try_decode(
        &[0x3a, 0x00],
        &[input],
        &TaskContext::default(),
        &DefaultPhysicalProtoConverter {},
    )?;
    assert_eq!(plan.name(), "SamplerExec");
    Ok(plan)
}

impl Task {
    async fn sample(
        &mut self,
    ) -> datafusion::error::Result<Option<WorkerToCoordinatorMsg>> {
        self.control
            .send(Ok(CoordinatorToWorkerMsg::KickOffSampling))
            .await
            .expect("worker control channel closed");
        tokio::time::timeout(PROTOCOL_TIMEOUT, self.response.stream.try_next())
            .await
            .expect("sampling blocked the coordinator")
    }

    async fn execute_one_row(&self, worker: &Worker, active: usize) -> Result<()> {
        let (mut outputs, _) =
            tokio::time::timeout(PROTOCOL_TIMEOUT, worker.execute_task(self.execute()))
                .await
                .expect("execution stalled after sampling")?;
        assert_slots(worker, active, 0);
        let batches = outputs.remove(0).try_collect::<Vec<_>>().await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_slots(worker, active - 1, 0);
        Ok(())
    }
}

#[tokio::test]
async fn sampling_defers_at_soft_even_for_the_oldest_query() -> Result<()> {
    let worker = worker()?;
    let holder = Task::register(&worker, 2).await?;
    let (held, _) = worker.execute_task(holder.execute()).await?;
    let mut older = Task::with_plan(&worker, 1, sampler(placeholder(1))?).await?;
    assert!(matches!(
        older.sample().await?,
        Some(WorkerToCoordinatorMsg::LoadInfoEos)
    ));
    assert_slots(&worker, 1, 0);
    older.execute_one_row(&worker, 2).await?;
    drop(held);
    assert_slots(&worker, 0, 0);
    Ok(())
}

#[tokio::test]
async fn sampling_defers_at_hard_with_soft_disabled() -> Result<()> {
    let worker = worker_with_limits(0, 1)?;
    let holder = Task::register(&worker, 1).await?;
    let (held, _) = worker.execute_task(holder.execute()).await?;
    let mut task = Task::with_plan(&worker, 2, sampler(placeholder(1))?).await?;
    assert!(matches!(
        task.sample().await?,
        Some(WorkerToCoordinatorMsg::LoadInfoEos)
    ));
    assert_slots(&worker, 1, 0);
    drop(held);
    task.execute_one_row(&worker, 1).await
}

#[tokio::test]
async fn overload_defers_sampling_but_execution_reads_the_input() -> Result<()> {
    let (options, pressure) = overloaded_options()?;
    let worker = lakesoul_worker(&options)?;
    let mut task = Task::with_plan(&worker, 1, sampler(placeholder(1))?).await?;
    assert!(matches!(
        task.sample().await?,
        Some(WorkerToCoordinatorMsg::LoadInfoEos)
    ));
    assert_slots(&worker, 0, 0);
    assert_eq!(worker.admission_stats().unwrap().peak_active_tasks, 0);
    task.execute_one_row(&worker, 1).await?;
    drop(pressure);
    Ok(())
}

#[tokio::test]
async fn zero_limits_allow_concurrent_execution_during_overload() -> Result<()> {
    use crate::distributed::MemoryPressureState;

    let (mut options, pressure) = overloaded_options()?;
    options.admission = admission_config(0, 0);
    let worker = lakesoul_worker(&options)?;
    let mut sampled = Task::with_plan(&worker, 1, sampler(placeholder(1))?).await?;
    assert!(matches!(
        sampled.sample().await?,
        Some(WorkerToCoordinatorMsg::LoadInfoEos)
    ));
    assert_slots(&worker, 0, 0);
    assert_eq!(worker.admission_stats().unwrap().peak_active_tasks, 0);

    // Hold every stream open so all three distinct task keys must be active
    // together, including the task whose sampling was deferred.
    let tasks = [
        sampled,
        Task::register(&worker, 2).await?,
        Task::register(&worker, 3).await?,
    ];
    let mut streams = Vec::new();
    for task in &tasks {
        let (mut outputs, _) =
            tokio::time::timeout(PROTOCOL_TIMEOUT, worker.execute_task(task.execute()))
                .await
                .expect("zero limits must allow concurrent execution under pressure")?;
        assert_eq!(outputs.len(), 1);
        streams.push(outputs.remove(0));
        assert_slots(&worker, streams.len(), 0);
    }
    assert_eq!(
        worker.admission_stats().unwrap().peak_active_tasks,
        tasks.len()
    );

    while let Some(stream) = streams.pop() {
        let batches =
            tokio::time::timeout(PROTOCOL_TIMEOUT, stream.try_collect::<Vec<_>>())
                .await
                .expect("stream stalled while the worker was overloaded")?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_slots(&worker, streams.len(), 0);
    }
    assert_eq!(
        options
            .memory_monitor
            .as_ref()
            .unwrap()
            .latest()
            .memory_state,
        MemoryPressureState::Overloaded
    );
    drop(pressure);
    Ok(())
}

#[tokio::test]
async fn execution_takes_over_the_sampling_slot_at_hard() -> Result<()> {
    let worker = worker_with_limits(0, 1)?;
    let mut task = Task::with_plan(&worker, 1, sampler(placeholder(1))?).await?;
    assert!(matches!(
        task.sample().await?,
        Some(WorkerToCoordinatorMsg::LoadInfo(_))
    ));
    assert_slots(&worker, 1, 0);
    task.execute_one_row(&worker, 1).await?;
    assert_eq!(worker.admission_stats().unwrap().peak_active_tasks, 1);
    Ok(())
}

#[tokio::test]
async fn coordinator_close_releases_an_unexecuted_sampling_slot() -> Result<()> {
    let worker = worker_with_limits(0, 1)?;
    let mut task = Task::with_plan(&worker, 1, sampler(placeholder(1))?).await?;
    assert!(matches!(
        task.sample().await?,
        Some(WorkerToCoordinatorMsg::LoadInfo(_))
    ));
    assert_slots(&worker, 1, 0);
    drop(task.control);
    wait_for_idle(std::slice::from_ref(&worker)).await;
    assert_slots(&worker, 0, 0);
    Ok(())
}

#[tokio::test]
async fn failed_sampling_releases_its_slot_without_rejection() -> Result<()> {
    let worker = worker_with_limits(0, 1)?;
    // Only the outer sampler is started. Its input fails on execute.
    let mut task =
        Task::with_plan(&worker, 1, sampler(sampler(placeholder(1))?)?).await?;
    let failure = tokio::time::timeout(PROTOCOL_TIMEOUT, async {
        let mut msg = task.sample().await?;
        while msg.is_some() {
            msg = task.response.stream.try_next().await?;
        }
        Ok::<_, datafusion::error::DataFusionError>(())
    })
    .await
    .expect("sampling failure did not reach coordinator")
    .unwrap_err();
    assert!(
        failure.to_string().contains("was not kicked off"),
        "{failure}"
    );
    assert_slots(&worker, 0, 0);
    assert_eq!(worker.admission_stats().unwrap().peak_active_tasks, 1);
    Ok(())
}
