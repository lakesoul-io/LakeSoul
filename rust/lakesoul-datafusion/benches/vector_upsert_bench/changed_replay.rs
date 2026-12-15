// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Fixed changed-value replay. One writer and one SQL consumer in this process;
//! the parent runs the same independent vector worker with microbatch OFF/ON.

use super::*;
use datafusion::physical_plan::ExecutionPlan;
use lakesoul_datafusion::datasource::file_format::LakeSoulVectorSearchExec;
use lakesoul_metadata::VectorBatchMetadata;
use lakesoul_metadata::index_source::{IndexSourceHeadToken, canonical_source_path};
use lakesoul_metadata::maintenance::{MaintenanceState, MaintenanceStatus};
use lakesoul_metadata_proto::entity::{CommitOp, FileOp, PartitionInfo};
use std::path::Path;
use tokio::sync::{RwLock, mpsc};

pub(super) fn validate(a: &Args) -> BenchResult<()> {
    if a.pilot_target != "history"
        || !matches!(a.pilot_rerank.as_str(), "index" | "exact")
        || !matches!(a.cases.as_slice(), [Case::Repeat])
        || !(1..=512).contains(&a.live_updates)
        || !(500..=2000).contains(&a.live_interval_ms)
        || !(1..=180).contains(&a.live_seconds)
        || !(1..=a.queries.min(32)).contains(&a.live_calls)
        || a.topk > 100
        || (a.live_from_round > 0
            && a.live_from_round.checked_add(a.live_updates) != Some(a.rounds))
        || a.live_updates.saturating_mul(a.batch).saturating_mul(a.dim) > 32_000_000
        || a.n
            .saturating_mul(a.dim)
            .saturating_mul(a.live_calls)
            .saturating_mul(a.live_updates)
            > 8_000_000_000
    {
        return Err("changed-replay requires history/repeat, one rerank, 1..512 updates, 500..2000 ms cadence, 1..32 calls <= --queries, 1..180 s drain, and bounded oracle/trace sizes".into());
    }
    // The production vector scan lists the current primary partition during
    // planning. A TTL cache could make its answer older than both witness reads.
    if std::env::var_os("LAKESOUL_METADATA_TTL_MS")
        .is_some_and(|v| v.to_str().and_then(|s| s.trim().parse::<u64>().ok()) != Some(0))
    {
        return Err(
            "changed-replay requires LAKESOUL_METADATA_TTL_MS unset or zero".into(),
        );
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct Frontier {
    version: i32,
    snapshot_uuids: Vec<String>,
}

fn frontier(parts: &[PartitionInfo], id: &str) -> BenchResult<Frontier> {
    let [part] = parts else {
        return Err("replay needs one Native partition".into());
    };
    if part.table_id != id || part.partition_desc != "-5" || part.snapshot.is_empty() {
        return Err("replay Native partition identity changed".into());
    }
    Ok(Frontier {
        version: part.version,
        snapshot_uuids: lakesoul_datafusion::vector_query_source::snapshot_ids(part),
    })
}

async fn current(client: &MetaDataClient, table_id: &str) -> BenchResult<Frontier> {
    let parts = client
        .get_all_partition_info(table_id)
        .await
        .map_err(|e| e.to_string())?;
    frontier(&parts, table_id)
}

fn data_path(root: &Path, uri: &str) -> BenchResult<String> {
    let path = canonical_source_path(uri).map_err(|e| e.to_string())?;
    let local = Path::new(&path);
    if !local.is_absolute() || !local.starts_with(root) || !path.ends_with(".vortex") {
        return Err(format!(
            "replay source is outside the local Vortex fixture: {uri}"
        ));
    }
    Ok(path)
}

fn fixture_root(
    manifest: &PilotManifest,
    table: &PilotTable,
    role: &str,
) -> BenchResult<PathBuf> {
    let path = PathBuf::from(
        canonical_source_path(&table.table_path).map_err(|e| e.to_string())?,
    );
    if !path.is_absolute()
        || !path.is_dir()
        || !path.ends_with(Path::new(&manifest.fixture_id).join(role))
        || table.role != role
        || table.table_name != format!("vec_pilot_{role}_{}", manifest.fixture_id)
    {
        return Err("changed-replay needs a unique local Prepare/Seal fixture".into());
    }
    Ok(path)
}

fn same_definition(a: &TableInfo, b: &TableInfo) -> bool {
    a.table_id == b.table_id
        && a.table_name == b.table_name
        && a.table_path == b.table_path
        && a.table_namespace == b.table_namespace
        && a.partitions == b.partitions
        && a.table_schema == b.table_schema
        && a.table_schema_arrow_ipc == b.table_schema_arrow_ipc
        && a.table_schema_arrow_ipc_json_hash == b.table_schema_arrow_ipc_json_hash
        && serde_json::from_str::<Value>(&a.properties).ok()
            == serde_json::from_str::<Value>(&b.properties).ok()
}

async fn capture_source(
    client: &MetaDataClient,
    def: &TableInfo,
) -> BenchResult<VectorBatchMetadata> {
    let snapshot = client
        .vector_batch_metadata(&def.table_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("replay fixture disappeared")?;
    if !same_definition(&snapshot.table_info, def) {
        return Err("replay definition changed".into());
    }
    Ok(snapshot)
}

struct Trace {
    batches: Vec<RecordBatch>,
    statements: Vec<String>,
    truth: Vec<Vec<Vec<i64>>>,
    revisions: HashMap<i64, Vec<usize>>,
    final_values: Vec<f32>,
    fingerprints: Vec<String>,
}

fn prepare_trace(
    a: &Args,
    table: &PilotTable,
    mut values: Vec<f32>,
) -> BenchResult<Trace> {
    let (mut queries, _) = checkpoint_queries(a, &values, &[]);
    queries.truncate(a.live_calls);
    let mut statements = sql_queries(&table.table_name, a, &queries);
    if a.pilot_rerank == "exact" {
        for statement in &mut statements {
            *statement = statement.replacen("SELECT id FROM", "SELECT id, vec FROM", 1);
        }
    }
    let mut batches = Vec::new();
    let mut truth = Vec::new();
    let mut revisions = HashMap::<i64, Vec<usize>>::new();
    for round in 1..=a.live_from_round {
        for id in make_change(a, Case::Repeat, round, a.n).ids {
            revisions.entry(id).or_default().push(round);
        }
    }
    let mut fingerprints = Vec::new();
    for revision in a.live_from_round + 1..=a.live_from_round + a.live_updates {
        let change = make_change(a, Case::Repeat, revision, a.n);
        for (&id, vector) in change.ids.iter().zip(change.vectors.chunks_exact(a.dim)) {
            let start = id as usize * a.dim;
            if values[start..start + a.dim]
                .iter()
                .zip(vector)
                .all(|(x, y)| x.to_bits() == y.to_bits())
            {
                return Err("fixed change trace unexpectedly contains a no-op".into());
            }
            revisions.entry(id).or_default().push(revision);
        }
        apply_change(&mut values, &change, a.dim)?;
        batches.push(record_batch(&change, a.dim)?);
        truth.push(ground_truth(a, &values, &queries));
        fingerprints.push(fingerprint(&values));
    }
    Ok(Trace {
        batches,
        statements,
        truth,
        revisions,
        final_values: values,
        fingerprints,
    })
}

struct Source {
    frontier: Frontier,
    files: Vec<String>,
}

struct Ack {
    revision: usize,
    write: (Instant, Instant),
    next_write_earliest: Instant,
    event: Value,
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

async fn write_trace(
    a: Args,
    client: MetaDataClientRef,
    table: LakeSoulTable,
    root: PathBuf,
    trace: Arc<Trace>,
    source: Arc<RwLock<Source>>,
    start: Instant,
    start_unix_ms: u64,
    written: mpsc::Sender<Ack>,
    mut planned: mpsc::Receiver<usize>,
) -> BenchResult<()> {
    let table_id = table.table_info().table_id.clone();
    let options = HashMap::new();
    let period = Duration::from_millis(a.live_interval_ms);
    let mut next_write_earliest = start;
    for (index, batch) in trace.batches.iter().enumerate() {
        let revision = index + 1;
        let offset = period * index as u32;
        let scheduled = next_write_earliest.max(start + offset);
        tokio::time::sleep_until(scheduled.into()).await;
        let admission = Instant::now();
        if index != 0 && planned.recv().await != Some(index) {
            return Err("SQL replay did not acknowledge the previous plan epoch".into());
        }
        let lock = Instant::now();
        let mut held = source.write().await;
        let before = Instant::now();
        next_write_earliest = before + period;
        let started_unix_ms = unix_ms();
        let outputs = write_data(&table, batch.clone(), &a, &options).await?;
        let end = Instant::now();
        let committed_unix_ms = unix_ms();
        let next = current(&client, &table_id).await?;
        if next.version
            != held
                .frontier
                .version
                .checked_add(1)
                .ok_or("source version overflow")?
            || next.snapshot_uuids.len() != held.frontier.snapshot_uuids.len() + 1
            || !next
                .snapshot_uuids
                .starts_with(&held.frontier.snapshot_uuids)
        {
            return Err(
                "one Native upsert did not append exactly one source commit".into()
            );
        }
        let commit_id = next
            .snapshot_uuids
            .last()
            .ok_or("missing Native commit UUID")?;
        let commit = client
            .get_single_data_commit_info(&table_id, "-5", commit_id)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("missing acknowledged Native commit")?;
        let files = commit
            .file_ops
            .iter()
            .map(|file| {
                if file.file_op() != FileOp::Add {
                    return Err("replay Native commit is not add-only".into());
                }
                data_path(&root, &file.path)
            })
            .collect::<BenchResult<Vec<_>>>()?;
        let flushed = outputs
            .iter()
            .map(|output| data_path(&root, &output.file_path))
            .collect::<BenchResult<BTreeSet<_>>>()?;
        if !commit.committed
            || commit.commit_op() != CommitOp::AppendCommit
            || files.is_empty()
            || files.len() != outputs.len()
            || files.iter().cloned().collect::<BTreeSet<_>>() != flushed
            || files.iter().any(|file| held.files.contains(file))
        {
            return Err(
                "acknowledged Native commit does not match this writer's flush".into(),
            );
        }
        held.files.extend(files);
        held.frontier = next;
        let event = json!({"event":"changed_replay_write", "revision":revision,
            "scheduled_unix_ms":start_unix_ms + offset.as_millis() as u64,
            "started_unix_ms":started_unix_ms, "committed_unix_ms":committed_unix_ms,
            "ack_unix_ms":unix_ms(), "native_source":held.frontier,
            "rows":batch.num_rows(), "files":outputs.len(), "rows_changed":true,
            "native_write_ms":ms(end - before), "writer_lock_wait_ms":ms(before - lock),
            "plan_admission_wait_ms":ms(lock - admission), "ack_validation_ms":ms(end.elapsed()),
            "cadence_overrun_ms":ms(before.saturating_duration_since(start + offset)),
            "paced_overrun_ms":ms(before.saturating_duration_since(scheduled)),
            "index_refresh_called":false, "execute_upsert_end_to_end_ms":null});
        drop(held);
        written
            .send(Ack {
                revision,
                write: (before, end),
                next_write_earliest,
                event,
            })
            .await
            .map_err(|_| "SQL replay ended before receiving write ACK".to_string())?;
    }
    Ok(())
}

// The provider builds this leaf with immutable selected file_groups and the
// source partition UUIDs at scan/planning time. With primary-only, TTL-off,
// both Native witnesses and the single benchmark writer fenced, its source is
// S. Runtime verification may accept a matching index or use MOR over S's
// file_groups. Reject a different leaf rather than assuming its binding.
fn expected_plan(plan: &dyn ExecutionPlan) -> bool {
    if plan.downcast_ref::<LakeSoulVectorSearchExec>().is_some() {
        return true;
    }
    match plan.children().as_slice() {
        [child] => expected_plan(child.as_ref()),
        _ => false,
    }
}

fn checked_ids(
    a: &Args,
    trace: &Trace,
    revision: usize,
    batches: &[RecordBatch],
) -> BenchResult<Vec<i64>> {
    let ids = result_ids(batches)?;
    if ids.len() != a.topk
        || ids.iter().any(|&id| id < 0 || id as usize >= a.n)
        || ids.iter().copied().collect::<HashSet<_>>().len() != ids.len()
    {
        return Err("invalid, duplicate, or missing replay result IDs".into());
    }
    // The timed index-mode query intentionally projects only PKs. Do not turn
    // it into an exact/MOR query by requiring a vector payload.
    if a.pilot_rerank == "exact" {
        for batch in batches {
            let vectors = batch
                .column_by_name(VECTOR)
                .and_then(|col| col.as_any().downcast_ref::<ListArray>())
                .ok_or("exact replay needs a List<Float32> payload")?;
            for (row, id) in result_ids(std::slice::from_ref(batch))?
                .into_iter()
                .enumerate()
            {
                if vectors.is_null(row) {
                    return Err("null exact vector payload".into());
                }
                let value = vectors.value(row);
                let value = value
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or("bad vector payload type")?;
                let last = trace
                    .revisions
                    .get(&id)
                    .and_then(|rs| {
                        rs.iter()
                            .rev()
                            .copied()
                            .find(|&r| r <= a.live_from_round + revision)
                    })
                    .unwrap_or(0);
                let expected = synthetic_vector(a.seed, id as usize, last, a.dim);
                if value.null_count() != 0
                    || value.len() != expected.len()
                    || value
                        .values()
                        .iter()
                        .zip(expected)
                        .any(|(left, right)| left.to_bits() != right.to_bits())
                {
                    return Err(format!(
                        "replay returned stale/wrong vector for PK {id}, revision {revision}"
                    ));
                }
            }
        }
    }
    Ok(ids)
}

fn queue_sample(status: Option<MaintenanceStatus>) -> Value {
    status.map_or(Value::Null, |queue| {
        let pending = queue.progress["vector_microbatch_v1"]["pending_since_db"].as_str();
        json!({"state":format!("{:?}", queue.state), "actions":queue.requested_actions.bits(),
            "desired_source_version":queue.desired_source_version, "completed_source_version":queue.completed_source_version,
            "desired_index_epoch":queue.desired_index_epoch, "completed_index_epoch":queue.completed_index_epoch,
            "pending_since_db":pending, "lease_owner":queue.lease_owner, "attempts":queue.attempts,
            "last_error":queue.last_error})
    })
}

#[derive(Default)]
struct Samples {
    writes: Vec<(Instant, Instant)>,
    queries: Vec<(Instant, Instant)>,
    plan_ms: Vec<f64>,
    recalls: Vec<f64>,
}

#[allow(clippy::too_many_arguments)]
async fn query_trace(
    a: &Args,
    client: &MetaDataClient,
    ctx: &SessionContext,
    def: &TableInfo,
    root: &Path,
    trace: &Trace,
    source: &RwLock<Source>,
    mut written: mpsc::Receiver<Ack>,
    planned: mpsc::Sender<usize>,
    align_last_query: bool,
    reporter: &mut Reporter,
) -> BenchResult<Samples> {
    let catalog = client.vector_index_catalog();
    let store = catalog.source_store().await;
    let mut samples = Samples::default();
    for revision in 1..=a.live_updates {
        let ack = written
            .recv()
            .await
            .ok_or("Native writer ended before all requested batches")?;
        reporter.emit(ack.event)?;
        samples.writes.push(ack.write);
        let waiting = Instant::now();
        let locked = source.read().await;
        let acquired = Instant::now();
        let snapshot = capture_source(client, def).await?;
        let bound = frontier(&snapshot.partitions, &def.table_id)?;
        let paths = snapshot
            .data_files
            .iter()
            .map(|file| data_path(root, &file.path))
            .collect::<BenchResult<Vec<_>>>()?;
        if ack.revision != revision || locked.frontier != bound || paths != locked.files {
            return Err(
                "query planning did not capture the acknowledged Native snapshot S"
                    .into(),
            );
        }
        // Anchor Native files only. The normal vector execution resolves and
        // pins any exact index CIDs it uses, without substituting newer DATA.
        let lease = catalog
            .acquire_snapshot_read_views(&snapshot, &[], "changed-replay-data")
            .await
            .map_err(|e| e.to_string())?;
        let mut plans = Vec::with_capacity(trace.statements.len());
        for statement in &trace.statements {
            let t = Instant::now();
            let plan = ctx
                .sql(statement)
                .await
                .map_err(|e| e.to_string())?
                .create_physical_plan()
                .await
                .map_err(|e| e.to_string())?;
            let plan_ms = ms(t.elapsed());
            if !expected_plan(plan.as_ref()) {
                return Err(
                    "replay SQL did not capture the expected vector scan leaf".into()
                );
            }
            plans.push((plan, plan_ms));
        }
        if current(client, &def.table_id).await? != bound {
            return Err("Native snapshot moved during replay SQL planning".into());
        }
        lease.ensure_valid().map_err(|e| e.to_string())?;
        drop(locked);
        let plan_guard_ms = ms(acquired.elapsed());
        // Admit the next write before collecting; the Native anchor and plan
        // are retained through collection even if DATA advances meanwhile.
        if revision < a.live_updates {
            planned
                .send(revision)
                .await
                .map_err(|_| "Native writer ended before plan ACK".to_string())?;
        }
        let cid_list: Vec<_> = snapshot
            .index_views
            .values()
            .map(|view| view.commit_id)
            .collect();
        let proofs = store
            .lookup_many(&cid_list)
            .await
            .map_err(|e| e.to_string())?;
        let heads: BTreeMap<_, _> = snapshot.index_views.iter().map(|(prefix, view)| {
            let proof = proofs.get(&view.commit_id);
            (prefix, json!({"cid":view.commit_id,"generation":view.generation,"version":view.version,
                "proof_source_version":proof.map(|p| p.source_partition_version),
                "proof_visibility_complete":proof.map(|p| p.visibility_complete),
                "lag_versions":proof.map(|p| i64::from(bound.version) - i64::from(p.source_partition_version))}))
        }).collect();
        reporter.emit(json!({"event":"changed_replay_epoch", "revision":revision,
            "native_source":bound, "native_files":paths.len(), "observed_index_heads":heads,
            "index_heads_are_plan_epoch_observations_not_execution_pins":true,
            "query_lock_wait_ms":ms(acquired - waiting), "plan_guard_ms":plan_guard_ms,
            "oracle_fnv":trace.fingerprints[revision - 1]}))?;
        for (query, (plan, plan_ms)) in plans.into_iter().enumerate() {
            let aligned_query = align_last_query
                && revision < a.live_updates
                && query + 1 == a.live_calls;
            if aligned_query {
                tokio::time::sleep_until(
                    (ack.next_write_earliest - Duration::from_millis(1)).into(),
                )
                .await;
            }
            lease.ensure_valid().map_err(|e| e.to_string())?;
            let started_unix_ms = unix_ms();
            let start = Instant::now();
            let result = collect(plan.clone(), ctx.task_ctx()).await;
            let end = Instant::now();
            let collect_ms = ms(end - start);
            let (counters, diagnostics) = executed_counters(plan.as_ref());
            let checked = result.map_err(|e| e.to_string()).and_then(|batches| {
                lease.ensure_valid().map_err(|e| e.to_string())?;
                let ids = checked_ids(a, trace, revision, &batches)?;
                let truth = &trace.truth[revision - 1][query];
                Ok(ids.iter().filter(|id| truth.contains(id)).count() as f64
                    / a.topk as f64)
            });
            reporter.emit(json!({"event":"changed_replay_query", "revision":revision,
                "source_version":bound.version, "query":query, "rerank":a.pilot_rerank,
                "collect_started_unix_ms":started_unix_ms, "collect_ms":collect_ms, "plan_ms":plan_ms,
                "aligned_with_next_scheduled_write":aligned_query,
                "path_class":path_class(&counters), "executed_vector_counters":counters,
                "vector_diagnostics":if vector_diagnostics_enabled() { diagnostic_summary(&diagnostics) } else { Value::Null },
                "status":if checked.is_ok() {"ok"} else {"error"}, "error":checked.as_ref().err(),
                "recall_at_k":checked.as_ref().ok(), "f32_payload_verified":a.pilot_rerank == "exact" && checked.is_ok()}))?;
            samples.recalls.push(checked?);
            samples.queries.push((start, end));
            samples.plan_ms.push(plan_ms);
        }
        lease.release().await.map_err(|e| e.to_string())?;
        let queue = client
            .maintenance_status(&def.table_id, "-5")
            .await
            .map_err(|e| e.to_string())?;
        reporter.emit(json!({"event":"changed_replay_queue", "revision":revision,
            "observed_unix_ms":unix_ms(), "queue":queue_sample(queue)}))?;
    }
    Ok(samples)
}

async fn drain(
    a: &Args,
    client: &MetaDataClient,
    def: &TableInfo,
    final_source: &Frontier,
    prefixes: &[String],
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let store = client.vector_index_catalog().source_store().await;
    let epoch = i64::try_from(lakesoul_datafusion::vector_index::vector_index_epoch(
        &def.properties,
    ))
    .map_err(|e| e.to_string())?;
    let start = Instant::now();
    let limit = Duration::from_secs(a.live_seconds);
    loop {
        let remaining = limit.saturating_sub(start.elapsed());
        let sample = tokio::time::timeout(remaining, async {
            let actual = current(client, &def.table_id).await?;
            if actual != *final_source {
                return Err("Native frontier moved after replay writer exited".into());
            }
            let heads = store
                .head_tokens(prefixes)
                .await
                .map_err(|e| e.to_string())?;
            let queue = client
                .maintenance_status(&def.table_id, "-5")
                .await
                .map_err(|e| e.to_string())?;
            Ok::<_, String>((heads, queue))
        })
        .await;
        let (heads, queue) = match sample {
            Ok(result) => result?,
            Err(_) => {
                reporter.emit(json!({"event":"changed_replay_drain","status":"timeout","elapsed_ms":ms(start.elapsed())}))?;
                return Err(
                    "independent vector worker did not drain within --live-seconds"
                        .into(),
                );
            }
        };
        let ready_head = |head: &IndexSourceHeadToken| {
            head.visibility_complete
                && head.table_guard_current
                && head.source_partition_version == Some(final_source.version)
                && head.current_partition_version == Some(final_source.version)
                && head.index_epoch == Some(epoch)
        };
        let caught_up = prefixes
            .iter()
            .all(|p| heads.get(p).is_some_and(ready_head));
        let idle = queue.as_ref().is_some_and(|q| {
            q.state == MaintenanceState::Idle
                && q.requested_actions.bits() == 0
                && q.lease_owner.is_none()
                && q.completed_source_version == final_source.version
                && q.completed_index_epoch == epoch
        });
        reporter.emit(json!({"event":"changed_replay_drain", "status":if idle && caught_up {"ok"} else {"waiting"},
            "target_source_version":final_source.version,"all_proofs_current":caught_up,
            "elapsed_ms":ms(start.elapsed()),"observed_unix_ms":unix_ms(), "queue":queue_sample(queue),
            "head_cids":heads.iter().map(|(p,h)| (p,h.commit_id)).collect::<BTreeMap<_,_>>() }))?;
        if idle && caught_up {
            return Ok(());
        }
        tokio::time::sleep(
            Duration::from_millis(500).min(limit.saturating_sub(start.elapsed())),
        )
        .await;
    }
}

pub(super) async fn run(
    a: &Args,
    client: MetaDataClientRef,
    core: &CoreArgs,
    mut manifest: PilotManifest,
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let client = Arc::new(client.primary_only().await);
    let phase = if a.live_from_round == 0 {
        "sealed-compacted-base"
    } else {
        "caught-up"
    };
    if manifest.phase != phase
        || manifest.history.round != a.live_from_round
        || (a.live_from_round > 0 && manifest.clean.round != a.rounds)
        || manifest.fixture_id.len() != 32
        || !manifest.fixture_id.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(
            "changed-replay requires a sealed baseline or the explicitly selected caught-up round"
                .into(),
        );
    }
    let root = fixture_root(&manifest, &manifest.history, "history")?;
    let clean_root = fixture_root(&manifest, &manifest.clean, "clean")?;
    if root.parent() != clean_root.parent() {
        return Err("replay fixture roots do not match".into());
    }
    confirm_compaction_with_appends(
        &client,
        &manifest,
        manifest
            .compaction_receipt
            .as_ref()
            .ok_or("missing compaction receipt")?,
        a.live_from_round,
    )
    .await?;
    let def = require_pilot_stamp(&client, &manifest.history).await?;
    let (values, _) = latest_at(a, Case::Repeat, a.live_from_round)?;
    let before = live_native_check(
        a,
        client.clone(),
        core,
        &manifest.history,
        &values,
        "changed-before",
        reporter,
    )
    .await?;
    let oracle_start = Instant::now();
    let trace = Arc::new(prepare_trace(a, &manifest.history, values)?);
    let oracle_ms = ms(oracle_start.elapsed());
    if a.live_from_round > 0
        && fingerprint(&trace.final_values) != manifest.clean.logical_fingerprint
    {
        return Err("replay final oracle differs from the frozen clean table".into());
    }
    let snapshot = capture_source(&client, &def).await?;
    let first = frontier(&snapshot.partitions, &def.table_id)?;
    if before["partitions"][0]["version"].as_i64() != Some(i64::from(first.version))
        || before["partitions"][0]["snapshot"] != json!(first.snapshot_uuids)
        || snapshot.index_views.is_empty()
        || fingerprint(&trace.final_values)
            != *trace.fingerprints.last().ok_or("empty trace")?
    {
        return Err("replay starting source or oracle changed".into());
    }
    let files = snapshot
        .data_files
        .iter()
        .map(|file| data_path(&root, &file.path))
        .collect::<BenchResult<Vec<_>>>()?;
    let prefixes: Vec<_> = snapshot.index_views.keys().cloned().collect();
    drop(snapshot);
    let table =
        LakeSoulTable::try_new_with_client_and_table_info(client.clone(), def.clone())
            .await
            .map_err(|e| e.to_string())?;
    let ctx = search_context(client.clone(), core, a, &a.pilot_rerank)?;
    let source = Arc::new(RwLock::new(Source {
        frontier: first,
        files,
    }));
    let (written_tx, written_rx) = mpsc::channel(1);
    let (plans_tx, plans_rx) = mpsc::channel(1);
    let align_last_query = std::env::var_os("LAKESOUL_BENCH_ALIGN_LAST_QUERY")
        .is_some_and(|value| value == "1");
    reporter.emit(json!({"event":"changed_replay_ready", "database":manifest.database,"table_id":def.table_id,
        "table_path":def.table_path, "oracle_ms_excluded":oracle_ms, "updates":a.live_updates, "start_round":a.live_from_round,
        "queries_per_epoch":a.live_calls,"cadence_ms":a.live_interval_ms,
        "align_last_query_with_next_write":align_last_query,
        "preserve_interval_between_write_starts":true,
        "snapshot_binding":"primary before/after plan witness plus Native source anchor",
        "independent_worker_required":true, "changed_values":true, "index_refresh_in_writer":false,
        "native_compactor_and_gc_must_be_stopped":true,"observed_unix_ms":unix_ms()}))?;
    let start = Instant::now();
    let start_unix_ms = unix_ms();
    let cache_before = cache_snapshot();
    let writer = tokio::spawn(write_trace(
        a.clone(),
        client.clone(),
        table,
        root.clone(),
        trace.clone(),
        source.clone(),
        start,
        start_unix_ms,
        written_tx,
        plans_rx,
    ));
    let (samples, written) = tokio::join!(
        query_trace(
            a,
            &client,
            &ctx,
            &def,
            &root,
            &trace,
            &source,
            written_rx,
            plans_tx,
            align_last_query,
            reporter,
        ),
        writer
    );
    // Both sides have stopped, even if one caught an error. Do not cancel a
    // writer in the middle of a Native flush or commit.
    let samples = samples?;
    written.map_err(|e| e.to_string())??;
    let wall_ms = ms(start.elapsed());
    let mut overlapped_queries = 0;
    let mut overlap_ms = 0.0;
    for &(query_start, query_end) in &samples.queries {
        let shared_ms: f64 = samples
            .writes
            .iter()
            .map(|&(write_start, write_end)| {
                ms(query_end
                    .min(write_end)
                    .saturating_duration_since(query_start.max(write_start)))
            })
            .sum();
        overlapped_queries += usize::from(shared_ms > 0.0);
        overlap_ms += shared_ms;
    }
    let collect_ms: Vec<_> = samples.queries.iter().map(|&(s, e)| ms(e - s)).collect();
    let write_ms: Vec<_> = samples.writes.iter().map(|&(s, e)| ms(e - s)).collect();
    let writer_wall_ms = ms(samples.writes.last().ok_or("no writer samples")?.1 - start);
    let cache_after = cache_snapshot();
    reporter.emit(json!({"event":"changed_replay_measurement_stopped","status":"ok",
        "updates":samples.writes.len(), "rows_overwritten":samples.writes.len()*a.batch,
        "calls":samples.queries.len(), "collect_latency":distribution(&collect_ms, collect_ms.len()),
        "planning_latency":distribution(&samples.plan_ms, samples.plan_ms.len()),
        "native_write_latency":distribution(&write_ms, write_ms.len()),"writer_wall_ms":writer_wall_ms,
        "wall_ms_including_harness_and_waits":wall_ms, "query_write_collect_overlap_ms":overlap_ms,
        "query_write_overlapped_calls":overlapped_queries,
        "wall_ingest_rows_per_second":samples.writes.len() as f64 * a.batch as f64 * 1000.0 / writer_wall_ms,
        "wall_query_qps":samples.queries.len() as f64*1000.0/wall_ms,
        "mean_recall_at_k":samples.recalls.iter().sum::<f64>()/samples.recalls.len() as f64,
        "cache_delta":cache_delta(&cache_before,&cache_after), "memory":process_memory(),
        "measurement_stopped_unix_ms":unix_ms()}))?;
    let last = source.read().await;
    manifest.history.round = a.live_from_round + a.live_updates;
    manifest.history.logical_fingerprint =
        trace.fingerprints.last().ok_or("empty trace")?.clone();
    manifest.history.stamp = live_native_check(
        a,
        client.clone(),
        core,
        &manifest.history,
        &trace.final_values,
        "changed-after-writes",
        reporter,
    )
    .await?;
    drain(a, &client, &def, &last.frontier, &prefixes, reporter).await?;
    let final_capture = capture_source(&client, &def).await?;
    let final_files = final_capture
        .data_files
        .iter()
        .map(|file| data_path(&root, &file.path))
        .collect::<BenchResult<Vec<_>>>()?;
    if frontier(&final_capture.partitions, &def.table_id)? != last.frontier
        || final_files != last.files
    {
        return Err("Native source changed across replay verification/drain".into());
    }
    reporter.emit(json!({"event":"changed_replay_stopped","status":"ok", "final_native_source":last.frontier,
        "final_native_fnv":manifest.history.logical_fingerprint, "native_values_and_frontier_verified":true,
        "observed_unix_ms":unix_ms()}))
}
