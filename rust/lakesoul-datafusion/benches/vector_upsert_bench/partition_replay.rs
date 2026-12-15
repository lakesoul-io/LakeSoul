// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Changed-value SQL replay over three Native range partitions.

use super::*;
use lakesoul_datafusion::datasource::file_format::LakeSoulVectorSearchExec;
use lakesoul_datafusion::vector_query_source::snapshot_ids;
use lakesoul_io::index::prefix::canonical_index_prefix;
use lakesoul_io::physical_plan::lakesoul_scan::LakeSoulScanExec;
use lakesoul_metadata::VectorBatchMetadata;
use lakesoul_metadata::index_source::{canonical_source_path, source_file_bucket};
use lakesoul_metadata::maintenance::{MaintenanceState, MaintenanceStatus};
use lakesoul_metadata_proto::entity::{CommitOp, FileOp, PartitionInfo};
use std::path::Path;
use tokio::sync::{RwLock, mpsc};

const RANGES: usize = 3;

fn part_name(part: usize) -> String {
    format!("{RANGE_COL}={part}")
}

fn range_index(desc: &str) -> BenchResult<usize> {
    (0..RANGES)
        .find(|&part| part_name(part) == desc)
        .ok_or_else(|| format!("unexpected replay partition {desc}"))
}

#[derive(Clone, PartialEq, Eq, Serialize)]
struct Frontier {
    version: i32,
    snapshot_uuids: Vec<String>,
}

type Frontiers = BTreeMap<String, Frontier>;
type Files = [Vec<String>; RANGES];
type Prefixes = [Vec<String>; RANGES];

fn frontiers(parts: &[PartitionInfo], table_id: &str) -> BenchResult<Frontiers> {
    let mut result = BTreeMap::new();
    for part in parts {
        range_index(&part.partition_desc)?;
        if part.table_id != table_id
            || part.snapshot.is_empty()
            || part.version < 0
            || result
                .insert(
                    part.partition_desc.clone(),
                    Frontier {
                        version: part.version,
                        snapshot_uuids: snapshot_ids(part),
                    },
                )
                .is_some()
        {
            return Err("invalid or duplicate Native partition in replay".into());
        }
    }
    if result.len() != RANGES {
        return Err("range replay requires three populated Native partitions".into());
    }
    Ok(result)
}

async fn current(client: &MetaDataClient, table_id: &str) -> BenchResult<Frontiers> {
    let parts = client
        .get_all_partition_info(table_id)
        .await
        .map_err(|e| e.to_string())?;
    frontiers(&parts, table_id)
}

fn data_path(root: &Path, uri: &str) -> BenchResult<String> {
    let path = canonical_source_path(uri).map_err(|e| e.to_string())?;
    if !Path::new(&path).is_absolute()
        || !Path::new(&path).starts_with(root)
        || !path.ends_with(".vortex")
    {
        return Err(format!("file outside the local Vortex fixture: {uri}"));
    }
    Ok(path)
}

fn files_by_range(root: &Path, snapshot: &VectorBatchMetadata) -> BenchResult<Files> {
    let mut files = std::array::from_fn(|_| Vec::new());
    for file in &snapshot.data_files {
        files[range_index(&file.partition_desc)?].push(data_path(root, &file.path)?);
    }
    if files.iter().any(Vec::is_empty) {
        return Err("range replay has an empty Native file group".into());
    }
    Ok(files)
}

async fn capture(
    client: &MetaDataClient,
    def: &TableInfo,
) -> BenchResult<VectorBatchMetadata> {
    let snapshot = client
        .vector_batch_metadata(&def.table_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("range replay table disappeared")?;
    if snapshot.table_info != *def {
        return Err("range replay table definition changed".into());
    }
    Ok(snapshot)
}

fn fixed_root(
    manifest: &PilotManifest,
    table: &PilotTable,
    role: &str,
) -> BenchResult<PathBuf> {
    let root = PathBuf::from(
        canonical_source_path(&table.table_path).map_err(|e| e.to_string())?,
    );
    if !root.is_absolute()
        || !root.is_dir()
        || !root.ends_with(Path::new(&manifest.fixture_id).join(role))
        || table.role != role
        || table.table_name != format!("vec_pilot_{role}_{}", manifest.fixture_id)
    {
        return Err("range replay needs a unique local Prepare/Seal fixture".into());
    }
    Ok(root)
}

struct Query {
    part: usize,
    sql: String,
    truth: Vec<i64>,
}

struct Epoch {
    part: usize,
    batch: RecordBatch,
    queries: Vec<Query>,
    oracle_fnv: String,
}

struct Trace {
    epochs: Vec<Epoch>,
    key_revisions: Vec<Vec<usize>>,
    final_values: Vec<f32>,
}

fn prepare_trace(a: &Args, name: &str, mut values: Vec<f32>) -> BenchResult<Trace> {
    let mut epochs = Vec::with_capacity(a.live_updates);
    let mut key_revisions = vec![Vec::new(); a.n];
    for revision in 1..=a.live_updates {
        let part = target_range(revision);
        let change = make_change(a, Case::Repeat, revision, a.n);
        if change.ids.len() != a.batch || change.overwrites != a.batch {
            return Err("range replay trace is not a full overwrite batch".into());
        }
        for (&id, vector) in change.ids.iter().zip(change.vectors.chunks_exact(a.dim)) {
            let key = usize::try_from(id).map_err(|e| e.to_string())?;
            if key >= a.n
                || key % RANGES != part
                || values[key * a.dim..(key + 1) * a.dim]
                    .iter()
                    .zip(vector)
                    .all(|(old, new)| old.to_bits() == new.to_bits())
            {
                return Err(
                    "replay trace contains a wrong-range key or unchanged vector".into(),
                );
            }
            key_revisions[key].push(revision);
        }
        apply_change(&mut values, &change, a.dim)?;
        let mut queries = Vec::with_capacity(a.live_calls);
        for index in 0..a.live_calls {
            let (query_part, probe) = if index % 2 == 0 {
                let key = change.ids[index % change.ids.len()] as usize;
                (part, values[key * a.dim..(key + 1) * a.dim].to_vec())
            } else {
                // Probe the sparse range, or the hot range on a sparse write.
                let other = if part == 2 { 0 } else { 2 };
                let key = (mix(a.seed ^ index as u64) % (a.n / RANGES) as u64) as usize
                    * RANGES
                    + other;
                (other, synthetic_vector(a.seed, key, 0, a.dim))
            };
            let mut scored: Vec<_> = (query_part..a.n)
                .step_by(RANGES)
                .map(|key| {
                    let d: f64 = values[key * a.dim..(key + 1) * a.dim]
                        .iter()
                        .zip(&probe)
                        .map(|(&l, &r)| (f64::from(l) - f64::from(r)).powi(2))
                        .sum();
                    (d, key as i64)
                })
                .collect();
            scored.sort_unstable_by(|l, r| l.0.total_cmp(&r.0).then(l.1.cmp(&r.1)));
            let literal = probe
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",");
            queries.push(Query {
                part: query_part,
                sql: format!("SELECT {PK}, {VECTOR}, {RANGE_COL} FROM \"lakesoul\".default.{name} WHERE {RANGE_COL} = {query_part} ORDER BY array_distance({VECTOR}, ARRAY[{literal}]) LIMIT {}", a.topk),
                truth: scored.into_iter().take(a.topk).map(|(_, id)| id).collect(),
            });
        }
        epochs.push(Epoch {
            part,
            batch: record_batch_for(a, &change)?,
            queries,
            oracle_fnv: fingerprint(&values),
        });
    }
    Ok(Trace {
        epochs,
        key_revisions,
        final_values: values,
    })
}

struct Source {
    frontiers: Frontiers,
    files: Files,
}

#[derive(Clone, Copy)]
struct Clock {
    start: Instant,
    unix_ms: u64,
}

impl Clock {
    fn offset_ns(self, at: Instant) -> u64 {
        at.duration_since(self.start).as_nanos() as u64
    }
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}

struct Ack {
    revision: usize,
    interval: (Instant, Instant),
    next_write: Instant,
    event: Value,
}

#[allow(clippy::too_many_arguments)]
async fn write_trace(
    a: Args,
    client: MetaDataClientRef,
    table: LakeSoulTable,
    root: PathBuf,
    trace: Arc<Trace>,
    source: Arc<RwLock<Source>>,
    clock: Clock,
    written: mpsc::Sender<Ack>,
    mut planned: mpsc::Receiver<usize>,
) -> BenchResult<()> {
    let table_id = table.table_info().table_id.clone();
    let options = HashMap::new();
    let period = Duration::from_millis(a.live_interval_ms);
    let mut next_write = clock.start;
    for (index, epoch) in trace.epochs.iter().enumerate() {
        let revision = index + 1;
        let part = part_name(epoch.part);
        let offset = period * index as u32;
        let scheduled = next_write.max(clock.start + offset);
        tokio::time::sleep_until(scheduled.into()).await;
        let admission = Instant::now();
        if index != 0 && planned.recv().await != Some(index) {
            return Err(
                "SQL reader stopped before planning the preceding range epoch".into(),
            );
        }
        let wait = Instant::now();
        let mut held = source.write().await;
        let started_unix_ms = unix_ms();
        let start = Instant::now();
        let outputs = write_data(&table, epoch.batch.clone(), &a, &options)
            .await
            .map_err(|e| format!("range replay revision {revision} {part}: {e}"))?;
        let end = Instant::now();
        let committed_unix_ms = unix_ms();
        next_write = start + period;
        let actual = current(&client, &table_id).await?;
        let before = &held.frontiers[&part];
        let after = &actual[&part];
        if before.version.checked_add(1) != Some(after.version)
            || after.snapshot_uuids.len() != before.snapshot_uuids.len() + 1
            || !after.snapshot_uuids.starts_with(&before.snapshot_uuids)
            || actual.iter().any(|(name, head)| {
                name != &part && held.frontiers.get(name) != Some(head)
            })
        {
            return Err(format!(
                "revision {revision} did not advance exactly one Native commit in {part}"
            ));
        }
        let commit_id = after.snapshot_uuids.last().ok_or("missing write UUID")?;
        let commit = client
            .get_single_data_commit_info(&table_id, &part, commit_id)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("missing Native write commit")?;
        let files = commit
            .file_ops
            .iter()
            .map(|file| {
                if file.file_op() != FileOp::Add {
                    return Err("replay write contains a file removal".into());
                }
                data_path(&root, &file.path)
            })
            .collect::<BenchResult<Vec<_>>>()?;
        let flushed = outputs
            .iter()
            .map(|output| {
                if output.partition_desc != part {
                    return Err("writer flushed a non-target range".into());
                }
                data_path(&root, &output.file_path)
            })
            .collect::<BenchResult<BTreeSet<_>>>()?;
        let rows: usize = outputs.iter().map(|output| output.row_count).sum();
        if !commit.committed
            || commit.commit_op() != CommitOp::AppendCommit
            || rows != epoch.batch.num_rows()
            || files.is_empty()
            || files.len() != outputs.len()
            || files.iter().cloned().collect::<BTreeSet<_>>() != flushed
            || files
                .iter()
                .any(|file| held.files.iter().any(|previous| previous.contains(file)))
        {
            return Err("Native acknowledgement does not match this range flush".into());
        }
        let event = json!({"event":"partition_replay_write", "revision":revision, "part":part,
            "source_version":after.version, "native_source":after, "native_commit_uuid":commit_id,
            "scheduled_unix_ms":clock.unix_ms + offset.as_millis() as u64,
            "started_unix_ms":started_unix_ms, "committed_unix_ms":committed_unix_ms, "ack_unix_ms":unix_ms(),
            "write_start_offset_ns":clock.offset_ns(start), "write_end_offset_ns":clock.offset_ns(end),
            "rows":rows, "files":files.len(), "native_write_ms":ms(end - start),
            "cadence_overrun_ms":ms(start.saturating_duration_since(clock.start + offset)),
            "plan_admission_wait_ms":ms(wait - admission), "writer_lock_wait_ms":ms(start - wait),
            "ack_validation_ms":ms(end.elapsed()), "index_refresh_called":false});
        held.frontiers = actual;
        held.files[epoch.part].extend(files);
        drop(held);
        written
            .send(Ack {
                revision,
                interval: (start, end),
                next_write,
                event,
            })
            .await
            .map_err(|_| {
                "SQL reader stopped before receiving range write acknowledgement"
                    .to_string()
            })?;
    }
    Ok(())
}

// Vector plans capture file groups during primary-only planning under the
// Native frontier witness. Ordinary MOR also exposes its file descriptors.
fn plan_kind(
    plan: &dyn ExecutionPlan,
    root: &Path,
    part: usize,
    files: &[String],
) -> BenchResult<&'static str> {
    let mut todo = vec![plan];
    let mut vector_count = 0;
    let mut seen = BTreeSet::new();
    let range_value = part.to_string();
    while let Some(node) = todo.pop() {
        if node.downcast_ref::<LakeSoulVectorSearchExec>().is_some() {
            vector_count += 1;
        } else if let Some(scan) = node.downcast_ref::<LakeSoulScanExec>() {
            if !scan.is_merge_on_read() {
                return Err("replay Native plan lacks overwrite merge".into());
            }
            for unit in scan.work_units() {
                if unit.default_column_value.get(RANGE_COL) != Some(&range_value) {
                    return Err("Native plan includes a non-target range".into());
                }
                for file in &unit.files {
                    if !seen.insert(data_path(root, &file.path)?) {
                        return Err("Native plan repeated a source file".into());
                    }
                }
            }
        } else {
            let children = node.children();
            if children.is_empty() {
                return Err(format!("unrecognized replay scan {}", node.name()));
            }
            todo.extend(children.into_iter().map(|child| child.as_ref()));
        }
    }
    if vector_count == 1 && seen.is_empty() {
        Ok("vector_search")
    } else if vector_count == 0 && seen == files.iter().cloned().collect::<BTreeSet<_>>()
    {
        Ok("native_mor")
    } else {
        Err("replay plan did not capture the expected range source".into())
    }
}

fn checked_recall(
    a: &Args,
    trace: &Trace,
    revision: usize,
    query: &Query,
    batches: &[RecordBatch],
) -> BenchResult<f64> {
    let mut seen = HashSet::new();
    for batch in batches {
        let ids = batch
            .column_by_name(PK)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("missing Int64 replay key")?;
        let parts = batch
            .column_by_name(RANGE_COL)
            .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
            .ok_or("missing Int32 replay range")?;
        let vectors = batch
            .column_by_name(VECTOR)
            .and_then(|c| c.as_any().downcast_ref::<ListArray>())
            .ok_or("missing replay vector list")?;
        for row in 0..batch.num_rows() {
            let id = usize::try_from(ids.value(row)).map_err(|e| e.to_string())?;
            if ids.is_null(row)
                || parts.is_null(row)
                || vectors.is_null(row)
                || id >= a.n
                || id % RANGES != query.part
                || parts.value(row) != query.part as i32
                || !seen.insert(id as i64)
            {
                return Err(format!("invalid, duplicate or wrong-range replay row {id}"));
            }
            let last = trace.key_revisions[id]
                .iter()
                .rev()
                .copied()
                .find(|&r| r <= revision)
                .unwrap_or(0);
            let expected = synthetic_vector(a.seed, id, last, a.dim);
            let vector = vectors.value(row);
            let vector = vector
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or("expected Float32 payload")?;
            if vector.null_count() != 0
                || vector.len() != a.dim
                || vector
                    .values()
                    .iter()
                    .zip(expected)
                    .any(|(actual, expected)| actual.to_bits() != expected.to_bits())
            {
                return Err(format!(
                    "stale or incorrect vector for PK {id} at revision {revision}"
                ));
            }
        }
    }
    if seen.len() != a.topk {
        return Err(format!(
            "expected {} distinct replay keys, got {}",
            a.topk,
            seen.len()
        ));
    }
    Ok(query.truth.iter().filter(|id| seen.contains(id)).count() as f64 / a.topk as f64)
}

fn queue_json(queue: Option<MaintenanceStatus>) -> Value {
    queue.map_or(Value::Null, |q| json!({
        "state":format!("{:?}", q.state), "actions":q.requested_actions.bits(),
        "desired_source_version":q.desired_source_version, "completed_source_version":q.completed_source_version,
        "desired_index_epoch":q.desired_index_epoch, "completed_index_epoch":q.completed_index_epoch,
        "pending_since_db":q.progress["vector_microbatch_v1"]["pending_since_db"],
        "lease_owner":q.lease_owner, "attempts":q.attempts, "last_error":q.last_error,
    }))
}

#[derive(Default)]
struct Samples {
    writes: Vec<(Instant, Instant)>,
    queries: Vec<(Instant, Instant)>,
    planning: Vec<f64>,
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
    prefixes: &Prefixes,
    clock: Clock,
    mut written: mpsc::Receiver<Ack>,
    planned: mpsc::Sender<usize>,
    reporter: &mut Reporter,
) -> BenchResult<Samples> {
    let catalog = client.vector_index_catalog();
    let store = catalog.source_store().await;
    let mut samples = Samples::default();
    let index_epoch = i64::try_from(
        lakesoul_datafusion::vector_index::vector_index_epoch(&def.properties),
    )
    .map_err(|e| e.to_string())?;
    for (index, epoch) in trace.epochs.iter().enumerate() {
        let revision = index + 1;
        let ack = written
            .recv()
            .await
            .ok_or("Native writer ended before range replay finished")?;
        reporter.emit(ack.event)?;
        samples.writes.push(ack.interval);
        let wait = Instant::now();
        let locked = source.read().await;
        let acquired = Instant::now();
        let snapshot = capture(client, def).await?;
        let bound = frontiers(&snapshot.partitions, &def.table_id)?;
        let files = files_by_range(root, &snapshot)?;
        if ack.revision != revision || bound != locked.frontiers || files != locked.files
        {
            return Err("SQL planning observed a different Native source than the acknowledged range write".into());
        }
        let lease = catalog
            .acquire_snapshot_read_views(&snapshot, &[], "partition-replay-data")
            .await
            .map_err(|e| e.to_string())?;
        let mut plans = Vec::with_capacity(epoch.queries.len());
        for query in &epoch.queries {
            let t = Instant::now();
            let plan = ctx
                .sql(&query.sql)
                .await
                .map_err(|e| e.to_string())?
                .create_physical_plan()
                .await
                .map_err(|e| e.to_string())?;
            let plan_ms = ms(t.elapsed());
            let kind = plan_kind(plan.as_ref(), root, query.part, &files[query.part])?;
            plans.push((plan, plan_ms, kind));
        }
        if current(client, &def.table_id).await? != bound {
            return Err("Native source moved while creating range SQL plans".into());
        }
        lease.ensure_valid().map_err(|e| e.to_string())?;
        drop(locked);
        let plan_guard_ms = ms(acquired.elapsed());
        if revision < trace.epochs.len() {
            planned.send(revision).await.map_err(|_| {
                "range writer ended before plan acknowledgement".to_string()
            })?;
        }
        // Head proofs describe this epoch's observed CIDs. SQL resolves its
        // executed path and pins the index views it uses.
        let cid_list: Vec<_> = snapshot
            .index_views
            .values()
            .map(|view| view.commit_id)
            .collect();
        let proofs = store
            .lookup_many(&cid_list)
            .await
            .map_err(|e| e.to_string())?;
        let mut observed = BTreeMap::new();
        for (part, part_prefixes) in prefixes.iter().enumerate() {
            let name = part_name(part);
            let frontier = &bound[&name];
            let mut shards = Vec::new();
            for (bucket, prefix) in part_prefixes.iter().enumerate() {
                let view = snapshot.index_views.get(prefix);
                let proof = view.and_then(|v| proofs.get(&v.commit_id));
                let active: Vec<_> = files[part]
                    .iter()
                    .filter(|path| {
                        source_file_bucket(path).is_ok_and(|b| b as usize == bucket)
                    })
                    .map(String::as_str)
                    .collect();
                let matches = proof.map(|p| {
                    p.partition_desc == name
                        && p.table_id == def.table_id
                        && p.bucket_id as usize == bucket
                        && p.column == VECTOR
                        && p.index_epoch == index_epoch
                        && p.visibility_complete
                        && p.source_partition_version == frontier.version
                        && p.metadata_snapshot == frontier.snapshot_uuids
                        && p.source_files
                            .iter()
                            .map(|f| f.path.as_str())
                            .eq(active.iter().copied())
                });
                shards.push(json!({"bucket":bucket, "prefix":prefix, "cid":view.map(|v| v.commit_id),
                    "generation":view.map(|v| v.generation), "version":view.map(|v| v.version),
                    "segments":view.map(|v| v.segments.len()), "mutation_records":view.map(|v| v.mutation_records),
                    "proof_source_version":proof.map(|p| p.source_partition_version),
                    "proof_visibility_complete":proof.map(|p| p.visibility_complete),
                    "lag_versions":proof.map(|p| i64::from(frontier.version) - i64::from(p.source_partition_version)),
                    "active_files":active.len(), "proof_files":proof.map(|p| p.source_files.len()),
                    "proof_source_matches":matches}));
            }
            observed.insert(name, shards);
        }
        reporter.emit(json!({"event":"partition_replay_epoch", "revision":revision,
            "oracle_fnv":epoch.oracle_fnv, "native_source":bound, "observed_index_heads":observed,
            "index_heads_are_plan_epoch_observations_not_execution_pins":true,
            "query_lock_wait_ms":ms(acquired - wait), "plan_guard_ms":plan_guard_ms}))?;
        for (index, (query, (plan, plan_ms, kind))) in
            epoch.queries.iter().zip(plans).enumerate()
        {
            let aligned =
                revision < trace.epochs.len() && index + 1 == epoch.queries.len();
            if aligned {
                tokio::time::sleep_until(
                    (ack.next_write - Duration::from_millis(1)).into(),
                )
                .await;
            }
            lease.ensure_valid().map_err(|e| e.to_string())?;
            let collect_started_unix_ms = unix_ms();
            let start = Instant::now();
            let result = collect(plan.clone(), ctx.task_ctx()).await;
            let end = Instant::now();
            let (counters, diagnostics) = executed_counters(plan.as_ref());
            let path = if kind == "native_mor" {
                "mor"
            } else {
                path_class(&counters)
            };
            let checked = result.map_err(|e| e.to_string()).and_then(|batches| {
                lease.ensure_valid().map_err(|e| e.to_string())?;
                checked_recall(a, trace, revision, query, &batches)
            });
            let part = part_name(query.part);
            reporter.emit(json!({"event":"partition_replay_query", "revision":revision,
                "query":index, "part":part, "source_version":bound[&part].version,
                "collect_started_unix_ms":collect_started_unix_ms, "collect_ms":ms(end - start), "plan_ms":plan_ms,
                "collect_start_offset_ns":clock.offset_ns(start), "collect_end_offset_ns":clock.offset_ns(end),
                "aligned_with_next_scheduled_write":aligned, "path_class":path, "plan_scan":kind,
                "executed_vector_counters":counters, "rerank":"exact",
                "vector_diagnostics":if vector_diagnostics_enabled() { diagnostic_summary(&diagnostics) } else { Value::Null },
                "status":if checked.is_ok() {"ok"} else {"error"}, "error":checked.as_ref().err(),
                "recall_at_k":checked.as_ref().ok(), "f32_payload_verified":checked.is_ok()}))?;
            samples.recalls.push(checked?);
            samples.queries.push((start, end));
            samples.planning.push(plan_ms);
        }
        lease.release().await.map_err(|e| e.to_string())?;
        let mut queues = BTreeMap::new();
        for part in 0..RANGES {
            let name = part_name(part);
            let q = client
                .maintenance_status(&def.table_id, &name)
                .await
                .map_err(|e| e.to_string())?;
            queues.insert(name, queue_json(q));
        }
        reporter.emit(
            json!({"event":"partition_replay_queue", "revision":revision,
            "observed_unix_ms":unix_ms(), "queues":queues}),
        )?;
    }
    Ok(samples)
}

async fn drain(
    a: &Args,
    client: &MetaDataClient,
    def: &TableInfo,
    source: &Frontiers,
    prefixes: &Prefixes,
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let store = client.vector_index_catalog().source_store().await;
    let epoch = i64::try_from(lakesoul_datafusion::vector_index::vector_index_epoch(
        &def.properties,
    ))
    .map_err(|e| e.to_string())?;
    let all_prefixes: Vec<_> = prefixes.iter().flatten().cloned().collect();
    let start = Instant::now();
    let limit = Duration::from_secs(a.live_seconds);
    loop {
        let result = tokio::time::timeout(limit.saturating_sub(start.elapsed()), async {
            if current(client, &def.table_id).await? != *source {
                return Err("Native range source moved after replay writes".into());
            }
            let heads = store.head_tokens(&all_prefixes).await.map_err(|e| e.to_string())?;
            let mut observed = BTreeMap::new();
            let mut done = true;
            for (part, part_prefixes) in prefixes.iter().enumerate() {
                let name = part_name(part);
                let version = source[&name].version;
                let q = client.maintenance_status(&def.table_id, &name).await.map_err(|e| e.to_string())?;
                let idle = q.as_ref().is_some_and(|q| q.state == MaintenanceState::Idle
                    && q.requested_actions.bits() == 0 && q.lease_owner.is_none()
                    && q.completed_source_version == version && q.completed_index_epoch == epoch);
                let proofs_current = part_prefixes.iter().all(|p| heads.get(p).is_some_and(|head| {
                    head.visibility_complete && head.table_guard_current
                        && head.source_partition_version == Some(version)
                        && head.current_partition_version == Some(version) && head.index_epoch == Some(epoch)
                }));
                done &= idle && proofs_current;
                observed.insert(name, json!({"target_source_version":version,
                    "idle":idle,"all_proofs_current":proofs_current,"queue":queue_json(q),
                    "head_cids":part_prefixes.iter().map(|p| (p,heads.get(p).map(|h| h.commit_id))).collect::<BTreeMap<_,_>>() }));
            }
            Ok::<_, String>((done, observed))
        }).await;
        let (done, observed) = match result {
            Ok(result) => result?,
            Err(_) => {
                reporter.emit(json!({"event":"partition_replay_drain","status":"timeout","elapsed_ms":ms(start.elapsed()),"target_native_source":source}))?;
                return Err(
                    "independent range replay worker did not drain within --live-seconds"
                        .into(),
                );
            }
        };
        reporter.emit(json!({"event":"partition_replay_drain", "status":if done {"ok"} else {"waiting"},
            "observed_unix_ms":unix_ms(), "elapsed_ms":ms(start.elapsed()), "partitions":observed}))?;
        if done {
            return Ok(());
        }
        tokio::time::sleep(
            Duration::from_millis(500).min(limit.saturating_sub(start.elapsed())),
        )
        .await;
    }
}

async fn replay(
    a: &Args,
    client: MetaDataClientRef,
    core: &CoreArgs,
    mut manifest: PilotManifest,
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let client = Arc::new(client.primary_only().await);
    if manifest.phase != "sealed-compacted-base"
        || manifest.history.round != 0
        || manifest.clean.round != a.live_updates
        || manifest.fixture_id.len() != 32
        || !manifest.fixture_id.bytes().all(|b| b.is_ascii_hexdigit())
        || manifest.history.table_id == manifest.clean.table_id
    {
        return Err(
            "partition replay requires fresh sealed history and final clean fixtures"
                .into(),
        );
    }
    let root = fixed_root(&manifest, &manifest.history, "history")?;
    if root.parent() != fixed_root(&manifest, &manifest.clean, "clean")?.parent() {
        return Err("partition replay fixture roots do not match".into());
    }
    confirm_compaction(
        &client,
        &manifest,
        manifest
            .compaction_receipt
            .as_ref()
            .ok_or("missing Native compaction receipt")?,
    )
    .await?;
    let def = require_pilot_stamp(&client, &manifest.history).await?;
    let initial = capture(&client, &def).await?;
    let base = frontiers(&initial.partitions, &def.table_id)?;
    let files = files_by_range(&root, &initial)?;
    let mut prefixes: Prefixes = std::array::from_fn(|_| Vec::new());
    for (part, group) in prefixes.iter_mut().enumerate() {
        for bucket in 0..a.buckets {
            let prefix = canonical_index_prefix(
                &def.table_path,
                &part_name(part),
                bucket as u32,
                IndexKind::Vector,
                VECTOR,
            )
            .map_err(|e| e.to_string())?;
            if !initial.index_views.contains_key(&prefix) {
                return Err(format!("missing sealed range shard {prefix}"));
            }
            group.push(prefix);
        }
    }
    drop(initial);
    let (values, _) = latest_at(a, Case::Repeat, 0)?;
    live_native_check(
        a,
        client.clone(),
        core,
        &manifest.history,
        &values,
        "partition-before",
        reporter,
    )
    .await?;
    let oracle_start = Instant::now();
    let trace = Arc::new(prepare_trace(a, &manifest.history.table_name, values)?);
    let final_fnv = trace
        .epochs
        .last()
        .ok_or("empty partition replay trace")?
        .oracle_fnv
        .clone();
    if final_fnv != manifest.clean.logical_fingerprint
        || current(&client, &def.table_id).await? != base
    {
        return Err("range replay clean oracle or starting Native frontier differs from sealed fixture".into());
    }
    let oracle_ms = ms(oracle_start.elapsed());
    let table =
        LakeSoulTable::try_new_with_client_and_table_info(client.clone(), def.clone())
            .await
            .map_err(|e| e.to_string())?;
    let ctx = search_context(client.clone(), core, a, "exact")?;
    let source = Arc::new(RwLock::new(Source {
        frontiers: base,
        files,
    }));
    let (written_tx, written_rx) = mpsc::channel(1);
    let (plans_tx, plans_rx) = mpsc::channel(1);
    reporter.emit(json!({"event":"partition_replay_ready", "database":manifest.database, "table_id":def.table_id,
        "updates":a.live_updates, "queries_per_epoch":a.live_calls, "cadence_ms":a.live_interval_ms,
        "oracle_ms_excluded":oracle_ms, "rerank":"exact", "independent_worker_required":true,
        "native_compactor_and_gc_must_be_stopped":true, "observed_unix_ms":unix_ms()}))?;
    let clock = Clock {
        start: Instant::now(),
        unix_ms: unix_ms(),
    };
    let writer = tokio::spawn(write_trace(
        a.clone(),
        client.clone(),
        table,
        root.clone(),
        trace.clone(),
        source.clone(),
        clock,
        written_tx,
        plans_rx,
    ));
    let (samples, writer) = tokio::join!(
        query_trace(
            a, &client, &ctx, &def, &root, &trace, &source, &prefixes, clock, written_rx,
            plans_tx, reporter
        ),
        writer
    );
    let writer = writer.map_err(|e| e.to_string()).and_then(|result| result);
    let samples = match (samples, writer) {
        (Ok(samples), Ok(())) => samples,
        (Err(query), Err(write)) => {
            return Err(format!("range SQL: {query}; Native writer: {write}"));
        }
        (Err(error), _) | (_, Err(error)) => return Err(error),
    };
    let elapsed = clock.start.elapsed();
    let mut overlap_ms = 0.0;
    let mut overlap_calls = 0;
    for &(query_start, query_end) in &samples.queries {
        let overlap: f64 = samples
            .writes
            .iter()
            .map(|&(write_start, write_end)| {
                ms(query_end
                    .min(write_end)
                    .saturating_duration_since(query_start.max(write_start)))
            })
            .sum();
        overlap_calls += usize::from(overlap > 0.0);
        overlap_ms += overlap;
    }
    let collect_ms: Vec<_> = samples
        .queries
        .iter()
        .map(|&(start, end)| ms(end - start))
        .collect();
    let write_ms: Vec<_> = samples
        .writes
        .iter()
        .map(|&(start, end)| ms(end - start))
        .collect();
    let writer_wall = samples.writes.last().ok_or("no range writes")?.1 - clock.start;
    reporter.emit(json!({"event":"partition_replay_measurement_stopped", "status":"ok",
        "updates":samples.writes.len(), "rows_overwritten":samples.writes.len()*a.batch, "calls":samples.queries.len(),
        "collect_latency":distribution(&collect_ms, collect_ms.len()), "planning_latency":distribution(&samples.planning, samples.planning.len()),
        "native_write_latency":distribution(&write_ms, write_ms.len()), "wall_ms_including_harness_and_waits":ms(elapsed),
        "query_write_collect_overlap_ms":overlap_ms, "query_write_overlapped_calls":overlap_calls,
        "wall_ingest_rows_per_second":(samples.writes.len()*a.batch) as f64 / writer_wall.as_secs_f64(),
        "wall_query_qps":samples.queries.len() as f64 / elapsed.as_secs_f64(),
        "mean_recall_at_k":samples.recalls.iter().sum::<f64>() / samples.recalls.len() as f64,
        "measurement_stopped_unix_ms":unix_ms(), "memory":process_memory()}))?;
    let last = source.read().await;
    manifest.history.round = trace.epochs.len();
    manifest.history.logical_fingerprint = final_fnv;
    live_native_check(
        a,
        client.clone(),
        core,
        &manifest.history,
        &trace.final_values,
        "partition-after-writes",
        reporter,
    )
    .await?;
    drain(a, &client, &def, &last.frontiers, &prefixes, reporter).await?;
    let final_snapshot = capture(&client, &def).await?;
    if frontiers(&final_snapshot.partitions, &def.table_id)? != last.frontiers
        || files_by_range(&root, &final_snapshot)? != last.files
    {
        return Err(
            "Native range source changed during final verification or drain".into(),
        );
    }
    reporter.emit(json!({"event":"partition_replay_stopped", "status":"ok", "observed_unix_ms":unix_ms(),
        "final_native_source":last.frontiers,"final_native_fnv":manifest.history.logical_fingerprint,
        "native_values_and_frontier_verified":true}))
}

pub(super) async fn run(
    a: &Args,
    client: MetaDataClientRef,
    core: &CoreArgs,
    manifest: PilotManifest,
    reporter: &mut Reporter,
) -> BenchResult<()> {
    let result = replay(a, client, core, manifest, reporter).await;
    if let Err(error) = &result {
        reporter.emit(json!({"event":"partition_replay_stopped", "status":"error",
            "error":error, "observed_unix_ms":unix_ms()}))?;
    }
    result
}
